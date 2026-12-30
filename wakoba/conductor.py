"""Optional adapter for trusted workflows. Conductor owns workflow progress."""

import hashlib
import json
import logging
import re
from contextlib import nullcontext
from datetime import datetime
from threading import Lock
from urllib.parse import urlsplit

import httpx

from . import recovery, rerun, workflow_templates
from .common import Error, now, validate
from .routing import _ineligible
from .store import snapshot, transaction

_CHANGE = Lock()  # One workspace/process. Never hold a SQLite lock across HTTP.


def check(config):
    c = config["conductor"]
    url = urlsplit(c["url"])
    source = config["sources"].get(c["source_id"], {})
    if (
        url.scheme != "http"
        or url.hostname not in ("127.0.0.1", "::1")
        or url.username is not None
        or not url.port
        or url.path not in ("", "/")
        or url.query
        or url.fragment
        or source.get("provider") != "generic"
        or not isinstance(c["steps"], dict)
        or not c["steps"]
        or any(a not in ("assignee", "requester") for a in c["steps"].values())
        or not isinstance(c.get("admins", []), list)
        or not isinstance(c["requesters"], list)
        or not c["requesters"]
        or not isinstance(c.get("assignees", []), list)
        or not isinstance(c.get("child_notice_templates", []), list)
    ):
        raise ValueError(
            "Expected private Conductor, dedicated source and distinct participants"
        )
    for actor in [
        c["name"],
        c["task"],
        *c["steps"],
        c["assignee_id"],
        *c.get("assignees", []),
        *c["requesters"],
        *c.get("admins", []),
        *c.get("child_notice_templates", []),
    ]:
        validate("Id", actor)


def initialize(database):
    with transaction(database, True) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS workflow_starts (
            correlation TEXT PRIMARY KEY, fingerprint TEXT, workflow TEXT UNIQUE, active INTEGER)""")
        db.execute("""CREATE TABLE IF NOT EXISTS workflow_notes (
            task TEXT PRIMARY KEY, note TEXT)""")


def _api(c, method, path, **kwargs):
    response = httpx.request(
        method,
        c["url"].rstrip("/") + "/api/" + path,
        # Allow a cold start and leave time for one read within a 15s request.
        timeout=9 if method == "POST" and path == "workflow" else 5,
        trust_env=False,
        follow_redirects=False,
        **kwargs,
    )
    response.raise_for_status()
    if method == "GET":
        return response.json() if response.content else None
    return response.text.strip().strip('"')


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def _text(body, key):
    value = body.get(key)
    if not isinstance(value, str) or not value.strip() or len(value) > 4000:
        raise Error(422, "invalid_" + key)
    return value


def _assignees(c):
    return c.get("assignees", [c["assignee_id"]])


def _participants(database, config):
    c = config["conductor"]
    sid = c["source_id"]
    with transaction(database) as db:
        _, state = snapshot(db)
    enrolled = {
        r["recipient"]["agent_id"]
        for r in state["subscriptions"].values()
        if r["source_id"] == sid
        and r["enabled"]
        and r["recipient"]["resolve"] == "agent"
        and r["delivery"]["fallback"] == "none"
        and r["delivery"]["acknowledgement"] == "execution_started"
    }
    return {
        a["external_id"]: a["name"]
        for aid, a in state["agents"].items()
        if aid in enrolled
        and config["sources"][sid]["group"] in a["groups"]
        and not _ineligible(a, config)
    }


def _list(database, config, actor):
    c = config["conductor"]
    versions = workflow_templates.catalog(database, c)
    roster = _participants(database, config)
    return dict(
        templates=[v[max(v)] for v in versions.values()],
        participants=[
            dict(id=aid, name=name)
            for aid, name in roster.items()
            if aid in _assignees(c) and aid != actor
        ],
    )


def _identity(c, template, inputs):
    # Keep the existing configured workflow's correlation records readable.
    if workflow_templates.is_builtin(c, template):
        return _digest(inputs)
    return json.dumps([template["name"], template["version"], _digest(inputs)])


def _bind(database, c, flow, *, lineage=(), root_cid=None):
    """Only a local start or the exact native child of a local start may dispatch."""
    inputs, cid, wid = flow["input"], flow["correlationId"], flow["workflowId"]
    validate("Id", wid)
    if wid in lineage or len(lineage) >= workflow_templates.MAX_DEPTH:
        raise Error(403, "invalid_lineage")
    if root_cid is not None and (cid != root_cid or flow.get("parentWorkflowId")):
        raise Error(409, "workflow_mismatch")
    if flow["workflowName"] == "resolve_blocker" and "source_task" in inputs:
        if lineage or root_cid is not None:
            raise Error(403, "unbound_resolution")
        return _bind_resolution(database, c, flow)
    version = flow.get("workflowVersion")
    versions = workflow_templates.catalog(database, c)
    template = versions.get(flow["workflowName"], {}).get(version)
    if (
        type(version) is not int
        or not template
        or inputs["requester_id"] not in c["requesters"]
        or inputs["assignee_id"] not in _assignees(c)
        or inputs["requester_id"] == inputs["assignee_id"]
    ):
        raise Error(403, "unexpected_workflow")
    flow["_template"] = template
    if parent_id := flow.get("parentWorkflowId"):
        parent = _read(database, c, parent_id, lineage=(*lineage, wid))
        match = next(
            (
                (t, step)
                for t, step, _ in _steps(c, parent)
                if t["taskId"] == flow.get("parentWorkflowTaskId")
                and t.get("subWorkflowId") == wid
                and step["role"] == "subworkflow"
                and step["workflow"] == template["name"]
                and step["workflow_version"] == template["version"]
            ),
            None,
        )
        if not match:
            raise Error(403, "unbound_child")
        task, step = match
        source = parent["input"]
        if "when" in step and step["when"] != source.get("route"):
            raise Error(403, "unbound_child")
        target = workflow_templates.child_inputs(step, source)
        expected = {
            key: target[key] for key in workflow_templates.fields(versions, template)
        }
        if (
            expected != inputs
            or parent["correlationId"] != cid
            or (
                flow["status"] == "RUNNING"
                and (parent["status"] != "RUNNING" or task["status"] != "IN_PROGRESS")
            )
        ):
            raise Error(403, "unbound_child")
        flow["_root_id"] = parent["_root_id"]
        flow["_root_requester"] = parent["_root_requester"]
        flow["_parent"] = parent
        return flow
    if flow.get("parentWorkflowTaskId"):
        raise Error(403, "unbound_child")
    flow["_root_id"] = wid
    flow["_root_requester"] = inputs["requester_id"]
    fingerprint = _identity(c, template, inputs)
    with transaction(database) as db:
        if db.execute(
            "SELECT 1 FROM workflow_starts WHERE workflow=? AND correlation=? AND fingerprint=?",
            (wid, cid, fingerprint),
        ).fetchone():
            return flow
    with transaction(database, True) as db:
        linked = db.execute(
            """UPDATE workflow_starts SET workflow=? WHERE correlation=?
            AND fingerprint=? AND (workflow IS NULL OR workflow=?)""",
            (wid, cid, fingerprint, wid),
        )
        if not linked.rowcount:
            raise Error(404, "workflow_not_found")
    return flow


def _read(database, c, wid, *, lineage=(), root_cid=None):
    validate("Id", wid)
    flow = _api(c, "GET", "workflow/" + wid, params={"includeTasks": "true"})
    if flow["workflowId"] != wid:
        raise Error(409, "workflow_mismatch")
    return _bind(database, c, flow, lineage=lineage, root_cid=root_cid)


def _recover_start(database, c, cid):
    # A lost reply may hide a successful start. Never issue another start.
    with transaction(database) as db:
        saved = db.execute(
            "SELECT fingerprint FROM workflow_starts WHERE correlation=?", (cid,)
        ).fetchone()[0]
    name = json.loads(saved)[0] if saved.startswith("[") else c["name"]
    rows = _api(
        c,
        "GET",
        f"workflow/{name}/correlated/{cid}",
        params={"includeClosed": "true", "includeTasks": "true"},
    )
    roots = [row for row in rows if not row.get("parentWorkflowId")]
    if len(roots) != 1 or roots[0]["correlationId"] != cid:
        raise Error(409, "start_unconfirmed")
    return _bind(database, c, roots[0], root_cid=cid)


def _start(database, config, actor, key, body):
    c = config["conductor"]
    assignee = body.get("assignee_id", c["assignee_id"])
    if not isinstance(body.get("name"), str):
        raise Error(422, "invalid_name")
    catalog = workflow_templates.catalog(database, c)
    versions = catalog.get(body["name"])
    if (
        actor not in c["requesters"]
        or not versions
        or assignee not in _assignees(c)
        or actor == assignee
    ):
        raise Error(403, "start_forbidden")
    template = versions[max(versions)]
    roster = _participants(database, config)
    inputs = dict(
        requester_id=actor,
        assignee_id=assignee,
        brief=_text(body, "brief"),
        acceptance=_text(body, "acceptance"),
    )
    route, bindings = body.get("route"), body.get("bindings", {})
    if "route" in body:
        if not isinstance(route, str):
            raise Error(422, "invalid_route")
        inputs["route"] = route
    if not isinstance(bindings, dict) or not all(
        isinstance(v, str) for v in bindings.values()
    ):
        raise Error(422, "invalid_bindings")
    if bindings or route is not None:
        inputs["bindings"] = bindings
    cid = _digest([actor, key])
    with transaction(database, True) as db:
        prior = db.execute(
            "SELECT * FROM workflow_starts WHERE correlation=?", (cid,)
        ).fetchone()
        if not prior:
            routes, required = workflow_templates.controls(
                catalog, template, inputs, c["requesters"]
            )
            if (route is not None or routes) and route not in routes:
                raise Error(422, "invalid_route")
            if bindings.keys() != required:
                raise Error(422, "invalid_bindings")
            assigned = set(bindings.values())
            if (
                len(assigned) != len(bindings)
                or assigned & {actor, assignee}
                or not assigned.issubset(_assignees(c))
            ):
                raise Error(403, "start_forbidden")
            if not (assigned | {actor, assignee}).issubset(roster):
                raise Error(403, "participant_unavailable")
            db.execute(
                "INSERT INTO workflow_starts VALUES (?,?,NULL,1)",
                (cid, _identity(c, template, inputs)),
            )
    if prior:
        # The original configured version used only the digest as fingerprint.
        saved = prior["fingerprint"]
        template = versions.get(json.loads(saved)[1] if saved.startswith("[") else 1)
        if not template or prior["fingerprint"] != _identity(c, template, inputs):
            raise Error(409, "idempotency_conflict")
        if prior["workflow"]:
            return _read(database, c, prior["workflow"], root_cid=cid)
        return _recover_start(database, c, cid)
    try:
        wid = _api(
            c,
            "POST",
            "workflow",
            json=dict(
                name=template["name"],
                version=template["version"],
                correlationId=cid,
                input=inputs,
            ),
        )
    except httpx.HTTPStatusError as exc:
        if not exc.response.is_server_error:
            raise
    except httpx.TransportError:
        pass
    else:
        if wid:
            return _read(database, c, wid, root_cid=cid)
    return _recover_start(database, c, cid)


def _steps(c, flow):
    native = {"subworkflow": "SUB_WORKFLOW"}
    if not workflow_templates.is_builtin(c, flow["_template"]):
        native["wait"] = "WAIT"
    # Previously published approvals used the configured worker task.
    if "_owners" in flow or any(t["taskType"] == "HUMAN" for t in flow["tasks"]):
        native["approval"] = "HUMAN"
    for task in flow["tasks"]:
        if task["taskType"] != c["task"] and task["taskType"] not in native.values():
            continue
        name = task["referenceTaskName"]
        if task.get("workflowInstanceId", flow["workflowId"]) != flow["workflowId"]:
            raise Error(409, "workflow_mismatch")
        if workflow_templates.is_builtin(c, flow["_template"]):
            name = re.sub(r"__\d+$", "", name)
        step = next((s for s in flow["_template"]["steps"] if s["name"] == name), None)
        if not step or task["taskType"] != native.get(step["role"], c["task"]):
            raise Error(409, "unknown_step")
        if "_owners" in flow:
            yield task, step, flow["_owners"][name]
            continue
        if step["role"] == "wait":
            yield task, step, "conductor"
            continue
        owner = flow["input"][
            "assignee_id" if step["role"] == "assignee" else "requester_id"
        ]
        yield task, step, owner


def _child(database, c, flow, task):
    child = _read(database, c, task["subWorkflowId"])
    if (
        child.get("parentWorkflowId") != flow["workflowId"]
        or child.get("parentWorkflowTaskId") != task["taskId"]
    ):
        raise Error(403, "unbound_child")
    return child


def _note(db, task_id):
    row = db.execute(
        "SELECT note FROM workflow_notes WHERE task=?", (task_id,)
    ).fetchone()
    return json.loads(row[0]) if row else {}


def _save_note(db, task_id, note):
    db.execute(
        "INSERT OR REPLACE INTO workflow_notes VALUES (?,?)",
        (task_id, json.dumps(note)),
    )


def _followup(
    db,
    config,
    flow,
    task,
    step,
    owner,
    evidence,
    *,
    recheck=False,
    watch=None,
    resolved=None,
    withdrawal=None,
):
    """One durable correction per task or failed watch, independent of wording."""
    from .dispatch import admit_handback

    tid = task["taskId"]
    action = ("recheck-" if recheck else "repair-") + _digest(
        [flow["workflowId"], tid, watch]
    )
    if resolved:
        action = "resume-" + resolved["id"]
    role = "recheck" if recheck else "repair"
    instruction = (
        "Independently verify the correction before accepting the original step. "
        if recheck
        else "Resolve the reported problem within your permissions. Check existing effects first. "
        "Never repeat an operation blindly or bypass approval. Report fresh evidence on this task. "
    )
    if withdrawal:
        instruction = (
            "Request withdrawn, no approval granted. Verify existing results and all remaining holds. "
            + instruction
        )
    elif resolved:
        instruction = (
            "Input request answered. Check each outcome. Keep unresolved work blocked. Continue this step only when safe. "
            + instruction
        )
    if watch:
        instruction += "Attach a replacement watch for this check. Only an external result can pass it. "
    elif not recheck and owner != flow["input"][step["role"] + "_id"]:
        instruction += (
            "Return the correction for independent recheck. You cannot approve it. "
        )
    else:
        instruction += step.get("instruction", "")
    note = dict(
        action=action,
        role=role,
        owner_id=owner,
        instruction=instruction,
        evidence=evidence,
    )
    if not recheck:
        note["pending"] = True
        note["outcome"] = "blocked"
    if watch:
        note["watch"] = watch
    prior = _note(db, tid)
    if prior.get("action") == action:
        return
    if resolved:
        note["resolved"] = resolved["correlation"]
        note["pending"] = True
        if withdrawal:
            note["withdrawn_approval"] = withdrawal["approval"]
    data = dict(
        **{k: v for k, v in note.items() if k != "pending"},
        workflow_id=flow["workflowId"],
        root_workflow_id=flow["_root_id"],
        task_id=tid,
        step=step["name"],
        name=flow["workflowName"],
    )
    if event_name := step.get("event") or _next_wait(flow, step):
        data["wait_event"] = event_name
    if withdrawal:
        # Keep the exact intent for an idempotent retry, outside the event.
        note["withdrawal"] = withdrawal
    _save_note(db, tid, note)
    admit_handback(db, config["conductor"]["source_id"], _event(config, action, data))


def current_watch(database, task):
    with transaction(database) as db:
        return _note(db, task["taskId"]).get("watch", task["inputData"]["watch"])


def request_wait_repair(database, config, flow, task, evidence):
    """Only the trusted result integration can return an external wait."""
    c = config["conductor"]
    previous = None
    for current, step, owner in _steps(c, flow):
        if current["taskId"] == task["taskId"]:
            if (
                flow["status"] != "RUNNING"
                or current["status"] != "IN_PROGRESS"
                or step["role"] != "wait"
                or not previous
                or previous[0]["status"] != "COMPLETED"
                or previous[1]["role"] not in ("assignee", "requester")
            ):
                raise Error(409, "inactive_wait")
            with transaction(database, True) as db:
                watch = _note(db, task["taskId"]).get(
                    "watch", task["inputData"]["watch"]
                )
                _followup(
                    db, config, flow, task, step, previous[2], evidence, watch=watch
                )
            return
        previous = current, step, owner
    raise Error(409, "unknown_wait")


def _view(database, c, flow):
    steps = []
    with transaction(database) as db:
        _, state = snapshot(db)
        names = {a["external_id"]: a["name"] for a in state["agents"].values()}
        for task, step, owner in _steps(c, flow):
            tid = task["taskId"]
            report = task.get("outputData") or {}
            if task["status"] == "IN_PROGRESS" and (note := _note(db, tid)):
                report = note
                if "action" in note:
                    owner = note["owner_id"]
                    step = dict(
                        step, role=note["role"], instruction=note["instruction"]
                    )
                    if "withdrawn_approval" in note and "resolution" not in note:
                        step["withdrawn_approval"] = note["withdrawn_approval"]
            steps.append(
                dict(
                    task_id=tid,
                    **(
                        {"child_workflow_id": report["resolution"]["id"]}
                        if report.get("resolution", {}).get("id")
                        else {}
                    ),
                    **step,
                    **(
                        {"child_workflow_id": task["subWorkflowId"]}
                        if task.get("subWorkflowId")
                        else {}
                    ),
                    owner_id=owner,
                    owner_name="Conductor"
                    if step["role"] == "wait"
                    else names.get(owner, owner),
                    status=task["status"],
                    **{k: report[k] for k in ("outcome", "evidence") if k in report},
                )
            )
    # Follow just the active branch on demand, outside the SQLite transaction.
    for (task, _, _), item in zip(_steps(c, flow), steps, strict=True):
        if (
            flow["status"] == "RUNNING"
            and task.get("subWorkflowId")
            and item["status"] == "IN_PROGRESS"
        ):
            child = _view(database, c, _child(database, c, flow, task))
            for sub in child["steps"]:
                if sub["status"] == "IN_PROGRESS" and sub.get("outcome") in (
                    "blocked",
                    "needs_approval",
                    "stalled",
                ):
                    item.update(
                        outcome=sub["outcome"], evidence=sub.get("evidence", "")
                    )
    return dict(
        workflow_id=flow["workflowId"],
        name=flow["workflowName"],
        version=flow["_template"]["version"],
        **({"route": flow["input"]["route"]} if "route" in flow["input"] else {}),
        **(
            {
                "parent_workflow_id": flow["parentWorkflowId"],
                "root_workflow_id": flow["_root_id"],
            }
            if flow.get("parentWorkflowId")
            else {}
        ),
        status=flow["status"],
        brief=flow["input"]["brief"],
        acceptance=flow["input"]["acceptance"],
        steps=steps,
    )


def _event(config, event_id, data):
    source = config["conductor"]["source_id"]
    return dict(
        specversion="1.0",
        id=event_id,
        type="generic.event",
        source=config["sources"][source]["origin"],
        subject="wakoba.workflow",
        time=now(),
        datacontenttype="application/json",
        data=data,
    )


def _notice_recipient(config, flow, outcome):
    # Only the bound child may redirect a technical notice. Authority stays at the root.
    templates = config["conductor"].get("child_notice_templates", ())
    if (
        flow.get("parentWorkflowId")
        and outcome in ("blocked", "stalled")
        and flow["workflowName"] in templates
    ):
        return flow["input"]["requester_id"]
    return flow["_root_requester"]


def _handback(db, config, flow, task, step, outcome, evidence, *, previous=None):
    from .dispatch import admit_handback

    data = dict(
        role="handback",
        workflow_id=flow["workflowId"],
        root_workflow_id=flow["_root_id"],
        task_id=task["taskId"],
        name=flow["workflowName"],
        step=step["name"],
        owner_id=_notice_recipient(config, flow, outcome),
        outcome=outcome,
        evidence=evidence,
    )
    if previous:
        # A → B → A is a new transition, even though the first notice also said A.
        data["previous_notice"] = previous
    event = _event(config, "return-" + _digest(data), data)
    admit_handback(db, config["conductor"]["source_id"], event)
    return event["id"]


def _sync_notice(db, config, flow, task, step, note):
    """Only a change to the last reported outcome or evidence warrants a new send."""
    if note["owner_id"] == _notice_recipient(config, flow, note["outcome"]):
        return
    previous = note.get("notice")
    if previous:
        sid = config["conductor"]["source_id"]
        row = db.execute(
            "SELECT event FROM events WHERE source=? AND origin=? AND incoming=?",
            (sid, config["sources"][sid]["origin"], previous),
        ).fetchone()
        if not row:
            # No local receipt to compare (for example, in shadow mode).
            return
        data = json.loads(row["event"])["data"]
        if all(data[k] == note[k] for k in ("outcome", "evidence")):
            return
    note["notice"] = _handback(
        db,
        config,
        flow,
        task,
        step,
        note["outcome"],
        note["evidence"],
        previous=previous,
    )


def _finish(database, config, flow):
    # Conductor already resumes parents. Only the root has a final handback.
    if (
        "_owners" in flow
        or flow.get("parentWorkflowId")
        or flow["status"] in ("RUNNING", "PAUSED")
    ):
        return
    with transaction(database, True) as db:
        changed = db.execute(
            "UPDATE workflow_starts SET active=0 WHERE workflow=? AND active",
            (flow["workflowId"],),
        )
        if not changed.rowcount or flow["status"] == "TERMINATED":
            return
        steps = list(_steps(config["conductor"], flow))
        if not steps:
            return
        task, step, _ = steps[-1]
        # A requester who just verified the outcome already has the result.
        if step["role"] == "requester" and task["status"] == "COMPLETED":
            return
        # A local integration may already return the result through a linked
        # task. Check its durable binding in the same transaction as deactivation.
        handled = config["conductor"].get("handles_terminal_return")
        if handled and handled(db, flow):
            return
        result = task.get("outputData") or {}
        outcome = flow["status"].lower()
        if outcome == "failed" and result.get("outcome") == "declined":
            outcome = "declined"
        _handback(db, config, flow, task, step, outcome, result.get("evidence", ""))


def _next_wait(flow, step):
    steps = flow["_template"]["steps"]
    index = steps.index(step) + 1
    if index < len(steps) and steps[index]["role"] == "wait":
        return steps[index]["event"]


def request_resolution(
    database, config, flow, task, report, dependencies, *, decision=False
):
    """Admit one Conductor execution without completing or reassigning the source."""
    c = config["conductor"]
    owner, tid = report["owner_id"], task["taskId"]
    if (
        decision is True
        and report["outcome"] == "needs_approval"
        and dependencies is None
    ):
        requests = [
            dict(
                name="decision",
                role="approval",
                owner_id=owner,
                instruction="Decide the specific request below. No other action is authorized.",
            )
        ]
    elif (
        decision is False
        and report["outcome"] == "blocked"
        and isinstance(dependencies, list)
        and 1 <= len(dependencies) <= 4
    ):
        eligible = set(_participants(database, config)) & set(_assignees(c))
        eligible.difference_update([owner, *c.get("admins", [])])
        requests = []
        for dep in dependencies:
            if (
                not isinstance(dep, dict)
                or set(dep) != {"owner_id", "instruction"}
                or not isinstance(dep["owner_id"], str)
                or dep["owner_id"] not in eligible
                or len(_text(dep, "instruction")) > 1000
            ):
                raise Error(422, "invalid_dependency")
            eligible.remove(dep["owner_id"])
            requests.append(
                dict(name=f"input_{len(requests) + 1}", role="assignee", **dep)
            )
    else:
        raise Error(422, "invalid_resolution")

    cid = _digest([flow["workflowId"], tid, report, requests])
    gate = dict(correlation=cid, requests=requests, source=flow["workflowId"])
    with transaction(database, True) as db:
        note = _note(db, tid)
        if cid in (note.get("resolved"), note.get("resolution", {}).get("correlation")):
            return
        if (
            "resolution" in note
            or note.get("owner_id", owner) != owner
            or flow["status"] != "RUNNING"
            or task["status"] != "IN_PROGRESS"
            or not any(
                t["taskId"] == tid
                and note.get("owner_id", assigned) == owner
                and s["role"] in ("assignee", "requester")
                for t, s, assigned in _steps(c, flow)
            )
        ):
            raise Error(409, "resolution_pending")
        prior = note.copy()
        note.update(report, resolution=gate, pending=False)
        note.pop("reminder", None)
        note.pop("notice", None)
        _save_note(db, tid, note)

    tasks = [
        dict(
            name="human" if decision else c["task"],
            type="HUMAN" if decision else "SIMPLE",
            taskReferenceName=req["name"],
            inputParameters={},
        )
        for req in requests
    ]
    if len(tasks) > 1:
        tasks = [
            dict(
                name="fork",
                type="FORK_JOIN",
                taskReferenceName="fork_inputs",
                forkTasks=[[t] for t in tasks],
                inputParameters={},
            ),
            dict(
                name="join",
                type="JOIN",
                taskReferenceName="join_inputs",
                joinOn=[req["name"] for req in requests],
                inputParameters={},
            ),
        ]
    definition = dict(
        name="resolve_blocker",
        version=1,
        schemaVersion=2,
        restartable=False,
        ownerEmail="workflows@example.com",
        tasks=tasks,
    )
    # An ambiguous POST is recovered by correlation. Never replay a start.
    try:
        wid = _api(
            c,
            "POST",
            "workflow",
            json=dict(
                name=definition["name"],
                version=1,
                correlationId=cid,
                workflowDef=definition,
                input=dict(source_task=tid, source_workflow=flow["workflowId"]),
            ),
        )
    except (httpx.HTTPStatusError, httpx.ConnectError, httpx.ConnectTimeout) as exc:
        if (
            not isinstance(exc, httpx.HTTPStatusError)
            or not exc.response.is_server_error
        ):
            with transaction(database, True) as db:
                _save_note(db, tid, prior)
        raise
    if wid:
        validate("Id", wid)
        gate["id"] = wid
        with transaction(database, True) as db:
            _save_note(db, tid, note)


def _bind_resolution(database, c, flow):
    """Only dispatch the exact local request while its original task is live."""
    inputs = flow["input"]
    tid = inputs["source_task"]
    validate("Id", tid)
    with transaction(database) as db:
        note = _note(db, tid)
    gate = note.get("resolution", {})
    if (
        not gate
        or gate.get("id") != flow["workflowId"]
        or gate["correlation"] != flow["correlationId"]
        or flow.get("parentWorkflowId")
        or flow.get("workflowVersion") != 1
    ):
        raise Error(403, "unbound_resolution")
    # This execution is separate from the template tree. Bind its original
    # workflow before traversing the full, possibly maximum-depth ancestry.
    if (
        gate["source"] != inputs["source_workflow"]
        or gate["source"] == flow["workflowId"]
    ):
        raise Error(403, "unbound_resolution")
    source = _read(database, c, gate["source"])
    if (
        "_owners" in source
        or source["status"] != "RUNNING"
        or not any(
            t["taskId"] == tid and t["status"] == "IN_PROGRESS"
            for t, _, _ in _steps(c, source)
        )
    ):
        raise Error(409, "step_inactive")
    requests = gate["requests"]
    flow["_owners"] = {r["name"]: r["owner_id"] for r in requests}
    flow["_template"] = dict(
        name=flow["workflowName"],
        version=1,
        steps=[{k: v for k, v in req.items() if k != "owner_id"} for req in requests],
    )
    flow["_root_id"] = source["_root_id"]
    flow["_root_requester"] = source["_root_requester"]
    flow["input"] = dict(
        requester_id=note["owner_id"],
        assignee_id=requests[0]["owner_id"],
        brief=note["evidence"],
        acceptance="Return only the requested evidence. Do not perform the original task.",
        source_workflow=source["workflowId"],
        source_task=tid,
    )
    return flow


def withdraw_approval(
    database, config, workflow_id, task_id, decision_id, expected_sha256, reason
):
    """Trusted local operator only. Withdraw a redundant request, never grant it."""
    c = config["conductor"]
    validate("Id", decision_id)
    validate("Id", task_id)
    if not isinstance(reason, str) or not reason.strip() or len(reason) > 1500:
        raise Error(422, "invalid_reason")
    with _CHANGE:
        flow = _read(database, c, workflow_id)
        with transaction(database) as db:
            note = _note(db, task_id)
        gate = note.get("resolution", {})
        intent = dict(
            workflow_id=workflow_id,
            decision_id=decision_id,
            expected_sha256=expected_sha256,
            reason=reason,
        )
        if not gate and note.get("withdrawal", {}).get("intent") == intent:
            return note["withdrawal"]["approval"]
        selected = [
            (task, step)
            for task, step, _ in _steps(c, flow)
            if task["taskId"] == task_id
            and task["status"] == "IN_PROGRESS"
            and step["role"] in ("assignee", "requester")
        ]
        if (
            len(selected) != 1
            or flow["status"] != "RUNNING"
            or "_owners" in flow
            or note.get("outcome") != "needs_approval"
            or not gate.get("id")
            or gate["source"] != workflow_id
            or hashlib.sha256(note["evidence"].encode()).hexdigest() != expected_sha256
        ):
            raise Error(409, "approval_mismatch")
        task, step = selected[0]
        owner = note["owner_id"]
        previous = gate.get("withdrawal")

        def check_child():
            child = _read(database, c, gate["id"])
            if (
                child.get("_owners") != {"decision": owner}
                or child["input"]["source_task"] != task_id
                or len(child["tasks"]) != 1
            ):
                raise Error(409, "approval_mismatch")
            decision = child["tasks"][0]
            if (
                decision["taskId"] != decision_id
                or decision["taskType"] != "HUMAN"
                or decision["referenceTaskName"] != "decision"
                or decision.get("workflowInstanceId", gate["id"]) != gate["id"]
                or decision.get("outputData")
                or not (
                    decision["status"] == "IN_PROGRESS"
                    or (
                        child["status"] == "TERMINATED"
                        and decision["status"] == "CANCELED"
                    )
                )
            ):
                raise Error(409, "approval_mismatch")
            return child["status"]

        status = check_child()
        if status != "RUNNING" and not (previous and status == "TERMINATED"):
            raise Error(409, "approval_inactive")
        with transaction(database, True) as db:
            rows = db.execute(
                """SELECT e.event, d.agent, d.execution FROM events e
                   JOIN deliveries d ON d.event_id=e.id AND d.source=e.source
                   WHERE e.source=? AND e.incoming=? AND d.action=e.incoming""",
                (c["source_id"], decision_id),
            ).fetchall()
            if len(rows) != 1 or not rows[0]["execution"]:
                raise Error(409, "delivery_unconfirmed")
            row = rows[0]
            data = json.loads(row["event"])["data"]
            execution = json.loads(row["execution"])
            agent = snapshot(db)[1]["agents"].get(row["agent"], {})
            if (
                data.get("role") != "approval"
                or data.get("task_id") != decision_id
                or data.get("workflow_id") != gate["id"]
                or data.get("source_task") != task_id
                or data.get("source_workflow") != workflow_id
                or data.get("brief") != note["evidence"]
                or data.get("owner_id") != owner
                or agent.get("external_id") != owner
                or execution["state"] not in ("started", "completed")
            ):
                raise Error(409, "delivery_unconfirmed")
            run_id = execution.get("runtime_run_id")
            validate("Id", run_id)
            approval = dict(workflow_id=gate["id"], task_id=decision_id, run_id=run_id)
            withdrawal = dict(intent=intent, approval=approval)
            if (previous and previous != withdrawal) or _note(db, task_id) != note:
                raise Error(409, "approval_mismatch")
            # A lost DELETE response must be recoverable on the next regular sweep.
            gate["withdrawal"] = withdrawal
            _save_note(db, task_id, note)
        if status == "RUNNING":
            _api(c, "DELETE", "workflow/" + gate["id"])
            if check_child() != "TERMINATED":
                raise Error(409, "withdrawal_unconfirmed")
        with transaction(database, True) as db:
            if _note(db, task_id) != note:
                raise Error(409, "approval_mismatch")
            _followup(
                db,
                config,
                flow,
                task,
                step,
                owner,
                reason,
                recheck=note.get("role") == "recheck",
                resolved=gate,
                withdrawal=withdrawal,
            )
        return approval


def _reconcile_resolution(database, config, flow, task, step, gate):
    c = config["conductor"]
    tid = task["taskId"]
    if not gate.get("id"):
        rows = _api(
            c,
            "GET",
            "workflow/resolve_blocker/correlated/" + gate["correlation"],
            params={"includeClosed": "true", "includeTasks": "true"},
        )
        if len(rows) != 1 or rows[0]["input"] != dict(
            source_task=tid, source_workflow=flow["workflowId"]
        ):
            with _CHANGE, transaction(database, True) as db:
                note = _note(db, tid)
                if note.get("resolution") == gate and note.get("outcome") != "stalled":
                    note.update(
                        outcome="stalled",
                        evidence="Cannot confirm the resolution start. Check Conductor before retrying. "
                        + note["evidence"],
                    )
                    _handback(db, config, flow, task, step, "stalled", note["evidence"])
                    _save_note(db, tid, note)
            return
        with _CHANGE, transaction(database, True) as db:
            note = _note(db, tid)
            if note.get("resolution") != gate:
                return
            gate["id"] = rows[0]["workflowId"]
            note["resolution"] = gate
            note["outcome"] = (
                "needs_approval"
                if gate["requests"][0]["role"] == "approval"
                else "blocked"
            )
            _save_note(db, tid, note)
    child = _read(database, c, gate["id"])
    if "withdrawal" in gate and child["status"] in ("RUNNING", "TERMINATED"):
        withdraw_approval(database, config, task_id=tid, **gate["withdrawal"]["intent"])
        return
    if child["status"] == "RUNNING":
        _dispatch(database, config, child, recover=True)
        return
    results = list(_steps(c, child))
    with _CHANGE:
        with transaction(database) as db:
            note = _note(db, tid)
        if note.get("resolution") != gate:
            return
        if child["status"] == "PAUSED":
            return
        if child["status"] != "COMPLETED":
            for t, s, _ in results:
                output = t.get("outputData") or {}
                if s["role"] == "approval" and output.get("outcome") == "declined":
                    _api(
                        c,
                        "POST",
                        "tasks",
                        json=dict(
                            workflowInstanceId=flow["workflowId"],
                            taskId=tid,
                            status="FAILED_WITH_TERMINAL_ERROR",
                            outputData=output,
                        ),
                    )
                    return
            # A failed or timed-out resolver is never treated as consent.
            with transaction(database, True) as db:
                note.update(
                    outcome="stalled",
                    evidence="Resolution ended without verified inputs. "
                    + note["evidence"],
                )
                note.pop("resolution")
                note["resolved"] = gate["correlation"]
                _save_note(db, tid, note)
                _handback(db, config, flow, task, step, "stalled", note["evidence"])
            return
        evidence = []
        for t, s, owner in results:
            result = t.get("outputData") or {}
            expected = (
                {"approved"}
                if s["role"] == "approval"
                else {"completed", "blocked", "failed"}
            )
            if (
                t["status"] != "COMPLETED"
                or result.get("outcome") not in expected
                or result.get("owner_id") != owner
            ):
                raise Error(409, "unverified_resolution")
            evidence.append(
                owner + " (" + result["outcome"] + ") — " + _text(result, "evidence")
            )
        if {s["name"] for _, s, _ in results} != set(child["_owners"]):
            raise Error(409, "incomplete_resolution")
        with transaction(database, True) as db:
            _followup(
                db,
                config,
                flow,
                task,
                step,
                note["owner_id"],
                note["evidence"] + "\n\nReturned inputs:\n" + "\n".join(evidence),
                recheck=note.get("role") == "recheck",
                resolved=gate,
            )


def _report(database, config, actor, flow, body):
    c = config["conductor"]
    tid = body.get("task_id")
    validate("Id", tid)
    outcome = body.get("outcome")
    if outcome not in ("completed", "failed", "needs_approval", "blocked"):
        raise Error(422, "invalid_outcome")
    with transaction(database) as db:
        note = _note(db, tid)
    selected = next(
        (
            (t, s, owner)
            for t, s, owner in _steps(c, flow)
            if t["taskId"] == tid and s["role"] != "subworkflow"
        ),
        None,
    )
    if not selected:
        raise Error(403, "report_forbidden")
    task, step, owner = selected
    if task["status"] != "IN_PROGRESS":
        note = {}
    if actor != (note["owner_id"] if "action" in note else owner):
        raise Error(403, "report_forbidden")
    is_wait = step["role"] == "wait"
    if is_wait and (note.get("role") != "repair" or not c.get("replace_watch")):
        raise Error(403, "report_forbidden")
    if step["role"] == "approval" and outcome in ("completed", "failed"):
        approved = body.get("human_approved")
        if type(approved) is not bool or approved != (outcome == "completed"):
            raise Error(403, "human_decision_required")
        outcome = "approved" if approved else "declined"
    report = dict(outcome=outcome, evidence=_text(body, "evidence"), owner_id=actor)
    if "_owners" in flow and (
        outcome == "needs_approval"
        or step["role"] == "approval"
        and outcome not in ("approved", "declined")
    ):
        raise Error(422, "resolver_cannot_approve")
    if outcome == "completed" and (
        is_wait or (actor == owner and _next_wait(flow, step))
    ):
        watch = body.get("watch")
        if (
            not isinstance(watch, dict)
            or not 1 <= len(watch) <= 12
            or not all(
                re.fullmatch("[a-z][a-z0-9_]{0,62}", k)
                and (
                    isinstance(v, str)
                    and v.strip()
                    and len(v) <= 256
                    or type(v) is int
                    and abs(v) < 2**53
                )
                for k, v in watch.items()
            )
        ):
            raise Error(422, "invalid_watch")
        report["watch"] = watch
    elif "watch" in body:
        raise Error(422, "unexpected_watch")
    if (
        task["status"] in ("COMPLETED", "FAILED_WITH_TERMINAL_ERROR")
        and task["outputData"] == report
    ):
        return flow
    if flow["status"] != "RUNNING" or task["status"] != "IN_PROGRESS":
        raise Error(409, "step_inactive")
    with transaction(database) as db:
        _, state = snapshot(db)
        delivery = db.execute(
            """SELECT d.*, j.reserved FROM deliveries d JOIN jobs j ON j.id=d.id
            WHERE d.source=? AND d.action IN (?,?,?)
            ORDER BY (j.reserved IS NOT NULL) DESC, d.rowid DESC""",
            (
                c["source_id"],
                # A new owner or independent recheck requires its own receipt.
                tid
                if actor == owner
                and note.get("role") != "recheck"
                and not note.get("resolved")
                else None,
                note.get("action"),
                note.get("reminder"),
            ),
        ).fetchone()
        if not delivery or state["agents"][delivery["agent"]]["external_id"] != actor:
            raise Error(409, "delivery_unconfirmed")
        if _ineligible(state["agents"][delivery["agent"]], config):
            raise Error(403, "report_forbidden")
    if delivery["execution"] and json.loads(delivery["execution"])["state"] == "failed":
        raise Error(409, "execution_failed")
    if not delivery["execution"]:
        # A short run can report before the first scheduled receipt lookup.
        if (
            "rerun" not in config
            or not delivery["reserved"]
            or rerun.lookup(config, actor, delivery["reserved"])["state"]
            not in ("started", "completed")
        ):
            raise Error(409, "start_unconfirmed")
    if body.get("request_decision") or "dependencies" in body:
        if (
            is_wait
            or step["role"] == "approval"
            or "_owners" in flow
            or workflow_templates.is_builtin(c, flow["_template"])
        ):
            raise Error(403, "resolution_forbidden")
        request_resolution(
            database,
            config,
            flow,
            task,
            report,
            body.get("dependencies"),
            decision=body.get("request_decision", False),
        )
        return flow
    if "resolution" in note:
        raise Error(409, "resolution_pending")
    if outcome == "completed" and actor != owner:
        # A correction cannot complete an independent decision or an external wait.
        with transaction(database, True) as db:
            if is_wait:
                if not c["replace_watch"](
                    step["event"], note["watch"], report["watch"]
                ):
                    raise Error(422, "invalid_replacement")
                _save_note(db, tid, {"watch": report["watch"]})
            else:
                _followup(
                    db,
                    config,
                    flow,
                    task,
                    step,
                    owner,
                    report["evidence"],
                    recheck=True,
                )
        return flow
    correctable = (
        not workflow_templates.is_builtin(c, flow["_template"])
        and step["role"] != "approval"
    )
    # A peer can answer that an input is unavailable. Return that fact via
    # the join, without letting the answer complete the requesting task.
    if "_owners" not in flow and (
        outcome in ("blocked", "needs_approval") or correctable and outcome == "failed"
    ):
        state = "blocked" if outcome == "failed" else outcome
        with transaction(database, True) as db:
            if correctable and outcome != "needs_approval" and "action" not in note:
                role = (
                    c.get("repair_roles", {})
                    .get(flow["workflowName"], {})
                    .get(step["name"], step["role"])
                )
                fixer = flow["input"][role + "_id"]
                _followup(db, config, flow, task, step, fixer, report["evidence"])
            elif (
                note.get("evidence") != report["evidence"]
                # A recheck or new decision may cite exactly the same evidence.
                or note.get("outcome") != state
                or (
                    note.get("pending")
                    and isinstance(body.get("run_id"), str)
                    and db.execute(
                        "SELECT 1 FROM deliveries d JOIN jobs j ON j.id=d.id WHERE d.source=? AND d.action IN (?,?) AND j.reserved=?",
                        (
                            c["source_id"],
                            note["action"],
                            note.get("reminder"),
                            body["run_id"],
                        ),
                    ).fetchone()
                )
            ):
                # An unresolved correction stays actionable but must not wake itself in a loop.
                updated = dict(note | report, outcome=state)
                updated.pop("pending", None)
                updated.pop("reminder", None)
                _sync_notice(db, config, flow, task, step, updated)
                _save_note(db, tid, updated)
        return flow
    # The configured workflow interprets business outcomes in its own branches.
    failed = outcome == "declined" or (
        outcome == "failed"
        and "_owners" not in flow
        and not workflow_templates.is_builtin(c, flow["_template"])
    )
    wid = flow["workflowId"]
    _api(
        c,
        "POST",
        "tasks",
        json=dict(
            workflowInstanceId=wid,
            taskId=tid,
            status="FAILED_WITH_TERMINAL_ERROR" if failed else "COMPLETED",
            outputData=report,
        ),
    )
    return _read(database, c, wid)


def _open_resolutions(database, c, flow):
    for task, step, _ in _steps(c, flow):
        if task["status"] != "IN_PROGRESS":
            continue
        if step["role"] == "subworkflow" and task.get("subWorkflowId"):
            yield from _open_resolutions(database, c, _child(database, c, flow, task))
        else:
            with transaction(database) as db:
                wid = _note(db, task["taskId"]).get("resolution", {}).get("id")
            if wid and _read(database, c, wid)["status"] in ("RUNNING", "PAUSED"):
                yield wid


def invoke(database, config, action, key, body):
    c = config["conductor"]
    actor = body.get("actor_id")
    validate("Id", actor)
    admin = actor in c.get("admins", [])
    if not admin and actor not in [*_assignees(c), *c["requesters"]]:
        raise Error(403, "workflow_forbidden")
    if action == "list":
        return _list(database, config, actor)
    if action not in ("save", "start", "status", "report", "cancel"):
        raise Error(404, "not_found")
    if action != "status" and (not key or len(key) > 240):
        raise Error(422, "missing_idempotency_key")
    with _CHANGE:
        if action == "save":
            workflow_templates.publish(database, c, actor, key, body, _api)
            return _list(database, config, actor)
        if action == "start":
            flow = _start(database, config, actor, key, body)
        else:
            wid = body.get("workflow_id")
            flow = _read(database, c, wid)
            requester = flow["_root_requester"]
            if not admin and actor not in (
                *flow.get("_owners", {}).values(),
                requester,
                flow["input"]["requester_id"],
                flow["input"]["assignee_id"],
            ):
                raise Error(403, "workflow_forbidden")
            if action == "report":
                flow = _report(database, config, actor, flow, body)
            elif action == "cancel":
                if "_owners" in flow or (not admin and actor != requester):
                    raise Error(403, "cancel_forbidden")
                if flow["status"] in ("RUNNING", "PAUSED"):
                    linked = (
                        list(_open_resolutions(database, c, flow))
                        if flow["status"] == "RUNNING"
                        else []
                    )
                    _api(c, "DELETE", "workflow/" + wid)
                    for child_id in linked:
                        _api(c, "DELETE", "workflow/" + child_id)
                    flow = _read(database, c, wid)
        _finish(database, config, flow)
        return _view(database, c, flow)


def active(database, config, source, event, recipient):
    """Reject stale or transferred sends, including retries after cancellation."""
    c = config.get("conductor")
    if not c or source != c["source_id"]:
        return False
    data = event["data"]
    flow = _read(database, c, data["workflow_id"])
    if data.get("action") or data.get("reminder"):
        with transaction(database) as db:
            note = _note(db, data["task_id"])
        key = "reminder" if data.get("reminder") else "action"
        return (
            flow["status"] == "RUNNING"
            and note.get(key) == event["id"]
            and note.get("action") == data.get("action")
            and data["owner_id"] == recipient
            and note.get("outcome") != "needs_approval"
            and "resolution" not in note
            and data["root_workflow_id"] == flow["_root_id"]
            and any(
                t["taskId"] == data["task_id"]
                and t["status"] == "IN_PROGRESS"
                and s["name"] == data["step"]
                and note.get("owner_id", owner) == recipient
                for t, s, owner in _steps(c, flow)
            )
        )
    if data.get("role") == "handback":
        if (
            recipient != _notice_recipient(config, flow, data["outcome"])
            or data["owner_id"] != recipient
            or data["root_workflow_id"] != flow["_root_id"]
            or event["id"] != "return-" + _digest(data)
        ):
            return False
        if data["outcome"] not in ("blocked", "needs_approval", "stalled"):
            status = "failed" if data["outcome"] == "declined" else data["outcome"]
            return not flow.get("parentWorkflowId") and flow["status"].lower() == status
        if data["outcome"] != "stalled":
            with transaction(database) as db:
                if _note(db, data["task_id"]).get("notice") != event["id"]:
                    return False
        return flow["status"] == "RUNNING" and any(
            item["task_id"] == data["task_id"]
            and item["status"] == "IN_PROGRESS"
            and item.get("outcome") == data["outcome"]
            and item.get("evidence") == data["evidence"]
            for item in _view(database, c, flow)["steps"]
        )
    with transaction(database) as db:
        if _note(db, event["id"]).keys() & {"resolution", "resolved"}:
            return False
    return flow["status"] == "RUNNING" and any(
        t["taskId"] == event["id"]
        and t["status"] == "IN_PROGRESS"
        and step["name"] == data["step"]
        and step["role"] not in ("subworkflow", "wait")
        and owner == data["owner_id"] == recipient
        for t, step, owner in _steps(c, flow)
    )


def _prior_evidence(c, flow):
    """Carry the last completed result across the boundary into a child's first task."""
    while parent := flow.get("_parent"):
        previous = None
        for task, _, _ in _steps(c, parent):
            if task["taskId"] == flow["parentWorkflowTaskId"]:
                break
            if task["status"] == "COMPLETED":
                previous = task.get("outputData")
        if previous:
            return previous
        flow = parent


def step_activity(database, config, task, step, owner, *, recover_flow=None):
    """Observe one active leaf. Only the periodic sweep may recover deliveries."""
    tid = task["taskId"]
    sid = config["conductor"]["source_id"]
    with (
        _CHANGE if recover_flow is not None else nullcontext(),
        transaction(database, write=recover_flow is not None) as db,
    ):
        note = _note(db, tid)
        owner = note.get("owner_id", owner)
        # Older workers saved updated blockers with the first accepted notice.
        if (
            recover_flow is not None
            and note.get("notice")
            and note.get("outcome") in ("blocked", "needs_approval")
            and not note.get("pending")
        ):
            previous = note["notice"]
            _sync_notice(db, config, recover_flow, task, step, note)
            if note["notice"] != previous:
                _save_note(db, tid, note)
        if step["role"] == "approval" or note.get("outcome") == "needs_approval":
            return "needs_you", owner
        if note.get("outcome") in ("blocked", "stalled") and not note.get("pending"):
            return note["outcome"], owner
        if step["role"] == "wait" and note.get("role") != "repair":
            return "waiting", owner
        action = note.get("reminder") or note.get("action", tid)
        row = db.execute(
            """SELECT j.reserved,e.event FROM deliveries d JOIN jobs j ON j.id=d.id
            JOIN events e ON e.id=d.event_id WHERE d.source=? AND d.action=? AND j.reserved IS NOT NULL""",
            (sid, action),
        ).fetchone()
    if not row or "rerun" not in config:
        return "waiting", owner
    run = rerun.lookup(config, owner, row["reserved"], distinguish_cancelled=True)
    if run["state"] == "started":
        return "working", owner
    if run["state"] == "cancelled":
        return "blocked", owner
    if (
        run["state"] not in ("completed", "failed")
        or not run.get("finished_at")
        or recovery.clock() - datetime.fromisoformat(run["finished_at"]).timestamp()
        < 60
    ):
        return "waiting", owner
    if recover_flow is not None:
        from .dispatch import admit_handback

        # A late report may arrive during the run lookup. Recheck the exact
        # assignment here and again before sending, including across restarts.
        with _CHANGE, transaction(database, True) as db:
            if _note(db, tid) != note:
                return "waiting", owner
            if "reminder" in note:
                evidence = "The owner finished twice without a report. Leave the task open for the assigned owner."
                note.update(outcome="stalled", evidence=evidence, pending=False)
                _handback(db, config, recover_flow, task, step, "stalled", evidence)
            else:
                reminder = "remind-" + _digest(
                    [recover_flow["workflowId"], tid, action]
                )
                data = json.loads(row["event"])["data"]
                # The original resume retired the card before the owner run started.
                data.pop("withdrawn_approval", None)
                data.update(
                    reminder=True,
                    instruction=(
                        "Your last run ended without a report. Check existing evidence first. "
                        "Never repeat side effects or bypass an approval. Use workflow_report "
                        "for this exact task, including if blocked. "
                        + data.get("instruction", "")
                    ),
                )
                note["reminder"] = reminder
                admit_handback(db, sid, _event(config, reminder, data))
            _save_note(db, tid, note)
    return "stalled", owner


def _dispatch(database, config, flow, *, recover=False):
    from .dispatch import admit, dispatch

    if flow["status"] != "RUNNING":
        _finish(database, config, flow)
        return
    c = config["conductor"]
    sid = c["source_id"]
    previous = _prior_evidence(c, flow)
    for task, step, owner in _steps(c, flow):
        if task["status"] == "COMPLETED":
            previous = task.get("outputData")
        if task["status"] != "IN_PROGRESS":
            continue
        if step["role"] == "subworkflow":
            if task.get("subWorkflowId"):
                _dispatch(
                    database, config, _child(database, c, flow, task), recover=recover
                )
            continue
        tid = task["taskId"]
        validate("Id", tid)
        # Do not rebuild a previously accepted event with new payload fields.
        # A pending evaluation or delivery already belongs to the durable sweep.
        with transaction(database) as db:
            admitted = db.execute(
                "SELECT 1 FROM events WHERE source=? AND origin=? AND incoming=?",
                (sid, config["sources"][sid]["origin"], tid),
            ).fetchone()
        if admitted or step["role"] == "wait":
            if recover and "_owners" not in flow:
                with transaction(database) as db:
                    pending = _note(db, tid).get("resolution")
                if pending:
                    _reconcile_resolution(database, config, flow, task, step, pending)
                    continue
            if recover:
                step_activity(database, config, task, step, owner, recover_flow=flow)
            continue
        data = dict(
            **{k: v for k, v in flow["input"].items() if k != "bindings"},
            workflow_id=flow["workflowId"],
            root_workflow_id=flow["_root_id"],
            task_id=tid,
            step=step["name"],
            name=flow["workflowName"],
            role=step["role"],
            instruction=step.get("instruction", ""),
            owner_id=owner,
            previous=None if "_owners" in flow else previous,
        )
        if step["name"] == "approval" and step["role"] != "approval":
            data["instruction"] = (
                "This is a worker review. Report the verified result even though the "
                "step is named approval. Never make a human decision. "
                + data["instruction"]
            )
        if event_name := _next_wait(flow, step):
            data["wait_event"] = event_name
        event = _event(config, tid, data)
        eid, _ = admit(database, sid, event, config)
        dispatch(database, config, eid)


def tick(database, config, recover):
    """Repair the poll → admission gap after a crash, then claim one queued task."""
    c = config["conductor"]
    if recover:
        with transaction(database) as db:
            rows = db.execute(
                "SELECT workflow,correlation FROM workflow_starts WHERE active"
            ).fetchall()
        for wid, cid in rows:
            try:
                flow = (
                    _read(database, c, wid, root_cid=cid)
                    if wid
                    else _recover_start(database, c, cid)
                )
                _dispatch(database, config, flow, recover=True)
            except Error as exc:
                # An unconfirmed start or a revoked grant cannot stall other workflows.
                logging.getLogger(__name__).warning(
                    "Workflow recovery skipped %s (%s)", wid or cid, exc.code
                )
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code != 404:
                    raise
                logging.getLogger(__name__).warning(
                    "Workflow missing during recovery: %s", wid or cid
                )
    task = _api(
        c,
        "GET",
        "tasks/poll/" + c["task"],
        params={"workerid": "wakoba", "timeout": 100},
    )
    if task:
        _dispatch(database, config, _read(database, c, task["workflowInstanceId"]))
