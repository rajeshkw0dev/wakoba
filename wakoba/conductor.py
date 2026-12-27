"""Optional adapter for trusted workflows. Conductor owns workflow progress."""

import hashlib
import json
import logging
import re
from threading import Lock
from urllib.parse import urlsplit

import httpx

from . import workflow_templates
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
    if template["name"] == c["name"]:
        return _digest(inputs)
    return json.dumps([template["name"], template["version"], _digest(inputs)])


def _bind(database, c, flow, *, root_only=False):
    """Only a local start or the exact native child of a local start may dispatch."""
    inputs, cid, wid = flow["input"], flow["correlationId"], flow["workflowId"]
    validate("Id", wid)
    template = (
        workflow_templates.catalog(database, c)
        .get(flow["workflowName"], {})
        .get(flow.get("workflowVersion", 1))
    )
    if (
        not template
        or inputs["requester_id"] not in c["requesters"]
        or inputs["assignee_id"] not in _assignees(c)
        or inputs["requester_id"] == inputs["assignee_id"]
    ):
        raise Error(403, "unexpected_workflow")
    flow["_template"] = template
    if parent_id := flow.get("parentWorkflowId"):
        if root_only:
            raise Error(403, "nested_subworkflow")
        parent = _read(database, c, parent_id, root_only=True)
        task = next(
            (
                t
                for t in parent["tasks"]
                if t["taskId"] == flow.get("parentWorkflowTaskId")
                and t.get("subWorkflowId") == wid
                and t["taskType"] == "SUB_WORKFLOW"
            ),
            None,
        )
        if (
            not task
            or parent["input"] != inputs
            or parent["correlationId"] != cid
            or not any(
                s["name"] == task["referenceTaskName"]
                and s.get("workflow") == template["name"]
                and s.get("workflow_version") == template["version"]
                for s in parent["_template"]["steps"]
            )
            or (
                flow["status"] == "RUNNING"
                and (parent["status"] != "RUNNING" or task["status"] != "IN_PROGRESS")
            )
        ):
            raise Error(403, "unbound_child")
        return flow
    with transaction(database, True) as db:
        linked = db.execute(
            """UPDATE workflow_starts SET workflow=?,active=? WHERE correlation=?
            AND fingerprint=? AND (workflow IS NULL OR workflow=?)""",
            (
                wid,
                flow["status"] in ("RUNNING", "PAUSED"),
                cid,
                _identity(c, template, inputs),
                wid,
            ),
        )
        if not linked.rowcount:
            raise Error(404, "workflow_not_found")
    return flow


def _read(database, c, wid, *, root_only=False):
    validate("Id", wid)
    flow = _api(c, "GET", "workflow/" + wid, params={"includeTasks": "true"})
    if flow["workflowId"] != wid:
        raise Error(409, "workflow_mismatch")
    return _bind(database, c, flow, root_only=root_only)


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
    if len(rows) != 1 or rows[0]["correlationId"] != cid:
        raise Error(409, "start_unconfirmed")
    return _bind(database, c, rows[0], root_only=True)


def _start(database, config, actor, key, body):
    c = config["conductor"]
    assignee = body.get("assignee_id", c["assignee_id"])
    if not isinstance(body.get("name"), str):
        raise Error(422, "invalid_name")
    versions = workflow_templates.catalog(database, c).get(body["name"])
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
    cid = _digest([actor, key])
    with transaction(database, True) as db:
        prior = db.execute(
            "SELECT * FROM workflow_starts WHERE correlation=?", (cid,)
        ).fetchone()
        if not prior:
            if assignee not in roster or actor not in roster:
                raise Error(403, "participant_unavailable")
            db.execute(
                "INSERT INTO workflow_starts VALUES (?,?,NULL,1)",
                (cid, _identity(c, template, inputs)),
            )
    if prior:
        if prior["fingerprint"].startswith("["):
            template = versions.get(json.loads(prior["fingerprint"])[1])
        if not template or prior["fingerprint"] != _identity(c, template, inputs):
            raise Error(409, "idempotency_conflict")
        if prior["workflow"]:
            return _read(database, c, prior["workflow"])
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
            return _read(database, c, wid)
    return _recover_start(database, c, cid)


def _steps(c, flow):
    for task in flow["tasks"]:
        if task["taskType"] not in (c["task"], "SUB_WORKFLOW"):
            continue
        name = task["referenceTaskName"]
        if flow["workflowName"] == c["name"]:
            name = re.sub(r"__\d+$", "", name)
        step = next((s for s in flow["_template"]["steps"] if s["name"] == name), None)
        if not step or (step["role"] == "subworkflow") != (
            task["taskType"] == "SUB_WORKFLOW"
        ):
            raise Error(409, "unknown_step")
        owner = flow["input"][
            "assignee_id" if step["role"] == "assignee" else "requester_id"
        ]
        yield task, step, owner


def _view(database, c, flow):
    steps = []
    with transaction(database) as db:
        _, state = snapshot(db)
        names = {a["external_id"]: a["name"] for a in state["agents"].values()}
        for task, step, owner in _steps(c, flow):
            tid = task["taskId"]
            note = db.execute(
                "SELECT note FROM workflow_notes WHERE task=?", (tid,)
            ).fetchone()
            report = task.get("outputData") or (json.loads(note[0]) if note else {})
            steps.append(
                dict(
                    task_id=tid,
                    **step,
                    **(
                        {"child_workflow_id": task["subWorkflowId"]}
                        if task.get("subWorkflowId")
                        else {}
                    ),
                    owner_id=owner,
                    owner_name=names.get(owner, owner),
                    status=task["status"],
                    **{k: report[k] for k in ("outcome", "evidence") if k in report},
                )
            )
    return dict(
        workflow_id=flow["workflowId"],
        name=flow["workflowName"],
        version=flow["_template"]["version"],
        **(
            {"parent_workflow_id": flow["parentWorkflowId"]}
            if flow.get("parentWorkflowId")
            else {}
        ),
        status=flow["status"],
        brief=flow["input"]["brief"],
        acceptance=flow["input"]["acceptance"],
        steps=steps,
    )


def _report(database, config, actor, flow, body):
    c = config["conductor"]
    tid = body.get("task_id")
    validate("Id", tid)
    outcome = body.get("outcome")
    if outcome not in ("completed", "failed", "needs_approval", "blocked"):
        raise Error(422, "invalid_outcome")
    selected = next(
        (
            (t, s)
            for t, s, owner in _steps(c, flow)
            if t["taskId"] == tid and actor == owner and s["role"] != "subworkflow"
        ),
        None,
    )
    if not selected:
        raise Error(403, "report_forbidden")
    task, step = selected
    if step["role"] == "approval" and outcome in ("completed", "failed"):
        approved = body.get("human_approved")
        if type(approved) is not bool or approved != (outcome == "completed"):
            raise Error(403, "human_decision_required")
        outcome = "approved" if approved else "declined"
    report = dict(outcome=outcome, evidence=_text(body, "evidence"), owner_id=actor)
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
            WHERE d.source=? AND d.action=?""",
            (c["source_id"], tid),
        ).fetchone()
        if not delivery or state["agents"][delivery["agent"]]["external_id"] != actor:
            raise Error(409, "delivery_unconfirmed")
        if _ineligible(state["agents"][delivery["agent"]], config):
            raise Error(403, "report_forbidden")
    if delivery["execution"] and json.loads(delivery["execution"])["state"] == "failed":
        raise Error(409, "execution_failed")
    if not delivery["execution"]:
        # A short run can report before the first scheduled receipt lookup.
        from . import rerun

        if (
            "rerun" not in config
            or not delivery["reserved"]
            or rerun.lookup(config, actor, delivery["reserved"])["state"]
            not in ("started", "completed")
        ):
            raise Error(409, "start_unconfirmed")
    if outcome in ("blocked", "needs_approval"):
        with transaction(database, True) as db:
            db.execute(
                "INSERT OR REPLACE INTO workflow_notes VALUES (?,?)",
                (tid, json.dumps(report)),
            )
        return flow
    # The configured workflow interprets business outcomes in its own branches.
    failed = flow["workflowName"] != c["name"] and outcome in ("failed", "declined")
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
            requester = flow["input"]["requester_id"]
            if not admin and actor not in (requester, flow["input"]["assignee_id"]):
                raise Error(403, "workflow_forbidden")
            if action == "report":
                flow = _report(database, config, actor, flow, body)
            elif action == "cancel":
                if not admin and actor != requester:
                    raise Error(403, "cancel_forbidden")
                if flow["status"] in ("RUNNING", "PAUSED"):
                    _api(c, "DELETE", "workflow/" + wid)
                    flow = _read(database, c, wid)
        return _view(database, c, flow)


def active(database, config, source, event, recipient):
    """Reject stale or transferred sends, including retries after cancellation."""
    c = config.get("conductor")
    if not c or source != c["source_id"]:
        return False
    data = event["data"]
    flow = _read(database, c, data["workflow_id"])
    return flow["status"] == "RUNNING" and any(
        t["taskId"] == event["id"]
        and t["status"] == "IN_PROGRESS"
        and step["name"] == data["step"]
        and step["role"] != "subworkflow"
        and owner == data["owner_id"] == recipient
        for t, step, owner in _steps(c, flow)
    )


def _dispatch(database, config, flow):
    from .dispatch import admit, dispatch

    if flow["status"] != "RUNNING":
        return
    c = config["conductor"]
    sid = c["source_id"]
    previous = None
    for task, step, owner in _steps(c, flow):
        if task["status"] == "COMPLETED":
            previous = task["outputData"]
        if task["status"] != "IN_PROGRESS":
            continue
        if step["role"] == "subworkflow":
            if task.get("subWorkflowId"):
                _dispatch(database, config, _read(database, c, task["subWorkflowId"]))
            continue
        tid = task["taskId"]
        validate("Id", tid)
        # Do not rebuild a previously accepted event with new payload fields.
        # A pending evaluation or delivery already belongs to the durable sweep.
        with transaction(database) as db:
            if db.execute(
                "SELECT 1 FROM events WHERE source=? AND origin=? AND incoming=?",
                (sid, config["sources"][sid]["origin"], tid),
            ).fetchone():
                continue
        data = dict(
            **flow["input"],
            workflow_id=flow["workflowId"],
            task_id=tid,
            step=step["name"],
            name=flow["workflowName"],
            role=step["role"],
            instruction=step.get("instruction", ""),
            owner_id=owner,
            previous=previous,
        )
        event = dict(
            specversion="1.0",
            id=tid,
            type="generic.event",
            source=config["sources"][sid]["origin"],
            subject="wakoba.workflow",
            time=now(),
            datacontenttype="application/json",
            data=data,
        )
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
                    _read(database, c, wid) if wid else _recover_start(database, c, cid)
                )
                _dispatch(database, config, flow)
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
