"""Generate versioned Conductor definitions from a bounded, non-executable format."""

import hashlib
import json
import re

import httpx

from .common import Error
from .store import transaction

MAX_DEPTH = 6
_FIELDS = ("brief", "acceptance", "requester_id", "assignee_id")
_NAME = re.compile("[a-z][a-z0-9_]{0,62}")


def is_builtin(c, template):
    return template["name"] == c["name"] and template["version"] == 1


def _check_lineage(versions, name, version, ancestors):
    if name in ancestors or len(ancestors) >= MAX_DEPTH:
        raise Error(422, "invalid_subworkflow")
    for step in versions[name][version]["steps"]:
        if step["role"] == "subworkflow":
            _check_lineage(
                versions, step["workflow"], step["workflow_version"], ancestors | {name}
            )


def child_inputs(step, inputs):
    result = inputs.copy()
    if "requester" in step:
        result["requester_id"] = inputs["assignee_id"]
    if "assignee" in step:
        owner = inputs.get("bindings", {}).get(step["assignee"])
        if not owner:
            raise Error(422, "invalid_bindings")
        result["assignee_id"] = owner
    return result


def controls(versions, template, inputs=None, requesters=()):
    """Follow the pinned tree, skipping branches excluded by the chosen route."""
    if inputs is not None and all(
        "when" in step and step["when"] != inputs.get("route")
        for step in template["steps"]
    ):
        raise Error(422, "invalid_route")
    routes, bindings = set(), set()
    for step in template["steps"]:
        if step["role"] != "subworkflow":
            continue
        if "when" in step:
            routes.add(step["when"])
            if inputs is not None and inputs.get("route") != step["when"]:
                continue
        if "assignee" in step:
            bindings.add(step["assignee"])
        child = versions[step["workflow"]][step["workflow_version"]]
        target = child_inputs(step, inputs) if inputs is not None else None
        if target and (
            target["requester_id"] not in requesters
            or target["requester_id"] == target["assignee_id"]
        ):
            raise Error(403, "start_forbidden")
        nested_routes, nested_bindings = controls(versions, child, target, requesters)
        routes.update(nested_routes)
        bindings.update(nested_bindings)
    return routes, bindings


def fields(versions, template):
    # Legacy child definitions accept only the four original inputs.
    routes, bindings = controls(versions, template)
    result = list(_FIELDS)
    if routes:
        result.append("route")
    if bindings:
        result.append("bindings")
    return result


def catalog(database, c):
    """Use the existing mutation journal as the record of locally published versions."""
    builtin = dict(
        name=c["name"],
        description=c.get("description", c["name"]),
        version=1,
        steps=[dict(name=name, role=role) for name, role in c["steps"].items()],
    )
    result = {c["name"]: {1: builtin}}
    with transaction(database) as db:
        for row in db.execute(
            "SELECT result FROM mutations WHERE principal GLOB 'workflow:*'"
        ):
            item = json.loads(row["result"])
            result.setdefault(item["name"], {})[item["version"]] = item
    return result


def _name(value):
    if not isinstance(value, str) or not _NAME.fullmatch(value):
        raise Error(422, "invalid_name")
    return value


def _normalized(definition):
    # Only accept the defaults added by Conductor on readback. Unexpected
    # settings, changed ordering and extra executable fields must not match.
    result = dict(
        enforceSchema=True,
        inputParameters=[],
        inputTemplate={},
        maskedFields=[],
        outputParameters={},
        restartable=True,
        timeoutPolicy="ALERT_ONLY",
        timeoutSeconds=0,
        variables={},
        workflowStatusListenerEnabled=False,
    )
    result.update(definition)
    result.pop("createTime", None)
    result.pop("updateTime", None)
    defaults = dict(
        asyncComplete=False,
        decisionCases={},
        defaultCase=[],
        defaultExclusiveJoinTask=[],
        forkTasks=[],
        joinOn=[],
        loopOver=[],
        metadata={},
        onStateChange={},
        optional=False,
        permissive=False,
        startDelay=0,
    )

    def normalize(task):
        item = defaults | task
        item["decisionCases"] = {
            case: [normalize(child) for child in tasks]
            for case, tasks in item["decisionCases"].items()
        }
        return item

    result["tasks"] = [normalize(task) for task in definition["tasks"]]
    return result


def _create(c, api, definition):
    try:
        api(c, "POST", "metadata/workflow", json=definition)
        return
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code != 409 and not exc.response.is_server_error:
            raise
    except httpx.TransportError:
        pass
    # The service may have committed before the reply or our journal write.
    stored = api(
        c,
        "GET",
        "metadata/workflow/" + definition["name"],
        params={"version": definition["version"]},
    )
    if _normalized(stored) != _normalized(definition):
        raise Error(409, "definition_conflict")


def publish(database, c, actor, key, body, api):
    if actor not in c.get("admins", []):
        raise Error(403, "save_forbidden")
    name = _name(body.get("name"))
    spec = {
        k: v for k, v in body.items() if k not in ("actor_id", "run_id", "session_id")
    }
    steps = spec.get("steps")
    description = spec.get("description")
    if (
        set(spec) - {"name", "description", "steps", "version"}
        or not isinstance(steps, list)
        or not 1 <= len(steps) <= 12
        or not isinstance(description, str)
        or not description.strip()
        or len(description) > 500
    ):
        raise Error(422, "invalid_template")

    principal = "workflow:" + actor
    fingerprint = hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()
    with transaction(database) as db:
        prior = db.execute(
            "SELECT fingerprint FROM mutations WHERE principal=? AND key=?",
            (principal, key),
        ).fetchone()
    if prior:
        if prior[0] != fingerprint:
            raise Error(409, "idempotency_conflict")
        return

    versions = catalog(database, c)
    latest = max(versions.get(name, {}), default=None)
    if ("version" in spec and type(spec["version"]) is not int) or spec.get(
        "version"
    ) != latest:
        raise Error(409, "stale_version")
    spec["version"] = (latest or 0) + 1
    tasks = []
    refs = set()
    spec["steps"] = []
    for raw in steps:
        if not isinstance(raw, dict) or set(raw) - {
            "name",
            "role",
            "instruction",
            "workflow",
            "when",
            "assignee",
            "requester",
            "event",
        }:
            raise Error(422, "invalid_step")
        step = raw.copy()
        spec["steps"].append(step)
        ref = _name(step.get("name"))
        instruction = step.get("instruction")
        if ref in refs or (
            "instruction" in step
            and (
                not isinstance(instruction, str)
                or not instruction.strip()
                or len(instruction) > 1000
            )
        ):
            raise Error(422, "invalid_step")
        refs.add(ref)
        role = step.get("role")
        if "event" in step and role != "wait":
            raise Error(422, "invalid_step")
        if role == "wait":
            if (
                len(spec["steps"]) < 2
                or spec["steps"][-2]["role"] not in ("assignee", "requester")
                or set(step) != {"name", "role", "event"}
            ):
                raise Error(422, "invalid_wait")
            previous = spec["steps"][-2]["name"]
            tasks.append(
                dict(
                    name="wait",
                    type="WAIT",
                    taskReferenceName=ref,
                    inputParameters={
                        "event": _name(step["event"]),
                        "watch": "${" + previous + ".output.watch}",
                    },
                )
            )
        elif role == "subworkflow":
            child = _name(step.get("workflow"))
            if child not in versions:
                raise Error(422, "invalid_subworkflow")
            version = max(versions[child])
            _check_lineage(versions, child, version, {name})
            step["workflow_version"] = version
            inputs = {
                key: "${workflow.input." + key + "}"
                for key in fields(versions, versions[child][version])
            }
            if "assignee" in step:
                inputs["assignee_id"] = (
                    "${workflow.input.bindings." + _name(step["assignee"]) + "}"
                )
            if "requester" in step:
                if step["requester"] != "assignee" or "assignee" not in step:
                    raise Error(422, "invalid_requester")
                inputs["requester_id"] = "${workflow.input.assignee_id}"
            task = dict(
                name=child,
                type="SUB_WORKFLOW",
                taskReferenceName=ref,
                subWorkflowParam=dict(name=child, version=version),
                inputParameters=inputs,
            )
            if "when" in step:
                task = dict(
                    name="switch",
                    type="SWITCH",
                    taskReferenceName="_" + ref,
                    evaluatorType="value-param",
                    expression="route",
                    inputParameters={"route": "${workflow.input.route}"},
                    decisionCases={_name(step["when"]): [task]},
                    defaultCase=[],
                )
            tasks.append(task)
        elif role in ("requester", "assignee", "approval") and not (
            {"workflow", "when", "assignee", "requester"} & step.keys()
        ):
            tasks.append(
                dict(
                    name="human" if role == "approval" else c["task"],
                    type="HUMAN" if role == "approval" else "SIMPLE",
                    taskReferenceName=ref,
                    inputParameters={},
                )
            )
        else:
            raise Error(422, "invalid_role")
    definition = dict(
        name=name,
        version=spec["version"],
        description=description,
        schemaVersion=2,
        tasks=tasks,
        ownerEmail="workflows@example.com",
        # Roles and instructions live locally, so task shapes alone are insufficient.
        metadata={
            "wakoba": hashlib.sha256(
                json.dumps([actor, spec], sort_keys=True).encode()
            ).hexdigest()
        },
    )
    # Create only. Never overwrite another definition in the Conductor namespace.
    _create(c, api, definition)
    with transaction(database, True) as db:
        db.execute(
            "INSERT INTO mutations VALUES (?,?,?,?)",
            (principal, key, fingerprint, json.dumps(spec)),
        )
