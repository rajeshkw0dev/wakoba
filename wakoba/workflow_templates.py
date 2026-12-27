"""Generate versioned Conductor definitions from a bounded, non-executable format."""

import hashlib
import json
import re

import httpx

from .common import Error
from .store import transaction

_FIELDS = ("brief", "acceptance", "requester_id", "assignee_id")
_NAME = re.compile("[a-z][a-z0-9_]{0,62}")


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
    result["tasks"] = [{**defaults, **task} for task in definition["tasks"]]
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
    if name == c["name"]:
        raise Error(403, "reserved_name")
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
        if role == "subworkflow":
            child = _name(step.get("workflow"))
            if child in (name, c["name"]) or child not in versions:
                raise Error(422, "invalid_subworkflow")
            version = max(versions[child])
            if any(
                s["role"] == "subworkflow" for s in versions[child][version]["steps"]
            ):
                raise Error(422, "nested_subworkflow")
            step["workflow_version"] = version
            tasks.append(
                dict(
                    name=child,
                    type="SUB_WORKFLOW",
                    taskReferenceName=ref,
                    subWorkflowParam=dict(name=child, version=version),
                    inputParameters={
                        field: "${workflow.input." + field + "}" for field in _FIELDS
                    },
                )
            )
        elif role in ("requester", "assignee", "approval") and "workflow" not in step:
            tasks.append(
                dict(
                    name=c["task"],
                    type="SIMPLE",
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
