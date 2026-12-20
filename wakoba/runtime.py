"""Runtime reconciliation. Network calls are always outside the registry lock."""

import json

from . import registry, rerun
from .common import Error, validate
from .store import audit, snapshot, transaction


def health(db, state, config, actor, allowed):
    visible = {key for key in state["agents"] if registry.visible(state, actor, key)}
    pending = failed = 0
    for row in db.execute(
        "SELECT agent,source,json_extract(data,'$.state') AS state FROM deliveries"
    ):
        if row["agent"] not in visible or not allowed(config, actor, row["source"]):
            continue
        pending += row["state"] in {"queued", "sent", "accepted"}
        failed += row["state"] in {"failed", "dead_lettered"}
    active = sum(
        state["agents"][key]["state"] == "enabled"
        and state["agents"][key]["availability"] in {"available", "busy"}
        for key in visible
    )
    degraded = (
        failed
        or visible.intersection(state.get("pending_runtime", {}))
        or any(
            state["agents"][key]["state"] == "enabled"
            and state["agents"][key]["availability"] in {"unknown", "offline"}
            for key in visible
        )
    )
    return dict(
        status="degraded" if degraded else "healthy",
        active_agents=active,
        pending_deliveries=pending,
        failed_deliveries=failed,
    )


def reconcile(state, config, actor, body, revision, query, roster):
    if actor["role"] not in {"admin", "chief"}:
        raise Error(403, "forbidden")
    validate("Reconcile", body)
    if body["destination_id"] != config["destination_id"]:
        raise Error(403, "destination_forbidden")
    if "rerun" not in config:
        raise Error(409, "runtime_not_configured")
    current = state.get("destination_revision", 1)
    registry._check_revision({"revision": current}, revision)
    if roster is None:
        raise NeedRoster
    count = 0
    warnings = []
    pending = state.get("pending_runtime", {})
    for key, agent in state["agents"].items():
        remote = roster.get(agent["external_id"])
        # Retirement freezes the identity. A prior PATCH may still need confirmation.
        confirmed = (
            key in pending and remote is not None and remote["enabled"] is pending[key]
        )
        if confirmed:
            del pending[key]
        elif key in pending:
            warnings.append(f"{key}: runtime update unconfirmed")
        if agent["state"] == "retired":
            count += int(confirmed)
            continue
        updated = dict(agent, availability="unknown")
        if remote:
            updated.update(
                name=remote["name"],
                availability=remote["availability"] if remote["enabled"] else "offline",
            )
        if updated["availability"] == "unknown":
            warnings.append(f"{key}: runtime unknown")
        # An interrupted resume requires a new explicit resume.
        if confirmed and updated == agent:
            count += 1
        if updated != agent:
            updated["revision"] += 1
            validate("agent", updated)
            state["agents"][key] = updated
            count += 1
    state["destination_revision"] = current + 1
    return dict(
        resource_id=config["destination_id"],
        revision=current + 1,
        affected=count,
        warnings=warnings,
        conflicts=[],
    )


class NeedRoster(Exception):
    """Release the transaction before requesting a fresh snapshot."""


def stage(state, config, actor, path, result, roster):
    agent = state["agents"][result["resource_id"]]
    external = agent["external_id"]
    enabled = path.endswith("/resume")
    if actor.get("runtime_control") is True:
        if external not in config["rerun"]["tokens"]:
            raise Error(403, "runtime_forbidden")
        agent["state"] = "paused"
        agent["availability"] = "unknown"
        state.setdefault("pending_runtime", {})[agent["id"]] = enabled
        result["warnings"].append("routing paused until runtime update confirmed")
        return external, enabled
    if enabled:
        if roster is None:
            raise NeedRoster
        row = roster.get(external)
        if (
            not row
            or not row["enabled"]
            or row["availability"] not in {"available", "busy"}
            or agent["id"] in state.get("pending_runtime", {})
        ):
            raise Error(409, "runtime_unavailable")
        agent["availability"] = row["availability"]


def finish(database, config, actor, key, result, external, enabled):
    # The paused state and conservative replay response are already durable.
    try:
        confirmed = rerun.set_enabled(config, external, enabled)
        row = rerun.agents(config).get(external) if confirmed and enabled else None
        if enabled:
            confirmed = (
                row and row["enabled"] and row["availability"] in {"available", "busy"}
            )
    except Error:
        confirmed = False
    aid = result["resource_id"]
    with transaction(database, True) as db:
        _, state = snapshot(db)
        agent = state["agents"][aid]
        if (
            confirmed
            and agent["revision"] == result["revision"]
            and state.get("pending_runtime", {}).get(aid) is enabled
        ):
            del state["pending_runtime"][aid]
            agent.update(
                state="enabled" if enabled else "paused",
                availability=row["availability"] if enabled else "offline",
            )
            result["warnings"].clear()
            db.execute(
                "UPDATE registry SET version=version+1,data=?", (json.dumps(state),)
            )
            db.execute(
                "UPDATE mutations SET result=? WHERE principal=? AND key=?",
                (json.dumps(dict(actor=actor, response=result)), actor["id"], key),
            )
        audit(
            db,
            actor,
            "runtime_enable" if enabled else "runtime_disable",
            "partial" if result["warnings"] else "confirmed",
            aid,
            result["revision"],
        )
    return result
