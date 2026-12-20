"""Manual recovery commands. The caller owns the transaction and preview savepoint.

Never perform a network operation here. Recovery revalidates source evidence after
commit and immediately before dispatch, including for a manually moved delivery.
"""

import json

from . import recovery, registry
from .common import Error, validate


def _transfer_scope(state, actor, parts, body):
    if actor["role"] not in {"admin", "chief", "lead"}:
        raise Error(403, "forbidden")
    by_agent = parts[0] == "agents"
    validate("AgentTransfer" if by_agent else "SubscriptionTransfer", body)
    source = registry._agent(
        state, actor, parts[1] if by_agent else body["from_agent_id"]
    )
    target = registry._agent(state, actor, body["to_agent_id"])
    if source["id"] == target["id"]:
        raise Error(409, "same_agent")
    return source, target


def _binding_patch(rule, old, new):
    recipient = rule["recipient"].copy()
    policy = rule["delivery"].copy()
    if recipient.get("agent_id") == old:
        recipient["agent_id"] = new
    if policy.get("fallback_agent_id") == old:
        policy["fallback_agent_id"] = new
    # Transferring to the previous fallback must not create a self-loop.
    if policy.get("fallback_agent_id") == new and recipient.get("agent_id") == new:
        del policy["fallback_agent_id"]
        policy["fallback"] = "none"
    return {"recipient": recipient, "delivery": policy}


def _transfer(db, state, config, actor, parts, body, revision, query):
    source, target = _transfer_scope(state, actor, parts, body)
    registry._check_revision(source, revision)
    old, new = source["id"], target["id"]
    if target["state"] != "enabled" or target["availability"] != "available":
        raise Error(409, "target_unavailable")
    rules = state["subscriptions"]
    selected = (
        set(body["subscription_ids"])
        if "subscription_ids" in body
        else {sid for sid, rule in rules.items() if old in registry._bound(rule)}
    )
    if not selected:
        raise Error(409, "no_fixed_bindings")
    for sid in selected:
        rule = rules.get(sid)
        if not rule or not registry.can_read(state, config, actor, rule):
            raise Error(403, "outside_scope")
        if old not in registry._bound(rule):
            raise Error(409, "not_bound_to_source")

    moved = []
    if body["include_unstarted_deliveries"]:
        rows = db.execute("SELECT source,data FROM deliveries WHERE agent=?", (old,))
        for row in rows:
            item = json.loads(row["data"])
            bound = set(item.get("subscription_ids", []))
            if (
                not selected.intersection(bound)
                or item["execution_id"]
                or item["state"]
                in {"completed", "started", "cancelled", "expired", "superseded"}
            ):
                continue
            registry._source(config, actor, row["source"])
            if not selected.issuperset(bound):
                raise Error(409, "partial_coalesced_transfer")
            if not recovery.eligible(db, item):
                raise Error(409, "unconfirmed_delivery")
            moved.append(item)

    for sid in sorted(selected):
        registry.handle(
            state,
            config,
            actor,
            "PATCH",
            f"/subscriptions/{sid}",
            query,
            _binding_patch(rules[sid], old, new),
            rules[sid]["revision"],
        )
    for item in moved:
        recovery.replace(db, item, new, "transfer")
    result = registry._mutation(source, query)
    result["affected"] = len(selected) + len(moved)
    return result


def _delivery_scope(db, state, config, actor, parts, body):
    _, did, action = parts
    role = actor["role"]
    if role == "agent" and not (action == "retry" and actor.get("allow_retry") is True):
        raise Error(403, "forbidden")
    validate("Reroute" if action == "reroute" else "Reason", body)
    row = db.execute("SELECT * FROM deliveries WHERE id=?", (did,)).fetchone()
    if not row or not registry.visible(state, actor, row["agent"]):
        raise Error(404, "delivery_not_found")
    source = registry._source(config, actor, row["source"])
    item = json.loads(row["data"])
    if action == "reroute":
        target = registry._agent(state, actor, body["agent_id"])
        if source["group"] not in target["groups"]:
            raise Error(403, "group_forbidden")
        if role == "operator":
            _check_fallback(db, state, config, source, target, item)
    return item


def _check_fallback(db, state, config, source, target, item):
    # An operator may only use the approved fallback of every contributing
    # rule. Refuse if a policy changed since this delivery was routed.
    event = db.execute(
        "SELECT decision FROM events WHERE id=?", (item["event_id"],)
    ).fetchone()
    revisions = (
        json.loads(event["decision"])["subscription_revisions"]
        if event and event["decision"]
        else {}
    )
    if not item.get("subscription_ids"):
        raise Error(403, "fallback_forbidden")
    for sid in item["subscription_ids"]:
        rule = state["subscriptions"].get(sid)
        if not rule or not rule["enabled"] or revisions.get(sid) != rule["revision"]:
            raise Error(403, "fallback_forbidden")
        policy = rule["delivery"]
        if policy["fallback"] == "team_lead":
            if config.get("leads", {}).get(source["group"]) == target["external_id"]:
                continue
        if policy.get("fallback_agent_id") != target["id"]:
            raise Error(403, "fallback_forbidden")


def _recover(db, state, config, actor, parts, body, revision, query):
    item = _delivery_scope(db, state, config, actor, parts, body)
    registry._check_revision(item, revision)
    action = parts[2]
    if not recovery.eligible(db, item):
        # Recovery can request a receipt lookup without authorizing a resend.
        job = recovery.job_for(db, item)
        if not (
            action == "retry"
            and item["state"] == "dead_lettered"
            and job
            and job["mode"] == "uncertain"
        ):
            raise Error(409, "unconfirmed_delivery")
    if action == "cancel":
        result = recovery.cancel(db, item)
    elif action == "retry":
        if item["state"] not in {"failed", "dead_lettered"}:
            raise Error(409, "not_failed")
        result = recovery.retry(db, item)
    else:
        target = state["agents"][body["agent_id"]]
        if target["id"] == item["agent_id"]:
            raise Error(409, "same_agent")
        if target["state"] != "enabled" or target["availability"] != "available":
            raise Error(409, "target_unavailable")
        reason = "operator_fallback" if actor["role"] == "operator" else "reroute"
        result = recovery.replace(db, item, target["id"], reason)
    return registry._mutation(result, query)


def _operation(path):
    parts = path.removeprefix("/").split("/")
    match parts:
        case ["subscriptions", "transfer"] | ["agents", _, "transfer"]:
            return _transfer, parts
        case ["deliveries", _, "retry" | "reroute" | "cancel"]:
            return _recover, parts
        case _:
            return None, parts


def authorize_replay(db, state, config, actor, path, body):
    operation, parts = _operation(path)
    if operation is _transfer:
        _transfer_scope(state, actor, parts, body)
        for sid in body.get("subscription_ids", []):
            if sid not in state["subscriptions"] or not registry.can_read(
                state, config, actor, state["subscriptions"][sid]
            ):
                raise Error(403, "outside_scope")
    elif operation is _recover:
        _delivery_scope(db, state, config, actor, parts, body)


def handle(db, state, config, actor, method, path, query, body, revision):
    operation, parts = _operation(path)
    if method == "POST" and operation:
        return operation(db, state, config, actor, parts, body, revision, query)
    return None
