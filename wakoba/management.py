"""Authenticated management operations shared by REST and the stdio adapter."""

import hashlib
import json
import re
from threading import Lock

from . import controls, registry, rerun, routing, runtime
from .common import Error, page, validate
from .store import audit, snapshot, transaction

# One process per workspace. Serialize lifecycle changes across the remote PATCH
# without holding a SQLite transaction or blocking reads and dispatch.
_lifecycle = Lock()


def allowed(config, actor, sid):
    src = config["sources"].get(sid)
    return (
        src
        and registry.source_allowed(actor, sid)
        and (actor["role"] != "lead" or src["group"] in actor["groups"])
    )


def simulate(state, config, actor, body):
    validate("SimulationInput", body)
    sid = body["source_id"]
    if not allowed(config, actor, sid):
        raise Error(403, "source_forbidden")
    if assumption := body.get("assume"):
        aid = assumption["agent_id"]
        if not registry.visible(state, actor, aid):
            raise Error(403, "agent_forbidden")
        state["agents"][aid]["state"] = assumption["state"]
    decision = routing.decide(state, config, sid, body["event"])
    if any(not registry.visible(state, actor, aid) for aid in decision["agent_ids"]):
        raise Error(403, "outside_scope")
    if any(
        not registry.can_read(state, config, actor, state["subscriptions"][sid])
        for sid in decision["subscription_ids"]
    ):
        raise Error(403, "outside_scope")
    return decision


def history(db, state, config, actor, path, query):
    def readable_rules(record):
        # Historical delivery evidence survives a rule deletion or transfer.
        # Only show scoped readers references they can still inspect.
        if actor["role"] in {"lead", "agent"}:
            record["subscription_ids"] = [
                sid
                for sid in record["subscription_ids"]
                if (sub := state["subscriptions"].get(sid))
                and registry.can_read(state, config, actor, sub)
            ]
        return record

    parts = path.strip("/").split("/")
    if path == "/audit":
        if actor["role"] not in {"admin", "chief", "operator"}:
            raise Error(403, "forbidden")
        rows = [
            json.loads(r[0])
            for r in db.execute("SELECT data FROM audit ORDER BY rowid DESC")
        ]
        return page(rows, actor, path, query)
    if (
        parts[0] == "events"
        and len(parts) <= 3
        and (len(parts) < 3 or parts[2] == "trace")
    ):
        items = []
        for row in db.execute(
            "SELECT * FROM events WHERE (? IS NULL OR id=?) ORDER BY rowid DESC",
            (parts[1],) * 2 if len(parts) > 1 else (None, None),
        ):
            if not allowed(config, actor, row["source"]):
                continue
            event = json.loads(row["event"])
            fields = dict(
                source_id=row["source"],
                event_type=event["type"],
                repository=event["data"].get("repository"),
                pull_request=event["data"].get("pull_request"),
            )
            if any(k in query and str(v) != query[k] for k, v in fields.items()):
                continue
            decision = json.loads(row["decision"]) if row["decision"] else {}
            ids = decision.get("agent_ids", [])
            if actor["role"] in {"lead", "agent"} and (
                not ids or not all(registry.visible(state, actor, i) for i in ids)
            ):
                continue
            # Generic input is opaque and may contain sensitive fields.
            if event["type"] == "generic.event":
                event["data"] = {}
            result = dict(event_id=row["id"], event=event)
            if len(parts) == 3:
                if not decision:
                    raise Error(503, "evaluation_pending")
                deliveries = [
                    readable_rules(json.loads(d[0]))
                    for d in db.execute(
                        "SELECT data FROM deliveries WHERE event_id=?", (row["id"],)
                    )
                ]
                deliveries = [
                    d
                    for d in deliveries
                    if registry.visible(state, actor, d["agent_id"])
                ]
                if actor["role"] in {"lead", "agent"}:
                    decision.pop("initial_agent_ids", None)
                    readable_rules(decision)
                    decision["subscription_revisions"] = {
                        sid: decision["subscription_revisions"][sid]
                        for sid in decision["subscription_ids"]
                    }
                result.update(
                    **decision, source_id=row["source"], deliveries=deliveries
                )
            if len(parts) > 1:
                return result
            items.append(result)
        if len(parts) == 1:
            return page(items, actor, path, query)
    if len(parts) == 3 and parts[0] == "deliveries" and parts[2] == "recovery":
        delivery = history(db, state, config, actor, "/deliveries/" + parts[1], {})
        did = delivery["id"]
        job = db.execute(
            "SELECT mode,due,deadline,transport,ack,parent FROM jobs WHERE id=?", (did,)
        ).fetchone()
        if not job:
            raise Error(404, "not_found")
        job = dict(job)
        if job["parent"]:
            parent = db.execute(
                "SELECT agent FROM deliveries WHERE id=?", (job["parent"],)
            ).fetchone()
            if not parent or not registry.visible(state, actor, parent["agent"]):
                job["parent"] = None
        records = []
        for entry in db.execute(
            "SELECT * FROM observations WHERE delivery=? ORDER BY rowid", (did,)
        ):
            revisions = json.loads(entry["revisions"]) or {}
            records.append(
                dict(
                    at=entry["at"],
                    outcome=entry["outcome"],
                    attempt=entry["attempt"],
                    revisions={
                        k: v
                        for k, v in revisions.items()
                        if k in delivery["subscription_ids"]
                    },
                )
            )
        incident = db.execute(
            "SELECT at,reason FROM incidents WHERE delivery=?", (did,)
        ).fetchone()
        return dict(
            **dict(job),
            delivery_id=did,
            observations=records,
            incident=dict(incident) if incident else None,
        )
    if parts[0] in {"deliveries", "executions"} and len(parts) <= 2:
        items = []
        for row in db.execute("SELECT * FROM deliveries ORDER BY rowid DESC"):
            if not allowed(config, actor, row["source"]) or not registry.visible(
                state, actor, row["agent"]
            ):
                continue
            item = readable_rules(json.loads(row["data"]))
            if parts[0] == "executions":
                if not row["execution"] or len(parts) != 2:
                    continue
                item = json.loads(row["execution"])
            if len(parts) == 2 and item["id"] == parts[1]:
                return item
            if len(parts) == 1 and all(
                k not in query or query[k] == item[k]
                for k in ("event_id", "agent_id", "state")
            ):
                items.append(item)
        if len(parts) == 1 and parts[0] == "deliveries":
            return page(items, actor, path, query)
    raise Error(404, "not_found")


def manage(database, config, actor, method, path, query, body, headers):
    from .mcp import ADMIN_TOOLS, READ_TOOLS, RECOVERY_TOOLS, WRITE_TOOLS

    writer = actor["role"] in {"admin", "chief", "lead"}
    can_recover = (
        writer or actor["role"] == "operator" or actor.get("allow_retry") is True
    )
    if method == "GET" and path == "/capabilities":
        return dict(
            sources=[s for s in config["sources"] if allowed(config, actor, s)],
            destinations=[config["destination_id"]],
            transports=["outpost" if "outpost" in config else "http"],
            permissions=list(READ_TOOLS)
            + (list(WRITE_TOOLS) if writer else [])
            + (
                list(ADMIN_TOOLS)
                if "rerun" in config and actor["role"] in {"admin", "chief"}
                else []
            )
            + (list(RECOVERY_TOOLS) if can_recover else []),
        )
    if method == "GET" or (
        method == "POST"
        and path in {"/subscriptions/simulate", "/subscriptions/validate"}
    ):
        with transaction(database) as db:
            _, state = snapshot(db)
            if method == "GET" and path == "/health":
                return runtime.health(db, state, config, actor, allowed)
            if method == "GET" and path.split("/")[1] in {
                "events",
                "deliveries",
                "executions",
                "audit",
            }:
                return history(db, state, config, actor, path, query)
        if method == "POST" and path == "/subscriptions/simulate":
            return simulate(state, config, actor, body)
        return registry.handle(state, config, actor, method, path, query, body, None)

    args = (
        database,
        config,
        actor,
        method,
        path,
        query,
        body,
        headers,
        writer,
        can_recover,
    )
    if "rerun" in config and path.startswith("/agents"):
        with _lifecycle:
            try:
                return _mutate(*args)
            except runtime.NeedRoster:
                try:
                    roster = rerun.agents(config)
                except Error as exc:
                    with transaction(database, True) as db:
                        audit(db, actor, f"{method} {path}", exc.code)
                    raise
                return _mutate(*args, roster=roster)
    return _mutate(*args)


def _mutate(
    database,
    config,
    actor,
    method,
    path,
    query,
    body,
    headers,
    writer,
    can_recover,
    roster=None,
):
    pending = None
    action = f"{method} {path}"
    with transaction(database, True) as db:
        db.execute("SAVEPOINT mutation")
        try:
            if not writer and not (can_recover and path.startswith("/deliveries/")):
                raise Error(403, "forbidden")
            key = headers.get("idempotency-key", "").strip()
            if not 1 <= len(key) <= 200 or query.get("dry_run", "false") not in (
                "true",
                "false",
            ):
                raise Error(400, "invalid_mutation")
            match = headers.get("if-match")
            if match is not None and not re.fullmatch(r'"[1-9][0-9]{0,17}"', match):
                raise Error(400, "invalid_revision")
            revision = int(match[1:-1]) if match else None
            principal = actor["id"]
            fingerprint = hashlib.sha256(
                json.dumps([action, query, match, body], sort_keys=True).encode()
            ).hexdigest()
            prior = db.execute(
                "SELECT * FROM mutations WHERE principal=? AND key=?", (principal, key)
            ).fetchone()
            _, state = snapshot(db)
            if prior:
                if prior["fingerprint"] != fingerprint:
                    raise Error(409, "idempotency_conflict")
                record = json.loads(prior["result"])
                result = record["response"]
                rid = result["resource_id"]
                if record["actor"] != actor or (
                    rid in state["agents"] and not registry.visible(state, actor, rid)
                ):
                    raise Error(403, "scope_changed")
                controls.authorize_replay(db, state, config, actor, path, body)
                if rid in state["subscriptions"]:
                    registry.handle(
                        state,
                        config,
                        actor,
                        "GET",
                        f"/subscriptions/{rid}",
                        {},
                        None,
                        None,
                    )
            else:
                args = state, config, actor, method, path, query, body, revision
                if method == "POST" and path == "/agents/reconcile":
                    result = runtime.reconcile(
                        state, config, actor, body, revision, query, roster
                    )
                else:
                    result = controls.handle(db, *args)
                if result is None:
                    result = registry.handle(*args)
                result["dry_run"] = query.get("dry_run") == "true"
                if (
                    "rerun" in config
                    and method == "POST"
                    and re.fullmatch(r"/agents/[^/]+/(pause|resume)", path)
                ):
                    pending = runtime.stage(state, config, actor, path, result, roster)
                    if result["dry_run"]:
                        pending = None
                validate("Mutation", result)
                if result["dry_run"]:
                    db.execute("ROLLBACK TO mutation")
                elif not path.startswith("/deliveries/"):
                    db.execute(
                        "UPDATE registry SET version=version+1,data=?",
                        (json.dumps(state),),
                    )
                db.execute(
                    "INSERT INTO mutations VALUES (?,?,?,?)",
                    (
                        principal,
                        key,
                        fingerprint,
                        json.dumps(dict(actor=actor, response=result)),
                    ),
                )
            audit(
                db,
                actor,
                action,
                "replayed" if prior else "preview" if result["dry_run"] else "applied",
                result["resource_id"],
                result["revision"],
            )
            if not pending:
                return result
        except Error as exc:
            db.execute("ROLLBACK TO mutation")
            audit(db, actor, action, exc.code)
            error = exc
            pending = None
    if pending:
        return runtime.finish(database, config, actor, key, result, *pending)
    raise error
