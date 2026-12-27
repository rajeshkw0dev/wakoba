"""Admit and evaluate independently of sending. No network I/O under a write lock."""

import hashlib
import json

import httpx

from . import alerts, migration, recovery, routing
from .common import Error, now, uid, validate
from .store import snapshot, transaction


def _fingerprint(event):
    meaningful = {k: v for k, v in event.items() if k != "time"}
    return hashlib.sha256(json.dumps(meaningful, sort_keys=True).encode()).hexdigest()


def admit_alerts(database, source_id, events, config):
    with transaction(database, True) as db:
        mode = migration.owner(db, source_id, "grafana")
        if mode == "shadow":
            version, state = snapshot(db)
            return [
                migration.shadow_alert(
                    db, config, source_id, event, _fingerprint(event), version, state
                )
                for event in events
            ]
        if mode != "direct":
            raise Error(409, "unsupported_boundary")
        results = []
        for event in events:
            identity = source_id, event["source"], event["id"]
            eid, duplicate = _admit_live(
                db, source_id, event, identity, _fingerprint(event)
            )
            if not duplicate:
                reason = alerts.transition(
                    db,
                    source_id,
                    event,
                    config["sources"][source_id].get("quiet_seconds", 0),
                )
                if reason:
                    decision = dict(
                        decision="ignore",
                        reason=reason,
                        agent_ids=[],
                        subscription_ids=[],
                        subscription_revisions={},
                        initial_agent_ids=[],
                    )
                    db.execute(
                        "UPDATE events SET decision=? WHERE id=?",
                        (json.dumps(decision), eid),
                    )
                    db.execute("DELETE FROM evaluations WHERE id=?", (eid,))
            results.append((eid, duplicate))
        return results


def admit(database, source_id, event, config=None):
    validate("event", event)
    identity = source_id, event["source"], event["id"]
    fingerprint = _fingerprint(event)
    with transaction(database, True) as db:
        kind = migration.family(event)
        mode = migration.owner(db, source_id, kind)
        if mode == "live" and (
            receipt := migration.claimed(db, source_id, kind, event)
        ):
            return receipt, True
        if mode in ("live", "direct"):
            return _admit_live(db, source_id, event, identity, fingerprint)
    return migration.shadow(database, config, source_id, event, fingerprint, mode)


def admit_handback(db, source_id, event):
    """Keep a workflow return and its causing state change in one transaction."""
    validate("event", event)
    identity = source_id, event["source"], event["id"]
    mode = migration.owner(db, source_id, migration.family(event))
    if mode == "direct" or (
        mode == "live" and not migration.claimed(db, source_id, "generic", event)
    ):
        _admit_live(db, source_id, event, identity, _fingerprint(event))


def _admit_live(db, source_id, event, identity, fingerprint):
    prior = db.execute(
        "SELECT id,fingerprint FROM events WHERE source=? AND origin=? AND incoming=?",
        identity,
    ).fetchone()
    if prior:
        if prior["fingerprint"] != fingerprint:
            raise Error(409, "conflicting_event")
        return prior["id"], True
    eid = uid("evt")
    db.execute(
        "INSERT INTO events VALUES (?,?,?,?,?,?,NULL)",
        (eid, *identity, fingerprint, json.dumps(event)),
    )
    db.execute(
        "INSERT INTO evaluations VALUES (?,?,?)",
        (eid, recovery.clock(), recovery.clock() + recovery.WINDOW),
    )
    return eid, False


def evaluate(state, config, source, event, *, recipient_rules=None):
    try:
        result = routing.decide(
            state, config, source, event, recipient_rules=recipient_rules
        )
        validate("Simulation", result)
        return result
    except (httpx.HTTPError, Error, ValueError, KeyError, TypeError):
        return dict(
            decision="blocked",
            reason="verification_failed",
            agent_ids=[],
            subscription_ids=[],
        )


def dispatch(database, config, eid):
    with transaction(database) as db:
        row = db.execute("SELECT * FROM events WHERE id=?", (eid,)).fetchone()
        version, state = snapshot(db)
    if not row or row["decision"]:
        return
    source, event = row["source"], json.loads(row["event"])
    initial = evaluate(state, config, source, event)
    recipient_rules = {}
    final = initial
    if initial["agent_ids"]:
        with transaction(database) as db:
            version, state = snapshot(db)
        final = evaluate(state, config, source, event, recipient_rules=recipient_rules)
    pending = []
    with transaction(database, True) as db:
        if db.execute("SELECT decision FROM events WHERE id=?", (eid,)).fetchone()[0]:
            return
        task = db.execute("SELECT * FROM evaluations WHERE id=?", (eid,)).fetchone()
        if not task:
            return
        if recovery.clock() >= task["deadline"]:
            final = dict(
                decision="blocked",
                reason="evaluation_expired",
                agent_ids=[],
                subscription_ids=[],
            )
        elif final["reason"] == "provider_unavailable" or snapshot(db)[0] != version:
            db.execute(
                "UPDATE evaluations SET due=? WHERE id=?",
                (min(task["deadline"], recovery.clock() + 30), eid),
            )
            return
        db.execute("DELETE FROM evaluations WHERE id=?", (eid,))
        if source not in config["sources"]:
            final = dict(
                decision="blocked",
                reason="source_removed",
                agent_ids=[],
                subscription_ids=[],
            )
        revisions = {
            sid: state["subscriptions"][sid]["revision"]
            for sid in final["subscription_ids"]
        }
        decision = {
            **final,
            "subscription_revisions": revisions,
            "initial_agent_ids": initial["agent_ids"],
        }
        db.execute(
            "UPDATE events SET decision=? WHERE id=?", (json.dumps(decision), eid)
        )
        if final["decision"] not in ("route", "reroute"):
            return
        for aid in set(final["agent_ids"]):
            delivery = dict(
                id=uid("del"),
                event_id=eid,
                agent_id=aid,
                destination_id=config["destination_id"],
                state="queued",
                attempts=0,
                revision=1,
                execution_id=None,
                receipt_id=None,
                subscription_ids=sorted(recipient_rules[aid]),
                reason=final["reason"],
                created_at=now(),
                updated_at=now(),
            )
            ack = state["subscriptions"][delivery["subscription_ids"][0]]["delivery"][
                "acknowledgement"
            ]
            if recovery.enqueue(
                db, delivery, source, routing.action_key(event), config, ack
            ):
                db.execute(
                    "UPDATE jobs SET deadline=? WHERE id=?",
                    (task["deadline"], delivery["id"]),
                )
                pending.append(delivery["id"])
    for did in pending:
        process(database, config, did)


def claim(db, did):
    """Fence the validation and I/O separately. A lost send can only resume as lookup."""
    at = recovery.clock()
    changed = db.execute(
        """UPDATE jobs SET lease=?,fence=fence+1
                            WHERE id=? AND due<=? AND lease<=?""",
        (at + 45, did, at, at),
    )
    if not changed.rowcount:
        return None
    return db.execute(
        """SELECT j.*,d.data,d.source,e.event FROM jobs j JOIN deliveries d ON j.id=d.id
                      JOIN events e ON e.id=d.event_id WHERE j.id=?""",
        (did,),
    ).fetchone()


def owns(db, job):
    return db.execute(
        "SELECT 1 FROM jobs WHERE id=? AND fence=? AND lease>?",
        (job["id"], job["fence"], recovery.clock()),
    ).fetchone()


def process(database, config, did):
    from . import transport

    with transaction(database, True) as db:
        job = claim(db, did)
        if not job:
            return
        version, state = snapshot(db)
        d = json.loads(job["data"])
        if job["mode"] != "lookup" and migration.owner(
            db, job["source"], migration.family(json.loads(job["event"]))
        ) not in {"direct", "live"}:
            recovery.stop(db, d, "dispatch_disabled")
            return
        if (
            job["transport"] != ("outpost" if "outpost" in config else "http")
            or job["binding"] != recovery.binding(config)
            or d["destination_id"] != config["destination_id"]
        ):
            recovery.stop(db, d, "transport_changed")
            return
    if job["mode"] == "lookup":
        if "rerun" in config:
            from . import rerun

            external = state["agents"][d["agent_id"]]["external_id"]
            evidence = (
                rerun.lookup(config, external, job["reserved"])
                if job["reserved"]
                else {"state": "unknown"}
            )
        else:
            evidence = transport.lookup(config, did)
    else:
        event = json.loads(job["event"])
        rules = {}
        decision = evaluate(state, config, job["source"], event, recipient_rules=rules)
        if job["source"] == config.get("conductor", {}).get("source_id"):
            from . import conductor

            recipient = state["agents"][d["agent_id"]]["external_id"]
            try:
                if not conductor.active(
                    database, config, job["source"], event, recipient
                ):
                    decision.update(decision="ignore", reason="step_inactive")
            except Error:
                decision.update(decision="blocked", reason="workflow_mismatch")
            except (httpx.HTTPError, KeyError, ValueError, TypeError):
                decision.update(decision="blocked", reason="provider_unavailable")
        with transaction(database, True) as db:
            if not owns(db, job):
                return
            if recovery.clock() >= job["deadline"]:
                recovery.stop(db, d, "start_deadline", safe=True)
                return
            if (
                version != snapshot(db)[0]
                or decision["reason"] == "provider_unavailable"
            ):
                recovery.persist(
                    db, d, "ready", min(job["deadline"], recovery.clock() + 15)
                )
                return
            if alerts.superseded(db, job["source"], event):
                d.update(state="superseded", reason="incident_superseded")
                recovery.persist(db, d, "done", None)
                return
            if not revalidate(db, job, state, config, d, decision, rules):
                return
            d.update(
                state="sent",
                attempts=d["attempts"] + 1,
                revision=d["revision"] + 1,
                updated_at=recovery.timestamp(recovery.clock()),
            )
            recovery.observe(db, d, "sending")
            db.execute("UPDATE deliveries SET data=? WHERE id=?", (json.dumps(d), did))
            db.execute("UPDATE jobs SET mode='lookup' WHERE id=?", (did,))
        evidence = transport.send(
            config,
            dict(
                delivery_id=did,
                external_id=state["agents"][d["agent_id"]]["external_id"],
                event=event,
                reason=d["reason"],
                expires_at=recovery.timestamp(job["deadline"]),
            ),
        )
    with transaction(database, True) as db:
        if owns(db, job):
            if (
                evidence["state"] == "rejected"
                and migration.owner(
                    db, job["source"], migration.family(json.loads(job["event"]))
                )
                == "rolled_back"
            ):
                recovery.stop(db, d, "rollback_unconfirmed")
                return
            recovery.settle(db, config, job, d, evidence)


def revalidate(db, job, state, config, d, decision, rules):
    """Manual replacements still require valid underlying work and current scope."""
    agent = state["agents"].get(d["agent_id"])
    source = config["sources"].get(job["source"])
    ids = d["subscription_ids"]
    revisions = {
        sid: state["subscriptions"].get(sid, {}).get("revision") for sid in ids
    }
    recovery.observe(db, d, "checked", revisions)
    # Fixed transfers change the binding. Explicit reroutes and fallbacks retain it.
    matches = rules.get(job["original"], set()) | rules.get(d["agent_id"], set())
    if (
        decision["decision"] not in ("route", "reroute")
        or not matches.intersection(ids)
        or not source
        or not agent
        or source["group"] not in agent["groups"]
    ):
        d.update(
            state="superseded",
            reason=decision["reason"] if not matches else "binding_changed",
        )
        recovery.persist(db, d, "done", None)
        return False
    active = sorted(matches.intersection(ids))
    d["subscription_ids"] = active
    policies = [state["subscriptions"][sid]["delivery"] for sid in active]
    if any(policy["acknowledgement"] != job["ack"] for policy in policies):
        d.update(state="superseded", reason="acknowledgement_changed")
        recovery.persist(db, d, "done", None)
        return False
    # Retry outcomes overwrite the child's reason. The superseded parent keeps
    # the original handoff reason, so fallback authorization survives retries.
    if job["parent"]:
        parent = db.execute(
            "SELECT data FROM deliveries WHERE id=?", (job["parent"],)
        ).fetchone()
        handoff = json.loads(parent["data"])["reason"] if parent else None
    else:
        handoff = None
    if handoff in ("agent_unavailable", "attempts_exhausted", "operator_fallback"):
        for policy in policies:
            if policy["fallback"] == "team_lead":
                valid = (
                    config.get("leads", {}).get(source["group"]) == agent["external_id"]
                )
            else:
                valid = policy.get("fallback_agent_id") == d["agent_id"]
            if not valid:
                d.update(state="superseded", reason="fallback_changed")
                recovery.persist(db, d, "done", None)
                return False
    if routing._ineligible(agent, config):
        recovery.fallback(db, config, d, "agent_unavailable")
        return False
    return True


def sweep(database, config):
    """Bound the batch and let the database fence concurrent sweepers."""
    at = recovery.clock()
    with transaction(database) as db:
        events = db.execute(
            "SELECT id FROM evaluations WHERE due<=? ORDER BY due LIMIT 32", (at,)
        ).fetchall()
        jobs = db.execute(
            "SELECT id FROM jobs WHERE due<=? AND lease<=? ORDER BY due LIMIT 64",
            (at, at),
        ).fetchall()
    for row in events:
        dispatch(database, config, row["id"])
    for row in jobs:
        process(database, config, row["id"])
