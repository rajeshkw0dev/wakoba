"""Commit the intent before any external effect. v0.1 never retries an uncertain send."""

import hashlib
import json

import httpx

from . import routing
from .common import Error, now, uid, validate
from .store import snapshot, transaction


def admit(database, source_id, event):
    validate("event", event)
    identity = source_id, event["source"], event["id"]
    meaningful = {k: v for k, v in event.items() if k != "time"}
    fingerprint = hashlib.sha256(
        json.dumps(meaningful, sort_keys=True).encode()
    ).hexdigest()
    with transaction(database, True) as db:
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
        if snapshot(db)[0] != version:
            final = dict(
                decision="blocked",
                reason="registry_changed",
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
            validate("delivery", delivery)
            inserted = db.execute(
                """INSERT INTO deliveries VALUES (?,?,?,?,?,?,NULL)
                ON CONFLICT(source,action,agent) DO NOTHING""",
                (
                    delivery["id"],
                    eid,
                    source,
                    routing.action_key(event),
                    aid,
                    json.dumps(delivery),
                ),
            )
            if inserted.rowcount:
                pending.append(delivery)
    for index, delivery in enumerate(pending):
        # A slow first receiver can leave later fan-out targets stale.
        if (
            index
            and delivery["agent_id"]
            not in evaluate(state, config, source, event)["agent_ids"]
        ):
            delivery.update(
                state="superseded",
                reason="source_changed",
                revision=2,
                updated_at=now(),
            )
            with transaction(database, True) as db:
                db.execute(
                    "UPDATE deliveries SET data=? WHERE id=?",
                    (json.dumps(delivery), delivery["id"]),
                )
            continue
        send(
            database,
            config,
            version,
            delivery,
            state["agents"][delivery["agent_id"]]["external_id"],
            event,
        )


def send(database, config, version, delivery, external_id, event):
    with transaction(database, True) as db:
        if snapshot(db)[0] != version:
            delivery.update(state="superseded", reason="registry_changed")
        else:
            delivery.update(state="sent", attempts=1)
        delivery.update(revision=2, updated_at=now())
        db.execute(
            "UPDATE deliveries SET data=? WHERE id=?",
            (json.dumps(delivery), delivery["id"]),
        )
    if delivery["state"] != "sent":
        return
    body = dict(
        delivery_id=delivery["id"],
        external_id=external_id,
        event=event,
        reason=delivery["reason"],
    )
    headers = {
        "Idempotency-Key": delivery["id"],
        "Authorization": "Bearer " + config["receiver_token"],
    }
    execution = None
    try:
        response = httpx.post(
            config["receiver"],
            json=body,
            headers=headers,
            timeout=5,
            trust_env=False,
            follow_redirects=False,
        )
        response.raise_for_status()
        delivery.update(state="accepted")
        if response.content:
            ack = response.json()
            if ack["delivery_id"] != delivery["id"]:
                raise ValueError
            validate("Id", ack["receipt_id"])
            delivery.update(receipt_id=ack["receipt_id"])
            if "started_at" in ack:
                candidate = dict(
                    id=uid("exe"),
                    delivery_id=delivery["id"],
                    runtime_run_id=ack["runtime_run_id"],
                    state="started",
                    started_at=ack["started_at"],
                    finished_at=None,
                )
                validate("Execution", candidate)
                execution = candidate
                delivery.update(state="started", execution_id=execution["id"])
    except (httpx.HTTPError, Error, ValueError, TypeError, KeyError):
        delivery["reason"] = "unconfirmed"
    delivery.update(updated_at=now(), revision=3)
    validate("delivery", delivery)
    with transaction(database, True) as db:
        db.execute(
            "UPDATE deliveries SET data=?,execution=? WHERE id=?",
            (
                json.dumps(delivery),
                json.dumps(execution) if execution else None,
                delivery["id"],
            ),
        )
