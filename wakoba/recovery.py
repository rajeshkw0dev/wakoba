"""Durable delivery state transitions. Callers hold a SQLite write transaction."""

import hashlib
import json
import time
from datetime import UTC, datetime

from .common import Error, uid, validate

WINDOW = 900
DELAYS = (60, 180, 600)


def clock():
    return time.time()


def timestamp(epoch):
    return datetime.fromtimestamp(epoch, UTC).isoformat()


def binding(config):
    # Rotating a secret is safe. Changing the receiver or tenant requires review.
    broker = config.get("outpost", {})
    endpoints = [
        config.get("receiver"),
        broker.get("url"),
        broker.get("tenant_id"),
        broker.get("destination_id"),
    ]
    if "rerun" in config:
        endpoints.extend(["rerun", config["rerun"]["slug"]])
    return hashlib.sha256(json.dumps(endpoints).encode()).hexdigest()


def enqueue(db, delivery, source, action, config, ack, *, parent=None):
    validate("delivery", delivery)
    inserted = db.execute(
        """INSERT INTO deliveries VALUES (?,?,?,?,?,?,NULL)
            ON CONFLICT(source,action,agent) DO NOTHING""",
        (
            delivery["id"],
            delivery["event_id"],
            source,
            action,
            delivery["agent_id"],
            json.dumps(delivery),
        ),
    )
    if not inserted.rowcount:
        return False
    db.execute(
        """INSERT INTO jobs (id,mode,due,deadline,transport,ack,visited,original,binding)
        VALUES (?,'ready',?,?,?,?,?,?,?)""",
        (
            delivery["id"],
            clock(),
            clock() + WINDOW,
            parent["transport"]
            if parent
            else ("outpost" if "outpost" in config else "http"),
            ack,
            json.dumps([delivery["agent_id"]]),
            delivery["agent_id"],
            parent["binding"] if parent else binding(config),
        ),
    )
    return True


def job_for(db, delivery):
    return db.execute("SELECT * FROM jobs WHERE id=?", (delivery["id"],)).fetchone()


def eligible(db, delivery):
    job = job_for(db, delivery)
    return bool(
        job
        and job["mode"] in ("ready", "rejected")
        and job["lease"] <= clock()
        and not delivery.get("execution_id")
        and not delivery.get("receipt_id")
    )


def observe(db, d, outcome, revisions=None):
    db.execute(
        "INSERT INTO observations VALUES (?,?,?,?,?)",
        (d["id"], clock(), outcome, d["attempts"], json.dumps(revisions)),
    )


def persist(db, d, mode, due):
    d.update(revision=d["revision"] + 1, updated_at=timestamp(clock()))
    validate("delivery", d)
    db.execute("UPDATE deliveries SET data=? WHERE id=?", (json.dumps(d), d["id"]))
    db.execute(
        "UPDATE jobs SET mode=?,due=?,lease=0,fence=fence+1 WHERE id=?",
        (mode, due, d["id"]),
    )
    return d


def stop(db, d, reason, safe=False):
    db.execute(
        "INSERT OR IGNORE INTO incidents VALUES (?,?,?)", (d["id"], clock(), reason)
    )
    d.update(state="dead_lettered", reason=reason)
    return persist(db, d, "rejected" if safe else "uncertain", None)


def require_safe(db, d):
    if not eligible(db, d):
        raise Error(409, "not_confirmed_unstarted")


def cancel(db, delivery):
    require_safe(db, delivery)
    delivery.update(state="cancelled", reason="operator_cancel")
    return persist(db, delivery, "done", None)


def retry(db, delivery):
    job = job_for(db, delivery)
    # A manual request can reopen lookup, never a second send for an ambiguous ID.
    if job and job["mode"] == "uncertain":
        return persist(db, delivery, "lookup", clock())
    require_safe(db, delivery)
    if job["deadline"] <= clock() or delivery["state"] not in (
        "failed",
        "dead_lettered",
    ):
        raise Error(409, "retry_ineligible")
    delivery.update(state="queued", reason="operator_retry")
    return persist(db, delivery, "ready", clock())


def replace(db, delivery, target_id, reason):
    require_safe(db, delivery)
    job = job_for(db, delivery)
    visited = json.loads(job["visited"])
    if target_id in visited or len(visited) >= 3:
        raise Error(409, "fallback_cycle" if target_id in visited else "fallback_limit")
    if job["deadline"] <= clock():
        raise Error(409, "expired")
    row = db.execute(
        "SELECT * FROM deliveries WHERE id=?", (delivery["id"],)
    ).fetchone()
    child = dict(
        delivery,
        id=uid("del"),
        agent_id=target_id,
        state="queued",
        reason=reason,
        created_at=timestamp(clock()),
        updated_at=timestamp(clock()),
        revision=1,
        attempts=0,
    )
    if not enqueue(
        db,
        child,
        row["source"],
        row["action"],
        {},
        job["ack"],
        parent=job,
    ):
        raise Error(409, "recipient_already_targeted")
    original = target_id if reason == "transfer" else job["original"]
    db.execute(
        "UPDATE jobs SET parent=?,visited=?,deadline=?,original=? WHERE id=?",
        (
            delivery["id"],
            json.dumps([*visited, target_id]),
            job["deadline"],
            original,
            child["id"],
        ),
    )
    delivery.update(state="superseded", reason=reason)
    persist(db, delivery, "done", None)
    return child


def fallback(db, config, d, reason):
    """Only called before transmission or after an explicit rejection."""
    from .store import snapshot

    _, state = snapshot(db)
    source_id = db.execute(
        "SELECT source FROM deliveries WHERE id=?", (d["id"],)
    ).fetchone()[0]
    group = config["sources"].get(source_id, {}).get("group")
    rules = [state["subscriptions"].get(sid) for sid in d["subscription_ids"]]
    if not rules or not all(
        r and r["enabled"] and r["source_id"] == source_id for r in rules
    ):
        return stop(db, d, "binding_changed", True)
    policy = rules[0]["delivery"]
    if any(r["delivery"] != policy for r in rules) or policy["fallback"] == "none":
        return stop(db, d, reason, True)
    target = policy.get("fallback_agent_id")
    if policy["fallback"] == "team_lead":
        target = next(
            (
                i
                for i, a in state["agents"].items()
                if a["external_id"] == config.get("leads", {}).get(group)
            ),
            None,
        )
    if not target or group not in state["agents"].get(target, {}).get("groups", []):
        return stop(db, d, "fallback_unavailable", True)
    # Release this claim and replace atomically in the same transaction.
    db.execute("UPDATE jobs SET mode='ready',lease=0 WHERE id=?", (d["id"],))
    try:
        return replace(db, d, target, reason)
    except Error as exc:
        return stop(db, d, exc.code, True)


def settle(db, config, job, d, evidence):
    """Caller verifies the fence under the same write lock."""
    at = clock()
    outcome = evidence["state"]
    observe(db, d, outcome)
    if outcome == "rejected":
        if (
            d["state"] == "dead_lettered"
            or job["transport"] == "outpost"
            or db.execute(
                "SELECT 1 FROM observations WHERE delivery=? AND outcome='accepted'",
                (d["id"],),
            ).fetchone()
            or d["state"] == "accepted"
            or d["receipt_id"]
            or d["execution_id"]
        ):
            return stop(db, d, "conflicting_rejection")
        if at >= job["deadline"]:
            return stop(db, d, "start_deadline", True)
        if evidence.get("reason") == "agent_unavailable":
            return fallback(db, config, d, "agent_unavailable")
        if d["attempts"] > len(DELAYS):
            return fallback(db, config, d, "attempts_exhausted")
        d.update(state="failed", reason="confirmed_rejection")
        return persist(
            db, d, "ready", min(at + DELAYS[d["attempts"] - 1], job["deadline"])
        )

    receipt = evidence.get("receipt_id")
    run = evidence.get("runtime_run_id")
    if (receipt and d["receipt_id"] and d["receipt_id"] != receipt) or (
        run and job["reserved"] and job["reserved"] != run
    ):
        return stop(db, d, "conflicting_evidence")
    if receipt:
        d["receipt_id"] = receipt
    if run:
        db.execute("UPDATE jobs SET reserved=? WHERE id=?", (run, d["id"]))
    if outcome in {"started", "completed", "failed"}:
        if d["execution_id"]:
            old = json.loads(
                db.execute(
                    "SELECT execution FROM deliveries WHERE id=?", (d["id"],)
                ).fetchone()[0]
            )
            if (
                old["runtime_run_id"] != run
                or old["started_at"] != evidence["started_at"]
            ):
                return stop(db, d, "conflicting_execution")
        execution = dict(
            id=d["execution_id"] or uid("exe"),
            delivery_id=d["id"],
            runtime_run_id=run,
            state=outcome,
            started_at=evidence["started_at"],
            finished_at=evidence.get("finished_at"),
        )
        validate("Execution", execution)
        db.execute(
            "UPDATE deliveries SET execution=? WHERE id=?",
            (json.dumps(execution), d["id"]),
        )
        d.update(state=outcome, execution_id=execution["id"])
        if outcome == "failed":
            d["reason"] = "execution_failed"
            db.execute(
                "INSERT OR IGNORE INTO incidents VALUES (?,?,?)",
                (d["id"], at, d["reason"]),
            )
        if outcome != "started" or job["ack"] != "execution_completed":
            return persist(db, d, "done", None)
    elif outcome == "accepted" and not d["execution_id"]:
        d.update(state="accepted")
        if job["ack"] == "http_accepted" or (
            job["ack"] == "destination_received" and receipt
        ):
            return persist(db, d, "done", None)
    if at >= job["deadline"]:
        return stop(
            db,
            d,
            "completion_unconfirmed" if d["execution_id"] else "start_unconfirmed",
        )
    return persist(db, d, "lookup", min(at + 30, job["deadline"]))
