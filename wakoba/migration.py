"""Offline operator controls and durable per-source dispatch ownership."""

import hashlib
import json
import re

from . import alerts, comparison, recovery, routing
from .common import Error, now, uid, validate
from .store import audit, snapshot, transaction


def family(event):
    if event["type"] in alerts.TYPES:
        return "grafana"
    if event["type"] in routing.MENTIONS:
        return "mentions"
    if event["type"] == routing.CI or (
        event["type"] == "github.ignored" and "run_id" in event["data"]
    ):
        return "ci"
    if event["type"] == routing.GENERIC:
        return "generic"
    return "ignored"


def enable(database):
    with transaction(database, True) as db:
        if enabled(db):
            return
        if db.execute("SELECT 1 FROM events LIMIT 1").fetchone():
            raise Error(409, "fresh_ledger_required")
        db.execute("INSERT INTO migration VALUES (1)")


def enabled(db):
    return db.execute("SELECT 1 FROM migration").fetchone() is not None


def owner(db, source, kind):
    if not enabled(db):
        return "direct"
    row = db.execute(
        "SELECT mode FROM boundaries WHERE source=? AND family=?", (source, kind)
    ).fetchone()
    return row[0] if row else "shadow"


def claimed(db, source, kind, event):
    """Keep old claims outside the live ledger, including delayed redeliveries."""
    action = comparison.action_digest(event)
    row = db.execute(
        "SELECT disposition FROM predecessor WHERE source=? AND family=? AND action=?",
        (source, kind, action),
    ).fetchone()
    if row and row[0] != "unclaimed":
        return "shadow_" + action


def shadow(database, config, source, event, fingerprint, mode):
    from .dispatch import evaluate

    if not config:
        raise Error(409, "shadow_configuration_required")
    scope = source, family(event)
    with transaction(database) as db:
        if owner(db, *scope) != mode:
            raise Error(503, "boundary_changed")
        version, state = snapshot(db)
        prior = _prior(db, scope, event, version, fingerprint)
        if prior:
            return prior
    rules = {}
    decision = evaluate(state, config, source, event, recipient_rules=rules)
    if decision["agent_ids"]:
        rules = {}
        decision = evaluate(state, config, source, event, recipient_rules=rules)
    projection = comparison.project(state, event, decision, rules)
    with transaction(database, True) as db:
        if owner(db, *scope) != mode or snapshot(db)[0] != version:
            raise Error(503, "boundary_changed")
        prior = _prior(db, scope, event, version, fingerprint)
        if prior:
            return prior
        return _record(db, scope, version, event, fingerprint, projection)


def shadow_alert(db, config, source, event, fingerprint, version, state):
    """Grafana uses local registry evidence only, so the whole group can commit together."""
    from .dispatch import evaluate

    scope = source, "grafana"
    prior = _prior(db, scope, event, version, fingerprint)
    if prior:
        return prior
    rules = {}
    decision = evaluate(state, config, source, event, recipient_rules=rules)
    projection = comparison.project(state, event, decision, rules)
    reason = alerts.transition(
        db,
        source,
        event,
        config["sources"][source].get("quiet_seconds", 0),
        f"shadow:{version}",
    )
    if reason:
        projection.update(
            decision="ignore", reason=reason, recipients=[], acknowledgements={}
        )
    return _record(db, scope, version, event, fingerprint, projection)


def _record(db, scope, version, event, fingerprint, projection):
    # Replace a transient provider error only after a successful recheck.
    db.execute(
        "DELETE FROM shadow WHERE source=? AND family=? AND version=? AND incoming=?",
        (*scope, version, event["id"]),
    )
    receipt = uid("shadow")
    db.execute(
        "INSERT INTO shadow VALUES (?,?,?,?,?,?,?,?,?)",
        (
            *scope,
            version,
            event["id"],
            fingerprint,
            receipt,
            projection["action"],
            json.dumps(projection),
            now(),
        ),
    )
    return receipt, False


def _prior(db, scope, event, version, fingerprint):
    row = db.execute(
        "SELECT receipt,fingerprint,data FROM shadow WHERE source=? AND family=? AND version=? AND incoming=?",
        (*scope, version, event["id"]),
    ).fetchone()
    if row:
        if row["fingerprint"] != fingerprint:
            raise Error(409, "conflicting_event")
        if json.loads(row["data"])["reason"] != "provider_unavailable":
            return row["receipt"], True


def _rows(db, source, kind):
    # One current verdict per logical action, even after an address-only edit.
    records = {}
    for row in db.execute(
        "SELECT action,data FROM shadow WHERE source=? AND family=? AND version=? ORDER BY rowid",
        (source, kind, snapshot(db)[0]),
    ):
        records[row["action"]] = json.loads(row["data"])
    return list(records.values())


def rows(database, source, kind):
    with transaction(database) as db:
        return _rows(db, source, kind)


def plan(database, source, kind, baseline, handoff, *, approval=None):
    """Bind approval to the exact comparison, policy revision and frozen old ledger."""
    validate("Id", source)
    if kind not in {"mentions", "ci", "generic"}:
        raise Error(422, "invalid_family")
    with transaction(database, approval is not None) as db:
        if owner(db, source, kind) != "shadow":
            raise Error(409, "not_shadow")
        samples = _rows(db, source, kind)
        report = comparison.compare(samples, baseline)
        if (
            not isinstance(handoff, dict)
            or set(handoff)
            != {"source", "family", "checkpoint", "previous_stopped", "actions"}
            or handoff["source"] != source
            or handoff["family"] != kind
        ):
            raise Error(422, "invalid_handoff")
        validate("Id", handoff["checkpoint"])
        actions = handoff["actions"]
        if not isinstance(actions, dict) or any(
            not re.fullmatch("[a-f0-9]{64}", k) for k in actions
        ):
            raise Error(422, "invalid_actions")
        observed = {
            r[0]
            for r in db.execute(
                "SELECT DISTINCT action FROM shadow WHERE source=? AND family=?",
                (source, kind),
            )
        }
        blockers = []
        if (
            not report["matched"]
            or report["differences"]
            or observed - {r["action"] for r in samples}
        ):
            blockers.append("comparison_incomplete")
        if handoff["previous_stopped"] is not True:
            blockers.append("previous_dispatcher_active")
        if observed - actions.keys() or any(
            v not in ("completed", "suppressed", "unclaimed") for v in actions.values()
        ):
            blockers.append("unresolved_previous_work")
        if any(
            r["reason"] in {"provider_unavailable", "verification_failed"}
            for r in samples
        ):
            blockers.append("verification_incomplete")
        payload = [report["digest"], snapshot(db), handoff]
        digest = hashlib.sha256(
            json.dumps(payload, sort_keys=True).encode()
        ).hexdigest()
        report.update(blockers=blockers, approval_digest=digest)
        if approval is not None:
            if blockers or approval != digest:
                raise Error(409, "cutover_blocked")
            db.execute(
                "INSERT INTO boundaries VALUES (?,?,'live',?,?,?,NULL)",
                (source, kind, now(), digest, json.dumps(handoff)),
            )
            db.executemany(
                "INSERT INTO predecessor VALUES (?,?,?,?)",
                ((source, kind, action, status) for action, status in actions.items()),
            )
            audit(db, {"id": "local_operator"}, "cutover", "applied", source)
        return report


def rollback(database, source, kind, approval):
    """Atomically fence unsent work. Keep ambiguous deliveries in lookup only."""
    with transaction(database, True) as db:
        record = db.execute(
            "SELECT * FROM boundaries WHERE source=? AND family=?", (source, kind)
        ).fetchone()
        if not record or record["digest"] != approval:
            raise Error(409, "wrong_boundary")
        if record["rollback"]:
            return json.loads(record["rollback"])
        old = json.loads(record["handoff"])["actions"]
        outstanding = {a for a, v in old.items() if v == "unclaimed"}
        retain = set(old) - outstanding
        restore = set()
        for event in db.execute(
            "SELECT id,event,decision FROM events WHERE source=?", (source,)
        ):
            data = json.loads(event["event"])
            if family(data) != kind:
                continue
            action = comparison.action_digest(data)
            outstanding.discard(action)
            if event["decision"] and json.loads(event["decision"])["decision"] not in {
                "route",
                "reroute",
            }:
                retain.add(action)
            if not event["decision"]:
                db.execute("DELETE FROM evaluations WHERE id=?", (event["id"],))
                decision = dict(
                    decision="ignore",
                    reason="rollback",
                    agent_ids=[],
                    initial_agent_ids=[],
                    subscription_ids=[],
                    subscription_revisions={},
                )
                db.execute(
                    "UPDATE events SET decision=? WHERE id=?",
                    (json.dumps(decision), event["id"]),
                )
                restore.add(action)
            deliveries = db.execute(
                "SELECT d.data,j.mode,j.parent FROM deliveries d JOIN jobs j ON j.id=d.id WHERE d.event_id=?",
                (event["id"],),
            ).fetchall()
            replaced = {row["parent"] for row in deliveries}
            for row in deliveries:
                d = json.loads(row["data"])
                if (
                    row["mode"] in {"ready", "rejected"}
                    and not d["receipt_id"]
                    and not d["execution_id"]
                ):
                    # Invalidate even a worker currently checking provider freshness.
                    d.update(state="cancelled", reason="rollback")
                    recovery.persist(db, d, "done", None)
                    restore.add(action)
                elif d["id"] not in replaced:
                    # A transfer inherits its child's disposition. A terminal
                    # suppression must remain excluded from predecessor replay.
                    retain.add(action)
        report = dict(
            restore=sorted((restore | outstanding) - retain),
            retain=sorted(retain),
            at=now(),
        )
        db.execute(
            "UPDATE boundaries SET mode='rolled_back',rollback=? WHERE source=? AND family=?",
            (json.dumps(report), source, kind),
        )
        audit(db, {"id": "local_operator"}, "rollback", "applied", source)
        return report
