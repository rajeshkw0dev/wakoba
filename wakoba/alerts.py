"""Durable Grafana transitions. The caller holds the admission write lock."""

from . import recovery

FIRING = "grafana.alert.firing"
RESOLVED = "grafana.alert.resolved"
TYPES = (FIRING, RESOLVED)


def _key(source, event, scope):
    data = event["data"]
    return source, scope, str(data["org_id"]), data["fingerprint"]


def _latest(db, key):
    return db.execute(
        """SELECT * FROM alert_state WHERE source=? AND scope=? AND org=? AND fingerprint=?""",
        key,
    ).fetchone()


def transition(db, source, event, quiet_seconds, scope="direct"):
    """Return a suppression reason or allow the phase through normal subscriptions."""
    key = _key(source, event, scope)
    old = _latest(db, key)
    start = event["data"]["starts_at"]
    resolved = event["type"] == RESOLVED
    until = old["quiet_until"] if old else 0
    at = recovery.clock()
    if old and start < old["started"]:
        return "older_incident"
    same = old and start == old["started"]
    if same and old["resolved"]:
        return "incident_resolved"
    if resolved:
        reason = old["muted"] if same else "no_firing"
    elif at < until:
        reason = "quiet_period"
    else:
        reason = None
        until = at + quiet_seconds
    db.execute(
        "INSERT OR REPLACE INTO alert_state VALUES (?,?,?,?,?,?,?,?)",
        (*key, start, resolved, until, reason),
    )
    return reason


def superseded(db, source, event):
    """Fence queued sends and retries. Already accepted work still needs lookup."""
    if event["type"] not in TYPES:
        return False
    row = _latest(db, _key(source, event, "direct"))
    return (
        not row
        or row["started"] != event["data"]["starts_at"]
        or (row["resolved"] and event["type"] == FIRING)
    )
