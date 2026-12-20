"""Normalize Grafana's default webhook after source authentication."""

import hashlib
import json
import re
from datetime import UTC, datetime

from .common import Error, validate

_TIMESTAMP = re.compile(
    r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)",
    re.ASCII,
)
_UNRESOLVED = "0001-01-01T00:00:00Z"


def _utc(value):
    match = _TIMESTAMP.fullmatch(value)
    if not match:
        raise ValueError
    seconds, fraction, zone = match.groups()
    instant = datetime.fromisoformat(seconds + zone).astimezone(UTC)
    # Keep all nine Go timestamp digits. Fixed precision also orders instants lexically.
    return (
        instant.replace(tzinfo=None).isoformat()
        + "."
        + (fraction or "").ljust(9, "0")
        + "Z"
    )


def _event(origin, org, alert):
    phase = alert["status"]
    fingerprint = alert["fingerprint"]
    name = alert["labels"]["alertname"]
    if not re.fullmatch(r"[a-zA-Z0-9_.:-]{1,128}", fingerprint):
        raise ValueError
    if (
        not isinstance(name, str)
        or not name.strip()
        or not name.isprintable()
        or len(name) > 512
    ):
        raise ValueError
    start = _utc(alert["startsAt"])
    if start == _utc(_UNRESOLVED):
        raise ValueError
    if phase == "resolved":
        timestamp = _utc(alert["endsAt"])
        if timestamp < start:
            raise ValueError
    elif phase == "firing" and alert.get("endsAt", _UNRESOLVED) == _UNRESOLVED:
        timestamp = start
    else:
        raise ValueError

    key = json.dumps([origin, org, fingerprint, start], separators=(",", ":"))
    incident = hashlib.sha256(key.encode()).hexdigest()
    event = {
        "specversion": "1.0",
        "source": origin,
        "subject": f"incident/{incident}",
        "id": f"{incident}:{phase}",
        "type": f"grafana.alert.{phase}",
        "time": timestamp,
        "datacontenttype": "application/json",
        "data": {
            "incident_id": incident,
            "org_id": org,
            "fingerprint": fingerprint,
            "starts_at": start,
            "alertname": name,
        },
    }
    validate("event", event)
    return event


def _unique_keys(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError
    return obj


def parse(raw: bytes, origin: str) -> list[dict]:
    """Validate the complete group before returning any routable event."""
    try:
        group = json.loads(raw.decode(), object_pairs_hook=_unique_keys)
        json.dumps(group, ensure_ascii=False, allow_nan=False).encode()
        org = group["orgId"]
        alerts = group["alerts"]
        truncated = group.get("truncatedAlerts", 0)
        if (
            type(org) is not int
            or not 1 <= org < 2**63
            or group.get("version", "1") != "1"
            or type(truncated) is not int
            or truncated != 0
            or not isinstance(alerts, list)
            or not alerts
        ):
            raise ValueError

        events = {}
        firing = False
        for alert in alerts:
            event = _event(origin, org, alert)
            firing |= alert["status"] == "firing"
            if events.setdefault(event["subject"], event) != event:
                raise ValueError
        status, state = ("firing", "alerting") if firing else ("resolved", "ok")
        if group["status"] != status or group.get("state", state) != state:
            raise ValueError
        return list(events.values())
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError) as exc:
        raise Error(422, "invalid_event") from exc
