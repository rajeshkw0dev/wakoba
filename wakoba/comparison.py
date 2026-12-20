"""Compare one source and event family without exporting the private routing rows."""

import hashlib
import json
import re

from . import routing
from .common import SPEC, Error

_FIELDS = ("decision", "reason", "recipients", "acknowledgements")
_SCHEMAS = SPEC["components"]["schemas"]


def action_digest(event):
    """Use the live deduplication identity, independent of delivery attempts."""
    return hashlib.sha256(routing.action_key(event).encode()).hexdigest()


def _canonical(row):
    if not isinstance(row, dict) or set(row) != {"action", *_FIELDS}:
        raise Error(422, "invalid_comparison")
    recipients = row["recipients"]
    acks = row["acknowledgements"]
    if (
        not isinstance(row["action"], str)
        or not re.fullmatch("[a-f0-9]{64}", row["action"])
        or row["decision"] not in _SCHEMAS["Decision"]["enum"]
        or not isinstance(row["reason"], str)
        or not row["reason"].strip()
        or not isinstance(recipients, list)
        or not all(
            isinstance(r, str) and r.strip() and len(r) <= 240 for r in recipients
        )
        or len(set(recipients)) != len(recipients)
        or bool(recipients) != (row["decision"] in ("route", "reroute"))
        or not isinstance(acks, dict)
        or set(acks) != set(recipients)
        or any(a not in _SCHEMAS["Acknowledgement"]["enum"] for a in acks.values())
    ):
        raise Error(422, "invalid_comparison")
    return {**row, "recipients": sorted(recipients)}


def project(state, event, decision, rules):
    """Build a private comparison row using the final recipients after fallback."""
    recipients = []
    acks = {}
    # A blocked evaluation can retain partial rule matches. Only the final
    # decision grants recipients a place in the comparison.
    for aid in decision["agent_ids"]:
        external = state["agents"][aid]["external_id"]
        modes = {
            state["subscriptions"][sid]["delivery"]["acknowledgement"]
            for sid in rules.get(aid, ())
        }
        if len(modes) != 1:
            raise Error(422, "invalid_comparison")
        recipients.append(external)
        acks[external] = modes.pop()
    return _canonical(
        dict(
            action=action_digest(event),
            decision=decision["decision"],
            reason=decision["reason"],
            recipients=recipients,
            acknowledgements=acks,
        )
    )


def _index(rows):
    if not isinstance(rows, list):
        raise Error(422, "invalid_comparison")
    indexed = {}
    for item in rows:
        row = _canonical(item)
        if row["action"] in indexed:
            raise Error(422, "duplicate_action")
        indexed[row["action"]] = row
    return indexed


def compare(shadow, baseline):
    """Return action hashes and changed field names. Bind the digest to both inputs."""
    actual, expected = _index(shadow), _index(baseline)
    actions = actual.keys() | expected.keys()
    details = []
    for action in sorted(actions):
        if action not in actual:
            fields = ["missing_shadow"]
        elif action not in expected:
            fields = ["missing_baseline"]
        else:
            fields = [
                field
                for field in _FIELDS
                if actual[action][field] != expected[action][field]
            ]
        if fields:
            details.append({"action": action, "fields": fields})
    canonical = json.dumps(
        {"shadow": actual, "baseline": expected}, sort_keys=True, separators=(",", ":")
    )
    return dict(
        matched=len(actions) - len(details),
        differences=len(details),
        digest=hashlib.sha256(canonical.encode()).hexdigest(),
        details=details,
    )
