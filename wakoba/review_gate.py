"""Coalesce verified review handoffs at an Outpost receiver's last send boundary."""

import hashlib
import json
import re
import time


def review_id(event, reviewer, body=""):
    """Return the ordinary automatic review ID. Explicit new rounds stay independent."""
    p = event["payload"]
    src = p["source"]
    repo = src["repo"]
    if event["shadow"] or src["provider"] != "github" or p["owner"]["id"] != reviewer:
        return None
    short = repo.split("/")[-1]
    if event["topic"] == "pr.review_ready" and src["object_type"] == "pull_request":
        number, sha = src["object_id"], src["version"]
        if not number.isdigit() or not re.fullmatch("[0-9a-f]{40}", sha):
            return None
        expected = f"pr-review-ready:{short}:{number}:{sha}"
        return expected if event["event_id"] == expected else None
    if event["topic"] != "coworker.mentioned" or src["object_type"] != "issue_comment":
        return None
    number = p["correlation"]["run_id"]
    link = f"https://github.com/{repo}/pull/{number}#issuecomment-{src['object_id']}"
    if p["link"] != link or hashlib.sha256(body.encode()).hexdigest() != src["version"]:
        return None
    match = re.fullmatch(
        rf"@{re.escape(reviewer)}\s+review\s+ready\s+(?:{re.escape(repo)}|{re.escape(short)})"
        rf"#{re.escape(number)}\s+@\s+([0-9a-f]{{40}})",
        body.partition("\n")[0].strip(),
        re.I,
    )
    return f"pr-review-ready:{short}:{number}:{match[1].lower()}" if match else None


def claim(db, event, canonical, acked):
    """Atomically pin one transport receipt across concurrent consumers and restarts.

    The reserved marker has no body and cannot be consumed as a pending event.
    Only the winner retries an uncertain send, using its original transport ID.
    """
    tenant = event["tenant"]
    key = tenant + ":" + event["event_id"]
    p = event["payload"]
    identity = [tenant, p["source"]["repo"].lower(), p["owner"]["id"], canonical]
    digest = hashlib.sha256(json.dumps(identity).encode()).hexdigest()
    marker = "!review:" + digest
    db.execute("BEGIN IMMEDIATE")
    # Honor automatic wakes predating installation, including uncertain sends.
    auto = tenant + ":" + canonical
    old = db.execute(
        "SELECT status,attempts,result FROM receipts WHERE id=?", (auto,)
    ).fetchone()
    owner = key
    if old and (
        old[0] == "dispatched"
        or old[1]
        or "observing_since" in json.loads(old[2] or "{}")
    ):
        owner = auto
    db.execute(
        "INSERT OR IGNORE INTO receipts(id,hash,status,result) VALUES(?,?,'review_claim',?)",
        (marker, digest, json.dumps({"owner": owner})),
    )
    owner = json.loads(
        db.execute("SELECT result FROM receipts WHERE id=?", (marker,)).fetchone()[0]
    )["owner"]
    if owner == key:
        return "send"
    row = db.execute(
        "SELECT status,result FROM receipts WHERE id=?", (owner,)
    ).fetchone()
    if row and row[0] == "dispatched" and acked(json.loads(row[1] or "{}")):
        return "superseded"
    if row and row[0] == "pending":
        db.execute(
            "UPDATE receipts SET available=? WHERE id=?", (time.time() + 15, key)
        )
        return "wait"
    return "unconfirmed"
