import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest

from wakoba.review_gate import claim, review_id

SHA = "a" * 40
BODY = f"@lead review ready demo#7 @ {SHA}\nEvidence"
AUTO = f"pr-review-ready:demo:7:{SHA}"


def event(mention=False, body=BODY):
    return dict(
        tenant="test",
        shadow=False,
        topic="coworker.mentioned" if mention else "pr.review_ready",
        event_id="mention-8" if mention else AUTO,
        payload=dict(
            owner=dict(id="lead"),
            correlation=dict(run_id="7"),
            link="https://github.com/org/demo/pull/7#issuecomment-8",
            source=dict(
                repo="org/demo",
                provider="github",
                object_type="issue_comment" if mention else "pull_request",
                object_id="8" if mention else "7",
                version=hashlib.sha256(body.encode()).hexdigest() if mention else SHA,
            ),
        ),
    )


@pytest.mark.parametrize(
    "body",
    [
        "@lead please clarify",
        BODY.replace("#7", "#9"),
        BODY.replace("demo", "other"),
        BODY.replace("ready", "blocked"),
        BODY.replace(SHA, SHA[:7]),
        "context\n" + BODY,
    ],
)
def test_unrelated(body):
    assert review_id(event(True, body), "lead", body) is None


def test_boundaries():
    assert review_id(event(True), "lead", BODY) == review_id(event(), "lead") == AUTO
    assert review_id(event(True), "lead", BODY + " edited") is None
    assert review_id(event(), "another") is None
    assert review_id(dict(event(), shadow=True), "lead") is None
    assert review_id(dict(event(), event_id=AUTO + ":round:9"), "lead") is None
    newer = BODY.replace(SHA, "b" * 40)
    assert review_id(event(True, newer), "lead", newer) != AUTO


@pytest.fixture
def ledger(tmp_path):
    path = tmp_path / "receipts"
    with sqlite3.connect(path) as db:
        db.execute(
            "create table receipts(id text primary key, hash text, status text, result text, attempts integer default 0, available real)"
        )
        for e in [event(), event(True)]:
            db.execute(
                "insert into receipts(id,status) values(?,'pending')",
                ("test:" + e["event_id"],),
            )
    return path


def attempt(path, e):
    with sqlite3.connect(path) as db:
        return claim(db, e, review_id(e, "lead", BODY), lambda r: r.get("started"))


def finish(path, e, status):
    with sqlite3.connect(path) as db:
        db.execute(
            "update receipts set status=?,result=? where id=?",
            (status, json.dumps({"started": True}), "test:" + e["event_id"]),
        )


@pytest.mark.parametrize("mention_first", [True, False])
def test_reopen_and_retry(ledger, mention_first):
    first, second = event(mention_first), event(not mention_first)
    assert attempt(ledger, first) == "send"
    assert attempt(ledger, second) == "wait"
    assert attempt(ledger, first) == "send"
    finish(ledger, first, "dispatched")
    assert attempt(ledger, second) == "superseded"


def test_preexisting(ledger):
    finish(ledger, event(), "dispatched")
    assert attempt(ledger, event(True)) == "superseded"


def test_uncertain(ledger):
    assert attempt(ledger, event(True)) == "send"
    finish(ledger, event(True), "failed")
    assert attempt(ledger, event()) == "unconfirmed"


def test_concurrent(ledger):
    with ThreadPoolExecutor(2) as pool:
        assert sorted(
            pool.map(lambda e: attempt(ledger, e), [event(), event(True)])
        ) == ["send", "wait"]
