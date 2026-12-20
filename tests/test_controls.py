"""Exercise manual controls through the same transaction as REST and MCP."""

import json
from uuid import uuid4

import pytest

from wakoba import recovery
from wakoba.common import Error
from wakoba.management import manage
from wakoba.store import initialize, transaction

ADMIN = {"role": "admin", "id": "admin", "sources": ["g", "private"]}
LEAD = {"role": "lead", "id": "lead", "sources": ["g"], "groups": ["team"]}
OPERATOR = {"role": "operator", "id": "operator", "sources": ["g"]}
REASON = {"reason": "local test"}


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    database = tmp_path / "router.db"
    initialize(database)
    monkeypatch.setattr(recovery, "clock", lambda: 100)
    config = {
        "destination_id": "dst",
        "sources": {
            sid: {"provider": "generic", "group": "team", "origin": "urn:demo"}
            for sid in ("g", "private")
        },
        "leads": {"team": "sam"},
    }

    def invoke(
        path, body=None, rev=None, *, actor=ADMIN, key=None, preview=False, method=None
    ):
        headers = {"idempotency-key": key or uuid4().hex}
        if rev is not None:
            headers["if-match"] = f'"{rev}"'
        return manage(
            database,
            config,
            actor,
            method or ("GET" if body is None else "POST"),
            path,
            {"dry_run": "true"} if preview else {},
            body,
            headers,
        )

    def agent(name):
        return invoke(
            "/agents",
            {
                "name": name,
                "groups": ["team"],
                "destination_id": "dst",
                "external_id": name,
            },
        )["resource_id"]

    ash, bo, sam = map(agent, ("ash", "bo", "sam"))
    rule = {
        "source_id": "g",
        "name": "issue",
        "enabled": True,
        "events": ["generic.event"],
        "recipient": {"resolve": "agent", "agent_id": ash},
        "delivery": {
            "acknowledgement": "execution_started",
            "fallback": "agent",
            "fallback_agent_id": sam,
        },
    }
    sid = invoke("/subscriptions", rule)["resource_id"]

    def queue(did, rules=None):
        rules = rules or [sid]
        d = {
            "id": did,
            "agent_id": ash,
            "event_id": "evt_" + did,
            "destination_id": "dst",
            "state": "queued",
            "attempts": 0,
            "revision": 1,
            "execution_id": None,
            "reason": "matched",
            "subscription_ids": rules,
        }
        with transaction(database, True) as db:
            decision = {"subscription_revisions": dict.fromkeys(rules, 1)}
            db.execute(
                "INSERT INTO events (id,source,decision) VALUES (?,?,?)",
                (d["event_id"], "g", json.dumps(decision)),
            )
            assert recovery.enqueue(db, d, "g", did, config, "execution_started")
        return d

    return database, invoke, queue, (ash, bo, sam), sid, rule


def test_retire_then_transfer_all_fixed_bindings(workspace):
    _, call, _, (ash, _, sam), sid, _ = workspace
    call(f"/agents/{ash}/retire", REASON, 2)
    command = {**REASON, "to_agent_id": sam, "include_unstarted_deliveries": False}
    path = f"/agents/{ash}/transfer"
    with pytest.raises(Error, match="stale_revision"):
        call(path, command, 2)
    assert call(path, command, 3)["revision"] == 4
    rule = call("/subscriptions/" + sid)
    assert rule["recipient"]["agent_id"] == sam
    assert rule["delivery"]["fallback"] == "none"
    assert call(f"/agents/{ash}/subscriptions")["items"] == []
    assert call(f"/agents/{ash}")["state"] == "retired"


def test_preview_transfer_replay_and_started_work(workspace):
    db, call, queue, (ash, bo, _), sid, _ = workspace
    queue("pending")
    started = queue("started")
    with transaction(db, True) as conn:
        started.update(state="started", execution_id="exe", attempts=1)
        recovery.persist(conn, started, "lookup", 110)
    path = "/subscriptions/transfer"
    body = {
        **REASON,
        "from_agent_id": ash,
        "to_agent_id": bo,
        "include_unstarted_deliveries": True,
        "subscription_ids": [sid],
    }
    assert call(path, body, 2, preview=True, actor=LEAD)["affected"] == 2
    assert call("/subscriptions/" + sid)["revision"] == 1
    assert call("/deliveries/pending")["state"] == "queued"
    assert len(call("/deliveries")["items"]) == 2
    changed = call(path, body, 2, key="transfer", actor=LEAD)
    assert changed == call(path, body, 2, key="transfer", actor=LEAD)
    assert call("/subscriptions/" + sid)["recipient"]["agent_id"] == bo
    assert call("/deliveries/pending")["state"] == "superseded"
    assert call("/deliveries/started")["execution_id"] == "exe"
    items = call("/deliveries")["items"]
    assert len(items) == 3
    assert [d["agent_id"] for d in items if d["state"] == "queued"] == [bo]


def test_atomic_batch_and_coalesced_actions(workspace):
    _, call, queue, (ash, bo, _), sid, rule = workspace
    second = call("/subscriptions", rule)["resource_id"]
    hidden = call("/subscriptions", {**rule, "source_id": "private"})["resource_id"]
    queue("shared", [sid, second])
    path = "/subscriptions/transfer"
    body = {
        **REASON,
        "from_agent_id": ash,
        "to_agent_id": bo,
        "include_unstarted_deliveries": True,
    }
    with pytest.raises(Error, match="outside_scope"):
        call(path, body, 4, actor=LEAD)
    with pytest.raises(Error, match="partial_coalesced_transfer"):
        call(path, {**body, "subscription_ids": [sid]}, 4, actor=LEAD)
    assert all(
        call("/subscriptions/" + i)["revision"] == 1 for i in [sid, second, hidden]
    )
    assert call("/deliveries/shared")["state"] == "queued"


def test_operator_reroute_only_to_authorized_fallback(workspace):
    _, call, queue, (_, bo, sam), _, _ = workspace
    queue("work")
    path = "/deliveries/work/reroute"
    with pytest.raises(Error, match="fallback_forbidden"):
        call(path, {**REASON, "agent_id": bo}, 1, actor=OPERATOR)
    result = call(path, {**REASON, "agent_id": sam}, 1, actor=OPERATOR)
    assert call("/deliveries/work")["state"] == "superseded"
    assert call("/deliveries/" + result["resource_id"])["agent_id"] == sam


def test_cancellation_scope_and_evidence(workspace):
    database, call, queue, (ash, _, _), _, _ = workspace
    queue("work")
    path = "/deliveries/work/cancel"
    with pytest.raises(Error, match="revision_required"):
        call(path, REASON)
    with pytest.raises(Error, match="forbidden"):
        call(
            path,
            REASON,
            1,
            actor={
                "id": "worker",
                "role": "agent",
                "sources": ["g"],
                "agent_id": ash,
                "allow_retry": True,
            },
        )
    assert call(path, REASON, 1, actor=OPERATOR)["revision"] == 2
    assert call("/deliveries/work")["state"] == "cancelled"
    pending = queue("unconfirmed")
    with transaction(database, True) as db:
        pending.update(state="accepted", attempts=1, receipt_id="receipt")
        recovery.persist(db, pending, "lookup", 101)
    for op in ["cancel", "retry", "reroute"]:
        body = {**REASON, "agent_id": ash} if op == "reroute" else REASON
        with pytest.raises(Error, match="unconfirmed_delivery"):
            call("/deliveries/unconfirmed/" + op, body, 2)


@pytest.mark.parametrize("safe,mode", [(True, "ready"), (False, "lookup")])
def test_self_retry_requires_explicit_permission_and_preserves_uncertainty(
    workspace, safe, mode
):
    database, call, queue, (ash, bo, _), _, _ = workspace
    d = queue("failed")
    with transaction(database, True) as db:
        recovery.stop(db, d, "test", safe=safe)
    path = "/deliveries/failed/retry"
    actor = {"id": "worker", "role": "agent", "sources": ["g"], "agent_id": ash}
    with pytest.raises(Error, match="forbidden"):
        call(path, REASON, 2, actor=actor)
    actor["allow_retry"] = True
    with pytest.raises(Error, match="delivery_not_found"):
        call(path, REASON, 2, actor={**actor, "agent_id": bo})
    assert call(path, REASON, 2, actor=actor)["revision"] == 3
    with transaction(database) as db:
        assert recovery.job_for(db, d)["mode"] == mode


def test_transfer_conflict_rolls_back_already_moved_work(workspace):
    database, call, queue, (ash, bo, _), sid, _ = workspace
    queue("first")
    existing = queue("second")
    with transaction(database, True) as db:
        duplicate = {**existing, "id": "already", "agent_id": bo}
        assert recovery.enqueue(db, duplicate, "g", "second", {}, "execution_started")
    with pytest.raises(Error, match="recipient_already_targeted"):
        call(
            "/subscriptions/transfer",
            {
                **REASON,
                "from_agent_id": ash,
                "to_agent_id": bo,
                "include_unstarted_deliveries": True,
            },
            2,
        )
    assert call("/subscriptions/" + sid)["revision"] == 1
    assert call("/agents/" + ash)["revision"] == 2
    assert len(call("/deliveries")["items"]) == 3
    assert call("/deliveries/first")["state"] == "queued"


def test_operator_cannot_use_a_newly_changed_fallback(workspace):
    _, call, queue, (_, bo, _), sid, rule = workspace
    queue("prior")
    call(
        "/subscriptions/" + sid,
        {"delivery": {**rule["delivery"], "fallback_agent_id": bo}},
        1,
        method="PATCH",
    )
    with pytest.raises(Error, match="fallback_forbidden"):
        call("/deliveries/prior/reroute", {**REASON, "agent_id": bo}, 1, actor=OPERATOR)
    assert call("/deliveries/prior")["state"] == "queued"
