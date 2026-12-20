"""Exercise the private operator boundary against a disposable loopback receiver."""

import hashlib
import json
from concurrent.futures import ThreadPoolExecutor

import pytest
from test_recovery import lab as lab
from test_recovery import queue

from wakoba import dispatch, migration, transport
from wakoba.common import Error, now
from wakoba.migrate import main
from wakoba.store import transaction


def event(key):
    return dict(
        id=key,
        type="generic.event",
        source="urn:demo",
        specversion="1.0",
        time=now(),
        subject="test",
        datacontenttype="application/json",
        data={},
    )


def digest(key):
    return hashlib.sha256(key.encode()).hexdigest()


def previous():
    return [
        dict(
            action=digest("sample"),
            decision="route",
            reason="matched",
            recipients=["ash"],
            acknowledgements={"ash": "execution_started"},
        )
    ]


def prepare(lab):
    migration.enable(lab.db)
    lab.restart()
    dispatch.admit(lab.db, "s", event("sample"), lab.cfg)
    lab.tick()
    assert not lab.rows() and not lab.sends
    return (
        lab.db,
        "s",
        "generic",
        previous(),
        dict(
            source="s",
            family="generic",
            checkpoint="synthetic-17",
            previous_stopped=True,
            actions={digest("sample"): "unclaimed"},
        ),
    )


@pytest.mark.parametrize(
    "issue",
    [
        "accepted",
        "running",
        "unknown",
        "omitted",
        "still_active",
        "mismatch",
        "empty",
        "policy",
        "changed_checkpoint",
    ],
)
def test_incomplete_or_stale_approval_cannot_cut_over(lab, issue):
    args = prepare(lab)
    approval = migration.plan(*args)["approval_digest"]
    *_, baseline, handoff = args
    if issue == "omitted":
        handoff["actions"].clear()
    elif issue == "still_active":
        handoff["previous_stopped"] = False
    elif issue == "mismatch":
        baseline[0]["reason"] = "different"
    elif issue == "empty":
        baseline.clear()
    elif issue == "policy":
        lab.patch({"enabled": False})
    elif issue == "changed_checkpoint":
        handoff["checkpoint"] = "new"
    else:
        handoff["actions"][digest("old-work")] = issue
    with pytest.raises(Error, match="cutover_blocked"):
        migration.plan(*args, approval=approval)
    dispatch.admit(lab.db, "s", event("later"), lab.cfg)
    lab.tick()
    assert not lab.sends and not lab.rows()


def activate(lab):
    args = prepare(lab)
    report = migration.plan(*args)
    approval = report["approval_digest"]
    assert report["matched"] == 1 and not report["blockers"]
    migration.plan(*args, approval=approval)
    return approval


def test_atomic_activation(lab):
    args = prepare(lab)
    approval = migration.plan(*args)["approval_digest"]

    def apply(_):
        try:
            migration.plan(*args, approval=approval)
            return True
        except Error as e:
            assert e.code == "not_shadow"
            return False

    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(apply, range(2))) == [False, True]
    with pytest.raises(Error, match="wrong_boundary"):
        migration.rollback(lab.db, "s", "generic", "unrelated")


def test_rollback_after_acceptance_keeps_receipts_and_releases_only_unclaimed(
    lab, monkeypatch
):
    approval = activate(lab)
    lab.mode = "reserved"
    eid, _ = dispatch.admit(lab.db, "s", event("sample"), lab.cfg)
    lab.tick()
    [accepted] = lab.rows()
    did = accepted["id"]
    assert accepted["state"] == "accepted" and not accepted["execution_id"]
    queued = queue(lab, monkeypatch)
    pending, _ = dispatch.admit(lab.db, "s", event("pending"), lab.cfg)
    with transaction(lab.db) as db:
        action = db.execute(
            "SELECT action FROM deliveries WHERE id=?", (queued,)
        ).fetchone()[0]
    report = migration.rollback(lab.db, "s", "generic", approval)
    assert report["restore"] == sorted([digest(action), digest("pending")])
    assert report["retain"] == [digest("sample")]
    lab.restart_runtime()
    lab.restart()
    lab.receipts[did].update(state="started", started_at=now())
    lab.t += 31
    lab.tick()
    assert lab.lookups == [did] and len(lab.sends) == 1
    after = lab.api("/deliveries/" + did)
    assert after["receipt_id"] == accepted["receipt_id"] and after["event_id"] == eid
    assert after["state"] == "started"
    assert lab.api("/deliveries/" + queued)["state"] == "cancelled"
    assert lab.api("/events/" + pending + "/trace")["reason"] == "rollback"
    assert migration.rollback(lab.db, "s", "generic", approval) == report
    dispatch.admit(lab.db, "s", event("after"), lab.cfg)
    lab.tick()
    assert len(lab.sends) == 1


def test_rollback_inside_send_does_not_spawn_retry(lab, monkeypatch):
    approval = activate(lab)
    lab.mode = "reject"
    send = transport.send

    def delayed(config, packet):
        result = send(config, packet)
        report = migration.rollback(lab.db, "s", "generic", approval)
        assert report["retain"] == [digest("sample")]
        return result

    monkeypatch.setattr(transport, "send", delayed)
    dispatch.admit(lab.db, "s", event("sample"), lab.cfg)
    lab.tick()
    lab.t += 901
    lab.tick()
    assert len(lab.sends) == 1 and not lab.starts


def test_rollback_fences_claimed_but_unsent_worker(lab, monkeypatch):
    approval = activate(lab)
    did = queue(lab, monkeypatch)
    with transaction(lab.db, True) as db:
        job = dispatch.claim(db, did)
    migration.rollback(lab.db, "s", "generic", approval)
    with transaction(lab.db) as db:
        assert not dispatch.owns(db, job)
    lab.t += 60
    lab.tick()
    assert not lab.sends


def test_cli_approval(tmp_path, lab, capsys):
    args = prepare(lab)
    files = []
    for name, data in zip(("baseline", "handoff"), args[-2:], strict=True):
        path = tmp_path / name
        path.write_text(json.dumps(data))
        files.append(str(path))

    def command(name, *values):
        main(["--db", str(lab.db), name, "s", "generic", *values])
        return json.loads(capsys.readouterr().out)

    assert command("rows") == previous()
    report = command("plan", *files)
    assert "ash" not in json.dumps(report)
    approve = ["--approve", report["approval_digest"]]
    assert command("activate", *files, *approve) == report
    assert command("rollback", *approve)["restore"] == [digest("sample")]


def test_cancelled_work_is_not_restored(lab, monkeypatch):
    approval = activate(lab)
    eid, _ = dispatch.admit(lab.db, "s", event("sample"), lab.cfg)
    monkeypatch.setattr(dispatch, "process", lambda *_: None)
    dispatch.dispatch(lab.db, lab.cfg, eid)
    [queued] = lab.rows()
    lab.api(
        "/deliveries/" + queued["id"] + "/cancel",
        {"reason": "withdrawn"},
        queued["revision"],
    )
    result = migration.rollback(lab.db, "s", "generic", approval)
    assert result["restore"] == [] and result["retain"] == [digest("sample")]


def test_transient_shadow_error_can_be_rechecked(lab, monkeypatch):
    migration.enable(lab.db)
    with monkeypatch.context() as patch:
        patch.setattr(
            dispatch,
            "evaluate",
            lambda *args, **kwargs: dict(
                reason="provider_unavailable", decision="blocked", agent_ids=[]
            ),
        )
        dispatch.admit(lab.db, "s", event("sample"), lab.cfg)
    [failure] = migration.rows(lab.db, "s", "generic")
    assert failure["reason"] == "provider_unavailable"
    dispatch.admit(lab.db, "s", event("sample"), lab.cfg)
    assert migration.rows(lab.db, "s", "generic") == previous()
    assert not lab.sends and not lab.rows()


def test_existing_live_ledger_cannot_be_reclassified(lab):
    lab.submit()
    with pytest.raises(Error, match="fresh_ledger_required"):
        migration.enable(lab.db)


def test_rollback_keeps_superseded_work_out_of_predecessor_replay(lab, monkeypatch):
    approval = activate(lab)
    eid, _ = dispatch.admit(lab.db, "s", event("sample"), lab.cfg)
    with monkeypatch.context() as patch:
        patch.setattr(dispatch, "process", lambda *_: None)
        dispatch.dispatch(lab.db, lab.cfg, eid)
    lab.patch({"enabled": False})
    lab.tick()
    assert lab.rows()[0]["state"] == "superseded" and not lab.sends
    report = migration.rollback(lab.db, "s", "generic", approval)
    assert report["restore"] == []
    assert report["retain"] == [digest("sample")]


def test_rollback_restores_unclaimed_transfer_once(lab, monkeypatch):
    approval = activate(lab)
    eid, _ = dispatch.admit(lab.db, "s", event("sample"), lab.cfg)
    with monkeypatch.context() as patch:
        patch.setattr(dispatch, "process", lambda *_: None)
        dispatch.dispatch(lab.db, lab.cfg, eid)
    lab.api(
        "/subscriptions/transfer",
        dict(
            from_agent_id=lab.ids["ash"],
            to_agent_id=lab.ids["bo"],
            reason="move",
            include_unstarted_deliveries=True,
        ),
        2,
    )
    report = migration.rollback(lab.db, "s", "generic", approval)
    assert report["restore"] == [digest("sample")]
    assert report["retain"] == []
    lab.tick()
    assert not lab.sends
