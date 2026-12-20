"""Crash boundaries are controlled by the test. The receiver runs on real TCP."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from types import SimpleNamespace
from uuid import uuid4

import pytest

from wakoba import dispatch, recovery, transport
from wakoba.app import create_app
from wakoba.common import Error, now, validate
from wakoba.management import manage
from wakoba.store import transaction

pytestmark = pytest.mark.parametrize("lab", ["direct", "cutover"], indirect=True)


@pytest.fixture
def lab(tmp_path, monkeypatch, request, switch_family):
    lab = SimpleNamespace(
        t=1000,
        mode="started",
        sends=[],
        starts=[],
        receipts={},
        lookups=[],
        db=tmp_path / "lab.db",
    )
    monkeypatch.setattr(recovery, "clock", lambda: lab.t)

    class Runtime(BaseHTTPRequestHandler):
        def reply(self, body, status=200):
            self.send_response(status)
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

        def do_GET(self):
            did = self.path.split("/")[-1]
            lab.lookups.append(did)
            if lab.mode == "offline" or did not in lab.receipts:
                self.reply({}, 404)
            else:
                self.reply(lab.receipts[did])

        def do_POST(self):
            packet = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            body = packet["data"] if self.path == "/api/v1/publish" else packet
            did = body["delivery_id"]
            lab.sends.append((self.path, did, body["external_id"]))
            if (
                lab.mode == "reject"
                or lab.mode == "unavailable"
                or (lab.mode == "fail_ash" and body["external_id"] == "ash")
            ):
                reason = "temporary" if lab.mode == "reject" else "agent_unavailable"
                return self.reply(
                    dict(
                        delivery_id=did, state="rejected", accepted=False, reason=reason
                    ),
                    503,
                )
            ack = dict(
                delivery_id=did, receipt_id="rcpt_" + did, runtime_run_id="run_" + did
            )
            if lab.mode != "reserved":
                lab.starts.append(body["external_id"])
                ack.update(state="started", started_at=now())
            lab.receipts[did] = ack
            if lab.mode == "lost":
                self.close_connection = True
                return
            self.reply(ack, 202)

    with ThreadingHTTPServer(("127.0.0.1", 0), Runtime) as runtime:
        thread = Thread(target=runtime.serve_forever, args=(0.02,))
        thread.start()

        def restart_runtime():
            nonlocal thread, runtime
            address = runtime.server_address
            runtime.shutdown()
            thread.join()
            runtime.server_close()
            ledger = tmp_path / "receipts.json"
            ledger.write_text(json.dumps(lab.receipts))
            lab.receipts = json.loads(ledger.read_text())
            runtime = ThreadingHTTPServer(address, Runtime)
            thread = Thread(target=runtime.serve_forever, args=(0.02,))
            thread.start()

        lab.restart_runtime = restart_runtime
        try:
            base = f"http://127.0.0.1:{runtime.server_port}"
            actor = dict(id="admin", sources=["s"], role="admin")
            lab.cfg = dict(
                actors=[dict(actor, token="manager")],
                sources={
                    "s": dict(
                        provider="generic",
                        origin="urn:demo",
                        group="team",
                        secret="hook",
                    )
                },
                destination_id="dst",
                receiver=base + "/wake",
                receiver_token="receiver",
                identities={},
                leads={"team": "sam"},
                completion_evidence=True,
            )
            lab.restart = lambda: create_app(lab.cfg, lab.db)
            lab.restart()

            def api(path, body=None, rev=None, method=None, key=None):
                headers = {"idempotency-key": key or uuid4().hex}
                if rev:
                    headers["if-match"] = f'"{rev}"'
                return manage(
                    lab.db,
                    lab.cfg,
                    actor,
                    method or ("POST" if body else "GET"),
                    path,
                    {},
                    body,
                    headers,
                )

            lab.api = api
            lab.ids = {
                n: api(
                    "/agents",
                    dict(name=n, groups=["team"], external_id=n, destination_id="dst"),
                )["resource_id"]
                for n in ["ash", "bo", "sam"]
            }
            lab.sid = api(
                "/subscriptions",
                dict(
                    source_id="s",
                    events=["generic.event"],
                    name="ci",
                    enabled=True,
                    recipient=dict(resolve="agent", agent_id=lab.ids["ash"]),
                    delivery=dict(acknowledgement="execution_started", fallback="none"),
                ),
            )["resource_id"]
            lab.patch = lambda body: api("/subscriptions/" + lab.sid, body, 1, "PATCH")
            lab.submit = lambda: dispatch.admit(
                lab.db,
                "s",
                dict(
                    id=uuid4().hex,
                    type="generic.event",
                    source="urn:demo",
                    specversion="1.0",
                    time=now(),
                    subject="test",
                    datacontenttype="application/json",
                    data={},
                ),
            )[0]
            lab.tick = lambda: dispatch.sweep(lab.db, lab.cfg)
            lab.rows = lambda: api("/deliveries")["items"]
            lab.detail = lambda did: api(f"/deliveries/{did}/recovery")
            if getattr(request, "param", None) == "cutover":
                from wakoba import migration

                migration.enable(lab.db)
                event = dict(
                    id="shadow",
                    type="generic.event",
                    source="urn:demo",
                    specversion="1.0",
                    time=now(),
                    subject="test",
                    datacontenttype="application/json",
                    data={},
                )
                dispatch.admit(lab.db, "s", event, lab.cfg)
                switch_family(lab.db, "s", "generic", "shadow", "completed")
                assert not lab.sends
            yield lab
        finally:
            runtime.shutdown()
            thread.join()
            runtime.server_close()


def queue(lab, monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(dispatch, "process", lambda *args: None)
        eid = lab.submit()
        dispatch.dispatch(lab.db, lab.cfg, eid)
    return lab.rows()[0]["id"]


def test_abandoned_queue_and_stale_worker(lab, monkeypatch):
    did = queue(lab, monkeypatch)
    with transaction(lab.db, True) as db:
        abandoned = dispatch.claim(db, did)
    lab.restart()
    lab.tick()
    assert not lab.starts
    lab.t += 46
    lab.tick()
    lab.restart()
    lab.tick()
    with transaction(lab.db) as db:
        assert not dispatch.owns(db, abandoned)
    assert lab.starts == ["ash"] and lab.sends == [("/wake", did, "ash")]


def test_late_result_cannot_overwrite_successor(lab, monkeypatch):
    original = transport.send

    def delayed(config, body):
        original(config, body)
        lab.t += 46
        lab.tick()
        return {"state": "rejected"}

    monkeypatch.setattr(transport, "send", delayed)
    lab.submit()
    lab.tick()
    assert lab.rows()[0]["state"] == "started"
    assert len(lab.lookups) == len(lab.sends) == len(lab.starts) == 1


def test_lost_ack_offline_then_recovered(lab):
    lab.mode = "lost"
    lab.submit()
    lab.tick()
    did = lab.rows()[0]["id"]
    lab.restart_runtime()
    lab.restart()
    lab.mode = "offline"
    lab.t += 30
    lab.tick()
    lab.mode = "started"
    lab.t += 30
    lab.tick()
    assert lab.lookups == [did, did] and lab.starts == ["ash"] and len(lab.sends) == 1
    assert lab.rows()[0]["state"] == "started"


def test_no_reassignment_after_acceptance(lab):
    lab.mode = "reserved"
    lab.submit()
    lab.tick()
    d = lab.rows()[0]
    for action in ("cancel", "reroute"):
        body = {"reason": "manual"}
        if action == "reroute":
            body["agent_id"] = lab.ids["sam"]
        with pytest.raises(Error, match="unconfirmed"):
            lab.api(f"/deliveries/{d['id']}/{action}", body, d["revision"])
    lab.t += 900
    lab.tick()
    lab.tick()
    d = lab.rows()[0]
    assert d["state"] == "dead_lettered" and not d["execution_id"]
    assert lab.detail(d["id"])["incident"]["reason"] == "start_unconfirmed"
    lab.receipts[d["id"]].update(started_at=now(), state="started")
    lab.api(f"/deliveries/{d['id']}/retry", dict(reason="lookup"), d["revision"])
    lab.tick()
    assert lab.rows()[0]["state"] == "started" and len(lab.sends) == 1
    with transaction(lab.db) as db:
        assert db.execute("select count(*) from incidents").fetchone()[0] == 1


def test_four_rejections_one_incident(lab):
    lab.mode = "reject"
    lab.submit()
    lab.tick()
    for delay in [60, 180, 600]:
        before = len(lab.sends)
        lab.t += delay - 1
        lab.tick()
        assert len(lab.sends) == before
        lab.t += 1
        lab.tick()
    lab.t += 3000
    lab.tick()
    (d,) = lab.rows()
    assert d["state"] == "dead_lettered" and d["attempts"] == 4
    assert len(lab.sends) == 4 and len(set(lab.sends)) == 1 and not lab.starts
    validate("Recovery", lab.detail(d["id"]))
    assert lab.detail(d["id"])["incident"]["reason"] == "attempts_exhausted"


@pytest.mark.parametrize("mode", ["fail_ash", "unavailable"])
def test_fallback_and_cycle(lab, mode):
    lab.mode = mode
    lab.patch(
        dict(delivery=dict(fallback="team_lead", acknowledgement="execution_started"))
    )
    lab.submit()
    for _ in range(4):
        lab.tick()
    assert [s[2] for s in lab.sends] == ["ash", "sam"]
    if mode == "unavailable":
        assert not lab.starts and lab.rows()[0]["reason"] == "fallback_cycle"
    else:
        assert lab.starts == ["sam"] and lab.rows()[0]["reason"] == "agent_unavailable"


def test_disabled_rule_before_send(lab, monkeypatch):
    did = queue(lab, monkeypatch)
    lab.patch({"enabled": False})
    lab.tick()
    assert not lab.sends and lab.rows()[0]["state"] == "superseded"
    assert lab.detail(did)["observations"][0]["revisions"] == {lab.sid: 2}


def test_transfer_then_retire_and_replay(lab, monkeypatch):
    lab.submit()
    lab.tick()
    queue(lab, monkeypatch)
    body = dict(
        from_agent_id=lab.ids["ash"],
        to_agent_id=lab.ids["bo"],
        reason="move",
        include_unstarted_deliveries=True,
    )
    for _ in range(2):
        lab.api("/subscriptions/transfer", body, 2, key="same")
    lab.api("/agents/" + lab.ids["ash"] + "/retire", dict(reason="retire"), 3)
    lab.tick()
    lab.submit()
    lab.tick()
    assert lab.starts == ["ash", "bo", "bo"]
    assert lab.api("/agents/" + lab.ids["ash"] + "/subscriptions")["items"] == []


def test_full_restart_with_queued_accepted_completed(lab, monkeypatch):
    lab.patch(
        dict(delivery=dict(fallback="none", acknowledgement="execution_completed"))
    )
    lab.submit()
    lab.tick()
    first = lab.rows()[0]
    lab.receipts[first["id"]].update(state="completed", finished_at=now())
    lab.t += 30
    lab.tick()
    assert lab.rows()[0]["state"] == "completed"
    lab.mode = "reserved"
    lab.submit()
    lab.tick()
    pending = lab.rows()[0]["id"]
    queued = queue(lab, monkeypatch)
    lab.restart_runtime()
    lab.restart()
    lab.mode = "started"
    lab.receipts[pending].update(state="started", started_at=now())
    lab.starts.append("ash")
    lab.t += 30
    lab.tick()
    assert len(lab.starts) == len(lab.sends) == 3 and lab.sends[-1][1] == queued
    assert lab.lookups == [first["id"], pending]
    assert (
        lab.api("/deliveries/" + first["id"])["execution_id"] == first["execution_id"]
    )


def test_outpost_never_republishes_or_falls_through(lab):
    lab.cfg["outpost"] = dict(
        url=lab.cfg["receiver"].replace("/wake", "/api/v1/publish"),
        token="broker",
        tenant_id="team",
        destination_id="dst",
    )
    lab.mode = "lost"
    lab.restart()
    lab.submit()
    lab.tick()
    lab.t += 30
    lab.tick()
    (d,) = lab.rows()
    assert (
        lab.sends == [("/api/v1/publish", d["id"], "ash")] and d["state"] == "started"
    )


def test_no_handoff_to_different_runtime_after_restart(lab, monkeypatch):
    queue(lab, monkeypatch)
    lab.cfg["receiver"] += "/replacement"
    lab.restart()
    lab.tick()
    assert not lab.sends and lab.rows()[0]["reason"] == "transport_changed"


def test_uncommitted_evaluation_is_recovered_by_lifespan(lab):
    from fastapi.testclient import TestClient

    lab.submit()
    with TestClient(lab.restart()):
        # Shutdown waits for any sweep in progress.
        import time

        for _ in range(100):
            if lab.starts:
                break
            time.sleep(0.01)
    assert lab.starts == ["ash"]
    lab.tick()
    assert len(lab.sends) == 1


def test_after_start_failure_never_redispatches(lab):
    lab.patch(
        dict(delivery=dict(fallback="team_lead", acknowledgement="execution_completed"))
    )
    lab.submit()
    lab.tick()
    first = lab.rows()[0]
    lab.receipts[first["id"]].update(state="failed", finished_at=now())
    lab.t += 30
    lab.tick()
    (failed,) = lab.rows()
    assert failed["execution_id"] == first["execution_id"]
    assert failed["state"] == "failed"
    with pytest.raises(Error):
        lab.api(
            "/deliveries/" + failed["id"] + "/retry",
            dict(reason="retry"),
            failed["revision"],
        )
    assert lab.starts == ["ash"]


def test_concurrent_policy_conflict_blocks_queued_send(lab, monkeypatch):
    queue(lab, monkeypatch)
    lab.api(
        "/subscriptions",
        dict(
            source_id="s",
            name="conflict",
            events=["generic.event"],
            enabled=True,
            recipient=dict(resolve="agent", agent_id=lab.ids["ash"]),
            delivery=dict(fallback="team_lead", acknowledgement="execution_started"),
        ),
    )
    lab.tick()
    assert not lab.sends and lab.rows()[0]["state"] == "superseded"


def test_revoked_fallback_is_rechecked_before_dispatch(lab):
    lab.mode = "fail_ash"
    lab.patch(
        dict(delivery=dict(fallback="team_lead", acknowledgement="execution_started"))
    )
    lab.submit()
    lab.tick()
    lab.api(
        "/subscriptions/" + lab.sid,
        dict(delivery=dict(fallback="none", acknowledgement="execution_started")),
        2,
        "PATCH",
    )
    lab.tick()
    assert len(lab.sends) == 1 and not lab.starts
    assert lab.rows()[0]["reason"] == "fallback_changed"


def test_accepted_work_cannot_fall_back_on_contradictory_lookup(lab):
    lab.mode = "reserved"
    lab.submit()
    lab.tick()
    did = lab.rows()[0]["id"]
    lab.receipts[did] = dict(
        delivery_id=did, accepted=False, state="rejected", reason="agent_unavailable"
    )
    lab.t += 30
    lab.tick()
    lab.tick()
    assert len(lab.sends) == 1 and not lab.starts
    assert lab.detail(did)["incident"]["reason"] == "conflicting_rejection"


def test_retry_cannot_bypass_revoked_fallback(lab):
    lab.mode = "fail_ash"
    lab.patch(
        dict(delivery=dict(fallback="team_lead", acknowledgement="execution_started"))
    )
    lab.submit()
    lab.tick()
    lab.mode = "reject"
    lab.tick()
    lab.api(
        "/subscriptions/" + lab.sid,
        dict(delivery=dict(fallback="none", acknowledgement="execution_started")),
        2,
        "PATCH",
    )
    lab.mode = "started"
    lab.t += 60
    lab.tick()
    assert [s[2] for s in lab.sends] == ["ash", "sam"]
    assert not lab.starts
    assert lab.rows()[0]["reason"] == "fallback_changed"


def test_late_completion_can_be_reconciled_without_resend(lab):
    lab.patch(
        dict(delivery=dict(fallback="none", acknowledgement="execution_completed"))
    )
    lab.submit()
    lab.tick()
    lab.t += 900
    lab.tick()
    (d,) = lab.rows()
    assert d["reason"] == "completion_unconfirmed"
    lab.receipts[d["id"]].update(state="completed", finished_at=now())
    lab.api(
        f"/deliveries/{d['id']}/retry",
        dict(reason="inspect late result"),
        d["revision"],
    )
    lab.tick()
    (settled,) = lab.rows()
    assert settled["state"] == "completed"
    assert settled["execution_id"] == d["execution_id"]
    assert len(lab.sends) == 1


def test_operator_fallback_revoked_before_first_send(lab, monkeypatch):
    lab.patch(
        dict(delivery=dict(fallback="team_lead", acknowledgement="execution_started"))
    )
    did = queue(lab, monkeypatch)
    manage(
        lab.db,
        lab.cfg,
        dict(id="ops", role="operator", sources=["s"]),
        "POST",
        f"/deliveries/{did}/reroute",
        {},
        dict(agent_id=lab.ids["sam"], reason="handoff"),
        {"if-match": '"1"', "idempotency-key": "reroute"},
    )
    lab.api(
        "/subscriptions/" + lab.sid,
        dict(delivery=dict(fallback="none", acknowledgement="execution_started")),
        2,
        "PATCH",
    )
    lab.tick()
    assert not lab.sends and lab.rows()[0]["reason"] == "fallback_changed"
