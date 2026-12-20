"""Authenticated, grouped Grafana notifications through a real loopback receiver."""

from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient
from test_grafana import FIRING, ORIGIN, RESOLVED, payload
from test_service import API, mutate, trace
from test_service import receiver as receiver

from wakoba import alerts, dispatch, migration, recovery, store
from wakoba.app import create_app
from wakoba.common import validate
from wakoba.grafana import parse

HOOK = "/hooks/grafana/ops"


@pytest.fixture
def site(tmp_path, receiver):
    config = dict(
        receiver=f"http://127.0.0.1:{receiver.server_port}/wake",
        receiver_token="local-receiver",
        destination_id="demo",
        identities={},
        memberships={"ash": ["ops"]},
        actors=[dict(id="chief", role="chief", sources=["ops"], token="chief")],
        sources={
            "ops": dict(
                provider="grafana",
                origin=ORIGIN,
                group="ops",
                secret="hook",
                quiet_seconds=60,
            )
        },
    )
    db = tmp_path / "alerts.db"
    client = TestClient(
        create_app(config, db), headers={"Authorization": "Bearer chief"}
    )
    aid = (
        mutate(
            client,
            "/agents",
            dict(name="Ash", groups=["ops"], destination_id="demo", external_id="ash"),
        )
        .raise_for_status()
        .json()["resource_id"]
    )
    mutate(
        client,
        "/subscriptions",
        dict(
            name="Monitor",
            source_id="ops",
            enabled=True,
            events=list(alerts.TYPES),
            recipient={"resolve": "agent", "agent_id": aid},
            delivery=dict(fallback="none", acknowledgement="execution_started"),
        ),
    ).raise_for_status()
    yield config, db, client
    client.close()


def submit(client, *items, **extra):
    status = "firing" if any(x["status"] == "firing" for x in items) else "resolved"
    response = client.post(
        HOOK,
        content=payload(*items, status=status, **extra),
        headers={"Authorization": "Bearer hook"},
    ).raise_for_status()
    validate("AlertReceipts", response.json())
    receipts = response.json()["receipts"]
    assert response.status_code == (
        200 if all(r["duplicate"] for r in receipts) else 202
    )
    return [r["receipt_id"] for r in receipts]


def test_group_and_restart(site, receiver):
    cfg, db, client = site
    assert {r["type"] for r in client.get(API + "/event-types").json()["items"]} == set(
        alerts.TYPES
    )
    other = dict(FIRING, fingerprint="other")
    with ThreadPoolExecutor(4) as pool:
        records = list(pool.map(lambda _: submit(client, FIRING, other), range(5)))
    assert all(x == records[0] for x in records)
    assert receiver.starts == ["ash", "ash"]
    with TestClient(create_app(cfg, db)) as restarted:
        assert submit(restarted, other, FIRING) == records[0][::-1]
        resolved, repeat = submit(restarted, RESOLVED, other)
        assert repeat == records[0][1]
        assert submit(restarted, RESOLVED) == [resolved]
    assert len(receiver.starts) == 3
    assert (
        trace(client, resolved)["event"]["subject"]
        == trace(client, records[0][0])["event"]["subject"]
    )
    assert "private" not in str(receiver.sends)


def test_quiet_window_and_out_of_order(site, receiver, monkeypatch):
    _, _, client = site
    now = recovery.clock()
    monkeypatch.setattr(recovery, "clock", lambda: now)
    submit(client, FIRING)
    submit(client, RESOLVED)
    later = dict(FIRING, startsAt="2026-01-01T00:00:00Z")
    (quiet,) = submit(client, later)
    assert trace(client, quiet)["reason"] == "quiet_period"
    now += 61
    assert submit(client, later) == [quiet]
    (muted,) = submit(
        client, dict(later, status="resolved", endsAt="2026-01-01T00:01:00Z")
    )
    assert trace(client, muted)["reason"] == "quiet_period"
    submit(client, dict(FIRING, startsAt="2026-01-02T00:00:00Z"))
    (older,) = submit(client, dict(FIRING, startsAt="2026-01-01T23:00:00Z"))
    assert trace(client, older)["reason"] == "older_incident"
    assert len(receiver.starts) == 3


def test_resolution_first_and_source_scope(site, receiver):
    _, _, client = site
    (closed,) = submit(client, RESOLVED)
    (late,) = submit(client, FIRING)
    assert trace(client, closed)["reason"] == "no_firing"
    assert trace(client, late)["reason"] == "incident_resolved"
    assert not receiver.starts
    submit(client, FIRING, orgId=2)
    assert receiver.starts == ["ash"]


def test_resolved_before_pending_send(site, receiver):
    cfg, db, _ = site
    for item in (FIRING, RESOLVED):
        events = parse(payload(item, status=item["status"]), ORIGIN)
        dispatch.admit_alerts(db, "ops", events, cfg)
    dispatch.sweep(db, cfg)
    assert [s["event"]["type"] for s in receiver.sends] == [alerts.RESOLVED]


def test_shadow_has_independent_suppression(site, receiver):
    _, db, client = site
    migration.enable(db)
    submit(client, FIRING)
    submit(client, dict(FIRING, startsAt="2026-01-02T00:00:00Z"))
    assert sorted(x["reason"] for x in migration.rows(db, "ops", "grafana")) == [
        "matched",
        "quiet_period",
    ]
    assert not receiver.sends
    with store.transaction(db) as conn:
        assert conn.execute("select count(*) from events").fetchone()[0] == 0


@pytest.mark.parametrize("shadow", [False, True])
def test_auth_and_group_atomicity(site, receiver, shadow):
    _, db, client = site
    if shadow:
        migration.enable(db)
    assert client.post(HOOK, content=payload(FIRING)).status_code == 401
    headers = {"Authorization": "Bearer hook"}
    assert (
        client.post(
            "/hooks/generic/ops", content=payload(FIRING), headers=headers
        ).status_code
        == 403
    )
    assert (
        client.post(HOOK, content=payload(FIRING, {}), headers=headers).status_code
        == 422
    )
    with store.transaction(db) as conn:
        assert not conn.execute("select 1 from events").fetchone()
    submit(client, FIRING)
    changed = dict(FIRING, labels={"alertname": "Conflict"})
    response = client.post(
        HOOK,
        content=payload(dict(FIRING, fingerprint="other"), changed),
        headers=headers,
    )
    assert response.status_code == 409
    if shadow:
        assert len(migration.rows(db, "ops", "grafana")) == 1
        assert not receiver.starts
        return
    assert len(client.get(API + "/events").json()["items"]) == 1
    assert receiver.starts == ["ash"]


@pytest.mark.parametrize(
    "option",
    [
        {"agent_relay": {}},
        {"transport": "agent_relay"},
        {"receiver": "https://example.org/hook"},
    ],
)
def test_unsupported_destination_fails_closed(site, option):
    cfg, db, _ = site
    with pytest.raises(ValueError):
        create_app(dict(cfg, **option), db)


def test_firing_only_closes_without_wake_or_recursion(site, receiver):
    _, db, client = site
    [rule] = client.get(API + "/subscriptions").json()["items"]
    mutate(
        client,
        "/subscriptions/" + rule["id"],
        {"events": [alerts.FIRING]},
        revision=rule["revision"],
    ).raise_for_status()
    submit(client, FIRING)
    (closed,) = submit(client, RESOLVED)
    assert submit(client, RESOLVED) == [closed]
    assert trace(client, closed)["reason"] == "no_subscription"
    assert receiver.starts == ["ash"]
    with store.transaction(db) as conn:
        assert conn.execute("select count(*) from incidents").fetchone()[0] == 0
        assert conn.execute("select resolved from alert_state").fetchone()[0] == 1


@pytest.mark.parametrize("quiet", [-1, 86401, True, 1.5, "5"])
def test_quiet_config_rejected(site, quiet):
    config, db, _ = site
    config["sources"]["ops"]["quiet_seconds"] = quiet
    with pytest.raises(ValueError, match="quiet"):
        create_app(config, db)
