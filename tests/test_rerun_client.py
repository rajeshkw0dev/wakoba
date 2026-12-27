"""Rerun v0.40.1 engine wire contracts, with no live coworker or model access."""

import json

import httpx
import pytest

from wakoba import rerun
from wakoba.common import Error

CONFIG = {
    "receiver": "http://127.0.0.1:9999",
    "receiver_token": "engine",
    "rerun": {"slug": "wake", "tokens": {"alice": "trigger"}},
}
BODY = {"delivery_id": "del_one", "external_id": "alice", "event": {"subject": "héllo"}}
AGENT = {"id": "alice", "config": {"enabled": True}, "soul": "private"}
DISABLED = {"id": "alice", "config": {"enabled": False}}
TRIGGER = {
    "slug": "wake",
    "methods": ["POST"],
    "enabled": True,
    "deliveryHeader": "X-Wake-ID",
}
RECEIPT = {"triggerSlug": "wake", "sessionId": "session", "runId": "run"}
RUN = {
    "agentId": "alice",
    "id": "run",
    "triggerSlug": "wake",
    "status": "running",
    "startedAt": "2026-12-01T01:00:00Z",
    "finishedAt": None,
    "output": "private",
}


@pytest.fixture
def engine(monkeypatch):
    def responses(*items):
        queue = iter(items)
        calls = []

        def request(method, url, **kwargs):
            assert kwargs["follow_redirects"] is kwargs["trust_env"] is False
            assert kwargs["headers"] == {"Authorization": "Bearer engine"}
            assert url.startswith(CONFIG["receiver"] + "/agents")
            calls.append(
                (method, url.removeprefix(CONFIG["receiver"]), kwargs.get("json"))
            )
            item = next(queue)
            if isinstance(item, Exception):
                raise item
            if isinstance(item, httpx.Response):
                return item
            return httpx.Response(202 if method == "POST" else 200, json=item)

        monkeypatch.setattr(httpx, "request", request)
        return calls

    return responses


@pytest.mark.parametrize(
    "patch",
    [
        {"receiver": "http://remote.example"},
        {"receiver": "http://127.0.0.1/path"},
        {"receiver_token": "abc\n"},
        {"rerun": {"slug": "../fire", "tokens": {"alice": "trigger"}}},
        {"rerun": {"slug": "wake", "tokens": {"../alice": "trigger"}}},
        {"rerun": {"slug": "wake", "tokens": {}}},
        {"outpost": {}},
    ],
)
def test_private_config_only(patch):
    rerun.check(CONFIG)
    with pytest.raises(ValueError):
        rerun.check({**CONFIG, **patch})


def test_registry_and_confirmed_patch(engine):
    index = {
        "agents": [{"id": "alice", "name": "Alice", "status": "busy"}, {"id": "other"}]
    }
    calls = engine(index, AGENT, DISABLED, DISABLED, httpx.Response(401))
    assert rerun.agents(CONFIG) == {
        "alice": {"name": "Alice", "enabled": True, "availability": "busy"}
    }
    assert rerun.set_enabled(CONFIG, "alice", False)
    assert calls[-1] == ("PATCH", "/agents/alice", {"enabled": False})
    assert not rerun.set_enabled(CONFIG, "alice", True)
    assert not rerun.set_enabled(CONFIG, "other", True)
    with pytest.raises(Error) as caught:
        rerun.agents(CONFIG)
    assert caught.value.status == 503


def test_queued_is_receipt_only(engine):
    calls = engine(TRIGGER, AGENT, {**RECEIPT, "queued": True})
    assert rerun.send(CONFIG, BODY) == {
        "state": "accepted",
        "receipt_id": "run",
        "runtime_run_id": "run",
    }
    assert calls[:2] == [
        ("GET", "/agents/alice/triggers/wake", None),
        ("GET", "/agents/alice", None),
    ]
    method, path, fire = calls[2]
    assert (method, path) == ("POST", "/agents/alice/triggers/wake/fire")
    assert fire["headers"] == {"x-wake-id": "del_one"}
    assert fire["token"] == "trigger" and fire["method"] == "POST"
    assert json.loads(fire["body"]) == BODY
    assert fire["bodyBytes"] == len(fire["body"].encode())


def test_preflight_fails_closed(engine):
    calls = engine(
        TRIGGER,
        DISABLED,
        {**TRIGGER, "deliveryHeader": ""},
        TRIGGER,
        httpx.Response(503),
    )
    assert rerun.send(CONFIG, BODY) == {
        "state": "rejected",
        "reason": "agent_unavailable",
    }
    assert rerun.send(CONFIG, BODY) == {"state": "rejected"}
    assert rerun.send(CONFIG, {**BODY, "external_id": "other"}) == {"state": "rejected"}
    assert rerun.send(CONFIG, BODY) == {"state": "rejected"}
    assert all(method == "GET" for method, *_ in calls)


@pytest.mark.parametrize(
    "response",
    [
        httpx.ReadTimeout("timeout"),
        httpx.Response(302),
        httpx.Response(200, json={"duplicate": True}),
        {**RECEIPT, "held": True, "runId": None},
        {**RECEIPT, "triggerSlug": "other"},
    ],
)
def test_never_resend_ambiguous_fire(engine, response):
    calls = engine(TRIGGER, AGENT, response)
    assert rerun.send(CONFIG, BODY) == {"state": "unknown"}
    assert len(calls) == 3


@pytest.mark.parametrize(
    ("status", "state"),
    [
        ("running", "started"),
        ("done", "completed"),
        ("error", "failed"),
        ("cancelled", "failed"),
    ],
)
def test_execution_requires_matching_run(engine, status, state):
    end = None if status == "running" else "2026-12-01T01:01:00Z"
    calls = engine({**RUN, "status": status, "finishedAt": end})
    assert rerun.lookup(CONFIG, "alice", "run") == {
        "state": state,
        "receipt_id": "run",
        "runtime_run_id": "run",
        "started_at": RUN["startedAt"],
        "finished_at": end,
    }
    assert calls == [("GET", "/agents/alice/runs/run", None)]


@pytest.mark.parametrize(
    "patch",
    [
        {"agentId": "bob"},
        {"id": "other"},
        {"triggerSlug": "other"},
        {"startedAt": None},
        {"status": "done"},
        {"status": "done", "finishedAt": "2026-01-01T00:00:00Z"},
    ],
)
def test_no_false_starts(engine, patch):
    engine({**RUN, **patch})
    assert rerun.lookup(CONFIG, "alice", "run") == {"state": "unknown"}


def test_workflow_recovery_distinguishes_cancellation(engine):
    engine({**RUN, "status": "cancelled", "finishedAt": "2026-12-01T01:01:00Z"})
    result = rerun.lookup(CONFIG, "alice", "run", distinguish_cancelled=True)
    assert result["state"] == "cancelled"
