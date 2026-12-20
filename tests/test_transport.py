"""Exercise each transport in isolation. No model, broker or external service needed."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import httpx
import pytest

from wakoba.transport import check_transport, lookup, send

DELIVERY = "del_one"
BODY = {
    "delivery_id": DELIVERY,
    "external_id": "agent",
    "reason": "matched",
    "event": {"subject": "demo"},
    "expires_at": "2026-01-01T00:15:00Z",
}
DIRECT = {"receiver": "http://127.0.0.1:8899/wake", "receiver_token": "runtime"}
OUTPOST = {
    "url": "http://127.0.0.1:3333/api/v1/publish",
    "tenant_id": "example",
    "destination_id": "runtime",
    "token": "broker",
}
ACK = {"delivery_id": DELIVERY, "receipt_id": "receipt", "runtime_run_id": "run"}
START = {**ACK, "started_at": "2026-01-01T00:00:00Z"}
FINISH = {**START, "state": "completed", "finished_at": "2026-01-01T00:01:00Z"}
REJECT = {"delivery_id": DELIVERY, "state": "rejected", "accepted": False}


def test_outpost_http_publish_and_runtime_lookup():
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append(
                (
                    self.path,
                    self.headers["Authorization"],
                    self.headers["Idempotency-Key"],
                    body,
                )
            )
            self.send_response(202)
            self.end_headers()
            # An intermediary cannot vouch for any destination execution.
            self.wfile.write(json.dumps(FINISH).encode())

        def do_GET(self):
            requests.append((self.path, self.headers["Authorization"]))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps(START).encode())

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        base = f"http://127.0.0.1:{server.server_port}"
        cfg = {
            **DIRECT,
            "receiver": base + "/wake",
            "outpost": {**OUTPOST, "url": base + "/api/v1/publish"},
        }
        check_transport(cfg)
        thread = Thread(target=server.serve_forever, args=(0.02,))
        thread.start()
        try:
            assert send(cfg, BODY) == {"state": "accepted"}
            assert lookup(cfg, DELIVERY)["state"] == "started"
        finally:
            server.shutdown()
            thread.join()
    assert requests == [
        (
            "/api/v1/publish",
            "Bearer broker",
            DELIVERY,
            {
                "id": DELIVERY,
                "tenant_id": "example",
                "destination_id": "runtime",
                "eligible_for_retry": True,
                "data": BODY,
            },
        ),
        ("/wake/" + DELIVERY, "Bearer runtime"),
    ]


@pytest.mark.parametrize(
    "patch",
    [
        {"url": "http://127.0.0.1:8899/unapproved"},
        {"url": "http://127.0.0.1@different.example/api/v1/publish"},
        {"url": "http://user@127.0.0.1/api/v1/publish"},
        {"tenant_id": ""},
        {"destination_id": None},
        {"token": ""},
    ],
)
def test_invalid_outpost_settings(patch):
    with pytest.raises(ValueError):
        check_transport({**DIRECT, "outpost": {**OUTPOST, **patch}})


@pytest.mark.parametrize(
    ("status", "ack", "expected"),
    [
        (200, START, "started"),
        (200, FINISH, "completed"),
        (200, {**FINISH, "state": "failed"}, "failed"),
        (200, {**FINISH, "finished_at": "2025-12-30T13:14:15Z"}, "accepted"),
        (200, {**START, "state": "completed"}, "accepted"),
        (200, {**START, "started_at": "invalid"}, "accepted"),
        (200, {**START, "runtime_run_id": None}, "accepted"),
        (200, {**START, "delivery_id": "other"}, "unknown"),
        (200, ACK, "accepted"),
        (404, REJECT, "unknown"),
        (200, REJECT, "rejected"),
        (200, {**REJECT, **START}, "unknown"),
        (302, START, "unknown"),
        (503, START, "unknown"),
    ],
)
def test_runtime_lookup_requires_correlated_evidence(
    monkeypatch, status, ack, expected
):
    def read(url, **kwargs):
        assert kwargs["follow_redirects"] is False and kwargs["trust_env"] is False
        return httpx.Response(status, json=ack)

    monkeypatch.setattr(httpx, "get", read)
    result = lookup(DIRECT, DELIVERY)
    assert result["state"] == expected
    if expected == "accepted":
        assert "started_at" not in result
        if ack.get("runtime_run_id"):
            assert result["runtime_run_id"] == "run"
    if expected == "rejected":
        assert lookup({**DIRECT, "outpost": OUTPOST}, DELIVERY) == {"state": "unknown"}


def test_confirmed_nonacceptance_only_direct(monkeypatch):
    ack = {**REJECT, "reason": "agent_unavailable"}
    monkeypatch.setattr(httpx, "post", lambda *a, **kw: httpx.Response(503, json=ack))
    assert send(DIRECT, BODY) == {"state": "rejected", "reason": "agent_unavailable"}
    assert send({**DIRECT, "outpost": OUTPOST}, BODY) == {"state": "unknown"}
    ack["delivery_id"] = "other"
    assert send(DIRECT, BODY) == {"state": "unknown"}


def test_outpost_timeout_never_posts_to_runtime(monkeypatch):
    urls = []

    def lost(url, **kwargs):
        urls.append(url)
        raise httpx.ReadTimeout("lost")

    monkeypatch.setattr(httpx, "post", lost)
    assert send({**DIRECT, "outpost": OUTPOST}, BODY) == {"state": "unknown"}
    assert urls == [OUTPOST["url"]]
