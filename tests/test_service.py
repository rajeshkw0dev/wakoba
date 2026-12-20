"""Signed provider fixtures -> real loopback HTTP -> independently counted starts."""

import hashlib
import hmac
import json
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient

from wakoba.app import create_app
from wakoba.common import now, validate

API = "/api/v1"
REPO = {"id": 11, "full_name": "example/widgets"}
RUN = dict(
    id=900,
    workflow_id=31,
    name="CI",
    run_attempt=2,
    status="completed",
    conclusion="success",
    head_sha="H2",
    pull_requests=[{"number": 42}],
)


@pytest.fixture
def receiver():
    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert self.headers["Authorization"] == "Bearer local-receiver"
            did = payload["delivery_id"]
            assert self.headers["Idempotency-Key"] == did
            self.server.sends.append(payload)
            ack = dict(delivery_id=did, receipt_id="rcpt_1", runtime_run_id="run_1")
            if self.server.confirm:
                self.server.starts.append(payload["external_id"])
                ack.update(started_at=now())
            self.send_response(202)
            self.end_headers()
            self.wfile.write(json.dumps(ack).encode())

    with ThreadingHTTPServer(("127.0.0.1", 0), Receiver) as server:
        server.sends = []
        server.starts = []
        server.confirm = True
        thread = Thread(target=server.serve_forever, args=(0.02,))
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


def mutate(client, path, body, key=None, revision=None):
    headers = {"Idempotency-Key": key or uuid4().hex}
    if revision:
        headers["If-Match"] = f'"{revision}"'
    return client.request(
        "POST" if not revision else "PATCH", API + path, json=body, headers=headers
    )


@pytest.fixture
def setup(tmp_path, receiver, monkeypatch):
    config = dict(
        actors=[
            dict(id="chief", role="chief", sources=["src_github"], token="management")
        ],
        destination_id="dst_runtime",
        receiver_token="local-receiver",
        receiver=f"http://127.0.0.1:{receiver.server_port}/wake",
        leads={"engineering": "sam"},
        identities={},
        memberships={n: ["engineering"] for n in ("sam", "ash", "bo")},
        sources={
            "src_github": dict(
                provider="github",
                repositories=["example/widgets"],
                group="engineering",
                secret="hook",
                token="private-github",
                senders=["123"],
            )
        },
    )
    db = tmp_path / "router.db"
    for i, name in enumerate(("ash", "bo", "sam"), 10001):
        config["identities"][name] = [
            dict(
                provider="github",
                external_id=str(i),
                username=name,
                aliases=[],
                verified=True,
            )
        ]
    headers = {"Authorization": "Bearer management"}
    client = TestClient(create_app(config, db), headers=headers)
    ids = {}
    for name in config["identities"]:
        resp = mutate(
            client,
            "/agents",
            dict(
                name=name,
                external_id=name,
                destination_id="dst_runtime",
                groups=["engineering"],
            ),
        )
        ids[name] = resp.raise_for_status().json()["resource_id"]
    rule = json.loads(open("examples/github-engineering-team/subscription.json").read())
    for i in range(2):
        ids[i] = (
            mutate(client, "/subscriptions", dict(rule, name=f"Build {i}"))
            .raise_for_status()
            .json()["resource_id"]
        )
    p = dict(owners=[10001], head="H2", reads=0, comment="@ash please review")

    def github(url, **kwargs):
        assert kwargs["headers"]["Authorization"] == "Bearer private-github"
        if url.endswith("/pulls/42"):
            p["reads"] += 1
            if p["reads"] == 2:
                p.update(p.get("change", {}))
            data = dict(
                number=42,
                state=p.get("state", "open"),
                head=dict(sha=p["head"]),
                base={"repo": REPO},
                assignees=[{"id": i} for i in p["owners"]],
            )
        elif url.endswith("/issues/comments/77"):
            data = dict(id=77, user={"id": 123}, body=p["comment"])
        else:
            assert url.endswith("/actions/workflows/31/runs")
            data = {"workflow_runs": [RUN]}
        return httpx.Response(200, request=httpx.Request("GET", url), json=data)

    monkeypatch.setattr(httpx, "get", github)
    yield client, ids, p
    client.close()
    with TestClient(create_app(config, db), headers=headers) as restarted:
        assert len(restarted.get(API + "/agents").json()["items"]) == 3


def post(client, run=RUN, comment=None, action="created"):
    payload = dict(
        repository=REPO, sender={"id": 123}, action="completed", workflow_run=run
    )
    if comment:
        payload = dict(
            repository=REPO,
            sender={"id": 123},
            action=action,
            comment=dict(id=77, user={"id": 123}, body=comment),
        )
    raw = json.dumps(payload).encode()
    return (
        client.post(
            "/hooks/github/src_github",
            content=raw,
            headers={
                "X-Hub-Signature-256": "sha256="
                + hmac.digest(b"hook", raw, hashlib.sha256).hex(),
                "X-GitHub-Event": "issue_comment" if comment else "workflow_run",
                "X-GitHub-Delivery": uuid4().hex,
            },
        )
        .raise_for_status()
        .json()["receipt_id"]
    )


def trace(client, eid):
    result = client.get(API + f"/events/{eid}/trace").raise_for_status().json()
    validate("Trace", result)
    assert "private-github" not in json.dumps(result)
    return result


def test_ci_walkthrough(setup, receiver):
    client, ids, p = setup
    preview = json.loads(
        open("examples/github-engineering-team/simulation.json").read()
    )
    preview["assume"]["agent_id"] = ids["ash"]
    simulated = (
        client.post(API + "/subscriptions/simulate", json=preview)
        .raise_for_status()
        .json()
    )
    assert simulated["agent_ids"] == [ids["sam"]]
    assert (
        client.post(
            API + "/subscriptions/simulate", json=dict(preview, source_id="other")
        ).status_code
        == 403
    )
    assert not receiver.sends and not client.get(API + "/events").json()["items"]
    p["head"] = "H3"
    stale = trace(client, post(client, dict(RUN, id=899)))
    assert stale["reason"] == "obsolete_head" and not receiver.sends
    p["head"] = "H2"
    eid = post(client)
    assert post(client) == eid
    assert (
        mutate(
            client, "/subscriptions/" + ids[0], {"enabled": False}, revision=1
        ).status_code
        == 200
    )
    result = trace(client, eid)
    assert result["subscription_revisions"] == {ids[0]: 1, ids[1]: 1}
    (delivery,) = result["deliveries"]
    assert delivery["state"] == "started" and delivery["receipt_id"] == "rcpt_1"
    execution = client.get(API + "/executions/" + delivery["execution_id"]).json()
    validate("Execution", execution)
    assert receiver.starts == ["ash"] and len(receiver.sends) == 1
    print(
        json.dumps(
            dict(
                simulated=simulated["reason"],
                obsolete=stale["reason"],
                decision=result["decision"],
                rules=result["subscription_revisions"],
                receipt=delivery["receipt_id"],
                execution=execution["runtime_run_id"],
                starts=receiver.starts,
            )
        )
    )


@pytest.mark.parametrize(
    "change,expected",
    [
        ({"state": "closed"}, []),
        ({"owners": [10002]}, ["bo"]),
        ({"owners": [10001, 10002]}, ["sam"]),
    ],
)
def test_provider_changes_before_send(setup, receiver, change, expected):
    client, ids, p = setup
    p["change"] = change
    result = trace(client, post(client))
    assert result["initial_agent_ids"] == [ids["ash"]]
    assert receiver.starts == expected
    assert len(receiver.sends) == len(expected)


def test_concurrent_mentions(setup, receiver):
    client, ids, p = setup
    mutate(
        client,
        "/subscriptions",
        dict(
            name="mention",
            enabled=True,
            source_id="src_github",
            events=["github.mention.created"],
            recipient={"resolve": "mentioned_agents"},
            delivery={"fallback": "none", "acknowledgement": "execution_started"},
        ),
    ).raise_for_status()
    with ThreadPoolExecutor(max_workers=4) as pool:
        receipts = list(
            pool.map(lambda _: post(client, comment=p["comment"]), range(5))
        )
    assert set(receipts) == {post(client, comment=p["comment"])}
    assert receiver.starts == ["ash"] and len(receiver.sends) == 1


def test_reserved_id_is_not_a_start(setup, receiver):
    client, _, _ = setup
    receiver.confirm = False
    result = trace(client, post(client))
    (delivery,) = result["deliveries"]
    assert delivery["state"] == "accepted" and delivery["execution_id"] is None
    assert not receiver.starts


def test_revisions_and_replay(setup):
    client, ids, _ = setup
    path = "/agents/" + ids["ash"]
    body = {"name": "renamed"}
    first = mutate(client, path, body, "edit", 1).raise_for_status()
    assert mutate(client, path, body, "edit", 1).json() == first.json()
    assert mutate(client, path, body, "new", 1).status_code == 412
    assert mutate(client, path, {"name": "different"}, "edit", 1).status_code == 409
    assert (
        client.patch(
            API + path, headers={"Idempotency-Key": "k"}, json=body
        ).status_code
        == 428
    )
    assert (
        client.get(API + path, headers={"Authorization": "Bearer hook"}).status_code
        == 401
    )


def test_edit_before_dispatch_and_repeated_metadata(setup, receiver, monkeypatch):
    client, _, p = setup
    mutate(
        client,
        "/subscriptions",
        dict(
            name="addresses",
            enabled=True,
            source_id="src_github",
            events=["github.mention.created", "github.mention.updated"],
            recipient={"resolve": "mentioned_agents"},
            delivery={"fallback": "none", "acknowledgement": "execution_started"},
        ),
    ).raise_for_status()
    original = httpx.get
    calls = []

    def edit(*args, **kwargs):
        if calls:
            p["comment"] = "@bo please review"
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(httpx, "get", edit)
    prior = post(client, comment=p["comment"])
    assert trace(client, prior)["reason"] == "comment_changed"
    assert not receiver.sends
    current = post(client, comment=p["comment"], action="edited")
    assert current == post(client, comment=p["comment"], action="edited")
    assert receiver.starts == ["bo"] and len(receiver.sends) == 1


def test_delete_before_dispatch(setup, receiver, monkeypatch):
    client, _, p = setup
    mutate(
        client,
        "/subscriptions",
        dict(
            name="addresses",
            enabled=True,
            source_id="src_github",
            events=["github.mention.created"],
            recipient={"resolve": "mentioned_agents"},
            delivery={"fallback": "none", "acknowledgement": "execution_started"},
        ),
    ).raise_for_status()
    original = httpx.get
    calls = []

    def remove(url, **kwargs):
        calls.append(url)
        if len(calls) == 1:
            return original(url, **kwargs)
        return httpx.Response(
            404 if url.endswith("/77") else 200,
            json=[],
            request=httpx.Request("GET", url),
        )

    monkeypatch.setattr(httpx, "get", remove)
    assert (
        trace(client, post(client, comment=p["comment"]))["reason"] == "comment_deleted"
    )
    assert not receiver.sends


def test_pagination_and_preview(setup):
    client, ids, _ = setup
    cursor = client.get(API + "/agents?limit=1").json()["next_cursor"]
    assert (
        client.get(
            API + "/subscriptions", params={"limit": 1, "cursor": cursor}
        ).status_code
        == 400
    )
    path = API + "/agents/" + ids["ash"]
    headers = {"Idempotency-Key": "preview", "If-Match": '"1"'}
    preview = client.patch(
        path + "?dry_run=true", headers=headers, json={"name": "preview"}
    )
    assert preview.json()["dry_run"]
    assert client.get(path).json()["name"] == "ash"
    assert (
        client.patch(path, headers=headers, json={"name": "preview"}).status_code == 409
    )


def test_revoked_identity_is_not_trusted_on_restart(tmp_path, receiver):
    config = dict(
        actors=[dict(id="admin", role="admin", token="manager", sources=[])],
        sources={},
        destination_id="dst",
        receiver=f"http://127.0.0.1:{receiver.server_port}",
        receiver_token="local-receiver",
        leads={},
        identities={"ash": [dict(provider="github", external_id="1", verified=True)]},
    )
    database = tmp_path / "proofs.db"
    auth = {"Authorization": "Bearer manager"}
    with TestClient(create_app(config, database), headers=auth) as client:
        agent = (
            mutate(
                client,
                "/agents",
                dict(name="Ash", external_id="ash", destination_id="dst"),
            )
            .raise_for_status()
            .json()
        )
        path = API + "/agents/" + agent["resource_id"]
        assert client.get(path).json()["identities"][0]["verified"]
    config["identities"].clear()
    with TestClient(create_app(config, database), headers=auth) as client:
        record = client.get(path).json()
        assert record["revision"] == 2 and not record["identities"][0]["verified"]


def test_merged_while_paused_never_starts(setup, receiver, monkeypatch, tmp_path):
    from wakoba import dispatch

    client, ids, provider = setup
    held = []
    with monkeypatch.context() as patch:
        patch.setattr(dispatch, "process", lambda *args: held.append(args))
        eid = post(client)
    path = API + "/agents/" + ids["ash"]
    for action, revision in [("pause", 1), ("resume", 2)]:
        client.post(
            path + "/" + action,
            json={"reason": "availability"},
            headers={"Idempotency-Key": action, "If-Match": f'"{revision}"'},
        ).raise_for_status()
        provider["state"] = "closed"
    dispatch.process(*held[0])
    (d,) = trace(client, eid)["deliveries"]
    assert (
        d["state"] == "superseded" and d["reason"] == "pr_closed" and not receiver.sends
    )
