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
def setup(tmp_path, receiver, monkeypatch, request):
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
    if getattr(request, "param", None) == "rerun":
        config["receiver"] = config["receiver"].removesuffix("/wake")
        config["rerun"] = {
            "slug": "wake",
            "tokens": {aid: "trigger-" + aid for aid in config["memberships"]},
        }
        config["actors"][0]["runtime_control"] = True
        config["actors"].append(
            dict(
                id="team",
                role="lead",
                groups=["engineering"],
                sources=["src_github"],
                token="team-token",
            )
        )
        receiver.config = config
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
                labels=p.get("labels", []),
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


def test_merged_while_paused_never_starts(
    setup, receiver, monkeypatch, tmp_path, switch_family
):
    from wakoba import dispatch, migration

    client, ids, provider = setup
    db = tmp_path / "router.db"
    migration.enable(db)
    post(client)
    assert not receiver.sends
    switch_family(db, "src_github", "ci", "ci:11:900:2:completed")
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


def engine_fixture(receiver, monkeypatch):
    config = receiver.config
    rows = {aid: dict(id=aid, name=aid, status="idle") for aid in config["memberships"]}
    disabled = set()
    patches = []

    def engine(method, url, **kw):
        assert kw["headers"] == {"Authorization": "Bearer local-receiver"}
        path = url.removeprefix(config["receiver"] + "/agents")
        if not path:
            return httpx.Response(200, json=dict(agents=list(rows.values())))
        aid = path.split("/")[1]
        if method == "PATCH":
            patches.append(kw["json"])
            if getattr(receiver, "fail", False):
                raise httpx.ReadTimeout("no confirmation")
            (disabled.discard if kw["json"]["enabled"] else disabled.add)(aid)
        if path == f"/{aid}":
            return httpx.Response(
                200, json=dict(id=aid, config=dict(enabled=aid not in disabled))
            )
        if path == f"/{aid}/triggers/wake":
            return httpx.Response(
                200,
                json=dict(
                    slug="wake",
                    enabled=True,
                    methods=["POST"],
                    deliveryHeader="X-Delivery",
                ),
            )
        if path == f"/{aid}/triggers/wake/fire":
            assert method == "POST" and aid not in disabled
            payload = kw["json"]
            assert payload["token"] == "trigger-" + aid
            assert (
                payload["headers"]["x-delivery"]
                == json.loads(payload["body"])["delivery_id"]
            )
            receiver.starts.append(aid)
            if getattr(receiver, "drop_receipt", False):
                raise httpx.ReadTimeout("lost fire acknowledgement")
            return httpx.Response(
                202, json=dict(runId="run1", sessionId="session1", triggerSlug="wake")
            )
        assert path == f"/{aid}/runs/run1" and receiver.starts == [aid]
        return httpx.Response(
            200,
            json=dict(
                id="run1",
                agentId=aid,
                status="running",
                triggerSlug="wake",
                startedAt="2026-01-21T08:31:00Z",
            ),
        )

    monkeypatch.setattr(httpx, "request", engine)
    return rows, disabled, patches


def action(client, path, rev, key, preview=False, auth="management"):
    return client.post(
        API + "/agents/" + path,
        headers={
            "If-Match": f'"{rev}"',
            "Idempotency-Key": key,
            "Authorization": "Bearer " + auth,
        },
        params={"dry_run": preview},
        json={"destination_id": "dst_runtime"}
        if path == "reconcile"
        else {"reason": "test"},
    )


@pytest.mark.parametrize("setup", ["rerun"], indirect=True)
def test_runtime_lifecycle(setup, receiver, monkeypatch):
    client, ids, _ = setup
    rows, disabled, patches = engine_fixture(receiver, monkeypatch)

    def ash():
        return next(
            a
            for a in client.get(API + "/agents").json()["items"]
            if a["id"] == ids["ash"]
        )

    assert ash()["availability"] == "unknown"
    rows["ash"].update(name="Renamed", status="busy")
    del rows["bo"]
    disabled.add("sam")
    assert (
        action(client, "reconcile", 1, "denied", auth="team-token").status_code == 403
    )
    assert action(client, "reconcile", 1, "preview", True).json()["affected"] == 2
    assert ash()["revision"] == 1
    applied = action(client, "reconcile", 1, "apply").json()
    assert applied == action(client, "reconcile", 1, "apply").json()
    assert action(client, "reconcile", 1, "stale").status_code == 412
    assert ash()["name"] == "Renamed" and ash()["identities"][0]["username"] == "ash"
    assert {
        a["external_id"]: a["availability"]
        for a in client.get(API + "/agents").json()["items"]
    } == {"ash": "busy", "sam": "offline", "bo": "unknown"}
    receiver.fail = True
    pause = ids["ash"] + "/pause"
    assert action(client, pause, 2, "dry", True).is_success and not patches
    partial = action(client, pause, 2, "pause").json()
    assert partial["warnings"] and ash()["state"] == "paused"
    assert client.get(API + "/health").json()["status"] == "degraded"
    assert any(
        r["action"] == "runtime_disable" and r["outcome"] == "partial"
        for r in client.get(API + "/audit").json()["items"]
    )
    assert action(client, pause, 2, "pause").json() == partial and patches == [
        {"enabled": False}
    ]
    assert action(client, "reconcile", 2, "refresh").json()["warnings"]
    assert ash()["state"] == "paused"
    assert (
        action(
            client,
            ids["ash"] + "/resume",
            ash()["revision"],
            "blocked",
            auth="team-token",
        ).status_code
        == 409
    )
    receiver.fail = False
    assert not action(client, pause, ash()["revision"], "again").json()["warnings"]
    assert ash()["availability"] == "offline"
    assert not action(
        client, ids["ash"] + "/resume", ash()["revision"], "resume"
    ).json()["warnings"]
    assert ash()["state"] == "enabled" and ash()["availability"] == "busy"
    assert post(client)
    assert receiver.starts == ["ash"]


@pytest.mark.parametrize("setup", ["rerun"], indirect=True)
@pytest.mark.parametrize("obsolete", [True, False])
def test_rerun_ci_trace(setup, receiver, monkeypatch, tmp_path, obsolete):
    import asyncio

    from mcp.shared.memory import create_connected_server_and_client_session

    from wakoba import dispatch, recovery
    from wakoba.mcp import make_server

    client, ids, provider = setup
    _, disabled, _ = engine_fixture(receiver, monkeypatch)
    assert action(client, "reconcile", 1, "sync").is_success
    disabled.add("ash")
    if obsolete:
        provider["head"] = "H3"
    eid = post(client)
    assert post(client) == eid
    db = tmp_path / "router.db"
    config = receiver.config
    clock = recovery.clock() + 1
    monkeypatch.setattr(recovery, "clock", lambda: clock)
    dispatch.sweep(db, config)
    clock += 31
    app = create_app(config, db)
    dispatch.sweep(db, config)
    result = trace(client, eid)

    async def check():
        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://local",
                headers={"Authorization": "Bearer management"},
            ) as api,
            create_connected_server_and_client_session(make_server(api)) as session,
        ):
            output = await session.call_tool("trace_event", {"event_id": eid})
            assert not output.isError
            [item] = output.structuredContent["items"]
            assert item["reason"] == result["reason"]
            assert [(d["agent_id"], d["state"]) for d in item["deliveries"]] == [
                (d["agent_id"], d["state"]) for d in result["deliveries"]
            ]

    asyncio.run(check())
    if obsolete:
        assert (
            result["reason"] == "obsolete_head"
            and not receiver.starts
            and not result["deliveries"]
        )
    else:
        assert receiver.starts == ["sam"]
        [started] = [d for d in result["deliveries"] if d["state"] == "started"]
        assert started["agent_id"] == ids["sam"]
        assert (
            client.get(API + "/executions/" + started["execution_id"]).json()[
                "started_at"
            ]
            == "2026-01-21T08:31:00Z"
        )


@pytest.mark.parametrize("setup", ["rerun"], indirect=True)
def test_lost_rerun_receipt_never_wakes_replacement(
    setup, receiver, monkeypatch, tmp_path
):
    from wakoba import dispatch, recovery

    client, ids, _ = setup
    engine_fixture(receiver, monkeypatch)
    assert action(client, "reconcile", 1, "sync").is_success
    receiver.drop_receipt = True
    eid = post(client)
    assert receiver.starts == ["ash"]
    clock = recovery.clock() + recovery.WINDOW + 1
    monkeypatch.setattr(recovery, "clock", lambda: clock)
    for _ in range(2):
        dispatch.sweep(tmp_path / "router.db", receiver.config)
    [d] = trace(client, eid)["deliveries"]
    assert d["state"] == "dead_lettered" and d["execution_id"] is None
    assert d["reason"] == "start_unconfirmed" and d["agent_id"] == ids["ash"]
    assert receiver.starts == ["ash"]


@pytest.mark.parametrize("setup", ["rerun"], indirect=True)
def test_retirement_preserves_partial_pause_until_confirmed(
    setup, receiver, monkeypatch
):
    client, ids, _ = setup
    rows, disabled, patches = engine_fixture(receiver, monkeypatch)
    assert action(client, "reconcile", 1, "sync").is_success
    receiver.fail = True
    assert action(client, ids["ash"] + "/pause", 2, "pause").json()["warnings"]
    assert action(client, ids["ash"] + "/retire", 3, "retire").is_success
    assert action(client, "reconcile", 2, "still-pending").json()["warnings"]
    assert client.get(API + "/health").json()["status"] == "degraded"

    disabled.add("ash")
    rows["ash"]["name"] = "Changed after retirement"
    result = action(client, "reconcile", 3, "confirmed").json()
    assert result["affected"] == 1 and not result["warnings"]
    assert client.get(API + "/health").json()["status"] == "healthy"
    ash = client.get(API + "/agents/" + ids["ash"]).json()
    assert ash["state"] == "retired" and ash["name"] == "ash"
    assert patches == [{"enabled": False}]


def test_chief_configures_ci_ownership_over_mcp(setup, receiver):
    import asyncio

    from mcp.shared.memory import create_connected_server_and_client_session

    from wakoba.mcp import make_server

    client, ids, provider = setup
    provider["labels"] = [{"name": "owner:bo"}]
    recipient = {"resolve": "pull_request_label", "label_pattern": "owner:{name}"}

    async def manage():
        async with (
            httpx.AsyncClient(
                base_url="http://test",
                headers={"Authorization": "Bearer management"},
                transport=httpx.ASGITransport(app=client.app),
            ) as api,
            create_connected_server_and_client_session(make_server(api)) as chief,
        ):

            async def call(tool, **args):
                result = await chief.call_tool(tool, args)
                assert not result.isError, result.content
                return result.structuredContent

            catalogue = await call("list_event_types")
            ci = next(
                x for x in catalogue["items"] if x["type"] == "github.ci.completed"
            )
            assert {
                "pull_request_label",
                "pull_request_author",
                "pull_request_assignee",
            } <= set(ci["resolvers"])
            for i in range(2):
                edit = dict(
                    subscription_id=ids[i],
                    expected_revision=1,
                    subscription={"recipient": recipient},
                )
                await call(
                    "set_subscription",
                    **edit,
                    dry_run=True,
                    idempotency_key=f"preview-{i}",
                )
                await call(
                    "set_subscription",
                    **edit,
                    dry_run=False,
                    idempotency_key=f"commit-{i}",
                )
            rules = (await call("list_subscriptions"))["items"]
            assert len(rules) == 2 and all(
                x["recipient"] == recipient and x["revision"] == 2 for x in rules
            )
            event = json.loads(
                open("examples/github-engineering-team/simulation.json").read()
            )["event"]
            result = await call("simulate_event", source_id="src_github", event=event)
            assert result["agent_ids"] == [ids["bo"]]

    asyncio.run(manage())
    assert receiver.sends == []
    assert post(client) == post(client)
    assert receiver.starts == ["bo"] and len(receiver.sends) == 1


def test_label_reassignment_fences_old_delivery(setup, receiver):
    client, ids, p = setup
    for i in range(2):
        mutate(
            client,
            "/subscriptions/" + ids[i],
            {
                "recipient": {
                    "resolve": "pull_request_label",
                    "label_pattern": "owner:{name}",
                }
            },
            revision=1,
        ).raise_for_status()
    p.update(labels=[{"name": "owner:ash"}], change={"labels": [{"name": "owner:bo"}]})
    result = trace(client, post(client))
    assert receiver.starts == ["bo"]
    assert result["deliveries"][0]["state"] == "started"
