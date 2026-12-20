"""Exercise real MCP client/server sessions with a disposable HTTP boundary."""

import asyncio
import json
from pathlib import Path

import httpx
import pytest
from mcp.shared.exceptions import McpError
from mcp.shared.memory import create_connected_server_and_client_session

from wakoba.mcp import ADMIN_TOOLS, READ_TOOLS, RECOVERY_TOOLS, WRITE_TOOLS, make_server


def example(name):
    fixtures = Path(__file__).resolve().parents[1] / "examples/github-engineering-team"
    return json.loads((fixtures / f"{name}.json").read_text())


def exercise(handler, check):
    async def run():
        async with (
            httpx.AsyncClient(
                base_url="http://test", transport=httpx.MockTransport(handler)
            ) as client,
            create_connected_server_and_client_session(make_server(client)) as session,
        ):
            await check(session)

    asyncio.run(run())


def test_scoped_discovery_denied_transfer_and_redaction():
    attempts = []

    def respond(req):
        if req.url.path == "/api/v1/capabilities":
            return httpx.Response(200, json={"permissions": list(READ_TOOLS)})
        if req.url.path == "/api/v1/agents":
            return httpx.Response(
                200, json={"items": [example("agent")], "next_cursor": None}
            )
        attempts.append(req)
        return httpx.Response(403, json={"message": "private-detail"})

    async def check(session):
        assert {t.name for t in (await session.list_tools()).tools} == set(READ_TOOLS)
        agents = await session.call_tool("list_agents", {})
        assert "identities" not in agents.structuredContent["items"][0]
        assert "runtime_ash" not in agents.content[0].text
        result = await session.call_tool(
            "transfer_subscriptions",
            {
                "from_agent_id": "ash",
                "to_agent_id": "bo",
                "expected_revision": 7,
                "idempotency_key": "try-1",
                "dry_run": False,
                "include_unstarted_deliveries": True,
                "reason": "transfer",
            },
        )
        assert result.isError and result.structuredContent is None
        assert (
            "403" in result.content[0].text
            and "private-detail" not in result.content[0].text
        )
        assert (
            len(attempts) == 1
            and attempts[0].url.path == "/api/v1/subscriptions/transfer"
        )
        # Forward the exact operation so REST can deny and audit the attempted write.
        assert attempts[0].url.params["dry_run"] == "false"
        invalid = await session.call_tool("list_agents", {"role": "private-detail"})
        assert invalid.isError and "private-detail" not in invalid.content[0].text
        with pytest.raises(McpError, match="Unknown Wakoba tool"):
            await session.call_tool("invent_tool", {})

    exercise(respond, check)


def test_trace_preserves_all_matches_and_rule_revisions():
    def respond(req):
        if req.url.path == "/api/v1/capabilities":
            return httpx.Response(200, json={"permissions": ["trace_event"]})
        if req.url.path == "/api/v1/events":
            assert req.url.params["repository"] == "example/widgets"
            return httpx.Response(
                200,
                json={
                    "items": [{"event_id": "a"}, {"event_id": "b"}],
                    "next_cursor": "page2",
                },
            )
        event_id = req.url.path.split("/")[-2]
        return httpx.Response(
            200,
            json={
                "event_id": event_id,
                "source_id": "github",
                "event": example("simulation")["event"],
                "subscription_revisions": {"rule1": 1, "rule2": 7},
                "deliveries": [example("delivery")],
                "decision": "route",
                "reason": "current",
            },
        )

    async def check(session):
        result = await session.call_tool(
            "trace_event", {"repository": "example/widgets", "pull_request": 42}
        )
        page = result.structuredContent
        assert page["next_cursor"] == "page2"
        assert [row["event_id"] for row in page["items"]] == ["a", "b"]
        assert json.loads(result.content[0].text) == page
        assert "head_sha" not in result.content[0].text
        direct = await session.call_tool("trace_event", {"event_id": "b"})
        row = direct.structuredContent["items"][0]
        assert row == page["items"][1]
        assert row["subscription_revisions"] == {"rule1": 1, "rule2": 7}
        assert row["deliveries"][0]["execution_id"] == "run_3100"

    exercise(respond, check)


def test_simulation_and_guarded_edits():
    requests = []

    def respond(req):
        if req.url.path == "/api/v1/capabilities":
            return httpx.Response(
                200, json={"permissions": list(READ_TOOLS + WRITE_TOOLS)}
            )
        if req.url.path == "/api/v1/subscriptions/simulate":
            assert json.loads(req.content) == example("simulation")
            return httpx.Response(200, json=example("decision"))
        requests.append(req)
        return httpx.Response(
            200,
            json={
                "dry_run": True,
                "resource_id": "ci",
                "revision": 7,
                "affected": 1,
                "conflicts": [],
                "warnings": [],
            },
        )

    async def check(session):
        result = await session.call_tool("simulate_event", example("simulation"))
        assert result.structuredContent == example("decision")
        guard = {
            "expected_revision": 7,
            "dry_run": True,
            "idempotency_key": "preview-7",
        }
        update = await session.call_tool(
            "set_subscription",
            {**guard, "subscription_id": "ci", "subscription": {"enabled": False}},
        )
        assert not update.isError
        assert requests[0].method == "PATCH"
        assert requests[0].url.path == "/api/v1/subscriptions/ci"
        assert requests[0].url.params["dry_run"] == "true"
        assert requests[0].headers["If-Match"] == '"7"'
        assert requests[0].headers["Idempotency-Key"] == "preview-7"
        assert json.loads(requests[0].content) == {"enabled": False}

    exercise(respond, check)


def test_failure_pages_are_filtered_and_redacted():
    requests = []

    def respond(req):
        if req.url.path == "/api/v1/capabilities":
            return httpx.Response(200, json={"permissions": list(READ_TOOLS)})
        requests.append(req)
        assert req.method == "GET" and req.url.path == "/api/v1/deliveries"
        delivery = dict(
            example("delivery"),
            state=req.url.params["state"],
            receipt_id="private-receipt",
            execution_id=None,
        )
        return httpx.Response(200, json={"items": [delivery], "next_cursor": "next"})

    async def check(session):
        for args, state in [
            ({}, "failed"),
            (
                {
                    "state": "dead_lettered",
                    "agent_id": "ash",
                    "cursor": "p2",
                    "limit": 2,
                },
                "dead_lettered",
            ),
        ]:
            page = await session.call_tool("list_failed_deliveries", args)
            assert not page.isError
            assert dict(requests[-1].url.params) == {
                "state": state,
                **{k: str(v) for k, v in args.items()},
            }
            assert page.structuredContent["items"][0]["state"] == state
            assert page.structuredContent["next_cursor"] == "next"
            assert "private-receipt" not in page.content[0].text
        invalid = await session.call_tool(
            "list_failed_deliveries", {"state": "started"}
        )
        assert invalid.isError and len(requests) == 2

    exercise(respond, check)


def test_transfer_and_recovery_use_exact_preconditions():
    requests = []
    active = READ_TOOLS + WRITE_TOOLS + RECOVERY_TOOLS

    def respond(req):
        if req.url.path == "/api/v1/capabilities":
            return httpx.Response(200, json={"permissions": list(active)})
        requests.append(req)
        return httpx.Response(
            200,
            json={
                "dry_run": req.url.params["dry_run"] == "true",
                "resource_id": "delivery",
                "revision": 4,
                "affected": 1,
                "conflicts": [],
                "warnings": [],
            },
        )

    async def check(session):
        assert {t.name for t in (await session.list_tools()).tools} == set(active)
        guard = {"expected_revision": 3, "reason": "owner paused"}
        transfer = {
            "from_agent_id": "ash",
            "to_agent_id": "bo",
            "subscription_ids": ["sub_ci"],
            "include_unstarted_deliveries": True,
        }
        for dry in [True, False]:
            key = f"transfer-{dry}"
            result = await session.call_tool(
                "transfer_subscriptions",
                {**guard, **transfer, "dry_run": dry, "idempotency_key": key},
            )
            assert result.structuredContent["dry_run"] is dry
            request = requests[-1]
            assert (
                request.method == "POST"
                and request.url.path == "/api/v1/subscriptions/transfer"
            )
            assert (
                request.headers["If-Match"] == '"3"'
                and request.headers["Idempotency-Key"] == key
            )
            assert json.loads(request.content) == {**transfer, "reason": "owner paused"}
        for action in ["retry", "cancel", "reroute"]:
            target = {"agent_id": "bo"} if action == "reroute" else {}
            args = {
                **guard,
                **target,
                "dry_run": False,
                "action": action,
                "delivery_id": "del_42",
                "idempotency_key": action,
            }
            result = await session.call_tool("recover_delivery", args)
            assert not result.isError
            request = requests[-1]
            assert (
                request.method == "POST"
                and request.url.path == f"/api/v1/deliveries/del_42/{action}"
            )
            assert (
                request.headers["If-Match"] == '"3"'
                and request.headers["Idempotency-Key"] == action
            )
            assert request.url.params["dry_run"] == "false"
            assert json.loads(request.content) == {**target, "reason": "owner paused"}
            if target:
                del args["agent_id"]
            else:
                args["agent_id"] = "unexpected"
            invalid = await session.call_tool("recover_delivery", args)
            assert invalid.isError
        assert len(requests) == 5

    exercise(respond, check)


def test_overview_scopes_destination_page_and_redacts_runtime_details():
    health = {
        "status": "degraded",
        "active_agents": 2,
        "pending_deliveries": 1,
        "failed_deliveries": 3,
    }
    destination = {"id": "studio", "revision": 4, "enabled": True}

    def respond(req):
        assert req.method == "GET"
        if req.url.path == "/api/v1/capabilities":
            return httpx.Response(200, json={"permissions": list(READ_TOOLS)})
        if req.url.path == "/api/v1/health":
            assert not req.url.params
            return httpx.Response(200, json={**health, "debug": "private-detail"})
        assert req.url.path == "/api/v1/destinations"
        assert dict(req.url.params) == {"limit": "1", "cursor": "page2"}
        return httpx.Response(
            200,
            json={
                "items": [{**destination, "credential_ref": "private-detail"}],
                "next_cursor": "page3",
            },
        )

    async def check(session):
        tools = {tool.name for tool in (await session.list_tools()).tools}
        assert "router_overview" in tools and "reconcile_agents" not in tools
        result = await session.call_tool(
            "router_overview", {"limit": 1, "cursor": "page2"}
        )
        assert result.structuredContent == {
            **health,
            "destinations": {"items": [destination], "next_cursor": "page3"},
        }
        assert "private-detail" not in result.content[0].text

    exercise(respond, check)


def test_reconcile_requires_destination_revision_and_applies_guards():
    requests = []

    def respond(req):
        if req.url.path == "/api/v1/capabilities":
            return httpx.Response(
                200, json={"permissions": list(READ_TOOLS + ADMIN_TOOLS)}
            )
        requests.append(req)
        assert req.method == "POST" and req.url.path == "/api/v1/agents/reconcile"
        assert json.loads(req.content) == {"destination_id": "studio"}
        if req.headers["If-Match"] != '"4"':
            return httpx.Response(412, json={"message": "private-detail"})
        return httpx.Response(
            200,
            json={
                "dry_run": req.url.params["dry_run"] == "true",
                "resource_id": "studio",
                "revision": 4,
                "affected": 1,
                "conflicts": [],
                "warnings": [],
            },
        )

    async def check(session):
        assert "reconcile_agents" in {
            t.name for t in (await session.list_tools()).tools
        }
        args = {
            "destination_id": "studio",
            "dry_run": True,
            "idempotency_key": "preview",
        }
        invalid = await session.call_tool("reconcile_agents", args)
        assert invalid.isError and not requests
        stale = await session.call_tool(
            "reconcile_agents", {**args, "expected_revision": 3}
        )
        assert stale.isError and "412" in stale.content[0].text
        assert "private-detail" not in stale.content[0].text
        for dry, key in [(True, "preview-4"), (False, "apply-4")]:
            result = await session.call_tool(
                "reconcile_agents",
                {
                    **args,
                    "expected_revision": 4,
                    "dry_run": dry,
                    "idempotency_key": key,
                },
            )
            assert result.structuredContent["dry_run"] is dry
            assert requests[-1].headers["Idempotency-Key"] == key
            assert requests[-1].url.params["dry_run"] == str(dry).lower()

    exercise(respond, check)
