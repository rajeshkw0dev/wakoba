"""Exercise real MCP client/server sessions with a disposable HTTP boundary."""

import asyncio
import json
from pathlib import Path

import httpx
import pytest
from mcp.shared.exceptions import McpError
from mcp.shared.memory import create_connected_server_and_client_session

from wakoba.mcp import READ_TOOLS, WRITE_TOOLS, make_server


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
        assert attempts[0].url.params["dry_run"] == "true"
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
