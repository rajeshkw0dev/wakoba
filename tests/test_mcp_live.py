"""MCP → authenticated ASGI service → SQLite. Mock only the downstream runtime."""

import asyncio

import httpx
from mcp.shared.memory import create_connected_server_and_client_session

from wakoba import migration
from wakoba.app import create_app
from wakoba.mcp import make_server


async def call(session, name, **args):
    result = await session.call_tool(name, args)
    assert not result.isError, result.content
    return result.structuredContent


def test_mcp_trace_and_denied_transfer(tmp_path, monkeypatch, switch_family):
    starts = []

    def receiver(url, *, json, **kwargs):
        starts.append(json["external_id"])
        return httpx.Response(
            200,
            request=httpx.Request("POST", url),
            json={
                "delivery_id": json["delivery_id"],
                "receipt_id": "ack1",
                "started_at": "2026-01-21T08:31:00Z",
                "runtime_run_id": "run1",
            },
        )

    monkeypatch.setattr(httpx, "post", receiver)
    config = {
        "actors": [{"id": "owner", "role": "admin", "sources": ["g"], "token": "test"}],
        "sources": {
            "g": {
                "provider": "generic",
                "origin": "urn:demo",
                "group": "eng",
                "secret": "s",
            }
        },
        "receiver": "http://127.0.0.1:8999",
        "receiver_token": "a",
        "destination_id": "dst",
        "identities": {},
        "leads": {},
    }

    def connect(token):
        return httpx.AsyncClient(
            base_url="http://local",
            headers={"Authorization": f"Bearer {token}"},
            transport=httpx.ASGITransport(app=create_app(config, tmp_path / "test.db")),
        )

    async def run():
        async with (
            connect("test") as admin,
            create_connected_server_and_client_session(make_server(admin)) as lead,
        ):
            ids = []
            for name in ("ash", "bo"):
                created = await call(
                    lead,
                    "register_agent",
                    agent={
                        "name": name,
                        "external_id": name,
                        "destination_id": "dst",
                        "groups": ["eng"],
                    },
                    dry_run=False,
                    idempotency_key=name,
                )
                ids.append(created["resource_id"])
            rule = {
                "name": "watch",
                "source_id": "g",
                "enabled": True,
                "events": ["generic.event"],
                "recipient": {"resolve": "agent", "agent_id": ids[0]},
                "delivery": {
                    "fallback": "none",
                    "acknowledgement": "execution_started",
                },
            }
            revisions = {}
            for key in ("first", "second"):
                created = await call(
                    lead,
                    "set_subscription",
                    subscription=rule,
                    dry_run=False,
                    idempotency_key=key,
                )
                revisions[created["resource_id"]] = created["revision"]
            event = {
                "specversion": "1.0",
                "id": "build",
                "source": "urn:demo",
                "type": "generic.event",
                "subject": "build/1",
                "time": "2026-01-21T08:30:00Z",
                "datacontenttype": "application/json",
                "data": {"detail": "private-value"},
            }
            preview = await call(lead, "simulate_event", source_id="g", event=event)
            assert preview["agent_ids"] == [ids[0]] and not starts
            db = tmp_path / "test.db"
            migration.enable(db)
            shadow = await admin.post(
                "/hooks/generic/g", headers={"Authorization": "Bearer s"}, json=event
            )
            assert shadow.status_code == 202 and not starts
            switch_family(db, "g", "generic", "build")
            receipt = await admin.post(
                "/hooks/generic/g", headers={"Authorization": "Bearer s"}, json=event
            )
            event_id = receipt.raise_for_status().json()["receipt_id"]
            assert starts == ["ash"]
            await call(
                lead,
                "set_subscription",
                subscription_id=next(iter(revisions)),
                expected_revision=1,
                subscription={"enabled": False},
                idempotency_key="pause",
                dry_run=False,
            )
            trace = await call(lead, "trace_event", event_id=event_id)
            row = trace["items"][0]
            assert row["subscription_revisions"] == revisions
            assert row["deliveries"][0]["state"] == "started"
            assert "private-value" not in str(row)
            before = await call(lead, "list_subscriptions")
            config["actors"].append(
                {
                    "id": "bo",
                    "agent_id": ids[1],
                    "role": "agent",
                    "token": "limited",
                    "sources": ["g"],
                }
            )
            async with (
                connect("limited") as agent,
                create_connected_server_and_client_session(make_server(agent)) as bo,
            ):
                assert (await call(bo, "list_subscriptions"))["items"] == []
                denied = await bo.call_tool(
                    "transfer_subscriptions",
                    {
                        "from_agent_id": ids[0],
                        "to_agent_id": ids[1],
                        "expected_revision": 4,
                        "idempotency_key": "transfer",
                        "dry_run": False,
                        "reason": "test",
                        "include_unstarted_deliveries": True,
                    },
                )
                assert denied.isError and "403" in denied.content[0].text
                assert (
                    await bo.call_tool("trace_event", {"event_id": event_id})
                ).isError
            assert before == await call(lead, "list_subscriptions")
            audit = (
                (await admin.get("/api/v1/audit")).raise_for_status().json()["items"]
            )
            assert any(
                entry["principal_id"] == "bo"
                and entry["outcome"] == "forbidden"
                and "transfer" in entry["action"]
                for entry in audit
            )

            own = await call(
                lead,
                "set_subscription",
                subscription={
                    **rule,
                    "recipient": {"resolve": "agent", "agent_id": ids[1]},
                },
                dry_run=False,
                idempotency_key="bo-watch",
            )
            fanout = await admin.post(
                "/hooks/generic/g",
                headers={"Authorization": "Bearer s"},
                json={**event, "id": "shared-build"},
            )
            eid = fanout.raise_for_status().json()["receipt_id"]
            async with connect("limited") as agent:
                page = (
                    (await agent.get("/api/v1/deliveries", params={"event_id": eid}))
                    .raise_for_status()
                    .json()
                )
                (delivery,) = page["items"]
                assert delivery["subscription_ids"] == [own["resource_id"]]
                detail = await agent.get("/api/v1/deliveries/" + delivery["id"])
                assert detail.json() == delivery
            full = await call(lead, "trace_event", event_id=eid)
            assert len(full["items"][0]["subscription_revisions"]) == 2
            evidence = (
                (await admin.get(f"/api/v1/events/{eid}/trace"))
                .raise_for_status()
                .json()
            )
            assert all(len(d["subscription_ids"]) == 1 for d in evidence["deliveries"])
            await call(
                lead,
                "remove_subscription",
                subscription_id=own["resource_id"],
                expected_revision=1,
                dry_run=False,
                idempotency_key="remove-bo",
            )
            async with connect("limited") as agent:
                after = await agent.get("/api/v1/deliveries/" + delivery["id"])
                assert after.raise_for_status().json()["subscription_ids"] == []
            assert await call(lead, "trace_event", event_id=eid) == full

    asyncio.run(run())
