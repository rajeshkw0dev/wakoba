"""A Chief replaces a reviewer via MCP and verifies delivery in both interfaces."""

import asyncio

import httpx
from mcp.shared.memory import create_connected_server_and_client_session

from wakoba import dispatch, recovery, rerun
from wakoba.app import create_app
from wakoba.common import now
from wakoba.mcp import make_server


def test_chief_replaces_reviewer(tmp_path, monkeypatch):
    database = tmp_path / "chief.db"
    config = {
        "actors": [
            {
                "id": "chief",
                "role": "chief",
                "sources": ["reviews"],
                "token": "management",
            }
        ],
        "sources": {
            "reviews": {
                "provider": "generic",
                "group": "eng",
                "origin": "urn:reviews",
                "secret": "ingress",
            }
        },
        "receiver": "http://127.0.0.1:8999",
        "receiver_token": "local",
        "rerun": {"slug": "wake", "tokens": {"ash": "t1", "bo": "t2"}},
        "destination_id": "studio",
        "identities": {},
        "leads": {},
        "memberships": {"ash": ["eng"], "bo": ["eng"]},
    }
    sent, lookups = [], []
    clock = recovery.clock()
    monkeypatch.setattr(recovery, "clock", lambda: clock)

    def agents(config):
        return {
            name: {"name": name, "enabled": True, "availability": "available"}
            for name in ("ash", "bo")
        }

    def send(config, body):
        sent.append(body["external_id"])
        return {"state": "accepted", "receipt_id": "run1", "runtime_run_id": "run1"}

    def lookup(config, external_id, run_id):
        lookups.append((external_id, run_id))
        return {
            "state": "started",
            "receipt_id": run_id,
            "runtime_run_id": run_id,
            "started_at": now(),
        }

    monkeypatch.setattr(rerun, "agents", agents)
    monkeypatch.setattr(rerun, "send", send)
    monkeypatch.setattr(rerun, "lookup", lookup)

    async def run():
        nonlocal clock
        async with (
            httpx.AsyncClient(
                base_url="http://test",
                headers={"Authorization": "Bearer management"},
                transport=httpx.ASGITransport(app=create_app(config, database)),
            ) as api,
            create_connected_server_and_client_session(make_server(api)) as chief,
        ):

            async def call(name, **args):
                result = await chief.call_tool(name, args)
                assert not result.isError, result.content
                return result.structuredContent

            async def agent(agent_id):
                rows = (await call("list_agents"))["items"]
                return next(row for row in rows if row["id"] == agent_id)

            tools = {t.name for t in (await chief.list_tools()).tools}
            assert len(tools) == 14
            assert (await call("list_event_types"))["items"][0][
                "source_id"
            ] == "reviews"
            assert {
                "router_overview",
                "reconcile_agents",
                "transfer_subscriptions",
            } <= tools
            [destination] = (await call("router_overview"))["destinations"]["items"]
            assert destination == {"id": "studio", "revision": 1, "enabled": True}
            ids = []
            for name in ("ash", "bo"):
                created = await call(
                    "register_agent",
                    agent={
                        "name": f"old-{name}",
                        "external_id": name,
                        "destination_id": destination["id"],
                        "groups": ["eng"],
                    },
                    dry_run=False,
                    idempotency_key=name,
                )
                ids.append(created["resource_id"])
            ash, bo = ids
            synced = await call(
                "reconcile_agents",
                destination_id=destination["id"],
                expected_revision=destination["revision"],
                dry_run=False,
                idempotency_key="sync",
            )
            assert synced["affected"] == 2
            assert (await agent(bo))["name"] == "bo"
            assert (await agent(bo))["availability"] == "available"
            rule = await call(
                "set_subscription",
                subscription={
                    "name": "reviewer",
                    "source_id": "reviews",
                    "enabled": True,
                    "events": ["generic.event"],
                    "recipient": {"resolve": "agent", "agent_id": ash},
                    "delivery": {
                        "fallback": "none",
                        "acknowledgement": "execution_started",
                    },
                },
                dry_run=False,
                idempotency_key="watch",
            )
            event = {
                "specversion": "1.0",
                "id": "request",
                "source": "urn:reviews",
                "type": "generic.event",
                "subject": "review/1",
                "time": now(),
                "datacontenttype": "application/json",
                "data": {"detail": "private-value"},
            }
            transfer = dict(
                from_agent_id=ash,
                to_agent_id=bo,
                expected_revision=(await agent(ash))["revision"],
                include_unstarted_deliveries=True,
                reason="replace reviewer",
            )
            preview = await call(
                "transfer_subscriptions",
                **transfer,
                dry_run=True,
                idempotency_key="preview",
            )
            assert preview["affected"] == 1 and preview["dry_run"]
            original = await call("simulate_event", source_id="reviews", event=event)
            assert original["agent_ids"] == [ash]
            apply = dict(**transfer, dry_run=False, idempotency_key="apply")
            moved = await call("transfer_subscriptions", **apply)
            assert moved["affected"] == 1 and not moved["dry_run"]
            assert await call("transfer_subscriptions", **apply) == moved
            await call(
                "update_agent",
                action="retire",
                agent_id=ash,
                reason="replaced",
                expected_revision=(await agent(ash))["revision"],
                dry_run=False,
                idempotency_key="retire",
            )
            assert (await agent(ash))["state"] == "retired"
            assert not sent

            response = await api.post(
                "/hooks/generic/reviews",
                json=event,
                headers={"Authorization": "Bearer ingress"},
            )
            eid = response.raise_for_status().json()["receipt_id"]
            [trace] = (await call("trace_event", event_id=eid))["items"]
            [pending] = trace["deliveries"]
            assert pending["agent_id"] == bo and pending["state"] == "accepted"
            assert pending["execution_id"] is None and not lookups
            clock += 31
            dispatch.sweep(database, config)
            assert sent == ["bo"] and lookups == [("bo", "run1")]
            [trace] = (await call("trace_event", event_id=eid))["items"]
            assert "private-value" not in str(trace)
            rest = (
                (await api.get(f"/api/v1/events/{eid}/trace")).raise_for_status().json()
            )
            assert (
                trace["subscription_revisions"]
                == rest["subscription_revisions"]
                == {rule["resource_id"]: rule["revision"] + 1}
            )
            [delivery] = trace["deliveries"]
            [record] = rest["deliveries"]
            assert delivery == {key: record[key] for key in delivery}
            assert delivery["agent_id"] == bo and delivery["state"] == "started"
            execution = (
                (await api.get(f"/api/v1/executions/{delivery['execution_id']}"))
                .raise_for_status()
                .json()
            )
            assert execution["runtime_run_id"] == "run1"
            assert execution["delivery_id"] == delivery["id"]

    asyncio.run(run())
