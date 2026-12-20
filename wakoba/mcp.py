"""Local stdio bridge to Wakoba's authenticated management API."""

import asyncio
import json
import os
from pathlib import Path

import httpx
from jsonschema import Draft202012Validator
from mcp import types
from mcp.server.lowlevel import Server
from mcp.server.stdio import stdio_server
from mcp.shared.exceptions import McpError

READ_TOOLS = (
    "router_overview",
    "list_agents",
    "list_event_types",
    "list_subscriptions",
    "list_failed_deliveries",
    "trace_event",
    "simulate_event",
)
WRITE_TOOLS = (
    "register_agent",
    "update_agent",
    "set_subscription",
    "remove_subscription",
    "transfer_subscriptions",
)
RECOVERY_TOOLS = ("recover_delivery",)
ADMIN_TOOLS = ("reconcile_agents",)
_SUPPORTED = READ_TOOLS + WRITE_TOOLS + RECOVERY_TOOLS + ADMIN_TOOLS
_PAGES = {
    "list_agents": "agents",
    "list_event_types": "event-types",
    "list_subscriptions": "subscriptions",
    "list_failed_deliveries": "deliveries",
}
_CATALOG = Path(__file__).resolve().parents[1] / "contracts/mcp/tools.json"
_TOOLS = {
    tool["name"]: types.Tool(**tool)
    for tool in json.loads(_CATALOG.read_text())["tools"]
}
_API = "/api/v1/"


def _project(record, schema):
    """Return only contracted fields, especially on agents and execution evidence."""
    return {key: record[key] for key in schema["properties"] if key in record}


async def _trace(client, args):
    if "event_id" in args:
        ids, cursor = [args["event_id"]], None
    else:
        page = (
            (await client.get(_API + "events", params=args)).raise_for_status().json()
        )
        ids, cursor = [item["event_id"] for item in page["items"]], page["next_cursor"]
    schema = _TOOLS["trace_event"].outputSchema["properties"]["items"]["items"]
    delivery = schema["properties"]["deliveries"]["items"]
    items = []
    for event_id in ids:
        record = (
            (await client.get(f"{_API}events/{event_id}/trace"))
            .raise_for_status()
            .json()
        )
        event = record["event"]
        items.append(
            {
                **_project(record, schema),
                "source_event_id": event["id"],
                "source": event["source"],
                "event_type": event["type"],
                "deliveries": [_project(d, delivery) for d in record["deliveries"]],
            }
        )
    return {"items": items, "next_cursor": cursor}


async def _write(client, name, args):
    data = args.copy()
    headers = {"Idempotency-Key": data.pop("idempotency_key")}
    if "expected_revision" in data:
        headers["If-Match"] = f'"{data.pop("expected_revision")}"'
    params = {"dry_run": data.pop("dry_run")}
    if name == "register_agent":
        method, path, body = "POST", "agents", data["agent"]
    elif name == "reconcile_agents":
        method, path, body = "POST", "agents/reconcile", data
    elif name == "update_agent":
        path = "agents/" + data["agent_id"]
        if data["action"] == "edit":
            method, body = "PATCH", data["changes"]
        else:
            method, path, body = (
                "POST",
                path + "/" + data["action"],
                {"reason": data["reason"]},
            )
    elif name == "remove_subscription":
        method, path, body = "DELETE", "subscriptions/" + data["subscription_id"], None
    elif name == "set_subscription":
        method, path, body = "POST", "subscriptions", data["subscription"]
        if "subscription_id" in data:
            method, path = "PATCH", "subscriptions/" + data["subscription_id"]
    elif name == "transfer_subscriptions":
        method, path, body = "POST", "subscriptions/transfer", data
    elif name == "recover_delivery":
        path = f"deliveries/{data.pop('delivery_id')}/{data.pop('action')}"
        method, body = "POST", data
    else:
        raise ValueError("unsupported write")
    response = await client.request(
        method, _API + path, json=body, headers=headers, params=params
    )
    return response.raise_for_status().json()


async def _page(client, path, args, schema):
    page = (await client.get(_API + path, params=args)).raise_for_status().json()
    item = schema["properties"]["items"]["items"]
    return {
        "items": [_project(row, item) for row in page["items"]],
        "next_cursor": page["next_cursor"],
    }


async def _invoke(client, name, args):
    if name == "trace_event":
        return await _trace(client, args)
    if name == "router_overview":
        health = (await client.get(_API + "health")).raise_for_status().json()
        schema = _TOOLS[name].outputSchema
        return {
            **_project(health, schema),
            "destinations": await _page(
                client, "destinations", args, schema["properties"]["destinations"]
            ),
        }
    if name in _PAGES:
        if name == "list_failed_deliveries":
            # JSON Schema defaults are descriptive. Never list every delivery.
            args = {"state": "failed", **args}
        return await _page(client, _PAGES[name], args, _TOOLS[name].outputSchema)
    if name == "simulate_event":
        return (
            (await client.post(_API + "subscriptions/simulate", json=args))
            .raise_for_status()
            .json()
        )
    return await _write(client, name, args)


def _result(text, data=None):
    return types.ServerResult(
        types.CallToolResult(
            content=[types.TextContent(type="text", text=text)],
            structuredContent=data,
            isError=data is None,
        )
    )


def make_server(client: httpx.AsyncClient) -> Server:
    """Use a single caller-bound client. REST authorizes every operation independently."""
    server = Server("wakoba", version="0.3.0")

    @server.list_tools()
    async def discover():
        try:
            caps = (await client.get(_API + "capabilities")).raise_for_status().json()
            return [_TOOLS[n] for n in _SUPPORTED if n in caps["permissions"]]
        except (httpx.HTTPError, KeyError, ValueError, TypeError):
            raise McpError(
                types.ErrorData(
                    code=types.INTERNAL_ERROR, message="Cannot discover permissions"
                )
            ) from None

    async def call(request):
        # Validate without echoing invalid arguments or REST responses into model context.
        name, args = request.params.name, request.params.arguments or {}
        if name not in _SUPPORTED:
            raise McpError(
                types.ErrorData(
                    code=types.INVALID_PARAMS, message="Unknown Wakoba tool"
                )
            )
        tool = _TOOLS[name]
        if not Draft202012Validator(tool.inputSchema).is_valid(args):
            return _result("invalid_arguments: Check the tool schema and try again.")
        try:
            result = await _invoke(client, name, args)
            if not Draft202012Validator(tool.outputSchema).is_valid(result):
                return _result("invalid_response: Check the Wakoba server version.")
            return _result(json.dumps(result), result)
        except httpx.HTTPStatusError as exc:
            status = exc.response.status_code
            hint = {
                401: "Check the management credential.",
                403: "Check your permissions.",
                409: "Check the operation and idempotency key.",
                412: "Refresh the record and preview again.",
            }.get(status, "Check the request and server status.")
            return _result(f"http_{status}: {hint}")
        except (httpx.HTTPError, KeyError, ValueError, TypeError):
            return _result(
                "unconfirmed: Check service health. Retry identical writes with the same key."
            )

    server.request_handlers[types.CallToolRequest] = call
    return server


async def _run():
    url = httpx.URL(os.getenv("WAKOBA_URL", "http://127.0.0.1:8000"))
    if url.scheme != "https" and not (
        url.scheme == "http" and url.host in {"127.0.0.1", "::1"}
    ):
        raise SystemExit("Use HTTPS or local loopback for WAKOBA_URL.")
    async with (
        httpx.AsyncClient(
            base_url=url,
            headers={"Authorization": "Bearer " + os.environ["WAKOBA_TOKEN"]},
            trust_env=False,
            follow_redirects=False,
        ) as client,
        stdio_server() as (reader, writer),
    ):
        server = make_server(client)
        await server.run(reader, writer, server.create_initialization_options())


def main():
    asyncio.run(_run())


if __name__ == "__main__":
    main()
