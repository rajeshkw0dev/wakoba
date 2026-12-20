"""Verify a disposable installation over real loopback HTTP and MCP stdio."""

import asyncio
import json
import os
import secrets
import socket
from http.server import HTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

import httpx
import uvicorn
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from examples.local.demo import demo
from wakoba.app import factory


async def check_mcp(url):
    sample = json.loads(Path(__file__).with_name("mcp.json").read_text())
    server = sample["mcpServers"]["wakoba"]
    server["env"].update(WAKOBA_URL=url, WAKOBA_TOKEN=os.environ["WAKOBA_TOKEN"])
    async with (
        stdio_client(StdioServerParameters(**server)) as streams,
        ClientSession(*streams) as session,
    ):
        await session.initialize()
        tools = {tool.name for tool in (await session.list_tools()).tools}
        if "router_overview" not in tools or "reconcile_agents" in tools:
            raise RuntimeError("Unexpected MCP discovery for standalone HTTP")
        overview = await session.call_tool("router_overview", {})
        if overview.isError or [
            row["id"] for row in overview.structuredContent["destinations"]["items"]
        ] != ["dst_runtime"]:
            raise RuntimeError("Could not read the standalone router overview")


def verify(url, receipts):
    trace = demo(url)
    (delivery,) = trace["deliveries"]
    (start,) = receipts.values()
    with httpx.Client(
        base_url=url + "/api/v1/",
        headers={"Authorization": "Bearer " + os.environ["WAKOBA_TOKEN"]},
        trust_env=False,
    ) as client:
        caps = client.get("capabilities").raise_for_status().json()
        execution = (
            client.get("executions/" + delivery["execution_id"])
            .raise_for_status()
            .json()
        )
    if (
        caps["transports"] != ["http"]
        or delivery["attempts"] != 1
        or delivery["id"] != start["delivery_id"]
        or delivery["receipt_id"] != start["receipt_id"]
        or execution["runtime_run_id"] != start["runtime_run_id"]
    ):
        raise RuntimeError("HTTP discovery or execution evidence mismatch")
    asyncio.run(asyncio.wait_for(check_mcp(url), timeout=20))


def main():
    config = json.loads(Path("examples/local/config.json").read_text())
    for key in ("WAKOBA_TOKEN", "WAKOBA_INPUT_TOKEN", "WAKOBA_RECEIVER_TOKEN"):
        os.environ[key] = secrets.token_hex()
    # The synthetic receiver binds its credential at import time.
    from examples.local.receiver import Handler, receipts

    with (
        TemporaryDirectory() as directory,
        HTTPServer(("127.0.0.1", 0), Handler) as receiver,
        socket.socket() as listener,
    ):
        listener.bind(("127.0.0.1", 0))
        config["receiver"] = f"http://127.0.0.1:{receiver.server_port}/wake"
        path = Path(directory) / "config.json"
        path.write_text(json.dumps(config))
        os.environ.update(WAKOBA_CONFIG=str(path), WAKOBA_DB=directory + "/wakoba.db")
        router = uvicorn.Server(uvicorn.Config(factory(), log_level="warning"))
        worker = Thread(target=receiver.serve_forever)
        service = Thread(target=router.run, kwargs={"sockets": [listener]})
        worker.start()
        service.start()
        try:
            verify(f"http://127.0.0.1:{listener.getsockname()[1]}", receipts)
        finally:
            router.should_exit = True
            service.join()
            receiver.shutdown()
            worker.join()
    print("PASS: direct HTTP, one synthetic start, matching execution, MCP overview")


if __name__ == "__main__":
    main()
