"""Run the GitHub release subscription beside Studio's existing Rerun engine."""

import json
import os
import secrets
import subprocess
import sys
from pathlib import Path

import uvicorn
from starlette.responses import Response

from wakoba import app, registry, routing, store

REPO = "rajeshkw0dev/tradingbot-backend"
SOURCE = "release_issues"
GROUP = "engineering"
SLUG = "wakoba-release-closure"
GH = "/opt/homebrew/bin/gh"
DOCKER = "/usr/local/bin/docker"
ENGINE = (
    DOCKER,
    "--context",
    "colima-rerun-live",
    "exec",
    "-i",
    "rerun-rehearsal-app-1",
    "node",
    "-e",
)


def call(argv, *, data=None, timeout):
    try:
        result = subprocess.run(
            argv,
            input=data,
            capture_output=True,
            text=True,
            check=True,
            timeout=timeout,
        )
        return json.loads(result.stdout)
    except (OSError, subprocess.SubprocessError, ValueError):
        raise ValueError("Local service request failed") from None


def read_issue(repo, number):
    if repo != REPO or type(number) is not int or number < 1:
        raise ValueError("Issue outside the configured repository")
    return call(
        (GH, "api", "--method", "GET", f"repos/{REPO}/issues/{number}"),
        timeout=7,
    )


def make_engine(agent):
    command = (*ENGINE, Path(__file__).with_name("engine.cjs").read_text())

    def request(method=None, path=None, *, operation=None, json=None):
        data = dict(
            agent=agent, method=method, path=path, operation=operation, payload=json
        )
        result = call(
            command, data=encode(data), timeout=38 if method == "POST" else 10
        )
        expected = 202 if method == "POST" else 200
        if operation == "install":
            expected = result["status"] if result["status"] in (200, 201) else 201
        if result["status"] != expected:
            raise ValueError("Rerun did not accept the request")
        return result["value"]

    return request


def encode(data):
    return json.dumps(data, separators=(",", ":"))


def initialize(database, config, actor, agent):
    store.initialize(database)
    with store.transaction(database, True) as db:
        version, state = store.snapshot(db)
        if version:
            if {item["external_id"] for item in state["agents"].values()} != {agent}:
                raise ValueError(
                    "The configured coworker differs from the existing ledger"
                )
            return
        agent_id = registry.handle(
            state,
            config,
            actor,
            "POST",
            "/agents",
            {},
            {
                "name": "Daniel",
                "external_id": agent,
                "destination_id": config["destination_id"],
                "groups": [GROUP],
            },
            None,
        )["resource_id"]
        registry.handle(
            state,
            config,
            actor,
            "POST",
            "/subscriptions",
            {},
            {
                "name": "Release closed",
                "source_id": SOURCE,
                "enabled": True,
                "events": [routing.RELEASE_CLOSED],
                "repositories": [REPO],
                "recipient": {"resolve": "agent", "agent_id": agent_id},
                "delivery": {
                    "fallback": "none",
                    "acknowledgement": "execution_started",
                },
            },
            None,
        )
        # The dedicated runtime accepts queued work. Rerun's direct transport
        # checks whether the coworker is enabled before every fire.
        state["agents"][agent_id]["availability"] = "available"
        db.execute("UPDATE registry SET version=1,data=?", (encode(state),))


def service(settings, directory, engine):
    agent = settings["daniel_engine_id"]
    actor = dict(
        id="local-operator", role="chief", sources=[SOURCE], token=secrets.token_hex()
    )
    config = dict(
        destination_id="studio-rerun",
        receiver="http://127.0.0.1",
        receiver_token=secrets.token_hex(),
        rerun={"slug": SLUG, "tokens": {agent: secrets.token_hex()}, "request": engine},
        actors=[actor],
        memberships={agent: [GROUP]},
        identities={},
        sources={
            SOURCE: {
                "group": GROUP,
                "provider": "github",
                "repositories": [REPO],
                "senders": [str(sender) for sender in settings["closer_ids"]],
                "secret": (directory / "issues-secret").read_text().strip(),
                "issue_reader": read_issue,
            }
        },
    )
    database = directory / "release.sqlite3"
    initialize(database, config, actor, agent)
    api = app.create_app(config, database)

    async def ingress(scope, receive, send):
        if scope["type"] == "http" and (
            scope.get("raw_path") != b"/hooks/github/release_issues"
            or scope.get("query_string")
            or scope["client"][0] != settings["pi_ip"]
        ):
            return await Response(status_code=404)(scope, receive, send)
        await api(scope, receive, send)

    return ingress


def main():
    os.umask(0o077)
    directory = Path(sys.argv[1])
    settings = json.loads((directory / "settings.json").read_text())
    engine = make_engine(settings["daniel_engine_id"])
    if len(sys.argv) == 3 and sys.argv[2] == "install-trigger":
        print(encode(engine(operation="install")))
        return
    uvicorn.run(
        service(settings, directory, engine),
        host=settings["bind_ip"],
        port=18789,
        ws="none",
        proxy_headers=False,
        access_log=False,
        limit_concurrency=24,
    )


if __name__ == "__main__":
    main()
