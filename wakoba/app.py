"""Local single-workspace ASGI service. Only the hooks are intended for ingress."""

import asyncio
import hmac
import json
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from fastapi import BackgroundTasks, FastAPI, Request
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from . import conductor
from .common import Error, uid, validate
from .dispatch import admit, admit_alerts, dispatch, sweep
from .management import manage
from .routing import ingest
from .store import initialize, snapshot, transaction
from .transport import check_transport


def check_config(config):
    if "agent_relay" in config or config.get("transport") == "agent_relay":
        raise ValueError("Agent Relay is not supported")
    target = urlsplit(config["receiver"])
    if (
        target.scheme != "http"
        or target.hostname not in {"127.0.0.1", "::1"}
        or target.username
        or target.fragment
        or target.query
    ):
        raise ValueError("Only fixed loopback receiver URLs are supported")
    validate("Id", config["destination_id"])
    secrets = [config["receiver_token"]]
    check_transport(config)
    if "conductor" in config:
        conductor.check(config)
        secrets.append(config["conductor"]["token"])
    if "rerun" in config:
        from . import rerun

        rerun.check(config)
        secrets.extend(config["rerun"]["tokens"].values())
    if "outpost" in config:
        secrets.append(config["outpost"]["token"])
    principals = set()
    for actor in config["actors"]:
        validate("Id", actor["id"])
        if actor["id"] in principals or actor["role"] not in {
            "admin",
            "operator",
            "chief",
            "lead",
            "agent",
        }:
            raise ValueError("Invalid principal")
        if (
            not isinstance(actor["sources"], list)
            or set(actor["sources"]) - config["sources"].keys()
        ):
            raise ValueError("Invalid source scope")
        if actor["role"] == "lead" and not isinstance(actor.get("groups"), list):
            raise ValueError("Missing team scope")
        if actor["role"] == "agent":
            validate("Id", actor.get("agent_id"))
        if actor.get("runtime_control") and actor["role"] not in {"admin", "chief"}:
            raise ValueError("Runtime control requires admin or chief")
        principals.add(actor["id"])
        secrets.append(actor["token"])
    for sid, source in config["sources"].items():
        validate("Id", sid)
        validate("Id", source["group"])
        secrets.append(source["secret"])
        if source["provider"] == "github":
            validate("RepositoryScope", source["repositories"])
            if (
                not isinstance(source["senders"], list)
                or not source["senders"]
                or not all(
                    isinstance(i, str) and i.isdigit() for i in source["senders"]
                )
                or bool(source.get("token")) == callable(source.get("issue_reader"))
            ):
                raise ValueError("Missing GitHub trust configuration")
        elif source["provider"] == "grafana":
            quiet = source.get("quiet_seconds", 0)
            if type(quiet) is not int or not 0 <= quiet <= 86400:
                raise ValueError("Invalid Grafana quiet period")
            if (
                not isinstance(source.get("origin"), str)
                or not urlsplit(source["origin"]).scheme
            ):
                raise ValueError("Missing Grafana origin URI")
        elif source["provider"] != "generic" or not source.get("origin"):
            raise ValueError("Invalid source")
    if any(source.get("token") in secrets for source in config["sources"].values()):
        raise ValueError("GitHub credentials must be independent")
    if not all(isinstance(v, str) and v.strip() for v in secrets) or len(
        set(secrets)
    ) != len(secrets):
        raise ValueError("Provide separate nonempty credentials")


async def read_body(request):
    buf = bytearray()
    async for part in request.stream():
        if len(buf) + len(part) > 1024 * 1024:
            raise Error(413, "payload_too_large")
        buf.extend(part)
    return bytes(buf)


def create_app(config, database):
    check_config(config)
    if type(config.get("migration", False)) is not bool:
        raise ValueError("migration must be boolean")
    initialize(database)
    if "conductor" in config:
        conductor.initialize(database)
    if config.get("migration"):
        from .migration import enable

        enable(database)
    # Fail closed if an administrator withdraws an identity proof between starts.
    with transaction(database, True) as db:
        if db.execute("SELECT 1 FROM migration").fetchone() and any(
            a.get("runtime_control") for a in config["actors"]
        ):
            raise ValueError("Migration requires routing-only lifecycle controls")
        _, state = snapshot(db)
        changed = False
        for agent in state["agents"].values():
            proofs = config["identities"].get(agent["external_id"], [])
            revoked = [
                i
                for i in agent["identities"]
                if i["verified"]
                and not any(all(p.get(k) == v for k, v in i.items()) for p in proofs)
            ]
            if revoked:
                for identity in revoked:
                    identity["verified"] = False
                agent["revision"] += 1
                changed = True
        if changed:
            db.execute(
                "UPDATE registry SET version=version+1,data=?", (json.dumps(state),)
            )

    @asynccontextmanager
    async def lifespan(app):
        shutdown = asyncio.Event()

        async def worker():
            next_recovery = 0
            while not shutdown.is_set():
                try:
                    await run_in_threadpool(sweep, database, config)
                except Exception:
                    logging.getLogger(__name__).exception("Delivery sweep failed")
                if "conductor" in config:
                    try:
                        # A nested workflow can finish after the last report, with
                        # no further task to poll. Reconcile only outstanding roots.
                        now = asyncio.get_running_loop().time()
                        recover = now >= next_recovery
                        await run_in_threadpool(
                            conductor.tick, database, config, recover
                        )
                        if recover:
                            next_recovery = now + 30
                    except Exception:
                        next_recovery = 0
                        logging.getLogger(__name__).exception("Conductor sweep failed")
                try:
                    await asyncio.wait_for(shutdown.wait(), timeout=3)
                except TimeoutError:
                    pass

        task = asyncio.create_task(worker())
        try:
            yield
        finally:
            shutdown.set()
            await task

    app = FastAPI(openapi_url=None, docs_url=None, redoc_url=None, lifespan=lifespan)

    @app.exception_handler(Error)
    async def failure(request, exc):
        return JSONResponse(
            dict(
                code=exc.code,
                message=exc.code.replace("_", " "),
                retryable=exc.status == 503,
                request_id=uid("req"),
            ),
            status_code=exc.status,
        )

    @app.post("/hooks/{provider}/{source_id}")
    async def hook(
        provider: str, source_id: str, request: Request, tasks: BackgroundTasks
    ):
        source = config["sources"].get(source_id)
        if not source or source_id == config.get("conductor", {}).get("source_id"):
            raise Error(404, "not_found")
        event = ingest(provider, source, request.headers, await read_body(request))
        if provider == "grafana":
            rows = await run_in_threadpool(
                admit_alerts, database, source_id, event, config
            )
            receipts = []
            for eid, duplicate in rows:
                if not duplicate and not eid.startswith("shadow_"):
                    tasks.add_task(dispatch, database, config, eid)
                receipts.append(dict(receipt_id=eid, duplicate=duplicate))
            return JSONResponse(
                dict(receipts=receipts),
                status_code=200 if all(r["duplicate"] for r in receipts) else 202,
            )
        eid, duplicate = await run_in_threadpool(
            admit, database, source_id, event, config
        )
        if not duplicate and not eid.startswith("shadow_"):
            tasks.add_task(dispatch, database, config, eid)
        return JSONResponse(
            dict(receipt_id=eid, duplicate=duplicate),
            status_code=200 if duplicate else 202,
        )

    if "conductor" in config:

        @app.post("/api/v1/workflows/{action}")
        async def workflow(action: str, request: Request):
            c = config["conductor"]
            auth = request.headers.get("authorization", "").encode()
            if not hmac.compare_digest(auth, ("Bearer " + c["token"]).encode()):
                raise Error(401, "unauthorized")
            try:
                body = json.loads(await read_body(request))
                if not isinstance(body, dict):
                    raise ValueError
                json.dumps(body, ensure_ascii=False, allow_nan=False).encode()
            except (ValueError, RecursionError):
                raise Error(400, "invalid_json") from None
            try:
                return await run_in_threadpool(
                    conductor.invoke,
                    database,
                    config,
                    action,
                    request.headers.get("Idempotency-Key"),
                    body,
                )
            except (httpx.HTTPError, ValueError, KeyError, TypeError):
                raise Error(503, "conductor_unavailable") from None

    @app.api_route("/api/v1/{path:path}", methods=["GET", "POST", "DELETE", "PATCH"])
    async def management(path: str, request: Request):
        auth = request.headers.get("authorization", "").encode()
        actor = next(
            (
                {k: v for k, v in item.items() if k != "token"}
                for item in config["actors"]
                if hmac.compare_digest(auth, ("Bearer " + item["token"]).encode())
            ),
            None,
        )
        if not actor:
            raise Error(401, "unauthorized")
        raw = await read_body(request)
        try:
            body = json.loads(raw) if raw else {}
            json.dumps(body, ensure_ascii=False, allow_nan=False).encode()
            if not isinstance(body, dict):
                raise ValueError
        except (ValueError, RecursionError):
            raise Error(400, "invalid_json") from None
        try:
            return await run_in_threadpool(
                manage,
                database,
                config,
                actor,
                request.method,
                "/" + path,
                dict(request.query_params),
                body,
                request.headers,
            )
        except httpx.HTTPError:
            raise Error(503, "provider_unavailable") from None

    return app


def factory():
    cfg = json.loads(Path(os.environ["WAKOBA_CONFIG"]).read_text())
    for actor in cfg["actors"]:
        actor["token"] = os.environ[actor.pop("token_env")]
    for source in cfg["sources"].values():
        source["secret"] = os.environ[source.pop("secret_env")]
        if source["provider"] == "github":
            source["token"] = os.environ[source.pop("token_env")]
    if "outpost" in cfg:
        cfg["outpost"]["token"] = os.environ[cfg["outpost"].pop("token_env")]
    if "rerun" in cfg:
        options = cfg["rerun"]
        options["tokens"] = {
            aid: os.environ[name] for aid, name in options.pop("token_envs").items()
        }
    if "conductor" in cfg:
        cfg["conductor"]["token"] = os.environ[cfg["conductor"].pop("token_env")]
    cfg["receiver_token"] = os.environ[cfg.pop("receiver_token_env")]
    return create_app(cfg, os.environ.get("WAKOBA_DB", "wakoba.db"))
