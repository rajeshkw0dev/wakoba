"""Direct adapter for the private, loopback Rerun v0.40.1 engine HTTP API."""

import json
import re
from datetime import datetime
from urllib.parse import urlsplit

import httpx

from .common import Error, validate

_INVALID = (
    httpx.HTTPError,
    Error,
    ValueError,
    TypeError,
    KeyError,
    RecursionError,
    OverflowError,
)
_STATES = {
    "running": "started",
    "done": "completed",
    "error": "failed",
    "cancelled": "failed",
}


def check(config):
    target = urlsplit(config["receiver"])
    options = config["rerun"]
    if (
        target.scheme != "http"
        or target.hostname not in {"127.0.0.1", "::1"}
        or target.username is not None
        or target.port == 0
        or target.query
        or target.fragment
        or target.path not in {"", "/"}
        or "outpost" in config
    ):
        raise ValueError("Use a dedicated loopback Rerun engine origin")
    if (
        not isinstance(options, dict)
        or not isinstance(options.get("slug"), str)
        or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,63}", options["slug"])
        or not isinstance(options.get("tokens"), dict)
        or not options["tokens"]
    ):
        raise ValueError("Invalid Rerun trigger configuration")
    for aid in options["tokens"]:
        try:
            validate("Id", aid)
        except Error:
            raise ValueError("Invalid Rerun coworker ID") from None
    for token in (config.get("receiver_token"), *options["tokens"].values()):
        if not isinstance(token, str) or not re.fullmatch(r"[!-~]+", token):
            raise ValueError("Invalid Rerun token")


def _request(config, method, path, **kwargs):
    if request := config["rerun"].get("request"):
        return request(method, path, **kwargs)
    response = httpx.request(
        method,
        config["receiver"].rstrip("/") + "/agents" + path,
        headers={"Authorization": "Bearer " + config["receiver_token"]},
        timeout=5,
        follow_redirects=False,
        trust_env=False,
        **kwargs,
    )
    if response.status_code != (202 if method == "POST" else 200):
        raise ValueError
    data = response.json()
    if not isinstance(data, dict):
        raise ValueError
    return data


def _enabled(config, aid, update=None):
    validate("Id", aid)
    if update is None:
        row = _request(config, "GET", f"/{aid}")
    else:
        row = _request(config, "PATCH", f"/{aid}", json={"enabled": update})
    enabled = row["config"]["enabled"]
    if row["id"] != aid or not isinstance(enabled, bool):
        raise ValueError
    return enabled


def agents(config):
    """The engine index reports busy/idle only. Read enabled from each configured coworker."""
    try:
        rows = _request(config, "GET", "")["agents"]
        if not isinstance(rows, list):
            raise ValueError
        result = {}
        for row in rows:
            aid = row["id"]
            if aid not in config["rerun"]["tokens"]:
                continue
            name = row["name"]
            if aid in result or not isinstance(name, str) or not 1 <= len(name) <= 240:
                raise ValueError
            enabled = _enabled(config, aid)
            status = {"idle": "available", "busy": "busy"}.get(row["status"], "unknown")
            result[aid] = {
                "name": name,
                "enabled": enabled,
                "availability": status if enabled else "offline",
            }
        return result
    except _INVALID:
        raise Error(503, "rerun_unavailable") from None


def set_enabled(config, external_id, enabled):
    if external_id not in config["rerun"]["tokens"] or not isinstance(enabled, bool):
        return False
    try:
        return _enabled(config, external_id, enabled) is enabled
    except _INVALID:
        return False


def send(config, body):
    """A queued trigger reserves an ID. Only a subsequent run read proves a start."""
    options = config["rerun"]
    aid = body["external_id"]
    if aid not in options["tokens"]:
        return {"state": "rejected"}
    path = f"/{aid}/triggers/{options['slug']}"
    try:
        validate("Id", body["delivery_id"])
        trigger = _request(config, "GET", path)
        header = trigger["deliveryHeader"]
        if (
            trigger["slug"] != options["slug"]
            or trigger["enabled"] is not True
            or not isinstance(trigger["methods"], list)
            or "POST" not in trigger["methods"]
            or not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", header)
        ):
            return {"state": "rejected"}
        if not _enabled(config, aid):
            return {"state": "rejected", "reason": "agent_unavailable"}
        payload = json.dumps(body, separators=(",", ":"))
    except _INVALID:
        # Only reads have happened. Bounded retries remain safe until fire.
        return {"state": "rejected"}
    try:
        result = _request(
            config,
            "POST",
            path + "/fire",
            json={
                "token": options["tokens"][aid],
                "method": "POST",
                "contentType": "application/json",
                "body": payload,
                "bodyBytes": len(payload.encode()),
                "headers": {header.lower(): body["delivery_id"]},
            },
        )
        if (
            result["triggerSlug"] != options["slug"]
            or result.get("held")
            or result.get("duplicate")
        ):
            return {"state": "unknown"}
        validate("Id", result["sessionId"])
        run_id = result["runId"]
        validate("Id", run_id)
        return {"state": "accepted", "receipt_id": run_id, "runtime_run_id": run_id}
    except _INVALID:
        return {"state": "unknown"}


def lookup(config, external_id, run_id, *, distinguish_cancelled=False):
    """Never infer execution from a trigger receipt, or absence from a missing run."""
    try:
        if external_id not in config["rerun"]["tokens"]:
            return {"state": "unknown"}
        validate("Id", external_id)
        validate("Id", run_id)
        row = _request(config, "GET", f"/{external_id}/runs/{run_id}")
        if (
            row["id"] != run_id
            or row["agentId"] != external_id
            or row["triggerSlug"] != config["rerun"]["slug"]
        ):
            return {"state": "unknown"}
        evidence = {
            "state": _STATES[row["status"]],
            "runtime_run_id": run_id,
            "started_at": row["startedAt"],
            "finished_at": row.get("finishedAt"),
        }
        validate("Execution", {"id": run_id, "delivery_id": run_id, **evidence})
        if evidence["finished_at"] and datetime.fromisoformat(
            evidence["finished_at"]
        ) < datetime.fromisoformat(evidence["started_at"]):
            return {"state": "unknown"}
        if distinguish_cancelled and row["status"] == "cancelled":
            evidence["state"] = "cancelled"
        return {"receipt_id": run_id, **evidence}
    except _INVALID:
        return {"state": "unknown"}
