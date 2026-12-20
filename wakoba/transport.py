"""One transmission per send. Lookup is always read-only at the destination."""

from datetime import datetime
from urllib.parse import urlsplit

import httpx

from .common import Error, validate

_OPTIONS = {"timeout": 5, "follow_redirects": False, "trust_env": False}


def check_transport(config):
    """Outpost is an explicitly configured, self-hosted loopback publisher."""
    if "outpost" not in config:
        return
    outpost = config["outpost"]
    if not isinstance(outpost, dict) or not all(
        isinstance(outpost.get(k), str) and outpost[k].strip()
        for k in ("url", "tenant_id", "destination_id", "token")
    ):
        raise ValueError("Missing Outpost publish configuration")
    url = urlsplit(outpost["url"])
    if (
        url.scheme != "http"
        or url.hostname not in {"127.0.0.1", "::1"}
        or url.username is not None
        or url.query
        or url.fragment
        or url.path != "/api/v1/publish"
        or url.port == 0
        or outpost["url"] == config["receiver"]
    ):
        raise ValueError("Use a dedicated loopback Outpost publish URL")


def _evidence(response, delivery_id, *, lookup):
    """Transport acceptance is weaker than a destination receipt or a start."""
    unknown = {"state": "unknown"}
    baseline = {"state": "accepted"} if response.is_success and not lookup else unknown
    if not response.content:
        return baseline
    try:
        ack = response.json()
        if not isinstance(ack, dict) or ack.get("delivery_id") != delivery_id:
            return baseline
        # Never infer a safe resend from HTTP codes, missing rows or timeouts.
        if ack.get("state") == "rejected" and ack.get("accepted") is False:
            if set(ack) <= {"delivery_id", "state", "accepted", "reason"} and (
                response.is_success
                or (not lookup and response.status_code in {409, 422, 429, 503})
            ):
                if ack.get("reason") == "agent_unavailable":
                    return {"state": "rejected", "reason": "agent_unavailable"}
                return {"state": "rejected"}
            return unknown
        if not response.is_success or ack.get("accepted") is False:
            return unknown
        validate("Id", ack["receipt_id"])
        baseline = {"state": "accepted", "receipt_id": ack["receipt_id"]}
        if ack.get("runtime_run_id") is None:
            return baseline
        validate("Id", ack["runtime_run_id"])
        baseline["runtime_run_id"] = ack["runtime_run_id"]
        if not ack.get("started_at"):
            return baseline
        # v0.1 receivers can omit state on a start. Completion must be explicit.
        state = ack.get("state", "started")
        if state not in {"started", "completed", "failed"}:
            return baseline
        execution = {
            "delivery_id": delivery_id,
            "id": delivery_id,
            "state": state,
            "runtime_run_id": ack["runtime_run_id"],
            "started_at": ack["started_at"],
            "finished_at": ack.get("finished_at"),
        }
        validate("Execution", execution)
        if state != "started" and datetime.fromisoformat(
            execution["finished_at"]
        ) < datetime.fromisoformat(execution["started_at"]):
            return baseline
        return {
            **baseline,
            "state": state,
            "started_at": execution["started_at"],
            "finished_at": execution["finished_at"],
        }
    except (Error, TypeError, KeyError, ValueError, RecursionError, OverflowError):
        return baseline


def send(config, body):
    """Outpost owns all downstream retries. Never consume its response as a runtime receipt."""
    if "rerun" in config:
        from . import rerun

        return rerun.send(config, body)
    delivery_id = body["delivery_id"]
    if "outpost" in config:
        outpost = config["outpost"]
        url, token = outpost["url"], outpost["token"]
        payload = {
            "id": delivery_id,
            "tenant_id": outpost["tenant_id"],
            "destination_id": outpost["destination_id"],
            "eligible_for_retry": True,
            "data": body,
        }
    else:
        url, token = config["receiver"], config["receiver_token"]
        payload = body
    try:
        response = httpx.post(
            url,
            json=payload,
            headers={
                "Authorization": "Bearer " + token,
                "Idempotency-Key": delivery_id,
            },
            **_OPTIONS,
        )
        if "outpost" in config:
            return {"state": "accepted" if response.is_success else "unknown"}
        return _evidence(response, delivery_id, lookup=False)
    except httpx.HTTPError:
        return {"state": "unknown"}


def lookup(config, delivery_id):
    """Ask the final runtime for a single delivery, even when Outpost published it."""
    validate("Id", delivery_id)
    try:
        response = httpx.get(
            config["receiver"].rstrip("/") + "/" + delivery_id,
            headers={"Authorization": "Bearer " + config["receiver_token"]},
            **_OPTIONS,
        )
        evidence = _evidence(response, delivery_id, lookup=True)
        # A receiver rejection cannot establish the broker has no delayed copy.
        if "outpost" in config and evidence["state"] == "rejected":
            return {"state": "unknown"}
        return evidence
    except httpx.HTTPError:
        return {"state": "unknown"}
