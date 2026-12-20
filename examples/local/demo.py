"""Exercise the REST service and disposable receiver from the local quickstart."""

import json
import os
import time
from datetime import UTC, datetime
from uuid import uuid4

import httpx

with httpx.Client(base_url="http://127.0.0.1:8000", trust_env=False) as client:
    auth = {"Authorization": "Bearer " + os.environ["WAKOBA_TOKEN"]}

    for _ in range(100):
        try:
            client.get("/api/v1/capabilities", headers=auth).raise_for_status()
            break
        except httpx.ConnectError:
            time.sleep(0.1)
    else:
        raise SystemExit("Router did not start")

    def write(resource, key, body):
        return (
            client.post(
                "/api/v1/" + resource,
                headers={**auth, "Idempotency-Key": key},
                json=body,
            )
            .raise_for_status()
            .json()
        )

    aid = write(
        "agents",
        "demo-agent",
        dict(
            name="Ash",
            external_id="runtime_ash",
            destination_id="dst_runtime",
            groups=["engineering"],
        ),
    )["resource_id"]
    write(
        "subscriptions",
        "demo-rule",
        dict(
            name="Demo",
            enabled=True,
            source_id="local",
            events=["generic.event"],
            recipient=dict(resolve="agent", agent_id=aid),
            delivery=dict(fallback="none", acknowledgement="execution_started"),
        ),
    )
    event = dict(
        id=uuid4().hex,
        specversion="1.0",
        type="generic.event",
        source="urn:demo",
        subject="example",
        time=datetime.now(UTC).isoformat(),
        datacontenttype="application/json",
        data={},
    )
    preview = client.post(
        "/api/v1/subscriptions/simulate",
        json=dict(source_id="local", event=event),
        headers=auth,
    )
    print("Preview", preview.raise_for_status().json())
    for duplicate in (False, True):
        receipt = (
            client.post(
                "/hooks/generic/local",
                json=event,
                headers={"Authorization": "Bearer " + os.environ["WAKOBA_INPUT_TOKEN"]},
            )
            .raise_for_status()
            .json()
        )
        assert receipt["duplicate"] is duplicate
    for _ in range(50):
        response = client.get(
            "/api/v1/events/" + receipt["receipt_id"] + "/trace", headers=auth
        )
        if response.is_success and any(
            d["state"] == "started" for d in response.json()["deliveries"]
        ):
            print(json.dumps(response.json(), indent=2))
            break
        time.sleep(0.1)
    else:
        raise SystemExit("No confirmed start within five seconds")
