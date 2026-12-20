"""Disposable operator walkthrough using the CLI, authenticated ingress and TCP receiver."""

import hashlib
import json
import subprocess
import sys

from fastapi.testclient import TestClient
from test_service import receiver as receiver

from wakoba.app import factory
from wakoba.common import now


def test_disposable_pilot(tmp_path, receiver, monkeypatch):
    def write(name, data):
        path = tmp_path / name
        path.write_text(json.dumps(data))
        return str(path)

    cfg = dict(
        migration=True,
        actors=[],
        destination_id="demo",
        receiver=f"http://127.0.0.1:{receiver.server_port}/wake",
        receiver_token_env="DEMO_ENGINE",
        identities={},
        memberships={"ash": ["eng"]},
        sources={
            "s": dict(
                provider="generic",
                origin="urn:demo",
                group="eng",
                secret_env="DEMO_SOURCE",
            )
        },
    )
    manifest = dict(
        destination_id="demo",
        receiver_token_env="DEMO_ENGINE",
        sources={"s": {"secret_env": "DEMO_SOURCE"}},
        agents=[dict(name="Ash", external_id="ash", groups=["eng"])],
        subscriptions=[
            dict(
                name="Pilot",
                source_id="s",
                enabled=True,
                events=["generic.event"],
                recipient=dict(resolve="agent", agent_id="ash"),
                delivery=dict(fallback="none", acknowledgement="execution_started"),
            )
        ],
    )
    db = str(tmp_path / "pilot.db")
    config = write("config.json", cfg)

    def cli(*args):
        return json.loads(
            subprocess.check_output(
                [sys.executable, "-m", "wakoba.migrate", "--db", db, *args], text=True
            )
        )

    assert cli("import", config, write("manifest.json", manifest))["agents"] == 1
    monkeypatch.setenv("WAKOBA_DB", db)
    monkeypatch.setenv("WAKOBA_CONFIG", config)
    monkeypatch.setenv("DEMO_ENGINE", "local-receiver")
    monkeypatch.setenv("DEMO_SOURCE", "demo-hook")
    event = dict(
        id="sample",
        type="generic.event",
        source="urn:demo",
        specversion="1.0",
        time=now(),
        subject="test",
        datacontenttype="application/json",
        data={},
    )
    key = hashlib.sha256(b"sample").hexdigest()
    expected = dict(
        action=key,
        decision="route",
        reason="matched",
        recipients=["ash"],
        acknowledgements={"ash": "execution_started"},
    )
    handoff = dict(
        source="s",
        family="generic",
        checkpoint="point1",
        previous_stopped=True,
        actions={key: "unclaimed"},
    )
    inputs = [
        "s",
        "generic",
        write("baseline.json", [expected]),
        write("handoff.json", handoff),
    ]
    with TestClient(factory()) as client:

        def post(item):
            return (
                client.post(
                    "/hooks/generic/s",
                    json=item,
                    headers={"Authorization": "Bearer demo-hook"},
                )
                .raise_for_status()
                .json()["receipt_id"]
            )

        assert post(event) == post(event)
        shadow_sends = len(receiver.sends)
        assert shadow_sends == 0 and not receiver.starts
        report = cli("plan", *inputs)
        assert report["matched"] == 1 and not report["blockers"]
        approval = ["--approve", report["approval_digest"]]
        assert cli("activate", *inputs, *approval) == report
        assert post(event) == post(event)
        assert receiver.starts == ["ash"]
        result = cli("rollback", "s", "generic", *approval)
        assert result["restore"] == [] and result["retain"] == [key]
        post(dict(event, id="later"))
        assert len(receiver.sends) == len(receiver.starts) == 1
        print(
            json.dumps(
                dict(
                    matched=report["matched"],
                    differences=report["differences"],
                    shadow_sends=shadow_sends,
                    live_starts=len(receiver.starts),
                    retained=len(result["retain"]),
                    restored=len(result["restore"]),
                )
            )
        )
