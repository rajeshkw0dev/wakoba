"""Signed GitHub traffic through the shadow boundary, with independent wake counts."""

import hashlib
import hmac
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from test_service import API, REPO, RUN, mutate, post
from test_service import receiver as receiver
from test_service import setup as setup

from wakoba import migration
from wakoba.app import create_app
from wakoba.store import transaction

SOURCE = "src_github"


@pytest.fixture
def shadow(setup, receiver, tmp_path):
    client, ids, provider = setup
    database = tmp_path / "router.db"
    migration.enable(database)

    def rows(family):
        result = migration.rows(database, SOURCE, family)
        for private in ("private-github", "please review", "local-receiver"):
            assert private not in json.dumps(result)
        return result

    yield client, ids, provider, rows

    # Including diagnostics, all activity must stay out of the live delivery path.
    assert receiver.sends == receiver.starts == []
    with transaction(database) as db:
        for table in (
            "events",
            "evaluations",
            "deliveries",
            "jobs",
            "observations",
            "incidents",
        ):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0


@pytest.fixture
def mentions(shadow):
    add_mentions(shadow[0])
    return shadow


def add_mentions(client):
    mutate(
        client,
        "/subscriptions",
        dict(
            name="reviews",
            enabled=True,
            source_id=SOURCE,
            events=["github.mention.created", "github.mention.updated"],
            recipient={"resolve": "mentioned_agents"},
            delivery={"fallback": "none", "acknowledgement": "execution_started"},
        ),
    ).raise_for_status()


@pytest.mark.parametrize(
    "text, expected",
    [("@ash please review", ["ash"]), ("@ash @bo @ash please review", ["ash", "bo"])],
)
def test_shadow_concurrent_mentions_after_rename(mentions, text, expected):
    """A01–A03, A09. The comparison uses the verified runtime ID."""
    client, ids, provider, rows = mentions
    mutate(
        client, "/agents/" + ids["ash"], {"name": "Renamed"}, revision=1
    ).raise_for_status()
    provider["comment"] = text
    with ThreadPoolExecutor(max_workers=4) as pool:
        receipts = list(pool.map(lambda _: post(client, comment=text), range(5)))
    assert set(receipts) == {post(client, comment=text)}
    [row] = rows("mentions")
    assert row["recipients"] == expected
    assert row["acknowledgements"] == {key: "execution_started" for key in expected}


def test_shadow_comment_edit_and_late_redelivery(mentions):
    """A04. Address-only edits intentionally share a logical action."""
    client, _, provider, rows = mentions
    old = provider["comment"]
    post(client, comment=old)
    [first] = rows("mentions")
    assert first["recipients"] == ["ash"]
    provider["comment"] = "@bo please review"
    for _ in range(2):
        post(client, comment=provider["comment"], action="edited")
    post(client, comment=old)
    [latest] = rows("mentions")
    assert latest["action"] == first["action"]
    assert latest["recipients"] == ["bo"]


def test_shadow_deleted_comment(mentions, monkeypatch):
    """A05. Confirm the missing comment with an independent repository read."""
    client, _, provider, rows = mentions

    def deleted(url, **kwargs):
        assert url.endswith(("/issues/comments/77", "/issues/comments"))
        return httpx.Response(
            404 if url.endswith("/77") else 200,
            json=[],
            request=httpx.Request("GET", url),
        )

    monkeypatch.setattr(httpx, "get", deleted)
    post(client, comment=provider["comment"])
    [row] = rows("mentions")
    assert row["reason"] == "comment_deleted" and row["recipients"] == []


def test_shadow_ci_progress_and_coalesced_completion(shadow):
    """A10–A11. Count suppressions separately from the one completed action."""
    client, _, provider, rows = shadow
    for status in ("queued", "in_progress"):
        post(client, dict(RUN, status=status))
    assert provider["reads"] == 0
    assert sorted(row["reason"] for row in rows("ci")) == ["workflow_not_completed"] * 2
    assert post(client) == post(client)
    completed = [row for row in rows("ci") if row["decision"] == "route"]
    [row] = completed
    assert row["recipients"] == ["ash"]
    assert row["acknowledgements"] == {"ash": "execution_started"}


@pytest.mark.parametrize(
    "run,change,reason,recipients",
    [
        (dict(RUN, head_sha="H1"), {}, "obsolete_head", []),
        (dict(RUN, run_attempt=1), {}, "obsolete_run", []),
        (RUN, {"state": "closed"}, "pr_closed", []),
        (RUN, {"owners": [10002]}, "matched", ["bo"]),
        (RUN, {"owners": [10001, 10002]}, "owner_ambiguous", ["sam"]),
    ],
)
def test_shadow_freshness_and_ownership(shadow, run, change, reason, recipients):
    """A12–A15. Diagnostics are predictions only, never a real escalation."""
    client, _, provider, rows = shadow
    provider["change"] = change
    post(client, run)
    [row] = rows("ci")
    assert row["reason"] == reason
    assert row["recipients"] == recipients


def test_shadow_notification_workflow_excluded(shadow):
    """A16. A real source-side workflow ID exclusion suppresses both rules."""
    client, ids, _, rows = shadow
    for index in (0, 1):
        mutate(
            client,
            "/subscriptions/" + ids[index],
            {"conditions": {"exclude_workflows": ["31"]}},
            revision=1,
        ).raise_for_status()
    post(client)
    [row] = rows("ci")
    assert row["reason"] == "workflow_excluded" and not row["recipients"]


def test_shadow_verifies_source_before_recording(shadow):
    """A24. Neither a forged signature nor an unapproved repository is admitted."""
    client, _, _, rows = shadow
    payload = json.dumps(
        dict(repository=REPO, sender={"id": 123}, action="completed", workflow_run=RUN)
    ).encode()
    outside = payload.replace(b"example/widgets", b"example/other")
    for raw, expected in ((payload, 401), (outside, 403)):
        response = client.post(
            "/hooks/github/" + SOURCE,
            content=raw,
            headers={
                "X-GitHub-Event": "workflow_run",
                "X-GitHub-Delivery": "attempt",
                "X-Hub-Signature-256": "sha256="
                + hmac.digest(b"hook", outside, hashlib.sha256).hex(),
            },
        )
        assert response.status_code == expected
    assert not rows("ci")


def test_simulation_does_not_consume_shadow_action(shadow):
    """A26. Preview fallback must leave the real owner and both ledgers untouched."""
    client, ids, _, rows = shadow
    preview = json.loads(
        Path("examples/github-engineering-team/simulation.json").read_text()
    )
    preview["assume"]["agent_id"] = ids["ash"]
    preview["event"]["id"] = "ci:11:900:2:completed"
    url = API + "/subscriptions/simulate"
    result = client.post(url, json=preview).raise_for_status().json()
    assert result["agent_ids"] == [ids["sam"]]
    assert client.post(url, json=dict(preview, source_id="other")).status_code == 403
    assert not rows("ci")
    post(client)
    [row] = rows("ci")
    assert row["recipients"] == ["ash"]


def test_shadow_rejects_generic_provider_spoofing(tmp_path, receiver):
    """A24. Authentication alone cannot authorize a different event family."""
    db = tmp_path / "generic.db"
    config = {
        "migration": True,
        "actors": [],
        "receiver": f"http://127.0.0.1:{receiver.server_port}/wake",
        "receiver_token": "local-receiver",
        "destination_id": "dst",
        "identities": {},
        "sources": {
            "demo": {
                "provider": "generic",
                "group": "eng",
                "secret": "ingress",
                "origin": "urn:demo",
            }
        },
    }
    client = TestClient(create_app(config, db))
    event = json.loads(
        Path("examples/github-engineering-team/simulation.json").read_text()
    )["event"]
    for kind in ("github.ci.completed", "router.incident"):
        response = client.post(
            "/hooks/generic/demo",
            headers={"Authorization": "Bearer ingress"},
            json=dict(event, source="urn:demo", type=kind),
        )
        assert response.status_code == 403
    assert not migration.rows(db, "demo", "generic")
    assert not receiver.sends


def test_ci_cutover_keeps_mentions_in_shadow_and_respects_previous_owner(
    setup, receiver, tmp_path, switch_family
):
    """One source, two families. Only unclaimed work crosses the live boundary."""
    client, ids, provider = setup
    database = tmp_path / "router.db"
    migration.enable(database)
    add_mentions(client)
    preview = json.loads(
        Path("examples/github-engineering-team/simulation.json").read_text()
    )
    preview["assume"]["agent_id"] = ids["ash"]
    preview["event"]["id"] = "ci:11:900:2:completed"
    assert client.post(API + "/subscriptions/simulate", json=preview).json()[
        "agent_ids"
    ] == [ids["sam"]]
    post(client)
    post(client, comment=provider["comment"])
    assert not receiver.sends

    switch_family(database, SOURCE, "ci", "ci:11:900:2:completed", "unclaimed")
    assert post(client) == post(client)
    post(client, comment=provider["comment"])
    assert receiver.starts == ["ash"]
    request = hashlib.sha256(b"please review").hexdigest()
    switch_family(database, SOURCE, "mentions", f"comment:11:77:{request}", "completed")
    post(client, comment=provider["comment"])
    assert receiver.starts == ["ash"]
    provider["comment"] = "@ash @bo @ash review again"
    with ThreadPoolExecutor(max_workers=4) as pool:
        receipts = list(
            pool.map(
                lambda _: post(client, comment=provider["comment"], action="edited"),
                range(4),
            )
        )
    assert len(set(receipts)) == 1
    assert sorted(receiver.starts) == ["ash", "ash", "bo"]
    assert len(receiver.sends) == 3
