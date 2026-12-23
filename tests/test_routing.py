"""Exercise provider policy without network access or model credentials."""

import hmac
import json
from copy import deepcopy
from pathlib import Path

import httpx
import pytest

from wakoba import routing
from wakoba.common import Error, validate

EXAMPLE = Path(__file__).parents[1] / "examples/github-engineering-team"
REPO = {"id": 11, "full_name": "example/widgets"}
SOURCE = {
    "provider": "github",
    "group": "engineering",
    "senders": ["123"],
    "repositories": ["example/widgets"],
    "secret": "fixture",
    "token": "read-fixture",
}
CONFIG = {"sources": {"src_github": SOURCE}, "leads": {"engineering": "runtime_sam"}}
RUN = {
    "id": 900,
    "workflow_id": 31,
    "name": "CI",
    "run_attempt": 2,
    "status": "completed",
    "conclusion": "success",
    "head_sha": "H2",
    "pull_requests": [{"number": 42}],
}


def fixture_json(name):
    return json.loads((EXAMPLE / f"{name}.json").read_text())


def signed(kind="workflow_run", raw_override=None, **payload):
    raw = json.dumps(
        {
            "repository": REPO,
            "sender": {"id": 123},
            "action": "completed",
            "workflow_run": RUN,
            **payload,
        }
    ).encode()
    headers = {
        "x-github-event": kind,
        "x-github-delivery": "attempt",
        "x-hub-signature-256": "sha256=" + hmac.digest(b"fixture", raw, "sha256").hex(),
    }
    return routing.ingest("github", SOURCE, headers, raw_override or raw)


@pytest.fixture
def state():
    agents = {}
    for aid, name, user_id in (
        ("agt_maker", "ash", "10001"),
        ("agt_bo", "bo", "10002"),
        ("agt_lead", "sam", "123"),
    ):
        agent = fixture_json("agent")
        agent.update(id=aid, state="enabled", name=name, external_id="runtime_" + name)
        agent["identities"][0].update(
            external_id=user_id, username="example-" + name, aliases=[name]
        )
        agents[aid] = agent
    ci = dict(fixture_json("subscription"), id="sub_ci", revision=1)
    mention = dict(
        ci,
        id="sub_mention",
        events=sorted(routing.MENTIONS),
        recipient={"resolve": "mentioned_agents"},
        conditions={},
    )
    return {"agents": agents, "subscriptions": {"sub_ci": ci, "sub_mention": mention}}


@pytest.fixture
def github(monkeypatch):
    resources = {
        "pulls/42": {
            "number": 42,
            "state": "open",
            "head": {"sha": "H2"},
            "base": {"repo": REPO},
            "assignees": [{"id": 10001}],
        },
        "actions/workflows/31/runs": {"workflow_runs": [deepcopy(RUN)]},
        "issues/comments/7": {
            "id": 7,
            "user": {"id": 123},
            "body": "@ash please check",
        },
        "issues/comments": [],
    }

    def read(url, **options):
        assert not options["follow_redirects"] and not options["trust_env"]
        assert options["headers"]["Authorization"] == "Bearer read-fixture"
        if "workflows" in url:
            assert options["params"] == {"head_sha": "H2", "per_page": 100}
        value = resources[
            url.removeprefix("https://api.github.com/repos/example/widgets/")
        ]
        return httpx.Response(
            value if isinstance(value, int) else 200,
            json=value,
            request=httpx.Request("GET", url),
        )

    monkeypatch.setattr(httpx, "get", read)
    return resources


def decide(state, event):
    result = routing.decide(state, CONFIG, "src_github", event)
    validate("Simulation", result)
    return result


def mention(github, body, action="created"):
    github["issues/comments/7"]["body"] = body
    return signed("issue_comment", action=action, comment=github["issues/comments/7"])


def test_direct_requests_renames_and_edit_keys(state, github):
    old = mention(github, "@ash please check")
    assert "please check" not in json.dumps(old)
    assert decide(state, old)["agent_ids"] == ["agt_maker"]
    state["agents"]["agt_maker"]["name"] = "Renamed"
    assert decide(state, old)["agent_ids"] == ["agt_maker"]
    both = mention(github, "@Ash, @bo @ash @sam: please check", "edited")
    assert decide(state, both)["agent_ids"] == ["agt_bo", "agt_maker"]
    assert routing.action_key(old) == routing.action_key(both)
    new = mention(github, "@bo please check", "edited")
    assert decide(state, old)["reason"] == "comment_changed"
    assert decide(state, new)["agent_ids"] == ["agt_bo"]
    github["issues/comments/7"]["updated_at"] = "2026-02-01T00:00:00Z"
    assert mention(github, "@bo please check", "edited")["id"] == new["id"]
    github["issues/comments/7"] = 404
    assert decide(state, new)["reason"] == "comment_deleted"
    github["issues/comments"] = 404
    assert decide(state, new)["decision"] == "blocked"


@pytest.mark.parametrize(
    "text",
    [
        "> @ash run",
        "Example @ash run",
        "`@ash run`",
        "@ash thanks!",
        "@ash 👍",
        "@sam run",
        "@ash",
    ],
)
def test_no_actionable_mention(state, github, text):
    assert decide(state, mention(github, text))["agent_ids"] == []


@pytest.mark.parametrize("status", ["queued", "in_progress"])
def test_early_events_need_no_provider_reads(state, monkeypatch, status):
    monkeypatch.setattr(httpx, "get", lambda *a, **kw: pytest.fail("unexpected lookup"))
    event = signed(action=status, workflow_run=dict(RUN, status=status))
    assert decide(state, event)["reason"] == "workflow_not_completed"


def test_ci_freshness_and_conflicts(state, github):
    event = signed()
    state["subscriptions"]["sub_copy"] = dict(
        state["subscriptions"]["sub_ci"], id="sub_copy"
    )
    assert decide(state, event) == {
        "decision": "route",
        "reason": "matched",
        "agent_ids": ["agt_maker"],
        "subscription_ids": ["sub_ci", "sub_copy"],
    }
    pr = github["pulls/42"]
    pr["assignees"] = [{"id": 10002}]
    assert decide(state, event)["agent_ids"] == ["agt_bo"]
    pr["assignees"].append({"id": 10001})
    diagnostic = decide(state, event)
    assert diagnostic["agent_ids"] == ["agt_lead"]
    assert diagnostic["reason"] == "owner_ambiguous"
    pr["state"] = "closed"
    assert decide(state, event)["reason"] == "pr_closed"
    pr["state"] = "open"
    assert (
        decide(state, signed(workflow_run=dict(RUN, head_sha="H1")))["reason"]
        == "obsolete_head"
    )
    assert (
        decide(state, signed(workflow_run=dict(RUN, run_attempt=1)))["reason"]
        == "obsolete_run"
    )
    runs = github["actions/workflows/31/runs"]["workflow_runs"]
    runs.append(dict(RUN, id=901, status="in_progress"))
    assert decide(state, event)["reason"] == "obsolete_run"
    github["actions/workflows/31/runs"] = 503
    assert decide(state, event)["decision"] == "blocked"


def test_excluded_workflow(state, github):
    github["actions/workflows/31/runs"]["workflow_runs"][0]["name"] = "notify"
    event = signed(workflow_run=dict(RUN, name="notify"))
    assert decide(state, event)["reason"] == "workflow_excluded"


def test_documented_simulation(state, github):
    state["agents"]["agt_maker"]["state"] = "paused"
    event = fixture_json("simulation")["event"]
    original = deepcopy(event)
    assert decide(state, event) == fixture_json("decision")
    assert event == original


def test_source_authentication():
    with pytest.raises(Error, match="authentication_failed"):
        signed(raw_override=b"{}")
    with pytest.raises(Error, match="sender_forbidden"):
        signed(sender={"id": 456})
    with pytest.raises(Error, match="repository_forbidden"):
        signed(repository=dict(REPO, full_name="unknown/widgets"))
    with pytest.raises(Error, match="author_mismatch"):
        signed("issue_comment", action="created", comment={"user": {"id": 456}})
    source = {"provider": "generic", "origin": "urn:fixture", "secret": "another"}
    event = dict(
        fixture_json("simulation")["event"], source="urn:fixture", type="generic.event"
    )

    def ingest(body, token="another"):
        return routing.ingest(
            "generic",
            source,
            {"authorization": "Bearer " + token},
            json.dumps(body).encode(),
        )

    assert ingest(event) == event
    with pytest.raises(Error, match="authentication_failed"):
        ingest(event, "fixture")
    for invalid in (
        dict(event, type="github.ci.completed"),
        dict(event, type="router.delivery.failed"),
        dict(event, source="urn:other"),
    ):
        with pytest.raises(Error, match="source_mismatch"):
            ingest(invalid)


@pytest.mark.parametrize(
    "bad",
    [
        {"run_attempt": True},
        {"id": -1},
        {"pull_requests": [{}]},
        {"head_sha": []},
        {"name": {}},
        {"conclusion": None},
    ],
)
def test_reject_malformed_signed_fields(bad):
    with pytest.raises(Error, match="invalid_event"):
        signed(workflow_run={**RUN, **bad})


def test_repo_binding_and_owner_evidence(state, github):
    with pytest.raises(Error, match="repository_mismatch"):
        signed(workflow_run=dict(RUN, repository={"id": 42}))
    event = signed()
    pr = github["pulls/42"]
    pr["assignees"] = None
    assert decide(state, event)["decision"] == "blocked"
    pr.update(assignees=[], user={"id": 10002})
    assert decide(state, event)["agent_ids"] == ["agt_bo"]
    state["agents"]["agt_bo"]["identities"][0]["verified"] = False
    state["subscriptions"]["sub_ci"]["delivery"]["fallback"] = "none"
    assert decide(state, event)["decision"] == "blocked"
    pr["base"]["repo"] = dict(REPO, id=999)
    assert decide(state, event)["reason"] == "repository_changed"


@pytest.mark.parametrize(
    ("mode", "expected"),
    [
        ("pull_request_author", "agt_bo"),
        ("pull_request_assignee", "agt_maker"),
        ("pull_request_owner", "agt_maker"),
    ],
)
def test_ci_owner_strategy(state, github, mode, expected):
    rule = state["subscriptions"]["sub_ci"]
    rule["recipient"] = {"resolve": mode}
    pr = github["pulls/42"]
    pr["user"] = {"id": 10002}
    assert decide(state, signed())["agent_ids"] == [expected]
    pr["assignees"] = []
    assert decide(state, signed())["agent_ids"] == [
        "agt_lead" if mode == "pull_request_assignee" else "agt_bo"
    ]


@pytest.mark.parametrize(
    ("labels", "expected", "reason"),
    [
        (["priority:high", "team.BO/ci"], ["agt_bo"], "matched"),
        (["team.example-ash/ci"], ["agt_maker"], "matched"),
        (["teamXbo/ci"], ["agt_lead"], "owner_unmapped"),
        (["team.bo/ci-more"], ["agt_lead"], "owner_unmapped"),
        ([], ["agt_lead"], "owner_unmapped"),
        (["team.bo/ci", "team.unknown/ci"], ["agt_lead"], "owner_ambiguous"),
        (["team.ash/ci", "team.bo/ci"], ["agt_lead"], "owner_ambiguous"),
    ],
)
def test_ci_label_exact_verified_owner(state, github, labels, expected, reason):
    rule = state["subscriptions"]["sub_ci"]
    rule["recipient"] = {
        "resolve": "pull_request_label",
        "label_pattern": "team.{name}/ci",
    }
    github["pulls/42"]["labels"] = [{"name": label} for label in labels]
    result = decide(state, signed())
    assert result["agent_ids"] == expected and result["reason"] == reason


def test_ci_label_missing_evidence_and_scope(state, github):
    rule = state["subscriptions"]["sub_ci"]
    rule["recipient"] = {
        "resolve": "pull_request_label",
        "label_pattern": "owner:{name}",
    }
    rule["delivery"]["fallback"] = "none"
    pr = github["pulls/42"]
    for labels in (None, {}, [{}], [{"name": False}]):
        pr["labels"] = labels
        assert decide(state, signed())["reason"] == "provider_unavailable"
    pr["labels"] = [{"name": "owner:bo"}]
    bo = state["agents"]["agt_bo"]
    bo["identities"][0]["verified"] = False
    assert decide(state, signed())["decision"] == "blocked"
    bo["identities"][0]["verified"] = True
    bo["groups"] = ["another"]
    assert decide(state, signed())["decision"] == "blocked"
    pr["labels"].append({"name": "owner:ash"})
    result = decide(state, signed())
    assert result["reason"] == "owner_ambiguous" and not result["agent_ids"]


def test_release_close_routes_once_to_the_configured_lead(state, github):
    state["subscriptions"]["sub_release"] = dict(
        state["subscriptions"]["sub_ci"],
        id="sub_release",
        events=[routing.RELEASE_CLOSED],
        recipient={"resolve": "team_lead"},
        conditions={},
    )
    issue = {
        "number": 31,
        "id": 909,
        "title": "Release lab-v2026.12.18-4 (Lab BE)",
        "state": "closed",
        "closed_at": "2026-12-23T03:16:28Z",
        "body": "Untrusted text is not part of the wake.",
    }
    github["issues/31"] = deepcopy(issue)
    event = signed("issues", action="closed", issue=issue)
    replay = signed("issues", action="closed", issue=issue)
    assert event["type"] == routing.RELEASE_CLOSED
    assert "Untrusted text" not in json.dumps(event)
    assert routing.action_key(event) == routing.action_key(replay)
    assert decide(state, event)["agent_ids"] == ["agt_lead"]

    github["issues/31"]["state"] = "open"
    assert decide(state, event)["reason"] == "release_close_changed"
    github["issues/31"] = {**issue, "closed_at": "2026-12-24T03:16:28Z"}
    assert decide(state, event)["reason"] == "release_close_changed"
    later = signed("issues", action="closed", issue=github["issues/31"])
    assert routing.action_key(later) != routing.action_key(event)
    assert decide(state, later)["agent_ids"] == ["agt_lead"]


@pytest.mark.parametrize(
    ("action", "title"),
    [
        ("closed", "Fix Lab release permissions"),
        ("reopened", "Release lab-v2026.12.18-4"),
    ],
)
def test_other_issue_updates_are_not_release_close_events(action, title):
    issue = {
        "id": 1,
        "number": 1,
        "state": "closed",
        "closed_at": "now",
        "title": title,
    }
    assert signed("issues", action=action, issue=issue)["type"] == "github.ignored"
