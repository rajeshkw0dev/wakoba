"""Test the control plane against the shared wire contracts."""

import pytest

from wakoba.common import Error, validate
from wakoba.registry import handle

ADMIN = {"role": "admin", "id": "admin", "sources": ["git", "http"]}
LEAD = {"role": "lead", "id": "lead", "sources": ["git"], "groups": ["engineering"]}
AGENT = {
    "name": "Ash",
    "groups": ["engineering"],
    "destination_id": "dst",
    "external_id": "ash",
}
RULE = {
    "name": "CI",
    "source_id": "git",
    "events": ["github.ci.completed"],
    "recipient": {"resolve": "pull_request_owner"},
    "delivery": {"fallback": "none", "acknowledgement": "execution_started"},
}


@pytest.fixture
def call():
    state = {"agents": {}, "subscriptions": {}}
    proof = {
        "provider": "github",
        "external_id": "42",
        "username": "example-ash",
        "aliases": ["ash"],
        "verified": True,
    }
    config = {
        "sources": {
            "git": {
                "provider": "github",
                "group": "engineering",
                "repositories": ["example/widgets"],
                "secret": "not-for-discovery",
            },
            "http": {"provider": "generic", "group": "support"},
        },
        "destination_id": "dst",
        "memberships": {"ash": ["engineering"]},
        "identities": {
            "ash": [proof],
            "conflict": [{**proof, "external_id": "8", "username": "ASH"}],
        },
    }

    def invoke(method, path, data=None, revision=None, actor=ADMIN, **query):
        return handle(state, config, actor, method, path, query, data, revision)

    return invoke


def test_runtime_and_provider_bindings_survive_rename(call):
    created = call("POST", "/agents", AGENT)
    validate("Mutation", created)
    path = "/agents/" + created["resource_id"]
    call("PATCH", path, {"name": "New Ash"}, 1)
    record = call("GET", path)
    validate("Agent", record)
    assert record["name"] == "New Ash" and record["external_id"] == "ash"
    assert record["identities"][0]["verified"] and record["identities"][0][
        "aliases"
    ] == ["ash"]
    with pytest.raises(Error, match="duplicate_runtime"):
        call("POST", "/agents", AGENT)
    with pytest.raises(Error, match="ambiguous_identity"):
        call("POST", "/agents", {**AGENT, "external_id": "conflict"})
    with pytest.raises(Error, match="invalid_input"):
        call("PATCH", path, {"identities": record["identities"]}, 2)
    call(
        "PATCH",
        path,
        {
            "identities": [
                {"provider": "github", "external_id": "42", "aliases": ["fake"]}
            ]
        },
        2,
    )
    assert not call("GET", path)["identities"][0]["verified"]


def test_lead_scope_and_state_transitions(call):
    path = "/agents/" + call("POST", "/agents", AGENT, actor=LEAD)["resource_id"]
    other = {**AGENT, "external_id": "bo"}
    with pytest.raises(Error, match="unapproved_membership"):
        call("POST", "/agents", other, actor=LEAD)
    call("POST", "/agents", {**other, "groups": ["support"]})
    assert [a["external_id"] for a in call("GET", "/agents", actor=LEAD)["items"]] == [
        "ash"
    ]
    with pytest.raises(Error, match="group_forbidden"):
        call("PATCH", path, {"groups": ["support"]}, 1, LEAD)
    reason = {"reason": "scheduled maintenance"}
    with pytest.raises(Error, match="revision_required"):
        call("POST", path + "/pause", reason)
    call("POST", path + "/pause", reason, 1, LEAD)
    assert call("GET", path)["state"] == "paused"
    with pytest.raises(Error, match="stale_revision"):
        call("POST", path + "/resume", reason, 1)
    call("POST", path + "/resume", reason, 2, LEAD)
    with pytest.raises(Error, match="forbidden"):
        call("POST", path + "/retire", reason, 3, LEAD)
    call("POST", path + "/retire", reason, 3)
    with pytest.raises(Error, match="agent_retired"):
        call("POST", path + "/resume", reason, 4)


@pytest.mark.parametrize(
    "patch,code",
    [
        ({"conditions": {"wrong": True}}, "invalid_input"),
        ({"conditions": {"severity": ["red"]}}, "unsupported_filter"),
        ({"events": ["github.future"]}, "unsupported_route"),
        ({"repositories": ["example/other"]}, "repository_forbidden"),
        ({"recipient": {"resolve": "group", "group": "support"}}, "group_forbidden"),
        (
            {
                "delivery": {
                    "fallback": "none",
                    "acknowledgement": "execution_completed",
                }
            },
            "unsupported_acknowledgement",
        ),
    ],
)
def test_no_silent_rule_widening(call, patch, code):
    with pytest.raises(Error, match=code):
        call("POST", "/subscriptions", {**RULE, **patch})
    assert not call("GET", "/subscriptions")["items"]


def test_scoped_discovery_and_new_and_old_rule_scope(call):
    discovery = call("GET", "/sources", actor=LEAD)
    validate("SourcePage", discovery)
    assert len(discovery["items"]) == 1 and "not-for-discovery" not in str(discovery)
    catalogue = call("GET", "/event-types", actor=LEAD)
    validate("EventTypePage", catalogue)
    assert {row["type"] for row in catalogue["items"]} == {
        "github.ci.completed",
        "github.mention.created",
        "github.mention.updated",
        "github.release.closed",
    }
    assert call("POST", "/subscriptions/validate", RULE, actor=LEAD)["valid"]
    assert not call("GET", "/subscriptions")["items"]
    path = (
        "/subscriptions/"
        + call("POST", "/subscriptions", RULE, actor=LEAD)["resource_id"]
    )
    assert call("GET", path)["enabled"] is False
    with pytest.raises(Error, match="source_forbidden"):
        call("PATCH", path, {"source_id": "http"}, 1, LEAD)
    with pytest.raises(Error, match="subscription_not_found"):
        call("PATCH", path, {"source_id": "http"}, 1, {**LEAD, "sources": ["http"]})
    assert call("GET", path)["revision"] == 1


def test_fixed_bindings_and_self_scope(call):
    ash, bo = [
        call("POST", "/agents", {**AGENT, "external_id": name})["resource_id"]
        for name in ("ash", "bo")
    ]
    me = {"role": "agent", "id": "self", "agent_id": ash, "sources": ["git"]}

    def target(agent):
        return {"recipient": {"resolve": "agent", "agent_id": agent}}

    path = (
        "/subscriptions/"
        + call("POST", "/subscriptions", {**RULE, **target(ash)})["resource_id"]
    )
    assert call("GET", "/agents/" + ash)["revision"] == 2
    assert len(call("GET", "/agents/" + ash + "/subscriptions", actor=me)["items"]) == 1
    with pytest.raises(Error, match="forbidden"):
        call("PATCH", path, target(bo), 1, me)
    call("PATCH", path, target(bo), 1)
    assert call("GET", "/agents/" + ash)["revision"] == 3
    assert call("GET", "/agents/" + bo)["revision"] == 2
    assert not call("GET", "/subscriptions", actor=me)["items"]
    call("DELETE", path, revision=2)
    assert not call("GET", "/subscriptions")["items"]
    assert call("GET", "/agents/" + bo)["revision"] == 3


def test_cross_scope_fallback_hidden_from_self_and_still_pausable(call):
    peer = call(
        "POST", "/agents", {**AGENT, "external_id": "bo", "groups": ["support"]}
    )["resource_id"]
    record = call("POST", "/agents", {**AGENT, "fallback_agent_id": peer})
    me = {
        "role": "agent",
        "id": "self",
        "agent_id": record["resource_id"],
        "sources": ["git"],
    }
    path = "/agents/" + record["resource_id"]
    assert call("GET", path, actor=me)["fallback_agent_id"] is None
    assert call("GET", "/agents", actor=LEAD)["items"][0]["fallback_agent_id"] is None
    call("POST", path + "/pause", {"reason": "maintenance"}, 1, LEAD)
    assert call("GET", path)["fallback_agent_id"] == peer


def test_only_admin_can_grant_unapproved_group_memberships(call):
    chief = {**ADMIN, "role": "chief"}
    with pytest.raises(Error, match="unapproved_membership"):
        call("POST", "/agents", {**AGENT, "groups": ["other"]}, actor=chief)
    record = call("POST", "/agents", AGENT, actor=chief)
    with pytest.raises(Error, match="unapproved_membership"):
        call(
            "PATCH", "/agents/" + record["resource_id"], {"groups": ["other"]}, 1, chief
        )


@pytest.mark.parametrize(
    "recipient",
    [
        {"resolve": "pull_request_label"},
        *[
            {"resolve": "pull_request_label", "label_pattern": p}
            for p in (
                "owner:",
                "{name}/{name}",
                "owner:{id}",
                "x\n{name}",
                "x" * 100 + "{name}",
            )
        ],
        {"resolve": "pull_request_author", "label_pattern": "owner:{name}"},
    ],
)
def test_invalid_owner_config(call, recipient):
    with pytest.raises(Error, match="invalid_input"):
        call("POST", "/subscriptions", dict(RULE, recipient=recipient))
