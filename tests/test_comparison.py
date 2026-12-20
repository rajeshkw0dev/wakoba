"""Comparison projections are private. Reports contain only hashes, counts and field names."""

import hashlib
import json

import pytest

from wakoba.common import Error
from wakoba.comparison import compare, project

EVENT = {
    "type": "generic.event",
    "id": "private-event-id",
    "data": {"detail": "private-body"},
}
STATE = {
    "agents": {
        "a": {"external_id": "runtime-z", "name": "private-name"},
        "b": {"external_id": "runtime-b"},
    },
    "subscriptions": {
        "s1": {"delivery": {"acknowledgement": "execution_started"}},
        "s2": {"delivery": {"acknowledgement": "execution_started"}},
        "s3": {"delivery": {"acknowledgement": "destination_received"}},
    },
}
ROUTE = {"decision": "route", "reason": "matched", "agent_ids": ["a", "b"]}
RULES = {"a": {"s1", "s2"}, "b": {"s3"}}
ROW = {
    "action": hashlib.sha256(EVENT["id"].encode()).hexdigest(),
    "decision": "route",
    "reason": "matched",
    "recipients": ["runtime-b", "runtime-z"],
    "acknowledgements": {
        "runtime-z": "execution_started",
        "runtime-b": "destination_received",
    },
}
BLOCKED = {
    "action": "f" * 64,
    "decision": "blocked",
    "reason": "policy_conflict",
    "recipients": [],
    "acknowledgements": {},
}


def test_projection_coalesces_matching_rules_and_ignores_partial_blocked_matches():
    assert project(STATE, EVENT, ROUTE, RULES) == ROW
    stop = {"decision": "blocked", "reason": "policy_conflict", "agent_ids": []}
    assert project(STATE, EVENT, stop, RULES) == dict(BLOCKED, action=ROW["action"])
    for rules in ({}, {"a": {"s1", "s3"}}):
        with pytest.raises(Error, match="invalid_comparison"):
            project(STATE, EVENT, ROUTE, rules)


def test_mentions_use_live_logical_identity_across_redeliveries():
    event = dict(
        EVENT,
        type="github.mention.created",
        data={"repository_id": 11, "comment_id": 7, "request_hash": "h"},
    )
    repeated = dict(event, id="redelivery", type="github.mention.updated")
    row = project(STATE, event, ROUTE, RULES)
    assert project(STATE, repeated, ROUTE, RULES) == row
    assert row["action"] == hashlib.sha256(b"comment:11:7:h").hexdigest()


def test_digest_binds_both_sides_without_input_order_or_mutation():
    reordered = dict(ROW, recipients=list(reversed(ROW["recipients"])))
    report = compare([ROW, BLOCKED], [BLOCKED, reordered])
    assert report == compare([BLOCKED, ROW], [ROW, BLOCKED])
    assert (
        report["matched"] == 2 and report["differences"] == 0 and not report["details"]
    )
    assert reordered["recipients"] == ["runtime-z", "runtime-b"]
    other = dict(BLOCKED, reason="private-reason")
    assert (
        compare([other], [BLOCKED])["digest"] != compare([BLOCKED], [other])["digest"]
    )
    assert (
        compare([other], [other])["digest"] != compare([BLOCKED], [BLOCKED])["digest"]
    )


def test_report_covers_each_discrepancy_without_private_values():
    missing_shadow = dict(ROW, action="0" * 64)
    missing_baseline = dict(ROW, action="1" * 64)
    updated = dict(
        ROW,
        recipients=["private-runtime"],
        acknowledgements={"private-runtime": "execution_completed"},
    )
    blocked = dict(BLOCKED, reason="private-reason", decision="ignore")
    report = compare(
        [ROW, BLOCKED, missing_baseline], [updated, blocked, missing_shadow]
    )
    assert report["matched"] == 0 and report["differences"] == 4
    assert {d["action"]: d["fields"] for d in report["details"]} == {
        ROW["action"]: ["recipients", "acknowledgements"],
        BLOCKED["action"]: ["decision", "reason"],
        missing_shadow["action"]: ["missing_shadow"],
        missing_baseline["action"]: ["missing_baseline"],
    }
    assert "private" not in json.dumps(report) and "runtime-z" not in json.dumps(report)
    changed = dict(
        ROW,
        acknowledgements=dict(
            ROW["acknowledgements"], **{"runtime-b": "http_accepted"}
        ),
    )
    assert compare([ROW], [changed])["details"][0]["fields"] == ["acknowledgements"]


@pytest.mark.parametrize(
    "bad",
    [
        None,
        {},
        [None],
        [ROW, ROW],
        [dict(ROW, action="private-event-id")],
        [dict(ROW, reason="")],
        [dict(ROW, decision="unknown")],
        [dict(ROW, token="secret")],
        [dict(ROW, recipients=["runtime-b", "runtime-b", "runtime-z"])],
        [dict(ROW, recipients=[{}])],
        [dict(ROW, acknowledgements={})],
        [
            dict(
                ROW,
                acknowledgements={
                    "runtime-z": "unknown",
                    "runtime-b": "execution_started",
                },
            )
        ],
        [dict(ROW, decision="ignore")],
        [dict(BLOCKED, decision="route")],
    ],
)
def test_invalid_and_duplicate_rows_are_never_implicitly_matched(bad):
    for inputs in [(bad, [ROW]), ([ROW], bad)]:
        with pytest.raises(Error) as error:
            compare(*inputs)
        assert error.value.status == 422
