import json

import pytest

from wakoba.common import Error
from wakoba.grafana import parse

ORIGIN = "urn:example:grafana"
FIRING = {
    "status": "firing",
    "labels": {"alertname": "Disk pressure", "zone": "private"},
    "fingerprint": "c6eadffa33fcdf37",
    "startsAt": "2026-01-01T00:15:03.157076001+02:00",
    "endsAt": "0001-01-01T00:00:00Z",
    "annotations": {"summary": "private"},
    "generatorURL": "https://example.org/private",
}
RESOLVED = {
    **FIRING,
    "status": "resolved",
    "endsAt": "2026-01-01T01:00:00+02:00",
}


def payload(*alerts, **overrides):
    return json.dumps(
        {
            "version": "1",
            "orgId": 1,
            "status": "firing",
            "truncatedAlerts": 0,
            "message": "private",
            "alerts": alerts,
            **overrides,
        }
    ).encode()


def test_mixed_group_deduplicates_and_projects_only_public_fields():
    other = dict(RESOLVED, fingerprint="bc97ff14869b13e3")
    first, second = parse(payload(FIRING, other, FIRING), ORIGIN)
    incident = first["data"]["incident_id"]
    assert first["source"] == ORIGIN
    assert first["subject"] == f"incident/{incident}"
    assert first["type"] == "grafana.alert.firing"
    assert first["time"] == "2025-12-31T22:15:03.157076001Z"
    assert first["data"] == {
        "incident_id": incident,
        "org_id": 1,
        "fingerprint": FIRING["fingerprint"],
        "starts_at": first["time"],
        "alertname": "Disk pressure",
    }
    assert second["type"] == "grafana.alert.resolved"
    assert second["time"] == "2025-12-31T23:00:00.000000000Z"
    assert "private" not in json.dumps([first, second])
    assert parse(payload(other, FIRING, groupKey="regrouped"), ORIGIN) == [
        second,
        first,
    ]


def test_identity_survives_resolution_and_timezone_change_but_is_scoped():
    raw = payload(FIRING)
    (firing,) = parse(raw, ORIGIN)
    resolved = dict(RESOLVED, startsAt=firing["time"])
    (end,) = parse(payload(resolved, status="resolved", state="ok"), ORIGIN)
    assert end["data"] == firing["data"]
    assert end["subject"] == firing["subject"]
    assert end["id"] != firing["id"]
    again = dict(FIRING, startsAt="2025-12-31T22:15:03.157076002Z")
    for event in (
        parse(raw, "urn:example:other")[0],
        parse(payload(FIRING, orgId=2), ORIGIN)[0],
        parse(payload(dict(FIRING, fingerprint="abc")), ORIGIN)[0],
        parse(payload(again), ORIGIN)[0],
    ):
        assert event["data"]["incident_id"] != firing["data"]["incident_id"]
        assert event["id"] != firing["id"]


@pytest.mark.parametrize(
    "raw",
    [
        b"\xff",
        b"{",
        b"null",
        payload(FIRING).replace(b'"orgId": 1', b'"orgId": 1, "orgId": 2'),
        payload(),
        payload(FIRING, orgId=True),
        payload(FIRING, orgId=0),
        payload(FIRING, orgId=2**63),
        payload(FIRING, truncatedAlerts=1),
        payload(FIRING, truncatedAlerts=False),
        payload(FIRING, version="2"),
        payload(FIRING, state="ok"),
        payload(FIRING, status="resolved"),
        payload(RESOLVED),
        payload(FIRING, RESOLVED),
        payload(FIRING, dict(FIRING, labels={"alertname": "Different"})),
        payload(FIRING, dict(FIRING, status="ok")),
        payload(FIRING, dict(FIRING, fingerprint="")),
        payload(FIRING, dict(FIRING, labels={})),
        payload(FIRING, dict(FIRING, labels={"alertname": " "})),
        payload(FIRING, dict(FIRING, labels={"alertname": "bad\nname"})),
        payload(FIRING, dict(FIRING, startsAt="2026-01-01T00:00:00")),
        payload(FIRING, dict(FIRING, startsAt="2026-01-01T00:00:00+03:60")),
        payload(FIRING, dict(FIRING, startsAt="0001-01-01T00:00:00+01:00")),
        payload(FIRING, dict(FIRING, endsAt=RESOLVED["endsAt"])),
        payload(dict(RESOLVED, endsAt=FIRING["endsAt"]), status="resolved"),
        payload(
            dict(RESOLVED, endsAt="2025-12-31T22:15:03.157076000Z"), status="resolved"
        ),
        payload(FIRING, message=float("inf")),
        payload(FIRING, message="\ud800"),
    ],
)
def test_reject_entire_malformed_group(raw):
    with pytest.raises(Error) as caught:
        parse(raw, ORIGIN)
    assert caught.value.status == 422
