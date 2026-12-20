"""An operator imports portable references without reading service credentials."""

import json
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy

import pytest

from wakoba.common import Error
from wakoba.mappings import import_mappings
from wakoba.store import initialize, snapshot, transaction


@pytest.fixture
def workspace(tmp_path):
    db = tmp_path / "registry.db"
    initialize(db)
    config = {
        "migration": True,
        "destination_id": "dst",
        "receiver_token_env": "ENGINE_KEY",
        "memberships": {"ash": ["eng"], "bo": ["eng"]},
        "identities": {
            "ash": [
                dict(provider="github", external_id="1", username="ash", verified=True)
            ]
        },
        "sources": {
            "ci": dict(
                provider="github",
                group="eng",
                secret_env="HOOK_SECRET",
                token_env="GH_READ",
            )
        },
    }
    manifest = {
        "destination_id": "dst",
        "receiver_token_env": "ENGINE_KEY",
        "sources": {"ci": {"secret_env": "HOOK_SECRET", "token_env": "GH_READ"}},
        "agents": [
            dict(external_id=key, name=key.title(), groups=["eng"])
            for key in ("ash", "bo")
        ],
        "subscriptions": [
            dict(
                name="CI",
                source_id="ci",
                enabled=True,
                events=["github.ci.completed"],
                recipient=dict(resolve="agent", agent_id="ash"),
                delivery=dict(
                    fallback="agent",
                    fallback_agent_id="bo",
                    acknowledgement="execution_started",
                ),
            )
        ],
    }
    return db, config, manifest


def test_concurrent_import_maps_ids_once_and_preserves_proofs(workspace):
    db, config, manifest = workspace
    original = deepcopy(manifest)
    with ThreadPoolExecutor(2) as pool:
        results = list(
            pool.map(lambda _: import_mappings(db, config, manifest), range(2))
        )
    assert sorted(r["replayed"] for r in results) == [False, True]
    assert manifest == original
    with transaction(db) as conn:
        version, state = snapshot(conn)
        assert version == 1
        ash, bo = state["agents"].values()
        assert ash["identities"] == config["identities"]["ash"]
        [rule] = state["subscriptions"].values()
        assert rule["recipient"]["agent_id"] == ash["id"]
        assert rule["delivery"]["fallback_agent_id"] == bo["id"]
        assert conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0
        assert "ENGINE_KEY" not in json.dumps(state)
    manifest["subscriptions"][0]["enabled"] = False
    with pytest.raises(Error, match="registry_not_empty"):
        import_mappings(*workspace)
    with transaction(db) as conn:
        assert snapshot(conn) == (version, state)


@pytest.mark.parametrize(
    "change",
    [
        lambda m: m.update(receiver_token="private"),
        lambda m: m.update(receiver="private"),
        lambda m: m.update(destination_id="private"),
        lambda m: m.update(receiver_token_env="private"),
        lambda m: m["sources"]["ci"].update(secret_env="private"),
        lambda m: m["sources"]["ci"].update(token_env="private"),
        lambda m: m["sources"]["ci"].update(secret="private"),
        lambda m: m["agents"][0].update(identities=[{"verified": True}]),
        lambda m: m["agents"][0].update(groups=["private"]),
        lambda m: m["agents"][0].update(external_id="private"),
        lambda m: m["subscriptions"][0].update(source_id="private"),
        lambda m: m["subscriptions"][0]["recipient"].update(agent_id="private"),
        lambda m: m["subscriptions"][0]["delivery"].update(fallback_agent_id="private"),
        lambda m: m["subscriptions"][0]["delivery"].update(fallback_agent_id="ash"),
        lambda m: m["subscriptions"][0].update(
            delivery={"fallback": "team_lead", "acknowledgement": "execution_started"}
        ),
        lambda m: m["subscriptions"][0]["delivery"].update(
            acknowledgement="execution_completed"
        ),
        lambda m: m["subscriptions"].append(
            dict(m["subscriptions"][0], token="private")
        ),
    ],
)
def test_reject_unapproved_or_invalid_import_atomically(workspace, change):
    db, _, manifest = workspace
    change(manifest)
    with pytest.raises(Error) as denied:
        import_mappings(*workspace)
    with transaction(db) as conn:
        assert snapshot(conn) == (0, {"agents": {}, "subscriptions": {}})
        [(entry,)] = conn.execute("SELECT data FROM audit")
        assert json.loads(entry)["outcome"] == denied.value.code
        assert "private" not in entry


def test_trigger_reference_and_generic_source(workspace):
    db, config, manifest = workspace
    config["rerun"] = {
        "slug": "wake",
        "token_envs": {"ash": "WAKE_ASH", "bo": "WAKE_BO"},
    }
    config["sources"]["ci"] = {
        "provider": "generic",
        "secret_env": "HOOK_SECRET",
        "group": "eng",
    }
    del manifest["sources"]["ci"]["token_env"]
    manifest["subscriptions"][0]["events"] = ["generic.event"]
    for agent in manifest["agents"]:
        agent["trigger_token_env"] = "WAKE_" + agent["external_id"].upper()
    manifest["agents"][0]["trigger_token_env"] = "WAKE_BO"
    with pytest.raises(Error, match="credential_reference_forbidden"):
        import_mappings(*workspace)
    manifest["agents"][0]["trigger_token_env"] = "WAKE_ASH"
    assert import_mappings(*workspace) == {
        "agents": 2,
        "subscriptions": 1,
        "replayed": False,
    }
    with transaction(db) as conn:
        _, state = snapshot(conn)
        assert all(a["availability"] == "unknown" for a in state["agents"].values())
        assert "WAKE_ASH" not in json.dumps(state)


def test_outpost_reference_and_migration_gate(workspace):
    _, config, manifest = workspace
    config["migration"] = False
    with pytest.raises(Error, match="migration_disabled"):
        import_mappings(*workspace)
    config["migration"] = True
    config["outpost"] = {"token_env": "PUBLISH_TOKEN"}
    with pytest.raises(Error, match="invalid_mapping"):
        import_mappings(*workspace)
    manifest["outpost_token_env"] = "PUBLISH_TOKEN"
    assert not import_mappings(*workspace)["replayed"]


def test_same_manifest_never_reactivates_a_paused_agent(workspace):
    db, _, _ = workspace
    import_mappings(*workspace)
    with transaction(db, True) as conn:
        _, state = snapshot(conn)
        first = next(iter(state["agents"].values()))
        first.update(state="paused", revision=first["revision"] + 1)
        conn.execute(
            "UPDATE registry SET version=version+1,data=?", (json.dumps(state),)
        )
    assert import_mappings(*workspace)["replayed"]
    with transaction(db) as conn:
        assert snapshot(conn) == (2, state)
