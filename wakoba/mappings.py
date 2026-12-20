"""Bootstrap a migration registry from a private, reference-only manifest."""

import hashlib
import json
import re
from copy import deepcopy

from . import registry
from .common import Error, validate
from .store import audit, snapshot, transaction


def _fields(row, keys):
    if not isinstance(row, dict) or row.keys() != keys:
        raise Error(422, "invalid_mapping")


def _reference(name, approved):
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise Error(422, "invalid_credential_reference")
    if name != approved:
        raise Error(403, "credential_reference_forbidden")


def _bindings(config, manifest):
    keys = {
        "destination_id",
        "receiver_token_env",
        "sources",
        "agents",
        "subscriptions",
    }
    if "outpost" in config:
        keys.add("outpost_token_env")
    _fields(manifest, keys)
    if manifest["destination_id"] != config.get("destination_id"):
        raise Error(403, "destination_forbidden")
    _reference(manifest["receiver_token_env"], config.get("receiver_token_env"))
    if "outpost" in config:
        _reference(manifest["outpost_token_env"], config["outpost"].get("token_env"))
    sources = manifest["sources"]
    if not isinstance(sources, dict) or not sources:
        raise Error(422, "invalid_mapping")
    for sid, references in sources.items():
        source = config["sources"].get(sid)
        if not source:
            raise Error(403, "source_forbidden")
        fields = {"secret_env"}
        if source["provider"] == "github":
            fields.add("token_env")
        _fields(references, fields)
        for field in fields:
            _reference(references[field], source.get(field))
    for key in ("agents", "subscriptions"):
        if not isinstance(manifest[key], list) or not manifest[key]:
            raise Error(422, "invalid_mapping")


def _build(config, manifest, actor):
    _bindings(config, manifest)
    actor["sources"] = list(manifest["sources"])
    state = {"agents": {}, "subscriptions": {}}
    ids = {}
    fields = {"external_id", "name", "groups"}
    if "rerun" in config:
        fields.add("trigger_token_env")
        # The registry checks approved IDs by membership in the token map.
        # Use the map of variable names here, without reading any credentials.
        refs = config["rerun"]["token_envs"]
        config = dict(config, rerun={"tokens": refs})
    for agent in manifest["agents"]:
        _fields(agent, fields)
        external = agent["external_id"]
        validate("Id", external)
        if "rerun" in config:
            _reference(agent["trigger_token_env"], refs.get(external))
        if not agent["groups"]:
            raise Error(422, "missing_membership")
        body = dict(
            name=agent["name"],
            groups=agent["groups"],
            external_id=external,
            destination_id=config["destination_id"],
        )
        created = registry.handle(
            state, config, actor, "POST", "/agents", {}, body, None
        )
        ids[external] = created["resource_id"]

    for rule in deepcopy(manifest["subscriptions"]):
        validate("SubscriptionCreate", rule)
        source = registry._source(config, actor, rule["source_id"])
        recipient, delivery = rule["recipient"], rule["delivery"]
        for item, field in ((recipient, "agent_id"), (delivery, "fallback_agent_id")):
            if field in item:
                if item[field] not in ids:
                    raise Error(422, "missing_runtime")
                item[field] = ids[item[field]]
        primary = recipient.get("agent_id")
        fallback = delivery.get("fallback_agent_id")
        if recipient["resolve"] == "team_lead" or delivery["fallback"] == "team_lead":
            group = source["group"]
            lead = ids.get(config.get("leads", {}).get(group))
            if not lead or group not in state["agents"][lead]["groups"]:
                raise Error(422, "missing_team_lead")
            if recipient["resolve"] == "team_lead":
                primary = lead
            if delivery["fallback"] == "team_lead":
                fallback = lead
        if fallback and fallback == primary:
            raise Error(422, "invalid_fallback")
        registry.handle(state, config, actor, "POST", "/subscriptions", {}, rule, None)
    return state


def import_mappings(database, config, manifest):
    """Import once on an initialized, empty workspace. Replays never undo edits."""
    actor = {"id": "local-import", "role": "chief"}
    with transaction(database, True) as db:
        try:
            if config.get("migration") is not True:
                raise Error(403, "migration_disabled")
            proposed = _build(config, manifest, actor)
            fingerprint = hashlib.sha256(
                json.dumps(manifest, sort_keys=True).encode()
            ).hexdigest()
            version, state = snapshot(db)
            replayed = state.get("mapping_import") == fingerprint
            if not replayed:
                if version or state["agents"] or state["subscriptions"]:
                    raise Error(409, "registry_not_empty")
                if db.execute("SELECT 1 FROM events LIMIT 1").fetchone():
                    raise Error(409, "fresh_ledger_required")
                db.execute("INSERT OR IGNORE INTO migration VALUES (1)")
                proposed["mapping_import"] = fingerprint
                db.execute(
                    "UPDATE registry SET version=version+1,data=?",
                    (json.dumps(proposed),),
                )
            audit(
                db,
                actor,
                "import_mappings",
                "replayed" if replayed else "applied",
                config["destination_id"],
            )
            return dict(
                agents=len(proposed["agents"]),
                subscriptions=len(proposed["subscriptions"]),
                replayed=replayed,
            )
        except Error as exc:
            audit(db, actor, "import_mappings", exc.code)
            error = exc
    raise error
