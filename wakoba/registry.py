"""Single-workspace registry operations shared by REST and MCP.

The caller owns the transaction and discards the working copy for previews.
Source credentials, endpoint addresses and proofs never come from API clients.
"""

from .common import Error, page, uid, validate
from .routing import event_types


def visible(state, actor, agent_id):
    agent = state["agents"].get(agent_id)
    if not agent:
        return False
    if actor["role"] == "agent":
        return agent_id == actor.get("agent_id")
    if actor["role"] == "lead":
        return bool(agent["groups"]) and set(agent["groups"]) <= set(actor["groups"])
    return actor["role"] in {"admin", "chief", "operator"}


def source_allowed(actor, source_id):
    return source_id in actor.get("sources", ())


def _source(config, actor, source_id):
    source = config["sources"].get(source_id)
    if not source or not source_allowed(actor, source_id):
        raise Error(403, "source_forbidden")
    if actor["role"] == "lead" and source["group"] not in actor["groups"]:
        raise Error(403, "source_forbidden")
    return source


def _agent(state, actor, agent_id):
    if not visible(state, actor, agent_id):
        raise Error(404, "agent_not_found")
    return state["agents"][agent_id]


def _project(state, actor, agent):
    fallback = agent["fallback_agent_id"]
    if fallback and not visible(state, actor, fallback):
        return {**agent, "fallback_agent_id": None}
    return agent


def _check_revision(record, revision):
    if revision is None:
        raise Error(428, "revision_required")
    if revision != record["revision"]:
        raise Error(412, "stale_revision")


def _mutation(record, query):
    return {
        "resource_id": record["id"],
        "revision": record["revision"],
        "dry_run": str(query.get("dry_run", False)).lower() == "true",
        "affected": 1,
        "conflicts": [],
        "warnings": [],
    }


def _identities(config, external_id, requested):
    # Proof binds the exact provider account, name and aliases to one runtime.
    proofs = config.get("identities", {}).get(external_id, [])
    if requested is None:
        return [dict(item) for item in proofs if item.get("verified") is True]
    identities = []
    for item in requested:
        verified = any(
            proof.get("verified") is True
            and all(proof.get(key) == value for key, value in item.items())
            for proof in proofs
        )
        identities.append(dict(item, verified=verified))
    return identities


def _check_unique(agents, candidate):
    names, accounts = set(), set()
    for agent in [candidate, *(a for a in agents if a["id"] != candidate["id"])]:
        if agent is not candidate and agent["external_id"] == candidate["external_id"]:
            raise Error(409, "duplicate_runtime")
        for identity in agent["identities"]:
            if not identity["verified"]:
                continue
            provider = identity["provider"]
            account = (provider, identity["external_id"])
            aliases = {
                (provider, name.casefold())
                for name in [identity.get("username"), *identity.get("aliases", [])]
                if name
            }
            if account in accounts or aliases & names:
                raise Error(409, "ambiguous_identity")
            names.update(aliases)
            accounts.add(account)


def _write_agent(state, config, actor, path, body, revision, query):
    agents = state["agents"]
    if not path:
        validate("AgentCreate", body)
        agent = {
            "id": uid("agt"),
            "revision": 1,
            "groups": [],
            "state": "enabled",
            "availability": config.get("availability", {}).get(
                body["external_id"], "available"
            ),
            "fallback_agent_id": None,
        }
        agent.update(body)
        if "rerun" in config:
            if agent["external_id"] not in config["rerun"]["tokens"]:
                raise Error(403, "runtime_forbidden")
            agent["availability"] = "unknown"
        if agent["destination_id"] != config["destination_id"]:
            raise Error(403, "destination_forbidden")
    else:
        previous = _agent(state, actor, path[0])
        _check_revision(previous, revision)
        if previous["state"] == "retired":
            raise Error(409, "agent_retired")
        agent = dict(previous, revision=revision + 1)
        if len(path) == 1:
            validate("AgentUpdate", body)
            agent.update(body)
        else:
            validate("Reason", body)
            action = path[1]
            if action == "retire" and actor["role"] == "lead":
                raise Error(403, "forbidden")
            agent["state"] = {
                "pause": "paused",
                "resume": "enabled",
                "retire": "retired",
            }[action]
    if not path or "identities" in body:
        agent["identities"] = _identities(
            config, agent["external_id"], body.get("identities")
        )
    groups = set(agent["groups"])
    if actor["role"] == "lead" and (not groups or not groups <= set(actor["groups"])):
        raise Error(403, "group_forbidden")
    if actor["role"] != "admin" and (not path or "groups" in body):
        memberships = config.get("memberships", {}).get(agent["external_id"], [])
        if not groups <= set(memberships):
            raise Error(403, "unapproved_membership")
    if (fallback := body.get("fallback_agent_id")) and (
        fallback == agent["id"] or _agent(state, actor, fallback)["state"] == "retired"
    ):
        raise Error(409, "invalid_fallback")
    validate("agent", agent)
    _check_unique(agents.values(), agent)
    agents[agent["id"]] = agent
    return _mutation(agent, query)


def _bound(sub):
    """Fixed bindings include the fallback, even when the primary is dynamic."""
    return {
        sub["recipient"].get("agent_id"),
        sub["delivery"].get("fallback_agent_id"),
    } - {None}


def _applies(config, sub, agent):
    if agent["id"] in _bound(sub):
        return True
    source = config["sources"][sub["source_id"]]
    if source["group"] not in agent["groups"]:
        return False
    resolver = sub["recipient"]["resolve"]
    if resolver in {"team_lead", "agent"}:
        if resolver == "agent" and sub["delivery"]["fallback"] != "team_lead":
            return False
        return config.get("leads", {}).get(source["group"]) == agent["external_id"]
    return True


def can_read(state, config, actor, sub):
    source_id = sub["source_id"]
    if not source_allowed(actor, source_id) or source_id not in config["sources"]:
        return False
    if actor["role"] == "agent":
        # Never reveal another agent's direct bindings through a shared rule.
        me = state["agents"].get(actor.get("agent_id"))
        return bool(me and _bound(sub) <= {me["id"]} and _applies(config, sub, me))
    if actor["role"] == "lead":
        return config["sources"][source_id]["group"] in actor["groups"] and all(
            visible(state, actor, i) for i in _bound(sub)
        )
    return actor["role"] in {"admin", "chief", "operator"}


def _validate_rule(state, config, actor, sub):
    source = _source(config, actor, sub["source_id"])
    if not set(sub["repositories"]) <= set(source.get("repositories", [])):
        raise Error(403, "repository_forbidden")
    catalogue = event_types(source["provider"])
    recipient = sub["recipient"]
    for event in sub["events"]:
        spec = catalogue.get(event)
        if not spec or recipient["resolve"] not in spec["resolvers"]:
            raise Error(422, "unsupported_route")
        if not set(sub["conditions"]) <= set(spec["filters"]):
            raise Error(422, "unsupported_filter")
    if recipient.get("group", source["group"]) != source["group"]:
        raise Error(403, "group_forbidden")
    for agent_id in _bound(sub):
        agent = _agent(state, actor, agent_id)
        if source["group"] not in agent["groups"]:
            raise Error(403, "group_forbidden")
        if agent["state"] == "retired" and sub["enabled"]:
            raise Error(409, "agent_retired")
    if sub["delivery"]["acknowledgement"] == "execution_completed" and not config.get(
        "completion_evidence"
    ):
        raise Error(422, "unsupported_acknowledgement")


def _write_rule(state, config, actor, path, method, body, revision, query):
    rules = state["subscriptions"]
    old = None
    if method == "POST":
        validate("SubscriptionCreate", body)
        rule = {
            "id": uid("sub"),
            "revision": 1,
            "enabled": False,
            "conditions": {},
            "repositories": [],
        }
        rule.update(body)
    else:
        old = rules.get(path[0])
        if not old or not can_read(state, config, actor, old):
            raise Error(404, "subscription_not_found")
        _check_revision(old, revision)
        rule = dict(old, revision=revision + 1)
        if method == "PATCH":
            validate("SubscriptionUpdate", body)
            rule.update(body)
    if method == "DELETE":
        del rules[rule["id"]]
    else:
        _validate_rule(state, config, actor, rule)
        if path == ["validate"]:
            return {"valid": True, "errors": [], "warnings": []}
        rules[rule["id"]] = rule
    # A reassignment invalidates the previously observed revision on both ends.
    for agent_id in _bound(rule) | (_bound(old) if old else set()):
        state["agents"][agent_id]["revision"] += 1
    return _mutation(rule, query)


def _discovery(state, config, actor, resource, query):
    if resource == "destinations":
        return [
            {
                "id": config["destination_id"],
                "revision": state.get("destination_revision", 1),
                "name": "Rerun" if "rerun" in config else "HTTP runtime",
                "type": "rerun" if "rerun" in config else "http",
                "transport": "outpost" if "outpost" in config else "direct",
                "enabled": True,
                "acknowledgement": "execution_completed"
                if config.get("completion_evidence")
                else "execution_started",
            }
        ]
    result = []
    if "source_id" in query:
        _source(config, actor, query["source_id"])
    for sid, source in config["sources"].items():
        if not source_allowed(actor, sid) or query.get("source_id", sid) != sid:
            continue
        if actor["role"] == "lead" and source["group"] not in actor["groups"]:
            continue
        if resource == "sources":
            row = {
                "id": sid,
                "revision": 1,
                "name": source.get("name", sid),
                "type": source["provider"],
                "enabled": True,
            }
            if source.get("repositories"):
                row["repositories"] = source["repositories"]
            result.append(row)
        else:
            result.extend(
                dict(source_id=sid, type=name, **spec)
                for name, spec in event_types(source["provider"]).items()
            )
    return result


def handle(state, config, actor, method, path, query, body, revision):
    resource, *parts = path.removeprefix("/").split("/")
    if method == "GET":
        if resource == "agents" and len(parts) == 1:
            return _project(state, actor, _agent(state, actor, parts[0]))
        if resource == "agents" and not parts:
            rows = [
                _project(state, actor, a)
                for a in state["agents"].values()
                if visible(state, actor, a["id"])
                and query.get("state", a["state"]) == a["state"]
                and ("group" not in query or query["group"] in a["groups"])
            ]
        elif (resource == "subscriptions" and len(parts) <= 1) or (
            resource == "agents" and len(parts) == 2 and parts[1] == "subscriptions"
        ):
            agent_id = parts[0] if resource == "agents" else query.get("agent_id")
            agent = _agent(state, actor, agent_id) if agent_id else None
            if "source_id" in query:
                _source(config, actor, query["source_id"])
            rows = [
                s
                for s in state["subscriptions"].values()
                if can_read(state, config, actor, s)
                and query.get("source_id", s["source_id"]) == s["source_id"]
                and ("event_type" not in query or query["event_type"] in s["events"])
                and (not agent or _applies(config, s, agent))
            ]
            if resource == "agents":
                parts = []
        elif resource in {"sources", "destinations", "event-types"} and (
            not parts or len(parts) == 1 and resource != "event-types"
        ):
            rows = _discovery(state, config, actor, resource, query)
        else:
            raise Error(404, "not_found")
        if not parts:
            return page(rows, actor, path, query)
        for row in rows:
            if row["id"] == parts[0]:
                return row
        raise Error(404, "not_found")
    if actor["role"] not in {"admin", "chief", "lead"}:
        raise Error(403, "forbidden")
    match (resource, method, parts):
        case ("agents", "POST", [] | [_, "pause" | "resume" | "retire"]) | (
            "agents",
            "PATCH",
            [_],
        ):
            return _write_agent(state, config, actor, parts, body, revision, query)
        case ("subscriptions", "POST", [] | ["validate"]) | (
            "subscriptions",
            "PATCH" | "DELETE",
            [_],
        ):
            return _write_rule(
                state, config, actor, parts, method, body, revision, query
            )
        case _:
            raise Error(404, "not_found")
