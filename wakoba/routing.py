"""Translate signed webhook events into work after checking current GitHub state."""

import hashlib
import hmac
import json
import re

import httpx

from . import alerts
from .common import Error, now, validate

CI = "github.ci.completed"
RELEASE_CLOSED = "github.release.closed"
_RELEASE_TITLE = re.compile(
    r"^Release (?:lab|prod|desk|dev)-v\d{4}\.\d{2}\.\d{2}-\d+(?:\s|$)"
)
MENTIONS = {"github.mention.created", "github.mention.updated"}
GENERIC = "generic.event"
_REPOSITORY = re.compile(r"[\w.-]+/[\w.-]+", re.ASCII)
_ADDRESS = re.compile(
    r"@([\w-]+(?:\[bot\])?)(?=[,\s:]|$)[ ,:\t]*(?:and[ \t]+(?=@))?",
    re.ASCII | re.IGNORECASE,
)
_ACK = re.compile(
    r"(?:(?:ack(?:nowledged)?|thanks?|thank you|received|done|ok(?:ay)?|noted)\b|👍)",
    re.IGNORECASE,
)


def _request(body: str) -> tuple[list[str], str]:
    """Only a leading address list is actionable. Do not scan quoted or fenced text."""
    names = set()
    offset = 0
    while match := _ADDRESS.match(body, offset):
        names.add(match[1].casefold())
        offset = match.end()
    body = body[offset:].strip()
    if not body or _ACK.match(body) or body.startswith((">", "```", "~~~")):
        names.clear()
    return sorted(names), hashlib.sha256(body.encode()).hexdigest()


def _positive(value):
    if type(value) is not int or value <= 0:
        raise ValueError("Expected a positive provider ID")
    return value


def _text(value):
    if not isinstance(value, str) or not value.strip() or len(value) > 512:
        raise ValueError("Invalid provider field")
    return value


_PR_RESOLVERS = (
    "pull_request_owner",
    "pull_request_author",
    "pull_request_assignee",
    "pull_request_label",
)


def event_types(provider):
    static = ["agent", "group", "team_lead"]
    if provider == "grafana":
        return {kind: {"filters": [], "resolvers": static} for kind in alerts.TYPES}
    if provider == "generic":
        return {GENERIC: {"filters": [], "resolvers": static}}
    if provider != "github":
        return {}
    return {
        CI: {
            "filters": [
                "trusted_sender",
                "latest_head_only",
                "latest_attempt_only",
                "pull_request_open",
                "exclude_workflows",
            ],
            "resolvers": [*static, *_PR_RESOLVERS],
        },
        RELEASE_CLOSED: {"filters": ["trusted_sender"], "resolvers": static},
        **{
            kind: {
                "filters": ["trusted_sender", "current_comment"],
                "resolvers": ["mentioned_agents"],
            }
            for kind in sorted(MENTIONS)
        },
    }


def _repository(source, name):
    if (
        not isinstance(name, str)
        or not _REPOSITORY.fullmatch(name)
        or {".", ".."}.intersection(name.split("/"))
        or name not in source["repositories"]
    ):
        raise Error(403, "repository_forbidden")


def action_key(event):
    if event["type"] in MENTIONS:
        data = event["data"]
        # Address edits can add a new recipient without re-waking existing ones.
        return f"comment:{data['repository_id']}:{data['comment_id']}:{data['request_hash']}"
    return event["id"]


def _github(source, kind, payload):
    repo = payload["repository"]
    name = repo["full_name"]
    _repository(source, name)
    rid = _positive(repo["id"])
    sender = str(_positive(payload["sender"]["id"]))
    if sender not in source["senders"]:
        raise Error(403, "sender_forbidden")

    data = {"repository": name, "repository_id": rid, "sender_id": sender}
    action = payload.get("action")
    typ = "github.ignored"
    subject = f"repository/{rid}"
    if kind == "workflow_run":
        run = payload["workflow_run"]
        data.update(run_id=_positive(run["id"]), attempt=_positive(run["run_attempt"]))
        if run.get("repository", {}).get("id", rid) != rid:
            raise Error(403, "repository_mismatch")
        if action != "completed" or run["status"] != "completed":
            data["ignored"] = "workflow_not_completed"
            data["status"] = _text(run["status"])
        elif len(run["pull_requests"]) != 1:
            data["ignored"] = "no_unique_pull_request"
        else:
            typ = CI
            pr = _positive(run["pull_requests"][0]["number"])
            subject = f"pull_request/{pr}"
            data.update(
                pull_request=pr,
                head_sha=_text(run["head_sha"]),
                workflow_id=_positive(run["workflow_id"]),
                workflow_name=_text(run["name"])
                if run.get("name") is not None
                else None,
                conclusion=_text(run["conclusion"]),
            )
    elif kind == "issues" and action == "closed":
        issue = payload["issue"]
        if _is_closed_release(issue):
            typ = RELEASE_CLOSED
            number = _positive(issue["number"])
            subject = f"issue/{number}"
            data.update(
                issue_number=number,
                issue_id=_positive(issue["id"]),
                closed_at=_text(issue["closed_at"]),
            )
    elif kind == "issue_comment" and action in {"created", "edited"}:
        comment = payload["comment"]
        if str(_positive(comment["user"]["id"])) != sender:
            raise Error(403, "author_mismatch")
        typ = (
            "github.mention.created"
            if action == "created"
            else "github.mention.updated"
        )
        names, digest = _request(comment["body"])
        data.update(
            comment_id=_positive(comment["id"]), request_hash=digest, mentions=names
        )
        subject = f"comment/{data['comment_id']}"
    else:
        data["ignored"] = "unsupported_event"

    if typ == CI:
        key = f"ci:{rid}:{data['run_id']}:{data['attempt']}:completed"
    elif typ == RELEASE_CLOSED:
        key = f"release-closed:{rid}:{data['issue_id']}:{data['closed_at']}"
    else:
        key = hashlib.sha256(
            json.dumps([typ, data], sort_keys=True).encode()
        ).hexdigest()
    return {
        "specversion": "1.0",
        "id": key,
        "type": typ,
        "source": f"urn:github:{name}",
        "subject": subject,
        "time": now(),
        "datacontenttype": "application/json",
        "data": data,
    }


def ingest(provider, source, headers, raw):
    if (
        provider != source["provider"]
        or not source.get("secret")
        or provider not in {"github", "generic", "grafana"}
    ):
        raise Error(403, "source_forbidden")
    if provider == "github":
        expected = (
            "sha256=" + hmac.digest(source["secret"].encode(), raw, "sha256").hex()
        )
        header = "x-hub-signature-256"
    else:
        expected = "Bearer " + source["secret"]
        header = "authorization"
    if not hmac.compare_digest(headers.get(header, "").encode(), expected.encode()):
        raise Error(401, "authentication_failed")
    if provider == "grafana":
        from .grafana import parse

        return parse(raw, source["origin"])
    try:
        payload = json.loads(raw.decode("utf-8"))
        # Reject non-finite numbers and lone surrogates before persistence or delivery.
        json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8")
        if provider == "generic":
            validate("event", payload)
            if payload["source"] != source["origin"] or payload["type"] != GENERIC:
                raise Error(403, "source_mismatch")
            return payload
        if not headers.get("x-github-delivery") or not headers.get("x-github-event"):
            raise Error(400, "missing_github_headers")
        event = _github(source, headers["x-github-event"], payload)
        validate("event", event)
        return event
    except (
        ValueError,
        KeyError,
        IndexError,
        TypeError,
        AttributeError,
        RecursionError,
    ) as exc:
        raise Error(422, "invalid_event") from exc


def _read(source, repo, path, **params):
    # Do not follow event URLs, redirects or proxy environment settings with the API token.
    response = httpx.get(
        f"https://api.github.com/repos/{repo}/{path}",
        params=params,
        headers={
            "Authorization": f"Bearer {source['token']}",
            "Accept": "application/vnd.github+json",
        },
        timeout=5,
        follow_redirects=False,
        trust_env=False,
    )
    response.raise_for_status()
    return response.json()


def _is_closed_release(issue):
    return (
        "pull_request" not in issue
        and issue.get("state") == "closed"
        and bool(issue.get("closed_at"))
        and bool(_RELEASE_TITLE.match(_text(issue["title"])))
    )


def _check_release(source, data):
    number = _positive(data["issue_number"])
    if issue_reader := source.get("issue_reader"):
        current = issue_reader(data["repository"], number)
    else:
        current = _read(source, data["repository"], f"issues/{number}")
    if (
        not _is_closed_release(current)
        or current["id"] != _positive(data["issue_id"])
        or current["number"] != number
        or current["closed_at"] != data["closed_at"]
    ):
        return "release_close_changed"
    return None


def _check_comment(source, data):
    comment_id = _positive(data["comment_id"])
    try:
        comment = _read(source, data["repository"], f"issues/comments/{comment_id}")
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code == 404:
            # GitHub masks permission errors as 404. Confirm repository access first.
            repo = _read(source, data["repository"], "issues/comments", per_page=1)
            if isinstance(repo, list):
                return "comment_deleted"
        raise
    names, digest = _request(comment["body"])
    author = str(_positive(comment["user"]["id"]))
    if (
        comment["id"] != comment_id
        or author != data["sender_id"]
        or author not in source["senders"]
        or digest != data["request_hash"]
        or names != data["mentions"]
    ):
        return "comment_changed"
    if not names:
        return "no_direct_request"
    return None


def _check_ci(source, data):
    repo = data["repository"]
    number = _positive(data["pull_request"])
    pr = _read(source, repo, f"pulls/{number}")
    base = pr["base"]["repo"]
    if (
        pr["number"] != number
        or base["full_name"] != repo
        or base["id"] != data.get("repository_id", base["id"])
    ):
        return "repository_changed", []
    if pr["state"] != "open" or pr.get("merged"):
        return "pr_closed", []
    if pr["head"]["sha"] != data["head_sha"]:
        return "obsolete_head", []

    workflow = _positive(data["workflow_id"])
    result = _read(
        source,
        repo,
        f"actions/workflows/{workflow}/runs",
        head_sha=data["head_sha"],
        per_page=100,
    )
    relevant = [
        run
        for run in result["workflow_runs"]
        if any(p["number"] == number for p in run["pull_requests"])
    ]
    if not relevant or result.get("total_count", 0) > len(result["workflow_runs"]):
        raise ValueError("Incomplete provider evidence")
    current = max(
        relevant, key=lambda run: (run.get("run_number", run["id"]), run["run_attempt"])
    )
    if not any(run["id"] == data["run_id"] for run in relevant):
        raise ValueError("Run not visible yet")
    if current["id"] == data["run_id"] and current["run_attempt"] < data["attempt"]:
        raise ValueError("Attempt not visible yet")
    if current["id"] != data["run_id"] or current["run_attempt"] != data["attempt"]:
        return "obsolete_run", []
    if (
        current["head_sha"] != data["head_sha"]
        or current["workflow_id"] != workflow
        or current["status"] != "completed"
        or current["conclusion"] != data["conclusion"]
    ):
        return "run_changed", []
    if current.get("repository", {}).get("id", base["id"]) != base["id"]:
        return "repository_changed", []
    if data.get("workflow_name") and current.get("name") != data["workflow_name"]:
        return "workflow_changed", []
    data["workflow_name"] = _text(current["name"])
    return None, pr


def _pr_owners(resolver, pr):
    """Use only fresh provider evidence. A missing field is not an empty list."""
    mode = resolver["resolve"]
    if mode == "pull_request_label":
        if not isinstance(pr["labels"], list):
            raise TypeError("Missing label evidence")
        prefix, suffix = resolver["label_pattern"].casefold().split("{name}")
        names = []
        for label in pr["labels"]:
            name = _text(label["name"]).casefold()
            if name.startswith(prefix) and name.endswith(suffix):
                names.append(name[len(prefix) : len(name) - len(suffix)])
        return names
    if mode == "pull_request_author":
        return [str(_positive(pr["user"]["id"]))]
    users = pr["assignees"]
    if not isinstance(users, list):
        raise TypeError("Missing assignee evidence")
    if mode == "pull_request_owner" and not users:
        users = [pr["user"]]
    return [str(_positive(user["id"])) for user in users]


def _resolve(resolver, members, lead, pr, data):
    mode = resolver["resolve"]
    if mode == "agent":
        return {resolver["agent_id"]}, None
    if mode == "team_lead":
        return {lead}, None
    if mode == "group":
        return {
            aid for aid, a in members.items() if resolver["group"] in a["groups"]
        }, None

    owners = _pr_owners(resolver, pr) if mode in _PR_RESOLVERS else []
    targets = set()
    for aid, agent in members.items():
        identities = [
            identity
            for identity in agent["identities"]
            if identity["verified"] and identity["provider"] == "github"
        ]
        if mode == "mentioned_agents" and any(
            i["external_id"] == data["sender_id"] for i in identities
        ):
            continue
        for identity in identities:
            if mode in {"mentioned_agents", "pull_request_label"}:
                names = {name.casefold() for name in identity.get("aliases", [])}
                if "username" in identity:
                    names.add(identity["username"].casefold())
                if names.intersection(
                    owners if mode == "pull_request_label" else data["mentions"]
                ):
                    targets.add(aid)
            elif identity["external_id"] in owners:
                targets.add(aid)
    if mode in _PR_RESOLVERS:
        if len(owners) > 1 or len(targets) > 1:
            return set(), "owner_ambiguous"
        if not targets:
            return {None}, None
    return targets, None


def _ineligible(agent, config):
    if not agent:
        return "owner_unmapped"
    if agent["state"] != "enabled":
        return f"owner_{agent['state']}"
    if agent["availability"] == "busy" and "rerun" in config:
        return None  # An enabled Rerun coworker can queue another trigger.
    if agent["availability"] != "available":
        return f"owner_{agent['availability']}"
    return None


def decide(state, config, source_id, event, *, recipient_rules=None):
    """Repeat the same read-only checks at preview, admission and dispatch."""
    source = config["sources"][source_id]
    data = event["data"].copy()
    typ = event["type"]
    matched = []
    recipients = {}

    def result(decision, reason):
        return {
            "decision": decision,
            "reason": reason,
            "agent_ids": sorted(recipients) if decision in {"route", "reroute"} else [],
            "subscription_ids": sorted(rule["id"] for rule in matched),
        }

    if source["provider"] == "github":
        _repository(source, data.get("repository"))
        if event["source"] != f"urn:github:{data['repository']}" or not typ.startswith(
            "github."
        ):
            raise Error(403, "source_mismatch")
        if "sender_id" in data and data["sender_id"] not in source["senders"]:
            raise Error(403, "sender_forbidden")
    elif event["source"] != source["origin"] or typ not in event_types(
        source["provider"]
    ):
        raise Error(403, "source_mismatch")
    if typ not in event_types(source["provider"]):
        reason = data.get("ignored")
        if reason not in ("workflow_not_completed", "no_unique_pull_request"):
            reason = "unsupported_event"
        return result("ignore", reason)

    matched = [
        rule
        for rule in state["subscriptions"].values()
        if rule["enabled"]
        and rule["source_id"] == source_id
        and typ in rule["events"]
        and (not rule["repositories"] or data.get("repository") in rule["repositories"])
    ]
    if source_id == config.get("conductor", {}).get("source_id"):
        # Only the assigned owner may receive a workflow step, even if a
        # subscription is edited or a group rule overlaps the dedicated source.
        matched = [
            r
            for r in matched
            if r["recipient"]["resolve"] == "agent"
            and r["delivery"]["fallback"] == "none"
            and r["delivery"]["acknowledgement"] == "execution_started"
            and state["agents"].get(r["recipient"]["agent_id"], {}).get("external_id")
            == data.get("owner_id")
        ]
    if not matched:
        return result("unmatched", "no_subscription")
    pr = None
    try:
        if typ == CI:
            stale, pr = _check_ci(source, data)
            if stale:
                return result("ignore", stale)
            workflow = {str(data["workflow_id"]), data.get("workflow_name")}
            matched = [
                rule
                for rule in matched
                if not workflow.intersection(
                    rule["conditions"].get("exclude_workflows", [])
                )
            ]
            if not matched:
                return result("ignore", "workflow_excluded")
        elif typ == RELEASE_CLOSED and (stale := _check_release(source, data)):
            return result("ignore", stale)
        elif typ in MENTIONS and (stale := _check_comment(source, data)):
            return result("ignore", stale)
    except (httpx.HTTPError, KeyError, ValueError, TypeError, AttributeError):
        return result("blocked", "provider_unavailable")

    group = source["group"]
    members = {aid: a for aid, a in state["agents"].items() if group in a["groups"]}
    lead = next(
        (
            aid
            for aid, a in members.items()
            if a["external_id"] == config.get("leads", {}).get(group)
        ),
        None,
    )
    reasons = set()
    for rule in matched:
        policy = rule["delivery"]
        try:
            targets, diagnostic = _resolve(rule["recipient"], members, lead, pr, data)
        except (KeyError, ValueError, TypeError, AttributeError):
            return result("blocked", "provider_unavailable")
        if diagnostic:
            # Preserve the legacy resolver's lead advisory. Explicit strategies
            # require an opt-in before an ambiguous result can wake the lead.
            if (
                rule["recipient"]["resolve"] != "pull_request_owner"
                and policy["fallback"] != "team_lead"
            ):
                return result("blocked", diagnostic)
            targets = {lead}
            reasons.add(diagnostic)
        for target in targets:
            if reason := _ineligible(members.get(target), config):
                if diagnostic or policy["fallback"] == "none":
                    return result("blocked", diagnostic or reason)
                target = (
                    lead
                    if policy["fallback"] == "team_lead"
                    else policy["fallback_agent_id"]
                )
                if _ineligible(members.get(target), config):
                    return result("blocked", "fallback_unavailable")
                reasons.add(reason)
            if recipient_rules is not None:
                recipient_rules.setdefault(target, set()).add(rule["id"])
            if recipients.setdefault(target, policy) != policy:
                return result("blocked", "policy_conflict")

    if not recipients:
        return result("unmatched", "no_recipient")
    if reasons:
        return result("reroute", ",".join(sorted(reasons)))
    return result("route", "matched")
