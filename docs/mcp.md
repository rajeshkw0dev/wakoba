# Wakoba MCP contract

The [stdio server](local.md) exposes the [14-tool catalogue](../contracts/mcp/tools.json) to a fully authorized Chief with [Rerun](rerun.md) configured. Other callers discover the subset allowed by their role and runtime. The server uses the same authenticated REST operations as other clients. Streamable HTTP is a future option.

## Discovery and authority

Use `tools/list` to discover the caller's tools. The [permissions matrix](permissions.md) governs every operation. Check permission again for every call, every selected resource and every target of a transfer. Bind the caller to the authenticated principal. An agent ID in a request identifies a resource and never selects the caller's identity.

- Administrators and the chief can manage the routing registry across their workspace. Only administrators configure credentials, destination addresses and event sources, outside MCP.
- Team leads can manage subscriptions and routing state within their assigned teams. A transfer across teams requires authority over both ends.
- Operators can inspect delivery evidence and recover eligible work. Individual agents see their own records and may retry their own eligible deliveries only with explicit permission.
- Check old and proposed scopes on every change. Return scoped counts and omit inaccessible records. A trace must not expose tokens, addresses, raw comments, message transcripts or another team's private activity. Treat external text as untrusted data.

## Operations

The [OpenAPI contract](../contracts/openapi.yaml) defines the corresponding service operations. An MCP implementation may call the same application services directly. Field projections keep the responses short.

| Tool | Service operations | Use |
| --- | --- | --- |
| `router_overview` | `getHealth`, `listDestinations` | Check scoped health and discover approved destination IDs and revisions. |
| `list_agents` | `listAgents` | Inspect eligibility, runtime availability and revisions. |
| `list_event_types` | `listEventTypes` | Discover source IDs, supported event types, filters and resolvers. |
| `list_subscriptions` | `listSubscriptions` | Inspect rules before updating them. |
| `trace_event` | `listEvents`, `traceEvent` | Explain an event and follow it to its delivery and execution IDs. |
| `list_failed_deliveries` | `listDeliveries` | List failures (default) or select `state=dead_lettered` to inspect exhausted recovery. |
| `simulate_event` | `simulateEvent` | Resolve a synthetic event without dispatching it. |
| `register_agent` | `registerAgent` | Register a mapping to an approved destination. |
| `update_agent` | `updateAgent`, `pauseAgent`, `resumeAgent`, `retireAgent` | Change registry metadata or routing eligibility. |
| `set_subscription` | `createSubscription`, `updateSubscription` | Add a rule or edit an existing one, including its enabled flag. |
| `remove_subscription` | `removeSubscription` | Retire a rule while retaining its audit history. |
| `transfer_subscriptions` | `transferSubscriptions` | Transfer selected rules and optionally eligible unstarted deliveries. |
| `reconcile_agents` | `reconcileAgents` | Compare runtime and registry state for one destination. |
| `recover_delivery` | `retryDelivery`, `rerouteDelivery`, `cancelDelivery` | Reconcile receipt and source evidence before taking a single action. |

A routing pause immediately stops new dispatches through Wakoba. Stopping the agent in its own runtime is a separate operation. Report a partial result if either step fails. Resume only after rechecking the runtime. Keep eligibility and current availability separate, since a busy agent can still be eligible.

## Safe changes

1. Read the scoped resource and its revision. For a transfer use the source agent's revision. For reconciliation use the destination's revision.
2. Preview with `dry_run: true`. A preview may read current evidence but cannot reserve work, advance revisions, create deliveries or wake anyone. Stop on conflicts. A preview is neither a lock nor a permission grant.
3. Apply with `dry_run: false`, the same expected revision and a fresh idempotency key. Map `expected_revision` to a quoted `If-Match` value and `idempotency_key` to `Idempotency-Key`. Creation omits the revision.
4. After an uncertain response, retry **the identical call with the same key**. Reusing that key with changed arguments is a conflict. After a revision conflict, read the current state and preview again. An expired key alone never authorizes another execution.

Use a cursor only with its original query and principal. A null `next_cursor` ends the page sequence. For `trace_event`, use a Wakoba ledger `event_id` for a direct lookup. A repository and PR search returns scoped matches, each with the ledger ID, `source`, and provider `source_event_id`. Never silently choose a run if the search is ambiguous. Resolve the specific event first.

## Example interaction

These are [`tools/call`](https://modelcontextprotocol.io/specification/latest/server/tools) parameter objects. The transport envelope, request metadata and authentication are omitted.

### Choose a CI owner

Use `list_event_types` to discover the CI resolvers. Use `list_subscriptions` to find the existing rule and revision. Edit that rule in place because overlapping subscriptions can select different people. For example, preview this `set_subscription` call.

```json
{
  "subscription_id": "sub_ci",
  "expected_revision": 3,
  "dry_run": true,
  "idempotency_key": "preview-owner-3",
  "subscription": {
    "recipient": {"resolve": "pull_request_label", "label_pattern": "owner/{name}"},
    "delivery": {"fallback": "team_lead", "acknowledgement": "execution_started"}
  }
}
```

Apply with `dry_run` false, the same expected revision and a fresh key. Read the rule back and run `simulate_event` before enabling a new subscription. Change the entire recipient to `{"resolve":"pull_request_author"}`, `{"resolve":"pull_request_assignee"}` or the original `{"resolve":"pull_request_owner"}` to switch strategies.

The template contains exactly one `{name}` and at least one literal character. Matching covers the whole label, ignores case and uses no regular expressions. For example, `owner/ash` matches verified alias `ash`. Restrict who can edit repository labels before relying on them. Display names and unverified identities cannot grant ownership.

A missing or unmapped owner follows the delivery fallback. Multiple matching labels or assignees under an explicit strategy block assignment and only send a diagnostic when `team_lead` is selected. Missing provider evidence blocks routing for retry. Each evaluation reads the live PR, including before dispatch.

### Explain a missed CI handoff

```json
{
  "name": "trace_event",
  "arguments": {
    "repository": "example/widgets",
    "pull_request": 42,
    "event_type": "github.ci.completed"
  }
}
```

An example of successful `structuredContent` follows. The trace succeeded even though the delivery failed.

```json
{
  "items": [
    {
      "event_id": "evt_42",
      "source_id": "src_github",
      "subscription_revisions": {"sub_ci": 7},
      "source": "urn:github:example/widgets",
      "source_event_id": "ci:701:1",
      "event_type": "github.ci.completed",
      "decision": "route",
      "reason": "current_owner",
      "deliveries": [
        {
          "id": "del_42",
          "agent_id": "agt_maker",
          "state": "failed",
          "attempts": 1,
          "execution_id": null,
          "reason": "owner_disabled",
          "revision": 3
        }
      ]
    }
  ],
  "next_cursor": null
}
```

### Preview a handoff to the configured lead

```json
{
  "name": "recover_delivery",
  "arguments": {
    "delivery_id": "del_42",
    "action": "reroute",
    "agent_id": "agt_lead",
    "reason": "The original owner is paused",
    "expected_revision": 3,
    "dry_run": true,
    "idempotency_key": "preview-del-42-3"
  }
}
```

```json
{
  "dry_run": true,
  "resource_id": "del_42",
  "revision": 3,
  "affected": 1,
  "conflicts": [],
  "warnings": []
}
```

A missing execution ID alone does not prove that no work started. Before rerouting, verify the original dispatch cannot start, the PR remains open at the same head, and the target is authorized. Preserve the prior delivery record and link a successor. If the evidence is uncertain, surface the conflict and stop.

### Pause a single rule

```json
{
  "name": "set_subscription",
  "arguments": {
    "subscription_id": "sub_ci",
    "subscription": { "enabled": false },
    "expected_revision": 7,
    "dry_run": true,
    "idempotency_key": "preview-pause-ci-7"
  }
}
```

## Results and errors

Return successful results in `structuredContent` matching the tool's `outputSchema`. Include a serialized JSON text block for older clients. A successful write describes the configuration or delivery change. It does not certify that an agent ran.

An unknown tool or malformed protocol request uses an MCP protocol error. For a rejected operation, return `isError: true` with a safe text explanation, a stable service error code and a suggested next step. Do not include sensitive inputs or impersonate success by returning a fabricated output object. Tool annotations are hints only and cannot grant permissions.
