# Rerun on loopback

Wakoba v0.3 targets the private [Rerun v0.40.1 engine routes](https://github.com/rerun-build/rerun/tree/v0.40.1/apps/engine/src/http/routes). Other versions and hosted Hub URLs are unverified. Use a disposable workspace, one Wakoba process and a fresh database. This adapter calls the engine directly. Outpost forwarding and Rerun mode cannot share a configuration.

## Connect a workspace

1. Bind the engine to loopback and configure its own `RERUN_API_KEY`. Create a POST trigger called `wake` on each participating coworker. Set its delivery header to `X-Wakoba-Delivery`. Use a dedicated token per trigger. Additional provider signature checks on the engine trigger are unsupported. Keep authentication on the original source webhook.
2. Start with the [local config](../examples/local/config.json). Replace its receiver fields and add the following settings. Substitute the engine's port and immutable coworker IDs. The environment variable names below are examples. Keep the actual values in the service environment only.

```json
{
  "receiver": "http://127.0.0.1:8999",
  "receiver_token_env": "WAKOBA_ENGINE_KEY",
  "rerun": {
    "slug": "wake",
    "token_envs": {
      "demo1": "WAKOBA_FIRST_TRIGGER",
      "demo2": "WAKOBA_SECOND_TRIGGER"
    }
  }
}
```

3. Set `WAKOBA_ENGINE_KEY` to the engine API key. Use separate management and ingress credentials. Configure memberships and any verified provider identities against the same runtime IDs. Start the [service and MCP client](local.md). Only the service needs engine credentials.
4. Register each approved ID with `register_agent`. Availability begins as `unknown`. Reconcile before enabling subscriptions and after external changes. A missing ID becomes unknown. A disabled coworker is offline. A busy coworker can queue a trigger. A rename updates the display name while retaining identity proofs and subscriptions. For a replacement, register a new ID, transfer bindings and retire the old one. Missing rows never delete or automatically replace a coworker.

## Chief walkthrough

The [executable walkthrough](../tests/test_chief.py) uses a disposable ledger and synthetic reviewers.

1. Discover sources with `list_event_types`, then read `router_overview` for the destination ID and revision. Preview `reconcile_agents` with those values, `dry_run: true` and a unique idempotency key. Apply with a fresh key and the original revision.
2. Use `list_agents` and `list_subscriptions` to confirm both IDs, the current review rule and the source agent revision. Preview `transfer_subscriptions` with the following arguments, substituting the returned IDs and revision.

```json
{
  "from_agent_id": "agt_ash",
  "to_agent_id": "agt_bo",
  "expected_revision": 2,
  "include_unstarted_deliveries": true,
  "reason": "Replace reviewer",
  "dry_run": true,
  "idempotency_key": "preview-review-transfer"
}
```

3. Check the affected count and conflicts. Without a subscription selection the transfer covers all fixed bindings. Apply with `dry_run: false` and key `apply-review-transfer`. Repeat that exact request on a lost response. The recorded result is replayed. Retire the former reviewer using its current revision.
4. Send a fresh signed event or authenticated generic request. Pass the ingress receipt ID to `trace_event` as `event_id`. Follow its execution ID with `GET /api/v1/executions/{id}` for the runtime run ID and start timestamp.

## Pause and evidence

By default pause changes routing only. Resume reads fresh runtime eligibility. To couple pause and resume to the engine's enabled flag, an administrator can set `"runtime_control": true` on an admin or Chief principal in the service config. This grants that principal control of all configured coworkers. Wakoba saves a routing pause before PATCH. If the result is uncertain, the mutation returns a warning, scoped health degrades and the audit records the partial update. Reconcile and inspect the current revision before retrying with a fresh key. Reconciliation never lifts an administrative pause. Retirement is local and permanent. These operations do not cancel running work.

Each send checks trigger configuration and current enablement. A confirmed disabled owner can fall back before transmission. A failed preflight read can retry safely. After fire, HTTP acceptance or a reserved ID alone cannot establish execution. A matching authenticated run must include the coworker ID, run ID, trigger slug and valid start timestamp. Use `execution_started` or enable `completion_evidence` and request `execution_completed` for terminal evidence.

The engine has no lookup by delivery ID after a lost fire response. Held or duplicate responses without a run ID also leave the outcome uncertain. Wakoba retains the delivery, raises an incident at the deadline and refuses a blind resend or transfer. A local timeout cannot establish cancellation or expiry. This version has no proof of cancellation before start for accepted Rerun triggers, so automatic reassignment of accepted work stays disabled. A cancelled run with a start is recorded as failed execution. Generic receivers with delivery lookup can recover a lost acknowledgement (A20).

## Verification evidence

- A disposable v0.40.1 engine with its bundled scripted provider and a synthetic coworker named Demo rejected delivery while disabled. After enablement, the authenticated run showed a start at `2026-12-20T10:28:47.471Z` and completion at `10:28:47.514Z`. Repeating the delivery returned no new run ID.
- The synthetic REST and MCP tests transfer the reviewer from Ash to Bo once, then retire Ash. In a separate CI test Ash is disabled after reconciliation. Only Sam starts, at fixture time `2026-01-21T08:31:00Z`. An obsolete completion creates zero deliveries. A failed PATCH keeps routing paused.
- Run `uv run --locked pytest -q` to repeat the isolated contract and integration suite. The tests simulate engine responses and require no Rerun installation. The disposable engine smoke check above was separate.
