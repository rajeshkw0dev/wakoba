# Move one event family at a time

Use this procedure on a disposable workspace first. The [comparison report](pilot.md) shows how to repeat the synthetic run. A real migration needs separate authorization from the operator of both routers. Keep configuration, baseline rows, handoff records, approvals and the SQLite file private.

## 1. Bootstrap an isolated ledger

- [ ] Use a fresh database, a single Wakoba process and the same absolute database path for the service and CLI. Protect both the database and its directory. The CLI runs with local filesystem authority. There is no REST or MCP cutover operation.
- [ ] In the [service config](local.md), set `"migration": true` and configure approved sources, destination, memberships, verified identities and lead mappings. Use routing-only controls. The migration workspace rejects actors with runtime write access. Keep the previous dispatcher active while comparing.
- [ ] Prepare a manifest like this example. Its runtime ID must already have the indicated membership in the service config. Agent references in subscriptions use runtime IDs. The importer allocates the internal IDs atomically.

```json
{
  "destination_id": "demo",
  "receiver_token_env": "DEMO_ENGINE",
  "sources": {"s": {"secret_env": "DEMO_SOURCE"}},
  "agents": [{"external_id": "ash", "name": "Ash", "groups": ["eng"]}],
  "subscriptions": [{
    "name": "Pilot", "source_id": "s", "enabled": true,
    "events": ["generic.event"],
    "recipient": {"resolve": "agent", "agent_id": "ash"},
    "delivery": {"fallback": "none", "acknowledgement": "execution_started"}
  }]
}
```

For GitHub include `token_env` on the source. For Rerun add each agent's `trigger_token_env`. For Outpost add top-level `outpost_token_env`. Each variable name must match the config. Only the service resolves credentials. An identical import preserves subsequent edits. A different manifest cannot overwrite the registry.

```sh
umask 077
uv sync --locked --python 3.12
wakoba_migrate() { .venv/bin/python -m wakoba.migrate --db "$WAKOBA_DB" "$@"; }
wakoba_migrate import "$WAKOBA_CONFIG" manifest.json
```

- [ ] Start the service as in the quickstart, using the private config and imported database. Reconcile [Rerun](rerun.md) before collecting samples. Check enabled subscriptions, verified aliases, fallback eligibility and required acknowledgements. Keep the configuration fixed during the pilot. Migration mode persists in the ledger across restarts. Omitting the flag later cannot make it live.

## 2. Compare independent decisions

- [ ] Mirror authenticated inputs through the normal hooks. Each source starts in shadow for every family. Use `ci`, `mentions` (created and edited together) or `generic`. Other ignored events stay in shadow. Provider verification can read current data. Shadow produces no live jobs, escalations or receiver calls. Inspect shadow receipts with the local CLI rather than the live trace API.
- [ ] Export the previous router's decisions independently as a JSON array. Compare against `wakoba_migrate rows s generic` privately. Never use the Wakoba export itself as the baseline. Each row has this shape.

```json
[{
  "action": "af2bdbe1aa9b6ec1e2ade1d694f41fc71a831d0268e9891562113d8a62add1bf",
  "decision": "route", "reason": "matched",
  "recipients": ["ash"], "acknowledgements": {"ash": "execution_started"}
}]
```

The action is lowercase SHA-256 of the UTF-8 [logical action key](../wakoba/routing.py). Generic events use the event ID, here `sample`. CI uses `ci:{repository_id}:{run_id}:{attempt}:completed`. Mentions use `comment:{repository_id}:{comment_id}:{request_hash}`. Use runtime IDs and the final recipient set after fallback. Suppressions use an empty list and empty acknowledgement map. Keep one final decision per action. A registry revision change requires replaying the sample set. Retry transient provider errors with the same authenticated input.

## 3. Freeze and switch

- [ ] Pause upstream forwarding at a durable source checkpoint. Buffer later arrivals. Drain in-flight ingress, stop the previous dispatcher for this source and family, and reconcile its queue, retries, delayed messages, receipts and starts. Keep other families on their existing paths.
- [ ] Export a complete handoff including older actions still subject to redelivery. Mark each as `completed`, `suppressed` or demonstrably `unclaimed`. Wait for accepted, running or uncertain work to settle. The CLI checks the supplied inventory against every observed action. Only the operator can attest to the completeness of the external ledger and the old dispatcher's stop.

```json
{
  "source": "s", "family": "generic", "checkpoint": "point1",
  "previous_stopped": true,
  "actions": {"af2bdbe1aa9b6ec1e2ade1d694f41fc71a831d0268e9891562113d8a62add1bf": "unclaimed"}
}
```

```sh
wakoba_migrate plan s generic baseline.json handoff.json
```

- [ ] Require a nonempty sample, zero differences, zero blockers and independent evidence of zero shadow wakes. Resolve each discrepancy and repeat the comparison before widening. Keep the approval digest private. It binds the reviewed registry, comparison and handoff. It does not grant authorization.
- [ ] After explicit operator approval, supply that digest and store the result. Activation recomputes the plan inside the ownership transaction. Concurrent, stale and mismatched attempts fail closed.

```sh
wakoba_migrate activate s generic baseline.json handoff.json --approve "$APPROVED_DIGEST"
```

- [ ] Replay only confirmed unclaimed work through authenticated ingress and resume buffered traffic through Wakoba. Completed and suppressed action hashes remain excluded. Shadow records never automatically drain into live work. Compare destination starts, delivery IDs and outcomes before considering the next family.

## 4. Roll back

- [ ] Freeze and buffer forwarding again. Run rollback with the original activation digest.

```sh
wakoba_migrate rollback s generic --approve "$APPROVED_DIGEST"
```

- [ ] The command fences unsent work, returns ingress to shadow and preserves the ledger. Import the `retain` set as exclusions in the previous router before restarting it. Only `restore` actions are eligible for replay after source revalidation. For a partially claimed multi-recipient action, retain the whole action and reconcile missing recipients individually. Never resend an accepted or ambiguous request.
- [ ] Keep Wakoba running for receipt lookup. Check the original delivery and execution IDs, including late starts after restart. An in-flight send can finish after rollback. The report retains that claim. Repeating rollback returns the original report. A rolled-back family stays fenced in this ledger. Rehearse a fresh migration before another switch.
- [ ] Record private operator sign-off with checkpoint, comparison digest, unresolved count, independent starts, rollback evidence, role and time. Publish only anonymized aggregates with approval.
