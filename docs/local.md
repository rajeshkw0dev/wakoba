# Run Wakoba locally

Use Python 3.12 and uv from the root of the checkout. One process owns one workspace and one SQLite file. This example uses a disposable runtime on loopback. It needs no external accounts or model credentials.

## Quickstart

In one shell with ports 8000 and 8899 available, run the following commands. The subshell stops only the two processes it started. The synthetic ledger stays in the printed temporary directory for inspection.

```sh
uv sync --locked --python 3.12
(
  set -eu
  umask 077
  export WAKOBA_CONFIG=examples/local/config.json
  export WAKOBA_DB="$(mktemp -d)/wakoba.db"
  echo "$WAKOBA_DB"
  export WAKOBA_TOKEN="$(.venv/bin/python -c 'import secrets; print(secrets.token_hex())')"
  export WAKOBA_INPUT_TOKEN="$(.venv/bin/python -c 'import secrets; print(secrets.token_hex())')"
  export WAKOBA_RECEIVER_TOKEN="$(.venv/bin/python -c 'import secrets; print(secrets.token_hex())')"
  .venv/bin/python examples/local/receiver.py &
  receiver=$!
  .venv/bin/uvicorn wakoba.app:factory --factory --host 127.0.0.1 --port 8000 &
  router=$!
  trap 'kill "$router" "$receiver" 2>/dev/null || true' EXIT
  .venv/bin/python examples/local/demo.py
)
```

The demo registers Ash, enables a rule, simulates an event and submits it twice. Look for one simulated start and a trace containing revision 1 of the rule, one delivery, its receipt and execution ID. The receiver remembers delivery IDs only for the life of its process.

## Reproduce the signed GitHub path

```sh
uv run --locked pytest -q -s tests/test_service.py::test_ci_walkthrough
uv run --locked pytest -q
```

The walkthrough signs a workflow completion, stubs the GitHub reads and uses a real local HTTP receiver. It checks that a preview proposes the lead, a stale head produces zero sends, and two matching subscriptions plus redelivery produce one Ash start. It edits a rule and checks the original revisions. The printed JSON includes the decision, receipt, execution and independently counted starts.

## Configure a GitHub source

Copy [the local configuration](../examples/local/config.json) outside the checkout. Add the following source under `sources` and add `src_github` to the appropriate actor's source list. Set the referenced environment variables in the service process. Use a distinct webhook signing secret and a read-only GitHub token with access to pull requests, Actions and issue comments. Restrict ingress to specific hook paths behind TLS. Keep management local.

```json
{
  "src_github": {
    "provider": "github",
    "repositories": ["example/widgets"],
    "group": "engineering",
    "senders": ["123"],
    "secret_env": "GITHUB_WEBHOOK_SECRET",
    "token_env": "GITHUB_READ_TOKEN"
  }
}
```

Verify the provider account ID, username and aliases independently. For example, the `identities` field for a synthetic installation could contain the following mapping.

```json
{
  "runtime_ash": [
    {"provider":"github","external_id":"10001","username":"example-ash","aliases":["ash"],"verified":true}
  ]
}
```

Start the service with a fresh database. Register an enabled agent through `POST /api/v1/agents` with name Ash, external_id runtime_ash, destination_id dst_runtime and groups ["engineering"]. Omit identities to import approved bindings. The server removes verification on startup if the proof disappears. Use an agent PATCH to adopt new proofs. Map each team to its lead's runtime ID in `leads`. Only administrators grant group membership freely. For other managers, configure `memberships` as a map from runtime IDs to permitted groups. Keep source IDs, runtime IDs and group assignments stable across restarts. Never repurpose an existing ID for another tenant.

Create [the CI rule](../examples/github-engineering-team/subscription.json) through `POST /api/v1/subscriptions`. For direct requests use events `github.mention.created` and `github.mention.updated`, recipient `{"resolve":"mentioned_agents"}` and empty conditions. Explicitly enable rules when ready. Send GitHub workflow_run and issue_comment webhooks to `/hooks/github/src_github`.

- Only leading addresses like `@ash @bo please review` qualify. The receiver gets the comment ID and request hash. Retrieve and verify the current text separately before acting on untrusted content.
- CI requires one associated PR. The default owner resolver uses the sole assignee, then the author if unassigned. Multiple assignees produce one advisory for the configured lead. Chief can [select an explicit ownership rule](mcp.md#choose-a-ci-owner) per subscription. Treat `owner_ambiguous` as a diagnostic. GitHub lookup failures or incomplete evidence block delivery.
- [Grafana sources](grafana.md) accept authenticated default webhooks and track firing and resolution phases independently.
- Generic sources accept only `generic.event` with the configured origin and a separate bearer token at `/hooks/generic/{source_id}`. Use opaque identifiers and never include secrets. The database retains normalized events including generic data. The trace omits generic data and raw GitHub comment text.

## Management and evidence

Use bearer credentials for each actor. Assign role admin, chief, operator, lead (requires groups), or agent (requires agent_id for self access). Supply `Idempotency-Key` for writes and quoted `If-Match` revisions for changes. A preview uses `?dry_run=true` with a separate key. See [REST](../contracts/openapi.yaml) for field shapes. The runtime supports agent registration, edits and lifecycle state, subscription CRUD and validation, source and destination discovery, event types, capabilities, simulation, event lists, traces, deliveries, execution lookup and administrative audit. Configure sources and destinations at startup.

For MCP, run `.venv/bin/python -m wakoba.mcp` from this directory with only the caller's WAKOBA_TOKEN and optional WAKOBA_URL (default http://127.0.0.1:8000). Discover tools with tools/list. Readers can list agents, subscriptions, failed deliveries and event types, simulate and trace. Writers also get register_agent, update_agent, set_subscription, remove_subscription and transfer_subscriptions. Authorized operators can use recover_delivery. Use [the MCP schemas](../contracts/mcp/tools.json) for arguments. All readers can use `router_overview`. With [Rerun](rerun.md) configured, administrators and chiefs can also use `reconcile_agents`.

A new webhook returns 202 and a receipt_id equal to the ledger event ID. A repeat returns 200 with the same ID. Read `GET /api/v1/events/{id}/trace` after evaluation. Pending evaluation returns 503. Inspect `GET /api/v1/executions/{id}` for start evidence.

The service POSTs delivery_id, external_id, event and reason as JSON to the configured loopback receiver using its own bearer token and the delivery ID as Idempotency-Key. A 2xx response records HTTP acceptance. Echo delivery_id with a stable receipt_id for destination receipt. Also return runtime_run_id and an RFC 3339 started_at timestamp for confirmed execution. By default the maximum acknowledgement is execution_started. Enable completion evidence only with a compatible runtime. The destination must honor duplicate IDs.

## Recovery and limits

See [delivery recovery](recovery.md) for receiver lookup, optional Outpost configuration, retry ownership, manual controls and upgrade limits. Use isolated traffic. Protect the database and retire test files after use. This preview has no production retention policy or automatic cleanup.

### Release closeouts

Subscribe the engineering lead to `github.release.closed` using the
[release subscription example](../examples/github-engineering-team/release-close-subscription.json).
Replace the source and repository with the actual release-tracker source. Enable the
GitHub **Issues** webhook event on that source. Wakoba accepts signed closes of
versioned release trackers from the configured senders, rechecks the matching
closure before delivery, and uses one delivery identity for the same close.
Test the subscription before enabling it.

The delivered event identifies the GitHub repository, issue and closure time.
The lead should resume only work explicitly waiting on that tracker and recheck
each PR's current merge eligibility. Release close events grant no merge or
deployment permissions.
