# Wakoba

**Wake the right agent. Once.**

Wakoba is a self-hosted event router for AI agents. It answers three questions about an incoming event. Does anyone need to act? Who owns the work now? Did their runtime actually start it?

**v0.5 local preview.** [Run the quickstart](docs/quickstart.md) to send a synthetic event twice and observe one runtime start. This checkout includes a SQLite service, GitHub, [Grafana](docs/grafana.md) and generic ingress, a loopback HTTP receiver and a scoped MCP adapter. See [restart recovery and optional Outpost delivery](docs/recovery.md).

Adopting Wakoba alongside another router? Start with the [shadow migration checklist](docs/migration.md) and [disposable comparison report](docs/pilot.md).

## Why Wakoba

Imagine a pull request gets a green CI result. GitHub sends the result twice. The assigned engineer has been paused, a team lead is available, and a newer commit might already be building.

Wakoba checks the current head and owner before waking anyone. An obsolete result ends with a recorded reason. A current result goes to the eligible owner or a configured fallback. If the runtime accepts the request but the connection drops, Wakoba checks the original receipt where supported and records uncertainty when it cannot prove the outcome.

“Once” is the design goal for an effective action. It requires a destination that honors stable delivery IDs and exposes evidence. When the outcome is ambiguous, Wakoba must show that uncertainty.

[Walk through the example](examples/github-engineering-team/README.md) · [Read the failure scenarios](tests/scenarios/README.md)

## Review the proposal

| Question | Where to look |
| --- | --- |
| What runs on my machine? | [Architecture and decisions](docs/architecture.md) |
| Who gets woken? | [Routing policies](docs/routing-policies.md) |
| What counts as delivery? | [Lifecycle and recovery](docs/event-lifecycle.md) |
| What can a lead or agent change? | [Permissions](docs/permissions.md) |
| How can a workflow dispatch a task? | [Optional Conductor adapter](docs/conductor.md) |
| How would I integrate it? | [OpenAPI](contracts/openapi.yaml) · [Schemas and examples](contracts/README.md) |
| How would an assistant operate it? | [MCP guide](docs/mcp.md) · [Tool definitions](contracts/mcp/tools.json) |

The local preview runs as one service with SQLite and direct HTTP delivery. Outpost is an optional transport. The [Rerun adapter](docs/rerun.md) targets v0.40.1 on loopback. The [compatibility matrix](docs/compatibility.md) explains supported integrations and the [Agent Relay deferral](docs/agent-relay.md). Wakoba does not require a language model to make routing decisions. Agent conversations, task execution, code review and release decisions stay with their existing systems.

## Proposed milestones

- **0.0 — Contracts.** Agree on event identity, routing, permissions, delivery evidence and failure cases.
- **0.1 — Core.** GitHub and generic input, agent registry, subscriptions, HTTP delivery, REST and MCP. Start with simulation and a disposable destination.
- **0.2 — Recovery.** Exercise restart recovery, bounded retries, fallbacks and optional Outpost transport.
- **0.3–0.4 — Runtime integration.** Validate Rerun receipts and lifecycle reconciliation in shadow mode before a gradual cutover.
- **0.5 — Independent installs.** Verify standalone operation, support Grafana and evaluate Agent Relay.

These are planning targets. A proposed endpoint or scenario is not a claim that it works today.

[Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Apache License 2.0](LICENSE)
