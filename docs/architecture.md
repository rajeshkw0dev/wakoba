# Wakoba architecture

The [compatibility matrix](compatibility.md) lists the parts of this design shipped in the local preview.

Wakoba selects who should receive an event, records why, and follows the handoff until the destination provides the required evidence. The receiving runtime owns the agent's work. For example, Wakoba can establish that an engineer started a run for a failing build. Only the engineering workflow can determine whether the fix is correct.

## Following a build through the system

1. **Ingress.** A source adapter authenticates the original request, checks its scope and size, and normalizes the provider payload. It durably records the event before acknowledging acceptance. Authentication failures never enter the dispatch path.
2. **Decision.** The router identifies the current work item, checks freshness and applies the [routing policies](routing-policies.md). It records the decision, policy revision, intended recipients and relevant evidence. A superseded build ends here without a model call.
3. **Dispatch.** For each distinct eligible recipient, the router commits a delivery and its pending send together. A worker claims it, rechecks eligibility and sends through one configured transport. Retries reuse the delivery identity.
4. **Reconciliation.** A destination adapter translates a receipt, callback or targeted lookup into evidence. The router advances the [delivery and execution records](event-lifecycle.md), or records an unresolved failure. Operators can trace the outcome back to the source event.
5. **Administration.** Chief, a human operator or another authorized client can inspect and change routing through the same application services. Simulation uses the same decision rules with external writes and dispatch disabled.

## Boundaries

| Component | Owns | Does not decide |
| --- | --- | --- |
| Source adapter | Authenticity, stable provider IDs, event versions and freshness checks | Who receives work |
| Router | Agent mappings, subscriptions, deterministic decisions, fallback and audit | Whether a runtime may start a disabled agent |
| Transport | Moving an envelope and reporting transport results | Whether a model started |
| Destination adapter | Runtime identity mapping, receipt lookup and execution evidence | Whether a task met its business acceptance criteria |
| Agent runtime | Agent enablement, capacity, session queueing and execution | Which source events are trustworthy |

A source, destination or agent is referenced by an opaque ID. Runtime mappings are scoped to a destination. A name change preserves identity. A new runtime account with the same display name does not inherit the old account's access.

### Administrative and runtime state

An agent must be administratively enabled in Wakoba and eligible in the destination runtime. A routing pause prevents new dispatch. The runtime must enforce its own pause at start time. For already accepted work, verify cancellation or expiry before handing it to another recipient. A busy but enabled runtime may accept a queued delivery. Unknown availability requires reconciliation before dispatch when the destination requires a live eligibility check.

The destination must enforce its own enablement check at start time. A change can happen between lookup and dispatch. When runtime changes and router changes cannot be atomic, pause routing first, report partial completion, and reconcile before resuming. A subscription transfer cannot confer credentials or cancel a running execution.

### Trust boundaries

Public ingress accepts provider-authenticated deliveries only. Management and execution evidence use separately authenticated private interfaces. The server enforces [permissions](permissions.md) on every operation, including lookups and simulations. Webhook contents are untrusted data. They cannot select arbitrary network destinations, grant access, or change routing rules. Store credential references separately from event data and keep secrets and unnecessary message bodies out of traces.

## Architecture decisions

All decisions below are proposed for the first specification.

### ADR 001 — Start with one service and SQLite

Use one deployable process and a persistent database for configuration, decisions, pending sends, receipts and audit history. Atomic claims and durable uniqueness constraints protect concurrent workers and restarts. Network operations occur outside database transactions. The initial design targets a single active instance. Multi-writer deployments require a separate storage and coordination design.

### ADR 002 — Share one control plane

REST, MCP and CLI clients use one set of operations, permissions, revision checks and idempotency rules. A controller cannot bypass restrictions by switching interfaces. Changes take effect without rebuilding an image. Preserve policy revisions in traces so operators can explain a historical decision after the configuration changes.

### ADR 003 — Separate destination semantics from transport

A direct HTTP transport is sufficient for a minimal installation. An optional Outpost transport can provide durable forwarding. Select one transport for a given delivery. If Outpost owns transmission retries, Wakoba tracks its receipt and reconciles the downstream outcome. It must not run a competing direct send. Rerun and other runtime adapters translate their own acknowledgement conventions.

### ADR 004 — Use deterministic routing before invoking agents

Evaluate typed rules, verified identities and current source state without a model. A destination may have several matching subscriptions. Coalesce matches for the same action and recipient, preserving the matched rule IDs for diagnosis. Missing evidence is an explicit decision or failure, never a guessed assignment.

### ADR 005 — Make uncertainty visible

External calls can succeed while their acknowledgements are lost. Require a stable delivery key and prefer destinations that support idempotent start and lookup. If execution cannot be established safely, hold the delivery for reconciliation. The router cannot promise exactly-once execution at an arbitrary third-party endpoint.

## Adopting Wakoba alongside an existing router

1. Import approved mappings and subscriptions without copying secrets into manifests. Verify aliases, fallback paths and destination capabilities.
2. Run Wakoba in shadow mode. Compare recipient sets, suppression reasons and expected acknowledgements against the current path. Shadow decisions must never send, escalate or consume live deduplication keys.
3. Cut over one source and event family at a time. Establish a boundary in the source history, drain or reconcile outstanding deliveries, and ensure only one path can dispatch each action.
4. Compare observed starts with decisions, including duplicates, disabled agents and restarts. On rollback, stop new dispatch on Wakoba, reconcile in-flight work by stable identity and restore the prior route for unclaimed actions only.

Use the [acceptance scenarios](../tests/scenarios/README.md) to evaluate each handoff before widening the rollout.
