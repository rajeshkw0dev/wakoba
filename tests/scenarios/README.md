# Routing acceptance scenarios

See the [v0.4 synthetic verification report](../../docs/pilot.md) for automated coverage and outstanding operator sign-off. Each case starts from a clean synthetic workspace unless the case specifies earlier state. No live credentials, real repositories or model invocations are required.

## Shared fixture

Use repository `example/widgets`, open PR 42 at head H2, primary workflow run 900 attempt 2, owner Ash, teammate Bo and team lead Sam. All three agents have verified identities and distinct runtime IDs. Ash and Bo fall back to Sam. The source trusts one synthetic sender. The destination reports execution starts and supports idempotent delivery IDs and lookup.

Observe the normalized decision, recipients, transport attempts, destination receipts, execution IDs, escalations and audit entries. Count actual starts at the simulated runtime, independently of the router. Control the clock and inject failures at the specified boundary. For every scenario, assert that traces contain no secrets and no unintended recipient starts.

## Identity and lifecycle

| ID | Input or fault | Required outcome |
| --- | --- | --- |
| A01 | A trusted sender explicitly mentions Ash. | One delivery to Ash and one matching execution start. |
| A02 | A comment intentionally addresses Ash, Bo and Ash again. | Exactly two deliveries and two starts, one per distinct agent. |
| A03 | Redeliver A01 concurrently, then repeat it under a new request ID after completion. | The same logical action and original delivery are traceable. Exactly one start in total. |
| A04 | Edit a queued mention from Ash to Bo. Then change only delivery metadata. | The old revision cannot start. Bo starts exactly once. Metadata changes produce no new work. |
| A05 | Delete the comment before the queued send. | Confirm deletion at the provider, supersede the delivery and record zero sends. |
| A06 | Retire a reviewer, transfer review routing to Sam and submit a fresh review request. | Only Sam receives the request. The retired identity has zero active routes or starts. |
| A07 | Disable Ash in the runtime while the router still shows Ash enabled. Deliver a current build. | No Ash start. After verified non-start, one fallback to Sam with the unavailable-owner reason. |
| A08 | Pause Ash with a pending build, merge the PR and resume Ash. | Revalidation suppresses the obsolete build. No delayed start or fallback. |
| A09 | Rename Ash while retaining the same runtime identity and a verified alias. | The existing subscription still resolves to the same ID. One mention produces one start. |

## GitHub policy

| ID | Input or fault | Required outcome |
| --- | --- | --- |
| A10 | Deliver queued and in-progress workflow notifications. | Both decisions explain suppression. No delivery or model start. |
| A11 | Complete run 900 attempt 2 for H2. Two subscriptions match Ash. | One delivery and one start for Ash. The REST and MCP traces show both matching IDs and their original revisions after a rule edit. |
| A12 | Complete a run for H1, then report attempt 1 for H2 after attempt 2 is current. | Both events are superseded. Neither wakes an agent. |
| A13 | Merge the PR after routing but before the first send. | The final freshness check supersedes the delivery with zero starts. |
| A14 | Reassign the PR from Ash to Bo before dispatch. | Record the change in ownership. Only Bo starts, exactly once. |
| A15 | Two verified owner mappings conflict. | No guessed maker assignment. One ownership diagnostic reaches Sam. |
| A16 | An alert or notification workflow completes and generates another event. | Exclusion rules suppress the recursive wake. No new incident or start. |

## Recovery and control

| ID | Input or fault | Required outcome |
| --- | --- | --- |
| A17 | Stop the router after persisting a queued delivery and before sending. Restart twice. | Reclaim the original delivery. Exactly one start across both restarts. |
| A18 | Restart the destination after it persisted the receipt and started the run. | Lookup returns the original execution. No new send or start. |
| A19 | Return HTTP 202 and a reserved run ID without start evidence. | The route remains unconfirmed. At deadline surface one diagnostic and no blind resend. |
| A20 | Drop the acknowledgement after a successful start. Delay lookup, then return the original receipt. | The trace reconciles to one execution ID. No fallback assignment or second start. |
| A21 | Return a retryable failure with confirmed non-acceptance on every send. Disable fallback. | With an immediate first send and default delays, four sends including the initial attempt, one dead letter and one escalation. Advancing the clock again creates no new work. |
| A22 | Resolve an externally introduced fallback cycle between unavailable Ash and Bo. | Stop before revisiting Ash and report the cycle once. No repeated recipient or recursive escalation. |
| A23 | Pause the matching subscription between enqueue and first send. | Record the new revision and suppress the pending send. No agent starts. |
| A24 | Tamper with a signed payload before submission. | Reject authentication. Also reject an authentic generic submission claiming a GitHub or router event, and a GitHub event outside its source allowlist. No delivery or execution is created. |
| A25 | An agent attempts to transfer a teammate's subscriptions through MCP without authority. | Deny the mutation, record the actor and outcome, and preserve every original revision. |
| A26 | Simulate a current build for paused Ash. | Explain the proposed fallback to Sam. Create no live delivery, send, wake or consumed deduplication key. Refuse an unauthorized source ID, even with a valid-looking event URI. The real event still delivers once. |
| A27 | An authorized lead transfers Ash's subscriptions and eligible queued work to Bo, then repeats the same request. | One effective transfer. Only Bo starts the pending item. An already-running Ash execution remains untouched. |
| A28 | Stop router, transport and destination with one queued event, one accepted event and one completed event. Restore them in reverse order. | Reconcile persisted evidence. Resume the queued delivery once, follow the accepted receipt without resending and leave the completed execution untouched. |

See the [lifecycle contract](../../docs/event-lifecycle.md) for evidence requirements and the [architecture decisions](../../docs/architecture.md) for ownership boundaries.
