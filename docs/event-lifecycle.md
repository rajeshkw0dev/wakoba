# Event, delivery and execution lifecycle

**Proposed contract.** One incoming event can produce no delivery, one delivery, or several deliveries for distinct recipients. Each delivery can have several transport attempts. A destination receipt may exist before any agent starts.

## 1. Identify the action

Keep three identities separate.

- **Incoming event.** Within one workspace and configured source, use the envelope source and event ID to recognize a provider redelivery. Keep provider request IDs for correlation. A conflicting payload under the same immutable identity must be investigated before dispatch.
- **Logical action.** Derive a stable key from the source scope, event family, work item and meaningful transition. A CI completion uses the repository, workflow run and attempt. A mention uses the repository, comment identity and actionable revision. Changes to incidental timestamps do not create new work.
- **Delivery.** Resolve and deduplicate recipients for the action. Assign each intended recipient a stable delivery ID and preserve it across retries. A handoff to a different recipient creates a linked successor after the prior delivery is proven unstarted and closed to new starts.

Keep shadow and live processing in distinct namespaces. A policy edit, network retry or process restart cannot create a new action by itself. Retain lightweight deduplication records long enough to cover the supported replay window, even after discarding raw payloads.

## 2. Decide whether work is needed

After authentication and durable recording, evaluate subscriptions and the current source state. Record why a duplicate, ignored, superseded or unmatched event produced no delivery. An unavailable provider is different from confirmed obsolescence. Defer the decision within a bounded budget if freshness cannot be established.

Before any new send, retry or transfer, verify the work is still actionable and the recipient is still eligible. Compare the current PR head and workflow attempt, or re-read the exact comment and check its revision. Reconcile an existing receipt first. A later edit or closure cannot undo a start that already occurred.

## 3. Record delivery evidence

The delivery state is the strongest confirmed outcome. Observations can skip intermediate states. Preserve attempt history, timestamps, reason codes and linked evidence rather than relying on a single status string.

| Delivery state | Evidence |
| --- | --- |
| `queued` | A durable dispatch intent exists. |
| `sent` | A transport attempt was made. Its outcome may still be unknown. |
| `accepted` | A positive transport response or destination receipt exists. Record which one. |
| `started` | The runtime reports a matching execution ID and start evidence. |
| `completed` | The runtime confirms that execution finished successfully. |
| `failed` | An explicit failure is recorded with a reason and retry disposition. |
| `cancelled` | An authorized cancellation prevented an unstarted delivery from starting. |
| `superseded` | The unstarted work is obsolete or replaced by a linked successor. |
| `expired` | The start window elapsed and no future start is possible under this delivery. |
| `dead_lettered` | Automatic recovery ended. Preserve any uncertainty about a possible start. |

### Acknowledgement requirements

| Required mode | Earliest sufficient proof |
| --- | --- |
| `http_accepted` | Successful HTTP response from the configured transport endpoint |
| `destination_received` | Correlated receipt from the ultimate destination |
| `execution_started` | Correlated runtime start or stronger execution evidence |
| `execution_completed` | Confirmed successful completion of that execution |

Validate the requested mode against destination capabilities before enabling the route. A transport's HTTP 202, a reserved run ID and an actual start are three distinct observations. A route satisfied by HTTP acceptance may never observe an execution. Preserve unknown execution fields as unknown.

A late receipt cannot move an execution backward. A late failure after a confirmed start belongs to that execution. Preserve the original start and surface the failure without automatically starting the task again. The application that owns the work decides whether to attempt a new task.

An `execution_id` references a Wakoba execution record with verified start evidence. Preserve the destination's reserved ID separately until that evidence arrives. Every started or completed delivery must have at least one attempt and an execution reference. The execution record has a null finish time while running and a confirmed finish time on termination.

The trace binds the ledger event to its configured source. Its `subscription_revisions` map preserves the version of every matching rule for the decision, including coalesced matches. Keep earlier decisions in audit history when revalidation changes the route. An unmatched event has an empty map.

## 4. Recover safely

1. **Claim once.** Persist a time-limited claim before dispatch. Reclaim abandoned work after restart. Check the claim revision before applying results so an expired worker cannot settle its successor.
2. **Resolve uncertainty.** Look up the original delivery ID if a send timed out or a receiver restarted. A positive receipt stops resends. Use a same-key retry only when the destination can safely deduplicate it or non-acceptance is established. An unavailable lookup does not prove absence.
3. **Bound retries.** The proposed defaults allow three retries after the initial send, with delays of 60, 180 and 600 seconds. Stop at the earlier of budget exhaustion or the 15-minute start deadline. Timeouts never authorize duplicate work. A destination with delayed starts must enforce expiry or confirm cancellation before rerouting.
4. **Choose one fallback.** Resolve the configured team lead, explicit agent or no fallback. Recheck the source and target first. Preserve the visited agent IDs and allow at most two fallback hops. Never send a second assignment if the original may still start.
5. **Escalate once.** When recovery is exhausted, record one incident per unresolved action and failed recipient. A diagnostic escalation reports uncertainty without assigning duplicate work. If escalation itself fails, surface one operator alert and stop. No recursive failure events.
6. **Recover on evidence.** A verified availability change, a returned receipt or an authorized recovery request can reconcile unresolved work. Revalidate before any new dispatch. Preserve terminal history and link any replacement. A stale, cancelled or completed action cannot be revived by replaying a webhook.

Recovery is driven by durable pending records, bounded timers and incoming evidence. It requires no recurring model invocation or per-agent polling routine.

## Example trace

A build completes while its owner is paused. The source still shows an open PR at the matching head. The router records the intended owner and resolves one eligible team lead before dispatch. Outpost accepts the envelope. The destination then issues a receipt with a reserved run ID. Only when the runtime supplies matching start evidence has an `execution_started` route succeeded. If the PR was already merged at the initial freshness check, the trace ends with a superseded decision and zero model calls.
