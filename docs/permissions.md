# Permissions and trust boundaries

Proposed roles apply to the authenticated caller across REST, MCP and future CLI clients. A runtime agent ID is a destination, not an authentication credential. Never accept a role, team, identity proof or destination URL from event text.

| Capability | Admin | Chief | Lead | Operator | Agent |
| --- | --- | --- | --- | --- | --- |
| Read agents and subscriptions | All | All | Team | All | Self |
| View traces and failures | All | All | Team | All | Self |
| Simulate approved rules | All | All | Team | All | Self |
| Register and update agents | All | All | Team | No | No |
| Pause or resume routing | All | All | Team | No | No |
| Retire agent | All | All | No | No | No |
| Manage and transfer subscriptions | All | All | Team | No | No |
| Reconcile runtime registry | All | All | No | No | No |
| Retry eligible delivery | All | All | Team | All | Self |
| Cancel or reroute unstarted work | All | All | Team | All | No |
| Configure sources, destinations, group bindings and access | Yes | No | No | No | No |
| Read redacted audit history | All | Operational | Team | Operational | No |

“All” means the caller's own workspace. An operator may reroute only to a previously authorized fallback. Team transfers require both ends and the entire affected scope to belong to that team. Self-service retry means revalidating an existing failed delivery for that same agent. Nobody can turn a retry into a new arbitrary message. Never expose a credential value through a read operation.

## Enforce at the operation boundary

- Bind a private management session to a verified principal and scoped permissions. Filter lists, counts, traces, tool discovery and errors consistently. An omitted filter does not grant wider access.
- Recheck every write even when the caller previously simulated it. Enforce expected revisions and idempotency. Reject mixed-scope batches as a unit. Audit principal, operation, scope, revision, time, decision and affected IDs.
- Register against approved destination references only. Bindings start unverified. Only trusted provider or runtime evidence can set verification. Route eligibility never grants runtime access, credentials or permission to change code.
- Keep ingestion separate from administration. Verify the source signature over the original bytes, enforce size and replay limits, and reject untrusted input before durable dispatch. Store only the data needed for routing and recovery.
- Restrict outbound targets to administrator-approved endpoints. Validate resolved addresses at connection time, bind any private-network exception to the named service and reject unapproved redirects. Avoid general-purpose fetch tools.
- Expose minimal health information outside the management boundary. Protect metrics, traces, source content and audit records. Apply retention limits to sensitive payloads separately from deduplication records.

## Coordinating a pause

Chief can suspend routing without permission to stop an agent process. When both changes are requested, suspend Wakoba delivery first, then ask the runtime through its own authorized control. Report each outcome independently. If the runtime update fails, retain the routing pause and surface the partial result. Resume only after checking runtime eligibility and revalidating outstanding work. Never terminate an active run as a side effect of a routing change.
