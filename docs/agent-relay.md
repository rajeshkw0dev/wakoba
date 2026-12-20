# Agent Relay destination evaluation

**Decision for v0.5 — defer.** This is a review of published interfaces. No live workspace was contacted. The draft [OpenAPI](../contracts/openapi.yaml) reserves `agent_relay`, but the local service offers no Relay destination or dependency. Reject all four acknowledgement modes for this adapter, including `http_accepted`. Use a [direct HTTP receiver](recovery.md#receiver-agreement) for local delivery. A Relay endpoint cannot stand in for that receiver.

## What can be confirmed

The [Relaycast v1 API](https://agentrelay.com/docs/relaycast-api) supports agent-token DMs via `POST /v1/dm`. The recipient is addressed by name. A future adapter would need to verify both workspace and recipient before sending. A channel post can reach other readers and is unsuitable for a targeted wake.

| Wakoba mode | Evidence available from Relay | Gap |
| --- | --- | --- |
| `http_accepted` | A successful HTTP response with a positive API result can establish acceptance by Relay. | Even a queue-only route needs protection against stale wakes. The documented send contract gives no guarantee that the recipient enforces Wakoba's `expires_at`. |
| `destination_received` | A matching recipient's `delivered` state confirms software acceptance. `consumed` records acknowledgement. | Correlation depends on retaining the returned message ID. A lost response can leave the sender without it. |
| `execution_started` | A read marker, acknowledgement or reserved action invocation ID can precede execution. | Require a correlated runtime run ID and verified start time. |
| `execution_completed` | A reply or action result can carry application data. | Require authenticated evidence of the same run's start, terminal state and finish time. |

The [self-hosted MCP receipt guide](https://agentrelay.com/docs/self-hosting/messaging) documents Relay Control 0.5.24 with Relaycast 12.10.0 and the corresponding migrations. After `send_relay_message`, the same sender can query `get_relay_message_status` by `message_id`. Inspect the intended recipient's state. A queued send, empty list or unavailable confirmation leaves receipt unresolved. Do not assume the standalone engine exposes these MCP tools.

## Recovery and retention

Relaycast documents `Idempotency-Key` for message creation. Deduplicating a post does not ensure one runtime start. Reconnecting nodes can fetch pending work with `GET /v1/deliveries` and acknowledge, defer or fail each delivery. This replays unacknowledged work to a recipient. It does not give the sender a history of completed runs. The observer socket is read-only.

The cited guides give no guaranteed common retention window for idempotency keys, queued messages and outgoing receipts. They also do not document sender lookup by Wakoba delivery ID after a lost response. Do not infer retention from searchable history. Confirm storage, deletion and backup policies for the chosen deployment. The [self-hosting guide](https://agentrelay.com/docs/self-hosting/agents/overview) identifies retention controls and hard deletion as enterprise features.

Reconsider when a pinned integration demonstrates durable correlation across restart, duplicate suppression through the full replay window and refusal of late starts. Test [A03 and A19–A21](../tests/scenarios/README.md) with synthetic inputs. A lost acknowledgement must lead to lookup or a single unresolved incident at the 15-minute deadline. Never resend or reassign solely because confirmation is missing. Enable only the levels the receiver proves.

## Network and privacy

- Hosted REST requires outbound HTTPS to the selected Relaycast service. Realtime nodes also need an outbound secure WebSocket to `/v1/node/ws`. A REST sender needs no public callback. Self-hosted remote MCP uses HTTPS and workspace-scoped authorization with `relay:mcp`.
- The standalone Node and SQLite engine documents `http://localhost:8787/v1`. Running locally changes where messages are stored. It does not provide runtime evidence. Keep Wakoba's loopback restriction. Never accept event-supplied URLs, follow redirects to other targets or open general private-network access. Any future exception must follow the [outbound policy](permissions.md) for one administrator-approved service.
- Hosted delivery sends content outside the local trust boundary. Workspace audit interfaces can expose DMs. Use synthetic data for evaluation and minimize payloads to opaque references. Keep bearer credentials separate from messages and redact authorization headers, WebSocket query tokens and message bodies from logs.
