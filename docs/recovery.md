# Delivery recovery in v0.2

Start with the [local quickstart](local.md). Keep the SQLite file on persistent storage and restart the same ASGI service with its lifespan enabled. The worker checks due records at startup and every three seconds between batches. All provider and receiver requests happen outside SQLite write transactions. No model is invoked to run recovery.

## What happens on interruption

- Admission commits the event and evaluation schedule together. Provider outages defer evaluation within a 15-minute window. A confirmed obsolete event never reaches the receiver.
- Each recipient gets one stable delivery ID. A 45-second lease and a monotonically increasing claim number fence workers. An abandoned pre-send claim can be reclaimed. Wakoba records a send attempt and switches to lookup mode **before** network I/O. A crash in that narrow window can leave a request unresolved even when the receiver saw nothing.
- Only a correlated, explicit rejection authorizes automatic direct retries. Delays are 60, 180 and 600 seconds, subject to the original 15-minute deadline. A timeout, missing receipt, HTTP error alone or lost response sends the worker to lookup. It checks the receiver every 30 seconds until sufficient evidence or deadline. A reserved run ID does not prove a start.
- Verified non-acceptance with reason `agent_unavailable` can trigger the configured fallback immediately. Exhausted direct retries may also use that fallback. Replacements inherit the original deadline, record their parent and stop before a repeated recipient or third hop. Every send rechecks current source evidence, agent eligibility and policy.
- Unresolved delivery produces a single incident in SQLite, visible through the recovery endpoint. This is the operator escalation for the local preview. There is no recursive dispatch or external paging. A confirmed execution failure preserves the original execution and never starts another.
- Keep the receiver, broker tenant and destination stable. Changing that binding stops pending work. Secret rotation alone does not change the binding. Use a new database for a different workspace. Drain v0.1 before upgrading. Its earlier rows have no durable recovery schedule and are never automatically replayed.

## Receiver agreement

The direct POST includes `delivery_id`, `external_id`, `event`, `reason` and `expires_at`. Authenticate with the configured receiver bearer token. Persist the delivery ID atomically before starting work and reject new starts after expiry. For a duplicate return the original evidence. Support authenticated GET on the receiver URL followed by `/{delivery_id}`. A missing record is ambiguous. The sample receiver stores receipts in memory and is suitable only for local tests.

A 2xx transport response meets `http_accepted`. A matching delivery ID plus receipt ID from the runtime meets `destination_received`. For `execution_started`, include the runtime ID and start time. Set `completion_evidence` to true in the local configuration only for runtimes that support terminal lookup. That enables `execution_completed`, with the same observation deadline. A confirmed finish requires a terminal state and finish time. For example,

```json
{
  "delivery_id": "del_example",
  "receipt_id": "receipt_1",
  "runtime_run_id": "run_1",
  "state": "completed",
  "started_at": "2026-01-21T08:32:00Z",
  "finished_at": "2026-01-21T08:33:00Z"
}
```

For a direct request that definitively cannot start, return a correlated rejection. Use this only when the receiver can guarantee no delayed copy can start. The optional reason below requests fallback. Omit it for a retryable rejection.

```json
{"delivery_id":"del_example","state":"rejected","accepted":false,"reason":"agent_unavailable"}
```

## Optional Outpost transport

Omit `outpost` for direct HTTP. To select a self-hosted loopback publisher add this top-level field to the local configuration and set the separate environment variable.

```json
{
  "outpost": {
    "url": "http://127.0.0.1:3333/api/v1/publish",
    "tenant_id": "demo",
    "destination_id": "runtime",
    "token_env": "WAKOBA_OUTPOST_TOKEN"
  }
}
```

Provision the tenant and destination separately. Wakoba uses the [Outpost publish API](https://hookdeck.com/docs/outpost/guides/send-webhooks-with-python-guide) with the stable ID, tenant, destination, retry eligibility and delivery payload in data. Outpost owns downstream retries. Wakoba issues one publish attempt and never falls through to a direct POST. The destination must authenticate Outpost deliveries, extract the payload, deduplicate and enforce expiry. The configured receiver URL still serves authenticated GET for final runtime evidence. Broker acceptance alone cannot establish a runtime receipt. A runtime rejection cannot rule out delayed broker copies.

## Operator procedure

1. Use `list_failed_deliveries` with state `dead_lettered` or `failed`. Inspect the event trace and `GET /api/v1/deliveries/{id}/recovery`. Times in this response are Unix seconds. A null due time means no scheduled action. The incident remains as history even after later reconciliation.
2. Use `recover_delivery` with the current delivery revision. A retry on an uncertain dead letter requests a lookup only. A manual retry after verified rejection can authorize an additional attempt before the original deadline. Cancellation and rerouting require confirmed unstarted work. Operators may reroute to a previously authorized fallback only. Agents need explicit `allow_retry` for their own retries.
3. Use `transfer_subscriptions` with the source agent revision to move fixed bindings. Include eligible pending work explicitly. Ambiguous or partially selected coalesced work blocks the transaction. A confirmed start stays with its original owner. Use a preview before applying, a new idempotency key to apply and the identical key only for a retry of that operation.

Run `uv run --locked pytest -q tests/test_recovery.py tests/test_transport.py tests/test_controls.py tests/test_service.py`. These tests use synthetic events, controlled time, a disposable HTTP receiver and a stub for the Outpost publish interface. They require no live broker or model credentials.
