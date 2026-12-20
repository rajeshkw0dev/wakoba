# Reading the contracts

These files describe a proposed interface. All examples use invented identifiers and omit private credentials.

| File | Meaning |
| --- | --- |
| [openapi.yaml](openapi.yaml) | OpenAPI 3.1 operations, security schemes, pagination, conflicts, previews and response shapes |
| [mcp/tools.json](mcp/tools.json) | Discoverable MCP tools with standalone input and structured output schemas |
| [schemas/agent.json](schemas/agent.json) | Registry read model and create/update inputs |
| [schemas/subscription.json](schemas/subscription.json) | Subscription read model, resolvers, filters and write inputs |
| [schemas/event.json](schemas/event.json) | Restricted structured [CloudEvents 1.0](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md) JSON profile |
| [schemas/delivery.json](schemas/delivery.json) | Delivery evidence and routing revision |

Use JSON Schema Draft 2020-12 with format checks enabled. Load OpenAPI from its file location so relative references resolve. The fragment `#/$defs/create` denotes a registration or creation body. The fragment `#/$defs/update` denotes a partial change. A server must also apply the [semantic routing rules](../docs/routing-policies.md) and [access checks](../docs/permissions.md). Schema validation alone cannot establish identity, ownership or freshness.

## Identifiers and retries

- A provider event is identified by the pair `source` and `id` inside its envelope. Wakoba assigns an opaque ledger `event_id` for trace paths and related deliveries. Provider delivery GUIDs correlate attempts.
- The subscription revision describes the rule used for a decision. A delivery's own revision guards changes to that delivery. A runtime execution ID can be reserved before an execution begins.
- Use a fresh idempotency key for each distinct management write, including applying an earlier preview. Retry a lost response with identical inputs and the original key. Authenticate and authorize every retry before returning stored results.
- Existing-resource writes require the observed revision. For example, suspending subscription revision 7 uses `If-Match: "7"`. A stale revision requires a fresh read. Read-only simulations cannot change eligibility or enqueue work.
- Only an authenticated adapter can report execution evidence. If a destination cannot prove a requested acknowledgement level, reject that route when configured.

## Reviewing a change

Start with the [worked example](../examples/github-engineering-team/README.md). Validate the documents against their corresponding schemas and the simulation against both interfaces. Check that a bad alias, an ambiguous recipient, stale evidence and an inaccessible destination cannot widen a route. Keep OpenAPI, MCP projections, examples and [acceptance cases](../tests/scenarios/README.md) in the same change. During the draft period, call out any incompatible change explicitly.
