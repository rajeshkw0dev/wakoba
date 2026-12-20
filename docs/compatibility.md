# v0.5 compatibility and verification

A single process serves a local SQLite workspace. The [standalone install](quickstart.md) uses only direct HTTP, a generic input and stdio MCP. Additional sources and receivers require explicit configuration. Discover enabled transports using `GET /api/v1/capabilities`, configured destinations using `router_overview` and available rules using `list_event_types`.

| Integration | Decision | Verification and limits |
|---|---|---|
| Generic CloudEvents and direct HTTP | Default | The [standalone verifier](../examples/standalone/verify.py) checks one synthetic runtime start and correlates the execution after redelivery. |
| GitHub | Supported input | Signed fixtures exercise CI ownership, freshness, mentions and duplicate suppression. See [source setup](local.md). |
| [Grafana v1](grafana.md) | Optional input | Authenticated synthetic webhooks through a loopback receiver. Direct and shadow routing supported. No live Grafana tenant required. |
| [Outpost](recovery.md) | Optional transport | Publish acceptance alone cannot prove runtime execution. Requires a receipt lookup endpoint. |
| [Rerun](rerun.md) | Optional destination | Targets the documented v0.40.1 engine on loopback. Configure separately from Outpost. |
| [Agent Relay](agent-relay.md) | Deferred | No adapter is advertised. Delivery lookup after response loss, expiry and runtime evidence need a supported contract. |
| MCP | Local stdio | The verifier launches a separate MCP process and checks scoped discovery and an overview read. |

## Verification scope

[Installation evidence and platform commands](quickstart.md#install-evidence) distinguish native execution from wheel availability. The standalone CI matrix runs the public commands on Linux AMD64 and ARM64. Use `uv run --locked pytest -q` for the [acceptance scenarios](../tests/scenarios/README.md).

| Cases | Where to check |
|---|---|
| A03, A16 | Signed event replay and workflow exclusions in `test_service.py`, `test_routing.py` and `test_shadow.py`. Alert redelivery and closure in `test_alert_delivery.py`. |
| A19–A21 | `test_recovery.py` exercises acceptance without start, lost acknowledgements, retry limits and single escalation. |
| A24–A26 | `test_service.py`, `test_mcp_live.py` and `test_alert_delivery.py` cover source boundaries, caller permissions and side-effect-free previews. |
