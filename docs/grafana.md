# Grafana alerts

The v0.5 adapter accepts the [default Grafana v1 webhook](https://grafana.com/docs/grafana/latest/alerting/configure-notifications/manage-contact-points/integrations/webhook-notifier/). It needs no Grafana client library. Start with [a standalone receiver](quickstart.md) and synthetic alerts.

## Connect a source

Add an entry under `sources` in the local configuration. Give the intended manager access to source `ops` and use an approved group.

```json
{
  "ops": {
    "provider": "grafana",
    "origin": "urn:example:alerts",
    "group": "engineering",
    "secret_env": "WAKOBA_GRAFANA_TOKEN",
    "quiet_seconds": 300
  }
}
```

Use a unique bearer token for this source. Configure a webhook contact point to POST to `/hooks/grafana/ops` with the Authorization scheme set to Bearer and the same token supplied through secure configuration. Use TLS on any non-loopback hop. Expose only the hook through the ingress proxy. Keep resolved notifications enabled, turn off truncation and leave the default payload format in place. This version supports bearer authentication only. No outbound Grafana connection is needed.

Use `list_event_types` and `set_subscription` over MCP or the [REST API](../contracts/openapi.yaml). This example requires a configured lead. An explicit agent or group is also supported.

```json
{
  "name": "Operations alerts",
  "source_id": "ops",
  "events": ["grafana.alert.firing"],
  "enabled": true,
  "recipient": {"resolve": "team_lead"},
  "delivery": {"fallback": "none", "acknowledgement": "execution_started"}
}
```

Include `grafana.alert.resolved` only when a recipient needs a recovery wake. A resolution closes the active incident even without that subscription. Keep delivery-health alerts on an independent notification route to avoid feedback. Wakoba records delivery failures in its local ledger and never submits them as Grafana alerts.

## What gets through

- Each alert has a stable incident key derived from the configured origin, organization, fingerprint and UTC start time. The two phases have different event IDs. Reordered groups and repeated notifications reuse the original receipt for each phase. Reusing the same identity with a different alert name is a conflict.
- The hook validates a complete group before admitting it in one transaction. It returns `receipts` in first occurrence order, HTTP 202 for any new phase or 200 for an all-duplicate group. Look up each `receipt_id` using `trace_event` in direct mode. An admission receipt alone does not prove runtime execution.
- `quiet_seconds` defaults to zero and accepts integers through 86400. The window begins at admission of a fresh firing per source, organization and fingerprint. A new incident starting within that window is recorded silently, including its resolution. Repeats never extend the window. A fresh incident after the window can wake again.
- A resolution observed first suppresses a late firing. Older incidents cannot replace newer ones. A resolved or superseded firing cannot start a queued retry. An already accepted request still needs receipt reconciliation.
- Only the incident ID, organization ID, fingerprint, normalized start time and alert name enter event data. Treat the name as untrusted text. Keep secrets out of alert names. Group messages, annotations, URLs and remaining labels are discarded.
- Simulation previews subscription matches without consuming incident state. In migration mode inspect `wakoba.migrate rows ops grafana` using the [CLI procedure](migration.md). Shadow transitions are isolated by registry version. Automated cutover for Grafana is deferred until incident state and quiet windows can transfer safely.

## Reproduce the checks

Run `uv run --locked pytest -q tests/test_grafana.py tests/test_alert_delivery.py`. The tests submit synthetic grouped webhooks, including concurrent redelivery, an intervening restart, a muted recurrence and resolution before dispatch. They use a disposable HTTP receiver and require no Grafana account.
