# v0.4 synthetic migration report

**Result — disposable rehearsal passed.** This report covers a temporary SQLite workspace, synthetic signed GitHub traffic and a loopback HTTP runtime. No adopter traffic, credentials or model calls were used. No live cutover was authorized. The adopter's pilot sign-off remains pending.

## Repeat the checks

```sh
uv sync --locked --python 3.12
uv run --locked pytest -q -s tests/test_pilot.py
uv run --locked pytest -q
```

The [CLI pilot](../tests/test_pilot.py) loaded a reference-only manifest, compared a mirrored action against an independently specified route, switched one generic source, replayed the same input twice and rolled back. The receiver counted starts independently.

| Observation | Result |
| --- | ---: |
| Matched actions | 1 |
| Differences in decision, reason, recipients or required acknowledgement | 0 |
| Shadow sends | 0 |
| Live execution starts | 1 |
| Duplicate starts | 0 |
| Actions retained on rollback | 1 |
| Actions returned for replay | 0 |

Additional rehearsals used independent ledgers.

- **Staged GitHub switch.** CI started one owner while mentions remained in shadow. An old completed request stayed suppressed. Four concurrent copies of a fresh two-recipient request produced one start per recipient.
- **Rollback before confirmation.** The receiver accepted one request and reserved a run ID. Rollback retained that action and returned two unclaimed actions, one queued and one awaiting evaluation. After restart a lookup confirmed the original start. The receiver observed one send in total.
- **Negative checks.** Mismatches, missing ownership, an active previous dispatcher, unresolved previous work and stale approval blocked activation. A rollback during transmission fenced further sends. A cancelled action stayed excluded.

## Scenario coverage

The [scenario definitions](../tests/scenarios/README.md) span multiple fixtures. The recovery suite runs in both the original direct mode and after an approved synthetic cutover.

| Scenarios | Boundary and evidence |
| --- | --- |
| A01–A05, A09 | [Shadow GitHub tests](../tests/test_shadow.py) cover coalescing, concurrency, renamed recipients, edits and deletion. [Service tests](../tests/test_service.py) count live starts. |
| A06–A08 | [Recovery tests](../tests/test_recovery.py) cover retirement, transfers and unavailable recipients. [Service tests](../tests/test_service.py) verify merged work stays obsolete after resume. |
| A10–A16 | [Shadow GitHub tests](../tests/test_shadow.py) compare workflow noise, attempted and stale builds, changed owners, conflicts and exclusions. The staged switch checks CI and mentions separately. |
| A17–A23, A27–A28 | [Recovery tests](../tests/test_recovery.py) exercise crashes, lost responses, acceptance, retries, cycles, rule pauses, transfers and restart. [Rollback tests](../tests/test_migration.py) fence workers and preserve execution evidence. |
| A24–A26 | [Shadow tests](../tests/test_shadow.py) verify ingress and simulation isolation. [MCP integration](../tests/test_mcp_live.py) checks a denied transfer after the boundary. |

## Sign-off boundary

The automated result establishes synthetic behavior only. An authorized operator must follow the [checklist](migration.md), confirm the previous router has stopped, reconcile historical work and record anonymized pilot sign-off before declaring the milestone complete. Any unexplained difference or duplicate start blocks expansion.
