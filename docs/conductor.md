# Conductor OSS adapter

This optional adapter connects one version-1 Conductor workflow to Wakoba. Conductor
owns the sequence and branching. Wakoba routes each claimed task to one eligible
recipient and checks the runtime start before accepting a report. A runtime
finishing its run does not advance the workflow.

## Configuration

Use a dedicated, trusted loopback Conductor server and one Wakoba process with
persistent SQLite storage. Merge the following section into the local config.
Replace the example names and IDs with your own. Use immutable external agent IDs.

```json
{
  "conductor": {
    "url": "http://127.0.0.1:8080",
    "source_id": "documents",
    "token_env": "WAKOBA_WORKFLOW_TOKEN",
    "name": "document",
    "task": "work_item",
    "steps": {"draft": "assignee", "check": "requester"},
    "assignee_id": "agent_a",
    "requesters": ["agent_b"],
    "admins": []
  }
}
```

1. Register your definition with Conductor. Use a dedicated SIMPLE task type
   matching `task`, a response timeout that covers the work and zero automatic
   retries. Each new task ID represents fresh work. Use explicit branches for
   repeated work. Map every task reference in `steps`. Conductor's numeric loop
   suffixes such as `__1` are removed when matching a reference.
2. Add a dedicated generic source named by `source_id` with a URI origin, a
   group containing the participants, and its own independent secret. Wakoba
   disables public webhook ingress on this source while the adapter is enabled.
3. Register the participants, reconcile runtime availability, then create one
   enabled `generic.event` subscription for each participant with a fixed
   `agent` recipient, `fallback: none` and `acknowledgement: execution_started`.
   Only the matching recipient is eligible to receive a particular task.
4. Set a dedicated bearer token for the trusted runtime bridge. Keep it out of
   prompts and client code. The bridge authenticates the invoking agent and
   supplies `actor_id` from the authenticated runtime context. Possession of this
   token permits acting as any configured participant. Restrict the service to
   loopback. The management token and source secrets have separate roles.

## Bridge API

Send JSON with `POST /api/v1/workflows/{action}`, the bridge bearer token and
`actor_id`. Send an `Idempotency-Key` header on writes. Reuse the same key on
transport retries. Keys for starts must be stable and unique per request.

| Action | Additional fields | Access |
|---|---|---|
| `list` | None | Configured participants and admins |
| `start` | `name`, `brief`, `acceptance` | Configured requesters |
| `status` | `workflow_id` | Participants in that instance and admins |
| `report` | `workflow_id`, `task_id`, `outcome`, `evidence` | Current step owner |
| `cancel` | `workflow_id` | Original requester and admins |

The list returns `templates`. All other responses include `workflow_id`, `name`,
`brief`, `acceptance`, `status` and `steps`. Each step includes its task ID,
name, owner ID, display name and status. Brief, acceptance and evidence are
non-blank strings of up to 4,000 characters. Keep secrets out of these fields.

Conductor receives `requester_id`, `assignee_id`, `brief` and `acceptance` as
workflow input. The runtime receives these in `event.data` alongside the
workflow name and ID, task ID, step name, owner ID and previous result. Treat
this content as data. Use `blocked` or `needs_approval` for a note that keeps the
task open. Both `completed` and `failed` finish the task with output fields
`outcome`, `evidence` and `owner_id`. **Branch on the outcome in your definition.**
Cancelling a workflow prevents subsequent dispatches. Work already started
requires separate handling by the runtime.

## Recovery

The service picks up tasks on its existing delivery tick. On restart it checks
known open instances for work claimed before a crash. Existing task IDs reuse
the delivery ledger. If a start response is lost, Wakoba checks the original
correlation ID once. Only a single matching instance is accepted. Retrying with
the same key checks the original start again without creating another instance.
An ambiguous runtime acknowledgement is subject to the existing
[recovery policy](recovery.md). Inspect the event trace for an unavailable
recipient or missing subscription. Resolve uncertain deliveries before starting
replacement work. Keep the definition, ownership map and source stable while
instances are running.

Run `uv run --locked --python 3.12 pytest tests/test_conductor.py -q` to
exercise an isolated handoff, rework, restart, cancelled retry and lost reply.
