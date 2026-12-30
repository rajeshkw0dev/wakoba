# Conductor OSS adapter

The adapter connects a configured Conductor workflow and optional published templates to Wakoba. Conductor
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
| `save` | `name`, `description`, `steps`, current `version` for edits | Configured admins |
| `start` | `name`, `brief`, `acceptance`, optional `assignee_id`, `route`, `bindings` | Configured requesters |
| `status` | `workflow_id` | Participants in that instance and admins |
| `report` | `workflow_id`, `task_id`, `outcome`, `evidence`, `watch` before a wait | Current step owner |
| `cancel` | `workflow_id` | Original requester and admins |

Both list and save return `templates` and eligible `participants`. Other responses include `workflow_id`, `name`,
`brief`, `acceptance`, `status` and `steps`. Each step includes its task ID,
name, owner ID, display name and status. Brief, acceptance and evidence are
non-blank strings of up to 4,000 characters. Keep secrets out of these fields.

Conductor receives `requester_id`, `assignee_id`, `brief` and `acceptance` as
workflow input. The runtime receives these in `event.data` alongside the
workflow name and ID, task ID, step name, owner ID and previous result. Treat
this content as data. Use `blocked` or `needs_approval` for a note that keeps the
task open. In the configured definition, both `completed` and `failed` finish the task with output fields
`outcome`, `evidence` and `owner_id`. **Branch on the outcome in your definition.**
Cancelling a workflow prevents subsequent dispatches. Work already started
requires separate handling by the runtime.

## Publishing templates

Add an `assignees` list of external IDs to allow a choice per start. Without that
list, only the configured `assignee_id` is eligible. A missing choice uses
the configured default. Requester and assignee must be distinct, enrolled,
available participants. The chosen pair stays fixed for the instance unless
a published child step explicitly selects a different pair at its boundary.

An admin can save a reusable sequence. For example, this body publishes
a document workflow that includes a human decision.

```json
{
  "actor_id": "editor",
  "name": "notice",
  "description": "Prepare and approve a notice.",
  "steps": [
    {"name": "write", "role": "assignee", "instruction": "Draft the notice."},
    {"name": "consent", "role": "approval"},
    {"name": "file", "role": "requester"}
  ]
}
```

Use 1–12 steps with unique lowercase names, optional instructions of up to
1,000 characters and a description of up to 500 characters. Supply the current
version to publish an update. Existing instances keep their version. The
configured definition is version 1. Publishing version 2 preserves existing runs.
A `subworkflow` step names a published template in `workflow`. Saving pins the
child version. The parent waits for that version and exposes its
`child_workflow_id`. Up to six levels including the root are supported. A
template cannot appear in its own ancestry.

By default each child inherits the requester and assignee. For example,
the following steps select one preparation path, then ask a separate reviewer
to check the result for the author.

```json
[
  {"name":"new_copy","role":"subworkflow","workflow":"draft","when":"new"},
  {"name":"edit_copy","role":"subworkflow","workflow":"edit","when":"revision"},
  {"name":"check","role":"subworkflow","workflow":"review","requester":"assignee","assignee":"reviewer"}
]
```

Start with a matching `route` such as `new` and `bindings` such as
`{"reviewer":"agent_c"}`. Use exactly the names required on the selected path.
Each name identifies a distinct eligible coworker other than the original
pair. Use the same name to reuse a coworker. Conductor runs matching branches
and all unconditional steps. Wakoba verifies the chosen route, owners, pinned
versions and both directions of each parent link before dispatch.

An approval goes to the requester. A human decline stops the sequence.
The bridge must strip any model-supplied `human_approved` value. Supply
`human_approved: true` with `completed` or `human_approved: false` with `failed`
only after an authenticated human decision for that exact task. The resulting
outcome is `approved` or `declined`. Use `needs_approval` while waiting.

Conductor returns child results to the parent automatically. The next worker
receives the previous result, including across a child boundary. A blocked or
failed assignment stays open on the same task. A single `repair` asks its
owner for fresh evidence. Integrations can select a different repair owner
through `repair_roles[workflow][step]`. In that case, completion sends a
`recheck` to the original owner for an independent decision. A further
blocker or approval request leaves the task open and notifies the original
requester once per change in outcome or evidence. Repeating an identical
report does not send another notice or restart the repair. The recovery
sweep catches up the latest change on open tasks whose earlier notice is
out of date. Check current status before acting on a delivery.

If a Rerun task ends without a report, the periodic sweep allows 60 seconds for
a late report. It then sends the same owner one reminder for the same task
(`event.data.reminder: true`). Check existing effects before reporting. A second
silent exit leaves the task open and sends the original requester one `stalled`
handback for escalation. This also applies to repairs and independent rechecks.
Active or unverified runs, cancellations, explicit blockers, human decisions and
external waits never trigger a replay. The step role determines whether a human
decision is required, even when a worker step is named `approval`.

A `handback` is a read-only notice with the task, evidence and root ID.
Final results return once to the requester, except for cancellation or a
final task the requester already completed.

An installation can set `conductor.child_notice_templates` to a list such as
`["review"]` to send nested `blocked` and `stalled` notices to the requester
of that child. The default is the root requester. Delivery checks the validated
binding again on retry. Human decisions, cancellation rights and final results
stay with the root.

## Resolving a blocker

On a published worker step, send `blocked` with `dependencies`, an array of
one to four objects with `owner_id` and `instruction`. Each owner must be a
different enrolled peer. The bridge must also enforce the caller's reach.
Include only the context all selected peers may read. Conductor runs the
requests in parallel and joins their answers. Each peer reports once on its
own task. An unavailable input is a valid answer and leaves the original
work blocked. A resolver cannot start another resolution on its own task.

For an actual human decision the trusted bridge sends `needs_approval` with
`request_decision: true` and the question in `evidence`. This creates a
native `HUMAN` task. Only the authenticated decision path may return
`human_approved`. Declining stops the assignment. Existing notes and holds
are never converted to new requests on upgrade.

The source stays open. Its `child_workflow_id` links the pending execution.
The existing recovery sweep returns the answers to the same owner once.
The owner must still verify the evidence and meet the original completion
requirements. No response grants additional permissions. Unknown starts are
looked up by correlation and never automatically reissued.

### Withdrawing an obsolete decision request

A trusted local operator who has independently verified that the requested
action is no longer needed may call
`conductor.withdraw_approval(database, config, workflow_id, task_id, decision_id, expected_sha256, reason)`.
Use the source workflow and task IDs, the child HUMAN task ID, the lowercase
SHA-256 of the exact UTF-8 question in the source evidence, and a short reason
citing the authority and verified result (1–1,500 characters). Run within the
single adapter process or while it is stopped. This has no HTTP or agent verb.

Only an unanswered dynamic decision can be withdrawn. The adapter checks the
original delivery, records the intent and terminates just that child. Recovery
resumes the same owner once, without recording consent or completing the source
step. The owner still has to verify the result and respect all remaining holds.
The return value, resume event and active source step identify the retired card
with `withdrawn_approval` fields `workflow_id`, `task_id` and `run_id` from the
original decision. Clients may retire only that pending card. The original
question remains in the delivery ledger. Template approvals are unaffected.

## Waiting for an external result

Place a native Conductor wait immediately after an assigned or requester step.

```json
[
  {"name":"send","role":"assignee"},
  {"name":"receipt","role":"wait","event":"document_received"},
  {"name":"file","role":"requester"}
]
```

The `send` task receives `event.data.wait_event` set to `document_received`.
Its completed report must include a correlation object such as
`"watch": {"document":"letter","revision":3}`. Use 1–12 lowercase snake_case
keys with nonblank strings of up to 256 characters or safe integers. Omit
`watch` on all other reports. Keep credentials out of this object.

Conductor keeps the wait open with `event` and `watch` in its task input.
Only a trusted external result can complete this step. Configure the
integration to check the exact result and complete the matching Conductor
task with `outcome` and `evidence` in the output. The adapter displays this
result and passes it to the next participant. Without that integration the
wait stays open until cancellation. On verified failure, the integration can
call `request_wait_repair` and supply a `replace_watch` validator. The previous
worker then attaches a fresh watch to the same task. Match future results
against `current_watch` and keep waiting until verified success.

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
