# Routing policies

This proposal uses a small set of typed predicates. Neither webhook content nor a subscription can supply executable expressions. A simulated decision uses the same rules as live dispatch, with synthetic evidence clearly labelled.

## Event catalogue

| Normalized event | Candidate action |
| --- | --- |
| `github.mention.created`, `github.mention.updated` | Resolve explicit requests from trusted senders against the current comment. |
| `github.issue.assigned` | Check the current assignment. |
| `github.pr.opened`, `github.pr.ready_for_review` | Route to a configured reviewer when the rule opts in. |
| `github.pr.changes_requested` | Hand the requested changes back to the current maker. |
| `github.pr.merged` | Inform a configured owner of the merge, independently of build results. |
| `github.ci.completed` | Check the current PR, workflow, revision and attempt. |
| `github.deployment.completed`, `github.deployment.failed` | Notify a configured release or operations owner. |
| `grafana.alert.firing`, `grafana.alert.resolved` | Correlate state transitions by alert identity. |
| `generic.event` | Apply explicit source-scoped rules. |
| `router.delivery.failed`, `router.agent.unavailable` | Raise one bounded escalation if configured. |

Catalogue entries describe planned integrations. Discover the installed subset from the event-types endpoint. An unsupported event or predicate is a validation error on subscription creation. An unexpected incoming type is recorded as ignored without dispatch.

## Bind the source before matching

Use the authenticated workspace and source ID as the isolation boundary for event identity, deduplication and lookup. Two installations can legitimately receive the same CloudEvent. A changed source URL in the payload cannot select a new installation.

- Require a nonempty repository allowlist for every GitHub source. Compare the signed payload with the provider binding and allowlist before resolving agents. Unknown repositories cannot fall through to a generic subscription.
- Accept only `generic.event` at the generic endpoint. Its credential cannot create internal router events or impersonate another provider. Only Wakoba produces `router.*` diagnostics.
- For previews, require an authorized `source_id` and a matching event origin. Treat assumed agent state as temporary input. A preview can neither override access checks nor supply an address for a lookup.

## Resolve a recipient

| Resolver | Required evidence |
| --- | --- |
| `agent` | Registered `agent_id` within the subscription's scope. |
| `group` | Current members of the named `group`. Explicit fan-out only. |
| `mentioned_agents` | Verified sender, current request text and distinct registered recipient aliases. |
| `pull_request_owner` | Sole assignee or, if unassigned, author. Preserves existing subscriptions. |
| `pull_request_assignee` | Sole current GitHub assignee, with no author substitution. |
| `pull_request_author` | Current PR author, even when the PR has assignees. |
| `pull_request_label` | One current label matching the configured literal `label_pattern`. Its `{name}` must match a verified GitHub username or alias in the source group. |
| `issue_assignee` | Current verified assignment. Ambiguous assignments require an explicit policy. |
| `team_lead` | One designated lead for the work's group, from administrator-managed group bindings. |
| `event_owner` | Trusted provider metadata bound to a registered identity. Free text cannot set ownership. |

Agents have immutable router IDs. Provider bindings use verified provider and external ID pairs. Aliases can change. Reject ambiguous aliases within the same source scope. On replacement, register a new identity and transfer eligible work explicitly. Do not silently inherit an old name's permissions.

## Evaluate a subscription

1. Select enabled subscriptions for the authenticated source. The event must match one of the listed types. A repository list further restricts the source allowlist. An omitted or empty list never expands that allowlist.
2. Combine conditions with AND. Membership within a list uses OR. `exclude_workflows` compares configured workflow identifiers. `severity` is reserved for future alert filtering. `fallback_exhausted` applies to router events only.
3. Use provider checks for `latest_head_only`, `latest_attempt_only`, `pull_request_open`, `trusted_sender` and `current_comment`. Missing evidence is unknown. A temporary lookup failure enters bounded recovery. A verified mismatch suppresses the stale event. A false flag cannot bypass mandatory source checks.
4. Resolve recipients, apply agent state and runtime eligibility, then coalesce overlapping rules for the same logical action and recipient. Retain the matched rule IDs. Conflicting fallback or acknowledgement requirements are configuration conflicts. Never choose by database row order.
5. Recheck current ownership, subscription revision and eligibility immediately before sending or retrying. Reconcile any previously accepted attempt first. A policy edit cannot revoke work that already started.

New subscriptions default to disabled until explicitly enabled. Omitted optional filters are empty. Replacing an array or nested object replaces that whole field. Validation must reject misspelled properties rather than silently widening a rule.

## GitHub profile

For CI, use a key scoped to the stable repository identity, workflow run ID, run attempt and completion action. Redelivery GUIDs identify transport attempts. They cannot distinguish new work from a retry by themselves. Ignore queued, in-progress and excluded notification workflows. For PR builds, confirm the run still belongs to the open PR, the expected repository, its current head and the latest relevant workflow attempt. A newer run on the same head can supersede the old one.

For mentions, verify the comment author using the provider's account ID and check the current comment revision. Resolve direct requests only. Ignore quoted examples, code, self-mentions and acknowledgements. An edit that adds a new recipient can create a new action for that recipient. Preserve an existing action when its request is unchanged. Deleted comments invalidate unstarted work.

A PR label may route a CI result under a repository's policy. It does not establish authorship, grant write access or authorize a merge.

## Fallback

`none` records the unresolved outcome. `agent` requires a fallback agent ID. `team_lead` uses the current group binding. An agent's configured fallback is an administrative suggestion for rule creation and never overrides an explicit subscription. Track visited recipients and enforce a bounded hop count. Never route a failed escalation back into the same chain.

See [delivery recovery](event-lifecycle.md) and the [worked example](../examples/github-engineering-team/README.md).
