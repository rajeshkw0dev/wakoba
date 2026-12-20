# One current build, one eligible recipient

This synthetic example uses the same team as the [acceptance scenarios](../../tests/scenarios/README.md). It illustrates API documents, not installation instructions.

**Setup.** The administrator has already approved source `src_github` for `example/widgets`, destination `dst_runtime` and the engineering group. Sam (`agt_lead`) is the group's lead and can accept new work. The runtime supports idempotent starts and lookup by delivery ID.

1. [Ash's agent record](agent.json) shows the router has paused the maker. The runtime can still report availability. Routing requires both checks to pass.
2. [The subscription](subscription.json) is the body proposed for `POST /api/v1/subscriptions`. Assume it has been saved as `sub_ci`. Its fallback is the current team lead.
3. [The simulation](simulation.json) is a proposed input for `POST /api/v1/subscriptions/simulate` or the arguments of the MCP tool `simulate_event`. Assume the configured source confirms that PR 42 is open at H2, the latest run is 900 attempt 2 and Ash is its sole verified owner. The fields in an incoming payload cannot establish those facts on their own.
4. [The expected decision](decision.json) names Sam. A preview produces no delivery and never wakes an agent.
5. [The delivery record](delivery.json) illustrates a **separate live-mode fixture** after the runtime has confirmed a correlated execution start. It does not assert that the build has been reviewed.

Change the source evidence to a merged PR or head H3 and the expected result becomes `ignore` with no recipient. Lose access to the evidence instead and the decision remains unresolved. An outage is never proof of a stale build.
