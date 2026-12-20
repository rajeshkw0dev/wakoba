# Review wake deduplication

Use this optional adapter when one verified GitHub handoff can arrive through
both an automatic PR review event and a direct mention subscription. The
receiver must already verify GitHub freshness and store durable SQLite receipts.

Generate an overlay with `python install_gate.py receiver.py lead > wakoba_receiver.py`.
Install the generated sibling module alongside the original receiver, put
`wakoba/review_gate.py` on its import path as `wakoba_review_gate.py`, and run
`python -m outpost_delivery.wakoba_receiver`. Pin the original receiver checksum.
Regenerate and review the overlay whenever that source changes.

A verified first line such as `@lead review ready demo#7 @ aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa`
and the ordinary automatic event for that PR share one claim per tenant,
repository, reviewer and head. Either can arrive first. Other requests,
explicit numbered rounds, shadow traffic and new commits stay independent.
No comment body is stored by the gate.

Keep the receipts volume across restarts. The winner owns retries under its
original event ID. A second receipt waits for a confirmed start and then ends
as superseded. An uncertain terminal outcome goes to the existing alarm path.
Test both orders with a disposable ledger and fake sender before rollout.
