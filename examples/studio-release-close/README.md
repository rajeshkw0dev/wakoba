# TradingBot release closure service

The Pi accepts the GitHub Issues webhook and forwards the original signed request
over Tailscale to this dedicated Wakoba subscription on Studio. Studio accepts
the request only from the Pi and checks its signature again. Wakoba reads the
current backend issue through a fixed GitHub GET before routing. The dedicated
Rerun trigger only queues Daniel and uses Wakoba's delivery ID for deduplication.
Its run confirms delivery. It grants no deployment or merge authority.

Run `serve.py STATE_DIRECTORY install-trigger` to create or check the Daniel
trigger, then run `serve.py STATE_DIRECTORY` under the Studio user who already
runs Rerun. Use the project Python environment and make the repository available
on `PYTHONPATH`. The Studio and Pi addresses belong in `settings.json` along
with the Daniel engine ID and the GitHub account IDs allowed to close releases.
Use keys `bind_ip`, `pi_ip`, `daniel_engine_id`, and `closer_ids`.
Place the dedicated GitHub webhook signing secret in `issues-secret` with mode
0600. The service creates its SQLite ledger in the same directory.

The Studio GitHub CLI reads the issue using the already authenticated account.
The runtime adapter uses the existing Rerun app container. Engine and trigger
credentials stay inside that container. Keep the SQLite ledger across upgrades
and restarts so redeliveries keep the same identity. Enable only the GitHub
Issues event on the dedicated hook. Disable that hook to pause new ingress.

A versioned release issue ending in `[Wakoba delivery test]` is a delivery test.
Verify a real Rerun start and redeliver the same close to check that the ledger
returns the original receipt and the trigger count remains unchanged.
