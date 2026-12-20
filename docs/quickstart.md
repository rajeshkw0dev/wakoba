# Verify a standalone Wakoba install

Start in a **fresh source checkout** on macOS or Linux with [uv](https://docs.astral.sh/uv/getting-started/installation/). Keep the checkout intact because Wakoba loads schemas from `contracts/`. Run from its root. The first command downloads locked dependencies and can install Python 3.12 if needed.

```sh
uv sync --locked --no-dev --python 3.12
.venv/bin/python -m examples.standalone.verify
```

Look for `Simulated starts: 1` and a final line reading `PASS: direct HTTP, one synthetic start, matching execution, MCP overview`. A failed check exits nonzero.

The [verifier](../examples/standalone/verify.py) runs Wakoba and a [synthetic receiver](../examples/local/receiver.py) on temporary loopback ports. It generates three separate credentials, registers Ash, enables a rule, previews a generic event and submits it twice. Both submissions must return the same ledger ID. The verifier compares the delivery and execution with the receiver's own receipt and run ID. It also launches the stdio MCP bridge, checks tool discovery and calls `router_overview`. It removes the temporary database on exit.

No external account, broker, model, container or optional adapter is needed. For a walkthrough that leaves the ledger available for inspection, see [Run Wakoba locally](local.md).

## Native Linux deployments

Choose one example in a new checkout on the **target host**. These commands use native CPython and binary wheels on glibc Linux. Never copy a virtual environment between architectures.

**ARM64** (for example, an AArch64 VM)

```sh
test "$(uname -m)" = aarch64 &&
  uv sync --locked --no-dev --no-build --python 3.12 &&
  .venv/bin/python -m examples.standalone.verify
```

**AMD64** (for example, an x86-64 VM)

```sh
test "$(uname -m)" = x86_64 &&
  uv sync --locked --no-dev --no-build --python 3.12 &&
  .venv/bin/python -m examples.standalone.verify
```

After a pass on either host, use the following layout for a longer local trial. Have the service manager generate and inject separate random values for `WAKOBA_RECEIVER_TOKEN`, `WAKOBA_INPUT_TOKEN` and `WAKOBA_TOKEN` into the router. Give the receiver only the matching receiver token. Keep both processes in the same network namespace. Reserve loopback ports 8899 and 8000.

1. Start the receiver with `.venv/bin/python examples/local/receiver.py`. It only simulates starts and forgets receipts on restart. Use synthetic events throughout this trial.
2. Start a single router process under an unprivileged account with a fresh private data directory. Keep its configuration and database path stable across restarts.

```sh
umask 077
mkdir -p "$HOME/.local/share/wakoba"
export WAKOBA_CONFIG="$PWD/examples/local/config.json"
export WAKOBA_DB="$HOME/.local/share/wakoba/workspace.db"
exec .venv/bin/uvicorn wakoba.app:factory --factory --host 127.0.0.1 --port 8000
```

3. From another process with the management and input tokens, run `.venv/bin/python examples/local/demo.py` to populate the empty workspace. Stop the router before the receiver. Treat the database as sensitive and retire it after the trial. Review [acknowledgement and recovery requirements](recovery.md) before substituting a durable receiver.

## Connect an MCP client

For the running trial, copy [mcp.json](../examples/standalone/mcp.json) into a client that supports `mcpServers`. Launch from the checkout root or set the client's working directory there and use the absolute path to its virtual environment's Python. Keep the loopback URL. Configure the client's secret store or environment forwarding to supply only the caller's `WAKOBA_TOKEN` to the subprocess. Never commit it to JSON. The sample configuration has a single admin actor, so use it only for this isolated trial. For other callers, [configure scoped actors](permissions.md).

Run `tools/list` and call `router_overview` with `{}`. Expect `dst_runtime` in the destinations. With no Rerun configured, `reconcile_agents` should be absent.

## Install evidence

On 20 December 2026 a fresh source copy with no existing virtual environment passed the two-command check on macOS ARM64 with uv 0.13.7, CPython 3.12.16 and 44 runtime packages. The install used `--no-cache` and excluded the dev group. The trace showed one delivery with one attempt, and the receiver's single start matched the execution lookup. MCP discovery and the overview call passed.

For Linux, separate `uv sync` runs with `--no-build` and `--python-platform aarch64-unknown-linux-gnu` or `--python-platform x86_64-unknown-linux-gnu` installed the locked wheels. The native extensions matched each target architecture. This cross-platform check covers package availability only. Run the native commands above to verify execution on the intended host.
