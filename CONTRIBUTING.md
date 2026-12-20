# Contributing to Wakoba

Start with the [local guide](docs/local.md). Run `uv sync --locked --python 3.12`, then `uv run --locked pytest -q`, `uv run --locked ruff check .` and `uv run --locked ruff format --check .`. Use synthetic events and isolated receivers.

1. Describe the incoming event, the verified facts and the expected recipient. Include a case where no agent should wake.
2. Identify the contract fields and acceptance scenarios affected. Describe any change to existing clients or permissions.
3. Use invented providers, names, paths and identifiers. Remove live webhook payloads, account details, internal hostnames, secrets and operational logs.
4. Validate affected JSON Schemas and examples, resolve OpenAPI references and check the corresponding MCP input and output shapes. State which checks you ran.
5. Open a focused pull request. Separate observed behavior from proposed behavior. See the [contract guide](contracts/README.md).

Contributions must be yours to submit under the [Apache License 2.0](LICENSE). Preserve required attribution for any third-party material. Report sensitive findings privately using [SECURITY.md](SECURITY.md).
