# VegaRunner — local diagnostic transport

VegaRunner is a small macOS/Python file-based bridge for trusted local clients and synchronized folders. It supports bounded diagnostic requests, a SQLite receipt ledger, stable-read admission, crash recovery and read-back verification. It does not call LLMs, execute arbitrary commands, or automatically send prompts. This is a standalone project for trusted local diagnostics.

## Requirements

- macOS, Python 3.12+ (tested with Python 3.13 on macOS).
- Standard library only; no API keys or external services required.
- A state directory reserved for the runner plus a separate trusted exchange directory. Keep both private. If using a synchronized folder, configure permissions and sync separately.

## Run locally

Use two new, private sibling directories with no symlink components. Do not reuse a production or previous-version ledger. The ledger is bound to one mode and exchange directory; different modes or exchanges require separate ledgers.

```sh
python3 v1/runner.py init --state-dir "$HOME/vega-demo/state" --exchange-dir "$HOME/vega-demo/exchange" --mode agents
python3 v1/runner.py tick --state-dir "$HOME/vega-demo/state" --exchange-dir "$HOME/vega-demo/exchange" --mode agents
```

Each tick is a one-shot poll. The first poll observes a file, a later poll at least 30 seconds later can process it. Schedule externally if needed; nothing is installed or started automatically. Optional `--file-provider` enables macOS File Provider reads only for a selected exchange. Do not use network/cloud locations for the runner's state database.

- `uuid`: Tasks/<UUID>.json → Reports/<UUID>.json.
- `single`: Tasks/Task.json → Reports/Report.json, previous receipt required.
- `agents`: four named routes (ChatGPT, Codex, Agent-03, Agent-04) with Tasks, Reports, Acks; also supports a single mailbox. These are route labels, not authenticated identities.

## Try a real local round trip

```sh
python3 demo.py
```

The demo makes an isolated temporary exchange, runs the actual command line, waits for the stable-read interval, validates a ping result, confirms the receipt and checks that replay does not repeat execution. It does not change any existing installation.

## Protocol and safety

Requests have a UUIDv4, protocol version 1, operation, UTC created_at/expires_at (max one-hour validity) and params. The only operations are ping, version, system_info, health and directories. For ping, supply a 32-character lowercase hexadecimal nonce. Other operations accept empty params. The agents format additionally requires an agent route and project identifier. A receipt ACK is JSON containing id, agent (the receiving route) and the receipt from the generated report.

See [PROTOCOL.md](PROTOCOL.md) for examples and [SECURITY.md](SECURITY.md) for limits. Never put secrets, credentials or instructions for external commands in requests. Local verified delivery is not proof of cloud delivery, identity or successful work by a model. Keep the SQLite ledger; deleting it removes deduplication history. The ledger admits at most 100,000 IDs over its lifetime; once full, new IDs are rejected. There is no automatic retention or migration that preserves deduplication.

## Tests

```sh
PYTHONPATH=v1 python3 -B -m unittest discover -s v1/tests -v
VEGA_REAL_TIME=1 PYTHONPATH=v1 python3 -B -m unittest discover -s v1/tests -v
```

Original local test suite is included. The optional test takes 30 seconds; the demo exercises the real CLI and clock.

## Status and license

Licensed under the [MIT License](LICENSE). Early release for trusted local environments; not a multi-tenant secure transport. No guarantee of suitability or zero failures.
