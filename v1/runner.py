"""Run the local diagnostic transport with explicitly selected directories."""
import argparse
import os
import sys
import unicodedata
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from agents_queue import AGENTS
from core import initialize, tick
from integrations import enable_cloud_reads, existing_prefix, ensure_directory, directory, private_directory


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("init", "tick"))
    parser.add_argument("--state-dir", required=True, type=Path)
    parser.add_argument("--exchange-dir", required=True, type=Path)
    parser.add_argument("--mode", choices=("uuid", "single", "agents"), default="agents")
    parser.add_argument("--file-provider", action="store_true",
                        help="enable macOS File Provider reads on an explicitly selected exchange")
    args = parser.parse_args(argv)
    root = args.state_dir.absolute()
    exchange = args.exchange_dir.absolute()
    def normalized(path):
        return tuple(unicodedata.normalize("NFC", part).casefold() for part in path.parts)
    a, b = normalized(root), normalized(exchange)
    if (root.anchor != '/' or exchange.anchor != '/' or '..' in root.parts or
            '..' in exchange.parts or a[:len(b)] == b or b[:len(a)] == a):
        parser.error("state and exchange must be separate directories")
    if sys.platform != "darwin":
        parser.error("this release candidate requires macOS")
    os.umask(0o077)
    try:
        if args.action == "init":
            # Validate BOTH main paths and their existing subtrees before mutation.
            state_ids, state_exists = existing_prefix(root)
            exchange_ids, exchange_exists = existing_prefix(exchange)
            if ((state_exists and state_ids and state_ids[-1] in exchange_ids)
                    or (exchange_exists and exchange_ids and exchange_ids[-1] in state_ids)):
                parser.error("state and exchange must be separate directories")
            existing_prefix(root / "logs")
            for name in ("Tasks", "Reports"):
                existing_prefix(exchange / name)
            if args.mode == "agents":
                for agent in AGENTS:
                    for name in ("Tasks", "Reports", "Acks"):
                        existing_prefix(exchange / agent / name)
            if state_exists:
                with directory(root) as local:
                    if not private_directory(local):
                        raise ValueError("state directory must be private")
            with ensure_directory(root) as local:
                if not private_directory(local):
                    raise ValueError("state directory must be private")
                with ensure_directory("logs", local) as logs:
                    if not private_directory(logs):
                        raise ValueError("logs directory must be private")
            with ensure_directory(exchange) as remote:
                for name in ("Tasks", "Reports"):
                    with ensure_directory(name, remote):
                        pass
                if args.mode == "agents":
                    for agent in AGENTS:
                        with ensure_directory(agent, remote) as base:
                            for name in ("Tasks", "Reports", "Acks"):
                                with ensure_directory(name, base):
                                    pass
                identity = os.fstat(remote)
                initialize(root, args.mode, (identity.st_dev, identity.st_ino))
            print("INITIALIZED")
            return 0
        if args.file_provider:
            enable_cloud_reads()
        result = tick(root, exchange, single=args.mode != "uuid", agents=args.mode == "agents")
        print(result)
        return 0 if result in ("OK", "STOP", "BUSY") else 1
    except (OSError, ValueError) as err:
        print(f"Storage unavailable: {err.__class__.__name__}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
