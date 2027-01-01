"""Real CLI local ping, acknowledgement and replay, isolated from existing data."""
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import UTC, datetime, timedelta

RUNNER = Path(__file__).resolve().parent / "v1" / "runner.py"


def require(condition):
    if not condition:
        raise RuntimeError("Demo verification failed")


def main():
    with tempfile.TemporaryDirectory(prefix="vega-demo-") as folder:
        root = Path(folder).resolve()
        state, exchange = root / "state", root / "exchange"
        cli = [sys.executable, "-I", "-B", str(RUNNER)]
        args = ["--state-dir", str(state), "--exchange-dir", str(exchange), "--mode", "agents"]
        def call(action):
            result = subprocess.run(cli + [action] + args, check=True, text=True,
                                    capture_output=True, timeout=40)
            return result.stdout.strip()
        require(call("init") == "INITIALIZED")
        uid = str(uuid.uuid4())
        nonce = secrets.token_hex(16)
        now = datetime.now(UTC)
        job = {"version":1,"id":uid,"agent":"Agent-03","project":"demo",
               "operation":"ping","params":{"nonce":nonce},
               "created_at":now.strftime("%Y-%m-%dT%H:%M:%SZ"),
               "expires_at":(now+timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")}
        input_path = exchange / "Agent-03/Tasks" / (uid+".json")
        input_path.write_text(json.dumps(job))
        out = exchange / "Agent-03/Reports" / (uid+".json")
        require(call("tick") == "OK" and not out.exists())
        time.sleep(30.2)
        require(call("tick") == "OK")
        payload = out.read_bytes()
        report = json.loads(payload)
        require(report["id"] == uid and report["code"] == "OK")
        require(report["result"] == {"nonce":nonce})
        require(report["project"] == "demo" and report["recipient"] == "Agent-03")
        ack = exchange / "Agent-03/Acks" / (uid+".json")
        ack.write_text(json.dumps({"id":uid,"agent":"Agent-03","receipt":report["receipt"]}))
        require(call("tick") == "OK")
        with sqlite3.connect(state / "logs/vega-v1.sqlite") as db:
            require(db.execute("SELECT state FROM jobs WHERE id=?", (uid,)).fetchone() == ("acknowledged",))
            require(db.execute("SELECT count(*) FROM jobs WHERE id=?", (uid,)).fetchone() == (1,))
        require(call("tick") == "OK" and out.read_bytes() == payload)
        print("PASS: CLI initialization, 30s observation, ping, receipt acknowledgement, replay")
if __name__ == "__main__":
    main()
