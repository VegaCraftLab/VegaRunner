"""Release-gate CLI tests: directory containment and immutable ledger binding."""
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

RUNNER = Path(__file__).resolve().parents[1] / 'runner.py'


class ReleaseSecurity(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.state = self.root / 'state'
        self.exchange = self.root / 'exchange'
        self.unrelated = self.root / 'untouched'
        self.unrelated.mkdir()

    def cli(self, action, mode='agents', state=None, exchange=None):
        return subprocess.run(
            [sys.executable, '-I', '-B', str(RUNNER), action, '--mode', mode,
             '--state-dir', str(state or self.state),
             '--exchange-dir', str(exchange or self.exchange)],
            capture_output=True, text=True, timeout=15)

    def init(self, mode='agents'):
        self.assertEqual(self.cli('init', mode).returncode, 0)

    def test_state_symlink_rejected_before_mutation(self):
        self.state.symlink_to(self.unrelated, target_is_directory=True)
        self.assertNotEqual(self.cli('init').returncode, 0)
        self.assertFalse(self.exchange.exists())
        self.assertEqual(list(self.unrelated.iterdir()), [])

    def test_exchange_ancestor_symlink_rejected_before_mutation(self):
        self.exchange.symlink_to(self.unrelated, target_is_directory=True)
        self.assertNotEqual(self.cli('init', exchange=self.exchange / 'nested').returncode, 0)
        self.assertFalse(self.state.exists())
        self.assertEqual(list(self.unrelated.iterdir()), [])

    def test_nested_route_symlink_rejected_before_mutation(self):
        agent = self.exchange / 'Agent-03'
        agent.mkdir(parents=True)
        (agent / 'Reports').symlink_to(self.unrelated, target_is_directory=True)
        self.assertNotEqual(self.cli('init').returncode, 0)
        self.assertFalse(self.state.exists())
        self.assertEqual(list(self.unrelated.iterdir()), [])

    def test_overlap_rejected(self):
        self.assertNotEqual(self.cli('init', exchange=self.state / 'sub').returncode, 0)
        self.assertFalse(self.state.exists())
        self.assertNotEqual(self.cli('init', exchange=self.root / 'STATE' / 'sub').returncode, 0)
        self.assertFalse(self.state.exists())

    def test_insecure_state_directory_rejected(self):
        self.state.mkdir(mode=0o755)
        self.state.chmod(0o755)
        self.assertNotEqual(self.cli('init').returncode, 0)
        self.assertFalse(self.exchange.exists())
        self.assertEqual(list(self.state.iterdir()), [])

    def test_mode_change_does_not_route_pending_agent_report(self):
        self.init()
        uid = str(uuid.uuid4())
        now = datetime.now(UTC)
        envelope = {'version': 1, 'id': uid, 'agent': 'Agent-03', 'project': 'demo',
                    'operation': 'ping', 'params': {'nonce': uuid.uuid4().hex},
                    'created_at': now.strftime('%Y-%m-%dT%H:%M:%SZ'),
                    'expires_at': (now + timedelta(minutes=5)).strftime('%Y-%m-%dT%H:%M:%SZ')}
        (self.exchange / 'Agent-03' / 'Tasks' / (uid + '.json')).write_text(json.dumps(envelope))
        self.assertEqual(self.cli('tick').returncode, 0)
        dbpath = self.state / 'logs' / 'vega-v1.sqlite'
        with sqlite3.connect(dbpath) as db:
            db.execute("UPDATE jobs SET state='pending',payload=? WHERE id=?", (b'private test', uid))
        self.assertNotEqual(self.cli('tick', 'uuid').returncode, 0)
        self.assertEqual(list((self.exchange / 'Reports').iterdir()), [])
        with sqlite3.connect(dbpath) as db:
            self.assertEqual(db.execute('SELECT state FROM jobs WHERE id=?', (uid,)).fetchone(), ('pending',))

    def test_exchange_change_rejected(self):
        self.init('uuid')
        other = self.root / 'other'
        (other / 'Tasks').mkdir(parents=True)
        (other / 'Reports').mkdir()
        self.assertNotEqual(self.cli('tick', 'uuid', exchange=other).returncode, 0)
        self.assertEqual(list((other / 'Reports').iterdir()), [])
        self.assertEqual(self.cli('tick', 'uuid').returncode, 0)

    def test_non_new_state_ledger_not_reinitialized(self):
        self.init('uuid')
        existing = self.state / 'logs' / 'vega-v1.sqlite'
        snapshot = existing.read_bytes()
        self.assertNotEqual(self.cli('init', 'single').returncode, 0)
        self.assertEqual(existing.read_bytes(), snapshot)

    def test_mixed_slash_anchor_preflight(self):
        nested = self.state / 'exchange'
        double_state = '/' + str(self.state)
        double_nested = '/' + str(nested)
        for state, exchange in ((self.state,double_nested), (double_state,nested),
                                (nested,double_state), (double_nested,self.state),
                                (self.state,double_state), (self.state,self.state),
                                (nested,self.state)):
            with self.subTest(state=str(state), exchange=str(exchange)):
                self.assertNotEqual(self.cli('init', state=state, exchange=exchange).returncode, 0)
                self.assertFalse(self.state.exists())

    def test_replacement_at_same_exchange_path_rejected(self):
        self.init('uuid')
        original = self.root / 'old_exchange'
        self.exchange.rename(original)
        (self.exchange / 'Tasks').mkdir(parents=True)
        (self.exchange / 'Reports').mkdir()
        self.assertNotEqual(self.cli('tick', 'uuid').returncode, 0)
        self.assertEqual(list((self.exchange / 'Reports').iterdir()), [])
        self.assertEqual(self.cli('tick', 'uuid', exchange=original).returncode, 0)

    def test_insecure_existing_logs_rejected(self):
        self.state.mkdir(mode=0o700)
        logs = self.state / 'logs'
        logs.mkdir(mode=0o755)
        logs.chmod(0o755)
        self.assertNotEqual(self.cli('init').returncode, 0)
        self.assertFalse(self.exchange.exists())
        self.assertFalse((logs / 'vega-v1.sqlite').exists())
