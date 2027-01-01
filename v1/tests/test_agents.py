import json
import sqlite3
import tempfile
import threading
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import agents_queue as aq
import core


class Multi(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.drive = self.root / 'Drive'
        (self.root / 'logs').mkdir(mode=0o700)
        for agent in ('', *aq.AGENTS):
            for key in ('Tasks', 'Reports', 'Acks'):
                (self.drive / agent / key).mkdir(parents=True)
        core.initialize(self.root)
        self.enterContext(patch.object(core, 'STABLE', 0))
        self.enterContext(patch.object(aq.os, 'getloadavg', return_value=(0, 0, 0)))

    def submit(self, agent='ChatGPT', uid=None, barrier=None):
        uid = uid or str(uuid.uuid4())
        now = datetime.now(UTC)
        job = dict(version=1, id=uid, agent=agent, project='VegaRunner',
                   created_at=now.strftime('%Y-%m-%dT%H:%M:%SZ'),
                   expires_at=(now+timedelta(minutes=30)).strftime('%Y-%m-%dT%H:%M:%SZ'),
                   operation='ping', params={'nonce': uuid.uuid4().hex})
        path = self.drive / agent / 'Tasks' / (uid+'.json')
        if barrier:
            barrier.wait(timeout=15)
        path.write_text(json.dumps(job))
        return path

    def tick(self, count=1):
        for _ in range(count):
            self.assertEqual(core.tick(self.root, self.drive, single=True, agents=True), 'OK')

    def states(self):
        with closing(sqlite3.connect(self.root / 'logs' / core.DB)) as db:
            return dict(db.execute('SELECT state,count(*) FROM jobs GROUP BY state'))

    def reports(self):
        return list(self.drive.glob('*/Reports/*.json'))

    def test_100_simultaneous(self):
        b = threading.Barrier(100)
        with ThreadPoolExecutor(max_workers=100) as pool:
            inputs = list(pool.map(lambda n: self.submit(aq.AGENTS[n%4], barrier=b), range(100)))
        with patch.object(core, 'execute', wraps=core.execute) as run:
            self.tick()
            self.assertEqual(self.states(), {'observing':100})
            self.tick()
            self.assertEqual(self.states(), {'delivered':10,'received':90})
            self.tick(9)
            self.assertEqual(self.states(), {'delivered':100})
            self.assertEqual(len(self.reports()), 100)
            for p in inputs:
                request = json.loads(p.read_text())
                reply = json.loads((p.parent.parent/'Reports'/p.name).read_text())
                self.assertEqual(reply['result'], request['params'])
                self.assertEqual(reply['recipient'], request['agent'])
                self.assertEqual(reply['id'], request['id'])
                self.assertEqual(reply['project'], request['project'])
            self.tick(2)
            self.assertEqual(run.call_count, 100)

    def test_busy_and_recovery(self):
        self.submit()
        for name in ('ChatGPT','Codex'):
            (self.root / ('BUSY-'+name)).touch()
        self.tick(2)
        self.assertEqual(self.states(), {'pending':1})
        (self.root/'BUSY-Codex').unlink()
        self.tick()
        p, = self.reports()
        self.assertEqual(p.parent.parent.name, 'Codex')
        (self.root/'BUSY-ChatGPT').unlink()
        saved = p.read_bytes()
        p.unlink()
        with patch.object(core,'execute') as execute:
            self.tick()
            execute.assert_not_called()
        self.assertEqual(p.read_bytes(), saved)
        self.assertEqual(len(self.reports()), 1)

    def test_fallback_crossed_receipts(self):
        (self.root / 'BUSY-ChatGPT').touch()
        tasks = [self.submit(sender) for sender in ('ChatGPT', 'Codex')]
        self.tick(2)
        target = self.drive / 'Codex'
        replies = [json.loads((target / 'Reports' / t.name).read_text()) for t in tasks]
        self.assertEqual([r['agent'] for r in replies], ['ChatGPT', 'Codex'])
        (self.root / 'BUSY-ChatGPT').unlink()
        with patch.object(core, 'execute') as run:
            for receipts, expected in ((replies[::-1], 'delivered'), (replies, 'acknowledged')):
                for task, reply in zip(tasks, receipts):
                    ack = dict(id=task.stem, agent='Codex', receipt=reply['receipt'])
                    (target / 'Acks' / task.name).write_text(json.dumps(ack))
                self.tick()
                self.assertEqual(self.states(), {expected: 2})
                self.assertEqual(len(self.reports()), 2)
            run.assert_not_called()

    def test_ack_and_archive(self):
        self.submit()
        self.tick(2)
        p, = self.reports()
        report = json.loads(p.read_text())
        ack = p.parent.parent / 'Acks' / p.name
        data = dict(id=report['id'],agent='ChatGPT',receipt='wrong')
        ack.write_text(json.dumps(data))
        self.tick()
        self.assertEqual(self.states(), {'delivered':1})
        data['receipt'] = report['receipt']
        ack.write_text(json.dumps(data))
        self.tick()
        self.assertEqual(self.states(), {'acknowledged':1})
        with patch.object(aq, 'KEEP', 0):
            self.tick()
        self.assertEqual(self.states(), {'archived':1})
        self.assertTrue(p.exists())

    def test_crash(self):
        self.submit()
        self.tick()
        with patch.object(core, 'execute', side_effect=SystemExit), self.assertRaises(SystemExit):
            self.tick()
        self.tick()
        self.assertEqual(json.loads(self.reports()[0].read_text())['code'], 'INTERRUPTED')

    def test_conflict_and_capacity(self):
        p = self.submit()
        self.submit('Codex', p.stem)
        self.submit('Agent-03')
        with patch.object(aq, 'CAPACITY', 1):
            self.tick(4)
            self.assertEqual(len(self.reports()), 1)
        self.tick(3)
        self.assertEqual(len(self.reports()), 2)

    def test_low_disk(self):
        self.submit()
        with patch.object(aq, 'MIN_FREE', 2**63):
            self.tick(2)
        self.assertEqual(self.states(), {})
        self.tick(2)
        self.assertEqual(self.states(), {'delivered':1})

    def test_untrusted_envelopes(self):
        p = self.submit()
        job = json.loads(p.read_text())
        job['agent'] = 'Codex'
        p.write_text(json.dumps(job))
        q = self.submit()
        q.unlink()
        q.symlink_to(p)
        self.tick(2)
        self.assertFalse(self.reports())

    def test_one_channel_offline(self):
        (self.drive/'Codex'/'Reports').rmdir()
        self.submit()
        self.tick(2)
        self.assertEqual(len(self.reports()),1)

    def test_coexistence(self):
        a = self.submit()
        legacy = self.submit('Codex')
        data = json.loads(legacy.read_text())
        legacy.unlink()
        del data['agent'], data['project']
        data['ack'] = None
        (self.drive / 'Tasks/Task.json').write_text(json.dumps(data))
        self.tick(3)
        self.assertEqual(self.states(), {'delivered':2})
        self.assertEqual(json.loads((self.drive / 'Reports/Report.json').read_text())['id'],data['id'])
        self.assertEqual(self.reports()[0].stem,a.stem)

    def test_crash_after_publication(self):
        self.submit()
        self.tick()
        original = aq.publish
        def interrupted(*args):
            self.assertTrue(original(*args))
            raise SystemExit
        with patch.object(aq, 'publish', interrupted), self.assertRaises(SystemExit):
            self.tick()
        saved = self.reports()[0].read_bytes()
        with patch.object(core, 'execute') as execute:
            self.tick()
            execute.assert_not_called()
        self.assertEqual(self.reports()[0].read_bytes(), saved)
        self.assertEqual(self.states(), {'delivered':1})

    def test_queued_copy(self):
        p = self.submit()
        with patch.object(aq, 'available', return_value=False):
            self.tick(2)
        p.unlink()
        self.tick()
        self.assertEqual(self.reports()[0].stem, p.stem)

    def test_high_load(self):
        for _ in range(5):
            self.submit()
        with patch.object(aq.os, 'getloadavg', return_value=(1000000, 0, 0)):
            self.tick(2)
        self.assertEqual(self.states(), {'delivered':1,'received':4})
        self.tick()
        self.assertEqual(self.states(), {'delivered':5})
