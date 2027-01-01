import json
import os
import sqlite3
import tempfile
import time
import unittest
import uuid
from datetime import datetime, UTC, timedelta
from pathlib import Path
from unittest.mock import patch

import core
from security import OPS, response


class Queue(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.drive = self.root / 'Drive'
        self.tasks = self.drive / 'Tasks'
        self.out = self.drive / 'Reports'
        self.logs = self.root / 'logs'
        for folder in (self.tasks, self.out, self.logs):
            folder.mkdir(parents=True, mode=0o700)
        core.initialize(self.root)
        self.enterContext(patch.object(core, 'STABLE', 0))

    def send(self, op='ping', **changes):
        uid = str(uuid.uuid4())
        now = datetime.now(UTC)
        def stamp(offset):
            return (now + timedelta(seconds=offset)).strftime('%Y-%m-%dT%H:%M:%SZ')
        job = dict(id=uid, version=1, operation=op, created_at=stamp(-10),
                   expires_at=stamp(600), params={'nonce': uuid.uuid4().hex} if op == 'ping' else {})
        job.update(changes)
        path = self.tasks / (uid + '.json')
        path.write_text(json.dumps(job))
        return path

    def cycle(self, expected='OK'):
        self.assertEqual(core.tick(self.root, self.drive), expected)

    def get(self, path):
        return json.loads((self.out / path.name).read_bytes())

    def test_operations(self):
        jobs = [self.send(op) for op in OPS]
        self.cycle()
        self.assertFalse(list(self.out.iterdir()))
        self.cycle()
        for p in jobs:
            data = self.get(p)
            self.assertEqual(data['code'], 'OK', data)
            self.assertEqual(data['id'], p.stem)
            if data['operation'] == 'ping':
                self.assertEqual(data['result'], json.loads(p.read_text())['params'])
            if data['operation'] == 'directories':
                self.assertTrue(all(data['result'].values()))

    def test_rejections(self):
        bad = self.send()
        bad.write_text('{')
        duplicate = self.send()
        duplicate.write_text('{"version":1,' + duplicate.read_text()[1:])
        big = self.send()
        big.write_bytes(b' ' * 4097)
        invalid = [bad, duplicate, big, self.send(version=True), self.send(params={'path':'../secret'}),
                   self.send(command='echo FAKE_SECRET'), self.send(id='../outside')]
        unknown = self.send('shell')
        expired = self.send(expires_at=(datetime.now(UTC)-timedelta(seconds=2)).strftime('%Y-%m-%dT%H:%M:%SZ'))
        self.cycle()
        self.cycle()
        for p in invalid:
            self.assertEqual(self.get(p)['code'], 'INVALID')
        self.assertEqual(self.get(unknown)['code'], 'UNSUPPORTED')
        self.assertEqual(self.get(expired)['code'], 'EXPIRED')
        for p in [*self.out.iterdir(), self.logs / 'v1.log']:
            self.assertNotIn(b'FAKE_SECRET', p.read_bytes())

    @unittest.skipUnless(os.getenv('VEGA_REAL_TIME'), 'optional 30s clock test')
    def test_real_time(self):
        with patch.object(core, 'STABLE', 30):
            path = self.send()
            self.cycle()
            self.cycle()
            self.assertFalse(list(self.out.iterdir()))
            time.sleep(30.1)
            self.cycle()
            self.assertEqual(self.get(path)['result'], json.loads(path.read_text())['params'])

    def test_restart_pending_and_duplicate(self):
        p = self.send()
        self.cycle()
        with patch.object(core, 'publish', side_effect=OSError):
            self.cycle()
        self.assertFalse(list(self.out.iterdir()))
        with patch.object(core, 'execute') as call:
            self.cycle()
            first = self.get(p)
            p.write_text('{}')
            self.cycle()
            call.assert_not_called()
            self.assertEqual(self.get(p), first)
            self.assertEqual(first['code'], 'OK')

    def test_crash(self):
        p = self.send()
        self.cycle()
        with patch.object(core, 'execute', side_effect=SystemExit), self.assertRaises(SystemExit):
            self.cycle()
        self.cycle()
        self.assertEqual(self.get(p)['code'], 'INTERRUPTED')

    def test_stop(self):
        p = self.send()
        for root in (self.drive, self.root):
            marker = root / 'STOP'
            marker.touch()
            self.cycle('STOP')
            marker.unlink()
        self.cycle()
        def slow(*args):
            marker.touch()
            time.sleep(1)
        with patch.object(core, 'execute', slow):
            self.cycle('STOP')
        self.assertFalse(list(self.out.iterdir()))
        marker.unlink()
        self.cycle()
        self.assertEqual(self.get(p)['code'], 'INTERRUPTED')

    def test_timeout(self):
        p = self.send()
        self.cycle()
        with patch.object(core, 'LIMIT', .15), patch.object(core, 'execute', lambda *_: time.sleep(2)):
            start = time.monotonic()
            self.cycle()
            self.assertLess(time.monotonic()-start, 1)
        self.assertEqual(self.get(p)['code'], 'TIMEOUT')

    def test_links(self):
        p = self.send()
        outside = self.root / 'outside'
        p.rename(outside)
        p.symlink_to(outside)
        q = self.send()
        (self.out / q.name).symlink_to(outside)
        saved = outside.read_bytes()
        self.cycle()
        self.cycle()
        self.assertEqual(saved, outside.read_bytes())
        self.assertFalse((self.out / p.name).exists())
        self.assertTrue((self.out / q.name).is_symlink())
        self.tasks.rename(self.root / 'elsewhere')
        self.tasks.symlink_to(self.root / 'elsewhere')
        self.cycle('UNAVAILABLE')

    def test_conflict(self):
        p = self.send()
        f = self.out / p.name
        f.write_text('existing')
        self.cycle()
        self.cycle()
        self.assertEqual(f.read_text(), 'existing')
        f.unlink()
        self.cycle()
        self.assertEqual(self.get(p)['code'], 'OK')

    def test_storage(self):
        p = self.send()
        self.cycle()
        self.drive.rename(self.root / 'offline')
        self.cycle('UNAVAILABLE')
        (self.root / 'offline').rename(self.drive)
        self.cycle()
        self.assertEqual(self.get(p)['code'], 'OK')
        (self.logs / core.DB).rename(self.root / 'backup')
        self.cycle('UNAVAILABLE')
        self.assertFalse((self.logs / core.DB).exists())

    def test_instance(self):
        with (self.logs / 'v1.lock').open('w') as f:
            core.fcntl.flock(f, core.fcntl.LOCK_EX)
            self.cycle('BUSY')

    def test_limits(self):
        for _ in range(12):
            self.send()
        self.cycle()
        self.cycle()
        self.assertEqual(len(list(self.out.iterdir())), 10)
        self.cycle()
        self.assertEqual(len(list(self.out.iterdir())), 12)
        data = response(str(uuid.uuid4()), 'ping', 'OK', 1, 'x'*9000)
        self.assertEqual(json.loads(data)['code'], 'TOO_LARGE')

    def test_delayed(self):
        p = self.send()
        saved = p.read_bytes()
        p.write_bytes(saved[:20])
        self.cycle()
        p.write_bytes(saved)
        self.cycle()
        self.assertFalse(list(self.out.iterdir()))
        self.cycle()
        self.assertEqual(self.get(p)['code'], 'OK')

    def test_published_before_crash(self):
        p = self.send()
        self.cycle()
        publish = core.publish
        def crash(*args):
            self.assertTrue(publish(*args))
            raise SystemExit
        with patch.object(core, 'publish', crash), self.assertRaises(SystemExit):
            self.cycle()
        first = self.get(p)
        self.cycle()
        self.assertEqual(first, self.get(p))
        with sqlite3.connect(self.logs / core.DB) as db:
            self.assertEqual(db.execute('SELECT state FROM jobs').fetchone(), ('delivered',))
        db.close()

    def test_hardlink_and_log_link(self):
        p = self.send()
        os.link(p, self.root / 'copy')
        self.cycle()
        self.cycle()
        self.assertFalse(list(self.out.iterdir()))
        log = self.logs / 'v1.log'
        log.unlink()
        log.symlink_to(p)
        self.cycle('UNAVAILABLE')

    def test_failure_redaction(self):
        p = self.send()
        self.cycle()
        with patch.object(core, 'execute', side_effect=RuntimeError('FAKE_SECRET')):
            self.cycle()
        self.assertEqual(self.get(p)['code'], 'INTERNAL')
        for f in (self.logs / 'v1.log', self.out / p.name):
            self.assertNotIn('FAKE_SECRET', f.read_text())

    def test_cloud_read_timer(self):
        self.send()
        self.send()
        original = core.read
        def inspect(*args):
            remaining, interval = core.signal.getitimer(core.signal.ITIMER_REAL)
            self.assertGreater(remaining, 0)
            self.assertEqual(interval, 0)
            return original(*args)
        with patch.object(core, 'read', inspect):
            self.cycle()
            self.cycle()
        self.assertEqual(len(list(self.out.iterdir())), 2)

    def test_verify_before_delivery(self):
        p = self.send()
        self.cycle()
        with patch.object(core, 'publish', return_value=True):
            self.cycle()
        self.assertFalse((self.out / p.name).exists())
        self.assertNotIn('LOCAL_VERIFIED', (self.logs / 'v1.log').read_text())
        with patch.object(core, 'execute') as execute:
            self.cycle()
            execute.assert_not_called()
        self.assertEqual(self.get(p)['result'], json.loads(p.read_text())['params'])
        self.assertIn(p.stem + ' LOCAL_VERIFIED', (self.logs / 'v1.log').read_text())

    def test_local_mismatch(self):
        p = self.send()
        self.cycle()
        def incorrect(*args):
            (self.out / p.name).write_bytes(b'{}')
            return True
        with patch.object(core, 'publish', incorrect):
            self.cycle()
        self.cycle()
        self.assertEqual(self.get(p), {})
        self.assertIn('REPORT_CONFLICT', (self.logs / 'v1.log').read_text())
        self.assertNotIn('LOCAL_VERIFIED', (self.logs / 'v1.log').read_text())

    def test_queue_limit_drains(self):
        self.send()
        self.send()
        with patch.object(core, 'MAX_ACTIVE', 1):
            self.cycle()
            self.cycle()
            self.assertEqual(len(list(self.out.iterdir())), 1)
            self.cycle()
            self.cycle()
            self.assertEqual(len(list(self.out.iterdir())), 2)

    def test_retention(self):
        first = self.send()
        self.cycle()
        self.cycle()
        old = self.get(first)
        second = self.send()
        with patch.object(core, 'MAX_HISTORY', 1):
            self.cycle()
            self.cycle()
            self.assertFalse((self.out / second.name).exists())
            self.assertEqual(old, self.get(first))
        self.cycle()
        self.cycle()
        self.assertEqual(self.get(second)['code'], 'OK')

    def submit(self, ack=None, op='ping', **extra):
        p = self.send(op, **extra)
        job = json.loads(p.read_text())
        p.unlink()
        job['ack'] = ack
        (self.tasks / 'Task.json').write_text(json.dumps(job))
        return job

    def single(self, expected='OK'):
        self.assertEqual(core.tick(self.root, self.drive, single=True), expected)

    def reply(self):
        return json.loads((self.out / 'Report.json').read_bytes())

    def first(self):
        job = self.submit()
        self.single()
        self.assertFalse(list(self.out.iterdir()))
        self.single()
        self.assertEqual(self.reply()['id'], job['id'])
        self.assertEqual(self.reply()['result'], job['params'])
        return self.reply()

    def test_single_chain(self):
        previous = self.first()
        for op in sorted(OPS):
            job = self.submit(previous['receipt'], op)
            self.single()
            self.assertEqual(previous, self.reply())
            self.single()
            previous = self.reply()
            self.assertEqual(previous['id'], job['id'])
            self.assertEqual(previous['code'], 'OK')
            self.assertEqual(len(list(self.tasks.iterdir())), 1)
            self.assertEqual(len(list(self.out.iterdir())), 1)

    def test_single_ack_and_replay(self):
        first = self.first()
        old = (self.tasks / 'Task.json').read_bytes()
        with patch.object(core, 'execute') as execute:
            for ack in (None, '', 'wrong'):
                self.submit(ack)
                self.single()
                self.single()
                self.assertEqual(first, self.reply())
            execute.assert_not_called()
        self.submit(first['receipt'])
        self.single()
        self.single()
        second = self.reply()
        (self.tasks / 'Task.json').write_bytes(old)
        self.single()
        self.single()
        self.assertNotEqual(first['id'], second['id'])
        self.assertEqual(second, self.reply())

    def test_single_crash_after_publish(self):
        first = self.first()
        job = self.submit(first['receipt'])
        self.single()
        publish = core.publish
        def crash(*args):
            self.assertTrue(publish(*args))
            raise SystemExit
        with patch.object(core, 'publish', crash), self.assertRaises(SystemExit):
            self.single()
        with patch.object(core, 'execute') as execute:
            self.single()
            self.single()
            execute.assert_not_called()
        self.assertEqual(job['id'], self.reply()['id'])

    def test_single_recovery(self):
        first = self.first()
        self.submit(first['receipt'])
        self.single()
        with patch.object(core, 'execute', side_effect=SystemExit), self.assertRaises(SystemExit):
            self.single()
        self.single()
        self.assertEqual(self.reply()['code'], 'INTERRUPTED')

    def test_single_invalid_and_stop(self):
        first = self.first()
        self.submit(first['receipt'], 'shell')
        self.single()
        (self.root / 'STOP').touch()
        self.single('STOP')
        self.assertEqual(self.reply(), first)
        (self.root / 'STOP').unlink()
        self.single()
        self.assertEqual(self.reply()['code'], 'UNSUPPORTED')
        saved = self.reply()
        (self.tasks / 'Task.json').write_bytes(b'{')
        self.single()
        self.assertEqual(self.reply(), saved)

    def test_single_conflict(self):
        first = self.first()
        self.submit(first['receipt'])
        self.single()
        report = self.out / 'Report.json'
        report.write_text('unrelated')
        self.single()
        self.assertEqual(report.read_text(), 'unrelated')
        report.unlink()
        report.symlink_to(self.tasks / 'Task.json')
        self.single('UNAVAILABLE')
        self.assertTrue(report.is_symlink())

    def test_single_retry(self):
        first = self.first()
        job = self.submit(first['receipt'])
        self.single()
        with patch.object(core, 'publish', side_effect=OSError):
            self.single('UNAVAILABLE')
        self.assertEqual(first, self.reply())
        with patch.object(core, 'execute') as execute:
            self.single()
            execute.assert_not_called()
        self.assertEqual(job['id'], self.reply()['id'])
