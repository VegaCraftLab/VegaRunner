"""Durable inboxes for diagnostic clients. No model calls or arbitrary paths."""
import hashlib
import heapq
import json
import os
import re
import time
from contextlib import ExitStack

from integrations import directory, publish, read
from security import NAME, unique, response, validate

AGENTS = ('ChatGPT', 'Codex', 'Agent-03', 'Agent-04')
BACKUP = {'ChatGPT': 'Codex', 'Codex': 'ChatGPT'}
KEEP = 7 * 86400
MIN_FREE = 256 * 1024 * 1024
CAPACITY = 1000
PROJECT = re.compile('[A-Za-z0-9][A-Za-z0-9_.-]{0,63}')


def prepare(db):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS routes(
            id TEXT PRIMARY KEY, sender TEXT NOT NULL, project TEXT NOT NULL,
            target TEXT, confirmed REAL, checked REAL DEFAULT 0, body BLOB);
        CREATE TABLE IF NOT EXISTS cursors(agent TEXT PRIMARY KEY, name TEXT);
        CREATE INDEX IF NOT EXISTS routes_checked ON routes(confirmed,checked);
        CREATE INDEX IF NOT EXISTS job_status ON jobs(state);
    """)


def available(local, agent):
    # Busy is explicit, never inferred from a delayed receipt.
    try:
        os.stat('BUSY-' + agent, dir_fd=local, follow_symlinks=False)
    except FileNotFoundError:
        return True
    return False


def choose(local, sender, online):
    for candidate in (sender, BACKUP.get(sender)):
        if candidate in online and available(local, candidate):
            return candidate
    return None


def parse(raw, uid, sender):
    try:
        data = json.loads(raw.decode('utf-8'), object_pairs_hook=unique)
        project = data.pop('project')
        if (data.pop('agent') != sender or data['id'] != uid
                or not PROJECT.fullmatch(project) or len(raw) > 4096):
            return None
        body = json.dumps(data, allow_nan=False, separators=(',', ':')).encode()
        return project, body
    except (ValueError, AttributeError, KeyError, TypeError, RecursionError):
        return None


def accept(db, sender, folder, check, log, stable, room):
    row = db.execute('SELECT name FROM cursors WHERE agent=?', (sender,)).fetchone()
    last = row[0] if row else ''
    with os.scandir(folder) as entries:
        files = heapq.nsmallest(25, (e.name for e in entries if NAME.fullmatch(e.name)),
                                key=lambda name: (name <= last, name))
    for name in files:
        check()
        uid = name[:-5]
        row = db.execute('SELECT state,fingerprint,seen FROM jobs WHERE id=?', (uid,)).fetchone()
        if row and row[0] != 'observing':
            if not row[1].startswith(sender + ':'):
                log.warning('%s UUID_CONFLICT', uid)
            continue
        if not row and room <= 0:
            log.warning('AGENT_QUEUE_LIMIT')
            continue
        try:
            raw, stat = read(folder, name, 4096)
        except OSError:
            log.warning('%s UNREADABLE', uid)
            continue
        parsed = parse(raw, uid, sender)
        if parsed is None:
            log.warning('%s INVALID_ENVELOPE', uid)
            continue
        project, body = parsed
        stamp = f'{sender}:{hashlib.sha256(raw).hexdigest()}:{stat.st_mtime_ns}'
        now = time.time()
        if row and not row[1].startswith(sender + ':'):
            log.warning('%s UUID_CONFLICT', uid)
            continue
        if not row or stamp != row[1] or now < row[2]:
            if not row:
                room -= 1
            db.execute("INSERT OR REPLACE INTO jobs(id,fingerprint,seen,state) VALUES(?,?,?,'observing')",
                       (uid, stamp, now))
        elif now - row[2] >= stable:
            check()
            # Persist only validated parameters. Check expiry again at execution.
            job, code = validate(body, uid, now)
            db.execute('BEGIN IMMEDIATE')
            db.execute('INSERT INTO routes(id,sender,project,body) VALUES(?,?,?,?)',
                       (uid, sender, project, body if job else None))
            if job:
                db.execute("UPDATE jobs SET state='received' WHERE id=?", (uid,))
            else:
                db.execute("UPDATE jobs SET state='pending',payload=? WHERE id=?",
                           (response(uid, None, code), uid))
            db.commit()
            log.info('%s RECEIVED %s', uid, sender)
    if files:
        db.execute('INSERT OR REPLACE INTO cursors VALUES(?,?)', (sender, files[-1]))
    return room


def verify_ack(folder, uid, data, target):
    try:
        raw, _ = read(folder, uid + '.json', 1024)
        ack = json.loads(raw.decode('utf-8'), object_pairs_hook=unique)
        return ack == dict(id=uid, agent=target, receipt=json.loads(data)['receipt'])
    except (OSError, ValueError, RecursionError):
        return False


def deliver(db, channels, local, check, log):
    # Rotate through the oldest checked records. Never reassign a published reply.
    for state, limit in (('pending', 10), ('delivered', 50)):
        rows = db.execute("""SELECT id,sender,project,target,payload FROM routes JOIN jobs USING(id)
            WHERE state=? AND confirmed IS NULL ORDER BY checked,routes.rowid LIMIT ?""",
                          (state, limit)).fetchall()
        for uid, sender, project, target, data in rows:
            check()
            db.execute('UPDATE routes SET checked=? WHERE id=?', (time.time(), uid))
            if target is None:
                target = choose(local, sender, channels)
                if not target:
                    continue
                reply = json.loads(data)
                reply.update(agent=sender, project=project, recipient=target)
                data = json.dumps(reply, separators=(',', ':')).encode()
                if len(data) > 8192:
                    log.warning('%s TOO_LARGE', uid)
                    continue
                db.execute('BEGIN IMMEDIATE')
                db.execute('UPDATE routes SET target=?,body=NULL WHERE id=?', (target, uid))
                db.execute('UPDATE jobs SET payload=? WHERE id=?', (data, uid))
                db.commit()
            if target not in channels:
                continue
            _, out, acks = channels[target]
            name = uid + '.json'
            try:
                try:
                    actual = read(out, name, 8192)[0]
                except FileNotFoundError:
                    check()
                    db.execute('UPDATE jobs SET attempt=attempt+1 WHERE id=?', (uid,))
                    if not publish(out, name, data, check):
                        log.warning('%s REPORT_CONFLICT', uid)
                        continue
                    actual = read(out, name, 8192)[0]
                if actual != data:
                    log.warning('%s REPORT_CONFLICT', uid)
                    continue
                if state == 'pending':
                    db.execute("UPDATE jobs SET state='delivered' WHERE id=?", (uid,))
                    log.info('%s LOCAL_VERIFIED %s', uid, target)
                if verify_ack(acks, uid, data, target):
                    db.execute('BEGIN IMMEDIATE')
                    db.execute('UPDATE routes SET confirmed=? WHERE id=?', (time.time(), uid))
                    db.execute("UPDATE jobs SET state='acknowledged' WHERE id=?", (uid,))
                    db.commit()
                    log.info('%s ACKNOWLEDGED', uid)
            except OSError:
                log.warning('%s DELIVERY_RETRY', uid)


def run(db, folders, remote, check, log, dispatch, stable, history, limit=10):
    prepare(db)
    now = time.time()
    db.execute("DELETE FROM jobs WHERE state='observing' AND seen<?", (now - 86400,))
    db.execute("""UPDATE jobs SET state='archived' WHERE state='acknowledged'
                AND id IN (SELECT id FROM routes WHERE confirmed<=?)""", (now - KEEP,))
    for uid, in db.execute("SELECT id FROM routes JOIN jobs USING(id) WHERE state='running'").fetchall():
        db.execute("UPDATE jobs SET state='pending',payload=? WHERE id=?",
                   (response(uid, None, 'INTERRUPTED'), uid))
        log.warning('%s INTERRUPTED', uid)
    with ExitStack() as stack:
        channels = {}
        for agent in AGENTS:
            try:
                base = stack.enter_context(directory(agent, remote))
                channels[agent] = tuple(stack.enter_context(directory(key, base))
                                        for key in ('Tasks', 'Reports', 'Acks'))
            except OSError:
                log.warning('CHANNEL_UNAVAILABLE %s', agent)
        local = folders['project']
        if not channels:
            raise OSError
        free = os.fstatvfs(local)
        if free.f_bavail * free.f_frsize < MIN_FREE:
            log.warning('LOW_DISK')
            return
        total = db.execute('SELECT count(*) FROM jobs').fetchone()[0]
        active = db.execute("SELECT count(*) FROM routes WHERE confirmed IS NULL").fetchone()[0]
        active += db.execute("SELECT count(*) FROM jobs WHERE state='observing'").fetchone()[0]
        room = min(history - total, CAPACITY - active)
        for agent, (tasks, _, _) in channels.items():
            room = accept(db, agent, tasks, check, log, stable, room)
        if os.getloadavg()[0] > 2 * (os.cpu_count() or 1):
            limit = min(1, limit)
        rows = db.execute("""SELECT id,body FROM routes JOIN jobs USING(id)
            WHERE state='received' ORDER BY routes.rowid LIMIT ?""", (limit,)).fetchall()
        for uid, body in rows:
            dispatch(db, uid, body, folders, check, log)
        deliver(db, channels, local, check, log)
