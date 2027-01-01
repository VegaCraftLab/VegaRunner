"""One isolated poll. Call from the main thread of a dedicated process."""
import fcntl
import hashlib
import heapq
import json
import logging
import os
import signal
import sqlite3
import stat
import time
from contextlib import ExitStack, closing
from logging.handlers import RotatingFileHandler

from executor import execute
from integrations import directory, marker, publish, read, private_directory
from security import NAME, validate, response, unique

STABLE = 30
LIMIT = 5
CYCLE = 25
MAX_ACTIVE = 1000
MAX_HISTORY = 100000
DB = 'vega-v1.sqlite'


class Pause(Exception):
    pass


class Deadline(Exception):
    pass


def initialize(root, mode=None, exchange_identity=None):
    # Explicit, one-time provisioning. Normal startup must never recreate state.
    path = root / 'logs' / DB
    with directory(path.parent) as fd:
        os.close(os.open(DB, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW,
                         0o600, dir_fd=fd))
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
                CREATE TABLE jobs(id TEXT PRIMARY KEY, fingerprint TEXT, seen REAL,
                    state TEXT, payload BLOB, attempt INTEGER DEFAULT 0);
                CREATE TABLE position(last TEXT);
                INSERT INTO position VALUES('');
                CREATE TABLE configuration(mode TEXT, exchange_dev INTEGER, exchange_ino INTEGER);
                PRAGMA user_version=2;
            """)
            identity = exchange_identity or (None, None)
            db.execute("INSERT INTO configuration VALUES(?,?,?)", (mode, *identity))
            db.commit()


def finish(db, uid, payload):
    db.execute("UPDATE jobs SET state='pending', payload=? WHERE id=?", (payload, uid))


def dispatch(db, uid, raw, folders, check, log):
    check()
    db.execute("UPDATE jobs SET state='running' WHERE id=?", (uid,))
    start = time.monotonic()
    job, code = validate(raw, uid, time.time())
    result = None
    if job:
        def monitor(*_):
            check()
            if time.monotonic() - start >= LIMIT:
                raise TimeoutError
        cycle_end = time.monotonic() + signal.getitimer(signal.ITIMER_REAL)[0]
        try:
            signal.signal(signal.SIGALRM, monitor)
            signal.setitimer(signal.ITIMER_REAL, 0.1, 0.1)
            monitor()
            result = execute(job, db, folders)
            monitor()
        except TimeoutError:
            code = 'TIMEOUT'
        except (Pause, Deadline):
            raise
        except Exception:
            code = 'INTERNAL'
        finally:
            signal.signal(signal.SIGALRM, check)
            signal.setitimer(signal.ITIMER_REAL, max(0.001, cycle_end - time.monotonic()))
    elapsed = int((time.monotonic() - start) * 1000)
    finish(db, uid, response(uid, job and job['operation'], code, elapsed, result))
    log.info('%s %s %d', uid, code, elapsed)


def poll(db, folders, check, log):
    for uid, in db.execute("SELECT id FROM jobs WHERE state='running'").fetchall():
        finish(db, uid, response(uid, None, 'INTERRUPTED'))
        log.warning('%s INTERRUPTED', uid)
    tasks = folders['Tasks']
    # Keep expired observations from taking up the entire admission budget.
    # Only unclaimed IDs may be removed. Never forget an executed UUID.
    db.execute("DELETE FROM jobs WHERE state='waiting' AND seen < ?", (time.time() - 86400,))
    total, active = db.execute(
        "SELECT count(*),count(*) FILTER(WHERE state!='delivered') FROM jobs"
    ).fetchone()
    slots = min(MAX_HISTORY - total, MAX_ACTIVE - active)
    warned = False
    last, = db.execute('SELECT last FROM position').fetchone()
    # Bound memory even when the sync folder has a large backlog.
    with os.scandir(tasks) as entries:
        batch = heapq.nsmallest(100, (e.name for e in entries if NAME.fullmatch(e.name)),
                               key=lambda n: (n <= last, n))
    count = 0
    for name in batch:
        check()
        db.execute('UPDATE position SET last=?', (name,))
        uid = name[:-5]
        row = db.execute('SELECT state,fingerprint,seen FROM jobs WHERE id=?', (uid,)).fetchone()
        if not row and slots <= 0:
            if not warned:
                log.warning('QUEUE_LIMIT')
                warned = True
            continue
        try:
            raw, info = read(tasks, name, 4096)
        except OSError as error:
            log.warning('%s UNREADABLE %s', uid, error.errno)
            continue
        digest = hashlib.sha256(raw).hexdigest()
        if row and row[0] != 'waiting':
            if row[1].split(':')[0] != digest:
                log.warning('%s DUPLICATE_CONFLICT', uid)
            continue
        fingerprint = f'{digest}:{info.st_size}:{info.st_mtime_ns}'
        now = time.time()
        if not row or row[1] != fingerprint or now < row[2]:
            if not row:
                slots -= 1
            db.execute("INSERT OR REPLACE INTO jobs(id,fingerprint,seen,state) VALUES(?,?,?,'waiting')",
                       (uid, fingerprint, now))
        elif now - row[2] >= STABLE:
            dispatch(db, uid, raw, folders, check, log)
            count += 1
            if count == 10:
                break
    queue = db.execute("SELECT id,payload FROM jobs WHERE state='pending' ORDER BY attempt,rowid LIMIT 10")
    for uid, data in queue.fetchall():
        check()
        db.execute('UPDATE jobs SET attempt=attempt+1 WHERE id=?', (uid,))
        try:
            sent = publish(folders['Reports'], uid + '.json', data, check)
            if sent:
                check()
                # Verify the actual local file before committing delivery.
                sent = read(folders['Reports'], uid + '.json', 8192)[0] == data
        except OSError:
            log.warning('%s DELIVERY_RETRY', uid)
            continue
        if sent:
            db.execute("UPDATE jobs SET state='delivered' WHERE id=?", (uid,))
            log.info('%s LOCAL_VERIFIED', uid)
        else:
            log.warning('%s REPORT_CONFLICT', uid)


def exchange(db, folders, check, log):
    """One sender and one runner. Keep the previous reply until acknowledged."""
    db.execute("""CREATE TABLE IF NOT EXISTS mailbox(
        slot INTEGER PRIMARY KEY CHECK(slot=1), previous BLOB, active TEXT)""")
    db.execute('INSERT OR IGNORE INTO mailbox(slot) VALUES(1)')
    previous, active = db.execute('SELECT previous,active FROM mailbox').fetchone()
    out = folders['Reports']
    if active:
        state, payload = db.execute('SELECT state,payload FROM jobs WHERE id=?',
                                    (active,)).fetchone()
        if state == 'running':
            payload = response(active, None, 'INTERRUPTED')
            finish(db, active, payload)
        elif state != 'pending':
            raise sqlite3.DatabaseError
    else:
        try:
            raw, info = read(folders['Tasks'], 'Task.json', 4096)
        except FileNotFoundError:
            return
        try:
            if len(raw) > 4096:
                raise ValueError
            request = json.loads(raw.decode('utf-8'), object_pairs_hook=unique)
            uid = request['id']
            if not NAME.fullmatch(uid + '.json'):
                raise ValueError
            ack = request.pop('ack')
            body = json.dumps(request, allow_nan=False, ensure_ascii=False).encode()
        except (ValueError, KeyError, TypeError, RecursionError):
            log.warning('INVALID_ENVELOPE')
            return
        fingerprint = f'{hashlib.sha256(raw).hexdigest()}:{info.st_size}:{info.st_mtime_ns}'
        row = db.execute('SELECT state,fingerprint,seen FROM jobs WHERE id=?', (uid,)).fetchone()
        if row and row[0] != 'waiting':
            if row[1] != fingerprint and row[1].split(':')[0] != fingerprint.split(':')[0]:
                log.warning('%s DUPLICATE_CONFLICT', uid)
            return
        expected = json.loads(previous)['receipt'] if previous else None
        if ack != expected:
            log.warning('%s ACK_REQUIRED', uid)
            return
        try:
            current = read(out, 'Report.json', 8192)[0]
        except FileNotFoundError:
            current = None
        if current != previous:
            log.warning('%s REPORT_CONFLICT', uid)
            return
        now = time.time()
        if not row or row[1] != fingerprint or now < row[2]:
            if not row and db.execute('SELECT count(*) FROM jobs').fetchone()[0] >= MAX_HISTORY:
                log.warning('QUEUE_LIMIT')
                return
            db.execute("DELETE FROM jobs WHERE state='waiting'")
            db.execute("INSERT INTO jobs(id,fingerprint,seen,state) VALUES(?,?,?,'waiting')",
                       (uid, fingerprint, now))
            return
        if now - row[2] < STABLE:
            return
        check()
        if read(folders['Tasks'], 'Task.json', 4096)[0] != raw:
            return
        # Reserve both records atomically, never execute while holding a transaction.
        db.execute('BEGIN IMMEDIATE')
        db.execute('UPDATE mailbox SET active=? WHERE slot=1', (uid,))
        db.execute("UPDATE jobs SET state='running' WHERE id=?", (uid,))
        db.commit()
        active = uid
        dispatch(db, uid, body, folders, check, log)
        payload, = db.execute('SELECT payload FROM jobs WHERE id=?', (uid,)).fetchone()
    check()
    db.execute('UPDATE jobs SET attempt=attempt+1 WHERE id=?', (active,))
    if not publish(out, 'Report.json', payload, check, previous):
        log.warning('%s REPORT_CONFLICT', active)
        return
    check()
    if read(out, 'Report.json', 8192)[0] != payload:
        log.warning('%s DELIVERY_RETRY', active)
        return
    db.execute('BEGIN IMMEDIATE')
    db.execute("UPDATE jobs SET state='delivered' WHERE id=?", (active,))
    db.execute('UPDATE mailbox SET previous=?,active=NULL WHERE slot=1', (payload,))
    db.commit()
    log.info('%s LOCAL_VERIFIED', active)


def tick(root, drive, *, single=False, agents=False):
    end = time.monotonic() + CYCLE
    with ExitStack() as stack:
        local = stack.enter_context(directory(root))
        logs = stack.enter_context(directory('logs', local))
        if not private_directory(local) or not private_directory(logs):
            return 'UNAVAILABLE'
        for filename in ('v1.log', 'v1.lock', DB, DB + '-journal', DB + '-wal', DB + '-shm'):
            try:
                info = os.stat(filename, dir_fd=logs, follow_symlinks=False)
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                return 'UNAVAILABLE'
        lock = os.open('v1.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600, dir_fd=logs)
        stack.callback(os.close, lock)
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 'BUSY'
        log = logging.Logger('vega')
        handler = RotatingFileHandler(root / 'logs/v1.log', maxBytes=524288, backupCount=3)
        handler.setFormatter(logging.Formatter('%(asctime)s %(message)s'))
        stack.callback(handler.close)
        log.addHandler(handler)
        if marker(local):
            return 'STOP'
        remote = None

        def check(*_):
            if time.monotonic() >= end:
                raise Deadline
            if marker(local) or (remote is not None and marker(remote)):
                raise Pause

        previous = signal.signal(signal.SIGALRM, check)
        stack.callback(signal.signal, signal.SIGALRM, previous)
        stack.callback(signal.setitimer, signal.ITIMER_REAL, 0)
        # Periodic signals interrupt File Provider while hydrating cloud-only files.
        signal.setitimer(signal.ITIMER_REAL, max(0.001, end - time.monotonic()))
        try:
            remote = stack.enter_context(directory(drive))
            check()
            folders = {'project': local, 'logs': logs}
            for name in ('Tasks', 'Reports'):
                folders[name] = stack.enter_context(directory(name, remote))
            path = root / 'logs' / DB
            if path.is_symlink() or path.stat().st_nlink != 1:
                raise OSError
            db = stack.enter_context(closing(sqlite3.connect(
                path.as_uri() + '?mode=rw', uri=True, isolation_level=None, timeout=1)))
            if db.execute('PRAGMA user_version').fetchone() != (2,):
                raise sqlite3.DatabaseError
            requested_mode = 'agents' if agents else 'single' if single else 'uuid'
            identity = os.fstat(remote)
            binding = (requested_mode, identity.st_dev, identity.st_ino)
            configured = db.execute('SELECT mode,exchange_dev,exchange_ino FROM configuration').fetchone()
            if configured == (None, None, None):
                db.execute('UPDATE configuration SET mode=?,exchange_dev=?,exchange_ino=?', binding)
            elif configured != binding:
                log.warning('CONFIGURATION_MISMATCH')
                return 'UNAVAILABLE'
            if agents:
                import agents_queue
                before = db.total_changes
                if single:
                    try:
                        exchange(db, folders, check, log)
                    except OSError:
                        log.warning('MAILBOX_UNAVAILABLE')
                agents_queue.run(db, folders, remote, check, log, dispatch, STABLE,
                                 MAX_HISTORY, 9 if db.total_changes > before else 10)
            elif single:
                exchange(db, folders, check, log)
            else:
                poll(db, folders, check, log)
            return 'OK'
        except Pause:
            return 'STOP'
        except Deadline:
            log.warning('CYCLE_TIMEOUT')
            return 'TIMEOUT'
        except (OSError, sqlite3.Error):
            log.warning('STORAGE_UNAVAILABLE')
            return 'UNAVAILABLE'
