import os
import plistlib
import sys
import sqlite3
import time


def transport_health(db):
    """Use the existing SQLite receipt ledger, not another registry."""
    try:
        states = {k: n for k, n in db.execute('SELECT state,count(*) FROM jobs GROUP BY state') if k in ('waiting','observing','received','running','pending','delivered','acknowledged','archived')}
        try:
            n, oldest = db.execute('SELECT count(*),min(jobs.seen) FROM routes JOIN jobs USING(id) WHERE routes.confirmed IS NULL').fetchone()
        except sqlite3.OperationalError: n, oldest = None, None
        return {'jobs': states, 'unconfirmed_routes': n, 'oldest_unconfirmed_age_seconds': max(0, int(time.time() - oldest)) if oldest is not None else None}
    except sqlite3.Error: return {'available': False, 'reason': 'ledger_unreadable'}


def execute(job, db, folders):
    op = job['operation']
    if op == 'ping':
        return {'nonce': job['params']['nonce']}
    if op == 'version':
        return {'version': '1.0.0-rc4'}
    if op == 'system_info':
        with open('/System/Library/CoreServices/SystemVersion.plist', 'rb') as f:
            version = plistlib.load(f)['ProductVersion']
        return {'macos': version, 'architecture': os.uname().machine,
                'python': '.'.join(map(str, sys.version_info[:3]))}
    if op == 'health':
        return {'cycle': 'running', 'database': db.execute('SELECT 1').fetchone() == (1,), 'transport': transport_health(db)}
    if op == 'directories':
        return {key: os.access('.', os.R_OK | os.X_OK | (os.W_OK if key in
                ('Reports', 'logs') else 0), dir_fd=fd) for key, fd in folders.items()}
    raise ValueError
