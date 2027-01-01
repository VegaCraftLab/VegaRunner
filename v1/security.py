"""Strict version 1 wire format."""
import json
import re
import secrets
from datetime import datetime, UTC

NAME = re.compile(r'[a-f0-9]{8}-(?:[a-f0-9]{4}-)4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}\.json')
OPS = frozenset(('ping', 'version', 'system_info', 'health', 'directories'))
FIELDS = {'version', 'id', 'operation', 'params', 'created_at', 'expires_at'}


def unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError
    return obj


def timestamp(value):
    if not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z', value):
        raise ValueError
    return datetime.fromisoformat(value).timestamp()


def validate(raw, uid, now):
    try:
        job = json.loads(raw.decode('utf-8'), object_pairs_hook=unique)
        if len(raw) > 4096 or type(job) is not dict or job.keys() != FIELDS:
            raise ValueError
        if job['id'] != uid or type(job['version']) is not int or job['version'] != 1:
            raise ValueError
        start, end = timestamp(job['created_at']), timestamp(job['expires_at'])
        if not 0 < end - start <= 3600 or start > now + 60:
            raise ValueError
        if end <= now:
            return None, 'EXPIRED'
        op, params = job['operation'], job['params']
        if op not in OPS:
            return None, 'UNSUPPORTED'
        if op == 'ping':
            if params.keys() != {'nonce'} or not re.fullmatch('[a-f0-9]{32}', params['nonce']):
                raise ValueError
        elif params != {}:
            raise ValueError
        return job, 'OK'
    except (ValueError, TypeError, AttributeError, RecursionError, OverflowError, OSError):
        return None, 'INVALID'


def response(uid, op, code, duration=0, result=None):
    status = 'ok' if code == 'OK' else 'rejected' if code in (
        'INVALID', 'UNSUPPORTED', 'EXPIRED') else 'failed'
    data = dict(version=1, id=uid, receipt=secrets.token_hex(16), operation=op, status=status, code=code,
                duration_ms=duration, result=result if status == 'ok' else None,
                finished_at=datetime.now(UTC).strftime('%Y-%m-%dT%H:%M:%SZ'),
                error=None if status == 'ok' else code)
    payload = json.dumps(data, allow_nan=False).encode()
    if len(payload) > 8192:
        return response(uid, op, 'TOO_LARGE', duration)
    return payload
