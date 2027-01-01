"""macOS folder adapter. No remote path is used as a local root."""
import ctypes
import os
import secrets
import stat
from contextlib import contextmanager

DIR = os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY
RENAME_EXCL = 4  # Darwin sys/stdio.h
rename = ctypes.CDLL('/usr/lib/libSystem.B.dylib', use_errno=True).renameatx_np
rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]


def enable_cloud_reads():
    # Darwin sys/resource.h: VFS_MATERIALIZE_DATALESS_FILES, PROCESS, ON.
    lib = ctypes.CDLL('/usr/lib/libSystem.B.dylib', use_errno=True)
    if lib.setiopolicy_np(3, 0, 2):
        raise OSError(ctypes.get_errno(), 'File Provider unavailable')


def existing_prefix(path):
    """Validate every existing component; stop at the first missing one."""
    if path.anchor != '/' or '..' in path.parts:
        raise ValueError("invalid directory path")
    fd = os.open('/', DIR)
    identities = []
    try:
        for part in path.parts[1:]:
            try:
                child = os.open(part, DIR, dir_fd=fd)
            except FileNotFoundError:
                return identities, False
            os.close(fd)
            fd = child
            info = os.fstat(fd)
            identities.append((info.st_dev, info.st_ino))
        return identities, True
    finally:
        os.close(fd)


@contextmanager
def ensure_directory(path, parent=None):
    """Create missing components relative to no-follow directory descriptors."""
    if parent is None and (path.anchor != '/' or '..' in path.parts):
        raise ValueError("invalid directory path")
    fd = os.open('/', DIR) if parent is None else os.dup(parent)
    try:
        for part in path.parts[1:] if parent is None else (path,):
            if part in ('.', '..') or '/' in part:
                raise ValueError("invalid directory name")
            try:
                child = os.open(part, DIR, dir_fd=fd)
            except FileNotFoundError:
                try:
                    os.mkdir(part, 0o700, dir_fd=fd)
                except FileExistsError:
                    pass
                child = os.open(part, DIR, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def private_directory(fd):
    info = os.fstat(fd)
    return info.st_uid == os.geteuid() and not (info.st_mode & 0o077)


@contextmanager
def directory(path, parent=None):
    if parent is None and not path.is_absolute():
        raise ValueError
    fd = os.open('/', DIR) if parent is None else os.dup(parent)
    try:
        for part in path.parts[1:] if parent is None else (path,):
            if part in ('.', '..') or '/' in part:
                raise ValueError
            child = os.open(part, DIR, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def marker(fd):
    try:
        os.stat('STOP', dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        return False
    return True


def read(fd, name, limit):
    before = os.stat(name, dir_fd=fd, follow_symlinks=False)
    if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
        raise OSError
    if before.st_size > limit:
        return bytes(limit + 1), before
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(name, flags, dir_fd=fd), 'rb') as stream:
        info = os.fstat(stream.fileno())
        if not os.path.samestat(before, info) or info.st_nlink != 1:
            raise OSError
        os.set_blocking(stream.fileno(), True)
        data = stream.read(limit + 1)
        after = os.fstat(stream.fileno())
        if (after.st_size, after.st_mtime_ns) != (info.st_size, info.st_mtime_ns):
            raise OSError
        return data, info


def publish(fd, name, data, check, previous=None):
    tmp = '.' + secrets.token_hex(16) + '.tmp'
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    with os.fdopen(os.open(tmp, flags, 0o600, dir_fd=fd), 'wb') as stream:
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            check()
            info = os.stat(tmp, dir_fd=fd, follow_symlinks=False)
            if info.st_nlink != 1 or not os.path.samestat(info, os.fstat(stream.fileno())):
                raise OSError
            if previous is not None:
                current, _ = read(fd, name, 8192)
                if current == data:
                    return True
                if current != previous:
                    return False
                check()
                os.replace(tmp, name, src_dir_fd=fd, dst_dir_fd=fd)
            elif rename(fd, tmp.encode(), fd, name.encode(), RENAME_EXCL):
                err = ctypes.get_errno()
                raise OSError(err, 'publish')
        except FileExistsError:
            return read(fd, name, 8192)[0] == data
        finally:
            try:
                os.unlink(tmp, dir_fd=fd)
            except FileNotFoundError:
                pass
    return True
