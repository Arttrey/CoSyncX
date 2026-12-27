"""Coordinate with Codex thread-writer-locks on Windows."""
from contextlib import contextmanager, ExitStack
import ctypes
from ctypes import wintypes
import msvcrt
import os
import re
import stat

import nexus_sync as ns

_open = ctypes.WinDLL('kernel32', use_last_error=True).CreateFileW
_open.restype = wintypes.HANDLE
_open.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                  wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]


def _pin(stack, directory):
    # No FILE_SHARE_DELETE. Open the directory itself even for a reparse point.
    h = _open(str(directory), 0x80, 3, None, 3, 0x02200000, None)
    if h == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    stack.callback(ctypes.windll.kernel32.CloseHandle, wintypes.HANDLE(h))
    if directory.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
        raise ns.SyncError('Linked writer directory')


def _lock(stack, path, create, busy):
    h = _open(str(path), 0xC0000000, 3, None, 4 if create else 3, 0x00200000, None)
    if h == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        fd = msvcrt.open_osfhandle(h, os.O_RDWR | os.O_BINARY)
    except OSError:
        ctypes.windll.kernel32.CloseHandle(wintypes.HANDLE(h))
        raise
    stack.callback(os.close, fd)
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
            or info.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        raise ns.SyncError('Invalid writer lock')
    try:
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
    except OSError as exc:
        raise busy('Thread writer is active') from exc


@contextmanager
def repair(directory, busy):
    with ExitStack() as stack:
        _pin(stack, directory)
        _lock(stack, directory / 'direct-orphan.lock', True, busy)
        yield


@contextmanager
def writers(profile, busy, thread=None, ignore=()):
    directory = profile / 'thread-writer-locks'
    with ExitStack() as stack:
        _pin(stack, profile)
        if thread:
            directory.mkdir(exist_ok=True)
        elif not directory.exists():
            yield set()
            return
        _pin(stack, directory)
        coordination = directory / '.coordination.lock'
        if not thread and not coordination.exists():
            if any(directory.glob('*.lock')):
                raise ns.SyncError('Missing coordination lock')
            yield set()
            return
        _lock(stack, coordination, bool(thread), busy)
        names = {p.stem for p in directory.glob('*.lock') if p != coordination}
        if thread:
            names.add(thread)
        active = set()
        for name in sorted(names):
            if not re.fullmatch(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', name):
                raise ns.SyncError('Invalid thread identifier')
            path = directory / (name + '.lock')
            if thread and name not in ignore:
                _lock(stack, path, True, busy)
            elif not thread:
                with ExitStack() as probe:
                    try:
                        _lock(probe, path, False, busy)
                    except busy:
                        active.add(name)
        yield active
