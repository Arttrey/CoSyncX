"""Conservative process check used before guarded offline restore work.

This is not a lock: callers must also acquire Codex writer coordination and
recheck immediately before mutation. Unsupported platforms fail closed.
"""
from pathlib import PurePath
import subprocess
import sys


class QuiescenceError(Exception):
    pass


def parse_processes(output: str) -> bool:
    """Return True if a Cursor or Codex process is present; never return paths."""
    if not isinstance(output, str) or not output.strip():
        raise QuiescenceError('Process listing unavailable')
    for line in output.splitlines():
        fields = line.strip().split(None, 1)
        if len(fields) != 2 or not fields[0].isdigit():
            raise QuiescenceError('Unexpected process listing')
        command = fields[1].strip().casefold()
        name = PurePath(command).name
        if ('/cursor.app/' in command or name in {'cursor', 'codex', 'codex-code-mode-host'}
                or name.startswith('cursor helper')):
            return True
    return False


def is_quiet() -> bool:
    if sys.platform=='win32':
        import csv
        import os
        from pathlib import Path
        try:
            tasklist=Path(os.environ['SystemRoot'])/'System32'/'tasklist.exe'
            output=subprocess.run([str(tasklist),'/FO','CSV','/NH'], capture_output=True,
                creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0),check=True,timeout=5)
            rows=list(csv.reader(output.stdout.decode('utf-8',errors='replace').splitlines()))
            if not rows or any(len(row)<2 or not row[1].isdigit() for row in rows):
                raise QuiescenceError('Unexpected Windows process list')
            return not any(row[0].casefold() in {'codex.exe','cursor.exe','codex-code-mode-host.exe'} for row in rows)
        except (OSError, KeyError, subprocess.SubprocessError,csv.Error) as exc:
            raise QuiescenceError('Cannot verify Windows processes') from exc
    if sys.platform not in ('darwin', 'linux'):
        raise QuiescenceError('Process check is not verified on this platform')
    try:
        result = subprocess.run(['/bin/ps', '-axo', 'pid=,comm='], capture_output=True,
                                text=True, timeout=5, check=True)
    except (OSError, subprocess.SubprocessError) as exc:
        raise QuiescenceError('Cannot verify processes') from exc
    return not parse_processes(result.stdout)
