"""Publish a stable copy of one conversation into an existing exchange folder."""
import argparse
import json
import hashlib
import os
from pathlib import Path
import re
import stat
import tempfile
import time

import cosync_message_policy as policy
import nexus_sync as ns
from mock_paginated_import import _VisibleMessages


_NAME = re.compile(r'^rollout-.*-([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\.jsonl$')


def _copy_prefix(snapshot, old, size, expected):
    # The snapshot has already passed complete-record validation. Copy its
    # prefix only if it matches the previously observed destination exactly.
    digest = hashlib.sha256()
    with snapshot.open('rb') as src, old.open('xb') as out:
        while size:
            chunk = src.read(min(size,1024*1024))
            if not chunk:
                break
            digest.update(chunk)
            out.write(chunk)
            size -= len(chunk)
    if not size and digest.hexdigest() == expected:
        return True
    old.unlink()
    return False


def publish(source: Path, destination: Path, state_dir: Path, *, replace_initial: bool = False,
            prefer_local: bool = False, prefer_more: bool = False,
            path_roots: tuple[str, str] | None = None, subagent: bool = False,
            prefer_local_on_tie: bool = False, before_commit=None, prepare_snapshot=None) -> str:
    """Copy a complete stable history; retain one backup and defer conflicts."""
    source, destination, state_dir = map(Path, (source, destination, state_dir))
    if not all(p.is_absolute() for p in (source, destination, state_dir)):
        raise ns.SyncError('Absolute paths required')
    if (source.is_symlink() or destination.is_symlink() or state_dir.is_symlink()
            or not source.is_file() or not destination.is_file() or not state_dir.is_dir()
            or source.resolve() == destination.resolve() or source.name != destination.name
            or not _NAME.fullmatch(source.name)):
        raise ns.SyncError('Invalid chat publication paths')
    if (state_dir.resolve() in (source.parent.resolve(), destination.parent.resolve())
            or destination.parent.resolve() in state_dir.resolve().parents):
        raise ns.SyncError('Publication state overlaps an exchange folder')
    if os.name != 'nt' and (state_dir.stat().st_uid != os.getuid() or stat.S_IMODE(state_dir.stat().st_mode) & 0o077):
        raise ns.SyncError('Publication state directory must be private')
    state_file, backup = state_dir / 'state.json', state_dir / 'latest.jsonl'
    if state_file.is_symlink() or backup.is_symlink():
        raise ns.SyncError('Invalid publication state')
    previous = None
    if state_file.exists():
        previous = json.loads(state_file.read_text())
        if not isinstance(previous, dict) or set(previous) != {'version', 'digest'} or previous['version'] != 1:
            raise ns.SyncError('Invalid publication state')
        if not isinstance(previous['digest'], str) or not re.fullmatch(r'[0-9a-f]{64}', previous['digest']):
            raise ns.SyncError('Invalid publication digest')
    if prefer_local and prefer_more:
        raise ns.SyncError('Conflicting publication policies')
    if type(subagent) is not bool:
        raise ns.SyncError('Invalid chat type')
    if type(prefer_local_on_tie) is not bool or (prefer_local_on_tie and not prefer_more):
        raise ns.SyncError('Invalid equal-message conflict policy')
    if (prefer_local or prefer_more) and (not isinstance(path_roots, tuple) or len(path_roots) != 2
                         or any(not isinstance(root, str) or not root for root in path_roots)):
        raise ns.SyncError('Path roots required for local conflict preference')
    before = ns._digest(destination)
    if previous and before != previous['digest'] and not (prefer_local or prefer_more):
        return 'CONFLICT'
    if previous is None and not replace_initial:
        return 'NEEDS_INITIAL_APPROVAL'
    if previous and previous['digest'] == before and source.stat().st_size == destination.stat().st_size:
        if ns._digest(source) == before and ns._digest(destination) == before:
            return 'UNCHANGED'
    with tempfile.TemporaryDirectory(prefix='.publish-', dir=state_dir) as tmp:
        snapshot, old = Path(tmp) / 'new.jsonl', Path(tmp) / 'old.jsonl'
        local = _VisibleMessages(subagent, ordered=True) if prefer_more else None
        size = destination.stat().st_size
        boundary = size if prefer_more and not subagent and source.stat().st_size > size else None
        prefix_count = None
        def observe(record, length):
            nonlocal prefix_count, boundary
            local.add(record,length)
            if boundary is not None:
                boundary -= length
                if boundary == 0:
                    prefix_count = local.visible_count
        digest = ns._copy_stable_chat(source, snapshot, observe=observe if local else None)
        if prefer_local and previous and before != previous['digest'] and digest == previous['digest']:
            return 'WAITING_REMOTE'
        changed = digest != before
        appended = (changed and prefer_more and prefix_count is not None and not local.mixed
                    and local.visible_count > prefix_count and _copy_prefix(snapshot,old,size,before))
        if changed and prefer_more:
            remote = _VisibleMessages(subagent, ordered=True)
            if appended:
                # The single-stream prefix has strictly fewer visible messages.
                # Keep the same policy and revision checks for both paths.
                remote.visible_count = prefix_count
            elif ns._copy_stable_chat(destination, old, observe=remote.add) != before:
                return 'CONFLICT'
            decision = policy.compare(snapshot, old, *path_roots, local, remote)
            if decision == 'TARGET_MORE': return 'WAITING_REMOTE'
            if decision == 'TIE' and not prefer_local_on_tie: return 'TIE'
            if decision == 'EQUAL':
                changed = False
                digest = before
        if changed and prefer_local:
            relation = ns._path_adjusted_relation(snapshot, destination, *path_roots)
            if relation == 'EQUIVALENT_AFTER_PATH_MAPPING':
                changed = False
                digest = before
            elif previous and before != previous['digest'] and relation == 'LOCAL_EXTENDS_AFTER_PATH_MAPPING':
                return 'WAITING_REMOTE'
        if changed:
            if not old.exists(): ns._copy_stable_chat(destination, old)
            if ns._digest(old) != before or ns._digest(destination) != before:
                return 'CONFLICT'
            os.chmod(old, 0o600)
            with old.open('r+b') as stream:
                os.fsync(stream.fileno())
            os.chmod(snapshot, 0o600)
            with snapshot.open('r+b') as stream:
                os.fsync(stream.fileno())
            if before_commit is not None:
                if not before_commit() or (prepare_snapshot and not prepare_snapshot(digest)):
                    return 'PENDING'
                if ns._digest(destination) != before or ns._digest(source) != digest:
                    return 'PENDING'
            os.replace(old, backup)
            # Rotation can stall on a Windows handle. Revalidate after the
            # backup is durable, as close as possible to the final rename.
            if ns._digest(source) != digest or ns._digest(destination) != before:
                return 'PENDING'
            os.replace(snapshot, destination)
        fd, temporary = tempfile.mkstemp(prefix='.state-', dir=state_dir)
        try:
            with os.fdopen(fd, 'w') as stream:
                json.dump({'version': 1, 'digest': digest}, stream)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, state_file)
        finally:
            if os.path.exists(temporary): os.unlink(temporary)
    return 'PUBLISHED' if changed else 'UNCHANGED'


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--source', required=True, type=Path)
    parser.add_argument('--destination', required=True, type=Path)
    parser.add_argument('--state-dir', required=True, type=Path)
    parser.add_argument('--replace-initial', action='store_true')
    parser.add_argument('--prefer-local', action='store_true')
    parser.add_argument('--prefer-more-messages', action='store_true')
    parser.add_argument('--prefer-local-on-tie', action='store_true')
    parser.add_argument('--path-roots', nargs=2, metavar=('LOCAL_ROOT', 'REMOTE_ROOT'))
    parser.add_argument('--interval', type=int, default=30)
    args = parser.parse_args()
    if not 10 <= args.interval <= 3600:
        parser.error('Interval must be between 10 and 3600 seconds')
    if args.prefer_local_on_tie and not args.prefer_more_messages:
        parser.error('--prefer-local-on-tie requires --prefer-more-messages')
    last_fingerprint = None
    last_result = None
    while True:
        reason = None
        try:
            def fingerprint(path):
                value = path.stat()
                return (value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns)
            current_fingerprint = (fingerprint(args.source), fingerprint(args.destination))
            if current_fingerprint == last_fingerprint and last_result in ('UNCHANGED', 'PUBLISHED', 'WAITING_REMOTE', 'CONFLICT', 'TIE'):
                result = 'UNCHANGED' if last_result == 'PUBLISHED' else last_result
            else:
                result = publish(args.source, args.destination, args.state_dir, replace_initial=args.replace_initial,
                                 prefer_local=args.prefer_local, prefer_more=args.prefer_more_messages,
                                 path_roots=tuple(args.path_roots) if args.path_roots else None,
                                 prefer_local_on_tie=args.prefer_local_on_tie)
            after_fingerprint = (fingerprint(args.source), fingerprint(args.destination))
            last_fingerprint = after_fingerprint if current_fingerprint[0] == after_fingerprint[0] else None
            last_result = result
        except ns.SyncError as exc:
            result = 'RETRY'
            reason = ('SOURCE_CHANGED' if 'изменилась во время копирования' in str(exc) else
                      'INCOMPLETE_HISTORY' if 'незавершённую запись' in str(exc) else 'VALIDATION_FAILED')
        except OSError as exc:
            result = 'RETRY'
            reason = 'OS_ERROR_' + str(exc.errno or 0)
        except ValueError:
            result = 'RETRY'
            reason = 'INVALID_STATE'
        try:
            path = args.state_dir / 'health.json'
            if path.is_symlink(): raise ns.SyncError('Invalid publisher status')
            fd, temporary = tempfile.mkstemp(prefix='.health-', dir=args.state_dir)
            try:
                with os.fdopen(fd, 'w') as stream:
                    json.dump({'state': result, 'reason': reason, 'updated_at_ms': int(time.time() * 1000)}, stream)
                os.replace(temporary, path)
            finally:
                if os.path.exists(temporary): os.unlink(temporary)
        except (OSError, ns.SyncError):
            pass
        time.sleep(args.interval)


if __name__ == '__main__':
    main()
