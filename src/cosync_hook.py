"""Short-lived Codex hooks. Only handoff mode can import into a profile."""
from contextlib import closing, ExitStack
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import time
from urllib.parse import quote, urlencode

import cosync_auto_gate
import cosync_engine
import cosync_graph_snapshot
import cosync_restore_status
import cosync_publish_chat as chat
import cosync_publish_title as files
import cosync_receive_plan
import nexus_sync as ns


def _observe(engine, cfg, directory):
    try:
        return _read_observation(engine, cfg, directory)
    except cosync_engine.EngineError:
        # The local daemon can be down even if the config is still readable.
        return None


def _read_observation(engine, cfg, directory):
    folder, peer = cfg['folder'], cfg['peer']
    if not folder or not peer:
        return None
    share = engine._get('config/folders/' + quote(folder, safe=''))
    own = engine._get('system/status')['myID']
    peers = [d for d in share['devices'] if d['deviceID'] != own]
    allowed = ('receiveonly','sendreceive') if cfg.get('transfer')=='receive' else ('sendreceive',)
    if (own == peer or share['type'] not in allowed or share.get('paused') or
            len(peers) != 1 or peers[0]['deviceID'] != peer or not peers[0].get('encryptionPassword')):
        return None
    if share['id'] != folder or Path(share['path']).resolve(strict=True) != directory:
        return None
    status = engine._get('db/status?' + urlencode({'folder': folder}))
    connected = engine._get('system/connections')['connections'].get(peer, {}).get('connected')
    remote = engine._get('db/completion?' + urlencode({'folder': folder, 'device': peer})).get('remoteState')
    return folder, status, connected, remote


def _revision(engine, cfg, directory):
    observation = _observe(engine, cfg, directory)
    return _sequence(cfg,observation)


def _sequence(cfg,observation):
    if not observation:
        return None
    folder, status, connected, remote = observation
    gate = cosync_auto_gate.RestoreGate(folder_id=folder, peer_id=cfg['peer'])
    rev = gate._ready_revision(folder, status, connected, remote)
    return (rev, status['sequence']) if rev is not None else None


def _active(profile, identity, path):
    db = profile / 'state_5.sqlite'
    if db.is_symlink() or not db.is_file():
        raise ns.SyncError('Index not ready')
    with closing(sqlite3.connect(db.as_uri() + '?mode=ro', uri=True, timeout=0.25)) as conn:
        row = conn.execute('SELECT archived, rollout_path FROM threads WHERE id=?', (identity,)).fetchone()
        if not row:
            raise ns.SyncError('Index not ready')
        return row[0] == 0 and Path(row[1]).samefile(path)


def _plain(entries, family=False):
    return (len(entries) == 1 and entries[0]['folder'] == 'sessions'
            and entries[0]['unsupported'] in (None, 'PAGINATED')
            and entries[0].get('history_base') is None
            and ((not entries[0].get('parent_thread_id') and cosync_receive_plan.source_kind(entries) == 'chat')
                 or (family and entries[0].get('parent_thread_id') and cosync_receive_plan.source_kind(entries) == 'subagent')))


def _send(data, cfg, engine, identity, profile, exchange, marker, *, family=False, catalog=None, original=None, check=None, source_root=None, batch=None, destination=None, prepare=None):
    source_dir, share = (source_root or profile) / 'sessions', exchange / 'sessions'
    local = catalog if catalog is not None else ns._chat_catalog(profile, include_unsupported=True)
    entries = local.get(identity, [])
    if not entries:
        return 'PENDING'
    if all(e['folder'] == 'archived_sessions' for e in entries):
        return 'EXCLUDED'
    if not _plain(entries, family):
        return 'PENDING'
    source = entries[0]['path']
    indexed = original or source
    match = chat._NAME.fullmatch(source.name)
    if (not match or match[1] != identity or source.resolve(strict=True) != source
            or not _active(profile, identity, indexed)):
        return 'EXCLUDED'
    rel = source.relative_to(source_dir)
    target = destination or share / rel
    if target.resolve() != target:
        return 'PENDING'
    revision = batch.revision if batch else _revision(engine, cfg, share)
    if revision is None:
        return 'PENDING'
    remote = batch.index() if batch else ns._chat_catalog(exchange, include_unsupported=True)
    for catalog in (local, remote):
        if any((not family and e.get('parent_thread_id') == identity) or
               (isinstance(e.get('history_base'), dict) and e['history_base'].get('thread_id') == identity)
               for items in catalog.values() for e in items):
            return 'PENDING'
    state = data / identity
    state.mkdir(mode=0o700, exist_ok=True)
    if state.resolve(strict=True) != state:
        return 'PENDING'

    def stable():
        ready = batch.stable() if batch else _revision(engine,cfg,share) == revision
        if ((check and not check()) or not ready or not _active(profile, identity, indexed)
                or target.parent.resolve(strict=True) != target.parent):
            return False
        # A cancelled hook can retry the scan even after a successful replacement.
        if not batch:
            files._atomic(marker, b'scan', data)
        return True

    if identity in remote:
        other = remote[identity]
        if (not _plain(other, family) or other[0]['path'] != target
                or other[0].get('parent_thread_id') != entries[0].get('parent_thread_id')):
            return 'PENDING'
        result = chat.publish(source, target, state, replace_initial=True, prefer_more=True,
                              subagent=bool(entries[0].get('parent_thread_id')),
                              path_roots=(cfg['local_root'], cfg['remote_root']), before_commit=stable, prepare_snapshot=prepare)
    else:
        # Never replace a racing download. Hard linking also keeps partial files private.
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=state) as tmp:
            snapshot = Path(tmp) / 'new.jsonl'
            digest = ns._copy_stable_chat(source, snapshot)
            if not stable() or (prepare and not prepare(digest)) or digest != ns._digest(source):
                return 'PENDING'
            with snapshot.open('r+b') as out:
                os.fsync(out.fileno())
            os.link(snapshot, target)
        result = 'PUBLISHED'
    if batch:
        if result == 'PUBLISHED':
            remote[identity] = [dict(entries[0],path=target)]
            return 'SCANNED'
        return result
    if result == 'PUBLISHED' or (result == 'UNCHANGED' and marker.read_bytes() == b'scan'):
        engine._post('db/scan?' + urlencode({'folder': cfg['folder'], 'sub': rel.as_posix()}), {})
        return 'SCANNED'
    return result


def _receive(data,cfg,event,engine):
    import time
    import cosync_handoff as handoff
    result = handoff.receive(data,cfg,engine)
    if event['hook_event_name'] == 'SessionStart' and not event.get('_retry_outside_lock'):
        for delay in (0.25,0.5,1,2,3,4,5):
            if result != 'TRANSFERRING':
                break
            time.sleep(delay)
            result = handoff.receive(data,cfg,engine)
    return result


def process(data, cfg, event, engine):
    if any(not Path(cfg[k]).is_absolute() for k in ('profile', 'exchange', 'syncthing_config')):
        raise ValueError('Absolute paths required')
    profile, exchange = (Path(cfg[k]).resolve(strict=True) for k in ('profile', 'exchange'))
    roots = (profile, exchange, data)
    if any(p == q or p in q.parents or q in p.parents for i,p in enumerate(roots) for q in roots[i+1:]):
        raise ValueError('Overlapping roots')
    for root in (profile, exchange):
        for name in ('sessions', 'archived_sessions'):
            folder = root / name
            if folder.resolve() != folder:
                raise ValueError('Linked session folder')
    current = None
    if cfg.get('mode') not in (None,'send','handoff') or (cfg.get('transfer')=='receive' and cfg.get('mode')!='handoff'):
        raise ValueError('Invalid hook mode')
    if cfg.get('mode')=='handoff':
        if not all(Path(cfg[k]).is_absolute() for k in ('local_root','codex')):
            raise ValueError('Absolute workspace and executable required')
        workspace=Path(cfg['local_root']).resolve(strict=True)
        if any(workspace==p or p in workspace.parents or workspace in p.parents for p in roots):
            raise ValueError('Overlapping workspace')
        executable = Path(cfg['codex'])
        if any(root in candidate.parents or root == candidate
               for root in (workspace,exchange,profile,data)
               for candidate in (executable,executable.resolve())):
            _mark_status(data,'ERROR')
            raise ValueError('Keep Codex executable outside data and shares')
        xml = Path(cfg['syncthing_config'])
        if any(root in candidate.parents or root == candidate
               for root in (workspace,exchange,profile,data)
               for candidate in (xml,xml.resolve())):
            _mark_status(data,'ERROR')
            raise ValueError('Keep Syncthing configuration outside data and shares')
        if cfg.get('missing_history','defer') not in ('defer','restore_local'):
            raise ValueError('Unknown missing history policy')
        if not isinstance(cfg.get('remote_roots'),list) or not cfg['remote_roots']:
            raise ValueError('Expected workspace mappings')
        cfg = dict(cfg, remote_root=cfg.get('remote_root',cfg['remote_roots'][0]))
    if event['hook_event_name'] == 'Stop' and cfg.get('transfer') != 'receive':
        path = Path(event.get('transcript_path') or '')
        match = chat._NAME.fullmatch(path.name)
        if match and path.is_absolute() and path.resolve() == path and profile / 'sessions' in path.parents:
            current = match[1]
            marker = data / (current + '.pending')
            if marker.is_symlink():
                raise ValueError('Unexpected queue link')
            marker.touch(mode=0o600, exist_ok=True)
        elif cfg.get('mode') != 'handoff':
            return 'EXCLUDED'
    full = cfg.get('mode') == 'handoff'
    if not full and current is None and not any(next(data.glob(pattern), None) for pattern in ('*.pending', '*.running')):
        return 'IDLE'
    with files._title_lock(data / 'hook.lock'):
        issues = {}
        token = ns._catalog_issues.set(issues if full else None)
        try:
            engine = engine or cosync_engine.ExistingEngine(cfg['url'], Path(cfg['syncthing_config']), config_xml=True)
            result = _process_locked(data,cfg,event,engine,profile,exchange,current,full,issues)
            if full and cfg.get('workspace_folder'):
                import cosync_workspace
                if not cosync_workspace.check(data,cfg,engine,_revision):
                    if result not in ('ERROR','PENDING','TRANSFERRING'):
                        result = 'WORKSPACE_PENDING'
            if full:
                report = data/'issues.json'
                if issues:
                    files._atomic(report,json.dumps(issues).encode(),data)
                    if result not in ('ERROR','TRANSFERRING'):
                        result='PENDING'
                else:
                    report.unlink(missing_ok=True)
                if result in ('ERROR','PENDING','WORKSPACE_PENDING','TRANSFERRING'):
                    _mark_status(data,'PENDING' if result=='WORKSPACE_PENDING' else result)
                elif cfg.get('transfer')=='send' and result in ('SCANNED','UNCHANGED','IDLE','EXCLUDED'):
                    # A scan is local. Never label it as a confirmed restore.
                    _mark_status(data,'SCANNED')
                elif result=='COMPLETE' and cfg.get('workspace_folder'):
                    _mark_status(data,'COMPLETE')
            return result
        except (OSError,ValueError,TypeError,KeyError,AttributeError,sqlite3.Error,
                cosync_engine.EngineError,cosync_graph_snapshot.GraphError,ns.SyncError):
            if full:
                _mark_status(data,'ERROR')
            raise
        finally:
            ns._catalog_issues.reset(token)


def _mark_status(data,state):
    path=data/'restore-status.json'
    previous=cosync_restore_status.read_status(path,mock_only=False,max_age_ms=None) or {}
    cosync_restore_status.write_status(path,state,mock_only=False,event=previous.get('restore_event'),
        remaining_files=previous.get('remaining_files') if previous.get('state')==state else None,
        missing_path_chats=previous.get('missing_path_chats',0),
        missing_path_report=previous.get('missing_path_report'))


def _process_locked(data,cfg,event,engine,profile,exchange,current,full,issues):
    outcome='IDLE'
    batch=None
    if current:
        marker=data/(current+'.pending')
    if full:
        import cosync_handoff as handoff
        direction = cfg.get('transfer','both')
        if direction not in ('send','receive','both'):
            raise ValueError('Invalid transfer mode')
        if direction=='receive':
            return _receive(data,cfg,event,engine)
        from cosync_batch import Batch
        batch = Batch(data,cfg,engine,issues)
        cfg = dict(cfg,_batch=batch)
        for journal in data.glob('*.publish'):
            item=journal.with_suffix('.pending')
            if handoff.graph._uuid(journal.stem) and not item.exists():
                item.touch(mode=0o600,exist_ok=False)
        try:
            inventory = handoff.discover(data,profile)
        except cosync_graph_snapshot.GraphError:
            path = data/'restore-status.json'
            previous = cosync_restore_status.read_status(path, mock_only=False, max_age_ms=None)
            cosync_restore_status.write_status(path, 'ERROR', mock_only=False,
                event=previous.get('restore_event') if previous else None)
            return 'ERROR'
    # A previous hook may have been cancelled at any instruction. A Stop
    # arriving during a scan writes .pending independently of .running.
    for interrupted in data.glob('*.running'):
        if not interrupted.is_symlink():
            interrupted.replace(interrupted.with_suffix('.pending'))
    queue = []
    for path in data.glob('*.pending'):
        if cosync_graph_snapshot._uuid(path.stem) and not path.is_symlink():
            queue.append(path)
        else:
            issues['queue']='INVALID_MARKER'
    queue.sort(key=lambda p: p.stat().st_mtime_ns)
    if current:
        queue = [marker] + [p for p in queue if p != marker]
    for item in queue[:128 if full else 4]:
        identity = item.stem
        running = item.replace(item.with_suffix('.running'))
        try:
            args = (data, cfg, engine, identity, profile, exchange, running)
            result = handoff.publish(*args,inventory) if full else _send(*args)
        except (OSError, sqlite3.Error, ValueError, ns.SyncError, cosync_engine.EngineError, KeyError, TypeError):
            result = 'PENDING'
        if full:
            tie = data/(identity+'.tie')
            if result in ('PENDING','TIE','CONFLICT'):
                reason='DIVERGENT_TIE' if result=='TIE' else 'WAITING_TRANSPORT' if batch.unavailable else 'RETRY'
                issues.setdefault(identity,reason)
            if result=='TIE':
                files._atomic(tie,b'deferred',data)
            elif result in ('EXCLUDED','UNCHANGED','SCANNED','WAITING_REMOTE'):
                tie.unlink(missing_ok=True)
        if result in ('EXCLUDED', 'UNCHANGED', 'SCANNED'):
            running.unlink(missing_ok=True)
        else:
            running.replace(item)
            item.touch()
        if outcome == 'IDLE' or identity == current:
            outcome = result
    if full:
        cfg.pop('_batch')
        try:
            batch.flush()
        except (OSError,ValueError,cosync_engine.EngineError):
            for identity in batch.scans:
                item=data/(identity+'.pending')
                if not item.is_symlink():
                    item.touch(mode=0o600)
                issues[identity]='SCAN_RETRY'
            return 'PENDING'
        if direction == 'send':
            return 'PENDING' if next(data.glob('*.pending'),None) else outcome
        return _receive(data,cfg,event,engine)
    return outcome


def _same_config(path, cfg, required):
    # A running hook must not resume a stale send after a switch to receive-only.
    try:
        if path.is_symlink():
            return False
        if not required and not path.exists():
            return True
        if not path.is_file() or path.stat().st_size > 65536:
            return False
        return json.loads(path.read_text(encoding='utf-8')) == cfg
    except (OSError, ValueError):
        return False


def _wait_for_transport(data, cfg, unchanged, sleep, deadline):
    # Elect one short-lived waiter per profile. No publication lock, history
    # reads or SQLite work while waiting for the hub to reconnect.
    with ExitStack() as locks:
        try:
            locks.enter_context(files._title_lock(data/'reconnect.lock'))
        except (PermissionError, BlockingIOError):
            return False
        engine = cosync_engine.ExistingEngine(cfg['url'], Path(cfg['syncthing_config']), config_xml=True)
        share = Path(cfg['exchange']).resolve(strict=True)/'sessions'
        disconnected = False
        for attempt in range(13):
            if time.monotonic() >= deadline or not unchanged():
                return False
            try:
                # A connection probe can only defer work. Revalidate the entire
                # share and its revision as soon as the peer comes back.
                if disconnected:
                    connections = engine._get('system/connections')['connections']
                    disconnected = connections.get(cfg['peer'], {}).get('connected') is not True
                observation = () if disconnected else _read_observation(engine, cfg, share)
            except cosync_engine.EngineError:
                observation = ()
            if observation is None:
                # A paused folder, missing password or unexpected peer needs attention.
                return False
            if observation:
                disconnected = observation[2] is not True
                if _sequence(cfg,observation) is not None:
                    return unchanged() and time.monotonic() < deadline
                status = observation[1]
                if any(status.get(k) for k in ('error','invalid','errors','pullErrors')):
                    return False
            if attempt < 12:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                sleep(min(4.0,remaining))
    return False


def reconcile(data, cfg, event, *, sleep=None, require_config=False):
    # Short-lived async hook. Release the publication lock between attempts.
    sleep = sleep or time.sleep
    if cfg.get('mode') != 'handoff':
        return process(data,cfg,event,None)
    path=data/'config.json'
    configured=require_config or path.exists()
    deadline=time.monotonic()+65
    def unchanged():
        return _same_config(path,cfg,configured)
    # Poll outside the lock so Stop can enqueue work while a transfer runs.
    event = dict(event, _retry_outside_lock=True)
    delays = iter((0.3,0.9,2.0,3.0,4.0,5.0) if event['hook_event_name']=='SessionStart'
                  else (0.3,0.9,2.0))
    extended=False
    while True:
        if not unchanged():
            return 'PENDING'
        try:
            result = process(data,cfg,event,None)
        except (PermissionError, BlockingIOError):
            if not (data/'hook.lock').is_file():
                raise
            delay = next(delays,None)
            if delay is None:
                raise
            sleep(delay)
            continue
        if result not in ('PENDING','TRANSFERRING'):
            return result
        state = cosync_restore_status.read_status(data/'restore-status.json',mock_only=False) or {}
        issues = state.get('issue_counts',{})
        if result == 'PENDING' and issues and not any(
                code in issues for code in ('WAITING_TRANSPORT','SCAN_RETRY','RETRY','INCOMPLETE_PAIR','INCOMPLETE_MESSAGE')):
            return result
        delay = next(delays,None)
        if delay is None:
            if extended or (issues and result!='TRANSFERRING' and 'WAITING_TRANSPORT' not in issues):
                return result
            if not _wait_for_transport(data,cfg,unchanged,sleep,deadline):
                return result
            extended=True
            # Re-discover all durable queue entries, including newer edits.
            # Do not recreate an old Stop marker already consumed by another hook.
            event=dict(hook_event_name='SessionStart',_retry_outside_lock=True)
            delays=iter(())
            continue
        sleep(delay)


def main():
    if os.environ.get('COSYNCX_INDEXER') == '1':
        return
    try:
        from cosync_hook_context import config
        data, cfg = config()
        if cfg is None:
            return
        event = json.loads(sys.stdin.buffer.read(4 * 1024 * 1024 + 1))
        if event.get('hook_event_name') not in ('Stop', 'SessionStart', 'UserPromptSubmit'):
            return
        if cfg.get('mode')!='handoff' and event['hook_event_name'] == 'Stop' and not event.get('transcript_path'):
            print(json.dumps({'systemMessage': 'CoSyncX could not identify this chat. No transfer requested.'}))
            return
        result = reconcile(data, cfg, event, require_config=True)
        if result not in ('IDLE', 'SCANNED', 'UNCHANGED', 'EXCLUDED', 'COMPLETE'):
            print(json.dumps({'systemMessage': 'CoSyncX ' + result + '. Local work preserved.'}))
    except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error, cosync_engine.EngineError,
            cosync_graph_snapshot.GraphError, cosync_restore_status.StatusError, ns.SyncError):
        print(json.dumps({'systemMessage': 'CoSyncX unavailable. Check local configuration and queue.'}))


if __name__ == '__main__':
    main()
