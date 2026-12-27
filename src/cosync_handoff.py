"""One encrypted sessions share, with a content-bound sidecar per active chat."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
import tempfile
import cosync_lineage as lineage
import mock_paginated_import as indexer
from urllib.parse import urlencode

import cosync_direct_restore as direct
import cosync_graph_snapshot as graph
import cosync_hook as hooks
import cosync_publish_title as files
import cosync_receive_plan as plan
import cosync_restore_status as status
import cosync_restore_supervisor as supervisor
import nexus_sync as ns


def _side(share, identity):
    if not graph._uuid(identity):
        raise ValueError('Invalid thread ID')
    path = share / 'cosyncx-meta' / (identity + '.json')
    if path.resolve() != path or path.is_symlink():
        raise ValueError('Linked metadata')
    return path


def _read(path):
    if path.is_symlink() or path.stat().st_size > 65536:
        raise ValueError('Unexpected metadata file')
    value = json.loads(path.read_bytes())
    if not isinstance(value, dict):
        raise ValueError('Invalid metadata')
    return value


def _sent(path):
    if path.is_symlink():
        raise ValueError('Linked cache')
    try:
        record = _read(path)
        if isinstance(record.get('signature'), list) and len(record['signature']) == 2 and isinstance(record.get('detail'),dict):
            return record
    except (ValueError, FileNotFoundError):
        pass
    return {}


def _matches_bindings(bindings, fingerprints):
    # Syncthing may have replaced a file before reporting a new sequence.
    for identity, digest in fingerprints.items():
        if identity not in bindings:
            return False
        path, side, expected = bindings[identity]
        if (path.resolve(strict=True) != path or side.resolve(strict=True) != side
                or digest != expected['digest'] or _read(side) != expected
                or ns._digest(path) != digest
                or any(side.parent.glob(identity + '.sync-conflict-*.json'))):
            return False
    return True


def _check_transfer(path, expected):
    # A complete JSONL line and a matching digest do not guarantee that the
    # paginated index contains the last user message. Only mixed streams
    # require the more expensive comparison, including repeated prompts.
    digest = hashlib.sha256()
    events = completed = False
    with path.open('rb') as stream:
        while chunk := stream.readline(lineage.MAX_RECORD_BYTES + 1):
            if len(chunk) > lineage.MAX_RECORD_BYTES or not chunk.endswith(b'\n'):
                raise ValueError('Incomplete history record')
            digest.update(chunk)
            events = events or b'"user_message"' in chunk
            completed = completed or b'"UserMessage"' in chunk
    if digest.hexdigest() != expected:
        raise ValueError('Changed history')
    if not (events and completed):
        return True
    messages = indexer._VisibleMessages()
    with path.open('rb') as stream:
        while line := stream.readline(lineage.MAX_RECORD_BYTES + 1):
            if len(line) > lineage.MAX_RECORD_BYTES or not line.endswith(b'\n'):
                raise ValueError('Incomplete history record')
            if b'"user_message"' in line or b'"UserMessage"' in line:
                row = json.loads(line)
                if isinstance(row, dict) and row.get('type') == 'event_msg':
                    messages.add(row, len(line))
    if not any(tag.startswith('user:') for tag in messages.completed):
        return True
    return all(count <= messages.completed[tag] for tag, count in messages.events.items()
               if tag.startswith('user:'))


def metadata(share, *, bindings=None):
    names, edges, blocked = {}, [], set()
    catalog = ns._chat_catalog(share.parent, include_unsupported=True)
    folder = share/'cosyncx-meta'
    if folder.resolve() != folder:
        raise ValueError('Linked metadata directory')
    for path in folder.glob('*.json'):
        if graph._uuid(path.stem) and path.stem not in catalog:
            blocked.add(path.stem)
    for identity, entries in catalog.items():
        try:
            path = _side(share, identity)
            if (len(entries) != 1 or entries[0]['unsupported'] != 'PAGINATED'
                    or entries[0]['folder'] != 'sessions' or entries[0].get('history_base')
                    or any(path.parent.glob(identity + '.sync-conflict-*.json'))):
                raise ValueError()
            value = _read(path)
            source = entries[0]['path']
            if (source.resolve(strict=True) != source or not hooks.chat._NAME.fullmatch(source.name)
                    or not source.name.endswith('-' + identity + '.jsonl')
                    or value.get('v') != 1):
                raise ValueError()
            if not _check_transfer(source, value.get('digest')):
                issues = ns._catalog_issues.get()
                if issues is not None:
                    issues[identity] = 'INCOMPLETE_MESSAGE'
                blocked.add(identity)
                continue
            kind = plan.source_kind(entries)
            if kind == 'chat' and not entries[0].get('parent_thread_id'):
                title = value['title']
                if not isinstance(title, str) or not title.strip() or len(title) > 4096:
                    raise ValueError()
                names[identity] = title
            elif kind == 'subagent':
                parent = value['parent']
                if (parent != entries[0].get('parent_thread_id') or parent not in catalog
                        or parent == identity or value['status'] not in ('open', 'closed')):
                    raise ValueError()
                edges.append(dict(parent=parent, child=identity, status=value['status']))
            else:
                raise ValueError()
            if bindings is not None:
                bindings[identity] = source, path, value
        except (ValueError, KeyError, TypeError, OSError, ns.SyncError):
            blocked.add(identity)
    parents = {edge['child']:edge['parent'] for edge in edges}
    for child in parents:
        seen, node = set(), child
        while node in parents and node not in seen:
            seen.add(node)
            node = parents[node]
        if node not in names or node in blocked:
            blocked.update(seen)
    return names, [e for e in edges if e['child'] not in blocked], blocked


def _catalog(profile):
    catalog = ns._chat_catalog(profile, include_unsupported=True)
    database = profile / 'state_5.sqlite'
    if database.is_symlink() or not database.is_file():
        raise ns.SyncError('No local state')
    with closing(sqlite3.connect(database.as_uri()+'?mode=ro', uri=True, timeout=1)) as db:
        titles = {r['id']:r['thread_name'] for r in ns._parse_title_index(ns._read_title_index(profile) or b'')}
        if any(col[1] == 'title' for col in db.execute('pragma table_info(threads)')):
            for identity, title in db.execute('select id,title from threads where archived=0'):
                if title:
                    titles.setdefault(identity, title)
        active = {r[0] for r in db.execute('select id from threads where archived=0')}
    links = {e['child']:e for e in graph.read_graph(database)['edges']}
    return catalog, active, titles, links


def _signature(entries, detail):
    return [detail, [[str(e['path']), s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns]
                     for e in entries for s in [e['path'].stat()]]]


def discover(data, profile):
    catalog, active, titles, links = _catalog(profile)
    for identity in active & catalog.keys():
        if not graph._uuid(identity):
            continue
        detail = links.get(identity) or titles.get(identity)
        cache = data / (identity + '.sent')
        if _sent(cache).get('signature') == _signature(catalog[identity], detail):
            continue
        marker = data / (identity + '.pending')
        if not marker.exists() and not marker.is_symlink():
            marker.touch(mode=0o600, exist_ok=False)
    return catalog, active, titles, links


def _publish_pages(data,cfg,engine,identity,profile,exchange,marker,inventory):
    catalog, active, titles, links = inventory
    entries = catalog[identity]
    if (identity in links or plan.source_kind(entries)!='chat'
            or any(e['folder']!='sessions' or e['path'].resolve()!=e['path'] for e in entries)
            or ns._paged_lineage(entries,identity)!='PRESENT_UNVERIFIED'):
        return 'PENDING'
    pages = {lineage._page_id(e['path'],identity):e['path'] for e in entries}
    parents = {e['history_base']['thread_id'] for e in entries if e.get('history_base')}
    leaves = set(pages)-parents
    if len(leaves)!=1 or any(isinstance(e.get('history_base'),dict)
            and e['history_base'].get('thread_id') in pages
            for key, group in catalog.items() if key!=identity for e in group):
        return 'PENDING'
    leaf=pages[leaves.pop()]
    if not hooks._active(profile,identity,leaf):
        return 'PENDING'
    signature=_signature(entries,titles.get(identity))
    roots=[(v,cfg['local_root']) for v in cfg['remote_roots']]
    with tempfile.TemporaryDirectory(prefix='cosyncx-pages-') as tmp:
        stage=Path(tmp).resolve()/'flattened'
        indexer._prepare_flattened(profile,stage,identity,roots,preserve_unmapped_history=True)
        flat=ns._chat_catalog(stage,include_unsupported=True)
        if set(flat)!={identity} or len(flat[identity])!=1:
            return 'PENDING'
        def unchanged():
            return signature==_signature(entries,titles.get(identity)) and hooks._active(profile,identity,leaf)
        if not unchanged():
            return 'PENDING'
        return publish(data,cfg,engine,identity,profile,exchange,marker,
                       (flat,active,titles,links),pages=(stage,leaf,signature,unchanged))


def publish(data, cfg, engine, identity, profile, exchange, marker, inventory, *, pages=None):
    catalog, active, titles, links = inventory
    batch = cfg['_batch']
    if (data/(identity+'.publish')).exists():
        if not batch.finish(identity,recovering=True):
            batch.issues[identity]='PAIR_CHANGED'
            return 'PENDING'
    if identity not in active:
        return 'EXCLUDED' if identity in catalog else 'PENDING'
    entries = catalog.get(identity)
    if len(entries or [])>1:
        return _publish_pages(data,cfg,engine,identity,profile,exchange,marker,inventory)
    if not entries or entries[0]['unsupported'] != 'PAGINATED':
        batch.issues.setdefault(identity,'UNSUPPORTED_FORMAT')
        return 'PENDING'
    parent = entries[0].get('parent_thread_id')
    if parent:
        edge = links.get(identity)
        if parent not in active and parent in catalog:
            return 'EXCLUDED'
        if not edge or edge['parent'] != parent or parent not in active:
            batch.issues[identity]='MISSING_PARENT'
            return 'PENDING'
        detail = dict(parent=parent,status=edge['status'])
    else:
        title = titles.get(identity)
        if not isinstance(title,str) or not title.strip() or len(title)>4096:
            return 'PENDING'
        detail = dict(title=title)
    share = exchange / 'sessions'
    path = _side(share, identity)
    if any(path.parent.glob(identity + '.sync-conflict-*.json')):
        return 'TIE'
    cache = data / (identity + '.sent')
    sent = _sent(cache)
    previous = _read(path) if path.exists() else {}
    old = sent.get('detail')
    signature = _signature(entries, links.get(identity) or titles.get(identity))
    source = entries[0]['path']
    if pages:
        stage,leaf,signature,unchanged = pages
    else:
        stage,leaf,unchanged = profile,None,None
    remote = batch.index()
    if identity in batch.issues:
        return 'PENDING'
    target = share / source.relative_to(stage/'sessions')
    if identity in remote:
        other = remote[identity]
        if (len(other)!=1 or other[0]['folder']!='sessions' or other[0]['path'].name!=source.name
                or other[0].get('parent_thread_id') != parent):
            batch.issues[identity]='AMBIGUOUS_HISTORY'
            return 'PENDING'
        target=other[0]['path']
    if source.resolve(strict=True) != source or target.resolve() != target:
        return 'PENDING'
    if (signature == sent.get('signature') and previous.get('digest') == sent.get('digest')
            and marker.read_bytes()!=b'scan' and all(previous.get(k)==v for k,v in detail.items())
            and target.is_file() and target.resolve()==target and ns._digest(target)==sent.get('digest')):
        return 'UNCHANGED'
    before = ns._digest(target) if target.is_file() else None
    if previous and previous.get('digest') != before:
        # A previous local publication can be recovered only with matching evidence.
        if (before is None and sent.get('digest') and sent['digest']==previous.get('digest')
                and (ns._digest(source)==sent['digest'] or cfg.get('missing_history')=='restore_local')):
            pass
        elif not before or ns._digest(source) != before:
            batch.issues[identity] = 'MISSING_HISTORY' if not before else 'PAIR_CHANGED'
            return 'PENDING'

    def prepare(digest):
        if unchanged and not unchanged():
            return False
        return batch.record(identity,target,before,previous,dict(v=1,digest=digest,**detail))

    result = hooks._send(data,cfg,engine,identity,profile,exchange,marker,
                         family=True, catalog=catalog, original=leaf, check=unchanged,
                         source_root=stage, batch=batch, destination=target, prepare=prepare)
    if result not in ('SCANNED','UNCHANGED'):
        return result
    digest = ns._digest(target)
    value = dict(v=1,digest=digest,**detail)
    if result=='UNCHANGED' and previous != value:
        if previous and previous.get('digest') == digest:
            remote_detail = {k:previous.get(k) for k in detail}
            if remote_detail != detail and remote_detail != old:
                return 'WAITING_REMOTE' if old == detail or old is None else 'TIE'
        if digest != before or not batch.stable() or not prepare(digest):
            return 'PENDING'
    if not batch.finish(identity):
        batch.issues[identity]='PAIR_CHANGED'
        return 'PENDING'
    if (not unchanged() if pages else signature != _signature(entries, links.get(identity) or titles.get(identity))):
        return 'PENDING'
    files._atomic(cache,json.dumps(dict(signature=signature,detail=detail,digest=digest)).encode(),data)
    return result


def _key(data):
    path = data / 'journal.key'
    if not path.exists():
        files._atomic(path,os.urandom(32),data)
    if path.is_symlink() or path.stat().st_size != 32:
        raise ValueError('Invalid journal key')
    return path.read_bytes()


def _save_cache(receiver, data):
    records = {k: v for k,v in receiver._verified_sources.items() if k in receiver._last_fingerprints}
    cache = dict(records=records)
    cache['authentication'] = ns._manifest_tag(cache,receiver.key)
    files._atomic(data/'verified.json',json.dumps(cache).encode(),data)


def _load_cache(receiver, data):
    path = data/'verified.json'
    if not path.is_file() or path.is_symlink() or path.stat().st_size > 16*1024*1024:
        return
    try:
        cache = json.loads(path.read_bytes())
    except ValueError:
        return
    if not isinstance(cache,dict) or ns._manifest_tag(cache,receiver.key) != cache.get('authentication'):
        return
    for identity, (fingerprint, verified, evidence) in cache['records'].items():
        receiver.verified[identity] = tuple(verified)
        receiver._verified_sources[identity] = (fingerprint,tuple(verified),tuple(map(tuple,evidence)))


def _remember_imports(receiver,data,names,edges):
    """Do not publish path rewrites or local resume events back to the sender."""
    catalog,active,titles,links = _catalog(receiver.profile)
    remote_links = {e['child']: e for e in edges}
    for identity, fingerprint in receiver._last_fingerprints.items():
        verified = receiver.verified.get(identity)
        entries = catalog.get(identity, [])
        if not verified or len(entries)!=1 or identity not in active:
            continue
        detail = links.get(identity) or titles.get(identity)
        if detail is None or detail != (remote_links.get(identity) or names.get(identity)):
            continue
        signature = _signature(entries,detail)
        if verified[0]!=ns._digest(entries[0]['path']) or signature != _signature(entries,detail):
            continue
        info = dict(parent=detail['parent'],status=detail['status']) if isinstance(detail,dict) else dict(title=detail)
        record = dict(signature=signature,detail=info,digest=fingerprint)
        files._atomic(data/(identity+'.sent'),json.dumps(record).encode(),data)
        pending = data/(identity+'.pending')
        if pending.exists() and pending.stat().st_mtime_ns <= entries[0]['path'].stat().st_mtime_ns:
            pending.unlink(missing_ok=True)


def checkpoint(cfg, revision):
    """Cheap invalidation only. Never authorize a write based on a checkpoint."""
    profile = Path(cfg['profile'])
    exchange = Path(cfg['exchange'])
    digest = hashlib.sha256(json.dumps([cfg,revision],sort_keys=True).encode())
    paths = [profile/name for name in ('state_5.sqlite','state_5.sqlite-wal','thread_history_1.sqlite',
                                       'thread_history_1.sqlite-wal','session_index.jsonl')]
    for directory in (profile/'sessions',profile/'archived_sessions',exchange/'sessions'):
        if directory.is_dir():
            paths.extend(ns._walk(directory,reject_symlinks=True))
    for path in paths:
        try:
            info=path.lstat()
        except FileNotFoundError:
            continue
        digest.update(json.dumps([str(path),info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns]).encode())
    return digest.hexdigest()


def _outgoing(data,cfg):
    return cfg.get('transfer')!='receive' and next(data.glob('*.pending'),None)


def receive(data,cfg,engine):
    share = Path(cfg['exchange']).resolve(strict=True)/'sessions'
    folder, peer = cfg['folder'], cfg['peer']
    status_file = data/'restore-status.json'
    previous = status.read_status(status_file,mock_only=False,max_age_ms=None)
    last = previous.get('restore_event') if previous else None

    def pending():
        status.write_status(status_file,'PENDING',mock_only=False,event=last)
        return 'PENDING'

    observed = hooks._observe(engine,cfg,share)
    first = hooks._sequence(cfg,observed)
    if not first and observed and observed[2] is True and observed[3]=='valid' and (
            observed[1].get('state') in ('scanning','syncing','sync-waiting','scan-waiting')
            or observed[1].get('needFiles',0)>0):
        status.write_status(status_file,'TRANSFERRING',mock_only=False,event=last,
                            remaining_files=observed[1].get('needFiles'))
        return 'TRANSFERRING'
    if not first:
        return pending()
    stamp = data/'settled.json'
    journal = data/'backups'/'direct-restore-pending.json'
    if (previous and previous['state']=='COMPLETE' and not journal.exists()
            and not _outgoing(data,cfg) and stamp.exists()
            and not previous.get('missing_path_chats')):
        try:
            settled = _read(stamp)
            if type(settled.get('time')) not in (int,float):
                settled = {}
        except ValueError:
            settled = {}
        if (0 <= time.time()-settled.get('time',0)<60 and settled.get('stamp')==checkpoint(cfg,first)
                and hooks._revision(engine,cfg,share)==first):
            status.write_status(status_file,'COMPLETE',mock_only=False,event=last)
            return 'COMPLETE'
    stamp.unlink(missing_ok=True)
    start = time.monotonic()
    bindings = {}
    names,edges,blocked = metadata(share, bindings=bindings)
    issues=ns._catalog_issues.get()
    if issues is None:
        issues={}
    for identity in blocked:
        issues.setdefault(identity,'INCOMPLETE_PAIR')
    blocked.update(key for key,reason in issues.items() if reason in ('INVALID_HEADER','PAIR_CHANGED','AMBIGUOUS_HISTORY') and graph._uuid(key))
    stale_ties=set()
    tie_catalog=None
    for tie in data.glob('*.tie'):
        identity=tie.stem
        if not graph._uuid(identity):
            continue
        if cfg.get('transfer')=='receive' and identity in bindings:
            source,_,_=bindings[identity]
            if tie_catalog is None:
                tie_catalog=ns._chat_catalog(Path(cfg['profile']),include_unsupported=True)
            entries=tie_catalog.get(identity,[])
            if len(entries)==1 and entries[0]['folder']=='sessions':
                try:
                    choice=direct.message_policy.choose(source,entries[0]['path'],cfg['remote_roots'][0],
                                                         cfg['local_root'],subagent=identity not in names)
                    if choice=='SOURCE_MORE':
                        stale_ties.add(identity)
                        continue
                except (ValueError,OSError,ns.SyncError):
                    pass
        blocked.add(identity)
        issues.setdefault(identity,'DIVERGENT_TIE')
    titles, relations, backups = (data/k for k in ('titles','relationships','backups'))
    for directory in titles,relations,backups:
        directory.mkdir(mode=0o700,exist_ok=True)
        if directory.resolve() != directory:
            raise ValueError('Linked restore directory')
    title_bytes = b''.join((json.dumps(dict(id=k,thread_name=v))+'\n').encode() for k,v in sorted(names.items()))
    graph_bytes = json.dumps(dict(format='cosyncx-active-graph-v1',edges=edges,omitted_archived=0,
                                  omitted_missing=0)).encode()
    for path,raw in ((titles/'session_index.jsonl',title_bytes),(relations/'graph.json',graph_bytes)):
        if not path.exists() or path.read_bytes()!=raw:
            files._atomic(path,raw,data)
    quiet = 0.25
    receiver = direct.DirectReceiver(source=share.parent,titles=titles,graph=relations,profile=Path(cfg['profile']),
        backup_root=backups,key=_key(data),mappings=[(root,cfg['local_root']) for root in cfg['remote_roots']],
        codex=Path(cfg['codex']),folder_ids=(folder,),peer_id=peer,quiet_seconds=quiet,
        allow_active=True,prefer_more_messages=True,excluded_thread_ids=blocked)
    _load_cache(receiver,data)
    # Locally published histories already indexed by this profile need no resume.
    local = ns._chat_catalog(receiver.profile,include_unsupported=True)
    receiver.excluded_thread_ids |= frozenset(k for k,reason in (ns._catalog_issues.get() or {}).items() if reason=='INVALID_HEADER' and graph._uuid(k))
    evidence = receiver._index_evidence()
    for identity in set(names) | {edge['child'] for edge in edges}:
        entries = local.get(identity,[])
        if len(entries)!=1 or identity not in evidence:
            continue
        path = entries[0]['path']
        cached = data/(identity+'.sent')
        if not cached.exists() or not direct._matches_path(evidence[identity][0][0],path):
            continue
        sent = _sent(cached)
        if not sent.get('signature') or sent['signature'] != _signature(entries,sent['signature'][0]):
            continue
        digest = _read(_side(share,identity))['digest']
        if (sent.get('digest') == digest and digest == ns._digest(path)
                and (identity not in names or sent['detail'].get('title') == names[identity])):
            verified = (digest,names.get(identity))
            receiver.verified[identity] = verified
            receiver._verified_sources[identity] = (digest,verified,evidence[identity])
    def read():
        return hooks._observe(engine,cfg,share) or (folder,{},False,'unknown')
    def stable():
        return hooks._revision(engine,cfg,share) == first
    receiver.before_commit = lambda: stable() and _matches_bindings(bindings, receiver._last_fingerprints)
    runner = supervisor.RestoreSupervisor(receiver,read,status_file,mock_only=False)
    receiver.gate.observe({folder:read()},now=start)
    time.sleep(max(0,quiet-(time.monotonic()-start)))
    if not stable():
        status.write_status(status_file,'TRANSFERRING',mock_only=False,event=last)
        return 'TRANSFERRING'
    result = runner.tick()
    if result['state'] in ('COMPLETE','PENDING'):
        _save_cache(receiver,data)
    if result.get('restore_event'):
        _remember_imports(receiver,data,names,edges)
        for identity in stale_ties & receiver.verified.keys():
            if (identity in receiver._last_fingerprints
                    and receiver._last_fingerprints[identity] == bindings[identity][2]['digest']):
                (data/(identity+'.tie')).unlink(missing_ok=True)
    if result['state']=='ERROR':
        return 'ERROR'
    if blocked or issues or _outgoing(data,cfg) or result['state'] in ('PENDING','WAITING'):
        runner._publish('PENDING')
        return 'PENDING'
    if not stable():
        runner._publish('PENDING')
        return 'TRANSFERRING'
    if result['state']=='COMPLETE':
        receipt = dict(stamp=checkpoint(cfg,first),time=time.time())
        files._atomic(stamp,json.dumps(receipt).encode(),data)
    return 'COMPLETE'
