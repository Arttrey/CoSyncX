"""Per-hook inventory and durable publication of one history/metadata pair."""
import json
from pathlib import Path
from urllib.parse import urlencode

import cosync_publish_title as files
import nexus_sync as ns


class Batch:
    def __init__(self, data, cfg, engine, issues):
        self.data = data
        self.cfg = cfg
        self.engine = engine
        self.share = Path(cfg['exchange']).resolve() / 'sessions'
        self.issues = issues
        self.catalog = None
        self.revision = None
        self.scans = {}
        self.unavailable = False

    def index(self):
        from cosync_hook import _revision
        if self.unavailable:
            raise ValueError('Waiting for folder')
        if self.catalog is None:
            self.unavailable = True
            self.revision = _revision(self.engine, self.cfg, self.share)
            if self.revision is None:
                raise ValueError('Waiting for folder')
            self.catalog = ns._chat_catalog(self.share.parent, include_unsupported=True)
            self.unavailable = False
        return self.catalog

    def stable(self):
        from cosync_hook import _revision
        if self.revision is not None and _revision(self.engine, self.cfg, self.share) == self.revision:
            return True
        self.catalog = None
        return False

    def record(self, identity, target, before, previous, value):
        from cosync_handoff import _side, _read
        side = _side(self.share, identity)
        if ((ns._digest(target) if target.is_file() else None) != before
                or (_read(side) if side.exists() else {}) != previous
                or any(side.parent.glob(identity+'.sync-conflict-*.json'))
                or target.resolve() != target):
            return False
        # A recovered pair may be superseded by a newer local edit in this pass.
        # Its scan must never acknowledge an unfinished replacement.
        self.scans.pop(identity,None)
        op = dict(path=target.relative_to(self.share).as_posix(), original=before,
                  previous=previous, value=value)
        files._atomic(self.data/(identity+'.publish'), json.dumps(op).encode(), self.data)
        return True

    def finish(self, identity, *, recovering=False):
        from cosync_handoff import _read, _side
        from cosync_publish_chat import _NAME
        journal = self.data/(identity+'.publish')
        if journal.is_symlink():
            raise ValueError('Linked publication journal')
        if not journal.exists():
            return True
        self.index()
        op = _read(journal)
        target = self.share / op['path']
        side = _side(self.share,identity)
        match = _NAME.fullmatch(target.name)
        if (not match or match[1] != identity or target.resolve() != target
                or not target.is_relative_to(self.share) or '..' in target.parts
                or any(side.parent.glob(identity+'.sync-conflict-*.json'))):
            return False
        value, previous = op['value'], op['previous']
        current = _read(side) if side.exists() else {}
        actual = ns._digest(target) if target.is_file() else None
        if actual != value['digest']:
            if recovering and (actual == op['original'] and previous == current
                               or actual and current.get('digest') == actual):
                # No commit or a complete competing pair. Compare again normally.
                journal.unlink()
                return True
            return False
        entries = self.catalog.get(identity,[])
        if (identity in self.issues or len(entries)!=1 or entries[0]['path']!=target
                or entries[0].get('parent_thread_id')!=value.get('parent')):
            return False
        if current != value:
            if current != previous or not self.stable():
                return False
            side.parent.mkdir(mode=0o700,exist_ok=True)
            if previous:
                files._atomic(self.data/(identity+'.previous.json'),json.dumps(previous).encode(),self.data)
            if ((_read(side) if side.exists() else {}) != previous or ns._digest(target)!=actual
                    or _side(self.share,identity)!=side):
                return False
            files._atomic(side,json.dumps(value).encode(),self.data)
        self.scans[identity] = (op['path'],side.relative_to(self.share).as_posix())
        return True

    def flush(self):
        if not self.scans:
            return
        from cosync_hook import _revision
        if _revision(self.engine,self.cfg,self.share) is None:
            raise ValueError('Waiting for scan')
        # Bound URL size even for many long path names.
        params = [('folder',self.cfg['folder'])]
        for pair in self.scans.values():
            for path in pair:
                if len(params)>1 and len(urlencode(params+[('sub',path)]))>4000:
                    self.engine._post('db/scan?'+urlencode(params),{})
                    params = params[:1]
                params.append(('sub',path))
        self.engine._post('db/scan?'+urlencode(params),{})
        for identity in self.scans:
            (self.data/(identity+'.publish')).unlink(missing_ok=True)
