"""Local setup and diagnostics for the CoSyncX plugin. No remote connections."""
from collections import Counter
import argparse
import json
import sqlite3
from pathlib import Path
import sys
from urllib.parse import urlsplit

import cosync_restore_backup as backup
import cosync_restore_status as status
import nexus_sync as ns

TEMPLATE = {
    'mode':'handoff', 'transfer':'receive', 'missing_history':'defer',
    'profile':'', 'exchange':'', 'local_root':'', 'remote_roots':[],
    'folder':'chat', 'peer':'', 'url':'http://127.0.0.1:8384',
    'syncthing_config':'', 'codex':''
}


def _load(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_size>4*1024*1024:
        raise ValueError('Missing or unsafe local file')
    value=json.loads(path.read_bytes())
    if not isinstance(value,dict):
        raise ValueError('Expected object')
    return value


def validate(data,cfg):
    problems=[]
    if cfg.get('mode')!='handoff' or cfg.get('transfer','both') not in ('both','receive','send'):
        problems.append('mode')
    if cfg.get('missing_history','defer') not in ('defer','restore_local'):
        problems.append('missing_history')
    if set(cfg)-set(TEMPLATE)-{'workspace_folder','remote_root'}:
        problems.append('unknown_fields')
    for key in ('peer','folder'):
        if not isinstance(cfg.get(key),str) or not cfg[key].strip():
            problems.append(key)
    if cfg.get('workspace_folder') and cfg['workspace_folder']==cfg.get('folder'):
        problems.append('workspace_folder')
    try:
        url=urlsplit(cfg['url'])
        if (url.scheme!='http' or url.hostname!='127.0.0.1' or not url.port or url.username is not None
                or url.password is not None or url.path not in ('','/') or url.query or url.fragment):
            problems.append('url')
    except (AttributeError,KeyError,ValueError,TypeError):
        problems.append('url')
    roots={'data':data}
    for key in ('profile','exchange','local_root','syncthing_config','codex'):
        value=cfg.get(key)
        try:
            path=Path(value)
            directory=key in ('profile','exchange','local_root')
            if (not path.is_absolute() or path.resolve(strict=True)!=path
                    or not (path.is_dir() if directory else path.is_file())):
                raise ValueError()
            if key=='profile' and not (path/'state_5.sqlite').is_file():
                problems.append('profile_index')
            if key=='exchange' and (not (path/'sessions').is_dir()
                    or (path/'sessions').resolve()!=path/'sessions'):
                problems.append('exchange_sessions')
            roots[key]=path
        except (OSError,ValueError,TypeError,RuntimeError):
            problems.append(key)
    for k,path in roots.items():
        for other,parent in roots.items():
            if k!=other and (path==parent or parent in path.parents):
                problems.append('overlap_'+k+'_'+other)
    remote=cfg.get('remote_roots')
    if not isinstance(remote,list) or not remote:
        problems.append('remote_roots')
    else:
        for path in remote:
            try:
                ns.map_path(path,path,path)
            except ns.SyncError:
                problems.append('remote_roots')
    return sorted(set(problems))


def report(data):
    config=_load(data/'config.json')
    errors=validate(data,config)
    state=status.read_status(data/'restore-status.json',mock_only=False)
    queue=Counter(p.suffix[1:] for p in data.iterdir() if p.suffix in
                  ('.pending','.running','.publish','.tie') and not p.is_symlink())
    issues={}
    if (data/'issues.json').exists():
        issues=status.issue_counts(_load(data/'issues.json'))
    return dict(configuration_errors=errors,queue=queue,issues=issues,
                local_status=state['state'] if state else 'UNKNOWN',
                project_pending=(data/'workspace.pending.json').exists(),
                transport_verified=False)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=['init','doctor','restore-copy'])
    parser.add_argument('--data',required=True,type=Path,help='Absolute private plugin data directory')
    parser.add_argument('--output',type=Path,help='New separate directory for the recovery rehearsal')
    args=parser.parse_args(argv)
    data=args.data
    if not data.is_absolute() or data.resolve()!=data:
        parser.error('Use an absolute directory without links')
    if args.action=='init':
        data.mkdir(mode=0o700,parents=True,exist_ok=True)
        with (data/'config.json').open('x',encoding='utf-8') as out:
            json.dump(TEMPLATE,out,indent=2)
        print('Template created. Fill in the local paths and hub ID before use.')
        return 0
    if args.action=='doctor':
        info=report(data)
        print(json.dumps(info,indent=2))
        return 2 if info['configuration_errors'] else 0
    if not args.output or not args.output.is_absolute():
        parser.error('Provide a new absolute --output directory')
    cfg=_load(data/'config.json')
    if validate(data,cfg):
        raise ValueError('Check configuration first')
    for folder in (data,*(Path(cfg[k]) for k in ('profile','exchange','local_root'))):
        if folder in args.output.resolve().parents:
            raise ValueError('Output must be outside all active folders')
    backup.restore_copy(data/'backups'/'latest',args.output)
    print('Selected files verified and copied. Original profile unchanged.')
    return 0


def run(argv=None):
    try:
        return main(argv)
    except (OSError,ValueError,TypeError,backup.BackupError,sqlite3.Error):
        print('Check configuration, file permissions, backup integrity and output directory.',file=sys.stderr)
        return 2


if __name__=='__main__':
    sys.exit(run())
