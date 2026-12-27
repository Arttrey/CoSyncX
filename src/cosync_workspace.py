"""Inspect local dependencies and report changes without installing or deleting files."""
import json
import os
from pathlib import Path
import stat
import shutil
import unicodedata
import hashlib
import sys

from cosync_publish_title import _atomic
import nexus_sync as ns

LOCAL = {'.venv','venv','node_modules','.dart_tool','.gradle','.pub-cache','.flutter-sdk',
         '.dotnet-cli','.dotnet','.android','.idea','.tox','.mypy_cache','.pytest_cache',
         '.ruff_cache','__pycache__','.next','.nuxt','.turbo','.pnpm-store','pods',
         '.stfolder','.stversions','.git','.swiftpm','.build','.rustup'}
SENSITIVE = {'.ssh','.aws','.gnupg','.env','.npmrc','.pypirc','credentials.toml','.netrc','.git-credentials'}
RUNTIMES = {'python':('requirements.txt','pyproject.toml','poetry.lock','uv.lock'),
            'node':('package.json',),'dart':('pubspec.yaml',),'cargo':('cargo.toml',),
            'go':('go.mod',),'java':('pom.xml','build.gradle','build.gradle.kts'),
            'dotnet':('packages.lock.json','global.json')}
MANIFESTS = {'global.json','package.json','package-lock.json','pnpm-lock.yaml','yarn.lock','bun.lock',
             'pubspec.yaml','pubspec.lock','requirements.txt','pyproject.toml','poetry.lock',
             'uv.lock','pipfile.lock','cargo.toml','cargo.lock','go.mod','go.sum','pom.xml',
             'build.gradle','build.gradle.kts','packages.lock.json','gemfile.lock','podfile.lock'}


def _environment(root, files):
    names = {Path(path).name.casefold() for path in files}
    needed = {tool for tool, manifests in RUNTIMES.items() if names.intersection(manifests)}
    if any(name.endswith('.csproj') for name in names):
        needed.add('dotnet')
    if any(name.startswith('requirements') and name.endswith('.txt') for name in names):
        needed.add('python')
    tools = {name: bool(shutil.which(name) or name=='python' and shutil.which('python3'))
             for name in sorted(needed)}
    expected = set()
    for rel in files:
        manifest = Path(rel)
        if manifest.anchor or '..' in manifest.parts:
            raise ValueError('Unsafe manifest path')
        name = manifest.name.casefold()
        env = {'package.json':'node_modules','pubspec.yaml':'.dart_tool'}.get(name)
        parent = root/manifest.parent
        if not parent.is_relative_to(root) or parent.resolve() != parent:
            raise ValueError('Unsafe manifest path')
        if name in RUNTIMES['python'] or (name.startswith('requirements') and name.endswith('.txt')):
            if not any((parent/candidate/'pyvenv.cfg').is_file() for candidate in ('.venv','venv')):
                expected.add((manifest.parent/'.venv').as_posix())
        if env and not (parent/env).is_dir():
            expected.add((manifest.parent/env).as_posix())
    return tools,expected


def _environment_changed(root, output):
    if output.is_symlink() or not output.is_file():
        return True
    try:
        report=json.loads(output.read_bytes())
        if not isinstance(report,dict) or not isinstance(report.get('files'),dict):
            return True
        tools,expected=_environment(root,report['files'])
        return (tools!=report.get('runtimes_on_path')
                or sorted(expected)!=report.get('missing_environments'))
    except (OSError,ValueError,TypeError,RuntimeError):
        return True


def inspect(root, data):
    root = Path(root).resolve(strict=True)
    if not root.is_dir() or data == root or root in data.parents or data in root.parents:
        raise ValueError('Invalid workspace')
    output = data / 'dependencies.json'
    if output.is_symlink():
        raise ValueError('Linked workspace report')
    try:
        old = json.loads(output.read_bytes()) if output.exists() else {}
    except ValueError:
        old = {}
    if not isinstance(old,dict) or not isinstance(old.get('files',{}),dict):
        old = {}
    previous = old.get('files', {}) if old.get('root') == str(root) else {}
    files, skipped, warnings, private = {}, [], [], []

    def fail(exc):
        raise exc

    for directory, dirs, names in os.walk(root, onerror=fail):
        base = Path(directory)
        seen = set()
        keep = set(dirs)
        for name in sorted(dirs+names):
            key = name.casefold()
            path = base / name
            rel = path.relative_to(root).as_posix()
            portable = unicodedata.normalize('NFC', key)
            if portable in seen or '.sync-conflict-' in key:
                warnings.append(rel)
            seen.add(portable)
            try:
                ns._portable_parts(name,nested=False)
            except ns.SyncError:
                warnings.append(rel)
            linked = path.is_symlink() or bool(getattr(path.lstat(),'st_file_attributes',0)
                                               & stat.FILE_ATTRIBUTE_REPARSE_POINT)
            if key in SENSITIVE or key.startswith('.env.') or key.endswith(('.pem','.key','.pfx','.p12')):
                private.append(rel)
                keep.discard(name)
                continue
            if linked or key in LOCAL:
                keep.discard(name)
                if linked or key not in {'.stfolder','.stversions','__pycache__','.pytest_cache','.mypy_cache','.ruff_cache'}:
                    skipped.append(rel)
                continue
            if (base.name.casefold()=='.cargo' and key=='config.toml') or key in MANIFESTS or key.endswith('.csproj') or (key.startswith('requirements') and key.endswith('.txt')):
                if path.is_file():
                    files[rel] = ns._digest(path)
        dirs[:] = sorted(keep)
    tools,expected = _environment(root,files)
    report = dict(missing_environments=sorted(expected),
                  missing_runtimes=sorted(name for name,present in tools.items() if not present),
                  runtimes_on_path=tools, sensitive_candidates=sorted(private), root=str(root),platform=sys.platform,files=files,local=sorted(skipped),
                  conflicts=sorted(set(warnings)),added=sorted(files.keys()-previous.keys()),
                  changed=sorted(k for k in files.keys() & previous.keys() if files[k]!=previous[k]),
                  removed=sorted(previous.keys()-files.keys()))
    if report['added'] or report['changed'] or report['removed'] or set(skipped)!=set(old.get('local',[])):
        report['last_change'] = {k:report[k] for k in ('added','changed','removed','local')}
    else:
        report['last_change'] = old.get('last_change',{})
    _atomic(output,json.dumps(report,indent=2).encode(),data)
    patterns = [f'(?i){name}' for name in sorted(LOCAL- {'.stfolder','.stversions'})]
    patterns.extend('(?i)'+name for name in sorted(SENSITIVE))
    patterns += ['(?i).env.*','(?i)*.pem','(?i)*.key','(?i)*.pfx','(?i)*.p12']
    patterns += ['(?i).DS_Store','(?i)Thumbs.db','(?i)desktop.ini','(?i)*.pyc']
    _atomic(data/'stignore.fragment', ('\n'.join(patterns)+'\n').encode(),data)
    return report


def check(data, cfg, engine, revision):
    root = Path(cfg['local_root']).resolve(strict=True)
    if not cfg.get('workspace_folder'):
        return True
    folder = cfg['workspace_folder']
    if folder == cfg['folder']:
        raise ValueError('Workspace and chat shares must be distinct')
    state = revision(engine,dict(cfg,folder=folder),root)
    if state is None:
        _atomic(data/'workspace.pending.json',b'{}',data)
        return False
    marker = data/'workspace-revision.json'
    key = [str(root),folder,cfg['peer'],*state,hashlib.sha256(os.fsencode(os.environ.get('PATH',''))).hexdigest()]
    try:
        saved = json.loads(marker.read_bytes()) if marker.is_file() and not marker.is_symlink() else None
    except ValueError:
        saved = None
    if saved != key or _environment_changed(root,data/'dependencies.json'):
        inspect(root,data)
        if revision(engine,dict(cfg,folder=folder),root)!=state:
            _atomic(data/'workspace.pending.json',b'{}',data)
            return False
        _atomic(marker,json.dumps(key).encode(),data)
    (data/'workspace.pending.json').unlink(missing_ok=True)
    return True
