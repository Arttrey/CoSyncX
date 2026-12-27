"""Local-only context for the synchronous SessionStart hook."""
import json
import os
from pathlib import Path
import sys

import cosync_restore_status


def config():
    data = Path(os.environ['PLUGIN_DATA'])
    if not data.is_absolute() or data.is_symlink():
        raise ValueError()
    data.mkdir(mode=0o700, parents=True, exist_ok=True)
    data = data.resolve(strict=True)
    path = data / 'config.json'
    if not path.is_file():
        return data, None
    if path.is_symlink() or path.stat().st_size > 65536:
        raise ValueError()
    cfg = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(cfg, dict):
        raise ValueError()
    return data, cfg


def context(data, cfg):
    """The synchronous path uses local metadata only."""
    status = None
    if cfg.get('mode') == 'handoff':
        status = cosync_restore_status.read_status(data/'restore-status.json',mock_only=False,max_age_ms=30000)
    elif cfg.get('restore_status'):
        status = cosync_restore_status.read_status(Path(cfg['restore_status']), mock_only=False, max_age_ms=30000)
    state = status['state'] if status else 'UNKNOWN'
    if cfg.get('transfer')!='receive' and state!='ERROR':
        with os.scandir(data) as entries:
            if any(entry.name.endswith(('.pending','.running','.publish')) for entry in entries):
                state = 'PENDING'
    hint = ('Running on ' + sys.platform + '. Check the current working directory and local '
            'toolchain before using paths or commands from another machine. '
            'CoSyncX local restore status is ' + state + '. This does not confirm delivery to the VPS.')
    result = {'hookSpecificOutput': {'hookEventName': 'SessionStart', 'additionalContext': hint}}
    if (data/'dependencies.json').is_file():
        result['hookSpecificOutput']['additionalContext'] += (
            ' Review the local dependencies.json report in CoSyncX plugin data and use local runtimes. '
            'Never reuse virtual environments from other operating systems.')
    if (data/'workspace.pending.json').is_file():
        result['hookSpecificOutput']['additionalContext'] += ' Project files may still be transferring.'
        result['systemMessage'] = 'CoSyncX project transfer pending.'
    if (data/'issues.json').is_file():
        result['hookSpecificOutput']['additionalContext'] += ' Check local CoSyncX issues.json for deferred histories.'
    if state not in ('COMPLETE','SCANNED'):
        result['systemMessage'] = 'CoSyncX sync status ' + state.lower() + '. Check for newer work before editing.'
    return result


def main():
    if os.environ.get('COSYNCX_INDEXER') == '1':
        return
    try:
        data, cfg = config()
        result = context(data, cfg) if cfg is not None else {'systemMessage': 'CoSyncX is not configured.'}
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        result = {'systemMessage': 'CoSyncX status unavailable.'}
    print(json.dumps(result))


if __name__ == '__main__':
    main()
