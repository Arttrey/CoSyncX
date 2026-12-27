"""Assemble an isolated local marketplace. Does not install anything."""
import json
from pathlib import Path
import shutil
import sys

ROOT = Path(__file__).resolve().parents[1]
MODULES = """cosync_cli cosync_hook cosync_batch cosync_hook_context cosync_auto_gate cosync_engine cosync_lineage cosync_message_policy
cosync_publish_chat cosync_publish_title cosync_receive_plan cosync_restore_backup
cosync_restore_status cosync_handoff cosync_direct_restore cosync_winlocks cosync_graph_snapshot
cosync_orphan_restore cosync_quiescence cosync_restore_supervisor cosync_syncthing_watch
cosync_workspace mock_graph_restore mock_chat_sync mock_journal mock_paginated_import nexus_sync""".split()


def handler(action, background=False):
    # Avoid shell-dependent environment substitution on Windows.
    command = 'python3 -I -S -c "import os,runpy,sys;sys.path.insert(0,os.environ[\'PLUGIN_ROOT\']);runpy.run_module(\'cosync_hook\',run_name=\'__main__\')" ' + action
    if action == 'context':
        command = "python3 -I -S -c \"import os,sys;sys.path.insert(0,os.environ['PLUGIN_ROOT']);import cosync_hook_context as ctx;ctx.main()\" context"
    return {'type': 'command', 'command': command, 'commandWindows': command.replace('python3 ', 'python ', 1),
            'timeout': 180 if background else 3, 'async': background}


def build(dest):
    root = dest / 'plugins' / 'cosyncx'
    dest.mkdir(parents=True, exist_ok=False)
    (root / 'hooks').mkdir(parents=True)
    (root / '.codex-plugin').mkdir()
    (dest / '.agents' / 'plugins').mkdir(parents=True)
    manifest = dict(name='cosyncx', version='1.0.0-beta.4',
                    description='Exchange active chats, titles and subagents through an encrypted Syncthing hub.')
    for file in ('plugin.json', '.codex-plugin/plugin.json'):
        (root / file).write_text(json.dumps(manifest, indent=2), encoding='utf-8')
    hooks = {'SessionStart': [{'hooks': [handler('context'), handler('send', True)]}],
             'UserPromptSubmit': [{'hooks': [handler('send', True)]}],
             'Stop': [{'hooks': [handler('send', True)]}]}
    (root / 'hooks/hooks.json').write_text(json.dumps({'hooks':hooks}, indent=2), encoding='utf-8')
    catalog = {'name':'cosyncx-lab', 'interface':{'displayName':'CoSyncX Lab'},
               'plugins':[{'name':'cosyncx','source':{'source':'local','path':'./plugins/cosyncx'},
                           'policy':{'installation':'AVAILABLE','authentication':'ON_USE'},'category':'Developer Tools'}]}
    (dest / '.agents/plugins/marketplace.json').write_text(json.dumps(catalog, indent=2), encoding='utf-8')
    for module in MODULES:
        shutil.copyfile(ROOT / 'src' / (module+'.py'), root / (module+'.py'))
    shutil.copyfile(ROOT / 'LICENSE', root / 'LICENSE')
    shutil.copyfile(ROOT / 'docs/CODEX_PLUGIN.md', root / 'README.md')
    return root


if __name__ == '__main__':
    build(Path(sys.argv[1]).absolute())
