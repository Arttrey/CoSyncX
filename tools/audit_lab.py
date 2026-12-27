"""Reproduce local lab checks in isolated subprocesses. No installation."""
import argparse
import json
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

from build_codex_plugin import build

ROOT = Path(__file__).resolve().parents[1]
INTEGRATION = [
    "test_cosync_orphan_restore",
    "test_publish_discovery_codex",
    "test_mock_paginated_import.MockPaginatedImportTests.test_codex_reads_imported_pages",
    "test_mock_paginated_import.MockPaginatedImportTests.test_codex_lists_messages_in_both_paginated_pages",
    "test_mock_paginated_import.MockPaginatedImportTests.test_explicit_workspace_fallback_is_indexed_and_report_retained",
    "test_mock_paginated_import.MockPaginatedImportTests.test_direct_receiver_defers_unverified_multi_page_thread",
    "test_mock_paginated_import.MockPaginatedImportTests.test_direct_receiver_defers_multi_page_update_without_verified_index",
    "test_codex_plugin_hub",
    "test_mock_graph_restore_contract",
    "test_codex_concurrent_import",
    "test_direct_queue_codex",
    "test_cosync_direct_restore.DirectRestoreTests.test_real_codex_indexes_new_direct_chat_in_disposable_profile",
    "test_codex_contract.CodexContractTests.test_rewritten_pagination_opens_with_real_codex",
]
SUITE = """
import os, sys, unittest
sys.path[:0] = ['src', 'tests']
loader = unittest.defaultTestLoader
suite = loader.loadTestsFromNames(sys.argv[1:]) if sys.argv[1:] else loader.discover('tests')
result = unittest.TextTestRunner().run(suite)
print('Passed', result.testsRun-len(result.skipped)-len(result.errors)-len(result.failures))
sys.exit(not result.wasSuccessful() or bool(sys.argv[1:] and result.skipped))
"""


def run(root, integration):
    env = dict(os.environ)
    env.update({k: str(root) for k in ('TEMP','TMP','TMPDIR','USERPROFILE','HOME','CODEX_HOME',
                                       'LOCALAPPDATA','APPDATA')})
    env.update(NEXUS_TEST_CODEX='0', COSYNC_TEST_HUB='0', NEXUS_TEST_SYNCTHING='0',
               PYTHONDONTWRITEBYTECODE='1')
    for key in ('PLUGIN_ROOT','PLUGIN_DATA','COSYNCX_INDEXER','PYTHONPATH','NEXUS_TEST_CODEX_EXECUTABLE',
                'OPENAI_API_KEY','OPENAI_ADMIN_KEY','CHATGPT_ACCESS_TOKEN','CODEX_API_KEY'):
        env.pop(key, None)
    def check(*args):
        subprocess.run(args, cwd=ROOT, env=env, check=True, timeout=360)
    check(sys.executable, '-c', SUITE)
    for name in ('test-restore-status','test-restore-reload','test-restore-status-integration'):
        check('node', 'cursor-extension/'+name+'.js')
    for mode in ('compare','publish'):
        check(sys.executable, 'tools/bench_plugin.py', '100000', mode)
    if not integration:
        return
    if not shutil.which('codex') or not shutil.which('syncthing'):
        raise RuntimeError('Integration requires Codex and Syncthing on PATH')
    env.update(NEXUS_TEST_CODEX='1', COSYNC_TEST_HUB='1')
    check(sys.executable, '-c', SUITE, *INTEGRATION)
    market = root / 'market'
    plugin = build(market)
    home = root / 'isolated'
    home.mkdir(mode=0o700)
    data = root / 'data'
    data.mkdir(mode=0o700)
    (data/'config.json').write_text('{"mode":"handoff"}')
    env.update(CODEX_HOME=str(home), PLUGIN_DATA=str(data), PLUGIN_ROOT=str(plugin))
    for args in (['marketplace','add',str(market),'--json'],
                 ['list','--marketplace','cosyncx-lab','--available','--json']):
        out = subprocess.run([shutil.which('codex'),'plugin',*args],capture_output=True,env=env,
                             cwd=root,timeout=20,check=True)
    if b'cosyncx' not in out.stdout or b'1.0.0-beta.4' not in out.stdout:
        raise RuntimeError('Missing marketplace entry')
    print('Local marketplace entry found')
    import shlex
    handler=json.loads((plugin/'hooks/hooks.json').read_text())['hooks']['SessionStart'][0]['hooks'][0]
    command=handler['commandWindows'] if os.name=='nt' else shlex.split(handler['command'])
    timings=[]
    for _ in range(12):
        start=time.perf_counter()
        out=subprocess.run(command,capture_output=True,env=env,cwd=root,timeout=3,check=True)
        timings.append(round((time.perf_counter()-start)*1000))
        if 'hookSpecificOutput' not in json.loads(out.stdout):
            raise RuntimeError('No startup context')
    print('context_ms', timings, 'median', statistics.median(timings))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--integration', action='store_true', help='use local Codex and loopback Syncthing')
    args = parser.parse_args()
    (ROOT/'dist').mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='lab-',dir=ROOT/'dist') as temp:
        run(Path(temp),args.integration)
