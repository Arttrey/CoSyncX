"""Alternate two local marketplace builds in fresh Python processes."""
import argparse
import json
import os
from pathlib import Path
import shlex
import statistics
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
WORKER = """import sys
sys.path.insert(0,sys.argv[1])
import cosync_message_policy, cosync_publish_chat
sys.path.insert(0,sys.argv[2])
from bench_plugin import benchmark
benchmark(100000,sys.argv[3])
"""


def measure(market, root, env, data):
    plugin = market/'plugins/cosyncx'
    manifest = json.loads((plugin/'hooks/hooks.json').read_bytes())
    handler = manifest['hooks']['SessionStart'][0]['hooks'][0]
    cmd = handler['commandWindows'] if os.name=='nt' else shlex.split(handler['command'])
    ctx = dict(env,PLUGIN_DATA=str(data),PLUGIN_ROOT=str(plugin))
    row = {}
    start = time.perf_counter()
    res = subprocess.run(cmd,env=ctx,cwd=root,capture_output=True,check=True,timeout=4)
    row['context_ms'] = round((time.perf_counter()-start)*1000,1)
    assert 'hookSpecificOutput' in json.loads(res.stdout)
    for mode,expected in [('compare','SOURCE_MORE'),('publish','PUBLISHED')]:
        proc = subprocess.run([sys.executable,'-I','-S','-B','-c',WORKER,str(plugin),str(ROOT/'tools'),mode],
                              cwd=root,env=ctx,capture_output=True,check=True,timeout=90)
        result=proc.stdout.decode().split()
        assert result[2]==expected
        row[mode+'_s']=float(result[3])
        row[mode+'_MiB']=float(result[5])
    return row


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('market',type=Path,nargs='+')
    parser.add_argument('--repeat',type=int,default=3)
    args=parser.parse_args()
    markets=[m.resolve(strict=True) for m in args.market]
    results={m.name:[] for m in markets}
    with tempfile.TemporaryDirectory(dir=ROOT/'dist',prefix='paired-') as name:
        root=Path(name)
        data=root/'data'
        data.mkdir(mode=0o700)
        (data/'config.json').write_text('{"mode":"handoff"}')
        env=dict(os.environ)
        env.pop('COSYNCX_INDEXER',None)
        for key in ('TEMP','TMP','TMPDIR','USERPROFILE','HOME','CODEX_HOME','LOCALAPPDATA','APPDATA'):
            env[key]=name
        for n in range(args.repeat):
            for m in markets[::1 if n%2==0 else -1]:
                results[m.name].append(measure(m,root,env,data))
    for label,rows in results.items():
        median={k:round(statistics.median(r[k] for r in rows),3) for k in rows[0]}
        print(json.dumps(dict(build=label,median=median,samples=rows)))
