"""Isolated Windows clients with a temporary encrypted Linux hub over SSH."""
from pathlib import Path
import argparse, contextlib, hashlib, json, os, queue, re, secrets, shutil, subprocess, sys, tempfile, threading, time, unittest, zipfile

BASE=Path(__file__).resolve().parent
LAB=BASE.parent
EXPECTED='5714c1ce65d195c6783ae02f945b7bbd688b55d7c27f52c6aacfc26228c1bb65'

def response(proc,timeout=32):
    q=queue.Queue()
    threading.Thread(target=lambda:q.put(proc.stdout.readline()),daemon=True).start()
    line=q.get(timeout=timeout)
    if not line:
        raise RuntimeError('SSH worker closed')
    return line.strip()

@contextlib.contextmanager
def remote(ssh):
    process=subprocess.Popen([*ssh,"python3 -u -c 'import sys;exec(sys.stdin.readline())'"],
        stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True,encoding='utf-8',bufsize=1)
    try:
        code=(BASE/'hub.py').read_text(encoding='utf8')
        process.stdin.write('exec('+repr(code)+')\n')
        process.stdin.flush()
        info=json.loads(response(process))
        assert re.fullmatch('/run/CoSyncX-Lab-[A-Za-z0-9_-]+',info['root'])
        print('Isolated Linux hub started',flush=True)
        def inspect():
            process.stdin.write('inspect\n')
            process.stdin.flush()
            return json.loads(response(process))
        yield info,inspect
    finally:
        process.stdin.close()
        if process.wait(timeout=40)!=0 or response(process)!='isolated hub removed':
            raise RuntimeError('Check temporary hub cleanup')
        print('Remote service, temporary binary and data removed',flush=True)

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--host',required=True)
    parser.add_argument('--identity',required=True,type=Path)
    parser.add_argument('--outage',action='store_true')
    parser.add_argument('--conflict',action='store_true')
    parser.add_argument('--single-hook', action='store_true',help='Use beta.3 and resume the outage without another hook')
    opt=parser.parse_args()
    if opt.single_hook and not opt.outage:
        parser.error('--single-hook requires --outage')
    if not re.fullmatch('root@[a-zA-Z0-9.-]+',opt.host) or not opt.identity.is_file():
        parser.error('Expected SSH destination and existing identity')
    ssh=['ssh','-F',os.devnull,'-o','BatchMode=yes','-o','IdentitiesOnly=yes',
         '-o','StrictHostKeyChecking=yes','-o','UpdateHostKeys=no','-o','ConnectTimeout=10',
         '-o','ForwardAgent=no','-o','ServerAliveInterval=10','-i',str(opt.identity.resolve()),opt.host]
    package=LAB/'dist'/'cosyncx-lab-1.0.0-beta.2.zip'
    expected=EXPECTED
    if opt.single_hook:
        package=LAB/'dist'/'cosyncx-lab-1.0.0-beta.3.zip'
        expected='d133a61401cf1c9a05067727d28172095c965afa568106fc6b5b9d5edf17d476'
    if hashlib.sha256(package.read_bytes()).hexdigest()!=expected:
        raise ValueError('Unexpected marketplace archive')
    print(package.name,'SHA256 verified',flush=True)
    with tempfile.TemporaryDirectory(dir=BASE,prefix='probe-') as tmp:
        temp=Path(tmp)
        tempfile.tempdir=tmp
        for key in ('OPENAI_API_KEY','OPENAI_ADMIN_KEY','CHATGPT_ACCESS_TOKEN','CODEX_API_KEY',
                    'PLUGIN_ROOT','PLUGIN_DATA','COSYNCX_INDEXER','PYTHONPATH','NEXUS_TEST_CODEX_EXECUTABLE'):
            os.environ.pop(key,None)
        for key in ('TEMP','TMP','TMPDIR','USERPROFILE','HOME','CODEX_HOME','LOCALAPPDATA','APPDATA'):
            os.environ[key]=tmp
        os.environ.update(COSYNC_TEST_HUB='1',NEXUS_TEST_CODEX='1',PYTHONDONTWRITEBYTECODE='1')
        with zipfile.ZipFile(package) as z:
            z.extractall(temp/'market')
        plugin=temp/'market'/'plugins'/'cosyncx'
        sys.path[:0]=[str(plugin),str(LAB/'tests'),str(LAB/'src'),str(BASE)]
        import fixture
        assert Path(fixture.hook.__file__).parent==plugin
        with remote(ssh) as (info,inspect):
            case=fixture.HookHubTests('test_plugin_index_roundtrip')
            case.info,case.inspect,case.plugin,case.ssh=info,inspect,plugin,ssh
            case.conflict=opt.conflict
            case.outage=opt.outage
            case.single_hook=opt.single_hook
            case.password=secrets.token_urlsafe(34)
            suite=unittest.TestSuite([case])
            ok=unittest.TextTestRunner().run(suite)
            if not ok.wasSuccessful() or ok.skipped:
                raise SystemExit(1)
    print('Local profiles removed',flush=True)

if __name__=='__main__':
    main()
