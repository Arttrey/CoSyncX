"""Linux client under DynamicUser. Only synthetic fixtures and pinned releases."""
import base64, hashlib, io, json, os, shlex, socket, sqlite3, subprocess, sys, tempfile, time, unittest, zipfile
from contextlib import closing
from pathlib import Path

root=Path(os.environ['RUNTIME_DIRECTORY'])
assert root.parent==Path('/run') and root.name.startswith('CoSyncX-Lab-') and os.getuid()!=0
os.chdir(root)
os.umask(0o077)
(root/'scratch').mkdir(mode=0o700)
os.environ.update(HOME=str(root),TMPDIR=str(root/'scratch'),CODEX_HOME=str(root/'profile'),
                  PYTHONDONTWRITEBYTECODE='1')
tempfile.tempdir=os.environ['TMPDIR']
binary=Path(sys.argv[1])
inputs=json.loads(sys.stdin.readline())
raw=base64.b64decode(inputs['zip'],validate=True)
assert hashlib.sha256(raw).hexdigest()=='d133a61401cf1c9a05067727d28172095c965afa568106fc6b5b9d5edf17d476'
with zipfile.ZipFile(io.BytesIO(raw)) as archive:
    archive.extractall(root/'market')
plugin=root/'market/plugins/cosyncx'
sys.path[:0]=[str(plugin),str(root)]
import cosync_hook as hook
import cosync_engine as engine
import cosync_handoff as hand
import cosync_lineage as lineage
assert Path(hook.__file__).parent==plugin

def send(**msg):
    print(json.dumps(msg),flush=True)

if inputs['mode']=='tests':
    (root/'tests').mkdir(mode=0o700)
    sys.path.append(str(root/'tests'))
    if inputs['codex']:
        os.environ.update(PATH=str(binary.parent)+os.pathsep+os.environ['PATH'], NEXUS_TEST_CODEX='1')
        for module,source in inputs['support'].items():
            assert module.isidentifier()
            # The preview CLI imports sibling modules when executed as a script.
            destination=plugin/(module+'.py')
            with destination.open('x',encoding='utf8') as output:
                output.write(source)
    for name,value in inputs['tests'].items():
        assert name.isidentifier() and name.startswith('test_')
        (root/'tests'/(name+'.py')).write_text(value,encoding='utf8')
    # Spawn benchmarks before the suite allocates large synthetic records.
    measurements=[]
    (root/'tools').mkdir()
    (root/'src').symlink_to(plugin,target_is_directory=True)
    bench=root/'tools'/'bench_plugin.py'
    bench.write_text(inputs['bench'],encoding='utf8')
    for mode in ('compare','publish'):
        out=subprocess.check_output([sys.executable,'-I','-B',str(bench),'100000',mode],timeout=45,text=True)
        assert ('SOURCE_MORE' if mode=='compare' else 'PUBLISHED') in out
        measurements.append(out.strip())
    import contextlib
    selected=list(inputs['tests'])
    if inputs['codex']:
        selected.remove('test_codex_contract')
        if inputs['legacy']:
            selected=['test_codex_contract']
        else:
            selected.append('test_codex_contract.CodexContractTests.test_rewritten_pagination_opens_with_real_codex')
    suite=unittest.defaultTestLoader.loadTestsFromNames(selected)
    # Legacy test diagnostics belong on stderr, never on the JSON control stream.
    class TraceResult(unittest.TextTestResult):
        def addFailure(self,test,err):
            super().addFailure(test,err)
            print(test.id(),self.failures[-1][1][-540:],file=sys.stderr,flush=True)
        def addError(self,test,err):
            super().addError(test,err)
            print(test.id(),self.errors[-1][1][-540:],file=sys.stderr,flush=True)
    with contextlib.redirect_stdout(io.StringIO()):
        result=unittest.TextTestRunner(stream=sys.stderr,verbosity=1,resultclass=TraceResult).run(suite)
    send(platform=sys.platform,python=sys.version.split()[0],tests=result.testsRun,
         failures=len(result.failures),errors=len(result.errors),skipped=len(result.skipped))
    for measurement in measurements:
        send(benchmark=measurement)
    sys.exit(0)

def confirm_index():
    import queue,threading
    codex=binary.parent/'codex'
    version=subprocess.check_output([str(codex),'--version'],text=True,timeout=10)
    assert '0.180.0-alpha.5.1' in version
    target=root/'receive-profile'
    cache=root/'receive-data'
    target.mkdir(mode=0o700)
    cache.mkdir(mode=0o700)
    (target/'config.toml').write_text('[features]\nplugins=false\nremote_plugin=false\n')
    settings=dict(cfg,transfer='receive',profile=str(target),codex=str(codex),
                  remote_roots=[return_root,command['windows'],str(work)] if 'third_root' in follow else [return_root,str(work)])
    (cache/'config.json').write_text(json.dumps(settings))
    env=dict(os.environ,CODEX_HOME=str(target),PLUGIN_ROOT=str(plugin),PLUGIN_DATA=str(cache))
    server=subprocess.Popen([str(codex),'app-server','--listen','stdio://'],cwd=work,env=env,
        stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0)
    replies=queue.Queue()
    def read():
        for line in server.stdout:
            replies.put(json.loads(line))
        replies.put(None)
    threading.Thread(target=read,daemon=True).start()
    def request(num,method,params):
        server.stdin.write((json.dumps(dict(id=num,method=method,params=params))+'\n').encode())
        while True:
            msg=replies.get(timeout=20)
            if msg is None:
                raise RuntimeError('Codex stopped')
            if msg.get('id')==num:
                return msg['result']
    def restore():
        cmd=manifest['SessionStart'][0]['hooks'][-1]['command']
        subprocess.run(shlex.split(cmd),cwd=work,env=env,input='{"hook_event_name":"SessionStart"}',
                       check=True,timeout=85,text=True,capture_output=True)
        status=json.loads((cache/'restore-status.json').read_bytes())
        assert status['state']=='COMPLETE', (status['state'],status.get('issue_counts'))
        return status['restore_event']
    try:
        request(1,'initialize',dict(clientInfo=dict(name='lab',version='1'),
                                    capabilities=dict(experimentalApi=True)))
        server.stdin.write(b'{"method":"initialized","params":{}}\n')
        listing=dict(limit=100,useStateDbOnly=True)
        assert not request(2,'thread/list',listing)['data']
        event=restore()
        assert event['indexed'] and event['changed_chats']==2
        entries={row['id']:row for row in request(3,'thread/list',listing)['data']}
        assert entries[parent]['name']==command['title']
        assert Path(entries[parent]['cwd']).samefile(work)
        messages=json.dumps(request(4,'thread/items/list',dict(threadId=parent,limit=100)))
        assert 'test prompt' in messages and 'reply back' in messages
        if 'third_root' in follow:
            assert follow['marker'] in messages
        assert 'child reply' in json.dumps(request(5,'thread/items/list',dict(threadId=child,limit=100)))
        with closing(sqlite3.connect(target/'state_5.sqlite')) as db:
            assert db.execute('select status from thread_spawn_edges where parent_thread_id=? and child_thread_id=?',
                              (parent,child)).fetchone()==('closed',)
        assert restore()==event
        return event['changed_chats']
    finally:
        server.stdin.close()
        try:
            server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()

assert inputs['mode']=='exchange'
home=root/'sync'
with socket.socket() as a,socket.socket() as b:
    a.bind(('127.0.0.1',0))
    b.bind(('127.0.0.1',0))
    api,link=a.getsockname()[1],b.getsockname()[1]
engine.prepare_managed(binary,home,gui_port=api,listen_address=f'tcp://127.0.0.1:{link}')
url=f'http://127.0.0.1:{api}'
client=engine.ExistingEngine(url,home/'config.xml',config_xml=True)
def wait(check,timeout=45):
    until=time.monotonic()+timeout
    while time.monotonic()<until:
        try:
            if check():
                return
        except engine.EngineError:
            pass
        time.sleep(0.2)
    raise RuntimeError('Linux client timed out')

proc=subprocess.Popen([str(binary),'serve','--home',str(home),'--no-browser','--no-upgrade',
                       '--no-restart','--log-file=-'],env=engine.clean_environment(),
                      stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,stdin=subprocess.DEVNULL)
try:
    wait(client.ping,15)
    own=client._get('system/status')['myID']
    send(device=own,work=str(root/'Lab Project'),version=client._get('system/version')['version'])
    raw=sys.stdin.readline()
    if not raw:
        sys.exit(0)
    command=json.loads(raw)
    peer=command['peer']
    client.add_peer(peer,'tcp://127.0.0.1:'+str(command['link']))
    work,data,profile,exchange=[root/name for name in ('Lab Project','data','profile','exchange')]
    for folder in (work,data,profile/'sessions',exchange/'sessions'):
        folder.mkdir(parents=True,mode=0o700)
    folder=client._get('config/defaults/folder')
    folder.update(id='chat',path=str(exchange/'sessions'),type='sendreceive',fsWatcherEnabled=False,
                  rescanIntervalS=3600,pullerPauseS=1,devices=[dict(deviceID=own),
                    dict(deviceID=peer,encryptionPassword=command['password'])])
    client._post('config/folders',folder)
    assert {d['deviceID'] for d in client._get('config/devices')}=={peer,own}
    cfg=dict(mode='handoff',transfer='send',folder='chat',peer=peer,url=url,
             syncthing_config=str(home/'config.xml'),profile=str(profile),exchange=str(exchange),
             local_root=str(work),remote_roots=[command['windows']],codex=sys.executable)
    (data/'config.json').write_text(json.dumps(cfg))
    threads=command['threads']
    parent,child=threads
    def path(identity):
        return profile/'sessions'/('rollout-2026-01-01T00-00-00-'+identity+'.jsonl')
    with closing(sqlite3.connect(profile/'state_5.sqlite')) as db,db:
        db.execute('create table threads(id text, archived integer, rollout_path text)')
        db.execute('create table thread_spawn_edges(parent_thread_id,child_thread_id,status)')
        db.execute('insert into thread_spawn_edges values (?,?,?)',(parent,child,'closed'))
        for identity,rows in threads.items():
            assert rows[0]['payload']['id']==identity
            rows[0]['payload']['cwd']=str(work)
            path(identity).write_text(''.join(json.dumps(row)+'\n' for row in rows))
            db.execute('insert into threads values (?,0,?)',(identity,str(path(identity))))
    (profile/'session_index.jsonl').write_text(json.dumps(dict(id=parent,thread_name=command['title']))+'\n')
    wait(lambda:hook._revision(client,cfg,exchange/'sessions'))
    manifest=json.loads((plugin/'hooks/hooks.json').read_text())['hooks']
    env=dict(os.environ,PLUGIN_ROOT=str(plugin),PLUGIN_DATA=str(data))
    def invoke(action):
        command=manifest[action][0]['hooks'][0]['command']
        return subprocess.run(shlex.split(command),cwd=work,env=env,check=True,timeout=85,
            input=json.dumps(dict(hook_event_name=action,transcript_path=str(path(parent)))),
            text=True,capture_output=True).stdout
    hint=json.loads(invoke('SessionStart'))['hookSpecificOutput']['additionalContext']
    assert 'Running on linux' in hint
    original=path(parent).read_bytes()
    assert not invoke('Stop').strip()
    assert not list(data.glob('*.pending'))
    assert (exchange/'sessions'/path(parent).name).read_bytes()==original
    send(published=2,context_linux=True)
    raw=sys.stdin.readline()
    if not raw:
        sys.exit(0)
    follow=json.loads(raw)
    assert follow['op']=='receive'
    # Reconnect immediately when the hub has released this test peer.
    if not client._get('system/connections')['connections'].get(peer,{}).get('connected'):
        client._patch('config/devices/'+peer,{'paused':True})
        client._patch('config/devices/'+peer,{'paused':False})
    def arrived():
        incoming=exchange/'sessions'/path(parent).name
        if not hook._revision(client,cfg,exchange/'sessions') or not incoming.is_file():
            return False
        return hashlib.sha256(incoming.read_bytes()).hexdigest()==follow['digest'] and not hand.metadata(incoming.parent)[2]
    wait(arrived)
    prepared=root/'prepared'
    return_root=follow.get('third_root',command['windows'])
    assert lineage.prepare_lineage(exchange,prepared,parent,[(return_root,str(work))])==1
    updated=prepared/'sessions'/path(parent).name
    assert Path(json.loads(updated.read_bytes().splitlines()[0])['payload']['cwd']).samefile(work)
    assert b'reply back' in updated.read_bytes() and path(parent).read_bytes()==original
    extra=dict(linux_indexed=confirm_index()) if inputs['codex'] else {}
    if 'third_root' in follow:
        assert inputs['codex'] and follow['marker'].encode() in updated.read_bytes()
        extra['third_message']=True
    assert path(parent).read_bytes()==original
    send(reverse_digest=True,linux_path_prepared=True,source_unchanged=True,**extra)
finally:
    try:
        client._post('system/shutdown',{})
    except engine.EngineError:
        pass
    try:
        proc.wait(timeout=12)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
