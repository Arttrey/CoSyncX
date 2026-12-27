"""Run a pinned lab package in an isolated Linux process, optionally with Windows."""
import argparse, base64, contextlib, hashlib, json, os, re, secrets, shutil, socket, subprocess, sys, tempfile, time, zipfile
from pathlib import Path
from check import BASE, LAB, remote, response

STEM='cosyncx-lab-1.0.0-beta.3'
PKG_HASH='d133a61401cf1c9a05067727d28172095c965afa568106fc6b5b9d5edf17d476'
SOURCE_HASH='f54d3c9932ec712ed545408f401e20718bc52c4b2df0064e9e5be0baac8d1171'
TESTS="""test_beta_release test_codex_plugin test_plugin_fast_path test_plugin_handoff test_writer_queue
test_cosync_lineage test_cosync_message_policy test_cosync_receive_plan test_cosync_restore_status
test_cosync_publish_chat test_cosync_publish_title test_cosync_graph_snapshot test_cosync_auto_gate
test_cosync_syncthing_watch""".split()

def transmit(proc,record):
    proc.stdin.write(json.dumps(record)+'\n')
    proc.stdin.flush()

@contextlib.contextmanager
def linux(ssh,inputs):
    # Wait until the bootstrap has yielded stdin to the unprivileged process.
    cmd="python3 -u -c 'import sys;exec(sys.stdin.readline())'"
    proc=subprocess.Popen([*ssh,cmd],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True,encoding='utf8')
    try:
        boot=(BASE/'linux_bootstrap.py').read_text(encoding='utf8')
        proc.stdin.write('use_codex='+repr(inputs['codex'])+';exec('+repr(boot)+')\n')
        proc.stdin.flush()
        assert response(proc,115)=='client_ready'
        worker=(BASE/'linux_worker.py').read_text(encoding='utf8')
        proc.stdin.write('exec('+repr(worker)+')\n')
        transmit(proc,inputs)
        yield proc
    finally:
        proc.stdin.close()
        proc.stdin=None
        tail,_=proc.communicate(timeout=285)
        if proc.returncode!=0 or 'linux_client_removed' not in tail.splitlines():
            raise RuntimeError('Linux probe failed, verify cleanup separately')
        print('Temporary Linux client removed',flush=True)

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--host',required=True)
    parser.add_argument('--identity',type=Path,required=True)
    parser.add_argument('--exchange',action='store_true')
    parser.add_argument('--alternate',action='store_true',help='Only allow one connected publisher at a time')
    parser.add_argument('--codex',action='store_true',help='Use a pinned temporary Codex CLI for Linux indexing')
    parser.add_argument('--legacy',action='store_true',help='Run the separate legacy contract suite')
    options=parser.add_mutually_exclusive_group()
    options.add_argument('--rehearse',action='store_true',help='Third endpoint in a second Windows profile')
    options.add_argument('--mac',help='Authorized unprivileged user@host on a native Mac')
    parser.add_argument('--mac-identity',type=Path)
    args=parser.parse_args()
    args.third=bool(args.mac or args.rehearse)
    if args.mac_identity and not args.mac:
        parser.error('--mac-identity requires --mac')
    if args.third:
        if not (args.exchange and args.alternate and args.codex and sys.platform=='win32'):
            parser.error('Third endpoint requires Windows, --exchange --alternate --codex')
        if args.mac:
            from third_client import validate_host
            validate_host(args.mac)
            if args.mac_identity and not args.mac_identity.is_file():
                parser.error('Missing SSH identity')
    if args.legacy and (not args.codex or args.exchange):
        parser.error('--legacy requires --codex without --exchange')
    if args.alternate and not args.exchange:
        parser.error('--alternate requires --exchange')
    if not __debug__ or not re.fullmatch('root@[a-zA-Z0-9.-]+',args.host) or not args.identity.is_file():
        parser.error('Use standard Python, a known test host and an existing SSH key')
    ssh=['ssh','-F',os.devnull,'-o','BatchMode=yes','-o','IdentitiesOnly=yes',
         '-o','StrictHostKeyChecking=yes','-o','UpdateHostKeys=no','-o','ConnectTimeout=10',
         '-o','ForwardAgent=no','-o','ServerAliveInterval=10','-i',str(args.identity.resolve()),args.host]
    package=LAB/'dist'/(STEM+'.zip')
    source=LAB/'dist'/(STEM+'-source.zip')
    assert hashlib.sha256(package.read_bytes()).hexdigest()==PKG_HASH
    assert hashlib.sha256(source.read_bytes()).hexdigest()==SOURCE_HASH
    inputs=dict(legacy=args.legacy,codex=args.codex,zip=base64.b64encode(package.read_bytes()).decode(),mode='exchange' if args.exchange else 'tests')
    if not args.exchange:
        with zipfile.ZipFile(source) as z:
            inputs.update(tests={n:z.read('tests/'+n+'.py').decode() for n in TESTS},
                          bench=z.read('tools/bench_plugin.py').decode())
            if args.codex:
                modules="""test_cosync_direct_restore test_mock_graph_restore_contract test_codex_contract
test_publish_discovery_codex test_cosync_orphan_restore test_mock_paginated_import
test_direct_queue_codex test_codex_concurrent_import""".split()
                inputs['tests'].update({name:z.read('tests/'+name+'.py').decode() for name in modules})
                inputs['support']={name:z.read('src/'+name+'.py').decode() for name in
                    ('mock_direct_receiver','mock_chat_preview','cosync_publish_batch')}
        with linux(ssh,inputs) as proc:
            results=[]
            for _ in range(3):
                results.append(json.loads(response(proc,320)))
                print(results[-1],flush=True)
        if any(results[0][k] for k in ('failures','errors','skipped')):
            raise SystemExit(1)
        return
    with tempfile.TemporaryDirectory(dir=BASE,prefix='cross-') as name:
        temp=Path(name)
        tempfile.tempdir=name
        for key in ('OPENAI_API_KEY','OPENAI_ADMIN_KEY','CHATGPT_ACCESS_TOKEN','CODEX_API_KEY',
                    'PLUGIN_ROOT','PLUGIN_DATA','COSYNCX_INDEXER','PYTHONPATH','NEXUS_TEST_CODEX_EXECUTABLE'):
            os.environ.pop(key,None)
        for key in ('TEMP','TMP','TMPDIR','USERPROFILE','HOME','CODEX_HOME','LOCALAPPDATA','APPDATA'):
            os.environ[key]=name
        os.environ['PYTHONDONTWRITEBYTECODE']='1'
        with zipfile.ZipFile(package) as z:
            z.extractall(temp/'market')
        plugin=temp/'market/plugins/cosyncx'
        sys.path[:0]=[str(plugin),str(LAB/'tests'),str(LAB/'src')]
        with remote(ssh) as (info,inspect),linux(ssh,inputs) as proc:
            exchange(ssh,temp,plugin,info,inspect,proc,args.alternate,args.codex,args)
    print('Local profiles removed')
    if args.third:
        print('REHEARSAL ONLY: two Windows profiles, one Linux, no macOS' if args.rehearse
              else 'Native Windows, macOS and Linux handoff passed')


def synthetic(temp,codex,parent,child):
    threads={}
    for identity in (parent,child):
        build=temp/identity
        (build/'sessions').mkdir(parents=True)
        meta=dict(id=identity,source='vscode',cwd='/remote',timestamp='2026-01-01T00:00:00.000Z',
                  originator='codex_vscode',cli_version='0.1.0',model_provider='openai')
        if identity==child:
            meta.update(parent_thread_id=parent,source={'subagent':{'other':'guardian'}})
        items=[dict(timestamp=meta['timestamp'],type='session_meta',payload=meta)]
        for minute,content in ([(0,'test prompt'),(2,'reply back')] if identity==parent else [(0,'child reply')]):
            stamp=f'2026-01-01T00:{minute:02d}:01'
            items.extend([dict(timestamp=stamp+'.000Z',type='response_item',
                payload=dict(type='message',role='user' if identity==parent else 'assistant',
                             content=[dict(type='input_text' if identity==parent else 'output_text',text=content)])),
                dict(timestamp=stamp+'.001Z',type='event_msg',payload=dict(
                    type='user_message' if identity==parent else 'agent_message',
                    message=content,images=[],local_images=[],text_elements=[]))])
        path=build/'sessions'/f'rollout-2026-01-01T00-00-00-{identity}.jsonl'
        path.write_text(''.join(json.dumps(row)+'\n' for row in items))
        subprocess.run([codex,'migrate-rollouts','--apply','--json'],cwd=temp,
                       env=dict(os.environ,CODEX_HOME=str(build)),capture_output=True,check=True,timeout=25)
        rows=list(map(json.loads,path.read_bytes().splitlines()))
        assert rows[0]['payload']['history_mode']=='paginated'
        if identity==child:
            rows[0]['payload'].pop('subagent_history_start_ordinal',None)
        else:
            later=[r for r in rows if r.get('timestamp','')>='2026-01-01T00:02:00']
            assert later
            rows=[r for r in rows if r not in later]
        threads[identity]=rows
    return threads,later


def exchange(ssh,temp,plugin,info,inspect,proc,alternate,index_linux,args):
    import sqlite3, shlex
    import cosync_engine as engine
    import cosync_hook as hook
    import cosync_handoff as hand
    import cosync_restore_status as statuses
    from fixture import wait,shutdown
    from test_codex_contract import read_rpc_response,stop_server
    from test_plugin_handoff import ID,CHILD
    assert Path(hook.__file__).parent==plugin
    codex=shutil.which('codex')
    binary=Path(shutil.which('syncthing')).resolve()
    work,data,profile,exchange=[temp/n for n in ('Local Project','data','profile','exchange')]
    for directory in (work,data,profile,exchange/'sessions'):
        directory.mkdir(mode=0o700,parents=True)
    (profile/'config.toml').write_text('[features]\nplugins=false\nremote_plugin=false\n')
    threads,later=synthetic(temp,codex,ID,CHILD)
    title='Lab title \u2014 \u041f\u0440\u043e\u0435\u043a\u0442'
    linux_info=json.loads(response(proc))
    print('Native client:',linux_info['version'],flush=True)
    with contextlib.ExitStack() as stack:
        sockets=[stack.enter_context(socket.socket()) for _ in range(4)]
        for s in sockets:
            s.bind(('127.0.0.1',0))
        gui,link,hub_gui,hub_link=[s.getsockname()[1] for s in sockets]
    with contextlib.ExitStack() as stack:
        tunnel_args=ssh[:-1]+['-o','ExitOnForwardFailure=yes','-N']
        for port,field in ((hub_gui,'api'),(hub_link,'link')):
            tunnel_args.extend(['-L',f'127.0.0.1:{port}:127.0.0.1:{info[field]}'])
        tunnel=subprocess.Popen([*tunnel_args,ssh[-1]],stdin=subprocess.DEVNULL)
        stack.callback(tunnel.wait,timeout=10)
        stack.callback(tunnel.terminate)
        key=temp/'temporary.key'
        key.write_text(info.pop('key'),encoding='ascii')
        hub=engine.ExistingEngine(f'http://127.0.0.1:{hub_gui}',key)
        wait(hub.ping,20)
        assert not hub._get('config/folders')
        home=temp/'sync'
        engine.prepare_managed(binary,home,gui_port=gui,listen_address=f'tcp://127.0.0.1:{link}')
        url=f'http://127.0.0.1:{gui}'
        client=engine.ExistingEngine(url,home/'config.xml',config_xml=True)
        syn=subprocess.Popen([str(binary),'serve','--home',str(home),'--no-browser','--no-upgrade',
                              '--no-restart','--log-file=-'],env=engine.clean_environment(),
                             stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        stack.callback(shutdown,client,syn)
        wait(client.ping)
        peer=hub._get('system/status')['myID']
        windows_id=client._get('system/status')['myID']
        linux_id=linux_info['device']
        for identity in (linux_id,windows_id):
            device=hub._get('config/defaults/device')
            device.update(deviceID=identity,name='Temporary client',addresses=['dynamic'])
            hub._post('config/devices',device)
        share=hub._get('config/defaults/folder')
        share.update(id='chat',path=info['root']+'/vault',type='receiveencrypted',
                     rescanIntervalS=3600,fsWatcherEnabled=False,pullerPauseS=1,
                     devices=[dict(deviceID=d) for d in (peer,windows_id,linux_id)])
        hub._post('config/folders',share)
        password=secrets.token_urlsafe(34)
        client.add_peer(peer,f'tcp://127.0.0.1:{hub_link}')
        def disconnected(identity):
            return not hub._get('system/connections')['connections'].get(identity,{}).get('connected')
        def settled(previous):
            status=hub._get('db/status?folder=chat')
            return (status['state']=='idle' and status['localFiles']==4 and status['globalFiles']==4
                    and status['sequence']>previous and not status['needFiles'] and not status['errors']
                    and not status['pullErrors'] and not status.get('error'))
        if alternate:
            client._patch('config/devices/'+peer,{'paused':True})
            wait(lambda:disconnected(windows_id))
        assert {d['deviceID'] for d in client._get('config/devices')}=={peer,windows_id}
        local=client._get('config/defaults/folder')
        local.update(id='chat',path=str(exchange/'sessions'),type='sendreceive',
                     rescanIntervalS=3600,fsWatcherEnabled=False,pullerPauseS=1,
                     devices=[dict(deviceID=windows_id),dict(deviceID=peer,encryptionPassword=password)])
        client._post('config/folders',local)
        cfg=dict(mode='handoff',transfer='both',folder='chat',peer=peer,url=url,
             syncthing_config=str(home/'config.xml'),profile=str(profile),exchange=str(exchange),
             local_root=str(work),remote_roots=[linux_info['work']],codex=codex)
        (data/'config.json').write_text(json.dumps(cfg))
        transmit(proc,dict(peer=peer,link=info['link'],password=password,threads=threads,title=title,windows=str(work)))
        published=json.loads(response(proc,80))
        assert published==dict(published=2,context_linux=True)
        print('Linux context, Stop, title and child published',flush=True)
        if alternate:
            wait(lambda:settled(0),45)
            assert disconnected(windows_id) and not list((exchange/'sessions').glob('*.jsonl'))
            first=inspect()['vault']
            assert first['encrypted_names']==4 and not first['clear_markers']
            hub._patch('config/devices/'+linux_id,{'paused':True})
            wait(lambda:disconnected(linux_id))
            print('Hub stored Linux publication with Windows offline',flush=True)
            client._patch('config/devices/'+peer,{'paused':False})
        started=time.monotonic()
        def received():
            names,edges,blocked=hand.metadata(exchange/'sessions')
            return (names.get(ID)==title and len(edges)==1 and not blocked and
                    hook._revision(client,cfg,exchange/'sessions'))
        wait(received,55)
        delivered=time.monotonic()
        if alternate:
            assert disconnected(linux_id)
            sequence=hub._get('db/status?folder=chat')['sequence']
        manifest=json.loads((plugin/'hooks/hooks.json').read_text())['hooks']
        def invoke(event):
            handler=manifest[event][0]['hooks'][-1]
            cmd=handler['commandWindows'] if os.name=='nt' else shlex.split(handler['command'])
            result=subprocess.run(cmd,cwd=work,env=dict(os.environ,PLUGIN_ROOT=str(plugin),PLUGIN_DATA=str(data)),
                input=json.dumps(dict(hook_event_name=event)),capture_output=True,text=True,timeout=90,check=True)
            assert 'unavailable' not in result.stdout
            return statuses.read_status(data/'restore-status.json',mock_only=False)
        server=subprocess.Popen([codex,'app-server','--listen','stdio://'],cwd=temp,
             env=dict(os.environ,CODEX_HOME=str(profile)),stdin=subprocess.PIPE,
             stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0)
        def request(n,method,params):
            server.stdin.write((json.dumps(dict(id=n,method=method,params=params))+'\n').encode())
            return read_rpc_response(server,n)['result']
        try:
            request(1,'initialize',dict(clientInfo=dict(name='lab',version='1'),
                                        capabilities=dict(experimentalApi=True)))
            server.stdin.write(b'{"method":"initialized","params":{}}\n')
            listing=dict(limit=100,useStateDbOnly=True)
            assert not request(2,'thread/list',listing)['data']
            restored=invoke('SessionStart')
            assert restored['state']=='COMPLETE',restored['state']
            event=restored['restore_event']
            assert event['indexed'] and event['changed_chats']==2
            indexed=time.monotonic()
            entries={row['id']:row for row in request(3,'thread/list',listing)['data']}
            assert entries[ID]['name']==title and Path(entries[ID]['cwd']).samefile(work)
            for n,identity,marker in ((4,ID,'test prompt'),(5,CHILD,'child reply')):
                assert marker in json.dumps(request(n,'thread/items/list',dict(threadId=identity,limit=100)))
            with contextlib.closing(sqlite3.connect(profile/'state_5.sqlite')) as db:
                assert db.execute('select status from thread_spawn_edges where parent_thread_id=? and child_thread_id=?',
                                  (ID,CHILD)).fetchone()==('closed',)
            assert invoke('SessionStart')['restore_event']==event
            print('Windows title, workdir, parent, child, index and repeat OK',
                  'delivery_ms',round((delivered-started)*1000),'import_ms',round((indexed-delivered)*1000),flush=True)
        finally:
            stop_server(server)
        path=profile/'sessions'/f'rollout-2026-01-01T00-00-00-{ID}.jsonl'
        ordinal=max(r['ordinal'] for r in map(json.loads,path.read_bytes().splitlines()))+1
        with path.open('ab') as stream:
            for n,row in enumerate(later):
                stream.write((json.dumps(dict(row,ordinal=ordinal+n))+'\n').encode())
        start=time.monotonic()
        invoke('UserPromptSubmit')
        back=exchange/'sessions'/path.name
        assert b'reply back' in back.read_bytes()
        assert Path(json.loads(back.read_bytes().splitlines()[0])['payload']['cwd']).samefile(work)
        follow=dict(op='receive',digest=hashlib.sha256(back.read_bytes()).hexdigest())
        if alternate:
            wait(lambda:settled(sequence) and inspect()['vault']['size']>first['size'],45)
            assert disconnected(linux_id)
            client._patch('config/devices/'+peer,{'paused':True})
            wait(lambda:disconnected(windows_id))
            print('Hub stored Windows update with Linux offline',flush=True)
            if args.third:
                from third_control import forward
                follow=forward(args,hub,hub_link,windows_id,linux_id,peer,password,work,
                               linux_info['work'],back,ID,CHILD,title,settled,disconnected,inspect,wait)
            hub._patch('config/devices/'+linux_id,{'paused':False})
        transmit(proc,follow)
        verified=json.loads(response(proc,125))
        if alternate:
            assert disconnected(windows_id)
        if args.third:
            assert verified.pop('third_message') is True
            print('Linux Codex read the new third-client message',flush=True)
        if index_linux:
            assert verified.pop('linux_indexed')==2
            print('Linux Codex 0.180.0-alpha.5.1 verified title, reply, child, edge, cwd and repeat')
        assert verified==dict(reverse_digest=True,linux_path_prepared=True,source_unchanged=True)
        print('Linux reverse digest, path preparation and original OK',
              'return_ms',round((time.monotonic()-start)*1000),flush=True)
        stored=inspect()['vault']
        remote_folder=hub._get('config/folders/chat')
        assert remote_folder['type']=='receiveencrypted'
        assert not any(d.get('encryptionPassword') for d in remote_folder['devices'])
        assert stored['clear_markers']==0 and stored['encrypted_names']==4
        print('Encrypted storage',stored,flush=True)

if __name__=='__main__':
    main()
