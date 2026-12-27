"""Adapted from the beta.2 loopback test for a temporary remote hub."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shlex
import shutil
import socket
import subprocess
import sys
import time
import unittest

import cosync_engine as engine
import cosync_hook as hook
import test_codex_plugin as fixtures
from test_plugin_fast_path import line


def wait(check, timeout=30):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if check():
                return
        except engine.EngineError:
            pass
        time.sleep(0.1)
    raise AssertionError('local Syncthing did not settle')


def shutdown(client, proc):
    if proc.poll() is not None:
        return
    try:
        client._post('system/shutdown', {})
    except engine.EngineError:
        pass
    try:
        proc.wait(timeout=20)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


@unittest.skipUnless(os.environ.get('COSYNC_TEST_HUB') == '1' and shutil.which('syncthing'), 'opt-in')
class HookHubTests(unittest.TestCase):
    def setup_hub(self, *, extra_receiver=False):
        count = 4 if extra_receiver else 3
        binary = Path(shutil.which('syncthing')).resolve()
        with ExitStack() as stack:
            socks = [stack.enter_context(socket.socket()) for _ in range(2*count)]
            for s in socks:
                s.bind(('127.0.0.1',0))
            ports = [s.getsockname()[1] for s in socks]
        self.remote_root = self.info['root']
        args=self.ssh[:-1]+['-o','ExitOnForwardFailure=yes','-N']
        for local,field in ((ports[1],'api'), (ports[count+1],'link')):
            args.extend(['-L',f'127.0.0.1:{local}:127.0.0.1:{self.info[field]}'])
        def open_tunnel():
            self.tunnel=subprocess.Popen([*args,self.ssh[-1]],stdin=subprocess.DEVNULL)
        open_tunnel()
        self.reconnect=open_tunnel
        def close_tunnel():
            self.tunnel.terminate()
            self.tunnel.wait(timeout=10)
        self.disconnect=close_tunnel
        self.addCleanup(close_tunnel)
        clients, ids = [], []
        for i in range(count):
            if i==1:
                keyfile=self.root/'ephemeral.key'
                keyfile.write_text(self.info.pop('key'),encoding='ascii')
                client=engine.ExistingEngine(f'http://127.0.0.1:{ports[1]}',keyfile)
                wait(client.ping,20)
                assert not client._get('config/folders')
                clients.append(client)
                ids.append(client._get('system/status')['myID'])
                print('VPS tunnel ready',client._get('system/version')['version'],flush=True)
                continue
            home = self.root / str(i)
            engine.prepare_managed(binary, home, gui_port=ports[i], listen_address=f'tcp://127.0.0.1:{ports[i+count]}')
            client = engine.ExistingEngine(f'http://127.0.0.1:{ports[i]}', home / 'config.xml', config_xml=True)
            log = (self.root / f'engine-{i}.log').open('wb')
            self.addCleanup(log.close)
            proc = subprocess.Popen([str(binary),'serve','--home',str(home),'--no-browser','--no-upgrade',
                                     '--no-restart','--log-file=-'], env=engine.clean_environment(),
                                    stdout=log, stderr=subprocess.STDOUT,
                                    creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
            self.addCleanup(shutdown, client, proc)
            wait(client.ping)
            clients.append(client)
            ids.append(client._get('system/status')['myID'])
        endpoints = [i for i in range(count) if i!=1]
        for i,j in [(1,i) for i in endpoints]+[(i,1) for i in endpoints]:
            if i==1:
                device=clients[1]._get('config/defaults/device')
                device.update(deviceID=ids[j],name='temporary',addresses=['dynamic'])
                clients[1]._post('config/devices',device)
            else:
                clients[i].add_peer(ids[j], f'tcp://127.0.0.1:{ports[count+j]}')
        receiver = self.root/'receiver'/'sessions'
        receiver.mkdir(parents=True)
        # Short retry only in these disposable shares. The receiver can see an
        # index before a freshly encrypted block becomes available on the hub.
        shares = [self.dst.parent,self.remote_root+'/vault',receiver]
        if extra_receiver:
            shares.append(self.root/'third'/'sessions')
            shares[-1].mkdir(parents=True)
        for i,path in enumerate(shares):
            folder = clients[i]._get('config/defaults/folder')
            peers = [{'deviceID':ids[i]}]
            if i == 1:
                peers.extend([{'deviceID':ids[j]} for j in endpoints])
            else:
                peers.append({'deviceID':ids[1], 'encryptionPassword':self.password})
            folder.update(id='chat', path=str(path), devices=peers, fsWatcherEnabled=False,
                          rescanIntervalS=3600, pullerPauseS=1, type='receiveencrypted' if i == 1 else 'sendreceive')
            clients[i]._post('config/folders',folder)
        for i in endpoints:
            self.assertEqual({d['deviceID'] for d in clients[i]._get('config/devices')},{ids[1],ids[i]})
        self.assertEqual(clients[1]._get('config/folders/chat')['type'],'receiveencrypted')
        print('Three clients configured with the VPS as their only peer',flush=True)
        self.cfg.update(peer=ids[1], url=f'http://127.0.0.1:{ports[0]}',
                        syncthing_config=str(self.root/'0'/'config.xml'))
        wait(lambda: hook._revision(clients[0],self.cfg,self.dst.parent))
        wait(lambda: clients[2]._get('db/completion?folder=chat&device='+ids[1])['remoteState']=='valid')
        plugin = self.plugin
        # Signal every node before waiting for individual wrappers. A paused
        # peer may otherwise keep an index handle while its parent exits.
        def signal_shutdown():
            for client in clients[0:1]+clients[2:]:
                try:
                    client._post('system/shutdown', {})
                except engine.EngineError:
                    pass
        self.addCleanup(signal_shutdown)
        return receiver, clients, ports, plugin

    @unittest.skipUnless(os.environ.get('NEXUS_TEST_CODEX') == '1' and shutil.which('codex'),'requires Codex')
    def test_plugin_index_roundtrip(self):
        import test_plugin_handoff as hand
        from test_codex_contract import read_rpc_response, stop_server
        from contextlib import closing
        import sqlite3
        import cosync_handoff as bridge
        import cosync_restore_status as statuses
        hand.HandoffTests.setUp(self)
        codex = shutil.which('codex')
        self.cfg.update(transfer='send',codex=codex, remote_root='/remote', workspace_folder='workspace')
        receiver, clients, ports, plugin = self.setup_hub(extra_receiver=True)
        clients[3].set_folder_paused('chat',True)
        clients[3]._patch('config/folders/chat',{'type':'receiveonly'})
        profile = self.root/'second-profile'
        work = self.root/'second-workspace'
        data = self.root/'second-data'
        for directory in (profile,work,data):
            directory.mkdir(mode=0o700)
        profile_config = '[features]\nplugins=false\nremote_plugin=false\n'
        (profile/'config.toml').write_text(profile_config)
        (self.profile/'config.toml').write_text(profile_config)
        # Build paginated input with the installed client, not with hand-coded ordinals.
        for attr,key in [('src',hand.ID),('child',hand.CHILD)]:
            old=getattr(self,attr)
            new=old.with_name(f'rollout-2026-01-01T00-00-00-{key}.jsonl')
            old.rename(new)
            setattr(self,attr,new)
            with closing(sqlite3.connect(self.db)) as db,db:
                db.execute('UPDATE threads SET rollout_path=? WHERE id=?',(str(new),key))
        for path,identity in [(self.src,hand.ID),(self.child,hand.CHILD)]:
            payload = json.loads(path.read_bytes().splitlines()[0])['payload']
            payload.pop('history_mode')
            payload.update(timestamp='2026-01-01T00:00:00.000Z',originator='codex_vscode',
                           cli_version='0.1.0',model_provider='openai')
            row = dict(timestamp=payload['timestamp'],type='session_meta',payload=payload)
            child = identity == hand.CHILD
            role = 'assistant' if child else 'user'
            content = 'child reply' if child else 'test prompt'
            items = [row, dict(timestamp='2026-01-01T00:00:01.000Z',type='response_item',
                           payload=dict(type='message',role=role,content=[dict(
                               type='output_text' if child else 'input_text',text=content)])),
                     dict(timestamp='2026-01-01T00:00:01.001Z',type='event_msg',
                           payload=dict(type='agent_message' if child else 'user_message',
                                        message=content,images=[],local_images=[],text_elements=[]))]
            if not child:
                items += [
                    dict(timestamp='2026-01-01T00:02:00.000Z',type='response_item',
                         payload=dict(type='message',role='user',content=[
                             dict(type='input_text',text='reply back')])),
                    dict(timestamp='2026-01-01T00:02:00.001Z',type='event_msg',
                         payload=dict(type='user_message',message='reply back',
                                      images=[],local_images=[],text_elements=[]))]
            build = self.root/identity
            (build/'sessions').mkdir(parents=True)
            out = build/'sessions'/f'rollout-2026-01-01T00-00-00-{identity}.jsonl'
            out.write_text(''.join(json.dumps(r)+'\n' for r in items))
            subprocess.run([codex,'migrate-rollouts','--apply','--json'],env=dict(os.environ,CODEX_HOME=str(build)),
                           capture_output=True,check=True,timeout=20)
            rows = list(map(json.loads,out.read_bytes().splitlines()))
            self.assertEqual(rows[0]['payload']['history_mode'],'paginated')
            if not child:
                later=[r for r in rows if r.get('timestamp','') >= '2026-01-01T00:02:00']
                self.assertTrue({'event_msg','response_item'} <= {r['type'] for r in later})
                rows=[r for r in rows if r not in later]
            if child:
                rows[0]['payload'].pop('subagent_history_start_ordinal',None)
            path.write_bytes(b''.join((json.dumps(r)+'\n').encode() for r in rows))
        proc = subprocess.Popen([codex,'app-server','--listen','stdio://'],env=dict(os.environ,CODEX_HOME=str(profile)),
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0)
        try:
            proc.stdin.write(b'{"id":1,"method":"initialize","params":{"clientInfo":{"name":"lab","version":"1"}}}\n')
            self.assertIn('result',read_rpc_response(proc,1))
            proc.stdin.write(b'{"method":"initialized","params":{}}\n{"id":2,"method":"thread/list","params":{"limit":1}}\n')
            self.assertIn('result',read_rpc_response(proc,2))
        finally:
            stop_server(proc)
        cfg = dict(self.cfg,transfer='both',profile=str(profile),exchange=str(receiver.parent),local_root=str(work),
                   remote_roots=['/remote',str(self.workspace)],url=f'http://127.0.0.1:{ports[2]}',
                   syncthing_config=str(self.root/'2'/'config.xml'))
        import cosync_workspace
        cosync_workspace.inspect(self.workspace,self.data)
        (self.workspace/'.stignore').write_bytes((self.data/'stignore.fragment').read_bytes())
        for name in ('.env','.env.local','file.key'):
            (self.workspace/name).write_text('synthetic private marker')
        (self.workspace/'.venv').mkdir()
        (self.workspace/'.venv'/'local-only.txt').write_text('must stay local')
        for i,path in enumerate((self.workspace,self.root/'encrypted-project',work)):
            path.mkdir(exist_ok=True)
            folder = clients[i]._get('config/folders/chat')
            folder.update(id='workspace',path=str(path),label='Workspace')
            if i==1:
                folder['path']=self.remote_root+'/project'
                last=clients[3]._get('system/status')['myID']
                folder['devices']=[d for d in folder['devices'] if d['deviceID']!=last]
            if i!=1:
                for device in folder['devices']:
                    if device['deviceID']==cfg['peer']:
                        device['encryptionPassword']=self.password
            clients[i]._post('config/folders',folder)
        (self.workspace/'requirements.txt').write_text('synthetic==1')
        clients[0]._post('db/scan?folder=workspace',{})
        # Adding a second share changes the negotiated indexes on the same connection.
        wait(lambda: hook._revision(clients[0],dict(self.cfg,folder='workspace'),self.workspace)
             and hook._revision(clients[0],self.cfg,self.dst.parent))
        (self.data/'config.json').write_text(json.dumps(self.cfg))
        (data/'config.json').write_text(json.dumps(cfg))
        manifest = json.loads((plugin/'hooks/hooks.json').read_text())['hooks']
        def invoke(local,event):
            handler = manifest[event][0]['hooks'][-1]
            cmd = handler['commandWindows' if os.name=='nt' else 'command']
            result = subprocess.run(cmd if os.name=='nt' else shlex.split(cmd),cwd=self.root,
                env=dict(os.environ,PLUGIN_ROOT=str(plugin),PLUGIN_DATA=str(local)),
                input=json.dumps(dict(hook_event_name=event,transcript_path=str(self.src))),
                text=True,capture_output=True,timeout=105 if self.single_hook else 45)
            self.assertEqual(result.returncode,0,result.stderr)
            return result.stdout
        def ready():
            names,edges,blocked=bridge.metadata(receiver)
            return not blocked and hand.ID in names and len(edges)==1 and (work/'requirements.txt').is_file()
        start=time.monotonic()
        # Start a parallel synthetic project update without waiting for it.
        (self.workspace/'load-test.bin').write_bytes(os.urandom(8*1024*1024))
        clients[0]._post('db/scan?folder=workspace',{})
        outcome=invoke(self.data,'Stop')
        try:
            wait(ready,95)
        except AssertionError:
            print('hook',outcome,'queued', [p.name for p in self.data.glob('*.pending')])
            print('received', list(p.name for p in receiver.rglob('*')),list(p.name for p in work.iterdir()))
            for i, client in enumerate(clients[:3]):
                for folder in ('chat','workspace'):
                    info = client._get('db/status?folder='+folder)
                    print(i,folder,{k:info.get(k) for k in ('state','error','globalFiles','localFiles','errors','needFiles','pullErrors')})
                if i==1: continue
                print([line for line in (self.root/f'engine-{i}.log').read_text(errors='replace').splitlines()
                       if 'WRN' in line or 'ERR' in line][-4:])
            raise
        delivered=time.monotonic()
        wait(lambda: hook._revision(clients[2],cfg,receiver)
             and hook._revision(clients[2],dict(cfg,folder='workspace'),work))
        result=invoke(data,'SessionStart')
        status=statuses.read_status(data/'restore-status.json',mock_only=False)
        self.assertEqual(status['state'],'COMPLETE',result)
        self.assertEqual(status['restore_event']['changed_chats'],2)
        self.assertTrue(status['restore_event']['indexed'])
        print('delivery_ms',round((delivered-start)*1000),'import_ms',round((time.monotonic()-delivered)*1000))
        with closing(sqlite3.connect(profile/'state_5.sqlite')) as db:
            row=db.execute('SELECT title, cwd, archived FROM threads WHERE id=?',(hand.ID,)).fetchone()
            self.assertTrue(Path(row[1]).samefile(work))
            self.assertEqual(row[2],0)
            self.assertEqual(db.execute('SELECT status FROM thread_spawn_edges WHERE child_thread_id=?',
                                        (hand.CHILD,)).fetchone(),('closed',))
        self.assertIn('Lab title',(profile/'session_index.jsonl').read_text())
        self.assertIn('requirements.txt',(data/'dependencies.json').read_text())
        wait(lambda: (work/'load-test.bin').is_file(),25)
        self.assertEqual((work/'load-test.bin').read_bytes(),(self.workspace/'load-test.bin').read_bytes())
        for name in ('.env','.env.local','file.key'):
            self.assertFalse((work/name).exists())
        self.assertFalse((work/'.venv').exists())
        self.assertTrue((self.workspace/'.venv'/'local-only.txt').is_file())
        for label in ('chat','workspace'):
            folder=clients[1]._get('config/folders/'+label)
            self.assertEqual(folder['type'],'receiveencrypted')
            self.assertFalse(any(d.get('encryptionPassword') for d in folder['devices']))
        print('8 MiB project byte comparison, exclusions, parent, child and title OK',flush=True)
        unchanged = {f:f.read_bytes() for f in receiver.rglob('*.jsonl')}
        idle = time.monotonic()
        invoke(data,'SessionStart')
        print('repeat_ms',round((time.monotonic()-idle)*1000))
        self.assertTrue(all(f.read_bytes()==raw for f,raw in unchanged.items()),'import echo')
        repeat=statuses.read_status(data/'restore-status.json',mock_only=False)
        self.assertEqual(repeat['restore_event'],status['restore_event'])
        self.assertEqual(repeat['state'],'COMPLETE')
        reply_path = profile/'sessions'/self.src.name
        ordinal = max(r.get('ordinal',0) for r in map(json.loads,reply_path.read_bytes().splitlines()))+1
        with reply_path.open('ab') as stream:
            for offset,record in enumerate(later):
                stream.write((json.dumps(dict(record,ordinal=ordinal+offset))+'\n').encode())
        if self.outage:
            self.disconnect()
            def online():
                connections=clients[2]._get('system/connections')['connections']
                return connections.get(cfg['peer'],{}).get('connected',False)
            wait(lambda: not online(),20)
            if self.single_hook:
                from concurrent.futures import ThreadPoolExecutor
                executor=ThreadPoolExecutor(max_workers=1)
                self.addCleanup(executor.shutdown)
                pending=executor.submit(invoke,data,'UserPromptSubmit')
                wait(lambda: (data/'reconnect.lock').exists() or pending.done(),20)
                self.assertFalse(pending.done())
            else:
                invoke(data,'UserPromptSubmit')
            offline=statuses.read_status(data/'restore-status.json',mock_only=False)
            self.assertEqual(offline['state'],'PENDING')
            self.assertEqual(offline['restore_event'],repeat['restore_event'])
            self.assertTrue((data/(hand.ID+'.pending')).is_file())
            self.assertNotIn(b'reply back',(self.dst.parent/self.src.name).read_bytes())
            print('Disconnected: queued, no new reload, original source intact',flush=True)
            rejoin=time.monotonic()
            self.reconnect()
            wait(lambda: clients[1].ping() and online() and hook._revision(clients[2],cfg,receiver)
                 and hook._revision(clients[0],self.cfg,self.dst.parent),70)
            print('reconnect_ms',round((time.monotonic()-rejoin)*1000),flush=True)
        backward=time.monotonic()
        if self.single_hook:
            result=pending.result(timeout=90)
            self.assertNotIn('unavailable',result)
            print('Single UserPromptSubmit finished, no SessionStart replay',flush=True)
        else:
            invoke(data,'SessionStart' if self.outage else 'UserPromptSubmit')
        self.assertFalse((data/(hand.ID+'.pending')).exists())
        back=self.dst.parent/self.src.name
        wait(lambda: b'reply back' in back.read_bytes() and not bridge.metadata(back.parent)[2],75)
        print('return_ms',round((time.monotonic()-backward)*1000),flush=True)
        self.assertTrue((data/hand.ID/'latest.jsonl').is_file())

        # The third client has to pull from the hub while both writers are disconnected.
        third=self.root/'third'/'sessions'
        self.assertFalse((third/self.src.name).exists())
        paused_ids=[clients[n]._get('system/status')['myID'] for n in (0,2)]
        for endpoint in (0,2):
            clients[endpoint].set_folder_paused('chat', True)
            clients[endpoint]._patch('config/devices/'+cfg['peer'],{'paused':True})
        def both_disconnected():
            connections=clients[1]._get('system/connections')['connections']
            return not any(connections.get(identity,{}).get('connected') for identity in paused_ids)
        wait(both_disconnected,25)
        late=time.monotonic()
        clients[3].set_folder_paused('chat',False)
        third_home,third_work,third_data=(self.root/name for name in
                                         ('third-profile','third-work','third-data'))
        for directory in (third_home,third_work,third_data):
            directory.mkdir(mode=0o700)
        (third_home/'config.toml').write_text(profile_config)
        third_cfg=dict(cfg,transfer='receive',profile=str(third_home),exchange=str(third.parent),
                       local_root=str(third_work),remote_roots=['/remote',str(work),str(self.workspace)],
                       url=f'http://127.0.0.1:{ports[3]}',syncthing_config=str(self.root/'3'/'config.xml'))
        third_cfg.pop('workspace_folder')
        (third_data/'config.json').write_text(json.dumps(third_cfg))
        def ready_third():
            return (hook._revision(clients[3],third_cfg,third)
                    and (third/self.src.name).is_file()
                    and (third/self.src.name).read_bytes()==back.read_bytes()
                    and (third/self.child.name).is_file()
                    and not bridge.metadata(third)[2])
        wait(ready_third,90)
        print('third_ms',round((time.monotonic()-late)*1000),flush=True)
        for endpoint in (0,2):
            self.assertTrue(clients[endpoint]._get('config/folders/chat')['paused'])
        self.assertTrue(both_disconnected())
        stored=self.inspect()
        for folder,minimum in [('vault',4),('project',2)]:
            check=stored[folder]
            self.assertGreaterEqual(check['encrypted_names'],minimum)
            self.assertEqual(check['clear_markers'],0)
        self.assertGreater(stored['project']['size'],8*1024*1024)
        print('VPS encrypted storage',stored,flush=True)

        proc=subprocess.Popen([codex,'app-server','--listen','stdio://'],
            env=dict(os.environ,CODEX_HOME=str(third_home)),stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0)
        def request(number,method,params):
            proc.stdin.write((json.dumps(dict(id=number,method=method,params=params))+'\n').encode())
            reply=read_rpc_response(proc,number)
            self.assertIn('result',reply,reply.get('error'))
            return reply['result']
        try:
            request(1,'initialize',dict(clientInfo=dict(name='lab',version='1'),
                                        capabilities=dict(experimentalApi=True)))
            proc.stdin.write(b'{"method":"initialized","params":{}}\n')
            listing=dict(limit=100,useStateDbOnly=True)
            self.assertEqual(request(2,'thread/list',listing)['data'],[])
            outcome=invoke(third_data,'SessionStart')
            result=statuses.read_status(third_data/'restore-status.json',mock_only=False)
            self.assertEqual(result['state'],'COMPLETE',outcome)
            self.assertEqual(result['restore_event']['changed_chats'],2)
            self.assertTrue(result['restore_event']['indexed'])
            entries={row['id']:row for row in request(3,'thread/list',listing)['data']}
            self.assertIn(hand.ID,entries)
            self.assertEqual(entries[hand.ID].get('name'),'Lab title')
            self.assertTrue(Path(entries[hand.ID]['cwd']).samefile(third_work))
            items=request(4,'thread/items/list',dict(threadId=hand.ID,limit=100))
            self.assertIn('test prompt',json.dumps(items))
            self.assertIn('reply back',json.dumps(items))
            child_items=request(5,'thread/items/list',dict(threadId=hand.CHILD,limit=100))
            self.assertIn('child reply',json.dumps(child_items))
            with closing(sqlite3.connect(third_home/'state_5.sqlite')) as db:
                self.assertEqual(db.execute('select status from thread_spawn_edges where parent_thread_id=? and child_thread_id=?',
                                            (hand.ID,hand.CHILD)).fetchone(),('closed',))
            print('third_client_indexed',2,'title_and_messages_read',True)
        finally:
            stop_server(proc)

        if self.conflict:
            clients[3]._patch('config/devices/'+cfg['peer'],{'paused':True})
            for endpoint in (0,2):
                clients[endpoint].set_folder_paused('chat',False)
                clients[endpoint]._patch('config/devices/'+cfg['peer'],{'paused':False})
            wait(lambda: hook._revision(clients[0],self.cfg,self.dst.parent)
                 and hook._revision(clients[2],cfg,receiver),80)
            before=back.read_bytes()
            def append_turn(text):
                first=max(r.get('ordinal',0) for r in map(json.loads,self.src.read_bytes().splitlines()))+1
                with self.src.open('ab') as stream:
                    for offset,record in enumerate(later):
                        raw=json.dumps(dict(record,ordinal=first+offset)).replace('reply back',text)
                        stream.write((raw+'\n').encode())
            append_turn('other branch')
            local=self.src.read_bytes()
            invoke(self.data,'Stop')
            self.assertEqual(self.src.read_bytes(),local)
            self.assertEqual(back.read_bytes(),before)
            self.assertTrue((self.data/(hand.ID+'.pending')).is_file())
            self.assertTrue((self.data/(hand.ID+'.tie')).is_file())
            self.assertEqual(json.loads((self.data/'issues.json').read_bytes())[hand.ID],'DIVERGENT_TIE')
            print('Different equal-length histories kept and queued',flush=True)
            append_turn('additional turn')
            invoke(self.data,'Stop')
            self.assertFalse((self.data/(hand.ID+'.pending')).exists())
            self.assertFalse((self.data/(hand.ID+'.tie')).exists())
            updated=self.src.read_bytes()
            wait(lambda: (receiver/self.src.name).read_bytes()==updated and not bridge.metadata(receiver)[2],60)
            self.assertEqual((self.data/hand.ID/'latest.jsonl').read_bytes(),before)
            self.assertFalse(list(receiver.rglob('*.sync-conflict-*')))
            print('Longer branch delivered, displaced history backed up, queue clear',flush=True)

        # Deliberately omit the indexed counterpart of a new synthetic event.
        # Neither the original exchange nor the verified profile is changed.
        import test_codex_plugin as transport
        broken=self.root/'partial-profile'
        scratch=self.root/'partial-data'
        for directory in (broken,scratch):
            directory.mkdir(mode=0o700)
        (broken/'config.toml').write_text(profile_config)
        clone=self.root/'partial-exchange'
        shutil.copytree(third,clone/'sessions')
        history=clone/'sessions'/self.src.name
        ordinal=max(r.get('ordinal',0) for r in map(json.loads,history.read_bytes().splitlines()))+1
        with history.open('ab') as stream:
            stream.write((json.dumps(dict(timestamp='2026-01-01T00:03:00.001Z',ordinal=ordinal,
                type='event_msg',payload=dict(type='user_message',message='partial event'))) + '\n').encode())
        self.assertTrue(history.read_bytes().endswith(b'\n'))
        self.assertEqual(json.loads(history.read_bytes().splitlines()[-1])['payload']['message'],'partial event')
        side=bridge._side(history.parent,hand.ID)
        value=json.loads(side.read_bytes())
        value['digest']=bridge.ns._digest(history)
        side.write_text(json.dumps(value))
        private=dict(third_cfg,profile=str(broken),exchange=str(clone),peer='hub')
        proc=subprocess.Popen([codex,'app-server','--listen','stdio://'],
            env=dict(os.environ,CODEX_HOME=str(broken)),stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0)
        try:
            request(1,'initialize',dict(clientInfo=dict(name='lab',version='1')))
            proc.stdin.write(b'{"method":"initialized","params":{}}\n')
            request(2,'thread/list',dict(limit=1))
        finally:
            stop_server(proc)
        peer=transport.Engine(history.parent)
        def attempt():
            return hook.process(scratch,private,dict(hook_event_name='UserPromptSubmit'),peer)
        outcome=attempt()
        partial=statuses.read_status(scratch/'restore-status.json',mock_only=False)
        self.assertIsNone(partial['restore_event'])
        self.assertEqual(partial['state'],outcome)
        self.assertEqual(outcome,'PENDING')
        self.assertEqual(partial['issue_counts']['INCOMPLETE_MESSAGE'],1)
        self.assertFalse((scratch/'backups'/'direct-restore-pending.json').exists())
        self.assertFalse(list((broken/'sessions').rglob('*.jsonl')))
        print('partial_event_blocked',outcome)
        history.write_bytes((third/self.src.name).read_bytes())
        side.write_bytes(bridge._side(third,hand.ID).read_bytes())
        peer.sequence+=1
        self.assertEqual(attempt(),'COMPLETE')
        def event():
            return statuses.read_status(scratch/'restore-status.json',mock_only=False)['restore_event']
        restored=event()
        self.assertTrue(restored['indexed'])
        self.assertEqual(restored['changed_chats'],2)
        with closing(sqlite3.connect(broken/'state_5.sqlite')) as db:
            path=db.execute('select rollout_path from threads where id=?',(hand.ID,)).fetchone()[0]
            self.assertIn(b'reply back',Path(path).read_bytes())
            self.assertNotIn(b'partial event',Path(path).read_bytes())
        self.assertEqual(attempt(),'COMPLETE')
        self.assertEqual(event()['id'],restored['id'])
        print('partial_event_repaired',2,'single_event',True)
