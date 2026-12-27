"""Standalone endpoint. Receives history only from the encrypted hub."""
import base64
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import queue
import re
import secrets
import shlex
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import zipfile

PIN='d133a61401cf1c9a05067727d28172095c965afa568106fc6b5b9d5edf17d476'


def validate_platform(python_os, system, kernel, rehearsal):
    observed=(python_os,system,kernel)
    if rehearsal and observed==('win32','Windows','Windows'):
        return 'Windows rehearsal'
    if not rehearsal and observed==('darwin','Darwin','Darwin'):
        return 'macOS'
    raise ValueError('Operating system does not match the requested mode')


def validate_host(target):
    if (not re.fullmatch(r'[A-Za-z_][A-Za-z0-9._-]*@[A-Za-z0-9][A-Za-z0-9.-]*',target)
            or target.lower().startswith('root@')):
        raise ValueError('Expected an unprivileged user@host')
    return target


def validate_receipt(value,previous):
    if (not isinstance(value,dict) or value.get('indexed')!=2
            or not all(value.get(k) is True for k in ('repeated','edge','only_hub','workdir'))
            or not re.fullmatch('third-[0-9a-f]{24}',str(value.get('marker')))
            or not re.fullmatch('[0-9a-f]{64}',str(value.get('digest')))
            or value['digest']==previous):
        raise ValueError('Incomplete endpoint evidence')


def verified_rollout(profile,parent,recorded):
    if not re.fullmatch('[a-f0-9-]{36}',parent):
        raise ValueError('Invalid test thread id')
    expected=profile/'sessions'/f'rollout-2026-01-01T00-00-00-{parent}.jsonl'
    if (expected.is_symlink() or expected.resolve(strict=True)!=expected
            or expected.stat().st_nlink!=1 or not Path(recorded).samefile(expected)):
        raise ValueError('Unexpected rollout for the temporary profile')
    return expected


def emit(**obj):
    print(json.dumps(obj),flush=True)


def wait(check,timeout=65):
    from cosync_engine import EngineError
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        try:
            if check():
                return
        except EngineError:
            pass
        time.sleep(0.2)
    raise TimeoutError('Third client did not settle')


def verify_and_append(root,codex,project,profile,data,plugin,config,meta):
    import cosync_restore_status as statuses
    env=dict(os.environ,CODEX_HOME=str(profile),PLUGIN_ROOT=str(plugin),PLUGIN_DATA=str(data))
    manifest=json.loads((plugin/'hooks/hooks.json').read_bytes())['hooks']
    def invoke(event,index=-1):
        handler=manifest[event][0]['hooks'][index]
        cmd=handler['commandWindows'] if os.name=='nt' else shlex.split(handler['command'])
        result=subprocess.run(cmd,cwd=project,env=env,input=json.dumps(dict(hook_event_name=event)),
                              capture_output=True,text=True,timeout=95,check=True)
        if index==0:
            return json.loads(result.stdout)['hookSpecificOutput']['additionalContext']
        status=statuses.read_status(data/'restore-status.json',mock_only=False)
        if not status or status['state']!='COMPLETE':
            raise RuntimeError('Third endpoint did not finish the hook')
        return status['restore_event']
    assert 'Running on '+sys.platform in invoke('SessionStart',0)
    server=subprocess.Popen([codex,'app-server','--listen','stdio://'],cwd=project,env=env,
        stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0)
    replies=queue.Queue()
    def read():
        try:
            for line in server.stdout:
                replies.put(json.loads(line))
        finally:
            replies.put(None)
    threading.Thread(target=read,daemon=True).start()
    def request(num,method,params):
        server.stdin.write((json.dumps(dict(id=num,method=method,params=params))+'\n').encode())
        while True:
            msg=replies.get(timeout=20)
            if msg is None:
                raise RuntimeError('App-server closed')
            if msg.get('id')==num:
                return msg['result']
    parent,child=meta['parent'],meta['child']
    try:
        request(1,'initialize',dict(clientInfo=dict(name='lab',version='1'),
                                    capabilities=dict(experimentalApi=True)))
        server.stdin.write(b'{"method":"initialized","params":{}}\n')
        listing=dict(limit=100,useStateDbOnly=True)
        assert not request(2,'thread/list',listing)['data']
        event=invoke('SessionStart')
        assert event['indexed'] is True and event['changed_chats']==2
        entries={row['id']:row for row in request(3,'thread/list',listing)['data']}
        assert entries[parent]['name']==meta['title']
        assert Path(entries[parent]['cwd']).samefile(project)
        messages=json.dumps(request(4,'thread/items/list',dict(threadId=parent,limit=100)))
        assert 'test prompt' in messages and 'reply back' in messages
        assert 'child reply' in json.dumps(request(5,'thread/items/list',dict(threadId=child,limit=100)))
        with contextlib.closing(sqlite3.connect(profile/'state_5.sqlite')) as db:
            assert db.execute('select status from thread_spawn_edges where parent_thread_id=? and child_thread_id=?',
                              (parent,child)).fetchone()==('closed',)
            recorded=db.execute('select rollout_path from threads where id=?',(parent,)).fetchone()[0]
            path=verified_rollout(profile,parent,recorded)
        assert invoke('SessionStart')==event
    finally:
        server.stdin.close()
        try:
            server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()
    # Generate a new synthetic turn locally on this endpoint only.
    marker='third-'+secrets.token_hex(12)
    rows=list(map(json.loads,path.read_bytes().splitlines()))
    last=max(row['ordinal'] for row in rows)
    stamp='2026-01-01T00:04:00.000Z'
    turn='turn-'+marker
    records=[('response_item',dict(type='message',role='user',content=[dict(type='input_text',text=marker)])),
             ('event_msg',dict(type='task_started',turn_id=turn,started_at=1767225840,
                               model_context_window=None,collaboration_mode_kind='default')),
             ('event_msg',dict(type='item_completed',thread_id=parent,turn_id=turn,completed_at_ms=1767225840000,
                      item=dict(type='UserMessage',id='item-'+marker,
                                content=[dict(type='text',text=marker,text_elements=[])]))),
             ('event_msg',dict(type='task_complete',turn_id=turn,last_agent_message=None,completed_at=1767225840))]
    with path.open('ab') as stream:
        for i,(kind,payload) in enumerate(records,1):
            stream.write((json.dumps(dict(ordinal=last+i,type=kind,timestamp=stamp,payload=payload))+'\n').encode())
    invoke('UserPromptSubmit')
    outbound=Path(config['exchange'])/'sessions'/path.name
    assert marker.encode() in outbound.read_bytes()
    assert Path(json.loads(outbound.read_bytes().splitlines()[0])['payload']['cwd']).samefile(project)
    assert not list(data.glob('*.pending'))
    return dict(marker=marker,digest=hashlib.sha256(outbound.read_bytes()).hexdigest(),
                indexed=2,repeated=True,workdir=True,edge=True)


def run(root,mode,codex,syncthing):
    root=root.resolve(strict=True)
    os.chdir(root)
    scratch=root/'scratch'
    scratch.mkdir(mode=0o700)
    tempfile.tempdir=str(scratch)
    for k in list(os.environ):
        if k.startswith(('CODEX','OPENAI','CHATGPT','PLUGIN_','COSYNC','STGUI','STHOME','XDG_')):
            os.environ.pop(k,None)
    for k in ('HOME','USERPROFILE','LOCALAPPDATA','APPDATA','CODEX_HOME'):
        os.environ[k]=str(root)
    os.environ.update(TEMP=str(scratch),TMP=str(scratch),TMPDIR=str(scratch),PYTHONDONTWRITEBYTECODE='1')
    payload=json.loads(sys.stdin.readline())
    raw=base64.b64decode(payload['zip'],validate=True)
    assert hashlib.sha256(raw).hexdigest()==PIN
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        z.extractall(root/'market')
    plugin=root/'market/plugins/cosyncx'
    sys.path.insert(0,str(plugin))
    import cosync_engine as engine
    import cosync_handoff as hand
    import cosync_hook as hook
    assert Path(hook.__file__).parent==plugin
    work,profile,data,exchange,home=[root/k for k in ('Third Project','profile','data','exchange','sync')]
    for directory in (work,profile,data,exchange/'sessions'):
        directory.mkdir(mode=0o700,parents=True)
    (profile/'config.toml').write_text('[features]\nplugins=false\nremote_plugin=false\n')
    version=subprocess.check_output([codex,'--version'],cwd=work,text=True,timeout=10).strip()
    with socket.socket() as a,socket.socket() as b:
        a.bind(('127.0.0.1',0))
        b.bind(('127.0.0.1',0))
        api,link=a.getsockname()[1],b.getsockname()[1]
    engine.prepare_managed(syncthing,home,gui_port=api,listen_address=f'tcp://127.0.0.1:{link}')
    url=f'http://127.0.0.1:{api}'
    client=engine.ExistingEngine(url,home/'config.xml',config_xml=True)
    syn=subprocess.Popen([str(syncthing),'serve','--home',str(home),'--no-browser','--no-upgrade',
                         '--no-restart','--log-file=-'],env=engine.clean_environment(),stdin=subprocess.DEVNULL,
                         stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    try:
        wait(client.ping,15)
        own=client._get('system/status')['myID']
        emit(mode=mode,device=own,work=str(work),codex=version,engine=client._get('system/version')['version'])
        meta=json.loads(sys.stdin.readline())
        peer=meta['peer']
        assert not list((exchange/'sessions').iterdir())
        client.add_peer(peer,'tcp://127.0.0.1:'+str(meta['link']))
        folder=client._get('config/defaults/folder')
        folder.update(id='chat',path=str(exchange/'sessions'),type='sendreceive',fsWatcherEnabled=False,
                      rescanIntervalS=3600,pullerPauseS=1,devices=[dict(deviceID=own),
                              dict(deviceID=peer,encryptionPassword=meta['password'])])
        client._post('config/folders',folder)
        config=dict(mode='handoff',transfer='both',peer=peer,folder='chat',url=url,
                    syncthing_config=str(home/'config.xml'),profile=str(profile),exchange=str(exchange),
                    local_root=str(work),remote_roots=meta['roots'],codex=str(codex))
        (data/'config.json').write_text(json.dumps(config))
        def ready():
            paths=list((exchange/'sessions').glob('*-'+meta['parent']+'.jsonl'))
            if len(paths)!=1 or hashlib.sha256(paths[0].read_bytes()).hexdigest()!=meta['digest']:
                return False
            names,edges,blocked=hand.metadata(exchange/'sessions')
            return not blocked and len(edges)==1 and names.get(meta['parent'])==meta['title'] and hook._revision(
                client,config,exchange/'sessions')
        wait(ready)
        receipt=verify_and_append(root,codex,work,profile,data,plugin,config,meta)
        receipt['only_hub']={d['deviceID'] for d in client._get('config/devices')}=={peer,own}
        validate_receipt(receipt,meta['digest'])
        emit(**receipt)
        assert sys.stdin.readline().strip()=='finish'
    finally:
        try:
            client._post('system/shutdown',{})
        except engine.EngineError:
            pass
        try:
            syn.wait(timeout=12)
        except subprocess.TimeoutExpired:
            syn.kill()
            syn.wait()


def main(rehearsal,base=None):
    if not __debug__:
        raise RuntimeError('Assertions required')
    kernel='Windows' if os.name=='nt' else os.uname().sysname
    mode=validate_platform(sys.platform,platform.system(),kernel,rehearsal)
    if not rehearsal:
        if os.getuid()==0 or not platform.mac_ver()[0]:
            raise RuntimeError('A regular macOS account is required')
        os.environ['PATH']='/opt/homebrew/bin:/usr/local/bin:'+os.environ['PATH']
        base=Path.home().resolve(strict=True)/'CoSyncX-Lab'
        if base.is_symlink() or base.resolve()!=base:
            raise RuntimeError('Unexpected lab path')
        base.mkdir(mode=0o700,exist_ok=True)
        if base.stat().st_uid!=os.getuid():
            raise RuntimeError('Lab directory ownership mismatch')
    codex=shutil.which('codex')
    syncthing=shutil.which('syncthing')
    if not codex or not syncthing or sys.version_info<(3,11):
        raise RuntimeError('Python 3.11+, Syncthing and Codex CLI required')
    with tempfile.TemporaryDirectory(dir=base,prefix='third-') as name:
        try:
            run(Path(name),mode,str(Path(codex).resolve(strict=True)),Path(syncthing).resolve(strict=True))
        finally:
            os.chdir(base)
    assert not Path(name).exists()
    emit(cleaned=True)


if __name__=='__main__':
    main(True,Path(__file__).resolve().parent)
