"""Additional audit probes for 1.0.0-beta.4. Observations, not acceptance assertions.

Run with python -B tools/audit_scenarios.py. Uses synthetic data and fake
Syncthing responses by default. --hub uses three disposable loopback instances.
"""
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import time
from unittest.mock import patch
import uuid

ROOT = Path(__file__).resolve().parents[1]
PACK = ROOT/'dist/cosyncx-lab-1.0.0-beta.4/plugins/cosyncx'
sys.path[:0] = [str(PACK), str(ROOT/'tests'), str(ROOT/'tools')]
from build_codex_plugin import MODULES
from test_plugin_handoff import HandoffTests, ID, CHILD, line
import cosync_hook as hook
import cosync_handoff as hand
import cosync_hook_context as context
import cosync_workspace as workspace
import cosync_message_policy as policy
import cosync_restore_status as status
import cosync_restore_backup as backup
import nexus_sync as ns


def emit(case, **results):
    print(json.dumps(dict(case=case, **results), sort_keys=True), flush=True)


@contextmanager
def pair():
    t = HandoffTests()
    try:
        t.setUp()
        t.cfg.update(transfer='send')
        yield t
    finally:
        t.doCleanups()


def on_start(t):
    return hook.process(t.data, t.cfg, {'hook_event_name':'SessionStart'},t.engine)


def interrupted():
    for append in (False, True):
        with pair() as t:
            t.fire()
            initial = t.dst.read_bytes()
            t.src.write_bytes(initial+line('second'))
            with patch.object(t.engine,'_post',side_effect=OSError('synthetic scan outage')):
                failed = t.fire()
            assert (t.data/ID/'latest.jsonl').read_bytes() == initial
            assert ID not in hand.metadata(t.dst.parent)[2]
            assert (t.data/(ID+'.publish')).is_file()
            if append:
                t.src.write_bytes(t.src.read_bytes()+line('third'))
            retries = [on_start(t) for _ in range(3)]
            assert t.dst.read_bytes()==t.src.read_bytes()
            assert not list(t.data.glob('*.publish'))
            emit('interrupted', append=append, failed=failed, retries=retries,
                 local=policy.message_count(t.src), shared=policy.message_count(t.dst),
                 metadata_valid=ID not in hand.metadata(t.dst.parent)[2],
                 preserved_backup=(t.data/ID/'latest.jsonl').read_bytes()==(initial+line('second') if append else initial))


def concurrent_edits():
    with pair() as t:
        t.fire()
        original = t.src.read_bytes()
        t.src.write_bytes(original+line('local'))
        t.dst.write_bytes(original+line('remote'))
        side = hand._side(t.dst.parent,ID)
        side.write_text(json.dumps(dict(json.loads(side.read_bytes()),digest=ns._digest(t.dst))))
        held = t.fire()
        assert t.dst.read_bytes()==original+line('remote')
        assert t.src.read_bytes()==original+line('local')
        t.src.write_bytes(t.src.read_bytes()+line('local continuation'))
        resumed = on_start(t)
        emit('tie', held=held, resumed=resumed, longer_selected=t.src.read_bytes()==t.dst.read_bytes(),
             backed_up=(t.data/ID/'latest.jsonl').read_bytes()==original+line('remote'))
    with pair() as t:
        t.fire()
        t.src.write_bytes(t.src.read_bytes()+line('continuation'))
        t.dst.unlink()
        r = [on_start(t) for _ in range(2)]
        issues=json.loads((t.data/'issues.json').read_bytes())
        assert issues[ID]=='MISSING_HISTORY'
        emit('missing_rollout', retries=r, reason=issues[ID],restored=t.dst.exists(), original_exists=t.src.exists())
    with pair() as t:
        t.fire()
        t.src.write_bytes(t.src.read_bytes()+line('new'))
        (t.src.parent/'rollout-unrelated.jsonl').write_bytes(b'{')
        try:
            result = t.fire()
        except (ValueError,ns.SyncError,OSError) as exc:
            result = type(exc).__name__
        assert t.src.read_bytes()==t.dst.read_bytes()
        emit('bad_header', result=result, good_chat_published=t.src.read_bytes()==t.dst.read_bytes(),
             queued=(t.data/(ID+'.pending')).exists())
    with pair() as t:
        t.fire()
        t.src.write_bytes(t.src.read_bytes()+line('new'))
        (t.data/(ID+'.sent')).write_bytes(b'{')
        try:
            result = t.fire()
        except (ValueError,ns.SyncError,OSError) as exc:
            result = type(exc).__name__
        assert t.src.read_bytes()==t.dst.read_bytes()
        emit('bad_cache', result=result, good_chat_published=t.src.read_bytes()==t.dst.read_bytes())


def queue():
    for count in (2, 12, 36):
        with pair() as t:
            with closing(sqlite3.connect(t.db)) as db,db,t.title.open('a') as titles:
                for i in range(count-2):
                    key = str(uuid.UUID(int=uuid.UUID(ID).int+i+2))
                    path = t.src.with_name(t.name.replace(ID,key))
                    path.write_bytes(t.src.read_bytes().replace(ID.encode(),key.encode()))
                    titles.write(json.dumps(dict(id=key,thread_name='Test'))+'\n')
                    db.execute('insert into threads values (?,0,?)',(key,str(path)))
            t.engine.connected = False
            on_start(t)
            assert len(list(t.data.glob('*.pending')))==count
            t.engine.connected = True
            for batch in range(3):
                posts_before=len(t.engine.posts)
                with patch.object(t.engine,'_get',wraps=t.engine._get) as gets, \
                        patch.object(ns,'_chat_catalog',wraps=ns._chat_catalog) as catalogs:
                    start = time.perf_counter()
                    on_start(t)
                    emitted = len(list(t.dst.parent.glob('*.jsonl')))
                    scans=len(t.engine.posts)-posts_before
                    if batch==0:
                        assert emitted==count and catalogs.call_count<=2 and gets.call_count<=(count*11+10)
                        assert scans<=3
                    emit('queue', count=count, batch=batch+1, published=emitted, scans=scans,
                         pending=len(list(t.data.glob('*.pending'))), reads=gets.call_count,
                         catalogs=catalogs.call_count, elapsed_ms=round((time.perf_counter()-start)*1000))
            assert emitted==count


def boundaries():
    with pair() as t:
        t.engine.secret=''
        result=t.fire()
        assert not t.dst.exists()
        emit('no_password', result=result, writes=len(t.engine.posts))
    with pair() as t:
        cfgfile=t.workspace/'config.xml'
        cfgfile.write_text('<configuration><gui><apikey>FAKE</apikey></gui></configuration>')
        t.cfg['syncthing_config']=str(cfgfile)
        try:
            result=t.fire()
        except (ValueError,ns.SyncError) as exc:
            result=type(exc).__name__
        workspace.inspect(t.workspace,t.data)
        patterns=(t.data/'stignore.fragment').read_text()
        assert result=='ValueError' and not t.dst.exists()
        emit('config_in_project', result=result, config_xml_rule='config.xml' in patterns,
             env_rule='.env' in patterns, contains_virtualenv='.venv' in patterns,
             git_rule='(?i).git' in patterns, sdk_rule='(?i).flutter-sdk' in patterns)
    with pair() as t:
        t.cfg['workspace_folder']='workspace'
        reads=[]
        def unavailable(key):
            reads.append(key)
            value=lookup(key)
            if key=='config/folders/workspace':
                value.update(id='workspace',path=str(t.workspace))
            return value
        lookup=t.engine._get
        with patch.object(t.engine,'_get',side_effect=unavailable):
            send=on_start(t)
        emit('send_workspace',result=send,
             checked=any('workspace' in k for k in reads),report=(t.data/'dependencies.json').exists())
    with pair() as t:
        t.cfg.update(transfer='receive',workspace_folder='workspace')
        status.write_status(t.data/'restore-status.json','COMPLETE',mock_only=False)
        with patch.object(hand,'receive',return_value='COMPLETE'):
            result=on_start(t)
        output=context.context(t.data,t.cfg)
        emit('workspace_wait', result=result, chat_status=status.read_status(
             t.data/'restore-status.json',mock_only=False)['state'],
             warning=output.get('systemMessage'))
    with pair() as t:
        t.fire()
        t.cfg.update(transfer='receive')
        t.engine.connected=False
        hook.process(t.data,t.cfg,dict(hook_event_name='UserPromptSubmit'), t.engine)
        value=status.read_status(t.data/'restore-status.json',mock_only=False)
        assert not value.get('restore_event')
        emit('receive_offline',state=value['state'],reload=False)
    with pair() as t:
        before=t.src.read_bytes()
        folder=t.root/'snapshots'
        folder.mkdir(mode=0o700)
        selected=[t.src.relative_to(t.profile).as_posix(),'state_5.sqlite']
        latest=backup.replace_latest(t.profile,folder,selected)
        t.src.write_bytes(before+line('updated'))
        def stop(*args):
            raise backup.BackupError('abort before commit')
        try:
            backup.replace_latest(t.profile,folder,selected,pre_commit=stop)
        except backup.BackupError:
            pass
        with closing(sqlite3.connect(latest/'state_5.sqlite')) as db:
            emit('backup', old_bytes=(latest/selected[0]).read_bytes()==before,
                 sqlite_integrity=db.execute('pragma integrity_check').fetchone()[0],
                 generations=len(list(folder.iterdir())))


def paths():
    roots=['/home/demo/Project','/Users/demo/Project','D:/Project']
    mapped=0
    for a in roots:
        for b in roots:
            if a==b:
                continue
            assert ns.map_path(a,b,a+'/Demo App/x').replace('\\','/')==b+'/Demo App/x'
            mapped+=1
    rejected=0
    for suffix in ('../escape','AUX.txt','file:stream','trailing.','x?y'):
        try:
            ns.map_path(roots[0],roots[2],roots[0]+'/'+suffix)
        except ns.SyncError:
            rejected+=1
    emit('paths', directions=mapped, rejected=rejected)
    with pair() as t:
        for name in ('node_modules','.venv','.dart_tool','.flutter-sdk','.cargo'):
            path=t.workspace/name
            path.mkdir()
            (path/'package.json').write_text('{}')
        file=t.workspace/'requirements.txt'
        file.write_text('fake==1')
        first=workspace.inspect(t.workspace,t.data)
        file.write_text('fake==2')
        second=workspace.inspect(t.workspace,t.data)
        file.unlink()
        last=workspace.inspect(t.workspace,t.data)
        emit('manifests', added=first['added'], changed=second['changed'], removed=last['removed'],
             reported=first['local'])


def recovery_and_status():
    with pair() as t:
        t.fire()
        original=t.src.read_bytes()
        t.src.write_bytes(original+line('follow-up'))
        with hook.files._title_lock(t.data/'hook.lock'):
            try:
                result=t.fire()
            except (OSError,ns.SyncError) as exc:
                result=type(exc).__name__
        queued=(t.data/(ID+'.pending')).is_file()
        assert t.dst.read_bytes()==original
        emit('worker_busy', result=result, queued=queued, retry=on_start(t),
             caught_up=t.dst.read_bytes()==t.src.read_bytes())
    with pair() as t:
        t.cfg.update(transfer='receive')
        statefile=t.data/'restore-status.json'
        status.write_status(statefile,'COMPLETE',mock_only=False)
        (t.data/'verified.json').write_bytes(b'{')
        try:
            result=on_start(t)
        except (ValueError,ns.SyncError) as exc:
            result=type(exc).__name__
        emit('broken_receiver_cache', result=result,
             status=status.read_status(statefile,mock_only=False)['state'])
    with pair() as t:
        t.cfg.update(transfer='receive')
        statefile=t.data/'restore-status.json'
        status.write_status(statefile,'COMPLETE',mock_only=False)
        (t.dst.parent/'rollout-unrelated.jsonl').write_bytes(b'{')
        try:
            result=on_start(t)
        except (ValueError,ns.SyncError) as exc:
            result=type(exc).__name__
        assert status.read_status(statefile,mock_only=False)['state']!='COMPLETE'
        emit('broken_receiver_header', result=result,
             status=status.read_status(statefile,mock_only=False)['state'])
    with pair() as t:
        t.fire()
        content = json.loads(line('extra'))
        content['payload']['text_elements']=[{'byte_range':{'start':0,'end':2}}]
        t.src.write_bytes(t.src.read_bytes()+json.dumps(content).encode()+b'\n')
        result=t.fire()
        assert t.src.read_bytes()==t.dst.read_bytes()
        emit('text_elements', result=result, shared_updated=True)
    with pair() as t:
        t.fire()
        with closing(sqlite3.connect(t.db)) as db,db:
            db.execute('update threads set archived=1 where id=?',(ID,))
        t.src.write_bytes(t.src.read_bytes()+line('archived synthetic'))
        emit('archive_after_send', result=t.fire(), previously_shared=t.dst.exists(),
             sent_archived_bytes=b'archived synthetic' in t.dst.read_bytes())
    with pair() as t:
        t.fire()
        t.src.write_bytes(t.src.read_bytes()+line('new after reboot'))
        side=hand._side(t.dst.parent,ID)
        with patch.object(t.engine,'_post',side_effect=OSError('synthetic outage')):
            t.fire()
        with closing(sqlite3.connect(t.db)) as db,db:
            db.execute('update threads set archived=1 where id=?',(ID,))
        emit('archive_during_recovery', result=on_start(t), queued=(t.data/(ID+'.pending')).exists(),
             matching_digest=json.loads(side.read_bytes())['digest']==ns._digest(t.dst))
    with pair() as t:
        t.fire()
        t.src.write_bytes(t.src.read_bytes()+line('more'))
        t.engine.connected=False
        t.fire()
        t.engine.connected=True
        t.cfg['transfer']='receive'
        t.engine.connected=False
        result=on_start(t)
        emit('direction_switch', pending=(t.data/(ID+'.pending')).exists(), result=result)
    with pair() as t:
        snap=t.root/'snap'
        snap.mkdir(mode=0o700)
        selected=[t.src.relative_to(t.profile).as_posix(),'state_5.sqlite']
        latest=backup.replace_latest(t.profile,snap,selected)
        latest.rename(snap/'.previous')
        try:
            backup.replace_latest(t.profile,snap,selected)
            outcome='recovered'
        except backup.BackupError:
            outcome='manual'
        assert latest.is_dir() and outcome=='recovered'
        emit('interrupted_rotation',result=outcome,latest=latest.exists(),
             previous=(snap/'.previous'/selected[0]).exists())


def fs_checks():
    with pair() as t:
        t.fire()
        baseline=t.dst.read_bytes()
        t.src.write_bytes(baseline+line('new data'))
        t.engine.connected=False
        t.fire()
        t.engine.connected=True
        # The ID stays the same when a local import changes only the file layout.
        other=t.src.parent/'2026'/'01'/'01'/t.src.name
        other.parent.mkdir(parents=True)
        t.src.rename(other)
        with closing(sqlite3.connect(t.db)) as db,db:
            db.execute('update threads set rollout_path=? where id=?',(str(other),ID))
        emit('same_id_other_directory', retry=[on_start(t),on_start(t)],
             shared_updated=t.dst.read_bytes()==other.read_bytes(),original_intact=other.read_bytes()==baseline+line('new data'))
    with pair() as t:
        t.src.write_bytes(t.src.read_bytes()+line('synthetic-secret-marker'))
        t.fire()
        t.src.write_bytes(t.src.read_bytes()+line('longer'))
        t.fire()
        needle=b'synthetic-secret-marker'
        emit('message_content', endpoint=needle in t.dst.read_bytes(),
             backup=needle in (t.data/ID/'latest.jsonl').read_bytes(),
             metadata=needle in hand._side(t.dst.parent,ID).read_bytes())
    with pair() as t:
        t.cfg['transfer']='receive'
        t.engine.connected=False
        on_start(t)
        state=t.data/'restore-status.json'
        obj=json.loads(state.read_bytes())
        obj['updated_at_ms']-=91000
        state.write_text(json.dumps(obj))
        emit('stale_status', rejected=status.read_status(state,mock_only=False) is None)
    with pair() as t:
        t.fire()
        t.src.write_bytes(t.src.read_bytes()+line('new'))
        t.dst.write_bytes(t.dst.read_bytes()+line('other'))
        side=hand._side(t.dst.parent,ID)
        side.write_text(json.dumps(dict(json.loads(side.read_bytes()),digest=ns._digest(t.dst))))
        t.fire()
        t.cfg['transfer']='receive'
        t.dst.write_bytes(t.dst.read_bytes()+line('remote longer'))
        side.write_text(json.dumps(dict(json.loads(side.read_bytes()),digest=ns._digest(t.dst))))
        # Observe the actual exclusions passed by receive() before any indexing.
        with patch.object(hand.direct,'DirectReceiver',side_effect=RuntimeError('stop at planning')) as constructor:
            try:
                on_start(t)
            except RuntimeError as exc:
                assert str(exc)=='stop at planning'
        assert ID not in constructor.call_args.kwargs['excluded_thread_ids']
        emit('tie_then_receive_only', longer_remote=policy.message_count(t.dst)>policy.message_count(t.src),
             excluded=ID in constructor.call_args.kwargs['excluded_thread_ids'])


def offline_hub():
    """Only folders created by the disposable loopback fixture are changed."""
    import test_codex_plugin_hub as hub
    t=hub.HookHubTests()
    try:
        HandoffTests.setUp(t)
        t.cfg.update(transfer='send')
        receiver, clients, _, _ = t.setup_hub(extra_receiver=True)
        third=t.root/'third'/'sessions'
        for i, client in enumerate(clients):
            assert client._key_file == t.root / str(i) / 'config.xml'
            assert t.root.is_relative_to(Path(tempfile.tempdir))
        assert clients[1]._get('config/folders/chat')['type']=='receiveencrypted'
        clients[3].set_folder_paused('chat', True)
        clients[3]._patch('config/folders/chat',{'type':'receiveonly'})
        clients[2].set_folder_paused('chat', True)
        clients[2]._patch('config/folders/chat',{'type':'receiveonly'})
        assert clients[2]._get('config/folders/chat')['type']=='receiveonly'
        hub.wait(lambda: hook._revision(clients[0],t.cfg,t.dst.parent))
        start=time.monotonic()
        def send():
            return hook.process(t.data,t.cfg,dict(hook_event_name='Stop',transcript_path=str(t.src)),clients[0])
        outcome=send()
        if list(t.data.glob('*.pending')):
            hub.wait(lambda: hook._revision(clients[0],t.cfg,t.dst.parent))
            outcome=send()
        assert not list(t.data.glob('*.pending')),outcome
        def persisted():
            info=clients[1]._get('db/status?folder=chat')
            return info['state']=='idle' and info['localFiles']>=4 and not info['needFiles']
        hub.wait(persisted,40)
        first=time.monotonic()
        assert not (receiver/t.name).exists()
        assert not any(b'Lab title' in p.read_bytes() or b'user_message' in p.read_bytes()
                       for p in (t.root/'vault').rglob('*') if p.is_file())
        clients[0].set_folder_paused('chat', True)
        clients[2].set_folder_paused('chat', False)
        cfg=dict(t.cfg,transfer='receive')
        def received():
            ready=hook._revision(clients[2],cfg,receiver)
            names,edges,blocked=hand.metadata(receiver)
            return ready and names.get(ID)=='Lab title' and len(edges)==1 and not blocked
        hub.wait(received,45)
        assert clients[0]._get('config/folders/chat')['paused']
        assert t.src.read_bytes()==(receiver/t.name).read_bytes()
        assert t.child.read_bytes()==(receiver/t.child.name).read_bytes()
        second=time.monotonic()
        assert not (third/t.name).exists()
        clients[2].set_folder_paused('chat',True)
        clients[3].set_folder_paused('chat',False)
        def last_received():
            names,edges,blocked=hand.metadata(third)
            return (hook._revision(clients[3],cfg,third) and names.get(ID)=='Lab title'
                    and len(edges)==1 and not blocked)
        hub.wait(last_received,45)
        for i in (0,2):
            assert clients[i]._get('config/folders/chat')['paused']
        for original in (t.src,t.child):
            assert (third/original.name).read_bytes()==original.read_bytes()
        emit('offline_hub',sender_paused=True,receiver_mode='receiveonly',clients=3,
             third_ms=round((time.monotonic()-second)*1000),
             delivery_to_hub_ms=round((first-start)*1000),catch_up_ms=round((second-first)*1000),
             parent_child_and_title=True)
    finally:
        t.doCleanups()


if __name__ == '__main__':
    assert PACK.is_dir() and Path(hook.__file__).parent==PACK
    assert all((PACK/(m+'.py')).read_bytes()==(ROOT/'src'/(m+'.py')).read_bytes() for m in MODULES)
    emit('build', modules=len(MODULES))
    with tempfile.TemporaryDirectory(dir=ROOT/'dist',prefix='review-') as tmp:
        tempfile.tempdir=tmp
        for key in ('HOME','USERPROFILE','CODEX_HOME','TEMP','TMP','TMPDIR','APPDATA','LOCALAPPDATA'):
            os.environ[key]=tmp
        if sys.argv[1:]==['--hub']:
            offline_hub()
            sys.exit(0)
        fs_checks()
        recovery_and_status()
        interrupted()
        concurrent_edits()
        queue()
        boundaries()
        paths()
