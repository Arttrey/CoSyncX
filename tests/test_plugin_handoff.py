from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys
import unittest
from unittest.mock import patch

import cosync_hook as hook
import cosync_handoff as handoff
import cosync_restore_status as status
import test_codex_plugin as fixtures
from test_plugin_fast_path import line

ID = fixtures.ID
CHILD = ID[:-1] + '2'


class HandoffTests(unittest.TestCase):
    def setUp(self):
        fixtures.HookTests.setUp(self)
        self.dst.unlink()
        self.workspace = self.root / 'work'
        self.workspace.mkdir()
        self.cfg.update(mode='handoff', codex=sys.executable, local_root=str(self.workspace),
                        remote_roots=['/remote','/Users/demo/Work'])
        self.profile = self.src.parent.parent
        self.title = self.profile/'session_index.jsonl'
        self.title.write_text(json.dumps(dict(id=ID,thread_name='Lab title'))+'\n')
        self.child = self.src.with_name(self.name.replace(ID,CHILD))
        for path, key in [(self.src,ID),(self.child,CHILD)]:
            payload = dict(id=key, source='vscode', cwd='/remote', history_mode='paginated')
            if key == CHILD:
                payload.update(parent_thread_id=ID,source={'subagent':{'other':'guardian'}})
            path.write_bytes(json.dumps(dict(type='session_meta',payload=payload)).encode()+b'\n'+line('text'))
        with closing(sqlite3.connect(self.db)) as db,db:
            db.execute('insert into threads values (?,0,?)',(CHILD,str(self.child)))
            db.execute('create table thread_spawn_edges(parent_thread_id,child_thread_id,status)')
            db.execute('insert into thread_spawn_edges values (?,?,?)',(ID,CHILD,'closed'))

    def fire(self):
        return hook.process(self.data,self.cfg,dict(hook_event_name='Stop',transcript_path=str(self.src)),self.engine)

    def test_partial_parent_waits_without_blocking_an_independent_chat(self):
        self.fire()
        independent=ID[:-1]+'3'
        other=self.dst.with_name(self.dst.name.replace(ID,independent))
        other.write_bytes(self.dst.read_bytes().replace(ID.encode(),independent.encode()))
        def bind(identity,path):
            handoff._side(path.parent,identity).write_text(json.dumps(
                dict(v=1,digest=handoff.ns._digest(path),title='Example')))
        bind(independent,other)
        complete=json.dumps(dict(type='event_msg',payload=dict(type='item_completed',
            item=dict(type='UserMessage',content=[dict(type='text',text='text')])))).encode()+b'\n'
        good=self.dst.read_bytes()+complete
        for tail,expected in [(b'',set()),(line('text'),{ID,CHILD}),
                              (line('text')+complete,set()),(line('new'),{ID,CHILD})]:
            with self.subTest(tail=tail):
                self.dst.write_bytes(good+tail)
                bind(ID,self.dst)
                names,edges,blocked=handoff.metadata(self.dst.parent,bindings={})
                self.assertIn(independent,names)
                self.assertEqual(blocked,expected)
                self.assertEqual(bool(edges),not expected)

    def test_child_and_title_are_bound_to_history(self):
        self.fire()
        self.assertTrue(self.dst.exists())
        self.assertTrue((self.dst.parent/self.child.name).exists())
        names,edges,blocked = handoff.metadata(self.dst.parent)
        self.assertEqual(names,{ID:'Lab title'})
        self.assertEqual(edges,[dict(parent=ID,child=CHILD,status='closed')])
        self.assertFalse(blocked)
        self.dst.write_bytes(self.dst.read_bytes()+line('later'))
        self.assertIn(ID,handoff.metadata(self.dst.parent)[2])

    def test_unscanned_edits_invalidate_binding_before_commit(self):
        self.fire()
        bindings = {}
        handoff.metadata(self.dst.parent, bindings=bindings)
        current = {ID: handoff.ns._digest(self.dst)}
        self.assertTrue(handoff._matches_bindings(bindings, current))
        self.assertFalse(handoff._matches_bindings(bindings, {ID:'stale'}))
        side = handoff._side(self.dst.parent, ID)
        raw = side.read_bytes()
        side.write_text(json.dumps(dict(json.loads(raw), title='Racing edit')))
        self.assertFalse(handoff._matches_bindings(bindings, current))
        side.write_bytes(raw)
        self.dst.write_bytes(self.dst.read_bytes()+line('waiting for scan'))
        self.assertFalse(handoff._matches_bindings(bindings, current))

    def test_disconnect_resume_and_rename(self):
        self.engine.connected=False
        self.fire()
        self.assertFalse(self.dst.exists())
        self.engine.connected=True
        hook.process(self.data,self.cfg,dict(hook_event_name='SessionStart'),self.engine)
        self.assertTrue(self.dst.exists())
        self.title.write_text(json.dumps(dict(id=ID,thread_name='Renamed'))+'\n')
        self.fire()
        self.assertEqual(handoff.metadata(self.dst.parent)[0][ID],'Renamed')

    def test_offline_never_signals_reload(self):
        self.engine.connected=False
        self.fire()
        value=status.read_status(self.data/'restore-status.json',mock_only=False)
        self.assertEqual(value['state'],'PENDING')
        self.assertIsNone(value['restore_event'])

    def test_local_api_offline_keeps_queue_and_status(self):
        with patch.object(self.engine,'_get',side_effect=hook.cosync_engine.EngineError('offline')):
            self.assertEqual(self.fire(),'PENDING')
        self.assertTrue((self.data/(ID+'.pending')).is_file())
        value=status.read_status(self.data/'restore-status.json',mock_only=False)
        self.assertEqual(value['state'],'PENDING')
        self.assertIsNone(value['restore_event'])
        self.fire()
        self.assertTrue(self.dst.exists())

    def test_windows_path_and_workspace(self):
        import nexus_sync as ns
        self.assertEqual(ns.map_path('D:/Work','/home/demo',r'\\?\D:\Work\App'),'/home/demo/App')
        (self.workspace/'.venv').mkdir()
        (self.workspace/'.venv'/'package.json').write_text('{}')
        (self.workspace/'requirements.txt').write_text('example')
        import cosync_workspace as workspace
        report=workspace.inspect(self.workspace,self.data)
        self.assertEqual(report['added'],['requirements.txt'])
        self.assertEqual(workspace.inspect(self.workspace,self.data)['added'],[])
        (self.workspace/'requirements.txt').write_text('next')
        self.assertEqual(workspace.inspect(self.workspace,self.data)['changed'],['requirements.txt'])

    def test_incompatible_projection_rejected(self):
        import mock_paginated_import as index
        import nexus_sync as ns
        with closing(sqlite3.connect(':memory:')) as db:
            db.execute("create table future(id text)")
            with self.assertRaises(ns.SyncError):
                index._validate_projection_schema(db)

    def test_archive_not_published(self):
        with closing(sqlite3.connect(self.db)) as db,db:
            db.execute("update threads set archived=1 where id=?",(ID,))
        self.fire()
        self.assertFalse(self.dst.exists())
        self.assertFalse((self.dst.parent/self.child.name).exists())

    def test_idle_stamp_detects_write_and_index_change(self):
        stamp = handoff.checkpoint(self.cfg,(2,1))
        self.assertEqual(stamp,handoff.checkpoint(self.cfg,(2,1)))
        self.assertNotEqual(stamp,handoff.checkpoint(self.cfg,(3,1)))
        self.src.write_bytes(self.src.read_bytes()+line('more'))
        self.assertNotEqual(stamp,handoff.checkpoint(self.cfg,(2,1)))
        stamp = handoff.checkpoint(self.cfg,(2,1))
        self.title.write_text('other title')
        self.assertNotEqual(stamp,handoff.checkpoint(self.cfg,(2,1)))

    def test_missing_metadata_history_waits(self):
        self.fire()
        self.dst.unlink()
        self.assertIn(ID,handoff.metadata(self.dst.parent)[2])

    def test_archive_has_no_parent_link(self):
        with closing(sqlite3.connect(self.db)) as db,db:
            db.execute("update threads set archived=1 where id=?",(CHILD,))
        self.fire()
        self.assertTrue(self.dst.exists())
        self.assertFalse((self.dst.parent/self.child.name).exists())

    def test_multi_os_history_keeps_text(self):
        import cosync_lineage as lineage
        (self.workspace/'App').mkdir()
        rows = [dict(type='session_meta',ordinal=0,payload=dict(id=ID,history_mode='paginated',
                cwd='D:/Work/App',runtime_workspace_roots=['/Users/demo/Work/App','/missing/sdk'])),
                dict(type='turn_context',ordinal=1,payload=dict(cwd='/remote/App'))]
        self.src.write_bytes(b''.join((json.dumps(x)+chr(10)).encode() for x in rows)+line('/remote/App'))
        stage = self.root/'rewritten'
        lineage.prepare_lineage(self.profile,stage,ID,[(p,str(self.workspace)) for p in
            ('D:/Work','/Users/demo/Work','/remote')],preserve_unmapped_history=True)
        a,b,c = map(json.loads,(stage/'sessions'/self.name).read_bytes().splitlines())
        self.assertEqual(a['payload']['runtime_workspace_roots'],[str(self.workspace/'App')])
        self.assertEqual(a['payload']['cwd'],str(self.workspace/'App'))
        self.assertEqual(b['payload']['cwd'],str(self.workspace/'App'))
        self.assertEqual(c['payload']['message'],'/remote/App')

    def test_divergent_title_remains_deferred(self):
        self.cfg['transfer']='send'
        self.fire()
        path=handoff._side(self.dst.parent,ID)
        remote=json.loads(path.read_bytes())
        remote['title']='Other device'
        path.write_text(json.dumps(remote))
        self.title.write_text(json.dumps(dict(id=ID,thread_name='Local name'))+'\n')
        self.assertEqual(self.fire(),'PENDING')
        self.assertEqual(handoff.metadata(self.dst.parent)[0][ID],'Other device')
        self.assertTrue((self.data/(ID+'.pending')).exists())
        self.assertTrue((self.data/(ID+'.tie')).exists())

    def test_broken_metadata_keeps_other_threads_available(self):
        self.cfg['transfer']='send'
        self.fire()
        path=handoff._side(self.dst.parent,CHILD)
        path.write_bytes(b'bad')
        names,edges,blocked=handoff.metadata(self.dst.parent)
        self.assertEqual(names[ID],'Lab title')
        self.assertEqual(edges,[])
        self.assertEqual(blocked,{CHILD})

    def test_receive_only_never_queues_local_writes(self):
        self.cfg['transfer']='receive'
        self.fire()
        self.assertFalse(self.engine.posts)
        self.assertFalse(list(self.data.glob('*.pending')))

    def test_unexpected_peer_prevents_write(self):
        previous=self.engine._get
        def get(key):
            value=previous(key)
            if 'devices' in value:
                value['devices'].append({'deviceID':'second'})
            return value
        self.engine._get=get
        self.fire()
        self.assertFalse(self.engine.posts)
        self.assertFalse(self.dst.exists())

    def test_receive_waits_in_background_for_running_transfer(self):
        self.cfg['transfer']='receive'
        with patch.object(handoff,'receive',side_effect=['TRANSFERRING','COMPLETE']) as receive, \
             patch('time.sleep') as sleep:
            result=hook.process(self.data,self.cfg,dict(hook_event_name='SessionStart'),self.engine)
        self.assertEqual(result,'COMPLETE')
        self.assertEqual(receive.call_count,2)
        sleep.assert_called_once()

    def test_busy_lock_is_detected(self):
        import mock_chat_sync as lock
        with lock._mock_thread_lock(self.profile,ID):
            with self.assertRaises(lock.MockChatBusy):
                with lock._mock_thread_lock(self.profile,ID):
                    pass

    def test_linear_pages_sent_as_one_without_mutating_sources(self):
        self.cfg['transfer']='send'
        meta=json.loads(self.src.read_bytes().splitlines()[0])
        meta['ordinal']=0
        def encode(*rows):
            return b''.join((json.dumps(row)+chr(10)).encode() for row in rows)
        first=encode(meta,dict(json.loads(line('one')),ordinal=1))
        self.src.write_bytes(first)
        base=dict(thread_id=ID,end_byte_offset=len(first),end_ordinal_exclusive=2)
        second=self.src.with_name(self.src.stem+'_'+ID[:-1]+'3.jsonl')
        second.write_bytes(encode(dict(meta,ordinal=2,payload=dict(meta['payload'],history_base=base)),
                                 dict(json.loads(line('two')),ordinal=3)))
        with closing(sqlite3.connect(self.db)) as db,db:
            db.execute("update threads set rollout_path=? where id=?",(str(second),ID))
        self.fire()
        self.assertIn(b'one',self.dst.read_bytes())
        self.assertIn(b'two',self.dst.read_bytes())
        self.assertNotIn(b'history_base',self.dst.read_bytes())
        self.assertEqual(self.src.read_bytes(),first)
        self.assertTrue(second.is_file())
