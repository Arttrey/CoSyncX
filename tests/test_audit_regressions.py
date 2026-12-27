"""Regression checks for the handoff audit. Only use disposable fixtures."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import unittest
from unittest.mock import patch

import cosync_handoff as hand
import cosync_hook as hook
import cosync_restore_backup as backup
import cosync_restore_status as status
import cosync_workspace as workspace
import test_plugin_handoff as fixtures
from test_plugin_handoff import ID, CHILD, line


class AuditTests(unittest.TestCase):
    def setUp(self):
        fixtures.HandoffTests.setUp(self)
        self.cfg['transfer']='send'

    def send(self):
        return fixtures.HandoffTests.fire(self)

    def start(self):
        return hook.process(self.data,self.cfg,dict(hook_event_name='SessionStart'),self.engine)

    def test_interrupted_pair_and_continuation(self):
        self.send()
        initial=self.src.read_bytes()
        self.src.write_bytes(initial+line('second'))
        with patch.object(hook.files,'_atomic',wraps=hook.files._atomic) as atomic:
            original=atomic._mock_wraps
            def interrupt(path,*args):
                if path == hand._side(self.dst.parent,ID):
                    raise OSError('metadata write stopped')
                return original(path,*args)
            atomic.side_effect=interrupt
            self.assertEqual(self.send(),'PENDING')
        self.assertIn(ID,hand.metadata(self.dst.parent)[2])
        self.src.write_bytes(self.src.read_bytes()+line('third'))
        self.start()
        self.assertEqual(self.dst.read_bytes(),self.src.read_bytes())
        self.assertFalse(hand.metadata(self.dst.parent)[2])
        self.assertEqual((self.data/ID/'latest.jsonl').read_bytes(),initial+line('second'))

    def test_scan_failure_while_archiving(self):
        self.send()
        self.src.write_bytes(self.src.read_bytes()+line('second'))
        with patch.object(self.engine,'_post',side_effect=OSError):
            self.assertEqual(self.send(),'PENDING')
        with closing(sqlite3.connect(self.db)) as db,db:
            db.execute('update threads set archived=1')
        self.start()
        self.assertNotIn(ID,hand.metadata(self.dst.parent)[2])
        self.assertFalse(list(self.data.glob('*.pending')))

    def test_broken_cache_and_unrelated_header(self):
        self.send()
        (self.data/(ID+'.sent')).write_bytes(b'{')
        (self.src.parent/'rollout-unrelated.jsonl').write_bytes(b'{')
        self.src.write_bytes(self.src.read_bytes()+line('new'))
        self.assertEqual(self.send(),'PENDING')
        self.assertEqual(self.dst.read_bytes(),self.src.read_bytes())
        self.assertTrue((self.data/'issues.json').exists())

    def test_bad_receiver_input_clears_complete(self):
        self.cfg['transfer']='receive'
        path=self.data/'restore-status.json'
        status.write_status(path,'COMPLETE',mock_only=False)
        (self.dst.parent/'rollout-unrelated.jsonl').write_bytes(b'{')
        self.start()
        self.assertNotEqual(status.read_status(path,mock_only=False)['state'],'COMPLETE')

    def test_transport_config_outside_both_shares(self):
        for root in (self.workspace,self.dst.parent):
            self.cfg['syncthing_config']=str(root/'config.xml')
            with self.assertRaises(ValueError):
                self.send()
        self.assertFalse(self.dst.exists())

    def test_moved_session(self):
        self.send()
        path=self.src.parent/'2026'/self.name
        path.parent.mkdir()
        self.src.rename(path)
        path.write_bytes(path.read_bytes()+line('more'))
        with closing(sqlite3.connect(self.db)) as db,db:
            db.execute('update threads set rollout_path=? where id=?',(str(path),ID))
        self.start()
        self.assertEqual(path.read_bytes(),self.dst.read_bytes())
        self.assertEqual(len(list(self.dst.parent.rglob(self.name))),1)

    def test_send_workspace_and_local_rules(self):
        self.cfg['workspace_folder']='workspace'
        (self.workspace/'.cargo').mkdir()
        (self.workspace/'.cargo'/'config.toml').write_text('')
        (self.workspace/'.dart_tool').mkdir()
        with patch.object(hook,'_revision',return_value=(2,1)):
            self.start()
        self.assertIn('.dart_tool',json.loads((self.data/'dependencies.json').read_bytes())['local'])
        rules=(self.data/'stignore.fragment').read_text().splitlines()
        self.assertNotIn('(?i).cargo',rules)
        self.assertIn('(?i).env',rules)

    def test_rotation_recovers_verified_generation(self):
        folder=self.root/'snap'
        folder.mkdir()
        names=['state_5.sqlite']
        latest=backup.replace_latest(self.profile,folder,names)
        latest.rename(folder/'.previous')
        backup.replace_latest(self.profile,folder,names)
        self.assertTrue((latest/'state_5.sqlite').exists())
        latest.rename(folder/'.previous')
        (folder/'.previous'/'state_5.sqlite').write_bytes(b'invalid')
        with self.assertRaises(backup.BackupError):
            backup.replace_latest(self.profile,folder,names)
        self.assertTrue((folder/'.previous').is_dir())

    def test_explicit_repair_requires_known_last_publication(self):
        self.send()
        self.src.write_bytes(self.src.read_bytes()+line('new'))
        self.dst.unlink()
        self.assertEqual(self.start(),'PENDING')
        self.assertFalse(self.dst.exists())
        self.cfg['missing_history']='restore_local'
        self.start()
        self.assertEqual(self.dst.read_bytes(), self.src.read_bytes())
        self.assertFalse(hand.metadata(self.dst.parent)[2])

    def test_racing_remote_pair_wins_after_failed_scan(self):
        self.send()
        initial=self.src.read_bytes()
        self.src.write_bytes(initial+line('second'))
        with patch.object(self.engine,'_post',side_effect=OSError):
            self.send()
        peer=initial+line('another')+line('third')
        self.dst.write_bytes(peer)
        side=hand._side(self.dst.parent,ID)
        remote=json.loads(side.read_bytes())
        remote.update(digest=hand.ns._digest(self.dst),title='Remote')
        side.write_text(json.dumps(remote))
        self.start()
        self.assertEqual(self.dst.read_bytes(),peer)
        self.assertEqual(json.loads(side.read_bytes()),remote)
        self.assertEqual(self.src.read_bytes(),initial+line('second'))

    def test_changed_revision_blocks_commit(self):
        self.send()
        previous=self.dst.read_bytes()
        self.src.write_bytes(previous+line('new'))
        def change(*args):
            self.engine.sequence += 1
            return 'SOURCE_MORE'
        with patch('cosync_message_policy.compare',side_effect=change):
            self.assertEqual(self.send(),'PENDING')
        self.assertEqual(previous,self.dst.read_bytes())

    def test_invalid_span_and_corrected_text(self):
        self.send()
        previous=self.src.read_bytes()
        row=json.loads(line('updated'))
        row['payload']['text_elements']=[{'byte_range':{'start':0,'end':9999}}]
        self.src.write_bytes(previous+json.dumps(row).encode()+b'\n')
        self.assertEqual(self.send(),'PENDING')
        self.assertEqual(self.dst.read_bytes(),previous)
        row['payload']['text_elements'][0]['byte_range']['end']=2
        self.src.write_bytes(previous+json.dumps(row).encode()+b'\n')
        self.start()
        self.assertEqual(self.dst.read_bytes(),self.src.read_bytes())

    def test_bad_cache_does_not_confirm_a_failed_check(self):
        self.cfg['transfer']='receive'
        path=self.data/'restore-status.json'
        status.write_status(path,'COMPLETE',mock_only=False)
        with patch.object(hand,'receive',side_effect=ValueError('bad data')):
            with self.assertRaises(ValueError):
                self.start()
        saved=status.read_status(path,mock_only=False)
        self.assertEqual(saved['state'],'ERROR')
        self.assertIsNone(saved['restore_event'])

    def test_orphan_header_blocks_only_matching_id(self):
        self.send()
        self.src.write_bytes(self.src.read_bytes()+line('new'))
        bad=self.dst.with_name('rollout-broken-'+ID+'.jsonl')
        bad.write_bytes(b'{')
        self.assertEqual(self.send(),'PENDING')
        self.assertNotEqual(self.src.read_bytes(),self.dst.read_bytes())
        self.assertEqual(bad.read_bytes(),b'{')
