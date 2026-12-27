"""Acceptance checks for the eight-stage laboratory release."""
from contextlib import closing
import json
import sqlite3
import unittest

import cosync_cli as cli
import cosync_hook as hook
import cosync_handoff as hand
import cosync_message_policy as policy
import cosync_restore_backup as backup
import cosync_workspace as workspace
import mock_paginated_import as index
import test_plugin_handoff as fixture
from test_plugin_handoff import ID, line


class AlphaTests(unittest.TestCase):
    def setUp(self):
        fixture.HandoffTests.setUp(self)
        self.cfg['transfer']='send'

    def start(self):
        return hook.process(self.data,self.cfg,dict(hook_event_name='SessionStart'),self.engine)

    def test_summary_is_constant_space_for_event_stream(self):
        s=index._VisibleMessages(ordered=True)
        for i in range(5000):
            s.add(json.loads(line(str(i))),100)
        self.assertEqual(s.visible_count,5000)
        self.assertFalse(s.events)

    def test_mixed_formats_count_once_and_differing_ties_wait(self):
        response = dict(type='response_item',payload=dict(type='message',role='user',
                      content=[dict(type='input_text',text='a')]))
        duplicate=json.dumps(response).encode()+b'\n'+line('a')
        self.src.write_bytes(duplicate+line('b'))
        self.dst.write_bytes(line('a')+line('c'))
        self.assertEqual(policy.choose(self.src,self.dst,'/a','/b'),'TIE')
        self.src.write_bytes(duplicate+line('b')+line('b'))
        self.assertEqual(policy.choose(self.src,self.dst,'/a','/b'),'SOURCE_MORE')

    def test_simulated_week_offline_then_restart(self):
        self.engine.connected=False
        for day in range(7):
            self.src.write_bytes(self.src.read_bytes()+line('day '+str(day)))
            self.assertEqual(self.start(),'PENDING')
            self.assertFalse(self.dst.exists())
            self.assertEqual(len(list(self.data.glob('*.pending'))),2)
        (self.data/(ID+'.pending')).rename(self.data/(ID+'.running'))
        self.engine=fixture.fixtures.Engine(self.dst.parent)
        self.start()
        self.assertEqual(self.dst.read_bytes(), self.src.read_bytes())
        self.assertFalse(list(self.data.glob('*.running')))
        self.assertFalse(list(self.data.glob('*.pending')))
        self.assertFalse(hand.metadata(self.dst.parent)[2])

    def test_truncated_batch_is_retried_without_replacing_previous(self):
        self.start()
        previous=self.dst.read_bytes()
        new=line('after restart')
        self.src.write_bytes(previous+new[:-1])
        self.assertEqual(self.start(),'PENDING')
        self.assertEqual(self.dst.read_bytes(),previous)
        self.src.write_bytes(previous+new)
        self.start()
        self.assertEqual(self.dst.read_bytes(),previous+new)
        self.assertEqual((self.data/ID/'latest.jsonl').read_bytes(),previous)

    def test_pending_marker_does_not_starve_valid_chat(self):
        for i in range(130):
            (self.data/f'bad-{i}.pending').touch()
        self.start()
        self.assertTrue(self.dst.exists())

    def test_portable_names_and_runtime_report(self):
        (self.workspace/'package.json').write_text('{}')
        (self.workspace/'.env').write_text('private synthetic marker')
        (self.workspace/'project.sync-conflict-sample.txt').touch()
        (self.workspace/'.cargo').mkdir()
        (self.workspace/'.cargo/config.toml').write_text('')
        report=workspace.inspect(self.workspace,self.data)
        self.assertIn('node',report['runtimes_on_path'])
        self.assertIn('.cargo/config.toml',report['files'])
        self.assertIn('.env',report['sensitive_candidates'])
        self.assertNotIn('private synthetic marker',json.dumps(report))
        self.assertIn('project.sync-conflict-sample.txt',report['conflicts'])

    def test_backup_rehearsal_never_overwrites_or_uses_corrupt_data(self):
        folder=self.root/'safe'
        folder.mkdir()
        names=['state_5.sqlite',self.src.relative_to(self.profile).as_posix()]
        latest=backup.replace_latest(self.profile,folder,names)
        dest=self.root/'restored'
        backup.restore_copy(latest,dest)
        self.assertEqual((dest/names[1]).read_bytes(),self.src.read_bytes())
        with closing(sqlite3.connect(dest/names[0])) as db:
            self.assertEqual(db.execute('pragma integrity_check').fetchone(),('ok',))
        with self.assertRaises((FileExistsError,backup.BackupError)):
            backup.restore_copy(latest,dest)
        (latest/names[1]).write_bytes(b'damaged')
        with self.assertRaises(backup.BackupError):
            backup.restore_copy(latest,self.root/'second')
        self.assertFalse((self.root/'second').exists())

    def test_late_mixed_format_recounts_without_duplicates(self):
        response = dict(type='response_item',payload=dict(type='message',role='user',
                      content=[dict(type='input_text',text='129')]))
        self.src.write_bytes(b''.join(line(str(i)) for i in range(130))+
                             json.dumps(response).encode()+b'\n')
        self.assertEqual(policy.message_count(self.src),130)

    def test_doctor_and_status_do_not_publish_private_values(self):
        private='synthetic_private_marker'
        (self.data/'config.json').write_text(json.dumps(dict(self.cfg,peer=private)))
        (self.data/'issues.json').write_text(json.dumps({ID:'MISSING_HISTORY',private:private}))
        path=self.data/'restore-status.json'
        cli.status.write_status(path,'PENDING',mock_only=False)
        state=json.loads(path.read_bytes())
        self.assertEqual(state['issue_counts'],{'MISSING_HISTORY':1,'OTHER':1})
        info=cli.report(self.data)
        self.assertEqual(info['issues'],state['issue_counts'])
        public=json.dumps([state,info])
        for value in (private,ID,self.root.name):
            self.assertNotIn(value,public)
        self.assertIn('profile',cli.validate(self.data,cli.TEMPLATE))
        self.assertIn('url',cli.validate(self.data,dict(self.cfg,url='http://external/')))

    def test_executable_inside_exchange_refused(self):
        self.cfg['codex']=str(self.dst.parent/'codex.exe')
        with self.assertRaises(ValueError):
            self.start()
