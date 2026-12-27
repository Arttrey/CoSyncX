"""Beta regression tests, using only private disposable fixtures."""
import json
from pathlib import Path
import unittest
from unittest.mock import patch

import cosync_hook as hook
import cosync_workspace as workspace
import cosync_handoff as hand
import test_plugin_handoff as fixture
from test_plugin_handoff import ID, line


class BetaTests(unittest.TestCase):
    def setUp(self):
        fixture.HandoffTests.setUp(self)
        self.cfg['transfer']='send'
        self.event=dict(hook_event_name='SessionStart')

    def fire(self):
        return hook.process(self.data,self.cfg,self.event,self.engine)

    def test_change_during_backup_is_not_overwritten(self):
        self.fire()
        original=self.dst.read_bytes()
        remote=original + line('remote')
        local=original + line('local') + line('more')
        self.src.write_bytes(local)
        replace=hook.os.replace
        def race(src,dest):
            replace(src,dest)
            if Path(dest).name=='latest.jsonl':
                self.dst.write_bytes(remote)
        with patch.object(hook.os,'replace',side_effect=race):
            self.assertEqual(self.fire(),'PENDING')
        self.assertEqual(self.dst.read_bytes(),remote)
        self.assertEqual(self.src.read_bytes(),local)
        self.assertEqual((self.data/ID/'latest.jsonl').read_bytes(),original)
        self.assertTrue((self.data/(ID+'.pending')).exists())

    def test_status_tracks_waiting_and_done(self):
        self.engine.connected=False
        self.fire()
        status=json.loads((self.data/'restore-status.json').read_bytes())
        self.assertEqual(status['queued_chats'],2)
        self.assertNotIn(ID,json.dumps(status))
        self.assertIsNone(status['restore_event'])
        self.engine.connected=True
        self.fire()
        self.assertEqual(json.loads((self.data/'restore-status.json').read_bytes())['queued_chats'],0)

    def test_reconnect_on_same_hook_after_transport_unavailable(self):
        self.engine.connected=False
        def reconnect(delay):
            self.engine.connected=True
        with patch.object(hook.cosync_engine,'ExistingEngine',return_value=self.engine):
            result=hook.reconcile(self.data,self.cfg,self.event,sleep=reconnect)
        self.assertEqual(result,'SCANNED')
        self.assertEqual(self.src.read_bytes(),self.dst.read_bytes())
        self.assertFalse(list(self.data.glob('*.pending')))

    def test_slow_reconnect_single_stop_reads_latest_once_online(self):
        self.engine.connected=False
        elapsed=0
        def reconnect(delay):
            nonlocal elapsed
            elapsed+=delay
            if elapsed >= 29 and not self.engine.connected:
                self.assertFalse(self.dst.exists())
                self.src.write_bytes(self.src.read_bytes()+line('offline edit'))
                self.engine.connected=True
        event=dict(hook_event_name='Stop',transcript_path=str(self.src))
        with patch.object(hook.cosync_engine,'ExistingEngine',return_value=self.engine), \
                patch.object(hand,'discover',wraps=hand.discover) as inventory:
            self.assertEqual(hook.reconcile(self.data,self.cfg,event,sleep=reconnect),'SCANNED')
        self.assertLessEqual(inventory.call_count,5)
        self.assertEqual(self.dst.read_bytes(),self.src.read_bytes())
        self.assertFalse(list(self.data.glob('*.pending')))
        self.assertLessEqual(elapsed,34)

    def test_slow_receive_reconnect_waits_for_valid_index(self):
        self.cfg['transfer']='receive'
        self.engine.connected=False
        elapsed=0
        def reconnect(delay):
            nonlocal elapsed
            elapsed+=delay
            self.engine.connected=elapsed>=28
            self.engine.pending=int(elapsed<35)
        original=hand.receive
        with patch.object(hook.cosync_engine,'ExistingEngine',return_value=self.engine), \
                patch.object(hand,'receive') as receive:
            receive.side_effect=lambda *a: 'COMPLETE' if elapsed>=35 else original(*a)
            self.assertEqual(hook.reconcile(self.data,self.cfg,self.event,sleep=reconnect),'COMPLETE')
            self.assertLessEqual(receive.call_count,8)

    def test_no_extended_retry_if_another_worker_owns_it(self):
        self.engine.connected=False
        waits=[]
        with hook.files._title_lock(self.data/'reconnect.lock'), \
                patch.object(hook.cosync_engine,'ExistingEngine',return_value=self.engine):
            result=hook.reconcile(self.data,self.cfg,dict(hook_event_name='UserPromptSubmit'),sleep=waits.append)
        self.assertEqual((result,waits),('PENDING',[0.3,0.9,2.0]))
        self.assertTrue((self.data/(ID+'.pending')).is_file())

    def test_disconnected_wait_only_polls_connection_after_first_check(self):
        self.engine.connected=False
        with patch.object(hook.cosync_engine,'ExistingEngine',return_value=self.engine), \
                patch.object(self.engine,'_get',wraps=self.engine._get) as get:
            ready=hook._wait_for_transport(self.data,self.cfg,lambda:True,lambda delay:None,
                                           hook.time.monotonic()+65)
        self.assertFalse(ready)
        calls=[call.args[0] for call in get.call_args_list]
        self.assertEqual(calls.count('system/connections'),13)
        self.assertEqual(calls.count('config/folders/chat'),1)
        self.assertEqual(calls[5:],['system/connections']*12)

    def test_reconnected_wait_rechecks_encrypted_share(self):
        self.engine.connected=False
        def reconnect(delay):
            self.engine.connected=True
            self.engine.secret=''
        with patch.object(hook.cosync_engine,'ExistingEngine',return_value=self.engine):
            ready=hook._wait_for_transport(self.data,self.cfg,lambda:True,reconnect,
                                           hook.time.monotonic()+65)
        self.assertFalse(ready)
        self.assertFalse(self.dst.exists())

    def test_wait_stops_on_configuration_change(self):
        self.engine.connected=False
        config=self.data/'config.json'
        config.write_text(json.dumps(self.cfg))
        waits=[]
        def changed(delay):
            waits.append(delay)
            if sum(waits)>4:
                config.write_text(json.dumps(dict(self.cfg,transfer='receive')))
                self.engine.connected=True
        with patch.object(hook.cosync_engine,'ExistingEngine',return_value=self.engine):
            self.assertEqual(hook.reconcile(self.data,self.cfg,self.event,sleep=changed),'PENDING')
        self.assertFalse(self.dst.exists())
        self.assertLess(sum(waits),10)

    def test_ready_between_last_attempt_and_first_probe(self):
        self.engine.connected=False
        event=dict(hook_event_name='Stop',transcript_path=str(self.src))
        original=hook._wait_for_transport
        def just_ready(*args):
            self.engine.connected=True
            return original(*args)
        with patch.object(hook.cosync_engine,'ExistingEngine',return_value=self.engine), \
                patch.object(hook,'_wait_for_transport',side_effect=just_ready):
            self.assertEqual(hook.reconcile(self.data,self.cfg,event,sleep=lambda _:None),'SCANNED')
        self.assertEqual(self.dst.read_bytes(),self.src.read_bytes())

    def test_no_wait_if_wrong_peer_or_no_encryption(self):
        self.engine.secret=''
        waits=[]
        with patch.object(hook.cosync_engine,'ExistingEngine',return_value=self.engine):
            self.assertEqual(hook.reconcile(self.data,self.cfg,dict(hook_event_name='Stop'),
                                            sleep=waits.append),'PENDING')
        self.assertFalse(self.dst.exists())
        self.assertEqual(waits,[0.3,0.9,2.0])

    def test_config_disappears_during_retry(self):
        self.engine.connected=False
        path=self.data/'config.json'
        path.write_text(json.dumps(self.cfg))
        def remove_config(delay):
            path.unlink()
            self.engine.connected=True
        with patch.object(hook.cosync_engine,'ExistingEngine',return_value=self.engine):
            self.assertEqual(hook.reconcile(self.data,self.cfg,self.event,sleep=remove_config),'PENDING')
        self.assertFalse(self.dst.exists())

    def test_no_retry_of_differing_tie(self):
        self.fire()
        self.src.write_bytes(self.src.read_bytes().replace(b'text',b'different'))
        with patch.object(hook.cosync_engine,'ExistingEngine',return_value=self.engine):
            self.assertEqual(hook.reconcile(self.data,self.cfg,self.event,sleep=lambda _:self.fail('retry')),'PENDING')
        self.assertTrue((self.data/(ID+'.tie')).exists())

    def test_receive_progress_preserves_event(self):
        self.cfg['transfer']='receive'
        self.engine.pending=3
        self.assertEqual(hand.receive(self.data,self.cfg,self.engine),'TRANSFERRING')
        status=json.loads((self.data/'restore-status.json').read_bytes())
        self.assertEqual(status['remaining_files'],3)
        self.assertIsNone(status['restore_event'])

    def test_sdk_report_and_missing_local_tools(self):
        (self.workspace/'pubspec.yaml').write_text('name: app\n')
        (self.workspace/'package.json').write_text('{}')
        (self.workspace/'global.json').write_text('{}')
        (self.workspace/'.ssh').mkdir()
        (self.workspace/'.ssh'/'id_ed25519').write_text('synthetic')
        with patch.object(workspace.shutil,'which',return_value=None):
            report=workspace.inspect(self.workspace,self.data)
        self.assertEqual(report['missing_runtimes'],['dart','dotnet','node'])
        self.assertIn('.ssh',report['sensitive_candidates'])
        self.assertIn('(?i).ssh',(self.data/'stignore.fragment').read_text())
        self.assertIn('node_modules',report['missing_environments'])
        self.assertIn('.dart_tool',report['missing_environments'])

    def test_unchanged_stop_checks_at_most_one_digest(self):
        self.fire()
        self.event=dict(hook_event_name='Stop',transcript_path=str(self.src))
        with patch.object(hook.ns,'_digest',wraps=hook.ns._digest) as calls:
            self.fire()
        self.assertLessEqual(len([c for c in calls.call_args_list if c.args[0]==self.dst]),1)

    def test_strict_append_only_parses_prefix_once(self):
        old = self.src.read_bytes() + line('same') * 2000
        self.dst.write_bytes(old)
        self.src.write_bytes(old+line('last'))
        with patch.object(json,'loads',wraps=json.loads) as parser:
            self.fire()
        self.assertEqual(self.dst.read_bytes(), self.src.read_bytes())
        self.assertLess(parser.call_count,2100)
        self.assertEqual((self.data/ID/'latest.jsonl').read_bytes(),old)

    def test_longer_bytes_but_equal_visible_count_stay_queued(self):
        old=self.src.read_bytes()
        self.dst.write_bytes(old)
        self.src.write_bytes(old.replace(b'text',b'more text')+b'{"type":"tool","payload":{}}\n')
        self.assertEqual(self.fire(),'PENDING')
        self.assertEqual(self.dst.read_bytes(),old)
        self.assertTrue((self.data/(ID+'.tie')).exists())

    def test_busy_project_does_not_hold_chat_scan(self):
        self.cfg['workspace_folder']='workspace'
        def busy(*args):
            self.assertTrue(self.engine.posts)
            self.assertEqual(self.dst.read_bytes(),self.src.read_bytes())
            return False
        with patch.object(workspace,'check',side_effect=busy):
            self.assertEqual(self.fire(),'WORKSPACE_PENDING')

    def test_stop_after_reconnect_publishes_last_version(self):
        self.engine.connected=False
        self.event=dict(hook_event_name='Stop',transcript_path=str(self.src))
        waits=[]
        def offline(delay):
            waits.append(delay)
            self.src.write_bytes(self.src.read_bytes()+line('later'))
        with patch.object(hook.cosync_engine,'ExistingEngine',return_value=self.engine):
            self.assertEqual(hook.reconcile(self.data,self.cfg,self.event,sleep=offline),'PENDING')
        self.assertEqual(waits[:3],[0.3,0.9,2.0])
        self.assertGreaterEqual(sum(waits),35)
        self.assertLessEqual(sum(waits),65)
        self.assertTrue((self.data/(ID+'.pending')).is_file())
        self.assertFalse(self.dst.exists())
        self.engine.connected=True
        self.fire()
        self.assertEqual(self.src.read_bytes(),self.dst.read_bytes())

    def test_posix_busy_lock_retries_after_release(self):
        (self.data/'hook.lock').touch()
        with patch.object(hook,'process',side_effect=[BlockingIOError(11,'busy'),'SCANNED']) as attempt:
            waits=[]
            self.assertEqual(hook.reconcile(self.data,self.cfg,self.event,sleep=waits.append),'SCANNED')
        self.assertEqual(attempt.call_count,2)
        self.assertEqual(waits,[0.3])

    def test_busy_project_preserves_chat_progress_and_retry(self):
        self.cfg.update(transfer='receive',workspace_folder='workspace')
        self.engine.pending=4
        def busy(data,*args):
            (data/'workspace.pending.json').write_text('{}')
            return False
        def reconnect(delay):
            state=json.loads((self.data/'restore-status.json').read_bytes())
            self.assertTrue(state['workspace_pending'])
            self.assertEqual(state['state'],'TRANSFERRING')
            self.assertEqual(state['remaining_files'],4)
            self.engine.pending=0
        original=hand.receive
        with patch.object(hook.cosync_engine,'ExistingEngine',return_value=self.engine), \
                patch.object(workspace,'check',side_effect=busy), \
                patch.object(hand,'receive') as receive:
            receive.side_effect=lambda *a: original(*a) if self.engine.pending else 'COMPLETE'
            self.assertEqual(hook.reconcile(self.data,self.cfg,self.event,sleep=reconnect),'WORKSPACE_PENDING')
            self.assertEqual(receive.call_count,2)

    def test_local_install_refreshes_without_project_sequence_change(self):
        self.cfg.update(workspace_folder='workspace')
        (self.workspace/'package.json').write_text('{}')
        (self.workspace/'requirements.txt').write_text('example')
        def check():
            self.assertTrue(workspace.check(self.data,self.cfg,self.engine,lambda *a:(1,1)))
            return json.loads((self.data/'dependencies.json').read_bytes())
        initial=check()
        self.assertIn('node_modules',initial['missing_environments'])
        self.assertIn('.venv',initial['missing_environments'])
        (self.workspace/'node_modules').mkdir()
        venv=self.workspace/'venv'
        venv.mkdir()
        (venv/'pyvenv.cfg').write_text('home = example')
        self.assertFalse(check()['missing_environments'])
        with patch.object(workspace,'inspect',side_effect=AssertionError('unexpected full scan')):
            self.assertFalse(check()['missing_environments'])
        (self.workspace/'node_modules').rmdir()
        self.assertEqual(check()['missing_environments'],['node_modules'])
