from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import cosync_hook as hook
from cosync_hook_context import context
from test_plugin_fast_path import line

ID = '019b0000-0000-7000-8000-000000000001'


class Engine:
    def __init__(self, path):
        self.path = path
        self.connected = True
        self.posts = []
        self.pending = 0
        self.secret = 'synthetic-only'
        self.sequence = 2

    def _get(self, key):
        if key == 'system/status':
            return {'myID': 'me'}
        if key.startswith('config/folders/'):
            return {'id': 'chat', 'type': 'sendreceive', 'path': str(self.path),
                    'devices': [{'deviceID': 'me'}, {'deviceID': 'hub', 'encryptionPassword': self.secret}]}
        if key == 'system/connections':
            return {'connections': {'hub': {'connected': self.connected}}}
        if key.startswith('db/completion'):
            return {'remoteState': 'valid'}
        if key.startswith('db/status'):
            return dict(remoteSequence={'hub': self.sequence}, sequence=1, state='idle',
                        needFiles=self.pending, needDirectories=0, needDeletes=0, needSymlinks=0, errors=0, pullErrors=0)
        raise AssertionError(key)

    def _post(self, path, body):
        self.posts.append(path)


class HookTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        profile, remote, data = (self.root / name for name in ('profile', 'exchange', 'data'))
        for p in (profile / 'sessions', remote / 'sessions', data):
            p.mkdir(mode=0o700, parents=True)
        self.name = f'rollout-t-{ID}.jsonl'
        self.src, self.dst = (p / 'sessions' / self.name for p in (profile, remote))
        self.base = json.dumps({'type': 'session_meta', 'payload': {'id':ID, 'source':'vscode'}}).encode()+b'\n'
        self.src.write_bytes(self.base + line('1') + line('2'))
        self.dst.write_bytes(self.base + line('1'))
        self.db = profile / 'state_5.sqlite'
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute('create table threads(id text, archived integer, rollout_path text)')
            db.execute('insert into threads values (?,0,?)', (ID,str(self.src)))
        self.cfg = dict(profile=str(profile), exchange=str(remote), folder='chat', peer='hub',
                        local_root='/local', remote_root='/remote', url='http://127.0.0.1:1234',
                        syncthing_config=str(self.root / 'config.xml'))
        self.data = data
        self.engine = Engine(remote / 'sessions')

    def fire(self, event='Stop'):
        return hook.process(self.data, self.cfg, {'hook_event_name':event,'transcript_path':str(self.src)},
                            self.engine)

    def test_scans_one_chat_and_skips_duplicate(self):
        self.assertEqual(self.fire(), 'SCANNED')
        self.assertEqual(self.src.read_bytes(), self.dst.read_bytes())
        self.assertEqual(self.engine.posts, ['db/scan?folder=chat&sub='+self.name])
        self.assertEqual(self.fire(), 'UNCHANGED')
        self.assertEqual(len(self.engine.posts), 1)

    def test_catch_up_after_disconnect(self):
        self.engine.connected = False
        self.assertEqual(self.fire(), 'PENDING')
        self.assertNotEqual(self.src.read_bytes(), self.dst.read_bytes())
        self.engine.connected = True
        self.assertEqual(self.fire('SessionStart'), 'SCANNED')
        self.assertEqual(self.src.read_bytes(), self.dst.read_bytes())

    def test_new_active_chat_only(self):
        self.dst.unlink()
        self.assertEqual(self.fire(), 'SCANNED')
        self.assertEqual(self.src.read_bytes(), self.dst.read_bytes())
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute('update threads set archived=1')
        self.src.write_bytes(self.src.read_bytes()+line('3'))
        self.assertEqual(self.fire(),'EXCLUDED')
        self.assertNotEqual(self.src.read_bytes(), self.dst.read_bytes())

    def test_pending_or_unencrypted_does_not_replace(self):
        self.engine.pending = 1
        self.assertEqual(self.fire(), 'PENDING')
        self.engine.pending = 0
        self.engine.secret = ''
        self.assertEqual(self.fire(), 'PENDING')
        self.assertFalse(self.engine.posts)
        self.assertNotEqual(self.src.read_bytes(), self.dst.read_bytes())

    def test_tie_does_not_overwrite(self):
        self.dst.write_bytes(self.base + line('1') + line('other'))
        self.assertEqual(self.fire(), 'TIE')
        self.assertFalse(self.engine.posts)
        self.assertIn(b'other', self.dst.read_bytes())

    def test_revision_changed_before_commit(self):
        def changed(*args):
            self.engine.sequence += 1
            return 'SOURCE_MORE'
        with patch('cosync_message_policy.compare', side_effect=changed):
            self.assertEqual(self.fire(), 'PENDING')
        self.assertFalse(self.engine.posts)
        self.assertNotEqual(self.src.read_bytes(), self.dst.read_bytes())

    def test_unrelated_transcript_rejected(self):
        self.src = self.dst
        self.assertEqual(self.fire(), 'EXCLUDED')
        self.assertFalse(self.engine.posts)

    def test_warning_does_not_expose_input(self):
        result = context(self.data, self.cfg)
        self.assertIn('unknown', result['systemMessage'].lower())
        self.assertNotIn(str(self.root), json.dumps(result))

    def test_second_stop_while_scanning_survives(self):
        def changed(path, body):
            self.src.write_bytes(self.src.read_bytes()+line('3'))
            (self.data / (ID+'.pending')).touch()
        with patch.object(self.engine, '_post', side_effect=changed):
            self.assertEqual(self.fire(), 'SCANNED')
        self.assertEqual(self.fire('SessionStart'), 'SCANNED')
        self.assertEqual(self.src.read_bytes(), self.dst.read_bytes())

    def test_failed_scan_retries_when_already_published(self):
        with patch.object(self.engine, '_post', side_effect=OSError):
            self.assertEqual(self.fire(), 'PENDING')
        self.assertEqual(self.fire('SessionStart'), 'SCANNED')
        self.assertEqual(len(self.engine.posts), 1)

    def test_remote_longer_is_preserved(self):
        self.dst.write_bytes(self.src.read_bytes()+line('3'))
        self.assertEqual(self.fire(), 'WAITING_REMOTE')
        self.assertFalse(self.engine.posts)
        self.assertIn(b'3', self.dst.read_bytes())

    def test_crash_in_worker_retries(self):
        (self.data / (ID+'.running')).touch()
        self.assertEqual(self.fire('SessionStart'), 'SCANNED')
        self.assertEqual(self.src.read_bytes(), self.dst.read_bytes())

    def test_conflict_file_excludes_replacement(self):
        self.dst.with_suffix('.sync-conflict-abc.jsonl').write_bytes(self.base + line('other'))
        self.assertEqual(self.fire(), 'PENDING')
        self.assertFalse(self.engine.posts)
