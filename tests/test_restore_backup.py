from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

import cosync_restore_backup as backup


class BackupRotationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name).resolve()
        self.profile = root / 'profile'
        self.backups = root / 'backups'
        self.profile.mkdir()
        self.backups.mkdir()
        (self.profile / 'sessions').mkdir()
        self.chat = self.profile / 'sessions' / 'chat.jsonl'
        self.chat.write_text('first\n')
        self.db = self.profile / 'state.sqlite'
        with closing(sqlite3.connect(self.db)) as conn, conn:
            conn.execute('create table test (value text)')
            conn.execute("insert into test values ('first')")

    def test_successful_rotation_keeps_only_latest_verified_generation(self):
        names = ['sessions/chat.jsonl', 'state.sqlite']
        latest = backup.replace_latest(self.profile, self.backups, names)
        self.assertEqual((latest / names[0]).read_text(), 'first\n')
        self.chat.write_text('second\n')
        with closing(sqlite3.connect(self.db)) as conn, conn:
            conn.execute("update test set value='second'")
        backup.replace_latest(self.profile, self.backups, names)
        self.assertEqual((latest / names[0]).read_text(), 'second\n')
        with closing(sqlite3.connect(latest / 'state.sqlite')) as conn, conn:
            self.assertEqual(conn.execute('select value from test').fetchone(), ('second',))
        self.assertEqual(set(json.loads((latest / 'manifest.json').read_text())['files']), set(names))
        self.assertEqual([p.name for p in self.backups.iterdir()], ['latest'])

    @unittest.skipUnless(backup.os.name == 'nt', 'Windows sharing errors')
    def test_transient_directory_rename_and_persistent_denial(self):
        names = ['sessions/chat.jsonl']
        latest = backup.replace_latest(self.profile, self.backups, names)
        self.chat.write_text('second')
        original = backup.os.rename
        failures = []
        def busy(src, dst):
            if dst == latest and src.name.startswith('.pending-'):
                failures.append(True)
                if len(failures) != 2:
                    exc = PermissionError('synthetic sharing failure')
                    exc.winerror = 5
                    raise exc
            return original(src, dst)
        with mock.patch.object(backup.os, 'rename', side_effect=busy):
            backup.replace_latest(self.profile, self.backups, names)
            self.chat.write_text('third')
            with self.assertRaises(PermissionError):
                backup.replace_latest(self.profile, self.backups, names)
        self.assertEqual((latest / names[0]).read_text(), 'second')

    def test_failure_keeps_previous_backup(self):
        backup.replace_latest(self.profile, self.backups, ['sessions/chat.jsonl'])
        self.chat.write_text('second\n')
        with mock.patch.object(backup, '_digest', side_effect=OSError('read failed')):
            with self.assertRaises(OSError):
                backup.replace_latest(self.profile, self.backups, ['sessions/chat.jsonl'])
        self.assertEqual((self.backups / 'latest/sessions/chat.jsonl').read_text(), 'first\n')
        self.assertEqual([p.name for p in self.backups.iterdir()], ['latest'])

    def test_rejects_symlinks_and_path_traversal(self):
        try:
            (self.profile / 'link').symlink_to(self.chat)
        except OSError as exc:
            if getattr(exc, 'winerror', None) == 1314:
                self.skipTest('Windows symlink privilege unavailable')
            raise
        for name in ('../outside', '/absolute', 'link', 'manifest.json'):
            with self.subTest(name=name), self.assertRaises(backup.BackupError):
                backup.replace_latest(self.profile, self.backups, [name])

    def test_final_verification_failure_preserves_previous_backup(self):
        backup.replace_latest(self.profile, self.backups, ['sessions/chat.jsonl'])
        self.chat.write_text('changed\n')
        def fail(_stage, _manifest):
            raise backup.BackupError('source changed')
        with self.assertRaises(backup.BackupError):
            backup.replace_latest(self.profile, self.backups, ['sessions/chat.jsonl'], pre_commit=fail)
        self.assertEqual((self.backups / 'latest/sessions/chat.jsonl').read_text(), 'first\n')
        self.assertEqual([p.name for p in self.backups.iterdir()], ['latest'])

    def test_callback_cannot_change_backup_manifest(self):
        backup.replace_latest(self.profile, self.backups, ['sessions/chat.jsonl'])
        self.chat.write_text('changed\n')
        def corrupt(stage, _manifest):
            (stage / 'manifest.json').write_text('{}')
        with self.assertRaises(backup.BackupError):
            backup.replace_latest(self.profile, self.backups, ['sessions/chat.jsonl'], pre_commit=corrupt)
        self.assertEqual((self.backups / 'latest/sessions/chat.jsonl').read_text(), 'first\n')


if __name__ == '__main__':
    unittest.main()
