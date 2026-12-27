import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import cosync_message_policy as policy
import cosync_publish_chat as chat
import nexus_sync as ns


def line(text):
    return (json.dumps({'type': 'event_msg', 'payload': {'type': 'user_message', 'message': text}}) + '\n').encode()


class FastPathTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name).resolve()
        self.state = root / 'state'
        for name in ('state', 'a', 'b'):
            (root / name).mkdir(mode=0o700)
        name = 'rollout-t-019b0000-0000-7000-8000-000000000001.jsonl'
        self.a, self.b = root / 'a' / name, root / 'b' / name

    def publish(self):
        return chat.publish(self.a, self.b, self.state, replace_initial=True, prefer_more=True,
                            path_roots=('/local', '/remote'))

    def test_equal_counts_with_reordered_messages_deferred(self):
        self.a.write_bytes(line('1') + line('2'))
        self.b.write_bytes(line('2') + line('1'))
        self.assertEqual(self.publish(), 'TIE')

    def test_append_and_backup_without_parsing_twice(self):
        self.b.write_bytes(line('1'))
        self.a.write_bytes(line('1') + line('2'))
        with patch.object(json, 'loads', wraps=json.loads) as parser:
            self.assertEqual(self.publish(), 'PUBLISHED')
            self.assertLessEqual(parser.call_count, 3)
        self.assertEqual((self.state / 'latest.jsonl').read_bytes(), line('1'))
        self.assertEqual(self.a.read_bytes(), self.b.read_bytes())

    def test_unchanged_avoids_copy(self):
        self.a.write_bytes(line('1'))
        self.b.write_bytes(line('1'))
        self.assertEqual(self.publish(), 'UNCHANGED')
        with patch.object(ns, '_copy_stable_chat', side_effect=AssertionError):
            self.assertEqual(self.publish(), 'UNCHANGED')

    def test_incomplete_or_invalid_record_never_published(self):
        self.b.write_bytes(line('1'))
        for data in [b'[]\n', b'{', b'bad\n']:
            self.a.write_bytes(line('1') + line('2') + data)
            with self.assertRaises(ns.SyncError):
                self.publish()
            self.assertEqual(self.b.read_bytes(), line('1'))

    def test_distinct_roles_and_duplicates(self):
        self.a.write_bytes(line('1') * 2 + line('1').replace(b'user_message', b'agent_message'))
        self.assertEqual(policy.message_count(self.a), 3)
