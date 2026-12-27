import os
import json
from pathlib import Path
import tempfile
import unittest

import cosync_lineage as lineage
import nexus_sync as ns


class LineageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.source = self.root / 'source'
        self.folder = self.source / 'sessions' / '2026' / '01' / '01'
        self.folder.mkdir(parents=True)
        self.nexus = self.root / 'Local Nexus'
        self.nexus.mkdir()
        self.thread = '019b0000-0000-7000-8000-000000000001'
        self.page = '019b0000-0000-7000-8000-000000000002'

    def _write(self, page=None, base=None, cwd='c:\\TestProject'):
        name = f'rollout-2026-01-01T00-00-00-{self.thread}' + (f'_{page}' if page else '') + '.jsonl'
        payload = {'id': self.thread, 'history_mode': 'paginated', 'cwd': cwd}
        if base is not None: payload['history_base'] = {'thread_id': base[0], 'end_byte_offset': base[1], 'end_ordinal_exclusive': 2}
        records = [{'type': 'session_meta', 'payload': payload, 'ordinal': 0},
                   {'type': 'response_item', 'payload': {'text': 'c:\\TestProject is historical text'}, 'ordinal': 1}]
        path = self.folder / name
        path.write_text(''.join(json.dumps(x) + '\n' for x in records))
        return path

    def test_rewrites_cwd_and_updates_parent_boundary_without_touching_text(self):
        root_page = self._write()
        child = self._write(self.page, (self.thread, root_page.stat().st_size), '/home/demo/c:\\TestProject')
        before = [root_page.read_bytes(), child.read_bytes()]
        target = self.root / 'prepared'
        mappings = [('c:\\TestProject', str(self.nexus)), ('/home/demo/c:\\TestProject', str(self.nexus))]
        self.assertEqual(lineage.prepare_lineage(self.source, target, self.thread, mappings), 2)
        out_root = target / root_page.relative_to(self.source)
        out_child = target / child.relative_to(self.source)
        records = [json.loads(x) for x in out_child.read_text().splitlines()]
        self.assertEqual(records[0]['payload']['cwd'], str(self.nexus))
        self.assertEqual(records[0]['payload']['history_base']['end_byte_offset'], out_root.stat().st_size)
        self.assertEqual(records[1]['payload']['text'], 'c:\\TestProject is historical text')
        self.assertEqual([root_page.read_bytes(), child.read_bytes()], before)

    def test_missing_page_and_unmapped_cwd_fail_without_output(self):
        self._write(self.page, (self.thread, 20))
        target = self.root / 'prepared'
        with self.assertRaises(ns.SyncError):
            lineage.prepare_lineage(self.source, target, self.thread, [('c:\\TestProject', str(self.nexus))])
        self.assertFalse(target.exists())
        root_page = self._write(cwd='/unknown/path')
        child = next(p for p in self.folder.iterdir() if p != root_page)
        row = json.loads(child.read_text().splitlines()[0])
        row['payload']['history_base']['end_byte_offset'] = root_page.stat().st_size
        child.write_text(json.dumps(row) + '\n')
        with self.assertRaises(ns.SyncError):
            lineage.prepare_lineage(self.source, target, self.thread, [('c:\\TestProject', str(self.nexus))])
        self.assertFalse(target.exists())

    def test_already_local_cwd_must_resolve_inside_configured_root(self):
        local_project = self.nexus / 'project'
        local_project.mkdir()
        root_page = self._write(cwd=str(local_project))
        target = self.root / 'prepared-local'
        self.assertEqual(lineage.prepare_lineage(self.source, target, self.thread,
                                                 [('/foreign/Nexus', str(self.nexus))]), 1)
        row = json.loads((target / root_page.relative_to(self.source)).read_text().splitlines()[0])
        self.assertEqual(row['payload']['cwd'], str(local_project))
        with self.assertRaises(ns.SyncError):
            lineage._map_cwd(str(self.root), [('/foreign/Nexus', str(self.nexus))])
        link = self.nexus / 'outside'
        try:
            link.symlink_to(self.root, target_is_directory=True)
        except OSError as exc:
            if getattr(exc, 'winerror', None) == 1314:
                self.skipTest('Windows symlink privilege unavailable')
            raise
        with self.assertRaises(ns.SyncError):
            lineage._map_cwd(str(link), [('/foreign/Nexus', str(self.nexus))])

    def test_maps_runtime_roots_and_preserves_unavailable_roots_in_report(self):
        root_page = self._write()
        rows = [json.loads(line) for line in root_page.read_text().splitlines()]
        rows[0]['payload']['runtime_workspace_roots'] = ['c:\\TestProject', '/other/device']
        root_page.write_text(''.join(json.dumps(row) + '\n' for row in rows))
        before = root_page.read_bytes()
        target = self.root / 'runtime-root-prepared'
        lineage.prepare_lineage(self.source, target, self.thread, [('c:\\TestProject', str(self.nexus))])
        rows = [json.loads(line) for line in (target / root_page.relative_to(self.source)).read_text().splitlines()]
        self.assertEqual(rows[0]['payload']['runtime_workspace_roots'], [str(self.nexus), '/other/device'])
        self.assertEqual(rows[1]['payload']['text'], 'c:\\TestProject is historical text')
        report = json.loads((target / 'cosyncx-path-report.json').read_text())
        self.assertIn('/other/device', report['unmapped_working_directories'])
        self.assertEqual(root_page.read_bytes(), before)

    def test_comparison_normalizes_structured_runtime_roots_only(self):
        left = self._write(cwd='/foreign/Nexus')
        rows = [json.loads(line) for line in left.read_text().splitlines()]
        rows[0]['payload']['runtime_workspace_roots'] = ['/foreign/Nexus']
        left.write_text(''.join(json.dumps(row) + '\n' for row in rows))
        right = self.root / 'local.jsonl'
        rows[0]['payload']['cwd'] = str(self.nexus)
        rows[0]['payload']['runtime_workspace_roots'] = [str(self.nexus)]
        right.write_text(''.join(json.dumps(row) + '\n' for row in rows))
        self.assertEqual(ns._path_adjusted_relation(left, right, '/foreign/Nexus', str(self.nexus)),
                         'EQUIVALENT_AFTER_PATH_MAPPING')
        rows[1]['payload']['text'] = 'different user content'
        right.write_text(''.join(json.dumps(row) + '\n' for row in rows))
        self.assertEqual(ns._path_adjusted_relation(left, right, '/foreign/Nexus', str(self.nexus)), 'DIVERGED')

    def test_prepares_large_bounded_record_without_rewriting_history(self):
        root_page = self._write()
        large = {'type': 'response_item', 'payload': {'text': 'x' * (17 * 1024 * 1024)}, 'ordinal': 2}
        with root_page.open('a', encoding='utf-8') as out:
            out.write(json.dumps(large) + '\n')
        destination = self.root / 'large-prepared'
        self.assertEqual(lineage.prepare_lineage(self.source, destination, self.thread,
                                                 [('c:\\TestProject', str(self.nexus))]), 1)
        with (destination / root_page.relative_to(self.source)).open(encoding='utf-8') as inp:
            rows = [json.loads(line) for line in inp]
        self.assertEqual(rows[-1]['payload']['text'], large['payload']['text'])

    def test_explicit_fallback_preserves_historical_cwd_and_reports_missing_paths(self):
        root_page = self._write(cwd='/missing/source/project')
        with root_page.open('a', encoding='utf-8') as out:
            out.write(json.dumps({'type': 'turn_context', 'ordinal': 2,
                                  'payload': {'cwd': '/missing/other/project'}}) + '\n')
            out.write(json.dumps({'type': 'event_msg', 'ordinal': 3, 'payload': {'type': 'item_completed',
                'item': {'type': 'UserMessage', 'content': [{'type': 'local_image', 'path': '/missing/old-image.png'}]}}}) + '\n')
        before = root_page.read_bytes()
        destination = self.root / 'fallback-prepared'
        self.assertEqual(lineage.prepare_lineage(self.source, destination, self.thread,
            [('/foreign/Nexus', str(self.nexus))], fallback_root=self.nexus), 1)
        rows = [json.loads(line) for line in (destination / root_page.relative_to(self.source)).read_text().splitlines()]
        self.assertEqual(rows[0]['payload']['cwd'], str(self.nexus))
        self.assertEqual(rows[-2]['payload']['cwd'], '/missing/other/project')
        report_path = destination / 'cosyncx-path-report.json'
        report = json.loads(report_path.read_text())
        self.assertEqual(set(report['unmapped_working_directories']),
                         {'/missing/source/project', '/missing/other/project'})
        self.assertTrue(report['fallback_used'])
        self.assertEqual(report['unavailable_local_files'], ['/missing/old-image.png'])
        if os.name != 'nt':
            self.assertEqual(report_path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(root_page.read_bytes(), before)
        with self.assertRaises(ns.SyncError):
            lineage.prepare_lineage(self.source, self.root / 'unsafe-fallback', self.thread,
                [('/foreign/Nexus', str(self.nexus))], fallback_root=self.root)

    def test_preserves_unmapped_historical_path_but_rejects_unknown_workspace(self):
        root_page = self._write(cwd='/foreign/Nexus')
        with root_page.open('a') as out:
            out.write(json.dumps({'type': 'turn_context', 'ordinal': 2,
                                  'payload': {'cwd': '/other/device/project'}}) + '\n')
        target = self.root / 'preserved'
        lineage.prepare_lineage(self.source, target, self.thread, [('/foreign/Nexus', str(self.nexus))],
                                preserve_unmapped_history=True)
        rows = [json.loads(line) for line in (target / root_page.relative_to(self.source)).read_text().splitlines()]
        self.assertEqual(rows[0]['payload']['cwd'], str(self.nexus))
        self.assertEqual(rows[-1]['payload']['cwd'], '/other/device/project')
        report = json.loads((target / 'cosyncx-path-report.json').read_text())
        self.assertIn('/other/device/project', report['unmapped_working_directories'])
        self._write(cwd='/unknown/project')
        with self.assertRaises(ns.SyncError):
            lineage.prepare_lineage(self.source, self.root / 'missing-workspace', self.thread,
                                    [('/foreign/Nexus', str(self.nexus))], preserve_unmapped_history=True)


if __name__ == '__main__': unittest.main()
