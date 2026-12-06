"""Offline regressions for diagnostic exports and history deletion."""
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from fastcheck.devices import file_lease, save_json
from fastcheck.web.app import create_app
from fastcheck.web.bootstrap import initialize
from fastcheck.web.runtime import JobManager


class LogArchiveSafetyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        initialize(self.root, 'synthetic-admin-password')
        with patch.dict(os.environ, {'FASTCHECK_LOCAL_NODE_EXECUTOR': '0'}):
            self.app = create_app(self.root)
        self.addCleanup(self.app.extensions['jobs'].shutdown)
        self.client = self.app.test_client()
        csrf = self.client.get('/api/session').json['csrf']
        response = self.client.post('/api/login', json={
            'username': 'admin', 'password': 'synthetic-admin-password',
        }, headers={'X-CSRF-Token': csrf})
        self.assertEqual(response.status_code, 200)
        self.job = 'a' * 32
        self.directory = self.root / 'jobs' / self.job
        save_json(self.directory / 'state.json', {
            'id': self.job, 'state': 'completed', 'created_at': '2026-01-01',
        })

    def download(self):
        return self.client.get(f'/api/jobs/{self.job}/logs')

    def test_result_log_redacts_credentials_without_changing_source(self):
        record = {
            'row': 1, 'account': 'synthetic@example.invalid',
            'password': 'SYNTHETIC-PASSWORD-MARKER', 'status': 'valid',
            'code': '0', 'protocol': 'GSA', 'elapsed': 1.25,
        }
        source = self.directory / 'results.jsonl'
        original = (json.dumps(record) + '\n').encode()
        source.write_bytes(original)
        response = self.download()
        self.assertEqual(response.status_code, 200)
        with zipfile.ZipFile(io.BytesIO(response.data)) as archive:
            raw = archive.read('results.jsonl')
            result = json.loads(raw)
            self.assertNotIn('password', result)
            self.assertNotIn('account', result)
            self.assertNotIn(b'SYNTHETIC-PASSWORD-MARKER', raw)
            self.assertEqual(result['row'], 1)
            self.assertEqual(result['elapsed'], 1.25)
            self.assertNotIn('accounts-index.json', archive.namelist())
        self.assertEqual(source.read_bytes(), original)

    def test_nested_secrets_are_removed_from_every_archive_member(self):
        payload = {
            'event': 'synthetic', 'http': 503,
            'nested': [{'password': 'NESTED-PASSWORD', 'Authorization': 'NESTED-TOKEN',
                        'email': 'private@example.invalid', 'row': 7}],
            'session_secret': 'NESTED-SECRET',
        }
        for name in ('events.jsonl', 'debug.jsonl', 'results.jsonl'):
            (self.directory / name).write_text(json.dumps(payload) + '\n')
        for name in ('summary.json', 'debug-summary.json'):
            save_json(self.directory / name, payload)
        save_json(self.directory / 'exports' / 'undetermined-details.jsonl', payload)
        response = self.download()
        self.assertEqual(response.status_code, 200)
        with zipfile.ZipFile(io.BytesIO(response.data)) as archive:
            for name in archive.namelist():
                raw = archive.read(name)
                for marker in (b'NESTED-PASSWORD', b'NESTED-TOKEN', b'NESTED-SECRET',
                               b'private@example.invalid'):
                    self.assertNotIn(marker, raw, name)
            result = json.loads(archive.read('results.jsonl'))
            self.assertEqual(result['nested'], [{'row': 7}])
            self.assertEqual(result['http'], 503)

    def test_malformed_and_partial_records_never_export_raw_text(self):
        (self.directory / 'results.jsonl').write_bytes(
            b'{"row":1,"status":"valid"}\n'
            b'BROKEN-SECRET-MARKER\n'
            b'{"password":"PARTIAL-SECRET-MARKER"'
        )
        (self.directory / 'summary.json').write_bytes(b'INVALID-JSON-SECRET-MARKER')
        response = self.download()
        self.assertEqual(response.status_code, 200)
        with zipfile.ZipFile(io.BytesIO(response.data)) as archive:
            raw = b'\n'.join(archive.read(name) for name in archive.namelist())
            for marker in (b'BROKEN-SECRET-MARKER', b'PARTIAL-SECRET-MARKER',
                           b'INVALID-JSON-SECRET-MARKER'):
                self.assertNotIn(marker, raw)
            self.assertEqual(json.loads(archive.read('results.jsonl').splitlines()[0])['row'], 1)

    def test_details_file_counts_toward_archive_size_limit(self):
        path = self.directory / 'exports' / 'undetermined-details.jsonl'
        path.parent.mkdir()
        with path.open('wb') as stream:
            stream.truncate(64 * 1024 * 1024 + 1)
        response = self.download()
        self.assertEqual(response.status_code, 413)


class HistoryDeletionSafetyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.manager = JobManager(self.root)
        self.addCleanup(self.manager.shutdown)

    def job(self, number, state):
        job = f'{number:032x}'
        directory = self.root / 'jobs' / job
        save_json(directory / 'state.json', {
            'id': job, 'state': state, 'created_at': '2026-01-01',
        })
        return directory

    def test_unowned_running_task_blocks_clear_before_any_deletion(self):
        completed = self.job(1, 'completed')
        running = self.job(2, 'running')
        with self.assertRaises(RuntimeError):
            self.manager.clear_history()
        self.assertTrue(completed.exists())
        self.assertTrue(running.exists())

    def test_unowned_queued_task_blocks_clear(self):
        directory = self.job(1, 'queued')
        with self.assertRaises(RuntimeError):
            self.manager.clear_history()
        self.assertTrue(directory.exists())

    def test_active_file_lease_blocks_clear_even_with_terminal_state(self):
        directory = self.job(1, 'completed')
        with file_lease(self.root / '.job.lock'):
            with self.assertRaises(RuntimeError):
                self.manager.clear_history()
        self.assertTrue(directory.exists())

    def test_corrupt_state_blocks_clear_without_partial_deletion(self):
        completed = self.job(1, 'completed')
        broken = self.job(2, 'completed')
        (broken / 'state.json').write_text('{broken')
        with self.assertRaises(RuntimeError):
            self.manager.clear_history()
        self.assertTrue(completed.exists())
        self.assertTrue(broken.exists())

    def test_terminal_history_is_removed_and_cache_is_cleared(self):
        completed = self.job(1, 'completed')
        failed = self.job(2, 'failed')
        self.manager.result_cache['old'] = {'rows': []}
        self.assertEqual(self.manager.clear_history(), 2)
        self.assertFalse(completed.exists())
        self.assertFalse(failed.exists())
        self.assertFalse(self.manager.result_cache)
        self.assertEqual(self.manager.clear_history(), 0)


if __name__ == '__main__':
    unittest.main()
