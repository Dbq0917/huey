import os
import sqlite3
import tempfile
import threading
import time
import unittest

from huey.api import SqliteHuey
from huey.constants import EmptyData
from huey.consumer import Scheduler
from huey.storage import SqliteStorage


class _ImmediateScheduler(Scheduler):
    def sleep_for_interval(self, current, interval):
        return None


class TestResultRetention(unittest.TestCase):
    def setUp(self):
        fd, self.path = tempfile.mkstemp(suffix='.db')
        os.close(fd)
        os.unlink(self.path)

    def tearDown(self):
        for suffix in ('', '-wal', '-shm'):
            try:
                os.unlink(self.path + suffix)
            except OSError:
                pass

    def test_legacy_database_gains_expires_column_and_keeps_old_rows(self):
        conn = sqlite3.connect(self.path)
        try:
            conn.execute('create table kv (queue text not null, key text not '
                         'null, value blob not null, primary key(queue, key))')
            conn.execute('insert into kv (queue, key, value) values (?, ?, ?)',
                         ('huey', 'legacy-task', b'old-result'))
            conn.commit()
        finally:
            conn.close()

        storage = SqliteStorage(filename=self.path)
        try:
            columns = [row[1] for row in storage.sql(
                'pragma table_info(kv)', results=True)]
            self.assertIn('expires', columns)
            self.assertEqual(storage.peek_data('legacy-task'), b'old-result')
            self.assertTrue(storage.has_data_for_key('legacy-task'))
            self.assertEqual(storage.result_store_size(), 1)
            self.assertEqual(storage.cleanup_expired(), 0)

            expires = storage.sql(
                'select expires from kv where queue = ? and key = ?',
                ('huey', 'legacy-task'), results=True)
            self.assertEqual(expires, [(None,)])
        finally:
            storage.close()

    def test_expired_result_is_hidden_and_scheduler_removes_it(self):
        huey = SqliteHuey(filename=self.path, result_ttl=0.2, utc=False)
        storage = huey.storage
        try:
            storage.put_data('task-result', b'new-result', is_result=True)
            storage.put_data('business-key', b'permanent-value')

            self.assertEqual(storage.peek_data('task-result'), b'new-result')
            self.assertIn('task-result', storage.result_items())

            time.sleep(0.3)

            self.assertEqual(storage.peek_data('task-result'), EmptyData)
            self.assertFalse(storage.has_data_for_key('task-result'))
            self.assertNotIn('task-result', storage.result_items())
            self.assertEqual(huey.result_count(), 1)

            scheduler = _ImmediateScheduler(
                huey, threading.Event(), interval=1, periodic=False)
            scheduler.loop()

            self.assertEqual(storage.peek_data('business-key'),
                             b'permanent-value')
            remaining = storage.sql(
                'select value from kv where queue = ? and key = ?',
                ('huey', 'task-result'), results=True)
            self.assertEqual(remaining, [])
            self.assertEqual(storage.result_store_size(), 1)
        finally:
            storage.close()


if __name__ == '__main__':
    unittest.main()
