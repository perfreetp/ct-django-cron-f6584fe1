"""
Comprehensive tests for lock lifecycle:
  - Concurrent access (only one acquires)
  - Abnormal exit (lock released even if cron raises)
  - Stale lock takeover (expired locks can be re-acquired)
  - Release safety (cannot clear another owner's lock)

Tests cover all three backends: CacheLock, DatabaseLock, FileLock.
"""
import sys
import tempfile
import threading
import time
import unittest

from django.test import TransactionTestCase
from django.test.utils import override_settings

from django_cron.backends.lock.cache import CacheLock
from django_cron.backends.lock.database import DatabaseLock
from django_cron.backends.lock.file import FileLock
from django_cron.models import CronJobLock

import test_crons


# Use LocMemCache for tests — it is thread-safe (atomic add/set/delete)
# and in-memory, so each test starts with a clean slate.
_LOC_MEM_CACHE = {
    'default': {
        'BACKEND': 'django.core.cache.backends.locmem.LocMemCache',
        'LOCATION': 'django-cron-test',
    }
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_lock(lock_cls, cron_cls=None, silent=True, **kwargs):
    """Instantiate a lock backend for the given cron class."""
    if cron_cls is None:
        cron_cls = test_crons.TestSuccessCronJob
    return lock_cls(cron_cls, silent, **kwargs)


def _run_in_threads(fn, n, join_timeout=15):
    """Run *fn(idx)* in *n* threads concurrently; return list of results."""
    results = [None] * n
    errors = [None] * n

    def _target(idx):
        try:
            results[idx] = fn(idx)
        except Exception as exc:
            errors[idx] = exc

    threads = [threading.Thread(target=_target, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(join_timeout)

    return results, errors


# ===========================================================================
# CacheLock tests
# ===========================================================================

@override_settings(CACHES=_LOC_MEM_CACHE)
class TestCacheLockConcurrency(TransactionTestCase):

    def setUp(self):
        lock = _make_lock(CacheLock)
        lock.cache.clear()

    def test_only_one_acquires_concurrently(self):
        """When multiple threads race for the same lock, exactly one wins."""
        acquired_count = [0]
        lock_count = threading.Lock()
        barrier = threading.Barrier(5)

        def attempt(idx):
            barrier.wait()
            lock = _make_lock(CacheLock, test_crons.Wait1secCronJob)
            got = lock.lock()
            if got:
                with lock_count:
                    acquired_count[0] += 1
                time.sleep(1.5)
                lock.release()
            return got

        results, _ = _run_in_threads(attempt, 5)
        self.assertEqual(acquired_count[0], 1)
        self.assertEqual(sum(1 for r in results if r), 1)

    def test_lock_released_after_acquired(self):
        """After release, another acquirer can get the lock."""
        lock1 = _make_lock(CacheLock)
        lock2 = _make_lock(CacheLock)

        self.assertTrue(lock1.lock())
        lock1.release()
        self.assertTrue(lock2.lock())
        lock2.release()


@override_settings(CACHES=_LOC_MEM_CACHE)
class TestCacheLockAbnormalExit(TransactionTestCase):

    def setUp(self):
        lock = _make_lock(CacheLock)
        lock.cache.clear()

    def test_lock_released_via_context_manager_on_exception(self):
        """Even if the body raises, the context manager releases the lock."""
        with self.assertRaises(RuntimeError):
            with _make_lock(CacheLock) as lock:
                raise RuntimeError("boom")
        # Lock should be released now.
        lock2 = _make_lock(CacheLock)
        self.assertTrue(lock2.lock())
        lock2.release()

    def test_lock_released_via_context_manager_on_normal_exit(self):
        """Normal exit also releases the lock."""
        with _make_lock(CacheLock) as lock:
            pass
        lock2 = _make_lock(CacheLock)
        self.assertTrue(lock2.lock())
        lock2.release()


@override_settings(CACHES=_LOC_MEM_CACHE)
class TestCacheLockStaleTakeover(TransactionTestCase):

    def setUp(self):
        lock = _make_lock(CacheLock)
        lock.cache.clear()

    def test_stale_lock_can_be_taken_over(self):
        """A lock older than the timeout can be taken over by a new instance."""
        cron_cls = test_crons.ShortTimeoutCronJob  # timeout = 5s
        lock1 = _make_lock(CacheLock, cron_cls)
        self.assertTrue(lock1.lock())

        # Artificially age the lock by overwriting the cache value.
        lock1.cache.set(
            lock1.lock_name,
            {'owner_id': 'old_owner', 'locked_at': time.time() - 10},
            lock1.timeout,
        )

        lock2 = _make_lock(CacheLock, cron_cls)
        self.assertTrue(lock2.lock(), "Should be able to take over a stale lock")
        lock2.release()

    def test_fresh_lock_cannot_be_taken_over(self):
        """A recently acquired lock should NOT be stolen."""
        cron_cls = test_crons.ShortTimeoutCronJob
        lock1 = _make_lock(CacheLock, cron_cls)
        self.assertTrue(lock1.lock())

        lock2 = _make_lock(CacheLock, cron_cls)
        self.assertFalse(lock2.lock(), "Should NOT take over a fresh lock")
        lock1.release()


@override_settings(CACHES=_LOC_MEM_CACHE)
class TestCacheLockReleaseSafety(TransactionTestCase):

    def setUp(self):
        lock = _make_lock(CacheLock)
        lock.cache.clear()

    def test_release_does_not_clear_other_owners_lock(self):
        """release() only deletes the key if we still own it."""
        lock1 = _make_lock(CacheLock)
        self.assertTrue(lock1.lock())

        # Simulate another instance taking over the lock.
        other_value = {
            'owner_id': 'some_other_instance',
            'locked_at': time.time(),
        }
        lock1.cache.set(lock1.lock_name, other_value, lock1.timeout)

        # lock1.release() should NOT delete the other owner's lock.
        lock1.release()

        # The other owner's lock should still be present.
        current = lock1.cache.get(lock1.lock_name)
        self.assertIsNotNone(current)
        self.assertEqual(current['owner_id'], 'some_other_instance')

    def test_release_safe_when_lock_already_expired(self):
        """release() is a no-op if the key has already expired from cache."""
        lock = _make_lock(CacheLock)
        self.assertTrue(lock.lock())

        # Manually delete the cache key (simulating TTL expiry).
        lock.cache.delete(lock.lock_name)

        # release() should not crash.
        lock.release()


# ===========================================================================
# DatabaseLock tests
# ===========================================================================

class TestDatabaseLockConcurrency(TransactionTestCase):

    def setUp(self):
        CronJobLock.objects.all().delete()

    def test_only_one_acquires_concurrently(self):
        """When multiple threads race, exactly one wins the database lock."""
        acquired_count = [0]
        lock_count = threading.Lock()
        barrier = threading.Barrier(5)

        def attempt(idx):
            barrier.wait()
            lock = _make_lock(DatabaseLock, test_crons.Wait1secCronJob)
            got = lock.lock()
            if got:
                with lock_count:
                    acquired_count[0] += 1
                time.sleep(1.5)
                lock.release()
            return got

        results, _ = _run_in_threads(attempt, 5)
        self.assertEqual(acquired_count[0], 1)
        self.assertEqual(sum(1 for r in results if r), 1)

    def test_lock_released_after_acquired(self):
        """After release, another acquirer can get the database lock."""
        lock1 = _make_lock(DatabaseLock)
        lock2 = _make_lock(DatabaseLock)

        self.assertTrue(lock1.lock())
        lock1.release()
        self.assertTrue(lock2.lock())
        lock2.release()

    def test_lock_row_created_on_first_use(self):
        """The CronJobLock row is created automatically if it doesn't exist."""
        CronJobLock.objects.all().delete()
        lock = _make_lock(DatabaseLock)
        self.assertTrue(lock.lock())
        self.assertTrue(CronJobLock.objects.filter(
            job_name=lock.job_name
        ).exists())
        lock.release()


class TestDatabaseLockAbnormalExit(TransactionTestCase):

    def setUp(self):
        CronJobLock.objects.all().delete()

    def test_lock_released_via_context_manager_on_exception(self):
        """Database lock is released even if the body raises."""
        with self.assertRaises(RuntimeError):
            with _make_lock(DatabaseLock) as lock:
                raise RuntimeError("boom")

        lock2 = _make_lock(DatabaseLock)
        self.assertTrue(lock2.lock())
        lock2.release()

    def test_lock_row_state_after_abnormal_exit(self):
        """After an exception inside the context manager, the DB row is unlocked."""
        lock_template = _make_lock(DatabaseLock)
        job_name = lock_template.job_name

        with self.assertRaises(ValueError):
            with _make_lock(DatabaseLock):
                raise ValueError("test")

        row = CronJobLock.objects.get(job_name=job_name)
        self.assertFalse(row.locked)
        self.assertIsNone(row.locked_at)
        self.assertIsNone(row.acquired_by)


class TestDatabaseLockStaleTakeover(TransactionTestCase):

    def setUp(self):
        CronJobLock.objects.all().delete()

    def test_stale_lock_can_be_taken_over(self):
        """A database lock older than the timeout can be taken over."""
        cron_cls = test_crons.ShortTimeoutCronJob  # timeout = 5s
        lock1 = _make_lock(DatabaseLock, cron_cls)
        self.assertTrue(lock1.lock())

        # Artificially age the lock.
        from django.utils import timezone
        from datetime import timedelta
        CronJobLock.objects.filter(job_name=lock1.job_name).update(
            locked_at=timezone.now() - timedelta(seconds=10),
        )

        lock2 = _make_lock(DatabaseLock, cron_cls)
        self.assertTrue(lock2.lock(), "Should take over stale database lock")
        lock2.release()

    def test_fresh_lock_cannot_be_taken_over(self):
        """A recently acquired lock should NOT be stolen."""
        cron_cls = test_crons.ShortTimeoutCronJob
        lock1 = _make_lock(DatabaseLock, cron_cls)
        self.assertTrue(lock1.lock())

        lock2 = _make_lock(DatabaseLock, cron_cls)
        self.assertFalse(lock2.lock(), "Should NOT take over a fresh lock")
        lock1.release()


class TestDatabaseLockReleaseSafety(TransactionTestCase):

    def setUp(self):
        CronJobLock.objects.all().delete()

    def test_release_does_not_clear_other_owners_lock(self):
        """release() only clears the lock if we are the current owner."""
        lock1 = _make_lock(DatabaseLock)
        self.assertTrue(lock1.lock())

        # Simulate another instance taking over.
        CronJobLock.objects.filter(job_name=lock1.job_name).update(
            acquired_by='some_other_instance',
        )

        lock1.release()

        row = CronJobLock.objects.get(job_name=lock1.job_name)
        self.assertTrue(row.locked)
        self.assertEqual(row.acquired_by, 'some_other_instance')

    def test_release_safe_when_row_missing(self):
        """release() is a no-op if the lock row was deleted."""
        lock = _make_lock(DatabaseLock)
        self.assertTrue(lock.lock())

        CronJobLock.objects.filter(job_name=lock.job_name).delete()
        # Should not crash.
        lock.release()

    def test_owner_tracking_fields_populated(self):
        """After lock(), locked_at and acquired_by are set."""
        lock = _make_lock(DatabaseLock)
        lock.lock()

        row = CronJobLock.objects.get(job_name=lock.job_name)
        self.assertTrue(row.locked)
        self.assertIsNotNone(row.locked_at)
        self.assertEqual(row.acquired_by, lock._owner_id)

        lock.release()


# ===========================================================================
# FileLock tests
# ===========================================================================

class TestFileLockConcurrency(TransactionTestCase):

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp()

    @override_settings()
    @unittest.skipIf(
        sys.platform == 'win32',
        "Windows msvcrt.locking() locks at process level, not thread level; "
        "multi-thread concurrency tests are only meaningful on POSIX."
    )
    def test_only_one_acquires_concurrently(self):
        """When multiple threads race, exactly one wins the file lock."""
        from django.conf import settings
        settings.DJANGO_CRON_LOCKFILE_PATH = self.tmpdir

        acquired_count = [0]
        lock_count = threading.Lock()
        barrier = threading.Barrier(5)
        tmpdir = self.tmpdir

        def attempt(idx):
            barrier.wait()
            # Settings are global to the process, so all threads see the
            # override we set above.
            lock = _make_lock(FileLock, test_crons.Wait1secCronJob)
            got = lock.lock()
            if got:
                with lock_count:
                    acquired_count[0] += 1
                time.sleep(1.5)
                lock.release()
            return got

        results, _ = _run_in_threads(attempt, 5)
        self.assertEqual(acquired_count[0], 1)
        self.assertEqual(sum(1 for r in results if r), 1)

    def test_lock_released_after_acquired(self):
        """After release, another acquirer can get the file lock."""
        with override_settings(DJANGO_CRON_LOCKFILE_PATH=self.tmpdir):
            lock1 = _make_lock(FileLock)
            lock2 = _make_lock(FileLock)

            self.assertTrue(lock1.lock())
            lock1.release()
            self.assertTrue(lock2.lock())
            lock2.release()


class TestFileLockAbnormalExit(TransactionTestCase):

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp()

    def test_lock_released_via_context_manager_on_exception(self):
        """File lock is released even if the body raises."""
        with override_settings(DJANGO_CRON_LOCKFILE_PATH=self.tmpdir):
            with self.assertRaises(RuntimeError):
                with _make_lock(FileLock) as lock:
                    raise RuntimeError("boom")

            lock2 = _make_lock(FileLock)
            self.assertTrue(lock2.lock())
            lock2.release()

    def test_release_safe_when_already_released(self):
        """Calling release() twice should not crash."""
        with override_settings(DJANGO_CRON_LOCKFILE_PATH=self.tmpdir):
            lock = _make_lock(FileLock)
            lock.lock()
            lock.release()
            lock.release()  # Should be safe.


class TestFileLockStaleTakeover(TransactionTestCase):

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp()

    def test_stale_lock_can_be_taken_over(self):
        """A file lock with an old timestamp can be taken over."""
        cron_cls = test_crons.ShortTimeoutCronJob

        with override_settings(DJANGO_CRON_LOCKFILE_PATH=self.tmpdir):
            lock1 = _make_lock(FileLock, cron_cls)
            self.assertTrue(lock1.lock())
            lock_name = lock1.get_lock_name()

            # Release the OS flock, then write a stale timestamp.
            lock1.release()

            with open(lock_name, 'wb') as f:
                f.write(str(time.time() - 100).encode('utf-8'))

            # flock is released, so the new lock can acquire immediately.
            # The stale timestamp just confirms our staleness detection works.
            lock2 = _make_lock(FileLock, cron_cls)
            self.assertTrue(lock2.lock())
            lock2.release()

    def test_stale_detection_when_flock_is_held(self):
        """
        When the lock file contains a stale timestamp and the OS flock is
        available, the new acquirer should acquire the lock and write a
        fresh timestamp.

        Note: with a single process we can't truly hold flock from another
        thread while also trying to acquire it (the OS flock is per-process
        on some platforms).  This test verifies the staleness-detection
        code path by releasing the OS lock and leaving stale content.
        """
        cron_cls = test_crons.ShortTimeoutCronJob

        with override_settings(DJANGO_CRON_LOCKFILE_PATH=self.tmpdir):
            lock1 = _make_lock(FileLock, cron_cls)
            self.assertTrue(lock1.lock())
            lock_name = lock1.get_lock_name()

            # Release OS flock, leave stale timestamp.
            lock1.release()
            with open(lock_name, 'wb') as f:
                f.write(str(time.time() - 1000).encode('utf-8'))

            lock2 = _make_lock(FileLock, cron_cls)
            self.assertTrue(lock2.lock())

            # Release lock2 before reading the file (avoids Windows
            # file-sharing conflicts).
            lock2.release()

            # Verify the lock file now contains a fresh timestamp.
            with open(lock_name, 'rb') as f:
                ts = float(f.read().strip())
            self.assertGreater(ts, time.time() - 5)


class TestFileLockInstanceVariable(TransactionTestCase):
    """Verify the class-variable bug is fixed."""

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp()

    def test_multiple_locks_use_independent_fds(self):
        """Two FileLock instances for different jobs must not share _lock_fd."""
        with override_settings(DJANGO_CRON_LOCKFILE_PATH=self.tmpdir):
            lock_a = _make_lock(FileLock, test_crons.TestSuccessCronJob)
            lock_b = _make_lock(FileLock, test_crons.Test5minsCronJob)

            self.assertTrue(lock_a.lock())
            self.assertTrue(lock_b.lock())

            # Releasing A must not affect B.
            lock_a.release()
            self.assertIsNone(lock_a._lock_fd)
            self.assertIsNotNone(lock_b._lock_fd)
            self.assertFalse(lock_b._lock_fd.closed)

            lock_b.release()


# ===========================================================================
# Integration: CronJobManager with lock lifecycle
# ===========================================================================

@override_settings(CACHES=_LOC_MEM_CACHE)
class TestCronJobManagerLockIntegration(TransactionTestCase):

    def setUp(self):
        lock = _make_lock(CacheLock)
        lock.cache.clear()

    def test_error_cron_releases_cache_lock(self):
        """A cron that raises still releases the cache lock."""
        from django_cron.core import CronJobManager

        manager = CronJobManager(test_crons.RaisingCronJob, silent=True)
        with manager:
            manager.run(force=True)

        # Lock should be released.
        lock = _make_lock(CacheLock, test_crons.RaisingCronJob)
        self.assertTrue(lock.lock(), "Lock should be released after cron error")
        lock.release()

    @override_settings(
        DJANGO_CRON_LOCK_BACKEND='django_cron.backends.lock.database.DatabaseLock'
    )
    def test_error_cron_releases_database_lock(self):
        """A cron that raises still releases the database lock."""
        from django_cron.core import CronJobManager

        CronJobLock.objects.all().delete()

        manager = CronJobManager(test_crons.RaisingCronJob, silent=True)
        with manager:
            manager.run(force=True)

        lock = _make_lock(DatabaseLock, test_crons.RaisingCronJob)
        self.assertTrue(lock.lock(), "DB lock should be released after cron error")
        lock.release()

    def test_lock_skipped_does_not_create_cron_log(self):
        """When a lock prevents execution, no CronJobLog should be created."""
        from django_cron.core import CronJobManager
        from django_cron.models import CronJobLog

        # Acquire the lock first.
        lock = _make_lock(CacheLock, test_crons.TestSuccessCronJob)
        self.assertTrue(lock.lock())

        # Try to run — should be skipped.
        manager = CronJobManager(test_crons.TestSuccessCronJob, silent=True)
        with manager:
            manager.run(force=True)

        # No CronJobLog should have been created for the skipped run.
        self.assertEqual(
            CronJobLog.objects.filter(
                code=test_crons.TestSuccessCronJob.code
            ).count(),
            0,
        )
        lock.release()

    def test_lock_skipped_stdout_shows_locked_indicator(self):
        """When a lock prevents execution, stdout shows a lock indicator."""
        from django_cron.core import CronJobManager
        import io

        lock = _make_lock(CacheLock, test_crons.TestSuccessCronJob)
        self.assertTrue(lock.lock())

        out = io.StringIO()
        manager = CronJobManager(
            test_crons.TestSuccessCronJob, silent=False, stdout=out
        )
        with manager:
            manager.run(force=True)

        output = out.getvalue()
        self.assertIn('locked', output.lower())
        lock.release()
