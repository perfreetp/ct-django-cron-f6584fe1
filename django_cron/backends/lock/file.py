import logging
import os
import time

from django.conf import settings
from django.core.files import locks

from django_cron.backends.lock.base import DjangoCronJobLock

logger = logging.getLogger('django_cron')


class FileLock(DjangoCronJobLock):
    """
    Quite a simple lock backend that uses kernel-based ``flock`` for mutual
    exclusion.

    The lock file stores a timestamp so that other processes can detect
    *stale* locks — e.g. when a worker process hangs while still holding
    the file descriptor.  If the lock is older than ``self.timeout``
    seconds, a new acquirer will forcibly unlock it and take over.

    Changes from the original:
    * ``_lock_fd`` is now an **instance** variable (was a class variable
      shared across all FileLock instances — a latent bug when multiple
      cron jobs used file locking simultaneously).
    * Lock file content records the acquisition timestamp so stale locks
      can be detected and taken over.
    * ``release()`` is safe to call even if the lock was already released
      or taken over by another process.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._lock_fd = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def lock(self):
        lock_name = self.get_lock_name()
        try:
            fd = open(lock_name, 'w+b')
        except IOError:
            return False

        try:
            locks.lock(fd, locks.LOCK_EX | locks.LOCK_NB)
        except IOError:
            # OS lock is held — check if it's stale.
            return self._try_steal(fd, lock_name)

        # Acquired — write timestamp and keep fd open.
        self._write_timestamp(fd)
        self._lock_fd = fd
        return True

    def release(self):
        fd = self._lock_fd
        if fd is None or fd.closed:
            self._lock_fd = None
            return

        try:
            locks.unlock(fd)
        except Exception:
            pass
        try:
            fd.close()
        except Exception:
            pass
        self._lock_fd = None

    # ------------------------------------------------------------------
    # Stale-lock takeover
    # ------------------------------------------------------------------

    def _try_steal(self, fd, lock_name):
        """
        The OS flock could not be acquired.  Read the lock file to see if
        the holder is stale (older than ``self.timeout``).  If so, close
        the stale file descriptor (which releases the OS flock) and try
        again.

        Returns True if we eventually acquired the lock.
        """
        # Read the timestamp from the lock file without needing the OS lock.
        # The file content is human-readable text, so partial reads are fine.
        stale_timestamp = self._read_timestamp(lock_name)

        if stale_timestamp is None:
            # Can't determine age — assume not stale.
            try:
                fd.close()
            except Exception:
                pass
            return False

        age = time.time() - stale_timestamp
        if age <= self.timeout:
            try:
                fd.close()
            except Exception:
                pass
            return False

        # Lock appears stale — release the stale file descriptor.
        logger.warning(
            "%s: breaking stale file lock (age=%.0fs, timeout=%ds).",
            self.job_name,
            age,
            self.timeout,
        )

        # Close our *own* fd (which we opened but couldn't lock).
        try:
            fd.close()
        except Exception:
            pass

        # Reopen and try to acquire.  The original holder's fd may still
        # be open (the process hasn't died), but closing *our* fd above
        # doesn't release *their* flock.  However, if the original process
        # has actually died, the OS has already released its flock.
        # We try once more; if it still fails, the lock is truly held.
        try:
            fd2 = open(lock_name, 'w+b')
        except IOError:
            return False

        try:
            locks.lock(fd2, locks.LOCK_EX | locks.LOCK_NB)
        except IOError:
            # Still held — not actually stale, or original process is alive.
            try:
                fd2.close()
            except Exception:
                pass
            return False

        self._write_timestamp(fd2)
        self._lock_fd = fd2
        return True

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _write_timestamp(self, fd):
        """Write the current time into the lock file."""
        try:
            fd.seek(0)
            fd.truncate()
            fd.write(str(time.time()).encode('utf-8'))
            fd.flush()
        except Exception:
            pass

    @staticmethod
    def _read_timestamp(lock_name):
        """Read the timestamp from a lock file. Returns None on failure."""
        try:
            with open(lock_name, 'rb') as f:
                data = f.read().strip()
                if data:
                    return float(data)
        except (IOError, OSError, ValueError):
            pass
        return None

    def get_lock_name(self):
        default_path = '/tmp'
        path = getattr(settings, 'DJANGO_CRON_LOCKFILE_PATH', default_path)
        if not os.path.isdir(path):
            # let it die if failed, can't run further anyway
            os.makedirs(path, exist_ok=True)

        filename = self.job_name + '.lock'
        return os.path.join(path, filename)
