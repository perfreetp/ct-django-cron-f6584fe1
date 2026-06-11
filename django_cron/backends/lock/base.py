import logging
import os
import socket
import uuid

from django.conf import settings

logger = logging.getLogger('django_cron')

DEFAULT_LOCK_TIME = 24 * 60 * 60  # 24 hours


class DjangoCronJobLock(object):
    """
    The lock class to use in runcrons management command.
    Intended usage is
    with CacheLock(cron_class, silent):
        do work
    or inside try - except:
    try:
        with CacheLock(cron_class, silent):
            do work
    except DjangoCronJobLock.LockFailedException:
        pass

    Lifecycle guarantees:
    - lock() is called on __enter__; if it fails, LockFailedException is raised
      and release() is NOT called on __exit__.
    - If lock() succeeds, release() is guaranteed on __exit__ (even after exceptions).
    - release() implementations MUST be safe to call when the lock has already
      been released or has been taken over by another owner.
    - Subclasses should only release a lock they still own (check self._owner_id
      against the stored owner).
    """

    class LockFailedException(Exception):
        pass

    def __init__(self, cron_class, silent, *args, **kwargs):
        """
        This method inits the class.
        You should take care of getting all
        necessary thing from input parameters here
        Base class processes
            * self.job_name
            * self.job_code
            * self.parallel
            * self.silent
            * self._owner_id   — unique identifier for this lock holder
            * self._acquired   — whether lock() succeeded
            * self.timeout     — lock expiry in seconds
        for you. The rest is backend-specific.
        """
        self.job_name = '.'.join([cron_class.__module__, cron_class.__name__])
        self.job_code = cron_class.code
        self.parallel = getattr(cron_class, 'ALLOW_PARALLEL_RUNS', False)
        self.silent = silent

        # Unique owner ID: host + pid + uuid suffix for uniqueness across threads
        self._owner_id = '%s:%s:%s' % (
            socket.gethostname(),
            os.getpid(),
            uuid.uuid4().hex[:8],
        )
        self._acquired = False
        self._cron_class = cron_class
        self.timeout = self._get_lock_timeout(cron_class)

    def _get_lock_timeout(self, cron_class):
        """Get lock timeout in seconds from cron class, settings, or default."""
        # Check the cron class first (per-job override).
        if hasattr(cron_class, 'DJANGO_CRON_LOCK_TIME'):
            return cron_class.DJANGO_CRON_LOCK_TIME
        # Fall back to the global Django setting, if configured.
        try:
            return settings.DJANGO_CRON_LOCK_TIME
        except AttributeError:
            return DEFAULT_LOCK_TIME

    def lock(self):
        """
        This method called to acquire lock. Typically. it will
        be called from __enter__ method.
        Return True is success,
        False if fail.
        """
        raise NotImplementedError(
            'You have to implement lock(self) method for your class'
        )

    def release(self):
        """
        This method called to release lock.
        Tipically called from __exit__ method.
        No need to return anything currently.

        Implementations MUST be safe to call when:
        - The lock has already expired (another owner may hold it now)
        - The lock was never acquired
        """
        raise NotImplementedError(
            'You have to implement release(self) method for your class'
        )

    def lock_failed_message(self):
        return "%s: lock found. Will try later." % self.job_name

    def __enter__(self):
        if not self.parallel:
            acquired = self.lock()
            if not acquired:
                self._acquired = False
                if not self.silent:
                    logger.info(
                        "%s: skipped — already locked (another instance running).",
                        self.job_name,
                    )
                raise self.LockFailedException(self.lock_failed_message())
            self._acquired = True
        return self

    def __exit__(self, type, value, traceback):
        if not self.parallel:
            if self._acquired:
                try:
                    self.release()
                except Exception as e:
                    logger.warning(
                        "Failed to release lock for %s: %s",
                        self.job_name,
                        e,
                        exc_info=True,
                    )
                finally:
                    self._acquired = False
            # If not acquired (lock failed or already released), nothing to do.
        # Return False to NOT suppress exceptions (let the caller decide).
        return False
