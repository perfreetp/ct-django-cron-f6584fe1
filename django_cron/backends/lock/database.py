import logging

from django.db import IntegrityError, transaction
from django.utils import timezone

from django_cron.backends.lock.base import DjangoCronJobLock
from django_cron.models import CronJobLock

logger = logging.getLogger('django_cron')


class DatabaseLock(DjangoCronJobLock):
    """
    Locking cron jobs with database.  Good when you have no parallel run and
    want to make sure 2 jobs won't be fired at the same time — which may
    happen when job execution is longer than the job interval.

    Uses **atomic conditional UPDATE** (``UPDATE … WHERE locked = False``)
    which is safe under every isolation level and on every backend —
    including SQLite which lacks ``SELECT … FOR UPDATE``.  If two
    transactions race to acquire the same lock, only one UPDATE will affect
    a row (the other matches zero rows because the first transaction already
    set ``locked = True``).

    Also tracks *who* owns the lock and *when* it was acquired so that:
    * Only the owner can release it.
    * Stale locks (e.g. from a crashed worker) can be detected and taken
      over once ``self.timeout`` seconds have elapsed.
    """

    def lock(self):
        self._ensure_lock_row()

        # ----- Fast path: try to acquire an unlocked row atomically -----
        acquired = self._atomic_acquire()
        if acquired:
            return True

        # ----- Slow path: check if the current lock is stale -----
        return self._try_steal_stale_lock()

    def release(self):
        try:
            lock_obj = CronJobLock.objects.get(job_name=self.job_name)
        except CronJobLock.DoesNotExist:
            return

        if not lock_obj.locked:
            return

        # Only release if we own it.
        if lock_obj.acquired_by is not None and lock_obj.acquired_by != self._owner_id:
            logger.warning(
                "%s: database lock owned by %s, not us (%s) — skipping release.",
                self.job_name,
                lock_obj.acquired_by,
                self._owner_id,
            )
            return

        CronJobLock.objects.filter(
            job_name=self.job_name,
            locked=True,
            # Only clear our own lock; if another owner grabbed it in the
            # tiny window between the check above and this UPDATE we must
            # not touch it.
            acquired_by=self._owner_id,
        ).update(locked=False, locked_at=None, acquired_by=None)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _ensure_lock_row(self):
        """Create the ``CronJobLock`` row if it does not exist yet."""
        try:
            CronJobLock.objects.get_or_create(job_name=self.job_name)
        except IntegrityError:
            # Concurrent create — the other transaction won the race.
            pass

    def _atomic_acquire(self):
        """
        Try ``UPDATE cronjob_lock SET locked=1 WHERE job_name=X AND locked=0``.

        Returns True if exactly one row was affected (we got the lock).
        """
        now = timezone.now()
        rows = CronJobLock.objects.filter(
            job_name=self.job_name,
            locked=False,
        ).update(
            locked=True,
            locked_at=now,
            acquired_by=self._owner_id,
        )
        return rows == 1

    def _try_steal_stale_lock(self):
        """
        If the existing lock is older than ``self.timeout``, take it over
        with an atomic conditional UPDATE.
        """
        try:
            lock_obj = CronJobLock.objects.get(job_name=self.job_name)
        except CronJobLock.DoesNotExist:
            return False

        if not lock_obj.locked:
            # Became unlocked between our acquire attempt and now — race for it.
            return self._atomic_acquire()

        if lock_obj.locked_at is None:
            # Legacy lock row without a timestamp — can't determine age.
            return False

        age = (timezone.now() - lock_obj.locked_at).total_seconds()
        if age <= self.timeout:
            return False

        logger.warning(
            "%s: breaking stale database lock (age=%.0fs, timeout=%ds, owner=%s).",
            self.job_name,
            age,
            self.timeout,
            lock_obj.acquired_by,
        )

        now = timezone.now()
        # Atomically update only if the lock is still held by the same stale owner.
        rows = CronJobLock.objects.filter(
            job_name=self.job_name,
            locked=True,
            acquired_by=lock_obj.acquired_by,
        ).update(
            locked_at=now,
            acquired_by=self._owner_id,
        )
        return rows == 1
