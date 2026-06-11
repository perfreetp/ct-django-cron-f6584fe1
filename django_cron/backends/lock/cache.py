import logging
import time
from datetime import datetime, timezone as tz_utc

from django.conf import settings
from django.core.cache import caches
from django.utils import timezone

from django_cron.backends.lock.base import DjangoCronJobLock

logger = logging.getLogger('django_cron')


class CacheLock(DjangoCronJobLock):
    """
    One of simplest lock backends, uses django cache to
    prevent parallel runs of commands.

    Uses atomic ``cache.add()`` (equivalent to SETNX for Redis) so two
    concurrent acquirers cannot both succeed.  The cached value is a dict
    ``{owner_id, locked_at}`` so that:
    * On release, only the current owner can delete the key — this prevents
      clearing a lock that another worker just acquired after our TTL expired.
    * Expired / stale locks (e.g. from a crashed worker whose TTL hasn't
      expired yet) can be detected and taken over.
    """

    DEFAULT_LOCK_TIME = 24 * 60 * 60  # 24 hours

    def __init__(self, cron_class, *args, **kwargs):
        super().__init__(cron_class, *args, **kwargs)

        self.cache = self.get_cache_by_name()
        self.lock_name = self.get_lock_name()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def lock(self):
        """
        Attempt to acquire the lock atomically via ``cache.add()``.

        If the key already exists we check whether it is stale (older than
        ``self.timeout``).  Stale locks are broken and re-acquired so that a
        crashed worker does not block the job forever.
        """
        lock_value = self._make_lock_value()

        # Fast path — atomic set-if-not-exists.
        if self.cache.add(self.lock_name, lock_value, self.timeout):
            return True

        # Key already exists.  Check for staleness.
        if self._try_steal_stale_lock(lock_value):
            return True

        return False

    def release(self):
        """
        Release the lock, but only if we still own it.

        This avoids the dangerous case where our lock expired, another
        worker acquired a fresh lock, and we blindly delete *their* lock.
        """
        current = self.cache.get(self.lock_name)
        if current is None:
            # Already gone (expired or released) — nothing to do.
            return

        owner_id = self._extract_owner(current)
        if owner_id == self._owner_id:
            self.cache.delete(self.lock_name)
        else:
            logger.warning(
                "%s: lock no longer owned by us (owner=%s, us=%s) — skipping release.",
                self.job_name,
                owner_id,
                self._owner_id,
            )

    def lock_failed_message(self):
        started = self.get_running_lock_date()
        msgs = [
            "%s: lock has been found. Other cron started at %s"
            % (self.job_name, started),
            "Current timeout for job %s is %s seconds (cache key name is '%s')."
            % (self.job_name, self.timeout, self.lock_name),
        ]
        return msgs

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _make_lock_value(self):
        """Return the value to store in the cache for this lock."""
        return {
            'owner_id': self._owner_id,
            'locked_at': time.time(),
        }

    @staticmethod
    def _extract_owner(value):
        """Extract owner_id from a cache value (handles legacy datetimes)."""
        if isinstance(value, dict):
            return value.get('owner_id')
        # Legacy format: the value was just a datetime object.
        return None

    @staticmethod
    def _extract_locked_at(value):
        """Extract the lock timestamp from a cache value."""
        if isinstance(value, dict):
            return value.get('locked_at')
        # Legacy format — treat as "just locked" so we don't break it.
        return time.time()

    def _try_steal_stale_lock(self, new_value):
        """
        If the existing lock is older than ``self.timeout`` seconds,
        delete it and try to re-acquire atomically.

        Returns True if we successfully acquired the stolen lock.
        """
        existing = self.cache.get(self.lock_name)
        if existing is None:
            # Disappeared between our add() and this get() — race to grab it.
            return self.cache.add(self.lock_name, new_value, self.timeout)

        locked_at = self._extract_locked_at(existing)
        age = time.time() - locked_at
        if age > self.timeout:
            logger.warning(
                "%s: breaking stale lock (age=%.0fs, timeout=%ds, owner=%s).",
                self.job_name,
                age,
                self.timeout,
                self._extract_owner(existing),
            )
            self.cache.delete(self.lock_name)
            return self.cache.add(self.lock_name, new_value, self.timeout)

        return False

    # ------------------------------------------------------------------
    # Backward-compatible helpers
    # ------------------------------------------------------------------

    def get_cache_by_name(self):
        """
        Gets a specified cache (or the ``default`` cache if CRON_CACHE is not set)
        """
        default_cache = "default"
        cache_name = getattr(settings, "DJANGO_CRON_CACHE", default_cache)

        # Allow the possible InvalidCacheBackendError to happen here
        # instead of allowing unexpected parallel runs of cron jobs
        return caches[cache_name]

    def get_lock_name(self):
        return self.job_name

    def get_cache_timeout(self, cron_class):
        """Backward-compatible accessor — returns ``self.timeout``."""
        return self.timeout

    def get_running_lock_date(self):
        value = self.cache.get(self.lock_name)
        if value is None:
            return None

        # New format: dict with locked_at (unix timestamp)
        if isinstance(value, dict):
            ts = value.get('locked_at')
            if ts is not None:
                return datetime.fromtimestamp(ts, tz=tz_utc.utc)
            return None

        # Legacy format: a datetime object
        date = value
        if date and not timezone.is_aware(date):
            tz = timezone.get_current_timezone()
            date = timezone.make_aware(date, tz)
        return date
