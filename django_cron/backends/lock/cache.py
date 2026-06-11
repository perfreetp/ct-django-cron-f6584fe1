from django.conf import settings
from django.core.cache import caches
from django.utils import timezone

from django_cron.backends.lock.base import DjangoCronJobLock


class CacheLock(DjangoCronJobLock):
    """
    One of simplest lock backends, uses django cache to
    prevent parallel runs of commands.
    """

    DEFAULT_LOCK_TIME = 24 * 60 * 60  # 24 hours

    def __init__(self, cron_class, *args, **kwargs):
        super().__init__(cron_class, *args, **kwargs)

        self.cache = self.get_cache_by_name()
        self.lock_name = self.get_lock_name()
        self.timeout = self.get_cache_timeout(cron_class)

    def lock(self):
        """
        Atomically acquire the lock using cache.add().
        cache.add() only sets the value if the key does not already exist,
        preventing the race condition of separate get+set calls.
        """
        lock_value = {
            'token': self.lock_token,
            'locked_at': timezone.now().isoformat(),
        }
        return self.cache.add(self.lock_name, lock_value, self.timeout)

    def release(self):
        existing = self.cache.get(self.lock_name)
        if existing and isinstance(existing, dict) and existing.get('token') == self.lock_token:
            self.cache.delete(self.lock_name)

    def lock_failed_message(self):
        started = self.get_running_lock_date()
        msgs = [
            "%s: lock has been found. Other cron started at %s"
            % (self.job_name, started),
            "Current timeout for job %s is %s seconds (cache key name is '%s')."
            % (self.job_name, self.timeout, self.lock_name),
        ]
        return msgs

    def get_cache_by_name(self):
        """
        Gets a specified cache (or the `default` cache if CRON_CACHE is not set)
        """
        default_cache = "default"
        cache_name = getattr(settings, "DJANGO_CRON_CACHE", default_cache)

        # Allow the possible InvalidCacheBackendError to happen here
        # instead of allowing unexpected parallel runs of cron jobs
        return caches[cache_name]

    def get_lock_name(self):
        return self.job_name

    def get_cache_timeout(self, cron_class):
        try:
            timeout = getattr(
                cron_class, 'DJANGO_CRON_LOCK_TIME', settings.DJANGO_CRON_LOCK_TIME
            )
        except:
            timeout = self.DEFAULT_LOCK_TIME
        return timeout

    def get_running_lock_date(self):
        data = self.cache.get(self.lock_name)
        if data and isinstance(data, dict):
            locked_at = data.get('locked_at')
            if locked_at:
                return locked_at
        if data and not isinstance(data, dict):
            date = data
            if not timezone.is_aware(date):
                tz = timezone.get_current_timezone()
                date = timezone.make_aware(date, tz)
            return date
        return None
