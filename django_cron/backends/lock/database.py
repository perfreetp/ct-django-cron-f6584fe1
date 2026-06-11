import logging
from datetime import timedelta

from django.conf import settings
from django.db import transaction
from django.utils import timezone

from django_cron.backends.lock.base import DjangoCronJobLock
from django_cron.models import CronJobLock

logger = logging.getLogger('django_cron')

DEFAULT_LOCK_TIME = 24 * 60 * 60  # 24 hours


class DatabaseLock(DjangoCronJobLock):
    """
    Locking cron jobs with database. Uses select_for_update() for safe
    concurrent access, supports lock expiry and owner verification.
    """

    def __init__(self, cron_class, *args, **kwargs):
        super().__init__(cron_class, *args, **kwargs)
        self.timeout = self.get_lock_timeout(cron_class)

    def get_lock_timeout(self, cron_class):
        try:
            return getattr(
                cron_class, 'DJANGO_CRON_LOCK_TIME', settings.DJANGO_CRON_LOCK_TIME
            )
        except AttributeError:
            return DEFAULT_LOCK_TIME

    @transaction.atomic
    def lock(self):
        now = timezone.now()
        lock, created = CronJobLock.objects.select_for_update().get_or_create(
            job_name=self.job_name,
            defaults={
                'locked': True,
                'locked_by': self.lock_token,
                'locked_at': now,
                'expires_at': now + timedelta(seconds=self.timeout),
            }
        )
        if created:
            return True

        if lock.locked:
            if lock.expires_at and lock.expires_at < now:
                logger.warning(
                    "Expired lock for %s (held by %s since %s) — taking over",
                    self.job_name, lock.locked_by, lock.locked_at,
                )
                lock.locked_by = self.lock_token
                lock.locked_at = now
                lock.expires_at = now + timedelta(seconds=self.timeout)
                lock.save()
                return True
            return False

        lock.locked = True
        lock.locked_by = self.lock_token
        lock.locked_at = now
        lock.expires_at = now + timedelta(seconds=self.timeout)
        lock.save()
        return True

    @transaction.atomic
    def release(self):
        updated = CronJobLock.objects.filter(
            job_name=self.job_name, locked=True, locked_by=self.lock_token
        ).update(locked=False, locked_by='', locked_at=None, expires_at=None)
        if not updated:
            logger.warning(
                "Lock for %s was not released — token mismatch or already released",
                self.job_name,
            )
