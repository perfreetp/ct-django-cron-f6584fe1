import os
import socket

from django.conf import settings
from django.core.files import locks

from django_cron.backends.lock.base import DjangoCronJobLock


class FileLock(DjangoCronJobLock):
    """
    Quite a simple lock backend that uses kernel based locking
    """

    __lock_fd = None

    def lock(self):
        lock_name = self.get_lock_name()
        try:
            self.__lock_fd = open(lock_name, 'w+b')
            locks.lock(self.__lock_fd, locks.LOCK_EX | locks.LOCK_NB)
            owner_info = "{}:{}:{}\n".format(
                socket.gethostname(), os.getpid(), self.lock_token
            )
            self.__lock_fd.write(owner_info.encode())
            self.__lock_fd.flush()
        except OSError:
            if self.__lock_fd:
                try:
                    self.__lock_fd.close()
                except OSError:
                    pass
                self.__lock_fd = None
            return False
        return True

    def release(self):
        if self.__lock_fd is not None:
            try:
                locks.unlock(self.__lock_fd)
            finally:
                self.__lock_fd.close()
                self.__lock_fd = None

    def get_lock_name(self):
        default_path = '/tmp'
        path = getattr(settings, 'DJANGO_CRON_LOCKFILE_PATH', default_path)
        if not os.path.isdir(path):
            # let it die if failed, can't run further anyway
            os.makedirs(path, exist_ok=True)

        filename = self.job_name + '.lock'
        return os.path.join(path, filename)
