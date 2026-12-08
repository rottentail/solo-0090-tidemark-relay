from dataclasses import asdict
from threading import Lock
from time import monotonic_ns

from .errors import RelayError
from .leases import Leases
from .delivery_log import DeliveryLog
from .resume import ResumeRegistry
from .revisions import Revisions


class Coordinator:
    def __init__(self, profile):
        self.lock = Lock()
        self.leases = Leases()
        self.log = DeliveryLog()
        self.revisions = Revisions(profile)
        self.resumes = ResumeRegistry()

    def admit(self, channel, seal, window):
        with self.lock:
            try:
                return self.leases.acquire(self.revisions.current, channel, seal.key, window.end - window.start)
            except RelayError as error:
                self.log.reject(error.code)
                raise

    def progress(self, lease, amount):
        with self.lock:
            lease.sent += amount

    def account_archive(self, lease, amount):
        """本租约请求实际从归档文件读入的字节与读取次数（请求级归因口径）。"""
        with self.lock:
            lease.archive_read += amount
            lease.archive_calls += 1

    def deny(self, code):
        with self.lock:
            self.log.reject(code)

    def finish(self, lease, outcome):
        with self.lock:
            del self.leases.active[lease.serial]
            self.log.finish(lease, outcome)

    def change(self, expected, profile=None):
        with self.lock:
            return self.revisions.change(expected, profile)

    def live(self):
        with self.lock:
            return {'captured_ns': monotonic_ns(), 'current': asdict(self.revisions.current),
                    'active': [lease.snapshot() for lease in self.leases.active.values()],
                    'changes': list(reversed(self.revisions.events))}

    def deliveries(self):
        with self.lock:
            return self.log.snapshot()

    def resume_catalog(self):
        with self.lock:
            return self.resumes.snapshot()
