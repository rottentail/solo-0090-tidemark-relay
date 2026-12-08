from dataclasses import asdict
from threading import Lock
from time import monotonic_ns

from .errors import RelayError
from .leases import Leases
from .delivery_log import DeliveryLog
from .quarantine import Quarantine
from .revisions import Revisions


class Coordinator:
    def __init__(self, profile):
        self.lock = Lock()
        self.leases = Leases()
        self.log = DeliveryLog()
        self.revisions = Revisions(profile)
        self.quarantine = Quarantine()

    def admit(self, channel, seal, window):
        with self.lock:
            self.quarantine.ensure_open(seal.key)
            try:
                return self.leases.acquire(self.revisions.current, channel, seal.key, window.end - window.start)
            except RelayError as error:
                self.log.reject(error.code)
                raise

    def ensure_open(self, seal):
        with self.lock:
            try:
                self.quarantine.ensure_open(seal.key)
            except RelayError as error:
                self.log.reject(error.code)
                raise

    def progress(self, lease, amount):
        with self.lock:
            lease.sent += amount

    def finish(self, lease, outcome):
        with self.lock:
            del self.leases.active[lease.serial]
            self.log.finish(lease, outcome)

    def change(self, expected, profile=None):
        with self.lock:
            return self.revisions.change(expected, profile)

    def isolate(self, seal, reason):
        with self.lock:
            return self.quarantine.quarantine(seal.key, reason)

    def reinstate(self, seal):
        with self.lock:
            return self.quarantine.release(seal.key)

    def quarantine_view(self):
        with self.lock:
            return self.quarantine.snapshot()

    def live(self):
        with self.lock:
            return {'captured_ns': monotonic_ns(), 'current': asdict(self.revisions.current),
                    'active': [lease.snapshot() for lease in self.leases.active.values()],
                    'changes': list(reversed(self.revisions.events))}

    def deliveries(self):
        with self.lock:
            return self.log.snapshot()
