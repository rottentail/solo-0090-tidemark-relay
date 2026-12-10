from dataclasses import asdict
from threading import Lock
from time import monotonic_ns

from .errors import RelayError
from .forecast import build_preflight
from .leases import Leases
from .delivery_log import DeliveryLog
from .revisions import Revisions


class Coordinator:
    def __init__(self, profile):
        self.lock = Lock()
        self.leases = Leases()
        self.log = DeliveryLog()
        self.revisions = Revisions(profile)

    def admit(self, channel, seal, window):
        with self.lock:
            try:
                return self.leases.acquire(self.revisions.current, channel, seal.key, window.end - window.start)
            except RelayError as error:
                self.log.reject(error.code)
                raise

    def progress(self, lease, amount):
        with self.lock:
            lease.record_progress(monotonic_ns(), amount)

    def finish(self, lease, outcome):
        with self.lock:
            del self.leases.active[lease.serial]
            self.log.finish(lease, outcome)

    def change(self, expected, profile=None):
        with self.lock:
            return self.revisions.change(expected, profile)

    def preflight(self, candidates, horizon_ms, basis=None):
        with self.lock:
            return build_preflight(self.revisions.current, self.leases.active, candidates, horizon_ms, basis)

    def live(self):
        with self.lock:
            return {'captured_ns': monotonic_ns(), 'current': asdict(self.revisions.current),
                    'active': [lease.snapshot() for lease in self.leases.active.values()],
                    'changes': list(reversed(self.revisions.events))}

    def deliveries(self):
        with self.lock:
            return self.log.snapshot()
