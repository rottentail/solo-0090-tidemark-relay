import select
import socket
from dataclasses import asdict
from threading import Condition
from time import monotonic_ns

from .delivery_log import DeliveryLog
from .errors import RelayError
from .leases import Leases
from .queueing import AdmissionQueue
from .revisions import Revisions

# Client-visible deadline is 500 ms from send; the server wait stays below it so
# the explicit timeout result (429 admission_timeout) is always back in time.
ADMISSION_WAIT_MS = 420
WAIT_POLL_S = 0.005


def peer_gone(handler):
    """Non-blocking check for a client that closed while its request was queued."""
    connection = getattr(handler, 'connection', None)
    if connection is None:
        return False
    try:
        readable = select.select([connection], [], [], 0.0)[0]
        if not readable:
            return False
        # MSG_PEEK leaves the (empty) request stream untouched; EOF -> b''.
        return connection.recv(1, socket.MSG_PEEK) == b''
    except OSError:
        return True


class Coordinator:
    def __init__(self, profile, wait_ms=ADMISSION_WAIT_MS):
        self.cond = Condition()
        self.leases = Leases()
        self.log = DeliveryLog()
        self.revisions = Revisions(profile)
        self.queue = AdmissionQueue()
        self.wait_ns = wait_ms * 1_000_000

    def admit(self, channel, seal, window, handler=None, tag=None):
        """Admit a read, parking it in the waiting seat until capacity frees.

        Admission always fixes the revision currently effective at the moment a
        lease is created.  A queued request that reaches its deadline receives an
        explicit admission_timeout; a client that disconnects while queued is
        removed without ever consuming a serial or quota slot.  ``handler`` is
        optional so the original ``admit(channel, seal, window)`` call shape
        keeps working (disconnect detection is simply skipped without it).
        """
        self.leases.validate_channel(channel)
        amount = window.end - window.start
        deadline = monotonic_ns() + self.wait_ns
        waiter = None
        with self.cond:
            while True:
                if peer_gone(handler):
                    if waiter is not None:
                        self.queue.record('disconnect', waiter)
                        self.queue.remove(waiter.wid)
                        self.log.reject('queued_disconnect')
                    raise RelayError(499, 'client_disconnected', '等待接单期间客户端已断开')
                revision = self.revisions.current
                if self.leases.fits(revision.profile, channel):
                    lease = self.leases.create(revision, channel, seal.key, amount, tag)
                    if waiter is not None:
                        waited_ms = round((monotonic_ns() - waiter.enqueued_ns) / 1_000_000, 3)
                        self.queue.record('admitted', waiter, serial=lease.serial,
                                         generation=lease.revision.generation, wait_ms=waited_ms)
                        self.queue.remove(waiter.wid)
                    return lease
                if waiter is None:
                    waiter = self.queue.add(channel, seal.key, amount, tag)
                remaining_ns = deadline - monotonic_ns()
                if remaining_ns <= 0:
                    waited_ms = round((monotonic_ns() - waiter.enqueued_ns) / 1_000_000, 3)
                    budget_ms = self.wait_ns // 1_000_000
                    self.queue.record('timeout', waiter, wait_ms=waited_ms, budget_ms=budget_ms)
                    self.queue.remove(waiter.wid)
                    self.log.reject('admission_timeout')
                    raise RelayError(429, 'admission_timeout',
                                     '接单等待已达截止时间，通道额度仍未释放',
                                     extra={'wait_ms': waited_ms, 'budget_ms': budget_ms})
                self.cond.wait(min(WAIT_POLL_S, remaining_ns / 1_000_000))

    def progress(self, lease, amount):
        with self.cond:
            lease.sent += amount

    def finish(self, lease, outcome):
        with self.cond:
            self.leases.active.pop(lease.serial, None)
            self.log.finish(lease, outcome)
            # A released slot may admit one or more waiting requests.
            self.cond.notify_all()

    def change(self, expected, profile=None):
        with self.cond:
            result = self.revisions.change(expected, profile)
            # The new revision's quotas apply to every waiter re-checking now.
            self.cond.notify_all()
            return result

    def live(self):
        with self.cond:
            return {'captured_ns': monotonic_ns(), 'current': asdict(self.revisions.current),
                    'active': [lease.snapshot() for lease in self.leases.active.values()],
                    'waiting': self.queue.snapshot(),
                    'queue_totals': dict(self.queue.totals),
                    'queue_events': self.queue.events_newest_first(),
                    'changes': list(reversed(self.revisions.events))}

    def deliveries(self):
        with self.cond:
            return self.log.snapshot()
