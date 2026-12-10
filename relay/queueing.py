"""Bounded FIFO waiting seat for order admission.

When the global slot ceiling or a channel quota is saturated, an incoming read
request parks here instead of receiving an immediate 429.  The Coordinator
re-checks capacity against the *current* policy revision whenever a lease
finishes or a policy is published, so a quota expansion admits waiters under
the new generation without restarting the process.

All state here is mutated while holding the Coordinator condition lock.
"""

from collections import deque
from dataclasses import dataclass
from time import monotonic_ns


@dataclass
class Waiter:
    wid: int
    channel: str
    key: str
    expected: int
    tag: str | None
    enqueued_ns: int

    def snapshot(self, position):
        return {'wid': self.wid, 'position': position, 'channel': self.channel,
                'key': self.key, 'expected': self.expected, 'tag': self.tag,
                'enqueued_ns': self.enqueued_ns}


class AdmissionQueue:
    def __init__(self, event_limit=256):
        self.waiters = {}
        self.order = deque()
        self.next_wid = 0
        self.events = deque(maxlen=event_limit)
        self.totals = {'enqueued': 0, 'admitted': 0, 'timeout': 0, 'disconnect': 0}

    def add(self, channel, key, expected, tag):
        self.next_wid += 1
        waiter = Waiter(self.next_wid, channel, key, expected, tag, monotonic_ns())
        self.waiters[waiter.wid] = waiter
        self.order.append(waiter.wid)
        self.totals['enqueued'] += 1
        self.events.append({'at_ns': monotonic_ns(), 'kind': 'enqueue', 'wid': waiter.wid,
                            'channel': channel, 'key': key, 'expected': expected, 'tag': tag})
        return waiter

    def remove(self, wid):
        waiter = self.waiters.pop(wid, None)
        if waiter is not None:
            try:
                self.order.remove(wid)
            except ValueError:
                pass
        return waiter

    def record(self, kind, waiter, **extra):
        self.totals[kind] = self.totals.get(kind, 0) + 1
        self.events.append({'at_ns': monotonic_ns(), 'kind': kind, 'wid': waiter.wid,
                            'channel': waiter.channel, 'key': waiter.key,
                            'expected': waiter.expected, 'tag': waiter.tag, **extra})

    def snapshot(self):
        return [self.waiters[wid].snapshot(position)
                for position, wid in enumerate(self.order) if wid in self.waiters]

    def events_newest_first(self):
        return list(reversed(self.events))
