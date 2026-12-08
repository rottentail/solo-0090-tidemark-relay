from collections import deque
from time import monotonic_ns

from .errors import RelayError

OPEN = 'open'
QUARANTINED = 'quarantined'


class Quarantine:
    """片段级接单开关，只在协调者锁内变更。

    隔离只影响此后的新接单；已经取得租约的在途读流不在此登记，
    因此继续按接单瞬间的代次与额度完整交付。
    """

    def __init__(self):
        self.states = {}
        self.events = deque(maxlen=24)

    def is_open(self, key):
        return self.states.get(key, OPEN) == OPEN

    def ensure_open(self, key):
        if not self.is_open(key):
            raise RelayError(423, 'seal_quarantined', '该封存片段已停止接单，正在复核')

    def quarantine(self, key, reason):
        if self.states.get(key) == QUARANTINED:
            return self._snapshot(key)
        self.states[key] = QUARANTINED
        self.events.append({'key': key, 'action': 'quarantine', 'state': QUARANTINED,
                            'reason': reason, 'at_ns': monotonic_ns()})
        return self._snapshot(key)

    def release(self, key):
        if self.states.get(key) != QUARANTINED:
            raise RelayError(409, 'not_quarantined', '该封存片段并未处于隔离状态')
        self.states[key] = OPEN
        self.events.append({'key': key, 'action': 'release', 'state': OPEN,
                            'reason': None, 'at_ns': monotonic_ns()})
        return self._snapshot(key)

    def _snapshot(self, key):
        return {'key': key, 'state': self.states.get(key, OPEN),
                'at_ns': self.events[-1]['at_ns']}

    def snapshot(self):
        return {'quarantined': sorted(key for key, state in self.states.items()
                                      if state == QUARANTINED),
                'events': list(reversed(self.events))}
