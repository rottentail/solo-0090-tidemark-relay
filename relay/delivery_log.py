from collections import Counter, deque
from time import monotonic_ns


class DeliveryLog:
    def __init__(self):
        self.records = deque(maxlen=256)
        self.outcomes = Counter()

    def finish(self, lease, result):
        now = monotonic_ns()
        self.records.append({**lease.snapshot(), 'result': result, 'finished_ns': now,
                             'elapsed_ms': round((now - lease.admitted_ns) / 1_000_000, 3)})
        self.outcomes[result] += 1

    def reject(self, code):
        self.outcomes[code] += 1

    def snapshot(self):
        return {'totals': dict(self.outcomes), 'recent': list(reversed(self.records))}
