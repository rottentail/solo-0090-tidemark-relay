from collections import deque
from dataclasses import dataclass, field
from time import monotonic_ns

from .errors import RelayError
from .profile import CHANNELS

# 保留最近若干个完整分块节奏，既足够估计释放区间，又避免长流快照膨胀。
RHYTHM_WINDOW = 32


@dataclass
class Lease:
    serial: int
    channel: str
    key: str
    revision: object
    expected: int
    admitted_ns: int
    sent: int = 0
    last_progress_ns: int = field(init=False)
    chunk_count: int = field(init=False, default=0)
    chunk_cycles_ns: deque = field(init=False, default_factory=lambda: deque(maxlen=RHYTHM_WINDOW))

    def __post_init__(self):
        self.last_progress_ns = self.admitted_ns

    def record_progress(self, now_ns, amount):
        if self.chunk_count:
            self.chunk_cycles_ns.append(now_ns - self.last_progress_ns)
        self.last_progress_ns = now_ns
        self.chunk_count += 1
        self.sent += amount

    def snapshot(self):
        return {'serial': self.serial, 'channel': self.channel, 'key': self.key,
                'generation': self.revision.generation, 'expected': self.expected,
                'admitted_ns': self.admitted_ns, 'sent': self.sent,
                'chunk_count': self.chunk_count,
                'chunk_cycles_ns': list(self.chunk_cycles_ns),
                'last_progress_ns': self.last_progress_ns}


class Leases:
    def __init__(self):
        self.active = {}
        self.serial = 0

    def acquire(self, revision, channel, key, amount):
        if channel not in CHANNELS:
            raise RelayError(422, 'invalid_channel', '未知读流通道')
        channel_count = sum(lease.channel == channel for lease in self.active.values())
        if len(self.active) >= revision.profile.slots or channel_count >= revision.profile.quota(channel):
            raise RelayError(429, 'channel_busy', '通道当前没有剩余接单额度')
        self.serial += 1
        lease = Lease(self.serial, channel, key, revision, amount, monotonic_ns())
        self.active[lease.serial] = lease
        return lease
