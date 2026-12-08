from dataclasses import dataclass
from time import monotonic_ns

from .errors import RelayError
from .profile import CHANNELS


@dataclass
class Lease:
    serial: int
    channel: str
    key: str
    revision: object
    expected: int
    admitted_ns: int
    sent: int = 0
    archive_read: int = 0
    archive_calls: int = 0
    resume_token: str | None = None
    resume_offset: int | None = None

    def snapshot(self):
        return {'serial': self.serial, 'channel': self.channel, 'key': self.key,
                'generation': self.revision.generation, 'expected': self.expected,
                'admitted_ns': self.admitted_ns, 'sent': self.sent,
                'archive_read': self.archive_read, 'archive_calls': self.archive_calls,
                'resume': self.resume_token, 'resume_offset': self.resume_offset}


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
