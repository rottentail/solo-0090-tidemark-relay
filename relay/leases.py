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
    tag: str | None = None

    def snapshot(self):
        return {'serial': self.serial, 'channel': self.channel, 'key': self.key,
                'generation': self.revision.generation, 'expected': self.expected,
                'admitted_ns': self.admitted_ns, 'sent': self.sent, 'tag': self.tag}


class Leases:
    """Active leases and the monotonic order-acceptance serial."""

    def __init__(self):
        self.active = {}
        self.serial = 0

    @staticmethod
    def validate_channel(channel):
        if channel not in CHANNELS:
            raise RelayError(422, 'invalid_channel', '未知读流通道')

    def fits(self, profile, channel):
        """True when both the global slot ceiling and the channel quota have room."""
        channel_count = sum(lease.channel == channel for lease in self.active.values())
        return (len(self.active) < profile.slots
                and channel_count < profile.quota(channel))

    def create(self, revision, channel, key, amount, tag=None):
        self.serial += 1
        lease = Lease(self.serial, channel, key, revision, amount, monotonic_ns(), tag=tag)
        self.active[lease.serial] = lease
        return lease

    def acquire(self, revision, channel, key, amount):
        """Immediate admission (kept for callers that never wait)."""
        self.validate_channel(channel)
        if not self.fits(revision.profile, channel):
            raise RelayError(429, 'channel_busy', '通道当前没有剩余接单额度')
        return self.create(revision, channel, key, amount)
