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
    profile: object
    profile_source: str
    expected: int
    admitted_ns: int
    sent: int = 0

    def snapshot(self):
        return {'serial': self.serial, 'channel': self.channel, 'key': self.key,
                'generation': self.revision.generation, 'profile': self.profile.name,
                'profile_source': self.profile_source, 'expected': self.expected,
                'admitted_ns': self.admitted_ns, 'sent': self.sent}


class Leases:
    def __init__(self):
        self.active = {}
        self.serial = 0

    def acquire(self, revision, channel, key, amount):
        if channel not in CHANNELS:
            raise RelayError(422, 'invalid_channel', '未知读流通道')
        profile, source = revision.effective(channel)
        channel_count = sum(lease.channel == channel for lease in self.active.values())
        if len(self.active) >= revision.profile.slots or channel_count >= profile.quota(channel):
            raise RelayError(429, 'channel_busy', '通道当前没有剩余接单额度')
        self.serial += 1
        lease = Lease(self.serial, channel, key, revision, profile, source, amount, monotonic_ns())
        self.active[lease.serial] = lease
        return lease
