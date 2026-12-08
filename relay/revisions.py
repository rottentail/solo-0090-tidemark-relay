from collections import deque
from dataclasses import asdict, dataclass
from time import monotonic_ns

from .errors import RelayError
from .profile import CHANNELS


@dataclass(frozen=True)
class Trial:
    channel: str
    profile: object


@dataclass(frozen=True)
class Revision:
    generation: int
    profile: object
    trial: object = None

    def effective(self, channel):
        if self.trial is not None and self.trial.channel == channel:
            return self.trial.profile, 'trial'
        return self.profile, 'global'


class Revisions:
    """Mutated under the relay coordinator lock."""

    def __init__(self, initial):
        self.current = Revision(1, initial)
        self.previous = None
        self.events = deque(maxlen=24)

    def change(self, expected, profile=None, channel=None):
        if type(expected) is not int or expected != self.current.generation:
            raise RelayError(409, 'revision_conflict', '当前策略代次已变化')
        if channel is not None:
            return self._trial(channel, profile)
        rollback = profile is None
        if rollback:
            if self.previous is None:
                raise RelayError(409, 'no_predecessor', '没有已生效的上一份策略')
            profile = self.previous
        if profile != self.current.profile:
            self._advance(profile, self.current.trial, 'rollback' if rollback else 'apply')
        return asdict(self.current)

    def _trial(self, channel, profile):
        if channel not in CHANNELS:
            raise RelayError(422, 'invalid_channel', '未知读流通道')
        if profile is None:
            if self.current.trial is None or self.current.trial.channel != channel:
                raise RelayError(409, 'no_trial', '该通道没有进行中的试行')
            self._advance(self.current.profile, None, 'trial_rollback', channel)
            return asdict(self.current)
        wanted = Trial(channel, profile)
        if self.current.trial == wanted:
            return asdict(self.current)
        if self.current.trial is not None:
            raise RelayError(409, 'trial_active', '已有进行中的分通道试行')
        self._advance(self.current.profile, wanted, 'trial_apply', channel)
        return asdict(self.current)

    def _advance(self, profile, trial, action, channel=None):
        if profile != self.current.profile:
            self.previous = self.current.profile
        event = {'from': self.current.generation, 'to': self.current.generation + 1,
                 'at_ns': monotonic_ns(), 'action': action}
        if channel is not None:
            event['channel'] = channel
        self.current = Revision(self.current.generation + 1, profile, trial)
        self.events.append(event)
