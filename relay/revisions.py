from collections import deque
from dataclasses import dataclass
from time import monotonic_ns

from .errors import RelayError


@dataclass(frozen=True)
class Revision:
    generation: int
    profile: object


class Revisions:
    """Mutated under the relay coordinator lock."""

    def __init__(self, initial):
        self.current = Revision(1, initial)
        self.previous = None
        self.events = deque(maxlen=24)

    def change(self, expected, profile=None):
        if type(expected) is not int or expected != self.current.generation:
            raise RelayError(409, 'revision_conflict', '当前策略代次已变化')
        rollback = profile is None
        if rollback:
            if self.previous is None:
                raise RelayError(409, 'no_predecessor', '没有已生效的上一份策略')
            profile = self.previous.profile
        if profile != self.current.profile:
            self.previous = self.current
            self.current = Revision(self.current.generation + 1, profile)
            self.events.append({'from': self.previous.generation, 'to': self.current.generation,
                                'at_ns': monotonic_ns(), 'action': 'rollback' if rollback else 'apply'})
        return self.snapshot()

    def snapshot(self):
        # profile 按接纳时的交换格式回显，回滚恢复的是上一份实际使用的文档。
        return {'generation': self.current.generation, 'profile': self.current.profile.document()}
