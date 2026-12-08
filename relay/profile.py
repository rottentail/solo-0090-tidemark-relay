from dataclasses import dataclass

from .errors import RelayError

CHANNELS = ('beam', 'desk')


@dataclass(frozen=True)
class Profile:
    schema: int
    name: str
    chunk_bytes: int
    pause_ms: int
    slots: int
    beam: int
    desk: int

    def quota(self, channel):
        return self.beam if channel == 'beam' else self.desk


def decode(data):
    expected = {'schema', 'name', 'chunk_bytes', 'pause_ms', 'slots', 'beam', 'desk'}
    limits = {'schema': (1, 1), 'chunk_bytes': (4_096, 262_144), 'pause_ms': (0, 100),
              'slots': (1, 24), 'beam': (1, 24), 'desk': (1, 24)}
    if isinstance(data, dict) and set(data) == expected:
        valid_numbers = all(type(data[field]) is int and lo <= data[field] <= hi
                            for field, (lo, hi) in limits.items())
        name = data['name']
        if valid_numbers and isinstance(name, str) and 0 < len(name.strip()) <= 48:
            if data['beam'] <= data['slots'] and data['desk'] <= data['slots']:
                return Profile(**data)
    raise RelayError(422, 'invalid_profile', '策略字段或值无效')
