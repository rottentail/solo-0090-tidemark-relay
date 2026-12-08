from dataclasses import dataclass

from .errors import RelayError

CHANNELS = ('beam', 'desk')

CHUNK_RANGE = (4_096, 262_144)
SLOTS_RANGE = (1, 24)
QUOTA_RANGE = (1, 24)
# 版本 1 的节奏只能表达整数毫秒，边界保持与历史策略一致。
PAUSE_MS_RANGE = (0, 100)
# 版本 2 用微秒表达同一节奏区间（100 ms == 100_000 us），不放宽、不静默舍入。
PAUSE_US_RANGE = (0, 100_000)


def _invalid(detail='策略字段或值无效'):
    return RelayError(422, 'invalid_profile', detail)


def _is_int(value):
    return type(value) is int and not isinstance(value, bool)


def _in_range(value, bounds):
    return _is_int(value) and bounds[0] <= value <= bounds[1]


def _valid_name(name):
    return isinstance(name, str) and 0 < len(name.strip()) <= 48


@dataclass(frozen=True)
class Profile:
    """规范化后的读流策略；v1/v2 文档共享同一份接单语义。

    pause_us 是内部唯一的节奏单位。pause_unit/pause_value 记录接纳文档的原始书写，
    使 /live 与回滚能逐字段回读实际发布的文档，毫秒文档不会被改写成微秒文档。
    schema 记录该实例由哪种交换格式接纳，等义比较只看语义字段，不看书写格式。
    """

    schema: int
    name: str
    chunk_bytes: int
    pause_us: int
    slots: int
    beam: int
    desk: int
    pause_unit: str = 'ms'
    pause_value: int = 0

    def quota(self, channel):
        return self.beam if channel == 'beam' else self.desk

    @property
    def pause_ms(self):
        # 仅版本 1 配置调用；版本 2 的微秒值不保证能被毫秒精确表达。
        return self.pause_us // 1_000

    @property
    def pause_seconds(self):
        return self.pause_us / 1_000_000

    def _key(self):
        return (self.name, self.chunk_bytes, self.pause_us, self.slots, self.beam, self.desk)

    def __eq__(self, other):
        return isinstance(other, Profile) and self._key() == other._key()

    def __hash__(self):
        return hash(self._key())

    def document(self):
        """按接纳时的交换格式回读，供 /live 与回滚展示实际字段。"""
        if self.schema == 1:
            return {'schema': 1, 'name': self.name, 'chunk_bytes': self.chunk_bytes,
                    'pause_ms': self.pause_ms, 'slots': self.slots, 'beam': self.beam,
                    'desk': self.desk}
        return {'schema': 2, 'name': self.name,
                'capacity': {'slots': self.slots, 'beam': self.beam, 'desk': self.desk},
                'delivery': {'chunk_bytes': self.chunk_bytes,
                             'pause': {'unit': self.pause_unit, 'value': self.pause_value}}}


def decode(data):
    if not isinstance(data, dict):
        raise _invalid()
    schema = data.get('schema')
    if schema == 1:
        return _decode_v1(data)
    if schema == 2:
        return _decode_v2(data)
    raise _invalid('策略版本不受支持')


def _decode_v1(data):
    expected = {'schema', 'name', 'chunk_bytes', 'pause_ms', 'slots', 'beam', 'desk'}
    if set(data) != expected:
        raise _invalid()
    limits = {'schema': (1, 1), 'chunk_bytes': CHUNK_RANGE, 'pause_ms': PAUSE_MS_RANGE,
              'slots': SLOTS_RANGE, 'beam': QUOTA_RANGE, 'desk': QUOTA_RANGE}
    if not all(_in_range(data[field], bounds) for field, bounds in limits.items()):
        raise _invalid()
    if not _valid_name(data['name']):
        raise _invalid()
    if not (data['beam'] <= data['slots'] and data['desk'] <= data['slots']):
        raise _invalid()
    return Profile(1, data['name'], data['chunk_bytes'], data['pause_ms'] * 1_000,
                   data['slots'], data['beam'], data['desk'], 'ms', data['pause_ms'])


def _decode_v2(data):
    expected = {'schema', 'name', 'capacity', 'delivery'}
    if set(data) != expected or _is_int(data['schema']) is False or data['schema'] != 2:
        raise _invalid()
    capacity, delivery = data['capacity'], data['delivery']
    if not isinstance(capacity, dict) or set(capacity) != {'slots', 'beam', 'desk'}:
        raise _invalid()
    if not isinstance(delivery, dict) or set(delivery) != {'chunk_bytes', 'pause'}:
        raise _invalid()
    pause = delivery['pause']
    if not isinstance(pause, dict) or set(pause) != {'unit', 'value'}:
        raise _invalid()
    if not all(_in_range(capacity[field], bounds)
               for field, bounds in (('slots', SLOTS_RANGE), ('beam', QUOTA_RANGE), ('desk', QUOTA_RANGE))):
        raise _invalid()
    if not _in_range(delivery['chunk_bytes'], CHUNK_RANGE):
        raise _invalid()
    if pause['unit'] not in ('ms', 'us') or not _is_int(pause['value']):
        raise _invalid()
    if pause['unit'] == 'ms':
        if not PAUSE_MS_RANGE[0] <= pause['value'] <= PAUSE_MS_RANGE[1]:
            raise _invalid()
        pause_us = pause['value'] * 1_000
    else:
        if not PAUSE_US_RANGE[0] <= pause['value'] <= PAUSE_US_RANGE[1]:
            raise _invalid('发送间隔超出可应用范围')
        pause_us = pause['value']
    if not _valid_name(data['name']):
        raise _invalid()
    if not (capacity['beam'] <= capacity['slots'] and capacity['desk'] <= capacity['slots']):
        raise _invalid()
    return Profile(2, data['name'], delivery['chunk_bytes'], pause_us,
                   capacity['slots'], capacity['beam'], capacity['desk'],
                   pause['unit'], pause['value'])
