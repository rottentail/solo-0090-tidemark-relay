"""跨连接续传凭证。

一次“整片交付”在响应头获得不可猜测的续传凭证（``X-Tide-Resume-Ticket``）。
凭证把后续的新连接绑定到同一份封存身份 ``(key, size, sha256)`` 与最初的
正式交付序号；它不绑定策略代次；断线期间值班员原地切换策略不会使凭证
失效，续传接单时仍按当时的当前代次固定租约。

凭证在服务进程内存活（进程重启后由启动选定的策略与归档重新开始）。
重复提交同一凭证只增加尝试记录，字节窗口本身天然幂等：每次续传都是
独立连接、独立租约与独立的归档读取归因。
"""

from collections import OrderedDict, deque
from dataclasses import dataclass, field
from secrets import token_hex
from threading import Lock
from time import monotonic_ns

TICKET_PREFIX = 'tmr_'
MAX_TICKETS = 256
MAX_ATTEMPTS_PER_TICKET = 16


@dataclass(frozen=True)
class ResumeAttempt:
    serial: int
    offset: int
    at_ns: int


@dataclass
class ResumeTicket:
    token: str
    key: str
    size: int
    sha256: str
    origin_serial: int
    origin_generation: int
    created_ns: int
    attempt_count: int = 0
    attempts: deque = field(default_factory=lambda: deque(maxlen=MAX_ATTEMPTS_PER_TICKET))

    def public(self):
        return {
            'ticket': self.token,
            'key': self.key,
            'size': self.size,
            'sha256': self.sha256,
            'origin_serial': self.origin_serial,
            'origin_generation': self.origin_generation,
            'created_ns': self.created_ns,
            'attempt_count': self.attempt_count,
            'attempts': [{'serial': item.serial, 'offset': item.offset, 'at_ns': item.at_ns}
                         for item in self.attempts],
        }


class ResumeRegistry:
    """续传凭证与尝试记录；所有方法在协调锁之外使用自身锁。"""

    def __init__(self, max_tickets=MAX_TICKETS):
        self._lock = Lock()
        self._tickets: 'OrderedDict[str, ResumeTicket]' = OrderedDict()
        self.max_tickets = max_tickets

    def issue(self, seal, lease):
        ticket = ResumeTicket(
            token=TICKET_PREFIX + token_hex(16),
            key=seal.key,
            size=seal.size,
            sha256=seal.sha256,
            origin_serial=lease.serial,
            origin_generation=lease.revision.generation,
            created_ns=monotonic_ns(),
        )
        with self._lock:
            self._tickets[ticket.token] = ticket
            self._tickets.move_to_end(ticket.token)
            while len(self._tickets) > self.max_tickets:
                self._tickets.popitem(last=False)
        return ticket

    def resolve(self, token):
        with self._lock:
            return self._tickets.get(token)

    def note_attempt(self, token, serial, offset):
        """记录一次通过身份核验并成功接单的续传尝试，返回累计尝试序号。"""
        with self._lock:
            ticket = self._tickets.get(token)
            if ticket is None:
                return 0
            ticket.attempt_count += 1
            ticket.attempts.append(ResumeAttempt(serial, offset, monotonic_ns()))
            return ticket.attempt_count

    def snapshot(self):
        with self._lock:
            return {'tickets': [ticket.public() for ticket in reversed(self._tickets.values())]}
