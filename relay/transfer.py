import hashlib
from dataclasses import dataclass
from time import sleep

from .errors import RelayError
from .medium import open_seal
from .window import Window, select_window


@dataclass
class ReadMeter:
    """单个 HTTP 请求自己的归档读取口径，不与同进程其他读流混淆。"""

    bytes_read: int = 0
    calls: int = 0

    def count(self, block):
        if block:
            self.bytes_read += len(block)
            self.calls += 1


RESUME_PARAM_KEYS = {'resume', 'ticket', 'offset', 'have', 'prefix', 'prefix_sha256'}
TICKET_HEADER = 'X-Tide-Resume-Ticket'
PREFIX_HEADER = 'X-Tide-Prefix-Sha256'


def resume_requested(handler, query):
    return bool(query.get('resume') or query.get('ticket')
                or any(key in query for key in ('offset', 'have', 'prefix', 'prefix_sha256'))
                or handler.headers.get(TICKET_HEADER))


def _parse_resume(handler, query, total):
    token = query.get('resume') or query.get('ticket') or handler.headers.get(TICKET_HEADER)
    if not isinstance(token, str) or not token or len(token) > 128 or any(ch.isspace() for ch in token):
        raise RelayError(400, 'invalid_resume', '续传缺少有效的交付凭证')
    offset_text = query.get('offset', query.get('have', query.get('start', '0')))
    if not isinstance(offset_text, str) or not (offset_text.isascii() and offset_text.isdecimal()
                                                and len(offset_text) <= 19):
        raise RelayError(400, 'invalid_resume_offset', '实际已收偏移必须是非负整数')
    offset = int(offset_text)
    if offset > total:
        raise RelayError(416, 'resume_offset_out_of_range',
                         f'实际已收偏移 {offset} 越过封存长度 {total}')
    prefix = query.get('prefix') or query.get('prefix_sha256') or handler.headers.get(PREFIX_HEADER)
    if prefix is not None:
        if not isinstance(prefix, str) or len(prefix) != 64:
            raise RelayError(400, 'invalid_prefix_digest', '前缀摘要必须是 64 位十六进制 SHA-256')
        try:
            bytes.fromhex(prefix)
        except ValueError as error:
            raise RelayError(400, 'invalid_prefix_digest', '前缀摘要不是合法十六进制') from error
        prefix = prefix.lower()
    if 'end' in query:
        raise RelayError(400, 'invalid_query', '凭证续传固定交付到封存末尾，不接受 end 参数')
    channel = query.get('channel', 'beam')
    return token, offset, prefix, channel


def transfer(relay, handler, seal, query):
    if resume_requested(handler, query):
        return resume_transfer(relay, handler, seal, query)

    window = select_window(query, seal.size)
    channel = query.get('channel', 'beam')
    with open_seal(relay.catalog, seal) as medium:
        medium.seek(window.start)
        lease = relay.control.admit(channel, seal, window)
        ticket = relay.control.resumes.issue(seal, lease) if not window.partial else None
        if ticket is not None:
            lease.resume_token = ticket.token
        profile = lease.revision.profile
        meter = ReadMeter()
        outcome = 'io_error'
        try:
            headers = {**window.headers(), 'X-Tide-Generation': str(lease.revision.generation),
                       'X-Tide-Stream': str(lease.serial), 'ETag': f'"{seal.sha256}"'}
            if ticket is not None:
                headers['X-Tide-Resume-Ticket'] = ticket.token
            handler.reply(206 if window.partial else 200, 'application/octet-stream', headers)
            remaining = lease.expected
            while remaining:
                try:
                    block = medium.read(min(profile.chunk_bytes, remaining))
                except OSError:
                    break
                if not block:
                    break
                meter.count(block)
                relay.control.account_archive(lease, len(block))
                handler.wfile.write(block)
                relay.control.progress(lease, len(block))
                remaining -= len(block)
                if remaining and profile.pause_ms:
                    sleep(profile.pause_ms / 1000)
            if not remaining:
                outcome = 'complete'
        except OSError:
            outcome = 'client_gone'
        finally:
            relay.control.finish(lease, outcome)


def _verify_prefix(control, medium, lease, offset, expected_digest, meter):
    """独立回读封存前缀，核对客户端声明的“实收到字节”摘要。"""
    digest = hashlib.sha256()
    consumed = 0
    chunk = lease.revision.profile.chunk_bytes
    medium.seek(0)
    while consumed < offset:
        try:
            block = medium.read(min(chunk, offset - consumed))
        except OSError as error:
            raise RelayError(409, 'medium_read', '前缀核验读取失败') from error
        if not block:
            break
        meter.count(block)
        control.account_archive(lease, len(block))
        digest.update(block)
        consumed += len(block)
    return consumed == offset and digest.hexdigest() == expected_digest


def resume_transfer(relay, handler, seal, query):
    try:
        token, offset, prefix_digest, channel = _parse_resume(handler, query, seal.size)
    except RelayError as error:
        relay.control.deny(error.code)
        raise

    ticket = relay.control.resumes.resolve(token)
    if ticket is None:
        relay.control.deny('resume_ticket_unknown')
        raise RelayError(401, 'resume_ticket_unknown', '续传凭证不存在或已随服务进程状态失效')
    if ticket.key != seal.key or ticket.size != seal.size or ticket.sha256 != seal.sha256:
        relay.control.deny('resume_seal_mismatch')
        raise RelayError(409, 'resume_seal_mismatch',
                         '续传凭证绑定的封存身份与当前片段不一致；同长异片不得复接')

    window = Window(offset, seal.size, seal.size, offset > 0)
    with open_seal(relay.catalog, seal) as medium:
        lease = relay.control.admit(channel, seal, window)
        lease.resume_token = ticket.token
        lease.resume_offset = offset
        attempt = relay.control.resumes.note_attempt(ticket.token, lease.serial, offset)
        profile = lease.revision.profile
        meter = ReadMeter()
        outcome = 'io_error'
        try:
            prefix_state = 'absent'
            if prefix_digest is not None:
                if not _verify_prefix(relay.control, medium, lease, offset, prefix_digest, meter):
                    outcome = 'resume_prefix_mismatch'
                    raise RelayError(409, 'resume_prefix_mismatch',
                                     '接收端保留字节的摘要与同一封存对象的前缀不符')
                prefix_state = 'verified'

            headers = {
                'X-Tide-Generation': str(lease.revision.generation),
                'X-Tide-Stream': str(lease.serial),
                'ETag': f'"{seal.sha256}"',
                'X-Tide-Resume-Ticket': ticket.token,
                'X-Tide-Resume-Attempt': str(attempt),
                'X-Tide-Resume-Offset': str(offset),
                'X-Tide-Resume-Prefix': prefix_state,
            }

            if offset == seal.size:
                # 客户端按实际偏移已持有整片：给出可核验的完成证明，零字节续传。
                headers.update({'Content-Length': '0',
                                'X-Tide-Resume-Complete': '1',
                                'X-Tide-Seal-Sha256': seal.sha256})
                handler.reply(200, 'application/octet-stream', headers)
                outcome = 'complete'
                return

            medium.seek(offset)
            headers.update(window.headers())
            handler.reply(206, 'application/octet-stream', headers)
            remaining = window.end - window.start
            while remaining:
                try:
                    block = medium.read(min(profile.chunk_bytes, remaining))
                except OSError:
                    break
                if not block:
                    break
                meter.count(block)
                relay.control.account_archive(lease, len(block))
                handler.wfile.write(block)
                relay.control.progress(lease, len(block))
                remaining -= len(block)
                if remaining and profile.pause_ms:
                    sleep(profile.pause_ms / 1000)
            if not remaining:
                outcome = 'complete'
        except RelayError:
            raise
        except OSError:
            outcome = 'client_gone'
        finally:
            relay.control.finish(lease, outcome)
