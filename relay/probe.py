import hashlib
import http.client
import json
import socket
import struct
from dataclasses import dataclass, field
from time import monotonic_ns, sleep
from urllib.parse import urlencode, urlsplit


@dataclass(frozen=True)
class Receipt:
    status: int
    generation: int
    serial: int
    length: int
    sha256: str
    elapsed_ms: float
    start_ns: int
    end_ns: int
    content_range: str
    resume_ticket: str = ''
    resume_attempt: int = 0
    resume_complete: bool = False
    headers: dict = field(default_factory=dict)


class Probe:
    def __init__(self, url):
        address = urlsplit(url)
        if address.scheme != 'http' or not address.hostname:
            raise ValueError('需要 HTTP 服务地址')
        self.host = address.hostname
        self.port = address.port or 80

    def request(self, path, body=None):
        connection = http.client.HTTPConnection(self.host, self.port, timeout=12)
        try:
            connection.request('GET' if body is None else 'POST', '/tide/v1' + path,
                               body=None if body is None else json.dumps(body),
                               headers={} if body is None else {'Content-Type': 'application/json'})
            response = connection.getresponse()
            content = response.read()
            return response.status, json.loads(content) if content else None
        finally:
            connection.close()

    def get(self, path):
        status, data = self.request(path)
        if status != 200:
            raise RuntimeError(f'{path}: {status} {data}')
        return data

    def _receipt_headers(self, response):
        return {key: value for key, value in response.getheaders()}

    def fetch(self, key, channel='beam', window=None, read_delay=0, abandon=False):
        fields = {'channel': channel}
        if window is not None:
            fields.update(zip(('start', 'end'), window))
        url = f'/tide/v1/seals/{key}/bytes?' + urlencode(fields)
        connection = http.client.HTTPConnection(self.host, self.port, timeout=12)
        digest = hashlib.sha256()
        received = 0
        start = monotonic_ns()
        try:
            connection.connect()
            socket_handle = connection.sock
            connection.request('GET', url)
            response = connection.getresponse()
            generation = int(response.getheader('X-Tide-Generation', '0'))
            serial = int(response.getheader('X-Tide-Stream', '0'))
            ticket = response.getheader('X-Tide-Resume-Ticket') or ''
            attempt = int(response.getheader('X-Tide-Resume-Attempt') or 0)
            complete = response.getheader('X-Tide-Resume-Complete') == '1'
            headers = self._receipt_headers(response)
            if response.status in (200, 206) and abandon:
                first = response.read(4096)
                digest.update(first)
                received += len(first)
                socket_handle.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
                response.close()
            else:
                while data := response.read(65_536):
                    received += len(data)
                    digest.update(data)
                    if read_delay:
                        sleep(read_delay)
            end = monotonic_ns()
            return Receipt(response.status, generation, serial, received, digest.hexdigest(),
                           round((end - start) / 1_000_000, 3), start, end,
                           response.getheader('Content-Range', ''),
                           resume_ticket=ticket, resume_attempt=attempt,
                           resume_complete=complete, headers=headers)
        finally:
            connection.close()

    def abort_bytes(self, key, limit=4096, channel='beam'):
        """开始一次整片交付，只保留前 ``limit`` 个实收到的字节，然后硬断链路。

        返回 (Receipt, 保留字节)。硬断使用 SO_LINGER(1,0) 触发 RST，
        与真实链路中断后服务端观察到 client_gone 的情形一致。
        """
        url = f'/tide/v1/seals/{key}/bytes?' + urlencode({'channel': channel})
        connection = http.client.HTTPConnection(self.host, self.port, timeout=12)
        start = monotonic_ns()
        try:
            connection.connect()
            socket_handle = connection.sock
            connection.request('GET', url)
            response = connection.getresponse()
            if response.status != 200:
                body = response.read()
                raise RuntimeError(f'中断演练需要 200 整片交付，实际 {response.status}: {body!r}')
            generation = int(response.getheader('X-Tide-Generation', '0'))
            serial = int(response.getheader('X-Tide-Stream', '0'))
            ticket = response.getheader('X-Tide-Resume-Ticket') or ''
            headers = self._receipt_headers(response)
            prefix = response.read(limit)
            if len(prefix) != limit:
                raise RuntimeError(f'中断前仅实收到 {len(prefix)} 字节，要求保留 {limit}')
            socket_handle.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
            response.close()
            end = monotonic_ns()
            receipt = Receipt(200, generation, serial, len(prefix),
                              hashlib.sha256(prefix).hexdigest(),
                              round((end - start) / 1_000_000, 3), start, end,
                              response.getheader('Content-Range', ''),
                              resume_ticket=ticket, headers=headers)
            return receipt, prefix
        finally:
            connection.close()

    def resume_download(self, key, ticket, offset, prefix_sha256=None, channel='beam'):
        """凭交付凭证发起跨连接续传，返回 (Receipt, 续传字节体)。

        ``offset`` 是接收端已经实收到并保留的字节数；``prefix_sha256``
        是保留前缀的摘要，供服务端独立回读核对。
        """
        fields = [('channel', channel), ('resume', ticket), ('offset', str(offset))]
        if prefix_sha256:
            fields.append(('prefix', prefix_sha256))
        url = f'/tide/v1/seals/{key}/bytes?' + urlencode(fields)
        connection = http.client.HTTPConnection(self.host, self.port, timeout=12)
        digest = hashlib.sha256()
        body_parts = []
        received = 0
        start = monotonic_ns()
        try:
            connection.connect()
            connection.request('GET', url)
            response = connection.getresponse()
            generation = int(response.getheader('X-Tide-Generation', '0'))
            serial = int(response.getheader('X-Tide-Stream', '0'))
            ticket_echo = response.getheader('X-Tide-Resume-Ticket') or ''
            attempt = int(response.getheader('X-Tide-Resume-Attempt') or 0)
            complete = response.getheader('X-Tide-Resume-Complete') == '1'
            content_range = response.getheader('Content-Range', '') or ''
            headers = self._receipt_headers(response)
            while data := response.read(65_536):
                received += len(data)
                digest.update(data)
                body_parts.append(data)
            end = monotonic_ns()
            receipt = Receipt(response.status, generation, serial, received, digest.hexdigest(),
                              round((end - start) / 1_000_000, 3), start, end, content_range,
                              resume_ticket=ticket_echo, resume_attempt=attempt,
                              resume_complete=complete, headers=headers)
            return receipt, b''.join(body_parts)
        finally:
            connection.close()
