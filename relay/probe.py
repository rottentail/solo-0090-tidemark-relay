import hashlib
import http.client
import json
import socket
import struct
from dataclasses import dataclass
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

    def fetch(self, key, channel='beam', window=None, read_delay=0, abandon=False, read_size=65_536):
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
            if response.status in (200, 206) and abandon:
                first = response.read(read_size)
                digest.update(first)
                received += len(first)
                socket_handle.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
                response.close()
            elif read_delay and response.status in (200, 206):
                # 直接从底层套接字按固定上限接收，确保每个读取点后客户端节流真正生效
                while data := socket_handle.recv(read_size):
                    received += len(data)
                    digest.update(data)
                    sleep(read_delay)
            else:
                while data := response.read(read_size):
                    received += len(data)
                    digest.update(data)
                    if read_delay:
                        sleep(read_delay)
            end = monotonic_ns()
            return Receipt(response.status, generation, serial, received, digest.hexdigest(),
                           round((end - start) / 1_000_000, 3), start, end,
                           response.getheader('Content-Range', ''))
        finally:
            connection.close()
