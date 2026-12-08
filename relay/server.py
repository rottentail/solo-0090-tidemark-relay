from http.server import ThreadingHTTPServer
from threading import BoundedSemaphore

from .httpwire import Handler


class RelayServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 64

    def __init__(self, address, relay):
        self.relay = relay
        self._connections = BoundedSemaphore(48)
        super().__init__(address, Handler)

    def process_request(self, request, address):
        if not self._connections.acquire(blocking=False):
            request.settimeout(0.05)
            try:
                request.sendall(b'HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n')
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self._connections.release()
            raise

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self._connections.release()
