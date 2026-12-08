import json
import mimetypes
from http.server import BaseHTTPRequestHandler
from pathlib import Path

from .errors import RelayError
from .routes import route_request

ASSETS = Path(__file__).resolve().parents[1] / 'web'


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def setup(self):
        super().setup()
        self.connection.settimeout(8)

    def do_GET(self):
        self.run_route()

    def do_POST(self):
        self.run_route()

    def run_route(self):
        self.close_connection = True
        try:
            route_request(self)
        except RelayError as error:
            self.json({'error': error.code, 'detail': str(error)}, error.status)
        except OSError:
            self.close_connection = True

    def reply(self, status, kind, headers):
        self.send_response(status)
        self.send_header('Content-Type', kind)
        self.send_header('Connection', 'close')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Content-Type-Options', 'nosniff')
        for key, value in headers.items():
            self.send_header(key, value)
        self.end_headers()

    def json(self, payload, status=200):
        content = json.dumps(payload, ensure_ascii=False).encode()
        self.reply(status, 'application/json; charset=utf-8', {'Content-Length': str(len(content))})
        self.wfile.write(content)

    def body(self):
        if self.headers.get_content_type() != 'application/json':
            raise RelayError(415, 'body_type', '仅接受 application/json')
        try:
            length = int(self.headers.get('Content-Length', ''))
        except ValueError as error:
            raise RelayError(400, 'body_length', '无效的请求字节数') from error
        if not 0 < length <= 8192:
            raise RelayError(413, 'body_limit', '请求字节数超限')
        try:
            return json.loads(self.rfile.read(length))
        except (ValueError, RecursionError) as error:
            raise RelayError(400, 'body_json', '请求必须是正确的 JSON') from error

    def optional_body(self):
        try:
            length = int(self.headers.get('Content-Length', '0'))
        except ValueError as error:
            raise RelayError(400, 'body_length', '无效的请求字节数') from error
        if length == 0:
            return {}
        if length > 8192:
            raise RelayError(413, 'body_limit', '请求字节数超限')
        if self.headers.get_content_type() != 'application/json':
            raise RelayError(415, 'body_type', '仅接受 application/json')
        try:
            return json.loads(self.rfile.read(length))
        except (ValueError, RecursionError) as error:
            raise RelayError(400, 'body_json', '请求必须是正确的 JSON') from error

    def asset(self, name):
        path = ASSETS / name
        if path.parent != ASSETS or path.suffix not in {'.css', '.js', '.html'} or not path.is_file():
            raise RelayError(404, 'missing_asset', '页面资源不存在')
        content = path.read_bytes()
        self.reply(200, mimetypes.guess_type(name)[0] + '; charset=utf-8', {'Content-Length': str(len(content))})
        self.wfile.write(content)

    def log_message(self, _format, *args):
        pass
