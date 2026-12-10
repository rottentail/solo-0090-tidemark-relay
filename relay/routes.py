from dataclasses import asdict
from urllib.parse import parse_qsl, urlsplit

from .errors import RelayError
from .inspect_medium import inspect
from .process import sample
from .profile import decode
from .transfer import transfer
from .verify import ROUND_LIMIT

PREFIX = '/tide/v1'


def route_request(handler):
    relay = handler.server.relay
    url = urlsplit(handler.path)
    path = url.path
    if handler.command == 'GET':
        if path == '/':
            return handler.asset('index.html')
        if path.startswith('/assets/'):
            return handler.asset(path.removeprefix('/assets/'))
        if path == f'{PREFIX}/seals':
            return handler.json([asdict(seal) for seal in relay.catalog.seals.values()])
        if path == f'{PREFIX}/live':
            return handler.json(relay.control.live())
        if path == f'{PREFIX}/deliveries':
            return handler.json(relay.control.deliveries())
        if path == f'{PREFIX}/process':
            return handler.json(sample())
        parts = path.removeprefix(PREFIX + '/seals/').split('/')
        if path.startswith(PREFIX + '/seals/'):
            seal = relay.catalog.get(parts[0])
            if len(parts) == 1:
                return handler.json(asdict(seal))
            if len(parts) == 3 and parts[1] == 'verify':
                return handler.json(relay.verify.snapshot(seal, parts[2]))
            if parts[1:] == ['bytes']:
                try:
                    pairs = parse_qsl(url.query, keep_blank_values=True, max_num_fields=3, strict_parsing=True)
                except ValueError as error:
                    raise RelayError(400, 'invalid_query', '读流查询参数有误') from error
                query = dict(pairs)
                if len(pairs) != len(query) or set(query) - {'start', 'end', 'channel'}:
                    raise RelayError(400, 'invalid_query', '读流查询参数有误')
                return transfer(relay, handler, seal, query)
    if handler.command == 'POST' and path.startswith(PREFIX + '/seals/'):
        parts = path.removeprefix(PREFIX + '/seals/').split('/')
        seal = relay.catalog.get(parts[0])
        if parts[1:] == ['inspect']:
            return handler.json(inspect(relay.catalog, seal))
        if parts[1:] == ['verify'] or (len(parts) == 3 and parts[1] == 'verify'):
            message = handler.body()
            if not isinstance(message, dict) or set(message) - {'limit'}:
                raise RelayError(422, 'invalid_verify', '核验请求结构有误')
            limit = message.get('limit', ROUND_LIMIT)
            if type(limit) is not int or limit <= 0:
                raise RelayError(422, 'invalid_verify', '每轮核验字节须为正整数')
            token = parts[2] if len(parts) == 3 else None
            return handler.json(relay.verify.advance(seal, token, min(limit, ROUND_LIMIT)))
    if handler.command == 'POST' and path in (f'{PREFIX}/apply', f'{PREFIX}/rollback'):
        message = handler.body()
        applying = path.endswith('/apply')
        expected_keys = {'expected', 'profile'} if applying else {'expected'}
        if not isinstance(message, dict) or set(message) != expected_keys:
            raise RelayError(422, 'invalid_change', '变更请求结构有误')
        profile = decode(message['profile']) if applying else None
        return handler.json(relay.control.change(message['expected'], profile))
    raise RelayError(404, 'unknown_route', '未知入口')
