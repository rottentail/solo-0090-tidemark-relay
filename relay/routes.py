import json
from dataclasses import asdict
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit

from .errors import RelayError
from .forecast import HORIZON_LIMIT_MS, MAX_CANDIDATES
from .inspect_medium import inspect
from .process import sample
from .profile import decode
from .transfer import transfer

PREFIX = '/tide/v1'
PROFILE_DIR = Path(__file__).resolve().parents[1] / 'profiles'


def list_profiles():
    rows = []
    for path in sorted(PROFILE_DIR.glob('*.json')):
        profile_obj = decode(json.loads(path.read_text(encoding='utf-8')))
        rows.append({'file': path.name, **asdict(profile_obj)})
    return rows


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
        if path == f'{PREFIX}/profiles':
            return handler.json(list_profiles())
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
            if parts[1:] == ['bytes']:
                try:
                    pairs = parse_qsl(url.query, keep_blank_values=True, max_num_fields=3, strict_parsing=True)
                except ValueError as error:
                    raise RelayError(400, 'invalid_query', '读流查询参数有误') from error
                query = dict(pairs)
                if len(pairs) != len(query) or set(query) - {'start', 'end', 'channel'}:
                    raise RelayError(400, 'invalid_query', '读流查询参数有误')
                return transfer(relay, handler, seal, query)
    if handler.command == 'POST' and path.startswith(PREFIX + '/seals/') and path.endswith('/inspect'):
        key = path.removeprefix(PREFIX + '/seals/').removesuffix('/inspect')
        return handler.json(inspect(relay.catalog, relay.catalog.get(key)))
    if handler.command == 'POST' and path in (f'{PREFIX}/apply', f'{PREFIX}/rollback'):
        message = handler.body()
        applying = path.endswith('/apply')
        expected_keys = {'expected', 'profile'} if applying else {'expected'}
        if not isinstance(message, dict) or set(message) != expected_keys:
            raise RelayError(422, 'invalid_change', '变更请求结构有误')
        profile = decode(message['profile']) if applying else None
        return handler.json(relay.control.change(message['expected'], profile))
    if handler.command == 'POST' and path == f'{PREFIX}/preflight':
        message = handler.body()
        if not isinstance(message, dict) or not set(message) <= {'candidates', 'horizon_ms', 'basis'}:
            raise RelayError(422, 'invalid_preflight', '预演请求结构有误')
        horizon = message.get('horizon_ms', 500)
        if type(horizon) is not int or not 1 <= horizon <= HORIZON_LIMIT_MS:
            raise RelayError(422, 'invalid_preflight', '预演时间窗超出允许范围')
        raw_candidates = message.get('candidates', [])
        if not isinstance(raw_candidates, list) or not 1 <= len(raw_candidates) <= MAX_CANDIDATES:
            raise RelayError(422, 'invalid_preflight', '候选策略数量超出允许范围')
        candidate_profiles = [decode(item) for item in raw_candidates]
        return handler.json(relay.control.preflight(candidate_profiles, horizon, message.get('basis')))
    raise RelayError(404, 'unknown_route', '未知入口')
