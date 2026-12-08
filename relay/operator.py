import argparse
import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

from .probe import Probe
from .relay import Relay
from .profile import decode
from .scenarios import BEAM, change, interruptions, medium, profile, reads, revert, same_process, transition, trial
from .seed import seed
from .server import RelayServer


def check(workflow):
    with TemporaryDirectory(prefix='tidemark-') as location:
        archive = Path(location) / 'archive'
        seed(archive)
        with RelayServer(('127.0.0.1', 0), Relay(archive, decode(profile('steady')))) as service:
            thread = Thread(target=service.serve_forever, kwargs={'poll_interval': .02})
            thread.start()
            probe = Probe(f'http://127.0.0.1:{service.server_port}')
            try:
                checks = {'reads': lambda: reads(probe, archive), 'transition': lambda: transition(probe),
                          'trial': lambda: trial(probe, archive), 'interruptions': lambda: interruptions(probe),
                          'medium': lambda: medium(probe, archive)}
                chosen = checks if workflow == 'all' else (workflow,)
                return {key: checks[key]() for key in chosen}
            finally:
                service.shutdown()
                thread.join()


def workload(probe, count, parallel, pace, window_bytes):
    before = probe.get('/process')
    seal = probe.get('/seals/' + BEAM)
    window = (7, 7 + window_bytes) if window_bytes else None
    with ThreadPoolExecutor(max_workers=parallel) as pool:
        receipts = list(pool.map(lambda _: probe.fetch(BEAM, window=window, read_delay=pace), range(count)))
    after = probe.get('/process')
    assert same_process(before, after)
    assert all(item.status in {200, 206, 429} for item in receipts)
    assert all(item.sha256 == seal['sha256'] for item in receipts if item.status == 200)
    return {'before': before, 'after': after, 'receipts': [asdict(item) for item in receipts]}


def main():
    parser = argparse.ArgumentParser(description='对照隔离服务的实际归档交付')
    commands = parser.add_subparsers(dest='command', required=True)
    check_parser = commands.add_parser('verify')
    check_parser.add_argument('workflow', nargs='?', default='all',
                              choices=['all', 'reads', 'transition', 'trial', 'interruptions', 'medium'])
    traffic = commands.add_parser('traffic')
    traffic.add_argument('url')
    traffic.add_argument('--count', type=int, choices=range(1, 121), default=12, metavar='1..120')
    traffic.add_argument('--parallel', type=int, choices=range(1, 17), default=3, metavar='1..16')
    traffic.add_argument('--pace', type=float, default=0)
    traffic.add_argument('--window-bytes', type=int, default=0)
    applying = commands.add_parser('apply')
    applying.add_argument('url')
    applying.add_argument('name', choices=['steady', 'conserve'])
    applying.add_argument('--channel', choices=['beam', 'desk'])
    rolling = commands.add_parser('rollback')
    rolling.add_argument('url')
    rolling.add_argument('--channel', choices=['beam', 'desk'])
    args = parser.parse_args()
    if args.command == 'verify':
        result = check(args.workflow)
    elif args.command == 'apply':
        result = {'generation': change(Probe(args.url), args.name, args.channel)}
    elif args.command == 'rollback':
        result = {'generation': revert(Probe(args.url), args.channel)}
    else:
        if not (0 <= args.pace <= 0.1 and 0 <= args.window_bytes <= 2**20):
            parser.error('读流参数超出可用范围')
        result = workload(Probe(args.url), args.count, args.parallel, args.pace, args.window_bytes)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
