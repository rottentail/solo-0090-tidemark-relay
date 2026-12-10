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
from .scenarios import BEAM, change, interruptions, medium, profile, reads, same_process, transition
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
                          'interruptions': lambda: interruptions(probe), 'medium': lambda: medium(probe, archive)}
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
    check_parser.add_argument('workflow', nargs='?', default='all', choices=['all', 'reads', 'transition', 'interruptions', 'medium'])
    traffic = commands.add_parser('traffic')
    traffic.add_argument('url')
    traffic.add_argument('--count', type=int, choices=range(1, 121), default=12, metavar='1..120')
    traffic.add_argument('--parallel', type=int, choices=range(1, 17), default=3, metavar='1..16')
    traffic.add_argument('--pace', type=float, default=0)
    traffic.add_argument('--window-bytes', type=int, default=0)
    applying = commands.add_parser('apply')
    applying.add_argument('url')
    applying.add_argument('name', choices=['steady', 'conserve'])
    drill = commands.add_parser('drill', help='r013 接单等待两轮演练与证据包')
    drill.add_argument('--url', default=None)
    drill.add_argument('--archive', type=Path, default=None)
    drill.add_argument('--label', default='r013-self')
    drill.add_argument('--run-dir', type=Path, default=None)
    drill.add_argument('--out', type=Path, default=None)
    args = parser.parse_args()
    if args.command == 'verify':
        result = check(args.workflow)
    elif args.command == 'apply':
        result = {'generation': change(Probe(args.url), args.name)}
    elif args.command == 'drill':
        from .drill import main as drill_main
        drill_argv = []
        if args.url:
            drill_argv += ['--url', args.url]
        if args.archive:
            drill_argv += ['--archive', str(args.archive)]
        drill_argv += ['--label', args.label]
        if args.run_dir:
            drill_argv += ['--run-dir', str(args.run_dir)]
        if args.out:
            drill_argv += ['--out', str(args.out)]
        raise SystemExit(drill_main(drill_argv))
    else:
        if not (0 <= args.pace <= 0.1 and 0 <= args.window_bytes <= 2**20):
            parser.error('读流参数超出可用范围')
        result = workload(Probe(args.url), args.count, args.parallel, args.pace, args.window_bytes)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
