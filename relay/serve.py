import argparse
import json
from pathlib import Path

from .profile import decode
from .relay import Relay
from .seed import seed
from .server import RelayServer

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description='潮痕归档交付服务')
    parser.add_argument('--archive', type=Path, default=Path('.tidemark-archive'))
    parser.add_argument('--profile', type=Path, default=ROOT / 'profiles' / 'steady.json')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8167)
    parser.add_argument('--seed', action='store_true', help='initialize an empty sample archive and serve')
    args = parser.parse_args()
    if args.seed and not args.archive.exists():
        seed(args.archive)
    profile = decode(json.loads(args.profile.read_text(encoding='utf-8')))
    with RelayServer((args.host, args.port), Relay(args.archive, profile)) as server:
        print(f'潮痕 http://{args.host}:{server.server_port}', flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
