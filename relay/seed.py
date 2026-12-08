import hashlib
import json
import random
from dataclasses import asdict

from .catalog import Seal

SAMPLES = (
    ('shelf-amulet', '南坡 04', '远场阵列 · 低频段', 8),
    ('shelf-beacon', '南坡 04', '校准阵列 · 对照片段', 8),
    ('ridge-echo', '断脊 11', '近场阵列 · 裂谷回声', 2),
)


def seed(directory):
    directory.mkdir(parents=True, exist_ok=False)
    entries = []
    for key, cruise, label, size_mib in SAMPLES:
        rng = random.Random(key)
        checksum = hashlib.sha256()
        with (directory / (key + '.capture')).open('xb') as output:
            for _ in range(size_mib * 16):
                chunk = rng.randbytes(65_536)
                checksum.update(chunk)
                output.write(chunk)
        entries.append(asdict(Seal(key, cruise, label, size_mib * 2**20, checksum.hexdigest())))
    (directory / 'seals.json').write_text(json.dumps(entries, ensure_ascii=False), encoding='utf-8')
