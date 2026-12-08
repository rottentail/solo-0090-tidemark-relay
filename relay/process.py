import os
import sys
from pathlib import Path
from time import monotonic_ns, process_time_ns


def counters(base):
    stat_row = (base / 'stat').read_text().rsplit(')', 1)[1].split()
    io = {}
    for line in (base / 'io').read_text().splitlines():
        key, value = line.split(':', 1)
        io[key] = int(value)
    return {'start_ticks': int(stat_row[19]), 'threads': int(stat_row[17]),
            'rss_bytes': int(stat_row[21]) * os.sysconf('SC_PAGE_SIZE'), 'io': io}


def sample():
    result = {'pid': os.getpid(), 'captured_ns': monotonic_ns(), 'cpu_ns': process_time_ns()}
    if sys.platform != 'linux':
        return {**result, 'status': 'unsupported'}
    try:
        boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        return {**result, **counters(Path('/proc/self')), 'boot_id': boot, 'status': 'available'}
    except (OSError, ValueError, IndexError):
        return {**result, 'status': 'unavailable'}
