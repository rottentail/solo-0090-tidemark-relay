import hashlib
import json
import math
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path
from time import monotonic, sleep

BEAM = 'shelf-amulet'
DESK = 'shelf-beacon'
PROFILES = Path(__file__).resolve().parents[1] / 'profiles'
ROUND_LIMIT = 512 * 1024
DESK_WINDOWS = 24
WINDOW_BYTES = 16 * 1024
P95_BUDGET_MS = 100


def profile(name):
    return json.loads((PROFILES / (name + '.json')).read_text())


def wait_for(read, predicate, timeout=3):
    until = monotonic() + timeout
    while monotonic() < until:
        value = read()
        if predicate(value):
            return value
        sleep(.01)
    raise RuntimeError('等待运行态条件超时')


def change(probe, name):
    generation = probe.get('/live')['current']['generation']
    status, body = probe.request('/apply', {'expected': generation, 'profile': profile(name)})
    assert status == 200, body
    return body['generation']


def live_read(probe, pool, count=1, channel='beam', **kwargs):
    running = [pool.submit(probe.fetch, BEAM, channel, **kwargs) for _ in range(count)]
    snapshot = wait_for(lambda: probe.get('/live'), lambda data: len(data['active']) >= count)
    return running, snapshot


def same_process(first, last):
    fields = ('pid', 'boot_id', 'start_ticks')
    return all(first.get(field) == last.get(field) for field in fields)


def reads(probe, archive):
    status, missing = probe.request('/seals/absent')
    assert status == 404 and missing['error'] == 'unknown_seal'
    seal = probe.get('/seals/' + BEAM)
    assert seal in probe.get('/seals')
    whole = probe.fetch(BEAM)
    assert (whole.status, whole.length, whole.sha256) == (200, seal['size'], seal['sha256'])
    start = seal['size'] - 8191
    window = probe.fetch(BEAM, 'desk', (start, seal['size']))
    assert window.status == 206 and window.length == 8191
    with (archive / (BEAM + '.capture')).open('rb') as source:
        source.seek(start)
        assert window.sha256 == hashlib.sha256(source.read(8191)).hexdigest()
    assert window.content_range == f'bytes {start}-{seal["size"] - 1}/{seal["size"]}'
    assert probe.fetch(BEAM, window=(start, seal['size'] + 1)).status == 416
    return {'catalog': seal, 'full': asdict(whole), 'window': asdict(window)}


def transition(probe):
    initial = probe.get('/live')
    assert probe.request('/rollback', {'expected': initial['current']['generation']})[0] == 409
    process_before = probe.get('/process')
    slow = change(probe, 'conserve')
    assert change(probe, 'conserve') == slow
    seal = probe.get('/seals/' + BEAM)
    with ThreadPoolExecutor(max_workers=5) as pool:
        pending, during = live_read(probe, pool, 2)
        assert all(row['generation'] == slow for row in during['active'])
        busy = probe.fetch(BEAM)
        assert busy.status == 429
        desk = probe.fetch(DESK, 'desk', (251, 12777))
        assert desk.status == 206 and desk.generation == slow
        assert probe.request('/apply', {'expected': slow, 'profile': {**profile('steady'), 'desk': 25}})[0] == 422
        assert probe.request('/apply', {'expected': slow - 1, 'profile': profile('steady')})[0] == 409
        assert probe.get('/live')['current']['generation'] == slow
        fast = change(probe, 'steady')
        switched = probe.get('/live')
        assert len(switched['active']) == 2 and switched['current']['generation'] == fast
        fresh = probe.fetch(BEAM)
        assert fresh.generation == fast and fresh.sha256 == seal['sha256']
        old = [job.result() for job in pending]
        assert all(item.generation == slow and item.sha256 == seal['sha256'] for item in old)
    end = probe.get('/process')
    assert same_process(process_before, end)
    restored_status, restored = probe.request('/rollback', {'expected': fast})
    assert restored_status == 200 and restored['profile'] == profile('conserve')
    assert restored['generation'] == fast + 1
    assert probe.fetch(DESK, 'desk', (0, 32768)).generation == restored['generation']
    assert same_process(process_before, probe.get('/process'))
    if end['status'] == 'available':
        assert end['io']['rchar'] - process_before['io']['rchar'] >= 3 * seal['size']
    log = probe.get('/deliveries')
    assert log['totals']['complete'] >= 5 and log['totals']['channel_busy'] == 1
    return {'slow_generation': slow, 'fast_generation': fast, 'rollback': restored,
            'old': [asdict(item) for item in old], 'fresh': asdict(fresh), 'desk': asdict(desk),
            'busy': asdict(busy), 'before': process_before, 'after': end, 'switch': switched, 'delivery_history': log}


def verification(probe, archive):
    process_before = probe.get('/process')
    generation = probe.get('/live')['current']['generation']
    roomy = {'schema': 1, 'name': '核验演练', 'chunk_bytes': 65536, 'pause_ms': 0,
             'slots': 24, 'beam': 4, 'desk': 24}
    status, applied = probe.request('/apply', {'expected': generation, 'profile': roomy})
    assert status == 200, applied

    seal = probe.get('/seals/' + BEAM)
    size = seal['size']
    assert size % ROUND_LIMIT == 0 and size >= 2 * ROUND_LIMIT
    total_rounds = size // ROUND_LIMIT

    status, first = probe.request(f'/seals/{BEAM}/verify', {'limit': ROUND_LIMIT})
    assert status == 200, first
    assert first['state'] == 'active' and first['confirmed'] == ROUND_LIMIT
    token = first['session']
    rounds = [first]
    with ThreadPoolExecutor(max_workers=DESK_WINDOWS) as pool:
        pending = [pool.submit(probe.fetch, BEAM, 'desk',
                               (index * WINDOW_BYTES, (index + 1) * WINDOW_BYTES))
                   for index in range(DESK_WINDOWS)]
        while len(rounds) < total_rounds:
            status, row = probe.request(f'/seals/{BEAM}/verify/{token}', {'limit': ROUND_LIMIT})
            assert status == 200, row
            rounds.append(row)
            progress = probe.get(f'/seals/{BEAM}/verify/{token}')
            assert progress['key'] == BEAM and progress['confirmed'] == len(rounds) * ROUND_LIMIT
        receipts = [job.result() for job in pending]

    assert all(row['round_bytes'] <= ROUND_LIMIT for row in rounds)
    assert [row['confirmed'] for row in rounds] == [ROUND_LIMIT * (index + 1)
                                                    for index in range(total_rounds)]
    final = rounds[-1]
    assert final['state'] == 'complete' and final['result'] == 'match'
    assert final['observed'] == seal['sha256']

    assert all(item.status == 206 and item.length == WINDOW_BYTES for item in receipts)
    with (archive / (BEAM + '.capture')).open('rb') as source:
        blob = source.read(DESK_WINDOWS * WINDOW_BYTES)
    for index, item in enumerate(receipts):
        expect = hashlib.sha256(blob[index * WINDOW_BYTES:(index + 1) * WINDOW_BYTES]).hexdigest()
        assert item.sha256 == expect
    latencies = sorted(item.elapsed_ms for item in receipts)
    p95 = latencies[math.ceil(0.95 * len(latencies)) - 1]
    assert p95 <= P95_BUDGET_MS, p95

    status, full = probe.request(f'/seals/{BEAM}/inspect', {})
    assert status == 200 and full['status'] == 'match' and full['observed'] == final['observed']
    status, closed = probe.request(f'/seals/{BEAM}/verify/{token}', {'limit': ROUND_LIMIT})
    assert status == 409 and closed['error'] == 'session_closed'

    other = probe.get('/seals/' + DESK)
    assert other['size'] == size and other['sha256'] != seal['sha256']
    status, begun = probe.request(f'/seals/{DESK}/verify', {'limit': ROUND_LIMIT})
    assert status == 200 and begun['confirmed'] == ROUND_LIMIT
    stale_token = begun['session']
    path = archive / (DESK + '.capture')
    with path.open('r+b') as stream:
        stream.seek(7)
        original = stream.read(4096)
        stream.seek(7)
        stream.write(bytes(value ^ 0x5A for value in original))
    assert path.stat().st_size == size

    status, denied = probe.request(f'/seals/{DESK}/verify/{stale_token}', {'limit': ROUND_LIMIT})
    assert status == 409 and denied['error'] == 'medium_changed'
    stale = probe.get(f'/seals/{DESK}/verify/{stale_token}')
    assert stale['state'] == 'stale' and stale['confirmed'] == ROUND_LIMIT and stale['observed'] is None
    status, again = probe.request(f'/seals/{DESK}/verify/{stale_token}', {'limit': ROUND_LIMIT})
    assert status == 409 and again['error'] == 'medium_changed'
    status, foreign = probe.request(f'/seals/{DESK}/verify/{token}', {'limit': ROUND_LIMIT})
    assert status == 404 and foreign['error'] == 'unknown_session'

    status, renewed = probe.request(f'/seals/{DESK}/verify', {'limit': ROUND_LIMIT})
    assert status == 200 and renewed['confirmed'] == ROUND_LIMIT
    assert renewed['session'] != stale_token
    row = renewed
    while row['state'] == 'active':
        status, row = probe.request(f'/seals/{DESK}/verify/{renewed["session"]}', {'limit': ROUND_LIMIT})
        assert status == 200, row
    assert row['state'] == 'complete' and row['result'] == 'mismatch'
    with path.open('rb') as stream:
        current = hashlib.sha256(stream.read()).hexdigest()
    assert row['observed'] == current != other['sha256']
    status, recheck = probe.request(f'/seals/{DESK}/inspect', {})
    assert status == 200 and recheck['status'] == 'mismatch' and recheck['observed'] == row['observed']

    with path.open('r+b') as stream:
        stream.seek(7)
        stream.write(original)
    process_after = probe.get('/process')
    assert same_process(process_before, process_after)
    return {'rounds': total_rounds, 'round_limit': ROUND_LIMIT, 'final': final,
            'windows': {'count': len(receipts), 'window_bytes': WINDOW_BYTES,
                        'p95_ms': p95, 'max_ms': latencies[-1]},
            'independent': full, 'stale': stale, 'foreign': foreign, 'closed': closed,
            'renewed': row, 'recheck': recheck, 'before': process_before, 'after': process_after}


def medium(probe, archive):
    status, correct = probe.request('/seals/' + DESK + '/inspect', {})
    assert status == 200 and correct['status'] == 'match'
    path = archive / (DESK + '.capture')
    with path.open('r+b') as stream:
        first = stream.read(1)
        stream.seek(0)
        stream.write(bytes([first[0] ^ 255]))
    _, conflict = probe.request('/seals/' + DESK + '/inspect', {})
    assert conflict['status'] == 'mismatch' and conflict['bytes'] == correct['bytes']
    with path.open('r+b') as stream:
        stream.write(first)
        stream.truncate(correct['bytes'] - 1)
    error, response = probe.request('/seals/' + DESK + '/inspect', {})
    assert error == 409 and response['error'] == 'seal_length'
    assert probe.fetch(DESK).status == 409
    return {'match': correct, 'changed': conflict, 'length_error': response}


def interruptions(probe):
    change(probe, 'conserve')
    aborted = probe.fetch(BEAM, abandon=True)
    assert aborted.length == 4096 and aborted.status == 200
    log = wait_for(lambda: probe.get('/deliveries'), lambda data: any(
        line['serial'] == aborted.serial for line in data['recent']))
    entry = next(line for line in log['recent'] if line['serial'] == aborted.serial)
    assert entry['result'] == 'client_gone' and entry['sent'] < entry['expected']
    assert not probe.get('/live')['active']
    return {'receipt': asdict(aborted), 'completion': entry}
