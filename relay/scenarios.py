import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path
from time import monotonic, sleep

BEAM = 'shelf-amulet'
DESK = 'shelf-beacon'
PROFILES = Path(__file__).resolve().parents[1] / 'profiles'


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
        # The saturated request parks in the bounded waiting seat; it is not
        # rejected instantly and the explicit deadline result lands ~420 ms in.
        assert busy.elapsed_ms >= 300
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
    assert log['totals']['complete'] >= 5
    assert log['totals'].get('admission_timeout', 0) == 1
    return {'slow_generation': slow, 'fast_generation': fast, 'rollback': restored,
            'old': [asdict(item) for item in old], 'fresh': asdict(fresh), 'desk': asdict(desk),
            'busy': asdict(busy), 'before': process_before, 'after': end, 'switch': switched, 'delivery_history': log}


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
