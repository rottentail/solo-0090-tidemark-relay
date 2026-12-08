import hashlib
import json
import math
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path
from threading import Barrier, Thread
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


def change(probe, name, channel=None):
    generation = probe.get('/live')['current']['generation']
    body = {'expected': generation, 'profile': profile(name)}
    if channel:
        body['channel'] = channel
    status, reply = probe.request('/apply', body)
    assert status == 200, reply
    return reply['generation']


def revert(probe, channel=None):
    generation = probe.get('/live')['current']['generation']
    body = {'expected': generation}
    if channel:
        body['channel'] = channel
    status, reply = probe.request('/rollback', body)
    assert status == 200, reply
    return reply['generation']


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


def window_digest(archive, key, start, end):
    with (archive / (key + '.capture')).open('rb') as source:
        source.seek(start)
        return hashlib.sha256(source.read(end - start)).hexdigest()


def p95(values):
    ordered = sorted(values)
    return ordered[math.ceil(len(ordered) * 0.95) - 1]


def trial(probe, archive):
    steady = profile('steady')
    conserve = profile('conserve')
    beam_seal = probe.get('/seals/' + BEAM)
    desk_seal = probe.get('/seals/' + DESK)
    process_before = probe.get('/process')
    if probe.get('/live')['current']['profile'] != steady:
        change(probe, 'steady')
    base = probe.get('/live')['current']
    assert base['trial'] is None and base['profile'] == steady

    def beam_window(index):
        start = index * 32768
        return probe.fetch(BEAM, 'beam', (start, start + 16384))

    def desk_window(index):
        start = 8192 + index * 32768
        return probe.fetch(DESK, 'desk', (start, start + 16384))

    with ThreadPoolExecutor(max_workers=4) as pool:
        old = [pool.submit(probe.fetch, BEAM, 'beam', None, 0.05),
               pool.submit(probe.fetch, DESK, 'desk', None, 0.05)]
        snapshot = wait_for(lambda: probe.get('/live'), lambda data: len(data['active']) >= 2)
        assert all(row['generation'] == base['generation'] and row['profile'] == steady['name']
                   and row['profile_source'] == 'global' for row in snapshot['active'])

        # 仅阵列通道试行介质保护档，值班通道继续跟随全局常态档
        status, body = probe.request('/apply', {'expected': base['generation'],
                                                'profile': conserve, 'channel': 'beam'})
        assert status == 200 and body['generation'] == base['generation'] + 1, body
        trial_gen = body['generation']
        current = probe.get('/live')['current']
        assert current['profile'] == steady
        assert current['trial'] == {'channel': 'beam', 'profile': conserve}

        # 旧读流在途期间交错投入两类新流：连续 20 轮两通道各发一个 16 KiB 窗口
        rounds = [(index, beam_window(index), desk_window(index)) for index in range(20)]
        for index, beam, desk in rounds:
            assert (beam.status, beam.generation, beam.profile, beam.profile_source) == \
                   (206, trial_gen, conserve['name'], 'trial'), asdict(beam)
            assert (desk.status, desk.generation, desk.profile, desk.profile_source) == \
                   (206, trial_gen, steady['name'], 'global'), asdict(desk)
            assert beam.length == 16384 and desk.length == 16384
            assert beam.sha256 == window_digest(archive, BEAM, index * 32768, index * 32768 + 16384)
            desk_start = 8192 + index * 32768
            assert desk.sha256 == window_digest(archive, DESK, desk_start, desk_start + 16384)
        desk_p95 = p95([desk.elapsed_ms for _, _, desk in rounds])
        beam_p95 = p95([beam.elapsed_ms for _, beam, _ in rounds])
        assert desk_p95 <= 100, desk_p95

        # 试行期间正常修改全局策略，试行档位不受影响
        night = {**steady, 'name': '常态交付·夜班', 'desk': 3}
        status, body = probe.request('/apply', {'expected': trial_gen, 'profile': night})
        assert status == 200 and body['generation'] == trial_gen + 1, body
        global_gen = body['generation']
        current = probe.get('/live')['current']
        assert current['profile'] == night and current['trial']['profile'] == conserve
        beam = beam_window(20)
        assert (beam.profile, beam.profile_source) == (conserve['name'], 'trial')
        desk = desk_window(20)
        assert (desk.profile, desk.profile_source) == (night['name'], 'global')

        # 重复发布相同试行返回原代次；误配与过期撤销均被明确拒绝且不覆盖有效变更
        status, body = probe.request('/apply', {'expected': global_gen,
                                                'profile': conserve, 'channel': 'beam'})
        assert status == 200 and body['generation'] == global_gen, body
        assert probe.request('/apply', {'expected': global_gen, 'profile': conserve,
                                        'channel': 'desk'})[0] == 409
        assert probe.request('/rollback', {'expected': global_gen, 'channel': 'desk'})[0] == 409
        status, stale = probe.request('/rollback', {'expected': trial_gen, 'channel': 'beam'})
        assert status == 409 and stale['error'] == 'revision_conflict', stale
        current = probe.get('/live')['current']
        assert current['generation'] == global_gen and current['trial']['channel'] == 'beam'

        # 两名值班员基于同一旧观察并发操作：恰好一人成功，过期方须刷新后重试
        midnight = {**steady, 'name': '常态交付·深夜', 'desk': 2}
        barrier = Barrier(2)
        outcome = {}

        def operator(name, path, body):
            def run():
                try:
                    barrier.wait()
                    outcome[name] = probe.request(path, body)
                except Exception as error:  # noqa: BLE001 - 场景内直接暴露异常
                    outcome[name] = (0, {'error': repr(error)})
            return Thread(target=run)

        threads = [operator('rollback', '/rollback', {'expected': global_gen, 'channel': 'beam'}),
                   operator('apply', '/apply', {'expected': global_gen, 'profile': midnight})]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert sorted(result[0] for result in outcome.values()) == [200, 409], outcome
        loser = next(result for result in outcome.values() if result[0] == 409)
        assert loser[1]['error'] == 'revision_conflict', loser
        if outcome['rollback'][0] == 200:
            won = outcome['rollback'][1]
            assert won['profile'] == night and won['trial'] is None, won
            status, body = probe.request('/apply', {'expected': won['generation'], 'profile': midnight})
            assert status == 200, body
        else:
            won = outcome['apply'][1]
            assert won['profile'] == midnight and won['trial'] is not None, won
            status, body = probe.request('/rollback', {'expected': won['generation'], 'channel': 'beam'})
            assert status == 200 and body['profile'] == midnight and body['trial'] is None, body
        final = probe.get('/live')['current']
        assert final['profile'] == midnight and final['trial'] is None

        # 撤销试行后阵列通道回到全局策略，其间生效的其他通道设置保留
        beam = beam_window(21)
        assert (beam.profile, beam.profile_source, beam.generation) == \
               (midnight['name'], 'global', final['generation']), asdict(beam)
        old_receipts = [job.result() for job in old]

    # 试行前已接单的整片请求按原代次、原策略兑现
    for receipt, seal in zip(old_receipts, (beam_seal, desk_seal)):
        assert receipt.status == 200 and receipt.generation == base['generation'], asdict(receipt)
        assert receipt.profile == steady['name'] and receipt.profile_source == 'global'
        assert receipt.length == seal['size'] and receipt.sha256 == seal['sha256']
    log = probe.get('/deliveries')
    entries = {entry['serial']: entry for entry in log['recent']}
    for receipt in old_receipts:
        entry = entries[receipt.serial]
        assert entry['result'] == 'complete' and entry['generation'] == base['generation']
        assert entry['profile'] == steady['name'] and entry['profile_source'] == 'global'
    assert same_process(process_before, probe.get('/process'))
    return {'base_generation': base['generation'], 'trial_generation': trial_gen,
            'global_during_trial': global_gen, 'final_generation': final['generation'],
            'desk_p95_ms': desk_p95, 'beam_p95_ms': beam_p95,
            'concurrent': {name: [result[0], result[1].get('error')] for name, result in outcome.items()},
            'old': [asdict(receipt) for receipt in old_receipts],
            'sample_round': {'beam': asdict(rounds[0][1]), 'desk': asdict(rounds[0][2])},
            'before': process_before, 'after': probe.get('/process')}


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
