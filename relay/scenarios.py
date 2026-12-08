import hashlib
import json
import shutil
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep

BEAM = 'shelf-amulet'
DESK = 'shelf-beacon'
PROFILES = Path(__file__).resolve().parents[1] / 'profiles'


def profile(name):
    return json.loads((PROFILES / (name + '.json')).read_text())


def wait_for(read, predicate, timeout=8):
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
        stream.seek(correct['bytes'] - 1)
        last = stream.read(1)
        stream.truncate(correct['bytes'] - 1)
    error, response = probe.request('/seals/' + DESK + '/inspect', {})
    assert error == 409 and response['error'] == 'seal_length'
    assert probe.fetch(DESK).status == 409
    # 恢复介质长度与末字节，使后续工作流面对完好的封存样本
    with path.open('ab') as stream:
        stream.write(last)
    assert probe.request('/seals/' + DESK + '/inspect', {})[1]['status'] == 'match'
    return {'match': correct, 'changed': conflict, 'length_error': response}


def interruptions(probe):
    change(probe, 'conserve')
    aborted = probe.fetch(BEAM, abandon=True, read_size=4096)
    assert aborted.length == 4096 and aborted.status == 200
    log = wait_for(lambda: probe.get('/deliveries'), lambda data: any(
        line['serial'] == aborted.serial for line in data['recent']))
    entry = next(line for line in log['recent'] if line['serial'] == aborted.serial)
    assert entry['result'] == 'client_gone' and entry['sent'] < entry['expected']
    assert not probe.get('/live')['active']
    return {'receipt': asdict(aborted), 'completion': entry}


def _byte_diffs(left, right, size):
    offsets = []
    with left.open('rb') as first, right.open('rb') as second:
        while True:
            block_left, block_right = first.read(1 << 20), second.read(1 << 20)
            if block_left != block_right:
                base = first.tell() - len(block_left)
                offsets.extend(base + index for index, pair in enumerate(zip(block_left, block_right))
                               if pair[0] != pair[1])
            if not block_left:
                break
    assert not offsets or len(offsets) == 1
    return offsets or [0]


def quarantine(probe, archive):
    # conserve 的服务端 pause_ms 让在途流稳定保持，slots=4 容纳两条慢流
    change(probe, 'conserve')
    target = probe.get('/seals/' + BEAM)
    neighbor = probe.get('/seals/' + DESK)
    assert target['cruise'] == neighbor['cruise']
    baseline = probe.get('/deliveries')['totals']
    assert probe.request('/seals/absent/quarantine', {})[0] == 404
    assert probe.request('/seals/' + BEAM + '/quarantine', {'reason': 123})[0] == 422

    # 在隔离归档副本上制造同长度一字节变化，原字节从副本回填
    with TemporaryDirectory(prefix='tidemark-quarantine-') as location:
        evidence = Path(location) / (BEAM + '.capture')
        shutil.copy2(archive / (BEAM + '.capture'), evidence)
        target_size = target['size']
        # 4 MiB 尾窗起点远离首字节翻转点，conserve 节奏下在途约 1 秒覆盖整个拒绝阶段
        tail_window = (target_size - 4 * 2**20, target_size)
        # 期望摘要在副本未被改动前取得，代表封存字节的真值
        with evidence.open('rb') as stream:
            stream.seek(tail_window[0])
            tail_digest = hashlib.sha256(stream.read(tail_window[1] - tail_window[0])).hexdigest()
        diffs = _byte_diffs(archive / (BEAM + '.capture'), evidence, target_size)
        assert not diffs or diffs == [0]
        with evidence.open('r+b') as copy:
            copy.seek(0)
            original = copy.read(1)
            copy.seek(0)
            copy.write(bytes([original[0] ^ 255]))
        diffs = _byte_diffs(archive / (BEAM + '.capture'), evidence, target_size)
        assert diffs == [0]
        live = archive / (BEAM + '.capture')
        with live.open('r+b') as stream:
            stream.seek(0)
            stream.write(bytes([original[0] ^ 255]))
        _, mismatch = probe.request('/seals/' + BEAM + '/inspect', {})
        assert mismatch['status'] == 'mismatch' and mismatch['bytes'] == target_size

        # 在途读流：同潮次旁路片段与目标片段自身各一条慢流（conserve 服务端节奏维持在途）
        bypass_window = (251, 12777)
        with (archive / (DESK + '.capture')).open('rb') as stream:
            stream.seek(bypass_window[0])
            bypass_digest = hashlib.sha256(stream.read(bypass_window[1] - bypass_window[0])).hexdigest()
        inflight_window = (4096, neighbor['size'])
        with (archive / (DESK + '.capture')).open('rb') as stream:
            stream.seek(inflight_window[0])
            inflight_digest = hashlib.sha256(stream.read(inflight_window[1] - inflight_window[0])).hexdigest()

        # 慢流使用独立线程池，避免与轮询和交错请求争抢工作线程
        inflight_pool = ThreadPoolExecutor(max_workers=2)
        try:
            target_inflight = inflight_pool.submit(probe.fetch, BEAM, 'beam', tail_window)
            bypass_inflight = inflight_pool.submit(probe.fetch, DESK, 'desk', inflight_window)
            wait_for(lambda: probe.get('/live'), lambda data: len(data['active']) >= 2)

            status, stopped = probe.request('/seals/' + BEAM + '/quarantine',
                                            {'reason': '同长度一字节差异，值班复核'})
            assert status == 200 and stopped == {'key': BEAM, 'state': 'quarantined',
                                                 'at_ns': stopped['at_ns']}
            status, duplicate = probe.request('/seals/' + BEAM + '/quarantine', {})
            assert status == 200 and duplicate['state'] == 'quarantined'

            view = probe.get('/quarantine')
            assert view['quarantined'] == [BEAM]
            events = view['events']
            assert events[0]['key'] == BEAM and events[0]['action'] == 'quarantine'
            quarantine_at = events[0]['at_ns']
            assert events[0]['at_ns'] == stopped['at_ns']

            rejections, bypasses, timings = [], [], []
            for round_index in range(30):
                # 隔离只阻止新接单，两条在途读流必须始终保持并最终完整交付
                active_keys = {row['key'] for row in probe.get('/live')['active']}
                assert active_keys == {BEAM, DESK}
                if round_index % 2:
                    window = (round_index * 512, min(round_index * 512 + 4096, target_size))
                    rejections.append(probe.fetch(BEAM, 'desk', window))
                else:
                    rejections.append(probe.fetch(BEAM))
                started = monotonic()
                bypass = probe.fetch(DESK, 'desk', bypass_window)
                timings.append(round((monotonic() - started) * 1000, 3))
                bypasses.append(bypass)

            ordered = sorted(timings)
            p95 = ordered[round(0.95 * (len(ordered) - 1))]
            assert p95 <= 100
            assert all(receipt.status == 423 and receipt.generation == 0 and receipt.serial == 0
                       for receipt in rejections)
            assert all(receipt.status == 206 and receipt.sha256 == bypass_digest
                       for receipt in bypasses)

            # 回填原字节：旧核验结论与新的 match 都不能解除隔离
            with live.open('r+b') as stream:
                stream.seek(0)
                stream.write(original)
            _, restored_digest = probe.request('/seals/' + BEAM + '/inspect', {})
            assert restored_digest['status'] == 'match'
            blocked_after_match = probe.fetch(BEAM)
            assert blocked_after_match.status == 423
            assert probe.get('/quarantine')['quarantined'] == [BEAM]

            target_receipt = target_inflight.result()
            bypass_receipt = bypass_inflight.result()
        finally:
            inflight_pool.shutdown()

        assert target_receipt.status == 206 and target_receipt.sha256 == tail_digest
        assert bypass_receipt.status == 206 and bypass_receipt.sha256 == inflight_digest

        status, conflict = probe.request('/seals/' + DESK + '/release', {})
        assert status == 409 and conflict['error'] == 'not_quarantined'
        status, reopened = probe.request('/seals/' + BEAM + '/release', {})
        assert status == 200 and reopened['state'] == 'open'

        whole = probe.fetch(BEAM)
        window_again = probe.fetch(BEAM, 'desk', tail_window)
        assert (whole.status, whole.sha256) == (200, target['sha256'])
        assert window_again.status == 206 and window_again.sha256 == tail_digest

    final_view = probe.get('/quarantine')
    assert final_view['quarantined'] == []
    actions = [event for event in final_view['events'] if event['key'] == BEAM]
    assert [event['action'] for event in actions[:2]] == ['release', 'quarantine']
    assert actions[0]['at_ns'] > actions[1]['at_ns'] == quarantine_at
    totals = probe.get('/deliveries')['totals']
    assert totals.get('seal_quarantined', 0) - baseline.get('seal_quarantined', 0) == 31
    return {'stopped': stopped, 'quarantine_view': view,
            'rejections': [asdict(item) for item in rejections + [blocked_after_match]],
            'bypass_p95_ms': p95, 'bypass_timings_ms': timings,
            'target_inflight': asdict(target_receipt), 'bypass_inflight': asdict(bypass_receipt),
            'restored': reopened, 'final_view': final_view, 'delivery_totals': totals}
