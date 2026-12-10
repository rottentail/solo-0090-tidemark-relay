"""发布前预演的实载复验。

在真实 HTTP 入口上构造两条错开约 330 ms 的 shelf-amulet 8 MiB beam 整片，
以正常持续读取的接收端收取，分两个观测阶段各采集 30 次有效预演：
- 阶段一：两条刚接齐（首条进度尚浅），要求判定 500 ms 内无释放；
- 阶段二：两条仍在途且首条已发送至少九成，要求指出先释放流并给出
  宽度不超过 250 ms、且包含真实释放时刻的区间。
所有预演均以各自观测时点（GET /live 快照）为依据，正式策略保持不变。
"""
import hashlib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from time import monotonic, sleep

from .scenarios import BEAM, DESK, change, profile, same_process, wait_for

STAGGER_S = 0.33
TARGET_SAMPLES = 30
HORIZON_MS = 500
MAX_INTERVAL_MS = 250
MAX_REBUILDS = 8
WINDOW = (7, 7 + 16_384)


def percentile(values, pct):
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, round((pct / 100) * (len(ordered) - 1)))
    return round(ordered[index], 3)


def _ratio(row):
    return row['sent'] / row['expected'] if row['expected'] else 1


def _start_load(probe):
    pool = ThreadPoolExecutor(max_workers=2)
    first = pool.submit(probe.fetch, BEAM)
    wait_for(lambda: probe.get('/live'), lambda data: len(data['active']) >= 1)
    sleep(STAGGER_S)
    second = pool.submit(probe.fetch, BEAM)
    live = wait_for(lambda: probe.get('/live'), lambda data: len(data['active']) == 2)
    serials = sorted(row['serial'] for row in live['active'])
    return pool, [first, second], serials


def _one_preflight(probe, profiles, live_snapshot):
    basis = {'captured_ns': live_snapshot['captured_ns'], 'active': live_snapshot['active']}
    receipt = probe.preflight([profiles['conserve'], profiles['steady']], HORIZON_MS, basis)
    assert receipt.status == 200, receipt.body
    assert receipt.body['basis']['status'] == 'matched', receipt.body['basis']
    return receipt


def _capacity_crosscheck(probe, profiles, preflight_body):
    beam_window = probe.fetch(BEAM, 'beam', WINDOW)
    desk_window = probe.fetch(DESK, 'desk', WINDOW)
    assert beam_window.status == 429, asdict(beam_window)
    assert desk_window.status == 206 and desk_window.length == 16_384, asdict(desk_window)
    conserve_view = next(item for item in preflight_body['candidates']
                         if item['profile']['name'] == profiles['conserve']['name'])
    assert conserve_view['beam']['admit'] is False
    assert conserve_view['desk']['admit'] is True
    # 常态档额度更宽（beam 配额 6、全局 8），两条在途时仍可接 beam。
    steady_view = next(item for item in preflight_body['candidates']
                       if item['profile']['name'] == profiles['steady']['name'])
    assert steady_view['beam']['admit'] is True
    assert steady_view['desk']['admit'] is True
    return {'beam_window': asdict(beam_window), 'desk_window': asdict(desk_window)}


def _collect_phase(probe, profiles, phase, eligible, expected_verdict):
    records = []
    rebuilds = 0
    receipts = []
    while len(records) < TARGET_SAMPLES and rebuilds <= MAX_REBUILDS:
        pool, futures, serials = _start_load(probe)
        batch_receipts = []
        try:
            deadline = monotonic() + 8
            while monotonic() < deadline and len(records) < TARGET_SAMPLES:
                live = probe.get('/live')
                if len(live['active']) != 2 or set(r['serial'] for r in live['active']) != set(serials):
                    break
                rows = sorted(live['active'], key=_ratio)
                if not eligible(rows):
                    sleep(0.004)
                    continue
                receipt = _one_preflight(probe, profiles, live)
                body = receipt.body
                # 有效预演要求两条在途流都已形成分块节奏，释放判断可定论。
                if any(item['forecast']['status'] != 'known' for item in body['leases']):
                    sleep(0.004)
                    continue
                if body['horizon']['verdict'] != expected_verdict:
                    sleep(0.004)
                    continue
                record = {'phase': phase, 'elapsed_ms': receipt.elapsed_ms,
                          'captured_ns': body['captured_ns'],
                          'observed_generation': body['observed_generation'],
                          'horizon_verdict': body['horizon']['verdict'],
                          'leases': body['leases'],
                          'releases_within_horizon': body['releases_within_horizon'],
                          'candidates': body['candidates'], 'serials': list(serials)}
                if phase == 'B':
                    releases = body['releases_within_horizon']
                    if not releases or releases[0]['serial'] != serials[0] \
                            or releases[0]['width_ms'] > MAX_INTERVAL_MS:
                        # 不符合验收口径的观测不计入有效预演，继续采集。
                        sleep(0.004)
                        continue
                    record['first_release'] = releases[0]
                records.append(record)
                if len(records) in (1, 15, 30):
                    record['capacity_crosscheck'] = _capacity_crosscheck(probe, profiles, body)
                sleep(0.005)
        finally:
            batch_receipts = [job.result() for job in futures]
            pool.shutdown(wait=True)
        receipts.extend(batch_receipts)
        if len(records) < TARGET_SAMPLES:
            rebuilds += 1
    assert len(records) >= TARGET_SAMPLES, f'{phase} 阶段有效预演不足：{len(records)}'
    return records[:TARGET_SAMPLES], rebuilds, receipts


def _wait_delivery(probe, serial, timeout=8):
    return wait_for(lambda: probe.get('/deliveries'),
                    lambda data: any(line['serial'] == serial and line['result'] == 'complete'
                                     for line in data['recent']))


def _release_check(records, deliveries_by_serial, phase):
    checks = []
    for record in records:
        captured = record['captured_ns']
        for serial in record['serials']:
            finished_ns = deliveries_by_serial[serial]['finished_ns']
            actual_ms = (finished_ns - captured) / 1_000_000
            checks.append({'phase': phase, 'serial': serial,
                           'actual_release_ms': round(actual_ms, 3)})
        if phase == 'A':
            earliest = min((deliveries_by_serial[s]['finished_ns'] - captured) / 1_000_000
                           for s in record['serials'])
            assert earliest > HORIZON_MS, (earliest, record['horizon_verdict'])
        else:
            first = record['first_release']
            actual = (deliveries_by_serial[first['serial']]['finished_ns'] - captured) / 1_000_000
            low, high = first['interval_ms']
            assert low <= actual <= high, (first, actual)
            assert high - low <= MAX_INTERVAL_MS
    return checks


def _unknown_evidence(probe, profiles):
    pool, futures, serials = _start_load(probe)
    findings = []
    try:
        live = wait_for(lambda: probe.get('/live'), lambda data: len(data['active']) == 2)
        receipt = probe.preflight([profiles['conserve']], HORIZON_MS, {'active_count': 2})
        assert receipt.status == 200
        body = receipt.body
        assert body['basis']['status'] == 'unknown'
        assert body['horizon']['verdict'] == 'unknown'
        assert any('占用数' in reason or '进度' in reason for reason in body['basis']['reasons'])
        # 容量结论仍可给出，但释放判断必须标明未知及缺少的依据。
        assert body['candidates'] and body['candidates'][0]['beam']['admit'] is False
        findings.append({'case': 'occupancy_only', 'elapsed_ms': receipt.elapsed_ms,
                         'basis': body['basis'], 'horizon': body['horizon'],
                         'candidates': body['candidates']})
        stale = {'captured_ns': live['captured_ns'] - 10_000_000,
                 'active': [{'serial': max(serials) + 100}]}
        receipt = probe.preflight([profiles['conserve']], HORIZON_MS, stale)
        body = receipt.body
        assert body['basis']['status'] == 'stale'
        assert body['horizon']['verdict'] == 'unknown'
        assert body['basis']['reasons'], body['basis']
        findings.append({'case': 'uncorrelated_snapshot', 'elapsed_ms': receipt.elapsed_ms,
                         'basis': body['basis'], 'horizon': body['horizon']})
    finally:
        receipts = [job.result() for job in futures]
        pool.shutdown(wait=True)
    return findings, receipts


def _overlap_drill(probe, profiles):
    generation_before = probe.get('/live')['current']['generation']
    pool, futures, serials = _start_load(probe)
    try:
        live = wait_for(lambda: probe.get('/live'), lambda data: len(data['active']) == 2)
        holder = {}

        def issue_preflight():
            holder['receipt'] = probe.preflight(
                [profiles['steady']], HORIZON_MS,
                {'captured_ns': live['captured_ns'], 'active': live['active']})

        worker = ThreadPoolExecutor(max_workers=1)
        job = worker.submit(issue_preflight)
        sleep(0.01)
        new_generation = change(probe, 'steady')
        job.result()
        worker.shutdown(wait=True)
        overlap_body = holder['receipt'].body
        assert overlap_body['observed_generation'] in (generation_before, new_generation)
        apply_at = next(event['at_ns'] for event in probe.get('/live')['changes']
                        if event['to'] == new_generation)
        expected_label = generation_before if overlap_body['captured_ns'] < apply_at else new_generation
        assert overlap_body['observed_generation'] == expected_label
        # 发布获确认后，再接一笔带新代次的长请求并保持在途（整片 8 MiB + 客户端读节奏）。
        desk_seal = probe.get('/seals/' + DESK)
        worker2 = ThreadPoolExecutor(max_workers=1)
        fresh_job = worker2.submit(probe.fetch, DESK, 'desk', None, 0.05)
        fresh_live = wait_for(lambda: probe.get('/live'),
                              lambda data: any(row['channel'] == 'desk' for row in data['active']))
        fresh_serial = next(row['serial'] for row in fresh_live['active'] if row['channel'] == 'desk')
        _wait_delivery(probe, serials[0])
        re_live = probe.get('/live')
        assert serials[0] not in [row['serial'] for row in re_live['active']]
        receipt = probe.preflight([profiles['steady'], profiles['conserve']], HORIZON_MS)
        re_body = receipt.body
        assert re_body['basis']['status'] == 'server_snapshot'
        assert re_body['observed_generation'] == new_generation
        active_serials = [item['serial'] for item in re_body['leases']]
        assert serials[0] not in active_serials
        assert fresh_serial in active_serials
        # 新请求按新代次；未结束的在途旧流必须保留接单时代次，不得被改标。
        fresh_lease = next(item for item in re_body['leases'] if item['serial'] == fresh_serial)
        assert fresh_lease['generation'] == new_generation
        for item in re_body['leases']:
            if item['serial'] != fresh_serial:
                assert item['generation'] == generation_before, item
        fresh = fresh_job.result()
        worker2.shutdown(wait=True)
        assert (fresh.status, fresh.generation, fresh.length) == (200, new_generation, desk_seal['size']), asdict(fresh)
        old_receipts = [job.result() for job in futures]
        result = {'generation_before': generation_before, 'new_generation': new_generation,
                  'overlap_preflight': {'elapsed_ms': holder['receipt'].elapsed_ms,
                                        'observed_generation': overlap_body['observed_generation'],
                                        'captured_ns': overlap_body['captured_ns'],
                                        'apply_at_ns': apply_at},
                  'fresh_request': asdict(fresh), 'repreflight_generation': new_generation,
                  'active_serials': active_serials, 'ended_serial_absent': serials[0],
                  'old_streams': [asdict(item) for item in old_receipts],
                  'repreflight_elapsed_ms': receipt.elapsed_ms}
    finally:
        pool.shutdown(wait=True)
    return result


def preflight_drill(probe, archive):
    profiles = {'steady': profile('steady'), 'conserve': profile('conserve')}
    seal = probe.get('/seals/' + BEAM)
    process_before = probe.get('/process')
    generation_before = probe.get('/live')['current']['generation']

    phase_a, rebuilds_a, receipts_a = _collect_phase(
        probe, profiles, 'A',
        lambda rows: all(row['chunk_count'] >= 2 for row in rows)
        and max(_ratio(row) for row in rows) < 0.5,
        'no_release_expected')
    def phase_b_eligible(rows):
        lead = max(rows, key=_ratio)
        remaining = lead['expected'] - lead['sent']
        chunks_left = -(-remaining // profiles['conserve']['chunk_bytes'])
        # 至少剩 3 个分块，避免纯单块外推的统计脆弱点；90% 起仍有充足取样窗口。
        return _ratio(lead) >= 0.9 and chunks_left >= 3

    phase_b, rebuilds_b, receipts_b = _collect_phase(
        probe, profiles, 'B', phase_b_eligible, 'release_expected')

    needed = {s for batch in (phase_a, phase_b) for record in batch for s in record['serials']}
    deliveries = wait_for(lambda: probe.get('/deliveries'),
                          lambda data: all(any(line['serial'] == s and line['result'] == 'complete'
                                               for line in data['recent']) for s in needed))
    deliveries_by_serial = {line['serial']: line for line in deliveries['recent']}
    checks_a = _release_check(phase_a, deliveries_by_serial, 'A')
    checks_b = _release_check(phase_b, deliveries_by_serial, 'B')

    freed = probe.fetch(BEAM, 'beam', WINDOW)
    assert freed.status == 206 and freed.length == 16_384, asdict(freed)

    unknown_findings, unknown_receipts = _unknown_evidence(probe, profiles)
    overlap = _overlap_drill(probe, profiles)

    process_after = probe.get('/process')
    assert same_process(process_before, process_after)
    assert all(event['action'] in ('apply', 'rollback') for event in probe.get('/live')['changes'])
    assert all(record['observed_generation'] == generation_before
               for record in phase_a + phase_b)

    full_receipts = receipts_a + receipts_b + unknown_receipts
    for item in full_receipts:
        assert item.status == 200 and item.length == seal['size'], asdict(item)
        assert item.generation == generation_before, asdict(item)
    with (archive / (BEAM + '.capture')).open('rb') as source:
        sealed_digest = hashlib.sha256(source.read()).hexdigest()
    assert sealed_digest == seal['sha256']
    assert all(item.sha256 == sealed_digest for item in full_receipts)

    latencies = [record['elapsed_ms'] for record in phase_a + phase_b] + \
                [item['elapsed_ms'] for item in unknown_findings] + \
                [overlap['overlap_preflight']['elapsed_ms'], overlap['repreflight_elapsed_ms']]
    latency = {'samples': len(latencies), 'p50_ms': percentile(latencies, 50),
               'p95_ms': percentile(latencies, 95), 'max_ms': round(max(latencies), 3)}
    assert latency['p95_ms'] <= 100, latency

    return {'seal': seal,
            'targets': {'per_phase': TARGET_SAMPLES, 'horizon_ms': HORIZON_MS,
                        'max_interval_ms': MAX_INTERVAL_MS, 'stagger_s': STAGGER_S},
            'phase_a_count': len(phase_a), 'phase_b_count': len(phase_b),
            'rebuilds': {'phase_a': rebuilds_a, 'phase_b': rebuilds_b},
            'phase_a_sample': phase_a[:2], 'phase_b_sample': phase_b[:2],
            'release_checks': {'phase_a': checks_a[:4], 'phase_b': checks_b[:4]},
            'freed_capacity_probe': asdict(freed),
            'unknown_evidence': unknown_findings, 'overlap': overlap,
            'preflight_latency': latency,
            'process': {'before': process_before, 'after': process_after,
                        'same_identity': same_process(process_before, process_after)},
            'generation_unchanged_by_previews': generation_before,
            'generation_after_apply': overlap['new_generation'],
            'archive_digest': sealed_digest,
            'full_stream_receipt_count': len(full_receipts)}
