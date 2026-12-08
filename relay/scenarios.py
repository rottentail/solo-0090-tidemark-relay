import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path
from time import monotonic, sleep
from urllib.parse import urlencode

BEAM = 'shelf-amulet'
DESK = 'shelf-beacon'
PROFILES = Path(__file__).resolve().parents[1] / 'profiles'

ABORT_AT = 4096
READ_OVERHEAD_BUDGET = 64 * 1024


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


def _delivery_entry(probe, serial, timeout=5):
    log = wait_for(lambda: probe.get('/deliveries'),
                   lambda data: any(line['serial'] == serial for line in data['recent']), timeout)
    return next(line for line in log['recent'] if line['serial'] == serial)


def _expect_error(probe, path, code):
    status, body = probe.request(path)
    assert status >= 400 and isinstance(body, dict) and body.get('error') == code, (path, status, body)
    return {'status': status, 'code': code, 'detail': body.get('detail')}


def _resume_path(key, ticket, offset, prefix=None, channel='beam'):
    fields = {'channel': channel, 'resume': ticket, 'offset': str(offset)}
    if prefix is not None:
        fields['prefix'] = prefix
    return f'/seals/{key}/bytes?' + urlencode(fields)


def resume(probe, archive=None):
    """r002 演练：4 KiB 后中断、原地切策略、凭证跨连接续传的完整实测。

    ``archive`` 给定临时归档目录时，额外核对保留前缀与磁盘原件一致；
    对独立运行的服务（``python -m relay``）可不传，最终拼接摘要与
    目录承诺的核对仍然完整。
    """
    seal = probe.get('/seals/' + BEAM)
    beacon = probe.get('/seals/' + DESK)
    assert seal['size'] == 8 * 2**20, seal
    assert beacon['size'] == seal['size'], '同长异片样本必须同为 8 MiB'
    remaining_after_abort = seal['size'] - ABORT_AT
    process_before = probe.get('/process')
    evidence = {'sample_bytes': seal['size'], 'abort_at': ABORT_AT,
                'read_overhead_budget': READ_OVERHEAD_BUDGET}

    # 1) 一次正式整片交付：实收到 4 KiB 后硬断链路，取得正式交付身份凭证。
    aborted, prefix = probe.abort_bytes(BEAM, ABORT_AT, channel='beam')
    assert aborted.status == 200 and aborted.length == ABORT_AT
    assert aborted.generation == 1, aborted
    assert aborted.resume_ticket.startswith('tmr_'), aborted.headers
    ticket = aborted.resume_ticket
    prefix_digest = hashlib.sha256(prefix).hexdigest()
    if archive is not None:
        with (archive / (BEAM + '.capture')).open('rb') as source:
            assert prefix == source.read(ABORT_AT), '保留的 4 KiB 必须就是封存对象前缀'
    abort_entry = _delivery_entry(probe, aborted.serial)
    assert abort_entry['result'] == 'client_gone'
    assert 0 < abort_entry['sent'] < seal['size']
    wait_for(lambda: probe.get('/live'), lambda data: not data['active'])
    evidence['abort'] = {'receipt': asdict(aborted), 'prefix_sha256': prefix_digest,
                         'delivery': abort_entry}

    # 2) 断线期间值班员在同一进程原地切换策略（steady G1 -> conserve G2）。
    generation_after = change(probe, 'conserve')
    assert generation_after == aborted.generation + 1
    assert probe.get('/live')['current']['generation'] == generation_after
    evidence['policy_switch'] = {'from_generation': aborted.generation,
                                'to_generation': generation_after,
                                'profile': profile('conserve')}

    # 3) 演练全程保留一条独立 desk 读流：完整下载同长的 shelf-beacon。
    with ThreadPoolExecutor(max_workers=2) as pool:
        desk_future = pool.submit(probe.fetch, DESK, 'desk')

        # 4) 错误请求必须明确拒绝（全部使用同一张 amulet 凭证或其伪造/变体）。
        errors = {}
        errors['same_length_other_seal'] = _expect_error(
            probe, _resume_path(DESK, ticket, ABORT_AT, prefix_digest, channel='desk'),
            'resume_seal_mismatch')
        errors['forged_ticket'] = _expect_error(
            probe, _resume_path(BEAM, 'tmr_' + '0' * 32, ABORT_AT), 'resume_ticket_unknown')
        errors['offset_past_end'] = _expect_error(
            probe, _resume_path(BEAM, ticket, seal['size'] + 1), 'resume_offset_out_of_range')
        errors['offset_malformed'] = _expect_error(
            probe, f'/seals/{BEAM}/bytes?' + urlencode({'channel': 'beam', 'resume': ticket,
                                                        'offset': '4096x'}),
            'invalid_resume_offset')
        errors['missing_ticket'] = _expect_error(
            probe, f'/seals/{BEAM}/bytes?' + urlencode({'channel': 'beam', 'offset': ABORT_AT}),
            'invalid_resume')
        errors['prefix_mismatch'] = _expect_error(
            probe, _resume_path(BEAM, ticket, ABORT_AT, '0' * 64), 'resume_prefix_mismatch')
        evidence['rejected_requests'] = errors

        # 5) 按接收端实际保留的偏移 4096 重试：精确续接，单次无再次断线。
        resumed, suffix = probe.resume_download(
            BEAM, ticket, ABORT_AT, prefix_sha256=prefix_digest, channel='beam')
        assert resumed.status == 206, resumed
        assert resumed.length == remaining_after_abort, (resumed.length, remaining_after_abort)
        assert resumed.content_range == f'bytes {ABORT_AT}-{seal["size"] - 1}/{seal["size"]}'
        assert resumed.generation == generation_after, '续传按接单时的当前代次固定'
        assert resumed.resume_ticket == ticket
        assert resumed.headers.get('X-Tide-Resume-Prefix') == 'verified'
        assembled = prefix + suffix
        assert len(assembled) == seal['size']
        assert hashlib.sha256(assembled).hexdigest() == seal['sha256'], '续接后必须是同一封存对象'
        resume_entry = _delivery_entry(probe, resumed.serial)
        assert resume_entry['result'] == 'complete'
        assert resume_entry['resume'] == ticket and resume_entry['resume_offset'] == ABORT_AT
        assert resume_entry['sent'] == remaining_after_abort
        archive_read = resume_entry['archive_read']
        overhead = archive_read - remaining_after_abort
        assert archive_read >= remaining_after_abort
        assert overhead <= READ_OVERHEAD_BUDGET, {'archive_read': archive_read, 'overhead': overhead}
        evidence['exact_resume'] = {
            'receipt': asdict(resumed), 'suffix_sha256': resumed.sha256,
            'assembled_length': len(assembled), 'assembled_sha256': seal['sha256'],
            'delivery': resume_entry, 'remaining_bytes': remaining_after_abort,
            'archive_read_by_request': archive_read, 'read_overhead_bytes': overhead,
            'overhead_budget': READ_OVERHEAD_BUDGET,
            'attribution': f"delivery#{resumed.serial} archive_read meter"}

        # 6) 重复提交同一续传请求：新连接、新租约，结果必须一致且各自可归因。
        repeated, suffix_again = probe.resume_download(
            BEAM, ticket, ABORT_AT, prefix_sha256=prefix_digest, channel='beam')
        assert repeated.status == 206 and repeated.length == remaining_after_abort
        assert repeated.serial != resumed.serial
        assert repeated.sha256 == resumed.sha256 and suffix_again == suffix
        assert hashlib.sha256(prefix + suffix_again).hexdigest() == seal['sha256']
        repeat_entry = _delivery_entry(probe, repeated.serial)
        assert repeat_entry['result'] == 'complete'
        assert repeat_entry['archive_read'] == archive_read
        evidence['duplicate_submission'] = {
            'first_serial': resumed.serial, 'repeat_serial': repeated.serial,
            'repeat_receipt': asdict(repeated), 'repeat_delivery': repeat_entry,
            'identical_suffix': suffix_again == suffix,
            'repeat_archive_read_by_request': repeat_entry['archive_read']}

        # 7) 请求偏移达到末尾（offset == size）：返回零字节完成证明与封存摘要。
        at_end, empty_body = probe.resume_download(
            BEAM, ticket, seal['size'], prefix_sha256=seal['sha256'], channel='beam')
        assert at_end.status == 200 and at_end.length == 0 and empty_body == b''
        assert at_end.resume_complete is True
        assert at_end.headers.get('X-Tide-Seal-Sha256') == seal['sha256']
        end_entry = _delivery_entry(probe, at_end.serial)
        assert end_entry['result'] == 'complete' and end_entry['sent'] == 0
        evidence['offset_at_end'] = {'receipt': asdict(at_end), 'delivery': end_entry}

        # 8) 旁路 desk 读流完整完成，摘要不变。
        desk = desk_future.result(timeout=60)
        assert desk.status == 200, desk
        assert desk.length == beacon['size'] and desk.sha256 == beacon['sha256']
        assert desk.generation == generation_after
        assert desk.resume_ticket.startswith('tmr_')
        desk_entry = _delivery_entry(probe, desk.serial)
        assert desk_entry['result'] == 'complete' and desk_entry['channel'] == 'desk'
        evidence['desk_bystander'] = {'receipt': asdict(desk), 'delivery': desk_entry}

    # 9) 用 desk 自己的同长凭证反向尝试复接 amulet：同长异片双向拒绝。
    cross_reverse = _expect_error(
        probe, _resume_path(BEAM, desk.resume_ticket, ABORT_AT, prefix_digest, channel='beam'),
        'resume_seal_mismatch')
    evidence['rejected_requests']['same_length_other_seal_reverse'] = cross_reverse

    # 10) 凭证簿记录了尝试序列；所有在途租约释放；服务进程身份始终同一实例。
    catalog = probe.get('/resumes')
    ticket_record = next(item for item in catalog['tickets'] if item['ticket'] == ticket)
    assert ticket_record['key'] == BEAM and ticket_record['size'] == seal['size']
    assert ticket_record['sha256'] == seal['sha256']
    assert {attempt['serial'] for attempt in ticket_record['attempts']} >= {resumed.serial, repeated.serial}
    evidence['resume_catalog'] = ticket_record
    wait_for(lambda: probe.get('/live'), lambda data: not data['active'])
    after = probe.get('/process')
    assert same_process(process_before, after), (process_before, after)
    deliveries = probe.get('/deliveries')
    assert deliveries['totals'].get('resume_seal_mismatch', 0) >= 2
    assert deliveries['totals'].get('resume_ticket_unknown', 0) >= 1
    evidence['process_identity'] = {'before': process_before, 'after': after,
                                     'same_instance': same_process(process_before, after)}
    evidence['delivery_totals'] = deliveries['totals']
    return evidence
