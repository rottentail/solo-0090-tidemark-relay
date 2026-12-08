"""可移植策略（schema 2）在线演练。

覆盖：
- 版本 1（含每块 65537 字节）与版本 2 等义配置的接单一致性与跨格式幂等；
- 微秒级间隔精确表达，毫秒非整数/越界输入明确拒绝且旧状态保持；
- 新旧格式混合发布后，原地回滚恢复上一份实际使用的策略文档；
- 每种格式各 20 轮，发布、回滚与 16 KiB desk 窗口交错，合法变更响应 p95；
- 旧整片交付在多次跨格式变更中于同一进程完整结束，代次与实收摘要可核对。
"""
import hashlib
from concurrent.futures import ThreadPoolExecutor
from threading import Thread
from time import sleep

from .probe import Probe
from .profile import decode
from .relay import Relay
from .scenarios import BEAM, DESK, same_process, wait_for
from .server import RelayServer

WINDOW = 16 * 1024
WINDOW_START = 1024
ROUNDS = 20
P95_LIMIT_MS = 100.0

V1_ROTATION = (
    {'schema': 1, 'name': '演练甲·65537', 'chunk_bytes': 65537, 'pause_ms': 2, 'slots': 8, 'beam': 6, 'desk': 4},
    {'schema': 1, 'name': '演练乙', 'chunk_bytes': 32768, 'pause_ms': 5, 'slots': 6, 'beam': 4, 'desk': 3},
    {'schema': 1, 'name': '演练丙', 'chunk_bytes': 16384, 'pause_ms': 9, 'slots': 10, 'beam': 8, 'desk': 5},
)
V2_ROTATION = (
    {'schema': 2, 'name': '演练甲·65537',
     'capacity': {'slots': 8, 'beam': 6, 'desk': 4},
     'delivery': {'chunk_bytes': 65537, 'pause': {'unit': 'us', 'value': 2000}}},
    {'schema': 2, 'name': '演练乙',
     'capacity': {'slots': 6, 'beam': 4, 'desk': 3},
     'delivery': {'chunk_bytes': 32768, 'pause': {'unit': 'us', 'value': 5000}}},
    {'schema': 2, 'name': '演练丙',
     'capacity': {'slots': 10, 'beam': 8, 'desk': 5},
     'delivery': {'chunk_bytes': 16384, 'pause': {'unit': 'us', 'value': 9000}}},
)
V1_STEADY = {'schema': 1, 'name': '常态交付', 'chunk_bytes': 65536, 'pause_ms': 1,
             'slots': 8, 'beam': 6, 'desk': 4}
V2_STEADY = {'schema': 2, 'name': '常态交付·便携',
             'capacity': {'slots': 8, 'beam': 6, 'desk': 4},
             'delivery': {'chunk_bytes': 65536, 'pause': {'unit': 'us', 'value': 1000}}}


def percentile(values, pct):
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, (len(ordered) * pct + 99) // 100 - 1))
    return ordered[index]


def start_service(archive, starter):
    server = RelayServer(('127.0.0.1', 0), Relay(archive, decode(starter)))
    thread = Thread(target=server.serve_forever, kwargs={'poll_interval': .02}, daemon=True)
    thread.start()
    return server, Probe(f'http://127.0.0.1:{server.server_port}')


def apply(probe, expected, doc):
    status, body, elapsed = probe.timed_request('/apply', {'expected': expected, 'profile': doc})
    assert status == 200, body
    return body, elapsed


def rollback(probe, expected):
    status, body, elapsed = probe.timed_request('/rollback', {'expected': expected})
    assert status == 200, body
    return body, elapsed


def expect_rejected(probe, doc, snapshot):
    status, body = probe.request('/apply', {'expected': snapshot['generation'], 'profile': doc})
    assert status == 422 and body['error'] == 'invalid_profile', (status, body)
    untouched = probe.get('/live')['current']
    assert untouched == snapshot, '非法配置改变了生效策略'


def format_drill(probe, docs, label):
    """20 轮交错演练：每轮一次发布、一次回滚、一个 16 KiB desk 窗口。"""
    start = probe.get('/live')['current']
    change_latency, window_latency = [], []
    for round_index in range(ROUNDS):
        doc = docs[round_index % 3]
        before = probe.get('/live')['current']
        pattern = round_index % 3
        if pattern == 1:  # 窗口 → 发布 → 回滚
            receipt = probe.fetch(BEAM, 'desk', (WINDOW_START, WINDOW_START + WINDOW))
            window_latency.append(receipt.elapsed_ms)
            window_generation = before['generation']
            applied, ms = apply(probe, before['generation'], doc)
            change_latency.append(ms)
            restored, ms = rollback(probe, applied['generation'])
            change_latency.append(ms)
        else:
            applied, ms = apply(probe, before['generation'], doc)
            change_latency.append(ms)
            if pattern == 0:  # 发布 → 窗口 → 回滚
                receipt = probe.fetch(BEAM, 'desk', (WINDOW_START, WINDOW_START + WINDOW))
                window_latency.append(receipt.elapsed_ms)
                window_generation = applied['generation']
            restored, ms = rollback(probe, applied['generation'])
            change_latency.append(ms)
            if pattern == 2:  # 发布 → 回滚 → 窗口
                receipt = probe.fetch(BEAM, 'desk', (WINDOW_START, WINDOW_START + WINDOW))
                window_latency.append(receipt.elapsed_ms)
                window_generation = restored['generation']
        # 回滚必须恢复发布前实际使用的策略文档（连同其格式）。
        assert restored['profile'] == before['profile']
        assert restored['generation'] == before['generation'] + 2
        # 窗口接单代次与接单瞬间生效代次一致，实收 16 KiB。
        assert receipt.status == 206 and receipt.length == WINDOW
        assert receipt.generation == window_generation
    end = probe.get('/live')
    assert end['current']['generation'] == start['generation'] + 2 * ROUNDS
    assert len(end['changes']) == 24  # 变更簿上限 24，旧事件被驱逐但代次连续
    assert not end['active']
    deliveries = probe.get('/deliveries')
    assert deliveries['totals'].get('complete', 0) >= ROUNDS
    p95 = percentile(change_latency, 95)
    assert p95 <= P95_LIMIT_MS, f'{label} 合法变更 p95 {p95} ms 超限'
    return {'format': label, 'rounds': ROUNDS, 'legal_changes': len(change_latency),
            'change_p95_ms': p95, 'change_max_ms': max(change_latency),
            'window_p95_ms': percentile(window_latency, 95),
            'final_generation': end['current']['generation']}


def equivalence_drill(probe):
    """v1（65537 字节块）与 v2 等义配置接单行为一致，跨格式重复发布幂等。"""
    desk_seal = probe.get('/seals/' + DESK)
    v1_doc = {'schema': 1, 'name': '六五五三七', 'chunk_bytes': 65537, 'pause_ms': 2,
              'slots': 6, 'beam': 4, 'desk': 3}
    v2_doc = {'schema': 2, 'name': '六五五三七',
              'capacity': {'slots': 6, 'beam': 4, 'desk': 3},
              'delivery': {'chunk_bytes': 65537, 'pause': {'unit': 'us', 'value': 2000}}}
    semantics = ('chunk_bytes', 'pause_us', 'slots', 'beam', 'desk')

    def same_semantics(left, right):
        return all(getattr(left, field) == getattr(right, field) for field in semantics)
    other_v2 = {'schema': 2, 'name': '过渡容量',
                'capacity': {'slots': 10, 'beam': 8, 'desk': 6},
                'delivery': {'chunk_bytes': 65537, 'pause': {'unit': 'us', 'value': 2000}}}
    g1 = probe.get('/live')['current']['generation']
    v1_live, _ = apply(probe, g1, v1_doc)
    # 原格式导入 65537 字节块：块大小边界仍为 [4096,262144]，回读保持版本 1 字段。
    assert v1_live['profile'] == v1_doc and v1_live['profile']['chunk_bytes'] == 65537

    def saturate_desk():
        # 整片在 2 ms/块 节奏下约 256 ms，足以让 4 个请求同时处于在途。
        with ThreadPoolExecutor(max_workers=4) as pool:
            return list(pool.map(lambda _: probe.fetch(DESK, 'desk'), range(4)))

    first = saturate_desk()
    assert sorted(item.status for item in first) == [200, 200, 200, 429]
    assert all(item.generation == v1_live['generation'] for item in first if item.status == 200)
    assert all(item.sha256 == desk_seal['sha256'] and item.length == desk_seal['size']
               for item in first if item.status == 200)
    bridge, _ = apply(probe, v1_live['generation'], other_v2)
    v2_live, _ = apply(probe, bridge['generation'], v2_doc)
    assert same_semantics(decode(v2_live['profile']), decode(v1_doc))  # 等义（名称允许不同）
    second = saturate_desk()
    assert sorted(item.status for item in second) == [200, 200, 200, 429]
    assert all(item.generation == v2_live['generation'] for item in second if item.status == 200)
    assert sorted(item.sha256 for item in second if item.status == 200) == \
        sorted(item.sha256 for item in first if item.status == 200)
    # 跨格式重复发布相同语义：返回原代次，当前文档保持上一次实际发布的 v2 形态。
    same, _ = apply(probe, v2_live['generation'], v1_doc)
    assert same['generation'] == v2_live['generation']
    assert same['profile'] == v2_live['profile'] == v2_doc
    # 整片节奏等义：用不同块大小做真实切换，分别让 v1、v2 形态文档实际生效后对照交付耗时。
    moved, _ = apply(probe, same['generation'], other_v2)
    v1_pace = {**v1_doc, 'chunk_bytes': 32768}
    v2_pace = {'schema': 2, 'name': v1_pace['name'],
               'capacity': {'slots': 6, 'beam': 4, 'desk': 3},
               'delivery': {'chunk_bytes': 32768, 'pause': {'unit': 'us', 'value': 2000}}}
    under_v1, _ = apply(probe, moved['generation'], v1_pace)
    assert under_v1['profile'] == v1_pace
    elapsed_under_v1_doc = probe.fetch(BEAM).elapsed_ms
    # v2 语义相同，先切到不同配置再切回，保证 v2 形态文档真正生效。
    away, _ = apply(probe, under_v1['generation'], other_v2)
    back_v2, _ = apply(probe, away['generation'], v2_pace)
    assert back_v2['profile'] == v2_pace
    elapsed_under_v2_doc = probe.fetch(BEAM).elapsed_ms
    assert max(elapsed_under_v2_doc, elapsed_under_v1_doc) < 2 * min(elapsed_under_v2_doc, elapsed_under_v1_doc) + 50
    return {'desk_quota': 3, 'accepted_each_round': 3, 'rejected_each_round': 1,
            'full_read_elapsed_ms': {'v2_document': elapsed_under_v2_doc,
                                     'v1_document': elapsed_under_v1_doc},
            'idempotent_generation': same['generation']}


def precision_drill(probe):
    """微秒精确表达不被舍入；无法精确应用或越界的输入明确拒绝。"""
    snapshot = probe.get('/live')['current']
    exact_us = {'schema': 2, 'name': '微秒精度',
                'capacity': {'slots': 4, 'beam': 2, 'desk': 2},
                'delivery': {'chunk_bytes': 8192, 'pause': {'unit': 'us', 'value': 2500}}}
    live, _ = apply(probe, snapshot['generation'], exact_us)
    assert live['profile']['delivery']['pause'] == {'unit': 'us', 'value': 2500}
    # 同值用毫秒书写：回读保留毫秒字段，且与 2000 微秒文档等义。
    ms_form = {**exact_us, 'delivery': {'chunk_bytes': 8192, 'pause': {'unit': 'ms', 'value': 2}},
               'name': '毫秒书写'}
    ms_live, _ = apply(probe, live['generation'], ms_form)
    assert ms_live['profile']['delivery']['pause'] == {'unit': 'ms', 'value': 2}
    ms_equivalent = {**exact_us, 'delivery': {'chunk_bytes': 8192, 'pause': {'unit': 'us', 'value': 2000}}}
    semantic_fields = ('chunk_bytes', 'pause_us', 'slots', 'beam', 'desk')
    assert all(getattr(decode(ms_live['profile']), f) == getattr(decode(ms_equivalent), f)
               for f in semantic_fields)
    boundary = {**exact_us, 'delivery': {'chunk_bytes': 8192, 'pause': {'unit': 'us', 'value': 100000}}}
    bound_live, _ = apply(probe, ms_live['generation'], boundary)
    assert bound_live['profile']['delivery']['pause']['value'] == 100000
    sub_ms, _ = apply(probe, bound_live['generation'],
                      {**exact_us, 'delivery': {'chunk_bytes': 8192, 'pause': {'unit': 'us', 'value': 1}}})
    assert sub_ms['profile']['delivery']['pause']['value'] == 1

    def v2(pause=None, chunk=8192, capacity=None, name='拒绝演练'):
        return {'schema': 2, 'name': name,
                'capacity': capacity or {'slots': 4, 'beam': 2, 'desk': 2},
                'delivery': {'chunk_bytes': chunk,
                             'pause': pause if pause is not None else {'unit': 'us', 'value': 100}}}

    current = probe.get('/live')['current']
    invalid_docs = [
        v2({'unit': 'ms', 'value': 1.5}),           # 毫秒非整数：禁止静默舍入
        v2({'unit': 'ms', 'value': 2.0}),           # 浮点即使整值也拒绝
        v2({'unit': 'us', 'value': 100001}),        # 超上限
        v2({'unit': 'us', 'value': -1}),            # 越界
        v2({'unit': 'us', 'value': True}),          # 布尔冒充整数
        v2({'unit': 'ns', 'value': 100}),           # 未知单位
        v2({'unit': 'us', 'value': '100'}),         # 字符串数字
        v2(chunk=4095), v2(chunk=262145),
        v2(capacity={'slots': 25, 'beam': 2, 'desk': 2}),
        v2(capacity={'slots': 4, 'beam': 5, 'desk': 2}),   # 通道额度超过全局
        v2(capacity={'slots': True, 'beam': 2, 'desk': 2}),  # 布尔冒充整数
        v2(capacity={'slots': 4.0, 'beam': 2, 'desk': 2}),   # 浮点即使整值也拒绝
        v2(capacity={'slots': 4, 'beam': 2, 'desk': 2, 'extra': 1}),
        v2(name='   '),
        {'schema': 2, 'name': '单位为空', 'capacity': {'slots': 4, 'beam': 2, 'desk': 2},
         'delivery': {'chunk_bytes': 8192, 'pause': {'unit': None, 'value': 100}}},
        {'schema': 2, 'name': '超大整数', 'capacity': {'slots': 4, 'beam': 2, 'desk': 2},
         'delivery': {'chunk_bytes': 8192, 'pause': {'unit': 'us', 'value': 10**12}}},
        {'schema': 3, 'name': '未知版本', 'capacity': {'slots': 4, 'beam': 2, 'desk': 2},
         'delivery': {'chunk_bytes': 8192, 'pause': {'unit': 'us', 'value': 100}}},
        {'schema': 2, 'name': '多余字段', 'capacity': {'slots': 4, 'beam': 2, 'desk': 2},
         'delivery': {'chunk_bytes': 8192, 'pause': {'unit': 'us', 'value': 100}}, 'extra': 1},
        {'schema': 2, 'name': '缺字段', 'capacity': {'slots': 4, 'beam': 2, 'desk': 2}},
        {'schema': 2, 'name': '结构错误', 'capacity': [],
         'delivery': {'chunk_bytes': 8192, 'pause': {'unit': 'us', 'value': 100}}},
        {'schema': 1, 'name': 'v1 浮点', 'chunk_bytes': 8192, 'pause_ms': 1.5,
         'slots': 4, 'beam': 2, 'desk': 2},
        {'schema': 1, 'name': 'v1 越界', 'chunk_bytes': 8192, 'pause_ms': 101,
         'slots': 4, 'beam': 2, 'desk': 2},
        {'schema': 1, 'name': 'v1 块越界', 'chunk_bytes': 4095, 'pause_ms': 1,
         'slots': 4, 'beam': 2, 'desk': 2},
        ['not', 'an', 'object'], None, 'schema-2',
    ]
    for doc in invalid_docs:
        expect_rejected(probe, doc, current)
    # 旧代次发布保持 409，且状态不动。
    stale_status, stale_body = probe.request('/apply', {'expected': current['generation'] - 1,
                                                        'profile': exact_us})
    assert stale_status == 409 and stale_body['error'] == 'revision_conflict'
    assert probe.get('/live')['current'] == current
    return {'rejected_inputs': len(invalid_docs), 'preserved_generation': current['generation'],
            'smallest_pause_us': 1}


def mixed_rollback(probe):
    """新旧格式混合发布，回滚始终恢复上一份实际使用的策略文档。"""
    start = probe.get('/live')['current']
    v1_doc = V1_ROTATION[1]
    v2_doc = V2_ROTATION[2]
    g = start['generation']
    first, _ = apply(probe, g, v1_doc)
    second, _ = apply(probe, first['generation'], v2_doc)
    back_one, _ = rollback(probe, second['generation'])
    assert back_one['profile'] == v1_doc and back_one['generation'] == second['generation'] + 1
    back_two, _ = rollback(probe, back_one['generation'])
    assert back_two['profile'] == v2_doc  # 回滚链：上一份实际使用的是首次发布的 v2 文档
    v2a = V2_ROTATION[0]
    v1a = {**V1_ROTATION[0], 'pause_ms': 3}  # 与 v2a（2000 us）语义不同，确保真实换版
    third, _ = apply(probe, back_two['generation'], v2a)
    fourth, _ = apply(probe, third['generation'], v1a)
    assert fourth['generation'] == third['generation'] + 1  # 两份文档语义不同，必须真实换版
    restored, _ = rollback(probe, fourth['generation'])
    assert restored['profile'] == v2a
    # 旧代次回滚冲突，不改变状态。
    conflict_status, conflict = probe.request('/rollback', {'expected': restored['generation'] - 1})
    assert conflict_status == 409 and conflict['error'] == 'revision_conflict'
    assert probe.get('/live')['current']['generation'] == restored['generation']
    return {'rollbacks': 3, 'restored_profiles': ['v1', 'v2', 'v2'],
            'final_generation': restored['generation']}


def cross_change_full(probe, archive):
    """整片交付跨越多次新旧格式变更，在同一进程按接单代次完整结束。"""
    slow = {'schema': 1, 'name': '慢节奏', 'chunk_bytes': 4096, 'pause_ms': 2,
            'slots': 8, 'beam': 6, 'desk': 4}
    initial = probe.get('/live')['current']
    ready, _ = apply(probe, initial['generation'], slow)
    process_before = probe.get('/process')
    seal = probe.get('/seals/' + BEAM)
    worker = ThreadPoolExecutor(max_workers=1)
    future = worker.submit(probe.fetch, BEAM)
    live = wait_for(lambda: probe.get('/live'), lambda data: len(data['active']) == 1)
    admitted = live['active'][0]
    assert admitted['generation'] == ready['generation'] and admitted['expected'] == seal['size']
    changes = (V2_ROTATION[0], V1_ROTATION[2], V2_ROTATION[1], V1_ROTATION[0], V2_ROTATION[2])
    generation = ready['generation']
    while not future.done():
        for doc in changes:
            if future.done():
                break
            updated, _ = apply(probe, generation, doc)
            generation = updated['generation']
            if future.done():
                break
            restored, _ = rollback(probe, generation)
            generation = restored['generation']
            sleep(0.2)
    receipt = future.result()
    worker.shutdown()
    with (archive / (BEAM + '.capture')).open('rb') as source:
        expected_digest = hashlib.sha256(source.read()).hexdigest()
    assert receipt.status == 200 and receipt.length == seal['size']
    assert receipt.sha256 == expected_digest == seal['sha256']
    assert receipt.generation == admitted['generation']  # 在途流锁定接单代次
    end_live = probe.get('/live')
    assert not end_live['active'] and end_live['current']['generation'] > admitted['generation']
    entry = next(line for line in probe.get('/deliveries')['recent'] if line['serial'] == receipt.serial)
    assert entry['result'] == 'complete' and entry['sent'] == entry['expected'] == seal['size']
    assert entry['generation'] == admitted['generation']
    process_after = probe.get('/process')
    assert same_process(process_before, process_after)
    return {'serial': receipt.serial, 'admitted_generation': admitted['generation'],
            'final_generation': end_live['current']['generation'], 'bytes': receipt.length,
            'sha256': receipt.sha256, 'elapsed_ms': receipt.elapsed_ms}


def run(archive):
    # 每种格式独立进程内演练 20 轮，起点分别为该格式的策略文档。
    v1_server, v1_probe = start_service(archive, V1_STEADY)
    try:
        v1_rounds = format_drill(v1_probe, V1_ROTATION, 'schema-1')
    finally:
        v1_server.shutdown()
    v2_server, v2_probe = start_service(archive, V2_STEADY)
    try:
        v2_rounds = format_drill(v2_probe, V2_ROTATION, 'schema-2')
    finally:
        v2_server.shutdown()

    server, probe = start_service(archive, V1_STEADY)
    try:
        return {
            'rounds': [v1_rounds, v2_rounds],
            'equivalence': equivalence_drill(probe),
            'precision': precision_drill(probe),
            'mixed_rollback': mixed_rollback(probe),
            'cross_change_full_delivery': cross_change_full(probe, archive),
            'p95_limit_ms': P95_LIMIT_MS,
        }
    finally:
        server.shutdown()
