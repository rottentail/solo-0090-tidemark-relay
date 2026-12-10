"""r013 接单流程演练（真实 HTTP 接收端 + 可核对证据包）。

场景严格对应任务单：

* 第一轮（自然释放）：介质保护档（conserve，beam 额度 2）下两条 8 MiB
  shelf-amulet 整片在途；首条服务端已发送至少 90% 且两条仍占额度时，
  经同一字节入口交错提交 16 个 16 KiB beam 窗口（含封存末尾窗口），
  等待两条整片自然释放额度后由等待席依次接单交付。
* 第二轮（原地扩容）：两条新整片刚接齐后，第三条整片与第一批 8 个窗口
  先进入等待席；发布前另发一笔请求并在其尚未接单时主动断开；随后在
  同一进程把介质保护档原地发布为常态档（steady，beam 6 / slots 8），
  第二批 8 个窗口继续到达。第三条整片必须在发布确认后 500 ms 内拿到
  新代次接单响应。
* 对照：另起满载（两条整片占满 beam）并让饱和持续超过 500 ms 预算，
  提交的窗口必须在发出后 500 ms 内收到明确的 admission_timeout。

所有字节摘要由客户端对真实套接字实收内容计算，并与目录摘要、归档文件
独立哈希以及服务端交付簿/等待队列事件交叉核对。输出 JSON 证据包与
Markdown 摘要；任一硬性门槛不满足时进程以状态码 1 退出。

用法：
  python3 -m relay.drill                      # 自举隔离服务（临时/证据目录归档）
  python3 -m relay.drill --url http://127.0.0.1:8167 \
      --archive /workspace/.tidemark-archive  # 对接已在运行的真实服务
"""

import argparse
import hashlib
import http.client
import json
import math
import select
import socket
import struct
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from threading import Thread
from time import monotonic, monotonic_ns
from urllib.parse import urlencode, urlsplit

from .probe import Probe
from .profile import decode
from .relay import Relay
from .seed import seed
from .server import RelayServer

ROOT = Path(__file__).resolve().parents[1]
PROFILES_DIR = ROOT / 'profiles'
EVIDENCE_DIR = ROOT / 'evidence'

KEY = 'shelf-amulet'
SIZE = 8 * 2**20          # 两条/三条 8 MiB 整片
WINDOW = 16 * 1024        # 16 KiB 短窗
N_WINDOWS = 16
P95_LIMIT_MS = 500.0
TIMEOUT_LIMIT_MS = 500.0
SERVER_WAIT_MS = 420      # 服务端等待预算，留足客户端 500 ms 余量
ROUND2_BATCH_A = 8


# --------------------------------------------------------------------------- #
# 通用工具
# --------------------------------------------------------------------------- #

def window_starts():
    """16 个均匀交错的 16 KiB 窗口起点，最后一个严格取封存末尾。"""
    starts = [i * (SIZE - WINDOW) // (N_WINDOWS - 1) for i in range(N_WINDOWS)]
    starts[-1] = SIZE - WINDOW
    return starts


def percentile(values, pct):
    if not values:
        return None
    ordered = sorted(values)
    position = (pct / 100.0) * (len(ordered) - 1)
    low = math.floor(position)
    high = math.ceil(position)
    if low == high:
        return round(ordered[low], 3)
    return round(ordered[low] * (high - position) + ordered[high] * (position - low), 3)


def wait_until(read, predicate, timeout=8.0, interval=0.005):
    deadline = monotonic() + timeout
    last = None
    while monotonic() < deadline:
        try:
            value = read()
            if predicate(value):
                return value
            last = value
        except Exception as error:  # 服务尚未就绪等
            last = error
        time.sleep(interval)
    raise RuntimeError(f'等待运行态条件超时（{timeout}s），最后状态: {last!r}')


def load_profile(name_or_path):
    candidate = Path(name_or_path)
    path = candidate if candidate.suffix == '.json' and candidate.is_file() else PROFILES_DIR / f'{name_or_path}.json'
    return json.loads(path.read_text(encoding='utf-8'))


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as handle:
        for block in iter(lambda: handle.read(1 << 20), b''):
            digest.update(block)
    return digest.hexdigest()


def archive_range_sha(archive, start, end):
    with (Path(archive) / f'{KEY}.capture').open('rb') as handle:
        handle.seek(start)
        return hashlib.sha256(handle.read(end - start)).hexdigest()


def proc_identity(probe):
    sample = probe.get('/process')
    return {'pid': sample.get('pid'), 'boot_id': sample.get('boot_id'),
            'start_ticks': sample.get('start_ticks'), 'status': sample.get('status'),
            'threads': sample.get('threads'), 'rss_bytes': sample.get('rss_bytes'),
            'io_rchar': (sample.get('io') or {}).get('rchar'),
            'captured_ns': sample.get('captured_ns')}


def identity_same(before, after):
    return all(before.get(field) == after.get(field)
               for field in ('pid', 'boot_id', 'start_ticks'))


def os_process_crosscheck(identity):
    """用 /proc 独立核对 /process 给出的进程启动身份（Linux）。"""
    pid = identity.get('pid')
    if not pid or not Path('/proc').is_dir():
        return {'checked': False}
    try:
        stat = Path(f'/proc/{pid}/stat').read_text()
        fields = stat.rsplit(')', 1)[1].split()
        start_ticks = int(fields[19])
        cmdline = Path(f'/proc/{pid}/cmdline').read_bytes().replace(b'\0', b' ').decode().strip()
        return {'checked': True, 'os_pid': pid, 'os_start_ticks': start_ticks,
                'cmdline': cmdline, 'start_ticks_matches': start_ticks == identity.get('start_ticks')}
    except OSError as error:
        return {'checked': True, 'error': str(error)}


# --------------------------------------------------------------------------- #
# 带分段时刻的真实 HTTP 客户端
# --------------------------------------------------------------------------- #

@dataclass
class Timed:
    tag: str
    kind: str
    start: int | None
    end: int | None
    t_call_ns: int = 0
    t_connect_ns: int = 0
    t_send_ns: int = 0
    t_headers_ns: int = 0
    t_last_ns: int = 0
    status: int | None = None
    error_code: str | None = None
    error_extra: dict | None = None
    generation: int | None = None
    serial: int | None = None
    content_range: str = ''
    length: int = 0
    sha256: str | None = None
    client_error: str | None = None

    @property
    def admit_ms(self):
        return round((self.t_headers_ns - self.t_send_ns) / 1_000_000, 3) if self.t_headers_ns and self.t_send_ns else None

    @property
    def total_ms(self):
        return round((self.t_last_ns - self.t_send_ns) / 1_000_000, 3) if self.t_last_ns and self.t_send_ns else None

    def to_dict(self):
        data = asdict(self)
        data['admit_ms'] = self.admit_ms
        data['total_ms'] = self.total_ms
        return data


def timed_fetch(host, port, tag, kind, start=None, end=None, timeout=15):
    """Execute one real GET; timestamps separate 发出 / 接单响应 / 实收末字节。"""
    query = {'channel': 'beam'}
    if start is not None:
        query['start'] = str(start)
        query['end'] = str(end)
    url = f'/tide/v1/seals/{KEY}/bytes?' + urlencode(query)
    record = Timed(tag=tag, kind=kind, start=start, end=end, t_call_ns=monotonic_ns())
    connection = http.client.HTTPConnection(host, port, timeout=timeout)
    digest = hashlib.sha256()
    try:
        connection.connect()
        record.t_connect_ns = monotonic_ns()
        record.t_send_ns = monotonic_ns()
        connection.request('GET', url, headers={'X-Tide-Wait-Tag': tag})
        response = connection.getresponse()
        record.t_headers_ns = monotonic_ns()
        record.status = response.status
        record.generation = int(response.getheader('X-Tide-Generation') or 0) or None
        record.serial = int(response.getheader('X-Tide-Stream') or 0) or None
        record.content_range = response.getheader('Content-Range', '') or ''
        if response.status >= 400:
            body = response.read()
            record.t_last_ns = monotonic_ns()
            record.length = len(body)
            try:
                payload = json.loads(body.decode('utf-8'))
                record.error_code = payload.get('error')
                record.error_extra = {k: v for k, v in payload.items()
                                      if k not in ('error', 'detail')}
            except (ValueError, UnicodeDecodeError):
                record.error_code = f'http_{response.status}'
            return record
        while True:
            chunk = response.read(65_536)
            if not chunk:
                break
            record.length += len(chunk)
            digest.update(chunk)
        record.t_last_ns = monotonic_ns()
        record.sha256 = digest.hexdigest()
        return record
    except Exception as error:  # 记录为客户端异常，交由门槛判定
        record.client_error = f'{type(error).__name__}: {error}'
        if not record.t_last_ns:
            record.t_last_ns = monotonic_ns()
        return record
    finally:
        connection.close()


class RawProbe:
    """A request sent before publish that is actively disconnected pre-admission."""

    def __init__(self, host, port, tag):
        self.tag = tag
        self.sock = socket.create_connection((host, port), timeout=5)
        self.t_connect_ns = monotonic_ns()
        path = f'/tide/v1/seals/{KEY}/bytes?channel=beam'
        request = (f'GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\n'
                   'Connection: close\r\n'
                   f'X-Tide-Wait-Tag: {tag}\r\n\r\n').encode('ascii')
        self.t_send_ns = monotonic_ns()
        self.sock.sendall(request)
        self.t_disconnect_ns = None
        self.early_response = False

    def check_early_response(self):
        ready = select.select([self.sock], [], [], 0.0)[0]
        self.early_response = bool(ready)
        return self.early_response

    def disconnect(self):
        # SO_LINGER {1,0} => abortive close (RST), same active-disconnect shape
        # as the project's interruption drill.
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
        self.sock.close()
        self.t_disconnect_ns = monotonic_ns()


# --------------------------------------------------------------------------- #
# 环境
# --------------------------------------------------------------------------- #

@dataclass
class Env:
    label: str
    probe: Probe
    host: str
    port: int
    archive: Path
    server: RelayServer | None = None
    thread: Thread | None = None

    def live(self):
        return self.probe.get('/live')

    def close(self):
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
        if self.thread is not None:
            self.thread.join(timeout=5)


def boot_self(label, archive, profile_data):
    server = RelayServer(('127.0.0.1', 0), Relay(archive, decode(profile_data)))
    thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.02}, daemon=True)
    thread.start()
    port = server.server_address[1]
    probe = Probe(f'http://127.0.0.1:{port}')
    wait_until(lambda: probe.get('/live'), lambda data: 'current' in data, timeout=8)
    return Env(label=label, probe=probe, host='127.0.0.1', port=port,
               archive=Path(archive), server=server, thread=thread)


def attach_url(label, url, archive):
    parts = urlsplit(url)
    probe = Probe(url)
    wait_until(lambda: probe.get('/live'), lambda data: 'current' in data, timeout=8)
    return Env(label=label, probe=probe, host=parts.hostname or '127.0.0.1',
               port=parts.port or 80, archive=Path(archive))


def apply_profile(env, profile_data, expected):
    started = monotonic_ns()
    status, body = env.probe.request('/apply', {'expected': expected, 'profile': profile_data})
    confirmed = monotonic_ns()
    if status != 200:
        raise RuntimeError(f'发布策略失败: status={status} body={body}')
    return {'status': status, 'generation_before': expected,
            'generation_after': body['generation'], 'profile_name': body['profile']['name'],
            'apply_send_ns': started, 'apply_confirmed_ns': confirmed,
            'apply_rtt_ms': round((confirmed - started) / 1_000_000, 3)}


# --------------------------------------------------------------------------- #
# 核对与分类
# --------------------------------------------------------------------------- #

def evaluate_window(record, archive, starts):
    start, end = record.start, record.end
    expected_sha = archive_range_sha(archive, start, end)
    expected_range = f'bytes {start}-{end - 1}/{SIZE}'
    digest_ok = record.sha256 == expected_sha
    range_header_ok = record.content_range == expected_range
    length_ok = record.length == WINDOW
    if record.client_error:
        classification = 'client_error'
    elif record.status in (200, 206) and digest_ok and length_ok and range_header_ok:
        classification = 'complete'
    elif record.status == 429 and record.error_code == 'admission_timeout':
        classification = 'timeout'
    elif record.status in (200, 206):
        classification = 'incorrect_bytes'
    else:
        classification = 'error'
    return {**record.to_dict(), 'expected_range_sha256': expected_sha,
            'expected_content_range': expected_range,
            'digest_match': digest_ok, 'range_header_match': range_header_ok,
            'classification': classification}


def evaluate_full(record, seal, archive):
    file_sha = sha256_file(Path(archive) / f'{KEY}.capture')
    catalog_sha = seal['sha256']
    digest_ok = record.sha256 == catalog_sha == file_sha
    length_ok = record.length == SIZE and seal['size'] == SIZE
    if record.client_error:
        classification = 'client_error'
    elif record.status == 200 and digest_ok and length_ok:
        classification = 'complete'
    elif record.status == 429 and record.error_code == 'admission_timeout':
        classification = 'timeout'
    else:
        classification = 'error'
    return {**record.to_dict(), 'catalog_sha256': catalog_sha, 'archive_file_sha256': file_sha,
            'summary_match': digest_ok and length_ok, 'classification': classification}


def queue_events_for(live, tag=None, kind=None):
    events = live.get('queue_events', [])
    return [event for event in events
            if (tag is None or event.get('tag') == tag)
            and (kind is None or event.get('kind') == kind)]


def delivery_by_serial(probe):
    snapshot = probe.get('/deliveries')
    return snapshot['totals'], {row['serial']: row for row in snapshot['recent']}


def window_metrics(windows):
    complete = [w for w in windows if w['classification'] == 'complete']
    totals = [w['total_ms'] for w in complete if w['total_ms'] is not None]
    admits = [w['admit_ms'] for w in complete if w['admit_ms'] is not None]
    return {'submitted': len(windows), 'complete': len(complete),
            'timeout': sum(1 for w in windows if w['classification'] == 'timeout'),
            'disconnected': sum(1 for w in windows if w['classification'] == 'disconnected'),
            'other': sum(1 for w in windows if w['classification'] not in ('complete', 'timeout', 'disconnected')),
            'p95_send_to_last_ms': percentile(totals, 95),
            'max_send_to_last_ms': round(max(totals), 3) if totals else None,
            'p95_send_to_headers_ms': percentile(admits, 95),
            'max_send_to_headers_ms': round(max(admits), 3) if admits else None}


def gate_block(metrics, extra=None):
    gates = {
        'at_least_15_complete': metrics['complete'] >= 15,
        'p95_send_to_last_le_500_ms': (metrics['p95_send_to_last_ms'] is not None
                                      and metrics['p95_send_to_last_ms'] <= P95_LIMIT_MS),
        'all_complete_within_500_ms': (metrics['max_send_to_last_ms'] is not None
                                      and metrics['max_send_to_last_ms'] <= P95_LIMIT_MS),
    }
    if extra:
        gates.update(extra)
    gates['passed'] = all(gates.values())
    return gates


# --------------------------------------------------------------------------- #
# 第一轮：自然释放
# --------------------------------------------------------------------------- #

def run_round1(env, seal):
    print('[r013] 第一轮：自然释放轮 ...', flush=True)
    before = proc_identity(env.probe)
    starts = window_starts()
    pool = ThreadPoolExecutor(max_workers=24)
    try:
        full_1 = pool.submit(timed_fetch, env.host, env.port, 'r1-full-1', 'full')
        time.sleep(0.03)
        full_2 = pool.submit(timed_fetch, env.host, env.port, 'r1-full-2', 'full')
        wait_until(lambda: env.live(), lambda d: sum(
            1 for a in d['active'] if a['channel'] == 'beam' and a['expected'] == SIZE) >= 2, timeout=6)

        trigger_live = wait_until(
            lambda: env.live(),
            lambda d: (lambda beam: len(beam) == 2
                       and max(a['sent'] for a in beam) >= 0.9 * SIZE)(
                [a for a in d['active'] if a['channel'] == 'beam' and a['expected'] == SIZE]),
            timeout=8)
        beam = sorted((a for a in trigger_live['active']
                       if a['channel'] == 'beam' and a['expected'] == SIZE),
                      key=lambda a: -a['sent'])
        trigger = {'captured_ns': trigger_live['captured_ns'],
                   'threshold_ratio': 0.9,
                   'leases': [{'serial': a['serial'], 'generation': a['generation'],
                               'sent': a['sent'], 'ratio': round(a['sent'] / SIZE, 4)} for a in beam]}

        submit_ns = monotonic_ns()
        window_futures = [
            pool.submit(timed_fetch, env.host, env.port, f'r1-w{i:02d}', 'window', start, start + WINDOW)
            for i, start in enumerate(starts)]
        window_records = [future.result(timeout=20) for future in window_futures]
        windows_done_ns = monotonic_ns()
        full_records = [full_1.result(timeout=25), full_2.result(timeout=25)]
    finally:
        pool.shutdown(wait=True)

    after = proc_identity(env.probe)
    windows = [evaluate_window(record, env.archive, starts) for record in window_records]
    fulls = [evaluate_full(record, seal, env.archive) for record in full_records]
    metrics = window_metrics(windows)

    totals, by_serial = delivery_by_serial(env.probe)
    server_crosscheck = []
    for full in fulls:
        row = by_serial.get(full['serial'])
        server_crosscheck.append({'tag': full['tag'], 'serial': full['serial'],
                                  'server_result': row['result'] if row else None,
                                  'server_generation': row['generation'] if row else None,
                                  'server_sent': row['sent'] if row else None,
                                  'server_expected': row['expected'] if row else None,
                                  'client_summary_match': full['summary_match']})
    window_queue_crosscheck = []
    live_after = env.live()
    for window in windows:
        admitted_events = queue_events_for(live_after, window['tag'], 'admitted')
        window_queue_crosscheck.append({
            'tag': window['tag'], 'client_serial': window['serial'],
            'queue_admit_events': [{'wid': e['wid'], 'serial': e.get('serial'),
                                    'generation': e.get('generation'), 'wait_ms': e.get('wait_ms')}
                                   for e in admitted_events]})

    identity_ok = identity_same(before, after)
    gates = gate_block(metrics, {
        'two_full_summaries_verified': all(f['summary_match'] for f in fulls) and len(fulls) == 2,
        'tail_window_correct': next(w for w in windows if w['tag'] == 'r1-w15')['classification'] == 'complete',
        'process_identity_unchanged': identity_ok,
    })
    result = {'round': 'round1_natural_release', 'title': '自然释放轮',
              'started_profile': '介质保护档 / conserve (beam=2, slots=4)',
              'process_before': before, 'process_after': after,
              'process_identity_same': identity_ok,
              'os_crosscheck_before': os_process_crosscheck(before),
              'trigger': trigger,
              'window_submit_ns': submit_ns, 'windows_done_ns': windows_done_ns,
              'window_set': [{'tag': f'r1-w{i:02d}', 'start': s, 'end': s + WINDOW,
                              'is_sealed_tail': i == N_WINDOWS - 1} for i, s in enumerate(starts)],
              'full_slices': fulls, 'server_full_crosscheck': server_crosscheck,
              'windows': windows, 'window_queue_crosscheck': window_queue_crosscheck,
              'delivery_totals_at_end': totals, 'metrics': metrics, 'gates': gates}
    print(f"[r013] 第一轮完成: 完整 {metrics['complete']}/16, "
          f"p95={metrics['p95_send_to_last_ms']}ms max={metrics['max_send_to_last_ms']}ms "
          f"gates.passed={gates['passed']}", flush=True)
    return result


# --------------------------------------------------------------------------- #
# 第二轮：发布常态档原地扩容 + 断开探针
# --------------------------------------------------------------------------- #

def run_round2(env, seal, steady_profile):
    print('[r013] 第二轮：原地扩容轮 ...', flush=True)
    before = proc_identity(env.probe)
    live0 = env.live()
    base_generation = live0['current']['generation']
    conserve_profile = load_profile('conserve')
    normalized = apply_profile(env, conserve_profile, base_generation)
    protect_generation = normalized['generation_after']

    starts = window_starts()
    pool = ThreadPoolExecutor(max_workers=32)
    probe_info = {}
    try:
        pair_a = pool.submit(timed_fetch, env.host, env.port, 'r2-pair-a', 'full')
        pair_b = pool.submit(timed_fetch, env.host, env.port, 'r2-pair-b', 'full')
        pair_live = wait_until(lambda: env.live(), lambda d: sum(
            1 for a in d['active'] if a['channel'] == 'beam' and a['expected'] == SIZE
            and a['generation'] == protect_generation) >= 2, timeout=6)
        pair_snapshot = [{'serial': a['serial'], 'generation': a['generation'], 'sent': a['sent']}
                         for a in pair_live['active']
                         if a['channel'] == 'beam' and a['expected'] == SIZE]

        third = pool.submit(timed_fetch, env.host, env.port, 'r2-third-full', 'full')
        batch_a = [pool.submit(timed_fetch, env.host, env.port, f'r2-w{i:02d}', 'window',
                               starts[i], starts[i] + WINDOW)
                   for i in range(ROUND2_BATCH_A)]
        expected_waiting = {'r2-third-full'} | {f'r2-w{i:02d}' for i in range(ROUND2_BATCH_A)}
        queue_ready = wait_until(
            lambda: env.live(),
            lambda d: expected_waiting <= {w.get('tag') for w in d['waiting']}, timeout=6)
        waiting_before_publish = queue_ready['waiting']

        # 发布前另发一笔请求，确认它进入等待席且未接单，然后主动断开。
        raw = RawProbe(env.host, env.port, 'r2-disconnect-probe')
        probe_queued_live = wait_until(
            lambda: env.live(),
            lambda d: next((w for w in d['waiting'] if w.get('tag') == 'r2-disconnect-probe'), None) is not None,
            timeout=3)
        probe_queue_entry = next(w for w in probe_queued_live['waiting']
                                 if w.get('tag') == 'r2-disconnect-probe')
        early_response = raw.check_early_response()
        raw.disconnect()
        probe_info = {'tag': raw.tag, 't_send_ns': raw.t_send_ns,
                      't_disconnect_ns': raw.t_disconnect_ns,
                      'queued_queue_entry': probe_queue_entry,
                      'response_bytes_before_disconnect': early_response,
                      'client_initiated_active_disconnect': True}

        # 同一进程原地发布常态档；确认时刻是 500 ms 计时起点。
        publish = apply_profile(env, steady_profile, protect_generation)
        new_generation = publish['generation_after']

        batch_b = [pool.submit(timed_fetch, env.host, env.port, f'r2-w{i:02d}', 'window',
                               starts[i], starts[i] + WINDOW)
                   for i in range(ROUND2_BATCH_A, N_WINDOWS)]
        window_records = [future.result(timeout=20)
                          for future in batch_a + batch_b]
        third_record = third.result(timeout=25)
        pair_records = [pair_a.result(timeout=30), pair_b.result(timeout=30)]

        # 给服务端一个轮询周期落盘断开事件，再取队列交叉核对。
        time.sleep(0.15)
    finally:
        pool.shutdown(wait=True)

    after = proc_identity(env.probe)
    windows = [evaluate_window(record, env.archive, starts) for record in window_records]
    third_full = evaluate_full(third_record, seal, env.archive)
    pair_fulls = [evaluate_full(record, seal, env.archive) for record in pair_records]
    all_fulls = pair_fulls + [third_full]
    metrics = window_metrics(windows)

    live_after = env.live()
    probe_events = queue_events_for(live_after, 'r2-disconnect-probe')
    probe_admitted = [e for e in probe_events if e['kind'] == 'admitted']
    probe_remaining = [w for w in live_after['waiting'] if w.get('tag') == 'r2-disconnect-probe']
    totals, by_serial = delivery_by_serial(env.probe)
    probe_in_book = [row for row in by_serial.values() if row.get('tag') == 'r2-disconnect-probe']
    probe_crosscheck = {
        **probe_info,
        'server_queue_events': probe_events,
        'server_admitted_events': probe_admitted,
        'still_in_waiting_after_publish': probe_remaining,
        'delivery_book_rows_with_probe_tag': probe_in_book,
        'did_not_become_delivery': (len(probe_admitted) == 0 and not probe_remaining
                                    and not probe_in_book),
        'consumed_serial': (probe_admitted[0].get('serial') if probe_admitted else None),
    }

    # 后续请求的接单机会：客户端拿到的每个 serial 都能在交付簿中按 tag 对上，
    # 且服务端结局为 complete；无论该请求是经等待席接单还是发布后走快路径。
    opportunity_checks = []
    expected_tags = ['r2-third-full'] + [f'r2-w{i:02d}' for i in range(N_WINDOWS)]
    client_by_tag = {w['tag']: w for w in windows}
    client_by_tag['r2-third-full'] = third_full
    for tag in expected_tags:
        client_rec = client_by_tag[tag]
        client_serial = client_rec.get('serial')
        server_row = by_serial.get(client_serial) if client_serial else None
        events = queue_events_for(live_after, tag, 'admitted')
        opportunity_checks.append({
            'tag': tag,
            'client_serial': client_serial,
            'client_generation': client_rec.get('generation'),
            'queue_admit_events': [{'wid': e['wid'], 'serial': e.get('serial'),
                                    'generation': e.get('generation'), 'wait_ms': e.get('wait_ms')}
                                   for e in events],
            'server_delivery': None if server_row is None else {
                'serial': server_row['serial'], 'tag': server_row.get('tag'),
                'generation': server_row['generation'], 'result': server_row['result'],
                'sent': server_row['sent'], 'expected': server_row['expected']},
            'server_tag_matches': bool(server_row and server_row.get('tag') == tag),
            'server_result_complete': bool(server_row and server_row['result'] == 'complete'),
            'admission_observed': bool(client_serial and (events or server_row)),
        })
    opportunities_ok = all(item['client_serial'] and item['server_tag_matches']
                           and item['server_result_complete'] and item['admission_observed']
                           for item in opportunity_checks)

    publish_confirmed_to_third_ms = (round((third_record.t_headers_ns - publish['apply_confirmed_ns']) / 1_000_000, 3)
                                     if third_record.t_headers_ns else None)
    publish_send_to_third_ms = (round((third_record.t_headers_ns - publish['apply_send_ns']) / 1_000_000, 3)
                                if third_record.t_headers_ns else None)
    # 服务端在 apply 临界区内 notify 唤醒等待者，接单响应头可能比 apply 响应
    # 被客户端读完早数毫秒；以“确认后不超过 500ms”为门槛，负值视为同刻达成。
    third_after_confirm_ok = (publish_confirmed_to_third_ms is not None
                              and publish_confirmed_to_third_ms <= P95_LIMIT_MS)
    third_new_generation = third_full['generation'] == new_generation
    identity_ok = identity_same(before, after)

    full_crosscheck = []
    for full in all_fulls:
        row = by_serial.get(full['serial'])
        full_crosscheck.append({'tag': full['tag'], 'serial': full['serial'],
                                'client_generation': full['generation'],
                                'server_result': row['result'] if row else None,
                                'server_generation': row['generation'] if row else None,
                                'server_sent': row['sent'] if row else None,
                                'summary_match': full['summary_match']})

    gates = gate_block(metrics, {
        'third_full_new_generation': third_new_generation,
        'third_full_admitted_within_500ms_after_publish': third_after_confirm_ok,
        'three_full_summaries_verified': all(f['summary_match'] for f in all_fulls) and len(all_fulls) == 3,
        'disconnect_probe_not_delivered': probe_crosscheck['did_not_become_delivery'],
        'disconnect_probe_did_not_consume_serial': probe_crosscheck['consumed_serial'] is None,
        'subsequent_requests_got_admission': opportunities_ok,
        'process_identity_unchanged': identity_ok,
    })
    result = {'round': 'round2_expansion', 'title': '原地扩容轮',
              'process_before': before, 'process_after': after,
              'process_identity_same': identity_ok,
              'os_crosscheck_before': os_process_crosscheck(before),
              'start_generation': live0['current']['generation'],
              'normalize_conserve': normalized,
              'pair_snapshot_at_admission': pair_snapshot,
              'publish': publish,
              'waiting_before_publish': waiting_before_publish,
              'disconnect_probe': probe_crosscheck,
              'publish_confirmed_to_third_headers_ms': publish_confirmed_to_third_ms,
              'publish_send_to_third_headers_ms': publish_send_to_third_ms,
              'publish_to_third_headers_ms': publish_confirmed_to_third_ms,
              'window_set': [{'tag': f'r2-w{i:02d}', 'start': s, 'end': s + WINDOW,
                              'batch': 'A_before_publish' if i < ROUND2_BATCH_A else 'B_after_publish',
                              'is_sealed_tail': i == N_WINDOWS - 1} for i, s in enumerate(starts)],
              'full_slices': all_fulls, 'server_full_crosscheck': full_crosscheck,
              'windows': windows, 'admission_opportunity_checks': opportunity_checks,
              'delivery_totals_at_end': totals, 'metrics': metrics, 'gates': gates}
    print(f"[r013] 第二轮完成: 完整 {metrics['complete']}/16, "
          f"p95={metrics['p95_send_to_last_ms']}ms, 发布确认→第三片接单={publish_confirmed_to_third_ms}ms "
          f"(发布发出→={publish_send_to_third_ms}ms), "
          f"探针未交付={probe_crosscheck['did_not_become_delivery']}, gates.passed={gates['passed']}",
          flush=True)
    return result


# --------------------------------------------------------------------------- #
# 对照：满载持续超过预算 -> 显式超时
# --------------------------------------------------------------------------- #

def run_control(env, seal, reapply_conserve=False):
    print('[r013] 对照：满载超预算 ...', flush=True)
    before = proc_identity(env.probe)
    normalize = None
    if reapply_conserve:
        current = env.live()['current']['generation']
        normalize = apply_profile(env, load_profile('conserve'), current)
        protect_generation = normalize['generation_after']
    else:
        protect_generation = env.live()['current']['generation']

    control_starts = [window_starts()[i] for i in (0, 3, 5, 10, 14, 15)]
    pool = ThreadPoolExecutor(max_workers=24)
    try:
        full_1 = pool.submit(timed_fetch, env.host, env.port, 'ctrl-full-1', 'full')
        full_2 = pool.submit(timed_fetch, env.host, env.port, 'ctrl-full-2', 'full')
        wait_until(lambda: env.live(), lambda d: sum(
            1 for a in d['active'] if a['channel'] == 'beam' and a['expected'] == SIZE) >= 2, timeout=6)
        window_futures = [
            pool.submit(timed_fetch, env.host, env.port, f'ctrl-w{k:02d}', 'window', start, start + WINDOW)
            for k, start in enumerate(control_starts)]
        window_records = [future.result(timeout=20) for future in window_futures]
        # 超时结果返回时（约 420 ms）两条整片必须仍在途，证明满载持续超过预算。
        saturation_live = env.live()
        saturation_leases = [{'serial': a['serial'], 'generation': a['generation'],
                               'sent': a['sent'], 'ratio': round(a['sent'] / SIZE, 4)}
                              for a in saturation_live['active']
                              if a['channel'] == 'beam' and a['expected'] == SIZE]
        full_records = [full_1.result(timeout=30), full_2.result(timeout=30)]
    finally:
        pool.shutdown(wait=True)

    after = proc_identity(env.probe)
    windows = [evaluate_window(record, env.archive, starts)
               for record, starts in zip(window_records, control_starts)]
    fulls = [evaluate_full(record, seal, env.archive) for record in full_records]
    metrics = window_metrics(windows)
    timeout_latencies = [w['total_ms'] for w in windows if w['classification'] == 'timeout']
    live_after = env.live()
    timeout_events = {w['tag']: queue_events_for(live_after, w['tag'], 'timeout') for w in windows}
    identity_ok = identity_same(before, after)
    all_timeout = all(w['classification'] == 'timeout' for w in windows)
    within_budget = bool(timeout_latencies) and max(timeout_latencies) <= TIMEOUT_LIMIT_MS
    explicit_code = all(w['error_code'] == 'admission_timeout' for w in windows)
    server_events_ok = all(events for events in timeout_events.values())
    saturation_held = (len(saturation_leases) == 2
                      and all(lease['ratio'] < 1.0 for lease in saturation_leases))
    fulls_longer_than_budget = all((f['total_ms'] or 0) > TIMEOUT_LIMIT_MS for f in fulls)
    gates = {'all_six_windows_explicit_timeout': all_timeout,
             'timeout_result_within_500ms': within_budget,
             'explicit_admission_timeout_code': explicit_code,
             'server_queue_timeout_events': server_events_ok,
             'two_fulls_still_active_at_timeout': saturation_held,
             'control_full_delivery_longer_than_budget': fulls_longer_than_budget,
             'process_identity_unchanged': identity_ok,
             'passed': all([all_timeout, within_budget, explicit_code, server_events_ok,
                            saturation_held, fulls_longer_than_budget, identity_ok])}
    result = {'round': 'control_saturation', 'title': '满载持续超过预算对照',
              'process_before': before, 'process_after': after,
              'process_identity_same': identity_ok,
              'os_crosscheck_before': os_process_crosscheck(before),
              'normalize_conserve': normalize, 'generation_used': protect_generation,
              'server_wait_budget_ms': SERVER_WAIT_MS, 'client_deadline_ms': TIMEOUT_LIMIT_MS,
              'saturation_at_timeout': saturation_leases,
              'window_set': [{'tag': f'ctrl-w{k:02d}', 'start': s, 'end': s + WINDOW,
                               'is_sealed_tail': k == len(control_starts) - 1}
                              for k, s in enumerate(control_starts)],
              'windows': windows, 'timeout_queue_events': timeout_events,
              'supplementary_full_slices': fulls, 'metrics': metrics,
              'timeout_latency_ms': {'values': timeout_latencies,
                                     'min': min(timeout_latencies) if timeout_latencies else None,
                                     'p95': percentile(timeout_latencies, 95),
                                     'max': max(timeout_latencies) if timeout_latencies else None},
              'gates': gates}
    print(f"[r013] 对照完成: 超时 {sum(1 for w in windows if w['classification']=='timeout')}/6, "
          f"超时结果最大延迟={result['timeout_latency_ms']['max']}ms, gates.passed={gates['passed']}",
          flush=True)
    return result


# --------------------------------------------------------------------------- #
# 报告与入口
# --------------------------------------------------------------------------- #

def render_markdown(report):
    lines = [f"# r013 接单等待演练证据（{report['label']}）", '',
             f"- 生成时间（UTC）：{report['generated_at']}",
             f"- 模式：`{report['mode']}`",
             f"- 服务：`{report['server']['base_url']}`，归档：`{report['server']['archive']}`",
             f"- 总体结论：**{'全部门槛通过' if report['summary']['all_gates_passed'] else '存在未通过门槛'}**",
             '']
    for round_key, title in (('round1', '第一轮 · 自然释放轮'),
                             ('round2', '第二轮 · 原地扩容轮'),
                             ('control', '对照 · 满载超预算')):
        round_report = report.get(round_key)
        if not round_report:
            lines += [f"## {title}", '', f"- 本轮未完成：`{report.get('fatal', 'unknown')}`", '']
            continue
        gates = round_report['gates']
        lines += [f"## {title}", '',
                  f"- 进程启动身份前后一致：{round_report.get('process_identity_same')} "
                  f"（pid={round_report['process_before'].get('pid')}，"
                  f"boot_id={round_report['process_before'].get('boot_id')}，"
                  f"start_ticks={round_report['process_before'].get('start_ticks')}）",
                  f"- 门槛：`{json.dumps(gates, ensure_ascii=False)}`", '']
        if round_key == 'round1':
            trig = round_report['trigger']
            lines += ['### 触发时刻（首条 ≥90%，两条仍占额度）', '']
            for lease in trig['leases']:
                lines.append(f"  - serial {lease['serial']} G{lease['generation']} "
                             f"sent={lease['sent']} ({lease['ratio']:.3f})")
            lines.append('')
            lines += ['### 已接单整片真实实收摘要（2 条）', '',
                      '| 标签 | serial | 代次 | 状态 | 实收字节 | SHA-256（前16） | 摘要核对 | 发出→末字节 ms |',
                      '| --- | --- | --- | --- | --- | --- | --- | --- |']
            for full in round_report['full_slices']:
                lines.append(f"| {full['tag']} | {full['serial']} | G{full['generation']} | {full['status']} | "
                             f"{full['length']} | `{full['sha256'][:16]}` | "
                             f"{'✅' if full['summary_match'] else '❌'} | {full['total_ms']} |")
            lines.append('')
        elif round_key == 'round2':
            pub = round_report['publish']
            lines += ['### 原地发布', '',
                      f"- G{pub['generation_before']} → G{pub['generation_after']}（{pub['profile_name']}），"
                      f"发布 RTT {pub['apply_rtt_ms']} ms",
                      f"- 发布确认 → 第三条整片接单响应：**{round_report['publish_to_third_headers_ms']} ms**（限 500）",
                      f"- 断开探针：排队条目 wid={round_report['disconnect_probe']['queued_queue_entry'].get('wid')}，"
                      f"未交付={round_report['disconnect_probe']['did_not_become_delivery']}，"
                      f"未消耗 serial={round_report['disconnect_probe']['consumed_serial'] is None}",
                      '']
            lines += ['### 已接单整片真实实收摘要（3 条）', '',
                      '| 标签 | serial | 代次 | 状态 | 实收字节 | SHA-256（前16） | 摘要核对 | 发出→末字节 ms |',
                      '| --- | --- | --- | --- | --- | --- | --- | --- |']
            for full in round_report['full_slices']:
                lines.append(f"| {full['tag']} | {full['serial']} | G{full['generation']} | {full['status']} | "
                             f"{full['length']} | `{full['sha256'][:16]}` | "
                             f"{'✅' if full['summary_match'] else '❌'} | {full['total_ms']} |")
            lines.append('')
        metrics = round_report['metrics']
        lines += ['### 16 个窗口分段时刻与分类', '',
                  f"- 完整交付 {metrics['complete']}/16；超时 {metrics['timeout']}；"
                  f"主动断开 {metrics['disconnected']}；其他 {metrics['other']}",
                  f"- 完整窗口 发出→实收末字节 p95 = **{metrics['p95_send_to_last_ms']} ms**，"
                  f"max = {metrics['max_send_to_last_ms']} ms（限 500 ms）",
                  f"- 发出→接单响应 p95 = {metrics['p95_send_to_headers_ms']} ms", '',
                  '| 标签 | 区间 | 批次 | 结果 | 状态/错误 | serial/G | 接单 ms | 末字节 ms | 字节核对 | 分类 |',
                  '| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |']
        window_meta = {item['tag']: item for item in round_report['window_set']}
        for window in round_report['windows']:
            meta = window_meta.get(window['tag'], {})
            rng = f"[{window['start']},{window['end']})"
            verdict = '✅' if window['classification'] == 'complete' else (
                '⏱ 超时' if window['classification'] == 'timeout' else
                '🔌 断开' if window['classification'] == 'disconnected' else '❌')
            lines.append(
                f"| {window['tag']} | {rng} | {meta.get('batch', '—')} | {verdict} | "
                f"{window['status'] or '-'} {window['error_code'] or ''} | "
                f"#{window['serial'] or '-'} / G{window['generation'] or '-'} | "
                f"{window['admit_ms']} | {window['total_ms']} | "
                f"{'✅' if window['digest_match'] else '—'} | {window['classification']} |")
        lines.append('')
        if round_key == 'control':
            lat = round_report['timeout_latency_ms']
            lines += ['### 超时结果延迟（发出 → 明确超时结果）', '',
                      f"- values={lat['values']}；min={lat['min']}，p95={lat['p95']}，max=**{lat['max']} ms**（限 500）",
                      '']
    lines += ['## 结论对照', '',
              '1. 自然释放轮 16 窗中至少 15 个正确完整，p95 ≤ 500 ms；两条整片实收摘要与目录/归档一致。',
              '2. 扩容轮第三条整片在发布确认后 500 ms 内取得新代次接单；三条整片摘要一致。',
              '3. 发布前断开的探针未转为交付、未占用 serial，后续 16 窗与第三片均正常接单。',
              '4. 满载对照中未接单窗口均在 500 ms 内收到 admission_timeout 明确结果。',
              '5. 各检查点 /process 的 pid/boot_id/start_ticks 一致，策略为进程内原地切换。', '']
    return '\n'.join(lines)


def run_drill(args):
    generated = datetime.now(timezone.utc).isoformat(timespec='seconds')
    mode = 'url' if args.url else 'self'
    if args.url:
        archive = args.archive or (ROOT / '.tidemark-archive')
        env = attach_url(args.label, args.url, archive)
        base_url = args.url.rstrip('/')
        run_dir = None
    else:
        stamp = datetime.now().strftime('%Y%m%d-%H%M%S')
        run_dir = args.run_dir or (EVIDENCE_DIR / 'runs' / f'{args.label}-{stamp}')
        archive = Path(run_dir) / 'archive'
        if not archive.exists():
            seed(archive)
        env = boot_self(args.label, archive, load_profile('conserve'))
        base_url = f'http://{env.host}:{env.port}'

    report = {'task': 'r013-run-wc73ruta', 'generated_at': generated, 'label': args.label,
              'mode': mode,
              'server': {'base_url': base_url, 'archive': str(env.archive),
                         'profile_start': 'profiles/conserve.json (介质保护)',
                         'run_dir': str(run_dir) if run_dir else None}}
    try:
        seal = env.probe.get(f'/seals/{KEY}')
        report['catalog_seal'] = seal
        # 任务前提是“介质保护档下”：对接任意起始 profile 的服务时，先原地
        # 回到 conserve（若已是同内容则返回原代次），保证两轮编排前提一致。
        start_generation = env.live()['current']['generation']
        report['start_normalize_conserve'] = apply_profile(
            env, load_profile('conserve'), start_generation)
        report['round1'] = run_round1(env, seal)
        report['round2'] = run_round2(env, seal, load_profile('steady'))
        # 对照无论自举还是对接，都先回到介质保护档以重现 beam=2 满载。
        report['control'] = run_control(env, seal, reapply_conserve=True)
    except Exception as error:
        import traceback
        report['fatal'] = f'{type(error).__name__}: {error}'
        report['fatal_traceback'] = traceback.format_exc()
    finally:
        env.close()

    gate_sets = [report[key]['gates'] for key in ('round1', 'round2', 'control') if key in report]
    all_passed = bool(gate_sets) and all(gates.get('passed') for gates in gate_sets) and 'fatal' not in report
    # 进程身份链跨检查点汇总
    identity_chain = []
    for key in ('round1', 'round2', 'control'):
        block = report.get(key, {})
        identity_chain.append({'round': key,
                               'before': block.get('process_before'), 'after': block.get('process_after'),
                               'same': block.get('process_identity_same')})
    chain_same = all(item['same'] for item in identity_chain if item.get('before'))
    report['process_identity_chain'] = identity_chain
    summary = {
        'all_gates_passed': all_passed,
        'process_identity_chain_unchanged': chain_same,
        'round1_complete_windows': report.get('round1', {}).get('metrics', {}).get('complete'),
        'round2_complete_windows': report.get('round2', {}).get('metrics', {}).get('complete'),
        'round1_p95_ms': report.get('round1', {}).get('metrics', {}).get('p95_send_to_last_ms'),
        'round2_p95_ms': report.get('round2', {}).get('metrics', {}).get('p95_send_to_last_ms'),
        'round2_publish_to_third_ms': report.get('round2', {}).get('publish_to_third_headers_ms'),
        'control_timeout_max_ms': report.get('control', {}).get('timeout_latency_ms', {}).get('max'),
        'verified_full_slices': (
            [f['tag'] for f in report.get('round1', {}).get('full_slices', [])]
            + [f['tag'] for f in report.get('round2', {}).get('full_slices', [])]),
        'disconnect_probe_delivered': not report.get('round2', {}).get('disconnect_probe', {})
            .get('did_not_become_delivery', True),
    }
    if 'fatal' in report:
        summary['fatal'] = report['fatal']
    report['summary'] = summary
    report['markdown'] = render_markdown(report)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description='r013 接单等待两轮演练 + 满载对照 + 断开探针')
    parser.add_argument('--url', default=None, help='对接已运行的 Tidemark Relay（默认自举隔离服务）')
    parser.add_argument('--archive', type=Path, default=None, help='归档目录（url 模式默认 .tidemark-archive）')
    parser.add_argument('--label', default='r013-self')
    parser.add_argument('--run-dir', type=Path, default=None, help='自举模式的证据/归档目录')
    parser.add_argument('--out', type=Path, default=EVIDENCE_DIR / 'r013-drill-report.json')
    parser.add_argument('--markdown-out', type=Path, default=None)
    args = parser.parse_args(argv)

    report = run_drill(args)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    md_path = args.markdown_out or args.out.with_suffix('.md')
    md_path.write_text(report['markdown'], encoding='utf-8')

    summary = report['summary']
    print('\n===== r013 演练结论 =====')
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print(f'证据 JSON: {args.out}')
    print(f'证据 Markdown: {md_path}')
    if report.get('fatal'):
        print('FATAL:', report['fatal'], file=sys.stderr)
        return 2
    return 0 if summary['all_gates_passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
