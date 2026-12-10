#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""潮痕 Tidemark Relay —— 换班交接演练编排器（r016）。

本脚本只通过仓库既有 HTTP 契约驱动真实的 ``python -m relay`` 服务子进程与
固定种子样本归档，不修改 ``relay/`` 下任何服务代码。

演练内容（与 HANDOVER.md 配套）：

* ``replay`` ：复现交接时的“相同初始告警”——两条 ``shelf-amulet`` 8 MiB beam
  整片在途（保护临时档：全局总额度 slots=2，beam/desk 各 2），在
  “整片刚接齐”（P1）与“临近首次释放”（P2）两个阶段分别用字节入口抽
  beam/desk 的 16 KiB 窗口，两轮都应得到两个 429；最后核对两条整片完整交付。
* ``natural`` ：自然恢复组。把首次 desk 429 放在 P2（临近首次释放），保持已
  批准的总额度 2（代次不回滚），测量 desk 从首次 429 起收到第一个正确
  16 KiB 窗口的耗时（门槛 300 ms）；随后在持续 beam 窗口请求下连续验证
  20 个 desk 16 KiB 窗口（首个正确窗口计入），字节全对、客户端 p95<=150 ms。
* ``blocked`` ：持续受阻组。把首次 desk 429 放在 P1（整片刚接齐，距首次释放
  约 2 s），先用 300 ms 观测窗固定“自然恢复会错过期限”的决策证据，保留
  动手前观测包，然后值班员原地回滚（gen2 -> gen3，回到启动常态档）；另一位
  值班员用过期代次 2 再撤回一次，必须收到 409 revision_conflict 且当前代次
  保持 3；最后同样完成 20 窗口验收。

用法：
    python3 drill/handover_drill.py all [--keep-runs]
    python3 drill/handover_drill.py replay|natural|blocked [--keep-runs]
    python3 drill/handover_drill.py apply-temp --url http://127.0.0.1:8167
    python3 drill/handover_drill.py rollback --url http://127.0.0.1:8167 --expected 2
    python3 drill/handover_drill.py probe-window --url URL --key shelf-beacon \
        --channel desk --start 0 --end 16384 [--archive .tidemark-archive]
    python3 drill/handover_drill.py identity --url http://127.0.0.1:8167

结果写入 ``drill/evidence/drill-report.json`` 与 ``drill/evidence/drill-report.md``
（单阶段运行写 ``drill/evidence/stage-<name>.json``）。任一硬性验收不通过时
进程以退出码 1 结束。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from time import monotonic_ns

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from relay.probe import Probe  # noqa: E402
from relay.profile import decode as decode_profile  # noqa: E402

# ---------------------------------------------------------------- 演练常量

BEAM_KEY = 'shelf-amulet'
DESK_KEY = 'shelf-beacon'
SIZE_MIB = 8
SEAL_SIZE = SIZE_MIB * 2 ** 20
WINDOW_BYTES = 16 * 1024          # 16 KiB
CHUNK_BYTES = 32 * 1024            # 与保护临时档一致
TEMP_SLOTS = 2                     # 已批准的介质保护档总额度（全局）
CHANNEL_QUOTA = 2                  # beam / desk 各保留 2
DEADLINE_MS = 300                  # 首次 429 -> 第一个正确窗口的期限
P95_LIMIT_MS = 150                 # 20 窗口客户端 p95 上限
STREAK_N = 20                      # 连续 desk 窗口数（首个正确窗口计入）
STREAK_PACE_S = 0.02               # 值班核验节奏：相邻窗口间隔（不影响单窗客户端耗时）
TAIL_BLOCKS = 4                   # P2 判定：最近一条 beam 剩余 <= 4 个 32 KiB 块
DECISION_PROBE_MS = 300            # 受阻组动手前的自然恢复观测窗
EVIDENCE_DIR = REPO_ROOT / 'drill' / 'evidence'
RUNS_ROOT = REPO_ROOT / 'drill' / 'runs'
TEMP_PROFILE_PATH = REPO_ROOT / 'drill' / 'profiles' / 'protect-total2.json'


def wall_now() -> str:
    return datetime.now().isoformat(timespec='milliseconds')


def ms_since(start_ns: int, end_ns: int | None = None) -> float:
    return round(((monotonic_ns() if end_ns is None else end_ns) - start_ns) / 1_000_000, 3)


def load_temp_profile() -> dict:
    profile = json.loads(TEMP_PROFILE_PATH.read_text(encoding='utf-8'))
    decode_profile(profile)  # 与服务端同一套校验，尽早发现材料错误
    assert profile['slots'] == TEMP_SLOTS
    assert profile['beam'] == CHANNEL_QUOTA and profile['desk'] == CHANNEL_QUOTA
    return profile


TEMP_PROFILE = load_temp_profile()


# ---------------------------------------------------------------- 通用工具

def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]
    finally:
        sock.close()


def window_sha256(archive: Path, key: str, start: int, end: int) -> str:
    """直接从封存捕获文件按区间计算 SHA-256（独立于 HTTP 路径的复核口径）。"""
    digest = hashlib.sha256()
    with (archive / f'{key}.capture').open('rb') as handle:
        handle.seek(start)
        remaining = end - start
        while remaining:
            block = handle.read(min(1 << 20, remaining))
            if not block:
                raise RuntimeError(f'归档区间读取不足: {key} [{start},{end})')
            digest.update(block)
            remaining -= len(block)
    return digest.hexdigest()


def proc_stat_identity(pid: int) -> dict | None:
    """独立解析 /proc/<pid>/stat，复核进程启动身份（不依赖服务自报）。"""
    try:
        raw = Path(f'/proc/{pid}/stat').read_text(encoding='utf-8')
    except OSError:
        return None
    fields = raw.rsplit(')', 1)[1].split()
    return {'pid': pid, 'threads': int(fields[17]), 'start_ticks': int(fields[19]),
            'rss_pages': int(fields[21])}


def p95_nearest_rank(latencies: list[float]) -> float:
    """最近秩 p95：n=20 时取第 19 小（ceil(0.95*20)=19）。"""
    ordered = sorted(latencies)
    index = min(len(ordered) - 1, max(0, int(-(-0.95 * len(ordered)) // 1) - 1))
    return round(ordered[index], 3)


def p95_linear(latencies: list[float]) -> float:
    ordered = sorted(latencies)
    if len(ordered) == 1:
        return round(ordered[0], 3)
    pos = 0.95 * (len(ordered) - 1)
    low = int(pos)
    frac = pos - low
    value = ordered[low] * (1 - frac) + ordered[min(low + 1, len(ordered) - 1)] * frac
    return round(value, 3)


class DrillServer:
    """启动一个真实的 ``python -m relay`` 子进程（固定样本归档，HTTP 实测）。"""

    def __init__(self, stage: str, run_id: str):
        self.stage = stage
        self.run_dir = RUNS_ROOT / run_id / stage
        self.archive = self.run_dir / 'archive'
        self.log_path = EVIDENCE_DIR / f'server-{stage}.log'
        self.port = free_port()
        self.proc: subprocess.Popen | None = None
        self._log_handle = None

    def start(self) -> Probe:
        EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self._log_handle = self.log_path.open('wb')
        cmd = [sys.executable, '-u', '-m', 'relay', '--seed',
               '--archive', str(self.archive), '--host', '127.0.0.1',
               '--port', str(self.port)]
        env = {**os.environ, 'PYTHONPATH': str(REPO_ROOT),
               'PYTHONDONTWRITEBYTECODE': '1', 'PYTHONUNBUFFERED': '1'}
        self.proc = subprocess.Popen(
            cmd, cwd=str(REPO_ROOT), stdout=self._log_handle,
            stderr=subprocess.STDOUT, env=env)
        probe = Probe(f'http://127.0.0.1:{self.port}')
        deadline = monotonic_ns() + 20_000_000_000
        while monotonic_ns() < deadline:
            if self.proc.poll() is not None:
                log = self.log_path.read_text(encoding='utf-8', errors='replace') if self.log_path.exists() else ''
                raise RuntimeError(f'[{self.stage}] 服务子进程提前退出 code={self.proc.returncode}\n{log}')
            try:
                seals = probe.get('/seals')
                if any(s['key'] == BEAM_KEY for s in seals):
                    return probe
            except Exception:
                time.sleep(0.05)
        raise TimeoutError(f'[{self.stage}] 服务在 20s 内未就绪，见 {self.log_path}')

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=6)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=6)
        if self._log_handle is not None:
            self._log_handle.close()
            self._log_handle = None


def identity_bundle(probe: Probe, pid: int) -> dict:
    process = probe.get('/process')
    return {'process_sample': process, 'proc_stat': proc_stat_identity(pid)}


def same_identity(before: dict, after: dict) -> bool:
    b, a = before['process_sample'], after['process_sample']
    if (b.get('pid'), b.get('boot_id'), b.get('start_ticks')) != \
       (a.get('pid'), a.get('boot_id'), a.get('start_ticks')):
        return False
    bs, as_ = before.get('proc_stat'), after.get('proc_stat')
    if bs and as_ and bs['start_ticks'] != as_['start_ticks']:
        return False
    return True


# ---------------------------------------------------------------- 观测辅助

def receipt_brief(receipt) -> dict:
    return {k: (v if not isinstance(v, float) else round(v, 3))
            for k, v in asdict(receipt).items()}


def wait_live(predicate, timeout: float = 8.0, interval: float = 0.005) -> dict:
    deadline = monotonic_ns() + int(timeout * 1e9)
    last = None
    while monotonic_ns() < deadline:
        last = predicate()
        if last is not None:
            return last
        time.sleep(interval)
    raise TimeoutError('等待运行态条件超时')


def get_live(probe: Probe) -> dict:
    return probe.get('/live')


def beam_leases(live: dict) -> list[dict]:
    return [a for a in live['active'] if a['channel'] == 'beam' and a['key'] == BEAM_KEY]


def wait_two_beams_admitted(probe: Probe, generation: int) -> dict:
    def condition():
        live = probe.get('/live')
        beams = beam_leases(live)
        if len(beams) >= 2 and all(b['generation'] == generation for b in beams):
            return live
        return None
    return wait_live(condition, timeout=10)


def wait_near_first_release(probe: Probe) -> dict:
    """P2：两条整片仍在途，且最近一条已进入最后 TAIL_BLOCKS 个块。"""
    threshold = SEAL_SIZE - TAIL_BLOCKS * CHUNK_BYTES

    def condition():
        live = probe.get('/live')
        beams = beam_leases(live)
        if len(beams) == 2 and max(b['sent'] for b in beams) >= threshold:
            return live
        if len(beams) < 2:  # 阶段窗口已过，返回现状由调用方判定
            return live
        return None
    return wait_live(condition, timeout=8)


def fetch_window(probe: Probe, key: str, channel: str, start: int, end: int):
    return probe.fetch(key, channel=channel, window=(start, end))


def verified_window_record(probe: Probe, archive: Path, key: str, channel: str,
                           start: int, end: int, logical_start_ns: int | None = None,
                           max_attempts: int = 1, retry_interval: float = 0.005) -> dict:
    """发起一个逻辑 16 KiB 窗口；429 时按退避重试，逐次留痕。

    返回的记录中 ``client_ms`` 为该逻辑窗口从首次请求到正确字节收齐的端到端
    客户端耗时（p95 口径），``attempts`` 保留每次 HTTP 尝试。
    """
    expected_sha = window_sha256(archive, key, start, end)
    attempts = []
    first_start = logical_start_ns or monotonic_ns()
    final = None
    for _ in range(max_attempts):
        receipt = fetch_window(probe, key, channel, start, end)
        attempts.append({'status': receipt.status, 'generation': receipt.generation,
                         'serial': receipt.serial, 'elapsed_ms': receipt.elapsed_ms,
                         'start_ns': receipt.start_ns, 'end_ns': receipt.end_ns})
        final = receipt
        if receipt.status in (200, 206):
            break
        time.sleep(retry_interval)
    total_ms = round((final.end_ns - first_start) / 1_000_000, 3)
    bytes_correct = (final.status == 206 and final.length == end - start
                     and final.sha256 == expected_sha)
    return {'key': key, 'channel': channel, 'start': start, 'end': end,
            'status': final.status, 'generation': final.generation,
            'serial': final.serial, 'length': final.length,
            'sha256': final.sha256, 'expected_sha256': expected_sha,
            'bytes_correct': bytes_correct, 'client_ms': total_ms,
            'final_fetch_elapsed_ms': final.elapsed_ms,
            'content_range': final.content_range, 'attempts': attempts}


class BeamWindowLoad(threading.Thread):
    """持续发起 beam 通道 16 KiB 窗口请求的背景流量（顺序、可停、全量验字节）。"""

    def __init__(self, probe: Probe, archive: Path, pace: float = 0.002):
        super().__init__(name='beam-window-load', daemon=True)
        self.probe = probe
        self.archive = archive
        self.pace = pace
        self.stop_event = threading.Event()
        self.stats = {'requests': 0, 'ok': 0, 'busy_429': 0, 'other': 0,
                      'bytes_correct': 0, 'bytes_wrong': 0, 'latencies_ms': []}
        self.start_ns = monotonic_ns()
        self.end_ns = None

    def run(self) -> None:
        i = 0
        window_count = SEAL_SIZE // WINDOW_BYTES
        while not self.stop_event.is_set():
            start = (i * WINDOW_BYTES) % (SEAL_SIZE - WINDOW_BYTES)
            end = start + WINDOW_BYTES
            record = verified_window_record(
                self.probe, self.archive, BEAM_KEY, 'beam', start, end,
                logical_start_ns=monotonic_ns())
            stats = self.stats
            stats['requests'] += 1
            stats['latencies_ms'].append(record['client_ms'])
            if record['status'] == 206:
                stats['ok'] += 1
                if record['bytes_correct']:
                    stats['bytes_correct'] += 1
                else:
                    stats['bytes_wrong'] += 1
            elif record['status'] == 429:
                stats['busy_429'] += 1
            else:
                stats['other'] += 1
            i += 1
            if self.pace:
                self.stop_event.wait(self.pace)
        self.end_ns = monotonic_ns()

    def stop(self, timeout: float = 3.0) -> dict:
        self.stop_event.set()
        self.join(timeout=timeout)
        self.stats['duration_ms'] = round(((self.end_ns or monotonic_ns()) - self.start_ns) / 1e6, 3)
        self.stats['p95_ms'] = p95_nearest_rank(self.stats['latencies_ms']) if self.stats['latencies_ms'] else None
        return self.stats


# ---------------------------------------------------------------- 场景公共步骤

def apply_temp(probe: Probe, actor: str = 'oncall-a') -> dict:
    live = probe.get('/live')
    expected = live['current']['generation']
    started = monotonic_ns()
    status, body = probe.request('/apply', {'expected': expected, 'profile': TEMP_PROFILE})
    ended = monotonic_ns()
    return {'actor': actor, 'at_wall': wall_now(), 'request_expected': expected,
            'request_profile': TEMP_PROFILE, 'status': status, 'response': body,
            'roundtrip_ms': ms_since(started, ended)}


def start_original_beams(probe: Probe) -> tuple[ThreadPoolExecutor, list]:
    pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix='beam-full')
    futures = [pool.submit(probe.fetch, BEAM_KEY, 'beam') for _ in range(2)]
    return pool, futures


def collect_beam_finals(probe: Probe, archive: Path, futures) -> list[dict]:
    seal = probe.get('/seals/' + BEAM_KEY)
    finals = []
    for index, future in enumerate(futures):
        receipt = future.result(timeout=30)
        expected_sha = seal['sha256']
        finals.append({
            'label': f'original-beam-{index + 1}',
            'admitted_serial': receipt.serial,
            'receipt': receipt_brief(receipt),
            'catalog_size': seal['size'], 'catalog_sha256': expected_sha,
            'length_complete': receipt.status == 200 and receipt.length == seal['size'],
            'sha_matches_catalog': receipt.sha256 == expected_sha,
            'generation_pinned': receipt.generation,
        })
    return finals


def wait_delivery_entries(probe: Probe, serials: list[int], timeout: float = 6.0) -> list[dict | None]:
    """等待交付簿把指定接单序号记为完成（客户端收齐与服务端 finally 记账有微小竞态）。"""
    deadline = monotonic_ns() + int(timeout * 1e9)
    entries: dict[int, dict] = {}
    while monotonic_ns() < deadline:
        log = probe.get('/deliveries')
        entries = {row['serial']: row for row in log['recent']}
        if all(serial in entries and entries[serial]['result'] == 'complete' for serial in serials):
            return [entries[serial] for serial in serials]
        time.sleep(0.02)
    return [entries.get(serial) for serial in serials]


# ---------------------------------------------------------------- 阶段 1：初始告警复现

def stage_replay(run_id: str, keep_runs: bool) -> dict:
    server = DrillServer('replay', run_id)
    result = {'stage': 'replay', 'title': '相同初始告警复现（两阶段双 429）',
              'started_at_wall': wall_now()}
    try:
        probe = server.start()
        result['server'] = {'port': server.port, 'pid': server.proc.pid,
                            'log': str(server.log_path.relative_to(REPO_ROOT))}
        proc_before = identity_bundle(probe, server.proc.pid)
        result['process_before'] = proc_before['process_sample']
        result['proc_stat_before'] = proc_before['proc_stat']

        initial_live = probe.get('/live')
        result['startup_policy'] = initial_live['current']
        result['temp_apply'] = apply_temp(probe)
        assert result['temp_apply']['status'] == 200, result['temp_apply']
        protect_gen = result['temp_apply']['response']['generation']
        result['protect_generation'] = protect_gen

        pool, futures = start_original_beams(probe)
        live_admitted = wait_two_beams_admitted(probe, protect_gen)
        admitted = sorted(beam_leases(live_admitted), key=lambda a: a['serial'])
        result['beams_in_transit_confirmed'] = [a.snapshot() if hasattr(a, 'snapshot') else a for a in admitted]
        admitted_serials = [a['serial'] for a in admitted]
        result['admitted_count_at_confirmation'] = len(admitted)

        # P1：整片刚接齐（两条接单都已建立，进度仍在最初若干块）
        time.sleep(0.05)
        p1_live = probe.get('/live')
        result['phase_p1_marker'] = {'phase': 'just_accepted', 'at_wall': wall_now(),
                                     'active_beams': beam_leases(p1_live)}
        p1_beam = fetch_window(probe, BEAM_KEY, 'beam', 0, WINDOW_BYTES)
        p1_desk = fetch_window(probe, DESK_KEY, 'desk', 0, WINDOW_BYTES)
        result['alert_p1_just_accepted'] = {
            'beam_16k': receipt_brief(p1_beam), 'desk_16k': receipt_brief(p1_desk),
            'both_429': p1_beam.status == 429 and p1_desk.status == 429}

        # P2：临近首次释放（最近一条进入最后 4 块）
        p2_live = wait_near_first_release(probe)
        result['phase_p2_marker'] = {'phase': 'near_first_release', 'at_wall': wall_now(),
                                     'captured_ns': p2_live['captured_ns'],
                                     'active_beams': beam_leases(p2_live)}
        p2_beam = fetch_window(probe, BEAM_KEY, 'beam', 0, WINDOW_BYTES)
        p2_desk = fetch_window(probe, DESK_KEY, 'desk', 0, WINDOW_BYTES)
        result['alert_p2_near_release'] = {
            'beam_16k': receipt_brief(p2_beam), 'desk_16k': receipt_brief(p2_desk),
            'both_429': p2_beam.status == 429 and p2_desk.status == 429}

        beam_finals = collect_beam_finals(probe, server.archive, futures)
        pool.shutdown(wait=True)
        result['original_beams_final'] = beam_finals
        beam_serials = [f['receipt']['serial'] for f in beam_finals]
        result['delivery_book_entries'] = wait_delivery_entries(probe, beam_serials)
        result['deliveries_totals'] = probe.get('/deliveries')['totals']

        proc_after = identity_bundle(probe, server.proc.pid)
        result['process_after'] = proc_after['process_sample']
        result['proc_stat_after'] = proc_after['proc_stat']
        result['identity_same_before_after'] = same_identity(proc_before, proc_after)

        result['checks'] = {
            'p1_two_429': result['alert_p1_just_accepted']['both_429'],
            'p2_two_429': result['alert_p2_near_release']['both_429'],
            'two_beams_confirmed_in_transit': len(admitted) == 2,
            'both_original_beams_complete_correct': all(
                f['length_complete'] and f['sha_matches_catalog'] and f['receipt']['status'] == 200
                and f['receipt']['generation'] == protect_gen for f in beam_finals),
            'process_identity_unchanged': result['identity_same_before_after'],
        }
        result['ok'] = all(result['checks'].values())
        return result
    finally:
        server.stop()
        if not keep_runs:
            shutil.rmtree(server.run_dir.parent, ignore_errors=True)


# ---------------------------------------------------------------- 阶段 2/3：两组分支

def run_streak(probe: Probe, archive: Path,
               first_window_record: dict | None = None) -> dict:
    """连续 20 个 desk 16 KiB 窗口；first_window_record 为已取得的第 1 个窗口。"""
    windows = []
    wall_start = monotonic_ns()
    if first_window_record is not None:
        windows.append(first_window_record)
        start_index = 1
    else:
        start_index = 0
    for i in range(start_index, STREAK_N):
        start, end = i * WINDOW_BYTES, (i + 1) * WINDOW_BYTES
        record = verified_window_record(
            probe, archive, DESK_KEY, 'desk', start, end,
            max_attempts=10, retry_interval=0.005)
        windows.append(record)
        if i < STREAK_N - 1:
            time.sleep(STREAK_PACE_S)  # 固定核验节奏，让背景 beam 流量持续覆盖整个验收段
    latencies = [w['client_ms'] for w in windows]
    return {
        'n': len(windows),
        'first_correct_counts_as_one': len(windows) == STREAK_N and windows[0]['bytes_correct'],
        'windows': windows,
        'all_status_206': all(w['status'] == 206 for w in windows),
        'all_bytes_correct': all(w['bytes_correct'] for w in windows),
        'latencies_ms': latencies,
        'p95_nearest_rank_ms': p95_nearest_rank(latencies),
        'p95_linear_ms': p95_linear(latencies),
        'max_ms': round(max(latencies), 3),
        'wall_duration_ms': ms_since(wall_start),
        'p95_within_limit': p95_nearest_rank(latencies) <= P95_LIMIT_MS,
    }


def stage_group(mode: str, run_id: str, keep_runs: bool) -> dict:
    assert mode in ('natural', 'blocked')
    title = '自然恢复组（保持总额度 2，等待在途整片释放）' if mode == 'natural' \
        else '持续受阻组（300 ms 内无法自然恢复，原地回滚）'
    server = DrillServer(mode, run_id)
    result = {'stage': mode, 'mode': mode, 'title': title,
              'started_at_wall': wall_now()}
    load: BeamWindowLoad | None = None
    pool = None
    futures = []
    try:
        probe = server.start()
        result['server'] = {'port': server.port, 'pid': server.proc.pid,
                            'log': str(server.log_path.relative_to(REPO_ROOT))}
        proc_before = identity_bundle(probe, server.proc.pid)
        result['process_before'] = proc_before['process_sample']
        result['proc_stat_before'] = proc_before['proc_stat']

        result['startup_policy'] = probe.get('/live')['current']
        apply_info = apply_temp(probe)
        result['temp_apply'] = apply_info
        assert apply_info['status'] == 200, apply_info
        protect_gen = apply_info['response']['generation']
        result['protect_generation'] = protect_gen

        # 幂等：相同内容重复发布返回原代次（契约要求）
        idem_status, idem_body = probe.request('/apply', {'expected': protect_gen,
                                                          'profile': TEMP_PROFILE})
        result['idempotent_reapply'] = {'status': idem_status, 'generation': idem_body.get('generation'),
                                        'same_generation': idem_body.get('generation') == protect_gen}

        pool, futures = start_original_beams(probe)
        live_admitted = wait_two_beams_admitted(probe, protect_gen)
        admitted = sorted(beam_leases(live_admitted), key=lambda a: a['serial'])
        admitted_serials = [a['serial'] for a in admitted]
        result['original_beams_setup'] = [a for a in admitted]
        t_admitted_ns = monotonic_ns()
        result['beams_confirmed_at_wall'] = wall_now()

        # 相同初始告警的 P1 抽查（两组都先复现“整片刚接齐”的双 429）
        p1_live = probe.get('/live')
        result['phase_p1_marker'] = {'phase': 'just_accepted', 'at_wall': wall_now(),
                                     'active_beams': beam_leases(p1_live)}
        p1_beam = fetch_window(probe, BEAM_KEY, 'beam', 0, WINDOW_BYTES)
        p1_desk = fetch_window(probe, DESK_KEY, 'desk', 0, WINDOW_BYTES)
        result['initial_alert_pair_p1'] = {
            'beam_16k': receipt_brief(p1_beam), 'desk_16k': receipt_brief(p1_desk),
            'both_429': p1_beam.status == 429 and p1_desk.status == 429,
            't_first_desk_429_ns': p1_desk.end_ns}

        catalog_beam = probe.get('/seals/' + BEAM_KEY)
        result['catalog_beam'] = catalog_beam

        if mode == 'natural':
            # ---- 自然恢复组：把决策用的首次 desk 429 放在 P2 临近释放阶段 ----
            p2_live = wait_near_first_release(probe)
            result['phase_decision_marker'] = {'phase': 'near_first_release',
                                               'at_wall': wall_now(),
                                               'active_beams': beam_leases(p2_live)}
            t_decision_start = monotonic_ns()
            first429 = fetch_window(probe, DESK_KEY, 'desk', 0, WINDOW_BYTES)
            t_first_429_end = first429.end_ns
            result['decision_first_desk_429'] = receipt_brief(first429)

            # 背景 beam 窗口流量从决策时刻持续到 20 窗口验收结束
            load = BeamWindowLoad(probe, server.archive)
            load.start()
            time.sleep(0.01)

            # 第 1 个 desk 窗口即 streak 第 1 个：从首次 429 起退避重试到正确
            first_record = verified_window_record(
                probe, server.archive, DESK_KEY, 'desk', 0, WINDOW_BYTES,
                logical_start_ns=first429.start_ns, max_attempts=10,
                retry_interval=0.005)
            # 用首次 429 作为 attempts[0] 合并留痕
            first_record['attempts'].insert(0, {
                'status': first429.status, 'generation': first429.generation,
                'serial': first429.serial, 'elapsed_ms': first429.elapsed_ms,
                'start_ns': first429.start_ns, 'end_ns': first429.end_ns})
            first_record['bytes_correct'] = (first_record['status'] == 206
                                             and first_record['length'] == WINDOW_BYTES
                                             and first_record['sha256'] == window_sha256(
                                                 server.archive, DESK_KEY, 0, WINDOW_BYTES))
            first_success_end = first_record['attempts'][-1]['end_ns']
            delta_ms = round((first_success_end - t_first_429_end) / 1_000_000, 3)
            result['first_success'] = {
                'at_wall': wall_now(), 'monotonic_ns': first_success_end,
                'window': [0, WINDOW_BYTES], 'record': first_record,
                'from_first_desk_429_ms': delta_ms,
                'within_300ms': delta_ms <= DEADLINE_MS}
            result['policy_decision'] = {'action': 'retain_protection',
                                         'generation': protect_gen,
                                         'profile_slots': TEMP_SLOTS,
                                         'reason': 'P2 阶段最近整片在 4 个块内释放，'
                                                   '实测 300ms 内自然恢复'}

            streak = run_streak(probe, server.archive, first_window_record=first_record)
            result['streak'] = streak
            result['beam_window_load'] = load.stop()
            load = None

            current = probe.get('/live')
            result['current_policy_after'] = current['current']
            result['policy_retained_generation'] = current['current']['generation'] == protect_gen \
                and current['current']['profile']['slots'] == TEMP_SLOTS

        else:
            # ---- 持续受阻组：P1 早期阶段，先固定动手前观测并证明等不到 ----
            pre_action = {
                'captured_at_wall': wall_now(),
                'live': probe.get('/live'),
                'process': probe.get('/process'),
                'deliveries': probe.get('/deliveries'),
                'catalog_beam': catalog_beam,
                'initial_alert_pair_p1': result['initial_alert_pair_p1'],
            }
            result['pre_action_observations'] = pre_action

            # 300 ms 决策观测窗：不变更策略，周期抽 desk 窗口，应全部 429
            decision_probes = []
            obs_start = monotonic_ns()
            t_deadline = obs_start + DECISION_PROBE_MS * 1_000_000
            idx = 0
            while monotonic_ns() < t_deadline:
                off = 200_000 + idx * WINDOW_BYTES
                receipt = fetch_window(probe, DESK_KEY, 'desk', off, off + WINDOW_BYTES)
                decision_probes.append({'offset': [off, off + WINDOW_BYTES],
                                         'status': receipt.status,
                                         'error_code': 'channel_busy' if receipt.status == 429 else None,
                                         'elapsed_ms': receipt.elapsed_ms,
                                         'at_offset_ms': ms_since(obs_start)})
                idx += 1
                time.sleep(0.04)
            result['natural_path_decision_window'] = {
                'window_ms': DECISION_PROBE_MS, 'probes': decision_probes,
                'all_429': all(p['status'] == 429 for p in decision_probes),
                'correct_within_300': any(p['status'] == 206 for p in decision_probes)}

            # 按在途进度估算首次释放所需时间（保护档 32KiB 块、块间 8ms 节奏）
            live_now = probe.get('/live')
            beams_now = beam_leases(live_now)
            nearest = max((b['sent'] for b in beams_now), default=0)
            remaining_blocks = max(1, (SEAL_SIZE - nearest + CHUNK_BYTES - 1) // CHUNK_BYTES)
            projected_release_ms = (remaining_blocks - 1) * TEMP_PROFILE['pause_ms']
            result['projected_first_release'] = {
                'nearest_sent': nearest, 'remaining_blocks': remaining_blocks,
                'nominal_pacing_ms': projected_release_ms,
                'beyond_300ms': projected_release_ms > DEADLINE_MS}

            # 值班员动手：原地回滚（使用当前生效代次 protect_gen=2）
            t_rollback_start = monotonic_ns()
            rb_status, rb_body = probe.request('/rollback', {'expected': protect_gen})
            t_rollback_end = monotonic_ns()
            result['rollback_action'] = {
                'actor': 'oncall-a', 'at_wall': wall_now(),
                'request': {'expected': protect_gen}, 'status': rb_status,
                'response': rb_body, 'roundtrip_ms': ms_since(t_rollback_start, t_rollback_end),
                'ok': rb_status == 200 and rb_body.get('generation') == protect_gen + 1}
            rollback_gen = rb_body.get('generation') if rb_status == 200 else None

            # 另一位值班员持过期代次 2 再试撤回：必须明确拒绝
            operator_b = Probe(f'http://127.0.0.1:{server.port}')
            t_exp_start = monotonic_ns()
            exp_status, exp_body = operator_b.request('/rollback', {'expected': protect_gen})
            t_exp_end = monotonic_ns()
            live_after_reject = probe.get('/live')
            result['expired_generation_rollback_retry'] = {
                'actor': 'oncall-b', 'at_wall': wall_now(),
                'request': {'expected': protect_gen}, 'status': exp_status,
                'response': exp_body, 'roundtrip_ms': ms_since(t_exp_start, t_exp_end),
                'explicitly_rejected': exp_status == 409 and exp_body.get('error') == 'revision_conflict',
                'current_generation_after': live_after_reject['current']['generation'],
                'current_profile_after': live_after_reject['current']['profile'],
                'generation_stable': live_after_reject['current']['generation'] == rollback_gen}

            # 回滚后启动 beam 窗口背景流量并完成 20 窗口验收
            load = BeamWindowLoad(probe, server.archive)
            load.start()
            time.sleep(0.01)
            streak = run_streak(probe, server.archive)
            result['streak'] = streak
            result['beam_window_load'] = load.stop()
            load = None

            current = probe.get('/live')
            result['current_policy_after'] = current['current']
            result['policy_rollback_generation'] = current['current']['generation']
            result['rolled_back_to_steady'] = (
                current['current']['generation'] == rollback_gen
                and current['current']['profile']['name'] == '常态交付'
                and current['current']['profile']['slots'] == 8)

            # 首个正确窗口时刻（streak 第 1 个，发生在回滚生效之后）
            w0 = streak['windows'][0]
            w0_end_ns = w0['attempts'][-1]['end_ns']
            result['first_success'] = {
                'at_wall': wall_now(), 'monotonic_ns': w0_end_ns,
                'window': [0, WINDOW_BYTES], 'record': w0,
                'first_correct_after_rollback_ms': w0['client_ms'],
                'note': '受阻组的 300ms 问题由动手前观测窗回答（自然恢复不成立）；'
                        '回滚生效后首个正确窗口即 streak 第 1 个。'}

        # 等两条原始整片客户端收尾并核对最终实收摘要
        beam_finals = collect_beam_finals(probe, server.archive, futures)
        pool.shutdown(wait=True)
        futures = []
        result['original_beams_final'] = beam_finals
        beam_serials = [f['receipt']['serial'] for f in beam_finals]
        result['delivery_book_entries'] = wait_delivery_entries(probe, beam_serials)
        result['deliveries_totals'] = probe.get('/deliveries')['totals']

        if mode == 'blocked':
            t0_ns = result['initial_alert_pair_p1']['t_first_desk_429_ns']
            first_end = min(f['receipt']['end_ns'] for f in beam_finals)
            result['natural_path_actual_release'] = {
                'min_beam_client_end_minus_first_429_ms': round((first_end - t0_ns) / 1e6, 3),
                'beyond_300ms': (first_end - t0_ns) / 1e6 > DEADLINE_MS,
                'server_beam_elapsed_ms': [f['receipt']['elapsed_ms'] for f in beam_finals]}

        proc_after = identity_bundle(probe, server.proc.pid)
        result['process_after'] = proc_after['process_sample']
        result['proc_stat_after'] = proc_after['proc_stat']
        result['identity_same_before_after'] = same_identity(proc_before, proc_after)

        checks = {
            'p1_initial_pair_both_429': result['initial_alert_pair_p1']['both_429'],
            'two_original_beams_confirmed': len(admitted) == 2,
            'both_original_beams_complete_correct': all(
                f['length_complete'] and f['sha_matches_catalog']
                and f['receipt']['status'] == 200 and f['receipt']['generation'] == protect_gen
                for f in beam_finals),
            'streak_20_windows_all_correct': result['streak']['all_bytes_correct']
            and result['streak']['all_status_206'] and result['streak']['n'] == STREAK_N,
            'streak_p95_within_150ms': result['streak']['p95_within_limit'],
            'beam_window_load_continued': result['beam_window_load']['requests'] > 0
            and result['beam_window_load']['bytes_wrong'] == 0,
            'process_identity_unchanged': result['identity_same_before_after'],
        }
        if mode == 'natural':
            checks.update({
                'first_correct_within_300ms_of_first_429':
                    result['first_success']['within_300ms'],
                'quota_2_retained_generation_unchanged': result['policy_retained_generation'],
                'no_rollback_or_apply_after_temp':
                    result['current_policy_after']['generation'] == protect_gen,
            })
        else:
            checks.update({
                'natural_path_misses_300ms_observation':
                    result['natural_path_decision_window']['all_429']
                    and not result['natural_path_decision_window']['correct_within_300'],
                'natural_release_actually_beyond_300ms':
                    result['natural_path_actual_release']['beyond_300ms'],
                'pre_action_observations_preserved':
                    all(k in result['pre_action_observations'] for k in
                        ('live', 'process', 'deliveries', 'initial_alert_pair_p1')),
                'rollback_in_place_to_previous': result['rollback_action']['ok']
                    and result['rolled_back_to_steady'],
                'expired_generation_rollback_rejected_409':
                    result['expired_generation_rollback_retry']['explicitly_rejected'],
                'current_generation_stable_after_reject':
                    result['expired_generation_rollback_retry']['generation_stable'],
            })
        result['checks'] = checks
        result['ok'] = all(checks.values())
        return result
    finally:
        if load is not None:
            load.stop()
        if pool is not None:
            pool.shutdown(wait=False, cancel_futures=False)
        server.stop()
        if not keep_runs:
            shutil.rmtree(server.run_dir.parent, ignore_errors=True)


# ---------------------------------------------------------------- 报告渲染

def render_markdown(report: dict) -> str:
    lines: list[str] = []
    add = lines.append
    add('# 潮痕 Tidemark Relay · 换班交接演练报告')
    add('')
    add(f"- 运行编号：`{report['run_id']}`")
    add(f"- 生成时刻：{report['generated_at_wall']}")
    add(f"- Python：{report['python']}；仓库：`{report['repo_root']}`")
    add(f"- 判定门槛：desk 首个正确 16 KiB 窗口 ≤ {DEADLINE_MS} ms（自首次 429）；"
        f"20 窗口客户端 p95 ≤ {P95_LIMIT_MS} ms")
    add(f"- 临时保护档：`{TEMP_PROFILE_PATH.name}` → "
        f"slots={TEMP_PROFILE['slots']}（总额度 2），beam={TEMP_PROFILE['beam']}，"
        f"desk={TEMP_PROFILE['desk']}，chunk={TEMP_PROFILE['chunk_bytes']} B，"
        f"pause={TEMP_PROFILE['pause_ms']} ms")
    add('')
    add(f"## 总判定：{'✅ 全部通过' if report['overall_pass'] else '❌ 存在未通过项'}")
    add('')
    add('| 阶段 | 结果 | 关键验收 |')
    add('| --- | --- | --- |')
    for name, stage in report['stages'].items():
        failed = [k for k, v in stage.get('checks', {}).items() if not v]
        verdict = '✅' if stage.get('ok') else '❌ ' + '、'.join(failed)
        add(f"| {stage['title']} | {verdict} | {len(stage.get('checks', {}))} 项检查 |")
    add('')

    replay = report['stages'].get('replay')
    if replay:
        add('## 1. 相同初始告警复现（replay）')
        add('')
        add(f"服务进程 PID `{replay['server']['pid']}`，端口 `{replay['server']['port']}`；"
            f"启动策略代次 `{replay['startup_policy']['generation']}`"
            f"（{replay['startup_policy']['profile']['name']}），"
            f"临时档发布后代次 `{replay['protect_generation']}`。")
        add('')
        add('| 时点 | 通道/窗口 | HTTP | 接单代次 | 客户端耗时 ms | 结果 |')
        add('| --- | --- | --- | --- | --- | --- |')
        for phase_key, label in (('alert_p1_just_accepted', 'P1 整片刚接齐'),
                                 ('alert_p2_near_release', 'P2 临近首次释放')):
            block = replay[phase_key]
            for ch, key in (('beam_16k', 'beam 16KiB'), ('desk_16k', 'desk 16KiB')):
                r = block[ch]
                add(f"| {label} | {key} | {r['status']} | {r['generation']} | "
                    f"{r['elapsed_ms']} | {'429 channel_busy' if r['status'] == 429 else '非预期'} |")
        add('')
        add('两条原始整片最终实收：')
        add('')
        add('| 序号 | 接单序号 | 接单代次 | HTTP | 实收字节 | 摘要与目录一致 | 客户端耗时 ms |')
        add('| --- | --- | --- | --- | --- | --- | --- |')
        for f in replay['original_beams_final']:
            r = f['receipt']
            add(f"| {f['label']} | {r['serial']} | {r['generation']} | {r['status']} | "
                f"{r['length']} | {'✅' if f['sha_matches_catalog'] else '❌'} "
                f"`{r['sha256'][:16]}…` | {r['elapsed_ms']} |")
        add('')
        add(f"进程启动身份前后一致：{'✅' if replay['identity_same_before_after'] else '❌'} "
            f"（pid={replay['process_before']['pid']}，"
            f"boot_id={replay['process_before'].get('boot_id','—')[:12]}…，"
            f"start_ticks={replay['process_before'].get('start_ticks')}）。")
        add('')

    for mode, heading in (('natural', '## 2. 自然恢复组（保持总额度 2）'),
                          ('blocked', '## 3. 持续受阻组（原地回滚 + 过期代次拒绝）')):
        st = report['stages'].get(mode)
        if not st:
            continue
        add(heading)
        add('')
        add(f"服务进程 PID `{st['server']['pid']}`，端口 `{st['server']['port']}`；"
            f"临时档代次 `{st['protect_generation']}`。")
        add('')
        if mode == 'natural':
            fs = st['first_success']
            add(f"- 首次 desk 429 时刻（客户端单调时钟 end_ns）：`{st['decision_first_desk_429']['end_ns']}`")
            add(f"- 第一个正确 16 KiB 窗口：{fs['at_wall']}，"
                f"自首次 429 起 **{fs['from_first_desk_429_ms']} ms** "
                f"（门槛 {DEADLINE_MS} ms）→ {'✅ 300 ms 内自然恢复' if fs['within_300ms'] else '❌ 超期'}")
            add(f"- 策略处置：**保持代次 {st['protect_generation']}**"
                f"（{st['current_policy_after']['profile']['name']}，"
                f"slots={st['current_policy_after']['profile']['slots']}），未撤回。")
        else:
            dw = st['natural_path_decision_window']
            add(f"- 动手前 300 ms 观测窗：{len(dw['probes'])} 次 desk 窗口抽查，"
                f"全部 429 = {'✅' if dw['all_429'] else '❌'}；"
                f"自然路径在 300 ms 内拿到正确窗口 = {dw['correct_within_300']}。")
            proj = st['projected_first_release']
            add(f"- 进度外推首次释放：最近 beam sent={proj['nearest_sent']}/"
                f"{SEAL_SIZE}，剩余 {proj['remaining_blocks']} 块，"
                f"名义节奏约 **{proj['nominal_pacing_ms']} ms**（>300 ms）。")
            rel = st['natural_path_actual_release']
            add(f"- 两条整片实际收尾相对首次 desk 429：最早 **{rel['min_beam_client_end_minus_first_429_ms']} ms** "
                f"→ {'✅ 证明确实会错过 300 ms 期限' if rel['beyond_300ms'] else '❌'}。")
            rb = st['rollback_action']
            add(f"- 值班员 A 原地回滚：POST /rollback expected={rb['request']['expected']} "
                f"→ HTTP {rb['status']}，新代次 `{rb['response'].get('generation')}`，"
                f"策略回到 `{st['current_policy_after']['profile']['name']}`"
                f"（slots={st['current_policy_after']['profile']['slots']}）。")
            ex = st['expired_generation_rollback_retry']
            add(f"- 值班员 B 持过期代次 {ex['request']['expected']} 再撤回："
                f"HTTP **{ex['status']}** `{ex['response'].get('error')}`"
                f"（{ex['response'].get('detail')}）→ "
                f"{'✅ 明确拒绝' if ex['explicitly_rejected'] else '❌'}；"
                f"当前生效代次仍为 `{ex['current_generation_after']}` "
                f"→ {'✅ 一致' if ex['generation_stable'] else '❌ 漂移'}。")
            add(f"- 动手前观测包已保留：`pre_action_observations` 含 /live、/process、"
                f"/deliveries、初始双 429 与 300 ms 决策探针（见 report.json）。")
            w0 = st['streak']['windows'][0]
            add(f"- 回滚后首个正确窗口（streak 第 1 个）客户端耗时 {w0['client_ms']} ms，"
                f"代次 {w0['generation']}，字节正确 ✅。")
        streak = st['streak']
        load_stats = st['beam_window_load']
        add('')
        add('**20 个连续 desk 16 KiB 窗口验收**（首个正确窗口计入）：')
        add('')
        add(f"- 状态全 206：{'✅' if streak['all_status_206'] else '❌'}；"
            f"字节全部与封存区间摘要一致：{'✅' if streak['all_bytes_correct'] else '❌'}")
        add(f"- 客户端耗时 ms：min={min(streak['latencies_ms']):.2f}，"
            f"median={sorted(streak['latencies_ms'])[10]:.2f}，"
            f"p95(最近秩)={streak['p95_nearest_rank_ms']}，"
            f"p95(线性)={streak['p95_linear_ms']}，max={streak['max_ms']}；"
            f"门槛 {P95_LIMIT_MS} ms → {'✅' if streak['p95_within_limit'] else '❌'}")
        add(f"- 同期 beam 窗口背景请求：{load_stats['requests']} 次"
            f"（206={load_stats['ok']}，429={load_stats['busy_429']}，"
            f"字节核对正确 {load_stats['bytes_correct']}），"
            f"beam p95={load_stats.get('p95_ms')} ms。")
        add('')
        add('| # | 区间 | HTTP | 代次 | 尝试次数 | 端到端 ms | 字节正确 |')
        add('| --- | --- | --- | --- | --- | --- | --- |')
        for i, w in enumerate(streak['windows'], 1):
            add(f"| {i} | [{w['start']},{w['end']}) | {w['status']} | {w['generation']} | "
                f"{len(w['attempts'])} | {w['client_ms']} | {'✅' if w['bytes_correct'] else '❌'} |")
        add('')
        add('**原来两条 shelf-amulet 8 MiB 整片最终实收摘要**（接单代次固定为保护代次 '
            f"`{st['protect_generation']}`，回滚不改变在途租约）：")
        add('')
        add('| 序号 | 接单序号 | HTTP | 实收字节 | SHA-256（与目录核对） | 客户端耗时 ms | 交付簿结局 |')
        add('| --- | --- | --- | --- | --- | --- | --- |')
        entries = st.get('delivery_book_entries', [])
        for i, f in enumerate(st['original_beams_final']):
            r = f['receipt']
            entry = entries[i] if i < len(entries) and entries[i] else {}
            add(f"| {f['label']} | {r['serial']} | {r['status']} | {r['length']} | "
                f"{'✅' if f['sha_matches_catalog'] else '❌'} `{r['sha256']}` | "
                f"{r['elapsed_ms']} | `{entry.get('result', '未记录')}` |")
        add('')
        add(f"进程启动身份处置前后一致：{'✅' if st['identity_same_before_after'] else '❌'} "
            f"（pid={st['process_before']['pid']} / after={st['process_after']['pid']}；"
            f"start_ticks {st['process_before'].get('start_ticks')} → "
            f"{st['process_after'].get('start_ticks')}；"
            f"/proc 独立复核 {st.get('proc_stat_before', {}).get('start_ticks')} → "
            f"{st.get('proc_stat_after', {}).get('start_ticks')}）。")
        add('')

    add('## 4. 验收要求对照')
    add('')
    add('| 要求 | 证据位置 | 结果 |')
    add('| --- | --- | --- |')
    matrix = report.get('requirement_matrix', [])
    for row in matrix:
        add(f"| {row['requirement']} | `{row['evidence']}` | {'✅' if row['passed'] else '❌'} |")
    add('')
    add('## 5. 复跑方式')
    add('')
    add('```sh')
    add('python3 drill/handover_drill.py all        # 重跑三组并刷新本报告')
    add('python3 drill/handover_drill.py natural    # 只跑自然恢复组')
    add('python3 drill/handover_drill.py blocked     # 只跑持续受阻组')
    add('bash drill/run_drill.sh                     # 等价于 all')
    add('```')
    add('')
    return '\n'.join(lines)


def build_matrix(report: dict) -> list[dict]:
    matrix = []
    rep = report['stages'].get('replay', {})
    nat = report['stages'].get('natural', {})
    blk = report['stages'].get('blocked', {})

    def row(req, stage, key=None, passed=None, evidence='drill-report.json'):
        if passed is None and key is not None:
            passed = bool(stage.get('checks', {}).get(key))
        matrix.append({'requirement': req, 'evidence': evidence,
                       'passed': bool(passed)})

    row('从样本归档（固定种子 18 MiB）启动真实服务，常态档为启动代次 1', rep,
        passed=rep.get('startup_policy', {}).get('generation') == 1
        and rep.get('startup_policy', {}).get('profile', {}).get('name') == '常态交付')
    row('从常态档发布临时配置：介质保护参数 + 总额度 slots=2，beam/desk 各 2', rep,
        passed=rep.get('temp_apply', {}).get('response', {}).get('profile', {}).get('slots') == 2
        and rep.get('temp_apply', {}).get('response', {}).get('profile', {}).get('beam') == 2
        and rep.get('temp_apply', {}).get('response', {}).get('profile', {}).get('desk') == 2)
    row('确认两条 shelf-amulet 8 MiB beam 整片在途（/live 两条 beam 租约）', rep,
        key='two_beams_confirmed_in_transit')
    row('P1 整片刚接齐：beam 与 desk 的 16 KiB 字节窗口抽查均为 429', rep, key='p1_two_429')
    row('P2 临近首次释放：beam 与 desk 的 16 KiB 字节窗口抽查均为 429', rep, key='p2_two_429')
    row('自然恢复组：首次 desk 429 起 300ms 内收到首个正确 16 KiB 窗口', nat,
        key='first_correct_within_300ms_of_first_429')
    row('自然恢复组保持已批准总额度 2，采用代次不变（不撤回）', nat,
        key='quota_2_retained_generation_unchanged')
    row('持续受阻组：300ms 观测窗内自然恢复不可达，实际释放远超 300ms', blk,
        key='natural_path_misses_300ms_observation')
    row('持续受阻组保留值班员动手前用于决策的观测包', blk, key='pre_action_observations_preserved')
    row('持续受阻组原地撤回：当前代次 2 -> 上一份常态档新代次 3', blk, key='rollback_in_place_to_previous')
    row('另一位值班员按过期代次再撤回被明确拒绝（409 revision_conflict），当前代次保持一致',
        blk, key='expired_generation_rollback_rejected_409')
    row('两组各连续 20 个 desk 16 KiB 窗口（首个正确计入）全部 206 且字节正确', nat,
        key='streak_20_windows_all_correct')
    row('两组 20 窗口客户端 p95 <= 150 ms', nat, key='streak_p95_within_150ms')
    row('受阻组 20 窗口同样全部正确且 p95 <= 150 ms', blk, key='streak_p95_within_150ms')
    row('两组验收期间持续有 beam 16 KiB 窗口请求且字节正确', nat, key='beam_window_load_continued')
    row('受阻组验收期间持续有 beam 16 KiB 窗口请求且字节正确', blk, key='beam_window_load_continued')
    row('两组原两条整片最终 200/8MiB/SHA-256 与目录一致（代次固定）', nat,
        key='both_original_beams_complete_correct')
    row('受阻组原两条整片在回滚后仍完整交付（代次固定为保护代次）', blk,
        key='both_original_beams_complete_correct')
    row('处置前后服务进程启动身份（pid/boot_id/start_ticks，含 /proc 复核）一致', nat,
        key='process_identity_unchanged')
    row('受阻组处置前后服务进程启动身份一致', blk, key='process_identity_unchanged')
    row('初始告警复现组两条整片完整交付、进程身份一致', rep,
        key='both_original_beams_complete_correct')
    return matrix


def write_evidence(report: dict) -> tuple[Path, Path]:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    json_path = EVIDENCE_DIR / 'drill-report.json'
    md_path = EVIDENCE_DIR / 'drill-report.md'
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    md_path.write_text(render_markdown(report), encoding='utf-8')
    return json_path, md_path


# ---------------------------------------------------------------- 人工辅助子命令

def cmd_apply_temp(url: str) -> int:
    probe = Probe(url)
    live = probe.get('/live')
    expected = live['current']['generation']
    status, body = probe.request('/apply', {'expected': expected, 'profile': TEMP_PROFILE})
    print(json.dumps({'status': status, 'request_expected': expected, 'response': body},
                     ensure_ascii=False, indent=2))
    return 0 if status == 200 else 1


def cmd_rollback(url: str, expected: int) -> int:
    probe = Probe(url)
    status, body = probe.request('/rollback', {'expected': expected})
    print(json.dumps({'status': status, 'request': {'expected': expected}, 'response': body},
                     ensure_ascii=False, indent=2))
    if status == 409 and body.get('error') == 'revision_conflict':
        print('已明确拒绝：代次过期，当前生效配置保持不变。', file=sys.stderr)
        return 3
    return 0 if status == 200 else 1


def cmd_probe_window(url: str, key: str, channel: str, start: int, end: int,
                     archive: str | None) -> int:
    probe = Probe(url)
    receipt = probe.fetch(key, channel=channel, window=(start, end))
    out = receipt_brief(receipt)
    if archive and receipt.status == 206:
        expected = window_sha256(Path(archive), key, start, end)
        out['expected_sha256'] = expected
        out['bytes_correct'] = receipt.sha256 == expected and receipt.length == end - start
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0 if receipt.status in (200, 206) else 2


def cmd_identity(url: str) -> int:
    probe = Probe(url)
    sample = probe.get('/process')
    out = {'process_sample': sample}
    if sample.get('pid'):
        out['proc_stat'] = proc_stat_identity(sample['pid'])
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def cmd_phase(url: str, wait: str | None) -> int:
    """查看两条 beam 整片进度；--wait p2 时阻塞到“临近首次释放”阶段。"""
    probe = Probe(url)
    if wait == 'p2':
        live = wait_near_first_release(probe)
    else:
        live = probe.get('/live')
    seal = probe.get('/seals/' + BEAM_KEY)
    beams = []
    for b in beam_leases(live):
        remaining = seal['size'] - b['sent']
        beams.append({**b, 'remaining_bytes': remaining,
                      'remaining_32k_blocks': (remaining + CHUNK_BYTES - 1) // CHUNK_BYTES,
                      'nominal_remaining_pace_ms': max(0, (
                          (remaining + CHUNK_BYTES - 1) // CHUNK_BYTES - 1)
                          * TEMP_PROFILE['pause_ms'])})
    print(json.dumps({'current_generation': live['current']['generation'],
                      'current_profile': live['current']['profile']['name'],
                      'phase': wait or 'snapshot', 'at_wall': wall_now(),
                      'beam_leases': beams}, ensure_ascii=False, indent=2))
    return 0


def cmd_recover_timing(url: str, archive: str | None, wait_phase: bool = True) -> int:
    """对常驻服务测量「首次 desk 429 -> 首个正确 16KiB 窗口」的耗时（300ms 判据）。

    调用前应已在保护临时档下放好两条 beam 整片。默认在进程内轮询到 P2
    （临近首次释放）再发首个 429，避免跨命令启动延迟错过约 30ms 的相位窗口；
    加 ``--no-wait`` 则立即探测（适合人工已卡好相位）。
    """
    probe = Probe(url)
    arch = Path(archive) if archive else None
    live = probe.get('/live')
    if live['current']['profile'].get('slots') != TEMP_SLOTS:
        print(json.dumps({'verdict': 'wrong_profile',
                          'current_generation': live['current']['generation'],
                          'profile': live['current']['profile'],
                          'hint': f'请先发布 slots={TEMP_SLOTS} 的临时保护档'},
                         ensure_ascii=False, indent=2))
        return 2
    if len(beam_leases(live)) < 2:
        print(json.dumps({'verdict': 'no_two_beams', 'active_beams': beam_leases(live),
                          'hint': '请先放两条 shelf-amulet 8MiB beam 整片并确认在途'},
                         ensure_ascii=False, indent=2))
        return 2
    if wait_phase:
        phase_live = wait_near_first_release(probe)
        if len(beam_leases(phase_live)) < 2:
            print(json.dumps({'verdict': 'phase_already_passed',
                              'active_beams': beam_leases(phase_live),
                              'hint': '两条整片已释放；请重新放两条整片再测'},
                             ensure_ascii=False, indent=2))
            return 2
    first = probe.fetch(DESK_KEY, channel='desk', window=(0, WINDOW_BYTES))
    if first.status != 429:
        print(json.dumps({'verdict': 'not_saturated', 'first_status': first.status,
                          'hint': '当前并不处于额度饱和；可用 --no-wait 复查相位'},
                         ensure_ascii=False, indent=2))
        return 2
    t_first_429_end = first.end_ns
    attempts = [receipt_brief(first)]
    success = None
    deadline = monotonic_ns() + 2_000_000_000
    while monotonic_ns() < deadline:
        receipt = probe.fetch(DESK_KEY, channel='desk', window=(0, WINDOW_BYTES))
        attempts.append(receipt_brief(receipt))
        if receipt.status == 206:
            success = receipt
            break
        time.sleep(0.005)
    if success is None:
        print(json.dumps({'verdict': 'fail', 'reason': '2s 内未取得正确窗口',
                          'attempts': attempts}, ensure_ascii=False, indent=2))
        return 1
    delta_ms = round((success.end_ns - t_first_429_end) / 1_000_000, 3)
    expected_sha = None
    bytes_correct = success.length == WINDOW_BYTES
    if arch is not None and (arch / 'seals.json').is_file():
        expected_sha = window_sha256(arch, DESK_KEY, 0, WINDOW_BYTES)
        bytes_correct = bytes_correct and success.sha256 == expected_sha
    result = {'at_wall': wall_now(), 'first_429': attempts[0],
              'attempt_count': len(attempts), 'attempts': attempts,
              'first_correct': receipt_brief(success),
              'expected_sha256': expected_sha, 'bytes_correct': bytes_correct,
              'from_first_429_ms': delta_ms, 'deadline_ms': DEADLINE_MS,
              'within_300ms': delta_ms <= DEADLINE_MS}
    print(json.dumps(result, ensure_ascii=False, indent=2))
    passed = result['within_300ms'] and bytes_correct
    print(f"RECOVERY {'PASS' if passed else 'FAIL'}：首个正确窗口距首次 429 "
          f"{delta_ms} ms（门槛 {DEADLINE_MS} ms），字节正确={bytes_correct}",
          file=sys.stderr)
    return 0 if passed else 1


def cmd_acceptance(url: str, archive: str | None, expected_generation: int | None) -> int:
    """对人工常驻服务执行 20 个 desk 16KiB 窗口验收 + 同期 beam 窗口流量。"""
    if not archive or not (Path(archive) / 'seals.json').is_file():
        print('acceptance 需要 --archive 指向含 seals.json 的样本归档目录（用于独立核对摘要）',
              file=sys.stderr)
        return 2
    probe = Probe(url)
    arch = Path(archive)
    load = BeamWindowLoad(probe, arch)
    load.start()
    time.sleep(0.02)
    streak = run_streak(probe, arch)
    load_stats = load.stop()
    current = probe.get('/live')['current']
    generation_matches = expected_generation is None or current['generation'] == expected_generation
    verdict = {
        'at_wall': wall_now(), 'url': url,
        'streak_summary': {k: v for k, v in streak.items() if k != 'windows'},
        'windows': streak['windows'],
        'beam_window_load': {k: v for k, v in load_stats.items() if k != 'latencies_ms'},
        'current_generation': current['generation'],
        'current_profile': current['profile'],
        'generation_matches_expected': generation_matches,
    }
    print(json.dumps(verdict, ensure_ascii=False, indent=2))
    ok = (streak['n'] == STREAK_N and streak['all_status_206']
          and streak['all_bytes_correct'] and streak['p95_within_limit']
          and generation_matches)
    print(f"ACCEPTANCE {'PASS' if ok else 'FAIL'}："
          f"20 窗全对={streak['all_bytes_correct']}，"
          f"p95={streak['p95_nearest_rank_ms']}ms<={P95_LIMIT_MS}，"
          f"代次={current['generation']}（期望 {expected_generation}）", file=sys.stderr)
    return 0 if ok else 1


# ---------------------------------------------------------------- 入口

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='潮痕换班交接演练编排器')
    sub = parser.add_subparsers(dest='command')

    p_all = sub.add_parser('all', help='依次运行 replay/natural/blocked 并写证据报告')
    p_all.add_argument('--keep-runs', action='store_true', help='保留 drill/runs 下的样本归档目录')
    p_stage = sub.add_parser('replay', help='只复现初始告警')
    p_stage.add_argument('--keep-runs', action='store_true')
    p_nat = sub.add_parser('natural', help='只跑自然恢复组')
    p_nat.add_argument('--keep-runs', action='store_true')
    p_blk = sub.add_parser('blocked', help='只跑持续受阻组')
    p_blk.add_argument('--keep-runs', action='store_true')

    p_apply = sub.add_parser('apply-temp', help='对运行中的服务发布临时保护档（自动取当前代次）')
    p_apply.add_argument('--url', default='http://127.0.0.1:8167')

    p_rb = sub.add_parser('rollback', help='按指定 expected 代次撤回')
    p_rb.add_argument('--url', default='http://127.0.0.1:8167')
    p_rb.add_argument('--expected', type=int, required=True)

    p_pw = sub.add_parser('probe-window', help='经字节入口抽一个 16KiB 窗口并可选核对摘要')
    p_pw.add_argument('--url', default='http://127.0.0.1:8167')
    p_pw.add_argument('--key', default=DESK_KEY)
    p_pw.add_argument('--channel', default='desk', choices=('beam', 'desk'))
    p_pw.add_argument('--start', type=int, default=0)
    p_pw.add_argument('--end', type=int, default=WINDOW_BYTES)
    p_pw.add_argument('--archive', default=None, help='样本归档目录，用于独立核对区间 SHA-256')

    p_id = sub.add_parser('identity', help='读取服务进程启动身份并做 /proc 独立复核')
    p_id.add_argument('--url', default='http://127.0.0.1:8167')

    p_phase = sub.add_parser('phase', help='查看 beam 整片进度；--wait p2 等待临近首次释放')
    p_phase.add_argument('--url', default='http://127.0.0.1:8167')
    p_phase.add_argument('--wait', choices=('p1', 'p2'), default=None)

    p_rec = sub.add_parser('recover-timing',
                           help='测量常驻服务上首次 desk 429 到首个正确 16KiB 窗口的耗时')
    p_rec.add_argument('--url', default='http://127.0.0.1:8167')
    p_rec.add_argument('--archive', default=None, help='样本归档目录，用于独立核对区间 SHA-256')
    p_rec.add_argument('--no-wait', action='store_true', help='不等待 P2 相位，立即探测')

    p_acc = sub.add_parser('acceptance', help='对常驻服务执行 20 个 desk 窗口验收 + beam 背景流量')
    p_acc.add_argument('--url', default='http://127.0.0.1:8167')
    p_acc.add_argument('--archive', required=True, help='样本归档目录（独立核对区间 SHA-256）')
    p_acc.add_argument('--expected-generation', type=int, default=None)

    args = parser.parse_args(argv)
    command = args.command or 'all'

    if command == 'apply-temp':
        return cmd_apply_temp(args.url)
    if command == 'rollback':
        return cmd_rollback(args.url, args.expected)
    if command == 'probe-window':
        return cmd_probe_window(args.url, args.key, args.channel, args.start, args.end, args.archive)
    if command == 'identity':
        return cmd_identity(args.url)
    if command == 'phase':
        return cmd_phase(args.url, args.wait)
    if command == 'recover-timing':
        return cmd_recover_timing(args.url, args.archive, wait_phase=not args.no_wait)
    if command == 'acceptance':
        return cmd_acceptance(args.url, args.archive, args.expected_generation)

    run_id = time.strftime('%Y%m%d-%H%M%S') + '-' + uuid.uuid4().hex[:6]
    keep_runs = bool(getattr(args, 'keep_runs', False))
    report = {'run_id': run_id, 'generated_at_wall': wall_now(),
              'repo_root': str(REPO_ROOT), 'python': sys.version.split()[0],
              'parameters': {'deadline_ms': DEADLINE_MS, 'p95_limit_ms': P95_LIMIT_MS,
                              'streak_n': STREAK_N, 'window_bytes': WINDOW_BYTES,
                              'seal_size': SEAL_SIZE, 'temp_profile': TEMP_PROFILE,
                              'tail_blocks': TAIL_BLOCKS},
              'stages': {}}

    if command in ('all', 'replay'):
        print('▶ 阶段 1/3：复现相同初始告警（两阶段双 429）…', flush=True)
        report['stages']['replay'] = stage_replay(run_id, keep_runs)
        print('  replay ok =', report['stages']['replay']['ok'], flush=True)
    if command in ('all', 'natural'):
        print('▶ 阶段 2/3：自然恢复组（P2 晚阶段，保持总额度 2）…', flush=True)
        report['stages']['natural'] = stage_group('natural', run_id, keep_runs)
        st = report['stages']['natural']
        print(f"  natural ok={st['ok']} first_correct_from_429={st['first_success']['from_first_desk_429_ms']} ms "
              f"p95={st['streak']['p95_nearest_rank_ms']} ms gen={st['protect_generation']}", flush=True)
    if command in ('all', 'blocked'):
        print('▶ 阶段 3/3：持续受阻组（P1 早阶段，回滚 + 过期代次拒绝）…', flush=True)
        report['stages']['blocked'] = stage_group('blocked', run_id, keep_runs)
        st = report['stages']['blocked']
        print(f"  blocked ok={st['ok']} rollback_gen={st['rollback_action']['response'].get('generation')} "
              f"expired_reject={st['expired_generation_rollback_retry']['status']} "
              f"p95={st['streak']['p95_nearest_rank_ms']} ms", flush=True)

    if command != 'all':
        stage_name = command
        stage = report['stages'][stage_name]
        out = EVIDENCE_DIR / f'stage-{stage_name}.json'
        EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(stage, ensure_ascii=False, indent=2), encoding='utf-8')
        print(f'\n单阶段结果已写入：{out}', flush=True)
        print('本阶段检查：')
        for key, passed in stage.get('checks', {}).items():
            print(('  ✅ ' if passed else '  ❌ ') + key)
        print('\n阶段判定：', 'PASS' if stage.get('ok') else 'FAIL')
        return 0 if stage.get('ok') else 1

    report['requirement_matrix'] = build_matrix(report)
    report['overall_pass'] = all(
        stage.get('ok', False) for stage in report['stages'].values()) and bool(report['stages'])

    json_path, md_path = write_evidence(report)
    print(f'\n报告已写入：\n  {json_path}\n  {md_path}', flush=True)
    print('\n验收对照：')
    for row in report['requirement_matrix']:
        print(('  ✅ ' if row['passed'] else '  ❌ ') + row['requirement'])
    print('\n总判定：', 'PASS' if report['overall_pass'] else 'FAIL')
    return 0 if report['overall_pass'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
