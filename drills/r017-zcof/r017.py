#!/usr/bin/env python3
"""r017-zcof 诊断演练编排器（潮痕 Tidemark Relay）。

目标：在同一个、进程启动身份不变的 relay 进程内，用固定种子样本归档
（shelf-amulet 8 MiB / shelf-beacon 8 MiB）与仓内两份策略
（profiles/steady.json、profiles/conserve.json）复现“策略发布成功后，
同一观察窗口仍出现两笔约 2–3 秒下载收据”的告警，并给出：

  1. 当班视角（只有聚合耗时 + /live 当前代次）无法判断的事项；
  2. 按请求对应的证据（客户端收据 + X-Tide-Generation + 服务端交付簿 +
     /live 在途轨迹 + 变更簿 + 进程身份）；
  3. 分开改变“服务策略”与“接收方式”的对照，以及调换发起顺序的复核；
  4. 缺失客户端收据时的服务端-only 重建；
  5. 原地处置（同一进程 apply steady）后 8 次完整下载复核（p95<=900ms）。

只依赖标准库与仓内 relay 包。用法：

    python3 drills/r017-zcof/r017.py run \
        [--out drills/r017-zcof/runs/run-YYYYmmdd-HHMMSS] \
        [--publish drills/r017-zcof/observations]

脚本会自行播种独立归档、启动唯一服务进程、跑完所有阶段并关闭它；
所有原始观测写入 --out，规范化证据复制到 --publish。
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import http.client
import json
import math
import os
import platform
import shutil
import socket
import subprocess
import sys
import threading
import time
from dataclasses import asdict
from pathlib import Path
from urllib.parse import urlencode

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
sys.path.insert(0, str(REPO_ROOT))

from relay.probe import Probe  # noqa: E402
from relay.seed import seed  # noqa: E402

AMULET = "shelf-amulet"
BEACON = "shelf-beacon"
FULL_SIZE = 8 * 2**20
BUDGET_P95_MS = 900.0
SLOW_BAND_MIN_MS = 1900.0
SLOW_BAND_MAX_MS = 4500.0
PACED_SLOW = 0.020  # 客户端每读 64 KiB 后停 20 ms -> 8 MiB 约 2.6–2.8 s


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------

def monotonic_ns() -> int:
    return time.monotonic_ns()


def utc_stamp() -> str:
    return time.strftime("%Y%m%d-%H%M%S", time.gmtime())


def write_json(path: Path, payload) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
                    encoding="utf-8")


def sha256_file_slice(path: Path, start: int = 0, end: int | None = None) -> tuple[int, str]:
    digest = hashlib.sha256()
    length = 0
    with path.open("rb") as handle:
        if start:
            handle.seek(start)
        remaining = None if end is None else end - start
        while remaining is None or remaining > 0:
            block = handle.read(min(1 << 20, remaining) if remaining is not None else 1 << 20)
            if not block:
                break
            digest.update(block)
            length += len(block)
            if remaining is not None:
                remaining -= len(block)
    return length, digest.hexdigest()


def p95_nearest_rank(values: list[float]) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    rank = math.ceil(0.95 * len(ordered))
    return round(ordered[rank - 1], 3)


def p95_linear(values: list[float]) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return round(ordered[0], 3)
    pos = 0.95 * (len(ordered) - 1)
    low = int(math.floor(pos))
    frac = pos - low
    high = min(low + 1, len(ordered) - 1)
    return round(ordered[low] * (1 - frac) + ordered[high] * frac, 3)


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]
    finally:
        sock.close()


def git_head() -> str | None:
    try:
        result = subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT,
                               capture_output=True, text=True, timeout=10)
        return result.stdout.strip() if result.returncode == 0 else None
    except OSError:
        return None


# ---------------------------------------------------------------------------
# 带块间隔观测的接收端（最终 8 次复核用；读法与 relay/probe.py 同构）
# ---------------------------------------------------------------------------

def continuous_fetch(host: str, port: int, key: str, channel: str = "beam",
                     window: tuple[int, int] | None = None, pace_s: float = 0.0) -> dict:
    fields = {"channel": channel}
    if window is not None:
        fields.update(zip(("start", "end"), window))
    url = f"/tide/v1/seals/{key}/bytes?" + urlencode(fields)
    connection = http.client.HTTPConnection(host, port, timeout=12)
    digest = hashlib.sha256()
    received = 0
    read_wait_ms: list[float] = []
    chunk_sizes: list[int] = []
    start = monotonic_ns()
    try:
        connection.connect()
        connection.request("GET", url)
        response = connection.getresponse()
        generation = int(response.getheader("X-Tide-Generation", "0"))
        serial = int(response.getheader("X-Tide-Stream", "0"))
        status = response.status
        content_range = response.getheader("Content-Range", "")
        while True:
            call_started = monotonic_ns()
            data = response.read(65_536)
            call_ended = monotonic_ns()
            if not data:
                break
            read_wait_ms.append(round((call_ended - call_started) / 1_000_000, 4))
            chunk_sizes.append(len(data))
            received += len(data)
            digest.update(data)
            if pace_s:
                time.sleep(pace_s)
        end = monotonic_ns()
        gaps_sorted = sorted(read_wait_ms)
        gap_p95 = p95_linear(gaps_sorted) or 0.0
        return {
            "status": status,
            "generation": generation,
            "serial": serial,
            "length": received,
            "sha256": digest.hexdigest(),
            "elapsed_ms": round((end - start) / 1_000_000, 3),
            "start_ns": start,
            "end_ns": end,
            "content_range": content_range,
            "reader": "r017.continuous_fetch(64KiB blocks)",
            "chunk_count": len(chunk_sizes),
            "chunk_sizes_min": min(chunk_sizes) if chunk_sizes else 0,
            "chunk_sizes_max": max(chunk_sizes) if chunk_sizes else 0,
            "read_wait_max_ms": round(max(read_wait_ms), 4) if read_wait_ms else 0.0,
            "read_wait_p95_ms": gap_p95,
            "read_wait_samples_ms": read_wait_ms,
        }
    finally:
        connection.close()


# ---------------------------------------------------------------------------
# 检查登记簿
# ---------------------------------------------------------------------------

class Checks:
    def __init__(self) -> None:
        self.rows: list[dict] = []

    def add(self, check_id: str, desc: str, ok: bool, **detail) -> bool:
        row = {"id": check_id, "desc": desc, "ok": bool(ok)}
        row.update(detail)
        self.rows.append(row)
        return bool(ok)

    @property
    def all_ok(self) -> bool:
        return all(row["ok"] for row in self.rows)


# ---------------------------------------------------------------------------
# 全局逐请求台账（导出 timeline.csv / per-request-audit.json）
# ---------------------------------------------------------------------------

class Book:
    def __init__(self) -> None:
        self.rows: list[dict] = []

    def add(self, phase: str, leg_id: str, role: str, reader_method: str,
            spec: dict, receipt: dict, server_record: dict | None,
            file_check: dict | None, classification: str,
            crossed_events: list[str], complete_received: bool,
            receiver_disconnect: bool) -> None:
        self.rows.append({
            "phase": phase,
            "leg_id": leg_id,
            "role": role,
            "reader_method": reader_method,
            "channel": spec.get("channel", "beam"),
            "key": spec.get("key", AMULET),
            "window": spec.get("window"),
            "pace_s": spec.get("pace_s", 0.0),
            "abandon": bool(spec.get("abandon")),
            "dispatch_delay_s": spec.get("delay_s", 0.0),
            "status": receipt.get("status"),
            "serial": receipt.get("serial"),
            "admission_generation": receipt.get("generation"),
            "client_elapsed_ms": receipt.get("elapsed_ms"),
            "client_start_ns": receipt.get("start_ns"),
            "client_end_ns": receipt.get("end_ns"),
            "client_bytes": receipt.get("length"),
            "client_sha256": receipt.get("sha256"),
            "content_range": receipt.get("content_range", ""),
            "server_result": (server_record or {}).get("result"),
            "server_sent": (server_record or {}).get("sent"),
            "server_expected": (server_record or {}).get("expected"),
            "server_elapsed_ms": (server_record or {}).get("elapsed_ms"),
            "server_admitted_ns": (server_record or {}).get("admitted_ns"),
            "server_finished_ns": (server_record or {}).get("finished_ns"),
            "file_digest_match": (file_check or {}).get("digest_match"),
            "crossed_publish_events": crossed_events,
            "complete_received": complete_received,
            "receiver_disconnect": receiver_disconnect,
            "classification": classification,
        })

    def write_csv(self, path: Path) -> None:
        if not self.rows:
            return
        fields = list(self.rows[0].keys())
        with path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            for row in self.rows:
                flat = dict(row)
                for key in ("window", "crossed_publish_events"):
                    flat[key] = json.dumps(flat[key], ensure_ascii=False)
                writer.writerow(flat)


# ---------------------------------------------------------------------------
# /live 采样线程
# ---------------------------------------------------------------------------

class LiveSampler(threading.Thread):
    def __init__(self, probe: Probe, interval_s: float = 0.05) -> None:
        super().__init__(daemon=True, name="live-sampler")
        self.probe = probe
        self.interval_s = interval_s
        self.stop_event = threading.Event()
        self.rows: list[dict] = []
        self.errors = 0

    def run(self) -> None:
        while not self.stop_event.is_set():
            client_ns = monotonic_ns()
            try:
                live = self.probe.get("/live")
                self.rows.append({
                    "client_ns": client_ns,
                    "server_captured_ns": live["captured_ns"],
                    "current_generation": live["current"]["generation"],
                    "current_profile": live["current"]["profile"],
                    "active": [
                        {k: lease[k] for k in ("serial", "channel", "key", "generation",
                                               "expected", "admitted_ns", "sent")}
                        for lease in live["active"]
                    ],
                })
            except Exception:  # 采样失败不影响演练
                self.errors += 1
            self.stop_event.wait(self.interval_s)

    def stop(self) -> None:
        self.stop_event.set()
        self.join(timeout=5)


# ---------------------------------------------------------------------------
# 服务进程 / 身份 / 子进程工具
# ---------------------------------------------------------------------------

def start_server(out_dir: Path, port: int) -> tuple[subprocess.Popen, Probe, object]:
    archive = out_dir / "archive"
    seed(archive)  # 固定种子生成 18 MiB 样本；目录必须不存在
    log_handle = (out_dir / "server.log").open("wb")
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    command = [sys.executable, "-m", "relay",
               "--archive", str(archive),
               "--profile", str(REPO_ROOT / "profiles" / "conserve.json"),
               "--host", "127.0.0.1", "--port", str(port)]
    proc = subprocess.Popen(command, cwd=str(REPO_ROOT), env=env,
                           stdout=log_handle, stderr=subprocess.STDOUT)
    probe = Probe(f"http://127.0.0.1:{port}")
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            log_handle.flush()
            raise RuntimeError(f"relay 进程提前退出 rc={proc.returncode}，见 server.log")
        try:
            probe.get("/seals")
            break
        except Exception:
            time.sleep(0.1)
    else:
        proc.kill()
        raise RuntimeError("等待 relay 健康超时")
    return proc, probe, log_handle


def stop_server(proc: subprocess.Popen, log_handle) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
    try:
        log_handle.close()
    except OSError:
        pass


def process_identity(probe: Probe, pid: int) -> dict:
    endpoint = probe.get("/process")
    result: dict = {"endpoint_sample": endpoint}
    stat_path = Path(f"/proc/{pid}/stat")
    io_path = Path(f"/proc/{pid}/io")
    boot_path = Path("/proc/sys/kernel/random/boot_id")
    try:
        stat_text = stat_path.read_text(encoding="utf-8")
        rest = stat_text.rsplit(")", 1)[1].split()
        result["proc_stat"] = {"state": rest[0], "threads": int(rest[17]),
                              "start_ticks": int(rest[19])}
        io_counters = {}
        for line in io_path.read_text(encoding="utf-8").splitlines():
            key, value = line.split(":", 1)
            io_counters[key] = int(value.strip())
        result["proc_io"] = io_counters
        result["boot_id"] = boot_path.read_text(encoding="utf-8").strip()
    except OSError as error:
        result["procfs_error"] = str(error)
    return result


def clock_calibration(probe: Probe, samples: int = 6) -> dict:
    offsets = []
    pairs = []
    for _ in range(samples):
        before = monotonic_ns()
        process_sample = probe.get("/process")
        after = monotonic_ns()
        midpoint = (before + after) // 2
        offset = process_sample["captured_ns"] - midpoint
        offsets.append(offset)
        pairs.append({"client_before_ns": before, "client_after_ns": after,
                      "server_captured_ns": process_sample["captured_ns"],
                      "offset_ns": offset})
    offsets.sort()
    return {"median_offset_ns": offsets[len(offsets) // 2], "samples": pairs}


def run_stock_traffic(port: int, count: int, parallel: int, pace: float = 0.0,
                      window_bytes: int = 0, tag: str = "") -> dict:
    url = f"http://127.0.0.1:{port}"
    command = [sys.executable, "-m", "relay.operator", "traffic", url,
               "--count", str(count), "--parallel", str(parallel)]
    if pace:
        command += ["--pace", str(pace)]
    if window_bytes:
        command += ["--window-bytes", str(window_bytes)]
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    started = time.monotonic()
    completed = subprocess.run(command, cwd=str(REPO_ROOT), env=env,
                               capture_output=True, text=True, timeout=180)
    wall_ms = round((time.monotonic() - started) * 1000, 3)
    parsed = None
    parse_error = None
    try:
        parsed = json.loads(completed.stdout)
    except json.JSONDecodeError as error:
        parse_error = str(error)
    return {
        "tag": tag,
        "command": "python3 -m relay.operator " + " ".join(command[2:]),
        "returncode": completed.returncode,
        "wall_ms": wall_ms,
        "stdout_json": parsed,
        "stdout_raw": completed.stdout,
        "stderr_tail": completed.stderr[-4000:],
        "parse_error": parse_error,
    }


def operator_apply_cli(port: int, profile_name: str, tag: str) -> dict:
    url = f"http://127.0.0.1:{port}"
    command = [sys.executable, "-m", "relay.operator", "apply", url, profile_name]
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    completed = subprocess.run(command, cwd=str(REPO_ROOT), env=env,
                               capture_output=True, text=True, timeout=60)
    parsed = None
    try:
        parsed = json.loads(completed.stdout.strip())
    except json.JSONDecodeError:
        pass
    return {"tag": tag, "command": "python3 -m relay.operator apply " + url + f" {profile_name}",
            "returncode": completed.returncode, "stdout": completed.stdout.strip(),
            "parsed": parsed, "stderr_tail": completed.stderr[-2000:]}


def driver_apply(probe: Probe, profile_name: str, tag: str) -> dict:
    live = probe.get("/live")
    expected = live["current"]["generation"]
    profile = json.loads((REPO_ROOT / "profiles" / f"{profile_name}.json").read_text(encoding="utf-8"))
    started = monotonic_ns()
    status, body = probe.request("/apply", {"expected": expected, "profile": profile})
    ended = monotonic_ns()
    after = probe.get("/live")
    event = next((ev for ev in after["changes"]
                  if ev["to"] == (body or {}).get("generation") and ev["action"] == "apply"), None)
    return {"tag": tag, "profile_name": profile_name, "request_expected": expected,
            "http_status": status, "response": body,
            "client_call_mid_ns": (started + ended) // 2,
            "change_event": event,
            "live_current_after": after["current"]}


# ---------------------------------------------------------------------------
# 单请求执行与证据富化
# ---------------------------------------------------------------------------

def execute_leg(probe: Probe, spec: dict) -> dict:
    """按 spec 用仓内 Probe（traffic 同款读循环）执行一笔请求。"""
    started_dispatch = monotonic_ns()
    try:
        if spec.get("tracked_continuous"):
            receipt = continuous_fetch(probe.host, probe.port, spec["key"],
                                       channel=spec.get("channel", "beam"),
                                       window=spec.get("window"),
                                       pace_s=spec.get("pace_s", 0.0))
        else:
            receipt_obj = probe.fetch(
                spec["key"],
                channel=spec.get("channel", "beam"),
                window=spec.get("window"),
                read_delay=spec.get("pace_s", 0.0),
                abandon=bool(spec.get("abandon")),
            )
            receipt = asdict(receipt_obj)
        receipt["dispatch_ns"] = started_dispatch
        receipt["error"] = None
        return receipt
    except Exception as error:  # 逐笔记录，不让单腿中断编排
        return {"status": None, "generation": None, "serial": None, "length": 0,
                "sha256": None, "elapsed_ms": None, "start_ns": None, "end_ns": None,
                "content_range": "", "dispatch_ns": started_dispatch,
                "error": f"{type(error).__name__}: {error}"}


def run_specs(probe: Probe, specs: list[dict]) -> dict[str, dict]:
    results: dict[str, dict] = {}
    threads: list[threading.Thread] = []

    def worker(spec: dict) -> None:
        delay = spec.get("delay_s", 0.0)
        if delay:
            time.sleep(delay)
        results[spec["id"]] = execute_leg(probe, spec)

    for spec in specs:
        thread = threading.Thread(target=worker, args=(spec,),
                                  name=f"leg-{spec['id']}", daemon=True)
        thread.start()
        threads.append(thread)
    for thread in threads:
        thread.join(timeout=90)
    return results


def wait_lease_progress(probe: Probe, serial: int, min_sent: int, timeout_s: float = 8.0) -> dict:
    deadline = time.monotonic() + timeout_s
    last = None
    while time.monotonic() < deadline:
        live = probe.get("/live")
        for lease in live["active"]:
            if lease["serial"] == serial:
                last = lease
                if lease["sent"] >= min_sent:
                    return lease
        time.sleep(0.02)
    raise TimeoutError(f"等待 serial={serial} sent>={min_sent} 超时，最后状态={last}")


def first_active_serial(probe: Probe, key: str, channel: str, generation: int,
                        timeout_s: float = 8.0) -> int:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        live = probe.get("/live")
        for lease in live["active"]:
            if (lease["key"] == key and lease["channel"] == channel
                    and lease["generation"] == generation):
                return lease["serial"]
        time.sleep(0.02)
    raise TimeoutError(f"未等到 {key}/{channel} gen={generation} 的在途租约")


def drain_active(probe: Probe, timeout_s: float = 15.0) -> list:
    deadline = time.monotonic() + timeout_s
    last_active = []
    while time.monotonic() < deadline:
        live = probe.get("/live")
        last_active = live["active"]
        if not last_active:
            return []
        time.sleep(0.05)
    return last_active


def deliveries_map(deliveries_payload: dict) -> dict[int, dict]:
    return {row["serial"]: row for row in deliveries_payload.get("recent", [])}


def file_verification(archive: Path, spec: dict, receipt: dict, seal_sha: str) -> dict:
    key = spec["key"]
    path = archive / f"{key}.capture"
    window = spec.get("window")
    if spec.get("abandon"):
        length, digest = sha256_file_slice(path, 0, receipt.get("length") or 0)
        expected_len = receipt.get("length")
    elif window is not None:
        length, digest = sha256_file_slice(path, window[0], window[1])
        expected_len = window[1] - window[0]
    else:
        length, digest = sha256_file_slice(path)
        expected_len = FULL_SIZE if key == AMULET else length
        if key == AMULET:
            expected_len = FULL_SIZE
    received_len = receipt.get("length") or 0
    return {
        "archive_file": path.name,
        "file_bytes_read": length,
        "file_sha256": digest,
        "expected_length": expected_len,
        "receipt_length": received_len,
        "catalog_sha256": seal_sha if key == AMULET else None,
        "digest_match": digest == (receipt.get("sha256") or "") and received_len == expected_len
        if not spec.get("abandon") else
        digest == (receipt.get("sha256") or "") and received_len == (receipt.get("length") or 0),
        "note": "abandon 腿只核对客户端实际收下前缀的摘要" if spec.get("abandon") else
                ("窗口按文件切片独立计算摘要" if window is not None else "整片按归档文件全量重算摘要"),
    }


def crossed_events_for(server_record: dict | None, events: list[dict]) -> list[str]:
    if not server_record:
        return []
    admitted = server_record.get("admitted_ns")
    finished = server_record.get("finished_ns")
    crossed = []
    for event in events:
        at = event.get("at_ns")
        if admitted is not None and finished is not None and admitted < at < finished:
            crossed.append(f"gen{event['from']}->gen{event['to']}@{at}")
    return crossed


def classify(spec: dict, receipt: dict, server_record: dict | None,
             file_check: dict, policy_by_generation: dict[int, str]) -> str:
    if receipt.get("error"):
        return "client_error"
    if spec.get("abandon") or (server_record or {}).get("result") == "client_gone":
        return "receiver_disconnect_after_few_bytes"
    if spec.get("window") is not None:
        return "desk_or_window_complete_verified" if file_check.get("digest_match") else "window_digest_mismatch"
    complete = (receipt.get("status") == 200 and receipt.get("length") == FULL_SIZE
                and file_check.get("digest_match")
                and (server_record or {}).get("result") == "complete"
                and (server_record or {}).get("sent") == FULL_SIZE)
    if not complete:
        return "incomplete_or_unverified"
    gen = receipt.get("generation")
    elapsed = receipt.get("elapsed_ms") or 0.0
    policy = policy_by_generation.get(gen)
    pace = spec.get("pace_s", 0.0) or 0.0
    if elapsed >= SLOW_BAND_MIN_MS and elapsed <= SLOW_BAND_MAX_MS:
        if policy == "conserve" and pace == 0.0:
            return "slow_server_pinned_old_generation"
        if policy == "steady" and pace > 0:
            return "slow_receiver_read_pacing"
        if policy == "conserve" and pace > 0:
            return "slow_both_old_policy_and_client_pace"
        return "slow_unattributed_needs_contrast"
    if elapsed <= BUDGET_P95_MS:
        return "fast_budget_complete"
    return "complete_but_over_budget"


def enrich_book(book: Book, phase: str, spec: dict, receipt: dict,
                server_map: dict[int, dict], archive: Path, seals_by_key: dict,
                events: list[dict], policy_by_generation: dict[int, str]) -> dict:
    serial = receipt.get("serial")
    server_record = server_map.get(serial) if serial is not None else None
    seal_sha = seals_by_key.get(spec["key"], {}).get("sha256", "")
    file_check = file_verification(archive, spec, receipt, seal_sha)
    crossed = crossed_events_for(server_record, events)
    disconnect = bool(spec.get("abandon")) or (server_record or {}).get("result") == "client_gone"
    complete_received = bool(
        not disconnect and receipt.get("status") in (200, 206)
        and file_check.get("digest_match")
        and (server_record or {}).get("result") in ("complete", None)
    )
    if spec.get("abandon"):
        complete_received = False
    label = classify(spec, receipt, server_record, file_check, policy_by_generation)
    book.add(phase, spec["id"], spec.get("role", spec["id"]),
             spec.get("reader_method", "relay.probe.Probe.fetch"), spec, receipt,
             server_record, file_check, label, crossed, complete_received, disconnect)
    return {"spec": spec, "receipt": receipt, "server_record": server_record,
            "file_verification": file_check, "crossed_publish_events": crossed,
            "classification": label}


# ---------------------------------------------------------------------------
# 各演练阶段
# ---------------------------------------------------------------------------

def phase_traffic_baseline(port: int, probe: Probe, out_dir: Path, archive: Path,
                           seals_by_key: dict, checks: Checks, book: Book,
                           policy_by_generation: dict[int, str]) -> dict:
    """仓内 traffic 原样跑两笔并发整片（起始策略 conserve gen1）。"""
    artifact = run_stock_traffic(port, count=2, parallel=2, tag="traffic-conserve-pair")
    write_json(out_dir / "traffic-conserve-pair.json", artifact)
    payload = artifact.get("stdout_json") or {}
    receipts = payload.get("receipts", []) if payload else []
    deliveries = probe.get("/deliveries")
    server_map = deliveries_map(deliveries)
    events = list(reversed(probe.get("/live")["changes"]))
    check_id = "T0-rc"
    checks.add(check_id, "stock traffic 两笔并发命令退出码为 0", artifact["returncode"] == 0,
              returncode=artifact["returncode"], stderr_tail=artifact["stderr_tail"][-500:])
    checks.add("T0-count", "traffic 产出 2 笔收据", len(receipts) == 2, count=len(receipts))
    for index, receipt in enumerate(receipts):
        checks.add(f"T0-r{index}-gen", f"T0 第 {index+1} 笔接单代次为 1（conserve）",
                   receipt.get("generation") == 1, generation=receipt.get("generation"))
        checks.add(f"T0-r{index}-slow", f"T0 第 {index+1} 笔耗时落在 2–3 秒告警带",
                   SLOW_BAND_MIN_MS <= receipt.get("elapsed_ms", 0) <= SLOW_BAND_MAX_MS,
                   elapsed_ms=receipt.get("elapsed_ms"))
        checks.add(f"T0-r{index}-full", f"T0 第 {index+1} 笔完整实收且摘要匹配",
                   receipt.get("status") == 200 and receipt.get("length") == FULL_SIZE
                   and receipt.get("sha256") == "79f3f79d4bb02dfa1bffdeeacc9ca516753573d31e39bc1d79178f07df43565f",
                   length=receipt.get("length"), sha256=receipt.get("sha256"))
    before = payload.get("before") or {}
    after = payload.get("after") or {}
    checks.add("T0-same-process", "traffic 前后进程身份一致（pid/boot_id/start_ticks）",
               all(before.get(k) == after.get(k) for k in ("pid", "boot_id", "start_ticks"))
               and before.get("pid") is not None,
               before_pid=before.get("pid"), after_pid=after.get("pid"),
               before_start=before.get("start_ticks"), after_start=after.get("start_ticks"))
    # 纳入统一逐请求台账（stock traffic 收据与自定义编排同表核对）
    for index, receipt in enumerate(receipts):
        spec = {"id": f"T0-{index+1:02d}", "key": AMULET, "channel": "beam",
                "window": None, "pace_s": 0.0, "abandon": False, "delay_s": 0.0,
                "role": "stock traffic 双笔并发基线"}
        serial = receipt.get("serial")
        server_record = server_map.get(serial) if serial is not None else None
        file_check = file_verification(archive, spec, receipt, seals_by_key[AMULET]["sha256"])
        label = classify(spec, receipt, server_record, file_check, policy_by_generation)
        crossed = crossed_events_for(server_record, events)
        book.add("traffic-baseline", spec["id"], spec["role"],
                 "relay.operator traffic -> Probe.fetch 默认快读", spec, receipt,
                 server_record, file_check, label, crossed,
                 receipt.get("length") == FULL_SIZE and file_check["digest_match"], False)
    return artifact


def phase_alert_window(probe: Probe, out_dir: Path, archive: Path,
                       seals_by_key: dict, checks: Checks, book: Book,
                       policy_by_generation: dict[int, str]) -> dict:
    """核心告警窗口：A1 旧代次慢流在途时发布 steady，随后交错 B1/C/D/W。"""
    sampler = LiveSampler(probe)
    sampler.start()
    window_started = monotonic_ns()

    a1_spec = {"id": "A1-old-pinned", "phase": "alert", "role": "旧代次在途慢下载（服务端节奏）",
               "key": AMULET, "channel": "beam", "window": None, "pace_s": 0.0,
               "abandon": False, "delay_s": 0.0,
               "reader_method": "Probe.fetch 默认 64KiB 连续读（无客户端停顿）"}
    a1_result: dict = {}
    a1_thread = threading.Thread(
        target=lambda: a1_result.update(execute_leg(probe, a1_spec)),
        name="leg-A1-old-pinned", daemon=True)
    a1_thread.start()

    # 等 A1 以 gen1 接单并确实交付到一半以上，确保发布跨过它的在途生命周期
    a1_serial = first_active_serial(probe, AMULET, "beam", generation=1)
    a1_gate = wait_lease_progress(probe, a1_serial, min_sent=2_000_000)
    checks.add("W-A1-midflight", "发布前 A1 已接单且已交付 >=2 MiB（发布跨过在途流）",
               a1_gate["serial"] == a1_serial and a1_gate["sent"] >= 2_000_000,
               serial=a1_serial, sent_at_gate=a1_gate["sent"],
               admitted_ns=a1_gate["admitted_ns"])

    pre_live = probe.get("/live")
    apply_p = driver_apply(probe, "steady", "P1-publish-steady-inside-window")
    p_gen = apply_p["response"]["generation"]
    policy_by_generation[p_gen] = "steady"
    p_event = apply_p["change_event"]
    checks.add("W-publish", "窗口内发布 steady 成功且生成新代次",
               apply_p["http_status"] == 200 and p_gen == 2 and p_event is not None
               and p_event["from"] == 1 and p_event["to"] == 2,
               apply=apply_p)

    after_apply_live = probe.get("/live")

    specs = [
        {"id": "B1-client-paced", "phase": "alert",
         "role": "发布后新代次但接收端慢读的慢下载（接收方式成因）",
         "key": AMULET, "channel": "beam", "window": None, "pace_s": PACED_SLOW,
         "abandon": False, "delay_s": 0.0,
         "reader_method": "Probe.fetch 每读 64KiB 后 sleep 20ms（--pace 0.02 等价读法）"},
        {"id": "C1-post-budget", "phase": "alert",
         "role": "发布后按预算收完的新请求 1",
         "key": AMULET, "channel": "beam", "window": None, "pace_s": 0.0,
         "abandon": False, "delay_s": 0.10,
         "reader_method": "Probe.fetch 默认连续快读"},
        {"id": "D1-abort-few-bytes", "phase": "alert",
         "role": "只收 4096 字节即带 RST 断开的请求",
         "key": AMULET, "channel": "beam", "window": None, "pace_s": 0.0,
         "abandon": True, "delay_s": 0.25,
         "reader_method": "Probe.fetch(abandon=True)：读 4096 后 SO_LINGER(1,0) 关闭"},
        {"id": "W1-desk-window", "phase": "alert",
         "role": "独立 desk 通道窗口（shelf-beacon 251..12777）",
         "key": BEACON, "channel": "desk", "window": (251, 12777), "pace_s": 0.0,
         "abandon": False, "delay_s": 0.45,
         "reader_method": "Probe.fetch 窗口读，默认连续快读"},
        {"id": "C2-post-budget", "phase": "alert",
         "role": "发布后按预算收完的新请求 2",
         "key": AMULET, "channel": "beam", "window": None, "pace_s": 0.0,
         "abandon": False, "delay_s": 0.70,
         "reader_method": "Probe.fetch 默认连续快读"},
        {"id": "C3-post-budget", "phase": "alert",
         "role": "发布后按预算收完的新请求 3",
         "key": AMULET, "channel": "beam", "window": None, "pace_s": 0.0,
         "abandon": False, "delay_s": 1.00,
         "reader_method": "Probe.fetch 默认连续快读"},
    ]
    other_results = run_specs(probe, specs)
    a1_thread.join(timeout=90)
    results = {"A1-old-pinned": a1_result}
    results.update(other_results)

    leftover = drain_active(probe)
    sampler.stop()
    deliveries = probe.get("/deliveries")
    write_json(out_dir / "live-sampler.json",
               {"interval_s": sampler.interval_s, "errors": sampler.errors,
                "rows": sampler.rows})
    server_map = deliveries_map(deliveries)
    events = list(reversed(probe.get("/live")["changes"]))  # 时间正序

    enriched = {}
    for spec in [a1_spec] + specs:
        receipt = results.get(spec["id"]) or {"error": "missing result"}
        enriched[spec["id"]] = enrich_book(
            book, "alert-window", spec, receipt, server_map, archive,
            seals_by_key, events, policy_by_generation)

    # 关键重叠量：A1（旧代次服务端慢）与 B1（新代次接收端慢）
    a1r = enriched["A1-old-pinned"]["receipt"]
    b1r = enriched["B1-client-paced"]["receipt"]
    overlap_ns = max(0, min(a1r["end_ns"], b1r["end_ns"]) - max(a1r["start_ns"], b1r["start_ns"]))
    pair_overlap_s = round(overlap_ns / 1e9, 3)

    # 采样轨迹中“当前代次已变、A1 仍以旧代次在途且 sent 增长”的证据段
    trace = []
    for row in sampler.rows:
        active_a1 = [a for a in row["active"] if a["serial"] == a1_serial]
        if row["current_generation"] >= p_gen or active_a1:
            trace.append({"client_ns": row["client_ns"],
                           "current_generation": row["current_generation"],
                           "current_profile_name": row["current_profile"]["name"],
                           "a1_active": active_a1[0] if active_a1 else None,
                           "other_active": [a for a in row["active"] if a["serial"] != a1_serial]})

    artifact = {
        "window_started_ns": window_started,
        "publish": apply_p,
        "post_apply_live_current": after_apply_live["current"],
        "a1_gate": a1_gate,
        "pair_overlap_s_A1_B1": pair_overlap_s,
        "legs": enriched,
        "generation_transition_trace": trace,
        "deliveries_snapshot": deliveries,
        "active_after_drain": leftover,
        "sampler_errors": sampler.errors,
    }
    write_json(out_dir / "alert-window.json", artifact)

    # ---- 针对本窗口的硬性核对 ----
    a1 = enriched["A1-old-pinned"]
    b1 = enriched["B1-client-paced"]
    checks.add("W-A1-gen", "A1 响应头/交付簿接单代次=1（发布前旧策略）",
               a1["receipt"]["generation"] == 1 and a1["server_record"]["generation"] == 1,
               receipt_gen=a1["receipt"]["generation"],
               server_gen=a1["server_record"]["generation"])
    checks.add("W-A1-crossed", "A1 实际跨过发布（接单早于变更、结束晚于变更）",
               "gen1->gen2@" in " ".join(a1["crossed_publish_events"]) and bool(a1["crossed_publish_events"]),
               crossed=a1["crossed_publish_events"])
    checks.add("W-A1-slow", "A1 完整下载耗时在 2–3 秒告警带（conserve 服务端节奏）",
               SLOW_BAND_MIN_MS <= a1["receipt"]["elapsed_ms"] <= SLOW_BAND_MAX_MS,
               elapsed_ms=a1["receipt"]["elapsed_ms"])
    checks.add("W-A1-complete", "A1 8MiB 完整实收、摘要与归档文件一致、服务端 complete",
               a1["receipt"]["length"] == FULL_SIZE and a1["file_verification"]["digest_match"]
               and a1["server_record"]["result"] == "complete"
               and a1["server_record"]["sent"] == FULL_SIZE,
               classification=a1["classification"])
    checks.add("W-B1-gen", "B1 接单代次=发布后的新代次 2（steady）",
               b1["receipt"]["generation"] == p_gen and b1["server_record"]["generation"] == p_gen,
               receipt_gen=b1["receipt"]["generation"], p_gen=p_gen)
    checks.add("W-B1-post", "B1 在发布之后接单（未跨过发布）",
               not b1["crossed_publish_events"]
               and b1["server_record"]["admitted_ns"] > p_event["at_ns"],
               crossed=b1["crossed_publish_events"])
    checks.add("W-B1-slow", "B1 耗时同样落在 2–3 秒告警带（但读法是客户端慢停顿）",
               SLOW_BAND_MIN_MS <= b1["receipt"]["elapsed_ms"] <= SLOW_BAND_MAX_MS,
               elapsed_ms=b1["receipt"]["elapsed_ms"], pace_s=PACED_SLOW)
    checks.add("W-B1-complete", "B1 虽慢但 8MiB 完整实收、摘要一致、服务端 complete",
               b1["receipt"]["length"] == FULL_SIZE and b1["file_verification"]["digest_match"]
               and b1["server_record"]["result"] == "complete",
               classification=b1["classification"])
    checks.add("W-overlap", "A1 与 B1 耗时区间真实重叠 >=0.5s", pair_overlap_s >= 0.5,
               overlap_s=pair_overlap_s)
    checks.add("W-trace-old-lease", "采样轨迹记录到 current=gen2 而 A1 仍为 gen1 在途且 sent 增长",
               any(row["current_generation"] == 2 and row["a1_active"]
                   and row["a1_active"]["generation"] == 1 for row in trace)
               and max((row["a1_active"]["sent"] for row in trace if row["a1_active"]), default=0) > 2_000_000,
               trace_points=len(trace))
    for cid in ("C1-post-budget", "C2-post-budget", "C3-post-budget"):
        leg = enriched[cid]
        checks.add(f"W-{cid}-budget", f"{cid} 接入 gen2、完整收完且客户端耗时 <=900ms 预算",
                   leg["receipt"]["generation"] == p_gen
                   and leg["receipt"]["status"] == 200
                   and leg["receipt"]["length"] == FULL_SIZE
                   and leg["file_verification"]["digest_match"]
                   and leg["receipt"]["elapsed_ms"] <= BUDGET_P95_MS,
                   elapsed_ms=leg["receipt"]["elapsed_ms"],
                   classification=leg["classification"])
    d1 = enriched["D1-abort-few-bytes"]
    checks.add("W-D1-abort", "D1 只收 4096 字节、客户端主动断开，服务端记 client_gone 且 sent<expected",
               d1["receipt"]["length"] == 4096 and d1["receipt"]["status"] == 200
               and d1["file_verification"]["digest_match"]
               and d1["server_record"]["result"] == "client_gone"
               and d1["server_record"]["sent"] < d1["server_record"]["expected"],
               receipt_len=d1["receipt"]["length"],
               server_sent=(d1["server_record"] or {}).get("sent"),
               classification=d1["classification"])
    w1 = enriched["W1-desk-window"]
    checks.add("W-W1-desk", "W1 独立 desk 窗口 206/精确区间/代次2/切片摘要一致/服务端 complete",
               w1["receipt"]["status"] == 206 and w1["receipt"]["length"] == 12_526
               and w1["receipt"]["content_range"] == "bytes 251-12776/8388608"
               and w1["receipt"]["generation"] == p_gen
               and w1["file_verification"]["digest_match"]
               and w1["server_record"]["result"] == "complete"
               and w1["server_record"]["channel"] == "desk",
               content_range=w1["receipt"]["content_range"],
               classification=w1["classification"])
    checks.add("W-drain", "窗口结束后 /live 无在途租约", leftover == [], leftover=leftover)

    # 当班聚合视角（只有两笔慢收据的聚合耗时 + 发布后当前代次）
    aggregate_view = {
        "naive_observation_window": "同一次 P1(gen1 conserve -> gen2 steady) 发布前后",
        "two_slow_receipts": [
            {"leg_id": "A1-old-pinned", "client_elapsed_ms": a1r["elapsed_ms"],
             "receipt_generation_header_available_but_not_used_by_shift": a1r["generation"]},
            {"leg_id": "B1-client-paced", "client_elapsed_ms": b1r["elapsed_ms"],
             "receipt_generation_header_available_but_not_used_by_shift": b1r["generation"]},
        ],
        "aggregate": {
            "count": 2,
            "min_elapsed_ms": min(a1r["elapsed_ms"], b1r["elapsed_ms"]),
            "max_elapsed_ms": max(a1r["elapsed_ms"], b1r["elapsed_ms"]),
            "mean_elapsed_ms": round((a1r["elapsed_ms"] + b1r["elapsed_ms"]) / 2, 3),
            "overlap_s": pair_overlap_s,
            "span_s": round((max(a1r["end_ns"], b1r["end_ns"])
                             - min(a1r["start_ns"], b1r["start_ns"])) / 1e9, 3),
        },
        "live_current_after_publish": {
            "generation": after_apply_live["current"]["generation"],
            "profile_name": after_apply_live["current"]["profile"]["name"],
            "chunk_bytes": after_apply_live["current"]["profile"]["chunk_bytes"],
            "pause_ms": after_apply_live["current"]["profile"]["pause_ms"],
            "slots": after_apply_live["current"]["profile"]["slots"],
            "beam": after_apply_live["current"]["profile"]["beam"],
            "desk": after_apply_live["current"]["profile"]["desk"],
        },
        "publish_confirmation": {"http_status": apply_p["http_status"],
                                 "response_generation": p_gen,
                                 "change_event": p_event},
        "cannot_judge_from_these_two_measurements_only": [
            "无法判断每笔慢收据的接单代次：聚合耗时不含代次归属，而 /live 当前代次只描述新接单，"
            "不回溯已在途租约（A1 接单于 gen1 却在 gen2 生效后才结束）。",
            "无法区分慢在服务端交付节奏还是接收端读取方式：conserve 的 8ms/32KiB 节奏与客户端 "
            "20ms/64KiB 慢读都能产生 2–3 秒的完整收据。",
            "无法确认实收完整性：耗时与当前代次都不包含字节数与 SHA-256；慢收据也可能是截断或断开。",
            "无法判断是否存在接收端中途断开及其释放情况。",
            "因此无法决定该不该再改服务策略：再发一次 steady 是幂等空操作，改回 conserve 则会"
            "把服务端节奏性慢流重新强加给所有新接单。",
        ],
    }
    write_json(out_dir / "shift-aggregate-view.json", aggregate_view)
    return artifact


def phase_contrasts(probe: Probe, out_dir: Path, archive: Path,
                    seals_by_key: dict, checks: Checks, book: Book,
                    policy_by_generation: dict[int, str], port: int) -> dict:
    """单变量对照：先固定 steady 改接收读法，再改服务策略到 conserve，最后原地处置回 steady。"""
    specs = [
        {"id": "K1-steady-fast", "phase": "contrast-axis",
         "role": "对照基线：gen2 steady + 快接收",
         "key": AMULET, "channel": "beam", "window": None, "pace_s": 0.0,
         "abandon": False, "delay_s": 0.0,
         "reader_method": "Probe.fetch 默认连续快读"},
        {"id": "K2-steady-paced", "phase": "contrast-axis",
         "role": "接收方式轴：同 gen2 steady，仅把客户端读块停顿改为 20ms",
         "key": AMULET, "channel": "beam", "window": None, "pace_s": PACED_SLOW,
         "abandon": False, "delay_s": 0.0,
         "reader_method": "Probe.fetch 每 64KiB sleep 20ms"},
    ]
    results = run_specs(probe, specs)
    deliveries = probe.get("/deliveries")
    server_map = deliveries_map(deliveries)
    events = list(reversed(probe.get("/live")["changes"]))
    enriched = {}
    for spec in specs:
        enriched[spec["id"]] = enrich_book(book, "contrast-axis", spec,
                                          results[spec["id"]], server_map, archive,
                                          seals_by_key, events, policy_by_generation)

    apply_cons = driver_apply(probe, "conserve", "C1-contrast-apply-conserve")
    c_gen = apply_cons["response"]["generation"]
    policy_by_generation[c_gen] = "conserve"
    checks.add("K-apply-conserve", "对照需要：原地发布 conserve 生成 gen3",
               apply_cons["http_status"] == 200 and c_gen == 3
               and apply_cons["change_event"]["from"] == 2 and apply_cons["change_event"]["to"] == 3,
               apply=apply_cons)

    k3_spec = {"id": "K3-conserve-fast", "phase": "contrast-axis",
               "role": "服务策略轴：gen3 conserve + 同一快接收（只改服务策略）",
               "key": AMULET, "channel": "beam", "window": None, "pace_s": 0.0,
               "abandon": False, "delay_s": 0.0,
               "reader_method": "Probe.fetch 默认连续快读（与 K1 完全相同的接收端）"}
    k3_receipt = execute_leg(probe, k3_spec)
    deliveries = probe.get("/deliveries")
    server_map = deliveries_map(deliveries)
    events = list(reversed(probe.get("/live")["changes"]))
    enriched["K3-conserve-fast"] = enrich_book(
        book, "contrast-axis", k3_spec, k3_receipt, server_map, archive,
        seals_by_key, events, policy_by_generation)

    # 原地处置：用仓内 operator apply CLI 在同一进程把 steady 发回，生成最终代次
    remediation_cli = operator_apply_cli(port, "steady", "R-remediation-operator-apply-steady")
    time.sleep(0.15)
    live_after = probe.get("/live")
    r_gen = live_after["current"]["generation"]
    policy_by_generation[r_gen] = "steady"
    remediation_event = next((ev for ev in live_after["changes"] if ev["to"] == r_gen), None)
    checks.add("R-cli-apply-steady", "原地处置：operator apply steady 退出 0 且产生新代次",
               remediation_cli["returncode"] == 0 and remediation_cli["parsed"] == {"generation": r_gen}
               and r_gen == 4 and live_after["current"]["profile"]["name"] == "常态交付"
               and remediation_event is not None and remediation_event["from"] == 3,
               cli=remediation_cli, live_current=live_after["current"], event=remediation_event)

    drain_active(probe)

    k1 = enriched["K1-steady-fast"]
    k2 = enriched["K2-steady-paced"]
    k3 = enriched["K3-conserve-fast"]
    checks.add("K1-fast-budget", "K1 gen2 steady+快读：<=900ms 完整摘要一致",
               k1["receipt"]["generation"] == 2 and k1["receipt"]["elapsed_ms"] <= BUDGET_P95_MS
               and k1["file_verification"]["digest_match"], elapsed_ms=k1["receipt"]["elapsed_ms"])
    checks.add("K2-receiver-cause", "K2 同代次 steady 仅改接收读法即进入 2–3s 带，且完整",
               k2["receipt"]["generation"] == 2
               and SLOW_BAND_MIN_MS <= k2["receipt"]["elapsed_ms"] <= SLOW_BAND_MAX_MS
               and k2["file_verification"]["digest_match"], elapsed_ms=k2["receipt"]["elapsed_ms"])
    checks.add("K3-policy-cause", "K3 同快接收仅把服务策略换成 conserve 即进入 2–3s 带，且完整",
               k3["receipt"]["generation"] == 3
               and SLOW_BAND_MIN_MS <= k3["receipt"]["elapsed_ms"] <= SLOW_BAND_MAX_MS
               and k3["file_verification"]["digest_match"]
               and k3["server_record"]["result"] == "complete",
               elapsed_ms=k3["receipt"]["elapsed_ms"])
    policy_axis_speedup = round(k3["receipt"]["elapsed_ms"] / k1["receipt"]["elapsed_ms"], 2)
    receiver_axis_slowdown = round(k2["receipt"]["elapsed_ms"] / k1["receipt"]["elapsed_ms"], 2)
    checks.add("K-axis-separation", "两个单变量对照各自独立复现慢带（倍数均 >=5）",
               policy_axis_speedup >= 5 and receiver_axis_slowdown >= 5,
               policy_axis_ratio_conserve_vs_steady_fast=policy_axis_speedup,
               receiver_axis_ratio_paced_vs_fast_same_gen=receiver_axis_slowdown)

    artifact = {
        "K1_steady_fast": enriched["K1-steady-fast"],
        "K2_steady_paced": enriched["K2-steady-paced"],
        "apply_conserve": apply_cons,
        "K3_conserve_fast": enriched["K3-conserve-fast"],
        "remediation_cli": remediation_cli,
        "remediation_live_current": live_after["current"],
        "remediation_event": remediation_event,
        "axis_ratios": {
            "policy_axis_conserve_fast_over_steady_fast": policy_axis_speedup,
            "receiver_axis_steady_paced_over_steady_fast": receiver_axis_slowdown,
        },
        "policy_by_generation": policy_by_generation,
    }
    write_json(out_dir / "contrasts.json", artifact)
    return artifact


def _swap_round(probe: Probe, archive: Path, seals_by_key: dict, book: Book,
                events: list[dict], policy_by_generation: dict[int, str],
                round_id: str, order: str) -> dict:
    if order == "a-paced-first":
        specs = [
            {"id": f"{round_id}-P1", "role": "调换轮：慢读完整 1（最先发起）",
             "key": AMULET, "channel": "beam", "window": None, "pace_s": PACED_SLOW,
             "delay_s": 0.0, "reader_method": "Probe.fetch pace=20ms"},
            {"id": f"{round_id}-F1", "role": "调换轮：快读完整 1",
             "key": AMULET, "channel": "beam", "window": None, "pace_s": 0.0,
             "delay_s": 0.10, "reader_method": "Probe.fetch 快读"},
            {"id": f"{round_id}-D1", "role": "调换轮：少量字节断开",
             "key": AMULET, "channel": "beam", "window": None, "abandon": True,
             "delay_s": 0.20, "reader_method": "abandon 4096 + RST"},
            {"id": f"{round_id}-W1", "role": "调换轮：desk 窗口（0..100000）",
             "key": BEACON, "channel": "desk", "window": (0, 100_000),
             "delay_s": 0.35, "reader_method": "Probe.fetch 窗口快读"},
            {"id": f"{round_id}-F2", "role": "调换轮：快读完整 2",
             "key": AMULET, "channel": "beam", "window": None, "pace_s": 0.0,
             "delay_s": 0.50, "reader_method": "Probe.fetch 快读"},
            {"id": f"{round_id}-P2", "role": "调换轮：慢读完整 2（最后发起）",
             "key": AMULET, "channel": "beam", "window": None, "pace_s": PACED_SLOW,
             "delay_s": 0.65, "reader_method": "Probe.fetch pace=20ms"},
        ]
    else:  # b-order-swapped：把发起顺序整体调换（快读最先、慢读/desk/断开位置互换）
        specs = [
            {"id": f"{round_id}-F1", "role": "调换轮（换序）：快读完整 1（最先发起）",
             "key": AMULET, "channel": "beam", "window": None, "pace_s": 0.0,
             "delay_s": 0.0, "reader_method": "Probe.fetch 快读"},
            {"id": f"{round_id}-P1", "role": "调换轮（换序）：慢读完整 1",
             "key": AMULET, "channel": "beam", "window": None, "pace_s": PACED_SLOW,
             "delay_s": 0.10, "reader_method": "Probe.fetch pace=20ms"},
            {"id": f"{round_id}-W1", "role": "调换轮（换序）：desk 窗口（0..100000）",
             "key": BEACON, "channel": "desk", "window": (0, 100_000),
             "delay_s": 0.20, "reader_method": "Probe.fetch 窗口快读"},
            {"id": f"{round_id}-D1", "role": "调换轮（换序）：少量字节断开",
             "key": AMULET, "channel": "beam", "window": None, "abandon": True,
             "delay_s": 0.30, "reader_method": "abandon 4096 + RST"},
            {"id": f"{round_id}-P2", "role": "调换轮（换序）：慢读完整 2",
             "key": AMULET, "channel": "beam", "window": None, "pace_s": PACED_SLOW,
             "delay_s": 0.45, "reader_method": "Probe.fetch pace=20ms"},
            {"id": f"{round_id}-F2", "role": "调换轮（换序）：快读完整 2（最后发起）",
             "key": AMULET, "channel": "beam", "window": None, "pace_s": 0.0,
             "delay_s": 0.60, "reader_method": "Probe.fetch 快读"},
        ]
    results = run_specs(probe, specs)
    drain_active(probe)
    deliveries = probe.get("/deliveries")
    server_map = deliveries_map(deliveries)
    events = list(reversed(probe.get("/live")["changes"]))
    enriched = {}
    for spec in specs:
        enriched[spec["id"]] = enrich_book(
            book, "order-swap", spec, results[spec["id"]], server_map, archive,
            seals_by_key, events, policy_by_generation)
    label_counts: dict[str, int] = {}
    for leg in enriched.values():
        label_counts[leg["classification"]] = label_counts.get(leg["classification"], 0) + 1
    return {"order": order, "specs": specs, "legs": enriched,
            "label_counts": label_counts}


def phase_order_swap(probe: Probe, out_dir: Path, archive: Path,
                     seals_by_key: dict, checks: Checks, book: Book,
                     policy_by_generation: dict[int, str], r_gen: int) -> dict:
    live_events = list(reversed(probe.get("/live")["changes"]))
    round_a = _swap_round(probe, archive, seals_by_key, book, live_events,
                         policy_by_generation, "SWAPA", "a-paced-first")
    round_b = _swap_round(probe, archive, seals_by_key, book, live_events,
                          policy_by_generation, "SWAPB", "b-order-swapped")
    write_json(out_dir / "order-swap.json", {"final_generation": r_gen,
                                             "round_a": round_a, "round_b": round_b})

    expected_counts = {
        "slow_receiver_read_pacing": 2,
        "fast_budget_complete": 2,
        "receiver_disconnect_after_few_bytes": 1,
        "desk_or_window_complete_verified": 1,
    }
    checks.add("SWAP-a-labels", "顺序 A（慢读先发起）分类计数符合预期",
               round_a["label_counts"] == expected_counts,
               label_counts=round_a["label_counts"])
    checks.add("SWAP-b-labels", "顺序 B（发起顺序调换后）分类计数仍符合预期",
               round_b["label_counts"] == expected_counts,
               label_counts=round_b["label_counts"])
    # 逐笔代次与阈值
    for round_name, round_artifact in (("A", round_a), ("B", round_b)):
        for leg_id, leg in round_artifact["legs"].items():
            receipt = leg["receipt"]
            if "P" in leg_id and "P" in leg_id.split("-")[1]:  # P1/P2 慢读腿
                ok = (receipt.get("generation") == r_gen
                      and SLOW_BAND_MIN_MS <= receipt.get("elapsed_ms", 0) <= SLOW_BAND_MAX_MS
                      and leg["file_verification"]["digest_match"])
                checks.add(f"SWAP-{round_name}-{leg_id}-paced",
                           f"调换轮 {round_name} {leg_id}：gen{r_gen} 慢读且完整", ok,
                           elapsed_ms=receipt.get("elapsed_ms"),
                           classification=leg["classification"])
            if leg_id.endswith("-F1") or leg_id.endswith("-F2"):
                ok = (receipt.get("generation") == r_gen
                      and receipt.get("elapsed_ms", 9999) <= BUDGET_P95_MS
                      and leg["file_verification"]["digest_match"])
                checks.add(f"SWAP-{round_name}-{leg_id}-fast",
                           f"调换轮 {round_name} {leg_id}：gen{r_gen} 快读 <=900ms", ok,
                           elapsed_ms=receipt.get("elapsed_ms"))
            if leg_id.endswith("-D1"):
                ok = (receipt.get("length") == 4096
                      and leg["server_record"]["result"] == "client_gone")
                checks.add(f"SWAP-{round_name}-{leg_id}-drop",
                           f"调换轮 {round_name} {leg_id}：少量字节断开被双方记录", ok)
            if leg_id.endswith("-W1"):
                ok = (receipt.get("status") == 206 and leg["file_verification"]["digest_match"]
                      and leg["server_record"]["channel"] == "desk")
                checks.add(f"SWAP-{round_name}-{leg_id}-desk",
                           f"调换轮 {round_name} {leg_id}：desk 窗口摘要核对一致", ok)
    return {"round_a": round_a, "round_b": round_b}


def phase_final_verification_controlled(port: int, probe: Probe, out_dir: Path, archive: Path,
                                         seals_by_key: dict, checks: Checks, book: Book,
                                         policy_by_generation: dict[int, str],
                                         r_gen: int) -> dict:
    # 1) 仓内 traffic 原生 8 笔、并发 4
    traffic8 = run_stock_traffic(port, count=8, parallel=4, tag="final8-traffic")
    write_json(out_dir / "final8-traffic.json", traffic8)
    t_payload = traffic8.get("stdout_json") or {}
    t_receipts = t_payload.get("receipts", []) if t_payload else []
    t_elapsed = [r["elapsed_ms"] for r in t_receipts]
    t_p95_nr = p95_nearest_rank(t_elapsed)
    t_p95_linear = p95_linear(t_elapsed)
    checks.add("F8-traffic-rc", "traffic --count 8 --parallel 4 退出码 0",
               traffic8["returncode"] == 0, returncode=traffic8["returncode"],
               stderr_tail=traffic8["stderr_tail"][-500:])
    checks.add("F8-traffic-count", "traffic 复核产出 8 笔收据且全部 200",
               len(t_receipts) == 8 and all(r["status"] == 200 for r in t_receipts),
               count=len(t_receipts), statuses=[r["status"] for r in t_receipts])
    checks.add("F8-traffic-gen", "8 笔 traffic 全部确认接入最终新代次",
               all(r["generation"] == r_gen for r in t_receipts),
               generations=sorted({r["generation"] for r in t_receipts}), required_gen=r_gen)
    checks.add("F8-traffic-digest", "8 笔 traffic 实收 SHA-256 全部等于封存摘要",
               all(r["sha256"] == seals_by_key[AMULET]["sha256"] for r in t_receipts))
    checks.add("F8-traffic-p95", "traffic 客户端 p95（最近秩）<= 900 ms",
               t_p95_nr is not None and t_p95_nr <= BUDGET_P95_MS,
               p95_nearest_rank_ms=t_p95_nr, p95_linear_ms=t_p95_linear,
               elapsed_ms_sorted=sorted(t_elapsed), threshold_ms=BUDGET_P95_MS)
    before = t_payload.get("before") or {}
    after = t_payload.get("after") or {}
    checks.add("F8-traffic-same-process", "最终复核 traffic 前后进程身份一致",
               all(before.get(k) == after.get(k) for k in ("pid", "boot_id", "start_ticks"))
               and before.get("pid") == probe.get("/process")["pid"])

    # stock traffic 的 8 笔也进入统一逐请求台账
    traffic_deliveries = deliveries_map(probe.get("/deliveries"))
    traffic_events = list(reversed(probe.get("/live")["changes"]))
    for index, receipt in enumerate(t_receipts):
        spec = {"id": f"F8T-{index+1:02d}", "key": AMULET, "channel": "beam",
                "window": None, "pace_s": 0.0, "abandon": False, "delay_s": 0.0,
                "role": "处置后 stock traffic 8 笔复核"}
        serial = receipt.get("serial")
        server_record = traffic_deliveries.get(serial) if serial is not None else None
        file_check = file_verification(archive, spec, receipt, seals_by_key[AMULET]["sha256"])
        label = classify(spec, receipt, server_record, file_check, policy_by_generation)
        crossed = crossed_events_for(server_record, traffic_events)
        book.add("final-8-traffic", spec["id"], spec["role"],
                 "relay.operator traffic --count 8 --parallel 4", spec, receipt,
                 server_record, file_check, label, crossed,
                 receipt.get("length") == FULL_SIZE and file_check["digest_match"], False)

    # 2) 仪器化 8 笔：并发上限 4（beam 额度 6），记录逐块读取间隔
    specs = [{"id": f"F8-{i+1:02d}", "phase": "final-8",
              "role": f"原地处置后第 {i+1} 次完整下载复核（仪器化持续读）",
              "key": AMULET, "channel": "beam", "window": None, "pace_s": 0.0,
              "abandon": False, "delay_s": 0.0, "tracked_continuous": True,
              "reader_method": "r017.continuous_fetch 64KiB 连续读 + 逐块等待观测"}
             for i in range(8)]
    results: dict[str, dict] = {}
    lock = threading.Lock()
    semaphore = threading.Semaphore(4)

    def controlled_worker(spec: dict) -> None:
        with semaphore:
            receipt = execute_leg(probe, spec)
        with lock:
            results[spec["id"]] = receipt

    threads = [threading.Thread(target=controlled_worker, args=(spec,),
                                name=f"leg-{spec['id']}", daemon=True) for spec in specs]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=90)
    drain_active(probe)

    deliveries = probe.get("/deliveries")
    server_map = deliveries_map(deliveries)
    events = list(reversed(probe.get("/live")["changes"]))
    enriched = {}
    for spec in specs:
        enriched[spec["id"]] = enrich_book(
            book, "final-8", spec, results[spec["id"]], server_map, archive,
            seals_by_key, events, policy_by_generation)

    f8_elapsed = [enriched[s["id"]]["receipt"]["elapsed_ms"] for s in specs]
    f8_p95_nr = p95_nearest_rank(f8_elapsed)
    f8_p95_linear = p95_linear(f8_elapsed)
    max_read_wait = max(enriched[s["id"]]["receipt"].get("read_wait_max_ms", 0) for s in specs)
    max_chunk_gap_p95 = max(enriched[s["id"]]["receipt"].get("read_wait_p95_ms", 0) for s in specs)
    all_ok = True
    per_leg = []
    for spec in specs:
        leg = enriched[spec["id"]]
        r = leg["receipt"]
        leg_ok = (r.get("status") == 200 and r.get("generation") == r_gen
                  and r.get("length") == FULL_SIZE and leg["file_verification"]["digest_match"]
                  and leg["server_record"] is not None
                  and leg["server_record"]["result"] == "complete"
                  and leg["server_record"]["sent"] == FULL_SIZE
                  and not leg["crossed_publish_events"]
                  and r.get("read_wait_max_ms", 0) < 500.0)
        all_ok = all_ok and leg_ok
        checks.add(f"F8-tracked-{spec['id']}",
                   f"{spec['id']}：接入 gen{r_gen}、完整实收摘要一致、服务端 complete、无中途断开/停滞",
                   leg_ok, elapsed_ms=r.get("elapsed_ms"),
                   read_wait_max_ms=r.get("read_wait_max_ms"),
                   chunks=r.get("chunk_count"),
                   crossed=leg["crossed_publish_events"],
                   classification=leg["classification"])
        per_leg.append({"leg_id": spec["id"], "elapsed_ms": r.get("elapsed_ms"),
                        "generation": r.get("generation"), "serial": r.get("serial"),
                        "chunk_count": r.get("chunk_count"),
                        "read_wait_max_ms": r.get("read_wait_max_ms"),
                        "sha256_match": leg["file_verification"]["digest_match"],
                        "server_result": (leg["server_record"] or {}).get("result")})
    checks.add("F8-tracked-p95", "仪器化 8 次下载客户端 p95（最近秩）<= 900 ms",
               f8_p95_nr is not None and f8_p95_nr <= BUDGET_P95_MS,
               p95_nearest_rank_ms=f8_p95_nr, p95_linear_ms=f8_p95_linear,
               elapsed_ms_sorted=sorted(f8_elapsed), threshold_ms=BUDGET_P95_MS)
    checks.add("F8-continuity", "8 次读取逐块等待最大值 <500ms（持续读取无停滞）",
               max_read_wait < 500.0, max_read_wait_ms=max_read_wait,
               max_read_wait_p95_ms=max_chunk_gap_p95)
    checks.add("F8-all-per-leg", "8 笔逐笔核对全部通过（代次/跨发布/完整/断开）", all_ok,
               per_leg=per_leg)

    # 3) 处置后再补一笔独立 desk 窗口并核对切片摘要
    desk_spec = {"id": "F-W1-desk-1MiB", "phase": "final-8",
                 "role": "处置后独立 desk 窗口复核（shelf-beacon 0..1MiB）",
                 "key": BEACON, "channel": "desk", "window": (0, 1 << 20),
                 "pace_s": 0.0, "abandon": False, "delay_s": 0.0,
                 "reader_method": "Probe.fetch 窗口快读"}
    desk_receipt = execute_leg(probe, desk_spec)
    deliveries = probe.get("/deliveries")
    server_map = deliveries_map(deliveries)
    desk_leg = enrich_book(book, "final-8", desk_spec, desk_receipt, server_map, archive,
                           seals_by_key, events, policy_by_generation)
    checks.add("F-W-desk", "处置后 desk 1MiB 窗口 206/代次4/文件切片摘要一致/服务端 complete",
               desk_receipt.get("status") == 206 and desk_receipt.get("length") == (1 << 20)
               and desk_receipt.get("generation") == r_gen
               and desk_leg["file_verification"]["digest_match"]
               and desk_leg["server_record"]["result"] == "complete",
               content_range=desk_receipt.get("content_range"),
               digest=desk_receipt.get("sha256"))

    artifact = {
        "required_generation": r_gen,
        "stock_traffic_8": {"artifact_file": "final8-traffic.json",
                            "p95_nearest_rank_ms": t_p95_nr,
                            "p95_linear_ms": t_p95_linear,
                            "elapsed_ms_sorted": sorted(t_elapsed),
                            "all_generations": sorted({r["generation"] for r in t_receipts})},
        "tracked_8": {"p95_nearest_rank_ms": f8_p95_nr,
                      "p95_linear_ms": f8_p95_linear,
                      "elapsed_ms_sorted": sorted(f8_elapsed),
                      "max_read_wait_ms": max_read_wait,
                      "legs": enriched},
        "final_desk_window": desk_leg,
        "per_leg_summary": per_leg,
    }
    write_json(out_dir / "final8-tracked.json", artifact)
    return artifact


def phase_server_only_reconstruction(probe: Probe, out_dir: Path,
                                     policy_by_generation: dict[int, str],
                                     applies_audit: list[dict]) -> dict:
    """模拟客户端收据全部缺失：只用服务端 /deliveries、/live、/process 重建归因。"""
    deliveries = probe.get("/deliveries")
    live = probe.get("/live")
    process_sample = probe.get("/process")
    events = list(reversed(live["changes"]))
    rows = []
    for record in deliveries.get("recent", []):
        crossed = crossed_events_for(record, events)
        gen = record.get("generation")
        policy = policy_by_generation.get(gen)
        slow = (record.get("elapsed_ms") or 0) >= SLOW_BAND_MIN_MS
        if record.get("result") == "client_gone":
            attribution = "服务端观察到对端断开（client_gone）；客户端实收字节数与摘要缺失"
        elif record.get("result") == "complete" and slow and policy == "conserve":
            attribution = "完整结束且耗时进入慢带；接单代次对应 conserve 慢节奏策略，" \
                          "可判定为旧/慢服务策略节奏（代次归属由响应头与交付簿一致固定）"
        elif record.get("result") == "complete" and slow and policy == "steady":
            attribution = "完整结束且服务端计时段也长；steady 下快读对照为亚秒，" \
                          "仅凭服务端无法区分接收端慢读/TCP 背压与主机争用，需客户端收据或对照重读"
        elif record.get("result") == "complete":
            attribution = "服务端完整交付（sent==expected）；注意 sent 是交给套接字的字节，" \
                           "不等同对端实收"
        else:
            attribution = f"服务端结局分类={record.get('result')}"
        rows.append({
            "serial": record["serial"], "channel": record["channel"], "key": record["key"],
            "admission_generation": gen, "policy_at_admission": policy,
            "expected_bytes": record["expected"], "server_sent_bytes": record["sent"],
            "result": record["result"], "server_elapsed_ms": record["elapsed_ms"],
            "admitted_ns": record["admitted_ns"], "finished_ns": record["finished_ns"],
            "crossed_change_events": crossed,
            "slow_band": slow, "server_only_attribution": attribution,
        })
    artifact = {
        "scope": "仅使用服务端观测（/deliveries、/live 变更簿与当前代次、/process、发布审计）；"
                 "未使用任何客户端收据、客户端时标或实收摘要",
        "process_identity": {"pid": process_sample.get("pid"),
                             "boot_id": process_sample.get("boot_id"),
                             "start_ticks": process_sample.get("start_ticks"),
                             "status": process_sample.get("status")},
        "current_generation": live["current"]["generation"],
        "change_events_time_ordered": events,
        "publish_audit": applies_audit,
        "delivery_totals": deliveries.get("totals"),
        "rows": rows,
        "conclusions_still_hold_without_client_receipts": [
            "发布是否成功：/apply 返回与 /live 当前代次、变更簿 from/to/at 三者一致即可确认，"
            "且代次单调递增、同内容重复发布不产生新代次。",
            "每笔请求的接单代次与通道/片段归属：交付簿记录在接单临界区固定的 generation/serial，"
            "可判定某慢收据是否属于发布前的旧代次在途租约（旧租约继续按旧 profile 交付是契约行为）。",
            "哪些请求跨过发布：用交付簿 admitted_ns/finished_ns 与变更簿 at_ns 在同一服务端时钟比较。",
            "服务端侧结局：complete（sent==expected）/ client_gone / io_error / 429 拒绝分类与额度释放。",
            "进程身份与工作量：/process 的 pid、boot_id、start_ticks 证明全程同一进程；"
            "rchar/read_bytes 前后差值可比较同采样条件下的实际读工作量（全进程累计口径）。",
            "介质封存身份与摘要：/seals 与归档文件可独立重算（演练中由编排器直接读文件；"
            "值班也可用 POST /inspect）。",
            "旧代次慢流的服务端节奏成因：当接单代次对应 conserve（chunk 32KiB/pause 8ms，"
            "8MiB 理论下限约 2.05s）且结果 complete 时，服务端策略归因成立。",
        ],
        "conclusions_that_require_client_receipts": [
            "对端实际实收字节数与 SHA-256：服务端 sent 只是写入套接字的字节，存在 TCP 缓冲/背压差异。",
            "客户端观测耗时与读取方法（是否 --pace 慢读、读块大小、调度/网络）："
            "steady 新代次下 2–3 秒完整慢收据的接收端成因必须靠客户端记录或接收方式对照才能锁定。",
            "断开时对端究竟收到多少字节（本演练 D1 的 4096 与 SO_LINGER RST 行为来自客户端收据）。",
            "客户端 p95 等端到端质量指标（最终 900ms 门限必须由客户端测量）。",
            "交付簿仅保留最近 256 条、变更簿最近 24 条；若记录已被驱逐，逐请求归属只能依赖"
            "已归档的观测快照或累计 Counter，本演练已把完整快照固化在 observations/ 中。",
        ],
    }
    write_json(out_dir / "server-only-reconstruction.json", artifact)
    return artifact


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------

CANONICAL_FILES = [
    "run-manifest.json", "process-identity.json", "clock-calibration.json",
    "shift-aggregate-view.json", "traffic-conserve-pair.json", "alert-window.json",
    "contrasts.json", "order-swap.json", "final8-traffic.json", "final8-tracked.json",
    "server-only-reconstruction.json", "per-request-audit.json", "checks.json",
    "timeline.csv", "live-sampler.json", "server-only-reconstruction.json",
]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="r017-zcof 潮痕发布前后慢收据诊断演练")
    parser.add_argument("command", nargs="?", default="run", choices=["run"])
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--publish", type=Path, default=SCRIPT_DIR / "observations")
    parser.add_argument("--port", type=int, default=None, help="默认自动选择空闲端口")
    args = parser.parse_args(argv)

    out_dir = args.out or SCRIPT_DIR / "runs" / f"run-{utc_stamp()}"
    out_dir.mkdir(parents=True, exist_ok=True)
    publish_dir = args.publish
    if publish_dir:
        publish_dir.mkdir(parents=True, exist_ok=True)

    port = args.port or free_port()
    checks = Checks()
    book = Book()
    policy_by_generation: dict[int, str] = {1: "conserve"}
    applies_audit: list[dict] = []

    manifest = {
        "task": "r017-run-zcof_v43",
        "title": "潮痕 shelf-amulet 发布前后 2–3s 慢收据告警复现与归因",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "python": sys.version.split()[0],
        "python_executable": sys.executable,
        "platform": platform.platform(),
        "repo_root": str(REPO_ROOT),
        "git_head": git_head(),
        "command_line": sys.argv,
        "port": port,
        "url": f"http://127.0.0.1:{port}",
        "initial_profile": "profiles/conserve.json (generation 1)",
        "sample_archive": {"seeds": ["shelf-amulet(8MiB)", "shelf-beacon(8MiB)", "ridge-echo(2MiB)"],
                           "generator": "relay/seed.py fixed Random(key)"},
        "thresholds": {"slow_band_ms": [SLOW_BAND_MIN_MS, SLOW_BAND_MAX_MS],
                       "final_p95_budget_ms": BUDGET_P95_MS,
                       "paced_reader_delay_s": PACED_SLOW},
        "out_dir": str(out_dir),
    }

    proc = None
    log_handle = None
    fatal = None
    try:
        proc, probe, log_handle = start_server(out_dir, port)
        manifest["server_pid"] = proc.pid
        write_json(out_dir / "run-manifest.json", manifest)

        identity_start = process_identity(probe, proc.pid)
        write_json(out_dir / "process-identity-start.json", identity_start)
        clock = clock_calibration(probe)
        write_json(out_dir / "clock-calibration.json", clock)
        checks.add("ENV-linux-procfs", "Linux procfs 进程观测可用且拿到 boot_id/start_ticks",
                   identity_start["endpoint_sample"].get("status") == "available"
                   and bool(identity_start.get("boot_id"))
                   and isinstance(identity_start.get("proc_stat", {}).get("start_ticks"), int),
                   pid=proc.pid, boot_id=identity_start.get("boot_id"),
                   start_ticks=identity_start.get("proc_stat", {}).get("start_ticks"),
                   clock_offset_median_ns=clock["median_offset_ns"])

        seals = probe.get("/seals")
        seals_by_key = {row["key"]: row for row in seals}
        amulet = seals_by_key[AMULET]
        checks.add("SEAL-amulet", "样本目录中 shelf-amulet 为 8MiB 且摘要与固定种子一致",
                   amulet["size"] == FULL_SIZE
                   and amulet["sha256"] == "79f3f79d4bb02dfa1bffdeeacc9ca516753573d31e39bc1d79178f07df43565f",
                   seal=amulet)
        # 独立重算归档摘要，确认样本归档本身正确
        arc_len, arc_sha = sha256_file_slice(out_dir / "archive" / f"{AMULET}.capture")
        checks.add("SEAL-file-rehash", "归档文件全量重算 SHA-256 与目录承诺一致",
                   arc_len == FULL_SIZE and arc_sha == amulet["sha256"],
                   file_bytes=arc_len, file_sha256=arc_sha)

        # 阶段 0：stock traffic 双笔并发（告警原始签名）
        t0 = phase_traffic_baseline(port, probe, out_dir, out_dir / "archive",
                                     seals_by_key, checks, book, policy_by_generation)
        applies_audit.append({"phase": "initial-server-start", "profile": "conserve",
                              "generation": 1, "mechanism": "startup --profile"})

        # 阶段 1：核心告警窗口（内含 P1 发布）
        window_artifact = phase_alert_window(probe, out_dir, out_dir / "archive",
                                             seals_by_key, checks, book,
                                             policy_by_generation)
        applies_audit.append(window_artifact["publish"])

        # 阶段 2：单变量对照 + 原地处置回 steady（CLI）
        contrast_artifact = phase_contrasts(probe, out_dir, out_dir / "archive",
                                            seals_by_key, checks, book,
                                            policy_by_generation, port)
        applies_audit.append(contrast_artifact["apply_conserve"])
        applies_audit.append({"phase": "remediation-cli",
                              "command": contrast_artifact["remediation_cli"]["command"],
                              "result": contrast_artifact["remediation_cli"]["parsed"],
                              "change_event": contrast_artifact["remediation_event"]})
        r_gen = contrast_artifact["remediation_live_current"]["generation"]

        # 阶段 3：调换发起顺序复核（两轮同构批次）
        phase_order_swap(probe, out_dir, out_dir / "archive", seals_by_key,
                         checks, book, policy_by_generation, r_gen)

        # 阶段 4：处置后 8 次完整下载复核（traffic 原生 p95 + 仪器化逐块）+ desk 窗口
        phase_final_verification_controlled(
            port, probe, out_dir, out_dir / "archive", seals_by_key, checks,
            book, policy_by_generation, r_gen)

        # 阶段 5：客户端收据缺失的服务端-only 重建
        phase_server_only_reconstruction(probe, out_dir, policy_by_generation, applies_audit)

        # 收尾进程身份复核（同一 PID）
        identity_end = process_identity(probe, proc.pid)
        identity_bundle = {"start": identity_start, "end": identity_end,
                           "consistent": (
                               identity_start["endpoint_sample"].get("pid")
                               == identity_end["endpoint_sample"].get("pid")
                               == proc.pid
                               and identity_start.get("boot_id") == identity_end.get("boot_id")
                               and identity_start.get("proc_stat", {}).get("start_ticks")
                               == identity_end.get("proc_stat", {}).get("start_ticks")
                               and identity_start["endpoint_sample"].get("boot_id")
                               == identity_end["endpoint_sample"].get("boot_id")
                               and identity_start["endpoint_sample"].get("start_ticks")
                               == identity_end["endpoint_sample"].get("start_ticks"))}
        write_json(out_dir / "process-identity.json", identity_bundle)
        checks.add("PROC-identity", "演练全程服务进程启动身份一致（同一 PID/boot_id/start_ticks）",
                   identity_bundle["consistent"],
                   pid=proc.pid,
                   start_start_ticks=identity_start.get("proc_stat", {}).get("start_ticks"),
                   end_start_ticks=identity_end.get("proc_stat", {}).get("start_ticks"),
                   boot_id=identity_start.get("boot_id"))

        book.write_csv(out_dir / "timeline.csv")
        write_json(out_dir / "per-request-audit.json",
                   {"generated_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    "rows": book.rows})
        checks_payload = {"generated_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                          "total": len(checks.rows),
                          "passed": sum(1 for row in checks.rows if row["ok"]),
                          "failed": sum(1 for row in checks.rows if not row["ok"]),
                          "rows": checks.rows}
        write_json(out_dir / "checks.json", checks_payload)
        manifest["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        manifest["checks"] = {"total": checks_payload["total"], "passed": checks_payload["passed"],
                              "failed": checks_payload["failed"]}
        manifest["final_generation"] = r_gen
        write_json(out_dir / "run-manifest.json", manifest)

        # 规范化发布到 observations/
        if publish_dir:
            for name in CANONICAL_FILES + ["run-manifest.json", "process-identity.json"]:
                src = out_dir / name
                if src.exists():
                    shutil.copy2(src, publish_dir / name)
            # observations 里保留一份带运行目录信息的索引
            write_json(publish_dir / "run-location.json",
                       {"out_dir": str(out_dir), "published_utc": checks_payload["generated_utc"],
                        "checks": {"total": checks_payload["total"], "passed": checks_payload["passed"],
                                   "failed": checks_payload["failed"]}})

        print("=" * 72)
        print(f"r017-zcof 演练完成：{checks_payload['passed']}/{checks_payload['total']} 项核对通过")
        if checks_payload["failed"]:
            print("失败项：")
            for row in checks.rows:
                if not row["ok"]:
                    print(f"  [FAIL] {row['id']} {row['desc']}")
        print(f"完整观测目录：{out_dir}")
        if publish_dir:
            print(f"仓库观测副本：{publish_dir}")
        print("=" * 72)
        return 0 if checks.all_ok else 1

    except Exception as error:
        fatal = f"{type(error).__name__}: {error}"
        import traceback
        traceback.print_exc()
        try:
            write_json(out_dir / "FATAL.json", {"error": fatal,
                                                "traceback": traceback.format_exc()})
            write_json(out_dir / "checks.json",
                       {"total": len(checks.rows),
                        "passed": sum(1 for row in checks.rows if row["ok"]),
                        "failed": sum(1 for row in checks.rows if not row["ok"]) + 1,
                        "fatal": fatal, "rows": checks.rows})
        except OSError:
            pass
        return 2
    finally:
        if proc is not None:
            identity_end = None
            try:
                stop_server(proc, log_handle)
            except Exception:
                pass
        if fatal:
            print(f"r017-zcof 演练异常终止：{fatal}", file=sys.stderr)


if __name__ == "__main__":
    raise SystemExit(main())
