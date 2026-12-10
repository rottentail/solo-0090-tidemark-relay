"""在线变更证据包演练与归档。

演练在介质保护档（conserve）下接单，随后发布常态档（steady），
围绕同一服务进程的两次发布，按值班交接口径采集：
客户端实收收据、服务侧在途/结束记录、策略代次事件与 Linux 进程采样，
并把每一轮封装为不超过 256 KiB 的独立复核包。
"""
import hashlib
import json
import zipfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from threading import Event

from .probe import Probe
from .scenarios import BEAM, change, profile, wait_for

WINDOW_COUNT = 270
WINDOW_BYTES = 1
PACKAGE_LIMIT = 256 * 1024
SEGMENT_BYTES = 8 * 2**20
PARTIAL_BYTES = 4096


def now_text():
    return datetime.now(timezone.utc).astimezone().isoformat(timespec='seconds')


def write_json(path, payload):
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding='utf-8')


def file_sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(65536), b''):
            digest.update(chunk)
    return digest.hexdigest()


def wait_active_beams(probe, count):
    return wait_for(
        lambda: probe.get('/live'),
        lambda data: sum(1 for row in data['active'] if row['channel'] == 'beam') >= count,
        timeout=10,
    )


def wait_idle(probe):
    wait_for(lambda: probe.get('/live'), lambda data: not data['active'], timeout=20)


def wait_serials_recorded(probe, serials):
    """等待服务侧交付簿为每个序号留下结束记录。"""
    remaining = set(serials)

    def observed(data):
        remaining.difference_update(
            row['serial'] for row in data['recent'] if row['serial'] in remaining
        )
        return not remaining

    return wait_for(lambda: probe.get('/deliveries'), observed, timeout=20)


def record_for_serial(deliveries, serial):
    for row in deliveries['recent']:
        if row['serial'] == serial:
            return row
    return None


def ensure_profile(probe, name):
    """确保当前生效策略为指定档位，返回其代次（同内容重复发布不改代次）。"""
    live = probe.get('/live')
    if live['current']['profile']['name'] == profile(name)['name']:
        return live['current']['generation']
    return change(probe, name)


def run_windows(probe):
    """连续读取 270 个 desk 通道 1 字节窗口，只保留紧凑复核字段。"""
    receipts = []
    for index in range(WINDOW_COUNT):
        receipt = probe.fetch(BEAM, 'desk', (0, WINDOW_BYTES))
        receipts.append({
            'index': index,
            'serial': receipt.serial,
            'status': receipt.status,
            'generation': receipt.generation,
            'length': receipt.length,
            'elapsed_ms': receipt.elapsed_ms,
            'content_range': receipt.content_range,
        })
    return receipts


def run_round(probe, round_no, round_dir):
    """执行一轮“保护档接单、常态档发布、观察结束与驱逐”的完整演练。"""
    round_dir.mkdir(parents=True)
    partial = round_no == 2
    seal = probe.get('/seals/' + BEAM)
    assert seal['size'] == SEGMENT_BYTES
    write_json(round_dir / 'seal-catalog.json', {
        'seal': seal,
        'captured_at': now_text(),
        'note': '封存身份、长度与承诺摘要，来源于 GET /seals/shelf-amulet',
    })

    plan = {
        'round': round_no,
        'segment': BEAM,
        'segment_bytes': SEGMENT_BYTES,
        'admission_profile': 'conserve（介质保护，beam 额度 2、desk 额度 2）',
        'published_profile': 'steady（常态交付）',
        'phases': [
            'A. 介质保护档下，一个 beam 接收端读完 8 MiB 整片并在发布前结束',
            'B. 两条 beam 8 MiB 整片接单，/live 确认已接单且仍在途',
            'C. 发布常态档并确认代次；desk 1 字节窗口确认新代次',
            'D. 第一轮两条都读完整片；第二轮其中一个接收端只收 4 KiB，发布确认后断开',
            'E. 确认所有目标在服务侧都有结束记录',
            f'F. 读满 {WINDOW_COUNT} 个 desk 1 字节窗口',
            'G. 从 /deliveries 确认目标序号都已移出 recent 后导出',
        ],
        'round_two_partial_bytes': PARTIAL_BYTES,
        'started_at': now_text(),
    }
    targets = []
    process_samples = [{'point': 'round_start', 'at': now_text(), 'sample': probe.get('/process')}]

    # 每轮都从介质保护档开始：服务进程不重启，代次在两轮间单调延续。
    protected_generation = ensure_profile(probe, 'conserve')
    pre_live = probe.get('/live')
    pre_generation = pre_live['current']['generation']
    assert pre_generation == protected_generation

    # 阶段 A：发布前先让一个接收端在保护档下完整结束。
    first = probe.fetch(BEAM, 'beam')
    wait_idle(probe)
    first_record = record_for_serial(probe.get('/deliveries'), first.serial)
    assert first.status == 200 and first.length == SEGMENT_BYTES
    assert first_record and first_record['result'] == 'complete'
    targets.append({
        'role': 'pre_publish_complete',
        'serial': first.serial,
        'client_receipt': asdict(first),
        'server_record': first_record,
    })

    # 阶段 B：两条 beam 整片接单；第二轮的断线端先挂起读取，等发布确认。
    disconnect_signal = Event()
    with ThreadPoolExecutor(max_workers=2) as pool:
        if partial:
            in_flight = [
                pool.submit(probe.fetch, BEAM, 'beam'),
                pool.submit(probe.fetch, BEAM, 'beam', abandon=True,
                            abandon_event=disconnect_signal, timeout=20),
            ]
        else:
            in_flight = [pool.submit(probe.fetch, BEAM, 'beam') for _ in range(2)]
        inflight_live = wait_active_beams(probe, 2)
        write_json(round_dir / 'live-inflight.json', {
            'captured_at': now_text(),
            'live': inflight_live,
            'note': '发布前抓取：两条 beam 整片均已接单且仍在途，接单代次固定为保护档代次',
        })
        inflight_serials = sorted(row['serial'] for row in inflight_live['active']
                                  if row['channel'] == 'beam')
        assert all(row['generation'] == pre_generation for row in inflight_live['active'])

        # 阶段 C：发布常态档，desk 独立额度的 1 字节窗口确认新代次。
        steady_generation = change(probe, 'steady')
        publish_live = probe.get('/live')
        write_json(round_dir / 'publish-steady.json', {
            'captured_at': now_text(),
            'published_profile': profile('steady'),
            'admission_profile': profile('conserve'),
            'generation_after_apply': steady_generation,
            'live': publish_live,
            'note': '常态档发布得到确认；在途租约保留保护档接单代次，缩减/恢复额度只影响新接单',
        })
        desk_window = probe.fetch(BEAM, 'desk', (0, WINDOW_BYTES))
        write_json(round_dir / 'desk-generation-window.json', {
            'captured_at': now_text(),
            'receipt': asdict(desk_window),
            'expected_new_generation': steady_generation,
        })
        assert desk_window.status == 206 and desk_window.length == WINDOW_BYTES
        assert desk_window.generation == steady_generation

        # 阶段 D：发布确认后，第二轮才放行 4 KiB 断线端。
        disconnect_signal.set()
        receipts = [job.result() for job in in_flight]

    # 阶段 E：等待所有目标在服务侧都有结束记录。
    wait_serials_recorded(probe, inflight_serials)
    finished_deliveries = probe.get('/deliveries')
    for receipt in receipts:
        record = record_for_serial(finished_deliveries, receipt.serial)
        role = 'cross_publish_partial_4k' if partial and receipt.length == PARTIAL_BYTES \
            else 'cross_publish_complete'
        targets.append({
            'role': role,
            'serial': receipt.serial,
            'client_receipt': asdict(receipt),
            'server_record': record,
        })

    # 缺少客户端收据的观察：执行一次 4 KiB 断线，但不归档客户端收据。
    missing = probe.fetch(BEAM, 'beam', abandon=True)
    wait_serials_recorded(probe, [missing.serial])
    missing_register = {
        'serial': missing.serial,
        'client_receipt': None,
        'reason': '客户端收据未随包归档，仅登记接单序号用于服务侧复核',
        'captured_at': now_text(),
        'server_record': record_for_serial(probe.get('/deliveries'), missing.serial),
    }
    write_json(round_dir / 'missing-client-receipt.json', {
        'register': missing_register,
        'note': '服务侧记录可支持的结论与无法确认的客户端结局由接班人在复核报告中判定',
    })
    process_samples.append({'point': 'after_streams_before_windows', 'at': now_text(),
                            'sample': probe.get('/process')})

    # 阶段 F：270 个 desk 1 字节窗口。
    window_receipts = run_windows(probe)
    process_samples.append({'point': 'round_end', 'at': now_text(), 'sample': probe.get('/process')})

    # 阶段 G：确认目标序号已移出 recent（交付簿仅保留最近 256 条明细）。
    final_deliveries = probe.get('/deliveries')
    target_serials = [item['serial'] for item in targets] + [missing.serial]
    eviction = {
        'captured_at': now_text(),
        'target_serials': target_serials,
        'still_in_recent': [row['serial'] for row in final_deliveries['recent']
                            if row['serial'] in target_serials],
        'recent_size': len(final_deliveries['recent']),
        'window_count': WINDOW_COUNT,
        'totals_survive_eviction': final_deliveries['totals'],
        'note': '交付簿仅保留最近 256 条明细；累计分类计数不随明细驱逐而减少',
    }
    assert not eviction['still_in_recent']

    write_json(round_dir / 'client-targets.json', {'targets': targets})
    write_json(round_dir / 'process-samples.json', {
        'samples': process_samples,
        'identity_fields': ('pid', 'boot_id', 'start_ticks'),
        'note': 'rchar 为全进程累计读字节，含前台流、核验与采样本身，只能同进程内做差值',
    })
    write_json(round_dir / 'desk-windows.json', {
        'count': len(window_receipts),
        'window_bytes': WINDOW_BYTES,
        'receipts': window_receipts,
        'steady_generation': steady_generation,
    })
    write_json(round_dir / 'eviction-check.json', eviction)
    write_json(round_dir / 'deliveries-final.json', final_deliveries)
    plan.update({
        'finished_at': now_text(),
        'protected_generation': protected_generation,
        'steady_generation': steady_generation,
        'partial_receiver': partial,
    })
    write_json(round_dir / 'round-plan.json', plan)
    return {
        'round': round_no,
        'protected_generation': protected_generation,
        'steady_generation': steady_generation,
        'target_serials': target_serials,
        'missing_receipt_serial': missing.serial,
    }


def package_round(round_dir):
    """把单轮证据压缩并强制 256 KiB 上限，返回包内文件清单与摘要。"""
    files = sorted(path for path in round_dir.iterdir() if path.is_file()
                   and path.name != 'round-manifest.json')
    manifest = []
    for path in files:
        manifest.append({'file': path.name, 'bytes': path.stat().st_size,
                         'sha256': file_sha256(path)})
    write_json(round_dir / 'round-manifest.json', {
        'round_dir': round_dir.name,
        'package_limit_bytes': PACKAGE_LIMIT,
        'files': manifest,
    })
    archive_path = round_dir.parent / f'{round_dir.name}-evidence.zip'
    with zipfile.ZipFile(archive_path, 'w', compression=zipfile.ZIP_DEFLATED,
                         compresslevel=9) as archive:
        for path in sorted(round_dir.iterdir()):
            if path.is_file():
                archive.write(path, arcname=f'{round_dir.name}/{path.name}')
    size = archive_path.stat().st_size
    if size > PACKAGE_LIMIT:
        raise RuntimeError(f'{archive_path.name} 证据包 {size} 字节超过 {PACKAGE_LIMIT} 上限')
    return {
        'archive': archive_path.name,
        'bytes': size,
        'limit_bytes': PACKAGE_LIMIT,
        'sha256': file_sha256(archive_path),
        'files': manifest,
    }


def run_bundle(url, out_root):
    probe = Probe(url)
    stamp = datetime.now().strftime('%Y%m%d-%H%M%S')
    bundle_dir = Path(out_root) / f'evidence-bundle-{stamp}'
    bundle_dir.mkdir(parents=True)
    seal = probe.get('/seals/' + BEAM)
    round_summaries = []
    packages = []
    for round_no in (1, 2):
        round_dir = bundle_dir / f'round{round_no}'
        round_summaries.append(run_round(probe, round_no, round_dir))
        packages.append(package_round(round_dir))
    manifest = {
        'bundle': bundle_dir.name,
        'created_at': now_text(),
        'server': url,
        'segment': {'key': BEAM, 'size': seal['size'], 'sha256': seal['sha256']},
        'rounds': round_summaries,
        'packages': packages,
        'exercise': {
            'window_count': WINDOW_COUNT,
            'window_bytes': WINDOW_BYTES,
            'partial_bytes_round_two': PARTIAL_BYTES,
            'package_limit_bytes': PACKAGE_LIMIT,
        },
    }
    write_json(bundle_dir / 'bundle-manifest.json', manifest)
    return bundle_dir, manifest
