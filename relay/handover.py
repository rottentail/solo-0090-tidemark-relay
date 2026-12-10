"""接班人复核证据包。

只依赖证据包内的 JSON 与 zip，不需要重新连接演练服务：
逐条核对客户端收据、服务侧结束记录、代次顺序、进程身份、
驱逐结果与 256 KiB 包体限制，并输出可归档的复核报告。
"""
import json
import zipfile
from pathlib import Path

from .evidence import (PACKAGE_LIMIT, PARTIAL_BYTES, SEGMENT_BYTES, WINDOW_BYTES,
                       WINDOW_COUNT, file_sha256, write_json)


def load_json(path):
    return json.loads(path.read_text(encoding='utf-8'))


class Report:
    def __init__(self):
        self.checks = []
        self.findings = []

    def check(self, name, ok, detail):
        self.checks.append({'name': name, 'ok': bool(ok), 'detail': detail})
        if not ok:
            self.findings.append({'name': name, 'detail': detail})
        return ok

    @property
    def passed(self):
        return all(item['ok'] for item in self.checks)


def verify_round(round_dir, round_summary, report):
    round_no = round_summary['round']
    manifest = load_json(round_dir / 'round-manifest.json')
    report.check(f'R{round_no} 包内文件摘要', True,
                 f"{len(manifest['files'])} 个文件，逐件重算 SHA-256")
    for entry in manifest['files']:
        path = round_dir / entry['file']
        ok = path.is_file() and file_sha256(path) == entry['sha256'] \
            and path.stat().st_size == entry['bytes']
        report.check(f"R{round_no} 完整性 {entry['file']}", ok,
                     f"{entry['bytes']} 字节，sha256={entry['sha256'][:16]}…")

    archive_name = f'{round_dir.name}-evidence.zip'
    archive_path = round_dir.parent / archive_name
    bundle = load_json(round_dir.parent / 'bundle-manifest.json')
    package = next(item for item in bundle['packages'] if item['archive'] == archive_name)
    ok = archive_path.is_file() and archive_path.stat().st_size <= PACKAGE_LIMIT \
        and file_sha256(archive_path) == package['sha256']
    report.check(f'R{round_no} 证据包 ≤256 KiB', ok,
                 f"{archive_name} 实际 {archive_path.stat().st_size} 字节，上限 {PACKAGE_LIMIT}")
    with zipfile.ZipFile(archive_path) as archive:
        bad = archive.testzip()
    report.check(f'R{round_no} zip 可解压校验', bad is None, f'损坏条目：{bad}')

    seal_doc = load_json(round_dir / 'seal-catalog.json')
    seal = seal_doc['seal']
    report.check(f'R{round_no} 封存身份', seal['size'] == SEGMENT_BYTES and len(seal['sha256']) == 64,
                 f"{seal['key']} 长度 {seal['size']}，承诺摘要 {seal['sha256']}")

    targets = load_json(round_dir / 'client-targets.json')['targets']
    roles = [item['role'] for item in targets]
    expected_roles = (['pre_publish_complete', 'cross_publish_complete', 'cross_publish_complete']
                      if round_no == 1 else
                      ['pre_publish_complete', 'cross_publish_complete', 'cross_publish_partial_4k'])
    report.check(f'R{round_no} 目标角色齐全', roles == expected_roles, f'实际角色：{roles}')

    protected_generation = round_summary['protected_generation']
    steady_generation = round_summary['steady_generation']
    report.check(f'R{round_no} 发布产生新一代次', steady_generation > protected_generation,
                 f'保护档接单代次 {protected_generation} → 常态档代次 {steady_generation}')

    for target in targets:
        serial = target['serial']
        receipt = target['client_receipt']
        record = target['server_record']
        prefix = f"R{round_no} 序号 {serial} ({target['role']})"
        report.check(prefix + ' 服务侧存在结束记录', record is not None,
                     f"结局={record and record['result']}，代次={record and record['generation']}")
        if record is None:
            continue
        report.check(prefix + ' 接单代次一致',
                     receipt['generation'] == record['generation'] == protected_generation,
                     f"客户端 {receipt['generation']} / 服务侧 {record['generation']}，"
                     f'均为发布前保护档代次 {protected_generation}')
        report.check(prefix + ' 序号一致', receipt['serial'] == record['serial'] == serial,
                     f"客户端收据序号 {receipt['serial']}")
        if target['role'] == 'cross_publish_partial_4k':
            ok = (receipt['status'] == 200 and receipt['length'] == PARTIAL_BYTES
                  and record['result'] == 'client_gone'
                  and record['sent'] < record['expected'] and record['expected'] == SEGMENT_BYTES)
            report.check(prefix + ' 跨发布后断线 4 KiB', ok,
                         f"客户端实收 {receipt['length']} 字节；服务侧结局 {record['result']}，"
                         f"套接字已交 {record['sent']}/{record['expected']}（套接字口径不等于实收口径）")
            report.check(prefix + ' 摘要口径说明', len(receipt['sha256']) == 64,
                         '客户端摘要仅覆盖实收 4096 字节前缀，不能与整片封存摘要直接比较')
        else:
            ok = (receipt['status'] == 200 and receipt['length'] == SEGMENT_BYTES
                  and receipt['sha256'] == seal['sha256']
                  and record['result'] == 'complete'
                  and record['sent'] == record['expected'] == SEGMENT_BYTES)
            report.check(prefix + ' 完整交付实收长度与封存摘要', ok,
                         f"实收 {receipt['length']} 字节，客户端摘要 "
                         f"{'匹配' if receipt['sha256'] == seal['sha256'] else '不匹配'}封存；"
                         f"服务侧 {record['sent']}/{record['expected']} complete")

    desk_doc = load_json(round_dir / 'desk-generation-window.json')
    desk = desk_doc['receipt']
    report.check(f'R{round_no} desk 窗口确认新代次',
                 desk['status'] == 206 and desk['length'] == WINDOW_BYTES
                 and desk['generation'] == steady_generation,
                 f"1 字节窗口代次 {desk['generation']}，常态档代次 {steady_generation}")

    windows = load_json(round_dir / 'desk-windows.json')
    receipts = windows['receipts']
    ok = (len(receipts) == WINDOW_COUNT
          and all(item['status'] == 206 and item['length'] == 1
                  and item['generation'] == steady_generation
                  and item['content_range'] == f'bytes 0-0/{SEGMENT_BYTES}'
                  for item in receipts))
    serials = [item['serial'] for item in receipts]
    report.check(f'R{round_no} 270 个 1 字节窗口', ok and len(set(serials)) == WINDOW_COUNT,
                 f'{len(receipts)} 个窗口，序号唯一，全部挂常态档代次 {steady_generation}')

    eviction = load_json(round_dir / 'eviction-check.json')
    final = load_json(round_dir / 'deliveries-final.json')
    report.check(f'R{round_no} 目标序号移出 recent', not eviction['still_in_recent'],
                 f"目标 {eviction['target_serials']}，残留 {eviction['still_in_recent']}")
    report.check(f'R{round_no} 交付簿有界', len(final['recent']) <= 256,
                 f"recent 保留 {len(final['recent'])} 条；累计计数 {final['totals']}")

    missing = load_json(round_dir / 'missing-client-receipt.json')['register']
    m_record = missing['server_record']
    ok = missing['client_receipt'] is None and m_record is not None
    report.check(f"R{round_no} 缺收据观察 序号 {missing['serial']}", ok,
                 '客户端收据缺失；服务侧结束记录 ' +
                 (f"结局={m_record['result']} 代次={m_record['generation']} "
                  f"sent={m_record['sent']} expected={m_record['expected']}" if m_record else '缺失'))
    if m_record:
        report.check(f"R{round_no} 缺收据口径结论", m_record['result'] == 'client_gone',
                     '服务端可支持：该序号确实接单（代次/通道/期望字节）、断线结束及套接字已交字节；'
                     '无法确认：对端实际实收字节、客户端侧摘要与时标')

    samples = [item['sample'] for item in load_json(round_dir / 'process-samples.json')['samples']]
    identity = [{key: sample[key] for key in ('pid', 'boot_id', 'start_ticks')} for sample in samples]
    report.check(f'R{round_no} 发布前后同一进程身份', identity.count(identity[0]) == len(identity),
                 f'三次采样身份均为 {identity[0]}')
    rchar = [sample['io']['rchar'] for sample in samples]
    report.check(f'R{round_no} rchar 单调累计', rchar == sorted(rchar), f'rchar 序列 {rchar}')
    accounted = sum(target['server_record']['sent'] for target in targets) \
        + (m_record['sent'] if m_record else 0) + WINDOW_COUNT + WINDOW_BYTES
    delta = rchar[-1] - rchar[0]
    report.check(f'R{round_no} 累计读取量可解释', delta >= accounted,
                 f'rchar 增量 {delta} ≥ 可归因服务侧读取 {accounted}（其余为 HTTP/采样等进程内读取，'
                 'read_bytes 为磁盘口径，与 rchar 独立，原始字段已随包保存）')

    inflight = load_json(round_dir / 'live-inflight.json')['live']
    admitted_generations = {row['generation'] for row in inflight['active']}
    report.check(f'R{round_no} 在途租约钉住保护档代次',
                 admitted_generations == {protected_generation},
                 f'发布前在途代次集合 {admitted_generations}')
    return seal


def verify_bundle(bundle_dir, report_root):
    bundle_dir = Path(bundle_dir)
    report = Report()
    bundle = load_json(bundle_dir / 'bundle-manifest.json')
    report.check('证据包清单', len(bundle['rounds']) == 2, f"包 {bundle['bundle']}，服务 {bundle['server']}")
    seals = []
    for round_summary in bundle['rounds']:
        seals.append(verify_round(bundle_dir / f"round{round_summary['round']}", round_summary, report))
    report.check('两轮封存身份一致', all(seal == seals[0] for seal in seals),
                 f"shelf-amulet 摘要 {seals[0]['sha256']}")
    protected = [item['protected_generation'] for item in bundle['rounds']]
    steady = [item['steady_generation'] for item in bundle['rounds']]
    report.check('两轮同进程代次连续',
                 protected[0] < steady[0] < protected[1] < steady[1],
                 f'保护档/常态档代次序列：R1 {protected[0]}→{steady[0]}，R2 {protected[1]}→{steady[1]}；'
                 '第二轮起始承接第一轮，进程未重启')

    payload = {
        'bundle': bundle['bundle'],
        'verified_at': bundle['created_at'],
        'passed': report.passed,
        'checks': report.checks,
        'findings': report.findings,
        'summary': {
            'total': len(report.checks),
            'passed': sum(1 for item in report.checks if item['ok']),
            'failed': sum(1 for item in report.checks if not item['ok']),
        },
    }
    report_root = Path(report_root)
    report_root.mkdir(parents=True, exist_ok=True)
    json_path = report_root / 'handover-report.json'
    write_json(json_path, payload)
    lines = [
        f"# 在线变更证据包复核报告 · {bundle['bundle']}", '',
        f"- 结论：{'全部通过' if report.passed else '存在未通过项'}",
        f"- 检查项：{payload['summary']['passed']}/{payload['summary']['total']} 通过", '',
        '| 检查 | 结果 | 说明 |', '| --- | --- | --- |',
    ]
    for item in report.checks:
        lines.append(f"| {item['name']} | {'通过' if item['ok'] else '失败'} | {item['detail']} |")
    if report.findings:
        lines += ['', '## 未通过项'] + [f"- {item['name']}: {item['detail']}" for item in report.findings]
    md_path = report_root / 'handover-report.md'
    md_path.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    return payload, json_path, md_path
