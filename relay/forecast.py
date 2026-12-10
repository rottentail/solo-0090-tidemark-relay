"""发布前预演：基于同一临界区内的在途快照评估候选策略。

预演只读取当前租约与策略，不接单、不改代次、不写任何状态。释放时刻依据租约
实际记录的分块节奏外推，所有时间均以预演快照的 captured_ns 为零点。
"""
from dataclasses import asdict
from math import ceil
from time import monotonic_ns

HORIZON_LIMIT_MS = 5_000
MAX_CANDIDATES = 4
# 均值 ± 根方和标准差的主区间系数，以及小剩余块数时的极值兜底系数。
Z_SIGMA = 3.5
EDGE_THRESHOLD = 4
EDGE_LOW_SMALL, EDGE_LOW_LARGE = 0.85, 0.95
EDGE_HIGH_SMALL, EDGE_HIGH_LARGE = 1.25, 1.12
# 预测区间的尾部余量，覆盖最后一块写入、套接字 flush 与交付簿记账的调度滞后。
UPPER_EPSILON_NS = 4_000_000
CHANNEL_LABELS = {'beam': '阵列通道', 'desk': '值班通道'}


def lease_forecast(lease, horizon_ns):
    base = {'serial': lease.serial, 'key': lease.key, 'channel': lease.channel,
            'generation': lease.revision.generation, 'sent': lease.sent,
            'expected': lease.expected,
            'progress_ratio': round(lease.sent / lease.expected, 6) if lease.expected else 1}
    remaining = lease.expected - lease.sent
    if remaining <= 0:
        return {**base, 'forecast': {'status': 'known', 'reasons': [],
                                     'chunks_left': 0, 'point_ms': 0.0, 'interval_ms': [0.0, 0.0],
                                     'width_ms': 0.0, 'within_horizon': 'yes'}}
    cycles = list(lease.chunk_cycles_ns)
    if not cycles:
        return {**base, 'forecast': {
            'status': 'unknown',
            'reasons': ['该在途流尚无完整分块节奏，缺少接单后的进度依据，无法外推释放时刻'],
            'point_ms': None, 'interval_ms': None, 'width_ms': None,
            'within_horizon': 'unknown'}}
    profile = lease.revision.profile
    pause_ns = profile.pause_ms * 1_000_000
    io_samples = [max(0, cycle - pause_ns) for cycle in cycles]
    period_mean = sum(cycles) / len(cycles)
    io_mean = sum(io_samples) / len(io_samples)
    period_var = sum((sample - period_mean) ** 2 for sample in cycles) / len(cycles)
    io_var = sum((sample - io_mean) ** 2 for sample in io_samples) / len(io_samples)
    period_std, io_std = period_var ** 0.5, io_var ** 0.5
    period_min, period_max = min(cycles), max(cycles)
    io_min, io_max = min(io_samples), max(io_samples)
    chunks_left = ceil(remaining / profile.chunk_bytes)
    # 剩余 k 块 = k-1 个完整分块周期（读+节奏睡眠）+ 最后一块纯读取。
    # 主区间按根方和累计抖动（随 sqrt(k) 增长），极值边界兜底分布外的尾部快慢。
    mean_remaining_ns = (chunks_left - 1) * period_mean + io_mean
    uncertainty_ns = Z_SIGMA * (((chunks_left - 1) * period_var) ** 0.5 + io_std)
    low_rss, high_rss = mean_remaining_ns - uncertainty_ns, mean_remaining_ns + uncertainty_ns
    edge_low, edge_high = (EDGE_LOW_SMALL, EDGE_HIGH_SMALL) if chunks_left <= EDGE_THRESHOLD \
        else (EDGE_LOW_LARGE, EDGE_HIGH_LARGE)
    low_edge = ((chunks_left - 1) * period_min + io_min) * edge_low
    high_edge = ((chunks_left - 1) * period_max + io_max) * edge_high
    low_ns = min(low_rss, low_edge)
    high_ns = max(high_rss, high_edge) + UPPER_EPSILON_NS
    # 点估计用整段实测平均速率，排序时更稳。
    elapsed = max(1, lease.last_progress_ns - lease.admitted_ns)
    point_ns = remaining * elapsed / max(1, lease.sent)
    low_ms, point_ms, high_ms = (value / 1_000_000 for value in (low_ns, point_ns, high_ns))
    if high_ms <= horizon_ns / 1_000_000:
        within = 'yes'
    elif low_ms > horizon_ns / 1_000_000:
        within = 'no'
    else:
        within = 'maybe'
    return {**base, 'forecast': {'status': 'known', 'reasons': [],
                                 'chunks_left': chunks_left,
                                 'point_ms': round(point_ms, 3),
                                 'interval_ms': [round(low_ms, 3), round(high_ms, 3)],
                                 'width_ms': round(high_ms - low_ms, 3),
                                 'within_horizon': within}}


def evaluate_basis(basis, active, now_ns):
    if not basis:
        return {'status': 'server_snapshot', 'reasons': [], 'captured_ns': now_ns}
    if not isinstance(basis, dict):
        return {'status': 'unknown', 'captured_ns': now_ns,
                'reasons': ['观测依据结构无法识别，释放判断缺少共同观测时点']}
    if 'active' not in basis:
        expected = basis.get('active_count')
        reasons = ['只提供占用数，缺少各在途流的序号、代次与进度，无法对应到同一观测时点']
        if isinstance(expected, int) and expected != len(active):
            reasons.append(f'占用数 {expected} 与当前在途数 {len(active)} 也不一致')
        return {'status': 'unknown', 'captured_ns': basis.get('captured_ns'), 'reasons': reasons}
    rows = basis.get('active')
    if not isinstance(rows, list) or not all(isinstance(row, dict) and 'serial' in row for row in rows):
        return {'status': 'unknown', 'captured_ns': basis.get('captured_ns'),
                'reasons': ['观测依据缺少可对应的在途流序号，无法对应到同一观测时点']}
    serials = [row['serial'] for row in rows]
    missing = [serial for serial in serials if serial not in active]
    appeared = [serial for serial in active if serial not in serials]
    if missing:
        reasons = [f'依据中的在途流 {", ".join(f"#{s}" for s in missing)} 已不在当前在途集合，'
                   '观测时点已过，不能作为当前释放判断依据']
        if appeared:
            reasons.append(f'当前另有新在途流 {", ".join(f"#{s}" for s in appeared)} 未包含在依据中')
        return {'status': 'stale', 'captured_ns': basis.get('captured_ns'), 'reasons': reasons}
    if appeared:
        return {'status': 'partial', 'captured_ns': basis.get('captured_ns'),
                'reasons': [f'当前新在途流 {", ".join(f"#{s}" for s in appeared)} 未包含在依据中，'
                            '依据时点早于当前观测，释放判断不完整']}
    return {'status': 'matched', 'captured_ns': basis.get('captured_ns'), 'reasons': []}


def candidate_admission(profile_obj, active):
    total = len(active)
    view = {'profile': asdict(profile_obj), 'global_used': total,
            'global_free': max(0, profile_obj.slots - total)}
    for channel in ('beam', 'desk'):
        used = sum(1 for lease in active.values() if lease.channel == channel)
        quota = profile_obj.quota(channel)
        reasons = []
        if used >= quota:
            reasons.append(f'{CHANNEL_LABELS[channel]}额度已占满（占用 {used}/配额 {quota}）')
        if total >= profile_obj.slots:
            reasons.append(f'全局额度已占满（占用 {total}/总额度 {profile_obj.slots}）')
        view[channel] = {'admit': not reasons, 'reasons': reasons,
                         'channel_used': used, 'channel_free': max(0, quota - used)}
    return view


def build_preflight(current_revision, active, candidates, horizon_ms, basis):
    now_ns = monotonic_ns()
    horizon_ns = horizon_ms * 1_000_000
    basis_view = evaluate_basis(basis, active, now_ns)
    leases = [lease_forecast(lease, horizon_ns) for lease in active.values()]
    unknown_reasons = []
    for row in leases:
        if row['forecast']['status'] == 'unknown':
            unknown_reasons.append(f"#{row['serial']}：{row['forecast']['reasons'][0]}")
    yes_rows = [row for row in leases if row['forecast']['within_horizon'] == 'yes']
    yes_rows.sort(key=lambda row: row['forecast']['point_ms'])
    if yes_rows:
        horizon_verdict = {'verdict': 'release_expected', 'reasons': []}
    elif unknown_reasons or basis_view['status'] in ('unknown', 'stale', 'partial'):
        horizon_verdict = {'verdict': 'unknown',
                           'reasons': unknown_reasons + basis_view['reasons']}
    else:
        horizon_verdict = {'verdict': 'no_release_expected', 'reasons': []}
    candidate_views = [candidate_admission(profile_obj, active) for profile_obj in candidates]
    return {'captured_ns': now_ns, 'horizon_ms': horizon_ms,
            'observed_generation': current_revision.generation,
            'observed_profile': asdict(current_revision.profile),
            'basis': basis_view, 'horizon': horizon_verdict,
            'leases': leases,
            'releases_within_horizon': [
                {'serial': row['serial'], 'key': row['key'], 'channel': row['channel'],
                 'chunks_left': row['forecast']['chunks_left'],
                 'point_ms': row['forecast']['point_ms'],
                 'interval_ms': row['forecast']['interval_ms'],
                 'width_ms': row['forecast']['width_ms']} for row in yes_rows],
            'candidates': candidate_views}
