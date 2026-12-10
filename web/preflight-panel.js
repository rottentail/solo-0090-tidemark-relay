import {api} from './api.js';
import {element, node, size} from './format.js';

const HORIZON_LIMIT = 5000;
const verdictText = {
  release_expected: '时间窗内预计有流释放额度',
  no_release_expected: '时间窗内预计没有流释放',
  unknown: '释放判断未知',
};
const basisText = {
  server_snapshot: '依据服务当前观测时点',
  matched: '依据与当前在途完全对应',
  unknown: '依据不足',
  stale: '依据时点已过',
  partial: '依据不完整',
};

let candidates = [];
let running = false;

async function loadProfiles() {
  if (!candidates.length) candidates = await api('/profiles');
  return candidates;
}

function admitCell(view, channel) {
  const row = view[channel];
  const cell = node('td', row.admit ? '可接单' : '繁忙');
  cell.className = row.admit ? 'admit-yes' : 'admit-no';
  cell.append(node('small', `占用 ${row.channel_used}/配额 ${view.profile[channel]}`));
  if (!row.admit) for (const reason of row.reasons) cell.append(node('small', reason));
  return cell;
}

function renderCandidates(body) {
  const table = node('table');
  const head = node('tr');
  head.append(...['候选策略', '全局', 'beam（阵列）', 'desk（值班）'].map(text => {
    const th = node('th', text);
    th.scope = 'col';
    return th;
  }));
  table.append(head);
  for (const view of body.candidates) {
    const row = node('tr');
    const name = node('td', view.profile.name);
    name.append(node('small', `G${body.observed_generation} 观测 · slots ${view.profile.slots}`));
    const globalCell = node('td', `${view.global_free} 席空闲`);
    globalCell.append(node('small', `占用 ${view.global_used}/${view.profile.slots}`));
    row.append(name, globalCell, admitCell(view, 'beam'), admitCell(view, 'desk'));
    table.append(row);
  }
  return table;
}

function renderReleases(body) {
  const box = node('div');
  box.className = 'forecast-block';
  const title = node('h3', `${body.horizon_ms} ms 内额度释放预测`);
  box.append(title);
  const verdict = node('p', verdictText[body.horizon.verdict] || body.horizon.verdict);
  verdict.className = `verdict verdict-${body.horizon.verdict}`;
  box.append(verdict);
  for (const reason of body.horizon.reasons) box.append(node('p', reason));
  if (body.releases_within_horizon.length) {
    const list = node('ol');
    for (const item of body.releases_within_horizon) {
      const li = node('li');
      li.append(node('strong', `#${item.serial} ${item.key}（${item.channel === 'beam' ? '阵列' : '值班'}）`));
      li.append(node('small', `预计 ${item.point_ms} ms 释放 · 区间 [${item.interval_ms[0]}, ${item.interval_ms[1]}] ms · 宽 ${item.width_ms} ms`));
      list.append(li);
    }
    box.append(list);
  }
  const leases = node('details');
  leases.append(node('summary', `在途流依据（${body.leases.length} 条，观测代次 G${body.observed_generation}）`));
  const table = node('table');
  table.append(...body.leases.map(lease => {
    const row = node('tr');
    const f = lease.forecast;
    const timing = f.status === 'known'
      ? `${f.within_horizon === 'yes' ? '窗内释放' : f.within_horizon === 'maybe' ? '可能跨窗' : '窗后释放'} · 预计 ${f.point_ms} ms`
      : `未知：${f.reasons.join('；')}`;
    row.append(node('td', `#${lease.serial} ${lease.key}`),
               node('td', lease.channel === 'beam' ? '阵列' : '值班'),
               node('td', `G${lease.generation}`),
               node('td', `${size(lease.sent)}/${size(lease.expected)} · ${(lease.progress_ratio * 100).toFixed(1)}%`),
               node('td', timing));
    return row;
  }));
  leases.append(table);
  box.append(leases);
  return box;
}

async function run() {
  if (running) return;
  running = true;
  const button = element('preflight-run');
  const mount = element('preflight-body');
  button.disabled = true;
  mount.replaceChildren(node('p', '正在按当前在途观测预演…'));
  try {
    const profiles = await loadProfiles();
    const horizon = Number(element('preflight-horizon').value) || 500;
    if (horizon < 1 || horizon > HORIZON_LIMIT) throw new Error(`时间窗需在 1–${HORIZON_LIMIT} ms 之间`);
    const body = await api('/preflight', {candidates: profiles.map(({file, ...rest}) => rest), horizon_ms: horizon});
    mount.replaceChildren();
    const basis = node('p', `${basisText[body.basis.status] || body.basis.status} · G${body.observed_generation}`);
    basis.className = `basis basis-${body.basis.status}`;
    for (const reason of body.basis.reasons || []) basis.append(node('small', reason));
    mount.append(basis, renderCandidates(body), renderReleases(body));
    element('preflight-meta').textContent = `观测时点 ${new Date().toLocaleTimeString()} · 预演不改变正式策略`;
  } catch (error) {
    const note = node('p', `预演失败：${error.message}`);
    note.className = 'verdict-unknown';
    mount.replaceChildren(note);
  } finally {
    running = false;
    button.disabled = false;
  }
}

export function preflightPanel() {
  element('preflight-run').onclick = run;
}
