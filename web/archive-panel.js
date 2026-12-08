import {api, dataUrl} from './api.js';
import {element, node, size} from './format.js';

const outcomes = {match: '与封存摘要一致', mismatch: '与封存摘要不符', changed_during_read: '核验期间介质发生变化'};
const stateLabels = {open: '接单中', quarantined: '已停止接单'};
let sealRows = new Map();
let busy = false;

function actionButton(seal, kind) {
  const button = node('button', kind === 'quarantine' ? '停止接单' : '恢复接单');
  button.type = 'button';
  button.dataset.action = kind;
  button.addEventListener('click', async () => {
    if (busy) return;
    busy = true;
    const result = element('seal-result');
    try {
      let body = {};
      if (kind === 'quarantine') {
        const reason = window.prompt(`停止 ${seal.key} 新接单，请填写复核说明（可留空）`, '');
        if (reason === null) {
          result.textContent = `${seal.key} · 已取消停止接单操作。`;
          return;
        }
        if (reason.trim()) body = {reason: reason.trim()};
      }
      const report = await api(`/seals/${encodeURIComponent(seal.key)}/${kind}`, body);
      result.textContent = `${seal.key} · ${report.state === 'quarantined' ? '已停止接单' : '已恢复接单'} · 生效时刻 ${report.at_ns}`;
    } catch (error) {
      result.textContent = `${seal.key} · ${error.message}`;
    } finally {
      busy = false;
    }
  });
  return button;
}

export async function archivePanel() {
  const seals = await api('/seals');
  element('seal-count').textContent = `${seals.length} 个片段`;
  element('seals').replaceChildren(...seals.map(seal => {
    const row = node('tr');
    const label = node('td', seal.label);
    label.append(node('small', seal.key));
    const actions = node('td');
    const download = node('a', '下载');
    download.href = dataUrl(seal.key);
    download.download = `${seal.key}.capture`;
    download.className = 'button';
    const inspect = node('button', '核验');
    inspect.type = 'button';
    inspect.addEventListener('click', async () => {
      inspect.disabled = true;
      const result = element('seal-result');
      result.textContent = `正在核验 ${seal.key}…`;
      try {
        const report = await api(`/seals/${encodeURIComponent(seal.key)}/inspect`, {});
        result.textContent = `${seal.key} · ${outcomes[report.status]} · ${report.observed}`;
      } catch (error) {
        result.textContent = `${seal.key} · ${error.message}`;
      } finally {
        inspect.disabled = false;
      }
    });
    actions.append(download, inspect, actionButton(seal, 'quarantine'), actionButton(seal, 'release'));
    const state = node('td');
    const badge = node('span', stateLabels.open);
    badge.className = 'state-badge';
    state.append(badge);
    row.append(label, node('td', seal.cruise), node('td', size(seal.size)), state, actions);
    sealRows.set(seal.key, {row, badge, actions});
    return row;
  }));
}

export function quarantinePanel(view) {
  const stopped = new Set(view.quarantined);
  for (const [key, entry] of sealRows) {
    const isStopped = stopped.has(key);
    entry.badge.textContent = stateLabels[isStopped ? 'quarantined' : 'open'];
    entry.badge.dataset.state = isStopped ? 'quarantined' : 'open';
    entry.row.dataset.quarantined = String(isStopped);
    for (const button of entry.actions.querySelectorAll('button[data-action]')) {
      button.disabled = busy || (button.dataset.action === 'quarantine') === isStopped;
    }
  }
  const log = element('quarantine-log');
  const items = view.events.length ? view.events.slice(0, 8).map(event => node(
    'li', `${event.action === 'quarantine' ? '停止接单' : '恢复接单'} · ${event.key} · ${event.at_ns}`
    + (event.reason ? ` · ${event.reason}` : ''))) : [node('li', '暂无片段级接单状态变更')];
  const title = node('h3', '片段接单状态变更（最近 24 次）');
  const list = node('ol');
  list.append(...items);
  log.replaceChildren(title, list);
}
