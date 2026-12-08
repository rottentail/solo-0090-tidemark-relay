import {api, dataUrl} from './api.js';
import {element, node, size} from './format.js';

const outcomes = {match: '与封存摘要一致', mismatch: '与封存摘要不符', changed_during_read: '核验期间介质发生变化'};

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
    actions.append(download, inspect);
    row.append(label, node('td', seal.cruise), node('td', size(seal.size)), actions);
    return row;
  }));
}
