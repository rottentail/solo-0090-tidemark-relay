import {element, node, size} from './format.js';

let history = false;
let state = {active: [], recent: []};
const resultLabels = {complete: '完成', client_gone: '对端断开', io_error: '介质中断'};

function paint() {
  for (const [name, selected] of [['live-tab', !history], ['history-tab', history]]) {
    element(name).setAttribute('aria-pressed', String(selected));
  }
  const headings = ['读流', '封存片段', '通道', '代次', '采用策略', '发送字节', ...(history ? ['结局'] : [])];
  const heading = node('tr');
  heading.append(...headings.map(text => {
    const cell = node('th', text);
    cell.scope = 'col';
    return cell;
  }));
  element('traffic-head').replaceChildren(heading);
  const data = history ? state.recent : state.active;
  const rows = data.slice(0, 32).map(entry => {
    const row = node('tr');
    const text = [`#${entry.serial}`, entry.key, entry.channel === 'beam' ? '阵列' : '值班',
      `G${entry.generation}`, `${entry.profile ?? '—'}${entry.profile_source === 'trial' ? ' · 试行' : ''}`,
      `${size(entry.sent)} / ${size(entry.expected)}`];
    if (history) text.push(`${resultLabels[entry.result] || entry.result} · ${entry.elapsed_ms} ms`);
    row.append(...text.map(value => node('td', value)));
    return row;
  });
  if (!rows.length) {
    const row = node('tr');
    const cell = node('td', history ? '暂无交付记录' : '当前没有在途读流');
    cell.colSpan = headings.length;
    row.append(cell);
    rows.push(row);
  }
  element('traffic-rows').replaceChildren(...rows);
}

element('live-tab').onclick = () => { history = false; paint(); };
element('history-tab').onclick = () => { history = true; paint(); };
export function trafficPanel(live, deliveries) {
  state = {active: live.active, recent: deliveries.recent};
  paint();
}
