import {api} from './api.js';
import {element, node} from './format.js';

const keys = ['name', 'chunk_bytes', 'pause_ms', 'slots', 'beam', 'desk'];
const form = element('policy-form');
let loaded, current, dirty = false, busy = false, changes = [];

function load() {
  loaded = current.generation;
  for (const key of keys) form.elements[key].value = current.profile[key];
  dirty = false;
  controls();
}
function controls() {
  element('edit-generation').textContent = loaded ? `编辑基于 G${loaded}` : '';
  element('sync').disabled = !current || busy;
  element('apply').disabled = !loaded || busy;
  element('rollback').disabled = !current || !changes.length || busy;
}
async function change(action, body) {
  busy = true;
  controls();
  const result = element('policy-result');
  try {
    const updated = await api(`/${action}`, body);
    if (updated.generation >= current.generation) current = updated;
    load();
    result.textContent = `服务当前使用 G${current.generation}，在途读流继续按接单代次交付。`;
  } catch (error) {
    result.textContent = error.message;
  } finally {
    busy = false;
    controls();
  }
}
form.oninput = () => { dirty = true; };
form.onsubmit = event => {
  event.preventDefault();
  const profile = {schema: 1};
  for (const key of keys) profile[key] = key === 'name' ? form.elements[key].value : Number(form.elements[key].value);
  change('apply', {expected: loaded, profile});
};
element('rollback').onclick = () => change('rollback', {expected: current.generation});
element('sync').onclick = () => { load(); element('policy-result').textContent = `已载入 G${loaded}。`; };
export function policyPanel(live) {
  if (current && live.current.generation < current.generation) return;
  current = live.current;
  changes = live.changes;
  if (!dirty && !busy && current.generation !== loaded) load();
  controls();
  element('changes').replaceChildren(...(changes.length ? changes.slice(0, 8).map(item =>
    node('li', `${item.action === 'apply' ? '应用' : '回滚'} · G${item.from} → G${item.to}`)) : [node('li', '暂无变更')]));
}
