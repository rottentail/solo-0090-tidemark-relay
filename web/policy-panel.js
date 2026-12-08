import {api} from './api.js';
import {element, node} from './format.js';

const keys = ['name', 'chunk_bytes', 'pause_ms', 'slots', 'beam', 'desk'];
const channelNames = {beam: '阵列', desk: '值班'};
const actionNames = {apply: '应用', rollback: '回滚', trial_apply: '试行', trial_rollback: '撤销试行'};
const form = element('policy-form');
let loaded, current, dirty = false, busy = false, changes = [];

function load() {
  loaded = current.generation;
  for (const key of keys) form.elements[key].value = current.profile[key];
  dirty = false;
  controls();
}
function controls() {
  const trial = current ? current.trial : null;
  element('edit-generation').textContent = loaded ? `编辑基于 G${loaded}` : '';
  element('sync').disabled = !current || busy;
  element('apply').disabled = !loaded || busy;
  element('rollback').disabled = !current || !changes.length || busy;
  element('trial-channel').disabled = !current || busy || !!trial;
  element('trial-apply').disabled = !loaded || busy || !!trial;
  element('trial-rollback').disabled = !current || busy || !trial;
  if (trial) element('trial-channel').value = trial.channel;
  element('trial-state').textContent = trial
    ? `${channelNames[trial.channel]}通道试行中：${trial.profile.name}，其余通道跟随全局策略；撤销试行不影响期间的全局变更。`
    : '当前无分通道试行。';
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
function editedProfile() {
  const profile = {schema: 1};
  for (const key of keys) profile[key] = key === 'name' ? form.elements[key].value : Number(form.elements[key].value);
  return profile;
}
form.oninput = () => { dirty = true; };
form.onsubmit = event => {
  event.preventDefault();
  change('apply', {expected: loaded, profile: editedProfile()});
};
element('rollback').onclick = () => change('rollback', {expected: current.generation});
element('trial-apply').onclick = () =>
  change('apply', {expected: loaded, profile: editedProfile(), channel: element('trial-channel').value});
element('trial-rollback').onclick = () =>
  change('rollback', {expected: current.generation, channel: element('trial-channel').value});
element('sync').onclick = () => { load(); element('policy-result').textContent = `已载入 G${loaded}。`; };
export function policyPanel(live) {
  if (current && live.current.generation < current.generation) return;
  current = live.current;
  changes = live.changes;
  if (!dirty && !busy && current.generation !== loaded) load();
  controls();
  element('changes').replaceChildren(...(changes.length ? changes.slice(0, 8).map(item =>
    node('li', `${actionNames[item.action] || item.action}${item.channel ? ` · ${channelNames[item.channel]}通道` : ''} · G${item.from} → G${item.to}`)) : [node('li', '暂无变更')]));
}
