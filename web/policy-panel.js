import {api} from './api.js';
import {element, node} from './format.js';

const form = element('policy-form');
let loaded, current, dirty = false, busy = false, changes = [];

function pauseBounds(unit) {
  return unit === 'ms' ? [0, 100] : [0, 100000];
}

function syncPauseControl() {
  const unit = form.elements.pause_unit.value;
  const [lo, hi] = pauseBounds(unit);
  const input = form.elements.pause_value;
  input.min = String(lo);
  input.max = String(hi);
  element('pause-value-label').firstChild.textContent = `发送间隔（${unit}）`;
}

function load() {
  loaded = current.generation;
  const profile = current.profile;
  const fields = form.elements;
  if (profile.schema === 1) {
    fields.schema.value = '1';
    fields.pause_unit.value = 'ms';
    fields.pause_value.value = profile.pause_ms;
    fields.chunk_bytes.value = profile.chunk_bytes;
    fields.slots.value = profile.slots;
    fields.beam.value = profile.beam;
    fields.desk.value = profile.desk;
  } else {
    fields.schema.value = '2';
    fields.pause_unit.value = profile.delivery.pause.unit;
    fields.pause_value.value = profile.delivery.pause.value;
    fields.chunk_bytes.value = profile.delivery.chunk_bytes;
    fields.slots.value = profile.capacity.slots;
    fields.beam.value = profile.capacity.beam;
    fields.desk.value = profile.capacity.desk;
  }
  fields.name.value = profile.name;
  syncPauseControl();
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
form.elements.schema.onchange = syncPauseControl;
form.elements.pause_unit.onchange = syncPauseControl;
form.onsubmit = event => {
  event.preventDefault();
  const fields = form.elements;
  const schema = Number(fields.schema.value);
  const pauseUnit = fields.pause_unit.value;
  const pauseValue = Number(fields.pause_value.value);
  const common = {
    name: fields.name.value,
    chunk_bytes: Number(fields.chunk_bytes.value),
    slots: Number(fields.slots.value),
    beam: Number(fields.beam.value),
    desk: Number(fields.desk.value),
  };
  const profile = schema === 1
    ? {schema: 1, ...common, pause_ms: pauseValue}
    : {schema: 2, name: common.name,
       capacity: {slots: common.slots, beam: common.beam, desk: common.desk},
       delivery: {chunk_bytes: common.chunk_bytes, pause: {unit: pauseUnit, value: pauseValue}}};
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
