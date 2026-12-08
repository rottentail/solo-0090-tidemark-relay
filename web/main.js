import {api} from './api.js';
import {archivePanel} from './archive-panel.js';
import {element, size} from './format.js';
import {policyPanel} from './policy-panel.js';
import {trafficPanel} from './traffic-panel.js';

let archiveReady = false;
let identity;
async function refresh() {
  const connection = element('link-state');
  try {
    const [process, live, deliveries] = await Promise.all([api('/process'), api('/live'), api('/deliveries')]);
    const instance = `${process.boot_id}/${process.pid}/${process.start_ticks ?? 'unknown'}`;
    if (identity && instance !== identity) {
      location.reload();
      return;
    }
    identity = instance;
    connection.textContent = '● 服务在线';
    connection.dataset.offline = 'false';
    element('pid').textContent = `PID ${process.pid}`;
    element('active-count').textContent = live.active.length;
    const profile = live.current.profile;
    const slots = profile.schema === 2 ? profile.capacity.slots : profile.slots;
    element('ceiling').textContent = `新接单全局额度 ${slots}`;
    element('profile-name').textContent = live.current.profile.name;
    element('generation').textContent = `G${live.current.generation}`;
    element('io-total').textContent = size(process.io?.rchar);
    element('rss').textContent = size(process.rss_bytes);
    element('threads').textContent = process.threads === undefined ? '进程指标未提供' : `${process.threads} 个线程`;
    policyPanel(live);
    trafficPanel(live, deliveries);
    if (!archiveReady) {
      await archivePanel();
      archiveReady = true;
    }
  } catch (error) {
    connection.textContent = '● 观测中断';
    connection.dataset.offline = 'true';
  } finally {
    setTimeout(refresh, 1250);
  }
}
refresh();
