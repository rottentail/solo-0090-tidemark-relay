const root = '/tide/v1';
export function dataUrl(key) {
  return `${root}/seals/${encodeURIComponent(key)}/bytes?channel=desk`;
}
export async function api(path, body) {
  const options = body === undefined ? {} : {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)};
  const response = await fetch(root + path, {...options, signal: AbortSignal.timeout(6000)});
  if (response.status === 503) throw new Error('连接数已达上限');
  const value = await response.json();
  if (!response.ok) throw new Error(value.detail || `HTTP ${response.status}`);
  return value;
}
