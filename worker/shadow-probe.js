// Read-only experiment. It cannot send notifications or change checkpoints.
// The fixed sample limits traffic and avoids exposing an arbitrary fetch proxy.
const MAX_HANDLES = 4;
const LIMIT = 1024 * 1024;
const HEADERS = {'User-Agent': 'Mozilla/5.0', 'Accept-Language': 'en-US,en;q=0.9'};

async function readText(url) {
  const response = await fetch(url, {headers: HEADERS, redirect: 'manual', signal: AbortSignal.timeout(10000)});
  if (!response.ok) { await response.body?.cancel(); throw new Error(`http_${response.status}`); }
  if (!response.body) return '';
  const reader = response.body.getReader();
  const chunks = []; let total = 0;
  try {
    while (true) {
      const {done, value} = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > LIMIT) throw new Error('too_large');
      chunks.push(value);
    }
  } finally { await reader.cancel().catch(() => {}); }
  const all = new Uint8Array(total); let at = 0;
  for (const chunk of chunks) { all.set(chunk, at); at += chunk.length; }
  return new TextDecoder().decode(all);
}

function reason(err) {
  const message = String(err?.message || '');
  return /^http_\d{3}$/.test(message) || message === 'too_large' ? message : 'unavailable';
}

async function observe(handle) {
  const result = {handle, live: 'unknown', upload: 'unknown'};
  try {
    const url = new URL('https://www.tiktok.com/api-live/user/room/');
    for (const [k,v] of Object.entries({uniqueId:handle,sourceType:'54',aid:'1988',app_name:'tiktok_web',device_platform:'web_pc',channel:'tiktok_web'})) url.searchParams.set(k,v);
    const data = JSON.parse(await readText(url));
    const status = data?.data?.liveRoom?.status;
    if (data.message === 'user_not_found') result.live = 'unavailable';
    else if (status === 2) result.live = 'live';
    else if (status === 4) result.live = 'offline';
    else result.live = 'unverified';
  } catch (e) { result.live = reason(e); }
  try {
    const html = await readText('https://www.tiktok.com/embed/@' + handle);
    const script = html.match(/<script\b[^>]*\bid="__FRONTITY_CONNECT_STATE__"[^>]*>([\s\S]*?)<\/script>/);
    if (!script) throw new Error('missing_state');
    const row = JSON.parse(script[1])?.source?.data?.['/embed/@' + handle];
    const user = row?.userInfo;
    if (row?.isReady !== true || row?.isError !== false || user?.privateAccount !== false || user?.uniqueId?.toLowerCase() !== handle || !/^\d+$/.test(String(user?.id)) || !Array.isArray(row.videoList) || row.videoList.length > 20) throw new Error('invalid_feed');
    const ids = [];
    for (const v of row.videoList) {
      if (typeof v.id !== 'string' || !/^[1-9]\d{14,19}$/.test(v.id) || v.authorUniqueId?.toLowerCase() !== handle || typeof v.privateItem !== 'boolean') throw new Error('invalid_video');
      if (!v.privateItem && !ids.includes(v.id)) ids.push(v.id);
    }
    result.upload = 'verified'; result.video_ids = ids;
  } catch (e) { result.upload = reason(e); }
  return result;
}

export {observe};
export default {
  async fetch() { return new Response('Shadow probe: scheduled observations only', {status: 405}); },
  async scheduled(_event, env) {
    const handles = String(env.SHADOW_HANDLES || '').split(',').map(x => x.trim().toLowerCase()).filter(Boolean);
    if (!handles.length || handles.length > MAX_HANDLES || new Set(handles).size !== handles.length || handles.some(h => !/^[a-z0-9._]{1,32}$/.test(h))) {
      console.error('shadow_invalid_configuration'); return;
    }
    for (const handle of handles) console.log('shadow_observation', JSON.stringify(await observe(handle)));
  },
};
