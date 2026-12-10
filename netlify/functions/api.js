/**
 * 私人通信 信令 API（Netlify Functions + Blobs，HTTP 轮询版）
 * 与 Worker 版同协议，但走 HTTP 轮询（Netlify 不支持常驻 WebSocket）。
 *  - 注册：POST /api/register {id, pub} -> 存公钥
 *  - 发消息/好友请求/文件元数据：POST /api/send {type, from, to, ...} -> 进对方队列
 *  - 轮询：GET /api/poll?id=<ID> -> 取走本 ID 的全部待收消息（取后清空）
 *  - 文件分块：POST /api/send {type:'file_chunk', to, file_id, index, data(base64)} -> 进队列
 *  - 通话信令（v0.2，复用 /api/send + /api/poll，不另起接口，全部进 queue）：
 *      call_offer    {type,from,to,sdp,video:"1"/"0"}  拨出方发起（video=1 视频，0 语音）
 *      call_answer   {type,from,to,sdp}               接听方回 SDP answer
 *      ice_candidate {type,from,to,sdpMid,sdpMLineIndex,sdp}
 *      call_end      {type,from,to}                   任一方挂断通知对方
 *    注意：HTTP 轮询 1 秒一轮，信令有 1-5 秒延迟；接通后音视频走 WebRTC P2P 直连，不走服务器。
 *  - 健康：GET /api/health -> {"ok":true}
 * 存储：Netlify Blobs（store 名 privatecom）。
 *  vc4 存储改版（修丢消息）：以前每条消息都读改写同一个 queue:<id> 列表，
 *  多分块/多消息并发时互相覆盖，实测 5 条并行只收到 1 条；轮询先读后删，
 *  读删之间新到的消息也被删掉。现改为每条消息独立键，发送只写不读，
 *  并发再也不会丢；轮询只删读到的键，新到的键不受影响。
 *  键：q:<to>:<时间戳>-<随机>（消息/文件/通话信令），f:<to>:<时间戳>-<随机>（好友请求）。
 *  旧 queue:/freq: 列表仍会读（过渡期兼容），读完即删。
 * 延时实测（沙箱 curl，2026-12-11）：消息发出后对方轮询约 2–11 秒才可见，
 *  是 Blobs 最终一致性，服务端改不了；空轮询 1 次 list 调用，之前是 5 次串行读写。
 *  强一致读不可用（运行时不提供 uncachedEdgeURL，consistency:'strong' 会抛错）。
 */
const { getStore, connectLambda } = require('@netlify/blobs');

const STORE = 'privatecom';

function getStoreFor() {
  return getStore(STORE);
}

function json(status, obj) {
  return {
    statusCode: status,
    headers: { 'content-type': 'application/json', 'access-control-allow-origin': '*' },
    body: JSON.stringify(obj),
  };
}

async function getList(store, key) {
  const raw = await store.get(key);
  if (!raw) return [];
  try { return JSON.parse(raw); } catch (_) { return []; }
}

function msgKey(prefix, to) {
  return prefix + to + ':' + Date.now() + '-' + Math.random().toString(16).slice(2, 10);
}

exports.handler = async (event) => {
  // 接入 Netlify 运行时注入的 Blobs 上下文（siteID/token/deployID 来自 event）
  try { connectLambda(event); } catch (_) { /* 非 Lambda 环境时忽略 */ }
  // 路径：/api/health、/api/register、/api/send、/api/poll（经 netlify.toml 重定向到本函数）
  const path = (event.path || '').replace(/^\/\.netlify\/functions\/api/, '').replace(/^\/api/, '') || '/';
  const method = event.httpMethod || 'GET';

  if (path === '/health' || path === '/' ) {
    return json(200, { ok: true, service: 'privatecom-signal' });
  }

  const store = getStoreFor();

  if (path === '/register' && method === 'POST') {
    const b = JSON.parse(event.body || '{}');
    if (!b.id) return json(400, { ok: false, error: 'missing id' });
    if (b.pub) await store.set('pub:' + b.id, String(b.pub));
    return json(200, { ok: true });
  }

  if (path === '/send' && method === 'POST') {
    const m = JSON.parse(event.body || '{}');
    if (!m.to || !m.type) return json(400, { ok: false, error: 'missing to/type' });
    // 每条消息独立键：只写不读，并发发送互不覆盖（旧读改写版 5 条并行只剩 1 条）
    const prefix = m.type === 'friend_request' ? 'f:' : 'q:';
    await store.set(msgKey(prefix, m.to), JSON.stringify(m));
    return json(200, { ok: true, queued: true });
  }

  if (path === '/poll' && method === 'GET') {
    const id = (event.queryStringParameters || {}).id;
    if (!id) return json(400, { ok: false, error: 'missing id' });
    // 好友请求与消息分开列，键自带时间戳，字典序即时间序
    const [fList, qList] = await Promise.all([
      store.list({ prefix: 'f:' + id + ':' }),
      store.list({ prefix: 'q:' + id + ':' }),
    ]);
    const fKeys = (fList.blobs || []).map((b) => b.key).sort();
    const qKeys = (qList.blobs || []).map((b) => b.key).sort();
    const allKeys = [...fKeys, ...qKeys];
    const vals = await Promise.all(allKeys.map((k) => store.get(k)));
    const freqNew = [];
    const queueNew = [];
    for (let i = 0; i < vals.length; i++) {
      const v = vals[i];
      if (!v) continue;
      try { (i < fKeys.length ? freqNew : queueNew).push(JSON.parse(v)); } catch (_) { /* 坏条目跳过 */ }
    }
    // 过渡兼容：旧版 queue:/freq: 列表（旧 App 或部署瞬间在途的消息），旧消息时间更早、排前面
    const [qLegacy, frLegacy] = await Promise.all([
      getList(store, 'queue:' + id),
      getList(store, 'freq:' + id),
    ]);
    const messages = [...frLegacy, ...freqNew, ...qLegacy, ...queueNew];
    // 只删读到的键：读删之间新到的消息是新键，不受影响（旧先读后删版会误删）
    await Promise.all(allKeys.map((k) => store.delete(k)));
    if (qLegacy.length) await store.delete('queue:' + id);
    if (frLegacy.length) await store.delete('freq:' + id);
    return json(200, { ok: true, messages });
  }

  if (path === '/invite') {
    return {
      statusCode: 200,
      headers: { 'content-type': 'text/html; charset=utf-8' },
      body: '<!doctype html><meta charset="utf-8"><title>私人通信</title><h1>私人通信</h1><p>邀请你加好友。请在手机上打开此链接，App 会接住邀请。</p>',
    };
  }

  return json(404, { ok: false, error: 'not found' });
};
