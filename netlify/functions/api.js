/**
 * 私人通信 信令 API（Netlify Functions + Blobs，HTTP 轮询版）
 * 与 Worker 版同协议，但走 HTTP 轮询（Netlify 不支持常驻 WebSocket）。
 *  - 注册：POST /api/register {id, pub} -> 存公钥
 *  - 发消息/好友请求/文件元数据：POST /api/send {type, from, to, ...} -> 进对方队列
 *  - 轮询：GET /api/poll?id=<ID> -> 取走本 ID 的全部待收消息（取后清空）
 *  - 文件分块：POST /api/send {type:'file_chunk', to, file_id, index, data(base64)} -> 进队列
 *  - 健康：GET /api/health -> {"ok":true}
 * 存储：Netlify Blobs（store 名 privatecom），键与 Worker 版 KV 对应：
 *  pub:<id> / queue:<id> / freq:<id>
 * 轮询间隔由客户端定（建议 2 秒）。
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

async function pushTo(store, key, item) {
  const cur = await getList(store, key);
  cur.push(item);
  await store.set(key, JSON.stringify(cur));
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
    await store.set('seen:' + b.id, String(Date.now()));
    return json(200, { ok: true });
  }

  if (path === '/send' && method === 'POST') {
    const m = JSON.parse(event.body || '{}');
    if (!m.to || !m.type) return json(400, { ok: false, error: 'missing to/type' });
    // 好友请求进 freq，其余（msg/file_meta/file_chunk）进 queue
    const key = m.type === 'friend_request' ? 'freq:' + m.to : 'queue:' + m.to;
    await pushTo(store, key, m);
    return json(200, { ok: true, queued: true });
  }

  if (path === '/poll' && method === 'GET') {
    const id = (event.queryStringParameters || {}).id;
    if (!id) return json(400, { ok: false, error: 'missing id' });
    await store.set('seen:' + id, String(Date.now()));
    const q = await getList(store, 'queue:' + id);
    const fr = await getList(store, 'freq:' + id);
    if (q.length) await store.delete('queue:' + id);
    if (fr.length) await store.delete('freq:' + id);
    return json(200, { ok: true, messages: [...fr, ...q] });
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
