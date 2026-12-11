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
const crypto = require('crypto');

const STORE = 'privatecom';

function sha256(s) {
  return crypto.createHash('sha256').update(String(s), 'utf8').digest('hex');
}

function safeEqual(a, b) {
  const ba = Buffer.from(String(a || ''), 'utf8');
  const bb = Buffer.from(String(b || ''), 'utf8');
  return ba.length === bb.length && crypto.timingSafeEqual(ba, bb);
}

// 管理鉴权：令牌 = 管理密码的 SHA-256，与 Blobs 键 admin:pwd 比对
async function adminAuthed(store, event) {
  const stored = await store.get('admin:pwd');
  if (!stored) return { ok: false, code: 'admin_not_setup' };
  const headers = event.headers || {};
  const q = (event.queryStringParameters || {}).token;
  let bodyTok = '';
  try { bodyTok = (JSON.parse(event.body || '{}') || {}).token || ''; } catch (_) { /* 非 JSON 体忽略 */ }
  const tok = headers['x-admin-token'] || headers['X-Admin-Token'] || q || bodyTok;
  if (!tok || !safeEqual(tok, stored)) return { ok: false, code: 'unauthorized' };
  return { ok: true };
}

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
    if (await store.get('blocked:' + b.id)) return json(403, { ok: false, error: 'blocked' });
    const id = String(b.id);
    const pub = b.pub ? String(b.pub) : '';
    const existingPub = await store.get('pub:' + id);
    if (existingPub) {
      // 已注册：只认公钥是否一致（老 ID 重注册不受格式限制）
      if (pub && existingPub !== pub) return json(409, { ok: false, error: 'id_taken' });
      // 同一设备重注册：补写 idreg:（没有才写），让老 ID 也进库
      if (!(await store.get('idreg:' + id))) await store.set('idreg:' + id, new Date().toISOString());
      if (pub) await store.set('pub:' + id, pub);
      if (!(await store.get('reg:' + id))) await store.set('reg:' + id, new Date().toISOString());
      return json(200, { ok: true });
    }
    // 新 ID：先校验格式（1–6 位数字），再查 idreg: 查重库
    if (!/^\d{1,6}$/.test(id)) return json(400, { ok: false, error: 'invalid_id_format' });
    if (await store.get('idreg:' + id)) return json(409, { ok: false, error: 'id_taken' });
    // 通过：先写公钥，再写 idreg:（逐 ID 独立键，不用大列表读改写）
    if (pub) await store.set('pub:' + id, pub);
    await store.set('idreg:' + id, new Date().toISOString());
    if (!(await store.get('reg:' + id))) await store.set('reg:' + id, new Date().toISOString());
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

  // ---- 在线状态（v0.3）：seen:<id> 是每次轮询写的时间；10 秒内有轮询=在线，否则离线 ----
  // 注意 Blobs 最终一致性：读到的 seen 可能比实际滞后几秒，App 侧连续 2 次离线报告才变红，防抖动。
  // 在线只是“最近活跃”推断，不是实时心跳；本接口只返回在线/离线，不返回任何消息内容。
  const PRESENCE_WINDOW_MS = 10000;
  async function presenceFor(store, ids){
    const out = {};
    const uniq = [...new Set((ids || []).map((s) => String(s).trim()).filter(Boolean))].slice(0, 100);
    const vals = await Promise.all(uniq.map((id) => store.get('seen:' + id)));
    const now = Date.now();
    for (let i = 0; i < uniq.length; i++){
      const t = vals[i] ? Date.parse(vals[i]) : NaN;
      out[uniq[i]] = (!isNaN(t) && now - t <= PRESENCE_WINDOW_MS) ? 'online' : 'offline';
    }
    return out;
  }

  if (path === '/presence' && method === 'GET') {
    const ids = ((event.queryStringParameters || {}).ids || '').split(',');
    return json(200, { ok: true, presence: await presenceFor(store, ids) });
  }

  if (path === '/poll' && method === 'GET') {
    const id = (event.queryStringParameters || {}).id;
    if (!id) return json(400, { ok: false, error: 'missing id' });
    if (await store.get('blocked:' + id)) return json(403, { ok: false, error: 'blocked' });
    // 最后活跃（管理页用；不影响轮询结果）
    await store.set('seen:' + id, new Date().toISOString());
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
    // v0.3：轮询回包顺带好友在线状态（调用方传 friends=<逗号分隔的好友ID>才带；不传不带，老客户端不受影响）
    const friendsParam = ((event.queryStringParameters || {}).friends || '').trim();
    const presence = friendsParam ? await presenceFor(store, friendsParam.split(',')) : undefined;
    return json(200, { ok: true, messages, ...(presence ? { presence } : {}) });
  }

  // ---- 管理接口 /api/admin/*（只读元数据与统计，绝不返回消息内容）----
  if (path === '/admin/status' && method === 'GET') {
    return json(200, { ok: true, setup: !!(await store.get('admin:pwd')) });
  }

  if (path === '/admin/setup' && method === 'POST') {
    const b = JSON.parse(event.body || '{}');
    if (await store.get('admin:pwd')) return json(409, { ok: false, error: 'already_setup' });
    if (!b.password || String(b.password).length < 6) return json(400, { ok: false, error: 'password_too_short' });
    await store.set('admin:pwd', sha256(b.password));
    return json(200, { ok: true });
  }

  if (path === '/admin/login' && method === 'POST') {
    const b = JSON.parse(event.body || '{}');
    const stored = await store.get('admin:pwd');
    if (!stored) return json(401, { ok: false, error: 'admin_not_setup' });
    if (!b.password || !safeEqual(sha256(b.password), stored)) return json(401, { ok: false, error: 'bad_password' });
    return json(200, { ok: true, token: stored });
  }

  // 改密码（需已登录的令牌；管理页登录后可用；交接时改用自己的密码）
  if (path === '/admin/change-password' && method === 'POST') {
    const auth = await adminAuthed(store, event);
    if (!auth.ok) return json(401, { ok: false, error: auth.code });
    const b = JSON.parse(event.body || '{}');
    if (!b.password || String(b.password).length < 6) return json(400, { ok: false, error: 'password_too_short' });
    await store.set('admin:pwd', sha256(b.password));
    return json(200, { ok: true });
  }

  // ID 库：idreg: 与 pub: 两个前缀的并集（防老 ID 漏进库），只返回元数据
  if (path === '/admin/ids' && method === 'GET') {
    const auth = await adminAuthed(store, event);
    if (!auth.ok) return json(401, { ok: false, error: auth.code });
    const [pubList, regList] = await Promise.all([
      store.list({ prefix: 'pub:' }),
      store.list({ prefix: 'idreg:' }),
    ]);
    const idSet = new Set([
      ...(pubList.blobs || []).map((x) => x.key.slice(4)),
      ...(regList.blobs || []).map((x) => x.key.slice(6)),
    ]);
    const rows = await Promise.all([...idSet].sort().map(async (id) => {
      const [regAt, regLegacy, blocked] = await Promise.all([
        store.get('idreg:' + id),
        store.get('reg:' + id),
        store.get('blocked:' + id),
      ]);
      return { id, registered_at: regAt || regLegacy || null, blocked: !!blocked };
    }));
    return json(200, { ok: true, ids: rows });
  }

  // 清除管理密码（需当前令牌），恢复首次设置状态
  if (path === '/admin/reset' && method === 'POST') {
    const auth = await adminAuthed(store, event);
    if (!auth.ok) return json(401, { ok: false, error: auth.code });
    await store.delete('admin:pwd');
    return json(200, { ok: true });
  }

  if (path === '/admin/users' && method === 'GET') {
    const auth = await adminAuthed(store, event);
    if (!auth.ok) return json(401, { ok: false, error: auth.code });
    const [pubList, regList] = await Promise.all([
      store.list({ prefix: 'pub:' }),
      store.list({ prefix: 'idreg:' }),
    ]);
    const ids = [...new Set([
      ...(pubList.blobs || []).map((x) => x.key.slice(4)),
      ...(regList.blobs || []).map((x) => x.key.slice(6)),
    ])].sort();
    const users = await Promise.all(ids.map(async (id) => {
      const [reg, seen, blocked, qList, fList] = await Promise.all([
        store.get('reg:' + id),
        store.get('seen:' + id),
        store.get('blocked:' + id),
        store.list({ prefix: 'q:' + id + ':' }),
        store.list({ prefix: 'f:' + id + ':' }),
      ]);
      // 只数待收队列的键：消息数/文件数是元数据统计，不返回任何内容
      const qKeys = (qList.blobs || []).map((x) => x.key);
      const qVals = await Promise.all(qKeys.map((k) => store.get(k)));
      let messages = 0, files = 0;
      for (const v of qVals) {
        if (!v) continue;
        try {
          const m = JSON.parse(v);
          if (m.type === 'file_chunk') continue; // 分块不单计，只计文件本身
          if (m.type === 'file_meta') files++;
          else messages++;
        } catch (_) { messages++; }
      }
      messages += (fList.blobs || []).length; // 待收好友请求计入消息数
      return { id, registered_at: reg || null, last_seen: seen || null, messages, files, blocked: !!blocked };
    }));
    return json(200, { ok: true, users });
  }

  if ((path === '/admin/disable' || path === '/admin/enable' || path === '/admin/delete') && method === 'POST') {
    const auth = await adminAuthed(store, event);
    if (!auth.ok) return json(401, { ok: false, error: auth.code });
    const b = JSON.parse(event.body || '{}');
    if (!b.id) return json(400, { ok: false, error: 'missing id' });
    if (path === '/admin/disable') {
      await store.set('blocked:' + b.id, '1');
    } else if (path === '/admin/enable') {
      await store.delete('blocked:' + b.id);
    } else {
      const [qList, fList] = await Promise.all([
        store.list({ prefix: 'q:' + b.id + ':' }),
        store.list({ prefix: 'f:' + b.id + ':' }),
      ]);
      const keys = [...(qList.blobs || []), ...(fList.blobs || [])].map((x) => x.key);
      await Promise.all(keys.map((k) => store.delete(k)));
      await Promise.all(['pub:', 'reg:', 'seen:', 'blocked:', 'idreg:', 'queue:', 'freq:'].map((p) => store.delete(p + b.id)));
    }
    return json(200, { ok: true });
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
