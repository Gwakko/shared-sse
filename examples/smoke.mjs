// Contract test for any reference server (node / go / php):
//   node examples/smoke.mjs http://127.0.0.1:3000 [token]
// Requires `npm run build` (uses dist/) and servers started with KEEPALIVE_MS=500 TICK_MS=0.
import { SseConnection } from '../dist/index.js';

const base = (process.argv[2] ?? 'http://127.0.0.1:3000').replace(/\/$/, '');
const token = process.argv[3] ?? 'demo-token';
const auth = { Authorization: `Bearer ${token}` };
const origin = process.env.ORIGIN; // set to ALLOWED_ORIGIN to also test CORS

let failed = 0;
const ok = (cond, name, extra = '') => {
  console.log(`${cond ? '  ✓' : '  ✗'} ${name}${!cond && extra ? '  → ' + extra : ''}`);
  if (!cond) failed++;
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (fn, ms = 5000) => {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (fn()) return true;
    await sleep(20);
  }
  return false;
};
// A request can be queued behind a busy worker (PHP's built-in server hands connections to workers up
// front, even to one that is serving a long stream): give up on it quickly and retry on a new connection.
const publish = async (event, data, headers = auth) => {
  for (let attempt = 1; ; attempt++) {
    try {
      const res = await fetch(`${base}/publish`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...headers },
        body: JSON.stringify({ event, data }),
        signal: AbortSignal.timeout(2000),
      });
      if (headers === auth && (res.status >= 500 || res.status === 401 || res.status === 403)) console.log(`  ! publish ${event} -> HTTP ${res.status} ${(await res.clone().text()).slice(0, 120)}`);
      return res;
    } catch (e) {
      if (attempt >= 5 || e?.name !== 'TimeoutError') throw e;
      console.log(`  ! publish ${event} timed out (attempt ${attempt}); retrying on a new connection`);
    }
  }
};

console.log(`\nSmoke: ${base}`);

// 1 ── auth
console.log('auth');
let r = await fetch(`${base}/stream`);
ok(r.status === 401, 'stream without token → 401', r.status);
ok(/bearer/i.test(r.headers.get('www-authenticate') ?? ''), 'sends WWW-Authenticate: Bearer');
r = await fetch(`${base}/stream`, { headers: { Authorization: 'Bearer wrong' } });
ok(r.status === 401, 'stream with wrong token → 401', r.status);
r = await publish('x', 1, {});
ok(r.status === 401, 'publish without token → 401', r.status);

// 2 ── headers + keep-alive + retry (raw fetch)
console.log('stream headers');
{
  const ac = new AbortController();
  r = await fetch(`${base}/stream`, { headers: auth, signal: ac.signal });
  ok(r.status === 200, '200', r.status);
  ok(/^text\/event-stream/.test(r.headers.get('content-type') ?? ''), 'Content-Type: text/event-stream', r.headers.get('content-type'));
  ok(/no-cache/.test(r.headers.get('cache-control') ?? ''), 'Cache-Control: no-cache', r.headers.get('cache-control'));
  ok((r.headers.get('x-accel-buffering') ?? '').toLowerCase() === 'no', 'X-Accel-Buffering: no');
  const reader = r.body.getReader();
  const dec = new TextDecoder();
  let text = '';
  const t0 = Date.now();
  while (Date.now() - t0 < 4000 && !/keep-alive|: ka|^:/m.test(text)) {
    const { value, done } = await Promise.race([reader.read(), sleep(4000).then(() => ({ done: true }))]);
    if (done) break;
    text += dec.decode(value, { stream: true });
  }
  ok(/^retry: \d+$/m.test(text), 'sends retry: hint', JSON.stringify(text.slice(0, 80)));
  ok(/^:/m.test(text), 'sends keep-alive comment within 4 s (start with KEEPALIVE_MS=500)', JSON.stringify(text.slice(0, 120)));
  ac.abort();
}

// 3 ── live delivery through the real client
console.log('delivery');
const got = [];
const conn = new SseConnection(`${base}/stream`, { headers: auth, reconnectBaseDelay: 50 });
conn.onMessage((m) => got.push(m));
conn.start();
ok(await until(() => conn.state === 'connected'), 'client connects');
await publish('smoke', { n: 1 });
await publish('smoke', { n: 2 });
ok(await until(() => got.length >= 2), 'receives 2 published events', `got ${got.length}, state ${conn.state}`);
ok(got[0]?.event === 'smoke' && JSON.parse(got[0].data).n === 1, 'event name + JSON payload intact');
const ids = got.map((m) => Number(m.id));
ok(ids.every(Number.isFinite) && ids[1] > ids[0], 'ids are numeric and increasing', ids.join(','));

// 4 ── resume with Last-Event-ID
console.log('resume');
const lastSeen = conn.lastEventId;
conn.stop();
await sleep(100);
for (let i = 3; i <= 5; i++) await publish('smoke', { n: i });
const resumed = [];
const conn2 = new SseConnection(`${base}/stream`, { headers: auth, lastEventId: lastSeen, reconnectBaseDelay: 50 });
conn2.onMessage((m) => resumed.push(m));
conn2.start();
ok(await until(() => resumed.length >= 3), 'replays the 3 missed events');
ok(resumed.slice(0, 3).map((m) => JSON.parse(m.data).n).join() === '3,4,5', 'in order, no duplicates, none skipped', resumed.map((m) => m.data).join(' '));
await sleep(150);
ok(resumed.filter((m) => m.event === 'smoke').length === 3, 'no extra replays after catch-up');
conn2[Symbol.dispose]();

// 4b ── resume cursor in the query string (only when the server was started with LAST_EVENT_ID_PARAM)
if (process.env.LAST_EVENT_ID_PARAM) {
  console.log('lastEventIdParam');
  const a = await (await publish('param', { n: 1 })).json();
  await publish('param', { n: 2 });
  // Raw request: no Last-Event-ID header, so only the query parameter can carry the cursor.
  const ac = new AbortController();
  const res = await fetch(`${base}/stream?${process.env.LAST_EVENT_ID_PARAM}=${a.id}`, { headers: auth, signal: ac.signal });
  let text = '';
  const reader = res.body.getReader();
  const dec = new TextDecoder();
  const t0 = Date.now();
  while (!/event: param[\s\S]*\n\n/.test(text) && Date.now() - t0 < 3000) {
    const { value, done } = await Promise.race([reader.read(), sleep(3000).then(() => ({ done: true }))]);
    if (done) break;
    text += dec.decode(value);
  }
  ac.abort();
  ok(/event: param/.test(text), 'cursor sent only as a query parameter is honoured', text.slice(0, 80));
  ok(!text.includes('"n":1') && text.includes('"n":2'), 'replays only what follows the cursor', text.replace(/\n/g, ' ').slice(0, 120));
}

// 5 ── resync paths
console.log('resync');
{
  const seen = [];
  const c = new SseConnection(`${base}/stream`, { headers: auth, lastEventId: '999999999', reconnect: false });
  c.onMessage((m) => seen.push(m));
  c.start();
  await until(() => c.state === 'connected');
  await sleep(300);
  ok(seen.some((m) => m.event === 'resync'), 'unknown future id (server restarted) → event: resync');
  c[Symbol.dispose]();
}
if (process.env.BUFFER_SIZE) {
  // Overflow the ring buffer, then ask for an id that has been evicted.
  const n = Number(process.env.BUFFER_SIZE) + 5;
  const first = Number((await (await publish('fill', 0)).json()).id);
  for (let i = 0; i < n; i++) await publish('fill', i);
  const seen = [];
  const c = new SseConnection(`${base}/stream`, { headers: auth, lastEventId: String(first), reconnect: false });
  c.onMessage((m) => seen.push(m));
  c.start();
  await until(() => c.state === 'connected');
  await sleep(300);
  ok(seen.some((m) => m.event === 'resync' && /gap/.test(m.data)), 'evicted id (buffer gap) → event: resync {"reason":"gap"}', seen.map((m) => m.event).slice(0, 3).join());
  ok(!seen.some((m) => m.event === 'fill'), 'does not replay a partial / misleading history after resync');
  c[Symbol.dispose]();
} else {
  console.log('  - gap test skipped (set BUFFER_SIZE to the server\'s buffer size to run it)');
}
{
  const seen = [];
  const c = new SseConnection(`${base}/stream`, { headers: auth, lastEventId: 'not-a-number\u0001', reconnect: false });
  // header may be rejected client-side; fall back to raw fetch with junk
  c[Symbol.dispose]();
  const rr = await fetch(`${base}/stream`, { headers: { ...auth, 'Last-Event-ID': 'garbage' } }).catch((e) => e);
  ok(rr.status === 200, 'garbage Last-Event-ID is ignored (200, no crash)', rr.status);
  rr.body?.cancel();
}

// 6 ── input validation / injection
console.log('publish validation');
r = await publish('bad\nevent: injected', 1);
ok(r.status === 422 || r.status === 400, 'event name with newline rejected', r.status);
for (const bad of ['tick\n', '\ntick', 'a\r', 'a\r\nb', 'a b', '', 'x'.repeat(65)]) {
  r = await publish(bad, 1);
  ok(r.status === 422 || r.status === 400, `event name ${JSON.stringify(bad.slice(0, 12))} rejected`, r.status);
}
r = await publish('x'.repeat(64), 1);
ok(r.status === 201, 'event name of exactly 64 valid chars accepted', r.status);
r = await fetch(`${base}/publish`, { method: 'POST', headers: { ...auth, 'Content-Type': 'application/json' }, body: '{nope' });
ok(r.status === 400, 'invalid JSON → 400', r.status);
r = await fetch(`${base}/publish`, { method: 'POST', headers: { ...auth, 'Content-Type': 'application/json' }, body: JSON.stringify({ event: 'big', data: 'x'.repeat(200_000) }) });
ok(r.status === 413, 'oversized body → 413', r.status);
const nl = [];
const c3 = new SseConnection(`${base}/stream`, { headers: auth, reconnect: false });
c3.onMessage((m) => nl.push(m));
c3.start();
await until(() => c3.state === 'connected');
await publish('multi', { text: 'line1\nline2\r\ndata: forged' });
await until(() => nl.length >= 1);
ok(nl.length === 1 && JSON.parse(nl[0].data).text === 'line1\nline2\r\ndata: forged', 'newlines in payload cannot forge SSE fields');
c3[Symbol.dispose]();

// 6b ── topics (server-side filtering)
console.log('topics');
const tg = [];
const ct = new SseConnection(`${base}/stream?topics=${encodeURIComponent('ta,tb')}`, { headers: auth, reconnect: false });
ct.onMessage((m) => tg.push(m.event));
ct.start();
await until(() => ct.state === 'connected');
const firstTopicId = (await (await publish('tc', 0)).json()).id; // not subscribed
await publish('ta', 1);
await publish('tx', 2); // not subscribed
await publish('tb', 3);
await until(() => tg.length >= 2);
await sleep(150);
ok(JSON.stringify(tg) === '["ta","tb"]', 'live events are filtered to the requested topics', tg.join(','));
ct[Symbol.dispose]();

const tr = [];
const cr = new SseConnection(`${base}/stream?topics=tb`, { headers: auth, lastEventId: String(firstTopicId), reconnect: false });
cr.onMessage((m) => tr.push(m.event));
cr.start();
await until(() => cr.state === 'connected');
await sleep(300);
ok(tr.length === 1 && tr[0] === 'tb', 'replay after Last-Event-ID is filtered too', tr.join(','));
cr[Symbol.dispose]();

const te = [];
const ce = new SseConnection(`${base}/stream?topics=`, { headers: auth, reconnect: false });
ce.onMessage((m) => te.push(m.event));
ce.start();
await until(() => ce.state === 'connected');
await publish('ta', 9);
await sleep(200);
ok(te.length === 0, 'present-but-empty topics = no events', te.join(','));
ce[Symbol.dispose]();

for (const bad of ['a b', 'a,,b', 'x\ny', 'a,' + 'y'.repeat(65), Array.from({ length: 101 }, (_, i) => 't' + i).join(',')]) {
  r = await fetch(`${base}/stream?topics=${encodeURIComponent(bad)}`, { headers: auth });
  ok(r.status === 400, `invalid topics ${JSON.stringify(bad.slice(0, 14))} → 400`, r.status);
  r.body?.cancel();
}

// 7 ── misc
console.log('misc');
r = await fetch(`${base}/health`);
ok(r.status === 200, '/health → 200 (unauthenticated)', r.status);
r = await fetch(`${base}/nope`);
ok(r.status === 404, 'unknown route → 404', r.status);
if (origin) {
  r = await fetch(`${base}/stream`, { method: 'OPTIONS', headers: { Origin: origin, 'Access-Control-Request-Method': 'GET', 'Access-Control-Request-Headers': 'authorization,last-event-id' } });
  ok(r.status === 204 || r.status === 200, 'CORS preflight ok', r.status);
  ok(r.headers.get('access-control-allow-origin') === origin, 'ACAO echoes the allowed origin (not *)', r.headers.get('access-control-allow-origin'));
  ok(/last-event-id/i.test(r.headers.get('access-control-allow-headers') ?? ''), 'allows Last-Event-ID header');
  r = await fetch(`${base}/stream`, { method: 'OPTIONS', headers: { Origin: 'https://evil.example', 'Access-Control-Request-Method': 'GET' } });
  ok(!r.headers.get('access-control-allow-origin'), 'foreign origin gets no ACAO');
}

conn[Symbol.dispose]();
console.log(failed ? `\n✗ ${failed} check(s) failed\n` : '\n✓ all checks passed\n');
process.exit(failed ? 1 : 0);
