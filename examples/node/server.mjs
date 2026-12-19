// Reference SSE server for @gwakko/shared-sse — Node.js, zero dependencies.
//   node server.mjs        (PORT=3000 SSE_TOKEN=demo-token ALLOWED_ORIGIN=http://localhost:8080)
//
// Implements the "server checklist": ids + Last-Event-ID replay, resync signal,
// keep-alive comments, retry hint, proxy-safe headers, Bearer auth, CORS,
// connection cap with Retry-After, slow-client eviction, graceful shutdown.
import { createServer } from 'node:http';
import { timingSafeEqual, createHash } from 'node:crypto';

const env = process.env;
const PORT = Number(env.PORT ?? 3000);
const TOKEN = env.SSE_TOKEN ?? 'demo-token';
const ALLOWED_ORIGIN = env.ALLOWED_ORIGIN ?? ''; // '' = same-origin only (no CORS headers)
const KEEPALIVE_MS = Number(env.KEEPALIVE_MS ?? 15_000);
const TICK_MS = Number(env.TICK_MS ?? 2000); // 0 = off
const MAX_CLIENTS = Number(env.MAX_CLIENTS ?? 1000);
const BUFFER_SIZE = Number(env.BUFFER_SIZE ?? 1000);
const RETRY_MS = Number(env.RETRY_MS ?? 3000);
const MAX_BODY = 64 * 1024;
const BODY_TIMEOUT_MS = Number(process.env.BODY_TIMEOUT_MS ?? 5000); // slow-drip POST bodies
const MAX_TOPICS = 100;
const EVENT_NAME = /^[A-Za-z0-9._:-]{1,64}$/; // never let clients inject raw text into `event:`

// ─── event log (ring buffer) ───────────────────────────────────────────────
let nextId = 1;
const log = []; // { id, event, payload } — payload is the pre-serialised SSE block
const clients = new Set(); // { res, keepalive }

function publish(event, data) {
  const id = nextId++;
  // JSON.stringify never emits raw newlines, so `data:` cannot be split/injected.
  const payload = `id: ${id}\nevent: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  log.push({ id, event, payload });
  if (log.length > BUFFER_SIZE) log.shift();
  for (const c of clients) if (!c.topics || c.topics.has(event)) write(c, payload);
  return id;
}

function write(client, chunk) {
  // Backpressure: a client that cannot keep up is dropped (it will reconnect and
  // resume from Last-Event-ID) instead of buffering unbounded memory here.
  if (client.res.writableNeedDrain || client.res.destroyed) return drop(client);
  client.res.write(chunk);
}
function drop(client) {
  clearInterval(client.keepalive);
  clients.delete(client);
  client.res.destroy();
}

// ─── http helpers ───────────────────────────────────────────────────────────
const digest = (s) => createHash('sha256').update(s).digest();
function authorised(req) {
  const m = /^Bearer (.+)$/.exec(req.headers.authorization ?? '');
  // Compare fixed-length digests in constant time (no length / timing leak).
  return !!m && timingSafeEqual(digest(m[1]), digest(TOKEN));
}

function cors(req, res) {
  if (!ALLOWED_ORIGIN) return;
  res.setHeader('Vary', 'Origin');
  if (req.headers.origin === ALLOWED_ORIGIN) {
    res.setHeader('Access-Control-Allow-Origin', ALLOWED_ORIGIN); // never "*" with credentials/auth
    res.setHeader('Access-Control-Allow-Headers', 'Authorization, Last-Event-ID, Content-Type');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Max-Age', '600');
  }
}

function json(res, status, body, headers = {}) {
  res.writeHead(status, { 'Content-Type': 'application/json', ...headers });
  res.end(JSON.stringify(body));
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    let tooLarge = Number(req.headers['content-length'] ?? 0) > MAX_BODY;
    const chunks = [];
    req.on('data', (c) => {
      size += c.length;
      if (size > MAX_BODY) tooLarge = true;
      if (size > MAX_BODY * 16) return void req.destroy(); // hostile: stop reading altogether
      if (!tooLarge) chunks.push(c); // otherwise drain and discard, so the 413 reaches the client intact
    });
    // A request must finish its body quickly (requestTimeout is off for the long-lived stream).
    const timer = setTimeout(() => reject(Object.assign(new Error('body timeout'), { status: 408 })), BODY_TIMEOUT_MS);
    req.on('close', () => clearTimeout(timer));
    req.on('end', () => clearTimeout(timer) ||
      tooLarge ? reject(Object.assign(new Error('too large'), { status: 413 })) : resolve(Buffer.concat(chunks).toString('utf8')),
    );
    req.on('error', reject);
  });
}

// ─── routes ──────────────────────────────────────────────────────────────────
/** `?topics=a,b` → Set of event names; absent → null (everything); present-but-empty → empty Set (nothing). */
function parseTopics(url) {
  if (!url.searchParams.has('topics')) return null;
  const raw = url.searchParams.get('topics');
  const names = raw === '' ? [] : raw.split(',');
  if (names.length > MAX_TOPICS || !names.every((n) => EVENT_NAME.test(n))) return undefined; // → 400
  return new Set(names);
}

function stream(req, res, url) {
  if (!authorised(req)) return json(res, 401, { error: 'unauthorized' }, { 'WWW-Authenticate': 'Bearer' });
  const topics = parseTopics(url);
  if (topics === undefined) return json(res, 400, { error: 'invalid topics' });
  if (clients.size >= MAX_CLIENTS) return json(res, 503, { error: 'busy' }, { 'Retry-After': '5' });

  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache, no-transform', // no-transform: stop proxies re-encoding/buffering
    'X-Accel-Buffering': 'no', // nginx: don't buffer
    // HTTP/1.1 only; Node sets keep-alive itself, and HTTP/2 forbids this header.
  });
  req.socket.setNoDelay(true);
  req.socket.setKeepAlive(true, 30_000);

  const client = { res, keepalive: null, topics };
  res.write(`retry: ${RETRY_MS}\n\n`);

  // Replay. JS is single-threaded, so "snapshot + subscribe" below is atomic:
  // no event can slip between the replay and the live feed.
  // Header wins; LAST_EVENT_ID_PARAM (opt-in) reads the cursor from the query string instead (clients using `lastEventIdParam`).
  const cursorParam = process.env.LAST_EVENT_ID_PARAM;
  const raw = req.headers['last-event-id'] ?? (cursorParam ? new URL(req.url, 'http://x').searchParams.get(cursorParam) : undefined);
  const last = typeof raw === 'string' && /^\d{1,15}$/.test(raw) ? Number(raw) : null; // garbage → treated as fresh
  if (last !== null) {
    const oldest = log.length ? log[0].id : nextId;
    if (last >= nextId || last < oldest - 1) {
      // Server restarted (ids reset) or the gap is older than our buffer:
      // we cannot replay faithfully. Tell the app to refetch its state.
      res.write(`event: resync\ndata: {"reason":"${last >= nextId ? 'restart' : 'gap'}"}\n\n`);
    } else {
      for (const e of log) if (e.id > last && (!topics || topics.has(e.event))) res.write(e.payload);
    }
  }

  client.keepalive = setInterval(() => write(client, ': keep-alive\n\n'), KEEPALIVE_MS);
  clients.add(client);
  req.on('close', () => {
    clearInterval(client.keepalive);
    clients.delete(client);
  });
}

async function publishRoute(req, res) {
  if (!authorised(req)) return json(res, 401, { error: 'unauthorized' }, { 'WWW-Authenticate': 'Bearer' });
  let body;
  try {
    body = JSON.parse(await readBody(req));
  } catch (e) {
    return json(res, e.status ?? 400, { error: e.status === 413 ? 'payload too large' : e.status === 408 ? 'request timeout' : 'invalid json' }, e.status === 408 ? { Connection: 'close' } : {});
  }
  if (typeof body?.event !== 'string' || !EVENT_NAME.test(body.event)) {
    return json(res, 422, { error: 'event must match ' + EVENT_NAME });
  }
  json(res, 201, { id: publish(body.event, body.data ?? null) });
}

const server = createServer(async (req, res) => {
  try {
    const url = new URL(req.url, 'http://x');
    const { pathname } = url;
    cors(req, res);
    if (req.method === 'OPTIONS') return void res.writeHead(204).end();
    if (pathname === '/health') return json(res, 200, { ok: true, clients: clients.size });
    if (pathname === '/stream' && req.method === 'GET') return stream(req, res, url);
    if (pathname === '/publish' && req.method === 'POST') return await publishRoute(req, res);
    json(res, 404, { error: 'not found' });
  } catch (e) {
    console.error(e);
    if (!res.headersSent) json(res, 500, { error: 'internal' });
    else res.destroy();
  }
});
server.headersTimeout = 10_000; // slowloris on the request line/headers
server.requestTimeout = 0; // streams are long-lived; POST bodies have their own deadline (readBody)

const ticker = TICK_MS > 0 ? setInterval((n => () => publish('tick', { n: ++n, t: Date.now() }))(0), TICK_MS) : null;

server.listen(PORT, () => console.log(`SSE server on :${PORT}  token=${TOKEN === 'demo-token' ? 'demo-token (CHANGE ME)' : '***'}`));

// Graceful shutdown: end streams (clients reconnect elsewhere / later, resuming by id).
for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    if (ticker) clearInterval(ticker);
    for (const c of clients) {
      clearInterval(c.keepalive);
      c.res.end();
    }
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 3000).unref();
  });
}
