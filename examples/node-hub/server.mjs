// The same contract as ../node/server.mjs, but the stream half comes from the library:
//   import { createSseHub } from '@gwakko/shared-sse/server';
// What stays here is yours: authentication, CORS, routing, the publish endpoint.
//   node examples/node-hub/server.mjs     (PORT=3003 SSE_TOKEN=demo-token ALLOWED_ORIGIN=http://localhost:8080)
import { createServer } from 'node:http';
import { timingSafeEqual, createHash } from 'node:crypto';
import { createSseHub } from '../../dist/server.js'; // in your project: '@gwakko/shared-sse/server'

const env = process.env;
const PORT = Number(env.PORT ?? 3003);
const TOKEN = env.SSE_TOKEN ?? 'demo-token';
const ALLOWED_ORIGIN = env.ALLOWED_ORIGIN ?? '';
const TICK_MS = Number(env.TICK_MS ?? 2000);
const MAX_BODY = 64 * 1024;
const BODY_TIMEOUT_MS = Number(env.BODY_TIMEOUT_MS ?? 5000);

const hub = createSseHub({
  bufferSize: Number(env.BUFFER_SIZE ?? 1000),
  keepAliveMs: Number(env.KEEPALIVE_MS ?? 15_000),
  retryMs: Number(env.RETRY_MS ?? 3000),
  maxClients: Number(env.MAX_CLIENTS ?? 1000),
  lastEventIdParam: env.LAST_EVENT_ID_PARAM || undefined,
});

const digest = (s) => createHash('sha256').update(s).digest();
const authorised = (req) => {
  const m = /^Bearer (.+)$/.exec(req.headers.authorization ?? '');
  return !!m && timingSafeEqual(digest(m[1]), digest(TOKEN)); // fixed-length digests: no length / timing leak
};
function cors(req, res) {
  if (!ALLOWED_ORIGIN) return;
  res.setHeader('Vary', 'Origin');
  if (req.headers.origin === ALLOWED_ORIGIN) {
    res.setHeader('Access-Control-Allow-Origin', ALLOWED_ORIGIN);
    res.setHeader('Access-Control-Allow-Headers', 'Authorization, Last-Event-ID, Content-Type');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Max-Age', '600');
  }
}
const json = (res, status, body, headers = {}) => {
  res.writeHead(status, { 'Content-Type': 'application/json', ...headers });
  res.end(JSON.stringify(body));
};
function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    let tooLarge = Number(req.headers['content-length'] ?? 0) > MAX_BODY;
    const chunks = [];
    req.on('data', (c) => {
      size += c.length;
      if (size > MAX_BODY) tooLarge = true;
      if (size > MAX_BODY * 16) return void req.destroy();
      if (!tooLarge) chunks.push(c);
    });
    const timer = setTimeout(() => reject(Object.assign(new Error('body timeout'), { status: 408 })), BODY_TIMEOUT_MS);
    req.on('close', () => clearTimeout(timer));
    req.on('end', () => {
      clearTimeout(timer);
      if (tooLarge) reject(Object.assign(new Error('too large'), { status: 413 }));
      else resolve(Buffer.concat(chunks).toString('utf8'));
    });
    req.on('error', reject);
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
  try {
    json(res, 201, { id: hub.publish(String(body?.event), body?.data ?? null) });
  } catch {
    json(res, 422, { error: 'event must match /^[A-Za-z0-9._:-]{1,64}$/' });
  }
}

const server = createServer(async (req, res) => {
  try {
    const { pathname } = new URL(req.url, 'http://x');
    cors(req, res);
    if (req.method === 'OPTIONS') return void res.writeHead(204).end();
    if (pathname === '/health') return json(res, 200, { ok: true, clients: hub.size });
    if (pathname === '/stream' && req.method === 'GET') {
      if (!authorised(req)) return json(res, 401, { error: 'unauthorized' }, { 'WWW-Authenticate': 'Bearer' });
      return void hub.handle(req, res); // replay, topics, keep-alive, caps: all in the hub
    }
    if (pathname === '/publish' && req.method === 'POST') return await publishRoute(req, res);
    json(res, 404, { error: 'not found' });
  } catch (e) {
    console.error(e);
    if (!res.headersSent) json(res, 500, { error: 'internal' });
    else res.destroy();
  }
});
server.headersTimeout = 10_000;
server.requestTimeout = 0; // streams are long-lived; POST bodies have their own deadline

const ticker = TICK_MS > 0 ? setInterval((n => () => hub.publish('tick', { n: ++n, t: Date.now() }))(0), TICK_MS) : null;
server.listen(PORT, () => console.log(`SSE hub server on :${PORT}  token=${TOKEN === 'demo-token' ? 'demo-token (CHANGE ME)' : '***'}`));

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    if (ticker) clearInterval(ticker);
    hub.close();
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 3000).unref();
  });
}
