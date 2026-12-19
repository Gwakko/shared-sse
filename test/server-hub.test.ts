import { describe, it, expect, afterEach, vi } from 'vitest';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { createSseHub, type SseHub } from '../src/server';
import { SseConnection, type SseMessage } from '../src/SseConnection';

let server: Server | undefined;
const sockets = new Set<import('node:net').Socket>();
const conns: SseConnection[] = [];
let hub: SseHub;

async function start(options: Parameters<typeof createSseHub>[0] = {}) {
  hub = createSseHub({ keepAliveMs: 50, ...options });
  server = createServer((req, res) => {
    if (req.url?.startsWith('/stream')) hub.handle(req, res);
    else res.writeHead(404).end();
  });
  server.on('connection', (s) => {
    sockets.add(s);
    s.on('close', () => sockets.delete(s));
  });
  await new Promise<void>((r) => server!.listen(0, '127.0.0.1', r));
  return `http://127.0.0.1:${(server!.address() as AddressInfo).port}/stream`;
}
function client(url: string, opts: ConstructorParameters<typeof SseConnection>[1] = {}) {
  const got: SseMessage[] = [];
  const c = new SseConnection(url, { reconnectBaseDelay: 20, ...opts });
  c.onMessage((m) => got.push(m));
  conns.push(c);
  c.start();
  return { c, got };
}
const until = (fn: () => void) => vi.waitFor(fn, { timeout: 4000, interval: 15 });

afterEach(async () => {
  while (conns.length) conns.pop()![Symbol.dispose]();
  hub?.close();
  for (const s of sockets) s.destroy();
  await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
  server = undefined;
});

describe('server hub (@gwakko/shared-sse/server)', () => {
  it('numbers events, fans them out, and replays from Last-Event-ID', async () => {
    const url = await start();
    const a = client(url);
    await until(() => expect(a.c.state).toBe('connected'));
    expect(hub.publish('m', { n: 1 })).toBe(1);
    hub.publish('m', { n: 2 });
    await until(() => expect(a.got.map((m) => m.data)).toEqual(['{"n":1}', '{"n":2}']));
    expect(a.got.map((m) => m.id)).toEqual(['1', '2']);

    hub.publish('m', { n: 3 });
    const b = client(url, { lastEventId: '1' }); // replays 2 and 3
    await until(() => expect(b.got.map((m) => m.id)).toEqual(['2', '3']));
  });

  it('sends resync for a cursor from the future (restart) or older than the buffer (gap)', async () => {
    const url = await start({ bufferSize: 2 });
    for (let i = 0; i < 5; i++) hub.publish('m', i); // buffer holds 4, 5
    const future = client(url, { lastEventId: '999' });
    await until(() => expect(future.got.map((m) => m.event)).toContain('resync'));
    expect(JSON.parse(future.got.find((m) => m.event === 'resync')!.data)).toEqual({ reason: 'restart' });
    const old = client(url, { lastEventId: '1' });
    await until(() => expect(old.got.map((m) => m.event)).toContain('resync'));
    expect(JSON.parse(old.got.find((m) => m.event === 'resync')!.data)).toEqual({ reason: 'gap' });
    const ok = client(url, { lastEventId: '3' }); // 4 and 5 are still there
    await until(() => expect(ok.got.map((m) => m.id)).toEqual(['4', '5']));
  });

  it('filters by ?topics= (absent = all, empty = none) and rejects bad topics with 400', async () => {
    const url = await start();
    const all = client(url);
    const some = client(`${url}?topics=a,b`);
    const none = client(`${url}?topics=`);
    await until(() => expect([all, some, none].every((x) => x.c.state === 'connected')).toBe(true));
    hub.publish('a', 1);
    hub.publish('c', 2);
    await until(() => expect(all.got.map((m) => m.event)).toEqual(['a', 'c']));
    expect(some.got.map((m) => m.event)).toEqual(['a']);
    expect(none.got).toEqual([]);
    const res = await fetch(`${url}?topics=bad%20name`);
    expect(res.status).toBe(400);
  });

  it('caps clients with 503 + Retry-After and frees the slot when one leaves', async () => {
    const url = await start({ maxClients: 1 });
    const a = client(url);
    await until(() => expect(hub.size).toBe(1));
    const res = await fetch(url);
    expect(res.status).toBe(503);
    expect(res.headers.get('retry-after')).toBe('5');
    a.c[Symbol.dispose]();
    await until(() => expect(hub.size).toBe(0));
  });

  it('rejects invalid event names and survives data that has newlines', async () => {
    const url = await start();
    expect(() => hub.publish('bad name')).toThrow();
    expect(() => hub.publish('x\nevent: evil')).toThrow();
    const a = client(url);
    await until(() => expect(a.c.state).toBe('connected'));
    hub.publish('m', 'line1\nline2\n\nevent: evil');
    await until(() => expect(a.got).toHaveLength(1));
    expect(JSON.parse(a.got[0]!.data)).toBe('line1\nline2\n\nevent: evil');
    expect(a.got[0]!.event).toBe('m');
  });

  it('sends keep-alive comments and close() ends the streams', async () => {
    const url = await start();
    const res = await fetch(url);
    const reader = res.body!.getReader();
    let text = '';
    const dec = new TextDecoder();
    for (let i = 0; i < 6 && !/keep-alive/.test(text); i++) text += dec.decode((await reader.read()).value);
    expect(text).toMatch(/^retry: 3000/);
    expect(text).toMatch(/: keep-alive/);
    hub.close();
    const end = await reader.read();
    expect(end.done).toBe(true);
    expect(hub.size).toBe(0);
  });
});

describe('server hub — targeted events (tag / to)', () => {
  it('delivers to the matching tag only, also on replay; untargeted events reach everyone', async () => {
    hub = createSseHub({ keepAliveMs: 50 });
    server = createServer((req, res) => {
      const u = new URL(req.url!, 'http://x');
      hub.handle(req, res, { tag: u.searchParams.get('user') });
    });
    server.on('connection', (s) => {
      sockets.add(s);
      s.on('close', () => sockets.delete(s));
    });
    await new Promise<void>((r) => server!.listen(0, '127.0.0.1', r));
    const url = `http://127.0.0.1:${(server!.address() as AddressInfo).port}/stream`;
    const alice = client(`${url}?user=alice`);
    const bob = client(`${url}?user=bob`);
    await until(() => expect(hub.size).toBe(2));
    hub.publish('n', 'for alice', { to: 'alice' });
    hub.publish('n', 'for both', { to: ['alice', 'bob'] });
    hub.publish('n', 'admins', { to: (t) => t === 'carol' });
    hub.publish('n', 'throws', { to: () => { throw new Error('x'); } });
    hub.publish('n', 'everyone');
    await until(() => expect(alice.got.map((m) => JSON.parse(m.data))).toEqual(['for alice', 'for both', 'everyone']));
    await until(() => expect(bob.got.map((m) => JSON.parse(m.data))).toEqual(['for both', 'everyone']));

    const bobAgain = client(`${url}?user=bob`, { lastEventId: '0' }); // replay honours the audience too
    await until(() => expect(bobAgain.got.map((m) => JSON.parse(m.data))).toEqual(['for both', 'everyone']));
  });

  it('count() and disconnect() work per tag (logout / revoked token)', async () => {
    hub = createSseHub({ keepAliveMs: 50 });
    server = createServer((req, res) => hub.handle(req, res, { tag: new URL(req.url!, 'http://x').searchParams.get('user') }));
    server.on('connection', (s) => {
      sockets.add(s);
      s.on('close', () => sockets.delete(s));
    });
    await new Promise<void>((r) => server!.listen(0, '127.0.0.1', r));
    const url = `http://127.0.0.1:${(server!.address() as AddressInfo).port}/stream`;
    const a1 = client(`${url}?user=alice`, { reconnect: false });
    const a2 = client(`${url}?user=alice`, { reconnect: false });
    const b = client(`${url}?user=bob`, { reconnect: false });
    await until(() => expect(hub.size).toBe(3));
    expect(hub.count('alice')).toBe(2);
    expect(hub.count(['alice', 'bob'])).toBe(3);
    expect(hub.disconnect('alice')).toBe(2);
    expect(hub.size).toBe(1);
    expect(hub.disconnect(undefined)).toBe(0); // no matcher: never "everyone" by accident
    await until(() => expect([a1.c.state, a2.c.state]).not.toContain('connected'));
    expect(b.c.state).toBe('connected');
  });
});

describe('server hub — snapshot', () => {
  it('sends the current state to fresh clients and after resync, without ids, honouring topics', async () => {
    hub = createSseHub({ keepAliveMs: 50 });
    let state = 1;
    server = createServer((req, res) => hub.handle(req, res, { snapshot: () => [{ event: 'price', data: { v: state } }, { event: 'other', data: 1 }, { event: 'bad name', data: 1 }] }));
    server.on('connection', (s) => {
      sockets.add(s);
      s.on('close', () => sockets.delete(s));
    });
    await new Promise<void>((r) => server!.listen(0, '127.0.0.1', r));
    const url = `http://127.0.0.1:${(server!.address() as AddressInfo).port}/stream`;
    hub.publish('price', { v: 1 });

    const fresh = client(url);
    await until(() => expect(fresh.got.map((m) => m.event)).toEqual(['price', 'other']));
    expect(fresh.got.every((m) => !m.id)).toBe(true); // no ids: the cursor stays where it is
    expect(fresh.c.lastEventId).toBeUndefined();

    const topical = client(`${url}?topics=price`);
    await until(() => expect(topical.got.map((m) => m.event)).toEqual(['price']));

    state = 2;
    const resumed = client(url, { lastEventId: '1' }); // valid cursor: replay only, no snapshot
    await until(() => expect(resumed.c.state).toBe('connected'));
    await new Promise((r) => setTimeout(r, 60));
    expect(resumed.got).toEqual([]);

    const stale = client(url, { lastEventId: '999' }); // resync, then the snapshot
    await until(() => expect(stale.got.map((m) => m.event)).toEqual(['resync', 'price', 'other']));
    expect(JSON.parse(stale.got[1]!.data)).toEqual({ v: 2 });
  });
});

describe('server hub — hooks and stats', () => {
  it('reports connections, resumes, resyncs, refusals, slow drops and calls the hooks', async () => {
    const seen: string[] = [];
    hub = createSseHub({
      keepAliveMs: 50,
      maxClients: 2,
      onConnect: (i) => seen.push(`+${String(i.tag)}${i.resumed ? ':resumed' : ''}`),
      onDisconnect: (i) => {
        seen.push(`-${String(i.tag)}:${i.reason}`);
        throw new Error('hooks must not break the hub');
      },
    });
    server = createServer((req, res) => hub.handle(req, res, { tag: new URL(req.url!, 'http://x').searchParams.get('user') }));
    server.on('connection', (s) => {
      sockets.add(s);
      s.on('close', () => sockets.delete(s));
    });
    await new Promise<void>((r) => server!.listen(0, '127.0.0.1', r));
    const url = `http://127.0.0.1:${(server!.address() as AddressInfo).port}/stream`;
    hub.publish('m', 1);
    const a = client(`${url}?user=a`);
    const b = client(`${url}?user=b`, { lastEventId: '0' });
    await until(() => expect(hub.size).toBe(2));
    expect((await fetch(`${url}?user=c`)).status).toBe(503);
    const c = client(`${url}?user=c`, { lastEventId: '77', reconnect: false }); // refused (cap) — never connects
    await new Promise((r) => setTimeout(r, 60));
    a.c[Symbol.dispose]();
    await until(() => expect(seen).toContain('-a:client'));
    hub.disconnect('b');
    expect(seen).toContain('-b:closed');
    expect(seen.filter((s) => s.startsWith('+'))).toEqual(['+a', '+b:resumed']);
    const st = hub.stats;
    expect(st).toMatchObject({ published: 1, connections: 2, resumed: 1, peakClients: 2, clients: 0 });
    expect(st.refused).toBeGreaterThanOrEqual(1);
    void b;
    void c;
  });
});
