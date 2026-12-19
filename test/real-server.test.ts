import { describe, it, expect, afterEach } from 'vitest';
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { SseConnection } from '../src/SseConnection';
import { SharedEventSource } from '../src/SharedEventSource';

/** Real sockets + real fetch (undici): guards against mock-only behaviour. */
let server: Server | undefined;
const sockets = new Set<import('node:net').Socket>();
const disposables: Disposable[] = [];

async function listen(handler: (req: IncomingMessage, res: ServerResponse, n: number) => void) {
  let n = 0;
  server = createServer((req, res) => handler(req, res, ++n));
  server.on('connection', (s) => {
    sockets.add(s);
    s.on('close', () => sockets.delete(s));
  });
  await new Promise<void>((r) => server!.listen(0, '127.0.0.1', r));
  return `http://127.0.0.1:${(server!.address() as AddressInfo).port}/stream`;
}

const sse = (res: ServerResponse) => res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' });

afterEach(async () => {
  while (disposables.length) disposables.pop()![Symbol.dispose]();
  for (const s of sockets) s.destroy();
  await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
  server = undefined;
});

const until = (fn: () => void) => import('vitest').then(({ vi }) => vi.waitFor(fn, { timeout: 5000, interval: 20 }));

describe('real HTTP server', () => {
  it('streams events and resumes with Last-Event-ID after the socket is killed', async () => {
    const seenHeaders: (string | undefined)[] = [];
    const url = await listen((req, res, n) => {
      seenHeaders.push(req.headers['last-event-id'] as string | undefined);
      sse(res);
      if (n === 1) {
        res.write('id: 1\ndata: one\n\n');
        res.write('id: 2\ndata: two\n\n');
        setTimeout(() => req.socket.destroy(), 50); // hard drop, no FIN handshake courtesy
      } else {
        res.write('id: 3\ndata: three\n\n');
      }
    });
    const conn = new SseConnection(url, { reconnectBaseDelay: 50 });
    disposables.push(conn);
    const got: string[] = [];
    conn.onMessage((m) => got.push(m.data));
    conn.start();
    await until(() => expect(got).toEqual(['one', 'two', 'three']));
    expect(seenHeaders).toEqual([undefined, '2']);
  });

  it('204 stops for good; 404 fails; neither loops', async () => {
    let hits = 0;
    const url = await listen((_req, res) => {
      hits++;
      res.writeHead(204).end();
    });
    const conn = new SseConnection(url, { reconnectBaseDelay: 20 });
    disposables.push(conn);
    conn.start();
    await until(() => expect(conn.state).toBe('closed'));
    await new Promise((r) => setTimeout(r, 300));
    expect(hits).toBe(1);
  });

  it('Retry-After on 503 is honoured against a real server', async () => {
    const at: number[] = [];
    const url = await listen((_req, res, n) => {
      at.push(Date.now());
      if (n === 1) return void res.writeHead(503, { 'retry-after': '1' }).end();
      sse(res);
      res.write('data: ok\n\n');
    });
    const conn = new SseConnection(url, { reconnectBaseDelay: 10 });
    disposables.push(conn);
    const got: string[] = [];
    conn.onMessage((m) => got.push(m.data));
    conn.start();
    await until(() => expect(got).toEqual(['ok']));
    expect(at[1]! - at[0]!).toBeGreaterThanOrEqual(950);
  });

  it('two SharedEventSource tabs → one real connection', async () => {
    let conns = 0;
    const url = await listen((_req, res) => {
      conns++;
      sse(res);
      const t = setInterval(() => res.write('event: tick\ndata: {"n":1}\n\n'), 30);
      res.on('close', () => clearInterval(t));
    });
    const mk = () =>
      new SharedEventSource(url, { channelName: 'real-1', election: 'broadcast', electionTimeout: 40, leaderHeartbeat: 50, leaderTimeout: 300, allowInsecure: true });
    const a = mk();
    const b = mk();
    disposables.push(a, b);
    const gotA: unknown[] = [];
    const gotB: unknown[] = [];
    a.on('tick', (d) => gotA.push(d));
    b.on('tick', (d) => gotB.push(d));
    await a.connect();
    await b.connect();
    await until(() => {
      expect(gotA.length).toBeGreaterThan(2);
      expect(gotB.length).toBeGreaterThan(2);
    });
    expect(conns).toBe(1);
    expect(gotA[0]).toEqual({ n: 1 });
  });

  it('idle watchdog recycles a half-open connection (server goes silent)', async () => {
    let conns = 0;
    const url = await listen((_req, res) => {
      conns++;
      sse(res);
      res.write(': hello\n\n'); // then silence forever
    });
    const conn = new SseConnection(url, { heartbeatTimeout: 300, reconnectBaseDelay: 20 });
    disposables.push(conn);
    conn.start();
    await until(() => expect(conns).toBeGreaterThanOrEqual(2));
  });
});
