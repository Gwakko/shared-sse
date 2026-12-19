import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { SseConnection, parseRetryAfter } from '../src/SseConnection';
import { SseError } from '../src/errors';
import type { ConnectionState, SseMessage } from '../src/types';
import { scriptedFetch, sseResponse, statusResponse, tick } from './helpers';

const URL_ = 'https://api.example.com/stream';

function setup(steps: Parameters<typeof scriptedFetch>[0], opts: ConstructorParameters<typeof SseConnection>[1] = {}) {
  const f = scriptedFetch(steps);
  const conn = new SseConnection(URL_, { fetch: f.fn, ...opts });
  const states: ConnectionState[] = [];
  const messages: SseMessage[] = [];
  const errors: SseError[] = [];
  conn.onStateChange((s) => states.push(s));
  conn.onMessage((m) => messages.push(m));
  conn.onError((e) => errors.push(e));
  return { conn, f, states, messages, errors };
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.spyOn(Math, 'random').mockReturnValue(1); // jitter → full delay (deterministic)
});
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe('SseConnection — retryInfo', () => {
  it('exposes attempt/delay/nextAttemptAt while backing off, notifies, and clears when the attempt starts', async () => {
    const { conn, f } = setup([new Error('down'), new Error('down'), sseResponse()]);
    const seen: Array<{ attempt: number; delayMs: number; nextAttemptAt: number } | undefined> = [];
    conn.onRetry((i) => seen.push(i));
    const t0 = Date.now();
    conn.start();
    await tick();
    expect(conn.state).toBe('reconnecting');
    expect(conn.retryInfo).toMatchObject({ attempt: 1 });
    expect(conn.retryInfo!.delayMs).toBeGreaterThan(0);
    expect(conn.retryInfo!.nextAttemptAt).toBe(t0 + conn.retryInfo!.delayMs);

    await tick(conn.retryInfo!.delayMs); // backoff over → attempt 2 starts (info cleared), fails → attempt 2 info
    expect(f.calls.length).toBeGreaterThanOrEqual(2);
    expect(seen.map((s) => s?.attempt)).toEqual([1, undefined, 2]);
    await tick(conn.retryInfo!.delayMs);
    await tick();
    expect(conn.state).toBe('connected');
    expect(conn.retryInfo).toBeUndefined();
    conn[Symbol.dispose]();
  });
});

describe('SseConnection — happy path', () => {
  it('connects, sends SSE headers and delivers events', async () => {
    const s1 = sseResponse();
    const { conn, f, states, messages } = setup([s1]);
    conn.start();
    await tick();
    expect(states).toEqual(['connecting', 'connected']);
    expect(f.calls[0]!.headers.get('accept')).toBe('text/event-stream');
    // Only CORS-safelisted request headers by default (no preflight needed for a keyless same-origin-ish setup).
    expect([...f.calls[0]!.headers.keys()].sort()).toEqual(['accept']);
    expect(f.calls[0]!.headers.has('last-event-id')).toBe(false);

    s1.push('id: 1\nevent: a\ndata: {"x":1}\n\n');
    await tick();
    expect(messages).toEqual([{ event: 'a', data: '{"x":1}', id: '1' }]);
    expect(conn.lastEventId).toBe('1');
    conn[Symbol.dispose]();
  });

  it('decodes multi-byte UTF-8 split across chunks', async () => {
    const s1 = sseResponse();
    const { conn, messages } = setup([s1]);
    conn.start();
    await tick();
    const bytes = new TextEncoder().encode('data: héllo €\n\n');
    s1.pushBytes(bytes.slice(0, 8)); // cuts inside 'é'
    s1.pushBytes(bytes.slice(8));
    await tick();
    expect(messages[0]?.data).toBe('héllo €');
    conn[Symbol.dispose]();
  });

  it('resumes with Last-Event-ID after a clean server close', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const { conn, f } = setup([s1, s2]);
    conn.start();
    await tick();
    s1.push('id: 42\ndata: x\n\n');
    s1.close();
    await tick(1000); // base delay
    expect(f.calls).toHaveLength(2);
    expect(f.calls[1]!.headers.get('last-event-id')).toBe('42');
    conn[Symbol.dispose]();
  });

  it('a connection cut mid-event resumes from the last COMPLETE event id', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const { conn, f } = setup([s1, s2]);
    conn.start();
    await tick();
    s1.push('id: 1\ndata: a\n\nid: 2\ndata: half');
    s1.close();
    await tick(1000);
    expect(f.calls).toHaveLength(2);
    expect(f.calls[1]!.headers.get('last-event-id')).toBe('1');
    conn[Symbol.dispose]();
  });

  it('seeds Last-Event-ID from options (leader handover)', async () => {
    const { conn, f } = setup([sseResponse()], { lastEventId: '99' });
    conn.start();
    await tick();
    expect(f.calls[0]!.headers.get('last-event-id')).toBe('99');
    conn[Symbol.dispose]();
  });

  it('a throwing message handler does not kill the stream', async () => {
    const s1 = sseResponse();
    const { conn, messages } = setup([s1]);
    conn.onMessage(() => {
      throw new Error('handler bug');
    });
    conn.start();
    await tick();
    s1.push('data: 1\n\ndata: 2\n\n');
    await tick();
    expect(messages.map((m) => m.data)).toEqual(['1', '2']);
    conn[Symbol.dispose]();
  });
});

describe('SseConnection — reconnect policy (the "keeps hammering the server" bugs)', () => {
  it('backs off exponentially on repeated network errors', async () => {
    const { conn, f } = setup([new Error('down')], { reconnectBaseDelay: 1000, reconnectMaxRetries: 10 });
    conn.start();
    await tick();
    expect(f.calls).toHaveLength(1);
    await tick(999);
    expect(f.calls).toHaveLength(1);
    await tick(1); // 1000
    expect(f.calls).toHaveLength(2);
    await tick(2000);
    expect(f.calls).toHaveLength(3);
    await tick(4000);
    expect(f.calls).toHaveLength(4);
    await tick(8000);
    expect(f.calls).toHaveLength(5);
    conn[Symbol.dispose]();
  });

  it('caps the delay at reconnectMaxDelay', async () => {
    const { conn, f } = setup([new Error('down')], { reconnectBaseDelay: 1000, reconnectMaxDelay: 3000, reconnectMaxRetries: 10 });
    conn.start();
    await tick(1000 + 2000 + 3000 + 3000);
    // calls at t=0, 1000, 3000, 6000, 9000
    expect(f.calls.length).toBe(5);
    conn[Symbol.dispose]();
  });

  it('does NOT reset backoff for a server that accepts then closes immediately', async () => {
    // Every connection opens, sends nothing, closes after 100ms → uptime < minUptime.
    const mk = () => {
      const s = sseResponse();
      setTimeout(() => s.close(), 100);
      return s;
    };
    const f = scriptedFetch([]);
    let n = 0;
    const times: number[] = [];
    const fn = (async () => {
      times.push(Date.now());
      n++;
      return mk().response;
    }) as unknown as typeof fetch;
    const conn = new SseConnection(URL_, { fetch: fn, reconnectBaseDelay: 1000, reconnectMaxRetries: 10 });
    conn.start();
    await tick(20_000);
    // With a reset-on-connect bug there would be ~18 attempts (1 s each). With
    // growing backoff (1,2,4,8 s + 100 ms uptimes) there are ≤ 6.
    expect(n).toBeLessThanOrEqual(6);
    expect(n).toBeGreaterThanOrEqual(4);
    void f;
    conn[Symbol.dispose]();
  });

  it('resets backoff once a connection stays up for minUptime', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const { conn, f } = setup([new Error('x'), new Error('x'), s1, s2], { reconnectBaseDelay: 1000, minUptime: 5000, reconnectMaxRetries: 10 });
    conn.start();
    await tick(1000 + 2000); // 2 failures → 3rd call connects
    expect(f.calls).toHaveLength(3);
    await tick(6000); // stays up > minUptime
    s1.close();
    await tick(1000); // attempts reset → back to BASE delay, not 4 s
    expect(f.calls).toHaveLength(4);
    conn[Symbol.dispose]();
  });

  it('gives up after reconnectMaxRetries and reports failed, then reconnect() revives it', async () => {
    const ok = sseResponse();
    const { conn, f, states, errors } = setup([new Error('down'), new Error('down'), new Error('down'), ok], {
      reconnectBaseDelay: 100,
      reconnectMaxRetries: 2,
    });
    conn.start();
    await tick(10_000);
    expect(conn.state).toBe('failed');
    expect(f.calls).toHaveLength(3); // initial + 2 retries, then stop
    expect(errors.at(-1)?.code).toBe('retries-exhausted');
    await tick(60_000);
    expect(f.calls).toHaveLength(3); // truly stopped — no background hammering

    conn.reconnect();
    await tick();
    expect(conn.state).toBe('connected');
    expect(states.at(-1)).toBe('connected');
    conn[Symbol.dispose]();
  });

  it('honours Retry-After on 503 / 429', async () => {
    const { conn, f } = setup([statusResponse(503, { 'retry-after': '7' }), sseResponse()], { reconnectBaseDelay: 100 });
    conn.start();
    await tick(6999);
    expect(f.calls).toHaveLength(1);
    await tick(1);
    expect(f.calls).toHaveLength(2);
    conn[Symbol.dispose]();
  });

  it('honours the server `retry:` field as the new base delay', async () => {
    const s1 = sseResponse();
    const { conn, f } = setup([s1, sseResponse()], { reconnectBaseDelay: 1000, reconnectMaxDelay: 30_000 });
    conn.start();
    await tick();
    s1.push('retry: 5000\ndata: x\n\n');
    s1.close();
    await tick(4999);
    expect(f.calls).toHaveLength(1);
    await tick(1);
    expect(f.calls).toHaveLength(2);
    conn[Symbol.dispose]();
  });

  it('clamps a hostile `retry:` value', async () => {
    const s1 = sseResponse();
    const { conn, f } = setup([s1, sseResponse()], { reconnectBaseDelay: 1000, reconnectMaxDelay: 30_000 });
    conn.start();
    await tick();
    s1.push('retry: 99999999999\ndata: x\n\n');
    s1.close();
    await tick(30_000);
    expect(f.calls).toHaveLength(2); // not stuck for ~3 years
    conn[Symbol.dispose]();
  });

  it('reconnect:false → closed after a drop, no retry', async () => {
    const s1 = sseResponse();
    const { conn, f } = setup([s1], { reconnect: false });
    conn.start();
    await tick();
    s1.close();
    await tick(60_000);
    expect(f.calls).toHaveLength(1);
    expect(conn.state).toBe('closed');
    conn[Symbol.dispose]();
  });
});

describe('SseConnection — HTTP semantics', () => {
  it('204 stops without retrying (spec)', async () => {
    const { conn, f } = setup([statusResponse(204)]);
    conn.start();
    await tick(60_000);
    expect(f.calls).toHaveLength(1);
    expect(conn.state).toBe('closed');
    conn[Symbol.dispose]();
  });

  it.each([400, 404, 410])('%i is fatal — no retry loop', async (status) => {
    const { conn, f, errors } = setup([statusResponse(status)]);
    conn.start();
    await tick(60_000);
    expect(f.calls).toHaveLength(1);
    expect(conn.state).toBe('failed');
    expect(errors[0]).toMatchObject({ code: 'http', status });
    conn[Symbol.dispose]();
  });

  it.each([500, 502, 504, 429, 408])('%i is retried', async (status) => {
    const { conn, f } = setup([statusResponse(status), sseResponse()], { reconnectBaseDelay: 100 });
    conn.start();
    await tick(200);
    expect(f.calls).toHaveLength(2);
    expect(conn.state).toBe('connected');
    conn[Symbol.dispose]();
  });

  it('wrong content-type is fatal (e.g. proxy login page)', async () => {
    const html = new Response('<html/>', { status: 200, headers: { 'content-type': 'text/html' } });
    const { conn, f, errors } = setup([html]);
    conn.start();
    await tick(60_000);
    expect(f.calls).toHaveLength(1);
    expect(errors[0]?.code).toBe('content-type');
    conn[Symbol.dispose]();
  });

  it('accepts content-type with charset', async () => {
    const { conn } = setup([sseResponse({ headers: { 'content-type': 'text/event-stream; charset=utf-8' } })]);
    conn.start();
    await tick();
    expect(conn.state).toBe('connected');
    conn[Symbol.dispose]();
  });

  it('401 → asks the headers resolver to refresh once, then fails (no auth loop)', async () => {
    const resolver = vi.fn(async ({ refresh }: { refresh: boolean }) => ({ Authorization: refresh ? 'Bearer new' : 'Bearer old' }));
    const { conn, f, errors } = setup([statusResponse(401), statusResponse(401)], { headers: resolver, retryAuthOnce: true });
    conn.start();
    await tick(60_000);
    expect(f.calls).toHaveLength(2);
    expect(f.calls[0]!.headers.get('authorization')).toBe('Bearer old');
    expect(f.calls[1]!.headers.get('authorization')).toBe('Bearer new');
    expect(resolver.mock.calls.map((c) => c[0].refresh)).toEqual([false, true]);
    expect(conn.state).toBe('failed');
    expect(errors.at(-1)?.code).toBe('auth');
    conn[Symbol.dispose]();
  });

  it('401 then success after refresh keeps working', async () => {
    const { conn, f } = setup([statusResponse(401), sseResponse()], { headers: async () => ({}), retryAuthOnce: true });
    conn.start();
    await tick();
    expect(f.calls).toHaveLength(2);
    expect(conn.state).toBe('connected');
    conn[Symbol.dispose]();
  });

  it('403 without refresh support is fatal immediately', async () => {
    const { conn, f } = setup([statusResponse(403)]);
    conn.start();
    await tick(60_000);
    expect(f.calls).toHaveLength(1);
    expect(conn.state).toBe('failed');
    conn[Symbol.dispose]();
  });

  it('headers resolver failure is fatal auth error (no connection without credentials)', async () => {
    const { conn, f, errors } = setup([sseResponse()], {
      headers: async () => {
        throw new SseError('auth', 'no token');
      },
    });
    conn.start();
    await tick();
    expect(f.calls).toHaveLength(0);
    expect(conn.state).toBe('failed');
    expect(errors[0]?.code).toBe('auth');
    conn[Symbol.dispose]();
  });
});

describe('SseConnection — dead-connection detection', () => {
  it('recycles a silent connection after heartbeatTimeout', async () => {
    const s1 = sseResponse(); // never sends anything
    const s2 = sseResponse();
    const { conn, f, errors } = setup([s1, s2], { heartbeatTimeout: 4000, reconnectBaseDelay: 100 });
    conn.start();
    await tick();
    await tick(5000 + 500);
    expect(f.calls).toHaveLength(2);
    expect(errors.some((e) => e.code === 'timeout')).toBe(true);
    expect(s1.cancelled).toBe(true);
    conn[Symbol.dispose]();
  });

  it('keep-alive comments count as activity', async () => {
    const s1 = sseResponse();
    const { conn, f } = setup([s1], { heartbeatTimeout: 4000 });
    conn.start();
    await tick();
    for (let i = 0; i < 6; i++) {
      await tick(2000);
      s1.push(': ka\n\n');
    }
    expect(f.calls).toHaveLength(1);
    expect(conn.state).toBe('connected');
    conn[Symbol.dispose]();
  });

  it('heartbeatTimeout:0 disables the watchdog', async () => {
    const { conn, f } = setup([sseResponse()], { heartbeatTimeout: 0 });
    conn.start();
    await tick(10 * 60_000);
    expect(f.calls).toHaveLength(1);
    conn[Symbol.dispose]();
  });

  it('an oversized event is fatal, not a reconnect loop', async () => {
    const s1 = sseResponse();
    const { conn, f, errors } = setup([s1], { maxEventSize: 100 });
    conn.start();
    await tick();
    s1.push('data: ' + 'x'.repeat(500));
    await tick(60_000);
    expect(f.calls).toHaveLength(1);
    expect(errors.at(-1)?.code).toBe('protocol');
    expect(conn.state).toBe('failed');
    conn[Symbol.dispose]();
  });
});

describe('SseConnection — control & races', () => {
  it('start() twice does not open two connections', async () => {
    const { conn, f } = setup([sseResponse()]);
    conn.start();
    conn.start();
    await tick();
    expect(f.calls).toHaveLength(1);
    conn[Symbol.dispose]();
  });

  it('reconnect() during backoff opens exactly one new connection', async () => {
    const { conn, f } = setup([new Error('x'), sseResponse()], { reconnectBaseDelay: 5000 });
    conn.start();
    await tick();
    expect(conn.state).toBe('reconnecting');
    conn.reconnect();
    conn.reconnect();
    await tick(20_000);
    expect(f.calls).toHaveLength(2);
    expect(conn.state).toBe('connected');
    conn[Symbol.dispose]();
  });

  it('reconnect() while connected closes the old stream', async () => {
    const s1 = sseResponse();
    const { conn, f } = setup([s1, sseResponse()]);
    conn.start();
    await tick();
    conn.reconnect();
    await tick();
    expect(s1.cancelled).toBe(true);
    expect(f.calls).toHaveLength(2);
    conn[Symbol.dispose]();
  });

  it('stop() aborts the stream, goes closed and never reconnects', async () => {
    const s1 = sseResponse();
    const { conn, f } = setup([s1]);
    conn.start();
    await tick();
    conn.stop();
    await tick(60_000);
    expect(conn.state).toBe('closed');
    expect(s1.cancelled).toBe(true);
    expect(f.calls).toHaveLength(1);
    conn[Symbol.dispose]();
  });

  it('events from a superseded connection are ignored', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const { conn, messages } = setup([s1, s2]);
    conn.start();
    await tick();
    conn.reconnect();
    await tick();
    s1.push('data: stale\n\n');
    s2.push('data: fresh\n\n');
    await tick();
    expect(messages.map((m) => m.data)).toEqual(['fresh']);
    conn[Symbol.dispose]();
  });

  it('dispose() stops everything and is idempotent', async () => {
    const { conn, f } = setup([new Error('x')], { reconnectBaseDelay: 100 });
    conn.start();
    await tick();
    conn[Symbol.dispose]();
    conn[Symbol.dispose]();
    await tick(60_000);
    expect(f.calls).toHaveLength(1);
  });
});

describe('SseConnection — offline handling', () => {
  function stubBrowser(onLine: boolean) {
    const win = new EventTarget();
    vi.stubGlobal('window', win);
    const nav = { onLine };
    vi.stubGlobal('navigator', nav);
    return { win, nav };
  }

  it('does not burn retries while offline and resumes on the online event', async () => {
    const { win, nav } = stubBrowser(false);
    const { conn, f, states } = setup([sseResponse()], { reconnectMaxRetries: 1 });
    conn.start();
    await tick(120_000);
    expect(f.calls).toHaveLength(0);
    expect(states).toContain('offline');

    nav.onLine = true;
    win.dispatchEvent(new Event('online'));
    await tick();
    expect(f.calls).toHaveLength(1);
    expect(conn.state).toBe('connected');
    conn[Symbol.dispose]();
  });

  it('a failed connection revives itself when the browser comes back online', async () => {
    const { win } = stubBrowser(true);
    const { conn, f } = setup([new Error('x'), new Error('x'), sseResponse()], { reconnectBaseDelay: 10, reconnectMaxRetries: 1 });
    conn.start();
    await tick(1000);
    expect(conn.state).toBe('failed');
    win.dispatchEvent(new Event('online'));
    await tick();
    expect(conn.state).toBe('connected');
    expect(f.calls).toHaveLength(3);
    conn[Symbol.dispose]();
  });
});

describe('parseRetryAfter', () => {
  it('parses seconds and dates, clamps, rejects junk', () => {
    expect(parseRetryAfter('5')).toBe(5000);
    expect(parseRetryAfter('0')).toBe(0);
    expect(parseRetryAfter('999999')).toBe(300_000);
    expect(parseRetryAfter('nope')).toBeUndefined();
    expect(parseRetryAfter(null)).toBeUndefined();
    const date = new Date(Date.now() + 10_000).toUTCString();
    const ms = parseRetryAfter(date)!;
    expect(ms).toBeGreaterThan(8000);
    expect(ms).toBeLessThanOrEqual(10_000);
    expect(parseRetryAfter(new Date(Date.now() - 10_000).toUTCString())).toBe(0);
  });
});
