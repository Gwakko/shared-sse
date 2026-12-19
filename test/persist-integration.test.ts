import { describe, it, expect, afterEach, vi } from 'vitest';
import { SharedEventSource } from '../src/SharedEventSource';
import { cookieStorage, memoryStorage, webStorage, type StorageProvider } from '../src/storage';
import type { SharedEventSourceOptions } from '../src/types';
import { scriptedFetch, sseResponse, type FetchStep } from './helpers';

const URL_ = 'https://api.example.com/stream';
const open: SharedEventSource<any>[] = [];
let n = 0;
const until = (fn: () => void) => vi.waitFor(fn, { timeout: 3000, interval: 10 });

function tab(steps: FetchStep[], opts: SharedEventSourceOptions = {}, channel = `ps${++n}`) {
  const f = scriptedFetch(steps);
  const sse = new SharedEventSource(URL_, {
    fetch: f.fn, channelName: channel, election: 'broadcast', electionTimeout: 20, leaderPingTimeout: 40, reconnectBaseDelay: 20, ...opts,
  });
  open.push(sse);
  return { sse, f };
}
afterEach(() => { while (open.length) open.pop()![Symbol.dispose](); });

/** Run one "page life": connect, receive events, then die (as on reload). */
async function firstPageLoad(storage: StorageProvider, opts: SharedEventSourceOptions = {}) {
  const s = sseResponse();
  const { sse } = tab([s], { storage, persist: { interval: 20, ...opts.persist }, ...opts });
  await sse.connect();
  await until(() => expect(sse.connected).toBe(true));
  s.push('event: m\nid: 41\ndata: 1\n\nevent: m\nid: 42\ndata: 2\n\n');
  await until(() => expect(sse.lastEventId).toBe('42'));
  return sse;
}

describe('persistence — resume across a page reload', () => {
  it('a reloaded page resumes from the stored Last-Event-ID (sessionStorage-like provider)', async () => {
    const storage = memoryStorage();
    const first = await firstPageLoad(storage);
    first.disconnect(); // pagehide → dispose → flush

    const { sse, f } = tab([sseResponse()], { storage });
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(f.calls[0]!.headers.get('last-event-id')).toBe('42');
    expect(sse.lastEventId).toBe('42');
  });

  it('works through every built-in provider (web / cookie)', async () => {
    const area = new Map<string, string>();
    const fake = { getItem: (k: string) => area.get(k) ?? null, setItem: (k: string, v: string) => void area.set(k, v), removeItem: (k: string) => void area.delete(k) } as unknown as Storage;
    const jar = new Map<string, string>();
    const cookieJar = {
      get cookie() { return [...jar].map(([k, v]) => `${k}=${v}`).join('; '); },
      set cookie(raw: string) { const [p, ...a] = raw.split('; '); const i = p!.indexOf('='); a.includes('Max-Age=0') ? jar.delete(p!.slice(0, i)) : jar.set(p!.slice(0, i), p!.slice(i + 1)); },
    };
    for (const storage of [webStorage('session', fake), cookieStorage({ jar: cookieJar })]) {
      const first = await firstPageLoad(storage);
      first.disconnect();
      const { sse, f } = tab([sseResponse()], { storage });
      await sse.connect();
      await until(() => expect(f.calls).toHaveLength(1));
      expect(f.calls[0]!.headers.get('last-event-id')).toBe('42');
      sse.disconnect();
    }
  });

  it('without `storage` nothing is persisted or resumed', async () => {
    const first = await firstPageLoad(memoryStorage(), { storage: undefined as never });
    first.disconnect();
    const { sse, f } = tab([sseResponse()]);
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(f.calls[0]!.headers.has('last-event-id')).toBe(false);
  });

  it('a cursor older than maxAge is ignored (server buffers are bounded)', async () => {
    const storage = memoryStorage();
    const first = await firstPageLoad(storage, { persist: { maxAge: 150 } });
    first.disconnect();
    await new Promise((r) => setTimeout(r, 250));
    const { sse, f } = tab([sseResponse()], { storage, persist: { maxAge: 150 } });
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(f.calls[0]!.headers.has('last-event-id')).toBe(false);
  });

  it('scope isolates users: another login never resumes someone else\'s cursor', async () => {
    const storage = memoryStorage();
    const first = await firstPageLoad(storage, { persist: { scope: 'alice' } });
    first.disconnect();
    const { sse, f } = tab([sseResponse()], { storage, persist: { scope: 'bob' } });
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(f.calls[0]!.headers.has('last-event-id')).toBe(false);
  });

  it('deauthenticate() wipes the stored cursor and token (logout ≠ resume as next user)', async () => {
    const storage = memoryStorage();
    const first = await firstPageLoad(storage, { persist: { token: true } });
    first.authenticate('tok');
    first.deauthenticate();
    first.disconnect();
    const { sse, f } = tab([sseResponse()], { storage, persist: { token: true }, auth: () => 'fresh' });
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(f.calls[0]!.headers.has('last-event-id')).toBe(false);
    expect(f.calls[0]!.headers.get('authorization')).toBe('Bearer fresh');
    expect(storage.size).toBe(0);
  });

  it('a live value beats a stored one (follower learns the group\'s cursor)', async () => {
    const storage = memoryStorage();
    const stale = await firstPageLoad(storage);
    stale.disconnect(); // stored: 42
    const ch = `live${++n}`;
    const s = sseResponse();
    const leader = tab([s], {}, ch).sse; // no storage
    await leader.connect();
    await until(() => expect(leader.connected).toBe(true));
    s.push('id: 100\ndata: x\n\n');
    await until(() => expect(leader.lastEventId).toBe('100'));
    const late = tab([sseResponse()], { storage }, ch).sse;
    await late.connect();
    await until(() => expect(late.lastEventId).toBe('100'));
  });
});

describe('persistence — token is strictly opt-in', () => {
  it('authenticate() is NOT written to storage by default', async () => {
    const storage = memoryStorage();
    const { sse } = tab([sseResponse()], { storage });
    await sse.connect();
    sse.authenticate('secret-token');
    await new Promise((r) => setTimeout(r, 80));
    sse.disconnect();
    expect(storage.size).toBe(0); // not even a cursor: no events were received
    // nothing token-like anywhere:
    const seen: string[] = [];
    const spy: StorageProvider = { get: () => null, set: (k, v) => void seen.push(k + v), remove: () => {} };
    const t2 = tab([sseResponse()], { storage: spy }).sse;
    await t2.connect();
    t2.authenticate('secret-token');
    await new Promise((r) => setTimeout(r, 80));
    expect(seen.join()).not.toContain('secret-token');
  });

  it('persist.token:true restores the token after reload', async () => {
    const storage = memoryStorage();
    const a = tab([sseResponse()], { storage, persist: { token: true } }).sse;
    await a.connect();
    a.authenticate('keep-me');
    a.disconnect();
    const { sse, f } = tab([sseResponse()], { storage, persist: { token: true } });
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(f.calls[0]!.headers.get('authorization')).toBe('Bearer keep-me');
    expect(sse.isAuthenticated).toBe(true);
  });
});

describe('persistence — a bad provider can never hurt the stream', () => {
  it('throwing provider: stream still connects and delivers', async () => {
    const boom = (): never => { throw new Error('provider exploded'); };
    const s = sseResponse();
    const { sse, f } = tab([s], { storage: { get: boom, set: boom, remove: boom }, persist: { interval: 10 } });
    const got: unknown[] = [];
    sse.on('m', (d) => got.push(d));
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    s.push('event: m\nid: 1\ndata: 7\n\n');
    await until(() => expect(got).toEqual([7]));
    expect(f.calls).toHaveLength(1);
  });

  it('a hanging async provider delays connect by at most ~1 s, then connects without it', async () => {
    const hang: StorageProvider = { get: () => new Promise(() => {}), set: () => {}, remove: () => {} };
    const { sse, f } = tab([sseResponse()], { storage: hang });
    const t0 = Date.now();
    await sse.connect();
    const dt = Date.now() - t0;
    expect(dt).toBeGreaterThanOrEqual(900);
    expect(dt).toBeLessThan(1700);
    await until(() => expect(f.calls).toHaveLength(1));
    expect(f.calls[0]!.headers.has('last-event-id')).toBe(false);
  });

  it('tampered stored cursor with CRLF cannot inject a header', async () => {
    const storage = memoryStorage();
    const first = await firstPageLoad(storage);
    first.disconnect();
    // corrupt it through the provider API (a hostile script on the page could)
    const probe: string[] = [];
    const wrapped: StorageProvider = {
      get: (k) => (probe.push(k), JSON.stringify({ v: 1, d: '1\r\nX-Evil: yes', t: Date.now() })),
      set: () => {}, remove: () => {},
    };
    const { sse, f } = tab([sseResponse()], { storage: wrapped });
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(f.calls[0]!.headers.has('x-evil')).toBe(false);
    expect(f.calls[0]!.headers.has('last-event-id')).toBe(false);
  });
});

describe('persistence — pause() (opt-in)', () => {
  it('a reload stays on hold with persist.paused, until resume()', async () => {
    const storage = memoryStorage();
    const s1 = sseResponse();
    const first = tab([s1], { storage, persist: { paused: true } }).sse;
    await first.connect();
    await until(() => expect(first.connected).toBe(true));
    first.pause();
    await until(() => expect(first.state).toBe('paused'));
    first.disconnect(); // reload

    const second = tab([sseResponse(), sseResponse()], { storage, persist: { paused: true } });
    await second.sse.connect();
    await until(() => expect(second.sse.state).toBe('paused'));
    expect(second.sse.paused).toBe(true);
    await new Promise((r) => setTimeout(r, 100));
    expect(second.f.calls).toHaveLength(0); // never opened the stream

    second.sse.resume();
    await until(() => expect(second.sse.connected).toBe(true));
    second.sse[Symbol.dispose]();

    const third = tab([sseResponse()], { storage, persist: { paused: true } }); // the hold was cleared
    await third.sse.connect();
    await until(() => expect(third.sse.connected).toBe(true));
    expect(third.sse.paused).toBe(false);
  });

  it('is off by default: a reload comes back live', async () => {
    const storage = memoryStorage();
    const first = tab([sseResponse()], { storage }).sse;
    await first.connect();
    first.pause();
    first.disconnect();
    const second = tab([sseResponse()], { storage });
    await second.sse.connect();
    await until(() => expect(second.sse.connected).toBe(true));
  });
});
