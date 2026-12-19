import { describe, it, expect, afterEach, vi } from 'vitest';
import { SharedEventSource } from '../src/SharedEventSource';
import { createWorkerHost } from '../src/worker/host';
import type { SharedEventSourceOptions } from '../src/types';
import type { PageVisibility } from '../src/types';
import { scriptedFetch, sseResponse, type FetchStep } from './helpers';

const URL_ = 'https://api.example.com/stream';
const until = (fn: () => void) => vi.waitFor(fn, { timeout: 3000, interval: 10 });
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
let n = 0;

class FakeVisibility implements PageVisibility {
  private fns = new Set<() => void>();
  constructor(public hidden = false) {}
  onChange(fn: () => void) {
    this.fns.add(fn);
    return () => this.fns.delete(fn);
  }
  set(hidden: boolean) {
    this.hidden = hidden;
    this.fns.forEach((f) => f());
  }
}

const open: SharedEventSource<any>[] = [];
const hosts: ReturnType<typeof createWorkerHost>[] = [];

/** An in-process SharedWorker: each `new` connects a fresh MessagePort pair to the same host. */
function fakeWorkerFactory(host: ReturnType<typeof createWorkerHost>) {
  return () => {
    const ch = new MessageChannel();
    host.connect(ch.port2 as any);
    return { port: ch.port1 as any, onerror: null };
  };
}

function setup(steps: FetchStep[], hostOpts: { callTimeoutMs?: number; pingIntervalMs?: number; deadAfterMs?: number } = {}) {
  const f = scriptedFetch(steps);
  const host = createWorkerHost({ fetch: f.fn, ...hostOpts });
  hosts.push(host);
  const channel = `w${++n}`;
  const mkWorker = fakeWorkerFactory(host);
  const tab = (opts: SharedEventSourceOptions = {}) => {
    const sse = new SharedEventSource(URL_, { channelName: channel, worker: mkWorker(), reconnectBaseDelay: 20, ...opts });
    open.push(sse);
    return sse;
  };
  return { f, host, tab, mkWorker, channel };
}

afterEach(() => {
  while (open.length) open.pop()![Symbol.dispose]();
  while (hosts.length) hosts.pop()!.dispose();
});

describe('SharedWorker transport', () => {
  it('three tabs share ONE connection owned by the worker; nobody leads among the tabs', async () => {
    const s = sseResponse();
    const { f, tab } = setup([s]);
    const tabs = [tab(), tab(), tab()];
    const leaders: boolean[] = [];
    tabs[0]!.onLeaderChange((l) => leaders.push(l));
    await Promise.all(tabs.map((t) => t.connect()));
    await until(() => tabs.forEach((t) => expect(t.state).toBe('connected')));
    expect(f.calls).toHaveLength(1);
    expect(tabs.map((t) => t.tabRole)).toEqual(['follower', 'follower', 'follower']);
    expect(leaders).toEqual([]);

    const got: unknown[][] = [[], [], []];
    tabs.forEach((t, i) => t.on('m', (d) => got[i]!.push(d)));
    s.push('event: m\nid: 1\ndata: 5\n\n');
    await until(() => got.forEach((g) => expect(g).toEqual([5])));
    expect(tabs.every((t) => t.lastEventId === '1')).toBe(true);
  });

  it('closing any tab — even the first — does not interrupt the stream (no handover, no reconnect)', async () => {
    const s = sseResponse();
    const { f, tab } = setup([s, sseResponse()]);
    const a = tab();
    await a.connect();
    const b = tab();
    await b.connect();
    await until(() => expect(b.connected).toBe(true));
    const got: unknown[] = [];
    b.on('m', (d) => got.push(d));
    a.disconnect();
    s.push('event: m\nid: 1\ndata: 1\n\n');
    await until(() => expect(got).toEqual([1]));
    expect(f.calls).toHaveLength(1);
  });

  it('the stream closes when the LAST tab leaves, and a later tab starts a fresh one', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const { f, tab } = setup([s1, s2]);
    const a = tab();
    await a.connect();
    await until(() => expect(a.connected).toBe(true));
    a.disconnect();
    await until(() => expect(s1.cancelled).toBe(true));
    const b = tab();
    await b.connect();
    await until(() => expect(f.calls).toHaveLength(2));
  });

  it('auth() runs in the TAB (the worker asks it), including the refresh retry after a 401', async () => {
    const f401 = [{ status: 401 }, sseResponse()] as unknown as FetchStep[];
    const { f, tab } = setup(f401);
    const calls: boolean[] = [];
    const a = tab({ auth: ({ refresh }) => (calls.push(refresh), refresh ? 'fresh' : 'stale') });
    await a.connect();
    await until(() => expect(f.calls.length).toBeGreaterThanOrEqual(2));
    expect(calls).toEqual([false, true]);
    expect(f.calls[0]!.headers.get('authorization')).toBe('Bearer stale');
    expect(f.calls[1]!.headers.get('authorization')).toBe('Bearer fresh');
  });

  it('a static headers option and a throwing auth() are handled', async () => {
    const { f, tab } = setup([sseResponse()]);
    tab({ headers: { 'X-Tenant': 't1' } });
    const a = open[open.length - 1]!;
    await a.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(f.calls[0]!.headers.get('x-tenant')).toBe('t1');

    const bad = setup([sseResponse()]);
    const t = bad.tab({ auth: () => { throw new Error('no session'); }, reconnectMaxRetries: 0 });
    const errs: string[] = [];
    t.onError((e) => errs.push(e.message));
    await t.connect();
    await until(() => expect(t.state).toBe('failed'));
    expect(errs.join()).toContain('no session');
    expect(bad.f.calls).toHaveLength(0);
  });

  it('a silent (dead) tab is skipped: another tab answers the credential call', async () => {
    const { f, tab, mkWorker } = setup([sseResponse(), sseResponse()], { callTimeoutMs: 400 });
    // A "tab" whose port never answers (crashed): it registered first.
    const dead = mkWorker();
    dead.port.postMessage({ t: 'init', tabId: 'dead', key: 'creds-1', url: URL_, opts: {}, topics: false, hasAuth: true, hasHeaders: false });
    const live = tab({ auth: () => 'ok-token', channelName: 'creds-1' });
    await live.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(f.calls[0]!.headers.get('authorization')).toBe('Bearer ok-token');
    // The dead tab was forgotten: the next credential call does not wait for it again.
    await until(() => expect(live.connected).toBe(true));
    const t0 = Date.now();
    live.reconnect();
    await until(() => expect(f.calls).toHaveLength(2));
    expect(Date.now() - t0).toBeLessThan(250);
  });

  it('authenticate()/deauthenticate() and reconnect() from a tab control the worker\'s stream', async () => {
    const s1 = sseResponse();
    const { f, tab } = setup([s1, sseResponse(), sseResponse()]);
    const a = tab({ auth: () => 'initial' });
    await a.connect();
    await until(() => expect(a.connected).toBe(true));
    a.deauthenticate();
    await until(() => expect(a.state).toBe('closed'));
    a.authenticate('rotated');
    await until(() => expect(f.calls).toHaveLength(2));
    expect(f.calls[1]!.headers.get('authorization')).toBe('Bearer rotated');
    await until(() => expect(a.connected).toBe(true));
    a.reconnect();
    await until(() => expect(f.calls).toHaveLength(3));
  });

  it('topics: the worker asks for the union of the tabs\' topics', async () => {
    const { f, tab } = setup([sseResponse(), sseResponse()]);
    const a = tab({ topics: ['x'] });
    const b = tab({ topics: ['y'] });
    await a.connect();
    await b.connect();
    await until(() => expect(f.calls.length).toBeGreaterThanOrEqual(1));
    await until(() => expect(new URL(f.calls[f.calls.length - 1]!.url).searchParams.get('topics')).toBe('x,y'));
  });

  it('options the worker cannot honour are rejected up front; a missing SharedWorker falls back to election', async () => {
    const { mkWorker } = setup([sseResponse()]);
    const w = mkWorker();
    expect(() => new SharedEventSource(URL_, { worker: w, parse: () => 1 })).toThrow(/worker/);
    expect(() => new SharedEventSource(URL_, { worker: w, fetch: (() => {}) as any })).toThrow(/fetch/);

    // No SharedWorker global and only a URL → ordinary election (works, becomes leader).
    const f = scriptedFetch([sseResponse()]);
    const sse = new SharedEventSource(URL_, { worker: '/worker.js', fetch: f.fn, channelName: `fb${++n}`, election: 'broadcast', electionTimeout: 20 });
    open.push(sse);
    await sse.connect();
    await until(() => expect(sse.tabRole).toBe('leader'));
    await until(() => expect(f.calls).toHaveLength(1));
  });

  it('connect() reports an error (but does not hang) when the worker never answers', async () => {
    const silent = { port: Object.assign(new MessageChannel().port1 as any, {}), onerror: null };
    const sse = new SharedEventSource(URL_, { worker: silent, channelName: `silent${++n}` });
    open.push(sse);
    const errs: string[] = [];
    sse.onError((e) => errs.push(e.code));
    const t0 = Date.now();
    await sse.connect();
    expect(Date.now() - t0).toBeGreaterThanOrEqual(2500);
    expect(errs).toContain('timeout');
  }, 8000);

  describe('pauseWhenHidden (the worker pauses when ALL tabs are hidden)', () => {
    const o = { pauseWhenHidden: 40 };

    it('pauses only when every tab is hidden, and resumes from Last-Event-ID when one is visible again', async () => {
      const s1 = sseResponse();
      const { f, tab } = setup([s1, sseResponse()]);
      const va = new FakeVisibility(false);
      const vb = new FakeVisibility(false);
      const a = tab({ ...o, pageVisibility: va });
      const b = tab({ ...o, pageVisibility: vb });
      await a.connect();
      await b.connect();
      await until(() => expect(a.connected).toBe(true));
      s1.push('event: m\nid: 3\ndata: 1\n\n');
      await until(() => expect(b.lastEventId).toBe('3'));

      va.set(true); // one hidden, one visible → keep streaming
      await wait(350);
      expect(a.state).toBe('connected');
      expect(s1.cancelled).toBe(false);

      vb.set(true); // all hidden
      await until(() => expect(a.state).toBe('paused'));
      expect(b.state).toBe('paused');
      expect(s1.cancelled).toBe(true);

      va.set(false); // any tab visible → resume
      await until(() => expect(f.calls).toHaveLength(2));
      expect(f.calls[1]!.headers.get('last-event-id')).toBe('3');
      await until(() => expect(a.state).toBe('connected'));
    });

    it('a visible tab that closes leaves only hidden tabs → the worker pauses', async () => {
      const s1 = sseResponse();
      const { tab } = setup([s1]);
      const va = new FakeVisibility(true);
      const vb = new FakeVisibility(false);
      const a = tab({ ...o, pageVisibility: va });
      const b = tab({ ...o, pageVisibility: vb });
      await a.connect();
      await b.connect();
      await until(() => expect(a.connected).toBe(true));
      await wait(300);
      expect(a.state).toBe('connected'); // b is visible
      b.disconnect();
      await until(() => expect(a.state).toBe('paused'));
    });
  });

  it('history: the worker core keeps the backlog and hands it to tabs that open later', async () => {
    const s = sseResponse();
    const { tab } = setup([s]);
    const first = tab({ history: 2 });
    await first.connect();
    await until(() => expect(first.connected).toBe(true));
    s.push([1, 2, 3].map((i) => `event: p\nid: ${i}\ndata: ${i}\n\n`).join(''));
    await until(() => expect(first.lastEventId).toBe('3'));

    const late = tab({ history: 2 });
    const got: string[] = [];
    late.onAny((d, m) => got.push(`${d}${m.replayed ? 'R' : 'L'}`));
    await late.connect();
    await until(() => expect(got).toEqual(['2R', '3R']));
  });

  describe('dead tabs', () => {
    const live = { pingIntervalMs: 20, deadAfterMs: 120 };

    /** A tab port we can "freeze": while frozen, incoming messages are held back (like a frozen page). */
    function freezable(host: ReturnType<typeof createWorkerHost>) {
      const ch = new MessageChannel();
      host.connect(ch.port2 as any);
      const held: { data: unknown }[] = [];
      let frozen = false;
      let handler: ((e: { data: unknown }) => void) | null = null;
      ch.port1.onmessage = (e) => (frozen ? held.push(e) : handler?.(e));
      const port = {
        postMessage: (m: unknown) => ch.port1.postMessage(m),
        start() {},
        close: () => ch.port1.close(),
        get onmessage() {
          return handler;
        },
        set onmessage(fn: ((e: { data: unknown }) => void) | null) {
          handler = fn;
        },
      };
      return {
        worker: { port: port as any, onerror: null },
        freeze: () => (frozen = true),
        thaw: () => {
          frozen = false;
          while (held.length) handler?.(held.shift()!);
        },
      };
    }

    it('a tab that goes silent is dropped; a stream with no live tab left is closed', async () => {
      const s1 = sseResponse();
      const { host, mkWorker } = setup([s1], live);
      const dead = mkWorker();
      dead.port.postMessage({ t: 'init', tabId: 'ghost', key: 'dead-1', url: URL_, opts: {}, topics: false, hasAuth: false, hasHeaders: false });
      await until(() => expect(host.stats()).toEqual({ groups: 1, tabs: 1 }));
      await until(() => expect(host.stats()).toEqual({ groups: 0, tabs: 0 }));
      await until(() => expect(s1.cancelled).toBe(true));
    });

    it('live tabs answer pings and are never dropped, even across many rounds', async () => {
      const s = sseResponse();
      const { host, tab } = setup([s], live);
      const a = tab();
      await a.connect();
      await until(() => expect(a.connected).toBe(true));
      await wait(500); // ~4× deadAfterMs
      expect(host.stats()).toEqual({ groups: 1, tabs: 1 });
      expect(a.connected).toBe(true);
    });

    it('a frozen tab is dropped, then rejoins by itself when it wakes up (reinit)', async () => {
      const s1 = sseResponse();
      const s2 = sseResponse();
      const { f, host } = setup([s1, s2], live);
      const fz = freezable(host);
      const a = new SharedEventSource(URL_, { channelName: `frz${++n}`, worker: fz.worker, reconnectBaseDelay: 20 });
      open.push(a);
      await a.connect();
      await until(() => expect(a.connected).toBe(true));
      s1.push('event: m\nid: 7\ndata: 1\n\n');
      await until(() => expect(a.lastEventId).toBe('7'));

      fz.freeze();
      await until(() => expect(host.stats()).toEqual({ groups: 0, tabs: 0 })); // presumed dead, stream closed
      await until(() => expect(s1.cancelled).toBe(true));

      fz.thaw(); // the queued ping reaches the tab → pong → reinit → fresh init
      await until(() => expect(host.stats()).toEqual({ groups: 1, tabs: 1 }));
      await until(() => expect(f.calls).toHaveLength(2));
      expect(f.calls[1]!.headers.get('last-event-id')).toBe('7'); // resumes where it was
      await until(() => expect(a.connected).toBe(true));
    });
  });
});

describe('SharedWorker transport — dead worker (Safari)', () => {
  it('re-creates a worker that went silent and rejoins, then the stream flows', async () => {
    const s = sseResponse();
    const f = scriptedFetch([s]);
    const host = createWorkerHost({ fetch: f.fn });
    hosts.push(host);
    const mk = fakeWorkerFactory(host);
    let spawned = 0;
    vi.stubGlobal('SharedWorker', function () {
      spawned++;
      // the first worker is "terminated by the browser": nobody ever answers on its port
      return spawned === 1 ? { port: new MessageChannel().port1, onerror: null } : mk();
    });
    try {
      const sse = new SharedEventSource(URL_, { channelName: `w${++n}`, worker: '/worker.js', workerSilenceMs: 300, reconnectBaseDelay: 20 });
      open.push(sse);
      const got: unknown[] = [];
      sse.on('tick', (d) => got.push(d));
      void sse.connect();
      await vi.waitFor(() => expect(spawned).toBe(2), { timeout: 4000, interval: 20 });
      await until(() => expect(sse.connected).toBe(true));
      s.push('event: tick\nid: 1\ndata: 1\n\n');
      await until(() => expect(got).toEqual([1]));
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

describe('SharedWorker transport — pause() / resume()', () => {
  it('a tab can hold and release the worker-owned stream', async () => {
    const s1 = sseResponse();
    const { f, tab } = setup([s1, sseResponse()]);
    const a = tab();
    const b = tab();
    await Promise.all([a.connect(), b.connect()]);
    await until(() => expect(b.connected).toBe(true));
    a.pause();
    await until(() => expect(b.state).toBe('paused'));
    expect(s1.cancelled).toBe(true);
    expect(f.calls).toHaveLength(1);
    b.resume();
    await until(() => expect(a.connected).toBe(true));
    expect(f.calls).toHaveLength(2);
  });
});
