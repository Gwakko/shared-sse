import { describe, it, expect, afterEach, vi } from 'vitest';
import { SharedEventSource } from '../src/SharedEventSource';
import type { SharedEventSourceOptions } from '../src/types';
import { scriptedFetch, sseResponse, statusResponse, type FetchStep } from './helpers';

const URL_ = 'https://api.example.com/stream';
const open: SharedEventSource<any>[] = [];
let n = 0;

/** Each test gets its own channel so parallel files/tests never elect together. */
function tab<T extends Record<string, unknown> = Record<string, unknown>>(
  steps: FetchStep[] | ReturnType<typeof scriptedFetch>,
  opts: SharedEventSourceOptions<T> = {},
  channel = `t${++n}`,
) {
  const f = Array.isArray(steps) ? scriptedFetch(steps) : steps;
  const sse = new SharedEventSource<T>(URL_, {
    fetch: f.fn,
    channelName: channel,
    election: 'broadcast',
    electionTimeout: 30,
    leaderHeartbeat: 50,
    leaderTimeout: 200,
    leaderPingTimeout: 60,
    reconnectBaseDelay: 20,
    ...opts,
  });
  open.push(sse);
  return { sse, f };
}

const until = (fn: () => void) => vi.waitFor(fn, { timeout: 2000, interval: 10 });

afterEach(() => {
  while (open.length) open.pop()![Symbol.dispose]();
});

describe('SharedEventSource — sharing', () => {
  it('opens ONE connection for many tabs and fans events out to all', async () => {
    const s = sseResponse();
    const f = scriptedFetch([s]);
    const ch = 'share-1';
    const a = tab(f, {}, ch).sse;
    await a.connect(); // a wins the election
    const b = tab(f, {}, ch).sse;
    const c = tab(f, {}, ch).sse;
    await Promise.all([b.connect(), c.connect()]);

    expect(a.tabRole).toBe('leader');
    expect(b.tabRole).toBe('follower');
    expect(c.tabRole).toBe('follower');

    const got: Record<string, unknown[]> = { a: [], b: [], c: [] };
    a.on('order', (d) => got.a!.push(d));
    b.on('order', (d) => got.b!.push(d));
    c.on('order', (d) => got.c!.push(d));

    await until(() => expect(a.state).toBe('connected'));
    s.push('event: order\nid: 1\ndata: {"id":"A1"}\n\n');
    await until(() => {
      expect(got.a).toEqual([{ id: 'A1' }]);
      expect(got.b).toEqual([{ id: 'A1' }]);
      expect(got.c).toEqual([{ id: 'A1' }]);
    });
    expect(f.mock).toHaveBeenCalledTimes(1);
  });

  it('passes event meta and supports onAny / once / off', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    await sse.connect();
    const metas: unknown[] = [];
    const any: string[] = [];
    const once = vi.fn();
    sse.on('x', (_d, m) => metas.push(m));
    sse.onAny((_d, m) => any.push(m.event));
    sse.once('x', once);
    await until(() => expect(sse.connected).toBe(true));
    s.push('event: x\nid: 5\ndata: 1\n\nevent: x\nid: 6\ndata: 2\n\nevent: y\ndata: 3\n\n');
    await until(() => expect(any).toEqual(['x', 'x', 'y']));
    expect(once).toHaveBeenCalledTimes(1);
    expect(metas[0]).toMatchObject({ event: 'x', id: '5' });
    expect(sse.lastEventId).toBe('6');
  });

  it('parses JSON by default, falls back to text, honours parse modes', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    await sse.connect();
    const out: unknown[] = [];
    sse.onAny((d) => out.push(d));
    await until(() => expect(sse.connected).toBe(true));
    s.push('data: {"a":1}\n\ndata: plain text\n\ndata: 42\n\n');
    await until(() => expect(out).toEqual([{ a: 1 }, 'plain text', 42]));

    const s2 = sseResponse();
    const t2 = tab([s2], { parse: 'text' }).sse;
    await t2.connect();
    const out2: unknown[] = [];
    t2.onAny((d) => out2.push(d));
    await until(() => expect(t2.connected).toBe(true));
    s2.push('data: {"a":1}\n\n');
    await until(() => expect(out2).toEqual(['{"a":1}']));
  });

  it('parse:"json" reports bad payloads via onError and skips the event', async () => {
    const s = sseResponse();
    const { sse } = tab([s], { parse: 'json' });
    await sse.connect();
    const out: unknown[] = [];
    const errs: string[] = [];
    sse.onAny((d) => out.push(d));
    sse.onError((e) => errs.push(e.code));
    await until(() => expect(sse.connected).toBe(true));
    s.push('data: {oops\n\ndata: {"ok":true}\n\n');
    await until(() => expect(out).toEqual([{ ok: true }]));
    expect(errs).toContain('parse');
  });

  it('strips __proto__ from server JSON', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    await sse.connect();
    let got: any;
    sse.on('message', (d) => (got = d));
    await until(() => expect(sse.connected).toBe(true));
    s.push('data: {"__proto__":{"polluted":1},"v":1}\n\n');
    await until(() => expect(got).toBeDefined());
    expect(got.v).toBe(1);
    expect(got.polluted).toBeUndefined();
    expect(({} as any).polluted).toBeUndefined();
  });

  it('tabs that start a few ms apart still open exactly ONE connection', async () => {
    // Election window (100 ms) comfortably above bus latency, as with the 200 ms default.
    // Staggers up to 24 ms cross the point where the later tab starts AFTER the earlier
    // tab's ELECTION has already been delivered — the case the old tie-break missed.
    for (const [trial, gap] of [4, 10, 16, 20, 24].entries()) {
      const f = scriptedFetch([sseResponse(), sseResponse(), sseResponse()]);
      const ch = `stagger-${n++}-${trial}`;
      const tabs: SharedEventSource<any>[] = [];
      const ps: Promise<void>[] = [];
      for (let i = 0; i < 3; i++) {
        const t = tab(f, { electionTimeout: 100 }, ch).sse;
        tabs.push(t);
        ps.push(t.connect());
        await new Promise((r) => setTimeout(r, gap));
      }
      await Promise.all(ps);
      await new Promise((r) => setTimeout(r, 300));
      expect(tabs.filter((t) => t.tabRole === 'leader'), `trial ${trial} (+${gap} ms)`).toHaveLength(1);
      expect(f.calls, `trial ${trial} (+${gap} ms)`).toHaveLength(1);
      tabs.forEach((t) => t.disconnect());
    }
  });

  it('even if the window is too short for the bus (split-brain), the group converges to ONE open stream', async () => {
    for (let trial = 0; trial < 4; trial++) {
      const streams = [sseResponse(), sseResponse(), sseResponse()];
      const f = scriptedFetch(streams);
      const ch = `converge-${n++}-${trial}`;
      const tabs: SharedEventSource<any>[] = [];
      const ps: Promise<void>[] = [];
      for (let i = 0; i < 3; i++) {
        // 3 ms election window << bus latency: elections can't see each other, several tabs win.
        const t = tab(f, { electionTimeout: 3, leaderHeartbeat: 30 }, ch).sse;
        tabs.push(t);
        ps.push(t.connect());
        await new Promise((r) => setTimeout(r, 6));
      }
      await Promise.all(ps);
      await new Promise((r) => setTimeout(r, 400)); // several heartbeats: the split must heal
      const opened = streams.slice(0, f.calls.length);
      expect(tabs.filter((t) => t.tabRole === 'leader'), `trial ${trial}`).toHaveLength(1);
      expect(opened.filter((s) => !s.cancelled), `trial ${trial}: streams still open`).toHaveLength(1);
      tabs.forEach((t) => t.disconnect());
    }
  });

  it('two different URLs do not share an election', async () => {
    const f1 = scriptedFetch([sseResponse()]);
    const f2 = scriptedFetch([sseResponse()]);
    const a = new SharedEventSource('https://api.example.com/one', { fetch: f1.fn, election: 'broadcast', electionTimeout: 30 });
    const b = new SharedEventSource('https://api.example.com/two', { fetch: f2.fn, election: 'broadcast', electionTimeout: 30 });
    open.push(a, b);
    await Promise.all([a.connect(), b.connect()]);
    expect(a.tabRole).toBe('leader');
    expect(b.tabRole).toBe('leader');
  });
});

describe('SharedEventSource — leader handover', () => {
  it('a follower takes over when the leader closes and resumes from Last-Event-ID without duplicates', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const f = scriptedFetch([s1, s2]);
    const ch = 'handover-1';
    const a = tab(f, {}, ch).sse;
    await a.connect();
    const b = tab(f, {}, ch).sse;
    await b.connect();

    const got: unknown[] = [];
    b.on('m', (d) => got.push(d));
    await until(() => expect(a.connected).toBe(true));
    s1.push('event: m\nid: 10\ndata: 1\n\nevent: m\nid: 11\ndata: 2\n\n');
    await until(() => expect(got).toEqual([1, 2]));

    a.disconnect(); // leader leaves → abdicate → b elects
    await until(() => expect(b.tabRole).toBe('leader'));
    await until(() => expect(f.calls).toHaveLength(2));
    expect(f.calls[1]!.headers.get('last-event-id')).toBe('11');

    // New server replays inclusively (id 11 again) + a fresh event.
    await until(() => expect(b.connected).toBe(true));
    s2.push('event: m\nid: 11\ndata: 2\n\nevent: m\nid: 12\ndata: 3\n\n');
    await until(() => expect(got).toEqual([1, 2, 3])); // 11 was de-duplicated
  });

  describe('server restart reusing ids', () => {
    async function pair(opts: Record<string, unknown> = {}) {
      const s1 = sseResponse();
      const f = scriptedFetch([s1, sseResponse()]);
      const ch = `resync-${++n}`;
      const a = tab(f, opts, ch).sse;
      await a.connect();
      const b = tab(f, opts, ch).sse;
      await b.connect();
      const got: Record<string, unknown[]> = { a: [], b: [] };
      a.on('m', (d) => got.a!.push(d));
      b.on('m', (d) => got.b!.push(d));
      await until(() => expect(a.connected).toBe(true));
      return { s1, f, a, b, got };
    }

    it('after a `resync` event, reused ids are delivered, not dropped as duplicates', async () => {
      const { s1, a, b, got } = await pair();
      s1.push('event: m\nid: 1\ndata: "x1"\n\nevent: m\nid: 2\ndata: "x2"\n\n');
      await until(() => expect(got.b).toEqual(['x1', 'x2']));
      // Server restarted: ids start from 1 again.
      s1.push('event: resync\ndata: {"reason":"restart"}\n\n');
      s1.push('event: m\nid: 1\ndata: "y1"\n\nevent: m\nid: 2\ndata: "y2"\n\n');
      await until(() => expect(got.a).toEqual(['x1', 'x2', 'y1', 'y2']));
      await until(() => expect(got.b).toEqual(['x1', 'x2', 'y1', 'y2']));
      expect(a.lastEventId).toBe('2');
      expect(b.lastEventId).toBe('2');
    });

    it('the stale cursor is forgotten: a reconnect right after `resync` sends no Last-Event-ID', async () => {
      const { s1, f, a, b } = await pair();
      s1.push('event: m\nid: 41\ndata: 1\n\n');
      await until(() => expect(b.lastEventId).toBe('41'));
      s1.push('event: resync\ndata: {}\n\n');
      await until(() => expect(b.lastEventId).toBeUndefined());
      expect(a.lastEventId).toBeUndefined();
      s1.close();
      await until(() => expect(f.calls).toHaveLength(2));
      expect(f.calls[1]!.headers.has('last-event-id')).toBe(false);
    });

    it('resyncEvent: false keeps the old behaviour (the window still dedupes)', async () => {
      const { s1, got } = await pair({ resyncEvent: false });
      s1.push('event: m\nid: 1\ndata: "x"\n\nevent: resync\ndata: {}\n\nevent: m\nid: 1\ndata: "y"\n\n');
      await until(() => expect(got.b).toEqual(['x']));
      await new Promise((r) => setTimeout(r, 80));
      expect(got.b).toEqual(['x']);
    });

    it('a custom resyncEvent name is honoured', async () => {
      const { s1, got } = await pair({ resyncEvent: 'epoch' });
      s1.push('event: m\nid: 1\ndata: "x"\n\nevent: epoch\ndata: {}\n\nevent: m\nid: 1\ndata: "y"\n\n');
      await until(() => expect(got.b).toEqual(['x', 'y']));
    });

    it('an empty `id:` is not an identity: such events are never deduplicated', async () => {
      const { s1, got } = await pair();
      s1.push('event: m\nid:\ndata: "p"\n\nevent: m\nid:\ndata: "q"\n\n');
      await until(() => expect(got.b).toEqual(['p', 'q']));
    });
  });

  it('does not stampede a dead server: only the leader retries, followers stay put', async () => {
    const f = scriptedFetch([new Error('down')]);
    const ch = 'storm-1';
    const a = tab(f, { reconnectBaseDelay: 100, reconnectMaxRetries: 3 }, ch).sse;
    await a.connect();
    const b = tab(f, { reconnectBaseDelay: 100, reconnectMaxRetries: 3 }, ch).sse;
    const c = tab(f, { reconnectBaseDelay: 100, reconnectMaxRetries: 3 }, ch).sse;
    await Promise.all([b.connect(), c.connect()]);
    await until(() => expect(a.state).toBe('failed'));
    // initial + 3 retries, from ONE tab only — followers did not take over a "reconnecting" leader
    expect(f.calls).toHaveLength(4);
    await new Promise((r) => setTimeout(r, 600)); // several leaderTimeouts
    expect(f.calls).toHaveLength(4);
    expect(a.tabRole).toBe('leader');
  });
});

describe('SharedEventSource — lifecycle & state', () => {
  it('fires connect / disconnect / reconnecting / failed in follower tabs too', async () => {
    const s1 = sseResponse();
    const f = scriptedFetch([s1, new Error('down')]);
    const ch = 'life-1';
    const a = tab(f, { reconnectMaxRetries: 1 }, ch).sse;
    await a.connect();
    const b = tab(f, { reconnectMaxRetries: 1 }, ch).sse;

    // Hooks registered BEFORE connect() — a late joiner still sees idle → connected.
    const log: string[] = [];
    b.onConnect(() => log.push('connect'));
    b.onDisconnect(() => log.push('disconnect'));
    b.onReconnecting(() => log.push('reconnecting'));
    b.onReconnectFailed((e) => log.push(`failed:${e?.code}`));
    await b.connect();

    await until(() => expect(log).toContain('connect'));
    s1.close();
    await until(() => expect(log).toContain('failed:retries-exhausted'));
    expect(log[0]).toBe('connect');
    expect(log).toContain('disconnect');
    expect(log).toContain('reconnecting');
  });

  it('a tab opened after the group gave up asks the leader to retry (server may be back)', async () => {
    const live = sseResponse();
    const f = scriptedFetch([new Error('down'), new Error('down'), live]); // 2 failures, then the server is back
    const ch = 'late-failed';
    const a = tab(f, { reconnectMaxRetries: 1 }, ch).sse;
    await a.connect();
    await until(() => expect(a.state).toBe('failed'));
    expect(f.calls).toHaveLength(2);

    const b = tab(f, { reconnectMaxRetries: 1 }, ch).sse;
    await b.connect(); // joining is the trigger
    await until(() => expect(a.state).toBe('connected'));
    await until(() => expect(b.state).toBe('connected'));
    expect(f.calls).toHaveLength(3);
    expect(a.tabRole).toBe('leader');
  });

  it('...but joining tabs do not storm a server that is still down (one attempt each)', async () => {
    const f = scriptedFetch([new Error('down')]);
    const ch = 'late-failed-2';
    const a = tab(f, { reconnectMaxRetries: 0 }, ch).sse;
    await a.connect();
    await until(() => expect(a.state).toBe('failed'));
    const before = f.calls.length;
    const b = tab(f, { reconnectMaxRetries: 0 }, ch).sse;
    await b.connect();
    await until(() => expect(f.calls.length).toBe(before + 1));
    await new Promise((r) => setTimeout(r, 300));
    expect(f.calls.length).toBe(before + 1);
    expect(a.state).toBe('failed');
  });

  it('a joiner into a failed group triggers ONE retry, however many followers already exist', async () => {
    const s1 = sseResponse();
    const f = scriptedFetch([s1, new Error('down')]); // then the server stays down
    const ch = 'late-failed-many';
    const o = { reconnectMaxRetries: 0 };
    const a = tab(f, o, ch).sse;
    await a.connect();
    const followers = [tab(f, o, ch).sse, tab(f, o, ch).sse, tab(f, o, ch).sse];
    for (const x of followers) await x.connect();
    await until(() => expect(a.connected).toBe(true));
    s1.close();
    await until(() => expect(a.state).toBe('failed'));
    for (const x of followers) await until(() => expect(x.state).toBe('failed'));
    const before = f.calls.length;

    const joiner = tab(f, o, ch).sse;
    await joiner.connect();
    await new Promise((r) => setTimeout(r, 400));
    // Old behaviour: the HELLO reply was broadcast, so all 4 tabs asked for a reconnect.
    expect(f.calls.length).toBe(before + 1);
    expect(joiner.state).toBe('failed');
  });

  it('a tab opened later learns the current state (late joiner)', async () => {
    const s = sseResponse();
    const f = scriptedFetch([s]);
    const ch = 'late-1';
    const a = tab(f, {}, ch).sse;
    await a.connect();
    await until(() => expect(a.connected).toBe(true));
    const b = tab(f, {}, ch).sse;
    await b.connect();
    await until(() => expect(b.state).toBe('connected'));
    expect(b.connected).toBe(true);
  });

  it('manual reconnect() from a follower makes the leader reconnect', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const f = scriptedFetch([s1, s2]);
    const ch = 'rc-1';
    const a = tab(f, {}, ch).sse;
    await a.connect();
    const b = tab(f, {}, ch).sse;
    await b.connect();
    await until(() => expect(a.connected).toBe(true));
    b.reconnect();
    await until(() => expect(f.calls).toHaveLength(2));
  });

  it('cross-tab sync works without the server', async () => {
    const ch = 'sync-1';
    const a = tab([sseResponse()], {}, ch).sse;
    const b = tab([sseResponse()], {}, ch).sse;
    await Promise.all([a.connect(), b.connect()]);
    const seen: unknown[] = [];
    b.onSync('cart', (v) => seen.push(v));
    a.sync('cart', { n: 2 });
    await until(() => expect(seen).toEqual([{ n: 2 }]));
    expect(b.getSync('cart')).toEqual({ n: 2 });
  });

  it('stream() yields events and ends on abort; its buffer is bounded', async () => {
    const s = sseResponse();
    const { sse } = tab([s], { streamBuffer: 3 });
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    const ac = new AbortController();
    const it = sse.stream('tick', ac.signal);
    const first = it.next();
    s.push('event: tick\ndata: 1\n\n');
    expect((await first).value).toBe(1);

    // Flood while the consumer is not pulling.
    s.push([2, 3, 4, 5, 6].map((i) => `event: tick\ndata: ${i}\n\n`).join(''));
    await new Promise((r) => setTimeout(r, 100));
    const next = await it.next();
    expect(next.value).toBe(4); // oldest (2,3) dropped, capped at 3
    ac.abort();
    await it.return(undefined);
  });
});

describe('SharedEventSource — robustness (review #7–#9)', () => {
  it('dispose() ends a stream() that is parked waiting for the next event', async () => {
    const { sse } = tab([sseResponse()]);
    await sse.connect();
    const it = sse.stream('never');
    const pending = it.next(); // queue empty → parked
    await new Promise((r) => setTimeout(r, 20));
    sse[Symbol.dispose]();
    const res = await Promise.race([pending, new Promise((r) => setTimeout(() => r('HUNG'), 500))]);
    expect(res).toEqual({ value: undefined, done: true });
  });

  it('a server cannot fire the library\'s internal events by naming its events like them', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    const hits: string[] = [];
    sse.on('$any' as any, () => hits.push('any'));
    sse.onSync('x', () => hits.push('sync'));
    sse.onConnect(() => hits.push('connect-hook'));
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    hits.length = 0;
    s.push('event: $lifecycle:connect\ndata: 1\n\nevent: sync:x\ndata: 1\n\nevent: $sync:x\ndata: 1\n\nevent: $any\ndata: 1\n\n');
    s.push('event: ok\ndata: 1\n\n');
    await until(() => expect(hits.length).toBeGreaterThanOrEqual(2));
    await new Promise((r) => setTimeout(r, 50));
    // `sync:x` and `ok` are ordinary events (they reach $any); the `$`-names are dropped,
    // and none of them triggers onSync / onConnect.
    expect(hits).toEqual(['any', 'any']);
  });

  it('a real sync() from another tab still reaches onSync', async () => {
    const f = scriptedFetch([sseResponse()]);
    const a = tab(f, {}, 'sync-ok').sse;
    const b = tab(f, {}, 'sync-ok').sse;
    await a.connect();
    await b.connect();
    const got: unknown[] = [];
    b.onSync('theme', (v) => got.push(v));
    a.sync('theme', 'dark');
    await until(() => expect(got).toEqual(['dark']));
  });
});

describe('SharedEventSource — metrics', () => {
  it('counts events, duplicates, resyncs, reconnects and exposes a snapshot', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const f = scriptedFetch([s1, s2]);
    const seen: Array<{ name: string; value: number }> = [];
    const { sse } = tab(f, { onMetric: (e) => seen.push({ name: e.name, value: e.value }) });
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    expect(sse.metrics.counters.connects).toBe(1);
    expect(sse.metrics.counters.leaderTerms).toBe(1);

    s1.push('event: m\nid: 1\ndata: 1\n\nevent: m\nid: 1\ndata: 1\n\nevent: m\nid: 2\ndata: 2\n\n');
    await until(() => expect(sse.metrics.counters.events).toBe(2));
    expect(sse.metrics.counters.duplicates).toBe(1);

    s1.push('event: resync\ndata: {}\n\n');
    await until(() => expect(sse.metrics.counters.resyncs).toBe(1));

    s1.close(); // clean close → reconnect
    await until(() => expect(sse.metrics.counters.reconnects).toBeGreaterThanOrEqual(1));
    await until(() => expect(sse.metrics.counters.connects).toBe(2));
    expect(sse.metrics.counters.disconnects).toBe(1);

    const snap = sse.metrics;
    expect(snap.fanoutLatencyMs.samples).toBe(sse.metrics.counters.events);
    expect(snap.fanoutLatencyMs.avg).toBeGreaterThanOrEqual(0);
    // push hook saw the same increments, plus latency samples
    expect(seen.filter((e) => e.name === 'events')).toHaveLength(snap.counters.events);
    expect(seen.some((e) => e.name === 'fanoutLatencyMs')).toBe(true);
    // snapshot is a copy
    snap.counters.events = 999;
    expect(sse.metrics.counters.events).not.toBe(999);
  });

  it('a follower measures the BroadcastChannel hop; leader terms count handovers', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const f = scriptedFetch([s1, s2]);
    const ch = 'metrics-2';
    const a = tab(f, {}, ch).sse;
    await a.connect();
    const b = tab(f, {}, ch).sse;
    await b.connect();
    await until(() => expect(a.connected).toBe(true));
    s1.push('event: m\nid: 1\ndata: 1\n\n');
    await until(() => expect(b.metrics.counters.events).toBe(1));
    expect(b.metrics.fanoutLatencyMs.samples).toBe(1);
    expect(b.metrics.fanoutLatencyMs.last).toBeLessThan(1000);
    expect(b.metrics.counters.leaderTerms).toBe(0);
    a.disconnect();
    await until(() => expect(b.tabRole).toBe('leader'));
    expect(b.metrics.counters.leaderTerms).toBe(1);
  });

  it('counts failures and errors; a throwing onMetric never affects the stream', async () => {
    const f = scriptedFetch([new Error('down')]);
    const uncaught: unknown[] = [];
    const h = (e: unknown) => uncaught.push(e);
    process.on('uncaughtException', h);
    const { sse } = tab(f, { reconnectMaxRetries: 0, onMetric: () => { throw new Error('bad sink'); } });
    await sse.connect();
    await until(() => expect(sse.state).toBe('failed'));
    expect(sse.metrics.counters.failures).toBe(1);
    expect(sse.metrics.counters.errors).toBeGreaterThanOrEqual(1);
    await new Promise((r) => setTimeout(r, 20));
    process.off('uncaughtException', h);
    expect(uncaught.length).toBeGreaterThan(0); // reported asynchronously, not swallowed…
    expect(sse.metrics.counters.failures).toBe(1); // …and the stream logic carried on
  });

  it('counts items dropped from a full stream() queue', async () => {
    const s = sseResponse();
    const { sse } = tab([s], { streamBuffer: 2 });
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    const it = sse.stream('t');
    const first = it.next();
    s.push('event: t\ndata: 0\n\n');
    await first;
    s.push([1, 2, 3, 4].map((i) => `event: t\ndata: ${i}\n\n`).join(''));
    await until(() => expect(sse.metrics.counters.streamDrops).toBe(2));
    await it.return(undefined);
  });
});

function jwt(expMs: number, n = 0): string {
  const b = (o: object) => btoa(JSON.stringify(o)).replace(/=+$/, '').replace(/\+/g, '-').replace(/\//g, '_');
  return `${b({ alg: 'none' })}.${b({ exp: Math.ceil(expMs / 1000), n })}.sig`;
}

describe('SharedEventSource — proactive token refresh', () => {
  it('reconnects with a FRESH token before the old one expires, resuming from Last-Event-ID', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const f = scriptedFetch([s1, s2]);
    const ctxs: boolean[] = [];
    let k = 0;
    const { sse } = tab(f, {
      auth: ({ refresh }) => {
        ctxs.push(refresh);
        return jwt(Date.now() + 3000, ++k); // JWT exp has 1 s resolution → lives 3–4 s
      },
      tokenRefresh: { leadTime: 2500, minInterval: 10 }, // refresh after ~0.5–1.5 s
    });
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    s1.push('event: m\nid: 7\ndata: 1\n\n');
    await until(() => expect(sse.lastEventId).toBe('7'));
    await until(() => expect(f.calls).toHaveLength(2));
    expect(ctxs).toEqual([false, true]); // second call asked for a refresh
    const a1 = f.calls[0]!.headers.get('authorization');
    const a2 = f.calls[1]!.headers.get('authorization');
    expect(a2).not.toBe(a1);
    expect(f.calls[1]!.headers.get('last-event-id')).toBe('7');
  });

  it('does nothing without tokenRefresh, for non-JWT tokens, or when expiry is unknown', async () => {
    const f = scriptedFetch([sseResponse()]);
    const { sse } = tab(f, { auth: () => 'opaque-token', tokenRefresh: { leadTime: 10, minInterval: 10 } });
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    await new Promise((r) => setTimeout(r, 150));
    expect(f.calls).toHaveLength(1);
  });

  it('custom expiresAt works for opaque tokens', async () => {
    const f = scriptedFetch([sseResponse(), sseResponse()]);
    let k = 0;
    const { sse } = tab(f, {
      auth: () => `opaque-${++k}`,
      tokenRefresh: { leadTime: 0, minInterval: 10, expiresAt: () => Date.now() + 200 },
    });
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(2));
    expect(f.calls[1]!.headers.get('authorization')).toBe('Bearer opaque-2');
  });

  it('a token that never changes does not cause a reconnect loop', async () => {
    const f = scriptedFetch([sseResponse(), sseResponse(), sseResponse()]);
    const tok = 'same-token';
    const { sse } = tab(f, { auth: () => tok, tokenRefresh: { leadTime: 5000, minInterval: 10, expiresAt: () => Date.now() + 1000 } }); // always "about to expire"
    await sse.connect();
    await new Promise((r) => setTimeout(r, 400));
    expect(f.calls).toHaveLength(2); // one refresh attempt, then the identical token is not chased again
  });

  it('only the leader refreshes; the timer dies with the instance', async () => {
    const f = scriptedFetch([sseResponse(), sseResponse(), sseResponse(), sseResponse(), sseResponse(), sseResponse()]);
    const ch = 'tokrefresh-leader';
    let k = 0;
    const o = { auth: () => `t${++k}`, tokenRefresh: { leadTime: 1000, minInterval: 10, expiresAt: () => Date.now() + 1300 } }; // refresh every ~300 ms
    const a = tab(f, o, ch).sse;
    await a.connect();
    const b = tab(f, o, ch).sse;
    await b.connect();
    await until(() => expect(f.calls.length).toBeGreaterThanOrEqual(2));
    expect(k).toBe(f.calls.length); // `auth` only ever ran in the leader: followers never fetch
    a.disconnect();
    b.disconnect();
    const n0 = f.calls.length;
    await new Promise((r) => setTimeout(r, 500));
    expect(f.calls.length).toBe(n0);
  });
});

const open2: SharedEventSource<any>[] = [];
afterEach(() => { while (open2.length) open2.pop()![Symbol.dispose](); });

describe('SharedEventSource — topics (server-side filtering)', () => {
  const topicsOf = (f: { calls: { url: string }[] }, i: number) => new URL(f.calls[i]!.url).searchParams.get('topics');
  const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));

  it('without the topics option the URL is untouched (everything is streamed)', async () => {
    const f = scriptedFetch([sseResponse()]);
    const { sse } = tab(f);
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(new URL(f.calls[0]!.url).searchParams.has('topics')).toBe(false);
  });

  it('sends the sorted union as ?topics= and keeps existing query parameters', async () => {
    const f = scriptedFetch([sseResponse()]);
    const sse = new SharedEventSource(`${URL_}?room=7`, { fetch: f.fn, channelName: 'tp-1', election: 'broadcast', electionTimeout: 30, topics: ['b', 'a'] });
    open2.push(sse);
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    const u = new URL(f.calls[0]!.url);
    expect(u.searchParams.get('topics')).toBe('a,b');
    expect(u.searchParams.get('room')).toBe('7');
    expect(sse.topics.sort()).toEqual(['a', 'b']);
  });

  it('a follower subscribing to a NEW topic makes the leader reopen the stream with the union, resuming by id', async () => {
    const s1 = sseResponse();
    const f = scriptedFetch([s1, sseResponse()]);
    const ch = 'tp-2';
    const a = tab(f, { topics: ['x'] }, ch).sse;
    await a.connect();
    const b = tab(f, { topics: [] }, ch).sse;
    await b.connect();
    await until(() => expect(a.connected).toBe(true));
    expect(topicsOf(f, 0)).toBe('x');
    s1.push('event: x\nid: 5\ndata: 1\n\n');
    await until(() => expect(a.lastEventId).toBe('5'));

    b.subscribe('y');
    await until(() => expect(f.calls).toHaveLength(2));
    expect(topicsOf(f, 1)).toBe('x,y');
    expect(f.calls[1]!.headers.get('last-event-id')).toBe('5');
  });

  it('a topic the stream already carries does not reconnect; unsubscribe never reconnects but narrows the next request', async () => {
    const s1 = sseResponse();
    const f = scriptedFetch([s1, sseResponse()]);
    const ch = 'tp-3';
    const a = tab(f, { topics: ['x', 'y'] }, ch).sse;
    await a.connect();
    const b = tab(f, { topics: [] }, ch).sse;
    await b.connect();
    await until(() => expect(a.connected).toBe(true));
    b.subscribe('x'); // already covered
    await wait(150);
    expect(f.calls).toHaveLength(1);
    a.unsubscribe('y');
    b.unsubscribe('x');
    await wait(150);
    expect(f.calls).toHaveLength(1); // narrowing waits
    a.subscribe('x'); // own change, still covered by the open stream → nothing
    await wait(100);
    expect(f.calls).toHaveLength(1);
    s1.close(); // an ordinary reconnect now carries the narrower union
    await until(() => expect(f.calls).toHaveLength(2));
    expect(topicsOf(f, 1)).toBe('x');
  });

  it('a new leader learns the other tabs\' topics BEFORE its first request', async () => {
    const s1 = sseResponse();
    const f = scriptedFetch([s1, sseResponse()]);
    const ch = 'tp-4';
    const a = tab(f, { topics: ['x'] }, ch).sse;
    await a.connect();
    const b = tab(f, { topics: ['y'] }, ch).sse;
    await b.connect();
    const c = tab(f, { topics: ['z'] }, ch).sse;
    await c.connect();
    await until(() => expect(a.connected).toBe(true));
    await until(() => expect(topicsOf(f, f.calls.length - 1)).toBe('x,y,z'));
    const before = f.calls.length;
    a.disconnect(); // x leaves with the old leader
    await until(() => expect(f.calls.length).toBe(before + 1));
    await wait(200);
    expect(f.calls.length).toBe(before + 1); // ONE request, no follow-up reconnect
    expect(topicsOf(f, before)).toBe('y,z');
  });

  it('validates names; an enabled-but-empty set sends an empty ?topics=', async () => {
    const f = scriptedFetch([sseResponse()]);
    const { sse } = tab(f, { topics: [] });
    expect(() => sse.subscribe('bad name')).toThrow();
    expect(() => sse.subscribe('a\nb')).toThrow();
    expect(() => sse.subscribe('')).toThrow();
    expect(() => sse.subscribe('x'.repeat(65))).toThrow();
    expect(sse.topics).toEqual([]);
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(topicsOf(f, 0)).toBe('');
    expect(() => new SharedEventSource(URL_, { fetch: f.fn, topics: ['ok', 'no good'] })).toThrow();
  });

  it('a tab that leaves is dropped from the union at the next reconnect', async () => {
    const s1 = sseResponse();
    const f = scriptedFetch([s1, sseResponse()]);
    const ch = 'tp-6';
    const a = tab(f, { topics: ['x'] }, ch).sse;
    await a.connect();
    const b = tab(f, { topics: ['y'] }, ch).sse;
    await b.connect();
    await until(() => expect(topicsOf(f, f.calls.length - 1)).toBe('x,y'));
    b.disconnect();
    await wait(100);
    const n = f.calls.length;
    s1.close();
    await until(() => expect(f.calls.length).toBe(n + 1));
    expect(topicsOf(f, n)).toBe('x');
  });
});

describe('SharedEventSource — autoTopics', () => {
  const topicsOf = (f: { calls: { url: string }[] }, i: number) => new URL(f.calls[i]!.url).searchParams.get('topics');
  const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));

  it('handlers decide the topics: on() before connect → the first request already filters', async () => {
    const f = scriptedFetch([sseResponse()]);
    const { sse } = tab(f, { autoTopics: true });
    sse.on('b', () => {});
    sse.on('a', () => {});
    sse.on('a', () => {}); // second handler: same topic
    sse.onAny(() => {}); // never adds a topic
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(topicsOf(f, 0)).toBe('a,b');
    expect(sse.topics.sort()).toEqual(['a', 'b']);
  });

  it('a handler added later grows the stream once; removing the last handler narrows the next reconnect', async () => {
    const s1 = sseResponse();
    const f = scriptedFetch([s1, sseResponse(), sseResponse()]);
    const { sse } = tab(f, { autoTopics: true });
    const offA = sse.on('a', () => {});
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    expect(topicsOf(f, 0)).toBe('a');

    const offB1 = sse.on('b', () => {});
    const offB2 = sse.on('b', () => {});
    await until(() => expect(f.calls).toHaveLength(2));
    expect(topicsOf(f, 1)).toBe('a,b');

    offB1(); // 'b' still has a handler
    expect(sse.topics.sort()).toEqual(['a', 'b']);
    offB2();
    offA();
    expect(sse.topics).toEqual([]);
    await wait(100);
    expect(f.calls).toHaveLength(2); // narrowing never reconnects by itself
  });

  it('once() releases its topic after it fires; stream() holds it until it ends', async () => {
    const [s1, s2, s3] = [sseResponse(), sseResponse(), sseResponse()];
    const f = scriptedFetch([s1, s2, s3]);
    const { sse } = tab(f, { autoTopics: true });
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    sse.once('o', () => {});
    expect(sse.topics).toEqual(['o']);
    await until(() => expect(f.calls).toHaveLength(2)); // growth reopened the stream
    await until(() => expect(sse.connected).toBe(true));
    s2.push('event: o\ndata: 1\n\n');
    await until(() => expect(sse.topics).toEqual([]));

    const ac = new AbortController();
    const it = sse.stream('st', ac.signal);
    const next = it.next();
    expect(sse.topics).toEqual(['st']);
    await until(() => expect(f.calls).toHaveLength(3));
    await until(() => expect(sse.connected).toBe(true));
    s3.push('event: st\ndata: 1\n\n');
    await next;
    ac.abort();
    await it.return(undefined);
    expect(sse.topics).toEqual([]);
  });

  it('explicit subscribe() wins; lifecycle ($) and invalid names are ignored; without autoTopics nothing is derived', async () => {
    const f = scriptedFetch([sseResponse()]);
    const { sse } = tab(f, { autoTopics: true });
    sse.subscribe('keep');
    const off = sse.on('keep', () => {});
    off();
    expect(sse.topics).toEqual(['keep']); // explicit: survives the last handler
    sse.onConnect(() => {}); // $lifecycle:connect
    sse.on('not valid!', () => {});
    expect(sse.topics).toEqual(['keep']);

    const plain = tab(f, { topics: [] }).sse;
    plain.on('x', () => {});
    expect(plain.topics).toEqual([]);
  });

  it('works across tabs: each tab\'s handlers add to the union, and a closed tab drops out', async () => {
    const s1 = sseResponse();
    const f = scriptedFetch([s1, sseResponse()]);
    const ch = 'autotopics-2';
    const a = tab(f, { autoTopics: true }, ch).sse;
    a.on('x', () => {});
    await a.connect();
    const b = tab(f, { autoTopics: true }, ch).sse;
    b.on('y', () => {});
    await b.connect();
    await until(() => expect(topicsOf(f, f.calls.length - 1)).toBe('x,y'));
    b.disconnect();
    await wait(100);
    const n = f.calls.length;
    s1.close();
    await until(() => expect(f.calls.length).toBe(n + 1));
    expect(topicsOf(f, n)).toBe('x');
  });
});

describe('SharedEventSource — validate()', () => {
  const ok = (e: string, d: unknown) => e !== 'order' || (typeof d === 'object' && d !== null && typeof (d as any).id === 'string');

  it('rejected events never reach handlers, onAny or stream(); the cursor still advances; errors and metrics report it', async () => {
    const s = sseResponse();
    const { sse } = tab([s], { validate: ok });
    const got: unknown[] = [];
    const any: string[] = [];
    const errs: string[] = [];
    sse.on('order', (d) => got.push(d));
    sse.onAny((_d, m) => any.push(`${m.event}:${m.id}`));
    sse.onError((e) => errs.push(`${e.code}`));
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    s.push('event: order\nid: 1\ndata: {"id":"a"}\n\n');
    s.push('event: order\nid: 2\ndata: {"id":42}\n\n'); // wrong shape
    s.push('event: order\nid: 3\ndata: "nope"\n\n'); // wrong type
    s.push('event: other\nid: 4\ndata: 1\n\n'); // not guarded by this validator
    await until(() => expect(any).toEqual(['order:1', 'other:4']));
    expect(got).toEqual([{ id: 'a' }]);
    expect(errs.filter((c) => c === 'parse')).toHaveLength(2);
    expect(sse.metrics.counters.rejected).toBe(2);
    expect(sse.metrics.counters.events).toBe(2);
    expect(sse.lastEventId).toBe('4'); // rejected ids 2 and 3 were consumed, not replayed forever
  });

  it('a throwing validator rejects with its message; every tab judges for itself', async () => {
    const s = sseResponse();
    const f = scriptedFetch([s]);
    const ch = 'validate-2';
    const strict = tab(f, { validate: () => { throw new Error('schema mismatch'); } }, ch).sse;
    const lax = tab(f, {}, ch).sse;
    const strictGot: unknown[] = [];
    const laxGot: unknown[] = [];
    const msgs: string[] = [];
    strict.on('x', (d) => strictGot.push(d));
    lax.on('x', (d) => laxGot.push(d));
    strict.onError((e) => msgs.push(e.message));
    await strict.connect();
    await lax.connect();
    await until(() => expect(strict.connected).toBe(true));
    s.push('event: x\nid: 1\ndata: 1\n\n');
    await until(() => expect(laxGot).toEqual([1]));
    await until(() => expect(msgs.join()).toContain('schema mismatch'));
    expect(strictGot).toEqual([]);
  });

  it('internal $-names and non-validated flows are unaffected; no validator = no cost', async () => {
    const s = sseResponse();
    const { sse } = tab([s], { validate: () => true });
    const got: unknown[] = [];
    sse.on('m', (d) => got.push(d));
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    s.push('event: m\nid: 1\ndata: 1\n\n');
    await until(() => expect(got).toEqual([1]));
    expect(sse.metrics.counters.rejected).toBe(0);
  });
});

describe('SharedEventSource — waitFor()', () => {
  it('resolves with the next matching event (filter) and stops listening', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    const p = sse.waitFor('order', { filter: (d: any) => d.id === 'b', timeout: 2000 });
    s.push('event: order\nid: 1\ndata: {"id":"a"}\n\nevent: order\nid: 2\ndata: {"id":"b"}\n\nevent: order\nid: 3\ndata: {"id":"c"}\n\n');
    const r = await p;
    expect(r.data).toEqual({ id: 'b' });
    expect(r.meta.id).toBe('2');
    sse.on('order', () => {});
    expect((sse as any).subs.handlers?.get('order')?.size).toBe(1); // the waiter removed itself
  });

  it('rejects with timeout, abort and closed; a throwing filter rejects with its error', async () => {
    const { sse } = tab([sseResponse()]);
    await sse.connect();
    await expect(sse.waitFor('never', { timeout: 40 })).rejects.toMatchObject({ code: 'timeout' });

    const ac = new AbortController();
    const aborted = sse.waitFor('never', { signal: ac.signal });
    ac.abort();
    await expect(aborted).rejects.toMatchObject({ name: 'AbortError' });
    await expect(sse.waitFor('never', { signal: ac.signal })).rejects.toMatchObject({ name: 'AbortError' }); // already aborted

    const s = sseResponse();
    const t2 = tab([s]).sse;
    await t2.connect();
    await until(() => expect(t2.connected).toBe(true));
    const bad = t2.waitFor('x', { filter: () => { throw new Error('boom'); } });
    s.push('event: x\ndata: 1\n\n');
    await expect(bad).rejects.toThrow('boom');

    const pending = sse.waitFor('never');
    sse.disconnect();
    await expect(pending).rejects.toMatchObject({ code: 'closed' });
    await expect(sse.waitFor('never')).rejects.toMatchObject({ code: 'closed' });
  });

  it('with autoTopics the topic is subscribed only while waiting', async () => {
    const [s1, s2] = [sseResponse(), sseResponse()];
    const f = scriptedFetch([s1, s2]);
    const { sse } = tab(f, { autoTopics: true });
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    expect(sse.topics).toEqual([]);
    const p = sse.waitFor('done', { timeout: 2000 });
    expect(sse.topics).toEqual(['done']);
    await until(() => expect(f.calls).toHaveLength(2)); // growth reopened the stream
    await until(() => expect(sse.connected).toBe(true));
    s2.push('event: done\nid: 1\ndata: 1\n\n');
    await p;
    expect(sse.topics).toEqual([]);
  });
});

describe('SharedEventSource — history for late joiners', () => {
  const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));

  it('a tab that opens later gets the last N events PER NAME, oldest first, marked replayed', async () => {
    const s = sseResponse();
    const f = scriptedFetch([s]);
    const ch = 'hist-1';
    const a = tab(f, { history: 2 }, ch).sse;
    await a.connect();
    await until(() => expect(a.connected).toBe(true));
    s.push([1, 2, 3].map((i) => `event: p\nid: ${i}\ndata: ${i}\n\n`).join('') + 'event: q\nid: 4\ndata: "x"\n\n');
    await until(() => expect(a.lastEventId).toBe('4'));

    const b = tab(f, { history: 2 }, ch).sse;
    const got: string[] = [];
    b.onAny((d, m) => got.push(`${m.event}:${JSON.stringify(d)}:${m.id}:${m.replayed ? 'R' : 'L'}`));
    await b.connect();
    await until(() => expect(got).toEqual(['p:2:2:R', 'p:3:3:R', 'q:"x":4:R']));
    expect(b.lastEventId).toBe('4'); // history never moves the cursor backwards

    s.push('event: p\nid: 5\ndata: 5\n\n');
    await until(() => expect(got).toContain('p:5:5:L'));
    expect(got).toHaveLength(4);
  });

  it('is opt-in on both sides, and live events that overlap the backlog are not duplicated', async () => {
    const s = sseResponse();
    const f = scriptedFetch([s]);
    const ch = 'hist-2';
    const a = tab(f, { history: 5 }, ch).sse;
    await a.connect();
    await until(() => expect(a.connected).toBe(true));
    s.push('event: p\nid: 1\ndata: 1\n\n');
    await until(() => expect(a.lastEventId).toBe('1'));

    const off = tab(f, {}, ch).sse; // did not ask → gets nothing
    const offGot: unknown[] = [];
    off.onAny((d) => offGot.push(d));
    await off.connect();
    await wait(150);
    expect(offGot).toEqual([]);

    const on = tab(f, { history: 5 }, ch).sse;
    const got: string[] = [];
    on.onAny((_d, m) => got.push(`${m.id}${m.replayed ? 'R' : 'L'}`));
    await on.connect();
    await until(() => expect(got).toEqual(['1R']));
    // a replay of id 1 from the server (e.g. after a handover) is deduped against the backlog
    s.push('event: p\nid: 1\ndata: 1\n\nevent: p\nid: 2\ndata: 2\n\n');
    await until(() => expect(got).toEqual(['1R', '2L']));
  });

  it('history 0 (default) keeps nothing; the joiner applies only ONE backlog; validate() still guards replays', async () => {
    const s = sseResponse();
    const f = scriptedFetch([s]);
    const ch = 'hist-3';
    const a = tab(f, {}, ch).sse;
    await a.connect();
    await until(() => expect(a.connected).toBe(true));
    s.push('event: p\nid: 1\ndata: 1\n\n');
    await until(() => expect(a.lastEventId).toBe('1'));
    const b = tab(f, { history: 3 }, ch).sse;
    const got: unknown[] = [];
    b.onAny((d) => got.push(d));
    await b.connect();
    await wait(150);
    expect(got).toEqual([]); // leader keeps no history (history: 0)

    const c = tab(f, { history: 3 }, ch).sse; // the group now has history-enabled tabs
    const cGot: unknown[] = [];
    c.onAny((d) => cGot.push(d));
    await c.connect();
    await wait(100);
    expect(cGot).toEqual([]);

    const s2 = sseResponse();
    const f2 = scriptedFetch([s2]);
    const x = tab(f2, { history: 3 }, 'hist-4').sse;
    await x.connect();
    await until(() => expect(x.connected).toBe(true));
    s2.push('event: p\nid: 1\ndata: 1\n\nevent: p\nid: 2\ndata: 99\n\n');
    await until(() => expect(x.lastEventId).toBe('2'));
    const y = tab(f2, { history: 3, validate: (_e, d) => d !== 99 }, 'hist-4').sse;
    const yGot: unknown[] = [];
    y.onAny((d) => yGot.push(d));
    await y.connect();
    await until(() => expect(yGot).toEqual([1]));
    expect(y.metrics.counters.rejected).toBe(1);
  });
});

describe('SharedEventSource — reconnectInfo', () => {
  it('every tab (and a late joiner) can show "retrying in …" while the leader backs off', async () => {
    const f = scriptedFetch([new Error('down')]);
    const ch = 'retryinfo-1';
    const a = tab(f, { reconnectBaseDelay: 400, reconnectMaxDelay: 400 }, ch).sse;
    const b = tab(f, { reconnectBaseDelay: 400, reconnectMaxDelay: 400 }, ch).sse;
    await a.connect();
    await b.connect();
    await until(() => expect(b.state).toBe('reconnecting'));
    await until(() => expect(b.reconnectInfo).toBeDefined());
    expect(b.reconnectInfo!.attempt).toBeGreaterThanOrEqual(1);
    expect(b.reconnectInfo!.nextAttemptAt).toBeGreaterThan(Date.now() - 50);
    expect(b.debugInfo().reconnect).toEqual(b.reconnectInfo);

    const c = tab(f, { reconnectBaseDelay: 400, reconnectMaxDelay: 400 }, ch).sse; // joins mid-backoff
    await c.connect();
    await until(() => expect(c.reconnectInfo).toBeDefined());
    a.reconnect(); // fresh attempt resets the budget; once connected there is no info
  });

  it('is undefined unless reconnecting', async () => {
    const { sse } = tab([sseResponse()]);
    expect(sse.reconnectInfo).toBeUndefined();
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    expect(sse.reconnectInfo).toBeUndefined();
  });
});

describe('SharedEventSource — auth', () => {
  it('sends the token as an Authorization header, never in the URL', async () => {
    const { sse, f } = tab([sseResponse()], { auth: () => 'tok123' });
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(f.calls[0]!.headers.get('authorization')).toBe('Bearer tok123');
    expect(f.calls[0]!.url).toBe(URL_);
    expect(f.calls[0]!.url).not.toContain('tok123');
  });

  it('custom scheme and static headers', async () => {
    const { sse, f } = tab([sseResponse()], { auth: () => 't', authScheme: 'Token', headers: { 'X-Tenant': 'acme' } });
    await sse.connect();
    await until(() => expect(f.calls).toHaveLength(1));
    expect(f.calls[0]!.headers.get('authorization')).toBe('Token t');
    expect(f.calls[0]!.headers.get('x-tenant')).toBe('acme');
  });

  it('401 → calls auth({refresh:true}) once, retries with the new token', async () => {
    const auth = vi.fn(({ refresh }: { refresh: boolean }) => (refresh ? 'fresh' : 'stale'));
    const { sse, f } = tab([statusResponse(401), sseResponse()], { auth });
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    expect(f.calls.map((c) => c.headers.get('authorization'))).toEqual(['Bearer stale', 'Bearer fresh']);
  });

  it('persistent 401 → failed with an auth error, no retry loop', async () => {
    const { sse, f } = tab([statusResponse(401)], { auth: () => 'bad' });
    const errs: string[] = [];
    sse.onError((e) => errs.push(e.code));
    await sse.connect();
    await until(() => expect(sse.state).toBe('failed'));
    await new Promise((r) => setTimeout(r, 200));
    expect(f.calls).toHaveLength(2);
    expect(errs).toContain('auth');
  });

  it('auth() returning nothing → no request is sent', async () => {
    const { sse, f } = tab([sseResponse()], { auth: () => null });
    await sse.connect();
    await until(() => expect(sse.state).toBe('failed'));
    expect(f.calls).toHaveLength(0);
  });

  it('rejects a token containing control characters (header injection)', async () => {
    const { sse, f } = tab([sseResponse()], { auth: () => 'a\r\nX-Evil: 1' });
    await sse.connect();
    await until(() => expect(sse.state).toBe('failed'));
    expect(f.calls).toHaveLength(0);
  });

  it('after logout, refocus (verifyLeader) keeps the stream closed — no fetch, no error, no churn', async () => {
    const s1 = sseResponse();
    const f = scriptedFetch([s1, sseResponse()]);
    const ch = 'logout-refocus';
    const a = tab(f, { auth: () => 'initial' }, ch).sse;
    await a.connect();
    const b = tab(f, { auth: () => 'initial' }, ch).sse;
    await b.connect();
    await until(() => expect(a.connected).toBe(true));
    const errors: unknown[] = [];
    a.on('error' as any, (e: unknown) => errors.push(e));

    a.deauthenticate();
    await until(() => expect(a.state).toBe('closed'));

    // The tab regains focus: both the leader and a follower run their liveness check.
    await (a as any).coordinator.verifyLeader();
    await (b as any).coordinator.verifyLeader();
    await new Promise((r) => setTimeout(r, 150));

    expect(f.calls).toHaveLength(1);
    expect(a.state).toBe('closed');
    expect(b.state).toBe('closed');
    expect(a.tabRole).toBe('leader'); // no leadership churn
    expect(b.tabRole).toBe('follower');
    expect(errors).toEqual([]);
    // and logging back in still works
    a.authenticate('again');
    await until(() => expect(f.calls).toHaveLength(2));
    expect(f.calls[1]!.headers.get('authorization')).toBe('Bearer again');
  });

  it('authenticate()/deauthenticate() switch credentials at runtime across tabs', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const f = scriptedFetch([s1, s2]);
    const ch = 'auth-rt';
    const a = tab(f, { auth: () => 'initial' }, ch).sse;
    await a.connect();
    const b = tab(f, { auth: () => 'initial' }, ch).sse;
    await b.connect();
    await until(() => expect(a.connected).toBe(true));

    const changes: boolean[] = [];
    b.onAuthChange((v) => changes.push(v));
    b.deauthenticate(); // follower logs out → leader closes the stream
    await until(() => expect(a.state).toBe('closed'));
    expect(a.isAuthenticated).toBe(false);
    expect(changes).toEqual([false]);

    b.authenticate('rotated');
    await until(() => expect(f.calls).toHaveLength(2));
    expect(f.calls[1]!.headers.get('authorization')).toBe('Bearer rotated');
    await until(() => expect(a.connected).toBe(true));
    expect(changes).toEqual([false, true]);
  });
});

describe('SharedEventSource — safety', () => {
  it('rejects unsafe URLs at construction', () => {
    expect(() => new SharedEventSource('javascript:alert(1)')).toThrow();
    expect(() => new SharedEventSource('http://api.example.com/s')).toThrow(/plain http/);
    expect(() => new SharedEventSource('https://u:p@api.example.com/s')).toThrow(/credentials/);
  });

  it('does not put the URL (which may contain a query) into the channel name', async () => {
    const names: string[] = [];
    const Orig = globalThis.BroadcastChannel;
    vi.stubGlobal(
      'BroadcastChannel',
      class extends Orig {
        constructor(name: string) {
          super(name);
          names.push(name);
        }
      },
    );
    try {
      const sse = new SharedEventSource('https://api.example.com/s?room=secret', { fetch: scriptedFetch([sseResponse()]).fn });
      open.push(sse);
      expect(names[0]).toMatch(/^shared-sse:[a-z0-9]+$/);
      expect(names[0]).not.toContain('secret');
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('a throwing handler does not stop other handlers', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    await sse.connect();
    const ok = vi.fn();
    const onErr = vi.fn();
    process.once('uncaughtException', onErr);
    sse.on('m', () => {
      throw new Error('bad handler');
    });
    sse.on('m', ok);
    await until(() => expect(sse.connected).toBe(true));
    s.push('event: m\ndata: 1\n\n');
    await until(() => expect(ok).toHaveBeenCalledTimes(1));
    await until(() => expect(onErr).toHaveBeenCalled());
  });

  it('dispose closes the stream and is idempotent', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    sse.disconnect();
    sse.disconnect();
    expect(s.cancelled).toBe(true);
  });
});

describe('SharedEventSource — latest()', () => {
  it('returns the newest event per name, undefined for unknown, and is bounded', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    expect(sse.latest('price')).toBeUndefined();
    s.push('event: price\nid: 1\ndata: 10\n\nevent: price\nid: 2\ndata: 11\n\nevent: other\nid: 3\ndata: "x"\n\n');
    await until(() => expect(sse.latest('other')?.data).toBe('x'));
    expect(sse.latest('price')).toMatchObject({ data: 11, meta: { id: '2', event: 'price' } });

    let burst = '';
    for (let i = 0; i < 250; i++) burst += `event: n${i}\ndata: ${i}\n\n`;
    s.push(burst);
    await until(() => expect(sse.latest('n249')?.data).toBe(249));
    expect(sse.latest('n0')).toBeUndefined(); // evicted
    expect(sse.latest('n249')).toBeDefined();
    expect((sse as any).latestEvents.size).toBeLessThanOrEqual(200);
  });
});

describe('SharedEventSource — whenConnected()', () => {
  it('resolves once open (immediately if already), and rejects on timeout / abort / failed / dispose', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    const early = sse.whenConnected({ timeout: 2000 }); // before connect()
    void sse.connect();
    await early;
    await sse.whenConnected(); // already connected: immediate

    const t2 = tab([new Error('down')], { reconnectMaxRetries: 0 }).sse;
    const failing = t2.whenConnected({ timeout: 2000 });
    void t2.connect();
    await expect(failing).rejects.toMatchObject({ code: 'retries-exhausted' });

    const t3 = tab([sseResponse()], { auth: () => new Promise<string>(() => {}) }).sse; // never connects
    void t3.connect();
    await expect(t3.whenConnected({ timeout: 40 })).rejects.toMatchObject({ code: 'timeout' });
    const ac = new AbortController();
    const p = t3.whenConnected({ signal: ac.signal });
    ac.abort();
    await expect(p).rejects.toMatchObject({ name: 'AbortError' });
    const pending = t3.whenConnected();
    t3[Symbol.dispose]();
    await expect(pending).rejects.toMatchObject({ code: 'closed' });
    await expect(t3.whenConnected()).rejects.toMatchObject({ code: 'closed' });
  });
});

describe('SharedEventSource — on/once/onAny with { signal }', () => {
  it('unsubscribes when the signal aborts; an already-aborted signal never subscribes', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    const ac = new AbortController();
    const a: unknown[] = [], b: unknown[] = [], c: unknown[] = [], d: unknown[] = [];
    sse.on('m', (x) => a.push(x), { signal: ac.signal });
    sse.once('m', (x) => b.push(x), { signal: ac.signal });
    sse.onAny((x) => c.push(x), { signal: ac.signal });
    const dead = new AbortController();
    dead.abort();
    sse.on('m', (x) => d.push(x), { signal: dead.signal });
    s.push('event: m\nid: 1\ndata: 1\n\n');
    await until(() => expect(a).toEqual([1]));
    expect(b).toEqual([1]);
    ac.abort();
    s.push('event: m\nid: 2\ndata: 2\n\n');
    await new Promise((r) => setTimeout(r, 60));
    expect(a).toEqual([1]);
    expect(c).toEqual([1]);
    expect(d).toEqual([]);
  });
});

describe('SharedEventSource — onBatch()', () => {
  it('delivers bursts as arrays: by maxSize, by interval, and flushes the rest on unsubscribe', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    const batches: number[][] = [];
    const off = sse.onBatch<number>('n' as never, (b) => batches.push(b.map((x) => x.data as number)), { interval: 80, maxSize: 3 });
    let burst = '';
    for (let i = 1; i <= 7; i++) burst += `event: n\nid: ${i}\ndata: ${i}\n\n`;
    s.push(burst);
    await until(() => expect(batches).toEqual([[1, 2, 3], [4, 5, 6], [7]])); // 7 waited for the interval
    s.push('event: n\nid: 8\ndata: 8\n\nevent: n\nid: 9\ndata: 9\n\n');
    await until(() => expect(sse.latest('n')?.data).toBe(9));
    off(); // pending 8, 9 are not lost
    expect(batches[3]).toEqual([8, 9]);
    s.push('event: n\nid: 10\ndata: 10\n\n');
    await new Promise((r) => setTimeout(r, 150));
    expect(batches).toHaveLength(4);
  });
});

describe('SharedEventSource — onBatch() and dispose', () => {
  it('flushes the pending batch when the instance is disposed', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    const batches: unknown[][] = [];
    sse.onBatch('n', (b) => batches.push(b.map((x) => x.data)), { interval: 5000 });
    s.push('event: n\nid: 1\ndata: 1\n\n');
    await until(() => expect(sse.latest('n')?.data).toBe(1));
    sse[Symbol.dispose]();
    expect(batches).toEqual([[1]]);
  });
});

describe('SharedEventSource — onStale()', () => {
  it('flags a quiet event name and clears it when the event returns; stops on unsubscribe', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    const log: boolean[] = [];
    const off = sse.onStale('price', { after: 80 }, (v) => log.push(v));
    await until(() => expect(log).toEqual([true])); // never spoke: stale after 80 ms
    s.push('event: price\nid: 1\ndata: 1\n\n');
    await until(() => expect(log).toEqual([true, false]));
    await until(() => expect(log).toEqual([true, false, true])); // quiet again
    off();
    s.push('event: price\nid: 2\ndata: 2\n\n');
    await new Promise((r) => setTimeout(r, 150));
    expect(log).toEqual([true, false, true]);
    expect(() => sse.onStale('x', { after: 0 }, () => {})).toThrow(/positive/);
  });

  it('is stale at once when the newest event is already older than `after`', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    s.push('event: price\nid: 1\ndata: 1\n\n');
    await until(() => expect(sse.latest('price')?.data).toBe(1));
    await new Promise((r) => setTimeout(r, 70));
    const log: boolean[] = [];
    const off = sse.onStale('price', { after: 50 }, (v) => log.push(v));
    expect(log).toEqual([true]);
    off();
  });
});

describe('SharedEventSource — pause() / resume()', () => {
  it('holds the stream in every tab, resumes from Last-Event-ID, and survives a leader change and late joiners', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const s3 = sseResponse();
    const f = scriptedFetch([s1, s2, s3]);
    const ch = 'hold-1';
    const a = tab(f, {}, ch).sse;
    await a.connect();
    const b = tab(f, {}, ch).sse;
    await b.connect();
    await until(() => expect(b.connected).toBe(true));
    s1.push('event: m\nid: 1\ndata: 1\n\n');
    await until(() => expect(b.lastEventId).toBe('1'));

    b.pause(); // from a follower
    await until(() => expect(a.state).toBe('paused'));
    await until(() => expect(b.state).toBe('paused'));
    expect(a.paused && b.paused).toBe(true);
    expect(s1.cancelled).toBe(true);
    expect(f.calls).toHaveLength(1);

    const late = tab(f, {}, ch).sse; // joins while on hold
    await late.connect();
    await until(() => expect(late.state).toBe('paused'));
    expect(late.paused).toBe(true);
    a.reconnect(); // an explicit reconnect does not break the hold
    await new Promise((r) => setTimeout(r, 80));
    expect(f.calls).toHaveLength(1);

    a[Symbol.dispose](); // the leader leaves while on hold: the next leader must not connect
    await until(() => expect([b.tabRole, late.tabRole]).toContain('leader'));
    await new Promise((r) => setTimeout(r, 150));
    expect(f.calls).toHaveLength(1);
    expect(b.state).toBe('paused');

    late.resume();
    await until(() => expect(b.connected).toBe(true));
    expect(f.calls).toHaveLength(2);
    expect(f.calls[1]!.headers.get('last-event-id')).toBe('1');
    expect(b.paused).toBe(false);
  });
});

describe('SharedEventSource — onGap()', () => {
  it('reports skipped numeric ids once per jump, counts them, ignores resync and non-numeric ids', async () => {
    const s = sseResponse();
    const gaps: unknown[] = [];
    const { sse } = tab([s], { onGap: (g) => gaps.push(g) });
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    s.push('event: m\nid: 1\ndata: 1\n\nevent: m\nid: 2\ndata: 2\n\n'); // consecutive: fine
    s.push('event: m\nid: 5\ndata: 5\n\n'); // 3 and 4 never arrived
    await until(() => expect(gaps).toEqual([{ expected: 3, got: 5, missed: 2, event: 'm' }]));
    s.push('event: m\nid: 6\ndata: 6\n\n');
    s.push('event: resync\ndata: {}\n\nevent: m\nid: 100\ndata: 1\n\n'); // ids restarted: not a gap
    s.push('event: m\nid: abc\ndata: 1\n\nevent: m\nid: 101\ndata: 1\n\n');
    await until(() => expect(sse.lastEventId).toBe('101'));
    expect(gaps).toHaveLength(1);
    expect(sse.metrics.counters.gaps).toBe(1);
  });

  it('is off while server-side topics filter the ids, and a throwing handler is isolated', async () => {
    const s = sseResponse();
    const gaps: unknown[] = [];
    const { sse } = tab([s, sseResponse()], { topics: ['m'], onGap: (g) => gaps.push(g) });
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    s.push('event: m\nid: 1\ndata: 1\n\nevent: m\nid: 9\ndata: 9\n\n');
    await until(() => expect(sse.lastEventId).toBe('9'));
    expect(gaps).toEqual([]);

    const s2 = sseResponse();
    const t2 = tab([s2], { onGap: () => { throw new Error('boom'); } }).sse;
    await t2.connect();
    await until(() => expect(t2.connected).toBe(true));
    s2.push('event: m\nid: 1\ndata: 1\n\nevent: m\nid: 5\ndata: 5\n\n');
    await until(() => expect(t2.lastEventId).toBe('5')); // delivery went on
  });
});

describe('SharedEventSource — presence (tabCount / onTabsChange)', () => {
  it('counts the tabs sharing the connection as they join and leave, and forgets vanished ones', async () => {
    const f = scriptedFetch([sseResponse()]);
    const ch = 'presence-1';
    const o = { presence: true };
    const a = tab(f, o, ch).sse;
    const seen: number[] = [];
    a.onTabsChange((c) => seen.push(c));
    expect(a.tabCount).toBe(1);
    await a.connect();
    const b = tab(f, o, ch).sse;
    await b.connect();
    await until(() => expect(a.tabCount).toBe(2));
    await until(() => expect(b.tabCount).toBe(2)); // the newcomer learned about the existing tab
    const c = tab(f, o, ch).sse;
    await c.connect();
    await until(() => expect([a.tabCount, b.tabCount, c.tabCount]).toEqual([3, 3, 3]));
    b[Symbol.dispose]();
    await until(() => expect([a.tabCount, c.tabCount]).toEqual([2, 2]));
    expect(seen).toEqual([2, 3, 2]);

    (a as any).peers.set('ghost', Date.now() - 60_000); // a tab that crashed: never said goodbye
    (a as any).prunePeers();
    expect(a.tabCount).toBe(2);
    expect(seen.at(-1)).toBe(2);
  });

  it('is off by default: no traffic, tabCount is 1, and tabs without it are not counted', async () => {
    const f = scriptedFetch([sseResponse()]);
    const ch = 'presence-2';
    const a = tab(f, {}, ch).sse;
    const b = tab(f, { presence: true }, ch).sse;
    await a.connect();
    await b.connect();
    await new Promise((r) => setTimeout(r, 100));
    expect(a.tabCount).toBe(1);
    expect(b.tabCount).toBe(1); // alone among counting tabs
  });
});

describe('SharedEventSource — on() with { throttle }', () => {
  it('delivers the first event at once, then only the newest of each window; stops on unsubscribe', async () => {
    const s = sseResponse();
    const { sse } = tab([s]);
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    const got: number[] = [];
    const all: number[] = [];
    const off = sse.on('p', (x) => got.push(x as number), { throttle: 100 });
    sse.on('p', (x) => all.push(x as number));
    let burst = '';
    for (let i = 1; i <= 6; i++) burst += `event: p\nid: ${i}\ndata: ${i}\n\n`;
    s.push(burst);
    await until(() => expect(all).toHaveLength(6));
    expect(got).toEqual([1]); // 2..5 were superseded, 6 is waiting for the window to end
    await until(() => expect(got).toEqual([1, 6]));

    s.push('event: p\nid: 7\ndata: 7\n\nevent: p\nid: 8\ndata: 8\n\n');
    await until(() => expect(all).toHaveLength(8));
    off(); // the pending newest must not fire after unsubscribe
    await new Promise((r) => setTimeout(r, 200));
    expect(got).toEqual([1, 6]);
  });
});

describe('SharedEventSource — initial values', () => {
  it('seeds latest() until the first real event replaces it, without calling handlers', async () => {
    const s = sseResponse();
    const { sse } = tab([s], { initial: { price: { v: 42 }, $evil: 1 } });
    expect(sse.latest('price')).toEqual({ data: { v: 42 }, meta: { event: 'price', id: undefined, lastEventId: undefined, initial: true } });
    expect(sse.latest('$evil')).toBeUndefined(); // reserved names are not seedable
    const seen: unknown[] = [];
    sse.on('price', (d) => seen.push(d));
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    expect(seen).toEqual([]);
    s.push('event: price\nid: 1\ndata: {"v":43}\n\n');
    await until(() => expect(sse.latest('price')?.data).toEqual({ v: 43 }));
    expect(sse.latest('price')?.meta.initial).toBeUndefined();
    expect(seen).toEqual([{ v: 43 }]);
  });
});
