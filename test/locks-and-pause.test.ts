import { describe, it, expect, afterEach, vi } from 'vitest';
import { SharedEventSource } from '../src/SharedEventSource';
import type { PageVisibility, SharedEventSourceOptions } from '../src/types';
import { scriptedFetch, sseResponse, type FetchStep } from './helpers';
import { mockLocks } from './mocks/locks';

const URL_ = 'https://api.example.com/stream';
const open: SharedEventSource<any>[] = [];
let n = 0;
const until = (fn: () => void) => vi.waitFor(fn, { timeout: 3000, interval: 10 });

/** Controllable page visibility (one per fake tab). */
class FakeVisibility implements PageVisibility {
  hidden: boolean;
  private fns = new Set<() => void>();
  constructor(hidden = false) {
    this.hidden = hidden;
  }
  onChange(fn: () => void) {
    this.fns.add(fn);
    return () => this.fns.delete(fn);
  }
  set(hidden: boolean) {
    this.hidden = hidden;
    this.fns.forEach((f) => f());
  }
}

function group(steps: FetchStep[], base: SharedEventSourceOptions = {}) {
  const f = scriptedFetch(steps);
  const channel = `lp${++n}`;
  const locks = mockLocks();
  const mk = (opts: SharedEventSourceOptions = {}) => {
    const sse = new SharedEventSource(URL_, {
      fetch: f.fn,
      channelName: channel,
      locks,
      leaderPingTimeout: 60,
      reconnectBaseDelay: 20,
      ...base,
      ...opts,
    });
    open.push(sse);
    return sse;
  };
  return { f, locks, mk, channel };
}

afterEach(() => {
  while (open.length) open.pop()![Symbol.dispose]();
});

describe('election: Web Locks', () => {
  it('shares ONE connection and fans events out; leader found without any heartbeat timers', async () => {
    const s = sseResponse();
    // A broadcast election would wait the whole electionTimeout; with Web Locks it must not.
    // Huge window + generous bound: still catches that regression, immune to a slow/busy machine
    // (a tight wall-clock bound here was a flake source).
    const { f, mk } = group([s], { electionTimeout: 5000 });
    const a = mk();
    const b = mk();
    const c = mk();
    const t0 = Date.now();
    await Promise.all([a.connect(), b.connect(), c.connect()]);
    expect(Date.now() - t0).toBeLessThan(2500);
    expect([a, b, c].filter((t) => t.tabRole === 'leader')).toHaveLength(1);

    const got: unknown[][] = [[], [], []];
    [a, b, c].forEach((t, i) => t.on('m', (d) => got[i]!.push(d)));
    await until(() => expect(a.state).toBe('connected'));
    s.push('event: m\nid: 1\ndata: 7\n\n');
    await until(() => got.forEach((g) => expect(g).toEqual([7])));
    expect(f.mock).toHaveBeenCalledTimes(1);
  });

  it('hands over instantly when the leader tab goes away, resuming from Last-Event-ID without dupes', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const { f, mk } = group([s1, s2]);
    const a = mk();
    const b = mk();
    await a.connect();
    await b.connect();
    expect(a.tabRole).toBe('leader');

    const got: unknown[] = [];
    b.on('m', (d) => got.push(d));
    await until(() => expect(a.connected).toBe(true));
    s1.push('event: m\nid: 5\ndata: 1\n\n');
    await until(() => expect(got).toEqual([1]));

    a.disconnect();
    await until(() => expect(b.tabRole).toBe('leader'));
    await until(() => expect(f.calls).toHaveLength(2));
    expect(f.calls[1]!.headers.get('last-event-id')).toBe('5');
    await until(() => expect(b.connected).toBe(true));
    s2.push('event: m\nid: 5\ndata: 1\n\nevent: m\nid: 6\ndata: 2\n\n');
    await until(() => expect(got).toEqual([1, 2]));
  });

  it('election:"locks" without the API throws; "auto" falls back to BroadcastChannel', async () => {
    vi.stubGlobal('navigator', {});
    try {
      expect(() => new SharedEventSource(URL_, { election: 'locks' })).toThrow(/Web Locks/);
      const sse = new SharedEventSource(URL_, {
        election: 'auto',
        channelName: `fb${++n}`,
        electionTimeout: 20,
        fetch: scriptedFetch([sseResponse()]).fn,
      });
      open.push(sse);
      await sse.connect();
      expect(sse.tabRole).toBe('leader');
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('a dead-stream leader is replaced when another tab becomes active (steal)', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const { f, mk } = group([s1, s2], { heartbeatTimeout: 0 });
    const a = mk();
    const b = mk();
    await a.connect();
    await b.connect();
    await until(() => expect(a.connected).toBe(true));
    // Leader's stream silently dies: connection object reports itself unhealthy.
    (a as any).coordinator.setHealthCheck(() => false);
    await (b as any).coordinator.verifyLeader();
    await until(() => expect(b.tabRole).toBe('leader'));
    await until(() => expect(a.tabRole).toBe('follower'));
    await until(() => expect(f.calls).toHaveLength(2));
  });
});

describe('pauseWhenHidden', () => {
  it('is OFF by default: a hidden tab keeps its stream', async () => {
    const vis = new FakeVisibility(true);
    const { f, mk } = group([sseResponse()]);
    const a = mk({ pageVisibility: vis });
    await a.connect();
    await new Promise((r) => setTimeout(r, 400));
    expect(a.state).toBe('connected');
    expect(f.calls).toHaveLength(1);
  });

  it('closes the stream when the only tab stays hidden, and resumes from Last-Event-ID when it is shown', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const vis = new FakeVisibility(false);
    const { f, mk } = group([s1, s2]);
    const a = mk({ pageVisibility: vis, pauseWhenHidden: 80 });
    const states: string[] = [];
    a.onStateChange((s) => states.push(s));
    await a.connect();
    await until(() => expect(a.connected).toBe(true));
    s1.push('id: 9\ndata: x\n\n');
    await until(() => expect(a.lastEventId).toBe('9'));

    vis.set(true); // hidden
    await until(() => expect(a.state).toBe('paused'));
    expect(s1.cancelled).toBe(true);
    await new Promise((r) => setTimeout(r, 400));
    expect(f.calls).toHaveLength(1); // stays paused — no reconnect loop

    vis.set(false); // shown
    await until(() => expect(a.connected).toBe(true));
    expect(f.calls).toHaveLength(2);
    expect(f.calls[1]!.headers.get('last-event-id')).toBe('9');
    expect(states).toContain('paused');
  });

  it('does not pause before the delay, and cancels if the tab is shown in time', async () => {
    const vis = new FakeVisibility(false);
    const { f, mk } = group([sseResponse()]);
    const a = mk({ pageVisibility: vis, pauseWhenHidden: 300 });
    await a.connect();
    await until(() => expect(a.connected).toBe(true));
    vis.set(true);
    await new Promise((r) => setTimeout(r, 150));
    expect(a.state).toBe('connected');
    vis.set(false);
    await new Promise((r) => setTimeout(r, 500));
    expect(a.state).toBe('connected');
    expect(f.calls).toHaveLength(1);
  });

  it('keeps streaming while ANY tab is visible (hidden leader, visible follower)', async () => {
    const lv = new FakeVisibility(false);
    const fv = new FakeVisibility(false);
    const { f, mk } = group([sseResponse(), sseResponse()]);
    const leader = mk({ pageVisibility: lv, pauseWhenHidden: 60 });
    await leader.connect();
    const follower = mk({ pageVisibility: fv, pauseWhenHidden: 60 });
    await follower.connect();
    expect(leader.tabRole).toBe('leader');
    await until(() => expect(leader.connected).toBe(true));

    lv.set(true); // leader hidden, follower still visible
    await new Promise((r) => setTimeout(r, 600)); // several pause periods
    expect(leader.state).toBe('connected');
    expect(f.calls).toHaveLength(1);

    fv.set(true); // now everyone is hidden
    await until(() => expect(leader.state).toBe('paused'));
    await until(() => expect(follower.state).toBe('paused')); // followers see it too
  });

  it('a follower becoming visible wakes the paused leader', async () => {
    const lv = new FakeVisibility(true);
    const fv = new FakeVisibility(true);
    const { f, mk } = group([sseResponse(), sseResponse()]);
    const leader = mk({ pageVisibility: lv, pauseWhenHidden: 50 });
    await leader.connect();
    const follower = mk({ pageVisibility: fv, pauseWhenHidden: 50 });
    await follower.connect();
    await until(() => expect(leader.state).toBe('paused'));

    fv.set(false);
    await until(() => expect(leader.connected).toBe(true));
    expect(f.calls).toHaveLength(2);
    await until(() => expect(follower.state).toBe('connected'));
  });

  it('a NEW hidden leader (no memory of other tabs) asks first, and does not pause a stream a visible tab is watching', async () => {
    const va = new FakeVisibility(true); // A: leader, hidden
    const vb = new FakeVisibility(true); // B: hidden follower — next in the lock queue
    const vc = new FakeVisibility(false); // C: visible follower
    const { f, mk } = group([sseResponse(), sseResponse()]);
    const a = mk({ pageVisibility: va, pauseWhenHidden: 60 });
    await a.connect();
    const b = mk({ pageVisibility: vb, pauseWhenHidden: 60 });
    await b.connect();
    const c = mk({ pageVisibility: vc, pauseWhenHidden: 60 });
    await c.connect();
    await new Promise((r) => setTimeout(r, 300));
    expect(a.state).toBe('connected'); // C is watching

    a.disconnect(); // B becomes leader; it never heard C announce itself
    await until(() => expect(b.tabRole).toBe('leader'));
    await until(() => expect(f.calls).toHaveLength(2));
    await new Promise((r) => setTimeout(r, 600)); // several pause periods + gather windows
    expect(b.state).toBe('connected');
    expect(c.state).toBe('connected');

    vc.set(true); // C hides too → now everybody is hidden
    await until(() => expect(b.state).toBe('paused'));
  });

  it('a visible tab that closes stops counting as visible', async () => {
    const lv = new FakeVisibility(true);
    const fv = new FakeVisibility(false);
    const { mk } = group([sseResponse()]);
    const leader = mk({ pageVisibility: lv, pauseWhenHidden: 50 });
    await leader.connect();
    const follower = mk({ pageVisibility: fv, pauseWhenHidden: 50 });
    await follower.connect();
    await new Promise((r) => setTimeout(r, 300));
    expect(leader.state).toBe('connected'); // follower is watching
    follower.disconnect();
    await until(() => expect(leader.state).toBe('paused'));
  });

  it('a new leader that is hidden pauses again; manual reconnect() wakes a paused stream', async () => {
    const vis = new FakeVisibility(true);
    const { f, mk } = group([sseResponse(), sseResponse()]);
    const a = mk({ pageVisibility: vis, pauseWhenHidden: 40 });
    await a.connect();
    await until(() => expect(a.state).toBe('paused'));
    a.reconnect();
    await until(() => expect(a.connected).toBe(true));
    expect(f.calls).toHaveLength(2);
    await until(() => expect(a.state).toBe('paused')); // still hidden → pauses again
  });

  it('a paused leader still passes health checks (no needless takeover)', async () => {
    const lv = new FakeVisibility(true);
    const fv = new FakeVisibility(true);
    const { f, mk } = group([sseResponse()]);
    const leader = mk({ pageVisibility: lv, pauseWhenHidden: 40 });
    await leader.connect();
    const follower = mk({ pageVisibility: fv, pauseWhenHidden: 40 });
    await follower.connect();
    await until(() => expect(leader.state).toBe('paused'));
    await (follower as any).coordinator.verifyLeader();
    expect(leader.tabRole).toBe('leader');
    expect(follower.tabRole).toBe('follower');
    expect(f.calls).toHaveLength(1);
  });
});
