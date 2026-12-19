import { describe, it, expect, afterEach } from 'vitest';
import { MessageBus } from '../src/MessageBus';
import { TabCoordinator } from '../src/TabCoordinator';

const disposables: Disposable[] = [];
let n = 0;

/** Coordinator with a FIXED tabId so the tie-break order is deterministic. */
function make(channel: string, tabId: string, opts: { electionTimeout?: number; heartbeatInterval?: number } = {}) {
  const bus = new MessageBus(channel, tabId);
  const c = new TabCoordinator(bus, tabId, { electionTimeout: 40, heartbeatInterval: 30, leaderTimeout: 400, leaderPingTimeout: 60, ...opts });
  const events: string[] = [];
  c.onBecomeLeader(() => events.push('lead'));
  c.onLoseLeadership(() => events.push('lose'));
  disposables.push(c, bus);
  return { c, bus, events };
}
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const leaders = (...ts: { c: TabCoordinator }[]) => ts.filter((t) => t.c.isLeader).length;

afterEach(() => {
  while (disposables.length) disposables.pop()![Symbol.dispose]();
});

describe('TabCoordinator — staggered elections never produce two leaders', () => {
  // The old tie-break only worked when BOTH candidates were already electing at the
  // moment the other's ELECTION arrived. A tab starting a few ms later missed it.
  for (const [firstId, laterId, label] of [
    ['a', 'b', 'lower id starts first, higher id starts later'],
    ['b', 'a', 'higher id starts first, lower id starts later'],
  ] as const) {
    for (const stagger of [3, 10, 25]) {
      it(`${label} (+${stagger} ms) → exactly one leader`, async () => {
        const ch = `tc${++n}`;
        const first = make(ch, firstId);
        const later = make(ch, laterId);
        const p1 = first.c.elect();
        await sleep(stagger);
        const p2 = later.c.elect();
        await Promise.all([p1, p2]);
        await sleep(250); // plenty of heartbeats: a surviving split would be visible
        expect(leaders(first, later)).toBe(1);
        // deterministic winner: the lowest tabId
        expect((firstId < laterId ? first : later).c.isLeader).toBe(true);
      });
    }
  }

  // A tab opened mid-election: its BroadcastChannel did not exist when the first
  // ELECTION was posted, so it can never hear it. Only a direct reply can tell it.
  for (const [firstId, laterId, label] of [
    ['a', 'b', 'lower id first, higher id opens later'],
    ['b', 'a', 'higher id first, lower id opens later'],
  ] as const) {
    for (const stagger of [5, 20, 40]) {
      it(`channel created mid-election: ${label} (+${stagger} ms) → exactly one leader`, async () => {
        const ch = `tc${++n}`;
        const first = make(ch, firstId, { electionTimeout: 80 });
        const p1 = first.c.elect();
        await sleep(stagger);
        const later = make(ch, laterId, { electionTimeout: 80 }); // channel born now
        const p2 = later.c.elect();
        await Promise.all([p1, p2]);
        await sleep(250);
        expect(leaders(first, later)).toBe(1);
        expect((firstId < laterId ? first : later).c.isLeader).toBe(true);
        // and the loser never even briefly led (no wasted second connection)
        expect((firstId < laterId ? later : first).events).not.toContain('lead');
      });
    }
  }

  it('a candidate\'s addressed REJECT does not make unrelated candidates yield', async () => {
    const ch = `tc${++n}`;
    const a = make(ch, 'a', { electionTimeout: 80 });
    const c = make(ch, 'c', { electionTimeout: 80 });
    const b = make(ch, 'b', { electionTimeout: 80 });
    const pa = a.c.elect(); // a < b < c, all racing
    await sleep(10);
    const pc = c.c.elect(); // c is told by a ("to: c")…
    const pb = b.c.elect(); // …and b by a ("to: b"); neither reply may make a yield
    await Promise.all([pa, pb, pc]);
    await sleep(200);
    expect(a.c.isLeader).toBe(true);
    expect(leaders(a, b, c)).toBe(1);
  });

  it('three tabs staggered across the window still elect exactly one (the lowest id)', async () => {
    const ch = `tc${++n}`;
    const tabs = [make(ch, 'c'), make(ch, 'a'), make(ch, 'b')];
    const ps: Promise<void>[] = [];
    for (const t of tabs) {
      ps.push(t.c.elect());
      await sleep(8);
    }
    await Promise.all(ps);
    await sleep(250);
    expect(leaders(...tabs)).toBe(1);
    expect(tabs[1]!.c.isLeader).toBe(true); // 'a'
  });
});

describe('TabCoordinator — a split that does happen heals itself', () => {
  it('two leaders → the higher tabId steps down when it hears the other\'s heartbeat', async () => {
    const ch = `tc${++n}`;
    const a = make(ch, 'a');
    const b = make(ch, 'b');
    // Force a split-brain the election can't prevent (e.g. one tab was frozen mid-election).
    (a.c as any).becomeLeader();
    (b.c as any).becomeLeader();
    expect(leaders(a, b)).toBe(2);
    await sleep(200);
    expect(leaders(a, b)).toBe(1);
    expect(a.c.isLeader).toBe(true);
    expect(b.events).toEqual(['lead', 'lose']);
    expect(a.events).toEqual(['lead']);
  });

  it('the demoted tab keeps watching: it takes over if the winner later disappears', async () => {
    const ch = `tc${++n}`;
    const a = make(ch, 'a');
    const b = make(ch, 'b');
    (a.c as any).becomeLeader();
    (b.c as any).becomeLeader();
    await sleep(150);
    expect(b.c.isLeader).toBe(false);
    a.c[Symbol.dispose](); // winner dies → ABDICATE → b must pick it up
    await sleep(200);
    expect(b.c.isLeader).toBe(true);
  });

  it('a lone leader is unaffected by its own heartbeats', async () => {
    const ch = `tc${++n}`;
    const a = make(ch, 'a');
    await a.c.elect();
    await sleep(150);
    expect(a.c.isLeader).toBe(true);
    expect(a.events).toEqual(['lead']);
  });
});

describe('TabCoordinator — STEP_DOWN', () => {
  it('a demoted leader keeps watching: with nobody else leading it takes over again', async () => {
    const ch = `tc${++n}`;
    const a = make(ch, 'a');
    await a.c.elect();
    expect(a.c.isLeader).toBe(true);
    // A tab that is not a coordinator (e.g. one that crashed right after asking) steps the leader down.
    const other = new MessageBus(ch, 'zz');
    disposables.push(other);
    other.publish('coord:step-down' as any, { tabId: 'zz' });
    await sleep(20);
    expect(a.events).toEqual(['lead', 'lose']);
    // Without startLeaderCheck() nobody would ever lead again.
    await sleep(1500);
    expect(a.c.isLeader).toBe(true);
    expect(a.events).toEqual(['lead', 'lose', 'lead']);
  });
});
