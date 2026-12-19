import { describe, it, expect, afterEach, vi } from 'vitest';
import { MessageBus } from '../src/MessageBus';
import { LockCoordinator } from '../src/LockCoordinator';
import { mockLocks } from './mocks/locks';

const disposables: Disposable[] = [];
let n = 0;

function make(locks: ReturnType<typeof mockLocks>, channel: string, pingTimeout = 60) {
  const id = `tab${++n}`;
  const bus = new MessageBus(channel, id);
  const c = new LockCoordinator(bus, id, `lock:${channel}`, { locks, leaderPingTimeout: pingTimeout });
  const events: string[] = [];
  c.onBecomeLeader(() => events.push('lead'));
  c.onLoseLeadership(() => events.push('lose'));
  disposables.push(c, bus);
  return { c, bus, events };
}
const until = (fn: () => void) => vi.waitFor(fn, { timeout: 2000, interval: 5 });

afterEach(() => {
  while (disposables.length) disposables.pop()![Symbol.dispose]();
});

describe('LockCoordinator', () => {
  it('exactly one of many tabs becomes leader (no split-brain)', async () => {
    const locks = mockLocks();
    const tabs = [make(locks, 'one'), make(locks, 'one'), make(locks, 'one'), make(locks, 'one')];
    await Promise.all(tabs.map((t) => t.c.elect()));
    expect(tabs.filter((t) => t.c.isLeader)).toHaveLength(1);
    expect(locks.queued('lock:one')).toBe(3);
  });

  it('elect() resolves immediately for followers (does not wait for the lock)', async () => {
    const locks = mockLocks();
    const a = make(locks, 'two');
    const b = make(locks, 'two');
    await a.c.elect();
    await expect(Promise.race([b.c.elect().then(() => 'done'), new Promise((r) => setTimeout(() => r('hung'), 200))])).resolves.toBe('done');
  });

  it('next queued tab becomes leader immediately when the leader releases — no timeout', async () => {
    const locks = mockLocks();
    const a = make(locks, 'three');
    const b = make(locks, 'three');
    const c = make(locks, 'three');
    await a.c.elect();
    await b.c.elect();
    await c.c.elect();
    const t0 = Date.now();
    a.c.abdicate();
    expect(a.c.isLeader).toBe(false);
    expect(a.events).toEqual(['lead', 'lose']);
    await until(() => expect([b, c].filter((t) => t.c.isLeader)).toHaveLength(1));
    expect(Date.now() - t0).toBeLessThan(100); // vs 5 s heartbeat timeout with BroadcastChannel election
  });

  it('dispose of the leader hands over; a disposed tab never regains leadership', async () => {
    const locks = mockLocks();
    const a = make(locks, 'four');
    const b = make(locks, 'four');
    await a.c.elect();
    await b.c.elect();
    a.c[Symbol.dispose]();
    await until(() => expect(b.c.isLeader).toBe(true));
    expect(a.c.isLeader).toBe(false);
    expect(locks.held('lock:four')).toBe(true);
  });

  it('a follower that disposes while queued leaves the queue', async () => {
    const locks = mockLocks();
    const a = make(locks, 'five');
    const b = make(locks, 'five');
    await a.c.elect();
    await b.c.elect();
    expect(locks.queued('lock:five')).toBe(1);
    b.c[Symbol.dispose]();
    expect(locks.queued('lock:five')).toBe(0);
    a.c.abdicate();
    await new Promise((r) => setTimeout(r, 30));
    expect(b.c.isLeader).toBe(false);
  });

  it('abdicate() does not re-queue the abdicating tab (until elect() again)', async () => {
    const locks = mockLocks();
    const a = make(locks, 'six');
    await a.c.elect();
    a.c.abdicate();
    await new Promise((r) => setTimeout(r, 30));
    expect(a.c.isLeader).toBe(false);
    expect(locks.held('lock:six')).toBe(false);
    await a.c.elect(); // e.g. pageshow from bfcache
    expect(a.c.isLeader).toBe(true);
  });

  it('verifyLeader steals the lock from a leader that does not answer pings', async () => {
    const locks = mockLocks();
    const zombie = make(locks, 'seven');
    const active = make(locks, 'seven');
    zombie.c.setHealthCheck(() => false); // JS alive, stream dead → stays silent
    await zombie.c.elect();
    await active.c.elect();
    expect(zombie.c.isLeader).toBe(true);

    await active.c.verifyLeader();
    expect(active.c.isLeader).toBe(true);
    await until(() => expect(zombie.c.isLeader).toBe(false));
    expect(zombie.events).toEqual(['lead', 'lose']);
    expect(active.events).toEqual(['lead']);
  });

  it('a stolen leader re-queues, so it can lead again later', async () => {
    const locks = mockLocks();
    const zombie = make(locks, 'eight');
    const active = make(locks, 'eight');
    zombie.c.setHealthCheck(() => false);
    await zombie.c.elect();
    await active.c.elect();
    await active.c.verifyLeader();
    await until(() => expect(locks.queued('lock:eight')).toBe(1));
    active.c.abdicate();
    await until(() => expect(zombie.c.isLeader).toBe(true));
  });

  it('verifyLeader leaves a healthy leader alone', async () => {
    const locks = mockLocks();
    const a = make(locks, 'nine');
    const b = make(locks, 'nine');
    a.c.setHealthCheck(() => true);
    await a.c.elect();
    await b.c.elect();
    await b.c.verifyLeader();
    expect(a.c.isLeader).toBe(true);
    expect(b.c.isLeader).toBe(false);
  });

  it('leader verifyLeader fires onLeaderUnhealthy when its own check fails', async () => {
    const locks = mockLocks();
    const a = make(locks, 'ten');
    const fn = vi.fn();
    a.c.onLeaderUnhealthy(fn);
    a.c.setHealthCheck(() => false);
    await a.c.elect();
    await a.c.verifyLeader();
    expect(fn).toHaveBeenCalledTimes(1);
    expect(a.c.isLeader).toBe(true); // reconnect, not hand-off
  });

  it('throws a clear error without the Web Locks API', () => {
    const bus = new MessageBus('x', 'x');
    disposables.push(bus);
    vi.stubGlobal('navigator', {});
    try {
      expect(() => new LockCoordinator(bus, 'x', 'l')).toThrow(/Web Locks/);
    } finally {
      vi.unstubAllGlobals();
    }
  });
});
