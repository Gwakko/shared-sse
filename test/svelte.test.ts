import { describe, it, expect, afterEach, vi } from 'vitest';
import { get } from 'svelte/store';
import { SharedEventSource } from '../src/SharedEventSource';
import { getSharedEventSource, sseAuth, sseEvent, sseList, sseStale, sseStatus, sseTabCount } from '../src/adapters/svelte';
import { scriptedFetch, sseResponse } from './helpers';

const until = (fn: () => void) => vi.waitFor(fn, { timeout: 3000, interval: 10 });
let n = 0;
const open: SharedEventSource[] = [];

function make(steps = [sseResponse()], opts: Record<string, unknown> = {}) {
  const f = scriptedFetch(steps);
  const sse = new SharedEventSource('https://api.example.com/stream', { fetch: f.fn, channelName: `sv${++n}`, election: 'broadcast', electionTimeout: 20, ...opts });
  open.push(sse);
  return { sse, f, steps };
}
afterEach(() => {
  while (open.length) open.pop()![Symbol.dispose]();
});

describe('Svelte adapter', () => {
  it('sseEvent() is a store: latest value, handler only while subscribed (autoTopics follows it)', async () => {
    const s = sseResponse();
    const { sse, f } = make([sseResponse(), s], { autoTopics: true });
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    const store = sseEvent<{ id: number }>('order', sse);
    expect(sse.topics).toEqual([]); // nobody displays it yet
    const seen: unknown[] = [];
    const unsub = store.subscribe((v) => seen.push(v));
    expect(sse.topics).toEqual(['order']);
    expect(seen).toEqual([undefined]);
    await until(() => expect(f.calls).toHaveLength(2)); // growing the topic set reopened the stream
    await until(() => expect(sse.connected).toBe(true));
    s.push('event: order\nid: 1\ndata: {"id":1}\n\n');
    await until(() => expect(get(store)).toEqual({ id: 1 }));
    unsub();
    expect(sse.topics).toEqual([]);
  });

  it('sseEvent() starts from the current value for a component that mounts late', async () => {
    const s = sseResponse();
    const { sse } = make([s]);
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    s.push('event: price\nid: 1\ndata: 42\n\n');
    await until(() => expect(sse.latest('price')?.data).toBe(42));
    expect(get(sseEvent<number>('price', sse))).toBe(42);
  });

  it('sseList() collects events into a capped list, one update per burst', async () => {
    const s = sseResponse();
    const { sse } = make([s]);
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    const updates: number[][] = [];
    const unsub = sseList<number>('n', { max: 3, interval: 20 }, sse).subscribe((l) => updates.push([...l]));
    s.push('event: n\nid: 1\ndata: 1\n\nevent: n\nid: 2\ndata: 2\n\nevent: n\nid: 3\ndata: 3\n\nevent: n\nid: 4\ndata: 4\n\n');
    await until(() => expect(updates.at(-1)).toEqual([2, 3, 4]));
    expect(updates).toEqual([[], [2, 3, 4]]);
    unsub();
    const newest: number[][] = [];
    sseList<number>('n', { newestFirst: true, max: 2, interval: 20 }, sse).subscribe((l) => newest.push([...l]));
    s.push('event: n\nid: 5\ndata: 5\n\nevent: n\nid: 6\ndata: 6\n\nevent: n\nid: 7\ndata: 7\n\n');
    await until(() => expect(newest.at(-1)).toEqual([7, 6]));
  });

  it('sseStale() is true while the event is quiet', async () => {
    const s = sseResponse();
    const { sse } = make([s]);
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    const seen: boolean[] = [];
    const unsub = sseStale('price', 60, sse).subscribe((v) => seen.push(v));
    await until(() => expect(seen).toEqual([false, true]));
    s.push('event: price\nid: 1\ndata: 1\n\n');
    await until(() => expect(seen.slice(0, 3)).toEqual([false, true, false]));
    unsub();
  });

  it('sseTabCount() follows the tabs that share the connection', async () => {
    const f = scriptedFetch([sseResponse()]);
    const o = { fetch: f.fn, channelName: `sv${++n}`, election: 'broadcast' as const, electionTimeout: 20, presence: true };
    const a = new SharedEventSource('https://api.example.com/stream', o);
    const b = new SharedEventSource('https://api.example.com/stream', o);
    open.push(a, b);
    const counts: number[] = [];
    const unsub = sseTabCount(a).subscribe((c) => counts.push(c));
    await a.connect();
    await b.connect();
    await until(() => expect(get(sseTabCount(a))).toBe(2));
    b[Symbol.dispose]();
    await until(() => expect(get(sseTabCount(a))).toBe(1));
    expect(counts).toEqual([1, 2, 1]);
    unsub();
  });

  it('sseStatus() follows state and role', async () => {
    const f = scriptedFetch([sseResponse(), sseResponse()]);
    const { sse } = make(undefined, { fetch: f.fn });
    const status = sseStatus(sse);
    const states: string[] = [];
    const unsub = status.subscribe((v) => states.push(`${v.state}/${v.tabRole}`));
    await sse.connect();
    await until(() => expect(get(status)).toEqual({ state: 'connected', tabRole: 'leader', paused: false }));
    sse.pause();
    await until(() => expect(get(status)).toEqual({ state: 'paused', tabRole: 'leader', paused: true }));
    sse.resume();
    await until(() => expect(get(status).paused).toBe(false));
    expect(states[0]).toBe('idle/follower');
    unsub();
  });

  it('sseAuth() follows authenticate()/deauthenticate()', async () => {
    const { sse } = make([sseResponse(), sseResponse(), sseResponse()], { auth: () => 't' });
    const auth = sseAuth(sse);
    const seen: boolean[] = [];
    const unsub = auth.subscribe((v) => seen.push(v));
    sse.deauthenticate();
    sse.authenticate('x');
    expect(seen).toEqual([true, false, true]);
    unsub();
  });

  it('getSharedEventSource() explains itself outside of a provider', () => {
    expect(() => getSharedEventSource()).toThrow();
  });
});
