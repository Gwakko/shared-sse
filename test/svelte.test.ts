import { describe, it, expect, afterEach, vi } from 'vitest';
import { get } from 'svelte/store';
import { SharedEventSource } from '../src/SharedEventSource';
import { getSharedEventSource, sseAuth, sseEvent, sseStatus } from '../src/adapters/svelte';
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

  it('sseStatus() follows state and role', async () => {
    const f = scriptedFetch([sseResponse(), sseResponse()]);
    const { sse } = make(undefined, { fetch: f.fn });
    const status = sseStatus(sse);
    const states: string[] = [];
    const unsub = status.subscribe((v) => states.push(`${v.state}/${v.tabRole}`));
    await sse.connect();
    await until(() => expect(get(status)).toEqual({ state: 'connected', tabRole: 'leader' }));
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
