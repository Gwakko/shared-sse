import { describe, it, expect, afterEach, vi } from 'vitest';
import { EnvironmentInjector, Injector, createEnvironmentInjector, runInInjectionContext } from '@angular/core';
import {
  SHARED_EVENT_SOURCE,
  injectSharedEventSource,
  provideSharedEventSource,
  sse$,
  sseAuth,
  sseEvent,
  sseList,
  sseStatus,
} from '../src/adapters/angular';
import { scriptedFetch, sseResponse } from './helpers';

const until = (fn: () => void) => vi.waitFor(fn, { timeout: 3000, interval: 10 });
let n = 0;
const injectors: EnvironmentInjector[] = [];

function app(f: ReturnType<typeof scriptedFetch>, opts: Record<string, unknown> = {}) {
  const root = createEnvironmentInjector(
    [provideSharedEventSource('https://api.example.com/stream', { server: true, fetch: f.fn, channelName: `ng${++n}`, election: 'broadcast', electionTimeout: 20, ...opts })],
    Injector.create({ providers: [] }) as unknown as EnvironmentInjector,
  );
  injectors.push(root);
  return root;
}

afterEach(() => {
  while (injectors.length) injectors.pop()!.destroy();
});

describe('Angular adapter', () => {
  it('provides ONE instance per injector, connects it, and disposes it when the injector is destroyed', async () => {
    const s = sseResponse();
    const f = scriptedFetch([s]);
    const root = app(f);
    const a = root.get(SHARED_EVENT_SOURCE);
    expect(runInInjectionContext(root, () => injectSharedEventSource())).toBe(a);
    await until(() => expect(a.connected).toBe(true));
    expect(f.calls).toHaveLength(1);
    root.destroy();
    injectors.length = 0;
    await until(() => expect(s.cancelled).toBe(true));
  });

  it('sseEvent() starts from the current value for a component created late', async () => {
    const s = sseResponse();
    const root = app(scriptedFetch([s]));
    const sse = root.get(SHARED_EVENT_SOURCE);
    await until(() => expect(sse.connected).toBe(true));
    s.push('event: price\nid: 1\ndata: 42\n\n');
    await until(() => expect(sse.latest('price')?.data).toBe(42));
    const sig = runInInjectionContext(root, () => sseEvent<number>('price'));
    expect(sig()).toBe(42);
  });

  it('sseList() is a capped list signal fed per burst', async () => {
    const s = sseResponse();
    const root = app(scriptedFetch([s]));
    const sse = root.get(SHARED_EVENT_SOURCE);
    await until(() => expect(sse.connected).toBe(true));
    const list = runInInjectionContext(root, () => sseList<number>('n', { max: 2, interval: 20 }));
    expect(list()).toEqual([]);
    s.push('event: n\nid: 1\ndata: 1\n\nevent: n\nid: 2\ndata: 2\n\nevent: n\nid: 3\ndata: 3\n\n');
    await until(() => expect(list()).toEqual([2, 3]));
  });

  it('sseEvent() is a readonly signal with the latest value and runs the callback', async () => {
    const s = sseResponse();
    const root = app(scriptedFetch([s]));
    const seen: unknown[] = [];
    const sig = runInInjectionContext(root, () => sseEvent<{ id: number }>('order', (d) => seen.push(d.id)));
    expect(sig()).toBeUndefined();
    await until(() => expect(root.get(SHARED_EVENT_SOURCE).connected).toBe(true));
    s.push('event: order\nid: 1\ndata: {"id":1}\n\nevent: order\nid: 2\ndata: {"id":2}\n\n');
    await until(() => expect(sig()).toEqual({ id: 2 }));
    expect(seen).toEqual([1, 2]);
    expect('set' in sig).toBe(false);
  });

  it('sseStatus() tracks the state and reconnect() works', async () => {
    const f = scriptedFetch([sseResponse(), sseResponse()]);
    const root = app(f);
    const st = runInInjectionContext(root, () => sseStatus());
    await until(() => expect(st.state()).toBe('connected'));
    expect(st.tabRole()).toBe('leader');
    st.reconnect();
    await until(() => expect(f.calls).toHaveLength(2));
  });

  it('sseAuth() reflects authenticate()/deauthenticate()', async () => {
    const f = scriptedFetch([sseResponse(), sseResponse()]);
    const root = app(f, { auth: () => 'tok' });
    const a = runInInjectionContext(root, () => sseAuth());
    expect(a.authenticated()).toBe(true);
    a.deauthenticate();
    expect(a.authenticated()).toBe(false);
    a.authenticate('again');
    expect(a.authenticated()).toBe(true);
  });

  it('sse$() is an Observable: subscribe adds the handler, unsubscribe removes it', async () => {
    const s = sseResponse();
    const root = app(scriptedFetch([s]), { autoTopics: true });
    const sse = root.get(SHARED_EVENT_SOURCE);
    const got: unknown[] = [];
    const sub = runInInjectionContext(root, () => sse$<number>('n')).subscribe(({ data, meta }) => got.push([data, meta.id]));
    expect(sse.topics).toEqual(['n']); // autoTopics sees the handler
    await until(() => expect(sse.connected).toBe(true));
    s.push('event: n\nid: 9\ndata: 5\n\n');
    await until(() => expect(got).toEqual([[5, '9']]));
    sub.unsubscribe();
    expect(sse.topics).toEqual([]);
  });

  it('component-level signals stop listening when their DestroyRef is destroyed', async () => {
    const s = sseResponse();
    const root = app(scriptedFetch([s]));
    const child = createEnvironmentInjector([], root);
    const sig = runInInjectionContext(child, () => sseEvent<number>('v'));
    await until(() => expect(root.get(SHARED_EVENT_SOURCE).connected).toBe(true));
    s.push('event: v\ndata: 1\n\n');
    await until(() => expect(sig()).toBe(1));
    child.destroy();
    s.push('event: v\ndata: 2\n\n');
    await new Promise((r) => setTimeout(r, 80));
    expect(sig()).toBe(1);
  });
});
