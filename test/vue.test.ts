import { describe, it, expect, afterEach, vi } from 'vitest';
import { createApp, effectScope, type App, type EffectScope } from 'vue';
import { createSharedEventSource, useSharedEventSource, useSseEvent, useSseList, useSseStale, useSseStatus, useSseTabCount } from '../src/adapters/vue';
import { scriptedFetch, sseResponse } from './helpers';

const until = (fn: () => void) => vi.waitFor(fn, { timeout: 3000, interval: 10 });
let n = 0;
const apps: App[] = [];
const scopes: EffectScope[] = [];

function setup() {
  const s = sseResponse();
  const f = scriptedFetch([s]);
  const app = createApp({ render: () => null });
  app.use(createSharedEventSource('https://api.example.com/stream', { server: true, fetch: f.fn, channelName: `vue${++n}`, election: 'broadcast', electionTimeout: 20 }));
  apps.push(app);
  /** Run a composable the way a component's setup() would: inside the app context and an effect scope. */
  const run = <T>(fn: () => T): T => {
    const scope = effectScope();
    scopes.push(scope);
    return app.runWithContext(() => scope.run(fn)!);
  };
  const sse = run(() => useSharedEventSource());
  return { s, f, run, sse, app };
}

afterEach(() => {
  while (scopes.length) scopes.pop()!.stop();
  while (apps.length) apps.pop()!.unmount();
});

describe('Vue adapter', () => {
  it('useSharedEventSource() fails clearly without the plugin', () => {
    const app = createApp({ render: () => null });
    expect(() => app.runWithContext(() => useSharedEventSource())).toThrow(/install the plugin/);
  });

  it('useSseEvent() is a ref of the latest value, starts from the current one, runs the callback and stops with the scope', async () => {
    const { s, run, sse } = setup();
    await until(() => expect(sse.connected).toBe(true));
    const seen: unknown[] = [];
    const price = run(() => useSseEvent<number>('price', (d) => seen.push(d)));
    expect(price.value).toBeUndefined();
    s.push('event: price\nid: 1\ndata: 41\n\nevent: price\nid: 2\ndata: 42\n\n');
    await until(() => expect(price.value).toBe(42));
    expect(seen).toEqual([41, 42]);
    const late = run(() => useSseEvent<number>('price')); // mounted after the events arrived
    expect(late.value).toBe(42);
    scopes.forEach((sc) => sc.stop());
    s.push('event: price\nid: 3\ndata: 43\n\n');
    await until(() => expect(sse.latest('price')?.data).toBe(43));
    expect(price.value).toBe(42); // unsubscribed
  });

  it('useSseList() collects a capped list, one update per burst', async () => {
    const { s, run, sse } = setup();
    await until(() => expect(sse.connected).toBe(true));
    const list = run(() => useSseList<number>('n', { max: 3, interval: 20 }));
    s.push('event: n\nid: 1\ndata: 1\n\nevent: n\nid: 2\ndata: 2\n\nevent: n\nid: 3\ndata: 3\n\nevent: n\nid: 4\ndata: 4\n\n');
    await until(() => expect(list.value).toEqual([2, 3, 4]));
  });

  it('useSseStatus() follows the connection', async () => {
    const { run, sse } = setup();
    const status = run(() => useSseStatus());
    await until(() => expect(sse.connected).toBe(true));
    await until(() => expect(status.state.value).toBe('connected'));
    status.pause();
    await until(() => expect(status.paused.value).toBe(true));
    expect(status.state.value).toBe('paused');
    status.resume();
    await until(() => expect(status.paused.value).toBe(false));
  });

  it('useSseStale() flips with the feed', async () => {
    const { s, run, sse } = setup();
    await until(() => expect(sse.connected).toBe(true));
    const stale = run(() => useSseStale('price', 60));
    expect(stale.value).toBe(false);
    await until(() => expect(stale.value).toBe(true));
    s.push('event: price\nid: 1\ndata: 1\n\n');
    await until(() => expect(stale.value).toBe(false));
  });

  it('useSseTabCount() is a ref of the tab count (1 without presence)', async () => {
    const { run, sse } = setup();
    const count = run(() => useSseTabCount());
    await until(() => expect(sse.connected).toBe(true));
    expect(count.value).toBe(1);
  });

  it('does not connect while server-side rendering (no window), unless `server: true`', async () => {
    const f = scriptedFetch([sseResponse()]);
    const app = createApp({ render: () => null });
    app.use(createSharedEventSource('https://api.example.com/stream', { fetch: f.fn, channelName: `vue${++n}`, election: 'broadcast', electionTimeout: 20 }));
    apps.push(app);
    const sse = app.runWithContext(() => useSharedEventSource());
    await new Promise((r) => setTimeout(r, 100));
    expect(f.calls).toHaveLength(0);
    expect(sse.state).toBe('idle');
    expect(() => sse.on('x', () => {})()).not.toThrow(); // still safe to call
  });
});
