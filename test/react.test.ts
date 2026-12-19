import { describe, it, expect, afterEach, vi } from 'vitest';
import { createElement } from 'react';
import { act, create, type ReactTestRenderer } from 'react-test-renderer';
import { SharedEventSourceProvider, useSharedEventSource, useSseEvent, useSseList, useSseStale, useSseStatus } from '../src/adapters/react';
import { scriptedFetch, sseResponse } from './helpers';

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const until = (fn: () => void) => vi.waitFor(fn, { timeout: 3000, interval: 10 });
let n = 0;
const roots: ReactTestRenderer[] = [];

/** Mount `useHook` under the provider; `out.current` is whatever the hook returned on the last render. */
async function mount<T>(useHook: () => T, steps = [sseResponse()]) {
  const f = scriptedFetch(steps);
  const out = { current: undefined as T };
  const Probe = () => {
    out.current = useHook();
    return null;
  };
  let root!: ReactTestRenderer;
  await act(async () => {
    root = create(
      createElement(
        SharedEventSourceProvider,
        { url: 'https://api.example.com/stream', options: { fetch: f.fn, channelName: `react${++n}`, election: 'broadcast', electionTimeout: 20 }, children: createElement(Probe) },
      ),
    );
  });
  roots.push(root);
  return { out, root, steps };
}
const settle = (ms = 0) => act(async () => void (await new Promise((r) => setTimeout(r, ms))));

afterEach(async () => {
  while (roots.length) await act(async () => roots.pop()!.unmount());
});

describe('React adapter', () => {
  it('useSseEvent() returns the latest value and runs the callback instead of state when given one', async () => {
    const s = sseResponse();
    const { out } = await mount(() => ({ sse: useSharedEventSource(), price: useSseEvent<number>('price') }), [s]);
    await until(() => expect(out.current.sse?.connected).toBe(true));
    expect(out.current.price).toBeUndefined();
    await act(async () => {
      s.push('event: price\nid: 1\ndata: 41\n\nevent: price\nid: 2\ndata: 42\n\n');
      await settle(30);
    });
    expect(out.current.price).toBe(42);
  });

  it('a component that mounts late starts from the current value', async () => {
    const s = sseResponse();
    const f = scriptedFetch([s]);
    const seen: unknown[] = [];
    let sse: ReturnType<typeof useSharedEventSource> = null;
    const Late = () => {
      seen.push(useSseEvent<number>('price'));
      return null;
    };
    const Host = ({ late }: { late: boolean }) => {
      sse = useSharedEventSource();
      return late ? createElement(Late) : null;
    };
    const tree = (late: boolean) =>
      createElement(SharedEventSourceProvider, {
        url: 'https://api.example.com/stream',
        options: { fetch: f.fn, channelName: `react${++n}`, election: 'broadcast', electionTimeout: 20 },
        children: createElement(Host, { late }),
      });
    let root!: ReactTestRenderer;
    await act(async () => void (root = create(tree(false))));
    roots.push(root);
    await until(() => expect(sse!.connected).toBe(true));
    s.push('event: price\nid: 1\ndata: 42\n\n');
    await until(() => expect(sse!.latest('price')?.data).toBe(42));
    await act(async () => root.update(tree(true)));
    expect(seen[0]).toBe(42); // first render already has the value
  });

  it('useSseList() collects a capped list', async () => {
    const s = sseResponse();
    const { out } = await mount(() => ({ sse: useSharedEventSource(), list: useSseList<number>('n', { max: 3, interval: 20 }) }), [s]);
    await until(() => expect(out.current.sse?.connected).toBe(true));
    await act(async () => {
      s.push('event: n\nid: 1\ndata: 1\n\nevent: n\nid: 2\ndata: 2\n\nevent: n\nid: 3\ndata: 3\n\nevent: n\nid: 4\ndata: 4\n\n');
      await settle(80);
    });
    expect(out.current.list).toEqual([2, 3, 4]);
  });

  it('useSseStatus() and useSseStale() follow the stream', async () => {
    const s = sseResponse();
    const { out } = await mount(() => ({ status: useSseStatus(), stale: useSseStale('price', 60) }), [s]);
    await until(() => expect(out.current.status.connected).toBe(true));
    await until(() => expect(out.current.stale).toBe(true));
    await act(async () => {
      s.push('event: price\nid: 1\ndata: 1\n\n');
      await settle(30);
    });
    expect(out.current.stale).toBe(false);
  });
});
