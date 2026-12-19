import { describe, it, expect, afterEach, vi } from 'vitest';
import { fromSchemas } from '../src/validation';
import { SharedEventSource } from '../src/SharedEventSource';
import { scriptedFetch, sseResponse } from './helpers';

const until = (fn: () => void) => vi.waitFor(fn, { timeout: 3000, interval: 10 });
const num = { safeParse: (d: unknown) => ({ success: typeof d === 'number' }) };
const str = {
  parse: (d: unknown) => {
    if (typeof d !== 'string') throw new Error('not a string');
    return d;
  },
};

describe('fromSchemas', () => {
  it('uses safeParse or a throwing parse; unknown events pass unless unknown: "reject"', () => {
    const v = fromSchemas({ price: num, name: str });
    expect(v('price', 1)).toBe(true);
    expect(v('price', '1')).toBe(false);
    expect(v('name', 'x')).toBe(true);
    expect(v('name', 5)).toBe(false);
    expect(v('other', {})).toBe(true);
    const strict = fromSchemas({ price: num }, { unknown: 'reject' });
    expect(strict('other', 1)).toBe(false);
    expect(strict('price', 1)).toBe(true);
  });

  it('hostile event names are just keys', () => {
    const v = fromSchemas({ price: num }, { unknown: 'reject' });
    for (const name of ['__proto__', 'constructor', 'toString', 'hasOwnProperty']) expect(v(name, 1)).toBe(false);
  });
});

describe('integration with SharedEventSource', () => {
  const open: SharedEventSource[] = [];
  afterEach(() => {
    while (open.length) open.pop()![Symbol.dispose]();
  });

  it('works as the validate option, and debugInfo() snapshots the state without secrets', async () => {
    const s = sseResponse();
    const f = scriptedFetch([s]);
    const sse = new SharedEventSource('https://api.example.com/stream?token=SECRET', {
      fetch: f.fn,
      channelName: 'val-int',
      election: 'broadcast',
      electionTimeout: 20,
      auth: () => 'tok-123',
      history: 3,
      topics: ['price'],
      validate: fromSchemas({ price: num }),
    });
    open.push(sse);
    const got: unknown[] = [];
    sse.on('price', (d) => got.push(d));
    await sse.connect();
    await until(() => expect(sse.connected).toBe(true));
    s.push('event: price\nid: 1\ndata: 5\n\nevent: price\nid: 2\ndata: "bad"\n\n');
    await until(() => expect(sse.lastEventId).toBe('2'));
    expect(got).toEqual([5]);

    const info = sse.debugInfo();
    expect(info).toMatchObject({ state: 'connected', tabRole: 'leader', transport: 'tab-election', lastEventId: '2', authenticated: true, topics: ['price'], disposed: false });
    expect(info.historyEvents).toEqual({ price: 1 });
    expect(info.metrics.counters.rejected).toBe(1);
    const dump = JSON.stringify(info);
    expect(dump).not.toContain('SECRET');
    expect(dump).not.toContain('tok-123');
  });
});
