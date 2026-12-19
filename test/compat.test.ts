import { describe, it, expect, afterEach, vi } from 'vitest';
import { EventSourceCompat } from '../src/compat';
import { scriptedFetch, sseResponse, statusResponse } from './helpers';

const until = (fn: () => void) => vi.waitFor(fn, { timeout: 3000, interval: 10 });
let n = 0;
const open: EventSourceCompat[] = [];

function make(steps: Parameters<typeof scriptedFetch>[0], init: Record<string, unknown> = {}) {
  const f = scriptedFetch(steps);
  const es = new EventSourceCompat('https://api.example.com/stream', {
    fetch: f.fn,
    channelName: `compat${++n}`,
    election: 'broadcast',
    electionTimeout: 20,
    reconnectBaseDelay: 20,
    ...init,
  });
  open.push(es);
  return { es, f };
}
afterEach(() => {
  while (open.length) open.pop()!.close();
});

describe('EventSourceCompat', () => {
  it('looks like EventSource: constants, url, readyState, onopen / onmessage, string data', async () => {
    const s = sseResponse();
    const { es } = make([s]);
    expect(EventSourceCompat.CONNECTING).toBe(0);
    expect(es.OPEN).toBe(1);
    expect(es.url).toBe('https://api.example.com/stream');
    expect(es.withCredentials).toBe(false);
    expect(es.readyState).toBe(0);
    const log: string[] = [];
    es.onopen = () => log.push('open');
    es.onmessage = (e) => log.push(`message:${typeof e.data}:${e.data}:${e.lastEventId}`);
    await until(() => expect(es.readyState).toBe(1));
    expect(log).toEqual(['open']);
    s.push('id: 7\ndata: {"a":1}\n\n'); // default event name = message; JSON stays a string
    await until(() => expect(log).toContain('message:string:{"a":1}:7'));
  });

  it('delivers named events to addEventListener without registering names up front', async () => {
    const s = sseResponse();
    const { es } = make([s]);
    const got: string[] = [];
    es.addEventListener('order.created', (e) => got.push(`${e.type}=${(e as MessageEvent).data}`));
    es.addEventListener('open', () => got.push('open'));
    await until(() => expect(got).toContain('open'));
    s.push('event: order.created\nid: 1\ndata: hello\n\nevent: other\nid: 2\ndata: no\n\n');
    await until(() => expect(got).toContain('order.created=hello'));
    expect(got.filter((g) => g.startsWith('other'))).toEqual([]);
  });

  it('error on a dropped stream while it reconnects (readyState CONNECTING), then open again', async () => {
    const s1 = sseResponse();
    const { es } = make([s1, sseResponse()]);
    const log: string[] = [];
    es.onopen = () => log.push('open');
    es.onerror = () => log.push(`error:${es.readyState}`);
    await until(() => expect(log).toEqual(['open']));
    s1.close();
    await until(() => expect(log).toEqual(['open', 'error:0', 'open']));
  });

  it('CLOSED once the retry budget is spent (error fired), and close() stops everything', async () => {
    const { es } = make([statusResponse(500)], { reconnectMaxRetries: 0 });
    const log: string[] = [];
    es.onerror = () => log.push('error');
    await until(() => expect(es.readyState).toBe(2));
    expect(log).toContain('error');

    const s = sseResponse();
    const { es: es2 } = make([s]);
    const got: string[] = [];
    es2.onmessage = (e) => got.push(e.data);
    await until(() => expect(es2.readyState).toBe(1));
    es2.close();
    expect(es2.readyState).toBe(2);
    es2.close(); // idempotent
    s.push('data: late\n\n');
    await new Promise((r) => setTimeout(r, 60));
    expect(got).toEqual([]);
  });

  it('maps withCredentials and passes SharedEventSource options through; a throwing handler is isolated', async () => {
    const s = sseResponse();
    const f = scriptedFetch([s]);
    const es = new EventSourceCompat('https://api.example.com/stream', {
      fetch: f.fn,
      withCredentials: true,
      auth: () => 'tok',
      channelName: `compat${++n}`,
      election: 'broadcast',
      electionTimeout: 20,
    });
    open.push(es);
    expect(es.withCredentials).toBe(true);
    const got: string[] = [];
    es.onopen = () => {
      throw new Error('boom');
    };
    es.addEventListener('open', () => got.push('listener still runs'));
    await until(() => expect(got).toEqual(['listener still runs']));
    expect(f.calls[0]!.headers.get('authorization')).toBe('Bearer tok');
  });
});
