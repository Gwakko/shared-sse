import { describe, it, expect, vi } from 'vitest';
import { SseConnection } from '../src/SseConnection';
import type { SseMessage } from '../src/types';
import { scriptedFetch, sseResponse } from './helpers';

const until = (fn: () => void) => vi.waitFor(fn, { timeout: 3000, interval: 10 });

describe('maxStreamAge — planned recycling', () => {
  it('reopens the stream on schedule from Last-Event-ID, without errors or spending the retry budget', async () => {
    const s1 = sseResponse();
    const s2 = sseResponse();
    const s3 = sseResponse();
    const f = scriptedFetch([s1, s2, s3]);
    const conn = new SseConnection('https://api.example.com/stream', { fetch: f.fn, maxStreamAge: 120, reconnectMaxRetries: 0 });
    const msgs: SseMessage[] = [];
    const errors: unknown[] = [];
    conn.onMessage((m) => msgs.push(m));
    conn.onError((e) => errors.push(e));
    conn.start();
    await until(() => expect(conn.state).toBe('connected'));
    s1.push('id: 5\ndata: a\n\n');
    await until(() => expect(msgs).toHaveLength(1));

    await until(() => expect(f.calls).toHaveLength(2)); // recycled
    expect(f.calls[1]!.headers.get('last-event-id')).toBe('5');
    expect(s1.cancelled).toBe(true);
    await until(() => expect(conn.state).toBe('connected'));
    s2.push('id: 6\ndata: b\n\n');
    await until(() => expect(msgs.map((m) => m.data)).toEqual(['a', 'b']));

    await until(() => expect(f.calls).toHaveLength(3)); // and again — maxRetries 0 would have failed on a normal drop
    expect(conn.state).not.toBe('failed');
    expect(errors).toEqual([]);
    conn[Symbol.dispose]();
  });

  it('is off by default', async () => {
    const f = scriptedFetch([sseResponse(), sseResponse()]);
    const conn = new SseConnection('https://api.example.com/stream', { fetch: f.fn });
    conn.start();
    await until(() => expect(conn.state).toBe('connected'));
    await new Promise((r) => setTimeout(r, 200));
    expect(f.calls).toHaveLength(1);
    conn[Symbol.dispose]();
  });
});
