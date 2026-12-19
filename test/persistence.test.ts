import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { StateStore } from '../src/persistence';
import type { StorageProvider } from '../src/storage';

const EP = 'https://api.example.com/stream';

beforeEach(() => vi.useFakeTimers());
afterEach(() => vi.useRealTimers());

/** Storage that records raw access, to assert on keys/values. */
function spyStorage(initial: Record<string, string> = {}) {
  const m = new Map(Object.entries(initial));
  const s: StorageProvider & { m: Map<string, string>; sets: number } = {
    m,
    sets: 0,
    get: (k) => m.get(k) ?? null,
    set(k, v) { this.sets++; m.set(k, v); },
    remove: (k) => void m.delete(k),
  };
  return s;
}

describe('StateStore — last event id', () => {
  it('debounces bursts into a single write and flush() writes immediately', async () => {
    const st = spyStorage();
    const s = new StateStore(st, EP, { interval: 1000 });
    for (let i = 1; i <= 50; i++) s.saveLastEventId(String(i));
    expect(st.sets).toBe(0);
    await vi.advanceTimersByTimeAsync(1000);
    expect(st.sets).toBe(1);
    expect(await s.loadLastEventId()).toBe('50');

    s.saveLastEventId('51');
    s.flush();
    expect(st.sets).toBe(2);
    expect(await s.loadLastEventId()).toBe('51');
  });

  it('ignores a stale cursor (maxAge) and cleans it up', async () => {
    const st = spyStorage();
    const s = new StateStore(st, EP, { maxAge: 60_000 });
    s.saveLastEventId('7');
    s.flush();
    expect(await s.loadLastEventId()).toBe('7');
    vi.setSystemTime(Date.now() + 61_000);
    expect(await s.loadLastEventId()).toBeUndefined();
    expect(st.m.size).toBe(0);
  });

  it('rejects a cursor timestamped in the future (clock tampering)', async () => {
    const st = spyStorage();
    const s = new StateStore(st, EP);
    s.saveLastEventId('7');
    s.flush();
    const [k, raw] = [...st.m][0]!;
    st.m.set(k, JSON.stringify({ ...JSON.parse(raw), t: Date.now() + 3_600_000 }));
    expect(await s.loadLastEventId()).toBeUndefined();
  });

  it.each([
    ['not json', '{{{'],
    ['wrong version', JSON.stringify({ v: 2, d: '1', t: Date.now() })],
    ['non-string value', JSON.stringify({ v: 1, d: 5, t: Date.now() })],
    ['missing timestamp', JSON.stringify({ v: 1, d: '5' })],
    ['empty id', JSON.stringify({ v: 1, d: '', t: Date.now() })],
    ['header-injection id', JSON.stringify({ v: 1, d: '1\r\nX-Evil: 1', t: Date.now() })],
    ['NUL in id', JSON.stringify({ v: 1, d: 'a\0b', t: Date.now() })],
    ['oversized id', JSON.stringify({ v: 1, d: 'x'.repeat(600), t: Date.now() })],
    ['array', '[1,2]'],
    ['null', 'null'],
  ])('treats tampered/garbage storage as "nothing" (%s)', async (_n, raw) => {
    const st = spyStorage();
    // write under the real key, then corrupt it
    const s = new StateStore(st, EP);
    s.saveLastEventId('1');
    s.flush();
    st.m.set([...st.m.keys()][0]!, raw);
    expect(await s.loadLastEventId()).toBeUndefined();
    expect(st.m.size).toBe(0); // discarded, not left to fail forever
  });

  it('refuses to WRITE ids with control characters or absurd length', () => {
    const st = spyStorage();
    const s = new StateStore(st, EP);
    s.saveLastEventId('a\nb');
    s.saveLastEventId('x'.repeat(513));
    s.saveLastEventId('');
    s.saveLastEventId(undefined);
    s.flush();
    expect(st.sets).toBe(0);
  });

  it('keys are isolated per endpoint and per scope (user)', async () => {
    const st = spyStorage();
    const a = new StateStore(st, 'https://api.example.com/a', { scope: 'alice' });
    const a2 = new StateStore(st, 'https://api.example.com/a', { scope: 'bob' });
    const b = new StateStore(st, 'https://api.example.com/b', { scope: 'alice' });
    a.saveLastEventId('A'); a.flush();
    expect(await a2.loadLastEventId()).toBeUndefined();
    expect(await b.loadLastEventId()).toBeUndefined();
    expect(await new StateStore(st, 'https://api.example.com/a', { scope: 'alice' }).loadLastEventId()).toBe('A');
    // user ids don't appear in key names
    expect([...st.m.keys()].join()).not.toContain('alice');
  });

  it('lastEventId:false disables it entirely', async () => {
    const st = spyStorage();
    const s = new StateStore(st, EP, { lastEventId: false });
    s.saveLastEventId('1'); s.flush();
    expect(st.sets).toBe(0);
    expect(await s.loadLastEventId()).toBeUndefined();
  });

  it('clearLastEventId drops stored AND pending values', async () => {
    const st = spyStorage();
    const s = new StateStore(st, EP);
    s.saveLastEventId('1'); s.flush();
    s.saveLastEventId('2'); // pending
    s.clearLastEventId();
    await vi.advanceTimersByTimeAsync(5000);
    expect(st.m.size).toBe(0);
    expect(await s.loadLastEventId()).toBeUndefined();
  });

  it('dispose flushes then ignores further saves', () => {
    const st = spyStorage();
    const s = new StateStore(st, EP);
    s.saveLastEventId('9');
    s.dispose();
    expect(st.sets).toBe(1);
    s.saveLastEventId('10');
    s.flush();
    expect(st.sets).toBe(1);
  });
});

describe('StateStore — token (opt-in)', () => {
  it('is OFF by default', async () => {
    const st = spyStorage();
    const s = new StateStore(st, EP);
    s.saveToken('secret');
    expect(st.sets).toBe(0);
    expect(await s.loadToken()).toBeUndefined();
  });

  it('round-trips when enabled, never expires by age, and clears', async () => {
    const st = spyStorage();
    const s = new StateStore(st, EP, { token: true, maxAge: 1 });
    s.saveToken('tok');
    vi.setSystemTime(Date.now() + 86_400_000);
    expect(await s.loadToken()).toBe('tok'); // token lifetime is the server's business, not the cursor TTL
    s.clearToken();
    expect(await s.loadToken()).toBeUndefined();
  });

  it('refuses tokens with control characters', () => {
    const st = spyStorage();
    new StateStore(st, EP, { token: true }).saveToken('a\r\nb');
    expect(st.sets).toBe(0);
  });
});

describe('StateStore — hostile / broken providers never throw', () => {
  const boom = (): never => { throw new Error('provider exploded'); };
  const bad: StorageProvider = { get: boom, set: boom, remove: boom };
  const rejecting: StorageProvider = {
    get: () => Promise.reject(new Error('x')),
    set: () => Promise.reject(new Error('x')),
    remove: () => Promise.reject(new Error('x')),
  };

  it.each([['throwing', bad], ['rejecting', rejecting]])('%s provider', async (_n, p) => {
    const s = new StateStore(p, EP, { token: true });
    expect(await s.loadLastEventId()).toBeUndefined();
    expect(await s.loadToken()).toBeUndefined();
    expect(() => { s.saveLastEventId('1'); s.flush(); s.saveToken('t'); s.clearToken(); s.clearLastEventId(); s.dispose(); }).not.toThrow();
    await vi.advanceTimersByTimeAsync(10); // no unhandled rejection
  });

  it('supports async providers', async () => {
    const m = new Map<string, string>();
    const p: StorageProvider = {
      get: async (k) => (await Promise.resolve(), m.get(k) ?? null),
      set: async (k, v) => (await Promise.resolve(), void m.set(k, v)),
      remove: async (k) => void m.delete(k),
    };
    const s = new StateStore(p, EP);
    s.saveLastEventId('42'); s.flush();
    await vi.advanceTimersByTimeAsync(0);
    expect(await s.loadLastEventId()).toBe('42');
  });
});
