import { describe, it, expect, afterEach, vi } from 'vitest';
import { resolveSafeUrl, safeJsonParse, RecentIds, redact, jwtExpiry } from '../src/utils/security';

afterEach(() => vi.unstubAllGlobals());

describe('safeJsonParse', () => {
  it('drops prototype-pollution keys', () => {
    const v = safeJsonParse('{"a":1,"__proto__":{"polluted":true},"constructor":{"x":1}}') as Record<string, unknown>;
    expect(v.a).toBe(1);
    expect(Object.keys(v)).toEqual(['a']);
    expect(({} as Record<string, unknown>).polluted).toBeUndefined();
  });

  it('drops them in nested objects too', () => {
    const v = safeJsonParse('{"n":{"__proto__":{"p":1},"ok":2}}') as { n: Record<string, unknown> };
    expect(v.n.ok).toBe(2);
    expect(Object.keys(v.n)).toEqual(['ok']);
  });
});

describe('resolveSafeUrl', () => {
  it('accepts https', () => {
    expect(resolveSafeUrl('https://api.example.com/stream', {})).toBe('https://api.example.com/stream');
  });
  it('accepts http only for loopback', () => {
    expect(resolveSafeUrl('http://localhost:3000/s', {})).toContain('localhost');
    expect(() => resolveSafeUrl('http://api.example.com/s', {})).toThrow(/plain http/);
    expect(resolveSafeUrl('http://api.example.com/s', { allowInsecure: true })).toContain('api.example.com');
  });
  it('rejects dangerous schemes', () => {
    for (const u of ['javascript:alert(1)', 'data:text/event-stream,x', 'file:///etc/passwd', 'blob:https://a/b']) {
      expect(() => resolveSafeUrl(u, {})).toThrow();
    }
  });
  it('rejects embedded credentials', () => {
    expect(() => resolveSafeUrl('https://user:pw@api.example.com/s', {})).toThrow(/credentials/);
  });
  it('rejects invalid URLs without leaking the query', () => {
    try {
      resolveSafeUrl('::::?token=SECRET', {});
    } catch (e) {
      expect(String((e as Error).message)).not.toContain('SECRET');
    }
  });
  it('blocks cross-origin credentials:include unless allowInsecure', () => {
    vi.stubGlobal('location', { href: 'https://app.example.com/', protocol: 'https:', origin: 'https://app.example.com' });
    expect(() => resolveSafeUrl('https://other.example.com/s', { credentials: 'include' })).toThrow(/cross-origin/);
    expect(resolveSafeUrl('https://app.example.com/s', { credentials: 'include' })).toContain('app.example.com');
    expect(resolveSafeUrl('/s', {})).toBe('https://app.example.com/s');
  });
});

describe('misc', () => {
  it('redact strips the query', () => {
    expect(redact('https://a/b?token=x#y')).toBe('https://a/b?…');
  });
  it('RecentIds dedupes within a window and evicts oldest', () => {
    const r = new RecentIds(2);
    expect(r.add('a')).toBe(true);
    expect(r.add('a')).toBe(false);
    r.add('b');
    r.add('c'); // evicts 'a'
    expect(r.add('a')).toBe(true);
  });
  it('RecentIds with size 0 never dedupes', () => {
    const r = new RecentIds(0);
    expect(r.add('a')).toBe(true);
    expect(r.add('a')).toBe(true);
  });
});

describe('jwtExpiry', () => {
  const enc = (o: object) => btoa(JSON.stringify(o)).replace(/=+$/, '').replace(/\+/g, '-').replace(/\//g, '_');
  it('reads exp (seconds → ms), base64url without padding', () => {
    expect(jwtExpiry(`${enc({ alg: 'x' })}.${enc({ exp: 1_900_000_000, name: 'é' })}.s`)).toBe(1_900_000_000_000);
  });
  it('never throws and returns undefined for anything else', () => {
    for (const t of ['', 'abc', 'a.b.c', 'a..c', `x.${enc({ exp: 'soon' })}.y`, `x.${enc({})}.y`, `x.${enc({ exp: null })}.y`, 'x.%%%.y']) {
      expect(jwtExpiry(t)).toBeUndefined();
    }
  });
});
