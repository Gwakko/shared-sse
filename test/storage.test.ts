import { describe, it, expect } from 'vitest';
import { cookieStorage, memoryStorage, noopStorage, prefixedStorage, webStorage } from '../src/storage';

/** Minimal Storage double. */
class FakeStorage implements Storage {
  private m = new Map<string, string>();
  throwOnSet: Error | null = null;
  get length() { return this.m.size; }
  clear() { this.m.clear(); }
  getItem(k: string) { return this.m.get(k) ?? null; }
  key(i: number) { return [...this.m.keys()][i] ?? null; }
  removeItem(k: string) { this.m.delete(k); }
  setItem(k: string, v: string) { if (this.throwOnSet) throw this.throwOnSet; this.m.set(k, v); }
  [name: string]: unknown;
}

/** Cookie jar with browser-ish semantics: "k=v; attrs" sets, Max-Age=0 deletes, reads give "k=v; k2=v2". */
class FakeJar {
  store = new Map<string, string>();
  writes: string[] = [];
  get cookie() { return [...this.store].map(([k, v]) => `${k}=${v}`).join('; '); }
  set cookie(raw: string) {
    this.writes.push(raw);
    const [pair, ...attrs] = raw.split('; ');
    const i = pair!.indexOf('=');
    const k = pair!.slice(0, i), v = pair!.slice(i + 1);
    if (attrs.some((a) => a === 'Max-Age=0')) this.store.delete(k);
    else this.store.set(k, v);
  }
}

describe('memoryStorage / noopStorage / prefixedStorage', () => {
  it('memory round-trips and removes', () => {
    const s = memoryStorage();
    s.set('a', '1');
    expect(s.get('a')).toBe('1');
    s.remove('a');
    expect(s.get('a')).toBeNull();
    expect(s.size).toBe(0);
  });
  it('noop stores nothing', () => {
    const s = noopStorage();
    s.set('a', '1');
    expect(s.get('a')).toBeNull();
  });
  it('prefixed namespaces keys', () => {
    const inner = memoryStorage();
    const s = prefixedStorage(inner, 'app:');
    s.set('k', 'v');
    expect(inner.get('app:k')).toBe('v');
    expect(inner.get('k')).toBeNull();
    expect(s.get('k')).toBe('v');
  });
});

describe('webStorage', () => {
  it('reads/writes the injected Storage area', () => {
    const area = new FakeStorage();
    const s = webStorage('session', area);
    s.set('k', 'v');
    expect(area.getItem('k')).toBe('v');
    expect(s.get('k')).toBe('v');
    s.remove('k');
    expect(area.getItem('k')).toBeNull();
  });

  it('falls back to memory when setItem throws (quota / Safari private mode)', () => {
    const area = new FakeStorage();
    area.throwOnSet = new DOMException('full', 'QuotaExceededError');
    const s = webStorage('local', area);
    expect(() => s.set('k', 'v')).not.toThrow();
    expect(s.get('k')).toBe('v'); // served from memory
    s.remove('k');
    expect(s.get('k')).toBeNull();
  });

  it('survives the area itself throwing on access (sandboxed iframe / cookies blocked)', () => {
    const g = globalThis as Record<string, unknown>;
    const had = Object.getOwnPropertyDescriptor(g, 'sessionStorage');
    Object.defineProperty(g, 'sessionStorage', {
      configurable: true,
      get() { throw new DOMException('denied', 'SecurityError'); },
    });
    try {
      const s = webStorage('session');
      expect(() => s.set('k', 'v')).not.toThrow();
      expect(s.get('k')).toBe('v');
    } finally {
      if (had) Object.defineProperty(g, 'sessionStorage', had); else delete g.sessionStorage;
    }
  });

  it('session vs local pick the right global', () => {
    const g = globalThis as Record<string, unknown>;
    const ses = new FakeStorage(), loc = new FakeStorage();
    g.sessionStorage = ses; g.localStorage = loc;
    try {
      webStorage('session').set('a', '1');
      webStorage('local').set('b', '2');
      expect(ses.getItem('a')).toBe('1');
      expect(loc.getItem('b')).toBe('2');
      expect(ses.getItem('b')).toBeNull();
    } finally { delete g.sessionStorage; delete g.localStorage; }
  });
});

describe('cookieStorage', () => {
  it('round-trips values with special characters', () => {
    const jar = new FakeJar();
    const s = cookieStorage({ jar, secure: false });
    for (const v of ['plain', 'a;b=c d', 'unicode ✓ ключ', '{"v":1,"d":"x"}', '%41']) {
      s.set('k y', v);
      expect(s.get('k y')).toBe(v);
    }
    // raw cookie never contains an unencoded ';' from the value
    expect(jar.writes.every((w) => w.split('; ')[0]!.split(';').length === 1)).toBe(true);
  });

  it('emits Path, SameSite=Lax and Secure on https, plus Max-Age/Domain when asked', () => {
    const jar = new FakeJar();
    cookieStorage({ jar, secure: true, maxAge: 120.9, domain: 'example.com', path: '/app', sameSite: 'Strict' }).set('k', 'v');
    expect(jar.writes[0]).toBe('k=v; Path=/app; SameSite=Strict; Domain=example.com; Secure; Max-Age=120');
  });

  it('defaults: session cookie, Lax, not Secure off-https', () => {
    const jar = new FakeJar();
    cookieStorage({ jar }).set('k', 'v');
    expect(jar.writes[0]).toBe('k=v; Path=/; SameSite=Lax');
  });

  it('remove expires the cookie with identical scope attributes', () => {
    const jar = new FakeJar();
    const s = cookieStorage({ jar, secure: true, domain: 'example.com' });
    s.set('k', 'v');
    s.remove('k');
    expect(jar.writes[1]).toBe('k=; Path=/; SameSite=Lax; Domain=example.com; Secure; Max-Age=0');
    expect(s.get('k')).toBeNull();
  });

  it('does not match a cookie whose name merely starts with the key', () => {
    const jar = new FakeJar();
    jar.store.set('kk', 'other');
    expect(cookieStorage({ jar }).get('k')).toBeNull();
  });

  it('refuses values that would exceed the browser cookie limit (no silent truncation)', () => {
    const jar = new FakeJar();
    const s = cookieStorage({ jar });
    s.set('k', 'x'.repeat(5000));
    expect(jar.writes).toHaveLength(0);
    expect(s.get('k')).toBeNull();
  });

  it('tolerates a foreign cookie with malformed percent-encoding', () => {
    const jar = new FakeJar();
    jar.store.set('k', '%E0%A4%A');
    expect(cookieStorage({ jar }).get('k')).toBeNull();
  });

  it('works without a document (SSR) via memory', () => {
    const s = cookieStorage();
    s.set('k', 'v');
    expect(s.get('k')).toBe('v');
  });
});
