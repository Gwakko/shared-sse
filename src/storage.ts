/**
 * Storage abstraction. The library never touches `sessionStorage`,
 * `localStorage` or `document.cookie` directly — it talks to a
 * {@link StorageProvider} you inject, so you can swap in cookies, IndexedDB,
 * a native bridge (Capacitor/Electron), an encrypted store, or a test double.
 *
 * Contract: strings in, strings out; sync OR async. Providers must not throw
 * for "expected" failures (blocked storage, quota, private mode) — the
 * built-in ones degrade to an in-memory map. If a custom provider does throw
 * or reject, the library swallows it: persistence is best-effort and must
 * never break the stream.
 */
export interface StorageProvider {
  get(key: string): string | null | undefined | Promise<string | null | undefined>;
  set(key: string, value: string): void | Promise<void>;
  remove(key: string): void | Promise<void>;
}

/** Process-memory storage. Lost on reload; shared by nothing. Good default for tests and SSR. */
export function memoryStorage(initial?: Record<string, string>): StorageProvider & { readonly size: number } {
  const map = new Map<string, string>(initial ? Object.entries(initial) : []);
  return {
    get: (k) => map.get(k) ?? null,
    set: (k, v) => void map.set(k, v),
    remove: (k) => void map.delete(k),
    get size() {
      return map.size;
    },
  };
}

/** Accepts nothing, returns nothing. Explicitly disables persistence. */
export function noopStorage(): StorageProvider {
  return { get: () => null, set: () => {}, remove: () => {} };
}

/**
 * `sessionStorage` (per tab, cleared when the tab closes — the safe default
 * for resume cursors) or `localStorage` (shared by all tabs, survives restarts).
 *
 * Falls back to memory when the area is unavailable or throws: sandboxed
 * iframes and "block all cookies" throw `SecurityError` just by *accessing*
 * `window.sessionStorage`; Safari private mode / full quota throw on `setItem`.
 */
export function webStorage(kind: 'session' | 'local' = 'session', area?: Storage): StorageProvider {
  const fallback = new Map<string, string>();
  const resolve = (): Storage | null => {
    try {
      return area ?? (kind === 'local' ? globalThis.localStorage : globalThis.sessionStorage) ?? null;
    } catch {
      return null;
    }
  };
  return {
    get(key) {
      try {
        const v = resolve()?.getItem(key);
        if (v !== undefined && v !== null) return v;
      } catch {
        /* fall through to memory */
      }
      return fallback.get(key) ?? null;
    },
    set(key, value) {
      try {
        const s = resolve();
        if (s) {
          s.setItem(key, value);
          fallback.delete(key);
          return;
        }
      } catch {
        /* quota / private mode → memory */
      }
      fallback.set(key, value);
    },
    remove(key) {
      fallback.delete(key);
      try {
        resolve()?.removeItem(key);
      } catch {
        /* ignore */
      }
    },
  };
}

export interface CookieStorageOptions {
  path?: string; // default "/"
  domain?: string;
  /** `Lax` by default. Use `Strict` if you never need the value on cross-site navigations. */
  sameSite?: 'Strict' | 'Lax' | 'None';
  /** Defaults to true on https pages. Required by browsers when `sameSite: 'None'`. */
  secure?: boolean;
  /** Seconds. Omit for a session cookie. */
  maxAge?: number;
  /** Inject a cookie jar (tests, non-browser runtimes). Defaults to `document`. */
  jar?: { cookie: string };
}

/** Browsers cap a single cookie around 4096 bytes including its name and attributes. */
const MAX_COOKIE_VALUE = 3500;

/**
 * Cookie-backed storage.
 *
 * Trade-offs worth knowing before choosing it:
 *  - cookies are sent to the server with EVERY matching request (size + privacy);
 *  - JavaScript cannot set `HttpOnly`, so anything stored here is readable by
 *    any script on the page — do not store long-lived secrets;
 *  - values larger than ~3.5 KB are silently not stored.
 * If you only want the *browser* to send a session cookie to the SSE endpoint,
 * you don't need this: use `credentials: 'include'` and cookie auth.
 */
export function cookieStorage(options: CookieStorageOptions = {}): StorageProvider {
  const fallback = new Map<string, string>();
  const jar = (): { cookie: string } | null => options.jar ?? (typeof document !== 'undefined' ? document : null);
  const attrs = (extra: string): string => {
    const secure = options.secure ?? (typeof location !== 'undefined' && location.protocol === 'https:');
    let a = `; Path=${options.path ?? '/'}; SameSite=${options.sameSite ?? 'Lax'}`;
    if (options.domain) a += `; Domain=${options.domain}`;
    if (secure) a += '; Secure';
    return a + extra;
  };
  return {
    get(key) {
      const j = jar();
      if (!j) return fallback.get(key) ?? null;
      try {
        const name = encodeURIComponent(key) + '=';
        for (const part of j.cookie.split('; ')) {
          if (part.startsWith(name)) return decodeURIComponent(part.slice(name.length));
        }
      } catch {
        /* malformed percent-encoding in someone else's cookie */
      }
      return null;
    },
    set(key, value) {
      const j = jar();
      const encoded = encodeURIComponent(value);
      if (encoded.length > MAX_COOKIE_VALUE) return; // would be dropped by the browser anyway
      if (!j) return void fallback.set(key, value);
      try {
        j.cookie = `${encodeURIComponent(key)}=${encoded}` + attrs(options.maxAge !== undefined ? `; Max-Age=${Math.floor(options.maxAge)}` : '');
      } catch {
        /* cookies disabled */
      }
    },
    remove(key) {
      fallback.delete(key);
      const j = jar();
      if (!j) return;
      try {
        j.cookie = `${encodeURIComponent(key)}=` + attrs('; Max-Age=0');
      } catch {
        /* ignore */
      }
    },
  };
}

/** Namespaces every key: `prefixedStorage(webStorage(), 'myapp:')`. */
export function prefixedStorage(inner: StorageProvider, prefix: string): StorageProvider {
  return {
    get: (k) => inner.get(prefix + k),
    set: (k, v) => inner.set(prefix + k, v),
    remove: (k) => inner.remove(prefix + k),
  };
}
