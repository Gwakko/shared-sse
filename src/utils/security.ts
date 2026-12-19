import { SseError } from '../errors';

const UNSAFE_KEYS = new Set(['__proto__', 'constructor', 'prototype']);

/**
 * JSON.parse that drops prototype-pollution keys. Server data is untrusted;
 * handlers often `Object.assign` / spread it into state.
 */
export function safeJsonParse(text: string): unknown {
  return JSON.parse(text, (key, value) => (UNSAFE_KEYS.has(key) ? undefined : value));
}

function isLoopback(host: string): boolean {
  return host === 'localhost' || host === '127.0.0.1' || host === '[::1]' || host.endsWith('.localhost');
}

/**
 * Resolve and vet the endpoint URL.
 *  - only http(s) (blocks `javascript:`, `data:`, `file:`, `blob:`);
 *  - plain `http:` only for loopback, or when the page itself is http;
 *  - credentials are never sent cross-origin unless `allowInsecure`;
 *  - refuses URLs with embedded user:password@ (they leak into logs).
 */
export function resolveSafeUrl(input: string, opts: { credentials?: RequestCredentials; allowInsecure?: boolean }): string {
  const base = typeof location !== 'undefined' ? location.href : undefined;
  let url: URL;
  try {
    url = new URL(input, base);
  } catch {
    throw new SseError('insecure-url', `Invalid SSE URL: ${redact(input)}`);
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    throw new SseError('insecure-url', `Unsupported SSE URL protocol: ${url.protocol}`);
  }
  if (url.username || url.password) {
    throw new SseError('insecure-url', 'SSE URL must not contain credentials; use the `auth` option (Authorization header)');
  }
  if (opts.allowInsecure) return url.toString();

  const pageIsHttps = typeof location !== 'undefined' && location.protocol === 'https:';
  if (url.protocol === 'http:' && !isLoopback(url.hostname) && (pageIsHttps || typeof location === 'undefined')) {
    throw new SseError('insecure-url', 'Refusing plain http: SSE URL (tokens and data would travel unencrypted). Use https or pass allowInsecure');
  }
  if (opts.credentials === 'include' && typeof location !== 'undefined' && url.origin !== location.origin) {
    throw new SseError('insecure-url', 'credentials:"include" to a cross-origin SSE URL requires allowInsecure (confirms you trust that origin)');
  }
  return url.toString();
}

/** Strip query/hash so tokens that slipped into URLs don't reach logs or channel names. */
export function redact(url: string): string {
  const i = url.search(/[?#]/);
  return i === -1 ? url : `${url.slice(0, i)}?…`;
}

/** Small stable string hash (FNV-1a) — for channel names; not cryptographic. */
export function hash(str: string): string {
  let h = 0x811c9dc5;
  for (let i = 0; i < str.length; i++) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return (h >>> 0).toString(36);
}

/** `exp` of a JWT in epoch ms, or undefined if `token` is not a decodable JWT. Never throws. */
export function jwtExpiry(token: string): number | undefined {
  try {
    const part = token.split('.')[1];
    if (!part) return undefined;
    const b64 = part.replace(/-/g, '+').replace(/_/g, '/');
    const json = atob(b64 + '='.repeat((4 - (b64.length % 4)) % 4));
    const exp = (JSON.parse(json) as { exp?: unknown }).exp;
    return typeof exp === 'number' && Number.isFinite(exp) ? exp * 1000 : undefined;
  } catch {
    return undefined;
  }
}

/** Bounded FIFO set used to drop events replayed after a leader handover. */
export class RecentIds {
  private set = new Set<string>();
  constructor(private readonly size: number) {}

  /** @returns true if `id` is new (and records it), false if it is a duplicate. */
  add(id: string): boolean {
    if (this.size <= 0) return true;
    if (this.set.has(id)) return false;
    this.set.add(id);
    if (this.set.size > this.size) this.set.delete(this.set.values().next().value as string);
    return true;
  }

  clear(): void {
    this.set.clear();
  }
}
