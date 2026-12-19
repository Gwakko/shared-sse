import { SSE_DEFAULTS } from './constants';
import type { StorageProvider } from './storage';
import type { Logger } from './types';
import { hash } from './utils/security';

export interface PersistOptions {
  /** Remember `Last-Event-ID` so a page reload resumes instead of starting over. Default true. */
  lastEventId?: boolean;
  /**
   * Remember the token passed to `authenticate()`. Default **false**: anything in
   * storage is readable by every script on the page. Prefer the `auth()` callback
   * reading from where you already keep the session.
   */
  token?: boolean;
  /**
   * Remember `pause()` so a reload (or a new tab, with a shared storage) stays on hold until `resume()`.
   * Default false: a user who paused and forgot would otherwise come back to a dead page.
   */
  paused?: boolean;
  /** Stored cursors older than this (ms) are ignored. Default 5 min (servers keep a bounded replay buffer). */
  maxAge?: number;
  /** Separates data per user/tenant (e.g. user id) so a different login never resumes someone else's cursor. */
  scope?: string;
  /** Min ms between writes of the cursor (default 1000). Bursts collapse into one write. */
  interval?: number;
  /** Key prefix (default `shared-sse`). */
  prefix?: string;
}

/** Hard limits for anything read back from storage — it is untrusted input. */
const MAX_ID_LENGTH = 512;
const MAX_TOKEN_LENGTH = 8192;
// eslint-disable-next-line no-control-regex
const CONTROL_CHARS = /[\u0000-\u001f\u007f]/;

interface Record_ {
  v: 1;
  /** value */
  d: string;
  /** written-at (ms) */
  t: number;
}

/**
 * Best-effort persistence on top of any {@link StorageProvider}.
 * Every call is wrapped: a throwing / rejecting / hanging provider degrades to
 * "not persisted" and never reaches the stream.
 */
export class StateStore {
  private readonly idKey: string;
  private readonly tokenKey: string;
  private readonly holdKey: string;
  private readonly maxAge: number;
  private readonly interval: number;
  private pending: string | undefined;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private disposed = false;
  readonly persistToken: boolean;
  readonly persistId: boolean;
  readonly persistHold: boolean;

  constructor(
    private readonly storage: StorageProvider,
    endpoint: string,
    options: PersistOptions = {},
    private readonly log?: Logger,
  ) {
    // Scope the key by endpoint (+ user scope) so two streams never read each other's cursor.
    const ns = [options.prefix ?? 'shared-sse', hash(endpoint), options.scope ? hash(options.scope) : '-'].join(':');
    this.idKey = `${ns}:lei`;
    this.tokenKey = `${ns}:tok`;
    this.holdKey = `${ns}:hold`;
    this.maxAge = options.maxAge ?? SSE_DEFAULTS.PERSIST_MAX_AGE;
    this.interval = options.interval ?? SSE_DEFAULTS.PERSIST_INTERVAL;
    this.persistId = options.lastEventId ?? true;
    this.persistToken = options.token ?? false;
    this.persistHold = options.paused ?? false;
  }

  // ─── last event id ───────────────────────────────────────────────────────

  async loadLastEventId(): Promise<string | undefined> {
    if (!this.persistId) return undefined;
    const id = await this.read(this.idKey, MAX_ID_LENGTH, true);
    return id;
  }

  /** Debounced: a burst of events costs one write. */
  saveLastEventId(id: string | undefined): void {
    if (!this.persistId || this.disposed || !id || id.length > MAX_ID_LENGTH || CONTROL_CHARS.test(id)) return;
    this.pending = id;
    if (this.timer) return;
    this.timer = setTimeout(() => this.flush(), this.interval);
  }

  /** Write any pending cursor NOW (pagehide / dispose). */
  flush(): void {
    if (this.timer) clearTimeout(this.timer);
    this.timer = null;
    const id = this.pending;
    this.pending = undefined;
    if (id !== undefined) this.write(this.idKey, id);
  }

  clearLastEventId(): void {
    this.pending = undefined;
    if (this.timer) clearTimeout(this.timer);
    this.timer = null;
    this.remove(this.idKey);
  }

  // ─── token (opt-in) ──────────────────────────────────────────────────────

  async loadToken(): Promise<string | undefined> {
    if (!this.persistToken) return undefined;
    return this.read(this.tokenKey, MAX_TOKEN_LENGTH, false);
  }

  saveToken(token: string): void {
    if (this.persistToken && !CONTROL_CHARS.test(token) && token.length <= MAX_TOKEN_LENGTH) this.write(this.tokenKey, token);
  }

  clearToken(): void {
    this.remove(this.tokenKey);
  }

  // ─── pause() (opt-in) ────────────────────────────────────────────────────

  async loadHeld(): Promise<boolean> {
    if (!this.persistHold) return false;
    return (await this.read(this.holdKey, 1, false)) === '1';
  }

  saveHeld(held: boolean): void {
    if (!this.persistHold || this.disposed) return;
    if (held) this.write(this.holdKey, '1');
    else this.remove(this.holdKey);
  }

  dispose(): void {
    this.flush();
    this.disposed = true;
  }

  // ─── guarded provider access ─────────────────────────────────────────────

  private async read(key: string, maxLen: number, expires: boolean): Promise<string | undefined> {
    let raw: string | null | undefined;
    try {
      raw = await this.storage.get(key);
    } catch (e) {
      this.log?.debug('[SharedSSE] storage read failed', e);
      return undefined; // provider problem: leave the entry alone
    }
    if (!raw) return undefined;

    // From here on the DATA is bad, not the provider: drop it so it can't fail forever.
    let rec: Partial<Record_> | null;
    try {
      rec = JSON.parse(raw) as Partial<Record_> | null;
    } catch {
      return this.discard(key);
    }
    if (!rec || rec.v !== 1 || typeof rec.d !== 'string' || typeof rec.t !== 'number') return this.discard(key);
    if (rec.d.length === 0 || rec.d.length > maxLen || CONTROL_CHARS.test(rec.d)) return this.discard(key);
    if (expires && (Date.now() - rec.t > this.maxAge || rec.t > Date.now() + 60_000)) return this.discard(key);
    return rec.d;
  }

  private discard(key: string): undefined {
    this.remove(key);
    return undefined;
  }

  private write(key: string, value: string): void {
    const rec: Record_ = { v: 1, d: value, t: Date.now() };
    this.guard(() => this.storage.set(key, JSON.stringify(rec)));
  }

  private remove(key: string): void {
    this.guard(() => this.storage.remove(key));
  }

  private guard(fn: () => void | Promise<void>): void {
    try {
      const r = fn();
      if (r && typeof (r as Promise<void>).catch === 'function') (r as Promise<void>).catch((e) => this.log?.debug('[SharedSSE] storage op failed', e));
    } catch (e) {
      this.log?.debug('[SharedSSE] storage op failed', e);
    }
  }
}
