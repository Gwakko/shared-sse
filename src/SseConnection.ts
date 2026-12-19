import './utils/disposable';
import { SSE_DEFAULTS } from './constants';
import { SseError } from './errors';
import { SseParser } from './SseParser';
import type { ConnectionState, HeadersResolver, ReconnectInfo, Logger, SseConnectionOptions, SseMessage, Unsubscribe } from './types';

const NOOP_LOGGER: Logger = { debug() {}, info() {}, warn() {}, error() {} };

/** Statuses that are worth retrying (everything else 4xx is fatal). */
const RETRYABLE_STATUS = new Set([408, 425, 429]);

type Outcome =
  | { type: 'retry'; stable: boolean; delay?: number; error?: SseError }
  | { type: 'fatal'; error: SseError }
  | { type: 'stop' }
  | { type: 'recycle' }
  | { type: 'aborted' };

/**
 * Fetch-based SSE client. Replaces `EventSource` because the native API:
 *  - cannot send headers → tokens end up in the URL (logs, history, Referer);
 *  - reconnects forever with a fixed delay and no backoff / cap / jitter;
 *  - gives up permanently on any non-200 or wrong content-type, inconsistently
 *    across browsers, and exposes no status code;
 *  - cannot detect a silently dead connection (proxy drop, sleep, Wi-Fi switch);
 *  - ignores `navigator.onLine`.
 *
 * Reconnect policy (all configurable):
 *  - exponential backoff with jitter, honouring `retry:` and `Retry-After`;
 *  - backoff resets only after the stream stayed up `minUptime` — a server
 *    that accepts then instantly closes no longer causes a 1 s retry loop;
 *  - gives up after `reconnectMaxRetries` → `failed` (call `reconnect()`);
 *  - 204 → stop, 401/403 → refresh credentials once then fail, other 4xx → fail;
 *  - paused while offline (does not burn retries), resumes on `online`;
 *  - idle watchdog (`heartbeatTimeout`) recycles half-open connections;
 *  - exactly one connection loop at a time (generation-guarded).
 */
export class SseConnection implements Disposable {
  private _state: ConnectionState = 'idle';
  private gen = 0;
  private running = false;
  private disposed = false;
  private abort: AbortController | null = null;
  private wake: (() => void) | null = null;
  private attempts = 0;
  private _retry: ReconnectInfo | undefined;
  private readonly retryFns = new Set<(info: ReconnectInfo | undefined) => void>();
  private authRefreshed = false;
  private serverRetry: number | undefined;
  private _lastEventId: string | undefined;
  private lastByteAt = 0;
  private lastError: SseError | undefined;
  private onlineListener: (() => void) | null = null;

  private readonly messageFns = new Set<(m: SseMessage) => void>();
  private readonly stateFns = new Set<(s: ConnectionState) => void>();
  private readonly errorFns = new Set<(e: SseError) => void>();
  private readonly log: Logger;

  private readonly opts: {
    reconnect: boolean;
    base: number;
    max: number;
    maxRetries: number;
    minUptime: number;
    heartbeatTimeout: number;
    maxStreamAge: number;
    maxEventSize: number;
    retryAuthOnce: boolean;
    credentials: RequestCredentials;
    method: string;
  };

  constructor(
    private readonly url: string | (() => string),
    private readonly options: SseConnectionOptions = {},
  ) {
    this.log = options.logger ?? NOOP_LOGGER;
    this._lastEventId = options.lastEventId || undefined;
    this.opts = {
      reconnect: options.reconnect ?? true,
      base: options.reconnectBaseDelay ?? SSE_DEFAULTS.RECONNECT_BASE_DELAY,
      max: options.reconnectMaxDelay ?? SSE_DEFAULTS.RECONNECT_MAX_DELAY,
      maxRetries: options.reconnectMaxRetries ?? SSE_DEFAULTS.RECONNECT_MAX_RETRIES,
      minUptime: options.minUptime ?? SSE_DEFAULTS.MIN_UPTIME,
      heartbeatTimeout: options.heartbeatTimeout ?? SSE_DEFAULTS.HEARTBEAT_TIMEOUT,
      maxStreamAge: options.maxStreamAge ?? 0,
      maxEventSize: options.maxEventSize ?? SSE_DEFAULTS.MAX_EVENT_SIZE,
      retryAuthOnce: options.retryAuthOnce ?? false,
      credentials: options.credentials ?? 'same-origin',
      method: options.method ?? 'GET',
    };
  }

  get state(): ConnectionState {
    return this._state;
  }

  /** Sticky last `id:` seen — send as `Last-Event-ID` on resume. */
  get lastEventId(): string | undefined {
    return this._lastEventId;
  }

  /** Forget the resume cursor (the server told us its ids restarted). */
  resetCursor(): void {
    this._lastEventId = undefined;
  }

  /** Backoff details while `reconnecting` (for a "retrying in 5 s" UI), else undefined. */
  get retryInfo(): ReconnectInfo | undefined {
    return this._retry;
  }

  /** Last fatal / terminal error, if any. */
  get error(): SseError | undefined {
    return this.lastError;
  }

  /**
   * False only for a "connected" stream that has been silent far longer than
   * the watchdog allows — i.e. a zombie whose timers were throttled. Any other
   * state is the connection making its own (possibly slow) progress.
   */
  get healthy(): boolean {
    // idle/closed are deliberate (not started / logged out / disposed), not a fault:
    // reporting them unhealthy would make verifyLeader() restart a stream the app stopped.
    if (this._state === 'connected' && this.opts.heartbeatTimeout > 0) {
      return Date.now() - this.lastByteAt < this.opts.heartbeatTimeout * 2;
    }
    return true;
  }

  onMessage(fn: (m: SseMessage) => void): Unsubscribe {
    this.messageFns.add(fn);
    return () => this.messageFns.delete(fn);
  }

  onStateChange(fn: (s: ConnectionState) => void): Unsubscribe {
    this.stateFns.add(fn);
    return () => this.stateFns.delete(fn);
  }

  onRetry(fn: (info: ReconnectInfo | undefined) => void): Unsubscribe {
    this.retryFns.add(fn);
    return () => this.retryFns.delete(fn);
  }

  onError(fn: (e: SseError) => void): Unsubscribe {
    this.errorFns.add(fn);
    return () => this.errorFns.delete(fn);
  }

  /** Start (idempotent while running). */
  start(): void {
    if (this.disposed || this.running) return;
    this.begin();
  }

  /** Stop on purpose → `closed`. Keeps `lastEventId` so `start()` can resume. */
  stop(): void {
    if (this.disposed) return;
    this.cancelCurrent();
    this.running = false;
    this.removeOnlineListener();
    this.setState('closed');
  }

  /**
   * Close the stream on purpose but remember where we were (`paused`, not
   * `closed`). Call `resume()` (or `reconnect()`) to reopen from `Last-Event-ID`.
   */
  pause(): void {
    if (this.disposed || this._state === 'paused') return;
    this.cancelCurrent();
    this.running = false;
    this.removeOnlineListener();
    this.setState('paused');
  }

  resume(): void {
    if (this._state === 'paused') this.reconnect();
  }

  /** Reset the retry budget and reconnect right now (works from any state, incl. `failed`). */
  reconnect(): void {
    if (this.disposed) return;
    this.cancelCurrent();
    this.attempts = 0;
    this.authRefreshed = false;
    this.lastError = undefined;
    this.begin();
  }

  private begin(): void {
    this.running = true;
    const gen = ++this.gen;
    void this.loop(gen).catch((e) => {
      // The loop must never reject silently into an unhandled rejection.
      if (gen === this.gen) this.fail(SseError.from(e));
    });
  }

  private cancelCurrent(): void {
    this.gen++; // invalidates any in-flight loop / callbacks
    this.abort?.abort();
    this.abort = null;
    this.wake?.();
    this.wake = null;
  }

  private alive(gen: number): boolean {
    return !this.disposed && gen === this.gen;
  }

  // ─── main loop ────────────────────────────────────────────────────────────

  private async loop(gen: number): Promise<void> {
    let first = true;
    while (this.alive(gen)) {
      if (isOffline()) {
        this.setState('offline');
        await this.waitOnline(gen);
        if (!this.alive(gen)) return;
      }

      this.setRetry(undefined); // the backoff is over; this is the attempt itself
      this.setState(first && this.attempts === 0 ? 'connecting' : 'reconnecting');
      first = false;

      const outcome = await this.attempt(gen);
      if (!this.alive(gen)) return;

      switch (outcome.type) {
        case 'aborted':
          return;
        case 'stop':
          this.running = false;
          this.setState('closed');
          return;
        case 'fatal':
          this.fail(outcome.error);
          return;
        case 'recycle':
          this.attempts = 0; // not a failure: no backoff, no retry budget
          break;
        case 'retry': {
          if (outcome.stable) this.attempts = 0;
          this.attempts++;
          if (outcome.error) this.emitError(outcome.error);
          if (!this.opts.reconnect) {
            this.running = false;
            this.setState('closed');
            return;
          }
          if (this.attempts > this.opts.maxRetries) {
            this.fail(new SseError('retries-exhausted', `Gave up after ${this.opts.maxRetries} reconnect attempts`));
            return;
          }
          const delay = outcome.delay ?? this.backoffDelay(this.attempts);
          this.setRetry({ attempt: this.attempts, delayMs: delay, nextAttemptAt: Date.now() + delay });
          this.setState('reconnecting');
          this.log.debug('[SSE] retry', { attempt: this.attempts, delay });
          if (delay > 0) await this.sleep(gen, delay);
          break;
        }
      }
    }
  }

  private fail(error: SseError): void {
    this.running = false;
    this.lastError = error;
    this.emitError(error);
    this.setState('failed');
    // After a network-type failure, come back when the browser says it's online.
    if (error.code === 'retries-exhausted' || error.code === 'network' || error.code === 'timeout') {
      this.addOnlineListener();
    }
  }

  /** Equal-jitter exponential backoff; a server `retry:` replaces the base. */
  private backoffDelay(attempt: number): number {
    const base = this.serverRetry ?? this.opts.base;
    const exp = Math.min(this.opts.max, base * 2 ** Math.min(attempt - 1, 20));
    return Math.round(exp / 2 + Math.random() * (exp / 2));
  }

  // ─── single attempt ───────────────────────────────────────────────────────

  private async attempt(gen: number): Promise<Outcome> {
    const ac = new AbortController();
    this.abort = ac;
    let watchdog: ReturnType<typeof setInterval> | null = null;
    let timedOut = false;
    let recycled = false;
    let ageTimer: ReturnType<typeof setTimeout> | null = null;
    let connectedAt = 0;

    const stable = () => connectedAt > 0 && Date.now() - connectedAt >= this.opts.minUptime;

    try {
      let headers: Headers;
      try {
        headers = await this.buildHeaders(this.authRefreshed);
      } catch (e) {
        const err = e instanceof SseError ? e : new SseError('auth', e instanceof Error ? e.message : 'auth failed', undefined, { cause: e });
        return { type: 'fatal', error: err };
      }
      if (!this.alive(gen)) return { type: 'aborted' };

      const doFetch = this.options.fetch ?? globalThis.fetch;
      if (typeof doFetch !== 'function') {
        return { type: 'fatal', error: new SseError('protocol', 'fetch is not available in this environment') };
      }

      let res: Response;
      try {
        res = await doFetch(this.withCursor(typeof this.url === 'function' ? this.url() : this.url), {
          method: this.opts.method,
          headers,
          body: this.options.body ?? undefined,
          credentials: this.opts.credentials,
          cache: 'no-store',
          redirect: 'follow',
          signal: ac.signal,
        });
      } catch (e) {
        if (!this.alive(gen) || ac.signal.aborted) return { type: 'aborted' };
        return { type: 'retry', stable: false, error: new SseError('network', e instanceof Error ? e.message : 'network error', undefined, { cause: e }) };
      }
      if (!this.alive(gen)) {
        void res.body?.cancel().catch(() => {});
        return { type: 'aborted' };
      }

      const status = res.status;
      if (status === 204) {
        void res.body?.cancel().catch(() => {});
        return { type: 'stop' }; // server says "don't reconnect" (spec behaviour)
      }
      if (status === 401 || status === 403) {
        void res.body?.cancel().catch(() => {});
        if (this.opts.retryAuthOnce && !this.authRefreshed) {
          this.authRefreshed = true; // next attempt asks the resolver for a fresh token
          return { type: 'retry', stable: false, delay: 0 };
        }
        return { type: 'fatal', error: new SseError('auth', `Unauthorized (${status})`, status) };
      }
      if (status >= 500 || RETRYABLE_STATUS.has(status)) {
        void res.body?.cancel().catch(() => {});
        return {
          type: 'retry',
          stable: false,
          delay: parseRetryAfter(res.headers.get('retry-after')),
          error: new SseError('http', `HTTP ${status}`, status),
        };
      }
      if (status !== 200) {
        void res.body?.cancel().catch(() => {});
        return { type: 'fatal', error: new SseError('http', `HTTP ${status}`, status) };
      }
      if (!/^text\/event-stream\b/i.test(res.headers.get('content-type') ?? '')) {
        void res.body?.cancel().catch(() => {});
        return { type: 'fatal', error: new SseError('content-type', `Expected text/event-stream, got "${res.headers.get('content-type') ?? ''}"`, status) };
      }
      if (!res.body) {
        return { type: 'retry', stable: false, error: new SseError('protocol', 'Response has no body') };
      }

      // ── connected ──
      connectedAt = Date.now();
      this.lastByteAt = connectedAt;
      this.authRefreshed = false;
      this.lastError = undefined;
      this.setState('connected');

      if (this.opts.maxStreamAge > 0) {
        // Planned recycle (a load balancer or proxy cuts long streams anyway): ±10 % so tabs of many users do not all reconnect at once.
        const jitter = 1 + (Math.random() - 0.5) * 0.2;
        ageTimer = setTimeout(() => {
          recycled = true;
          ac.abort();
        }, this.opts.maxStreamAge * jitter);
      }

      if (this.opts.heartbeatTimeout > 0) {
        const period = Math.max(50, Math.min(5000, Math.floor(this.opts.heartbeatTimeout / 4)));
        watchdog = setInterval(() => {
          if (Date.now() - this.lastByteAt > this.opts.heartbeatTimeout) {
            timedOut = true;
            ac.abort();
          }
        }, period);
      }

      const parser = new SseParser(
        {
          onEvent: (m) => this.deliver(gen, m),
          onRetry: (ms) => {
            this.serverRetry = Math.min(Math.max(ms, SSE_DEFAULTS.MIN_SERVER_DELAY), this.opts.max);
          },
          onId: (id) => {
            this._lastEventId = id;
          },
        },
        this.opts.maxEventSize,
      );

      const decoder = new TextDecoder('utf-8');
      const reader = res.body.getReader();
      try {
        for (;;) {
          const { done, value } = await reader.read();
          if (!this.alive(gen)) return { type: 'aborted' };
          if (done) break;
          this.lastByteAt = Date.now();
          parser.feed(decoder.decode(value, { stream: true }));
        }
        parser.feed(decoder.decode()); // flush multi-byte tail
        parser.reset();
        // Server closed the stream cleanly → reconnect (per spec), with backoff.
        return { type: 'retry', stable: stable() };
      } catch (e) {
        if (!this.alive(gen)) return { type: 'aborted' };
        if (recycled) return { type: 'recycle' };
        if (e instanceof SseError && e.code === 'protocol') {
          // Oversized / malformed stream: reconnecting would just repeat it.
          return { type: 'fatal', error: e };
        }
        if (timedOut) {
          return { type: 'retry', stable: stable(), error: new SseError('timeout', `No data for ${this.opts.heartbeatTimeout} ms`) };
        }
        if (ac.signal.aborted) return { type: 'aborted' };
        return { type: 'retry', stable: stable(), error: new SseError('network', e instanceof Error ? e.message : 'stream error', undefined, { cause: e }) };
      } finally {
        void reader.cancel().catch(() => {});
      }
    } finally {
      if (watchdog) clearInterval(watchdog);
      if (ageTimer) clearTimeout(ageTimer);
      if (this.abort === ac) this.abort = null;
      ac.abort(); // release the socket if we exit early
    }
  }

  /** `lastEventIdParam`: also put the cursor in the query string, for proxies that strip `Last-Event-ID`. */
  private withCursor(url: string): string {
    const param = this.options.lastEventIdParam;
    if (!param || !this._lastEventId) return url;
    const hash = url.indexOf('#');
    const base = hash < 0 ? url : url.slice(0, hash);
    const tail = hash < 0 ? '' : url.slice(hash);
    return `${base}${base.includes('?') ? '&' : '?'}${encodeURIComponent(param)}=${encodeURIComponent(this._lastEventId)}${tail}`;
  }

  private async buildHeaders(refresh: boolean): Promise<Headers> {
    const h = new Headers();
    const src = this.options.headers;
    const resolved = typeof src === 'function' ? await (src as HeadersResolver)({ refresh }) : src;
    if (resolved) new Headers(resolved).forEach((v, k) => h.set(k, v));
    h.set('Accept', 'text/event-stream');
    // No `Cache-Control` request header: fetch's `cache: 'no-store'` already bypasses caches, and a
    // non-safelisted header would force every cross-origin server to allow it in its CORS preflight.
    if (this._lastEventId) h.set('Last-Event-ID', this._lastEventId);
    return h;
  }

  private deliver(gen: number, m: SseMessage): void {
    if (!this.alive(gen)) return;
    for (const fn of this.messageFns) {
      try {
        fn(m);
      } catch (e) {
        this.log.error('[SSE] message handler threw', e); // one bad handler must not kill the stream
      }
    }
  }

  // ─── online / sleep helpers ───────────────────────────────────────────────

  private sleep(gen: number, ms: number): Promise<void> {
    return new Promise<void>((resolve) => {
      const t = setTimeout(done, ms);
      const self = this;
      function done() {
        clearTimeout(t);
        if (self.wake === done) self.wake = null;
        resolve();
      }
      this.wake = done;
      if (!this.alive(gen)) done();
    });
  }

  private waitOnline(gen: number): Promise<void> {
    return new Promise<void>((resolve) => {
      if (typeof window === 'undefined') return resolve();
      const done = () => {
        window.removeEventListener('online', done);
        if (this.wake === done) this.wake = null;
        resolve();
      };
      window.addEventListener('online', done);
      this.wake = done;
      if (!this.alive(gen) || !isOffline()) done();
    });
  }

  private addOnlineListener(): void {
    if (typeof window === 'undefined' || this.onlineListener) return;
    this.onlineListener = () => {
      this.removeOnlineListener();
      if (this._state === 'failed') this.reconnect();
    };
    window.addEventListener('online', this.onlineListener);
  }

  private removeOnlineListener(): void {
    if (this.onlineListener && typeof window !== 'undefined') window.removeEventListener('online', this.onlineListener);
    this.onlineListener = null;
  }

  private setRetry(info: ReconnectInfo | undefined): void {
    if (!info && !this._retry) return;
    this._retry = info;
    for (const fn of this.retryFns) {
      try {
        fn(info);
      } catch (e) {
        this.log.error('[SSE] retry handler threw', e);
      }
    }
  }

  private setState(s: ConnectionState): void {
    if (s !== 'reconnecting') this.setRetry(undefined);
    if (this._state === s) return;
    this._state = s;
    this.log.debug('[SSE] state', s);
    for (const fn of this.stateFns) {
      try {
        fn(s);
      } catch (e) {
        this.log.error('[SSE] state handler threw', e);
      }
    }
  }

  private emitError(e: SseError): void {
    for (const fn of this.errorFns) {
      try {
        fn(e);
      } catch {
        /* ignore */
      }
    }
  }

  [Symbol.dispose](): void {
    if (this.disposed) return;
    this.cancelCurrent();
    this.disposed = true;
    this.running = false;
    this.removeOnlineListener();
    this._state = 'closed';
    this.messageFns.clear();
    this.stateFns.clear();
    this.errorFns.clear();
  }
}

function isOffline(): boolean {
  return typeof navigator !== 'undefined' && navigator.onLine === false;
}

/** `Retry-After`: delta-seconds or HTTP-date → ms (clamped), or undefined. */
export function parseRetryAfter(value: string | null): number | undefined {
  if (!value) return undefined;
  const v = value.trim();
  let ms: number;
  if (/^\d+$/.test(v)) ms = Number(v) * 1000;
  else {
    const t = Date.parse(v);
    if (Number.isNaN(t)) return undefined;
    ms = t - Date.now();
  }
  return Math.min(Math.max(ms, 0), SSE_DEFAULTS.MAX_SERVER_DELAY);
}
