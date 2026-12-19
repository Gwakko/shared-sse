import type { SseError } from './errors';
import type { PersistOptions } from './persistence';
import type { StorageProvider } from './storage';

export type Unsubscribe = () => void;
import type { MetricEvent } from './metrics';
import type { SharedWorkerLike } from './worker/protocol';

/** While `reconnecting`: which attempt, how long the backoff is, and when it ends (epoch ms). */
export interface ReconnectInfo {
  attempt: number;
  delayMs: number;
  nextAttemptAt: number;
}

export type TabRole = 'leader' | 'follower';
export type EventMap = Record<string, unknown>;

/**
 * - `idle`        not started
 * - `connecting`  first attempt in flight
 * - `connected`   stream open
 * - `reconnecting` backing off / retrying after a drop
 * - `offline`     browser offline — paused, NOT burning retries
 * - `failed`      gave up (retries exhausted or fatal error); needs `reconnect()`
 * - `closed`      stopped on purpose (server 204, disconnect, deauthenticate)
 * - `paused`      every tab is hidden for longer than `pauseWhenHidden`; the stream is
 *                 closed and resumes (from `Last-Event-ID`) when any tab becomes visible
 */
export type ConnectionState =
  | 'idle'
  | 'connecting'
  | 'connected'
  | 'reconnecting'
  | 'offline'
  | 'failed'
  | 'closed'
  | 'paused';

/** One dispatched SSE event as parsed from the wire. */
export interface SseMessage {
  /** `event:` field, or `"message"`. */
  event: string;
  /** Raw `data:` payload (lines joined with `\n`). */
  data: string;
  /** `id:` set by THIS event block, if any. */
  id?: string;
}

/** Metadata passed as the 2nd argument to event handlers. */
export interface EventMeta {
  event: string;
  /** `id:` of this event, if the server sent one. */
  id?: string;
  /** Last event id seen by the group at the time of delivery. */
  lastEventId?: string;
  /** True for an event replayed from the group's `history` to a tab that opened later (not live). */
  replayed?: boolean;
  /** True for a value seeded with the `initial` option (it did not come from the stream). */
  initial?: boolean;
}

export type EventHandler<T = unknown> = (data: T, meta: EventMeta) => void;

export interface Logger {
  debug(...args: unknown[]): void;
  info(...args: unknown[]): void;
  warn(...args: unknown[]): void;
  error(...args: unknown[]): void;
}

export interface BusMessage {
  id: string;
  source: string;
  topic: string;
  type: 'publish' | 'broadcast' | 'request' | 'response';
  data: unknown;
  timestamp: number;
}

/** Page visibility source. Defaults to `document`; override for workers/Electron/tests. */
export interface PageVisibility {
  readonly hidden: boolean;
  onChange(fn: () => void): Unsubscribe;
}

export type HeadersResolver = (ctx: { refresh: boolean }) => HeadersInit | Promise<HeadersInit>;

/** Options for the low-level fetch transport ({@link SseConnection}). */
export interface SseConnectionOptions {
  method?: string;
  body?: BodyInit | null;
  /** Static headers or a resolver called before EVERY (re)connect — use it so refreshed tokens are picked up. */
  headers?: HeadersInit | HeadersResolver;
  /** `same-origin` (default). Use `include` only for trusted cross-origin endpoints. */
  credentials?: RequestCredentials;
  /** Inject for tests / polyfills. Defaults to global `fetch`. */
  fetch?: typeof fetch;
  /** Seed `Last-Event-ID` (resume after leader handover / page reload). */
  lastEventId?: string;
  reconnect?: boolean;
  reconnectBaseDelay?: number;
  reconnectMaxDelay?: number;
  /** Consecutive failures before giving up (default 10; `Infinity` = never). */
  reconnectMaxRetries?: number;
  /** Uptime required to reset backoff (default 5000 ms). */
  minUptime?: number;
  /** Idle watchdog in ms; 0 disables (default 60000). */
  heartbeatTimeout?: number;
  /**
   * Reopen the stream after this many ms (±10 %), on purpose and without a backoff: for load balancers
   * and proxies that cut long connections (so you reconnect cleanly instead of hitting an error), or to
   * rebalance onto new instances. Resumes from `Last-Event-ID`; not counted as a failure. Default 0 (off).
   */
  maxStreamAge?: number;
  /**
   * Also send the resume cursor as a query parameter with this name (`?lastEventId=42`), in addition to the
   * `Last-Event-ID` header — for proxies, WAFs and gateways that strip or reject the header. The server must read
   * it (the library's hubs do with `lastEventIdParam`). Default: header only.
   */
  lastEventIdParam?: string;
  /** Max size of one line/event (default 1 MiB). */
  maxEventSize?: number;
  /** Treat 401/403 as "refresh once, then fail" (needs a headers resolver). */
  retryAuthOnce?: boolean;
  logger?: Logger;
}

export interface TokenRefreshOptions {
  /** Refresh this many ms before expiry (default 30 000). */
  leadTime?: number;
  /** Expiry as epoch ms for non-JWT tokens; return `undefined` if unknown. Default: JWT `exp`. */
  expiresAt?: (token: string) => number | undefined;
  /** Never refresh more often than this (default 5 000 ms) — guards against a token that is always "about to expire". */
  minInterval?: number;
}

export interface SharedEventSourceOptions<TEvents extends EventMap = EventMap>
  extends Omit<SseConnectionOptions, 'headers' | 'retryAuthOnce' | 'logger'> {
  /** Extra headers (static or resolver). `Authorization` is added from `auth`. */
  headers?: HeadersInit | HeadersResolver;
  /**
   * Token provider. Sent as `Authorization: <authScheme> <token>` — NEVER in the
   * URL (URLs leak into logs, history and Referer). Called with
   * `{ refresh: true }` after a 401/403 so you can mint a fresh token; return
   * a falsy value to stop retrying.
   */
  auth?: (ctx: { refresh: boolean }) => string | null | undefined | Promise<string | null | undefined>;
  /** Default `Bearer`. */
  authScheme?: string;
  /**
   * Run the connection in a SharedWorker instead of electing a leader tab: the worker owns the
   * stream and every tab is a plain follower (no election, no handover when a tab closes).
   * Pass the worker script URL (`dist/worker.global.js`) or a `new SharedWorker(...)` you created.
   * Falls back to the normal election when `SharedWorker` is unavailable. Not supported with this
   * option: `fetch`, a function `parse`, `tokenRefresh.expiresAt`, `pauseWhenHidden`, non-string `body`.
   * `auth` / `headers` callbacks keep running in your tabs (the worker asks one of them).
   */
  worker?: SharedWorkerLike | string | URL;
  /**
   * With `worker` given as a URL: restart the SharedWorker when it has been silent this long
   * (it pings every 15 s). Safari ends a worker together with the tab that created it; this brings
   * the stream back for the remaining tabs. Default 35000.
   */
  workerSilenceMs?: number;
  /**
   * Server-side filtering: the event names (topics) this tab wants. The leader asks the
   * server for the UNION over all tabs (`?topics=a,b`), so a stream carries only what some tab
   * handles. Omit to receive everything. See `subscribe()` / `unsubscribe()`.
   */
  topics?: string[];
  /**
   * Derive topics from your handlers: `on()` / `once()` / `stream()` for an event name subscribes
   * to it, removing the last handler unsubscribes. Implies server-side filtering (`topics: []` when
   * you pass none). `onAny()` and `$`-prefixed lifecycle names never add topics.
   */
  autoTopics?: boolean;
  /**
   * Guard for untrusted payloads, run in EVERY tab before handlers see an event (so it also covers
   * forged BroadcastChannel messages from other scripts). Return `false` — or throw — to reject:
   * the event is not delivered, `onError` fires with code `parse`, `metrics.counters.rejected`
   * increments, and the resume cursor still advances (a bad event is not replayed forever).
   * Use it to check shape / ranges (zod, valibot, hand-written). It runs in the tabs, so it works
   * with the `worker` transport too.
   */
  validate?: (event: string, data: unknown) => boolean;
  /**
   * Late-joiner history: keep the last N events PER EVENT NAME and replay them to tabs that open
   * later (they would otherwise only see events from now on). Replayed events carry
   * `meta.replayed === true`. Default 0 (off). Set it on every tab that wants the backlog.
   */
  history?: number;
  /**
   * Know how many tabs share the connection: `sse.tabCount`, `sse.onTabsChange()`. Tabs announce
   * themselves on the BroadcastChannel every 5 s (a few bytes) and when they leave; a tab that
   * vanished without saying so drops out after ~16 s. Default false (no timer, no traffic).
   * Set it on every tab that wants the count (tabs without it are not counted).
   */
  presence?: boolean;
  /** Query parameter used to send the topics (default `'topics'`). */
  topicsParam?: string;
  /**
   * Refresh the token BEFORE it expires instead of waiting for a 401 (leader tab only).
   * Needs `auth`. The expiry is read from the token (JWT `exp`) or from `expiresAt`;
   * shortly before it the stream is reconnected with `auth({ refresh: true })` and resumes
   * from `Last-Event-ID`.
   */
  tokenRefresh?: TokenRefreshOptions;
  /**
   * How to turn `data:` into a value. `auto` (default): JSON when it parses,
   * otherwise the raw string. `json`: JSON only (parse failures → onError and
   * the event is skipped). `text`: raw string. Or a custom function.
   */
  parse?: 'auto' | 'json' | 'text' | ((data: string, event: string) => unknown);
  /**
   * Allow `http:` URLs to non-loopback hosts from an `https:` page, and
   * cross-origin URLs together with `credentials: 'include'`. Default false.
   */
  allowInsecure?: boolean;
  /** Override the BroadcastChannel name (default: derived from the URL). */
  channelName?: string;
  /** Recent ids remembered to drop duplicates after a leader handover (default 256, 0 = off). */
  dedupeWindow?: number;
  /**
   * Name of the server event that means "my ids restarted / history is gone"
   * (default `'resync'`, `false` = off). On it the dedupe window and the resume
   * cursor are reset, so a restarted server that reuses ids is not mistaken for
   * duplicates. The event itself is still delivered to your handlers.
   */
  resyncEvent?: string | false;
  /** Max un-consumed items buffered per `stream()` (default 1000). */
  streamBuffer?: number;
  /**
   * Leader election strategy.
   *  - `auto` (default): Web Locks when available (secure contexts), else BroadcastChannel.
   *  - `locks`: Web Locks only (throws if unavailable).
   *  - `broadcast`: heartbeat-based election over BroadcastChannel.
   * Web Locks releases leadership automatically when a tab crashes or is
   * killed, with no heartbeat timers (which browsers throttle in background tabs).
   */
  election?: 'auto' | 'locks' | 'broadcast' | 'worker-core' | 'worker-tab'; // the last two are set internally by `worker`
  /** Inject a LockManager (tests / polyfills). Defaults to `navigator.locks`. */
  locks?: LockManager;
  /**
   * Close the stream when EVERY tab of this endpoint has been hidden for this
   * many ms; reopen as soon as any tab is visible, resuming from
   * `Last-Event-ID` (the server must replay missed events). Saves battery and
   * server connections. Off by default; sensible values: 30_000 – 300_000.
   */
  pauseWhenHidden?: number;
  /**
   * Where to persist state across page reloads. Inject any provider:
   * `webStorage('session')`, `webStorage('local')`, `cookieStorage()`, your own
   * IndexedDB / native / encrypted store. Omit → nothing is ever persisted.
   * See {@link PersistOptions} for what is stored (resume cursor by default).
   */
  storage?: StorageProvider;
  persist?: PersistOptions;
  /** Override visibility detection (default: `document.hidden` / `visibilitychange`). */
  pageVisibility?: PageVisibility;
  electionTimeout?: number;
  leaderHeartbeat?: number;
  leaderTimeout?: number;
  leaderPingTimeout?: number;
  /** Re-verify the leader when a tab becomes visible (default true). */
  recoverOnActivate?: boolean;
  debug?: boolean;
  logger?: Logger;
  /**
   * Observability hook: called for every counter increment (`value: 1`) and every
   * fan-out latency sample. Counters are also readable via `sse.metrics`.
   * Per tab; must be cheap; exceptions are isolated.
   */
  onMetric?: (event: MetricEvent) => void;
  /**
   * Detect lost events: with sequential numeric ids (`id: 41`, `id: 42`, …) a jump ahead means events
   * were missed (the server's replay buffer overflowed, a proxy dropped data). Called with the gap;
   * also counted in `metrics.counters.gaps`. Typical reaction: refetch the state.
   * Only meaningful when ids are consecutive: server-side `topics` filtering skips ids on purpose,
   * so detection is off while topics are in use. Per tab; exceptions are isolated.
   */
  onGap?: (gap: { expected: number; got: number; missed: number; event: string }) => void;
  /**
   * Seed `latest()` (and so the adapters' event hooks / stores) with values you already have — typically
   * the state you rendered on the server — so the first client render matches it and shows data before
   * the first event arrives. Handlers are not called; the first real event replaces the value.
   * @example initial: { price: { v: 42 } }
   */
  initial?: Record<string, unknown>;
  /**
   * Framework adapters (Vue, Angular, Svelte) do not connect while server-side rendering — there is no
   * `window`, and a page render must not open a stream. Set `true` to connect anyway (e.g. a Node
   * process that uses an adapter as a plain client). Ignored by `new SharedEventSource()` itself.
   */
  server?: boolean;
  /** Phantom field that carries the event map type. */
  readonly __events?: TEvents;
}

export type { SseError };
