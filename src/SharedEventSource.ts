import './utils/disposable';
import { generateId } from './utils/id';
import { MessageBus } from './MessageBus';
import { TabCoordinator } from './TabCoordinator';
import { LockCoordinator } from './LockCoordinator';
import { StateStore } from './persistence';
import type { Coordinator } from './Coordinator';
import { SseConnection } from './SseConnection';
import { SubscriptionManager } from './SubscriptionManager';
import { SseError, type SerializedSseError } from './errors';
import { BUS, CHANNEL_PREFIX, LIFECYCLE, SSE_DEFAULTS, busVisReply } from './constants';
import { jwtExpiry } from './utils/security';
import { StaticCoordinator } from './StaticCoordinator';
import type { FromWorker, PortLike, SharedWorkerLike, ToWorker, WorkerOptions } from './worker/protocol';
import { Metrics, type MetricsSnapshot } from './metrics';
import { RecentIds, hash, redact, resolveSafeUrl, safeJsonParse } from './utils/security';
import type {
  ReconnectInfo,
  ConnectionState,
  EventHandler,
  EventMap,
  EventMeta,
  Logger,
  PageVisibility,
  SharedEventSourceOptions,
  SseMessage,
  TabRole,
  Unsubscribe,
} from './types';

const TOPIC_RE = /^[A-Za-z0-9._:-]{1,64}$/;
const MAX_TOPICS = 100;
/** How long a new leader waits for the other tabs' topics before its first request. */
const TOPICS_QUERY_WINDOW_MS = 60;

function validTopic(t: string): string {
  if (typeof t !== 'string' || !TOPIC_RE.test(t)) {
    throw new SseError('protocol', `Invalid topic ${JSON.stringify(String(t).slice(0, 20))}: use 1–64 chars of A–Z a–z 0–9 . _ : -`);
  }
  return t;
}

/** How long connect() waits for the worker to take over the stream. */
/** Options for `on` / `once` / `onAny`. */
export interface ListenOptions {
  /** Unsubscribe when this signal aborts (immediately if it already has). */
  signal?: AbortSignal;
  /**
   * At most one call per this many ms: the first event goes through at once, then only the NEWEST one
   * seen during the window is delivered when it ends (the ones in between are dropped). For feeds that
   * outpace the UI (prices, cursors, progress). Use `onBatch` when you need every event. `on` / `onAny` only.
   */
  throttle?: number;
}

/** Options for `onBatch`. */
export interface BatchOptions extends ListenOptions {
  /** Max wait before delivering what has been collected, ms. Default 100. */
  interval?: number;
  /** Deliver at once when this many events are waiting. Default 100. */
  maxSize?: number;
}

const NUMERIC_ID = /^\d{1,15}$/;
const PRESENCE_INTERVAL_MS = 5000;
const PRESENCE_EXPIRE_MS = 16_000;
const MAX_LATEST_EVENTS = 200;
const WORKER_READY_TIMEOUT_MS = 3000;
const WORKER_SILENCE_MS = 35_000; // the worker pings every 15 s; ~2 missed pings = it is gone

const HISTORY_MAX_EVENT_NAMES = 100;

const NOOP_LOGGER: Logger = { debug() {}, info() {}, warn() {}, error() {} };

interface WireMessage {
  event: string;
  data: unknown;
  id?: string;
  lastEventId?: string;
  /** Leader's clock when the event arrived (fan-out latency). */
  ts?: number;
}

interface WireState {
  state: ConnectionState;
  lastEventId?: string;
  /** `undefined` = tab never used runtime auth; `null` = explicitly deauthenticated. */
  token?: string | null;
  /** tabId of the joiner this reply answers; other tabs ignore it. */
  to?: string;
  retry?: ReconnectInfo;
  /** The group was put on hold with `pause()`. */
  held?: boolean;
}

/**
 * SharedEventSource — ONE Server-Sent Events connection shared by every tab of
 * an origin.
 *
 * The leader tab owns the (fetch-based, hardened) stream; followers receive
 * events over BroadcastChannel. When the leader goes away another tab takes
 * over and resumes from the shared `Last-Event-ID`, so events are neither lost
 * nor (thanks to id de-duplication) delivered twice.
 *
 * @example
 * type Events = { 'order.created': { id: string }; ping: number };
 * const sse = new SharedEventSource<Events>('/api/stream', {
 *   auth: () => localStorage.getItem('token'),
 * });
 * sse.on('order.created', (o) => render(o.id));
 * await sse.connect();
 */
export class SharedEventSource<TEvents extends EventMap = EventMap> implements Disposable {
  private readonly url: string;
  private readonly tabId = generateId();
  private readonly log: Logger;
  private readonly bus: MessageBus;
  private readonly coordinator: Coordinator;
  private readonly vis: PageVisibility | null;
  private readonly store: StateStore | null;
  private readonly pauseMs: number | undefined;
  private readonly ownTopics = new Set<string>();
  private readonly remoteTopics = new Map<string, Set<string>>();
  private topicsEnabled = false;
  private activeTopics = new Set<string>();
  private topicsStartTimer: ReturnType<typeof setTimeout> | null = null;
  private tokenTimer: ReturnType<typeof setTimeout> | null = null;
  private forceRefresh = false;
  private lastScheduledToken: string | undefined;
  private pauseTimer: ReturnType<typeof setTimeout> | null = null;
  private pausing = false;
  private readonly subs: SubscriptionManager;
  /** Topics added by `autoTopics` (an explicit `subscribe()` takes a name out of this set). */
  private readonly autoAdded = new Set<string>();
  private readonly syncStore = new Map<string, unknown>();
  private readonly seen: RecentIds;
  private readonly _metrics: Metrics;
  private readonly streamWakers = new Set<() => void>();
  private readonly history = new Map<string, { seq: number; event: string; data: unknown; id?: string }[]>();
  private historySeq = 0;
  private historyApplied = false;
  private readonly waiters = new Set<(e: SseError) => void>();
  private readonly cleanups: Unsubscribe[] = [];
  /** `pause()` was called in some tab: the stream stays closed until `resume()`. */
  private held = false;
  /** tabId → last seen (ms); only with `presence`. Includes this tab. */
  private readonly peers = new Map<string, number>();
  private presenceTimer: ReturnType<typeof setInterval> | null = null;
  private readonly latestEvents = new Map<string, { data: unknown; meta: EventMeta; at: number }>();
  private readonly dom = new AbortController();

  /** Tab side of the SharedWorker transport (null = ordinary leader election). */
  private workerPort: PortLike | null = null;
  /** Re-creates the SharedWorker (only when this library created it from a URL). */
  private respawnWorker: (() => PortLike | null) | null = null;
  private lastWorkerMsg = Date.now();
  private workerWatch: ReturnType<typeof setInterval> | null = null;
  private readonly channelName: string;
  private workerReady: (() => void) | null = null;
  private conn: SseConnection | null = null;
  private connCleanups: Unsubscribe[] = [];
  private disposed = false;

  /** State as seen by this tab: own connection when leader, last broadcast otherwise. */
  private remoteState: ConnectionState = 'idle';
  private prevState: ConnectionState = 'idle';
  private _lastEventId: string | undefined;
  /** True while the cursor only came from storage — any live value from the group replaces it. */
  private cursorFromStorage = false;
  /** Runtime auth override. `undefined` → use `options.auth`; string → that token; null → deauthenticated. */
  private runtimeToken: string | null | undefined;
  private lastAuth: boolean;

  constructor(
    url: string,
    private readonly options: SharedEventSourceOptions<TEvents> = {} as SharedEventSourceOptions<TEvents>,
  ) {
    this.url = resolveSafeUrl(url, { credentials: options.credentials, allowInsecure: options.allowInsecure });
    this.log = options.debug ? (options.logger ?? console) : NOOP_LOGGER;
    this.subs = new SubscriptionManager((e, has) => this.onHandlerChange(e, has));
    this._metrics = new Metrics(options.onMetric);
    if (options.autoTopics) this.topicsEnabled = true;
    if (options.topics !== undefined) {
      this.topicsEnabled = true;
      for (const t of options.topics) this.ownTopics.add(validTopic(t));
    }
    this.seen = new RecentIds(options.dedupeWindow ?? SSE_DEFAULTS.DEDUPE_WINDOW);
    this.lastAuth = !!options.auth;
    this._lastEventId = options.lastEventId || undefined;
    this.store = options.storage ? new StateStore(options.storage, this.url, options.persist, this.log) : null;

    // Channel scoped per endpoint — two different streams on one origin must
    // not share an election.
    const channel = options.channelName ?? `${CHANNEL_PREFIX}:${hash(this.url)}`;
    this.channelName = channel;
    this.bus = new MessageBus(channel, this.tabId);
    this.workerPort = this.setupWorker(channel);
    this.coordinator = this.createCoordinator(channel);
    this.vis = options.pageVisibility ?? defaultVisibility();
    if (options.initial) {
      for (const [event, data] of Object.entries(options.initial)) {
        if (!event.startsWith('$')) this.remember(event, data, { event, id: undefined, lastEventId: undefined, initial: true });
      }
    }
    this.pauseMs = options.pauseWhenHidden !== undefined && this.vis ? Math.max(0, options.pauseWhenHidden) : undefined;

    // A leader is healthy while its connection is making progress. Crucially,
    // a leader that is merely retrying (server down) stays healthy — otherwise
    // every tab would take over in turn and hammer the dead server.
    // Deauthenticated = deliberately idle, so nothing to heal (no conn exists either).
    this.coordinator.setHealthCheck(() => (this.runtimeToken === null ? true : (this.conn?.healthy ?? false)));
    this.cleanups.push(
      this.coordinator.onLeaderUnhealthy(() => {
        this.log.warn('[SharedSSE] leader connection unhealthy — reconnecting');
        this.reconnectConn();
      }),
    );

    this.cleanups.push(
      this.bus.subscribe<WireMessage>(BUS.MESSAGE, (m) => this.onWireMessage(m)),
      this.bus.subscribe<{ type: string; state?: ConnectionState; error?: SerializedSseError; isLeader?: boolean }>(
        BUS.LIFECYCLE,
        (m) => this.onLifecycle(m),
      ),
      this.bus.subscribe<void>(BUS.RECONNECT, () => {
        if (this.coordinator.isLeader) this.reconnectConn();
      }),
      this.bus.subscribe<{ to?: string; messages?: unknown }>(BUS.HISTORY, (m) => this.onHistory(m)),
      this.bus.subscribe<{ from?: string; topics?: unknown }>(BUS.TOPICS, (m) => this.onTopicsAnnounce(m)),
      this.bus.subscribe<void>(BUS.TOPICS_QUERY, () => {
        if (this.topicsEnabled) this.announceTopics();
      }),
      this.bus.subscribe<{ visible: boolean }>(BUS.VISIBILITY, (m) => this.onVisibilityAnnounce(!!m?.visible)),
      this.bus.subscribe<{ replyId: string }>(BUS.VIS_QUERY, (q) => {
        // Only visible tabs answer; silence means "hidden".
        if (this.vis && !this.vis.hidden && typeof q?.replyId === 'string') this.bus.publish(busVisReply(q.replyId), true);
      }),
      this.bus.subscribe<{ key: string; value: unknown }>(BUS.SYNC, (m) => {
        if (typeof m?.key !== 'string') return;
        this.syncStore.set(m.key, m.value);
        this.subs.emit(`$sync:${m.key}`, m.value);
      }),
      this.bus.subscribe<{ from?: string; left?: boolean; reply?: boolean }>(BUS.PRESENCE, (m) => this.onPresence(m)),
      this.bus.subscribe<{ held: boolean }>(BUS.HOLD, (m) => this.applyHold(!!m?.held)),
      this.bus.subscribe<{ token: string | null }>(BUS.AUTH, (m) => this.applyToken(m?.token ?? null, false)),
      this.bus.subscribe<{ from?: string; history?: boolean }>(BUS.HELLO, (h) => {
        if (!this.coordinator.isLeader) return;
        if (h?.history) this.sendHistory(h.from);
        // Addressed to the joiner: a broadcast reply would make EVERY follower react to it.
        const reply: WireState = {
          state: this.conn?.state ?? 'idle',
          lastEventId: this._lastEventId,
          token: this.runtimeToken,
          to: h?.from,
          retry: this.conn?.retryInfo,
          held: this.held,
        };
        this.bus.publish(BUS.STATE, reply);
      }),
      this.bus.subscribe<WireState>(BUS.STATE, (s) => {
        if (this.coordinator.isLeader || !s) return;
        if (s.to !== undefined && s.to !== this.tabId) return; // someone else's HELLO reply
        if (s.lastEventId && (!this._lastEventId || this.cursorFromStorage)) {
          this._lastEventId = s.lastEventId;
          this.cursorFromStorage = false;
        }
        if (s.token !== undefined && this.runtimeToken === undefined) this.runtimeToken = s.token;
        // For a late joiner this is a normal idle → <state> transition, so
        // onConnect() etc. fire as if it had been there from the start.
        this.retryInfo = s.retry;
        if (s.held !== undefined) this.held = s.held;
        this.onLifecycle({ type: 'state', state: s.state });
        // The group gave up before this page existed (server was down, now maybe back).
        // Opening a page is a fresh reason to try again — once per joining tab, so it
        // cannot become a retry storm.
        if (s.state === 'failed') this.bus.publish(BUS.RECONNECT, undefined);
      }),
    );

    this.coordinator.onBecomeLeader(() => {
      this._metrics.inc('leaderTerms');
      this.becomeLeader();
      this.bus.broadcast(BUS.LIFECYCLE, { type: 'leader', isLeader: true });
    });
    this.coordinator.onLoseLeadership(() => {
      this.loseLeadership();
      this.bus.broadcast(BUS.LIFECYCLE, { type: 'leader', isLeader: false });
    });

    this.installDomListeners();
  }

  // ─── status ───────────────────────────────────────────────────────────────

  get tabRole(): TabRole {
    return this.coordinator.isLeader ? 'leader' : 'follower';
  }

  /** Connection state of the SHARED stream (same value in every tab). */
  get state(): ConnectionState {
    return this.coordinator.isLeader && this.conn ? this.conn.state : this.remoteState;
  }

  get connected(): boolean {
    return this.state === 'connected';
  }

  /** Last event id seen by the group (what a new leader resumes from). */
  get lastEventId(): string | undefined {
    return this._lastEventId;
  }

  get isActive(): boolean {
    return this.vis ? !this.vis.hidden : true;
  }

  /** While `reconnecting`: attempt number, backoff and when the next attempt starts (any tab). Undefined otherwise. */
  get reconnectInfo(): ReconnectInfo | undefined {
    return this.state === 'reconnecting' ? this.retryInfo : undefined;
  }

  /** One-call diagnostic snapshot for logs, bug reports and a debug panel. Contains no tokens. */
  debugInfo(): {
    url: string;
    state: ConnectionState;
    tabRole: TabRole;
    transport: 'tab-election' | 'shared-worker';
    lastEventId: string | undefined;
    authenticated: boolean;
    topics: string[];
    historyEvents: Record<string, number>;
    metrics: MetricsSnapshot;
    reconnect: ReconnectInfo | undefined;
    disposed: boolean;
  } {
    return {
      url: redact(this.url),
      state: this.state,
      tabRole: this.tabRole,
      transport: this.workerPort ? 'shared-worker' : 'tab-election',
      lastEventId: this._lastEventId,
      authenticated: this.isAuthenticated,
      topics: [...this.ownTopics],
      historyEvents: Object.fromEntries([...this.history].map(([k, v]) => [k, v.length])),
      metrics: this.metrics,
      reconnect: this.reconnectInfo,
      disposed: this.disposed,
    };
  }

  /** Snapshot of this tab's counters and fan-out latency (see `onMetric` for push). */
  get metrics(): MetricsSnapshot {
    return this._metrics.snapshot();
  }
  get isAuthenticated(): boolean {
    return this.runtimeToken !== undefined ? this.runtimeToken !== null : !!this.options.auth;
  }

  /** Join the group: ask for current state, then run the election. */
  async connect(): Promise<void> {
    if (this.disposed) return;
    await this.restore(); // BEFORE the election, so a new leader's first request already resumes
    if (this.disposed) return;
    if (this.workerPort) await this.initWorker();
    if (this.disposed) return;
    this.startPresence();
    this.bus.publish(BUS.HELLO, { from: this.tabId, history: (this.options.history ?? 0) > 0 });
    if (this.topicsEnabled) this.announceTopics();
    this.announceVisibility();
    await this.coordinator.elect();
  }

  /**
   * Load persisted state. Bounded: a slow async provider delays the connection
   * by at most STORAGE_LOAD_TIMEOUT, then we connect without it.
   */
  private async restore(): Promise<void> {
    const store = this.store;
    if (!store) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<undefined>((r) => {
      timer = setTimeout(() => r(undefined), SSE_DEFAULTS.STORAGE_LOAD_TIMEOUT);
    });
    const loaded = Promise.all([
      this._lastEventId === undefined ? store.loadLastEventId() : undefined,
      this.runtimeToken === undefined ? store.loadToken() : undefined,
      store.loadHeld(),
    ]);
    const res = await Promise.race([loaded, timeout]);
    clearTimeout(timer);
    if (!res || this.disposed) return;
    const [id, token, held] = res;
    if (held && !this.held) this.held = true; // a live HOLD / STATE from another tab wins if it arrives first
    // Re-check: a live value (HELLO reply, authenticate()) always beats a stored one.
    if (id && this._lastEventId === undefined) {
      this._lastEventId = id;
      this.cursorFromStorage = true;
    }
    if (token && this.runtimeToken === undefined) {
      this.runtimeToken = token;
      this.lastAuth = true;
    }
  }

  // ─── subscriptions ────────────────────────────────────────────────────────

  /**
   * Subscribe to a named SSE event (`event:` field, default `message`). Works in every tab.
   * `{ signal }` unsubscribes when the signal aborts (handy for component lifetimes and `AbortController`s).
   */
  on<K extends keyof TEvents & string>(event: K, handler: (data: TEvents[K], meta: EventMeta) => void, options?: ListenOptions): Unsubscribe;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  on(event: string, handler: (data: any, meta: EventMeta) => void, options?: ListenOptions): Unsubscribe;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  on(event: string, handler: (data: any, meta: EventMeta) => void, options?: ListenOptions): Unsubscribe {
    return this.listen((h) => this.subs.on(event, h), handler, options);
  }

  once<K extends keyof TEvents & string>(event: K, handler: (data: TEvents[K], meta: EventMeta) => void, options?: ListenOptions): Unsubscribe;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  once(event: string, handler: (data: any, meta: EventMeta) => void, options?: ListenOptions): Unsubscribe;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  once(event: string, handler: (data: any, meta: EventMeta) => void, options?: ListenOptions): Unsubscribe {
    return this.bindSignal(this.subs.once(event, handler), options?.signal);
  }

  /**
   * Handle a burst of events in one call: events are collected and delivered as an array every
   * `interval` ms (default 100) or as soon as `maxSize` (default 100) is reached. Pending events are
   * flushed when you unsubscribe, so none are lost. Order is preserved. One render per burst instead of one per event.
   */
  onBatch<K extends keyof TEvents & string>(event: K, handler: (batch: { data: TEvents[K]; meta: EventMeta }[]) => void, options?: BatchOptions): Unsubscribe;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  onBatch(event: string, handler: (batch: { data: any; meta: EventMeta }[]) => void, options?: BatchOptions): Unsubscribe;
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  onBatch(event: string, handler: (batch: { data: any; meta: EventMeta }[]) => void, options: BatchOptions = {}): Unsubscribe {
    const interval = options.interval ?? 100;
    const maxSize = Math.max(1, options.maxSize ?? 100);
    let buf: { data: unknown; meta: EventMeta }[] = [];
    let timer: ReturnType<typeof setTimeout> | undefined;
    const flush = () => {
      clearTimeout(timer);
      timer = undefined;
      if (!buf.length) return;
      const batch = buf;
      buf = [];
      try {
        handler(batch);
      } catch (e) {
        this.log.error('[SharedSSE] onBatch handler threw', e);
      }
    };
    const off = this.subs.on(event, (data, meta) => {
      buf.push({ data, meta });
      if (buf.length >= maxSize) flush();
      else timer ??= setTimeout(flush, interval);
    });
    let done = false;
    const stop = () => {
      if (done) return;
      done = true;
      const i = this.cleanups.indexOf(stop);
      if (i >= 0) this.cleanups.splice(i, 1);
      off();
      flush();
    };
    this.cleanups.push(stop); // dispose() flushes what is pending too
    return this.bindSignal(stop, options.signal);
  }

  /**
   * Notice when an event name goes quiet: `handler(true)` once no `event` arrived for `after` ms,
   * `handler(false)` when one arrives again. The clock starts now (or at the newest `latest()` event),
   * so a feed that never speaks becomes stale too. Use for "prices are stale" banners.
   */
  onStale(event: string, options: { after: number; signal?: AbortSignal }, handler: (stale: boolean) => void): Unsubscribe {
    const { after } = options;
    if (!(after > 0)) throw new SseError('protocol', 'onStale: `after` must be a positive number of milliseconds');
    let stale = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const set = (v: boolean) => {
      if (v === stale) return;
      stale = v;
      try {
        handler(v);
      } catch (e) {
        this.log.error('[SharedSSE] onStale handler threw', e);
      }
    };
    const arm = (wait: number) => {
      clearTimeout(timer);
      timer = setTimeout(() => set(true), wait);
    };
    const last = this.latestEvents.get(event)?.at;
    const elapsed = last === undefined ? 0 : Date.now() - last;
    if (elapsed >= after) set(true);
    else arm(after - elapsed);
    const off = this.subs.on(event, () => {
      set(false);
      arm(after);
    });
    let done = false;
    const stop = () => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      off();
      const i = this.cleanups.indexOf(stop);
      if (i >= 0) this.cleanups.splice(i, 1);
    };
    this.cleanups.push(stop);
    return this.bindSignal(stop, options.signal);
  }

  /** Subscribe `handler` through `attach`, applying `throttle` and `signal`. */
  private listen(
    attach: (h: (data: any, meta: EventMeta) => void) => Unsubscribe, // eslint-disable-line @typescript-eslint/no-explicit-any
    handler: (data: any, meta: EventMeta) => void, // eslint-disable-line @typescript-eslint/no-explicit-any
    options?: ListenOptions,
  ): Unsubscribe {
    const ms = options?.throttle;
    if (!(ms && ms > 0)) return this.bindSignal(attach(handler), options?.signal);
    let last = 0;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let pending: [unknown, EventMeta] | undefined;
    const off = attach((data, meta) => {
      const wait = ms - (Date.now() - last);
      if (wait <= 0 && !timer) {
        last = Date.now();
        handler(data, meta);
        return;
      }
      pending = [data, meta]; // newest wins
      timer ??= setTimeout(() => {
        timer = undefined;
        last = Date.now();
        const p = pending;
        pending = undefined;
        if (p) handler(p[0], p[1]);
      }, Math.max(0, wait));
    });
    return this.bindSignal(() => {
      clearTimeout(timer);
      timer = undefined;
      pending = undefined;
      off();
    }, options?.signal);
  }

  private bindSignal(off: Unsubscribe, signal?: AbortSignal): Unsubscribe {
    if (!signal) return off;
    if (signal.aborted) {
      off();
      return () => {};
    }
    const done = () => {
      signal.removeEventListener('abort', done);
      off();
    };
    signal.addEventListener('abort', done, { once: true });
    return done;
  }

  off(event: string, handler?: EventHandler): void {
    this.subs.off(event, handler);
  }

  /**
   * Resolve with the next matching event: `await sse.waitFor('order.confirmed', { filter: (o) => o.id === id, timeout: 5000 })`.
   * Rejects with `SseError('timeout')`, the signal's abort reason, or `SseError('closed')` on dispose.
   * With `autoTopics` the topic is subscribed only while waiting.
   */
  waitFor<K extends keyof TEvents & string>(
    event: K,
    options?: { timeout?: number; signal?: AbortSignal; filter?: (data: TEvents[K], meta: EventMeta) => boolean },
  ): Promise<{ data: TEvents[K]; meta: EventMeta }>;
  waitFor(
    event: string,
    options?: { timeout?: number; signal?: AbortSignal; filter?: (data: any, meta: EventMeta) => boolean }, // eslint-disable-line @typescript-eslint/no-explicit-any
  ): Promise<{ data: unknown; meta: EventMeta }>;
  waitFor(
    event: string,
    options: { timeout?: number; signal?: AbortSignal; filter?: (data: any, meta: EventMeta) => boolean } = {}, // eslint-disable-line @typescript-eslint/no-explicit-any
  ): Promise<{ data: unknown; meta: EventMeta }> {
    return new Promise((resolve, reject) => {
      const { timeout, signal, filter } = options;
      if (this.disposed) return reject(new SseError('closed', 'SharedEventSource is disposed'));
      if (signal?.aborted) return reject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
      let timer: ReturnType<typeof setTimeout> | undefined;
      let off: Unsubscribe = () => {};
      const finish = (settle: () => void) => {
        clearTimeout(timer);
        off();
        this.waiters.delete(fail);
        signal?.removeEventListener('abort', onAbort);
        settle();
      };
      const fail = (e: SseError) => finish(() => reject(e));
      const onAbort = () => finish(() => reject(signal!.reason ?? new DOMException('Aborted', 'AbortError')));
      off = this.subs.on(event, (data, meta) => {
        try {
          if (filter && !filter(data, meta)) return;
        } catch (e) {
          return finish(() => reject(e));
        }
        finish(() => resolve({ data, meta }));
      });
      this.waiters.add(fail);
      signal?.addEventListener('abort', onAbort, { once: true });
      if (timeout !== undefined) timer = setTimeout(() => fail(new SseError('timeout', `No "${event}" event within ${timeout} ms`)), timeout);
    });
  }

  /**
   * Resolve once the stream is open (immediately if it already is): `await sse.whenConnected({ timeout: 5000 })`.
   * Rejects with `SseError('timeout')`, the abort reason, `SseError('closed')` on dispose, or the connection
   * error when the state becomes `failed` (retries exhausted / fatal) or `closed` (stopped on purpose).
   */
  whenConnected(options: { timeout?: number; signal?: AbortSignal } = {}): Promise<void> {
    return new Promise((resolve, reject) => {
      const { timeout, signal } = options;
      if (this.disposed) return reject(new SseError('closed', 'SharedEventSource is disposed'));
      if (signal?.aborted) return reject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
      if (this.connected) return resolve();
      let timer: ReturnType<typeof setTimeout> | undefined;
      let off: Unsubscribe = () => {};
      const finish = (settle: () => void) => {
        clearTimeout(timer);
        off();
        this.waiters.delete(fail);
        signal?.removeEventListener('abort', onAbort);
        settle();
      };
      const fail = (e: SseError) => finish(() => reject(e));
      const onAbort = () => finish(() => reject(signal!.reason ?? new DOMException('Aborted', 'AbortError')));
      off = this.subs.on(LIFECYCLE.STATE, (state) => {
        if (state === 'connected') finish(resolve);
        else if (state === 'failed') fail(this.lastErrorFromBus ?? new SseError('retries-exhausted', 'The connection failed'));
        else if (state === 'closed') fail(new SseError('closed', 'The connection was closed'));
      });
      this.waiters.add(fail);
      signal?.addEventListener('abort', onAbort, { once: true });
      if (timeout !== undefined) timer = setTimeout(() => fail(new SseError('timeout', `Not connected within ${timeout} ms`)), timeout);
    });
  }

  /** Every event, whatever its name. */
  onAny(handler: (data: unknown, meta: EventMeta) => void, options?: ListenOptions): Unsubscribe {
    return this.listen((h) => this.subs.on(LIFECYCLE.ANY, h), handler, options);
  }

  /**
   * Async iterator over an event. The internal queue is bounded
   * (`streamBuffer`, default 1000; oldest dropped) so a stalled consumer
   * cannot grow memory without limit.
   */
  stream<K extends keyof TEvents & string>(event: K, signal?: AbortSignal): AsyncGenerator<TEvents[K]>;
  stream(event: string, signal?: AbortSignal): AsyncGenerator<unknown>;
  stream(event: string, signal?: AbortSignal): AsyncGenerator<unknown> {
    return this.iterate(event, signal);
  }

  private async *iterate(event: string, signal?: AbortSignal): AsyncGenerator<unknown> {
    const limit = this.options.streamBuffer ?? SSE_DEFAULTS.STREAM_BUFFER;
    const queue: unknown[] = [];
    let wake: (() => void) | null = null;
    const off = this.subs.on(event, (d) => {
      queue.push(d);
      if (queue.length > limit) {
        queue.shift();
        this._metrics.inc('streamDrops');
      }
      wake?.();
    });
    const onAbort = () => wake?.();
    signal?.addEventListener('abort', onAbort);
    this.streamWakers.add(onAbort); // dispose() must end a stream that is parked on an empty queue
    try {
      while (!signal?.aborted && !this.disposed) {
        if (queue.length === 0) await new Promise<void>((r) => (wake = r));
        wake = null;
        while (queue.length) yield queue.shift();
      }
    } finally {
      off();
      this.streamWakers.delete(onAbort);
      signal?.removeEventListener('abort', onAbort);
    }
  }

  // ─── lifecycle hooks (fire in EVERY tab) ──────────────────────────────────

  onConnect(fn: () => void): Unsubscribe {
    return this.subs.on(LIFECYCLE.CONNECT, () => fn());
  }
  onDisconnect(fn: () => void): Unsubscribe {
    return this.subs.on(LIFECYCLE.DISCONNECT, () => fn());
  }
  onReconnecting(fn: () => void): Unsubscribe {
    return this.subs.on(LIFECYCLE.RECONNECTING, () => fn());
  }
  /** Fired when the leader gave up (retries exhausted or fatal error). Offer the user a retry → `reconnect()`. */
  onReconnectFailed(fn: (error?: SseError) => void): Unsubscribe {
    return this.subs.on(LIFECYCLE.RECONNECT_FAILED, (e) => fn(e as SseError | undefined));
  }
  onError(fn: (error: SseError) => void): Unsubscribe {
    return this.subs.on(LIFECYCLE.ERROR, (e) => fn(e as SseError));
  }
  onStateChange(fn: (state: ConnectionState) => void): Unsubscribe {
    return this.subs.on(LIFECYCLE.STATE, (s) => fn(s as ConnectionState));
  }
  onLeaderChange(fn: (isLeader: boolean) => void): Unsubscribe {
    return this.subs.on(LIFECYCLE.LEADER, (v) => fn(v as boolean));
  }
  onActive(fn: () => void): Unsubscribe {
    return this.subs.on(LIFECYCLE.ACTIVE, (a) => a && fn());
  }
  onInactive(fn: () => void): Unsubscribe {
    return this.subs.on(LIFECYCLE.ACTIVE, (a) => !a && fn());
  }
  onAuthChange(fn: (authenticated: boolean) => void): Unsubscribe {
    return this.subs.on(LIFECYCLE.AUTH, (a) => fn(a as boolean));
  }

  // ─── control ──────────────────────────────────────────────────────────────

  /** Retry now (resets the retry budget). Safe from any tab; use after `onReconnectFailed`. */
  reconnect(): void {
    if (this.coordinator.isLeader && this.conn) this.reconnectConn();
    else if (this.coordinator.isLeader) this.becomeLeader();
    else this.bus.publish(BUS.RECONNECT, undefined);
  }

  /**
   * Switch credentials at runtime (login / token rotation). The new token is
   * kept in memory only and shared with the other tabs (same-origin
   * BroadcastChannel) so whichever tab becomes leader can authenticate.
   */
  authenticate(token: string): void {
    if (!token) throw new SseError('auth', 'authenticate() requires a token');
    this.applyToken(token, true);
  }

  /** Log out: the leader closes the stream; `authenticate()` resumes it. */
  deauthenticate(): void {
    this.applyToken(null, true);
  }

  // ─── cross-tab state (no server round-trip) ───────────────────────────────

  sync<T>(key: string, value: T): void {
    this.syncStore.set(key, value);
    this.bus.broadcast(BUS.SYNC, { key, value });
  }
  getSync<T>(key: string): T | undefined {
    return this.syncStore.get(key) as T | undefined;
  }
  onSync<T>(key: string, fn: (value: T) => void): Unsubscribe {
    return this.subs.on(`$sync:${key}`, (v) => fn(v as T));
  }

  /**
   * Put the whole group on hold: the stream closes (state `paused`) in every tab and stays closed —
   * through leader changes and for tabs that open later — until `resume()` from any tab.
   * Reopens from `Last-Event-ID`, so nothing sent meanwhile is lost (within the server's buffer).
   * For "stop updating while I edit", metered connections, or a settings toggle.
   */
  pause(): void {
    if (this.disposed) return;
    this.bus.broadcast(BUS.HOLD, { held: true });
  }

  /** Release a `pause()`; the stream reopens from `Last-Event-ID`. */
  resume(): void {
    if (this.disposed) return;
    this.bus.broadcast(BUS.HOLD, { held: false });
  }

  /** `true` while the group is on hold because of `pause()`. */
  get paused(): boolean {
    return this.held;
  }

  private applyHold(held: boolean): void {
    if (this.disposed) return;
    this.store?.saveHeld(held);
    if (held === this.held) return;
    this.held = held;
    if (!this.coordinator.isLeader || !this.conn) return;
    if (held) {
      this.cancelPauseTimer();
      this.conn.pause();
    } else {
      this.pausing = false;
      this.conn.resume();
      this.schedulePause();
    }
  }

  // ─── presence (opt-in) ────────────────────────────────────────────────────

  /** How many tabs share this connection, this one included. `1` unless `presence: true` is set on the tabs. */
  get tabCount(): number {
    return this.options.presence ? Math.max(1, this.peers.size) : 1;
  }

  /** Called with the new count whenever a tab joins or leaves (needs `presence: true`). */
  onTabsChange(fn: (count: number) => void): Unsubscribe {
    return this.subs.on(LIFECYCLE.TABS, (c) => fn(c as number));
  }

  private startPresence(): void {
    if (!this.options.presence || this.presenceTimer || this.disposed) return;
    this.peers.set(this.tabId, Date.now());
    this.bus.publish(BUS.PRESENCE, { from: this.tabId });
    this.presenceTimer = setInterval(() => {
      this.peers.set(this.tabId, Date.now());
      this.bus.publish(BUS.PRESENCE, { from: this.tabId, reply: true });
      this.prunePeers();
    }, PRESENCE_INTERVAL_MS);
    this.cleanups.push(() => {
      clearInterval(this.presenceTimer!);
      this.presenceTimer = null;
    });
  }

  private onPresence(m: { from?: string; left?: boolean; reply?: boolean }): void {
    if (!this.options.presence || typeof m?.from !== 'string' || m.from === this.tabId) return;
    const before = this.peers.size;
    if (m.left) this.peers.delete(m.from);
    else {
      const known = this.peers.has(m.from);
      this.peers.set(m.from, Date.now());
      // A newcomer (not a periodic beat) wants to learn who is here: answer once, quietly.
      if (!known && !m.reply) this.bus.publish(BUS.PRESENCE, { from: this.tabId, reply: true });
    }
    this.prunePeers(false);
    if (this.peers.size !== before) this.subs.emit(LIFECYCLE.TABS, this.tabCount);
  }

  private prunePeers(emit = true): void {
    const before = this.peers.size;
    const cutoff = Date.now() - PRESENCE_EXPIRE_MS;
    for (const [id, at] of this.peers) if (id !== this.tabId && at < cutoff) this.peers.delete(id);
    if (emit && this.peers.size !== before) this.subs.emit(LIFECYCLE.TABS, this.tabCount);
  }

  /** Leave the group, close the stream if leader, free everything. */
  disconnect(): void {
    this[Symbol.dispose]();
  }

  // ─── leader side ──────────────────────────────────────────────────────────

  private becomeLeader(): void {
    if (this.disposed || this.runtimeToken === null) return; // deauthenticated: stay idle
    this.teardownConnection();

    const conn = new SseConnection(() => this.streamUrl(), {
      method: this.options.method,
      body: this.options.body,
      credentials: this.options.credentials,
      fetch: this.options.fetch,
      reconnect: this.options.reconnect,
      reconnectBaseDelay: this.options.reconnectBaseDelay,
      reconnectMaxDelay: this.options.reconnectMaxDelay,
      reconnectMaxRetries: this.options.reconnectMaxRetries,
      minUptime: this.options.minUptime,
      heartbeatTimeout: this.options.heartbeatTimeout,
      maxStreamAge: this.options.maxStreamAge,
      lastEventIdParam: this.options.lastEventIdParam,
      maxEventSize: this.options.maxEventSize,
      lastEventId: this._lastEventId,
      headers: (ctx) => this.resolveHeaders(ctx),
      retryAuthOnce: !!this.options.auth,
      logger: this.log,
    });
    this.conn = conn;
    this.connCleanups.push(
      conn.onMessage((m) => this.onSseMessage(m, conn)),
      conn.onStateChange((state) => {
        this.bus.broadcast(BUS.LIFECYCLE, { type: 'state', state, lastEventId: conn.lastEventId });
      }),
      conn.onError((e) => this.bus.broadcast(BUS.LIFECYCLE, { type: 'error', error: e.toJSON() })),
      conn.onRetry((retry) => this.bus.broadcast(BUS.LIFECYCLE, { type: 'retry', retry })),
    );
    this.pausing = false;
    if (this.topicsEnabled) {
      // Learn what the other tabs want BEFORE opening the stream, so the first request already
      // carries the union (a later reconnect would skip events of topics nobody asked for yet).
      this.remoteTopics.clear();
      this.bus.publish(BUS.TOPICS_QUERY, undefined);
      this.topicsStartTimer = setTimeout(() => {
        this.topicsStartTimer = null;
        if (this.disposed || this.conn !== conn) return;
        this.startConn(conn);
      }, TOPICS_QUERY_WINDOW_MS);
      return;
    }
    this.startConn(conn);
  }

  /** Open the stream, unless the group is on hold (then it starts `paused` and `resume()` opens it). */
  private startConn(conn: SseConnection): void {
    if (this.held) conn.pause();
    else {
      conn.start();
      this.schedulePause();
    }
  }

  // ─── topics (server-side filtering) ────────────────────────────────────────

  /** Ask the server for these event names too (union over all tabs). Replays what the group missed. */
  subscribe(...topics: string[]): void {
    for (const t of topics) validTopic(t);
    if (new Set([...this.ownTopics, ...topics]).size > MAX_TOPICS) throw new SseError('protocol', `At most ${MAX_TOPICS} topics`);
    for (const t of topics) {
      this.ownTopics.add(t);
      this.autoAdded.delete(t); // explicit wins: removing the last handler keeps it
    }
    this.topicsEnabled = true;
    this.onTopicsChanged();
  }

  /** Stop wanting these event names; the stream narrows at its next (re)connect. */
  unsubscribe(...topics: string[]): void {
    for (const t of topics) {
      this.ownTopics.delete(t);
      this.autoAdded.delete(t);
    }
    this.onTopicsChanged();
  }

  /** `autoTopics`: an event name is wanted exactly while it has handlers. */
  private onHandlerChange(event: string, has: boolean): void {
    if (!this.options.autoTopics || this.disposed || event.startsWith('$') || !TOPIC_RE.test(event)) return;
    if (has) {
      if (this.ownTopics.has(event) || this.ownTopics.size >= MAX_TOPICS) return;
      this.ownTopics.add(event);
      this.autoAdded.add(event);
    } else if (this.autoAdded.delete(event)) {
      this.ownTopics.delete(event);
    } else return;
    this.onTopicsChanged();
  }

  /** The topics THIS tab asked for (empty when filtering is off). */
  get topics(): string[] {
    return [...this.ownTopics];
  }

  private announceTopics(): void {
    this.bus.publish(BUS.TOPICS, { from: this.tabId, topics: [...this.ownTopics] });
  }

  private onTopicsChanged(): void {
    if (this.disposed) return;
    this.announceTopics();
    if (this.coordinator.isLeader) this.syncTopics();
  }

  private onTopicsAnnounce(m: { from?: string; topics?: unknown }): void {
    if (typeof m?.from !== 'string' || m.from === this.tabId) return;
    if (m.topics === null) this.remoteTopics.delete(m.from);
    else if (Array.isArray(m.topics) && m.topics.length <= MAX_TOPICS && m.topics.every((t) => typeof t === 'string' && TOPIC_RE.test(t))) {
      this.remoteTopics.set(m.from, new Set(m.topics as string[]));
    } else return;
    if (this.coordinator.isLeader) this.syncTopics();
  }

  private unionTopics(): string[] {
    const all = new Set(this.ownTopics);
    for (const set of this.remoteTopics.values()) for (const t of set) all.add(t);
    return [...all].sort();
  }

  /** Leader: reopen the stream only when it must grow (shrinking waits for the next reconnect). */
  private syncTopics(): void {
    if (!this.conn || this.topicsStartTimer) return; // not started yet: its first request will carry the union
    if (!this.unionTopics().some((t) => !this.activeTopics.has(t))) return;
    const st = this.conn.state;
    if (st === 'paused' || st === 'closed' || st === 'idle') return; // the next start asks for the union
    this.log.debug('[SharedSSE] topics grew — reconnecting with', this.unionTopics());
    this.reconnectConn();
  }

  /** The request URL: the endpoint plus the current union of topics (when filtering is on). */
  private streamUrl(): string {
    if (!this.topicsEnabled) return this.url;
    const topics = this.unionTopics();
    this.activeTopics = new Set(topics);
    const u = new URL(this.url);
    u.searchParams.set(this.options.topicsParam ?? 'topics', topics.join(','));
    return u.toString();
  }

  private loseLeadership(): void {
    this.teardownConnection();
  }

  private teardownConnection(): void {
    if (this.topicsStartTimer) clearTimeout(this.topicsStartTimer);
    this.topicsStartTimer = null;
    this.cancelTokenTimer();
    this.cancelPauseTimer();
    this.pausing = false;
    for (const off of this.connCleanups) off();
    this.connCleanups = [];
    if (this.conn) {
      // Keep the freshest id so the next leader resumes exactly here.
      this._lastEventId = this.conn.lastEventId ?? this._lastEventId;
      this.conn[Symbol.dispose]();
      this.conn = null;
    }
  }

  private cancelTokenTimer(): void {
    if (this.tokenTimer) clearTimeout(this.tokenTimer);
    this.tokenTimer = null;
    this.lastScheduledToken = undefined;
  }

  /** Leader: reconnect shortly before `token` expires so the server never sees an expired one. */
  private scheduleTokenRefresh(token: string): void {
    const cfg = this.options.tokenRefresh;
    if (!cfg || token === this.lastScheduledToken) return; // same token again: nothing new to wait for
    if (this.tokenTimer) clearTimeout(this.tokenTimer);
    this.tokenTimer = null;
    const exp = (cfg.expiresAt ?? jwtExpiry)(token);
    if (exp === undefined || !Number.isFinite(exp)) return;
    this.lastScheduledToken = token;
    const lead = cfg.leadTime ?? 30_000;
    const delay = Math.min(Math.max(exp - lead - Date.now(), cfg.minInterval ?? 5_000), 2_147_483_647);
    this.tokenTimer = setTimeout(() => {
      this.tokenTimer = null;
      if (this.disposed || !this.coordinator.isLeader || !this.conn) return;
      this.forceRefresh = true; // the next request asks `auth` for a fresh token
      const st = this.conn.state;
      if (st === 'paused' || st === 'closed' || st === 'idle') return; // the next (re)start refreshes
      this.log.debug('[SharedSSE] token about to expire — reconnecting with a fresh one');
      this.reconnectConn();
    }, delay);
  }

  private async resolveHeaders(ctx: { refresh: boolean }): Promise<HeadersInit> {
    ctx = { refresh: ctx.refresh || this.forceRefresh };
    this.forceRefresh = false;
    const src = this.options.headers;
    const h = new Headers(typeof src === 'function' ? await src(ctx) : src);

    let token: string | null | undefined;
    if (this.runtimeToken !== undefined) token = this.runtimeToken;
    else if (this.options.auth) token = await this.options.auth(ctx);
    else return h;

    if (!token) throw new SseError('auth', 'No auth token available');
    if (/[\r\n\0]/.test(token)) throw new SseError('auth', 'Auth token contains illegal characters');
    h.set('Authorization', `${this.options.authScheme ?? 'Bearer'} ${token}`);
    if (this.runtimeToken === undefined) this.scheduleTokenRefresh(token);
    return h;
  }

  private onSseMessage(m: SseMessage, conn: SseConnection): void {
    let data: unknown;
    try {
      data = this.parse(m);
    } catch (e) {
      this.bus.broadcast(BUS.LIFECYCLE, { type: 'error', error: new SseError('parse', `Invalid payload for "${m.event}": ${(e as Error).message}`).toJSON() });
      return;
    }
    if (this.isResync(m.event)) conn.resetCursor(); // ids restart: never resume from (or advertise) a stale one
    const wire: WireMessage = { event: m.event, data, id: m.id, lastEventId: conn.lastEventId, ts: Date.now() };
    this.bus.broadcast(BUS.MESSAGE, wire);
  }

  private parse(m: SseMessage): unknown {
    const mode = this.options.parse ?? 'auto';
    if (typeof mode === 'function') return mode(m.data, m.event);
    if (mode === 'text') return m.data;
    if (mode === 'json') return safeJsonParse(m.data);
    try {
      return safeJsonParse(m.data);
    } catch {
      return m.data;
    }
  }

  // ─── every tab ────────────────────────────────────────────────────────────

  // ─── late-joiner history ───────────────────────────────────────────────────

  private recordHistory(m: WireMessage): void {
    const n = this.options.history ?? 0;
    if (n <= 0) return;
    let list = this.history.get(m.event);
    if (!list) {
      if (this.history.size >= HISTORY_MAX_EVENT_NAMES) this.history.delete(this.history.keys().next().value as string);
      this.history.set(m.event, (list = []));
    }
    list.push({ seq: ++this.historySeq, event: m.event, data: m.data, id: m.id });
    if (list.length > n) list.shift();
  }

  /** Leader: hand the recent events to ONE joiner, oldest first. */
  private sendHistory(to: string | undefined): void {
    if (!to || !this.history.size) return;
    const all = [...this.history.values()].flat().sort((a, b) => a.seq - b.seq);
    this.bus.publish(BUS.HISTORY, { to, messages: all.map(({ event, data, id }) => ({ event, data, id })) });
  }

  private onHistory(m: { to?: string; messages?: unknown }): void {
    const n = this.options.history ?? 0;
    if (n <= 0 || m?.to !== this.tabId || this.historyApplied || !Array.isArray(m.messages)) return;
    this.historyApplied = true; // one backlog per tab, whoever answers first
    const perName = new Map<string, number>();
    const take = (m.messages as { event?: unknown; data?: unknown; id?: unknown }[])
      .filter((x) => x && typeof x.event === 'string' && !x.event.startsWith('$'))
      .reverse() // newest first, so the per-name cap keeps the latest
      .filter((x) => {
        const c = (perName.get(x.event as string) ?? 0) + 1;
        perName.set(x.event as string, c);
        return c <= n;
      })
      .reverse()
      .slice(-HISTORY_MAX_EVENT_NAMES * n);
    for (const x of take) {
      this.onWireMessage({ event: x.event as string, data: x.data, id: typeof x.id === 'string' ? x.id : undefined }, true);
    }
  }

  /** `validate()` verdict; a rejection is reported locally, never broadcast (every tab judges for itself). */
  private accepts(m: WireMessage): boolean {
    let reason = '';
    try {
      if (this.options.validate!(m.event, m.data) !== false) return true;
      reason = 'validate() returned false';
    } catch (e) {
      reason = `validate() threw: ${(e as Error)?.message ?? e}`;
    }
    this._metrics.inc('rejected');
    this.onLifecycle({ type: 'error', error: new SseError('parse', `Event "${m.event}" rejected: ${reason}`).toJSON() });
    return false;
  }

  private isResync(event: string): boolean {
    const r = this.options.resyncEvent;
    return r !== false && event === (r ?? 'resync');
  }

  private onWireMessage(m: WireMessage, replayed = false): void {
    if (typeof m?.event !== 'string') return;
    // `$`-prefixed names are the library's own (`$any`, `$lifecycle:*`, `$sync:*`):
    // a server must not be able to fire them.
    if (m.event.startsWith('$')) return;
    if (!replayed && this.isResync(m.event)) {
      this._metrics.inc('resyncs');
      this.seen.clear();
      this._lastEventId = undefined;
      this.cursorFromStorage = false;
      this.store?.clearLastEventId();
    }
    // Dedupe only on an id the event carried itself: events inherit nothing.
    // (An empty id is "reset the cursor" in the spec, not an identity.)
    if (m.id && !this.seen.add(m.id)) {
      this._metrics.inc('duplicates');
      this.log.debug('[SharedSSE] dropped duplicate', m.id);
      return;
    }
    if (!replayed && this.options.onGap && !this.topicsEnabled && m.id && NUMERIC_ID.test(m.id) && this._lastEventId && NUMERIC_ID.test(this._lastEventId)) {
      const expected = Number(this._lastEventId) + 1;
      const got = Number(m.id);
      if (got > expected) {
        this._metrics.inc('gaps');
        try {
          this.options.onGap({ expected, got, missed: got - expected, event: m.event });
        } catch (e) {
          this.log.error('[SharedSSE] onGap threw', e);
        }
      }
    }
    if (!replayed && m.lastEventId !== undefined) {
      this._lastEventId = m.lastEventId;
      this.cursorFromStorage = false;
      this.store?.saveLastEventId(m.lastEventId); // debounced; every tab sees every event
    }
    if (this.options.validate && !this.accepts(m)) return;
    this._metrics.inc('events');
    if (!replayed && typeof m.ts === 'number') this._metrics.latency(Date.now() - m.ts);
    this.recordHistory(m);
    const meta: EventMeta = { event: m.event, id: m.id, lastEventId: this._lastEventId, ...(replayed ? { replayed: true } : {}) };
    this.remember(m.event, m.data, meta);
    this.subs.emit(m.event, m.data, meta);
    this.subs.emit(LIFECYCLE.ANY, m.data, meta);
  }

  /** The newest event per name (bounded: a server inventing names cannot grow it without limit). */
  private remember(event: string, data: unknown, meta: EventMeta): void {
    this.latestEvents.delete(event); // re-insert: Map order = recency
    this.latestEvents.set(event, { data, meta, at: Date.now() });
    if (this.latestEvents.size > MAX_LATEST_EVENTS) this.latestEvents.delete(this.latestEvents.keys().next().value as string);
  }

  /**
   * The most recent event of this name seen by this tab, or `undefined`: a synchronous "current value"
   * for state-like events (`sse.latest('price')?.data`). Includes replayed history. Survives reconnects.
   */
  latest<K extends keyof TEvents & string>(event: K): { data: TEvents[K]; meta: EventMeta } | undefined;
  latest(event: string): { data: unknown; meta: EventMeta } | undefined;
  latest(event: string): { data: unknown; meta: EventMeta } | undefined {
    const e = this.latestEvents.get(event);
    return e && { data: e.data, meta: e.meta };
  }

  private onLifecycle(m: { type: string; retry?: ReconnectInfo; state?: ConnectionState; error?: SerializedSseError; isLeader?: boolean; lastEventId?: string }): void {
    switch (m.type) {
      case 'state': {
        if (!m.state) return;
        if (m.lastEventId !== undefined) {
          this._lastEventId = m.lastEventId;
          this.cursorFromStorage = false;
        }
        this.remoteState = m.state;
        const prev = this.prevState;
        this.prevState = m.state;
        if (prev === m.state) return;
        this.subs.emit(LIFECYCLE.STATE, m.state);
        if (m.state === 'connected') this._metrics.inc('connects');
        else if (prev === 'connected') this._metrics.inc('disconnects');
        if (m.state === 'reconnecting') this._metrics.inc('reconnects');
        if (m.state === 'failed') this._metrics.inc('failures');
        if (m.state === 'connected') this.subs.emit(LIFECYCLE.CONNECT, undefined);
        else if (prev === 'connected') this.subs.emit(LIFECYCLE.DISCONNECT, undefined);
        if (m.state === 'reconnecting') this.subs.emit(LIFECYCLE.RECONNECTING, undefined);
        if (m.state === 'failed') this.subs.emit(LIFECYCLE.RECONNECT_FAILED, this.lastErrorFromBus);
        break;
      }
      case 'error':
        this._metrics.inc('errors');
        this.lastErrorFromBus = SseError.from(m.error);
        this.subs.emit(LIFECYCLE.ERROR, this.lastErrorFromBus);
        break;
      case 'retry':
        this.retryInfo = m.retry;
        break;
      case 'leader':
        if (!this.workerPort) this.subs.emit(LIFECYCLE.LEADER, m.isLeader); // with a worker nobody "leads" among the tabs
        break;
        break;
    }
  }
  private retryInfo: ReconnectInfo | undefined;
  private lastErrorFromBus: SseError | undefined;

  private applyToken(token: string | null, origin: boolean): void {
    if (this.disposed) return;
    this.runtimeToken = token;
    if (origin) this.bus.publish(BUS.AUTH, { token });
    if (token === null) {
      // Logged out: a different user may log in next — never resume their cursor.
      this.store?.clearToken();
      this.store?.clearLastEventId();
      this._lastEventId = undefined;
      this.cursorFromStorage = false;
    } else {
      this.store?.saveToken(token); // no-op unless persist.token
    }

    const authed = token !== null;
    if (authed !== this.lastAuth) {
      this.lastAuth = authed;
      this.subs.emit(LIFECYCLE.AUTH, authed);
    }
    if (!this.coordinator.isLeader) return;

    if (token === null) {
      this.conn?.stop();
    } else if (this.conn) {
      this.reconnectConn(); // new Authorization header (also leaves `paused`)
    } else {
      this.becomeLeader();
    }
  }

  // ─── SharedWorker transport (tab side) ────────────────────────────────────

  /** Create/attach the worker; `null` means "use the normal election" (not requested or unavailable). */
  private setupWorker(channel: string): PortLike | null {
    const w = this.options.worker;
    if (!w) return null;
    if (typeof w !== 'object' || w instanceof URL) {
      if (typeof SharedWorker === 'undefined') {
        this.log.warn('[SharedSSE] SharedWorker is not available, using tab election');
        return null;
      }
    }
    const o = this.options;
    const bad =
      (o.fetch && 'fetch') ||
      (typeof o.parse === 'function' && 'a function `parse`') ||
      (o.tokenRefresh?.expiresAt && 'tokenRefresh.expiresAt') ||
      (o.body !== undefined && o.body !== null && typeof o.body !== 'string' && 'a non-string `body`');
    if (bad) throw new SseError('protocol', `${bad} is not supported together with the \`worker\` option`);
    const attach = (sw: SharedWorkerLike): PortLike => {
      sw.onerror = (ev) => {
        this.log.error('[SharedSSE] worker error', ev);
        this.onLifecycle({ type: 'error', error: new SseError('protocol', 'The SharedWorker failed to load or crashed').toJSON() });
      };
      sw.port.onmessage = (e) => {
        this.lastWorkerMsg = Date.now();
        void this.onWorkerMessage(e.data as FromWorker);
      };
      sw.port.start?.();
      return sw.port;
    };
    const spawn = (): SharedWorkerLike => new SharedWorker(String(w), { name: `${CHANNEL_PREFIX}:${channel}` }) as unknown as SharedWorkerLike;
    try {
      if (typeof w === 'object' && !(w instanceof URL)) return attach(w);
      const port = attach(spawn());
      // Safari ends a SharedWorker with the tab that created it; a fresh constructor call revives it.
      this.respawnWorker = () => {
        try {
          return attach(spawn());
        } catch {
          return null;
        }
      };
      return port;
    } catch (e) {
      this.log.warn('[SharedSSE] worker unavailable, using tab election:', (e as Error).message);
      return null;
    }
  }

  /** Worker pings every 15 s; if nothing arrives for a long while it is dead — create it again and rejoin. */
  private startWorkerWatch(): void {
    if (this.workerWatch || !this.respawnWorker) return;
    const silence = this.options.workerSilenceMs ?? WORKER_SILENCE_MS;
    this.workerWatch = setInterval(() => {
      if (this.disposed || Date.now() - this.lastWorkerMsg < silence) return;
      const old = this.workerPort;
      const port = this.respawnWorker?.();
      if (!port) return;
      this.log.warn('[SharedSSE] the SharedWorker went silent; restarted it');
      if (old) old.onmessage = null;
      old?.close?.();
      this.workerPort = port;
      this.lastWorkerMsg = Date.now();
      void this.initWorker();
    }, Math.max(100, Math.floor(silence / 4)));
    this.cleanups.push(() => {
      clearInterval(this.workerWatch!);
      this.workerWatch = null;
    });
  }

  /** Worker mode: tell the worker whether this tab is hidden (it pauses when ALL tabs are). */
  private postVisibility(): void {
    if (this.workerPort && this.vis) this.postToWorker({ t: 'vis', tabId: this.tabId, hidden: this.vis.hidden });
  }

  private postToWorker(m: ToWorker): void {
    try {
      this.workerPort?.postMessage(m);
    } catch (e) {
      this.log.warn('[SharedSSE] could not reach the worker', (e as Error).message);
    }
  }

  /** Hand the worker everything it needs, and wait (bounded) until it owns the stream. */
  private async initWorker(): Promise<void> {
    this.startWorkerWatch();
    const o = this.options;
    const opts: WorkerOptions = {
      method: o.method,
      body: typeof o.body === 'string' ? o.body : undefined,
      credentials: o.credentials,
      reconnect: o.reconnect,
      reconnectBaseDelay: o.reconnectBaseDelay,
      reconnectMaxDelay: o.reconnectMaxDelay,
      reconnectMaxRetries: Number.isFinite(o.reconnectMaxRetries ?? 0) ? o.reconnectMaxRetries : undefined,
      minUptime: o.minUptime,
      heartbeatTimeout: o.heartbeatTimeout,
      maxStreamAge: o.maxStreamAge,
      lastEventIdParam: o.lastEventIdParam,
      maxEventSize: o.maxEventSize,
      authScheme: o.authScheme,
      allowInsecure: o.allowInsecure,
      parse: typeof o.parse === 'string' ? o.parse : undefined,
      dedupeWindow: o.dedupeWindow,
      resyncEvent: o.resyncEvent,
      topicsParam: o.topicsParam,
      debug: o.debug,
      pauseWhenHidden: o.pauseWhenHidden,
      history: o.history,
      tokenRefresh: o.tokenRefresh ? { leadTime: o.tokenRefresh.leadTime, minInterval: o.tokenRefresh.minInterval } : undefined,
    };
    const ready = new Promise<boolean>((resolve) => {
      const timer = setTimeout(() => resolve(false), WORKER_READY_TIMEOUT_MS);
      this.workerReady = () => {
        clearTimeout(timer);
        resolve(true);
      };
    });
    this.postToWorker({
      t: 'init',
      tabId: this.tabId,
      key: this.channelName,
      url: this.url,
      opts,
      lastEventId: this._lastEventId,
      token: typeof this.runtimeToken === 'string' ? this.runtimeToken : undefined,
      topics: this.topicsEnabled,
      hasAuth: !!o.auth,
      hasHeaders: !!o.headers,
    });
    this.postVisibility();
    if (!(await ready) && !this.disposed) {
      this.onLifecycle({ type: 'error', error: new SseError('timeout', 'The SharedWorker did not answer; is the worker script URL correct?').toJSON() });
    }
  }

  private async onWorkerMessage(m: FromWorker): Promise<void> {
    if (!m || typeof m !== 'object') return;
    if (m.t === 'ready') {
      this.workerReady?.();
      return;
    }
    if (m.t === 'ping') {
      this.postToWorker({ t: 'pong', tabId: this.tabId });
      return;
    }
    if (m.t === 'reinit') {
      if (!this.disposed) void this.initWorker(); // the worker dropped us (we were frozen): join again
      return;
    }
    if (m.t !== 'call') return;
    try {
      const ctx = { refresh: !!m.ctx?.refresh };
      let value: unknown;
      if (m.kind === 'auth') value = await this.options.auth?.(ctx);
      else {
        const src = this.options.headers;
        const h = new Headers(typeof src === 'function' ? await src(ctx) : src);
        value = [...h.entries()]; // Headers cannot be structured-cloned; entries can
      }
      this.postToWorker({ t: 'reply', id: m.id, ok: true, value });
    } catch (e) {
      this.postToWorker({ t: 'reply', id: m.id, ok: false, error: (e as Error)?.message ?? String(e) });
    }
  }

  // ─── coordinator selection ────────────────────────────────────────────────

  private createCoordinator(channel: string): Coordinator {
    const mode = this.workerPort ? 'worker-tab' : (this.options.election ?? 'auto');
    if (mode === 'worker-core') return new StaticCoordinator(true);
    if (mode === 'worker-tab') return new StaticCoordinator(false);
    const locks = this.options.locks ?? (typeof navigator !== 'undefined' ? navigator.locks : undefined);
    if (mode === 'locks' && !locks) {
      throw new SseError('protocol', 'election:"locks" requires the Web Locks API (secure context)');
    }
    if (mode !== 'broadcast' && locks) {
      this.log.debug('[SharedSSE] election: Web Locks');
      return new LockCoordinator(this.bus, this.tabId, `${CHANNEL_PREFIX}-leader:${channel}`, {
        locks,
        leaderPingTimeout: this.options.leaderPingTimeout,
      });
    }
    this.log.debug('[SharedSSE] election: BroadcastChannel');
    return new TabCoordinator(this.bus, this.tabId, {
      electionTimeout: this.options.electionTimeout,
      heartbeatInterval: this.options.leaderHeartbeat,
      leaderTimeout: this.options.leaderTimeout,
      leaderPingTimeout: this.options.leaderPingTimeout,
    });
  }

  // ─── pause when every tab is hidden (leader only) ─────────────────────────

  /** Resume (leaving `paused`/`failed`/…) and re-arm the pause timer. */
  private reconnectConn(): void {
    if (this.disposed || this.runtimeToken === null) return; // logged out: never restart without a token
    if (this.held) return; // on hold: only resume() reopens
    this.pausing = false;
    this.cancelPauseTimer();
    this.conn?.reconnect();
    this.schedulePause();
  }

  private announceVisibility(): void {
    if (!this.vis || this.disposed) return;
    this.bus.publish(BUS.VISIBILITY, { visible: !this.vis.hidden });
  }

  /** A DIFFERENT tab became visible/hidden. */
  private onVisibilityAnnounce(visible: boolean): void {
    if (!this.coordinator.isLeader || this.pauseMs === undefined) return;
    if (visible) this.resumeFromPause();
    else this.schedulePause();
  }

  private resumeFromPause(): void {
    this.cancelPauseTimer();
    if (!this.held && this.conn?.state === 'paused') {
      this.log.debug('[SharedSSE] a tab is visible — resuming');
      this.pausing = false;
      this.conn.resume();
    }
  }

  private schedulePause(): void {
    if (this.pauseMs === undefined || !this.vis || this.disposed) return;
    if (!this.coordinator.isLeader || !this.conn || this.pauseTimer || !this.vis.hidden) return;
    if (this.conn.state === 'paused' || this.conn.state === 'closed' || this.conn.state === 'failed') return;
    this.pauseTimer = setTimeout(() => {
      this.pauseTimer = null;
      void this.tryPause();
    }, this.pauseMs);
  }

  private cancelPauseTimer(): void {
    if (this.pauseTimer) clearTimeout(this.pauseTimer);
    this.pauseTimer = null;
  }

  /** Ask every tab "are you visible?"; pause only if nobody (incl. us) is. */
  private async tryPause(): Promise<void> {
    if (this.pausing || !this.coordinator.isLeader || !this.conn || !this.vis?.hidden || this.disposed) return;
    this.pausing = true;
    const replyId = generateId();
    let anyVisible = false;
    const off = this.bus.subscribe(busVisReply(replyId), () => {
      anyVisible = true;
    });
    this.bus.publish(BUS.VIS_QUERY, { replyId });
    await new Promise((r) => setTimeout(r, SSE_DEFAULTS.VISIBILITY_GATHER_TIMEOUT));
    off();
    this.pausing = false;

    if (this.disposed || !this.coordinator.isLeader || !this.conn) return;
    if (!this.vis.hidden) return; // we became visible while waiting
    if (anyVisible) {
      this.schedulePause(); // someone is watching; look again later (covers tabs that vanished silently)
      return;
    }
    this.log.info('[SharedSSE] all tabs hidden — pausing stream');
    this.pausing = true; // stays true while paused so we don't re-enter
    this.conn.pause();
  }

  private installDomListeners(): void {
    const signal = this.dom.signal;
    if (this.vis) {
      const off = this.vis.onChange(() => {
        const active = !this.vis!.hidden;
        this.subs.emit(LIFECYCLE.ACTIVE, active);
        this.announceVisibility();
        this.postVisibility();
        if (!active) this.store?.flush(); // mobile browsers may kill a hidden tab without `pagehide`
        if (this.coordinator.isLeader && this.pauseMs !== undefined) {
          if (active) this.resumeFromPause();
          else this.schedulePause();
        }
        if (active && (this.options.recoverOnActivate ?? true)) void this.coordinator.verifyLeader();
      });
      signal.addEventListener('abort', off, { once: true });
    }
    if (typeof window !== 'undefined') {
      // `pagehide` (not beforeunload): fires on mobile Safari, discard and bfcache.
      window.addEventListener(
        'pagehide',
        (e: PageTransitionEvent) => {
          this.store?.flush();
          if (e.persisted) this.coordinator.abdicate(); // an open fetch stream blocks bfcache — drop it
          else this[Symbol.dispose]();
        },
        { signal },
      );
      window.addEventListener(
        'pageshow',
        (e: PageTransitionEvent) => {
          if (e.persisted && !this.disposed) void this.coordinator.elect();
        },
        { signal },
      );
    }
  }

  [Symbol.dispose](): void {
    if (this.disposed) return;
    // Tell the leader this tab no longer counts as "visible".
    if (this.options.presence) this.bus.publish(BUS.PRESENCE, { from: this.tabId, left: true });
    if (this.vis) this.bus.publish(BUS.VISIBILITY, { visible: false });
    if (this.topicsEnabled) this.bus.publish(BUS.TOPICS, { from: this.tabId, topics: null });
    this.store?.dispose();
    if (this.workerPort) {
      this.postToWorker({ t: 'bye', tabId: this.tabId });
      this.workerPort.onmessage = null;
      this.workerPort.close?.();
    }
    this.disposed = true;
    this.dom.abort();
    this.teardownConnection();
    this.coordinator[Symbol.dispose](); // abdicates → another tab takes over
    for (const off of this.cleanups) off();
    this.cleanups.length = 0;
    this.bus[Symbol.dispose]();
    this.subs.clear();
    for (const wake of [...this.streamWakers]) wake(); // disposed → their loops exit
    for (const fail of [...this.waiters]) fail(new SseError('closed', 'SharedEventSource was disposed while waiting'));
  }
}

function defaultVisibility(): PageVisibility | null {
  if (typeof document === 'undefined') return null;
  return {
    get hidden() {
      return document.hidden;
    },
    onChange(fn) {
      document.addEventListener('visibilitychange', fn);
      return () => document.removeEventListener('visibilitychange', fn);
    },
  };
}
