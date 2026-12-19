import { SharedEventSource } from '../SharedEventSource';
import { SseError } from '../errors';
import type { PageVisibility, SharedEventSourceOptions } from '../types';
import type { FromWorker, PortLike, ToWorker, WorkerInit, WorkerOptions } from './protocol';

const CALL_TIMEOUT_MS = 5000;
const PING_INTERVAL_MS = 15_000;
const DEAD_AFTER_MS = 60_000;
const KEYS: (keyof WorkerOptions)[] = [
  'method', 'body', 'credentials', 'reconnect', 'reconnectBaseDelay', 'reconnectMaxDelay', 'reconnectMaxRetries',
  'minUptime', 'heartbeatTimeout', 'maxStreamAge', 'lastEventIdParam', 'maxEventSize', 'authScheme', 'allowInsecure', 'parse', 'dedupeWindow',
  'resyncEvent', 'topicsParam', 'debug', 'tokenRefresh', 'pauseWhenHidden', 'history',
];

interface Group {
  core: SharedEventSource;
  /** Per-tab `hidden`, reported over the ports. The group is hidden when every known tab is. */
  hiddenBy: Map<string, boolean>;
  vis: PageVisibility;
  notifyVis(): void;
  ports: Map<string, PortLike>;
  ready: Promise<void>;
}

interface Pending {
  resolve(v: unknown): void;
  reject(e: unknown): void;
  timer: ReturnType<typeof setTimeout>;
}

/**
 * The worker side. One SharedEventSource "core" per stream (channel) that is the permanent
 * leader: it owns the connection and fans events out to the tabs over the same BroadcastChannel
 * the tabs already use. Tabs reach it through MessagePorts only to hand over options, and to
 * answer `auth()` / `headers()` calls (those functions cannot live in a worker).
 */
export function createWorkerHost(deps: { fetch?: typeof fetch; callTimeoutMs?: number; pingIntervalMs?: number; deadAfterMs?: number } = {}) {
  const groups = new Map<string, Group>();
  const pending = new Map<string, Pending>();
  /** tabId → last time we heard from it (any message). */
  const lastSeen = new Map<string, number>();
  let pinger: ReturnType<typeof setInterval> | null = null;
  let seq = 0;

  function ask(port: PortLike, kind: 'auth' | 'headers', ctx: { refresh: boolean }): Promise<unknown> {
    const id = `c${++seq}`;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pending.delete(id);
        reject(new TimeoutError());
      }, deps.callTimeoutMs ?? CALL_TIMEOUT_MS);
      pending.set(id, { resolve, reject, timer });
      const msg: FromWorker = { t: 'call', id, kind, ctx };
      try {
        port.postMessage(msg);
      } catch (e) {
        clearTimeout(timer);
        pending.delete(id);
        reject(new TimeoutError());
      }
    });
  }

  /** Ask ONE tab; a tab that stays silent is presumed gone and the next one is tried. */
  async function call(group: Group, kind: 'auth' | 'headers', ctx: { refresh: boolean }): Promise<unknown> {
    const tried = new Set<string>();
    for (;;) {
      // Re-read the ports every round: a tab may have joined while an earlier one timed out.
      const next = [...group.ports].find(([id]) => !tried.has(id));
      if (!next) break;
      const [tabId, port] = next;
      tried.add(tabId);
      try {
        return await ask(port, kind, ctx);
      } catch (e) {
        if (!(e instanceof TimeoutError)) throw e; // the tab's own callback failed: that is the answer
        bye(tabId); // silent → presumed gone
      }
    }
    throw new SseError('auth', 'No open tab could provide credentials');
  }

  function init(port: PortLike, m: WorkerInit): void {
    let group = groups.get(m.key);
    if (!group) {
      const ports = new Map<string, PortLike>();
      const hiddenBy = new Map<string, boolean>();
      const visFns = new Set<() => void>();
      const g = {
        ports,
        hiddenBy,
        notifyVis: () => visFns.forEach((fn) => fn()),
        vis: {
          get hidden() {
            return hiddenBy.size > 0 && [...hiddenBy.values()].every(Boolean);
          },
          onChange(fn: () => void) {
            visFns.add(fn);
            return () => visFns.delete(fn);
          },
        },
      } as unknown as Group;
      const opts: SharedEventSourceOptions = {};
      for (const k of KEYS) if (m.opts?.[k] !== undefined) (opts as Record<string, unknown>)[k] = m.opts[k];
      Object.assign(opts, {
        channelName: m.key,
        election: 'worker-core',
        pageVisibility: g.vis, // lets the core's pauseWhenHidden see ALL tabs, not a page
        fetch: deps.fetch,
        lastEventId: typeof m.lastEventId === 'string' ? m.lastEventId : undefined,
        topics: m.topics ? [] : undefined,
        auth: m.hasAuth ? (ctx: { refresh: boolean }) => call(g, 'auth', ctx) : undefined,
        headers: m.hasHeaders ? (ctx: { refresh: boolean }) => call(g, 'headers', ctx) : undefined,
      });
      g.core = new SharedEventSource(m.url, opts);
      ports.set(m.tabId, port); // before connect(): the first request may already need a tab
      if (typeof m.token === 'string' && m.token) g.core.authenticate(m.token);
      g.ready = g.core.connect();
      groups.set(m.key, g);
      group = g;
    }
    startPinger();
    group.ports.set(m.tabId, port);
    const g = group;
    void g.ready.then(
      () => port.postMessage({ t: 'ready', key: m.key } satisfies FromWorker),
      () => port.postMessage({ t: 'ready', key: m.key } satisfies FromWorker),
    );
  }

  function bye(tabId: string): void {
    lastSeen.delete(tabId);
    for (const [key, g] of groups) {
      if (!g.ports.delete(tabId)) continue;
      if (g.hiddenBy.delete(tabId)) g.notifyVis();
      if (g.ports.size === 0) {
        g.core.disconnect(); // nobody is listening: close the stream
        groups.delete(key);
      }
    }
    if (groups.size === 0) stopPinger();
  }

  /**
   * A tab that crashed or froze never says goodbye. Ping every port; one that stays silent for
   * `deadAfterMs` is dropped (and the stream closed if it was the last). A tab that was only frozen
   * answers a later ping, is told to `reinit`, and joins again with a fresh `init`.
   */
  function startPinger(): void {
    if (pinger) return;
    pinger = setInterval(() => {
      const now = Date.now();
      for (const g of [...groups.values()]) {
        for (const [tabId, port] of [...g.ports]) {
          if (now - (lastSeen.get(tabId) ?? now) > (deps.deadAfterMs ?? DEAD_AFTER_MS)) {
            bye(tabId);
            continue;
          }
          try {
            port.postMessage({ t: 'ping' } satisfies FromWorker);
          } catch {
            bye(tabId);
          }
        }
      }
    }, deps.pingIntervalMs ?? PING_INTERVAL_MS);
  }
  function stopPinger(): void {
    if (pinger) clearInterval(pinger);
    pinger = null;
  }

  function handle(port: PortLike, data: unknown): void {
    if (typeof data !== 'object' || data === null) return;
    const m = data as ToWorker;
    if ('tabId' in m && typeof m.tabId === 'string') lastSeen.set(m.tabId, Date.now());
    switch (m.t) {
      case 'pong':
        if (typeof m.tabId === 'string' && ![...groups.values()].some((g) => g.ports.has(m.tabId))) {
          port.postMessage({ t: 'reinit' } satisfies FromWorker); // we had dropped it: have it join again
        }
        break;
      case 'init':
        if (typeof m.key === 'string' && m.key.length <= 256 && typeof m.url === 'string' && typeof m.tabId === 'string') {
          try {
            init(port, m);
          } catch (e) {
            port.postMessage({ t: 'ready', key: m.key } satisfies FromWorker); // the tab surfaces the error through the bus
            throw e;
          }
        }
        break;
      case 'bye':
        if (typeof m.tabId === 'string') bye(m.tabId);
        break;
      case 'vis': {
        if (typeof m.tabId !== 'string' || typeof m.hidden !== 'boolean') return;
        for (const g of groups.values()) {
          if (!g.ports.has(m.tabId)) continue;
          const before = g.vis.hidden;
          g.hiddenBy.set(m.tabId, m.hidden);
          if (g.vis.hidden !== before) g.notifyVis();
        }
        break;
      }
      case 'reply': {
        const p = typeof m.id === 'string' ? pending.get(m.id) : undefined;
        if (!p) return;
        pending.delete(m.id);
        clearTimeout(p.timer);
        if (m.ok) p.resolve(m.value);
        else p.reject(new SseError('auth', typeof m.error === 'string' ? m.error : 'credential callback failed'));
        break;
      }
    }
  }

  return {
    /** Wire up a tab's port (call from `onconnect`). */
    connect(port: PortLike): void {
      port.onmessage = (e) => handle(port, e.data);
      port.start?.();
    },
    /** For tests / diagnostics. */
    stats(): { groups: number; tabs: number } {
      return { groups: groups.size, tabs: [...groups.values()].reduce((n, g) => n + g.ports.size, 0) };
    },
    /** For tests / shutdown. */
    dispose(): void {
      stopPinger();
      for (const g of groups.values()) g.core.disconnect();
      groups.clear();
      for (const p of pending.values()) clearTimeout(p.timer);
      pending.clear();
    },
  };
}

class TimeoutError extends Error {}
