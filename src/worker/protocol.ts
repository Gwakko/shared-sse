/** Messages between a tab and the SharedWorker (over the MessagePort). */

/** The subset of `SharedEventSourceOptions` that can cross the worker boundary. */
export interface WorkerOptions {
  method?: string;
  body?: string;
  credentials?: RequestCredentials;
  reconnect?: boolean;
  reconnectBaseDelay?: number;
  reconnectMaxDelay?: number;
  reconnectMaxRetries?: number;
  minUptime?: number;
  heartbeatTimeout?: number;
  maxStreamAge?: number;
  lastEventIdParam?: string;
  maxEventSize?: number;
  authScheme?: string;
  allowInsecure?: boolean;
  parse?: 'auto' | 'json' | 'text';
  dedupeWindow?: number;
  resyncEvent?: string | false;
  topicsParam?: string;
  debug?: boolean;
  tokenRefresh?: { leadTime?: number; minInterval?: number };
  pauseWhenHidden?: number;
  history?: number;
}

export interface WorkerInit {
  t: 'init';
  tabId: string;
  /** BroadcastChannel name of the group (tabs and the worker core talk over it). */
  key: string;
  url: string;
  opts: WorkerOptions;
  lastEventId?: string;
  token?: string;
  /** Tabs use topics → the core must collect them before opening the stream. */
  topics: boolean;
  /** Credentials live in the tabs: the worker asks one of them via `call`. */
  hasAuth: boolean;
  hasHeaders: boolean;
}

export type ToWorker = WorkerInit | { t: 'pong'; tabId: string } | { t: 'bye'; tabId: string } | { t: 'vis'; tabId: string; hidden: boolean } | { t: 'reply'; id: string; ok: boolean; value?: unknown; error?: string };

export type FromWorker = { t: 'ready'; key: string } | { t: 'ping' } | { t: 'reinit' } | { t: 'call'; id: string; kind: 'auth' | 'headers'; ctx: { refresh: boolean } };

/** What we need from a MessagePort (also satisfied by Node's MessagePort in tests). */
export interface PortLike {
  postMessage(message: unknown): void;
  start?(): void;
  close?(): void;
  onmessage: ((ev: { data: unknown }) => void) | null;
}

/** What we need from a SharedWorker object. */
export interface SharedWorkerLike {
  port: PortLike;
  onerror?: ((ev: unknown) => void) | null;
}
