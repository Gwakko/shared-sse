import { createContext, createElement, useContext, useEffect, useRef, useState, useSyncExternalStore, type ReactNode } from 'react';
import { SharedEventSource } from '../../SharedEventSource';
import type { ConnectionState, EventMap, EventMeta, SharedEventSourceOptions, TabRole } from '../../types';
import type { SseError } from '../../errors';

import { appendCapped, type ListOptions } from '../list';

const SseContext = createContext<SharedEventSource | null>(null);

interface Store {
  subscribe(onChange: () => void): () => void;
  getSnapshot(): SharedEventSource | null;
}

/** One instance per provider; created on first subscribe (client only), disposed when the last subscriber leaves. */
function createStore(url: string, options?: SharedEventSourceOptions): Store {
  let sse: SharedEventSource | null = null;
  const listeners = new Set<() => void>();
  return {
    subscribe(onChange) {
      listeners.add(onChange);
      if (!sse) {
        sse = new SharedEventSource(url, options);
        void sse.connect();
        listeners.forEach((l) => l());
      }
      return () => {
        listeners.delete(onChange);
        if (listeners.size === 0) {
          sse?.[Symbol.dispose]();
          sse = null;
        }
      };
    },
    getSnapshot: () => sse,
  };
}

export interface SharedEventSourceProviderProps {
  url: string;
  options?: SharedEventSourceOptions;
  children: ReactNode;
}

/**
 * Owns one SharedEventSource for its lifetime. Locked to the first
 * url/options — remount (change `key`) to point at another endpoint.
 */
export function SharedEventSourceProvider({ url, options, children }: SharedEventSourceProviderProps) {
  const store = (useRef<Store | null>(null).current ??= createStore(url, options));
  const ref = useRef(store);
  const sse = useSyncExternalStore(ref.current.subscribe, ref.current.getSnapshot, () => null);
  return createElement(SseContext.Provider, { value: sse }, children);
}

/** The instance, or `null` until the provider has mounted (and during SSR). */
export function useSharedEventSource<T extends EventMap = EventMap>(): SharedEventSource<T> | null {
  return useContext(SseContext) as SharedEventSource<T> | null;
}

export function useSharedEventSourceOrThrow<T extends EventMap = EventMap>(): SharedEventSource<T> {
  const sse = useContext(SseContext);
  if (!sse) throw new Error('useSharedEventSourceOrThrow: instance not ready — call it from effects/handlers, or use useSharedEventSource() and handle null.');
  return sse as SharedEventSource<T>;
}

/**
 * Latest value of an event (or run `callback` per event). Re-renders on each
 * event only when no callback is given.
 */
export function useSseEvent<T = unknown>(event: string, callback?: (data: T, meta: EventMeta) => void): T | undefined {
  const sse = useSharedEventSource();
  const [value, setValue] = useState<T | undefined>(() => sse?.latest(event)?.data as T | undefined);
  const cb = useRef(callback);
  cb.current = callback;
  useEffect(() => {
    if (!sse) return;
    return sse.on(event, (data: T, meta: EventMeta) => {
      if (cb.current) cb.current(data, meta);
      else setValue(data);
    });
  }, [sse, event]);
  return value;
}

/** The events of one name as a growing list (capped): a feed, notifications, a log. Updates once per burst. */
export function useSseList<T = unknown>(event: string, options: ListOptions = {}): T[] {
  const sse = useSharedEventSource();
  const [list, setList] = useState<T[]>([]);
  const { max, newestFirst, interval } = options;
  useEffect(() => {
    if (!sse) return;
    return sse.onBatch(event, (batch) => setList((l) => appendCapped(l, batch.map((b) => b.data as T), { max, newestFirst })), { interval: interval ?? 50 });
  }, [sse, event, max, newestFirst, interval]);
  return list;
}

/** `true` while `event` has been quiet for `after` ms (see `onStale`). */
export function useSseStale(event: string, after: number): boolean {
  const sse = useSharedEventSource();
  const [stale, setStale] = useState(false);
  useEffect(() => {
    if (!sse) return;
    setStale(false);
    return sse.onStale(event, { after }, setStale);
  }, [sse, event, after]);
  return stale;
}

/** How many tabs share the connection (needs the `presence: true` option; `1` otherwise). */
export function useSseTabCount(): number {
  const sse = useSharedEventSource();
  const [count, setCount] = useState(() => sse?.tabCount ?? 1);
  useEffect(() => {
    if (!sse) return;
    setCount(sse.tabCount);
    return sse.onTabsChange(setCount);
  }, [sse]);
  return count;
}

export interface SseStatus {
  state: ConnectionState;
  connected: boolean;
  tabRole: TabRole;
  /** The group was put on hold with `pause()` (not the automatic pause-when-hidden). */
  paused: boolean;
  pause: () => void;
  resume: () => void;
}

/** Connection state of the shared stream + this tab's role. */
export function useSseStatus(): SseStatus {
  const sse = useSharedEventSource();
  const [, force] = useState(0);
  useEffect(() => {
    if (!sse) return;
    const offs = [sse.onStateChange(() => force((n) => n + 1)), sse.onLeaderChange(() => force((n) => n + 1))];
    force((n) => n + 1); // pick up state that changed before we subscribed
    return () => offs.forEach((o) => o());
  }, [sse]);
  return {
    state: sse?.state ?? 'idle',
    connected: sse?.connected ?? false,
    tabRole: sse?.tabRole ?? 'follower',
    paused: sse?.paused ?? false,
    pause: () => sse?.pause(),
    resume: () => sse?.resume(),
  };
}

export interface SseLifecycleHandlers {
  onConnect?: () => void;
  onDisconnect?: () => void;
  onReconnecting?: () => void;
  onReconnectFailed?: (error?: SseError) => void;
  onError?: (error: SseError) => void;
  onActive?: () => void;
  onAuthChange?: (authenticated: boolean) => void;
}

export function useSseLifecycle(handlers: SseLifecycleHandlers): void {
  const sse = useSharedEventSource();
  const h = useRef(handlers);
  h.current = handlers;
  useEffect(() => {
    if (!sse) return;
    const offs = [
      sse.onConnect(() => h.current.onConnect?.()),
      sse.onDisconnect(() => h.current.onDisconnect?.()),
      sse.onReconnecting(() => h.current.onReconnecting?.()),
      sse.onReconnectFailed((e) => h.current.onReconnectFailed?.(e)),
      sse.onError((e) => h.current.onError?.(e)),
      sse.onActive(() => h.current.onActive?.()),
      sse.onAuthChange((a) => h.current.onAuthChange?.(a)),
    ];
    return () => offs.forEach((o) => o());
  }, [sse]);
}

/** Runtime login/logout for the shared stream. */
export function useSseAuth() {
  const sse = useSharedEventSource();
  const [isAuthenticated, setAuth] = useState(sse?.isAuthenticated ?? false);
  useEffect(() => {
    if (!sse) return;
    setAuth(sse.isAuthenticated);
    return sse.onAuthChange(setAuth);
  }, [sse]);
  return {
    isAuthenticated,
    authenticate: (token: string) => sse?.authenticate(token),
    deauthenticate: () => sse?.deauthenticate(),
    reconnect: () => sse?.reconnect(),
  };
}

export { SharedEventSource };

export type { ListOptions } from '../list';
