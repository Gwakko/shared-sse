import { inject, onScopeDispose, readonly, ref, shallowRef, type App, type InjectionKey, type Ref } from 'vue';
import { SharedEventSource } from '../../SharedEventSource';
import { createAndConnect } from '../ssr';
import type { ConnectionState, EventMap, EventMeta, SharedEventSourceOptions, TabRole } from '../../types';

import { appendCapped, type ListOptions } from '../list';

const KEY: InjectionKey<SharedEventSource> = Symbol('shared-sse');

/**
 * Vue plugin — one SharedEventSource per app.
 *
 * @example
 * app.use(createSharedEventSource('/api/stream', { auth: () => token }));
 */
export function createSharedEventSource(url: string, options?: SharedEventSourceOptions) {
  return {
    install(app: App) {
      const sse = createAndConnect(url, options);
      app.provide(KEY, sse);
      const unmount = app.unmount.bind(app);
      app.unmount = () => {
        sse[Symbol.dispose]();
        unmount();
      };
    },
  };
}

export function useSharedEventSource<T extends EventMap = EventMap>(): SharedEventSource<T> {
  const sse = inject(KEY, null);
  if (!sse) throw new Error('useSharedEventSource: install the plugin first — app.use(createSharedEventSource(url))');
  return sse as unknown as SharedEventSource<T>;
}

/** Latest value of an event as a ref; optional callback runs per event. */
export function useSseEvent<T = unknown>(event: string, callback?: (data: T, meta: EventMeta) => void): Readonly<Ref<T | undefined>> {
  const sse = useSharedEventSource();
  const value = shallowRef<T | undefined>(sse.latest(event)?.data as T | undefined);
  const off = sse.on(event, (data: T, meta: EventMeta) => {
    value.value = data;
    callback?.(data, meta);
  });
  onScopeDispose(off);
  return value as Readonly<Ref<T | undefined>>;
}

/** The events of one name as a growing, capped list (feed, notifications, log). Updates once per burst. */
export function useSseList<T = unknown>(event: string, options: ListOptions = {}): Readonly<Ref<readonly T[]>> {
  const sse = useSharedEventSource();
  const list = shallowRef<readonly T[]>([]);
  const off = sse.onBatch(event, (batch) => (list.value = appendCapped(list.value, batch.map((b) => b.data as T), options)), { interval: options.interval ?? 50 });
  onScopeDispose(off);
  return list;
}

/** `true` while `event` has been quiet for `after` ms (see `onStale`). */
export function useSseStale(event: string, after: number): Readonly<Ref<boolean>> {
  const sse = useSharedEventSource();
  const stale = shallowRef(false);
  onScopeDispose(sse.onStale(event, { after }, (v) => (stale.value = v)));
  return stale;
}

/** How many tabs share the connection (needs the `presence: true` option; `1` otherwise). */
export function useSseTabCount(): Readonly<Ref<number>> {
  const sse = useSharedEventSource();
  const count = shallowRef(sse.tabCount);
  onScopeDispose(sse.onTabsChange((c) => (count.value = c)));
  return count;
}

/** Reactive connection status. */
export function useSseStatus() {
  const sse = useSharedEventSource();
  const state = ref<ConnectionState>(sse.state);
  const tabRole = ref<TabRole>(sse.tabRole);
  const paused = ref(sse.paused);
  const offs = [
    sse.onStateChange((s) => {
      state.value = s;
      paused.value = sse.paused;
    }),
    sse.onLeaderChange(() => {
      tabRole.value = sse.tabRole;
    }),
  ];
  onScopeDispose(() => offs.forEach((o) => o()));
  return { state: readonly(state), tabRole: readonly(tabRole), paused: readonly(paused), reconnect: () => sse.reconnect(), pause: () => sse.pause(), resume: () => sse.resume() };
}

/** Runtime login/logout. */
export function useSseAuth() {
  const sse = useSharedEventSource();
  const isAuthenticated = ref(sse.isAuthenticated);
  onScopeDispose(
    sse.onAuthChange((a) => {
      isAuthenticated.value = a;
    }),
  );
  return {
    isAuthenticated: readonly(isAuthenticated),
    authenticate: (token: string) => sse.authenticate(token),
    deauthenticate: () => sse.deauthenticate(),
  };
}

export { SharedEventSource };

export type { ListOptions } from '../list';
