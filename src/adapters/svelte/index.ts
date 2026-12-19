import { getContext, onDestroy, setContext } from 'svelte';
import { readable, type Readable } from 'svelte/store';
import { SharedEventSource } from '../../SharedEventSource';
import { createAndConnect } from '../ssr';
import type { ConnectionState, EventMap, EventMeta, SharedEventSourceOptions, TabRole } from '../../types';

import { appendCapped, type ListOptions } from '../list';

const KEY = Symbol('shared-sse');

/**
 * Create the instance, connect it and make it available to the component tree. Call once, in a
 * root component's script; it is disposed when that component is destroyed.
 *
 * @example
 * <script> setSharedEventSource('/api/stream', { auth: () => token }); </script>
 */
export function setSharedEventSource<T extends EventMap = EventMap>(url: string, options?: SharedEventSourceOptions<T>): SharedEventSource<T> {
  const sse = createAndConnect<T>(url, options);
  setContext(KEY, sse);
  onDestroy(() => sse[Symbol.dispose]());
  return sse;
}

/** The instance provided by an ancestor's `setSharedEventSource`. */
export function getSharedEventSource<T extends EventMap = EventMap>(): SharedEventSource<T> {
  const sse = getContext<SharedEventSource<T> | undefined>(KEY);
  if (!sse) throw new Error('getSharedEventSource: call setSharedEventSource(url) in an ancestor component first');
  return sse;
}

/**
 * Latest value of an event as a store. The handler exists only while the store has subscribers
 * (so with `autoTopics` the topic is subscribed exactly while something displays it).
 * Pass `sse` explicitly outside of component initialisation.
 */
export function sseEvent<T = unknown>(event: string, sse: SharedEventSource = getSharedEventSource()): Readable<T | undefined> {
  return readable<T | undefined>(sse.latest(event)?.data as T | undefined, (set) => {
    set(sse.latest(event)?.data as T | undefined); // a late subscriber starts from the current value
    return sse.on(event, (data: T, _meta: EventMeta) => set(data));
  });
}

/**
 * The events of one name as a growing, capped list store (feed, notifications, log). Updates once per burst.
 * The list starts empty when the first subscriber arrives and is dropped with the last one.
 */
export function sseList<T = unknown>(event: string, options: ListOptions = {}, sse: SharedEventSource = getSharedEventSource()): Readable<readonly T[]> {
  return readable<readonly T[]>([], (set) => {
    let list: readonly T[] = [];
    set(list);
    return sse.onBatch(event, (batch) => set((list = appendCapped(list, batch.map((b) => b.data as T), options))), { interval: options.interval ?? 50 });
  });
}

/** `true` while `event` has been quiet for `after` ms (see `onStale`). The clock runs while there are subscribers. */
export function sseStale(event: string, after: number, sse: SharedEventSource = getSharedEventSource()): Readable<boolean> {
  return readable(false, (set) => {
    set(false);
    return sse.onStale(event, { after }, set);
  });
}

/** How many tabs share the connection (needs the `presence: true` option; `1` otherwise). */
export function sseTabCount(sse: SharedEventSource = getSharedEventSource()): Readable<number> {
  return readable(sse.tabCount, (set) => {
    set(sse.tabCount);
    return sse.onTabsChange(set);
  });
}

/** Connection state and role as one store: `$status.state`, `$status.tabRole`. */
export function sseStatus(sse: SharedEventSource = getSharedEventSource()): Readable<{ state: ConnectionState; tabRole: TabRole; paused: boolean }> {
  return readable({ state: sse.state, tabRole: sse.tabRole, paused: sse.paused }, (set) => {
    const push = () => set({ state: sse.state, tabRole: sse.tabRole, paused: sse.paused });
    push();
    const offs = [sse.onStateChange(push), sse.onLeaderChange(push)];
    return () => offs.forEach((o) => o());
  });
}

/** Whether the stream is authenticated, as a store. */
export function sseAuth(sse: SharedEventSource = getSharedEventSource()): Readable<boolean> {
  return readable(sse.isAuthenticated, (set) => {
    set(sse.isAuthenticated);
    return sse.onAuthChange((v) => set(v));
  });
}

export type { ListOptions } from '../list';
