import {
  DestroyRef,
  InjectionToken,
  assertInInjectionContext,
  inject,
  makeEnvironmentProviders,
  signal,
  type EnvironmentProviders,
  type Signal,
} from '@angular/core';
import { Observable } from 'rxjs';
import { SharedEventSource } from '../../SharedEventSource';
import { createAndConnect } from '../ssr';
import type { ConnectionState, EventMap, EventMeta, SharedEventSourceOptions, TabRole } from '../../types';

import { appendCapped, type ListOptions } from '../list';

export const SHARED_EVENT_SOURCE = new InjectionToken<SharedEventSource>('SharedEventSource');

/**
 * One SharedEventSource per injector. Created on first injection, connected right away and
 * disposed when the injector is destroyed.
 *
 * @example
 * // app.config.ts
 * providers: [provideSharedEventSource('/api/stream', { auth: () => token })]
 */
export function provideSharedEventSource(url: string, options?: SharedEventSourceOptions): EnvironmentProviders {
  return makeEnvironmentProviders([
    {
      provide: SHARED_EVENT_SOURCE,
      useFactory: () => {
        const sse = createAndConnect(url, options);
        inject(DestroyRef).onDestroy(() => sse[Symbol.dispose]());
        return sse;
      },
    },
  ]);
}

/** The shared instance (injection context). */
export function injectSharedEventSource<T extends EventMap = EventMap>(): SharedEventSource<T> {
  return inject(SHARED_EVENT_SOURCE) as unknown as SharedEventSource<T>;
}

/** Latest value of an event as a signal; unsubscribes when the component/injector is destroyed. */
export function sseEvent<T = unknown>(event: string, callback?: (data: T, meta: EventMeta) => void): Signal<T | undefined> {
  assertInInjectionContext(sseEvent);
  const sse = injectSharedEventSource();
  const value = signal<T | undefined>(sse.latest(event)?.data as T | undefined);
  const off = sse.on(event, (data: T, meta: EventMeta) => {
    value.set(data);
    callback?.(data, meta);
  });
  inject(DestroyRef).onDestroy(off);
  return value.asReadonly();
}

/** The events of one name as a growing, capped list signal (feed, notifications, log). Updates once per burst. */
export function sseList<T = unknown>(event: string, options: ListOptions = {}): Signal<readonly T[]> {
  assertInInjectionContext(sseList);
  const sse = injectSharedEventSource();
  const list = signal<readonly T[]>([]);
  const off = sse.onBatch(event, (batch) => list.update((l) => appendCapped(l, batch.map((b) => b.data as T), options)), { interval: options.interval ?? 50 });
  inject(DestroyRef).onDestroy(off);
  return list.asReadonly();
}

/** `true` while `event` has been quiet for `after` ms (see `onStale`). */
export function sseStale(event: string, after: number): Signal<boolean> {
  assertInInjectionContext(sseStale);
  const sse = injectSharedEventSource();
  const stale = signal(false);
  inject(DestroyRef).onDestroy(sse.onStale(event, { after }, (v) => stale.set(v)));
  return stale.asReadonly();
}

/** How many tabs share the connection (needs the `presence: true` option; `1` otherwise). */
export function sseTabCount(): Signal<number> {
  assertInInjectionContext(sseTabCount);
  const sse = injectSharedEventSource();
  const count = signal(sse.tabCount);
  inject(DestroyRef).onDestroy(sse.onTabsChange((c) => count.set(c)));
  return count.asReadonly();
}

/** Connection state and role as signals (injection context). */
export function sseStatus(): {
  state: Signal<ConnectionState>;
  tabRole: Signal<TabRole>;
  /** On hold because of `pause()` (not the automatic pause-when-hidden). */
  paused: Signal<boolean>;
  reconnect: () => void;
  pause: () => void;
  resume: () => void;
} {
  assertInInjectionContext(sseStatus);
  const sse = injectSharedEventSource();
  const state = signal<ConnectionState>(sse.state);
  const tabRole = signal<TabRole>(sse.tabRole);
  const paused = signal(sse.paused);
  const offs = [
    sse.onStateChange((s) => {
      state.set(s);
      paused.set(sse.paused);
    }),
    sse.onLeaderChange(() => tabRole.set(sse.tabRole)),
  ];
  inject(DestroyRef).onDestroy(() => offs.forEach((o) => o()));
  return {
    state: state.asReadonly(),
    tabRole: tabRole.asReadonly(),
    paused: paused.asReadonly(),
    reconnect: () => sse.reconnect(),
    pause: () => sse.pause(),
    resume: () => sse.resume(),
  };
}

/** Whether the user is authenticated for the stream, as a signal (injection context). */
export function sseAuth(): { authenticated: Signal<boolean>; authenticate: (token: string) => void; deauthenticate: () => void } {
  assertInInjectionContext(sseAuth);
  const sse = injectSharedEventSource();
  const authenticated = signal(sse.isAuthenticated);
  const off = sse.onAuthChange((v) => authenticated.set(v));
  inject(DestroyRef).onDestroy(off);
  return { authenticated: authenticated.asReadonly(), authenticate: (t) => sse.authenticate(t), deauthenticate: () => sse.deauthenticate() };
}

/**
 * An event as an Observable: `sse$('order.created').pipe(...)`. Subscribing adds the handler (and,
 * with `autoTopics`, the topic); unsubscribing removes it. No injection context needed
 * when you pass the instance.
 */
export function sse$<T = unknown>(event: string, source?: SharedEventSource): Observable<{ data: T; meta: EventMeta }> {
  const sse = source ?? injectSharedEventSource();
  return new Observable((subscriber) => sse.on(event, (data: T, meta: EventMeta) => subscriber.next({ data, meta })));
}

export type { ListOptions } from '../list';
