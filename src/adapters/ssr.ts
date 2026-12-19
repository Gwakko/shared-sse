import { SharedEventSource } from '../SharedEventSource';
import type { EventMap, SharedEventSourceOptions } from '../types';

/**
 * Create the instance for a framework adapter and connect it — in a browser. During server-side
 * rendering (no `window`) the instance is created and disposed at once and never connects, so a
 * rendered page does not open a stream per request. `options.server: true` opts in to connecting anyway.
 * The returned instance is always safe to call (`on`, `latest`, … just see no events on the server).
 */
export function createAndConnect<T extends EventMap = EventMap>(url: string, options?: SharedEventSourceOptions<T>): SharedEventSource<T> {
  const sse = new SharedEventSource<T>(url, options);
  if (typeof window === 'undefined' && !options?.server) {
    sse[Symbol.dispose](); // closes the BroadcastChannel; nothing was started
    return sse;
  }
  void sse.connect();
  return sse;
}
