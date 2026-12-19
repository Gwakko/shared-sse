import type { EventHandler, EventMeta, Unsubscribe } from './types';

/**
 * Event name → handlers. Uses `Map`, so hostile event names such as
 * `__proto__` / `constructor` coming from the server are just keys.
 * A throwing handler is isolated: the rest still run.
 */
export class SubscriptionManager {
  private handlers = new Map<string, Set<EventHandler>>();

  on(event: string, fn: EventHandler): Unsubscribe {
    let set = this.handlers.get(event);
    if (!set) this.handlers.set(event, (set = new Set()));
    set.add(fn);
    return () => this.off(event, fn);
  }

  once(event: string, fn: EventHandler): Unsubscribe {
    const off = this.on(event, (data, meta) => {
      off();
      fn(data, meta);
    });
    return off;
  }

  off(event: string, fn?: EventHandler): void {
    if (!fn) {
      this.handlers.delete(event);
      return;
    }
    const set = this.handlers.get(event);
    if (!set) return;
    set.delete(fn);
    if (set.size === 0) this.handlers.delete(event);
  }

  emit(event: string, data: unknown, meta?: EventMeta): void {
    const set = this.handlers.get(event);
    if (!set) return;
    for (const fn of [...set]) {
      try {
        fn(data, meta ?? { event });
      } catch (e) {
        queueMicrotask(() => {
          throw e; // report, but don't block other handlers
        });
      }
    }
  }

  clear(): void {
    this.handlers.clear();
  }
}
