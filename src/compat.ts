import { SharedEventSource } from './SharedEventSource';
import type { ConnectionState, SharedEventSourceOptions } from './types';

/** `EventSource`-style constructor options plus everything `SharedEventSource` accepts. */
export interface EventSourceCompatInit extends SharedEventSourceOptions {
  /** Same as the native flag: send cookies cross-origin. Maps to `credentials: 'include'`. */
  withCredentials?: boolean;
}

const CONNECTING = 0;
const OPEN = 1;
const CLOSED = 2;

function readyStateOf(state: ConnectionState): 0 | 1 | 2 {
  if (state === 'connected') return OPEN;
  if (state === 'failed' || state === 'closed') return CLOSED;
  return CONNECTING; // idle, connecting, reconnecting, offline, paused
}

/**
 * A drop-in for the browser's `EventSource` backed by ONE shared connection across tabs, with
 * the reconnect, auth and resume fixes of this library. Existing code keeps working:
 *
 * ```ts
 * const es = new EventSourceCompat('/stream');            // instead of new EventSource('/stream')
 * es.onmessage = (e) => console.log(e.data);
 * es.addEventListener('order.created', (e) => …);         // named events work without registering up front
 * es.close();
 * ```
 *
 * Differences from native, on purpose: you can pass `SharedEventSource` options (`auth`, `headers`,
 * `storage`, …) in the second argument; `data` stays the raw string (`parse: 'text'`) like native;
 * `readyState` is `CONNECTING` while backing off (native does the same) and `CLOSED` once the
 * retry budget is spent, instead of retrying forever.
 */
export class EventSourceCompat extends EventTarget {
  static readonly CONNECTING = CONNECTING;
  static readonly OPEN = OPEN;
  static readonly CLOSED = CLOSED;
  readonly CONNECTING = CONNECTING;
  readonly OPEN = OPEN;
  readonly CLOSED = CLOSED;

  readonly url: string;
  readonly withCredentials: boolean;
  onopen: ((ev: Event) => unknown) | null = null;
  onmessage: ((ev: MessageEvent) => unknown) | null = null;
  onerror: ((ev: Event) => unknown) | null = null;

  /** The underlying instance, for features the native API has no room for (`pause()`, `metrics`, …). */
  readonly source: SharedEventSource;
  private closedByUser = false;
  private last: ConnectionState = 'idle';

  constructor(url: string | URL, init: EventSourceCompatInit = {}) {
    super();
    const { withCredentials, ...options } = init;
    this.url = String(url);
    this.withCredentials = !!withCredentials;
    this.source = new SharedEventSource(this.url, {
      parse: 'text',
      ...(withCredentials ? { credentials: 'include' as const } : {}),
      ...options,
    });
    this.source.onStateChange((state) => this.onState(state));
    this.source.onAny((data, meta) => {
      if (this.closedByUser) return;
      this.emit(
        new MessageEvent(meta.event || 'message', {
          data: typeof data === 'string' ? data : JSON.stringify(data),
          lastEventId: meta.id ?? meta.lastEventId ?? '',
          origin: this.origin(),
        }),
      );
    });
    void this.source.connect().catch(() => undefined); // failures surface as `error` events
  }

  get readyState(): 0 | 1 | 2 {
    return this.closedByUser ? CLOSED : readyStateOf(this.source.state);
  }

  close(): void {
    if (this.closedByUser) return;
    this.closedByUser = true;
    this.source.disconnect();
  }

  private onState(state: ConnectionState): void {
    if (this.closedByUser) return;
    const prev = this.last;
    this.last = state;
    if (state === 'connected') this.emit(new Event('open'));
    else if ((state === 'reconnecting' && prev !== 'reconnecting') || state === 'failed') this.emit(new Event('error'));
  }

  private emit(ev: Event): void {
    const handler = ev.type === 'open' ? this.onopen : ev.type === 'message' ? this.onmessage : ev.type === 'error' ? this.onerror : null;
    try {
      (handler as ((e: Event) => unknown) | null)?.call(this, ev);
    } catch {
      /* like native: a throwing handler does not break the stream */
    }
    this.dispatchEvent(ev);
  }

  private origin(): string {
    try {
      return new URL(this.url, typeof location !== 'undefined' ? location.href : undefined).origin;
    } catch {
      return '';
    }
  }
}
