import './utils/disposable';
import { generateId } from './utils/id';
import type { BusMessage, Unsubscribe } from './types';

type Listener = (msg: BusMessage) => void;

/** Minimal channel surface so we can degrade when BroadcastChannel is missing. */
interface ChannelLike {
  postMessage(m: unknown): void;
  close(): void;
  onmessage: ((ev: { data: unknown }) => void) | null;
}

const NULL_CHANNEL: ChannelLike = { postMessage() {}, close() {}, onmessage: null };

function isBusMessage(v: unknown): v is BusMessage {
  if (typeof v !== 'object' || v === null) return false;
  const m = v as Record<string, unknown>;
  return typeof m.topic === 'string' && typeof m.type === 'string' && typeof m.source === 'string';
}

/**
 * Typed pub/sub over BroadcastChannel.
 *
 * Hardening vs. the WebSocket sibling:
 *  - a throwing listener cannot starve the others or break the channel;
 *  - malformed messages (other scripts on the same origin) are dropped;
 *  - without BroadcastChannel (old Safari, SSR, some webviews) it degrades to a
 *    no-op channel, so a lone tab simply becomes leader instead of crashing.
 */
export class MessageBus implements Disposable {
  private channel: ChannelLike;
  private listeners = new Map<string, Set<Listener>>();
  private disposed = false;

  constructor(
    channelName: string,
    private readonly tabId: string,
  ) {
    this.channel = typeof BroadcastChannel !== 'undefined' ? (new BroadcastChannel(channelName) as unknown as ChannelLike) : NULL_CHANNEL;
    this.channel.onmessage = (ev) => {
      if (isBusMessage(ev.data)) this.handleMessage(ev.data);
    };
  }

  /** Receive messages from OTHER tabs, plus this tab's own `broadcast()`s. */
  subscribe<T>(topic: string, fn: (data: T) => void): Unsubscribe {
    const wrapper: Listener = (msg) => {
      if (msg.type !== 'publish' || msg.source !== this.tabId) fn(msg.data as T);
    };
    this.addListener(topic, wrapper);
    return () => this.removeListener(topic, wrapper);
  }

  /** Fire-and-forget to OTHER tabs. */
  publish<T>(topic: string, data: T): void {
    this.post(this.createMessage(topic, 'publish', data));
  }

  /** To ALL tabs including this one. */
  broadcast<T>(topic: string, data: T): void {
    const msg = this.createMessage(topic, 'broadcast', data);
    this.post(msg);
    this.handleMessage(msg);
  }

  private post(msg: BusMessage): void {
    if (this.disposed) return;
    try {
      this.channel.postMessage(msg);
    } catch {
      /* channel closed or payload not cloneable — never throw into callers */
    }
  }

  private handleMessage(msg: BusMessage): void {
    if (this.disposed) return;
    const set = this.listeners.get(msg.topic);
    if (!set) return;
    for (const fn of [...set]) {
      try {
        fn(msg);
      } catch (e) {
        queueMicrotask(() => {
          throw e; // surface to window.onerror, but don't break fan-out
        });
      }
    }
  }

  private createMessage(topic: string, type: BusMessage['type'], data: unknown): BusMessage {
    return { id: generateId(), source: this.tabId, topic, type, data, timestamp: Date.now() };
  }

  private addListener(topic: string, fn: Listener): void {
    let set = this.listeners.get(topic);
    if (!set) this.listeners.set(topic, (set = new Set()));
    set.add(fn);
  }

  private removeListener(topic: string, fn: Listener): void {
    this.listeners.get(topic)?.delete(fn);
  }

  [Symbol.dispose](): void {
    if (this.disposed) return;
    this.disposed = true;
    this.listeners.clear();
    this.channel.onmessage = null;
    this.channel.close();
  }
}
