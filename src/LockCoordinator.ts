import './utils/disposable';
import { MessageBus } from './MessageBus';
import { generateId } from './utils/id';
import { COORD, COORD_DEFAULTS, coordPongReply } from './constants';
import type { Coordinator } from './Coordinator';
import type { Unsubscribe } from './types';

interface LockCoordinatorOptions {
  /** ms to wait for a leader pong before stealing the lock (default 1500). */
  leaderPingTimeout?: number;
  /** Defaults to `navigator.locks`. */
  locks?: LockManager;
}

/**
 * Leader election on the Web Locks API.
 *
 * The leader is whichever tab holds an exclusive lock named after the
 * endpoint. The browser — not timers — decides:
 *  - a crashed / killed / discarded tab releases the lock automatically and the
 *    next queued tab becomes leader immediately (no heartbeat, no 5 s gap);
 *  - background-tab timer throttling cannot cause a false "leader is dead" or
 *    split-brain, because there is nothing to time out;
 *  - at most one holder exists, so two tabs can never both lead.
 *
 * Remaining hazard: a leader whose JS is alive but whose stream is dead (or a
 * frozen tab that still holds the lock). `verifyLeader()` pings it over the bus
 * and, if nothing healthy answers, STEALS the lock; the old holder's request is
 * rejected by the browser and it demotes itself (and re-queues).
 */
export class LockCoordinator implements Coordinator {
  private _isLeader = false;
  private disposed = false;
  private release: (() => void) | null = null;
  private waiter: AbortController | null = null;
  private healthCheck: (() => boolean) | null = null;
  private verifying = false;
  private abdicating = false;

  private readonly becomeFns = new Set<() => void>();
  private readonly loseFns = new Set<() => void>();
  private readonly unhealthyFns = new Set<() => void>();
  private readonly cleanups: Unsubscribe[] = [];
  private readonly locks: LockManager;
  private readonly pingTimeout: number;

  constructor(
    private readonly bus: MessageBus,
    private readonly tabId: string,
    private readonly lockName: string,
    options: LockCoordinatorOptions = {},
  ) {
    const locks = options.locks ?? (typeof navigator !== 'undefined' ? navigator.locks : undefined);
    if (!locks) throw new Error('LockCoordinator: Web Locks API is not available (needs a secure context)');
    this.locks = locks;
    this.pingTimeout = options.leaderPingTimeout ?? COORD_DEFAULTS.LEADER_PING_TIMEOUT;

    // Same health-ping protocol as TabCoordinator: only a HEALTHY leader answers.
    this.cleanups.push(
      this.bus.subscribe<{ replyId: string }>(COORD.PING, (req) => {
        if (this._isLeader && !this.disposed && (this.healthCheck?.() ?? true)) {
          this.bus.publish(coordPongReply(req.replyId), { tabId: this.tabId });
        }
      }),
    );
  }

  get isLeader(): boolean {
    return this._isLeader;
  }

  async elect(): Promise<void> {
    if (this.disposed || this._isLeader || this.waiter) return;
    this.abdicating = false;
    // Fast path: take the lock if free. Otherwise we are a follower, queued
    // behind the holder — the browser promotes us when it is released.
    const won = await this.acquire({ ifAvailable: true });
    if (!won && !this.disposed && !this._isLeader) this.queue();
  }

  abdicate(): void {
    if (!this._isLeader) return;
    this.abdicating = true;
    const release = this.release;
    this.release = null;
    this.setLeader(false);
    release?.();
  }

  onBecomeLeader(fn: () => void): Unsubscribe {
    this.becomeFns.add(fn);
    return () => this.becomeFns.delete(fn);
  }
  onLoseLeadership(fn: () => void): Unsubscribe {
    this.loseFns.add(fn);
    return () => this.loseFns.delete(fn);
  }
  onLeaderUnhealthy(fn: () => void): Unsubscribe {
    this.unhealthyFns.add(fn);
    return () => this.unhealthyFns.delete(fn);
  }
  setHealthCheck(fn: () => boolean): void {
    this.healthCheck = fn;
  }

  /**
   * Leader → self-check. Follower → ping the leader; if no healthy leader
   * answers, steal the lock. Call when the tab becomes visible again.
   */
  async verifyLeader(): Promise<void> {
    if (this.disposed || this.verifying) return;
    this.verifying = true;
    try {
      if (this._isLeader) {
        if (this.healthCheck && !this.healthCheck()) for (const fn of [...this.unhealthyFns]) fn();
        return;
      }
      if (await this.pingLeader()) return;
      if (this.disposed || this._isLeader) return;
      await this.acquire({ steal: true });
    } finally {
      this.verifying = false;
    }
  }

  // ─── internals ────────────────────────────────────────────────────────────

  /** Wait in line for the lock (no timeout). */
  private queue(): void {
    if (this.disposed || this.waiter || this._isLeader) return;
    const ac = (this.waiter = new AbortController());
    void this.acquire({ signal: ac.signal }).finally(() => {
      if (this.waiter === ac) this.waiter = null;
    });
  }

  /**
   * Request the lock. Resolves `true` as soon as it is granted (the lock is
   * then held until `release`), `false` if unavailable / aborted. When a held
   * lock ends for any reason (release, steal) leadership is dropped, and the
   * tab re-queues unless it left on purpose.
   */
  private acquire(options: LockOptions): Promise<boolean> {
    return new Promise<boolean>((resolve) => {
      let granted = false;
      this.locks
        .request(this.lockName, options, async (lock) => {
          if (!lock) {
            resolve(false);
            return;
          }
          if (this.disposed || this._isLeader) {
            resolve(false); // raced: someone (us) already leads, or we're gone — give it back
            return;
          }
          granted = true;
          await new Promise<void>((held) => {
            this.release = held;
            this.setLeader(true);
            resolve(true);
          });
        })
        .catch(() => {
          /* AbortError: stolen, or our queued request was cancelled */
        })
        .finally(() => {
          resolve(false);
          if (!granted) return;
          this.release = null;
          const wasLeader = this._isLeader;
          this.setLeader(false);
          // Lost it involuntarily (stolen): stay in line as a candidate.
          if (wasLeader && !this.abdicating && !this.disposed) this.queue();
        });
    });
  }

  private setLeader(value: boolean): void {
    if (this._isLeader === value) return;
    this._isLeader = value;
    if (value) {
      this.waiter?.abort(); // we lead now; a still-queued duplicate request would re-grant later
      this.waiter = null;
    }
    for (const fn of [...(value ? this.becomeFns : this.loseFns)]) fn();
  }

  private pingLeader(): Promise<boolean> {
    const replyId = generateId();
    return new Promise<boolean>((resolve) => {
      const unsub = this.bus.subscribe(coordPongReply(replyId), () => {
        clearTimeout(timer);
        unsub();
        resolve(true);
      });
      const timer = setTimeout(() => {
        unsub();
        resolve(false);
      }, this.pingTimeout);
      this.bus.publish(COORD.PING, { replyId });
    });
  }

  [Symbol.dispose](): void {
    if (this.disposed) return;
    this.disposed = true;
    this.waiter?.abort();
    this.waiter = null;
    this.abdicating = true;
    this.abdicate();
    for (const off of this.cleanups) off();
    this.cleanups.length = 0;
    this.becomeFns.clear();
    this.loseFns.clear();
    this.unhealthyFns.clear();
  }
}
