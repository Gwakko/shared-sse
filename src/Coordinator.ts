import type { Unsubscribe } from './types';

/** What SharedEventSource needs from a leader-election strategy. */
export interface Coordinator extends Disposable {
  readonly isLeader: boolean;
  /** Join the election; resolves once this tab knows whether it won. */
  elect(): Promise<void>;
  /** Voluntarily give up leadership (bfcache, dispose). */
  abdicate(): void;
  /** Check the leader is alive; take over if it is not. */
  verifyLeader(): Promise<void>;
  /** Report whether THIS tab's leader duties are healthy. */
  setHealthCheck(fn: () => boolean): void;
  onBecomeLeader(fn: () => void): Unsubscribe;
  onLoseLeadership(fn: () => void): Unsubscribe;
  /** Fired when this tab is leader but its own health check fails. */
  onLeaderUnhealthy(fn: () => void): Unsubscribe;
}
