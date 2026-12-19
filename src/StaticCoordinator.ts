import type { Unsubscribe } from './types';
import type { Coordinator } from './Coordinator';

/**
 * No election: the role is fixed. Used with a SharedWorker, where the worker's core
 * is the one permanent "leader" and every tab is a follower.
 */
export class StaticCoordinator implements Coordinator {
  private readonly becomeFns = new Set<() => void>();
  private disposed = false;

  constructor(readonly isLeader: boolean) {}

  async elect(): Promise<void> {
    if (!this.isLeader || this.disposed) return;
    for (const fn of [...this.becomeFns]) fn();
  }
  abdicate(): void {}
  async verifyLeader(): Promise<void> {}
  setHealthCheck(): void {}
  onBecomeLeader(fn: () => void): Unsubscribe {
    this.becomeFns.add(fn);
    return () => this.becomeFns.delete(fn);
  }
  onLoseLeadership(): Unsubscribe {
    return () => {};
  }
  onLeaderUnhealthy(): Unsubscribe {
    return () => {};
  }
  [Symbol.dispose](): void {
    this.disposed = true;
    this.becomeFns.clear();
  }
}
