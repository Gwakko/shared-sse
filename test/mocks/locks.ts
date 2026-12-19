/** Spec-faithful in-memory LockManager (exclusive mode): queue, ifAvailable, steal, signal. */
interface Entry {
  name: string;
  cb: (lock: unknown) => unknown;
  resolve: (v: unknown) => void;
  reject: (e: unknown) => void;
}

const abortError = (m: string) => new DOMException(m, 'AbortError');

export class MockLocks {
  private holder = new Map<string, Entry>();
  private queues = new Map<string, Entry[]>();

  /** Names of locks currently held (for assertions). */
  held(name: string): boolean {
    return this.holder.has(name);
  }
  queued(name: string): number {
    return this.queues.get(name)?.length ?? 0;
  }

  request(name: string, a: unknown, b?: unknown): Promise<unknown> {
    const opts = (typeof a === 'function' ? {} : a) as { ifAvailable?: boolean; steal?: boolean; signal?: AbortSignal };
    const cb = (typeof a === 'function' ? a : b) as Entry['cb'];
    return new Promise((resolve, reject) => {
      const entry: Entry = { name, cb, resolve, reject };
      if (opts.signal?.aborted) return reject(abortError('aborted'));
      const cur = this.holder.get(name);
      if (opts.steal) {
        if (cur) {
          this.holder.delete(name);
          cur.reject(abortError('stolen'));
        }
        return this.grant(entry);
      }
      if (!cur) return this.grant(entry);
      if (opts.ifAvailable) {
        Promise.resolve(cb(null)).then(resolve, reject);
        return;
      }
      const q = this.queues.get(name) ?? [];
      this.queues.set(name, q);
      q.push(entry);
      opts.signal?.addEventListener(
        'abort',
        () => {
          const i = q.indexOf(entry);
          if (i !== -1) {
            q.splice(i, 1);
            reject(abortError('aborted'));
          }
        },
        { once: true },
      );
    });
  }

  private grant(entry: Entry): void {
    this.holder.set(entry.name, entry);
    Promise.resolve()
      .then(() => entry.cb({ name: entry.name, mode: 'exclusive' }))
      .then(
        (v) => {
          this.finish(entry);
          entry.resolve(v);
        },
        (e) => {
          this.finish(entry);
          entry.reject(e);
        },
      );
  }

  private finish(entry: Entry): void {
    if (this.holder.get(entry.name) !== entry) return; // was stolen
    this.holder.delete(entry.name);
    const next = this.queues.get(entry.name)?.shift();
    if (next) this.grant(next);
  }
}

export const mockLocks = () => new MockLocks() as unknown as LockManager & MockLocks;
