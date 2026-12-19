/** Options of the `*List` helpers in every adapter. */
export interface ListOptions {
  /** Keep at most this many items (oldest dropped). Default 100. */
  max?: number;
  /** Newest item first (feeds/notifications). Default false: oldest first. */
  newestFirst?: boolean;
  /** Collect bursts for this many ms and update once. Default 50. */
  interval?: number;
}

/** Append a batch to a list, capped at `max`; returns a new array. */
export function appendCapped<T>(list: readonly T[], items: readonly T[], opts: ListOptions): T[] {
  const max = Math.max(1, opts.max ?? 100);
  const next = opts.newestFirst ? [...[...items].reverse(), ...list] : [...list, ...items];
  return opts.newestFirst ? next.slice(0, max) : next.slice(Math.max(0, next.length - max));
}
