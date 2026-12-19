/** Counters kept by every tab (what THIS tab saw; each tab has its own). */
export type MetricName =
  | 'connects' //     state became `connected`
  | 'disconnects' //  left `connected`
  | 'reconnects' //   entered `reconnecting`
  | 'failures' //     entered `failed` (gave up)
  | 'errors' //       errors reported by the stream
  | 'events' //       events delivered to handlers
  | 'duplicates' //   events dropped by id de-duplication
  | 'resyncs' //      `resync` events (server ids restarted)
  | 'leaderTerms' //  times this tab became leader
  | 'streamDrops' // items dropped from a full `stream()` queue
  | 'rejected' //    events refused by your `validate()`
  | 'gaps'; //       numeric ids that skipped ahead (`onGap`)

export interface MetricsSnapshot {
  counters: Record<MetricName, number>;
  /** Leader receipt → this tab's handlers (BroadcastChannel hop), in ms. Undefined until sampled. */
  fanoutLatencyMs: { samples: number; last?: number; avg?: number; max?: number };
}

/** Passed to `onMetric`: a counter incremented by 1, or one latency sample. */
export interface MetricEvent {
  name: MetricName | 'fanoutLatencyMs';
  value: number;
  at: number;
}

const NAMES: MetricName[] = ['connects', 'disconnects', 'reconnects', 'failures', 'errors', 'events', 'duplicates', 'resyncs', 'leaderTerms', 'streamDrops', 'rejected', 'gaps'];

export class Metrics {
  private counters = Object.fromEntries(NAMES.map((n) => [n, 0])) as Record<MetricName, number>;
  private samples = 0;
  private sum = 0;
  private last: number | undefined;
  private max: number | undefined;

  constructor(private readonly sink?: (e: MetricEvent) => void) {}

  inc(name: MetricName): void {
    this.counters[name]++;
    this.emit({ name, value: 1, at: Date.now() });
  }

  latency(ms: number): void {
    if (!Number.isFinite(ms)) return;
    ms = Math.max(0, ms);
    this.samples++;
    this.sum += ms;
    this.last = ms;
    this.max = this.max === undefined ? ms : Math.max(this.max, ms);
    this.emit({ name: 'fanoutLatencyMs', value: ms, at: Date.now() });
  }

  snapshot(): MetricsSnapshot {
    return {
      counters: { ...this.counters },
      fanoutLatencyMs: { samples: this.samples, last: this.last, avg: this.samples ? this.sum / this.samples : undefined, max: this.max },
    };
  }

  private emit(e: MetricEvent): void {
    if (!this.sink) return;
    try {
      this.sink(e);
    } catch (err) {
      queueMicrotask(() => {
        throw err; // a faulty metrics sink must never affect the stream
      });
    }
  }
}
