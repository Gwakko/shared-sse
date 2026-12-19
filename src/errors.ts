export type SseErrorCode =
  /** Non-retryable HTTP status (4xx other than 401/403/408/425/429). */
  | 'http'
  /** 401/403, or the auth callback returned no token. */
  | 'auth'
  /** Response was not `text/event-stream`. */
  | 'content-type'
  /** fetch() rejected (offline, DNS, TLS, reset). */
  | 'network'
  /** No bytes within `heartbeatTimeout`. */
  | 'timeout'
  /** Malformed or oversized stream. */
  | 'protocol'
  /** Gave up after `reconnectMaxRetries`. */
  | 'retries-exhausted'
  /** URL rejected by the safety checks. */
  | 'insecure-url'
  /** A handler / parser failed on an event payload. */
  | 'parse'
  /** The instance was disposed while an operation (e.g. `waitFor`) was pending. */
  | 'closed';

export class SseError extends Error {
  constructor(
    readonly code: SseErrorCode,
    message: string,
    readonly status?: number,
    options?: { cause?: unknown },
  ) {
    super(message, options);
    this.name = 'SseError';
  }

  /** Structured-clone-safe form for BroadcastChannel. */
  toJSON(): SerializedSseError {
    return { code: this.code, message: this.message, status: this.status };
  }

  static from(value: unknown): SseError {
    if (value instanceof SseError) return value;
    const v = value as Partial<SerializedSseError> | undefined;
    if (v && typeof v === 'object' && typeof v.code === 'string') {
      return new SseError(v.code as SseErrorCode, String(v.message ?? v.code), v.status);
    }
    return new SseError('network', value instanceof Error ? value.message : String(value), undefined, { cause: value });
  }
}

export interface SerializedSseError {
  code: SseErrorCode;
  message: string;
  status?: number;
}
