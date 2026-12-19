import { vi } from 'vitest';

const enc = new TextEncoder();

export interface FakeStream {
  response: Response;
  push(text: string): void;
  pushBytes(bytes: Uint8Array): void;
  close(): void;
  error(e?: unknown): void;
  readonly cancelled: boolean;
}

export function sseResponse(init: { status?: number; headers?: Record<string, string> } = {}): FakeStream {
  let ctrl!: ReadableStreamDefaultController<Uint8Array>;
  let cancelled = false;
  const body = new ReadableStream<Uint8Array>({
    start(c) {
      ctrl = c;
    },
    cancel() {
      cancelled = true;
    },
  });
  const response = new Response(body, {
    status: init.status ?? 200,
    headers: { 'content-type': 'text/event-stream', ...init.headers },
  });
  return {
    response,
    push: (t) => {
      try {
        ctrl.enqueue(enc.encode(t));
      } catch {
        /* closed */
      }
    },
    pushBytes: (b) => ctrl.enqueue(b),
    close: () => {
      try {
        ctrl.close();
      } catch {
        /* already closed */
      }
    },
    error: (e = new Error('boom')) => {
      cancelled = true; // an errored/aborted body means the socket is torn down
      try {
        ctrl.error(e);
      } catch {
        /* already closed */
      }
    },
    get cancelled() {
      return cancelled;
    },
  };
}

export function statusResponse(status: number, headers: Record<string, string> = {}): Response {
  return new Response(null, { status, headers });
}

export type FetchStep = FakeStream | Response | Error;

/**
 * A scripted fetch: each call consumes the next step (the last one repeats).
 * Honours AbortSignal like the real thing.
 */
export function scriptedFetch(steps: FetchStep[]) {
  const calls: { url: string; headers: Headers; at: number }[] = [];
  let i = 0;
  const fn = vi.fn(async (url: string | URL | Request, init?: RequestInit) => {
    calls.push({ url: String(url), headers: new Headers(init?.headers), at: Date.now() });
    const step = steps[Math.min(i++, steps.length - 1)]!;
    if (init?.signal?.aborted) throw new DOMException('aborted', 'AbortError');
    if (step instanceof Error) throw step;
    const stream = 'response' in step ? step : null;
    const res = stream ? stream.response : (step as Response);
    init?.signal?.addEventListener('abort', () => stream?.error(new DOMException('aborted', 'AbortError')), { once: true });
    return res;
  });
  return { fn: fn as unknown as typeof fetch, calls, mock: fn };
}

export const tick = (ms = 0) => vi.advanceTimersByTimeAsync(ms);
