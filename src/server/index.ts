/**
 * Server side of the contract this library expects — for Node (`node:http`, Express, Fastify's raw
 * response, anything with a Node `req` / `res`). Zero dependencies.
 *
 * What it does: numbered events in a ring buffer, `Last-Event-ID` replay, a `resync` event when the
 * gap cannot be replayed (server restarted / buffer overflowed), `?topics=` filtering, keep-alive
 * comments, the `retry:` hint, proxy-safe headers, a connection cap with `Retry-After`, and eviction
 * of clients that cannot keep up. What it does NOT do: authentication, CORS, routing — do those
 * before calling `handle()`.
 *
 * @example
 * const hub = createSseHub();
 * http.createServer((req, res) => {
 *   if (req.url?.startsWith('/stream')) return isAuthorised(req) ? hub.handle(req, res) : deny(res);
 * });
 * hub.publish('order.created', { id: 1 });
 */

/** The parts of a Node `IncomingMessage` the hub uses. */
export interface HubRequest {
  headers: Record<string, string | string[] | undefined>;
  url?: string;
  socket?: { setNoDelay?(v: boolean): unknown; setKeepAlive?(v: boolean, ms?: number): unknown };
  on(event: 'close', fn: () => void): unknown;
}

/** The parts of a Node `ServerResponse` the hub uses. */
export interface HubResponse {
  writeHead(status: number, headers?: Record<string, string>): unknown;
  write(chunk: string): unknown;
  end(chunk?: string): unknown;
  destroy(): unknown;
  readonly writableNeedDrain?: boolean;
  readonly destroyed?: boolean;
}

export interface SseHubOptions {
  /** Events kept for `Last-Event-ID` replay. Default 1000. */
  bufferSize?: number;
  /** Keep-alive comment interval, ms. Default 15000 (keep it below any proxy idle timeout). */
  keepAliveMs?: number;
  /** `retry:` hint sent to clients, ms. Default 3000. */
  retryMs?: number;
  /** Concurrent streams; the next one gets 503 + `Retry-After: 5`. Default 1000. */
  maxClients?: number;
  /** Max names in `?topics=`. Default 100. */
  maxTopics?: number;
  /** Also accept the resume cursor from this query parameter when the `Last-Event-ID` header is absent (pairs with the client's `lastEventIdParam`). */
  lastEventIdParam?: string;
  /**
   * Keep the newest event of these names (or of every name, `true`) and send it to a stream with no
   * valid cursor (a fresh client, or after `resync`) — like MQTT retained messages. State-like feeds
   * (`price`, `presence`, `config`) then need no separate fetch or `snapshot`. Sent WITHOUT ids, so the
   * cursor is untouched; respects `topics` and `publish`'s `to`.
   */
  retain?: true | string[];
  /** A stream opened (after replay was queued). Exceptions are swallowed. */
  onConnect?: (info: { tag: unknown; resumed: boolean }) => void;
  /** A stream ended. `reason`: the client left, it was too slow (`slow`), or you ended it (`closed`). */
  onDisconnect?: (info: { tag: unknown; reason: 'client' | 'slow' | 'closed' }) => void;
}

/** Counters since the hub was created (see `hub.stats`). */
export interface HubStats {
  published: number;
  /** Streams currently open. */
  clients: number;
  /** Most streams open at once. */
  peakClients: number;
  /** Streams opened. */
  connections: number;
  /** Streams that came back with a valid `Last-Event-ID` and were replayed. */
  resumed: number;
  /** `resync` events sent (restart or gap). */
  resyncs: number;
  /** Streams dropped because they could not keep up. */
  slowDrops: number;
  /** Streams refused with 503 (client cap). */
  refused: number;
}

export interface HandleOptions {
  /** Use these topics instead of `?topics=` from the URL (`null` = everything). */
  topics?: Iterable<string> | null;
  /**
   * Who this stream belongs to (a user id, a tenant, a role…), matched against `publish(…, { to })`.
   * Set it from your authenticated session, never from the request.
   */
  tag?: unknown;
  /**
   * The current state, sent to a stream that has no valid cursor (a fresh client, or after `resync`)
   * so it does not have to fetch it separately. Sent WITHOUT ids: it does not move the client's cursor.
   * A function is called per stream. Respects the stream's topics.
   */
  snapshot?: Iterable<{ event: string; data?: unknown }> | (() => Iterable<{ event: string; data?: unknown }>);
}

export interface PublishOptions {
  /**
   * Deliver only to streams whose `tag` equals this value, is in this array, or satisfies this
   * predicate. Applies to live delivery AND to replay. Omit to send to everyone.
   */
  to?: unknown | unknown[] | ((tag: unknown) => boolean);
}

const EVENT_NAME = /^[A-Za-z0-9._:-]{1,64}$/; // never let clients (or data) inject raw text into `event:`
const LAST_ID = /^\d{1,15}$/;

interface Client {
  res: HubResponse;
  topics: Set<string> | null;
  tag: unknown;
  keepAlive: ReturnType<typeof setInterval> | null;
}

export interface SseHub<TEvents extends Record<string, unknown> = Record<string, unknown>> {
  /** Number the event, buffer it, send it to every matching stream. Returns the id. Throws on an invalid event name. */
  publish<K extends keyof TEvents & string>(event: K, data?: TEvents[K], options?: PublishOptions): number;
  /**
   * Answer a `GET` stream request. Replies 400 (bad topics) / 503 (busy) itself; returns `true` when
   * the stream was opened. Authenticate BEFORE calling this.
   */
  handle(req: HubRequest, res: HubResponse, options?: HandleOptions): boolean;
  /**
   * End the streams whose tag matches (same forms as `publish`'s `to`): call it on logout or when a
   * token is revoked. The clients reconnect, and your authentication refuses them. Returns how many were closed.
   */
  disconnect(match: PublishOptions['to']): number;
  /**
   * Web-standard flavour of `handle()`: take a `Request`, return a streaming `Response`. For anything that
   * speaks fetch — Bun, Deno, Cloudflare Workers (single isolate), Next.js / Remix route handlers, Hono.
   * Authenticate BEFORE calling this.
   * @example  export const GET = (request: Request) => hub.respond(request, { tag: userId });
   */
  respond(request: Request, options?: HandleOptions): Response;
  /** Open streams, optionally only those whose tag matches. */
  count(match?: PublishOptions['to']): number;
  /** Open streams. */
  readonly size: number;
  /** A snapshot of the counters. */
  readonly stats: HubStats;
  /** The id the next event will get. */
  readonly nextId: number;
  /** End every stream (clients reconnect and resume by id). Call on shutdown. */
  close(): void;
}

/** `to` option → predicate (or `undefined` = everyone). */
function audience(to: PublishOptions['to']): ((tag: unknown) => boolean) | undefined {
  if (to === undefined) return undefined;
  if (typeof to === 'function') {
    return (tag) => {
      try {
        return !!(to as (tag: unknown) => boolean)(tag);
      } catch {
        return false; // a throwing predicate must not break the publish: nobody gets it
      }
    };
  }
  if (Array.isArray(to)) return (tag) => to.includes(tag);
  return (tag) => tag === to;
}

/**
 * Pass the event map you also give the client (`SharedEventSource<Events>`) and `publish()` is checked
 * against it: `createSseHub<Events>()` → `hub.publish('price', { v: 1 })` must match `Events['price']`.
 */
export function createSseHub<TEvents extends Record<string, unknown> = Record<string, unknown>>(options: SseHubOptions = {}): SseHub<TEvents> {
  const bufferSize = Math.max(1, options.bufferSize ?? 1000);
  const keepAliveMs = options.keepAliveMs ?? 15_000;
  const retryMs = options.retryMs ?? 3000;
  const maxClients = options.maxClients ?? 1000;
  const maxTopics = options.maxTopics ?? 100;

  let nextId = 1;
  const log: { id: number; event: string; block: string; to?: (tag: unknown) => boolean }[] = [];
  const clients = new Set<Client>();
  const retainAll = options.retain === true;
  const retainNames = new Set(Array.isArray(options.retain) ? options.retain : []);
  const retained = new Map<string, { chunk: string; to?: (tag: unknown) => boolean }>();
  const stats = { published: 0, peakClients: 0, connections: 0, resumed: 0, resyncs: 0, slowDrops: 0, refused: 0 };
  const notify = <K extends 'onConnect' | 'onDisconnect'>(name: K, info: Parameters<NonNullable<SseHubOptions[K]>>[0]): void => {
    try {
      (options[name] as ((i: typeof info) => void) | undefined)?.(info);
    } catch {
      /* a throwing hook must not break the stream */
    }
  };

  const drop = (c: Client): void => {
    if (c.keepAlive) clearInterval(c.keepAlive);
    c.keepAlive = null;
    if (clients.delete(c)) {
      stats.slowDrops++;
      notify('onDisconnect', { tag: c.tag, reason: 'slow' });
    }
    c.res.destroy();
  };
  const send = (c: Client, chunk: string): void => {
    // Backpressure: a client that cannot keep up is dropped (it reconnects and resumes by id)
    // instead of buffering without bound in this process.
    if (c.res.destroyed || c.res.writableNeedDrain) return drop(c);
    c.res.write(chunk);
  };
  const reject = (res: HubResponse, status: number, body: unknown, headers: Record<string, string> = {}): false => {
    res.writeHead(status, { 'Content-Type': 'application/json', ...headers });
    res.end(JSON.stringify(body));
    return false;
  };

  function parseTopics(url: string | undefined): Set<string> | null | undefined {
    const q = url?.indexOf('?') ?? -1;
    if (!url || q < 0) return null;
    const params = new URLSearchParams(url.slice(q + 1));
    if (!params.has('topics')) return null; // absent = everything
    const raw = params.get('topics')!;
    const names = raw === '' ? [] : raw.split(','); // present but empty = nothing
    if (names.length > maxTopics || !names.every((n) => EVENT_NAME.test(n))) return undefined;
    return new Set(names);
  }

  return {
    publish(event: string, data: unknown = null, pub: PublishOptions = {}) {
      if (!EVENT_NAME.test(event)) throw new Error(`Invalid event name: ${event}`);
      stats.published++;
      const id = nextId++;
      // JSON.stringify never emits a raw newline, so `data:` cannot be split or injected into.
      const block = `id: ${id}\nevent: ${event}\ndata: ${JSON.stringify(data) ?? 'null'}\n\n`;
      const to = audience(pub.to);
      log.push({ id, event, block, to });
      if (retainAll || retainNames.has(event)) {
        retained.delete(event); // keep Map order = recency
        retained.set(event, { chunk: `event: ${event}\ndata: ${JSON.stringify(data) ?? 'null'}\n\n`, to });
      }
      if (log.length > bufferSize) log.shift();
      for (const c of [...clients]) if ((!c.topics || c.topics.has(event)) && (!to || to(c.tag))) send(c, block);
      return id;
    },

    handle(req, res, opts = {}) {
      const topics = opts.topics === undefined ? parseTopics(req.url) : opts.topics === null ? null : new Set(opts.topics);
      if (topics === undefined) return reject(res, 400, { error: 'invalid topics' });
      if (clients.size >= maxClients) stats.refused++;
      if (clients.size >= maxClients) return reject(res, 503, { error: 'busy' }, { 'Retry-After': '5' });

      res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache, no-transform', // no-transform: stop proxies re-encoding / buffering
        'X-Accel-Buffering': 'no', // nginx: do not buffer
        // No "Connection: keep-alive": implicit on HTTP/1.1, forbidden on HTTP/2.
      });
      req.socket?.setNoDelay?.(true);
      req.socket?.setKeepAlive?.(true, 30_000);
      const client: Client = { res, topics, tag: opts.tag, keepAlive: null };
      res.write(`retry: ${retryMs}\n\n`);

      const sendSnapshot = (): void => {
        for (const [event, r] of retained) {
          if ((topics && !topics.has(event)) || (r.to && !r.to(client.tag))) continue;
          res.write(r.chunk);
        }
        const snap = typeof opts.snapshot === 'function' ? opts.snapshot() : opts.snapshot;
        if (!snap) return;
        for (const s of snap) {
          if (!EVENT_NAME.test(s.event) || (topics && !topics.has(s.event))) continue;
          res.write(`event: ${s.event}\ndata: ${JSON.stringify(s.data ?? null)}\n\n`);
        }
      };

      // Replay. Single-threaded: snapshot + subscribe below is atomic, nothing slips between them.
      const fromQuery = options.lastEventIdParam && req.url ? new URLSearchParams(req.url.slice(req.url.indexOf('?') + 1)).get(options.lastEventIdParam) : null;
      const raw = req.headers['last-event-id'] ?? (req.url?.includes('?') ? fromQuery : null) ?? undefined;
      const last = typeof raw === 'string' && LAST_ID.test(raw) ? Number(raw) : null; // garbage = fresh client
      let replayed = false;
      if (last !== null) {
        const oldest = log.length ? log[0]!.id : nextId;
        if (last >= nextId || last < oldest - 1) {
          // Restarted (ids reset) or older than the buffer: no faithful replay is possible.
          stats.resyncs++;
          res.write(`event: resync\ndata: {"reason":"${last >= nextId ? 'restart' : 'gap'}"}\n\n`);
          sendSnapshot();
        } else {
          stats.resumed++;
          replayed = true;
          for (const e of log) if (e.id > last && (!topics || topics.has(e.event)) && (!e.to || e.to(client.tag))) res.write(e.block);
        }
      }

      if (last === null) sendSnapshot();
      client.keepAlive = setInterval(() => send(client, ': keep-alive\n\n'), keepAliveMs);
      clients.add(client);
      stats.connections++;
      stats.peakClients = Math.max(stats.peakClients, clients.size);
      req.on('close', () => {
        if (client.keepAlive) clearInterval(client.keepAlive);
        if (clients.delete(client)) notify('onDisconnect', { tag: client.tag, reason: 'client' });
      });
      notify('onConnect', { tag: client.tag, resumed: replayed });
      return true;
    },

    respond(request, opts = {}) {
      const enc = new TextEncoder();
      const closers: (() => void)[] = [];
      let ctl!: ReadableStreamDefaultController<Uint8Array>;
      let closed = false;
      const finish = (): void => {
        if (closed) return;
        closed = true;
        for (const fn of closers) fn();
      };
      const body = new ReadableStream<Uint8Array>(
        {
          start(c) {
            ctl = c;
          },
          cancel: finish, // the client went away
        },
        new ByteLengthQueuingStrategy({ highWaterMark: 1 << 20 }),
      );
      let status = 200;
      let headers: Record<string, string> = {};
      const stop = (how: 'end' | 'destroy'): void => {
        if (closed && how === 'end') return;
        finish();
        try {
          if (how === 'end') ctl.close();
          else ctl.error(new Error('slow consumer'));
        } catch {
          /* already closed */
        }
      };
      const res: HubResponse = {
        writeHead(s, h) {
          status = s;
          headers = h ?? {};
        },
        write(chunk) {
          if (!closed) ctl.enqueue(enc.encode(chunk));
        },
        end(chunk) {
          if (chunk && !closed) ctl.enqueue(enc.encode(chunk));
          stop('end');
        },
        destroy() {
          stop('destroy');
        },
        get writableNeedDrain() {
          return (ctl.desiredSize ?? 1) <= 0;
        },
        get destroyed() {
          return closed;
        },
      };
      const u = new URL(request.url);
      const req: HubRequest = {
        headers: { 'last-event-id': request.headers.get('last-event-id') ?? undefined },
        url: u.pathname + u.search,
        on(_event, fn) {
          closers.push(fn);
        },
      };
      if (request.signal.aborted) finish();
      else request.signal.addEventListener('abort', finish, { once: true });
      this.handle(req, res, opts);
      return new Response(body, { status, headers });
    },

    disconnect(match) {
      const m = audience(match);
      if (!m) return 0;
      let n = 0;
      for (const c of [...clients]) {
        if (!m(c.tag)) continue;
        if (c.keepAlive) clearInterval(c.keepAlive);
        c.keepAlive = null;
        clients.delete(c);
        c.res.end();
        notify('onDisconnect', { tag: c.tag, reason: 'closed' });
        n++;
      }
      return n;
    },
    count(match) {
      const m = audience(match);
      if (!m) return clients.size;
      let n = 0;
      for (const c of clients) if (m(c.tag)) n++;
      return n;
    },

    get stats() {
      return { ...stats, clients: clients.size };
    },
    get size() {
      return clients.size;
    },
    get nextId() {
      return nextId;
    },
    close() {
      for (const c of [...clients]) {
        if (c.keepAlive) clearInterval(c.keepAlive);
        c.keepAlive = null;
        clients.delete(c);
        c.res.end();
        notify('onDisconnect', { tag: c.tag, reason: 'closed' });
      }
    },
  };
}
