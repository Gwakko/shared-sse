# Shared SSE

Share **one** Server-Sent Events connection across all browser tabs, with a hardened transport that fixes the well-known `EventSource` problems. Sibling of [`@gwakko/shared-websocket`](https://www.npmjs.com/package/@gwakko/shared-websocket): same leader election + BroadcastChannel fan-out, same React/Vue adapters. Zero runtime dependencies.

```
Tab 1 (Leader)         Tab 2 (Follower)      Tab 3 (Follower)
┌─────────────┐        ┌──────────┐          ┌──────────┐
│ fetch stream│        │          │          │          │
│  ↕ server   │        │          │          │          │
└──────┬──────┘        └────┬─────┘          └────┬─────┘
       └──────── BroadcastChannel ─────────────────┘
```

The leader owns the stream. If it closes or dies, another tab takes over and **resumes from the shared `Last-Event-ID`**; replayed events are de-duplicated by id.

## Contents

- [Install](#install)
- [Quick start](#quick-start)
- [API](#api)
- [Drop-in for `EventSource`](#drop-in-for-eventsource)
- [Svelte](#svelte)
- [Angular](#angular)
- [Options](#options)
- [What is fixed vs. native `EventSource`](#what-is-fixed-vs-native-eventsource)
- [Storage providers (injectable persistence)](#storage-providers-injectable-persistence)
- [Reference servers](#reference-servers)
  - [Node.js server](#nodejs-server)
  - [Go server](#go-server)
  - [PHP server](#php-server)
  - [Two-tab demo and contract test](#two-tab-demo-and-contract-test)
- [Server helper (Node)](#server-helper-node)
- [Server helper (Go)](#server-helper-go)
- [Server checklist](#server-checklist)
- [Metrics](#metrics)
- [Leader election: Web Locks vs BroadcastChannel](#leader-election-web-locks-vs-broadcastchannel)
- [Topics (server-side filtering)](#topics-server-side-filtering)
- [Validating payloads](#validating-payloads)
- [History for late joiners](#history-for-late-joiners)
- [Proactive token refresh](#proactive-token-refresh)
- [SharedWorker transport](#sharedworker-transport)
- [Pausing in the background](#pausing-in-the-background)
- [Notes & limits](#notes--limits)
  - [Server restarts that reuse ids](#server-restarts-that-reuse-ids)
  - [Reserved event names](#reserved-event-names)
- [Development](#development)
- [Ideas for further hardening (not implemented)](#ideas-for-further-hardening-not-implemented)












## Install

```bash
npm install @gwakko/shared-sse
```

## Quick start

```ts
import { SharedEventSource } from '@gwakko/shared-sse';

type Events = { 'order.created': { id: string }; price: number };

const sse = new SharedEventSource<Events>('/api/stream', {
  auth: ({ refresh }) => getToken({ forceRefresh: refresh }), // → Authorization header, never the URL
});

sse.on('order.created', (o, meta) => render(o.id, meta.id));
sse.onConnect(() => ui.online());
sse.onReconnectFailed(() => ui.showRetry(() => sse.reconnect()));
await sse.connect();

for await (const p of sse.stream('price', signal)) chart.add(p);
```

React: `SharedEventSourceProvider`, `useSseEvent`, `useSseList`, `useSseStale`, `useSseTabCount`, `useSseStatus`, `useSseLifecycle`, `useSseAuth` from `@gwakko/shared-sse/react`.
Vue: `app.use(createSharedEventSource(url))`, then `useSseEvent`, `useSseList`, `useSseStale`, `useSseTabCount`, `useSseStatus`, `useSseAuth` from `@gwakko/shared-sse/vue`.
**Lists:** `useSseList(event, { max = 100, newestFirst = false, interval = 50 })` (React/Vue) and `sseList(...)` (Angular signal, Svelte store) give the events of one name as a capped array (feed, notifications, log), updated once per burst via `onBatch`. **Stale:** `useSseStale(event, after)` / `sseStale(event, after)` is `true` while the event has been quiet for `after` ms (via `onStale`). **Tab count:** `useSseTabCount()` / `sseTabCount()` follow `tabCount` (needs `presence: true`).

Svelte: `setSharedEventSource(url, options)`, then `sseEvent`, `sseList`, `sseStale`, `sseTabCount`, `sseStatus`, `sseAuth` stores from `@gwakko/shared-sse/svelte` ([details](#svelte)).
Angular: `provideSharedEventSource(url, options)`, then `sseEvent`, `sseList`, `sseStale`, `sseTabCount`, `sseStatus`, `sseAuth`, `sse$` from `@gwakko/shared-sse/angular` ([details](#angular)).

## API

```ts
const sse = new SharedEventSource<Events>(url, options);
```

| Member | |
|---|---|
| `await connect()` | join the tab group and take part in the election. Idempotent |
| `on(event, fn, { signal? })` / `once` / `off` / `onAny(fn)` | typed event subscriptions (`{ signal }` unsubscribes when an `AbortSignal` aborts; `{ throttle: ms }` on `on` / `onAny` delivers the first event at once and then only the newest of each window, for feeds that outpace the UI); `fn(data, meta)` with `meta = { event, id, lastEventId }`. `on`/`once`/`onAny` return an unsubscribe function |
| `onBatch(event, fn, { interval?, maxSize?, signal? })` | handle bursts in one call: events are collected and delivered as `[{ data, meta }, …]` every `interval` ms (100) or at `maxSize` (100); the rest is flushed on unsubscribe or dispose. One render per burst instead of one per event |
| `onStale(event, { after, signal? }, fn)` | `fn(true)` once no such event arrived for `after` ms, `fn(false)` when one arrives again; the clock starts at subscription (or the newest `latest()` event). For "data is stale" banners |
| `latest(event)` | the newest `{ data, meta }` seen by this tab for that event name (or `undefined`): a synchronous "current value" for state-like events, e.g. `sse.latest('price')?.data`. Includes replayed history; at most 200 names are kept |
| `tabCount` / `onTabsChange(fn)` | how many tabs share the connection, this one included (needs `presence: true` on the tabs; `1` otherwise). Tabs announce themselves every 5 s and when they leave; one that crashed drops out after ~16 s |
| `pause()` / `resume()` / `paused` | (also on the adapters' status helpers) hold the shared stream in every tab (state `paused`) until `resume()` from any tab; survives leader changes and tabs that open later, reopens from `Last-Event-ID`. An explicit `reconnect()` does not break the hold |
| `whenConnected({ timeout?, signal? })` | promise that resolves once the stream is open (immediately if it already is): `await sse.whenConnected({ timeout: 5000 })`. Rejects with `timeout`, the abort reason, `closed` (disposed or stopped on purpose) or the connection error when the state becomes `failed` |
| `waitFor(event, { filter?, timeout?, signal? })` | promise of the next matching event: `await sse.waitFor('order.confirmed', { filter: (o) => o.id === id, timeout: 5000 })`. Rejects with `SseError` `timeout` / `closed` (disposed) or the abort reason; with `autoTopics` the topic is subscribed only while waiting |
| `stream(event, signal?)` | async iterator over an event; bounded queue, ends on `signal` abort or `dispose` |
| `onConnect` · `onDisconnect` · `onReconnecting` · `onReconnectFailed(err?)` · `onError(err)` · `onStateChange(state)` | lifecycle hooks, fired in **every** tab |
| `onLeaderChange(isLeader)` · `onActive` · `onInactive` · `onAuthChange(authenticated)` | role / activity / auth hooks |
| `subscribe(...names)` / `unsubscribe(...names)` · `topics` | server-side filtering by event name, see [Topics](#topics-server-side-filtering) |
| `reconnect()` | retry now and reset the retry budget; safe from any tab |
| `authenticate(token)` / `deauthenticate()` | change credentials at runtime across all tabs; logout closes the stream |
| `sync(key, value)` · `getSync(key)` · `onSync(key, fn)` | tiny cross-tab key/value state, no server round-trip |
| `disconnect()` / `[Symbol.dispose]()` | leave the group; a leader hands over to another tab |
| `state` · `connected` · `tabRole` · `lastEventId` · `isActive` · `isAuthenticated` | read-only status |
| `reconnectInfo` | while `reconnecting`: `{ attempt, delayMs, nextAttemptAt }` (epoch ms) in **every** tab — render "retrying in 5 s…" with a timer; `undefined` otherwise. Also in `debugInfo().reconnect` |
| `metrics` | snapshot of this tab's counters and fan-out latency, see [Metrics](#metrics) |
| `debugInfo()` | one-call diagnostic snapshot (url without query, state, role, transport, cursor, topics, history sizes, metrics) — never contains tokens |

**States** (`state`, `onStateChange`): `idle` → `connecting` → `connected`; `reconnecting` (backing off), `offline` (browser offline, retries paused), `paused` (every tab hidden, see [Pausing](#pausing-in-the-background)), `failed` (gave up — call `reconnect()`), `closed` (disconnected or logged out).

Errors are `SseError` with `code` (`http`, `auth`, `content-type`, `network`, `timeout`, `protocol`, `parse`, `retries-exhausted`, `closed`, …) and, for HTTP failures, `status`.

## Drop-in for `EventSource`

`EventSourceCompat` has the native `EventSource` API (`onopen` / `onmessage` / `onerror`, `addEventListener`, `readyState`, `CONNECTING` / `OPEN` / `CLOSED`, `close()`, `withCredentials`) on top of the shared connection, so existing code migrates by changing one word:

```ts
import { EventSourceCompat } from '@gwakko/shared-sse';

const es = new EventSourceCompat('/stream', { auth: () => token });   // was: new EventSource('/stream')
es.onmessage = (e) => console.log(e.data);
es.addEventListener('order.created', (e) => render(JSON.parse(e.data))); // named events need no up-front registration
```

What differs from native, on purpose: the second argument also takes every `SharedEventSource` option (`auth`, `headers`, `storage`, `topics`, …); `data` stays the raw string like native (`parse: 'text'`); `readyState` is `CONNECTING` while it backs off and `CLOSED` when the retry budget is spent (native retries forever); `es.source` is the underlying `SharedEventSource` for `pause()`, `metrics` and the rest.

## Svelte

Stores for Svelte 4 and 5 (`svelte` is an optional peer dependency):

```svelte
<!-- +layout.svelte (root) -->
<script>
  import { setSharedEventSource } from '@gwakko/shared-sse/svelte';
  setSharedEventSource('/api/stream', { auth: () => token, autoTopics: true });
</script>

<!-- any descendant -->
<script>
  import { sseEvent, sseStatus, sseAuth, getSharedEventSource } from '@gwakko/shared-sse/svelte';
  const order = sseEvent('order.created');   // store of the latest value
  const status = sseStatus();                // { state, tabRole }
  const sse = getSharedEventSource();        // the full API
</script>

<p>{$status.state} — last order: {$order?.id}</p>
```

- `setSharedEventSource` creates and connects the instance and **disposes it when that component is destroyed**.
- `sseEvent` is lazy: the handler exists only while the store has subscribers, so with `autoTopics` a topic is requested exactly while something displays it.
- Outside component initialisation (modules, tests) pass the instance explicitly: `sseEvent('x', sse)`.

## Angular

Signals and RxJS on top of one shared instance (Angular ≥ 17; `@angular/core` and `rxjs` are optional peer dependencies):

```ts
// app.config.ts
import { provideSharedEventSource } from '@gwakko/shared-sse/angular';

export const appConfig = {
  providers: [provideSharedEventSource('/api/stream', { auth: () => inject(Auth).token(), autoTopics: true })],
};

// component
import { injectSharedEventSource, sseEvent, sseStatus, sseAuth, sse$ } from '@gwakko/shared-sse/angular';

export class OrdersComponent {
  order = sseEvent<Order>('order.created');   // Signal<Order | undefined>
  status = sseStatus();                       // { state, tabRole: Signal, reconnect() }
  auth = sseAuth();                           // { authenticated: Signal, authenticate(), deauthenticate() }
  orders$ = sse$<Order>('order.created');     // Observable<{ data, meta }>
  sse = injectSharedEventSource<Events>();    // the full API
}
```

- The instance is created on first injection, connected immediately and **disposed when the injector is destroyed**.
- `sseEvent`, `sseStatus` and `sseAuth` must run in an injection context and clean up with the component (`DestroyRef`). `sse$()` unsubscribes with the subscription.
- Signals are read-only; with `autoTopics` each `sseEvent` / `sse$` subscribes its topic for as long as it lives.

## Options

| Option | Default | |
|---|---|---|
| `auth(ctx)` / `authScheme` | – / `Bearer` | token provider; `ctx.refresh` is `true` after a 401/403 |
| `autoTopics` | `false` | derive topics from `on()` / `once()` / `stream()` handlers, see [Topics](#topics-server-side-filtering) |
| `topics` / `topicsParam` | – / `topics` | ask the server for only these event names, see [Topics](#topics-server-side-filtering) |
| `tokenRefresh` | – | refresh the token **before** it expires, see [Proactive token refresh](#proactive-token-refresh) |
| `headers` | – | static or `({refresh}) => HeadersInit` |
| `credentials` | `same-origin` | `include` for cross-origin cookies needs `allowInsecure` |
| `reconnectBaseDelay` / `reconnectMaxDelay` | 1000 / 30000 | |
| `reconnectMaxRetries` | 10 | `Infinity` = never give up |
| `minUptime` | 5000 | uptime that counts as healthy |
| `heartbeatTimeout` | 60000 | 0 = off; **make the server send `:` keep-alives** |
| `maxEventSize` | 1 MiB | |
| `history` | `0` | keep the last N events per event name and replay them to tabs that open later, see [History for late joiners](#history-for-late-joiners) |
| `validate` | – | `(event, data) => boolean` guard run in every tab; `false` / throw rejects the event, see [Validating payloads](#validating-payloads) |
| `parse` | `auto` | `auto` / `json` / `text` / `(data, event) => value` |
| `dedupeWindow` | 256 | recent ids kept; 0 = off |
| `resyncEvent` | `'resync'` | server event meaning "my ids restarted": resets the dedupe window and resume cursor (`false` = off) |
| `worker` | – | run the connection in a SharedWorker, see [SharedWorker transport](#sharedworker-transport) |
| `workerSilenceMs` | `35000` | with `worker` as a URL: re-create a worker that sent nothing for this long (Safari ends it with its creating tab) |
| `lastEventId` | – | seed the resume cursor (e.g. one you stored yourself) |
| `election` | `auto` | `auto` = Web Locks if available, else BroadcastChannel · `locks` · `broadcast` |
| `pauseWhenHidden` | off | ms all tabs must stay hidden before the stream is closed (try 30 000 – 300 000) |
| `pageVisibility` | `document` | `{ hidden, onChange(fn) }` override for Electron / tests |
| `storage` / `persist` | none | injectable persistence, see [Storage providers](#storage-providers-injectable-persistence) |
| `maxStreamAge` | `0` (off) | ms: reopen the stream on purpose after this long (±10 %), from `Last-Event-ID`, with no backoff and without counting as a failure — for load balancers / proxies that cut long streams anyway, or to rebalance onto new instances |
| `server` | `false` | the Vue / Angular / Svelte adapters do not connect during server-side rendering (no `window`): a page render must not open a stream. `true` connects anyway (a Node process using an adapter as a plain client). React is lazy (client only) already |
| `initial` | – | `{ [event]: data }` seeds `latest()` (and so the adapters' hooks / stores) with what you already have, e.g. state rendered on the server, so the first client render matches it. Handlers are not called; the first real event replaces it (`meta.initial` marks the seed) |
| `lastEventIdParam` | – | also send the resume cursor as a query parameter with this name (`?lastEventId=42`), for proxies / WAFs that strip the `Last-Event-ID` header. The server must read it: the Node and Go hubs do with `lastEventIdParam` / `LastEventIDParam`, and the PHP/Node/Go examples with the `LAST_EVENT_ID_PARAM` env var (the header wins when both are present) |
| `onGap` | – | `({ expected, got, missed, event }) => void` — called when numeric ids skip ahead (events were lost: buffer overflow, a dropping proxy); refetch your state there. Off while `topics` filter the ids (they skip ids on purpose). Counted in `metrics.counters.gaps` |
| `presence` | `false` | count the tabs sharing the connection (`tabCount`, `onTabsChange`); a tiny BroadcastChannel beat every 5 s, nothing when off |
| `fetch` / `locks` | globals | inject for tests, polyfills, native runtimes |
| `method` / `body` | GET | POST streams (e.g. LLM APIs) work too |
| `reconnect` | `true` | `false` = one attempt, no automatic retries |
| `allowInsecure` | `false` | allow `http:` to non-loopback hosts from an `https:` page, and cross-origin URLs with `credentials: 'include'` |
| `channelName` | derived from the URL | override the BroadcastChannel / lock name (tabs with the same name share one stream) |
| `streamBuffer` | 1000 | max un-consumed items buffered per `stream()` (oldest dropped) |
| `electionTimeout` / `leaderHeartbeat` / `leaderTimeout` / `leaderPingTimeout` | 200 / 2000 / 5000 / 1500 ms | BroadcastChannel election tuning (ignored with Web Locks, except the ping timeout) |
| `recoverOnActivate` | `true` | re-verify the leader when a tab becomes visible |
| `debug` / `logger` | off | verbose logging / your own `{ debug, warn, error }` |
| `onMetric` | – | push hook for every counter increment / latency sample, see [Metrics](#metrics) |

## What is fixed vs. native `EventSource`

| Problem with `EventSource` | Here |
|---|---|
| **Cannot send headers** → tokens go in the URL (access logs, history, `Referer`, proxies) | `fetch` transport; `Authorization` header. URLs with `user:pass@` are rejected |
| **Reconnects forever**, fixed delay, no backoff/jitter → hammers a down server, thundering herd | Exponential backoff + jitter, `reconnectMaxRetries` (default 10) → `failed` + `onReconnectFailed`, manual `reconnect()` |
| **Tight loop** when a server accepts then closes at once (backoff would reset on every `open`) | Backoff resets only after `minUptime` (5 s) of a healthy stream |
| **Inconsistent / silent failure** on non-200 or wrong content-type; no status code | Explicit policy: `204` stop, `401/403` refresh token once then fail, `408/425/429/5xx` retry (honours `Retry-After`), other `4xx` fatal, wrong `Content-Type` fatal. Errors carry `code` + `status` |
| **Dead connections never detected** (proxy drop, laptop sleep, Wi-Fi switch) | Idle watchdog (`heartbeatTimeout`, default 60 s; `:` keep-alives count) |
| **Ignores `navigator.onLine`** → retries burn while offline | `offline` state, paused retries, instant resume on `online`; a `failed` stream revives on `online` |
| `retry:` honoured blindly (`retry: 99999999999` = stuck for years; `retry: 0` = flood) | Clamped to 100 ms … `reconnectMaxDelay` |
| **6-connections-per-origin limit** (HTTP/1.1) exhausted by many tabs | One connection per origin/endpoint |
| `Last-Event-ID` lost when the tab/leader changes → gaps or duplicates | Group-wide `lastEventId`, seeded into the new leader; duplicate ids dropped |
| Duplicate connections from racing `connect()` / `reconnect()` | Single generation-guarded loop; stale callbacks ignored |
| Open stream blocks **bfcache**, `beforeunload` unreliable | Leader abdicates on `pagehide`; re-elects on `pageshow` |
| **Prototype pollution** via `JSON.parse` of server data | `__proto__` / `constructor` / `prototype` keys stripped |
| **Unbounded buffering** (huge line/event, slow `stream()` consumer) | `maxEventSize` (fatal `protocol` error, not a retry loop); bounded `stream()` queue |
| Mixed content / `javascript:` / `data:` / `file:` URLs, credentials sent cross-origin | Rejected at construction unless `allowInsecure` |
| A throwing handler breaks the others | Handlers isolated; errors re-thrown async |
| Leader election by heartbeat timers, which browsers **throttle in background tabs** (false "leader dead", 5 s failover gap, split-brain) | **Web Locks** election (default where available): the browser releases the lock the instant a tab dies, next tab leads immediately, never two leaders |
| Hidden tabs keep a stream (and a server connection) open all day | `pauseWhenHidden`: stream closed when **every** tab is hidden, reopened from `Last-Event-ID` when any becomes visible |
| Zombie leader / **election stampede on a down server** | A *retrying* leader still answers health pings, so followers don't take over and re-hammer the server |

## Storage providers (injectable persistence)

The library never touches `sessionStorage` / `localStorage` / `document.cookie` itself. Persistence goes
through a `StorageProvider` you inject, exactly like `fetch`, `locks` and `pageVisibility`:

```ts
import { SharedEventSource, webStorage, cookieStorage, prefixedStorage } from '@gwakko/shared-sse';

new SharedEventSource('/api/stream', {
  storage: webStorage('session'),            // or webStorage('local') / cookieStorage() / your own
  persist: { scope: user.id },               // optional: keep users' cursors apart
});
```

```ts
interface StorageProvider {                  // sync OR async — IndexedDB, native bridge, encrypted store…
  get(key: string): string | null | undefined | Promise<string | null | undefined>;
  set(key: string, value: string): void | Promise<void>;
  remove(key: string): void | Promise<void>;
}
```

| Provider | Notes |
|---|---|
| `webStorage('session')` | per tab, cleared on close — the right default for a resume cursor (every tab receives every event, so each keeps its own up to date) |
| `webStorage('local')` | shared by all tabs, survives restarts |
| `cookieStorage({ maxAge, sameSite, secure, … })` | sent on **every** request, readable by scripts (no `HttpOnly` from JS), values > ~3.5 KB are skipped |
| `memoryStorage()` / `noopStorage()` | tests / SSR / explicitly off |
| `prefixedStorage(p, 'app:')` | namespacing wrapper |

All built-ins degrade to memory when the browser blocks storage (sandboxed iframes, Safari private mode, quota).

**What is stored** (`persist` options):

| | default | |
|---|---|---|
| `lastEventId` | on | when the page that becomes **leader** after a reload (a lone tab, or the whole group reloading) resumes from the last id instead of starting blind. A reloaded *follower* joins a live stream and only sees new events — the group already shares the cursor between tabs while it lives. Writes are debounced (`interval`, 1 s) and flushed on `pagehide` / when the tab is hidden |
| `maxAge` | 5 min | older cursors are ignored — servers keep a bounded replay buffer |
| `scope` | – | e.g. the user id: another login can't resume someone else's cursor. Hashed in the key |
| `token` | **off** | persists the token given to `authenticate()`. Anything in storage is readable by every script on the page; prefer the `auth()` callback reading the session from where you already keep it |
| `paused` | **off** | keeps a `pause()` across reloads: the page comes back on hold until `resume()` (a group that is already live in another tab wins) |

Safety properties: stored values are treated as **untrusted** (versioned record, length/control-character
checks → a tampered `1\r\nX-Evil: 1` cursor cannot inject a header; bad records are deleted); a slow async
provider delays `connect()` by at most 1 s; a throwing/rejecting provider never affects the stream;
`deauthenticate()` wipes the cursor and token (logout must not resume as the next user); a live cursor from
the group always beats a stored one.

> Tokens are not tied to storage at all by default: `auth: () => readCookieOrAnything()` already lets you source
> them from cookies or any service. Providers are for *persisting state*, `auth()` is for *obtaining credentials*.

## Reference servers

Three dependency-free servers (plus a fourth variant that uses the [server helper](#server-helper-node)) in [`examples/`](examples/README.md) implement the same contract (Bearer auth, ids, `Last-Event-ID` replay, `resync`, keep-alives, `retry:`, CORS, `POST /publish`), so the client works against any of them. Full contract, environment variables and production notes: [`examples/README.md`](examples/README.md).

### Node.js server

```bash
node examples/node/server.mjs          # :3000, Node ≥ 18, stdlib only
node examples/node-hub/server.mjs      # :3003, same contract on top of @gwakko/shared-sse/server (needs `npm run build`)
```

### Go server

```bash
cd examples/go && go run .             # :3001, Go ≥ 1.22, stdlib only
```

### PHP server

```bash
PHP_CLI_SERVER_WORKERS=8 php -S 127.0.0.1:3002 examples/php/index.php   # :3002, PHP ≥ 8.1, pdo_sqlite
php examples/php/ticker.php            # optional demo `tick` events
```

### Two-tab demo and contract test

```bash
npm run build
ALLOWED_ORIGIN=http://localhost:8080 node examples/node/server.mjs &    # any of the three servers
python3 -m http.server 8080 &
open http://localhost:8080/examples/client/                             # open in 2+ tabs, Connect in each
curl localhost:3000/health                                              # {"ok":true,"clients":1} — ONE connection

BUFFER_SIZE=20 ORIGIN=http://localhost:8080 node examples/smoke.mjs http://127.0.0.1:3000   # contract test
```

Writing a server in another language? Make `examples/smoke.mjs` pass against it.

## Server helper (Node)

`@gwakko/shared-sse/server` is the server half of the contract as a zero-dependency library (the [Node reference server](#nodejs-server) is the same logic as a standalone script). It works with `node:http` and anything exposing a Node `req` / `res` (Express, Fastify's raw response, …), and with fetch-style runtimes through `respond()`.

```ts
import { createServer } from 'node:http';
import { createSseHub } from '@gwakko/shared-sse/server';

const hub = createSseHub({ bufferSize: 1000, keepAliveMs: 15_000, maxClients: 1000 });

createServer((req, res) => {
  if (req.url?.startsWith('/stream')) {
    if (!isAuthorised(req)) return void res.writeHead(401, { 'WWW-Authenticate': 'Bearer' }).end();
    return void hub.handle(req, res);          // opens the stream, replays from Last-Event-ID
  }
  // ...
}).listen(3000);

hub.publish('order.created', { id: 1 });       // → id 1, to every matching stream
process.on('SIGTERM', () => hub.close());      // clients reconnect and resume by id
```

It numbers events, keeps a ring buffer, replays after `Last-Event-ID`, sends `resync` when the gap cannot be replayed (server restart or buffer overflow), filters by `?topics=` (absent = all, empty = none, invalid = 400), sends `retry:` and keep-alive comments, sets the proxy-safe headers, caps clients (503 + `Retry-After`) and drops clients that cannot keep up. **Typed events:** `createSseHub<Events>()` with the same event map you give the client (`SharedEventSource<Events>`) makes `hub.publish('price', { v: 1 })` compile-time checked on both ends.

**Web-standard runtimes:** `hub.respond(request, { tag })` takes a `Request` and returns a streaming `Response`, so the same hub serves Bun, Deno, Hono, and Next.js / Remix route handlers (`export const GET = (request) => hub.respond(request, { tag: userId })`). Everything above applies. The hub lives in one process / isolate: serverless platforms that start a fresh instance per request cannot hold a shared stream.

**Observability:** `createSseHub({ onConnect, onDisconnect })` get `{ tag, resumed }` / `{ tag, reason: 'client' | 'slow' | 'closed' }` (a throwing hook is swallowed), and `hub.stats` is a snapshot of `published`, `clients`, `peakClients`, `connections`, `resumed`, `resyncs`, `slowDrops` and `refused` (503s).

**Initial state:** `hub.handle(req, res, { snapshot: () => [{ event: 'price', data: current }] })` sends the current state to a stream that has no valid cursor (a fresh client, or after `resync`), without ids, so the client needs no separate fetch and its cursor is untouched. Topics are respected.

**Retained events:** `createSseHub({ retain: ['price', 'config'] })` (or `retain: true`) keeps the newest event of those names and sends it to a stream without a valid cursor (fresh client, or after `resync`), like MQTT retained messages — state-like feeds need no separate fetch or `snapshot`. Sent without ids; respects `topics` and `to`.

**Per-user events:** give each stream a `tag` from your authenticated session (`hub.handle(req, res, { tag: user.id })`) and target events with `hub.publish('notice', data, { to: 'u42' })`; `to` is a value, an array of values or a predicate `(tag) => boolean`. It is enforced for live delivery and for replay. On logout or a revoked token, `hub.disconnect(user.id)` ends that user's streams (clients reconnect and your authentication refuses them); `hub.count(match)` counts them. Streams then see non-consecutive ids, so do not combine this with the client's `onGap`.

It does **not** do authentication, CORS or routing: do those before `handle()`. `publish()` throws on an event name that is not `[A-Za-z0-9._:-]{1,64}`. One process = one hub: with several instances you need a shared log (see the [PHP server](#php-server) for a SQLite-backed one).

## Server helper (Go)

[`server-go/`](server-go) is the same server half as a Go package (standard library only): `github.com/Gwakko/shared-sse/server-go`, package `ssehub`.

```go
hub := ssehub.New(ssehub.Options{BufferSize: 1000, MaxClients: 1000})

mux.HandleFunc("GET /stream", func(w http.ResponseWriter, r *http.Request) {
	if !authorised(r) { http.Error(w, "unauthorized", http.StatusUnauthorized); return }
	hub.ServeStream(w, r, ssehub.StreamOptions{Tag: userID(r)}) // replay, ?topics=, keep-alive, caps
})

hub.Publish("order.created", map[string]any{"id": 1})
hub.PublishTo("notice", "hi", func(tag any) bool { return tag == "u42" }) // live delivery AND replay
hub.Disconnect(func(tag any) bool { return tag == "u42" })                // logout / revoked token
hub.Close()                                                               // on shutdown, before Server.Shutdown
```

Same behaviour as the [Node helper](#server-helper-node): numbered events in a ring buffer, `Last-Event-ID` replay, `resync` (restart / gap), `?topics=` (absent = all, empty = none, invalid = 400), `retry:` and keep-alive, proxy-safe headers, client cap (503 + `Retry-After`), eviction of clients that cannot keep up, `Stats()`. Also like the Node helper: `Options.Retain` (retained events for fresh and resynced clients; `"*"` = every name), `StreamOptions.Snapshot` (current state, no ids), and `OnConnect` / `OnDisconnect` hooks. No authentication, CORS or routing. The `http.Server` must not set `WriteTimeout` (the hub applies a per-write deadline itself). The [Go reference server](examples/go) is built on it and passes the whole contract test.

## Server checklist

- Send `id:` on events you want resumable, and honour `Last-Event-ID` (replay from the next id).
- Send a `: keep-alive` comment every 15–30 s (nginx `proxy_read_timeout` defaults to 60 s).
- `Content-Type: text/event-stream`, `Cache-Control: no-cache`, and disable proxy buffering (`X-Accel-Buffering: no`; don't gzip-buffer the stream).
- Use `204` to tell clients to stop; `429/503` + `Retry-After` to shed load.
- HTTP/2 or HTTP/3 removes the per-origin connection limit, but one stream per tab is still wasteful — that is what this library avoids.

## Metrics

Per-tab counters for dashboards and alerting. Pull a snapshot, or push every update to your own sink:

```ts
const sse = new SharedEventSource('/api/stream', {
  onMetric: ({ name, value }) => statsd.increment(`sse.${name}`, value), // cheap; exceptions are isolated
});

sse.metrics;
// { counters: { connects, disconnects, reconnects, failures, errors, events,
//               duplicates, resyncs, leaderTerms, streamDrops },
//   fanoutLatencyMs: { samples, last, avg, max } }
```

| Counter | Meaning |
|---|---|
| `connects` / `disconnects` | entered / left `connected` |
| `reconnects` | entered `reconnecting` (a flapping stream shows up here) |
| `failures` | gave up (`failed`) |
| `errors` | errors reported by the stream |
| `events` / `duplicates` | delivered to handlers / dropped by id de-duplication |
| `resyncs` | `resync` events (server restarted its ids) |
| `leaderTerms` | times **this tab** became leader — high values mean leadership churn |
| `streamDrops` | items dropped from a full `stream()` queue (slow consumer) |
| `rejected` | events refused by your `validate()` |
| `gaps` | jumps in numeric ids reported to `onGap` |
| `fanoutLatencyMs` | leader receipt → this tab's handlers (the BroadcastChannel hop) |

Every tab counts what it saw, so sum or sample from the leader tab if you need one number per browser.

## Leader election: Web Locks vs BroadcastChannel

`election: 'auto'` (default) uses `navigator.locks` (secure contexts, all current browsers) and falls back to the heartbeat/BroadcastChannel election otherwise. Everything else (fan-out, handover, de-dup) is identical.

| | Web Locks | BroadcastChannel |
|---|---|---|
| Leader crashes / tab killed | next tab leads **immediately** | up to `leaderTimeout` (5 s) |
| Background-tab timer throttling | irrelevant (no timers) | can cause false takeovers (mitigated by ping) |
| Two leaders at once | impossible | prevented by a lowest-id tie-break and healed within one heartbeat if it ever happens |
| Frozen tab still holding the lock | `verifyLeader()` pings, then **steals** the lock when the tab becomes visible | heartbeat timeout |
| bfcache | Chrome may refuse bfcache for a page that holds a lock; the leader releases on `pagehide`. Use `election: 'broadcast'` if bfcache matters more | leader abdicates on `pagehide` |

## Topics (server-side filtering)

By default the server sends every event and each tab picks what it handles. When a stream carries a lot you do not need, ask the server to send only the event names some tab wants:

```ts
const sse = new SharedEventSource('/api/stream', { topics: ['order.created'] });
sse.subscribe('chat.message');     // later, e.g. when a chat panel opens
sse.unsubscribe('chat.message');
```

- **`autoTopics: true`** derives the topics from your handlers, so you cannot forget to subscribe: `on('chat.message', …)`, `once()` and `stream()` subscribe to that name, removing the last handler (or ending the stream) unsubscribes. `onAny()` and lifecycle hooks never add topics, an explicit `subscribe()` is never dropped by it, and the React/Vue hooks get it for free.
- A **topic is an event name** (`1–64` chars of `A–Z a–z 0–9 . _ : -`); nothing else changes in your handlers.
- The leader asks for the **union over all tabs**: `GET /stream?topics=chat.message,order.created` (parameter name: `topicsParam`). A new leader first collects the other tabs' topics (≈60 ms), so its first request is already complete.
- **Growing** the union (a tab subscribes to something new) reopens the stream once, resuming from `Last-Event-ID`; the server replays the newly wanted events newer than the group cursor. **Shrinking** (unsubscribe, tab closed) is applied at the next reconnect, so it never costs a reconnect on its own. A tab that crashes without saying goodbye can only over-subscribe until the next leader change.
- Off unless you pass `topics` (even `[]`) or call `subscribe()`; then the parameter is always sent, and an **empty** set means "no events". The default (no option) leaves the URL untouched and streams everything.
- **Server contract:** `topics` absent → everything; present → only those event names, live and in the replay after `Last-Event-ID`; empty → nothing; invalid names or more than 100 → `400`. The three reference servers implement it and `examples/smoke.mjs` checks it.
- Caveat: ids are global, so a topic that is quiet for longer than the server's replay buffer can look like a gap and trigger `resync`.

## Validating payloads

Server data is untrusted input, and so is anything another script on your origin posts to the `BroadcastChannel`. Add a guard that runs in **every tab** before your handlers see an event:

```ts
import { z } from 'zod';
const Order = z.object({ id: z.string(), total: z.number() });

new SharedEventSource('/api/stream', {
  validate: (event, data) => (event === 'order.created' ? Order.safeParse(data).success : true),
});

// or declaratively — anything with `safeParse` (zod) or a throwing `parse`:
import { fromSchemas } from '@gwakko/shared-sse';
new SharedEventSource('/api/stream', {
  validate: fromSchemas({ 'order.created': Order, price: z.number() }, { unknown: 'reject' }),  // 'reject' = strict allow-list
});
```

- Return `false` (or throw) to reject: the event reaches no handler, `onAny` or `stream()`; `onError` fires with code `parse` and the reason; `metrics.counters.rejected` increments.
- The resume cursor **still advances**, so a malformed event is not replayed forever after a reconnect.
- It also works with the [SharedWorker transport](#sharedworker-transport) (the check runs in the tabs).
- Keep it cheap and synchronous; it runs once per event per tab.

## History for late joiners

A tab that opens after the stream is running only sees events from that moment on. When a screen needs the recent past (the last prices, the last chat messages), let the group keep a small backlog:

```ts
const sse = new SharedEventSource('/api/stream', { history: 20 });   // last 20 events PER event name
sse.on('chat.message', (m, meta) => (meta.replayed ? prepend(m) : append(m)));
```

- Every tab records the events it sees; when a tab joins, the leader sends it the backlog, **oldest first**, and the tab delivers it through the normal handlers with `meta.replayed === true`.
- Both sides opt in: a tab only receives a backlog if it set `history`, and a leader only has one if *it* did (set it everywhere, or at least on the tabs that tend to be first). With the SharedWorker transport the worker keeps it.
- Replays go through `validate()` and id de-duplication, never move the resume cursor backwards, and are applied **once** per tab.
- Bounded: at most `history` events per name and 100 names. It is memory in each tab, not a server feature: after a full page reload of every tab the backlog is gone (use `lastEventId` + a server that replays for that).
- Events without `id:` cannot be de-duplicated against live ones, so a joiner may see one twice around the join moment.

## Proactive token refresh

By default a token is renewed reactively: the server answers `401`, the library calls `auth({ refresh: true })` once and retries. With short-lived tokens that means a dropped stream and a failed request on every expiry. Opt in to renew it ahead of time:

```ts
new SharedEventSource('/api/stream', {
  auth: ({ refresh }) => getToken({ forceRefresh: refresh }),
  tokenRefresh: { leadTime: 30_000 },                 // JWT `exp` is read automatically
  // opaque tokens: tokenRefresh: { expiresAt: (t) => expiryFromYourStore(t) }
});
```

- **Leader only.** Shortly before expiry (`leadTime`, default 30 s) the leader reconnects once with `auth({ refresh: true })` and resumes from `Last-Event-ID`; followers are unaffected.
- The expiry comes from the JWT `exp` claim or your `expiresAt(token)` (epoch ms). Tokens whose expiry is unknown are left alone (the `401` path still applies).
- `minInterval` (default 5 s) bounds the refresh rate, and a token identical to the previous one is not chased again, so a server clock skew cannot create a reconnect loop.
- Only tokens from `auth` are managed; a token set with `authenticate()` is yours to rotate (call `authenticate()` again).
- A paused / closed stream is not woken up: the next start asks for a fresh token anyway.
- The server must replay after `Last-Event-ID` (see the [Server checklist](#server-checklist)); events without ids can be lost across the reconnect.

## SharedWorker transport

Instead of electing a leader **tab**, let a [SharedWorker](https://developer.mozilla.org/docs/Web/API/SharedWorker) own the connection. Every tab is then a plain follower: no election, and closing *any* tab (even the one that opened the stream) never interrupts it.

```ts
// Vite: import the script as a URL (other bundlers: copy dist/worker.global.js to your static files)
import workerUrl from '@gwakko/shared-sse/worker?url';

const sse = new SharedEventSource('/api/stream', {
  worker: workerUrl,                         // or: new SharedWorker(workerUrl, { name: 'sse' })
  auth: () => getToken(),                    // still runs in your tab
});
```

- The worker script is `@gwakko/shared-sse/worker` (`dist/worker.global.js`): one self-contained classic script, no `type: 'module'` needed.
- **`auth()` / `headers()` stay in the tab.** The worker cannot call page functions, so it asks one open tab (a tab that stays silent for 5 s is presumed closed and the next is asked). The refresh-once-on-401 flow works the same.
- `tabRole` is always `'follower'` and `onLeaderChange` never fires: nobody leads among the tabs.
- The stream closes when the **last** tab leaves.
- **Crashed or frozen tabs are detected.** The worker pings every tab (15 s); one that stays silent for 60 s is dropped, and the stream closes if none is left. A tab that was only frozen answers a later ping, is told to rejoin and does so by itself, resuming from its `Last-Event-ID`.
- **`pauseWhenHidden` works on the whole group:** each tab reports its visibility to the worker, which pauses the stream when *every* tab is hidden (after the delay, with the usual "is anyone visible?" check) and resumes from `Last-Event-ID` when any tab becomes visible; closing the last visible tab (only hidden ones remain) pauses it too.
- Everything else works unchanged: `topics`, `authenticate()`, `reconnect()`, `stream()`, metrics, persistence (tab side), `sync()`.
- **Not supported with `worker`** (rejected at construction): `fetch`, a function `parse`, `tokenRefresh.expiresAt`, a non-string `body`.
- **Fallback:** where `SharedWorker` does not exist (older Android Chrome, some webviews) and you passed a URL, the library logs a warning and uses the normal tab election, so the same code runs everywhere. If the worker script cannot be loaded or never answers, `onError` fires (`timeout`).
- Trade-offs vs. tab election: Chrome does not keep pages with a SharedWorker in the bfcache, and the worker's `fetch` shows up in DevTools under the worker, not the page.

## Pausing in the background

```ts
new SharedEventSource('/api/stream', { pauseWhenHidden: 60_000 });
```

- Leader-only logic: when the leader's tab is hidden it waits `pauseWhenHidden`, then asks every tab "are you visible?" (150 ms window). Only if nobody answers is the stream closed → state `paused`. A new leader that has never heard from the others asks first, so it cannot pause a stream someone is watching.
- Any tab becoming visible (or `reconnect()` / `authenticate()`) resumes it from `Last-Event-ID`; followers see `paused` → `connecting` → `connected` through `onStateChange` / `useSseStatus`.
- A paused leader still answers health pings, so it is not "taken over".
- **Your server must replay events after `Last-Event-ID`**, otherwise whatever happened while paused is lost. Events without ids are always lost across a pause.
- A visible tab that crashes without saying goodbye is detected by the next query (re-checked every `pauseWhenHidden`).

## Notes & limits

- Events without `id:` cannot be resumed or de-duplicated across a leader handover (small gap possible). Send ids.
- Runtime tokens (`authenticate()`) are kept **in memory** and shared with other tabs over a same-origin BroadcastChannel so any tab can become leader. Anything able to run script on your origin can already read them from storage; don't use this for cross-origin isolation.
- **Safari + `worker`:** WebKit ends a SharedWorker together with the tab that created it. When the worker is given as a URL, the remaining tabs notice it went silent (`workerSilenceMs`, default 35 s; the worker pings every 15 s), create it again and resume from `Last-Event-ID`, so nothing is lost; the stream is down for up to that long. A `SharedWorker` object you create yourself cannot be re-created by the library.
- Without `BroadcastChannel` (very old browsers) each tab degrades to its own connection instead of crashing.

### Server restarts that reuse ids

The dedupe window drops an event whose `id` was seen recently (needed after a leader handover, where the
new stream replays inclusively). A server that restarts its counter would therefore look like a replay.
Have the server send `event: resync` (the reference servers in `examples/` already do) when it cannot
honour `Last-Event-ID`: the library then clears the window and the stored cursor, and your handlers still
receive the `resync` event so you can reload state. Alternatively use globally unique ids or `dedupeWindow: 0`.
An empty `id:` is never used for deduplication.

### Reserved event names

Server events whose name starts with `$` are ignored: `$any`, `$lifecycle:*` and `$sync:*` are the library's
own channels, and a server must not be able to trigger lifecycle hooks or `onSync` handlers by naming events like them.

## Development

```bash
npm install
npm run typecheck && npm test      # unit, integration and real-HTTP-server suites
npm run build                      # tsup (ESM + CJS) + type declarations
npm run size                       # gzip size of each built entry vs. its budget (CI fails on a jump)
npm run test:e2e                   # real browser: tabs, leader handover, reload resume, topics, SharedWorker
./scripts/smoke-all.sh             # contract test against the Node, Go and PHP reference servers
```

`test:e2e` drives Chromium through Playwright (also `E2E_BROWSER=firefox` / `webkit`; CI runs all three) against the Node reference server (`e2e/`). Install a browser once with `npx playwright install chromium`, or reuse your Chrome: `E2E_CHANNEL=chrome npm run test:e2e`.

Releases: bump `version` in `package.json` and `CHANGELOG.md`, commit, then `git tag vX.Y.Z && git push origin main vX.Y.Z`. The `Release` workflow checks the tag against `package.json`, runs the tests and publishes to npm with provenance. It needs the repository secret `NPM_TOKEN` (an npm Automation / publish-scoped token); without it publish by hand: `npm publish --access public`.

See [`CHANGELOG.md`](CHANGELOG.md) for release notes.

## Ideas for further hardening (not implemented)

a bfcache e2e scenario.
