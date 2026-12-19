# Changelog

## Unreleased
- Reference servers (Node, Go, PHP) read the resume cursor from a query parameter via `LAST_EVENT_ID_PARAM`; the contract test (`smoke.mjs`) checks it with a header-less request on all four servers.

## 0.17.0
- **`lastEventIdParam`:** also send the resume cursor in the query string (for proxies that strip `Last-Event-ID`); the Node and Go hubs accept it.
- `npm run size`: gzip size per built entry against a budget, checked in CI (core ≈ 17.7 KB gzip).

## 0.16.0
- **Go server library** (`server-go/`, package `ssehub`): the server half of the contract for Go — replay, `resync`, topics, tags (`PublishTo` / `Disconnect`), caps, slow-client eviction, `Stats`, `Retain`, `Snapshot`, `OnConnect` / `OnDisconnect`. The Go reference server now uses it.

## 0.15.0
- **SSR safety:** the Vue, Angular and Svelte adapters no longer open a stream while server-side rendering (no `window`); `server: true` opts in.
- **`initial`:** seed `latest()` and the adapters' hooks with server-rendered values (hydration-friendly).

## 0.14.0
- **`on` / `onAny` accept `{ throttle }`:** first event at once, then the newest per window.
- **`maxStreamAge`:** planned stream recycling (resumes from `Last-Event-ID`, no backoff, not a failure).

## 0.13.0
- Server hub: `retain` — newest event per name is sent to fresh and resynced clients (retained messages).
- **`presence: true`:** `tabCount` / `onTabsChange()` — how many tabs share the connection; adapter helpers `useSseTabCount` (React, Vue) and `sseTabCount` (Angular, Svelte).

## 0.12.0
- **`EventSourceCompat`:** the native `EventSource` API on the shared connection — migrate by changing one word.
- `examples/node-hub`: a reference server built on `@gwakko/shared-sse/server`; it passes the whole contract test (now run against four servers in CI).

## 0.11.0
- Server hub: `respond(request, options)` — `Request` → streaming `Response` for Bun, Deno, Hono, Next.js/Remix route handlers.
- Server hub: `createSseHub<Events>()` type-checks `publish()` against your event map.

## 0.10.0
- Server hub: per-user events — `handle(req, res, { tag })` and `publish(event, data, { to })` (value, array or predicate), applied to live delivery and replay; `hub.disconnect(match)` / `hub.count(match)`.
- Server hub: `handle(req, res, { snapshot })` sends the current state to fresh clients and after `resync` (no ids).
- Server hub: `onConnect` / `onDisconnect` hooks and `hub.stats` counters.

## 0.9.0
- **`@gwakko/shared-sse/server`:** `createSseHub()` — the server half of the contract for Node (ids, ring buffer, `Last-Event-ID` replay, `resync`, `?topics=`, keep-alive, client cap, slow-client eviction).
- **`onGap`:** detects lost events from skipped numeric ids; `metrics.counters.gaps`.
- **`persist.paused`** (opt-in): a `pause()` survives a page reload.
- **`pause()` / `resume()` / `paused`:** hold the shared stream across all tabs (and the SharedWorker) until released; survives leader changes and late joiners; the adapters' status helpers expose `paused`, `pause`, `resume`.
- **`onStale(event, { after }, fn)`:** notifies when an event name goes quiet and when it returns; adapter helpers `useSseStale` (React, Vue) and `sseStale` (Angular, Svelte).

## 0.8.0
- **List helpers** in every adapter: `useSseList` (React, Vue), `sseList` (Angular, Svelte) — a capped array of one event's payloads (`max`, `newestFirst`, `interval`), one update per burst.
- **`onBatch(event, fn, { interval, maxSize, signal })`:** burst handling — events delivered as arrays, flushed on unsubscribe.
- **`on` / `once` / `onAny` accept `{ signal }`** to unsubscribe on `AbortSignal` abort.
- **`whenConnected({ timeout, signal })`:** promise of an open stream (rejects on timeout, abort, failure, close).
- Adapters (React `useSseEvent`, Vue `useSseEvent`, Angular `sseEvent`, Svelte `sseEvent`) start from `latest(event)`, so a component that mounts late shows the current value at once instead of `undefined`.
- **`latest(event)`:** synchronous access to the newest event per name (bounded to 200 names).
- **Safari SharedWorker recovery:** WebKit ends the worker with its creating tab; tabs now detect a silent worker (`workerSilenceMs`, default 35 s), re-create it and resume from `Last-Event-ID`.
- e2e now runs in Chromium, Firefox and WebKit (`E2E_BROWSER`); CI matrix. 
- **`reconnectInfo`:** attempt, backoff and next-attempt time while reconnecting, visible in every tab (for "retrying in N s" UIs); `SseConnection.retryInfo` / `onRetry`.
- Release workflow: pushing a `vX.Y.Z` tag publishes to npm with provenance (needs the `NPM_TOKEN` secret).
- **`fromSchemas({ event: schema })`** builds the `validate` option from zod-like schemas (optional strict allow-list).
- **`debugInfo()`** diagnostic snapshot without secrets.
- **SharedWorker liveness:** the worker pings its tabs; a tab silent for 60 s is dropped (the stream closes when none is left) and a frozen tab that wakes up rejoins automatically.
- **Svelte adapter** (`@gwakko/shared-sse/svelte`): `setSharedEventSource`, `getSharedEventSource`, and lazy `sseEvent` / `sseStatus` / `sseAuth` stores.
- CI (GitHub Actions): typecheck + unit tests on Node 20/22 + build, Playwright e2e, and the contract test against the Node, Go and PHP servers (`scripts/smoke-all.sh`).
- **`history: N`:** late-joining tabs get the last N events per name (`meta.replayed === true`), also through the SharedWorker transport.
- **`waitFor(event, { filter, timeout, signal })`:** promise of the next matching event; new error code `closed`.

## 0.7.0
- **Angular adapter** (`@gwakko/shared-sse/angular`): `provideSharedEventSource`, `injectSharedEventSource`, `sseEvent` / `sseStatus` / `sseAuth` signals and `sse$` Observable.

## 0.6.0
- **`validate(event, data)`:** payload guard run in every tab; rejected events are not delivered, report `parse` errors and count in `metrics.counters.rejected`; the cursor still advances.

## 0.5.0
- `pauseWhenHidden` now works with the SharedWorker transport (the worker pauses when every tab is hidden).
- **`autoTopics`:** topics follow your handlers (`on` / `once` / `stream`); no manual `subscribe()` needed.

## 0.4.0
- **SharedWorker transport:** option `worker` — a SharedWorker owns the stream, tabs are plain followers (no election, no handover). `auth()` / `headers()` keep running in the tabs; falls back to tab election where `SharedWorker` is missing. New export `@gwakko/shared-sse/worker` (`dist/worker.global.js`).
- Option `lastEventId` seeds the group resume cursor.
- Tests: Playwright e2e suite in a real browser (`npm run test:e2e`): one connection for 3 tabs, leader handover (Web Locks and BroadcastChannel), reload resume from `sessionStorage`, topics.

## 0.3.0
- **Topics:** server-side filtering by event name — option `topics`, `subscribe()` / `unsubscribe()`; the leader requests the union of all tabs (`?topics=a,b`). Reference servers (Node, Go, PHP) and the contract test support it.

## 0.2.0
- **Proactive token refresh:** option `tokenRefresh` (`leadTime`, `expiresAt`, `minInterval`); the leader reconnects with a fresh token before the JWT expires instead of waiting for a 401.
- **Metrics:** `sse.metrics` snapshot (counters + fan-out latency) and `onMetric` push hook.

## 0.1.3
- package.json: `repository`, `homepage`, `bugs` (links on the npm page).

## 0.1.2
- Docs: README with table of contents, API reference, complete options table; changelog.
- Test: the Web Locks election timing check no longer depends on machine speed.

## 0.1.1
Fixes from the code review:
- **Election:** tabs opened a few ms apart could both become leader (BroadcastChannel election). Candidates now answer later tabs with an addressed `REJECT`, remember foreign elections, and a leader demotes on a heartbeat from a lower id. A leader stepped down by `STEP_DOWN` keeps watching for a leader.
- **Parser:** the last-event-id is committed when the event is dispatched, not at the `id:` line; a connection cut mid-event no longer advances the resume cursor.
- **Logout:** after `deauthenticate()` a refocus no longer restarts the stream without a token (no `failed` state, no leadership churn).
- **Late joiners:** the leader's `HELLO` reply is addressed to the joining tab, so N followers no longer cause N reconnects.
- **Server restarts:** new option `resyncEvent` (default `'resync'`): on that event the dedupe window and the stored/in-memory cursor are reset, so reused ids are delivered. Empty `id:` values are never used for deduplication. **Servers that restart their id counter should send `event: resync`.**
- **Reserved names:** server events starting with `$` are ignored; `onSync` keys are namespaced (`$sync:`), so a server cannot fire lifecycle or sync handlers.
- `stream()` ends when the instance is disposed.
- Examples: PHP event-name regex rejects a trailing newline (SSE field injection); Node example has a deadline for POST bodies.

## 0.1.0
Initial release: shared SSE connection across tabs (Web Locks / BroadcastChannel election), hardened fetch transport, `pauseWhenHidden`, injectable storage providers, React and Vue adapters, reference servers (Node, Go, PHP).
