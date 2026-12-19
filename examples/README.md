# Reference servers

Three dependency-free servers implementing the **same contract**, so any of them
works with `@gwakko/shared-sse` and with each other's tests.

| | run | default port | notes |
|---|---|---|---|
| [`node/server.mjs`](node/server.mjs) | `node examples/node/server.mjs` | 3000 | Node ≥ 18, stdlib only |
| [`node-hub/server.mjs`](node-hub/server.mjs) | `node examples/node-hub/server.mjs` | 3003 | the same contract on top of `@gwakko/shared-sse/server` (needs a built `dist/`) — auth, CORS and routes are yours, the stream half is the library |
| [`go/`](go) | `cd examples/go && go run .` | 3001 | Go ≥ 1.22, stdlib only |
| [`php/index.php`](php/index.php) | `PHP_CLI_SERVER_WORKERS=8 php -S 127.0.0.1:3002 examples/php/index.php` | 3002 | PHP ≥ 8.1, `pdo_sqlite` |

## Contract

| | |
|---|---|
| `GET /stream?topics=a,b` | optional filter by event name: absent → all events, present → only those (live **and** replay), empty → none, invalid names or > 100 → `400` |
| `GET /stream` | `Authorization: Bearer <token>` → `text/event-stream`. 401 + `WWW-Authenticate` without it, 503 + `Retry-After` when full |
| `POST /publish` | JSON `{"event": "name", "data": any}` → `201 {"id": N}`. Event name must match `[A-Za-z0-9._:-]{1,64}` (else 422), body ≤ 64 KB (else 413) |
| `GET /health` | `{ok, clients}` (no auth) |
| ids | monotonically increasing integers, one per event |
| `Last-Event-ID` | numeric → replay events with a greater id; garbage → treated as a fresh client (live only) |
| `event: resync` | sent **instead of** a replay when it cannot be faithful: `{"reason":"gap"}` (id evicted from the buffer) or `{"reason":"restart"}` (id is newer than anything issued → server was reset). The app should refetch its state |
| `retry: N` | first line of every stream |
| `: keep-alive` | comment every `KEEPALIVE_MS` (15 s) — feeds the client's idle watchdog |
| headers | `Cache-Control: no-cache, no-transform`, `X-Accel-Buffering: no`, no `Content-Length` |
| CORS | off unless `ALLOWED_ORIGIN` is set; then exactly that origin is echoed (never `*`), preflight allows `Authorization, Last-Event-ID, Content-Type` |

Environment (all three): `PORT`, `SSE_TOKEN` (default `demo-token` — **change it**), `ALLOWED_ORIGIN`,
`KEEPALIVE_MS`, `TICK_MS` (demo `tick` event, 0 = off; PHP: `php examples/php/ticker.php`),
`MAX_CLIENTS` (1000), `BUFFER_SIZE` (1000), `RETRY_MS`.
PHP only: `MAX_LIFETIME` (seconds a stream lives before a clean close, 300), `POLL_MS` (250), `DB_PATH`.

## Try it with two tabs

```bash
npm run build
ALLOWED_ORIGIN=http://localhost:8080 node examples/node/server.mjs &   # SSE server :3000 (CORS for the demo page)
python3 -m http.server 8080 &                                         # static files from the repo root
open http://localhost:8080/examples/client/                           # open it in 2+ tabs, click Connect in each
curl localhost:3000/health                                            # {"ok":true,"clients":1} ← ONE connection for all tabs
```

## Verify a server (contract test)

```bash
KEEPALIVE_MS=500 TICK_MS=0 BUFFER_SIZE=20 ALLOWED_ORIGIN=http://localhost:8080 node examples/node/server.mjs &
BUFFER_SIZE=20 ORIGIN=http://localhost:8080 node examples/smoke.mjs http://127.0.0.1:3000
```

The smoke test uses the library itself as the client and checks: auth, headers, `retry:`, keep-alives,
delivery, ordered replay without duplicates, both `resync` paths, garbage `Last-Event-ID`, event-name /
payload validation, 413, SSE-field injection through newlines, CORS. Write a server in another language?
Make `smoke.mjs` pass.

## Design notes worth copying

- **Atomic replay + subscribe.** Snapshot the log and register the client under one lock (Go: mutex;
  Node: single-threaded; PHP: cursor polling), otherwise an event published between the two is lost or duplicated.
- **Never interpolate client text into the stream.** `data:` is always `JSON.stringify` output (no raw
  newlines); `event:` is validated against an allow-list regex. Otherwise `"x\n\nevent: admin"` forges events.
- **Backpressure.** A client that can't keep up is evicted (Node: `writableNeedDrain`; Go: bounded
  channel + per-write deadline), not buffered without limit. It reconnects and resumes by id.
- **Constant-time token check** on SHA-256 digests (no length/timing leak).
- **Graceful shutdown must end the streams**, or `server.Shutdown`/`close` waits forever. Both Node and Go
  exit in < 100 ms with clients attached; clients reconnect elsewhere and resume.
- **Don't send `Connection: keep-alive`** (invalid on HTTP/2, implicit on 1.1).
- **Go:** `http.Server.WriteTimeout` must be 0 for streams — use `ResponseController.SetWriteDeadline` per write.

## Production notes

- **Reverse proxy** (nginx): `proxy_http_version 1.1; proxy_buffering off; proxy_read_timeout 1h;`
  and forward `Authorization` (PHP-FPM: `fastcgi_param HTTP_AUTHORIZATION $http_authorization;`).
  Don't gzip the stream (or flush per event).
- **Run behind HTTP/2 or HTTP/3** to lift the 6-connections-per-origin limit for the *non-shared* parts of your app.
- **Multiple instances:** the in-memory logs here are per-process. Put ids and the replay buffer in a shared
  store (Redis Streams `XADD`/`XREAD BLOCK`, Postgres, NATS JetStream) so a reconnect can land on any instance.
- **PHP:** one stream = one worker for its entire life. `php -S` workers / FPM `pm.max_children` bound your
  concurrent *browsers* (shared-sse keeps that to one per browser, not per tab). The server closes streams
  after `MAX_LIFETIME` (clean close → client resumes by id, ≈ `RETRY_MS` gap); a dead client is only noticed
  on the next write, so its slot frees within `KEEPALIVE_MS`. Beyond a few dozen concurrent browsers use
  FrankenPHP/Swoole/RoadRunner or Mercure/Centrifugo.
- **Auth tokens** are short-lived bearer tokens here; for cookies use same-origin + `credentials` and
  check `Origin` yourself. Never put tokens in the URL.
