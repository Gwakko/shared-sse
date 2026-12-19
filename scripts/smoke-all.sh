#!/usr/bin/env bash
# Runs examples/smoke.mjs against the Node, Go, PHP and Node-hub (library) reference servers (needs node, go, php+pdo_sqlite and a built dist/).
set -u
cd "$(dirname "$0")/.."
export LAST_EVENT_ID_PARAM=lastEventId KEEPALIVE_MS=500 TICK_MS=0 BUFFER_SIZE=20 ALLOWED_ORIGIN=http://localhost:8080 ORIGIN=http://localhost:8080
TMP="$(mktemp -d)"
pids=()
# (php -S workers outlive their parent, hence the pkill)
cleanup() { for p in "${pids[@]:-}"; do kill "$p" 2>/dev/null; done; pkill -f 'php -S 127.0.0.1:3002' 2>/dev/null; rm -rf "$TMP"; }
trap cleanup EXIT

PORT=3000 node examples/node/server.mjs >"$TMP/node.log" 2>&1 & pids+=($!)
PORT=3003 node examples/node-hub/server.mjs >"$TMP/node-hub.log" 2>&1 & pids+=($!)
(cd examples/go && go build -o "$TMP/sse-go" .) && { PORT=3001 "$TMP/sse-go" >"$TMP/go.log" 2>&1 & pids+=($!); }
PHP_CLI_SERVER_WORKERS=24 DB_PATH="$TMP/e.sqlite" php -S 127.0.0.1:3002 examples/php/index.php >"$TMP/php.log" 2>&1 & pids+=($!)
sleep 2

fail=0
for port in 3000 3001 3002 3003; do
  echo "== server :$port"
  node examples/smoke.mjs "http://127.0.0.1:$port" || { fail=1; echo "--- server logs ($port) ---"; tail -n 40 "$TMP"/*.log; }
done
exit $fail
