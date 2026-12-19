<?php
declare(strict_types=1);

/**
 * Reference SSE server for @gwakko/shared-sse — PHP 8.1+, no dependencies (PDO sqlite).
 *
 *   PHP_CLI_SERVER_WORKERS=8 php -S 127.0.0.1:3002 index.php
 *
 * !! One SSE client = one PHP worker for the whole connection. `php -S` and
 * !! PHP-FPM both cap that (workers / pm.max_children). That is fine for
 * !! dozens of clients and exactly why shared-sse (1 stream per *browser*)
 * !! matters here. For thousands of clients use FrankenPHP / Swoole /
 * !! RoadRunner or a push gateway (Mercure, Centrifugo).
 *
 * Env: SSE_TOKEN, ALLOWED_ORIGIN, KEEPALIVE_MS, MAX_CLIENTS, BUFFER_SIZE, RETRY_MS,
 *      POLL_MS, MAX_LIFETIME (seconds a stream lives before a clean close), DB_PATH,
 *      LAST_EVENT_ID_PARAM (query parameter that carries the resume cursor, for clients using `lastEventIdParam`)
 */

require __DIR__ . '/lib.php';

const MAX_BODY = 64 * 1024;

$token = cfg('SSE_TOKEN', 'demo-token');
$allowedOrigin = cfg('ALLOWED_ORIGIN', ''); // '' = same-origin only
$method = $_SERVER['REQUEST_METHOD'] ?? 'GET';
$path = parse_url($_SERVER['REQUEST_URI'] ?? '/', PHP_URL_PATH) ?: '/';

// ─── helpers ────────────────────────────────────────────────────────────────

function json_response(int $status, array $body, array $headers = []): never
{
    http_response_code($status);
    header('Content-Type: application/json');
    foreach ($headers as $k => $v) {
        header("$k: $v");
    }
    echo json_encode($body);
    exit;
}

function authorised(string $token): bool
{
    // nginx/Apache often drop Authorization for PHP: forward it explicitly
    //   nginx:  fastcgi_param HTTP_AUTHORIZATION $http_authorization;
    //   apache: SetEnvIf Authorization "(.*)" HTTP_AUTHORIZATION=$1
    $h = $_SERVER['HTTP_AUTHORIZATION'] ?? $_SERVER['REDIRECT_HTTP_AUTHORIZATION'] ?? '';
    if (!str_starts_with($h, 'Bearer ')) {
        return false;
    }
    // Hash first → fixed-length compare, no timing/length leak.
    return hash_equals(hash('sha256', $token), hash('sha256', substr($h, 7)));
}

function require_auth(string $token): void
{
    if (!authorised($token)) {
        json_response(401, ['error' => 'unauthorized'], ['WWW-Authenticate' => 'Bearer']);
    }
}

// ─── CORS ───────────────────────────────────────────────────────────────────

if ($allowedOrigin !== '') {
    header('Vary: Origin');
    if (($_SERVER['HTTP_ORIGIN'] ?? '') === $allowedOrigin) {
        header("Access-Control-Allow-Origin: $allowedOrigin"); // never "*" with auth
        header('Access-Control-Allow-Headers: Authorization, Last-Event-ID, Content-Type');
        header('Access-Control-Allow-Methods: GET, POST, OPTIONS');
        header('Access-Control-Max-Age: 600');
    }
}
if ($method === 'OPTIONS') {
    http_response_code(204);
    exit;
}

// ─── routes ─────────────────────────────────────────────────────────────────

if ($path === '/health' && $method === 'GET') {
    $n = (int) db()->query('SELECT COUNT(*) FROM conns WHERE expires > ' . time())->fetchColumn();
    json_response(200, ['ok' => true, 'clients' => $n]);
}

if ($path === '/publish' && $method === 'POST') {
    require_auth($token);
    if ((int) ($_SERVER['CONTENT_LENGTH'] ?? 0) > MAX_BODY) {
        json_response(413, ['error' => 'payload too large']);
    }
    $raw = file_get_contents('php://input', false, null, 0, MAX_BODY + 1);
    if ($raw === false || strlen($raw) > MAX_BODY) {
        json_response(413, ['error' => 'payload too large']);
    }
    try {
        $body = json_decode($raw, true, 32, JSON_THROW_ON_ERROR);
    } catch (JsonException) {
        json_response(400, ['error' => 'invalid json']);
    }
    $event = is_array($body) ? ($body['event'] ?? null) : null;
    if (!is_string($event) || !preg_match(EVENT_NAME, $event)) {
        json_response(422, ['error' => 'event must match ' . EVENT_NAME]);
    }
    json_response(201, ['id' => publish($event, $body['data'] ?? null)]);
}

if ($path === '/stream' && $method === 'GET') {
    require_auth($token);
    stream();
}

json_response(404, ['error' => 'not found']);

// ─── the stream ─────────────────────────────────────────────────────────────

function stream(): never
{
    $keepAlive = max(100, (int) cfg('KEEPALIVE_MS', '15000')) / 1000;
    $pollUs = max(20, (int) cfg('POLL_MS', '250')) * 1000;
    $maxClients = (int) cfg('MAX_CLIENTS', '1000');
    $retry = (int) cfg('RETRY_MS', '1000');
    // Close cleanly after a while: frees the worker and lets load balancers
    // rebalance. The client reconnects and resumes from Last-Event-ID.
    $deadline = time() + (int) cfg('MAX_LIFETIME', '300');
    $topics = parse_topics();
    if ($topics === false) {
        json_response(400, ['error' => 'invalid topics']);
    }

    $pdo = db();

    // Connection cap shared across workers; stale rows (dead workers) expire.
    $connId = bin2hex(random_bytes(8));
    $pdo->exec('DELETE FROM conns WHERE expires <= ' . time());
    $open = (int) $pdo->query('SELECT COUNT(*) FROM conns')->fetchColumn();
    if ($open >= $maxClients) {
        json_response(503, ['error' => 'busy'], ['Retry-After' => '5']);
    }
    $ttl = (int) ceil($keepAlive * 3) + 5;
    $register = $pdo->prepare('INSERT OR REPLACE INTO conns (id, expires) VALUES (?, ?)');
    $register->execute([$connId, time() + $ttl]);
    register_shutdown_function(static function () use ($connId): void {
        db()->prepare('DELETE FROM conns WHERE id = ?')->execute([$connId]);
    });

    // Last-Event-ID: digits only; anything else is a fresh client.
    // The header wins; the query parameter (opt-in) is for proxies that strip it.
    $hdr = $_SERVER['HTTP_LAST_EVENT_ID'] ?? '';
    $param = cfg('LAST_EVENT_ID_PARAM', '');
    if ($hdr === '' && $param !== '' && isset($_GET[$param]) && is_string($_GET[$param])) {
        $hdr = $_GET[$param];
    }
    $last = preg_match('/^\d{1,15}$/', $hdr) ? (int) $hdr : null;

    $latest = latestId();
    $resync = null;
    if ($last === null) {
        $cursor = $latest; // fresh client: live events only
    } else {
        $oldest = oldestId();
        if ($last > $latest) {
            $resync = 'restart'; // storage was recreated, ids reset
            $cursor = $latest;
        } elseif (($oldest === null && $last < $latest) || ($oldest !== null && $last + 1 < $oldest)) {
            $resync = 'gap'; // evicted from the buffer
            $cursor = $latest;
        } else {
            $cursor = $last; // replay everything after it
        }
    }

    // Streaming setup: no buffering anywhere, no execution limit.
    set_time_limit(0);
    ignore_user_abort(false);
    while (ob_get_level() > 0) {
        ob_end_clean();
    }
    ini_set('zlib.output_compression', '0');
    header('Content-Type: text/event-stream');
    header('Cache-Control: no-cache, no-transform');
    header('X-Accel-Buffering: no');
    // (No "Connection: keep-alive": invalid on HTTP/2, implicit on HTTP/1.1.)

    $emit = static function (string $chunk): bool {
        echo $chunk;
        flush();
        return !connection_aborted();
    };

    if (!$emit("retry: $retry\n\n")) {
        exit;
    }
    if ($resync !== null && !$emit("event: resync\ndata: " . json_encode(['reason' => $resync]) . "\n\n")) {
        exit;
    }

    $select = $pdo->prepare('SELECT id, event, data FROM events WHERE id > ? ORDER BY id LIMIT 100');
    $lastWrite = microtime(true);

    while (time() < $deadline) {
        $select->execute([$cursor]);
        $rows = $select->fetchAll();
        foreach ($rows as $r) {
            // Defense in depth: re-check what comes out of the DB (a poisoned row must not inject lines).
            if (!preg_match(EVENT_NAME, (string) $r['event'])) {
                $cursor = (int) $r['id'];
                continue;
            }
            if ($topics !== null && !in_array($r['event'], $topics, true)) {
                $cursor = (int) $r['id']; // not subscribed: skip, but keep moving
                continue;
            }
            if (!$emit("id: {$r['id']}\nevent: {$r['event']}\ndata: {$r['data']}\n\n")) {
                exit;
            }
            $cursor = (int) $r['id'];
            $lastWrite = microtime(true);
        }
        if ($rows) {
            continue; // there may be more; don't sleep
        }

        if (microtime(true) - $lastWrite >= $keepAlive) {
            // The write also tells us whether the peer is still there.
            if (!$emit(": keep-alive\n\n")) {
                exit;
            }
            $lastWrite = microtime(true);
            $register->execute([$connId, time() + $ttl]);
        }
        usleep($pollUs);
    }
    exit; // clean close → client reconnects with Last-Event-ID
}
