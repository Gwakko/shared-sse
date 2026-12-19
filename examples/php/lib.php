<?php
declare(strict_types=1);

/**
 * Shared storage for the PHP reference server.
 *
 * PHP has no shared memory between requests (each SSE client is its own
 * worker), so the event log lives in SQLite (WAL → concurrent readers).
 * Replay is just `WHERE id > :last`. For production swap this for Redis
 * Streams (XADD / XREAD BLOCK) or Postgres LISTEN/NOTIFY — see README.
 */

function cfg(string $key, string $default): string
{
    $v = getenv($key);
    return $v === false || $v === '' ? $default : $v;
}

// `\z`, not `$`: in PCRE `$` also matches before a trailing "\n", which would let
// "tick\n" through and inject a line into the SSE stream.
const EVENT_NAME = '/^[A-Za-z0-9._:-]{1,64}\z/'; // never put raw client text into `event:`

function db(): PDO
{
    static $pdo = null;
    if ($pdo) {
        return $pdo;
    }
    $path = cfg('DB_PATH', __DIR__ . '/data/events.sqlite');
    if (!is_dir(dirname($path))) {
        mkdir(dirname($path), 0700, true);
    }
    $pdo = new PDO('sqlite:' . $path, null, null, [
        PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION,
        PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_ASSOC,
    ]);
    $pdo->exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000');
    // AUTOINCREMENT: ids never get reused, even after pruning.
    $pdo->exec('CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY AUTOINCREMENT, event TEXT NOT NULL, data TEXT NOT NULL)');
    // One row per open stream; `expires` makes the cap self-healing when a worker dies.
    $pdo->exec('CREATE TABLE IF NOT EXISTS conns (id TEXT PRIMARY KEY, expires INTEGER NOT NULL)');
    return $pdo;
}

/** @return int the new event id */
/**
 * `?topics=a,b` → list of event names; absent → null (everything); present but empty → [] (nothing).
 * Returns false when invalid (caller answers 400).
 *
 * @return list<string>|null|false
 */
function parse_topics(): array|null|false
{
    if (!isset($_GET['topics'])) {
        return null;
    }
    $raw = $_GET['topics'];
    if (!is_string($raw)) {
        return false;
    }
    $names = $raw === '' ? [] : explode(',', $raw);
    if (count($names) > 100) {
        return false;
    }
    foreach ($names as $n) {
        if (!preg_match(EVENT_NAME, $n)) {
            return false;
        }
    }
    return $names;
}

function publish(string $event, mixed $data): int
{
    // json_encode escapes newlines, so `data:` can never be split / forged.
    $json = json_encode($data, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
    $pdo = db();
    $pdo->prepare('INSERT INTO events (event, data) VALUES (?, ?)')->execute([$event, $json]);
    $id = (int) $pdo->lastInsertId();
    $keep = (int) cfg('BUFFER_SIZE', '1000');
    $pdo->prepare('DELETE FROM events WHERE id <= ?')->execute([$id - $keep]);
    return $id;
}

/** Highest id ever issued (0 if none) — survives pruning thanks to AUTOINCREMENT. */
function latestId(): int
{
    $v = db()->query("SELECT seq FROM sqlite_sequence WHERE name = 'events'")->fetchColumn();
    return $v === false ? 0 : (int) $v;
}

function oldestId(): ?int
{
    $v = db()->query('SELECT MIN(id) FROM events')->fetchColumn();
    return $v === null || $v === false ? null : (int) $v;
}
