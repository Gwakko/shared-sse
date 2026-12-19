<?php
declare(strict_types=1);
// Optional demo producer:  php ticker.php   (publishes a `tick` every TICK_MS)
// In a real app, call publish() from your own code (controllers, queue workers, ...).
require __DIR__ . '/lib.php';

$every = (int) cfg('TICK_MS', '2000') * 1000;
for ($n = 1;; $n++) {
    publish('tick', ['n' => $n, 't' => (int) (microtime(true) * 1000)]);
    usleep($every);
}
