<?php

declare(strict_types=1);

require_once __DIR__ . '/../vendor/autoload.php';
require_once __DIR__ . '/Events.php';

use Workerman\Events\Event;
use Workerman\KcpGateway\BusinessWorker;
use Workerman\Worker;

if (extension_loaded('event')) {
    Worker::$eventLoopClass = Event::class;
}

$worker = new BusinessWorker();
$worker->count = max(1, (int)(getenv('WORKERS') ?: 8));
$worker->registerAddress = getenv('REGISTER_ADDR') ?: '127.0.0.1:1236';
$worker->secretKey = getenv('GW_SECRET') ?: 'change-me-secret';
$worker->eventHandler = Events::class;

Worker::runAll();
