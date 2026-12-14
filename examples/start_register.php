<?php

declare(strict_types=1);

require_once __DIR__ . '/../vendor/autoload.php';

use Workerman\Events\Event;
use Workerman\KcpGateway\Register;
use Workerman\Worker;

if (extension_loaded('event')) {
    Worker::$eventLoopClass = Event::class;
}

$listen = getenv('REGISTER_LISTEN') ?: 'text://0.0.0.0:1236';
$register = new Register($listen);
$register->secretKey = getenv('GW_SECRET') ?: 'change-me-secret';

Worker::runAll();
