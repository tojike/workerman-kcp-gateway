<?php

declare(strict_types=1);

require_once __DIR__ . '/../vendor/autoload.php';

use Workerman\Events\Event;
use Workerman\KcpGateway\BusinessWorker;
use Workerman\Worker;

// 让业务子进程首次使用 Events 时再加载，确保 reload 后读取新版业务代码。
spl_autoload_register(static function (string $class): void {
    if ($class === Events::class) {
        require_once __DIR__ . '/Events.php';
    }
});

if (extension_loaded('event')) {
    Worker::$eventLoopClass = Event::class;
}

$worker = new BusinessWorker();
$worker->count = max(1, (int)(getenv('WORKERS') ?: 8));
$worker->registerAddress = getenv('REGISTER_ADDR') ?: '127.0.0.1:1236';
$worker->secretKey = getenv('GW_SECRET') ?: 'change-me-secret';
$grace = getenv('GATEWAY_REMOVAL_GRACE');
if ($grace !== false) {
    $worker->gatewayRemovalGrace = max(0.0, (float)$grace);
}
$worker->eventHandler = Events::class;

Worker::runAll();
