<?php

declare(strict_types=1);

/**
 * 开发环境单文件一键启动（同时运行 Register + KcpGateway + BusinessWorker）。
 * 生产环境建议使用 start_register.php / start_gateway.php / start_business.php 分离部署。
 *
 * 运行：php examples/start_all.php start
 */

require_once __DIR__ . '/../vendor/autoload.php';

use Workerman\Events\Event;
use Workerman\Kcp\KcpCrypto;
use Workerman\KcpGateway\BusinessWorker;
use Workerman\KcpGateway\KcpGateway;
use Workerman\KcpGateway\Register;
use Workerman\Protocols\Frame;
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

$secret = getenv('GW_SECRET') ?: 'change-me-secret';
$regAddr = '127.0.0.1:1236';

// 1. Register
$register = new Register("text://{$regAddr}");
$register->secretKey = $secret;

// 2. KcpGateway (reloadable = false by default)
$listen = DIRECTORY_SEPARATOR === '\\' ? 'udp://127.0.0.1:9000' : 'udp://[::]:9000';
$gateway = new KcpGateway($listen);
$gateway->count = DIRECTORY_SEPARATOR === '\\' ? 1 : 2;
$gateway->reusePort = DIRECTORY_SEPARATOR !== '\\';
$gateway->protocol = Frame::class;
$gateway->lanIp = '127.0.0.1';
$gateway->startPort = 2900;
$gateway->registerAddress = $regAddr;
$gateway->secretKey = $secret;

$key = KcpCrypto::pbkdf2Key('demo-pass', 'demo-salt', 1024, 32);
$gateway->kcp
    ->setMtu(1400)
    ->setNoDelay(true, 20, 2, true)
    ->setWindowSize(256, 256)
    ->setAckNoDelay(true)
    ->setFec(4, 2)
    ->setCrypto(KcpCrypto::MODE_AES_GCM, $key)
    ->setReadBuffer(4194304)
    ->setWriteBuffer(4194304)
    ->setIdleTimeout(30.0);

// 3. BusinessWorker (reloadable = true by default)
$business = new BusinessWorker();
$business->count = DIRECTORY_SEPARATOR === '\\' ? 1 : 4;
$business->registerAddress = $regAddr;
$business->secretKey = $secret;
$business->eventHandler = Events::class;

Worker::runAll();
