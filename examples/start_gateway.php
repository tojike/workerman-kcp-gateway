<?php

declare(strict_types=1);

require_once __DIR__ . '/../vendor/autoload.php';

use Workerman\Events\Event;
use Workerman\Kcp\KcpCrypto;
use Workerman\KcpGateway\KcpGateway;
use Workerman\Protocols\Frame;
use Workerman\Worker;

if (extension_loaded('event')) {
    Worker::$eventLoopClass = Event::class;
}

$listen = getenv('KCP_LISTEN') ?: 'udp://[::]:9000';
$gateway = new KcpGateway($listen);
$gateway->count = max(1, (int)(getenv('WORKERS') ?: 4));
$gateway->reusePort = DIRECTORY_SEPARATOR !== '\\';
$gateway->protocol = Frame::class;
$gateway->lanIp = getenv('LAN_IP') ?: gethostbyname(gethostname() ?: '127.0.0.1');
$gateway->lanListenIp = getenv('LAN_LISTEN_IP') ?: '0.0.0.0';
$gateway->startPort = (int)(getenv('START_PORT') ?: 2900);
$gateway->registerAddress = getenv('REGISTER_ADDR') ?: '127.0.0.1:1236';
$gateway->secretKey = getenv('GW_SECRET') ?: 'change-me-secret';

$pass = getenv('CRYPTO_PASS') ?: 'demo-pass';
$salt = getenv('CRYPTO_SALT') ?: 'demo-salt';
$key = KcpCrypto::pbkdf2Key($pass, $salt, 1024, 32);

$gateway->kcp
    ->setMtu(1400)
    ->setNoDelay(true, 20, 2, true)
    ->setWindowSize(256, 256)
    ->setAckNoDelay(true)
    ->setFec((int)(getenv('FEC_DS') ?: 4), (int)(getenv('FEC_PS') ?: 2))
    ->setCrypto(KcpCrypto::MODE_AES_GCM, $key)
    ->setReadBuffer(4194304)
    ->setWriteBuffer(4194304)
    ->setIdleTimeout((float)(getenv('IDLE_TIMEOUT') ?: 30.0));

Worker::runAll();
