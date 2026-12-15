<?php

declare(strict_types=1);

require __DIR__ . '/bootstrap.php';
require __DIR__ . '/process_helpers.php';

use Workerman\Events\Select;
use Workerman\Kcp\AsyncKcpConnection;
use Workerman\Kcp\KcpConnection;
use Workerman\KcpGateway\Gateway;

function startNode(string $name, string $body): void
{
    global $autoload, $tmpDirExport, $secretExport, $registers;
    $list = var_export($registers, true);
    $head = <<<PHP
<?php
require {$autoload};
use Workerman\Worker;
use Workerman\KcpGateway\{BusinessWorker, KcpGateway, Register};
Worker::\$logFile = {$tmpDirExport} . '/{$name}.log';
Worker::\$pidFile = {$tmpDirExport} . '/{$name}.pid';
\$secret = {$secretExport};
\$registers = {$list};

PHP;
    spawnPhp($head . $body . "\nWorker::runAll();", $name);
}

function eventually(callable $condition, string $description): void
{
    $end = microtime(true) + 5;
    do {
        if ($condition()) {
            check(true, $description);
            return;
        }
        usleep(50000);
    } while (microtime(true) < $end);
    check(false, $description);
}

$registers = ["127.0.0.1:$regPort", '127.0.0.1:' . ($regPort + 1)];
$gateways = ["127.0.0.1:$gwLanPort", '127.0.0.1:' . ($gwLanPort + 1)];
Gateway::$secretKey = $secret;
Gateway::$registerAddress = $registers;
Gateway::$addressCacheTtl = 0;
Gateway::$rpcTimeout = 0.5;
$startRegister = static function (int $i, bool $delayed = false) use ($regPort): void {
    $delay = $delayed ? 'true' : 'false';
    startNode("reg$i", <<<PHP
\$reg = new class("text://{\$registers[$i]}") extends Register {
    public function handleMessage(Workerman\Connection\TcpConnection \$connection, string \$raw): void
    {
        if ($delay && (json_decode(\$raw, true)['event'] ?? '') === 'gateway_connect') {
            Workerman\Timer::delay(1.0, fn () => parent::handleMessage(\$connection, \$raw));
            return;
        }
        parent::handleMessage(\$connection, \$raw);
    }
};
\$reg->secretKey = \$secret;
PHP);
    check(waitTcpReady($regPort + $i), "Register $i ready");
};
$startRegister(0);
$startRegister(1);

foreach ([0, 1] as $i) {
    $udp = $kcpPort + $i;
    $tcp = $gwLanPort + $i;
    startNode("gw$i", <<<PHP
\$gw = new KcpGateway('udp://127.0.0.1:$udp');
\$gw->lanListenIp = '127.0.0.1';
\$gw->startPort = $tcp;
\$gw->registerAddress = \$registers;
\$gw->secretKey = \$secret;
\$gw->pingInterval = 0.25;
PHP);
    check(waitTcpReady($tcp), "Gateway $i ready");
    startNode("biz$i", <<<PHP
require $eventsFile;
\$bw = new BusinessWorker();
\$bw->eventHandler = Workerman\KcpGateway\Tests\TestEvents::class;
\$bw->registerAddress = implode(',', \$registers);
\$bw->secretKey = \$secret;
\$bw->pingInterval = 0.25;
PHP);
}

$ready = static function (): bool {
    $stats = Gateway::getGatewaySnmp();
    return count($stats) === 2 && array_column($stats, 'businessWorkers') === [2, 2];
};
eventually($ready, 'Two authenticated workers per gateway');
foreach ($registers as $register) {
    Gateway::$registerAddress = $register;
    eventually($ready, "Both gateways on $register");
}
Gateway::$registerAddress = $registers;
check(count(Gateway::getAllGatewayAddresses()) === 2, 'Two sources, no duplicate addresses');

$loop = new Select();
$clients = $messages = $ids = [];
foreach ([0, 1] as $i) {
    $client = new AsyncKcpConnection('udp://127.0.0.1:' . ($kcpPort + $i));
    $client->onMessage = static function (KcpConnection $c, string $data) use (&$messages, &$ids, $i): void {
        $messages[$i][] = $data;
        if (str_starts_with($data, 'WELCOME:')) {
            $ids[$i] = explode(':', $data)[1];
        }
    };
    $client->connect($loop);
    $client->send('BIND:alice');
    $client->send('JOIN:room-1');
    $clients[$i] = $client;
}
$loop->delay(0.5, static function () use (&$ids, $gateways): void {
    check(count($ids) === 2 && Gateway::getAllClientCount() === 2, 'Two online across endpoints');
    check(Gateway::getClientCountByGroup('room-1') === 2, 'Group total not double counted');
    check(count(Gateway::getClientIdByUid('alice')) === 2, 'UID lookup across endpoints');
    Gateway::sendToUid('alice', 'ALL-DEVICES');
    Gateway::sendToGroup('room-1', 'EXCLUDE', [$ids[0]]);
    Gateway::$routeResolver = static fn ($kind, $keys, $all) => [$gateways[1], $gateways[1]];
    Gateway::sendToGroup('room-1', 'ROUTED');
    Gateway::$routeResolver = static fn () => ['127.0.0.1:1'];
    Gateway::sendToUid('alice', 'FALLBACK');
    Gateway::$routeResolver = null;
});
$loop->delay(0.9, static function () use ($clients): void {
    stopProc('reg0');
    check(Gateway::getAllClientCount() === 2, 'External queries survive loss of one Register');
    check(Gateway::getLastQueryFailures() === [], 'Both gateways answered');
    foreach ($clients as $client) {
        $client->send('ASYNC');
    }
});
$loop->delay(1.7, static function () use ($clients, $startRegister): void {
    stopProc('reg1');
    foreach ($clients as $client) {
        $client->send('NO-REGISTER');
    }
    $startRegister(0, true);
});
$loop->delay(3.4, static function () use ($clients): void {
    foreach ($clients as $client) {
        $client->send('RECOVER');
    }
});
$loop->delay(4.8, static fn () => $loop->stop());
$loop->run();

foreach ($clients as $i => $client) {
    $counts = array_count_values($messages[$i]);
    foreach (['ALL-DEVICES', 'FALLBACK', 'ASYNC-COUNT:2:0', 'ASYNC-GROUP:2:0', 'ASYNC-SNMP:2:0',
        'ASYNC-UID:2:0', 'ECHO:NO-REGISTER', 'ECHO:RECOVER'] as $msg) {
        check(($counts[$msg] ?? 0) === 1, "client $i expected exactly one $msg");
    }
    check(($counts['EXCLUDE'] ?? 0) === $i && ($counts['ROUTED'] ?? 0) === $i, "client $i exclusion and subset");
    $client->close();
}
AsyncKcpConnection::resetSchedulers();
eventually($ready, 'New Register rediscovered both gateways and workers');
stopProc('biz0');
eventually(static fn () => array_column(Gateway::getGatewaySnmp(), 'businessWorkers') === [1, 1],
    'Disconnected worker removed on both gateways');

// Force a stale cached address. A missing node must be distinguishable from a zero count.
Gateway::$addressCacheTtl = 10;
stopProc('gw1');
check(count(Gateway::getGatewaySnmp()) === 1 && Gateway::getLastQueryFailures() === [$gateways[1]],
    'Partial results include failed endpoint');
// Linux fork must load a changed Events class, not just spawn a new PID.
if (function_exists('posix_kill') && defined('SIGUSR1')) {
    $writeEvents = static function (string $version) use ($tmpDir): void {
        $code = <<<PHP
<?php
class Events {
    public static function onWorkerStart(): void {
        file_put_contents(__DIR__ . '/build.txt', '$version');
    }
}
PHP;
        file_put_contents($tmpDir . '/Events.php', $code);
    };
    $writeEvents('release-one');
    $script = file_get_contents(__DIR__ . '/../examples/start_business.php');
    $script = str_replace("require_once __DIR__ . '/../vendor/autoload.php';", <<<PHP
require_once $autoload;
Workerman\Worker::\$pidFile = $tmpDirExport . '/reload.pid';
Workerman\Worker::\$logFile = $tmpDirExport . '/reload.log';
putenv('WORKERS=1');
putenv('REGISTER_ADDR={$registers[0]}');
putenv('GW_SECRET=$secret');
PHP, $script);
    $master = spawnPhp($script, 'reload');
    eventually(static fn () => @file_get_contents($tmpDir . '/build.txt') === 'release-one', 'First business version');
    $writeEvents('release-two-new');
    check(posix_kill(proc_get_status($master)['pid'], SIGUSR1), 'Sent reload signal');
    eventually(static fn () => @file_get_contents($tmpDir . '/build.txt') === 'release-two-new', 'New Events class active');
    echo "[PASS] Business reload picked up changed Events.php\n";
}
echo "[PASS] Multi-Register, multi-Gateway routing, concurrent queries and recovery ($assertions assertions)\n";
