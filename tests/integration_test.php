<?php

declare(strict_types=1);

require_once __DIR__ . '/bootstrap.php';

use Workerman\Events\Select;
use Workerman\Kcp\AsyncKcpConnection;
use Workerman\Kcp\KcpConfig;
use Workerman\Kcp\KcpConnection;
use Workerman\Kcp\KcpCrypto;
use Workerman\KcpGateway\Gateway;

/**
 * 全链路多进程实网集成测试（Windows & Linux 通用）：
 * 拉起独立的 Register、KcpGateway（AES-256-GCM + FEC 4:2 + Frame）与 BusinessWorker 子进程，
 * 使用真实 AsyncKcpConnection 客户端验证全套功能、外部跨进程推送与 Gateway 重启 epoch 防串号。
 */

$assertions = 0;
function check(bool $cond, string $msg): void
{
    global $assertions;
    $assertions++;
    if (!$cond) {
        fwrite(STDERR, "[FAIL] {$msg}\n");
        cleanup();
        exit(1);
    }
}

$tmpDir = sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'kcp_gw_test_' . getmypid();
@mkdir($tmpDir, 0777, true);
$eventLog = $tmpDir . DIRECTORY_SEPARATOR . 'events.log';

$regPort = random_int(32000, 35000);
$gwLanPort = $regPort + 10;
$kcpPort = $regPort + 20;
$secret = 'test-secret-' . random_int(1000, 9999);

$procs = [];
function spawnPhp(string $code, string $name): mixed
{
    global $procs, $tmpDir;
    $script = $tmpDir . DIRECTORY_SEPARATOR . "{$name}.php";
    file_put_contents($script, $code);
    $cmd = [PHP_BINARY, $script, 'start'];
    $logOut = $tmpDir . DIRECTORY_SEPARATOR . "{$name}.out.log";
    $desc = [
        0 => ['pipe', 'r'],
        1 => ['file', $logOut, 'w'],
        2 => ['file', $logOut, 'a'],
    ];
    $p = proc_open($cmd, $desc, $pipes);
    if (!is_resource($p)) {
        fwrite(STDERR, "[FATAL] Failed to spawn {$name}\n");
        exit(1);
    }
    @fclose($pipes[0]);
    $procs[$name] = $p;
    return $p;
}

function stopProc(string $name): void
{
    global $procs;
    if (isset($procs[$name]) && is_resource($procs[$name])) {
        @proc_terminate($procs[$name]);
        usleep(200_000);
        @proc_close($procs[$name]);
        unset($procs[$name]);
    }
}

function cleanup(): void
{
    global $procs, $tmpDir;
    foreach (array_keys($procs) as $name) {
        stopProc($name);
    }
    Gateway::clearCache();
    foreach (glob($tmpDir . DIRECTORY_SEPARATOR . '*') ?: [] as $f) {
        @unlink($f);
    }
    @rmdir($tmpDir);
}
register_shutdown_function('cleanup');

function waitTcpReady(int $port, float $timeoutSec = 5.0): bool
{
    $deadline = microtime(true) + $timeoutSec;
    while (microtime(true) < $deadline) {
        $s = @stream_socket_client("tcp://127.0.0.1:{$port}", $e1, $e2, 0.2);
        if (is_resource($s)) {
            @fclose($s);
            return true;
        }
        usleep(50_000);
    }
    return false;
}

$autoload = var_export(realpath(__DIR__ . '/../vendor/autoload.php'), true);
$eventsFile = var_export(realpath(__DIR__ . '/fixtures/TestEvents.php'), true);
$eventLogExport = var_export($eventLog, true);
$secretExport = var_export($secret, true);
$tmpDirExport = var_export($tmpDir, true);

// 1. Spawn Register
spawnPhp(<<<PHP
<?php
require_once {$autoload};
use Workerman\KcpGateway\Register;
use Workerman\Worker;
Worker::\$pidFile = {$tmpDirExport} . '/reg.pid';
Worker::\$logFile = {$tmpDirExport} . '/reg.workerman.log';
\$reg = new Register('text://127.0.0.1:{$regPort}');
\$reg->secretKey = {$secretExport};
Worker::runAll();
PHP, 'register');

check(waitTcpReady($regPort), "Register started on 127.0.0.1:{$regPort}");

// 2. Helper to spawn KcpGateway
$spawnGateway = static function (string $procName = 'gateway') use ($autoload, $tmpDirExport, $regPort, $gwLanPort, $kcpPort, $secretExport): void {
    spawnPhp(<<<PHP
<?php
require_once {$autoload};
use Workerman\Kcp\KcpCrypto;
use Workerman\KcpGateway\KcpGateway;
use Workerman\Protocols\Frame;
use Workerman\Worker;
Worker::\$pidFile = {$tmpDirExport} . '/{$procName}.pid';
Worker::\$logFile = {$tmpDirExport} . '/{$procName}.workerman.log';
\$gw = new KcpGateway('udp://127.0.0.1:{$kcpPort}');
\$gw->count = 1;
\$gw->protocol = Frame::class;
\$gw->lanIp = '127.0.0.1';
\$gw->lanListenIp = '127.0.0.1';
\$gw->startPort = {$gwLanPort};
\$gw->registerAddress = '127.0.0.1:{$regPort}';
\$gw->secretKey = {$secretExport};
\$key = KcpCrypto::pbkdf2Key('gw-pass', 'gw-salt', 1024, 32);
\$gw->kcp->setNoDelay(true, 10, 2, true)->setWindowSize(256, 256)->setAckNoDelay(true)->setFec(4, 2)->setCrypto(KcpCrypto::MODE_AES_GCM, \$key);
Worker::runAll();
PHP, $procName);
};

$spawnGateway('gateway1');
check(waitTcpReady($gwLanPort), "KcpGateway internal TCP started on 127.0.0.1:{$gwLanPort}");

// 3. Spawn BusinessWorker
spawnPhp(<<<PHP
<?php
require_once {$autoload};
require_once {$eventsFile};
use Workerman\KcpGateway\BusinessWorker;
use Workerman\KcpGateway\Tests\TestEvents;
use Workerman\Worker;
Worker::\$pidFile = {$tmpDirExport} . '/biz.pid';
Worker::\$logFile = {$tmpDirExport} . '/biz.workerman.log';
TestEvents::\$logFile = {$eventLogExport};
\$bw = new BusinessWorker();
\$bw->count = 1;
\$bw->registerAddress = '127.0.0.1:{$regPort}';
\$bw->secretKey = {$secretExport};
\$bw->eventHandler = TestEvents::class;
Worker::runAll();
PHP, 'business');

// Wait until BusinessWorker has connected to Register & Gateway
usleep(700_000);

// Configure external Gateway client in this test runner process
Gateway::$registerAddress = "127.0.0.1:{$regPort}";
Gateway::$secretKey = $secret;
Gateway::$addressCacheTtl = 0.0;

$gwList = Gateway::getAllGatewayAddresses();
check($gwList === ["127.0.0.1:{$gwLanPort}"], 'External Gateway::getAllGatewayAddresses() discovered KcpGateway');

// Helper to create an AsyncKcpConnection
$makeClient = static function () use ($kcpPort): AsyncKcpConnection {
    $cfg = (new KcpConfig())
        ->setNoDelay(true, 10, 2, true)
        ->setWindowSize(256, 256)
        ->setAckNoDelay(true)
        ->setFec(4, 2)
        ->setCrypto(KcpCrypto::MODE_AES_GCM, KcpCrypto::pbkdf2Key('gw-pass', 'gw-salt', 1024, 32));
    return new AsyncKcpConnection("udp://127.0.0.1:{$kcpPort}", $cfg);
};

// ==================== E2E Scenario 1: Multi-client KCP + OOB + UID + Group + External Push ====================
$loop = new Select();
$c1 = $makeClient();
$c2 = $makeClient();
$c3 = $makeClient();

$rx1 = []; $rx2 = []; $rx3 = [];
$oob1 = []; $oob2 = []; $oob3 = [];
$cid1 = ''; $cid2 = ''; $cid3 = '';

$onMsgFactory = static function (array &$rx, string &$cidRef) {
    return static function (KcpConnection $c, string $data) use (&$rx, &$cidRef): void {
        if (str_starts_with($data, 'WELCOME:') && $cidRef === '') {
            $parts = explode(':', $data);
            $cidRef = $parts[1] ?? '';
        }
        $rx[] = $data;
    };
};

$c1->onMessage = $onMsgFactory($rx1, $cid1);
$c2->onMessage = $onMsgFactory($rx2, $cid2);
$c3->onMessage = $onMsgFactory($rx3, $cid3);
$c1->onOob = static function (KcpConnection $c, string $p) use (&$oob1): void { $oob1[] = $p; };
$c2->onOob = static function (KcpConnection $c, string $p) use (&$oob2): void { $oob2[] = $p; };
$c3->onOob = static function (KcpConnection $c, string $p) use (&$oob3): void { $oob3[] = $p; };

$c1->connect($loop);
$c2->connect($loop);
$c3->connect($loop);

// Trigger KCP handshakes (first reliable frame creates server session -> fires onConnect -> sends WELCOME)
$c1->send('BIND:alice');
$c2->send('BIND:alice'); // Multi-device: second client bound to same uid 'alice'
$c3->send('BIND:bob');

// Drive steps via timers on Select loop
$loop->delay(0.35, static function () use ($c1, $c2, $c3): void {
    // Join room 'room-1' for all 3 clients, set context, test FIFO order, test OOB
    $c1->send('JOIN:room-1');
    $c2->send('JOIN:room-1');
    $c3->send('JOIN:room-1');
    $c1->send('CTXSET:role=leader');
    $c1->send('WHOAMI');
    for ($i = 1; $i <= 5; $i++) {
        $c1->send("SEQ-{$i}");
    }
    $c1->sendOob('fast-ping');
});

$loop->delay(0.70, static function () use ($c1, $c3): void {
    $c1->send('CTXGET');
    $c1->send('GROUP:room-1:hello-room');   // excludes c1 -> c2 & c3 receive
    $c3->send('UID:alice:dm-from-bob');     // both c1 & c2 receive
    $c1->sendOob('OOBGRP:room-1:tick-99');  // excludes c1 -> c2 & c3 receive OOB
});

$extChecksDone = false;
$loop->delay(1.10, static function () use (&$cid1, &$cid2, &$cid3, &$extChecksDone): void {
    check($cid1 !== '' && $cid2 !== '' && $cid3 !== '', 'All 3 clients received WELCOME with valid client_id');
    check(Gateway::isOnline($cid1) && Gateway::isOnline($cid2) && Gateway::isOnline($cid3), 'Gateway::isOnline true for all 3 clients');
    check(Gateway::isUidOnline('alice') && Gateway::isUidOnline('bob') && !Gateway::isUidOnline('nobody'), 'Gateway::isUidOnline accurate');

    $aliceCids = Gateway::getClientIdByUid('alice');
    sort($aliceCids);
    $expectedAlice = [$cid1, $cid2];
    sort($expectedAlice);
    check($aliceCids === $expectedAlice, 'Multi-device getClientIdByUid returns both alice sessions');
    check(Gateway::getUidByClientId($cid3) === 'bob', 'getUidByClientId returns bob');
    check(Gateway::getClientCountByGroup('room-1') === 3, 'getClientCountByGroup(room-1) === 3');
    check(Gateway::getAllClientCount() === 3, 'getAllClientCount() === 3');

    $info1 = Gateway::getClientInfo($cid1);
    check($info1 !== null && $info1['uid'] === 'alice' && in_array('room-1', $info1['groups'], true) && $info1['conv'] > 0, 'getClientInfo returns conv/uid/groups');
    check(($info1['context']['role'] ?? '') === 'leader', 'Gateway::setContext / getClientInfo context synced');
    check(Gateway::getContext($cid1) === ['role' => 'leader'], 'Gateway::getContext returns expected KV');

    $snmpAll = Gateway::getGatewaySnmp();
    check(count($snmpAll) === 1, 'getGatewaySnmp returns 1 active gateway');
    $firstSnmp = array_values($snmpAll)[0];
    check(($firstSnmp['sessions'] ?? 0) === 3 && ($firstSnmp['inPkts'] ?? 0) > 0 && ($firstSnmp['inCsumErrors'] ?? -1) === 0, 'SNMP snapshot reports 3 sessions, >0 inPkts, 0 csumErrors');

    // External push from outside BusinessWorker (simulating PHP-FPM / Webman)
    check(Gateway::sendToClient($cid3, 'EXT-DIRECT-BOB'), 'External Gateway::sendToClient returns true');
    Gateway::sendToUid('alice', 'EXT-UID-ALICE');
    Gateway::sendOobToUid('bob', 'EXT-OOB-BOB');
    Gateway::sendToAll('EXT-BROADCAST', null, [$cid2]); // c1 & c3 receive, c2 excluded
    $extChecksDone = true;
});

$loop->delay(1.55, static function () use (&$cid2, &$cid3, $c2): void {
    // Test ungroup + closeClient (with final data on c3, and clean silent close on c2)
    Gateway::ungroup('room-1');
    check(Gateway::getClientCountByGroup('room-1') === 0, 'Gateway::ungroup clears group count to 0');
    check(Gateway::closeClient($cid3, 'BYE-BOB'), 'External Gateway::closeClient with final data returns true');
    $c2->close();
    check(Gateway::closeClient($cid2), 'External Gateway::closeClient without final data returns true');
});

$loop->delay(1.90, static function () use ($loop): void {
    $loop->stop();
});

$loop->run();

check($extChecksDone, 'External checks block executed');
check(in_array('BOUND:alice', $rx1, true) && in_array('BOUND:alice', $rx2, true) && in_array('BOUND:bob', $rx3, true), 'All clients received BOUND replies');
check(in_array('CTX:{"role":"leader"}', $rx1, true), 'In-process BusinessWorker Gateway::getContext works');
check(in_array("ME:{$cid1}@127.0.0.1:{$gwLanPort}", $rx1, true), 'Context::$clientId & $gatewayAddress populated in onMessage');

// Verify strict FIFO ordering of SEQ-1..SEQ-5 (sticky routing guarantee)
$seqs = array_values(array_filter($rx1, static fn (string $m): bool => str_starts_with($m, 'ECHO:SEQ-')));
check($seqs === ['ECHO:SEQ-1', 'ECHO:SEQ-2', 'ECHO:SEQ-3', 'ECHO:SEQ-4', 'ECHO:SEQ-5'], 'Sticky routing preserved strict FIFO order SEQ-1..SEQ-5');

check(!in_array('GRP[room-1]:hello-room', $rx1, true) && in_array('GRP[room-1]:hello-room', $rx2, true) && in_array('GRP[room-1]:hello-room', $rx3, true), 'sendToGroup delivered to c2 & c3 and excluded c1');
check(in_array('DM[alice]:dm-from-bob', $rx1, true) && in_array('DM[alice]:dm-from-bob', $rx2, true), 'sendToUid delivered to both alice connections');
check(in_array('OOB:fast-ping', $oob1, true), 'KCP OOB roundtrip through BusinessWorker succeeded');
check(!in_array('OOBGRP[room-1]:tick-99', $oob1, true) && in_array('OOBGRP[room-1]:tick-99', $oob2, true) && in_array('OOBGRP[room-1]:tick-99', $oob3, true), 'sendOobToGroup delivered to c2 & c3 and excluded c1');

check(in_array('EXT-DIRECT-BOB', $rx3, true), 'External sendToClient delivered');
check(in_array('EXT-UID-ALICE', $rx1, true) && in_array('EXT-UID-ALICE', $rx2, true), 'External sendToUid delivered to both devices');
check(in_array('EXT-OOB-BOB', $oob3, true), 'External sendOobToUid delivered');
check(in_array('EXT-BROADCAST', $rx1, true) && !in_array('EXT-BROADCAST', $rx2, true) && in_array('EXT-BROADCAST', $rx3, true), 'External sendToAll honored excludeClientId');
check(in_array('BYE-BOB', $rx3, true), 'closeClient delivered final payload before closing');
check(!Gateway::isOnline($cid3) && !Gateway::isOnline($cid2), 'Closed clients c2 & c3 report isOnline === false');
check(Gateway::isOnline($cid1), 'Remaining client c1 is still online');
// Note: c3's trailing KCP ACK for BYE-BOB may open an idle session until idleTimeout; c2 closed cleanly -> <= 2
$cntAfterClose = Gateway::getAllClientCount();
check($cntAfterClose <= 2, "Remaining active client count dropped after close (got {$cntAfterClose})");

$c1->close();
$c2->close();
$c3->close();
AsyncKcpConnection::resetSchedulers();
echo "[PASS] E2E: Register + KcpGateway + BusinessWorker + KCP/OOB/UID/Group/Context/SNMP/External Push\n";

// ==================== E2E Scenario 2: Gateway Restart Stale client_id Epoch Guard ====================
$staleCid1 = $cid1;
stopProc('gateway1');
usleep(300_000);
Gateway::clearCache();
$spawnGateway('gateway2');
check(waitTcpReady($gwLanPort), 'Restarted KcpGateway came back online on same port');
usleep(700_000);

// Connect a brand-new client which will also get connId=1 on the restarted Gateway (different epoch!)
$loop2 = new Select();
$cNew = $makeClient();
$rxNew = [];
$newCid = '';
$cNew->onMessage = $onMsgFactory($rxNew, $newCid);
$cNew->connect($loop2);
$cNew->send('HELLO-AFTER-RESTART');

$loop2->delay(0.45, static function () use ($staleCid1, &$newCid): void {
    check($newCid !== '' && $newCid !== $staleCid1, 'New client on restarted Gateway has different client_id (new epoch)');
    check(!Gateway::isOnline($staleCid1), 'Stale client_id from before Gateway restart is offline (epoch guard)');
    check(!Gateway::sendToClient($staleCid1, 'MUST-NOT-LEAK'), 'sendToClient with stale client_id returns false and does not misroute');
    check(Gateway::isOnline($newCid), 'New client_id is online');
});
$loop2->delay(0.75, static fn () => $loop2->stop());
$loop2->run();

check(!in_array('MUST-NOT-LEAK', $rxNew, true), 'New client with connId=1 did NOT receive stale message from previous Gateway epoch');
check(in_array('ECHO:HELLO-AFTER-RESTART', $rxNew, true), 'New client works normally after Gateway restart');
$cNew->close();
AsyncKcpConnection::resetSchedulers();
echo "[PASS] E2E: Gateway restart epoch guard blocks stale client_id misrouting\n";

$eventsText = is_file($eventLog) ? (string)file_get_contents($eventLog) : '';
check(str_contains($eventsText, "close:{$cid3}"), 'BusinessWorker received onClose for closed client');

echo "\nAll integration tests passed! ({$assertions} assertions)\n";
