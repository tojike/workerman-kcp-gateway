<?php

declare(strict_types=1);

use Workerman\KcpGateway\Gateway;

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
