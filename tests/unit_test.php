<?php

declare(strict_types=1);

require_once __DIR__ . '/bootstrap.php';

use Workerman\Connection\ConnectionInterface;
use Workerman\KcpGateway\Lib\ClientId;
use Workerman\KcpGateway\Lib\Context;
use Workerman\KcpGateway\Lib\Protocol;
use Workerman\KcpGateway\Lib\RegisterClient;

$assertions = 0;

function check(bool $cond, string $msg): void
{
    global $assertions;
    $assertions++;
    if (!$cond) {
        fwrite(STDERR, "[FAIL] {$msg}\n");
        exit(1);
    }
}

function test(string $name, callable $fn): void
{
    $fn();
    echo "[PASS] {$name}\n";
}

final class DummyConnection extends ConnectionInterface
{
    public bool $closed = false;
    public function send(mixed $sendBuffer, bool $raw = false): bool|null { return true; }
    public function getRemoteIp(): string { return '127.0.0.1'; }
    public function getRemotePort(): int { return 12345; }
    public function getRemoteAddress(): string { return '127.0.0.1:12345'; }
    public function getLocalIp(): string { return '127.0.0.1'; }
    public function getLocalPort(): int { return 2900; }
    public function getLocalAddress(): string { return '127.0.0.1:2900'; }
    public function isIpV4(): bool { return true; }
    public function isIpV6(): bool { return false; }
    public function close(mixed $data = null, bool $raw = false): void { $this->closed = true; }
}

test('ClientId: encode/decode roundtrip, 32-bit connId/epoch, validation', function (): void {
    $cid = ClientId::encode('10.20.30.40', 2903, 0x7ABCDEF1, 0x000186A0);
    check(strlen($cid) === ClientId::HEX_LENGTH, 'ClientId hex length is 28');
    check(ClientId::isValid($cid), 'ClientId::isValid returns true');

    $dec = ClientId::decode($cid);
    check($dec !== null, 'ClientId::decode returns array');
    check($dec['ip'] === '10.20.30.40', 'Decoded IPv4 matches');
    check($dec['port'] === 2903, 'Decoded port matches');
    check($dec['address'] === '10.20.30.40:2903', 'Decoded address matches');
    check($dec['epoch'] === 0x7ABCDEF1, 'Decoded 32-bit epoch matches');
    check($dec['connId'] === 100000, 'Decoded 32-bit connId (>65535) matches');

    // Invalid cases
    check(ClientId::decode('') === null, 'Empty string rejected');
    check(ClientId::decode('zzzzzzzzzzzzzzzzzzzzzzzzzzzz') === null, 'Non-hex rejected');
    check(ClientId::decode(substr($cid, 0, 26)) === null, 'Short hex rejected');
    check(ClientId::decode(str_repeat('0', 28)) === null, 'Zero port/epoch/connId rejected');

    $threw = false;
    try {
        ClientId::encode('not-an-ip', 2900, 1, 1);
    } catch (InvalidArgumentException) {
        $threw = true;
    }
    check($threw, 'Invalid IPv4 throws InvalidArgumentException');
});

test('Protocol: binary framing, partial reads, NUL-safe body, oversized guard', function (): void {
    $dummy = new DummyConnection();
    $binaryBody = "\x00\x01\x02\xFFhello\x00world" . random_bytes(1024);
    $ext = '{"uid":"u-42"}';

    $wire = Protocol::encode([
        'cmd' => Protocol::CMD_SEND_OOB_TO_ONE,
        'flags' => Protocol::FLAG_RAW,
        'epoch' => 0x11223344,
        'connId' => 98765,
        'reqId' => 77,
        'ext' => $ext,
        'body' => $binaryBody,
    ], $dummy);

    check(Protocol::input(substr($wire, 0, 10), $dummy) === 0, 'Short header returns 0');
    check(Protocol::input(substr($wire, 0, strlen($wire) - 1), $dummy) === 0, 'Partial body returns 0');
    check(Protocol::input($wire . 'trailing', $dummy) === strlen($wire), 'Complete packet returns exact totalLen');

    $pkt = Protocol::decode($wire, $dummy);
    check($pkt['cmd'] === Protocol::CMD_SEND_OOB_TO_ONE, 'cmd preserved');
    check($pkt['flags'] === Protocol::FLAG_RAW, 'flags preserved');
    check($pkt['epoch'] === 0x11223344, 'epoch preserved');
    check($pkt['connId'] === 98765, 'connId preserved');
    check($pkt['reqId'] === 77, 'reqId preserved');
    check($pkt['ext'] === $ext, 'ext preserved');
    check($pkt['body'] === $binaryBody, 'raw binary body preserved bit-for-bit');
    check(!$dummy->closed, 'Valid packet keeps connection open');

    // Oversized packet must close connection
    $bad = pack('N', Protocol::MAX_PACKAGE_SIZE + 1) . str_repeat("\x00", 20);
    check(Protocol::input($bad, $dummy) === 0, 'Oversized packet returns 0');
    check($dummy->closed, 'Oversized packet closes connection');

    // Undersized totalLen (< HEADER_LEN) must close connection
    $dummy2 = new DummyConnection();
    $badSmall = pack('N', 12) . str_repeat("\x00", 20);
    check(Protocol::input($badSmall, $dummy2) === 0, 'Undersized totalLen returns 0');
    check($dummy2->closed, 'Undersized totalLen closes connection');
});

test('Context: fields & reset', function (): void {
    Context::$clientId = 'abc';
    Context::$gatewayAddress = '127.0.0.1:2900';
    Context::$remoteAddress = '127.0.0.1:50000';
    Context::$localAddress = '127.0.0.1:9000';
    Context::$conv = 1234;
    Context::$uid = 'alice';
    Context::reset();
    check(Context::$uid === null, 'UID reset between events');
    check(Context::$clientId === '' && Context::$conv === 0 && Context::$gatewayAddress === '', 'Context::reset clears all fields');
});

test('Register endpoint normalization and snapshot validation', function (): void {
    $expected = ['reg1:1236', 'reg2:1236'];
    check(RegisterClient::addresses('reg1:1236, reg2:1236,reg1:1236') === $expected, 'Comma-separated addresses');
    check(RegisterClient::addresses($expected) === $expected, 'Array addresses');
    check(RegisterClient::addresses('127.0.0.1:1236') === ['127.0.0.1:1236'], 'Single address');
    $event = ['event' => 'broadcast_addresses'];
    check(RegisterClient::snapshot($event) === null, 'Missing list cannot clear gateways');
    check(RegisterClient::snapshot($event + ['addresses' => []]) === [], 'Explicit empty list accepted');
    check(RegisterClient::snapshot($event + ['addresses' => ['invalid']]) === null, 'Invalid endpoint rejected');
    check(RegisterClient::snapshot($event + ['addresses' => ['10.0.0.1:2900', '10.0.0.1:2900']]) === ['10.0.0.1:2900'], 'Deduplicate endpoints');
});

echo "\nAll unit tests passed! ({$assertions} assertions)\n";
