<?php

declare(strict_types=1);

namespace Workerman\KcpGateway\Lib;

use Closure;
use InvalidArgumentException;
use Workerman\Connection\AsyncTcpConnection;
use Workerman\Timer;

/** 一个进程同时连接每个 Register。仅合并当前连接收到的完整快照。 */
final class RegisterClient
{
    /** @var array<string, AsyncTcpConnection> */
    private array $connections = [];
    /** @var array<string, int> */
    private array $reconnects = [];
    /** @var array<string, list<string>> */
    private array $snapshots = [];

    /** @param ?Closure(?array):void $onAddresses null 快照表示所有来源均不可用 */
    public function __construct(
        private readonly array $hello,
        private readonly float $pingInterval,
        private readonly ?Closure $onAddresses = null
    ) {
    }

    /** @return list<string> */
    public static function addresses(string|array $config): array
    {
        $result = [];
        foreach (is_string($config) ? explode(',', $config) : $config as $value) {
            $address = is_string($value) ? trim($value) : '';
            if (!preg_match('/^(?:[a-z0-9._-]+|\[[a-f0-9:]+\]):([0-9]{1,5})$/iD', $address, $m)
                || (int)$m[1] < 1 || (int)$m[1] > 65535) {
                throw new InvalidArgumentException("Invalid Register address: {$address}");
            }
            $result[$address] = true;
        }
        if (!$result) {
            throw new InvalidArgumentException('At least one Register address is required');
        }
        return array_keys($result);
    }

    public static function isGatewayAddress(string $address): bool
    {
        return preg_match('/^([0-9.]+):([1-9][0-9]{0,4})$/D', $address, $parts)
            && ip2long($parts[1]) !== false && (int)$parts[2] <= 65535;
    }

    /** @return ?list<string> 忽略不完整的快照，避免意外摘除全部节点。 */
    public static function snapshot(array $packet): ?array
    {
        if (($packet['event'] ?? '') !== 'broadcast_addresses' || !is_array($packet['addresses'] ?? null)) {
            return null;
        }
        $result = [];
        foreach ($packet['addresses'] as $address) {
            if (!is_string($address) || !self::isGatewayAddress($address)) {
                return null;
            }
            $result[$address] = true;
        }
        return array_keys($result);
    }

    public function start(string|array $addresses): void
    {
        foreach (self::addresses($addresses) as $address) {
            $this->connect($address);
        }
    }

    public function stop(): void
    {
        foreach ($this->reconnects as $timer) {
            Timer::del($timer);
        }
        $connections = $this->connections;
        $this->connections = $this->reconnects = $this->snapshots = [];
        foreach ($connections as $conn) {
            $conn->destroy();
        }
    }

    private function connect(string $address): void
    {
        $conn = new AsyncTcpConnection("text://{$address}");
        $this->connections[$address] = $conn;
        $timer = Timer::delay(5.0, $conn->destroy(...));
        $conn->onConnect = function (AsyncTcpConnection $c) use (&$timer): void {
            Timer::del($timer);
            $timer = 0;
            if ($this->pingInterval > 0) {
                $timer = Timer::repeat($this->pingInterval, function () use ($c): void {
                    // 老版本 Register 不发 pong，仅对声明支持的节点启用超时判断。
                    if (isset($c->context->lastSeen) && hrtime(true) - $c->context->lastSeen > 3e9 * $this->pingInterval) {
                        $c->destroy();
                        return;
                    }
                    $c->send('{"event":"ping"}');
                });
            }
            $c->send(json_encode($this->hello + ['heartbeat' => $this->pingInterval], JSON_UNESCAPED_SLASHES));
        };
        $conn->onMessage = function (AsyncTcpConnection $c, string $raw) use ($address): void {
            $data = json_decode($raw, true);
            if (!is_array($data)) {
                return;
            }
            if (($data['event'] ?? '') === 'pong') {
                $c->context->lastSeen = hrtime(true);
                return;
            }
            if ($this->onAddresses && ($list = self::snapshot($data)) !== null) {
                $this->snapshots[$address] = $list;
                $this->publish();
            }
        };
        $conn->onClose = function () use ($address, &$timer): void {
            if ($timer) {
                Timer::del($timer);
            }
            if (!isset($this->connections[$address])) {
                return;
            }
            unset($this->connections[$address]);
            if (isset($this->snapshots[$address])) {
                unset($this->snapshots[$address]);
                $this->publish();
            }
            $this->reconnects[$address] = Timer::delay(mt_rand(750, 1250) / 1000, function () use ($address): void {
                unset($this->reconnects[$address]);
                $this->connect($address);
            });
        };
        $conn->onError = static function (): void {};
        $conn->connect();
    }

    private function publish(): void
    {
        $addresses = [];
        foreach ($this->snapshots as $snapshot) {
            foreach ($snapshot as $address) {
                $addresses[$address] = true;
            }
        }
        ($this->onAddresses)($this->snapshots ? array_keys($addresses) : null);
    }
}
