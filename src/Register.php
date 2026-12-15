<?php

declare(strict_types=1);

namespace Workerman\KcpGateway;

use Workerman\Connection\TcpConnection;
use Workerman\KcpGateway\Lib\RegisterClient;
use Workerman\Timer;
use Workerman\Worker;
use function array_values;
use function hash_equals;
use function is_array;
use function is_string;
use function json_decode;
use function json_encode;
use function trim;

/**
 * 轻量服务发现中心（对齐 GatewayWorker Register）。
 *
 * 职责：
 * - 接收 KcpGateway 上报的内网地址（lanIp:lanPort），维护实时在线列表；
 * - 当 Gateway 上下线时，立即向所有已连接的 BusinessWorker 广播最新地址列表；
 * - 响应外部 Gateway 客户端（PHP-FPM / Webman / CLI）的一次性地址查询（get_addresses）。
 */
class Register extends Worker
{
    public string $secretKey = '';
    public float $authTimeout = 10.0;

    /** @var array<int, string> connId => "lanIp:lanPort" */
    protected array $gatewayAddresses = [];

    /** @var array<int, TcpConnection> connId => BusinessWorker connection */
    protected array $workerConnections = [];

    /** @var ?callable */
    private $userOnWorkerStart = null;

    public function __construct(string $socketName = 'text://0.0.0.0:1236', array $contextOption = [])
    {
        parent::__construct($socketName, $contextOption);
        $this->name = 'KcpRegister';
        $this->count = 1;
        $this->reloadable = false;
    }

    public function run(): void
    {
        $this->userOnWorkerStart = $this->onWorkerStart;
        $this->onWorkerStart = [$this, 'handleWorkerStart'];
        $this->onConnect = [$this, 'handleConnect'];
        $this->onMessage = [$this, 'handleMessage'];
        $this->onClose = [$this, 'handleClose'];
        parent::run();
    }

    /**
     * @return list<string>
     */
    public function getGatewayAddresses(): array
    {
        return array_values(array_unique($this->gatewayAddresses));
    }

    public function handleWorkerStart(Worker $worker): void
    {
        if ($this->userOnWorkerStart !== null) {
            ($this->userOnWorkerStart)($worker);
        }
    }

    public function handleConnect(TcpConnection $connection): void
    {
        $connection->kcpGwAuthed = false;
        $connection->kcpGwRole = '';
        $connection->kcpGwAuthTimer = Timer::delay($this->authTimeout, static function () use ($connection): void {
            if (empty($connection->kcpGwAuthed)) {
                $connection->close();
            }
        });
    }

    public function handleMessage(TcpConnection $connection, string $raw): void
    {
        $data = json_decode(trim($raw), true);
        if (!is_array($data) || !isset($data['event']) || !is_string($data['event'])) {
            $connection->close();
            return;
        }

        $event = $data['event'];
        if ($event === 'ping') {
            if (isset($connection->context->watchdog)) {
                $connection->context->lastSeen = hrtime(true);
                $connection->send('{"event":"pong"}');
            }
            return;
        }
        if (!empty($connection->kcpGwAuthed)) {
            $connection->close();
            return;
        }

        if ($this->secretKey !== '') {
            $provided = is_string($data['secret_key'] ?? null) ? $data['secret_key'] : '';
            if (!hash_equals($this->secretKey, $provided)) {
                $connection->close();
                return;
            }
        }

        if (!empty($connection->kcpGwAuthTimer)) {
            Timer::del((int)$connection->kcpGwAuthTimer);
            $connection->kcpGwAuthTimer = 0;
        }
        $connection->kcpGwAuthed = true;

        $period = (float)($data['heartbeat'] ?? 0);
        if ($period > 0 && ($event === 'gateway_connect' || $event === 'worker_connect')) {
            $connection->context->lastSeen = hrtime(true);
            $connection->send('{"event":"pong"}');
            $connection->context->watchdog = Timer::repeat(max(1.0, $period), static function () use ($connection, $period): void {
                if (hrtime(true) - $connection->context->lastSeen > 3e9 * $period) {
                    $connection->destroy();
                }
            });
        }

        switch ($event) {
            case 'gateway_connect':
                $address = is_string($data['address'] ?? null) ? trim($data['address']) : '';
                if (!RegisterClient::isGatewayAddress($address)) {
                    $connection->close();
                    return;
                }
                $connection->kcpGwRole = 'gateway';
                $this->gatewayAddresses[$connection->id] = $address;
                $this->broadcastAddresses();
                break;

            case 'worker_connect':
                $connection->kcpGwRole = 'worker';
                $this->workerConnections[$connection->id] = $connection;
                $this->broadcastAddresses($connection);
                break;

            case 'get_addresses':
                // One-shot query from external Gateway client (PHP-FPM / Webman / CLI)
                $this->broadcastAddresses($connection);
                break;

            default:
                $connection->close();
                break;
        }
    }

    public function handleClose(TcpConnection $connection): void
    {
        if (!empty($connection->kcpGwAuthTimer)) {
            Timer::del((int)$connection->kcpGwAuthTimer);
            $connection->kcpGwAuthTimer = 0;
        }
        if (isset($connection->context->watchdog)) {
            Timer::del($connection->context->watchdog);
        }
        if (isset($this->gatewayAddresses[$connection->id])) {
            unset($this->gatewayAddresses[$connection->id]);
            $this->broadcastAddresses();
        }
        unset($this->workerConnections[$connection->id]);
    }

    protected function broadcastAddresses(?TcpConnection $target = null): void
    {
        $payload = json_encode([
            'event' => 'broadcast_addresses',
            'addresses' => $this->getGatewayAddresses(),
        ], JSON_UNESCAPED_SLASHES);

        if ($target !== null) {
            $target->send($payload);
            return;
        }
        foreach ($this->workerConnections as $conn) {
            $conn->send($payload);
        }
    }
}
