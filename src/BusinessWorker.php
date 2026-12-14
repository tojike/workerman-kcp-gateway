<?php

declare(strict_types=1);

namespace Workerman\KcpGateway;

use Throwable;
use Workerman\Connection\AsyncTcpConnection;
use Workerman\KcpGateway\Lib\ClientId;
use Workerman\KcpGateway\Lib\Context;
use Workerman\KcpGateway\Lib\Protocol;
use Workerman\Timer;
use Workerman\Worker;
use function array_keys;
use function explode;
use function getmypid;
use function is_array;
use function is_callable;
use function is_string;
use function json_decode;
use function json_encode;
use function method_exists;
use function trim;

/**
 * 业务计算层进程（默认 reloadable = true，允许同步阻塞 DB/HTTP/ORM，热重启不断客户端 KCP 连接）。
 *
 * 自动从 Register 发现集群内全部 KcpGateway 节点并维护持久化内部长连接，
 * 将收到的 KCP 事件派发至用户定义的 $eventHandler（如 Events::onConnect / onMessage / onOob / onClose）。
 */
class BusinessWorker extends Worker
{
    /** Register 服务地址（host:port） */
    public string $registerAddress = '127.0.0.1:1236';

    /** 内部通信密钥 */
    public string $secretKey = '';

    /** 事件处理类名（实现静态方法 onConnect / onMessage / onOob / onClose 等） */
    public string $eventHandler = 'Events';

    /** 内部连接心跳间隔（秒） */
    public float $pingInterval = 25.0;

    /** @var array<string, AsyncTcpConnection> "lanIp:lanPort" => persistent connection */
    protected array $gatewayConnections = [];

    /** @var array<string, true> Register 当前通告的在线 Gateway 地址集合 */
    protected array $knownGateways = [];

    /** @var array<string, int> address => reconnect timerId */
    protected array $gatewayReconnectTimers = [];

    private ?AsyncTcpConnection $registerConnection = null;
    private int $registerPingTimer = 0;
    private int $registerReconnectTimer = 0;
    private int $gatewayPingTimer = 0;
    private string $workerKey = '';

    /** @var ?callable */
    private $userOnWorkerStart = null;

    /** @var ?callable */
    private $userOnWorkerStop = null;

    public function __construct()
    {
        parent::__construct();
        $this->name = 'KcpBusinessWorker';
        $this->reloadable = true;
    }

    /**
     * @return array<string, AsyncTcpConnection>
     */
    public function getGatewayConnections(): array
    {
        return $this->gatewayConnections;
    }

    /**
     * @return list<string>
     */
    public function getKnownGatewayAddresses(): array
    {
        return array_keys($this->knownGateways);
    }

    public function run(): void
    {
        $this->userOnWorkerStart = $this->onWorkerStart;
        $this->userOnWorkerStop = $this->onWorkerStop;

        $this->onWorkerStart = [$this, 'handleWorkerStart'];
        $this->onWorkerStop = [$this, 'handleWorkerStop'];

        parent::run();
    }

    public function handleWorkerStart(Worker $worker): void
    {
        $this->workerKey = "{$this->name}#{$this->id}-" . getmypid();

        Gateway::$registerAddress = $this->registerAddress;
        Gateway::$secretKey = $this->secretKey;
        Gateway::bindBusinessWorker($this);

        $this->connectToRegister();

        if ($this->pingInterval > 0) {
            $this->gatewayPingTimer = Timer::repeat($this->pingInterval, function (): void {
                foreach ($this->gatewayConnections as $conn) {
                    $conn->send(['cmd' => Protocol::CMD_PING]);
                }
            });
        }

        if ($this->eventHandler !== '' && method_exists($this->eventHandler, 'onWorkerStart')) {
            [$this->eventHandler, 'onWorkerStart']($this);
        }
        if ($this->userOnWorkerStart !== null) {
            ($this->userOnWorkerStart)($worker);
        }
    }

    public function handleWorkerStop(Worker $worker): void
    {
        if ($this->eventHandler !== '' && method_exists($this->eventHandler, 'onWorkerStop')) {
            try {
                [$this->eventHandler, 'onWorkerStop']($this);
            } catch (Throwable $e) {
                Worker::safeEcho("[KcpBusinessWorker] onWorkerStop error: {$e->getMessage()}\n");
            }
        }

        if ($this->registerPingTimer > 0) {
            Timer::del($this->registerPingTimer);
            $this->registerPingTimer = 0;
        }
        if ($this->registerReconnectTimer > 0) {
            Timer::del($this->registerReconnectTimer);
            $this->registerReconnectTimer = 0;
        }
        if ($this->gatewayPingTimer > 0) {
            Timer::del($this->gatewayPingTimer);
            $this->gatewayPingTimer = 0;
        }
        foreach ($this->gatewayReconnectTimers as $tid) {
            Timer::del($tid);
        }
        $this->gatewayReconnectTimers = [];

        if ($this->registerConnection !== null) {
            $this->registerConnection->onClose = null;
            $this->registerConnection->close();
            $this->registerConnection = null;
        }
        foreach ($this->gatewayConnections as $conn) {
            $conn->onClose = null;
            $conn->close();
        }
        $this->gatewayConnections = [];
        $this->knownGateways = [];
        Gateway::unbindBusinessWorker();

        if ($this->userOnWorkerStop !== null) {
            ($this->userOnWorkerStop)($worker);
        }
    }

    // ==================== Register Client ====================

    private function connectToRegister(): void
    {
        if ($this->registerConnection !== null) {
            return;
        }
        $reg = new AsyncTcpConnection("text://{$this->registerAddress}");
        $reg->onConnect = function (AsyncTcpConnection $c): void {
            $c->send(json_encode([
                'event' => 'worker_connect',
                'secret_key' => $this->secretKey,
            ], JSON_UNESCAPED_SLASHES));

            if ($this->registerPingTimer > 0) {
                Timer::del($this->registerPingTimer);
            }
            if ($this->pingInterval > 0) {
                $this->registerPingTimer = Timer::repeat($this->pingInterval, static function () use ($c): void {
                    $c->send('{"event":"ping"}');
                });
            }
        };

        $reg->onMessage = function (AsyncTcpConnection $c, string $raw): void {
            $data = json_decode(trim($raw), true);
            if (!is_array($data) || ($data['event'] ?? '') !== 'broadcast_addresses') {
                return;
            }
            $addresses = is_array($data['addresses'] ?? null) ? $data['addresses'] : [];
            $this->syncGatewayAddresses($addresses);
        };

        $reg->onClose = function (): void {
            $this->registerConnection = null;
            if ($this->registerPingTimer > 0) {
                Timer::del($this->registerPingTimer);
                $this->registerPingTimer = 0;
            }
            $this->scheduleRegisterReconnect();
        };

        $reg->onError = static function (): void {
            // Reconnect handled by onClose
        };

        $this->registerConnection = $reg;
        $reg->connect();
    }

    private function scheduleRegisterReconnect(): void
    {
        if ($this->registerReconnectTimer > 0) {
            return;
        }
        $this->registerReconnectTimer = Timer::delay(1.0, function (): void {
            $this->registerReconnectTimer = 0;
            $this->connectToRegister();
        });
    }

    /**
     * @param list<mixed> $addresses
     */
    private function syncGatewayAddresses(array $addresses): void
    {
        $nextSet = [];
        foreach ($addresses as $addr) {
            if (is_string($addr) && $addr !== '') {
                $nextSet[$addr] = true;
            }
        }
        $this->knownGateways = $nextSet;

        // Connect to newly discovered gateways
        foreach ($nextSet as $addr => $_) {
            if (!isset($this->gatewayConnections[$addr])) {
                $this->connectToGateway($addr);
            }
        }

        // Disconnect gateways removed from Register
        foreach ($this->gatewayConnections as $addr => $conn) {
            if (!isset($nextSet[$addr])) {
                $conn->onClose = null;
                $conn->close();
                unset($this->gatewayConnections[$addr]);
            }
        }
        foreach ($this->gatewayReconnectTimers as $addr => $tid) {
            if (!isset($nextSet[$addr])) {
                Timer::del($tid);
                unset($this->gatewayReconnectTimers[$addr]);
            }
        }
    }

    private function connectToGateway(string $address): void
    {
        if (isset($this->gatewayConnections[$address])) {
            return;
        }
        $conn = new AsyncTcpConnection("tcp://{$address}");
        $conn->protocol = Protocol::class;
        $conn->maxSendBufferSize = 10485760;

        $conn->onConnect = function (AsyncTcpConnection $c): void {
            $c->send([
                'cmd' => Protocol::CMD_WORKER_CONNECT,
                'ext' => json_encode([
                    'role' => 'worker',
                    'worker_key' => $this->workerKey,
                    'secret_key' => $this->secretKey,
                ], JSON_UNESCAPED_SLASHES) ?: '{}',
            ]);
        };

        $conn->onMessage = function (AsyncTcpConnection $c, array $pkt) use ($address): void {
            $this->dispatchGatewayEvent($address, $pkt);
        };

        $conn->onClose = function () use ($address): void {
            unset($this->gatewayConnections[$address]);
            if (isset($this->knownGateways[$address])) {
                $this->scheduleGatewayReconnect($address);
            }
        };

        $conn->onError = static function (): void {
            // Reconnect handled by onClose
        };

        $this->gatewayConnections[$address] = $conn;
        $conn->connect();
    }

    private function scheduleGatewayReconnect(string $address): void
    {
        if (isset($this->gatewayReconnectTimers[$address])) {
            return;
        }
        $this->gatewayReconnectTimers[$address] = Timer::delay(1.0, function () use ($address): void {
            unset($this->gatewayReconnectTimers[$address]);
            if (isset($this->knownGateways[$address])) {
                $this->connectToGateway($address);
            }
        });
    }

    /**
     * @param array{cmd:int,flags:int,epoch:int,connId:int,reqId:int,ext:string,body:string} $pkt
     */
    private function dispatchGatewayEvent(string $gatewayAddress, array $pkt): void
    {
        $parts = explode(':', $gatewayAddress, 2);
        if (count($parts) !== 2) {
            return;
        }
        $lanIp = $parts[0];
        $lanPort = (int)$parts[1];
        $clientId = ClientId::encode($lanIp, $lanPort, $pkt['epoch'], $pkt['connId']);

        Context::$clientId = $clientId;
        Context::$gatewayAddress = $gatewayAddress;
        Context::$remoteAddress = '';
        Context::$localAddress = '';
        Context::$conv = 0;

        $handler = $this->eventHandler;
        try {
            switch ($pkt['cmd']) {
                case Protocol::CMD_ON_CONNECT:
                    $ctx = $pkt['ext'] !== '' ? (json_decode($pkt['ext'], true) ?: []) : [];
                    Context::$remoteAddress = (string)($ctx['remoteAddress'] ?? '');
                    Context::$localAddress = (string)($ctx['localAddress'] ?? '');
                    Context::$conv = (int)($ctx['conv'] ?? 0);
                    if ($handler !== '' && is_callable([$handler, 'onConnect'])) {
                        $handler::onConnect($clientId, $ctx);
                    }
                    break;

                case Protocol::CMD_ON_MESSAGE:
                    if ($handler !== '' && is_callable([$handler, 'onMessage'])) {
                        $handler::onMessage($clientId, $pkt['body']);
                    }
                    break;

                case Protocol::CMD_ON_OOB:
                    if ($handler !== '' && is_callable([$handler, 'onOob'])) {
                        $handler::onOob($clientId, $pkt['body']);
                    }
                    break;

                case Protocol::CMD_ON_CLOSE:
                    if ($handler !== '' && is_callable([$handler, 'onClose'])) {
                        $handler::onClose($clientId);
                    }
                    break;
            }
        } catch (Throwable $e) {
            Worker::safeEcho("[KcpBusinessWorker] Event handler exception (cmd={$pkt['cmd']} client={$clientId}): {$e}\n");
        } finally {
            Context::reset();
        }
    }
}
