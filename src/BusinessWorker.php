<?php

declare(strict_types=1);

namespace Workerman\KcpGateway;

use Throwable;
use Workerman\Connection\AsyncTcpConnection;
use Workerman\KcpGateway\Lib\ClientId;
use Workerman\KcpGateway\Lib\Context;
use Workerman\KcpGateway\Lib\Protocol;
use Workerman\KcpGateway\Lib\RegisterClient;
use Workerman\Timer;
use Workerman\Worker;
use function array_keys;
use function bin2hex;
use function explode;
use function gethostname;
use function is_array;
use function is_callable;
use function is_string;
use function json_decode;
use function json_encode;
use function method_exists;
use function random_bytes;

/**
 * 业务计算层进程（默认 reloadable = true，允许同步阻塞 DB/HTTP/ORM，热重启不断客户端 KCP 连接）。
 *
 * 自动从 Register 发现集群内全部 KcpGateway 节点并维护持久化内部长连接，
 * 将收到的 KCP 事件派发至用户定义的 $eventHandler（如 Events::onConnect / onMessage / onOob / onClose）。
 */
class BusinessWorker extends Worker
{
    /** Register 地址，支持单个、逗号分隔或数组。 */
    public string|array $registerAddress = '127.0.0.1:1236';

    /** 内部通信密钥 */
    public string $secretKey = '';

    /** 事件处理类名（实现静态方法 onConnect / onMessage / onOob / onClose 等） */
    public string $eventHandler = 'Events';

    /** 内部连接心跳间隔（秒） */
    public float $pingInterval = 25.0;

    /** Register 在线时，地址持续缺失多少秒后才关闭已建立的连接。0 为立即移除。 */
    public float $gatewayRemovalGrace = 3.0;

    /** @var array<string, int> address => removal timerId */
    private array $gatewayRemovalTimers = [];

    /** @var array<string, AsyncTcpConnection> "lanIp:lanPort" => persistent connection */
    protected array $gatewayConnections = [];

    /** @var array<string, true> Register 当前通告的在线 Gateway 地址集合 */
    protected array $knownGateways = [];

    /** @var array<string, int> address => reconnect timerId */
    protected array $gatewayReconnectTimers = [];

    private ?RegisterClient $registerClient = null;
    /** @var array<string, AsyncTcpConnection> TCP 建连中或握手未确认的 Gateway */
    private array $connecting = [];
    /** @var array<int, array{pending:array,results:array,timer:int,callback:callable}> */
    private array $queries = [];
    private int $requestId = 2; // 1 握手，2 心跳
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

    /** @internal 查询覆盖已发现以及宽限期内仍在线的节点。 */
    public function getQueryAddresses(): array
    {
        return array_keys($this->knownGateways + $this->gatewayConnections);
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
        // 在 fork 后生成，避免不同主机或容器中的同名、同编号、同 PID 进程覆盖彼此。
        $this->workerKey = gethostname() . ":{$this->name}#{$this->id}:" . bin2hex(random_bytes(16));

        Gateway::$registerAddress = $this->registerAddress;
        Gateway::$secretKey = $this->secretKey;
        Gateway::bindBusinessWorker($this);

        $this->registerClient = new RegisterClient([
            'event' => 'worker_connect',
            'secret_key' => $this->secretKey,
        ], $this->pingInterval, function (?array $addresses): void {
            if ($addresses === null) {
                $this->cancelPendingRemovals();
                return;
            }
            $this->syncGatewayAddresses($addresses);
        });
        $this->registerClient->start($this->registerAddress);

        if ($this->pingInterval > 0) {
            $this->gatewayPingTimer = Timer::repeat($this->pingInterval, function (): void {
                foreach ($this->gatewayConnections as $conn) {
                    if (isset($conn->context->lastSeen) && hrtime(true) - $conn->context->lastSeen > 3e9 * $this->pingInterval) {
                        $conn->destroy();
                        continue;
                    }
                    $conn->send(['cmd' => Protocol::CMD_PING, 'reqId' => 2]);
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

        $this->registerClient?->stop();
        $this->registerClient = null;
        $this->cancelPendingRemovals();
        if ($this->gatewayPingTimer > 0) {
            Timer::del($this->gatewayPingTimer);
            $this->gatewayPingTimer = 0;
        }
        foreach ($this->gatewayReconnectTimers as $tid) {
            Timer::del($tid);
        }
        $this->gatewayReconnectTimers = [];

        foreach ($this->queries as $query) {
            Timer::del($query['timer']);
        }
        $this->queries = [];
        $this->knownGateways = [];
        foreach ($this->gatewayConnections + $this->connecting as $conn) {
            $conn->destroy();
        }
        $this->gatewayConnections = $this->connecting = [];
        Gateway::unbindBusinessWorker();

        if ($this->userOnWorkerStop !== null) {
            ($this->userOnWorkerStop)($worker);
        }
    }

    // ==================== Register Client ====================

    private function cancelPendingRemovals(): void
    {
        foreach ($this->gatewayRemovalTimers as $tid) {
            Timer::del($tid);
        }
        $this->gatewayRemovalTimers = [];
    }

    private function cancelGatewayRemoval(string $address): void
    {
        if (isset($this->gatewayRemovalTimers[$address])) {
            Timer::del($this->gatewayRemovalTimers[$address]);
            unset($this->gatewayRemovalTimers[$address]);
        }
    }

    /** @param list<string> $addresses */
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
            $this->cancelGatewayRemoval($addr);
            if (!isset($this->gatewayConnections[$addr])) {
                $this->connectToGateway($addr);
            }
        }

        foreach ($this->connecting as $addr => $conn) {
            if (!isset($nextSet[$addr])) {
                $conn->destroy();
            }
        }

        // Register 退出或重建列表时可能短暂少报地址。重复快照不延长宽限期。
        foreach ($this->gatewayConnections as $addr => $conn) {
            if (isset($nextSet[$addr]) || isset($this->gatewayRemovalTimers[$addr])) {
                continue;
            }
            $remove = function () use ($addr, $conn): void {
                unset($this->gatewayRemovalTimers[$addr]);
                if (isset($this->knownGateways[$addr]) || ($this->gatewayConnections[$addr] ?? null) !== $conn) {
                    return;
                }
                $conn->destroy();
            };
            if ($this->gatewayRemovalGrace > 0 && $conn->getStatus() === AsyncTcpConnection::STATUS_ESTABLISHED) {
                $this->gatewayRemovalTimers[$addr] = Timer::delay($this->gatewayRemovalGrace, $remove);
            } else {
                $remove();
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
        if (isset($this->gatewayConnections[$address]) || isset($this->connecting[$address])
            || isset($this->gatewayReconnectTimers[$address])) {
            return;
        }
        $conn = new AsyncTcpConnection("tcp://{$address}");
        $conn->protocol = Protocol::class;
        $conn->maxSendBufferSize = 10485760;
        $conn->maxPackageSize = Protocol::MAX_PACKAGE_SIZE;
        $conn->context->handshakeTimer = Timer::delay(5.0, $conn->destroy(...));

        $conn->onConnect = function (AsyncTcpConnection $c): void {
            $c->send([
                'cmd' => Protocol::CMD_WORKER_CONNECT,
                'reqId' => 1,
                'ext' => json_encode([
                    'role' => 'worker',
                    'worker_key' => $this->workerKey,
                    'secret_key' => $this->secretKey,
                ], JSON_UNESCAPED_SLASHES) ?: '{}',
            ]);
        };

        $conn->onMessage = function (AsyncTcpConnection $c, array $pkt) use ($address): void {
            if (isset($this->connecting[$address])) {
                $ack = json_decode($pkt['body'], true);
                if ($pkt['cmd'] !== Protocol::CMD_RESPONSE || $pkt['reqId'] !== 1 || empty($ack['ok'])) {
                    $c->destroy();
                    return;
                }
                Timer::del($c->context->handshakeTimer);
                unset($c->context->handshakeTimer, $this->connecting[$address]);
                $this->gatewayConnections[$address] = $c;
                if (!empty($ack['ping'])) {
                    $c->context->lastSeen = hrtime(true);
                }
                return;
            }
            if (isset($c->context->lastSeen)) {
                $c->context->lastSeen = hrtime(true);
            }
            if ($pkt['cmd'] === Protocol::CMD_RESPONSE) {
                $id = $pkt['reqId'];
                if (isset($this->queries[$id]['pending'][$address])) {
                    $this->queries[$id]['results'][$address] = json_decode($pkt['body'], true);
                    unset($this->queries[$id]['pending'][$address]);
                    if (!$this->queries[$id]['pending']) {
                        $this->finishQuery($id);
                    }
                }
                return;
            }
            $this->dispatchGatewayEvent($address, $pkt);
        };

        $conn->onClose = function (AsyncTcpConnection $c) use ($address): void {
            if (isset($c->context->handshakeTimer)) {
                Timer::del($c->context->handshakeTimer);
            }
            $this->cancelGatewayRemoval($address);
            unset($this->gatewayConnections[$address], $this->connecting[$address]);
            if (isset($this->knownGateways[$address])) {
                $this->scheduleGatewayReconnect($address);
            }
        };

        $conn->onError = static function (): void {
            // Reconnect handled by onClose
        };

        $this->connecting[$address] = $conn;
        $conn->connect();
    }

    /** @internal 复用已鉴权的异步连接。回调接收按地址索引的结果和失败地址列表。 */
    public function queryGateways(int $cmd, string $ext, float $timeout, callable $callback): void
    {
        if (!in_array($cmd, [Protocol::CMD_GET_CLIENTS_BY_UID, Protocol::CMD_GET_ALL_COUNT,
            Protocol::CMD_GET_GROUP_COUNT, Protocol::CMD_GET_SNMP], true) || strlen($ext) > 65535) {
            throw new \InvalidArgumentException('Invalid aggregate query');
        }
        $id = $this->requestId = $this->requestId >= 0x7fffffff ? 3 : $this->requestId + 1;
        $addresses = $this->getQueryAddresses();
        $this->queries[$id] = [
            'pending' => array_fill_keys($addresses, true),
            'results' => [],
            'callback' => $callback,
            'timer' => Timer::delay(max(0.001, $timeout), fn () => $this->finishQuery($id)),
        ];
        $wire = Protocol::encodePacket($cmd, '', $ext, 0, 0, $id);
        foreach ($this->gatewayConnections as $conn) {
            $conn->send($wire, true);
        }
        if (!$this->gatewayConnections) {
            $this->finishQuery($id);
        }
    }

    private function finishQuery(int $id): void
    {
        if (!isset($this->queries[$id])) {
            return;
        }
        $query = $this->queries[$id];
        unset($this->queries[$id]);
        Timer::del($query['timer']);
        try {
            ($query['callback'])($query['results'], array_keys($query['pending']));
        } catch (Throwable $e) {
            Worker::safeEcho("[KcpBusinessWorker] Query callback exception: {$e}\n");
        }
    }

    private function scheduleGatewayReconnect(string $address): void
    {
        if (isset($this->gatewayReconnectTimers[$address])) {
            return;
        }
        $this->gatewayReconnectTimers[$address] = Timer::delay(mt_rand(750, 1250) / 1000, function () use ($address): void {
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
        Context::$uid = ($pkt['cmd'] === Protocol::CMD_ON_MESSAGE || $pkt['cmd'] === Protocol::CMD_ON_OOB)
            && $pkt['ext'] !== '' ? $pkt['ext'] : null;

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
