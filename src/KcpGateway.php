<?php

declare(strict_types=1);

namespace Workerman\KcpGateway;

use RuntimeException;
use Throwable;
use Workerman\Connection\AsyncTcpConnection;
use Workerman\Connection\TcpConnection;
use Workerman\Kcp\KcpConnection;
use Workerman\Kcp\KcpWorker;
use Workerman\KcpGateway\Lib\ClientId;
use Workerman\KcpGateway\Lib\Protocol;
use Workerman\Timer;
use Workerman\Worker;
use function array_keys;
use function array_values;
use function count;
use function gethostbyname;
use function hash_equals;
use function ip2long;
use function is_array;
use function is_callable;
use function is_int;
use function is_string;
use function json_decode;
use function json_encode;
use function random_int;

/**
 * 弱网 KCP 接入层网关进程（继承 Workerman\Kcp\KcpWorker，默认 reloadable = false）。
 *
 * 职责：
 * - 对外维护持久化 KcpSession（AES-GCM/CFB/XOR 加密、RS-FEC、OOB、SO_REUSEPORT、PKTINFO）；
 * - 对内监听独立 TCP 端口（startPort + worker->id）并注册到 Register；
 * - 本地 O(1) 维护 uid / group / context 索引，支持单连接粘性路由（保序）与 BusinessWorker 热重启不断连。
 */
class KcpGateway extends KcpWorker
{
    /** 向 Register 广播的可路由内网 IP（支持主机名自动解析为 IPv4） */
    public string $lanIp = '127.0.0.1';

    /** 内部 TCP 监听绑定 IP（默认 0.0.0.0 以接受跨容器/跨机连接） */
    public string $lanListenIp = '0.0.0.0';

    /** 内部 TCP 起始端口，每个 Worker 进程监听 startPort + worker->id */
    public int $startPort = 2900;

    /** Register 服务地址（host:port） */
    public string $registerAddress = '127.0.0.1:1236';

    /** 内部通信密钥（与 Register / BusinessWorker / Gateway 保持一致） */
    public string $secretKey = '';

    /** 向 Register 发送心跳间隔（秒） */
    public float $pingInterval = 25.0;

    /** 发往单个 BusinessWorker 的内部 TCP 缓冲上限（字节），超出触发背压保护 */
    public int $maxInternalSendBuffer = 10485760; // 10 MB

    /**
     * 自定义消息路由回调：
     *   callable(array<string, TcpConnection> $workers, KcpConnection $conn, int $cmd, string $body): ?TcpConnection
     * 为 null 时默认采用单连接粘性路由（保序，BusinessWorker 掉线自动无感重绑）。
     *
     * @var ?callable
     */
    public $router = null;

    /**
     * 内部转发队列背压丢弃回调：callable(KcpConnection $conn, int $cmd): void
     *
     * @var ?callable
     */
    public $onBackpressureDrop = null;

    private int $epoch = 0;
    private int $lanPort = 0;
    private string $resolvedLanIp = '127.0.0.1';
    private string $lanAddress = '';

    private ?Worker $innerTcpWorker = null;
    private ?AsyncTcpConnection $registerConnection = null;
    private int $registerPingTimer = 0;
    private int $registerReconnectTimer = 0;

    /** @var array<string, TcpConnection> workerKey => authenticated BusinessWorker TCP connection */
    private array $workerConnections = [];

    /** @var list<string> */
    private array $workerKeys = [];

    private int $rrCursor = 0;

    /** @var array<string, array<int, true>> uid => [connId => true] */
    private array $uidConnections = [];

    /** @var array<string, array<int, true>> group => [connId => true] */
    private array $groupConnections = [];

    /**
     * @var array<int, array{uid:?string,groups:array<string,true>,workerKey:?string,context:array<string,mixed>}>
     */
    private array $connMeta = [];

    /** @var ?callable */
    private $userOnWorkerStart = null;

    /** @var ?callable */
    private $userOnWorkerStop = null;

    public function __construct(?string $socketName = null, array $socketContext = [])
    {
        parent::__construct($socketName, $socketContext);
        $this->name = 'KcpGateway';
        // BusinessWorker reload 绝不重启 KcpGateway，保持客户端 KCP 会话零断连
        $this->reloadable = false;
    }

    public function getEpoch(): int
    {
        return $this->epoch;
    }

    public function getLanPort(): int
    {
        return $this->lanPort;
    }

    public function getLanAddress(): string
    {
        return $this->lanAddress;
    }

    public function run(): void
    {
        $this->userOnWorkerStart = $this->onWorkerStart;
        $this->userOnWorkerStop = $this->onWorkerStop;

        $this->onWorkerStart = [$this, 'handleGatewayStart'];
        $this->onWorkerStop = [$this, 'handleGatewayStop'];
        $this->onConnect = [$this, 'handleClientConnect'];
        $this->onMessage = [$this, 'handleClientMessage'];
        $this->onOob = [$this, 'handleClientOob'];
        $this->onClose = [$this, 'handleClientClose'];

        parent::run();
    }

    public function handleGatewayStart(KcpWorker $worker): void
    {
        $this->epoch = random_int(1, 0x7FFFFFFF);
        $this->lanPort = $this->startPort + (int)$this->id;

        $ip = $this->lanIp;
        if (ip2long($ip) === false) {
            $resolved = gethostbyname($ip);
            if (ip2long($resolved) === false) {
                throw new RuntimeException("KcpGateway failed to resolve lanIp '{$ip}' to IPv4");
            }
            $ip = $resolved;
        }
        $this->resolvedLanIp = $ip;
        $this->lanAddress = "{$this->resolvedLanIp}:{$this->lanPort}";

        $this->startInnerTcpServer();
        $this->connectToRegister();

        if ($this->userOnWorkerStart !== null) {
            ($this->userOnWorkerStart)($worker);
        }
    }

    public function handleGatewayStop(KcpWorker $worker): void
    {
        if ($this->registerPingTimer > 0) {
            Timer::del($this->registerPingTimer);
            $this->registerPingTimer = 0;
        }
        if ($this->registerReconnectTimer > 0) {
            Timer::del($this->registerReconnectTimer);
            $this->registerReconnectTimer = 0;
        }
        if ($this->registerConnection !== null) {
            $this->registerConnection->onClose = null;
            $this->registerConnection->close();
            $this->registerConnection = null;
        }
        if ($this->innerTcpWorker !== null) {
            $this->innerTcpWorker->unlisten();
            $this->innerTcpWorker = null;
        }
        if ($this->userOnWorkerStop !== null) {
            ($this->userOnWorkerStop)($worker);
        }
    }

    // ==================== External KCP Events ====================

    public function handleClientConnect(KcpConnection $conn): void
    {
        $this->connMeta[$conn->id] = [
            'uid' => null,
            'groups' => [],
            'workerKey' => null,
            'context' => [],
        ];

        $ext = json_encode([
            'remoteAddress' => $conn->getRemoteAddress(),
            'localAddress' => $conn->getLocalAddress(),
            'conv' => $conn->getConv(),
            'gatewayAddress' => $this->lanAddress,
        ], JSON_UNESCAPED_SLASHES) ?: '{}';

        $this->forwardToBusiness($conn, Protocol::CMD_ON_CONNECT, '', $ext);
    }

    public function handleClientMessage(KcpConnection $conn, string $data): void
    {
        $this->forwardToBusiness($conn, Protocol::CMD_ON_MESSAGE, $data);
    }

    public function handleClientOob(KcpConnection $conn, string $payload): void
    {
        $this->forwardToBusiness($conn, Protocol::CMD_ON_OOB, $payload);
    }

    public function handleClientClose(KcpConnection $conn): void
    {
        $cid = $conn->id;
        $this->forwardToBusiness($conn, Protocol::CMD_ON_CLOSE, '');

        if (isset($this->connMeta[$cid])) {
            $meta = $this->connMeta[$cid];
            if ($meta['uid'] !== null) {
                unset($this->uidConnections[$meta['uid']][$cid]);
                if (empty($this->uidConnections[$meta['uid']])) {
                    unset($this->uidConnections[$meta['uid']]);
                }
            }
            foreach ($meta['groups'] as $grp => $_) {
                unset($this->groupConnections[$grp][$cid]);
                if (empty($this->groupConnections[$grp])) {
                    unset($this->groupConnections[$grp]);
                }
            }
            unset($this->connMeta[$cid]);
        }
    }

    private function forwardToBusiness(KcpConnection $conn, int $cmd, string $body, string $ext = ''): void
    {
        $workerConn = $this->selectBusinessWorker($conn, $cmd, $body);
        if ($workerConn === null) {
            return;
        }

        // Backpressure guard: prevent slow BusinessWorkers from OOMing KcpGateway
        if ($this->maxInternalSendBuffer > 0 && $workerConn->getSendBufferQueueSize() >= $this->maxInternalSendBuffer) {
            if ($this->onBackpressureDrop !== null) {
                try {
                    ($this->onBackpressureDrop)($conn, $cmd);
                } catch (Throwable) {
                    // Isolate user callback errors
                }
            }
            return;
        }

        $workerConn->send([
            'cmd' => $cmd,
            'epoch' => $this->epoch,
            'connId' => $conn->id,
            'ext' => $ext,
            'body' => $body,
        ]);
    }

    private function selectBusinessWorker(KcpConnection $conn, int $cmd, string $body): ?TcpConnection
    {
        if ($this->workerConnections === []) {
            return null;
        }

        if (is_callable($this->router)) {
            $chosen = ($this->router)($this->workerConnections, $conn, $cmd, $body);
            return $chosen instanceof TcpConnection ? $chosen : null;
        }

        // Default sticky routing: pin each KCP connection to one BusinessWorker to preserve message order
        $cid = $conn->id;
        $pinned = $this->connMeta[$cid]['workerKey'] ?? null;
        if ($pinned !== null && isset($this->workerConnections[$pinned])) {
            return $this->workerConnections[$pinned];
        }

        $count = count($this->workerKeys);
        if ($count === 0) {
            return null;
        }
        $key = $this->workerKeys[$this->rrCursor % $count];
        $this->rrCursor = ($this->rrCursor + 1) & 0x7FFFFFFF;

        if (isset($this->connMeta[$cid])) {
            $this->connMeta[$cid]['workerKey'] = $key;
        }
        return $this->workerConnections[$key] ?? null;
    }

    // ==================== Internal TCP Server ====================

    private function startInnerTcpServer(): void
    {
        $inner = new Worker("tcp://{$this->lanListenIp}:{$this->lanPort}");
        $inner->name = "KcpGatewayInner#{$this->id}";
        $inner->reusePort = false;
        $inner->protocol = Protocol::class;

        $inner->onConnect = function (TcpConnection $conn): void {
            $conn->maxSendBufferSize = max($this->maxInternalSendBuffer, 10485760);
            $conn->kcpGwAuthed = false;
            $conn->kcpGwRole = '';
            $conn->kcpGwWorkerKey = '';
            $conn->kcpGwAuthTimer = Timer::delay(10.0, static function () use ($conn): void {
                if (empty($conn->kcpGwAuthed)) {
                    $conn->close();
                }
            });
        };

        $inner->onMessage = function (TcpConnection $conn, array $pkt): void {
            $this->handleInnerMessage($conn, $pkt);
        };

        $inner->onClose = function (TcpConnection $conn): void {
            if (!empty($conn->kcpGwAuthTimer)) {
                Timer::del((int)$conn->kcpGwAuthTimer);
                $conn->kcpGwAuthTimer = 0;
            }
            $wk = (string)($conn->kcpGwWorkerKey ?? '');
            if ($wk !== '' && isset($this->workerConnections[$wk]) && $this->workerConnections[$wk] === $conn) {
                unset($this->workerConnections[$wk]);
                $this->workerKeys = array_keys($this->workerConnections);
            }
        };

        $inner->listen();
        $this->innerTcpWorker = $inner;
    }

    /**
     * @param array{cmd:int,flags:int,epoch:int,connId:int,reqId:int,ext:string,body:string} $pkt
     */
    private function handleInnerMessage(TcpConnection $conn, array $pkt): void
    {
        $cmd = $pkt['cmd'];
        if ($cmd === Protocol::CMD_PING) {
            return;
        }

        if ($cmd === Protocol::CMD_WORKER_CONNECT) {
            $meta = $pkt['ext'] !== '' ? json_decode($pkt['ext'], true) : [];
            if (!is_array($meta)) {
                $conn->close();
                return;
            }
            if ($this->secretKey !== '') {
                $provided = is_string($meta['secret_key'] ?? null) ? $meta['secret_key'] : '';
                if (!hash_equals($this->secretKey, $provided)) {
                    $conn->close();
                    return;
                }
            }
            if (!empty($conn->kcpGwAuthTimer)) {
                Timer::del((int)$conn->kcpGwAuthTimer);
                $conn->kcpGwAuthTimer = 0;
            }
            $conn->kcpGwAuthed = true;
            $role = is_string($meta['role'] ?? null) ? $meta['role'] : 'worker';
            $conn->kcpGwRole = $role;

            if ($role === 'worker') {
                $wk = is_string($meta['worker_key'] ?? null) && $meta['worker_key'] !== ''
                    ? $meta['worker_key']
                    : "bw-{$conn->id}";
                $conn->kcpGwWorkerKey = $wk;
                $this->workerConnections[$wk] = $conn;
                $this->workerKeys = array_keys($this->workerConnections);
            }

            if ($pkt['reqId'] > 0) {
                $this->sendResponse($conn, $pkt['reqId'], ['ok' => true, 'epoch' => $this->epoch]);
            }
            return;
        }

        if (empty($conn->kcpGwAuthed)) {
            $conn->close();
            return;
        }

        $raw = ($pkt['flags'] & Protocol::FLAG_RAW) !== 0;
        $epoch = $pkt['epoch'];
        $connId = $pkt['connId'];
        $reqId = $pkt['reqId'];
        $ext = $pkt['ext'];
        $body = $pkt['body'];

        switch ($cmd) {
            case Protocol::CMD_SEND_TO_ONE:
                $ok = false;
                $kcp = $this->resolveActiveKcpConn($epoch, $connId);
                if ($kcp !== null) {
                    $ok = $kcp->send($body, $raw) !== false;
                }
                if ($reqId > 0) {
                    $this->sendResponse($conn, $reqId, $ok);
                }
                break;

            case Protocol::CMD_SEND_OOB_TO_ONE:
                $ok = false;
                $kcp = $this->resolveActiveKcpConn($epoch, $connId);
                if ($kcp !== null) {
                    $ok = $kcp->sendOob($body);
                }
                if ($reqId > 0) {
                    $this->sendResponse($conn, $reqId, $ok);
                }
                break;

            case Protocol::CMD_SEND_TO_ALL:
                $opts = $ext !== '' ? (json_decode($ext, true) ?: []) : [];
                $include = isset($opts['include']) && is_array($opts['include']) ? $opts['include'] : null;
                $exclude = isset($opts['exclude']) && is_array($opts['exclude']) ? $opts['exclude'] : [];
                $excludeMap = $this->buildEpochConnMap($exclude);
                if ($include !== null) {
                    foreach ($include as $item) {
                        $id = $this->extractMatchingConnId($item);
                        if ($id === null || isset($excludeMap[$id])) {
                            continue;
                        }
                        $kcp = $this->connections[$id] ?? null;
                        if ($kcp instanceof KcpConnection && !$kcp->isClosed()) {
                            $kcp->send($body, $raw);
                        }
                    }
                } else {
                    foreach ($this->connections as $id => $kcp) {
                        if (isset($excludeMap[(int)$id])) {
                            continue;
                        }
                        if ($kcp instanceof KcpConnection && !$kcp->isClosed()) {
                            $kcp->send($body, $raw);
                        }
                    }
                }
                break;

            case Protocol::CMD_SEND_TO_UID:
            case Protocol::CMD_SEND_OOB_TO_UID:
                $uids = $ext !== '' ? (json_decode($ext, true) ?: []) : [];
                $isOob = ($cmd === Protocol::CMD_SEND_OOB_TO_UID);
                $sentIds = [];
                foreach ((array)$uids as $uid) {
                    $u = (string)$uid;
                    if (!isset($this->uidConnections[$u])) {
                        continue;
                    }
                    foreach ($this->uidConnections[$u] as $cid => $_) {
                        if (isset($sentIds[$cid])) {
                            continue;
                        }
                        $sentIds[$cid] = true;
                        $kcp = $this->connections[$cid] ?? null;
                        if ($kcp instanceof KcpConnection && !$kcp->isClosed()) {
                            $isOob ? $kcp->sendOob($body) : $kcp->send($body, $raw);
                        }
                    }
                }
                break;

            case Protocol::CMD_SEND_TO_GROUP:
            case Protocol::CMD_SEND_OOB_TO_GROUP:
                $opts = $ext !== '' ? (json_decode($ext, true) ?: []) : [];
                $groups = isset($opts['groups']) && is_array($opts['groups']) ? $opts['groups'] : [];
                $exclude = isset($opts['exclude']) && is_array($opts['exclude']) ? $opts['exclude'] : [];
                $excludeMap = $this->buildEpochConnMap($exclude);
                $isOob = ($cmd === Protocol::CMD_SEND_OOB_TO_GROUP);
                $sentIds = [];
                foreach ($groups as $grp) {
                    $g = (string)$grp;
                    if (!isset($this->groupConnections[$g])) {
                        continue;
                    }
                    foreach ($this->groupConnections[$g] as $cid => $_) {
                        if (isset($excludeMap[$cid]) || isset($sentIds[$cid])) {
                            continue;
                        }
                        $sentIds[$cid] = true;
                        $kcp = $this->connections[$cid] ?? null;
                        if ($kcp instanceof KcpConnection && !$kcp->isClosed()) {
                            $isOob ? $kcp->sendOob($body) : $kcp->send($body, $raw);
                        }
                    }
                }
                break;

            case Protocol::CMD_BIND_UID:
                $kcp = $this->resolveActiveKcpConn($epoch, $connId);
                if ($kcp !== null && $ext !== '') {
                    $prev = $this->connMeta[$connId]['uid'] ?? null;
                    if ($prev !== null && $prev !== $ext) {
                        unset($this->uidConnections[$prev][$connId]);
                        if (empty($this->uidConnections[$prev])) {
                            unset($this->uidConnections[$prev]);
                        }
                    }
                    $this->connMeta[$connId]['uid'] = $ext;
                    $this->uidConnections[$ext][$connId] = true;
                }
                break;

            case Protocol::CMD_UNBIND_UID:
                $kcp = $this->resolveActiveKcpConn($epoch, $connId);
                if ($kcp !== null && isset($this->connMeta[$connId])) {
                    $u = $ext !== '' ? $ext : ($this->connMeta[$connId]['uid'] ?? null);
                    if ($u !== null) {
                        unset($this->uidConnections[$u][$connId]);
                        if (empty($this->uidConnections[$u])) {
                            unset($this->uidConnections[$u]);
                        }
                        if ($this->connMeta[$connId]['uid'] === $u) {
                            $this->connMeta[$connId]['uid'] = null;
                        }
                    }
                }
                break;

            case Protocol::CMD_JOIN_GROUP:
                $kcp = $this->resolveActiveKcpConn($epoch, $connId);
                if ($kcp !== null && $ext !== '') {
                    $this->connMeta[$connId]['groups'][$ext] = true;
                    $this->groupConnections[$ext][$connId] = true;
                }
                break;

            case Protocol::CMD_LEAVE_GROUP:
                $kcp = $this->resolveActiveKcpConn($epoch, $connId);
                if ($kcp !== null && $ext !== '' && isset($this->connMeta[$connId])) {
                    unset($this->connMeta[$connId]['groups'][$ext]);
                    unset($this->groupConnections[$ext][$connId]);
                    if (empty($this->groupConnections[$ext])) {
                        unset($this->groupConnections[$ext]);
                    }
                }
                break;

            case Protocol::CMD_UNGROUP:
                if ($ext !== '' && isset($this->groupConnections[$ext])) {
                    foreach ($this->groupConnections[$ext] as $cid => $_) {
                        unset($this->connMeta[$cid]['groups'][$ext]);
                    }
                    unset($this->groupConnections[$ext]);
                }
                break;

            case Protocol::CMD_CLOSE_CLIENT:
                $ok = false;
                $kcp = $this->resolveActiveKcpConn($epoch, $connId);
                if ($kcp !== null) {
                    $kcp->close($body !== '' ? $body : null, $raw);
                    $ok = true;
                }
                if ($reqId > 0) {
                    $this->sendResponse($conn, $reqId, $ok);
                }
                break;

            case Protocol::CMD_CONTEXT_SET:
                $kcp = $this->resolveActiveKcpConn($epoch, $connId);
                if ($kcp !== null && isset($this->connMeta[$connId])) {
                    $kv = $body !== '' ? json_decode($body, true) : null;
                    if (is_array($kv)) {
                        foreach ($kv as $k => $v) {
                            if ($v === null) {
                                unset($this->connMeta[$connId]['context'][$k]);
                            } else {
                                $this->connMeta[$connId]['context'][$k] = $v;
                            }
                        }
                    }
                }
                break;

            case Protocol::CMD_CONTEXT_GET:
                $kcp = $this->resolveActiveKcpConn($epoch, $connId);
                $res = ($kcp !== null && isset($this->connMeta[$connId])) ? $this->connMeta[$connId]['context'] : [];
                $this->sendResponse($conn, $reqId, $res);
                break;

            case Protocol::CMD_IS_ONLINE:
                $kcp = $this->resolveActiveKcpConn($epoch, $connId);
                $this->sendResponse($conn, $reqId, $kcp !== null);
                break;

            case Protocol::CMD_GET_CLIENT_INFO:
                $kcp = $this->resolveActiveKcpConn($epoch, $connId);
                if ($kcp === null) {
                    $this->sendResponse($conn, $reqId, null);
                    break;
                }
                $meta = $this->connMeta[$connId] ?? ['uid' => null, 'groups' => [], 'context' => []];
                $this->sendResponse($conn, $reqId, [
                    'clientId' => ClientId::encode($this->resolvedLanIp, $this->lanPort, $this->epoch, $connId),
                    'gatewayAddress' => $this->lanAddress,
                    'conv' => $kcp->getConv(),
                    'remoteAddress' => $kcp->getRemoteAddress(),
                    'localAddress' => $kcp->getLocalAddress(),
                    'srtt' => $kcp->getSrtt(),
                    'rto' => $kcp->getRto(),
                    'uid' => $meta['uid'],
                    'groups' => array_keys($meta['groups']),
                    'context' => $meta['context'],
                ]);
                break;

            case Protocol::CMD_GET_CLIENTS_BY_UID:
                $list = [];
                if ($ext !== '' && isset($this->uidConnections[$ext])) {
                    foreach ($this->uidConnections[$ext] as $cid => $_) {
                        $kcp = $this->connections[$cid] ?? null;
                        if ($kcp instanceof KcpConnection && !$kcp->isClosed()) {
                            $list[] = ClientId::encode($this->resolvedLanIp, $this->lanPort, $this->epoch, $cid);
                        }
                    }
                }
                $this->sendResponse($conn, $reqId, $list);
                break;

            case Protocol::CMD_GET_UID_BY_CLIENT:
                $kcp = $this->resolveActiveKcpConn($epoch, $connId);
                $uid = $kcp !== null ? ($this->connMeta[$connId]['uid'] ?? null) : null;
                $this->sendResponse($conn, $reqId, $uid);
                break;

            case Protocol::CMD_GET_GROUP_COUNT:
                $cnt = ($ext !== '' && isset($this->groupConnections[$ext])) ? count($this->groupConnections[$ext]) : 0;
                $this->sendResponse($conn, $reqId, $cnt);
                break;

            case Protocol::CMD_GET_ALL_COUNT:
                $this->sendResponse($conn, $reqId, $this->getSessionCount());
                break;

            case Protocol::CMD_GET_SNMP:
                $snap = $this->getSnmpSnapshot();
                $snap['gatewayAddress'] = $this->lanAddress;
                $snap['epoch'] = $this->epoch;
                $snap['workerId'] = (int)$this->id;
                $snap['sessions'] = $this->getSessionCount();
                $this->sendResponse($conn, $reqId, $snap);
                break;
        }
    }

    private function resolveActiveKcpConn(int $epoch, int $connId): ?KcpConnection
    {
        if ($epoch !== $this->epoch) {
            return null;
        }
        $kcp = $this->connections[$connId] ?? null;
        if ($kcp instanceof KcpConnection && !$kcp->isClosed()) {
            return $kcp;
        }
        return null;
    }

    /**
     * @param list<mixed> $items Each item is either [epoch, connId] or int connId
     * @return array<int, true>
     */
    private function buildEpochConnMap(array $items): array
    {
        $map = [];
        foreach ($items as $item) {
            $id = $this->extractMatchingConnId($item);
            if ($id !== null) {
                $map[$id] = true;
            }
        }
        return $map;
    }

    private function extractMatchingConnId(mixed $item): ?int
    {
        if (is_array($item) && count($item) === 2) {
            return ((int)$item[0] === $this->epoch) ? (int)$item[1] : null;
        }
        if (is_int($item) || is_string($item)) {
            return (int)$item;
        }
        return null;
    }

    private function sendResponse(TcpConnection $conn, int $reqId, mixed $value): void
    {
        $conn->send([
            'cmd' => Protocol::CMD_RESPONSE,
            'reqId' => $reqId,
            'body' => json_encode($value, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES) ?: 'null',
        ]);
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
                'event' => 'gateway_connect',
                'address' => $this->lanAddress,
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
}
