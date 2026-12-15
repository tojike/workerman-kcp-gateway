<?php

declare(strict_types=1);

namespace Workerman\KcpGateway;

use RuntimeException;
use Workerman\KcpGateway\Lib\ClientId;
use Workerman\KcpGateway\Lib\Protocol;
use Workerman\KcpGateway\Lib\RegisterClient;
use Workerman\KcpGateway\Lib\ParallelQuery;
use function array_keys;
use function array_values;
use function fclose;
use function feof;
use function fread;
use function fwrite;
use function is_array;
use function is_resource;
use function is_string;
use function json_decode;
use function json_encode;
use function microtime;
use function stream_set_timeout;
use function stream_socket_client;
use function strlen;
use function substr;
use function unpack;
use const STREAM_CLIENT_CONNECT;

/**
 * 面向业务的静态客户端门面（同时兼容 BusinessWorker 进程内与外部 Webman / Laravel / PHP-FPM / CLI 调用）。
 *
 * - 进程内推送（sendTo* / bindUid / joinGroup 等）：复用 BusinessWorker 常驻异步长连接，零建连开销；
 * - 同步查询（isOnline / getClientInfo / getGatewaySnmp 等）与外部脚本调用：使用带超时和断线重连的独立同步客户端连接，
 *   调用进程会等待结果，事件回调中可使用 Async 系列聚合查询。
 */
final class Gateway
{
    /** Register 地址（外部脚本调用前需配置；BusinessWorker 启动时自动注入） */
    public static string|array $registerAddress = '127.0.0.1:1236';

    /** 内部通信密钥 */
    public static string $secretKey = '';

    /** 同步建连与 RPC 读写超时（秒） */
    public static float $rpcTimeout = 3.0;

    /** 外部调用时本地缓存 Gateway 列表的 TTL（秒，0 表示每次实时查询） */
    public static float $addressCacheTtl = 1.0;

    private static ?BusinessWorker $businessWorker = null;

    /** @var array<string, resource> address => authenticated sync TCP socket (role=client) */
    private static array $syncSockets = [];

    /** @var list<string> */
    private static array $cachedAddresses = [];
    private static float $cachedAt = 0.0;

    private static int $reqSeq = 1;
    private static array $queryFailures = [];
    private static array $cacheKey = [];

    /** @var null|callable(string, list<string>, list<string>):?array */
    public static $routeResolver = null;

    /** @internal 由 BusinessWorker 在 onWorkerStart 中自动调用 */
    public static function bindBusinessWorker(BusinessWorker $worker): void
    {
        self::$businessWorker = $worker;
    }

    /** @internal 由 BusinessWorker 在 onWorkerStop 中自动调用 */
    public static function unbindBusinessWorker(): void
    {
        self::$businessWorker = null;
        self::closeSyncSockets();
    }

    /** 清理外部调用的 Gateway 地址缓存与同步连接池 */
    public static function clearCache(): void
    {
        self::$cacheKey = self::$queryFailures = [];
        self::$cachedAddresses = [];
        self::$cachedAt = 0.0;
        self::closeSyncSockets();
    }

    // ==================== 1. 可靠 KCP 推送 ====================

    public static function sendToClient(string $clientId, string $data, bool $raw = false): bool
    {
        $info = ClientId::decode($clientId);
        if ($info === null) {
            return false;
        }
        $flags = $raw ? Protocol::FLAG_RAW : 0;
        if (self::$businessWorker !== null) {
            return self::sendAsyncToGateway($info['address'], [
                'cmd' => Protocol::CMD_SEND_TO_ONE,
                'flags' => $flags,
                'epoch' => $info['epoch'],
                'connId' => $info['connId'],
                'body' => $data,
            ]);
        }
        return (bool)self::syncRpc(
            $info['address'],
            Protocol::CMD_SEND_TO_ONE,
            $data,
            '',
            $info['epoch'],
            $info['connId'],
            $flags
        );
    }

    /**
     * @param ?list<string> $clientIdArray 仅向指定 client_id 集合推送（null 表示全量）
     * @param ?list<string> $excludeClientId 排除指定 client_id 集合
     */
    public static function sendToAll(
        string $data,
        ?array $clientIdArray = null,
        ?array $excludeClientId = null,
        bool $raw = false
    ): void {
        $flags = $raw ? Protocol::FLAG_RAW : 0;
        $excludeByGw = self::partitionClientIds($excludeClientId ?? []);

        if ($clientIdArray !== null) {
            $includeByGw = self::partitionClientIds($clientIdArray);
            foreach ($includeByGw as $addr => $items) {
                $ext = json_encode([
                    'include' => $items,
                    'exclude' => $excludeByGw[$addr] ?? [],
                ], JSON_UNESCAPED_SLASHES) ?: '{}';
                self::dispatchFireAndForget($addr, Protocol::CMD_SEND_TO_ALL, $data, $ext, 0, 0, $flags);
            }
            return;
        }

        foreach (self::getAllGatewayAddresses() as $addr) {
            $ext = isset($excludeByGw[$addr])
                ? (json_encode(['exclude' => $excludeByGw[$addr]], JSON_UNESCAPED_SLASHES) ?: '{}')
                : '';
            self::dispatchFireAndForget($addr, Protocol::CMD_SEND_TO_ALL, $data, $ext, 0, 0, $flags);
        }
    }

    /**
     * @param string|int|list<string|int> $uid
     */
    public static function sendToUid(string|int|array $uid, string $data, bool $raw = false): void
    {
        $uids = self::normalizeStringList($uid);
        if ($uids === []) {
            return;
        }
        $ext = json_encode($uids, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES) ?: '[]';
        $flags = $raw ? Protocol::FLAG_RAW : 0;
        foreach (self::pushTargets('uid', $uids) as $addr) {
            self::dispatchFireAndForget($addr, Protocol::CMD_SEND_TO_UID, $data, $ext, 0, 0, $flags);
        }
    }

    /**
     * @param string|int|list<string|int> $group
     * @param ?list<string> $excludeClientId
     */
    public static function sendToGroup(
        string|int|array $group,
        string $data,
        ?array $excludeClientId = null,
        bool $raw = false
    ): void {
        $groups = self::normalizeStringList($group);
        if ($groups === []) {
            return;
        }
        $excludeByGw = self::partitionClientIds($excludeClientId ?? []);
        $flags = $raw ? Protocol::FLAG_RAW : 0;
        $default = json_encode(['groups' => $groups], JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES) ?: '{}';
        foreach (self::pushTargets('group', $groups) as $addr) {
            $ext = isset($excludeByGw[$addr])
                ? json_encode(['groups' => $groups, 'exclude' => $excludeByGw[$addr]], JSON_THROW_ON_ERROR)
                : $default;
            self::dispatchFireAndForget($addr, Protocol::CMD_SEND_TO_GROUP, $data, $ext, 0, 0, $flags);
        }
    }

    // ==================== 2. 不可靠 KCP OOB 快发 ====================

    public static function sendOobToClient(string $clientId, string $payload): bool
    {
        $info = ClientId::decode($clientId);
        if ($info === null) {
            return false;
        }
        if (self::$businessWorker !== null) {
            return self::sendAsyncToGateway($info['address'], [
                'cmd' => Protocol::CMD_SEND_OOB_TO_ONE,
                'epoch' => $info['epoch'],
                'connId' => $info['connId'],
                'body' => $payload,
            ]);
        }
        return (bool)self::syncRpc(
            $info['address'],
            Protocol::CMD_SEND_OOB_TO_ONE,
            $payload,
            '',
            $info['epoch'],
            $info['connId']
        );
    }

    /**
     * @param string|int|list<string|int> $uid
     */
    public static function sendOobToUid(string|int|array $uid, string $payload): void
    {
        $uids = self::normalizeStringList($uid);
        if ($uids === []) {
            return;
        }
        $ext = json_encode($uids, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES) ?: '[]';
        foreach (self::pushTargets('uid', $uids) as $addr) {
            self::dispatchFireAndForget($addr, Protocol::CMD_SEND_OOB_TO_UID, $payload, $ext);
        }
    }

    /**
     * @param string|int|list<string|int> $group
     * @param ?list<string> $excludeClientId
     */
    public static function sendOobToGroup(
        string|int|array $group,
        string $payload,
        ?array $excludeClientId = null
    ): void {
        $groups = self::normalizeStringList($group);
        if ($groups === []) {
            return;
        }
        $excludeByGw = self::partitionClientIds($excludeClientId ?? []);
        $default = json_encode(['groups' => $groups], JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES) ?: '{}';
        foreach (self::pushTargets('group', $groups) as $addr) {
            $ext = isset($excludeByGw[$addr])
                ? json_encode(['groups' => $groups, 'exclude' => $excludeByGw[$addr]], JSON_THROW_ON_ERROR)
                : $default;
            self::dispatchFireAndForget($addr, Protocol::CMD_SEND_OOB_TO_GROUP, $payload, $ext);
        }
    }

    // ==================== 3. 连接与路由管理 ====================

    public static function closeClient(string $clientId, ?string $data = null, bool $raw = false): bool
    {
        $info = ClientId::decode($clientId);
        if ($info === null) {
            return false;
        }
        $flags = $raw ? Protocol::FLAG_RAW : 0;
        $body = $data ?? '';
        if (self::$businessWorker !== null) {
            return self::sendAsyncToGateway($info['address'], [
                'cmd' => Protocol::CMD_CLOSE_CLIENT,
                'flags' => $flags,
                'epoch' => $info['epoch'],
                'connId' => $info['connId'],
                'body' => $body,
            ]);
        }
        return (bool)self::syncRpc(
            $info['address'],
            Protocol::CMD_CLOSE_CLIENT,
            $body,
            '',
            $info['epoch'],
            $info['connId'],
            $flags
        );
    }

    public static function bindUid(string $clientId, string|int $uid): void
    {
        $info = ClientId::decode($clientId);
        if ($info === null) {
            return;
        }
        self::dispatchFireAndForget(
            $info['address'],
            Protocol::CMD_BIND_UID,
            '',
            (string)$uid,
            $info['epoch'],
            $info['connId']
        );
    }

    public static function unbindUid(string $clientId, string|int $uid = ''): void
    {
        $info = ClientId::decode($clientId);
        if ($info === null) {
            return;
        }
        self::dispatchFireAndForget(
            $info['address'],
            Protocol::CMD_UNBIND_UID,
            '',
            (string)$uid,
            $info['epoch'],
            $info['connId']
        );
    }

    public static function joinGroup(string $clientId, string|int $group): void
    {
        $info = ClientId::decode($clientId);
        if ($info === null) {
            return;
        }
        self::dispatchFireAndForget(
            $info['address'],
            Protocol::CMD_JOIN_GROUP,
            '',
            (string)$group,
            $info['epoch'],
            $info['connId']
        );
    }

    public static function leaveGroup(string $clientId, string|int $group): void
    {
        $info = ClientId::decode($clientId);
        if ($info === null) {
            return;
        }
        self::dispatchFireAndForget(
            $info['address'],
            Protocol::CMD_LEAVE_GROUP,
            '',
            (string)$group,
            $info['epoch'],
            $info['connId']
        );
    }

    public static function ungroup(string|int $group): void
    {
        $g = (string)$group;
        if ($g === '') {
            return;
        }
        foreach (self::getAllGatewayAddresses() as $addr) {
            self::dispatchFireAndForget($addr, Protocol::CMD_UNGROUP, '', $g);
        }
    }

    /**
     * 按需设置连接轻量键值上下文（value 为 null 表示删除该键）。
     *
     * @param array<string, mixed> $kv
     */
    public static function setContext(string $clientId, array $kv): void
    {
        $info = ClientId::decode($clientId);
        if ($info === null || $kv === []) {
            return;
        }
        $body = json_encode($kv, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES) ?: '{}';
        self::dispatchFireAndForget(
            $info['address'],
            Protocol::CMD_CONTEXT_SET,
            $body,
            '',
            $info['epoch'],
            $info['connId']
        );
    }

    /**
     * @return array<string, mixed>
     */
    public static function getContext(string $clientId): array
    {
        $info = ClientId::decode($clientId);
        if ($info === null) {
            return [];
        }
        $res = self::syncRpc($info['address'], Protocol::CMD_CONTEXT_GET, '', '', $info['epoch'], $info['connId']);
        return is_array($res) ? $res : [];
    }

    // ==================== 4. 在线状态与 KCP 监控查询 ====================

    public static function isOnline(string $clientId): bool
    {
        $info = ClientId::decode($clientId);
        if ($info === null) {
            return false;
        }
        return (bool)self::syncRpc($info['address'], Protocol::CMD_IS_ONLINE, '', '', $info['epoch'], $info['connId']);
    }

    public static function isUidOnline(string|int $uid): bool
    {
        return self::getClientIdByUid($uid) !== [];
    }

    /**
     * @return list<string>
     */
    public static function getClientIdByUid(string|int $uid): array
    {
        $u = (string)$uid;
        if ($u === '') {
            return [];
        }
        return self::queryAll(Protocol::CMD_GET_CLIENTS_BY_UID, $u);
    }

    public static function getUidByClientId(string $clientId): ?string
    {
        $info = ClientId::decode($clientId);
        if ($info === null) {
            return null;
        }
        $res = self::syncRpc($info['address'], Protocol::CMD_GET_UID_BY_CLIENT, '', '', $info['epoch'], $info['connId']);
        return is_string($res) ? $res : null;
    }

    public static function getClientCountByGroup(string|int $group): int
    {
        $g = (string)$group;
        if ($g === '') {
            return 0;
        }
        return self::queryAll(Protocol::CMD_GET_GROUP_COUNT, $g);
    }

    public static function getAllClientCount(): int
    {
        return self::queryAll(Protocol::CMD_GET_ALL_COUNT);
    }

    /**
     * 返回客户端详细状态（含 KCP conv / srtt / rto / remoteAddress / uid / groups / context）。
     *
     * @return ?array<string, mixed>
     */
    public static function getClientInfo(string $clientId): ?array
    {
        $info = ClientId::decode($clientId);
        if ($info === null) {
            return null;
        }
        $res = self::syncRpc($info['address'], Protocol::CMD_GET_CLIENT_INFO, '', '', $info['epoch'], $info['connId']);
        return is_array($res) ? $res : null;
    }

    /**
     * 汇总集群内全部 KcpGateway 节点的 SNMP 监控快照（key 为 gatewayAddress）。
     *
     * @return array<string, array<string, mixed>>
     */
    public static function getGatewaySnmp(): array
    {
        return self::queryAll(Protocol::CMD_GET_SNMP);
    }

    /** 上一次同步聚合查询中未返回结果的 Gateway 地址。 */
    public static function getLastQueryFailures(): array
    {
        return self::$queryFailures;
    }

    /** 异步聚合回调签名为 function ($result, array $failedAddresses): void。 */
    public static function getAllClientCountAsync(callable $callback): void
    {
        self::queryAsync(Protocol::CMD_GET_ALL_COUNT, '', $callback);
    }

    public static function getClientCountByGroupAsync(string|int $group, callable $callback): void
    {
        self::queryAsync(Protocol::CMD_GET_GROUP_COUNT, (string)$group, $callback);
    }

    public static function getClientIdByUidAsync(string|int $uid, callable $callback): void
    {
        self::queryAsync(Protocol::CMD_GET_CLIENTS_BY_UID, (string)$uid, $callback);
    }

    public static function getGatewaySnmpAsync(callable $callback): void
    {
        self::queryAsync(Protocol::CMD_GET_SNMP, '', $callback);
    }

    private static function queryAsync(int $cmd, string $ext, callable $callback): void
    {
        if (!self::$businessWorker) {
            throw new RuntimeException('Async queries require a running BusinessWorker');
        }
        self::$businessWorker->queryGateways($cmd, $ext, self::$rpcTimeout,
            static function (array $results, array $failed) use ($callback, $cmd): void {
                $callback(self::aggregate($cmd, $results), $failed);
            }
        );
    }

    private static function aggregate(int $cmd, array $results): int|array
    {
        return match ($cmd) {
            Protocol::CMD_GET_SNMP => array_filter($results, 'is_array'),
            Protocol::CMD_GET_CLIENTS_BY_UID => array_values(array_filter(
                array_merge(...array_values(array_filter($results, 'is_array'))), 'is_string'
            )),
            default => array_sum(array_filter($results, 'is_int')),
        };
    }

    private static function queryAll(int $cmd, string $ext = ''): int|array
    {
        self::$queryFailures = [];
        $addresses = self::getAllGatewayAddresses();
        $id = self::nextRequestId();
        $results = ParallelQuery::run(
            $addresses,
            Protocol::encodePacket($cmd, '', $ext, 0, 0, $id),
            self::$rpcTimeout,
            $id,
            self::clientHello(0),
            self::$syncSockets
        );
        self::$queryFailures = array_values(array_diff($addresses, array_keys($results)));
        return self::aggregate($cmd, $results);
    }

    // ==================== Internal Transport Helpers ====================

    /** @return list<string> */
    public static function getAllGatewayAddresses(): array
    {
        if (self::$businessWorker !== null) {
            return self::$businessWorker->getQueryAddresses();
        }
        $registers = RegisterClient::addresses(self::$registerAddress);
        $key = [$registers, self::$secretKey];
        if (self::$cacheKey !== $key) {
            self::clearCache();
            self::$cacheKey = $key;
        }
        if (self::$cachedAddresses && microtime(true) - self::$cachedAt < self::$addressCacheTtl) {
            return self::$cachedAddresses;
        }
        $request = json_encode([
            'event' => 'get_addresses',
            'secret_key' => self::$secretKey,
        ], JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR) . "\n";
        $snapshots = ParallelQuery::run($registers, $request, self::$rpcTimeout);
        if (!$snapshots) {
            throw new RuntimeException('No Register returned a valid address list');
        }
        $addresses = [];
        foreach ($registers as $register) {
            foreach ($snapshots[$register] ?? [] as $address) {
                $addresses[$address] = true;
            }
        }
        self::$cachedAddresses = array_keys($addresses);
        self::$cachedAt = microtime(true);
        return self::$cachedAddresses;
    }

    /** 业务提供完整索引时只推到相关节点。未知、失效或异常时回退到全量。 */
    private static function pushTargets(string $kind, array $keys): array
    {
        $all = self::$businessWorker !== null
            ? array_keys(self::$businessWorker->getGatewayConnections())
            : self::getAllGatewayAddresses();
        if (self::$routeResolver === null) {
            return $all;
        }
        try {
            $targets = (self::$routeResolver)($kind, $keys, $all);
            if (!is_array($targets) || !$targets || array_diff($targets, $all)) {
                return $all;
            }
            return array_values(array_unique($targets));
        } catch (\Throwable) {
            return $all;
        }
    }

    private static function nextRequestId(): int
    {
        self::$reqSeq = self::$reqSeq >= 0x7fffffff ? 1 : self::$reqSeq + 1;
        return self::$reqSeq;
    }

    private static function clientHello(int $id): string
    {
        return Protocol::encodePacket(Protocol::CMD_WORKER_CONNECT, '', json_encode([
            'role' => 'client',
            'secret_key' => self::$secretKey,
        ], JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR), 0, 0, $id);
    }

    private static function dispatchFireAndForget(
        string $address,
        int $cmd,
        string $body = '',
        string $ext = '',
        int $epoch = 0,
        int $connId = 0,
        int $flags = 0
    ): bool {
        if (self::$businessWorker !== null) {
            return self::sendAsyncToGateway($address, [
                'cmd' => $cmd,
                'flags' => $flags,
                'epoch' => $epoch,
                'connId' => $connId,
                'ext' => $ext,
                'body' => $body,
            ]);
        }
        return self::syncSend($address, Protocol::encodePacket($cmd, $body, $ext, $epoch, $connId, 0, $flags));
    }

    /**
     * @param array<string, mixed> $packet
     */
    private static function sendAsyncToGateway(string $address, array $packet): bool
    {
        if (self::$businessWorker === null) {
            return false;
        }
        $conns = self::$businessWorker->getGatewayConnections();
        $conn = $conns[$address] ?? null;
        if ($conn === null) {
            return false;
        }
        return $conn->send($packet) !== false;
    }

    private static function syncSend(string $address, string $wire): bool
    {
        for ($attempt = 0; $attempt < 2; $attempt++) {
            $sock = self::getSyncSocket($address);
            if ($sock === null) {
                return false;
            }
            if (self::writeAll($sock, $wire)) {
                return true;
            }
            self::dropSyncSocket($address);
        }
        return false;
    }

    private static function syncRpc(
        string $address,
        int $cmd,
        string $body = '',
        string $ext = '',
        int $epoch = 0,
        int $connId = 0,
        int $flags = 0
    ): mixed {
        $reqId = self::nextRequestId();
        $wire = Protocol::encodePacket($cmd, $body, $ext, $epoch, $connId, $reqId, $flags);

        for ($attempt = 0; $attempt < 2; $attempt++) {
            $sock = self::getSyncSocket($address);
            if ($sock === null) {
                return null;
            }
            if (!self::writeAll($sock, $wire)) {
                self::dropSyncSocket($address);
                continue;
            }
            $resp = self::readPacket($sock);
            if ($resp !== null && $resp['cmd'] === Protocol::CMD_RESPONSE && $resp['reqId'] === $reqId) {
                return json_decode($resp['body'], true);
            }
            self::dropSyncSocket($address);
            if (in_array($cmd, [Protocol::CMD_SEND_TO_ONE, Protocol::CMD_SEND_OOB_TO_ONE, Protocol::CMD_CLOSE_CLIENT], true)) {
                return null; // 写入后未获得有效确认，不能盲目重发。
            }
        }
        return null;
    }

    /**
     * @return ?resource
     */
    private static function getSyncSocket(string $address)
    {
        if (isset(self::$syncSockets[$address])) {
            $s = self::$syncSockets[$address];
            if (is_resource($s) && !feof($s)) {
                return $s;
            }
            self::dropSyncSocket($address);
        }

        $sock = @stream_socket_client(
            "tcp://{$address}",
            $errno,
            $errstr,
            self::$rpcTimeout,
            STREAM_CLIENT_CONNECT
        );
        if (!is_resource($sock)) {
            return null;
        }
        stream_set_timeout($sock, (int)self::$rpcTimeout, (int)((self::$rpcTimeout - (int)self::$rpcTimeout) * 1_000_000));

        // Handshake as role=client (never receives Gateway upstream KCP events)
        $reqId = self::nextRequestId();
        $authWire = self::clientHello($reqId);
        if (!self::writeAll($sock, $authWire)) {
            @fclose($sock);
            return null;
        }
        $resp = self::readPacket($sock);
        if ($resp === null || $resp['cmd'] !== Protocol::CMD_RESPONSE || $resp['reqId'] !== $reqId) {
            @fclose($sock);
            return null;
        }

        self::$syncSockets[$address] = $sock;
        return $sock;
    }

    private static function dropSyncSocket(string $address): void
    {
        if (isset(self::$syncSockets[$address])) {
            if (is_resource(self::$syncSockets[$address])) {
                @fclose(self::$syncSockets[$address]);
            }
            unset(self::$syncSockets[$address]);
        }
    }

    private static function closeSyncSockets(): void
    {
        foreach (self::$syncSockets as $s) {
            if (is_resource($s)) {
                @fclose($s);
            }
        }
        self::$syncSockets = [];
    }

    /**
     * @param resource $sock
     */
    private static function writeAll($sock, string $data): bool
    {
        $len = strlen($data);
        $written = 0;
        while ($written < $len) {
            $n = @fwrite($sock, $written === 0 ? $data : substr($data, $written));
            if ($n === false || $n === 0) {
                return false;
            }
            $written += $n;
        }
        return true;
    }

    /**
     * @param resource $sock
     * @return ?array{cmd:int,flags:int,epoch:int,connId:int,reqId:int,ext:string,body:string}
     */
    private static function readPacket($sock): ?array
    {
        $hdr = self::readExact($sock, Protocol::HEADER_LEN);
        if ($hdr === null) {
            return null;
        }
        $totalLen = unpack('Nlen', $hdr)['len'];
        if ($totalLen < Protocol::HEADER_LEN || $totalLen > Protocol::MAX_PACKAGE_SIZE) {
            return null;
        }
        $remain = $totalLen - Protocol::HEADER_LEN;
        $rest = $remain > 0 ? self::readExact($sock, $remain) : '';
        if ($rest === null) {
            return null;
        }
        return Protocol::decodePacket($hdr . $rest);
    }

    /**
     * @param resource $sock
     */
    private static function readExact($sock, int $length): ?string
    {
        $buf = '';
        while (strlen($buf) < $length) {
            $chunk = @fread($sock, $length - strlen($buf));
            if ($chunk === false || $chunk === '') {
                return null;
            }
            $buf .= $chunk;
        }
        return $buf;
    }

    /**
     * @param list<string> $clientIds
     * @return array<string, list<array{0:int,1:int}>>
     */
    private static function partitionClientIds(array $clientIds): array
    {
        $byGw = [];
        foreach ($clientIds as $cid) {
            $info = ClientId::decode($cid);
            if ($info !== null) {
                $byGw[$info['address']][] = [$info['epoch'], $info['connId']];
            }
        }
        return $byGw;
    }

    /**
     * @param string|int|list<string|int> $input
     * @return list<string>
     */
    private static function normalizeStringList(string|int|array $input): array
    {
        $arr = is_array($input) ? $input : [$input];
        $out = [];
        foreach ($arr as $item) {
            $s = (string)$item;
            if ($s !== '') {
                $out[] = $s;
            }
        }
        return array_values($out);
    }
}
