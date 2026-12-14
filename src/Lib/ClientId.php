<?php

declare(strict_types=1);

namespace Workerman\KcpGateway\Lib;

use InvalidArgumentException;
use function bin2hex;
use function ctype_xdigit;
use function hex2bin;
use function ip2long;
use function long2ip;
use function pack;
use function strlen;
use function unpack;

/**
 * 全局唯一 client_id 编解码器（28 位十六进制 / 14 字节二进制）：
 *
 *   | lanIp (4B BE) | lanPort (2B BE) | epoch (4B BE) | connId (4B BE) |
 *
 * 设计要点：
 * - O(1) 直接反解目标 KcpGateway 内网地址（ip:port），单播推送无需查询 Register；
 * - 携带 Gateway 进程启动时生成的 32 位 epoch，重启后旧 client_id 自动失效防串号；
 * - 32 位 connId 支持单 Worker 42 亿次连接递增无回绕。
 */
final class ClientId
{
    public const HEX_LENGTH = 28;
    public const BIN_LENGTH = 14;

    public static function encode(string $lanIp, int $lanPort, int $epoch, int $connId): string
    {
        $ipLong = ip2long($lanIp);
        if ($ipLong === false) {
            throw new InvalidArgumentException("Invalid IPv4 lanIp: {$lanIp}");
        }
        if ($lanPort < 1 || $lanPort > 65535) {
            throw new InvalidArgumentException("Invalid lanPort: {$lanPort}");
        }
        if ($epoch < 1 || $connId < 1) {
            throw new InvalidArgumentException("epoch and connId must be positive integers");
        }
        return bin2hex(pack('NnNN', $ipLong, $lanPort, $epoch & 0xFFFFFFFF, $connId & 0xFFFFFFFF));
    }

    /**
     * @return ?array{ip:string,port:int,address:string,epoch:int,connId:int}
     */
    public static function decode(string $clientId): ?array
    {
        if (strlen($clientId) !== self::HEX_LENGTH || !ctype_xdigit($clientId)) {
            return null;
        }
        $bin = hex2bin($clientId);
        if ($bin === false || strlen($bin) !== self::BIN_LENGTH) {
            return null;
        }
        /** @var array{ip:int,port:int,epoch:int,connId:int} $u */
        $u = unpack('Nip/nport/Nepoch/NconnId', $bin);
        $ip = long2ip($u['ip']);
        if ($u['port'] < 1 || $u['epoch'] < 1 || $u['connId'] < 1) {
            return null;
        }
        return [
            'ip' => $ip,
            'port' => $u['port'],
            'address' => "{$ip}:{$u['port']}",
            'epoch' => $u['epoch'],
            'connId' => $u['connId'],
        ];
    }

    public static function isValid(string $clientId): bool
    {
        return self::decode($clientId) !== null;
    }
}
