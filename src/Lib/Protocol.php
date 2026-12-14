<?php

declare(strict_types=1);

namespace Workerman\KcpGateway\Lib;

use InvalidArgumentException;
use Workerman\Connection\ConnectionInterface;
use Workerman\Protocols\ProtocolInterface;
use function is_array;
use function pack;
use function strlen;
use function substr;
use function unpack;

/**
 * KcpGateway <-> BusinessWorker / External Gateway 内部二进制通信协议。
 *
 * 20 字节定长头：
 *   | totalLen(4B BE) | cmd(1B) | flags(1B) | epoch(4B BE) | connId(4B BE) | reqId(4B BE) | extLen(2B BE) | ext | body |
 *
 * body 承载原始二进制业务数据（Protobuf/MsgPack/JSON 均零转义）。
 */
final class Protocol implements ProtocolInterface
{
    public const HEADER_LEN = 20;
    public const MAX_PACKAGE_SIZE = 16777216; // 16 MB

    public const FLAG_RAW = 0x01;

    // Gateway -> BusinessWorker events
    public const CMD_ON_CONNECT = 1;
    public const CMD_ON_MESSAGE = 2;
    public const CMD_ON_OOB = 3;
    public const CMD_ON_CLOSE = 4;

    // BusinessWorker / External -> Gateway push commands
    public const CMD_SEND_TO_ONE = 10;
    public const CMD_SEND_OOB_TO_ONE = 11;
    public const CMD_SEND_TO_ALL = 12;
    public const CMD_SEND_TO_UID = 13;
    public const CMD_SEND_OOB_TO_UID = 14;
    public const CMD_SEND_TO_GROUP = 15;
    public const CMD_SEND_OOB_TO_GROUP = 16;

    // Connection / routing / context management
    public const CMD_BIND_UID = 20;
    public const CMD_UNBIND_UID = 21;
    public const CMD_JOIN_GROUP = 22;
    public const CMD_LEAVE_GROUP = 23;
    public const CMD_UNGROUP = 24;
    public const CMD_CLOSE_CLIENT = 25;
    public const CMD_CONTEXT_SET = 26;
    public const CMD_CONTEXT_GET = 27;

    // Synchronous query RPCs
    public const CMD_IS_ONLINE = 30;
    public const CMD_GET_CLIENT_INFO = 31;
    public const CMD_GET_CLIENTS_BY_UID = 32;
    public const CMD_GET_UID_BY_CLIENT = 33;
    public const CMD_GET_GROUP_COUNT = 34;
    public const CMD_GET_ALL_COUNT = 35;
    public const CMD_GET_SNMP = 36;

    // Handshake / keepalive / RPC response
    public const CMD_WORKER_CONNECT = 40;
    public const CMD_PING = 41;
    public const CMD_RESPONSE = 50;

    public static function input(string $buffer, ConnectionInterface $connection): int
    {
        $len = strlen($buffer);
        if ($len < self::HEADER_LEN) {
            return 0;
        }
        $totalLen = unpack('Nlen', $buffer)['len'];
        if ($totalLen < self::HEADER_LEN || $totalLen > self::MAX_PACKAGE_SIZE) {
            $connection->close();
            return 0;
        }
        if ($len < $totalLen) {
            return 0;
        }
        return $totalLen;
    }

    /**
     * @param mixed $data
     */
    public static function encode(mixed $data, ConnectionInterface $connection): string
    {
        if (!is_array($data) || !isset($data['cmd'])) {
            throw new InvalidArgumentException('Protocol::encode expects an array with "cmd"');
        }
        return self::encodePacket(
            (int)$data['cmd'],
            (string)($data['body'] ?? ''),
            (string)($data['ext'] ?? ''),
            (int)($data['epoch'] ?? 0),
            (int)($data['connId'] ?? 0),
            (int)($data['reqId'] ?? 0),
            (int)($data['flags'] ?? 0)
        );
    }

    /**
     * @return array{cmd:int,flags:int,epoch:int,connId:int,reqId:int,ext:string,body:string}
     */
    public static function decode(string $buffer, ConnectionInterface $connection): array
    {
        return self::decodePacket($buffer);
    }

    public static function encodePacket(
        int $cmd,
        string $body = '',
        string $ext = '',
        int $epoch = 0,
        int $connId = 0,
        int $reqId = 0,
        int $flags = 0
    ): string {
        $extLen = strlen($ext);
        if ($extLen > 0xFFFF) {
            throw new InvalidArgumentException("Protocol ext length exceeds 65535 bytes: {$extLen}");
        }
        $totalLen = self::HEADER_LEN + $extLen + strlen($body);
        if ($totalLen > self::MAX_PACKAGE_SIZE) {
            throw new InvalidArgumentException("Protocol package exceeds max size: {$totalLen}");
        }
        return pack(
            'NCCNNNn',
            $totalLen,
            $cmd & 0xFF,
            $flags & 0xFF,
            $epoch & 0xFFFFFFFF,
            $connId & 0xFFFFFFFF,
            $reqId & 0xFFFFFFFF,
            $extLen
        ) . $ext . $body;
    }

    /**
     * @return array{cmd:int,flags:int,epoch:int,connId:int,reqId:int,ext:string,body:string}
     */
    public static function decodePacket(string $buffer): array
    {
        if (strlen($buffer) < self::HEADER_LEN) {
            throw new InvalidArgumentException('Truncated Protocol packet');
        }
        /** @var array{totalLen:int,cmd:int,flags:int,epoch:int,connId:int,reqId:int,extLen:int} $hdr */
        $hdr = unpack('NtotalLen/Ccmd/Cflags/Nepoch/NconnId/NreqId/nextLen', $buffer);
        $extLen = $hdr['extLen'];
        $extEnd = self::HEADER_LEN + $extLen;
        if ($extEnd > strlen($buffer)) {
            throw new InvalidArgumentException('Protocol extLen exceeds packet length');
        }
        return [
            'cmd' => $hdr['cmd'],
            'flags' => $hdr['flags'],
            'epoch' => $hdr['epoch'],
            'connId' => $hdr['connId'],
            'reqId' => $hdr['reqId'],
            'ext' => $extLen > 0 ? substr($buffer, self::HEADER_LEN, $extLen) : '',
            'body' => substr($buffer, $extEnd),
        ];
    }
}
