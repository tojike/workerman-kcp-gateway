<?php

declare(strict_types=1);

namespace Workerman\KcpGateway\Lib;

use InvalidArgumentException;

/**
 * 同步调用方的批量只读请求。并行建连、写入和分帧读取，共享一次截止时间。
 * Register 使用单次文本连接。Gateway 首次查询前串接无回包鉴权帧，成功后复用连接。
 */
final class ParallelQuery
{
    /** @param list<string> $addresses
     *  @param array<string, resource> $pool
     *  @return array<string, mixed>
     */
    public static function run(
        array $addresses,
        string $wire,
        float $timeout,
        ?int $reqId = null,
        string $hello = '',
        array &$pool = []
    ): array {
        $end = hrtime(true) + $timeout * 1e9;
        $pending = array_reverse($addresses);
        $active = $out = $buffers = $results = $reused = [];
        try {
            while (($pending || $active) && hrtime(true) < $end) {
                while ($pending && count($active) < 64 && hrtime(true) < $end) {
                    $address = array_pop($pending);
                    $sock = $pool[$address] ?? null;
                    unset($pool[$address]);
                    if (is_resource($sock) && !feof($sock)) {
                        $reused[$address] = true;
                        $out[$address] = $wire;
                    } else {
                        if (is_resource($sock)) {
                            fclose($sock);
                        }
                        $sock = @stream_socket_client("tcp://{$address}", $errno, $error, 0,
                            STREAM_CLIENT_ASYNC_CONNECT | STREAM_CLIENT_CONNECT);
                        if (!$sock) {
                            continue;
                        }
                        $out[$address] = $hello . $wire;
                    }
                    stream_set_blocking($sock, false);
                    $active[$address] = $sock;
                    $buffers[$address] = '';
                }
                if (!$active) {
                    break;
                }
                $read = array_diff_key($active, $out);
                $write = array_intersect_key($active, $out);
                $except = $active;
                $us = max(0, (int)(($end - hrtime(true)) / 1000));
                if (!@stream_select($read, $write, $except, intdiv($us, 1000000), $us % 1000000)) {
                    break;
                }
                foreach ($except + $write + $read as $address => $sock) {
                    if (!isset($except[$address]) && isset($write[$address])) {
                        $n = @fwrite($sock, $out[$address]);
                        if ($n > 0) {
                            $out[$address] = substr($out[$address], $n);
                            if ($out[$address] === '') {
                                unset($out[$address]);
                            }
                            continue;
                        }
                    } elseif (!isset($except[$address])) {
                        $chunk = @fread($sock, 65536);
                        if ($chunk !== false && ($chunk !== '' || !feof($sock))) {
                            $buffers[$address] .= $chunk;
                            try {
                                $value = self::parse($buffers[$address], $reqId);
                                if ($value === null) {
                                    continue;
                                }
                                $results[$address] = $value;
                            } catch (InvalidArgumentException) {
                                // 无效响应仅淘汰该连接。
                            }
                        }
                    }

                    if (isset($results[$address]) && $reqId !== null) {
                        stream_set_blocking($sock, true);
                        stream_set_timeout($sock, (int)$timeout, (int)(($timeout - (int)$timeout) * 1000000));
                        $pool[$address] = $sock;
                    } else {
                        fclose($sock);
                        // 仅在复用旧连接失败时重建一次。写操作不经过此路径。
                        if (isset($reused[$address])) {
                            $pending[] = $address;
                            unset($reused[$address]);
                        }
                    }
                    unset($active[$address], $out[$address], $buffers[$address]);
                }
            }
        } finally {
            foreach ($active as $sock) {
                fclose($sock);
            }
        }
        return $results;
    }

    /** null 表示分帧尚未完成。 */
    private static function parse(string $buffer, ?int $reqId): array|int|null
    {
        $length = strlen($buffer);
        if ($length > Protocol::MAX_PACKAGE_SIZE) {
            throw new InvalidArgumentException('Oversized response');
        }
        if ($reqId === null) {
            if (!str_contains($buffer, "\n")) {
                return null;
            }
            $data = json_decode($buffer, true);
            $list = is_array($data) ? RegisterClient::snapshot($data) : null;
            return $list ?? throw new InvalidArgumentException('Invalid Register response');
        }
        if ($length < Protocol::HEADER_LEN) {
            return null;
        }
        $size = unpack('N', $buffer)[1];
        if ($size > Protocol::MAX_PACKAGE_SIZE || $length > $size) {
            throw new InvalidArgumentException('Invalid packet size');
        }
        if ($length < $size) {
            return null;
        }
        $packet = Protocol::decodePacket($buffer);
        if ($packet['cmd'] !== Protocol::CMD_RESPONSE || $packet['reqId'] !== $reqId) {
            throw new InvalidArgumentException('Unexpected RPC response');
        }
        $data = json_decode($packet['body'], true);
        // 旧网关对计数 0 会返回 JSON null。
        if ($packet['body'] === 'null') {
            return 0;
        }
        if (!is_int($data) && !is_array($data)) {
            throw new InvalidArgumentException('Invalid query response');
        }
        return $data;
    }
}
