<?php

declare(strict_types=1);

namespace Workerman\KcpGateway\Lib;

/**
 * 当前 BusinessWorker 事件回调期间的只读上下文信息。
 */
final class Context
{
    public static string $clientId = '';
    public static string $gatewayAddress = '';
    public static string $remoteAddress = '';
    public static string $localAddress = '';
    public static int $conv = 0;

    public static function reset(): void
    {
        self::$clientId = '';
        self::$gatewayAddress = '';
        self::$remoteAddress = '';
        self::$localAddress = '';
        self::$conv = 0;
    }
}
