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
    /** 上行消息到达 Gateway 时的绑定 UID，未绑定为 null。 */
    public static ?string $uid = null;
    public static int $conv = 0;

    public static function reset(): void
    {
        self::$clientId = '';
        self::$gatewayAddress = '';
        self::$remoteAddress = '';
        self::$localAddress = '';
        self::$uid = null;
        self::$conv = 0;
    }
}
