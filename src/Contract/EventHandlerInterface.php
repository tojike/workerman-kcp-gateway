<?php

declare(strict_types=1);

namespace Workerman\KcpGateway\Contract;

use Workerman\KcpGateway\BusinessWorker;

/**
 * 可选的业务事件处理接口；也可直接在自定义 Events 类中实现所需的部分静态方法。
 */
interface EventHandlerInterface
{
    public static function onWorkerStart(BusinessWorker $worker): void;

    /**
     * @param array{remoteAddress?:string,localAddress?:string,conv?:int,gatewayAddress?:string} $context
     */
    public static function onConnect(string $clientId, array $context): void;

    public static function onMessage(string $clientId, string $message): void;

    public static function onOob(string $clientId, string $payload): void;

    public static function onClose(string $clientId): void;

    public static function onWorkerStop(BusinessWorker $worker): void;
}
