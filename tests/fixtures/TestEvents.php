<?php

declare(strict_types=1);

namespace Workerman\KcpGateway\Tests;

use Workerman\KcpGateway\BusinessWorker;
use Workerman\KcpGateway\Gateway;
use Workerman\KcpGateway\Lib\Context;
use function explode;
use function json_encode;
use function str_starts_with;
use function substr;

/**
 * 集成测试专用业务事件处理器（支持可靠消息、OOB、uid、group、context 与断连通知）。
 */
final class TestEvents
{
    public static string $logFile = '';

    public static function onWorkerStart(BusinessWorker $worker): void
    {
        self::log('worker_start:' . $worker->id);
    }

    /**
     * @param array<string, mixed> $context
     */
    public static function onConnect(string $clientId, array $context): void
    {
        self::log("connect:{$clientId}:conv=" . (int)($context['conv'] ?? 0));
        Gateway::sendToClient($clientId, "WELCOME:{$clientId}:" . (int)($context['conv'] ?? 0));
    }

    public static function onMessage(string $clientId, string $message): void
    {
        if (str_starts_with($message, 'BIND:')) {
            $uid = substr($message, 5);
            Gateway::bindUid($clientId, $uid);
            Gateway::sendToClient($clientId, "BOUND:{$uid}");
            return;
        }
        if (str_starts_with($message, 'JOIN:')) {
            $grp = substr($message, 5);
            Gateway::joinGroup($clientId, $grp);
            Gateway::sendToClient($clientId, "JOINED:{$grp}");
            return;
        }
        if (str_starts_with($message, 'LEAVE:')) {
            $grp = substr($message, 6);
            Gateway::leaveGroup($clientId, $grp);
            Gateway::sendToClient($clientId, "LEFT:{$grp}");
            return;
        }
        if (str_starts_with($message, 'GROUP:')) {
            [$grp, $msg] = explode(':', substr($message, 6), 2);
            Gateway::sendToGroup($grp, "GRP[{$grp}]:{$msg}", [$clientId]);
            return;
        }
        if (str_starts_with($message, 'UID:')) {
            [$uid, $msg] = explode(':', substr($message, 4), 2);
            Gateway::sendToUid($uid, "DM[{$uid}]:{$msg}");
            return;
        }
        if (str_starts_with($message, 'CTXSET:')) {
            [$k, $v] = explode('=', substr($message, 7), 2);
            Gateway::setContext($clientId, [$k => $v]);
            Gateway::sendToClient($clientId, "CTXOK:{$k}");
            return;
        }
        if ($message === 'CTXGET') {
            $ctx = Gateway::getContext($clientId);
            Gateway::sendToClient($clientId, 'CTX:' . json_encode($ctx));
            return;
        }
        if ($message === 'ASYNC') {
            Gateway::sendToClient($clientId, 'UID-AT-ARRIVAL:' . Context::$uid);
            $reply = static fn (string $key) => static function ($value, array $failed) use ($clientId, $key): void {
                $count = is_array($value) ? count($value) : $value;
                Gateway::sendToClient($clientId, "ASYNC-{$key}:{$count}:" . count($failed));
            };
            Gateway::getAllClientCountAsync($reply('COUNT'));
            Gateway::getClientCountByGroupAsync('room-1', $reply('GROUP'));
            Gateway::getClientIdByUidAsync('alice', $reply('UID'));
            Gateway::getGatewaySnmpAsync($reply('SNMP'));
            return;
        }
        if ($message === 'WHOAMI') {
            Gateway::sendToClient($clientId, 'ME:' . Context::$clientId . '@' . Context::$gatewayAddress);
            return;
        }
        // Default: echo back preserving exact binary bytes & order
        Gateway::sendToClient($clientId, 'ECHO:' . $message);
    }

    public static function onOob(string $clientId, string $payload): void
    {
        if (str_starts_with($payload, 'OOBGRP:')) {
            [$grp, $msg] = explode(':', substr($payload, 7), 2);
            Gateway::sendOobToGroup($grp, "OOBGRP[{$grp}]:{$msg}", [$clientId]);
            return;
        }
        Gateway::sendOobToClient($clientId, 'OOB:' . $payload);
    }

    public static function onClose(string $clientId): void
    {
        self::log("close:{$clientId}");
    }

    private static function log(string $line): void
    {
        if (self::$logFile !== '') {
            @file_put_contents(self::$logFile, $line . "\n", FILE_APPEND | LOCK_EX);
        }
    }
}
