<?php

declare(strict_types=1);

use Workerman\KcpGateway\BusinessWorker;
use Workerman\KcpGateway\Gateway;
use Workerman\Worker;

/**
 * 示例业务事件处理类：可在回调内直接执行同步 PDO / Redis / HTTP 等阻塞 I/O，
 * 且热重启 BusinessWorker 时客户端 KCP 会话完全不断连。
 */
class Events
{
    public static function onWorkerStart(BusinessWorker $worker): void
    {
        Worker::safeEcho("[Events] BusinessWorker#{$worker->id} pid=" . getmypid() . " started\n");
    }

    /**
     * @param array<string, mixed> $context
     */
    public static function onConnect(string $clientId, array $context): void
    {
        $conv = (int)($context['conv'] ?? 0);
        $remote = (string)($context['remoteAddress'] ?? '');
        Worker::safeEcho("[Events] onConnect client={$clientId} conv={$conv} remote={$remote}\n");
        Gateway::sendToClient($clientId, json_encode([
            'type' => 'welcome',
            'client_id' => $clientId,
            'conv' => $conv,
        ], JSON_UNESCAPED_SLASHES));
    }

    public static function onMessage(string $clientId, string $message): void
    {
        $req = json_decode($message, true);
        if (!is_array($req)) {
            Gateway::sendToClient($clientId, "echo:{$message}");
            return;
        }

        switch ($req['cmd'] ?? '') {
            case 'login':
                $uid = (string)($req['uid'] ?? '');
                if ($uid !== '') {
                    Gateway::bindUid($clientId, $uid);
                    Gateway::sendToClient($clientId, json_encode(['type' => 'login_ok', 'uid' => $uid]));
                }
                break;

            case 'join':
                $room = (string)($req['room'] ?? 'lobby');
                Gateway::joinGroup($clientId, $room);
                Gateway::sendToGroup($room, json_encode([
                    'type' => 'joined',
                    'room' => $room,
                    'client_id' => $clientId,
                ]), [$clientId]);
                break;

            case 'say':
                $room = (string)($req['room'] ?? 'lobby');
                Gateway::sendToGroup($room, json_encode([
                    'type' => 'chat',
                    'room' => $room,
                    'from' => Gateway::getUidByClientId($clientId) ?? $clientId,
                    'text' => (string)($req['text'] ?? ''),
                ], JSON_UNESCAPED_UNICODE));
                break;

            default:
                Gateway::sendToClient($clientId, json_encode(['type' => 'echo', 'data' => $req]));
                break;
        }
    }

    public static function onOob(string $clientId, string $payload): void
    {
        // KCP 不可靠低延迟带外通道（如高频位置/状态快照，需开启 FEC）
        Gateway::sendOobToClient($clientId, 'oob-ack:' . $payload);
    }

    public static function onClose(string $clientId): void
    {
        Worker::safeEcho("[Events] onClose client={$clientId}\n");
    }
}
