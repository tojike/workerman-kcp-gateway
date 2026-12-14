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
            'biz_pid' => getmypid(),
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
            case 'ping':
                Gateway::sendToClient($clientId, json_encode([
                    'type' => 'pong',
                    'seq' => $req['seq'] ?? 0,
                    'ts' => $req['ts'] ?? 0,
                    'biz_pid' => getmypid(),
                ], JSON_UNESCAPED_SLASHES));
                break;

            case 'login':
                $uid = (string)($req['uid'] ?? '');
                if ($uid !== '') {
                    Gateway::bindUid($clientId, $uid);
                    Gateway::sendToClient($clientId, json_encode(['type' => 'login_ok', 'uid' => $uid]));
                }
                break;

            case 'dm':
                $to = (string)($req['to'] ?? '');
                if ($to !== '') {
                    Gateway::sendToUid($to, json_encode([
                        'type' => 'dm',
                        'from' => Gateway::getUidByClientId($clientId) ?? $clientId,
                        'text' => (string)($req['text'] ?? ''),
                    ], JSON_UNESCAPED_UNICODE));
                }
                break;

            case 'join':
                $room = (string)($req['room'] ?? 'lobby');
                Gateway::joinGroup($clientId, $room);
                Gateway::sendToClient($clientId, json_encode(['type' => 'join_ok', 'room' => $room]));
                Gateway::sendToGroup($room, json_encode([
                    'type' => 'joined',
                    'room' => $room,
                    'client_id' => $clientId,
                ]), [$clientId]);
                break;

            case 'leave':
                $room = (string)($req['room'] ?? 'lobby');
                Gateway::leaveGroup($clientId, $room);
                Gateway::sendToClient($clientId, json_encode(['type' => 'leave_ok', 'room' => $room]));
                break;

            case 'say':
                $room = (string)($req['room'] ?? 'lobby');
                $excludeSelf = !empty($req['exclude_self']);
                Gateway::sendToGroup($room, json_encode([
                    'type' => 'chat',
                    'room' => $room,
                    'from' => Gateway::getUidByClientId($clientId) ?? $clientId,
                    'text' => (string)($req['text'] ?? ''),
                ], JSON_UNESCAPED_UNICODE), $excludeSelf ? [$clientId] : null);
                break;

            case 'ctx_set':
                $kv = is_array($req['kv'] ?? null) ? $req['kv'] : [];
                Gateway::setContext($clientId, $kv);
                Gateway::sendToClient($clientId, json_encode(['type' => 'ctx_ok']));
                break;

            case 'info':
                Gateway::sendToClient($clientId, json_encode([
                    'type' => 'info',
                    'info' => Gateway::getClientInfo($clientId),
                    'biz_pid' => getmypid(),
                ], JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES));
                break;

            case 'slow':
                // Simulate synchronous blocking DB/HTTP I/O inside BusinessWorker (capped to 2s)
                $ms = max(10, min(2000, (int)($req['ms'] ?? 200)));
                usleep($ms * 1000);
                Gateway::sendToClient($clientId, json_encode([
                    'type' => 'slow_done',
                    'ms' => $ms,
                    'biz_pid' => getmypid(),
                ]));
                break;

            case 'echo_large':
                Gateway::sendToClient($clientId, json_encode([
                    'type' => 'large_ok',
                    'len' => strlen((string)($req['data'] ?? '')),
                    'sha1' => sha1((string)($req['data'] ?? '')),
                ]));
                break;

            default:
                Gateway::sendToClient($clientId, json_encode(['type' => 'echo', 'data' => $req]));
                break;
        }
    }

    public static function onOob(string $clientId, string $payload): void
    {
        // KCP 不可靠低延迟带外通道（如高频位置/状态快照，需开启 FEC）
        if (str_starts_with($payload, 'room:')) {
            [$room, $data] = explode(':', substr($payload, 5), 2);
            Gateway::sendOobToGroup($room, "room-oob:{$room}:{$data}", [$clientId]);
            return;
        }
        Gateway::sendOobToClient($clientId, 'oob-ack:' . $payload);
    }

    public static function onClose(string $clientId): void
    {
        Worker::safeEcho("[Events] onClose client={$clientId}\n");
    }
}
