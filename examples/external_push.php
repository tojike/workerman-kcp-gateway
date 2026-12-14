<?php

declare(strict_types=1);

/**
 * 演示从外部 PHP（Webman / Laravel / PHP-FPM / Cron CLI）直接向 KCP 客户端推送消息与查询监控。
 */

require_once __DIR__ . '/../vendor/autoload.php';

use Workerman\KcpGateway\Gateway;

Gateway::$registerAddress = getenv('REGISTER_ADDR') ?: '127.0.0.1:1236';
Gateway::$secretKey = getenv('GW_SECRET') ?: 'change-me-secret';

// 1. 按 uid 推送（跨节点多设备自动送达）
Gateway::sendToUid('alice', json_encode(['type' => 'system_notice', 'text' => 'Server maintenance in 10m']));

// 2. 按房间广播
Gateway::sendToGroup('lobby', json_encode(['type' => 'broadcast', 'text' => 'Welcome everyone!']));

// 3. 查询在线总人数与各 KcpGateway 节点的 SNMP 监控快照
echo 'Total online KCP clients: ' . Gateway::getAllClientCount() . "\n";
echo "Gateway SNMP snapshots:\n" . json_encode(Gateway::getGatewaySnmp(), JSON_PRETTY_PRINT) . "\n";
