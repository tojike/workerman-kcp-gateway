# Workerman-KCP-Gateway

[中文](README.md) | **English**

[![PHP](https://img.shields.io/badge/PHP-%3E%3D8.1-777BB4.svg)](https://www.php.net/)
[![Workerman](https://img.shields.io/badge/Workerman-5.x-009688.svg)](https://www.workerman.net/)
[![workerman-kcp](https://img.shields.io/badge/workerman--kcp-%5E1.1-00ADD8.svg)](https://github.com/tojike/workerman-kcp)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](MIT-LICENSE.txt)

A distributed **KCP Gateway framework** (`Register` + `KcpGateway` + `BusinessWorker` + static `Gateway` API) built on [`tojike/workerman-kcp`](https://github.com/tojike/workerman-kcp) and **Workerman 5**.

Inspired by Workerman's `GatewayWorker`, it decouples KCP network I/O from business logic so you can write **normal synchronous PHP (PDO / ORM / Redis / HTTP)** inside business workers while keeping **weak-network KCP resilience, AES-256-GCM encryption, Reed-Solomon FEC, OOB fast path, zero-downtime business reloads without dropping KCP sessions, and multi-node push**.

---

## Key Features

- **Clean Access / Business Separation**
  - `KcpGateway` (extends `KcpWorker`, `reloadable = false` by default): handles UDP/KCP ARQ, encryption, FEC, OOB, and local `uid`/`group` indices with zero blocking I/O.
  - `BusinessWorker` (`reloadable = true` by default): executes synchronous DB/HTTP/ORM logic freely. Running `php start_business.php reload` updates business code with **zero KCP client disconnects**.
  - `Register`: lightweight stateless service discovery broadcasting live `KcpGateway` endpoints; auto-reconnects within 1s on restart without breaking active gateway-worker pipes.
- **Purpose-Built for KCP & Modern PHP**
  - **Native KCP OOB Channel**: `Events::onOob()` and `Gateway::sendOobToClient / sendOobToUid / sendOobToGroup`.
  - **Epoch-Guarded 28-char Hex `client_id`** (`lanIp(4B) + lanPort(2B) + epoch(4B) + connId(4B)`): O(1) gateway address decoding without querying Register; stale `client_id`s from before a Gateway restart are rejected automatically by `epoch` mismatch.
  - **Sticky Per-Connection Routing**: pins each KCP stream to one `BusinessWorker` for strict FIFO `onMessage` ordering, transparently rebinding on worker reload or failover (custom `$router` callback also supported).
  - **20-Byte Binary Internal Framing**: zero-escape raw binary payload forwarding (Protobuf/MsgPack ready), no per-packet `$_SESSION` serialization overhead (uses on-demand `Gateway::setContext / getContext` instead).
  - **Internal Backpressure Guard**: `KcpGateway::$maxInternalSendBuffer` (default 10MB) protects edge memory when business workers stall.
- **Unified `Gateway` Static API**
  - Reuses persistent internal async TCP connections inside `BusinessWorker`;
  - Works seamlessly from external **Webman / Laravel / PHP-FPM / CLI** processes by setting `Gateway::$registerAddress`.

---

## Installation

```bash
composer require tojike/workerman-kcp-gateway
```

Requirements: PHP `>= 8.1` (`workerman/workerman ^5.0`, `tojike/workerman-kcp ^1.1`). On Linux production, install `ext-event`, `ext-pcntl`, `ext-posix`, and PHP 8.3+ OPcache Tracing JIT.

---

## Quick Start

### 1. Implement `Events.php`

```php
<?php

use Workerman\KcpGateway\Gateway;

class Events
{
    public static function onConnect(string $clientId, array $context): void
    {
        Gateway::sendToClient($clientId, json_encode(['type' => 'welcome', 'client_id' => $clientId]));
    }

    public static function onMessage(string $clientId, string $message): void
    {
        // Safe to run synchronous PDO / ORM / Redis / HTTP here
        $req = json_decode($message, true);
        if (($req['cmd'] ?? '') === 'login') {
            Gateway::bindUid($clientId, $req['uid']);
            Gateway::joinGroup($clientId, 'room-1');
            Gateway::sendToClient($clientId, '{"type":"login_ok"}');
            return;
        }
        if (($req['cmd'] ?? '') === 'say') {
            Gateway::sendToGroup('room-1', $message, [$clientId]);
        }
    }

    public static function onOob(string $clientId, string $payload): void
    {
        Gateway::sendOobToClient($clientId, 'oob-ack:' . $payload);
    }

    public static function onClose(string $clientId): void {}
}
```

### 2. Run Locally or in Production

```bash
# Single-file dev launcher (Register + KcpGateway + BusinessWorker)
php examples/start_all.php start

# Split production deployment on Linux
php examples/start_register.php start -d
php examples/start_gateway.php start -d
php examples/start_business.php start -d

# Zero-downtime business code reload (clients stay connected on KcpGateway)
php examples/start_business.php reload
```

Or launch the multi-container Linux `ext-event` cluster via Docker Compose (maps host **`19000/udp`** by default to avoid conflicting with `workerman-kcp`'s `9000/udp`):

```bash
cd docker
docker compose up -d --build
```

### 3. Push & Query from External PHP (Webman / Laravel / PHP-FPM / CLI)

```php
<?php

use Workerman\KcpGateway\Gateway;

Gateway::$registerAddress = '127.0.0.1:1236';
Gateway::$secretKey = 'change-me-secret';

Gateway::sendToUid('alice', json_encode(['type' => 'notice', 'text' => 'Order paid']));
Gateway::sendOobToGroup('room-1', 'state-snapshot-bytes');
$snmp = Gateway::getGatewaySnmp();
```

---

## `Gateway` API Reference

- **Reliable KCP Push**: `sendToClient`, `sendToAll`, `sendToUid`, `sendToGroup`
- **Unreliable KCP OOB Push**: `sendOobToClient`, `sendOobToUid`, `sendOobToGroup`
- **Routing & Context**: `bindUid`, `unbindUid`, `joinGroup`, `leaveGroup`, `ungroup`, `setContext`, `getContext`, `closeClient`
- **Presence & Observability**: `isOnline`, `isUidOnline`, `getClientIdByUid`, `getUidByClientId`, `getClientCountByGroup`, `getAllClientCount`, `getClientInfo` (`conv`/`srtt`/`rto`/`uid`/`groups`), `getGatewaySnmp`

---

## Testing

```bash
composer install
composer test              # Unit tests (ClientId, binary Protocol, Context)
composer test:integration  # Multi-process live E2E tests (Register + KcpGateway + BusinessWorker + AsyncKcpConnection)
node tests/ts/gateway_e2e.ts --host 127.0.0.1 --port 19000  # 11-scenario zero-dep TypeScript E2E against Docker cluster
node tests/ts/ui.ts                                        # Interactive Web UI console at http://127.0.0.1:3010
```

---

## License

MIT License — see [MIT-LICENSE.txt](MIT-LICENSE.txt).
