# Workerman-KCP-Gateway

**中文** | [English](README_EN.md)

[![PHP](https://img.shields.io/badge/PHP-%3E%3D8.1-777BB4.svg)](https://www.php.net/)
[![Workerman](https://img.shields.io/badge/Workerman-5.x-009688.svg)](https://www.workerman.net/)
[![workerman-kcp](https://img.shields.io/badge/workerman--kcp-%5E1.1-00ADD8.svg)](https://github.com/tojike/workerman-kcp)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](MIT-LICENSE.txt)

基于 [`tojike/workerman-kcp`](https://github.com/tojike/workerman-kcp) 与 **Workerman 5** 构建的分布式 **KCP 网关框架**（`Register` + `KcpGateway` + `BusinessWorker` + `Gateway` 静态门面）。

参考 Workerman `GatewayWorker` 的接入/业务分离模型，让你在业务进程中**直接编写常规同步 PHP（PDO / ORM / Redis / HTTP）**，同时享受 **KCP 弱网抗丢包、AES-256-GCM 加密、Reed-Solomon FEC、OOB 通道、业务代码热重启不断客户端连接、以及多机分布式推送**。

---

## 核心特性

- **接入层与业务层彻底分离**
  - `KcpGateway`（继承 `KcpWorker`，默认 `reloadable = false`）：专注网络 I/O、KCP ARQ/FEC/加密与本地 `uid`/`group` 索引，永不被慢 SQL / 慢 HTTP 阻塞。
  - `BusinessWorker`（默认 `reloadable = true`）：专注业务逻辑，随意调用同步阻塞 SDK；执行 `php start.php reload` **热更新业务代码时，前端所有 KCP 会话完全不断连**。
  - `Register`：极简服务发现中心，无业务状态，支持多个独立实例，断线后自动重连并合并各来源快照。
- **为 KCP 深度定制（规避传统 GatewayWorker 历史包袱）**
  - **原生透传 KCP OOB 通道**：完整支持 `Events::onOob()` 与 `Gateway::sendOobToClient / sendOobToUid / sendOobToGroup`。
  - **带 `epoch` 的 28 位 hex `client_id`**（`lanIp(4B) + lanPort(2B) + epoch(4B) + connId(4B)`）：O(1) 反解目标 Gateway 地址无需查 Register；Gateway 重启后旧 `client_id` 因 `epoch` 不匹配被直接拦截，杜绝串号误发。
  - **默认单连接粘性路由（Sticky Routing）**：同一 KCP 连接固定绑定到同一个 `BusinessWorker`，稳定连接内按序派发 `onMessage`。业务进程掉线后重新选择，切换窗口内的在途事件需要业务确认机制保护。
  - **20B 定长头二进制内部协议**：payload 原样零转义透传（原生支持 Protobuf / MsgPack / 任意二进制），无 `$_SESSION` 全量序列化开销，改用按需读写的 `Gateway::setContext / getContext`。
  - **内部背压保护**：`KcpGateway::$maxInternalSendBuffer`（默认 10MB）防止业务层雪崩拖垮接入层内存。
- **内外统一的 `Gateway` 静态门面**
  - 在 `BusinessWorker` 进程内复用常驻异步 TCP 长连接；
  - 在外部 **Webman / Laravel / ThinkPHP / PHP-FPM / CLI** 中设置 `Gateway::$registerAddress` 即可直接跨进程/跨机推送消息与查询 `KcpSnmp` 监控快照。

---

## 架构概览

```text
KCP Client (Mobile / Game / kcp-go / AsyncKcpConnection)
  │  UDP + AES-256-GCM + RS-FEC + Frame + OOB
  ▼
KcpGateway (extends KcpWorker, reloadable=false, SO_REUSEPORT + ext-event)
  │  内部二进制 TCP 长连接（20B 头 + 原始二进制 body，带 secretKey 鉴权与背压保护）
  ├──<──>── Register (服务发现：维护并广播在线 KcpGateway 内网地址)
  ▼
BusinessWorker (reloadable=true，允许同步 PDO / ORM / Redis / HTTP)
  └──> Events::onConnect / onMessage / onOob / onClose
         └──> Gateway::sendToClient / sendOobToClient / sendToUid / sendToGroup / ...

External Caller (Webman / Laravel / PHP-FPM / CLI)
  └──> Gateway::$registerAddress -> 直连目标 KcpGateway 推送或查询 SNMP
```

---

## 安装

```bash
composer require tojike/workerman-kcp-gateway
```

### 运行要求

- **PHP** `>= 8.1`（生产推荐 PHP 8.3+ 并开启 OPcache Tracing JIT）
- 自动安装依赖：`workerman/workerman ^5.0`、`tojike/workerman-kcp ^1.1`
- **生产 Linux 强烈推荐**：`ext-event`、`ext-pcntl`、`ext-posix`

---

## 快速开始

### 1. 编写业务事件类 `Events.php`

```php
<?php

use Workerman\KcpGateway\Gateway;

class Events
{
    public static function onConnect(string $clientId, array $context): void
    {
        // $context 包含 conv / remoteAddress / localAddress / gatewayAddress
        Gateway::sendToClient($clientId, json_encode(['type' => 'welcome', 'client_id' => $clientId]));
    }

    public static function onMessage(string $clientId, string $message): void
    {
        // 这里可直接写同步 PDO / ORM / Redis / HTTP，不会影响 KCP 心跳与重传
        $req = json_decode($message, true);
        if (($req['cmd'] ?? '') === 'login') {
            Gateway::bindUid($clientId, $req['uid']);
            Gateway::joinGroup($clientId, 'room-1');
            Gateway::sendToClient($clientId, '{"type":"login_ok"}');
            return;
        }
        if (($req['cmd'] ?? '') === 'say') {
            Gateway::sendToGroup('room-1', $message, [$clientId]); // 排除自己广播
        }
    }

    public static function onOob(string $clientId, string $payload): void
    {
        // 不可靠低延迟 KCP OOB 通道（需开启 FEC）
        Gateway::sendOobToClient($clientId, 'oob-ack:' . $payload);
    }

    public static function onClose(string $clientId): void
    {
        // 连接断开（KcpGateway 会自动清理该连接的 uid 与 group 索引）
    }
}
```

### 2. 启动集群（单文件开发 / 生产拆分 / Docker）

```bash
# 开发环境单文件一键启动（Register + KcpGateway + BusinessWorker）
php examples/start_all.php start

# Linux 生产环境拆分启动（支持单独热重启业务层不断 KCP 连接）
php examples/start_register.php start -d
php examples/start_gateway.php start -d
php examples/start_business.php start -d

# 业务代码更新后热重启（客户端 KCP 会话零断连）
php examples/start_business.php reload
```

或使用内置多容器 Docker 编排（PHP 8.3 JIT + `ext-event` + 4 KcpGateway + 8 BusinessWorker，默认映射宿主机 **`19000/udp`** 避免与 `workerman-kcp` 默认 `9000/udp` 冲突）：

```bash
cd docker
docker compose up -d --build
```

### 3. 从外部 Webman / Laravel / PHP-FPM 主动推送

```php
<?php

use Workerman\KcpGateway\Gateway;

Gateway::$registerAddress = '127.0.0.1:1236';
Gateway::$secretKey = 'change-me-secret';

// 跨节点推送给指定用户的全部在线设备
Gateway::sendToUid('alice', json_encode(['type' => 'notice', 'text' => 'Order paid']));

// 不可靠 OOB 群发给指定房间
Gateway::sendOobToGroup('room-1', 'state-snapshot-bytes');

// 汇总各 KcpGateway 节点的实时 SNMP 指标（对接 Prometheus）
$snmpByNode = Gateway::getGatewaySnmp();
```

---

## 多机部署与故障恢复

用同一组 Register 地址配置所有网关、业务进程及外部推送方。支持单地址、数组和逗号分隔字符串。每个 Register 实例运行一个进程，示例中两台机器分别监听内网地址。

```php
$registers = ['10.0.0.11:1236', '10.0.0.12:1236'];
$gateway->registerAddress = $registers;
$gateway->lanIp = '10.0.1.11';   // 另一台设为自己的内网 IPv4
$gateway->startPort = 2900;
$worker->registerAddress = $registers;
$worker->gatewayRemovalGrace = 3.0;
Gateway::$registerAddress = $registers;  // 外部调用进程
```

- 拆分入口和 Compose 支持 `REGISTER_ADDR=10.0.0.11:1236,10.0.0.12:1236`、`LAN_IP`、`START_PORT`、`GATEWAY_REMOVAL_GRACE`。自带 Compose 是单机示例。跨机须有可路由的内网，4 个 Gateway 进程需要 TCP 2900–2903 均可到达。每个进程公布的 IP 和端口组合必须唯一。只对客户端开放 UDP，限制内部 TCP 访问并替换所有示例密钥。
- UDP 负载均衡保持同一五元组稳定落到同一网关。下线 Gateway 应先排空会话。Gateway 重启后客户端须重新握手、登录并恢复房间。业务进程可以独立滚动重载，示例在子进程首次用到 Events 时才加载它。自定义路由应把 worker key 当成不透明字符串，它含进程启动时生成的随机值。
- 每个 Gateway 同时注册到全部 Register。BusinessWorker 合并在线来源的完整列表，按地址去重。收到缺失列表时，已鉴权的直连默认保留 3 秒，地址恢复就取消摘除，设 0 立即移除。所有 Register 都离线时保留已有直连，TCP 实际断开仍立即移出。外部推送方并行查询 Register，全部失败且无有效缓存时抛出异常。
- `getGatewaySnmp()` 按节点报告 `businessWorkers`、`internalQueuedBytes` 和 `forwardDrops`。关注无业务进程、缓冲已满、写入失败的计数。KCP 确认只覆盖传输，重要写入应使用消息 ID、业务确认和幂等处理。已发送的单播如果没有收到有效确认，不自动重发。
- 示例允许同时设置 `FEC_DS=0` 和 `FEC_PS=0` 关闭 FEC，客户端需同步配置，OOB 也会不可用。

## 查询与定向推送

在线总数、群人数、UID 查找、SNMP 的同步 API 并行向各节点查询，仍会阻塞调用进程。每批同步查询最多 64 个在途连接，共享 `Gateway::$rpcTimeout`，外部地址发现单独计时。部分节点失败时返回已有结果，用 `Gateway::getLastQueryFailures()` 查看该次聚合缺失的 Gateway。

BusinessWorker 内可用 `getAllClientCountAsync`、`getClientCountByGroupAsync`、`getClientIdByUidAsync` 和 `getGatewaySnmpAsync`。最后一个参数是回调，复用已鉴权连接，超时回调包含未返回的节点。用闭包保存 client_id，原事件结束时 Context 会重置。

```php
Gateway::getClientCountByGroupAsync('room-1', static function (int $count, array $failed) use ($clientId): void {
    Gateway::sendToClient($clientId, json_encode(['count' => $count, 'complete' => !$failed]));
});
```

`Workerman\KcpGateway\Lib\Context::$uid` 为网关收到消息或 OOB 时的绑定快照，未绑定为 null。绑定操作是异步的，当前回调内不会自动更新。示例私聊和群聊使用此值，省去每条消息的同步 UID 查询。滚动升级时先升级网关，再切换使用此字段的业务。

默认 UID 和房间推送仍覆盖全网关。已有完整路由索引时，可配置 `Gateway::$routeResolver`。回调接收 `'uid'` 或 `'group'`、目标字符串数组、网关地址数组，返回所有可能有成员的地址。支持可靠和 OOB 推送。缺少索引应返回 null，空结果、未知地址或异常也会回退到广播。仅返回一部分有效地址可能漏发，索引须覆盖多端、跨机和迁移中的连接。建议从本地缓存读取，避免阻塞事件循环。

## `Gateway` API 速查

| 分类 | 方法 | 说明 |
| --- | --- | --- |
| **可靠 KCP 推送** | `sendToClient($clientId, $data, $raw = false)` | 单播推送（带 `epoch` 校验防串号） |
| | `sendToAll($data, $include = null, $exclude = null, $raw = false)` | 全集群广播（支持白名单/黑名单） |
| | `sendToUid($uid, $data, $raw = false)` | 按单个或数组 `uid` 推送（支持多端登录） |
| | `sendToGroup($group, $data, $exclude = null, $raw = false)` | 按群组索引查找，按收件人数量扇出 |
| **不可靠 KCP OOB** | `sendOobToClient($clientId, $payload)` | 单播 OOB 快发（需开启 FEC） |
| | `sendOobToUid($uid, $payload)` | 按 `uid` 推送 OOB |
| | `sendOobToGroup($group, $payload, $exclude = null)` | 按群组推送 OOB |
| **路由与上下文** | `bindUid` / `unbindUid` | 绑定/解绑用户 ID |
| | `joinGroup` / `leaveGroup` / `ungroup` | 加群/退群/解散群组 |
| | `setContext($clientId, $kv)` / `getContext($clientId)` | 按需读写的轻量键值上下文（不随每包广播） |
| | `closeClient($clientId, $data = null, $raw = false)` | 踢下线（可选附带最终消息） |
| **在线与监控查询** | `isOnline` / `isUidOnline` / `getClientIdByUid` / `getUidByClientId` | 在线与映射查询 |
| | `getClientCountByGroup` / `getAllClientCount` | 群组与全集群在线人数 |
| | `getClientInfo($clientId)` | 返回 `conv`、`srtt`、`rto`、`remoteAddress`、`uid`、`groups` |
| | `getGatewaySnmp()` | 汇总所有 `KcpGateway` 的 `KcpSnmp` 快照 |

---

## 选型提示

- **推荐使用本框架**：弱网 IM、棋牌/回合制游戏、IoT 操控指令、实时客服/推送网关、以及业务层大量依赖同步 PDO / ORM / HTTP 的长连接服务。
- **不建议二次转发的场景**：20~60 Hz 超高频帧同步/动作游戏（每帧在 `KcpWorker` 内纯内存广播即可，登录与结算再走 HTTP 或异步队列；详见 [`workerman-kcp`](https://github.com/tojike/workerman-kcp)）。
- **关于 `closeClient($cid, $data)` 与 KCP 无 FIN 特性**：KCP 无 TCP 四次挥手，服务端带最后一条消息踢下线时客户端仍可能回发一个尾随 ACK；已发布的 workerman-kcp v1.1.0 可能据此短暂重建会话。新版底层源码已忽略没有活动会话的纯 ACK，网关仍兼容 v1.1.0。

---

## 测试

```bash
composer install

# 1. 核心协议与 ClientId 单元测试
composer test

# 2. 全链路多进程实网集成测试（Register + KcpGateway + BusinessWorker + AsyncKcpConnection）
composer test:integration

# 多注册中心、多网关、异步聚合、故障恢复，Linux 另测热更新后的实际业务版本
composer test:cluster

# 3. 零依赖 TypeScript 11 项全场景 E2E 测试（直连本地 Docker 集群 127.0.0.1:19000，Node 24 原生运行无需 npm install）
node tests/ts/gateway_e2e.ts --host 127.0.0.1 --port 19000

# 4. 启动本地可视化调试与测试控制台（打开 http://127.0.0.1:3010，支持多模拟客户端/群聊/OOB/外部推送/热重启/SNMP/一键 E2E）
node tests/ts/ui.ts
```

---

## License

MIT License — 详见 [MIT-LICENSE.txt](MIT-LICENSE.txt)。
