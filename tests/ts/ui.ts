import http from 'node:http';
import { execFile, spawn, type ChildProcess } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { KcpClient } from './kcp/client.ts';

const __dirname = dirname(fileURLToPath(import.meta.url));
const HTML_PATH = join(__dirname, 'public', 'index.html');
const E2E_SCRIPT = join(__dirname, 'gateway_e2e.ts');

const UI_HOST = process.env.UI_HOST || '127.0.0.1';
const UI_PORT = Number(process.env.UI_PORT || 3010);

interface GatewayConfig {
  host: string;
  port: number;
  pass: string;
  salt: string;
  fecDs: number;
  fecPs: number;
  bizContainer: string;
}

const gwConfig: GatewayConfig = {
  host: process.env.KCP_HOST || '127.0.0.1',
  port: Number(process.env.KCP_PORT || 19000),
  pass: process.env.CRYPTO_PASS || 'demo-pass',
  salt: process.env.CRYPTO_SALT || 'demo-salt',
  fecDs: Number(process.env.FEC_DS || 4),
  fecPs: Number(process.env.FEC_PS || 2),
  bizContainer: process.env.BIZ_CONTAINER || 'kcp-gw-business',
};

interface VirtualClientInfo {
  id: string;
  label: string;
  color: string;
  connected: boolean;
  clientId: string;
  conv: number;
  uid: string;
  rooms: string[];
  bizPid: number;
  txCount: number;
  rxCount: number;
  oobCount: number;
  lastRttMs: number | null;
}

interface ManagedClient {
  info: VirtualClientInfo;
  kcp: KcpClient;
  pendingPings: Map<number, number>;
}

interface LogEvent {
  id: number;
  ts: string;
  clientLabel: string;
  color: string;
  kind: 'tx' | 'rx' | 'oob' | 'ext' | 'sys' | 'err';
  text: string;
}

interface E2eCaseState {
  index: number;
  name: string;
  status: 'pending' | 'running' | 'pass' | 'fail';
  durationMs: number | null;
  detail: string;
}

const COLORS = ['#38bdf8', '#4ade80', '#fbbf24', '#c084fc', '#fb7185', '#2dd4bf', '#f97316', '#a78bfa'];
let clientSeq = 0;
let logSeq = 0;
let pingSeq = 100;

const clients = new Map<string, ManagedClient>();
const logs: LogEvent[] = [];
const sseClients = new Set<http.ServerResponse>();

let e2eProc: ChildProcess | null = null;
let e2eRunning = false;
let e2eCases: E2eCaseState[] = [];
let lastSnmp: Record<string, Record<string, number>> = {};

// Single unified 10ms KCP flush ticker for all virtual clients
setInterval(() => {
  const now = performance.now();
  for (const mc of clients.values()) {
    mc.kcp.tick(now);
  }
}, 10);

function nowStr(): string {
  const d = new Date();
  return d.toTimeString().slice(0, 8) + '.' + String(d.getMilliseconds()).padStart(3, '0');
}

function broadcast(event: string, data: unknown): void {
  const payload = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const res of sseClients) {
    try {
      res.write(payload);
    } catch {
      sseClients.delete(res);
    }
  }
}

function pushLog(clientLabel: string, color: string, kind: LogEvent['kind'], text: string): void {
  const ev: LogEvent = { id: ++logSeq, ts: nowStr(), clientLabel, color, kind, text };
  logs.push(ev);
  if (logs.length > 300) logs.shift();
  broadcast('log', ev);
}

function snapshotClients(): VirtualClientInfo[] {
  return Array.from(clients.values()).map((c) => ({ ...c.info, rooms: [...c.info.rooms] }));
}

function broadcastClients(): void {
  broadcast('clients', snapshotClients());
}

function createVirtualClient(customLabel?: string): VirtualClientInfo {
  const idx = ++clientSeq;
  const id = `vc-${idx}`;
  const label = (customLabel && customLabel.trim()) || `client-${idx}`;
  const color = COLORS[(idx - 1) % COLORS.length];

  const info: VirtualClientInfo = {
    id,
    label,
    color,
    connected: false,
    clientId: '',
    conv: 0,
    uid: '',
    rooms: [],
    bizPid: 0,
    txCount: 0,
    rxCount: 0,
    oobCount: 0,
    lastRttMs: null,
  };

  const pendingPings = new Map<number, number>();
  const kcp = new KcpClient({
    host: gwConfig.host,
    port: gwConfig.port,
    cryptoMode: 'aes-gcm',
    pass: gwConfig.pass,
    salt: gwConfig.salt,
    keyLen: 32,
    fecDs: gwConfig.fecDs,
    fecPs: gwConfig.fecPs,
    mtu: 1400,
    framed: true,
    nodelay: true,
    interval: 10,
    resend: 2,
    nc: true,
    sndWnd: 256,
    rcvWnd: 256,
    onMessage: (buf) => {
      const str = buf.toString('utf8');
      info.rxCount++;
      let kind: LogEvent['kind'] = 'rx';
      if (str.startsWith('{')) {
        try {
          const j = JSON.parse(str);
          if (j.type === 'welcome') {
            info.connected = true;
            info.clientId = String(j.client_id ?? '');
            info.conv = Number(j.conv ?? 0);
            info.bizPid = Number(j.biz_pid ?? 0);
          } else if (j.type === 'login_ok') {
            info.uid = String(j.uid ?? '');
          } else if (j.type === 'join_ok' && j.room && !info.rooms.includes(String(j.room))) {
            info.rooms.push(String(j.room));
          } else if (j.type === 'leave_ok' && j.room) {
            info.rooms = info.rooms.filter((r) => r !== String(j.room));
          } else if (j.type === 'pong') {
            if (j.biz_pid) info.bizPid = Number(j.biz_pid);
            const sentAt = pendingPings.get(Number(j.seq));
            if (sentAt !== undefined) {
              info.lastRttMs = Number((performance.now() - sentAt).toFixed(2));
              pendingPings.delete(Number(j.seq));
            }
          } else if (j.type === 'slow_done' || j.type === 'info') {
            if (j.biz_pid) info.bizPid = Number(j.biz_pid);
          } else if (j.type === 'ext_push' || j.type === 'system_notice') {
            kind = 'ext';
          }
        } catch {
          // non-json payload
        }
      }
      pushLog(info.label, info.color, kind, str);
      broadcastClients();
    },
    onOob: (buf) => {
      const str = buf.toString('utf8');
      info.oobCount++;
      pushLog(info.label, info.color, 'oob', `[OOB] ${str}`);
      broadcastClients();
    },
    onError: (err) => {
      pushLog(info.label, info.color, 'err', err.message);
    },
  });

  const mc: ManagedClient = { info, kcp, pendingPings };
  clients.set(id, mc);

  // Trigger KCP session creation & welcome message
  const seq = ++pingSeq;
  pendingPings.set(seq, performance.now());
  kcp.send(Buffer.from(JSON.stringify({ cmd: 'ping', seq }), 'utf8'));
  info.txCount++;
  pushLog(info.label, info.color, 'sys', `Connecting to ${gwConfig.host}:${gwConfig.port} (AES-256-GCM + FEC ${gwConfig.fecDs}:${gwConfig.fecPs})`);
  broadcastClients();
  return info;
}

function removeVirtualClient(id: string): boolean {
  const mc = clients.get(id);
  if (!mc) return false;
  mc.kcp.close();
  clients.delete(id);
  pushLog(mc.info.label, mc.info.color, 'sys', 'Disconnected');
  broadcastClients();
  return true;
}

function execDocker(args: string[]): Promise<string> {
  return new Promise((resolve, reject) => {
    execFile('docker', args, { timeout: 8000 }, (err, stdout, stderr) => {
      if (err) reject(new Error(stderr.trim() || err.message));
      else resolve(stdout.trim());
    });
  });
}

async function fetchClusterSnmp(): Promise<Record<string, Record<string, number>>> {
  const phpCode = [
    'require "/app/vendor/autoload.php";',
    'use Workerman\\KcpGateway\\Gateway;',
    'Gateway::$registerAddress = getenv("REGISTER_ADDR") ?: "register:1236";',
    'Gateway::$secretKey = getenv("GW_SECRET") ?: "change-me-secret";',
    'echo json_encode(Gateway::getGatewaySnmp());',
  ].join(' ');
  const out = await execDocker(['exec', gwConfig.bizContainer, 'php', '-r', phpCode]);
  lastSnmp = JSON.parse(out || '{}');
  broadcast('snmp', lastSnmp);
  return lastSnmp;
}

async function externalPush(targetType: string, target: string, text: string, oob: boolean): Promise<string> {
  const payload = JSON.stringify({ type: 'ext_push', msg: text, from: 'External-PHP-Console' });
  const phpCode = [
    'require "/app/vendor/autoload.php";',
    'use Workerman\\KcpGateway\\Gateway;',
    'Gateway::$registerAddress = getenv("REGISTER_ADDR") ?: "register:1236";',
    'Gateway::$secretKey = getenv("GW_SECRET") ?: "change-me-secret";',
    `$t = ${JSON.stringify(target)};`,
    `$p = ${JSON.stringify(oob ? text : payload)};`,
    targetType === 'uid'
      ? (oob ? 'Gateway::sendOobToUid($t, $p);' : 'Gateway::sendToUid($t, $p);')
      : targetType === 'group'
        ? (oob ? 'Gateway::sendOobToGroup($t, $p);' : 'Gateway::sendToGroup($t, $p);')
        : 'Gateway::sendToAll($p);',
    'echo "ok";',
  ].join(' ');
  const out = await execDocker(['exec', gwConfig.bizContainer, 'php', '-r', phpCode]);
  pushLog('External-PHP', '#f472b6', 'ext', `Push (${targetType}=${target || 'ALL'}${oob ? ' OOB' : ''}): ${text}`);
  return out;
}

async function reloadBusinessWorkers(): Promise<void> {
  await execDocker(['kill', '--signal=USR1', gwConfig.bizContainer]);
  pushLog('Cluster', '#facc15', 'sys', `Sent SIGUSR1 hot-reload to ${gwConfig.bizContainer} (KCP sessions stay connected!)`);
}

function startE2eSuite(): boolean {
  if (e2eRunning) return false;
  e2eRunning = true;
  e2eCases = [
    { index: 1, name: '1. AES-256-GCM + FEC(4:2) + Frame handshake & 28-hex client_id', status: 'running', durationMs: null, detail: '' },
    { index: 2, name: '2. Sticky routing strict FIFO order (50 async messages + UTF-8)', status: 'pending', durationMs: null, detail: '' },
    { index: 3, name: '3. Multi-device bindUid (2 devices for alice) & sendToUid DM', status: 'pending', durationMs: null, detail: '' },
    { index: 4, name: '4. Group join, sendToGroup (exclude_self), and leaveGroup', status: 'pending', durationMs: null, detail: '' },
    { index: 5, name: '5. KCP OOB channel (unicast echo & sendOobToGroup)', status: 'pending', durationMs: null, detail: '' },
    { index: 6, name: '6. On-demand setContext & getClientInfo (KCP conv/srtt/rto/uid/groups)', status: 'pending', durationMs: null, detail: '' },
    { index: 7, name: '7. Large multi-MTU payloads (4KB & 16KB) SHA-1 integrity', status: 'pending', durationMs: null, detail: '' },
    { index: 8, name: '8. Blocking I/O isolation (250ms slow SQL in BusinessWorker vs fast client)', status: 'pending', durationMs: null, detail: '' },
    { index: 9, name: '9. External PHP cross-container push (Gateway::sendToUid & getGatewaySnmp)', status: 'pending', durationMs: null, detail: '' },
    { index: 10, name: '10. BusinessWorker hot reload (zero KCP client disconnect)', status: 'pending', durationMs: null, detail: '' },
    { index: 11, name: '11. Concurrent load smoke test (20 TS clients x 20Hz x 5s)', status: 'pending', durationMs: null, detail: '' },
  ];
  broadcast('e2e', { running: true, cases: e2eCases });
  pushLog('E2E-Suite', '#38bdf8', 'sys', 'Started 11-scenario automated E2E suite...');

  let lastDetail = '';
  e2eProc = spawn(
    process.execPath,
    [
      E2E_SCRIPT,
      '--host', gwConfig.host,
      '--port', String(gwConfig.port),
      '--pass', gwConfig.pass,
      '--salt', gwConfig.salt,
      '--fec', `${gwConfig.fecDs}:${gwConfig.fecPs}`,
      '--biz-container', gwConfig.bizContainer,
    ],
    { stdio: ['ignore', 'pipe', 'pipe'] }
  );

  const handleLine = (line: string): void => {
    const trimmed = line.trim();
    if (!trimmed) return;
    if (trimmed.startsWith('-> ')) {
      lastDetail = trimmed.slice(3);
      return;
    }
    const m = /^\[PASS\]\s+(\d+)\.\s+(.+?)\s+\((\d+)ms\)$/.exec(trimmed);
    if (m) {
      const idx = Number(m[1]);
      const ms = Number(m[3]);
      const item = e2eCases.find((c) => c.index === idx);
      if (item) {
        item.status = 'pass';
        item.durationMs = ms;
        if (lastDetail) {
          item.detail = lastDetail;
          lastDetail = '';
        }
      }
      const next = e2eCases.find((c) => c.index === idx + 1);
      if (next && next.status === 'pending') next.status = 'running';
      broadcast('e2e', { running: true, cases: e2eCases });
    }
  };

  let buf = '';
  e2eProc.stdout?.on('data', (chunk: Buffer) => {
    buf += chunk.toString('utf8');
    const lines = buf.split(/\r?\n/);
    buf = lines.pop() ?? '';
    for (const l of lines) handleLine(l);
  });
  let errOut = '';
  e2eProc.stderr?.on('data', (chunk: Buffer) => {
    errOut += chunk.toString('utf8');
  });

  e2eProc.on('close', (code) => {
    e2eRunning = false;
    e2eProc = null;
    if (code !== 0) {
      const cur = e2eCases.find((c) => c.status === 'running') ?? e2eCases.find((c) => c.status === 'pending');
      if (cur) {
        cur.status = 'fail';
        cur.detail = errOut.trim().slice(0, 300) || `exit code ${code}`;
      }
      pushLog('E2E-Suite', '#ef4444', 'err', `E2E suite failed (exit=${code})`);
    } else {
      pushLog('E2E-Suite', '#4ade80', 'sys', 'All 11 E2E scenarios passed!');
      fetchClusterSnmp().catch(() => {});
    }
    broadcast('e2e', { running: false, cases: e2eCases });
  });

  return true;
}

function readJson(req: http.IncomingMessage): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      try {
        const s = Buffer.concat(chunks).toString('utf8');
        resolve(s ? JSON.parse(s) : {});
      } catch (e) {
        reject(e);
      }
    });
    req.on('error', reject);
  });
}

function json(res: http.ServerResponse, status: number, body: unknown): void {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(body));
}

const server = http.createServer(async (req, res) => {
  const url = req.url || '/';

  if (req.method === 'GET' && (url === '/' || url === '/index.html')) {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(readFileSync(HTML_PATH));
    return;
  }

  if (req.method === 'GET' && url === '/api/events') {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      Connection: 'keep-alive',
    });
    sseClients.add(res);
    res.write(`event: init\ndata: ${JSON.stringify({ config: gwConfig, clients: snapshotClients(), logs, e2e: { running: e2eRunning, cases: e2eCases }, snmp: lastSnmp })}\n\n`);
    req.on('close', () => sseClients.delete(res));
    return;
  }

  try {
    if (req.method === 'GET' && url === '/api/state') {
      json(res, 200, { config: gwConfig, clients: snapshotClients(), logs, e2e: { running: e2eRunning, cases: e2eCases }, snmp: lastSnmp });
      return;
    }

    if (req.method === 'POST' && url === '/api/config') {
      const b = await readJson(req);
      if (typeof b.host === 'string') gwConfig.host = b.host.trim();
      if (b.port !== undefined) gwConfig.port = Number(b.port);
      if (typeof b.pass === 'string') gwConfig.pass = b.pass;
      if (typeof b.salt === 'string') gwConfig.salt = b.salt;
      if (b.fecDs !== undefined) gwConfig.fecDs = Number(b.fecDs);
      if (b.fecPs !== undefined) gwConfig.fecPs = Number(b.fecPs);
      if (typeof b.bizContainer === 'string') gwConfig.bizContainer = b.bizContainer.trim();
      json(res, 200, { ok: true, config: gwConfig });
      return;
    }

    if (req.method === 'POST' && url === '/api/clients') {
      const b = await readJson(req);
      const info = createVirtualClient(typeof b.label === 'string' ? b.label : undefined);
      json(res, 200, { ok: true, client: info });
      return;
    }

    if (req.method === 'DELETE' && url.startsWith('/api/clients/')) {
      const id = decodeURIComponent(url.slice('/api/clients/'.length));
      json(res, 200, { ok: removeVirtualClient(id) });
      return;
    }

    if (req.method === 'POST' && url === '/api/send') {
      const b = await readJson(req);
      const mc = clients.get(String(b.id || ''));
      if (!mc) {
        json(res, 404, { ok: false, error: 'Client not found' });
        return;
      }
      const mode = String(b.mode || 'json');
      if (mode === 'oob') {
        const payload = String(b.payload || '');
        mc.kcp.sendOob(Buffer.from(payload, 'utf8'));
        mc.info.txCount++;
        pushLog(mc.info.label, mc.info.color, 'tx', `[OOB] ${payload}`);
      } else if (mode === 'ping') {
        const seq = ++pingSeq;
        mc.pendingPings.set(seq, performance.now());
        const text = JSON.stringify({ cmd: 'ping', seq });
        mc.kcp.send(Buffer.from(text, 'utf8'));
        mc.info.txCount++;
        pushLog(mc.info.label, mc.info.color, 'tx', text);
      } else {
        const text = typeof b.payload === 'string' ? b.payload : JSON.stringify(b.payload ?? {});
        mc.kcp.send(Buffer.from(text, 'utf8'));
        mc.info.txCount++;
        pushLog(mc.info.label, mc.info.color, 'tx', text);
      }
      broadcastClients();
      json(res, 200, { ok: true });
      return;
    }

    if (req.method === 'POST' && url === '/api/external-push') {
      const b = await readJson(req);
      await externalPush(String(b.targetType || 'uid'), String(b.target || ''), String(b.text || ''), Boolean(b.oob));
      json(res, 200, { ok: true });
      return;
    }

    if (req.method === 'POST' && url === '/api/reload') {
      await reloadBusinessWorkers();
      json(res, 200, { ok: true });
      return;
    }

    if (req.method === 'GET' && url === '/api/snmp') {
      const snmp = await fetchClusterSnmp();
      json(res, 200, { ok: true, snmp });
      return;
    }

    if (req.method === 'POST' && url === '/api/e2e/run') {
      const started = startE2eSuite();
      json(res, 200, { ok: started, running: e2eRunning });
      return;
    }

    if (req.method === 'DELETE' && url === '/api/logs') {
      logs.length = 0;
      broadcast('logs_cleared', {});
      json(res, 200, { ok: true });
      return;
    }

    json(res, 404, { error: 'Not found' });
  } catch (err) {
    json(res, 500, { ok: false, error: err instanceof Error ? err.message : String(err) });
  }
});

// Auto-poll SNMP every 4s when UI clients are open
setInterval(() => {
  if (sseClients.size > 0) {
    fetchClusterSnmp().catch(() => {});
  }
}, 4000);

server.listen(UI_PORT, UI_HOST, () => {
  console.log(`[kcp-gateway-ui] Listening on http://${UI_HOST}:${UI_PORT} -> KCP target ${gwConfig.host}:${gwConfig.port}`);
});

process.on('SIGINT', () => {
  for (const mc of clients.values()) mc.kcp.close();
  if (e2eProc) e2eProc.kill();
  process.exit(0);
});
