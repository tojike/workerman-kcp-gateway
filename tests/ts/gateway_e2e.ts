import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { parseArgs } from 'node:util';
import { KcpClient } from './kcp/client.ts';

const { values } = parseArgs({
  options: {
    host: { type: 'string', default: '127.0.0.1' },
    port: { type: 'string', default: '19000' },
    pass: { type: 'string', default: 'demo-pass' },
    salt: { type: 'string', default: 'demo-salt' },
    fec: { type: 'string', default: '4:2' },
    'no-docker': { type: 'boolean', default: false },
    'biz-container': { type: 'string', default: 'kcp-gw-business' },
  },
});

const HOST = values.host!;
const PORT = Number(values.port);
const PASS = values.pass!;
const SALT = values.salt!;
const [FEC_DS, FEC_PS] = (values.fec ?? '4:2').split(':').map(Number);
const RUN_DOCKER_TESTS = !values['no-docker'];
const BIZ_CONTAINER = values['biz-container']!;

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

function pct(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))];
}

class TestSession {
  public readonly client: KcpClient;
  public readonly messages: string[] = [];
  public readonly oobs: string[] = [];
  public readonly errors: Error[] = [];
  public clientId = '';
  public conv = 0;
  public bizPid = 0;
  private readonly tickTimer: NodeJS.Timeout;
  private msgWaiters: Array<(msg: string) => boolean> = [];
  private oobWaiters: Array<(oob: string) => boolean> = [];

  constructor() {
    this.client = new KcpClient({
      host: HOST,
      port: PORT,
      cryptoMode: 'aes-gcm',
      pass: PASS,
      salt: SALT,
      keyLen: 32,
      fecDs: FEC_DS,
      fecPs: FEC_PS,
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
        this.messages.push(str);
        if (this.clientId === '' && str.startsWith('{')) {
          try {
            const j = JSON.parse(str);
            if (j.type === 'welcome' && typeof j.client_id === 'string') {
              this.clientId = j.client_id;
              this.conv = Number(j.conv ?? 0);
              this.bizPid = Number(j.biz_pid ?? 0);
            }
          } catch {
            // ignore non-JSON
          }
        }
        this.msgWaiters = this.msgWaiters.filter((fn) => !fn(str));
      },
      onOob: (buf) => {
        const str = buf.toString('utf8');
        this.oobs.push(str);
        this.oobWaiters = this.oobWaiters.filter((fn) => !fn(str));
      },
      onError: (err) => {
        this.errors.push(err);
      },
    });
    this.tickTimer = setInterval(() => this.client.tick(performance.now()), 10);
  }

  public sendJson(obj: Record<string, unknown>): void {
    this.client.send(Buffer.from(JSON.stringify(obj), 'utf8'));
  }

  public sendText(text: string): void {
    this.client.send(Buffer.from(text, 'utf8'));
  }

  public sendOob(text: string): void {
    this.client.sendOob(Buffer.from(text, 'utf8'));
  }

  public waitForMsg(pred: (msg: string) => boolean, timeoutMs = 4000, label = 'message'): Promise<string> {
    const existing = this.messages.find(pred);
    if (existing !== undefined) return Promise.resolve(existing);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`Timeout (${timeoutMs}ms) waiting for ${label}`)), timeoutMs);
      this.msgWaiters.push((msg) => {
        if (pred(msg)) {
          clearTimeout(timer);
          resolve(msg);
          return true;
        }
        return false;
      });
    });
  }

  public waitForOob(pred: (oob: string) => boolean, timeoutMs = 4000, label = 'oob'): Promise<string> {
    const existing = this.oobs.find(pred);
    if (existing !== undefined) return Promise.resolve(existing);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`Timeout (${timeoutMs}ms) waiting for ${label}`)), timeoutMs);
      this.oobWaiters.push((oob) => {
        if (pred(oob)) {
          clearTimeout(timer);
          resolve(oob);
          return true;
        }
        return false;
      });
    });
  }

  public close(): void {
    clearInterval(this.tickTimer);
    this.client.close();
  }
}

async function runCase(name: string, fn: () => Promise<void>): Promise<void> {
  const t0 = performance.now();
  await fn();
  const dt = (performance.now() - t0).toFixed(0);
  console.log(`[PASS] ${name} (${dt}ms)`);
}

async function main(): Promise<void> {
  console.log(
    `[ts-gateway-e2e] target=${HOST}:${PORT} crypto=aes-256-gcm fec=${FEC_DS}:${FEC_PS} framed=true dockerTests=${RUN_DOCKER_TESTS}`
  );

  const a1 = new TestSession();
  const a2 = new TestSession();
  const b = new TestSession();
  const c = new TestSession();

  try {
    // 1. Encrypted KCP handshake & welcome
    await runCase('1. AES-256-GCM + FEC(4:2) + Frame handshake & 28-hex client_id', async () => {
      a1.sendJson({ cmd: 'ping', seq: 0 });
      a2.sendJson({ cmd: 'ping', seq: 0 });
      b.sendJson({ cmd: 'ping', seq: 0 });
      c.sendJson({ cmd: 'ping', seq: 0 });

      await Promise.all([
        a1.waitForMsg((m) => m.includes('"type":"welcome"'), 5000, 'a1 welcome'),
        a2.waitForMsg((m) => m.includes('"type":"welcome"'), 5000, 'a2 welcome'),
        b.waitForMsg((m) => m.includes('"type":"welcome"'), 5000, 'b welcome'),
        c.waitForMsg((m) => m.includes('"type":"welcome"'), 5000, 'c welcome'),
      ]);

      for (const s of [a1, a2, b, c]) {
        assert.match(s.clientId, /^[0-9a-f]{28}$/, `valid 28-hex client_id: ${s.clientId}`);
        assert.ok(s.conv > 0, 'positive conv');
      }
      const uniqueIds = new Set([a1.clientId, a2.clientId, b.clientId, c.clientId]);
      assert.equal(uniqueIds.size, 4, '4 distinct client_ids');
    });

    // 2. Strict FIFO sticky ordering (50 rapid sequenced messages + UTF-8)
    await runCase('2. Sticky routing strict FIFO order (50 async messages + UTF-8)', async () => {
      const N = 50;
      const received: number[] = [];
      const done = new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`Only got ${received.length}/${N} FIFO replies`)), 5000);
        let cursor = a1.messages.length;
        const poll = setInterval(() => {
          while (cursor < a1.messages.length) {
            const m = a1.messages[cursor++];
            if (m.startsWith('echo:FIFO-')) {
              const seq = Number(m.slice('echo:FIFO-'.length).split(':')[0]);
              received.push(seq);
            }
          }
          if (received.length >= N) {
            clearInterval(poll);
            clearTimeout(timer);
            resolve();
          }
        }, 15);
      });

      for (let i = 1; i <= N; i++) {
        a1.sendText(`FIFO-${i}:你好世界-${i}`);
      }
      await done;
      for (let i = 0; i < N; i++) {
        assert.equal(received[i], i + 1, `strict FIFO at index ${i}`);
      }
    });

    // 3. Multi-device bindUid & sendToUid
    await runCase('3. Multi-device bindUid (2 devices for alice) & sendToUid DM', async () => {
      a1.sendJson({ cmd: 'login', uid: 'alice' });
      a2.sendJson({ cmd: 'login', uid: 'alice' });
      b.sendJson({ cmd: 'login', uid: 'bob' });
      c.sendJson({ cmd: 'login', uid: 'carol' });

      await Promise.all([
        a1.waitForMsg((m) => m.includes('"login_ok"')),
        a2.waitForMsg((m) => m.includes('"login_ok"')),
        b.waitForMsg((m) => m.includes('"login_ok"')),
        c.waitForMsg((m) => m.includes('"login_ok"')),
      ]);

      b.sendJson({ cmd: 'dm', to: 'alice', text: 'hello-multi-device' });
      const [m1, m2] = await Promise.all([
        a1.waitForMsg((m) => m.includes('hello-multi-device'), 4000, 'a1 dm'),
        a2.waitForMsg((m) => m.includes('hello-multi-device'), 4000, 'a2 dm'),
      ]);
      assert.ok(m1.includes('"from":"bob"') && m2.includes('"from":"bob"'));
      await sleep(150);
      assert.ok(!c.messages.some((m) => m.includes('hello-multi-device')), 'carol must not receive alice DM');
    });

    // 4. Group broadcast, exclude_self & leaveGroup
    await runCase('4. Group join, sendToGroup (exclude_self), and leaveGroup', async () => {
      a1.sendJson({ cmd: 'join', room: 'room-ts' });
      b.sendJson({ cmd: 'join', room: 'room-ts' });
      c.sendJson({ cmd: 'join', room: 'room-ts' });
      await Promise.all([
        a1.waitForMsg((m) => m.includes('"join_ok"')),
        b.waitForMsg((m) => m.includes('"join_ok"')),
        c.waitForMsg((m) => m.includes('"join_ok"')),
      ]);

      a1.sendJson({ cmd: 'say', room: 'room-ts', text: 'msg-1-all', exclude_self: true });
      await Promise.all([
        b.waitForMsg((m) => m.includes('msg-1-all'), 4000, 'b room msg-1'),
        c.waitForMsg((m) => m.includes('msg-1-all'), 4000, 'c room msg-1'),
      ]);
      await sleep(120);
      assert.ok(!a1.messages.some((m) => m.includes('msg-1-all')), 'sender excluded from group broadcast');

      // carol leaves room-ts
      c.sendJson({ cmd: 'leave', room: 'room-ts' });
      await c.waitForMsg((m) => m.includes('"leave_ok"'));

      a1.sendJson({ cmd: 'say', room: 'room-ts', text: 'msg-2-after-leave', exclude_self: true });
      await b.waitForMsg((m) => m.includes('msg-2-after-leave'), 4000, 'b room msg-2');
      await sleep(150);
      assert.ok(!c.messages.some((m) => m.includes('msg-2-after-leave')), 'left member must not receive msg-2');
    });

    // 5. KCP unreliable OOB unicast & group broadcast
    await runCase('5. KCP OOB channel (unicast echo & sendOobToGroup)', async () => {
      a1.sendOob('ping-oob-42');
      const ack = await a1.waitForOob((o) => o === 'oob-ack:ping-oob-42', 4000, 'oob unicast');
      assert.equal(ack, 'oob-ack:ping-oob-42');

      a1.sendOob('room:room-ts:pos-x10-y20');
      const bOob = await b.waitForOob((o) => o === 'room-oob:room-ts:pos-x10-y20', 4000, 'oob group');
      assert.equal(bOob, 'room-oob:room-ts:pos-x10-y20');
      await sleep(120);
      assert.ok(!a1.oobs.includes('room-oob:room-ts:pos-x10-y20'), 'sender excluded from OOB group');
    });

    // 6. On-demand setContext & getClientInfo (conv, srtt, rto, uid, groups)
    await runCase('6. On-demand setContext & getClientInfo (KCP conv/srtt/rto/uid/groups)', async () => {
      a1.sendJson({ cmd: 'ctx_set', kv: { tier: 'vip', score: 99 } });
      await a1.waitForMsg((m) => m.includes('"ctx_ok"'));

      a1.sendJson({ cmd: 'info' });
      const raw = await a1.waitForMsg((m) => m.includes('"type":"info"'));
      const parsed = JSON.parse(raw);
      assert.equal(parsed.info.uid, 'alice');
      assert.ok(parsed.info.groups.includes('room-ts'));
      assert.equal(parsed.info.context.tier, 'vip');
      assert.equal(parsed.info.context.score, 99);
      assert.ok(parsed.info.conv > 0 && parsed.info.rto > 0);
    });

    // 7. Large multi-MTU payloads (4KB & 16KB) with SHA-1 integrity
    await runCase('7. Large multi-MTU payloads (4KB & 16KB) SHA-1 integrity', async () => {
      for (const bytes of [4096, 16384]) {
        const data = 'X'.repeat(bytes - 8) + String(bytes).padStart(8, '0');
        const expectedSha1 = createHash('sha1').update(data).digest('hex');
        a1.sendJson({ cmd: 'echo_large', data });
        const reply = await a1.waitForMsg((m) => m.includes(`"len":${bytes}`), 5000, `large ${bytes}B`);
        const j = JSON.parse(reply);
        assert.equal(j.len, bytes);
        assert.equal(j.sha1, expectedSha1);
      }
    });

    // 8. Synchronous work stalls clients pinned to the same BusinessWorker. Measure cross-process isolation.
    await runCase('8. Blocking I/O isolation (250ms slow SQL in BusinessWorker vs fast client)', async () => {
      const extra: TestSession[] = [];
      try {
        let fast = [a2, b, c].find((s) => s.bizPid > 0 && s.bizPid !== a1.bizPid);
        for (let i = 0; !fast && i < 8; i++) {
          const candidate = new TestSession();
          extra.push(candidate);
          candidate.sendJson({ cmd: 'ping', seq: 0 });
          await candidate.waitForMsg((m) => m.includes('"type":"welcome"'));
          if (candidate.bizPid > 0 && candidate.bizPid !== a1.bizPid) fast = candidate;
        }
        assert.ok(a1.bizPid > 0 && fast, 'Isolation test requires two distinct BusinessWorker processes');
        console.log(`       -> slow pid=${a1.bizPid}, fast pid=${fast.bizPid}`);
        const slowDone = a1.waitForMsg((m) => m.includes('"slow_done"'), 4000, 'slow_done');
        a1.sendJson({ cmd: 'slow', ms: 250 });
        await sleep(20);

        const rtts: number[] = [];
        for (let i = 1; i <= 10; i++) {
          const seq = 900 + i;
          const t0 = performance.now();
          fast.sendJson({ cmd: 'ping', seq, ts: t0 });
          await fast.waitForMsg((m) => m.includes(`"seq":${seq}`), 3000, `fast ping ${seq}`);
          rtts.push(performance.now() - t0);
        }
        await slowDone;
        rtts.sort((x, y) => x - y);
        const p95 = pct(rtts, 0.95);
        console.log(`       -> fast client RTT during 250ms blocking call: p50=${pct(rtts, 0.5).toFixed(2)}ms p95=${p95.toFixed(2)}ms`);
        assert.ok(p95 < 100, `Fast client P95 (${p95.toFixed(2)}ms) must stay well below 250ms blocking call`);
      } finally {
        for (const s of extra) s.close();
      }
    });

    // 9. External cross-container push & SNMP audit (via docker exec)
    if (RUN_DOCKER_TESTS) {
      await runCase('9. External PHP cross-container push (Gateway::sendToUid & getGatewaySnmp)', async () => {
        const phpSnippet = [
          'require "/app/vendor/autoload.php";',
          'use Workerman\\KcpGateway\\Gateway;',
          'Gateway::$registerAddress = getenv("REGISTER_ADDR") ?: "register:1236";',
          'Gateway::$secretKey = getenv("GW_SECRET") ?: "change-me-secret";',
          'Gateway::sendToUid("alice", json_encode(["type"=>"ext_push","msg"=>"from-external-php"]));',
          'echo json_encode(Gateway::getGatewaySnmp());',
        ].join(' ');

        const out = execFileSync('docker', ['exec', BIZ_CONTAINER, 'php', '-r', phpSnippet], { encoding: 'utf8' });
        const snmpMap = JSON.parse(out.trim()) as Record<string, Record<string, number>>;
        const gwCount = Object.keys(snmpMap).length;
        assert.ok(gwCount >= 1, `expected >=1 gateway in SNMP, got ${gwCount}`);
        let totalPkts = 0;
        let totalCsumErr = 0;
        for (const s of Object.values(snmpMap)) {
          totalPkts += Number(s.inPkts ?? 0);
          totalCsumErr += Number(s.inCsumErrors ?? 0);
        }
        assert.ok(totalPkts > 0, 'SNMP inPkts > 0');
        assert.equal(totalCsumErr, 0, 'SNMP inCsumErrors === 0');

        await Promise.all([
          a1.waitForMsg((m) => m.includes('from-external-php'), 4000, 'a1 external push'),
          a2.waitForMsg((m) => m.includes('from-external-php'), 4000, 'a2 external push'),
        ]);
        console.log(`       -> ${gwCount} gateway workers in SNMP, inPkts=${totalPkts}, inCsumErrors=${totalCsumErr}`);
      });

      // 10. Zero-disconnect BusinessWorker hot reload!
      await runCase('10. BusinessWorker hot reload (zero KCP client disconnect)', async () => {
        a1.sendJson({ cmd: 'ping', seq: 7001 });
        const beforeRaw = await a1.waitForMsg((m) => m.includes('"seq":7001'));
        const beforePid = Number(JSON.parse(beforeRaw).biz_pid);

        // Send SIGUSR1 to Workerman master (PID 1 inside container) for graceful code reload
        execFileSync('docker', ['kill', '--signal=USR1', BIZ_CONTAINER]);
        await sleep(1200);

        // Reuse the EXACT SAME KCP connection a1 without reconnecting!
        a1.sendJson({ cmd: 'ping', seq: 7002 });
        const afterRaw = await a1.waitForMsg((m) => m.includes('"seq":7002'), 5000, 'post-reload pong');
        const afterPid = Number(JSON.parse(afterRaw).biz_pid);
        assert.ok(beforePid > 0 && afterPid > 0 && beforePid !== afterPid, `biz_pid changed (${beforePid} -> ${afterPid})`);
        console.log(`       -> BusinessWorker reloaded: pid ${beforePid} -> ${afterPid}, KCP session ${a1.clientId} stayed alive!`);
      });
    }

    // 11. Concurrent load smoke test (20 clients x 20 Hz for 5s)
    await runCase('11. Concurrent load smoke test (20 TS clients x 20Hz x 5s)', async () => {
      const CLIENTS = 20;
      const RATE_HZ = 20;
      const DUR_MS = 5000;
      const sessions: TestSession[] = [];
      const rtts: number[] = [];
      let sent = 0;
      let recv = 0;
      let seqErr = 0;

      for (let i = 0; i < CLIENTS; i++) {
        const s = new TestSession();
        let expectedSeq = 1;
        const origHandler = s.client;
        void origHandler;
        sessions.push(s);
        // Track replies
        const seenIdx = { v: 0 };
        const checker = setInterval(() => {
          while (seenIdx.v < s.messages.length) {
            const m = s.messages[seenIdx.v++];
            if (m.includes('"type":"pong"')) {
              const j = JSON.parse(m);
              if (j.seq !== expectedSeq) seqErr++;
              expectedSeq = Number(j.seq) + 1;
              recv++;
              rtts.push(Math.max(0, performance.now() - Number(j.ts)));
            }
          }
        }, 10);
        (s as unknown as { _chk: NodeJS.Timeout })._chk = checker;
      }

      const seqs = new Array<number>(CLIENTS).fill(0);
      const tStart = performance.now();
      const sender = setInterval(() => {
        const now = performance.now();
        for (let i = 0; i < CLIENTS; i++) {
          const seq = ++seqs[i];
          sessions[i].sendJson({ cmd: 'ping', seq, ts: now });
          sent++;
        }
      }, 1000 / RATE_HZ);

      await sleep(DUR_MS);
      clearInterval(sender);
      await sleep(400); // drain in-flight replies

      const elapsedSec = (performance.now() - tStart) / 1000;
      let totalErr = 0;
      for (const s of sessions) {
        clearInterval((s as unknown as { _chk: NodeJS.Timeout })._chk);
        totalErr += s.errors.length;
        s.close();
      }
      rtts.sort((x, y) => x - y);
      const qps = (recv / elapsedSec).toFixed(1);
      console.log(
        `       -> sent=${sent} recv=${recv} qps=${qps} err=${totalErr} seqErr=${seqErr} | RTT p50=${pct(rtts, 0.5).toFixed(2)}ms p95=${pct(rtts, 0.95).toFixed(2)}ms p99=${pct(rtts, 0.99).toFixed(2)}ms`
      );
      assert.equal(totalErr, 0, 'zero transport errors');
      assert.equal(seqErr, 0, 'zero sequence ordering errors');
      assert.ok(recv >= sent * 0.98, `expected >=98% replies drained, got ${recv}/${sent}`);
    });

    for (const s of [a1, a2, b, c]) {
      assert.equal(s.errors.length, 0, 'zero client errors across all cases');
    }
    console.log('\nAll TypeScript Gateway E2E tests passed!');
  } finally {
    a1.close();
    a2.close();
    b.close();
    c.close();
  }
}

main().catch((err) => {
  console.error('[FAIL]', err);
  process.exit(1);
});
