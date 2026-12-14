export const IKCP_OVERHEAD = 24;
export const IKCP_CMD_PUSH = 81;
export const IKCP_CMD_ACK = 82;
export const IKCP_CMD_WASK = 83;
export const IKCP_CMD_WINS = 84;

const IKCP_ASK_SEND = 1;
const IKCP_ASK_TELL = 2;
const IKCP_RTO_NDL = 30;
const IKCP_RTO_MIN = 100;
const IKCP_RTO_DEF = 200;
const IKCP_RTO_MAX = 60000;
const IKCP_PROBE_INIT = 500;
const IKCP_PROBE_LIMIT = 120000;
const IKCP_THRESH_MIN = 2;

export const PACKET_REGULAR = 0;
export const PACKET_FEC = 1;

interface Segment {
  conv: number;
  cmd: number;
  frg: number;
  wnd: number;
  ts: number;
  sn: number;
  una: number;
  rto: number;
  xmit: number;
  resendts: number;
  fastack: number;
  acked: boolean;
  data: Buffer;
}

function timeDiff(later: number, earlier: number): number {
  return ((later >>> 0) - (earlier >>> 0)) | 0;
}

function encodeSegment(
  conv: number,
  cmd: number,
  frg: number,
  wnd: number,
  ts: number,
  sn: number,
  una: number,
  data: Buffer
): Buffer {
  const buf = Buffer.allocUnsafe(IKCP_OVERHEAD + data.length);
  buf.writeUInt32LE(conv >>> 0, 0);
  buf[4] = cmd & 0xff;
  buf[5] = frg & 0xff;
  buf.writeUInt16LE(wnd & 0xffff, 6);
  buf.writeUInt32LE(ts >>> 0, 8);
  buf.writeUInt32LE(sn >>> 0, 12);
  buf.writeUInt32LE(una >>> 0, 16);
  buf.writeUInt32LE(data.length >>> 0, 20);
  if (data.length > 0) data.copy(buf, IKCP_OVERHEAD);
  return buf;
}

export class KcpState {
  public readonly conv: number;
  public mtu = 1400;
  public mss = 1400 - IKCP_OVERHEAD;
  public sndWnd = 256;
  public rcvWnd = 256;
  public rmtWnd = 256;
  public stream = true;
  public ackNoDelay = true;

  private sndUna = 0;
  private sndNxt = 0;
  private rcvNxt = 0;

  private ssthresh = 2;
  private rxRttvar = 0;
  private rxSrtt = 0;
  private rxRto = IKCP_RTO_DEF;
  private rxMinrto = IKCP_RTO_MIN;
  private cwnd = 1;
  private incr = 0;

  private probe = 0;
  private tsProbe = 0;
  private probeWait = 0;

  private interval = 20;
  private nodelay = 1;
  private fastresend = 2;
  private nocwnd = 1;
  private deadLink = 20;
  public dead = false;

  private sndQueue: Segment[] = [];
  private sndBuf: Segment[] = [];
  private rcvQueue: { frg: number; data: Buffer }[] = [];
  private rcvBuf = new Map<number, { frg: number; data: Buffer }>();
  private ackList: [number, number][] = [];

  private readonly output: (pkt: Buffer) => void;
  private readonly startHr = process.hrtime.bigint();

  constructor(conv: number, output: (pkt: Buffer) => void) {
    this.conv = conv >>> 0;
    this.output = output;
  }

  public currentMs(): number {
    return Number((process.hrtime.bigint() - this.startHr) / 1_000_000n) >>> 0;
  }

  public setMtu(mtu: number): void {
    if (mtu <= IKCP_OVERHEAD) throw new Error(`Invalid KCP MTU: ${mtu}`);
    this.mtu = mtu;
    this.mss = mtu - IKCP_OVERHEAD;
  }

  public setNoDelay(nodelay: boolean, interval: number, resend: number, nc: boolean): void {
    this.nodelay = nodelay ? 1 : 0;
    this.rxMinrto = nodelay ? IKCP_RTO_NDL : IKCP_RTO_MIN;
    this.interval = Math.max(10, Math.min(5000, interval));
    this.fastresend = Math.max(0, resend);
    this.nocwnd = nc ? 1 : 0;
  }

  public setWindowSize(snd: number, rcv: number): void {
    this.sndWnd = snd;
    this.rcvWnd = rcv;
  }

  public waitSnd(): number {
    return this.sndBuf.length + this.sndQueue.length;
  }

  public send(data: Buffer): void {
    if (data.length === 0) return;
    let offset = 0;
    while (offset < data.length) {
      const size = Math.min(this.mss, data.length - offset);
      const chunk = Buffer.from(data.subarray(offset, offset + size));
      offset += size;
      this.sndQueue.push({
        conv: this.conv,
        cmd: IKCP_CMD_PUSH,
        frg: 0,
        wnd: 0,
        ts: 0,
        sn: 0,
        una: 0,
        rto: 0,
        xmit: 0,
        resendts: 0,
        fastack: 0,
        acked: false,
        data: chunk,
      });
    }
  }

  public recv(): Buffer | null {
    if (this.rcvQueue.length === 0) return null;
    const fastRecover = this.rcvQueue.length >= this.rcvWnd;
    const parts: Buffer[] = [];
    while (this.rcvQueue.length > 0) {
      const seg = this.rcvQueue.shift()!;
      parts.push(seg.data);
      if (seg.frg === 0) break;
    }
    this.promoteRecvBuf();
    if (this.rcvQueue.length < this.rcvWnd && fastRecover) {
      this.probe |= IKCP_ASK_TELL;
    }
    return parts.length === 1 ? parts[0] : Buffer.concat(parts);
  }

  public input(packet: Buffer, pktType = PACKET_REGULAR): number {
    if (packet.length < IKCP_OVERHEAD) return -1;
    const prevUna = this.sndUna;
    let offset = 0;
    let updateRtt = false;
    let latestTs = 0;
    let flushSegments = 0;

    while (packet.length - offset >= IKCP_OVERHEAD) {
      const conv = packet.readUInt32LE(offset);
      const cmd = packet[offset + 4];
      const frg = packet[offset + 5];
      const wnd = packet.readUInt16LE(offset + 6);
      const ts = packet.readUInt32LE(offset + 8);
      const sn = packet.readUInt32LE(offset + 12);
      const una = packet.readUInt32LE(offset + 16);
      const len = packet.readUInt32LE(offset + 20);
      offset += IKCP_OVERHEAD;

      if (conv !== this.conv) return -1;
      if (packet.length - offset < len) return -2;
      if (cmd !== IKCP_CMD_PUSH && cmd !== IKCP_CMD_ACK && cmd !== IKCP_CMD_WASK && cmd !== IKCP_CMD_WINS) {
        return -3;
      }

      if (pktType === PACKET_REGULAR) this.rmtWnd = wnd;
      if (this.parseUna(una) > 0) flushSegments |= 1;
      this.shrinkBuf();

      if (cmd === IKCP_CMD_ACK) {
        this.parseAck(sn);
        flushSegments |= this.parseFastack(sn, ts);
        updateRtt = true;
        latestTs = ts;
      } else if (cmd === IKCP_CMD_PUSH) {
        if (timeDiff(sn, (this.rcvNxt + this.rcvWnd) >>> 0) < 0) {
          this.ackList.push([sn, ts]);
          if (timeDiff(sn, this.rcvNxt) >= 0 && !this.rcvBuf.has(sn)) {
            this.rcvBuf.set(sn, { frg, data: Buffer.from(packet.subarray(offset, offset + len)) });
            this.promoteRecvBuf();
          }
        }
      } else if (cmd === IKCP_CMD_WASK) {
        this.probe |= IKCP_ASK_TELL;
      }

      offset += len;
    }

    if (updateRtt && pktType === PACKET_REGULAR) {
      const rtt = timeDiff(this.currentMs(), latestTs);
      if (rtt >= 0) this.updateAck(rtt);
    }

    if (this.nocwnd === 0 && timeDiff(this.sndUna, prevUna) > 0 && this.cwnd < this.rmtWnd) {
      const mss = this.mss;
      if (this.cwnd < this.ssthresh) {
        this.cwnd++;
        this.incr += mss;
      } else {
        if (this.incr < mss) this.incr = mss;
        this.incr += Math.floor((mss * mss) / this.incr) + Math.floor(mss / 16);
        if ((this.cwnd + 1) * mss <= this.incr) {
          this.cwnd = Math.floor((this.incr + mss - 1) / mss);
        }
      }
      if (this.cwnd > this.rmtWnd) {
        this.cwnd = this.rmtWnd;
        this.incr = this.rmtWnd * mss;
      }
    }

    if (flushSegments !== 0) {
      this.flush(true);
    } else if (this.ackList.length >= Math.floor(this.mtu / IKCP_OVERHEAD) || (this.ackNoDelay && this.ackList.length > 0)) {
      this.flush(false);
    }

    return 0;
  }

  public flush(full = true): void {
    const wnd = this.rcvQueue.length < this.rcvWnd ? this.rcvWnd - this.rcvQueue.length : 0;
    const una = this.rcvNxt;
    const chunks: Buffer[] = [];
    let chunkBytes = 0;

    const emitBuf = (): void => {
      if (chunks.length === 0) return;
      this.output(chunks.length === 1 ? chunks[0] : Buffer.concat(chunks, chunkBytes));
      chunks.length = 0;
      chunkBytes = 0;
    };
    const pushSeg = (segBuf: Buffer): void => {
      if (chunkBytes > 0 && chunkBytes + segBuf.length > this.mtu) emitBuf();
      chunks.push(segBuf);
      chunkBytes += segBuf.length;
    };

    // 1. ACKs
    for (let i = 0; i < this.ackList.length; i++) {
      const [sn, ts] = this.ackList[i];
      if (timeDiff(sn, this.rcvNxt) >= 0 || i === this.ackList.length - 1) {
        pushSeg(encodeSegment(this.conv, IKCP_CMD_ACK, 0, wnd, ts, sn, una, Buffer.alloc(0)));
      }
    }
    this.ackList.length = 0;

    // 2. Window probing
    const now = this.currentMs();
    if (this.rmtWnd === 0) {
      if (this.probeWait === 0) {
        this.probeWait = IKCP_PROBE_INIT;
        this.tsProbe = (now + this.probeWait) >>> 0;
      } else if (timeDiff(now, this.tsProbe) >= 0) {
        if (this.probeWait < IKCP_PROBE_INIT) this.probeWait = IKCP_PROBE_INIT;
        this.probeWait = Math.min(IKCP_PROBE_LIMIT, this.probeWait + Math.floor(this.probeWait / 2));
        this.tsProbe = (now + this.probeWait) >>> 0;
        this.probe |= IKCP_ASK_SEND;
      }
    } else {
      this.tsProbe = 0;
      this.probeWait = 0;
    }

    if ((this.probe & IKCP_ASK_SEND) !== 0) {
      pushSeg(encodeSegment(this.conv, IKCP_CMD_WASK, 0, wnd, 0, 0, una, Buffer.alloc(0)));
    }
    if ((this.probe & IKCP_ASK_TELL) !== 0) {
      pushSeg(encodeSegment(this.conv, IKCP_CMD_WINS, 0, wnd, 0, 0, una, Buffer.alloc(0)));
    }
    this.probe = 0;

    // 3. Move sndQueue -> sndBuf
    let cwnd = Math.min(this.sndWnd, this.rmtWnd);
    if (this.nocwnd === 0) cwnd = Math.min(this.cwnd, cwnd);

    let newSegs = 0;
    while (this.sndQueue.length > 0 && timeDiff(this.sndNxt, (this.sndUna + cwnd) >>> 0) < 0) {
      const seg = this.sndQueue.shift()!;
      seg.sn = this.sndNxt;
      this.sndNxt = (this.sndNxt + 1) >>> 0;
      this.sndBuf.push(seg);
      newSegs++;
    }

    // 4. Transmit / retransmit
    const resent = this.fastresend > 0 ? this.fastresend : 0xffffffff;
    let change = 0;
    let lost = 0;
    if (full) {
      for (const seg of this.sndBuf) {
        if (seg.acked) continue;
        let needSend = false;
        if (seg.xmit === 0) {
          needSend = true;
          seg.rto = this.rxRto;
          seg.resendts = (now + seg.rto) >>> 0;
        } else if (seg.fastack >= resent && seg.fastack !== 0xffffffff) {
          needSend = true;
          seg.fastack = 0xffffffff;
          seg.rto = this.rxRto;
          seg.resendts = (now + seg.rto) >>> 0;
          change++;
        } else if (seg.fastack > 0 && seg.fastack !== 0xffffffff && newSegs === 0) {
          needSend = true;
          seg.fastack = 0xffffffff;
          seg.rto = this.rxRto;
          seg.resendts = (now + seg.rto) >>> 0;
          change++;
        } else if (timeDiff(now, seg.resendts) >= 0) {
          needSend = true;
          seg.rto += this.nodelay === 0 ? this.rxRto : Math.floor(this.rxRto / 2);
          seg.fastack = 0;
          seg.resendts = (now + seg.rto) >>> 0;
          lost++;
        }

        if (needSend) {
          seg.xmit++;
          seg.ts = this.currentMs();
          pushSeg(encodeSegment(seg.conv, seg.cmd, seg.frg, wnd, seg.ts, seg.sn, una, seg.data));
          if (seg.xmit >= this.deadLink) this.dead = true;
        }
      }
    }

    if (this.nocwnd === 0) {
      if (change > 0) {
        const inflight = (this.sndNxt - this.sndUna) >>> 0;
        this.ssthresh = Math.max(Math.floor(inflight / 2), IKCP_THRESH_MIN);
        this.cwnd = this.ssthresh + (resent === 0xffffffff ? 0 : resent);
        this.incr = this.cwnd * this.mss;
      }
      if (lost > 0) {
        this.ssthresh = Math.max(Math.floor(cwnd / 2), IKCP_THRESH_MIN);
        this.cwnd = 1;
        this.incr = this.mss;
      }
      if (this.cwnd < 1) {
        this.cwnd = 1;
        this.incr = this.mss;
      }
    }

    emitBuf();
  }

  private promoteRecvBuf(): void {
    while (this.rcvBuf.has(this.rcvNxt) && this.rcvQueue.length < this.rcvWnd) {
      const seg = this.rcvBuf.get(this.rcvNxt)!;
      this.rcvBuf.delete(this.rcvNxt);
      this.rcvQueue.push(seg);
      this.rcvNxt = (this.rcvNxt + 1) >>> 0;
    }
  }

  private parseUna(una: number): number {
    let removed = 0;
    while (this.sndBuf.length > 0 && timeDiff(una, this.sndBuf[0].sn) > 0) {
      this.sndBuf.shift();
      removed++;
    }
    return removed;
  }

  private shrinkBuf(): void {
    this.sndUna = this.sndBuf.length > 0 ? this.sndBuf[0].sn : this.sndNxt;
  }

  private parseAck(sn: number): void {
    if (timeDiff(sn, this.sndUna) < 0 || timeDiff(sn, this.sndNxt) >= 0) return;
    for (const seg of this.sndBuf) {
      if (seg.sn === sn) {
        seg.acked = true;
        break;
      }
      if (timeDiff(sn, seg.sn) < 0) break;
    }
  }

  private parseFastack(sn: number, ts: number): number {
    if (timeDiff(sn, this.sndUna) < 0 || timeDiff(sn, this.sndNxt) >= 0) return 0;
    let trig = 0;
    for (const seg of this.sndBuf) {
      if (timeDiff(sn, seg.sn) < 0) break;
      if (sn !== seg.sn && timeDiff(seg.ts, ts) <= 0 && seg.fastack !== 0xffffffff) {
        seg.fastack++;
        if (this.fastresend > 0 && seg.fastack >= this.fastresend) trig = 1;
      }
    }
    return trig;
  }

  private updateAck(rtt: number): void {
    if (this.rxSrtt === 0) {
      this.rxSrtt = rtt;
      this.rxRttvar = rtt >> 1;
    } else {
      let delta = rtt - this.rxSrtt;
      this.rxSrtt += delta >> 3;
      if (delta < 0) delta = -delta;
      if (rtt < this.rxSrtt - this.rxRttvar) {
        this.rxRttvar += (delta - this.rxRttvar) >> 5;
      } else {
        this.rxRttvar += (delta - this.rxRttvar) >> 2;
      }
    }
    const rto = this.rxSrtt + Math.max(this.interval, this.rxRttvar << 2);
    this.rxRto = Math.min(Math.max(this.rxMinrto, rto), IKCP_RTO_MAX);
  }
}
