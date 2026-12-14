import dgram from 'node:dgram';
import { randomBytes } from 'node:crypto';
import { KcpCrypto, pbkdf2Key, type CryptoMode } from './crypto.ts';
import {
  encodeOobPacket,
  FEC_PACKET_HEADER_SIZE,
  FEC_TYPE_DATA,
  FEC_TYPE_OOB,
  FEC_TYPE_PARITY,
  KcpFecCodec,
} from './fec.ts';
import { KcpState, PACKET_FEC, PACKET_REGULAR } from './kcp.ts';

export interface KcpClientOptions {
  host: string;
  port: number;
  cryptoMode: CryptoMode;
  pass: string;
  salt: string;
  keyLen: number;
  fecDs: number;
  fecPs: number;
  mtu: number;
  framed: boolean;
  nodelay: boolean;
  interval: number;
  resend: number;
  nc: boolean;
  sndWnd: number;
  rcvWnd: number;
  onMessage?: (data: Buffer) => void;
  onOob?: (data: Buffer) => void;
  onError?: (err: Error) => void;
}

export class KcpClient {
  public readonly conv: number;
  public readonly kcp: KcpState;
  private readonly socket: dgram.Socket;
  private readonly crypto: KcpCrypto | null;
  private readonly fecEnc: KcpFecCodec | null;
  private readonly fecDec: KcpFecCodec | null;
  private readonly host: string;
  private readonly port: number;
  private readonly framed: boolean;
  private readonly onMessage?: (data: Buffer) => void;
  private readonly onOob?: (data: Buffer) => void;
  private readonly onError?: (err: Error) => void;

  private recvBuf: Buffer = Buffer.alloc(0);
  public closed = false;
  public txUdpBytes = 0;
  public rxUdpBytes = 0;
  private lastFlushMs = 0;
  private readonly intervalMs: number;

  constructor(opts: KcpClientOptions, conv?: number) {
    this.conv = (conv ?? randomBytes(4).readUInt32LE(0)) >>> 0;
    this.host = opts.host;
    this.port = opts.port;
    this.framed = opts.framed;
    this.onMessage = opts.onMessage;
    this.onOob = opts.onOob;
    this.onError = opts.onError;
    this.intervalMs = opts.interval;

    if (opts.cryptoMode === 'none') {
      this.crypto = null;
    } else if (opts.cryptoMode === 'xor') {
      this.crypto = new KcpCrypto('xor', Buffer.from(opts.pass, 'utf8'));
    } else {
      const key = pbkdf2Key(opts.pass, opts.salt, 1024, opts.keyLen);
      this.crypto = new KcpCrypto(opts.cryptoMode, key);
    }

    if (opts.fecDs > 0 && opts.fecPs > 0) {
      this.fecEnc = new KcpFecCodec(opts.fecDs, opts.fecPs);
      this.fecDec = new KcpFecCodec(opts.fecDs, opts.fecPs);
    } else {
      this.fecEnc = null;
      this.fecDec = null;
    }

    this.kcp = new KcpState(this.conv, (pkt) => this.onKcpOutput(pkt));
    const cryptoOverhead = this.crypto ? this.crypto.getTotalOverhead() : 0;
    const fecOverhead = this.fecEnc ? FEC_PACKET_HEADER_SIZE : 0;
    this.kcp.setMtu(Math.min(1472, opts.mtu) - cryptoOverhead - fecOverhead);
    this.kcp.setNoDelay(opts.nodelay, opts.interval, opts.resend, opts.nc);
    this.kcp.setWindowSize(opts.sndWnd, opts.rcvWnd);
    this.kcp.ackNoDelay = true;

    const isV6 = opts.host.includes(':');
    this.socket = dgram.createSocket(isV6 ? 'udp6' : 'udp4');
    this.socket.on('message', (msg) => this.onUdpDatagram(msg));
    this.socket.on('error', (err) => {
      if (!this.closed && this.onError) this.onError(err);
    });
  }

  public send(payload: Buffer): boolean {
    if (this.closed) return false;
    let wire = payload;
    if (this.framed) {
      wire = Buffer.allocUnsafe(4 + payload.length);
      wire.writeUInt32BE(4 + payload.length, 0);
      payload.copy(wire, 4);
    }
    this.kcp.send(wire);
    this.kcp.flush(true);
    return true;
  }

  public sendOob(payload: Buffer): boolean {
    if (this.closed || !this.fecEnc) return false;
    const pkt = encodeOobPacket(this.conv, payload);
    this.sendRaw(pkt);
    return true;
  }

  public tick(nowMs: number): void {
    if (this.closed) return;
    if (nowMs - this.lastFlushMs >= this.intervalMs) {
      this.lastFlushMs = nowMs;
      this.kcp.flush(true);
    }
  }

  public close(): void {
    if (this.closed) return;
    this.closed = true;
    try {
      this.socket.close();
    } catch {
      // ignore already-closed
    }
  }

  private onKcpOutput(kcpPkt: Buffer): void {
    if (this.closed) return;
    if (this.fecEnc) {
      const { data, parity } = this.fecEnc.encode(kcpPkt, this.kcp.currentMs());
      this.sendRaw(data);
      for (const p of parity) this.sendRaw(p);
      return;
    }
    this.sendRaw(kcpPkt);
  }

  private sendRaw(plaintext: Buffer): void {
    if (this.closed) return;
    const wire = this.crypto ? this.crypto.encrypt(plaintext) : plaintext;
    this.txUdpBytes += wire.length;
    this.socket.send(wire, this.port, this.host);
  }

  private onUdpDatagram(wire: Buffer): void {
    if (this.closed) return;
    this.rxUdpBytes += wire.length;
    const plaintext = this.crypto ? this.crypto.decrypt(wire) : wire;
    if (!plaintext || plaintext.length < 12) return;

    const fecFlag = plaintext.readUInt16LE(4);
    if (fecFlag === FEC_TYPE_OOB) {
      const conv = plaintext.readUInt32LE(FEC_PACKET_HEADER_SIZE);
      if (conv === this.conv && this.onOob) {
        this.onOob(plaintext.subarray(12));
      }
      return;
    }

    if (fecFlag === FEC_TYPE_DATA || fecFlag === FEC_TYPE_PARITY) {
      if (fecFlag === FEC_TYPE_DATA) {
        this.kcp.input(plaintext.subarray(FEC_PACKET_HEADER_SIZE), PACKET_REGULAR);
      }
      if (this.fecDec) {
        const recovered = this.fecDec.decode(plaintext);
        for (const r of recovered) {
          this.kcp.input(r, PACKET_FEC);
        }
      }
    } else {
      this.kcp.input(plaintext, PACKET_REGULAR);
    }

    let chunk: Buffer | null;
    while ((chunk = this.kcp.recv()) !== null) {
      if (chunk.length === 0) continue;
      this.recvBuf = this.recvBuf.length === 0 ? chunk : Buffer.concat([this.recvBuf, chunk]);
    }

    if (this.recvBuf.length === 0) return;

    if (!this.framed) {
      const out = this.recvBuf;
      this.recvBuf = Buffer.alloc(0);
      this.onMessage?.(out);
      return;
    }

    while (this.recvBuf.length >= 4) {
      const total = this.recvBuf.readUInt32BE(0);
      if (total < 4 || total > 8 * 1024 * 1024) {
        this.onError?.(new Error(`Invalid Frame length: ${total}`));
        this.close();
        return;
      }
      if (this.recvBuf.length < total) break;
      const body = this.recvBuf.subarray(4, total);
      this.recvBuf = this.recvBuf.subarray(total);
      this.onMessage?.(body);
    }
  }
}
