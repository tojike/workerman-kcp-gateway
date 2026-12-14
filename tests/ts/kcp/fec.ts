export const FEC_HEADER_SIZE = 6;
export const FEC_PACKET_HEADER_SIZE = 8;
export const FEC_TYPE_DATA = 0x00f1;
export const FEC_TYPE_PARITY = 0x00f2;
export const FEC_TYPE_OOB = 0x00f3;
export const FEC_MAX_ENCODE_LATENCY_MS = 500;
const MAX_SHARD_SETS = 3;

// GF(2^8) tables (polynomial 0x11d matching klauspost/reedsolomon)
const EXP = new Uint8Array(512);
const LOG = new Uint8Array(256);
const INV = new Uint8Array(256);
const MUL = new Uint8Array(256 * 256);

{
  let x = 1;
  for (let i = 0; i < 255; i++) {
    EXP[i] = x;
    EXP[i + 255] = x;
    LOG[x] = i;
    x <<= 1;
    if ((x & 0x100) !== 0) x ^= 0x11d;
  }
  EXP[510] = 1;
  EXP[511] = 2;
  INV[1] = 1;
  for (let a = 2; a < 256; a++) {
    INV[a] = EXP[255 - LOG[a]];
  }
  for (let a = 1; a < 256; a++) {
    const base = a << 8;
    const la = LOG[a];
    for (let b = 1; b < 256; b++) {
      MUL[base | b] = EXP[la + LOG[b]];
    }
  }
}

function gfMul(a: number, b: number): number {
  return MUL[(a << 8) | b];
}

function gfExp(a: number, n: number): number {
  if (n === 0) return 1;
  if (a === 0) return 0;
  return EXP[(LOG[a] * n) % 255];
}

function invertMatrix(m: Uint8Array[]): Uint8Array[] | null {
  const n = m.length;
  const cols = n * 2;
  const work: Uint8Array[] = [];
  for (let r = 0; r < n; r++) {
    const row = new Uint8Array(cols);
    row.set(m[r], 0);
    row[n + r] = 1;
    work.push(row);
  }

  for (let r = 0; r < n; r++) {
    if (work[r][r] === 0) {
      let swapped = false;
      for (let below = r + 1; below < n; below++) {
        if (work[below][r] !== 0) {
          const tmp = work[r];
          work[r] = work[below];
          work[below] = tmp;
          swapped = true;
          break;
        }
      }
      if (!swapped) return null;
    }
    if (work[r][r] !== 1) {
      const scale = INV[work[r][r]];
      for (let c = 0; c < cols; c++) work[r][c] = gfMul(work[r][c], scale);
    }
    for (let below = r + 1; below < n; below++) {
      const scale = work[below][r];
      if (scale !== 0) {
        for (let c = 0; c < cols; c++) work[below][c] ^= gfMul(scale, work[r][c]);
      }
    }
  }

  for (let d = 0; d < n; d++) {
    for (let above = 0; above < d; above++) {
      const scale = work[above][d];
      if (scale !== 0) {
        for (let c = 0; c < cols; c++) work[above][c] ^= gfMul(scale, work[d][c]);
      }
    }
  }

  return work.map((row) => row.slice(n));
}

const MATRIX_CACHE = new Map<string, Uint8Array[]>();

function getEncodeMatrix(dataShards: number, parityShards: number): Uint8Array[] {
  const key = `${dataShards}:${parityShards}`;
  const cached = MATRIX_CACHE.get(key);
  if (cached) return cached;

  const total = dataShards + parityShards;
  const vm: Uint8Array[] = [];
  for (let r = 0; r < total; r++) {
    const row = new Uint8Array(dataShards);
    for (let c = 0; c < dataShards; c++) row[c] = gfExp(r, c);
    vm.push(row);
  }
  const topInv = invertMatrix(vm.slice(0, dataShards));
  if (!topInv) throw new Error('Failed to invert Vandermonde matrix');

  const res: Uint8Array[] = [];
  for (let r = 0; r < total; r++) {
    const row = new Uint8Array(dataShards);
    for (let c = 0; c < dataShards; c++) {
      let v = 0;
      for (let i = 0; i < dataShards; i++) v ^= gfMul(vm[r][i], topInv[i][c]);
      row[c] = v;
    }
    res.push(row);
  }
  MATRIX_CACHE.set(key, res);
  return res;
}

export function encodeOobPacket(conv: number, payload: Buffer): Buffer {
  const out = Buffer.allocUnsafe(FEC_PACKET_HEADER_SIZE + 4 + payload.length);
  out.writeUInt32LE(0xffffffff, 0);
  out.writeUInt16LE(FEC_TYPE_OOB, 4);
  out.writeUInt16LE(2 + 4 + payload.length, 6);
  out.writeUInt32LE(conv >>> 0, 8);
  payload.copy(out, 12);
  return out;
}

export class KcpFecCodec {
  public readonly dataShards: number;
  public readonly parityShards: number;
  private readonly shardSize: number;
  private readonly paws: number;
  private readonly matrix: Uint8Array[];
  private readonly invertCache = new Map<string, Uint8Array[]>();

  // Encoder state
  private encNext = 0;
  private encShards: Buffer[] = [];
  private encMaxSize = 0;
  private tsLatestPacketMs: number | null = null;

  // Decoder state (Map value = 'done' when group already completed)
  private shardSet = new Map<number, 'done' | Map<number, { seqid: number; flag: number; data: Buffer }>>();
  private newestShardId = 0;

  constructor(dataShards: number, parityShards: number) {
    if (dataShards <= 0 || parityShards <= 0 || dataShards + parityShards > 256) {
      throw new Error(`Invalid FEC shards: ${dataShards}:${parityShards}`);
    }
    this.dataShards = dataShards;
    this.parityShards = parityShards;
    this.shardSize = dataShards + parityShards;
    this.paws = Math.floor(0xffffffff / this.shardSize) * this.shardSize;
    this.matrix = getEncodeMatrix(dataShards, parityShards);
  }

  public encode(payload: Buffer, nowMs: number, rtoMs = FEC_MAX_ENCODE_LATENCY_MS): { data: Buffer; parity: Buffer[] } {
    const seqid = this.encNext;
    this.encNext = (this.encNext + 1) % this.paws;

    const body = Buffer.allocUnsafe(2 + payload.length);
    body.writeUInt16LE(2 + payload.length, 0);
    payload.copy(body, 2);

    const dataPkt = Buffer.allocUnsafe(FEC_HEADER_SIZE + body.length);
    dataPkt.writeUInt32LE(seqid >>> 0, 0);
    dataPkt.writeUInt16LE(FEC_TYPE_DATA, 4);
    body.copy(dataPkt, FEC_HEADER_SIZE);

    this.encShards.push(body);
    if (body.length > this.encMaxSize) this.encMaxSize = body.length;

    const lastTs = this.tsLatestPacketMs;
    this.tsLatestPacketMs = nowMs;

    if (this.encShards.length !== this.dataShards) {
      return { data: dataPkt, parity: [] };
    }

    const shards = this.encShards;
    const maxSize = this.encMaxSize;
    this.encShards = [];
    this.encMaxSize = 0;

    if (lastTs !== null && nowMs - lastTs >= rtoMs) {
      this.encNext = (this.encNext + this.parityShards) % this.paws;
      return { data: dataPkt, parity: [] };
    }

    const parity: Buffer[] = [];
    for (let p = 0; p < this.parityShards; p++) {
      const row = this.matrix[this.dataShards + p];
      const out = Buffer.alloc(FEC_HEADER_SIZE + maxSize);
      const pSeq = this.encNext;
      this.encNext = (this.encNext + 1) % this.paws;
      out.writeUInt32LE(pSeq >>> 0, 0);
      out.writeUInt16LE(FEC_TYPE_PARITY, 4);

      for (let c = 0; c < this.dataShards; c++) {
        const coef = row[c];
        if (coef === 0) continue;
        const src = shards[c];
        const len = src.length;
        if (coef === 1) {
          for (let i = 0; i < len; i++) out[FEC_HEADER_SIZE + i] ^= src[i];
        } else {
          const mulBase = coef << 8;
          for (let i = 0; i < len; i++) out[FEC_HEADER_SIZE + i] ^= MUL[mulBase | src[i]];
        }
      }
      parity.push(out);
    }

    return { data: dataPkt, parity };
  }

  public decode(packet: Buffer): Buffer[] {
    if (packet.length < FEC_PACKET_HEADER_SIZE || packet.length > 1472) return [];
    const seqid = packet.readUInt32LE(0);
    const flag = packet.readUInt16LE(4);
    if (flag !== FEC_TYPE_DATA && flag !== FEC_TYPE_PARITY) return [];
    if (seqid >= this.paws) return [];

    const shardId = Math.floor(seqid / this.shardSize);
    let group = this.shardSet.get(shardId);
    if (group === 'done') return [];
    if (!group) {
      group = new Map();
      this.shardSet.set(shardId, group);
    }
    if (group.has(seqid)) return [];

    group.set(seqid, { seqid, flag, data: Buffer.from(packet.subarray(FEC_HEADER_SIZE)) });
    if (((shardId * this.shardSize - this.newestShardId * this.shardSize) | 0) > 0) {
      this.newestShardId = shardId;
    }

    if (group.size < this.dataShards) {
      this.discardOld();
      return [];
    }

    const elements = Array.from(group.values());
    this.shardSet.set(shardId, 'done');
    this.discardOld();

    const shards: (Buffer | null)[] = new Array(this.shardSize).fill(null);
    let numData = 0;
    let maxLen = 0;
    for (const el of elements) {
      const slot = el.seqid % this.shardSize;
      shards[slot] = el.data;
      if (el.flag === FEC_TYPE_DATA) numData++;
      if (el.data.length > maxLen) maxLen = el.data.length;
    }
    if (numData === this.dataShards) return [];

    const validIdx: number[] = [];
    const validBufs: Buffer[] = [];
    for (let i = 0; i < this.shardSize && validIdx.length < this.dataShards; i++) {
      if (shards[i] !== null) {
        validIdx.push(i);
        validBufs.push(shards[i]!);
      }
    }
    if (validIdx.length < this.dataShards) return [];

    const maskKey = validIdx.join(',');
    let inv = this.invertCache.get(maskKey);
    if (!inv) {
      const sub = validIdx.map((idx) => this.matrix[idx]);
      inv = invertMatrix(sub) ?? undefined;
      if (!inv) return [];
      if (this.invertCache.size > 128) this.invertCache.clear();
      this.invertCache.set(maskKey, inv);
    }

    const recovered: Buffer[] = [];
    for (let d = 0; d < this.dataShards; d++) {
      if (shards[d] !== null) continue;
      const row = inv[d];
      const out = Buffer.alloc(maxLen);
      for (let c = 0; c < this.dataShards; c++) {
        const coef = row[c];
        if (coef === 0) continue;
        const src = validBufs[c];
        const len = src.length;
        if (coef === 1) {
          for (let i = 0; i < len; i++) out[i] ^= src[i];
        } else {
          const mulBase = coef << 8;
          for (let i = 0; i < len; i++) out[i] ^= MUL[mulBase | src[i]];
        }
      }
      if (out.length >= 2) {
        const sz = out.readUInt16LE(0);
        if (sz >= 2 && sz <= out.length) {
          recovered.push(out.subarray(2, sz));
        }
      }
    }
    return recovered;
  }

  private discardOld(): void {
    const threshold = MAX_SHARD_SETS * this.shardSize;
    const newestScaled = (this.newestShardId * this.shardSize) >>> 0;
    for (const shardId of this.shardSet.keys()) {
      if (((newestScaled - ((shardId * this.shardSize) >>> 0)) | 0) > threshold) {
        this.shardSet.delete(shardId);
      }
    }
  }
}
