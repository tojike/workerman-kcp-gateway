import { createCipheriv, createDecipheriv, pbkdf2Sync, randomBytes } from 'node:crypto';

export type CryptoMode = 'none' | 'aes-gcm' | 'aes-cfb' | 'xor';

const INITIAL_VECTOR = Buffer.from([
  167, 115, 79, 156, 18, 172, 27, 1, 164, 21, 242, 193, 252, 120, 230, 107,
]);
const SALT_XOR = 'sH3CIVoF#rWLtJo6';
const MAX_PACKET_SIZE = 1472;

// IEEE CRC32 lookup table
const CRC_TABLE = new Uint32Array(256);
for (let i = 0; i < 256; i++) {
  let c = i;
  for (let k = 0; k < 8; k++) {
    c = (c & 1) !== 0 ? (0xedb88320 ^ (c >>> 1)) : (c >>> 1);
  }
  CRC_TABLE[i] = c >>> 0;
}

export function crc32IEEE(buf: Buffer): number {
  let c = 0xffffffff;
  for (let i = 0; i < buf.length; i++) {
    c = CRC_TABLE[(c ^ buf[i]) & 0xff] ^ (c >>> 8);
  }
  return (c ^ 0xffffffff) >>> 0;
}

export function pbkdf2Key(pass: string, salt: string, iterations = 1024, keyLen = 32): Buffer {
  return pbkdf2Sync(pass, salt, iterations, keyLen, 'sha1');
}

export class KcpCrypto {
  public readonly mode: CryptoMode;
  private readonly key: Buffer;
  private readonly cipherName: string;
  private readonly xorTable: Buffer;

  constructor(mode: CryptoMode, key: Buffer = Buffer.alloc(0)) {
    this.mode = mode;
    this.key = key;
    this.cipherName = '';
    this.xorTable = Buffer.alloc(0);

    if (mode === 'aes-gcm' || mode === 'aes-cfb') {
      const bits = key.length * 8;
      if (bits !== 128 && bits !== 192 && bits !== 256) {
        throw new Error(`${mode} requires 16, 24, or 32 byte key, got ${key.length}`);
      }
      this.cipherName = mode === 'aes-gcm' ? `aes-${bits}-gcm` : `aes-${bits}-cfb`;
    } else if (mode === 'xor') {
      this.xorTable = pbkdf2Sync(key, SALT_XOR, 32, MAX_PACKET_SIZE, 'sha1');
    }
  }

  public getTotalOverhead(): number {
    if (this.mode === 'aes-gcm') return 12 + 16;
    if (this.mode === 'aes-cfb' || this.mode === 'xor') return 20;
    return 0;
  }

  public encrypt(plaintext: Buffer): Buffer {
    if (this.mode === 'none') return plaintext;

    if (this.mode === 'aes-gcm') {
      const iv = randomBytes(12);
      const cipher = createCipheriv(this.cipherName as 'aes-256-gcm', this.key, iv);
      const enc = Buffer.concat([cipher.update(plaintext), cipher.final()]);
      const tag = cipher.getAuthTag();
      return Buffer.concat([iv, enc, tag]);
    }

    const framed = Buffer.allocUnsafe(20 + plaintext.length);
    randomBytes(16).copy(framed, 0);
    framed.writeUInt32LE(crc32IEEE(plaintext), 16);
    plaintext.copy(framed, 20);

    if (this.mode === 'aes-cfb') {
      const cipher = createCipheriv(this.cipherName, this.key, INITIAL_VECTOR);
      return Buffer.concat([cipher.update(framed), cipher.final()]);
    }

    // xor
    const out = Buffer.allocUnsafe(framed.length);
    for (let i = 0; i < framed.length; i++) {
      out[i] = framed[i] ^ this.xorTable[i];
    }
    return out;
  }

  public decrypt(wire: Buffer): Buffer | null {
    if (this.mode === 'none') return wire;

    if (this.mode === 'aes-gcm') {
      if (wire.length < 28) return null;
      const iv = wire.subarray(0, 12);
      const tag = wire.subarray(wire.length - 16);
      const ct = wire.subarray(12, wire.length - 16);
      try {
        const decipher = createDecipheriv(this.cipherName as 'aes-256-gcm', this.key, iv);
        decipher.setAuthTag(tag);
        return Buffer.concat([decipher.update(ct), decipher.final()]);
      } catch {
        return null;
      }
    }

    if (wire.length < 20) return null;
    let framed: Buffer;
    if (this.mode === 'aes-cfb') {
      const decipher = createDecipheriv(this.cipherName, this.key, INITIAL_VECTOR);
      framed = Buffer.concat([decipher.update(wire), decipher.final()]);
    } else {
      if (wire.length > this.xorTable.length) return null;
      framed = Buffer.allocUnsafe(wire.length);
      for (let i = 0; i < wire.length; i++) {
        framed[i] = wire[i] ^ this.xorTable[i];
      }
    }

    const expectedCrc = framed.readUInt32LE(16);
    const plaintext = framed.subarray(20);
    if (crc32IEEE(plaintext) !== expectedCrc) return null;
    return plaintext;
  }
}
