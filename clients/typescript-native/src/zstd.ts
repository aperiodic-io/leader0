// zstd blocks (PCZ3, PCZ5) by the runtime's own zlib (node:zlib's zstd: Node 22.15 and later,
// Bun), no native addon of this package's. Where the runtime has none, a zstd batch is
// UnsupportedError and a producer writes PCB3, as the C client built without libzstd.

import * as zlib from "node:zlib";

import { UnsupportedError } from "./errors.ts";

type Zstd = {
  zstdCompressSync(b: Uint8Array, o?: object): Uint8Array;
  zstdDecompressSync(b: Uint8Array, o?: object): Uint8Array;
  constants: Record<string, number>;
};
const z = zlib as unknown as Partial<Zstd>;

/** Whether this runtime reads and writes zstd batches. */
export const hasZstd: boolean = typeof z.zstdCompressSync === "function" && typeof z.zstdDecompressSync === "function";

function need(): Zstd {
  if (!hasZstd) throw new UnsupportedError("leader0: this runtime's zlib has no zstd (Node 22.15+ or Bun)");
  return z as Zstd;
}

/** One zstd frame of raw at level 3, the frame saying its length (what the nodes take). */
export function zstdEncode(raw: Uint8Array): Uint8Array {
  const zs = need();
  const c = zs.constants;
  return zs.zstdCompressSync(raw, {
    pledgedSrcSize: raw.length,
    params: { [c.ZSTD_c_compressionLevel]: 3, [c.ZSTD_c_contentSizeFlag]: 1, [c.ZSTD_c_checksumFlag]: 0 },
  });
}

/**
 * Whether b is one standard zstd frame that says it holds rawLen bytes, and nothing else, as the
 * nodes and the other SDKs take (leader0's proto.rs, BatchCodec::decompress; Go's oneZstdFrame):
 * no skippable or legacy frame, no second frame, no frame without its length.
 */
export function oneZstdFrame(b: Uint8Array, rawLen: number): boolean {
  if (b.length < 5 || b[0] !== 0x28 || b[1] !== 0xb5 || b[2] !== 0x2f || b[3] !== 0xfd) return false;
  const fhd = b[4];
  const fcsFlag = fhd >> 6;
  const single = (fhd >> 5) & 1;
  if (fhd & 0x08) return false; // reserved
  const checksum = (fhd >> 2) & 1;
  const didSize = [0, 1, 2, 4][fhd & 3];
  const fcsSize = fcsFlag === 0 ? single : [0, 2, 4, 8][fcsFlag];
  if (fcsSize === 0) return false; // no length said
  let at = 5 + (single ? 0 : 1) + didSize;
  if (at + fcsSize > b.length) return false;
  let fcs = 0n;
  for (let k = fcsSize - 1; k >= 0; k--) fcs = (fcs << 8n) | BigInt(b[at + k]);
  if (fcsSize === 2) fcs += 256n;
  if (fcs !== BigInt(rawLen)) return false;
  at += fcsSize;
  for (;;) {
    if (at + 3 > b.length) return false;
    const bh = b[at] | (b[at + 1] << 8) | (b[at + 2] << 16);
    const type = (bh >> 1) & 3;
    if (type === 3) return false; // reserved
    at += 3 + (type === 1 ? 1 : bh >>> 3);
    if (bh & 1) break;
  }
  if (checksum) at += 4;
  return at === b.length;
}

/** The rawLen bytes one zstd frame holds, or null (not one frame of its length, or damaged). */
export function zstdDecode(block: Uint8Array, rawLen: number): Uint8Array | null {
  const zs = need();
  if (!oneZstdFrame(block, rawLen)) return null;
  try {
    const out = zs.zstdDecompressSync(block, { maxOutputLength: Math.max(rawLen, 1) });
    return out.length === rawLen ? new Uint8Array(out.buffer, out.byteOffset, out.length) : null;
  } catch {
    return null;
  }
}
