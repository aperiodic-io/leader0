// Leader0's native protocol, in TypeScript: a client of every node of one cluster over TCP or
// TLS, the wire format the Rust, Go and C clients speak (no HTTP door, no native addon).
export { Codec, MAX_BATCH_BYTES, MAX_EVENTS, MAX_NAME, PEER_PROTOCOL, decodeBatch, encodeBatch } from "./wire.ts";
export type { Batch, Entry, Event, EventIn } from "./wire.ts";
export { Cursor } from "./cursor.ts";
export type { CursorEntry } from "./cursor.ts";
export { dedupKey, xxh3_128, xxh3_64 } from "./xxh3.ts";
export { hasZstd } from "./zstd.ts";
export * from "./errors.ts";
