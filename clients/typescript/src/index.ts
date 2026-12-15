// Leader0's native protocol, in TypeScript: a client of every node of one cluster over TCP or
// TLS, the wire format the Rust, Go and C clients speak (no HTTP door, no native addon).
export { Client } from "./client.ts";
export type { AppendOptions, BatchIn, ClientOptions } from "./client.ts";
export { Producer, MAX_BATCH_EVENTS, MAX_IN_FLIGHT, MAX_IN_FLIGHT_BYTES, MAX_PRODUCER_BYTES } from "./producer.ts";
export type { ProducerOptions } from "./producer.ts";
export { Consumer, Start } from "./consumer.ts";
export { Follow, Tail } from "./feeds.ts";
export type { Changed, FollowItem } from "./feeds.ts";
export { Owner, OWNER_WRITER } from "./owner.ts";
export type { OwnedEvent } from "./owner.ts";
export { Cursor } from "./cursor.ts";
export type { CursorEntry } from "./cursor.ts";
export { Codec, MAX_BATCH_BYTES, MAX_EVENTS, MAX_NAME, PEER_PROTOCOL, decodeBatch, encodeBatch } from "./wire.ts";
export type { Batch, Entry, Event, EventIn } from "./wire.ts";
export { dedupKey, xxh3_128, xxh3_64 } from "./xxh3.ts";
export { hasZstd } from "./zstd.ts";
export * from "./errors.ts";
