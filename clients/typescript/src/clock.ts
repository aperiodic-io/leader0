// A producer's or an owner's epoch: the wall clock in nanoseconds, above every one this process
// took before, whatever the clock read (the Rust SDK's epoch_nanos, Go's epochNow): two taken at
// once, or on a clock that read the same twice or went back, are never the same.

let last = 0n;

export function epochNow(): bigint {
  const now = BigInt(Math.floor((performance.timeOrigin + performance.now()) * 1000)) * 1000n;
  last = now > last ? now : last + 1n;
  return last;
}

const MAX = 0xffffffffffffffffn;
const up = (x: bigint): bigint => (x < MAX ? x + 1n : MAX);

/**
 * A producer's epoch after a refusal (the Rust SDK's next_epoch): above its own (`old`), and
 * above `newest`, the newest epoch of its writer a node fences below (0: none known), whatever
 * the clock (`now`) reads; u64's top at most (the CursorBound model, NewestPlusOne; R18).
 */
export function nextEpoch(now: bigint, old: bigint, newest: bigint): bigint {
  const e = now > up(old) ? now : up(old);
  return e > up(newest) ? e : up(newest);
}
