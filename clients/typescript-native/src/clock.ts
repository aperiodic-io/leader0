// A producer's or an owner's epoch: the wall clock in nanoseconds, above every one this process
// took before, whatever the clock read (the Rust SDK's epoch_nanos, Go's epochNow): two taken at
// once, or on a clock that read the same twice or went back, are never the same.

let last = 0n;

export function epochNow(): bigint {
  const now = BigInt(Math.floor((performance.timeOrigin + performance.now()) * 1000)) * 1000n;
  last = now > last ? now : last + 1n;
  return last;
}
