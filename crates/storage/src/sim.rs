//! The simulation's disk takes time (the `sim` feature, never shipped): how long a node's next
//! step on its disk takes, drawn from the seed, so that other requests' steps land inside it.
use std::cell::Cell;
use std::time::Duration;

thread_local! {
    /// The generator's state (splitmix64), and the longest wait in ms.
    static DISK: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
}

/// Every node simulated on this thread has a disk that takes up to `max_ms` a step, by `seed`;
/// 0: none at all, as before any call.
pub fn slow_disk(seed: u64, max_ms: u64) {
    DISK.set((seed, max_ms));
}

/// The wait of the next step, in the simulation's time: none half the time.
pub async fn wait() {
    let (state, max) = DISK.get();
    if max == 0 {
        return;
    }
    let state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    DISK.set((state, max));
    let mut z = state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    if z & 1 == 0 {
        tokio::time::sleep(Duration::from_millis(1 + (z >> 1) % max)).await;
    }
}
