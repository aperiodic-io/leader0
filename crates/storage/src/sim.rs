//! What the simulation's build (`sim`, never shipped) has of a node's disk besides its files
//! (turmoil's `unstable-fs`): the time a step on it takes, by the seed, so that other
//! requests' steps land inside it, and its power, off while a simulated host crashes.
use std::cell::Cell;
use std::time::Duration;

/// The simulated host's files.
pub use turmoil::fs::shim::std::fs;

thread_local! {
    /// The generator's state (splitmix64), and the longest wait in ms.
    static DISK: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
    static OFF: Cell<bool> = const { Cell::new(false) };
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

/// `f`, a host's crash or restart (turmoil's `crash`, `bounce`), with its power off: what is
/// dropped there writes nothing, as in a process that ended where it stood.
pub fn power_off<T>(f: impl FnOnce() -> T) -> T {
    OFF.set(true);
    let r = f();
    OFF.set(false);
    r
}

/// Refused with the power off, and once the simulation is over.
pub fn powered() -> std::io::Result<()> {
    match !OFF.get() && turmoil::in_simulation() {
        true => Ok(()),
        false => Err(std::io::Error::other("the simulated host's power is off")),
    }
}
