//! Where the tests' nodes listen: handed out here, so that no two tests have a port in common.

use std::fs::File;
use std::net::TcpListener;

const UNIT: u16 = 100;

/// The first of `units` × 100 ports in a row, this process's till it ends: of no other test, in this
/// run or one beside it, and free. A port that the OS picks (port 0) will not do: a cell's nodes
/// have ports in a row, which its files name before any node is up. All are below the ports that
/// the OS gives to who connects.
pub fn ports(units: u16) -> u16 {
    let dir = std::path::Path::new("/tmp/leader0-test-ports");
    std::fs::create_dir_all(dir).unwrap();
    let take = |first: u16| -> Option<Vec<File>> {
        let held = (0..units).map(|i| {
            let f = File::create(dir.join((first + i * UNIT).to_string()));
            let f = f.expect("a lock file of this user's in /tmp/leader0-test-ports");
            f.try_lock().ok().map(|()| f)
        });
        let held = held.collect::<Option<Vec<_>>>()?;
        let mut all = first..first + units * UNIT;
        all.all(|p| TcpListener::bind(("127.0.0.1", p)).is_ok())
            .then_some(held)
    };
    for first in (10_000..32_000 - units * UNIT).step_by(UNIT.into()) {
        if let Some(held) = take(first) {
            // (the lock goes with the process)
            held.into_iter().for_each(std::mem::forget);
            return first;
        }
    }
    panic!("no free ports");
}
