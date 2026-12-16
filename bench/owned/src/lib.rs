#![allow(
    clippy::disallowed_methods,
    reason = "measure real elapsed time outside the simulator"
)]
pub fn rss() -> usize {
    std::fs::read_to_string("/proc/self/smaps_rollup")
        .unwrap()
        .lines()
        .find(|s| s.starts_with("Rss:"))
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<usize>()
        .unwrap()
        * 1024
}
pub fn measure<T>(kind: &str, n: usize, make: impl Fn(usize) -> T) {
    let before = rss();
    let start = std::time::Instant::now();
    let items: Vec<_> = (0..n).map(make).collect();
    let ns = start.elapsed().as_nanos();
    let delta = rss() - before;
    std::hint::black_box(&items);
    println!("{kind},{n},{delta},{ns}");
}
