//! Whole nodes whose machines lose power: the loop, its threads and its sockets as they run, a
//! client that writes meanwhile, and at some moment the disks of one, two or all three as a power
//! loss leaves them then (`disk`). No seed gives such a run again, so a failure keeps the disks.
use super::*;
use crate::disk::{Order, Recorder, cut, place};
use std::sync::atomic::AtomicU64;

const WRITERS: usize = 4;

/// Writer `w`'s batch `n`: of many sizes, so that segments end soon.
fn nth(w: usize, n: u64) -> Bytes {
    let l = log(&format!("s{}", w % 2), &format!("w{w}"), 1);
    big(&l, n, 20 + (n as usize * 7919 + w * 31) % 20_000)
}

/// Writes on from `from`, a batch at a time, till told to stop; `acked` is how many are
/// acknowledged.
fn write(at: Vec<std::net::SocketAddr>, w: usize, acked: &AtomicU64, stop: &AtomicBool) {
    let mut n = acked.load(Relaxed);
    let mut on = w;
    while !stop.load(Relaxed) {
        on += 1;
        // (a node that is down, or goes down: another)
        let Ok(s) = Tcp::connect(at[on % at.len()]) else {
            std::thread::sleep(Duration::from_millis(5));
            continue;
        };
        s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let mut to = To::plain(s);
        if to.hello("own", None, Some(PEER_PROTOCOL)).is_err() {
            continue;
        }
        while !stop.load(Relaxed) {
            let Ok(f) = to.ask(Kind::Append, &encode_append(1, &nth(w, n))) else {
                break;
            };
            match parse_frame_ack(&f).map(|a| a.status) {
                Ok(AckStatus::Ok | AckStatus::Duplicate) => {
                    n += 1;
                    acked.store(n, std::sync::atomic::Ordering::SeqCst);
                    // (with no retention the log has an end)
                    std::thread::sleep(Duration::from_millis(3));
                }
                _ => break,
            }
        }
    }
}

/// All that node `to` has of writer `w`: the number of its first batch there, and of the one after
/// its last. Each is the one that was written, and none between them lacks; if retention `takes`,
/// the oldest may go from one page to the next, and what is left begins later. `None`: the node says
/// that it cannot know, as the cell has not come together yet.
fn has(to: &mut To, w: usize, takes: bool) -> Option<(u64, u64)> {
    let l = log(&format!("s{}", w % 2), &format!("w{w}"), 1);
    let (mut first, mut next) = (None, 0);
    loop {
        let c = Control::FetchLog {
            log: l.clone(),
            from_seq: next,
            max_bytes: 1 << 20,
            times: false,
            end: None,
        };
        let f = to.control(&c).unwrap();
        if f.kind == Kind::Error && f.body.starts_with(b"a majority of the cell did not answer") {
            return None;
        }
        assert_eq!(f.kind, Kind::Batches, "{:?}", f.body);
        let got = unframed(f.body);
        if got.is_empty() {
            return Some((first.unwrap_or(next), next));
        }
        for (i, b) in got.into_iter().enumerate() {
            let n = Batch::parse(b.clone()).unwrap().id.first_seq;
            if takes && i == 0 && n > next {
                first = None;
            }
            assert!(first.is_none() || n == next, "writer {w}: {n}, not {next}");
            assert!(b == nth(w, n), "writer {w}: {n} is another");
            first.get_or_insert(n);
            next = n + 1;
        }
    }
}

/// `rounds` power losses of a cell, and what they came to: of how many nodes, and the segments
/// ended and copies taken meanwhile.
fn losses(seed: u64, rounds: usize, retention: Option<u64>) -> (usize, u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut cell = Cell::new(3, |c| {
        c.retention_bytes = retention;
        c.rpc_timeout_ms = 1000;
    });
    (0..3).for_each(|n| cell.stop(n));
    let mut disks: Vec<_> = (cell.cfgs.iter())
        .map(|c| Recorder::new(&c.data_dir))
        .collect();
    (0..3).for_each(|n| cell.start(n));
    let at: Vec<_> = cell.cfgs.iter().map(|c| c.listen_tcp.unwrap()).collect();
    let acked: [AtomicU64; WRITERS] = Default::default();
    let stop = AtomicBool::new(false);
    let mut ended = 0;
    std::thread::scope(|t| {
        // (a failure here ends the writers too)
        struct End<'a>(&'a AtomicBool);
        impl Drop for End<'_> {
            fn drop(&mut self) {
                self.0.store(true, Relaxed);
            }
        }
        let _end = End(&stop);
        for (w, a) in acked.iter().enumerate() {
            let (at, stop) = (at.clone(), &stop);
            t.spawn(move || write(at, w, a, stop));
        }
        for round in 0..rounds {
            let was: Vec<u64> = acked.iter().map(|a| a.load(Relaxed)).collect();
            until("the cell takes writes", || {
                (acked.iter().zip(&was)).all(|(a, w)| a.load(Relaxed) > *w)
            });
            std::thread::sleep(Duration::from_millis(rng.random_range(0..300)));
            let lost: Vec<usize> = match rng.random_range(0..3) {
                0 => vec![rng.random_range(0..3)],
                _ => vec![0, 1, 2],
            };
            ended += (lost.iter().map(|&n| cell.metric(n, "leader0_segments"))).sum::<u64>();
            // (what was acknowledged by now, and then the moment)
            let told: Vec<u64> = acked
                .iter()
                .map(|a| a.load(std::sync::atomic::Ordering::SeqCst))
                .collect();
            let all = cut(&lost.iter().map(|&n| &disks[n]).collect::<Vec<_>>());
            for &n in &lost {
                if let Some(d) = disks[n].differs() {
                    panic!("seed {seed} round {round}: the notes lack a call: {d}");
                }
                let _ = cell.up[n].take().unwrap().end();
            }
            let order = [Order::One, Order::Each, Order::Any][rng.random_range(0..3)];
            let more = [0.0, 0.5, 1.0][rng.random_range(0..3)];
            let left: Vec<_> = (all.iter())
                .map(|d| d.lost(order, more, &mut rng))
                .collect();
            for (&n, i) in lost.iter().zip(&left) {
                // (a thread of the node before may still write: not in this one's directory)
                let to = cell.dir.path().join(format!("n{n}-{round}"));
                place(i, &to);
                cell.cfgs[n].data_dir = to.clone();
                disks[n] = Recorder::new(&to);
                cell.start(n);
            }
            let what = format!("seed {seed} round {round}, {lost:?} lost, {order:?} {more}");
            for n in 0..3 {
                let ended = |u: &Up| u.at.as_ref().is_some_and(|t| t.is_finished());
                if cell.up[n].as_ref().is_some_and(ended) {
                    panic!("{what}: node {n}: {:?}", cell.up[n].take().unwrap().end());
                }
                let mut to = cell.to(n);
                for (w, told) in told.iter().enumerate() {
                    let mut got = (0, 0);
                    // (a node that was away has it once it hears of it)
                    let end = now() + Duration::from_secs(20);
                    while got.1 < *told && now() < end {
                        got = has(&mut to, w, retention.is_some()).unwrap_or(got);
                    }
                    let ok = got.1 >= *told && (retention.is_some() || got.0 == 0);
                    if !ok {
                        let kept = std::env::temp_dir().join(format!("cell-node-{seed}-{round}"));
                        for (&n, i) in lost.iter().zip(&left) {
                            place(i, &kept.join(format!("n{n}")));
                        }
                        panic!(
                            "{what}: node {n} has {got:?} of writer {w}, and {told} were acknowledged: {}",
                            kept.display()
                        );
                    }
                }
            }
        }
    });
    (rounds, ended)
}

/// Why: what is acknowledged is on a majority's disks, or it was not to be: with the loop, its
/// threads and the sockets as they really run, all three nodes may lose power at one moment, and
/// every batch that a client was told of is there after.
#[test]
fn what_clients_were_told_is_there_after_every_node_lost_power() {
    let var = |n: &str, or: u64| std::env::var(n).map_or(or, |s| s.parse().unwrap());
    let rounds = var("CELL_ROUNDS", 8) as usize;
    for seed in var("CELL_FROM", 0)..var("CELL_FROM", 0) + var("CELL_SEEDS", 2) {
        let got = losses(seed, rounds, (seed % 2 == 1).then_some(8 << 20));
        eprintln!("seed {seed}: {} power losses, {} segments", got.0, got.1);
    }
}
