//! A node's feed of one stream against `cell_feed`'s reference (crates/models/src/cell_feed.rs),
//! by the model's steps: groups applied, a subscribe from a cursor (perhaps ahead of the table) or
//! from now on, a client whose fill is queued or not at each turn, and batches that do not read
//! (no tail cache). What the client is sent of each log is what it lacks, once each, in order
//! (`NoDup`, `NoGap`), and in the end all that is applied (`Whole`).

use super::*;

const B: u64 = 3;

/// The logs in the model's order: `w` in epochs 1 and 2, then `v`.
fn logs() -> [LogId; 3] {
    [log("s", "w", 1), log("s", "w", 2), log("s", "v", 1)]
}

fn applied(n: &Node) -> [u64; 3] {
    let mut at = [0; 3];
    let Some(row) = n.core.table.find("s") else {
        return at;
    };
    for l in n.core.table.streams[row as usize].logs.iter() {
        let i = logs()
            .iter()
            .position(|x| *x.writer == *l.writer && x.epoch == l.epoch)
            .unwrap();
        at[i] = l.next;
    }
    at
}

/// The batches in the order they are appended, by log (`cell_feed`'s `open`).
fn plan(rng: &mut StdRng) -> Vec<usize> {
    let (mut next, mut out) = ([0u64; 3], vec![]);
    loop {
        let open: Vec<usize> = (0..3)
            .filter(|&l| next[l] < B && !(l == 0 && next[1] > 0))
            .collect();
        if open.is_empty() || rng.random_bool(0.1) {
            return out;
        }
        let l = open[rng.random_range(0..open.len())];
        out.push(l);
        next[l] += 1;
    }
}

fn run(seed: u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let cache = rng.random_bool(0.5);
    let (_dir, mut n, to, t) = lone(|c| {
        if !cache {
            c.tail_cache_bytes = 0;
        }
    });
    let (tx, rx) = std::sync::mpsc::channel::<Frame>();
    let reader = std::thread::spawn(move || {
        let mut to = to;
        while let Ok(f) = to.frame() {
            if tx.send(f).is_err() {
                break;
            }
        }
    });
    let plan = plan(&mut rng);
    let before = rng.random_range(0..=plan.len());
    let mut id = 100;
    let mut next = [0u64; 3];
    let mut append = |n: &mut Node, of: &[usize], next: &mut [u64; 3], rng: &mut StdRng| {
        let b: Vec<_> = of
            .iter()
            .map(|&l| {
                next[l] += 1;
                encode_append(1, &batch(&logs()[l], next[l] - 1, 1, 0))
            })
            .collect();
        id += 1;
        n.frame(t, Frame::new(Kind::AppendMany, id, encode_append_many(&b)));
        let want = *next;
        until("the group is applied", || {
            let full = rng.random_bool(0.4);
            let big = FEED_OUT + 1;
            if full {
                n.conns.get_mut(&t).unwrap().wire.queued += big;
            }
            n.turn().unwrap();
            if full {
                n.conns.get_mut(&t).unwrap().wire.queued -= big;
            }
            applied(n) == want
        });
    };
    if before > 0 {
        append(&mut n, &plan[..before], &mut next, &mut rng);
    }
    // Subscribe: from a cursor, each log's number perhaps past this table's, or from now on
    let sub = 7;
    let mut has: [u64; 3] = std::array::from_fn(|_| rng.random_range(0..=B));
    if rng.random_bool(0.7) {
        let cursor = (logs().iter().zip(has))
            .filter(|(_, n)| *n > 0)
            .map(|(l, n)| (l.writer.to_string(), l.epoch, n))
            .collect();
        let s = Subscribe {
            stream: "s".into(),
            cursor,
        };
        n.frame(
            t,
            Frame::new(Kind::Subscribe, sub, serde_json::to_vec(&s).unwrap().into()),
        );
    } else {
        has = next;
        n.frame(
            t,
            Frame::new(Kind::SubscribeMany, sub, br#"{"add":["s"]}"#[..].into()),
        );
    }
    n.turn().unwrap();
    let mut rest = &plan[before..];
    while !rest.is_empty() {
        let k = rng.random_range(1..=rest.len().min(3));
        append(&mut n, &rest[..k], &mut next, &mut rng);
        rest = &rest[k..];
    }
    let want: [u64; 3] = std::array::from_fn(|l| has[l].max(next[l]));
    let take = |n: &mut Node, has: &mut [u64; 3]| {
        n.turn().unwrap();
        while let Ok(f) = rx.try_recv() {
            assert!(f.kind != Kind::Error, "seed {seed}: {:?}", f.body);
            if f.req_id != sub || f.kind != Kind::Push || f.body.is_empty() {
                continue;
            }
            let b = Batch::parse(f.body).unwrap();
            let l = logs().iter().position(|l| *l == b.id.log).unwrap();
            let seq = b.id.first_seq;
            assert!(seq >= has[l], "seed {seed}: NoDup: {l} {seq} {has:?}");
            assert!(seq == has[l], "seed {seed}: NoGap: {l} {seq} {has:?}");
            has[l] += 1;
        }
    };
    until("the client has all that is applied", || {
        take(&mut n, &mut has);
        has == want
    });
    // (and nothing more comes: a batch sent twice after the last one would be missed)
    for _ in 0..20 {
        take(&mut n, &mut has);
        std::thread::sleep(Duration::from_millis(1));
    }
    drop(n);
    reader.join().unwrap();
}

/// Why: a feed's client is sent what it lacks of each log, once, in its order, and all of it,
/// however the node's groups, the client's reading and the tail cache fall (`cell_feed`).
#[test]
fn a_feed_sends_what_its_client_lacks_once_and_in_order() {
    for seed in 0..48 {
        run(seed);
    }
}
