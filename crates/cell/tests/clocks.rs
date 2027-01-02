//! What a leader keeps by age, by what its peers' clocks say (`Clock` in
//! crates/models/src/cell_log.rs): the engine and its clocks, with no network.
use leader0_cell::clock::Clocks;
use leader0_cell::core::{Config, Core, Out, form_alone};
use leader0_cell::table::LOGS_MAX;
use leader0_cell::{op::Kind, seg};
use leader0_wire::proto::{Batch, LogId};
use std::path::Path;

/// The true time at first, and how long the cell keeps what it has.
const T: u64 = 1_700_000_000_000;
const HOUR: u64 = 3_600_000;

struct Leader<'a>(Core<u64>, &'a Path, u64);

impl Leader<'_> {
    fn new(dir: &Path) -> Leader<'_> {
        let log = leader0_storage::Config {
            segment_size: 256 << 10,
            spares: 0,
            ..leader0_storage::Config::new(dir.join(leader0_cell::core::LOG))
        };
        let cfg = Config {
            remotes: Default::default(),
            node: 0,
            nodes: vec![0],
            log,
            dir: dir.into(),
            segment: (4, 1 << 30),
            retention_bytes: None,
            archive: None,
            shares: Default::default(),
            retention_ms: Some(HOUR),
            retention_interval_ms: 0,
            waits_ms: 1000,
            dedup: None,
            keeps: [("s".to_string(), Some((1 << 40, Some(HOUR))))].into(),
            max_writer_logs_per_stream: LOGS_MAX as u64,
        };
        Leader(Core::open(cfg, 5 << 32).unwrap(), dir, 0)
    }

    /// Ten batches are written, at a time between `low` and `high`: where its log begins then.
    fn write(&mut self, (low, high): (u64, u64)) -> u64 {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for _ in 0..10 {
            let b = Batch::encode(&log, self.2, &[(1, &[7u8; 60_000][..])]).unwrap();
            // (by the clock that `expire` goes by, as `Node` asks: a round leaves out what is late by it)
            let mono = self.0.mono;
            self.0.submit(Kind::Append, vec![], b, self.2, mono);
            self.2 += 1;
            for _ in 0..60 {
                self.0.tick(low);
                let mut o = Out::default();
                if self.0.begin(high, &mut o).unwrap() {
                    self.0.sync(&mut o).unwrap();
                }
                if let Some(h) = o.seal.take() {
                    let i = seg::seal(self.1, (&self.0.wal.store, &self.0.segs), &h, &|_| true)
                        .unwrap();
                    self.0.sealed(h, Ok(i)).unwrap();
                }
            }
        }
        self.0.table.left.oldest
    }
}

/// Why: a machine's clock may be years ahead till NTP sets it, and be all that a leader has heard
/// of. What it stamps by it then may be kept too long; nothing written after may be for that, in the
/// log or by its class's own age.
#[test]
fn one_time_years_ahead_does_not_end_retention() {
    let dir = tempfile::tempdir().unwrap();
    let (mut l, mut c) = (Leader::new(dir.path()), Clocks::default());
    c.heard(1, T + 100_000 * HOUR, 0);
    l.write(c.now(3, T, 0));
    // then all are heard, and all are right
    (1..3).for_each(|n| c.heard(n, T, 0));
    l.write(c.now(3, T, 0));
    l.write(c.now(3, T, 0));
    let end = l.0.applied;
    (1..3).for_each(|n| c.heard(n, T + 2 * HOUR, 2 * HOUR));
    let oldest = l.write(c.now(3, T + 2 * HOUR, 2 * HOUR));
    assert!(
        oldest > end - 10,
        "two hours on, {oldest} is there of {end}"
    );
    let t = &l.0.table;
    let sees = t.sees(t.get("s").unwrap());
    let at = |idx, accept_ms| leader0_cell::table::Born {
        idx,
        accept_ms,
        ..Default::default()
    };
    assert!(!sees.has(at(end, T)), "of two hours ago");
    assert!(!sees.has(at(2, T + 100_000 * HOUR)), "of the clock ahead");
    assert!(sees.has(at(t.left.oldest, t.left.ms)));
}

/// Why: an operator makes the cell again from the one disk left, and nothing on it is older for that. The
/// entry that says so has no clock's time, which is no sign that every clock before it was wrong.
#[test]
fn a_cell_made_again_from_one_disk_keeps_what_is_not_past_its_age() {
    let dir = tempfile::tempdir().unwrap();
    let mut l = Leader::new(dir.path());
    l.write((T, T));
    let (end, seq, cfg) = (l.0.applied, l.2, l.0.cfg.clone());
    drop(l);
    form_alone(&cfg, 7, 0).unwrap();
    let mut l = Leader(Core::open(cfg, 6 << 32).unwrap(), dir.path(), seq);
    let sees = |l: &Leader, idx, accept_ms| {
        let t = &l.0.table;
        t.sees(t.get("s").unwrap()).has(leader0_cell::table::Born {
            idx,
            accept_ms,
            ..Default::default()
        })
    };
    // ten minutes on, and what is past its age is let go of again
    let now = T + HOUR / 6;
    l.write((now, now));
    assert!(sees(&l, end, T), "of ten minutes ago");
    let now = T + 2 * HOUR;
    l.write((now, now));
    assert!(!sees(&l, end, T), "of two hours ago");
}
