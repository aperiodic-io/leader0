//! The segment log on the simulated disk (the `sim` feature, turmoil's `unstable-fs`), crashed
//! or killed at random and opened again, over many seeds: what an append acknowledged is still there, in
//! its order, and past it at most a prefix of the one group whose sync failed (written, not
//! synced: lost or torn at the crash, at single bytes, 512-byte sectors or 4 KiB pages, by the
//! seed); what an open served survives the
//! next crash. The deterministic simulation's disk
//! (spec/README.md, "Deterministic simulation") on the log alone, where a failure is small.
//!
//! `cargo test -p leader0-storage --features sim --test sim_disk` (`LEADER0_SIM_SEEDS=<n>`, 64 by
//! default; `LEADER0_SIM_SEED=<s>` replays seed `s` alone).
mod model_crash {
    use leader0_storage::record::Meta;
    use leader0_storage::{Config, Log};
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use std::path::Path;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// What the host was told, and what it wrote unacknowledged: the payloads, in LSN order.
    #[derive(Default)]
    struct Told {
        acked: Vec<Vec<u8>>,
        /// The group whose sync failed (its records), if the last start had one.
        unsure: Vec<Vec<u8>>,
        /// A violation the host found at an open.
        failed: Option<String>,
        opens: u32,
        /// Opens that kept part of a group whose sync failed (it tore between its records),
        /// and opens that kept none of one.
        torn: u32,
        lost: u32,
    }

    /// One start of the host: opens the log, checks it against `told`, then appends groups
    /// until the sync the seed fails, or a number of them the seed says.
    fn start(told: &Mutex<Told>, rng: &mut StdRng, dir: &Path) -> Result<(), String> {
        let mut cfg = Config::new(dir);
        cfg.segment_size = 64 << 10;
        cfg.tail_cache_bytes = 0;
        if rng.random_bool(0.7) {
            cfg.failpoints.fail_data_sync_after = Some(rng.random_range(1..40));
        }
        let mut log = Log::open(cfg).map_err(|e| format!("open: {e}"))?;
        let mut t = told.lock().unwrap();
        t.opens += 1;
        let (first, next) = (log.first_lsn(), log.next_lsn());
        let mut have = vec![];
        for lsn in first..next {
            let r = log
                .reader()
                .read(lsn)
                .map_err(|e| format!("read {lsn}: {e}"))?;
            have.push(
                r.ok_or(format!("{lsn} below the end is missing"))?
                    .payload
                    .to_vec(),
            );
        }
        let n = t.acked.len();
        if have.len() < n || have[..n] != t.acked[..] {
            return Err(format!(
                "acknowledged {n} records, the open has {}",
                have.len()
            ));
        }
        // past them only a prefix of the group that was not acknowledged: each record is its
        // own (a batch, to the node), and recovery keeps a torn tail's valid prefix
        let extra = &have[n..];
        if !t.unsure.starts_with(extra) {
            return Err(format!(
                "{} records past the acknowledged ones",
                extra.len()
            ));
        }
        t.torn += u32::from(!extra.is_empty() && extra.len() < t.unsure.len());
        t.lost += u32::from(extra.is_empty() && !t.unsure.is_empty());
        // (what an open serves must survive the next crash as an acknowledged record would)
        t.acked = have;
        t.unsure.clear();
        drop(t);
        // (none at times: a host killed again before it syncs anything, as a node under write
        // caching is before its deferred flush)
        for _ in 0..rng.random_range(0..30) {
            let k = rng.random_range(1..4);
            let group: Vec<Vec<u8>> = (0..k)
                .map(|_| vec![rng.random::<u8>(); rng.random_range(1..3_000)])
                .collect();
            let metas: Vec<(Meta, &[u8])> = (group.iter())
                .map(|p| (Meta::default(), p.as_slice()))
                .collect();
            let mut t = told.lock().unwrap();
            match log.append(&metas) {
                Ok(_) => t.acked.extend(group),
                Err(_) => {
                    t.unsure = group;
                    return Ok(()); // (fenced: the host exits, and the driver crashes it)
                }
            }
        }
        Ok(())
    }

    fn run(seed: u64) -> Result<(u32, u32, u32), String> {
        let mut b = turmoil::Builder::new();
        b.rng_seed(seed)
            .simulation_duration(Duration::from_secs(3_600));
        // (what of an unsynced write survives a crash: a prefix of it, cut at any byte, at a
        // sector or at a page, the writes independently)
        b.fs().block_size([1, 512, 4096][(seed % 3) as usize]);
        let mut sim = b.build();
        let told: Arc<Mutex<Told>> = Arc::default();
        let rng = Arc::new(Mutex::new(StdRng::seed_from_u64(seed)));
        // (the log's files are on the host's simulated disk, its `LOCK` on the kernel's: a
        // directory the test may create)
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("log");
        let (t, r) = (told.clone(), rng.clone());
        sim.host("h", move || {
            let (t, r, dir) = (t.clone(), r.clone(), dir.clone());
            async move {
                if let Err(e) = start(&t, &mut r.lock().unwrap(), &dir) {
                    t.lock().unwrap().failed = Some(e);
                }
                Ok(())
            }
        });
        let mut faults = StdRng::seed_from_u64(seed ^ 0x0063_7261_7368);
        for _ in 0..20 {
            for _ in 0..faults.random_range(1..5) {
                sim.step().map_err(|e| e.to_string())?;
            }
            // a power loss (the unsynced writes lost or torn), or a kill of the process alone
            // (they stay in the page cache, where the next open reads them, and a later power
            // loss can still drop them: the Jepsen run of 2026-12-11, `MC_kill_noopensync`)
            if faults.random_bool(0.5) {
                sim.crash("h");
            }
            sim.bounce("h");
            sim.step().map_err(|e| e.to_string())?;
            if let Some(e) = told.lock().unwrap().failed.take() {
                return Err(e);
            }
        }
        let t = told.lock().unwrap();
        Ok((t.opens, t.torn, t.lost))
    }

    /// Why: an acknowledged append must survive any crash; recovery must keep nothing the log
    /// did not acknowledge but whole records of the group it was syncing, whatever of it the
    /// crash tore, and what it serves must not be lost at the next crash.
    #[test]
    fn what_the_log_acknowledged_survives_its_crashes_and_nothing_torn_is_read() {
        let n = std::env::var("LEADER0_SIM_SEEDS").map_or(64, |n| n.parse().expect("a number"));
        let seeds = match std::env::var("LEADER0_SIM_SEED") {
            Ok(s) => s
                .parse()
                .map(|s| s..s + 1)
                .expect("LEADER0_SIM_SEED is a number"),
            Err(_) => 0..n,
        };
        let (mut torn, mut lost) = (0, 0);
        for seed in seeds.clone() {
            match run(seed) {
                Ok((opens, t, l)) => {
                    assert!(opens > 1, "seed {seed}: no restart");
                    (torn, lost) = (torn + t, lost + l);
                }
                Err(e) => panic!("seed {seed} (replay: LEADER0_SIM_SEED={seed}): {e}"),
            }
        }
        // (the faults reached what they are for, over a sweep)
        let sweep = seeds.end - seeds.start >= 64;
        assert!(
            !sweep || (torn > 0 && lost > 0),
            "{seeds:?}: {torn} torn groups, {lost} lost"
        );
    }
}

/// The open of a log whose manifest is full, and the power lost at it (`FullRoll`,
/// crates/models/src/storage.rs).
mod model_full {
    use leader0_storage::record::{FORMAT, Meta};
    use leader0_storage::{Config, Log};
    use std::path::Path;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use turmoil::fs::shim::std::fs;

    /// The segments a manifest has room for, a record each here.
    const FULL: u64 = 1_336;

    fn open(dir: &Path) -> Result<Log, String> {
        let mut cfg = Config::new(dir);
        (cfg.segment_size, cfg.tail_cache_bytes) = (8 << 10, 0);
        cfg.fallocate_spares = true;
        Log::open(cfg).map_err(|e| format!("open: {e}"))
    }

    /// Start `n` of the host.
    fn start(n: u32, dir: &Path) -> Result<(), String> {
        let mut log = open(dir)?;
        let next = log.next_lsn();
        let mut append = |len: usize| log.append(&[(Meta::default(), &vec![7u8; len][..])]);
        match n {
            0 => {
                while append(3_000).is_ok() {}
                drop(log);
                // (what a roll of the release before left: the successor durable, the manifest
                // without it)
                let mut b = b"PCSG".to_vec();
                b.extend_from_slice(&(FORMAT as u32).to_le_bytes());
                for v in [FULL + 1, FULL + 1, FULL] {
                    b.extend_from_slice(&v.to_le_bytes());
                }
                b.extend_from_slice(&crc32c::crc32c(&b).to_le_bytes());
                b.resize(8 << 10, 0);
                let path = dir.join(format!("seg-{:016}.log", FULL + 1));
                fs::write(&path, b).unwrap();
                fs::File::open(&path).unwrap().sync_all().unwrap();
                fs::sync_dir(dir).unwrap();
            }
            // the open takes the successor away, and the log's end moves on
            1 if next == FULL => drop(append(300).map_err(|e| format!("append: {e}"))?),
            2.. if next == FULL + 1 => {}
            _ => return Err(format!("start {n}: the log ends at {next}")),
        }
        Ok(())
    }

    /// Why: a successor a full log's open takes away names, in its header, the LSN the log ended
    /// at then. Were the removal lost at a power loss, after an append that the open let in was
    /// acknowledged, the next open would find a successor that does not continue the log and
    /// refuse to start for good: the removal is durable before the log takes an append.
    #[test]
    fn a_full_log_opens_after_a_power_loss_at_the_open_that_took_its_successor_away() {
        let mut b = turmoil::Builder::new();
        b.rng_seed(1)
            .simulation_duration(Duration::from_secs(3_600));
        let mut sim = b.build();
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("log");
        let at: Arc<Mutex<(u32, Option<String>)>> = Arc::default();
        let a = at.clone();
        sim.host("h", move || {
            let (a, dir) = (a.clone(), dir.clone());
            async move {
                let mut a = a.lock().unwrap();
                a.1 = start(a.0, &dir).err();
                a.0 += 1;
                Ok(())
            }
        });
        for n in 1..4 {
            sim.step().unwrap();
            assert_eq!(*at.lock().unwrap(), (n, None));
            sim.crash("h");
            sim.bounce("h");
        }
    }
}
