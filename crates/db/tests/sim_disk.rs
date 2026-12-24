//! The store on the simulated disk (the `sim` feature, turmoil's `unstable-fs`), crashed or killed
//! at random and opened again, over many seeds, as leader0-storage's `sim_disk` does the segment
//! log: what a commit was answered for is still there, whichever of the store's syncs failed
//! before the crash, and past it at most the one commit that was not, all of its rows or none.
//!
//! `cargo test -p leader0-db --features sim --test sim_disk` (`LEADER0_SIM_SEEDS=<n>`, 64 by
//! default; `LEADER0_SIM_SEED=<s>` replays seed `s` alone).
mod model_crash {
    use leader0_db::{Db, Options};
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use std::collections::BTreeMap;
    use std::ops::Bound::Unbounded;
    use std::path::Path;
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use turmoil::fs::shim::std::fs;

    type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

    /// What the host was told, and what it asked for unanswered.
    #[derive(Default)]
    struct Told {
        acked: Rows,
        /// What the store holds with the commit that failed, if the last start had one.
        unsure: Option<Rows>,
        /// A violation the host found at an open.
        failed: Option<String>,
        opens: u32,
        /// Opens that kept a commit that failed, and opens that did not.
        kept: u32,
        lost: u32,
        /// Opens that a failed sync ended.
        ended: u32,
    }

    /// One start of the host: opens the store, checks it against `told`, then commits until the
    /// sync the seed fails, or a number of times the seed says.
    fn start(told: &Mutex<Told>, rng: &mut StdRng, dir: &Path) -> Result<(), String> {
        let opts = Options {
            mem: 3 << 10,
            log: 4 << 10,
            // (a merge has many, and logs are written out beside it)
            chunk: 256,
            rate: u64::MAX,
            ..Options::default()
        };
        // (the store makes its own directory alone)
        let parent = dir.parent().unwrap();
        fs::create_dir_all(parent).unwrap();
        fs::sync_dir(parent.parent().unwrap()).unwrap();
        let mut t = told.lock().unwrap();
        // (at times one of the open's own)
        let faulty = rng.random_bool(0.7);
        if faulty {
            opts.syncs.0.store(rng.random_range(0..60), SeqCst);
        }
        let db = match Db::open(dir, opts.clone()) {
            Ok(db) => db,
            // (EIO, and nothing the crash did)
            Err(e) if faulty && e.raw_os_error() == Some(5) => {
                t.ended += 1;
                return Ok(());
            }
            Err(e) => return Err(format!("open: {e}")),
        };
        t.opens += 1;
        let mut have = Rows::new();
        let all = (Unbounded, Unbounded);
        let read = db.snapshot().scan(0, all, false, |k, v| {
            have.insert(k.to_vec(), v.to_vec());
            Ok(true)
        });
        read.map_err(|e| format!("read: {e}"))?;
        let unsure = t.unsure.take();
        match unsure {
            Some(unsure) if have == unsure => t.kept += 1,
            _ if have != t.acked => {
                let (n, have) = (t.acked.len(), have.len());
                return Err(format!(
                    "{n} rows answered for, the open has {have}, or others"
                ));
            }
            unsure => t.lost += u32::from(unsure.is_some()),
        }
        // (what an open serves must survive the next crash as an answered commit would)
        t.acked = have;
        for _ in 0..rng.random_range(0..40) {
            let mut rows = t.acked.clone();
            let done = db.write().and_then(|mut tx| {
                for _ in 0..rng.random_range(1..5) {
                    let k = vec![b'k', rng.random_range(0..40)];
                    if rng.random_bool(0.2) {
                        tx.remove(0, &k);
                        rows.remove(&k);
                    } else {
                        let v = vec![rng.random::<u8>(); rng.random_range(0..400)];
                        tx.put(0, &k, &v);
                        rows.insert(k, v);
                    }
                }
                tx.commit()
            });
            if done.is_err() {
                t.unsure = (rows != t.acked).then_some(rows);
                return Ok(()); // (fenced: the host exits, and the driver crashes it)
            }
            t.acked = rows;
        }
        Ok(())
    }

    fn run(seed: u64) -> Result<[u32; 4], String> {
        let mut b = turmoil::Builder::new();
        b.rng_seed(seed)
            .simulation_duration(Duration::from_secs(3_600));
        // (what of an unsynced write survives a crash: a prefix of it, cut at any byte, at a
        // sector or at a page, the writes independently)
        b.fs().block_size([1, 512, 4096][(seed % 3) as usize]);
        let mut sim = b.build();
        let told: Arc<Mutex<Told>> = Arc::default();
        let rng = Arc::new(Mutex::new(StdRng::seed_from_u64(seed)));
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("db");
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
            sim.step().map_err(|e| e.to_string())?;
            // a power loss (the unsynced writes lost or torn), or a kill of the process alone
            // (they stay in the page cache, and a later power loss can still drop them)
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
        Ok([t.opens, t.kept, t.lost, t.ended])
    }

    /// Why: ack means durable, whichever file a crash found half written.
    #[test]
    fn what_the_store_answered_for_survives_its_crashes_and_no_part_of_a_commit_does() {
        let n = std::env::var("LEADER0_SIM_SEEDS").map_or(64, |n| n.parse().expect("a number"));
        let seeds = match std::env::var("LEADER0_SIM_SEED") {
            Ok(s) => s
                .parse()
                .map(|s| s..s + 1)
                .expect("LEADER0_SIM_SEED is a number"),
            Err(_) => 0..n,
        };
        let mut sums = [0; 4];
        for seed in seeds.clone() {
            let got = run(seed)
                .unwrap_or_else(|e| panic!("seed {seed} (replay: LEADER0_SIM_SEED={seed}): {e}"));
            assert!(got[0] > 1, "seed {seed}: no restart");
            (0..4).for_each(|i| sums[i] += got[i]);
        }
        // (the faults reached what they are for, over a sweep)
        let sweep = seeds.end - seeds.start >= 64;
        assert!(!sweep || sums.iter().all(|&n| n > 0), "{seeds:?}: {sums:?}");
        eprintln!("opens, commits kept, commits lost, opens ended: {sums:?}");
    }
}
