//! Fast compiled Rust model checker for Leader0's protocol models.
//!
//! Usage:
//!   leader0-models [pr|nightly|test] [filter-substring]
//!   SHARD=k/n leader0-models ...
//!   MODELS_CACHE_DIR=<dir> leader0-models ...
#![forbid(unsafe_code)]

mod append_many;
mod archive;
mod archive_pack;
mod checker;
mod client;
use leader0_storage::clock;
mod consumers;
mod control;
mod cursor;
mod dedup_gap;
mod dedup_read;
mod deletes;
mod editions;
mod emptiest;
mod export;
mod gate;
mod identity;
mod latest;
mod livefeed;
mod manifest_chain;
mod mesh_a;
mod mesh_b;
mod multifeed;
mod multirelay;
mod owned;
mod owner_rpc;
mod peer_link;
mod repairskip;
mod replicate_many;
mod restore;
mod scrub;
mod seed;
mod storage;
mod store;
mod sync;
mod tiered;
mod wal;

use checker::{Case, CheckResult, run_case};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Mutex;

fn all_cases() -> Vec<Case> {
    let mut out = Vec::new();
    out.extend(append_many::cases());
    out.extend(latest::cases());
    out.extend(archive::cases());
    out.extend(archive_pack::cases());
    out.extend(dedup_gap::cases());
    out.extend(dedup_read::cases());
    out.extend(identity::cases());
    out.extend(seed::cases());
    out.extend(client::cases());
    out.extend(consumers::cases());
    out.extend(control::cases());
    out.extend(editions::cases());
    out.extend(cursor::cases());
    out.extend(deletes::cases());
    out.extend(export::cases());
    out.extend(export::parts_cases());
    out.extend(export::window_cases());
    out.extend(export::takeover_cases());
    out.extend(export::shared_cases());
    out.extend(export::compact_cases());
    out.extend(gate::cases());
    out.extend(livefeed::cases());
    out.extend(livefeed::news_cases());
    out.extend(livefeed::push_cases());
    out.extend(mesh_a::cases());
    out.extend(mesh_b::cases());
    out.extend(multifeed::cases());
    out.extend(multirelay::cases());
    out.extend(manifest_chain::cases());
    out.extend(owned::cases());
    out.extend(owner_rpc::cases());
    out.extend(peer_link::cases());
    out.extend(repairskip::cases());
    out.extend(replicate_many::cases());
    out.extend(restore::cases());
    out.extend(scrub::cases());
    out.extend(storage::cases());
    out.extend(store::cases());
    out.extend(emptiest::cases());
    out.extend(sync::cases());
    out.extend(tiered::cases());
    out.extend(wal::cases());
    out
}

fn parse_shard(s: &str) -> Result<(usize, usize), String> {
    let (k, n) = s
        .split_once('/')
        .ok_or_else(|| format!("SHARD={s}: want k/n"))?;
    let k: usize = k.parse().map_err(|_| format!("SHARD={s}: bad k"))?;
    let n: usize = n.parse().map_err(|_| format!("SHARD={s}: bad n"))?;
    if n == 0 || k >= n {
        return Err(format!("SHARD={s}: want 0 <= k < n"));
    }
    Ok((k, n))
}

/// The cases checked at once: a CPU's each, and no more than the memory available holds at
/// `CASE_PEAK` each (`meminfo`, Linux's `/proc/meminfo`; none: the CPUs).
/// Limitation: one bound for every case, the biggest's; each case's own peak (kept beside its
/// pass) if the bound leaves CPUs idle.
fn jobs(meminfo: Option<&str>) -> usize {
    /// The biggest PR case's peak, measured (owned/MC_owned_retention: 2.2 GiB), and room.
    /// Nightly's bigger bounds are not measured against it (spec/README.md).
    const CASE_PEAK: u64 = 5 << 29;
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    let avail = meminfo.and_then(|m| {
        let line = m.lines().find(|l| l.starts_with("MemAvailable:"))?;
        let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
        Some(kib << 10)
    });
    match avail {
        Some(bytes) => cpus.min((bytes / CASE_PEAK).max(1) as usize),
        None => cpus,
    }
}

fn repo_root() -> PathBuf {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    manifest
        .parent()
        .and_then(Path::parent)
        .unwrap_or(manifest)
        .to_path_buf()
}

fn self_test(root: &Path) -> ExitCode {
    let tmp = env::temp_dir().join(format!("leader0-models-test-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp).expect("create temp cache dir");

    let pass_case = Case {
        name: "test/pass",
        spec: "SelfTest",
        source_file: file!(),
        expect: None,
        nightly: false,
        run: || CheckResult {
            distinct: 2,
            violated: None,
        },
    };
    let fail_case = Case {
        name: "test/fail",
        spec: "SelfTest",
        source_file: file!(),
        expect: None,
        nightly: false,
        run: || CheckResult {
            distinct: 2,
            violated: Some("Inv"),
        },
    };
    let expect_ok = Case {
        name: "test/expect_ok",
        spec: "SelfTest",
        source_file: file!(),
        expect: Some("Inv"),
        nightly: false,
        run: || CheckResult {
            distinct: 2,
            violated: Some("Inv"),
        },
    };
    let expect_miss = Case {
        name: "test/expect_miss",
        spec: "SelfTest",
        source_file: file!(),
        expect: Some("Inv"),
        nightly: false,
        run: || CheckResult {
            distinct: 2,
            violated: None,
        },
    };
    let empty_case = Case {
        name: "test/empty",
        spec: "SelfTest",
        source_file: file!(),
        expect: None,
        nightly: false,
        run: || CheckResult {
            distinct: 0,
            violated: None,
        },
    };
    let (ok, msg) = run_case(&empty_case, root, Some(&tmp));
    assert!(!ok && msg.contains("no initial states"), "got: {msg}");
    assert_eq!(fs::read_dir(&tmp).unwrap().count(), 0);

    let output = std::process::Command::new(env::current_exe().unwrap())
        .args(["pr", "no-case-matches-this-filter"])
        .env_remove("SHARD")
        .env_remove("MODELS_CACHE_DIR")
        .output()
        .expect("run with an unmatched filter");
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("no model cases selected"));

    let (ok, msg) = run_case(&pass_case, root, Some(&tmp));
    assert!(ok && msg.starts_with("ok "), "expected cold ok, got: {msg}");
    let (ok, msg) = run_case(&pass_case, root, Some(&tmp));
    assert!(
        ok && msg.starts_with("cached "),
        "expected cache hit, got: {msg}"
    );

    let n_before = fs::read_dir(&tmp).unwrap().count();
    let (ok, _) = run_case(&fail_case, root, Some(&tmp));
    assert!(!ok, "failing case must fail");
    assert_eq!(
        fs::read_dir(&tmp).unwrap().count(),
        n_before,
        "failing case must not cache"
    );

    let (ok, msg) = run_case(&expect_ok, root, Some(&tmp));
    assert!(ok && msg.contains("violates Inv as expected"), "got: {msg}");
    let (ok, msg) = run_case(&expect_ok, root, Some(&tmp));
    assert!(
        ok && msg.starts_with("cached "),
        "expected cached expect_ok, got: {msg}"
    );

    let n_before = fs::read_dir(&tmp).unwrap().count();
    let (ok, _) = run_case(&expect_miss, root, Some(&tmp));
    assert!(!ok, "expect_miss must fail");
    assert_eq!(
        fs::read_dir(&tmp).unwrap().count(),
        n_before,
        "expect_miss must not cache"
    );

    let _ = fs::remove_dir_all(&tmp);
    println!("leader0-models: test ok");
    ExitCode::SUCCESS
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let mode = args.first().map(String::as_str).unwrap_or("pr");
    let filter = args.get(1).map(String::as_str).unwrap_or("");
    let root = repo_root();

    let include_nightly = match mode {
        "test" => return self_test(&root),
        "pr" => false,
        "nightly" => true,
        other => {
            eprintln!("unknown mode {other:?}: want pr, nightly, or test");
            return ExitCode::from(2);
        }
    };

    let shard = match env::var("SHARD") {
        Ok(s) => match parse_shard(&s) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("{e}");
                return ExitCode::from(2);
            }
        },
        Err(_) => (0, 1),
    };

    let cache_dir = env::var_os("MODELS_CACHE_DIR")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    if let Some(ref dir) = cache_dir
        && let Err(e) = fs::create_dir_all(dir)
    {
        eprintln!("create cache dir {}: {e}", dir.display());
        return ExitCode::from(2);
    }

    let cases = all_cases();
    let selected: Vec<&Case> = cases
        .iter()
        .filter(|c| include_nightly || !c.nightly)
        .filter(|c| filter.is_empty() || c.name.contains(filter))
        .enumerate()
        .filter(|(i, _)| i % shard.1 == shard.0)
        .map(|(_, c)| c)
        .collect();
    if selected.is_empty() {
        eprintln!(
            "no model cases selected for {mode}, filter {filter:?}, shard {}/{}",
            shard.0, shard.1
        );
        return ExitCode::from(2);
    }

    let jobs = jobs(fs::read_to_string("/proc/meminfo").ok().as_deref());
    let next_idx = Mutex::new(0usize);
    let results: Mutex<Vec<(usize, bool, String)>> = Mutex::new(Vec::with_capacity(selected.len()));

    std::thread::scope(|s| {
        for _ in 0..jobs.min(selected.len()) {
            s.spawn(|| {
                loop {
                    let idx = {
                        let mut guard = next_idx.lock().unwrap();
                        if *guard >= selected.len() {
                            return;
                        }
                        let i = *guard;
                        *guard += 1;
                        i
                    };
                    let (ok, msg) = run_case(selected[idx], &root, cache_dir.as_deref());
                    results.lock().unwrap().push((idx, ok, msg));
                }
            });
        }
    });

    let mut out = results.into_inner().unwrap();
    out.sort_by_key(|(idx, _, _)| *idx);
    let mut failed = false;
    for (_, ok, msg) in out {
        println!("{msg}");
        if !ok {
            failed = true;
        }
    }
    if failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    /// Why: the cases checked at once hold their states at once; a CI runner's 7 GiB held two
    /// of the biggest, not one per CPU. No more at once than the memory available holds, at
    /// least one, never more than the CPUs; with no `/proc/meminfo`, the CPUs.
    #[test]
    fn cases_at_once_fit_the_memory_available() {
        let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
        let meminfo = |kib: u64| format!("MemTotal: 1 kB\nMemAvailable:   {kib} kB\n");
        assert_eq!(
            jobs(Some(&meminfo(6_660 << 10))),
            cpus.min(2),
            "the runner's"
        );
        assert_eq!(jobs(Some(&meminfo(1 << 10))), 1);
        assert_eq!(jobs(Some(&meminfo(1 << 40))), cpus);
        assert_eq!(jobs(None), cpus);
        assert_eq!(jobs(Some("no such line")), cpus);
    }

    #[test]
    fn cases_are_unique_and_valid() {
        let root = repo_root();
        let cases = all_cases();
        let mut names = BTreeSet::new();
        for c in &cases {
            assert!(
                names.insert(c.name.to_string()),
                "duplicate case: {}",
                c.name
            );
            assert!(
                root.join(c.source_file).is_file(),
                "missing source_file for {}: {}",
                c.name,
                c.source_file
            );
        }
        // each module's cases, a line each: a case dropped fails here, and two pull requests
        // that add cases to different modules merge without a total between them (one
        // number for all failed every PR that met another's new case at merge)
        // (the modules under a feature each, which the public exports strip: brands/,
        // scripts/core-strip.toml)
        #[allow(unused_mut)] // (a public export cuts the features' rows below)
        let mut pinned = vec![
            ("append_many", append_many::cases().len(), 7),
            ("archive", archive::cases().len(), 21),
            ("archive_pack", archive_pack::cases().len(), 21),
            ("dedup_gap", dedup_gap::cases().len(), 7),
            ("dedup_read", dedup_read::cases().len(), 14),
            ("client", client::cases().len(), 24),
            ("consumers", consumers::cases().len(), 24),
            ("control", control::cases().len(), 13),
            ("cursor", cursor::cases().len(), 21),
            ("deletes", deletes::cases().len(), 19),
            ("editions", editions::cases().len(), 4),
            ("emptiest", emptiest::cases().len(), 10),
            ("export", export::cases().len(), 16),
            ("export parts", export::parts_cases().len(), 5),
            ("export window", export::window_cases().len(), 5),
            ("export takeover", export::takeover_cases().len(), 6),
            ("export shared", export::shared_cases().len(), 6),
            ("export compact", export::compact_cases().len(), 11),
            ("gate", gate::cases().len(), 9),
            ("identity", identity::cases().len(), 5),
            ("livefeed", livefeed::cases().len(), 15),
            ("livefeed news", livefeed::news_cases().len(), 3),
            ("livefeed push", livefeed::push_cases().len(), 9),
            ("mesh_a", mesh_a::cases().len(), 51),
            ("mesh_b", mesh_b::cases().len(), 49),
            ("multifeed", multifeed::cases().len(), 9),
            ("multirelay", multirelay::cases().len(), 5),
            ("latest", latest::cases().len(), 4),
            ("manifest_chain", manifest_chain::cases().len(), 8),
            ("owned", owned::cases().len(), 59),
            ("owner_rpc", owner_rpc::cases().len(), 8),
            ("peer_link", peer_link::cases().len(), 5),
            ("repairskip", repairskip::cases().len(), 31),
            ("replicate_many", replicate_many::cases().len(), 9),
            ("restore", restore::cases().len(), 9),
            ("scrub", scrub::cases().len(), 9),
            ("seed", seed::cases().len(), 4),
            ("storage", storage::cases().len(), 18),
            ("store", store::cases().len(), 37),
            ("sync", sync::cases().len(), 12),
            ("tiered", tiered::cases().len(), 11),
            ("wal", wal::cases().len(), 9),
        ];
        for &(module, got, want) in &pinned {
            assert_eq!(got, want, "{module}'s cases");
        }
        let all: usize = pinned.iter().map(|p| p.1).sum();
        assert_eq!(
            all,
            cases.len(),
            "a module's cases in all_cases and in the pins"
        );
    }
}
