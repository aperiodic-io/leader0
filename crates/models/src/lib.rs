//! Fast compiled Rust model checker for Leader0's protocol models: the checker, and the runner
//! a crate of models calls with its cases (this crate's binary, Core's; leader0-models-private's).
//!
//! Usage of a runner:
//!   <runner> [pr|nightly|test] [filter-substring]
//!   SHARD=k/n <runner> ...
//!   MODELS_CACHE_DIR=<dir> <runner> ...
#![forbid(unsafe_code)]

pub mod checker;
use leader0_storage::clock;

use checker::{Case, CheckResult, run_case};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Mutex;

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

/// This crate's repository's root, which its cases' `source_file`s are relative to.
pub fn repo_root() -> PathBuf {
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
            ..Default::default()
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
            ..Default::default()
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
            ..Default::default()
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
            ..Default::default()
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
            ..Default::default()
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

    // (an audit looks at every case: a pass kept by a check audits nothing)
    let passes = tmp.join("passes");
    let cached = |audit: &str| {
        let output = std::process::Command::new(env::current_exe().unwrap())
            .args(["pr", "MC_"])
            .env("SHARD", "0/2000")
            .env("MODELS_CACHE_DIR", &passes)
            .env("AUDIT", audit)
            .output()
            .expect("run a case");
        assert!(output.status.success(), "{output:?}");
        String::from_utf8_lossy(&output.stdout).contains("cached ")
    };
    assert_eq!(
        [cached("0"), cached("0"), cached("1")],
        [false, true, false]
    );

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

/// The runner: `[pr|nightly|test] [filter-substring]` over `cases` (`SHARD`, `MODELS_CACHE_DIR`),
/// whose `source_file`s are read under `root`, their repository's: `repo_root()` for this crate's,
/// another's for a crate that depends on it. `root` holds a `Cargo.lock` and a
/// `rust-toolchain.toml`: without either no pass is kept, and `test` fails.
pub fn run(root: &Path, cases: Vec<Case>) -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let mode = args.first().map(String::as_str).unwrap_or("pr");
    let filter = args.get(1).map(String::as_str).unwrap_or("");

    let include_nightly = match mode {
        "test" => return self_test(root),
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
        .filter(|s| !s.is_empty() && !checker::auditing())
        .map(PathBuf::from);
    if let Some(ref dir) = cache_dir
        && let Err(e) = fs::create_dir_all(dir)
    {
        eprintln!("create cache dir {}: {e}", dir.display());
        return ExitCode::from(2);
    }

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
                    let (ok, msg) = run_case(selected[idx], root, cache_dir.as_deref());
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

/// A crate's case table checked: no name twice, each case's `source_file` there under `root`
/// (its repository's: `repo_root()` for this crate's, another's for a crate that depends on it),
/// and each module's cases as `pinned` says, `(module, got, want)`, a line each: a case dropped
/// fails here, and two pull requests that add cases to different modules merge without a total
/// between them (one number for all failed every PR that met another's new case at merge).
pub fn assert_cases(root: &Path, cases: &[Case], pinned: &[(&str, usize, usize)]) {
    let mut names = std::collections::BTreeSet::new();
    for c in cases {
        assert!(names.insert(c.name), "duplicate case: {}", c.name);
        assert!(
            root.join(c.source_file).is_file(),
            "missing source_file for {}: {}",
            c.name,
            c.source_file
        );
    }
    for &(module, got, want) in pinned {
        assert_eq!(got, want, "{module}'s cases");
    }
    let all: usize = pinned.iter().map(|p| p.1).sum();
    assert_eq!(
        all,
        cases.len(),
        "a module's cases in the case table and in the pins"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: a repository that depends on this crate checks its own models' table, whose
    /// `source_file`s are its files: they are read from the root it names, not this crate's.
    #[test]
    fn a_case_table_is_checked_from_the_root_it_is_given() {
        let root = env::temp_dir().join(format!("leader0-models-root-{}", std::process::id()));
        fs::create_dir_all(root.join("crates/other/src")).unwrap();
        fs::write(root.join("crates/other/src/m.rs"), "").unwrap();
        let case = || Case {
            name: "other/m",
            spec: "Other",
            source_file: "crates/other/src/m.rs",
            expect: None,
            nightly: false,
            run: || CheckResult {
                distinct: 1,
                violated: None,
                ..Default::default()
            },
        };
        assert_cases(&root, &[case()], &[("other", 1, 1)]);
        let missing = std::panic::catch_unwind(|| assert_cases(&repo_root(), &[case()], &[]));
        assert!(
            missing.is_err(),
            "this crate's root holds no crates/other/src/m.rs"
        );
        fs::remove_dir_all(&root).unwrap();
    }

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
}
