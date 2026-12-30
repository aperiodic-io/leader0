//! What a panic takes down on a node. Release builds unwind. A panic in a job of the read threads,
//! the seal, the copy or the archive is caught and answered as that job's error
//! (`node::caught`); a panic in the loop's own thread ends the process. A panic on the log thread
//! (`node::Node::open`: it commits every group of the log) would leave a node that answers reads
//! and takes writes it never syncs, half alive, where a restart recovers it whole: so it aborts
//! the process, as does a lock found poisoned.
//!
//! The other threads, and why none of them is fatal:
//! - `read` and `same` run jobs, each in `caught`: a panic is the job's error;
//! - `seal`, `copy` and `archive` run in `caught` too, and come back with their error;
//! - `scrub` runs in `caught`: a scrub that panicked says it failed, and the next may start;
//! - `send-copy` serves one peer's copy of the files: the peer sees the connection cut and asks
//!   again;
//! - `still` says a lent connection is still held, and `name` looks up a peer (a name that does
//!   not resolve is no answer, and a thread that died says nothing): each is asked again by the
//!   loop, and neither holds anything the node's promises rest on;
//! - `export` makes the passes of the exports: a panic ends its passes, the node's own promises
//!   do not rest on them, and the log says where;
//! - the unnamed `report` thread only tells; its panic loses a report.

/// The threads whose panic ends the process (`std::thread::Builder::name`).
const CORE: [&str; 1] = ["log"];

/// Whether a panic on thread `thread` saying `message` ends the process.
pub fn is_fatal(thread: Option<&str>, message: &str) -> bool {
    thread.is_some_and(|t| CORE.contains(&t)) || message.contains("PoisonError")
}

/// Installs the hook, a binary's first step: a panic is reported as before, and a core one
/// (`is_fatal`) then aborts.
pub fn abort_on_core_panic() {
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        report(info);
        let message = info.payload_as_str().unwrap_or("");
        if is_fatal(std::thread::current().name(), message) {
            abort("a core thread panicked");
        }
    }));
}

/// Ends the process at once (SIGABRT): no destructor runs, and nothing is acknowledged after
/// it. Its supervisor restarts it, and the start recovers the log.
pub fn abort(why: &str) -> ! {
    eprintln!("{why}: aborting, to recover at the next start");
    std::process::abort()
}

/// A test's fault (`test-util`): a panic at `at` when the environment's `LEADER0_PANIC_AT`
/// names it (`features/panic.feature` starts a node so). Nothing in a release.
pub fn fault(at: impl FnOnce() -> String) {
    if !cfg!(any(test, feature = "test-util")) {
        return;
    }
    static AT: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    let named = AT.get_or_init(|| std::env::var("LEADER0_PANIC_AT").ok());
    if let Some(named) = named {
        let at = at();
        if *named == at {
            panic!("a test's fault at {at}");
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;

    /// Why: the log's thread, and a poisoned lock wherever it is found, end the process; a
    /// job's thread (it runs in `caught`), any other thread, and a name that only starts with
    /// the log's, do not.
    #[test]
    fn a_core_thread_or_a_poisoned_lock_is_fatal_and_nothing_else_is() {
        assert!(is_fatal(Some("log"), "boom"));
        let poisoned = "called `Result::unwrap()` on an `Err` value: PoisonError { .. }";
        assert!(is_fatal(Some("read"), poisoned));
        assert!(is_fatal(None, poisoned));
        for t in [
            "read",
            "same",
            "seal",
            "copy",
            "send-copy",
            "scrub",
            "archive",
            "still",
        ] {
            assert!(!is_fatal(Some(t), "boom"), "{t}");
        }
        assert!(!is_fatal(Some("log-2"), "boom"));
        assert!(!is_fatal(None, "boom"));
    }

    /// Why: a node whose log thread panicked answered reads and took writes it never synced,
    /// half alive (failed first: the process went on). With the hook a panic on the log thread
    /// or at a poisoned lock aborts the process (SIGABRT), and a job thread's panic does not; the
    /// `test-util` fault panics where it is named and nowhere else. (Each case is this test run
    /// again as a child, the hook installed there.)
    #[test]
    fn a_core_panic_aborts_the_process_and_a_job_panic_does_not() {
        use std::os::unix::process::ExitStatusExt;
        if let Ok(case) = std::env::var("LEADER0_PANICS_CASE") {
            child(&case);
        }
        let run = |case: &str| {
            let me = std::env::current_exe().unwrap();
            let test = "panics::props::a_core_panic_aborts_the_process_and_a_job_panic_does_not";
            let out = std::process::Command::new(me)
                .args([test, "--exact", "--nocapture", "--test-threads=1"])
                .env("LEADER0_PANICS_CASE", case)
                .env("LEADER0_PANIC_AT", "wal")
                .env("RUST_BACKTRACE", "0")
                .output()
                .unwrap();
            (
                out.status,
                String::from_utf8_lossy(&out.stderr).into_owned(),
            )
        };
        for case in ["core", "poison", "fault"] {
            let (st, err) = run(case);
            assert_eq!(st.signal(), Some(libc::SIGABRT), "{case}: {st:?} {err}");
            assert!(err.contains("aborting, to recover"), "{case}: {err}");
        }
        for case in ["job", "elsewhere"] {
            let (st, err) = run(case);
            assert!(st.success(), "{case}: {st:?} {err}");
        }
    }

    /// A case of the test above, in the child: exits 0 if the process outlived the panic.
    fn child(case: &str) -> ! {
        abort_on_core_panic();
        let named = |name: &str| std::thread::Builder::new().name(name.into());
        match case {
            "core" => {
                let _ = named("log")
                    .spawn(|| panic!("a test's fault"))
                    .unwrap()
                    .join();
            }
            "poison" => {
                let m = std::sync::Arc::new(std::sync::Mutex::new(()));
                let held = m.clone();
                let _ = std::thread::spawn(move || {
                    let _g = held.lock().unwrap();
                    panic!("a test's fault, the lock held")
                })
                .join();
                drop(m.lock().unwrap());
            }
            "fault" => {
                fault(|| "read s".into());
                let _ = named("log")
                    .spawn(|| fault(|| "wal".into()))
                    .unwrap()
                    .join();
            }
            "job" => {
                let _ = named("read")
                    .spawn(|| panic!("a test's fault"))
                    .unwrap()
                    .join();
            }
            _ => {
                fault(|| "somewhere else".into());
                fault(|| "wal ".into());
            }
        }
        std::process::exit(0)
    }
}
