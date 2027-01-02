//! The nodes' processes a scenario started, one slot a node (`Mesh::procs`), and the threads
//! that kill and start them while it runs (`Mesh::killers`). std's `Child` does not kill its
//! process when dropped: a process this suite loses track of outlives the run and holds the
//! ports of the scenarios and suites after it.

use std::process::Child;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

/// Node `i`'s process, started by `start`, in its slot: a process still in the slot is killed
/// (SIGKILL) and reaped first, so that it neither outlives the scenario nor holds the ports
/// the new one listens on.
pub fn put(procs: &Mutex<Vec<Option<Child>>>, i: usize, start: impl FnOnce() -> Child) {
    let mut procs = procs.lock().unwrap();
    if let Some(mut old) = procs[i].take() {
        let _ = old.kill();
        let _ = old.wait();
    }
    procs[i] = Some(start());
}

/// The threads that kill and start a scenario's nodes while it runs (`crate::killer`), each
/// with what stops it.
#[derive(Default)]
pub struct Killers(Mutex<Vec<(Arc<AtomicBool>, JoinHandle<()>)>>);

impl Killers {
    pub fn add(&self, stop: Arc<AtomicBool>, thread: JoinHandle<()>) {
        self.0.lock().unwrap().push((stop, thread));
    }

    /// Stops every killer and waits for each to end: a node it was starting again is in its
    /// slot by then. A killer's panic is the caller's, the first if several panicked.
    pub fn stop(&self) -> std::thread::Result<()> {
        // (it runs in the World's drop, maybe as a step's panic unwinds: never panic here)
        let all = std::mem::take(&mut *self.0.lock().unwrap_or_else(|e| e.into_inner()));
        for (stop, _) in &all {
            stop.store(true, Ordering::Release);
        }
        let mut out = Ok(());
        for (_, thread) in all {
            if let Err(e) = thread.join()
                && out.is_ok()
            {
                out = Err(e);
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Mesh;
    use std::process::Command;
    use std::time::Duration;

    /// A process that runs for as long as a node would in a scenario.
    fn sleeper() -> Child {
        Command::new("sleep").arg("60").spawn().unwrap()
    }

    /// Whether process `pid` is still there (running, or exited and not reaped).
    fn alive(pid: u32) -> bool {
        // SAFETY: signal 0 checks that the process exists; it sends nothing
        #[allow(unsafe_code)]
        unsafe {
            libc::kill(pid as i32, 0) == 0
        }
    }

    fn reap(procs: &Mutex<Vec<Option<Child>>>) {
        for c in procs.lock().unwrap().iter_mut().flatten() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    /// A node started again in a slot whose process still runs: the old process does not
    /// outlive the slot's change.
    #[test]
    fn a_slot_started_again_leaves_no_old_process() {
        let procs = Mutex::new(vec![None]);
        put(&procs, 0, sleeper);
        let old = procs.lock().unwrap()[0].as_ref().unwrap().id();
        put(&procs, 0, sleeper);
        let new = procs.lock().unwrap()[0].as_ref().unwrap().id();
        let old_alive = alive(old);
        if old_alive {
            // SAFETY: a signal to a process this test started
            #[allow(unsafe_code)]
            unsafe {
                libc::kill(old as i32, libc::SIGKILL)
            };
        }
        reap(&procs);
        assert_ne!(old, new);
        assert!(!old_alive, "the old process {old} still runs");
    }

    /// A scenario's World dropped while a killer runs (a step that panicked mid-append): the
    /// killer starts no node after the World is gone, and none it started is left running.
    #[test]
    fn a_killer_stopped_by_the_worlds_drop_starts_nothing_after_it() {
        let started = Arc::new(Mutex::new(vec![]));
        let w = Mesh::default();
        *w.procs.lock().unwrap() = vec![Some(sleeper())];
        let first = w.procs.lock().unwrap()[0].as_ref().unwrap().id();
        let log = started.clone();
        crate::killer_with(&w, 0, 3, move || {
            let c = sleeper();
            log.lock().unwrap().push(c.id());
            c
        });
        drop(w);
        let at_drop = started.lock().unwrap().len();
        // (longer than a killer's sleeps between its kills: what it would start, it has)
        std::thread::sleep(Duration::from_millis(2500));
        let pids = started.lock().unwrap().clone();
        let running: Vec<u32> = (pids.iter().chain([&first]).copied())
            .filter(|&p| alive(p))
            .collect();
        for &p in &running {
            // SAFETY: a signal to a process this test started
            #[allow(unsafe_code)]
            unsafe {
                libc::kill(p as i32, libc::SIGKILL)
            };
        }
        assert_eq!(
            pids.len(),
            at_drop,
            "the killer started nodes after the drop"
        );
        assert!(running.is_empty(), "still running: {running:?}");
    }

    /// A scenario's World dropped while its power cuts wait for nodes to answer (a step that
    /// panicked mid-append, with a node down): the World's drop stops the cuts' thread and
    /// waits for it, instead of leaving it to wait for nodes that are gone.
    #[test]
    fn the_worlds_drop_stops_power_cuts_waiting_for_nodes() {
        let w = Mesh::default();
        *w.procs.lock().unwrap() = vec![Some(sleeper())];
        let first = w.procs.lock().unwrap()[0].as_ref().unwrap().id();
        // (a port nothing listens on: the node never answers)
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = closed.local_addr().unwrap().to_string();
        drop(closed);
        let (done, _) = crate::power_cuts(&w, vec![0], 3, vec![addr], |_| sleeper());
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(w);
            let _ = tx.send(());
        });
        let dropped = rx.recv_timeout(Duration::from_secs(5)).is_ok();
        let first_alive = alive(first);
        if first_alive {
            // SAFETY: a signal to a process this test started
            #[allow(unsafe_code)]
            unsafe {
                libc::kill(first as i32, libc::SIGKILL)
            };
        }
        assert!(dropped, "the World's drop waits for the cuts' thread");
        assert!(
            done.load(std::sync::atomic::Ordering::Acquire),
            "the cuts' thread still runs"
        );
        assert!(!first_alive, "node {first} still runs");
    }

    /// `terminate` on a process that ignores SIGTERM: it SIGKILLs and reaps the process before
    /// panicking, so no zombie is left holding a PID slot.
    #[test]
    fn terminate_reaps_the_process_it_kills_on_timeout() {
        // (it says so once it ignores SIGTERM: one sent before, as the trap is still to be set,
        // would end it at once, and `terminate` would have no timeout to panic on)
        let mut child = Command::new("sh")
            .args(["-c", "trap '' TERM; echo ready; sleep 60"])
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut ready = String::new();
        let out = child.stdout.take().unwrap();
        std::io::BufRead::read_line(&mut std::io::BufReader::new(out), &mut ready).unwrap();
        assert_eq!(ready, "ready\n");
        let pid = child.id();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            crate::terminate(child, 1);
        }));
        assert!(result.is_err(), "terminate did not panic on the timeout");
        assert!(
            !alive(pid),
            "process {pid} is still present (zombie) after terminate"
        );
    }
}
