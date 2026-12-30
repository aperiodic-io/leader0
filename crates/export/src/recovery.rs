//! Where a start's recovery is, for the node's log and its health endpoints.

use anyhow::{Context, Result};
use parking_lot::Mutex;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

/// Where a start's recovery is: its phase and how far that is, for the node's log and its
/// health endpoints (docs/ARCHITECTURE.md, "Recovery").
#[derive(Default)]
pub struct Recovery {
    /// The phase the recovery is in: its name, what it counts, and when it began.
    phase: Mutex<Option<(&'static str, &'static str, std::time::Instant)>>,
    /// How far the phase is, and its end (`Log::open` counts its segments here itself).
    pub steps: Arc<leader0_storage::Progress>,
}

impl Recovery {
    /// Begins a phase of `total` steps (each one `unit`); the phase before it is done.
    pub fn phase(&self, phase: &'static str, unit: &'static str, total: u64) {
        self.done();
        // under the lock the readers hold: none sees one phase's position with another's end
        let mut at = self.phase.lock();
        self.steps.done.store(0, Relaxed);
        self.steps.total.store(total, Relaxed);
        *at = Some((phase, unit, crate::clock::now()));
    }

    /// The phase the recovery is in, with how far it is and its end, read together.
    fn read(&self) -> Option<(&'static str, &'static str, std::time::Instant, u64, u64)> {
        let at = self.phase.lock();
        let (phase, unit, began) = (*at)?;
        let (done, total) = (
            self.steps.done.load(Relaxed),
            self.steps.total.load(Relaxed),
        );
        Some((phase, unit, began, done, total))
    }

    /// The phase is `done` steps far.
    pub fn at(&self, done: u64) {
        self.steps.done.store(done, Relaxed);
    }

    /// Ends the phase the recovery is in, with a line of what it took.
    // (both lines keep the target they had in leader0-node: the cell's log filter names it,
    // crates/cell/src/main.rs)
    pub fn done(&self) {
        if let Some((phase, unit, began)) = self.phase.lock().take() {
            let (steps, ms) = (
                self.steps.done.load(Relaxed),
                crate::clock::elapsed(began).as_millis(),
            );
            tracing::info!(
                target: "leader0_node::store",
                phase, steps, unit, ms = ms as u64, "recovered"
            );
        }
    }

    /// Where the recovery is ("index replay: 1200 of 5000 records"); None: in no phase.
    pub fn status(&self) -> Option<String> {
        let (phase, unit, _, done, total) = self.read()?;
        Some(format!("{phase}: {done} of {total} {unit}"))
    }

    /// A line of where the recovery is, with its rate since the line before (`last`: that
    /// line's phase, position and time) or since the phase began.
    pub fn log(&self, last: &mut Option<(&'static str, u64, std::time::Instant)>) {
        let Some((phase, unit, began, done, total)) = self.read() else {
            return;
        };
        let now = crate::clock::now();
        let (d0, t0) = match *last {
            Some((p, d, t)) if p == phase => (d, t),
            _ => (0, began),
        };
        let per_s = done.saturating_sub(d0) as f64 / (now - t0).as_secs_f64().max(1e-9);
        tracing::info!(
            target: "leader0_node::store",
            phase, done, total, unit, per_s = per_s as u64, "recovering"
        );
        *last = Some((phase, done, now));
    }
}

#[cfg(test)]
mod props_progress;

/// What the metrics port answers while it cannot serve (the node's).
pub const UNAVAILABLE: &str = "503 Service Unavailable";

/// An answer of the metrics port: a status line, the headers, and a body of text.
pub fn http_answer(code: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {code}\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// The metrics port while the node recovers (`Node::start`): a thread of its own, as the
/// recovery keeps the node's.
pub struct Recovering {
    stop: Arc<std::sync::atomic::AtomicBool>,
    thread: std::thread::JoinHandle<std::net::TcpListener>,
}

impl Recovering {
    pub fn listen(addr: SocketAddr, rec: Arc<Recovery>) -> Result<Recovering> {
        let l =
            std::net::TcpListener::bind(addr).with_context(|| format!("bind metrics {addr}"))?;
        l.set_nonblocking(true)?;
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stopped = stop.clone();
        let thread = std::thread::spawn(move || {
            while !stopped.load(std::sync::atomic::Ordering::Acquire) {
                match l.accept() {
                    Ok((s, _)) => {
                        if let Err(e) = Recovering::answer(s, &rec) {
                            tracing::debug!(target: "leader0_node::node::start", "metrics request: {e}");
                        }
                    }
                    // (nobody asks: look again shortly, and whether the node is open)
                    Err(_) => std::thread::sleep(Duration::from_millis(2)),
                }
            }
            l
        });
        Ok(Recovering { stop, thread })
    }

    /// `/live`: alive. Anything else (`/health`, `/metrics`): not serving yet. Both say how
    /// far the recovery is.
    fn answer(mut s: std::net::TcpStream, rec: &Recovery) -> Result<()> {
        use std::io::{Read, Write};
        s.set_nonblocking(false)?;
        // (a client that sends nothing, or a byte at a time, does not keep the port from the
        // others: the probes are answered one at a time)
        let end = crate::clock::now() + Duration::from_millis(500);
        let mut buf = [0u8; 2048];
        let mut n = 0;
        while !buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
            anyhow::ensure!(n < buf.len(), "request too large");
            let left = end.saturating_duration_since(crate::clock::now());
            anyhow::ensure!(!left.is_zero(), "request too slow");
            s.set_read_timeout(Some(left))?;
            let k = s.read(&mut buf[n..])?;
            anyhow::ensure!(k > 0, "closed");
            n += k;
        }
        let path = std::str::from_utf8(&buf[..n])?.split(' ').nth(1);
        let code = match path {
            Some("/live") => "200 OK",
            _ => UNAVAILABLE,
        };
        let at = rec.status().unwrap_or_else(|| "starting".into());
        s.write_all(http_answer(code, &format!("recovering: {at}\n")).as_bytes())?;
        Ok(())
    }

    /// Ends the thread: the listener, for the node to answer on.
    pub fn stop(self) -> std::net::TcpListener {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        self.thread.join().expect("the recovering thread")
    }
}
