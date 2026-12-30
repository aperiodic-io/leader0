//! Where a start's recovery is, for the node's log and its health endpoints.

use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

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
