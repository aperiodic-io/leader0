//! `WalGate`: write-caching gate of `crates/node/src/wal.rs`, and its hold scope (`Wal::hold`):
//! a frame's batches written as one group.

use crate::checker::{Case, CheckResult, Model, check_safety};

const W: usize = 2;
const MAX_LOG: usize = 4; // W * N (N = 2)

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Wpc {
    Idle,
    Gated,
    WaitLog,
    HasLog,
    Writing,
    Rolling,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Tpc {
    Top,
    Idle,
    Drain,
    JobLog,
    Slow,
    Append,
    Appending,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Holder {
    None,
    Worker(u8),
    Thread,
    /// The end of a hold scope (`Hold::drop`), writing or queueing the stash.
    Releaser,
}

/// The end of a hold scope: idle, holding the gate, waiting for the log, writing.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Rpc {
    Idle,
    Gated,
    WaitLog,
    Writing,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Batch {
    w: u8,
    seq: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct SmallVec<const CAP: usize> {
    len: u8,
    items: [Batch; CAP],
}

impl<const CAP: usize> SmallVec<CAP> {
    const fn empty() -> Self {
        Self {
            len: 0,
            items: [Batch { w: 0, seq: 0 }; CAP],
        }
    }
    fn is_empty(&self) -> bool {
        self.len == 0
    }
    fn push(&mut self, b: Batch) {
        self.items[self.len as usize] = b;
        self.len += 1;
    }
    fn pop_front(&mut self) -> Batch {
        let b = self.items[0];
        let n = self.len as usize;
        for i in 1..n {
            self.items[i - 1] = self.items[i];
        }
        self.len -= 1;
        self.items[self.len as usize] = Batch { w: 0, seq: 0 };
        b
    }
    fn remove(&mut self, idx: usize) -> Batch {
        let b = self.items[idx];
        let n = self.len as usize;
        for i in (idx + 1)..n {
            self.items[i - 1] = self.items[i];
        }
        self.len -= 1;
        self.items[self.len as usize] = Batch { w: 0, seq: 0 };
        b
    }
    fn slice(&self) -> &[Batch] {
        &self.items[..self.len as usize]
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    next: [u8; W],
    pc: [Wpc; W],
    gate: bool,
    gate_by: Holder,
    log_by: Holder,
    queue: SmallVec<MAX_LOG>,
    log: SmallVec<MAX_LOG>,
    tpc: Tpc,
    held: [SmallVec<2>; W],
    pending: Option<Batch>,
    jobs: u8,
    /// A hold scope is open (a frame's first poll), the batches submitted in it (`stash`, in
    /// submit order), the scopes still to open, and the scope's end.
    scope: bool,
    stash: SmallVec<MAX_LOG>,
    scopes: u8,
    rpc: Rpc,
}

struct WalGate {
    n: u8,
    jobs: u8,
    gated: bool,
    clear_early: bool,
    clear_held: bool,
    head_only: bool,
    /// A retention job is taken while the thread holds batches that came after it (`wal::run`:
    /// the intake goes on past a waiting step, which runs once those before it are logged).
    /// Off: only with nothing held, the code before it.
    job_while_held: bool,
    /// Hold scopes open (`Wal::hold`), and their rules: while one is open every submit joins
    /// the stash, whatever the gate (`join_stash`; off: one with the gate up is queued, and
    /// goes before the stash's earlier batches); its end queues the stash to the thread when
    /// the gate is up (`queue_if_gated`; off: it waits for the log a slow step holds).
    scopes: u8,
    join_stash: bool,
    queue_if_gated: bool,
    check_in_order: bool,
    check_never_waits: bool,
    check_complete: bool,
}

impl WalGate {
    fn none_held(s: &State) -> bool {
        s.held.iter().all(SmallVec::is_empty)
    }

    fn take_in(s: &mut State) {
        let b = s.queue.pop_front();
        s.held[b.w as usize].push(b);
    }
}

impl Model for WalGate {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            next: [1; W],
            pc: [Wpc::Idle; W],
            gate: false,
            gate_by: Holder::None,
            log_by: Holder::None,
            queue: SmallVec::empty(),
            log: SmallVec::empty(),
            tpc: Tpc::Top,
            held: [SmallVec::empty(); W],
            pending: None,
            jobs: self.jobs,
            scope: false,
            stash: SmallVec::empty(),
            scopes: self.scopes,
            rpc: Rpc::Idle,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Worker steps
        for w in 0..W {
            let wu = w as u8;
            match s.pc[w] {
                Wpc::Idle if s.next[w] <= self.n => {
                    if self.gated {
                        if s.gate_by == Holder::None {
                            let mut ns = *s;
                            ns.gate_by = Holder::Worker(wu);
                            ns.pc[w] = Wpc::Gated;
                            out.push(ns);
                        }
                    } else {
                        let mut ns = *s;
                        ns.pc[w] = Wpc::WaitLog;
                        out.push(ns);
                    }
                }
                // Hold(w): a scope is open, the batch joins its stash (under the gate's mutex)
                Wpc::Gated if s.scope && (self.join_stash || !s.gate) => {
                    let mut ns = *s;
                    ns.stash.push(Batch {
                        w: wu,
                        seq: s.next[w],
                    });
                    ns.gate_by = Holder::None;
                    ns.next[w] += 1;
                    ns.pc[w] = Wpc::Idle;
                    out.push(ns);
                }
                Wpc::Gated => {
                    if s.gate {
                        let mut ns = *s;
                        ns.queue.push(Batch {
                            w: wu,
                            seq: s.next[w],
                        });
                        ns.gate_by = Holder::None;
                        ns.next[w] += 1;
                        ns.pc[w] = Wpc::Idle;
                        out.push(ns);
                    } else {
                        let mut ns = *s;
                        ns.pc[w] = Wpc::WaitLog;
                        out.push(ns);
                    }
                }
                Wpc::WaitLog if s.log_by == Holder::None => {
                    let mut ns = *s;
                    ns.log_by = Holder::Worker(wu);
                    ns.pc[w] = Wpc::HasLog;
                    out.push(ns);
                }
                Wpc::HasLog => {
                    // Fits(w)
                    {
                        let mut ns = *s;
                        if self.gated {
                            ns.gate_by = Holder::None;
                        }
                        ns.pc[w] = Wpc::Writing;
                        out.push(ns);
                    }
                    // Rolls(w): the write takes a slow step, a roll or a sync past twice
                    // `flush_bytes` (`Log::rolls || Log::would_sync` in `Wal::submit_as` and
                    // `Wal::drain`): gated, it queues to the thread instead
                    {
                        let mut ns = *s;
                        if self.gated {
                            ns.gate = true;
                            ns.queue.push(Batch {
                                w: wu,
                                seq: s.next[w],
                            });
                            ns.gate_by = Holder::None;
                            ns.log_by = Holder::None;
                            ns.next[w] += 1;
                            ns.pc[w] = Wpc::Idle;
                        } else {
                            ns.pc[w] = Wpc::Rolling;
                        }
                        out.push(ns);
                    }
                }
                Wpc::Writing | Wpc::Rolling => {
                    let mut ns = *s;
                    ns.log.push(Batch {
                        w: wu,
                        seq: s.next[w],
                    });
                    ns.log_by = Holder::None;
                    ns.next[w] += 1;
                    ns.pc[w] = Wpc::Idle;
                    out.push(ns);
                }
                _ => {}
            }
        }

        // The hold scope: opened, and at its end the stash written as one group under the
        // log's lock, or queued to the thread with the gate up (a roll or a step under way, or
        // the stash itself rolls)
        match s.rpc {
            Rpc::Idle if !s.scope && s.scopes > 0 => {
                let mut ns = *s;
                ns.scope = true;
                ns.scopes -= 1;
                out.push(ns);
            }
            Rpc::Idle if s.scope && s.gate_by == Holder::None => {
                let mut ns = *s;
                ns.gate_by = Holder::Releaser;
                ns.rpc = Rpc::Gated;
                out.push(ns);
            }
            Rpc::Gated => {
                let queue = |ns: &mut State| {
                    for b in s.stash.slice() {
                        ns.queue.push(*b);
                    }
                    ns.stash = SmallVec::empty();
                    (ns.gate_by, ns.scope, ns.rpc) = (Holder::None, false, Rpc::Idle);
                };
                if s.gate && self.queue_if_gated {
                    let mut ns = *s;
                    queue(&mut ns);
                    out.push(ns);
                } else {
                    // Fits: the log's lock next
                    let mut ns = *s;
                    ns.rpc = Rpc::WaitLog;
                    out.push(ns);
                    // Rolls: the stash goes to the thread, which rolls
                    if !s.gate && !s.stash.is_empty() {
                        let mut ns = *s;
                        ns.gate = true;
                        queue(&mut ns);
                        out.push(ns);
                    }
                }
            }
            Rpc::WaitLog if s.log_by == Holder::None => {
                let mut ns = *s;
                (ns.log_by, ns.gate_by, ns.rpc) = (Holder::Releaser, Holder::None, Rpc::Writing);
                out.push(ns);
            }
            Rpc::Writing => {
                let mut ns = *s;
                for b in s.stash.slice() {
                    ns.log.push(*b);
                }
                ns.stash = SmallVec::empty();
                (ns.log_by, ns.scope, ns.rpc) = (Holder::None, false, Rpc::Idle);
                out.push(ns);
            }
            _ => {}
        }

        // WAL thread steps
        let none_held = Self::none_held(s);
        match s.tpc {
            Tpc::Top if s.gate_by == Holder::None => {
                // TopGate
                {
                    let mut ns = *s;
                    if !none_held && !self.clear_held {
                        ns.tpc = Tpc::Drain;
                    } else if s.gate && !s.queue.is_empty() {
                        Self::take_in(&mut ns);
                        ns.tpc = Tpc::Drain;
                    } else {
                        ns.gate = false;
                        ns.tpc = if none_held { Tpc::Idle } else { Tpc::Drain };
                    }
                    out.push(ns);
                }
                // EarlyClear
                if self.clear_early && s.gate && !s.queue.is_empty() {
                    let mut ns = *s;
                    ns.gate = false;
                    ns.tpc = if none_held { Tpc::Idle } else { Tpc::Drain };
                    out.push(ns);
                }
            }
            Tpc::Idle => {
                // Recv
                if !s.queue.is_empty() {
                    let mut ns = *s;
                    Self::take_in(&mut ns);
                    ns.tpc = Tpc::Drain;
                    out.push(ns);
                }
                // Job
                if s.jobs > 0 && s.gate_by == Holder::None {
                    let mut ns = *s;
                    if self.gated {
                        ns.gate = true;
                    }
                    ns.jobs -= 1;
                    ns.tpc = Tpc::JobLog;
                    out.push(ns);
                }
            }
            Tpc::Drain => {
                // Drain
                if !s.queue.is_empty() {
                    let mut ns = *s;
                    Self::take_in(&mut ns);
                    out.push(ns);
                }
                // JobHeld: the job, with batches held (each came after it: the model's jobs
                // are ordered against no batch)
                if self.job_while_held && s.jobs > 0 && s.gate_by == Holder::None {
                    let mut ns = *s;
                    if self.gated {
                        ns.gate = true;
                    }
                    ns.jobs -= 1;
                    ns.tpc = Tpc::JobLog;
                    out.push(ns);
                }
                // Pick
                for w in 0..W {
                    let len = s.held[w].len as usize;
                    let limit = if self.head_only { len.min(1) } else { len };
                    for i in 0..limit {
                        let mut ns = *s;
                        let b = ns.held[w].remove(i);
                        ns.pending = Some(b);
                        ns.tpc = Tpc::Append;
                        out.push(ns);
                    }
                }
            }
            Tpc::JobLog if s.log_by == Holder::None => {
                let mut ns = *s;
                ns.log_by = Holder::Thread;
                ns.tpc = Tpc::Slow;
                out.push(ns);
            }
            Tpc::Slow => {
                let mut ns = *s;
                ns.log_by = Holder::None;
                ns.tpc = Tpc::Top;
                out.push(ns);
            }
            Tpc::Append if s.log_by == Holder::None => {
                let mut ns = *s;
                ns.log_by = Holder::Thread;
                ns.tpc = Tpc::Appending;
                out.push(ns);
            }
            Tpc::Appending => {
                let mut ns = *s;
                ns.log.push(s.pending.unwrap());
                ns.log_by = Holder::None;
                ns.pending = None;
                ns.tpc = Tpc::Top;
                out.push(ns);
            }
            _ => {}
        }
    }

    fn check_inv(&self, s: &State, has_next: bool) -> Result<(), &'static str> {
        if self.check_in_order {
            for w in 0..W {
                let mut expected = 1u8;
                for b in s.log.slice() {
                    if b.w as usize == w {
                        if b.seq != expected {
                            return Err("InOrder");
                        }
                        expected += 1;
                    }
                }
            }
        }
        if self.check_never_waits {
            let slow_holder = (s.log_by == Holder::Thread
                && matches!(s.tpc, Tpc::Slow | Tpc::Appending))
                || (0..W).any(|v| s.log_by == Holder::Worker(v as u8) && s.pc[v] == Wpc::Rolling);
            if slow_holder && (s.pc.contains(&Wpc::WaitLog) || s.rpc == Rpc::WaitLog) {
                return Err("NeverWaitsOnSlow");
            }
        }
        if self.check_complete && !has_next {
            let ok = s.log.len as usize == (self.n as usize) * W
                && s.jobs == 0
                && s.queue.is_empty()
                && Self::none_held(s)
                && !s.scope
                && s.stash.is_empty();
            if !ok {
                return Err("Complete");
            }
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
fn run_cfg(
    gated: bool,
    clear_early: bool,
    clear_held: bool,
    head_only: bool,
    job_while_held: bool,
    in_order: bool,
    never_waits: bool,
    complete: bool,
) -> CheckResult {
    run_held(
        (gated, clear_early, clear_held, head_only, job_while_held),
        (0, true, true),
        (in_order, never_waits, complete),
    )
}

/// `run_cfg` with `scopes` hold scopes and their rules `join_stash`, `queue_if_gated`.
fn run_held(
    (gated, clear_early, clear_held, head_only, job_while_held): (bool, bool, bool, bool, bool),
    (scopes, join_stash, queue_if_gated): (u8, bool, bool),
    (in_order, never_waits, complete): (bool, bool, bool),
) -> CheckResult {
    check_safety(&WalGate {
        n: 2,
        jobs: 1,
        gated,
        clear_early,
        clear_held,
        head_only,
        job_while_held,
        scopes,
        join_stash,
        queue_if_gated,
        check_in_order: in_order,
        check_never_waits: never_waits,
        check_complete: complete,
    })
}

pub fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "wal/MC_gate_hold",
            spec: "WalGate",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_held(
                    (true, false, false, true, true),
                    (2, true, true),
                    (true, true, true),
                )
            },
        },
        Case {
            name: "wal/MC_gate_hold_queued_past",
            spec: "WalGate",
            source_file: file!(),
            expect: Some("InOrder"),
            nightly: false,
            run: || {
                run_held(
                    (true, false, false, true, true),
                    (2, false, true),
                    (true, false, false),
                )
            },
        },
        Case {
            name: "wal/MC_gate_hold_waits",
            spec: "WalGate",
            source_file: file!(),
            expect: Some("NeverWaitsOnSlow"),
            nightly: false,
            run: || {
                run_held(
                    (true, false, false, true, true),
                    (2, true, false),
                    (false, true, false),
                )
            },
        },
        Case {
            name: "wal/MC_gate",
            spec: "WalGate",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_cfg(true, false, false, true, true, true, true, true),
        },
        Case {
            name: "wal/MC_gate_job_idle",
            spec: "WalGate",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_cfg(true, false, false, true, false, true, true, true),
        },
        Case {
            name: "wal/MC_gate_any_held",
            spec: "WalGate",
            source_file: file!(),
            expect: Some("InOrder"),
            nightly: false,
            run: || run_cfg(true, false, false, false, true, true, false, false),
        },
        Case {
            name: "wal/MC_gate_clear_early",
            spec: "WalGate",
            source_file: file!(),
            expect: Some("InOrder"),
            nightly: false,
            run: || run_cfg(true, true, false, true, true, true, false, false),
        },
        Case {
            name: "wal/MC_gate_clear_held",
            spec: "WalGate",
            source_file: file!(),
            expect: Some("InOrder"),
            nightly: false,
            run: || run_cfg(true, false, true, true, true, true, false, false),
        },
        Case {
            name: "wal/MC_gate_ungated",
            spec: "WalGate",
            source_file: file!(),
            expect: Some("NeverWaitsOnSlow"),
            nightly: false,
            run: || run_cfg(false, false, false, true, true, false, true, false),
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases() {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }
}
