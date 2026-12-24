//! Deletes followed to every copy within the deletion bound (docs/ARCHITECTURE.md,
//! "Deletes followed to every copy"). Two models, each a rule per switch and a config per rule
//! that must fail without it:
//!
//! - `Followed`: one stream on two nodes, deleted once; each node's pass (the cleaner, the
//!   archive's pass), repair, crashes, restarts, and stores that fail to
//!   answer. Rules Rewrite, ByDeleteTime, Persist, Seal, Retry, Sweep.
//! - `FollowedDisk`: one node's disk in detail (the review of an earlier change): sealed segments, the
//!   active one, spare files that were segments, a sealed segment's slack, the node's own
//!   bounds dropping a doomed segment before the rewrite is due, reads that fail, seals with no
//!   spare ready, a fast clock where the delete was made, late batches, and a roll that crashes
//!   between its manifest and its cut. Rules Clamp, LateDeleteTime, RemoveDoomed, Residue,
//!   Abort, SlackCut, Held.
//! - `Asked`: one delete request on its way to three nodes (finding 9), writers
//!   starting and appending meanwhile, the request or its answer lost. Rule Once.
//! - `Counted`: what a node that takes a delete hears of the others, all asked at once, while
//!   the stream moves. Rules EachList, BothAnswers, Named, Again.
//! - `Recorded`: the delete's record on its way to the stream's nodes while they take lists of
//!   nodes and settle them. Rules AtAck, Since, After.
//!
//! The code, by action:
//!   Learn      `Store::set_floor` (`Inner::doom`), its time clamped to the node's clock
//!   Again      `Store::set_floor` for the stream deleted again (`Inner::doom`)
//!   Late       `Inner::settle`: a batch of a deleted log durable after the delete
//!   Retain     `Node::retain_segments`, the node's own bounds (`Wal::drop_removing`)
//!   Pass       `Node::follow_deletes` (`Wal::scrub`, `Store::scrubbed`), then the rewrite
//!              (`Node::whole`, `copy_forward`), the archive's pass
//!   RollCrash  `Log::roll` crashing between its manifest and its cut (`Log::slack`)
//!   Crash      a restart: what is doomed and the residue are in the checkpoint
//!
//! `Asked`, by action:
//!   Send       `MeshClient::once` (the frames gateway's `Gateway::forward`, the Rust SDK's
//!              `Client::delete`), `Node::forward_once` (a node that does not hold the stream)
//!   Apply      `Node::delete_stream`: the floor from the writers there are now
//!   Lose       the request or its answer lost: Once says the outcome is unknown, without it
//!              the request goes to the next node
//!   Start, Ack a writer that starts (its epoch the clock's, above the floor) and appends
//!
//! `Counted`, by action:
//!   Begin      `Node::delete_as` (its own writers and promise first)
//!   Writers, Promise, Silent  `Node::ask_peers`: one peer's answers, in that order, or none
//!   HandOff    `Node::hand_off_stream`: the leaving node gives what it holds, then lets go
//!   Settle     `Node::settle` at the node that took the delete: it follows the others, and
//!              goes by the earlier list no more
//!   Finish     `node::unheard` over `Node::owner_lists` and the lists the answers name
//!
//! `Recorded`, by action:
//!   Store      `Node::append_waiting`: the record durable here, or confirmed by the peer
//!   Take       `Node::adopt`: a node goes by the next list, and keeps those before (`since`)
//!   Follow, Settle  `Node::hand_off`: a node follows the logs of the nodes of the lists since it
//!              settled, each once that one goes by the list too, then goes by that list alone
//!   Finish     `Node::delete_as` after the acknowledgement: `Node::owner_lists` read again

use crate::checker::{Case, CheckResult, Model, check_safety};

const NONE: i8 = -1;

fn min2(a: i8, b: i8) -> i8 {
    if a == NONE {
        b
    } else if b == NONE || a < b {
        a
    } else {
        b
    }
}

// ---------------------------------------------------------------------------------------------
// Followed

const NODES: usize = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Disk {
    None,
    Sealed,
    Active,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct FState {
    clock: i8,
    /// When the stream was deleted (`NONE`: not yet).
    del: i8,
    up: [bool; NODES],
    up_at: [i8; NODES],
    /// Ticks it was down since the delete.
    away: [i8; NODES],
    /// It applied the delete (its floor is in its summary: for good).
    learned: [bool; NODES],
    /// The delete's time as its cleaner counts it (`NONE`: nothing doomed).
    doomed: [i8; NODES],
    disk: [Disk; NODES],
    last: [i8; NODES],
    /// Its removal of the stream's pack objects is to do.
    pending: [bool; NODES],
    /// Its archive pass has the delete to look at.
    noted: [bool; NODES],
    pack_obj: bool,
    chunks: bool,
    /// The node that archives now has looked at everything since it began to.
    swept: bool,
    fails: u8,
    crashes: u8,
    /// Crashes, restarts and the stores' failures since the delete: each may cost a pass.
    late: i8,
}

#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Copy)]
struct Followed {
    bound: i8,
    due: i8,
    every: i8,
    repair: i8,
    max_clock: i8,
    max_crashes: u8,
    max_fails: u8,
    rewrite: bool,
    by_delete_time: bool,
    persist: bool,
    seal: bool,
    retry: bool,
    sweep: bool,
}

const FOLLOWED: Followed = Followed {
    bound: 4,
    due: 3,
    every: 2,
    repair: 3,
    max_clock: 10,
    max_crashes: 2,
    max_fails: 1,
    rewrite: true,
    by_delete_time: true,
    persist: true,
    seal: true,
    retry: true,
    sweep: true,
};

/// The first node up archives (its heartbeat is fresh; the others' are not).
fn archiver(up: &[bool; NODES]) -> Option<usize> {
    (0..NODES).find(|&n| up[n])
}

impl Followed {
    fn late1(s: &FState) -> i8 {
        if s.del != NONE { s.late + 1 } else { s.late }
    }

    fn cleaned(&self, s: &FState, n: usize) -> Disk {
        if self.rewrite
            && s.doomed[n] != NONE
            && s.clock - s.doomed[n] >= self.due
            && (s.disk[n] == Disk::Sealed || self.seal)
        {
            Disk::None
        } else {
            s.disk[n]
        }
    }
}

impl Model for Followed {
    type State = FState;

    fn init(&self) -> Vec<FState> {
        let mut out = vec![];
        for d0 in [Disk::Sealed, Disk::Active] {
            for d1 in [Disk::Sealed, Disk::Active] {
                out.push(FState {
                    clock: 0,
                    del: NONE,
                    up: [true; NODES],
                    up_at: [0; NODES],
                    away: [0; NODES],
                    learned: [false; NODES],
                    doomed: [NONE; NODES],
                    disk: [d0, d1],
                    last: [0; NODES],
                    pending: [false; NODES],
                    noted: [false; NODES],
                    pack_obj: true,
                    chunks: true,
                    swept: true,
                    fails: 0,
                    crashes: 0,
                    late: 0,
                });
            }
        }
        out
    }

    fn next(&self, s: &FState, out: &mut Vec<FState>) {
        // Delete: applied on every node up (a majority acknowledges it).
        if s.del == NONE && s.up.iter().any(|&u| u) {
            let mut t = *s;
            t.del = s.clock;
            for n in 0..NODES {
                t.learned[n] = s.up[n];
                t.doomed[n] = if s.up[n] { s.clock } else { NONE };
                t.pending[n] = s.up[n];
                t.noted[n] = s.up[n];
            }
            out.push(t);
        }
        // Tick: time passes while every node up keeps its pass and its repair.
        if s.clock < self.max_clock
            && (0..NODES).all(|n| !s.up[n] || s.clock - s.last[n] < self.every)
            && (0..NODES).all(|n| {
                !(s.up[n] && s.del != NONE && !s.learned[n])
                    || s.clock - s.up_at[n].max(s.del) < self.repair
            })
        {
            let mut t = *s;
            t.clock += 1;
            for n in 0..NODES {
                if s.del != NONE && !s.up[n] {
                    t.away[n] += 1;
                }
            }
            out.push(t);
        }
        let upn = s.up.iter().filter(|&&u| u).count();
        for n in 0..NODES {
            // Learn(n): a node that was down meets the floors record by repair.
            if s.del != NONE && s.up[n] && !s.learned[n] {
                let mut t = *s;
                t.learned[n] = true;
                t.doomed[n] = if self.by_delete_time { s.del } else { s.clock };
                t.pending[n] = true;
                t.noted[n] = true;
                out.push(t);
            }
            // Roll(n)
            if s.up[n] && s.disk[n] == Disk::Active {
                let mut t = *s;
                t.disk[n] = Disk::Sealed;
                out.push(t);
            }
            // Pass(n)
            if s.up[n] {
                let mut base = *s;
                base.last[n] = s.clock;
                let c = self.cleaned(s, n);
                base.disk[n] = c;
                base.doomed[n] = if c == Disk::None { NONE } else { s.doomed[n] };
                base.noted[n] = false;
                let arch = archiver(&s.up);
                let is_arch = arch == Some(n);
                let looks = is_arch && !s.swept && self.sweep;
                base.chunks = s.chunks && !(is_arch && s.learned[n] && (s.noted[n] || looks));
                base.swept = s.swept || is_arch;
                // the archive's pass: the store may not answer
                if s.pending[n] {
                    let mut t = base;
                    t.pack_obj = false;
                    t.pending[n] = false;
                    out.push(t);
                    if s.fails < self.max_fails {
                        let mut t = base;
                        t.fails += 1;
                        t.late = Self::late1(s);
                        t.pending[n] = self.retry;
                        out.push(t);
                    }
                } else {
                    out.push(base);
                }
            }
            // Crash(n): what is in RAM is lost; what is doomed is in the checkpoint.
            if s.up[n] && s.crashes < self.max_crashes && upn > 1 {
                let mut t = *s;
                t.up[n] = false;
                t.doomed[n] = if self.persist { s.doomed[n] } else { NONE };
                t.noted[n] = false;
                t.crashes += 1;
                t.late = Self::late1(s);
                // (another node archives now: it begins with a look at everything)
                t.swept = s.swept && archiver(&s.up) != Some(n);
                out.push(t);
            }
            // Restart(n)
            if !s.up[n] {
                let mut t = *s;
                t.up[n] = true;
                t.up_at[n] = s.clock;
                t.last[n] = s.clock;
                t.swept = s.swept && archiver(&t.up) == archiver(&s.up);
                // (its first pass is an interval after it starts)
                t.late = Self::late1(s);
                out.push(t);
            }
        }
    }

    fn check_inv(&self, s: &FState, _has_next: bool) -> Result<(), &'static str> {
        // TypeOK holds by construction (`Disk`, and `doomed` is NONE or a clock reading).
        // Followed: past the bound nothing of the stream is on the disk of a node that is up,
        // its time down since the delete added, nor in the archive, the
        // longest time a node was down added; each crash, restart and failure of a store to
        // answer since the delete adds a pass.
        let past = |extra: i8| {
            s.del != NONE
                && i32::from(s.clock - s.del)
                    > i32::from(self.bound)
                        + i32::from(self.every) * i32::from(s.late)
                        + i32::from(extra)
        };
        let longest = *s.away.iter().max().unwrap();
        if past(longest) && (s.pack_obj || s.chunks) {
            return Err("Followed");
        }
        for n in 0..NODES {
            if s.up[n] && past(s.away[n]) && s.disk[n] != Disk::None {
                return Err("Followed");
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// FollowedDisk

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct DState {
    clock: i8,
    del: i8,
    up: bool,
    learned: bool,
    del_at: i8,
    /// The steps' oldest time (`NONE`: no step).
    doomed: i8,
    /// Since when the spares, the active tail and sealed slack are to be scrubbed.
    residue: i8,
    /// Sealed segments that hold the stream's bytes.
    segs: u8,
    /// The active segment holds them.
    act: bool,
    /// A spare file holds them (it was a segment).
    spare: bool,
    /// A sealed segment's file holds them past its records.
    slack: bool,
    /// Another stream's retained batches are in the doomed segments.
    other: bool,
    lost: bool,
    failing: bool,
    last: i8,
    fails: u8,
    crashes: u8,
    late: i8,
    /// Ticks the node was down since the delete.
    away: i8,
    /// The stream was deleted again.
    again: bool,
}

#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Copy)]
struct FollowedDisk {
    bound: i8,
    due: i8,
    every: i8,
    segs: u8,
    skew: i8,
    late_win: i8,
    max_clock: i8,
    /// Reads that fail, seals with no spare ready and late batches, in all.
    max_fails: u8,
    max_crashes: u8,
    /// The record's time is taken no later than this node's clock.
    clamp: bool,
    /// A late batch is doomed at the delete's time (false: at its arrival).
    late_delete_time: bool,
    /// A drop of a doomed segment removes its file, by the node's bounds too (false: they
    /// recycle it into a spare, as for any segment).
    remove_doomed: bool,
    /// The spares and the active tail are to be scrubbed from a delete on, whatever drops its
    /// segments (false: only a rewrite scrubs them).
    residue: bool,
    /// A read that fails stops the rewrite (false: what does not read goes with its segment).
    abort: bool,
    /// The scrub cuts each sealed segment past its records, every one the open found (false:
    /// only the spares and the active tail).
    slack_cut: bool,
    /// A delete dooms only what the disk still holds (`Inner::doom` below `Inner::floor`;
    /// false: it dooms the log as far as the stream's top ever was).
    held: bool,
    /// The invariants checked.
    check: &'static [&'static str],
}

const FOLLOWED_DISK: FollowedDisk = FollowedDisk {
    bound: 4,
    due: 3,
    every: 2,
    segs: 2,
    skew: 1,
    late_win: 3,
    max_clock: 12,
    max_fails: 1,
    max_crashes: 1,
    clamp: true,
    late_delete_time: true,
    remove_doomed: true,
    residue: true,
    abort: true,
    slack_cut: true,
    held: true,
    check: &["Followed", "NothingElseLost", "Said", "Cleared"],
};

impl FollowedDisk {
    fn late1(s: &DState) -> i8 {
        if s.del != NONE { s.late + 1 } else { s.late }
    }

    fn holds(s: &DState) -> bool {
        s.segs > 0 || s.act || s.spare || s.slack
    }

    fn oldest(s: &DState) -> i8 {
        min2(s.doomed, s.residue)
    }
}

impl Model for FollowedDisk {
    type State = DState;

    fn init(&self) -> Vec<DState> {
        let mut out = vec![];
        for segs in 0..=self.segs {
            for act in [false, true] {
                // (a spare may hold what a segment the node's bounds dropped before the delete
                // held, and a sealed segment's slack what its recycled file held)
                for spare in [false, true] {
                    for slack in [false, true] {
                        out.push(DState {
                            clock: 0,
                            del: NONE,
                            up: true,
                            learned: false,
                            del_at: NONE,
                            doomed: NONE,
                            residue: NONE,
                            segs,
                            act,
                            spare,
                            slack,
                            other: true,
                            lost: false,
                            failing: false,
                            last: 0,
                            fails: 0,
                            crashes: 0,
                            late: 0,
                            away: 0,
                            again: false,
                        });
                    }
                }
            }
        }
        out
    }

    fn next(&self, s: &DState, out: &mut Vec<DState>) {
        // Delete
        if s.del == NONE {
            let mut t = *s;
            t.del = s.clock;
            out.push(t);
        }
        // Learn: the record is applied here (now, or by repair a little later).
        if s.del != NONE && s.up && !s.learned {
            let at = if self.clamp {
                min2(s.del + self.skew, s.clock)
            } else {
                s.del + self.skew
            };
            let mut t = *s;
            t.learned = true;
            t.del_at = at;
            t.doomed = if s.segs > 0 || s.act || !self.held {
                at
            } else {
                NONE
            };
            t.residue = if self.residue { at } else { NONE };
            out.push(t);
        }
        // Again: the stream deleted again, its bytes here or not (a pass may have removed
        // them): Held dooms only what the disk holds.
        if s.learned && s.up && !s.again {
            let mut t = *s;
            t.again = true;
            if s.segs > 0 || s.act || !self.held {
                t.doomed = min2(s.doomed, s.clock);
            }
            t.residue = if self.residue {
                min2(s.residue, s.clock)
            } else {
                NONE
            };
            out.push(t);
        }
        // Late
        if s.learned
            && s.up
            && !s.act
            && s.clock - s.del <= self.late_win
            && s.fails < self.max_fails
        {
            let mut t = *s;
            t.act = true;
            t.doomed = if self.late_delete_time {
                min2(s.doomed, s.del_at)
            } else {
                min2(s.doomed, s.clock)
            };
            // (one that lands after the rewrite costs a pass more; counted with the failures)
            t.late = Self::late1(s);
            t.fails += 1;
            out.push(t);
        }
        // Roll
        if s.up && s.act && s.segs < self.segs {
            let mut t = *s;
            t.act = false;
            t.segs += 1;
            out.push(t);
        }
        // RollCrash: a roll that crashes after the manifest names the active segment sealed,
        // before it is cut past its records: a recycled file keeps what it held there.
        if s.up && s.act && s.segs < self.segs && s.crashes < self.max_crashes {
            let mut t = *s;
            t.act = false;
            t.segs += 1;
            t.slack = s.slack || s.spare;
            t.up = false;
            t.failing = false;
            t.crashes += 1;
            t.late = Self::late1(s);
            out.push(t);
        }
        // Retain
        if s.up && s.segs > 0 {
            let mut t = *s;
            t.segs -= 1;
            t.spare = s.spare || !self.remove_doomed;
            t.doomed = if t.segs == 0 && !s.act {
                NONE
            } else {
                s.doomed
            };
            out.push(t);
        }
        // ReadFails
        if s.del != NONE && s.up && !s.failing && s.fails < self.max_fails {
            let mut t = *s;
            t.failing = true;
            t.fails += 1;
            t.late = Self::late1(s);
            out.push(t);
        }
        // Pass
        if s.up {
            let oldest = Self::oldest(s);
            let due = oldest != NONE && s.clock - oldest >= self.due;
            if !due {
                let mut t = *s;
                t.last = s.clock;
                out.push(t);
            } else {
                for sealed in [false, true] {
                    if !sealed && s.fails >= self.max_fails {
                        continue;
                    }
                    let segs = s.segs + u8::from(s.act && sealed);
                    let a = s.act && !sealed;
                    let keep = s.failing && self.abort;
                    let s2 = if !keep && s.doomed != NONE { 0 } else { segs };
                    let mut t = *s;
                    t.last = s.clock;
                    t.act = a;
                    t.segs = s2;
                    t.lost = s.lost || (s.failing && !self.abort && segs > 0 && s.other);
                    t.spare = false;
                    t.residue = NONE;
                    t.doomed = if s2 == 0 && !a { NONE } else { s.doomed };
                    t.failing = false;
                    t.fails = s.fails + u8::from(s.act && !sealed);
                    t.late = s.late + i8::from(s.act && !sealed && s.del != NONE);
                    t.slack = s.slack && !self.slack_cut;
                    out.push(t);
                }
            }
        }
        // Crash: a restart; what is doomed and the residue are in the checkpoint.
        if s.up && s.crashes < self.max_crashes {
            let mut t = *s;
            t.up = false;
            t.failing = false;
            t.crashes += 1;
            t.late = Self::late1(s);
            out.push(t);
        }
        // Restart
        if !s.up {
            let mut t = *s;
            t.up = true;
            t.last = s.clock;
            t.late = Self::late1(s);
            out.push(t);
        }
        // Tick: the record reaches the node within a pass of the delete, or of its start.
        if s.clock < self.max_clock
            && (!s.up || s.clock - s.last < self.every)
            && !(s.up && s.del != NONE && !s.learned)
        {
            let mut t = *s;
            t.clock += 1;
            if s.del != NONE && !s.up {
                t.away += 1;
            }
            out.push(t);
        }
    }

    fn check_inv(&self, s: &DState, _has_next: bool) -> Result<(), &'static str> {
        // Followed: past the bound nothing of the stream is on the disk of the node, up, its
        // time down since the delete added, and a pass for each crash, start, failure and late
        // batch since the delete (at the code, one for each `DOOM_PASS_BYTES` the rewrite
        // copies past the first).
        let on = |inv| self.check.contains(&inv);
        if on("Followed")
            && s.up
            && s.del != NONE
            && i32::from(s.clock - s.del)
                > i32::from(self.bound)
                    + i32::from(self.every) * i32::from(s.late)
                    + i32::from(s.away)
            && Self::holds(s)
        {
            return Err("Followed");
        }
        // NothingElseLost: following a delete drops no batch another stream retains.
        if on("NothingElseLost") && s.lost {
            return Err("NothingElseLost");
        }
        // Said: a node whose disk may hold bytes of a deleted stream says so.
        if on("Said") && s.learned && Self::holds(s) && Self::oldest(s) == NONE {
            return Err("Said");
        }
        // Cleared: what is doomed is on the disk: no step outlives the segments it dooms (a
        // step no segment is at or below never clears, and the node says forever that a
        // delete is not followed).
        if on("Cleared") && s.doomed != NONE && s.segs == 0 && !s.act {
            return Err("Cleared");
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// Asked

/// Writers, and nodes a request may be sent to.
const WRITERS: u8 = 2;
const ASKED_NODES: u8 = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Req {
    /// To send, to a node not tried yet.
    ToSend,
    /// Sent to a node; whether that node applied it.
    At(bool),
    /// Answered: the delete is done.
    Done,
    /// No node took the dial: nothing was sent.
    Failed,
    /// Sent, and no answer: it may be done (Once).
    Unknown,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct AState {
    /// Writers started: writer `w` has epoch `w + 1`, the clock's (each above the one before).
    started: u8,
    /// Writers that started after the request was first applied.
    after: u8,
    acked: u8,
    stored: u8,
    /// The stream's floor: batches of an epoch below it are deleted (0: none).
    floor: u8,
    /// How many times the request was applied.
    applied: u8,
    req: Req,
    tried: u8,
    /// It was sent to a node (none: a failure says nothing was done).
    sent: bool,
}

/// `once`: a request a node may have applied is not sent to another (`MeshClient::once`).
struct Asked {
    once: bool,
}

impl Model for Asked {
    type State = AState;

    fn init(&self) -> Vec<AState> {
        vec![AState {
            started: 0,
            after: 0,
            acked: 0,
            stored: 0,
            floor: 0,
            applied: 0,
            req: Req::ToSend,
            tried: 0,
            sent: false,
        }]
    }

    fn next(&self, s: &AState, out: &mut Vec<AState>) {
        // Start: a writer, above every one before it
        if s.started < WRITERS {
            let bit = 1 << s.started;
            out.push(AState {
                started: s.started + 1,
                after: s.after | if s.applied > 0 { bit } else { 0 },
                ..*s
            });
        }
        // Ack: a batch of a started writer, refused below the floor
        for w in 0..s.started {
            if s.acked & (1 << w) == 0 && w + 1 >= s.floor {
                out.push(AState {
                    acked: s.acked | 1 << w,
                    stored: s.stored | 1 << w,
                    ..*s
                });
            }
        }
        match s.req {
            Req::ToSend => {
                let left: Vec<u8> = (0..ASKED_NODES).filter(|n| s.tried & 1 << n == 0).collect();
                // every node tried: none answered (after one was sent, it may be done)
                if left.is_empty() {
                    out.push(AState {
                        req: if s.sent { Req::Unknown } else { Req::Failed },
                        ..*s
                    });
                }
                for n in left {
                    let tried = s.tried | 1 << n;
                    // the dial fails: nothing sent
                    out.push(AState { tried, ..*s });
                    out.push(AState {
                        tried,
                        req: Req::At(false),
                        sent: true,
                        ..*s
                    });
                }
            }
            Req::At(applied) => {
                // Apply: the floor above every writer there is now (none: nothing deleted)
                if !applied {
                    let floor = if s.started == 0 {
                        s.floor
                    } else {
                        s.floor.max(s.started + 1)
                    };
                    let kept = (0..WRITERS)
                        .filter(|w| w + 1 >= floor)
                        .fold(0, |m, w| m | 1 << w);
                    out.push(AState {
                        floor,
                        stored: s.stored & kept,
                        applied: s.applied + 1,
                        req: Req::At(true),
                        ..*s
                    });
                } else {
                    out.push(AState {
                        req: Req::Done,
                        ..*s
                    });
                }
                // Lose: the request or its answer
                out.push(AState {
                    req: if self.once { Req::Unknown } else { Req::ToSend },
                    ..*s
                });
            }
            Req::Done | Req::Failed | Req::Unknown => {}
        }
    }

    fn check_inv(&self, s: &AState, _: bool) -> Result<(), &'static str> {
        // Kept: one request deletes no writer that started after it was applied
        if s.acked & s.after & !s.stored != 0 {
            return Err("Kept");
        }
        // Told: a delete said done was applied; one said failed was not
        if (s.req == Req::Done && s.applied == 0) || (s.req == Req::Failed && s.applied > 0) {
            return Err("Told");
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// Counted

/// The stream's nodes by the list before the move and by the list now, as masks: node 0 leaves,
/// node 3 is new.
const LISTS: [u8; 2] = [0b0111, 0b1110];

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct CState {
    /// The nodes that hold a writer's batch, and an owner's promise.
    held: [u8; 2],
    /// Whether each was acknowledged before the delete began.
    before: [bool; 2],
    /// The node that took the delete (`NONE`: not yet).
    taker: i8,
    /// The nodes that answered each question, and those that answer no more.
    answered: [u8; 2],
    silent: u8,
    /// The delete heard of the writer, and of the owner.
    found: [bool; 2],
    /// The node that took it settled: it goes by the list now alone.
    settled: bool,
    done: bool,
}

/// `lists`: enough of the stream's nodes answer by the list before (bit 0), and by the one now
/// (bit 1). `both`: a node counts only once it answered both questions. `named`: a list an
/// answer names counts, not only those the node that took the delete went by (node 3 is new:
/// it never went by the one before). `again`: that node looks at what it holds itself once
/// more after the answers.
#[derive(Clone, Copy)]
struct Counted {
    lists: u8,
    both: bool,
    named: bool,
    again: bool,
}

const COUNTED: Counted = Counted {
    lists: 0b11,
    both: true,
    named: true,
    again: true,
};

impl Model for Counted {
    type State = CState;

    fn init(&self) -> Vec<CState> {
        vec![CState {
            held: [0; 2],
            before: [false; 2],
            taker: NONE,
            answered: [0; 2],
            silent: 0,
            found: [false; 2],
            settled: false,
            done: false,
        }]
    }

    fn next(&self, s: &CState, out: &mut Vec<CState>) {
        if s.done {
            return;
        }
        for n in 0..4u8 {
            let bit = 1 << n;
            // Store: the writer's batch, or the owner's promise, reaches a node
            for k in 0..2 {
                if s.held[k] & bit == 0 {
                    let mut t = *s;
                    t.held[k] |= bit;
                    out.push(t);
                }
            }
            if s.taker == NONE {
                // Begin, at a node of the list now. Either was acknowledged at two nodes of the
                // list before (by a node that had not heard of the move) or of the one now (by
                // one that settled)
                if LISTS[1] & bit != 0 {
                    let acked = |h: u8| LISTS.iter().any(|l| (h & l).count_ones() >= 2);
                    out.push(CState {
                        before: s.held.map(acked),
                        taker: n as i8,
                        answered: [bit; 2],
                        found: s.held.map(|h| h & bit != 0),
                        ..*s
                    });
                }
                continue;
            }
            if s.silent & bit != 0 || s.answered[1] & bit != 0 {
                continue;
            }
            // Writers, then Promise
            let k = usize::from(s.answered[0] & bit != 0);
            let mut t = *s;
            t.answered[k] |= bit;
            t.found[k] |= s.held[k] & bit != 0;
            out.push(t);
            // Silent, at either
            out.push(CState {
                silent: s.silent | bit,
                ..*s
            });
        }
        // HandOff: every node of the list now holds what node 0 does, and it lets go
        if s.held.iter().any(|h| h & 1 != 0) {
            let give = |h: u8| if h & 1 != 0 { LISTS[1] } else { h };
            out.push(CState {
                held: s.held.map(give),
                ..*s
            });
        }
        if s.taker == NONE {
            return;
        }
        let me = 1u8 << s.taker;
        // Settle
        if !s.settled {
            out.push(CState {
                held: s.held.map(|h| if h != 0 { h | me } else { h }),
                settled: true,
                ..*s
            });
        }
        // Finish: each answered or is silent, and at most one node of a list is
        if s.answered[1] | s.silent == 0b1111 {
            let counted = s.answered[usize::from(self.both)];
            // (nodes 0 to 2 went by the list before, and have not settled)
            let own = s.taker != 3 && !s.settled;
            let before = own || (self.named && counted & !me & LISTS[0] != 0);
            let by = self.lists & if before { 0b11 } else { 0b10 };
            let met = |i: usize| (LISTS[i] & counted).count_ones() + 1 >= LISTS[i].count_ones();
            if (0..2).all(|i| by >> i & 1 == 0 || met(i)) {
                let mut t = *s;
                for k in 0..2 {
                    t.found[k] |= self.again && s.held[k] & me != 0;
                }
                t.done = true;
                out.push(t);
            }
        }
    }

    fn check_inv(&self, s: &CState, _: bool) -> Result<(), &'static str> {
        // a delete that is done is above what was acknowledged before it began: a writer it did
        // not hear of brings its batches back, an owner it did not hear of is not deleted, and
        // an older one's delete is not refused
        match (0..2).find(|&k| s.done && s.before[k] && !s.found[k]) {
            Some(0) => Err("WriterDeleted"),
            Some(_) => Err("OwnerHeard"),
            None => Ok(()),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Recorded

/// The stream's nodes by each list, in the order they are taken, as masks. Node 0 takes the
/// delete by the first and sends its record to node 1.
const TAKEN: [u8; 3] = [0b0011, 0b1100, 0b0111];
/// The same, of lists that share nodes: the delete can end before node 0 settles one.
const OVERLAP: [u8; 3] = [0b0011, 0b0111, 0b1011];

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct RState {
    /// The nodes that applied the record, and those node 0 knows did.
    held: u8,
    acked: u8,
    /// The list each node goes by, and the one it last settled.
    at: [u8; 4],
    settled: [u8; 4],
    /// The nodes whose logs each followed to their end since it took its list.
    followed: [u8; 4],
    done: bool,
}

/// `at_ack`: the record counts by the lists node 0 goes by once it is acknowledged, not only the
/// one it began with. `since`: by each since it settled, not only the last. `after`: a node
/// settles a list with the logs of nodes that go by it already (false: whichever they go by).
#[derive(Clone, Copy)]
struct Recorded {
    lists: [u8; 3],
    at_ack: bool,
    since: bool,
    after: bool,
}

const RECORDED: Recorded = Recorded {
    lists: TAKEN,
    at_ack: true,
    since: true,
    after: true,
};

impl Model for Recorded {
    type State = RState;

    fn init(&self) -> Vec<RState> {
        vec![RState {
            held: 0,
            acked: 0,
            at: [0; 4],
            settled: [0; 4],
            followed: [0; 4],
            done: false,
        }]
    }

    fn next(&self, s: &RState, out: &mut Vec<RState>) {
        // Store, at node 0 or at the peer it is sent to
        for bit in [1u8, 2] {
            if s.acked & bit == 0 {
                out.push(RState {
                    held: s.held | bit,
                    acked: s.acked | bit,
                    ..*s
                });
            }
        }
        for n in 0..4 {
            // Take
            if usize::from(s.at[n]) + 1 < self.lists.len() {
                let mut t = *s;
                t.at[n] += 1;
                t.followed[n] = 0;
                out.push(t);
            }
            if s.settled[n] == s.at[n] {
                continue;
            }
            // Follow
            let from = (s.settled[n]..s.at[n]).fold(0, |m, l| m | self.lists[usize::from(l)]);
            for p in (0..4).filter(|&p| p != n && from >> p & 1 != 0) {
                if s.followed[n] >> p & 1 == 0 && (!self.after || s.at[p] >= s.at[n]) {
                    let mut t = *s;
                    t.followed[n] |= 1 << p;
                    t.held |= (s.held >> p & 1) << n;
                    out.push(t);
                }
            }
            // Settle
            if from & !(s.followed[n] | 1 << n) == 0 {
                let mut t = *s;
                t.settled[n] = s.at[n];
                out.push(t);
            }
        }
        // Finish
        let met = |l: u8| (self.lists[usize::from(l)] & s.acked).count_ones() >= 2;
        let first = if self.since { s.settled[0] } else { s.at[0] };
        if !s.done && met(0) && (!self.at_ack || (first..=s.at[0]).all(met)) {
            out.push(RState { done: true, ..*s });
        }
    }

    fn check_inv(&self, s: &RState, _: bool) -> Result<(), &'static str> {
        // a reader of a list is told it has all once all but one of the stream's nodes by it
        // (settled) say so: once the delete is done, one of those applied it
        let served = |l: usize| {
            let lacks = (0..4).filter(|&n| {
                self.lists[l] & !s.held & 1 << n != 0
                    && usize::from(s.at[n]) == l
                    && usize::from(s.settled[n]) == l
            });
            lacks.count() as u32 + 1 >= self.lists[l].count_ones()
        };
        // (of two nodes, either says so alone)
        if s.done && (0..self.lists.len()).any(served) {
            return Err("DeletedServed");
        }
        Ok(())
    }
}

/// `m` with only the invariants `invs` checked (a config's `INVARIANTS`).
fn disk(m: FollowedDisk, invs: &'static [&'static str]) -> CheckResult {
    check_safety(&FollowedDisk { check: invs, ..m })
}

pub fn cases() -> Vec<Case> {
    let f = |name, expect, run| Case {
        name,
        spec: "Followed",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let d = |name, expect, run| Case {
        name,
        spec: "FollowedDisk",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let a = |name, expect, once| Case {
        name,
        spec: "Asked",
        source_file: file!(),
        expect,
        nightly: false,
        run: if once {
            || check_safety(&Asked { once: true })
        } else {
            || check_safety(&Asked { once: false })
        },
    };
    let c = |name, expect, run| Case {
        name,
        spec: "Counted",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let r = |name, expect, run| Case {
        name,
        spec: "Recorded",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        c("deletes/MC_counted", None, || check_safety(&COUNTED)),
        c("deletes/MC_counted_one_list", Some("WriterDeleted"), || {
            check_safety(&Counted {
                lists: 0b10,
                ..COUNTED
            })
        }),
        c("deletes/MC_counted_old_list", Some("WriterDeleted"), || {
            check_safety(&Counted {
                lists: 0b01,
                ..COUNTED
            })
        }),
        c("deletes/MC_counted_one_answer", Some("OwnerHeard"), || {
            check_safety(&Counted {
                both: false,
                ..COUNTED
            })
        }),
        c(
            "deletes/MC_counted_not_named",
            Some("WriterDeleted"),
            || {
                check_safety(&Counted {
                    named: false,
                    ..COUNTED
                })
            },
        ),
        c(
            "deletes/MC_counted_not_again",
            Some("WriterDeleted"),
            || {
                check_safety(&Counted {
                    again: false,
                    ..COUNTED
                })
            },
        ),
        r("deletes/MC_recorded", None, || check_safety(&RECORDED)),
        r("deletes/MC_recorded_overlap", None, || {
            check_safety(&Recorded {
                lists: OVERLAP,
                ..RECORDED
            })
        }),
        r(
            "deletes/MC_recorded_as_begun",
            Some("DeletedServed"),
            || {
                check_safety(&Recorded {
                    at_ack: false,
                    ..RECORDED
                })
            },
        ),
        r(
            "deletes/MC_recorded_last_list",
            Some("DeletedServed"),
            || {
                check_safety(&Recorded {
                    since: false,
                    ..RECORDED
                })
            },
        ),
        r(
            "deletes/MC_recorded_not_after",
            Some("DeletedServed"),
            || {
                check_safety(&Recorded {
                    after: false,
                    ..RECORDED
                })
            },
        ),
        a("deletes/MC_asked", None, true),
        a("deletes/MC_asked_no_once", Some("Kept"), false),
        f("deletes/MC_followed", None, || check_safety(&FOLLOWED)),
        f(
            "deletes/MC_followed_no_delete_time",
            Some("Followed"),
            || {
                check_safety(&Followed {
                    by_delete_time: false,
                    ..FOLLOWED
                })
            },
        ),
        f("deletes/MC_followed_no_persist", Some("Followed"), || {
            check_safety(&Followed {
                persist: false,
                ..FOLLOWED
            })
        }),
        f("deletes/MC_followed_no_retry", Some("Followed"), || {
            check_safety(&Followed {
                retry: false,
                max_fails: 2,
                ..FOLLOWED
            })
        }),
        f("deletes/MC_followed_no_rewrite", Some("Followed"), || {
            check_safety(&Followed {
                rewrite: false,
                ..FOLLOWED
            })
        }),
        f("deletes/MC_followed_no_seal", Some("Followed"), || {
            check_safety(&Followed {
                seal: false,
                ..FOLLOWED
            })
        }),
        f("deletes/MC_followed_no_sweep", Some("Followed"), || {
            check_safety(&Followed {
                sweep: false,
                ..FOLLOWED
            })
        }),
        d("deletes/MC_disk", None, || {
            disk(
                FOLLOWED_DISK,
                &["Followed", "NothingElseLost", "Said", "Cleared"],
            )
        }),
        d("deletes/MC_disk_no_held", Some("Cleared"), || {
            disk(
                FollowedDisk {
                    held: false,
                    ..FOLLOWED_DISK
                },
                &["Cleared"],
            )
        }),
        d("deletes/MC_disk_no_clamp", Some("Followed"), || {
            disk(
                FollowedDisk {
                    clamp: false,
                    ..FOLLOWED_DISK
                },
                &["Followed"],
            )
        }),
        d("deletes/MC_disk_no_late_time", Some("Followed"), || {
            disk(
                FollowedDisk {
                    late_delete_time: false,
                    ..FOLLOWED_DISK
                },
                &["Followed"],
            )
        }),
        d("deletes/MC_disk_no_remove", Some("Said"), || {
            disk(
                FollowedDisk {
                    remove_doomed: false,
                    ..FOLLOWED_DISK
                },
                &["Said"],
            )
        }),
        d("deletes/MC_disk_no_residue", Some("Followed"), || {
            disk(
                FollowedDisk {
                    residue: false,
                    ..FOLLOWED_DISK
                },
                &["Followed"],
            )
        }),
        d("deletes/MC_disk_no_residue_said", Some("Said"), || {
            disk(
                FollowedDisk {
                    residue: false,
                    ..FOLLOWED_DISK
                },
                &["Said"],
            )
        }),
        d("deletes/MC_disk_no_abort", Some("NothingElseLost"), || {
            disk(
                FollowedDisk {
                    abort: false,
                    ..FOLLOWED_DISK
                },
                &["NothingElseLost"],
            )
        }),
        d("deletes/MC_disk_no_slack_cut", Some("Followed"), || {
            disk(
                FollowedDisk {
                    slack_cut: false,
                    ..FOLLOWED_DISK
                },
                &["Followed"],
            )
        }),
        d("deletes/MC_disk_no_slack_cut_said", Some("Said"), || {
            disk(
                FollowedDisk {
                    slack_cut: false,
                    ..FOLLOWED_DISK
                },
                &["Said"],
            )
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why (`DeletedServed`): a reader is told it has every event once all but one of the nodes of
    /// a list say so. A delete done with two copies there is told of; with one, or none, it is not.
    #[test]
    fn a_delete_that_all_but_one_node_of_a_list_lack_is_served() {
        for (l, list) in (0u8..).zip(RECORDED.lists) {
            let on: Vec<u8> = (0..4).filter(|n| list >> n & 1 != 0).collect();
            for copies in 0..=on.len() {
                let mut s = RECORDED.init()[0];
                (s.at, s.settled) = ([l; 4], [l; 4]);
                s.held = on[..copies].iter().fold(0, |m, n| m | 1 << n);
                assert_eq!(RECORDED.check_inv(&s, true), Ok(()), "not done yet");
                s.done = true;
                let want = match copies {
                    0 | 1 => Err("DeletedServed"),
                    _ => Ok(()),
                };
                assert_eq!(RECORDED.check_inv(&s, true), want, "list {l}, on {copies}");
            }
        }
    }

    /// Why (`Recorded`): a delete counted by every list in force once its record is acknowledged
    /// holds, over spaces of the sizes below, and with a rule off a deleted event is served (the
    /// `pr` run checks the same; here a mutant of the model fails a test too).
    #[test]
    fn the_recorded_configs_give_their_outcomes() {
        for (name, states) in [
            ("deletes/MC_recorded", Some(611_505)),
            ("deletes/MC_recorded_overlap", Some(426_833)),
            ("deletes/MC_recorded_as_begun", None),
            ("deletes/MC_recorded_last_list", None),
            ("deletes/MC_recorded_not_after", None),
        ] {
            let c = cases().into_iter().find(|c| c.name == name).unwrap();
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{name}");
            assert_eq!(c.expect.is_none(), states.is_some(), "{name}");
            if let Some(n) = states {
                assert_eq!(r.distinct, n, "{name}");
            }
        }
    }
}
