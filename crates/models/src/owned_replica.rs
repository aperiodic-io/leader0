//! One owned-stream replica and its host: the engine of `crates/node/src/owned/replica.rs`
//! returns persistence actions, and the host performs them. This model checks the boundary
//! between receiving a request and releasing its reply: durable records, pending writes,
//! cancellation, crashes, recovery and completions from another incarnation.
//!
//! The replica is one stream's `Copy` (`owned::Copy`): its fence, log, acknowledged mark,
//! checkpoint and gone point. The host holds the durable record, the in-RAM fence raised by
//! `LocalNode::note_owned_fence`, and a request's future. The engine's step (`Replica::step`)
//! decides from the record and the storage observations; the host performs the actions:
//!
//! - `Receive(req)` (`LocalNode::owned_control`; `Control::Promise`, `Own`, `Owned`, and
//!   `LocalNode::released`): a request enters the node, with a correlation id of this boot
//!   (`Id { incarnation, seq }`).
//! - `Decide` (`Replica::step` of the request's observation event): the engine's decision,
//!   through `owned::decide` only (`decide::promise`, `decide::accept`, `decide::mark`,
//!   `decide::go`, `decide::keep_candidate`, `decide::accept_writes`, `decide::forgotten`).
//!   It stages the new record and whether a write is needed; a no-write `Own` still answers
//!   with the staged copy (its mark may have grown without a write, `write_mark` false).
//! - `PersistStart(id, incarnation)` (`Copies::drive`'s redb write): the host starts the
//!   durable write of the staged record.
//! - `PersistDone(id)` (`Db::durable_in_runs`): the record is durable; only now may a reply that
//!   depends on it be released.
//! - `PersistFail(id)` (`Db::write`/`Db::durable_in_runs` error): the write failed; the host emits
//!   `Action::FenceNode` and answers nothing more.
//! - `Reply(id)` (`Action::Reply`; `owned_control`'s `ControlResp::Copy`): the answer is
//!   released, after its persistence.
//! - `Crash`: RAM and in-flight writes are lost; a completion an old blocking write still
//!   produces is a stale completion.
//! - `Recover` (`Copies::open`, `LocalNode::open` reading the record): the node starts again
//!   and reads the durable record, including its fence.
//! - `StaleCompletion` (`Persisted`/`PersistFailed` with an id of another incarnation): a
//!   completion arrives after a restart; it must not release a reply of this incarnation.
//! - `Sync` (`Wal::sync`, and the deferred fsync of write caching): the batch a handed copy came
//!   with, written as the copy arrives (`LocalNode::store_local`), is on disk. A crash takes one
//!   that is not.
//! - `Cancel`: the request's future is dropped while its write may be in flight; the RAM
//!   fence raised before the durable step stays raised, and no reply is released.
//!
//! Invariants (each a rule switch below, each off config fails):
//! - `ReplyAfterPersist`: no reply before its required persistence completes.
//! - `RecoveredFence`: after recovery the effective fence is never below any fence a reply
//!   stated (`stated_fence`), so an older append is still refused after promise, crash and
//!   recover.
//! - `OlderAppendRefused`: an `Own` of an epoch below a promised epoch that was replied to
//!   is refused after recovery.
//! - `StaleNoReply`: a completion of an earlier incarnation releases no reply.
//! - `FailedFences`: a failed persistence fences the node; no further request or reply is
//!   answered.
//! - `CancelledFence`: a cancelled request leaves the fence raised in RAM before the durable
//!   step (`note_owned_fence`).
//! - `CancelledNoReply`: a cancelled request releases no reply.
//! - `NoWriteAnswer`: an answer that stores nothing is identical to the answer the
//!   persisting path gives for the same staged record.
//! - `GoneHeld`: a record that says its log is held (`Copy::gone`, a handed copy's word) is of a
//!   node that has the batch, a crash included.
//!
//! Each rule is a switch, and each off config fails its named invariant:
//! - `persist_before_reply`: `MC_owned_replica_reply_first` (`ReplyAfterPersist`).
//! - `recover_fence`: `MC_owned_replica_forgot_fence` (`RecoveredFence`).
//! - `accept_fence`: `MC_owned_replica_old_append` (`OlderAppendRefused`).
//! - `stale_id`: `MC_owned_replica_stale_completion` (`StaleNoReply`).
//! - `fail_fences`: `MC_owned_replica_failed_answers` (`FailedFences`).
//! - `early_fence`: `MC_owned_replica_late_fence` (`CancelledFence`).
//! - `cancel_drops`: `MC_owned_replica_cancelled_reply` (`CancelledNoReply`).
//! - `no_write_staged`: `MC_owned_replica_no_write_stale` (`NoWriteAnswer`).
//! - `sync_before_gone`: `MC_owned_replica_gone_unsynced` (`GoneHeld`): the log syncs before a
//!   gone point's record is written.

use crate::checker::{Case, CheckResult, Model, check_safety};

/// A replica's record, the fields of `owned::Copy` that this model needs.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Copy {
    fence: u8,
    /// The log's last run's owner epoch (0: no log) and its length.
    log_epoch: u8,
    len: u8,
    /// How far the owner told it the log is acknowledged.
    acked: u8,
    /// One past the checkpoint (0: none).
    ckpt: u8,
    /// The log counts as held to its end (`Copy::gone`).
    gone: bool,
    /// The copy left when a stream is given up: its fence alone.
    given_up: bool,
}

impl Copy {
    fn forgotten(self) -> Copy {
        Copy {
            fence: self.fence,
            ..Default::default()
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Id {
    incarnation: u8,
    seq: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Req {
    Promise {
        epoch: u8,
        floor: u8,
    },
    Own {
        epoch: u8,
        log_epoch: u8,
        len: u8,
        /// A batch in the request (`Control::Own`'s `batch`): `write_mark` is false.
        batch: bool,
        acked: u8,
        floor: u8,
    },
    /// The copy of the log of epoch 1 handed over (`Control::Own`'s `handed`), after its batch.
    Handed,
    Owned,
    Release,
}

impl Req {
    /// The epoch a promise or an `Own` notes in the host's RAM fence before its durable step
    /// (`LocalNode::note_owned_fence`).
    fn fence_epoch(self) -> Option<u8> {
        match self {
            Req::Promise { epoch, .. } | Req::Own { epoch, .. } => Some(epoch),
            Req::Handed => Some(1),
            Req::Owned | Req::Release => None,
        }
    }
}

/// The requests the model offers: promises, an `Own` that takes a log and writes its mark,
/// two tells (`batch` true: no write with a grown mark; false: a write) and a newer `Own`,
/// a copy handed over, a look and a release.
const REQS: &[Req] = &[
    Req::Promise { epoch: 1, floor: 0 },
    Req::Promise { epoch: 2, floor: 0 },
    Req::Own {
        epoch: 1,
        log_epoch: 1,
        len: 1,
        batch: true,
        acked: 0,
        floor: 0,
    },
    Req::Own {
        epoch: 1,
        log_epoch: 1,
        len: 1,
        batch: true,
        acked: 1,
        floor: 0,
    },
    Req::Own {
        epoch: 1,
        log_epoch: 1,
        len: 1,
        batch: false,
        acked: 1,
        floor: 0,
    },
    Req::Own {
        epoch: 2,
        log_epoch: 2,
        len: 2,
        batch: false,
        acked: 1,
        floor: 0,
    },
    Req::Own {
        epoch: 1,
        log_epoch: 1,
        len: 1,
        batch: false,
        acked: 0,
        floor: 0,
    },
    Req::Handed,
    Req::Owned,
    Req::Release,
];

/// A refusal code of `owned::decide` (0 none, 1 fenced, 2 deleted, 3 malformed).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Answer {
    copy: Copy,
    refused: u8,
}

impl Answer {
    fn ok(copy: Copy) -> Answer {
        Answer { copy, refused: 0 }
    }
    fn refused(copy: Copy, code: u8) -> Answer {
        Answer {
            copy,
            refused: code,
        }
    }
}

/// What a decision stages, before persistence.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Decided {
    staged: Copy,
    answer: Answer,
    needs_persist: bool,
}

/// The engine's decision for `req` against `copy` (`owned::decide`; floors all 0 here).
fn decide(req: Req, copy: Copy, rules: Rules) -> Decided {
    match req {
        Req::Promise { epoch, floor } => {
            if epoch < floor {
                return Decided {
                    staged: copy,
                    answer: Answer::refused(copy, 2),
                    needs_persist: false,
                };
            }
            if epoch <= copy.fence {
                return Decided {
                    staged: copy,
                    answer: Answer::refused(copy, 1),
                    needs_persist: false,
                };
            }
            // (`decide::promise`: the live copy with its fence raised; a floor 0 never names
            // a deleted log, so the handed copy equals the staged record here)
            let staged = Copy {
                fence: epoch,
                ..copy
            };
            Decided {
                staged,
                answer: Answer::ok(staged),
                needs_persist: staged != copy,
            }
        }
        Req::Own {
            epoch,
            log_epoch,
            len,
            batch,
            acked,
            floor,
        } => {
            if floor > 0 && log_epoch != 0 && log_epoch < floor {
                return Decided {
                    staged: copy,
                    answer: Answer::refused(copy, 2),
                    needs_persist: false,
                };
            }
            if rules.accept_fence && epoch < copy.fence {
                return Decided {
                    staged: copy,
                    answer: Answer::refused(copy, 1),
                    needs_persist: false,
                };
            }
            let same_log = copy.log_epoch == log_epoch && copy.len == len;
            let mut staged = match same_log {
                true => copy,
                false => Copy {
                    fence: copy.fence.max(epoch),
                    log_epoch,
                    len,
                    acked: 0,
                    ckpt: 0,
                    gone: false,
                    given_up: false,
                },
            };
            staged.fence = staged.fence.max(epoch);
            // (`decide::mark`: the mark grows; a batch's request does not write it)
            let old_acked = staged.acked;
            staged.acked = staged.acked.max(acked);
            let marked = staged.acked != old_acked;
            let write_mark = !batch;
            // (`decide::accept_writes`; no gone point or checkpoint in this model's requests)
            let needs_persist = !same_log || (marked && write_mark);
            // (no-write path with `no_write_staged` off answers from the old copy, not the
            // staged one, as a fast path that skipped its mark would)
            let answer = match needs_persist || rules.no_write_staged {
                true => Answer::ok(staged),
                false => Answer::ok(copy),
            };
            Decided {
                staged,
                answer,
                needs_persist,
            }
        }
        // (`decide::accept`: the copy's own log, or a newer one than it has under any fence)
        Req::Handed => {
            if copy.log_epoch > 1 {
                return Decided {
                    staged: copy,
                    answer: Answer::refused(copy, 1),
                    needs_persist: false,
                };
            }
            let staged = Copy {
                fence: copy.fence.max(1),
                log_epoch: 1,
                len: 1,
                acked: 1,
                gone: true,
                ..copy
            };
            Decided {
                staged,
                answer: Answer::ok(staged),
                needs_persist: staged != copy,
            }
        }
        Req::Owned => Decided {
            staged: copy,
            answer: Answer::ok(copy),
            needs_persist: false,
        },
        Req::Release => {
            let staged = copy.forgotten();
            Decided {
                staged,
                answer: Answer::ok(staged),
                needs_persist: staged != copy,
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Rules {
    persist_before_reply: bool,
    recover_fence: bool,
    accept_fence: bool,
    stale_id: bool,
    fail_fences: bool,
    early_fence: bool,
    cancel_drops: bool,
    no_write_staged: bool,
    sync_before_gone: bool,
}

const ALL: Rules = Rules {
    persist_before_reply: true,
    recover_fence: true,
    accept_fence: true,
    stale_id: true,
    fail_fences: true,
    early_fence: true,
    cancel_drops: true,
    no_write_staged: true,
    sync_before_gone: true,
};

/// A request's phase: received, decided (waiting to start its write), writing, or ready to
/// answer (no write needed, or its persistence completed).
const RECEIVED: u8 = 0;
const DECIDED: u8 = 1;
const PERSISTING: u8 = 2;
const READY: u8 = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Pending {
    id: Id,
    req: Req,
    phase: u8,
    needs_persist: bool,
    /// The record staged and the answer it gives.
    staged: Copy,
    answer: Answer,
    /// The answer the staged record gives (what a persisting path answers).
    expected: Answer,
    cancelled: bool,
    /// The watch that completed this request was of another incarnation.
    stale_done: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Inflight {
    id: Id,
    record: Copy,
}

/// A handed copy's batch on the node.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Batch {
    No,
    Written,
    Synced,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    batch: Batch,
    /// The durable record (`Copy::encode` in `streams.redb`).
    disk: Copy,
    /// The host's in-RAM fence (`LocalNode::owned_fences`).
    ram_fence: u8,
    /// The highest fence any reply stated; survives crashes.
    stated_fence: u8,
    /// The highest epoch a promise whose reply succeeded stated.
    promised_reply: u8,
    incarnation: u8,
    next_seq: u8,
    up: bool,
    recovered_once: bool,
    failed: bool,
    pending: Option<Pending>,
    inflight: Option<Inflight>,
    /// A completion an old incarnation's blocking write may still deliver.
    ghost: Option<Id>,
    /// Violated-invariant latches (a rule off config reaches one).
    bad_reply_unpersisted: bool,
    old_append_replied: bool,
    stale_reply: bool,
    failed_reply: bool,
    cancelled_fence_missing: bool,
    cancelled_reply: bool,
    no_write_diff: bool,
}

impl Default for State {
    fn default() -> State {
        State {
            batch: Batch::No,
            disk: Copy::default(),
            ram_fence: 0,
            stated_fence: 0,
            promised_reply: 0,
            incarnation: 1,
            next_seq: 0,
            up: true,
            recovered_once: false,
            failed: false,
            pending: None,
            inflight: None,
            ghost: None,
            bad_reply_unpersisted: false,
            old_append_replied: false,
            stale_reply: false,
            failed_reply: false,
            cancelled_fence_missing: false,
            cancelled_reply: false,
            no_write_diff: false,
        }
    }
}

struct OwnedReplica {
    r: Rules,
}

impl Model for OwnedReplica {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // `Receive(req)`: one request at a time, while the node is up, unfailed and no write
        // is in flight (`Copies::writes` serializes the write and the request behind it).
        if s.up && !s.failed && s.pending.is_none() && s.inflight.is_none() {
            for &req in REQS {
                let mut t = *s;
                t.pending = Some(Pending {
                    id: Id {
                        incarnation: s.incarnation,
                        seq: s.next_seq,
                    },
                    req,
                    phase: RECEIVED,
                    needs_persist: false,
                    staged: s.disk,
                    answer: Answer::ok(s.disk),
                    expected: Answer::ok(s.disk),
                    cancelled: false,
                    stale_done: false,
                });
                t.next_seq = (s.next_seq + 1) % 2;
                if req == Req::Handed && s.batch == Batch::No {
                    t.batch = Batch::Written;
                }
                out.push(t);
            }
        }

        // `Sync`: what the request waits for, or the deferred fsync at any time.
        if s.up && !s.failed && s.batch == Batch::Written {
            let mut t = *s;
            t.batch = Batch::Synced;
            out.push(t);
        }

        if s.up && (!s.failed || !self.r.fail_fences) {
            // `Decide`: the engine's step over the request's observations.
            if let Some(p) = s.pending.filter(|p| p.phase == RECEIVED) {
                let d = decide(p.req, s.disk, self.r);
                let mut t = *s;
                if self.r.early_fence
                    && let Some(e) = p.req.fence_epoch()
                {
                    // (`LocalNode::note_owned_fence` before the durable step, under the gate)
                    t.ram_fence = t.ram_fence.max(e);
                }
                let phase = match d.needs_persist {
                    true => DECIDED,
                    false => READY,
                };
                t.pending = Some(Pending {
                    phase,
                    needs_persist: d.needs_persist,
                    staged: d.staged,
                    answer: d.answer,
                    expected: Answer {
                        copy: d.staged,
                        refused: d.answer.refused,
                    },
                    ..p
                });
                out.push(t);
            }

            // `PersistStart(id, incarnation)`: the host starts the redb write under
            // `Copies::writes`.
            if let Some(p) = s.pending.filter(|p| p.phase == DECIDED && p.needs_persist)
                && s.inflight.is_none()
                && (!self.r.sync_before_gone || !p.staged.gone || s.batch == Batch::Synced)
            {
                let mut t = *s;
                t.inflight = Some(Inflight {
                    id: p.id,
                    record: p.staged,
                });
                t.pending = Some(Pending {
                    phase: PERSISTING,
                    ..p
                });
                out.push(t);
            }

            // `PersistDone(id)`: the write is on stable storage. A reply may follow only for
            // the request with this exact correlation id; a cancelled request has none.
            if let Some(f) = s.inflight {
                let mut t = *s;
                t.inflight = None;
                t.disk = f.record;
                if let Some(p) = s.pending
                    && p.id == f.id
                    && p.phase == PERSISTING
                {
                    t.pending = Some(Pending { phase: READY, ..p });
                }
                out.push(t);

                // `PersistFail(id)`: the storage failed. The host fences the node; with the
                // rule off it treats the failure as done and lets the reply out.
                let mut t = *s;
                t.inflight = None;
                t.failed = true;
                if self.r.fail_fences {
                    t.pending = None;
                } else if let Some(p) = s.pending
                    && p.id == f.id
                {
                    t.pending = Some(Pending { phase: READY, ..p });
                }
                out.push(t);
            }

            // `StaleCompletion`: a completion from an older incarnation (`Persisted` or
            // `PersistFailed` of an id this boot did not issue). With the rule on the full
            // id, incarnation included, is compared; off only its sequence number, so it
            // completes a new request of this incarnation.
            if let Some(g) = s.ghost {
                let mut t = *s;
                t.ghost = None;
                if !self.r.stale_id
                    && let Some(p) = s.pending
                    && p.id.seq == g.seq
                    && p.needs_persist
                    && (p.phase == DECIDED || p.phase == PERSISTING)
                {
                    t.pending = Some(Pending {
                        phase: READY,
                        stale_done: true,
                        ..p
                    });
                }
                out.push(t);
            }

            // `Cancel`: the request's future is dropped. The fence raised before its durable
            // step stays raised in RAM; a request started on the blocking pool may still
            // finish its write (the inflight stays), but releases no reply.
            if let Some(p) = s.pending
                && p.phase != RECEIVED
            {
                let mut t = *s;
                if let Some(e) = p.req.fence_epoch()
                    && s.ram_fence < e
                {
                    t.cancelled_fence_missing = true;
                }
                match self.r.cancel_drops {
                    true => t.pending = None,
                    false => {
                        t.pending = Some(Pending {
                            phase: READY,
                            cancelled: true,
                            ..p
                        })
                    }
                }
                out.push(t);
            }

            // `Reply(id)`: release the answer. With the rules on it needs the matching
            // persistence done (or no persistence needed), the request not cancelled, and
            // the node not failed; the violation latches record what an off rule lets out.
            if let Some(p) = s.pending {
                let persisted = p.phase == READY;
                let may_reply = persisted || !self.r.persist_before_reply;
                let may_cancel = !p.cancelled || !self.r.cancel_drops;
                if may_reply && may_cancel {
                    let mut t = *s;
                    if p.needs_persist && !persisted {
                        t.bad_reply_unpersisted = true;
                    }
                    if p.stale_done {
                        t.stale_reply = true;
                    }
                    if p.cancelled {
                        t.cancelled_reply = true;
                    }
                    if s.failed {
                        t.failed_reply = true;
                    }
                    // (the answer the persisting path gives for the staged record)
                    if p.answer != p.expected && !matches!(p.req, Req::Owned | Req::Release) {
                        t.no_write_diff = true;
                    }
                    if !matches!(p.req, Req::Release) {
                        t.stated_fence = t.stated_fence.max(p.answer.copy.fence);
                    }
                    match p.req {
                        Req::Promise { epoch, .. } if p.answer.refused == 0 => {
                            t.promised_reply = t.promised_reply.max(epoch);
                        }
                        Req::Own { epoch, .. }
                            if p.answer.refused == 0 && epoch < t.promised_reply =>
                        {
                            t.old_append_replied = true;
                        }
                        _ => {}
                    }
                    t.pending = None;
                    out.push(t);
                }
            }
        }

        // `Crash`: RAM and in-flight writes are lost; a completion of the old write may still
        // arrive after the restart (`ghost`).
        if s.up {
            let mut t = *s;
            t.up = false;
            t.pending = None;
            t.ram_fence = 0;
            t.next_seq = 0;
            t.failed = false;
            if s.batch == Batch::Written {
                t.batch = Batch::No;
            }
            if let Some(f) = s.inflight {
                t.ghost = Some(f.id);
            }
            t.inflight = None;
            out.push(t);
        }

        // `Recover`: the node opens again and reads the record back. With `recover_fence`
        // on, the fence it reads is the one it wrote; off, it starts unfenced, below a fence
        // a reply stated before the crash.
        if !s.up {
            let mut t = *s;
            t.up = true;
            t.recovered_once = true;
            t.incarnation = if s.incarnation == 1 { 2 } else { 1 };
            t.next_seq = 0;
            t.pending = None;
            t.inflight = None;
            t.failed = false;
            if self.r.recover_fence {
                t.ram_fence = s.disk.fence;
            } else {
                t.disk.fence = 0;
                t.ram_fence = 0;
            }
            out.push(t);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.bad_reply_unpersisted {
            return Err("ReplyAfterPersist");
        }
        if s.stale_reply {
            return Err("StaleNoReply");
        }
        if s.failed_reply {
            return Err("FailedFences");
        }
        if s.recovered_once && s.disk.fence < s.stated_fence {
            return Err("RecoveredFence");
        }
        if s.old_append_replied {
            return Err("OlderAppendRefused");
        }
        if s.cancelled_fence_missing {
            return Err("CancelledFence");
        }
        if s.cancelled_reply {
            return Err("CancelledNoReply");
        }
        if s.no_write_diff {
            return Err("NoWriteAnswer");
        }
        if s.disk.gone && s.batch == Batch::No {
            return Err("GoneHeld");
        }
        Ok(())
    }
}

fn run(r: Rules) -> CheckResult {
    check_safety(&OwnedReplica { r })
}

macro_rules! config {
    ($name:ident $(, $rule:ident)*) => {
        fn $name() -> CheckResult {
            #[allow(unused_mut)]
            let mut r = ALL;
            $(r.$rule = false;)*
            run(r)
        }
    };
}
config!(cfg_all);
config!(cfg_reply_first, persist_before_reply);
config!(cfg_forgot_fence, recover_fence);
config!(cfg_old_append, accept_fence);
config!(cfg_stale_completion, stale_id);
config!(cfg_failed_answers, fail_fences);
config!(cfg_late_fence, early_fence);
config!(cfg_cancelled_reply, cancel_drops);
config!(cfg_no_write_stale, no_write_staged);
config!(cfg_gone_unsynced, sync_before_gone);

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run: fn() -> CheckResult| Case {
        name,
        spec: "OwnedReplica",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("owned_replica/MC_owned_replica", None, cfg_all),
        case(
            "owned_replica/MC_owned_replica_reply_first",
            Some("ReplyAfterPersist"),
            cfg_reply_first,
        ),
        case(
            "owned_replica/MC_owned_replica_forgot_fence",
            Some("RecoveredFence"),
            cfg_forgot_fence,
        ),
        case(
            "owned_replica/MC_owned_replica_old_append",
            Some("OlderAppendRefused"),
            cfg_old_append,
        ),
        case(
            "owned_replica/MC_owned_replica_stale_completion",
            Some("StaleNoReply"),
            cfg_stale_completion,
        ),
        case(
            "owned_replica/MC_owned_replica_failed_answers",
            Some("FailedFences"),
            cfg_failed_answers,
        ),
        case(
            "owned_replica/MC_owned_replica_late_fence",
            Some("CancelledFence"),
            cfg_late_fence,
        ),
        case(
            "owned_replica/MC_owned_replica_cancelled_reply",
            Some("CancelledNoReply"),
            cfg_cancelled_reply,
        ),
        case(
            "owned_replica/MC_owned_replica_no_write_stale",
            Some("NoWriteAnswer"),
            cfg_no_write_stale,
        ),
        case(
            "owned_replica/MC_owned_replica_gone_unsynced",
            Some("GoneHeld"),
            cfg_gone_unsynced,
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: the pr model cases are the executable record of the replica/host boundary; each
    /// config must hold or violate exactly its named invariant, and the all-rules-on bound is
    /// pinned so a model or checker change cannot silently shrink it.
    #[test]
    fn the_owned_replica_model_holds_and_each_rule_is_needed() {
        let expected = [
            ("owned_replica/MC_owned_replica", None, 87_613),
            (
                "owned_replica/MC_owned_replica_reply_first",
                Some("ReplyAfterPersist"),
                113,
            ),
            (
                "owned_replica/MC_owned_replica_forgot_fence",
                Some("RecoveredFence"),
                838,
            ),
            (
                "owned_replica/MC_owned_replica_old_append",
                Some("OlderAppendRefused"),
                4_728,
            ),
            (
                "owned_replica/MC_owned_replica_stale_completion",
                Some("StaleNoReply"),
                2_633,
            ),
            (
                "owned_replica/MC_owned_replica_failed_answers",
                Some("FailedFences"),
                244,
            ),
            (
                "owned_replica/MC_owned_replica_late_fence",
                Some("CancelledFence"),
                51,
            ),
            (
                "owned_replica/MC_owned_replica_cancelled_reply",
                Some("CancelledNoReply"),
                108,
            ),
            (
                "owned_replica/MC_owned_replica_no_write_stale",
                Some("NoWriteAnswer"),
                1_842,
            ),
            (
                "owned_replica/MC_owned_replica_gone_unsynced",
                Some("GoneHeld"),
                404,
            ),
        ];
        let all = cases();
        assert_eq!(all.len(), expected.len());
        for case in &all {
            let (_, inv, count) = expected
                .iter()
                .find(|(name, _, _)| *name == case.name)
                .unwrap_or_else(|| panic!("unexpected case {}", case.name));
            assert_eq!(case.expect, *inv, "{}", case.name);
            let got = (case.run)();
            assert_eq!(got.violated, *inv, "{}", case.name);
            assert_eq!(got.distinct, *count, "{}", case.name);
        }
    }
}
