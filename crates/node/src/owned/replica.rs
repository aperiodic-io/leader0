//! One owned stream's replica as a deterministic state machine (spec/OWNED.md §9).
//!
//! `Replica::step` takes a request or a host observation and returns the actions the host
//! performs. It reads no clock, starts no task, takes no lock and does no I/O: every decision
//! is in `owned::decide` over a `Copy`, and the host (`LocalNode::owned_control`,
//! `LocalNode::released`, `Copies::drive`) owns the redb transaction, `Db::durable`, the
//! blocking pool, `plain_fence_gate`, `note_owned_fence`, `Store::pin` and `Store::keep`.
//! The model is `crates/models/src/owned_replica.rs` (`OwnedReplica`): `persist_before_reply`
//! (a `Reply` only after its `Persisted`), `stale_id` (completions match the full id,
//! incarnation included), `fail_fences` (`PersistFailed` returns `FenceNode` and dead-ends the
//! engine), `recover_fence` (the durable copy's fence), `early_fence` (the host raises the
//! RAM fence before the durable step), `cancel_drops` (a dropped request releases no reply),
//! `no_write_staged` (a no-write reply uses the staged copy) and `accept_fence` (decide's).
//!
//! A reply is emitted only after the persistence its answer depends on completed for the
//! same correlation id, whose incarnation is the node boot that issued the request. A stale
//! completion (another incarnation, or another id) releases nothing. The host raises the
//! RAM owned fence before it starts a durable step; cancelling the request's future leaves
//! that fence raised and releases no reply. A failed persistence returns `Action::FenceNode`
//! and stops all further answers.

use super::Copy;
use crate::owned::decide;
use leader0_wire::proto::Refused;

#[cfg(test)]
mod model_crash;
#[cfg(test)]
mod model_replica;

/// A request's correlation id: the node boot (`incarnation`) and a per-node sequence number.
/// A completion from an earlier incarnation is stale and releases no reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Id {
    pub incarnation: u64,
    pub seq: u64,
}

impl Id {
    pub fn new(incarnation: u64, seq: u64) -> Id {
        Id { incarnation, seq }
    }
}

/// An event the host feeds the replica: a request, the answer to a storage observation, or
/// the outcome of a persistence or batch store.
#[derive(Clone, Debug)]
pub enum Event {
    /// `written`: the node holds a writer's log of the stream (`Store::ends`), looked at by
    /// the host under the stream's plain-write gate (`plain_fence_gate`), so no plain batch
    /// lands between the look and the promise (OwnedWriter rule `look_after`).
    Promise { id: Id, epoch: u64, written: bool },
    Own {
        id: Id,
        epoch: u64,
        log: Vec<(u64, u64)>,
        batch: Option<Vec<u8>>,
        gone: u64,
        acked: u64,
        ckpt: Option<u64>,
        /// A copy handed off or pulled, no owner's write (`Control::Own`'s `handed`).
        handed: bool,
    },
    /// `whole`: answered the whole log, not the runs held alone (`LocalNode::owned_asked`).
    Owned { id: Id, whole: bool },
    /// `log`: only if the copy's log is still this one, else `Answer::Kept` (what was handed off
    /// is given up, and no owner's log stored since).
    Release {
        id: Id,
        log: Option<Vec<(u64, u64)>>,
    },
    /// The delete floor read from the store (`LocalNode::owned_control`).
    Floor { id: Id, floor: u64 },
    /// The answer to `Observe::Pin`: `Store::pin` held the checkpoint (`keeps`).
    Pin { id: Id, kept: bool },
    /// The answer to `Observe::Held`: the held prefix (`held_copy`) and the RAM mark
    /// (`acked_of`) of the copy observed.
    Held { id: Id, held: u64, acked: u64 },
    /// The outcome of `Action::StoreBatch` (`own_batch`): None stored, Some(Refused) refused,
    /// with the action's `copy` returned so the reply uses no second allocation.
    Stored {
        id: Id,
        refused: Option<Refused>,
        copy: Copy,
    },
    /// The record is durable (`Db::durable`).
    Persisted { id: Id },
    /// The record's write or fsync failed (`Db::write`/`Db::durable`).
    PersistFailed { id: Id },
}

/// A storage observation the host performs for the engine.
#[derive(Clone, Debug)]
pub enum Observe {
    Floor {
        id: Id,
    },
    /// `Store::pin` for the told checkpoint `k` over the request's runs `log`. The host `pin`s
    /// while it holds the write look, so a trim cannot take `k` between this look and the
    /// write (model rules `ckpt_held`/`CheckpointKept`).
    Pin {
        id: Id,
        k: u64,
        log: Vec<(u64, u64)>,
    },
    /// The held prefix (and RAM mark) of the reply's copy (`Replica::awaiting_copy`), read
    /// after the copy's durable step and the batch store, for the reply.
    Held {
        id: Id,
    },
}

/// The fields of an owner's reply (`ControlResp::Copy`) the engine decides.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    Copy {
        fence: u64,
        log: Vec<(u64, u64)>,
        held: u64,
        acked: u64,
        refused: Option<Refused>,
        ckpt: Option<u64>,
        gone: u64,
    },
    Released,
    /// Not given up: the copy has another log.
    Kept,
}

/// The fields of a `ControlResp::Copy` (`Answer::copy_fields`).
pub(crate) type CopyAnswer = (
    u64,
    Vec<(u64, u64)>,
    u64,
    u64,
    Option<Refused>,
    Option<u64>,
    u64,
);

impl Answer {
    /// The copy-answer fields, or None for a `Release`'s.
    pub(crate) fn copy_fields(self) -> Option<CopyAnswer> {
        match self {
            Answer::Copy {
                fence,
                log,
                held,
                acked,
                refused,
                ckpt,
                gone,
            } => Some((fence, log, held, acked, refused, ckpt, gone)),
            Answer::Released | Answer::Kept => None,
        }
    }
}

/// A side effect the host executes, in the order returned.
#[derive(Clone, Debug)]
pub enum Action {
    /// Write `record` to `streams.redb` and `Db::durable`, then feed `Event::Persisted` or
    /// `Event::PersistFailed` with the same id.
    Persist {
        id: Id,
        record: Copy,
    },
    /// Release the answer; emitted only after the answer's persistence completed (or none was
    /// needed).
    Reply {
        id: Id,
        answer: Answer,
    },
    Observe(Observe),
    /// `Store::keep(stream, ckpt)`, executed under the write lock after a durable write (or
    /// the no-write path's look), in write order.
    Keep(Option<u64>),
    /// `LocalNode::acked` of the staged copy of an `Own` that was taken (`Replica::awaiting_copy`
    /// of `id`: its log and mark, read by the host, not cloned into the action); before
    /// `GoneBelow`.
    Acked {
        id: Id,
    },
    /// `LocalNode::gone_below(stream, &copy, gone)` of the same staged copy.
    GoneBelow {
        id: Id,
        gone: u64,
    },
    /// Store the owner's batch (`LocalNode::own_batch`), then feed `Event::Stored` with the
    /// same `copy` (and the RAM mark updated from it before the store).
    StoreBatch {
        id: Id,
        copy: Copy,
        batch: Vec<u8>,
    },
    /// The node's storage failed; fence the node (no further answers).
    FenceNode,
}

#[derive(Clone, Debug)]
enum Kind {
    Promise { epoch: u64, written: bool },
    Own,
    Owned,
    Release { log: Option<Vec<(u64, u64)>> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    WaitFloor,
    WaitPin,
    WaitPersist,
    WaitStored,
    WaitHeld,
    Done,
}

#[derive(Clone, Debug)]
struct Pending {
    id: Id,
    kind: Kind,
    phase: Phase,
    // Own inputs.
    epoch: u64,
    log: Vec<(u64, u64)>,
    batch: Option<Vec<u8>>,
    gone_in: u64,
    acked_in: u64,
    ckpt_in: Option<u64>,
    handed_in: bool,
    floor: Option<u64>,
    // The copy before the request (for `keep`'s checkpoint comparison).
    before_ckpt: Option<Option<u64>>,
    // The staged copy (after accept/mark/go), and whether the request changed the log.
    staged: Copy,
    accepted_changed: bool,
    asked: bool,
    old_still: bool,
    told_gone: u64,
    // Promise's handed copy (the live copy `decide::promise` returns, which a promise after a
    // delete hands blank while the stored record keeps its old runs and raises its fence).
    handed: Option<Copy>,
    // Post-decision properties: which copy the reply uses (`staged`, promise's handed copy or
    // the durable copy) and its refusal.
    reply_staged: bool,
    reply_handed: bool,
    refused: Option<Refused>,
    own: bool,
}

impl Pending {
    fn new(id: Id, kind: Kind) -> Box<Pending> {
        Box::new(Pending {
            id,
            kind,
            phase: Phase::WaitFloor,
            epoch: 0,
            log: Vec::new(),
            batch: None,
            gone_in: 0,
            acked_in: 0,
            ckpt_in: None,
            handed_in: false,
            floor: None,
            before_ckpt: None,
            staged: Copy::default(),
            accepted_changed: false,
            asked: false,
            old_still: false,
            told_gone: 0,
            handed: None,
            reply_staged: false,
            reply_handed: false,
            refused: None,
            own: true,
        })
    }
}

/// One stream's replica engine (`step` over `Event` -> host `Action`s).
pub struct Replica {
    incarnation: u64,
    /// The durable copy last read or stored for this stream.
    copy: Copy,
    /// Boxed: every step takes the request out of the engine and puts it back, and a `Pending`
    /// is several hundred bytes (the copies it stages): a pointer moves instead.
    pending: Option<Box<Pending>>,
    /// A failed persistence fences the node: no further answers.
    dead: bool,
}

impl Replica {
    /// A replica recovered from the durable `copy` by the node boot `incarnation`.
    pub fn new(incarnation: u64, copy: Copy) -> Replica {
        Replica {
            incarnation,
            copy,
            pending: None,
            dead: false,
        }
    }

    /// The copy an `Observe(Held | id)` reply will describe: the staged copy of an accepted
    /// `Own`, a promise's handed copy, or the durable copy for a refusal/look. The host reads
    /// its held prefix and RAM mark from this reference, without cloning it.
    pub fn awaiting_copy(&self, id: Id) -> Option<&Copy> {
        let p = self.pending.as_ref().filter(|p| p.id == id)?;
        if p.phase != Phase::WaitHeld {
            return None;
        }
        match (p.reply_staged, p.reply_handed) {
            (true, _) => Some(&p.staged),
            (_, true) => p.handed.as_ref(),
            _ => Some(&self.copy),
        }
    }

    /// Rebuilds a probe's pending request against a newer durable copy (between the inline
    /// look that staged its write and the blocking pool's write, another write changed the
    /// record). Returns the request event to feed this engine again, or None if no request is
    /// pending.
    pub(crate) fn restart(&mut self, copy: Copy) -> Option<Event> {
        let p = self.pending.take()?;
        self.copy = copy;
        match p.kind {
            Kind::Promise { epoch, written } => Some(Event::Promise {
                id: p.id,
                epoch,
                written,
            }),
            Kind::Own => Some(Event::Own {
                id: p.id,
                epoch: p.epoch,
                log: p.log,
                batch: p.batch,
                gone: p.gone_in,
                acked: p.acked_in,
                ckpt: p.ckpt_in,
                handed: p.handed_in,
            }),
            Kind::Owned => Some(Event::Owned {
                id: p.id,
                whole: p.own,
            }),
            Kind::Release { log } => Some(Event::Release { id: p.id, log }),
        }
    }

    pub fn step(&mut self, event: Event) -> Vec<Action> {
        if self.dead {
            return Vec::new();
        }
        match event {
            Event::Promise { id, epoch, written } => {
                self.receive(id, Kind::Promise { epoch, written })
            }
            Event::Own {
                id,
                epoch,
                log,
                batch,
                gone,
                acked,
                ckpt,
                handed,
            } => {
                if self.pending.is_some() {
                    return Vec::new();
                }
                let mut p = Pending::new(id, Kind::Own);
                p.epoch = epoch;
                p.log = log;
                p.batch = batch;
                p.gone_in = gone;
                p.acked_in = acked;
                p.ckpt_in = ckpt;
                p.handed_in = handed;
                p.own = true;
                self.pending = Some(p);
                vec![Action::Observe(Observe::Floor { id })]
            }
            Event::Owned { id, whole } => {
                if self.pending.is_some() {
                    return Vec::new();
                }
                let mut p = Pending::new(id, Kind::Owned);
                p.own = whole;
                p.phase = Phase::WaitHeld;
                p.refused = None;
                self.pending = Some(p);
                vec![Action::Observe(Observe::Held { id })]
            }
            Event::Release { id, log } => {
                if self.pending.is_some() {
                    return Vec::new();
                }
                if log.as_ref().is_some_and(|l| *l != self.copy.log) {
                    return vec![Action::Reply {
                        id,
                        answer: Answer::Kept,
                    }];
                }
                let next = decide::forgotten(&self.copy);
                if next == self.copy {
                    return vec![Action::Reply {
                        id,
                        answer: Answer::Released,
                    }];
                }
                let mut p = Pending::new(id, Kind::Release { log });
                p.phase = Phase::WaitPersist;
                p.staged = next.clone();
                self.pending = Some(p);
                vec![Action::Persist { id, record: next }]
            }
            Event::Floor { id, floor } => {
                if !self.matches(id, Phase::WaitFloor) {
                    return Vec::new();
                }
                self.decide_after_floor(floor)
            }
            Event::Pin { id, kept } => {
                if !self.matches(id, Phase::WaitPin) {
                    return Vec::new();
                }
                self.finish_own(kept)
            }
            Event::Held { id, held, acked } => {
                if !self.matches(id, Phase::WaitHeld) {
                    return Vec::new();
                }
                self.reply_after_held(held, acked)
            }
            Event::Stored { id, refused, copy } => {
                if !self.matches(id, Phase::WaitStored) {
                    return Vec::new();
                }
                let mut p = self.pending.take().expect("matched");
                match refused {
                    None => {
                        p.refused = None;
                        p.reply_staged = true;
                        p.staged = copy;
                    }
                    Some(r) => {
                        // (`owned_control`: a refused batch is answered from the durable copy,
                        // as an error answer reads `Copies::get` after the accepted log)
                        p.refused = Some(r);
                        p.reply_staged = false;
                    }
                }
                p.reply_handed = false;
                p.phase = Phase::WaitHeld;
                self.pending = Some(p);
                vec![Action::Observe(Observe::Held { id })]
            }
            Event::Persisted { id } => {
                if !self.matches(id, Phase::WaitPersist) {
                    // (rule `stale_id`: a stale completion releases no reply; rule
                    // `persist_before_reply`: only this completion advances to a reply)
                    return Vec::new();
                }
                let mut p = self.pending.take().expect("the matching pending request");
                match p.kind {
                    Kind::Release { .. } => {
                        self.copy = std::mem::take(&mut p.staged);
                        vec![Action::Reply {
                            id,
                            answer: Answer::Released,
                        }]
                    }
                    Kind::Promise { .. } => {
                        self.copy = std::mem::take(&mut p.staged);
                        let mut p = p;
                        p.phase = Phase::WaitHeld;
                        p.reply_staged = false;
                        p.reply_handed = true;
                        p.refused = None;
                        self.pending = Some(p);
                        vec![Action::Observe(Observe::Held { id })]
                    }
                    Kind::Own | Kind::Owned => {
                        // (Owned never persists; Own's accepted record is durable now)
                        self.copy = p.staged.clone();
                        let mut p = p;
                        let keep = decide::checkpoint_kept(p.asked, p.before_ckpt, p.staged.ckpt);
                        let mut actions = Vec::new();
                        if keep {
                            actions.push(Action::Keep(p.staged.ckpt));
                        }
                        p.refused = None;
                        p.reply_staged = true;
                        p.reply_handed = false;
                        self.post_success(&mut p, &mut actions);
                        self.pending = Some(p);
                        actions
                    }
                }
            }
            Event::PersistFailed { id } => {
                if !self.matches(id, Phase::WaitPersist) {
                    return Vec::new();
                }
                // (rule `fail_fences`: a failed persistence fences the node and no further
                // request or reply is answered)
                self.pending = None;
                self.dead = true;
                vec![Action::FenceNode]
            }
        }
    }

    fn receive(&mut self, id: Id, kind: Kind) -> Vec<Action> {
        if self.pending.is_some() {
            return Vec::new();
        }
        let p = Pending::new(id, kind);
        self.pending = Some(p);
        vec![Action::Observe(Observe::Floor { id })]
    }

    fn matches(&self, id: Id, phase: Phase) -> bool {
        id.incarnation == self.incarnation
            && self
                .pending
                .as_ref()
                .is_some_and(|p| p.id == id && p.phase == phase)
    }

    fn decide_after_floor(&mut self, floor: u64) -> Vec<Action> {
        let mut p = self.pending.take().expect("the matching floor observation");
        p.floor = Some(floor);
        match p.kind {
            Kind::Promise { epoch, written } => {
                // (`owned::decide::promise`: the handed copy and fence raise; stored record
                // raises its fence alone, as `Copy::promise` leaves the old runs for a
                // deleted stream's record while handing the live blank copy; a writer's
                // stream is refused with nothing stored, `decide::written`)
                let promised = match decide::written_since(&self.copy, epoch, floor, written) {
                    true => Err(Refused::Written),
                    false => decide::promise(&self.copy, epoch, floor)
                        .and_then(|handed| decide::written(handed, written)),
                };
                match promised {
                    Ok(handed) => {
                        let mut record = self.copy.clone();
                        record.fence = handed.fence;
                        p.staged = record.clone();
                        p.handed = Some(handed);
                        p.own = false;
                        p.phase = Phase::WaitPersist;
                        self.pending = Some(p);
                        let id = self.pending.as_ref().expect("pending").id;
                        vec![Action::Persist { id, record }]
                    }
                    Err(r) => {
                        p.refused = Some(r);
                        p.phase = Phase::WaitHeld;
                        p.own = false;
                        p.reply_staged = false;
                        p.reply_handed = false;
                        let id = p.id;
                        self.pending = Some(p);
                        vec![Action::Observe(Observe::Held { id })]
                    }
                }
            }
            Kind::Own => {
                p.before_ckpt = Some(self.copy.ckpt);
                p.own = true;
                let mut accepted = decide::accept(&self.copy, p.epoch, &p.log, floor, p.handed_in);
                // (handed an older owner's copy: this one's log stays, with the other's marks)
                if p.handed_in && matches!(accepted, Err(Refused::Fenced(_))) {
                    let told = (p.gone_in, p.acked_in, p.ckpt_in);
                    if let Some(marks) = decide::older_marks(&self.copy, &p.log, told) {
                        (p.gone_in, p.acked_in, p.ckpt_in) = marks;
                        // (a request of this log, epoch and all: the write look starts it again)
                        p.epoch = decide::rank(&self.copy.log);
                        p.log = self.copy.log.clone();
                        accepted = Ok(None);
                    }
                }
                let staged = match accepted {
                    Err(r) => {
                        p.refused = Some(r);
                        p.phase = Phase::WaitHeld;
                        p.reply_staged = false;
                        p.reply_handed = false;
                        let id = p.id;
                        self.pending = Some(p);
                        return vec![Action::Observe(Observe::Held { id })];
                    }
                    Ok(None) => {
                        p.accepted_changed = false;
                        self.copy.clone()
                    }
                    Ok(Some(a)) => {
                        p.accepted_changed = true;
                        Copy {
                            fence: a.fence,
                            log: a.log,
                            acked: a.acked,
                            ckpt: a.ckpt,
                            gone: a.gone,
                        }
                    }
                };
                let gone = decide::gone_of(p.handed_in, p.gone_in);
                let old_still = staged
                    .ckpt
                    .is_some_and(|k| decide::checkpoint_still(k, gone));
                p.old_still = old_still;
                let candidate = decide::keep_candidate(
                    staged.acked,
                    staged.ckpt,
                    p.acked_in,
                    p.ckpt_in,
                    old_still,
                );
                // (`keeps` wrapper: asked whenever `keep_candidate` is Some, even when the
                // checkpoint is already past the gone point and `pin` is not called)
                p.asked = candidate.is_some();
                p.staged = staged;
                if let Some(k) = candidate
                    && decide::checkpoint_still(k, gone)
                {
                    p.phase = Phase::WaitPin;
                    let (id, log) = (p.id, p.log.clone());
                    self.pending = Some(p);
                    return vec![Action::Observe(Observe::Pin { id, k, log })];
                }
                self.pending = Some(p);
                self.finish_own(false)
            }
            kind => {
                // (`Floor` is only for Promise/Own)
                p.kind = kind;
                self.pending = Some(p);
                Vec::new()
            }
        }
    }

    /// After accept (and the pin look): merge the told mark and checkpoint, apply the gone
    /// point, and either persist the staged copy or take the no-write path.
    fn finish_own(&mut self, told_kept: bool) -> Vec<Action> {
        let mut p = self.pending.take().expect("the matching pin observation");
        let mut staged = std::mem::take(&mut p.staged);
        let (marked, acked, ckpt) = decide::mark(
            staged.acked,
            staged.ckpt,
            p.acked_in,
            p.ckpt_in,
            p.old_still,
            told_kept,
        );
        staged.acked = acked;
        staged.ckpt = ckpt;
        let ckpt_changed = Some(staged.ckpt) != p.before_ckpt;
        let write_mark = p.batch.is_none();
        let told_gone = decide::told_gone(write_mark, p.gone_in);
        p.told_gone = told_gone;
        let mut went = false;
        if told_gone > 0 {
            match decide::go(&staged, told_gone) {
                Ok((grew, gone)) => {
                    went = grew;
                    staged.gone = gone;
                }
                Err(r) => {
                    // (the go refusal drops the write: the old copy answers, and the old
                    // path's retained-checkpoint look on the error saw the old copy)
                    let keep = decide::checkpoint_kept(p.asked, p.before_ckpt, self.copy.ckpt);
                    p.refused = Some(r);
                    p.phase = Phase::WaitHeld;
                    p.reply_staged = false;
                    p.reply_handed = false;
                    let id = p.id;
                    self.pending = Some(p);
                    let mut actions = Vec::new();
                    if keep {
                        actions.push(Action::Keep(self.copy.ckpt));
                    }
                    actions.push(Action::Observe(Observe::Held { id }));
                    return actions;
                }
            }
        }
        let writes =
            decide::accept_writes(marked, write_mark, p.accepted_changed, ckpt_changed, went);
        if writes {
            p.phase = Phase::WaitPersist;
            p.staged = staged.clone();
            let id = p.id;
            self.pending = Some(p);
            vec![Action::Persist { id, record: staged }]
        } else {
            let keep = decide::checkpoint_kept(p.asked, p.before_ckpt, staged.ckpt);
            let mut actions = Vec::new();
            if keep {
                actions.push(Action::Keep(staged.ckpt));
            }
            p.staged = staged;
            p.reply_staged = true;
            p.reply_handed = false;
            p.refused = None;
            self.post_success(&mut p, &mut actions);
            self.pending = Some(p);
            actions
        }
    }

    /// The actions after an accepted `Own`: the batch store (whose host updates the RAM mark
    /// from the same copy before storing the batch), or the RAM mark and gone point, then the
    /// held look for the reply.
    fn post_success(&self, p: &mut Pending, actions: &mut Vec<Action>) {
        if let Some(batch) = p.batch.take() {
            p.phase = Phase::WaitStored;
            p.reply_staged = true;
            p.reply_handed = false;
            p.refused = None;
            let staged = std::mem::take(&mut p.staged);
            actions.push(Action::StoreBatch {
                id: p.id,
                copy: staged,
                batch,
            });
        } else {
            actions.push(Action::Acked { id: p.id });
            if p.told_gone > 0 {
                actions.push(Action::GoneBelow {
                    id: p.id,
                    gone: p.told_gone,
                });
            }
            p.phase = Phase::WaitHeld;
            p.reply_staged = true;
            p.reply_handed = false;
            p.refused = None;
            actions.push(Action::Observe(Observe::Held { id: p.id }));
        }
    }

    fn reply_after_held(&mut self, held: u64, acked: u64) -> Vec<Action> {
        let mut p = self.pending.take().expect("the matching held observation");
        let copy = match (p.reply_staged, p.reply_handed) {
            (true, _) => std::mem::take(&mut p.staged),
            (_, true) => p.handed.take().expect("a promise handed a copy"),
            _ => self.copy.clone(),
        };
        let (fence, ckpt, gone) = (copy.fence, copy.ckpt, copy.gone);
        let log = decide::reply_log(copy, held, p.own);
        let answer = Answer::Copy {
            fence,
            log,
            held,
            acked,
            refused: p.refused,
            ckpt,
            gone,
        };
        p.phase = Phase::Done;
        vec![Action::Reply { id: p.id, answer }]
    }
}
