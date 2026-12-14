//! MultiFeed: one live feed of a set of streams, which its reader adds streams to and
//! removes them from while their batches arrive. Modelled before it is built, as AGENTS.md asks:
//! each rule of the design has a switch, and a config that turns it off must fail.
//!
//! The node's side is the feed loop of `Node::tail_feed` over several streams' watches
//! (`Store::watch`, one per stream in the set) and `Store::tail_raw` per stream (its one-stream
//! path, an earlier change/#261): arm every member's watch, read one batch of a member that has one, send it,
//! and wait when none has. A reader's add and remove are applied by the node between two steps
//! of the loop and confirmed on the feed's wire, in order with its pushes.
//!
//! The rules, and what each is for:
//! - `arm_first`: arm the members' watches before reading them (as `TailWatch`'s `ArmFirst`).
//!   Otherwise a batch made readable between the read and the arming wakes nobody.
//! - `wake_on_add`: an add arms the new member's watch and wakes the feed. Otherwise a feed asleep
//!   on its other members' watches never reads the new one.
//! - `start_at_add`: a new member's start (where its live feed joins: its end then) is fixed when
//!   the add is applied, and the confirmation says it. Fixed later, at the feed's next read, the
//!   batches made readable in between are neither before the start the reader was told nor sent.
//! - `send_checks_generation`: a batch picked for sending is sent only if its stream is still a
//!   member *by the same add* (a generation per stream). A pick that outlives a remove is not
//!   sent; checking membership alone sends it if the stream was added again since, below the new
//!   start.
//!
//! Invariants, from the reader's side:
//! - `InOrder`: per stream, it receives each batch once, in sequence, from the start its add's
//!   confirmation named.
//! - `NoneAfterRemove`: after a stream's remove is confirmed, nothing of it arrives until it is
//!   added again.
//! - `NothingMissed`: the feed never sleeps while a member has a readable batch it has not sent
//!   and no wake-up is pending.

use crate::checker::{Case, Model, check_safety};

const STREAMS: usize = 2;
const WIRE: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Msg {
    /// A batch of stream `.0` with sequence `.1`.
    Push(u8, u8),
    /// Stream `.0` is a member from sequence `.1` on.
    Added(u8, u8),
    /// Stream `.0` is a member no more.
    Removed(u8),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Pc {
    Arm,
    Read,
    /// Read nothing; arm next (only without `arm_first`).
    ArmLate,
    Send,
    Wait,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct St {
    /// Readable batches of each stream: sequences `0..end`.
    end: [u8; STREAMS],
    /// The node's set: the generation of the add that made each a member, if it is one.
    member: [Option<u8>; STREAMS],
    /// The next sequence the feed sends of each member; None: not fixed yet.
    pos: [Option<u8>; STREAMS],
    pc: Pc,
    armed: [bool; STREAMS],
    woken: bool,
    /// The batch picked for sending: (stream, sequence, generation).
    pick: Option<(u8, u8, u8)>,
    wire: [Option<Msg>; WIRE],
    /// The reader's view: each stream's next expected sequence while it is a member.
    expect: [Option<u8>; STREAMS],
    /// Adds and removes applied so far (bounded by `ops`); the next add's generation.
    ops: u8,
    /// What the reader saw that it must not have (an invariant's name, by index).
    bad: u8,
}

const BAD_ORDER: u8 = 1;
const BAD_REMOVED: u8 = 2;

struct MultiFeed {
    max_seq: u8,
    ops: u8,
    arm_first: bool,
    wake_on_add: bool,
    start_at_add: bool,
    send_checks_generation: bool,
}

impl MultiFeed {
    fn base() -> Self {
        Self {
            max_seq: 2,
            ops: 3,
            arm_first: true,
            wake_on_add: true,
            start_at_add: true,
            send_checks_generation: true,
        }
    }

    fn wire_len(s: &St) -> usize {
        s.wire.iter().take_while(|m| m.is_some()).count()
    }

    fn send(s: &mut St, m: Msg) {
        let n = Self::wire_len(s);
        s.wire[n] = Some(m);
    }
}

impl Model for MultiFeed {
    type State = St;

    fn init(&self) -> Vec<St> {
        vec![St {
            end: [0; STREAMS],
            member: [None; STREAMS],
            pos: [None; STREAMS],
            pc: Pc::Arm,
            armed: [false; STREAMS],
            woken: false,
            pick: None,
            wire: [None; WIRE],
            expect: [None; STREAMS],
            ops: 0,
            bad: 0,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        let room = Self::wire_len(s) < WIRE;
        for i in 0..STREAMS {
            // Append: the stream's next batch becomes readable (`Store::mark_durable`, which
            // wakes the stream's watches: `TailWatch`'s `WakeOnReadable`)
            if s.end[i] <= self.max_seq {
                let mut ns = *s;
                ns.end[i] += 1;
                ns.woken |= s.armed[i];
                out.push(ns);
            }
            // Add, applied by the node between two steps of the feed and confirmed on its wire
            if s.member[i].is_none() && s.ops < self.ops && room {
                let mut ns = *s;
                ns.member[i] = Some(s.ops);
                ns.ops += 1;
                ns.pos[i] = self.start_at_add.then_some(s.end[i]);
                Self::send(&mut ns, Msg::Added(i as u8, s.end[i]));
                if self.wake_on_add {
                    ns.armed[i] = true;
                    ns.woken = true;
                }
                out.push(ns);
            }
            // Remove
            if s.member[i].is_some() && s.ops < self.ops && room {
                let mut ns = *s;
                ns.member[i] = None;
                ns.ops += 1;
                ns.pos[i] = None;
                ns.armed[i] = false;
                Self::send(&mut ns, Msg::Removed(i as u8));
                out.push(ns);
            }
        }

        match s.pc {
            // Arm every member's watch, then read (`notified.enable()` per watch)
            Pc::Arm => {
                let mut ns = *s;
                if self.arm_first {
                    for i in 0..STREAMS {
                        ns.armed[i] = s.member[i].is_some();
                    }
                    ns.woken = false;
                }
                ns.pc = Pc::Read;
                out.push(ns);
            }
            // Read one batch of a member that has one (`Store::tail_raw(pos, Some(stream))`)
            Pc::Read => {
                let mut any = false;
                for i in 0..STREAMS {
                    let Some(generation) = s.member[i] else {
                        continue;
                    };
                    let from = s.pos[i].unwrap_or(s.end[i]);
                    if from < s.end[i] {
                        any = true;
                        let mut ns = *s;
                        ns.pos[i] = Some(from + 1);
                        ns.pick = Some((i as u8, from, generation));
                        ns.pc = Pc::Send;
                        out.push(ns);
                    } else if s.pos[i].is_none() {
                        // (fixed at the read, without `start_at_add`)
                        let mut ns = *s;
                        ns.pos[i] = Some(from);
                        out.push(ns);
                        any = true;
                    }
                }
                if !any {
                    let mut ns = *s;
                    ns.pc = if self.arm_first {
                        Pc::Wait
                    } else {
                        Pc::ArmLate
                    };
                    out.push(ns);
                }
            }
            Pc::ArmLate => {
                let mut ns = *s;
                for i in 0..STREAMS {
                    ns.armed[i] = s.member[i].is_some();
                }
                ns.woken = false;
                ns.pc = Pc::Wait;
                out.push(ns);
            }
            // Send the pick, if its stream is still a member (by the same add), as flow
            // control lets it (`Out::send`)
            Pc::Send => {
                let (i, seq, generation) = s.pick.expect("a pick to send");
                let still = match self.send_checks_generation {
                    true => s.member[i as usize] == Some(generation),
                    false => s.member[i as usize].is_some(),
                };
                if !still || room {
                    let mut ns = *s;
                    if still {
                        Self::send(&mut ns, Msg::Push(i, seq));
                    }
                    ns.pick = None;
                    ns.pc = Pc::Read;
                    out.push(ns);
                }
            }
            Pc::Wait => {
                if s.woken {
                    let mut ns = *s;
                    ns.pc = Pc::Arm;
                    out.push(ns);
                }
            }
        }

        // Receive: the reader takes the wire's first message
        if let Some(m) = s.wire[0] {
            let mut ns = *s;
            ns.wire.copy_within(1.., 0);
            ns.wire[WIRE - 1] = None;
            match m {
                Msg::Added(i, start) => ns.expect[i as usize] = Some(start),
                Msg::Removed(i) => ns.expect[i as usize] = None,
                Msg::Push(i, seq) => match s.expect[i as usize] {
                    None => ns.bad |= BAD_REMOVED,
                    Some(e) if e != seq => ns.bad |= BAD_ORDER,
                    Some(e) => ns.expect[i as usize] = Some(e + 1),
                },
            }
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &St, _has_next: bool) -> Result<(), &'static str> {
        if s.bad & BAD_ORDER != 0 {
            return Err("InOrder");
        }
        if s.bad & BAD_REMOVED != 0 {
            return Err("NoneAfterRemove");
        }
        if s.pc == Pc::Wait && !s.woken {
            for i in 0..STREAMS {
                if s.member[i].is_some() && s.pos[i].unwrap_or(s.end[i]) < s.end[i] {
                    return Err("NothingMissed");
                }
            }
        }
        Ok(())
    }
}

/// A member that is an owned stream: its owner log is read only as far as the owner's
/// mark (`owner_ends`), which an `Ack` moves with no batch landing, so a live feed of it stands
/// in the owner log at `min(where it joined, the mark)` (`Node::owner_due`'s `joined`). Its
/// join is two reads with no lock across them: the live start (`Store::live_start`, `ReadNext`)
/// and the mark (`owner_ends`, `ReadMark`), then the place it takes (`Node::owner_gate`).
/// - `place_at_join`: the feed takes its place as it joins (`many_feed`), before
///   its answer goes out. Taken at its first read after the answer, an ack between was taken
///   as where it joined (CI's "a frame within 10 s").
/// - `mark_first`: the mark is read before the live start. Read after, an ack between the two
///   reads is taken as where the feed joined (the review of an earlier change). Read before, the mark can
///   only be lower than at the live start: the feed errs towards sending.
///
/// Invariant `Freed`: once the feed has nothing more it would send, every batch the mark freed
/// after its live start has reached it, each once.
struct OwnerJoin {
    batches: u8,
    place_at_join: bool,
    mark_first: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Join {
    /// Nothing read yet.
    Start,
    /// One of the two reads done (the mark's with `mark_first`, else the live start's).
    OneRead,
    /// Both read; the answer to go out.
    BothRead,
    /// Answered; its place not taken yet (only without `place_at_join`).
    Answered,
    /// Feeding from its place.
    Feeding,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Os {
    /// Owner batches `0..written` are on the node; readers read `0..mark`.
    written: u8,
    mark: u8,
    join: Join,
    /// What the join read: the live start's next sequence, and the mark.
    next: Option<u8>,
    snap: Option<u8>,
    /// The mark when the live start was read: from there on, what it frees is the feed's.
    mark_at_live: Option<u8>,
    /// The feed's place in the owner log, and the batches it sent (a bit each).
    at: Option<u8>,
    sent: u8,
    twice: bool,
}

impl OwnerJoin {
    fn base() -> Self {
        Self {
            batches: 3,
            place_at_join: true,
            mark_first: true,
        }
    }
}

impl Model for OwnerJoin {
    type State = Os;

    fn init(&self) -> Vec<Os> {
        vec![Os {
            written: 0,
            mark: 0,
            join: Join::Start,
            next: None,
            snap: None,
            mark_at_live: None,
            at: None,
            sent: 0,
            twice: false,
        }]
    }

    fn next(&self, s: &Os, out: &mut Vec<Os>) {
        // the owner writes its next batch (`Control::Own` with a batch)
        if s.written < self.batches {
            let mut ns = *s;
            ns.written += 1;
            out.push(ns);
        }
        // Ack: the owner says one more is acknowledged (`Control::Own`'s `acked`, `Node::acked`)
        if s.mark < s.written {
            let mut ns = *s;
            ns.mark += 1;
            out.push(ns);
        }
        let read_next = |ns: &mut Os| {
            ns.next = Some(s.written);
            ns.mark_at_live = Some(s.mark);
        };
        let place = |ns: &mut Os, mark: u8| {
            ns.at = Some(ns.next.expect("read").min(mark));
        };
        match s.join {
            Join::Start => {
                let mut ns = *s;
                match self.mark_first {
                    true => ns.snap = Some(s.mark),
                    false => read_next(&mut ns),
                }
                ns.join = Join::OneRead;
                out.push(ns);
            }
            Join::OneRead => {
                let mut ns = *s;
                match self.mark_first {
                    true => read_next(&mut ns),
                    false => ns.snap = Some(s.mark),
                }
                ns.join = Join::BothRead;
                out.push(ns);
            }
            // the answer goes out, the place taken before it with `place_at_join`
            Join::BothRead => {
                let mut ns = *s;
                if self.place_at_join {
                    place(&mut ns, s.snap.expect("read"));
                    ns.join = Join::Feeding;
                } else {
                    ns.join = Join::Answered;
                }
                out.push(ns);
            }
            // its first read takes its place by the mark then (`owner_due`'s `or_insert_with`)
            Join::Answered => {
                let mut ns = *s;
                place(&mut ns, s.mark);
                ns.join = Join::Feeding;
                out.push(ns);
            }
            // a read sends the next batch the mark frees (`owner_due`)
            Join::Feeding => {
                let at = s.at.expect("placed");
                if at < s.mark {
                    let mut ns = *s;
                    ns.twice |= s.sent & (1 << at) != 0;
                    ns.sent |= 1 << at;
                    ns.at = Some(at + 1);
                    out.push(ns);
                }
            }
        }
    }

    fn check_inv(&self, s: &Os, _has_next: bool) -> Result<(), &'static str> {
        if s.twice {
            return Err("Freed");
        }
        if s.join == Join::Feeding && s.at.is_some_and(|at| at >= s.mark) {
            let from = s.mark_at_live.expect("read");
            if (from..s.mark).any(|seq| s.sent & (1 << seq) == 0) {
                return Err("Freed");
            }
        }
        Ok(())
    }
}

pub fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "multifeed/MC_ownerjoin",
            spec: "MultiFeed",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&OwnerJoin::base()),
        },
        Case {
            name: "multifeed/MC_ownerjoin_place_at_read",
            spec: "MultiFeed",
            source_file: file!(),
            expect: Some("Freed"),
            nightly: false,
            run: || {
                check_safety(&OwnerJoin {
                    place_at_join: false,
                    ..OwnerJoin::base()
                })
            },
        },
        Case {
            name: "multifeed/MC_ownerjoin_next_first",
            spec: "MultiFeed",
            source_file: file!(),
            expect: Some("Freed"),
            nightly: false,
            run: || {
                check_safety(&OwnerJoin {
                    mark_first: false,
                    ..OwnerJoin::base()
                })
            },
        },
        Case {
            name: "multifeed/MC_multifeed",
            spec: "MultiFeed",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&MultiFeed::base()),
        },
        Case {
            name: "multifeed/MC_multifeed_read_first",
            spec: "MultiFeed",
            source_file: file!(),
            expect: Some("NothingMissed"),
            nightly: false,
            run: || {
                check_safety(&MultiFeed {
                    arm_first: false,
                    ..MultiFeed::base()
                })
            },
        },
        Case {
            name: "multifeed/MC_multifeed_add_asleep",
            spec: "MultiFeed",
            source_file: file!(),
            expect: Some("NothingMissed"),
            nightly: false,
            run: || {
                check_safety(&MultiFeed {
                    wake_on_add: false,
                    ..MultiFeed::base()
                })
            },
        },
        Case {
            name: "multifeed/MC_multifeed_start_at_read",
            spec: "MultiFeed",
            source_file: file!(),
            expect: Some("InOrder"),
            nightly: false,
            run: || {
                check_safety(&MultiFeed {
                    start_at_add: false,
                    ..MultiFeed::base()
                })
            },
        },
        Case {
            name: "multifeed/MC_multifeed_send_checks_membership",
            spec: "MultiFeed",
            source_file: file!(),
            expect: Some("InOrder"),
            nightly: false,
            run: || {
                check_safety(&MultiFeed {
                    send_checks_generation: false,
                    ..MultiFeed::base()
                })
            },
        },
        Case {
            name: "multifeed/Nightly_multifeed",
            spec: "MultiFeed",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                check_safety(&MultiFeed {
                    max_seq: 3,
                    ops: 5,
                    ..MultiFeed::base()
                })
            },
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        assert_eq!(check_safety(&MultiFeed::base()).violated, None);
        let off = [
            (
                "arm_first",
                MultiFeed {
                    arm_first: false,
                    ..MultiFeed::base()
                },
                "NothingMissed",
            ),
            (
                "wake_on_add",
                MultiFeed {
                    wake_on_add: false,
                    ..MultiFeed::base()
                },
                "NothingMissed",
            ),
            (
                "start_at_add",
                MultiFeed {
                    start_at_add: false,
                    ..MultiFeed::base()
                },
                "InOrder",
            ),
            (
                "send_checks_generation",
                MultiFeed {
                    send_checks_generation: false,
                    ..MultiFeed::base()
                },
                "InOrder",
            ),
        ];
        for (rule, m, inv) in off {
            assert_eq!(check_safety(&m).violated, Some(inv), "without {rule}");
        }
    }

    #[test]
    fn an_owned_member_s_join_holds_and_each_rule_is_needed() {
        assert_eq!(check_safety(&OwnerJoin::base()).violated, None);
        let place_at_read = OwnerJoin {
            place_at_join: false,
            ..OwnerJoin::base()
        };
        assert_eq!(check_safety(&place_at_read).violated, Some("Freed"));
        let next_first = OwnerJoin {
            mark_first: false,
            ..OwnerJoin::base()
        };
        assert_eq!(check_safety(&next_first).violated, Some("Freed"));
    }
}
