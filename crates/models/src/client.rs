//! `Retry`: in-flight dedup retry ordering; `hedge`: one append sent to several nodes at once.

use crate::checker::{Case, Model, check_safety};

mod retry {
    use super::*;

    const N: u8 = 4;
    const NUM_IDS: usize = 2;
    const IN_FLIGHT: u32 = 3;

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub(super) struct State {
        ids: [u8; N as usize],
        sent: u8,
        flying: u8,
        seen: u8,
        lost: u8,
        kept: [u8; NUM_IDS],
    }

    pub(super) struct Retry {
        pub(super) waits: bool,
        pub(super) forgets: bool,
    }

    impl Model for Retry {
        type State = State;

        fn init(&self) -> Vec<State> {
            vec![State {
                ids: [0; N as usize],
                sent: 0,
                flying: 0,
                seen: 0,
                lost: 0,
                kept: [0; NUM_IDS],
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            // Send(carried)
            if s.sent < N && s.seen.count_ones() < IN_FLIGHT {
                let mut in_the_air = 0u8;
                for b in 0..(N as usize) {
                    if (s.seen & (1u8 << b)) != 0 {
                        in_the_air |= s.ids[b];
                    }
                }
                let idx = s.sent as usize;
                let bit = 1u8 << idx;
                for carried in 0u8..(1u8 << NUM_IDS) {
                    if !self.waits || (carried & in_the_air) == 0 || s.seen == 0 {
                        let mut ns = *s;
                        ns.sent += 1;
                        ns.ids[idx] = carried;
                        ns.flying |= bit;
                        ns.seen |= bit;
                        out.push(ns);
                    }
                }
            }

            // Arrive(b) and Fail(b)
            for b in 0..(N as usize) {
                let bit = 1u8 << b;
                if (s.flying & bit) == 0 {
                    continue;
                }

                // Arrive(b)
                {
                    let mut ns = *s;
                    for i in 0..NUM_IDS {
                        if (s.ids[b] & (1u8 << i)) != 0 && ns.kept[i] == 0 {
                            ns.kept[i] = (b + 1) as u8;
                        }
                    }
                    ns.flying &= !bit;
                    ns.seen &= !bit;
                    out.push(ns);
                }

                // Fail(b)
                if (s.seen & bit) != 0 {
                    let mut ns = *s;
                    ns.flying &= !bit;
                    ns.seen = if self.forgets { 0 } else { s.seen & !bit };
                    ns.lost |= bit;
                    out.push(ns);
                }
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            for i in 0..NUM_IDS {
                let k = s.kept[i];
                if k != 0 {
                    for b in 0..(s.sent as usize) {
                        if (s.lost & (1u8 << b)) == 0
                            && (s.ids[b] & (1u8 << i)) != 0
                            && k > (b + 1) as u8
                        {
                            return Err("FirstSentIsKept");
                        }
                    }
                }
            }
            Ok(())
        }
    }
}

/// A hedged append (`leader0_wire::client::MeshClient::append`, and one
/// round of it, `append_round`): the client sends one batch to
/// a node, and, while that one has not answered, the same batch to the next node, and so on;
/// it takes the first answer that settles it. A node it stops waiting for (rpc_timeout) may
/// still store the batch later. Each node holds at most one content of the batch's id
/// (`Store::reserve`: the same bytes are a duplicate, other bytes a conflict), and a node's
/// content reaches the others (replication, repair). What the mesh does with two attempts of
/// a batch at two nodes at once is `mesh/MC_append_hedged`.
///
/// Rules, each a switch, each with a config that turns it off and fails:
/// - `same_bytes`: every attempt carries the very bytes of the first (`append`'s `body`).
///   Off (an attempt encoded again): `AckedOnce` (two nodes ack the two encodings), and on
///   one node `HedgeNeverConflicts` (the node refuses the second).
/// - `waits_for_flight`: a refusal is final only once no other attempt is in flight
///   (`append`'s `refused`, said when `flying` is empty). Off: `RefusedStoresNothing`.
/// - `unknown_after_silence`: an attempt given up on makes a later refusal an outcome unknown
///   (`append`'s `unknown`). Off: `RefusedStoresNothing`.
mod hedge {
    use super::*;

    const N: usize = 3;
    const A: usize = 3;
    /// `st`: not sent, in flight, answered Ok (not heard yet), answered Conflict (not heard
    /// yet), given up on before it arrived (it may still), over.
    const UNSENT: u8 = 0;
    const FLYING: u8 = 1;
    const OK: u8 = 2;
    const CONFLICT: u8 = 3;
    const ORPHAN: u8 = 4;
    const OVER: u8 = 5;
    /// `said`: what the client told its caller.
    const ACKED: u8 = 1;
    const REFUSED: u8 = 2;
    const UNKNOWN: u8 = 3;

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub(super) struct State {
        /// Per node, the content of the batch's id it holds: 0 none, 1 the writer's bytes, 2
        /// the same batch encoded again, 3 another writer's bytes for that id.
        held: [u8; N],
        at: [u8; A],
        st: [u8; A],
        bytes: [u8; A],
        sent: u8,
        unknown: bool,
        refused: bool,
        said: u8,
        /// The contents some node answered Ok for (bit per content).
        oks: u8,
        conflicted: bool,
        /// Another writer's bytes were there first (node 0).
        other: bool,
    }

    pub(super) struct Hedge {
        /// The nodes, at most `N`.
        pub(super) nodes: u8,
        pub(super) same_bytes: bool,
        pub(super) waits_for_flight: bool,
        pub(super) unknown_after_silence: bool,
    }

    fn flying(s: &State) -> bool {
        s.st.iter().any(|&x| matches!(x, FLYING | OK | CONFLICT))
    }

    impl Hedge {
        /// A refusal heard, or the last attempt it waited for over: the refusal said.
        fn settle(&self, s: &mut State) {
            if s.said == 0 && s.refused && (!self.waits_for_flight || !flying(s)) {
                let unknown = self.unknown_after_silence && s.unknown;
                s.said = if unknown { UNKNOWN } else { REFUSED };
            }
        }
    }

    impl Model for Hedge {
        type State = State;

        fn init(&self) -> Vec<State> {
            let none = State {
                held: [0; N],
                at: [0; A],
                st: [UNSENT; A],
                bytes: [0; A],
                sent: 0,
                unknown: false,
                refused: false,
                said: 0,
                oks: 0,
                conflicted: false,
                other: false,
            };
            let mut other = none;
            (other.held[0], other.other) = (3, true);
            vec![none, other]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            let a = s.sent as usize;
            // Send(n): the first attempt, a hedge while others fly, or the next after one
            // failed; one attempt at a node at a time
            if s.said == 0 && a < A && !s.refused {
                for n in 0..self.nodes {
                    let busy =
                        (0..a).any(|b| s.at[b] == n && matches!(s.st[b], FLYING | OK | CONFLICT));
                    if !busy {
                        let mut ns = *s;
                        ns.at[a] = n;
                        ns.st[a] = FLYING;
                        ns.bytes[a] = if self.same_bytes || a == 0 { 1 } else { 2 };
                        ns.sent += 1;
                        out.push(ns);
                    }
                }
            }
            for b in 0..a {
                let n = s.at[b] as usize;
                // Arrive(b): the node reserves the batch (`Store::reserve`)
                if matches!(s.st[b], FLYING | ORPHAN) {
                    let mut ns = *s;
                    let ok = s.held[n] == 0 || s.held[n] == s.bytes[b];
                    if s.held[n] == 0 {
                        ns.held[n] = s.bytes[b];
                    }
                    if ok {
                        ns.oks |= 1 << s.bytes[b];
                    }
                    ns.conflicted |= !ok;
                    ns.st[b] = match (s.st[b], ok) {
                        (ORPHAN, _) => OVER,
                        (_, true) => OK,
                        (_, false) => CONFLICT,
                    };
                    out.push(ns);
                }
                // Hear(b)
                if s.st[b] == OK || s.st[b] == CONFLICT {
                    let mut ns = *s;
                    ns.st[b] = OVER;
                    if s.st[b] == OK {
                        if ns.said == 0 {
                            ns.said = ACKED;
                        }
                    } else {
                        ns.refused = true;
                    }
                    self.settle(&mut ns);
                    out.push(ns);
                }
                // GiveUp(b): no answer within the timeout (one lost, or the node frozen)
                if matches!(s.st[b], FLYING | OK | CONFLICT) {
                    let mut ns = *s;
                    ns.st[b] = if s.st[b] == FLYING { ORPHAN } else { OVER };
                    ns.unknown = true;
                    self.settle(&mut ns);
                    out.push(ns);
                }
            }
            // Spread(n, m): replication or repair
            for n in 0..self.nodes as usize {
                for m in 0..self.nodes as usize {
                    if s.held[n] != 0 && s.held[m] == 0 {
                        let mut ns = *s;
                        ns.held[m] = s.held[n];
                        out.push(ns);
                    }
                }
            }
            // Deadline (`append`'s `append_deadline`): nothing settled, the attempts in flight
            // given up on (they may still arrive): an outcome unknown
            if s.said == 0 {
                let mut ns = *s;
                for st in &mut ns.st {
                    *st = match *st {
                        FLYING => ORPHAN,
                        OK | CONFLICT => OVER,
                        x => x,
                    };
                }
                ns.said = UNKNOWN;
                out.push(ns);
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            // a batch is acknowledged as one content, whichever nodes answer
            if s.oks.count_ones() > 1 {
                return Err("AckedOnce");
            }
            // the writer's own attempts never conflict with each other
            if !s.other && s.conflicted {
                return Err("HedgeNeverConflicts");
            }
            // a refusal says nothing of the batch is stored, now or later
            if s.said == REFUSED && s.held.iter().any(|&h| h == 1 || h == 2) {
                return Err("RefusedStoresNothing");
            }
            Ok(())
        }
    }
}

/// A producer of one writer log with up to `window` single-event batches in flight
/// (`Producer::flush` in clients/rust and clients/go, `MAX_IN_FLIGHT`/`MaxInFlight`, bounded by
/// `MAX_IN_FLIGHT_BYTES` too). The nodes are one store of `(epoch, seq)` slots, first content
/// kept (`Store::reserve`: the same bytes a duplicate, others a conflict); which node an attempt
/// reaches, a failover to the next and a hedge are `MC_hedge` and `mesh/MC_append_hedged`, which
/// keep exactly that. A request or its answer is lost (the attempt's outcome unknown, after
/// `append`'s deadline); outcomes are taken in any order (Rust's `JoinSet` before) or oldest first
/// (`Producer::take_oldest`, Go's `finish`), and what waits to be sent again goes past the
/// window. The window's bytes (`MAX_IN_FLIGHT_BYTES`) are not modelled: they only make it
/// smaller, and its size is no rule (`model_window` checks it at the code). A
/// reader takes each epoch's slots from sequence 0 as far as they go without a gap, the
/// epochs in order.
///
/// Rules, each a switch, each with a config that turns it off and fails:
/// - `same_bytes`: a batch whose outcome is unknown is sent again as it was (`unsent`). Off
///   (its events sent again as a new batch): `NoDuplicate`.
/// - `resends`: such a batch is sent again at all, before anything newer. Off (given up):
///   `AckedAreRead`, a batch acked past its gap.
/// - `new_epoch`: after a refusal the producer goes on in a new epoch from sequence 0. Off:
///   `AckedAreRead`, every batch after the refused one past its gap (a refusal of the batch
///   alone, `MC_pipeline_same_epoch`; one that lasts refuses those too).
///
/// Found and fixed (spec/README.md, "A pipelined producer"): where a stream starts refusing a
/// writer mid-flight (a token revoked), a refusal stranded the younger acked batches past its gap
/// (`MC_pipeline_refused`), and a refused batch sent again after an unknown outcome was told as
/// storing nothing (`MC_pipeline_refused_after_unknown`); the configs keep the code before the
/// fixes, `MC_pipeline_refusals` the code after (`oldest_first`, `fails_younger`, `unsure`).
mod pipeline {
    use super::*;

    const E: u8 = 3;
    const SEQS: usize = 6;
    /// (a batch an event: what is in flight at most, the window and the resends past it)
    const W_MAX: usize = E as usize;
    /// A batch in one byte: event (2 bits), sequence (3), epoch (1), outcome (2).
    const AIR: u8 = 0;
    const OK: u8 = 1;
    const UNKNOWN: u8 = 2;
    const REFUSED: u8 = 3;

    fn pack(ev: u8, seq: u8, epoch: u8, outcome: u8) -> u8 {
        ev | (seq << 2) | (epoch << 5) | (outcome << 6)
    }
    fn ev(b: u8) -> u8 {
        b & 3
    }
    fn seq(b: u8) -> usize {
        ((b >> 2) & 7) as usize
    }
    fn epoch(b: u8) -> usize {
        ((b >> 5) & 1) as usize
    }
    fn outcome(b: u8) -> u8 {
        b >> 6
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub(super) struct State {
        epoch: u8,
        next_seq: u8,
        /// Events the application has yet to send (a bit each; sent lowest first).
        pending: u8,
        flight: [u8; W_MAX],
        flying: u8,
        unsent: [u8; E as usize],
        unsents: u8,
        /// Per epoch and sequence the event stored + 1, or 0.
        store: [[u8; SEQS]; 2],
        /// Epochs the stream refuses from now on (a token revoked, a class).
        refusing: u8,
        acked: u8,
        lost: u8,
        refusals: u8,
        /// Events whose batch in flight had an attempt whose outcome was unknown.
        retried: u8,
        /// Per epoch, the sequence of the refused batch that ended it + 1 (0: none), and the
        /// epochs whose refused batch had an attempt of outcome unknown (it may be stored).
        gap: [u8; 2],
        unsure: u8,
        /// Events the application was told were refused (and sent again itself).
        told: u8,
    }

    pub(super) struct Pipeline {
        pub(super) window: usize,
        pub(super) losses: u8,
        pub(super) refusals: u8,
        /// A refusal lasts (the stream refuses the epoch from then on: a token revoked), or
        /// is the batch's alone.
        pub(super) lasting: bool,
        pub(super) same_bytes: bool,
        pub(super) resends: bool,
        pub(super) new_epoch: bool,
        /// The fixes of the refusal findings, each a rule:
        /// - `oldest_first`: outcomes taken oldest first, and one unknown past `append`'s
        ///   deadline sent again in its place, the oldest still (`Producer::acked`,
        ///   `finishOldest`; no `unsent` behind the younger);
        /// - `fails_younger`: past a refused batch the younger of its epoch are told refused
        ///   (stored, they lie past its gap);
        /// - `unsure`: a refusal after an attempt of the batch whose outcome was unknown is its
        ///   outcome unknown for good, not a refusal (that attempt may be stored), and so for
        ///   the younger of its epoch.
        pub(super) oldest_first: bool,
        pub(super) fails_younger: bool,
        pub(super) unsure: bool,
    }

    fn read(s: &State) -> Vec<u8> {
        let mut out = vec![];
        for e in 0..2 {
            for &v in s.store[e].iter().take_while(|&&v| v != 0) {
                out.push(v - 1);
            }
        }
        out
    }

    impl Pipeline {
        fn put(&self, s: &State, b: u8, out: &mut Vec<State>) {
            let mut ns = *s;
            ns.flight[s.flying as usize] = b;
            ns.flying += 1;
            out.push(ns);
        }
    }

    impl Model for Pipeline {
        type State = State;

        fn init(&self) -> Vec<State> {
            vec![State {
                epoch: 0,
                next_seq: 0,
                pending: (1 << E) - 1,
                flight: [0; W_MAX],
                flying: 0,
                unsent: [0; E as usize],
                unsents: 0,
                store: [[0; SEQS]; 2],
                refusing: 0,
                acked: 0,
                lost: 0,
                refusals: 0,
                retried: 0,
                gap: [0; 2],
                unsure: 0,
                told: 0,
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            // Send: what failed with its outcome unknown first, in order, past the window too
            // (`flush` sends all of `unsent` before it looks at the window); then the next event
            {
                if s.unsents > 0 {
                    let b = s.unsent[0];
                    let mut ns = *s;
                    ns.unsent.copy_within(1.., 0);
                    ns.unsents -= 1;
                    ns.unsent[ns.unsents as usize] = 0;
                    if self.same_bytes {
                        ns.retried |= 1 << ev(b);
                        self.put(&ns, b & 0x3f, out);
                    } else if (s.next_seq as usize) < SEQS {
                        ns.next_seq += 1;
                        self.put(&ns, pack(ev(b), s.next_seq, s.epoch, AIR), out);
                    }
                } else if s.pending != 0
                    && (s.next_seq as usize) < SEQS
                    && (s.flying as usize) < self.window
                {
                    let e = s.pending.trailing_zeros() as u8;
                    let mut ns = *s;
                    ns.pending &= !(1 << e);
                    ns.next_seq += 1;
                    self.put(&ns, pack(e, s.next_seq, s.epoch, AIR), out);
                }
            }
            // Arrive(i), Lose(i)
            for i in 0..s.flying as usize {
                let b = s.flight[i];
                if outcome(b) != AIR {
                    continue;
                }
                let set = |ns: &mut State, o: u8| ns.flight[i] = (b & 0x3f) | (o << 6);
                if s.refusing & (1 << epoch(b)) != 0 {
                    let mut ns = *s;
                    set(&mut ns, REFUSED);
                    out.push(ns);
                    continue;
                }
                if s.refusals < self.refusals {
                    let mut ns = *s;
                    ns.refusals += 1;
                    if self.lasting {
                        ns.refusing |= 1 << epoch(b);
                    }
                    set(&mut ns, REFUSED);
                    out.push(ns);
                }
                let held = s.store[epoch(b)][seq(b)];
                let mut stored = *s;
                let o = if held == 0 {
                    stored.store[epoch(b)][seq(b)] = ev(b) + 1;
                    OK
                } else if held == ev(b) + 1 {
                    OK
                } else {
                    REFUSED
                };
                let mut ns = stored;
                set(&mut ns, o);
                out.push(ns);
                if s.lost < self.losses {
                    // stored and its answer lost, or the request lost: `append` tries the same
                    // bytes again, or its deadline passes with the batch's outcome unknown
                    for mut ns in [stored, *s] {
                        ns.lost += 1;
                        let mut again = ns;
                        again.retried |= 1 << ev(b);
                        out.push(again);
                        set(&mut ns, UNKNOWN);
                        out.push(ns);
                    }
                }
            }
            // Reap(i): a batch's outcome, any that has one (Rust's `JoinSet` took them as they
            // finished), or the oldest's only (`oldest_first`)
            let reapable = if self.oldest_first {
                s.flying.min(1)
            } else {
                s.flying
            };
            for i in (0..reapable as usize).filter(|&i| outcome(s.flight[i]) != AIR) {
                let b = s.flight[i];
                let mut ns = *s;
                ns.flight.copy_within(i + 1.., i);
                ns.flying -= 1;
                ns.flight[ns.flying as usize] = 0;
                let retried = s.retried & (1 << ev(b)) != 0;
                ns.retried &= !(1 << ev(b));
                let e = epoch(b);
                // (past the refused batch that ended its epoch: told refused, or the outcome
                // unknown if that one's is; neither is acked, and only a refusal is sent again)
                if self.fails_younger && s.gap[e] != 0 && seq(b) as u8 >= s.gap[e] {
                    if s.unsure & (1 << e) == 0 {
                        ns.pending |= 1 << ev(b);
                        ns.told |= 1 << ev(b);
                    }
                    out.push(ns);
                    continue;
                }
                match outcome(b) {
                    OK => ns.acked |= 1 << ev(b),
                    // past its deadline, outcome unknown: sent again in its place, the oldest
                    // still, so no ack after it is told before it settles (`oldest_first`)
                    UNKNOWN if self.oldest_first => {
                        let mut ns = *s;
                        ns.flight[i] = b & 0x3f;
                        ns.retried |= 1 << ev(b);
                        out.push(ns);
                        continue;
                    }
                    // (before: sent again at the next flush, after the younger, `unsent`)
                    UNKNOWN => {
                        if self.resends {
                            ns.unsent[ns.unsents as usize] = b & 0x3f;
                            ns.unsents += 1;
                        }
                    }
                    _ => {
                        // refused: past it the epoch holds a gap, and the application sends its
                        // event again; but a refusal after an attempt of the batch whose
                        // outcome was unknown is its outcome unknown for good (`unsure`)
                        if ns.gap[e] == 0 {
                            ns.gap[e] = seq(b) as u8 + 1;
                        }
                        if self.unsure && retried {
                            ns.unsure |= 1 << e;
                        } else {
                            ns.pending |= 1 << ev(b);
                            ns.told |= 1 << ev(b);
                        }
                        if self.new_epoch && ns.epoch == 0 {
                            ns.epoch = 1;
                            ns.next_seq = 0;
                        }
                    }
                }
                out.push(ns);
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            let r = read(s);
            let mut seen = 0u8;
            for &e in &r {
                if seen & (1 << e) != 0 {
                    return Err("NoDuplicate");
                }
                seen |= 1 << e;
            }
            // (of the events never told refused: the application sends those again, after)
            let kept: Vec<u8> = r
                .iter()
                .copied()
                .filter(|e| s.told & (1 << e) == 0)
                .collect();
            if kept.windows(2).any(|w| w[0] > w[1]) {
                return Err("InOrder");
            }
            // once nothing is in flight or waits to be sent again, every acked event is read
            if s.flying == 0 && s.unsents == 0 && s.acked & !seen != 0 {
                return Err("AckedAreRead");
            }
            Ok(())
        }
    }

    /// The invariants by hand: a reader's events twice, out of order, and an ack it does not
    /// read, each said; an event told refused may come back after newer ones.
    #[cfg(test)]
    mod invariants {
        use super::*;

        fn quiet(store0: [u8; SEQS], acked: u8, told: u8) -> State {
            let mut s = Pipeline::init(&super::super::pipe(1, 0, 0, [true; 3]))[0];
            (s.pending, s.store[0], s.acked, s.told) = (0, store0, acked, told);
            s
        }

        #[test]
        fn each_invariant_says_what_breaks_it() {
            let m = super::super::pipe(1, 0, 0, [true; 3]);
            let ok = |s: State| m.check_inv(&s, true);
            assert_eq!(ok(quiet([1, 2, 3, 0, 0, 0], 7, 0)), Ok(()));
            assert_eq!(ok(quiet([3, 3, 0, 0, 0, 0], 4, 0)), Err("NoDuplicate"));
            assert_eq!(ok(quiet([2, 2, 0, 0, 0, 0], 2, 0)), Err("NoDuplicate"));
            assert_eq!(ok(quiet([2, 1, 0, 0, 0, 0], 3, 0)), Err("InOrder"));
            assert_eq!(ok(quiet([3, 2, 0, 0, 0, 0], 6, 0)), Err("InOrder"));
            assert_eq!(
                ok(quiet([2, 1, 0, 0, 0, 0], 3, 1)),
                Ok(()),
                "event 0 told refused"
            );
            assert_eq!(
                ok(quiet([3, 2, 0, 0, 0, 0], 6, 4)),
                Ok(()),
                "event 2 told refused"
            );
            assert_eq!(ok(quiet([1, 0, 0, 0, 0, 0], 3, 0)), Err("AckedAreRead"));
            assert_eq!(
                ok(quiet([0, 3, 0, 0, 0, 0], 4, 0)),
                Err("AckedAreRead"),
                "past a gap"
            );
        }
    }
}
/// A producer's coalescing while its window is busy (`COALESCE_AT`/`CoalesceAt` in clients/rust
/// and clients/go): `flush` sends a batch at once while fewer than `k` of its appends are
/// unanswered, and past that its events join one batch held (`Producer::hold`, Go's
/// `Producer.hold`), which an answer that leaves fewer than `k` unanswered sends
/// (`Producer::attempt` and `Gate::launch`, Go's `gate.send` and `gate.launch`). Answers come
/// concurrently with flushes, on the appends' own tasks. A flush may also find the window full
/// (its bytes or batches) and send its batch directly, past the one held (an abstraction of
/// `MAX_IN_FLIGHT`/`MAX_IN_FLIGHT_BYTES`, and of a dedup id in flight). An answer may be lost: the
/// producer sends the batch again (`take_oldest`/`finish`), counted unanswered again. One event a
/// flush, `events` of them; a batch is its first sequence and length, the bytes every attempt
/// of it sends.
///
/// Rules, each a switch, each with a config that turns it off and fails:
/// - `seal`: the batch held is no longer held once sent (`Gate::launch` takes it). Off (it
///   still takes events): `SentNeverChanges`, a retry of other bytes, which a node takes for a
///   conflict.
/// - `contiguous`: events join the batch held only while their sequence follows its own (its
///   first plus its length is `next_seq`). Off (a batch sent directly past it): `NoOverlap`,
///   two events at one sequence.
/// - `atomic_hold`: sending the batch held before and holding a new one is one step under the
///   gate's lock, as is an answer's check of `k` and its send. Off (the lock let go between,
///   a first draft of Go's `hold`): `NoStrand`, a batch held with fewer than `k` unanswered,
///   which no answer will send.
mod coalesce {
    use super::*;

    const E: usize = 5;
    const NONE: u8 = u8::MAX;

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub(super) struct State {
        /// Events flushed, and the producer's next sequence.
        flushed: u8,
        next_seq: u8,
        /// Appends unanswered, and per batch its attempts unanswered and lost answers it is
        /// to be sent again for.
        busy: u8,
        attempts: [u8; E],
        again: [u8; E],
        lost: u8,
        /// Batches: first sequence, length, the length its first attempt sent (0: not sent).
        batches: u8,
        first: [u8; E],
        len: [u8; E],
        sent: [u8; E],
        held: u8,
        /// Per sequence the event at it + 1 (0: none), and whether two were put at one.
        at: [u8; E],
        overlap: bool,
        /// Between the halves of a hold that let the lock go (`atomic_hold` off).
        split: bool,
    }

    pub(super) struct Coalesce {
        pub(super) k: u8,
        pub(super) losses: u8,
        pub(super) seal: bool,
        pub(super) contiguous: bool,
        pub(super) atomic_hold: bool,
    }

    #[cfg(test)]
    impl State {
        pub(super) fn with_at(mut self, at: [u8; E]) -> State {
            self.at = at;
            self
        }
        pub(super) fn at_of(&self, seq: usize) -> u8 {
            self.at[seq]
        }
    }

    #[cfg(test)]
    impl Coalesce {
        pub(super) fn place_at(s: &mut State, b: usize, seq: u8) {
            Self::place(s, b, seq)
        }
    }

    impl Coalesce {
        /// Sends the batch held, if one is (`Gate::launch`).
        fn launch(&self, s: &mut State) {
            let b = s.held as usize;
            if s.held == NONE {
                return;
            }
            if self.seal {
                s.held = NONE;
            }
            if s.sent[b] == 0 {
                s.sent[b] = s.len[b];
            }
            s.attempts[b] += 1;
            s.busy += 1;
        }

        /// Puts the next event at sequence `seq` in batch `b`.
        fn place(s: &mut State, b: usize, seq: u8) {
            let ev = s.flushed + 1;
            if seq as usize >= E || s.at[seq as usize] != 0 {
                s.overlap = true;
            } else {
                s.at[seq as usize] = ev;
            }
            s.len[b] += 1;
            s.flushed += 1;
            s.next_seq += 1;
        }

        /// A new batch of the next event; `sent`: sent at once.
        fn open(s: &mut State, sent: bool) -> usize {
            let b = s.batches as usize;
            s.batches += 1;
            s.first[b] = s.next_seq;
            Self::place(s, b, s.next_seq);
            if sent {
                s.sent[b] = 1;
                s.attempts[b] = 1;
                s.busy += 1;
            }
            b
        }
    }

    impl Model for Coalesce {
        type State = State;

        fn init(&self) -> Vec<State> {
            vec![State {
                flushed: 0,
                next_seq: 0,
                busy: 0,
                attempts: [0; E],
                again: [0; E],
                lost: 0,
                batches: 0,
                first: [0; E],
                len: [0; E],
                sent: [0; E],
                held: NONE,
                at: [0; E],
                overlap: false,
                split: false,
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            // the producer's own steps: a flush, the second half of a split hold, a resend
            if s.split {
                // (the new batch held, k not looked at again)
                let mut ns = *s;
                ns.split = false;
                ns.held = Coalesce::open(&mut ns, false) as u8;
                out.push(ns);
            } else if (s.flushed as usize) < E {
                let h = s.held as usize;
                let joins = s.held != NONE
                    && s.busy >= self.k
                    && (!self.contiguous || s.first[h] + s.len[h] == s.next_seq);
                if joins {
                    let mut ns = *s;
                    Coalesce::place(&mut ns, h, s.first[h] + s.len[h]);
                    out.push(ns);
                } else if s.busy >= self.k {
                    let mut ns = *s;
                    self.launch(&mut ns);
                    if self.atomic_hold {
                        ns.held = Coalesce::open(&mut ns, false) as u8;
                    } else {
                        ns.split = true;
                    }
                    out.push(ns);
                }
                // sent at once: below k, or the window full (past the batch held)
                let mut ns = *s;
                Coalesce::open(&mut ns, true);
                out.push(ns);
            }
            if !s.split {
                for b in (0..s.batches as usize).filter(|&b| s.again[b] > 0) {
                    let mut ns = *s;
                    ns.again[b] -= 1;
                    ns.attempts[b] += 1;
                    ns.busy += 1;
                    out.push(ns);
                }
            }
            // an attempt's answer, on its own task: fewer unanswered, and the batch held sent
            // once fewer than k are; or lost, and the batch is to be sent again
            for b in (0..s.batches as usize).filter(|&b| s.attempts[b] > 0) {
                let mut ns = *s;
                ns.attempts[b] -= 1;
                ns.busy -= 1;
                let mut lost = ns;
                if ns.busy < self.k {
                    self.launch(&mut ns);
                }
                out.push(ns);
                if s.lost < self.losses {
                    lost.lost += 1;
                    lost.again[b] += 1;
                    if lost.busy < self.k {
                        self.launch(&mut lost);
                    }
                    out.push(lost);
                }
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            // a batch sent is never changed: every attempt of it is its first one's bytes
            if (0..s.batches as usize).any(|b| s.sent[b] != 0 && s.sent[b] != s.len[b]) {
                return Err("SentNeverChanges");
            }
            // one event a sequence, in the order flushed
            if s.overlap {
                return Err("NoOverlap");
            }
            let placed: Vec<u8> = s.at.iter().copied().filter(|&e| e != 0).collect();
            if placed.windows(2).any(|w| w[0] > w[1]) {
                return Err("InOrder");
            }
            // a batch held is sent by an answer to come: never one held with fewer than k
            // unanswered (and so, once all are answered, none is held)
            if !s.split && s.held != NONE && s.busy < self.k {
                return Err("NoStrand");
            }
            Ok(())
        }
    }
}

pub fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "client/MC_retry",
            spec: "Retry",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&retry::Retry {
                    waits: true,
                    forgets: false,
                })
            },
        },
        Case {
            name: "client/MC_retry_forgets",
            spec: "Retry",
            source_file: file!(),
            expect: Some("FirstSentIsKept"),
            nightly: false,
            run: || {
                check_safety(&retry::Retry {
                    waits: true,
                    forgets: true,
                })
            },
        },
        Case {
            name: "client/MC_retry_pipelined",
            spec: "Retry",
            source_file: file!(),
            expect: Some("FirstSentIsKept"),
            nightly: false,
            run: || {
                check_safety(&retry::Retry {
                    waits: false,
                    forgets: false,
                })
            },
        },
        Case {
            name: "client/MC_hedge",
            spec: "Hedge",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&hedge::Hedge {
                    nodes: 3,
                    same_bytes: true,
                    waits_for_flight: true,
                    unknown_after_silence: true,
                })
            },
        },
        Case {
            name: "client/MC_hedge_encoded_again",
            spec: "Hedge",
            source_file: file!(),
            expect: Some("AckedOnce"),
            nightly: false,
            run: || {
                check_safety(&hedge::Hedge {
                    nodes: 3,
                    same_bytes: false,
                    waits_for_flight: true,
                    unknown_after_silence: true,
                })
            },
        },
        Case {
            name: "client/MC_hedge_encoded_again_one_node",
            spec: "Hedge",
            source_file: file!(),
            expect: Some("HedgeNeverConflicts"),
            nightly: false,
            run: || {
                check_safety(&hedge::Hedge {
                    nodes: 1,
                    same_bytes: false,
                    waits_for_flight: true,
                    unknown_after_silence: true,
                })
            },
        },
        Case {
            name: "client/MC_hedge_refuses_in_flight",
            spec: "Hedge",
            source_file: file!(),
            expect: Some("RefusedStoresNothing"),
            nightly: false,
            run: || {
                check_safety(&hedge::Hedge {
                    nodes: 3,
                    same_bytes: true,
                    waits_for_flight: false,
                    unknown_after_silence: true,
                })
            },
        },
        Case {
            name: "client/MC_hedge_forgets_silence",
            spec: "Hedge",
            source_file: file!(),
            expect: Some("RefusedStoresNothing"),
            nightly: false,
            run: || {
                check_safety(&hedge::Hedge {
                    nodes: 3,
                    same_bytes: true,
                    waits_for_flight: true,
                    unknown_after_silence: false,
                })
            },
        },
        Case {
            name: "client/MC_pipeline",
            spec: "Pipeline",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&pipe(3, 3, 0, [true; 3])),
        },
        Case {
            name: "client/MC_pipeline_new_bytes",
            spec: "Pipeline",
            source_file: file!(),
            expect: Some("NoDuplicate"),
            nightly: false,
            run: || check_safety(&pipe(3, 2, 0, [false, true, true])),
        },
        Case {
            name: "client/MC_pipeline_gives_up",
            spec: "Pipeline",
            source_file: file!(),
            expect: Some("AckedAreRead"),
            nightly: false,
            run: || check_safety(&pipe(3, 2, 0, [true, false, true])),
        },
        Case {
            name: "client/MC_pipeline_refused_alone",
            spec: "Pipeline",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&pipe(1, 0, 1, [true; 3]).once()),
        },
        Case {
            name: "client/MC_pipeline_same_epoch",
            spec: "Pipeline",
            source_file: file!(),
            expect: Some("AckedAreRead"),
            nightly: false,
            run: || check_safety(&pipe(1, 0, 1, [true, true, false]).once()),
        },
        Case {
            name: "client/MC_pipeline_refused",
            spec: "Pipeline",
            source_file: file!(),
            expect: Some("AckedAreRead"),
            nightly: false,
            run: || check_safety(&pipe(2, 0, 1, [true; 3])),
        },
        Case {
            name: "client/MC_pipeline_refused_after_unknown",
            spec: "Pipeline",
            source_file: file!(),
            expect: Some("NoDuplicate"),
            nightly: false,
            run: || check_safety(&pipe(1, 1, 1, [true; 3])),
        },
        Case {
            name: "client/MC_pipeline_refusals",
            spec: "Pipeline",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&pipe(3, 2, 1, [true; 3]).fixed("")),
        },
        Case {
            name: "client/MC_pipeline_refusals_once",
            spec: "Pipeline",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&pipe(3, 2, 1, [true; 3]).fixed("").once()),
        },
        Case {
            name: "client/MC_pipeline_refusals_any_order",
            spec: "Pipeline",
            source_file: file!(),
            expect: Some("AckedAreRead"),
            nightly: false,
            run: || check_safety(&pipe(3, 2, 1, [true; 3]).fixed("oldest_first")),
        },
        Case {
            name: "client/MC_pipeline_refusals_younger_acked",
            spec: "Pipeline",
            source_file: file!(),
            expect: Some("AckedAreRead"),
            nightly: false,
            run: || check_safety(&pipe(3, 2, 1, [true; 3]).fixed("fails_younger")),
        },
        Case {
            name: "client/MC_pipeline_refusals_sure",
            spec: "Pipeline",
            source_file: file!(),
            expect: Some("NoDuplicate"),
            nightly: false,
            run: || check_safety(&pipe(3, 2, 1, [true; 3]).fixed("unsure")),
        },
        Case {
            name: "client/MC_coalesce",
            spec: "Coalesce",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&coalesce_with("")),
        },
        Case {
            name: "client/MC_coalesce_unsealed",
            spec: "Coalesce",
            source_file: file!(),
            expect: Some("SentNeverChanges"),
            nightly: false,
            run: || check_safety(&coalesce_with("seal")),
        },
        Case {
            name: "client/MC_coalesce_any_join",
            spec: "Coalesce",
            source_file: file!(),
            expect: Some("NoOverlap"),
            nightly: false,
            run: || check_safety(&coalesce_with("contiguous")),
        },
        Case {
            name: "client/MC_coalesce_split_hold",
            spec: "Coalesce",
            source_file: file!(),
            expect: Some("NoStrand"),
            nightly: false,
            run: || check_safety(&coalesce_with("atomic_hold")),
        },
    ]
}

/// `Pipeline` of `window`, `losses` and `refusals`, its rules `same_bytes`, `resends`,
/// `new_epoch` as given.
fn pipe(
    window: usize,
    losses: u8,
    refusals: u8,
    [same_bytes, resends, new_epoch]: [bool; 3],
) -> pipeline::Pipeline {
    pipeline::Pipeline {
        window,
        losses,
        refusals,
        lasting: true,
        same_bytes,
        resends,
        new_epoch,
        oldest_first: false,
        fails_younger: false,
        unsure: false,
    }
}

impl pipeline::Pipeline {
    /// With the fixes of the refusal findings, but for `off` (`oldest_first`, `fails_younger`,
    /// `unsure`; "" none).
    fn fixed(self, off: &str) -> Self {
        Self {
            oldest_first: off != "oldest_first",
            fails_younger: off != "fails_younger",
            unsure: off != "unsure",
            ..self
        }
    }

    /// Its refusals the batch's alone.
    fn once(self) -> Self {
        Self {
            lasting: false,
            ..self
        }
    }
}

/// The coalescing model's invariants and placement by hand (its configs never break `InOrder`:
/// an event is placed once, at the sequence the flush that holds it is at).
#[cfg(test)]
mod coalesce_invariants {
    use super::*;

    #[test]
    fn each_invariant_says_what_breaks_it_and_events_are_placed_from_1() {
        let m = coalesce_with("");
        let s0 = m.init()[0];
        let mut s = s0;
        coalesce::Coalesce::place_at(&mut s, 0, 0);
        assert_eq!(s.at_of(0), 1, "the first event is 1: 0 is an empty slot");
        assert_eq!(m.check_inv(&s0.with_at([1, 2, 0, 3, 0]), true), Ok(()));
        assert_eq!(
            m.check_inv(&s0.with_at([2, 1, 0, 0, 0]), true),
            Err("InOrder")
        );
        assert_eq!(
            m.check_inv(&s0.with_at([0, 3, 0, 2, 0]), true),
            Err("InOrder")
        );
    }
}

/// `Coalesce` at `k` 2 with a lost answer, its rules on but for `off` (`seal`, `contiguous`,
/// `atomic_hold`; "" none).
fn coalesce_with(off: &str) -> coalesce::Coalesce {
    coalesce::Coalesce {
        k: 2,
        losses: 1,
        seal: off != "seal",
        contiguous: off != "contiguous",
        atomic_hold: off != "atomic_hold",
    }
}

#[cfg(test)]
mod tests {
    /// Why: the model's own code is checked by its configs, which `leader0-models pr` runs and
    /// `cargo test` does not: the client's (each a few ms) run here too, so a mutant of a model
    /// that changes what a config finds, or how many states it reaches, fails a test.
    #[test]
    fn the_client_cases_find_what_they_expect() {
        for c in super::cases() {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            if c.name == "client/MC_hedge" {
                assert_eq!(r.distinct, 15690, "{}: the states it reaches", c.name);
            }
            // (the Pipeline configs by the states each reaches, or reaches before its violation:
            // a mutant of the model that changes what it explores, or weakens an invariant one
            // finds, and keeps the verdict changes these)
            let pinned = [
                ("client/MC_pipeline", 4269),
                ("client/MC_pipeline_new_bytes", 589),
                ("client/MC_pipeline_gives_up", 786),
                ("client/MC_pipeline_refused_alone", 34),
                ("client/MC_pipeline_same_epoch", 14),
                ("client/MC_pipeline_refused", 77),
                ("client/MC_pipeline_refused_after_unknown", 56),
                ("client/MC_pipeline_refusals", 9642),
                ("client/MC_pipeline_refusals_once", 5856),
                ("client/MC_pipeline_refusals_any_order", 2405),
                ("client/MC_pipeline_refusals_younger_acked", 1296),
                ("client/MC_pipeline_refusals_sure", 1390),
                ("client/MC_coalesce", 576),
                ("client/MC_coalesce_unsealed", 139),
                ("client/MC_coalesce_any_join", 100),
                ("client/MC_coalesce_split_hold", 82),
            ];
            if let Some((_, n)) = pinned.iter().find(|(name, _)| *name == c.name) {
                assert_eq!(r.distinct, *n, "{}: the states it reaches", c.name);
            }
        }
    }
}
