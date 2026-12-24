//! Reader cursor and time helpers shared by `leader0-cluster` and `leader0-client`.

use crate::proto::{LogId, WireCursor};
use std::collections::BTreeMap;

/// Per-writer-log sequence frontier: the next sequence number expected for each `(stream, writer, epoch)`.
pub type Cursor = BTreeMap<LogId, u64>;

/// What a node tells a fold (`Store::ends`): per writer log, (where retention took it to, its
/// end); per writer, the epoch it fences below.
pub type Ends = (BTreeMap<LogId, (u64, u64)>, BTreeMap<String, u64>);

/// A cursor's fold (CursorBound, mark): the sequence of an entry that says its epoch, and
/// every lower one of the writer the cursor does not name, is read to its end.
pub const FOLDED: u64 = u64::MAX;

/// Where `cursor` reads `log` from (CursorBound, From): its entry; for a log it does not
/// name, nowhere (`FOLDED`) if a later epoch of its writer is a fold, else its start (None).
pub fn position(cursor: &Cursor, log: &LogId) -> Option<u64> {
    if let Some(&c) = cursor.get(log) {
        return Some(c);
    }
    let mut later = (cursor.range(log..)).take_while(|(l, _)| l.writer == log.writer);
    later
        .any(|(l, &c)| c == FOLDED && l.stream == log.stream)
        .then_some(FOLDED)
}

/// A group's position as a `__positions` record holds it (leader0-node's `decode_position`):
/// its generation, its cursor's (writer, epoch, seq), and the events its readers missed.
pub type Position = (u64, WireCursor, Missed);

/// Two commits of a group's position as one (rule A, `ResumeLogs`' `LogFloor`): the higher
/// generation's whole; of one generation, per writer log the further of where each reads it
/// from (`position`: its entry; for one it does not name, read for good if a later epoch of its
/// writer is a fold's mark, else its start), in its normal form (`normal`). A log one read for
/// good, by a fold that dropped it, so stays: a record from before that names it does not bring
/// it back. The events either's reader missed stay said, those a start reads back (`Missed::of`).
/// A pointwise max: commutative, associative and idempotent, so every node keeps the same,
/// whatever order the records come in.
pub fn join_positions(a: Position, b: Position) -> Position {
    if a.0 != b.0 {
        let (g, c, m) = if a.0 > b.0 { a } else { b };
        let c = normal(c);
        let m = m.of(&c);
        return (g, c, m);
    }
    let reads = |c: &WireCursor, w: &str, e: u64| {
        let named = c.iter().find(|x| x.0 == w && x.1 == e).map(|x| x.2);
        let folded = || c.iter().any(|x| x.0 == w && x.1 > e && x.2 == FOLDED);
        named.unwrap_or(if folded() { FOLDED } else { 0 })
    };
    let logs: std::collections::BTreeSet<(String, u64)> =
        a.1.iter().chain(&b.1).map(|x| (x.0.clone(), x.1)).collect();
    let joined = (logs.into_iter())
        .map(|(w, e)| {
            let s = reads(&a.1, &w, e).max(reads(&b.1, &w, e));
            (w, e, s)
        })
        .collect();
    let joined = normal(joined);
    let missed = a.2.join(b.2).of(&joined);
    (a.0, joined, missed)
}

/// A cursor in the fewest entries that read as it does: per writer with a fold's mark (its
/// highest `FOLDED` epoch), none below its floor (the lowest epoch below the mark it names
/// short of its end, NameUnread, or else the mark: every one below is read for good), no
/// other `FOLDED` below the mark (as one not named), and none at its start above the mark.
fn normal(c: WireCursor) -> WireCursor {
    let mut marks: BTreeMap<String, u64> = BTreeMap::new();
    for (w, e, _) in c.iter().filter(|x| x.2 == FOLDED) {
        let m = marks.entry(w.clone()).or_default();
        *m = (*m).max(*e);
    }
    let mut floors = marks.clone();
    for (w, e, s) in &c {
        if let (Some(f), Some(m)) = (floors.get_mut(w), marks.get(w))
            && *s != FOLDED
            && e < m
        {
            *f = (*f).min(*e);
        }
    }
    c.into_iter()
        .filter(|(w, e, s)| {
            let below = floors.get(w).is_some_and(|f| e < f);
            let unread = *s == 0 && marks.get(w).is_none_or(|m| e > m);
            let marked = *s == FOLDED && marks.get(w).is_some_and(|m| e < m);
            !below && !unread && !marked
        })
        .collect()
}

/// The most events a position says of one writer log by their place (`Missed`).
pub const MISSED_MAX: usize = 8;

/// `Missed` on the wire and on disk: per writer log, (writer, epoch, floor, sequences).
pub type WireMissed = Vec<(String, u64, u64, Vec<u64>)>;

/// What a position is past and its consumer did not have: per (writer, epoch), a floor and the
/// events at or above it, each by the sequence of its last chunk. A consumer that starts there
/// takes every other event before the position for one delivered (rules `missed` and `jumped`,
/// crates/models/src/chunked_read.rs).
///
/// Every event below the floor may be one missed: it is where a consumer behind retention's cut
/// went on, and past `MISSED_MAX` events it rises over the lowest. One below it that was had may
/// then be read twice; none is lost. A join takes the higher floor and the highest events of
/// both, so it is commutative, associative and idempotent.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Missed(BTreeMap<(String, u64), (u64, std::collections::BTreeSet<u64>)>);

impl Missed {
    /// The event whose last chunk is at `seq` was passed over.
    pub fn add(&mut self, writer: &str, epoch: u64, seq: u64) {
        self.join_log(writer, epoch, 0, [seq]);
    }

    /// The consumer went on at `floor`, whatever was before it unread.
    pub fn jump(&mut self, writer: &str, epoch: u64, floor: u64) {
        self.join_log(writer, epoch, floor, []);
    }

    fn join_log(
        &mut self,
        writer: &str,
        epoch: u64,
        floor: u64,
        seqs: impl IntoIterator<Item = u64>,
    ) {
        let of = self.0.entry((writer.into(), epoch)).or_default();
        of.0 = of.0.max(floor);
        of.1.extend(seqs);
        while of.1.len() > MISSED_MAX || of.1.first().is_some_and(|&s| s < of.0) {
            let lowest = of.1.pop_first().expect("one is there");
            of.0 = of.0.max(lowest + 1);
        }
    }

    /// Whether the event that ends at `seq` may be one missed.
    pub fn says(&self, writer: &str, epoch: u64, seq: u64) -> bool {
        (self.0.get(&(writer.into(), epoch))).is_some_and(|of| seq < of.0 || of.1.contains(&seq))
    }

    /// What it says before `cursor`, of the logs that names short of their end: a consumer that
    /// starts there reads back no other, and a join in any order keeps the same.
    pub fn of(mut self, cursor: &WireCursor) -> Missed {
        let at: BTreeMap<_, _> = (cursor.iter().filter(|x| x.2 != FOLDED))
            .map(|x| ((x.0.as_str(), x.1), x.2))
            .collect();
        self.0.retain(|(w, e), of| {
            let to = at.get(&(w.as_str(), *e)).copied().unwrap_or(0);
            of.0 = of.0.min(to);
            of.1.retain(|&s| s < to);
            of.0 > 0 || !of.1.is_empty()
        });
        self
    }

    /// What either says.
    pub fn join(mut self, other: Missed) -> Missed {
        for ((w, e), (floor, seqs)) in other.0 {
            self.join_log(&w, e, floor, seqs);
        }
        self
    }

    pub fn to_wire(&self) -> WireMissed {
        (self.0.iter())
            .map(|((w, e), of)| (w.clone(), *e, of.0, of.1.iter().copied().collect()))
            .collect()
    }

    pub fn from_wire(w: WireMissed) -> Missed {
        let mut m = Missed::default();
        for (writer, epoch, floor, seqs) in w {
            m.join_log(&writer, epoch, floor, seqs);
        }
        m
    }
}

pub fn cursor_to_wire(c: &Cursor, stream: &str) -> WireCursor {
    c.iter()
        .filter(|(l, _)| l.stream == stream)
        .map(|(l, s)| (l.writer.clone(), l.epoch, *s))
        .collect()
}

pub fn cursor_from_wire(w: WireCursor, stream: &str) -> Cursor {
    w.into_iter()
        .map(|(writer, epoch, s)| {
            (
                LogId {
                    stream: stream.into(),
                    writer,
                    epoch,
                },
                s,
            )
        })
        .collect()
}

pub fn now_ms() -> u64 {
    crate::clock::system_now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// `join_positions` against the Resume model's `ResumeLogs` (crates/models/src/consumers.rs,
/// `LogFloor`): a lattice, and one reader's commits join to its newest.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn entry() -> impl Strategy<Value = (String, u64, u64)> {
        (0u8..2, 0u64..4, prop_oneof![0u64..12, Just(FOLDED)])
            .prop_map(|(w, e, s)| (format!("w{w}"), e, s))
    }

    fn position() -> impl Strategy<Value = Position> {
        let c = prop::collection::btree_map(
            (0u8..2, 0u64..4),
            prop_oneof![0u64..12, Just(FOLDED)],
            0..5,
        );
        let missed = prop::collection::vec((0u8..2, 0u64..4, 0u64..12), 0..5);
        (0u64..2, c, missed).prop_map(|(g, c, m)| {
            let c: WireCursor = (c.into_iter())
                .map(|((w, e), s)| (format!("w{w}"), e, s))
                .collect();
            // (a jump to some, an event at the others)
            let m = (m.into_iter()).map(|(w, e, s)| (format!("w{w}"), e, s % 3 / 2 * s, vec![s]));
            let m = Missed::from_wire(m.collect()).of(&c);
            (g, c, m)
        })
    }

    /// One writer's cursor as a map of epoch to seq (10: an epoch's end).
    type One = BTreeMap<u64, u64>;

    fn wire(c: &One) -> WireCursor {
        c.iter().map(|(e, s)| ("w".to_string(), *e, *s)).collect()
    }

    proptest! {
        /// Why: every node joins a group's records in its own order, and a reopen joins the
        /// nodes' answers: the same position whatever the order, a record twice included.
        #[test]
        fn the_join_is_commutative_associative_and_idempotent(
            a in position(), b in position(), c in position(), _e in entry(),
        ) {
            let j = join_positions;
            prop_assert_eq!(j(a.clone(), b.clone()), j(b.clone(), a.clone()));
            prop_assert_eq!(j(j(a.clone(), b.clone()), c.clone()), j(a.clone(), j(b.clone(), c)));
            let ab = j(a.clone(), b);
            prop_assert_eq!(j(ab.clone(), a), ab);
        }

        /// Why (NoRewind and NoSkip per log, by what a record reads, not by its form): of one
        /// generation, the join reads every writer log as the further of the two (a log read
        /// short below a fold's mark, NameUnread, stays read short: dropped, it would read as
        /// folded and its rest be skipped).
        #[test]
        fn the_join_reads_each_log_as_the_further_of_the_two(
            a in position(), b in position(),
        ) {
            let reads = |c: &WireCursor, w: &str, e: u64| {
                c.iter().find(|x| x.0 == w && x.1 == e).map(|x| x.2).unwrap_or(
                    if c.iter().any(|x| x.0 == w && x.1 > e && x.2 == FOLDED) { FOLDED } else { 0 },
                )
            };
            let j = join_positions((0, a.1.clone(), a.2), (0, b.1.clone(), b.2)).1;
            for w in ["w0", "w1"] {
                for e in 0..4 {
                    prop_assert_eq!(reads(&j, w, e), reads(&a.1, w, e).max(reads(&b.1, w, e)), "{} {}", w, e);
                }
            }
        }

        /// Why: a node stores, and a reopen compares, a position's normal form: two records that
        /// read every log alike are one form, the fewest entries (no log at its start above a
        /// fold's mark, none read for good below it named), whatever entries each spelt it with.
        #[test]
        fn a_join_is_what_it_reads_in_one_form(a in position()) {
            let reads = |c: &WireCursor, w: &str, e: u64| {
                c.iter().find(|x| x.0 == w && x.1 == e).map(|x| x.2).unwrap_or(
                    if c.iter().any(|x| x.0 == w && x.1 > e && x.2 == FOLDED) { FOLDED } else { 0 },
                )
            };
            // every log named, as it reads
            let all: WireCursor = ["w0", "w1"]
                .into_iter()
                .flat_map(|w| (0..4).map(move |e| (w.to_string(), e)))
                .map(|(w, e)| { let s = reads(&a.1, &w, e); (w, e, s) })
                .collect();
            let j = join_positions(a.clone(), a.clone());
            prop_assert_eq!(&j, &join_positions((a.0, all.clone(), a.2.clone()), (a.0, all, a.2)));
            for (w, e, s) in &j.1 {
                let mark = j.1.iter().filter(|x| x.0 == *w && x.2 == FOLDED).map(|x| x.1).max();
                prop_assert!(!(*s == 0 && mark.is_none_or(|m| *e > m)), "{:?}", j);
                prop_assert!(!(*s == FOLDED && mark.is_some_and(|m| *e < m)), "{:?}", j);
            }
        }

        /// Why (NoRewind, NoSkip and NoResurrect per writer log, `ResumeLogs`): one reader's
        /// commits, each its cursor after reading on or folding (every epoch at or below the
        /// fold's mark at its end dropped, an unread one named: NameUnread), joined in any
        /// order, any of them missing but the newest, read as its newest: no log goes back,
        /// none read for good comes back, none unread is taken as read.
        #[test]
        fn one_reader_s_commits_join_to_its_newest_in_any_order(
            steps in prop::collection::vec((any::<bool>(), 0u64..4, 1u64..6), 1..12),
            keep in prop::collection::vec(any::<bool>(), 12),
            order in any::<u64>(),
        ) {
            let (mut c, mut commits): (One, Vec<WireCursor>) = (One::new(), vec![]);
            for (fold, e, n) in steps {
                if !fold {
                    // read on in epoch e, to its end at most, if it is not read for good
                    let mark = c.iter().filter(|x| *x.1 == FOLDED).map(|x| *x.0).max();
                    if c.get(&e) != Some(&FOLDED) && mark.is_none_or(|m| e > m || c.contains_key(&e)) {
                        let s = c.entry(e).or_default();
                        *s = (*s + n).min(10);
                    }
                } else if c.get(&e).is_some_and(|s| *s == 10 || *s == FOLDED) {
                    // a fold at mark e
                    // (as the SDK's `fold`: every epoch at or below the mark at its end dropped,
                    // the mark `FOLDED`, an unread one named)
                    let done: Vec<u64> = c.iter().filter(|x| *x.0 <= e && (*x.1 == 10 || *x.1 == FOLDED)).map(|x| *x.0).collect();
                    for d in done {
                        c.remove(&d);
                    }
                    c.insert(e, FOLDED);
                }
                commits.push(wire(&c));
            }
            let newest = commits.last().cloned().unwrap();
            let mut some: Vec<WireCursor> = commits.iter().zip(&keep).filter(|x| *x.1).map(|x| x.0.clone()).collect();
            some.push(newest.clone());
            let mut o = order;
            for i in (1..some.len()).rev() {
                some.swap(i, (o % (i as u64 + 1)) as usize);
                o /= i as u64 + 1;
            }
            let joined = some.into_iter().map(|c| (0, c, Missed::default())).reduce(join_positions).unwrap();
            prop_assert_eq!(joined.1, normal(newest));
        }
    }
}

#[cfg(test)]
mod tests {
    /// Why: a reader's position and an event's age are counted from it; a clock that read the
    /// epoch would make every event look decades old.
    #[test]
    fn now_is_the_wall_clock_in_milliseconds() {
        let now = super::now_ms();
        assert!(now > 1_577_836_800_000, "after 2020: {now}");
    }
}

/// `Missed` against the set of all a consumer did not have: whatever order its parts are joined
/// in, it says each of them, and says no other above its floor.
#[cfg(test)]
mod props_missed {
    use super::*;
    use proptest::prelude::*;

    /// (log, seq, whether a jump to it or an event at it)
    type Part = Vec<(u8, u64, bool)>;

    fn said(parts: &[(u8, u64, bool)]) -> Missed {
        let mut m = Missed::default();
        for &(w, seq, jump) in parts {
            match jump {
                true => m.jump(&format!("w{w}"), 1, seq),
                false => m.add(&format!("w{w}"), 1, seq),
            }
        }
        m
    }

    fn part() -> impl Strategy<Value = Part> {
        prop::collection::vec((0u8..2, 0u64..60, prop::bool::weighted(0.1)), 0..12)
    }

    /// Why: a rewind is the next generation: a commit of the one before, in whichever order the
    /// two are joined, neither moves the group on again nor says what it missed.
    #[test]
    fn a_join_of_two_generations_is_the_higher_s_whole() {
        let at = |g, seq, missed| {
            let m = Missed::from_wire(vec![("w".into(), 1, 0, vec![missed])]);
            (g, vec![("w".to_string(), 1, seq)], m)
        };
        let (before, rewound) = (at(0, 9, 7), at(1, 5, 3));
        for (a, b) in [(&before, &rewound), (&rewound, &before)] {
            assert_eq!(join_positions(a.clone(), b.clone()), rewound);
        }
    }

    /// Why: a position is written for every commit of a group: it names no log of which nothing
    /// was missed, and an event by its place as long as there is room for it.
    #[test]
    fn a_position_names_only_what_was_missed() {
        let m = said(&[(0, 0, false), (0, 4, false), (1, 3, false)]);
        let of = m.of(&vec![("w0".into(), 1, 9), ("w1".into(), 1, 2)]);
        assert_eq!(of.to_wire(), vec![("w0".into(), 1, 0, vec![0, 4])]);
    }

    proptest! {
        /// Why: a node joins a group's commits in whatever order they reach it, and a client the
        /// answers of several nodes. One event missed and not said is an event lost at the next
        /// start; one said that was had may be read twice, so only below the floor (the furthest
        /// jump, or the lowest event but the `MISSED_MAX` highest) is that allowed.
        #[test]
        fn a_join_says_every_event_missed(a in part(), b in part(), c in part()) {
            let all = said(&[a.clone(), b.clone(), c.clone()].concat());
            let (x, y, z) = (said(&a), said(&b), said(&c));
            prop_assert_eq!(&x.clone().join(y.clone()).join(z.clone()), &all);
            prop_assert_eq!(&z.join(y.join(x)), &all);
            prop_assert_eq!(&all.clone().join(all.clone()), &all);
            for w in 0..2 {
                let of = |jump| ([&a, &b, &c].into_iter().flatten())
                    .filter(move |p| p.0 == w && p.2 == jump)
                    .map(|p| p.1);
                let jumped = of(true).max().unwrap_or(0);
                let seqs: std::collections::BTreeSet<u64> = of(false).filter(|&s| s >= jumped).collect();
                let floor = seqs.iter().rev().nth(MISSED_MAX).map_or(jumped, |s| s + 1);
                for seq in 0..60 {
                    let want = seq < floor || seqs.contains(&seq);
                    prop_assert_eq!(all.says(&format!("w{w}"), 1, seq), want, "w{} {}", w, seq);
                }
            }
            prop_assert_eq!(Missed::from_wire(all.to_wire()), all);
        }

        /// Why: a position says what is before it alone, whichever cursor it is kept beside: all
        /// that was missed before that one is still said.
        #[test]
        fn a_position_says_what_was_missed_before_it(a in part(), to in 0u64..60) {
            let all = said(&a);
            let of = all.clone().of(&vec![("w0".into(), 1, to), ("w1".into(), 1, FOLDED)]);
            for seq in 0..60 {
                prop_assert_eq!(of.says("w0", 1, seq), seq < to && all.says("w0", 1, seq));
                prop_assert!(!of.says("w1", 1, seq));
            }
        }
    }
}
