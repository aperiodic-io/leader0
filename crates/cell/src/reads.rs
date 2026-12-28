//! Where a reader group reads each writer's log from: a cursor of the wire's, as the table keeps it. A commit is
//! joined as an entry is applied, with the whole cell waiting, so it costs by what it names. (A
//! fold takes all before it too, once.)

use leader0_wire::cursor::FOLDED;
use leader0_wire::proto::WireCursor;
use serde::{Deserialize, Serialize, Serializer};
use std::collections::BTreeMap;

/// A writer and its epoch.
type Name = (String, u64);

/// In its normal form (`normal` of the wire's cursor.rs): the fewest logs that read so.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(from = "WireCursor")]
pub struct Reads {
    logs: BTreeMap<Name, u64>,
    /// The epoch of each writer that has one `FOLDED`: all before it are read for good, but for those in `logs`.
    marks: BTreeMap<String, u64>,
}

/// What a commit changes: where each of these is read from now, or that it is no more.
pub struct Changes(Vec<(Name, Option<u64>)>);

/// The memory of a log, near enough: one that is folded has its name twice, in `marks` too.
fn size(log: &Name) -> usize {
    log.0.len() + 64
}

impl Reads {
    pub fn size(&self) -> usize {
        self.logs.keys().map(size).sum()
    }

    pub fn wire(&self) -> WireCursor {
        self.iter().map(|(w, e, at)| (w.into(), e, at)).collect()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, u64, u64)> {
        self.logs.iter().map(|((w, e), at)| (&**w, *e, *at))
    }

    /// What joining `with` changes, and by how many bytes more and less: then all is read as `join_positions` of
    /// the two says, from the further of where each reads it.
    pub fn changes(&self, with: WireCursor) -> (Changes, usize, usize) {
        let mut with: Vec<(Name, u64)> = with.into_iter().map(|(w, e, at)| ((w, e), at)).collect();
        with.sort_by(|a, b| a.0.cmp(&b.0));
        // (of one that is named twice the first counts)
        with.dedup_by(|b, a| a.0 == b.0);
        let mut all = vec![];
        for with in with.chunk_by(|a, b| a.0.0 == b.0.0) {
            let w = &with[0].0.0;
            let folds = with.iter().rev().find(|l| l.1 == FOLDED).map(|l| l.0.1);
            let folded = self.marks.get(w).copied();
            // (what a fold takes goes for good: each log is looked at so once)
            if let Some(m) = folds {
                let before = self.logs.range((w.clone(), 0)..(w.clone(), m));
                let gone = before.filter(|l| with.binary_search_by(|x| x.0.cmp(l.0)).is_err());
                all.extend(gone.map(|l| (l.0.clone(), None)));
            }
            for (log, at) in with {
                let had = self.logs.get(log).copied();
                // (one that it does not name: read for good if a later one is folded, else from its start)
                let unnamed = if folded > Some(log.1) { FOLDED } else { 0 };
                let at = had.unwrap_or(unnamed).max(*at);
                let says = match folded.max(folds) {
                    Some(m) if log.1 <= m => at != FOLDED || log.1 == m,
                    _ => at != 0,
                };
                let now = says.then_some(at);
                if now != had {
                    all.push((log.clone(), now));
                }
            }
        }
        let (mut more, mut less) = (0, 0);
        for (log, now) in &all {
            match (now, self.logs.contains_key(log)) {
                (Some(_), false) => more += size(log),
                (None, true) => less += size(log),
                _ => {}
            }
        }
        (Changes(all), more, less)
    }

    pub fn change(&mut self, by: Changes) {
        for (log, now) in by.0 {
            let Some(at) = now else {
                self.logs.remove(&log);
                continue;
            };
            if at == FOLDED {
                self.marks.insert(log.0.clone(), log.1);
            }
            self.logs.insert(log, at);
        }
    }
}

impl From<WireCursor> for Reads {
    fn from(c: WireCursor) -> Reads {
        let mut r = Reads::default();
        r.change(r.changes(c).0);
        r
    }
}

impl Serialize for Reads {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(self.iter())
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use leader0_wire::cursor::join_positions;
    use proptest::prelude::*;

    /// Of few writers and epochs, so that logs meet: some folded, some at their start, some named twice.
    fn cursor() -> impl Strategy<Value = WireCursor> {
        let at = prop_oneof![2 => 0..4u64, 1 => Just(FOLDED)];
        prop::collection::vec(("[a-c]", 0..6u64, at), 0..12)
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 3000, ..Default::default() })]
        /// Why: every node and every client joins a group's positions, and all are to come to the same.
        #[test]
        fn cursors_join_as_the_wire_s_do(all in prop::collection::vec(cursor(), 1..8)) {
            let wire = |a: &WireCursor, b: &WireCursor| {
                let of = |c: &WireCursor| (1, c.clone(), Default::default());
                join_positions(of(a), of(b)).1
            };
            let (mut r, mut want) = (Reads::default(), vec![]);
            for mut c in all {
                // (one named twice, whose second alone is a fold: the door sends none, and here it counts for nothing)
                let mut seen = std::collections::BTreeSet::new();
                let twice = c.clone();
                c.retain(|l| seen.insert((l.0.clone(), l.1)));
                want = wire(&want, &c);
                let was = r.size();
                let (by, more, less) = r.changes(twice);
                r.change(by);
                prop_assert_eq!(r.size(), was + more - less);
                prop_assert_eq!(r.wire(), want.clone());
                let marks = want.iter().filter(|l| l.2 == FOLDED).map(|l| (l.0.clone(), l.1));
                prop_assert_eq!(&r.marks, &marks.collect());
                let json = serde_json::to_vec(&r).unwrap();
                prop_assert_eq!(&json, &serde_json::to_vec(&want).unwrap());
                prop_assert_eq!(&serde_json::from_slice::<Reads>(&json).unwrap(), &r);
                // (in whatever order: a client's, or a snapshot of before)
                want.reverse();
                prop_assert_eq!(&Reads::from(want.clone()), &r);
            }
        }
    }
}
