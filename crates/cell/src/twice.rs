//! What the leader has in its log past what it applied, by batch identity `(stream, writer, epoch,
//! first)`, so that it logs none twice: a copy that comes while one is there, a client's resend after a
//! timeout or what a follower gives again (`Peer::Ops`), goes in as an alias (`Kind::Same`), without its
//! bytes. The alias is answered as it is applied, by the node it came to, as any op is: as a copy would
//! be, by what the table has then (`Table::same`). It comes after its first in the leader's log, which
//! no other leader keeps without it, so the first is applied before it or neither is.
//! (`CellTwice` in crates/models/src/cell_twice.rs; the rules' names are its.)
use crate::op::{self, Head, Kind};
use bytes::Bytes;
use rustc_hash::{FxHashMap, FxHashSet};
use std::collections::VecDeque;

#[derive(Default)]
pub struct Twice {
    /// It is known since the leader of this term began.
    term: u64,
    /// Each identity of a copy in the log past what is applied, and the entry of the first.
    at: FxHashMap<u64, u64>,
    /// Those of each entry, oldest first.
    entries: VecDeque<(u64, Vec<u64>)>,
    /// The aliases it logged (`leader0_appends_logged_as_alias_total`).
    pub aliased: u64,
}

/// The identity of the batch of an op of `kind` whose body is `body`, if it has one, hashed: the
/// head of its batch from its names to its first, but for the count.
fn key(kind: Kind, body: &[u8]) -> Option<(u64, usize)> {
    let skip = match kind {
        Kind::Append => 0,
        Kind::Own => 9,
        _ => return None,
    };
    let b = body.get(skip..)?;
    let size = Head::of(b)?.size();
    let k = xxhash_rust::xxh3::xxh3_64_with_seed(&b[4..size - 4], kind as u64);
    Some((k, skip + size))
}

/// The identities of the copies in entry `b`: the cell's own are none.
fn copies(b: &[u8]) -> Vec<u64> {
    let ops = op::ops(b, op::GROUP_HEAD).unwrap_or_default();
    let of = |o: &op::Op| (!o.is_cell_s()).then(|| key(o.kind, &b[o.at..o.at + o.len]));
    ops.iter().filter_map(of).flatten().map(|k| k.0).collect()
}

impl Twice {
    /// It leads, in `term`: `log` is what its log has past what it applied, or none if not all of that
    /// reads. What it knew of another term goes (rules `reads_tail`, `per_term`). Whether it is known.
    pub fn begin(
        &mut self,
        term: u64,
        log: impl FnOnce() -> Option<Vec<(u64, Bytes)>>,
    ) -> bool {
        if self.term == term {
            return true;
        }
        let Some(log) = log() else { return false };
        (self.at, self.entries) = Default::default();
        for (idx, b) in log {
            self.logged(idx, copies(&b));
        }
        self.term = term;
        true
    }

    /// The ops of group `g` whose identity is in the log past what is applied, or in an op before them in
    /// `g`, go in it as aliases (rule `aliases`). Returns the identities of the copies left, for `logged`.
    pub fn admit(&mut self, g: &mut Vec<u8>) -> Vec<u64> {
        let Some(ops) = op::ops(g, op::GROUP_HEAD) else {
            return vec![];
        };
        let (mut keys, mut seen) = (vec![], FxHashSet::default());
        let mut out: Option<Vec<u8>> = None;
        for o in ops {
            let (head, body) = (o.at - op::OP_HEAD, &g[o.at..o.at + o.len]);
            let k = (!o.is_cell_s()).then(|| key(o.kind, body)).flatten();
            match k {
                Some((k, size)) if self.at.contains_key(&k) || seen.contains(&k) => {
                    let out = out.get_or_insert_with(|| g[..head].to_vec());
                    let skip = (o.kind == Kind::Own) as usize * 9;
                    let ident = op::ident(&Bytes::copy_from_slice(&body[skip..]));
                    let of = [&[o.kind as u8][..], &ident.to_le_bytes(), &body[..size]];
                    op::put(out, Kind::Same, o.origin, o.tag, &of);
                    self.aliased += 1;
                }
                k => {
                    if let Some((k, _)) = k {
                        keys.push(k);
                        seen.insert(k);
                    }
                    if let Some(out) = &mut out {
                        out.extend_from_slice(&g[head..o.at + o.len]);
                    }
                }
            }
        }
        if let Some(out) = out {
            *g = out;
        }
        keys
    }

    /// And the group is entry `idx`.
    pub fn logged(&mut self, idx: u64, keys: Vec<u64>) {
        if keys.is_empty() {
            return;
        }
        keys.iter().for_each(|&k| _ = self.at.entry(k).or_insert(idx));
        self.entries.push_back((idx, keys));
    }

    /// Through `idx` is applied: an alias of what is would be answered by what may be gone from the
    /// table since (rule `till_applied`).
    pub fn applied(&mut self, idx: u64) {
        while let Some((at, keys)) = self.entries.pop_front_if(|e| e.0 <= idx) {
            for k in keys {
                if self.at.get(&k) == Some(&at) {
                    self.at.remove(&k);
                }
            }
        }
    }

    /// How many identities it has in the log past what is applied.
    pub fn len(&self) -> usize {
        self.at.len()
    }

    pub fn is_empty(&self) -> bool {
        self.at.is_empty()
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use leader0_wire::proto::{Batch, LogId, OWNER};
    use proptest::prelude::*;

    /// A batch of writer `w` (2: the owner's) at `first`, its bytes by `salt`.
    fn body(w: usize, first: u64, salt: u8) -> (Kind, Vec<u8>) {
        let log = LogId {
            stream: "s".into(),
            writer: ["w", "x", OWNER][w].into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, first, &[(1, &[salt][..])]).unwrap();
        match w {
            2 => (Kind::Own, [&[0; 9][..], &b].concat()),
            _ => (Kind::Append, b.to_vec()),
        }
    }

    #[derive(Clone, Debug)]
    enum Step {
        /// A group of these ops; the cell's own, or a delete, has no identity.
        Log(Vec<(usize, u64, u8, bool)>),
        Apply(usize),
        /// Another term, whose log keeps so many of the entries past what is applied.
        Lead(usize),
    }

    fn step() -> impl Strategy<Value = Step> {
        let o = (0usize..4, 0u64..3, 0u8..2, prop::bool::weighted(0.1));
        prop_oneof![
            4 => prop::collection::vec(o, 1..4).prop_map(Step::Log),
            2 => (0usize..3).prop_map(Step::Apply),
            1 => (0usize..4).prop_map(Step::Lead),
        ]
    }

    proptest! {
        /// Why: the leader logs one copy of an identity while one is in its log past what is applied, and an
        /// alias is answered as a copy would be only if it has the copy's identity, the ident of its own bytes,
        /// and comes after it. Against a reference that keeps the log and looks through it.
        #[test]
        fn a_copy_is_logged_once_while_one_is_unapplied(steps in prop::collection::vec(step(), 1..30)) {
            let mut t = Twice::default();
            let (mut log, mut applied, mut term) = (Vec::<(u64, Vec<u8>)>::new(), 0usize, 1u64);
            let tail = |log: &[(u64, Vec<u8>)], applied: usize| {
                Some(log[applied..].iter().map(|(i, b)| (*i, Bytes::from(b.clone()))).collect())
            };
            prop_assert!(t.begin(term, || tail(&log, applied)));
            for s in steps {
                match s {
                    Step::Log(ops) => {
                        let mut g = 7u64.to_le_bytes().to_vec();
                        let mut want = vec![];
                        for (i, (w, first, salt, cell)) in ops.into_iter().enumerate() {
                            let (kind, b) = match w {
                                3 => (Kind::Delete, b"\xff\xff\xff\xff\xff\xff\xff\xffs".to_vec()),
                                w => body(w, first, salt),
                            };
                            let (origin, tag) = if cell { (0, 0) } else { (1, i as u64 + 1) };
                            op::put(&mut g, kind, origin, tag, &[&b]);
                            want.push((kind, origin, tag, b));
                        }
                        let aliased = t.aliased;
                        let keys = t.admit(&mut g);
                        let got = op::ops(&g, op::GROUP_HEAD).unwrap();
                        prop_assert_eq!(got.len(), want.len());
                        // (the reference: every identity of a copy past what is applied, and before it in `g`)
                        let mut there: Vec<u64> = log[applied..].iter().flat_map(|(_, b)| copies(b)).collect();
                        let mut left = vec![];
                        for (o, (kind, origin, tag, b)) in got.iter().zip(&want) {
                            prop_assert_eq!((o.origin, o.tag), (*origin, *tag));
                            let k = (*origin, *tag) != (0, 0);
                            let k = key(*kind, b).filter(|_| k);
                            let body = &g[o.at..o.at + o.len];
                            match k {
                                Some((k, size)) if there.contains(&k) => {
                                    prop_assert_eq!(o.kind, Kind::Same);
                                    let (of, ident, head) = op::same(body).unwrap();
                                    let skip = (*kind == Kind::Own) as usize * 9;
                                    prop_assert_eq!(of, *kind);
                                    prop_assert_eq!(ident, op::ident(&Bytes::copy_from_slice(&b[skip..])));
                                    prop_assert_eq!(head, &b[..size]);
                                }
                                k => {
                                    prop_assert_eq!((o.kind, body), (*kind, &b[..]));
                                    if let Some((k, _)) = k {
                                        there.push(k);
                                        left.push(k);
                                    }
                                }
                            }
                        }
                        prop_assert_eq!(&keys, &left);
                        let same = got.iter().filter(|o| o.kind == Kind::Same).count() as u64;
                        prop_assert_eq!(t.aliased - aliased, same);
                        let idx = log.last().map_or(1, |e| e.0 + 1);
                        t.logged(idx, keys);
                        log.push((idx, g));
                    }
                    Step::Apply(n) => {
                        applied = (applied + n).min(log.len());
                        if let Some(&(idx, _)) = applied.checked_sub(1).and_then(|i| log.get(i)) {
                            t.applied(idx);
                        }
                    }
                    Step::Lead(keep) => {
                        log.truncate((applied + keep).min(log.len()));
                        term += 1;
                        prop_assert!(t.begin(term, || tail(&log, applied)));
                    }
                }
                let mut want: Vec<u64> = log[applied..].iter().flat_map(|(_, b)| copies(b)).collect();
                want.sort_unstable();
                want.dedup();
                prop_assert_eq!(t.len(), want.len());
                prop_assert!(want.iter().all(|k| t.at.contains_key(k)));
            }
        }
    }

    /// Why: a tail that does not read is no tail of none: nothing is given till it does.
    #[test]
    fn a_tail_that_does_not_read_is_not_known() {
        let mut t = Twice::default();
        assert!(!t.begin(2, || None));
        assert!(t.begin(2, || Some(vec![])));
        assert!(t.begin(2, || None), "the term is known");
    }
}
