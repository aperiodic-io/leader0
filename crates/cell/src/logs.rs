//! A stream's writer logs: by their number, which is the order they were opened in, and by writer and epoch.
//! A stream may have thousands, and every batch looks for its own.
use crate::table::Log;
use std::ops::{Deref, DerefMut, Range};

/// So many are looked through in line: most streams have one.
const FEW: usize = 16;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Logs {
    all: Vec<Log>,
    /// Their places by writer and epoch, once there are more than a few.
    by: Vec<u32>,
}

impl Deref for Logs {
    type Target = [Log];
    fn deref(&self) -> &[Log] {
        &self.all
    }
}
impl DerefMut for Logs {
    fn deref_mut(&mut self) -> &mut [Log] {
        &mut self.all
    }
}
impl<'a> IntoIterator for &'a Logs {
    type Item = &'a Log;
    type IntoIter = std::slice::Iter<'a, Log>;
    fn into_iter(self) -> Self::IntoIter {
        self.all.iter()
    }
}
impl IntoIterator for Logs {
    type Item = Log;
    type IntoIter = std::vec::IntoIter<Log>;
    fn into_iter(self) -> Self::IntoIter {
        self.all.into_iter()
    }
}

impl From<Vec<Log>> for Logs {
    fn from(mut all: Vec<Log>) -> Logs {
        all.sort_by_key(|l| l.lid);
        let mut l = Logs { all, by: vec![] };
        l.sort();
        l
    }
}

impl Logs {
    fn sort(&mut self) {
        self.by.clear();
        if self.all.len() > FEW {
            let key = |i: &u32| {
                let l = &self.all[*i as usize];
                (&*l.writer, l.epoch)
            };
            let mut by: Vec<u32> = (0..self.all.len() as u32).collect();
            by.sort_unstable_by(|a, b| key(a).cmp(&key(b)));
            self.by = by;
        }
    }

    /// Where in `by` one of `writer` and `epoch` is, or would be.
    fn place(&self, writer: &str, epoch: u64) -> usize {
        self.by.partition_point(|&i| {
            let l = &self.all[i as usize];
            (&*l.writer, l.epoch) < (writer, epoch)
        })
    }

    /// The writer's, in `by`.
    fn its(&self, writer: &str) -> Range<usize> {
        let to = |i: &u32| *self.all[*i as usize].writer <= *writer;
        self.place(writer, 0)..self.by.partition_point(to)
    }

    /// The place of the log of `writer` and `epoch`.
    pub fn at(&self, writer: &str, epoch: u64) -> Option<usize> {
        let is = |l: &Log| l.epoch == epoch && *l.writer == *writer;
        if self.by.is_empty() {
            return self.all.iter().position(is);
        }
        let i = *self.by.get(self.place(writer, epoch))? as usize;
        is(&self.all[i]).then_some(i)
    }

    /// The one of this number.
    pub fn numbered(&self, lid: u32) -> Option<&Log> {
        let i = self.all.binary_search_by_key(&lid, |l| l.lid).ok()?;
        Some(&self.all[i])
    }

    /// The newest epoch of `writer`.
    pub fn newest(&self, writer: &str) -> Option<u64> {
        if self.by.is_empty() {
            let its = self.all.iter().filter(|l| *l.writer == *writer);
            return its.map(|l| l.epoch).max();
        }
        let its = self.its(writer);
        let i = self.by[its].last()?;
        Some(self.all[*i as usize].epoch)
    }

    /// One more, newer than all: its place.
    pub fn push(&mut self, l: Log) -> usize {
        debug_assert!(self.all.last().is_none_or(|last| last.lid < l.lid));
        let i = self.all.len();
        if self.by.is_empty() {
            self.all.push(l);
            self.sort();
            return i;
        }
        let at = self.place(&l.writer, l.epoch);
        self.all.push(l);
        self.by.insert(at, i as u32);
        i
    }

    /// Those of `writer` that are not `kept` go. (Looked at by the writer's own: what is kept need not be in the
    /// order of epochs, as one that holds batches past a gap is kept)
    pub fn retain_of(&mut self, writer: &str, kept: impl Fn(&Log) -> bool) {
        let go = match self.by.is_empty() {
            true => true,
            false => self.by[self.its(writer)]
                .iter()
                .any(|&i| !kept(&self.all[i as usize])),
        };
        if go {
            self.retain(|l| *l.writer != *writer || kept(l));
        }
    }

    pub fn retain(&mut self, kept: impl Fn(&Log) -> bool) {
        let had = self.all.len();
        self.all.retain(kept);
        if self.all.len() < had {
            self.sort();
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::table::Born;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    fn log(lid: u32, writer: &str, epoch: u64) -> Log {
        Log {
            lid,
            writer: writer.into(),
            epoch,
            start: 0,
            next: 0,
            last: (0, 0, 0),
            newest: Born::default(),
            held: BTreeMap::new(),
        }
    }

    proptest! {
        /// Why: a batch that is put in another writer's log, or finds no log where it has one, is lost to its
        /// readers. (Against a look through them all.)
        #[test]
        fn logs_are_found_as_by_looking_through_them_all(
            ops in prop::collection::vec((0..9u8, "[ab]{0,2}", 0..6u64), 1..120),
        ) {
            let (mut l, mut all) = (Logs::default(), Vec::<Log>::new());
            let mut lid = 0;
            for (op, w, e) in ops {
                let is = |l: &Log| l.epoch == e && *l.writer == *w;
                let at = all.iter().position(is);
                prop_assert_eq!(l.at(&w, e), at);
                match op {
                    0 => {
                        l.retain_of(&w, |l| l.epoch >= e);
                        all.retain(|l| *l.writer != *w || l.epoch >= e);
                    }
                    // (what is kept need not be in the order of epochs: one that holds batches past a gap is)
                    2 => {
                        l.retain_of(&w, |l| l.epoch != e);
                        all.retain(|l| *l.writer != *w || l.epoch != e);
                    }
                    1 => {
                        l.retain(|l| l.lid as u64 % 7 != e);
                        all.retain(|l| l.lid as u64 % 7 != e);
                    }
                    _ if at.is_none() => {
                        lid += 1 + e as u32;
                        prop_assert_eq!(l.push(log(lid, &w, e)), all.len());
                        all.push(log(lid, &w, e));
                    }
                    _ => {}
                }
                prop_assert_eq!(&l[..], &all[..]);
                let its = all.iter().filter(|l| *l.writer == *w);
                prop_assert_eq!(l.newest(&w), its.map(|l| l.epoch).max());
                prop_assert_eq!(l.numbered(lid), all.iter().find(|l| l.lid == lid));
                // (as it is read from a snapshot, or put together by a move)
                all.reverse();
                prop_assert_eq!(&Logs::from(all.clone()), &l);
                all.reverse();
            }
        }
    }
}
