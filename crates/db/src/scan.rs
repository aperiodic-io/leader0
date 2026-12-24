//! Rows in order, of layers in RAM and sorted files together: of a key in several, the newest.

use crate::Layer;
use crate::run::{Block, Run, partition};
use std::io::Result;
use std::ops::Bound;

type Row<'a> = (&'a [u8], Option<&'a [u8]>);
pub type Range<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>);

/// A range no key is in, whose bounds a `BTreeMap` may not be asked for.
pub fn is_empty(range: Range<'_>) -> bool {
    match range {
        (Bound::Included(lo), Bound::Included(hi)) => lo > hi,
        (Bound::Included(lo) | Bound::Excluded(lo), Bound::Included(hi) | Bound::Excluded(hi)) => {
            lo >= hi
        }
        _ => false,
    }
}

fn before(key: &[u8], b: Bound<&[u8]>) -> bool {
    matches!(b, Bound::Included(b) if key < b) || matches!(b, Bound::Excluded(b) if key <= b)
}

fn past(key: &[u8], b: Bound<&[u8]>) -> bool {
    matches!(b, Bound::Included(b) if key > b) || matches!(b, Bound::Excluded(b) if key >= b)
}

/// Where a scan is in a file: its block read, which one that is, and the row there (None: at
/// the file's end).
pub struct Cursor<'a> {
    run: &'a Run,
    block: Block,
    i: usize,
    at: Option<usize>,
}

impl Cursor<'_> {
    /// Past the end of a block, the next one's first row.
    fn settle(&mut self, rev: bool) -> Result<()> {
        let next = match (rev, self.at) {
            (false, Some(n)) if n == self.block.len() => {
                Some(self.i + 1).filter(|&i| i < self.run.blocks())
            }
            (true, None) => self.i.checked_sub(1),
            _ => return Ok(()),
        };
        self.at = None;
        if let Some(next) = next {
            self.run.read(next, &mut self.block)?;
            self.i = next;
            self.at = Some(if rev { self.block.len() - 1 } else { 0 });
        }
        Ok(())
    }
}

/// Where a scan is in one layer or file.
pub enum Source<'a> {
    Layer(Box<dyn Iterator<Item = Row<'a>> + 'a>, Option<Row<'a>>),
    Run(Cursor<'a>),
}

impl<'a> Source<'a> {
    pub fn layer(l: &'a Layer, range: Range<'_>, rev: bool) -> Source<'a> {
        let it = l
            .range::<[u8], _>(range)
            .map(|(k, v)| (&k[..], v.as_deref()));
        let mut it: Box<dyn Iterator<Item = Row<'a>> + 'a> = match rev {
            false => Box::new(it),
            true => Box::new(it.rev()),
        };
        let first = it.next();
        Source::Layer(it, first)
    }

    pub fn run(run: &'a Run, (lo, hi): Range<'_>, rev: bool) -> Result<Source<'a>> {
        // (a key before the file's first is in no block: the first)
        let i = match if rev { hi } else { lo } {
            Bound::Included(k) | Bound::Excluded(k) => run.find(k).unwrap_or(0),
            Bound::Unbounded => (run.blocks() - 1) * rev as usize,
        };
        let mut block = Block::default();
        run.read(i, &mut block)?;
        let n = block.len();
        let at = match rev {
            false => Some(partition(n, |i| before(block.key(i), lo))),
            true => partition(n, |i| !past(block.key(i), hi)).checked_sub(1),
        };
        let mut c = Cursor { run, block, i, at };
        c.settle(rev)?;
        Ok(Source::Run(c))
    }

    fn row(&self) -> Option<Row<'_>> {
        match self {
            Source::Layer(_, row) => *row,
            Source::Run(c) => c.at.map(|i| (c.block.key(i), c.block.value(i))),
        }
    }

    fn advance(&mut self, rev: bool) -> Result<()> {
        match self {
            Source::Layer(it, row) => *row = it.next(),
            Source::Run(c) => {
                c.at = match rev {
                    false => c.at.map(|i| i + 1),
                    true => c.at.and_then(|i| i.checked_sub(1)),
                };
                c.settle(rev)?;
            }
        }
        Ok(())
    }
}

/// Visits the rows of `sources` (newest first) within `range`, removals too, until `f` says
/// stop (false).
pub fn walk(
    mut sources: Vec<Source<'_>>,
    (lo, hi): Range<'_>,
    rev: bool,
    mut f: impl FnMut(&[u8], Option<&[u8]>) -> Result<bool>,
) -> Result<()> {
    let mut same = vec![];
    loop {
        same.clear();
        let mut best: Option<&[u8]> = None;
        for (i, s) in sources.iter().enumerate() {
            let Some((k, _)) = s.row() else { continue };
            let order = best.map_or(std::cmp::Ordering::Less, |b| match rev {
                false => k.cmp(b),
                true => b.cmp(k),
            });
            if order.is_lt() {
                same.clear();
                best = Some(k);
            }
            if order.is_le() {
                same.push(i);
            }
        }
        let Some((k, v)) = same.first().and_then(|&i| sources[i].row()) else {
            return Ok(());
        };
        let out = if rev { before(k, lo) } else { past(k, hi) };
        if out || !f(k, v)? {
            return Ok(());
        }
        for &i in &same {
            sources[i].advance(rev)?;
        }
    }
}
