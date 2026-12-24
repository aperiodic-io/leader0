//! Rows in order, of layers in RAM and sorted files together: of a key in several, the newest.

use crate::Layer;
use crate::run::{Block, Run, partition};
use std::io::Result;
use std::ops::Bound;

type Row<'a> = (&'a [u8], Option<&'a [u8]>);
pub type Range<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>);

/// Where a scan is in one layer or file.
pub enum Source<'a> {
    Layer(Box<dyn Iterator<Item = Row<'a>> + 'a>, Option<Row<'a>>),
    /// The file, its block read, which one it is, and the row there (None: at its end).
    Run(&'a Run, Block, usize, Option<usize>),
}

fn before(key: &[u8], b: Bound<&[u8]>) -> bool {
    match b {
        Bound::Included(b) => key < b,
        Bound::Excluded(b) => key <= b,
        Bound::Unbounded => false,
    }
}

fn past(key: &[u8], b: Bound<&[u8]>) -> bool {
    match b {
        Bound::Included(b) => key > b,
        Bound::Excluded(b) => key >= b,
        Bound::Unbounded => false,
    }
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
        let key = match if rev { hi } else { lo } {
            Bound::Included(k) | Bound::Excluded(k) => Some(k),
            Bound::Unbounded => None,
        };
        let last = run.blocks() - 1;
        let i = match key {
            Some(k) => run.find(k),
            None => rev.then_some(last),
        };
        let mut s = Source::Run(run, Block::default(), i.unwrap_or(0), None);
        let Source::Run(_, block, _, at) = &mut s else {
            unreachable!()
        };
        run.read(i.unwrap_or(0), block)?;
        let n = block.len();
        *at = match rev {
            false => Some(partition(n, |i| before(block.key(i), lo))),
            true => partition(n, |i| !past(block.key(i), hi)).checked_sub(1),
        };
        s.settle(rev)?;
        Ok(s)
    }

    /// Past the end of a block, the next one's first row.
    fn settle(&mut self, rev: bool) -> Result<()> {
        let Source::Run(run, block, i, at) = self else {
            return Ok(());
        };
        let next = match (rev, *at) {
            (false, Some(n)) if n == block.len() => Some(*i + 1).filter(|i| *i < run.blocks()),
            (true, None) => i.checked_sub(1),
            _ => return Ok(()),
        };
        *at = None;
        if let Some(next) = next {
            run.read(next, block)?;
            *i = next;
            *at = Some(if rev { block.len() - 1 } else { 0 });
        }
        Ok(())
    }

    fn row(&self) -> Option<Row<'_>> {
        match self {
            Source::Layer(_, row) => *row,
            Source::Run(_, block, _, at) => at.map(|i| (block.key(i), block.value(i))),
        }
    }

    fn advance(&mut self, rev: bool) -> Result<()> {
        match self {
            Source::Layer(it, row) => *row = it.next(),
            Source::Run(_, _, _, at) => {
                *at = match rev {
                    false => at.map(|i| i + 1),
                    true => at.and_then(|i| i.checked_sub(1)),
                };
                self.settle(rev)?;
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
