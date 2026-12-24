//! Parquet's hybrid of runs and packed bits (`RLE`): a page's levels and its dictionary indices.

use crate::thrift::{Reader, put_varint};

/// The bits a value up to `max` takes.
pub fn width(max: u32) -> u32 {
    u32::BITS - max.leading_zeros()
}

/// The least that is written as a run: values are packed in groups of as many.
const GROUP: usize = 8;

/// `values`, each of `width` bits, appended to `out`: a run of eight or more alike (or of what
/// is left) as one, the rest packed, eight at a time.
pub fn put<T: Copy + Eq + Into<u32>>(out: &mut Vec<u8>, values: &[T], width: u32) {
    // (how many of `v`'s first are alike, counted to `most`)
    let alike = |v: &[T], most: usize| {
        v.iter()
            .take(most)
            .take_while(|&&x| Some(&x) == v.first())
            .count()
    };
    let mut rest = values;
    while !rest.is_empty() {
        let run = alike(rest, rest.len());
        if run >= GROUP || run == rest.len() {
            put_varint(out, (run as u64) << 1);
            let v: u32 = rest[0].into();
            out.extend_from_slice(&v.to_le_bytes()[..width.div_ceil(8) as usize]);
            rest = &rest[run..];
            continue;
        }
        let mut n = 0;
        while n < rest.len() && (n == 0 || alike(&rest[n..], GROUP) < GROUP) {
            n = (n + GROUP).min(rest.len());
        }
        let (packed, after) = rest.split_at(n);
        put_varint(out, (n.div_ceil(GROUP) as u64) << 1 | 1);
        for group in packed.chunks(GROUP) {
            pack(out, group, width);
        }
        rest = after;
    }
}

/// Eight values (the last ones missing are 0) in `width` bytes, the first in the lowest bits.
fn pack<T: Copy + Into<u32>>(out: &mut Vec<u8>, group: &[T], width: u32) {
    let (mut bits, mut held) = (0u64, 0);
    for i in 0..GROUP {
        let v: u32 = group.get(i).map_or(0, |&v| v.into());
        bits |= u64::from(v) << held;
        held += width;
        while held >= 8 {
            out.push(bits as u8);
            bits >>= 8;
            held -= 8;
        }
    }
}

/// Values of `width` bits as `put` writes them, read from bytes anyone wrote: None ends them,
/// at their bytes' end or where they are damaged.
pub struct Values<'a> {
    bytes: &'a [u8],
    width: u32,
    run: Run<'a>,
}

enum Run<'a> {
    /// One value, that many times more.
    Of(u32, u64),
    /// Packed ones: their bytes, and the bits read and not yet taken of them.
    Packed(&'a [u8], u64, u32),
}

impl<'a> Values<'a> {
    /// (None: no value has as many bits)
    pub fn new(bytes: &'a [u8], width: u32) -> Option<Values<'a>> {
        (width <= u32::BITS).then_some(Values {
            bytes,
            width,
            run: Run::Of(0, 0),
        })
    }

    fn run(&mut self) -> Option<Run<'a>> {
        let mut head = Reader::new(self.bytes);
        let n = head.varint()?;
        let (n, packed) = (n >> 1, n & 1 == 1);
        // (a run of none would be read for as long as there are bytes)
        (n > 0).then_some(())?;
        let bytes = match packed {
            true => usize::try_from(n).ok()?.checked_mul(self.width as usize)?,
            false => self.width.div_ceil(8) as usize,
        };
        // (the last group's may be cut short: some writers leave out what holds no value)
        let bytes = match packed {
            true => bytes.min(head.rest().len()),
            false => bytes,
        };
        let (own, rest) = head.rest().split_at_checked(bytes)?;
        self.bytes = rest;
        Some(match packed {
            // (no bits: that many zeros)
            true if self.width == 0 => Run::Of(0, n.checked_mul(8)?),
            true => Run::Packed(own, 0, 0),
            false => Run::Of(own.iter().rev().fold(0, |v, &b| v << 8 | u32::from(b)), n),
        })
    }
}

impl Iterator for Values<'_> {
    type Item = u32;

    #[inline]
    fn next(&mut self) -> Option<u32> {
        loop {
            match &mut self.run {
                Run::Of(v, n) if *n > 0 => {
                    *n -= 1;
                    return Some(*v);
                }
                Run::Packed(bytes, bits, held) => {
                    while *held < self.width
                        && let Some((&b, rest)) = bytes.split_first()
                    {
                        *bits |= u64::from(b) << *held;
                        *held += 8;
                        *bytes = rest;
                    }
                    if *held >= self.width {
                        let v = *bits & ((1 << self.width) - 1);
                        *bits >>= self.width;
                        *held -= self.width;
                        return Some(v as u32);
                    }
                }
                Run::Of(..) => {}
            }
            self.run = self.run()?;
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// Runs of any 4 bytes, of any width up to 9: no panic, and no value of more bytes than its width takes.
    #[kani::proof]
    #[kani::unwind(7)]
    fn any_runs_hold_values_of_their_width() {
        let b: [u8; 4] = kani::any();
        let width: u32 = kani::any();
        kani::assume((1..=9).contains(&width));
        let mut values = Values::new(&b, width).unwrap();
        for _ in 0..3 {
            if let Some(v) = values.next() {
                assert!(v >> width.next_multiple_of(8) == 0);
            }
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;

    /// Why (mutants): any split into runs and packed groups reads back, and the wrong one is a
    /// larger file: eight alike or more, or what is left, are one run, the rest packed by eights
    /// up to the next.
    #[test]
    fn eight_alike_are_a_run_and_the_rest_are_packed() {
        let of = |values: &[u32]| {
            let mut out = vec![];
            put(&mut out, values, 1);
            out
        };
        let mixed = [0, 1, 0, 1, 0, 1, 0, 1];
        assert_eq!(of(&[1; 3]), [3 << 1, 1]);
        assert_eq!(
            of(&[&[1; 8][..], &[0, 1, 0]].concat()),
            [8 << 1, 1, 3, 0b010]
        );
        assert_eq!(of(&[&[1; 7][..], &[0]].concat()), [3, 0x7f]);
        assert_eq!(of(&[mixed, [1; 8]].concat()), [3, 0xaa, 8 << 1, 1]);
        assert_eq!(of(&[mixed, mixed].concat()), [2 << 1 | 1, 0xaa, 0xaa]);
        assert_eq!(
            of(&[&mixed[..], &[1; 7], &[0]].concat()),
            [2 << 1 | 1, 0xaa, 0x7f]
        );
    }
}
