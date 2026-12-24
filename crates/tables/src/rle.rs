//! Parquet's hybrid of runs and packed bits (`RLE`): a page's levels and its dictionary indices.

use crate::thrift::put_varint;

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
