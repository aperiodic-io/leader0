//! The decoders of the store's files on any bytes, sealed as the file's own checksum seals them,
//! so that what is behind the checksum is reached (the fuzz target `db`, and `props`).

use crate::bytes::R;
use crate::manifest::Manifest;
use crate::run::{Block, Index, seal};
use crate::{Layer, frame};

/// None panics, and what one accepts it holds whole.
pub fn decode_all(b: &[u8]) {
    let at = frame::At {
        generation: 7,
        start: 8,
        seq: 9,
    };
    frame::decode(b, at.generation, at.start);
    let mut f = vec![];
    frame::encode(&mut f, at, &Layer::new()).unwrap();
    f.truncate(frame::HEADER);
    f.extend_from_slice(b);
    let len = f.len() as u32;
    f[4..8].copy_from_slice(&len.to_le_bytes());
    let crc = crc32c::crc32c(&f[12..]).to_le_bytes();
    f[8..12].copy_from_slice(&crc);
    f.resize(f.len().next_multiple_of(8), 0);
    let (seq, rows, len) = frame::decode(&f, at.generation, at.start).expect("sealed");
    assert_eq!((seq, rows, len), (at.seq, b, f.len()));
    assert!(frame::decode(&f, at.generation + 1, at.start).is_none());
    assert!(frame::decode(&f, at.generation, at.start + 8).is_none());
    if let Some(rows) = frame::rows(R(rows)) {
        f.clear();
        frame::encode(&mut f, at, &rows).unwrap();
        let again = frame::decode(&f, at.generation, at.start).expect("encoded");
        assert_eq!(frame::rows(R(again.1)), Some(rows));
    }

    let mut block = Block::of([b, &seal(1, 2, b)].concat());
    if block.parse(1, 2).is_some() {
        let bytes = (0..block.len()).map(|i| block.value(i).map_or(0, <[u8]>::len));
        assert!(bytes.sum::<usize>() < b.len());
        (0..block.len()).for_each(|i| assert!(block.key(i).len() <= b.len()));
    }
    Index::parse(b);

    let _ = Manifest::decode(b);
    let mut m = [b"LDM1", b].concat();
    let crc = crc32c::crc32c(&m).to_le_bytes();
    m.extend_from_slice(&crc);
    if let Ok(read) = Manifest::decode(&m) {
        assert_eq!(read.encode(), m);
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::bytes::put;
    use crate::manifest::Refused;
    use proptest::prelude::*;

    /// Bytes that are often what a decoder looks for: small numbers and short strings.
    fn bytes() -> impl Strategy<Value = Vec<u8>> {
        let some = prop_oneof![0u8..6, any::<u8>()];
        prop_oneof![
            prop::collection::vec(some, 0..60),
            prop::collection::vec(0u8..3, 0..9),
        ]
    }

    proptest! {
        /// Why: a file's checksum says who wrote it, not that its reader agrees with the writer:
        /// a decoder that panics takes the node down at every start.
        #[test]
        fn no_bytes_make_a_decoder_panic(b in bytes()) {
            decode_all(&b);
        }

        /// Why: a number read otherwise than it was written is a length, so another row.
        #[test]
        fn a_number_reads_as_written_and_in_one_form_alone(x in any::<u64>(), s in 0u32..64) {
            let mut b = vec![];
            put(&mut b, x >> s);
            prop_assert_eq!(R(&b).num(), Some(x >> s));
            prop_assert_eq!(R(&b[..b.len() - 1]).num(), None);
            *b.last_mut().unwrap() |= 0x80;
            b.push(0);
            prop_assert_eq!(R(&b).num(), None);
        }

        /// Why: the manifest is what says which files are the store.
        #[test]
        fn a_manifest_reads_as_written_and_refuses_damage(
            n in any::<[u64; 6]>(),
            runs in prop::collection::vec(any::<(u64, u64)>(), 0..5),
            bit in any::<prop::sample::Index>(),
        ) {
            let m = Manifest {
                next_file: n[0],
                first_seq: n[1],
                logs: [(n[2], n[3]), (n[4], n[5])],
                runs,
            };
            let mut b = m.encode();
            prop_assert_eq!(Manifest::decode(&b), Ok(m));
            decode_all(&b[4..b.len() - 4]);
            let bit = bit.index(b.len() * 8);
            b[bit / 8] ^= 1 << (bit % 8);
            prop_assert_eq!(Manifest::decode(&b), Err(Refused::Damaged));
        }
    }

    /// Why: a sorted file's block read at another's place holds another's rows.
    #[test]
    fn a_block_reads_at_its_own_place_alone() {
        // (`ab` with a value, then `ac` removed)
        let rows = b"\x00\x02\x02abv\x01\x01\x00c";
        let sealed = [&rows[..], &seal(1, 2, rows)].concat();
        let mut block = Block::of(sealed);
        block.parse(1, 2).unwrap();
        assert_eq!(
            (block.key(0), block.value(0)),
            (&b"ab"[..], Some(&b"v"[..]))
        );
        assert_eq!((block.key(1), block.value(1)), (&b"ac"[..], None));
        assert!(block.parse(1, 3).is_none() && block.parse(2, 2).is_none());
    }

    /// Why: a file of something else is not a store of another release.
    #[test]
    fn a_manifest_of_another_kind_is_damage() {
        let b = b"LDX1".to_vec();
        let sealed = [&b[..], &crc32c::crc32c(&b).to_le_bytes()].concat();
        assert_eq!(Manifest::decode(&sealed), Err(Refused::Damaged));
        assert_eq!(Manifest::decode(&b[..3]), Err(Refused::Damaged));
    }

    /// Why: more than ten bytes, or more than 64 bits, is no number of ours.
    #[test]
    fn a_number_over_64_bits_is_refused() {
        let most = [[0xff; 9].as_slice(), &[1]].concat();
        assert_eq!(R(&most).num(), Some(u64::MAX));
        let over = [[0xff; 9].as_slice(), &[2]].concat();
        assert_eq!(R(&over).num(), None);
    }
}

/// Kani: the decoders of the store's files on any bytes up to a bound, whatever a checksum says
/// of them (`crc32c` stubbed to any number): none panics, and what one accepts lies within what
/// it was given.
#[cfg(kani)]
mod proofs {
    use crate::bytes::{R, put};
    use crate::frame;
    use crate::manifest::Manifest;
    use crate::run::{self, Index};

    fn crc_any(_b: &[u8]) -> u32 {
        kani::any()
    }

    /// A number reads in the one form `put` writes.
    #[kani::proof]
    #[kani::unwind(12)]
    fn a_number_has_one_form() {
        let b: [u8; 11] = kani::any();
        let mut r = R(&b);
        if let Some(x) = r.num() {
            let n = b.len() - r.0.len();
            let mut again = Vec::with_capacity(11);
            put(&mut again, x);
            assert!(again[..] == b[..n]);
        }
    }

    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc_any)]
    #[kani::unwind(12)]
    fn a_frame_lies_within_its_bytes() {
        let b: [u8; frame::HEADER + 8] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let (generation, start) = (kani::any(), kani::any());
        if let Some((_, rows, len)) = frame::decode(&b[..n], generation, start) {
            assert!(frame::HEADER + rows.len() <= n);
            assert!(len % 8 == 0 && len >= frame::HEADER + rows.len());
            assert!(b[12..20] == generation.to_le_bytes() && b[20..28] == start.to_le_bytes());
        }
    }

    #[kani::proof]
    #[kani::unwind(12)]
    fn a_row_lies_within_its_frame() {
        let b: [u8; 14] = kani::any();
        let mut r = R(&b);
        if let Some((k, v)) = frame::next_row(&mut r) {
            // (taken, so that `frame::rows` ends)
            assert!(r.0.len() + 2 + k.len() + v.map_or(0, <[u8]>::len) <= b.len());
        }
    }

    /// Of a block: `Block::parse` alone puts the keys together from it.
    #[kani::proof]
    #[kani::unwind(12)]
    fn a_row_lies_within_its_block() {
        let b: [u8; 14] = kani::any();
        let (mut r, prev) = (R(&b), kani::any());
        if let Some((shared, rest, v)) = run::next_row(&mut r, prev) {
            assert!(shared <= prev);
            assert!(r.0.len() + 3 + rest.len() + v.map_or(0, <[u8]>::len) <= b.len());
        }
    }

    #[kani::proof]
    #[kani::unwind(10)]
    fn an_index_never_panics() {
        let b: [u8; 8] = kani::any();
        Index::parse(&b);
    }

    /// One sorted file's worth of bytes, any count of them said.
    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc_any)]
    #[kani::unwind(6)]
    fn a_manifest_holds_what_its_bytes_do() {
        let b: [u8; 4 + 48 + 8 + 16 + 4] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        if let Ok(m) = Manifest::decode(&b[..n]) {
            assert!(64 + 16 * m.runs.len() == n);
        }
    }
}
