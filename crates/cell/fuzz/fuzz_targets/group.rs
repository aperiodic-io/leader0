//! Entries of the log applied to the table: any bytes as an entry, and entries of ops made of
//! any bodies, so that the table's own reading of them is reached.
#![no_main]
use bytes::Bytes;
use leader0_cell::op::{self, Head, Kind};
use leader0_cell::{edition, seg, table::Table, tenants};
use libfuzzer_sys::fuzz_target;

const KINDS: [Kind; 12] = [
    Kind::Append,
    Kind::Delete,
    Kind::Commit,
    Kind::Claim,
    Kind::Own,
    Kind::Drop,
    Kind::Move,
    Kind::Import,
    Kind::Command,
    Kind::Stored,
    Kind::Again,
    Kind::Recorded,
];

fuzz_target!(|entries: Vec<(bool, Vec<(u8, Vec<u8>)>)>| {
    if !edition::is_set() {
        tenants::serve();
    }
    let mut t = Table::new(1);
    for (idx, (raw, ops)) in entries.into_iter().enumerate() {
        let mut b = 7u64.to_le_bytes().to_vec();
        for (k, body) in &ops {
            let _ = Head::of(body);
            match raw {
                true => b.extend_from_slice(body),
                false => op::put(&mut b, KINDS[*k as usize % KINDS.len()], 1, 1, &[body]),
            }
        }
        let b: Bytes = b.into();
        let _ = seg::apply(&mut t, idx as u64 + 1, &b, &mut |_, _| {}, |_, _, _, _| {});
    }
    for i in 0..t.streams.len() {
        assert_eq!(t.find(&t.streams[i].name), Some(i as u32));
    }
});
