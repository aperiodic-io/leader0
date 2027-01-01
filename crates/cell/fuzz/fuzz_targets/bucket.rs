//! What a restore reads of a bucket: a run's pack, its state and the names of its objects. Whole they
//! read back; damaged they give no other batch, and no panic.
#![no_main]
use bytes::Bytes;
use leader0_cell::bucket::{Of, State, packs, unpack};
use leader0_wire::proto::{Batch, LogId};
use libfuzzer_sys::fuzz_target;

fuzz_target!(
    |i: (Vec<(u8, u8, u8, u64)>, Vec<(u32, u8)>, Vec<u8>, String)| {
        let (all, bad, raw, name) = i;
        let hurt = |b: &mut Vec<u8>| {
            let n = b.len();
            bad.iter().for_each(|&(at, x)| b[at as usize % n] ^= x);
        };
        let batches: Vec<(Bytes, u64)> = (all.iter().enumerate())
            .map(|(n, &(stream, writer, len, ms))| {
                let log = LogId {
                    stream: ["a/x", "a/y", "plain"][stream as usize % 3].into(),
                    writer: ["w", "v"][writer as usize % 2].into(),
                    epoch: (writer / 128) as u64,
                };
                let first = n as u64 * (1 + (stream / 128) as u64);
                let b = Batch::encode(&log, first, &[(first, &[7; 255][..len as usize])]);
                (b.unwrap(), ms)
            })
            .collect();
        let mut got = vec![];
        for mut pack in packs(&batches).unwrap().into_values() {
            hurt(&mut pack);
            if let Ok(of) = unpack(&pack.into()) {
                got.extend(of.into_iter().map(|x| x.0));
            }
        }
        let had = |b: &Bytes| batches.iter().any(|x| x.0 == *b);
        assert!(got.iter().all(had) && (!bad.is_empty() || got.len() == batches.len()));
        let _ = unpack(&raw.clone().into());
        let _ = State::decode(&raw);
        let s = State {
            packs: vec![name.clone()],
            ..State::default()
        };
        let mut b = s.encode();
        hurt(&mut b);
        if let Ok(got) = State::decode(&b) {
            assert!(got == s);
        }
        if let Some((of, what)) = Of::read(&name) {
            assert_eq!(Of::read(&of.name(what)), Some((of, what)));
        }
    }
);
