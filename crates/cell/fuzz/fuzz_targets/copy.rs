//! A copy of a peer's files as it comes off the network: any bytes; and parts of a real copy,
//! left out, repeated and put among parts of any kinds, their checksums made right. It is taken
//! whole or refused, writes nothing outside its own directory, and one that is taken opens.
#![no_main]
use leader0_cell::wal::Wal;
use leader0_cell::{copy, peer::Peer, peer::Said, seg};
use libfuzzer_sys::fuzz_target;
use raft::eraftpb::{ConfState, Entry};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::LazyLock;

#[derive(Debug, arbitrary::Arbitrary)]
enum Part {
    /// One of a real copy's.
    Real(u8),
    Raw(u8, Vec<u8>),
    File(Vec<u8>, Vec<u8>),
    /// The end of a copy of the files above it.
    Entry(u64, u64, Vec<u8>),
    End(u64),
}

fn config(at: &Path) -> leader0_storage::Config {
    leader0_storage::Config {
        segment_size: 1 << 20,
        spares: 0,
        ..leader0_storage::Config::new(at.join("log"))
    }
}

/// The parts of a copy that a node of four entries, three in a segment, sends.
static REAL: LazyLock<Vec<Vec<u8>>> = LazyLock::new(|| {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = Wal::open(config(dir.path()), ConfState::default(), (0, 0)).unwrap();
    for index in 1..=4 {
        let data = 7u64.to_le_bytes().to_vec().into();
        let e = Entry {
            index,
            term: 1,
            data,
            ..Entry::default()
        };
        wal.write(&[e], None, 0, false).unwrap();
    }
    let h = seg::SnapHead {
        seg: 1,
        upto: 3,
        term: 1,
        ..Default::default()
    };
    seg::seal(dir.path(), (&wal.store, &seg::Segs::default()), &h, &|_| {
        true
    })
    .unwrap();
    let mut w = vec![];
    copy::send(dir.path(), &wal.store, 4, &Said::default(), &mut w).unwrap();
    // (the target still takes what the product sends, or it checks nothing)
    assert!(take_in(&w));
    let mut parts = vec![];
    let mut rest = &w[..];
    while !rest.is_empty() {
        let n = 9 + u32::from_le_bytes(rest[1..5].try_into().unwrap()) as usize;
        parts.push(rest[..n].to_vec());
        rest = &rest[n..];
    }
    parts
});

/// Whether the copy `b` was taken.
fn take_in(b: &[u8]) -> bool {
    let dir = tempfile::tempdir().unwrap();
    let to = dir.path().join("node");
    std::fs::create_dir(&to).unwrap();
    let got = copy::receive(
        &mut &b[..],
        &to,
        &config(&to),
        &Default::default(),
        (0, 0),
        |_, _| vec![],
        &|_| true,
    );
    if got.is_ok() {
        copy::take(&to).unwrap();
        if let Some(&n) = seg::list(&to, "snap").unwrap().last() {
            seg::load(&seg::name(&to, "snap", n)).expect("a snapshot that was taken");
        }
        Wal::open(config(&to), ConfState::default(), (0, 0)).expect("a log that was taken");
    }
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    got.is_ok()
}

fuzz_target!(|input: (&[u8], Vec<Part>)| {
    let (raw, parts) = input;
    let mut w = vec![];
    let put = |w: &mut Vec<u8>, kind: u8, b: &[u8]| {
        w.push(kind);
        w.extend((b.len() as u32).to_le_bytes());
        w.extend(crc32c::crc32c(b).to_le_bytes());
        w.extend_from_slice(b);
    };
    // each file's length and CRC-32C, for the end to say
    let mut of = BTreeMap::<String, (u64, u32)>::new();
    let add = |of: &mut BTreeMap<String, (u64, u32)>, part: &[u8]| {
        let Some((n, rest)) = part.split_first_chunk::<4>() else {
            return;
        };
        if let Some((name, b)) = rest.split_at_checked(u32::from_le_bytes(*n) as usize) {
            let name = String::from_utf8_lossy(name).into_owned();
            let (len, crc) = of.entry(name).or_default();
            (*len, *crc) = (*len + b.len() as u64, crc32c::crc32c_append(*crc, b));
        }
    };
    for p in parts.into_iter().take(16) {
        match p {
            Part::Real(i) => {
                let p = &REAL[i as usize % REAL.len()];
                if p[0] == 1 {
                    add(&mut of, &p[9..]);
                }
                w.extend_from_slice(p);
            }
            Part::Raw(k, b) => put(&mut w, k, &b),
            Part::File(name, b) => {
                let mut f = (name.len() as u32).to_le_bytes().to_vec();
                f.extend(name);
                f.extend(b);
                add(&mut of, &f);
                put(&mut w, 1, &f);
            }
            Part::Entry(index, term, data) => {
                let e = Entry {
                    index,
                    term,
                    data: data.into(),
                    ..Entry::default()
                };
                put(&mut w, 2, &Peer::Have(e).encode().concat());
            }
            Part::End(upto) => {
                let none: [u64; 0] = [];
                let end = serde_json::to_vec(&(upto, none, none, &of)).unwrap();
                put(&mut w, 4, &end);
            }
        }
    }
    LazyLock::force(&REAL);
    take_in(raw);
    take_in(&w);
});
