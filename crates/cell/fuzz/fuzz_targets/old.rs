//! A file of what streams keep, off a disk: any file; and, with its checksums made right, one of
//! any records and batches, and one whose directory names any place.
#![no_main]
use leader0_cell::{old::Old, op};
use leader0_wire::proto::{Batch, LogId};
use libfuzzer_sys::fuzz_target;

/// A file of stream "s": `body`, the entry that says its `n` records are at `at`, and the tail.
fn file(body: &[u8], at: u64, n: u32) -> Vec<u8> {
    let recs = usize::try_from(at)
        .ok()
        .and_then(|at| body.get(at..at.checked_add((n as usize).checked_mul(64)?)?));
    let mut d = xxhash_rust::xxh3::xxh3_128(b"s").to_le_bytes().to_vec();
    d.extend(at.to_le_bytes());
    d.extend(n.to_le_bytes());
    d.extend(crc32c::crc32c(recs.unwrap_or_default()).to_le_bytes());
    let mut t = b"L0COLD02".to_vec();
    t.extend(1u32.to_le_bytes());
    t.extend(crc32c::crc32c(&d).to_le_bytes());
    for x in [body.len() as u64, 1, 1, 0] {
        t.extend(x.to_le_bytes());
    }
    t.extend(crc32c::crc32c(&t).to_le_bytes());
    t.resize(64, 0);
    [body, &d, &t].concat()
}

/// Records, then their batches: each a real batch or any bytes, its length as said or not.
fn kept(of: &[(Vec<u8>, bool, Option<u32>)]) -> Vec<u8> {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let (mut recs, mut batches) = (vec![], vec![]);
    for (i, (bytes, real, len)) in of.iter().enumerate() {
        let b = match real {
            true => Batch::encode(&log, i as u64, &[(0, bytes)]).unwrap(),
            false => bytes.clone().into(),
        };
        recs.extend([0u32, 1].iter().flat_map(|x| x.to_le_bytes()));
        recs.extend([i as u64, 1, 1].iter().flat_map(|x| x.to_le_bytes()));
        let len = len.unwrap_or(b.len() as u32);
        recs.extend([0, len].iter().flat_map(|x| x.to_le_bytes()));
        recs.extend([op::ident(&b), 0, 0].iter().flat_map(|x| x.to_le_bytes()));
        batches.extend_from_slice(&b);
    }
    [recs, batches].concat()
}

/// The batches of "s" that read, and how many records it has.
fn read(dir: &std::path::Path, b: &[u8]) -> Option<(usize, usize)> {
    std::fs::write(dir.join("old-00000001"), b).unwrap();
    let o = Old::open(dir, 1).ok()?;
    let _ = o.records("t");
    let recs = o.records("s").ok()?;
    let read = recs.iter().take(16).filter(|r| o.batch(r).is_ok()).count();
    Some((read, recs.len()))
}

fuzz_target!(
    |input: (&[u8], Vec<(Vec<u8>, bool, Option<u32>)>, (u64, u32))| {
        let (raw, of, (at, n)) = input;
        let dir = tempfile::tempdir().unwrap();
        // (the target still seals as the product reads, or it checks nothing)
        static KNOWN: std::sync::Once = std::sync::Once::new();
        KNOWN.call_once(|| {
            let one = [(b"x".to_vec(), true, None)];
            assert_eq!(read(dir.path(), &file(&kept(&one), 0, 1)), Some((1, 1)));
        });
        read(dir.path(), raw);
        let of = &of[..of.len().min(16)];
        let body = kept(of);
        read(dir.path(), &file(&body, 0, of.len() as u32));
        read(dir.path(), &file(&body, at, n));
    }
);
