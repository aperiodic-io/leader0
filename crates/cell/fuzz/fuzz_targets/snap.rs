//! A snapshot off a disk: any file; and, under the right magic and hash, a head with rows made of
//! any fields, or any parts, and the tenants of any commands, some bytes of them damaged.
#![no_main]
mod any;
use any::{One, Say, body};
use leader0_cell::{edition, seg};
use libfuzzer_sys::fuzz_target;
use std::sync::Once;

#[derive(Debug, arbitrary::Arbitrary)]
struct Row {
    name: String,
    nums: [u64; 4],
    seg_lid: [u32; 2],
    logs: Vec<(u32, String, [u64; 10], Vec<([u32; 4], [u64; 6])>)>,
    own: Option<([u64; 3], Vec<[u64; 2]>)>,
}

fn u32s(o: &mut Vec<u8>, xs: &[u32]) {
    xs.iter().for_each(|x| o.extend(x.to_le_bytes()));
}
fn u64s(o: &mut Vec<u8>, xs: &[u64]) {
    xs.iter().for_each(|x| o.extend(x.to_le_bytes()));
}
fn bytes(o: &mut Vec<u8>, b: &[u8]) {
    u32s(o, &[b.len() as u32]);
    o.extend_from_slice(b);
}

fn row(r: &Row) -> Vec<u8> {
    let mut o = vec![0];
    bytes(&mut o, r.name.as_bytes());
    u64s(&mut o, &r.nums);
    u32s(&mut o, &[r.seg_lid[0], r.seg_lid[1], r.logs.len() as u32]);
    for (lid, writer, nums, held) in &r.logs {
        u32s(&mut o, &[*lid]);
        bytes(&mut o, writer.as_bytes());
        u64s(&mut o, nums);
        u32s(&mut o, &[held.len() as u32]);
        for (a, b) in held {
            u32s(&mut o, &a[..2]);
            u64s(&mut o, &b[..3]);
            u32s(&mut o, &a[2..]);
            u64s(&mut o, &b[3..]);
        }
    }
    o.push(r.own.is_some() as u8);
    if let Some((nums, runs)) = &r.own {
        u64s(&mut o, nums);
        u32s(&mut o, &[runs.len() as u32]);
        runs.iter().for_each(|r| u64s(&mut o, r));
    }
    o
}

fn tenants_of(all: Vec<Say>, damage: &[(u16, u8)]) -> Vec<u8> {
    let mut t = edition::load(&[]).unwrap();
    for (_, c) in all.into_iter().filter_map(|s| body(One::Say(s))) {
        let _ = t.apply(&c, (1, 1)); // (one this build does not serve is refused)
    }
    let mut b = t.save();
    for (at, to) in damage {
        if let Some(x) = b.get_mut(*at as usize) {
            *x = *to;
        }
    }
    b
}

/// A snapshot of `parts` after its head, sealed.
fn file(at: [u64; 3], of: &[u8], parts: &[Vec<u8>]) -> Vec<u8> {
    let mut h = vec![];
    u32s(&mut h, &[1, 0]);
    u64s(&mut h, &at);
    u64s(&mut h, &[0]); // (the time of its last entry)
    u32s(&mut h, &[0; 4]);
    h.push(0);
    bytes(&mut h, b"[[],[],{},0,0,0,[]]");
    bytes(&mut h, of);
    let count = leader0_cell::share::Count::default();
    bytes(&mut h, &serde_json::to_vec(&count).unwrap());
    let mut f = seg::SNAP.to_vec();
    for p in std::iter::once(&h).chain(parts) {
        bytes(&mut f, p);
    }
    f.extend(u32::MAX.to_le_bytes());
    f.extend(xxhash_rust::xxh3::xxh3_64(&f).to_le_bytes());
    f
}

type In<'a> = (
    &'a [u8],
    [u64; 3],
    Vec<Row>,
    Vec<Vec<u8>>,
    Vec<Say>,
    Vec<(u16, u8)>,
);

fuzz_target!(|input: In| {
    let (raw, at, rows, parts, says, damage) = input;
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("snap");
    // (the target still seals as the product reads, or it checks nothing)
    static KNOWN: Once = Once::new();
    KNOWN.call_once(|| {
        let one = Row {
            name: "s".into(),
            nums: [0; 4],
            seg_lid: [0; 2],
            logs: vec![(0, "w".into(), [0; 10], vec![([0; 4], [0; 6])])],
            own: Some(([0; 3], vec![[0; 2]])),
        };
        std::fs::write(&p, file([0; 3], b"", &[row(&one)])).unwrap();
        assert_eq!(seg::load(&p).unwrap().1.streams.len(), 1);
    });
    let rows: Vec<_> = rows.iter().map(row).collect();
    let whole = damage.is_empty();
    let of = tenants_of(says, &damage);
    // (it reads what the product wrote)
    std::fs::write(&p, file([9, 1, 1], &of, &[])).unwrap();
    match seg::load(&p) {
        Ok((_, t)) if whole => assert_eq!(t.edition.save(), of),
        Err(e) if whole => panic!("{e:#}"),
        _ => {}
    }
    for b in [raw, &file(at, &of, &rows), &file(at, &of, &parts)] {
        std::fs::write(&p, b).unwrap();
        let _ = seg::oldest(&p);
        if let Ok((_, t)) = seg::load(&p) {
            for s in &t.streams {
                assert!(t.get(&s.name).is_some());
            }
        }
    }
});
