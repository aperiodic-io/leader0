//! An index off a disk: any file, and one with its checksums made right, so that the sizes and
//! places it names are reached.
#![no_main]
use leader0_cell::seg::Index;
use libfuzzer_sys::fuzz_target;

fn read(p: &std::path::Path, b: &[u8]) {
    std::fs::write(p, b).unwrap();
    if let Ok(i) = Index::open(p) {
        let _ = i.records("s");
        let _ = i.records("t");
    }
}

/// `b`, at least 72 bytes of it, with its checksums made right.
fn sealed(b: &[u8]) -> Vec<u8> {
    let mut s = b.to_vec();
    s[..8].copy_from_slice(b"L0CIDX03");
    // one stream, "s", its records whatever follows the head but for its entry
    if s.len() >= 104 {
        let n = (s.len() - 104) / 64;
        s.truncate(72 + n * 64 + 32);
        let d = 72 + n * 64;
        s[12..16].copy_from_slice(&1u32.to_le_bytes());
        s[32..40].copy_from_slice(&(n as u64).to_le_bytes());
        s[d..d + 16].copy_from_slice(&xxhash_rust::xxh3::xxh3_128(b"s").to_le_bytes());
        let at = |s: &[u8], i: usize| u32::from_le_bytes(s[i..i + 4].try_into().unwrap());
        let (start, count) = (at(&s, d + 16) as usize, at(&s, d + 20) as usize);
        if start.saturating_add(count) <= n {
            let recs = &s[72 + start * 64..72 + (start + count) * 64];
            let crc = crc32c::crc32c_append(crc32c::crc32c(&s[d..d + 28]), recs);
            s[d + 28..d + 32].copy_from_slice(&crc.to_le_bytes());
        }
    }
    let crc = crc32c::crc32c(&s[..64]);
    s[64..68].copy_from_slice(&crc.to_le_bytes());
    s
}

fuzz_target!(|b: &[u8]| {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("idx");
    // (the target still seals as the product reads, or it checks nothing)
    static KNOWN: std::sync::Once = std::sync::Once::new();
    KNOWN.call_once(|| {
        let mut one = [0; 168];
        one[8] = 1; // (segment 1)
        one[156] = 1; // (one record, at the entry after the one record there is room for)
        std::fs::write(&p, sealed(&one)).unwrap();
        let (recs, _) = Index::open(&p).unwrap().records("s").unwrap();
        assert_eq!(recs.len(), 1);
    });
    read(&p, b);
    if b.len() < 72 {
        return;
    }
    read(&p, &sealed(b));
});
