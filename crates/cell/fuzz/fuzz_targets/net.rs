//! A socket's bytes cut into frames: each one found is within them, and a frame made of any
//! body is found whole, never before.
#![no_main]
use leader0_cell::net::whole;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: (u16, Vec<u8>)| {
    let (most, b) = input;
    let mut rest = &b[..];
    while let Ok(Some(n)) = whole(rest, most as usize) {
        assert!((13..=rest.len()).contains(&n) && n - 4 <= most as usize);
        rest = &rest[n..];
    }
    let mut f = (b.len() as u32 + 9).to_le_bytes().to_vec();
    f.resize(13, 1);
    f.extend_from_slice(&b);
    assert_eq!(whole(&f, usize::MAX).unwrap(), Some(f.len()));
    assert_eq!(whole(&f[..f.len() - 1], usize::MAX).unwrap(), None);
});
