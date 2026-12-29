//! A peer's message and a change of members: any bytes, as they are and with the checksum made
//! right, are refused or read as a message that reads back the same.
#![no_main]
use bytes::Bytes;
use leader0_cell::peer::{Peer, change};
use libfuzzer_sys::fuzz_target;

fn read(b: Vec<u8>) {
    if let Ok(p) = Peer::decode(&b.into()) {
        let again: Bytes = p.encode().concat().into();
        assert_eq!(Peer::decode(&again).unwrap(), p);
    }
}

fuzz_target!(|b: &[u8]| {
    let _ = change(b);
    read(b.to_vec());
    let mut s = b.to_vec();
    match s.first() {
        Some(1 | 2) if s.len() >= 5 => {
            let crc = crc32c::crc32c(&s[5..]);
            s[1..5].copy_from_slice(&crc.to_le_bytes());
        }
        Some(4) if s.len() >= 26 => {
            let len = (s.len() - 26) as u32;
            s[18..22].copy_from_slice(&len.to_le_bytes());
            let crc = crc32c::crc32c_append(crc32c::crc32c(&s[..22]), &s[26..]);
            s[22..26].copy_from_slice(&crc.to_le_bytes());
        }
        // what a peer wants: JSON, then its checksum
        Some(3) if s.len() >= 5 => {
            let at = s.len() - 4;
            let crc = crc32c::crc32c(&s[..at]);
            s[at..].copy_from_slice(&crc.to_le_bytes());
        }
        // what a peer keeps: the streams' names, a count, the parts' lengths, the checksum, the
        // parts
        Some(5) if s.len() >= 13 => {
            let word = |at: usize| {
                let w = s.get(at..at.checked_add(4)?)?;
                Some(u32::from_le_bytes(w.try_into().unwrap()) as usize)
            };
            let at = word(9).and_then(|names| {
                let n = 13usize.checked_add(names)?;
                word(n)?.checked_mul(8)?.checked_add(n + 4)
            });
            let Some(at) = at.filter(|&at| s.len() >= at + 4) else {
                return;
            };
            let crc = crc32c::crc32c_append(crc32c::crc32c(&s[..at]), &s[at + 4..]);
            s[at..at + 4].copy_from_slice(&crc.to_le_bytes());
        }
        _ => return,
    }
    read(s);
});
