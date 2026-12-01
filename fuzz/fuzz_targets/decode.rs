//! Any bytes handed to a decoder that holds a real arena are decoded or refused: no panic, no
//! allocation the bytes only claim (libFuzzer's memory limit is the check).
#![no_main]
use libfuzzer_sys::fuzz_target;
use precog_client::extents::{Decoder, Encoder, Extents, header};

fuzz_target!(|data: &[u8]| {
    let Some((&split, data)) = data.split_first() else {
        return;
    };
    // the first part is a session the decoder has read; the rest is the event under test
    let (session, event) = data.split_at((split as usize).min(data.len()));
    let (mut enc, mut dec) = (Encoder::new(Extents::default()), Decoder::default());
    for (i, e) in session.chunks(61).enumerate() {
        let stored = enc.encode(i as u64, &[e, e, e].concat()).unwrap();
        dec.decode(header(&stored).unwrap().1).unwrap();
    }
    let held = dec.bytes();
    if let Ok((_, body)) = header(event) {
        let _ = dec.decode(body);
    }
    if let Ok(e) = dec.decode(event) {
        assert!(e.len() <= precog_client::MAX_EVENT_BYTES);
    }
    assert!(dec.bytes() <= held + 2 * (event.len() + precog_client::MAX_EVENT_BYTES));
});
