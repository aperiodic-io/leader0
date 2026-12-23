//! Any bytes an `Ack` frame carries: each layout's acks, one for each batch, or refused. Acks read
//! are the ones a connection of this peer protocol is passed, byte for byte where they name nodes by
//! id, and one before it reads the same of them, but the ids a mask holds no bit for.
#![no_main]
use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use leader0_node::proto::{Frame, HOLDERS_PROTOCOL, Kind, acks_for, acks_succeed, decode_acks, encode_acks};

#[derive(Arbitrary, Debug)]
struct Input {
    body: Vec<u8>,
    n: u8,
}

fuzz_target!(|i: Input| {
    let f = || Frame::new(Kind::Ack, 1, i.body.clone().into());
    assert_eq!(acks_for(f(), HOLDERS_PROTOCOL).body, i.body);
    let old = acks_for(f(), HOLDERS_PROTOCOL - 1).body;
    let Ok(acks) = decode_acks(i.body.clone().into(), i.n as usize) else {
        return;
    };
    assert_eq!(decode_acks(encode_acks(&acks), acks.len()).unwrap(), acks);
    let ok: Vec<bool> = acks.iter().map(|a| a.is_success()).collect();
    assert_eq!(acks_succeed(&i.body).collect::<Vec<_>>(), ok);
    let mut masked = acks;
    for a in &mut masked {
        a.nodes.retain(|&id| id < 32);
    }
    assert_eq!(decode_acks(old, masked.len()).unwrap(), masked);
});
