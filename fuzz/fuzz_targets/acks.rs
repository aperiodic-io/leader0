//! Any bytes an `Ack` frame carries: one ack for each batch, or refused. Acks read are encoded
//! back to the same acks, and say success exactly where `acks_succeed` does.
#![no_main]
use arbitrary::Arbitrary;
use leader0_wire::proto::{acks_succeed, decode_acks, encode_acks};
use libfuzzer_sys::fuzz_target;

#[derive(Arbitrary, Debug)]
struct Input {
    body: Vec<u8>,
    n: u8,
}

fuzz_target!(|i: Input| {
    let Ok(acks) = decode_acks(i.body.clone().into(), i.n as usize) else {
        return;
    };
    assert_eq!(decode_acks(encode_acks(&acks), acks.len()).unwrap(), acks);
    let ok: Vec<bool> = acks.iter().map(|a| a.is_success()).collect();
    assert_eq!(acks_succeed(&i.body).collect::<Vec<_>>(), ok);
});
