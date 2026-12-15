//! Any bytes a Kafka client sends the listener (leader0-kafka): a request's header, the
//! primitives of either encoding, SASL/PLAIN, a Produce's record set and a stored envelope, are
//! read or refused, never a panic, and never an allocation by a count the bytes do not carry.
//! A record set that reads is records that encode again to a batch that reads as the same
//! records, and an envelope that reads encodes again to the same record.
#![no_main]
use leader0_kafka::codec::{Rd, parse_request_header, parse_sasl_plain};
use leader0_kafka::{
    MAX_RECORDS_BYTES, decode_envelope, decode_record_batches, encode_envelope, encode_record_batch,
};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let (flex, data) = match data.split_first() {
        Some((b, rest)) => (b & 1 == 1, rest),
        None => (false, data),
    };
    let mut cur = data;
    if let Ok(h) = parse_request_header(&mut cur) {
        assert!(cur.len() + 10 <= data.len(), "{h:?}");
    }
    let _ = parse_sasl_plain(data);
    let mut r = Rd::new(data, flex);
    let _ = (r.nstring(), r.nbytes(), r.narray(8), r.tags(), r.uvarint(), r.i64());
    if let Ok(mut recs) = decode_record_batches(data)
        && !recs.is_empty()
    {
        // (as one batch from offset 0: the batches' own bases may be any i64 apart)
        for (i, r) in recs.iter_mut().enumerate() {
            r.offset = i as i64;
        }
        let again = encode_record_batch(0, &recs).unwrap();
        if again.len() <= MAX_RECORDS_BYTES {
            assert_eq!(decode_record_batches(&again).unwrap(), recs);
        }
    }
    if let Ok(rec) = decode_envelope(data) {
        assert_eq!(decode_envelope(&encode_envelope(&rec)).unwrap(), rec);
    }
});
