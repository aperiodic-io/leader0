//! Any events of any log, encoded in each batch format, sent in an append frame
//! and read back through the frame reader, parse to the same log and events; with any of them
//! dropped, to the same identity and the events kept.
#![no_main]
use arbitrary::Arbitrary;
use bytes::{Bytes, BytesMut};
use leader0_wire::proto::{Batch, BatchCodec, Frame, Kind, LogId, decode_append, encode_append};
use leader0_wire::rpc::read_frame;
use libfuzzer_sys::fuzz_target;
use std::task::{Context, Poll, Waker};

#[derive(Arbitrary, Debug)]
struct Input {
    format: u8,
    stream: String,
    writer: String,
    epoch: u64,
    first_seq: u64,
    events: Vec<(u64, Vec<u8>, Vec<u8>)>,
    copies: u8,
    req_id: u64,
    drop: Vec<bool>,
}

fn sent(f: Frame) -> Frame {
    let mut wire = BytesMut::new();
    f.encode_into(&mut wire);
    let (mut s, mut buf) = (&wire[..], BytesMut::new());
    let mut r = std::pin::pin!(read_frame(&mut s, &mut buf));
    let Poll::Ready(r) = r.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
        unreachable!("bytes in memory pended")
    };
    r.unwrap().unwrap()
}

fuzz_target!(|i: Input| {
    let log = LogId {
        stream: i.stream,
        writer: i.writer,
        epoch: i.epoch,
    };
    let v1 = i.format % 4 == 0;
    let ev: Vec<_> = i
        .events
        .iter()
        .map(|(t, k, p)| (*t, if v1 { &[][..] } else { &k[..] }, &p[..]))
        .collect();
    let made = match i.format % 4 {
        0 => Batch::encode(
            &log,
            i.first_seq,
            &ev.iter().map(|&(t, _, p)| (t, p)).collect::<Vec<_>>(),
        ),
        1 => Batch::encode_keyed(&log, i.first_seq, &ev),
        2 => Batch::encode_compressed(&log, i.first_seq, &ev),
        _ => Batch::encode_with(BatchCodec::Zstd, &log, i.first_seq, &ev),
    };
    let Ok(made) = made else { return };
    let f = sent(Frame::new(
        Kind::Append,
        i.req_id,
        encode_append(i.copies, &made),
    ));
    assert!(f.kind == Kind::Append && f.req_id == i.req_id);
    let (c, back) = decode_append(f.body).unwrap();
    assert_eq!(c, i.copies);
    assert_eq!(back, made);
    let p = Batch::parse(back).expect("an encoded batch parses");
    assert!(p.id.log == log && p.id.first_seq == i.first_seq && p.count as usize == ev.len());
    let want: Vec<_> = ev
        .iter()
        .enumerate()
        .map(|(n, &(t, k, pl))| {
            (
                i.first_seq + n as u64,
                t,
                k.to_vec(),
                Bytes::copy_from_slice(pl),
            )
        })
        .collect();
    assert_eq!(p.keyed().unwrap(), want);
    assert_eq!(p.kept(), ev.len() as u64);
    let mut drop = i.drop;
    drop.resize(ev.len(), false);
    let q = Batch::parse(p.without(&drop).unwrap()).expect("a batch with events dropped parses");
    assert!(q.id == p.id && q.ident() == p.ident() && q.count == p.count);
    let kept: Vec<_> = want
        .into_iter()
        .zip(&drop)
        .filter(|(_, d)| !**d)
        .map(|(e, _)| e)
        .collect();
    assert_eq!(q.kept(), kept.len() as u64);
    assert_eq!(q.keyed().unwrap(), kept);
});
