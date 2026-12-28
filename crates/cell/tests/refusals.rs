//! What a node refuses of a client, on the node's binary and over TCP: each with the words a client
//! is told, so that an SDK can tell them apart, and nothing stored.
#![allow(clippy::disallowed_methods)]
mod common;

use leader0_wire::proto::{
    Batch, Kind, LogId, OwnerCode, OwnerReq, OwnerResp, PEER_PROTOCOL, Subscribe, decode_owner,
    encode_owner,
};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

static PORT: std::sync::LazyLock<u16> = std::sync::LazyLock::new(|| common::ports(2));

struct Node {
    proc: Child,
    token: String,
}
impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.proc.kill();
        let _ = self.proc.wait();
    }
}

/// A cell of one node, which takes writes by itself.
fn node(dir: &Path, port: u16) -> Node {
    let bin = env!("CARGO_BIN_EXE_leader0-cell");
    let init = Command::new(bin)
        .args(["init", "--nodes", "1", "--segment-mb", "16", "--base-port"])
        .arg(port.to_string())
        .arg("--dir")
        .arg(dir)
        .output()
        .unwrap();
    assert!(init.status.success(), "{init:?}");
    let p = dir.join("node-0.json");
    let v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
    let proc = Command::new(bin)
        .args(["serve", "--config"])
        .arg(&p)
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let n = Node {
        proc,
        token: v["token"].as_str().unwrap().into(),
    };
    let up = Instant::now() + Duration::from_secs(20);
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(Instant::now() < up, "the node does not start");
        std::thread::sleep(Duration::from_millis(20));
    }
    n
}

struct Conn(TcpStream, u64);

impl Conn {
    fn new(n: &Node, port: u16) -> Conn {
        let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let hello =
            serde_json::json!({"token": n.token, "node_id": null, "protocol": PEER_PROTOCOL});
        let mut c = Conn(s.try_clone().unwrap(), 0);
        c.send(Kind::Hello, hello.to_string().as_bytes());
        assert_eq!(c.answer().0, Kind::Ack as u8);
        s.flush().unwrap();
        c
    }

    fn send(&mut self, kind: Kind, body: &[u8]) {
        self.1 += 1;
        let mut b = (body.len() as u32 + 9).to_le_bytes().to_vec();
        b.push(kind as u8);
        b.extend(self.1.to_le_bytes());
        b.extend(body);
        self.0.write_all(&b).unwrap();
    }

    fn answer(&mut self) -> (u8, Vec<u8>) {
        let mut h = [0; 13];
        self.0.read_exact(&mut h).unwrap();
        let mut b = vec![0; u32::from_le_bytes(h[..4].try_into().unwrap()) as usize - 9];
        self.0.read_exact(&mut b).unwrap();
        (h[4], b)
    }

    /// An owner's request, answered as an owner's.
    fn own(&mut self, r: &OwnerReq, tail: &[u8]) -> (OwnerResp, bytes::Bytes) {
        self.send(Kind::Owner, &encode_owner(r, tail));
        let (kind, b) = self.answer();
        assert_eq!(
            kind,
            Kind::Owner as u8,
            "{r:?}: {}",
            String::from_utf8_lossy(&b)
        );
        decode_owner(&b.into()).unwrap()
    }

    /// A request that is refused as a whole: the words.
    fn refused(&mut self, kind: Kind, body: &[u8]) -> String {
        self.send(kind, body);
        let (got, b) = self.answer();
        assert_eq!(got, Kind::Error as u8, "{}", String::from_utf8_lossy(&b));
        String::from_utf8(b).unwrap()
    }

    fn claim(&mut self, stream: &str, epoch: u64) -> OwnerResp {
        let stream = stream.into();
        self.own(&OwnerReq::Claim { stream, epoch }, &[]).0
    }

    fn append(&mut self, stream: &str, epoch: u64, expect: Option<u64>, tail: &[u8]) -> OwnerResp {
        let r = OwnerReq::Append {
            stream: stream.into(),
            epoch,
            expect,
            ckpt: false,
            told: false,
        };
        self.own(&r, tail).0
    }
}

/// A batch of one event of the owner's log of `epoch`.
fn batch(stream: &str, writer: &str, epoch: u64, first: u64) -> bytes::Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch,
    };
    Batch::encode(&log, first, &[(1, b"x")]).unwrap()
}

fn code(r: &OwnerResp) -> (OwnerCode, u64) {
    match r {
        OwnerResp::Refused { code, at, .. } => (*code, *at),
        r => panic!("not refused: {r:?}"),
    }
}

/// Why: a name that is empty, longer than a name may be or holds a NUL would be a key in the table
/// that no file name or metric can carry, and a `__` stream is the node's own.
#[test]
fn a_name_that_is_no_stream_s_name_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let n = node(dir.path(), *PORT);
    let mut c = Conn::new(&n, *PORT);
    let claim = |stream: &str| {
        let stream = stream.into();
        encode_owner(&OwnerReq::Claim { stream, epoch: 1 }, &[])
    };
    for bad in ["", "a\0b", &"n".repeat(256)] {
        let why = c.refused(Kind::Owner, &claim(bad));
        assert!(why.contains("a stream's name is 1 to 255 bytes"), "{why}");
        let s = Subscribe {
            stream: bad.into(),
            cursor: vec![],
        };
        let why = c.refused(Kind::Subscribe, &serde_json::to_vec(&s).unwrap());
        assert!(why.contains("a stream's name is 1 to 255 bytes"), "{why}");
    }
    // (the longest name is one)
    let longest = "n".repeat(255);
    assert!(matches!(c.claim(&longest, 1), OwnerResp::Claimed { .. }));
    let why = c.refused(Kind::Owner, &claim("__positions"));
    assert!(why.contains("a stream of the node's"), "{why}");
}

/// Why: each refusal tells an owner what to do next (claim again, stop, send again), and a batch
/// of the wrong log or number that was stored would be another stream's or a hole.
#[test]
fn an_owner_is_told_why_and_nothing_of_it_is_stored() {
    let dir = tempfile::tempdir().unwrap();
    let n = node(dir.path(), *PORT + 10);
    let mut c = Conn::new(&n, *PORT + 10);
    for epoch in [0, u64::MAX] {
        let r = OwnerReq::Claim {
            stream: "o".into(),
            epoch,
        };
        let why = c.refused(Kind::Owner, &encode_owner(&r, &[]));
        assert!(why.contains("no owner's epoch"), "{epoch}: {why}");
    }
    assert_eq!(
        c.claim("o", 5),
        OwnerResp::Claimed {
            epoch: 5,
            len: 0,
            ckpt: None
        }
    );
    // not the owner's log: another writer, another epoch, another stream, no batch
    for tail in [
        batch("o", "w", 5, 0),
        batch("o", "__owner", 4, 0),
        batch("p", "__owner", 5, 0),
        bytes::Bytes::from_static(b"not a batch"),
    ] {
        let r = c.append("o", 5, None, &tail);
        assert_eq!(code(&r).0, OwnerCode::Malformed, "{r:?}");
    }
    assert_eq!(
        c.append("o", 5, Some(0), &batch("o", "__owner", 5, 0)),
        OwnerResp::Stored { seq: 0 }
    );
    // not the next: the number it expects, and the number the batch is of
    for (expect, first) in [(Some(0), 1), (None, 3)] {
        let r = c.append("o", 5, expect, &batch("o", "__owner", 5, first));
        assert_eq!(code(&r), (OwnerCode::SeqMismatch, 1), "{r:?}");
    }
    // an older owner is fenced, to claim and to append
    assert_eq!(code(&c.claim("o", 3)), (OwnerCode::Fenced, 5));
    let r = c.append("o", 3, None, &batch("o", "__owner", 3, 1));
    assert_eq!(code(&r), (OwnerCode::Fenced, 5), "{r:?}");
    // a read of an epoch that holds nothing: older is fenced, newer is told to claim
    let read = |epoch| OwnerReq::Read {
        stream: "o".into(),
        epoch,
        from: 0,
        max_bytes: 1 << 20,
    };
    assert_eq!(code(&c.own(&read(4), &[]).0), (OwnerCode::Fenced, 5));
    assert_eq!(code(&c.own(&read(9), &[]).0).0, OwnerCode::Reclaim);
    let (r, events) = c.own(&read(5), &[]);
    assert_eq!(r, OwnerResp::Events);
    assert_eq!(Batch::parse(events).unwrap().count, 1);
    for (epoch, owns) in [(5, true), (6, false)] {
        let r = OwnerReq::Current {
            stream: "o".into(),
            epoch,
            told: false,
        };
        assert_eq!(c.own(&r, &[]).0, OwnerResp::Current { owns });
    }
}
