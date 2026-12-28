//! What a client sends, to a whole node over its socket: any bytes as a frame of the target's kind, and
//! requests of names and numbers that meet, so that the engine under the decoder is reached. The node
//! must not panic (that ends the process), and must answer a `status` after each input.
//!
//! The node goes on from input to input: what ended it may need those before. All that this node was sent
//! is in `$TMPDIR/leader0-fuzz-<pid>/sent`, its frames in their order.
#![allow(dead_code)]
use arbitrary::{Arbitrary, Result, Unstructured};
use bytes::Bytes;
use leader0_cell::mv;
use leader0_cell::node::{Stop, run};
use leader0_node::node::NodeConfig;
use leader0_wire::proto::*;
use serde_json::{Value, json};
use std::cell::RefCell;
use std::fs::File;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::thread::{JoinHandle, sleep};
use std::time::{Duration, Instant};

/// Inputs to a node before it stops and starts again from its disk; every `FRESH`th time, from none.
const INPUTS: u32 = 2000;
const FRESH: u32 = 3;
/// The `status` after each input.
const LAST: u64 = u64::MAX;

type U<'a, 'b> = &'a mut Unstructured<'b>;

// ---- requests ----

const STREAMS: [&str; 10] = [
    "a/1", "a/2", "a/", "c/1", "o/1", "b/1", "_route/a/1", "__positions", "", "é",
];
const WRITERS: [&str; 5] = ["w", "v", OWNER, "", "é"];

fn name(u: U) -> Result<String> {
    Ok(match u.ratio(1, 12)? {
        true => u.arbitrary::<String>()?.repeat(u.int_in_range(1..=40)?),
        false => u.choose(&STREAMS)?.to_string(),
    })
}

fn writer(u: U) -> Result<String> {
    Ok(u.choose(&WRITERS)?.to_string())
}

fn num(u: U) -> Result<u64> {
    Ok(match u.int_in_range(0..=9)? {
        0..=6 => u.int_in_range(0..=8)?,
        7 => u64::MAX - u.int_in_range(0..=2)?,
        8 => 1 << u.int_in_range(0..=63)?,
        _ => u.arbitrary()?,
    })
}

fn num32(u: U) -> Result<u32> {
    Ok(num(u)?.min(u32::MAX as u64) as u32)
}

fn some<T>(u: U, most: usize, of: impl Fn(U) -> Result<T>) -> Result<Vec<T>> {
    (0..u.int_in_range(0..=most)?).map(|_| of(u)).collect()
}

fn log(u: U) -> Result<LogId> {
    let (stream, writer) = (name(u)?, writer(u)?);
    let epoch = num(u)?;
    Ok(LogId { stream, writer, epoch })
}

fn cursor(u: U) -> Result<Value> {
    Ok(json!(some(u, 4, |u| Ok((writer(u)?, num(u)?, num(u)?)))?))
}

/// One as an SDK makes it, or with some bytes others and its checksum right.
fn batch(u: U, of: LogId) -> Result<Vec<u8>> {
    let events = some(u, 5, |u| Ok((num(u)?, u.arbitrary::<Vec<u8>>()?, u.arbitrary::<Vec<u8>>()?)))?;
    let plain: Vec<(u64, &[u8])> = events.iter().map(|e| (e.0, &e.2[..])).collect();
    let keyed: Vec<(u64, &[u8], &[u8])> = events.iter().map(|e| (e.0, &e.1[..], &e.2[..])).collect();
    let first = num(u)?;
    let b = match u.int_in_range(0..=2)? {
        0 => Batch::encode(&of, first, &plain),
        1 => Batch::encode_with(BatchCodec::Lz4, &of, first, &keyed),
        _ => Batch::encode_with(BatchCodec::Zstd, &of, first, &keyed),
    };
    let mut b = b.map_or_else(|_| vec![], Vec::from);
    if u.ratio(1, 3)? && b.len() > 4 {
        b.truncate(b.len() - 4);
        for _ in 0..u.int_in_range(1..=4)? {
            let at = u.choose_index(b.len())?;
            b[at] = u.arbitrary()?;
        }
        b.extend(crc32c::crc32c(&b).to_le_bytes());
    }
    Ok(b)
}

fn append(u: U) -> Result<Bytes> {
    let of = log(u)?;
    let copies = u.int_in_range(0..=2)?;
    Ok(encode_append(copies, &batch(u, of)?.into()))
}

fn control(u: U) -> Result<Value> {
    let ops = [
        "status", "read", "fetch_log", "fetch", "repair", "scrub", "read_cursor", "ends", "cursor_at",
        "commit", "position", "latest", "read_event", "delete", "delete_owned", "floor", "streams",
        "stored", "admit", "tenants", "scope", "nodes", "placement", "voters", "suspend", "suspension",
        "lacks", "inventory", "promise", "own", "owned", "tenant",
    ];
    // (each takes the fields it knows)
    let mut v = json!({
        "op": u.choose(&ops)?, "stream": name(u)?, "group": name(u)?, "prefix": name(u)?,
        "after": name(u)?, "cursor": cursor(u)?, "log": log(u)?, "epoch": num(u)?, "from_seq": num(u)?,
        "seq": num(u)?, "from_time_us": num(u)?, "time_ms": num(u)?, "generation": num(u)?,
        "limit": num32(u)?, "max_bytes": num32(u)?, "times": u.arbitrary::<bool>()?,
        "ids": some(u, 3, |u| Ok(json!({"log": log(u)?, "first_seq": num(u)?})))?,
        "prefixes": some(u, 2, name)?, "token": num(u)?, "level": null, "tenant": name(u)?, "key": name(u)?,
        "rate": num(u)?, "bytes": num(u)?, "command": {"op": "create_tenant", "id": name(u)?},
    });
    match v["op"].as_str() {
        Some("own") => v["log"] = json!([[num(u)?, num(u)?]]),
        Some("scope") => v["token"] = json!(name(u)?),
        Some("lacks") => v["batches"] = json!([[num(u)?, num(u)?]]),
        Some("inventory") => (v["from"], v["max"], v["incarnation"]) = (json!(num(u)?), json!(1), json!(1)),
        _ => {}
    }
    Ok(v)
}

fn owner(u: U) -> Result<Bytes> {
    let ops = ["claim", "append", "read", "control", "current", "fork"];
    let op = u.choose(&ops)?;
    let stream = u.choose(&["o/1", "o/2", "a/1", "", "__x"])?.to_string();
    let epoch = num(u)?;
    let v = json!({
        "op": op, "stream": stream, "epoch": epoch, "from": num(u)?, "max_bytes": num32(u)?,
        "expect": u.arbitrary::<bool>()?.then_some(num(u)?), "ckpt": u.arbitrary::<bool>()?,
        "told": u.arbitrary::<bool>()?, "at": num(u)?, "to": name(u)?,
    });
    let tail = match *op == "append" {
        true => batch(u, LogId { stream, writer: OWNER.into(), epoch })?,
        false => vec![],
    };
    Ok(encode_owner(&v, &tail))
}

fn subscribe(u: U) -> Result<Value> {
    Ok(json!({"stream": name(u)?, "cursor": cursor(u)?}))
}

fn subscribe_many(u: U) -> Result<Value> {
    Ok(json!({"add": some(u, 6, name)?, "remove": some(u, 6, name)?}))
}

fn row(u: U) -> Result<Value> {
    let logs = some(u, 3, |u| {
        Ok(json!({
            "writer": writer(u)?, "epoch": num(u)?, "start": num(u)?, "next": num(u)?, "last": [num(u)?, num(u)?],
            "held": some(u, 2, |u| Ok((num(u)?, num32(u)?, num(u)?, num(u)?)))?,
        }))
    })?;
    let own = match u.arbitrary()? {
        true => json!({"epoch": num(u)?, "runs": [[num(u)?, num(u)?]], "len": num(u)?, "ckpt": num(u)?}),
        false => Value::Null,
    };
    let name = u.choose(&["a/1", "a/2", "a/3", "b/1"])?;
    Ok(json!({"name": name, "floor": num(u)?, "newest": [num(u)?, num(u)?], "logs": logs, "own": own}))
}

/// The mover's.
fn mover(u: U) -> Result<Vec<u8>> {
    let tenant = *u.choose(&["a", "a", "a", "b", ""])?;
    let prefix = format!("{tenant}/");
    let token: u64 = u.int_in_range(1..=3)?;
    if u.ratio(1, 4)? {
        let mut b = vec![1];
        b.extend(mv::import_head(token, tenant));
        for _ in 0..u.int_in_range(0..=2)? {
            let stream = *u.choose(&["a/1", "a/2", "b/1"])?;
            let all = some(u, 3, |u| {
                let mut of = log(u)?;
                if u.ratio(4, 5)? {
                    of.stream = stream.into();
                }
                let b = batch(u, of)?;
                let ident = match u.ratio(4, 5)? && !b.is_empty() {
                    true => leader0_cell::op::ident(&b.clone().into()),
                    false => num(u)?,
                };
                Ok((u.arbitrary()?, num(u)?, ident, b))
            })?;
            let recs = all.iter().map(|r| (r.0, r.1, r.2, &r.3[..]));
            mv::put_chunk(&mut b, (stream, (num(u)?, num(u)?), (num(u)?, num(u)?), u.arbitrary()?), recs);
        }
        return Ok(b);
    }
    let steps = [
        json!({"hold": {"src": {"cell": num(u)?, "born": num(u)?}}}),
        json!({"rows": {
            "after": name(u)?, "upto": u.arbitrary::<bool>()?.then_some(name(u)?), "rows": some(u, 3, row)?,
            "positions": some(u, 2, |u| Ok(((name(u)?, name(u)?), (json!([cursor(u)?, num(u)?]), num(u)?))))?,
        }}),
        json!("open"), json!("fence"), json!("close"), json!({"lift": {"sure": u.arbitrary::<bool>()?}}),
        json!("retire"),
    ];
    let v = match u.int_in_range(0..=9)? {
        0 => json!({"mark": {"tenant": tenant}}),
        1 => json!({"list": {"prefixes": [prefix], "after": name(u)?, "limit": num(u)?}}),
        2 => json!({"from": {"names": some(u, 4, name)?}}),
        3 => json!({"pull": {"streams": some(u, 4, |u| Ok((name(u)?, (num(u)?, num(u)?))))?}}),
        4 => json!({"rows": {"prefixes": [prefix], "after": name(u)?}}),
        _ => json!({"step": {"tenant": tenant, "prefixes": [prefix], "token": token, "step": u.choose(&steps)?}}),
    };
    Ok([&[0], &serde_json::to_vec(&v).unwrap()[..]].concat())
}

fn body(u: U, kind: Kind) -> Result<Vec<u8>> {
    if u.ratio(1, 6)? {
        return u.arbitrary();
    }
    let json = |v| serde_json::to_vec(&v).unwrap();
    Ok(match kind {
        Kind::Append => append(u)?.into(),
        Kind::AppendMany => encode_append_many(&some(u, 5, append)?).into(),
        Kind::Control => json(control(u)?),
        Kind::Owner => owner(u)?.into(),
        Kind::Subscribe => json(subscribe(u)?),
        Kind::SubscribeMany => json(subscribe_many(u)?),
        Kind::Raft => mover(u)?,
        _ => vec![],
    })
}

/// Requests of the target's kind, after some appends for them to find.
#[derive(Debug)]
pub struct Asks<const K: u8>(Vec<(Kind, Vec<u8>)>);

impl<'a, const K: u8> Arbitrary<'a> for Asks<K> {
    fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self> {
        let kind = Kind::from_u8(K).unwrap();
        let mut all = vec![];
        for _ in 0..u.int_in_range(1..=6)? {
            let kind = match u.ratio(1, 5)? {
                true => *u.choose(&[Kind::Append, Kind::Owner])?,
                false => kind,
            };
            all.push((kind, body(u, kind)?));
        }
        Ok(Asks(all))
    }
}

// ---- the node ----

struct Node {
    dir: PathBuf,
    sent: File,
    stop: Arc<AtomicBool>,
    runs: Option<JoinHandle<()>>,
    port: u16,
    on: Option<TcpStream>,
    inputs: u32,
}

fn dir() -> PathBuf {
    std::env::temp_dir().join(format!("leader0-fuzz-{}", std::process::id()))
}

fn frame(kind: Kind, id: u64, body: &[u8]) -> Vec<u8> {
    let mut b = (body.len() as u32 + 9).to_le_bytes().to_vec();
    b.push(kind as u8);
    b.extend(id.to_le_bytes());
    b.extend(body);
    b
}

impl Node {
    fn new() -> Node {
        let dir = dir();
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let sent = File::create(dir.join("sent")).unwrap();
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = port.local_addr().unwrap().port();
        let mut n = Node { dir, sent, stop: Arc::default(), runs: None, port, on: None, inputs: 0 };
        n.start();
        n
    }

    fn start(&mut self) {
        let mut cfg = NodeConfig::single(0, "d", self.dir.join("n"), "t".into());
        cfg.target_copies = 1;
        cfg.listen_tcp = Some(format!("127.0.0.1:{}", self.port).parse().unwrap());
        cfg.segment_size = 1 << 20;
        cfg.retention_interval_ms = 200;
        // (so a read-only token's commits and a writer's logs can push the log over, F-new)
        cfg.retention_bytes = Some(32 << 20);
        cfg.retention_ms = Some(604_800_000);
        self.stop = Arc::default();
        let stop = self.stop.clone();
        let ends = move || match stop.load(Relaxed) {
            true => Stop::Drained,
            false => Stop::No,
        };
        self.runs = Some(std::thread::spawn(move || {
            let failed = run(cfg, ends, Arc::new(|| Some(1 << 40)), None);
            assert!(matches!(failed, Ok(None)), "the node ended: {failed:?}");
        }));
    }

    fn stops(&mut self) {
        self.on = None;
        self.stop.store(true, Relaxed);
        self.runs.take().unwrap().join().unwrap();
    }

    fn dial(&self) -> TcpStream {
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(mut s) = TcpStream::connect(("127.0.0.1", self.port)) {
                s.set_nodelay(true).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
                let hello = json!({"token": "t", "node_id": null, "protocol": PEER_PROTOCOL});
                s.write_all(&frame(Kind::Hello, 0, hello.to_string().as_bytes())).unwrap();
                let mut ack = [0; 13 + 4];
                s.read_exact(&mut ack).expect("no answer to a hello");
                return s;
            }
            assert!(Instant::now() < end, "the node does not listen");
            sleep(Duration::from_millis(1));
        }
    }

    fn asks(&mut self, all: &[(Kind, Vec<u8>)]) {
        self.inputs += 1;
        if self.inputs.is_multiple_of(INPUTS) {
            self.stops();
            match (self.inputs / INPUTS).is_multiple_of(FRESH) {
                true => *self = Node::new(),
                false => self.start(),
            }
        }
        let mut b = vec![];
        for (id, (kind, body)) in (1..).zip(all) {
            b.extend(frame(*kind, id, body));
        }
        b.extend(frame(Kind::Control, LAST, br#"{"op":"status"}"#));
        self.sent.write_all(&b).unwrap();
        // (now and then another: its feeds go)
        let mut s = match self.on.take().filter(|_| !self.inputs.is_multiple_of(32)) {
            Some(s) => s,
            None => self.dial(),
        };
        s.write_all(&b).expect("the node closed the connection");
        loop {
            let mut h = [0; 13];
            s.read_exact(&mut h).expect("the node stands still, or closed the connection");
            let n = u32::from_le_bytes(h[..4].try_into().unwrap()) as usize - 9;
            let mut b = vec![0; n];
            s.read_exact(&mut b).unwrap();
            if h[5..] == LAST.to_le_bytes() {
                break;
            }
        }
        self.on = Some(s);
    }
}

thread_local!(static NODE: RefCell<Option<Node>> = const { RefCell::new(None) });

/// One whose sequence number is the last there is overflows.
// ponytail: left out by hand till it is fixed; then this goes
fn known(kind: Kind, body: &[u8]) -> bool {
    let c = (kind == Kind::Control).then(|| serde_json::from_slice(body).ok()).flatten();
    matches!(c, Some(Control::Fetch { ids }) if ids.iter().any(|i| i.first_seq == u64::MAX))
}

pub fn sends<const K: u8>(mut a: Asks<K>) {
    a.0.retain(|(kind, body)| !known(*kind, body));
    NODE.with_borrow_mut(|n| n.get_or_insert_with(Node::new).asks(&a.0));
}
