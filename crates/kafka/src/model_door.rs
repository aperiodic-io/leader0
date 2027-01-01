//! The listener against a real node process: Kafka frames over TCP, as a client sends
//! them, at every version the listener serves, and the answers checked against what the
//! requests before them did (a reference by construction: the records produced, the offsets
//! committed, the topics made). The admission here is `Scoped`, a test's, so that the
//! refusals an edition's admission gives (read-only, write-only, a quota, a rate, a revoked
//! token) are reached as well as `Operator`'s grants.
use super::*;
use crate::admit::Operator;
use crate::commit::Stored;
use leader0_client::owned::Owner;
use leader0_testkit::Node;
use std::sync::atomic::AtomicBool;
use tokio::net::TcpStream;

// ---------------------------------------------------------------------------
// A node, a listener, and a client that speaks raw frames

async fn node() -> Node {
    node_with(8 << 20).await
}

/// A node with `segment_size` bytes of segments. The cell refuses a stream with no age limit
/// (`retention_ms`), caps a batch at about half a segment (`Core::batch_most`), and refuses the
/// mesh's and its not-built settings by name (`memory_reserve_bytes`). `node`'s 8 MiB hold the
/// 3 MiB records these tests send; a node of smaller segments refuses an oversized batch.
async fn node_with(segment_size: usize) -> Node {
    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_env_filter("warn")
        .try_init();
    leader0_testkit::node()
        .without("memory_reserve_bytes")
        .set("segment_size", segment_size)
        .set("retention_ms", 86_400_000u64)
        .start()
        .await
}

fn config(at: SocketAddr) -> Config {
    serde_json::from_value(serde_json::json!({
        "listen": "127.0.0.1:0",
        "listen_metrics": "127.0.0.1:0",
        "nodes": [format!("tcp://{at}")],
        "node_token": "tok",
        "token": "tenant",
        "prefix": "acme/",
    }))
    .unwrap()
}

/// A test's admission: the token "tenant" (or "reader", "writer") for "acme/", "other" for
/// "bolt/"; what it refuses an append, and whether "tenant" was revoked.
#[derive(Default)]
struct Scoped {
    refuse: parking_lot::Mutex<Option<Refused>>,
    revoked: AtomicBool,
    used: AtomicU64,
    /// What each `Admission::seek` charged: 0 before a timestamp lookup's scan, what it read
    /// after.
    seeks: parking_lot::Mutex<Vec<u64>>,
    /// Holds each `admit` until a permit is given, if set: an admission that waits its turn.
    gate: parking_lot::Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    /// Each `admit` asked: its stream and bytes.
    asked: parking_lot::Mutex<Vec<(String, u64)>>,
}

impl Admission for Arc<Scoped> {
    type Tenant = ();

    async fn sign_in(&self, token: &str) -> Option<Grant<()>> {
        let (prefix, read, write) = match token {
            "tenant" if !self.revoked.load(Ordering::Relaxed) => ("acme/", true, true),
            "reader" => ("acme/", true, false),
            "writer" => ("acme/", false, true),
            "other" => ("bolt/", true, true),
            "neither" => ("acme/", false, false),
            _ => return None,
        };
        let prefix = prefix.to_string();
        Some(Grant {
            prefix,
            read,
            write,
            tenant: (),
        })
    }

    async fn recheck(&self, token: &str) -> Option<Grant<()>> {
        self.sign_in(token).await
    }

    async fn admit(&self, _: &(), stream: &str, bytes: u64) -> Result<(), Refused> {
        self.asked.lock().push((stream.to_string(), bytes));
        let gate = self.gate.lock().clone();
        if let Some(g) = gate {
            g.acquire().await.unwrap().forget();
        }
        self.refuse.lock().clone().map_or(Ok(()), Err)
    }

    fn used(&self, _: &(), _: Use, n: u64) {
        self.used.fetch_add(n, Ordering::Relaxed);
    }

    async fn seek(&self, _: &(), bytes: u64) -> Result<(), Refused> {
        self.seeks.lock().push(bytes);
        self.refuse.lock().clone().map_or(Ok(()), Err)
    }
}

async fn door(
    at: SocketAddr,
    f: impl FnOnce(&mut Config),
) -> (Arc<Door<Arc<Scoped>>>, Bound, Arc<Scoped>) {
    let mut cfg = config(at);
    f(&mut cfg);
    let admit = Arc::new(Scoped::default());
    let d = Door::open(cfg, Arc::clone(&admit)).unwrap();
    let bound = d.spawn().await.unwrap();
    (d, bound, admit)
}

/// A client connection: raw frames, each request's header of the version's encoding.
struct Conn<S> {
    s: S,
    corr: i32,
}

type Plain = Conn<TcpStream>;

impl Conn<TcpStream> {
    async fn connect(at: SocketAddr) -> Plain {
        Conn {
            s: TcpStream::connect(at).await.unwrap(),
            corr: 0,
        }
    }

    /// A connection signed in with `token` over SASL/PLAIN (handshake v1, authenticate v0).
    async fn signed_in(at: SocketAddr, token: &str) -> Plain {
        let mut c = Conn::connect(at).await;
        assert_eq!(c.sign_in(token, 0).await, 0);
        c
    }
}

/// A request body of `(key, v)`'s encoding.
fn body(key: i16, v: i16) -> Wr {
    let flex = served(key, v).unwrap_or(false);
    Wr::new(flex)
}

impl<S: AsyncRead + AsyncWrite + Unpin> Conn<S> {
    async fn send(&mut self, key: i16, v: i16, b: &Wr) {
        self.corr += 1;
        let mut h = Wr::new(false);
        h.i16(key);
        h.i16(v);
        h.i32(self.corr);
        h.nstring(Some("model"));
        if b.flex || (key == INIT_PRODUCER_ID && v >= INIT_PRODUCER_ID_FLEX) {
            h.b.put_u8(0); // (the header's tagged fields: none)
        }
        h.b.put_slice(&b.b);
        self.s.write_i32(h.b.len() as i32).await.unwrap();
        self.s.write_all(&h.b).await.unwrap();
    }

    /// The answer to `(key, v)` with body `b`: its body, past the correlation id (checked) and
    /// a flexible header's tags.
    async fn call(&mut self, key: i16, v: i16, b: &Wr) -> Vec<u8> {
        self.send(key, v, b).await;
        self.answer(flexible_response_header(key, b.flex)).await
    }

    async fn answer(&mut self, flex: bool) -> Vec<u8> {
        let len = self.s.read_i32().await.unwrap();
        let mut resp = vec![0u8; len as usize];
        self.s.read_exact(&mut resp).await.unwrap();
        assert_eq!(i32::from_be_bytes(resp[..4].try_into().unwrap()), self.corr);
        resp.split_off(if flex { 5 } else { 4 })
    }

    /// Whether the listener closed the connection within `d`.
    async fn closed_within(&mut self, d: Duration) -> bool {
        let mut one = [0u8; 1];
        let read = self.s.read(&mut one);
        matches!(tokio::time::timeout(d, read).await, Ok(Ok(0) | Err(_)))
    }

    /// Whether the listener closed the connection (within 5 s), with no answer.
    async fn closed(&mut self) -> bool {
        let mut one = [0u8; 1];
        let read = self.s.read(&mut one);
        matches!(
            tokio::time::timeout(Duration::from_secs(5), read).await,
            Ok(Ok(0) | Err(_))
        )
    }

    /// Handshake v1 for PLAIN, then authenticate `token` at version `v`: its error code.
    async fn sign_in(&mut self, token: &str, v: i16) -> i16 {
        let mut b = body(SASL_HANDSHAKE, 1);
        b.string("PLAIN");
        let a = self.call(SASL_HANDSHAKE, 1, &b).await;
        assert_eq!(Rd::new(&a, false).i16().unwrap(), 0);
        let mut b = body(SASL_AUTHENTICATE, v);
        b.nbytes(Some(format!("\0user\0{token}").as_bytes()));
        b.tags();
        let a = self.call(SASL_AUTHENTICATE, v, &b).await;
        let mut r = Rd::new(&a, b.flex);
        let code = r.i16().unwrap();
        // a message on a refusal alone, no auth bytes, and from v1 no session lifetime
        assert_eq!(r.nstring().unwrap().is_some(), code != 0);
        assert_eq!(r.nbytes().unwrap(), Some(&[][..]));
        if v >= 1 {
            assert_eq!(r.i64().unwrap(), 0);
        }
        r.tags().unwrap();
        assert!(r.buf.is_empty(), "v{v}: the whole answer read");
        code
    }
}

// ---------------------------------------------------------------------------
// Request builders and answer readers

fn create(
    v: i16,
    name: &str,
    parts: i32,
    replicas: i16,
    assign: bool,
    config: bool,
    validate: bool,
) -> Wr {
    let mut b = body(CREATE_TOPICS, v);
    b.array(1);
    b.string(name);
    b.i32(parts);
    b.i16(replicas);
    b.array(usize::from(assign));
    if assign {
        b.i32(0);
        b.array(1);
        b.i32(0);
        b.tags();
    }
    b.array(usize::from(config));
    if config {
        b.string("min.insync.replicas");
        b.nstring(Some("3"));
        b.tags();
    }
    b.tags();
    b.i32(5000);
    if v >= 1 {
        b.bool(validate);
    }
    b.tags();
    b
}

/// CreateTopics' one topic's code (the rest of the answer checked against it).
async fn create_code<S: AsyncRead + AsyncWrite + Unpin>(c: &mut Conn<S>, v: i16, b: &Wr) -> i16 {
    let a = c.call(CREATE_TOPICS, v, b).await;
    let mut r = Rd::new(&a, b.flex);
    if v >= 2 {
        r.i32().unwrap();
    }
    assert_eq!(r.array(1).unwrap(), 1);
    r.string().unwrap();
    let code = r.i16().unwrap();
    if v >= 1 {
        assert_eq!(r.nstring().unwrap().is_some(), code != 0, "a message");
    }
    if v >= 5 {
        let (parts, replicas, configs) = (r.i32().unwrap(), r.i16().unwrap(), r.narray(0));
        match code {
            0 => assert!(parts >= 1 && replicas == 1 && configs.unwrap() == Some(0)),
            _ => assert!(parts == -1 && replicas == -1 && configs.unwrap().is_none()),
        }
    }
    r.tags().unwrap();
    r.tags().unwrap();
    assert!(r.buf.is_empty(), "v{v}: the whole answer read");
    code
}

fn records(n: usize, from: i64) -> Vec<KafkaRecord> {
    (0..n)
        .map(|i| KafkaRecord {
            offset: from + i as i64,
            timestamp_ms: 1_700_000_000_000 + from + i as i64,
            key: Some(Bytes::from(format!("k{i}"))),
            value: Some(Bytes::from(vec![i as u8; 40])),
            headers: vec![("h".into(), Some(Bytes::from_static(b"v")))],
        })
        .collect()
}

/// A batch with an idempotent producer's identity, sealed again.
fn idempotent(recs: &[KafkaRecord], pid: i64, epoch: i16, seq: i32) -> Vec<u8> {
    let mut raw = encode_record_batch(0, recs).unwrap().to_vec();
    raw[43..51].copy_from_slice(&pid.to_be_bytes());
    raw[51..53].copy_from_slice(&epoch.to_be_bytes());
    raw[53..57].copy_from_slice(&seq.to_be_bytes());
    let crc = crc32c::crc32c(&raw[21..]);
    raw[17..21].copy_from_slice(&crc.to_be_bytes());
    raw
}

fn produce_body(
    v: i16,
    txn: Option<&str>,
    acks: i16,
    topic: &str,
    parts: &[(i32, Option<&[u8]>)],
) -> Wr {
    let mut b = body(PRODUCE, v);
    b.nstring(txn);
    b.i16(acks);
    b.i32(5000);
    b.array(1);
    b.string(topic);
    b.array(parts.len());
    for (p, recs) in parts {
        b.i32(*p);
        b.nbytes(*recs);
        b.tags();
    }
    b.tags();
    b.tags();
    b
}

/// Produce's partitions' (code, base offset).
async fn produce<S: AsyncRead + AsyncWrite + Unpin>(
    c: &mut Conn<S>,
    v: i16,
    b: &Wr,
) -> Vec<(i16, i64)> {
    let a = c.call(PRODUCE, v, b).await;
    let mut r = Rd::new(&a, b.flex);
    assert_eq!(r.array(1).unwrap(), 1);
    r.string().unwrap();
    let mut out = vec![];
    for _ in 0..r.array(1).unwrap() {
        r.i32().unwrap();
        let code = r.i16().unwrap();
        let base = r.i64().unwrap();
        assert_eq!(r.i64().unwrap(), -1, "log append time: CreateTime");
        if v >= 5 {
            assert_eq!(r.i64().unwrap(), 0, "log start offset");
        }
        if v >= 8 {
            r.array(0).unwrap();
            r.nstring().unwrap();
        }
        r.tags().unwrap();
        out.push((code, base));
    }
    r.tags().unwrap();
    if v >= 1 {
        r.i32().unwrap();
    }
    r.tags().unwrap();
    assert!(r.buf.is_empty(), "v{v}: the whole answer read");
    out
}

async fn produce_one<S: AsyncRead + AsyncWrite + Unpin>(
    c: &mut Conn<S>,
    topic: &str,
    p: i32,
    raw: &[u8],
) -> (i16, i64) {
    let b = produce_body(3, None, -1, topic, &[(p, Some(raw))]);
    produce(c, 3, &b).await[0]
}

fn fetch_body(v: i16, wait_ms: i32, min: i32, max: i32, topic: &str, parts: &[(i32, i64)]) -> Wr {
    fetch_body_of(v, wait_ms, min, max, 1 << 20, topic, parts)
}

/// `fetch_body`, with the partitions' own `max_bytes`.
fn fetch_body_of(
    v: i16,
    wait_ms: i32,
    min: i32,
    max: i32,
    part_max: i32,
    topic: &str,
    parts: &[(i32, i64)],
) -> Wr {
    let mut b = body(FETCH, v);
    b.i32(-1);
    b.i32(wait_ms);
    b.i32(min);
    if v >= 3 {
        b.i32(max);
    }
    if v >= 4 {
        b.b.put_i8(0);
    }
    if v >= 7 {
        b.i32(0);
        b.i32(-1);
    }
    b.array(1);
    b.string(topic);
    b.array(parts.len());
    for (p, offset) in parts {
        b.i32(*p);
        if v >= 9 {
            b.i32(-1);
        }
        b.i64(*offset);
        if v >= 12 {
            b.i32(-1);
        }
        if v >= 5 {
            b.i64(-1);
        }
        b.i32(part_max);
        b.tags();
    }
    b.tags();
    if v >= 7 {
        b.array(0);
    }
    if v >= 11 {
        b.string("");
    }
    b.tags();
    b
}

/// Fetch's partitions' (code, high watermark, records).
async fn fetch<S: AsyncRead + AsyncWrite + Unpin>(
    c: &mut Conn<S>,
    v: i16,
    b: &Wr,
) -> Vec<(i16, i64, Vec<KafkaRecord>)> {
    let raw = fetch_raw(c, v, b).await;
    raw.into_iter()
        .map(|(code, hwm, recs)| {
            let recs = match recs.is_empty() {
                true => vec![],
                false => decode_record_batches(&recs).unwrap(),
            };
            (code, hwm, recs)
        })
        .collect()
}

/// `fetch`, with each partition's record set as it came (a read's answer may be past what a
/// Produce takes, `MAX_RECORDS_BYTES`, which `decode_record_batches` holds to).
async fn fetch_raw<S: AsyncRead + AsyncWrite + Unpin>(
    c: &mut Conn<S>,
    v: i16,
    b: &Wr,
) -> Vec<(i16, i64, Vec<u8>)> {
    let a = c.call(FETCH, v, b).await;
    let mut r = Rd::new(&a, b.flex);
    if v >= 1 {
        r.i32().unwrap();
    }
    if v >= 7 {
        assert_eq!(r.i16().unwrap(), 0);
        r.i32().unwrap();
    }
    assert_eq!(r.array(1).unwrap(), 1);
    r.string().unwrap();
    let mut out = vec![];
    for _ in 0..r.array(1).unwrap() {
        r.i32().unwrap();
        let code = r.i16().unwrap();
        let hwm = r.i64().unwrap();
        if v >= 4 {
            assert_eq!(r.i64().unwrap(), hwm);
        }
        if v >= 5 {
            r.i64().unwrap();
        }
        if v >= 4 {
            assert_eq!(r.narray(1).unwrap(), Some(0));
        }
        if v >= 11 {
            assert_eq!(r.i32().unwrap(), -1, "no preferred read replica");
        }
        let recs = r.nbytes().unwrap().unwrap();
        r.tags().unwrap();
        out.push((code, hwm, recs.to_vec()));
    }
    r.tags().unwrap();
    r.tags().unwrap();
    assert!(r.buf.is_empty(), "v{v}: the whole answer read");
    out
}

fn list_body(v: i16, topic: &str, p: i32, ts: i64) -> Wr {
    let mut b = body(LIST_OFFSETS, v);
    b.i32(-1);
    if v >= 2 {
        b.b.put_i8(0);
    }
    b.array(1);
    b.string(topic);
    b.array(1);
    b.i32(p);
    if v >= 4 {
        b.i32(-1);
    }
    b.i64(ts);
    b.tags();
    b.tags();
    b.tags();
    b
}

/// ListOffsets' one partition: (code, timestamp, offset).
async fn list<S: AsyncRead + AsyncWrite + Unpin>(
    c: &mut Conn<S>,
    v: i16,
    topic: &str,
    p: i32,
    ts: i64,
) -> (i16, i64, i64) {
    let b = list_body(v, topic, p, ts);
    let a = c.call(LIST_OFFSETS, v, &b).await;
    let mut r = Rd::new(&a, b.flex);
    if v >= 2 {
        r.i32().unwrap();
    }
    assert_eq!(r.array(1).unwrap(), 1);
    r.string().unwrap();
    assert_eq!(r.array(1).unwrap(), 1);
    assert_eq!(r.i32().unwrap(), p);
    let got = (r.i16().unwrap(), r.i64().unwrap(), r.i64().unwrap());
    if v >= 4 {
        assert_eq!(r.i32().unwrap(), 0, "leader epoch");
    }
    r.tags().unwrap();
    r.tags().unwrap();
    r.tags().unwrap();
    assert!(r.buf.is_empty(), "v{v}: the whole answer read");
    got
}

fn commit_body(
    v: i16,
    group: &str,
    generation: i32,
    member: &str,
    topic: &str,
    p: i32,
    offset: i64,
) -> Wr {
    let mut b = body(OFFSET_COMMIT, v);
    b.string(group);
    b.i32(generation);
    b.string(member);
    if v >= 7 {
        b.nstring(None);
    }
    if (2..=4).contains(&v) {
        b.i64(-1);
    }
    b.array(1);
    b.string(topic);
    b.array(1);
    b.i32(p);
    b.i64(offset);
    if v >= 6 {
        b.i32(4);
    }
    b.nstring(Some("meta"));
    b
}

/// OffsetCommit's one partition's code.
async fn commit<S: AsyncRead + AsyncWrite + Unpin>(c: &mut Conn<S>, v: i16, b: &Wr) -> i16 {
    let a = c.call(OFFSET_COMMIT, v, b).await;
    let mut r = Rd::new(&a, false);
    if v >= 3 {
        r.i32().unwrap();
    }
    assert_eq!(r.array(1).unwrap(), 1);
    r.string().unwrap();
    assert_eq!(r.array(1).unwrap(), 1);
    r.i32().unwrap();
    r.i16().unwrap()
}

/// OffsetFetch of `group` (every partition it committed if `topic` is None): each
/// (topic, partition, offset, leader epoch, metadata, code), and the top-level code.
async fn offsets<S: AsyncRead + AsyncWrite + Unpin>(
    c: &mut Conn<S>,
    v: i16,
    group: &str,
    topic: Option<(&str, i32)>,
) -> (Vec<(String, i32, i64, i32, Option<String>, i16)>, i16) {
    let mut b = body(OFFSET_FETCH, v);
    b.string(group);
    match topic {
        None => b.narray(None),
        Some((t, p)) => {
            b.array(1);
            b.string(t);
            b.array(1);
            b.i32(p);
        }
    }
    let a = c.call(OFFSET_FETCH, v, &b).await;
    let mut r = Rd::new(&a, false);
    if v >= 3 {
        r.i32().unwrap();
    }
    let mut out = vec![];
    for _ in 0..r.array(1).unwrap() {
        let t = r.string().unwrap();
        for _ in 0..r.array(1).unwrap() {
            let p = r.i32().unwrap();
            let off = r.i64().unwrap();
            let epoch = if v >= 5 { r.i32().unwrap() } else { -1 };
            out.push((
                t.clone(),
                p,
                off,
                epoch,
                r.nstring().unwrap(),
                r.i16().unwrap(),
            ));
        }
    }
    let top = if v >= 2 { r.i16().unwrap() } else { 0 };
    (out, top)
}

async fn init_pid<S: AsyncRead + AsyncWrite + Unpin>(
    c: &mut Conn<S>,
    v: i16,
    txn: Option<&str>,
) -> (i16, i64, i16) {
    let mut b = Wr::new(v >= INIT_PRODUCER_ID_FLEX);
    b.nstring(txn);
    b.i32(60_000);
    b.tags();
    let a = c.call(INIT_PRODUCER_ID, v, &b).await;
    let mut r = Rd::new(&a, b.flex);
    r.i32().unwrap();
    let got = (r.i16().unwrap(), r.i64().unwrap(), r.i16().unwrap());
    r.tags().unwrap();
    assert!(r.buf.is_empty(), "v{v}: the whole answer read");
    got
}

// ---------------------------------------------------------------------------
// The scenarios

/// Why: before it signs in a client is served ApiVersions and SASL alone, and every other
/// request, a header that does not parse, a version not served, a length over the limit and a
/// wrong token close its connection; each is counted where an operator reads it.
#[tokio::test]
async fn sign_in_and_what_closes_a_connection() {
    let n = node().await;
    let (d, at, admit) = door(n.addr(), |c| c.body_timeout_ms = 300).await;
    let at_k = at.kafka;
    // ApiVersions at v0 and v3 (flexible, its header still v0), and past what is known
    for v in [0, 3, 9] {
        let mut c = Plain::connect(at_k).await;
        let b = Wr::new(v == 3);
        let a = c.call(API_VERSIONS, v, &b).await;
        let mut r = Rd::new(&a, v == 3);
        assert_eq!(
            r.i16().unwrap(),
            if v == 9 { UNSUPPORTED_VERSION } else { 0 }
        );
        assert_eq!(r.array(4).unwrap(), APIS.len());
        for _ in 0..APIS.len() {
            let _ = (r.i16().unwrap(), r.i16().unwrap(), r.i16().unwrap());
            r.tags().unwrap();
        }
        // (a version past what is known is answered at v0: no throttle time)
        if (1..9).contains(&v) {
            assert_eq!(r.i32().unwrap(), 0, "throttle time");
        }
        r.tags().unwrap();
        assert!(r.buf.is_empty(), "v{v}: the whole answer read");
    }
    // anything else before signing in
    let mut c = Plain::connect(at_k).await;
    c.send(METADATA, 1, &{
        let mut b = body(METADATA, 1);
        b.narray(None);
        b
    })
    .await;
    assert!(c.closed().await, "unauthenticated");
    // a mechanism other than PLAIN, then authenticate with no handshake
    let mut c = Plain::connect(at_k).await;
    let mut b = body(SASL_HANDSHAKE, 1);
    b.string("SCRAM-SHA-256");
    let a = c.call(SASL_HANDSHAKE, 1, &b).await;
    assert_eq!(
        Rd::new(&a, false).i16().unwrap(),
        UNSUPPORTED_SASL_MECHANISM
    );
    let mut b = body(SASL_AUTHENTICATE, 1);
    b.nbytes(Some(b"\0u\0tenant"));
    let a = c.call(SASL_AUTHENTICATE, 1, &b).await;
    assert_eq!(Rd::new(&a, false).i16().unwrap(), ILLEGAL_SASL_STATE);
    assert!(c.closed().await);
    // a wrong token (v2: flexible), answered after the failure's delay; a right one at once
    let mut c = Plain::connect(at_k).await;
    let start = crate::clock::now();
    assert_eq!(c.sign_in("wrong", 2).await, SASL_AUTHENTICATION_FAILED);
    assert!(
        (crate::clock::now() - start) >= AUTH_FAILURE_DELAY,
        "{:?}",
        (crate::clock::now() - start)
    );
    assert!(c.closed().await);
    let mut c = Plain::connect(at_k).await;
    let start = crate::clock::now();
    assert_eq!(c.sign_in("tenant", 1).await, 0);
    assert!(
        (crate::clock::now() - start) < AUTH_FAILURE_DELAY,
        "{:?}",
        (crate::clock::now() - start)
    );
    drop(c);
    // signed in: a second handshake is out of order
    let mut c = Plain::signed_in(at_k, "tenant").await;
    let mut b = body(SASL_HANDSHAKE, 1);
    b.string("PLAIN");
    let a = c.call(SASL_HANDSHAKE, 1, &b).await;
    assert_eq!(Rd::new(&a, false).i16().unwrap(), ILLEGAL_SASL_STATE);
    // a version not served, and a header that does not parse
    c.send(PRODUCE, 2, &body(PRODUCE, 2)).await;
    assert!(c.closed().await, "unsupported");
    let mut c = Plain::signed_in(at_k, "tenant").await;
    c.s.write_all(&[0, 0, 0, 3, 0, 1, 2]).await.unwrap();
    assert!(c.closed().await, "malformed");
    // a request the token was revoked before
    let mut c = Plain::signed_in(at_k, "tenant").await;
    admit.revoked.store(true, Ordering::Relaxed);
    c.send(METADATA, 1, &{
        let mut b = body(METADATA, 1);
        b.narray(None);
        b
    })
    .await;
    assert!(c.closed().await, "revoked");
    admit.revoked.store(false, Ordering::Relaxed);
    // lengths over the limit, and of nothing
    for len in [MAX_REQUEST_BYTES as i32 + 1, 0] {
        let mut c = Plain::signed_in(at_k, "tenant").await;
        c.s.write_i32(len).await.unwrap();
        assert!(c.closed().await, "oversized");
    }
    // silence before signing in, and a body that stops part way
    let mut c = Plain::connect(at_k).await;
    assert!(c.closed().await, "idle_unauthenticated");
    let mut c = Plain::signed_in(at_k, "tenant").await;
    c.s.write_i32(100).await.unwrap();
    c.s.write_all(&[0; 10]).await.unwrap();
    assert!(c.closed().await, "slow_request");
    // a client that goes part way through a body, and one that goes between requests
    let mut c = Plain::signed_in(at_k, "tenant").await;
    c.s.write_i32(50).await.unwrap();
    c.s.write_all(&[0; 5]).await.unwrap();
    c.s.shutdown().await.unwrap();
    assert!(c.closed().await);
    drop(Plain::signed_in(at_k, "tenant").await);
    tokio::time::sleep(Duration::from_millis(50)).await;
    // what the operator reads
    let mut text = String::new();
    d.counts.render(&mut text);
    for want in [
        "leader0_kafka_requests_total{kind=\"api_versions\"} 3",
        "leader0_kafka_errors_total{kind=\"sasl_authenticate\",outcome=\"sasl_authentication_failed\"} 1",
        "leader0_kafka_errors_total{kind=\"sasl_handshake\",outcome=\"illegal_sasl_state\"} 1",
        "leader0_kafka_closed_total{outcome=\"unauthenticated\"} 2",
        "leader0_kafka_closed_total{outcome=\"oversized\"} 2",
        "leader0_kafka_closed_total{outcome=\"unsupported\"} 1",
        "leader0_kafka_closed_total{outcome=\"malformed\"} 1",
        "leader0_kafka_closed_total{outcome=\"auth_failed\"} 2",
        "leader0_kafka_closed_total{outcome=\"idle_unauthenticated\"} 1",
        "leader0_kafka_closed_total{outcome=\"slow_request\"} 1",
    ] {
        assert!(text.contains(want), "{want} in\n{text}");
    }
    assert!(
        !text.contains("kind=\"delete_topics\""),
        "a kind never asked is not listed: {text}"
    );
    let mut m = TcpStream::connect(at.metrics.unwrap()).await.unwrap();
    m.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").await.unwrap();
    let mut got = String::new();
    m.read_to_string(&mut got).await.unwrap();
    assert!(got.starts_with("HTTP/1.0 200 OK") && got.contains("leader0_kafka_sent_bytes_total "));
}

/// A batch of one record whose value is `len` bytes.
fn big(offset: i64, len: usize) -> Vec<u8> {
    let rec = KafkaRecord {
        offset,
        timestamp_ms: 1_700_000_000_000,
        key: None,
        value: Some(Bytes::from(vec![9u8; len])),
        headers: vec![],
    };
    encode_record_batch(0, &[rec]).unwrap().to_vec()
}

/// Why: a client that batches for a while sends one Produce of every partition it holds, and
/// 16 partitions of 1 MiB are over 8 MiB: the listener closed its connection, and the client,
/// which sees a connection error and not a refusal, sent the same request again for good.
/// Kafka's own limit is 100 MiB (`socket.request.max.bytes`); a partition's record set is
/// held to `MAX_RECORDS_BYTES` apart.
#[tokio::test]
async fn a_produce_of_many_partitions_over_8_mib_is_stored() {
    let n = node().await;
    let (_d, at, _) = door(n.addr(), |_| {}).await;
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    assert_eq!(
        create_code(&mut c, 0, &create(0, "t", 4, 1, false, false, false)).await,
        0
    );
    let raw = big(0, 3 << 20);
    let parts: Vec<(i32, Option<&[u8]>)> = (0..3).map(|p| (p, Some(&raw[..]))).collect();
    assert!(parts.len() * raw.len() > 8 << 20);
    let b = produce_body(3, None, -1, "t", &parts);
    assert_eq!(produce(&mut c, 3, &b).await, vec![(0, 0); 3]);
    // (a request past the limit is still closed before its body is read)
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    c.s.write_i32(MAX_REQUEST_BYTES as i32 + 1).await.unwrap();
    assert!(c.closed().await, "oversized");
}

/// Why: a consumer behind by more than one fetch asks with the partition's `max_bytes` at
/// 8 MiB (franz-go's default is 1 MiB, `fetch.max.partition.bytes` can be raised): the node's
/// read took batches until it had 8 MiB and one more, its answer was one batch over the wire's
/// limit, and the partition was answered `KAFKA_STORAGE_ERROR` on every try.
#[tokio::test]
async fn a_fetch_of_a_backlog_at_8_mib_is_answered_in_parts() {
    let n = node().await;
    let (_d, at, _) = door(n.addr(), |_| {}).await;
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    assert_eq!(
        create_code(&mut c, 0, &create(0, "t", 1, 1, false, false, false)).await,
        0
    );
    for i in 0..3 {
        let raw = big(i, 3 << 20);
        assert_eq!(produce_one(&mut c, "t", 0, &raw).await, (0, i));
    }
    let mut next = 0;
    while next < 3 {
        let b = fetch_body_of(4, 0, 1, 8 << 20, 8 << 20, "t", &[(0, next)]);
        let got = fetch_raw(&mut c, 4, &b).await;
        let (code, hwm, recs) = &got[0];
        assert_eq!((*code, *hwm), (0, 3), "from {next}");
        assert!(!recs.is_empty());
        // (as a client reads it: one batch, from the offset asked)
        let base = i64::from_be_bytes(recs[..8].try_into().unwrap());
        let last = i32::from_be_bytes(recs[23..27].try_into().unwrap());
        assert_eq!(base, next);
        next += i64::from(last) + 1;
    }
}

/// Why: the request budget (`inflight_bytes`) is reserved before a body is read, so requests
/// that stall hold at most the budget, and one that cannot get room within the body's
/// deadline is closed, not queued for ever.
#[tokio::test]
async fn a_request_with_no_room_in_the_budget_is_closed() {
    let n = node().await;
    let (d, at, _) = door(n.addr(), |c| {
        (c.inflight_bytes, c.body_timeout_ms) = (64, 300)
    })
    .await;
    // a request of exactly the budget is served, and its bytes (and its length's) counted
    let mut x = Plain::connect(at.kafka).await;
    x.corr = 1;
    let mut h = Wr::new(false);
    h.i16(API_VERSIONS);
    h.i16(0);
    h.i32(1);
    h.string(&"x".repeat(64 - 10));
    assert_eq!(h.b.len(), 64);
    x.s.write_i32(64).await.unwrap();
    x.s.write_all(&h.b).await.unwrap();
    assert_eq!(Rd::new(&x.answer(false).await, false).i16().unwrap(), 0);
    assert_eq!(d.counts.received.load(Ordering::Relaxed), 4 + 64);
    drop(x);
    let mut a = Plain::signed_in(at.kafka, "tenant").await;
    let mut b = Plain::signed_in(at.kafka, "tenant").await;
    let create = create(0, "t", 1, 1, false, false, false);
    assert_eq!(create_code(&mut a, 0, &create).await, 0);
    // a Fetch that waits for records holds its 59 bytes of the 64 while it waits
    let fetch = fetch_body(4, 2000, 1, 1 << 20, "t", &[(0, 0)]);
    a.send(FETCH, 4, &fetch).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    b.s.write_i32(10).await.unwrap();
    assert!(b.closed().await, "no room within the body's deadline");
    // (its answer: no records, at the wait's end)
    assert_eq!(
        a.answer(false).await.len(),
        4 + 4 + 3 + 4 + 4 + 2 + 8 + 8 + 4 + 4
    );
    let mut text = String::new();
    d.counts.render(&mut text);
    assert!(
        text.contains("leader0_kafka_closed_total{outcome=\"overloaded\"} 1"),
        "{text}"
    );
}

/// Why: topics come from CreateTopics alone, with the settings this listener can keep (one
/// virtual replica, no topic config, no manual assignment, 1 to 1024 partitions, Kafka's
/// names) and every other refused, so that a setting a client relies on is never silently
/// ignored; deletion is refused (a tombstone would let a topic made again show the old
/// records); Metadata names what exists at every version, and a tenant sees only its own.
#[tokio::test]
async fn topics_are_made_as_asked_or_refused_and_never_deleted() {
    let n = node().await;
    let (_d, at, _) = door(n.addr(), |_| {}).await;
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    for (v, name, parts, replicas, assign, config, validate, want) in [
        (0, "t", 1, 1, false, true, false, INVALID_CONFIG),
        (
            0,
            "t",
            1,
            3,
            false,
            false,
            false,
            INVALID_REPLICATION_FACTOR,
        ),
        (1, "t", 1, 1, true, false, false, INVALID_REPLICA_ASSIGNMENT),
        (2, "t", 0, 1, false, false, false, INVALID_PARTITIONS),
        (2, "t", 1025, 1, false, false, false, INVALID_PARTITIONS),
        (3, "__t", 1, 1, false, false, false, INVALID_TOPIC_EXCEPTION),
        (4, "t", 2, -1, false, false, true, 0),
        (5, "t", 2, 1, false, false, false, 0),
        (6, "t", 2, 1, false, false, true, TOPIC_ALREADY_EXISTS),
        (0, "t", 2, 1, false, false, false, TOPIC_ALREADY_EXISTS),
        (1, "one", -1, 1, false, false, false, 0),
    ] {
        let b = create(v, name, parts, replicas, assign, config, validate);
        assert_eq!(
            create_code(&mut c, v, &b).await,
            want,
            "v{v} {name} {parts} {replicas}"
        );
    }
    let mut w = Plain::signed_in(at.kafka, "reader").await;
    let b = create(0, "r", 1, 1, false, false, false);
    assert_eq!(create_code(&mut w, 0, &b).await, TOPIC_AUTHORIZATION_FAILED);
    for (v, token, want) in [
        (0, "tenant", TOPIC_DELETION_DISABLED),
        (5, "reader", TOPIC_AUTHORIZATION_FAILED),
    ] {
        let mut c = Plain::signed_in(at.kafka, token).await;
        let mut b = body(DELETE_TOPICS, v);
        b.array(1);
        b.string("t");
        b.i32(1000);
        b.tags();
        let a = c.call(DELETE_TOPICS, v, &b).await;
        let mut r = Rd::new(&a, b.flex);
        if v >= 1 {
            r.i32().unwrap();
        }
        assert_eq!(r.array(1).unwrap(), 1);
        assert_eq!(r.string().unwrap(), "t");
        assert_eq!(r.i16().unwrap(), want);
        if v >= 5 {
            assert_eq!(r.nstring().unwrap(), None, "no message");
        }
        r.tags().unwrap();
        r.tags().unwrap();
        assert!(r.buf.is_empty(), "v{v}: the whole answer read");
    }
    // Metadata at each version's encoding: every topic, the topics named, an unknown one
    for v in [0, 1, 4, 7, 8, 9, 10, 12] {
        for asked in [None, Some(vec!["t", "nope"])] {
            let mut b = body(METADATA, v);
            match &asked {
                None if v == 0 => b.array(0),
                None => b.narray(None),
                Some(names) => {
                    b.array(names.len());
                    for t in names {
                        if v >= 10 {
                            b.b.put_slice(&[0; 16]);
                        }
                        b.string(t);
                        b.tags();
                    }
                }
            }
            if v >= 4 {
                b.bool(false);
            }
            if (8..=10).contains(&v) {
                b.bool(false);
            }
            if v >= 8 {
                b.bool(false);
            }
            b.tags();
            let a = c.call(METADATA, v, &b).await;
            let mut r = Rd::new(&a, b.flex);
            if v >= 3 {
                r.i32().unwrap();
            }
            assert_eq!(r.array(1).unwrap(), 1, "one broker");
            assert_eq!(r.i32().unwrap(), 0);
            assert_eq!(r.string().unwrap(), at.kafka.ip().to_string());
            assert_eq!(r.i32().unwrap(), at.kafka.port() as i32);
            if v >= 1 {
                r.nstring().unwrap();
            }
            r.tags().unwrap();
            if v >= 2 {
                assert_eq!(r.nstring().unwrap().as_deref(), Some("leader0"));
            }
            if v >= 1 {
                r.i32().unwrap();
            }
            let mut seen = vec![];
            for _ in 0..r.array(1).unwrap() {
                let code = r.i16().unwrap();
                let name = r.nstring().unwrap().unwrap();
                if v >= 10 {
                    r.uuid().unwrap();
                }
                if v >= 1 {
                    r.bool().unwrap();
                }
                let parts = r.array(1).unwrap();
                for _ in 0..parts {
                    r.i16().unwrap();
                    r.i32().unwrap();
                    r.i32().unwrap();
                    if v >= 7 {
                        r.i32().unwrap();
                    }
                    r.array(4).unwrap();
                    r.i32().unwrap();
                    r.array(4).unwrap();
                    r.i32().unwrap();
                    if v >= 5 {
                        r.array(4).unwrap();
                    }
                    r.tags().unwrap();
                }
                if v >= 8 {
                    r.i32().unwrap();
                }
                r.tags().unwrap();
                seen.push((name, code, parts));
            }
            if (8..=10).contains(&v) {
                r.i32().unwrap();
            }
            r.tags().unwrap();
            assert!(r.buf.is_empty(), "v{v}: the whole answer read");
            let want = match asked {
                None => vec![("one".into(), 0, 1), ("t".into(), 0, 2)],
                Some(_) => vec![
                    ("t".into(), 0, 2),
                    ("nope".into(), UNKNOWN_TOPIC_OR_PARTITION, 0),
                ],
            };
            assert_eq!(seen, want, "v{v}");
        }
    }
    // v12: a topic asked by id alone (null name) is unknown
    let mut b = body(METADATA, 12);
    b.array(1);
    b.b.put_slice(&[0; 16]);
    b.nstring(None);
    b.tags();
    b.bool(false);
    b.bool(false);
    b.tags();
    let a = c.call(METADATA, 12, &b).await;
    let tail = &a[a.len() - 40..];
    assert!(tail.windows(2).any(|w| w == UNKNOWN_TOPIC_ID.to_be_bytes()));
    // (its answer: the code, a null name, the id, not internal, no partitions, no
    // operations, no tags)
    let mut want = UNKNOWN_TOPIC_ID.to_be_bytes().to_vec();
    want.push(0);
    want.extend([0; 16]);
    want.extend([0, 1]);
    want.extend(i32::MIN.to_be_bytes());
    want.extend([0, 0]);
    assert!(a.ends_with(&want), "{a:?}");
    // another tenant's prefix holds none of it
    let mut o = Plain::signed_in(at.kafka, "other").await;
    let b = create(0, "t", 1, 1, false, false, false);
    assert_eq!(create_code(&mut o, 0, &b).await, 0, "bolt/'s own t");
    assert_eq!(
        list(&mut o, 1, "t", 1, -1).await.0,
        UNKNOWN_TOPIC_OR_PARTITION
    );
}

/// Why: a partition is an owned stream whose sequence numbers are its offsets, so records come
/// back byte for byte at the offsets they were acknowledged at, whatever the codec, the version
/// and the acks; a Produce is refused whole before its first append when its frame does not
/// read, and partition by partition for what Kafka refuses per partition.
#[tokio::test]
async fn records_come_back_at_their_offsets_and_bad_ones_store_nothing() {
    let n = node().await;
    let (d, at, admit) = door(n.addr(), |_| {}).await;
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    let b = create(0, "t", 2, 1, false, false, false);
    assert_eq!(create_code(&mut c, 0, &b).await, 0);
    let mut want = vec![];
    for (i, codec) in [
        Compression::None,
        Compression::Gzip,
        Compression::Snappy,
        Compression::Lz4,
        Compression::Zstd,
    ]
    .into_iter()
    .enumerate()
    {
        let from = want.len() as i64;
        let recs = records(3, from);
        let raw = encode_record_batch_with_codec(0, &recs, codec).unwrap();
        let v = [3, 5, 8, 9, 9][i];
        let acks = [-1, 1, -1, 1, -1][i];
        let b = produce_body(v, None, acks, "t", &[(0, Some(&raw))]);
        assert_eq!(produce(&mut c, v, &b).await, vec![(0, from)]);
        want.extend(recs);
    }
    // acks 0: no answer; the next request's answer is the next one read
    let raw = encode_record_batch(0, &records(1, 15)).unwrap();
    c.send(
        PRODUCE,
        3,
        &produce_body(3, None, 0, "t", &[(0, Some(&raw))]),
    )
    .await;
    want.extend(records(1, 15));
    // per partition: acks out of range, unknown partition, null and damaged records, an
    // unknown codec, too large, a control batch, a transaction
    let mut bad = raw.to_vec();
    bad[30] ^= 1;
    let mut codec7 = raw.to_vec();
    codec7[22] = 7;
    let crc = crc32c::crc32c(&codec7[21..]);
    codec7[17..21].copy_from_slice(&crc.to_be_bytes());
    let mut control = raw.to_vec();
    control[22] |= 0x20;
    let crc = crc32c::crc32c(&control[21..]);
    control[17..21].copy_from_slice(&crc.to_be_bytes());
    let big = vec![0u8; MAX_RECORDS_BYTES + 1];
    let b = produce_body(3, None, 2, "t", &[(0, Some(&raw))]);
    assert_eq!(
        produce(&mut c, 3, &b).await,
        vec![(INVALID_REQUIRED_ACKS, -1)]
    );
    let parts: [(i32, Option<&[u8]>); 6] = [
        (9, Some(&raw)),
        (0, None),
        (0, Some(&bad)),
        (0, Some(&codec7)),
        (0, Some(&big)),
        (0, Some(&control)),
    ];
    let b = produce_body(3, None, -1, "t", &parts);
    let codes: Vec<i16> = produce(&mut c, 3, &b)
        .await
        .into_iter()
        .map(|p| p.0)
        .collect();
    assert_eq!(
        codes,
        [
            UNKNOWN_TOPIC_OR_PARTITION,
            CORRUPT_MESSAGE,
            CORRUPT_MESSAGE,
            UNSUPPORTED_COMPRESSION_TYPE,
            MESSAGE_TOO_LARGE,
            UNSUPPORTED_VERSION
        ]
    );
    let b = produce_body(3, Some("txn"), -1, "t", &[(0, Some(&raw))]);
    assert_eq!(
        produce(&mut c, 3, &b).await,
        vec![(UNSUPPORTED_VERSION, -1)]
    );
    let mut r = Plain::signed_in(at.kafka, "reader").await;
    let b = produce_body(3, None, -1, "t", &[(0, Some(&raw))]);
    assert_eq!(
        produce(&mut r, 3, &b).await,
        vec![(TOPIC_AUTHORIZATION_FAILED, -1)]
    );
    // the tenant's quota and its rate
    for (refuse, code) in [
        (Refused::Quota("bytes".into()), POLICY_VIOLATION),
        (Refused::Rate, REQUEST_TIMED_OUT),
    ] {
        *admit.refuse.lock() = Some(refuse);
        assert_eq!(produce_one(&mut c, "t", 0, &raw).await, (code, -1));
    }
    *admit.refuse.lock() = None;
    // a frame cut short at its second partition stores nothing of its first
    let mut cut = Plain::signed_in(at.kafka, "tenant").await;
    let mut whole = produce_body(3, None, -1, "t", &[(1, Some(&raw)), (1, Some(&raw))]);
    let keep = whole.b.len() - raw.len() - 2;
    whole.b.truncate(keep);
    cut.send(PRODUCE, 3, &whole).await;
    assert!(
        cut.closed().await,
        "trailing or cut: the frame does not read"
    );
    // read back at each Fetch version, from each offset, and by time
    for v in [4, 5, 7, 11, 12] {
        let b = fetch_body(v, 0, 1, 1 << 20, "t", &[(0, 0), (1, 0)]);
        let got = fetch(&mut c, v, &b).await;
        assert_eq!(got[0], (0, want.len() as i64, want.clone()), "v{v}");
        assert_eq!(got[1], (0, 0, vec![]), "partition 1 holds nothing: v{v}");
    }
    // records there to read are answered at once, whatever the wait
    let start = crate::clock::now();
    let b = fetch_body(4, 5000, 1, 1 << 20, "t", &[(0, 7)]);
    assert_eq!(fetch(&mut c, 4, &b).await[0].2, want[7..].to_vec());
    assert!(
        (crate::clock::now() - start) < Duration::from_secs(2),
        "not waited for"
    );
    // a partition asked for less than its next record still gets that record (KIP-74)
    let mut b = fetch_body(4, 0, 1, 1 << 20, "t", &[(0, 7)]);
    let end = b.b.len() - 4;
    b.b[end..].copy_from_slice(&1i32.to_be_bytes());
    let got = fetch(&mut c, 4, &b).await.remove(0).2;
    assert_eq!(got.first(), Some(&want[7]), "{got:?}");
    // v7's forgotten topics (no fetch sessions here: read and passed over)
    let mut b = fetch_body(7, 0, 1, 1 << 20, "t", &[(0, 15)]);
    b.b.truncate(b.b.len() - 4);
    b.array(1);
    b.string("t");
    b.array(1);
    b.i32(1);
    assert_eq!(fetch(&mut c, 7, &b).await[0].2, want[15..].to_vec());
    let b = fetch_body(4, 0, 1, 0, "t", &[(0, 0)]);
    assert_eq!(
        fetch(&mut c, 4, &b).await[0],
        (0, 16, vec![]),
        "no bytes asked"
    );
    for (offset, code) in [(17, OFFSET_OUT_OF_RANGE), (-1, OFFSET_OUT_OF_RANGE)] {
        let b = fetch_body(4, 0, 1, 1 << 20, "t", &[(0, offset)]);
        assert_eq!(fetch(&mut c, 4, &b).await[0].0, code);
    }
    // a refused partition is answered at once, whatever the wait, with no high watermark
    let start = crate::clock::now();
    let b = fetch_body(4, 5000, 1, 1 << 20, "t", &[(5, 0)]);
    assert_eq!(
        fetch(&mut c, 4, &b).await[0],
        (UNKNOWN_TOPIC_OR_PARTITION, -1, vec![])
    );
    assert!(
        (crate::clock::now() - start) < Duration::from_secs(2),
        "not waited for"
    );
    let mut w = Plain::signed_in(at.kafka, "writer").await;
    let b = fetch_body(4, 0, 1, 1 << 20, "t", &[(0, 0)]);
    assert_eq!(
        fetch(&mut w, 4, &b).await[0],
        (TOPIC_AUTHORIZATION_FAILED, -1, vec![])
    );
    let b = fetch_body(4, 5000, 1, 1 << 20, "t", &[]);
    assert!(
        fetch(&mut c, 4, &b).await.is_empty(),
        "no partitions asked: answered at once"
    );
    // a Fetch at the end waits for the next append (or its wait)
    let fetcher = {
        let at = at.kafka;
        tokio::spawn(async move {
            let mut f = Plain::signed_in(at, "tenant").await;
            let b = fetch_body(4, 5000, 1, 1 << 20, "t", &[(0, 16)]);
            fetch(&mut f, 4, &b).await
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    let next = records(1, 16);
    let raw = encode_record_batch(0, &next).unwrap();
    assert_eq!(produce_one(&mut c, "t", 0, &raw).await, (0, 16));
    assert_eq!(fetcher.await.unwrap()[0], (0, 17, next));
    let b = fetch_body(4, 100, 1, 1 << 20, "t", &[(0, 17)]);
    assert_eq!(
        fetch(&mut c, 4, &b).await[0],
        (0, 17, vec![]),
        "its wait ran out"
    );
    // ListOffsets: the start, the end, a time, past the last time, the v7 marker
    for v in [1, 2, 4, 6] {
        assert_eq!(list(&mut c, v, "t", 0, -2).await, (0, -1, 0));
        assert_eq!(list(&mut c, v, "t", 0, -1).await, (0, -1, 17));
        let at3 = want[3].timestamp_ms;
        assert_eq!(list(&mut c, v, "t", 0, at3).await, (0, at3, 3));
        assert_eq!(list(&mut c, v, "t", 0, i64::MAX).await, (0, -1, -1));
        assert_eq!(
            list(&mut c, v, "t", 0, -3).await,
            (UNSUPPORTED_VERSION, -1, -1)
        );
        assert_eq!(
            list(&mut c, v, "t", 7, -1).await,
            (UNKNOWN_TOPIC_OR_PARTITION, -1, -1)
        );
        assert_eq!(
            list(&mut w, v, "t", 0, -1).await,
            (TOPIC_AUTHORIZATION_FAILED, -1, -1)
        );
    }
    assert!(
        admit.used.load(Ordering::Relaxed) > 0,
        "the ledger was told"
    );
    let mut text = String::new();
    d.counts.render(&mut text);
    assert!(
        text.contains("leader0_kafka_errors_total{kind=\"produce\",outcome=\"corrupt_message\"} 2"),
        "{text}"
    );
}

/// Why: Kafka's idempotent producer retries a batch whose answer it lost, also across this
/// listener's restart, and must get the offset it was stored at, never a second copy; a
/// conflict or a gap is refused (OUT_OF_ORDER_SEQUENCE_NUMBER), as are an id this prefix never
/// gave, an epoch other than 0, and transactions.
/// Why: what a client writes or scans is held to its tenancy, not a Produce alone. A topic's
/// catalog record and a group's committed offsets (whose metadata the client sizes) are
/// admitted as appends to their streams, and a ListOffsets by timestamp, which reads the
/// partition from its start, is charged against the rate (`Admission::seek`, once, before the
/// scan takes the partition). Refused, each stores nothing and is answered as a Produce is: a
/// quota `POLICY_VIOLATION`, the rate `REQUEST_TIMED_OUT`. A topic that exists writes nothing,
/// so it is answered that it exists, at a quota too (tools that make their topics at start
/// take that as done).
#[tokio::test]
async fn catalog_offsets_and_timestamp_scans_are_held_to_the_tenancy() {
    let n = node().await;
    let (d, at, admit) = door(n.addr(), |_| {}).await;
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    assert_eq!(
        create_code(&mut c, 0, &create(0, "t", 1, 1, false, false, false)).await,
        0
    );
    let raw = encode_record_batch(0, &records(3, 0)).unwrap();
    assert_eq!(produce_one(&mut c, "t", 0, &raw).await, (0, 0));
    let at1 = records(3, 0)[1].timestamp_ms;
    for (refuse, code) in [
        (Refused::Quota("bytes".into()), POLICY_VIOLATION),
        (Refused::Rate, REQUEST_TIMED_OUT),
    ] {
        *admit.refuse.lock() = Some(refuse);
        let made = create_code(&mut c, 0, &create(0, "u", 1, 1, false, false, false)).await;
        assert_eq!(made, code, "CreateTopics");
        let again = create_code(&mut c, 0, &create(0, "t", 1, 1, false, false, false)).await;
        assert_eq!(again, TOPIC_ALREADY_EXISTS, "a topic that exists");
        assert_eq!(
            commit(&mut c, 2, &commit_body(2, "g", -1, "", "t", 0, 2)).await,
            code
        );
        assert_eq!(
            list(&mut c, 1, "t", 0, at1).await,
            (code, -1, -1),
            "ListOffsets"
        );
    }
    *admit.refuse.lock() = None;
    // nothing of them was stored: the topic is made now, and the group holds no offset
    assert_eq!(
        create_code(&mut c, 0, &create(0, "u", 1, 1, false, false, false)).await,
        0
    );
    let (got, _) = offsets(&mut c, 1, "g", Some(("t", 0))).await;
    assert_eq!(got[0].2, -1, "no offset committed");
    // and admitted, each goes ahead; the scan charged what it read
    assert_eq!(
        commit(&mut c, 2, &commit_body(2, "g", -1, "", "t", 0, 2)).await,
        0
    );
    // (before the scan, what the tenant owes is waited for; after it, the scan is charged what
    // it read, the partition's bytes up to the record found: here its one 1 MiB read, all 3)
    admit.seeks.lock().clear();
    assert_eq!(list(&mut c, 1, "t", 0, at1).await, (0, at1, 1));
    let st = d.tenant("acme/").await.unwrap();
    let read: u64 = (read_all(&st, "acme/kafka/t/0").await.iter())
        .map(|(_, b)| b.len() as u64)
        .sum();
    assert_eq!(
        *admit.seeks.lock(),
        vec![0, read],
        "waited for, then charged what it read"
    );
    assert_eq!(list(&mut c, 1, "t", 0, -1).await, (0, -1, 3));
    assert_eq!(admit.seeks.lock().len(), 2, "the end is no scan");
}

/// Why: an admission is charged what the write stores: the catalog's record, and the commit's
/// entries, each the bytes that land in its stream. A commit that stores nothing (a grant that
/// does not write, or no partition named) is not admitted at all.
#[tokio::test]
async fn an_admission_is_charged_what_the_write_stores() {
    let n = node().await;
    let (d, at, admit) = door(n.addr(), |_| {}).await;
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    let made = create_code(&mut c, 0, &create(0, "a-topic", 3, 1, false, false, false)).await;
    assert_eq!(made, 0);
    assert_eq!(
        commit(&mut c, 2, &commit_body(2, "g", -1, "", "a-topic", 1, 7)).await,
        0
    );
    let st = d.tenant("acme/").await.unwrap();
    let (meta, offsets) = ("acme/kafka/__metadata", "acme/kafka/__consumer_offsets");
    let meta_bytes = read_all(&st, meta).await.last().unwrap().1.len() as u64;
    let offsets_bytes = read_all(&st, offsets).await.last().unwrap().1.len() as u64;
    let asked = admit.asked.lock().clone();
    let want = vec![
        (meta.to_string(), meta_bytes),
        (offsets.to_string(), offsets_bytes),
    ];
    assert_eq!(asked, want);
    // a reader's commit, and one that names no partition: nothing to admit
    let mut r = Plain::signed_in(at.kafka, "reader").await;
    let code = commit(&mut r, 2, &commit_body(2, "g", -1, "", "a-topic", 1, 8)).await;
    assert_eq!(code, GROUP_AUTHORIZATION_FAILED);
    let mut none = body(OFFSET_COMMIT, 2);
    none.string("g");
    none.i32(-1);
    none.string("");
    none.i64(-1);
    none.array(0);
    let a = c.call(OFFSET_COMMIT, 2, &none).await;
    assert_eq!(Rd::new(&a, false).i32().unwrap(), 0, "throttle");
    assert_eq!(admit.asked.lock().len(), 2, "neither was admitted");
}

/// Why: an admission may wait its turn (a tenant's rate). A commit waiting there must not hold
/// its group: the group's other members join and heartbeat meanwhile, or a commit near the rate
/// would make them miss their sessions and rebalance the group again and again.
#[tokio::test]
async fn a_commit_waiting_for_its_admission_holds_up_no_member_of_its_group() {
    let n = node().await;
    let (_d, at, admit) = door(n.addr(), |_| {}).await;
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    assert_eq!(
        create_code(&mut c, 0, &create(0, "t", 1, 1, false, false, false)).await,
        0
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *admit.gate.lock() = Some(gate.clone());
    let committing =
        tokio::spawn(
            async move { commit(&mut c, 2, &commit_body(2, "g", -1, "", "t", 0, 2)).await },
        );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !committing.is_finished(),
        "the commit waits for its admission"
    );
    let mut m = Plain::signed_in(at.kafka, "tenant").await;
    let mut b = body(JOIN_GROUP, 0);
    b.string("g");
    b.i32(1000);
    b.string("");
    b.string("consumer");
    b.array(1);
    b.string("range");
    b.nbytes(Some(b"sub"));
    let joined = tokio::time::timeout(Duration::from_secs(5), m.call(JOIN_GROUP, 0, &b)).await;
    let a = joined.expect("a member joins while the commit waits");
    assert_eq!(Rd::new(&a, false).i16().unwrap(), 0);
    gate.add_permits(1);
    // (admitted, it is checked against the group as it is now: a member joined, so a
    // standalone commit is a stale one)
    assert_eq!(committing.await.unwrap(), ILLEGAL_GENERATION);
}

#[tokio::test]
async fn an_idempotent_producer_retries_without_duplicates_across_a_restart() {
    let n = node().await;
    let (d, at, admit) = door(n.addr(), |_| {}).await;
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    let b = create(0, "t", 1, 1, false, false, false);
    assert_eq!(create_code(&mut c, 0, &b).await, 0);
    assert_eq!(
        init_pid(&mut c, 1, Some("txn")).await,
        (UNSUPPORTED_VERSION, -1, -1)
    );
    let (code, pid, epoch) = init_pid(&mut c, 2, None).await;
    assert_eq!((code, epoch), (0, 0));
    // (the ids are the sequence numbers of the prefix's producer-id stream)
    let st = d.tenant("acme/").await.unwrap();
    let ids = read_all(&st, "acme/kafka/__producer_ids").await;
    assert_eq!(ids.last().map(|(at, _)| *at as i64), Some(pid));
    let mut r = Plain::signed_in(at.kafka, "reader").await;
    assert_eq!(
        init_pid(&mut r, 0, None).await,
        (TOPIC_AUTHORIZATION_FAILED, -1, -1)
    );
    for (refuse, code) in [
        (Refused::Quota("q".into()), POLICY_VIOLATION),
        (Refused::Rate, REQUEST_TIMED_OUT),
    ] {
        *admit.refuse.lock() = Some(refuse);
        assert_eq!(init_pid(&mut c, 1, None).await, (code, -1, -1));
    }
    *admit.refuse.lock() = None;
    let one = records(2, 0);
    let mut other = records(2, 0);
    other[0].value = Some(Bytes::from_static(b"other"));
    assert_eq!(
        produce_one(&mut c, "t", 0, &idempotent(&one, pid, 0, 0)).await,
        (0, 0)
    );
    assert_eq!(
        produce_one(&mut c, "t", 0, &idempotent(&one, pid, 0, 0)).await,
        (0, 0),
        "a retry"
    );
    // a new listener on the same node: it reads the identities back from the log
    let (_d2, at2, _) = door(n.addr(), |_| {}).await;
    let mut c = Plain::signed_in(at2.kafka, "tenant").await;
    for (raw, want) in [
        (idempotent(&one, pid, 0, 0), (0, 0)),
        (
            idempotent(&other, pid, 0, 0),
            (OUT_OF_ORDER_SEQUENCE_NUMBER, -1),
        ),
        (
            idempotent(&one, pid, 0, 3),
            (OUT_OF_ORDER_SEQUENCE_NUMBER, -1),
        ),
        (idempotent(&other, pid, 0, 2), (0, 2)),
        (idempotent(&one, pid, 1, 4), (INVALID_PRODUCER_EPOCH, -1)),
        (idempotent(&one, pid + 100, 0, 0), (UNKNOWN_PRODUCER_ID, -1)),
    ] {
        assert_eq!(produce_one(&mut c, "t", 0, &raw).await, want);
    }
    let b = fetch_body(4, 0, 1, 1 << 20, "t", &[(0, 0)]);
    let got = fetch(&mut c, 4, &b).await.remove(0);
    assert_eq!((got.0, got.1, got.2.len()), (0, 4, 4), "each batch once");
    assert_eq!(got.2[2].value, other[0].value);
    // two batches with identities in one record set are not one idempotent write
    let mut two = idempotent(&one, pid, 0, 4);
    two.extend(idempotent(&one, pid, 0, 6));
    assert_eq!(
        produce_one(&mut c, "t", 0, &two).await,
        (UNSUPPORTED_VERSION, -1)
    );
}

/// Why (review): the request limit is 100 MiB for a client that signed in; before it does, a
/// peer that sends a length and no body must not hold a share of the request budget (3 such
/// connections held 200 MiB of 256), so it has 512 KiB, which SASL needs. A body has a second a
/// MiB on top of its wait, so a slow link's large Produce is not closed and resent for good.
/// And a Fetch names at most `MAX_FETCH_PARTITIONS`: each is a read and an answer outside the
/// budget.
#[tokio::test]
async fn what_a_peer_may_make_the_listener_hold_before_and_after_it_signs_in() {
    let n = node().await;
    let (_d, at, _) = door(n.addr(), |_| {}).await;
    let mut c = Plain::connect(at.kafka).await;
    c.s.write_i32(MAX_UNSIGNED_BYTES as i32 + 1).await.unwrap();
    assert!(c.closed().await, "unsigned: oversized");
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    c.s.write_i32(MAX_UNSIGNED_BYTES as i32 + 1).await.unwrap();
    c.s.write_all(&[0; 100]).await.unwrap();
    assert!(
        !c.closed_within(Duration::from_millis(300)).await,
        "signed in: read on"
    );
    assert_eq!(
        body_wait(Duration::from_secs(30), 0),
        Duration::from_secs(30)
    );
    assert_eq!(
        body_wait(Duration::from_secs(30), 64 << 20),
        Duration::from_millis(95_536)
    );
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    let parts: Vec<(i32, i64)> = (0..10_001).map(|p| (p, 0)).collect();
    let b = fetch_body(4, 0, 1, 1 << 20, "t", &parts);
    c.send(FETCH, 4, &b).await;
    assert!(c.closed().await, "too many partitions");
}

/// Why: a client pipelines up to 5 requests on a connection (franz-go, librdkafka: its
/// `max.in.flight`), and the listener answered each before it read the next. They are served
/// together now, and must still be answered in the order they came, each stored where a
/// serial listener stored it: an idempotent producer's sequence numbers meet the partition in
/// the order it sent them (else a request is refused as out of order), a request for two
/// partitions is stored in both, and a request that is refused leaves the ones after it alone.
#[tokio::test]
async fn pipelined_produces_are_answered_in_order_and_stored_in_order() {
    let n = node().await;
    let (_d, at, _) = door(n.addr(), |_| {}).await;
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    assert_eq!(
        create_code(&mut c, 0, &create(0, "t", 2, 1, false, false, false)).await,
        0
    );
    let (code, pid, _) = init_pid(&mut c, 2, None).await;
    assert_eq!(code, 0);
    let recs = records(2, 0);
    let mut sent = vec![];
    for i in 0..8 {
        let raw = idempotent(&recs, pid, 0, 2 * i);
        // (the fifth is a gap: refused, and the ones after it follow the fourth's)
        let raw = match i {
            4 => idempotent(&recs, pid, 0, 99),
            5.. => idempotent(&recs, pid, 0, 2 * (i - 1)),
            _ => raw,
        };
        let plain = encode_record_batch(0, &records(1, 0)).unwrap();
        let b = produce_body(3, None, -1, "t", &[(0, Some(&raw)), (1, Some(&plain))]);
        c.send(PRODUCE, 3, &b).await;
        sent.push(c.corr);
    }
    for (i, corr) in sent.iter().enumerate() {
        let len = c.s.read_i32().await.unwrap();
        let mut a = vec![0u8; len as usize];
        c.s.read_exact(&mut a).await.unwrap();
        assert_eq!(
            i32::from_be_bytes(a[..4].try_into().unwrap()),
            *corr,
            "answer {i} in order"
        );
        let mut r = Rd::new(&a[4..], false);
        assert_eq!(
            (r.array(1).unwrap(), r.string().unwrap()),
            (1, "t".to_string())
        );
        assert_eq!(r.array(1).unwrap(), 2);
        let mut got = vec![];
        for _ in 0..2 {
            let p = r.i32().unwrap();
            let code = r.i16().unwrap();
            let base = r.i64().unwrap();
            r.i64().unwrap();
            got.push((p, code, base));
        }
        // partition 0: the idempotent batches, the fifth (a gap) refused and the ones after it
        // stored after the fourth; partition 1: every plain batch, dense
        assert_eq!(got[1], (1, 0, i as i64), "the plain batch of request {i}");
        assert_eq!(got[0].0, 0);
        match i {
            4 => assert_eq!(got[0].1, OUT_OF_ORDER_SEQUENCE_NUMBER),
            _ => {
                let at = if i < 4 { 2 * i } else { 2 * (i - 1) };
                assert_eq!((got[0].1, got[0].2), (0, at as i64), "request {i}");
            }
        }
    }
    // the log holds each stored batch once, in the order sent
    let b = fetch_body(4, 0, 1, 1 << 20, "t", &[(0, 0), (1, 0)]);
    let got = fetch(&mut c, 4, &b).await;
    assert_eq!(got[0].2.len(), 14, "seven batches of two records");
    assert_eq!(got[1].2.len(), 8, "eight batches of one record");
}

/// Why: a classic group fences a stale generation's and an expired member's heartbeat and
/// commit, so a consumer that lost its partitions cannot overwrite the position of the one
/// that has them; committed positions, with their metadata and leader epoch, survive the
/// listener's restart; a standalone consumer commits only while the group has no members.
#[tokio::test]
async fn groups_fence_stale_members_and_positions_survive_a_restart() {
    let n = node().await;
    let (_d, at, _) = door(n.addr(), |_| {}).await;
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    let b = create(0, "t", 1, 1, false, false, false);
    assert_eq!(create_code(&mut c, 0, &b).await, 0);
    // FindCoordinator: this listener, and no transaction coordinator
    for (v, kind, want) in [(0, 0, 0), (1, 0, 0), (2, 1, UNSUPPORTED_VERSION)] {
        let mut b = body(FIND_COORDINATOR, v);
        b.string("g");
        if v >= 1 {
            b.b.put_i8(kind);
        }
        let a = c.call(FIND_COORDINATOR, v, &b).await;
        let mut r = Rd::new(&a, false);
        if v >= 1 {
            r.i32().unwrap();
        }
        assert_eq!(r.i16().unwrap(), want);
        if v >= 1 {
            assert_eq!(r.nstring().unwrap().is_some(), want != 0, "a message");
        }
        let node_id = r.i32().unwrap();
        assert_eq!(node_id, if want == 0 { 0 } else { -1 });
        let (host, port) = (r.string().unwrap(), r.i32().unwrap());
        match want {
            0 => assert_eq!(
                (host, port),
                (at.kafka.ip().to_string(), at.kafka.port() as i32)
            ),
            _ => assert_eq!((host.as_str(), port), ("", -1)),
        }
        assert!(r.buf.is_empty(), "v{v}: the whole answer read");
    }
    // JoinGroup at each version, one member: a round of its own
    let join = |v: i16, id: &str, session: i32, kind: &str| {
        let mut b = body(JOIN_GROUP, v);
        b.string("g");
        b.i32(session);
        if v >= 1 {
            b.i32(session);
        }
        b.string(id);
        b.string(kind);
        b.array(1);
        b.string("range");
        b.nbytes(Some(b"sub"));
        b
    };
    let joined = |v: i16, a: Vec<u8>| {
        let mut r = Rd::new(&a, false);
        if v >= 2 {
            r.i32().unwrap();
        }
        let code = r.i16().unwrap();
        let generation = r.i32().unwrap();
        let protocol = r.string().unwrap();
        let leader = r.string().unwrap();
        let id = r.string().unwrap();
        let members = r.array(1).unwrap();
        (code, generation, protocol, leader, id, members)
    };
    let a = c.call(JOIN_GROUP, 0, &join(0, "", 10, "consumer")).await;
    assert_eq!(
        {
            let j = joined(0, a);
            (j.0, j.1)
        },
        (INVALID_SESSION_TIMEOUT, -1),
        "no generation"
    );
    let mut ro = Plain::signed_in(at.kafka, "writer").await;
    let a = ro.call(JOIN_GROUP, 1, &join(1, "", 1000, "consumer")).await;
    assert_eq!(
        {
            let j = joined(1, a);
            (j.0, j.1)
        },
        (GROUP_AUTHORIZATION_FAILED, -1)
    );
    let mut id = String::new();
    let mut generation = 0;
    for v in [0, 1, 2, 3] {
        let a = c.call(JOIN_GROUP, v, &join(v, &id, 1000, "consumer")).await;
        let (code, g, protocol, leader, me, members) = joined(v, a);
        assert_eq!((code, protocol.as_str(), members), (0, "range", 1), "v{v}");
        assert!(g > generation && leader == me);
        (id, generation) = (me, g);
    }
    let sync = |v: i16, generation: i32, id: &str, assign: bool| {
        let mut b = body(SYNC_GROUP, v);
        b.string("g");
        b.i32(generation);
        b.string(id);
        b.array(usize::from(assign));
        if assign {
            b.string(id);
            b.nbytes(Some(b"assignment"));
        }
        b
    };
    let synced = |v: i16, a: Vec<u8>| {
        let mut r = Rd::new(&a, false);
        if v >= 1 {
            r.i32().unwrap();
        }
        (r.i16().unwrap(), r.bytes().unwrap().to_vec())
    };
    let a = c.call(SYNC_GROUP, 0, &sync(0, generation, &id, true)).await;
    assert_eq!(synced(0, a), (0, b"assignment".to_vec()));
    let a = c
        .call(SYNC_GROUP, 1, &sync(1, generation - 1, &id, false))
        .await;
    assert_eq!(synced(1, a).0, ILLEGAL_GENERATION);
    let a = c
        .call(SYNC_GROUP, 2, &sync(2, generation, &id, false))
        .await;
    assert_eq!(
        synced(2, a),
        (0, b"assignment".to_vec()),
        "the installed one"
    );
    let a = ro
        .call(SYNC_GROUP, 0, &sync(0, generation, &id, false))
        .await;
    assert_eq!(synced(0, a).0, GROUP_AUTHORIZATION_FAILED);
    let heartbeat = |v: i16, generation: i32, id: &str| {
        let mut b = body(HEARTBEAT, v);
        b.string("g");
        b.i32(generation);
        b.string(id);
        b
    };
    let code = |v: i16, a: Vec<u8>| {
        let mut r = Rd::new(&a, false);
        if v >= 1 {
            r.i32().unwrap();
        }
        r.i16().unwrap()
    };
    let a = c.call(HEARTBEAT, 0, &heartbeat(0, generation, &id)).await;
    assert_eq!(code(0, a), 0);
    let a = c
        .call(HEARTBEAT, 1, &heartbeat(1, generation - 1, &id))
        .await;
    assert_eq!(code(1, a), ILLEGAL_GENERATION);
    let a = ro.call(HEARTBEAT, 2, &heartbeat(2, generation, &id)).await;
    assert_eq!(code(2, a), GROUP_AUTHORIZATION_FAILED);
    // commits: the member's, a stale one's, a standalone one while the group has a member
    let b = commit_body(2, "g", generation, &id, "t", 0, 3);
    assert_eq!(commit(&mut c, 2, &b).await, 0);
    let b = commit_body(3, "g", generation - 1, &id, "t", 0, 9);
    assert_eq!(commit(&mut c, 3, &b).await, ILLEGAL_GENERATION);
    let b = commit_body(6, "g", -1, "", "t", 0, 9);
    assert_eq!(commit(&mut c, 6, &b).await, ILLEGAL_GENERATION);
    let b = commit_body(7, "g", generation, &id, "t", 5, 9);
    assert_eq!(commit(&mut c, 7, &b).await, UNKNOWN_TOPIC_OR_PARTITION);
    let b = commit_body(2, "g", generation, &id, "t", 0, 9);
    assert_eq!(commit(&mut ro, 2, &b).await, 0, "a writer commits");
    let mut rd = Plain::signed_in(at.kafka, "reader").await;
    let b = commit_body(2, "g", generation, &id, "t", 0, 9);
    assert_eq!(commit(&mut rd, 2, &b).await, GROUP_AUTHORIZATION_FAILED);
    let mut b = commit_body(2, "g", generation, &id, "t", 0, 9);
    b.i32(0);
    c.send(OFFSET_COMMIT, 2, &b).await;
    assert!(c.closed().await, "trailing bytes");
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    // LeaveGroup: then the member is no longer one, and a standalone commit is taken
    let mut b = body(LEAVE_GROUP, 1);
    b.string("g");
    b.string(&id);
    let a = c.call(LEAVE_GROUP, 1, &b).await;
    assert_eq!(code(1, a), 0);
    let a = c
        .call(LEAVE_GROUP, 2, &{
            let mut b = body(LEAVE_GROUP, 2);
            b.string("g");
            b.string(&id);
            b
        })
        .await;
    assert_eq!(code(2, a), UNKNOWN_MEMBER_ID);
    let a = ro
        .call(LEAVE_GROUP, 0, &{
            let mut b = body(LEAVE_GROUP, 0);
            b.string("g");
            b.string(&id);
            b
        })
        .await;
    assert_eq!(code(0, a), GROUP_AUTHORIZATION_FAILED);
    let b = commit_body(6, "alone", -1, "", "t", 0, 12);
    assert_eq!(commit(&mut c, 6, &b).await, 0);
    // a member whose session runs out: its next heartbeat and commit are refused
    let a = c.call(JOIN_GROUP, 0, &join(0, "", 1000, "consumer")).await;
    let (_, g2, _, _, id2, _) = joined(0, a);
    let a = c.call(SYNC_GROUP, 0, &sync(0, g2, &id2, true)).await;
    assert_eq!(synced(0, a).0, 0);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let a = c.call(HEARTBEAT, 0, &heartbeat(0, g2, &id2)).await;
    assert_eq!(code(0, a), UNKNOWN_MEMBER_ID);
    // positions are kept in the prefix's offsets stream
    let st = _d.tenant("acme/").await.unwrap();
    assert!(
        !read_all(&st, "acme/kafka/__consumer_offsets")
            .await
            .is_empty()
    );
    // positions read back, before and after a new listener reads them from their stream
    let (_d2, at2, _) = door(n.addr(), |_| {}).await;
    for at in [at.kafka, at2.kafka] {
        let mut c = Plain::signed_in(at, "tenant").await;
        let (got, top) = offsets(&mut c, 5, "g", None).await;
        assert_eq!(
            (got, top),
            (vec![("t".into(), 0, 9, -1, Some("meta".into()), 0)], 0)
        );
        let (got, _) = offsets(&mut c, 1, "alone", Some(("t", 0))).await;
        assert_eq!(got, vec![("t".into(), 0, 12, -1, Some("meta".into()), 0)]);
        let (got, _) = offsets(&mut c, 5, "alone", Some(("t", 0))).await;
        assert_eq!(got, vec![("t".into(), 0, 12, 4, Some("meta".into()), 0)]);
        let (got, _) = offsets(&mut c, 3, "none", Some(("t", 0))).await;
        assert_eq!(got, vec![("t".into(), 0, -1, -1, None, 0)]);
        // every partition of a group that committed none: none (not another group's)
        assert_eq!(offsets(&mut c, 5, "none", None).await, (vec![], 0));
        // a token that reads (or writes) alone reads the group's positions
        let mut ro = Plain::signed_in(at, "reader").await;
        let (got, top) = offsets(&mut ro, 5, "g", None).await;
        assert_eq!((got.len(), top), (1, 0));
        let mut n = Plain::signed_in(at, "neither").await;
        let (got, top) = offsets(&mut n, 5, "g", None).await;
        assert_eq!((got, top), (vec![], GROUP_AUTHORIZATION_FAILED));
        let (got, _) = offsets(&mut n, 2, "g", Some(("t", 0))).await;
        assert_eq!(
            got,
            vec![("t".into(), 0, -1, -1, None, GROUP_AUTHORIZATION_FAILED)]
        );
    }
}

/// Why: a JoinGroup of a second member waits for the first to join again (a rebalance), then
/// both get the round's generation and the leader every subscription; a SyncGroup of a member
/// waits for the leader's assignment; a leader's other assignment for an installed round is
/// refused (StableAssignment); a join that shares no protocol is refused.
#[tokio::test]
async fn a_rebalance_waits_for_every_member() {
    let n = node().await;
    let (_d, at, _) = door(n.addr(), |_| {}).await;
    let join = |id: &str, protocol: &str| {
        let mut b = body(JOIN_GROUP, 0);
        b.string("g");
        b.i32(6000);
        b.string(id);
        b.string("consumer");
        b.array(1);
        b.string(protocol);
        b.nbytes(Some(b"sub"));
        b
    };
    let read = |a: Vec<u8>| {
        let mut r = Rd::new(&a, false);
        let code = r.i16().unwrap();
        let generation = r.i32().unwrap();
        r.string().unwrap();
        let leader = r.string().unwrap();
        let id = r.string().unwrap();
        (code, generation, leader, id, r.array(1).unwrap())
    };
    let mut a = Plain::signed_in(at.kafka, "tenant").await;
    let (_, _, _, id_a, _) = read(a.call(JOIN_GROUP, 0, &join("", "range")).await);
    let at_k = at.kafka;
    let second = tokio::spawn(async move {
        let mut b = Plain::signed_in(at_k, "tenant").await;
        read(b.call(JOIN_GROUP, 0, &join("", "range")).await)
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (code, g, leader, _, members) = read(a.call(JOIN_GROUP, 0, &join(&id_a, "range")).await);
    let (code_b, g_b, leader_b, id_b, members_b) = second.await.unwrap();
    assert_eq!((code, code_b, g, g_b), (0, 0, 2, 2));
    assert_eq!(leader, leader_b);
    assert_eq!(
        members + members_b,
        2,
        "the leader alone gets both subscriptions"
    );
    let mut b = Plain::signed_in(at.kafka, "tenant").await;
    let (code, ..) = read(b.call(JOIN_GROUP, 0, &join("", "roundrobin")).await);
    assert_eq!(code, INCONSISTENT_GROUP_PROTOCOL);
    let sync = |id: &str, assign: &[(&str, &[u8])]| {
        let mut b = body(SYNC_GROUP, 0);
        b.string("g");
        b.i32(2);
        b.string(id);
        b.array(assign.len());
        for (m, data) in assign {
            b.string(m);
            b.nbytes(Some(data));
        }
        b
    };
    let follower = if leader == id_a {
        id_b.clone()
    } else {
        id_a.clone()
    };
    let waiting = tokio::spawn(async move {
        let mut f = Plain::signed_in(at_k, "tenant").await;
        let a = f.call(SYNC_GROUP, 0, &sync(&follower, &[])).await;
        let mut r = Rd::new(&a, false);
        (r.i16().unwrap(), r.bytes().unwrap().to_vec())
    });
    let mut l = a;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (ia, ib) = (id_a.as_str(), id_b.as_str());
    let a1 = l
        .call(SYNC_GROUP, 0, &sync(&leader, &[(ia, b"A"), (ib, b"B")]))
        .await;
    assert_eq!(Rd::new(&a1, false).i16().unwrap(), 0);
    let (code, mine) = waiting.await.unwrap();
    assert_eq!(code, 0);
    assert!(mine == b"A" || mine == b"B");
    let a2 = l
        .call(SYNC_GROUP, 0, &sync(&leader, &[(ia, b"B"), (ib, b"A")]))
        .await;
    assert_eq!(
        Rd::new(&a2, false).i16().unwrap(),
        INVALID_REQUEST,
        "StableAssignment"
    );
}

/// Why (issue #408): a partition is claimed at its first produce, not when its topic is
/// created. Creating a topic claims no partition; the first produce to a partition takes its
/// stream over. Two producers racing for a partition's first use are fenced correctly: one
/// whose takeover another owner at a higher epoch beat is fenced, takes the stream over again
/// above the epoch that fenced it, and its append lands after the other's.
#[tokio::test]
async fn a_partition_is_claimed_at_its_first_produce_not_at_topic_creation() {
    let n = node().await;
    let (d, _, _) = door(n.addr(), |_| {}).await;
    let st = d.tenant("acme/").await.unwrap();
    // creating a topic claims no partition
    assert_eq!(st.set_topic("t", 3).await.unwrap(), 0);
    {
        let map = &st.owners.lock().await.map;
        for p in 0..3 {
            assert!(
                !map.contains_key(&st.part_stream("t", p)),
                "partition {p} claimed at topic creation"
            );
        }
    }
    // the first produce claims its partition; one not produced to stays unclaimed
    let stream = st.part_stream("t", 0);
    assert_eq!(st.append(&stream, &[(1, b"first")]).await.unwrap(), 0);
    assert!(st.owners.lock().await.map.contains_key(&stream));
    assert!(
        !st.owners
            .lock()
            .await
            .map
            .contains_key(&st.part_stream("t", 1)),
        "partition 1 claimed without a produce"
    );
    // two producers racing for the first use of a fresh partition: an external owner takes
    // the stream over at a higher epoch and appends before the listener's first produce.
    // The listener is fenced, takes the stream over above the epoch that fenced it, and its
    // append lands after the other's.
    let fresh = st.part_stream("t", 2);
    let high = u64::MAX / 4;
    let mut other = Owner::takeover(Arc::clone(n.client().mesh()), &fresh, high)
        .await
        .unwrap();
    other.append(&[(1, b"racer")]).await.unwrap();
    drop(other);
    assert_eq!(
        st.append(&fresh, &[(2, b"mine")]).await.unwrap(),
        1,
        "fenced, then above it"
    );
    assert!(st.epochs.load(Ordering::Relaxed) >= high + 2);
}

/// Why (issue #408): two listeners whose first produces to a partition run at once both claim
/// it. Whoever is fenced appends again above the other or is refused: no append answered is
/// lost, stored twice or given another's offset, and none refused as fenced is stored (one cut
/// off by the other's claim may say that its outcome is unknown).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_listeners_racing_for_a_partition_s_first_produce_are_fenced() {
    let n = node().await;
    let (a, _, _) = door(n.addr(), |_| {}).await;
    let (b, _, _) = door(n.addr(), |_| {}).await;
    let (a, b) = (
        a.tenant("acme/").await.unwrap(),
        b.tenant("acme/").await.unwrap(),
    );
    assert_eq!(a.set_topic("t", 16).await.unwrap(), 0);
    for p in 0..16 {
        let stream = a.part_stream("t", p);
        let (x, y) = tokio::join!(
            a.append(&stream, &[(1, b"of a")]),
            b.append(&stream, &[(1, b"of b")])
        );
        a.evict(&stream).await; // (its claim may be the one fenced)
        let held = read_all(&a, &stream).await;
        for (r, data) in [(x, "of a"), (y, "of b")] {
            let at: Vec<u64> = (held.iter().filter(|(_, d)| d == data).map(|h| h.0)).collect();
            match r {
                Ok(seq) => assert_eq!(at, [seq], "{p}: {data}"),
                Err(e) if format!("{e:#}").contains("outcome is unknown") => {
                    assert!(at.len() <= 1, "{p}: {data} stored twice")
                }
                Err(e) => {
                    assert!(format!("{e:#}").contains("fenced"), "{p}: {e:#}");
                    assert!(at.is_empty(), "{p}: {data} refused and stored");
                }
            }
        }
        assert!(!held.is_empty(), "{p}: neither got the partition");
    }
}

/// Why: the listener's claims are bounded (`open_streams`): an idle one goes and its
/// partition's next request takes the stream over again, reading what it holds; an owner that
/// another took over is fenced, and the listener takes the stream over again above it, once;
/// a node restarted under the listener loses the claim, and a read claims again.
#[tokio::test]
async fn claims_are_bounded_fenced_and_claimed_again() {
    let mut n = node().await;
    let (d, _, _) = door(n.addr(), |c| c.open_streams = 2).await;
    let st = d.tenant("acme/").await.unwrap();
    for p in 0..5 {
        let stream = st.part_stream("orders", p);
        assert_eq!(st.append(&stream, &[(1, b"first")]).await.unwrap(), 0);
        assert!(st.owners.lock().await.map.len() <= 2);
    }
    // past the limit the owner used longest ago goes, not one used since
    for round in 0..8 {
        let s = |p: i32| st.part_stream(&format!("lru{round}"), p);
        for p in [0, 1, 0, 2] {
            drop(st.owner_for(&s(p)).await.unwrap());
        }
        let map = &st.owners.lock().await.map;
        assert!(
            map.contains_key(&s(0)) && !map.contains_key(&s(1)),
            "{round}"
        );
    }
    let stream = st.part_stream("orders", 0);
    assert_eq!(st.append(&stream, &[(2, b"next")]).await.unwrap(), 1);
    // owners a request holds stay past the limit
    let held: Vec<_> = futures_join(&st, 3).await;
    assert_eq!(st.owners.lock().await.map.len(), 3);
    drop(held);
    // groups: idle, empty ones go past MAX_GROUPS; one held stays
    let g = st.group("held").await.unwrap();
    {
        let mut live = st.group("live").await.unwrap();
        let p = vec![("range".to_string(), Bytes::from_static(b"s"))];
        live.join("", p, Duration::from_secs(60), crate::clock::now());
    }
    for n in 0..group::MAX_GROUPS - 2 {
        drop(st.group(&format!("idle{n}")).await.unwrap());
    }
    // at the bound: one asked again is kept with every other
    assert_eq!(st.groups.lock().len(), group::MAX_GROUPS);
    drop(st.group("idle0").await.unwrap());
    assert_eq!(st.groups.lock().len(), group::MAX_GROUPS);
    for n in 0..2 * group::MAX_GROUPS {
        drop(st.group(&format!("more{n}")).await.unwrap());
        assert!(st.groups.lock().len() <= group::MAX_GROUPS);
    }
    assert!(st.groups.lock().contains_key("held"));
    assert!(
        !st.group("live").await.unwrap().is_empty(),
        "one with a member stays"
    );
    drop(g);
    assert!(st.group("").await.is_err());
    // another owner, far above the listener's epochs, of a stream the listener holds
    assert_eq!(st.append(&stream, &[(2, b"held")]).await.unwrap(), 2);
    let high = u64::MAX / 4;
    let other = Owner::takeover(Arc::clone(n.client().mesh()), &stream, high)
        .await
        .unwrap();
    drop(other);
    assert_eq!(
        st.append(&stream, &[(3, b"after")]).await.unwrap(),
        3,
        "fenced, then above it"
    );
    let fresh = st.part_stream("orders", 9);
    let other = Owner::takeover(Arc::clone(n.client().mesh()), &fresh, high * 2)
        .await
        .unwrap();
    drop(other);
    assert_eq!(
        st.append(&fresh, &[(1, b"x")]).await.unwrap(),
        0,
        "a first claim fenced"
    );
    // (the next claim is above the one that fenced it, and above the one taken after it)
    assert!(st.epochs.load(Ordering::Relaxed) >= high * 2 + 2);
    // the catalog's owner fenced under a CreateTopics
    assert_eq!(st.set_topic("a", 1).await.unwrap(), 0);
    let meta = st.meta_stream();
    let other = Owner::takeover(Arc::clone(n.client().mesh()), &meta, high * 3)
        .await
        .unwrap();
    drop(other);
    assert_eq!(st.set_topic("b", 1).await.unwrap(), 0);
    assert_eq!(st.set_topic("b", 1).await.unwrap(), TOPIC_ALREADY_EXISTS);
    // the node restarts: a cached claim reads the same log, and appends after it
    let before = read_all(&st, &stream).await;
    n.restart().await;
    assert_eq!(read_all(&st, &stream).await, before);
    assert_eq!(st.append(&stream, &[(4, b"later")]).await.unwrap(), 4);
    // a plain batch of a round fenced by another owner is stored on a newer epoch, once
    let other = Owner::takeover(Arc::clone(n.client().mesh()), &stream, high * 4)
        .await
        .unwrap();
    drop(other);
    let at = st
        .submit(&stream, vec![(5, Bytes::from_static(b"plain"))], None)
        .await;
    assert_eq!(at.unwrap(), Ok((5, true)), "fenced, then above it");
}

/// Owners of `n` partitions of "held", each held as a request holds it.
async fn futures_join(st: &Tenant, n: i32) -> Vec<Arc<Mutex<Owner>>> {
    let mut out = vec![];
    for p in 0..n {
        out.push(st.owner_for(&st.part_stream("held", p)).await.unwrap());
    }
    out
}

async fn read_all(st: &Tenant, stream: &str) -> Vec<(u64, Bytes)> {
    let mut rows = vec![];
    st.replay(stream, |seq, data| {
        rows.push((seq, data));
        Ok(())
    })
    .await
    .unwrap();
    rows
}

/// Why: the catalog and the committed offsets are read back loudly or not at all: an entry
/// that does not parse, or of a version this listener does not know, fails the prefix's
/// requests rather than serving a catalog with a topic missing.
#[tokio::test]
async fn a_damaged_catalog_or_offset_log_is_refused_loudly() {
    let n = node().await;
    let (d, _, _) = door(n.addr(), |_| {}).await;
    let st = d.tenant("acme/").await.unwrap();
    let meta = st.meta_stream();
    let offs = st.offsets_stream();
    let mc = Arc::clone(n.client().mesh());
    let mut o = Owner::takeover(Arc::clone(&mc), &meta, u64::MAX / 4)
        .await
        .unwrap();
    o.append(&[
        (1, br#"{"topic":"a","partitions":2}"#),
        (1, br#"{"topic":"a","partitions":0}"#),
    ])
    .await
    .unwrap();
    let mut o2 = Owner::takeover(Arc::clone(&mc), &offs, u64::MAX / 4)
        .await
        .unwrap();
    o2.append(&[(
        1,
        br#"{"group":"g","topic":"a","partition":0,"offset":5,"version":9}"#,
    )])
    .await
    .unwrap();
    let (d2, _, _) = door(n.addr(), |_| {}).await;
    let e = d2.tenant("acme/").await.err().unwrap();
    assert!(format!("{e:#}").contains("version"), "{e:#}");
    let mut o = Owner::takeover(Arc::clone(&mc), &meta, u64::MAX / 2)
        .await
        .unwrap();
    o.append(&[(1, b"not json")]).await.unwrap();
    let (d3, _, _) = door(n.addr(), |_| {}).await;
    let e = d3.tenant("acme/").await.err().unwrap();
    assert!(format!("{e:#}").contains("does not parse"), "{e:#}");
    // a partition whose producer history does not read is a storage error, never a write
    let part = st.part_stream("p", 0);
    st.append(&st.producer_ids(), &[(1, b"pid")]).await.unwrap();
    st.append(&part, &[(1, b"\x02 not an identity")])
        .await
        .unwrap();
    let id = producer::Identity {
        id: 0,
        epoch: 0,
        seq: 0,
        count: 1,
        digest: [0; 32],
    };
    let queued = st.submit(&part, vec![(1, Bytes::from_static(b"x"))], Some(id));
    assert_eq!(queued.await.unwrap(), Err(KAFKA_STORAGE_ERROR));
    // a record that is not an envelope is answered CORRUPT_MESSAGE, never sent as records
    let part = st.part_stream("t", 0);
    st.set_topic("t", 1).await.unwrap();
    st.append(&part, &[(1, b"junk")]).await.unwrap();
    let f = FetchPart {
        topic: 0,
        p: 0,
        offset: 0,
        max: 1 << 20,
    };
    let admit = Arc::new(Scoped::default());
    let grant = admit.sign_in("tenant").await.unwrap();
    let got = fetch_partition(&st, &admit, &grant, "t", &f, 1 << 20).await;
    assert_eq!((got.code, got.hwm), (CORRUPT_MESSAGE, 1));
    assert!(st.offset_for_timestamp(&part, 0).await.is_err());
}

/// Why: with its node gone the listener answers each request that needs the node with a
/// storage error or a timeout, partition by partition, and keeps the connection: a client
/// retries, and nothing is acknowledged that was not stored.
#[tokio::test]
async fn with_the_node_gone_requests_are_refused_not_acknowledged() {
    let mut n = node().await;
    // (the claims before the stop wait for the node's fsyncs: 200 ms ran out on a busy disk)
    let (_d, at, _) = door(n.addr(), |c| c.rpc_timeout_ms = 2_000).await;
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    let b = create(0, "t", 4, 1, false, false, false);
    assert_eq!(create_code(&mut c, 0, &b).await, 0);
    let (_, pid, _) = init_pid(&mut c, 1, None).await;
    let b = commit_body(2, "g", -1, "", "t", 0, 1);
    assert_eq!(
        commit(&mut c, 2, &b).await,
        0,
        "the offsets' stream claimed"
    );
    let raw = idempotent(&records(1, 0), pid, 0, 0);
    assert_eq!(
        produce_one(&mut c, "t", 1, &raw).await,
        (0, 0),
        "partition 1 claimed"
    );
    let raw = encode_record_batch(0, &records(1, 0)).unwrap();
    assert_eq!(
        produce_one(&mut c, "t", 3, &raw).await,
        (0, 0),
        "partition 3 claimed"
    );
    n.stop().await;
    let raw = encode_record_batch(0, &records(1, 0)).unwrap();
    assert_eq!(
        produce_one(&mut c, "t", 0, &raw).await,
        (REQUEST_TIMED_OUT, -1)
    );
    let raw = idempotent(&records(1, 0), pid, 0, 1);
    assert_eq!(
        produce_one(&mut c, "t", 1, &raw).await,
        (REQUEST_TIMED_OUT, -1)
    );
    // (a partition no produce claimed yet is claimed at this produce, which fails at the
    // claim: the node is gone. A batch with an identity whose stream cannot be claimed is a
    // storage error, not a timeout)
    let raw = idempotent(&records(1, 0), pid, 0, 0);
    assert_eq!(
        produce_one(&mut c, "t", 2, &raw).await.0,
        KAFKA_STORAGE_ERROR
    );
    // (a claim its failed append dropped: no high watermark; a claim held: its own)
    for (p, hwm) in [(2, -1), (3, 1)] {
        let b = fetch_body(4, 0, 1, 1 << 20, "t", &[(p, 0)]);
        let got = fetch(&mut c, 4, &b).await.remove(0);
        assert_eq!((got.0, got.1), (KAFKA_STORAGE_ERROR, hwm), "{p}");
    }
    assert_eq!(
        list(&mut c, 1, "t", 2, -1).await,
        (KAFKA_STORAGE_ERROR, -1, -1)
    );
    assert_eq!(list(&mut c, 1, "t", 2, 5).await.0, KAFKA_STORAGE_ERROR);
    let b = commit_body(2, "g", -1, "", "t", 0, 2);
    assert_eq!(commit(&mut c, 2, &b).await, REQUEST_TIMED_OUT);
    assert_eq!(
        init_pid(&mut c, 1, None).await,
        (KAFKA_STORAGE_ERROR, -1, -1)
    );
    let b = create(0, "u", 1, 1, false, false, false);
    assert_eq!(create_code(&mut c, 0, &b).await, KAFKA_STORAGE_ERROR);
}

/// Why: with `tls` set the listener speaks TLS alone: a client that trusts its certificate is
/// served, and one that speaks in the clear is dropped at the handshake.
#[tokio::test]
async fn with_tls_the_listener_speaks_tls_alone() {
    use tokio_rustls::rustls;
    let n = node().await;
    let dir = tempfile::tempdir().unwrap();
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    std::fs::write(dir.path().join("cert.pem"), cert.cert.pem()).unwrap();
    std::fs::write(dir.path().join("key.pem"), cert.key_pair.serialize_pem()).unwrap();
    let tls = TlsConfig {
        cert: dir.path().join("cert.pem"),
        key: dir.path().join("key.pem"),
        ca: None,
    };
    let (_d, at, _) = door(n.addr(), |c| {
        c.tls = Some(tls);
        c.listen_metrics = None;
        c.advertised_addr = Some("kafka.example:9093".into());
    })
    .await;
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.cert.der().clone()).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let s = TcpStream::connect(at.kafka).await.unwrap();
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let s = tokio_rustls::TlsConnector::from(Arc::new(cfg))
        .connect(name, s)
        .await
        .unwrap();
    let mut c = Conn { s, corr: 0 };
    assert_eq!(c.sign_in("tenant", 1).await, 0);
    let mut b = body(FIND_COORDINATOR, 0);
    b.string("g");
    let a = c.call(FIND_COORDINATOR, 0, &b).await;
    let mut r = Rd::new(&a, false);
    assert_eq!((r.i16().unwrap(), r.i32().unwrap()), (0, 0));
    assert_eq!(
        (r.string().unwrap(), r.i32().unwrap()),
        ("kafka.example".into(), 9093)
    );
    // in the clear: dropped at the handshake, with a TLS alert at most, never an answer
    let mut plain = Plain::connect(at.kafka).await;
    plain
        .s
        .write_all(&[0, 0, 0, 10, 0, 18, 0, 0, 0, 0, 0, 1, 0, 0])
        .await
        .unwrap();
    let mut got = vec![];
    let read = plain.s.read_to_end(&mut got);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), read)
            .await
            .is_ok(),
        "closed"
    );
    assert!(got.first().is_none_or(|b| *b == 0x15), "{got:?}");
}

/// Why: a config that would not confine its clients is refused before the listener starts: no
/// nodes, an empty token, a prefix that reaches past its own name, the nodes' own token.
#[test]
fn a_config_that_would_not_confine_its_clients_is_refused() {
    let at: SocketAddr = "127.0.0.1:1".parse().unwrap();
    config(at).check().unwrap();
    // what an operator gets for each field left out (docs/KAFKA-COMPATIBILITY.md)
    let c = config(at);
    assert_eq!(
        (c.inflight_bytes, c.rpc_timeout_ms, c.max_conns),
        (256 << 20, 1500, 1024)
    );
    assert_eq!(
        (c.body_timeout_ms, c.write_timeout_ms, c.open_streams),
        (30_000, 30_000, 10_000)
    );
    let bad: [fn(&mut Config); 4] = [
        |c| c.nodes.clear(),
        |c| c.token.clear(),
        |c| c.prefix = "acme".into(),
        |c| c.token = c.node_token.clone(),
    ];
    for f in bad {
        let mut c = config(at);
        f(&mut c);
        assert!(c.check().is_err());
    }
    let adv = split_host_port("[::1]:9092", at);
    assert_eq!((adv.host.as_str(), adv.port), ("::1", 9092));
    let adv = split_host_port("", at);
    assert_eq!((adv.host.as_str(), adv.port), ("127.0.0.1", 1));
    assert!(
        Door::open(
            Config {
                nodes: vec!["nope".into()],
                ..config(at)
            },
            Operator {
                token: "t".into(),
                prefix: "p/".into()
            }
        )
        .is_err()
    );
}

/// Why (review): the reader runs ahead of the answerer, so the wait for the request after a
/// sign-in was armed before the sign-in was known: a client signed in that then sat idle for
/// the body timeout was closed as unauthenticated, and its next request over 512 KiB was
/// refused as an unsigned peer's.
#[tokio::test]
async fn a_client_that_signed_in_is_not_held_to_an_unsigned_peers_limits() {
    let n = node().await;
    let (_d, at, _) = door(n.addr(), |c| c.body_timeout_ms = 300).await;
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    tokio::time::sleep(Duration::from_millis(900)).await;
    let b = Wr::new(false);
    let a = c.call(API_VERSIONS, 0, &b).await;
    assert_eq!(
        Rd::new(&a, false).i16().unwrap(),
        0,
        "answered after idling"
    );
}

/// Why: the cell caps a batch at about half a segment (`Core::batch_most`), which with small
/// segments is under the listener's own `MAX_RECORDS_BYTES`. The cell refuses the batch as
/// `Malformed`, and the door answers that refusal as `MESSAGE_TOO_LARGE`, an honest refusal,
/// not `REQUEST_TIMED_OUT`, which a client retries.
#[tokio::test]
async fn a_batch_over_the_cell_s_segment_limit_is_message_too_large() {
    // (1 MiB segments: the cell's `batch_most` is about 512 KiB, under `MAX_RECORDS_BYTES`)
    let n = node_with(1 << 20).await;
    let (_d, at, _) = door(n.addr(), |_| {}).await;
    let mut c = Plain::signed_in(at.kafka, "tenant").await;
    assert_eq!(
        create_code(&mut c, 0, &create(0, "t", 1, 1, false, false, false)).await,
        0
    );
    // (1 MiB: over the cell's ~512 KiB limit, under the listener's 4 MiB `MAX_RECORDS_BYTES`)
    let raw = big(0, 1 << 20);
    assert!(
        raw.len() < MAX_RECORDS_BYTES,
        "under the listener's own limit: {}",
        raw.len()
    );
    assert_eq!(
        produce_one(&mut c, "t", 0, &raw).await,
        (MESSAGE_TOO_LARGE, -1)
    );
}

/// Why: batches that wait are appended as one (a group commit), and each may be within what the
/// node takes while the round is not. The refusal is then the round's, not theirs: told
/// `MESSAGE_TOO_LARGE`, which no client retries, a producer would drop records the node takes.
/// Each is answered as if it had come alone: only one too large by itself is refused.
#[tokio::test]
async fn a_round_too_large_is_appended_a_batch_at_a_time() {
    let n = node_with(1 << 20).await;
    let (d, _, _) = door(n.addr(), |_| {}).await;
    let st = d.tenant("acme/").await.unwrap();
    let (fits, large) = (400 << 10, 1 << 20);
    let id = |seq| crate::producer::Identity {
        id: 7,
        epoch: 0,
        seq,
        count: 1,
        digest: [seq as u8; 32],
    };
    let all: [(&str, &[usize], bool, &[Stored]); 2] = [
        (
            "plain",
            &[fits, large, fits, fits],
            false,
            &[
                Ok((0, true)),
                Err(MESSAGE_TOO_LARGE),
                Ok((1, true)),
                Ok((2, true)),
            ],
        ),
        (
            "idempotent",
            &[fits, fits, fits],
            true,
            &[Ok((0, true)), Ok((1, true)), Ok((2, true))],
        ),
    ];
    for (topic, sizes, idem, want) in all {
        let stream = st.part_stream(topic, 0);
        // (queued with no await between them: the drain takes them in one round)
        let told: Vec<_> = (sizes.iter().enumerate())
            .map(|(i, &len)| {
                let e = vec![(1, Bytes::from(vec![9u8; len]))];
                st.submit(&stream, e, idem.then(|| id(i as i32)))
            })
            .collect();
        for (i, (rx, want)) in told.into_iter().zip(want).enumerate() {
            assert_eq!(rx.await.unwrap(), *want, "{topic} {i}");
        }
    }
}
