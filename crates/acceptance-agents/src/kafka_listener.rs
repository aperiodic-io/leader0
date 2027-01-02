//! features/kafka-listener.feature: the experimental Kafka listener (`leader0-kafka`, crates/kafka), a
//! process of its own beside the nodes, as a Kafka client library (rskafka) uses it over TCP.
//! What rskafka cannot send (a damaged batch, a transactional or an idempotent producer's
//! request, a request over the limit) goes as raw Kafka frames, built with the listener's own
//! encoder where a batch is needed.
use super::*;
use bytes::{Buf, BufMut, BytesMut};
use rskafka::chrono::{TimeZone, Utc};
use rskafka::client::partition::{Compression, OffsetAt, UnknownTopicHandling};
use rskafka::client::{Client, ClientBuilder, Credentials, SaslConfig};
use rskafka::record::Record;
use std::collections::{BTreeMap, HashMap};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// The Kafka listener's binary: `LEADER0_KAFKA_BIN`, else `leader0-kafka` beside the node's.
pub fn kafka_bin() -> &'static Path {
    static BIN: LazyLock<PathBuf> = LazyLock::new(|| {
        std::env::var_os("LEADER0_KAFKA_BIN")
            .map_or_else(|| node_bin().with_file_name("leader0-kafka"), PathBuf::from)
    });
    &BIN
}

/// A scenario's listeners, by tenant: each one's process, its port, its metrics' port and its
/// config file; and an idempotent producer's id. The processes are killed with the World.
#[derive(Default)]
pub struct Kafka {
    listeners: HashMap<String, Listener>,
    pid: Option<i64>,
    /// A pipelined run's answers: the first time, and sent again.
    first: Vec<(i32, i16, i64)>,
    again: Vec<(i32, i16, i64)>,
    /// The records answered as stored while a node was killed: their offsets and their values.
    acked: Vec<(i64, Vec<u8>)>,
}

struct Listener {
    child: Option<Child>,
    port: u16,
    metrics: u16,
    file: PathBuf,
    log: PathBuf,
}

impl Drop for Kafka {
    fn drop(&mut self) {
        for l in self.listeners.values_mut() {
            if let Some(mut c) = l.child.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }
}

fn kafka(w: &mut Mesh) -> &mut Kafka {
    w.ext.get::<Kafka>()
}

fn port(w: &Mesh, tenant: &str) -> u16 {
    let k = w.ext.peek::<Kafka>().expect("a Kafka listener");
    k.listeners
        .get(tenant)
        .or_else(|| k.listeners.values().next())
        .expect("a listener")
        .port
}

/// Starts the listener of `l` and waits until it takes connections.
async fn spawn(l: &mut Listener) {
    assert!(
        kafka_bin().is_file(),
        "{:?} is not built: cargo build -p leader0-kafka",
        kafka_bin()
    );
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&l.log)
        .unwrap();
    let child = Command::new(kafka_bin())
        .arg(&l.file)
        .env("RUST_LOG", "warn")
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .expect("spawn the Kafka listener");
    l.child = Some(child);
    let deadline = Instant::now() + Duration::from_secs(30);
    while tokio::net::TcpStream::connect(("127.0.0.1", l.port))
        .await
        .is_err()
    {
        assert!(
            Instant::now() < deadline,
            "the Kafka listener does not listen"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Writes a listener's config for `tenant` (token `tok-{tenant}`, prefix `prefix`), with
/// `more` set in it, and starts it.
async fn listener(w: &mut Mesh, tenant: &str, prefix: &str, more: serde_json::Value) {
    let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
    let metrics = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
    let mut cfg = serde_json::json!({
        "listen": format!("127.0.0.1:{port}"),
        "listen_metrics": format!("127.0.0.1:{metrics}"),
        "nodes": w.addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "node_token": w.token,
        "token": format!("tok-{tenant}"),
        "prefix": prefix,
    });
    for (k, v) in more.as_object().unwrap() {
        cfg[k] = v.clone();
    }
    let file = w.root().join(format!("kafka-{tenant}.json"));
    std::fs::write(&file, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
    let log = w.root().join(format!("kafka-{tenant}.log"));
    let mut l = Listener {
        child: None,
        port,
        metrics,
        file,
        log,
    };
    spawn(&mut l).await;
    kafka(w).listeners.insert(tenant.to_string(), l);
}

#[given(regex = r#"^a Kafka listener where tenant "(\w+)" holds a token for "([\w/]+)"$"#)]
async fn kafka_listener(w: &mut Mesh, tenant: String, prefix: String) {
    listener(w, &tenant, &prefix, serde_json::json!({})).await;
}

#[given("a Kafka listener with a 4096 byte request budget")]
async fn limited_listener(w: &mut Mesh) {
    let more = serde_json::json!({"inflight_bytes": 4096});
    listener(w, "acme", "acme/", more).await;
}

#[when("the Kafka listener is killed and restarted")]
async fn restart_listener(w: &mut Mesh) {
    for l in kafka(w).listeners.values_mut() {
        if let Some(mut c) = l.child.take() {
            let _ = c.kill(); // SIGKILL
            let _ = c.wait();
        }
        spawn(l).await;
    }
}

#[then(regex = r#"^the Kafka listener's log says "([^"]+)"$"#)]
async fn listener_log_says(w: &mut Mesh, what: String) {
    let k = w.ext.peek::<Kafka>().unwrap();
    let logs: String = (k.listeners.values())
        .map(|l| std::fs::read_to_string(&l.log).unwrap_or_default())
        .collect();
    assert!(
        logs.contains(&what),
        "{what:?} not in the listener's log:\n{logs}"
    );
}

/// The records the scenarios produce: a key and a binary value with two headers (one empty),
/// no key, a tombstone (no value), and a large compressible value with a binary key.
fn sample() -> Vec<Record> {
    let at = |i: i64| Utc.timestamp_millis_opt(1_700_000_000_000 + i).unwrap();
    let headers = |h: &[(&str, &[u8])]| -> BTreeMap<String, Vec<u8>> {
        h.iter().map(|(k, v)| (k.to_string(), v.to_vec())).collect()
    };
    vec![
        Record {
            key: Some(b"k-0".to_vec()),
            value: Some((0..=255u8).collect()),
            headers: headers(&[("trace", b"abc"), ("empty", b"")]),
            timestamp: at(0),
        },
        Record {
            key: None,
            value: Some(b"no key".to_vec()),
            headers: BTreeMap::new(),
            timestamp: at(1),
        },
        Record {
            key: Some(b"tomb".to_vec()),
            value: None,
            headers: BTreeMap::new(),
            timestamp: at(2),
        },
        Record {
            key: Some(vec![0, 0xff, 0]),
            value: Some(b"leader0 ".repeat(10_000)),
            headers: headers(&[("bin", &[0, 1, 2])]),
            timestamp: at(3),
        },
    ]
}

fn codec(name: &str) -> Compression {
    match name {
        "no" => Compression::NoCompression,
        "gzip" => Compression::Gzip,
        "snappy" => Compression::Snappy,
        "lz4" => Compression::Lz4,
        "zstd" => Compression::Zstd,
        _ => panic!("no codec {name}"),
    }
}

/// A Kafka client library signed in as `tenant` with `password`, retrying for 20 s at most.
async fn library(
    w: &Mesh,
    tenant: &str,
    password: &str,
) -> Result<Client, rskafka::client::error::Error> {
    ClientBuilder::new(vec![format!("127.0.0.1:{}", port(w, tenant))])
        .sasl_config(SaslConfig::Plain(Credentials::new(
            tenant.into(),
            password.into(),
        )))
        .backoff_config(rskafka::BackoffConfig {
            deadline: Some(Duration::from_secs(20)),
            ..Default::default()
        })
        .build()
        .await
}

async fn client(w: &Mesh, tenant: &str) -> Client {
    library(w, tenant, &format!("tok-{tenant}")).await.unwrap()
}

async fn partition(
    w: &Mesh,
    tenant: &str,
    topic: &str,
    p: i32,
) -> rskafka::client::partition::PartitionClient {
    let c = client(w, tenant).await;
    c.partition_client(topic, p, UnknownTopicHandling::Error)
        .await
        .unwrap()
}

/// Every record of the partition from offset 0 to its end.
async fn read_all(w: &Mesh, tenant: &str, topic: &str, p: i32) -> Vec<(i64, Record)> {
    let pc = partition(w, tenant, topic, p).await;
    let end = pc.get_offset(OffsetAt::Latest).await.unwrap();
    let mut got = vec![];
    while (got.len() as i64) < end {
        let (recs, _) = pc
            .fetch_records(got.len() as i64, 1..16 << 20, 1_000)
            .await
            .unwrap();
        assert!(!recs.is_empty(), "no progress at {}", got.len());
        got.extend(recs.into_iter().map(|r| (r.offset, r.record)));
    }
    got
}

fn assert_sample(got: Vec<(i64, Record)>) {
    let want: Vec<(i64, Record)> = sample()
        .into_iter()
        .enumerate()
        .map(|(i, r)| (i as i64, r))
        .collect();
    assert_eq!(
        got, want,
        "the sample records, byte for byte, at offsets from 0"
    );
}

async fn rpc(
    sock: &mut tokio::net::TcpStream,
    key: i16,
    version: i16,
    corr: i32,
    body: &[u8],
) -> bytes::Bytes {
    let mut req = BytesMut::new();
    req.put_i16(key);
    req.put_i16(version);
    req.put_i32(corr);
    req.put_i16(10);
    req.put_slice(b"acceptance");
    req.put_slice(body);
    sock.write_all(&(req.len() as i32).to_be_bytes())
        .await
        .unwrap();
    sock.write_all(&req).await.unwrap();
    let mut len = [0u8; 4];
    sock.read_exact(&mut len).await.unwrap();
    let mut resp = vec![0u8; i32::from_be_bytes(len) as usize];
    sock.read_exact(&mut resp).await.unwrap();
    let mut b = bytes::Bytes::from(resp);
    assert_eq!(b.get_i32(), corr);
    b
}

fn put_str(b: &mut BytesMut, s: &str) {
    b.put_i16(s.len() as i16);
    b.put_slice(s.as_bytes());
}

fn skip_str(r: &mut bytes::Bytes) {
    let l = r.get_i16();
    r.advance(l.max(0) as usize);
}

/// A connection to `tenant`'s listener signed in over SASL/PLAIN with `token` (handshake v1,
/// authenticate v1), and the error code of the authentication.
async fn signed_in(w: &Mesh, tenant: &str, token: &str) -> (tokio::net::TcpStream, i16) {
    let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", port(w, tenant)))
        .await
        .unwrap();
    let mut hs = BytesMut::new();
    put_str(&mut hs, "PLAIN");
    let mut r = rpc(&mut sock, 17, 1, 1, &hs).await;
    assert_eq!(r.get_i16(), 0, "SaslHandshake PLAIN");
    let auth = [&b"\0user\0"[..], token.as_bytes()].concat();
    let mut ab = BytesMut::new();
    ab.put_i32(auth.len() as i32);
    ab.put_slice(&auth);
    let mut r = rpc(&mut sock, 36, 1, 2, &ab).await;
    let err = r.get_i16();
    (sock, err)
}

async fn tenant_conn(w: &Mesh, tenant: &str) -> tokio::net::TcpStream {
    let (sock, err) = signed_in(w, tenant, &format!("tok-{tenant}")).await;
    assert_eq!(err, 0);
    sock
}

/// Produce v3 of `records` (a record set) to one partition, with `txn` as its transactional id:
/// the partition's (error code, base offset).
async fn produce_result(
    w: &Mesh,
    tenant: &str,
    topic: &str,
    p: i32,
    txn: Option<&str>,
    records: &[u8],
) -> (i16, i64) {
    let mut sock = tenant_conn(w, tenant).await;
    produce_on(&mut sock, topic, p, txn, records).await
}

/// `produce_result`, on a connection that is signed in.
async fn produce_on(
    sock: &mut tokio::net::TcpStream,
    topic: &str,
    p: i32,
    txn: Option<&str>,
    records: &[u8],
) -> (i16, i64) {
    let mut pb = BytesMut::new();
    match txn {
        Some(t) => put_str(&mut pb, t),
        None => pb.put_i16(-1),
    }
    pb.put_i16(-1);
    pb.put_i32(5000);
    pb.put_i32(1);
    put_str(&mut pb, topic);
    pb.put_i32(1);
    pb.put_i32(p);
    pb.put_i32(records.len() as i32);
    pb.put_slice(records);
    let mut r = rpc(sock, 0, 3, 4, &pb).await;
    assert_eq!(r.get_i32(), 1);
    skip_str(&mut r);
    assert_eq!(r.get_i32(), 1);
    assert_eq!(r.get_i32(), p);
    (r.get_i16(), r.get_i64())
}

fn listener_records(n: usize) -> Vec<leader0_kafka::KafkaRecord> {
    (0..n)
        .map(|i| leader0_kafka::KafkaRecord {
            offset: i as i64,
            timestamp_ms: 1_700_000_000_000 + i as i64,
            key: Some(bytes::Bytes::from(format!("k-{i}"))),
            value: Some(bytes::Bytes::from("v".repeat(1000))),
            headers: vec![],
        })
        .collect()
}

/// Sets a record batch's CRC-32C again after a change to the bytes it covers.
fn reseal(batch: &mut [u8]) {
    let crc = crc32c::crc32c(&batch[21..]);
    batch[17..21].copy_from_slice(&crc.to_be_bytes());
}

#[when(
    regex = r#"^a Kafka client for tenant "(\w+)" creates topic "([^"]+)" with (\d+) partitions$"#
)]
async fn create_topic(w: &mut Mesh, tenant: String, topic: String, parts: i32) {
    let c = client(w, &tenant).await;
    c.controller_client()
        .unwrap()
        .create_topic(&topic, parts, 1, 5_000)
        .await
        .unwrap();
}

#[when(
    regex = r#"^the Kafka client for tenant "(\w+)" produces the sample records to "([^"]+)" partition (\d+) with (\w+) compression$"#
)]
async fn produce_sample(w: &mut Mesh, tenant: String, topic: String, p: i32, name: String) {
    let pc = partition(w, &tenant, &topic, p).await;
    let offsets = pc.produce(sample(), codec(&name)).await.unwrap();
    assert_eq!(offsets, (0..sample().len() as i64).collect::<Vec<_>>());
}

#[then(
    regex = r#"^the Kafka client for tenant "(\w+)" reads the sample records back from "([^"]+)" partition (\d+) byte for byte$"#
)]
async fn read_sample(w: &mut Mesh, tenant: String, topic: String, p: i32) {
    assert_sample(read_all(w, &tenant, &topic, p).await);
}

/// One record a request, one request after another on one connection. That client waits for nothing
/// but an answer, so the kill, which runs while it waits, lands with a Produce in flight.
/// It ends once 20 records sent after the kill are acknowledged: another node leads.
#[when(
    regex = r#"^the node that leads is killed while the Kafka client for tenant "(\w+)" produces to "([^"]+)" partition (\d+)$"#
)]
async fn leader_killed_mid_produce(w: &mut Mesh, tenant: String, topic: String, p: i32) {
    let led = drain::leader(w).await;
    let mut sock = tenant_conn(w, &tenant).await;
    let killed = AtomicBool::new(false);
    let produce = async {
        let (mut acked, mut before, mut after) = (vec![], 0, 0);
        let until = Instant::now() + Duration::from_secs(60);
        for i in 0.. {
            let since = killed.load(Ordering::Relaxed);
            let value = format!("v-{i}").into_bytes();
            let rec = leader0_kafka::KafkaRecord {
                offset: 0,
                timestamp_ms: 1_700_000_000_000,
                key: None,
                value: Some(value.clone().into()),
                headers: vec![],
            };
            let records = leader0_kafka::encode_record_batch(0, &[rec]).unwrap();
            // (one refused is not sent again: it may be stored, and nothing was promised of it)
            let (code, at) = produce_on(&mut sock, &topic, p, None, &records).await;
            if code == 0 {
                acked.push((at, value));
                *(if since { &mut after } else { &mut before }) += 1;
            }
            if after == 20 {
                break;
            }
            assert!(
                Instant::now() < until,
                "{after} acknowledged after the kill, the last answer {code}"
            );
        }
        assert!(before > 0, "nothing acknowledged before the kill");
        acked
    };
    let kill = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        w.kill(led);
        killed.store(true, Ordering::Relaxed);
    };
    let (acked, ()) = tokio::join!(produce, kill);
    kafka(w).acked = acked;
}

#[then(
    regex = r#"^every record the Kafka client for tenant "(\w+)" was told is stored is in "([^"]+)" partition (\d+) at its offset$"#
)]
async fn acked_are_held(w: &mut Mesh, tenant: String, topic: String, p: i32) {
    let held: HashMap<i64, Option<Vec<u8>>> = (read_all(w, &tenant, &topic, p).await)
        .into_iter()
        .map(|(at, r)| (at, r.value))
        .collect();
    let acked = std::mem::take(&mut kafka(w).acked);
    assert!(!acked.is_empty());
    for (at, value) in acked {
        assert_eq!(held.get(&at), Some(&Some(value)), "offset {at}");
    }
}

#[then(regex = r#"^"([^"]+)" partition (\d+) of tenant "(\w+)" ends at the sample records$"#)]
async fn ends_at_sample(w: &mut Mesh, topic: String, p: i32, tenant: String) {
    assert_sample(read_all(w, &tenant, &topic, p).await);
}

#[then(regex = r#"^"([^"]+)" partition (\d+) of tenant "(\w+)" holds 0 records$"#)]
async fn holds_none(w: &mut Mesh, topic: String, p: i32, tenant: String) {
    let pc = partition(w, &tenant, &topic, p).await;
    assert_eq!(pc.get_offset(OffsetAt::Latest).await.unwrap(), 0);
}

#[when(
    regex = r#"^a Kafka client for tenant "(\w+)" produces one record of (\d+) MiB to each of the (\d+) partitions of "([^"]+)" in one request$"#
)]
async fn produce_to_each(w: &mut Mesh, tenant: String, mib: usize, parts: i32, topic: String) {
    let big = leader0_kafka::KafkaRecord {
        offset: 0,
        timestamp_ms: 1_700_000_000_000,
        key: None,
        value: Some(bytes::Bytes::from(vec![7u8; mib << 20])),
        headers: vec![],
    };
    let records = leader0_kafka::encode_record_batch(0, &[big]).unwrap();
    let mut sock = tenant_conn(w, &tenant).await;
    let mut pb = BytesMut::new();
    pb.put_i16(-1);
    pb.put_i16(-1);
    pb.put_i32(5000);
    pb.put_i32(1);
    put_str(&mut pb, &topic);
    pb.put_i32(parts);
    for p in 0..parts {
        pb.put_i32(p);
        pb.put_i32(records.len() as i32);
        pb.put_slice(&records);
    }
    assert!(
        pb.len() > 8 << 20,
        "a request past what the listener once read"
    );
    let mut r = rpc(&mut sock, 0, 3, 4, &pb).await;
    assert_eq!(r.get_i32(), 1);
    skip_str(&mut r);
    assert_eq!(r.get_i32(), parts);
    for p in 0..parts {
        assert_eq!(r.get_i32(), p);
        assert_eq!(r.get_i16(), 0, "partition {p} stored");
        assert_eq!(r.get_i64(), 0, "base offset");
        assert_eq!(r.get_i64(), -1, "log append time: CreateTime");
    }
}

#[when(
    regex = r#"^a Kafka client for tenant "(\w+)" produces (\d+) records of (\d+) MiB to "([^"]+)" partition (\d+)$"#
)]
async fn produce_big(w: &mut Mesh, tenant: String, n: usize, mib: usize, topic: String, p: i32) {
    let pc = partition(w, &tenant, &topic, p).await;
    for _ in 0..n {
        let big = Record {
            key: None,
            value: Some(vec![7u8; mib << 20]),
            headers: BTreeMap::new(),
            timestamp: Utc.timestamp_millis_opt(1_700_000_000_000).unwrap(),
        };
        pc.produce(vec![big], Compression::NoCompression)
            .await
            .unwrap();
    }
}

#[then(regex = r#"^"([^"]+)" partition (\d+) of tenant "(\w+)" holds (\d+) records of (\d+) MiB$"#)]
async fn holds_big(w: &mut Mesh, topic: String, p: i32, tenant: String, n: usize, mib: usize) {
    let got = read_all(w, &tenant, &topic, p).await;
    assert_eq!(got.len(), n);
    for (i, (offset, r)) in got.iter().enumerate() {
        assert_eq!(*offset, i as i64);
        assert_eq!(r.value.as_ref().map(Vec::len), Some(mib << 20));
    }
}

#[then(
    regex = r#"^a damaged (\w+) batch from tenant "(\w+)" to "([^"]+)" partition (\d+) is refused as corrupt$"#
)]
async fn damaged_batch(w: &mut Mesh, name: String, tenant: String, topic: String, p: i32) {
    use leader0_kafka::{Compression as C, encode_record_batch_with_codec};
    let c = match &name[..] {
        "gzip" => C::Gzip,
        "snappy" => C::Snappy,
        "lz4" => C::Lz4,
        "zstd" => C::Zstd,
        _ => panic!("no codec {name}"),
    };
    // the compressed payload cut short by 8 bytes (past gzip's trailer, lz4's end mark), under a
    // length and a CRC that agree with it: only the decompression can tell
    let mut b = encode_record_batch_with_codec(0, &listener_records(4), c)
        .unwrap()
        .to_vec();
    b.truncate(b.len() - 8);
    let len = i32::from_be_bytes(b[8..12].try_into().unwrap()) - 8;
    b[8..12].copy_from_slice(&len.to_be_bytes());
    reseal(&mut b);
    let got = produce_result(w, &tenant, &topic, p, None, &b).await;
    assert_eq!(got.0, 2, "CORRUPT_MESSAGE");
}

#[when(
    regex = r#"^the Kafka client for tenant "(\w+)" commits offset (\d+) for group "([^"]+)" on "([^"]+)" partition (\d+)$"#
)]
async fn commit_offset(
    w: &mut Mesh,
    tenant: String,
    offset: i64,
    group: String,
    topic: String,
    p: i32,
) {
    let mut sock = tenant_conn(w, &tenant).await;
    // OffsetCommit v2 as a standalone consumer commits: generation -1, no member
    let mut cb = BytesMut::new();
    put_str(&mut cb, &group);
    cb.put_i32(-1);
    put_str(&mut cb, "");
    cb.put_i64(-1);
    cb.put_i32(1);
    put_str(&mut cb, &topic);
    cb.put_i32(1);
    cb.put_i32(p);
    cb.put_i64(offset);
    cb.put_i16(-1);
    let mut r = rpc(&mut sock, 8, 2, 5, &cb).await;
    assert_eq!(r.get_i32(), 1);
    skip_str(&mut r);
    assert_eq!((r.get_i32(), r.get_i32()), (1, p));
    assert_eq!(r.get_i16(), 0, "OffsetCommit failed");
}

#[then(
    regex = r#"^the Kafka client for tenant "(\w+)" sees committed offset (\d+) for group "([^"]+)" on "([^"]+)" partition (\d+)$"#
)]
async fn offset_fetch(
    w: &mut Mesh,
    tenant: String,
    want: i64,
    group: String,
    topic: String,
    p: i32,
) {
    let mut sock = tenant_conn(w, &tenant).await;
    let mut of = BytesMut::new();
    put_str(&mut of, &group);
    of.put_i32(1);
    put_str(&mut of, &topic);
    of.put_i32(1);
    of.put_i32(p);
    let mut r = rpc(&mut sock, 9, 1, 7, &of).await;
    assert_eq!(r.get_i32(), 1);
    skip_str(&mut r);
    assert_eq!((r.get_i32(), r.get_i32()), (1, p));
    assert_eq!(r.get_i64(), want);
}

#[then(
    regex = r#"^an unauthenticated Kafka client is answered ApiVersions and refused Metadata by the Kafka listener$"#
)]
async fn unauthenticated(w: &mut Mesh) {
    let mut sock = tokio::net::TcpStream::connect(("127.0.0.1", port(w, "")))
        .await
        .unwrap();
    let mut r = rpc(&mut sock, 18, 0, 1, &[]).await;
    assert_eq!(r.get_i16(), 0, "ApiVersions is served before SASL");
    // Metadata v0, all topics: the listener closes the connection
    let mut req = BytesMut::new();
    req.put_i16(3);
    req.put_i16(0);
    req.put_i32(2);
    put_str(&mut req, "anon");
    req.put_i32(-1);
    sock.write_all(&(req.len() as i32).to_be_bytes())
        .await
        .unwrap();
    sock.write_all(&req).await.unwrap();
    let mut probe = [0u8; 4];
    assert!(
        sock.read_exact(&mut probe).await.is_err(),
        "closed without an answer"
    );
}

#[when(regex = r#"^a Kafka client with a wrong token is refused SASL/PLAIN authentication$"#)]
#[then(regex = r#"^a Kafka client with a wrong token is refused SASL/PLAIN authentication$"#)]
async fn wrong_token(w: &mut Mesh) {
    let (_, err) = signed_in(w, "", "wrong-token").await;
    assert_eq!(err, 58, "SASL_AUTHENTICATION_FAILED");
}

#[then(regex = r#"^a Kafka client library with a wrong token cannot connect$"#)]
async fn library_wrong_token(w: &mut Mesh) {
    let e = library(w, "acme", "wrong-token")
        .await
        .expect_err("refused");
    assert!(format!("{e:?}").to_lowercase().contains("sasl"), "{e:?}");
}

#[then(regex = r#"^the Kafka client for tenant "(\w+)" does not see topic "([^"]+)"$"#)]
async fn does_not_see(w: &mut Mesh, tenant: String, topic: String) {
    let topics = client(w, &tenant).await.list_topics().await.unwrap();
    assert!(topics.iter().all(|t| t.name != topic), "{topics:?}");
}

#[then(
    regex = r#"^the Kafka client for tenant "(\w+)" is told "([^"]+)" partition (\d+) does not exist$"#
)]
async fn told_unknown(w: &mut Mesh, tenant: String, topic: String, p: i32) {
    let c = client(w, &tenant).await;
    let got = match c
        .partition_client(&topic, p, UnknownTopicHandling::Error)
        .await
    {
        Err(e) => format!("{e:?}"),
        Ok(pc) => format!(
            "{:?}",
            pc.get_offset(OffsetAt::Latest).await.expect_err("refused")
        ),
    };
    assert!(got.contains("UnknownTopicOrPartition"), "{got}");
}

#[then(
    regex = r#"^a Kafka request of (\d+) MiB from tenant "(\w+)" is refused and its connection closed$"#
)]
async fn oversized_request(w: &mut Mesh, mib: usize, tenant: String) {
    let mut sock = tenant_conn(w, &tenant).await;
    sock.write_all(&((mib << 20) as i32).to_be_bytes())
        .await
        .unwrap();
    let _ = sock.write_all(&[0u8; 64]).await;
    let mut probe = [0u8; 4];
    let read = tokio::time::timeout(Duration::from_secs(5), sock.read_exact(&mut probe)).await;
    assert!(
        matches!(read, Ok(Err(_))),
        "closed without an answer: {read:?}"
    );
}

#[then(
    regex = r#"^a record of (\d+) MiB from tenant "(\w+)" to "([^"]+)" partition (\d+) is refused as too large$"#
)]
async fn oversized_record(w: &mut Mesh, mib: usize, tenant: String, topic: String, p: i32) {
    let pc = partition(w, &tenant, &topic, p).await;
    let big = Record {
        key: None,
        value: Some(vec![7u8; mib << 20]),
        headers: BTreeMap::new(),
        timestamp: Utc.timestamp_millis_opt(1_700_000_000_000).unwrap(),
    };
    let e = pc
        .produce(vec![big], Compression::NoCompression)
        .await
        .expect_err("refused");
    assert!(format!("{e:?}").contains("MessageTooLarge"), "{e:?}");
}

#[then(
    regex = r#"^a Kafka client for tenant "(\w+)" asking for a transactional producer id is refused with error (\d+)$"#
)]
async fn transactional_init(w: &mut Mesh, tenant: String, code: i16) {
    let mut sock = tenant_conn(w, &tenant).await;
    // InitProducerId v1: transactional id, timeout
    let mut b = BytesMut::new();
    put_str(&mut b, "txn-1");
    b.put_i32(60_000);
    let mut r = rpc(&mut sock, 22, 1, 3, &b).await;
    let _throttle = r.get_i32();
    assert_eq!(r.get_i16(), code);
}

#[then(
    regex = r#"^a transactional produce from tenant "(\w+)" to "([^"]+)" partition (\d+) is refused with error (\d+)$"#
)]
async fn transactional_produce(w: &mut Mesh, tenant: String, topic: String, p: i32, code: i16) {
    let b = leader0_kafka::encode_record_batch(0, &listener_records(1)).unwrap();
    let got = produce_result(w, &tenant, &topic, p, Some("txn-1"), &b).await;
    assert_eq!(got.0, code);
}

#[then(
    regex = r#"^an idempotent batch from tenant "(\w+)" to "([^"]+)" partition (\d+) is refused with error (\d+)$"#
)]
async fn idempotent_produce(w: &mut Mesh, tenant: String, topic: String, p: i32, code: i16) {
    let mut b = leader0_kafka::encode_record_batch(0, &listener_records(1))
        .unwrap()
        .to_vec();
    // producerId 42, epoch 0, base sequence 0 (bytes 43..57 of the batch)
    b[43..51].copy_from_slice(&42i64.to_be_bytes());
    b[51..53].copy_from_slice(&0i16.to_be_bytes());
    b[53..57].copy_from_slice(&0i32.to_be_bytes());
    reseal(&mut b);
    assert_eq!(
        produce_result(w, &tenant, &topic, p, None, &b).await.0,
        code
    );
}

#[then(regex = r#"^the Kafka listener's /metrics counts at least (\d+) of (\S+)$"#)]
async fn listener_metrics(w: &mut Mesh, least: u64, series: String) {
    let k = w.ext.peek::<Kafka>().unwrap();
    let metrics = k.listeners.values().next().unwrap().metrics;
    let mut s = tokio::net::TcpStream::connect(("127.0.0.1", metrics))
        .await
        .unwrap();
    s.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").await.unwrap();
    let mut body = String::new();
    s.read_to_string(&mut body).await.unwrap();
    let n: u64 = body
        .lines()
        .find_map(|l| l.strip_prefix(&format!("{series} ")))
        .unwrap_or_else(|| panic!("no {series} in {body}"))
        .trim()
        .parse()
        .unwrap();
    assert!(n >= least, "{series} = {n}: {body}");
}

#[then("Kafka refuses a topic requiring three in-sync replicas")]
async fn refuse_isr(w: &mut Mesh) {
    let mut s = tenant_conn(w, "acme").await;
    let mut b = BytesMut::new();
    b.put_i32(1);
    put_str(&mut b, "orders");
    b.put_i32(1);
    b.put_i16(1);
    b.put_i32(0);
    b.put_i32(1);
    put_str(&mut b, "min.insync.replicas");
    put_str(&mut b, "3");
    b.put_i32(5000);
    let mut r = rpc(&mut s, 19, 0, 3, &b).await;
    assert_eq!(r.get_i32(), 1);
    skip_str(&mut r);
    assert_eq!(r.get_i16(), 40, "INVALID_CONFIG");
}

#[then("Kafka refuses deletion of orders")]
async fn refuse_delete(w: &mut Mesh) {
    let mut s = tenant_conn(w, "acme").await;
    let mut b = BytesMut::new();
    b.put_i32(1);
    put_str(&mut b, "orders");
    b.put_i32(5000);
    let mut r = rpc(&mut s, 20, 0, 3, &b).await;
    assert_eq!(r.get_i32(), 1);
    skip_str(&mut r);
    assert_eq!(r.get_i16(), 73, "TOPIC_DELETION_DISABLED");
}

#[when(regex = r#"^the coordinator of "([^"]+)" restarts$"#)]
async fn restart_coordinator(w: &mut Mesh, stream: String) {
    // (`Owner::takeover` dials the node at the hash of the stream's name first)
    let i = xxhash_rust::xxh3::xxh3_64(stream.as_bytes()) as usize % w.addrs.len();
    w.kill(i);
    start(w, i).await;
}

#[when("the second partition of a Kafka produce request is truncated")]
async fn truncated_partition(w: &mut Mesh) {
    let mut s = tenant_conn(w, "acme").await;
    let mut b = BytesMut::new();
    b.put_i16(0);
    b.put_i16(3);
    b.put_i32(42);
    put_str(&mut b, "test");
    b.put_i16(-1);
    b.put_i16(-1);
    b.put_i32(5000);
    b.put_i32(1);
    put_str(&mut b, "orders");
    b.put_i32(2);
    b.put_i32(0);
    let records = leader0_kafka::encode_record_batch(0, &listener_records(1)).unwrap();
    b.put_i32(records.len() as i32);
    b.put_slice(&records);
    b.put_i32(1);
    s.write_i32(b.len() as i32).await.unwrap();
    s.write_all(&b).await.unwrap();
    assert_eq!(s.read(&mut [0]).await.unwrap(), 0);
}

#[then("the Kafka listener closes a connection declaring 4097 bytes before the body arrives")]
async fn frame_budget(w: &mut Mesh) {
    let mut s = tenant_conn(w, "acme").await;
    s.write_i32(4097).await.unwrap();
    let read = tokio::time::timeout(Duration::from_secs(2), s.read(&mut [0])).await;
    assert_eq!(read.unwrap().unwrap(), 0);
}

async fn producer_id(w: &Mesh) -> i64 {
    let mut sock = tenant_conn(w, "acme").await;
    let mut b = BytesMut::new();
    b.put_i16(-1);
    b.put_i32(60000);
    let mut r = rpc(&mut sock, 22, 1, 7, &b).await;
    r.get_i32();
    assert_eq!(r.get_i16(), 0);
    let id = r.get_i64();
    assert_eq!(r.get_i16(), 0);
    id
}

async fn producer_batch(w: &Mesh, seq: i32, changed: bool) -> (i16, i64) {
    let mut records = listener_records(2);
    if changed {
        records[0].value = Some(bytes::Bytes::from_static(b"changed"));
    }
    let mut b = leader0_kafka::encode_record_batch(0, &records)
        .unwrap()
        .to_vec();
    let pid = w.ext.peek::<Kafka>().unwrap().pid.unwrap();
    b[43..51].copy_from_slice(&pid.to_be_bytes());
    b[51..53].copy_from_slice(&0i16.to_be_bytes());
    b[53..57].copy_from_slice(&seq.to_be_bytes());
    reseal(&mut b);
    produce_result(w, "acme", "orders", 0, None, &b).await
}

#[when("an idempotent producer writes to orders")]
async fn idempotent_start(w: &mut Mesh) {
    let id = producer_id(w).await;
    kafka(w).pid = Some(id);
    assert_eq!(producer_batch(w, 0, false).await, (0, 0));
}

#[then("the producer can retry and continue without duplicates or sequence gaps")]
async fn idempotent_resume(w: &mut Mesh) {
    assert_eq!(
        producer_batch(w, 0, false).await,
        (0, 0),
        "the retry's offset"
    );
    assert_eq!(
        producer_batch(w, 0, true).await.0,
        45,
        "other bytes: a conflict"
    );
    assert_eq!(producer_batch(w, 3, false).await.0, 45, "a gap");
    assert_eq!(producer_batch(w, 2, false).await, (0, 2), "the next");
    assert_eq!(producer_batch(w, 0, false).await, (0, 0));
    assert_eq!(read_all(w, "acme", "orders", 0).await.len(), 4);
    let pid = w.ext.peek::<Kafka>().unwrap().pid.unwrap();
    assert_ne!(producer_id(w).await, pid);
}

/// Produce v3 requests of one idempotent producer's batches 0, 2, 4, ... of 2 records each to
/// "orders" partition 0, `n` of them written back to back on one connection, then the
/// connection's `n` answers read: (correlation id, error code, base offset) each.
async fn pipelined_produces(w: &Mesh, n: i32) -> Vec<(i32, i16, i64)> {
    let pid = w.ext.peek::<Kafka>().unwrap().pid.unwrap();
    let mut sock = tenant_conn(w, "acme").await;
    for i in 0..n {
        let mut batch = leader0_kafka::encode_record_batch(0, &listener_records(2))
            .unwrap()
            .to_vec();
        batch[43..51].copy_from_slice(&pid.to_be_bytes());
        batch[51..53].copy_from_slice(&0i16.to_be_bytes());
        batch[53..57].copy_from_slice(&(2 * i).to_be_bytes());
        reseal(&mut batch);
        let mut b = BytesMut::new();
        b.put_i16(0);
        b.put_i16(3);
        b.put_i32(100 + i);
        put_str(&mut b, "pipeline");
        b.put_i16(-1); // transactional id: none
        b.put_i16(-1);
        b.put_i32(5000);
        b.put_i32(1);
        put_str(&mut b, "orders");
        b.put_i32(1);
        b.put_i32(0);
        b.put_i32(batch.len() as i32);
        b.put_slice(&batch);
        sock.write_i32(b.len() as i32).await.unwrap();
        sock.write_all(&b).await.unwrap();
    }
    let mut answers = vec![];
    for _ in 0..n {
        let len = sock.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len];
        sock.read_exact(&mut body).await.unwrap();
        let mut r = bytes::Bytes::from(body);
        let corr = r.get_i32();
        assert_eq!(r.get_i32(), 1);
        skip_str(&mut r);
        assert_eq!(r.get_i32(), 1);
        assert_eq!(r.get_i32(), 0);
        answers.push((corr, r.get_i16(), r.get_i64()));
    }
    answers
}

#[when(
    regex = r#"^an idempotent producer sends (\d+) Produce requests of 2 records to "orders" without waiting for an answer$"#
)]
async fn pipelined_start(w: &mut Mesh, n: i32) {
    let id = producer_id(w).await;
    kafka(w).pid = Some(id);
    let got = pipelined_produces(w, n).await;
    kafka(w).first = got;
}

#[when(regex = r#"^the same (\d+) Produce requests are sent again without waiting for an answer$"#)]
async fn pipelined_again(w: &mut Mesh, n: i32) {
    let got = pipelined_produces(w, n).await;
    kafka(w).again = got;
}

#[then(regex = r#"^the (\d+) answers come in the order sent, each stored after the one before$"#)]
async fn pipelined_in_order(w: &mut Mesh, n: i32) {
    let got = kafka(w).first.clone();
    let want: Vec<_> = (0..n).map(|i| (100 + i, 0, 2 * i as i64)).collect();
    assert_eq!(got, want);
}

#[then(regex = r#"^the (\d+) answers come in the order sent, each where it was stored$"#)]
async fn pipelined_where_stored(w: &mut Mesh, n: i32) {
    let got = kafka(w).again.clone();
    let want: Vec<_> = (0..n).map(|i| (100 + i, 0, 2 * i as i64)).collect();
    assert_eq!(got, want);
}

#[then(
    regex = r#"^"([^"]+)" partition (\d+) of tenant "(\w+)" holds (\d+) records of (\d+) bytes$"#
)]
async fn holds_records(w: &mut Mesh, topic: String, p: i32, tenant: String, n: usize, len: usize) {
    let got = read_all(w, &tenant, &topic, p).await;
    assert_eq!(got.len(), n);
    for (_, r) in &got {
        assert_eq!(r.value.as_ref().map(Vec::len), Some(len));
    }
}

#[when("a Kafka group member commits offset 3 and its session expires")]
async fn group_session(w: &mut Mesh) {
    let mut sock = tenant_conn(w, "acme").await;
    let mut join = BytesMut::new();
    put_str(&mut join, "billing");
    join.put_i32(1000);
    put_str(&mut join, "");
    put_str(&mut join, "consumer");
    join.put_i32(1);
    put_str(&mut join, "range");
    join.put_i32(0);
    let mut reply = rpc(&mut sock, 11, 0, 1, &join).await;
    assert_eq!(reply.get_i16(), 0);
    let generation = reply.get_i32();
    skip_str(&mut reply);
    skip_str(&mut reply);
    let len = reply.get_i16() as usize;
    let member = String::from_utf8(reply.split_to(len).to_vec()).unwrap();
    let mut heartbeat = BytesMut::new();
    put_str(&mut heartbeat, "billing");
    heartbeat.put_i32(generation);
    put_str(&mut heartbeat, &member);
    let mut sync = heartbeat.clone();
    sync.put_i32(1);
    put_str(&mut sync, &member);
    sync.put_i32(0);
    assert_eq!(rpc(&mut sock, 14, 0, 2, &sync).await.get_i16(), 0);
    assert_eq!(rpc(&mut sock, 12, 0, 3, &heartbeat).await.get_i16(), 0);
    for (offset, code) in [(3, 0), (9, 25)] {
        let mut cb = heartbeat.clone();
        cb.put_i64(-1);
        cb.put_i32(1);
        put_str(&mut cb, "orders");
        cb.put_i32(1);
        cb.put_i32(0);
        cb.put_i64(offset);
        cb.put_i16(-1);
        let mut reply = rpc(&mut sock, 8, 2, 4, &cb).await;
        assert_eq!(reply.get_i32(), 1);
        skip_str(&mut reply);
        assert_eq!(
            (reply.get_i32(), reply.get_i32(), reply.get_i16()),
            (1, 0, code)
        );
        if offset == 3 {
            tokio::time::sleep(Duration::from_millis(1150)).await;
        }
    }
}

#[when("a Kafka consumer commits a checkpoint with metadata and a leader epoch")]
async fn checkpoint_metadata(w: &mut Mesh) {
    let mut sock = tenant_conn(w, "acme").await;
    let mut cb = BytesMut::new();
    put_str(&mut cb, "checkpoint");
    cb.put_i32(-1);
    put_str(&mut cb, "");
    cb.put_i32(1);
    put_str(&mut cb, "orders");
    cb.put_i32(1);
    cb.put_i32(0);
    cb.put_i64(12);
    cb.put_i32(4);
    put_str(&mut cb, "upload-12");
    let mut r = rpc(&mut sock, 8, 6, 3, &cb).await;
    r.get_i32();
    assert_eq!(r.get_i32(), 1);
    skip_str(&mut r);
    assert_eq!((r.get_i32(), r.get_i32(), r.get_i16()), (1, 0, 0));
}

#[then("the Kafka consumer recovers the checkpoint metadata and leader epoch")]
async fn recover_metadata(w: &mut Mesh) {
    let mut sock = tenant_conn(w, "acme").await;
    let mut b = BytesMut::new();
    put_str(&mut b, "checkpoint");
    b.put_i32(-1);
    let mut r = rpc(&mut sock, 9, 5, 4, &b).await;
    r.get_i32();
    assert_eq!(r.get_i32(), 1);
    skip_str(&mut r);
    assert_eq!(
        (r.get_i32(), r.get_i32(), r.get_i64(), r.get_i32()),
        (1, 0, 12, 4)
    );
    let n = r.get_i16() as usize;
    assert_eq!(&r.split_to(n)[..], b"upload-12");
    assert_eq!((r.get_i16(), r.get_i16()), (0, 0));
}
