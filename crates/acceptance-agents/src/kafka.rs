//! features/kafka.feature: the gateway's Kafka door (`listen_kafka`), leader0-kafka's listener
//! over the gateway's tokens (leader0_gateway::kafka), as a Kafka client library (rskafka) and
//! raw Kafka frames use it over TCP. A client signs in with a tenant's token (`tok-acme`).
use super::*;
use bytes::{Buf, BufMut, BytesMut};
use rskafka::client::partition::{Compression, OffsetAt, UnknownTopicHandling};
use rskafka::client::{Client, ClientBuilder, Credentials, SaslConfig};
use rskafka::record::Record;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// The Kafka door's port, set before the gateway starts (`service_gateway_of` listens there).
#[derive(Default)]
pub struct KafkaDoor(pub Option<u16>);

fn port(w: &Mesh) -> u16 {
    w.ext
        .peek::<KafkaDoor>()
        .and_then(|d| d.0)
        .expect("a Kafka door")
}

#[given("the service's gateway is to have a Kafka door")]
async fn kafka_door(w: &mut Mesh) {
    w.ext.get::<KafkaDoor>().0 = Some(NEXT_PORT.fetch_add(1, Ordering::Relaxed));
}

async fn client(w: &Mesh, who: &str) -> Client {
    let creds = Credentials::new(who.into(), format!("tok-{who}"));
    ClientBuilder::new(vec![format!("127.0.0.1:{}", port(w))])
        .sasl_config(SaslConfig::Plain(creds))
        .backoff_config(rskafka::BackoffConfig {
            deadline: Some(Duration::from_secs(20)),
            ..Default::default()
        })
        .build()
        .await
        .unwrap()
}

#[when(
    regex = r#"^a Kafka client as tenant "(\w+)" creates topic "([^"]+)" with (\d+) partitions at the gateway$"#
)]
async fn create_topic(w: &mut Mesh, who: String, topic: String, parts: i32) {
    let c = client(w, &who).await;
    let ctl = c.controller_client().unwrap();
    ctl.create_topic(&topic, parts, 1, 5_000).await.unwrap();
}

fn records(n: usize) -> Vec<Record> {
    (0..n)
        .map(|i| Record {
            key: Some(format!("k-{i}").into_bytes()),
            value: Some(format!("record {i}").into_bytes()),
            headers: Default::default(),
            timestamp: rskafka::chrono::Utc::now(),
        })
        .collect()
}

#[when(
    regex = r#"^a Kafka client as tenant "(\w+)" produces (\d+) records to "([^"]+)" partition (\d+) at the gateway$"#
)]
async fn produce(w: &mut Mesh, who: String, n: usize, topic: String, p: i32) {
    let c = client(w, &who).await;
    let pc = c
        .partition_client(&topic, p, UnknownTopicHandling::Error)
        .await;
    let got = pc
        .unwrap()
        .produce(records(n), Compression::NoCompression)
        .await;
    assert_eq!(got.unwrap().len(), n);
}

#[then(
    regex = r#"^a Kafka client as tenant "(\w+)" reads (\d+) records from "([^"]+)" partition (\d+) at the gateway$"#
)]
async fn reads(w: &mut Mesh, who: String, n: usize, topic: String, p: i32) {
    let c = client(w, &who).await;
    let pc = c
        .partition_client(&topic, p, UnknownTopicHandling::Error)
        .await;
    let pc = pc.unwrap();
    assert_eq!(pc.get_offset(OffsetAt::Latest).await.unwrap(), n as i64);
    let mut got = vec![];
    while got.len() < n {
        let (recs, _) = pc
            .fetch_records(got.len() as i64, 1..1 << 20, 1_000)
            .await
            .unwrap();
        assert!(!recs.is_empty(), "no progress at {}", got.len());
        got.extend(recs.into_iter().map(|r| r.record.value.unwrap()));
    }
    let want: Vec<_> = records(n).into_iter().map(|r| r.value.unwrap()).collect();
    assert_eq!(got, want);
}

#[then(regex = r#"^a Kafka client as tenant "(\w+)" does not see topic "([^"]+)" at the gateway$"#)]
async fn does_not_see(w: &mut Mesh, who: String, topic: String) {
    let topics = client(w, &who).await.list_topics().await.unwrap();
    assert!(topics.iter().all(|t| t.name != topic), "{topics:?}");
}

#[then(
    regex = r#"^a client with no SDK reads (\d+) events from stream "([\w/-]+)" as tenant "(\w+)"$"#
)]
async fn http_reads_events(w: &mut Mesh, n: usize, stream: String, tenant: String) {
    let path = format!("/v1/streams/{stream}/events?cursor=&max_bytes=1048576");
    let (status, said) = curl(w, &tenant, &[], &path);
    assert_eq!(status, 200, "{said}");
    let page: serde_json::Value = serde_json::from_str(&said).unwrap();
    assert_eq!(page["events"].as_array().map(Vec::len), Some(n), "{said}");
}

/// One Kafka request on `sock` and its answer's body, past its correlation id. Err: the
/// connection closed.
async fn rpc(
    sock: &mut TcpStream,
    key: i16,
    v: i16,
    corr: i32,
    body: &[u8],
) -> std::io::Result<bytes::Bytes> {
    let mut req = BytesMut::new();
    req.put_i32(2 + 2 + 4 + 2 + 10 + body.len() as i32);
    req.put_i16(key);
    req.put_i16(v);
    req.put_i32(corr);
    req.put_i16(10);
    req.put_slice(b"acceptance");
    req.put_slice(body);
    sock.write_all(&req).await?;
    let mut len = [0u8; 4];
    sock.read_exact(&mut len).await?;
    let mut resp = vec![0u8; i32::from_be_bytes(len) as usize];
    sock.read_exact(&mut resp).await?;
    let mut b = bytes::Bytes::from(resp);
    assert_eq!(b.get_i32(), corr);
    Ok(b)
}

fn put_str(b: &mut BytesMut, s: &str) {
    b.put_i16(s.len() as i16);
    b.put_slice(s.as_bytes());
}

/// A connection's sign-in over SASL/PLAIN as `who` (handshake v1, authenticate v1): its error
/// code.
async fn signed_in(w: &Mesh, who: &str) -> i16 {
    let mut sock = TcpStream::connect(("127.0.0.1", port(w))).await.unwrap();
    let mut hs = BytesMut::new();
    put_str(&mut hs, "PLAIN");
    let mut r = rpc(&mut sock, 17, 1, 1, &hs).await.unwrap();
    assert_eq!(r.get_i16(), 0, "SaslHandshake PLAIN");
    let auth = [&b"\0user\0"[..], format!("tok-{who}").as_bytes()].concat();
    let mut ab = BytesMut::new();
    ab.put_i32(auth.len() as i32);
    ab.put_slice(&auth);
    let mut r = rpc(&mut sock, 36, 1, 2, &ab).await.unwrap();
    r.get_i16()
}

#[then(regex = r#"^a Kafka connection as tenant "(\w+)" is refused at the gateway's sign-in$"#)]
async fn refused(w: &mut Mesh, tenant: String) {
    assert_eq!(
        signed_in(w, &tenant).await,
        58,
        "SASL_AUTHENTICATION_FAILED"
    );
}
