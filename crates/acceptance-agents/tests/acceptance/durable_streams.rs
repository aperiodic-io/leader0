//! The Durable Streams protocol through the service's gateway
//! (features/durable-streams.feature), with `curl`.

use super::*;
use std::collections::HashMap;

/// A long poll in flight, and an SSE reader: its `curl` and the file it writes to, and the
/// tenant and stream it reads; and what each client that appends where it read the end knows.
#[derive(Debug, Default)]
pub struct Durable {
    poll: Option<std::process::Child>,
    sse: Option<(std::process::Child, PathBuf, String, String)>,
    clients: HashMap<String, Client>,
}

/// A client: its tenant, the end it read, and the message it sent and did not hear about.
#[derive(Debug, Default)]
struct Client {
    tenant: String,
    end: String,
    unheard: String,
}

impl Drop for Durable {
    fn drop(&mut self) {
        for c in self
            .poll
            .iter_mut()
            .chain(self.sse.iter_mut().map(|s| &mut s.0))
        {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn path(stream: &str) -> String {
    format!("/v1/stream/{stream}")
}

#[when(
    regex = r#"^tenant "(\w+)" creates durable stream "([\w-]+)" with content type "([\w/]+)"$"#
)]
async fn create(w: &mut Mesh, tenant: String, stream: String, ct: String) {
    let ct = format!("Content-Type: {ct}");
    let (status, said) = curl(w, &tenant, &["-X", "PUT", "-H", &ct], &path(&stream));
    assert_eq!(status, 201, "{said}");
}

#[when(
    regex = r#"^tenant "(\w+)" creates durable stream "([\w-]+)" with content type "([\w/]+)" holding "([^"]*)"$"#
)]
async fn create_holding(w: &mut Mesh, tenant: String, stream: String, ct: String, body: String) {
    let ct = format!("Content-Type: {ct}");
    let args = ["-X", "PUT", "-H", &ct, "--data-binary", &body];
    let (status, said) = curl(w, &tenant, &args, &path(&stream));
    assert_eq!(status, 201, "{said}");
}

#[when(
    regex = r#"^tenant "(\w+)" creates durable stream "([\w-]+)" with content type "([\w/]+)" and TTL (\d+) seconds? holding "([^"]*)"$"#
)]
async fn create_with_ttl(
    w: &mut Mesh,
    tenant: String,
    stream: String,
    ct: String,
    ttl: u64,
    body: String,
) {
    let ct = format!("Content-Type: {ct}");
    let ttl = format!("Stream-TTL: {ttl}");
    let args = ["-X", "PUT", "-H", &ct, "-H", &ttl, "--data-binary", &body];
    let (status, said) = curl(w, &tenant, &args, &path(&stream));
    assert_eq!(status, 201, "{said}");
}

#[then(regex = r#"^tenant "(\w+)" reading durable stream "([\w-]+)" is answered (\d+)$"#)]
async fn reading_answered(w: &mut Mesh, tenant: String, stream: String, want: u16) {
    let (status, said) = curl(w, &tenant, &[], &path(&stream));
    assert_eq!(status, want, "{said}");
}

#[then(
    regex = r#"^tenant "(\w+)" reads "([^"]*)" from durable stream "([\w-]+)" at offset (\d+)$"#
)]
async fn reads_at(w: &mut Mesh, tenant: String, want: String, stream: String, at: u64) {
    let url = format!("{}?offset={at:020}", path(&stream));
    let (status, said) = curl(w, &tenant, &[], &url);
    assert_eq!((status, said.as_str()), (200, want.as_str()));
}

#[when(regex = r#"^tenant "(\w+)" appends "([^"]*)" to durable stream "([\w-]+)"$"#)]
async fn append(w: &mut Mesh, tenant: String, body: String, stream: String) {
    let args = [
        "-X",
        "POST",
        "-H",
        "Content-Type: text/plain",
        "--data-binary",
        &body,
    ];
    let (status, said) = curl(w, &tenant, &args, &path(&stream));
    assert_eq!(status, 204, "{said}");
}

#[when(regex = r#"^tenant "(\w+)" forks durable stream "([\w-]+)" to "([\w-]+)"$"#)]
async fn forks(w: &mut Mesh, tenant: String, from: String, to: String) {
    let from = format!("Stream-Forked-From: {}", path(&from));
    let (status, said) = curl(w, &tenant, &["-X", "PUT", "-H", &from], &path(&to));
    assert_eq!(status, 201, "{said}");
}

#[when(regex = r#"^tenant "(\w+)" deletes durable stream "([\w-]+)"$"#)]
async fn deletes(w: &mut Mesh, tenant: String, stream: String) {
    let (status, said) = curl(w, &tenant, &["-X", "DELETE"], &path(&stream));
    assert_eq!(status, 204, "{said}");
}

#[then(regex = r#"^tenant "(\w+)" reads "([^"]*)" from durable stream "([\w-]+)"$"#)]
async fn reads(w: &mut Mesh, tenant: String, want: String, stream: String) {
    let (status, said) = curl(w, &tenant, &[], &format!("{}?offset=-1", path(&stream)));
    assert_eq!((status, said.as_str()), (200, want.as_str()));
}

#[when(
    regex = r#"^tenant "(\w+)" reads "([^"]*)" from durable stream "([\w-]+)" each second for (\d+) seconds$"#
)]
async fn reads_each_second(w: &mut Mesh, tenant: String, want: String, stream: String, n: u64) {
    for _ in 0..n {
        reads(w, tenant.clone(), want.clone(), stream.clone()).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// A producer's batch, as a step names it: `<seq> of epoch <epoch>`.
struct Batch {
    seq: u64,
    epoch: u64,
}

impl std::str::FromStr for Batch {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        let (seq, epoch) = s.split_once(" of epoch ").ok_or(s.to_string())?;
        let n = |v: &str| v.parse().map_err(|_| s.to_string());
        Ok(Batch {
            seq: n(seq)?,
            epoch: n(epoch)?,
        })
    }
}

#[then(
    regex = r#"^producer "(\w+)" of tenant "(\w+)" sending batch (\d+ of epoch \d+), "([^"]*)", to durable stream "([\w-]+)" is answered (\d+)$"#
)]
async fn produce(
    w: &mut Mesh,
    producer: String,
    tenant: String,
    batch: Batch,
    body: String,
    stream: String,
    want: u16,
) {
    let (id, epoch, seq) = (
        format!("Producer-Id: {producer}"),
        format!("Producer-Epoch: {}", batch.epoch),
        format!("Producer-Seq: {}", batch.seq),
    );
    let args = [
        "-X",
        "POST",
        "-H",
        "Content-Type: text/plain",
        "-H",
        &id,
        "-H",
        &epoch,
        "-H",
        &seq,
        "--data-binary",
        &body,
    ];
    let (status, said) = curl(w, &tenant, &args, &path(&stream));
    assert_eq!(status, want, "{said}");
}

/// `curl` of a live read as `tenant`, in the background, writing the head and body to `out`.
fn live(w: &Mesh, tenant: &str, path: &str, out: &Path) -> std::process::Child {
    let url = format!("http://127.0.0.1:{}{path}", w.http_port.unwrap());
    Command::new("curl")
        .args(["-sSN", "-i", "--max-time", "60", "-o"])
        .arg(out)
        .args(["-H", &format!("Authorization: Bearer tok-{tenant}")])
        .arg(url)
        .spawn()
        .expect("curl")
}

#[when(regex = r#"^tenant "(\w+)" long-polls durable stream "([\w-]+)" from its tail$"#)]
async fn long_poll(w: &mut Mesh, tenant: String, stream: String) {
    let (status, said) = curl(w, &tenant, &["-I"], &path(&stream));
    assert_eq!(status, 200, "{said}");
    let tail = (said.lines())
        .find_map(|l| {
            l.to_ascii_lowercase()
                .strip_prefix("stream-next-offset: ")
                .map(|t| t.trim().to_string())
        })
        .expect("a tail");
    let out = w.root().join("long-poll.out");
    let at = format!("{}?offset={tail}&live=long-poll", path(&stream));
    w.ext.get::<Durable>().poll = Some(live(w, &tenant, &at, &out));
    // (the poll is waiting at the tail before the append)
    tokio::time::sleep(Duration::from_millis(500)).await;
}

#[then(regex = r#"^the long poll is answered (\d+) with "([^"]*)" within (\d+) seconds$"#)]
async fn polled(w: &mut Mesh, want: u16, body: String, secs: u64) {
    let mut c = w.ext.get::<Durable>().poll.take().expect("a long poll");
    let deadline = Instant::now() + Duration::from_secs(secs);
    while c.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "the long poll is not answered");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let got = std::fs::read_to_string(w.root().join("long-poll.out")).unwrap();
    let (head, said) = got.split_once("\r\n\r\n").unwrap_or((&got, ""));
    assert!(head.starts_with(&format!("HTTP/1.1 {want}")), "{got}");
    assert_eq!(said, body);
}

#[when(regex = r#"^tenant "(\w+)" follows durable stream "([\w-]+)" over SSE from its start$"#)]
async fn follow(w: &mut Mesh, tenant: String, stream: String) {
    let out = w.root().join("sse-0.out");
    let c = live(
        w,
        &tenant,
        &format!("{}?offset=-1&live=sse", path(&stream)),
        &out,
    );
    w.ext.get::<Durable>().sse = Some((c, out, tenant, stream));
}

/// What the SSE reader's present connection wrote.
fn sse_read(w: &Mesh) -> String {
    let (_, out, _, _) =
        (w.ext.peek::<Durable>().and_then(|d| d.sse.as_ref())).expect("an SSE reader");
    std::fs::read_to_string(out).unwrap_or_default()
}

#[then(
    regex = r#"^the SSE reader reads "([^"]*)" within (\d+) seconds(, and not "([^"]*)" again)?$"#
)]
async fn sse_reads(w: &mut Mesh, want: String, secs: u64, _again: String, not: String) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !sse_read(w).contains(&format!("event: data\ndata:{want}\n")) {
        assert!(
            Instant::now() < deadline,
            "the SSE reader read: {}",
            sse_read(w)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if !not.is_empty() {
        assert!(
            !sse_read(w).contains(&format!("data:{not}\n")),
            "{}",
            sse_read(w)
        );
    }
}

#[when(
    regex = r#"^the SSE reader follows durable stream "([\w-]+)" again from the last offset it was given$"#
)]
async fn follow_again(w: &mut Mesh, stream: String) {
    let read = sse_read(w);
    let (mut old, _, tenant, _) = w.ext.get::<Durable>().sse.take().expect("an SSE reader");
    let _ = old.kill();
    let _ = old.wait();
    let last = (read.split("\"streamNextOffset\":\"").last())
        .and_then(|s| s.split('"').next())
        .expect("an offset")
        .to_string();
    let out = w.root().join("sse-1.out");
    let c = live(
        w,
        &tenant,
        &format!("{}?offset={last}&live=sse", path(&stream)),
        &out,
    );
    w.ext.get::<Durable>().sse = Some((c, out, tenant, stream));
}

/// `f` with the scenario's HTTP door the second gateway's.
async fn at_second<T>(w: &mut Mesh, f: impl AsyncFnOnce(&mut Mesh) -> T) -> T {
    let second = w.more_gateways.last().expect("a second gateway").1;
    let first = w.http_port.replace(second);
    let out = f(w).await;
    w.http_port = first;
    out
}

#[given("a second gateway of the same config")]
async fn second_gateway(w: &mut Mesh) {
    let port = NEXT_PORT.fetch_add(2, Ordering::Relaxed);
    let cfg = std::fs::read(w.root().join("gateway.json")).unwrap();
    let mut cfg: serde_json::Value = serde_json::from_slice(&cfg).unwrap();
    cfg["listen_tcp"] = format!("127.0.0.1:{port}").into();
    cfg["listen_http"] = format!("127.0.0.1:{}", port + 1).into();
    let file = w.root().join("gateway-2.json");
    std::fs::write(&file, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
    let child = Command::new(gateway_bin())
        .arg("--config")
        .arg(file)
        .env("RUST_LOG", "warn")
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(w.root().join("gateway-2.log")).unwrap())
        .spawn()
        .expect("spawn the second gateway");
    w.more_gateways.push((child, port + 1));
    let deadline = Instant::now() + Duration::from_secs(30);
    while (tokio::net::TcpStream::connect(("127.0.0.1", port + 1)).await).is_err() {
        assert!(Instant::now() < deadline, "the second gateway is not up");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[when(
    regex = r#"^tenant "(\w+)" appends "([^"]*)" to durable stream "([\w-]+)" through the second gateway$"#
)]
async fn append_at_second(w: &mut Mesh, tenant: String, body: String, stream: String) {
    at_second(w, async |w| append(w, tenant, body, stream).await).await
}

#[then(
    regex = r#"^tenant "(\w+)" reads "([^"]*)" from durable stream "([\w-]+)", up to date( through the second gateway)?$"#
)]
async fn reads_up_to_date(
    w: &mut Mesh,
    tenant: String,
    want: String,
    stream: String,
    second: String,
) {
    let read = async |w: &mut Mesh| {
        let url = format!("{}?offset=-1", path(&stream));
        let (status, said) = curl(w, &tenant, &["-i"], &url);
        assert_eq!(status, 200, "{said}");
        let (head, body) = said.split_once("\r\n\r\n").expect("a head");
        let marked = head
            .to_ascii_lowercase()
            .contains("stream-up-to-date: true");
        assert!(
            !marked || body == want,
            "a stale tail said up to date: {said}"
        );
        marked
    };
    // (a gateway that cannot tell yet says nothing of it, and is asked again)
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let marked = match second.is_empty() {
            true => read(w).await,
            false => at_second(w, read).await,
        };
        if marked {
            return;
        }
        assert!(Instant::now() < deadline, "never told it is up to date");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[when(regex = r"^clients go to the (first|second) gateway$")]
async fn go_to(w: &mut Mesh, which: String) {
    w.http_port = Some(match which.as_str() {
        "first" => w.gateway_port + 1,
        _ => w.more_gateways.last().expect("a second gateway").1,
    });
}

/// `curl` as `tenant`: the status, the answer's head in lower case, and its body.
fn asked(w: &Mesh, tenant: &str, args: &[&str], path: &str) -> (u16, String, String) {
    let args: Vec<&str> = ["-i"].iter().chain(args).copied().collect();
    let (status, said) = curl(w, tenant, &args, path);
    let (head, body) = said.split_once("\r\n\r\n").unwrap_or((&said, ""));
    (status, head.to_ascii_lowercase(), body.into())
}

/// The header `name` of an answer's `head`.
fn header(head: &str, name: &str) -> Option<String> {
    let of = |l: &str| Some(l.split_once(": ").filter(|h| h.0 == name)?.1.to_string());
    head.lines().find_map(of)
}

#[when(regex = r#"^client "(\w+)" of tenant "(\w+)" reads the end of durable stream "([\w-]+)"$"#)]
async fn reads_end(w: &mut Mesh, client: String, tenant: String, stream: String) {
    let at = format!("{}?offset=now", path(&stream));
    let (status, head, body) = asked(w, &tenant, &[], &at);
    assert_eq!(status, 200, "{body}");
    let up = header(&head, "stream-up-to-date");
    assert_eq!(up.as_deref(), Some("true"), "{head}");
    let end = header(&head, "stream-next-offset").expect("an offset");
    let unheard = String::new();
    let known = Client {
        tenant,
        end,
        unheard,
    };
    w.ext.get::<Durable>().clients.insert(client, known);
}

/// The headers of `client`'s append where it read the end, and its tenant.
fn at_its_end(w: &mut Mesh, client: &str) -> (String, Vec<String>) {
    let known = &w.ext.get::<Durable>().clients[client];
    let head = vec![
        "Content-Type: text/plain".into(),
        format!("Stream-Expected-Offset: {}", known.end),
        format!("Producer-Id: {client}"),
        "Producer-Epoch: 0".into(),
        "Producer-Seq: 0".into(),
    ];
    (known.tenant.clone(), head)
}

fn posting<'a>(head: &'a [String], body: &'a str) -> Vec<&'a str> {
    let mut args = vec!["-X", "POST", "--data-binary", body];
    args.extend(head.iter().flat_map(|h| ["-H", h]));
    args
}

#[then(
    regex = r#"^client "(\w+)" appending "([^"]*)" to durable stream "([\w-]+)" at the end it read is answered (\d+)(?:, with the end after "([^"]*)")?$"#
)]
async fn appends_at_end(
    w: &mut Mesh,
    client: String,
    body: String,
    stream: String,
    want: u16,
    after: String,
) {
    let (tenant, head) = at_its_end(w, &client);
    // (no producer: an answer is of this request alone)
    let (status, head, said) = asked(w, &tenant, &posting(&head[..2], &body), &path(&stream));
    assert_eq!(status, want, "{head} {said}");
    let end = header(&head, "stream-next-offset").expect("where the stream ends");
    let read = format!("{}?offset=-1", path(&stream));
    if !after.is_empty() {
        let (_, head, said) = asked(w, &tenant, &[], &read);
        assert!(said.ends_with(&after), "{said}");
        assert_eq!(header(&head, "stream-next-offset"), Some(end));
    }
}

#[then(
    regex = r#"^client "(\w+)" appending "([^"]*)" to durable stream "([\w-]+)" at the end it read, as batch (\d+) of producer "(\w+)", is answered (\d+)$"#
)]
async fn appends_at_end_as(
    w: &mut Mesh,
    client: String,
    body: String,
    stream: String,
    seq: u64,
    producer: String,
    want: u16,
) {
    let (tenant, mut head) = at_its_end(w, &client);
    head.truncate(2);
    head.push(format!("Producer-Id: {producer}"));
    head.push("Producer-Epoch: 0".into());
    head.push(format!("Producer-Seq: {seq}"));
    let (status, head, said) = asked(w, &tenant, &posting(&head, &body), &path(&stream));
    assert_eq!(status, want, "{head} {said}");
}

#[when(
    regex = r#"^client "(\w+)" sends "([^"]*)" to durable stream "([\w-]+)" at the end it read, and the gateway is killed before it hears$"#
)]
async fn sends_unheard(w: &mut Mesh, client: String, body: String, stream: String) {
    let (tenant, head) = at_its_end(w, &client);
    let url = format!("http://127.0.0.1:{}{}", w.http_port.unwrap(), path(&stream));
    let mut sent = Command::new("curl")
        .args(["-sS", "--max-time", "20"])
        .args(["-H", &format!("Authorization: Bearer tok-{tenant}")])
        .args(posting(&head, &body))
        .arg(url)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("curl");
    // (stored or not by then: the client does not know either)
    tokio::time::sleep(Duration::from_millis(15)).await;
    let mut gateway = w.gateway.lock().unwrap().take().expect("the gateway");
    gateway.kill().unwrap();
    gateway.wait().unwrap();
    let _ = sent.wait();
    let known = w.ext.get::<Durable>().clients.get_mut(&client);
    known.expect("a client").unheard = body;
}

#[then(
    regex = r#"^client "(\w+)" sending it again to durable stream "([\w-]+)" is answered as stored$"#
)]
async fn sends_again(w: &mut Mesh, client: String, stream: String) {
    let (tenant, head) = at_its_end(w, &client);
    let body = w.ext.get::<Durable>().clients[&client].unheard.clone();
    let (status, head, said) = asked(w, &tenant, &posting(&head, &body), &path(&stream));
    // (200: stored now; 204: it was already)
    assert!(matches!(status, 200 | 204), "{status} {head} {said}");
}

#[then(
    regex = r#"^tenant "(\w+)" reading message (\d+) of durable stream "([\w-]+)" is answered (\d+)$"#
)]
async fn reading_message_answered(w: &mut Mesh, tenant: String, n: u64, stream: String, want: u16) {
    let (status, _, said) = asked(w, &tenant, &[], &format!("{}?message={n}", path(&stream)));
    assert_eq!(status, want, "{said}");
}

#[then(
    regex = r#"^tenant "(\w+)" reads "([^"]*)" from message (\d+) of durable stream "([\w-]+)"$"#
)]
async fn reads_message(w: &mut Mesh, tenant: String, want: String, n: u64, stream: String) {
    let (status, _, said) = asked(w, &tenant, &[], &format!("{}?message={n}", path(&stream)));
    assert_eq!((status, said), (200, want));
}

#[then(
    regex = r#"^tenant "(\w+)" reads "([^"]*)", which is message (\d+), as the last (\d+) messages of durable stream "([\w-]+)"$"#
)]
async fn reads_last(
    w: &mut Mesh,
    tenant: String,
    want: String,
    number: String,
    n: u64,
    stream: String,
) {
    let (status, head, said) = asked(w, &tenant, &[], &format!("{}?last={n}", path(&stream)));
    assert_eq!((status, said), (200, want));
    assert_eq!(header(&head, "stream-message"), Some(number), "{head}");
}

#[then(regex = r#"^durable stream "([\w-]+)" of tenant "(\w+)" holds (\d+) messages$"#)]
async fn holds(w: &mut Mesh, stream: String, tenant: String, want: String) {
    let (status, said) = curl(w, &tenant, &["-I"], &path(&stream));
    assert_eq!(status, 200, "{said}");
    let head = said.to_ascii_lowercase();
    assert_eq!(header(&head, "stream-messages"), Some(want), "{head}");
}

/// Producer's 64 KiB batch `seq`: its number, over and over.
fn big(seq: u64) -> String {
    format!("{seq:08}").repeat(8 << 10)
}

#[then(
    regex = r#"^producer "(\w+)" of tenant "(\w+)" sending its 64 KiB batch (\d+) to durable stream "([\w-]+)" is answered (\d+)$"#
)]
async fn produce_big(
    w: &mut Mesh,
    producer: String,
    tenant: String,
    seq: u64,
    stream: String,
    want: u16,
) {
    let file = w.root().join("batch.txt");
    std::fs::write(&file, big(seq)).unwrap();
    let body = format!("@{}", file.display());
    let batch = Batch { seq, epoch: 0 };
    produce(w, producer, tenant, batch, body, stream, want).await;
}

#[when(
    regex = r#"^producer "(\w+)" of tenant "(\w+)" appends (\d+) batches of 64 KiB to durable stream "([\w-]+)"$"#
)]
async fn produces_big(w: &mut Mesh, producer: String, tenant: String, n: u64, stream: String) {
    for seq in 0..n {
        let (producer, tenant, stream) = (producer.clone(), tenant.clone(), stream.clone());
        produce_big(w, producer, tenant, seq, stream, 200).await;
    }
}

#[then(
    regex = r#"^tenant "(\w+)" reads batches (\d+) on from message (\d+) of durable stream "([\w-]+)"$"#
)]
async fn reads_batches(w: &mut Mesh, tenant: String, first: u64, n: u64, stream: String) {
    let (status, _, said) = asked(w, &tenant, &[], &format!("{}?message={n}", path(&stream)));
    assert_eq!(status, 200);
    let want: String = (first..).map(big).take(said.len() >> 16).collect();
    assert!(!said.is_empty() && said == want, "{}", said.len());
}
