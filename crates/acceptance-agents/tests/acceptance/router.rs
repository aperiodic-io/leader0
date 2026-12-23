//! The trace router (features/router.feature): `leader0_router::spawn`, as a program that runs
//! the gateway as a library calls it, on the scenario's node and a destination of its own.

use super::*;
use leader0_acceptance::sdk;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};

/// An event cut short, which no OTLP decoder reads.
const BROKEN: &[u8] = b"\x0a\x05ab";

/// The span ids of each request the destination took, in order.
#[derive(Default)]
pub struct Taken(Arc<Mutex<Vec<[u8; 8]>>>);

fn route_events() -> ExtentsWriter {
    ExtentsWriter::new(Some(Default::default()))
}

#[given(
    regex = r#"^the route stream of tenant "(\w+)" holds (\d+) spans(, with an event that does not decode after the first)?$"#
)]
async fn route_stream_holds(w: &mut Mesh, tenant: String, n: u8, broken: String) {
    let client = sdk(w);
    let p = client.producer(&leader0_router::route_stream(&tenant, 0), "door");
    let mut p = p.with_hook(route_events());
    for i in 1..=n {
        let span = leader0_otlp::Span {
            trace_id: [1; 16],
            span_id: [i; 8],
            name: "chat".into(),
            ..Default::default()
        };
        p.send(0, &[], &leader0_otlp::encode_spans(&[span]));
        if i == 1 && !broken.is_empty() {
            p.send(0, &[], BROKEN);
        }
    }
    p.sync().await.unwrap();
}

/// One request of `s`: its body.
async fn request(s: &mut tokio::io::BufReader<tokio::net::TcpStream>) -> Option<Vec<u8>> {
    let mut len = 0;
    loop {
        let mut line = String::new();
        if s.read_line(&mut line).await.ok()? == 0 {
            return None;
        }
        if let Some(n) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            len = n.trim().parse().unwrap();
        }
        if line == "\r\n" {
            break;
        }
    }
    let mut body = vec![0; len];
    s.read_exact(&mut body).await.ok()?;
    Some(body)
}

#[when(
    regex = r#"^the trace router delivers tenant "(\w+)"'s spans to a destination that answers 503 to its first (\d+) sends$"#
)]
async fn router_delivers(w: &mut Mesh, tenant: String, mut refused: usize) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1/traces", l.local_addr().unwrap());
    let taken = w.ext.get::<Taken>().0.clone();
    tokio::spawn(async move {
        while let Ok((s, _)) = l.accept().await {
            let mut s = tokio::io::BufReader::new(s);
            let Some(body) = request(&mut s).await else {
                continue;
            };
            // (a collector refuses a request that does not decode whole, for good)
            let status = match leader0_otlp::decode_protobuf::<leader0_otlp::Span>(&body) {
                _ if refused > 0 => {
                    refused -= 1;
                    "503 Service Unavailable"
                }
                Err(_) => "400 Bad Request",
                Ok(d) => {
                    let ids = d.records.iter().map(|s| s.span_id);
                    taken.lock().unwrap().extend(ids);
                    "200 OK"
                }
            };
            let answer =
                format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
            let _ = s.write_all(answer.as_bytes()).await;
        }
    });
    let section = serde_json::json!({
        "shards": 1, "allow_private": true,
        "prefixes": {&tenant: {"destinations": {"collector": {"otlp_http": url}}}},
    });
    leader0_router::spawn(&sdk(w), &section, Arc::new(|_, _, _| {})).unwrap();
}

#[then(regex = r"^the destination takes the (\d+) spans, in order$")]
async fn destination_takes(w: &mut Mesh, n: u8) {
    // (the lease's 10 s, and the 26 s at most that 9 refused sends are waited after, each
    // several times over on a loaded machine)
    let deadline = Instant::now() + Duration::from_secs(120);
    let taken = w.ext.get::<Taken>().0.clone();
    while taken.lock().unwrap().len() < n as usize {
        if Instant::now() > deadline {
            panic!("the destination took {:?}", taken.lock().unwrap());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let want: Vec<_> = (1..=n).map(|i| [i; 8]).collect();
    assert_eq!(*taken.lock().unwrap(), want);
}

#[then(
    regex = r#"^the destination's dead letters for tenant "(\w+)" are (none|the event that does not decode alone)$"#
)]
async fn dead_letters(w: &mut Mesh, tenant: String, what: String) {
    use base64::Engine;
    let want: &[&[u8]] = if what == "none" { &[] } else { &[BROKEN] };
    let stream = leader0_router::dead_stream(&tenant, "collector");
    // (its letter is stored after the others are delivered)
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let c = sdk(w).consumer_at(&stream, Default::default());
        let mut c = c.with_hook(ExtentsReader::new(true));
        let held: Vec<Vec<u8>> = (c.poll(1 << 20).await.unwrap().iter())
            .map(|e| {
                let j: serde_json::Value = serde_json::from_slice(&e.payload).unwrap();
                let request = j["request"].as_str().unwrap();
                let b64 = base64::engine::general_purpose::STANDARD;
                b64.decode(request).unwrap()
            })
            .collect();
        if held == want {
            return;
        }
        assert!(
            held.len() < want.len() && Instant::now() < deadline,
            "dead letters: {held:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
