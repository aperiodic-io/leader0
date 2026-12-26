//! Model-based tests of the HTTP door on an in-process node over loopback: sessions
//! sent whole over HTTP against the list of what was sent, read back in pages, by a tail that
//! reconnects, and by the SDK through the frames door.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

mod model {
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::{Method, Request, StatusCode};
    use hyper_util::rt::TokioIo;
    use leader0_client_agents::{ConsumerExt as _, ProducerExt as _};
    use leader0_gateway::http::{event_body, percent_encode};
    use leader0_gateway::{Config, Doors};
    use leader0_node_agents::Node;
    use leader0_wire::serve::TokenConfig;
    use proptest::prelude::*;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    /// A node on loopback and a gateway with both doors, which reaches the node through a relay
    /// that can hold the node's answers back (`hold`).
    struct Service {
        /// The node and its runtime, so that a test can stop it (None: stopped).
        node: Option<(Arc<Node>, tokio::runtime::Runtime)>,
        /// The node's port, held until the node listens on it.
        _port_held: tokio::net::TcpSocket,
        at: SocketAddr,
        /// While set, what the node answers does not reach the gateway: an append is stored and
        /// its outcome not known.
        hold: Arc<AtomicBool>,
        doors: Doors,
        /// The gateway's config, for a second gateway of the same node.
        cfg: Config,
        _dir: tempfile::TempDir,
    }

    impl Drop for Service {
        fn drop(&mut self) {
            if let Some((_, rt)) = self.node.take() {
                rt.shutdown_background();
            }
        }
    }

    /// A relay to the node at `to`: requests pass, and answers too while `hold` is not set.
    async fn relay(to: SocketAddr, hold: Arc<AtomicBool>) -> SocketAddr {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((from, _)) = l.accept().await {
                // (the node is stopped: the connection closes)
                let Ok(to) = tokio::net::TcpStream::connect(to).await else {
                    continue;
                };
                let hold = hold.clone();
                tokio::spawn(async move {
                    let ((mut fr, mut fw), (mut tr, mut tw)) = (from.into_split(), to.into_split());
                    let answers = async {
                        let mut buf = vec![0u8; 64 << 10];
                        while let Ok(n @ 1..) = tr.read(&mut buf).await {
                            while hold.load(Ordering::Relaxed) {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                            if fw.write_all(&buf[..n]).await.is_err() {
                                return;
                            }
                        }
                    };
                    tokio::select! {
                        _ = tokio::io::copy(&mut fr, &mut tw) => {}
                        () = answers => {}
                    }
                });
            }
        });
        at
    }

    fn tenant(token: &str, prefix: &str, write: bool) -> TokenConfig {
        TokenConfig {
            token: token.into(),
            prefixes: vec![prefix.into()],
            read: true,
            write,
            append_bytes_per_s: None,
        }
    }

    async fn service(open_streams: usize) -> Service {
        service_with(|cfg| cfg.open_streams = open_streams).await
    }

    /// `service`, its gateway's config changed by `change`.
    async fn service_with(change: impl FnOnce(&mut Config)) -> Service {
        let dir = tempfile::tempdir().unwrap();
        let (held, at) = leader0_node::test_util::reserve();
        let mut c = leader0_node::test_util::single(0, "d0", dir.path().join("n0"), "tok".into());
        c.listen_tcp = Some(at);
        c.segment_size = 1 << 20;
        // sessions under `aged/` are an extents class kept 6 s: a log idle 3 s is closed
        let aged = leader0_node::node::StreamConfig {
            retention_ms: Some(6000),
            extents: true,
            ..Default::default()
        };
        c.streams.insert("aged/*".into(), aged);
        c.retention_interval_ms = 100;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let start = async {
            let n = Node::open_as(c).await.unwrap();
            n.spawn_listeners().await.unwrap();
            n
        };
        let node = rt.spawn(start).await.unwrap();
        let hold = Arc::new(AtomicBool::new(false));
        let through = relay(at, hold.clone()).await;
        let mut cfg = Config {
            listen_tcp: Some("127.0.0.1:0".parse().unwrap()),
            listen_http: Some("127.0.0.1:0".parse().unwrap()),
            listen_kafka: None,
            kafka_advertised_addr: None,
            tls: None,
            nodes: vec![format!("tcp://{through}")],
            node_token: "tok".into(),
            tokens: vec![
                tenant("acme", "acme/", true),
                tenant("acme-reads", "acme/", false),
                tenant("bolt", "bolt/", true),
                tenant("aged", "aged/", true),
                TokenConfig {
                    prefixes: vec!["acme/".into(), "bolt/".into()],
                    ..tenant("both", "", false)
                },
            ],
            inflight_bytes: 64 << 20,
            rpc_timeout_ms: 2000,
            max_conns: leader0_gateway::frames::MAX_CONNS,
            tenant_feeds: leader0_gateway::frames::TENANT_FEEDS,
            append_deadline_ms: 30_000,
            body_timeout_ms: 30_000,
            tail_max_ms: 3_600_000,
            write_timeout_ms: 30_000,
            usage_interval_ms: 60_000,
            stored_interval_ms: 3_600_000,
            open_streams: 100,
            writers_bytes: 1 << 30,
            writer_idle_ms: 300_000,
            share_secret: None,
            proxy_upstreams: Default::default(),
            cors_origins: vec![],
            public_url: None,
            router: None,
        };
        change(&mut cfg);
        let doors = leader0_gateway::open_with(
            cfg.clone(),
            leader0_gateway::DEFAULT_ADMIT,
            leader0_gateway_community::PRODUCTS,
        )
        .await
        .unwrap();
        Service {
            node: Some((node, rt)),
            _port_held: held,
            at,
            hold,
            doors,
            cfg,
            _dir: dir,
        }
    }

    /// One request on a connection (plain, or TLS over it): the status and the body.
    async fn request(
        io: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
        method: Method,
        path: &str,
        token: &str,
        body: Vec<u8>,
    ) -> (StatusCode, Vec<u8>) {
        let (mut tx, conn) = hyper::client::conn::http1::handshake(TokioIo::new(io))
            .await
            .unwrap();
        tokio::spawn(conn);
        let mut req = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "gateway");
        if !token.is_empty() {
            req = req.header("authorization", format!("Bearer {token}"));
        }
        let resp = tx
            .send_request(req.body(Full::new(Bytes::from(body))).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let body = resp.into_body().collect().await.unwrap();
        (status, body.to_bytes().to_vec())
    }

    /// One request written as bytes, for what a well-behaved client would not send: what
    /// comes back until the door closes the connection or says nothing for a second.
    async fn raw(at: SocketAddr, request: &[u8], then_close: bool) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
        s.write_all(request).await.unwrap();
        if then_close {
            s.shutdown().await.unwrap();
        }
        let mut answer = vec![];
        let mut buf = [0u8; 4096];
        while let Ok(Ok(n @ 1..)) =
            tokio::time::timeout(Duration::from_secs(1), s.read(&mut buf)).await
        {
            answer.extend(&buf[..n]);
        }
        String::from_utf8_lossy(&answer).into_owned()
    }

    /// The longest a tail is waited on for what it means: its next message, and the events a
    /// test wants of it. The nodes and the door commit and answer through fsyncs, and on a
    /// loaded runner the 10 s this was ran out ("nothing from the tail for 10 s"). The door
    /// says "nothing new" every 15 s meanwhile, so `events` counts the whole wait.
    const PATIENCE: Duration = Duration::from_secs(120);

    /// An open tail: its messages as they come.
    struct Tail {
        body: hyper::body::Incoming,
        text: String,
    }

    impl Tail {
        /// The next message, to its empty line. None: the door ended the tail.
        async fn message(&mut self) -> Option<String> {
            loop {
                if let Some(end) = self.text.find("\n\n") {
                    return Some(self.text.drain(..end + 2).collect());
                }
                let frame = tokio::time::timeout(PATIENCE, self.body.frame());
                let frame = frame.await.expect("nothing from the tail for PATIENCE")?;
                self.text
                    .push_str(std::str::from_utf8(frame.unwrap().data_ref().unwrap()).unwrap());
            }
        }

        /// The bodies of the events of its next messages, until `want` events came, with the
        /// id of the last message.
        async fn events(&mut self, want: usize) -> (Vec<Vec<u8>>, String) {
            let (mut events, mut id) = (vec![], String::new());
            let end = tokio::time::Instant::now() + PATIENCE;
            while events.len() < want {
                assert!(
                    tokio::time::Instant::now() < end,
                    "{} of {want} events in {PATIENCE:?}",
                    events.len()
                );
                let message = self.message().await;
                let message = message
                    .unwrap_or_else(|| panic!("{} of {want} events, then the end", events.len()));
                for line in message.lines() {
                    if let Some(v) = line.strip_prefix("id: ") {
                        id = v.to_string();
                    } else if let Some(v) = line.strip_prefix("data: ") {
                        let page: serde_json::Value = serde_json::from_str(v).unwrap();
                        assert_eq!(
                            page["cursor"].as_str(),
                            Some(id.as_str()),
                            "a message's id is its position"
                        );
                        let page = page["events"].as_array().unwrap();
                        events.extend(page.iter().map(|e| event_body(e).unwrap()));
                    }
                }
            }
            (events, id)
        }
    }

    impl Service {
        fn http(&self) -> SocketAddr {
            self.doors.http.unwrap()
        }

        /// Stops the node as a crash does: its tasks end and its connections close.
        async fn stop(&mut self) {
            self.node.take().unwrap().1.shutdown_background();
            while tokio::net::TcpStream::connect(self.at).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        /// One request on a connection of its own: the status and the body.
        async fn call(
            &self,
            method: Method,
            path: &str,
            token: &str,
            body: Vec<u8>,
        ) -> (StatusCode, Vec<u8>) {
            let s = tokio::net::TcpStream::connect(self.http()).await.unwrap();
            request(s, method, path, token, body).await
        }

        async fn json(
            &self,
            method: Method,
            path: &str,
            token: &str,
            body: Vec<u8>,
        ) -> (StatusCode, serde_json::Value) {
            let (status, raw) = self.call(method, path, token, body).await;
            let v = serde_json::from_slice(&raw)
                .unwrap_or_else(|_| panic!("not JSON: {}", String::from_utf8_lossy(&raw)));
            (status, v)
        }

        async fn append(
            &self,
            stream: &str,
            token: &str,
            body: &[u8],
        ) -> (StatusCode, serde_json::Value) {
            let path = format!("/v1/streams/{}/events", percent_encode(stream));
            self.json(Method::POST, &path, token, body.to_vec()).await
        }

        /// Every event of `stream` from `cursor`, read in pages of about `max_bytes` of stored
        /// batches: the bodies, and the position at the end.
        async fn read(
            &self,
            stream: &str,
            token: &str,
            mut cursor: String,
            max_bytes: u32,
        ) -> (Vec<Vec<u8>>, String) {
            let mut all = vec![];
            loop {
                let path = format!(
                    "/v1/streams/{}/events?cursor={cursor}&max_bytes={max_bytes}",
                    percent_encode(stream)
                );
                let (status, page) = self.json(Method::GET, &path, token, vec![]).await;
                assert_eq!(status, StatusCode::OK, "{page}");
                let events = page["events"].as_array().unwrap();
                cursor = page["cursor"].as_str().unwrap().to_string();
                if events.is_empty() {
                    return (all, cursor);
                }
                all.extend(events.iter().map(|e| event_body(e).unwrap()));
            }
        }

        async fn open_tail(
            &self,
            stream: &str,
            token: &str,
            cursor: &str,
            last_event_id: Option<&str>,
        ) -> Tail {
            let s = tokio::net::TcpStream::connect(self.http()).await.unwrap();
            let (mut tx, conn) = hyper::client::conn::http1::handshake(TokioIo::new(s))
                .await
                .unwrap();
            tokio::spawn(conn);
            let path = format!(
                "/v1/streams/{}/tail?cursor={cursor}",
                percent_encode(stream)
            );
            let mut req = Request::get(path)
                .header("host", "gateway")
                .header("authorization", format!("Bearer {token}"));
            if let Some(id) = last_event_id {
                req = req.header("last-event-id", id);
            }
            let resp = tx
                .send_request(req.body(Full::new(Bytes::new())).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(resp.headers()["content-type"], "text/event-stream");
            Tail {
                body: resp.into_body(),
                text: String::new(),
            }
        }

        /// Opens a tail and returns the bodies of the events of its first messages, until
        /// `want` events came, with the id of the last message.
        async fn tail(
            &self,
            stream: &str,
            token: &str,
            cursor: &str,
            last_event_id: Option<&str>,
            want: usize,
        ) -> (Vec<Vec<u8>>, String) {
            let mut tail = self.open_tail(stream, token, cursor, last_event_id).await;
            tail.events(want).await
        }

        /// Waits until a tail has read to its stream's end and waits on a node for the
        /// stream's next batch.
        async fn tail_waits(&self) {
            // (the feed it left to read is gone from its node by then)
            tokio::time::sleep(Duration::from_millis(100)).await;
            while self.node.as_ref().unwrap().0.store.watched() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        /// The bytes the node holds of `stream`.
        fn stored(&self, stream: &str) -> u64 {
            let (node, _) = self.node.as_ref().unwrap();
            node.store.stream_bytes(stream)
        }
    }

    /// The requests of an agent's session: each the conversation so far and what the turn
    /// adds, `(seed, bytes)` a turn.
    fn session(turns: &[(u8, usize)]) -> Vec<Vec<u8>> {
        let mut context =
            b"{\"system\":\"You are an agent. Tools: read, write, run.\",\"messages\":[".to_vec();
        let mut out = vec![];
        for (i, (seed, n)) in turns.iter().enumerate() {
            let words: String = (0..*n)
                .map(|j| (b'a' + ((j * 7 + *seed as usize * 13 + i) % 26) as u8) as char)
                .collect();
            context.extend(format!("{{\"turn\":{i},\"content\":\"{words}\"}},").as_bytes());
            out.push(context.clone());
        }
        out
    }

    async fn run(turns: Vec<(u8, usize)>, page: u32, resume: usize) -> Result<(), TestCaseError> {
        let s = service(100).await;
        let sent = session(&turns);
        let stream = "acme/session-1";
        let mut seqs = vec![];
        for body in &sent {
            let (status, at) = s.append(stream, "acme", body).await;
            prop_assert_eq!(status, StatusCode::OK, "{}", at);
            seqs.push(at["seq"].as_u64().unwrap());
        }
        prop_assert!(
            seqs.windows(2).all(|w| w[0] < w[1]),
            "each event has its own place: {:?}",
            seqs
        );
        // read back in pages of any size: every request, whole, once, in order
        let (got, end) = s.read(stream, "acme", String::new(), page).await;
        prop_assert!(
            got == sent,
            "{} events read, {} sent",
            got.len(),
            sent.len()
        );
        // from the end there is nothing; a read-only token reads the same
        prop_assert_eq!(
            s.read(stream, "acme-reads", end.clone(), page)
                .await
                .0
                .len(),
            0
        );
        // a tail from the start gets them all, and one that reconnects with the id of a
        // message gets what came after that message and nothing before it
        let first = resume.min(sent.len()).max(1);
        let (head, id) = s.tail(stream, "acme", "", None, first).await;
        prop_assert!(
            head[..] == sent[..head.len()],
            "the tail's first {} events",
            head.len()
        );
        if head.len() < sent.len() {
            let (rest, _) = s
                .tail(stream, "acme", "", Some(&id), sent.len() - head.len())
                .await;
            prop_assert!(rest[..] == sent[head.len()..], "the tail after a reconnect");
        }
        // the SDK through the frames door reads what HTTP wrote
        let frames = format!("tcp://{}", s.doors.frames.unwrap());
        let client = leader0_client::Client::connect(&[frames], "acme").unwrap();
        let mut r = client
            .consumer_at(stream, Default::default())
            .with_hook(leader0_client_agents::ExtentsReader::default());
        r.set_extents(true);
        let mut by_sdk = vec![];
        while by_sdk.len() < sent.len() {
            let evs = r.poll(1 << 20).await.unwrap();
            prop_assert!(
                !evs.is_empty(),
                "the SDK read {} of {}",
                by_sdk.len(),
                sent.len()
            );
            by_sdk.extend(evs.into_iter().map(|e| e.payload.to_vec()));
        }
        prop_assert!(by_sdk == sent, "the SDK's read");
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(6))]

        /// Why: a client with no SDK sends each request of its session whole and must get
        /// each back whole: by a read in pages of any size, by a tail from the start, by a
        /// tail that reconnects where it stopped, and by the SDK. The codec at the server may
        /// change what is stored and never what is read.
        #[test]
        fn a_session_sent_whole_over_http_reads_back_whole_however_it_is_read(
            turns in prop::collection::vec((any::<u8>(), 1usize..3000), 1..14),
            page in prop_oneof![Just(1u32), 200u32..4000, Just(1 << 20)],
            resume in 1usize..14,
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
            rt.block_on(run(turns, page, resume))?;
        }
    }

    /// Why: the point of the codec at the server is that a session's re-sent context is
    /// stored once whoever sends it. Fifty requests of a growing conversation sent whole over
    /// HTTP must take a small fraction of their bytes on a node, and a session the SDK
    /// encoded itself must read back whole over HTTP.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn re_sent_context_is_stored_once_whether_the_client_or_the_gateway_encodes_it() {
        let s = service(100).await;
        let sent = session(&vec![(3, 2000); 50]);
        let total: usize = sent.iter().map(Vec::len).sum();
        for body in &sent {
            assert_eq!(
                s.append("acme/by-http", "acme", body).await.0,
                StatusCode::OK
            );
        }
        let stored = s.stored("acme/by-http");
        assert!(
            stored * 10 < total as u64,
            "{stored} bytes stored for {total} sent"
        );
        // the same session by the SDK, through the frames door
        let frames = format!("tcp://{}", s.doors.frames.unwrap());
        let client = leader0_client::Client::connect(&[frames], "acme").unwrap();
        let mut p = client
            .producer("acme/by-sdk", "agent")
            .with_hook(leader0_client_agents::ExtentsWriter::default());
        p.set_extents(Some(Default::default()));
        for (i, body) in sent.iter().enumerate() {
            p.send(i as u64, &[], body);
            p.sync().await.unwrap();
        }
        let (got, _) = s.read("acme/by-sdk", "acme", String::new(), 1 << 20).await;
        assert!(
            got == sent,
            "{} of {} read back over HTTP",
            got.len(),
            sent.len()
        );
        // bytes that are not text come back as they were
        let binary: Vec<u8> = (0..=255u8).cycle().take(3000).collect();
        assert_eq!(
            s.append("acme/binary", "acme", &binary).await.0,
            StatusCode::OK
        );
        assert_eq!(
            s.read("acme/binary", "acme", String::new(), 1 << 20)
                .await
                .0,
            [binary]
        );
    }

    /// An event the client encoded (`extents::Encoder`) appended through the door at `at`
    /// with its key: the status and the answer.
    async fn append_encoded(
        at: SocketAddr,
        stream: &str,
        key: &str,
        time_us: u64,
        body: &[u8],
    ) -> (StatusCode, serde_json::Value) {
        append_encoded_as(at, "acme", stream, key, time_us, body).await
    }

    /// `append_encoded`, with `token`.
    async fn append_encoded_as(
        at: SocketAddr,
        token: &str,
        stream: &str,
        key: &str,
        time_us: u64,
        body: &[u8],
    ) -> (StatusCode, serde_json::Value) {
        let s = tokio::net::TcpStream::connect(at).await.unwrap();
        let (mut tx, conn) = hyper::client::conn::http1::handshake(TokioIo::new(s))
            .await
            .unwrap();
        tokio::spawn(conn);
        let req = Request::post(format!("/v1/streams/{}/events", percent_encode(stream)))
            .header("host", "gateway")
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", leader0_gateway::http::EXTENTS)
            .header("idempotency-key", key)
            .header("leader0-time-us", time_us.to_string())
            .body(Full::new(Bytes::copy_from_slice(body)))
            .unwrap();
        let resp = tx.send_request(req).await.unwrap();
        let status = resp.status();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&body).unwrap_or_default())
    }

    /// Why: a client with the codec sends what each request adds, and over the internet an
    /// answer gets lost. Its retry, with the same key, through this gateway or another one
    /// (a restarted one keeps nothing either), must find the event stored and store it no
    /// second time; and a reader gets each request back whole, once, in order. Spec:
    /// `Door` (`crates/models/src/client.rs`) (`SameBytes`, `SameKey`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_encoded_event_retried_with_its_key_through_any_gateway_is_stored_once() {
        let s = service(100).await;
        let other = leader0_gateway::open_with(
            s.cfg.clone(),
            leader0_gateway::DEFAULT_ADMIT,
            leader0_gateway_community::PRODUCTS,
        )
        .await
        .unwrap()
        .http
        .unwrap();
        let stream = "acme/coded";
        let sent = session(&[(5, 1500); 12]);
        let mut enc = leader0_wire_agents::extents::Encoder::new(Default::default());
        let mut seq = 0;
        for (i, ev) in sent.iter().enumerate() {
            let body = enc.encode(seq, ev).unwrap();
            let key = format!("sdk-1:7:{seq}");
            let (status, at) = append_encoded(s.http(), stream, &key, i as u64, &body).await;
            assert_eq!(status, StatusCode::OK, "{at}");
            assert_eq!(
                (at["writer"].as_str(), at["epoch"].as_u64()),
                (Some("sdk-1"), Some(7))
            );
            assert_eq!(at["seq"].as_u64(), Some(seq), "{at}");
            // the answer was lost: the same request again, here and through the other door
            for door in [s.http(), other] {
                let again = append_encoded(door, stream, &key, i as u64, &body).await;
                assert_eq!(again, (StatusCode::OK, at.clone()), "a retry of {key}");
            }
            seq = at["next_seq"].as_u64().unwrap();
        }
        let (got, _) = s.read(stream, "acme", String::new(), 1 << 20).await;
        assert!(
            got == sent,
            "{} events read, {} sent",
            got.len(),
            sent.len()
        );
        // it stored what the requests add, not the requests
        let total: usize = sent.iter().map(Vec::len).sum();
        assert!(
            s.stored(stream) * 5 < total as u64,
            "{} for {total}",
            s.stored(stream)
        );
        // the key with other bytes is a conflict: nothing of them is stored
        let other_bytes = leader0_wire_agents::extents::Encoder::new(Default::default())
            .encode(0, b"another event")
            .unwrap();
        let (status, why) = append_encoded(s.http(), stream, "sdk-1:7:0", 0, &other_bytes).await;
        assert_eq!(status, StatusCode::CONFLICT, "{why}");
        // what is not an encoded event, or not a key, is refused before it is sent
        for (key, body) in [
            ("sdk-2:1:0", &b"not a recipe"[..]),
            ("sdk-2:1", &sent[0][..]),
        ] {
            let (status, why) = append_encoded(s.http(), stream, key, 0, body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{key}: {why}");
        }
        let (got, _) = s.read(stream, "acme", String::new(), 1 << 20).await;
        assert_eq!(got.len(), sent.len(), "a refused request stored nothing");
    }

    /// Why: the door takes an event of at most `MAX_EVENT` bytes. A frame of a few bytes may
    /// claim more (its length is what it says): every reader of the stream would rebuild it,
    /// here on a shared gateway, so it is refused before it is stored.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_encoded_event_that_rebuilds_past_the_door_s_bound_is_refused() {
        let s = service(100).await;
        // version, a root one back, one zstd frame that says `claim` bytes (an 8-byte length,
        // a window, a checksum) and holds an empty last block
        let recipe = |claim: u64| {
            let mut body = vec![leader0_wire_agents::extents::VERSION, 1];
            body.extend([0x28, 0xb5, 0x2f, 0xfd, 0xc4, 0]);
            body.extend(claim.to_le_bytes());
            body.extend([1, 0, 0, 0, 0, 0, 0]);
            body
        };
        let most = leader0_gateway::http::MAX_EVENT as u64;
        // (at the bound it is taken: its readers judge its copy)
        let (status, why) =
            append_encoded(s.http(), "acme/at-bound", "sdk-3:1:1", 0, &recipe(most)).await;
        assert_eq!(status, StatusCode::OK, "{why}");
        let body = recipe(most + 1);
        let (status, why) = append_encoded(s.http(), "acme/coded", "sdk-3:1:1", 0, &body).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{why}");
        let (got, _) = s.read("acme/coded", "acme", String::new(), 1 << 20).await;
        assert!(
            got.is_empty() && s.stored("acme/coded") == 0,
            "nothing stored"
        );
    }

    /// Why: an encoded event with no answer in time may be stored. The door must say it does
    /// not know (503), never that nothing was stored (409): a client told 409 sends the event
    /// again in a new log, a second copy if the first is there. And an event sent whole takes
    /// the door's time, in microseconds, as before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_encoded_event_of_unknown_outcome_is_503_and_a_whole_one_has_the_door_s_time() {
        let s = service_with(|cfg| cfg.append_deadline_ms = 600).await;
        let before = leader0_client::now_ms() * 1000;
        assert_eq!(
            s.append("acme/whole", "acme", b"one").await.0,
            StatusCode::OK
        );
        let (_, page) = s
            .json(
                Method::GET,
                "/v1/streams/acme%2Fwhole/events",
                "acme",
                vec![],
            )
            .await;
        let time = page["events"][0]["time_us"].as_u64().unwrap();
        assert!(
            (before..=leader0_client::now_ms() * 1000).contains(&time),
            "{page}"
        );
        s.hold.store(true, Ordering::Relaxed);
        let body = leader0_wire_agents::extents::Encoder::new(Default::default())
            .encode(0, b"an event")
            .unwrap();
        let (status, why) = append_encoded(s.http(), "acme/coded", "sdk-1:7:0", 0, &body).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{why}");
        assert!(why["error"].as_str().unwrap().contains("unknown"), "{why}");
    }

    /// Why: a node takes a cursor of at most `MAX_CURSOR_LOGS` writer logs, and the door cut
    /// a position's token at 64 KiB, about 1,400 logs of short names: a position the
    /// readers' fold had not folded yet (it folds from a quarter of the cap) was refused as
    /// "not a position", and one over the cap was decoded and sent on. A position at the cap is read from; one past it is refused here, saying
    /// why. (A URL holds no token that long: a URI is at most 64 KiB, for the client's
    /// library as for the door's. A tail is resumed by `Last-Event-ID`, which can.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_position_up_to_what_a_node_takes_is_read_from_and_one_past_it_refused_here() {
        use leader0_node::proto::{LogId, MAX_CURSOR_LOGS};
        let s = service(100).await;
        assert_eq!(s.append("acme/s", "acme", b"x").await.0, StatusCode::OK);
        // (logs of a writer no node holds: the stream's one event is after all of them)
        let token = |n: u64| {
            let log = |epoch| LogId {
                stream: "acme/s".into(),
                writer: "old".into(),
                epoch,
            };
            let cursor: leader0_client::Cursor = (0..n).map(|e| (log(e), 0)).collect();
            leader0_gateway::http::cursor_token(&cursor, "acme/s")
        };
        let at = MAX_CURSOR_LOGS as u64;
        let (got, _) = s.tail("acme/s", "acme", "", Some(&token(at)), 1).await;
        assert_eq!(got, [b"x".to_vec()]);
        // one more: refused by the door
        let io = tokio::net::TcpStream::connect(s.http()).await.unwrap();
        let (mut tx, conn) = hyper::client::conn::http1::handshake(TokioIo::new(io))
            .await
            .unwrap();
        tokio::spawn(conn);
        let req = Request::get("/v1/streams/acme/s/tail")
            .header("host", "gateway")
            .header("authorization", "Bearer acme")
            .header("last-event-id", token(at + 1));
        let resp = tx
            .send_request(req.body(Full::new(Bytes::new())).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let why: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let why = why["error"].as_str().unwrap_or_default();
        assert!(why.contains("at most 4096 writer logs"), "{why}");
    }

    /// Why: the HTTP door is a stranger's first contact. Every request without a tenant's
    /// token, outside its prefix, beyond what its token may do, or malformed must get a
    /// status that says which, and must store and reveal nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_http_door_refuses_what_is_not_the_tenant_s_and_says_why() {
        let s = service(100).await;
        assert_eq!(
            s.append("bolt/session-1", "bolt", b"theirs").await.0,
            StatusCode::OK
        );
        assert_eq!(
            s.append("acme/session-1", "acme", b"ours").await.0,
            StatusCode::OK
        );
        let get =
            |path: &'static str, token: &'static str| s.json(Method::GET, path, token, vec![]);
        // no token, a token that is no tenant's, the nodes' own token
        for token in ["", "nobody", "tok"] {
            assert_eq!(
                get("/v1/streams/acme/session-1/events", token).await.0,
                StatusCode::UNAUTHORIZED
            );
            assert_eq!(
                s.append("acme/session-1", token, b"x").await.0,
                StatusCode::UNAUTHORIZED
            );
        }
        assert_eq!(get("/health", "").await.0, StatusCode::OK);
        // another tenant's stream, by every request about a stream
        assert_eq!(
            s.append("bolt/session-1", "acme", b"x").await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            get("/v1/streams/bolt/session-1/events", "acme").await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            get("/v1/streams/bolt/session-1/tail", "acme").await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            s.json(Method::DELETE, "/v1/streams/bolt/session-1", "acme", vec![])
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            get("/v1/streams?prefix=bolt/", "acme").await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            get("/v1/streams?prefix=", "acme").await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            s.read("bolt/session-1", "bolt", String::new(), 1 << 20)
                .await
                .0,
            [b"theirs".to_vec()]
        );
        // a token that only reads
        assert_eq!(
            s.append("acme/session-1", "acme-reads", b"x").await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            s.json(
                Method::DELETE,
                "/v1/streams/acme/session-1",
                "acme-reads",
                vec![]
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        // what this door does not know, and what does not decode
        assert_eq!(get("/v1/nodes", "acme").await.0, StatusCode::NOT_FOUND);
        assert_eq!(
            get("/v1/streams/__positions/events", "acme").await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            get(
                "/v1/streams/acme/session-1/events?cursor=not-a-position",
                "acme"
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            get("/v1/streams/acme/session-1/tail?cursor=!!", "acme")
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            get("/v1/streams/acme/session-1/events?cursor=%zz", "acme")
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
        // a token of two prefixes says which one it lists
        let (status, why) = get("/v1/streams", "both").await;
        assert_eq!(
            (status, why["error"].as_str()),
            (StatusCode::BAD_REQUEST, Some("which prefix"))
        );
        let (status, list) = get("/v1/streams?prefix=bolt/", "both").await;
        assert_eq!(
            (status, &list["streams"]),
            (StatusCode::OK, &serde_json::json!(["bolt/session-1"]))
        );
        // an event whose length is not said first is not read: there is no room to keep
        // for it and no rate to count it against
        let head = "POST /v1/streams/acme/session-1/events HTTP/1.1\r\nhost: g\r\nconnection: close\r\nauthorization: Bearer acme\r\n";
        let chunked = format!("{head}transfer-encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n");
        let answer = raw(s.http(), chunked.as_bytes(), false).await;
        assert!(
            answer.starts_with("HTTP/1.1 411") && answer.contains("Content-Length"),
            "{answer}"
        );
        // an event cut short (its client gone, or wrong about its length) is not stored as
        // the part that came
        let short = format!("{head}content-length: 10\r\n\r\nabc");
        let answer = raw(s.http(), short.as_bytes(), true).await;
        assert!(answer.starts_with("HTTP/1.1 400"), "{answer}");
        // nothing was stored by any of it
        assert_eq!(
            s.read("acme/session-1", "acme", String::new(), 1 << 20)
                .await
                .0,
            [b"ours".to_vec()]
        );
        // an event over the door's limit is refused on its length, before it is read
        let mut raw = tokio::net::TcpStream::connect(s.http()).await.unwrap();
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let head = format!(
            "POST /v1/streams/acme/big/events HTTP/1.1\r\nhost: g\r\nauthorization: Bearer acme\r\ncontent-length: {}\r\n\r\n",
            (64usize << 20) + 1
        );
        raw.write_all(head.as_bytes()).await.unwrap();
        let mut answer = vec![0u8; 64];
        let n = raw.read(&mut answer).await.unwrap();
        assert!(
            String::from_utf8_lossy(&answer[..n]).starts_with("HTTP/1.1 413"),
            "{}",
            String::from_utf8_lossy(&answer[..n])
        );
        assert_eq!(
            s.append("acme/session-1", "acme", b"more").await.0,
            StatusCode::OK
        );
    }

    /// Why: a share link reads its stream and nothing else, whichever product's route it is sent
    /// to: a request that carries one is refused there, not served by the token beside it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_share_link_is_refused_by_every_product_s_route() {
        let s = service(100).await;
        for (method, path) in [
            (Method::GET, "/v1/stream/x"),
            (Method::POST, "/v1/traces"),
            (Method::POST, "/v1/proxy/none/x"),
            (Method::POST, "/mcp"),
            (Method::POST, "/a2a/x"),
        ] {
            let shared = format!("{path}?share=x");
            let (status, said) = s.json(method.clone(), &shared, "acme", vec![]).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {said}");
            assert_eq!(said["error"], leader0_gateway::http::SHARE_ONLY_READS);
        }
    }

    /// Why: a tenant lists its sessions and deletes one over HTTP; a session deleted is gone
    /// from the list and from reads, and its name works again from an empty stream. And the
    /// door keeps a writer for a bounded number of sessions: past it the idlest goes, and
    /// its session still reads back whole when it is written again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sessions_are_listed_deleted_and_written_past_the_door_s_open_writers() {
        let s = service(2).await;
        let names: Vec<String> = (0..5).map(|i| format!("acme/session-{i}")).collect();
        let sent = session(&[(1, 500), (2, 500), (3, 500)]);
        // interleaved, so that every session's writer is put out and made again
        for body in &sent {
            for name in &names {
                assert_eq!(s.append(name, "acme", body).await.0, StatusCode::OK);
            }
        }
        for name in &names {
            assert!(
                s.read(name, "acme", String::new(), 1 << 20).await.0 == sent,
                "{name}"
            );
        }
        // the list, a tenant's one prefix by default, in pages
        let (status, list) = s.json(Method::GET, "/v1/streams", "acme", vec![]).await;
        assert_eq!(
            (status, &list["streams"], &list["more"]),
            (StatusCode::OK, &serde_json::json!(names), &false.into())
        );
        let (_, page) = s
            .json(
                Method::GET,
                "/v1/streams?prefix=acme/&limit=2&after=acme/session-1",
                "acme",
                vec![],
            )
            .await;
        assert_eq!(
            (&page["streams"], &page["more"]),
            (&serde_json::json!(names[2..4]), &true.into())
        );
        // a delete: gone from reads and from the list; the name works again, from nothing
        let (status, gone) = s
            .json(Method::DELETE, "/v1/streams/acme/session-2", "acme", vec![])
            .await;
        assert!(
            status == StatusCode::OK && gone["deleted_below"].as_u64().unwrap() > 0,
            "{gone}"
        );
        assert!(
            s.read("acme/session-2", "acme", String::new(), 1 << 20)
                .await
                .0
                .is_empty()
        );
        let (_, list) = s.json(Method::GET, "/v1/streams", "acme", vec![]).await;
        assert_eq!(list["streams"].as_array().unwrap().len(), 4);
        assert_eq!(
            s.append("acme/session-2", "acme", b"again").await.0,
            StatusCode::OK
        );
        assert_eq!(
            s.read("acme/session-2", "acme", String::new(), 1 << 20)
                .await
                .0,
            [b"again".to_vec()]
        );
    }

    /// Why: a writer keeps its session's last request, megabytes for a session
    /// of large requests. Bounded by their number alone (10,000 by default), a tenant that
    /// posted one large body to each of a few hundred streams pinned gigabytes in the door,
    /// and writers were never let go of. The writers' bytes are held to `writers_bytes`
    /// (the ones idle longest go: their sessions' next requests store their context again,
    /// which is how the test sees it), and one idle past `writer_idle_ms` lets go of its
    /// arena by itself.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_door_s_writers_are_held_to_a_budget_of_bytes_and_let_go_when_idle() {
        // (bytes that share nothing: a megabyte a session)
        let body = |seed: u64| -> Vec<u8> {
            let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let next = |x: &mut u64| {
                *x ^= *x << 13;
                *x ^= *x >> 7;
                *x ^= *x << 17;
                *x as u8
            };
            (0..1 << 20).map(|_| next(&mut x)).collect()
        };
        // what node 0 holds of a stream, once every copy an append left behind has landed
        async fn settled(s: &Service, stream: &str) -> u64 {
            let mut was = s.stored(stream);
            loop {
                tokio::time::sleep(Duration::from_millis(150)).await;
                let now = s.stored(stream);
                if now == was {
                    return now;
                }
                was = now;
            }
        }
        // (a writer holds its last event: three of the four sessions' fit)
        let s = service_with(|cfg| cfg.writers_bytes = 3 << 20).await;
        let name = |i: u64| format!("acme/big-{i}");
        for i in 0..4 {
            assert_eq!(s.append(&name(i), "acme", &body(i)).await.0, StatusCode::OK);
        }
        // the same request again: stored once more by a session whose writer went, and as a
        // few bytes by the one written last
        let before = (settled(&s, &name(0)).await, settled(&s, &name(3)).await);
        assert_eq!(s.append(&name(3), "acme", &body(3)).await.0, StatusCode::OK);
        assert_eq!(s.append(&name(0), "acme", &body(0)).await.0, StatusCode::OK);
        let (first, last) = (
            settled(&s, &name(0)).await - before.0,
            settled(&s, &name(3)).await - before.1,
        );
        assert!(
            last < 10_000,
            "the writer in use was let go: {last} bytes stored again"
        );
        // (node 0 is asked: it may hold the event's chunks or only some of them yet)
        assert!(
            first > 100_000,
            "a writer over the budget was kept: {first} bytes stored"
        );

        // every writer in use: none is put out, and both appends are stored (one writer
        // may be open, and the two requests each hold theirs while they are sent)
        let s = service_with(|cfg| cfg.open_streams = 1).await;
        let (a, b) = (body(5), body(6));
        let both = tokio::join!(
            s.append("acme/at-once-a", "acme", &a),
            s.append("acme/at-once-b", "acme", &b)
        );
        assert_eq!((both.0.0, both.1.0), (StatusCode::OK, StatusCode::OK));

        let s = service_with(|cfg| cfg.writer_idle_ms = 1500).await;
        assert_eq!(
            s.append("acme/idle", "acme", &body(9)).await.0,
            StatusCode::OK
        );
        let before = settled(&s, "acme/idle").await;
        assert_eq!(
            s.append("acme/idle", "acme", &body(9)).await.0,
            StatusCode::OK
        );
        assert!(settled(&s, "acme/idle").await - before < 10_000, "in use");
        tokio::time::sleep(Duration::from_millis(4000)).await;
        let before = settled(&s, "acme/idle").await;
        assert_eq!(
            s.append("acme/idle", "acme", &body(9)).await.0,
            StatusCode::OK
        );
        let again = settled(&s, "acme/idle").await - before;
        assert!(
            again > 100_000,
            "an idle writer kept its arena: {again} bytes stored"
        );
    }

    /// Why: the door holds a bounded number of tails, each a stream's arena and a
    /// connection to a node. One pool for every tenant let a single read-only token open
    /// them all, and every other tenant's tail was refused. A token holds `TENANT_TAILS`
    /// at most: its next is refused, and another tenant's is not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_tenant_s_tails_are_bounded_and_leave_room_for_another_tenant_s() {
        use leader0_gateway::http::TENANT_TAILS;
        let s = service(100).await;
        assert_eq!(s.append("acme/s", "acme", b"ours").await.0, StatusCode::OK);
        assert_eq!(
            s.append("bolt/s", "bolt", b"theirs").await.0,
            StatusCode::OK
        );
        let mut open = vec![];
        for _ in 0..TENANT_TAILS {
            open.push(s.open_tail("acme/s", "acme-reads", "", None).await);
        }
        let tail = "/v1/streams/acme%2Fs/tail";
        // (a tail that opens does not end: no answer within 3 s is one that opened)
        let next = s.json(Method::GET, tail, "acme-reads", vec![]);
        let next = tokio::time::timeout(Duration::from_secs(3), next).await;
        let (status, why) = next.expect("one tail more than a tenant may hold opened");
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{why}");
        // (another token of the same prefix is another holder; another tenant is served)
        let mut theirs = s.open_tail("bolt/s", "bolt", "", None).await;
        assert_eq!(theirs.events(1).await.0, [b"theirs".to_vec()]);
        drop(open);
    }

    /// Why: the door holds a bounded number of bytes of requests, and room for an append is
    /// taken from its declared length before the body is read. A client that sends a head
    /// and no body must not keep that room (four such sockets would stall every tenant's
    /// appends for good): it is answered 408 and the room is free again. And an append that
    /// finds no room, because the door is full of appends the nodes are slow to take, is
    /// answered 503 and does not wait without end.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_head_with_no_body_does_not_hold_another_tenant_s_append() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let s = service_with(|cfg| {
            (cfg.inflight_bytes, cfg.body_timeout_ms) = (1 << 20, 500);
            cfg.append_deadline_ms = 6000;
        })
        .await;
        let at = s.doors.http.unwrap();
        let head = "POST /v1/streams/bolt%2Fidle/events HTTP/1.1\r\nhost: gateway\r\n\
            authorization: Bearer bolt\r\ncontent-length: 1048576\r\n\r\n";
        let mut idle = tokio::net::TcpStream::connect(at).await.unwrap();
        idle.write_all(head.as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        // (503 while the room is the idle socket's: the client tries again, as it is told)
        let stored = async {
            loop {
                let (status, said) = s.append("acme/session-1", "acme", b"ours").await;
                if status == StatusCode::OK {
                    return;
                }
                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{said}");
            }
        };
        let stored = tokio::time::timeout(Duration::from_secs(5), stored).await;
        assert!(
            stored.is_ok(),
            "an append waited 5 s behind a socket that sends nothing"
        );
        let mut answer = vec![0u8; 4096];
        let n = tokio::time::timeout(Duration::from_secs(5), idle.read(&mut answer));
        let n = n.await.expect("an answer to the head").unwrap();
        let answer = String::from_utf8_lossy(&answer[..n]);
        assert!(answer.starts_with("HTTP/1.1 408"), "{answer}");
        // (a session with a writer open: its next append is one request to the node)
        assert_eq!(s.append("bolt/held", "bolt", b"x").await.0, StatusCode::OK);
        let before = s.stored("bolt/held");
        // the door full of an append whose answer does not come
        s.hold.store(true, Ordering::Relaxed);
        let full = vec![7u8; 1 << 20];
        let held = s.append("bolt/held", "bolt", &full);
        // (once the held append is on the node it has its room, and keeps it while its answer is
        // waited for: a time is no sign of that on a busy machine)
        let refused = async {
            let t = std::time::Instant::now();
            while s.stored("bolt/held") == before {
                assert!(
                    t.elapsed() < Duration::from_secs(5),
                    "the held append never came"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let t = std::time::Instant::now();
            let (status, said) = s.append("acme/session-1", "acme", b"more").await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{said}");
            assert!(said.to_string().contains("no room"), "{said}");
            assert!(t.elapsed() < Duration::from_secs(4), "{:?}", t.elapsed());
        };
        let ((status, _), ()) = tokio::join!(held, refused);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    /// Why: the frames door waits for room for every frame, with no time limit, where the
    /// HTTP door holds room for a body up to `body_timeout`. One budget under both had slow
    /// HTTP bodies, from one client, stall every tenant's frames traffic: each door holds its
    /// own `inflight_bytes`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_slow_http_body_does_not_hold_the_frames_door_s_appends() {
        use tokio::io::AsyncWriteExt;
        let s = service_with(|cfg| cfg.inflight_bytes = 1 << 20).await;
        // the HTTP door's whole room, held for its 30 s body timeout
        let head = "POST /v1/streams/bolt%2Fidle/events HTTP/1.1\r\nhost: gateway\r\n\
            authorization: Bearer bolt\r\ncontent-length: 1048576\r\n\r\n";
        let mut idle = tokio::net::TcpStream::connect(s.http()).await.unwrap();
        idle.write_all(head.as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let frames = format!("tcp://{}", s.doors.frames.unwrap());
        let client = leader0_client::Client::connect(&[frames], "acme").unwrap();
        let mut p = client.producer("acme/by-sdk", "agent");
        p.send(0, &[], b"ours");
        let synced = tokio::time::timeout(Duration::from_secs(5), p.sync()).await;
        assert!(
            matches!(synced, Ok(Ok(_))),
            "a frames append waited behind an HTTP body: {synced:?}"
        );
        drop(idle);
    }

    /// Why: a node closes a session's writer log once it has been idle to within a margin of
    /// its age limit, since its arena may be trimmed. A client with no SDK knows nothing of
    /// writers: its next request must be stored all the same, by a new writer the door makes,
    /// and the session must read back whole across the two.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_request_after_its_session_went_idle_is_stored_by_a_new_writer() {
        let s = service(100).await;
        let sent = session(&[(1, 800), (2, 800), (3, 800)]);
        let mut epochs = vec![];
        for (i, body) in sent.iter().enumerate() {
            if i == 2 {
                tokio::time::sleep(Duration::from_millis(3300)).await;
            }
            let (status, at) = s.append("aged/session-1", "aged", body).await;
            assert_eq!(status, StatusCode::OK, "request {i}: {at}");
            epochs.push(at["epoch"].as_u64().unwrap());
        }
        assert_eq!(
            epochs[0], epochs[1],
            "one writer while the session is in use"
        );
        assert_ne!(epochs[1], epochs[2], "a new writer after it went idle");
        let (got, _) = s
            .read("aged/session-1", "aged", String::new(), 1 << 20)
            .await;
        assert!(got == sent, "{} of 3 read back", got.len());
    }

    /// Why: a tail is for what has not happened yet. An event stored after the tail opened
    /// must reach it, whole and once; and a large event reaches the stream as several
    /// batches (the SDK cuts it), of which the first alone is nothing a client can use: the
    /// tail must wait for the rest and then send the event whole.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_tail_sends_what_is_stored_after_it_opened_and_a_cut_event_once_it_is_whole() {
        use leader0_node::proto::{Batch, LogId};
        let s = service(100).await;
        let stream = "acme/live";
        let mut tail = s.open_tail(stream, "acme", "", None).await;
        s.tail_waits().await;
        assert_eq!(s.append(stream, "acme", b"one").await.0, StatusCode::OK);
        assert_eq!(tail.events(1).await.0, [b"one".to_vec()]);
        // an event in two batches, as the SDK's producer cuts a large one, some time apart
        let large = session(&[(5, 4000)]).remove(0);
        let stored = leader0_wire_agents::extents::Encoder::new(Default::default())
            .encode(0, &large)
            .unwrap();
        let log = LogId {
            stream: stream.into(),
            writer: "agent".into(),
            epoch: 1,
        };
        let frames = format!("tcp://{}", s.doors.frames.unwrap());
        let mc =
            leader0_node::client::MeshClient::new(vec![frames.parse().unwrap()], "acme".into())
                .unwrap();
        let parts: Vec<_> = leader0_node::chunks::chunks(&stored, stored.len() / 2 + 1).collect();
        assert_eq!(parts.len(), 2);
        for (seq, part) in parts.iter().enumerate() {
            let batch = Batch::encode(&log, seq as u64, &[(0, part)]).unwrap();
            s.tail_waits().await;
            assert!(mc.append(0, &batch, 1).await.unwrap().ack.is_success());
        }
        assert!(tail.events(1).await.0 == [large.clone()], "the cut event");
        let (all, _) = s.read(stream, "acme", String::new(), 1 << 20).await;
        assert!(all == [b"one".to_vec(), large], "{} events", all.len());
    }

    /// Why: a node dies under a tail. With none left to go on from, the tail says why it ends,
    /// and a read, a list and a delete are answered at once with a status that says the fault
    /// is the service's: none waits for ever, none answers as if the stream were empty or gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn with_no_node_left_a_tail_ends_saying_so_and_so_does_every_request() {
        let mut s = service(100).await;
        let stream = "acme/session-1";
        assert_eq!(s.append(stream, "acme", b"one").await.0, StatusCode::OK);
        let mut tail = s.open_tail(stream, "acme", "", None).await;
        assert_eq!(tail.events(1).await.0, [b"one".to_vec()]);
        s.tail_waits().await;
        s.stop().await;
        let last = tail.message().await.unwrap();
        assert!(
            last.starts_with("event: error\ndata: {\"error\":\""),
            "{last}"
        );
        assert_eq!(tail.message().await, None, "the tail ends after its error");
        let path = format!("/v1/streams/{stream}");
        for (method, path, status) in [
            (
                Method::GET,
                format!("{path}/events"),
                StatusCode::BAD_GATEWAY,
            ),
            // (a seek, which no node answers either)
            (
                Method::GET,
                format!("{path}/events?from_time=0"),
                StatusCode::BAD_GATEWAY,
            ),
            (
                Method::GET,
                "/v1/streams".into(),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (Method::DELETE, path, StatusCode::SERVICE_UNAVAILABLE),
        ] {
            let (got, why) = s.json(method.clone(), &path, "acme", vec![]).await;
            assert_eq!(got, status, "{method} {path}: {why}");
            assert!(!why["error"].as_str().unwrap().is_empty(), "{why}");
        }
    }

    /// Why: the door holds a session's writer, and the session can be deleted under it
    /// through another door (a second gateway, the SDK). The node refuses the writer's
    /// next append, so nothing of it is stored: the door sends the event by a new writer and
    /// it is stored and read back. A door that kept the writer would refuse the session for
    /// as long as it runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_append_the_node_refuses_is_stored_by_a_new_writer() {
        let s = service(100).await;
        let stream = "acme/session-1";
        assert_eq!(s.append(stream, "acme", b"one").await.0, StatusCode::OK);
        let frames = format!("tcp://{}", s.doors.frames.unwrap());
        let sdk = leader0_client::Client::connect(&[frames], "acme").unwrap();
        assert!(sdk.delete(stream).await.unwrap() > 0);
        let (status, why) = s.append(stream, "acme", b"two").await;
        assert_eq!(status, StatusCode::OK, "{why}");
        let (all, _) = s.read(stream, "acme", String::new(), 1 << 20).await;
        assert_eq!(all, [b"two".to_vec()]);
    }

    /// Why: an append that got no answer in time may be stored (acknowledged
    /// into a connection that died). The door must say it does not
    /// know, once its deadline is up, and must not send the event again by a new writer:
    /// that copy would be a second event in the session, for ever. The node stores the event
    /// here and its answer never comes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_append_whose_outcome_is_unknown_is_not_stored_again_by_a_new_writer() {
        let s = service_with(|cfg| cfg.append_deadline_ms = 600).await;
        let stream = "acme/session-1";
        assert_eq!(s.append(stream, "acme", b"one").await.0, StatusCode::OK);
        s.hold.store(true, Ordering::Relaxed);
        let t = std::time::Instant::now();
        let (status, why) = s.append(stream, "acme", b"two").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{why}");
        assert!(why["error"].as_str().unwrap().contains("unknown"), "{why}");
        assert!(t.elapsed() < Duration::from_millis(1100), "one deadline");
        s.hold.store(false, Ordering::Relaxed);
        let (all, _) = s.read(stream, "acme", String::new(), 1 << 20).await;
        let twos = all.iter().filter(|e| e.as_slice() == b"two").count();
        assert_eq!(twos, 1, "the event is in the session {twos} times");
    }

    /// Why: a tenant's token and its sessions cross the internet to this door. With `tls`
    /// the door must speak TLS with the gateway's certificate: a client that trusts its CA
    /// is served, and one that does not speak TLS gets no answer at all.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_http_door_with_a_certificate_serves_tls_and_no_plain_client() {
        use tokio_rustls::rustls;
        // a CA, and the gateway's certificate under it
        let mut p = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let ca = p.self_signed(&ca_key).unwrap();
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["localhost".to_string()])
            .unwrap()
            .signed_by(&key, &ca, &ca_key)
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str, pem: String| {
            std::fs::write(dir.path().join(name), pem).unwrap();
            dir.path().join(name)
        };
        let tls = leader0_wire::serve::TlsConfig {
            cert: file("gateway.pem", cert.pem()),
            key: file("gateway.key", key.serialize_pem()),
            ca: Some(file("ca.pem", ca.pem())),
        };
        let s = service_with(|cfg| cfg.tls = Some(tls)).await;

        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca.der().clone()).unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(client));
        let secure = || async {
            let tcp = tokio::net::TcpStream::connect(s.http()).await.unwrap();
            let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
            connector.connect(name, tcp).await.unwrap()
        };
        let path = "/v1/streams/acme/session-1/events";
        let sent = b"over tls".to_vec();
        let (status, _) = request(secure().await, Method::POST, path, "acme", sent.clone()).await;
        assert_eq!(status, StatusCode::OK);
        let (status, page) = request(secure().await, Method::GET, path, "acme", vec![]).await;
        let page: serde_json::Value = serde_json::from_slice(&page).unwrap();
        assert_eq!(
            (status, event_body(&page["events"][0])),
            (StatusCode::OK, Some(sent))
        );
        let plain = raw(s.http(), b"GET /health HTTP/1.1\r\nhost: g\r\n\r\n", false).await;
        assert!(!plain.contains("HTTP/1.1"), "{plain}");

        // the tenant's CLI, told the CA, is served too; with the system's CAs it is not
        let url = format!("https://localhost:{}", s.http().port());
        let ca = dir.path().join("ca.pem");
        let (said, out) = cli(&url, "acme", Some(&ca), &["read", "acme/session-1"]).await;
        assert!(said.is_ok() && out.contains("over tls"), "{said:?}: {out}");
        let (said, _) = cli(&url, "acme", None, &["read", "acme/session-1"]).await;
        assert!(said.is_err());
    }

    /// Why: a name with a `.` or `..` segment reaches another stream through anything that
    /// resolves paths (a proxy, a browser's fetch), so no client sends one; and a service
    /// that takes a connection and never answers must not hold a script for ever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_cli_refuses_a_dot_segment_and_gives_up_on_a_door_that_does_not_answer() {
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", silent.local_addr().unwrap());
        for name in ["acme/../x", "acme/./x", ".."] {
            let (said, _) = cli(&url, "acme", None, &["read", name]).await;
            let said = said.unwrap_err();
            assert!(said.contains("segment"), "{name}: {said}");
        }
        // (the listener takes the connection in its backlog and says nothing)
        let started = std::time::Instant::now();
        let (said, _) = cli(&url, "acme", None, &["--timeout-s", "1", "read", "acme/x"]).await;
        let said = said.unwrap_err();
        assert!(said.contains("no answer in 1 s"), "{said}");
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    /// Why: a gateway that restarts, or has no node to ask for a moment, answers 503 (502
    /// through a proxy). A script's `read`, `ls` or `usage` changes nothing, so it must ride
    /// that out as `tail` does; an `append` must not be sent again (the event may be stored),
    /// nor an `rm`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_cli_asks_again_after_a_busy_door_only_what_changes_nothing() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let door = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", door.local_addr().unwrap());
        let asked = Arc::new(AtomicUsize::new(0));
        let counted = asked.clone();
        // (a command's first request is answered 503, the next 200)
        tokio::spawn(async move {
            loop {
                let (mut s, _) = door.accept().await.unwrap();
                let first = counted.fetch_add(1, SeqCst) == 0;
                let mut head = vec![];
                while !head.ends_with(b"\r\n\r\n") {
                    let mut b = [0u8];
                    if s.read(&mut b).await.unwrap_or(0) == 0 {
                        break;
                    }
                    head.push(b[0]);
                }
                let (status, body) = match first {
                    true => ("503 Service Unavailable", r#"{"error":"no node answered"}"#),
                    false => (
                        "200 OK",
                        r#"{"events":[],"cursor":"","streams":["acme/a"],"more":false}"#,
                    ),
                };
                let answer = format!(
                    "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(answer.as_bytes()).await;
            }
        });
        for args in [&["read", "acme/a"][..], &["ls"], &["usage"]] {
            asked.store(0, SeqCst);
            let (said, out) = cli(&url, "acme", None, args).await;
            assert_eq!(said, Ok(()), "{args:?}: {out}");
            assert_eq!(asked.load(SeqCst), 2, "{args:?}: asked once more");
        }
        for args in [&["append", "acme/a"][..], &["rm", "acme/a"]] {
            asked.store(0, SeqCst);
            let (said, _) = cli(&url, "acme", None, args).await;
            let said = said.unwrap_err();
            assert!(said.starts_with("503"), "{args:?}: {said}");
            assert_eq!(asked.load(SeqCst), 1, "{args:?}: not sent again");
        }
    }

    /// Why: `leader0 verify` trusts no server. A page whose event lacks its log, sequence or
    /// body must fail the check, not be skipped (a skipped event would let a digest of the
    /// rest verify).
    #[tokio::test]
    async fn the_cli_s_verify_refuses_a_page_whose_event_is_not_one() {
        let page = r#"{"events":[{"writer":"w","epoch":1,"text":"no seq"}],"cursor":"c"}"#;
        let url = endless_door(page).await;
        let mut c = leader0_gateway::chain::Chains::default();
        c.add("w", 1, 0, b"no seq");
        let (said, _) = verify_against(&url, c.logs()).await;
        assert!(
            said.as_ref().is_err_and(|e| e.contains("not an event")),
            "{said:?}"
        );
    }

    /// Why: a stream grows while it is verified, and a hot one never runs dry. `leader0
    /// verify` must stop once every log the digest covers was read that far: nothing after
    /// can change the answer.
    #[tokio::test]
    async fn the_cli_s_verify_stops_once_every_covered_log_was_read() {
        let page = r#"{"events":[{"writer":"w","epoch":1,"seq":0,"text":"x"}],"cursor":"c"}"#;
        let url = endless_door(page).await;
        let mut c = leader0_gateway::chain::Chains::default();
        c.add("w", 1, 0, b"x");
        let (said, out) = verify_against(&url, c.logs()).await;
        assert_eq!(said, Ok(()), "{out}");
    }

    /// A door that answers every request 200 with `page`: a stream with no end.
    async fn endless_door(page: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let door = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", door.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let (mut s, _) = door.accept().await.unwrap();
                let mut head = vec![];
                while !head.ends_with(b"\r\n\r\n") {
                    let mut b = [0u8];
                    if s.read(&mut b).await.unwrap_or(0) == 0 {
                        break;
                    }
                    head.push(b[0]);
                }
                let answer = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{page}",
                    page.len()
                );
                let _ = s.write_all(answer.as_bytes()).await;
            }
        });
        url
    }

    /// `leader0 verify acme/a` at `url` against a digest of `logs`.
    async fn verify_against(
        url: &str,
        logs: Vec<leader0_gateway::chain::Log>,
    ) -> (Result<(), String>, String) {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("digest.json");
        let d = leader0_gateway::chain::Digest {
            digest: leader0_gateway::chain::root(&logs).unwrap(),
            logs,
            cursor: String::new(),
        };
        std::fs::write(&file, serde_json::to_vec(&d).unwrap()).unwrap();
        cli(
            url,
            "acme",
            None,
            &["verify", "acme/a", "--digest", file.to_str().unwrap()],
        )
        .await
    }

    /// Why: an export's status goes with its first rows, so a read that fails after them is
    /// the door's last row, `{"error"}`, and a cut connection is a row cut short. Either is a
    /// failed export: the rows before it are printed, the error is not, and the command
    /// fails saying why, never ending as if the stream ended there.
    #[tokio::test]
    async fn the_cli_fails_an_export_the_door_ended_with_an_error_or_mid_row() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let row = r#"{"epoch":1,"seq":0,"stream":"acme/s","text":"a","time_us":1,"writer":"w"}"#;
        for (body, said) in [
            (
                format!("{row}\n{{\"error\":\"node 1 went\"}}\n"),
                "node 1 went",
            ),
            (format!("{row}\n{{\"epoch\":1,\"se"), "ended mid-row"),
        ] {
            let door = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/", door.local_addr().unwrap());
            tokio::spawn(async move {
                let (mut s, _) = door.accept().await.unwrap();
                let mut head = vec![];
                while !head.ends_with(b"\r\n\r\n") {
                    let mut b = [0u8];
                    if s.read(&mut b).await.unwrap_or(0) == 0 {
                        break;
                    }
                    head.push(b[0]);
                }
                let answer = format!("HTTP/1.1 200 OK\r\nconnection: close\r\n\r\n{body}");
                let _ = s.write_all(answer.as_bytes()).await;
            });
            let (got, out) = cli(&url, "acme", None, &["export", "acme/s"]).await;
            assert!(got.as_ref().is_err_and(|e| e.contains(said)), "{got:?}");
            assert_eq!(out, format!("{row}\n"));
        }
    }

    #[tokio::test]
    async fn the_cli_gives_a_door_that_stays_busy_five_more_tries_backing_off_then_its_answer() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let door = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", door.local_addr().unwrap());
        let asked = Arc::new(AtomicUsize::new(0));
        let counted = asked.clone();
        tokio::spawn(async move {
            loop {
                let (mut s, _) = door.accept().await.unwrap();
                counted.fetch_add(1, SeqCst);
                let mut head = vec![];
                while !head.ends_with(b"\r\n\r\n") {
                    let mut b = [0u8];
                    if s.read(&mut b).await.unwrap_or(0) == 0 {
                        break;
                    }
                    head.push(b[0]);
                }
                let body = r#"{"error":"no node answered"}"#;
                let answer = format!(
                    "HTTP/1.1 503 Service Unavailable\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(answer.as_bytes()).await;
            }
        });
        let start = std::time::Instant::now();
        let (said, _) = cli(&url, "acme", None, &["ls"]).await;
        assert!(said.unwrap_err().starts_with("503"));
        assert_eq!(asked.load(SeqCst), 6, "the first ask and five more");
        // (200 ms, doubling: 6.2 s of waits in all)
        assert!(
            start.elapsed() >= Duration::from_millis(6200),
            "{:?}",
            start.elapsed()
        );
    }

    /// The tenant's CLI as `leader0 <args>` runs it: how it ended, and what it printed.
    async fn cli(
        url: &str,
        key: &str,
        ca: Option<&std::path::Path>,
        args: &[&str],
    ) -> (Result<(), String>, String) {
        use clap::Parser;
        let cli = leader0_cli::Cli::try_parse_from([&["leader0"], args].concat()).unwrap();
        let mut out = vec![];
        // (a tail ends only at the door's last word: one that never hears it fails here)
        let said = tokio::time::timeout(
            Duration::from_secs(30),
            cli.run(url, key, ca, &mut &b"from standard input"[..], &mut out),
        )
        .await
        .expect("the command does not end");
        (
            said.map_err(|e| format!("{e:#}")),
            String::from_utf8(out).unwrap(),
        )
    }

    /// The bodies of the events in the pages the CLI printed, a page a line.
    fn printed(out: &str) -> Vec<Vec<u8>> {
        let page = |line: &str| serde_json::from_str::<serde_json::Value>(line).unwrap();
        let bodies = |p: serde_json::Value| {
            let events = p["events"].as_array().unwrap().clone();
            events
                .iter()
                .map(|e| event_body(e).unwrap())
                .collect::<Vec<_>>()
        };
        out.lines().flat_map(|l| bodies(page(l))).collect()
    }

    /// Why: a tenant's first hour is a key and a shell. With the two in its environment,
    /// `leader0` must do everything the door offers and print it so that a script can go on
    /// from it: a session appended from files, read back whole from its start or from a
    /// position, listed, deleted; and a refusal as an error that names its status.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_tenant_s_cli_does_what_the_door_offers_and_names_a_refusal_s_status() {
        let s = service(100).await;
        let url = format!("http://{}/", s.http());
        let dir = tempfile::tempdir().unwrap();
        // (with no file named, the event is what standard input holds)
        let (said, out) = cli(&url, "acme", None, &["append", "acme/piped"]).await;
        assert_eq!(said, Ok(()), "{out}");
        let (_, out) = cli(&url, "acme", None, &["read", "acme/piped"]).await;
        assert_eq!(printed(&out), [b"from standard input".to_vec()]);
        let (said, _) = cli(&url, "acme", None, &["rm", "acme/piped"]).await;
        assert_eq!(said, Ok(()));
        let sent = session(&[(0, 3000), (1, 2000), (2, 9000), (3, 100)]);
        for (i, body) in sent.iter().enumerate() {
            let file = dir.path().join("request");
            std::fs::write(&file, body).unwrap();
            let args = ["append", "acme/cli 1", file.to_str().unwrap()];
            let (said, out) = cli(&url, "acme", None, &args).await;
            assert_eq!(said, Ok(()), "{out}");
            let at: serde_json::Value = serde_json::from_str(&out).unwrap();
            assert_eq!(at["seq"], i as u64, "{out}");
        }
        let (said, out) = cli(&url, "acme", None, &["read", "acme/cli 1"]).await;
        assert_eq!(said, Ok(()));
        assert!(printed(&out) == sent, "not the session sent");
        // from a position a page gave: the rest, and nothing from an end
        let first: serde_json::Value = serde_json::from_str(out.lines().next().unwrap()).unwrap();
        let (cursor, had) = (
            first["cursor"].as_str().unwrap(),
            printed(out.lines().next().unwrap()).len(),
        );
        let (_, rest) = cli(
            &url,
            "acme",
            None,
            &["read", "acme/cli 1", "--cursor", cursor],
        )
        .await;
        assert!(printed(&rest) == sent[had..], "not the rest of the session");
        let last: serde_json::Value = serde_json::from_str(out.lines().last().unwrap()).unwrap();
        let end = [
            "read",
            "acme/cli 1",
            "--cursor",
            last["cursor"].as_str().unwrap(),
        ];
        assert_eq!(cli(&url, "acme", None, &end).await, (Ok(()), String::new()));

        let (_, out) = cli(&url, "acme", None, &["ls"]).await;
        assert_eq!(out, "acme/cli 1\n");
        for i in 0..150 {
            let stream = format!("acme/many/{i:03}");
            assert_eq!(s.append(&stream, "acme", b"x").await.0, StatusCode::OK);
        }
        let (_, out) = cli(&url, "acme", None, &["ls", "acme/many/"]).await;
        let want: Vec<String> = (0..150).map(|i| format!("acme/many/{i:03}")).collect();
        assert_eq!(out.lines().collect::<Vec<_>>(), want);
        let (said, out) = cli(&url, "acme", None, &["usage"]).await;
        // (no ledger here: this gateway counts no tenant's use)
        assert!(
            said.as_ref().is_err_and(|e| e.starts_with("404")),
            "{said:?}: {out}"
        );
        let (said, out) = cli(&url, "acme", None, &["rm", "acme/cli 1"]).await;
        assert!(
            said.is_ok() && out.contains("deleted_below"),
            "{said:?}: {out}"
        );
        let (_, out) = cli(&url, "acme", None, &["read", "acme/cli 1"]).await;
        assert_eq!(out, "");

        for (key, stream, status) in [("nobody", "acme/cli 1", "401"), ("acme", "other/s", "403")] {
            for args in [["read", stream], ["tail", stream], ["rm", stream]] {
                let (said, out) = cli(&url, key, None, &args).await;
                assert!(
                    said.as_ref().is_err_and(|e| e.starts_with(status)),
                    "{said:?}"
                );
                assert_eq!(out, "");
            }
        }
        let (said, _) = cli("ftp://door", "acme", None, &["ls"]).await;
        assert!(said.is_err_and(|e| e.contains("http://")));
    }

    /// Why: `leader0 fork <from> --at <n> <to>` is the door's fork from a shell: it prints the
    /// fork's claim, `{"whole":true}` asked again once it finished, and names a refusal's
    /// status and printing nothing (a plain stream is not forked).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_cli_forks_an_owned_stream_and_names_a_refusal_s_status() {
        let s = service(100).await;
        let url = format!("http://{}/", s.http());
        let (status, claim) = s
            .json(Method::POST, "/v1/streams/acme/o/claim", "acme", vec![])
            .await;
        assert_eq!(status, StatusCode::OK, "{claim}");
        let fork = ["fork", "acme/o", "--at", "0", "acme/f"];
        let (said, out) = cli(&url, "acme", None, &fork).await;
        assert_eq!(said, Ok(()), "{out}");
        let forked: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert!(forked["epoch"].as_u64() > claim["epoch"].as_u64(), "{out}");
        assert_eq!(forked["next_seq"], 1, "{out}");
        assert_eq!(
            cli(&url, "acme", None, &fork).await,
            (Ok(()), "{\"whole\":true}\n".into())
        );
        assert_eq!(s.append("acme/plain", "acme", b"x").await.0, StatusCode::OK);
        let plain = ["fork", "acme/plain", "--at", "1", "acme/g"];
        let (said, out) = cli(&url, "acme", None, &plain).await;
        assert!(
            said.as_ref().is_err_and(|e| e.starts_with("409")),
            "{said:?}"
        );
        assert_eq!(out, "");
    }

    /// The rows `leader0 export` printed, parsed.
    fn rows(out: &str) -> Vec<serde_json::Value> {
        out.lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    /// Why: an export is taken from a live service, with a writer going on.
    /// Every event acknowledged before `leader0 export` began is a row, once and in its
    /// order. The export ends however fast the writer goes on,
    /// and any rows past those are the next events, none twice. A name ending in `/` exports
    /// each stream under it. The window cuts by event time. A refusal names its status, and
    /// prints nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_cli_exports_a_live_stream_holding_every_event_acked_before_it() {
        let s = Arc::new(service(100).await);
        let url = format!("http://{}/", s.http());
        let turns: Vec<(u8, usize)> = (0..60).map(|i| (i as u8, 50 + i)).collect();
        let sent = session(&turns);
        for body in &sent[..20] {
            assert_eq!(s.append("acme/live", "acme", body).await.0, StatusCode::OK);
        }
        let writer = tokio::spawn({
            let (s, sent) = (s.clone(), sent.clone());
            async move {
                for body in &sent[20..] {
                    assert_eq!(s.append("acme/live", "acme", body).await.0, StatusCode::OK);
                }
            }
        });
        let (said, out) = cli(&url, "acme", None, &["export", "acme/live"]).await;
        assert_eq!(said, Ok(()), "{out}");
        let got = rows(&out);
        assert!((20..=60).contains(&got.len()), "{} rows", got.len());
        for (i, r) in got.iter().enumerate() {
            assert_eq!(r["stream"], "acme/live");
            assert_eq!(r["seq"], i as u64);
            // (a context cut at a turn's end is no JSON: its text)
            let body = r["text"].as_str().unwrap().as_bytes();
            assert!(body == sent[i], "row {i} is not the event appended {i}th");
        }
        writer.await.unwrap();

        // a prefix: each of its streams in turn, in the order they are listed
        assert_eq!(
            s.append("acme/more", "acme", b"plain text").await.0,
            StatusCode::OK
        );
        let (said, out) = cli(&url, "acme", None, &["export", "acme/"]).await;
        assert_eq!(said, Ok(()), "{out}");
        let got = rows(&out);
        let streams: Vec<&str> = got.iter().map(|r| r["stream"].as_str().unwrap()).collect();
        let mut want = vec!["acme/live"; 60];
        want.push("acme/more");
        assert_eq!(streams, want);
        assert_eq!(got[60]["text"], "plain text");

        // the window, by event time (Unix ms): none before the first event, all from it
        let t = (got[0]["time_us"].as_u64().unwrap() / 1000).to_string();
        let (said, out) = cli(&url, "acme", None, &["export", "acme/live", "--to-ms", "1"]).await;
        assert_eq!((said, out), (Ok(()), String::new()));
        let (_, out) = cli(
            &url,
            "acme",
            None,
            &["export", "acme/live", "--from-ms", &t],
        )
        .await;
        assert_eq!(rows(&out).len(), 60);
        // calls of a stream that is no recording: none
        let (said, out) = cli(
            &url,
            "acme",
            None,
            &["export", "acme/live", "--format", "calls"],
        )
        .await;
        assert_eq!((said, out), (Ok(()), String::new()));

        // refused: another tenant's, a format the door does not make, a position of a prefix
        for (args, status) in [
            (vec!["export", "other/s"], "403"),
            (vec!["export", "acme/live", "--format", "parquet"], "400"),
        ] {
            let (said, out) = cli(&url, "acme", None, &args).await;
            assert!(
                said.as_ref().is_err_and(|e| e.starts_with(status)),
                "{said:?}"
            );
            assert_eq!(out, "");
        }
        let (said, _) = cli(&url, "acme", None, &["export", "acme/", "--cursor", "x"]).await;
        assert!(said.is_err_and(|e| e.contains("one stream")));
    }

    /// Why: a digest is what a tenant shows an auditor that a stream's history is what it
    /// was. One taken from the door must verify with `leader0 verify` after the stream grew
    /// (past a page of the door's reads), and its position must read on from where it was
    /// taken; a digest of a history changed since, or one edited, must not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_digest_from_the_door_verifies_as_the_stream_grows_and_not_once_changed() {
        let s = service(100).await;
        let url = format!("http://{}/", s.http());
        let dir = tempfile::tempdir().unwrap();
        // (incompressible bodies of 100 KB: 3 MB, past the door's 1 MiB page)
        let body = |i: u64| -> Vec<u8> {
            let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            (0..100_000)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x as u8
                })
                .collect()
        };
        for i in 0..30 {
            assert_eq!(
                s.append("acme/audit", "acme", &body(i)).await.0,
                StatusCode::OK
            );
        }
        let digest = "/v1/streams/acme/audit/digest";
        let (status, d) = s.json(Method::GET, digest, "acme-reads", vec![]).await;
        assert_eq!(status, StatusCode::OK, "{d}");
        let covered: u64 = d["logs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| l["events"].as_u64().unwrap())
            .sum();
        assert_eq!(covered, 30, "{d}");
        let file = dir.path().join("digest.json");
        std::fs::write(&file, d.to_string()).unwrap();
        for i in 30..33 {
            assert_eq!(
                s.append("acme/audit", "acme", &body(i)).await.0,
                StatusCode::OK
            );
        }
        let (rest, _) = s
            .read(
                "acme/audit",
                "acme",
                d["cursor"].as_str().unwrap().into(),
                1 << 20,
            )
            .await;
        assert!(
            rest == (30..33).map(body).collect::<Vec<_>>(),
            "not the events after the digest"
        );
        let verify = |f: std::path::PathBuf| {
            let url = url.clone();
            async move {
                cli(
                    &url,
                    "acme-reads",
                    None,
                    &["verify", "acme/audit", "--digest", f.to_str().unwrap()],
                )
                .await
            }
        };
        let (said, out) = verify(file.clone()).await;
        assert_eq!(said, Ok(()), "{out}");
        assert!(out.contains(d["digest"].as_str().unwrap()), "{out}");

        // a head edited, the root made its logs' again; a root not its logs'; not a digest
        let mut forged: leader0_gateway::chain::Digest = serde_json::from_value(d.clone()).unwrap();
        forged.logs[0].head = "0".repeat(64);
        forged.digest = leader0_gateway::chain::root(&forged.logs).unwrap();
        for (name, text, why) in [
            (
                "forged",
                serde_json::to_string(&forged).unwrap(),
                "are not those covered",
            ),
            (
                "wrong",
                d.to_string()
                    .replace(d["digest"].as_str().unwrap(), &"0".repeat(64)),
                "root",
            ),
            ("junk", "{}".to_string(), "a digest in"),
        ] {
            let f = dir.path().join(name);
            std::fs::write(&f, text).unwrap();
            let (said, _) = verify(f).await;
            assert!(
                said.as_ref().is_err_and(|e| e.contains(why)),
                "{name}: {said:?}"
            );
        }
        // one event changed within a covered log: the same writer log (a client's, under its
        // keys) in another stream, the digest naming no stream; the original still verifies
        let session: Vec<Vec<u8>> = (0..10).map(|i| format!("event {i}").into_bytes()).collect();
        for (stream, changed) in [("acme/mine", None), ("acme/theirs", Some(7))] {
            let mut enc = leader0_wire_agents::extents::Encoder::new(Default::default());
            for (seq, ev) in session.iter().enumerate() {
                let ev = if Some(seq) == changed {
                    b"event 7, edited".to_vec()
                } else {
                    ev.clone()
                };
                let body = enc.encode(seq as u64, &ev).unwrap();
                let key = format!("sdk-5:1:{seq}");
                let (status, at) = append_encoded(s.http(), stream, &key, seq as u64, &body).await;
                assert_eq!(status, StatusCode::OK, "{at}");
            }
        }
        let (status, mine) = s
            .json(Method::GET, "/v1/streams/acme/mine/digest", "acme", vec![])
            .await;
        assert_eq!(status, StatusCode::OK, "{mine}");
        let file = dir.path().join("mine.json");
        std::fs::write(&file, mine.to_string()).unwrap();
        for (stream, want) in [
            ("acme/mine", None),
            (
                "acme/theirs",
                Some("sdk-5:1: the first 10 events are not those covered"),
            ),
            // a stream without the log: read to its end, and short
            ("acme/none", Some("sdk-5:1: 10 events covered, 0 read")),
        ] {
            let (said, _) = cli(
                &url,
                "acme",
                None,
                &["verify", stream, "--digest", file.to_str().unwrap()],
            )
            .await;
            match want {
                None => assert_eq!(said, Ok(()), "{stream}"),
                Some(why) => assert!(
                    said.as_ref().is_err_and(|e| e.contains(why)),
                    "{stream}: {said:?}"
                ),
            }
        }
        // the door's rules: a stream not the tenant's, and no token
        let (status, _) = s
            .call(Method::GET, "/v1/streams/bolt/x/digest", "acme", vec![])
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let (status, _) = s.call(Method::GET, digest, "", vec![]).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    /// Why: a client with no SDK asks for what happened since a time, as the SDKs can
    /// (`Start::Time`). A read and a tail `?from_time=` must start where the SDK's own seek
    /// over the same stream starts, at any time: before the stream, between its events, past
    /// its end; read on from their positions; take a share link's reads; and refuse what is
    /// not a time, a time with a cursor, and a time on an owner's read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reads_and_tails_from_a_time_start_where_the_sdk_s_seek_starts() {
        let s = service_with(|c| c.share_secret = Some("s".repeat(32))).await;
        let now_us = || {
            let d = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
            d.unwrap().as_micros() as u64
        };
        // three bursts, a time noted before each and after the last (a few ms apart: the
        // nodes log in milliseconds)
        let (stream, mut times, mut sent) = ("acme/t", vec![0], vec![]);
        for burst in 0..3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            times.push(now_us());
            tokio::time::sleep(Duration::from_millis(5)).await;
            for i in 0..4 {
                let body = format!("burst {burst} event {i}").into_bytes();
                assert_eq!(s.append(stream, "acme", &body).await.0, StatusCode::OK);
                sent.push(body);
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
        times.push(now_us());
        times.push(u64::MAX);
        let frames = format!("tcp://{}", s.doors.frames.unwrap());
        let sdk = leader0_client::Client::connect(&[frames], "acme").unwrap();
        let from = |t: u64| format!("/v1/streams/acme/t/events?from_time={t}&max_bytes=64");
        for &t in &times {
            let mut r = sdk
                .consumer(stream, "g", leader0_client::Start::Time(t / 1000))
                .await
                .unwrap()
                .with_hook(leader0_client_agents::ExtentsReader::default());
            r.set_extents(true);
            let mut by_sdk = vec![];
            loop {
                let evs = r.poll(1 << 20).await.unwrap();
                if evs.is_empty() {
                    break;
                }
                by_sdk.extend(evs.into_iter().map(|e| e.payload.to_vec()));
            }
            // the door's first page from the time, then on from its position
            let (status, page) = s.json(Method::GET, &from(t), "acme", vec![]).await;
            assert_eq!(status, StatusCode::OK, "{page}");
            let mut by_door: Vec<Vec<u8>> = (page["events"].as_array().unwrap().iter())
                .map(|e| event_body(e).unwrap())
                .collect();
            let cursor = page["cursor"].as_str().unwrap().to_string();
            by_door.extend(s.read(stream, "acme", cursor, 1 << 20).await.0);
            assert!(
                by_door == by_sdk,
                "from {t}: the door and the SDK start apart"
            );
            // and a tail from the time sends the same, first
            if !by_sdk.is_empty() {
                let (tailed, _) = s
                    .tail(
                        stream,
                        "acme",
                        &format!("&from_time={t}"),
                        None,
                        by_sdk.len(),
                    )
                    .await;
                assert!(tailed == by_sdk, "from {t}: the tail starts apart");
            }
        }
        // the CLI's read from a time: the same as the door's
        let url = format!("http://{}/", s.http());
        let t = times[2].to_string();
        let (said, out) = cli(&url, "acme", None, &["read", stream, "--from-time", &t]).await;
        assert_eq!(said, Ok(()), "{out}");
        assert!(printed(&out) == sent[4..], "the CLI's read from a time");
        // from the time before the second burst: the second and third, as noted
        let (status, page) = s.json(Method::GET, &from(times[2]), "acme", vec![]).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        let first = event_body(&page["events"][0]).unwrap();
        assert_eq!(first, sent[4], "{page}");
        // a tail that reconnects keeps its place: Last-Event-ID over the time it was opened at
        let (_, id) = s
            .tail(stream, "acme", &format!("&from_time={}", times[1]), None, 1)
            .await;
        assert_eq!(s.append(stream, "acme", b"late").await.0, StatusCode::OK);
        let (after_id, _) = s.read(stream, "acme", id.clone(), 1 << 20).await;
        let (rest, _) = s
            .tail(
                stream,
                "acme",
                &format!("&from_time={}", times[1]),
                Some(&id),
                1,
            )
            .await;
        assert_eq!(rest[0], after_id[0], "the tail started again from its time");
        // a share link reads from a time too
        let (status, link) = s
            .json(
                Method::POST,
                "/v1/streams/acme/t/share?ttl_s=60",
                "acme",
                vec![],
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{link}");
        let shared = format!(
            "{}&share={}",
            from(times[3]),
            link["share"].as_str().unwrap()
        );
        let (status, page) = s.json(Method::GET, &shared, "", vec![]).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert_eq!(event_body(&page["events"][0]).unwrap(), sent[8], "{page}");
        // what is not a time, a time with a cursor, a time on an owner's read: 400
        for bad in ["soon", "+5", "-1", "1e3", "", "18446744073709551616"] {
            let path = format!("/v1/streams/acme/t/events?from_time={bad}");
            let (status, why) = s.json(Method::GET, &path, "acme", vec![]).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad:?}: {why}");
            assert!(
                why["error"].as_str().unwrap().contains("from_time"),
                "{why}"
            );
        }
        let both = format!("{}&cursor={}", from(0), page["cursor"].as_str().unwrap());
        let (status, why) = s.json(Method::GET, &both, "acme", vec![]).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{why}");
        let (status, claim) = s
            .json(Method::POST, "/v1/streams/acme/o/claim", "acme", vec![])
            .await;
        assert_eq!(status, StatusCode::OK, "{claim}");
        let owner = Request::get("/v1/streams/acme/o/events?from=0&from_time=0")
            .header("host", "gateway")
            .header("authorization", "Bearer acme")
            .header("leader0-owner-epoch", claim["epoch"].to_string())
            .body(Full::new(Bytes::new()))
            .unwrap();
        let io = tokio::net::TcpStream::connect(s.http()).await.unwrap();
        let (mut tx, conn) = hyper::client::conn::http1::handshake(TokioIo::new(io))
            .await
            .unwrap();
        tokio::spawn(conn);
        let status = tx.send_request(owner).await.unwrap().status();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        // another tenant's stream is refused before any seek
        let path = "/v1/streams/bolt/t/events?from_time=0";
        assert_eq!(
            s.json(Method::GET, path, "acme", vec![]).await.0,
            StatusCode::FORBIDDEN
        );
    }

    /// Why: a tail is left running for hours, and connections do not last that long. When
    /// its connection ends (dropped, half a message in, or by the door saying why), the CLI
    /// must connect again from the position of the last page it printed: every page printed
    /// once, in order, with nobody watching it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_cli_s_tail_connects_again_from_the_last_page_it_printed() {
        // from the start, and from a time: the time is asked once, the pages' positions after
        for time in [None, Some("5")] {
            the_cli_s_tail_from(time).await;
        }
    }

    async fn the_cli_s_tail_from(time: Option<&'static str>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\r\n";
        // what the door sends on each connection before it ends it, and the position the
        // CLI must then ask from
        let script = [
            (
                "",
                ": nothing new\n\nid: p1\ndata: {\"n\":1}\n\nid: p2\ndata: {\"n\"".to_string(),
            ),
            (
                "p1",
                "id: p2\ndata: {\"n\":2}\n\nevent: error\ndata: {\"error\":\"a read failed\"}\n\n"
                    .into(),
            ),
            ("p2", "id: p3\ndata: {\"n\":3}\n\n".into()),
        ];
        let door = tokio::spawn(async move {
            for (i, (from, say)) in script.into_iter().enumerate() {
                let (mut s, _) = l.accept().await.unwrap();
                let mut asked = vec![0u8; 4096];
                let n = s.read(&mut asked).await.unwrap();
                let asked = String::from_utf8_lossy(&asked[..n]).to_string();
                let at = match time {
                    Some(t) if from.is_empty() => format!("&from_time={t}"),
                    _ => String::new(),
                };
                let want = format!("GET /v1/streams/acme/s/tail?cursor={from}{at} HTTP/1.1\r\n");
                assert!(asked.starts_with(&want), "{asked}");
                assert!(asked.contains("authorization: Bearer acme\r\n"), "{asked}");
                s.write_all(format!("{head}{say}").as_bytes())
                    .await
                    .unwrap();
                drop(s);
                // between two of them, answers that are not the door's last word
                let not_now = ["503 Service Unavailable", "429 Too Many Requests"];
                for status in not_now.iter().filter(|_| i == 0) {
                    let (mut s, _) = l.accept().await.unwrap();
                    let _ = s.read(&mut [0u8; 4096]).await.unwrap();
                    let said = format!("HTTP/1.1 {status}\r\ncontent-length: 2\r\n\r\n{{}}");
                    s.write_all(said.as_bytes()).await.unwrap();
                }
            }
            // the last word: the key is gone
            let (mut s, _) = l.accept().await.unwrap();
            let _ = s.read(&mut [0u8; 4096]).await.unwrap();
            let gone =
                "HTTP/1.1 401 Unauthorized\r\ncontent-length: 16\r\n\r\n{\"error\":\"gone\"}";
            s.write_all(gone.as_bytes()).await.unwrap();
        });
        let mut args = vec!["tail", "acme/s"];
        args.extend(time.iter().flat_map(|t| ["--from-time", *t]));
        let (said, out) = cli(&url, "acme", None, &args).await;
        assert_eq!(said, Err("401 Unauthorized: gone".into()));
        assert_eq!(out, "{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n");
        door.await.unwrap();
    }

    /// Why: an operator's config names the nodes and the tenants. The limits it leaves out
    /// must be the documented ones (zero would be a door that holds no request and no
    /// writer), and a field misspelt must be refused and not run as its default.
    #[test]
    fn a_config_that_leaves_the_limits_out_gets_the_documented_ones() {
        let config = r#"{"listen_http": "127.0.0.1:8080", "nodes": ["tcp://127.0.0.1:7000"],
            "node_token": "tok", "tokens": [{"token": "acme", "prefixes": ["acme/"]}]}"#;
        let cfg: Config = serde_json::from_str(config).unwrap();
        assert_eq!(
            (cfg.inflight_bytes, cfg.rpc_timeout_ms, cfg.open_streams),
            (256 << 20, 1500, 10_000)
        );
        assert_eq!(
            (cfg.append_deadline_ms, cfg.body_timeout_ms),
            (30_000, 30_000)
        );
        assert_eq!(
            (cfg.usage_interval_ms, cfg.stored_interval_ms),
            (60_000, 3_600_000)
        );
        assert_eq!((cfg.writers_bytes, cfg.writer_idle_ms), (1 << 30, 300_000));
        assert!(cfg.listen_tcp.is_none() && cfg.tls.is_none());
        let misspelt = config.replace("{\"listen_http\"", "{\"open_stream\": 1, \"listen_http\"");
        assert!(serde_json::from_str::<Config>(&misspelt).is_err());
    }

    /// Why: a config that opens no door is a gateway that does nothing, and must say so
    /// instead of running.
    #[tokio::test]
    async fn a_gateway_with_no_door_or_no_tenants_rule_does_not_open() {
        let cfg = |tcp: bool, http: bool, token: &str| Config {
            listen_tcp: tcp.then(|| "127.0.0.1:0".parse().unwrap()),
            listen_http: http.then(|| "127.0.0.1:0".parse().unwrap()),
            listen_kafka: None,
            kafka_advertised_addr: None,
            tls: None,
            nodes: vec!["tcp://127.0.0.1:1".into()],
            node_token: "tok".into(),
            tokens: vec![tenant(token, "acme/", true)],
            inflight_bytes: 1 << 20,
            rpc_timeout_ms: 100,
            max_conns: leader0_gateway::frames::MAX_CONNS,
            tenant_feeds: leader0_gateway::frames::TENANT_FEEDS,
            append_deadline_ms: 30_000,
            body_timeout_ms: 30_000,
            tail_max_ms: 3_600_000,
            write_timeout_ms: 30_000,
            usage_interval_ms: 60_000,
            stored_interval_ms: 3_600_000,
            open_streams: 10,
            writers_bytes: 1 << 30,
            writer_idle_ms: 300_000,
            share_secret: None,
            proxy_upstreams: Default::default(),
            cors_origins: vec![],
            public_url: None,
            router: None,
        };
        assert!(
            leader0_gateway::open_with(
                cfg(false, false, "acme"),
                leader0_gateway::DEFAULT_ADMIT,
                leader0_gateway_community::PRODUCTS
            )
            .await
            .is_err()
        );
        // (the frames door's rule holds for a gateway that opens only the HTTP door)
        assert!(
            leader0_gateway::open_with(
                cfg(false, true, "tok"),
                leader0_gateway::DEFAULT_ADMIT,
                leader0_gateway_community::PRODUCTS
            )
            .await
            .is_err()
        );
        let doors = leader0_gateway::open_with(
            cfg(false, true, "acme"),
            leader0_gateway::DEFAULT_ADMIT,
            leader0_gateway_community::PRODUCTS,
        )
        .await
        .unwrap();
        assert!(doors.http.is_some() && doors.frames.is_none());
        let doors = leader0_gateway::open_with(
            cfg(true, false, "acme"),
            leader0_gateway::DEFAULT_ADMIT,
            leader0_gateway_community::PRODUCTS,
        )
        .await
        .unwrap();
        assert!(doors.http.is_none() && doors.frames.is_some());
        // (nor does one whose CA file is not there: it would trust no node it dials)
        let tls = |file: &str| leader0_wire::serve::TlsConfig {
            cert: "no-gateway.pem".into(),
            key: "no-gateway.key".into(),
            ca: Some(file.into()),
        };
        let no_ca = Config {
            tls: Some(tls("no-ca.pem")),
            ..cfg(false, true, "acme")
        };
        let Err(why) = leader0_gateway::open_with(
            no_ca,
            leader0_gateway::DEFAULT_ADMIT,
            leader0_gateway_community::PRODUCTS,
        )
        .await
        else {
            panic!("opened with no CA file")
        };
        assert!(format!("{why:#}").contains("no-ca.pem"), "{why:#}");
    }
}
