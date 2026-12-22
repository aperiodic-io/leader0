//! The agents' steps beside Core's: extents classes and their SDK, forks, appendable messages
//! and the build without agents.

use super::*;
use leader0_acceptance::archive::{series, up};
use leader0_acceptance::{parquet::*, tiered::*};

/// The extents producer a scenario sent its session with.
#[derive(Default)]
pub struct Producing(pub Option<Producer<ExtentsWriter>>);

/// The streams the next cluster gives an extents class (`extents_class_next`).
#[derive(Default)]
pub struct ExtentsClasses(pub Vec<String>);

/// The parts of the appendable message a scenario sent (features/messages.feature).
#[derive(Default)]
pub struct MessageParts(pub Vec<Vec<u8>>);

/// The agents' build's settings of a stream class (`Suite::class`): an extents class, for one a
/// step named (`stream S is to be an extents class`) and for sessions; kept an hour unless the step said how long.
pub fn extents_class(ext: &Ext, class: &str, named: &str, settings: &mut serde_json::Value) {
    let listed = ext
        .peek::<ExtentsClasses>()
        .is_some_and(|c| c.0.iter().any(|x| x == class));
    if listed || named == "sessions under" {
        settings["extents"] = true.into();
        if settings["retention_ms"].is_null() {
            settings["retention_ms"] = 3_600_000.into();
        }
    }
}

/// The extents classes the next cluster's config gives a stream it keeps for an age
/// (`a N-node cluster ..., where stream S keeps N seconds`).
#[given(regex = r#"^stream "([\w/*-]+)" is to be an extents class$"#)]
pub async fn extents_class_next(w: &mut Mesh, stream: String) {
    w.ext.get::<ExtentsClasses>().0.push(stream);
}

/// A node's config asks for an extents class, which a build without them refuses
/// (features/no-agents.feature).
#[when(
    regex = r#"^node (\d+)'s config asks for an extents class "([\w/*-]+)", with a data directory that does not exist yet$"#
)]
pub async fn ask_extents(w: &mut Mesh, i: usize, class: String) {
    let (p, mut v) = node_config(w, i);
    v["streams"][&class] = serde_json::json!({ "retention_ms": 60_000, "extents": true });
    std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    std::fs::remove_dir_all(w.root().join(format!("n{i}"))).unwrap();
}

#[when(regex = r#"^the SDK begins message "(\w+)" in stream "([\w/-]+)" and appends (\d+) parts$"#)]
pub async fn message_begins(w: &mut Mesh, name: String, stream: String, n: usize) {
    let mut p = sdk(w)
        .producer(&stream, "sdk-writer")
        .with_hook(ExtentsWriter::new(None));
    p.set_chunked(true);
    w.ext.get::<MessageParts>().0 = (0..=n)
        .map(|i| format!("{name} part {i}; ").into_bytes())
        .collect();
    p.begin(0, &w.ext.get::<MessageParts>().0[0]);
    for (i, part) in w.ext.get::<MessageParts>().0.iter().enumerate().skip(1) {
        p.append(i as u64, part);
        p.sync().await.unwrap(); // (each part a batch of its own, as tokens come)
    }
    p.sync().await.unwrap();
    w.ext.get::<Producing>().0 = Some(p);
}

#[when(
    regex = r"^the SDK (appends (\d+) parts to its message and commits|aborts) it(?:s message)?$"
)]
pub async fn message_ends(w: &mut Mesh, what: String, n: String) {
    let mut p = w.ext.get::<Producing>().0.take().unwrap();
    let at = w.ext.get::<MessageParts>().0.len();
    if what == "aborts" {
        p.abort(at as u64);
    } else {
        for i in at..at + n.parse::<usize>().unwrap() {
            w.ext
                .get::<MessageParts>()
                .0
                .push(format!("more part {i}; ").into_bytes());
            p.append(i as u64, &w.ext.get::<MessageParts>().0[i]);
            p.sync().await.unwrap();
        }
        p.commit(99, b"");
    }
    p.send(100, &[], b"after");
    p.sync().await.unwrap();
}

#[then(
    regex = r#"^a delta SDK reader sees the message's parts in stream "([\w/-]+)", (open|committed|aborted)$"#
)]
pub async fn message_deltas(w: &mut Mesh, stream: String, end: String) {
    use leader0_wire::chunks::{ABORT, FIRST, LAST, MIDDLE, WHOLE};
    let mut c = sdk(w).consumer_at(&stream, Default::default());
    c.set_deltas(true);
    let mut got = vec![];
    loop {
        let evs = c.poll(1 << 20).await.unwrap();
        if evs.is_empty() {
            break;
        }
        got.extend(evs.into_iter().map(|e| (e.seq, e.payload.to_vec())));
    }
    let mut want: Vec<(u64, Vec<u8>)> = (w.ext.get::<MessageParts>().0.iter().enumerate())
        .map(|(i, p)| {
            (
                0,
                [vec![if i == 0 { FIRST } else { MIDDLE }], p.clone()].concat(),
            )
        })
        .collect();
    let after = (w.ext.get::<MessageParts>().0.len() + 1) as u64;
    match &end[..] {
        "committed" => want.push((0, vec![LAST])),
        "aborted" => want.push((0, vec![ABORT])),
        _ => {}
    }
    if end != "open" {
        want.push((after, [&[WHOLE][..], b"after"].concat()));
    }
    assert_eq!(got, want);
}

/// The requests of an agent's session: each is the conversation's last 20 messages of 2 KB
/// (older tool output is dropped, as agents do) with what is new.
pub fn session(calls: usize) -> Vec<Vec<u8>> {
    let mut x = 0x2545_F491_4F6C_DD1Du64 ^ calls as u64;
    let mut msgs: Vec<Vec<u8>> = vec![];
    (0..calls)
        .map(|i| {
            let mut msg = vec![0u8; 2000];
            for b in &mut msg {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                *b = x as u8;
            }
            msgs.push(msg);
            let head = format!("{{\"call\":{i},\"system\":\"you are an agent\",\"messages\":[");
            let window = &msgs[msgs.len().saturating_sub(20)..];
            [head.as_bytes(), &window.concat(), b"]}"].concat()
        })
        .collect()
}

#[when(
    regex = r#"^the SDK sends a session of (\d+) requests to stream "([\w/-]+)" as an extents producer(?: that resets every (\d+) requests)?$"#
)]
pub async fn sdk_sends_session(w: &mut Mesh, calls: usize, stream: String, reset: String) {
    w.session = session(calls);
    let mut p = sdk(w)
        .producer(&stream, "session")
        .with_hook(ExtentsWriter::new(None));
    p.set_extents(Some(leader0_client_agents::Extents {
        reset_events: reset.parse().unwrap_or(64),
        ..Default::default()
    }));
    for (i, e) in w.session.iter().enumerate() {
        p.send(i as u64, b"", e);
        // (several batches in flight, and a reader's poll that ends inside the session)
        if i % 10 == 9 {
            p.flush().await.unwrap();
        }
    }
    p.sync().await.unwrap();
    w.ext.get::<Producing>().0 = Some(p);
}

/// Every request an extents reader gets from `cursor` on, where it then stands, and how many
/// events it passed over.
pub async fn extents_read(
    w: &Mesh,
    stream: &str,
    cursor: leader0_client::Cursor,
    polls: Option<usize>,
) -> (Vec<Vec<u8>>, leader0_client::Cursor, u64) {
    let mut c = sdk(w)
        .consumer_at(stream, cursor)
        .with_hook(ExtentsReader::new(true));
    let mut out = vec![];
    for _ in 0..polls.unwrap_or(usize::MAX) {
        // (a reader that stops takes a batch a poll)
        let max = if polls.is_some() { 1 } else { 256 << 10 };
        let evs = c.poll(max).await.unwrap();
        if evs.is_empty() && polls.is_none() {
            break;
        }
        out.extend(evs.into_iter().map(|e| e.payload.to_vec()));
    }
    (out, c.cursor().clone(), c.passed_over())
}

#[then(
    regex = r#"^an extents SDK reader reads the session's requests from stream "([\w/-]+)", byte for byte$"#
)]
pub async fn extents_reads_all(w: &mut Mesh, stream: String) {
    let (got, _, passed) = extents_read(w, &stream, Default::default(), None).await;
    assert_eq!(got.len(), w.session.len());
    assert!(got == w.session && passed == 0);
}

#[then(
    regex = r#"^an extents SDK reader that stops inside the session and resumes from its position reads every request of stream "([\w/-]+)" once$"#
)]
pub async fn extents_resumes(w: &mut Mesh, stream: String) {
    // three batches in: inside the session, and inside an arena
    let (some, at, _) = extents_read(w, &stream, Default::default(), Some(3)).await;
    assert!(
        !some.is_empty() && some.len() < w.session.len(),
        "{}",
        some.len()
    );
    let (rest, _, _) = extents_read(w, &stream, at, None).await;
    assert!([some, rest].concat() == w.session);
}

#[then(
    regex = r#"^an extents SDK reader of stream "([\w/-]+)" reads the session's newest requests whole, from a reset on, passing over fewer than (\d+)$"#
)]
pub async fn extents_reads_after_trim(w: &mut Mesh, stream: String, reset: usize) {
    let (got, _, passed) = extents_read(w, &stream, Default::default(), None).await;
    let first = w.session.len() - got.len();
    assert!(
        first > 0,
        "retention cut nothing: the scenario tests nothing"
    );
    assert!(got.len() >= 100, "{} requests", got.len());
    assert!(got == w.session[first..], "the newest {}, whole", got.len());
    assert_eq!(first % reset, 0, "the first is a reset");
    assert!((passed as usize) < reset, "{passed} passed over");
}

#[then(
    regex = r"^the extents producer's next request fails, and it refuses every request after it$"
)]
pub async fn extents_producer_stops(w: &mut Mesh) {
    let p = w.ext.get::<Producing>().0.as_mut().unwrap();
    p.send(0, b"", &w.session[0]);
    let e = p.sync().await.unwrap_err();
    assert!(!format!("{e:#}").contains("sends nothing more"), "{e:#}");
    p.send(0, b"", &w.session[1]);
    let e = p.sync().await.unwrap_err();
    assert!(format!("{e:#}").contains("sends nothing more"), "{e:#}");
}

/// Where request `n` of the stream's session is stored: its writer log's epoch (as any
/// reader of the stream sees it on an event) and the request's first sequence number (a
/// request is one stored event here: none is over a chunk).
pub async fn request_at(w: &Mesh, stream: &str, n: u64) -> (u64, u64) {
    let mut c = sdk(w).consumer_at(stream, Default::default());
    let evs = c.poll(1).await.unwrap();
    (evs[0].epoch, n)
}

#[then(
    regex = r#"^a reader without the SDK's state gets request (\d+) of stream "([\w/-]+)" from a node, byte for byte$"#
)]
pub async fn node_rebuilds(w: &mut Mesh, n: u64, stream: String) {
    let (epoch, seq) = request_at(w, &stream, n).await;
    let got = sdk(w).event(&stream, "session", epoch, seq).await.unwrap();
    assert!(
        got.as_deref() == Some(&w.session[n as usize][..]),
        "request {n}"
    );
}

#[then(regex = r#"^a node answers that request (\d+) of stream "([\w/-]+)" is gone$"#)]
pub async fn node_says_gone(w: &mut Mesh, n: u64, stream: String) {
    let (epoch, seq) = request_at(w, &stream, n).await;
    assert_eq!(
        sdk(w).event(&stream, "session", epoch, seq).await.unwrap(),
        None
    );
}

/// A request as an SDK of the extents codec's format version 1 (arena recipes) stored it: a
/// root of one request, made by that codec's encoder (`leader0_extents::Encoder`) before the
/// trace codec (version 2) replaced it.
pub const V1_REQUEST: &str = "010001000032320a2e50d3033872d67b2273797374656d223a22796f752061726520616e206167656e74222c226d65737361676573223a5b2268656c6c6f225d7d";

/// `V1_REQUEST` as that SDK stored it: a whole event's chunk tag, then the encoded request.
pub fn v1_stored_event() -> Vec<u8> {
    let v1 = (0..V1_REQUEST.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&V1_REQUEST[i..i + 2], 16).unwrap());
    std::iter::once(leader0_wire::chunks::WHOLE)
        .chain(v1)
        .collect()
}

#[when(regex = r#"^stream "([\w/-]+)" holds a request an SDK of format version 1 stored$"#)]
pub async fn v1_stored(w: &mut Mesh, stream: String) {
    let mut p = sdk(w)
        .producer(&stream, "session")
        .with_hook(ExtentsWriter::new(None));
    p.send(0, b"", &v1_stored_event());
    p.sync().await.unwrap();
}

#[then(
    regex = r#"^an extents SDK reader of stream "([\w/-]+)" is refused, naming format version 1, and gets no request$"#
)]
pub async fn v1_refused_to_reader(w: &mut Mesh, stream: String) {
    let mut c = sdk(w)
        .consumer_at(&stream, Default::default())
        .with_hook(ExtentsReader::new(true));
    let (mut got, mut errs) = (0, vec![]);
    for _ in 0..3 {
        match c.poll(1 << 20).await {
            Ok(evs) => got += evs.len(),
            Err(e) => errs.push(format!("{e:#}")),
        }
    }
    assert_eq!(got, 0, "a request of version 1 read as other bytes");
    assert!(errs.iter().any(|e| e.contains("version 1")), "{errs:?}");
}

#[when(
    regex = r#"^the SDK sends (\d+) requests of (\d+) MiB of zeros to stream "([\w/-]+)" as an extents producer that never resets$"#
)]
pub async fn sdk_sends_zeros(w: &mut Mesh, calls: usize, mib: usize, stream: String) {
    w.session = vec![vec![0; mib << 20]; calls];
    let mut p = sdk(w)
        .producer(&stream, "session")
        .with_hook(ExtentsWriter::new(None));
    // (one chain however long: the SDK's default would start another past 32 MiB)
    p.set_extents(Some(leader0_client_agents::Extents {
        reset_events: 64,
        arena_bytes: usize::MAX,
    }));
    for (i, e) in w.session.iter().enumerate() {
        p.send(i as u64, b"", e);
    }
    p.sync().await.unwrap();
}

#[then(regex = r#"^a node refuses request (\d+) of stream "([\w/-]+)", told "([^"]+)"$"#)]
pub async fn node_refuses_event(w: &mut Mesh, n: u64, stream: String, said: String) {
    let (epoch, seq) = request_at(w, &stream, n).await;
    let e = sdk(w).event(&stream, "session", epoch, seq).await;
    let e = format!("{:#}", e.map(|b| b.map(|b| b.len())).expect_err("rebuilt"));
    assert!(e.contains(&said), "{e}");
}

#[then(regex = r#"^a node refuses request (\d+) of stream "([\w/-]+)", naming format version 1$"#)]
pub async fn v1_refused_by_node(w: &mut Mesh, n: u64, stream: String) {
    let (epoch, seq) = request_at(w, &stream, n).await;
    let e = sdk(w).event(&stream, "session", epoch, seq).await;
    let e = format!("{:#}", e.expect_err("a request of version 1 rebuilt"));
    assert!(e.contains("version 1"), "{e}");
}

/// The nodes start on the build without the addon, Core's own `leader0-node` beside this one's
/// (features/no-agents.feature).
#[given(regex = r"^nodes of the build without agents$")]
pub async fn without_agents(w: &mut Mesh) {
    w.previous = Some(built_node());
}

#[when(regex = r"^node (\d+) is restarted on the build (with|without) agents$")]
pub async fn restart_on_build(w: &mut Mesh, i: usize, build: String) {
    w.previous = Some(built_node());
    // (`this`: the suite's node, `node_bin`)
    on_release(w, i, if build == "with" { "this" } else { "previous" });
    w.wait_ready(i).await;
}

#[then(
    regex = r#"^a client asking node (\d+) for one event of stream "([\w/-]+)" is told an event read is not in this build$"#
)]
pub async fn read_event_not_in_build(w: &mut Mesh, i: usize, stream: String) {
    // (`Control::ReadEvent`, which every build decodes, as JSON: the request on the wire)
    let body = serde_json::json!({
        "op": "read_event",
        "log": { "stream": stream, "writer": "w", "epoch": 1 },
        "seq": 1,
    });
    let body = Bytes::from(serde_json::to_vec(&body).unwrap());
    let e = (w.client().call(i, Kind::Control, body).await).expect_err("refused");
    assert!(
        e.to_string().contains("an event read is not in this build"),
        "{e}"
    );
}

#[when(
    regex = r#"^node (\d+) is killed while a client forks stream "([\w/-]+)" at (\d+) to stream "([\w/-]+)" through it$"#
)]
pub async fn killed_mid_fork(w: &mut Mesh, node: usize, from: String, at: u64, to: String) {
    let client = sdk(w);
    let epoch = leader0_client::epoch_nanos();
    let fork = leader0_client_agents::fork_on(&client, node, &from, at, &to, epoch);
    // killed once the copy has begun: once a reader reads B's first batch, of about 24. (Not
    // later: the copy runs whole in 200 ms, and a reader that waited for a third of it, reading
    // B from 0 each time, now and then saw it only once it had finished.)
    let watch = async {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut c = client.consumer_at(&to, leader0_client::Cursor::new());
        while Instant::now() < deadline {
            match c.poll(1 << 20).await {
                Ok(e) if !e.is_empty() => break,
                Ok(_) => {}
                // (B not there yet)
                Err(_) => c = client.consumer_at(&to, leader0_client::Cursor::new()),
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        w.kill(node);
    };
    let (r, _) = tokio::join!(fork, watch);
    assert!(
        r.is_err(),
        "the fork finished before node {node} was killed"
    );
}

#[when(
    regex = r#"^a client forks stream "([\w/-]+)" at (\d+) to stream "([\w/-]+)" through node (\d+)$"#
)]
pub async fn forks_on(w: &mut Mesh, from: String, at: u64, to: String, node: usize) {
    let epoch = leader0_client::epoch_nanos();
    let r = leader0_client_agents::fork_on(&sdk(w), node, &from, at, &to, epoch).await;
    let (o, _) = r.unwrap_or_else(|e| panic!("the fork asked again: {e:#}"));
    assert!(o.is_some_and(|o| o.len() == at + 1), "the fork asked again");
}

#[then(
    regex = r#"^a reader of stream "([\w/-]+)" reads the first (\d+) events of stream "([\w/-]+)" and the fork event$"#
)]
pub async fn reads_whole_fork(w: &mut Mesh, to: String, at: usize, from: String) {
    let a = read_owned(w, &from, at).await;
    let b = read_owned(w, &to, at + 1).await;
    assert_eq!(b.len(), at + 1, "{to}'s events");
    assert!(b[..at] == a[..at], "{to}'s first {at} are not {from}'s");
    let event: serde_json::Value = serde_json::from_slice(&b[at]).unwrap();
    assert_eq!(
        event,
        serde_json::json!({"type": "fork", "from": from, "at": at})
    );
}

/// What a reader of the nodes reads of owned stream `stream` (the SDK's, over TCP), by
/// sequence number, once it reads `want` events (or 20 s went by).
async fn read_owned(w: &Mesh, stream: &str, want: usize) -> Vec<Vec<u8>> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let mut c = sdk(w).consumer_at(stream, leader0_client::Cursor::new());
        let mut got = std::collections::BTreeMap::new();
        loop {
            let evs = c.poll(4 << 20).await.unwrap();
            if evs.is_empty() {
                break;
            }
            got.extend(evs.into_iter().map(|e| (e.seq, e.payload.to_vec())));
        }
        if got.len() >= want || Instant::now() > deadline {
            assert!(
                got.keys().copied().eq(0..got.len() as u64),
                "{stream} read past a gap"
            );
            return got.into_values().collect();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[then(
    regex = r#"^every node serves the same batches of stream "([\w/-]+)", which an extents SDK reader reads as the session's requests, byte for byte$"#
)]
pub async fn every_node_serves(w: &mut Mesh, stream: String) {
    extents_reads_all(w, stream.clone()).await;
    let first = served(w, 0, &stream).await.unwrap();
    assert!(!first.is_empty(), "node 0 serves nothing");
    for i in 1..w.n {
        let got = served(w, i, &stream).await.unwrap();
        assert!(
            got == first,
            "node {i}: {} batches, node 0 {}",
            got.len(),
            first.len()
        );
    }
    let n = w.session.len() as u64 - 1;
    node_rebuilds(w, n, stream).await;
}

#[then(regex = r#"^stream "([\w/-]+)" is still on the nodes' disks$"#)]
pub async fn still_on_disk(w: &mut Mesh, stream: String) {
    extents_reads_all(w, stream.clone()).await;
    let ws = tiered::session(w, &stream).await;
    let first = served(w, 0, &stream).await.unwrap();
    for i in 0..w.n {
        // the node's own batches: by identity, as a repairing peer asks for them
        let seqs: Vec<u64> = (0..ws.acked).collect();
        let held = w.fetch(i, &ws, &seqs).await.len();
        assert_eq!(held, first.len(), "node {i} holds {held} batches");
        assert!(served(w, i, &stream).await.unwrap() == first, "node {i}");
    }
}

#[then(
    regex = r"^within (\d+) seconds every node's metrics count failed passes of the archive, and how far it is behind$"
)]
pub async fn behind(w: &mut Mesh, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    for i in up(w) {
        loop {
            let failed = series(w, i, "leader0_archive_failures_total").await["default"];
            let lag = series(w, i, "leader0_archive_lag_seconds").await["default"];
            if failed > 0.0 && lag > 1.0 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {i}: {failed} failures, {lag} s behind"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

#[then(
    regex = r#"^a whole SDK reader sees (nothing|the message once) in stream "([\w/-]+)"(, with event "after")?$"#
)]
pub async fn message_whole(w: &mut Mesh, what: String, stream: String, after: String) {
    let (got, _) = sdk_read(w, &stream, Default::default(), None).await;
    let mut want = vec![];
    if what != "nothing" {
        want.push(w.ext.get::<MessageParts>().0.concat());
    }
    if !after.is_empty() {
        want.push(b"after".to_vec());
    }
    assert_eq!(got, want);
}
