//! Owned streams (features/owned.feature): owners that take a session's stream over through
//! the Rust SDK (`Client::own`), over the nodes' TCP door.

use super::*;
use leader0_client::owned::Owner;
use leader0_wire::proto::{OwnerCode, Refused};
use std::collections::{BTreeMap, HashMap};

/// The owners a scenario holds, by name, and the events acknowledged of each stream
/// at their sequence numbers.
#[derive(Default)]
pub struct Owned {
    pub owners: HashMap<String, Owner>,
    pub acked: HashMap<String, BTreeMap<u64, Vec<u8>>>,
    pub sent: u64,
    /// Each stream's latest checkpoint acknowledged: its sequence number and state (F1-4).
    pub ckpts: HashMap<String, (u64, serde_json::Value)>,
    /// The one node of its stream a list kept, the others moved, and the two it moved it to
    ///.
    pub kept: Option<usize>,
    pub moved_to: Vec<usize>,
    /// The three nodes a list of 3 copies keeps of a stream on more.
    pub stay: Vec<usize>,
}

impl std::fmt::Debug for Owned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} owners, {} sent", self.owners.len(), self.sent)
    }
}

#[when(regex = r#"^owner "(\w+)" takes stream "([\w/-]+)" over$"#)]
pub async fn takes_over(w: &mut Mesh, owner: String, stream: String) {
    let o = sdk(w).own(&stream).await;
    let o = o.unwrap_or_else(|e| panic!("{owner} taking {stream} over: {e:#}"));
    w.owned.owners.insert(owner, o);
}

/// An owner whose clock is `hours` ahead: it takes `stream` over at the epoch of that clock, as
/// `Client::own` does at its own.
#[when(regex = r#"^owner "(\w+)" takes stream "([\w/-]+)" over with a clock (\d+) hours? ahead$"#)]
pub async fn takes_over_ahead(w: &mut Mesh, owner: String, stream: String, hours: u64) {
    let epoch = leader0_client::epoch_nanos() + hours * 3_600_000_000_000;
    let o = Owner::takeover(sdk(w).mesh().clone(), &stream, epoch).await;
    let o = o.unwrap_or_else(|e| panic!("{owner} taking {stream} over ahead: {e:#}"));
    w.owned.owners.insert(owner, o);
}

#[then(regex = r#"^owner "(\w+)"'s epoch is above owner "(\w+)"'s$"#)]
pub async fn epoch_above(w: &mut Mesh, owner: String, other: String) {
    let (a, b) = (
        w.owned.owners[&owner].epoch(),
        w.owned.owners[&other].epoch(),
    );
    assert!(a > b, "{owner} at {a}, {other} at {b}");
}

/// `op` on owner's owner of `stream`; once more after it claims the stream again if the node
/// that ran its owner restarted or is down (`Error::reclaim`: nothing was stored), as an owner
/// does.
pub async fn reclaiming<T>(
    w: &mut Mesh,
    owner: &str,
    stream: &str,
    op: impl AsyncFn(&mut Owner) -> leader0_client::Result<T>,
) -> leader0_client::Result<T> {
    let o = w.owned.owners.get_mut(owner).expect("an owner");
    match op(o).await {
        Err(e) if e.reclaim() => {
            let o = sdk(w).own(stream).await?;
            let o = w
                .owned
                .owners
                .entry(owner.into())
                .insert_entry(o)
                .into_mut();
            op(o).await
        }
        r => r,
    }
}

#[when(regex = r#"^owner "(\w+)" appends (\d+) events to stream "([\w/-]+)"$"#)]
pub async fn appends(w: &mut Mesh, owner: String, n: u64, stream: String) {
    for _ in 0..n {
        w.owned.sent += 1;
        let p = format!("{owner}-{}", w.owned.sent).into_bytes();
        let seq = reclaiming(w, &owner, &stream, async |o| {
            o.append(&[(clock(), &p)]).await
        })
        .await;
        let seq = seq.unwrap_or_else(|e| panic!("{owner} appending to {stream}: {e:#}"));
        let acked = w.owned.acked.entry(stream.clone()).or_default();
        assert_eq!(
            seq,
            acked.len() as u64,
            "{owner}'s event numbered past a gap"
        );
        assert!(acked.insert(seq, p).is_none(), "sequence {seq} given twice");
    }
}

#[when(regex = r#"^owner "(\w+)" writes a checkpoint to stream "([\w/-]+)"$"#)]
pub async fn writes_checkpoint(w: &mut Mesh, owner: String, stream: String) {
    w.owned.sent += 1;
    let state = serde_json::json!({ "owner": owner, "step": w.owned.sent });
    let ckpt = async |o: &mut Owner| o.checkpoint(clock(), state.clone()).await;
    let seq = reclaiming(w, &owner, &stream, ckpt).await;
    let seq = seq.unwrap_or_else(|e| panic!("{owner}'s checkpoint of {stream}: {e:#}"));
    let e = leader0_client::owned::ControlEvent::Checkpoint {
        state: state.clone(),
    };
    let acked = w.owned.acked.entry(stream.clone()).or_default();
    assert_eq!(seq, acked.len() as u64, "{owner}'s checkpoint past a gap");
    acked.insert(seq, e.encode());
    w.owned.ckpts.insert(stream, (seq, state));
}

#[when(regex = r#"^owner "(\w+)" hands stream "([\w/-]+)" off to "([\w-]+)", noting "([^"]*)"$"#)]
pub async fn hands_off(w: &mut Mesh, owner: String, stream: String, to: String, note: String) {
    let handoff = async |o: &mut Owner| o.handoff(clock(), &to, &note).await;
    let seq = reclaiming(w, &owner, &stream, handoff).await;
    let seq = seq.unwrap_or_else(|e| panic!("{owner}'s handoff of {stream}: {e:#}"));
    let e = leader0_client::owned::ControlEvent::Handoff {
        from: w.owned.owners[&owner].epoch(),
        to: to.clone(),
        note: note.clone(),
    };
    let acked = w.owned.acked.entry(stream).or_default();
    assert_eq!(seq, acked.len() as u64, "{owner}'s handoff past a gap");
    acked.insert(seq, e.encode());
}

#[then(
    regex = r#"^owner "(\w+)" is handed stream "([\w/-]+)"'s checkpoint, and reads every acknowledged event from it on$"#
)]
pub async fn handed_checkpoint(w: &mut Mesh, owner: String, stream: String) {
    let (k, state) = w.owned.ckpts[&stream].clone();
    let got = reclaiming(w, &owner, &stream, async |o| o.read_checkpoint().await).await;
    let o = &w.owned.owners[&owner];
    let got = got.unwrap_or_else(|e| panic!("{owner} reading {stream}'s checkpoint: {e:#}"));
    assert_eq!(got, Some((k, state)), "{owner}'s checkpoint of {stream}");
    let read = o.read(k, u32::MAX).await;
    let read: BTreeMap<u64, Vec<u8>> = (read.unwrap_or_else(|e| panic!("{e:#}")).into_iter())
        .map(|(s, p)| (s, p.to_vec()))
        .collect();
    let mut want = w.owned.acked[&stream].clone();
    let want = want.split_off(&k);
    assert_eq!(read, want, "{owner}'s log of {stream} from its checkpoint");
}

#[then(
    regex = r#"^after (\d+) more seconds every node up still holds stream "([\w/-]+)" from its checkpoint on$"#
)]
pub async fn kept_from_checkpoint(w: &mut Mesh, secs: u64, stream: String) {
    tokio::time::sleep(Duration::from_secs(secs)).await;
    let k = w.owned.ckpts[&stream].0;
    let running: Vec<bool> = (w.procs.lock().unwrap().iter())
        .map(|p| p.is_some())
        .collect();
    for i in (0..w.n).filter(|&i| running[i]) {
        let ends = Control::Ends {
            stream: stream.clone(),
        };
        let trimmed = match w.client().control(i, &ends).await {
            Ok(ControlResp::Ends { ends, .. }) => {
                (ends.iter()).filter(|e| e.0 == OWNER).map(|e| e.2).max()
            }
            r => panic!("node {i}: {r:?}"),
        };
        assert!(
            trimmed.is_some_and(|t| t <= k),
            "node {i}: {stream} trimmed to {trimmed:?}, past its checkpoint at {k}"
        );
    }
}

#[then(
    regex = r#"^owner "(\w+)" is told stream "([\w/-]+)"'s last word is owner "(\w+)"'s handoff to "([\w-]+)", noting "([^"]*)"$"#
)]
pub async fn told_handoff(
    w: &mut Mesh,
    owner: String,
    stream: String,
    from: String,
    to: String,
    note: String,
) {
    let (o, epoch) = (&w.owned.owners[&owner], w.owned.owners[&from].epoch());
    let got = o.last_handoff().await;
    let got = got.unwrap_or_else(|e| panic!("{owner} reading {stream}'s last word: {e:#}"));
    let seq = w.owned.acked[&stream].len() as u64 - 1;
    assert_eq!(
        got,
        Some((seq, epoch, to, note)),
        "{owner}'s last word of {stream}"
    );
}

#[then(
    regex = r#"^within (\d+) seconds a reader of every node reads owner "(\w+)"'s handoff to "([\w-]+)" as stream "([\w/-]+)"'s last event, typed as a handoff$"#
)]
pub async fn reader_reads_handoff(
    w: &mut Mesh,
    secs: u64,
    from: String,
    to: String,
    stream: String,
) {
    let epoch = w.owned.owners[&from].epoch();
    let deadline = Instant::now() + Duration::from_secs(secs);
    for i in 0..w.n {
        loop {
            let got = read_node(w, i, &stream).await;
            let last = got
                .last_key_value()
                .map(|(_, p)| leader0_client::owned::ControlEvent::parse(p));
            if let Some(Some(leader0_client::owned::ControlEvent::Handoff {
                from, to: t, ..
            })) = &last
            {
                assert_eq!((*from, t), (epoch, &to), "node {i}'s handoff");
                break;
            }
            assert!(Instant::now() < deadline, "node {i} reads {last:?} last");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

#[when(regex = r#"^owner "(\w+)" appends (\d+) events of (\d+) KiB to stream "([\w/-]+)"$"#)]
pub async fn appends_sized(w: &mut Mesh, owner: String, n: u64, kib: usize, stream: String) {
    // (16 an append: one batch of them)
    let mut left = n;
    while left > 0 {
        let k = left.min(16);
        let events: Vec<Vec<u8>> = (0..k)
            .map(|_| {
                w.owned.sent += 1;
                let mut p = format!("{owner}-{}-", w.owned.sent).into_bytes();
                p.resize(kib << 10, b'.');
                p
            })
            .collect();
        let batch: Vec<(u64, &[u8])> = events.iter().map(|p| (clock(), &p[..])).collect();
        let seq = reclaiming(w, &owner, &stream, async |o| o.append(&batch).await).await;
        let seq = seq.unwrap_or_else(|e| panic!("{owner} appending to {stream}: {e:#}"));
        let acked = w.owned.acked.entry(stream.clone()).or_default();
        assert_eq!(
            seq,
            acked.len() as u64,
            "{owner}'s events numbered past a gap"
        );
        for (i, p) in events.into_iter().enumerate() {
            acked.insert(seq + i as u64, p);
        }
        left -= k;
    }
}

#[then(
    regex = r#"^owner "(\w+)"'s next append to stream "([\w/-]+)" is refused, as (another owner took over|the stream is deleted)$"#
)]
pub async fn refused(w: &mut Mesh, owner: String, stream: String, why: String) {
    let o = w.owned.owners.get_mut(&owner).expect("an owner");
    let e = o.append(&[(clock(), b"late")]).await.unwrap_err();
    let r = e.downcast_ref::<Refused>().copied();
    match why.as_str() {
        "another owner took over" => assert!(matches!(r, Some(Refused::Fenced(_))), "{e:#}"),
        _ => {
            assert!(matches!(r, Some(Refused::Deleted(_))), "{e:#}");
            w.owned.acked.remove(&stream);
        }
    }
}

#[then(
    regex = r#"^owner "(\w+)" reads every acknowledged event of stream "([\w/-]+)" at its number, (\d+) of them$"#
)]
pub async fn reads(w: &mut Mesh, owner: String, stream: String, n: u64) {
    let read = reclaiming(w, &owner, &stream, async |o| o.read(0, u32::MAX).await).await;
    let o = &w.owned.owners[&owner];
    let got: BTreeMap<u64, Vec<u8>> = (read.unwrap().into_iter())
        .map(|(s, p)| (s, p.to_vec()))
        .collect();
    let want = w.owned.acked.get(&stream).cloned().unwrap_or_default();
    assert_eq!(want.len() as u64, n, "acknowledged");
    assert_eq!(got, want, "{owner}'s log of {stream}");
    assert_eq!(o.len(), n, "{owner}'s next sequence number");
}

#[then(
    regex = r#"^within (\d+) seconds retention has taken the first (\d+) events of stream "([\w/-]+)" from every node( up)?$"#
)]
pub async fn retention_took(w: &mut Mesh, secs: u64, n: u64, stream: String, up: String) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    let running: Vec<bool> = w
        .procs
        .lock()
        .unwrap()
        .iter()
        .map(|p| p.is_some())
        .collect();
    for i in (0..w.n).filter(|&i| up.is_empty() || running[i]) {
        loop {
            let ends = Control::Ends {
                stream: stream.clone(),
            };
            let trimmed = match w.client().control(i, &ends).await {
                Ok(ControlResp::Ends { ends, .. }) => {
                    (ends.iter()).filter(|e| e.0 == OWNER).map(|e| e.2).max()
                }
                _ => None,
            };
            if trimmed.is_some_and(|t| t >= n) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {i}: {stream} trimmed to {trimmed:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

/// The tenant's SDK, which knows the gateway and nothing else.
pub fn tenant_sdk(w: &Mesh, tenant: &str) -> leader0_client::Client {
    let frames = format!("tcp://127.0.0.1:{}", w.gateway_port);
    leader0_client::Client::connect(&[frames], &format!("tok-{tenant}")).unwrap()
}

#[then(
    regex = r#"^the tenant "(\w+)" taking stream "([\w/-]+)" over is refused, as the gateway serves no owned stream, and no node took a promise$"#
)]
pub async fn tenant_refused_own(w: &mut Mesh, tenant: String, stream: String) {
    let e = tenant_sdk(w, &tenant).own(&stream).await.err();
    let e = format!("{:#}", e.expect("refused"));
    assert!(e.contains("forbidden") && e.contains("owned"), "{e}");
    // (the nodes' own owner, at the lowest epoch: a node that took the tenant's promise would
    // fence it, and its takeover fail)
    let o = Owner::takeover(sdk(w).mesh().clone(), &stream, 1).await;
    o.unwrap_or_else(|e| panic!("a node took the tenant's promise: {e:#}"));
}

#[then(
    regex = r#"^owner "(\w+)" taking stream "([\w/-]+)" over is refused, as its class's retention cuts it another way$"#
)]
pub async fn refused_own_class(w: &mut Mesh, owner: String, stream: String) {
    let e = sdk(w).own(&stream).await.err();
    let e = format!(
        "{:#}",
        e.unwrap_or_else(|| panic!("{owner} took {stream} over"))
    );
    assert!(e.contains("forbidden") && e.contains("owned"), "{e}");
}

/// `leader0-node owner <stream> --json` against the cluster, and what it printed in words.
pub fn owner_command(w: &Mesh, stream: &str) -> (serde_json::Value, String) {
    let run = |json: bool| {
        let mut c = Command::new(node_bin());
        c.args(["owner", stream, "--cluster"])
            .arg(w.root().join("cluster.json"));
        if json {
            c.arg("--json");
        }
        let out = c.output().unwrap();
        let said = String::from_utf8_lossy(&out.stdout).to_string();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{said}{err}");
        said
    };
    let report = serde_json::from_str(&run(true)).expect("the command's JSON");
    (report, run(false))
}

#[then(
    regex = r#"^the operator's owner command shows every node of stream "([\w/-]+)" fenced at owner "(\w+)", holding (\d+) events in runs of owner "(\w+)" from (\d+) and owner "(\w+)" from (\d+)$"#
)]
#[allow(clippy::too_many_arguments)]
pub async fn owner_shows(
    w: &mut Mesh,
    stream: String,
    holder: String,
    held: u64,
    a: String,
    from_a: u64,
    b: String,
    from_b: u64,
) {
    let epoch = |owner: &str| w.owned.owners[owner].epoch();
    let runs = serde_json::json!([
        { "epoch": epoch(&a), "first_seq": from_a },
        { "epoch": epoch(&b), "first_seq": from_b },
    ]);
    // (an owner's batch is acknowledged on a majority: the third node holds it a moment later)
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (report, words) = owner_command(w, &stream);
        let nodes = report["nodes"].as_array().expect("a node a copy");
        let alike = |n: &serde_json::Value| {
            n["fence"] == epoch(&holder) && n["held"] == held && n["runs"] == runs
        };
        if nodes.len() == w.n && nodes.iter().all(alike) {
            assert_eq!(report["stream"], stream.as_str());
            assert!(nodes.iter().all(|n| n["deleted"] == false), "{report}");
            let line = format!("fence {}, {held} events", epoch(&holder));
            assert_eq!(words.matches(&line).count(), w.n, "{words}");
            return;
        }
        assert!(Instant::now() < deadline, "{report}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Every node holds the stream fenced at the owner's epoch and nothing of its log: a promise
/// taken, no batch.
#[then(
    regex = r#"^the operator's owner command shows every node of stream "([\w/-]+)" fenced at owner "(\w+)", holding nothing$"#
)]
pub async fn owner_fenced(w: &mut Mesh, stream: String, holder: String) {
    let epoch = w.owned.owners[&holder].epoch();
    let (report, _) = owner_command(w, &stream);
    let nodes = report["nodes"].as_array().expect("a node a copy");
    assert_eq!(nodes.len(), w.n, "{report}");
    for n in nodes {
        assert!(n["fence"] == epoch && n["held"] == 0, "{report}");
    }
}

#[then(
    regex = r#"^the operator's owner command shows stream "([\w/-]+)" deleted on nodes (\d+) and (\d+), and that node (\d+) did not answer$"#
)]
pub async fn owner_shows_deleted(w: &mut Mesh, stream: String, a: usize, b: usize, down: usize) {
    let (report, words) = owner_command(w, &stream);
    let nodes = report["nodes"].as_array().expect("a node a copy");
    for i in [a, b] {
        assert_eq!(nodes[i]["node"], i, "{report}");
        assert_eq!(nodes[i]["deleted"], true, "{report}");
        assert!(nodes[i]["deleted_below"].as_u64() > nodes[i]["fence"].as_u64());
        assert!(
            words.contains(&format!("node {i}: deleted below epoch")),
            "{words}"
        );
    }
    assert!(nodes[down]["error"].is_string(), "{report}");
    assert!(
        words.contains(&format!("node {down}: no answer")),
        "{words}"
    );
}

/// What a reader with its own cursor reads of the stream from node `i`: each event by its
/// sequence number (an owner log's batch is numbered as the stream is), and none twice.
pub async fn read_node(w: &Mesh, i: usize, stream: &str) -> BTreeMap<u64, Vec<u8>> {
    let (mut cursor, mut got) = (BTreeMap::<(String, u64), u64>::new(), BTreeMap::new());
    loop {
        let req = Control::ReadCursor {
            stream: stream.into(),
            cursor: (cursor.iter())
                .map(|((w, e), s)| (w.clone(), *e, *s))
                .collect(),
            max_bytes: 1 << 20,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&req).unwrap());
        let f = w.client().call(i, Kind::Control, body).await.unwrap();
        assert_eq!(
            f.kind,
            Kind::Batches,
            "{}",
            String::from_utf8_lossy(&f.body)
        );
        if f.body.is_empty() {
            return got;
        }
        let mut b = f.body.clone();
        while b.len() >= 4 {
            let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
            let x = Batch::parse(b.slice(4..4 + n)).unwrap();
            b = b.slice(4 + n..);
            for (k, e) in x.events().enumerate() {
                let seq = x.id.first_seq + k as u64;
                assert!(
                    got.insert(seq, e.payload.to_vec()).is_none(),
                    "node {i}: seq {seq} twice"
                );
            }
            cursor.insert((x.id.log.writer.clone(), x.id.log.epoch), x.end_seq());
        }
    }
}

#[then(
    regex = r#"^within (\d+) seconds a reader of every node reads exactly the acknowledged events of stream "([\w/-]+)", (\d+) of them$"#
)]
pub async fn every_node_reads(w: &mut Mesh, secs: u64, stream: String, n: usize) {
    let want = w.owned.acked.get(&stream).cloned().unwrap_or_default();
    assert_eq!(want.len(), n, "acknowledged");
    let deadline = Instant::now() + Duration::from_secs(secs);
    for i in 0..w.n {
        loop {
            let got = read_node(w, i, &stream).await;
            // never an event that is not the acknowledged one at its number
            for (seq, p) in &got {
                let p = String::from_utf8_lossy(p);
                assert_eq!(
                    want.get(seq).map(|w| &w[..]),
                    Some(p.as_bytes()),
                    "node {i} reads {p:?} at {seq}"
                );
            }
            if got == want {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {i} reads {} of {n}",
                got.len()
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

#[when(
    regex = r#"^the operator gives every node a list that leaves out two of stream "([\w/-]+)"'s nodes$"#
)]
pub async fn place_without_two_of(w: &mut Mesh, stream: String) {
    // the stream's nodes as a client asks for them, the first of them kept
    let ask = Control::Nodes {
        stream: stream.clone(),
    };
    let on = match w.client().control(0, &ask).await.unwrap() {
        ControlResp::Nodes { nodes, .. } => nodes,
        r => panic!("{r:?}"),
    };
    assert_eq!(on.len(), 3, "{stream}'s nodes: {on:?}");
    let out = [on[1].id as usize, on[2].id as usize];
    let said = run_place(w, members(w, (0..w.n).filter(|i| !out.contains(i))));
    assert!(
        said.contains(&format!("with {0} of {0} nodes", w.n)),
        "{said}"
    );
    w.owned.kept = Some(on[0].id as usize);
    let was: Vec<usize> = on.iter().map(|m| m.id as usize).collect();
    let now = match w.client().control(0, &ask).await.unwrap() {
        ControlResp::Nodes { nodes, .. } => nodes,
        r => panic!("{r:?}"),
    };
    w.owned.moved_to = (now.iter().map(|m| m.id as usize))
        .filter(|i| !was.contains(i))
        .collect();
}

#[when(regex = r"^the one node of the stream that the list kept is (stopped|started)$")]
pub async fn kept_is(w: &mut Mesh, how: String) {
    let i = w
        .owned
        .kept
        .expect("a list that kept one node of the stream");
    match how.as_str() {
        "stopped" => w.kill(i),
        _ => {
            w.start(i);
            w.wait_ready(i).await;
        }
    }
}

#[then(
    regex = r#"^owner "(\w+)" taking stream "([\w/-]+)" over is refused, as its new nodes have not settled$"#
)]
pub async fn takeover_unsettled(w: &mut Mesh, owner: String, stream: String) {
    let o = sdk(w).own(&stream).await;
    assert!(
        o.is_err(),
        "{owner} took {stream} over at {:?}",
        o.map(|o| o.len())
    );
}

/// Two of the three nodes that a list with 3 copies will keep of `stream`, now on more: a list
/// that places it on fewer nodes keeps the first of them.
#[when(regex = r#"^two of the three nodes that 3 copies of stream "([\w/-]+)" keep are stopped$"#)]
pub async fn two_that_stay_stopped(w: &mut Mesh, stream: String) {
    let ask = Control::Nodes {
        stream: stream.clone(),
    };
    let on = match w.client().control(0, &ask).await.unwrap() {
        ControlResp::Nodes { nodes, .. } => nodes,
        r => panic!("{r:?}"),
    };
    assert_eq!(on.len(), 5, "{stream}'s nodes: {on:?}");
    w.owned.stay = on[..3].iter().map(|m| m.id as usize).collect();
    for i in [w.owned.stay[0], w.owned.stay[1]] {
        w.kill(i);
    }
}

/// Every node killed, those down with them, then all started: no owner's background tell
/// outlives it to bring the two up.
#[when(regex = r"^the nodes still up are killed, and every node is started$")]
pub async fn all_started_again(w: &mut Mesh) {
    for i in (0..w.n).filter(|&i| w.is_up(i)).collect::<Vec<_>>() {
        w.kill(i);
    }
    for i in 0..w.n {
        w.start(i);
    }
    for i in 0..w.n {
        w.wait_ready(i).await;
    }
}

#[when(regex = r"^the third of them is stopped$")]
pub async fn third_that_stays_stopped(w: &mut Mesh) {
    w.kill(w.owned.stay[2]);
}

#[when(regex = r#"^the three nodes the list kept of stream "([\w/-]+)" settle under it$"#)]
pub async fn stay_settle(w: &mut Mesh, stream: String) {
    settle_nodes(w, w.owned.stay.clone(), &stream).await;
}

#[when(regex = r#"^the two nodes the list moved stream "([\w/-]+)" to settle under it$"#)]
pub async fn moved_to_settle(w: &mut Mesh, stream: String) {
    settle_nodes(w, w.owned.moved_to.clone(), &stream).await;
}

/// The stream's nodes by the list the node `ask` goes by, in its order.
async fn nodes_of(w: &Mesh, ask: usize, stream: &str) -> Vec<usize> {
    let ask_for = Control::Nodes {
        stream: stream.into(),
    };
    match w.client().control(ask, &ask_for).await.unwrap() {
        ControlResp::Nodes { nodes, .. } => nodes.iter().map(|m| m.id as usize).collect(),
        r => panic!("{r:?}"),
    }
}

#[when(regex = r#"^the first of the two nodes of stream "([\w/-]+)" is stopped$"#)]
pub async fn first_of_two_stopped(w: &mut Mesh, stream: String) {
    w.owned.stay = nodes_of(w, 0, &stream).await;
    assert_eq!(w.owned.stay.len(), 2, "{stream}'s nodes");
    w.kill(w.owned.stay[0]);
}

/// Given by `leader0-node place` with a node down, which it says it did not reach.
fn place_one_copy(w: &Mesh, on: Vec<usize>, class: &str) {
    let list = serde_json::json!({
        "nodes": members(w, on.into_iter()), "target_copies": 3, "copies": { class: 1 }
    });
    let said = run_place(w, list);
    assert!(
        said.contains(&format!("with {} of {} nodes", w.n - 1, w.n)),
        "{said}"
    );
}

#[when(
    regex = r#"^the operator gives the list of the nodes other than the one stopped, with 1 copy of the streams "([\w/*-]+)"$"#
)]
pub async fn place_other_than_the_stopped(w: &mut Mesh, class: String) {
    let on = (0..w.n).filter(|&i| i != w.owned.stay[0]).collect();
    place_one_copy(w, on, &class);
}

#[when(
    regex = r#"^the operator gives the list of the nodes other than those two, with 1 copy of the streams "([\w/*-]+)"$"#
)]
pub async fn place_other_than_two(w: &mut Mesh, class: String) {
    let on = (0..w.n).filter(|i| !w.owned.stay.contains(i)).collect();
    place_one_copy(w, on, &class);
}

#[when(
    regex = r#"^the operator gives the list of all the nodes, which moves stream "([\w/-]+)" to the one stopped, with 1 copy of the streams "([\w/*-]+)"$"#
)]
pub async fn place_back_on_the_stopped(w: &mut Mesh, stream: String, class: String) {
    let up = (0..w.n).find(|&i| w.is_up(i)).unwrap();
    w.owned.moved_to = nodes_of(w, up, &stream).await;
    place_one_copy(w, (0..w.n).collect(), &class);
    assert_eq!(nodes_of(w, up, &stream).await, w.owned.stay[..1]);
}

#[when(
    regex = r#"^the one stopped is started, and settles before stream "([\w/-]+)" is handed off$"#
)]
pub async fn stopped_settles(w: &mut Mesh, stream: String) {
    let node = w.owned.stay[0];
    w.start(node);
    w.wait_ready(node).await;
    settle_nodes(w, vec![node], &stream).await;
}

#[when(regex = r"^the node that had it meanwhile is stopped$")]
pub async fn meanwhile_stopped(w: &mut Mesh) {
    assert_eq!(w.owned.moved_to.len(), 1);
    w.kill(w.owned.moved_to[0]);
}

/// As an operator waits for it (docs/runbooks/replace-a-node.md, 3).
#[when(regex = r"^no node waits for another to settle, within (\d+) seconds$")]
pub async fn none_waits_to_settle(w: &mut Mesh, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    for i in 0..w.n {
        loop {
            // (a pass, then whom it waited for)
            let r = w.client().control(i, &Control::Repair).await;
            let m = scrape(w, i).await;
            let waits = m
                .lines()
                .find(|l| l.starts_with("leader0_settle_waits_for{"));
            if waits.is_none()
                && matches!(&r, Ok(ControlResp::Repair { errors, .. }) if errors.is_empty())
            {
                break;
            }
            assert!(Instant::now() < deadline, "node {i}: {waits:?}, {r:?}");
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

async fn settle_nodes(w: &mut Mesh, nodes: Vec<usize>, stream: &str) {
    // (a repair pass each, as the operator's `leader0-node repair` runs it, till every peer is
    // followed: the nodes the list left out still hold the stream, and hand nothing off)
    let deadline = Instant::now() + Duration::from_secs(60);
    for i in nodes {
        loop {
            match w.client().control(i, &Control::Repair).await {
                Ok(ControlResp::Repair { errors, .. }) if errors.is_empty() => break,
                r => assert!(Instant::now() < deadline, "node {i} of {stream}: {r:?}"),
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

#[when(regex = r#"^owner "(\w+)" is done with stream "([\w/-]+)"$"#)]
pub async fn done_with(w: &mut Mesh, owner: String, stream: String) {
    // (its tells finished, as an owner's last append's; then nothing of it writes again)
    let o = w
        .owned
        .owners
        .remove(&owner)
        .expect("an owner that took it over");
    o.told().await;
    drop((o, stream));
}

#[then(
    regex = r#"^owner "(\w+)" taking stream "([\w/-]+)" over through node (\d+) is refused, as a writer wrote it$"#
)]
pub async fn refused_written(w: &mut Mesh, owner: String, stream: String, node: usize) {
    let (mc, epoch) = (sdk(w).mesh().clone(), leader0_client::epoch_nanos());
    let e = Owner::takeover_on(mc, node, &stream, epoch).await.err();
    let e = e.unwrap_or_else(|| panic!("{owner} took the writer's {stream} over"));
    let said = format!("{e:#}");
    let code = e
        .downcast_ref::<leader0_client::owned::OwnerAnswer>()
        .map(|a| a.0);
    assert_eq!(code, Some(OwnerCode::Exists), "{said}");
    assert!(said.contains("a writer's stream"), "{said}");
}

#[then(
    regex = r#"^owner "(\w+)" taking stream "([\w/-]+)" over through node (\d+) cannot complete, as it needs all (\d+) nodes' promises$"#
)]
pub async fn needs_every_node(w: &mut Mesh, owner: String, stream: String, node: usize, n: usize) {
    let (mc, epoch) = (sdk(w).mesh().clone(), leader0_client::epoch_nanos());
    let e = Owner::takeover_on(mc, node, &stream, epoch).await.err();
    let e = e.unwrap_or_else(|| panic!("{owner} took {stream} over with a node down"));
    let said = format!("{e:#}");
    let why = format!("a claim needs all {n} of its nodes' promises");
    assert!(said.contains(&why), "{said}");
}

#[when(
    regex = r#"^the operator (gives|forces) the list of nodes? ([\d, and]+?)(?: alone)?, where the streams "([\w/*-]+)" are owned$"#
)]
pub async fn place_owning(w: &mut Mesh, how: String, list: String, class: String) {
    let nodes = members(w, ids(&list).into_iter());
    let list = serde_json::json!({
        "nodes": nodes, "target_copies": 3, "owned": { class: true }
    });
    let (ok, said, err) = try_place(w, list, how == "forces");
    assert!(ok, "{said}{err}");
}

#[then(
    regex = r#"^owner "(\w+)" taking stream "([\w/-]+)" over through node (\d+) cannot complete, as node \d+ promises no claim of it$"#
)]
pub async fn promises_none(w: &mut Mesh, owner: String, stream: String, node: usize) {
    let (mc, epoch) = (sdk(w).mesh().clone(), leader0_client::epoch_nanos());
    let e = Owner::takeover_on(mc, node, &stream, epoch).await.err();
    let e = e.unwrap_or_else(|| panic!("{owner} took {stream} over without its events"));
    let said = format!("{e:#}");
    assert!(said.contains("nodes needed answered"), "{said}");
}

#[when(regex = r#"^owner "(\w+)" takes stream "([\w/-]+)" over through node (\d+)$"#)]
pub async fn takes_over_on(w: &mut Mesh, owner: String, stream: String, node: usize) {
    let (mc, epoch) = (sdk(w).mesh().clone(), leader0_client::epoch_nanos());
    let o = Owner::takeover_on(mc, node, &stream, epoch).await;
    let o = o.unwrap_or_else(|e| panic!("{owner} taking {stream} over: {e:#}"));
    w.owned.owners.insert(owner, o);
}

/// A few milliseconds, then node `node` killed: while what runs beside it is mid-flight.
pub async fn kill_soon(w: &Mesh, node: usize, ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
    w.kill(node);
}

#[when(
    regex = r#"^node (\d+) is killed while owner "(\w+)" appends (\d+) events to stream "([\w/-]+)", and owner "(\w+)" claims it again and sends on$"#
)]
pub async fn killed_mid_append(w: &mut Mesh, node: usize, owner: String, n: u64, stream: String) {
    let mut o = w.owned.owners.remove(&owner).expect("an owner");
    let mut acked = w.owned.acked.remove(&stream).unwrap_or_default();
    let (mut killed, mut claims) = (false, 0);
    for i in 0..n {
        w.owned.sent += 1;
        let p = format!("{owner}-{}", w.owned.sent).into_bytes();
        loop {
            let at = acked.len() as u64;
            // (the kill lands mid-append, about halfway through)
            let r = match !killed && i == n / 2 {
                true => {
                    killed = true;
                    let events = [(clock(), &p[..])];
                    let append = o.append(&events);
                    tokio::join!(append, kill_soon(w, node, 1)).0
                }
                false => o.append(&[(clock(), &p)]).await,
            };
            match r {
                Ok(seq) => {
                    assert_eq!(seq, at, "{owner}'s event numbered past a gap");
                    acked.insert(seq, p);
                    break;
                }
                // the outcome not known (or its node gone): claim again through a node up, and
                // read the claim's next number: past the one expected, the event is there (no
                // one else writes the stream); else it is sent again at that number
                Err(e) => {
                    claims += 1;
                    assert!(claims < 5, "{owner} claimed {stream} {claims} times: {e:#}");
                    o = sdk(w)
                        .own(&stream)
                        .await
                        .unwrap_or_else(|e| panic!("{e:#}"));
                    if o.len() > at {
                        assert_eq!(o.len(), at + 1, "{owner}'s claim past its event");
                        let read = o.read(at, u32::MAX).await.unwrap();
                        assert_eq!(read.first().map(|e| &e.1[..]), Some(&p[..]));
                        acked.insert(at, p);
                        break;
                    }
                }
            }
        }
    }
    assert!(claims > 0, "{owner} went on through node {node} killed");
    w.owned.owners.insert(owner, o);
    w.owned.acked.insert(stream, acked);
}

#[when(
    regex = r#"^node (\d+) is killed while owner "(\w+)" takes stream "([\w/-]+)" over through it$"#
)]
pub async fn killed_mid_takeover(w: &mut Mesh, node: usize, owner: String, stream: String) {
    let (mc, epoch) = (sdk(w).mesh().clone(), leader0_client::epoch_nanos());
    let claim = Owner::takeover_on(mc, node, &stream, epoch);
    // (whatever it came to: the next claim holds every acknowledged event)
    let (r, _) = tokio::join!(claim, kill_soon(w, node, 5));
    if let Ok(o) = r {
        w.owned.owners.insert(owner, o);
    }
}

/// A batch of owner `owner` at number `at` of `stream`, as its client sends it again after an
/// answer it lost (or one that skips a number): refused `seq_mismatch` at the stream's next
/// number, and nothing stored (crates/models/src/owned_local.rs, rule `dense`).
#[then(
    regex = r#"^owner "(\w+)"'s batch sent (?:again )?at number (\d+) of stream "([\w/-]+)" is refused, as the stream's next number is (\d+)$"#
)]
pub async fn sent_at(w: &mut Mesh, owner: String, at: u64, stream: String, next: u64) {
    use leader0_wire::proto::{Batch, LogId, OWNER, OwnerReq, OwnerResp, decode_owner};
    let epoch = w.owned.owners[&owner].epoch();
    let log = LogId {
        stream: stream.clone(),
        writer: OWNER.into(),
        epoch,
    };
    let b = Batch::encode(&log, at, &[(clock(), b"again")]).unwrap();
    let req = OwnerReq::Append {
        stream,
        epoch,
        expect: Some(at),
        ckpt: false,
        told: false,
    };
    let body = leader0_wire::proto::encode_owner(&req, &b);
    let f = w.client().call(0, Kind::Owner, body).await.unwrap();
    let (head, _) = decode_owner(&f.body).unwrap();
    match head {
        OwnerResp::Refused { code, at, .. } => {
            assert_eq!(
                (code, at),
                (OwnerCode::SeqMismatch, next),
                "{owner}'s batch"
            )
        }
        r => panic!("{owner}'s batch at a number not the stream's next: {r:?}"),
    }
}

#[when(
    regex = r#"^node (\d+) is killed (\d+) times while owner "(\w+)" takes stream "([\w/-]+)" over through it, each claim sent again at its epoch once the node is back$"#
)]
pub async fn killed_mid_claims(
    w: &mut Mesh,
    node: usize,
    times: u64,
    owner: String,
    stream: String,
) {
    let (mut kept, mut answered) = (0, 0);
    for k in 0..times {
        let (mc, epoch) = (sdk(w).mesh().clone(), leader0_client::epoch_nanos());
        // (the kill lands before the promise, between it and the answer, or after the answer)
        let claim = Owner::takeover_on(mc.clone(), node, &stream, epoch);
        let (first, _) = tokio::join!(claim, kill_soon(w, node, k));
        w.start(node);
        w.wait_ready(node).await;
        let again = Owner::takeover_on(mc, node, &stream, epoch).await;
        let fenced = |e: &leader0_client::Error| matches!(e.downcast_ref::<Refused>(), Some(Refused::Fenced(f)) if *f >= epoch);
        match (&first, &again) {
            (Ok(_), Ok(_)) => panic!("{owner}'s claim at {epoch} answered twice"),
            (Ok(_), Err(e)) => assert!(fenced(e), "{owner}'s claim sent again: {e:#}"),
            // (the promise outlived the kill, its answer did not)
            (Err(_), Err(e)) if fenced(e) => kept += 1,
            (Err(_), Err(e)) => panic!("{owner}'s claim sent again: {e:#}"),
            (Err(_), Ok(_)) => {}
        }
        answered += first.is_ok() as u64 + again.is_ok() as u64;
        if let Some(o) = first.ok().or(again.ok()) {
            w.owned.owners.insert(owner.clone(), o);
        }
    }
    eprintln!(
        "{owner}: {kept} of {times} promises outlived their answer, {answered} claims answered"
    );
}
