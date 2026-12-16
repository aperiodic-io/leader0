//! A contest settled by evidence (`evidence`: the Replication model's `ack_shown`,
//! `firsthand_votes`, `repair_compares`) against peers that answer as scripted: each path
//! `settle_by_evidence`, the regrown disk, the telling and the comparison take.

use super::evidence::VOTE_SKEW_MS;
use super::*;
use crate::rpc::read_frame;
use bytes::BytesMut;
use tokio::io::AsyncWriteExt;

type Script = Arc<dyn Fn(Control) -> (Kind, Bytes) + Send + Sync>;

/// A peer that answers its hello, each control request as `script` says, and a replicate
/// Unknown.
async fn scripted(script: Script) -> std::net::SocketAddr {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            let script = script.clone();
            tokio::spawn(async move {
                let mut buf = BytesMut::new();
                while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                    let (kind, body) = match f.kind {
                        Kind::Hello => (Kind::Ack, PEER_PROTOCOL.to_le_bytes().to_vec().into()),
                        Kind::Control => script(serde_json::from_slice(&f.body).unwrap()),
                        _ => {
                            let a = Ack {
                                status: AckStatus::Unknown,
                                copies: 0,
                                nodes: 0,
                                crc: 0,
                            };
                            (Kind::Ack, encode_acks(&[a]))
                        }
                    };
                    let mut out = BytesMut::new();
                    Frame::new(kind, f.req_id, body).encode_into(&mut out);
                    s.write_all(&out).await.unwrap();
                }
            });
        }
    });
    at
}

fn answer(r: ControlResp) -> (Kind, Bytes) {
    (Kind::ControlResp, r.encode().unwrap().into())
}

fn held(ident: u64, acked: bool, votes: bool) -> (Kind, Bytes) {
    answer(ControlResp::Held {
        held: Some((ident, acked, votes)),
    })
}

/// `Control::Fetch`'s answer of one batch.
fn batches(b: &Batch) -> (Kind, Bytes) {
    let mut v = (b.bytes.len() as u32).to_le_bytes().to_vec();
    v.extend_from_slice(&b.bytes);
    (Kind::Batches, v.into())
}

/// A peer of a release before a request: refused.
fn refused() -> (Kind, Bytes) {
    (Kind::Error, Bytes::from_static(b"unknown variant"))
}

fn log() -> LogId {
    LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    }
}

fn batch(payload: &[u8]) -> Batch {
    Batch::parse(Batch::encode(&log(), 0, &[(0, payload)]).unwrap()).unwrap()
}

/// A node whose peers (ids 1, 2, ...) answer as `scripts` say, each of the stream's nodes.
async fn node_with(dir: &std::path::Path, scripts: Vec<Script>) -> Arc<Node> {
    let n = scripts.len() as u8 + 1;
    node_copies(dir, scripts, n).await
}

/// `node_with`, its `target_copies` as given.
async fn node_copies(dir: &std::path::Path, scripts: Vec<Script>, copies: u8) -> Arc<Node> {
    let mut c = leader0_node::test_util::single(0, "a", dir.into(), "tok".into());
    c.segment_size = 1 << 20;
    for (i, s) in scripts.into_iter().enumerate() {
        let at = scripted(s).await;
        c.peers.push(PeerConfig {
            id: i as u32 + 1,
            domain: format!("d{i}"),
            addr: format!("tcp://{at}").parse().unwrap(),
        });
    }
    c.target_copies = copies;
    Node::open(c).await.unwrap()
}

/// `ours` stored here as a replica's copy (not marked).
async fn holding(node: &Node, ours: &Batch) {
    let stored = node.local.store_local(ours, true).await.unwrap();
    assert!(matches!(stored, Local::Stored));
}

fn script(f: impl Fn(Control) -> (Kind, Bytes) + Send + Sync + 'static) -> Script {
    Arc::new(f)
}

/// Why (`ack_shown`): a peer that marks this node's own bytes acknowledged says they were
/// (its origin told it, this node's mark lost in a crash): this node marks them, keeps them,
/// and counts no second content.
#[tokio::test]
async fn a_peer_showing_this_node_s_bytes_acknowledged_has_it_mark_them() {
    let d = tempfile::tempdir().unwrap();
    let ours = batch(b"ours");
    let i = ours.ident();
    let node = node_with(d.path(), vec![script(move |_| held(i, true, true))]).await;
    holding(&node, &ours).await;
    node.settle_by_evidence(&ours).await.unwrap();
    assert!(node.local.store.marked_acked(&ours.id, i));
    assert!(node.acked_twice.lock().is_empty());
}

/// Why (`ack_shown`): two contents of one identity, each shown acknowledged (a lost disk, or
/// `copies` not a majority): neither node gives its bytes up, and an operator sees both.
#[tokio::test]
async fn two_contents_shown_acknowledged_are_both_kept_and_counted() {
    let d = tempfile::tempdir().unwrap();
    let (ours, other) = (batch(b"ours"), batch(b"other"));
    let o = other.ident();
    let node = node_with(d.path(), vec![script(move |_| held(o, true, true))]).await;
    holding(&node, &ours).await;
    assert!(node.local.store.mark_acked(&ours.id, ours.ident()));
    node.settle_by_evidence(&ours).await.unwrap();
    assert_eq!(node.local.store.get(&ours.id).unwrap().bytes, ours.bytes);
    assert!(
        node.local
            .metrics()
            .contains("\nleader0_contested_acked 1\n")
    );
}

/// Why: two other contents shown acknowledged, neither this node's: no evidence says which,
/// and the batch stays contested.
#[tokio::test]
async fn two_other_contents_shown_acknowledged_settle_nothing() {
    let d = tempfile::tempdir().unwrap();
    let (ours, a, b) = (batch(b"ours"), batch(b"a"), batch(b"b"));
    let (ia, ib) = (a.ident(), b.ident());
    let scripts = vec![
        script(move |_| held(ia, true, true)),
        script(move |_| held(ib, true, true)),
    ];
    let node = node_with(d.path(), scripts).await;
    holding(&node, &ours).await;
    let e = node
        .settle_by_evidence(&ours)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("2 contents"), "{e}");
    assert_eq!(node.local.store.get(&ours.id).unwrap().bytes, ours.bytes);
}

/// Why: bytes a peer shows acknowledged win whatever the count, and this node marks them
/// once it holds them. A peer of a release before `Held` is asked for its bytes instead, and
/// counted as a copy not shown acknowledged.
#[tokio::test]
async fn bytes_shown_acknowledged_win_and_an_old_peer_s_copy_is_counted() {
    let d = tempfile::tempdir().unwrap();
    let (ours, other) = (batch(b"ours"), batch(b"other"));
    let (o, theirs, mine) = (other.ident(), other.clone(), ours.clone());
    let scripts = vec![
        script(move |c| match c {
            Control::Held { .. } => held(o, true, true),
            _ => batches(&theirs),
        }),
        script(move |c| match c {
            Control::Held { .. } => refused(),
            _ => batches(&mine),
        }),
    ];
    let node = node_with(d.path(), scripts).await;
    holding(&node, &ours).await;
    node.settle_by_evidence(&ours).await.unwrap();
    assert_eq!(node.local.store.get(&ours.id).unwrap().bytes, other.bytes);
    assert!(node.local.store.marked_acked(&ours.id, o));
}

/// Why: the bytes that win are taken only as a peer gives them, of their identity: one that
/// refuses them, or gives others, gives nothing, and this node keeps its own.
#[tokio::test]
async fn a_winner_no_peer_gives_is_not_taken() {
    let d = tempfile::tempdir().unwrap();
    let (ours, other) = (batch(b"ours"), batch(b"other"));
    let (o, mine) = (other.ident(), ours.clone());
    let scripts = vec![
        script(move |c| match c {
            Control::Held { .. } => held(o, true, true),
            _ => refused(),
        }),
        script(move |c| match c {
            Control::Held { .. } => held(o, true, true),
            _ => batches(&mine),
        }),
    ];
    let node = node_with(d.path(), scripts).await;
    holding(&node, &ours).await;
    let e = node
        .settle_by_evidence(&ours)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("gave them"), "{e}");
    assert_eq!(node.local.store.get(&ours.id).unwrap().bytes, ours.bytes);
}

/// Why (`firsthand_votes`): a node that opened an empty disk asks its peers how far they
/// followed its log. Past its end, the disk was lost: it is regrown, and takes no replicate
/// and no client's append (Unknown) till it catches up. A peer that refuses the question (a
/// release before it) says nothing, and is not asked again; only a peer may ask it.
#[tokio::test]
async fn a_node_told_its_log_was_followed_past_its_end_is_regrown_till_it_catches_up() {
    let d = tempfile::tempdir().unwrap();
    let scripts = vec![
        script(|_| answer(ControlResp::Followed { next: 1000 })),
        script(|_| refused()),
    ];
    let node = node_with(d.path(), scripts).await;
    assert_eq!(node.undecided.lock().len(), 2);
    for p in node.members().peers.clone() {
        node.decide_regrown(&p).await;
    }
    assert!(node.undecided.lock().is_empty());
    assert!(node.regrown());
    let b = batch(b"x");
    let ack = node.replicate(b.bytes.clone(), true, (1, 7), None).await;
    assert_eq!(ack.status, AckStatus::Unknown, "a replicate");
    let (ack, _) = node.append_timed(1, b.bytes.clone(), vec![]).await;
    assert_eq!(ack.status, AckStatus::Unknown, "an append");
    node.caught_up();
    assert!(!node.regrown());
    // a peer that answers late after the catch-up makes it regrown no more
    node.undecided.lock().push(1);
    node.decide_regrown(&node.members().peers[0].clone()).await;
    assert!(!node.regrown());
    // a client does not ask it
    let asked = node.control_cluster(Control::Followed, Ident::Client).await;
    assert!(asked.is_err());
}

/// Why (`firsthand_votes`): a copy votes, and confirms a replicate or a retry, only if its
/// batch was accepted past `VOTE_SKEW_MS` after this disk caught up; a record of since when
/// that fails to write changes nothing.
#[tokio::test]
async fn a_copy_votes_by_when_its_batch_was_accepted() {
    let d = tempfile::tempdir().unwrap();
    let node = node_with(d.path(), vec![]).await;
    let mut b = batch(b"x");
    let t = 10_000_000;
    b.accept_ms = Some(t);
    holding(&node, &b).await;
    let accepted = node.local.store.time_of_batch(&b.id);
    for (since, votes) in [
        (0, true),
        (u64::MAX, false),
        (t - 2 * VOTE_SKEW_MS, true),
        (t, false),
    ] {
        node.set_votes_since(since);
        assert_eq!(
            node.votes(&b.id),
            votes,
            "since {since}, accepted {accepted:?}"
        );
    }
    // (a retry of it, its copy not voting: no ack is built of it; nor of a replicate of a
    // batch accepted before the catch-up, stored all the same)
    let (ack, _) = node.append_timed(1, b.bytes.clone(), vec![]).await;
    assert_eq!(ack.status, AckStatus::Unknown);
    let other = Batch::encode(&LogId { epoch: 2, ..log() }, 0, &[(0, &b"y"[..])]).unwrap();
    let ack = node.replicate(other.clone(), true, (1, 7), Some(t)).await;
    assert_eq!(ack.status, AckStatus::Unknown, "a replicate");
    assert!(
        node.local
            .store
            .get(&Batch::parse(other).unwrap().id)
            .is_some(),
        "stored"
    );
    node.local.store.db().set_failpoint(Some("votes_since"));
    node.set_votes_since(0);
    assert_eq!(
        node.votes_since.load(Ordering::Relaxed),
        t,
        "not recorded, as it was"
    );
    node.local.store.db().set_failpoint(None);
}

/// Why (`ack_shown`'s `Tell`): a pass with nothing to tell sends nothing, and a peer that
/// refuses the telling (a release before it) is told none of it again.
#[tokio::test]
async fn a_peer_that_refuses_to_be_told_is_told_nothing_more() {
    let d = tempfile::tempdir().unwrap();
    let node = node_with(d.path(), vec![script(|_| refused())]).await;
    let p = node.members().peers[0].clone();
    node.flush_tells(&p).await;
    let b = batch(b"x");
    node.tell_acked(&b.id, b.ident(), &[1]);
    node.flush_tells(&p).await;
    assert!(node.tell.lock().is_empty());
}

/// Why: a replica told a batch it holds was acknowledged knows it now: a contest of it here
/// is over, and its readers read it again.
#[tokio::test]
async fn a_replica_told_its_contested_batch_was_acknowledged_settles_it() {
    let d = tempfile::tempdir().unwrap();
    let node = node_with(d.path(), vec![]).await;
    let b = batch(b"x");
    holding(&node, &b).await;
    node.local.contest(&b);
    assert_eq!(node.local.contested_count(), 1);
    assert_eq!(node.on_acked(vec![(log(), vec![(0, b.ident())])]), 1);
    assert_eq!(node.local.contested_count(), 0);
}

/// Why (`repair_compares`): a peer that refuses an inventory of format 2 (a release before
/// it) is asked for format 1, and repair goes on without comparing its contents; and a range
/// whose identities a peer does not give is passed over, the rest compared.
#[tokio::test]
async fn an_old_peer_is_asked_for_frontiers_and_a_range_it_does_not_name_is_passed_over() {
    let d = tempfile::tempdir().unwrap();
    let old = script(|c| match c {
        Control::Inventory { format: 2, .. } => (
            Kind::Error,
            Bytes::from_static(
                b"an inventory asked for in format 2: this node answers in format 1",
            ),
        ),
        Control::Inventory { .. } => answer(ControlResp::Inventory(Inventory {
            incarnation: 1,
            next: 0,
            end: 0,
            logs: vec![],
            format: INVENTORY_FORMAT_FRONTIERS,
            digests: vec![],
        })),
        _ => answer(ControlResp::Committed),
    });
    let node = node_with(d.path(), vec![old]).await;
    let p = node.members().peers[0].clone();
    node.repair_peer(&p, true).await.unwrap();
    assert!(p.frontiers_only.load(Ordering::Relaxed));
    // a range whose digests differ, whose identities the peer answers with something else
    let b = batch(b"x");
    holding(&node, &b).await;
    let f = node.local.store.frontier(&log());
    let d = LogDigest {
        floor: 0,
        ranges: vec![(0, 12345)],
    };
    node.compare_digests(&p, [(f, d)].into_iter())
        .await
        .unwrap();
    assert_eq!(node.local.contested_count(), 0);
}

/// Why (`marks_durable`, `MC_contested_one_copy_crash_undurable`): an ack below a majority of
/// its stream's nodes (one copy of three) is all that keeps its batch against bytes the other
/// two may hold, so its mark is on disk before the client is answered; one the disk did not
/// take is not answered acknowledged. An ack at a majority (one of one) writes none: its
/// first-hand copies keep it.
#[tokio::test]
async fn an_ack_below_a_majority_is_answered_once_its_mark_is_on_disk() {
    let d = tempfile::tempdir().unwrap();
    let unknown = || script(|_| answer(ControlResp::Held { held: None }));
    let node = node_with(d.path(), vec![unknown(), unknown()]).await;
    let ours = batch(b"ours");
    let ack = node.append(1, ours.bytes.clone()).await;
    assert!(ack.is_success(), "{ack:?}");
    let db = node.local.store.db();
    assert_eq!(db.marks().unwrap(), vec![(log(), 0, vec![(0, 1)])]);
    // the disk refuses the next one: not answered acknowledged
    db.set_failpoint(Some("marks"));
    let next = Batch::parse(Batch::encode(&log(), 1, &[(1, &b"next"[..])]).unwrap()).unwrap();
    let ack = node.append(1, next.bytes.clone()).await;
    assert_eq!(ack.status, AckStatus::Unknown);
    db.set_failpoint(None);

    let d = tempfile::tempdir().unwrap();
    let alone = node_with(d.path(), vec![]).await;
    assert!(alone.append(1, ours.bytes.clone()).await.is_success());
    assert_eq!(
        alone.local.store.db().marks().unwrap(),
        vec![],
        "a majority's ack"
    );
}

/// Why (`marks_durable`): "below a majority" is of the stream's nodes, as the contest that
/// settles it counts them (`settle_by_evidence`), not of the peers an append fans out to: a
/// node's own stream (`__`) is on every node and fans out to `target_copies - 1` of them, so
/// an ack at one copy of three with `target_copies` 1 went out to none, looked like a
/// majority of one, and wrote no mark, which a crash then took.
#[tokio::test]
async fn an_ack_below_a_majority_of_its_stream_s_nodes_writes_its_mark_whatever_it_fans_out_to() {
    let d = tempfile::tempdir().unwrap();
    let unknown = || script(|_| answer(ControlResp::Held { held: None }));
    let node = node_copies(d.path(), vec![unknown(), unknown()], 1).await;
    let own = LogId {
        stream: "__s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&own, 0, &[(0, &b"x"[..])]).unwrap();
    assert!(node.append(1, b).await.is_success());
    assert_eq!(node.local.store.db().marks().unwrap().len(), 1);
}
