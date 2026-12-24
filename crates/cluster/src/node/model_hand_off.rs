//! Several streams handed off at once, against real and scripted peers: the Rebalance model's
//! steps (crates/models/src/rebalance.rs).

use super::follow::model_follow::{log, mesh_of, scripted};
use super::*;

/// Batches a stream.
const N: u64 = 12;

/// Batch `seq` of log `l`, an event of `size` bytes.
fn batch(l: usize, seq: u64, size: usize) -> Batch {
    let b = Batch::encode(&log(l), seq, &[(seq, &vec![7u8; size][..])]);
    Batch::parse(b.unwrap()).unwrap()
}

fn stored(node: &Node, l: usize) -> u64 {
    node.local.store.frontier(&log(l)).contiguous
}

/// Node 0 with `streams` streams of `N` batches of `size` bytes, and node 1 empty; then a list
/// of node 1 and `others` alone, one copy a stream, which both go by.
async fn moving(
    dir: &std::path::Path,
    streams: usize,
    size: usize,
    rate: u64,
    others: &[PeerConfig],
) -> (Arc<Node>, Arc<Node>) {
    moving_of(dir, streams, size, others, |c| {
        c.repair_bytes_per_sec = rate
    })
    .await
}

/// `moving`, where node 0's config is as `f` leaves it.
async fn moving_of(
    dir: &std::path::Path,
    streams: usize,
    size: usize,
    others: &[PeerConfig],
    f: impl FnOnce(&mut NodeConfig),
) -> (Arc<Node>, Arc<Node>) {
    let (node, mut up) = mesh_of(dir, &[vec![]], f).await;
    for l in 0..streams {
        for seq in 0..N {
            let b = batch(l, seq, size);
            assert_eq!(node.local.take(&[b]).await.unwrap(), [Ok(true)]);
        }
    }
    let to = up.pop().unwrap();
    moves_to(&node, &to, others).await;
    (node, to)
}

/// The list of node 1, `to`, and `others` alone, one copy a stream, which it and `node` go by.
async fn moves_to(node: &Node, to: &Node, others: &[PeerConfig]) {
    let mut nodes = vec![
        node.members()
            .nodes
            .iter()
            .find(|n| n.id == 1)
            .unwrap()
            .clone(),
    ];
    nodes.extend(others.iter().map(member));
    let rules = Rules {
        target_copies: 1,
        ..node.members().rules.clone()
    };
    for n in [to, node] {
        assert!(n.adopt_list(1, nodes.clone(), rules.clone()).await.unwrap());
    }
}

fn member(p: &PeerConfig) -> Member {
    Member {
        id: p.id,
        domain: p.domain.clone(),
        addr: p.addr.to_string(),
        group: None,
    }
}

/// Why: streams were handed off one after another, so a peer that took requests and answered
/// none held up those of every other for its timeout, one timeout a stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_that_swallows_requests_holds_up_its_own_streams_alone() {
    let d = tempfile::tempdir().unwrap();
    let (tx, _asked) = tokio::sync::mpsc::channel(1024);
    let hangs = scripted(2, tx).await;
    let (node, to) = moving(d.path(), 6, 10, 0, &[hangs]).await;
    let stuck: Vec<usize> = (0..6).filter(|&l| !to.holds(&log(l).stream)).collect();
    assert!((1..6).contains(&stuck.len()), "{stuck:?}");
    let pass = {
        let node = node.clone();
        tokio::spawn(async move { node.hand_off().await })
    };
    let t = crate::clock::now();
    // (each is counted as it is given up: at the pass's end, an operator saw a move that stood still)
    while node.released.load(Ordering::Relaxed) < 6 - stuck.len() as u64 {
        assert!(
            crate::clock::elapsed(t) < Duration::from_secs(20),
            "held up"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!pass.is_finished(), "counted once the pass was over");
    assert!((0..6).all(|l| stuck.contains(&l) || stored(&node, l) == 0));
    assert!(stuck.iter().all(|&l| stored(&node, l) == N), "given up");
    assert!((0..6).all(|l| stored(&to, l) == N * !stuck.contains(&l) as u64));
    pass.abort();
    to.shutdown().await;
}

/// Why (rules `budgeted`, `returns`): no repair runs while a pass hands off, so a pass ends, and
/// the next goes on where it stopped: with those after the last it began, and for a stream it
/// began, with the batches not yet taken. A pass of no time at all begins `HAND_OFFS` streams and
/// hands a batch of each; all of them move, and each batch crosses once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_that_is_over_goes_on_in_the_next_and_every_stream_has_its_turn() {
    let d = tempfile::tempdir().unwrap();
    let streams = HAND_OFFS + 4;
    let (node, to) = moving(d.path(), streams, 10, 0, &[]).await;
    let held = |n: &Node| (0..streams).map(|l| stored(n, l)).collect::<Vec<_>>();
    for (pass, least) in [(1, 0), (2, 1)] {
        let (gave, errors) = node.hand_off_for(Duration::ZERO).await;
        assert_eq!((gave, errors), (0, vec![]));
        let took = held(&to);
        assert_eq!(
            took.iter().sum::<u64>(),
            pass * HAND_OFFS as u64,
            "{took:?}"
        );
        assert!(took.iter().all(|&n| n >= least), "{took:?}");
        assert_eq!(node.waits(), Ids::from([0]), "it waits for itself");
    }
    let mut passes = 2;
    while held(&node).iter().any(|&n| n > 0) {
        assert!(passes < 40, "{:?}", held(&node));
        passes += 1;
        let (_, errors) = node.hand_off_for(Duration::ZERO).await;
        assert_eq!(errors, Vec::<String>::new());
        // (rules `under_list`, `as_found`: given up only once its new node holds it whole)
        let (here, there) = (held(&node), held(&to));
        assert!((0..streams).all(|l| here[l].max(there[l]) == N));
    }
    assert_eq!(held(&to), vec![N; streams]);
    let all = (0..streams).flat_map(|l| (0..N).map(move |s| batch(l, s, 10).bytes.len() as u64));
    let once: u64 = all.sum();
    assert_eq!(node.handed.load(Ordering::Relaxed), once);
    to.shutdown().await;
}

/// Why: the budget an operator gives a move bounds both ways a batch gets to a new node, handed
/// over and fetched by its repair: either left out would take what clients were to keep.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_and_a_repair_take_no_more_than_the_budget() {
    let (size, rate) = (64 << 10, 2 << 20);
    let least = |bytes: usize| Duration::from_secs_f64(bytes as f64 / rate as f64);
    let d = tempfile::tempdir().unwrap();
    let (node, to) = moving(d.path(), 4, size, rate as u64, &[]).await;
    let t = crate::clock::now();
    assert_eq!(node.hand_off().await, (4, vec![]));
    let took = crate::clock::elapsed(t);
    assert!(took >= least((4 * N as usize - 1) * size), "{took:?}");
    to.shutdown().await;
    // (a page of a log at a time: the last is paid for after it)
    let d = tempfile::tempdir().unwrap();
    let held = [vec![0; 4]];
    let (node, up) = mesh_of(d.path(), &held, |c| c.repair_bytes_per_sec = rate as u64).await;
    for l in 0..4 {
        for seq in 0..N {
            let b = batch(l, seq, size);
            assert_eq!(up[0].local.take(&[b]).await.unwrap(), [Ok(true)]);
        }
    }
    let t = crate::clock::now();
    let (fetched, errors, _) = node.follow_peers(&node.members()).await;
    assert_eq!((fetched, errors), (4 * N, vec![]));
    let took = crate::clock::elapsed(t);
    assert!(took >= least(3 * N as usize * size), "{took:?}");
    up[0].shutdown().await;
}

/// Why: a pass cut short by a peer that hangs left the streams it did not get to, and said that it
/// waits for itself too: the node of that peer was then never replaced (`settles`), and the move
/// never ended. A pass gives such a peer one timeout, says it waits for that one alone, and gives
/// every other stream up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_waits_once_for_a_peer_that_hangs_and_for_no_one_else() {
    let d = tempfile::tempdir().unwrap();
    let (tx, mut asked) = tokio::sync::mpsc::channel(1024);
    let hangs = scripted(2, tx).await;
    let streams = 6 * HAND_OFFS;
    let (node, to) = moving_of(d.path(), streams, 10, &[hangs], |c| c.rpc_timeout_ms = 1500).await;
    let stuck = (0..streams).filter(|&l| !to.holds(&log(l).stream)).count();
    assert!(stuck > HAND_OFFS, "{stuck}");
    let t = crate::clock::now();
    let (gave, errors) = node.hand_off().await;
    let took = crate::clock::elapsed(t);
    assert_eq!(gave as usize, streams - stuck, "{errors:?}");
    assert_eq!(node.hand_off_waits.lock().clone(), Ids::from([2]));
    assert!(took < Duration::from_millis(3 * 1500), "{took:?}");
    // (and it was asked of no more streams than are handed off at once)
    let mut n = 0;
    while asked.try_recv().is_ok() {
        n += 1;
    }
    assert!((1..=HAND_OFFS).contains(&n), "{n}");
    // (a pass with no time left has nothing else to wait for either)
    node.hand_off_for(Duration::ZERO).await;
    assert_eq!(node.hand_off_waits.lock().clone(), Ids::from([2]));
    to.shutdown().await;
}

/// Why: the batches on the way are in memory, of up to a megabyte each: however many streams
/// move, a node holds `HAND_OFF_AT_ONCE` of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_more_batches_are_on_the_way_than_the_bound_of_all_the_streams() {
    let d = tempfile::tempdir().unwrap();
    let (tx, mut sent) = tokio::sync::mpsc::channel(1024);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = l.local_addr().unwrap();
    // (a peer that lacks every batch, and answers for none it is given)
    tokio::spawn(async move {
        while let Ok((mut s, _)) = l.accept().await {
            let mut buf = bytes::BytesMut::new();
            while let Ok(Some(f)) = crate::rpc::read_frame(&mut s, &mut buf).await {
                let (kind, body) = match f.kind {
                    Kind::Hello => (Kind::Ack, PEER_PROTOCOL.to_le_bytes().to_vec()),
                    Kind::Control => {
                        let Ok(Control::Lacks { batches, .. }) = serde_json::from_slice(&f.body)
                        else {
                            continue;
                        };
                        let seqs = batches.iter().map(|b| b.0).collect();
                        let r = ControlResp::Lacks { seqs };
                        (Kind::ControlResp, serde_json::to_vec(&r).unwrap())
                    }
                    _ => {
                        let _ = tx.send(()).await;
                        continue;
                    }
                };
                let mut out = bytes::BytesMut::new();
                Frame::new(kind, f.req_id, body.into()).encode_into(&mut out);
                tokio::io::AsyncWriteExt::write_all(&mut s, &out)
                    .await
                    .unwrap();
            }
        }
    });
    assert!(HAND_OFFS * N as usize > HAND_OFF_AT_ONCE);
    let streams = HAND_OFFS + 1;
    let (node, to) = moving_of(d.path(), streams, 10, &[], |_| ()).await;
    let peer = PeerConfig {
        id: 2,
        domain: "d2".into(),
        addr: format!("tcp://{at}").parse().unwrap(),
        group: None,
    };
    let rules = node.members().rules.clone();
    assert!(
        node.adopt_list(2, vec![member(&peer)], rules)
            .await
            .unwrap()
    );
    let pass = {
        let node = node.clone();
        tokio::spawn(async move { node.hand_off().await })
    };
    for i in 0..HAND_OFF_AT_ONCE {
        let one = tokio::time::timeout(Duration::from_secs(20), sent.recv());
        assert!(one.await.is_ok(), "{i} on the way");
    }
    let more = tokio::time::timeout(Duration::from_millis(200), sent.recv());
    assert!(more.await.is_err(), "more on the way than the bound");
    pass.abort();
    to.shutdown().await;
}

/// Why: a log another follow was fetching is fetched later, and that went on with no wait for the
/// budget: logs left for later all came at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn logs_left_for_later_are_fetched_within_the_budget_too() {
    let (size, rate) = (64 << 10, 2 << 20);
    let d = tempfile::tempdir().unwrap();
    let held = [vec![0; 4]];
    let (node, up) = mesh_of(d.path(), &held, |c| c.repair_bytes_per_sec = rate as u64).await;
    for l in 0..4 {
        for seq in 0..N {
            let took = up[0].local.take(&[batch(l, seq, size)]).await.unwrap();
            assert_eq!(took, [Ok(true)]);
        }
    }
    let other: Vec<_> = (node.fetching.iter())
        .map(|l| l.try_lock().unwrap())
        .collect();
    let pass = {
        let node = node.clone();
        tokio::spawn(async move { node.follow_peers(&node.members()).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(other);
    let t = crate::clock::now();
    assert_eq!(pass.await.unwrap().0, 4 * N);
    let took = crate::clock::elapsed(t);
    let least = Duration::from_secs_f64((3 * N as usize * size) as f64 / rate as f64);
    assert!(took >= least, "{took:?}");
    up[0].shutdown().await;
}

/// Batch `seq` of a log of stream `s0`, one of several.
fn of_writer(w: usize, seq: u64) -> Batch {
    let log = LogId {
        writer: format!("w{w}"),
        ..log(0)
    };
    Batch::parse(Batch::encode(&log, seq, &[(seq, &b"event"[..])]).unwrap()).unwrap()
}

/// Why: a pass asks of a stream's logs from the first, and has time for batches till its end alone:
/// one whose asking takes a pass (a million writers) would hand off one batch a pass. The next asks
/// first of the log the last had no time for, and of all the others before the stream is given up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_cut_short_goes_on_with_the_log_it_was_cut_at() {
    let d = tempfile::tempdir().unwrap();
    let (tx, mut asked) = tokio::sync::mpsc::channel(1024);
    let peer = scripted(2, tx).await;
    let (node, mut up) = mesh_of(d.path(), &[vec![]], |_| ()).await;
    let to = up.pop().unwrap();
    for (w, n) in [(0, 1), (1, 3), (2, 2)] {
        for seq in 0..n {
            let took = node.local.take(&[of_writer(w, seq)]).await.unwrap();
            assert_eq!(took, [Ok(true)]);
        }
    }
    moves_to(&node, &to, &[]).await;
    let stream = &log(0).stream;
    let cut = || node.cut.lock().get(stream).map(|l| l.writer.to_string());
    // (a pass of no time hands one batch: log 0's only one, and it is cut at log 1)
    for at in ["w1", "w1", "w1"] {
        assert_eq!(node.hand_off_for(Duration::ZERO).await.0, 0);
        assert_eq!(cut().as_deref(), Some(at));
    }
    // a new node that says it has all is asked of that log first, then of every other
    let rules = node.members().rules.clone();
    assert!(
        node.adopt_list(2, vec![member(&peer)], rules)
            .await
            .unwrap()
    );
    let says = tokio::spawn(async move {
        let mut of = vec![];
        while let Some((_, c, answer)) = asked.recv().await {
            let Control::Lacks { log, .. } = c else {
                continue;
            };
            of.push(log.writer.to_string());
            let _ = answer.send(ControlResp::Lacks { seqs: vec![] });
            if of.len() == 3 {
                break;
            }
        }
        of
    });
    assert_eq!(node.hand_off_for(Duration::ZERO).await.0, 1);
    assert_eq!(says.await.unwrap(), ["w1", "w2", "w0"]);
    assert_eq!(cut(), None);
    to.shutdown().await;
}

/// Why: `Control::Repair` told an operator nothing of streams a pass had no time for: a node that
/// still holds the only copy of some would look done with, and be switched off. And the batches the
/// budget has no time for are not read from the disk: it is there to spare the disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_the_budget_ends_reads_no_more_and_says_what_is_left() {
    let d = tempfile::tempdir().unwrap();
    let (node, to) = moving(d.path(), 1, 10, 1, &[]).await;
    let pass = HandOffs::new(&node.members(), Duration::from_secs(1));
    let gave = node.hand_off_stream(&log(0).stream, &pass).await;
    assert!(!gave.unwrap());
    assert_eq!(stored(&to, 0), 1);
    assert!(
        pass.read.load(Ordering::Relaxed) <= 2,
        "the first, and the one refused"
    );
    let d = tempfile::tempdir().unwrap();
    let (node, to) = moving(d.path(), 1, 10, 1, &[]).await;
    let c = node.control_cluster(Control::Repair, Ident::Client).await;
    let ControlResp::Repair { errors, .. } = c.unwrap() else {
        panic!("not a repair's answer");
    };
    assert_eq!(errors, ["1 streams are still to be handed off"]);
    to.shutdown().await;
}
