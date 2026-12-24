//! A repair pass's follows of its peers, several at once (the ParallelRepair model,
//! crates/models/src/parallel_repair.rs).

use super::*;
use futures::stream;
use std::hash::{DefaultHasher, Hash, Hasher};

/// How many peers a pass follows at once: one that swallows requests holds up its own follow,
/// and an empty node takes no more than this many pages (4 MiB each) at a time.
const FOLLOWS: usize = 8;

/// How many of `NodeOf::fetching`'s 64 locks a follow holds for one request: a quarter of a page's
/// logs. With all of them the peers were read in turn: a node of 2 GB in 100 KB batches was back
/// after 10 s, not 7.
pub(super) const AT_ONCE: usize = 16;

impl<T: Tenancy> NodeOf<T> {
    /// Follows every peer's log to its end under the list `m` names: a repair pass's follows,
    /// also `hand_off`'s before it settles a list (`Node::record_handed_off`). It ends when each
    /// has (rule `every`): what was fetched, the errors and the peers they are of.
    pub(super) async fn follow_peers(&self, m: &Members) -> (u64, Vec<String>, Ids) {
        let follows = m.peers.iter().cloned().map(|p| async move {
            self.resend_unconfirmed(&p).await;
            (p.cfg.id, self.repair_peer(&p).await)
        });
        let mut follows = stream::iter(follows).buffer_unordered(FOLLOWS);
        let (mut fetched, mut errors, mut waits) = (0, Vec::new(), Ids::new());
        while let Some((id, r)) = follows.next().await {
            match r {
                Ok(n) => fetched += n,
                Err(e) => {
                    waits.insert(id);
                    errors.push(format!("peer {id}: {e}"));
                }
            }
        }
        (fetched, errors, waits)
    }

    /// How long a follow waits for a log another holds (rule `patience`): several pages' time where
    /// peers answer, and a part of what one that hangs is given.
    pub(super) fn patience(&self) -> Duration {
        Duration::from_millis(self.local.cfg.rpc_timeout_ms / 4)
    }

    /// Which of `fetching` the follow that fetches `log` holds (rule `wait`). Two logs may share
    /// one: a follow waits only while it holds none, so none waits for a follow that waits for it.
    pub(super) fn fetching_at(&self, log: &LogId) -> usize {
        let mut h = DefaultHasher::new();
        log.hash(&mut h);
        h.finish() as usize % self.fetching.len()
    }
}

/// Several follows at once against scripted and real peers, as the ParallelRepair model's steps.
#[cfg(test)]
mod model_follow {
    use super::*;
    use crate::rpc::read_frame;
    use bytes::BytesMut;
    use proptest::prelude::*;
    use tokio::io::AsyncWriteExt;
    use tokio::sync::mpsc;

    fn cfg(id: u32, dir: &std::path::Path) -> NodeConfig {
        let mut c = leader0_node::test_util::single(id, &format!("d{id}"), dir.into(), "t".into());
        c.segment_size = 1 << 20;
        c.rpc_timeout_ms = 60_000;
        c
    }

    fn peer(id: u32, at: std::net::SocketAddr) -> PeerConfig {
        PeerConfig {
            id,
            domain: format!("d{id}"),
            addr: format!("tcp://{at}").parse().unwrap(),
            group: None,
        }
    }

    /// A peer that hands each request it is sent to the test, and answers what it is given.
    type Asked = (u32, Control, oneshot::Sender<(Kind, Bytes)>);

    /// `r` as a peer answers it.
    fn says(r: ControlResp) -> (Kind, Bytes) {
        (Kind::ControlResp, r.encode().unwrap().into())
    }
    async fn scripted(id: u32, tx: mpsc::Sender<Asked>) -> PeerConfig {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                let mut buf = BytesMut::new();
                while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                    let (kind, body) = if f.kind == Kind::Hello {
                        (Kind::Ack, PEER_PROTOCOL.to_le_bytes().to_vec().into())
                    } else {
                        let (to, answer) = oneshot::channel();
                        let c = serde_json::from_slice(&f.body).unwrap();
                        let _ = tx.send((id, c, to)).await;
                        let Ok(r) = answer.await else { return };
                        r
                    };
                    let mut out = BytesMut::new();
                    Frame::new(kind, f.req_id, body).encode_into(&mut out);
                    if s.write_all(&out).await.is_err() {
                        return;
                    }
                }
            }
        });
        peer(id, at)
    }

    async fn next(asked: &mut mpsc::Receiver<Asked>) -> Asked {
        let t = Duration::from_secs(20);
        (tokio::time::timeout(t, asked.recv()).await)
            .expect("no other peer asked")
            .unwrap()
    }

    /// Why: a pass followed its peers one after another, so one that swallowed requests held up
    /// every other's batches for its timeout, and three of them for three. The others are
    /// followed to their end while it hangs; and no more than `FOLLOWS` at once, or an empty
    /// node of a large cluster takes a page of each at a time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_that_swallows_requests_holds_up_its_own_follow_alone() {
        let d = tempfile::tempdir().unwrap();
        let (tx, mut asked) = mpsc::channel(64);
        let peers = FOLLOWS as u32 + 2;
        let mut c = cfg(0, d.path());
        for id in 1..=peers {
            c.peers.push(scripted(id, tx.clone()).await);
        }
        let node = Node::open(c).await.unwrap();
        let pass = {
            let node = node.clone();
            tokio::spawn(async move { node.follow_peers(&node.members()).await })
        };
        let mut first = BTreeMap::new();
        while first.len() < FOLLOWS {
            let (id, ask, answer) = next(&mut asked).await;
            assert!(matches!(ask, Control::Placement { .. }), "{ask:?}");
            first.insert(id, answer);
        }
        let more = tokio::time::timeout(Duration::from_millis(200), asked.recv()).await;
        assert!(more.is_err(), "a follow past the bound");
        let (stuck, hangs) = first.pop_first().unwrap();
        for answer in first.into_values() {
            answer.send(says(ControlResp::Committed)).unwrap();
        }
        // (each of the others is asked for its log, the ones past the bound for their list too:
        // answered with neither, their follows end)
        let mut ended = BTreeSet::new();
        while ended.len() < peers as usize - 1 {
            let (id, ask, answer) = next(&mut asked).await;
            if matches!(ask, Control::Inventory { .. }) {
                ended.insert(id);
            }
            answer.send(says(ControlResp::Committed)).unwrap();
        }
        assert!(!ended.contains(&stuck) && !pass.is_finished());
        drop(hangs);
        let (fetched, errors, waits) = pass.await.unwrap();
        assert_eq!((fetched, errors.len()), (0, peers as usize), "{errors:?}");
        assert_eq!(
            waits,
            (1..=peers).collect::<Ids>(),
            "each peer, and not this node"
        );
    }

    fn log(l: usize) -> LogId {
        LogId {
            stream: format!("s{l}"),
            writer: "w".into(),
            epoch: 1,
        }
    }

    /// Why: a repair goes on past a log its peer answers with an error, as the peer is up and
    /// its other logs read. After any other error of a fetch it is not known that it is: a
    /// follow that went on asked for every page of its log, each to fail in turn.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fetch_that_fails_with_no_error_of_the_peer_s_ends_the_follow() {
        let d = tempfile::tempdir().unwrap();
        let (tx, mut asked) = mpsc::channel(64);
        let mut c = cfg(0, d.path());
        c.peers.push(scripted(1, tx).await);
        let node = Node::open(c).await.unwrap();
        let pass = {
            let node = node.clone();
            tokio::spawn(async move { node.follow_peers(&node.members()).await })
        };
        let (mut pages, mut fetches) = (0, 0);
        while !pass.is_finished() {
            let t = Duration::from_millis(100);
            let Ok(Some((_, ask, answer))) = tokio::time::timeout(t, asked.recv()).await else {
                continue;
            };
            let _ = answer.send(says(match ask {
                Control::Inventory { from, .. } => {
                    pages += 1;
                    ControlResp::Inventory(Inventory {
                        incarnation: 1,
                        next: from + 1,
                        end: 5,
                        logs: vec![Frontier {
                            log: log(from as usize),
                            contiguous: 1,
                            high: 1,
                        }],
                    })
                }
                // (no answer to a fetch: this node's own error, as a broken connection's is)
                Control::FetchLog { .. } => {
                    fetches += 1;
                    ControlResp::Committed
                }
                _ => ControlResp::Committed,
            }));
        }
        let (fetched, errors, waits) = pass.await.unwrap();
        assert_eq!((fetched, errors.len()), (0, 1), "{errors:?}");
        assert_eq!((pages, fetches), (1, 1), "it went on: {errors:?}");
        assert_eq!((waits, node.local.store.peer(1)), (Ids::from([1]), None));
    }

    /// Batches `0..n` of log `l`, as replication gives them.
    async fn give(node: &Node, l: usize, n: u64) {
        let one = |seq| Batch::encode(&log(l), seq, &[(seq, &b"event"[..])]).unwrap();
        let batches: Vec<Batch> = (0..n).map(|s| Batch::parse(one(s)).unwrap()).collect();
        for held in node.local.take(&batches).await.unwrap() {
            assert_eq!(held, Ok(true));
        }
    }

    fn holds(node: &Node, l: usize) -> u64 {
        node.local.store.frontier(&log(l)).contiguous
    }

    /// Peers 1 to `held.len()`, each with the batches `held` gives it of each log, and node 0
    /// with none of them.
    async fn mesh(dir: &std::path::Path, held: &[Vec<u64>]) -> (Arc<Node>, Vec<Arc<Node>>) {
        mesh_waiting(dir, held, 60_000).await
    }

    /// `mesh`, where node 0 gives a peer `rpc_timeout_ms`.
    async fn mesh_waiting(
        dir: &std::path::Path,
        held: &[Vec<u64>],
        rpc_timeout_ms: u64,
    ) -> (Arc<Node>, Vec<Arc<Node>>) {
        let ls: Vec<_> = (held.iter())
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let at = |i: usize| ls[i].local_addr().unwrap();
        let peers: Vec<_> = (0..held.len()).map(|i| peer(i as u32 + 1, at(i))).collect();
        let none = std::net::SocketAddr::from(([127, 0, 0, 1], 1));
        let mut up = vec![];
        for (i, l) in ls.into_iter().enumerate() {
            let id = i as u32 + 1;
            let mut c = cfg(id, &dir.join(format!("n{id}")));
            c.listen_tcp = Some(l.local_addr().unwrap());
            c.peers = peers.iter().filter(|p| p.id != id).cloned().collect();
            c.peers.push(peer(0, none));
            c.target_copies = held.len() as u8 + 1;
            drop(l);
            let n = Node::open(c).await.unwrap();
            for (l, &n_batches) in held[i].iter().enumerate() {
                give(&n, l, n_batches).await;
            }
            n.spawn_listeners().await.unwrap();
            up.push(n);
        }
        let mut c = cfg(0, &dir.join("n0"));
        (c.peers, c.rpc_timeout_ms) = (peers, rpc_timeout_ms);
        c.target_copies = held.len() as u8 + 1;
        (Node::open(c).await.unwrap(), up)
    }

    /// How often node 0 asked its peers for `kind`, as its operator reads it.
    fn asks(node: &Node, kind: &str) -> u64 {
        counts(
            node,
            &format!("leader0_peer_requests_total{{kind=\"{kind}\"}}"),
        )
    }

    fn counts(node: &Node, series: &str) -> u64 {
        let line = format!("{series} ");
        let m = node.local.metrics();
        let n = m.lines().find_map(|l| l.strip_prefix(&line));
        n.unwrap_or("0").parse().unwrap()
    }

    /// Why: repair took a round trip a log, so a node replaced empty was as many of them behind
    /// as it has streams (500,000: 150 s over loopback). A page's logs come in one answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_empty_node_asks_for_a_page_s_logs_at_once() {
        let d = tempfile::tempdir().unwrap();
        let (node, up) = mesh(d.path(), &[vec![2; 200], vec![2; 200]]).await;
        let (fetched, errors, waits) = node.follow_peers(&node.members()).await;
        assert_eq!((fetched, waits), (400, Ids::new()), "{errors:?}");
        assert!((0..200).all(|l| holds(&node, l) == 2));
        let (one, many) = (asks(&node, "FetchLog"), asks(&node, "FetchLogs"));
        assert!(
            one == 0 && many <= 4,
            "{one} logs alone, {many} asks for several"
        );
        for n in up {
            n.shutdown().await;
        }
    }

    /// Why (rule `rest`): an answer is cut at its bytes. What it lacks is asked for again, a page's
    /// worth at a time and not a log at a time, or a node of large batches gains nothing. And only
    /// that: a log whose first batches retention took of the peer has a gap here until this node
    /// trims it too, and what came past the gap was asked for again each time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_a_cut_answer_lacks_is_asked_for_again_and_nothing_else() {
        for first in [0, 5] {
            a_cut_answer(first).await;
        }
    }

    async fn a_cut_answer(first: u64) {
        let d = tempfile::tempdir().unwrap();
        let (node, up) = mesh(d.path(), &[vec![]]).await;
        let event = vec![7u8; 512 << 10];
        for l in 0..24 {
            let b = Batch::encode(&log(l), first, &[(first, &event[..])]).unwrap();
            let took = up[0].local.take(&[Batch::parse(b).unwrap()]).await.unwrap();
            assert_eq!(took, [Ok(true)]);
        }
        let (fetched, errors, _) = node.follow_peers(&node.members()).await;
        assert_eq!(fetched, 24, "{errors:?}");
        assert!((0..24).all(|l| node.local.store.frontier(&log(l)).high == first + 1));
        // (12 MiB in answers of 4: three, or one more for a last log that did not fit)
        let (one, many) = (asks(&node, "FetchLog"), asks(&node, "FetchLogs"));
        assert!(one <= 1 && (3..=4).contains(&many), "{one}, {many}");
        assert_eq!(counts(&node, "leader0_repair_fetched_again_total"), 0);
        up[0].shutdown().await;
    }

    /// Why: in a rollout a node's peers are of the version before, which refuses the request: it
    /// asks them for each log, as before, and lacks nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_that_refuses_several_logs_is_asked_for_each() {
        let d = tempfile::tempdir().unwrap();
        let (tx, mut asked) = mpsc::channel(64);
        let mut c = cfg(0, d.path());
        c.peers.push(scripted(1, tx).await);
        let node = Node::open(c).await.unwrap();
        let peer = node.members().peers[0].clone();
        let named = |l| Frontier {
            log: log(l),
            contiguous: 1,
            high: 1,
        };
        let fetch = {
            let node = node.clone();
            tokio::spawn(
                async move { node.fetch_missing(&peer, (0..3).map(named).collect()).await },
            )
        };
        let mut alone = vec![];
        while !fetch.is_finished() {
            let t = Duration::from_millis(100);
            let Ok(Some((_, ask, answer))) = tokio::time::timeout(t, asked.recv()).await else {
                continue;
            };
            let _ = answer.send(match ask {
                Control::FetchLogs { .. } => (Kind::Error, "unknown variant `FetchLogs`".into()),
                Control::FetchLog { log, .. } => {
                    let b = Batch::encode(&log, 0, &[(0, &b"event"[..])]).unwrap();
                    alone.push(log);
                    let sent = [&(b.len() as u32).to_le_bytes()[..], &b].concat();
                    (Kind::TimedBatches, encode_timed_batches(&[7], &sent))
                }
                other => panic!("{other:?}"),
            });
        }
        assert_eq!(fetch.await.unwrap().unwrap(), 3);
        assert_eq!(alone, [log(0), log(1), log(2)]);
        // (what an operator sees of it, until the peers are upgraded)
        assert_eq!(counts(&node, "leader0_repair_fetch_fallbacks_total"), 1);
    }

    /// Why (rules `wait`, `after`): a log another follow is fetching is not passed over, as that
    /// one's peer may fail: the position would be past batches this node lacks, and no later
    /// pass would ask for them. The page's other logs do not wait.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_log_another_follow_fetches_is_waited_for_after_the_page_s_others() {
        let d = tempfile::tempdir().unwrap();
        let (node, up) = mesh(d.path(), &[vec![3; 8]]).await;
        let gate = |l| node.fetching_at(&log(l));
        let other = (1..8).find(|&l| gate(l) != gate(0)).unwrap();
        let held = node.fetching[node.fetching_at(&log(0))].try_lock().unwrap();
        let pass = {
            let node = node.clone();
            tokio::spawn(async move { node.follow_peers(&node.members()).await })
        };
        while holds(&node, other) < 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!pass.is_finished());
        assert_eq!((holds(&node, 0), node.local.store.peer(1)), (0, None));
        // (the other follow's peer failed: it let go, and fetched nothing)
        drop(held);
        let (fetched, errors, waits) = pass.await.unwrap();
        assert_eq!((fetched, waits), (8 * 3, Ids::new()), "{errors:?}");
        assert!((0..8).all(|l| holds(&node, l) == 3));
        assert!(node.local.store.peer(1).is_some_and(|(_, next)| next > 0));
        for n in up {
            n.shutdown().await;
        }
    }

    /// Why (rule `patience`): a follow whose peer hung in a fetch held the log for its whole
    /// timeout, and one after another such follow for theirs, while a peer that answers has it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_log_held_by_a_follow_that_hangs_is_fetched_from_the_peer_that_answers() {
        let d = tempfile::tempdir().unwrap();
        let (node, up) = mesh_waiting(d.path(), &[vec![3; 4]], 4_000).await;
        let _hangs = node.fetching[node.fetching_at(&log(0))].try_lock().unwrap();
        // (a part of what a peer that hangs is given, not more than it)
        assert!(node.patience() < Duration::from_millis(4_000));
        let all = node.members();
        let pass = tokio::time::timeout(Duration::from_secs(30), node.follow_peers(&all));
        let (fetched, errors, waits) = pass.await.expect("held up");
        assert_eq!((fetched, waits), (4 * 3, Ids::new()), "{errors:?}");
        for n in up {
            n.shutdown().await;
        }
    }

    /// Why: a follow that waits for several logs waited for them in turn, and one let go of stood
    /// behind one whose peer hung.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn of_the_logs_waited_for_the_first_let_go_of_goes_first() {
        let d = tempfile::tempdir().unwrap();
        let (node, up) = mesh(d.path(), &[vec![3; 8]]).await;
        let gate = |l| node.fetching_at(&log(l));
        // (the inventory names them in its log's order: 0 first)
        let other = (1..8).find(|&l| gate(l) != gate(0)).unwrap();
        let first = node.fetching[node.fetching_at(&log(0))].try_lock().unwrap();
        let second = node.fetching[node.fetching_at(&log(other))]
            .try_lock()
            .unwrap();
        let pass = {
            let node = node.clone();
            tokio::spawn(async move { node.follow_peers(&node.members()).await })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(holds(&node, other), 0);
        drop(second);
        let t = crate::clock::now();
        while holds(&node, other) < 3 {
            assert!(
                crate::clock::elapsed(t) < Duration::from_secs(10),
                "behind log 0"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(holds(&node, 0), 0);
        drop(first);
        assert_eq!(pass.await.unwrap().0, 8 * 3);
        for n in up {
            n.shutdown().await;
        }
    }

    /// Why (rule `release`): a log longer than a page is fetched a page a turn, by every follow
    /// whose peer holds it, and each page once: a follow that did not wait again for its next
    /// page would fetch it beside another.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn each_page_of_a_long_log_is_fetched_once_whoever_s_turn_it_is() {
        let d = tempfile::tempdir().unwrap();
        let (node, up) = mesh(d.path(), &[vec![], vec![], vec![]]).await;
        let event = vec![7u8; 256 << 10];
        let n = 48u64; // (12 MiB: 3 pages at least)
        for peer in &up {
            for seq in 0..n {
                let b = Batch::encode(&log(0), seq, &[(seq, &event[..])]).unwrap();
                let took = peer.local.take(&[Batch::parse(b).unwrap()]).await.unwrap();
                assert_eq!(took, [Ok(true)]);
            }
        }
        let (fetched, errors, waits) = node.follow_peers(&node.members()).await;
        assert_eq!((fetched, waits), (n, Ids::new()), "{errors:?}");
        assert_eq!(holds(&node, 0), n);
        let of = |p: &Arc<Peer>| p.fetched_bytes.load(Ordering::Relaxed);
        let bytes: u64 = node.members().peers.iter().map(of).sum();
        assert!(bytes < (n + 1) * (256 << 10), "a page came twice: {bytes}");
        let asked = node.fetch_requests.load(Ordering::Relaxed);
        assert!((3..=4).contains(&asked), "{asked} asks for 3 pages");
        for n in up {
            n.shutdown().await;
        }
    }

    /// Why: a peer's retention may take what its inventory named before it is asked for it. Its
    /// answer holds nothing, and the fetch ends: asked again, it would say the same for ever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fetch_of_what_the_peer_holds_no_more_ends() {
        let d = tempfile::tempdir().unwrap();
        let (node, up) = mesh(d.path(), &[vec![2]]).await;
        let gone = Frontier {
            log: log(1),
            contiguous: 5,
            high: 5,
        };
        let peer = node.members().peers[0].clone();
        let fetch = node.fetch_missing(&peer, vec![gone]);
        let fetched = tokio::time::timeout(Duration::from_secs(20), fetch).await;
        assert_eq!(fetched.expect("asked for ever").unwrap(), 0);
        assert_eq!(node.fetch_requests.load(Ordering::Relaxed), 1);
        for n in up {
            n.shutdown().await;
        }
    }

    /// Why (rule `release`): a follow that has all of a log is done with it. One that waited for
    /// the log again after its last page stood behind the follow it had just let go to.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_follow_that_has_all_of_a_log_does_not_wait_for_it_again() {
        let d = tempfile::tempdir().unwrap();
        let (node, up) = mesh(d.path(), &[vec![2]]).await;
        let held = node.fetching[node.fetching_at(&log(0))].try_lock().unwrap();
        // (another follow, queued for the log: it has it as soon as the first page is stored,
        // and keeps it)
        let other = node.clone();
        let other = tokio::spawn(async move {
            let _g = other.fetching[other.fetching_at(&log(0))].lock().await;
            std::future::pending::<()>().await
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let all = Frontier {
            log: log(0),
            contiguous: 2,
            high: 2,
        };
        let peer = node.members().peers[0].clone();
        let fetch = node.fetch_log(&peer, all, 0, Some(held));
        // (its patience is 15 s here: `mesh`'s rpc_timeout_ms is 60 s)
        let fetched = tokio::time::timeout(Duration::from_secs(10), fetch).await;
        assert_eq!(fetched.expect("waited for the log again").unwrap(), 2);
        other.abort();
        for n in up {
            n.shutdown().await;
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(12))]
        /// Why: peers hold the same logs, and followed at once each would send all of them: an
        /// empty node of a group of 12 would take its data 11 times. Whatever each of three
        /// peers holds, and whether one of them is down, a pass brings every batch one that is
        /// up holds, and none twice, in no more requests than the logs have lengths, and says of
        /// the one down that it waits for it.
        #[test]
        fn a_pass_brings_what_any_peer_up_holds_and_asks_for_each_log_once(
            held in proptest::collection::vec(proptest::collection::vec(0u64..4, 6), 3),
            down in proptest::option::of(0usize..3),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build();
            rt.unwrap().block_on(async {
                let d = tempfile::tempdir().unwrap();
                let (node, up) = mesh(d.path(), &held).await;
                if let Some(i) = down {
                    up[i].shutdown().await;
                }
                let (fetched, errors, waits) = node.follow_peers(&node.members()).await;
                let silent: Ids = down.map(|i| i as u32 + 1).into_iter().collect();
                prop_assert_eq!(waits, silent, "{:?}", errors);
                let (mut all, mut lengths) = (0, 0);
                for l in 0..6 {
                    let up = held.iter().enumerate().filter(|(i, _)| Some(*i) != down);
                    let of: BTreeSet<u64> = up.map(|(_, h)| h[l]).filter(|&n| n > 0).collect();
                    prop_assert_eq!(holds(&node, l), of.last().copied().unwrap_or(0));
                    all += holds(&node, l);
                    lengths += of.len() as u64;
                }
                prop_assert_eq!(fetched, all);
                let asked = asks(&node, "FetchLog") + asks(&node, "FetchLogs");
                prop_assert!(asked <= lengths, "{} asks for {} lengths", asked, lengths);
                prop_assert_eq!(counts(&node, "leader0_repair_fetched_again_total"), 0);
                for (i, n) in up.iter().enumerate() {
                    if Some(i) != down {
                        n.shutdown().await;
                    }
                }
                Ok(())
            })?;
        }
    }
}
