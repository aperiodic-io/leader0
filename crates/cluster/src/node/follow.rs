//! A repair pass's follows of its peers, several at once (the ParallelRepair model,
//! crates/models/src/parallel_repair.rs).

use super::*;
use futures::stream;

/// How many peers a pass follows at once: one that swallows requests holds up its own follow,
/// and an empty node takes no more than this many pages (4 MiB each) at a time.
const FOLLOWS: usize = 8;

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

    /// How long a follow may hold a log another waits for (rule `patience`): several pages' time
    /// where peers answer, and a part of what one that hangs is given.
    pub(super) fn patience(&self) -> Duration {
        Duration::from_millis(self.local.cfg.rpc_timeout_ms / 4)
    }

    /// Takes the first `most` logs of `todo` that no other follow is fetching, or has held for
    /// longer than `patience`; those that are held go to its end, and those this node has all of
    /// are done. Empty, with logs left in `todo`: the first of them may be taken after the wait
    /// it says.
    pub(super) fn claim(
        &self,
        todo: &mut VecDeque<(Frontier, u64)>,
        most: usize,
    ) -> (Claims<'_>, Duration) {
        let (at, patience) = (crate::clock::now(), self.patience());
        let of = &self.fetching;
        let (logs, mut wait) = (Vec::new(), patience);
        let mut page = Claims { of, at, logs };
        for _ in 0..todo.len() {
            if page.logs.len() == most {
                break;
            }
            let (t, from) = todo.pop_front().expect("counted");
            let from = from.max(self.local.store.frontier(&t.log).contiguous);
            if from >= t.high {
                continue; // (nothing to fetch, so none to wait for)
            }
            let mut held = of.held.lock();
            let since = held
                .get(&t.log)
                .map(|&since| at.saturating_duration_since(since));
            match since.filter(|&since| since < patience) {
                Some(since) => {
                    wait = wait.min(patience - since);
                    todo.push_back((t, from));
                }
                None => {
                    held.insert(t.log.clone(), at);
                    page.logs.push((t, from));
                }
            }
        }
        (page, wait)
    }
}

/// The logs the follows are fetching, each with since when.
#[derive(Default)]
pub(super) struct Fetching {
    held: parking_lot::Mutex<HashMap<LogId, Instant>>,
    let_go: tokio::sync::Notify,
}

impl Fetching {
    /// Resolves once a follow lets go of what it holds, from this call on.
    pub(super) fn let_go(&self) -> impl Future<Output = ()> + '_ {
        let mut let_go = Box::pin(self.let_go.notified());
        let_go.as_mut().enable();
        let_go
    }
}

/// The logs a follow fetches with one request, held for it (rule `wait`) until this is dropped,
/// whether the fetch succeeded or not (rule `release`).
pub(super) struct Claims<'a> {
    of: &'a Fetching,
    at: Instant,
    pub(super) logs: Vec<(Frontier, u64)>,
}

impl Drop for Claims<'_> {
    fn drop(&mut self) {
        if self.logs.is_empty() {
            return; // (it would wake the other follows that wait, and they this one)
        }
        let mut held = self.of.held.lock();
        for (t, _) in &self.logs {
            // (not one another follow took over since: rule `patience`)
            if held.get(&t.log) == Some(&self.at) {
                held.remove(&t.log);
            }
        }
        drop(held);
        self.of.let_go.notify_waiters();
    }
}

/// How many logs the next request for logs names, the last having named `asked` of the `most` it
/// might, and its answer got to `reached` of them: twice as many if it had room for them all, else
/// as many as it had room for. A follow holds the logs it asks for, and one that held more than an
/// answer brings would keep them from the others.
pub(super) fn next_most(most: usize, asked: usize, reached: usize) -> usize {
    match reached == asked {
        true => (2 * reached).min(FETCH_LOGS).max(most),
        false => reached,
    }
}

/// Several follows at once against scripted and real peers, as the ParallelRepair model's steps.
#[cfg(test)]
pub(super) mod model_follow {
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
    type Asked = (u32, Control, oneshot::Sender<ControlResp>);
    pub(in crate::node) async fn scripted(id: u32, tx: mpsc::Sender<Asked>) -> PeerConfig {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                let mut buf = BytesMut::new();
                while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                    let (kind, body) = if f.kind == Kind::Hello {
                        (Kind::Ack, PEER_PROTOCOL.to_le_bytes().to_vec())
                    } else {
                        let (to, answer) = oneshot::channel();
                        let c = serde_json::from_slice(&f.body).unwrap();
                        let _ = tx.send((id, c, to)).await;
                        let Ok(r) = answer.await else { return };
                        (Kind::ControlResp, r.encode().unwrap())
                    };
                    let mut out = BytesMut::new();
                    Frame::new(kind, f.req_id, body.into()).encode_into(&mut out);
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
            answer.send(ControlResp::Committed).unwrap();
        }
        // (each of the others is asked for its log, the ones past the bound for their list too:
        // answered with neither, their follows end)
        let mut ended = BTreeSet::new();
        while ended.len() < peers as usize - 1 {
            let (id, ask, answer) = next(&mut asked).await;
            if matches!(ask, Control::Inventory { .. }) {
                ended.insert(id);
            }
            answer.send(ControlResp::Committed).unwrap();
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

    pub(in crate::node) fn log(l: usize) -> LogId {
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
            let _ = answer.send(match ask {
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
                Control::FetchLogs { .. } => {
                    fetches += 1;
                    ControlResp::Committed
                }
                _ => ControlResp::Committed,
            });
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

    /// Another follow, which fetches log `l` till this is dropped.
    pub(in crate::node) fn other_fetches(node: &Node, l: usize) -> Claims<'_> {
        let t = Frontier {
            log: log(l),
            contiguous: 9,
            high: 9,
        };
        let (held, _) = node.claim(&mut VecDeque::from([(t, 0)]), 1);
        assert_eq!(held.logs.len(), 1);
        held
    }

    fn holds(node: &Node, l: usize) -> u64 {
        holds_of(node, &log(l))
    }

    fn holds_of(node: &Node, log: &LogId) -> u64 {
        node.local.store.frontier(log).contiguous
    }

    /// Peers 1 to `held.len()`, each with the batches `held` gives it of each log, and node 0
    /// with none of them.
    async fn mesh(dir: &std::path::Path, held: &[Vec<u64>]) -> (Arc<Node>, Vec<Arc<Node>>) {
        mesh_of(dir, held, |_| ()).await
    }

    /// `mesh`, where node 0's config is as `f` leaves it.
    pub(in crate::node) async fn mesh_of(
        dir: &std::path::Path,
        held: &[Vec<u64>],
        f: impl FnOnce(&mut NodeConfig),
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
        c.peers = peers;
        c.target_copies = held.len() as u8 + 1;
        f(&mut c);
        (Node::open(c).await.unwrap(), up)
    }

    /// Why (rules `wait`, `after`): a log another follow is fetching is not passed over, as that
    /// one's peer may fail: the position would be past batches this node lacks, and no later
    /// pass would ask for them. The page's other logs do not wait.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_log_another_follow_fetches_is_waited_for_after_the_page_s_others() {
        let d = tempfile::tempdir().unwrap();
        let (node, up) = mesh(d.path(), &[vec![3; 8]]).await;
        let held = other_fetches(&node, 0);
        let pass = {
            let node = node.clone();
            tokio::spawn(async move { node.follow_peers(&node.members()).await })
        };
        while (1..8).any(|l| holds(&node, l) < 3) {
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
        let (node, up) = mesh_of(d.path(), &[vec![3; 4]], |c| c.rpc_timeout_ms = 4_000).await;
        let _hangs = other_fetches(&node, 0);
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
        // (the inventory names them in its log's order: 0 first)
        let first = other_fetches(&node, 0);
        let second = other_fetches(&node, 1);
        let pass = {
            let node = node.clone();
            tokio::spawn(async move { node.follow_peers(&node.members()).await })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(holds(&node, 1), 0);
        drop(second);
        let t = crate::clock::now();
        while holds(&node, 1) < 3 {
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
        let mut most = 1;
        let fetch = node.fetch_missing(&peer, vec![gone], &mut most);
        let fetched = tokio::time::timeout(Duration::from_secs(20), fetch).await;
        assert_eq!(fetched.expect("asked for ever").unwrap(), 0);
        assert_eq!(node.fetch_requests.load(Ordering::Relaxed), 1);
        for n in up {
            n.shutdown().await;
        }
    }

    /// Why: a node replaced empty fetched one log a request, so a million streams of an event each
    /// took a million. Logs that fit an answer come together, twice as many a request as the
    /// last, and the next page of the peer's inventory goes on with as many: begun again from
    /// one, a page of 256 logs took nine.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn many_small_logs_come_in_few_requests() {
        let d = tempfile::tempdir().unwrap();
        let (node, up) = mesh(d.path(), &[vec![2; 300]]).await;
        let peer = node.members().peers[0].clone();
        let of = |l| Frontier {
            log: log(l),
            contiguous: 2,
            high: 2,
        };
        let (mut most, mut fetched) = (1, 0);
        for page in 0..3 {
            let page = (page * 100..(page + 1) * 100).map(of).collect();
            fetched += node.fetch_missing(&peer, page, &mut most).await.unwrap();
        }
        assert_eq!(fetched, 600);
        assert!((0..300).all(|l| holds(&node, l) == 2));
        // (1, 2, 4 ... 32 and the 37 left of the first page; one for 74, and what is left)
        let asked = node.fetch_requests.load(Ordering::Relaxed);
        assert!(asked <= 7 + 2 + 1, "{asked} requests");
        for n in up {
            n.shutdown().await;
        }
    }

    /// Why (Gate `repair_floor`): a page the log has no room for is refused once it came, and asked
    /// for again by every pass: a node whose log is nearly full of small segments must ask for
    /// less, or it repairs nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_whose_log_has_little_room_repairs_in_pages_it_takes() {
        let d = tempfile::tempdir().unwrap();
        let (node, up) = mesh(d.path(), &[vec![]]).await;
        for seq in 0..16 {
            let b = Batch::encode(&log(0), seq, &[(seq, &vec![seq as u8; 200_000][..])]);
            let took = up[0].local.take(&[Batch::parse(b.unwrap()).unwrap()]).await;
            assert_eq!(took.unwrap(), [Ok(true)]);
        }
        let stats = &node.local.wal.stats;
        let less = stats.room.load(Ordering::Relaxed) - 24;
        stats.room_less.store(less, Ordering::Relaxed);
        assert!(
            node.local.gate.repair(16 * 200_000).is_none(),
            "not all of it at once"
        );
        let (fetched, errors, _) = node.follow_peers(&node.members()).await;
        assert_eq!((fetched, errors), (16, vec![]));
        // (and with none it says that it may be the log's)
        stats.room_less.store(u64::MAX, Ordering::Relaxed);
        give(&up[0], 20, 1).await;
        let (_, errors, _) = node.follow_peers(&node.members()).await;
        assert!(errors[0].contains("the disk or the log"), "{errors:?}");
        up[0].shutdown().await;
    }

    /// Why: a follow with nothing to fetch, or whose last page just came, waits for no budget: the
    /// pass would end, and its place in the peer's log be kept, only once the bytes others took
    /// have had their time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_follow_with_nothing_left_to_fetch_waits_for_no_budget() {
        let d = tempfile::tempdir().unwrap();
        let (node, up) = mesh_of(d.path(), &[vec![1]], |c| c.repair_bytes_per_sec = 1).await;
        let all = node.members();
        let pass = tokio::time::timeout(Duration::from_secs(20), node.follow_peers(&all));
        assert_eq!(pass.await.expect("its last page waits").0, 1);
        let peer = all.peers[0].clone();
        let held = Frontier {
            log: log(0),
            contiguous: 1,
            high: 1,
        };
        let mut most = 1;
        let none = node.fetch_missing(&peer, vec![held], &mut most);
        let none = tokio::time::timeout(Duration::from_secs(20), none).await;
        assert_eq!(none.expect("it waits for nothing").unwrap(), 0);
        up[0].shutdown().await;
    }

    /// Why (rule `patience`): a peer that reads for as long as a follow may hold its logs has its
    /// answer still on the way when another follow takes the logs over and fetches them too.
    #[tokio::test]
    async fn a_node_reads_for_a_fetch_for_less_than_its_asker_may_hold_the_logs() {
        for ms in [100, 1_000, 30_000] {
            let d = tempfile::tempdir().unwrap();
            let (node, _) = mesh_of(d.path(), &[], |c| c.rpc_timeout_ms = ms).await;
            let long = node.local.fetch_for();
            assert!(
                long > Duration::ZERO && 2 * long <= node.patience(),
                "{long:?}"
            );
        }
    }

    proptest! {
        /// Why: a follow holds the logs it asks for, so one that asks for more than an answer
        /// brings keeps them from the others; and one that asks for few takes a request for each.
        /// From a peer whose answers have room for `room` logs, then for `later`: it is never
        /// asked for more than twice what it has room for, nor for none, but the once its
        /// answers shrink, and comes to ask for as many as there is room for in a request a doubling.
        #[test]
        fn a_follow_asks_for_as_many_logs_as_an_answer_has_room_for(
            room in 1usize..400, later in 1usize..400, few in 1usize..400,
        ) {
            let mut most = 1;
            for room in [room, later] {
                most = next_most(most, most, most.min(room));
                for _ in 0..10 {
                    prop_assert!((1..=FETCH_LOGS.min(2 * room)).contains(&most), "{most} of {room}");
                    most = next_most(most, most, most.min(room));
                }
                prop_assert!(2 * most > room.min(FETCH_LOGS), "{most} of {room}");
            }
            // (the last few logs of a page, all brought, make the next page's request no smaller)
            let few = few.min(most);
            prop_assert!(next_most(most, few, few) >= most);
        }
    }

    /// Why: a follow that finds every log held waits for one to be let go of, with an empty claim
    /// of its own to drop. That woke the others that waited, and each of them it: two waiting
    /// follows turned as fast as they could for as long as a third held a log.
    #[tokio::test]
    async fn a_claim_of_no_log_wakes_no_one() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(cfg(0, d.path())).await.unwrap();
        let held = other_fetches(&node, 0);
        let mut waits = Box::pin(node.fetching.let_go());
        let mut todo = VecDeque::from([(
            Frontier {
                log: log(0),
                contiguous: 1,
                high: 1,
            },
            0,
        )]);
        let (none, _) = node.claim(&mut todo, 1);
        assert!(none.logs.is_empty());
        drop(none);
        let woken = tokio::time::timeout(Duration::from_millis(50), &mut waits);
        assert!(woken.await.is_err());
        drop(held);
        let woken = tokio::time::timeout(Duration::from_secs(20), waits);
        assert!(woken.await.is_ok());
    }

    /// Why (rule `patience`): a follow that waits for a log a hung peer's holds may take it once
    /// that one held it for the patience, not a whole patience after it came to wait.
    #[tokio::test]
    async fn a_claim_waits_for_what_is_left_of_a_hold() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(cfg(0, d.path())).await.unwrap();
        let held = other_fetches(&node, 0);
        let half = node.patience() / 2;
        let since = crate::clock::now().checked_sub(half).unwrap();
        node.fetching.held.lock().insert(log(0), since);
        let t = Frontier {
            log: log(0),
            contiguous: 1,
            high: 1,
        };
        let (none, wait) = node.claim(&mut VecDeque::from([(t, 0)]), 1);
        assert!(none.logs.is_empty() && wait <= half, "{wait:?} of {half:?}");
        drop((none, held));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]
        /// Why (rule `reached`): an answer is cut where it is full. Whatever a peer holds of the
        /// logs its inventory named, in batches of any size, and however small its answers are,
        /// the node gets all of it: a log the answer did not get to is not taken for one the
        /// peer holds no more of.
        #[test]
        fn a_cut_answer_loses_no_log(
            sizes in proptest::collection::vec(proptest::collection::vec(1usize..3000, 0..4), 1..12),
            named in proptest::collection::vec(0u64..2, 12),
            max in 1u32..6000,
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build();
            rt.unwrap().block_on(async {
                let d = tempfile::tempdir().unwrap();
                let (node, up) = mesh(d.path(), &[vec![]]).await;
                for (l, sizes) in sizes.iter().enumerate() {
                    for (seq, size) in sizes.iter().enumerate() {
                        let b = Batch::encode(&log(l), seq as u64, &[(seq as u64, &vec![1; *size][..])]);
                        let took = up[0].local.take(&[Batch::parse(b.unwrap()).unwrap()]).await;
                        prop_assert_eq!(took.unwrap(), [Ok(true)]);
                    }
                }
                let peer = node.members().peers[0].clone();
                // (an inventory that names a batch the peer's retention took since, of some)
                let mut todo: Vec<(Frontier, u64)> = (sizes.iter().zip(&named).enumerate())
                    .map(|(l, (s, gone))| (s.len() as u64 + gone, log(l)))
                    .map(|(high, log)| (Frontier { log, contiguous: high, high }, 0))
                    .collect();
                let (mut fetched, mut pages) = (0, 0);
                while !todo.is_empty() {
                    let (n, reached, left) = node.fetch_page(&peer, &todo, max).await.unwrap();
                    prop_assert!((1..=todo.len()).contains(&reached));
                    prop_assert!(n > 0 || left.is_empty(), "an answer of nothing leaves nothing");
                    // (what is left keeps its order, and goes on from what came)
                    prop_assert!(left.iter().all(|(t, from)| *from >= holds_of(&node, &t.log)));
                    (fetched, pages, todo) = (fetched + n, pages + 1, left);
                }
                let all: usize = sizes.iter().map(|s| s.len()).sum();
                prop_assert_eq!(fetched, all as u64);
                for (l, sizes) in sizes.iter().enumerate() {
                    prop_assert_eq!(holds(&node, l), sizes.len() as u64);
                }
                // (each answer brings a batch, but the last)
                prop_assert!(pages <= all + 1);
                up[0].shutdown().await;
                Ok(())
            })?;
        }

        /// Why (rules `wait`, `patience`, `release`): which follow fetches a log is what keeps
        /// each batch from coming once a peer, and none from coming at all. Against a list of
        /// who holds what: a claim takes the first logs that are free, held too long, or let go
        /// of, and no more than it may; leaves those held and says till when; and lets go only
        /// of what is still its own.
        #[test]
        fn a_claim_takes_the_first_logs_no_other_follow_holds(
            steps in proptest::collection::vec((0usize..6, any::<bool>(), 1usize..5), 1..30),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build();
            rt.unwrap().block_on(async {
                let d = tempfile::tempdir().unwrap();
                let node = Node::open(cfg(0, d.path())).await.unwrap();
                // the claims alive, each with the logs it still holds; and a log of no batch lacked
                let mut alive: Vec<(Claims, BTreeSet<usize>)> = vec![];
                for (i, late, most) in steps {
                    if late && i < alive.len() {
                        // (held for longer than the patience: any other may take them)
                        let (claims, of) = &mut alive[i];
                        let old = claims.at.checked_sub(node.patience()).unwrap();
                        for &l in of.iter() {
                            node.fetching.held.lock().insert(log(l), old);
                        }
                        claims.at = old;
                    } else if i < alive.len() {
                        alive.swap_remove(i);
                    }
                    let held = |l: usize| alive.iter().any(|(c, of)| {
                        of.contains(&l) && crate::clock::elapsed(c.at) < node.patience()
                    });
                    let high = |l| (l != 3) as u64;
                    let all = (0..6).map(|l| (Frontier { log: log(l), contiguous: 1, high: high(l) }, 0));
                    let mut todo: VecDeque<_> = all.collect();
                    let free: Vec<usize> = (0..6).filter(|&l| l != 3 && !held(l)).take(most).collect();
                    let (claims, wait) = node.claim(&mut todo, most);
                    let logs = |of: &mut dyn Iterator<Item = &(Frontier, u64)>| {
                        of.map(|(t, _)| t.log.clone()).collect::<Vec<_>>()
                    };
                    let took = logs(&mut claims.logs.iter());
                    prop_assert_eq!(&took, &free.iter().map(|&l| log(l)).collect::<Vec<_>>());
                    // (every other log it lacks a batch of is still to fetch)
                    let mut rest: Vec<_> = took.into_iter().chain(logs(&mut todo.iter())).collect();
                    rest.sort_by(|a, b| a.stream.cmp(&b.stream));
                    rest.dedup();
                    let lacked = (0..6).filter(|&l| high(l) > 0).map(log).collect::<Vec<_>>();
                    prop_assert!(lacked.iter().all(|l| rest.contains(l)));
                    prop_assert!(wait <= node.patience() && !wait.is_zero());
                    for (_, of) in &mut alive {
                        of.retain(|l| !free.contains(l));
                    }
                    alive.push((claims, free.into_iter().collect()));
                    let now: BTreeSet<_> = alive.iter().flat_map(|(_, of)| of.iter().map(|&l| log(l).stream)).collect();
                    let said: BTreeSet<_> = node.fetching.held.lock().keys().map(|l| l.stream.clone()).collect();
                    prop_assert_eq!(said, now);
                }
                drop(alive);
                prop_assert!(node.fetching.held.lock().is_empty());
                Ok(())
            })?;
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(12))]
        /// Why: peers hold the same logs, and followed at once each would send all of them: an
        /// empty node of a group of 12 would take its data 11 times. Whatever each of three
        /// peers holds, and whether one of them is down, a pass brings every batch one that is
        /// up holds, asks for each log once for each length of it at most, and says of the one
        /// down that it waits for it.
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
                let asked = node.fetch_requests.load(Ordering::Relaxed);
                prop_assert!(asked <= lengths, "{} asks for {} lengths", asked, lengths);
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
