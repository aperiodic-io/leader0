//! The peer pool: each peer's link, dialled as this node and kept while it holds.

use super::*;
// (tokio's clock: a paused or simulated runtime's, tests/sim.rs; the kernel's otherwise)
use std::future::Future;
use std::pin::Pin;
use std::task::{Context as Cx, Poll, ready};
use tokio::time::Instant;

pub(super) struct Peer {
    pub(super) cfg: PeerConfig,
    pub(super) addr: Addr,
    pub(super) link: parking_lot::Mutex<Option<Arc<RpcClient>>>,
    pub(super) connecting: tokio::sync::Mutex<()>,
    /// When a request last took the link, and whether it was then closed for being idle.
    pub(super) used: parking_lot::Mutex<Option<Instant>>,
    pub(super) idle: std::sync::atomic::AtomicBool,
    pub(super) down_until: parking_lot::Mutex<Option<Instant>>,
    /// Replicates to it, from sending to its durable reply.
    pub(super) replicate: Histogram,
    /// What repair fetched from it.
    pub(super) fetched_bytes: AtomicU64,
    /// Replicates waiting for its next `ReplicateTimed` frame, and how many senders have a frame
    /// out (`replicate_to`, at most `replicate_frames_in_flight`).
    pub(super) waiting: parking_lot::Mutex<(Vec<Waiting>, usize)>,
    /// The peer protocol its last hello answer said (`dial`; 0: none yet): from 11, an owner's
    /// `Control::Own` with its batch goes as `Kind::Owner` (`OWNER_PROTOCOL`).
    pub(super) speaks: std::sync::atomic::AtomicU32,
}

/// A replicate waiting for its frame: its batch, when it was accepted, and where its ack goes.
pub(super) type Waiting = (Bytes, u64, oneshot::Sender<Result<Ack>>);

impl<T: Tenancy> NodeOf<T> {
    /// One batch's replicate to `p`, and its ack: in the next `ReplicateTimed` frame to it, with
    /// every replicate waiting when that frame goes (crates/models/src/replicate_many.rs).
    pub(super) async fn replicate_to(
        self: &Arc<Self>,
        p: &Arc<Peer>,
        batch: &Bytes,
        accept: u64,
    ) -> Result<Ack> {
        let (tx, rx) = oneshot::channel();
        let held = self.local.wal.is_held();
        let (start, idle) = {
            let mut g = p.waiting.lock();
            g.0.push((batch.clone(), accept, tx));
            // (a sender more while the window has room: it takes what waits at once. While an
            // `AppendMany` frame is being polled under `wal.held`, none sends inline: a spawned
            // sender runs after the poll, so the frame's batches go as one `ReplicateTimed`
            // frame per peer, the ReplicateMany model's frames of whatever waits,
            // crates/models/src/replicate_many.rs)
            let room = g.1 < self.local.cfg.replicate_frames_in_flight.max(1);
            let idle = !held && g.1 == 0;
            g.1 += room as usize;
            (room, idle)
        };
        // with a frame out, a sender spawned: by the time it runs, what came meanwhile goes
        // in its frame (sent from each caller, one batch a frame held a slot of the window a
        // round trip, and 20,000 in flight acked 26-33% fewer records/s, an earlier change's review)
        if start && !idle {
            let (node, p) = (self.clone(), p.clone());
            tokio::spawn(async move { node.send_waiting(&p).await });
        } else if start {
            // nothing out: this caller is the sender, and its frame goes from here, now. A
            // spawned sender's would wait for every task the runtime queued before it, on one
            // thread the appends read meanwhile (+0.4 ms an ack). What waits after it
            // goes on from a task, as does the frame if this caller is dropped (`Inline`)
            let (node, q) = (self.clone(), p.clone());
            let frame = async move { node.send_frame(&q, &mut Vec::new()).await };
            let frame = Inline(Some(Box::pin(frame)), self.clone(), p.clone());
            frame.await;
            if !done(p) {
                let (node, p) = (self.clone(), p.clone());
                tokio::spawn(async move { node.send_waiting(&p).await });
            }
        }
        rx.await.context("the frame to the peer was dropped")?
    }

    /// Sends `p` what waits for it, a frame at a time, until nothing does: one of up to
    /// `replicate_frames_in_flight` senders, each with a frame out (the model's `window`).
    async fn send_waiting(&self, p: &Peer) {
        // (this sender's scratch vector: a frame's waiters, frame after frame)
        let mut group: Vec<Waiting> = Vec::new();
        while !done(p) {
            self.send_frame(p, &mut group).await;
        }
    }

    /// Sends `p` a frame of what waits for it, and each replicate of it its ack; nothing if
    /// another sender took it all first.
    async fn send_frame(&self, p: &Peer, group: &mut Vec<Waiting>) {
        {
            let mut g = p.waiting.lock();
            if g.0.is_empty() {
                return;
            }
            take_frame(
                &mut g.0,
                group,
                |(b, ..)| b.len() + 8,
                MAX_FRAME_BYTES - 1024,
                MAX_PARTS_PER_FRAME,
            );
        }
        // (with each batch's accept time, which the peer logs it with: the Replicate model's
        // frame)
        let parts = group.iter().map(|(b, t, _)| (b, *t));
        let body = encode_replicate_timed(self.local.cfg.id, parts);
        let answer = self.peer_call(p, Kind::ReplicateTimed, body).await;
        // ack i is batch i's, and an answer that is not one ack each fails them all (the
        // model's `ack_per_batch`): each is then retried alone by its client
        match answer.and_then(|f| decode_acks(f.body, group.len())) {
            Ok(acks) => {
                for ((.., tx), a) in group.drain(..).zip(acks) {
                    let _ = tx.send(Ok(a));
                }
            }
            Err(e) => {
                for (.., tx) in group.drain(..) {
                    let _ = tx.send(Err(anyhow!("{e:#}")));
                }
            }
        }
    }
}

/// Whether nothing waits for `p`: a sender that finds so gives its slot of the window back.
fn done(p: &Peer) -> bool {
    let mut g = p.waiting.lock();
    let empty = g.0.is_empty();
    g.1 -= empty as usize;
    empty
}

/// A frame its caller sends (`replicate_to`), with its slot of the window. Dropped before the
/// frame is answered (its caller's request given up), the frame goes on in a task, and then
/// what waits (`send_waiting`): the other replicates in it are answered, and the slot is never
/// lost with replicates waiting for it (the model's `hand_on_frame`). With no runtime to run
/// it, the frame is dropped, failing its replicates, and the slot given back.
struct Inline<T: Tenancy>(Option<BoxFuture<'static, ()>>, Arc<NodeOf<T>>, Arc<Peer>);

impl<T: Tenancy> Future for Inline<T> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Cx<'_>) -> Poll<()> {
        let f = self.0.as_mut().expect("polled after it was answered");
        ready!(f.as_mut().poll(cx));
        self.0 = None;
        Poll::Ready(())
    }
}

impl<T: Tenancy> Drop for Inline<T> {
    fn drop(&mut self) {
        let Some(frame) = self.0.take() else { return };
        let (node, p) = (self.1.clone(), self.2.clone());
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => drop(rt.spawn(async move {
                frame.await;
                node.send_waiting(&p).await
            })),
            Err(_) => {
                drop(frame);
                p.waiting.lock().1 -= 1;
            }
        }
    }
}

/// Moves the front of `queue` into the empty `group`: as many as a frame of `max` bytes of
/// `u32 len | batch` holds, and `parts` at most, at least one, in order. Each keeps its buffer:
/// the queue's grown one stays the queue's, and a sender's scratch `group` is its own.
fn take_frame<T>(
    queue: &mut Vec<T>,
    group: &mut Vec<T>,
    len: impl Fn(&T) -> usize,
    max: usize,
    parts: usize,
) {
    let (mut n, mut bytes) = (1, 4 + len(&queue[0]));
    while n < queue.len().min(parts) && bytes + 4 + len(&queue[n]) <= max {
        bytes += 4 + len(&queue[n]);
        n += 1;
    }
    group.extend(queue.drain(..n));
}

impl<T: Tenancy> NodeOf<T> {
    /// Refuses a peer whose key the list does not have, where the node takes no such peer
    /// (`require_node_keys`): it is sent nothing (NodeKeys rule `asks`). A list with no keys, a
    /// new node's config's, says nothing of any: it asks them for theirs, and takes the newest.
    /// Limitation: a node started empty with a revoked one among its config's `peers` may take a
    /// list from it (docs/ARCHITECTURE.md says to take it out of them first)
    pub(super) fn has_key(&self, id: u32) -> Result<()> {
        let m = self.members();
        let known = m.keys.is_empty() || m.keys.contains_key(&id);
        anyhow::ensure!(
            known || !self.local.cfg.require_node_keys,
            "node {id} has no key in the list of nodes"
        );
        Ok(())
    }

    pub(super) async fn peer_client(&self, p: &Peer) -> Result<Arc<RpcClient>> {
        if let Err(e) = self.has_key(p.cfg.id) {
            *p.link.lock() = None;
            p.idle.store(false, Ordering::Relaxed);
            return Err(e);
        }
        *p.used.lock() = Some(crate::clock::tokio_now());
        if let Some(c) = p.link.lock().as_ref()
            && !c.is_closed()
        {
            return Ok(c.clone());
        }
        let _g = p.connecting.lock().await;
        if let Some(c) = p.link.lock().as_ref()
            && !c.is_closed()
        {
            return Ok(c.clone());
        }
        if let Some(t) = *p.down_until.lock()
            && crate::clock::tokio_now() < t
        {
            bail!("peer {} marked down", p.cfg.id);
        }
        match self.dial(p).await.map(Arc::new) {
            Ok(c) => {
                *p.link.lock() = Some(c.clone());
                p.idle.store(false, Ordering::Relaxed); // (the link says it now)
                *p.down_until.lock() = None;
                Ok(c)
            }
            Err(e) => {
                // (said where it happens: a caller that does not say its error left a peer
                // marked down with no word of why)
                tracing::debug!("peer {} unreachable, marked down: {e:#}", p.cfg.id);
                p.idle.store(false, Ordering::Relaxed);
                *p.down_until.lock() = Some(crate::clock::tokio_now() + Duration::from_millis(250));
                Err(e)
            }
        }
    }

    /// Closes each peer's link that no request has taken for `idle` and none holds (the PeerLink
    /// model, crates/models/src/peer_link.rs, rule `unheld`: a request takes its hold under the
    /// link's lock). A cluster's node talks to few of its peers for long, and each link is a
    /// socket and its tasks on both.
    pub(super) fn close_idle(&self, idle: Duration) {
        let now = crate::clock::tokio_now();
        for p in &self.members().peers {
            let mut link = p.link.lock();
            let unheld = link
                .as_ref()
                .is_some_and(|c| Arc::strong_count(c) == 1 && !c.is_closed());
            if unheld && p.used.lock().is_none_or(|t| now - t >= idle) {
                *link = None;
                p.idle.store(true, Ordering::Relaxed);
            }
        }
    }

    /// Whether the peer answers, for all this node knows: its link is open, or was when it was
    /// closed for being idle.
    pub(super) fn is_up(p: &Peer) -> bool {
        match p.link.lock().as_ref() {
            Some(c) => !c.is_closed(),
            None => p.idle.load(Ordering::Relaxed),
        }
    }

    /// `close_idle` for as long as the node is held, if `peer_idle_ms` says so.
    pub(super) fn spawn_close_idle(self: &Arc<Self>) {
        let idle = Duration::from_millis(self.local.cfg.peer_idle_ms);
        if idle.is_zero() {
            return;
        }
        let node = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(n) = async {
                tokio::time::sleep((idle / 4).max(Duration::from_millis(10))).await;
                node.upgrade()
            }
            .await
            {
                n.close_idle(idle);
            }
        });
    }

    /// A connection to the peer, as this node; refused if its hello answer says a peer protocol
    /// below this one's (`peer_protocol`).
    pub(super) async fn dial(&self, p: &Peer) -> Result<RpcClient> {
        self.has_key(p.cfg.id)?;
        let timeout = Duration::from_millis(self.local.cfg.rpc_timeout_ms);
        let c = crate::transport::connect(&p.addr, timeout).await?;
        let hello = Hello {
            token: self.local.peer_token().into(),
            node_id: Some(self.local.cfg.id),
            incarnation: Some(self.asker()),
            protocol: Some(PEER_PROTOCOL),
        };
        let key = self.local.cfg.node_key.as_deref();
        let key = key.map(crate::node_key::NodeKey::parse).transpose()?;
        let signed = Signed {
            signed: key.map(|k| k.sign(self.local.cfg.id, p.cfg.id)),
        };
        let hello = Bytes::from(serde_json::to_vec(&SignedHello { hello, signed })?);
        let speaks = c.call(Kind::Hello, hello, timeout).await?;
        let speaks = peer_protocol(&speaks.body).with_context(|| format!("peer {}", p.cfg.id))?;
        p.speaks.store(speaks, std::sync::atomic::Ordering::Relaxed);
        Ok(c)
    }

    /// The peer's answer as it sent it, its `Kind::Error` included (`forward`). Its deadline
    /// grows with the request's bytes, which must cross before the peer can answer, and not
    /// with the answer's: that size is not known before it comes (a read's `max_bytes` is a
    /// ceiling, most answers are far below it), and a frozen peer must be passed over within
    /// the client's own deadline, which counts only what it sends.
    pub(super) async fn peer_raw(&self, p: &Peer, kind: Kind, body: Bytes) -> Result<Frame> {
        self.peer_raw_within(p, kind, body, None).await
    }

    /// `peer_raw`, waiting `within` for the answer rather than `rpc_timeout_ms` (a command
    /// the control plane's leader answers once committed: `consensus::Wire::send`).
    pub(super) async fn peer_raw_within(
        &self,
        p: &Peer,
        kind: Kind,
        body: Bytes,
        within: Option<Duration>,
    ) -> Result<Frame> {
        let c = self.peer_client(p).await?;
        let base = within.unwrap_or(Duration::from_millis(self.local.cfg.rpc_timeout_ms));
        let t = crate::rpc::deadline(base, body.len());
        let heard = c.heard();
        let r = c.raw(kind, body, t).await;
        // closed, or nothing came over it for the whole timeout: it has stalled (a black hole,
        // a flow a middlebox lost: tests/sim.rs), and the kernel would keep it for minutes;
        // only if it is still the link (leader0-models `peer_link`, rules `same`, `guard`)
        if r.is_err() && (c.is_closed() || c.heard() == heard) {
            let mut g = p.link.lock();
            if g.as_ref().is_some_and(|x| Arc::ptr_eq(x, &c)) {
                *g = None;
            }
        }
        self.has_key(p.cfg.id)?; // (a list came meanwhile: NodeKeys rule `answers`)
        r
    }

    pub(super) async fn peer_call(&self, p: &Peer, kind: Kind, body: Bytes) -> Result<Frame> {
        RpcClient::answer(self.peer_raw(p, kind, body).await?)
    }

    pub(super) async fn peer_control(&self, p: &Peer, c: &Control) -> Result<Frame> {
        let counter = match c {
            Control::Placement { .. } => Some(&self.placement_requests),
            Control::Inventory { .. } => Some(&self.inventory_requests),
            Control::FetchLog { .. } => Some(&self.fetch_requests),
            _ => None,
        };
        if let Some(count) = counter {
            count.fetch_add(1, Ordering::Relaxed);
        }
        self.peer_call(p, Kind::Control, Bytes::from(serde_json::to_vec(c)?))
            .await
    }
}

/// `take_frame` against the frame cap and the queue's order (pocs an earlier change).
#[cfg(test)]
mod props_take_frame {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: a sender takes what waits for its peer a frame at a time. A frame past the cap
        /// is refused by the peer, failing every batch in it at each retry; a replicate taken
        /// out of order, or twice, or never, breaks the queue's promise to its waiter. Across
        /// arrivals and takes: every group is non-empty and within `max` bytes (a lone batch
        /// larger than it goes alone) and `parts` batches (a peer refuses more), holds as many
        /// as fit, leaves the rest queued in order, and the groups in turn are the arrivals in
        /// order, each once.
        #[test]
        fn frames_taken_from_a_queue_keep_its_order_and_the_cap_and_take_as_many_as_fit(
            steps in prop::collection::vec(
                (prop::collection::vec(0usize..300, 0..12), any::<bool>()),
                1..20,
            ),
            max in 1usize..1200,
            parts in 1usize..8,
        ) {
            let (mut queue, mut group, mut taken, mut next) = (vec![], vec![], vec![], 0usize);
            let size = |q: &[(usize, usize)]| q.iter().map(|x| 4 + x.1).sum::<usize>();
            for (arrivals, take) in steps {
                for len in arrivals {
                    queue.push((next, len));
                    next += 1;
                }
                if take && !queue.is_empty() {
                    let before = queue.clone();
                    take_frame(&mut queue, &mut group, |x: &(usize, usize)| x.1, max, parts);
                    prop_assert!(!group.is_empty() && group.len() <= parts);
                    prop_assert!(group.len() == 1 || size(&group) <= max, "{:?}", group);
                    if let Some(after) = before.get(group.len()).filter(|_| group.len() < parts) {
                        prop_assert!(size(&group) + 4 + after.1 > max, "room for {:?}", after);
                    }
                    prop_assert_eq!(&before[group.len()..], &queue[..]);
                    taken.append(&mut group);
                }
            }
            taken.append(&mut queue);
            prop_assert_eq!(taken.iter().map(|x| x.0).collect::<Vec<_>>(), (0..next).collect::<Vec<_>>());
        }
    }
}

#[cfg(test)]
#[cfg(feature = "enterprise")]
mod props {
    use super::*;
    use bytes::BytesMut;
    use std::sync::atomic::AtomicUsize;

    /// Why: a node's link to a peer carries every request to it. One the peer closed is
    /// dialled again by the next request, which then succeeds; one a request only timed out
    /// on while other answers came over it stays for the next (a dial is a handshake); one
    /// that brought nothing for a whole timeout has stalled and is dialled again (else the
    /// node is cut off from a peer it could reach: tests/sim.rs); and a peer that does not
    /// take the dial is left alone for a moment, each request told so at once instead of
    /// dialling again, and used again once it answers (a peer that answered nothing for
    /// minutes was dialled again at every pass after, and taken back at its first answer).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_s_link_is_dialled_again_once_closed_or_silent_for_a_timeout_and_a_failed_dial_waits()
     {
        use crate::rpc::read_frame;
        use tokio::io::AsyncWriteExt;
        // a peer that answers every request but "silent", and closes the link after "bye"
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let serve = |l: tokio::net::TcpListener, n: Arc<AtomicUsize>| {
            tokio::spawn(async move {
                loop {
                    let (mut s, _) = l.accept().await.unwrap();
                    n.fetch_add(1, Ordering::Relaxed);
                    tokio::spawn(async move {
                        let mut buf = BytesMut::new();
                        while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                            if &f.body[..] != b"silent" {
                                let mut out = BytesMut::new();
                                // (a hello is answered with the protocol: one below it is refused)
                                let body = match f.kind {
                                    Kind::Hello => PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                                    _ => Bytes::new(),
                                };
                                Frame::new(Kind::ControlResp, f.req_id, body).encode_into(&mut out);
                                s.write_all(&out).await.unwrap();
                            }
                            if &f.body[..] == b"bye" {
                                return;
                            }
                        }
                    });
                }
            })
        };
        let peer = serve(l, accepts.clone());
        let d = tempfile::tempdir().unwrap();
        let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}").parse().unwrap(),
            group: None,
        }];
        // (the timeout a silent link is dialled again after, and a dial's too: at 200 ms a
        // loaded runner's dial and hello over loopback ran past it, "connect to ... timed
        // out"; the test needs only a request that outlasts it, which "silent" does)
        (c.rpc_timeout_ms, c.segment_size) = (2_000, 1 << 20);
        let node = Node::open(c).await.unwrap();
        let p = node.members().peers[0].clone();
        let ask = |body: &'static [u8]| node.peer_raw(&p, Kind::Control, Bytes::from_static(body));
        let closed = || async {
            for _ in 0..500 {
                if p.link.lock().as_ref().is_some_and(|c| c.is_closed()) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("the peer's close is never seen");
        };
        ask(b"hi").await.unwrap();
        let (slow, ()) = tokio::join!(ask(b"silent"), async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            ask(b"hi").await.unwrap();
        });
        slow.unwrap_err();
        ask(b"hi").await.unwrap();
        let kept = "kept over a timeout while it answered";
        assert_eq!(accepts.load(Ordering::Relaxed), 1, "{kept}");
        ask(b"silent").await.unwrap_err();
        ask(b"hi").await.unwrap();
        let silent = "dialled again once silent for a timeout";
        assert_eq!(accepts.load(Ordering::Relaxed), 2, "{silent}");
        ask(b"bye").await.unwrap();
        closed().await;
        ask(b"hi").await.unwrap();
        assert_eq!(
            accepts.load(Ordering::Relaxed),
            3,
            "dialled again once closed"
        );
        // the peer goes: its dial fails, and the next request is not dialled
        ask(b"bye").await.unwrap();
        closed().await;
        peer.abort();
        let _ = peer.await;
        let e = ask(b"hi").await.unwrap_err();
        assert!(!format!("{e:#}").contains("marked down"), "{e:#}");
        let e = ask(b"hi").await.unwrap_err();
        assert!(format!("{e:#}").contains("marked down"), "{e:#}");
        // the peer back where it was: past the wait it is dialled, and used again
        let back = serve(
            tokio::net::TcpListener::bind(at).await.unwrap(),
            accepts.clone(),
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        ask(b"hi").await.unwrap();
        ask(b"hi").await.unwrap();
        assert_eq!(
            accepts.load(Ordering::Relaxed),
            4,
            "taken back at its first answer"
        );
        back.abort();
    }

    /// Why: a request that fails on a link the peer closed clears that link, so the next
    /// request dials again; but only if it is still the link: one another request dialled in
    /// its place meanwhile is live, and clearing it would drop that request's connection.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_closed_link_is_cleared_after_its_failed_request_unless_another_replaced_it() {
        use crate::rpc::read_frame;
        use tokio::io::AsyncWriteExt;
        // a peer that answers every request but "drop", where it closes the link unanswered
        // once `go` is notified
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        let go = Arc::new(tokio::sync::Notify::new());
        let g = go.clone();
        let peer = tokio::spawn(async move {
            loop {
                let (mut s, _) = l.accept().await.unwrap();
                let g = g.clone();
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                        if &f.body[..] == b"drop" {
                            g.notified().await;
                            return;
                        }
                        let mut out = BytesMut::new();
                        // (a hello is answered with the protocol: one below it is refused)
                        let body = match f.kind {
                            Kind::Hello => Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes()),
                            _ => Bytes::new(),
                        };
                        Frame::new(Kind::ControlResp, f.req_id, body).encode_into(&mut out);
                        s.write_all(&out).await.unwrap();
                    }
                });
            }
        });
        let d = tempfile::tempdir().unwrap();
        let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}").parse().unwrap(),
            group: None,
        }];
        (c.rpc_timeout_ms, c.segment_size) = (5_000, 1 << 20);
        let node = Node::open(c).await.unwrap();
        let p = node.members().peers[0].clone();
        let ask = |body: &'static [u8]| node.peer_raw(&p, Kind::Control, Bytes::from_static(body));
        let link = || p.link.lock().clone();
        // the request's own link closes under it: cleared
        ask(b"hi").await.unwrap();
        go.notify_one();
        ask(b"drop").await.unwrap_err();
        assert!(link().is_none(), "the closed link is cleared");
        // another link replaced it while the request waited: kept
        ask(b"hi").await.unwrap();
        let first = link().unwrap();
        let other = Arc::new(node.dial(&p).await.unwrap());
        let (r, ()) = tokio::join!(ask(b"drop"), async {
            *p.link.lock() = Some(other.clone());
            go.notify_one();
        });
        r.unwrap_err();
        assert!(first.is_closed());
        assert!(
            link().is_some_and(|x| Arc::ptr_eq(&x, &other)),
            "the new link is kept"
        );
        ask(b"hi").await.unwrap();
        // and so by a request passed on to the peer (`forward`), which keeps it too
        let first = link().unwrap();
        let other = Arc::new(node.dial(&p).await.unwrap());
        let pass = node.forward(
            "s",
            Kind::Control,
            Bytes::from_static(b"drop"),
            |_| false,
            false,
        );
        let (r, ()) = tokio::join!(pass, async {
            *p.link.lock() = Some(other.clone());
            go.notify_one();
        });
        let e = r.unwrap_err();
        assert!(
            format!("{e:#}").contains("node 1"),
            "sent to the peer: {e:#}"
        );
        assert!(first.is_closed());
        assert!(
            link().is_some_and(|x| Arc::ptr_eq(&x, &other)),
            "the new link is kept by forward"
        );
        ask(b"hi").await.unwrap();
        peer.abort();
    }
}

/// The origin's side of `Kind::ReplicateTimed` (crates/models/src/replicate_many.rs), against a
/// scripted peer over TCP: its reference is that replicate i is answered by ack i of its frame.
#[cfg(test)]
#[cfg(feature = "enterprise")]
mod model_replicate_many {
    use super::*;
    use crate::rpc::read_frame;
    use bytes::BytesMut;
    use proptest::prelude::*;
    use std::collections::HashMap;
    use tokio::io::AsyncWriteExt;

    /// How the scripted peer answers each `ReplicateTimed`.
    #[derive(Clone, Copy, Debug)]
    enum Fault {
        None,
        /// One ack fewer than the frame's batches.
        Short,
        /// It closes the link unanswered.
        Close,
    }

    /// The peer: it answers a hello with `protocol` (an empty body for 0), and a `ReplicateTimed`, each of the first `hold` once `gate` gives it a permit, by `fault`
    /// with each batch's scripted status. It records each frame's kind and batch count.
    async fn peer(
        protocol: u32,
        fault: Fault,
        script: Arc<HashMap<u64, AckStatus>>,
        hold: usize,
        gate: Arc<tokio::sync::Semaphore>,
        seen: Arc<parking_lot::Mutex<Vec<(Kind, usize)>>>,
    ) -> std::net::SocketAddr {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (s, _) = l.accept().await.unwrap();
                let (mut r, w) = s.into_split();
                // (each frame in a task of its own, as a node serves them: a held one holds no other)
                let w = Arc::new(tokio::sync::Mutex::new(w));
                let (script, gate, seen) = (script.clone(), gate.clone(), seen.clone());
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Ok(Some(f)) = read_frame(&mut r, &mut buf).await {
                        let (script, gate, seen, w) =
                            (script.clone(), gate.clone(), seen.clone(), w.clone());
                        tokio::spawn(async move {
                            let ack = |b: &Bytes, status| Ack {
                                status,
                                copies: 1,
                                nodes: vec![1],
                                crc: ack_crc(batch_ident(b)),
                            };
                            let body = match f.kind {
                                Kind::Hello if protocol == 0 => Bytes::new(),
                                Kind::Hello => Bytes::copy_from_slice(&protocol.to_le_bytes()),
                                Kind::ReplicateTimed => {
                                    let bs: Vec<Bytes> =
                                        (decode_replicate_timed(f.body).unwrap().1)
                                            .into_iter()
                                            .map(|(_, b)| b)
                                            .collect();
                                    let nth = {
                                        let mut g = seen.lock();
                                        g.push((f.kind, bs.len()));
                                        g.len()
                                    };
                                    if nth <= hold {
                                        gate.acquire().await.unwrap().forget();
                                    }
                                    let mut acks: Vec<Ack> = bs
                                        .iter()
                                        .map(|b| ack(b, script[&batch_ident(b)]))
                                        .collect();
                                    match fault {
                                        Fault::None => {}
                                        Fault::Short => _ = acks.pop(),
                                        Fault::Close => {
                                            let _ = w.lock().await.shutdown().await;
                                            return;
                                        }
                                    }
                                    encode_acks(&acks)
                                }
                                k => panic!("{k:?}"),
                            };
                            let mut out = BytesMut::new();
                            Frame::new(Kind::Ack, f.req_id, body).encode_into(&mut out);
                            let _ = w.lock().await.write_all(&out).await;
                        });
                    }
                });
            }
        });
        at
    }

    /// Why: a node sends a peer frames of replicates only once the peer's hello answer says
    /// a protocol it takes: a node of this release must say so, and the frame must reach a real
    /// node's serve arm and come back with its ack.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_of_this_release_says_its_protocol_to_a_peer_and_takes_its_frames() {
        let dir = tempfile::tempdir().unwrap();
        let socks: Vec<_> = (0..2)
            .map(|_| {
                let s = tokio::net::TcpSocket::new_v4().unwrap();
                s.set_reuseaddr(true).unwrap();
                s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
                s
            })
            .collect();
        let addrs: Vec<_> = socks.iter().map(|s| s.local_addr().unwrap()).collect();
        let mut nodes = vec![];
        for i in 0..2u32 {
            let mut c = leader0_node::test_util::single(
                i,
                ["a", "b"][i as usize],
                dir.path().join(format!("n{i}")),
                "tok".into(),
            );
            c.listen_tcp = Some(addrs[i as usize]);
            let j = 1 - i;
            c.peers = vec![PeerConfig {
                id: j,
                domain: ["a", "b"][j as usize].into(),
                addr: format!("tcp://{}", addrs[j as usize]).parse().unwrap(),
                group: None,
            }];
            c.rpc_timeout_ms = 5000;
            let node = Node::open(c).await.unwrap();
            node.spawn_listeners().await.unwrap();
            nodes.push(node);
        }
        drop(socks);
        let p = nodes[0].members().peers[0].clone();
        nodes[0].peer_client(&p).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
        let a = nodes[0].replicate_to(&p, &b, 0).await.unwrap();
        assert!(a.confirms(batch_ident(&b), 1), "{a:?}");
        let m = nodes[1].local.metrics();
        assert!(m.contains("leader0_replicate_frames_total 1\n"), "{m}");
    }

    /// Why: a peer whose hello says a peer protocol below this one's (none: a release before
    /// frames of replicates, which no release kept since is) closes the link on a frame of
    /// replicates. The link to it is refused at the hello, naming the protocol it said and the
    /// one this node speaks, before anything is sent on it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_whose_hello_says_an_older_protocol_is_refused_naming_it() {
        for old in 0..OLDEST_PEER_PROTOCOL {
            let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
            let at = peer(old, Fault::None, Arc::default(), 0, gate, Arc::clone(&seen)).await;
            let d = tempfile::tempdir().unwrap();
            let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
            c.peers = vec![PeerConfig {
                id: 1,
                domain: "b".into(),
                addr: format!("tcp://{at}").parse().unwrap(),
                group: None,
            }];
            let node = Node::open(c).await.unwrap();
            let p = node.members().peers[0].clone();
            let e = format!("{:#}", node.peer_client(&p).await.err().unwrap());
            assert!(
                e.contains(&format!("peer protocol {old}"))
                    && e.contains(&format!("speaks {PEER_PROTOCOL}")),
                "{e}"
            );
            assert!(seen.lock().is_empty(), "{old}: sent {:?}", seen.lock());
        }
    }

    /// Why: a peer answers a frame after its group commit, so with one frame out at a time every
    /// replicate that arrives meanwhile waits a commit, and under many appends in flight that
    /// is the peer link's whole rate (write caching 12% slower, ack p99 11 -> 14 ms). Up to
    /// `replicate_frames_in_flight` frames go unanswered; one more waits for an answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn up_to_replicate_frames_in_flight_frames_go_unanswered_and_no_more() {
        for k in [1usize, 2, 3] {
            let batches: Vec<Bytes> = (0..=k)
                .map(|i| {
                    let log = LogId {
                        stream: format!("s{i}"),
                        writer: "w".into(),
                        epoch: 1,
                    };
                    Batch::encode(&log, 0, &[(0, b"x")]).unwrap()
                })
                .collect();
            let script = batches
                .iter()
                .map(|b| (batch_ident(b), AckStatus::Ok))
                .collect();
            let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
            let at = peer(
                PEER_PROTOCOL,
                Fault::None,
                Arc::new(script),
                k + 1,
                gate.clone(),
                Arc::clone(&seen),
            )
            .await;
            let d = tempfile::tempdir().unwrap();
            let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
            c.peers = vec![PeerConfig {
                id: 1,
                domain: "b".into(),
                addr: format!("tcp://{at}").parse().unwrap(),
                group: None,
            }];
            (c.rpc_timeout_ms, c.replicate_frames_in_flight) = (10_000, k);
            let node = Node::open(c).await.unwrap();
            let p = node.members().peers[0].clone();
            node.peer_client(&p).await.unwrap();
            let frames = || seen.lock().len();
            let mut calls = vec![];
            // one replicate at a time, each in a frame of its own while the window has room
            for (i, b) in batches.iter().enumerate() {
                let (node, p, b) = (node.clone(), p.clone(), b.clone());
                calls.push(tokio::spawn(
                    async move { node.replicate_to(&p, &b, 0).await },
                ));
                if i < k {
                    let t = crate::clock::now();
                    while frames() < i + 1 {
                        assert!(
                            crate::clock::now() - t < Duration::from_secs(5),
                            "k {k}: frame {} not sent",
                            i + 1
                        );
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
            }
            // the window is full: the last waits for an answer
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!((frames(), p.waiting.lock().0.len()), (k, 1), "k {k}");
            gate.add_permits(k + 1);
            for call in calls {
                assert!(call.await.unwrap().unwrap().is_success(), "k {k}");
            }
            assert_eq!(frames(), k + 1, "k {k}");
        }
    }

    /// A node of one peer at `at`, `window` frames unanswered to it, with its link up, and
    /// its data directory.
    async fn node_of(
        at: std::net::SocketAddr,
        window: usize,
    ) -> (Arc<Node>, Arc<Peer>, tempfile::TempDir) {
        let d = tempfile::tempdir().unwrap();
        let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}").parse().unwrap(),
            group: None,
        }];
        (c.rpc_timeout_ms, c.replicate_frames_in_flight) = (10_000, window);
        let node = Node::open(c).await.unwrap();
        let p = node.members().peers[0].clone();
        node.peer_client(&p).await.unwrap();
        (node, p, d)
    }

    fn batch(i: usize) -> Bytes {
        let log = LogId {
            stream: format!("s{i}"),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, 0, &[(0, b"x")]).unwrap()
    }

    /// Why: a replicate that finds room in the window is taken into a frame and sent
    /// from its caller, not left waiting for a task spawned to send it. On one thread (the
    /// node's default runtime) a spawned sender ran once every task queued before it had,
    /// then the link's writer once every task queued meanwhile had too: two waits behind the
    /// appends being served where a replicate before `ReplicateMany` (bf77755) had one, and
    /// bench/compare under write caching acked 14% fewer records/s. Here tasks queued before
    /// the replicate look, when they run, whether it still waits to be taken into a frame.
    #[test]
    fn a_replicate_with_room_in_the_window_goes_from_its_caller_not_a_task_queued_behind() {
        const K: usize = 3;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let b = batch(0);
            let script = Arc::new(HashMap::from([(batch_ident(&b), AckStatus::Ok)]));
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let at = peer(PEER_PROTOCOL, Fault::None, script, 0, gate, Arc::default()).await;
            let (node, p, _d) = node_of(at, 4).await;
            let waited: Arc<parking_lot::Mutex<Vec<bool>>> = Arc::default();
            for _ in 0..K {
                let (waited, p) = (waited.clone(), p.clone());
                tokio::spawn(async move { waited.lock().push(!p.waiting.lock().0.is_empty()) });
            }
            let a = node.replicate_to(&p, &b, 0).await.unwrap();
            assert!(a.confirms(batch_ident(&b), 1), "{a:?}");
            assert_eq!(
                *waited.lock(),
                [false; K],
                "it waited behind the queued tasks"
            );
        });
    }

    /// Why (an earlier change's review): a replicate goes from its caller only while nothing is out to
    /// its peer. With a frame out, one that finds room in the window queues for a spawned
    /// sender, as before an earlier change's fix, and those that come meanwhile go in its frame: sent
    /// inline, each would hold a slot of the window for a round trip with one batch in it,
    /// and bench/compare at 20,000 in flight acked 26-33% fewer records/s than main.
    #[test]
    fn with_a_frame_out_the_replicates_that_come_go_together_not_each_from_its_caller() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let batches: Vec<Bytes> = (0..4).map(batch).collect();
            let script = batches.iter().map(|b| (batch_ident(b), AckStatus::Ok));
            let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
            let script = Arc::new(script.collect());
            let at = peer(
                PEER_PROTOCOL,
                Fault::None,
                script,
                1,
                gate.clone(),
                Arc::clone(&seen),
            );
            let (node, p, _d) = node_of(at.await, 2).await;
            let call = |b: &Bytes| {
                let (node, p, b) = (node.clone(), p.clone(), b.clone());
                tokio::spawn(async move { node.replicate_to(&p, &b, 0).await })
            };
            let mut calls = vec![call(&batches[0])];
            while seen.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            // the first frame is out (held by the peer); three come, one after another
            calls.extend(batches[1..].iter().map(call));
            gate.add_permits(1);
            for c in calls {
                assert!(c.await.unwrap().unwrap().is_success());
            }
            let frames: Vec<usize> = seen.lock().iter().map(|f| f.1).collect();
            assert_eq!(frames, [1, 3]);
        });
    }

    /// Why: an `AppendMany` frame polls all of its batches under `wal.held(...)`. Sending the
    /// first batch inline (and spawning more senders up to `replicate_frames_in_flight`) splits
    /// one client frame into many tiny `ReplicateTimed` frames; deferring to one spawned sender
    /// while held sends the whole frame together.
    #[test]
    fn under_a_wal_hold_a_frame_of_replicates_goes_as_one_replicate_frame() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let batches: Vec<Bytes> = (0..4).map(batch).collect();
            let script = batches.iter().map(|b| (batch_ident(b), AckStatus::Ok));
            let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
            let script = Arc::new(script.collect());
            let at = peer(
                PEER_PROTOCOL,
                Fault::None,
                script,
                0,
                gate.clone(),
                Arc::clone(&seen),
            );
            let (node, p, _d) = node_of(at.await, 4).await;
            let futs = batches.iter().map(|b| node.replicate_to(&p, b, 0));
            let acks = node.local.wal.held(futures::future::join_all(futs)).await;
            for a in acks {
                assert!(a.unwrap().is_success());
            }
            let frames: Vec<usize> = seen.lock().iter().map(|f| f.1).collect();
            assert_eq!(frames, [4]);
        });
    }

    /// Why: a hold coalesces one frame's replicates; it must not take the window from other
    /// frames. Capped at one frame out per peer while held, 128 producers' `AppendMany` frames
    /// each waited a round trip for the one before: the perf gate's write-caching rate fell
    /// to 0.77 of main's pair by pair (an earlier change's first ready run).
    #[test]
    fn a_held_frame_goes_while_another_frame_is_out() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let batches: Vec<Bytes> = (0..4).map(batch).collect();
            let script = batches.iter().map(|b| (batch_ident(b), AckStatus::Ok));
            let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
            let script = Arc::new(script.collect());
            let at = peer(
                PEER_PROTOCOL,
                Fault::None,
                script,
                2,
                gate.clone(),
                Arc::clone(&seen),
            );
            let (node, p, _d) = node_of(at.await, 4).await;
            let frame = |bs: &[Bytes]| {
                let (node, p, bs) = (node.clone(), p.clone(), bs.to_vec());
                tokio::spawn(async move {
                    let futs = bs.iter().map(|b| node.replicate_to(&p, b, 0));
                    node.local.wal.held(futures::future::join_all(futs)).await
                })
            };
            let a = frame(&batches[..2]);
            while seen.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            // the first frame is out (held by the peer): the second goes too, a frame of its own
            let b = frame(&batches[2..]);
            for _ in 0..2000 {
                if seen.lock().len() == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let frames: Vec<usize> = seen.lock().iter().map(|f| f.1).collect();
            gate.add_permits(2);
            for acks in [a.await.unwrap(), b.await.unwrap()] {
                assert!(acks.into_iter().all(|a| a.unwrap().is_success()));
            }
            assert_eq!(frames, [2, 2]);
        });
    }

    /// Why: a caller that sends its own frame can be dropped while the frame is out (its
    /// append given up). The frame goes on in a task (`Inline`), so the replicates of other
    /// appends in it (on a multi-thread runtime one can join it between its sender's push and
    /// take: the queue here holds one as such a race leaves it) are answered, not failed with
    /// the caller (crates/models/src/replicate_many.rs, `hand_on_frame`), and its slot of the
    /// window is given back once nothing waits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_caller_dropped_with_its_frame_out_leaves_the_frame_s_other_replicates_answered() {
        let batches: Vec<Bytes> = (0..3).map(batch).collect();
        let script = batches.iter().map(|b| (batch_ident(b), AckStatus::Ok));
        let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
        let script = Arc::new(script.collect());
        let at = peer(
            PEER_PROTOCOL,
            Fault::None,
            script,
            1,
            gate.clone(),
            Arc::clone(&seen),
        )
        .await;
        let (node, p, _d) = node_of(at, 1).await;
        // another append's replicate, queued as the race leaves it: no sender has taken it
        let (tx, other) = oneshot::channel();
        p.waiting.lock().0.push((batches[1].clone(), 0, tx));
        let first = {
            let (node, p, b) = (node.clone(), p.clone(), batches[0].clone());
            tokio::spawn(async move { node.replicate_to(&p, &b, 0).await })
        };
        while seen.lock().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(seen.lock()[0].1, 2, "the frame holds both");
        // the window's one slot is the first caller's; a third waits, and the first is dropped
        let third = {
            let (node, p, b) = (node.clone(), p.clone(), batches[2].clone());
            tokio::spawn(async move { node.replicate_to(&p, &b, 0).await })
        };
        while p.waiting.lock().0.is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        gate.add_permits(1);
        let ten = Duration::from_secs(10);
        let a = tokio::time::timeout(ten, other)
            .await
            .expect("never answered")
            .expect("failed with its caller");
        assert!(a.unwrap().confirms(batch_ident(&batches[1]), 1));
        let a = tokio::time::timeout(ten, third)
            .await
            .expect("the third was never sent")
            .unwrap()
            .unwrap();
        assert!(a.confirms(batch_ident(&batches[2]), 1), "{a:?}");
        tokio::time::timeout(ten, async {
            while p.waiting.lock().1 != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the slot was not given back");
    }

    /// Why: a caller's frame dropped where no runtime can take it on (the runtime is gone)
    /// gives its slot of the window back: kept, a window of 1 would send that peer nothing
    /// again. The frame, never to be answered, fails its replicates.
    #[test]
    fn a_caller_s_frame_dropped_with_no_runtime_gives_its_slot_back() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (node, p, _d, (tx, rx)) = rt.block_on(async {
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let at = peer(
                PEER_PROTOCOL,
                Fault::None,
                Arc::default(),
                0,
                gate,
                Arc::default(),
            );
            let (node, p, d) = node_of(at.await, 1).await;
            (node, p, d, oneshot::channel::<Result<Ack>>())
        });
        p.waiting.lock().1 = 1;
        let frame = async move {
            let _waiter = tx;
            std::future::pending::<()>().await
        };
        drop(Inline(Some(Box::pin(frame)), node, p.clone()));
        assert_eq!(p.waiting.lock().1, 0);
        assert!(rt.block_on(rx).is_err(), "its replicate was not failed");
    }

    /// Why: a frame is at most `MAX_FRAME_BYTES` (the peer refuses a longer one, failing every
    /// batch in it, again at each retry), so the replicates waiting go in as many frames as it
    /// takes, each holding as many as fit. Batches of 6 MiB: two to a frame; of 8 MiB less
    /// 400 bytes: one, as two pass the frame's limit by less than its 1024 bytes of headroom.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replicates_that_overfill_a_frame_go_in_the_next_each_frame_as_full_as_fits() {
        overfill(6 << 20, 2).await;
        overfill((8 << 20) - 400, 1).await;
        // two whose parts (`u32 len | time | batch`) pass the limit by 2 bytes only with each
        // batch's accept time counted (8 bytes a batch of a `ReplicateTimed` frame): one to a
        // frame
        let o = batch_of(0, 0).len();
        overfill((MAX_FRAME_BYTES - 1024 + 2) / 2 - 12 - o, 1).await;
    }

    /// A batch of one event of `size` bytes on stream `s{i}`.
    fn batch_of(i: usize, size: usize) -> Bytes {
        let log = LogId {
            stream: format!("s{i}"),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, 0, &[(0, &vec![i as u8; size][..])]).unwrap()
    }

    /// Why: a frame of replicates whose link fails is not sent again: its replicates fail, and
    /// each is retried by its client.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_frame_is_not_sent_again() {
        let b = batch(0);
        let script = Arc::new(HashMap::from([(batch_ident(&b), AckStatus::Ok)]));
        let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
        let at = peer(
            PEER_PROTOCOL,
            Fault::Close,
            script,
            0,
            gate,
            Arc::clone(&seen),
        )
        .await;
        let (node, p, _d) = node_of(at, 1).await;
        assert!(node.replicate_to(&p, &b, 0).await.is_err());
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(*seen.lock(), [(Kind::ReplicateTimed, 1)]);
    }

    /// Four batches of a payload of `size` to a peer, `fit` of them to a frame.
    async fn overfill(size: usize, fit: usize) {
        let batches: Vec<Bytes> = (0..4).map(|i| batch_of(i, size)).collect();
        let script = batches
            .iter()
            .map(|b| (batch_ident(b), AckStatus::Ok))
            .collect();
        let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
        let at = peer(
            PEER_PROTOCOL,
            Fault::None,
            Arc::new(script),
            1,
            gate.clone(),
            Arc::clone(&seen),
        )
        .await;
        let d = tempfile::tempdir().unwrap();
        let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}").parse().unwrap(),
            group: None,
        }];
        (c.rpc_timeout_ms, c.segment_size) = (10_000, 64 << 20);
        c.replicate_frames_in_flight = 1; // (what waits for the frame out goes in the next)
        let node = Node::open(c).await.unwrap();
        let p = node.members().peers[0].clone();
        node.peer_client(&p).await.unwrap();
        let calls: Vec<_> = (batches.iter())
            .map(|b| {
                let (node, p, b) = (node.clone(), p.clone(), b.clone());
                tokio::spawn(async move { node.replicate_to(&p, &b, 0).await })
            })
            .collect();
        let first = loop {
            let first = seen.lock().first().map_or(0, |x: &(Kind, usize)| x.1);
            if first > 0 && first + p.waiting.lock().0.len() == 4 {
                break first;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        gate.add_permits(1);
        for call in calls {
            assert!(call.await.unwrap().unwrap().is_success());
        }
        let counts: Vec<usize> = seen.lock().iter().map(|x| x.1).collect();
        assert!(first <= fit, "{counts:?}");
        assert_eq!(counts[1], fit.min(4 - first), "{counts:?}");
        assert!(counts.iter().all(|&n| n <= fit), "{counts:?}");
        assert_eq!(counts.iter().sum::<usize>(), 4, "{counts:?}");
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]

        /// Why: the origin credits a peer's copy of a batch from that batch's own ack (the
        /// model's `ack_per_batch`): crediting one batch with another's ack, or a frame's batches
        /// from an answer that is not one ack each, counts a copy the peer may not hold, and the
        /// client is told its batch is stored when it is not. Replicates that wait while a frame
        /// is out go in the next frame together (one frame unanswered per peer); each gets its
        /// own ack, in order; a short answer or a closed link fails every batch of the frame
        /// (each is retried alone by its client).
        #[test]
        fn each_replicate_gets_its_own_ack_of_its_frame_and_a_bad_answer_fails_them_all(
            statuses in prop::collection::vec(prop::sample::select(vec![
                AckStatus::Ok, AckStatus::Duplicate, AckStatus::Conflict, AckStatus::Rejected,
                AckStatus::Unknown,
            ]), 1..8),
            fault in prop::sample::select(vec![Fault::None, Fault::Short, Fault::Close]),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let n = statuses.len();
                let batches: Vec<Bytes> = (0..n)
                    .map(|i| {
                        let log = LogId { stream: format!("s{i}"), writer: "w".into(), epoch: 1 };
                        Batch::encode(&log, 0, &[(0, b"x")]).unwrap()
                    })
                    .collect();
                let script: HashMap<u64, AckStatus> =
                    batches.iter().map(batch_ident).zip(statuses.iter().copied()).collect();
                let (gate, seen) = (Arc::new(tokio::sync::Semaphore::new(0)), Arc::default());
                let at = peer(PEER_PROTOCOL, fault, Arc::new(script), 1, gate.clone(), Arc::clone(&seen)).await;
                let d = tempfile::tempdir().unwrap();
                let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
                c.peers = vec![PeerConfig { id: 1, domain: "b".into(), addr: format!("tcp://{at}").parse().unwrap(), group: None }];
                (c.rpc_timeout_ms, c.segment_size) = (10_000, 1 << 20);
                c.replicate_frames_in_flight = 1; // (what waits for the frame out goes in the next)
                let node = Node::open(c).await.unwrap();
                let p = node.members().peers[0].clone();
                node.peer_client(&p).await.unwrap();
                let calls: Vec<_> = batches
                    .iter()
                    .map(|b| {
                        let (node, p, b) = (node.clone(), p.clone(), b.clone());
                        tokio::spawn(async move { node.replicate_to(&p, &b, 0).await })
                    })
                    .collect();
                // the first frame is out and unanswered: the rest wait for the next
                loop {
                    let first = seen.lock().first().map_or(0, |x: &(Kind, usize)| x.1);
                    if first > 0 && first + p.waiting.lock().0.len() == n {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                gate.add_permits(1);
                for ((call, b), &status) in calls.into_iter().zip(&batches).zip(&statuses) {
                    let r = call.await.unwrap();
                    match fault {
                        Fault::None => {
                            let a = r.unwrap();
                            prop_assert_eq!(a.status, status);
                            prop_assert_eq!(a.crc, ack_crc(batch_ident(b)));
                        }
                        _ => prop_assert!(r.is_err()),
                    }
                }
                let seen = seen.lock().clone();
                // (with their accept times)
                prop_assert!(seen.iter().all(|x| x.0 == Kind::ReplicateTimed), "{:?}", seen);
                prop_assert_eq!(seen.iter().map(|x| x.1).sum::<usize>(), n);
                prop_assert_eq!(seen.len(), 1 + (seen[0].1 < n) as usize, "{:?}", seen);
                Ok(())
            })?;
        }
    }
}

/// A link closed for being idle, against a scripted peer, as the PeerLink model's steps.
#[cfg(test)]
mod model_idle {
    use super::*;
    use crate::rpc::read_frame;
    use bytes::BytesMut;
    use tokio::io::AsyncWriteExt;

    /// Why: `peer_idle_ms` 0 keeps every link, as the config says; taken as a time it would close
    /// each one no request holds, and dial for every request.
    #[tokio::test]
    async fn no_idle_time_keeps_every_link() {
        let d = tempfile::tempdir().unwrap();
        let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
        (c.peer_idle_ms, c.segment_size) = (0, 1 << 20);
        let node = Node::open(c).await.unwrap();
        let tasks = || {
            tokio::runtime::Handle::current()
                .metrics()
                .num_alive_tasks()
        };
        let before = tasks();
        node.spawn_close_idle();
        assert_eq!(tasks(), before, "a task that closes links");
    }

    /// Why (rule `unheld`): a node of a large cluster talks to few of its peers for long, and
    /// each link it keeps costs both a socket and its tasks. One is closed once no request took
    /// it for a while and none holds it, however long its answer takes; the peer still counts as
    /// up, as an operator's alert would fire for every idle one; the next request dials.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_idle_link_is_closed_unless_a_request_holds_it_and_the_next_request_dials() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        let (go, dials) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(AtomicU64::new(0)),
        );
        let (g, n) = (go.clone(), dials.clone());
        let slow = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let late = slow.clone();
        let peer = tokio::spawn(async move {
            let mut up = tokio::task::JoinSet::new();
            loop {
                let (mut s, _) = l.accept().await.unwrap();
                n.fetch_add(1, Ordering::Relaxed);
                let (g, late) = (g.clone(), late.clone());
                up.spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                        let dialled = f.kind == Kind::Hello && late.load(Ordering::Relaxed);
                        if dialled || &f.body[..] == b"wait" {
                            g.notified().await;
                        }
                        let body = Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes());
                        let mut out = BytesMut::new();
                        Frame::new(Kind::ControlResp, f.req_id, body).encode_into(&mut out);
                        s.write_all(&out).await.unwrap();
                    }
                });
            }
        });
        let d = tempfile::tempdir().unwrap();
        let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = vec![PeerConfig {
            group: None,
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}").parse().unwrap(),
        }];
        (c.rpc_timeout_ms, c.segment_size) = (10_000, 1 << 20);
        let node = Node::open(c).await.unwrap();
        let p = node.members().peers[0].clone();
        let ask = |body: &'static [u8]| node.peer_raw(&p, Kind::Control, Bytes::from_static(body));
        let seen = || {
            let m = node.local.metrics();
            let one = |k: &str| {
                let v = m.lines().find_map(|l| l.strip_prefix(k)).unwrap();
                v.trim().parse::<u64>().unwrap()
            };
            let up = one("leader0_peer_up{peer=\"1\"}");
            (one("leader0_peer_links"), up, dials.load(Ordering::Relaxed))
        };
        let long = Duration::from_secs(3600);
        node.close_idle(Duration::ZERO);
        assert_eq!(seen(), (0, 0, 0), "never dialled: nothing says it answers");
        ask(b"hi").await.unwrap();
        node.close_idle(long);
        assert_eq!(seen(), (1, 1, 1), "taken lately");
        let (r, ()) = tokio::join!(ask(b"wait"), async {
            node.close_idle(Duration::ZERO);
            assert_eq!(seen(), (1, 1, 1), "a request holds it");
            go.notify_one();
        });
        r.unwrap();
        node.close_idle(Duration::ZERO);
        assert_eq!(seen(), (0, 1, 1), "idle: closed, and up");
        ask(b"hi").await.unwrap();
        assert_eq!(seen(), (1, 1, 2), "dialled again");
        node.close_idle(Duration::ZERO);
        // (an alert on a peer that is down would fire at each dial of a slow one)
        slow.store(true, Ordering::Relaxed);
        let (r, ()) = tokio::join!(ask(b"hi"), async {
            while dials.load(Ordering::Relaxed) < 3 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(seen(), (0, 1, 3), "up while it is dialled");
            go.notify_one();
        });
        r.unwrap();
        slow.store(false, Ordering::Relaxed);
        node.close_idle(Duration::ZERO);
        peer.abort();
        let _ = peer.await;
        ask(b"hi").await.unwrap_err();
        assert_eq!(seen(), (0, 0, 3), "it does not answer: not up");
    }

    /// Why: nothing but the node's own pass closes an idle link, and it must come round often:
    /// a link goes a little after `peer_idle_ms`, not at some multiple of it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_idle_link_is_closed_soon_after_its_time() {
        let d = tempfile::tempdir().unwrap();
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let at = l.local_addr().unwrap();
        let peer = |id: u32, addr: String| PeerConfig {
            group: None,
            id,
            domain: format!("d{id}"),
            addr: addr.parse().unwrap(),
        };
        let cfg = |id: u32| {
            let dir = d.path().join(format!("n{id}"));
            let mut c = leader0_node::test_util::single(id, &format!("d{id}"), dir, "t".into());
            c.segment_size = 1 << 20;
            c
        };
        let mut b = cfg(1);
        b.listen_tcp = Some(at);
        b.peers = vec![peer(0, "tcp://127.0.0.1:1".into())];
        drop(l);
        let b = Node::open(b).await.unwrap();
        b.spawn_listeners().await.unwrap();
        let mut a = cfg(0);
        (a.peer_idle_ms, a.peers) = (2_000, vec![peer(1, format!("tcp://{at}"))]);
        let a = Node::open(a).await.unwrap();
        let p = a.members().peers[0].clone();
        let t = crate::clock::now();
        a.peer_client(&p).await.unwrap();
        a.spawn_close_idle();
        while p.link.lock().is_some() {
            assert!(
                crate::clock::elapsed(t) < Duration::from_secs(6),
                "still open"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            crate::clock::elapsed(t) >= Duration::from_millis(1_900),
            "too soon"
        );
        b.shutdown().await;
    }
}

/// The hellos of the NodeKeys model (crates/models/src/node_keys.rs), sent to a node that listens.
#[cfg(test)]
mod model_keys {
    use super::*;
    use crate::node_key::NodeKey;

    const T: Duration = Duration::from_secs(10);

    fn rules(keys: &[(u32, &NodeKey)]) -> Rules {
        let keys = keys.iter().map(|(id, k)| (id.to_string(), k.public()));
        let mut r = Rules {
            zones: false,
            groups: vec![],
            scheme: 0,
            target_copies: 3,
            copies: Default::default(),
            owned: Default::default(),
            keys: keys.collect(),
        };
        r.scheme = r.scheme_of();
        r
    }

    /// Why (NodeKeys, each of its rules): a machine that was taken holds the cluster's token, its
    /// own key and the hellos it was sent. It is no other node with them, and once its key is
    /// out of the list it is no node at all, on the connection it has too; one that only left
    /// the list still hands its streams off. During the change-over the token makes a peer of an
    /// id with no key, and with `require_node_keys` it does not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_peer_is_who_its_key_says_until_the_list_has_it_no_more() {
        for require in [false, true] {
            let d = tempfile::tempdir().unwrap();
            let key = || NodeKey::parse(&NodeKey::generate().unwrap()).unwrap();
            let own = NodeKey::generate().unwrap();
            let (k0, k1, k2) = (NodeKey::parse(&own).unwrap(), key(), key());
            let at = {
                let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                l.local_addr().unwrap()
            };
            let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
            (c.segment_size, c.listen_tcp) = (1 << 20, Some(at));
            (c.node_key, c.require_node_keys) = (Some(own), require);
            let node = Node::start(c).await.unwrap();
            let at: Addr = format!("tcp://{at}").parse().unwrap();
            let hello = async |id: u32, signed: Option<String>| {
                let c = crate::transport::connect(&at, T).await.unwrap();
                let hello = Hello {
                    token: "tok".into(),
                    node_id: Some(id),
                    incarnation: None,
                    protocol: Some(PEER_PROTOCOL),
                };
                let signed = Signed { signed };
                let b = serde_json::to_vec(&SignedHello { hello, signed }).unwrap();
                c.call(Kind::Hello, b.into(), T).await.ok().map(|_| c)
            };
            // no list with keys yet: the token's, or nobody's
            let token = hello(2, None).await;
            assert_eq!(token.is_some(), !require);
            let member = |id: u32| Member {
                group: None,
                id,
                domain: format!("d{id}"),
                addr: format!("tcp://127.0.0.1:{}", 1 + id),
            };
            let nodes = |n: u32| (0..n).map(member).collect::<Vec<_>>();
            let all = rules(&[(0, &k0), (1, &k1), (2, &k2)]);
            assert!(node.adopt_list(1, nodes(3), all).await.unwrap());
            if let Some(c) = token {
                assert!(closed(&c).await, "its hello showed no key");
            }
            let one = hello(1, Some(k1.sign(1, 0))).await.expect("its own");
            let two = hello(2, Some(k2.sign(2, 0))).await.expect("its own");
            assert!(hello(1, None).await.is_none(), "the token alone");
            let passed_on = hello(1, Some(k1.sign(1, 2))).await;
            assert!(passed_on.is_none(), "one node 1 sent node 2");
            let other = hello(1, Some(k2.sign(1, 0))).await;
            assert!(other.is_none(), "node 2's key for node 1");
            // node 1 leaves, node 2 is revoked
            let left = rules(&[(0, &k0), (1, &k1)]);
            assert!(node.adopt_list(2, nodes(1), left).await.unwrap());
            let ask = serde_json::to_vec(&Control::Placement {
                have: None,
                last: None,
            })
            .unwrap();
            let ask = Bytes::from(ask);
            match require {
                true => assert!(closed(&two).await, "it is served no more"),
                // (its hello showed the token too, which makes a peer of an id with no key)
                false => drop(two.call(Kind::Control, ask.clone(), T).await.unwrap()),
            }
            let again = hello(2, Some(k2.sign(2, 0))).await;
            assert_eq!(again.is_none(), require, "the token's, in the change-over");
            one.call(Kind::Control, ask, T).await.unwrap();
            hello(1, Some(k1.sign(1, 0))).await.expect("it left only");
        }
    }

    /// Why (NodeKeys, `asks` and `answers`): a node whose key was taken out of the list, and that
    /// the operator left among its nodes, was still sent every batch, its ack counted for a copy,
    /// it was handed the peers' token, and its word taken for a newer list, which can have its
    /// key again. It is asked nothing more, and an answer on its way as the list came is not taken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_whose_key_is_out_of_the_list_is_sent_nothing_and_its_answer_is_not_taken() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        let asked = Arc::new(AtomicU64::new(0));
        let go = Arc::new(tokio::sync::Notify::new());
        let (n, g) = (asked.clone(), go.clone());
        let peer = tokio::spawn(async move {
            loop {
                let (mut s, _) = l.accept().await.unwrap();
                let mut buf = bytes::BytesMut::new();
                while let Ok(Some(f)) = crate::rpc::read_frame(&mut s, &mut buf).await {
                    n.fetch_add(1, Ordering::Relaxed);
                    if &f.body[..] == b"wait" {
                        g.notified().await;
                    }
                    let body = Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes());
                    let mut out = bytes::BytesMut::new();
                    Frame::new(Kind::ControlResp, f.req_id, body).encode_into(&mut out);
                    let _ = tokio::io::AsyncWriteExt::write_all(&mut s, &out).await;
                }
            }
        });
        let d = tempfile::tempdir().unwrap();
        let own = NodeKey::generate().unwrap();
        let (k0, k1) = (
            NodeKey::parse(&own).unwrap(),
            NodeKey::parse(&NodeKey::generate().unwrap()).unwrap(),
        );
        let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
        (c.segment_size, c.rpc_timeout_ms) = (1 << 20, 10_000);
        (c.node_key, c.require_node_keys) = (Some(own), true);
        let member = |id: u32, addr: String| Member {
            group: None,
            id,
            domain: ["a", "b"][id as usize].into(),
            addr,
        };
        let nodes = vec![
            member(0, "tcp://127.0.0.1:1".into()),
            member(1, format!("tcp://{at}")),
        ];
        c.peers = vec![PeerConfig {
            group: None,
            id: 1,
            domain: "b".into(),
            addr: nodes[1].addr.parse().unwrap(),
        }];
        let node = Node::open(c).await.unwrap();
        let p = || node.members().peers[0].clone();
        let ask = async |body: &'static [u8]| {
            let p = p();
            let r = node.peer_raw(&p, Kind::Control, Bytes::from_static(body));
            r.await.map(|_| ()).map_err(|e| format!("{e:#}"))
        };
        ask(b"hi")
            .await
            .expect("no list with keys yet: it asks for one");
        let list = async |v, keys: &[(u32, &NodeKey)]| {
            node.adopt_list(v, nodes.clone(), rules(keys)).await
        };
        assert!(list(1, &[(0, &k0), (1, &k1)]).await.unwrap());
        ask(b"hi").await.unwrap();
        let before = asked.load(Ordering::Relaxed);
        let (late, ()) = tokio::join!(ask(b"wait"), async {
            while asked.load(Ordering::Relaxed) == before {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(list(2, &[(0, &k0)]).await.unwrap());
            go.notify_one();
        });
        assert!(
            late.unwrap_err().contains("no key"),
            "asked before the list"
        );
        let sent = asked.load(Ordering::Relaxed);
        assert!(ask(b"hi").await.unwrap_err().contains("no key"));
        assert!(node.dial(&p()).await.is_err());
        assert_eq!(asked.load(Ordering::Relaxed), sent, "it is sent nothing");
        assert!(!Node::is_up(&p()), "nor is it up");
        peer.abort();
    }

    async fn closed(c: &RpcClient) -> bool {
        let t = crate::clock::now();
        while !c.is_closed() && crate::clock::elapsed(t) < T {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        c.is_closed()
    }

    /// Why (NodeKeys `of_id`): a list with one key for two nodes would let either be the other,
    /// and one whose keys a node cannot read would leave it to guess.
    #[test]
    fn a_list_s_keys_are_each_one_node_s() {
        let k = NodeKey::parse(&NodeKey::generate().unwrap()).unwrap();
        assert_eq!(keys_of(&rules(&[(7, &k)])).unwrap().len(), 1);
        let said = |r: Rules| format!("{:#}", keys_of(&r).unwrap_err());
        assert!(said(rules(&[(1, &k), (2, &k)])).contains("one key"));
        for id in ["", "x", "01", "-1"] {
            let mut r = rules(&[]);
            r.keys.insert(id.into(), k.public());
            assert!(said(r).contains("no node's id"), "{id:?}");
        }
        let mut r = rules(&[]);
        r.keys.insert("1".into(), "short".into());
        assert!(said(r).contains("node 1"));
    }
}
