//! A client moves its appends off a node that stops answering, to the leader that another node
//! names (`ControlResp::Nodes::follows`): the Follow model (crates/models/src/follow.rs), whose
//! rules and steps the comments name. The other SDKs do the same (clients/ARCHITECTURE.md, R21).
//!
//! An append its home left unanswered for `LATE` sets off a round of asking (`MeshClient::late`,
//! the model's Ask), one for all that waits on that connection: the home, and one other node, are
//! asked whom they follow; again every `AGAIN` of the next node in turn, until the home answers
//! its appends or is left. A cluster whose nodes name no leader is left as it is: a round
//! that finds a node so, with none that names one or would, is the last for `LEADERLESS`.

use super::*;
use std::collections::BTreeMap;
use tokio::task::JoinHandle;

/// How long an append is out unanswered before its node, and another, are asked whom they
/// follow: this, and its bytes on top (`rpc::deadline`).
const LATE: Duration = Duration::from_millis(50);
/// How long the home is given to answer whom it follows, before it is taken for silent.
const ANSWERS: Duration = Duration::from_millis(25);
/// How long after one round of asking the next begins, while the oldest append is late by less
/// than `OFTEN`; from then on twice as long each time, to `SELDOM`.
const AGAIN: Duration = Duration::from_millis(25);
const OFTEN: Duration = Duration::from_millis(200);
const SELDOM: Duration = Duration::from_millis(400);
/// How long a cluster whose node named no leader is not asked again.
const LEADERLESS: Duration = Duration::from_secs(10);

/// Whether a client leaves its home for the leader another node names, of `term`: the home is
/// silent or says nothing (None; rule `silent`), follows nobody (rule `nobody`), or follows a leader of an
/// older term (rule `newer`). One that follows a leader as new keeps its appends, however slow
/// (rule `by_term`; invariant Once).
fn leaves(home: Option<Follows>, term: u64) -> bool {
    home.is_none_or(|h| h.leader.is_none() || h.term < term)
}

/// How long after a round the next begins, the one before it having waited `last`, once the
/// oldest append is late by `late`.
fn again(late: Duration, last: Duration) -> Duration {
    match late < OFTEN {
        true => AGAIN,
        false => (last * 2).min(SELDOM),
    }
}

/// When an append of `bytes` sent at `since` is late.
pub(super) fn late_at(since: tokio::time::Instant, bytes: usize) -> tokio::time::Instant {
    since + crate::rpc::deadline(LATE, bytes)
}

/// A move of an append's home: the node that is its home now, and the attempt started there,
/// unless one was under way.
pub(super) type Moved = (usize, Option<JoinHandle<Attempt>>);

/// Where an append hears of the moves of its home (`carry`).
#[derive(Default)]
pub(super) struct Desk {
    moved: parking_lot::Mutex<Vec<Moved>>,
    pub(super) bell: tokio::sync::Notify,
    /// The append has its outcome: what is still out of it needs no other home.
    settled: std::sync::atomic::AtomicBool,
}

impl Desk {
    /// The moves since the last call.
    pub(super) fn take(&self) -> Vec<Moved> {
        std::mem::take(&mut self.moved.lock())
    }
}

/// An append's desk while its caller waits for its outcome.
pub(super) struct Waits(pub(super) Arc<Desk>);

impl Drop for Waits {
    fn drop(&mut self) {
        self.0.settled.store(true, Ordering::Relaxed);
    }
}

/// An append a node was sent and has not answered.
struct Out {
    desk: Arc<Desk>,
    body: Bytes,
    since: tokio::time::Instant,
}

/// The appends a node has not answered, in the order they were queued for it.
#[derive(Default)]
pub(super) struct Unanswered {
    next: u64,
    out: BTreeMap<u64, Out>,
}

impl Unanswered {
    pub(super) fn sent(&mut self, desk: &Arc<Desk>, body: &Bytes) -> u64 {
        let id = self.next;
        self.next += 1;
        let (desk, body, since) = (desk.clone(), body.clone(), crate::clock::tokio_now());
        self.out.insert(id, Out { desk, body, since });
        id
    }

    pub(super) fn answered(&mut self, id: u64) {
        self.out.remove(&id);
    }

    fn waited_for(&self) -> impl Iterator<Item = &Out> {
        (self.out.values()).filter(|o| !o.desk.settled.load(Ordering::Relaxed))
    }

    /// Whether `desk`'s append is one of them: if so it has waited from now on alone.
    fn anew(&mut self, desk: &Arc<Desk>) -> bool {
        let its = |o: &&mut Out| Arc::ptr_eq(&o.desk, desk);
        let out = self.out.values_mut().find(its);
        out.map(|o| o.since = crate::clock::tokio_now()).is_some()
    }

    /// When the oldest append that is waited for was late, or will be.
    fn late(&self) -> Option<tokio::time::Instant> {
        self.waited_for()
            .map(|o| late_at(o.since, o.body.len()))
            .min()
    }
}

/// Sends the node `to` (`link`, over `c`) every append `from` has not answered, in their order,
/// the very bytes, beside the attempts `from` still has: the first answer settles each, as with a
/// hedge (client/MC_hedge). One on its way to `to` already is not sent it twice, and is given
/// time there anew.
fn carry(
    from: &Link,
    to: usize,
    link: &Arc<Link>,
    c: &Arc<RpcClient>,
    window: usize,
    timeout: Duration,
) {
    let left: Vec<_> = (from.unanswered.lock().waited_for())
        .map(|o| (o.desk.clone(), o.body.clone()))
        .collect();
    for (desk, body) in left {
        let there = link.unanswered.lock().anew(&desk);
        let attempt = (!there).then(|| {
            let answer = link.queue(c, body, window, timeout, &desk);
            tokio::spawn(async move { Attempt::Ok(answer.await) })
        });
        desk.moved.lock().push((to, attempt));
        desk.bell.notify_one();
    }
}

/// What the client knows of its home in a round of asking (the model's `home_said`).
#[derive(Default)]
struct Home {
    /// The oldest question it has not answered; answered since: None.
    asked: Option<tokio::time::Instant>,
    /// A question is on its way.
    asking: bool,
    said: Option<Follows>,
}

impl Home {
    /// What it says, if it is known by `now`: a home not heard in time says nothing.
    fn known(&self, now: tokio::time::Instant) -> Option<Option<Follows>> {
        match self.asked {
            None => Some(self.said),
            Some(t) => (now >= t + ANSWERS).then_some(None),
        }
    }
}

/// Clears `Link::asking` when the asking ends, however it does.
struct Asking(Arc<Link>);

impl Drop for Asking {
    fn drop(&mut self) {
        self.0.asking.store(false, Ordering::Release);
    }
}

/// The asking of one home (`MeshClient::late`): what it needs of its client.
struct Follower {
    links: Arc<parking_lot::RwLock<Vec<Arc<Link>>>>,
    leaderless: Arc<parking_lot::Mutex<Option<tokio::time::Instant>>>,
    token: String,
    timeout: Duration,
    window: usize,
    home: usize,
    question: Bytes,
    _asking: Asking,
}

impl Follower {
    fn link(&self, i: usize) -> Arc<Link> {
        self.links.read()[i].clone()
    }

    /// The next node to ask beside the home, after `last`: in turn, those found down last.
    fn other(&self, last: usize) -> Option<usize> {
        let links = self.links.read();
        let n = links.len();
        let others = || {
            (1..=n)
                .map(|k| turn(last, k, n))
                .filter(|&i| i != self.home)
        };
        let up = others().find(|&i| !links[i].failed());
        up.or_else(|| others().next())
    }

    /// Asks node `i` whom it follows, from now on: its answer, or None if it gives none.
    fn ask(&self, i: usize) -> JoinHandle<(usize, Option<ControlResp>)> {
        let (link, token, t) = (self.link(i), self.token.clone(), self.timeout);
        let question = self.question.clone();
        tokio::spawn(async move {
            let said = async {
                let c = link.conn(&token, t, true).await?;
                control_answer(link.ask(&c, Kind::Control, question, t).await?)
            };
            (i, said.await.ok())
        })
    }

    /// The leader node `i` names, and its term: by its index here (one the client was not given
    /// is learnt). None: it follows nobody.
    fn named(&self, i: usize, nodes: &[Member], f: Follows) -> Option<(usize, u64)> {
        let m = nodes.iter().find(|m| Some(m.id) == f.leader)?;
        let at = match m.addr.is_empty() {
            true => i, // (the node itself, under its config's list)
            false => index_of(&self.links, m.addr.parse().ok()?),
        };
        Some((at, f.term))
    }

    async fn run(self) {
        let home = self.link(self.home);
        let mut asked = futures::stream::FuturesUnordered::new();
        let mut at_home = Home::default();
        // a node said that it follows a leader, or nobody: the cluster elects one; one beside the
        // home said nothing of any
        let (mut led, mut none) = (false, false);
        let (mut other, mut pause) = (self.home, AGAIN);
        loop {
            // (a whole round, so that whose answer comes first is no matter)
            let now = crate::clock::tokio_now();
            if none && !led {
                *self.leaderless.lock() = Some(now + LEADERLESS);
                return;
            }
            // Ask
            let Some(late) = home.unanswered.lock().late().filter(|t| *t <= now) else {
                return; // (the home answers its appends, or others have)
            };
            if !at_home.asking {
                (at_home.asked, at_home.asking) = (at_home.asked.or(Some(now)), true);
                asked.push(self.ask(self.home));
            }
            // (what another said in a round before is old by now: this round's answers count)
            let mut named = None::<(usize, u64)>;
            let Some(next) = self.other(other) else {
                return;
            };
            other = next;
            asked.push(self.ask(other));
            pause = again(now - late, pause);
            let round = now + pause;
            loop {
                // Decide
                let now = crate::clock::tokio_now();
                if let (Some(said), Some((to, term))) = (at_home.known(now), named)
                    && to != self.home
                    && leaves(said, term)
                    && self.moves(&home, to).await
                {
                    return;
                }
                let now = crate::clock::tokio_now();
                if now >= round {
                    break;
                }
                let silent = at_home.asked.map(|t| t + ANSWERS).filter(|t| *t > now);
                let wake = silent.map_or(round, |t| t.min(round));
                let answer = tokio::select! {
                    Some(r) = asked.next() => r,
                    _ = tokio::time::sleep_until(wake) => continue,
                };
                let (i, said) = answer.expect("an asking ends");
                let said = said.and_then(|r| match r {
                    ControlResp::Nodes { nodes, follows, .. } => Some((nodes, follows)),
                    _ => None,
                });
                led |= matches!(said, Some((_, Some(_))));
                // HomeSays, OtherSays
                match (i == self.home, said) {
                    (true, None) => at_home.asking = false,
                    (true, Some((_, follows))) => {
                        at_home = Home {
                            said: follows,
                            ..Home::default()
                        }
                    }
                    (false, None) => {}
                    (false, Some((nodes, Some(f)))) => {
                        // (of all the others said, the newest: one behind names the leader before)
                        let it = self.named(i, &nodes, f);
                        named = it.into_iter().chain(named).max_by_key(|n| n.1);
                    }
                    (false, Some((_, None))) => none = true,
                }
            }
        }
    }

    /// The move (the model's Decide): node `to` is the home from now on, of every writer whose
    /// home this was, and is sent what this one has not answered. Not to a node that was left
    /// itself and has said nothing since (rule `heard`), nor to one that cannot be reached. Whether
    /// the asking is over.
    async fn moves(&self, home: &Link, to: usize) -> bool {
        if home.unanswered.lock().late().is_none() {
            return true; // (settled meanwhile: nothing to move for)
        }
        let link = self.link(to);
        if link.left_silent() {
            return false;
        }
        // (not a dial's whole timeout: the home may answer meanwhile, or another be named)
        let reached = tokio::time::timeout(SELDOM, link.conn(&self.token, self.timeout, true));
        let Ok(Ok(c)) = reached.await else {
            return false;
        };
        home.leave(to);
        link.moved.store(STAYS, Ordering::Release);
        carry(home, to, &link, &c, self.window, self.timeout);
        true
    }
}

/// `Link::moved` of a node that is its own home.
pub(super) const STAYS: usize = usize::MAX;

impl Link {
    /// Its appends go to node `to` from now on.
    fn leave(&self, to: usize) {
        let left = self.conn.lock().clone().map(|c| (c.heard(), c));
        *self.left.lock() = left;
        self.moved.store(to, Ordering::Release);
    }

    /// The client moved off this node, and has heard nothing from it since: it is no home again
    /// until then (rule `heard`). One whose connection went is dialled first, and its hello heard.
    pub(super) fn left_silent(&self) -> bool {
        let left = self.left.lock();
        left.as_ref().is_some_and(|(heard, c)| {
            let same = |x: &Arc<RpcClient>| Arc::ptr_eq(x, c);
            !c.is_closed() && c.heard() == *heard && self.conn.lock().as_ref().is_some_and(same)
        })
    }
}

impl MeshClient {
    /// The node whose appends go first where node `i` was the first to try: `i`, or the leader
    /// they were moved to.
    pub(super) fn home(&self, mut i: usize) -> usize {
        let links = self.links.read();
        // (each move makes its target its own home, so the way ends; bounded all the same)
        for _ in 0..links.len() {
            match links[i].moved.load(Ordering::Acquire) {
                STAYS => break,
                to => i = to,
            }
        }
        i
    }

    /// An append of `batch` is out late at node `home`: whom it and the others follow is asked,
    /// once for all that waits there, and everything moves if they name another leader (`Follower`).
    pub(super) fn late(&self, home: usize, batch: &Bytes) {
        let link = self.links.read()[home].clone();
        let leaderless = (*self.leaderless.lock()).is_some_and(|t| crate::clock::tokio_now() < t);
        if self.node_count() < 2 || leaderless || link.asking.swap(true, Ordering::AcqRel) {
            return;
        }
        let asking = Asking(link);
        // (the nodes are asked of a stream the token may write)
        let Ok(b) = Batch::parse(batch.clone()) else {
            return;
        };
        let stream = b.id.log.stream.clone();
        let Ok(question) = serde_json::to_vec(&Control::Nodes { stream }) else {
            return;
        };
        let follower = Follower {
            links: self.links.clone(),
            leaderless: self.leaderless.clone(),
            token: self.token.clone(),
            timeout: self.rpc_timeout,
            window: self.append_window,
            home,
            question: question.into(),
            _asking: asking,
        };
        tokio::spawn(follower.run());
    }
}

/// The client beside a reference that takes the Follow model's steps (crates/models/src/follow.rs)
/// a millisecond at a time, on nodes that name random leaders, freeze and change their minds: whom
/// each asks and when, and which node is sent the appends and when. And the promises one by one.
#[cfg(test)]
mod model_follow {
    use super::super::props::paused;
    use super::*;
    use proptest::prelude::*;

    /// What a node does for a while: whether it is frozen, and whom it says it follows, by index
    /// (outer None: it leaves the field out).
    #[derive(Clone, Copy, Debug)]
    struct Is {
        frozen: bool,
        follows: Option<(Option<usize>, u64)>,
    }

    /// The nodes, before `turn` (ms after the first append) and from then on, each 3 ms after the
    /// one before it (two that wake at once answer in either order); when node 0
    /// acknowledges what it was sent, and whether the others do at once.
    #[derive(Clone, Debug)]
    struct World {
        before: Vec<Is>,
        after: Vec<Is>,
        turn: u64,
        acks: Option<u64>,
        others_ack: bool,
    }

    impl World {
        fn is(&self, node: usize, t: u64) -> Is {
            let turned = t >= self.turn + 3 * node as u64;
            [&self.before, &self.after][turned as usize][node]
        }

        /// The time (ms) `node` acknowledges an append that came at `t`.
        fn acks(&self, node: usize, t: u64) -> Option<u64> {
            match node {
                0 => self.acks.map(|a| a.max(t)),
                _ => self.others_ack.then_some(t),
            }
        }
    }

    /// What a node was sent: a question, or an append's batch.
    type Seen = Vec<(u64, usize, Option<Bytes>)>;

    struct Nodes {
        world: World,
        began: parking_lot::Mutex<Option<tokio::time::Instant>>,
        seen: parking_lot::Mutex<Seen>,
        addrs: parking_lot::Mutex<Vec<Addr>>,
    }

    impl Nodes {
        fn now(&self) -> u64 {
            let began = self.began.lock().expect("begun");
            (crate::clock::tokio_now() - began).as_millis() as u64
        }

        fn sent(&self, node: usize) -> Vec<Bytes> {
            (self.seen.lock().iter().filter(|s| s.1 == node))
                .filter_map(|s| s.2.clone())
                .collect()
        }

        /// Its questions and its appends, each node's times.
        fn asked(&self) -> Vec<(u64, usize)> {
            (self.seen.lock().iter().filter(|s| s.2.is_none()))
                .map(|s| (s.0, s.1))
                .collect()
        }

        async fn answer(&self, node: usize, f: Frame) -> Option<Frame> {
            let t = self.now();
            if f.kind == Kind::Control {
                self.seen.lock().push((t, node, None));
                while self.world.is(node, self.now()).frozen {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                let follows = self.world.is(node, self.now()).follows;
                let member = |(i, a): (usize, &Addr)| Member {
                    id: 10 + i as u32,
                    domain: String::new(),
                    addr: if i == node {
                        String::new()
                    } else {
                        a.to_string()
                    },
                    group: None,
                };
                let said = ControlResp::Nodes {
                    nodes: self.addrs.lock().iter().enumerate().map(member).collect(),
                    dedup: None,
                    earlier: 0,
                    follows: follows.map(|(l, term)| Follows {
                        leader: l.map(|l| 10 + l as u32),
                        term,
                    }),
                };
                let body = said.encode().unwrap().into();
                return Some(Frame::new(Kind::ControlResp, f.req_id, body));
            }
            let parts = match f.kind {
                Kind::Append => vec![f.body],
                _ => decode_append_many(f.body).unwrap(),
            };
            for p in &parts {
                let batch = decode_append(p.clone()).unwrap().1;
                self.seen.lock().push((t, node, Some(batch)));
            }
            let at = self.world.acks(node, t)?;
            tokio::time::sleep(Duration::from_millis(at - t)).await;
            let ack = Ack {
                status: AckStatus::Ok,
                copies: 1,
                nodes: vec![],
                crc: 0,
            };
            let acks = vec![ack; parts.len()];
            Some(Frame::new(
                Kind::Ack,
                f.req_id,
                match &acks[..] {
                    [one] => one.encode(),
                    many => encode_acks(many),
                },
            ))
        }
    }

    async fn listen(nodes: Arc<Nodes>, i: usize) {
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = format!("tcp://{}", l.local_addr().unwrap());
        nodes.addrs.lock().push(at.parse().unwrap());
        tokio::spawn(async move {
            while let Ok((c, _)) = l.accept().await {
                c.set_nodelay(true).unwrap();
                let nodes = nodes.clone();
                let (mut r, w) = c.into_split();
                let w = Arc::new(tokio::sync::Mutex::new(w));
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = crate::rpc::read_frame(&mut r, &mut buf).await {
                        let (nodes, w) = (nodes.clone(), w.clone());
                        let answered = async move {
                            let said = match f.kind {
                                Kind::Hello => {
                                    let p = Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes());
                                    Some(Frame::new(Kind::Ack, f.req_id, p))
                                }
                                _ => nodes.answer(i, f).await,
                            };
                            let mut out = bytes::BytesMut::new();
                            let Some(said) = said else { return };
                            said.encode_into(&mut out);
                            let _ = w.lock().await.write_all(&out).await;
                        };
                        tokio::spawn(answered);
                    }
                });
            }
        });
    }

    /// The nodes of `world` and a client of them, a connection open to each, that never hedges:
    /// what goes to a second node is a move's.
    async fn run(world: World) -> (Arc<Nodes>, Arc<MeshClient>) {
        let n = world.before.len();
        let nodes = Arc::new(Nodes {
            world,
            began: Default::default(),
            seen: Default::default(),
            addrs: Default::default(),
        });
        for i in 0..n {
            listen(nodes.clone(), i).await;
        }
        let addrs = nodes.addrs.lock().clone();
        let mut client = MeshClient::new(addrs, String::new()).unwrap();
        let c = Arc::get_mut(&mut client).unwrap();
        c.hedge_after = Duration::from_secs(3600);
        c.rpc_timeout = Duration::from_secs(60);
        for i in 0..n {
            client.link(i).await.unwrap();
        }
        *nodes.began.lock() = Some(crate::clock::tokio_now());
        (nodes, client)
    }

    fn batch(seq: u64) -> Bytes {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(0, &b"x"[..])]).unwrap()
    }

    const FOLLOWS_0: Is = Is {
        frozen: false,
        follows: Some((Some(0), 1)),
    };

    fn world(before: Vec<Is>) -> World {
        World {
            after: before.clone(),
            before,
            turn: 0,
            acks: None,
            others_ack: true,
        }
    }

    /// When (ms) which node was sent something.
    type Times = Vec<(u64, usize)>;

    /// What the reference expects by `until`: the questions (time, node), and the appends'.
    fn reference(w: &World, until: u64) -> (Times, Times) {
        let n = w.before.len();
        let (mut asked, mut sent) = (vec![], vec![(0, 0)]);
        let (mut home, mut since) = (0, 0);
        // nodes left, not heard since; until when no leader is asked for
        let (mut left, mut leaderless) = (vec![false; n], false);
        // a round of asking: when the next is due, the wait before it, whom beside the home
        struct Round {
            next: u64,
            pause: u64,
            other: usize,
        }
        let mut round: Option<Round> = None;
        // the questions not answered yet; the home's oldest, and what it said last; the newest named
        let mut open: Vec<(usize, usize)> = vec![];
        let mut rounds = 0; // (a question is of its asking: another does not hear its answer)
        let mut home_asked: Option<u64> = None;
        let mut home_says: Option<(Option<usize>, u64)> = None;
        let mut named: Option<(usize, u64)> = None;
        let (mut led, mut none) = (false, false);
        for t in 0..until {
            if sent
                .iter()
                .any(|&(at, i)| w.acks(i, at).is_some_and(|a| a <= t))
            {
                break; // Ack
            }
            if round.is_none() && !leaderless && t >= since + 50 {
                round = Some(Round {
                    next: t,
                    pause: 25,
                    other: home,
                });
                (home_asked, home_says) = (None, None);
                (led, none) = (false, false);
                rounds += 1;
            }
            while let Some(r) = &mut round {
                // HomeSays, OtherSays
                let (says, still): (Vec<_>, _) = open.iter().partition(|q| !w.is(q.0, t).frozen);
                open = still;
                let mut heard = false;
                for (i, of) in says {
                    left[i] = false;
                    if of != rounds {
                        continue;
                    }
                    heard = true;
                    let f = w.is(i, t).follows;
                    led |= f.is_some();
                    if i == home {
                        (home_asked, home_says) = (None, f);
                    } else if let Some((l, term)) = f {
                        if let Some(l) = l
                            && named.is_none_or(|n| n.1 < term)
                        {
                            named = Some((l, term));
                        }
                    } else {
                        none = true;
                    }
                }
                // Decide
                // (looked at as an answer comes, the home's time is up, or the round's)
                let known = home_asked.is_none_or(|a| t >= a + 25);
                let due = heard || t >= r.next || home_asked.is_some_and(|a| t == a + 25);
                let silent = home_asked.is_some();
                if let Some((to, term)) = named
                    && known
                    && due
                    && to != home
                    && !left[to]
                    && (silent
                        || match home_says {
                            None | Some((None, _)) => true,
                            Some((_, its)) => its < term,
                        })
                {
                    left[home] = true;
                    (home, since, round) = (to, t, None);
                    if !sent.iter().any(|s: &(u64, usize)| s.1 == to) {
                        sent.push((t, to));
                    }
                    break;
                }
                // Ask
                if t < r.next {
                    break;
                }
                if none && !led {
                    (round, leaderless) = (None, true);
                    break;
                }
                let late = t - (since + 50);
                r.pause = if late < 200 {
                    25
                } else {
                    (2 * r.pause).min(400)
                };
                r.next = t + r.pause;
                named = None;
                if !open.contains(&(home, rounds)) {
                    home_asked = home_asked.or(Some(t));
                    open.push((home, rounds));
                    asked.push((t, home));
                }
                r.other = (r.other + 1) % n;
                if r.other == home {
                    r.other = (r.other + 1) % n;
                }
                open.push((r.other, rounds));
                asked.push((t, r.other));
            }
        }
        (asked, sent)
    }

    /// Each node was sent as much, at about the times it should have been.
    fn near(got: &[(u64, usize)], want: &[(u64, usize)]) -> bool {
        let of = |all: &[(u64, usize)], n| -> Vec<u64> {
            all.iter().filter(|x| x.1 == n).map(|x| x.0).collect()
        };
        (0..4).all(|n| {
            let (got, want) = (of(got, n), of(want, n));
            got.len() == want.len() && got.iter().zip(want).all(|(g, w)| g.abs_diff(w) <= 12)
        })
    }

    fn worlds() -> impl Strategy<Value = World> {
        // (a term has one leader, whoever names it)
        let of_terms = (2usize..5).prop_flat_map(|n| (Just(n), prop::array::uniform4(0..n)));
        of_terms.prop_flat_map(|(n, leads)| {
            let follows = prop_oneof![
                8 => (prop::bool::weighted(0.85), 1u64..4)
                    .prop_map(move |(any, term)| Some((any.then_some(leads[term as usize]), term))),
                1 => Just(None),
            ];
            let is = (prop::bool::weighted(0.3), follows)
                .prop_map(|(frozen, follows)| Is { frozen, follows });
            let nodes = prop::collection::vec(is, n);
            // (between two rounds: what a node says as a round begins is anyone's)
            let turn = (0u64..20).prop_map(|k| 8 + 25 * k);
            let acks = prop::option::weighted(0.2, (0u64..20).prop_map(|k| 12 + 25 * k));
            (nodes.clone(), nodes, turn, acks).prop_map(|(before, after, turn, acks)| World {
                before,
                after,
                turn,
                acks,
                others_ack: false,
            })
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 256, ..ProptestConfig::default() })]

        /// Why: the model says which moves keep the promises (Once, Ends, Back), and holds of the
        /// code only if the code takes its steps: whom it asks, when, and what it does with each
        /// answer, however the nodes freeze, wake and change whom they follow.
        #[test]
        fn a_client_asks_and_moves_as_the_model_does(w in worlds()) {
            let (asked, sent) = reference(&w, 700);
            // (a node that wakes, or acknowledges, as a round begins may be just before it or just
            // after: such a world says nothing)
            for (turn, acks) in [(-6, 0), (6, 0), (0, -6), (0, 6)] {
                let by = |t: u64, d: i64| t.saturating_add_signed(d);
                let (turn, acks) = (by(w.turn, turn), w.acks.map(|a| by(a, acks)));
                let other = reference(&World { turn, acks, ..w.clone() }, 700);
                prop_assume!(near(&other.0, &asked) && near(&other.1, &sent));
            }
            paused().block_on(async {
                let (nodes, client) = run(w).await;
                let b = batch(0);
                let _ = tokio::time::timeout(Duration::from_millis(700), client.append(0, &b, 1)).await;
                let seen = nodes.asked();
                prop_assert!(near(&seen, &asked), "asked {seen:?}, the reference {asked:?}");
                let got: Vec<_> = (nodes.seen.lock().iter())
                    .filter(|s| s.2.is_some())
                    .map(|s| (s.0, s.1))
                    .collect();
                prop_assert!(near(&got, &sent), "sent {got:?}, the reference {sent:?}");
                Ok(())
            })?;
        }
    }

    /// Why: a home that freezes used to hold every append of every writer for the client's
    /// timeout, though another node leads by then. They all move together: in their order, the
    /// same bytes, with one question to each node, not one an append; and those after them go to
    /// the new home at once.
    #[test]
    fn everything_a_frozen_home_left_unanswered_moves_in_its_order_and_later_appends_follow() {
        paused().block_on(async {
            let frozen = Is {
                frozen: true,
                ..FOLLOWS_0
            };
            let new = Is {
                frozen: false,
                follows: Some((Some(1), 2)),
            };
            let (nodes, client) = run(world(vec![frozen, new, new])).await;
            let batches: Vec<_> = (0..12).map(batch).collect();
            let mut out = vec![];
            for b in &batches {
                let first = client.start_append(&[0, 1, 2], b, 1).await;
                let (client, b) = (client.clone(), b.clone());
                out.push(tokio::spawn(async move {
                    client.append_started(&[0, 1, 2], &b, 1, first).await.0
                }));
            }
            for a in out {
                let r = a.await.unwrap().unwrap();
                assert_eq!((r.node, r.attempts), (1, 2));
            }
            assert!(nodes.now() < 100, "moved after {} ms", nodes.now());
            assert_eq!(nodes.sent(1), batches);
            assert_eq!(nodes.sent(2), [] as [Bytes; 0]);
            assert_eq!(nodes.asked().len(), 2, "{:?}", nodes.asked());
            let t = nodes.now();
            let r = client.append(0, &batch(12), 1).await.unwrap();
            assert_eq!((r.node, r.attempts), (1, 1));
            assert!(nodes.now() - t < 10, "sent to the home left first");
        });
    }

    /// Why: a leader that is slow, or busy, still answers whom it follows: its appends are not
    /// sent twice, or a cluster under load would be given more of it.
    #[test]
    fn a_slow_leader_that_answers_keeps_its_appends() {
        paused().block_on(async {
            let mut w = world(vec![FOLLOWS_0; 3]);
            w.acks = Some(74);
            let (nodes, client) = run(w).await;
            let r = client.append(0, &batch(0), 1).await.unwrap();
            assert_eq!((r.node, r.attempts), (0, 1));
            tokio::time::sleep(Duration::from_millis(500)).await;
            let others = [nodes.sent(1), nodes.sent(2)].concat();
            assert_eq!(others, [] as [Bytes; 0]);
            assert_eq!(nodes.asked().len(), 2, "two small requests alone");
        });
    }

    /// Why: a cluster with no single leader leaves the field out, and its clients must do as they
    /// did: no move, whatever the home does, and no more than the one question in a long while.
    #[test]
    fn a_cluster_whose_nodes_name_no_leader_is_asked_once_and_its_appends_stay() {
        paused().block_on(async {
            let none = |frozen| Is {
                frozen,
                follows: None,
            };
            let mut w = world(vec![none(true), none(false), none(false)]);
            w.acks = Some(9_000);
            let (nodes, client) = run(w).await;
            let r = client.append(0, &batch(0), 1).await.unwrap();
            assert_eq!((r.node, r.attempts), (0, 1));
            let _ =
                tokio::time::timeout(Duration::from_millis(900), client.append(0, &batch(1), 1))
                    .await;
            assert_eq!(nodes.asked().len(), 2, "{:?}", nodes.asked());
            // (and is asked again after it: its nodes may elect one by then)
            tokio::time::sleep(LEADERLESS).await;
            assert_eq!(nodes.asked().len(), 2);
        });
    }

    /// Why: a large append is on its way for longer: its bytes at 4 MB/s are its own time, not
    /// the node's silence.
    #[test]
    fn an_append_is_late_after_50_ms_and_its_bytes() {
        let t = crate::clock::tokio_now();
        assert_eq!(late_at(t, 0) - t, Duration::from_millis(50));
        assert_eq!(late_at(t, 4_000_000) - t, Duration::from_millis(1050));
    }

    /// Why: a leader the client was not given an address of is learnt from the answer, as a
    /// stream's nodes are; one whose name is in no list, or cannot be dialled, is no home.
    #[test]
    fn a_leader_the_client_was_not_given_is_learnt_and_one_unreachable_is_not_moved_to() {
        paused().block_on(async {
            let frozen = Is {
                frozen: true,
                ..FOLLOWS_0
            };
            for (leader, moves) in [(2, true), (7, false)] {
                let new = Is {
                    frozen: false,
                    follows: Some((Some(leader), 2)),
                };
                let (nodes, _) = run(world(vec![frozen, new, new])).await;
                let two = nodes.addrs.lock()[..2].to_vec();
                let mut client = MeshClient::new(two, String::new()).unwrap();
                let c = Arc::get_mut(&mut client).unwrap();
                (c.hedge_after, c.append_deadline) =
                    (Duration::from_secs(60), Duration::from_secs(1));
                let r = client.append(0, &batch(0), 1).await;
                assert_eq!(r.ok().map(|r| r.node), moves.then_some(2));
                assert_eq!(nodes.sent(2).len(), moves as usize);
            }
        });
    }
}

/// The rule for any answers (`leaves`).
#[cfg(kani)]
mod proofs {
    use super::*;

    #[kani::proof]
    fn a_home_is_left_exactly_when_it_says_nothing_follows_nobody_or_an_older_term() {
        let (leader, its, term): (Option<u32>, u64, u64) = kani::any();
        assert!(leaves(None, term));
        let left = leaves(Some(Follows { leader, term: its }), term);
        assert_eq!(left, leader.is_none() || its < term);
    }
}
