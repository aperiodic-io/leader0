//! A client moves its appends off a node that stops answering, to the leader that another node
//! names (`ControlResp::Nodes::follows`): the Follow model (crates/models/src/follow.rs), whose
//! rules and steps the comments name. The other SDKs do the same (clients/ARCHITECTURE.md, R21).
//!
//! An append its home left unanswered for `LATE` sets off a round of asking (`Follower::watch`,
//! the model's Ask), one for all that waits on that connection: the home, and one other node, are
//! asked whom they follow; again every `AGAIN` of the next node in turn, until the home answers
//! its appends or is left. A cluster whose nodes name no leader is left as it is: a round
//! that finds a node so, with none that names one or would, is the last for `LEADERLESS`.

use super::*;
use std::collections::{BTreeMap, HashSet};
use std::sync::{Weak, atomic::AtomicBool};
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// How long an append is out unanswered before its node, and another, are asked whom they
/// follow: this, and its bytes on top (`rpc::deadline`).
const LATE: Duration = Duration::from_millis(50);
/// How long (ms) the home is given to answer whom it follows, before it is taken for silent.
const ANSWERS: i64 = 25;
/// How long (ms) after one round of asking the next begins, while the oldest append is late by
/// less than `OFTEN`; from then on twice as long each time, to `SELDOM`.
const AGAIN: i64 = 25;
const OFTEN: i64 = 200;
const SELDOM: i64 = 400;
/// How long a cluster whose nodes named no leader is not asked again.
const LEADERLESS: Duration = Duration::from_secs(10);
/// How long the appends pass over a node the client moved off that says nothing. (It is no home
/// until it speaks, however long; but one that has nothing to say is not lost to the appends that
/// find no other.)
const SHUNNED: Duration = Duration::from_millis(1500);

/// Whom a node says it follows: the leader by its index here (None: nobody, or one it does not
/// say where to find), and the term.
type Said = (Option<usize>, u64);

/// Whether a client leaves its home for the leader another node names, of `term`: the home is
/// silent or says nothing (None; rule `silent`), follows nobody (rule `nobody`), or follows a
/// leader of an older term (rule `newer`). One that follows a leader as new keeps its appends,
/// however slow (rule `by_term`; invariant Once).
fn leaves(home: Option<Said>, term: u64) -> bool {
    home.is_none_or(|(leader, its)| leader.is_none() || its < term)
}

/// When an append of `bytes` sent at `since` is late.
fn late_at(since: Instant, bytes: usize) -> Instant {
    since + crate::rpc::deadline(LATE, bytes)
}

/// The asking of one home, a round at a time, with no clock and no connection of its own: whom to
/// ask, what they said, and where to move. Times are ms on any one clock. Every SDK has it, held
/// to the runs of clients/conformance/follow.json.
struct Asking {
    home: usize,
    other: usize,
    /// When the next round begins, and how long after the last one that was.
    round: i64,
    pause: i64,
    /// The home (the model's `home_said`): its oldest question unanswered, whether one is on its
    /// way, and what it said last.
    asked: Option<i64>,
    out: bool,
    said: Option<Said>,
    /// The newest leader another named in this round, and its term (`other_said`).
    named: Option<(usize, u64)>,
    /// A node said that it follows a leader, or nobody; one left the field out.
    led: bool,
    none: bool,
}

impl Asking {
    fn new(home: usize) -> Asking {
        Asking {
            home,
            other: home,
            round: 0,
            pause: AGAIN,
            asked: None,
            out: false,
            said: None,
            named: None,
            led: false,
            none: false,
        }
    }

    /// The rounds so far found a cluster whose nodes name no leader.
    fn leaderless(&self) -> bool {
        self.none && !self.led
    }

    /// Ask: a round begins at `now`, the oldest append late since `late`. The nodes asked: the
    /// home, unless a question to it is on its way, and one other of the `n`, the next in turn,
    /// those that are not `up` last.
    fn next(&mut self, now: i64, late: i64, n: usize, up: impl Fn(usize) -> bool) -> (bool, usize) {
        let home = !self.out;
        if home {
            (self.asked, self.out) = (self.asked.or(Some(now)), true);
        }
        // (what one said in a round before is old by now)
        self.named = None;
        let others = || {
            (1..=n)
                .map(|k| turn(self.other, k, n))
                .filter(|&i| i != self.home)
        };
        let next = others().find(|&i| up(i)).or_else(|| others().next());
        self.other = next.expect("a node beside the home");
        self.pause = match now - late < OFTEN {
            true => AGAIN,
            false => (2 * self.pause).min(SELDOM),
        };
        self.round = now + self.pause;
        (home, self.other)
    }

    /// HomeSays, OtherSays: node `i` answered its question (None: it did not), with whom it
    /// follows (None: it leaves the field out).
    fn said(&mut self, i: usize, said: Option<Option<Said>>) {
        self.led |= matches!(said, Some(Some(_)));
        self.none |= matches!(said, Some(None));
        match (i == self.home, said) {
            // (asked again by the next round, silent since the first)
            (true, None) => self.out = false,
            (true, Some(s)) => (self.asked, self.out, self.said) = (None, false, s),
            (false, Some(Some((Some(to), term)))) if self.named.is_none_or(|n| n.1 < term) => {
                self.named = Some((to, term))
            }
            _ => {}
        }
    }

    /// Decide: the node to move to at `now`.
    fn to(&self, now: i64) -> Option<usize> {
        let (to, term) = self.named?;
        let home = match self.asked {
            Some(t) if now < t + ANSWERS => return None, // (it has time yet)
            // (it named a better one than that before it fell silent: the other is behind)
            Some(_) if self.said.is_some_and(|s| s.1 > term) => return None,
            Some(_) => None,
            None => self.said,
        };
        (to != self.home && leaves(home, term)).then_some(to)
    }

    /// When there is something to do though no node says a thing: the home's time to answer is
    /// over, or the round is.
    fn wake(&self, now: i64) -> i64 {
        let silent = self.asked.map(|t| t + ANSWERS).filter(|&t| t > now);
        silent.map_or(self.round, |t| t.min(self.round))
    }
}

/// A move of an append's home: the node that is its home now, and the attempt started there.
pub(super) type Moved = (usize, JoinHandle<Attempt>);

/// Where an append hears of the moves of its home (`Follower::moves`).
#[derive(Default)]
pub(super) struct Desk {
    moved: parking_lot::Mutex<Vec<Moved>>,
    pub(super) bell: tokio::sync::Notify,
    /// The append has its outcome, or waits for no more than what is out: nothing of it is sent.
    closed: AtomicBool,
}

impl Desk {
    /// The moves since the last call.
    pub(super) fn take(&self) -> Vec<Moved> {
        std::mem::take(&mut self.moved.lock())
    }

    /// No move is made of the append after this: the moves since the last `take`.
    pub(super) fn close(&self) -> Vec<Moved> {
        let mut moved = self.moved.lock();
        self.closed.store(true, Ordering::Relaxed);
        std::mem::take(&mut moved)
    }
}

/// An append's desk while its caller waits for its outcome.
pub(super) struct Waits(pub(super) Arc<Desk>);

impl Drop for Waits {
    fn drop(&mut self) {
        self.0.closed.store(true, Ordering::Relaxed);
    }
}

/// An append a node was sent and has not answered.
struct Out {
    desk: Arc<Desk>,
    body: Bytes,
    since: Instant,
    /// It moved to another home.
    moved: bool,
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
        let moved = false;
        self.out.insert(
            id,
            Out {
                desk,
                body,
                since,
                moved,
            },
        );
        id
    }

    pub(super) fn answered(&mut self, id: u64) {
        self.out.remove(&id);
    }

    /// Those whose home this is, and whose outcome is waited for.
    fn waited_for(&self) -> impl Iterator<Item = &Out> {
        (self.out.values()).filter(|o| !o.moved && !o.desk.closed.load(Ordering::Relaxed))
    }

    /// Their home is another from now on: the desk and the body of each.
    fn leave(&mut self) -> Vec<(Arc<Desk>, Bytes)> {
        let left = self.waited_for().map(|o| (o.desk.clone(), o.body.clone()));
        let left = left.collect();
        self.out.values_mut().for_each(|o| o.moved = true);
        left
    }

    /// Those of `desks` that are among them, each given its time there anew.
    fn anew(&mut self, desks: &HashSet<*const Desk>) -> HashSet<*const Desk> {
        let now = crate::clock::tokio_now();
        let its = |o: &mut Out| {
            let at = Arc::as_ptr(&o.desk);
            desks.contains(&at).then(|| {
                (o.since, o.moved) = (now, false);
                at
            })
        };
        self.out.values_mut().filter_map(its).collect()
    }

    /// When the oldest append that is waited for was late, or will be; and a body of theirs.
    fn late(&self) -> Option<(Instant, Bytes)> {
        let late = |o: &&Out| late_at(o.since, o.body.len());
        let first = self.waited_for().min_by_key(late)?;
        Some((late(&first), first.body.clone()))
    }
}

/// What a client moved off (`Link::left`): the connection it had, how much that had said, and when.
pub(super) struct Left {
    c: Weak<RpcClient>,
    heard: u64,
    at: Instant,
}

/// Follows the leader for one home (`MeshClient::follower`): what it needs of its client.
pub(super) struct Follower {
    pub(super) links: Arc<parking_lot::RwLock<Vec<Arc<Link>>>>,
    pub(super) follow: Arc<Following>,
    pub(super) token: String,
    pub(super) timeout: Duration,
    pub(super) window: usize,
    pub(super) home: usize,
}

/// What the followers of one client share.
#[derive(Default)]
pub(super) struct Following {
    /// Until when no node is asked whom it follows: none names a leader.
    leaderless: parking_lot::Mutex<Option<Instant>>,
    /// Held by the one move at a time: a move holds two links.
    moving: parking_lot::Mutex<()>,
}

/// A leader the client was not given stands for itself as this and its place among those
/// (`Follower::ask_around`), until it is moved to.
const STRANGER: usize = usize::MAX / 2;

impl Follower {
    /// Watches the home's appends from here on, if nothing does yet: one task a link, not one an
    /// append, while any is unanswered.
    pub(super) fn watch(self, home: &Arc<Link>) {
        if self.links.read().len() < 2 || home.watched.swap(true, Ordering::AcqRel) {
            return;
        }
        let home = home.clone();
        tokio::spawn(async move {
            loop {
                let first = {
                    let out = home.unanswered.lock();
                    let first = out.late();
                    if first.is_none() {
                        // (one queued after this finds it unwatched)
                        home.watched.store(false, Ordering::Release);
                    }
                    first
                };
                let now = crate::clock::tokio_now();
                match first {
                    None => return,
                    Some((late, _)) if late > now => tokio::time::sleep_until(late).await,
                    Some((_, body)) => {
                        if (*self.follow.leaderless.lock()).is_none_or(|t| now >= t) {
                            self.ask_around(&home, &body).await;
                        }
                        tokio::time::sleep(LATE).await;
                    }
                }
            }
        });
    }

    /// Asks node `i` whom it follows, from now on: its answer, or None if it gives none.
    fn ask(&self, i: usize, question: &Bytes) -> JoinHandle<(usize, Option<ControlResp>)> {
        let link = self.links.read()[i].clone();
        let (token, t, question) = (self.token.clone(), self.timeout, question.clone());
        tokio::spawn(async move {
            let said = async {
                let c = link.conn(&token, t, true).await?;
                link.ask(&c, Kind::Control, question, t).await
            };
            // (an answer that says nothing of a leader, a refusal too, leaves the field out)
            let none = ControlResp::Nodes {
                nodes: vec![],
                dedup: None,
                earlier: 0,
                follows: None,
            };
            (
                i,
                said.await.ok().map(|f| control_answer(f).unwrap_or(none)),
            )
        })
    }

    /// Whom node `i` says it follows (`Asking::said`): the leader by its index here, or by its
    /// place among the `strangers`, the client was not given.
    fn whom(&self, i: usize, r: ControlResp, strangers: &mut Vec<Addr>) -> Option<Said> {
        let (nodes, f) = match r {
            ControlResp::Nodes {
                nodes,
                follows: Some(f),
                ..
            } => (nodes, f),
            _ => return None,
        };
        let at = nodes.iter().find(|m| Some(m.id) == f.leader).and_then(|m| {
            if m.addr.is_empty() {
                return Some(i); // (the node itself, under its config's list)
            }
            let addr: Addr = m.addr.parse().ok()?;
            let known = self.links.read().iter().position(|l| l.addr == addr);
            known.or_else(|| {
                let at = strangers.iter().position(|a| *a == addr);
                Some(
                    STRANGER
                        + at.unwrap_or_else(|| {
                            strangers.push(addr);
                            strangers.len() - 1
                        }),
                )
            })
        });
        Some((at, f.term))
    }

    /// Asks the home and the others whom they follow, a round at a time, until the home answers
    /// its appends, or they moved, or no node names a leader. The nodes are asked of the stream of
    /// an append of theirs (`body`), which the token may write.
    async fn ask_around(&self, home: &Arc<Link>, body: &Bytes) {
        let stream = Batch::stream_of(&body[1..]).and_then(|s| std::str::from_utf8(s).ok());
        let stream = stream.unwrap_or_default().into();
        let question = serde_json::to_vec(&Control::Nodes { stream }).expect("a question encodes");
        let question = Bytes::from(question);
        let began = crate::clock::tokio_now();
        let ms = |t: Instant| match t.checked_duration_since(began) {
            Some(d) => d.as_millis() as i64,
            None => -((began - t).as_millis() as i64),
        };
        let mut out =
            futures::stream::FuturesUnordered::<JoinHandle<(usize, Option<ControlResp>)>>::new();
        let (mut a, mut strangers) = (Asking::new(self.home), vec![]);
        loop {
            // (a whole round, so that whose answer comes first is no matter)
            let t = crate::clock::tokio_now();
            if a.leaderless() {
                *self.follow.leaderless.lock() = Some(t + LEADERLESS);
                return;
            }
            let late = home.unanswered.lock().late().map(|l| l.0);
            let Some(late) = late.filter(|&l| l <= t) else {
                // (the home answers its appends, or others have. What was asked is heard all the
                // same, or a cluster that names no leader, slower than `LATE`, would be asked
                // with every append)
                if a.led || out.is_empty() {
                    return;
                }
                tokio::select! {
                    Some(Ok((i, r))) = out.next() => {
                        a.said(i, r.map(|r| self.whom(i, r, &mut strangers)));
                    }
                    _ = tokio::time::sleep(LATE) => {}
                }
                continue;
            };
            let links = self.links.read().clone();
            let (ask_home, other) = a.next(ms(t), ms(late), links.len(), |i| !links[i].failed());
            if ask_home {
                out.push(self.ask(self.home, &question));
            }
            out.push(self.ask(other, &question));
            loop {
                if let Some(to) = a.to(ms(crate::clock::tokio_now()))
                    && self.moves(home, to, &strangers).await
                {
                    return;
                }
                let now = ms(crate::clock::tokio_now());
                if now >= a.round {
                    break;
                }
                let wake = began + Duration::from_millis(a.wake(now) as u64);
                tokio::select! {
                    Some(Ok((i, r))) = out.next() => {
                        a.said(i, r.map(|r| self.whom(i, r, &mut strangers)));
                    }
                    _ = tokio::time::sleep_until(wake) => {}
                }
            }
        }
    }

    /// The move (the model's Decide): node `to` is the home from now on, of every writer whose
    /// home this was, and is sent what this one has not answered, in its order, the very bytes,
    /// beside the attempts this one still has: the first answer settles each, as with a hedge
    /// (client/MC_hedge). Not to a node that was left itself and has said nothing since (rule
    /// `heard`), nor to one that cannot be reached. Whether the asking is over.
    async fn moves(&self, home: &Arc<Link>, to: usize, strangers: &[Addr]) -> bool {
        let link = match to >= STRANGER {
            true => Link::new(strangers[to - STRANGER].clone()),
            false => self.links.read()[to].clone(),
        };
        if link.left_silent() {
            return false;
        }
        // (not a dial's whole timeout: the home may answer meanwhile, or another be named)
        let soon = Duration::from_millis(SELDOM as u64);
        let reached = tokio::time::timeout(soon, link.conn(&self.token, self.timeout, true));
        let Ok(Ok(c)) = reached.await else {
            return false;
        };
        let to = match to >= STRANGER {
            true => {
                let mut links = self.links.write();
                if links.iter().any(|l| l.addr == link.addr) {
                    return false; // (learnt meanwhile: named again, by its index)
                }
                links.push(link.clone());
                links.len() - 1
            }
            false => to,
        };
        // (both held, so that nothing queued meanwhile goes ahead of what moves, or stays behind:
        // a writer's batches keep their order)
        let _one = self.follow.moving.lock();
        let _from = home.waiting.lock();
        let mut there = link.waiting.lock();
        let out = home.unanswered.lock().leave();
        if out.is_empty() {
            return true; // (settled meanwhile: nothing to move for)
        }
        home.leave(to);
        link.moved.store(STAYS, Ordering::Release);
        *link.left.lock() = None;
        // (one on its way there already is not sent twice)
        let desks = out.iter().map(|(d, _)| Arc::as_ptr(d)).collect();
        let has = link.unanswered.lock().anew(&desks);
        for (desk, body) in out {
            let mut moved = desk.moved.lock();
            if has.contains(&Arc::as_ptr(&desk)) || desk.closed.load(Ordering::Relaxed) {
                continue;
            }
            let answer = link.push(&mut there, &c, body, self.window, self.timeout, &desk);
            moved.push((to, tokio::spawn(async move { Attempt::Ok(answer.await) })));
            desk.bell.notify_one();
        }
        drop(there);
        Follower {
            links: self.links.clone(),
            follow: self.follow.clone(),
            token: self.token.clone(),
            home: to,
            ..*self
        }
        .watch(&link);
        true
    }
}

/// `Link::moved` of a node that is its own home.
pub(super) const STAYS: usize = usize::MAX;

impl Link {
    /// Its appends go to node `to` from now on.
    fn leave(&self, to: usize) {
        let left = |c: &Arc<RpcClient>| Left {
            c: Arc::downgrade(c),
            heard: c.heard(),
            at: crate::clock::tokio_now(),
        };
        // (its own statement: `left_silent` takes `left`, then `conn`, so not both held here)
        let left = self.conn.lock().as_ref().map(left);
        *self.left.lock() = left;
        self.moved.store(to, Ordering::Release);
    }

    /// The client moved off this node, and has heard nothing from it since: it is no home again
    /// until then (rule `heard`). One whose connection went is dialled first, and its hello heard.
    fn left_silent(&self) -> bool {
        let left = self.left.lock();
        left.as_ref().is_some_and(|l| {
            let same = |x: &Arc<RpcClient>| {
                std::ptr::eq(l.c.as_ptr(), Arc::as_ptr(x)) && x.heard() == l.heard && !x.is_closed()
            };
            self.conn.lock().as_ref().is_some_and(same)
        })
    }

    /// The client moved off this node a moment ago, and it says nothing: no append goes to it.
    pub(super) fn shunned(&self) -> bool {
        let at = self.left.lock().as_ref().map(|l| l.at);
        at.is_some_and(|at| crate::clock::tokio_now() < at + SHUNNED) && self.left_silent()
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

    /// What follows the leader for the appends of node `home`.
    pub(super) fn follower(&self, home: usize) -> Follower {
        Follower {
            links: self.links.clone(),
            follow: self.follow.clone(),
            token: self.token.clone(),
            timeout: self.rpc_timeout,
            window: self.append_window,
            home,
        }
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
        /// Node 1 does not know what became of an append.
        unsure: bool,
        /// How long (ms) every answer is on its way.
        delay: u64,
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

        /// Notes a frame as it is read, in its order.
        fn saw(&self, node: usize, f: &Frame) {
            let parts = match f.kind {
                Kind::Append => vec![f.body.clone()],
                Kind::AppendMany => decode_append_many(f.body.clone()).unwrap(),
                Kind::Control => {
                    self.seen.lock().push((self.now(), node, None));
                    return;
                }
                _ => return,
            };
            for p in parts {
                let batch = decode_append(p).unwrap().1;
                self.seen.lock().push((self.now(), node, Some(batch)));
            }
        }

        async fn answer(&self, node: usize, f: Frame) -> Option<Frame> {
            let t = self.now();
            if f.kind == Kind::Control {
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
            let at = self.world.acks(node, t)?;
            tokio::time::sleep(Duration::from_millis(at - t)).await;
            let ack = Ack {
                status: match self.world.unsure && node == 1 {
                    true => AckStatus::Unknown,
                    false => AckStatus::Ok,
                },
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
                        nodes.saw(i, &f);
                        let answered = async move {
                            let said = match f.kind {
                                Kind::Hello => {
                                    let p = Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes());
                                    Some(Frame::new(Kind::Ack, f.req_id, p))
                                }
                                _ => nodes.answer(i, f).await,
                            };
                            tokio::time::sleep(Duration::from_millis(nodes.world.delay)).await;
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
            unsure: false,
            delay: 0,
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
                    none |= f.is_none();
                    if i == home {
                        (home_asked, home_says) = (None, f);
                    } else if let Some((Some(l), term)) = f
                        && named.is_none_or(|n| n.1 < term)
                    {
                        named = Some((l, term));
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
                    && !(silent && home_says.is_some_and(|h| h.1 > term))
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
                unsure: false,
                delay: 0,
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
            // (the others are behind: they name the leader of the term before)
            let behind = Is {
                frozen: false,
                follows: Some((Some(2), 0)),
            };
            let mut w = world(vec![FOLLOWS_0, behind, behind]);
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
            let (nodes, client) = run(world(vec![none(true), none(false), none(false)])).await;
            for (seq, asked) in [(0, 2), (1, 2), (2, 4)] {
                let b = batch(seq);
                let late = client.append(0, &b, 1);
                let r = tokio::time::timeout(Duration::from_millis(900), late).await;
                assert!(r.is_err(), "{r:?}");
                assert_eq!(nodes.asked().len(), asked, "{:?}", nodes.asked());
                if seq == 1 {
                    // (asked again after it: its nodes may elect one by then)
                    tokio::time::sleep(LEADERLESS).await;
                }
            }
            assert_eq!([nodes.sent(1), nodes.sent(2)].concat(), [] as [Bytes; 0]);
        });
    }

    /// Why: a cluster with no leader that is slow to answer, by more than an append is given, was
    /// asked anew with every append of a writer that sends one at a time: what it says is heard,
    /// though the append it was asked for is acknowledged first.
    #[test]
    fn a_far_cluster_that_names_no_leader_is_asked_once_not_with_every_append() {
        paused().block_on(async {
            let none = Is {
                frozen: false,
                follows: None,
            };
            let mut w = world(vec![none; 3]);
            (w.acks, w.delay) = (Some(0), 70);
            let (nodes, client) = run(w).await;
            for seq in 0..20 {
                client.append(0, &batch(seq), 1).await.unwrap();
            }
            assert!(nodes.asked().len() <= 4, "{:?}", nodes.asked());
        });
    }

    /// Why: a refusal says that nothing of the batch is stored, and a producer sends its events
    /// again. One that comes from the home as the append moves must wait for the copy the move
    /// sent: whichever says it is stored is believed, and none that began is left out.
    #[test]
    fn a_refusal_as_the_append_moves_waits_for_the_copy_the_move_sent() {
        paused().block_on(async {
            let (_, client) = run(world(vec![FOLLOWS_0; 2])).await;
            let ack = |status| Ack {
                status,
                copies: 1,
                nodes: vec![],
                crc: 0,
            };
            for copy in [AckStatus::Ok, AckStatus::Rejected] {
                let desk = Arc::<Desk>::default();
                let at_home = desk.clone();
                // (the move is made just before the home's answer is taken)
                let answer = tokio::spawn(async move {
                    let copy = async move {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        Ok(Ok(ack(copy)))
                    };
                    at_home.moved.lock().push((1, tokio::spawn(copy)));
                    Ok(Ok(ack(AckStatus::Rejected)))
                });
                let first = Some(Started {
                    node: 0,
                    answer,
                    desk: desk.clone(),
                });
                let b = batch(0);
                let r = client.append_started(&[0, 1], &b, 1, first).await.0;
                match copy {
                    AckStatus::Ok => assert_eq!(r.unwrap().node, 1),
                    _ => assert!(r.unwrap_err().is::<Refused>()),
                }
                // (and nothing moves once the append is told its outcome)
                assert!(desk.closed.load(Ordering::Relaxed));
            }
        });
    }

    /// Why: a writer's batches reach the new home in their order, those it sends as they move too:
    /// one that overtook the others would wait there for them, and one left behind for a second
    /// round of asking.
    #[test]
    fn appends_sent_as_the_others_move_keep_their_order_and_none_stays_behind() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let new = Is {
                frozen: false,
                follows: Some((Some(1), 2)),
            };
            let frozen = Is {
                frozen: true,
                ..FOLLOWS_0
            };
            let (nodes, client) = run(world(vec![frozen, new, new])).await;
            let (mut out, mut batches) = (vec![], vec![]);
            let began = crate::clock::now();
            while crate::clock::now() - began < Duration::from_millis(300) {
                let b = batch(batches.len() as u64);
                batches.push(b.clone());
                let first = client.start_append(&[0, 1, 2], &b, 1).await;
                assert!(first.is_some());
                let client = client.clone();
                out.push(tokio::spawn(async move {
                    client.append_started(&[0, 1, 2], &b, 1, first).await.0
                }));
                if batches.len().is_multiple_of(8) {
                    tokio::time::sleep(Duration::from_micros(300)).await;
                }
            }
            for a in out {
                assert_eq!(a.await.unwrap().unwrap().node, 1);
            }
            assert!(crate::clock::now() - began < Duration::from_millis(1200));
            assert!(nodes.sent(1) == batches, "out of order, or not all");
        });
    }

    /// Why: a node that names a leader at one unknown address after another must not grow the
    /// client's list of nodes, which every append falls back on.
    #[test]
    fn a_leader_that_cannot_be_reached_is_not_learnt() {
        paused().block_on(async {
            let frozen = Is {
                frozen: true,
                ..FOLLOWS_0
            };
            let away = Is {
                frozen: false,
                follows: Some((Some(3), 2)),
            };
            let (nodes, _) = run(world(vec![frozen, away, away, away])).await;
            // (a port that nothing listens on)
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let gone = format!("tcp://{}", l.local_addr().unwrap());
            drop(l);
            let three = nodes.addrs.lock()[..3].to_vec();
            nodes.addrs.lock()[3] = gone.parse().unwrap();
            let mut client = MeshClient::new(three, String::new()).unwrap();
            Arc::get_mut(&mut client).unwrap().hedge_after = Duration::from_secs(60);
            let b = batch(0);
            let late = client.append(0, &b, 1);
            let _ = tokio::time::timeout(Duration::from_millis(900), late).await;
            assert!(nodes.asked().len() > 4);
            assert_eq!(client.node_count(), 3);
        });
    }

    /// Why: every SDK takes the same steps: whom it asks and when, and when it moves, on the
    /// shared runs of clients/conformance/follow.json.
    #[test]
    fn asking_takes_the_steps_every_sdk_takes() {
        let runs = include_str!("../../../../clients/conformance/follow.json");
        let runs: Vec<serde_json::Value> = serde_json::from_str(runs).unwrap();
        let int = |v: &serde_json::Value| v.as_i64().unwrap();
        for r in &runs {
            let mut a = Asking::new(int(&r["home"]) as usize);
            for s in r["steps"].as_array().unwrap() {
                let (at, name) = (int(&s["at"]), format!("{}, {s}", r["name"]));
                if let Some(late) = s.get("late") {
                    let (home, other) = a.next(at, int(late), int(&r["nodes"]) as usize, |_| true);
                    let asks: Vec<_> = home.then_some(a.home).into_iter().chain([other]).collect();
                    assert_eq!(serde_json::json!(asks), s["ask"], "{name}");
                }
                if let Some(said) = s.get("said").and_then(|s| s.as_array()) {
                    let says = match &said[1..] {
                        [] => None,
                        [_] => Some(None),
                        [l, term] => Some(Some((
                            l.as_u64().map(|l| l as usize),
                            term.as_u64().unwrap(),
                        ))),
                        _ => unreachable!(),
                    };
                    a.said(int(&said[0]) as usize, says);
                }
                let to = s.get("to").and_then(|t| t.as_u64()).map(|t| t as usize);
                assert_eq!(a.to(at), to, "{name}");
                if let Some(wake) = s.get("wake") {
                    assert_eq!(a.wake(at), int(wake), "{name}");
                }
                assert_eq!(a.leaderless(), s.get("leaderless").is_some(), "{name}");
            }
        }
    }

    /// Why: the leader an append moved to may fail it, and the node it left may never answer: the
    /// append must not wait out that one's timeout, but goes on to the next node.
    #[test]
    fn an_append_the_new_home_does_not_settle_goes_on_to_the_next_node() {
        paused().block_on(async {
            let frozen = Is {
                frozen: true,
                ..FOLLOWS_0
            };
            let new = Is {
                frozen: false,
                follows: Some((Some(1), 2)),
            };
            let mut w = world(vec![frozen, new, new]);
            w.unsure = true;
            let (nodes, client) = run(w).await;
            let sent = client.append_started(&[0, 1, 2], &batch(0), 1, None).await;
            assert_eq!(sent.0.unwrap().node, 2);
            assert!(nodes.now() < 150, "after {} ms", nodes.now());
            assert_eq!(
                nodes.sent(1).len(),
                1,
                "sent again to the node that failed it"
            );
        });
    }

    /// Why: a node may be left again while an append asks whether it is passed over: the two take
    /// the same two locks, and in opposite orders they held each other, and every append, for good.
    #[test]
    fn a_node_is_left_again_while_it_is_asked_whether_it_is_silent() {
        paused().block_on(async {
            let (_nodes, client) = run(world(vec![FOLLOWS_0; 2])).await;
            let link = client.links.read()[0].clone();
            link.leave(1);
            let (done, all) = std::sync::mpsc::channel();
            for leaves in [true, false] {
                let (link, done) = (link.clone(), done.clone());
                std::thread::spawn(move || {
                    for _ in 0..200_000 {
                        match leaves {
                            true => link.leave(1),
                            false => assert!(link.left_silent()),
                        }
                    }
                    done.send(()).unwrap();
                });
            }
            for _ in 0..2 {
                all.recv_timeout(Duration::from_secs(20))
                    .expect("held each other");
            }
        });
    }

    /// Why: what a move was for may change as the leader is dialled: the appends may be settled,
    /// and the leader learnt by another. Nothing is sent, and no node is listed twice.
    #[test]
    fn a_move_with_nothing_to_move_or_to_a_leader_learnt_meanwhile_sends_nothing() {
        paused().block_on(async {
            let mut w = world(vec![FOLLOWS_0; 2]);
            w.acks = Some(0);
            let (nodes, client) = run(w).await;
            let (follower, home) = (client.follower(0), client.links.read()[0].clone());
            assert!(follower.moves(&home, 1, &[]).await);
            let known = [nodes.addrs.lock()[1].clone()];
            assert!(!follower.moves(&home, STRANGER, &known).await);
            assert_eq!(client.node_count(), 2);
            assert_eq!(client.append(0, &batch(0), 1).await.unwrap().node, 0);
            assert_eq!(nodes.sent(1), [] as [Bytes; 0]);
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
        let left = leaves(Some((leader.map(|l| l as usize), its)), term);
        assert_eq!(left, leader.is_none() || its < term);
    }
}
