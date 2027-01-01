//! A client's appends go to their home, and move off one that stops answering to the leader that
//! another node names (`ControlResp::Nodes::follows`): the Follow model
//! (crates/models/src/follow.rs), whose rules and steps the comments name. The other SDKs do the
//! same (clients/ARCHITECTURE.md, R21).
//!
//! Where no node says whom it follows, a home stays as it was given: what one node does not
//! settle, `MeshClient::append_within` takes to the next, append by append.

use super::*;
use std::collections::{BTreeMap, HashMap};
use tokio::time::Instant;

/// How long a home's appends wait, none of them stored by it, before it and another node are asked whom
/// they follow; and how long after each ask the next.
const LATE: Duration = Duration::from_millis(50);
/// How long (ms) the home is given to answer an ask, before it is taken for silent.
const ANSWERS: i64 = 25;
/// How long nodes that say nothing of a leader are not asked again.
const LEADERLESS: Duration = Duration::from_secs(10);

/// Whom a node says it follows: the leader by its index here (None: nobody), and the node's term.
type Said = (Option<usize>, u64);

/// What the asks of one home gave, with no clock and no connection of its own: whom to ask next,
/// and where its appends go. Times are ms on any one clock. Every SDK has it, held to the runs of
/// clients/conformance/follow.json.
struct Asking {
    home: usize,
    other: usize,
    /// When the home was asked last, and whether it answered that in time.
    asked: Option<i64>,
    answered: bool,
    /// What the home said last, and when (the model's `said`).
    said: Option<(Said, i64)>,
    /// The leader an other named last, in which term, and when (`named`).
    named: Option<(usize, u64, i64)>,
}

impl Asking {
    fn new(home: usize) -> Asking {
        Asking {
            home,
            other: home,
            asked: None,
            answered: false,
            said: None,
            named: None,
        }
    }

    /// The home is asked at `now`, and one other of the `n` nodes, the next in turn: which.
    fn ask(&mut self, now: i64, n: usize) -> usize {
        (self.asked, self.answered) = (Some(now), false);
        self.other = turn(self.other, 1, n);
        if self.other == self.home {
            self.other = turn(self.other, 1, n);
        }
        self.other
    }

    /// Node `i` answered at `now` what it was asked at `asked` (HomeSays, OtherSays). None: it
    /// says nothing of a leader.
    fn said(&mut self, i: usize, asked: i64, now: i64, said: Option<Said>) {
        if i == self.home {
            self.answered |= self.asked == Some(asked) && now <= asked + ANSWERS;
            self.said = said.map(|s| (s, now));
        } else if let Some((Some(leader), term)) = said {
            self.named = Some((leader, term, now));
        }
    }

    /// Move: the leader that the appends whose home this is since `since` go to at `now`, if they
    /// leave. What was said before that is forgotten (rule `forgets`).
    fn to(&self, now: i64, since: i64) -> Option<usize> {
        let (leader, term, _) = self.named.filter(|n| n.2 >= since)?;
        let silent = |asked| asked >= since && !self.answered && now >= asked + ANSWERS;
        let worse = |((its, t), at): (Said, i64)| at >= since && (its.is_none() || t < term);
        let leaves = self.asked.is_some_and(silent) || self.said.is_some_and(worse);
        (leader != self.home && leaves).then_some(leader)
    }

    /// When the home is taken for silent, if it does not answer.
    fn silent_at(&self) -> Option<i64> {
        self.asked.filter(|_| !self.answered).map(|t| t + ANSWERS)
    }
}

/// Since when a home's appends have waited, none stored by the home (R21; the `late` runs of
/// clients/conformance/follow.json, which every SDK takes): from the oldest that waits, or the
/// oldest that another node took since the home last stored one, whichever is older; and from no
/// earlier than that store. One that another node took was not stored by the home: counted as
/// stored, producers whose appends a frozen home's hedges took elsewhere never waited `LATE`, and
/// the home was never left (mesh.feature's frozen node, 262 ms a hedge each). Those another node
/// took are forgotten when the home moves, and when an append begins with none waiting and none
/// taken in the `LATE` before: kept, the first append after a pause was late at once.
#[derive(Clone, Copy, Debug)]
struct Stores<T> {
    /// When the home last stored one.
    home: Option<T>,
    /// Since when those that another node took waited, since then.
    elsewhere: Option<T>,
    /// When another node last took one.
    took: Option<T>,
}

impl<T: Copy + Ord> Stores<T> {
    fn new(home: Option<T>) -> Stores<T> {
        Stores {
            home,
            elsewhere: None,
            took: None,
        }
    }

    /// An append that waited since `since` was stored at `now`, by the home or by another node.
    fn stored(&mut self, by_home: bool, since: T, now: T) {
        match by_home {
            true => (self.home, self.elsewhere, self.took) = (Some(now), None, None),
            false => {
                self.elsewhere = Some(self.elsewhere.map_or(since, |t| t.min(since)));
                self.took = Some(now);
            }
        }
    }

    /// An append begins at `now`, and none waits: those another node took are forgotten once
    /// none was taken in the `quiet` before.
    fn begins<D>(&mut self, now: T, quiet: D)
    where
        T: std::ops::Add<D, Output = T>,
    {
        if self.took.is_some_and(|t| t + quiet <= now) {
            self.moved();
        }
    }

    /// The home moves: those another node took are forgotten.
    fn moved(&mut self) {
        (self.elsewhere, self.took) = (None, None);
    }

    /// Since when the appends waited, the oldest that waits since `oldest` (None: none waits).
    fn from(&self, oldest: Option<T>) -> Option<T> {
        let oldest = oldest?;
        let from = self.elsewhere.map_or(oldest, |t| t.min(oldest));
        Some(self.home.map_or(from, |h| h.max(from)))
    }
}

/// An append of a home whose outcome is waited for.
struct Out {
    desk: Arc<Desk>,
    body: Bytes,
    since: Instant,
    /// It is to be sent to the home, once that is reached.
    due: bool,
}

/// Where the appends of a producer go (`MeshClient::home`), and those it waits for, in their
/// order. The producers of a client each have one.
pub struct Home(parking_lot::Mutex<Now>);

struct Now {
    at: usize,
    link: Arc<Link>,
    /// The connection its appends go out on; None: not reached yet, or being dialled.
    conn: Option<Arc<RpcClient>>,
    dials: bool,
    /// The wait before it is dialled: every node has failed it in turn.
    rest: Option<Duration>,
    /// Which home this is, counted, and since when.
    count: u64,
    since: Instant,
    /// The nodes are not asked for it before this: it has just moved twice.
    calm: Instant,
    /// How many homes in a row failed it (`next`), none answering an append, and the last of
    /// those it then went to.
    failed: u32,
    turn: usize,
    next: u64,
    out: BTreeMap<u64, Out>,
    /// No append before this one is due: thousands may wait, and each new one is sent.
    due: u64,
    /// When it last stored one of its appends, and since when those another node took waited.
    stored: Stores<Instant>,
    /// It stored one of its own appends since it became the home: an answer that lists another
    /// node first does not move it (R21, rule 6; `Home::listed`).
    own: bool,
    watched: bool,
}

impl Now {
    /// Node `to` is the home from now on, and is sent all that is waited for.
    fn go(&mut self, to: usize, link: Arc<Link>) {
        (self.at, self.link) = (to, link);
        (self.conn, self.dials, self.rest) = (None, false, None);
        self.count += 1;
        self.since = crate::clock::tokio_now();
        self.out.values_mut().for_each(|o| o.due = true);
        self.due = 0;
        self.stored.moved();
        self.own = false;
    }

    /// An append that waited since `since` was stored at `now`, by the home or by another node.
    fn took(&mut self, by_home: bool, since: Instant, now: Instant) {
        self.stored.stored(by_home, since, now);
        self.own |= by_home;
    }

    /// When its appends have waited `LATE`, none stored by it in that time, and it may be asked for.
    fn late(&self) -> Option<Instant> {
        let from = self
            .stored
            .from(self.out.values().next().map(|o| o.since))?;
        Some((from + LATE).max(self.calm))
    }
}

impl Home {
    pub(super) fn new(at: usize, link: Arc<Link>) -> Arc<Home> {
        let now = crate::clock::tokio_now();
        Arc::new(Home(parking_lot::Mutex::new(Now {
            at,
            link,
            conn: None,
            dials: false,
            rest: None,
            count: 0,
            since: now,
            calm: now,
            failed: 0,
            turn: at,
            next: 0,
            out: BTreeMap::new(),
            due: 0,
            stored: Stores::new(Some(now)),
            own: false,
            watched: false,
        })))
    }

    /// The node its appends go to now.
    pub fn node(&self) -> usize {
        self.0.lock().at
    }

    /// The node its appends are to go to, now that an answer that names a leader lists `first`
    /// first: it stays if it stored one of its own appends since it became the home, else it is
    /// `first` (R21, rule 6). A home that fails is left by the rules of failure all the same.
    pub fn listed(&self, first: usize) -> usize {
        let g = self.0.lock();
        match g.own {
            true => g.at,
            false => first,
        }
    }

    pub(super) fn link(&self) -> (usize, Arc<Link>) {
        let g = self.0.lock();
        (g.at, g.link.clone())
    }

    /// Append `id` is still to be sent to it: an attempt comes to the append's desk.
    fn owes(&self, id: u64) -> bool {
        self.0.lock().out.get(&id).is_some_and(|o| o.due)
    }
}

/// An attempt that the home of an append started: its node, and its answer.
pub(super) type Sent = (usize, tokio::task::JoinHandle<Attempt>);

/// Where an append hears of the attempts its home starts.
#[derive(Default)]
struct Desk {
    sent: parking_lot::Mutex<Vec<Sent>>,
    bell: tokio::sync::Notify,
}

/// An append among those its home waits for, until this is dropped.
pub(super) struct Waits {
    home: Arc<Home>,
    id: u64,
    desk: Arc<Desk>,
}

impl Waits {
    /// The attempts started since the last call.
    pub(super) fn take(&self) -> Vec<Sent> {
        std::mem::take(&mut self.desk.sent.lock())
    }

    /// Its home will send it, or has: `take` gives an attempt now or soon.
    pub(super) fn owed(&self) -> bool {
        self.home.owes(self.id) || !self.desk.sent.lock().is_empty()
    }

    /// Its home starts no attempt from now on: those since the last `take`.
    pub(super) fn close(&self) -> Vec<Sent> {
        self.home.0.lock().out.remove(&self.id);
        self.take()
    }

    pub(super) async fn sent(&self) {
        self.desk.bell.notified().await
    }

    /// Waits for `t`, or for an attempt that its home starts before that.
    pub(super) async fn sent_or(&self, t: Duration) {
        let _ = tokio::time::timeout(t, self.sent()).await;
    }

    /// An attempt its home began.
    #[cfg(test)]
    pub(super) fn give(&self, node: usize, attempt: tokio::task::JoinHandle<Attempt>) {
        self.desk.sent.lock().push((node, attempt));
    }

    pub(super) fn id(&self) -> u64 {
        self.id
    }
}

impl Drop for Waits {
    fn drop(&mut self) {
        self.home.0.lock().out.remove(&self.id);
    }
}

/// What the homes of one client share.
#[derive(Default)]
pub(super) struct Following {
    /// When a node last said whom it follows, and when one last said nothing of it.
    said: parking_lot::Mutex<(Option<Instant>, Option<Instant>)>,
    /// The homes whose appends wait at a node, by the node: they share its asks.
    asks: parking_lot::Mutex<HashMap<usize, Waiting>>,
    /// The first home of appends that begin at a node (`MeshClient::home`).
    pub(super) homes: parking_lot::Mutex<HashMap<usize, Arc<Home>>>,
}

/// The homes that wait at one node, each with what tells it that it no longer does; and a bell for
/// one more.
#[derive(Default)]
struct Waiting {
    homes: Vec<(Arc<Home>, tokio::sync::oneshot::Sender<()>)>,
    more: Arc<tokio::sync::Notify>,
}

fn lately(t: Option<Instant>) -> bool {
    t.is_some_and(|t| crate::clock::tokio_now().duration_since(t) < LEADERLESS)
}

impl Following {
    /// A node answered where a stream is, with whom it follows or without.
    pub(super) fn heard(&self, follows: bool) {
        let mut g = self.said.lock();
        let now = Some(crate::clock::tokio_now());
        match follows {
            true => g.0 = now,
            false => g.1 = now,
        }
    }

    /// A node refused to say: it has nothing to say of a leader, unless some node ever had.
    fn refused(&self) {
        let mut g = self.said.lock();
        if g.0.is_none() {
            g.1 = Some(crate::clock::tokio_now());
        }
    }

    /// The nodes were asked lately, and none says whom it follows: they are not asked again yet.
    fn leaderless(&self) -> bool {
        lately(self.said.lock().1) && !self.leads()
    }

    /// The nodes say whom they follow: a home that fails is left (`Follower::next`). Some may say
    /// nothing of it (an upgrade under way): one that did lately, or was the last to answer, is
    /// enough.
    pub(super) fn leads(&self) -> bool {
        let (follows, nothing) = *self.said.lock();
        follows.is_some() && (lately(follows) || follows >= nothing)
    }
}

/// What a home needs of its client.
#[derive(Clone)]
pub(super) struct Follower {
    pub(super) links: Arc<parking_lot::RwLock<Vec<Arc<Link>>>>,
    pub(super) follow: Arc<Following>,
    pub(super) token: String,
    pub(super) timeout: Duration,
    pub(super) window: usize,
}

impl Follower {
    /// Append `body` is one that `home` waits for, sent there if `due`, behind those before it.
    pub(super) fn begin(&self, home: &Arc<Home>, body: Bytes, due: bool) -> Waits {
        let desk = Arc::<Desk>::default();
        let mut g = home.0.lock();
        let id = g.next;
        g.next += 1;
        let now = crate::clock::tokio_now();
        if g.out.is_empty() {
            g.stored.begins(now, LATE);
        }
        let out = Out {
            desk: desk.clone(),
            body,
            since: now,
            due,
        };
        g.out.insert(id, out);
        if due {
            if self.follow.leads() && g.conn.as_ref().is_some_and(|c| c.is_closed()) {
                self.next(&mut g); // (rule `closes`)
            }
            self.send(home, &mut g);
        }
        if !g.watched && self.links.read().len() > 1 {
            g.watched = true;
            tokio::spawn(self.clone().watch(home.clone()));
        }
        let home = home.clone();
        Waits { home, id, desk }
    }

    /// Sends the home what is due, in its order; dials it first if it is not connected.
    fn send(&self, home: &Arc<Home>, g: &mut Now) {
        // (the one the node has now: one it stopped answering on was let go, `Link::after`)
        g.conn = g.link.live().filter(|_| g.rest.is_none());
        let Some(c) = g.conn.clone() else {
            if !g.dials {
                g.dials = true;
                tokio::spawn(self.clone().dial(home.clone(), g.count));
            }
            return;
        };
        let (at, count, link) = (g.at, g.count, g.link.clone());
        let mut waiting = link.waiting.lock();
        let from = std::mem::replace(&mut g.due, g.next);
        for (&id, o) in g.out.range_mut(from..).filter(|(_, o)| o.due) {
            o.due = false;
            let answer = link.push(&mut waiting, &c, o.body.clone(), self.window, self.timeout);
            let (me, home) = (self.clone(), home.clone());
            let attempt = tokio::spawn(async move {
                let r = Ok(answer.await);
                me.ended(&home, id, Some(count), &r);
                r
            });
            o.desk.sent.lock().push((at, attempt));
            o.desk.bell.notify_one();
        }
    }

    /// Dials the home, `count` as it is counted, for what is due there.
    async fn dial(self, home: Arc<Home>, count: u64) {
        let its = |home: &Arc<Home>| {
            let g = home.0.lock();
            (g.count == count).then(|| (g.link.clone(), g.rest)) // (None: left meanwhile)
        };
        let Some((link, rest)) = its(&home) else {
            return;
        };
        if let Some(t) = rest {
            tokio::time::sleep(t).await;
        }
        // (one that waits for another's dial goes by that one's end)
        let c = (link.conn_unless(&self.token, self.timeout, |before, now| before != now)).await;
        let mut g = home.0.lock();
        if g.count != count {
            return;
        }
        g.rest = None;
        g.dials = false;
        match c {
            Ok(_) => {}
            Err(_) if self.follow.leads() => self.next(&mut g), // (rule `refused`)
            // (each append goes on to the next node itself, `append_within`)
            Err(_) => {
                for o in g.out.values_mut() {
                    o.due = false;
                    o.desk.bell.notify_one();
                }
                return;
            }
        }
        if !g.out.is_empty() {
            self.send(&home, &mut g);
        }
    }

    /// NextHome: the home failed its appends, and the next node in turn is the home, whoever
    /// leads: after the last that this chose, not after the home (rule `on`).
    fn next(&self, g: &mut Now) {
        let links = self.links.read();
        let mut to = turn(g.turn, 1, links.len());
        if to == g.at {
            to = turn(to, 1, links.len());
        }
        g.go(to, links[to].clone());
        g.turn = to;
        g.failed += 1;
        let n = links.len() as u32;
        if g.failed.is_multiple_of(n) {
            g.rest = Some(backoff(g.failed / n, g.count));
        }
    }

    /// An attempt of append `id` ended with `r`, at the home if `count` is still its count.
    pub(super) fn ended(&self, home: &Arc<Home>, id: u64, count: Option<u64>, r: &Attempt) {
        let mut g = home.0.lock();
        match r {
            Ok(Ok(ack)) => {
                g.failed = 0;
                if ack.is_success() {
                    // (the home's own: sent to the node that was the home then, and is still; it
                    // stored the append though a twin was quicker, and the append is gone)
                    let home = count.is_some_and(|c| c == g.count);
                    let now = crate::clock::tokio_now();
                    match g.out.remove(&id) {
                        Some(o) => g.took(home, o.since, now),
                        None if home => g.took(true, now, now),
                        None => {}
                    }
                }
            }
            // (it refused the dial, its connection closed, or it said nothing at all to the end of
            // the attempt's time: rules `refused`, `closes`, `times_out`)
            Err(_) => self.fails(home, &mut g, count),
            Ok(Err(e)) if e.is::<Gone>() => self.fails(home, &mut g, count),
            Ok(Err(_)) => {}
        }
    }

    fn fails(&self, home: &Arc<Home>, g: &mut Now, count: Option<u64>) {
        if count == Some(g.count) && self.follow.leads() {
            self.next(g);
            if !g.out.is_empty() {
                self.send(home, g);
            }
        }
    }

    /// The attempt of append `id` at node `i`, as `attempt` makes it, `home` told how it ended.
    pub(super) async fn attempt(self, i: usize, id: u64, home: Arc<Home>, body: Bytes) -> Attempt {
        let link = self.links.read()[i].clone();
        let count = {
            let g = home.0.lock();
            (g.at == i).then_some(g.count)
        };
        let r = match link.conn(&self.token, self.timeout, true).await {
            Ok(c) => Ok(link.queue(&c, body, self.window, self.timeout).await),
            Err(e) => Err(e),
        };
        self.ended(&home, id, count, &r);
        r
    }

    /// Has the nodes asked whom they follow while the home's appends wait and none is stored: one
    /// task a home, not one an append.
    async fn watch(self, home: Arc<Home>) {
        let mut idle = false;
        loop {
            let late = {
                let mut g = home.0.lock();
                let late = g.late();
                if late.is_none() && idle {
                    g.watched = false; // (the next append finds it unwatched)
                    return;
                }
                late
            };
            idle = late.is_none();
            let now = crate::clock::tokio_now();
            match late {
                None => tokio::time::sleep(LATE).await,
                Some(t) if t > now => tokio::time::sleep_until(t).await,
                Some(_) if self.follow.leaderless() => tokio::time::sleep(LATE).await,
                Some(_) => {
                    let _ = self.wait_at(&home).await;
                }
            }
        }
    }

    /// The home waits at its node, with the others that do, until it does not (`ask_around`).
    fn wait_at(&self, home: &Arc<Home>) -> tokio::sync::oneshot::Receiver<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let node = home.node();
        let mut asks = self.follow.asks.lock();
        let runs = asks.contains_key(&node);
        let w = asks.entry(node).or_default();
        w.homes.push((home.clone(), tx));
        w.more.notify_one();
        if !runs {
            let more = w.more.clone();
            tokio::spawn(self.clone().ask_around(node, more));
        }
        rx
    }

    /// Asks node `node` and another whom they follow, every `LATE`, and moves the homes that wait
    /// there by what they say; over once none waits.
    async fn ask_around(self, node: usize, more: Arc<tokio::sync::Notify>) {
        let began = crate::clock::tokio_now();
        let ms = |t: Instant| match t.checked_duration_since(began) {
            Some(d) => d.as_millis() as i64,
            None => -(began.duration_since(t).as_millis() as i64),
        };
        let mut a = Asking::new(node);
        let mut out = futures::stream::FuturesUnordered::new();
        let mut round = began;
        loop {
            let now = crate::clock::tokio_now();
            let mut body = None;
            {
                let mut asks = self.follow.asks.lock();
                let w = asks.get_mut(&node).expect("its own entry");
                w.homes.retain(|(home, _)| {
                    let mut g = home.0.lock();
                    let late = g.late().is_some_and(|t| t <= now);
                    if g.at != node || !late || self.follow.leaderless() {
                        return false;
                    }
                    if let Some(to) = a.to(ms(now), ms(g.since)) {
                        let link = self.links.read()[to].clone();
                        // (nodes that name each other: not to and fro as fast as they answer)
                        if now < g.since.max(g.calm) + LATE {
                            g.calm = now + LATE;
                        }
                        g.go(to, link);
                        self.send(home, &mut g);
                        return false;
                    }
                    body = g.out.values().next().map(|o| o.body.clone());
                    true
                });
                if w.homes.is_empty() {
                    asks.remove(&node);
                    return;
                }
            }
            if now >= round
                && let Some(body) = body
            {
                let other = a.ask(ms(now), self.links.read().len());
                let question = question(&body[1..]);
                for i in [node, other] {
                    let me = self.clone();
                    let (asked, question) = (ms(now), question.clone());
                    let said = async move { (i, asked, me.ask(i, question).await) };
                    out.push(tokio::spawn(said));
                }
                round = now + LATE;
            }
            let silent = a.silent_at().filter(|&t| t > ms(now));
            let silent = silent.map(|t| began + Duration::from_millis(t.max(0) as u64));
            tokio::select! {
                Some(r) = out.next() => {
                    if let Ok((i, asked, Some(said))) = r {
                        a.said(i, asked, ms(crate::clock::tokio_now()), said);
                    }
                }
                _ = more.notified() => {}
                _ = tokio::time::sleep_until(silent.map_or(round, |t| t.min(round))) => {}
            }
        }
    }

    /// Asks node `i` whom it follows: `Asking::said`'s, or None if it does not answer. A refusal
    /// names nobody.
    async fn ask(&self, i: usize, question: Bytes) -> Option<Option<Said>> {
        let link = self.links.read()[i].clone();
        let c = link.conn(&self.token, self.timeout, true).await.ok()?;
        let answer = link.ask(&c, Kind::Control, question, self.timeout).await;
        match control_answer(answer.ok()?) {
            Ok(ControlResp::Nodes { nodes, follows, .. }) => Some(self.whom(i, &nodes, follows)),
            _ => {
                self.follow.refused();
                Some(Some((None, 0)))
            }
        }
    }

    /// Asks `nodes` whom they follow if none has said lately whether it follows a leader, until
    /// one answers or `within` has passed.
    pub(super) async fn learn(&self, nodes: &[usize], batch: &Bytes, within: Duration) {
        if nodes.len() < 2 || self.follow.leads() || self.follow.leaderless() {
            return;
        }
        let q = question(batch);
        let asks = nodes.iter().map(|&i| self.ask(i, q.clone()));
        let mut asks: futures::stream::FuturesUnordered<_> = asks.collect();
        let said = async { while let Some(None) = asks.next().await {} };
        let _ = tokio::time::timeout(within, said).await;
    }

    /// Whom node `i` follows, as its answer to `Control::Nodes` says; the leader by its index.
    pub(super) fn whom(&self, i: usize, nodes: &[Member], f: Option<Follows>) -> Option<Said> {
        self.follow.heard(f.is_some());
        let f = f?;
        let at: Vec<_> = nodes.iter().map(|m| self.member(i, m)).collect();
        let leader = nodes.iter().position(|m| Some(m.id) == f.leader);
        let leader = leader.and_then(|k| at[k]);
        Some((leader, f.term))
    }

    /// Where node `m` is here, as node `i` has it, learnt if it is new; None: its address does not
    /// read. By its id: a node may be known here by another address than the others have. One that
    /// is not connected there may have moved, and is looked for at the address it has now.
    pub(super) fn member(&self, i: usize, m: &Member) -> Option<usize> {
        let mut links = self.links.write();
        let addr = m.addr.parse::<Addr>().ok();
        let known = links.iter().position(|l| *l.id.lock() == Some(m.id));
        let known =
            known.filter(|&k| links[k].live().is_some() || Some(&links[k].addr) == addr.as_ref());
        let at = match (m.addr.is_empty(), known) {
            (true, _) => i, // (the node itself)
            (_, Some(k)) => k,
            _ => {
                let addr = addr?;
                let at = links.iter().position(|l| l.addr == addr);
                at.unwrap_or_else(|| {
                    links.push(Link::new(addr));
                    links.len() - 1
                })
            }
        };
        for (k, l) in links.iter().enumerate() {
            let mut id = l.id.lock();
            match k == at {
                true => *id = Some(m.id),
                false if *id == Some(m.id) => *id = None,
                false => {}
            }
        }
        Some(at)
    }
}

/// The question where the stream of `batch` is: one the append's token may ask.
fn question(batch: &[u8]) -> Bytes {
    let stream = Batch::stream_of(batch).and_then(|s| std::str::from_utf8(s).ok());
    let stream = stream.unwrap_or_default().into();
    let q = serde_json::to_vec(&Control::Nodes { stream });
    q.expect("a question encodes").into()
}

impl MeshClient {
    /// The home of the appends that begin at node `i` and have none of their own.
    pub fn home(&self, i: usize) -> Arc<Home> {
        let mut homes = self.follow.homes.lock();
        let home = homes.entry(i).or_insert_with(|| self.new_home(i));
        home.clone()
    }

    /// A home of a producer's own, node `i` the first (rule 1 of R21: the node that
    /// `Control::Nodes` lists first).
    pub fn new_home(&self, i: usize) -> Arc<Home> {
        Home::new(i, self.links.read()[i].clone())
    }

    /// Whether the nodes say which leader they follow: a producer's home is then its own to move.
    pub fn leads(&self) -> bool {
        self.follow.leads()
    }

    pub(super) fn follower(&self) -> Follower {
        Follower {
            links: self.links.clone(),
            follow: self.follow.clone(),
            token: self.token.clone(),
            timeout: self.rpc_timeout,
            window: self.append_window,
        }
    }
}

/// `Asking` held to the runs every SDK is held to, and to the rules said once more; and the client
/// at nodes that freeze, die, are cut off and elect a leader, held to the Follow model's
/// invariants, in the clock's own time.
#[cfg(test)]
mod model_follow {
    use super::super::props::paused;
    use super::*;
    use proptest::prelude::*;
    use std::sync::atomic::{AtomicBool, AtomicU64};
    use tokio::io::AsyncWriteExt;

    #[test]
    fn asking_takes_the_steps_every_sdk_takes() {
        let runs = include_str!("../../../../clients/conformance/follow.json");
        let runs: serde_json::Value = serde_json::from_str(runs).unwrap();
        for run in runs["runs"].as_array().unwrap() {
            let n = |v: &serde_json::Value| v.as_u64().unwrap() as usize;
            let (name, since) = (&run["name"], run["since"].as_i64().unwrap());
            let mut a = Asking::new(n(&run["home"]));
            for s in run["steps"].as_array().unwrap() {
                let at = s["at"].as_i64().unwrap();
                if let Some(other) = s.get("ask") {
                    assert_eq!(a.ask(at, n(&run["nodes"])), n(other), "{name} at {at}");
                }
                if let Some(said) = s.get("said").and_then(|s| s.as_array()) {
                    let its = said.get(3).map(|t| {
                        let leader = said[2].as_u64().map(|l| l as usize);
                        (leader, t.as_u64().unwrap())
                    });
                    a.said(n(&said[0]), said[1].as_i64().unwrap(), at, its);
                }
                if let Some(to) = s.get("to") {
                    let to = to.as_u64().map(|t| t as usize);
                    assert_eq!(a.to(at, since), to, "{name} at {at}");
                }
            }
        }
    }

    #[test]
    fn stores_count_the_home_s_own_as_every_sdk_does() {
        let runs = include_str!("../../../../clients/conformance/follow.json");
        let runs: serde_json::Value = serde_json::from_str(runs).unwrap();
        let ms = |v: &serde_json::Value| v.as_i64();
        for run in runs["late"].as_array().unwrap() {
            let (name, mut st) = (&run["name"], Stores::new(None));
            for s in run["steps"].as_array().unwrap() {
                let at = s["at"].as_i64().unwrap();
                if let Some(stored) = s.get("stored") {
                    let by_home = stored[1] == "home";
                    st.stored(by_home, stored[0].as_i64().unwrap(), at);
                }
                match s["does"].as_str() {
                    Some("begins") => st.begins(at, LATE.as_millis() as i64),
                    Some("moves") => st.moved(),
                    Some(d) => panic!("{name}: does {d}"),
                    None => {}
                }
                if let Some(waits) = s.get("waits") {
                    assert_eq!(st.from(ms(waits)), ms(&s["from"]), "{name} at {at}");
                }
            }
        }
    }

    /// Why (R21, rule 6): a home that stored one of its own appends since it became the home stays
    /// when an answer that names a leader lists another first; any other gives way. A home that
    /// fails is left all the same, and the next one starts with none of its own stored. The runs
    /// every SDK takes (`first` of conformance/follow.json).
    #[test]
    fn a_listed_node_takes_a_home_that_stored_none_of_its_own_as_every_sdk_does() {
        let runs = include_str!("../../../../clients/conformance/follow.json");
        let runs: serde_json::Value = serde_json::from_str(runs).unwrap();
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let f = c.follower();
            for run in runs["first"].as_array().unwrap() {
                let name = &run["name"];
                let home = c.new_home(run["home"].as_u64().unwrap() as usize);
                for s in run["steps"].as_array().unwrap() {
                    let now = crate::clock::tokio_now();
                    if let Some(by) = s.get("stored") {
                        home.0.lock().took(by == "home", now, now);
                    }
                    if s.get("fails").is_some() {
                        f.next(&mut home.0.lock());
                    }
                    let mut at = home.node();
                    if let Some(first) = s.get("listed") {
                        at = home.listed(first.as_u64().unwrap() as usize);
                    }
                    if let Some(to) = s["to"].as_u64() {
                        assert_eq!(at, to as usize, "{name}");
                    }
                }
            }
        });
    }

    proptest! {
        /// Any answers in any order: `Asking` decides as the rules read, over all that was said.
        #[test]
        fn asking_decides_as_the_rules_read(
            n in 2usize..5,
            home in 0usize..5,
            since in 0i64..150,
            steps in prop::collection::vec(
                (0i64..30, any::<bool>(), 0usize..5, 0usize..3,
                 prop::option::of((prop::option::of(0usize..5), 0u64..4))),
                1..40,
            ),
        ) {
            let home = home % n;
            let mut a = Asking::new(home);
            let (mut now, mut asks, mut heard) = (0, vec![], vec![]);
            for (dt, asked, who, back, said) in steps {
                now += dt;
                if asked {
                    let other = a.ask(now, n);
                    // (the others in turn, the home left out)
                    let turn: Vec<usize> = (1..n).map(|k| (home + k) % n).collect();
                    prop_assert_eq!(other, turn[asks.len() % (n - 1)]);
                    asks.push(now);
                } else if asks.len() > back {
                    let (who, at) = (who % n, asks[asks.len() - 1 - back]);
                    let said = said.map(|(l, t)| (l.map(|l| l % n), t));
                    a.said(who, at, now, said);
                    heard.push((who, at, now, said));
                }
                let after = |h: &&(usize, i64, i64, Option<Said>)| h.2 >= since;
                let named = heard.iter().filter(after).rev().find_map(|h| match h {
                    (i, _, _, Some((Some(l), t))) if *i != home => Some((*l, *t)),
                    _ => None,
                });
                let of_home = || heard.iter().filter(|h| h.0 == home);
                let silent = asks.last().is_some_and(|&t| {
                    let in_time = |h: &(usize, i64, i64, Option<Said>)| h.1 == t && h.2 <= t + 25;
                    t >= since && now >= t + 25 && !of_home().any(in_time)
                });
                let last = of_home().next_back().filter(after).and_then(|h| h.3);
                let want = named.filter(|&(l, t)| {
                    let worse = last.is_some_and(|(its, term)| its.is_none() || term < t);
                    l != home && (silent || worse)
                });
                prop_assert_eq!(a.to(now, since), want.map(|w| w.0));
            }
        }
    }

    /// A node: what is wrong with it, and what it was sent.
    #[derive(Default)]
    struct Node {
        frozen: AtomicBool,
        /// Killed: it closes its connections and refuses new ones.
        dead: AtomicBool,
        /// Whom it follows (the term 0: it says nothing of a leader), by index.
        follows: parking_lot::Mutex<(Option<u32>, u64)>,
        /// Answers an append with this many ms gone by.
        slow: AtomicU64,
        /// What it answers an append it does not store with: cut off, or refusing.
        says: parking_lot::Mutex<Option<AckStatus>>,
        /// Refuses to say whom it follows.
        refuses: AtomicBool,
        /// Knows the other nodes by a second address of theirs.
        alias: AtomicBool,
        sent: parking_lot::Mutex<Vec<(u64, u64)>>,
        asked: AtomicU64,
    }

    struct Cluster {
        nodes: Vec<Arc<Node>>,
        addrs: Vec<Addr>,
        began: Instant,
    }

    /// The (writer, first sequence) of an append's batch.
    fn of(body: Bytes) -> (u64, u64) {
        let b = decode_append(body).unwrap().1;
        let b = Batch::parse(b).unwrap().id;
        (b.log.writer[1..].parse().unwrap(), b.first_seq)
    }

    impl Cluster {
        /// Every node follows node 0 in term 1.
        async fn start(n: usize) -> Arc<Cluster> {
            let (mut nodes, mut addrs, mut doors) = (vec![], vec![], vec![]);
            for _ in 0..n {
                let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                addrs.push(
                    format!("tcp://{}", l.local_addr().unwrap())
                        .parse()
                        .unwrap(),
                );
                let node = Arc::<Node>::default();
                *node.follows.lock() = (Some(0), 1);
                nodes.push(node);
                doors.push(l);
            }
            let began = crate::clock::tokio_now();
            let c = Arc::new(Cluster {
                nodes,
                addrs,
                began,
            });
            for (i, l) in doors.into_iter().enumerate() {
                let c = c.clone();
                tokio::spawn(async move {
                    while let Ok((s, _)) = l.accept().await {
                        tokio::spawn(c.clone().serve(i, s));
                    }
                });
            }
            c
        }

        async fn serve(self: Arc<Cluster>, i: usize, s: tokio::net::TcpStream) {
            let node = self.nodes[i].clone();
            s.set_nodelay(true).unwrap();
            let (mut r, w) = s.into_split();
            let w = Arc::new(tokio::sync::Mutex::new(w));
            let mut buf = bytes::BytesMut::new();
            let tick = || tokio::time::sleep(Duration::from_millis(1));
            loop {
                let f = tokio::select! {
                    f = crate::rpc::read_frame(&mut r, &mut buf) => f,
                    () = async { while !node.dead.load(Ordering::Relaxed) { tick().await } } => return,
                };
                let Ok(Some(f)) = f else { return };
                while node.frozen.load(Ordering::Relaxed) {
                    tick().await;
                }
                let (kind, body, slow) = match f.kind {
                    Kind::Hello => {
                        let p = Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes());
                        (Kind::Ack, p, 0)
                    }
                    Kind::Control => {
                        node.asked.fetch_add(1, Ordering::Relaxed);
                        match node.refuses.load(Ordering::Relaxed) {
                            true => (Kind::Error, Bytes::from_static(b"no"), 0),
                            false => (Kind::ControlResp, self.names(i), 0),
                        }
                    }
                    _ => {
                        let parts = match f.kind {
                            Kind::Append => vec![f.body],
                            _ => decode_append_many(f.body).unwrap(),
                        };
                        node.sent.lock().extend(parts.iter().cloned().map(of));
                        let ack = Ack {
                            status: node.says.lock().unwrap_or(AckStatus::Ok),
                            copies: 2,
                            nodes: vec![],
                            crc: 0,
                        };
                        let body = match f.kind {
                            Kind::Append => ack.encode(),
                            _ => encode_acks(&vec![ack; parts.len()]),
                        };
                        (Kind::Ack, body, node.slow.load(Ordering::Relaxed))
                    }
                };
                // (closed with the connection, though an answer is still to come)
                let w = Arc::downgrade(&w);
                let mut out = bytes::BytesMut::new();
                Frame::new(kind, f.req_id, body).encode_into(&mut out);
                let answer = async move {
                    tokio::time::sleep(Duration::from_millis(slow)).await;
                    if let Some(w) = w.upgrade() {
                        let _ = w.lock().await.write_all(&out).await;
                    }
                };
                match slow {
                    0 => answer.await,
                    _ => drop(tokio::spawn(answer)),
                }
            }
        }

        fn names(&self, i: usize) -> Bytes {
            let (leader, term) = *self.nodes[i].follows.lock();
            let alias = self.nodes[i].alias.load(Ordering::Relaxed);
            let addr = |a: &Addr| match alias {
                true => a.to_string().replace("127.0.0.1", "localhost"),
                false => a.to_string(),
            };
            let nodes = self.addrs.iter().enumerate().map(|(k, a)| Member {
                id: 10 + k as u32,
                addr: if k == i { String::new() } else { addr(a) },
                domain: String::new(),
                group: None,
            });
            let r = ControlResp::Nodes {
                nodes: nodes.collect(),
                dedup: None,
                earlier: 0,
                follows: (term > 0).then_some(Follows {
                    leader: leader.map(|l| 10 + l),
                    term,
                }),
            };
            r.encode().unwrap().into()
        }

        /// The nodes `up` follow node `leader` in `term`.
        fn elect(&self, up: &[usize], leader: u32, term: u64) {
            for &i in up {
                *self.nodes[i].follows.lock() = (Some(leader), term);
            }
        }

        /// A client that does not hedge, and has asked where a stream is.
        async fn client(&self) -> Arc<MeshClient> {
            self.client_hedging(Duration::from_secs(3600)).await
        }

        async fn client_hedging(&self, after: Duration) -> Arc<MeshClient> {
            let mut c = MeshClient::new(self.addrs.clone(), String::new()).unwrap();
            Arc::get_mut(&mut c).unwrap().hedge_after = after;
            c.nodes_of("s", 0).await.unwrap();
            for i in 0..self.nodes.len() {
                let _ = c.link(i).await;
            }
            c
        }

        fn sent(&self, i: usize) -> Vec<(u64, u64)> {
            self.nodes[i].sent.lock().clone()
        }

        fn asked(&self) -> u64 {
            let asked = self.nodes.iter().map(|n| n.asked.load(Ordering::Relaxed));
            asked.sum()
        }
    }

    fn frozen_addr() -> Addr {
        "tcp://127.0.0.1:1".parse().unwrap()
    }

    fn batch(writer: u64, seq: u64) -> Bytes {
        let log = LogId {
            stream: "s".into(),
            writer: format!("w{writer}"),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(1, &b"x"[..])]).unwrap()
    }

    /// Starts batch `seq` of `writer` at `home` now: how long it takes, and who took it.
    async fn start(
        c: &Arc<MeshClient>,
        home: &Arc<Home>,
        writer: u64,
        seq: u64,
    ) -> tokio::task::JoinHandle<(Duration, Result<Receipt>)> {
        let b = batch(writer, seq);
        let t = crate::clock::tokio_now();
        let first = c.start_append(home, &b, 1).await;
        let (c, home) = (c.clone(), home.clone());
        tokio::spawn(async move {
            let nodes: Vec<usize> = (0..c.node_count()).collect();
            let r = c.append_started(&home, &nodes, &b, 1, first).await.0;
            (crate::clock::tokio_now() - t, r)
        })
    }

    async fn ms(n: u64) {
        tokio::time::sleep(Duration::from_millis(n)).await
    }

    fn set(f: &AtomicBool) {
        f.store(true, Ordering::Relaxed)
    }

    /// Why: a frozen home must cost a fraction of the timeout, and a move that sent a producer's
    /// batches out of order, or let a later one pass them, has the nodes refuse or buffer them.
    #[test]
    fn everything_a_frozen_home_left_unanswered_moves_in_its_order_and_later_appends_follow() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let home = c.new_home(0);
            set(&k.nodes[0].frozen);
            k.elect(&[1, 2], 2, 2);
            let mut out = vec![];
            for seq in 0..8 {
                out.push(start(&c, &home, 0, seq).await);
                ms(5).await;
            }
            let took = out.remove(0).await.unwrap();
            assert_eq!(took.1.unwrap().node, 2);
            assert!(took.0 >= Duration::from_millis(75), "{:?}", took.0);
            assert!(took.0 < Duration::from_millis(90), "{:?}", took.0);
            for o in out {
                assert_eq!(o.await.unwrap().1.unwrap().node, 2);
            }
            assert_eq!(home.node(), 2);
            let want: Vec<_> = (0..9).map(|seq| (0, seq)).collect();
            start(&c, &home, 0, 8).await.await.unwrap().1.unwrap();
            assert_eq!(k.sent(2), want);
            assert_eq!(k.sent(1), []);
        });
    }

    /// Why: a killed node closes its connections, and the next in turn takes the appends at once,
    /// whoever leads; one that refuses the dial too is passed on, and with none left the client
    /// does not dial in a loop.
    #[test]
    fn a_home_that_closes_or_refuses_is_left_at_once_for_the_next_in_turn() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let home = c.new_home(0);
            k.nodes[0].slow.store(10_000, Ordering::Relaxed);
            let one = start(&c, &home, 0, 0).await;
            ms(10).await;
            set(&k.nodes[0].dead);
            let (took, r) = one.await.unwrap();
            assert_eq!(r.unwrap().node, 1);
            assert!(took < Duration::from_millis(20), "{took:?}");
            // (node 1 closes, and so does node 2: node 0 is next, which closes each connection)
            set(&k.nodes[1].dead);
            set(&k.nodes[2].dead);
            ms(5).await;
            let one = start(&c, &home, 0, 1).await;
            ms(1000).await;
            let dials = home.0.lock().count;
            assert!((6..40).contains(&dials), "{dials} homes in a second");
            k.nodes[2].dead.store(false, Ordering::Relaxed);
            assert_eq!(one.await.unwrap().1.unwrap().node, 2);
        });
    }

    /// Why: this client alone does not reach the leader, and the node after it is frozen: each
    /// timeout must go on in turn (rule `on`), or the third node is never tried.
    #[test]
    fn a_timeout_goes_on_in_turn_to_a_node_not_tried_yet() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let home = c.new_home(0);
            set(&k.nodes[0].frozen); // (the others go on naming it)
            set(&k.nodes[1].frozen);
            let (took, r) = start(&c, &home, 0, 0).await.await.unwrap();
            assert_eq!(r.unwrap().node, 2);
            assert!(took < Duration::from_millis(3300), "{took:?}");
        });
    }

    /// Why: after a move the turn may come to the node that has just failed: it is not its own
    /// next, or the appends would wait there once more.
    #[test]
    fn a_home_that_fails_is_not_the_next_in_its_own_turn() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let home = c.new_home(0);
            set(&k.nodes[0].frozen);
            k.elect(&[1, 2], 1, 2);
            let one = start(&c, &home, 0, 0).await.await.unwrap();
            assert_eq!((one.1.unwrap().node, home.node()), (1, 1));
            k.nodes[1].slow.store(10_000, Ordering::Relaxed);
            let one = start(&c, &home, 0, 1).await;
            ms(5).await;
            set(&k.nodes[1].dead);
            let (took, r) = one.await.unwrap();
            assert_eq!(r.unwrap().node, 2);
            assert!(took < Duration::from_millis(20), "{took:?}");
        });
    }

    /// Why: a home may be left before its dial has begun, or while it is out: that dial's end is
    /// then no word on the home the appends have now, which stays, and is sent them once.
    #[test]
    fn a_dial_of_a_home_left_meanwhile_moves_nothing() {
        for begun in [false, true] {
            paused().block_on(async {
                let k = Cluster::start(3).await;
                let mut c = MeshClient::new(k.addrs.clone(), String::new()).unwrap();
                Arc::get_mut(&mut c).unwrap().hedge_after = Duration::from_secs(3600);
                c.nodes_of("s", 1).await.unwrap();
                set(&k.nodes[0].frozen);
                k.elect(&[1, 2], 1, 2);
                let (home, f) = (c.new_home(0), c.follower());
                let waits = f.begin(&home, encode_append(1, &batch(0, 0)), true);
                if !begun {
                    let mut g = home.0.lock();
                    f.next(&mut g);
                    f.send(&home, &mut g);
                }
                ms(5 * 1500).await; // (well past the end of node 0's dial)
                assert_eq!((home.node(), home.0.lock().count), (1, 1), "begun: {begun}");
                assert_eq!((k.sent(1), k.sent(2)), (vec![(0, 0)], vec![]));
                drop(waits);
            });
        }
    }

    /// Why: where no node names a leader, a home that refuses its dial stays the home, and what
    /// waits there is given back at once for its own attempts to take on.
    #[test]
    fn a_refused_dial_where_none_leads_gives_the_appends_back() {
        paused().block_on(async {
            let c = MeshClient::new(vec![frozen_addr(), frozen_addr()], String::new()).unwrap();
            let home = c.new_home(0);
            let waits = c
                .follower()
                .begin(&home, encode_append(1, &batch(0, 0)), true);
            let told = tokio::time::timeout(Duration::from_millis(500), waits.sent()).await;
            assert!(told.is_ok(), "not given back");
            assert_eq!(home.node(), 0);
            assert!(home.0.lock().out.values().all(|o| !o.due), "sent later too");
        });
    }

    /// Why: an append's error is told as the node gave it, its causes with it: that its home was
    /// gone is only for the home to know.
    #[test]
    fn an_append_whose_home_is_gone_says_its_error_as_it_was() {
        let e = || {
            anyhow::anyhow!("reset by peer")
                .context("sending")
                .context("node 1")
        };
        let gone = anyhow::Error::from(Gone(e()));
        assert_eq!(format!("{gone:#}"), format!("{:#}", e()));
    }

    /// Why: a node cut off from the others answers clients: what says that it no longer serves is
    /// whom it follows.
    #[test]
    fn a_home_cut_off_is_left_by_what_it_names() {
        for (leader, term) in [(Some(0), 1), (None, 7)] {
            paused().block_on(async {
                let k = Cluster::start(3).await;
                let c = k.client().await;
                let home = c.new_home(0);
                k.nodes[0].slow.store(10_000, Ordering::Relaxed);
                *k.nodes[0].follows.lock() = (leader, term);
                k.elect(&[1, 2], 1, 2);
                let (took, r) = start(&c, &home, 0, 0).await.await.unwrap();
                assert_eq!(r.unwrap().node, 1);
                assert!(took < Duration::from_millis(60), "{leader:?}: {took:?}");
            });
        }
    }

    /// Why (Once): a leader that is slow is not failed: leaving it would double the load that slows
    /// it. And its producers ask together, not each.
    #[test]
    fn a_slow_leader_keeps_its_appends_and_its_producers_share_the_asks() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let asked = k.asked();
            k.nodes[0].slow.store(400, Ordering::Relaxed);
            let homes: Vec<_> = (0..8).map(|_| c.new_home(0)).collect();
            let mut out = vec![];
            for (w, home) in homes.iter().enumerate() {
                out.push(start(&c, home, w as u64, 0).await);
            }
            for o in out {
                assert_eq!(o.await.unwrap().1.unwrap().node, 0);
            }
            assert_eq!((k.sent(1), k.sent(2)), (vec![], vec![]));
            // (a round each 50 ms from 50 to 350, or 400: the home and another)
            let asked = k.asked() - asked;
            assert!((14..=16).contains(&asked), "asked {asked} times");
        });
    }

    /// Why: a twin of an append that another node takes only reaches the same leader, which logs
    /// the batch once more: a client that hedges by default would double what a slow leader is
    /// sent, and slow it further (the perf gate's 16 single-record producers fell from 159k msg/s
    /// to 8k). Where the nodes name a leader, an append is not hedged; it moves off a home that
    /// fails or is silent as the Follow model has it.
    #[test]
    fn a_hedging_client_sends_a_slow_leader_s_batch_to_it_alone() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client_hedging(Duration::from_millis(25)).await;
            k.nodes[0].slow.store(400, Ordering::Relaxed);
            let home = c.new_home(0);
            let (_, r) = start(&c, &home, 0, 0).await.await.unwrap();
            assert_eq!(r.unwrap().node, 0);
            assert_eq!((k.sent(1), k.sent(2)), (vec![], vec![]), "hedged");
        });
    }

    /// A client as the gateway's door has it: it hedges, and has asked no node where a stream is.
    async fn door(k: &Cluster) -> Arc<MeshClient> {
        let c = MeshClient::new(k.addrs.clone(), String::new()).unwrap();
        for i in 0..k.nodes.len() {
            let _ = c.link(i).await;
        }
        c
    }

    /// Why: the gateway's door appends with `append_round`, which hedged even where the nodes
    /// name a leader: the hedged copy reached the same leader and was logged again. The door's
    /// first append is hedged no more than the next, though no node has said whom it follows.
    #[test]
    fn a_round_against_a_cell_sends_a_slow_leader_s_batch_to_it_alone() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = door(&k).await;
            k.nodes[0].slow.store(400, Ordering::Relaxed);
            for seq in 0..2 {
                let (r, _stored) = c.append_round(0, &batch(0, seq), 1).await;
                assert_eq!(r.unwrap().node, 0);
            }
            assert_eq!(k.sent(0), vec![(0, 0), (0, 1)]);
            assert_eq!((k.sent(1), k.sent(2)), (vec![], vec![]), "hedged");
        });
    }

    /// Why: stopping the hedge must not stop the move off a silent node: a round whose first
    /// node is frozen, before the door met it or after, is answered by the leader the others
    /// name, within the wait of the tenant's SDK.
    #[test]
    fn a_round_against_a_cell_moves_off_a_silent_node() {
        for met in [false, true] {
            paused().block_on(async {
                let k = Cluster::start(3).await;
                let c = door(&k).await;
                if met {
                    let r = c.append_round(0, &batch(0, 0), 1).await.0;
                    assert_eq!(r.unwrap().node, 0);
                }
                set(&k.nodes[0].frozen);
                k.elect(&[1, 2], 1, 2);
                let from = crate::clock::tokio_now();
                let (r, _stored) = c.append_round(0, &batch(0, 1), 1).await;
                assert_eq!(r.unwrap().node, 1, "met {met}");
                let took = crate::clock::tokio_now() - from;
                assert!(took < c.rpc_timeout / 3, "met {met}: {took:?}");
            });
        }
    }

    /// Why: where no node names a leader (a mesh) a round hedges as before, and asks whom they
    /// follow once, not before every append.
    #[test]
    fn a_round_against_a_mesh_hedges_and_asks_once() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            k.elect(&[0, 1, 2], 0, 0);
            let c = door(&k).await;
            k.nodes[0].slow.store(400, Ordering::Relaxed);
            for seq in 0..3 {
                let r = c.append_round(0, &batch(0, seq), 1).await.0;
                assert_eq!(r.unwrap().node, 1);
            }
            assert_eq!(k.asked(), 3);
        });
    }

    /// Why: the door asks for a leader only where there is another node to hedge to, and nodes that
    /// say nothing do not hold a round past the wait of the tenant's SDK.
    #[test]
    fn a_round_asks_where_it_could_hedge_and_ends_in_time_at_silent_nodes() {
        paused().block_on(async {
            for (n, asks) in [(1, 0), (2, 2)] {
                let k = Cluster::start(n).await;
                let c = door(&k).await;
                let r = c.append_round(0, &batch(0, 0), 1).await.0;
                assert_eq!((r.unwrap().node, k.asked()), (0, asks), "{n} nodes");
            }
            let k = Cluster::start(3).await;
            let c = door(&k).await;
            k.nodes.iter().for_each(|n| set(&n.frozen));
            let from = crate::clock::tokio_now();
            assert!(c.append_round(0, &batch(0, 0), 1).await.0.is_err());
            let took = crate::clock::tokio_now() - from;
            assert!(took < c.rpc_timeout * 5 / 4, "{took:?}");
        });
    }

    /// Why: a round is for a caller that sends the batch again itself: where the nodes name a
    /// leader too, each is sent it once, and it ends once all said they do not know.
    #[test]
    fn a_round_against_a_cell_asks_each_node_once() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = door(&k).await;
            for n in &k.nodes {
                *n.says.lock() = Some(AckStatus::Unknown);
            }
            let from = crate::clock::tokio_now();
            let (r, _stored) = c.append_round(0, &batch(0, 0), 1).await;
            assert!(r.unwrap_err().to_string().contains("after 3 attempts"));
            assert!(crate::clock::tokio_now() - from < c.rpc_timeout);
            for i in 0..3 {
                assert_eq!(k.sent(i), vec![(0, 0)], "node {i}");
            }
        });
    }

    /// Why: producers that share a frozen home, each append hedged and taken by another node,
    /// stored nothing at the home: counted as stored there, none ever waited `LATE` with none
    /// stored, the home was never asked and never left, and every append waited out the frozen
    /// node's hedge (four of its round trips: 262 ms on a loaded CI runner, mesh.feature's 99th
    /// percentile). A client that has asked no node whom it follows hedges, as these do.
    #[test]
    fn producers_whose_appends_another_node_takes_leave_their_frozen_home() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            k.elect(&[1, 2], 1, 2);
            let mut c = MeshClient::new(k.addrs.clone(), String::new()).unwrap();
            Arc::get_mut(&mut c).unwrap().hedge_after = Duration::from_millis(25);
            for i in 0..3 {
                let _ = c.link(i).await;
            }
            set(&k.nodes[0].frozen);
            let home = c.home(0);
            let end = crate::clock::tokio_now() + Duration::from_millis(1000);
            let mut producers = vec![];
            for p in 0..8 {
                let (c, home) = (c.clone(), home.clone());
                producers.push(tokio::spawn(async move {
                    let (mut seq, mut late) = (0, vec![]);
                    while crate::clock::tokio_now() < end {
                        let at = crate::clock::tokio_now() - (end - Duration::from_millis(1000));
                        let (took, r) = start(&c, &home, p, seq).await.await.unwrap();
                        r.unwrap();
                        if at > Duration::from_millis(300) && took > Duration::from_millis(10) {
                            late.push((at, took));
                        }
                        seq += 1;
                        ms(1).await; // (a paused clock moves only while all wait)
                    }
                    late
                }));
                ms(3).await;
            }
            for p in producers {
                let late = p.await.unwrap();
                assert_eq!(late, vec![], "appends that waited for the frozen home");
            }
            assert_eq!(home.node(), 1);
        });
    }

    /// A client that hedges after 25 ms and has asked no node whom it follows (it hedges, as one
    /// does that has not), linked to every node.
    async fn hedging_unasked(k: &Cluster) -> Arc<MeshClient> {
        let mut c = MeshClient::new(k.addrs.clone(), String::new()).unwrap();
        Arc::get_mut(&mut c).unwrap().hedge_after = Duration::from_millis(25);
        for i in 0..k.nodes.len() {
            let _ = c.link(i).await;
        }
        c
    }

    /// Why: an append another node took long before, and none since, says nothing of the home
    /// now: kept, the first append after a pause was late at once, the nodes were asked, and a
    /// home that works but answered that ask in more than 25 ms was left.
    #[test]
    fn an_append_after_a_pause_is_not_late_for_one_another_node_took_before_it() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = hedging_unasked(&k).await;
            let home = c.home(0);
            // (the home answers it without an outcome, after the twin another node stored)
            *k.nodes[0].says.lock() = Some(AckStatus::Unknown);
            k.nodes[0].slow.store(40, Ordering::Relaxed);
            let (_, r) = start(&c, &home, 0, 0).await.await.unwrap();
            assert_eq!(r.unwrap().node, 1);
            *k.nodes[0].says.lock() = None;
            k.nodes[0].slow.store(30, Ordering::Relaxed);
            ms(60_000).await;
            let asked = k.asked();
            let (_, r) = start(&c, &home, 0, 1).await.await.unwrap();
            r.unwrap();
            ms(100).await;
            assert_eq!((k.asked() - asked, home.node()), (0, 0), "asked, or left");
        });
    }

    /// Why: a home whose appends a hedge's twin stores first, and which acks each of them after,
    /// stores them: counted as none stored, its appends were late every 50 ms, and it was asked
    /// whom it follows (and left, had it answered in more than 25 ms) though it works.
    #[test]
    fn a_home_that_acks_after_a_twin_has_stored_the_append() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = hedging_unasked(&k).await;
            let home = c.home(0);
            k.nodes[0].slow.store(40, Ordering::Relaxed);
            let asked = k.asked();
            for seq in 0..10 {
                let (_, r) = start(&c, &home, 0, seq).await.await.unwrap();
                r.unwrap();
                ms(1).await;
            }
            ms(100).await;
            assert_eq!((k.asked() - asked, home.node()), (0, 0), "asked, or left");
        });
    }

    /// Why: an ack that the home left sends late, of an append the new home stored already, is
    /// not the new home's: counted as its own, a new home whose appends go elsewhere would never
    /// be late.
    #[test]
    fn a_late_ack_of_the_home_left_is_not_the_new_home_s_own() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let home = c.home(0);
            set(&k.nodes[0].frozen);
            k.elect(&[1, 2], 1, 2);
            let (_, r) = start(&c, &home, 0, 0).await.await.unwrap();
            assert_eq!((r.unwrap().node, home.node()), (1, 1));
            let was = home.0.lock().stored.home;
            assert!(was.is_some());
            ms(10).await;
            k.nodes[0].frozen.store(false, Ordering::Relaxed);
            ms(200).await;
            assert_eq!(k.sent(0), vec![(0, 0)]);
            assert_eq!(
                home.0.lock().stored.home,
                was,
                "the late ack counted as the home's"
            );
        });
    }

    /// Why: what another node took while the appends were at the home before says nothing of the
    /// new one: kept, the new home's appends were late from before it was their home.
    #[test]
    fn a_move_forgets_what_another_node_took() {
        paused().block_on(async {
            let k = Cluster::start(2).await;
            let c = k.client().await;
            let home = c.new_home(0);
            let mut g = home.0.lock();
            let now = crate::clock::tokio_now();
            g.stored.stored(false, now, now);
            g.go(1, c.links.read()[1].clone());
            assert_eq!(g.stored.elsewhere, None);
        });
    }

    /// Why (Once): another node that is down answers nothing at once, and that must not keep the
    /// home's own answer from being heard: a home that works would be left.
    #[test]
    fn a_node_that_is_down_does_not_have_a_slow_home_left() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let home = c.new_home(1); // (node 1 follows node 0; node 2 is down)
            set(&k.nodes[2].dead);
            ms(5).await;
            k.nodes[1].slow.store(600, Ordering::Relaxed);
            let (_, r) = start(&c, &home, 0, 0).await.await.unwrap();
            assert_eq!((r.unwrap().node, home.node()), (1, 1));
            assert_eq!(k.sent(0), []);
        });
    }

    /// Why: a node that takes a dial and says nothing holds each home that is to go there: dialled
    /// by one after another, the last waited a timeout for each before it.
    #[test]
    fn homes_that_wait_for_one_dial_are_told_together_that_it_failed() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let mut c = MeshClient::new(k.addrs.clone(), String::new()).unwrap();
            Arc::get_mut(&mut c).unwrap().hedge_after = Duration::from_secs(3600);
            c.nodes_of("s", 1).await.unwrap();
            c.link(1).await.unwrap();
            set(&k.nodes[0].frozen); // (and the others go on naming it)
            let homes: Vec<_> = (0..4).map(|_| c.new_home(0)).collect();
            for (w, home) in homes.iter().enumerate() {
                let waits = c
                    .follower()
                    .begin(home, encode_append(1, &batch(w as u64, 0)), true);
                tokio::spawn(async move {
                    ms(10_000).await;
                    drop(waits);
                });
            }
            ms(1700).await;
            for home in &homes {
                assert_ne!(home.node(), 0, "waits for another dial");
            }
        });
    }

    /// Why: in an election every node may say `Unknown`, and an append waits between two rounds:
    /// the new home may answer meanwhile.
    #[test]
    fn an_append_that_waits_between_rounds_hears_its_new_home() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let home = c.new_home(0);
            for n in &k.nodes {
                *n.says.lock() = Some(AckStatus::Unknown);
            }
            let one = start(&c, &home, 0, 0).await;
            ms(2000).await; // (the waits are half a second and more by now)
            for _ in 0..4 {
                *k.nodes[1].says.lock() = None;
                k.elect(&[1, 2], 1, 2);
                let t = crate::clock::tokio_now();
                while k.sent(1).is_empty() || home.node() != 1 {
                    ms(1).await;
                }
                assert!(crate::clock::tokio_now() - t < Duration::from_millis(120));
            }
            ms(20).await;
            assert!(one.is_finished(), "stored, and not told");
        });
    }

    /// Why: a node that refuses the question names nobody, and one that never does otherwise has
    /// no leader to name: it is not asked for as long as an append is late.
    #[test]
    fn nodes_that_refuse_to_say_whom_they_follow_are_not_asked_on_and_on() {
        paused().block_on(async {
            let k = Cluster::start(2).await;
            k.nodes.iter().for_each(|n| set(&n.refuses));
            let mut c = MeshClient::new(k.addrs.clone(), String::new()).unwrap();
            Arc::get_mut(&mut c).unwrap().hedge_after = Duration::from_secs(3600);
            k.nodes[0].slow.store(1000, Ordering::Relaxed);
            let home = c.new_home(0);
            start(&c, &home, 0, 0).await.await.unwrap().1.unwrap();
            assert!(k.asked() <= 4, "asked {} times", k.asked());
        });
    }

    /// Why: nodes with no one leader say nothing of one: clients do as they did, and do not ask
    /// again and again.
    #[test]
    fn nodes_that_say_nothing_of_a_leader_are_not_asked_and_keep_their_appends() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            k.nodes.iter().for_each(|n| *n.follows.lock() = (None, 0));
            let c = k.client().await;
            let (home, asked) = (c.new_home(0), k.asked());
            k.nodes[0].slow.store(1000, Ordering::Relaxed);
            let (_, r) = start(&c, &home, 0, 0).await.await.unwrap();
            assert_eq!(r.unwrap().node, 0);
            assert_eq!((k.asked(), home.node()), (asked, 0));
            // (one that dies takes no home with it: each append goes on by itself)
            set(&k.nodes[0].dead);
            ms(5).await;
            let (_, r) = start(&c, &home, 0, 1).await.await.unwrap();
            assert_eq!((r.unwrap().node, home.node()), (1, 0));
        });
    }

    /// Why: a refusal says that nothing of the batch is stored, which an attempt left behind at a
    /// silent home may belie: told so, a producer would store its events twice.
    #[test]
    fn a_refusal_where_the_home_went_silent_is_an_outcome_unknown() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let home = c.new_home(0);
            set(&k.nodes[0].frozen);
            k.elect(&[1, 2], 1, 2);
            *k.nodes[1].says.lock() = Some(AckStatus::Rejected);
            let one = start(&c, &home, 0, 0).await;
            ms(300).await;
            k.elect(&[2], 2, 3);
            let (took, r) = one.await.unwrap();
            let e = r.unwrap_err();
            assert!(!e.is::<Refused>(), "{e:#}");
            assert_eq!(k.sent(1), [(0, 0)]);
            assert_eq!(k.sent(2), [], "sent again once refused");
            assert!(
                took >= Duration::from_millis(1500),
                "not waited for: {took:?}"
            );
        });
    }

    /// Why (rule 5): the leader an append moved to may not have its copies yet, and answers
    /// without an outcome: the batch goes on at once, not once the silent node's timeout is over.
    #[test]
    fn an_append_goes_on_from_a_new_home_that_has_no_outcome_for_it() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let home = c.new_home(0);
            set(&k.nodes[0].frozen);
            k.elect(&[1, 2], 1, 2);
            *k.nodes[1].says.lock() = Some(AckStatus::Unknown);
            let (took, r) = start(&c, &home, 0, 0).await.await.unwrap();
            assert_eq!((r.unwrap().node, home.node()), (2, 1));
            assert!(took < Duration::from_millis(200), "{took:?}");
        });
    }

    /// Why (rule 5): so it does from a node that had to be dialled first, whose own hedge, which
    /// a client that does not hedge has far off, is not to come back.
    #[test]
    fn an_append_goes_on_from_a_node_just_dialled_that_has_no_outcome_for_it() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            c.links.read()[2].conn.lock().take();
            set(&k.nodes[0].frozen);
            k.elect(&[1, 2], 1, 2);
            for i in [1, 2] {
                *k.nodes[i].says.lock() = Some(AckStatus::Unknown);
            }
            let one = start(&c, &c.new_home(0), 0, 0).await;
            ms(150).await;
            assert!(!k.sent(2).is_empty(), "went on to the node it dialled");
            *k.nodes[1].says.lock() = None;
            let (took, r) = one.await.unwrap();
            assert_eq!(r.unwrap().node, 1);
            assert!(took < Duration::from_millis(400), "{took:?}");
        });
    }

    /// Why: a client that hedges goes on after `hedge_after` whatever a node answered: a round
    /// without an outcome is no reason to wait longer than that while a node is silent. (Nodes
    /// that name no leader: where they name one, an append is not hedged.)
    #[test]
    fn a_client_that_hedges_waits_no_longer_than_a_hedge_between_rounds() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            k.nodes.iter().for_each(|n| *n.follows.lock() = (None, 0));
            let c = k.client_hedging(Duration::from_millis(25)).await;
            set(&k.nodes[0].frozen);
            for i in [1, 2] {
                *k.nodes[i].says.lock() = Some(AckStatus::Unknown);
            }
            let one = start(&c, &c.new_home(0), 0, 0).await;
            ms(800).await;
            for i in [1, 2] {
                *k.nodes[i].says.lock() = None;
            }
            let (took, r) = one.await.unwrap();
            r.unwrap();
            assert!(took < Duration::from_millis(850), "{took:?}");
        });
    }

    /// Why: the nodes a batch may go on to may all be passed over just then: they are tried
    /// again once they are back and one of them leads, not once the silent node's timeout is
    /// over.
    #[test]
    fn an_append_with_every_other_node_down_goes_on_once_one_is_back() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client_hedging(Duration::from_millis(25)).await;
            set(&k.nodes[0].frozen);
            for i in [1, 2] {
                set(&k.nodes[i].dead);
            }
            ms(5).await;
            let one = start(&c, &c.new_home(0), 0, 0).await;
            ms(200).await;
            for i in [1, 2] {
                k.nodes[i].dead.store(false, Ordering::Relaxed);
            }
            k.elect(&[1, 2], 1, 2);
            let (took, r) = one.await.unwrap();
            r.unwrap();
            assert!(took < Duration::from_millis(800), "{took:?}");
        });
    }

    /// Why: only the newest attempt's end sends a batch on: an older one's leaves it where it is
    /// waited for, or each late answer would add to what a slow leader is sent.
    #[test]
    fn an_older_attempt_that_ends_without_an_outcome_sends_nothing_on() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            set(&k.nodes[0].frozen);
            k.elect(&[0, 1, 2], 1, 2);
            *k.nodes[0].says.lock() = Some(AckStatus::Unknown);
            k.nodes[1].slow.store(600, Ordering::Relaxed);
            let home = c.new_home(0);
            let one = start(&c, &home, 0, 0).await;
            ms(200).await;
            assert_eq!((home.node(), k.sent(1).len()), (1, 1));
            k.nodes[0].frozen.store(false, Ordering::Relaxed);
            ms(200).await;
            assert_eq!(k.sent(0).len(), 1, "answered late");
            let (_, r) = one.await.unwrap();
            assert_eq!((r.unwrap().node, k.sent(2).len()), (1, 0));
        });
    }

    /// Why: a round goes over the nodes at once, however many: a wait after each would leave the
    /// one that could store the batch unasked for seconds.
    #[test]
    fn a_round_beside_a_silent_node_goes_over_the_others_at_once() {
        paused().block_on(async {
            let k = Cluster::start(9).await;
            let c = k.client().await;
            set(&k.nodes[0].frozen);
            k.elect(&(1..9).collect::<Vec<_>>(), 1, 2);
            for i in 1..9 {
                *k.nodes[i].says.lock() = Some(AckStatus::Unknown);
            }
            let one = start(&c, &c.new_home(0), 0, 0).await;
            ms(1_000).await;
            let sent: Vec<_> = (1..9).map(|i| k.sent(i).len()).collect();
            assert!(sent.iter().all(|n| (2..=10).contains(n)), "sent {sent:?}");
            one.abort();
        });
    }

    /// Why: a batch goes on to its stream's nodes while one of them holds it, few of many: a
    /// round is over once those answered, not once as many answers came as the client has nodes.
    #[test]
    fn a_round_beside_a_silent_node_is_of_the_streams_nodes() {
        paused().block_on(async {
            let k = Cluster::start(12).await;
            let c = k.client().await;
            set(&k.nodes[0].frozen);
            k.elect(&(1..12).collect::<Vec<_>>(), 1, 2);
            for i in 1..12 {
                *k.nodes[i].says.lock() = Some(AckStatus::Unknown);
            }
            let (home, b) = (c.new_home(0), batch(0, 0));
            let (mut flying, most) = (Flying::new(), Duration::from_secs(9));
            let one = c.append_within(&home, &[0, 1, 2], &b, 1, None, most, false, &mut flying);
            let _ = tokio::time::timeout(Duration::from_millis(1_000), one).await;
            let sent = k.sent(1).len() + k.sent(2).len();
            assert!((6..=20).contains(&sent), "sent {sent} times");
        });
    }

    /// Why: every node but a silent one may have no outcome for a while: the batch goes round
    /// them at the pace of any round, not as fast as they answer.
    #[test]
    fn nodes_with_no_outcome_are_not_sent_an_append_as_fast_as_they_answer() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            set(&k.nodes[0].frozen);
            k.elect(&[1, 2], 1, 2);
            for i in [1, 2] {
                *k.nodes[i].says.lock() = Some(AckStatus::Unknown);
            }
            let one = start(&c, &c.new_home(0), 0, 0).await;
            ms(1_000).await;
            let sent = k.sent(1).len() + k.sent(2).len();
            assert!((6..=20).contains(&sent), "sent {sent} times");
            one.abort();
        });
    }

    /// Why: in an election the nodes may name each other for a while: a new leader that does not
    /// know it yet, an old one that still names itself. All that waits is not sent to and fro as
    /// fast as they answer.
    #[test]
    fn nodes_that_name_each_other_are_not_moved_between_as_fast_as_they_answer() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            *k.nodes[0].follows.lock() = (None, 2);
            *k.nodes[1].follows.lock() = (Some(1), 1);
            *k.nodes[2].follows.lock() = (Some(0), 2);
            for n in &k.nodes {
                n.slow.store(60_000, Ordering::Relaxed);
            }
            let home = c.new_home(0);
            let one = start(&c, &home, 0, 0).await;
            ms(1_000).await;
            let sent = [0, 1, 2].map(|i| k.sent(i).len());
            assert!(sent.iter().sum::<usize>() <= 22, "sent {sent:?}");
            // (what it was sent may wait on a connection: its moves are counted too)
            let moves = home.0.lock().count;
            assert!((5..=22).contains(&moves), "{moves} moves");
            one.abort();
        });
    }

    /// Why: a producer that is behind has thousands of appends waiting. An append that looked at
    /// each of them to be sent kept it behind: the client's CPU went there, not to the nodes.
    #[test]
    fn an_append_costs_the_same_however_many_wait() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            set(&k.nodes[0].frozen);
            let (f, home) = (c.follower(), c.new_home(0));
            let body = encode_append(1, &batch(0, 0));
            let mut waits = vec![];
            // (the least of 20 rounds: what else runs on the machine only adds)
            let hundred = |waits: &mut Vec<Waits>| {
                let round = |_| {
                    let t = crate::clock::now();
                    waits.extend((0..100).map(|_| f.begin(&home, body.clone(), true)));
                    crate::clock::now() - t
                };
                (0..20).map(round).min().unwrap()
            };
            let few = hundred(&mut waits);
            waits.extend((0..50_000).map(|_| f.begin(&home, body.clone(), false)));
            let many = hundred(&mut waits);
            assert!(
                many < 5 * few,
                "{many:?} a hundred, {few:?} with few waiting"
            );
        });
    }

    /// Why (rules 5 and 6): what a home answers without an outcome is that batch's to take
    /// elsewhere, and the node that then takes it is not the home.
    #[test]
    fn an_answer_without_an_outcome_takes_that_batch_on_and_leaves_the_home() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let home = c.new_home(0);
            *k.nodes[0].says.lock() = Some(AckStatus::Unknown);
            let (_, r) = start(&c, &home, 0, 0).await.await.unwrap();
            assert_eq!((r.unwrap().node, home.node()), (1, 0));
            assert_eq!(k.sent(0), [(0, 0)], "asked the same node again first");
        });
    }

    /// Why (rule 5): a home that is heard while it takes longer than the timeout over a batch is
    /// at work: that batch goes on to another node, and the producer's others stay.
    #[test]
    fn a_home_that_is_heard_is_not_left_for_a_batch_that_timed_out() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let home = c.new_home(0);
            k.nodes[0].slow.store(1_000_000, Ordering::Relaxed);
            let (took, r) = start(&c, &home, 0, 0).await.await.unwrap();
            assert_eq!((r.unwrap().node, home.node()), (1, 0));
            assert!(took >= Duration::from_millis(1500), "{took:?}");
            assert!(c.link(0).await.is_ok() && k.asked() > 20, "not asked");
        });
    }

    /// Why: the home sends an append once it is reached. Sent by the append's own attempt as
    /// well, or to another node at once, every batch of a producer that starts goes out twice.
    #[test]
    fn a_home_that_is_still_dialled_is_sent_an_append_once_and_no_other_is() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let mut c = MeshClient::new(k.addrs.clone(), String::new()).unwrap();
            Arc::get_mut(&mut c).unwrap().hedge_after = Duration::from_secs(3600);
            c.nodes_of("s", 1).await.unwrap();
            for i in [1, 2] {
                c.link(i).await.unwrap();
            }
            set(&k.nodes[0].frozen);
            let one = start(&c, &c.new_home(0), 0, 0).await;
            ms(DIALLED.as_millis() as u64 / 2).await;
            k.nodes[0].frozen.store(false, Ordering::Relaxed);
            assert_eq!(one.await.unwrap().1.unwrap().node, 0);
            assert_eq!(
                (k.sent(0), k.sent(1), k.sent(2)),
                (vec![(0, 0)], vec![], vec![])
            );
        });
    }

    /// Why (rule 6): an ack of an append that is gone already (a twin told it first) is the home's
    /// only if it is of the home's own attempt. Another node's, taken for the home's, would keep a
    /// home that stored none of its own when a node lists another first.
    #[test]
    fn a_late_ack_of_another_node_does_not_keep_the_home() {
        paused().block_on(async {
            let k = Cluster::start(2).await;
            let c = k.client().await;
            let (f, home) = (c.follower(), c.new_home(0));
            let ack = Ack {
                status: AckStatus::Ok,
                copies: 1,
                nodes: vec![],
                crc: 0,
            };
            let was = home.0.lock().stored.home;
            f.ended(&home, 7, None, &Ok(Ok(ack.clone())));
            assert_eq!((home.listed(1), home.0.lock().stored.home), (1, was));
            let count = home.0.lock().count;
            f.ended(&home, 7, Some(count), &Ok(Ok(ack)));
            assert_eq!(home.listed(1), 0, "the home's own late ack");
        });
    }

    /// Why: an append that is settled, refused or given up must not be sent again when its home
    /// moves, nor another's be let go in its place; and an attempt that its home began is told
    /// to it even as it ends, for that one may store what another refused.
    #[test]
    fn a_home_lets_go_of_the_append_that_ended_and_of_no_other() {
        paused().block_on(async {
            let k = Cluster::start(2).await;
            let c = k.client().await;
            let (f, home) = (c.follower(), c.new_home(0));
            set(&k.nodes[0].frozen);
            let begin = |seq| f.begin(&home, encode_append(1, &batch(0, seq)), true);
            let (a, b, last) = (begin(0), begin(1), begin(2));
            let waits = || home.0.lock().out.keys().copied().collect::<Vec<_>>();
            let ack = Ack {
                status: AckStatus::Ok,
                copies: 1,
                nodes: vec![],
                crc: 0,
            };
            f.ended(&home, last.id(), None, &Ok(Ok(ack)));
            assert_eq!(waits(), [a.id(), b.id()]);
            assert_eq!(b.close().len(), 1, "an attempt it was not told of");
            assert_eq!(waits(), [a.id()]);
            drop(a);
            assert!(waits().is_empty());
        });
    }

    /// Why (rule 5): only an attempt at the home speaks of the home. A node that another append
    /// was passed on to may be down without one working home being left for it.
    #[test]
    fn an_attempt_at_another_node_that_fails_does_not_move_the_home() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let (f, home) = (c.follower(), c.new_home(0));
            set(&k.nodes[0].dead);
            set(&k.nodes[2].dead);
            ms(5).await;
            let body = encode_append(1, &batch(0, 0));
            for (at, then) in [(2, 0), (0, 1)] {
                let r = f.clone().attempt(at, 0, home.clone(), body.clone()).await;
                assert!(r.is_err() || r.unwrap().is_err());
                assert_eq!(home.node(), then, "after an attempt at {at}");
            }
        });
    }

    /// Why: the first wait, once every node has failed a home in turn, is the shortest there is:
    /// a cluster that restarts is found again in milliseconds.
    #[test]
    fn a_home_that_every_node_failed_rests_a_short_while_first() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let (f, home) = (c.follower(), c.new_home(0));
            let mut g = home.0.lock();
            for _ in 0..2 {
                f.next(&mut g);
                assert_eq!(g.rest, None);
            }
            f.next(&mut g);
            assert!(g.rest.unwrap() <= Duration::from_millis(25), "{:?}", g.rest);
        });
    }

    /// Why: a client of one node has nobody else to ask, and its appends nowhere to go.
    #[test]
    fn a_client_of_one_node_asks_nobody() {
        paused().block_on(async {
            let k = Cluster::start(1).await;
            let c = k.client().await;
            let asked = k.asked();
            k.nodes[0].slow.store(400, Ordering::Relaxed);
            let (_, r) = start(&c, &c.new_home(0), 0, 0).await.await.unwrap();
            assert_eq!((r.unwrap().node, k.asked()), (0, asked));
        });
    }

    /// Why: the task that watches a home ends when no append waits; one that begins as it is
    /// about to must be watched all the same, or it waits out the timeout.
    #[test]
    fn an_append_that_begins_as_the_watch_ends_is_watched() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            let home = c.new_home(0);
            start(&c, &home, 0, 0).await.await.unwrap().1.unwrap();
            ms(70).await; // (it found none waiting at 50 ms, and ends at 100 if none does then)
            set(&k.nodes[0].frozen);
            k.elect(&[1, 2], 1, 2);
            let (took, r) = start(&c, &home, 0, 1).await.await.unwrap();
            assert_eq!(r.unwrap().node, 1);
            assert!(took < Duration::from_millis(200), "{took:?}");
        });
    }

    /// Why: in a rolling upgrade some nodes name a leader and some do not: as long as one does,
    /// homes move. With none, clients do as they did.
    #[test]
    fn nodes_have_no_leader_only_while_none_of_them_names_one() {
        paused().block_on(async {
            let f = Following::default();
            assert_eq!((f.leaderless(), f.leads()), (false, false)); // (not asked yet)
            f.heard(false);
            assert_eq!((f.leaderless(), f.leads()), (true, false));
            f.heard(true);
            assert_eq!((f.leaderless(), f.leads()), (false, true));
            f.heard(false);
            assert_eq!((f.leaderless(), f.leads()), (false, true));
            // (a while later, none having named one since: asked again, but none leads)
            ms(9_000).await;
            f.heard(false);
            ms(1_500).await;
            assert_eq!((f.leaderless(), f.leads()), (true, false));
            ms(10_000).await;
            assert_eq!((f.leaderless(), f.leads()), (false, false));
            f.heard(true);
            assert_eq!((f.leaderless(), f.leads()), (false, true));
            ms(20_000).await; // (and nothing else was said)
            assert_eq!((f.leaderless(), f.leads()), (false, true));
        });
    }

    /// Why: the question goes to the node with the append's own token, which may ask of its
    /// stream alone: one of another stream, or of none, is refused, and names no leader.
    #[test]
    fn the_nodes_are_asked_of_the_appends_own_stream() {
        let q = question(&batch(0, 0));
        let q: Control = serde_json::from_slice(&q).unwrap();
        assert!(matches!(q, Control::Nodes { stream } if stream == "s"));
    }

    /// Why: nodes that name their leader are told apart by id, a second address of one being no
    /// other node, or the rule compares a node with itself; where none does, a client goes by the
    /// addresses it is given, as it did.
    #[test]
    fn a_second_address_of_a_node_is_that_node_where_a_leader_is_named() {
        for (term, known) in [(1, 3), (0, 5)] {
            paused().block_on(async {
                let k = Cluster::start(3).await;
                for n in &k.nodes {
                    *n.follows.lock() = (Some(0), term);
                }
                let c = k.client().await;
                k.nodes.iter().for_each(|n| set(&n.alias));
                c.nodes_of("s", 0).await.unwrap();
                assert_eq!(c.node_count(), known, "term {term}");
            });
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum Fault {
        Freeze,
        Kill,
        CutOff,
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(48))]
        /// `Ends` and `Once` of the client: one node fails while producers send, and the others
        /// elect a leader a while later. No batch waits long past that; every node was sent each
        /// producer's batches in their order; and a home that works is never left.
        #[test]
        fn no_append_waits_long_for_a_failed_node_and_none_leaves_one_that_works(
            nodes in 3usize..6,
            fault in prop::sample::select(vec![Fault::Freeze, Fault::Kill, Fault::CutOff]),
            fails in 0usize..5,
            homes in prop::collection::vec(0usize..5, 1..6),
            at in 5u64..200,
            elected in 0u64..150,
            slow in 0u64..40,
        ) {
            let fails = fails % nodes;
            paused().block_on(async {
                let k = Cluster::start(nodes).await;
                let c = k.client().await;
                k.nodes.iter().for_each(|n| n.slow.store(slow, Ordering::Relaxed));
                let faulty = k.clone();
                tokio::spawn(async move {
                    ms(at).await;
                    let node = &faulty.nodes[fails];
                    match fault {
                        Fault::Freeze => set(&node.frozen),
                        Fault::Kill => set(&node.dead),
                        Fault::CutOff => {
                            node.slow.store(60_000, Ordering::Relaxed);
                            if fails != 0 {
                                node.follows.lock().0 = None;
                            }
                        }
                    }
                    if fails == 0 {
                        ms(elected).await;
                        let up: Vec<usize> = (1..faulty.nodes.len()).collect();
                        faulty.elect(&up, 1, 2);
                    }
                });
                let producers = homes.iter().enumerate().map(|(w, &h)| {
                    let (c, k) = (c.clone(), k.clone());
                    tokio::spawn(async move {
                        let first = h % nodes;
                        let home = c.new_home(first);
                        let mut out = vec![];
                        for seq in 0..40 {
                            out.push(start(&c, &home, w as u64, seq).await);
                            ms(10).await;
                        }
                        let mut longest = Duration::ZERO;
                        for o in out {
                            let (took, r) = o.await.unwrap();
                            r.unwrap();
                            longest = longest.max(took);
                        }
                        if first != fails {
                            assert_eq!(home.node(), first, "left a home that works");
                            let others = (0..k.nodes.len()).filter(|&i| i != first);
                            for i in others {
                                assert!(k.sent(i).iter().all(|b| b.0 != w as u64), "sent twice");
                            }
                        }
                        longest
                    })
                });
                for p in producers.collect::<Vec<_>>() {
                    // (50 to be late, 25 to be silent, a round more, and the election)
                    let most = Duration::from_millis(150 + slow + elected);
                    let longest = p.await.unwrap();
                    assert!(longest <= most, "waited {longest:?} of {most:?}");
                }
                for i in 0..nodes {
                    let mut seen = HashMap::<u64, Vec<u64>>::new();
                    for (w, seq) in k.sent(i) {
                        seen.entry(w).or_default().push(seq);
                    }
                    // (a home come to is sent all that waits, then what follows, with no gap)
                    for (w, seqs) in seen {
                        let one_by_one = seqs.windows(2).all(|s| s[1] == s[0] + 1);
                        assert!(one_by_one, "node {i}, producer {w}: {seqs:?}");
                    }
                }
            });
        }
    }

    /// Why: the first home is learnt before anything is sent: a node that does not answer must
    /// not hold the question 50 ms or more, whatever the client's hedge.
    #[test]
    fn where_a_stream_is_is_asked_of_the_next_node_after_25_ms() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let c = k.client().await;
            set(&k.nodes[0].frozen);
            let t = crate::clock::tokio_now();
            let nodes = c.nodes_of("s", 0).await.unwrap();
            let took = crate::clock::tokio_now() - t;
            assert_eq!(nodes.iter().map(|n| n.0).collect::<Vec<_>>(), [0, 1, 2]);
            assert!((25..40).contains(&took.as_millis()), "{took:?}");
            let _ = k.began;
        });
    }

    /// Why: a client is given some of the nodes, or knows one by another address than the others
    /// do; nodes are told apart by their ids.
    #[test]
    fn a_leader_is_known_by_its_id_and_one_never_heard_of_is_learnt() {
        paused().block_on(async {
            let k = Cluster::start(3).await;
            let mut c = MeshClient::new(k.addrs[..2].to_vec(), String::new()).unwrap();
            Arc::get_mut(&mut c).unwrap().hedge_after = Duration::from_secs(3600);
            let f = c.follower();
            let m = |id, addr: &str| Member {
                id,
                addr: addr.into(),
                domain: String::new(),
                group: None,
            };
            let says = |leader, term| Some(Follows { leader, term });
            // (a node at a new address: its old one is let go)
            let g =
                MeshClient::new(vec![k.addrs[0].clone(), frozen_addr()], String::new()).unwrap();
            let f2 = g.follower();
            f2.whom(
                0,
                &[m(10, ""), m(11, &frozen_addr().to_string())],
                says(Some(11), 1),
            );
            let named = f2.whom(
                0,
                &[m(10, ""), m(11, &k.addrs[1].to_string())],
                says(Some(11), 1),
            );
            assert_eq!(named, Some((Some(2), 1)));
            let ids: Vec<_> = g.links.read().iter().map(|l| *l.id.lock()).collect();
            assert_eq!(ids, [Some(10), None, Some(11)]);
            // node 1 says that it is node 11, and later node 0 names 11 by another address
            assert_eq!(
                f.whom(1, &[m(11, "")], says(Some(11), 1)),
                Some((Some(1), 1))
            );
            c.link(1).await.unwrap();
            let named = f.whom(
                0,
                &[m(10, ""), m(11, "tcp://10.0.0.1:1")],
                says(Some(11), 1),
            );
            assert_eq!(named, Some((Some(1), 1)));
            assert_eq!(c.node_count(), 2);
            let new = k.addrs[2].to_string();
            let named = f.whom(0, &[m(10, ""), m(12, &new)], says(Some(12), 2));
            assert_eq!((named, c.node_count()), (Some((Some(2), 2)), 3));
            assert_eq!(f.whom(0, &[m(10, "")], says(Some(13), 2)), Some((None, 2)));
            assert_eq!(f.whom(0, &[m(10, "")], None), None);
        });
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// A home whose ask was answered in time, and that follows a leader of as new a term as the
    /// other's, is never left; nor is one for itself.
    #[kani::proof]
    fn a_home_that_answers_with_as_new_a_term_is_not_left() {
        let mut a = Asking::new(0);
        let (asked, now, since): (u32, u32, u32) = (kani::any(), kani::any(), kani::any());
        let (asked, now, since) = (asked as i64, now as i64, since as i64);
        a.asked = Some(asked);
        a.answered = true;
        let (its, term, to): (u64, u64, usize) = (kani::any(), kani::any(), kani::any());
        a.said = Some(((Some(kani::any()), its), kani::any()));
        a.named = Some((to, term, kani::any()));
        let goes = a.to(now, since);
        assert!(goes.is_none() || (its < term && to != 0));
    }
}
