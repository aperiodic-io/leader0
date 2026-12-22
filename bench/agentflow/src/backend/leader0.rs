//! The platform on Leader0, built from the SDK's agent conventions (mailboxes read through a
//! reader group, request ids as dedup ids, checkpoints on a compacted stream):
//!
//! - `acme/queue/<w>`: worker `w`'s queue shard. The orchestrator dispatches a task to the
//!   shard its id hashes to; the worker reads it through its group `worker-<w>` and commits
//!   the position before which every task is finished, so the shard's next owner reads on
//!   from there after a crash. No leases: a shard has one owner.
//! - `acme/sessions/<wf>/<task>`: one stream per agent session, its transcript.
//! - `acme/orch/<k>`: orchestrator shard `k`'s inbox: webhooks and outcomes. Ids are dedup
//!   ids, so a worker that sends an outcome again is counted once.
//! - The orchestrator holds its workflows' state in memory, checkpoints a workflow's state on
//!   the compacted `acme/orch/state` at each change, and writes each workflow's history to
//!   `acme/workflows/<wf>`. It acks nothing before what it decided is durable.

use super::{Backend, Claimed};
use crate::model::{self, Kind, Outcome, Pr, Session, SessionEvent, Task, now_us};
use crate::listen::{Hub, head};
use crate::stats::Stats;
use anyhow::{Context, Result};
use futures::FutureExt;
use parking_lot::Mutex;
use leader0_wire::client::Tail;
use leader0_client::{Client, Consumer, Cursor, Event, Plain, Producer, Rebuild, Start};
use leader0_client_agents::ExtentsReader;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

/// The orchestrators run on threads of their own ("orch-*"), so their CPU is told apart from
/// the workers' and counted with the backend's: on PostgreSQL the same work is in the database.
static ORCH_RT: std::sync::LazyLock<tokio::runtime::Runtime> = std::sync::LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("orch-rt")
        .enable_all()
        .build()
        .unwrap()
});

pub struct Leader0Backend {
    nodes: Vec<String>,
    token: String,
    tenant: String,
    workers: usize,
    orchestrators: usize,
    full_context: bool,
    data_dirs: Vec<String>,
    stats: OnceLock<Arc<Stats>>,
    client: Client,
    shards: Vec<tokio::sync::Mutex<Shard>>,
    commits: Vec<Mutex<Commits>>,
    /// per worker, one appender per orchestrator shard
    outcomes: Vec<Vec<Appender>>,
    webhooks: Vec<Appender>,
    /// one listener per session: sessions join one of these multiplexed live feeds before
    /// their first append (`subscribe_many`), and leave it after their last event
    listen: bool,
    feeds: OnceLock<Vec<mpsc::UnboundedSender<FeedReq>>>,
}

enum FeedReq {
    Join(String, oneshot::Sender<Result<(), String>>),
    Leave(String),
}

/// Live feeds shared by many sessions' listeners (`AGENTFLOW_FEEDS`, default 4).
static FEEDS: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
    std::env::var("AGENTFLOW_FEEDS").ok().and_then(|v| v.parse().ok()).unwrap_or(4)
});

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Msg {
    Submit { wf: u64, pr: Pr, at_us: u64 },
    Done { task: Task, ok: bool, result: Value, at_us: u64, finished_us: u64 },
}

/// A workflow as its orchestrator holds it (and checkpoints it).
#[derive(Serialize, Deserialize, Clone)]
struct Wf {
    pr: Pr,
    stage: Kind,
    pending: u32,
    results: BTreeMap<u32, Value>,
    /// The attempt each task of the stage is on: an outcome of another is stale.
    #[serde(default)]
    attempts: BTreeMap<u32, u32>,
    started_us: u64,
}

impl Leader0Backend {
    #[allow(clippy::too_many_arguments)]
    pub async fn connect(
        nodes: Vec<String>,
        token: String,
        tenant: String,
        workers: usize,
        orchestrators: usize,
        full_context: bool,
        data_dirs: Vec<String>,
        listen: bool,
    ) -> Result<Arc<Leader0Backend>> {
        let client = Client::connect(&nodes, &token)?;
        let mut shards = vec![];
        let mut commits = vec![];
        let mut outcomes = vec![];
        for w in 0..workers {
            let c = Client::connect(&nodes, &token)?;
            let stream = format!("{tenant}/queue/{w}");
            let start = Start::Committed { or: Box::new(Start::Beginning) };
            let consumer = c.consumer(&stream, &format!("worker-{w}"), start).await?;
            shards.push(tokio::sync::Mutex::new(Shard {
                follower: Follower::new(c.clone(), stream, consumer),
                buffer: VecDeque::new(),
            }));
            commits.push(Mutex::new(Commits::default()));
            outcomes.push(
                (0..orchestrators)
                    .map(|k| Appender::spawn(&c, &format!("{tenant}/orch/{k}"), &format!("worker-{w}")))
                    .collect(),
            );
        }
        let webhooks = (0..orchestrators)
            .map(|k| Appender::spawn(&client, &format!("{tenant}/orch/{k}"), "webhooks"))
            .collect();
        Ok(Arc::new(Leader0Backend {
            nodes,
            token,
            tenant,
            workers,
            orchestrators,
            full_context,
            data_dirs,
            stats: OnceLock::new(),
            client,
            shards,
            commits,
            outcomes,
            webhooks,
            listen,
            feeds: OnceLock::new(),
        }))
    }

    fn orch_of(&self, wf: u64) -> usize {
        (wf % self.orchestrators as u64) as usize
    }
}

/// A worker's queue shard: its reader and the tasks taken from it but not handed out yet.
struct Shard {
    follower: Follower,
    buffer: VecDeque<Claimed>,
}

/// Which polls of a shard still have tasks running: the shard commits the position after the
/// last poll before which every task is finished.
#[derive(Default)]
struct Commits {
    polls: VecDeque<(i64, Cursor, usize)>,
    next: i64,
    dirty: Option<Cursor>,
}

impl Commits {
    fn done(&mut self, poll: i64) {
        if let Some(p) = self.polls.iter_mut().find(|p| p.0 == poll) {
            p.2 -= 1;
        }
        while self.polls.front().is_some_and(|p| p.2 == 0) {
            self.dirty = self.polls.pop_front().map(|p| p.1);
        }
    }
}

/// A consumer woken by a live feed: `next` waits for the stream's next events, no polling.
struct Follower<R: Rebuild = Plain> {
    client: Client,
    stream: String,
    consumer: Consumer<R>,
    tail: Option<Tail>,
}

impl<R: Rebuild> Follower<R> {
    fn new(client: Client, stream: String, consumer: Consumer<R>) -> Self {
        Follower { client, stream, consumer, tail: None }
    }

    async fn next(&mut self, wait: Duration) -> Result<Vec<Event>> {
        let evs = self.consumer.poll(1 << 20).await?;
        if !evs.is_empty() {
            return Ok(evs);
        }
        if self.tail.is_none() {
            self.tail = self.client.tail(&self.stream, self.consumer.cursor()).await.ok();
        }
        match &mut self.tail {
            Some(t) => match tokio::time::timeout(wait, t.next()).await {
                Ok(Some(Ok(_))) | Err(_) => {}
                Ok(_) => self.tail = None,
            },
            None => tokio::time::sleep(wait).await,
        }
        if let Some(t) = &mut self.tail {
            while let Some(Some(_)) = t.next().now_or_never() {}
        }
        Ok(self.consumer.poll(1 << 20).await?)
    }
}

type Reply = oneshot::Sender<std::result::Result<(), String>>;

/// One writer log, many callers: what arrives while an append is in flight goes in the next
/// batch (a client-side group commit). Each caller is answered once its event is durable.
#[derive(Clone)]
struct Appender(mpsc::Sender<(Vec<u8>, String, Reply)>);

impl Appender {
    fn spawn(client: &Client, stream: &str, writer: &str) -> Appender {
        let (tx, mut rx) = mpsc::channel::<(Vec<u8>, String, Reply)>(65536);
        let mut p = client.producer(stream, writer);
        tokio::spawn(async move {
            while let Some(first) = rx.recv().await {
                let mut batch = vec![first];
                while batch.len() < 2048 {
                    match rx.try_recv() {
                        Ok(x) => batch.push(x),
                        Err(_) => break,
                    }
                }
                let mut r = Ok(());
                for (payload, id, _) in &batch {
                    p.send(now_us(), id.as_bytes(), payload);
                    if p.is_full() {
                        if let Err(e) = p.flush().await {
                            r = Err(format!("{e:#}"));
                        }
                    }
                }
                if r.is_ok() {
                    r = p.sync().await.map_err(|e| format!("{e:#}"));
                }
                for (_, _, reply) in batch {
                    let _ = reply.send(r.clone());
                }
            }
        });
        Appender(tx)
    }

    async fn append(&self, payload: Vec<u8>, id: String) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.0.send((payload, id, tx)).await.ok().context("appender gone")?;
        rx.await?.map_err(|e| anyhow::anyhow!(e))
    }
}

#[async_trait::async_trait]
impl Backend for Leader0Backend {
    fn name(&self) -> &'static str {
        "leader0"
    }

    async fn start(self: Arc<Self>, stats: Arc<Stats>) -> Result<()> {
        let _ = self.stats.set(stats.clone());
        if self.listen {
            let hub = Hub::new(stats.clone());
            let mut feeds = vec![];
            for f in 0..*FEEDS {
                let c = Client::connect(&self.nodes, &self.token)?;
                let many = c.subscribe_many(&[format!("{}/listen-seed-{f}", self.tenant)]).await?;
                let (tx, rx) = mpsc::unbounded_channel();
                tokio::spawn(feed(c, many, rx, hub.clone()));
                feeds.push(tx);
            }
            let _ = self.feeds.set(feeds);
        }
        for k in 0..self.orchestrators {
            let me = self.clone();
            let stats = stats.clone();
            ORCH_RT.spawn(async move {
                let mut orch = match Orchestrator::new(&me, k).await {
                    Ok(o) => o,
                    Err(e) => return eprintln!("orchestrator {k}: {e:#}"),
                };
                loop {
                    if let Err(e) = orch.step(&me, &stats).await {
                        eprintln!("orchestrator {k}: {e:#}");
                        stats.errors.fetch_add(1, Relaxed);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            });
        }
        // each worker commits its shard's position: every task before it is finished
        for w in 0..self.workers {
            let me = self.clone();
            tokio::spawn(async move {
                let group = format!("worker-{w}");
                let stream = format!("{}/queue/{w}", me.tenant);
                loop {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let c = me.commits[w].lock().dirty.take();
                    if let Some(c) = c {
                        let _ = me.client.commit(&group, &stream, &c).await;
                    }
                }
            });
        }
        Ok(())
    }

    async fn submit(&self, wf: u64, pr: &Pr) -> Result<()> {
        let m = Msg::Submit { wf, pr: pr.clone(), at_us: now_us() };
        let k = self.orch_of(wf);
        self.webhooks[k].append(serde_json::to_vec(&m)?, format!("submit-{wf}")).await
    }

    async fn claim(&self, w: usize, max: usize) -> Result<Vec<Claimed>> {
        let mut shard = self.shards[w].lock().await;
        if shard.buffer.is_empty() {
            let evs = shard.follower.next(Duration::from_millis(100)).await?;
            if !evs.is_empty() {
                let cursor = shard.follower.consumer.cursor().clone();
                let mut c = self.commits[w].lock();
                let poll = c.next;
                c.next += 1;
                c.polls.push_back((poll, cursor, evs.len()));
                drop(c);
                for e in evs {
                    let task: Task = serde_json::from_slice(&e.payload)?;
                    shard.buffer.push_back(Claimed { task, handle: poll });
                }
            }
        }
        let n = max.min(shard.buffer.len());
        Ok(shard.buffer.drain(..n).collect())
    }

    async fn open_session(&self, c: &Claimed) -> Result<Box<dyn Session>> {
        let stream = c.task.session(&self.tenant);
        if let Some(feeds) = self.feeds.get() {
            // the listener is on the feed before the session writes: it misses nothing
            let f = (xxhash_rust::xxh3::xxh3_64(stream.as_bytes()) % *FEEDS as u64) as usize;
            let (tx, rx) = oneshot::channel();
            let t0 = Instant::now();
            feeds[f].send(FeedReq::Join(stream.clone(), tx)).ok().context("feed gone")?;
            tokio::time::timeout(Duration::from_secs(10), rx).await.context("join timed out")??
                .map_err(|e| anyhow::anyhow!("join refused: {e}"))?;
            self.stats.get().unwrap().join.record(t0.elapsed().as_micros() as u64);
        }
        let on = self.full_context.then(leader0_client_agents::Extents::default);
        let p = self.client.producer(&stream, "agent");
        let p = p.with_hook(leader0_client_agents::ExtentsWriter::new(on));
        Ok(Box::new(PcSession { p, stats: self.stats.get().unwrap().clone() }))
    }

    async fn complete(&self, w: usize, c: &Claimed, o: &Outcome) -> Result<()> {
        let m = Msg::Done {
            task: c.task.clone(), ok: o.ok, result: o.result.clone(), at_us: now_us(), finished_us: o.finished_us,
        };
        let k = self.orch_of(c.task.wf);
        self.outcomes[w][k].append(serde_json::to_vec(&m)?, c.task.attempt_id()).await?;
        self.commits[w].lock().done(c.handle);
        Ok(())
    }

    async fn heartbeat(&self, _w: usize, _running: &[i64]) -> Result<()> {
        Ok(()) // a shard has one owner: nothing to renew
    }

    async fn watch(&self, c: &Claimed, stats: &Stats) -> Result<()> {
        let stream = c.task.session(&self.tenant);
        let consumer = self.client.consumer_at(&stream, Cursor::new())
            .with_hook(ExtentsReader::new(self.full_context));
        let mut f = Follower::new(self.client.clone(), stream, consumer);
        loop {
            for e in f.next(Duration::from_secs(1)).await? {
                let body: Value = serde_json::from_slice(&e.payload)?;
                stats.watch.record(now_us().saturating_sub(body["ts_us"].as_u64().unwrap_or(0)));
                if body["kind"] == "session.finished" {
                    return Ok(());
                }
            }
        }
    }

    async fn storage(&self) -> Result<Value> {
        let stored = self.client.stored(&format!("{}/", self.tenant)).await;
        // (data directories hold preallocated segments: their size is not what is stored)
        let dirs: Vec<u64> = self.data_dirs.iter().map(|d| crate::stats::du(d)).collect();
        Ok(json!({"data_dir_allocated_bytes": dirs,
                  "stored_by_node": stored, "nodes": self.nodes, "token_set": !self.token.is_empty()}))
    }
}

/// One shared feed: joins and leaves go in one change per wakeup; each member's events go to
/// its session's listener; a member leaves after its session's last event.
async fn feed(
    _client: Client,
    mut many: leader0_wire::client::Many,
    mut rx: mpsc::UnboundedReceiver<FeedReq>,
    hub: Arc<Hub>,
) {
    use leader0_wire::client::Fed;
    let mut joining: HashMap<String, oneshot::Sender<Result<(), String>>> = HashMap::new();
    let mut leave: Vec<String> = vec![];
    loop {
        tokio::select! {
            r = rx.recv() => {
                let Some(r) = r else { return };
                let mut add = vec![];
                let mut take = |r| match r {
                    FeedReq::Join(s, tx) => { hub.register(&s); add.push(s.clone()); joining.insert(s, tx); }
                    FeedReq::Leave(s) => leave.push(s),
                };
                take(r);
                while let Ok(r) = rx.try_recv() { take(r) }
                let remove = std::mem::take(&mut leave);
                if let Err(e) = many.change(&add, &remove).await {
                    for s in add { if let Some(tx) = joining.remove(&s) { let _ = tx.send(Err(format!("{e:#}"))); } }
                }
            }
            m = many.next() => {
                match m {
                    Some(Ok(Fed::Batch(b))) => {
                        let stream = b.id.log.stream.clone();
                        let mut last = false;
                        let _ = b.visit_events(|seq, _t, payload| {
                            let (ts, fin) = head(payload);
                            last |= hub.deliver(&stream, seq as u32, ts, fin);
                        });
                        if last { leave.push(stream) }
                    }
                    Some(Ok(Fed::Changed(c))) => {
                        for s in c.added { if let Some(tx) = joining.remove(&s) { let _ = tx.send(Ok(())); } }
                        for (s, why) in c.refused { if let Some(tx) = joining.remove(&s) { let _ = tx.send(Err(why)); } }
                    }
                    Some(Err(e)) => { eprintln!("feed: {e:#}"); return }
                    None => { eprintln!("feed: connection closed"); return }
                }
            }
        }
    }
}

struct PcSession {
    p: Producer<leader0_client_agents::ExtentsWriter>,
    stats: Arc<Stats>,
}

#[async_trait::async_trait]
impl Session for PcSession {
    async fn append(&mut self, e: SessionEvent) -> Result<()> {
        let t0 = Instant::now();
        self.p.send(now_us(), b"", e.json.as_bytes());
        self.p.sync().await?;
        self.stats.append.record(t0.elapsed().as_micros() as u64);
        Ok(())
    }

    async fn close(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

/// One orchestrator shard: event-sourced workflow state.
struct Orchestrator {
    k: usize,
    inbox: Follower,
    queues: Vec<Producer>,
    state_log: Producer,
    history: HashMap<u64, Producer>,
    wfs: HashMap<u64, Wf>,
    last_commit: Instant,
    /// queue producers whose buffer is a batch's worth: flushed before more is added
    full: Vec<usize>,
}

impl Orchestrator {
    async fn new(b: &Leader0Backend, k: usize) -> Result<Orchestrator> {
        let c = Client::connect(&b.nodes, &b.token)?;
        let stream = format!("{}/orch/{k}", b.tenant);
        let start = Start::Committed { or: Box::new(Start::Beginning) };
        let consumer = c.consumer(&stream, &format!("orch-{k}"), start).await?;
        let writer = format!("orch-{k}");
        let queues = (0..b.workers)
            .map(|w| c.producer(&format!("{}/queue/{w}", b.tenant), &writer))
            .collect();
        let state_log = c.producer(&format!("{}/orch/state", b.tenant), &writer);
        Ok(Orchestrator {
            k,
            inbox: Follower::new(c, stream, consumer),
            queues,
            state_log,
            history: HashMap::new(),
            wfs: HashMap::new(),
            last_commit: Instant::now(),
            full: vec![],
        })
        // (a restarted orchestrator would first rebuild `wfs` from `Client::restore` of its
        // workflows' checkpoints; the benchmark does not restart it)
    }

    fn dispatch(&mut self, workers: usize, tasks: &[Task]) {
        for t in tasks {
            let w = (xxhash_rust::xxh3::xxh3_64(t.id().as_bytes()) % workers as u64) as usize;
            let body = serde_json::to_vec(t).unwrap();
            self.queues[w].send(now_us(), t.attempt_id().as_bytes(), &body);
            self.full.extend(self.queues[w].is_full().then_some(w));
        }
    }

    fn history(&mut self, b: &Leader0Backend, wf: u64, kind: &str, body: Value) {
        let p = (self.history.entry(wf))
            .or_insert_with(|| b.client.producer(&format!("{}/workflows/{wf}", b.tenant), "orch"));
        let ev = json!({"kind": kind, "ts_us": now_us(), "body": body});
        p.send(now_us(), b"", &serde_json::to_vec(&ev).unwrap());
    }

    async fn step(&mut self, b: &Leader0Backend, stats: &Stats) -> Result<()> {
        let evs = self.inbox.next(Duration::from_millis(100)).await?;
        if evs.is_empty() {
            return Ok(());
        }
        let mut lags = vec![];
        let mut dirty = vec![];
        let mut finished = vec![];
        for e in evs {
            for w in std::mem::take(&mut self.full) {
                self.queues[w].flush().await?;
            }
            match serde_json::from_slice::<Msg>(&e.payload)? {
                Msg::Submit { wf, pr, at_us } => {
                    if self.wfs.contains_key(&wf) {
                        continue;
                    }
                    let tasks = model::initial_tasks(wf, &pr);
                    self.history(b, wf, "started", json!({"repo": pr.repo, "number": pr.number}));
                    self.wfs.insert(wf, Wf { pr, stage: Kind::Plan, pending: tasks.len() as u32,
                                             results: BTreeMap::new(), attempts: BTreeMap::new(),
                                             started_us: at_us });
                    self.dispatch(b.workers, &tasks);
                    dirty.push(wf);
                }
                Msg::Done { task, ok, result, at_us, finished_us } => {
                    lags.push(at_us);
                    let Some(w) = self.wfs.get_mut(&task.wf) else { continue };
                    let current = w.attempts.get(&task.index).copied().unwrap_or(1);
                    if w.stage != task.kind || w.results.contains_key(&task.index) || task.attempt != current {
                        continue; // an outcome seen before (a resend, a replay after a restart)
                    }
                    let o = Outcome { ok, result: result.clone(), tokens: Default::default(), events: 0, bytes: 0,
                                      finished_us };
                    if let Some(again) = model::retry(&task, &o) {
                        stats.retries.fetch_add(1, Relaxed);
                        w.attempts.insert(task.index, again.attempt);
                        dirty.push(task.wf);
                        self.dispatch(b.workers, &[again]);
                        continue;
                    }
                    if !ok {
                        stats.failed_fixes.fetch_add(1, Relaxed);
                    }
                    w.results.insert(task.index, result);
                    w.pending -= 1;
                    dirty.push(task.wf);
                    if w.pending > 0 {
                        continue;
                    }
                    let results: Vec<Value> = w.results.values().cloned().collect();
                    let pr = w.pr.clone();
                    match model::next_stage(task.wf, &pr, task.kind, &results, finished_us) {
                        Some(next) => {
                            let w = self.wfs.get_mut(&task.wf).unwrap();
                            w.stage = next[0].kind;
                            w.pending = next.len() as u32;
                            w.results.clear();
                            w.attempts.clear();
                            let body = json!({"done": task.kind.as_str(), "next": next[0].kind.as_str(), "tasks": next.len()});
                            self.history(b, task.wf, "stage", body);
                            self.dispatch(b.workers, &next);
                        }
                        None => {
                            self.history(b, task.wf, "finished", results.last().cloned().unwrap_or_default());
                            finished.push(task.wf);
                        }
                    }
                }
            }
        }
        dirty.sort_unstable();
        dirty.dedup();
        for wf in &dirty {
            let v = match self.wfs.get(wf) {
                Some(w) if !finished.contains(wf) => serde_json::to_vec(w)?,
                _ => b"{\"done\":true}".to_vec(),
            };
            self.state_log.put(now_us(), wf.to_string().as_bytes(), &v);
            if self.state_log.is_full() {
                self.state_log.flush().await?;
            }
        }
        // everything decided is durable before the inbox's position moves past it
        let queues = futures::future::try_join_all(self.queues.iter_mut().map(|p| p.sync()));
        // (only the workflows this step touched have anything to send)
        let touched: std::collections::HashSet<u64> = dirty.iter().copied().collect();
        let hist = futures::future::try_join_all(
            (self.history.iter_mut()).filter(|(wf, _)| touched.contains(wf)).map(|(_, p)| p.sync()),
        );
        let (a, h, s) = tokio::join!(queues, hist, self.state_log.sync());
        a?;
        h?;
        s?;
        let now = now_us();
        for at in lags {
            stats.fanin.record(now.saturating_sub(at));
        }
        for wf in finished {
            if let Some(w) = self.wfs.remove(&wf) {
                stats.workflow.record(now.saturating_sub(w.started_us));
                stats.workflows.fetch_add(1, Relaxed);
            }
            self.history.remove(&wf);
        }
        if self.last_commit.elapsed() > Duration::from_millis(500) {
            self.inbox.consumer.commit().await?;
            self.last_commit = Instant::now();
        }
        let _ = self.k;
        Ok(())
    }
}
