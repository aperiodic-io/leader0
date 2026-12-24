//! Owned streams under deterministic simulation: three real nodes (`Node::run`, as
//! `leader0-node serve` runs one) and the SDK's owners, competing for one stream, on turmoil's
//! simulated network, clock and disks. A seed draws every message's latency, every disk step's
//! time, the faults and what the owners do, so a failing seed replays: it prints its trace, and
//! goes in `KEPT`. The invariants are the model's (`crates/models/src/owned.rs`,
//! `OwnedStreams`), as clients see them:
//! - `NoLostAck`: a claim holds every event acknowledged before it, at its number, and no
//!   number is acknowledged for two events;
//! - `RefusedNotAcked`: an event refused is not in the log;
//! - `ReadsOnlyLog`: what any node read out is the log's, at its number;
//! - `CheckpointOnLog`: a claim's checkpoint is the log's event at its number;
//! - `IdleReadsEverywhere`: once the faults end, every node reads out the whole log.
//!
//! `RUSTFLAGS="--cfg tokio_unstable" cargo test -p leader0-cluster --features sim --test
//! sim_owned` (`LEADER0_SIM_SEEDS=<from>..<to>`: these seeds in place of the first 100;
//! `LEADER0_SIM_SEED=<s>`: that one, its trace printed whatever it ends in). A process runs one
//! seed at a time (`ONE`): `scripts/sim.sh <from> <to>` splits a range over a process for each CPU.

use bytes::Bytes;
use leader0_client::owned::{ControlEvent, Owner};
use leader0_cluster::client::MeshClient;
use leader0_cluster::node::{Node, NodeConfig, PeerConfig};
use leader0_cluster::proto::{Batch, Control, Kind};
use leader0_storage::sim::{power_off, slow_disk};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Seeds that failed on the code before a fix: (seed, what they found). Checked with that fix
/// taken out again whenever a change here makes a seed another run.
const KEPT: [(u64, &str); 2] = [
    (
        1,
        "a copy counted after a newer owner's promise: a number for two events",
    ),
    (
        38,
        "a copy counted after a newer owner's promise: an event lost",
    ),
];

const NODES: [&str; 3] = ["n0", "n1", "n2"];
const OWNERS: [&str; 3] = ["o0", "o1", "o2"];
const STREAM: &str = "o/s";
/// How long the faults last, and the longest the cluster may take to serve everything after.
const FAULTS_MS: u64 = 8_000;
const HEALED_MS: u64 = 60_000;

/// An event as its owner sent it: its number is what an acknowledgement or a read gives it.
type Log = BTreeMap<u64, Bytes>;

/// What the clients saw, and the first thing wrong with it.
#[derive(Default)]
struct Seen {
    epoch: u64,
    events: u64,
    claims: u64,
    acked: Log,
    refused: BTreeSet<Bytes>,
    read: BTreeSet<(u64, Bytes)>,
    trace: Vec<String>,
    wrong: Option<String>,
    healed: bool,
    done: bool,
    /// The simulation's time, in ms (its driver's steps).
    ms: u64,
    /// Nodes whose log failed a sync: they exited, and their service manager restarts them.
    exited: [bool; 3],
    /// Nodes started with a sync of their log to fail: no other has a reason to exit.
    armed: [bool; 3],
}

fn text(p: &Bytes) -> String {
    String::from_utf8_lossy(p).into_owned()
}

impl Seen {
    /// Node `i`'s process ended.
    fn ended(&mut self, i: usize, e: Option<anyhow::Error>) {
        match e {
            None if self.armed[i] => self.exited[i] = true,
            None => self.wrong(format!("n{i} exited, and no sync of its log failed")),
            Some(e) => self.wrong(format!("n{i} did not start: {e:#}")),
        }
    }

    fn say(&mut self, what: String) {
        self.trace.push(format!("{:>6} ms  {what}", self.ms));
    }

    fn wrong(&mut self, what: String) {
        self.say(format!("WRONG: {what}"));
        self.wrong.get_or_insert(what);
    }

    fn ack(&mut self, seq: u64, p: &Bytes) {
        if let Some(old) = self.acked.insert(seq, p.clone()) {
            let (old, new) = (text(&old), text(p));
            self.wrong(format!(
                "NoLostAck: {seq} acknowledged for {old} and for {new}"
            ));
        }
    }

    /// `log`, as a claim holds it, against the events acknowledged before that claim.
    fn holds(&mut self, who: &str, log: &Log, before: &Log) {
        for (seq, p) in before {
            if log.get(seq) != Some(p) {
                let (p, got) = (text(p), log.get(seq).map(text));
                self.wrong(format!(
                    "NoLostAck: {seq} acknowledged for {p}, {who} holds {got:?}"
                ));
            }
        }
        let mut at: BTreeMap<&Bytes, u64> = BTreeMap::new();
        for (seq, p) in log {
            if self.refused.contains(p) {
                self.wrong(format!(
                    "RefusedNotAcked: {} refused, {seq} for {who}",
                    text(p)
                ));
            }
            if let Some(other) = at.insert(p, *seq) {
                self.wrong(format!("{} is {other} and {seq} for {who}", text(p)));
            }
        }
    }

    /// An event node `node` reads out, whatever that read ends in; `log`, what it read before.
    fn read_out(&mut self, node: usize, seq: u64, p: Bytes, log: &mut Log) {
        if self.read.insert((seq, p.clone())) {
            self.say(format!("n{node} reads out {} at {seq}", text(&p)));
        }
        if let Some(old) = log.insert(seq, p.clone()) {
            let (old, new) = (text(&old), text(&p));
            self.wrong(format!(
                "ReadsOnlyLog: n{node} reads out {seq} twice, as {old} and as {new}"
            ));
        }
    }

    /// An error of `who`'s, which the nodes may well answer, but not that they have nothing at
    /// a number acknowledged `before` it claimed.
    fn answered(&mut self, who: &str, e: &str, before: &Log) {
        self.say(format!("{who}: {e}"));
        let at = e.split_once("holds nothing at ");
        let at = at.and_then(|(_, s)| s.split(|c: char| !c.is_ascii_digit()).next());
        if let Some(p) = at.and_then(|s| before.get(&s.parse().ok()?)) {
            let p = text(p);
            self.wrong(format!("NoLostAck: {p} acknowledged, {who}: {e}"));
        }
    }

    /// Every event read out, against the log the last claim holds.
    fn reads(&mut self, log: &Log) {
        for (seq, p) in self.read.clone() {
            if log.get(&seq) != Some(&p) {
                let (p, is) = (text(&p), log.get(&seq).map(text));
                self.wrong(format!("ReadsOnlyLog: {seq} read as {p}, it is {is:?}"));
            }
        }
    }
}

type World = Arc<Mutex<Seen>>;

fn config(i: usize, dir: &std::path::Path) -> NodeConfig {
    let dir = dir.join(NODES[i]);
    let mut c = leader0_node::test_util::single(i as u32, NODES[i], dir, "t".into());
    c.listen_tcp = Some("0.0.0.0:7000".parse().unwrap());
    c.target_copies = 3;
    let peer = |j: usize| PeerConfig {
        id: j as u32,
        domain: NODES[j].into(),
        addr: format!("tcp://{}:7000", NODES[j]),
        group: None,
    };
    c.peers = (0..3).filter(|&j| j != i).map(peer).collect();
    c.rpc_timeout_ms = 1_000;
    c.repair_interval_ms = 500;
    c.segment_size = 1 << 20;
    c
}

fn client() -> Arc<MeshClient> {
    let at = |n| format!("tcp://{n}:7000").parse().unwrap();
    let mc = MeshClient::new(NODES.iter().map(at).collect(), "t".into()).unwrap();
    let mut mc = Arc::into_inner(mc).unwrap();
    mc.rpc_timeout = Duration::from_secs(3);
    Arc::new(mc)
}

/// The whole log as `o` holds it, `before` acknowledged before it claimed; None if its nodes
/// stopped answering.
async fn whole(w: &World, o: &Owner, before: &Log) -> Option<Log> {
    let (mut log, mut from) = (Log::new(), 0);
    while from < o.len() {
        let got = match o.read(from, 1 << 20).await {
            Ok(got) => got,
            Err(e) => {
                let who = format!("the claim at {}", o.epoch());
                let mut s = w.lock().unwrap();
                s.answered(&who, &format!("{e:#}"), before);
                return None;
            }
        };
        let Some((last, _)) = got.last() else {
            let what = format!("nothing read at {from} of {} events", o.len());
            w.lock().unwrap().wrong(what);
            return None;
        };
        from = last + 1;
        log.extend(got);
    }
    Some(log)
}

/// A claim on a node the seed picks, and the log it holds, checked.
async fn claim(
    w: &World,
    mc: &Arc<MeshClient>,
    who: &str,
    rng: &mut StdRng,
) -> Option<(Owner, Log)> {
    let node = rng.random_range(0..3);
    let (epoch, before) = {
        let mut s = w.lock().unwrap();
        s.epoch += 1;
        let epoch = s.epoch;
        s.say(format!("{who} claims at {epoch} on n{node}"));
        (epoch, s.acked.clone())
    };
    let o = Owner::takeover_on(mc.clone(), node, STREAM, epoch).await;
    let said = match &o {
        Ok(o) => format!("{} events", o.len()),
        Err(e) => format!("{e:#}"),
    };
    w.lock().unwrap().say(format!("{who} at {epoch}: {said}"));
    let o = o.ok()?;
    let who = format!("the claim at {epoch}");
    {
        let mut s = w.lock().unwrap();
        s.claims += 1;
        // (whatever its nodes answer to its reads)
        if let Some((last, p)) = before.last_key_value().filter(|b| *b.0 >= o.len()) {
            let (p, len) = (text(p), o.len());
            s.wrong(format!(
                "NoLostAck: {last} acknowledged for {p}, {who} has {len} events"
            ));
        }
    }
    let log = whole(w, &o, &before).await?;
    w.lock().unwrap().holds(&who, &log, &before);
    // (what is read is checked; an error is not)
    if let Ok(Some((k, state))) = o.read_checkpoint().await {
        let is = Bytes::from(ControlEvent::Checkpoint { state }.encode());
        if log.get(&k) != Some(&is) {
            let (is, got) = (text(&is), log.get(&k).map(text));
            let mut s = w.lock().unwrap();
            s.wrong(format!("CheckpointOnLog: {is} at {k} for {who}: {got:?}"));
        }
    }
    Some((o, log))
}

async fn append(w: &World, o: &mut Owner, who: &str, ckpt: bool) -> bool {
    let n = {
        let mut s = w.lock().unwrap();
        s.events += 1;
        s.events
    };
    let state = serde_json::json!({ "n": n });
    let (p, r) = if ckpt {
        let p = ControlEvent::Checkpoint {
            state: state.clone(),
        }
        .encode();
        (Bytes::from(p), o.checkpoint(n, state).await)
    } else {
        let p = Bytes::from(format!("e{n}"));
        let r = o.append(&[(n, &p)]).await;
        (p, r)
    };
    let (mut s, epoch) = (w.lock().unwrap(), o.epoch());
    match r {
        Ok(seq) => {
            s.say(format!("{who} at {epoch}: {} is {seq}", text(&p)));
            s.ack(seq, &p);
            true
        }
        Err(e) => {
            s.say(format!("{who} at {epoch}: {}: {e:#}", text(&p)));
            if !e.outcome_unknown() {
                s.refused.insert(p);
            }
            false
        }
    }
}

/// An owner's process: it claims the stream, appends until it is told no, and claims again. Once
/// the faults end the first of them claims a last time, and has every node read out the log.
async fn owner(w: World, k: usize, seed: u64) -> turmoil::Result {
    let (who, mc) = (OWNERS[k], client());
    let mut rng = StdRng::seed_from_u64(seed ^ ((k as u64 + 1) << 32));
    let healed = || w.lock().unwrap().healed;
    while !healed() {
        if let Some((mut o, _)) = claim(&w, &mc, who, &mut rng).await {
            for _ in 0..rng.random_range(1..20) {
                let ckpt = rng.random_bool(0.2);
                if healed() || !append(&w, &mut o, who, ckpt).await {
                    break;
                }
                pause(&mut rng, 30).await;
            }
        }
        pause(&mut rng, 300).await;
    }
    if k != 0 {
        return Ok(());
    }
    loop {
        let before = w.lock().unwrap().acked.clone();
        if let Some((mut o, mut log)) = claim(&w, &mc, who, &mut rng).await
            && append(&w, &mut o, who, false).await
            && let Some(l) = whole(&w, &o, &before).await
        {
            log.extend(l);
            for node in 0..3 {
                while read(&w, &mc, node).await.is_none_or(|got| got != log) {
                    pause(&mut rng, 100).await;
                }
            }
            let mut s = w.lock().unwrap();
            let acked = s.acked.clone();
            s.holds("the last claim", &log, &acked);
            s.reads(&log);
            s.done = true;
            break;
        }
        pause(&mut rng, 300).await;
    }
    Ok(())
}

async fn pause(rng: &mut StdRng, most_ms: u64) {
    tokio::time::sleep(Duration::from_millis(rng.random_range(1..most_ms))).await;
}

/// What a reader reads out of node `node` from the stream's start; None if it stopped answering.
async fn read(w: &World, mc: &MeshClient, node: usize) -> Option<Log> {
    let (mut cursor, mut log) = (BTreeMap::<(String, u64), u64>::new(), Log::new());
    loop {
        let req = Control::ReadCursor {
            stream: STREAM.into(),
            cursor: (cursor.iter())
                .map(|((w, e), s)| (w.clone(), *e, *s))
                .collect(),
            max_bytes: 1 << 16,
            times: false,
        };
        let body = Bytes::from(serde_json::to_vec(&req).unwrap());
        let f = mc.call(node, Kind::Control, body).await.ok()?;
        if f.kind != Kind::Batches {
            return None;
        }
        if f.body.is_empty() {
            return Some(log);
        }
        let mut b = f.body;
        while b.len() >= 4 {
            let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
            let x = Batch::parse(b.slice(4..4 + n)).unwrap();
            b = b.slice(4 + n..);
            for (seq, e) in (x.id.first_seq..).zip(x.events()) {
                (w.lock().unwrap()).read_out(node, seq, e.payload, &mut log);
            }
            cursor.insert((x.id.log.writer.clone(), x.id.log.epoch), x.end_seq());
        }
    }
}

/// A reader of any node, while the faults last.
async fn reader(w: World, seed: u64) -> turmoil::Result {
    let (mc, mut rng) = (client(), StdRng::seed_from_u64(seed ^ 0x7265_6164));
    while !w.lock().unwrap().healed {
        let node = rng.random_range(0..3);
        read(&w, &mc, node).await;
        pause(&mut rng, 200).await;
    }
    Ok(())
}

/// Tasks numbered from a multiple of 64 on: a runtime drops a crashed host's tasks by their
/// number modulo its shards', which else goes on from one seed to the next in a process.
fn align_task_ids() {
    let rt = (tokio::runtime::Builder::new_current_thread().build()).unwrap();
    while !(rt.spawn(async {}).id().to_string())
        .parse::<u64>()
        .unwrap()
        .is_multiple_of(64)
    {}
}

/// The run a process is in: tasks are numbered, and panics heard, for the process.
static ONE: Mutex<()> = Mutex::new(());
/// The first panic of this run, whichever task or thread it ended: tokio keeps a task's to itself.
static PANIC: Mutex<Option<String>> = Mutex::new(None);

fn hear_panics() {
    static HOOK: std::sync::Once = std::sync::Once::new();
    HOOK.call_once(|| {
        let or = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |p| {
            let mut first = PANIC.lock().unwrap_or_else(|e| e.into_inner());
            first.get_or_insert_with(|| p.to_string());
            drop(first);
            or(p);
        }));
    });
}

/// One seed: what the clients saw, its trace and what was wrong in it.
fn run(seed: u64) -> Seen {
    if !cfg!(tokio_unstable) {
        panic!("build with RUSTFLAGS=\"--cfg tokio_unstable\": else no seed replays");
    }
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    hear_panics();
    *PANIC.lock().unwrap() = None;
    align_task_ids();
    let mut rng = StdRng::seed_from_u64(seed ^ 0x6661_756c_7473);
    slow_disk(seed, 20);
    let mut b = turmoil::Builder::new();
    b.rng_seed(seed)
        .simulation_duration(Duration::from_secs(3_600))
        .min_message_latency(Duration::from_millis(1))
        .max_message_latency(Duration::from_millis(5))
        .tcp_capacity(4_096);
    b.fs().block_size([512, 4_096][(seed % 2) as usize]);
    let mut sim = b.build();
    let tmp = tempfile::tempdir().unwrap();
    let w = World::default();
    for (i, n) in NODES.iter().enumerate() {
        let (cfg, w) = (config(i, tmp.path()), w.clone());
        let starts = Arc::new(Mutex::new(StdRng::seed_from_u64(rng.random())));
        sim.host(*n, move || {
            let (mut cfg, w) = (cfg.clone(), w.clone());
            let mut rng = starts.lock().unwrap();
            // (a sync of its log that fails, in one start of four: the node exits)
            let fail = rng.random_bool(0.25).then(|| rng.random_range(1..100));
            let fail = fail.filter(|_| !w.lock().unwrap().healed);
            w.lock().unwrap().armed[i] = fail.is_some();
            cfg.storage_failpoints.fail_data_sync_after = fail;
            async move {
                let r = Node::run(cfg, |_| std::future::pending::<()>()).await;
                w.lock().unwrap().ended(i, r.err());
                std::future::pending().await
            }
        });
    }
    for (k, o) in OWNERS.iter().enumerate() {
        sim.client(*o, owner(w.clone(), k, seed));
    }
    sim.client("reader", reader(w.clone(), seed));
    let others: Vec<&str> = NODES
        .iter()
        .chain(&OWNERS)
        .chain(&["reader"])
        .copied()
        .collect();
    // the node down, and when it is started again
    let mut down: Option<(usize, u64)> = None;
    for ms in 1.. {
        w.lock().unwrap().ms = ms;
        if let Err(e) = sim.step() {
            w.lock().unwrap().wrong(format!("the simulation: {e}"));
        }
        if let Some(p) = PANIC.lock().unwrap().take() {
            w.lock().unwrap().wrong(p);
        }
        {
            let mut s = w.lock().unwrap();
            if ms == FAULTS_MS + HEALED_MS {
                s.wrong("IdleReadsEverywhere: not every node reads out the log".into());
            }
            if s.wrong.is_some() || s.done {
                break;
            }
        }
        if let Some((n, _)) = down.take_if(|d| ms >= d.1) {
            w.lock().unwrap().say(format!("n{n} starts"));
            power_off(|| sim.bounce(NODES[n]));
        }
        // (the service manager's restart of a node that exited: with the power lost, at times)
        let exited = w.lock().unwrap().exited.iter().position(|&x| x);
        if let Some(n) = exited {
            w.lock().unwrap().exited[n] = false;
            // (what the sync did not reach is lost with the power, or still there to read)
            match rng.random_bool(0.5) {
                true => lose_power(
                    &w,
                    &mut sim,
                    n,
                    "its log's sync failed, then its power lost",
                ),
                false => (w.lock().unwrap()).say(format!("n{n} started: its log's sync failed")),
            }
            power_off(|| sim.bounce(NODES[n]));
        }
        if ms == FAULTS_MS {
            for a in NODES {
                for b in others.iter().copied().filter(|b| *b != a) {
                    sim.release(a, b);
                    sim.repair(a, b);
                    sim.set_link_latency(a, b, Duration::from_millis(2));
                }
            }
            let mut s = w.lock().unwrap();
            s.say("the faults end".into());
            s.healed = true;
        }
        if ms < FAULTS_MS && ms % 50 == 0 {
            let n = rng.random_range(0..3);
            let (a, b) = (NODES[n], others[rng.random_range(0..others.len())]);
            if a == b {
                continue;
            }
            match rng.random_range(0..12) {
                0 | 1 => sim.hold(a, b),
                2..5 => sim.release(a, b),
                5 => sim.partition(a, b),
                6 | 7 => sim.repair(a, b),
                8 => {
                    let ms = Duration::from_millis(rng.random_range(1..200));
                    sim.set_link_latency(a, b, ms);
                }
                9 if down.is_none() => {
                    lose_power(&w, &mut sim, n, "its power lost");
                    down = Some((n, ms + rng.random_range(10..2_000)));
                }
                // (the process alone: what it wrote stays, synced or not)
                10 if down.is_none() => {
                    w.lock().unwrap().say(format!("n{n} killed, and started"));
                    power_off(|| sim.bounce(a));
                }
                _ => {}
            }
        }
    }
    power_off(|| drop(sim));
    std::mem::take(&mut *w.lock().unwrap())
}

fn lose_power(w: &World, sim: &mut turmoil::Sim<'_>, n: usize, why: &str) {
    w.lock().unwrap().say(format!("n{n} down: {why}"));
    power_off(|| sim.crash(NODES[n]));
}

fn seeds() -> Range<u64> {
    let of = |s: &str| s.parse().expect("a seed is a number");
    match std::env::var("LEADER0_SIM_SEEDS") {
        Err(_) => 0..100,
        Ok(r) => {
            let (a, b) = r.split_once("..").expect("<from>..<to>");
            let r = of(a)..of(b);
            assert!(!r.is_empty(), "no seed in {r:?}");
            r
        }
    }
}

/// The seeds the replay runs twice: the first of `seeds`, a twentieth of them.
fn replays() -> Range<u64> {
    let r = seeds();
    r.start..r.start + (r.end - r.start).div_ceil(20)
}

/// Runs each of `seeds`: the first that fails prints its trace, and all that do are named.
fn check(seeds: impl IntoIterator<Item = u64>) {
    let mut failed = vec![];
    let (mut n, mut sum) = (0, [0; 4]);
    for seed in seeds {
        let s = run(seed);
        n += 1;
        let of = [
            s.acked.len(),
            s.refused.len(),
            s.read.len(),
            s.claims as usize,
        ];
        (0..4).for_each(|i| sum[i] += of[i]);
        let Some(wrong) = s.wrong else {
            continue;
        };
        if failed.is_empty() {
            println!("{}\nseed {seed}, above", s.trace.join("\n"));
        }
        failed.push(format!("seed {seed}: {wrong}"));
    }
    println!("{n} seeds: [acked, refused, read, claims] {sum:?}");
    // (a run that does nothing breaks nothing: over many, each check has had something to check)
    let floor = [5 * n, n / 2, 5 * n, 3 * n];
    if n >= 50 && (0..4).any(|i| sum[i] < floor[i]) {
        failed.push(format!("too little happened: {sum:?}, at least {floor:?}"));
    }
    assert!(
        failed.is_empty(),
        "{}\n(LEADER0_SIM_SEED=<seed> replays one)",
        failed.join("\n")
    );
}

mod model_sim {
    use super::*;

    /// Why: a fence looked at before a store, a promise between two steps, a crash between a
    /// write and its answer: the orders an owner's requests, a claim's and a node's restart fall
    /// in are more than anyone lists, and in each what was acknowledged is there, once.
    #[test]
    fn no_schedule_loses_an_acknowledged_event_or_numbers_two_alike() {
        if let Ok(s) = std::env::var("LEADER0_SIM_SEED") {
            let seed = s.parse().expect("LEADER0_SIM_SEED is a number");
            let s = run(seed);
            println!("{}", s.trace.join("\n"));
            return assert_eq!(s.wrong, None, "seed {seed}");
        }
        check(KEPT.map(|(seed, _)| seed));
        check(seeds());
    }

    /// Why: a failing seed is worth nothing if it does not fail again: the same one runs the
    /// same steps at the same times, alone or after others.
    #[test]
    fn a_seed_replays_to_the_same_trace() {
        for seed in replays() {
            let first = run(seed).trace;
            assert!(first.len() > 20, "seed {seed}: {first:?}");
            let again = run(seed).trace;
            let at = (0..first.len()).find(|&i| first.get(i) != again.get(i));
            let from = at.map(|i| (i.saturating_sub(5), i));
            if let Some((a, b)) = from {
                panic!(
                    "seed {seed}, after\n{}\n first: {:?}\n again: {:?}",
                    first[a..b].join("\n"),
                    first.get(b),
                    again.get(b)
                );
            }
            assert_eq!(first.len(), again.len(), "seed {seed}");
        }
    }
}
