//! `streams`: many streams on running nodes (docs/proposals/500k-streams.md), in steps that a
//! gate names in turn (`--steps`), with a node killed, replaced or measured between two runs:
//!
//! - `load` gives each stream one batch;
//! - `positions` commits one reader group's position at the end of each stream;
//! - `mix` offers appends on an open loop, `--rate` a second in all, to `--active` of the streams
//!   and `--cold` percent of them to any, beside `--subscribers` live feeds of the active ones;
//! - `ends` asks each of the first `--copies` nodes for every stream's end, and fails if one is not
//!   where its last ack left it (of as many copies as nodes: every node is asked).
//!
//! An append's latency runs from when it was due, so a node that stalls is charged for every
//! append it held up, not for the one it was asked. How far each stream was written is kept in
//! `streams.seqs` beside the cluster file, for the next run. Each step prints one JSON line.

use crate::{Args, clock, percentile, wall_us};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use leader0_wire::client::{MeshClient, Refused};
use leader0_wire::proto::{Batch, Control, Kind, LogId, Subscribe};
use leader0_wire::transport::Addr;
use serde_json::{Value, json};
use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinSet;

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub enum Step {
    Load,
    Positions,
    Mix,
    Ends,
}

/// Connections the requests go over, and feeds a connection carries (a node takes 1,024).
const CONNS: usize = 8;
const FEEDS: usize = 1_000;
/// In a stream's sequence: an append of it is in flight.
const BUSY: u32 = 1 << 31;

/// The nodes, and what every step needs of them.
struct Nodes {
    addrs: Vec<Addr>,
    token: String,
    args: Args,
}

fn name(i: usize) -> String {
    format!("many/s{i:07}")
}

/// Stream `i`'s batch `seq`: one event, stamped with the time it was made.
fn batch(i: usize, seq: u32, size: usize) -> Result<Bytes> {
    let log = LogId {
        stream: name(i),
        writer: "w".into(),
        epoch: 1,
    };
    let (now, mut p) = (wall_us(), vec![b'x'; size.max(8)]);
    p[..8].copy_from_slice(&now.to_le_bytes());
    Batch::encode(&log, seq as u64, &[(now, &p[..])])
}

/// `n`, p50, p99, p99.9 and the longest of latencies in µs, in ms.
fn latency(v: &mut [u64]) -> Value {
    let mut at = |p| percentile(v, p) as f64 / 1000.0;
    json!({ "p50_ms": at(50.0), "p99_ms": at(99.0), "p999_ms": at(99.9), "max_ms": at(100.0), "n": v.len() })
}

/// The sequences kept of `n` streams: 0 for one never written.
fn kept(path: &Path, n: usize) -> Result<Vec<u32>> {
    let mut v = match std::fs::read(path) {
        Ok(b) => b
            .chunks_exact(4)
            .map(|c| u32::from_le_bytes(c.try_into().unwrap()))
            .collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => vec![],
        Err(e) => return Err(e).context("the kept sequences"),
    };
    v.resize(v.len().max(n), 0);
    Ok(v)
}

fn keep(path: &Path, seqs: &[AtomicU32]) -> Result<()> {
    let b: Vec<u8> = (seqs.iter())
        .flat_map(|s| (s.load(Relaxed) & !BUSY).to_le_bytes())
        .collect();
    std::fs::write(path, b).context("the kept sequences")
}

/// The stream an append goes to: one of the `active`, which are spread over the names, or with
/// `cold` any of them. `r` is a random number.
fn pick(streams: usize, active: usize, cold: bool, r: usize) -> usize {
    match cold {
        true => r % streams,
        false => r % active * (streams / active),
    }
}

impl Nodes {
    fn client(&self) -> Result<Arc<MeshClient>> {
        let mut c = Arc::into_inner(MeshClient::new(self.addrs.clone(), self.token.clone())?)
            .context("a client of its own")?;
        c.rpc_timeout = Duration::from_secs(10);
        Ok(Arc::new(c))
    }

    fn clients(&self) -> Result<Vec<Arc<MeshClient>>> {
        (0..CONNS).map(|_| self.client()).collect()
    }

    /// `f` of every stream, `--in-flight` at a time: how long each took, and all of them (s).
    async fn each<F, R>(&self, f: F) -> Result<(Vec<u64>, f64)>
    where
        F: Fn(Arc<MeshClient>, usize) -> R + Clone + Send + 'static,
        R: Future<Output = Result<()>> + Send,
    {
        let (next, n, start) = (
            Arc::new(AtomicUsize::new(0)),
            self.args.streams,
            clock::now(),
        );
        let (cs, mut js) = (self.clients()?, JoinSet::new());
        for w in 0..self.args.in_flight.max(1) {
            let (c, next, f) = (cs[w % CONNS].clone(), next.clone(), f.clone());
            js.spawn(async move {
                let mut lat = vec![];
                loop {
                    let i = next.fetch_add(1, Relaxed);
                    if i >= n {
                        return anyhow::Ok(lat);
                    }
                    let t = clock::now();
                    f(c.clone(), i).await.with_context(|| name(i))?;
                    lat.push(clock::elapsed(t).as_micros() as u64);
                }
            });
        }
        let (mut lat, mut failed) = (vec![], None);
        while let Some(l) = js.join_next().await {
            match l? {
                Ok(l) => lat.extend(l),
                // (no more are begun, and those in flight end: what they are acknowledged counts)
                Err(e) => {
                    next.store(n, Relaxed);
                    failed.get_or_insert(e);
                }
            }
        }
        if let Some(e) = failed {
            return Err(e);
        }
        Ok((lat, clock::elapsed(start).as_secs_f64()))
    }

    async fn load(&self, seqs: &Arc<Vec<AtomicU32>>) -> Result<Value> {
        let (size, copies, nodes, seqs) = (
            self.args.size,
            self.args.copies,
            self.addrs.len(),
            seqs.clone(),
        );
        let load = move |c: Arc<MeshClient>, i: usize| {
            let seqs = seqs.clone();
            async move {
                let seq = seqs[i].load(Relaxed);
                c.append(i % nodes, &batch(i, seq, size)?, copies).await?;
                seqs[i].store(seq + 1, Relaxed);
                Ok(())
            }
        };
        let (mut lat, secs) = self.each(load).await?;
        Ok(json!({ "step": "load", "per_s": lat.len() as f64 / secs, "ack": latency(&mut lat) }))
    }

    async fn positions(&self, seqs: &Arc<Vec<AtomicU32>>) -> Result<Value> {
        let (nodes, seqs) = (self.addrs.len(), seqs.clone());
        let commit = move |c: Arc<MeshClient>, i: usize| {
            let at = Control::Commit {
                group: "g".into(),
                stream: name(i),
                cursor: vec![("w".into(), 1, seqs[i].load(Relaxed) as u64)],
                generation: 0,
                missed: vec![],
            };
            async move { c.control(i % nodes, &at).await.map(drop) }
        };
        let (mut lat, secs) = self.each(commit).await?;
        Ok(
            json!({ "step": "positions", "per_s": lat.len() as f64 / secs, "ack": latency(&mut lat) }),
        )
    }

    /// Every stream's end, asked of each node with a copy, against the sequence last acknowledged.
    async fn ends(&self, seqs: &Arc<Vec<AtomicU32>>) -> Result<Value> {
        let nodes = self.addrs.len().min(self.args.copies as usize);
        let (seqs, short) = (seqs.clone(), Arc::new(AtomicU64::new(0)));
        let behind = short.clone();
        let end = move |c: Arc<MeshClient>, i: usize| {
            let (want, behind) = (seqs[i].load(Relaxed) as u64, behind.clone());
            async move {
                for node in 0..nodes {
                    let end = c.end(node, &name(i)).await?;
                    let at = end.iter().find(|x| x.0 == "w").map_or(0, |x| x.2);
                    if at != want && behind.fetch_add(1, Relaxed) < 5 {
                        let s = name(i);
                        eprintln!("{s} ends at {at} on node {node}, and {want} was acknowledged");
                    }
                }
                Ok(())
            }
        };
        let (lat, secs) = self.each(end).await?;
        let short = short.load(Relaxed);
        ensure!(
            short == 0,
            "{short} ends of {} streams are not where they were acknowledged",
            lat.len()
        );
        Ok(json!({ "step": "ends", "per_s": lat.len() as f64 / secs, "streams": lat.len() }))
    }

    /// The live feeds of the active streams, each confirmed: what they are delivered goes to
    /// `e2e` (µs since the event was made) until the connections are dropped, and one that ends
    /// before then is counted.
    async fn feeds(
        &self,
        e2e: &Arc<Mutex<Vec<u64>>>,
        ended: &Arc<AtomicU64>,
    ) -> Result<Vec<Arc<MeshClient>>> {
        let (a, nodes, mut conns, mut opening) =
            (&self.args, self.addrs.len(), vec![], JoinSet::new());
        for f in 0..a.subscribers {
            if f % FEEDS == 0 {
                conns.push(self.client()?);
            }
            let (c, e2e, ended) = (conns[f / FEEDS].clone(), e2e.clone(), ended.clone());
            let stream = name(pick(a.streams, self.active(), false, f));
            opening.spawn(async move {
                let cursor = c.end(f % nodes, &stream).await?;
                let mut rx = c
                    .subscribe_raw(f % nodes, &Subscribe { stream, cursor })
                    .await?;
                let first = rx.recv().await.context("a feed closed as it opened")?;
                ensure!(
                    first.kind == Kind::Push,
                    "a feed was refused: {:?}",
                    first.body
                );
                tokio::spawn(async move {
                    while let Some(f) = rx.recv().await.filter(|f| f.kind == Kind::Push) {
                        let Ok(b) = Batch::parse(f.body) else {
                            continue;
                        };
                        let now = wall_us();
                        let made = b
                            .events()
                            .map(|e| u64::from_le_bytes(e.payload[..8].try_into().unwrap()));
                        e2e.lock()
                            .unwrap()
                            .extend(made.map(|t| now.saturating_sub(t)));
                    }
                    ended.fetch_add(1, Relaxed);
                });
                anyhow::Ok(())
            });
        }
        while let Some(r) = opening.join_next().await {
            r??;
        }
        Ok(conns)
    }

    fn active(&self) -> usize {
        self.args.active.clamp(1, self.args.streams)
    }

    async fn mix(&self, seqs: &Arc<Vec<AtomicU32>>) -> Result<Value> {
        let (a, nodes, active) = (&self.args, self.addrs.len(), self.active());
        ensure!(a.rate > 0, "the mix wants --rate, its appends a second");
        let (e2e, ended) = (Arc::default(), Arc::default());
        let feeds = self.feeds(&e2e, &ended).await?;
        let (warm, cool) = (Arc::new(Mutex::new(vec![])), Arc::new(Mutex::new(vec![])));
        let (errors, mut unsent, mut sent) = (Arc::new(AtomicU64::new(0)), 0u64, 0u64);
        let (cs, mut js, start) = (self.clients()?, JoinSet::new(), clock::now());
        let warmup = Duration::from_secs(a.warmup);
        let all = (a.warmup + a.duration) * a.rate;
        let (mut warming, mut failed) = (true, None);
        while sent < all && failed.is_none() {
            if warming && clock::elapsed(start) >= warmup {
                (warming, *e2e.lock().unwrap()) = (false, vec![]);
            }
            let due = (clock::elapsed(start).as_secs_f64() * a.rate as f64) as u64;
            while sent < due.min(all) {
                let at = Duration::from_secs_f64(sent as f64 / a.rate as f64);
                sent += 1;
                let cold = rand::random_range(0..100) < a.cold;
                // (a stream's appends follow one another, so one with an append in flight is
                // passed over for another; 16 busy in a row is a node that has stopped)
                let free = |i: &usize| seqs[*i].fetch_or(BUSY, Relaxed) & BUSY == 0;
                let mut any = (0..16)
                    .map(|_| pick(a.streams, active, cold, rand::random_range(0..usize::MAX)));
                let Some(i) = any.find(free) else {
                    unsent += 1;
                    continue;
                };
                let seq = seqs[i].load(Relaxed) & !BUSY;
                let (c, seqs, errors) = (cs[i % CONNS].clone(), seqs.clone(), errors.clone());
                let lat = if cold { cool.clone() } else { warm.clone() };
                let (size, copies) = (a.size, a.copies);
                js.spawn(async move {
                    let b = batch(i, seq, size)?;
                    // (its outcome may be unknown: the same bytes again, as a client sends them)
                    while let Err(e) = c.append(i % nodes, &b, copies).await {
                        if e.downcast_ref::<Refused>().is_some() {
                            return Err(e.context(name(i)));
                        }
                        if errors.fetch_add(1, Relaxed) == 0 {
                            eprintln!("append: {e:#}");
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    if at >= warmup {
                        let took = clock::elapsed(start).saturating_sub(at);
                        lat.lock().unwrap().push(took.as_micros() as u64);
                    }
                    seqs[i].store(seq + 1, Relaxed);
                    anyhow::Ok(())
                });
            }
            while let Some(r) = js.try_join_next() {
                failed = failed.or(r?.err());
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        while let Some(r) = js.join_next().await {
            failed = failed.or(r?.err());
        }
        if let Some(e) = failed {
            return Err(e);
        }
        let secs = clock::elapsed(start).saturating_sub(warmup).as_secs_f64();
        // (the last events reach their feeds)
        tokio::time::sleep(Duration::from_secs(1)).await;
        let ended = ended.load(Relaxed);
        ensure!(ended == 0, "{ended} feeds ended during the mix");
        drop(feeds);
        // (every append is in `ack`, the ones that woke a quiet stream too: those are few, and
        // `quiet_ack` shows them alone)
        let (all, cool) = (&mut warm.lock().unwrap(), &mut cool.lock().unwrap());
        all.extend(cool.iter());
        Ok(json!({
            "step": "mix",
            "acked_per_s": all.len() as f64 / secs,
            "errors": errors.load(Relaxed),
            "unsent": unsent,
            "ack": latency(all),
            "quiet_ack": latency(cool),
            "e2e": latency(&mut e2e.lock().unwrap()),
        }))
    }
}

pub async fn run(args: Args, token: String, addrs: Vec<Addr>) -> Result<()> {
    ensure!(args.streams > 0, "--streams 0: none to drive");
    let path = args.cluster.with_file_name("streams.seqs");
    let nodes = Nodes { addrs, token, args };
    let seqs: Vec<_> = kept(&path, nodes.args.streams)?
        .into_iter()
        .map(AtomicU32::new)
        .collect();
    let seqs = Arc::new(seqs);
    for step in &nodes.args.steps {
        let line = match step {
            Step::Load => nodes.load(&seqs).await,
            Step::Positions => nodes.positions(&seqs).await,
            Step::Mix => nodes.mix(&seqs).await,
            Step::Ends => nodes.ends(&seqs).await,
        };
        // (of a step that failed too: what it was acknowledged, the next run goes on from)
        keep(&path, &seqs)?;
        let line = line?;
        crate::report(&nodes.args, &line.to_string())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The active streams are spread over the names (a node that keeps names in order must not
    /// have them side by side), each is picked, and a cold append may go to any stream.
    #[test]
    fn appends_go_to_the_active_streams_and_the_cold_ones_to_any() {
        let hot: std::collections::BTreeSet<_> =
            (0..1000).map(|r| pick(100, 10, false, r)).collect();
        assert_eq!(hot, (0..10).map(|i| i * 10).collect());
        let any: std::collections::BTreeSet<_> =
            (0..1000).map(|r| pick(100, 10, true, r)).collect();
        assert_eq!(any.len(), 100);
    }

    /// `ends` holds a node to what an earlier run was acknowledged, so what one run keeps the
    /// next reads, and a run of more streams starts the new ones at 0.
    #[test]
    fn what_a_run_acknowledged_is_kept_for_the_next() {
        let path = std::env::temp_dir().join(format!("streams-{}.seqs", std::process::id()));
        let _ = std::fs::remove_file(&path);
        assert_eq!(kept(&path, 2).unwrap(), [0, 0]);
        // (the second had an append in flight when its run failed)
        keep(&path, &[AtomicU32::new(7), AtomicU32::new(70_000 | BUSY)]).unwrap();
        let (same, more, fewer) = (kept(&path, 2), kept(&path, 3), kept(&path, 1));
        assert!(
            kept(&std::env::temp_dir(), 2).is_err(),
            "unread is not empty"
        );
        std::fs::remove_file(&path).unwrap();
        assert_eq!(same.unwrap(), [7, 70_000]);
        assert_eq!(more.unwrap(), [7, 70_000, 0]);
        assert_eq!(
            fewer.unwrap(),
            [7, 70_000],
            "a run of fewer streams forgets none"
        );
    }

    /// A gate reads the tail: the 99th and 99.9th of a thousand, not the longest.
    #[test]
    fn a_tail_is_read_at_its_place() {
        let mut v: Vec<u64> = (1..=1000).rev().map(|ms| ms * 1000).collect();
        let l = latency(&mut v);
        assert_eq!((&l["p50_ms"], &l["p99_ms"]), (&json!(501.0), &json!(991.0)));
        assert_eq!(
            (&l["p999_ms"], &l["max_ms"]),
            (&json!(1000.0), &json!(1000.0))
        );
        assert_eq!(latency(&mut [])["p99_ms"], json!(0.0));
    }

    /// Every step against a node: what it reports is what the node was sent, and `ends` holds the
    /// node to it, so an append acknowledged and lost fails the run.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_steps_measure_a_node_and_hold_it_to_what_it_acknowledged() {
        use clap::Parser;
        // (in memory where there is a /dev/shm: the counts below are of a node that keeps up with
        // 200 a second, and a CI runner's disk, shared with the other tests, can stall its fsyncs
        // for long enough that the mix passes over most appends)
        let t = tempfile::tempdir_in("/dev/shm")
            .or_else(|_| tempfile::tempdir())
            .unwrap();
        // (a one-node cell, in process as the fuzz targets run one; the port is held, bound and
        // not listening, so no other test's is given it before the node binds it)
        let held = tokio::net::TcpSocket::new_v4().unwrap();
        held.set_reuseaddr(true).unwrap();
        held.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let at = held.local_addr().unwrap();
        let mut c =
            leader0_export::config::NodeConfig::single(0, "d0", t.path().join("n"), "tok".into());
        (c.disk_reserve_bytes, c.memory_reserve_bytes) = (Some(0), Some(0));
        (c.listen_tcp, c.target_copies, c.segment_size) = (Some(at), 1, 8 << 20);
        (c.retention_bytes, c.retention_ms) = (Some(1 << 30), Some(604_800_000));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ends = {
            let stop = stop.clone();
            move || match stop.load(Relaxed) {
                true => leader0_cell::node::Stop::Drained,
                false => leader0_cell::node::Stop::No,
            }
        };
        let node = std::thread::spawn(move || {
            let ended =
                leader0_cell::node::run(c, Default::default(), ends, Arc::new(|| None), None);
            assert!(matches!(ended, Ok(None)), "the node ended: {ended:?}");
        });
        let line = "leader0-bench streams --copies 1 --streams 40 --active 4 --rate 200 --cold 20 \
                    --subscribers 4 --duration 2 --warmup 1 --in-flight 8";
        let cluster = t.path().join("cluster.json");
        let mut args = Args::parse_from(line.split_whitespace());
        args.cluster = cluster.clone();
        let nodes = Nodes {
            addrs: vec![format!("tcp://{at}").parse().unwrap()],
            token: "tok".into(),
            args: args.clone(),
        };
        let seqs: Arc<Vec<_>> = Arc::new((0..40).map(|_| AtomicU32::new(0)).collect());
        let at_end = || seqs.iter().map(|s| s.load(Relaxed)).collect::<Vec<_>>();

        let load = nodes.load(&seqs).await.unwrap();
        assert_eq!((at_end(), &load["ack"]["n"]), (vec![1; 40], &json!(40)));
        assert!(load["per_s"].as_f64().unwrap() > 40.0, "{load}");
        let set = nodes.positions(&seqs).await.unwrap();
        assert_eq!(set["ack"]["n"], json!(40));

        // 200 a second for the warmup's second and the two measured, a fifth of them to any stream
        let mix = nodes.mix(&seqs).await.unwrap();
        let sent = at_end().iter().sum::<u32>() as u64 - 40;
        assert_eq!(sent + mix["unsent"].as_u64().unwrap(), 600, "{mix}");
        let [all, quiet, fed] = ["ack", "quiet_ack", "e2e"].map(|k| mix[k]["n"].as_u64().unwrap());
        assert!(
            all > 200 && all <= 400,
            "the measured seconds' alone: {mix}"
        );
        // (80 of 400, give or take 8)
        assert!(quiet > 30 && quiet < 150, "{mix}");
        assert!(fed > 160 && fed <= 400, "the active streams' feeds: {mix}");
        assert!(
            (100.0..=201.0).contains(&mix["acked_per_s"].as_f64().unwrap()),
            "{mix}"
        );
        assert_eq!(mix["errors"], json!(0));
        let written = at_end().iter().filter(|&&n| n > 1).count();
        assert!(written > 4, "quiet streams were written too");

        // what a run kept, the next holds the node to; one more than it was sent is a loss
        assert_eq!(nodes.ends(&seqs).await.unwrap()["streams"], json!(40));
        let path = cluster.with_file_name("streams.seqs");
        keep(&path, &seqs).unwrap();
        args.steps = vec![Step::Ends];
        let addrs = nodes.addrs.clone();
        run(args.clone(), "tok".into(), addrs.clone())
            .await
            .unwrap();
        seqs[7].fetch_add(1, Relaxed);
        keep(&path, &seqs).unwrap();
        let lost = run(args.clone(), "tok".into(), addrs.clone()).await;
        assert!(
            lost.unwrap_err()
                .to_string()
                .starts_with("1 ends of 40 streams")
        );

        // an append refused for good ends the run, and what was acknowledged is kept all the same
        let seven = seqs[7].swap(0, Relaxed) - 1;
        keep(&path, &seqs).unwrap();
        args.steps = vec![Step::Load];
        let once = |args| {
            tokio::time::timeout(
                Duration::from_secs(20),
                run(args, "tok".into(), addrs.clone()),
            )
        };
        once(args.clone()).await.unwrap().unwrap_err();
        let (was, now) = (at_end(), kept(&path, 40).unwrap());
        assert!(
            now[7] == 0 && now.iter().sum::<u32>() > was.iter().sum(),
            "{now:?}"
        );
        // the mix's too: all but one stream then end where the kept sequences say
        (args.steps, args.active) = (vec![Step::Mix], 40);
        // (one of 40 begins with the stream that is refused, and is acknowledged nothing: another)
        let mut ends = now.clone();
        for _ in 0..5 {
            once(args.clone()).await.unwrap().unwrap_err();
            ends = kept(&path, 40).unwrap();
            if ends != now {
                break;
            }
        }
        assert!(ends.iter().sum::<u32>() > now.iter().sum(), "{ends:?}");
        ends[7] = seven;
        keep(
            &path,
            &ends.into_iter().map(AtomicU32::new).collect::<Vec<_>>(),
        )
        .unwrap();
        args.steps = vec![Step::Ends];
        once(args).await.unwrap().unwrap();
        stop.store(true, Relaxed);
        node.join().unwrap();
    }
}
