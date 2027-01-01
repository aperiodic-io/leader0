//! The perf gate's mesh driver (`bench/perf-gate/gate.py`): P producers against a running
//! cluster, closed loop, and optionally feeds of every stream and readers replaying a backlog.
//! Prints one JSON line (`--json`, appended) with what the gate reads: the acked rate, each
//! producer's longest wait for an ack, and the feeds' delivery rate and end-to-end p99.
//! With `--latency`, the mesh target's writers also report their acks' p50 and p99.
//! The `streams` target is many streams on a node (streams.rs).
//!
//!   leader0-bench mesh --cluster <dir>/cluster.json --copies 2 --producers 6 --duration 6
//!
//! A producer stamps the first 8 payload bytes with wall-clock microseconds, so each delivered
//! event yields a produce-to-feed latency.
#![forbid(unsafe_code)]

mod streams;

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use clap::{Parser, ValueEnum};
use leader0_storage::clock;
use leader0_wire::client::{Fed, Many, MeshClient, Writer};
use leader0_wire::transport::Addr;
use serde::Serialize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Target {
    Mesh,
    Owned,
    /// Many owned streams, each claimed and given its first append once: the claims' and
    /// first acks' latencies (p50, p99), for the idle footprint of that many streams.
    OwnedScale,
    /// Many plain streams, a part of them active (`--steps`; streams.rs).
    Streams,
}

#[derive(Parser, Debug, Clone)]
struct Args {
    #[arg(value_enum)]
    target: Target,
    #[arg(long, default_value = "run/mesh/cluster.json")]
    cluster: std::path::PathBuf,
    #[arg(long, default_value_t = 2)]
    copies: u8,
    #[arg(long, default_value_t = 8)]
    producers: usize,
    /// Events a batch (a flush, with `--pipelined`).
    #[arg(long, default_value_t = 100)]
    batch: usize,
    #[arg(long, default_value_t = 256)]
    size: usize,
    #[arg(long, default_value_t = 15)]
    duration: u64,
    #[arg(long, default_value_t = 2)]
    warmup: u64,
    #[arg(long)]
    json: Option<std::path::PathBuf>,
    /// Batches a second a producer (0: as fast as acks allow); `streams`: appends a second in all.
    #[arg(long, default_value_t = 0)]
    rate: u64,
    /// Producers are the SDK's (`leader0_client::Producer`), each keeping its window of batches
    /// in flight, not one append at a time.
    #[arg(long)]
    pipelined: bool,
    /// `--pipelined`: bursts of this many flushes (no linger), each burst then synced.
    #[arg(long, default_value_t = 0)]
    burst: usize,
    /// Feeds of every stream (`Kind::SubscribeMany`, the SDKs' `Follow`), each counting what it
    /// is delivered.
    #[arg(long, default_value_t = 0)]
    subscribers: usize,
    /// Accepted for the gate's command line: every feed here is a `Follow`.
    #[arg(long)]
    follow: bool,
    /// Producer p writes stream `bench{p % topics}` (`bench` when 1); a feed takes them all.
    #[arg(long, default_value_t = 1)]
    topics: usize,
    /// Late readers (the SDK's `Consumer`), each polling every stream from its start once the
    /// warmup is over: a backlog's replay beside the live feeds.
    #[arg(long, default_value_t = 0)]
    catchup: usize,
    /// Feeds of every stream that take a batch every 20 ms: slow readers.
    #[arg(long, default_value_t = 0)]
    slow_subscribers: usize,
    /// `owned`: cold takeovers measured (after seeding each stream with one batch).
    #[arg(long, default_value_t = 5)]
    takeovers: usize,
    /// `owned-scale`: the streams claimed, each once (`--producers` at a time). `streams`: the
    /// streams there are.
    #[arg(long, default_value_t = 10_000)]
    streams: usize,
    /// The mesh target's writers (one append in flight each, not `--pipelined`) report their
    /// acks' latency in the window as p50 and p99 (`ack_p50_us`, `ack_p99_us`).
    #[arg(long)]
    latency: bool,
    /// `streams`: what to do, in turn.
    #[arg(long, value_enum, value_delimiter = ',', default_value = "load,mix")]
    steps: Vec<streams::Step>,
    /// `streams`: how many of them the mix appends to.
    #[arg(long, default_value_t = 1_000)]
    active: usize,
    /// `streams`: the percentage of the mix's appends that go to any stream, active or not.
    #[arg(long, default_value_t = 1)]
    cold: u32,
    /// `streams`: requests in flight in the other steps.
    #[arg(long, default_value_t = 512)]
    in_flight: usize,
}

fn topic(args: &Args, p: usize) -> String {
    match args.topics {
        0 | 1 => "bench".into(),
        n => format!("bench{}", p % n),
    }
}

#[derive(Serialize)]
struct Report {
    msgs_per_sec: f64,
    errors: u64,
    /// Per producer: its longest wait for an ack in the measured window (ms).
    producer_max_stall_ms: Vec<u64>,
    /// Events a feed was delivered a second, in the window (the median feed).
    sub_msgs_per_sec_each: f64,
    e2e_us_p99: u64,
    /// `owned`: mean cold takeover time in ms (0 for mesh).
    takeover_ms: f64,
    /// One append's ack latency in the window, median and p99, in microseconds (`owned`, or
    /// the mesh target with `--latency`).
    ack_p50_us: u64,
    ack_p99_us: u64,
}

struct Shared {
    measure_from: Instant,
    measure_from_wall_us: u64,
    stop: AtomicBool,
    errors: AtomicU64,
    delivered: AtomicU64,
    /// Each feed's (events in the window, their latencies in microseconds).
    feeds: std::sync::Mutex<Vec<(u64, Vec<u64>)>>,
    /// Per-ack latencies in microseconds, when `--latency` is set.
    latencies: std::sync::Mutex<Vec<u64>>,
}

fn wall_us() -> u64 {
    clock::system_now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64
}

fn stamped(template: &Bytes, ts: u64) -> Bytes {
    let mut b = bytes::BytesMut::from(&template[..]);
    let n = b.len().min(8);
    b[..n].copy_from_slice(&ts.to_le_bytes()[..n]);
    b.freeze()
}

/// A producer's result: (batches, events) in the measured window, its longest ack wait (ms).
type Done = (u64, u64, u64);

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let payloads: Arc<Vec<Bytes>> = Arc::new(
        (0..1024)
            .map(|_| {
                Bytes::from(
                    (0..args.size)
                        .map(|_| rand::random::<u8>())
                        .collect::<Vec<_>>(),
                )
            })
            .collect(),
    );
    let start = clock::now();
    let sh = Arc::new(Shared {
        measure_from: start + Duration::from_secs(args.warmup),
        measure_from_wall_us: wall_us() + args.warmup * 1_000_000,
        stop: AtomicBool::new(false),
        errors: AtomicU64::new(0),
        delivered: AtomicU64::new(0),
        feeds: Default::default(),
        latencies: Default::default(),
    });
    let cf: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&args.cluster).context("cluster file")?)?;
    let token = cf["token"].as_str().context("token")?.to_owned();
    let names: Vec<&str> = cf["nodes"]
        .as_array()
        .context("nodes")?
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    let addrs: Vec<Addr> = names.iter().map(|v| v.parse()).collect::<Result<_>>()?;
    if matches!(args.target, Target::Owned) {
        return owned(args, token, names, payloads, sh, start).await;
    }
    if matches!(args.target, Target::OwnedScale) {
        return owned_scale(args, token, names, payloads).await;
    }
    if matches!(args.target, Target::Streams) {
        return streams::run(args, token, addrs).await;
    }
    let epoch = clock::system_now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_micros() as u64;
    let feed_stop = Arc::new(AtomicBool::new(false));
    let all: Vec<String> = (0..args.topics.max(1)).map(|p| topic(&args, p)).collect();
    let (mut feeds, mut others, mut producers) = (vec![], vec![], vec![]);
    for s in 0..args.subscribers {
        let many = MeshClient::new(addrs.clone(), token.clone())?
            .subscribe_many(s % addrs.len(), &all)
            .await?;
        feeds.push(tokio::spawn(feed(many, sh.clone(), feed_stop.clone())));
    }
    for s in 0..args.slow_subscribers {
        let many = MeshClient::new(addrs.clone(), token.clone())?
            .subscribe_many(s % addrs.len(), &all)
            .await?;
        others.push(tokio::spawn(slow_feed(many, feed_stop.clone())));
    }
    for _ in 0..args.catchup {
        let client = leader0_client::Client::connect(&names, &token)?;
        let (all, sh, stop) = (all.clone(), sh.clone(), feed_stop.clone());
        let warmup = Duration::from_secs(args.warmup);
        others.push(tokio::spawn(async move {
            tokio::time::sleep(warmup).await;
            catchup(client, all, sh, stop).await
        }));
    }
    if args.subscribers > 0 {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    for p in 0..args.producers {
        let job = if args.pipelined {
            let mut w = leader0_client::Client::connect(&names, &token)?
                .producer(&topic(&args, p), &format!("p{p}"));
            w.set_compression(false);
            tokio::spawn(pipelined(w, args.clone(), payloads.clone(), sh.clone()))
        } else {
            // (a request that gets no answer fails over to another node after a second)
            let mut mc = Arc::into_inner(MeshClient::new(addrs.clone(), token.clone())?).unwrap();
            mc.rpc_timeout = Duration::from_secs(1);
            let w = Writer::new(
                Arc::new(mc),
                &topic(&args, p),
                &format!("p{p}"),
                epoch,
                p % addrs.len(),
                args.copies,
            );
            tokio::spawn(closed(w, args.clone(), payloads.clone(), sh.clone()))
        };
        producers.push(job);
    }
    let total = Duration::from_secs(args.warmup + args.duration);
    tokio::time::sleep(total.saturating_sub(clock::elapsed(start))).await;
    sh.stop.store(true, Ordering::Release);
    let mut done = vec![];
    for h in producers {
        done.push(h.await??);
    }
    // the feeds get up to 15 s to be delivered what was acked, then stop
    let want = done.iter().map(|d| d.1).sum::<u64>() * feeds.len() as u64;
    let deadline = clock::now() + Duration::from_secs(15);
    while sh.delivered.load(Ordering::Relaxed) < want && clock::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    feed_stop.store(true, Ordering::Release);
    for h in feeds.into_iter().chain(others) {
        if let Err(e) = h.await? {
            eprintln!("a reader ended: {e}");
        }
    }
    let secs = args.duration as f64;
    let mut each: Vec<u64> = sh.feeds.lock().unwrap().iter().map(|f| f.0).collect();
    each.sort();
    let mut lat: Vec<u64> = sh
        .feeds
        .lock()
        .unwrap()
        .iter()
        .flat_map(|f| f.1.clone())
        .collect();
    lat.sort();
    let mut acks = sh.latencies.lock().unwrap().clone();
    let r = Report {
        msgs_per_sec: done.iter().map(|d| d.1).sum::<u64>() as f64 / secs,
        errors: sh.errors.load(Ordering::Relaxed),
        producer_max_stall_ms: done.iter().map(|d| d.2).collect(),
        sub_msgs_per_sec_each: each.get(each.len() / 2).copied().unwrap_or(0) as f64 / secs,
        e2e_us_p99: lat
            .get(lat.len().saturating_sub(1) * 99 / 100)
            .copied()
            .unwrap_or(0),
        takeover_ms: 0.0,
        ack_p50_us: percentile(&mut acks, 50.0),
        ack_p99_us: percentile(&mut acks, 99.0),
    };
    report(&args, &serde_json::to_string(&r)?)
}

/// `owned-scale`: `--streams` owned streams, each claimed once and given one batch of
/// `--batch` events, `--producers` at a time: each claim's latency and its first ack's, as
/// p50 and p99 in µs, and how long it all took. The nodes then hold that many streams idle
/// (their footprint is the driver's to read: `bench/perf-gate` reads none of it).
async fn owned_scale(
    args: Args,
    token: String,
    names: Vec<&str>,
    payloads: Arc<Vec<Bytes>>,
) -> Result<()> {
    let names: Vec<String> = names.iter().map(|s| (*s).to_string()).collect();
    let started = clock::now();
    let mut workers = Vec::new();
    for w in 0..args.producers.max(1) {
        let (names, token, payloads) = (names.clone(), token.clone(), payloads.clone());
        let (n, step, batch) = (args.streams, args.producers.max(1), args.batch.max(1));
        workers.push(tokio::spawn(async move {
            let client = leader0_client::Client::connect(&names, &token)?;
            let (mut claims, mut acks, mut again) = (vec![], vec![], [0u64; 2]);
            for i in (w..n).step_by(step) {
                let stream = format!("bench-scale-{i}");
                let now = wall_us();
                let evs: Vec<Bytes> = (0..batch)
                    .map(|k| stamped(&payloads[(i + k) % payloads.len()], now))
                    .collect();
                let evs: Vec<(u64, &[u8])> = evs.iter().map(|p| (now, &p[..])).collect();
                // (a node holds a bounded number of owners and forgets idle ones past it:
                // the append of one forgotten since its claim is answered `reclaim`, and its
                // client claims again, as the SDK's producers do; so does one whose append
                // reached no node)
                loop {
                    let t0 = clock::now();
                    let mut o = client.own(&stream).await?;
                    let t1 = clock::now();
                    match o.append(&evs).await {
                        Ok(_) => {
                            claims.push((t1 - t0).as_micros() as u64);
                            acks.push(clock::elapsed(t1).as_micros() as u64);
                            break;
                        }
                        Err(e) if e.reclaim() || e.not_sent() => again[0] += 1,
                        // (an outcome not known: the client claims again and sends it again)
                        Err(e) if e.outcome_unknown() => again[1] += 1,
                        Err(e) => return Err(anyhow::Error::from(e)),
                    }
                }
            }
            Ok::<_, anyhow::Error>((claims, acks, again))
        }));
    }
    let (mut claims, mut acks, mut again) = (vec![], vec![], [0; 2]);
    for h in workers {
        let (c, a, n) = h.await??;
        claims.extend(c);
        acks.extend(a);
        (again[0], again[1]) = (again[0] + n[0], again[1] + n[1]);
    }
    claims.sort_unstable();
    acks.sort_unstable();
    let at = |v: &[u64], q: f64| {
        v.get(((v.len() as f64 * q) as usize).min(v.len().saturating_sub(1)))
            .copied()
            .unwrap_or(0)
    };
    let r = serde_json::json!({
        "streams": args.streams,
        "secs": clock::elapsed(started).as_secs_f64(),
        "takeover_us_p50": at(&claims, 0.50),
        "takeover_us_p99": at(&claims, 0.99),
        "first_ack_us_p50": at(&acks, 0.50),
        "first_ack_us_p99": at(&acks, 0.99),
        "reclaims": again[0],
        "unknowns": again[1],
    });
    println!("{r}");
    Ok(())
}

/// The owned-stream scenario: healthy appends through an owner on each producer's own
/// stream, then cold takeovers (claim a stream after its old owner went idle). Every owner
/// runs on a node of the cluster and its append needs a majority's durable copy, so this
/// exercises `LocalNode::owned_control`'s `Own` path, including the inline no-write look and
/// the batch's write, without a per-stream task or heartbeat.
async fn owned(
    args: Args,
    token: String,
    names: Vec<&str>,
    payloads: Arc<Vec<Bytes>>,
    sh: Arc<Shared>,
    start: Instant,
) -> Result<()> {
    let owned_names: Vec<String> = names.iter().map(|s| (*s).to_string()).collect();
    let mut producers = Vec::new();
    for p in 0..args.producers {
        let (names, token) = (owned_names.clone(), token.clone());
        let (args2, payloads, sh) = (args.clone(), payloads.clone(), sh.clone());
        producers.push(tokio::spawn(async move {
            let client = leader0_client::Client::connect(&names, &token)?;
            let stream = format!("bench-owned-{p}");
            let mut o = client.own(&stream).await?;
            let (mut batches, mut msgs, mut k) = (0u64, 0u64, 0usize);
            let mut stall = Stall::new(&sh);
            let mut pace = Pace::new(args2.rate);
            let mut lat: Vec<u64> = vec![];
            while !sh.stop.load(Ordering::Acquire) {
                pace.wait().await;
                let now = wall_us();
                let owned: Vec<Bytes> = (0..args2.batch)
                    .map(|i| stamped(&payloads[(k + i) % payloads.len()], now))
                    .collect();
                let evs: Vec<(u64, &[u8])> = owned.iter().map(|p| (now, &p[..])).collect();
                k += args2.batch;
                let t0 = clock::now();
                match o.append(&evs).await {
                    Ok(_) => {
                        let t1 = clock::now();
                        stall.ack(t1);
                        if t0 >= sh.measure_from {
                            batches += 1;
                            msgs += args2.batch as u64;
                            lat.push((t1 - t0).as_micros() as u64);
                        }
                    }
                    Err(e) => {
                        error(&sh, "owned append error", e);
                        break;
                    }
                }
            }
            Ok::<_, anyhow::Error>((batches, msgs, stall.finish(), lat))
        }));
    }
    let total = Duration::from_secs(args.warmup + args.duration);
    tokio::time::sleep(total.saturating_sub(clock::elapsed(start))).await;
    sh.stop.store(true, Ordering::Release);
    let mut done = vec![];
    let mut lat: Vec<u64> = vec![];
    for h in producers {
        let (b, m, st, l) = h.await??;
        lat.extend(l);
        done.push((b, m, st));
    }
    // Cold takeovers: seed each stream with a small acknowledged batch under an owner that
    // then goes idle, then time the next owner's claim through the same client.
    let takeovers = args.takeovers.max(1);
    let mut seed = vec![];
    for i in 0..takeovers {
        let stream = format!("bench-owned-takeover-{i}");
        let (names, token) = (owned_names.clone(), token.clone());
        let now = wall_us();
        let owned: Vec<Bytes> = (0..args.batch.min(32))
            .map(|k| stamped(&payloads[k % payloads.len()], now))
            .collect();
        seed.push(tokio::spawn(async move {
            let client = leader0_client::Client::connect(&names, &token)?;
            let mut o = client.own(&stream).await?;
            let evs: Vec<(u64, &[u8])> = owned.iter().map(|p| (now, &p[..])).collect();
            o.append(&evs).await?;
            Ok::<_, anyhow::Error>(stream)
        }));
    }
    let streams = {
        let mut v = vec![];
        for h in seed {
            v.push(h.await??);
        }
        v
    };
    let client = leader0_client::Client::connect(&owned_names, &token)?;
    // (connect every node's link before the cold-takeover timer starts: `Client::connect`
    // only parses addresses, so the first timed claim would otherwise include dialling)
    for n in 0..client.mesh().node_count() {
        client.mesh().streams("", n).await?;
    }
    let started = clock::now();
    for stream in &streams {
        let _o = client.own(stream).await?;
    }
    let takeover_ms = (clock::now() - started).as_secs_f64() * 1000.0 / streams.len() as f64;
    let secs = args.duration.max(1) as f64;
    let r = Report {
        msgs_per_sec: done.iter().map(|d| d.1).sum::<u64>() as f64 / secs,
        errors: sh.errors.load(Ordering::Relaxed),
        producer_max_stall_ms: done.iter().map(|d| d.2).collect(),
        sub_msgs_per_sec_each: 0.0,
        e2e_us_p99: 0,
        takeover_ms,
        ack_p50_us: percentile(&mut lat, 50.0),
        ack_p99_us: percentile(&mut lat, 99.0),
    };
    report(&args, &serde_json::to_string(&r)?)
}

/// Prints a run's JSON line, and appends it to `--json`.
fn report(args: &Args, line: &str) -> Result<()> {
    println!("{line}");
    if let Some(p) = &args.json {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(p)?;
        writeln!(f, "{line}")?;
    }
    Ok(())
}

/// The `p`th percentile of `v` (sorted here), 0 for none.
fn percentile(v: &mut [u64], p: f64) -> u64 {
    v.sort_unstable();
    match v.len() {
        0 => 0,
        n => v[((n as f64 * p / 100.0) as usize).min(n - 1)],
    }
}

/// The longest wait between acks inside the measured window.
struct Stall {
    from: Instant,
    last: Instant,
    max: Duration,
}

impl Stall {
    fn new(sh: &Shared) -> Stall {
        Stall {
            from: sh.measure_from,
            last: sh.measure_from,
            max: Duration::ZERO,
        }
    }
    fn ack(&mut self, t: Instant) {
        if t > self.from {
            self.max = self.max.max(t - self.last.max(self.from));
        }
        self.last = t;
    }
    fn finish(mut self) -> u64 {
        self.ack(clock::now());
        self.max.as_millis() as u64
    }
}

/// Open-loop pacing: batch n is due at start + n/rate.
struct Pace {
    every: Option<Duration>,
    next: tokio::time::Instant,
}

impl Pace {
    fn new(rate: u64) -> Pace {
        Pace {
            every: (rate > 0).then(|| Duration::from_secs_f64(1.0 / rate as f64)),
            next: clock::tokio_now() + Duration::from_micros(rand::random::<u64>() % 10_000),
        }
    }
    async fn wait(&mut self) {
        if let Some(e) = self.every {
            tokio::time::sleep_until(self.next).await;
            self.next = (self.next + e).max(clock::tokio_now() - e);
        }
    }
}

fn error(sh: &Shared, what: &str, e: impl std::fmt::Display) {
    if sh.errors.fetch_add(1, Ordering::Relaxed) < 5 {
        eprintln!("{what}: {e}");
    }
}

/// One append at a time per producer, each waiting for its ack.
async fn closed(
    mut w: Writer,
    args: Args,
    payloads: Arc<Vec<Bytes>>,
    sh: Arc<Shared>,
) -> Result<Done> {
    let (mut batches, mut msgs, mut k) = (0, 0, w.preferred);
    let mut stall = Stall::new(&sh);
    let mut pace = Pace::new(args.rate);
    while !sh.stop.load(Ordering::Acquire) {
        pace.wait().await;
        let now = wall_us();
        let owned: Vec<Bytes> = (0..args.batch)
            .map(|i| stamped(&payloads[(k + i) % payloads.len()], now))
            .collect();
        let evs: Vec<(u64, &[u8])> = owned.iter().map(|p| (now, &p[..])).collect();
        k += args.batch;
        let t0 = clock::now();
        let bytes = w.encode(&evs)?;
        match w.append_encoded(&bytes, evs.len()).await {
            Ok(_) => {
                let t1 = clock::now();
                stall.ack(t1);
                if t0 >= sh.measure_from {
                    batches += 1;
                    msgs += args.batch as u64;
                    if args.latency {
                        sh.latencies
                            .lock()
                            .unwrap()
                            .push((t1 - t0).as_micros() as u64);
                    }
                }
            }
            Err(e) => error(&sh, "mesh append error", e),
        }
    }
    Ok((batches, msgs, stall.finish()))
}

/// The SDK's producer: a flush per batch, each ack taken as it frees its place in the window.
async fn pipelined(
    mut w: leader0_client::Producer,
    args: Args,
    payloads: Arc<Vec<Bytes>>,
    sh: Arc<Shared>,
) -> Result<Done> {
    let (mut batches, mut msgs, mut k, mut flushes) = (0, 0, 0, 0);
    let mut stall = Stall::new(&sh);
    let mut pace = Pace::new(args.rate);
    let mut sent = std::collections::VecDeque::new();
    while !sh.stop.load(Ordering::Acquire) {
        pace.wait().await;
        let now = wall_us();
        for i in 0..args.batch {
            w.send(now, b"", &stamped(&payloads[(k + i) % payloads.len()], now));
        }
        k += args.batch;
        sent.push_back(clock::now());
        let before = w.in_flight();
        // (a flush that failed sent none of its events: they go with the next batch)
        let went = match w.flush().await {
            Ok(()) => 1,
            Err(e) => {
                error(&sh, "mesh append error", e);
                sent.pop_back();
                0
            }
        };
        flushes += 1;
        if args.burst > 0
            && flushes % args.burst == 0
            && let Err(e) = w.sync().await
        {
            error(&sh, "mesh sync error", e);
        }
        let t = clock::now();
        for _ in w.in_flight()..before + went {
            let Some(t0) = sent.pop_front() else { break };
            stall.ack(t);
            if t0 >= sh.measure_from {
                batches += 1;
                msgs += args.batch as u64;
            }
        }
    }
    let _ = w.sync().await;
    Ok((batches, msgs, stall.finish()))
}

async fn feed(mut many: Many, sh: Arc<Shared>, stop: Arc<AtomicBool>) -> Result<()> {
    let (mut window, mut lat) = (0u64, Vec::new());
    while !stop.load(Ordering::Acquire) {
        match tokio::time::timeout(Duration::from_millis(200), many.next()).await {
            Ok(Some(Ok(Fed::Batch(b)))) => {
                let now = wall_us();
                for e in b.events() {
                    let ts = e
                        .payload
                        .get(..8)
                        .map(|t| u64::from_le_bytes(t.try_into().unwrap()));
                    if let Some(ts) = ts.filter(|&t| t >= sh.measure_from_wall_us) {
                        window += 1;
                        lat.push(now.saturating_sub(ts).max(1));
                    }
                }
                sh.delivered.fetch_add(b.count as u64, Ordering::Relaxed);
            }
            Ok(Some(Ok(Fed::Changed(_)))) | Err(_) => {}
            Ok(Some(Err(e))) => bail!("follow: {e}"),
            Ok(None) => bail!("follow closed"),
        }
    }
    sh.feeds.lock().unwrap().push((window, lat));
    Ok(())
}

async fn slow_feed(mut many: Many, stop: Arc<AtomicBool>) -> Result<()> {
    while !stop.load(Ordering::Acquire) {
        match tokio::time::timeout(Duration::from_millis(200), many.next()).await {
            Ok(Some(Err(e))) => bail!("slow follow: {e}"),
            Ok(None) => bail!("slow follow closed"),
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
    Ok(())
}

/// Each stream read from its start, in turn, a poll of 1 MiB at a time, as fast as answers come.
async fn catchup(
    client: leader0_client::Client,
    streams: Vec<String>,
    _sh: Arc<Shared>,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let mut readers: Vec<_> = streams
        .iter()
        .map(|s| client.consumer_at(s, Default::default()))
        .collect();
    while !stop.load(Ordering::Acquire) {
        for r in &mut readers {
            r.poll(1 << 20)
                .await
                .map_err(|e| anyhow::anyhow!("catch-up: {e}"))?;
        }
    }
    Ok(())
}
