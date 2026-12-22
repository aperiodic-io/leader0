//! agentflow: an agent workflow orchestration platform on PostgreSQL or Leader0, and the
//! benchmark that runs hundreds of thousands of agents through it.

mod backend;
mod listen;
mod model;
mod stats;

use anyhow::Result;
use backend::{Backend, Claimed};
use clap::{Parser, ValueEnum};
use model::{Corpus, SimConfig};
use parking_lot::Mutex;
use serde_json::json;
use stats::Stats;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq)]
enum Which {
    Postgres,
    Leader0,
}

#[derive(Parser, Debug, Clone)]
#[command(about = "Agent workflow orchestration on PostgreSQL or Leader0, and its benchmark")]
struct Args {
    #[arg(long, value_enum)]
    backend: Which,
    /// Code-review workflows to run (each is ~15 agents).
    #[arg(long, default_value_t = 100)]
    workflows: u64,
    /// Worker processes (on Leader0: queue shards).
    #[arg(long, default_value_t = 8)]
    workers: usize,
    /// Agents one worker runs at once.
    #[arg(long, default_value_t = 128)]
    concurrency: usize,
    /// Workflows open at once (webhooks wait beyond it).
    #[arg(long, default_value_t = 2000)]
    inflight: usize,
    /// LLM and tool latencies x this (0: as fast as the backend allows).
    #[arg(long, default_value_t = 0.0)]
    time_scale: f64,
    /// llm.request events carry the whole conversation (and Leader0 stores them as extents).
    #[arg(long)]
    full_context: bool,
    /// Webhooks a second (0: as fast as workflows end, at most `inflight` open).
    #[arg(long, default_value_t = 0.0)]
    rate: f64,
    /// A live listener on every session (PostgreSQL: LISTEN/NOTIFY; Leader0: shared feeds).
    #[arg(long)]
    listen_all: bool,
    /// How PostgreSQL's listeners hear of events: notify (LISTEN/NOTIFY) or cdc (logical decoding).
    #[arg(long, default_value = "notify")]
    pg_listen: String,
    /// Sessions followed live by a viewer.
    #[arg(long, default_value_t = 0)]
    watchers: u64,
    /// Print every agent's outcome (the demo).
    #[arg(long)]
    verbose: bool,
    #[arg(long, default_value = "acme")]
    tenant: String,
    #[arg(long, default_value = "../../crates")]
    corpus: String,
    #[arg(long, default_value = "postgres://postgres@127.0.0.1:5432/agentflow")]
    pg_url: String,
    #[arg(long, default_value_t = 64)]
    pg_pool: usize,
    /// A worker's wait after a claim that found nothing.
    #[arg(long, default_value_t = 20)]
    pg_poll_ms: u64,
    #[arg(long, value_delimiter = ',', default_value = "tcp://127.0.0.1:7100,tcp://127.0.0.1:7101,tcp://127.0.0.1:7102")]
    leader0_nodes: Vec<String>,
    #[arg(long, default_value = "")]
    leader0_token: String,
    #[arg(long, value_delimiter = ',')]
    leader0_data: Vec<String>,
    #[arg(long, default_value_t = 4)]
    orchestrators: usize,
    /// Abort when no agent finished for this long.
    #[arg(long, default_value_t = 180)]
    stall_s: u64,
    /// Command-line substrings of the backend's processes, for their CPU and memory.
    #[arg(long, value_delimiter = ',')]
    procs: Vec<String>,
    #[arg(long, default_value_t = 10)]
    heartbeat_s: u64,
    #[arg(long, default_value = "")]
    label: String,
    /// The first workflow's id (a workflow's pull request is drawn from its id).
    #[arg(long, default_value_t = 1_000_000)]
    wf_base: u64,
    /// Append the run's JSON to this file.
    #[arg(long)]
    out: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let a = Args::parse();
    let corpus = Corpus::load(std::path::Path::new(&a.corpus))?;
    let stats = Arc::new(Stats::default());
    let b: Arc<dyn Backend> = match a.backend {
        Which::Postgres => {
            let pg = backend::pg::Pg::connect(&a.pg_url, a.pg_pool, true, a.pg_poll_ms, a.listen_all.then(|| a.pg_listen.clone())).await?;
            pg.clone().start(stats.clone()).await?;
            pg
        }
        Which::Leader0 => {
            let pc = backend::leader0::Leader0Backend::connect(
                a.leader0_nodes.clone(),
                a.leader0_token.clone(),
                a.tenant.clone(),
                a.workers,
                a.orchestrators,
                a.full_context,
                a.leader0_data.clone(),
                a.listen_all,
            )
            .await?;
            pc.clone().start(stats.clone()).await?;
            pc
        }
    };
    let sim = SimConfig { time_scale: a.time_scale, full_context: a.full_context, tenant: a.tenant.clone() };

    let cpu0 = stats::procs(&a.procs);
    let me0 = stats::self_cpu();
    let orch0 = stats::threads_cpu("orch-rt");
    let disk0 = stats::disk_written();
    let peak_rss = Arc::new(AtomicU64::new(cpu0.1));
    let peak_live = Arc::new(AtomicI64::new(0));
    let live = Arc::new(AtomicI64::new(0));
    let t0 = Instant::now();

    // workers
    let watchers = Arc::new(AtomicU64::new(a.watchers));
    for w in 0..a.workers {
        let (b, stats, sim, corpus, watchers) =
            (b.clone(), stats.clone(), sim.clone(), corpus.clone(), watchers.clone());
        let (verbose, conc, live, peak_live) = (a.verbose, a.concurrency, live.clone(), peak_live.clone());
        let running: Arc<Mutex<HashSet<i64>>> = Default::default();
        let hb = (b.clone(), running.clone(), a.heartbeat_s);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(hb.2)).await;
                let ids: Vec<i64> = hb.1.lock().iter().copied().collect();
                let _ = hb.0.heartbeat(w, &ids).await;
            }
        });
        tokio::spawn(async move {
            let sem = Arc::new(Semaphore::new(conc));
            loop {
                let first = sem.clone().acquire_owned().await.unwrap();
                let free = 1 + sem.available_permits();
                let claimed = match b.claim(w, free).await {
                    Ok(c) => c,
                    Err(e) => {
                        eprintln!("worker {w}: claim: {e:#}");
                        stats.errors.fetch_add(1, Relaxed);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                stats.claims.fetch_add(1, Relaxed);
                if claimed.is_empty() {
                    stats.empty_claims.fetch_add(1, Relaxed);
                }
                let mut first = Some(first);
                for c in claimed {
                    let permit = match first.take() {
                        Some(p) => p,
                        None => sem.clone().acquire_owned().await.unwrap(),
                    };
                    let (b, stats, sim, corpus, running) =
                        (b.clone(), stats.clone(), sim.clone(), corpus.clone(), running.clone());
                    let watch = watchers
                        .fetch_update(Relaxed, Relaxed, |n| n.checked_sub(1))
                        .is_ok();
                    let (live, peak_live) = (live.clone(), peak_live.clone());
                    tokio::spawn(async move {
                        let n = live.fetch_add(1, Relaxed) + 1;
                        peak_live.fetch_max(n, Relaxed);
                        if let Err(e) = agent(&b, w, &c, &sim, &corpus, &stats, &running, watch, verbose).await {
                            eprintln!("agent {}: {e:#}", c.task.attempt_id());
                            stats.errors.fetch_add(1, Relaxed);
                            // the platform records the attempt as failed: its retry runs elsewhere
                            let o = model::Outcome {
                                ok: false, result: json!({"error": format!("{e:#}")}), tokens: Default::default(),
                                events: 0, bytes: 0, finished_us: model::now_us(),
                            };
                            if let Err(e) = b.complete(w, &c, &o).await {
                                eprintln!("agent {}: recording its failure: {e:#}", c.task.attempt_id());
                            }
                        }
                        running.lock().remove(&c.handle);
                        live.fetch_sub(1, Relaxed);
                        drop(permit);
                    });
                }
            }
        });
    }

    // webhooks, at most `inflight` workflows open
    let open = Arc::new(Semaphore::new(a.inflight));
    let base = a.wf_base;
    {
        let (b, open, corpus, n, rate) = (b.clone(), open.clone(), corpus.clone(), a.workflows, a.rate);
        let stats = stats.clone();
        tokio::spawn(async move {
            let subs = Arc::new(Semaphore::new(32));
            let start = Instant::now();
            for i in 0..n {
                if rate > 0.0 {
                    let at = start + Duration::from_secs_f64(i as f64 / rate);
                    tokio::time::sleep_until(at.into()).await;
                }
                open.acquire().await.unwrap().forget();
                let p = subs.clone().acquire_owned().await.unwrap();
                let (b, corpus, stats) = (b.clone(), corpus.clone(), stats.clone());
                tokio::spawn(async move {
                    let wf = base + i;
                    let pr = model::pr(wf, &corpus);
                    if let Err(e) = b.submit(wf, &pr).await {
                        eprintln!("submit {wf}: {e:#}");
                        stats.errors.fetch_add(1, Relaxed);
                    }
                    drop(p);
                });
            }
        });
    }

    // progress, and the workflows' slots back as they end
    let mut seen = 0u64;
    let mut last = (Instant::now(), 0u64);
    let mut tick = Instant::now();
    let mut mem_tick = Instant::now();
    let mut last_progress = (Instant::now(), 0u64);
    while seen < a.workflows {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let done = stats.workflows.load(Relaxed);
        let progress = stats.agents.load(Relaxed);
        if done > seen || progress > last_progress.1 {
            last_progress = (Instant::now(), progress);
        }
        anyhow::ensure!(
            last_progress.0.elapsed() < Duration::from_secs(a.stall_s),
            "no agent finished for {}s: stalled with {done}/{} workflows done", a.stall_s, a.workflows
        );
        if done > seen {
            open.add_permits((done - seen) as usize);
            seen = done;
        }
        if mem_tick.elapsed() > Duration::from_millis(250) {
            let (_, rss, _) = stats::procs(&a.procs);
            peak_rss.fetch_max(rss, Relaxed);
            mem_tick = Instant::now();
        }
        if tick.elapsed() > Duration::from_secs(5) {
            let agents = stats.agents.load(Relaxed);
            let rate = (agents - last.1) as f64 / last.0.elapsed().as_secs_f64();
            eprintln!(
                "[{}] {:6.1}s workflows {}/{} agents {} ({:.0}/s) live {} events {} errors {}",
                b.name(), t0.elapsed().as_secs_f64(), done, a.workflows, agents, rate,
                live.load(Relaxed), stats.events.load(Relaxed), stats.errors.load(Relaxed)
            );
            last = (Instant::now(), agents);
            tick = Instant::now();
        }
    }
    let elapsed = t0.elapsed().as_secs_f64();
    let cpu1 = stats::procs(&a.procs);
    let me1 = stats::self_cpu();
    let orch1 = stats::threads_cpu("orch-rt");
    // what the backend still owes the disk is part of its cost: PostgreSQL's checkpoint
    // (storage() runs one), then the page cache's dirty pages
    let storage = b.storage().await.unwrap_or_else(|e| json!({"error": format!("{e:#}")}));
    let _ = std::process::Command::new("sync").status();
    let disk1 = stats::disk_written();

    let s = stats.json();
    let agents = stats.agents.load(Relaxed) as f64;
    let events = stats.events.load(Relaxed) as f64;
    // Leader0's orchestrators run in this process: theirs is backend work (PostgreSQL does the
    // same fan-in inside the database)
    let orch_cpu = orch1 - orch0;
    let backend_cpu = cpu1.0 - cpu0.0 + orch_cpu;
    let out = json!({
        "label": a.label, "backend": b.name(),
        "config": {"workflows": a.workflows, "workers": a.workers, "concurrency": a.concurrency,
                   "inflight": a.inflight, "rate": a.rate, "time_scale": a.time_scale, "full_context": a.full_context,
                   "watchers": a.watchers, "listen_all": a.listen_all, "pg_listen": a.pg_listen, "pg_pool": a.pg_pool, "orchestrators": a.orchestrators},
        "elapsed_s": elapsed,
        "throughput": {"agents_per_s": agents / elapsed, "events_per_s": events / elapsed,
                       "workflows_per_s": a.workflows as f64 / elapsed},
        "peak_live_agents": peak_live.load(Relaxed),
        "resources": {
            "backend_cpu_s": backend_cpu, "backend_procs": cpu1.2,
            "backend_cpu_us_per_event": backend_cpu * 1e6 / events,
            "backend_cpu_ms_per_agent": backend_cpu * 1e3 / agents,
            "backend_cores_busy": backend_cpu / elapsed,
            "backend_peak_pss_bytes": peak_rss.load(Relaxed),
            "broker_cpu_s": cpu1.0 - cpu0.0, "orchestrator_cpu_s": orch_cpu,
            "client_cpu_s": me1 - me0 - orch_cpu,
            "disk_written_bytes": disk1 - disk0,
            "disk_written_bytes_per_agent": (disk1 - disk0) as f64 / agents,
        },
        "storage": storage,
        "stats": s,
    });
    println!("{}", serde_json::to_string_pretty(&out)?);
    if let Some(path) = a.out {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
        writeln!(f, "{}", serde_json::to_string(&out)?)?;
    }
    std::process::exit(0);
}

#[allow(clippy::too_many_arguments)]
async fn agent(
    b: &Arc<dyn Backend>,
    w: usize,
    c: &Claimed,
    sim: &SimConfig,
    corpus: &Corpus,
    stats: &Arc<Stats>,
    running: &Mutex<HashSet<i64>>,
    watch: bool,
    verbose: bool,
) -> Result<()> {
    let now = model::now_us();
    stats.dispatch.record(now.saturating_sub(c.task.dispatched_us));
    if let Some(after) = c.task.input["after_us"].as_u64() {
        stats.handoff.record(now.saturating_sub(after));
    }
    running.lock().insert(c.handle);
    let mut session = b.open_session(c).await?;
    if watch {
        stats.watched.fetch_add(1, Relaxed);
        let (b2, c2, s2) = (b.clone(), c.clone(), stats.clone());
        tokio::spawn(async move {
            if let Err(e) = b2.watch(&c2, &s2).await {
                eprintln!("watch {}: {e:#}", c2.task.attempt_id());
            }
        });
    }
    let outcome = model::run_agent(&c.task, &mut *session, sim, corpus).await?;
    session.close().await?;
    stats.agent_done(c.task.kind, &outcome.tokens, outcome.events, outcome.bytes);
    let t0 = Instant::now();
    b.complete(w, c, &outcome).await?;
    stats.complete.record(t0.elapsed().as_micros() as u64);
    if verbose {
        eprintln!(
            "  {:<22} {:>3} events {:>7} B  ok={:<5} {}",
            c.task.attempt_id(), outcome.events, outcome.bytes, outcome.ok,
            truncate(&outcome.result.to_string(), 140)
        );
    }
    Ok(())
}

fn truncate(s: &str, n: usize) -> String {
    match s.char_indices().nth(n) {
        Some((i, _)) => format!("{}…", &s[..i]),
        None => s.to_string(),
    }
}
