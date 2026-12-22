//! What a run measures: latencies, counts, tokens, and the CPU, memory and disk of processes.

use crate::model::{Kind, Model, Tokens};
use hdrhistogram::Histogram;
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

pub struct Hist(Mutex<Histogram<u64>>);

impl Default for Hist {
    fn default() -> Self {
        Hist(Mutex::new(Histogram::new_with_bounds(1, 3_600_000_000, 3).unwrap()))
    }
}

impl Hist {
    pub fn record(&self, us: u64) {
        let _ = self.0.lock().record(us.max(1));
    }
    pub fn json_ms(&self) -> Value {
        let h = self.0.lock();
        let q = |p| h.value_at_quantile(p) as f64 / 1000.0;
        json!({"n": h.len(), "mean_ms": h.mean() / 1000.0, "p50_ms": q(0.5), "p90_ms": q(0.9),
               "p99_ms": q(0.99), "p999_ms": q(0.999), "max_ms": h.max() as f64 / 1000.0})
    }
}

#[derive(Default)]
pub struct Stats {
    /// One session event appended, durable.
    pub append: Hist,
    /// A task dispatched to its agent starting (queue wait plus the claim).
    pub dispatch: Hist,
    /// A worker recording an outcome (and, on PostgreSQL, advancing the workflow).
    pub complete: Hist,
    /// An outcome recorded to the orchestrator acting on it (Leader0's event-sourced fan-in).
    pub fanin: Hist,
    /// A stage's last agent finishing to a next-stage agent starting (or a failed attempt to
    /// its retry starting): the outcome recorded, the fan-in, the dispatch and the claim.
    pub handoff: Hist,
    /// A webhook's arrival to its workflow's end.
    pub workflow: Hist,
    /// A live viewer: an event appended to the viewer seeing it.
    pub watch: Hist,
    pub agents: AtomicU64,
    pub events: AtomicU64,
    pub bytes: AtomicU64,
    pub retries: AtomicU64,
    pub failed_fixes: AtomicU64,
    pub workflows: AtomicU64,
    pub claims: AtomicU64,
    pub empty_claims: AtomicU64,
    pub errors: AtomicU64,
    pub watched: AtomicU64,
    /// One listener per session (`--listen-all`): event appended to its listener having it.
    pub listen: Hist,
    /// Leader0: a session joining its listener's feed, before its first append.
    pub join: Hist,
    pub listened: AtomicU64,
    pub listen_events: AtomicU64,
    pub listen_done: AtomicU64,
    pub listen_gaps: AtomicU64,
    pub listen_dups: AtomicU64,
    pub listen_stray: AtomicU64,
    /// PostgreSQL: events too large for their NOTIFY, read by the listener.
    pub listen_fetched: AtomicU64,
    tokens: Mutex<HashMap<Model, Tokens>>,
    by_kind: Mutex<HashMap<Kind, u64>>,
}

impl Stats {
    pub fn agent_done(&self, kind: Kind, t: &Tokens, events: u32, bytes: u64) {
        self.agents.fetch_add(1, Relaxed);
        self.events.fetch_add(events as u64, Relaxed);
        self.bytes.fetch_add(bytes, Relaxed);
        self.tokens.lock().entry(kind.model()).or_default().add(t);
        *self.by_kind.lock().entry(kind).or_default() += 1;
    }

    pub fn json(&self) -> Value {
        let tokens = self.tokens.lock();
        let llm: f64 = tokens.iter().map(|(m, t)| t.dollars(*m)).sum();
        let by_model: serde_json::Map<String, Value> = (tokens.iter())
            .map(|(m, t)| (m.id().to_string(), json!({"tokens": t, "dollars": t.dollars(*m)})))
            .collect();
        let by_kind: serde_json::Map<String, Value> = (self.by_kind.lock().iter())
            .map(|(k, n)| (k.as_str().to_string(), json!(n)))
            .collect();
        json!({
            "agents": self.agents.load(Relaxed), "events": self.events.load(Relaxed),
            "logical_bytes": self.bytes.load(Relaxed), "workflows": self.workflows.load(Relaxed),
            "retries": self.retries.load(Relaxed), "failed_fixes": self.failed_fixes.load(Relaxed),
            "claims": self.claims.load(Relaxed), "empty_claims": self.empty_claims.load(Relaxed),
            "errors": self.errors.load(Relaxed), "watched_sessions": self.watched.load(Relaxed),
            "listeners": {"sessions": self.listened.load(Relaxed), "events": self.listen_events.load(Relaxed),
                          "finished_sessions": self.listen_done.load(Relaxed), "missed": self.listen_gaps.load(Relaxed),
                          "duplicates": self.listen_dups.load(Relaxed), "stray": self.listen_stray.load(Relaxed),
                          "read_back": self.listen_fetched.load(Relaxed)},
            "agents_by_kind": by_kind, "llm": {"dollars": llm, "by_model": by_model},
            "latency": {
                "append": self.append.json_ms(), "dispatch": self.dispatch.json_ms(),
                "complete": self.complete.json_ms(), "handoff": self.handoff.json_ms(), "fanin": self.fanin.json_ms(),
                "workflow": self.workflow.json_ms(), "watch": self.watch.json_ms(),
                "listen": self.listen.json_ms(), "join": self.join.json_ms(),
            },
        })
    }
}

/// CPU seconds (user + system, children reaped included) and RSS of the processes whose
/// command line contains `pattern`.
pub fn procs(patterns: &[String]) -> (f64, u64, usize) {
    let tick = 100.0; // CLK_TCK on Linux
    let (mut cpu, mut rss, mut n) = (0.0, 0u64, 0);
    let me = std::process::id().to_string();
    let Ok(dir) = std::fs::read_dir("/proc") else { return (0.0, 0, 0) };
    for e in dir.flatten() {
        let name = e.file_name().into_string().unwrap_or_default();
        if !name.bytes().all(|b| b.is_ascii_digit()) || name == me {
            continue;
        }
        let cmd = std::fs::read(e.path().join("cmdline")).unwrap_or_default();
        let cmd = String::from_utf8_lossy(&cmd).replace('\0', " ");
        if patterns.is_empty() || !patterns.iter().any(|p| cmd.contains(p.as_str())) {
            continue;
        }
        let Ok(stat) = std::fs::read_to_string(e.path().join("stat")) else { continue };
        let f: Vec<&str> = stat.rsplit_once(')').map(|x| x.1).unwrap_or("").split_whitespace().collect();
        if f.len() < 22 {
            continue;
        }
        let p = |i: usize| f[i].parse::<f64>().unwrap_or(0.0);
        // fields after ')' start at index 0 = state (field 3): utime 14 -> 11, stime 15 -> 12,
        // cutime 16 -> 13, cstime 17 -> 14, rss 24 -> 21 (pages)
        cpu += (p(11) + p(12) + p(13) + p(14)) / tick;
        // PSS: shared memory (PostgreSQL's shared_buffers) counted once over its processes
        let pss = std::fs::read_to_string(e.path().join("smaps_rollup")).ok().and_then(|r| {
            r.lines().find(|l| l.starts_with("Pss:"))?.split_whitespace().nth(1)?.parse::<u64>().ok()
        });
        rss += pss.map_or(p(21) as u64 * 4096, |kb| kb * 1024);
        n += 1;
    }
    (cpu, rss, n)
}

/// CPU seconds of this process's threads whose name starts with `prefix`.
pub fn threads_cpu(prefix: &str) -> f64 {
    let Ok(dir) = std::fs::read_dir("/proc/self/task") else { return 0.0 };
    let mut cpu = 0.0;
    for e in dir.flatten() {
        let comm = std::fs::read_to_string(e.path().join("comm")).unwrap_or_default();
        if !comm.starts_with(prefix) {
            continue;
        }
        let stat = std::fs::read_to_string(e.path().join("stat")).unwrap_or_default();
        let f: Vec<&str> = stat.rsplit_once(')').map(|x| x.1).unwrap_or("").split_whitespace().collect();
        let p = |i: usize| f.get(i).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
        cpu += (p(11) + p(12)) / 100.0;
    }
    cpu
}

pub fn self_cpu() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let f: Vec<&str> = stat.rsplit_once(')').map(|x| x.1).unwrap_or("").split_whitespace().collect();
    (f.get(11).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0)
        + f.get(12).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0))
        / 100.0
}

pub fn du(path: &str) -> u64 {
    fn walk(p: &std::path::Path) -> u64 {
        let Ok(m) = std::fs::symlink_metadata(p) else { return 0 };
        if m.is_dir() {
            std::fs::read_dir(p).map_or(0, |d| d.flatten().map(|e| walk(&e.path())).sum())
        } else {
            use std::os::unix::fs::MetadataExt;
            m.blocks() * 512 // allocated, as `du`
        }
    }
    walk(std::path::Path::new(path))
}

/// Bytes written to the block devices since boot (/proc/diskstats, sectors written).
pub fn disk_written() -> u64 {
    let s = std::fs::read_to_string("/proc/diskstats").unwrap_or_default();
    s.lines()
        .filter_map(|l| {
            let f: Vec<&str> = l.split_whitespace().collect();
            let name = f.get(2)?;
            // whole disks only
            let whole = (name.starts_with("vd") || name.starts_with("sd") || name.starts_with("nvme"))
                && !name.chars().last()?.is_ascii_digit()
                || (name.starts_with("nvme") && !name.contains('p'));
            whole.then(|| f.get(9)?.parse::<u64>().ok()).flatten()
        })
        .sum::<u64>()
        * 512
}
