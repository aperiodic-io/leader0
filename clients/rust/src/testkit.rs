//! A Leader0 cell in processes of this machine, for tests (feature `testkit`): nodes of the
//! `leader0-node` binary built from this tree, each a process on a port of its own, each in a
//! failure domain of its own. Nodes can be stopped and started again with their data, or started
//! late.
//!
//! The binary is `LEADER0_NODE_BIN`, else `leader0-node` where cargo put this test's own. It is
//! never built here: two tests would wait on one build lock. Every node's data is in a directory
//! of its own under the cluster's, removed when the [`Cluster`] is dropped.

use crate::Error;
use anyhow::{Context, Result, anyhow, bail, ensure};
use serde_json::{Map, Value, json};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::Duration;

/// The token every node takes, unless [`Options::token`] says otherwise.
pub const TOKEN: &str = "testkit";

/// What a cluster is made of.
#[derive(Clone, Debug)]
pub struct Options {
    /// How many nodes the cluster has (a cell is of three at most).
    pub nodes: usize,
    /// Those started at once ([`Cluster::start`] starts the others later). None: all of them.
    pub up: Option<Vec<usize>>,
    pub token: String,
    /// Each stream's config by name (a node's `streams`: `retention_bytes`, `retention_ms`,
    /// `owned`, `extents`, `export`).
    pub streams: Map<String, Value>,
    /// Any other field of a node's config, over the defaults (`rpc_timeout_ms`, `segment_size`,
    /// `dedup_window_ms`, ...).
    pub node: Map<String, Value>,
    /// Fields of one node's config only, over `node`, by node id.
    pub each: std::collections::BTreeMap<usize, Map<String, Value>>,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            nodes: 1,
            up: None,
            token: TOKEN.into(),
            streams: Map::new(),
            node: Map::new(),
            each: Default::default(),
        }
    }
}

impl Options {
    /// `n` nodes, all started.
    pub fn nodes(n: usize) -> Options {
        Options {
            nodes: n,
            ..Options::default()
        }
    }
    /// A stream's config.
    pub fn stream(mut self, name: &str, config: Value) -> Options {
        self.streams.insert(name.into(), config);
        self
    }
    /// A field of every node's config.
    pub fn set(mut self, key: &str, value: Value) -> Options {
        self.node.insert(key.into(), value);
        self
    }
    /// A field of node `i`'s config only.
    pub fn set_on(mut self, i: usize, key: &str, value: Value) -> Options {
        self.each.entry(i).or_default().insert(key.into(), value);
        self
    }
    /// Only these nodes started at once.
    pub fn up(mut self, which: &[usize]) -> Options {
        self.up = Some(which.to_vec());
        self
    }
}

/// A cluster's nodes, killed and their directories removed when it is dropped.
pub struct Cluster {
    /// Each node's address as a client gives it (`tcp://host:port`), by node id.
    pub nodes: Vec<String>,
    pub token: String,
    dir: tempfile::TempDir,
    bin: PathBuf,
    children: Vec<Option<Child>>,
    configs: Vec<PathBuf>,
    /// Each node's ports (rpc, metrics) on 127.0.0.1.
    ports: Vec<(u16, u16)>,
}

/// A port for a node, free when it is picked and unique in this process. Below Linux's ephemeral
/// range (32768 on), so no outgoing connection (the client's own, a peer's) takes it while a
/// node of a cluster is not started yet; each process starts at its own place in the range.
fn free_port() -> Result<u16> {
    use std::sync::atomic::{AtomicU32, Ordering};
    const LOW: u32 = 20_000;
    const SPAN: u32 = 12_000;
    static NEXT: AtomicU32 = AtomicU32::new(u32::MAX);
    let _ = NEXT.compare_exchange(
        u32::MAX,
        (std::process::id().wrapping_mul(2_654_435_761)) % SPAN,
        Ordering::SeqCst,
        Ordering::SeqCst,
    );
    for _ in 0..SPAN {
        let port = (LOW + NEXT.fetch_add(1, Ordering::SeqCst) % SPAN) as u16;
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return Ok(port);
        }
    }
    bail!("no free port in {LOW}..{}", LOW + SPAN)
}

/// The node's binary, looked for once per process: `LEADER0_NODE_BIN`, else `leader0-node`
/// beside this test's executable (`target/<profile>/leader0-node`, where a build of the
/// workspace puts it).
fn bin() -> Result<PathBuf> {
    static BIN: OnceLock<Result<PathBuf, String>> = OnceLock::new();
    let looked = BIN.get_or_init(|| {
        let named = std::env::var_os("LEADER0_NODE_BIN").map(PathBuf::from);
        let beside = || {
            let exe = std::env::current_exe().ok()?;
            let deps = exe.parent()?;
            Some(deps.parent()?.join("leader0-node"))
        };
        let bin = named
            .or_else(beside)
            .unwrap_or_else(|| "leader0-node".into());
        match bin.is_file() {
            true => Ok(bin),
            false => Err(format!(
                "no node binary at {}: run `cargo build -p leader0-cell --bin leader0-node`, \
                 and name what it built in LEADER0_NODE_BIN if this test is not of \
                 target/debug (a release's, a coverage run's)",
                bin.display()
            )),
        }
    });
    looked.clone().map_err(|e| anyhow!("{e}"))
}

impl Cluster {
    /// A cluster as `o` says, the nodes of `o.up` started and answering.
    pub fn new(o: Options) -> crate::Result<Cluster> {
        Self::new_(o).map_err(Error)
    }

    fn new_(o: Options) -> Result<Cluster> {
        ensure!(o.nodes >= 1, "a cluster has a node at least");
        ensure!(o.nodes <= 3, "a cell is of three nodes at most");
        let bin = bin()?;
        let dir = tempfile::tempdir().context("a directory for the cluster")?;
        let ports: Vec<(u16, u16)> = (0..o.nodes)
            .map(|_| Ok((free_port()?, free_port()?)))
            .collect::<Result<_>>()?;
        let nodes: Vec<String> = ports
            .iter()
            .map(|&(rpc, _)| format!("tcp://127.0.0.1:{rpc}"))
            .collect();
        let configs: Vec<PathBuf> = (0..o.nodes)
            .map(|i| {
                let path = dir.path().join(format!("node-{i}.json"));
                let listen = (
                    format!("127.0.0.1:{}", ports[i].0),
                    format!("127.0.0.1:{}", ports[i].1),
                );
                let cfg = config(&o, i, &nodes, &listen, dir.path());
                std::fs::write(&path, cfg.to_string()).context("write the node's config")?;
                Ok(path)
            })
            .collect::<Result<_>>()?;
        let mut c = Cluster {
            nodes,
            token: o.token.clone(),
            dir,
            bin,
            children: (0..o.nodes).map(|_| None).collect(),
            configs,
            ports,
        };
        // A cell forms only with every node up: start them all, wait until each serves, then
        // stop the ones `o.up` leaves out. A test sees them as down from the start, as the Go
        // SDK's tests start all and kill after the cell has formed.
        let up = o.up.clone().unwrap_or_else(|| (0..o.nodes).collect());
        for i in 0..o.nodes {
            c.launch(i)?;
        }
        for i in 0..o.nodes {
            c.wait_(i)?;
        }
        for i in (0..o.nodes).filter(|i| !up.contains(i)) {
            c.stop_(i)?;
        }
        Ok(c)
    }

    fn launch(&mut self, i: usize) -> Result<()> {
        if self.children[i].is_some() {
            return Ok(());
        }
        let log = std::fs::File::options()
            .create(true)
            .append(true)
            .open(self.dir.path().join(format!("node-{i}.log")))
            .context("open the node's log")?;
        let mut cmd = Command::new(&self.bin);
        cmd.arg("serve")
            .arg("--config")
            .arg(&self.configs[i])
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log);
        if std::env::var_os("RUST_LOG").is_none() {
            cmd.env("RUST_LOG", "warn");
        }
        let child = cmd.spawn().context("start the node")?;
        self.children[i] = Some(child);
        Ok(())
    }

    /// Waits until node `i` serves (`/health` 200), 60 s at most.
    pub fn wait(&mut self, i: usize) -> crate::Result<()> {
        self.wait_(i).map_err(Error)
    }

    fn wait_(&mut self, i: usize) -> Result<()> {
        let at = format!("127.0.0.1:{}", self.ports[i].1);
        let until = crate::clock::now() + Duration::from_secs(60);
        let mut last = String::new();
        while crate::clock::now() < until {
            match health(&at) {
                Ok(true) => return Ok(()),
                Ok(false) => last = "not serving yet".into(),
                Err(e) => last = e.to_string(),
            }
            // a node that exited (a config it refuses, a port taken): why, at once
            if let Some(child) = &mut self.children[i]
                && let Some(status) = child.try_wait()?
            {
                self.children[i] = None;
                bail!(
                    "node {i} exited before it served ({status}); its log:\n{}",
                    self.log(i)
                );
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        let log = self.log(i);
        Err(anyhow!(
            "node {i} did not serve within 60 s ({last}); its last lines:\n{log}"
        ))
    }

    /// What node `i` wrote to stdout and stderr, over all its starts.
    fn log(&self, i: usize) -> String {
        std::fs::read_to_string(self.dir.path().join(format!("node-{i}.log"))).unwrap_or_default()
    }

    /// Starts node `i` (one not started yet, or stopped) and waits until it serves.
    pub fn start(&mut self, i: usize) -> crate::Result<()> {
        self.start_(i).map_err(Error)
    }

    fn start_(&mut self, i: usize) -> Result<()> {
        self.launch(i)?;
        self.wait_(i)
    }

    /// Stops node `i` (SIGTERM, then SIGKILL after 10 s); its data stays for its next start.
    pub fn stop(&mut self, i: usize) -> crate::Result<()> {
        self.stop_(i).map_err(Error)
    }

    fn stop_(&mut self, i: usize) -> Result<()> {
        if let Some(child) = &mut self.children[i] {
            // (std sends no signal but SIGKILL)
            let pid = child.id().to_string();
            Command::new("kill").args(["-TERM", &pid]).status()?;
            let until = crate::clock::now() + Duration::from_secs(10);
            while child.try_wait()?.is_none() && crate::clock::now() < until {
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        self.kill_(i)
    }

    /// Kills node `i` at once (SIGKILL); its data stays for its next start.
    pub fn kill(&mut self, i: usize) -> crate::Result<()> {
        self.kill_(i).map_err(Error)
    }

    fn kill_(&mut self, i: usize) -> Result<()> {
        if let Some(mut child) = self.children[i].take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        Ok(())
    }

    /// Node `i`'s metrics, as Prometheus scrapes them (`/metrics`).
    pub fn metrics(&self, i: usize) -> crate::Result<String> {
        self.metrics_(i).map_err(Error)
    }

    fn metrics_(&self, i: usize) -> Result<String> {
        let mut s = TcpStream::connect(format!("127.0.0.1:{}", self.ports[i].1))?;
        s.set_read_timeout(Some(Duration::from_secs(5)))?;
        s.write_all(b"GET /metrics HTTP/1.0\r\nHost: node\r\n\r\n")?;
        let mut r = String::new();
        s.read_to_string(&mut r)?;
        let body = r.split_once("\r\n\r\n").map_or("", |(_, b)| b);
        Ok(body.to_string())
    }

    /// The value of the metric line that starts with `series ` (its name and labels) on node
    /// `i`, summed over the lines with that start.
    pub fn metric(&self, i: usize, series: &str) -> crate::Result<f64> {
        self.metric_(i, series).map_err(Error)
    }

    fn metric_(&self, i: usize, series: &str) -> Result<f64> {
        let m = self.metrics_(i)?;
        let head = format!("{series} ");
        let vals: Vec<f64> = m
            .lines()
            .filter_map(|l| l.strip_prefix(&head))
            .filter_map(|v| v.trim().parse().ok())
            .collect();
        ensure!(!vals.is_empty(), "no {series} on node {i}");
        Ok(vals.iter().sum())
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for child in self.children.iter_mut().flatten() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Node `i`'s config: what `leader0-node init` writes, with the testkit's addresses (`nodes`, by
/// id, as clients and peers reach them; `listen`, rpc and metrics) and `o`'s fields over it.
/// A field a cell refuses (the mesh's, the dropped, the not-built: `crates/cell/src/config.rs`)
/// is never written; `retention_ms` is set, which the cell refuses to be without.
fn config(
    o: &Options,
    i: usize,
    nodes: &[String],
    listen: &(String, String),
    dir: &std::path::Path,
) -> Value {
    let peers: Vec<Value> = (0..nodes.len())
        .filter(|&j| j != i)
        .map(|j| json!({"id": j, "domain": format!("d{j}"), "addr": nodes[j]}))
        .collect();
    let mut c = json!({
        "id": i,
        "domain": format!("d{i}"),
        "data_dir": dir.join(format!("n{i}")),
        "token": o.token,
        "tokens": [],
        "peer_token": (nodes.len() > 1).then_some("testkit-peers"),
        "listen_tcp": listen.0,
        "listen_metrics": listen.1,
        "tls": null,
        "peers": peers,
        "target_copies": nodes.len().min(3),
        "rpc_timeout_ms": 1000,
        "segment_size": 1 << 20,
        "retention_bytes": null,
        "retention_ms": 604_800_000u64,
        "retention_interval_ms": 10000,
        "tail_cache_bytes": 16 << 20,
        "dedup_window_ms": 300000,
        "dedup_max_entries": 1_000_000,
        "streams": o.streams,
        "recovery_progress_ms": 5000,
        "disk_reserve_bytes": 0,
    });
    let m = c.as_object_mut().expect("an object");
    for (k, v) in o.node.iter().chain(o.each.get(&i).into_iter().flatten()) {
        m.insert(k.clone(), v.clone());
    }
    c
}

/// Whether the node's metrics port answers `/health` with 200.
fn health(at: &str) -> Result<bool> {
    let mut s = TcpStream::connect(at)?;
    s.set_read_timeout(Some(Duration::from_secs(2)))?;
    s.write_all(b"GET /health HTTP/1.0\r\nHost: node\r\n\r\n")?;
    let mut r = String::new();
    s.read_to_string(&mut r)?;
    Ok(r.starts_with("HTTP/1.1 200") || r.starts_with("HTTP/1.0 200"))
}

#[cfg(test)]
mod props {
    use super::*;

    /// Why: nodes that share no token of their own take a client's for a peer's, which is
    /// given the whole log.
    #[test]
    fn nodes_of_a_cluster_have_a_token_of_their_own() {
        let o = Options::default();
        let at = ("127.0.0.1:1".to_string(), "127.0.0.1:2".to_string());
        let dir = std::path::Path::new("/tmp/x");
        let of = |n: usize| config(&o, 0, &vec!["tcp://a:1".to_string(); n], &at, dir);
        let peers = of(3)["peer_token"].clone();
        assert!(
            peers
                .as_str()
                .is_some_and(|p| !p.is_empty() && p != o.token)
        );
        assert!(of(1)["peer_token"].is_null());
    }

    /// Why: the clusters of one test process start in parallel, and two clusters must not share
    /// a port: the ports a cluster picks are all different.
    #[test]
    fn ports_of_a_cluster_differ() {
        let ports: Vec<(u16, u16)> = (0..3)
            .map(|_| Ok((free_port().unwrap(), free_port().unwrap())))
            .collect::<Result<_>>()
            .unwrap();
        let all: std::collections::HashSet<u16> = ports.iter().flat_map(|&(a, b)| [a, b]).collect();
        assert_eq!(all.len(), 6, "two nodes given one port: {ports:?}");
    }

    /// Why: the cell refuses a config with a setting it does not serve (`crates/cell/src/config.rs`,
    /// step E2 of docs/SIMPLIFICATION.md): the mesh's, the dropped, and the not-built-yet. The
    /// testkit's config is what a current node is started with, so it carries none of them, and
    /// it sets `retention_ms`, which the cell refuses to be without (every stream has an age
    /// limit). Issue #409: the suite did not run against current nodes, the config it wrote among
    /// the reasons.
    #[test]
    fn the_config_is_one_a_current_cell_accepts() {
        let o = Options::default();
        let at = ("127.0.0.1:1".to_string(), "127.0.0.1:2".to_string());
        let nodes = vec!["tcp://a:1".to_string()];
        let dir = std::path::Path::new("/tmp/x");
        let c = config(&o, 0, &nodes, &at, dir);
        let obj = c.as_object().expect("an object");
        // The cell refuses these by name (crates/cell/src/config.rs: DROPPED, NOT_BUILT, MESH).
        for refused in [
            "copy_ratio",
            "compacted_stream_bytes_max",
            "archive",
            "packs",
            "flush_delay_ms",
            "delete_within_ms",
            "node_key",
            "require_node_keys",
            "memory_reserve_bytes",
            "dormant_after_ms",
            "hot_streams_bytes",
            "repair_interval_ms",
            "peer_idle_ms",
            "commit_delay_us",
            "commit_siblings",
            "replicate_frames_in_flight",
            "summary_cache_bytes",
            "control",
            "control_voters",
            "control_heartbeat_ms",
            "control_election_ms",
            "replace_after_ms",
            "replace_voters_after_ms",
            "place_through_log",
            "flush_bytes",
            "feed_wake_batch_ms",
            "inflight_bytes",
        ] {
            assert!(
                !obj.contains_key(refused),
                "the config sets {refused}, which a cell refuses by name"
            );
        }
        // The cell refuses a stream class with these (CLASS_DROPPED, CLASS_NOT_BUILT).
        if let Some(streams) = obj.get("streams").and_then(|s| s.as_object()) {
            for (class, cfg) in streams {
                if let Some(fields) = cfg.as_object() {
                    for refused in ["compacted", "pack", "copies", "tier", "remote_retention_ms"] {
                        assert!(
                            !fields.contains_key(refused),
                            "streams.{class} sets {refused}, which a cell refuses by name"
                        );
                    }
                }
            }
        }
        // The cell requires an age limit: "every stream has an age limit: say it in retention_ms".
        assert!(
            c["retention_ms"].is_number(),
            "the config sets no retention_ms, which a cell refuses: every stream has an age limit"
        );
    }
}
