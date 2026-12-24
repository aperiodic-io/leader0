//! Time from the nodes' start (all at once, as a test's cluster starts) to listening and to the
//! first acknowledged append, with the CPU or the disk contended. A measurement, not a
//! check: `cargo test --release -p leader0-cluster --test startup -- --ignored --nocapture`
//! prints the median and range of `LEADER0_STARTUP_RUNS` runs (5) of `LEADER0_STARTUP_NODES`
//! nodes (3). `LEADER0_STARTUP_BURN=k` spins k threads beside them, `LEADER0_STARTUP_DISK=1`
//! fsyncs 4 MiB writes beside them, `LEADER0_STARTUP_STREAMS=m` restarts nodes that hold m
//! streams (an empty data directory otherwise); `LEADER0_STARTUP_SPLIT=1` prints each node's
//! open and listen, `RUST_LOG` the nodes' log (its recovery phases).
#![allow(clippy::disallowed_methods)]

use leader0_cluster::client::{MeshClient, Writer};
use leader0_cluster::node::{Node, PeerConfig};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

fn env(k: &str, d: usize) -> usize {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

struct Run {
    cfgs: Vec<leader0_cluster::node::NodeConfig>,
    addrs: Vec<String>,
    _dir: tempfile::TempDir,
}

fn setup(n: u32) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let ports: Vec<u16> = (0..n)
        .map(|_| {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        })
        .collect();
    let domains = ["a", "b", "c"];
    let addrs: Vec<String> = ports
        .iter()
        .map(|p| format!("tcp://127.0.0.1:{p}"))
        .collect();
    let cfgs = (0..n)
        .map(|i| {
            let mut c = leader0_node::test_util::single(
                i,
                domains[i as usize],
                dir.path().join(format!("n{i}")),
                "secret-token".into(),
            );
            c.listen_tcp = Some(format!("127.0.0.1:{}", ports[i as usize]).parse().unwrap());
            c.peers = (0..n)
                .filter(|&j| j != i)
                .map(|j| PeerConfig {
                    id: j,
                    domain: domains[j as usize].into(),
                    addr: addrs[j as usize].clone(),
                    group: None,
                })
                .collect();
            c
        })
        .collect();
    Run {
        cfgs,
        addrs,
        _dir: dir,
    }
}

struct Booted(Vec<(Arc<Node>, tokio::task::JoinHandle<()>)>);

impl Booted {
    async fn stop(self) {
        for (n, repair) in self.0 {
            repair.abort();
            _ = repair.await;
            n.shutdown().await;
        }
    }
}

fn client(r: &Run) -> Arc<MeshClient> {
    let addrs = r.addrs.iter().map(|a| a.parse().unwrap()).collect();
    MeshClient::new(addrs, "secret-token".into()).unwrap()
}

/// Starts every node at once, as three processes are, each with `run`'s repair loop and
/// controller; returns the nodes, the time until the last listens, and the time until a client's
/// append is acknowledged on two of them (one alone). `stop` ends them, their loops too: a run's
/// nodes left running would load the next.
async fn boot(r: &Run, tag: &str) -> (Booted, Duration, Duration) {
    let t0 = Instant::now();
    let hs: Vec<_> = r
        .cfgs
        .iter()
        .cloned()
        .map(|c| {
            tokio::spawn(async move {
                let t = Instant::now();
                let n = Node::open(c).await.unwrap();
                let o = t.elapsed();
                n.listen(None).await.unwrap();
                if std::env::var("LEADER0_STARTUP_SPLIT").is_ok() {
                    println!("open {o:?} listen {:?}", t.elapsed() - o);
                }
                let m = n.clone();
                let repair = tokio::spawn(async move {
                    let every = Duration::from_millis(m.local.cfg.repair_interval_ms.max(50));
                    loop {
                        tokio::time::sleep(every).await;
                        m.repair_step().await;
                    }
                });
                // (none without `replace_after_ms`, as here)
                n.spawn_controller();
                (n, repair)
            })
        })
        .collect();
    let mut nodes = Booted(vec![]);
    for h in hs {
        nodes.0.push(h.await.unwrap());
    }
    let listening = t0.elapsed();
    let n = r.cfgs.len() as u8;
    let mut w = Writer::new(client(r), &format!("first-{tag}"), "w", 1, 0, n);
    let mut i = 0u64;
    loop {
        i += 1;
        if let Ok(a) = w.append(&[(i, b"x")]).await
            && a.ack.copies >= n.min(2)
        {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(120), "no ack");
    }
    (nodes, listening, t0.elapsed())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, not a check"]
async fn time_to_first_ack() {
    if std::env::var("RUST_LOG").is_ok() {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .init();
    }
    let burn = env("LEADER0_STARTUP_BURN", 0);
    let runs = env("LEADER0_STARTUP_RUNS", 5);
    let streams = env("LEADER0_STARTUP_STREAMS", 0);
    let nodes = env("LEADER0_STARTUP_NODES", 3) as u32;
    let stop = Arc::new(AtomicBool::new(false));
    let spin: Vec<_> = (0..burn)
        .map(|_| {
            let s = stop.clone();
            std::thread::spawn(move || {
                let mut x = 0u64;
                while !s.load(Ordering::Relaxed) {
                    x = std::hint::black_box(x.wrapping_add(1));
                }
            })
        })
        .collect();
    // (a busy runner's disk: a writer that fsyncs 4 MiB at a time beside the nodes)
    let disk = (env("LEADER0_STARTUP_DISK", 0) > 0).then(|| {
        let s = stop.clone();
        let d = tempfile::tempdir().unwrap();
        std::thread::spawn(move || {
            use std::io::Write;
            let buf = vec![1u8; 4 << 20];
            while !s.load(Ordering::Relaxed) {
                let mut f = std::fs::File::create(d.path().join("load")).unwrap();
                for _ in 0..64 {
                    f.write_all(&buf).unwrap();
                    f.sync_data().unwrap();
                }
            }
        })
    });
    let (mut listen, mut ack) = (vec![], vec![]);
    for k in 0..runs {
        let r = setup(nodes);
        if streams > 0 {
            let (ns, ..) = boot(&r, "seed").await;
            let mc = client(&r);
            for s in 0..streams {
                let mut w = Writer::new(mc.clone(), &format!("s{s}"), "w", 1, 0, nodes as u8);
                w.append(&[(1, b"x")]).await.unwrap();
            }
            ns.stop().await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let (ns, l, a) = boot(&r, &format!("{k}")).await;
        listen.push(l.as_secs_f64());
        ack.push(a.as_secs_f64());
        ns.stop().await;
    }
    stop.store(true, Ordering::Relaxed);
    for h in spin.into_iter().chain(disk) {
        h.join().unwrap();
    }
    let rep = |name: &str, v: &mut Vec<f64>| {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        println!(
            "STARTUP nodes={nodes} burn={burn} disk={} streams={streams} {name}",
            env("LEADER0_STARTUP_DISK", 0)
        );
        println!(
            "  {name}: median {:.3}s min {:.3}s max {:.3}s ({:?})",
            v[v.len() / 2],
            v[0],
            v[v.len() - 1],
            v
        );
    };
    rep("listening", &mut listen);
    rep("first_ack", &mut ack);
}
