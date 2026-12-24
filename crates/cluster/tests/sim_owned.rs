//! Work in progress: three real nodes and three competing owners of one stream on a simulated
//! network and disk (`N` seeds from `FROM`; `TRACE=1` prints a failing one).
// (it times the runs by the real clock)
#![allow(clippy::disallowed_methods)]
#![cfg(feature = "sim")]
use leader0_client::owned::Owner;
use leader0_cluster::client::MeshClient;
use leader0_cluster::node::{Node, NodeConfig, PeerConfig};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const HOSTS: [&str; 3] = ["n0", "n1", "n2"];
const CLIENTS: [&str; 3] = ["c0", "c1", "c2"];

#[derive(Default)]
struct World {
    epoch: u64,
    n: u64,
    acked: BTreeMap<u64, Vec<u8>>,
    trace: Vec<String>,
    bad: Option<String>,
    healed: bool,
    done: u32,
    claims: u32,
}
type W = Arc<Mutex<World>>;

fn say(w: &W, s: String) {
    let at = turmoil::sim_elapsed().unwrap_or_default().as_millis();
    w.lock().unwrap().trace.push(format!("{at:>6} {s}"));
}

fn cfg(i: u32, dir: &std::path::Path) -> NodeConfig {
    let mut c = leader0_node::test_util::single(
        i,
        HOSTS[i as usize],
        dir.join(HOSTS[i as usize]),
        "t".into(),
    );
    c.listen_tcp = Some("0.0.0.0:7000".parse().unwrap());
    c.target_copies = 3;
    c.peers = (0..3u32)
        .filter(|&j| j != i)
        .map(|j| PeerConfig {
            id: j,
            domain: HOSTS[j as usize].into(),
            addr: format!("tcp://{}:7000", HOSTS[j as usize]),
            group: None,
        })
        .collect();
    c.rpc_timeout_ms = 1_000;
    c.repair_interval_ms = 500;
    c.segment_size = 1 << 20;
    c
}

/// claims, and every event acknowledged before the claim must be in its log at its number
async fn claim(w: &W, mc: &Arc<MeshClient>, who: &str, rng: &mut StdRng) -> Option<Owner> {
    let (epoch, before) = {
        let mut g = w.lock().unwrap();
        g.epoch += 1;
        (g.epoch, g.acked.clone())
    };
    let node = rng.random_range(0..3);
    let mut o = match Owner::takeover_on(mc.clone(), node, "o/s", epoch).await {
        Ok(o) => o,
        Err(e) => {
            say(w, format!("{who} claim {epoch} on n{node}: {e:#}"));
            return None;
        }
    };
    say(
        w,
        format!("{who} claim {epoch} on n{node}: len {}", o.len()),
    );
    let mut got = BTreeMap::new();
    let mut from = 0;
    while from < o.len() {
        match o.read(from, 1 << 20).await {
            Ok(r) if !r.is_empty() => {
                for (s, p) in r {
                    from = s + 1;
                    got.insert(s, p.to_vec());
                }
            }
            _ => return Some(o),
        }
    }
    let mut g = w.lock().unwrap();
    g.claims += 1;
    for (s, p) in before {
        if got.get(&s) != Some(&p) {
            let m = format!(
                "event {s} ({:?}) acknowledged, the owner of epoch {epoch} has {:?}",
                String::from_utf8_lossy(&p),
                got.get(&s).map(|p| String::from_utf8_lossy(p).into_owned())
            );
            g.bad.get_or_insert(m);
        }
    }
    drop(g);
    let _ = &mut o;
    Some(o)
}

async fn client(w: W, k: usize, seed: u64) -> turmoil::Result {
    let who = CLIENTS[k];
    let mut rng = StdRng::seed_from_u64(seed ^ (k as u64 + 1) << 32);
    let addrs = HOSTS
        .iter()
        .map(|h| format!("tcp://{h}:7000").parse().unwrap())
        .collect();
    let mut mc = Arc::into_inner(MeshClient::new(addrs, "t".into()).unwrap()).unwrap();
    mc.rpc_timeout = Duration::from_secs(3);
    let mc = Arc::new(mc);
    loop {
        let last = w.lock().unwrap().healed;
        if let Some(mut o) = claim(&w, &mc, who, &mut rng).await {
            if last {
                break;
            }
            for _ in 0..rng.random_range(1..20) {
                let p = {
                    let mut g = w.lock().unwrap();
                    g.n += 1;
                    format!("{}", g.n).into_bytes()
                };
                match o.append(&[(1, &p)]).await {
                    Ok(seq) => {
                        say(
                            &w,
                            format!(
                                "{who} {} at {seq}: {}",
                                o.epoch(),
                                String::from_utf8_lossy(&p)
                            ),
                        );
                        let mut g = w.lock().unwrap();
                        if let Some(old) = g.acked.insert(seq, p.clone()) {
                            let m = format!(
                                "number {seq} acknowledged for {:?} and {:?}",
                                String::from_utf8_lossy(&old),
                                String::from_utf8_lossy(&p)
                            );
                            g.bad.get_or_insert(m);
                        }
                    }
                    Err(e) => {
                        say(
                            &w,
                            format!(
                                "{who} {} append {}: {e:#}",
                                o.epoch(),
                                String::from_utf8_lossy(&p)
                            ),
                        );
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(rng.random_range(0..30))).await;
            }
        }
        tokio::time::sleep(Duration::from_millis(rng.random_range(1..300))).await;
    }
    w.lock().unwrap().done += 1;
    Ok(())
}

fn run(seed: u64) -> (Vec<String>, Option<String>, usize, u32) {
    let e = |k: &str, d: u64| std::env::var(k).map_or(d, |v| v.parse().unwrap());
    leader0_storage::sim::slow_disk(seed, e("DISK", 20));
    let secs = e("SECS", 10);
    let mut rng = StdRng::seed_from_u64(seed ^ 0x6661);
    let mut b = turmoil::Builder::new();
    b.rng_seed(seed)
        .simulation_duration(Duration::from_secs(600))
        .min_message_latency(Duration::from_millis(1))
        .max_message_latency(Duration::from_millis(5))
        .tcp_capacity(4096);
    let mut sim = b.build();
    let tmp = tempfile::tempdir().unwrap();
    let w: W = Arc::default();
    for (i, h) in HOSTS.iter().enumerate() {
        let c = cfg(i as u32, tmp.path());
        sim.host(*h, move || {
            let c = c.clone();
            async move {
                Node::run(c, |_| std::future::pending::<()>())
                    .await
                    .map_err(|e| format!("{e:#}"))?;
                Ok(())
            }
        });
    }
    for (k, c) in CLIENTS.iter().enumerate() {
        sim.client(*c, client(w.clone(), k, seed));
    }
    let mut down: Option<(usize, u64)> = None;
    let mut ms = 0u64;
    let heal = secs * 1000;
    loop {
        if let Err(e) = sim.step() {
            w.lock().unwrap().bad.get_or_insert(format!("sim: {e}"));
        }
        ms += 1;
        if let Some((n, at)) = down
            && ms >= at
        {
            sim.bounce(HOSTS[n]);
            say(&w, format!("n{n} up"));
            down = None;
        }
        if ms < heal && ms.is_multiple_of(50) && ms > 500 {
            let a = rng.random_range(0..3);
            let any: Vec<&str> = HOSTS
                .iter()
                .chain(&CLIENTS)
                .copied()
                .filter(|h| *h != HOSTS[a])
                .collect();
            let to = any[rng.random_range(0..any.len())];
            match rng.random_range(0..12) {
                0 | 1 => sim.hold(HOSTS[a], to),
                2..5 => sim.release(HOSTS[a], to),
                5 => sim.partition(HOSTS[a], to),
                6 | 7 => sim.repair(HOSTS[a], to),
                8 => sim.set_link_latency(
                    HOSTS[a],
                    to,
                    Duration::from_millis(rng.random_range(1..200)),
                ),
                9 if down.is_none() => {
                    sim.crash(HOSTS[a]);
                    say(&w, format!("n{a} down"));
                    down = Some((a, ms + rng.random_range(10..2000)));
                }
                _ => {}
            }
        }
        if ms == heal {
            for a in HOSTS {
                for t in HOSTS.iter().chain(&CLIENTS) {
                    if a != *t {
                        sim.release(a, *t);
                        sim.repair(a, *t);
                        sim.set_link_latency(a, *t, Duration::from_millis(2));
                    }
                }
            }
            w.lock().unwrap().healed = true;
        }
        let g = w.lock().unwrap();
        if g.bad.is_some() || g.done == 3 {
            break;
        }
        if ms > heal + 60_000 {
            drop(g);
            w.lock().unwrap().bad = Some("no claim after the network healed".into());
            break;
        }
    }
    drop(sim);
    let mut g = w.lock().unwrap();
    (
        std::mem::take(&mut g.trace),
        g.bad.take(),
        g.acked.len(),
        g.claims,
    )
}

#[test]
fn spike() {
    if std::env::var("RUST_LOG").is_ok() {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .init();
    }
    let e = |k: &str, d: u64| std::env::var(k).map_or(d, |v| v.parse().unwrap());
    let (from, n) = (e("FROM", 0), e("N", 5));
    let mut bad = 0;
    for seed in from..from + n {
        let t = std::time::Instant::now();
        let (trace, r, acked, claims) = run(seed);
        println!(
            "seed {seed}: {:?} acked {acked} claims {claims} lines {} {:?}",
            t.elapsed(),
            trace.len(),
            r
        );
        if r.is_some() {
            bad += 1;
            if std::env::var("TRACE").is_ok() {
                println!("{}", trace.join("\n"));
            }
        }
    }
    println!("{bad} bad of {n}");
}
