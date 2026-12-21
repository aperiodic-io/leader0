//! The archive steps' helpers the one-node scenarios share (features/tiered.feature, drain,
//! the export): a node's config edited and the nodes restarted, a metric of a node's, the nodes up.
//! The archive's own steps are leader0-cluster's (tests/acceptance/mesh).

use super::*;
use std::collections::BTreeMap;

/// Every node's config, edited as an operator would and the nodes restarted on it.
pub async fn reconfigure(w: &Mesh, edit: impl Fn(&mut serde_json::Value)) {
    for i in 0..w.n {
        w.kill(i);
        let p = w.root().join(format!("node-{i}.json"));
        let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        edit(&mut v);
        std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    }
}

pub async fn start_all(w: &Mesh) {
    for i in 0..w.n {
        w.start(i);
    }
    for i in 0..w.n {
        w.wait_ready(i).await;
    }
}

/// A series of node `i`, by destination: `name{destination="..."} value`.
pub async fn series(w: &Mesh, i: usize, name: &str) -> BTreeMap<String, f64> {
    let m = scrape(w, i).await;
    let of = |l: &&str| l.split(['{', ' ']).next() == Some(name);
    let sample = |l: &str| {
        let dest = l.split('"').nth(1).unwrap_or_default().to_string();
        (dest, l.rsplit(' ').next().unwrap().parse().unwrap())
    };
    let found: BTreeMap<_, _> = (series_of(&m).into_iter().filter(of).map(sample)).collect();
    assert!(!found.is_empty(), "node {i} has no {name}:\n{m}");
    found
}

/// The largest of a series of node `i` over its destinations.
pub async fn gauge(w: &Mesh, i: usize, name: &str) -> f64 {
    series(w, i, name).await.into_values().fold(0.0, f64::max)
}

/// The nodes that are up.
pub fn up(w: &Mesh) -> Vec<usize> {
    let procs = w.procs.lock().unwrap();
    (0..w.n).filter(|i| procs[*i].is_some()).collect()
}
