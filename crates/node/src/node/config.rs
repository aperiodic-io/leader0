//! The edition's rules, and the WAL's commit delay; the node's config itself is leader0-export's
//! (`leader0_export::config`), re-exported here at its old paths.

use super::*;

pub(super) use leader0_export::config::unbounded;
pub use leader0_export::config::{
    ClassKey, EntitlementConfig, NodeConfig, PeerConfig, StreamConfig, class_of, classed,
    control_election_ms, control_heartbeat_ms, copies_of, ordinal, owned_by, reload_ms,
};

/// What of the config only the node's WAL reads.
pub trait CommitDelay {
    /// The WAL's commit delay (`commit_delay_us`, `commit_siblings`).
    fn commit_delay(&self) -> crate::wal::Delay;
}

impl CommitDelay for NodeConfig {
    fn commit_delay(&self) -> crate::wal::Delay {
        crate::wal::Delay {
            wait: Duration::from_micros(self.commit_delay_us),
            siblings: self.commit_siblings,
        }
    }
}

/// What a node on its own refuses (`cluster` false: the one-node binary; the design notes,
/// "Clustering in Core"): a config that needs more than one node or the control plane, write
/// caching (with one copy a power cut loses what it acknowledged: lostwrites.feature), and a
/// data directory a cluster kept, before the node writes anything there. Static scoped tokens
/// are Core's, one node's too.
pub fn edition(cfg: &NodeConfig, cluster: bool) -> Result<()> {
    if cluster {
        return Ok(());
    }
    let copies = (cfg.streams.iter()).find(|(_, c)| c.copies.is_some_and(|n| n > 1));
    let asked = [
        (!cfg.peers.is_empty()).then(|| format!("peers ({} given)", cfg.peers.len())),
        (cfg.target_copies > 1).then(|| format!("target_copies = {}", cfg.target_copies)),
        copies.map(|(k, c)| format!("streams.{k}.copies = {}", c.copies.unwrap())),
        cfg.control.then(|| "control = true".into()),
        (cfg.object_store.as_ref())
            .filter(|o| !o.destinations.is_empty())
            .map(|_| "object_store.destinations".into()),
        (cfg.object_store.as_ref().and_then(|o| o.takeover_ms))
            .map(|_| "object_store.takeover_ms".into()),
        (cfg.flush_delay_ms > 0).then(|| {
            format!(
                "flush_delay_ms = {} (write caching rests on replicas)",
                cfg.flush_delay_ms
            )
        }),
    ];
    if let Some(what) = asked.into_iter().flatten().next() {
        return Err(one_node(what));
    }
    for kept in ["control", "placement.json"] {
        let p = cfg.data_dir.join(kept);
        anyhow::ensure!(
            !p.exists(),
            "{} is a cluster's (its control plane or placement): {ONE_NODE}",
            p.display()
        );
    }
    Ok(())
}

/// What a Community `leader0-node` refuses on its command line, before it writes: `init --nodes`
/// for more than one node (a cluster is `leader0-node`'s), and `restore --tenant`, a tenants'
/// feature (Enterprise's, and a node without tenants has none whichever binary).
pub fn edition_command(nodes: u32, tenant: bool, cluster: bool) -> Result<()> {
    match () {
        _ if nodes > 1 && !cluster => Err(one_node(format!("--nodes {nodes}"))),
        _ if tenant && !cluster => Err(needs_enterprise("--tenant")),
        _ => Ok(()),
    }
}

/// What a Community node refuses to serve (`enterprise` false; the design notes, step G):
/// a request only a cluster or its tenants make, answered by saying so. A request of the frame
/// `kind`, or the control request `c` once it is parsed. (`Scope` is answered: no key is taken,
/// which a gateway tells its client as a bad key.)
pub fn edition_serves(kind: Kind, c: Option<&Control>, cluster: bool) -> Result<()> {
    if cluster {
        return Ok(());
    }
    match (kind_edition(kind), c.map(control_edition)) {
        (Edition::Cluster(what), _) | (_, Some(Edition::Cluster(what))) => Err(one_node(what)),
        (Edition::Enterprise(what), _) | (_, Some(Edition::Enterprise(what))) => {
            Err(needs_enterprise(what))
        }
        _ => Ok(()),
    }
}
