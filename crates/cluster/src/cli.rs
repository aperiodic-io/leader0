//! The `leader0-node` binary's commands (the design notes, "Clustering in Core"): the
//! cluster's, run by a node of any edition (`main`), and an edition's own beside them (Core's
//! has none).

use crate::client::{MeshClient, Writer};
use crate::control::{Level, NoTenants, Tenancy};
use crate::node::{NodeConfig, NodeOf, PeerConfig};
use crate::proto::{Control, ControlResp, ListBefore, Member};
use crate::transport::Addr;
use anyhow::{Context, Result};
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use std::path::PathBuf;
use std::time::Duration;

#[derive(Parser)]
#[command(
    name = "leader0-node",
    version,
    about = "Leader0 mesh node and admin CLI"
)]
struct Cli<X: Subcommand> {
    #[command(subcommand)]
    cmd: Of<X>,
}

/// The cluster's commands, and the edition's `X`.
#[derive(Subcommand)]
enum Of<X: Subcommand> {
    #[command(flatten)]
    Core(Cmd),
    #[command(flatten)]
    Edition(X),
}

/// Core's own commands: none.
#[derive(Subcommand)]
pub enum NoCommands {}

/// The cluster's commands.
#[derive(Subcommand)]
pub enum Cmd {
    /// Run a node.
    Serve {
        #[arg(long)]
        config: PathBuf,
        /// The config lists every node in `peers`; this node is the one whose id is the
        /// hostname's ordinal (a StatefulSet pod `leader0-2` is node 2).
        #[arg(long)]
        member_from_hostname: bool,
        /// Tokio worker threads (default: all cores).
        #[arg(long)]
        threads: Option<usize>,
        /// `current-thread` (the default, unless `--threads` is given) runs the node's network
        /// and replication on one thread: the least CPU per record. `multi-thread` only for a
        /// node with 2+ cores to itself that needs its peak rate (about 37% more at about 30%
        /// more CPU per batch, on 2 cores).
        #[arg(long, value_enum)]
        runtime: Option<Runtime>,
    },
    /// Write configs for an N-node local cluster (one failure domain label per node).
    Init {
        #[arg(long, default_value_t = 3)]
        nodes: u32,
        #[arg(long)]
        dir: PathBuf,
        #[arg(long, default_value_t = 7000)]
        base_port: u16,
        /// Segment file size in MiB.
        #[arg(long, default_value_t = 1024)]
        segment_mb: u64,
        /// Keep at most this many MiB of log per node (unbounded if unset).
        #[arg(long)]
        retention_mb: Option<u64>,
        #[arg(long, default_value_t = 1000)]
        rpc_timeout_ms: u64,
    },
    /// Query node status.
    Status {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value_t = 0)]
        node: usize,
    },
    /// The names of the streams with a prefix that hold something, one a line.
    Streams {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value = "")]
        prefix: String,
    },
    /// Who holds an owned stream's pen, as each node has it: the epoch it is fenced at (the
    /// newest owner's), the runs of its log it holds to (each owner's epoch and first sequence
    /// number),
    /// the events it holds, and the epoch the stream is deleted below. A line a node; a node
    /// that does not answer says why, and the command fails if none does.
    Owner {
        stream: String,
        #[arg(long)]
        cluster: PathBuf,
        /// One JSON object in place of the lines.
        #[arg(long)]
        json: bool,
    },
    /// What the streams with a prefix hold on each node, a line a node (the usage meter's
    /// sample; a node that does not answer is left out, and the command fails).
    Stored {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value = "")]
        prefix: String,
    },
    /// Restore a node of an empty cluster from the off-site archive, before it is started
    /// (the design notes): every batch the archive holds of the node's streams goes
    /// to its log. Run it on every node, with the node's own config. It fails on an object
    /// that is missing or does not read, and prints what it did and how long it took.
    Restore {
        /// The node's config, as `serve` takes it.
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        member_from_hostname: bool,
        /// Another archive than the config's (`object_store`, with its destinations): one
        /// url, and its options below.
        #[arg(long)]
        from: Option<String>,
        /// That store's options, `name=value` (as `object_store.options`).
        #[arg(long)]
        option: Vec<String>,
        /// One tenant alone: what the archive holds under its prefix.
        #[arg(long)]
        tenant: Option<String>,
        /// Go on past what does not read, and list it.
        #[arg(long)]
        lossy: bool,
    },
    /// Export the stopped node to one file that a Community node's `restore` takes
    /// (the design notes): every stream's batches the node holds and the
    /// reader groups' positions. Refused unless the list gives the node every stream (as many
    /// copies as nodes) and repair has filled every log it holds.
    Backup {
        /// The node's config, as `serve` takes it.
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        member_from_hostname: bool,
        #[arg(long)]
        to: PathBuf,
        /// Export what the node holds though it is not the cluster's whole.
        #[arg(long)]
        partial: bool,
    },
    /// Append N demo events (descending event time, ascending sequence).
    Demo {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value_t = 10)]
        count: u64,
        /// Copies to wait for: by default the SDKs' producers', two, or fewer on a smaller cluster
        #[arg(long)]
        copies: Option<u8>,
        #[arg(long, default_value = "market")]
        stream: String,
        #[arg(long, default_value = "demo-writer")]
        writer: String,
        #[arg(long, default_value_t = 0)]
        node: usize,
    },
    /// Event-time ordered read of a stream from one node.
    Read {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value = "market")]
        stream: String,
        #[arg(long, default_value_t = 0)]
        node: usize,
        #[arg(long, default_value_t = 100)]
        limit: u32,
    },
    /// Suspend the writes to every stream of a prefix, and with `--reads` its reads too, until
    /// `resume`: clients are answered to ask again. Ends once every node has said that it goes
    /// by it and has answered what it took before; `--cluster` has to name every node.
    Suspend {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, required = true)]
        prefix: Vec<String>,
        #[arg(long)]
        reads: bool,
        /// Go on from a run that died: a prefix that it had lifted, or never suspended, stays so,
        /// and the command says that and fails; none of that run's commands counts after this.
        #[arg(long)]
        take: bool,
        /// This run's number: a command of a lower one than a prefix has seen is refused, so
        /// one that arrives late changes nothing. The time in milliseconds, unless given.
        #[arg(long)]
        token: Option<u64>,
    },
    /// Lift the suspension of a prefix (`suspend`).
    Resume {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, required = true)]
        prefix: Vec<String>,
        #[arg(long)]
        token: Option<u64>,
    },
    /// Copy every stream of a prefix, and the readers' positions in them, from one cluster into
    /// another: the same batches, under the same sequences and with their accept times. Copied
    /// again it goes on from what the target has. Suspend the prefix's writes in the source
    /// (`suspend`) before the last copy, or what it takes meanwhile may stay behind.
    Copy {
        /// The source's client config, which names every node of it.
        #[arg(long)]
        from: PathBuf,
        /// The target's.
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, required = true)]
        prefix: Vec<String>,
        /// The token of the target's suspension of the prefix (`suspend`), if it is under one.
        #[arg(long)]
        token: Option<u64>,
    },
    /// The control plane's voters and learners, and its leader, as one node has them. With
    /// `--promote ID`, `--demote ID` or `--replace DEAD --with ID`, after the leader made that
    /// change, one voter at a time: a learner promoted must answer and hold the log, and no
    /// demotion leaves fewer than three voters of three nodes or more (replace a dead voter
    /// instead). Asked again after an error, it does nothing done twice.
    Voters {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value_t = 0)]
        node: usize,
        #[arg(long, conflicts_with_all = ["demote", "replace"])]
        promote: Option<u64>,
        #[arg(long, conflicts_with = "replace")]
        demote: Option<u64>,
        #[arg(long, requires = "with")]
        replace: Option<u64>,
        #[arg(long, requires = "replace")]
        with: Option<u64>,
    },
    /// Trigger an anti-entropy pass on one node.
    Repair {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value_t = 0)]
        node: usize,
    },
    /// Reread every batch one node holds from its disk, and restore each that does not read
    /// from a peer holding the bytes the node acknowledged.
    Scrub {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value_t = 0)]
        node: usize,
    },
    /// Give every node a new list of the cluster's nodes: streams move to the nodes the list
    /// adds and off the nodes it leaves out, which keep what they hold until the streams'
    /// new nodes have it. `--cluster` lists every node to tell, those added and those left
    /// out included; `--nodes` is the new list (a JSON array of `{"id", "domain", "addr"}`).
    ///
    /// On a cluster whose nodes set `place_through_log` the list is committed to the control
    /// plane's log, which takes a majority of the voters.
    ///
    /// Refused while more than one node has not settled under the list the cluster goes by
    /// (followed every peer and handed off what it left): a takeover of an owned stream while
    /// two lists' moves overlap can number over acknowledged events. Refused too if the list
    /// takes out a node that does not answer together with another: the other may have the only
    /// copy left of events both acknowledged. Take the silent node out alone, let the cluster
    /// settle, then the other. `--force` gives the list anyway, says so, and can lose
    /// acknowledged events. A list says which one came before it, for a node that was down for
    /// that one. After `--force` that can be too little: a node down for several lists may
    /// tell a reader a stream has ended while it lacks batches acknowledged meanwhile, until it
    /// settles.
    ///
    /// A node may name its placement group (`"group": 0`): streams are then on nodes of one
    /// group. `--groups-of N` lays the nodes that name none out in new groups of N (12 if not
    /// said), each failure domain spread over them evenly.
    ///
    /// `--nodes` may instead be `{"nodes": [...], "target_copies": N, "keys": {"0": "..."}}`,
    /// with the nodes' public keys (`node-key`). A key left out is revoked. A list with a node
    /// and not its key is refused without `--force`; so is one that does not say the keys while
    /// the nodes go by lists with different ones, `--force` or not.
    Place {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long)]
        nodes: PathBuf,
        #[arg(long, num_args = 0..=1, default_missing_value = GROUPS_OF, value_parser = clap::value_parser!(u32).range(1..))]
        groups_of: Option<u32>,
        #[arg(long)]
        force: bool,
    },
    /// Make a node's key: `node_key` for its config, and the public half for `place`'s `keys`.
    NodeKey,
}

/// `placement::GROUP_NODES`, as clap takes a default.
const GROUPS_OF: &str = "12";

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Runtime {
    MultiThread,
    CurrentThread,
}

/// Waits until every node has said that it knows of suspensions: a node of a version before
/// them cannot read the command in the control plane's log, and takes nothing after it. (So
/// a node that is down is waited for before anything is suspended.)
pub async fn known(c: &MeshClient, prefix: &str, token: u64) -> Result<()> {
    let asked = Control::Suspension {
        prefix: prefix.into(),
        token,
    };
    for at in 0..c.node_count() {
        let mut told = false;
        while let Err(e) = c.control(at, &asked).await {
            let e = format!("{e:#}");
            anyhow::ensure!(
                !e.contains("unknown variant"),
                "node {at} of --cluster runs a version without `suspend`: upgrade every node first"
            );
            if !std::mem::replace(&mut told, true) {
                eprintln!("waiting for node {at} of --cluster: {e}");
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }
    Ok(())
}

/// Commits a suspension, or its end (None), through a node that answers. Sent again while there
/// is no leader (one may have just died): its token makes it the same command.
async fn suspend(
    c: &MeshClient,
    of: &[String],
    level: Option<Level>,
    token: u64,
    take: bool,
) -> Result<()> {
    let asked = Control::Suspend {
        prefixes: of.to_vec(),
        level,
        token,
        take,
    };
    println!("token {token}");
    let mut last = None;
    for _ in 0..30 {
        for node in 0..c.node_count() {
            match c.control(node, &asked).await {
                Ok(ControlResp::Suspended { refused: None }) => return Ok(()),
                Ok(ControlResp::Suspended { refused: Some(why) }) => {
                    anyhow::bail!("refused: {why}")
                }
                Ok(r) => anyhow::bail!("unexpected {r:?}"),
                Err(e) => last = Some(e),
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    let last = last.unwrap_or_else(|| anyhow::anyhow!("no nodes"));
    Err(last.context(format!(
        "whether it took is not known: run it again with --token {token}"
    )))
}

/// Waits until every node says that the prefixes are quiet (the Suspend model, `every`). A node
/// that is down is waited for: it may still have what it took on its way.
pub async fn quiet(c: &MeshClient, of: &[String], token: u64) -> Result<()> {
    let mut said = std::collections::BTreeSet::new();
    let mut nodes = std::collections::BTreeSet::new();
    for at in 0..c.node_count() {
        for prefix in of {
            let asked = Control::Suspension {
                prefix: prefix.clone(),
                token,
            };
            let mut told = false;
            loop {
                match c.control(at, &asked).await {
                    Ok(ControlResp::Suspension {
                        node, quiet: true, ..
                    }) => {
                        said.insert(node);
                        break;
                    }
                    Ok(ControlResp::Suspension { now: Some(now), .. }) if now.token > token => {
                        anyhow::bail!("a later run has suspended or lifted {prefix:?}")
                    }
                    Ok(ControlResp::Suspension { now: Some(now), .. })
                        if now.token == token && now.level.is_none() =>
                    {
                        anyhow::bail!("{prefix:?} is not suspended: its clients may be back")
                    }
                    r if !std::mem::replace(&mut told, true) => {
                        eprintln!("waiting for node {at} of --cluster: {r:?}")
                    }
                    _ => {}
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        }
        // (every node's list: one may not have the newest yet)
        if let ControlResp::Placement { nodes: list, .. } = c
            .control(
                at,
                &Control::Placement {
                    have: None,
                    last: None,
                },
            )
            .await?
        {
            nodes.extend(list.iter().map(|n| n.id));
        }
    }
    let missing: Vec<&u32> = nodes.difference(&said).collect();
    anyhow::ensure!(
        missing.is_empty(),
        "nodes {missing:?} are in the cluster and not in --cluster: it has to name every one"
    );
    println!("quiet on {} nodes", nodes.len());
    Ok(())
}

/// The change `voters` asks for, if any (clap keeps the flags apart).
fn voter_change(
    promote: Option<u64>,
    demote: Option<u64>,
    replace: Option<(u64, u64)>,
) -> Option<crate::proto::VoterChange> {
    use crate::proto::VoterChange;
    (promote.map(VoterChange::Promote))
        .or(demote.map(VoterChange::Demote))
        .or(replace.map(|(dead, with)| VoterChange::Replace { dead, with }))
}

/// `place --nodes`: the list of nodes alone (streams are placed as they are now), or with
/// how many nodes a stream is on.
#[derive(serde::Deserialize)]
#[serde(untagged)]
enum PlaceFile {
    Nodes(Vec<crate::proto::Member>),
    List {
        nodes: Vec<crate::proto::Member>,
        target_copies: u8,
        #[serde(default)]
        copies: std::collections::BTreeMap<String, u8>,
        /// The owned classes (`Rules::owned`): a list naming any is of scheme 2.
        #[serde(default)]
        owned: std::collections::BTreeMap<String, bool>,
        /// The weights of the placement groups to weigh anew (`weighed`): a list whose nodes
        /// name groups is of scheme 3.
        #[serde(default)]
        groups: Vec<crate::proto::Group>,
        /// Streams are spread over the zones of their group (`Rules::zones`): of scheme 5.
        #[serde(default)]
        zones: bool,
        /// The nodes' public keys (`Rules::keys`), all of them: a node whose key is left out is
        /// refused by the others. Not given: the newest list's.
        #[serde(default)]
        keys: Option<std::collections::BTreeMap<String, String>>,
    },
}

/// The placement groups of a list of `nodes`: those they name, each of the weight the operator's
/// file gives it (`given`), else the one it has in the newest list (`had`), else as many as its
/// nodes. So a node that comes or goes changes no group's share of the streams, and moves streams
/// of its own group alone. A group given and named by no node stays, for the nodes to refuse
/// (`placement::check`).
fn weighed(
    nodes: &[crate::proto::Member],
    given: &[crate::proto::Group],
    had: &[crate::proto::Group],
) -> Vec<crate::proto::Group> {
    let mut groups: std::collections::BTreeMap<u32, u32> = Default::default();
    for id in nodes.iter().filter_map(|n| n.group) {
        *groups.entry(id).or_default() += 1;
    }
    for (id, weight) in &mut groups {
        *weight = had
            .iter()
            .find(|g| g.id == *id)
            .map_or(*weight, |g| g.weight);
    }
    groups.extend(given.iter().map(|g| (g.id, g.weight)));
    let group = |(id, weight)| crate::proto::Group { id, weight };
    groups.into_iter().map(group).collect()
}

/// The nodes of the newest list of those the nodes go by (version, nodes).
fn newest_nodes(had: Vec<(u64, Vec<crate::proto::Member>)>) -> Vec<crate::proto::Member> {
    let newest = had.into_iter().max_by_key(|l| l.0);
    newest.map_or(vec![], |l| l.1)
}

/// The nodes of the file that `--groups-of` lays out, and whether over zones: a file of nodes alone
/// keeps the newest list's rules (`place_rules`).
fn laid_out<'a>(
    file: &'a mut PlaceFile,
    lists: &[(u64, crate::proto::Rules)],
) -> (&'a mut Vec<crate::proto::Member>, bool) {
    let newest = lists.iter().max_by_key(|l| l.0);
    match file {
        PlaceFile::Nodes(nodes) => (nodes, newest.is_some_and(|l| l.1.zones)),
        PlaceFile::List { nodes, zones, .. } => (nodes, *zones),
    }
}

/// The layout as the operator is told it, a line a group: what its nodes' file is to say.
fn groups_said(nodes: &[crate::proto::Member], groups: &[crate::proto::Group]) -> Vec<String> {
    let line = |g: &crate::proto::Group| {
        let its = nodes.iter().filter(|n| n.group == Some(g.id));
        let its: Vec<u32> = its.map(|n| n.id).collect();
        format!("group {} weighs {}: nodes {its:?}", g.id, g.weight)
    };
    groups.iter().map(line).collect()
}

/// The list the new one comes after, of those the nodes go by: the newest an operator gave. A node
/// down since an older one skipped it (`Control::Place`'s `before`).
fn list_before(has: Vec<ListBefore>) -> Option<ListBefore> {
    let given = has.into_iter().filter(|l| l.version > 0);
    given.max_by_key(|l| crate::node::rank(l.version, &l.nodes, &l.rules))
}

/// A node's answer `has` (`Control::Placement`) is the list `place` gives: the same version,
/// nodes (in any order) and rules.
fn goes_by(has: &ControlResp, place: &Control) -> bool {
    let sorted = |nodes: &[crate::proto::Member]| {
        let mut nodes = nodes.to_vec();
        nodes.sort_by_key(|n| n.id);
        nodes
    };
    match (has, place) {
        (
            ControlResp::Placement {
                version: v,
                nodes: n,
                rules: r,
                ..
            },
            Control::Place {
                version,
                nodes,
                rules,
                ..
            },
        ) => v == version && r == rules && sorted(n) == sorted(nodes),
        _ => false,
    }
}

/// Asks a node which list it goes by, whole.
const ASK: Control = Control::Placement {
    have: None,
    last: None,
};

/// Why a node does not go by the list it was to be given. `other`: it goes by another as new.
struct NotTaken {
    other: bool,
    why: String,
}

/// Whether node `i` goes by the list `place` gives, as it says itself.
async fn has_list(c: &MeshClient, i: usize, place: &Control) -> Result<(), NotTaken> {
    let not = |why| NotTaken { other: false, why };
    match c.control(i, &ASK).await {
        Ok(has) if goes_by(&has, place) => Ok(()),
        Ok(ControlResp::Placement { version, .. }) => {
            let older = matches!(place, Control::Place { version: v, .. } if version < *v);
            Err(match older {
                true => not(format!("it goes by list {version} still")),
                false => NotTaken {
                    other: true,
                    why: format!("it goes by another list, of version {version}"),
                },
            })
        }
        Ok(r) => Err(not(format!("{r:?}"))),
        Err(e) => Err(not(format!("{e:#}"))),
    }
}

/// Hands node `i` the list: Ok if it then goes by it.
async fn hand(c: &MeshClient, i: usize, place: &Control) -> Result<(), NotTaken> {
    let not = |why| NotTaken { other: false, why };
    match c.control(i, place).await {
        Ok(ControlResp::Placed { adopted: true }) => Ok(()),
        Ok(ControlResp::Placed { adopted: false }) => has_list(c, i, place).await,
        Ok(r) => Err(not(format!("{r:?}"))),
        Err(e) => Err(not(format!("{e:#}"))),
    }
}

/// Asks node `i` until it goes by the list, or by another as new.
async fn learn(c: &MeshClient, i: usize, place: &Control) -> Result<(), NotTaken> {
    loop {
        match has_list(c, i, place).await {
            Err(not) if !not.other => tokio::time::sleep(Duration::from_millis(200)).await,
            has => return has,
        }
    }
}

/// What `place` ends with, of what each node did (`took`): Err if none goes by the list, or if one
/// goes by another as new, as the operator whose list lost must be told.
fn given(took: &[Result<(), NotTaken>]) -> Result<()> {
    let other = (took.iter())
        .filter(|t| matches!(t, Err(not) if not.other))
        .count();
    anyhow::ensure!(took.iter().any(Result::is_ok), "no node took the list");
    anyhow::ensure!(
        other == 0,
        "{other} nodes go by another list as new as this one: the cluster ends on one \
         of the two. Look at what the nodes go by, and give the list again if it is not this"
    );
    Ok(())
}

/// How long `place` waits, once the log has the list, for the nodes it handed none to go by it.
const LEARN: Duration = Duration::from_secs(15);

/// Gives the list to a cluster whose nodes commit lists to the control plane's log (`said`: which
/// answered at all). It is handed to all of them at once: the log takes it once, and each says
/// whether it is the one it took. One whose log is not the cluster's yet (a node just added)
/// cannot commit: it learns the list from its peers and the log, and is asked until it has.
async fn give_logged(
    cluster: &std::path::Path,
    c: &MeshClient,
    place: &Control,
    said: &[Option<(u64, bool)>],
) -> Result<Vec<Result<(), NotTaken>>> {
    // (a node waits out an election before it answers: `node::GIVE`)
    let mut slow = std::sync::Arc::into_inner(client_from(cluster)?).context("a new client")?;
    slow.rpc_timeout = crate::node::GIVE + 2 * crate::consensus::PATIENCE;
    let slow = &slow;
    let first = (0..said.len()).map(|i| async move {
        match said[i].is_some() {
            true => tokio::select! {
                took = hand(slow, i, place) => took,
                has = learn(c, i, place) => has,
            },
            // (one that did not answer is asked once more, and handed nothing)
            false => has_list(c, i, place).await,
        }
    });
    let mut took = futures::future::join_all(first).await;
    if took.iter().any(Result::is_ok) {
        let late = took
            .iter_mut()
            .zip(said)
            .enumerate()
            .map(|(i, (took, said))| async move {
                let waits = matches!(took, Err(not) if !not.other) && said.is_some();
                if waits && let Ok(has) = tokio::time::timeout(LEARN, learn(c, i, place)).await {
                    *took = has;
                }
            });
        futures::future::join_all(late).await;
    }
    Ok(took)
}

/// The nodes that stand in the way of a new list: those that did not answer, go by a
/// list older than the newest, or have not settled under it. With more than one, a takeover of
/// an owned stream while two lists' moves overlap can number over acknowledged events
/// (crates/models/src/owned.rs, OwnedLists `gate`: all but one, as the controller replaces one).
/// The newest may be the one the control plane's log gave last (`logged`), which a node goes by
/// only at its next confirmation, and has not settled under before (ListLog rule `gate`).
fn unsettled(said: &[Option<(u64, bool)>], logged: &[Option<u64>]) -> Vec<usize> {
    let gone_by = said.iter().flatten().map(|s| s.0);
    let newest = gone_by.chain(logged.iter().flatten().copied()).max();
    (0..said.len())
        .filter(|&i| said[i].is_none_or(|(v, settled)| Some(v) < newest || !settled))
        .collect()
}

/// Which nodes say that they settled under the list the cluster ends on: of two lists of one version
/// the one that ranks above (`rank`), whatever a node on the other says. A config's (version 0) is
/// each node's own.
fn by_the_list(ranks: &[Option<(u64, u64)>], said: &mut [Option<(u64, bool)>]) {
    let newest = ranks.iter().flatten().max();
    for (rank, said) in ranks.iter().zip(said) {
        if let (Some(rank), Some((version, settled))) = (rank, said) {
            *settled &= *version == 0 || Some(rank) == newest;
        }
    }
}

/// Whether the nodes that answered (`said`) commit lists to the control plane's log (`logged`, by
/// node): Err if some do and some do not, since those would take a list that the log refused
/// (ListLog rule `one_mode`).
fn through_log(said: &[Option<(u64, bool)>], logged: &[Option<u64>]) -> Result<bool> {
    let up = (0..said.len()).filter(|&i| said[i].is_some());
    let (on, off): (Vec<usize>, Vec<usize>) = up.partition(|&i| logged[i].is_some());
    anyhow::ensure!(
        on.is_empty() || off.is_empty(),
        "nodes {on:?} give lists through the control plane's log (place_through_log) and nodes \
         {off:?} do not: no list is given until all do, or none does. Set it, or take it out, in \
         every node's config and restart them one by one"
    );
    Ok(!on.is_empty())
}

/// The version the next list is made from: the newest a node goes by, or that the control plane's log
/// gave (`logged`), if none goes by that one yet or can: asked for again at its version, any other
/// list is refused.
fn newest(lists: &[(u64, crate::proto::Rules)], logged: &[Option<u64>]) -> u64 {
    let gone_by = lists.iter().map(|l| l.0);
    let given = logged.iter().flatten().copied();
    gone_by.chain(given).max().unwrap_or(0)
}

/// The nodes a new list takes out: those of the newest list the nodes go by that are not on
/// `next`. A node on its config's list knows no address for itself, so another's is taken.
fn taken_out(lists: &[(u64, Vec<Member>)], next: &[Member]) -> Vec<Member> {
    let newest = lists.iter().map(|l| l.0).max();
    let mut out: Vec<Member> = vec![];
    for n in (lists.iter().filter(|l| Some(l.0) == newest)).flat_map(|l| &l.1) {
        match out.iter_mut().find(|o| o.id == n.id) {
            Some(o) if o.addr.is_empty() => o.addr = n.addr.clone(),
            Some(_) => {}
            None if next.iter().any(|k| k.id == n.id) => {}
            None => out.push(n.clone()),
        }
    }
    out.sort_by_key(|n| n.id);
    out
}

/// Of the nodes a list takes out (each with whether it answers), those that do not answer while
/// others go too. A batch acknowledged on two of them is then on the other alone, and if that one
/// stops before it handed the batch off, no node waits for it: a reader is told it is caught up
/// without the batch (crates/models/src/lists.rs, ListChange `one_out`). One taken out alone
/// loses nothing: the nodes that stay hold what it acknowledged with them.
fn silent_out(out: &[(u32, bool)]) -> Vec<u32> {
    let silent = out.iter().filter(|(_, answers)| out.len() > 1 && !answers);
    silent.map(|(id, _)| *id).collect()
}

/// "node 4 does not answer", "nodes 3, 4 do not answer".
fn no_answer(ids: &[u32]) -> String {
    let all: Vec<String> = ids.iter().map(u32::to_string).collect();
    match ids.len() {
        1 => format!("node {} does not answer", all[0]),
        _ => format!("nodes {} do not answer", all.join(", ")),
    }
}

/// The list to give, from the operator's file and the lists the nodes go by (version, rules).
/// A file that does not say how many nodes a stream is on keeps what the newest list says;
/// if that is the nodes' configs (no list was given yet) and they differ, the nodes place
/// streams differently today and the operator must say which is meant.
fn place_rules(
    file: PlaceFile,
    lists: &[(u64, crate::proto::Rules)],
) -> Result<(Vec<crate::proto::Member>, crate::proto::Rules)> {
    // (a node whose key the operator took out answers too, with a list of any version)
    let mut all = lists.iter().map(|l| &l.1.keys);
    let differ = all.next().is_some_and(|first| all.any(|k| k != first));
    let named = matches!(&file, PlaceFile::List { keys: Some(_), .. });
    anyhow::ensure!(
        named || !differ,
        "the nodes go by lists with other keys: say whose key is whose, {{\"nodes\": [...], \
         \"target_copies\": N, \"keys\": {{\"0\": \"...\"}}}}"
    );
    let newest = lists.iter().map(|l| l.0).max();
    let mut rules = lists.iter().filter(|l| Some(l.0) == newest).map(|l| &l.1);
    let (nodes, mut by) = match file {
        PlaceFile::List {
            nodes,
            target_copies,
            copies,
            owned,
            groups,
            zones,
            keys,
        } => {
            let twice =
                |g: &crate::proto::Group| groups.iter().filter(|o| o.id == g.id).count() > 1;
            if let Some(g) = groups.iter().find(|g| twice(g)) {
                anyhow::bail!("group {} is weighed twice", g.id);
            }
            let first = rules.next();
            let had = first.map_or(&[][..], |r| &r.groups);
            let groups = weighed(&nodes, &groups, had);
            let by = crate::proto::Rules {
                scheme: 0, // (below)
                target_copies,
                copies,
                owned,
                groups,
                zones,
                keys: keys.unwrap_or_else(|| first.map_or(Default::default(), |r| r.keys.clone())),
            };
            (nodes, by)
        }
        PlaceFile::Nodes(nodes) => {
            let first = rules.next().context("no node answered")?;
            anyhow::ensure!(
                rules.all(|r| r == first),
                "the nodes' configs differ on how many nodes a stream is on (`target_copies`, \
                 `copies`): give {{\"nodes\": [...], \"target_copies\": N, \"copies\": {{...}}}}"
            );
            // (a file of no group, of a cluster on groups: they stay, and the list is refused)
            let mut by = first.clone();
            if nodes.iter().any(|n| n.group.is_some()) {
                by.groups = weighed(&nodes, &[], &first.groups);
            }
            (nodes, by)
        }
    };
    by.scheme = by.scheme_of();
    Ok((nodes, by))
}

/// The nodes of a list that it has no key of, though it or the newest one has keys: each is
/// refused, and asked nothing, by every node with `require_node_keys`.
fn unkeyed(
    nodes: &[crate::proto::Member],
    rules: &crate::proto::Rules,
    lists: &[(u64, crate::proto::Rules)],
) -> Vec<u32> {
    let newest = lists.iter().max_by_key(|l| l.0);
    let keyed = !rules.keys.is_empty() || newest.is_some_and(|l| !l.1.keys.is_empty());
    let ids = nodes.iter().map(|n| n.id);
    ids.filter(|id| keyed && !rules.keys.contains_key(&id.to_string()))
        .collect()
}

/// `cluster.json`: what clients need to reach the nodes.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct ClusterFile {
    pub token: String,
    pub nodes: Vec<String>,
    /// CA certificates (PEM) the nodes' certificates are checked against, for `tls://` nodes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca: Option<PathBuf>,
}

/// The archive a restore reads: the one a node's config names, with its destinations, or
/// the one at `from`, with the store's options as `name=value`.
/// The deleted tenants' ids a restore from a store given by url (`--from`) takes beside what
/// that store holds: the config's archive's, in its default destination. Not known, a
/// restore refuses: the store given by url does not hold them.
pub async fn also_deleted<T: Tenancy>(
    source: &mut crate::archive::Archive,
    own: Option<&crate::archive::ObjectStoreConfig>,
    from: Option<&str>,
) -> anyhow::Result<()> {
    match (from, own) {
        (Some(_), Some(own)) => {
            let own = crate::archive::Archive::open(own)?;
            source.also_deleted = T::deleted_in(&own).await.context(
                "the deleted tenants' ids in the config's archive (its default destination's \
                 _/control) do not read: a restore --from another store does not guess them",
            )?;
        }
        (Some(_), None) => println!(
            "the config names no object_store: the deleted tenants' ids are only what the store \
             given by --from holds"
        ),
        (None, _) => {}
    }
    Ok(())
}

pub fn archive_of(
    cfg: Option<&crate::archive::ObjectStoreConfig>,
    from: Option<&str>,
    options: &[String],
) -> Result<crate::archive::Archive> {
    let Some(url) = from else {
        let cfg = cfg.context(
            "no archive: the node's config names no object_store, and there is no --from",
        )?;
        return crate::archive::Archive::open(cfg);
    };
    let options = options.iter().map(|o| {
        let (name, value) = o.split_once('=').context("an option is name=value")?;
        Ok((name.to_string(), value.to_string()))
    });
    let options: std::collections::BTreeMap<_, _> = options.collect::<Result<_>>()?;
    let cfg = serde_json::from_value(serde_json::json!({ "url": url, "options": options }))?;
    crate::archive::Archive::open(&cfg)
}

pub fn read_json<T: serde::de::DeserializeOwned>(path: &std::path::Path) -> Result<T> {
    Ok(serde_json::from_slice(&std::fs::read(path)?)?)
}

pub fn load_node_config(path: &std::path::Path, member_from_hostname: bool) -> Result<NodeConfig> {
    let bytes = std::fs::read(path).context("read config")?;
    let mut cfg = NodeConfig::parse(&bytes).context("read config")?;
    if member_from_hostname {
        let host = std::env::var("HOSTNAME").context("HOSTNAME")?;
        cfg = cfg.for_member(crate::node::ordinal(&host)?)?;
    }
    Ok(cfg)
}

/// The clients of several clusters, for what copies from one to another: each is given the time a
/// large answer takes, and the CA of each is trusted beside the others'.
pub fn clients_from(paths: &[&std::path::Path]) -> Result<Vec<std::sync::Arc<MeshClient>>> {
    let (mut all, mut cas) = (vec![], vec![]);
    for path in paths {
        let mut c = client_from(path)?;
        let own = std::sync::Arc::get_mut(&mut c).expect("not shared");
        own.rpc_timeout = std::time::Duration::from_secs(30);
        all.push(c);
        cas.extend(read_json::<ClusterFile>(path)?.ca);
    }
    if !cas.is_empty() {
        let cas: Vec<&std::path::Path> = cas.iter().map(|c| c.as_ref()).collect();
        crate::transport::trust_all(&cas)?;
    }
    Ok(all)
}

pub fn client_from(path: &std::path::Path) -> Result<std::sync::Arc<MeshClient>> {
    let c: ClusterFile = read_json(path)?;
    if let Some(ca) = &c.ca {
        crate::transport::trust(ca)?;
    }
    let addrs = c
        .nodes
        .iter()
        .map(|s| s.parse())
        .collect::<Result<Vec<Addr>>>()?;
    MeshClient::new(addrs, c.token)
}

/// The runtime `serve` asked for: one thread unless worker threads were asked for.
fn flavor(runtime: Option<Runtime>, threads: Option<usize>) -> Result<Runtime> {
    Ok(match (runtime, threads) {
        (Some(Runtime::CurrentThread), Some(_)) => {
            anyhow::bail!("--threads does not apply to --runtime current-thread")
        }
        (Some(r), _) => r,
        (None, Some(_)) => Runtime::MultiThread,
        (None, None) => Runtime::CurrentThread,
    })
}

fn builder(runtime: Runtime, threads: Option<usize>) -> tokio::runtime::Builder {
    match runtime {
        Runtime::CurrentThread => tokio::runtime::Builder::new_current_thread(),
        Runtime::MultiThread => {
            let mut b = tokio::runtime::Builder::new_multi_thread();
            if let Some(t) = threads {
                b.worker_threads(t);
            }
            b
        }
    }
}

/// A node on turmoil's simulated network and disk (the `sim` feature: the deterministic
/// simulation's build, crates/cluster/tests/sim_owned.rs) never runs: an `--all-features` build
/// starts nothing. (Not a `compile_error!`: cargo builds a package's binaries for its
/// integration tests, the simulation's included.)
fn not_simulated() -> Result<()> {
    anyhow::ensure!(
        !cfg!(feature = "sim"),
        "leader0-node built with `sim`: not a node"
    );
    Ok(())
}

/// mimalloc's `mi_option_purge_delay` (`mimalloc.h`, v3: the 16th of `mi_option_e`).
#[cfg(feature = "mimalloc")]
const MI_OPTION_PURGE_DELAY: libmimalloc_sys::mi_option_t = 15;

/// How long the allocator keeps the pages it frees before it gives them back to the system.
/// Its default (1 s) let a node without a memory cgroup keep them, and its peak with them
/// (CI's @memory scenarios over their bounds). None at all (an earlier change's 0) has every batch
/// fault and zero its pages again: the kernel's `clear_page_erms` took 22% of a node's CPU
/// against 6% with the default, and a node-bound bench/compare under write caching acked 9%
/// fewer records/s. At 250 ms it gets 5% of that back (50 and 100 ms nothing measurable), and
/// the @memory scenarios without a cgroup peak 0-18 MiB above 0's, within every bound
/// (`model_allocator`).
/// Limitation: one constant for every node; a delay that follows the cgroup's limit if a
/// workload's peak or its page faults say so.
#[cfg(feature = "mimalloc")]
const PURGE_DELAY_MS: std::ffi::c_long = 250;

#[cfg(feature = "mimalloc")]
#[allow(unsafe_code)]
fn set_purge_delay() {
    // SAFETY: sets an option of the allocator in use, which it reads at each purge.
    unsafe { libmimalloc_sys::mi_option_set(MI_OPTION_PURGE_DELAY, PURGE_DELAY_MS) };
}

/// Core's binary (`leader0-node`): the cluster's commands, for a node of no tenant.
pub fn core(bin: &'static str) -> Result<()> {
    core_as::<leader0_node::addon::NoAddon>(bin)
}

/// `core` of a build whose node has addon `X` (the binary of a build with one).
pub fn core_as<X: leader0_node::addon::Addon>(bin: &'static str) -> Result<()> {
    main::<NoTenants<X>, NoCommands>(bin, async |x| match x {})
}

/// The binary `bin` (its `--version` says so) of an edition `T` with its own commands `X`, which
/// `edition` runs.
pub fn main<T: Tenancy, X: Subcommand>(
    bin: &'static str,
    edition: impl AsyncFnOnce(X) -> Result<()>,
) -> Result<()> {
    // (first: a page the allocator touches before it is huge for good)
    no_huge_pages();
    #[cfg(feature = "mimalloc")]
    set_purge_delay();
    not_simulated()?;
    let cli = Cli::<X>::from_arg_matches(&Cli::<X>::command().name(bin).get_matches())
        .unwrap_or_else(|e| e.exit());
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    // (a panic on a core thread ends the process; a request's fails the request)
    leader0_node::panics::abort_on_core_panic();
    let (threads, runtime) = match &cli.cmd {
        Of::Core(Cmd::Serve {
            threads, runtime, ..
        }) => (*threads, flavor(*runtime, *threads)?),
        _ => (Some(2), Runtime::MultiThread),
    };
    // (before the runtime starts a thread: each takes SIGTERM's mask)
    let stop = matches!(cli.cmd, Of::Core(Cmd::Serve { .. })).then(leader0_node::sigterm::watch);
    let rt = builder(runtime, threads).enable_all().build()?;
    match cli.cmd {
        Of::Core(cmd) => rt.block_on(run::<T>(cmd, stop)),
        Of::Edition(x) => rt.block_on(edition(x)),
    }
}

/// No transparent huge pages for this process, whatever the host's setting: on a host set to
/// `always` each 2 MiB the allocator touched is backed by a whole page, and the node's resident
/// memory grows by what it never used (`features/memory.feature`: 30-40 MiB at 20,000 streams).
/// Databases ask the same (Redis, MongoDB). A kernel without the call keeps its setting.
#[allow(unsafe_code)]
fn no_huge_pages() {
    // SAFETY: a prctl of this process's own flag, with no pointer argument.
    let r = unsafe { libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0) };
    if r != 0 {
        tracing::warn!(
            "transparent huge pages left on: {}",
            std::io::Error::last_os_error()
        );
    }
}

async fn run<T: Tenancy>(cmd: Cmd, stop: Option<leader0_node::sigterm::Stop>) -> Result<()> {
    match cmd {
        Cmd::Serve {
            config,
            member_from_hostname,
            ..
        } => {
            let cfg = load_node_config(&config, member_from_hostname)?;
            // SIGTERM: at once until the node serves, then a drain (leader0-node's `sigterm`)
            let (stop, deadline) = (stop.expect("watched"), cfg.drain_timeout_ms);
            let stop = move |fatal| {
                let ms = std::time::Duration::from_millis(deadline);
                let drain = stop.serving(ms, fatal);
                async move {
                    let _ = drain.await;
                }
            };
            if NodeOf::<T>::run(cfg, stop).await? {
                tracing::info!("drained: exiting");
                std::process::exit(0)
            }
            std::process::exit(70) // a storage fault: restart and recover
        }
        Cmd::Init {
            nodes,
            dir,
            base_port,
            segment_mb,
            retention_mb,
            rpc_timeout_ms,
        } => {
            crate::node::edition_command(nodes, false, cfg!(feature = "enterprise"))?;
            let most = crate::proto::MAX_NODES;
            anyhow::ensure!(
                nodes as usize <= most,
                "{nodes} nodes: a cluster has at most {most}"
            );
            anyhow::ensure!(
                base_port as u32 + nodes <= 1 << 16,
                "{nodes} nodes from port {base_port} on: the last port is 65535"
            );
            leader0_node::node::private_dir(&dir)?;
            let token = crate::proto::hex_encode(&rand::random::<[u8; 16]>());
            let addrs: Vec<String> = (0..nodes)
                .map(|i| format!("tcp://127.0.0.1:{}", base_port + i as u16))
                .collect();
            for i in 0..nodes {
                let port = base_port + i as u16;
                let sock = format!("127.0.0.1:{port}").parse()?;
                let mut cfg = NodeConfig::single(
                    i,
                    &format!("domain-{i}"),
                    std::path::absolute(dir.join(format!("n{i}")))?,
                    token.clone(),
                );
                cfg.listen_tcp = Some(sock);
                cfg.target_copies = leader0_node::node::copies_of(nodes as usize);
                cfg.peers = (0..nodes)
                    .filter(|&j| j != i)
                    .map(|j| PeerConfig {
                        id: j,
                        domain: format!("domain-{j}"),
                        addr: addrs[j as usize].clone(),
                        group: None,
                    })
                    .collect();
                cfg.rpc_timeout_ms = rpc_timeout_ms;
                cfg.segment_size = segment_mb << 20;
                cfg.retention_bytes = retention_mb.map(|m| m << 20);
                leader0_node::node::private_file(
                    &dir.join(format!("node-{i}.json")),
                    &serde_json::to_vec_pretty(&cfg.as_written())?,
                )?;
            }
            let cluster = ClusterFile {
                token,
                nodes: addrs,
                ca: None,
            };
            leader0_node::node::private_file(
                &dir.join("cluster.json"),
                &serde_json::to_vec_pretty(&cluster)?,
            )?;
            println!(
                "wrote {} node configs and cluster.json to {}",
                nodes,
                dir.display()
            );
            Ok(())
        }
        Cmd::Status { cluster, node } => {
            let c = client_from(&cluster)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&c.control(node, &Control::Status).await?)?
            );
            Ok(())
        }
        Cmd::Suspend {
            cluster,
            prefix,
            reads,
            take,
            token,
        } => {
            let level = if reads { Level::Reads } else { Level::Writes };
            let token = token.unwrap_or_else(leader0_node::store::now_ms);
            let c = client_from(&cluster)?;
            known(&c, &prefix[0], token).await?;
            suspend(&c, &prefix, Some(level), token, take).await?;
            quiet(&c, &prefix, token).await
        }
        Cmd::Resume {
            cluster,
            prefix,
            token,
        } => {
            let token = token.unwrap_or_else(leader0_node::store::now_ms);
            let c = client_from(&cluster)?;
            suspend(&c, &prefix, None, token, false).await
        }
        Cmd::Copy {
            from,
            cluster,
            prefix,
            token,
        } => {
            let [from, to] = &clients_from(&[&from, &cluster])?[..] else {
                unreachable!("two paths, two clients")
            };
            for p in prefix {
                let c = crate::import::copy(from, to, &p, token).await?;
                println!(
                    "{p}: {} streams, {} batches of {} bytes and {} positions copied",
                    c.streams, c.batches, c.bytes, c.positions
                );
                if c.refused > 0 {
                    println!(
                        "{p}: {} of them no node took: retention took their place there",
                        c.refused
                    );
                }
            }
            Ok(())
        }
        Cmd::Voters {
            cluster,
            node,
            promote,
            demote,
            replace,
            with,
        } => {
            let change = voter_change(promote, demote, replace.zip(with));
            let c = client_from(&cluster)?;
            let asked = Control::Voters { change };
            println!(
                "{}",
                serde_json::to_string(&c.control(node, &asked).await?)?
            );
            Ok(())
        }
        Cmd::Streams { cluster, prefix } => {
            for name in client_from(&cluster)?.streams(&prefix, 0).await? {
                println!("{name}");
            }
            Ok(())
        }
        Cmd::Backup {
            config,
            member_from_hostname,
            to,
            partial,
        } => {
            let cfg = load_node_config(&config, member_from_hostname)?;
            leader0_node::backup::holds_a_log(&cfg.data_dir)?;
            let enterprise = cfg!(feature = "enterprise");
            let node = crate::node::LocalNode::<T::Addon>::open_with_as(
                cfg,
                Default::default(),
                enterprise,
            )
            .await?;
            if let Some(why) = crate::node::short_export(&node)?.filter(|_| !partial) {
                anyhow::bail!("refused: {why} (or --partial)");
            }
            let d = leader0_node::backup::backup(&node, &to).await?;
            println!(
                "backed up node {} to {}: {} logs, {} batches in {} chunks, {} bytes",
                node.cfg.id,
                to.display(),
                d.logs,
                d.batches,
                d.chunks,
                d.bytes
            );
            Ok(())
        }
        Cmd::Restore {
            config,
            member_from_hostname,
            from,
            option,
            tenant,
            lossy,
        } => {
            crate::node::edition_command(1, tenant.is_some(), cfg!(feature = "enterprise"))?;
            let cfg = load_node_config(&config, member_from_hostname)?;
            let mut source = archive_of(cfg.object_store.as_ref(), from.as_deref(), &option)?;
            also_deleted::<T>(&mut source, cfg.object_store.as_ref(), from.as_deref()).await?;
            let began = crate::clock::now();
            let node = NodeOf::<T>::open(cfg).await?;
            let did = source.restore(&node, tenant.as_deref(), lossy).await?;
            for what in &did.unread {
                println!("not read: {what}");
            }
            for what in &did.conflicts {
                println!("refused, other bytes under its identity: {what}");
            }
            let (batches, _, bytes) = node.local.store.totals();
            println!(
                "restored node {} in {:.1} s: {} logs from {} chunks, {} batches and {} bytes \
                 held, {} logs begin past their first batch, {} chunks below where their log \
                 begins, {} objects not read, {} refused for other bytes under their identity",
                node.local.cfg.id,
                crate::clock::elapsed(began).as_secs_f64(),
                did.logs,
                did.chunks,
                batches,
                bytes,
                did.starts,
                did.below,
                did.unread.len(),
                did.conflicts.len()
            );
            Ok(())
        }
        Cmd::Owner {
            stream,
            cluster,
            json,
        } => {
            let c = client_from(&cluster)?;
            let mut nodes = vec![];
            for i in 0..c.node_count() {
                nodes.push(
                    owner_copy(&c, i, &stream)
                        .await
                        .map_err(|e| format!("{e:#}")),
                );
            }
            match json {
                true => println!("{}", owner_json(&stream, &nodes)),
                false => print!("{}", owner_text(&stream, &nodes)),
            }
            anyhow::ensure!(
                nodes.iter().any(Result::is_ok),
                "no node of {stream:?} answered"
            );
            Ok(())
        }
        Cmd::NodeKey => {
            let node_key = crate::node_key::NodeKey::generate()?;
            let public = crate::node_key::NodeKey::parse(&node_key)?.public();
            println!(
                "{}",
                serde_json::json!({ "node_key": node_key, "public": public })
            );
            Ok(())
        }
        Cmd::Stored { cluster, prefix } => {
            let said = client_from(&cluster)?.stored(&prefix).await;
            for (node, s) in said.iter().enumerate() {
                if let Some((streams, bytes)) = s {
                    println!("node {node}: {streams} streams, {bytes} bytes");
                }
            }
            anyhow::ensure!(said.iter().all(Option::is_some), "a node did not answer");
            Ok(())
        }
        Cmd::Place {
            cluster,
            nodes,
            groups_of,
            force,
        } => {
            let c = client_from(&cluster)?;
            let mut file: PlaceFile = read_json(&nodes)?;
            // one above the newest list any node goes by, placing streams as that list does
            // unless the file says how
            let (mut lists, mut on, mut said, mut has) = (vec![], vec![], vec![], vec![]);
            let mut ranks = vec![None; c.node_count()];
            let mut logged = vec![None; c.node_count()];
            for (i, logged) in logged.iter_mut().enumerate() {
                let answer = c.control(i, &ASK).await;
                said.push(match answer {
                    Ok(ControlResp::Placement {
                        version,
                        nodes,
                        rules,
                        settled,
                        logged: says,
                        ..
                    }) => {
                        ranks[i] = Some(crate::node::rank(version, &nodes, &rules));
                        *logged = says;
                        lists.push((version, rules.clone()));
                        on.push((version, nodes.clone()));
                        has.push(ListBefore {
                            version,
                            nodes,
                            rules,
                        });
                        Some((version, settled))
                    }
                    _ => None,
                });
            }
            by_the_list(&ranks, &mut said);
            let stand = unsettled(&said, &logged);
            if stand.len() > 1 && !force {
                anyhow::bail!(
                    "nodes {stand:?} have not settled under the list the cluster goes by: a new \
                     list now can lose acknowledged events of owned streams (a takeover while \
                     two lists' moves overlap can number over them). Wait until they settle, or \
                     give --force to accept that loss"
                );
            }
            if stand.len() > 1 {
                println!(
                    "nodes {stand:?} have not settled: given anyway (--force), and a takeover \
                     of an owned stream may lose acknowledged events"
                );
            }
            let through_log = through_log(&said, &logged)?;
            if let Some(of) = groups_of {
                let (nodes, zones) = laid_out(&mut file, &lists);
                crate::placement::lay_out(nodes, of as usize, &newest_nodes(on.clone()), zones)
                    .map_err(anyhow::Error::msg)?;
            }
            let (nodes, rules) = place_rules(file, &lists)?;
            crate::placement::check(&nodes, &rules).map_err(anyhow::Error::msg)?;
            for g in groups_said(&nodes, &rules.groups) {
                println!("{g}");
            }
            for few in crate::placement::few_zones(&nodes, &rules) {
                println!("{few}");
            }
            let bare = unkeyed(&nodes, &rules, &lists);
            if !bare.is_empty() {
                let why = format!(
                    "the list has no key of nodes {bare:?}: nodes with `require_node_keys` refuse \
                     them, and do not settle while they are in it"
                );
                // (`"keys": {}` takes the keys out of use: `require_node_keys` goes first)
                anyhow::ensure!(
                    force || rules.keys.is_empty(),
                    "{why}. To add one, give its key (`keys`); to revoke one, take it out of the \
                     nodes too; or give --force"
                );
                println!("{why}");
            }
            // (asked at the list's address: `--cluster` may not name it)
            let peers = client_from(&cluster)?;
            let mut out = vec![];
            for n in taken_out(&on, &nodes) {
                let answers = match n.addr.parse() {
                    Ok(addr) => {
                        let at = peers.node_at(addr);
                        peers.control(at, &ASK).await.is_ok()
                    }
                    Err(_) => false,
                };
                out.push((n.id, answers));
            }
            let silent = silent_out(&out);
            if !silent.is_empty() {
                let who = no_answer(&silent);
                let ids: Vec<u32> = out.iter().map(|o| o.0).collect();
                anyhow::ensure!(
                    force,
                    "the list takes out nodes {ids:?}, and {who}: a new list now can lose \
                     acknowledged events (those another node it takes out has the only copy left \
                     of, if that node stops before it handed them off: readers are told they are \
                     caught up without them). Take out one node at a time, those that do not \
                     answer first, and wait until the cluster has settled after each; or give \
                     --force to accept that loss"
                );
                println!(
                    "{who}, and the list takes out nodes {ids:?}: given anyway (--force), and \
                     the cluster may lose acknowledged events if another of them stops before \
                     it has settled"
                );
            }
            let version = newest(&lists, &logged);
            let place = Control::Place {
                version: version + 1,
                nodes,
                rules,
                before: list_before(has).map(Box::new),
            };
            // a node that did not take the list goes by it already (a peer was quicker), or
            // by another as new: of two lists given one version the cluster ends on one, and
            // the operator whose list lost must be told
            let took = match through_log {
                true => give_logged(&cluster, &c, &place, &said).await?,
                false => {
                    let mut took = vec![];
                    for i in 0..c.node_count() {
                        took.push(hand(&c, i, &place).await);
                    }
                    took
                }
            };
            for (i, took) in took.iter().enumerate() {
                if let Err(not) = took {
                    println!("node {i} did not take the list: {}", not.why);
                }
            }
            let told = took.iter().filter(|t| t.is_ok()).count();
            println!(
                "list {} is with {told} of {} nodes; the others take it from them",
                version + 1,
                c.node_count()
            );
            given(&took)
        }
        Cmd::Repair { cluster, node } => {
            let c = client_from(&cluster)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&c.control(node, &Control::Repair).await?)?
            );
            Ok(())
        }
        Cmd::Scrub { cluster, node } => {
            let c = client_from(&cluster)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&c.control(node, &Control::Scrub).await?)?
            );
            Ok(())
        }
        Cmd::Read {
            cluster,
            stream,
            node,
            limit,
        } => {
            let c = client_from(&cluster)?;
            let r = c
                .control(
                    node,
                    &Control::Read {
                        stream,
                        from_time_us: 0,
                        limit,
                    },
                )
                .await?;
            println!("{}", serde_json::to_string_pretty(&r)?);
            Ok(())
        }
        Cmd::Demo {
            cluster,
            count,
            copies,
            stream,
            writer,
            node,
        } => {
            let c = client_from(&cluster)?;
            let copies = copies.unwrap_or(c.node_count().min(2) as u8);
            let epoch = crate::clock::since_epoch().as_secs();
            let mut w = Writer::new(c, &stream, &writer, epoch, node, copies);
            for i in 0..count {
                let payload = format!("event {i}");
                // Event time runs backwards to show that read order is event
                // time, not writer sequence.
                let r = w
                    .append(&[(demo_time(i, count), payload.as_bytes())])
                    .await?;
                println!(
                    "seq {} -> node {} copies {} nodes {:?}",
                    w.next_seq - 1,
                    r.node,
                    r.ack.copies,
                    r.ack.nodes
                );
            }
            Ok(())
        }
    }
}

/// A node's copy of an owned stream (`Control::Owned`), and its delete floor (`Control::Floor`).
#[derive(Debug, PartialEq)]
struct OwnerCopy {
    fence: u64,
    /// (owner epoch, first sequence number) a run.
    runs: Vec<(u64, u64)>,
    held: u64,
    deleted_below: u64,
}

impl OwnerCopy {
    /// Deleted: the delete's floor is above every owner the node promised (`owned::Copy`,
    /// rule `delete_refuses`); an owner that took the name over since is at or above it.
    fn deleted(&self) -> bool {
        self.deleted_below > self.fence
    }
}

async fn owner_copy(c: &MeshClient, node: usize, stream: &str) -> Result<OwnerCopy> {
    let stream = stream.to_string();
    let owned = Control::Owned {
        stream: stream.clone(),
    };
    let ControlResp::Copy {
        fence, log, held, ..
    } = c.control(node, &owned).await?
    else {
        anyhow::bail!("not a copy of an owned stream");
    };
    let floor = Control::Floor { stream };
    let ControlResp::Deleted { epoch } = c.control(node, &floor).await? else {
        anyhow::bail!("no delete floor");
    };
    Ok(OwnerCopy {
        fence,
        runs: log,
        held,
        deleted_below: epoch,
    })
}

/// `owner --json`: `{"stream", "nodes": [{"node", "fence", "runs": [{"epoch", "first_seq"}],
/// "held", "deleted_below", "deleted"} | {"node", "error"}]}`.
fn owner_json(stream: &str, nodes: &[Result<OwnerCopy, String>]) -> serde_json::Value {
    let node = |(i, n): (usize, &Result<OwnerCopy, String>)| match n {
        Ok(c) => serde_json::json!({
            "node": i,
            "fence": c.fence,
            "runs": c.runs.iter().map(|&(epoch, first_seq)| {
                serde_json::json!({ "epoch": epoch, "first_seq": first_seq })
            }).collect::<Vec<_>>(),
            "held": c.held,
            "deleted_below": c.deleted_below,
            "deleted": c.deleted(),
        }),
        Err(e) => serde_json::json!({ "node": i, "error": e }),
    };
    serde_json::json!({ "stream": stream, "nodes": nodes.iter().enumerate().map(node).collect::<Vec<_>>() })
}

/// `owner`: the stream, then a line a node.
fn owner_text(stream: &str, nodes: &[Result<OwnerCopy, String>]) -> String {
    let mut out = format!("stream {stream}\n");
    for (i, n) in nodes.iter().enumerate() {
        let line = match n {
            Err(e) => format!("no answer: {e}"),
            Ok(c) => {
                let runs = match c.runs.is_empty() {
                    true => "none".to_string(),
                    false => (c.runs.iter())
                        .map(|(e, s)| format!("epoch {e} from seq {s}"))
                        .collect::<Vec<_>>()
                        .join(", "),
                };
                let copy = format!("fence {}, {} events, runs: {runs}", c.fence, c.held);
                match c.deleted() {
                    true => format!("deleted below epoch {} ({copy})", c.deleted_below),
                    false => copy,
                }
            }
        };
        out.push_str(&format!("node {i}: {line}\n"));
    }
    out
}

/// The event time of demo event `i` of `count`: running backwards, a second apart.
fn demo_time(i: u64, count: u64) -> u64 {
    (count - i) * 1000
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    /// Why: `init` writes only configs that nodes start on. More nodes than a cluster has, or a
    /// port past the last, is said before a file is written; the most of each is taken.
    #[tokio::test]
    async fn init_refuses_what_no_cluster_can_be_and_writes_nothing() {
        let t = tempfile::tempdir().unwrap();
        let init = async |nodes: &str, port: &str| {
            let dir = t.path().join(format!("{nodes}-{port}"));
            let args = [
                "leader0-node",
                "init",
                "--nodes",
                nodes,
                "--base-port",
                port,
            ];
            let args = [&args[..], &["--dir", dir.to_str().unwrap()]].concat();
            let Of::Core(cmd) = Cli::<NoCommands>::try_parse_from(args).unwrap().cmd;
            let said = run::<NoTenants>(cmd, None).await;
            (said.map_err(|e| e.to_string()), dir.exists())
        };
        let refused = |why: &str| (Err(why.to_string()), false);
        let most = "129 nodes: a cluster has at most 128";
        assert_eq!(init("129", "7000").await, refused(most));
        let last = "3 nodes from port 65534 on: the last port is 65535";
        assert_eq!(init("3", "65534").await, refused(last));
        assert_eq!(init("3", "65533").await, (Ok(()), true));
        assert_eq!(init("128", "7000").await, (Ok(()), true));
    }

    /// Why (SkippedLists): `place` gives a list one above the newest a node goes by, and says that
    /// one with it: a node down for it learns there was one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn place_gives_a_list_after_the_newest_and_says_which_it_was() {
        let t = tempfile::tempdir().unwrap();
        let (_held, at) = leader0_node::test_util::reserve();
        let mut c = leader0_node::test_util::single(0, "d0", t.path().join("0"), "tok".into());
        c.listen_tcp = Some(at);
        let node = crate::node::Node::open(c).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let write = |name: &str, v: serde_json::Value| {
            let path = t.path().join(name);
            std::fs::write(&path, v.to_string()).unwrap();
            path
        };
        let addr = format!("tcp://{at}");
        let cluster = write(
            "c.json",
            serde_json::json!({"token": "tok", "nodes": [addr]}),
        );
        let c = client_from(&cluster).unwrap();
        let mut last = None;
        for domain in ["d1", "d2"] {
            let list = serde_json::json!([{"id": 0, "domain": domain, "addr": addr}]);
            let place = Cmd::Place {
                groups_of: None,
                cluster: cluster.clone(),
                nodes: write("list.json", list),
                force: false,
            };
            run::<NoTenants>(place, None).await.unwrap();
            let ask = Control::Placement {
                have: None,
                last: None,
            };
            let Ok(ControlResp::Placement {
                version,
                nodes,
                rules,
                before,
                ..
            }) = c.control(0, &ask).await
            else {
                panic!("no list")
            };
            assert_eq!(before.map(|b| *b), last);
            let after = last.map_or(0, |l: ListBefore| l.version);
            assert_eq!((version, &*nodes[0].domain), (after + 1, domain));
            last = Some(ListBefore {
                version,
                nodes,
                rules,
            });
        }
    }

    /// Why: `leader0-node voters` asks for the change its flags name, and for none without
    /// them (it then only reads the voters): a flag dropped would print the voters and change
    /// nothing, which the operator would take for the change made.
    #[test]
    fn the_voters_command_asks_for_the_change_its_flags_name() {
        use crate::proto::VoterChange;
        let parsed = |args: &[&str]| {
            let all = [&["leader0-node", "voters", "--cluster", "c.json"][..], args].concat();
            match Cli::<NoCommands>::try_parse_from(all).unwrap().cmd {
                Of::Core(Cmd::Voters {
                    promote,
                    demote,
                    replace,
                    with,
                    ..
                }) => voter_change(promote, demote, replace.zip(with)),
                _ => panic!("not voters"),
            }
        };
        assert_eq!(parsed(&[]), None);
        assert_eq!(parsed(&["--promote", "4"]), Some(VoterChange::Promote(4)));
        assert_eq!(parsed(&["--demote", "2"]), Some(VoterChange::Demote(2)));
        let replace = Some(VoterChange::Replace { dead: 2, with: 4 });
        assert_eq!(parsed(&["--replace", "2", "--with", "4"]), replace);
        let both = [
            "leader0-node",
            "voters",
            "--cluster",
            "c",
            "--promote",
            "1",
            "--demote",
            "2",
        ];
        assert!(
            Cli::<NoCommands>::try_parse_from(both).is_err(),
            "two changes at once"
        );
    }

    /// Why: the release's check of its images and archives (release.yml), and an operator, ask
    /// the binary which release it is; it answered `--version` with an unknown argument.
    #[test]
    fn the_binary_says_its_release() {
        let e = Cli::<NoCommands>::try_parse_from(["leader0-node", "--version"])
            .err()
            .unwrap();
        assert_eq!(e.kind(), clap::error::ErrorKind::DisplayVersion);
        let release = env!("CARGO_PKG_VERSION");
        assert_eq!(e.to_string(), format!("leader0-node {release}\n"));
    }

    proptest! {
        /// Why: `demo --count 2000` panicked in a debug build (the time went below zero
        /// after event 1000).
        #[test]
        fn demo_times_run_backwards_for_any_count(count in 1u64..100_000) {
            let times: Vec<u64> = (0..count).map(|i| demo_time(i, count)).collect();
            prop_assert!(times.windows(2).all(|w| w[0] > w[1]));
        }
    }

    /// Why: of two lists of one version the cluster ends on the one that ranks above, and the nodes on
    /// the other are still to go by it.
    #[test]
    fn a_node_counts_as_settled_under_the_list_that_ranks_above_alone() {
        let by = |ranks: &[Option<(u64, u64)>]| {
            let mut said: Vec<_> = ranks.iter().map(|r| r.map(|r| (r.0, true))).collect();
            by_the_list(ranks, &mut said);
            unsettled(&said, &[])
        };
        assert_eq!(by(&[Some((1, 5)), Some((1, 9)), Some((1, 9))]), [0]);
        assert_eq!(by(&[Some((2, 5)), Some((1, 9)), None]), [1, 2]);
        // (each its config's)
        assert_eq!(by(&[Some((0, 5)), Some((0, 9))]), [0usize; 0]);
    }

    /// Why: a list given while two nodes have not settled can make a takeover of an
    /// owned stream number over acknowledged events. A node stands in the way if it did not
    /// answer, goes by an older list, or has not settled; one that settled under the newest
    /// list does not.
    #[test]
    fn a_node_that_has_not_settled_or_did_not_answer_stands_in_the_way_of_a_list() {
        let said = [
            Some((3, true)),
            Some((3, false)),
            None,
            Some((2, true)),
            Some((3, true)),
        ];
        assert_eq!(unsettled(&said, &[]), [1, 2, 3]);
        assert_eq!(
            unsettled(&[Some((0, true)), Some((0, true))], &[]),
            Vec::<usize>::new()
        );
        assert_eq!(unsettled(&[None, None], &[]), [0, 1]);
    }

    /// Why (ListLog rule `gate`, `MC_list_log_settled_by_lists`): a node says that it settled
    /// under the list it goes by, while the control plane's log has given it a newer one that it
    /// does not go by yet. The next list is made from that newer one (`newest`), so each such
    /// node stands in its way, or two lists' moves overlap with no --force.
    #[test]
    fn a_list_the_log_gave_and_no_node_goes_by_yet_stands_in_the_way_of_the_next() {
        let said = [Some((3, true)); 3];
        assert_eq!(unsettled(&said, &[Some(3), Some(4), Some(3)]), [0, 1, 2]);
        let said = [Some((4, true)), Some((3, true)), Some((4, true))];
        assert_eq!(unsettled(&said, &[Some(4), Some(3), Some(4)]), [1]);
        // (lists given before the log had any, and nodes that commit none)
        assert_eq!(unsettled(&said, &[Some(0), None, None]), [1]);
    }

    /// Why: a list that takes out a node that is down and another leaves the batches both
    /// acknowledged on the other alone, and no node waits for it if it stops too. A node taken
    /// out alone, or several that all answer, stand in no one's way.
    #[test]
    fn a_node_that_does_not_answer_is_taken_out_alone() {
        assert_eq!(silent_out(&[(3, true), (4, false)]), [4]);
        assert_eq!(silent_out(&[(3, false), (4, false)]), [3, 4]);
        assert_eq!(silent_out(&[(4, false)]), Vec::<u32>::new());
        assert_eq!(silent_out(&[(3, true), (4, true)]), Vec::<u32>::new());
        assert_eq!(silent_out(&[]), Vec::<u32>::new());
        assert_eq!(no_answer(&[4]), "node 4 does not answer");
        assert_eq!(no_answer(&[3, 4]), "nodes 3, 4 do not answer");
    }

    /// Why: the nodes a list takes out are asked whether they answer. Read from an older list,
    /// one taken out before would stand in the way for good, and one with no address (a node
    /// on its config's list knows none for itself) would count as down while it is up.
    #[test]
    fn the_nodes_a_list_takes_out_are_those_of_the_newest_list_at_an_address_a_peer_knows() {
        let on = |ids: &[u32], me: u32| -> Vec<Member> {
            let addr = |id| match id == me {
                true => String::new(),
                false => format!("tcp://h{id}:1"),
            };
            let member = |&id: &u32| Member {
                id,
                domain: format!("d{id}"),
                addr: addr(id),
                group: None,
            };
            ids.iter().map(member).collect()
        };
        let none = u32::MAX;
        let lists = [
            (1, on(&[0, 1, 2, 3, 9], none)),
            (2, on(&[3, 2, 1, 0], 3)),
            (2, on(&[0, 1, 2, 3], 0)),
            (2, on(&[0, 1, 2, 3], 2)),
        ];
        assert_eq!(taken_out(&lists, &on(&[0, 1, 5], none)), on(&[2, 3], none));
        assert_eq!(taken_out(&lists, &on(&[0, 1, 2, 3], none)), []);
        assert_eq!(taken_out(&[], &on(&[0], none)), []);
    }

    /// Why: an operator reads from `owner` who holds the pen, and a script reads its JSON.
    /// Each node's copy is shown as it is, a deleted copy says so (and one taken over at the
    /// floor since does not), and a node that did not answer says why.
    #[test]
    fn owner_shows_each_node_s_copy_and_says_which_are_deleted() {
        let copy = |fence, deleted_below| OwnerCopy {
            fence,
            runs: vec![(3, 0), (7, 4)],
            held: 6,
            deleted_below,
        };
        let nodes = [
            Ok(copy(7, 0)),
            Ok(copy(7, 8)),
            Ok(copy(8, 8)),
            Err("connection refused".to_string()),
            Ok(OwnerCopy {
                runs: vec![],
                ..copy(0, 0)
            }),
        ];
        assert_eq!(
            owner_text("s", &nodes),
            "stream s\n\
             node 0: fence 7, 6 events, runs: epoch 3 from seq 0, epoch 7 from seq 4\n\
             node 1: deleted below epoch 8 (fence 7, 6 events, runs: epoch 3 from seq 0, epoch 7 from seq 4)\n\
             node 2: fence 8, 6 events, runs: epoch 3 from seq 0, epoch 7 from seq 4\n\
             node 3: no answer: connection refused\n\
             node 4: fence 0, 6 events, runs: none\n"
        );
        let json = owner_json("s", &nodes);
        assert_eq!(json["stream"], "s");
        assert_eq!(
            json["nodes"][1],
            serde_json::json!({
                "node": 1, "fence": 7, "held": 6, "deleted_below": 8, "deleted": true,
                "runs": [{"epoch": 3, "first_seq": 0}, {"epoch": 7, "first_seq": 4}],
            })
        );
        assert_eq!(json["nodes"][2]["deleted"], false);
        assert_eq!(
            json["nodes"][3],
            serde_json::json!({ "node": 3, "error": "connection refused" })
        );
    }

    /// Why: a node runs only in a build without `sim`, whose sockets and files are the
    /// kernel's (the simulation's build is never one that ships).
    #[test]
    fn a_build_without_the_simulation_runs_a_node() {
        assert!(not_simulated().is_ok());
    }
}

/// The steps of `suspend` and `resume` against a node (the Suspend model, `every`).
#[cfg(test)]
mod model_suspend {
    use super::*;

    /// Why: whoever runs the command copies the prefix once it returns, so it returns only when
    /// each step holds: nothing is suspended while a node has not said it knows how, nothing is
    /// quiet before a node says so, and a run that another has passed ends as an error.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_command_ends_once_every_node_goes_by_it() {
        let d = tempfile::tempdir().unwrap();
        let mut cfg = leader0_node::test_util::single(0, "a", d.path().into(), "t".into());
        cfg.control = true;
        let (held, at) = leader0_node::test_util::reserve();
        cfg.listen_tcp = Some(at);
        let c = MeshClient::new(vec![format!("tcp://{at}").parse().unwrap()], "t".into()).unwrap();
        let soon = std::time::Duration::from_millis(500);
        let down = tokio::time::timeout(soon, known(&c, "a/", 2)).await;
        assert!(down.is_err(), "a node that is down is waited for: {down:?}");
        let node = crate::node::Node::open(cfg).await.unwrap();
        node.spawn_listeners().await.unwrap();
        drop(held);
        let of = ["a/".to_string()];
        let steps = async {
            known(&c, "a/", 2).await.unwrap();
            let early = tokio::time::timeout(soon, quiet(&c, &of, 2)).await;
            assert!(early.is_err(), "not suspended yet: {early:?}");
            suspend(&c, &of, Some(Level::Writes), 2, false)
                .await
                .unwrap();
            quiet(&c, &of, 2).await.unwrap();
            let early = tokio::time::timeout(soon, quiet(&c, &of, 4)).await;
            assert!(early.is_err(), "an earlier run's is no answer: {early:?}");
            let e = suspend(&c, &of, None, 1, false).await.unwrap_err();
            assert!(e.to_string().contains("a later run"), "{e}");
            let e = quiet(&c, &of, 1).await.unwrap_err();
            assert!(e.to_string().contains("a later run"), "{e}");
            suspend(&c, &of, None, 3, false).await.unwrap();
            let e = quiet(&c, &of, 3).await.unwrap_err();
            assert!(e.to_string().contains("is not suspended"), "{e}");
            let early = tokio::time::timeout(soon, quiet(&c, &of, 4)).await;
            assert!(early.is_err(), "nor is what that one lifted: {early:?}");
        };
        let within = std::time::Duration::from_secs(30);
        tokio::time::timeout(within, steps).await.unwrap();
        node.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why (docs/ARCHITECTURE.md, "Placement groups"): a group's weight decides which streams
    /// it holds, so a file that says none must not change one: a node added to a group, or one
    /// taken out, would move streams between groups by the way. A group there was keeps its
    /// weight; a new one weighs its nodes; one the file weighs weighs that; and a list of groups
    /// does not lose them because a file of nodes alone forgot to name them.
    #[test]
    fn a_group_keeps_its_weight_until_the_operator_gives_it_another() {
        use crate::proto::{Group, PLACEMENT_SCHEME_GROUPS, Rules};
        let node = |id: u32, group: Option<u32>| {
            let group = group.map_or(String::new(), |g| format!(r#", "group": {g}"#));
            format!(r#"{{"id": {id}, "domain": "d{id}", "addr": "tcp://h{id}:1"{group}}}"#)
        };
        let nodes = |of: &[(u32, Option<u32>)]| {
            let nodes: Vec<String> = of.iter().map(|(id, g)| node(*id, *g)).collect();
            format!("[{}]", nodes.join(","))
        };
        let file = |text: String| serde_json::from_str::<PlaceFile>(&text).unwrap();
        let of = |ids: &[(u32, u32)]| -> Vec<Group> {
            ids.iter()
                .map(|&(id, weight)| Group { id, weight })
                .collect()
        };
        let rules = |groups: Vec<Group>| {
            let mut r = Rules {
                zones: false,
                keys: Default::default(),
                scheme: 0,
                target_copies: 2,
                copies: Default::default(),
                owned: Default::default(),
                groups,
            };
            r.scheme = r.scheme_of();
            r
        };
        // the first groups of a cluster: each weighs its nodes, the file's order whatever
        let six = [
            (5, Some(1)),
            (0, Some(0)),
            (1, Some(0)),
            (2, Some(0)),
            (3, Some(1)),
        ];
        let was = [(3, rules(vec![]))];
        let (_, by) = place_rules(file(nodes(&six)), &was).unwrap();
        assert_eq!(
            (by.scheme, &by.groups),
            (PLACEMENT_SCHEME_GROUPS, &of(&[(0, 3), (1, 2)]))
        );
        // a node added to group 1, and group 2 added: 1 weighs what it did
        let was = [(3, rules(vec![])), (4, by)];
        let more = [&six[..], &[(6, Some(1)), (7, Some(2)), (8, Some(2))]].concat();
        let (_, by) = place_rules(file(nodes(&more)), &was).unwrap();
        assert_eq!(by.groups, of(&[(0, 3), (1, 2), (2, 2)]));
        // the operator weighs group 1 anew; group 0 has no node left and is gone
        let text = format!(
            r#"{{"nodes": {}, "target_copies": 2, "groups": [{{"id": 1, "weight": 3}}]}}"#,
            nodes(&more).replace(r#""group": 0"#, r#""group": 2"#)
        );
        let (_, by) = place_rules(file(text), &was).unwrap();
        assert_eq!(by.groups, of(&[(1, 3), (2, 5)]));
        // a group weighed twice: which is meant is the operator's to say
        let text = format!(
            r#"{{"nodes": {}, "target_copies": 2, "groups": [{{"id": 1, "weight": 3}}, {{"id": 1, "weight": 4}}]}}"#,
            nodes(&more)
        );
        let e = place_rules(file(text), &was).unwrap_err().to_string();
        assert!(e.contains("group 1 is weighed twice"), "{e}");
        // nodes alone that name no group, in a cluster that has them: refused, by a node
        let (bare, by) = place_rules(file(nodes(&[(0, None), (1, None)])), &was).unwrap();
        let e = crate::placement::check(&bare, &by).unwrap_err();
        assert!(e.contains("node 0 names no group"), "{e}");
        // a file that says how streams are placed, and names none, is a list of none
        let text = format!(
            r#"{{"nodes": {}, "target_copies": 2}}"#,
            nodes(&[(0, None), (1, None)])
        );
        let (bare, by) = place_rules(file(text), &was).unwrap();
        assert_eq!(
            (by.scheme, crate::placement::check(&bare, &by)),
            (1, Ok(()))
        );
    }

    /// Why: the runbook has the operator write each node's group into the file as `place` printed
    /// it, and `--groups-of` leaves alone the groups of the newest list, of all that nodes go by.
    #[test]
    fn a_layout_is_said_as_it_is_and_starts_from_the_newest_list() {
        use crate::proto::{Group, Member};
        let node = |id: u32, group: u32| Member {
            id,
            domain: format!("d{id}"),
            addr: format!("tcp://h{id}:1"),
            group: Some(group),
        };
        let nodes = [node(0, 7), node(3, 2), node(5, 7)];
        let groups = [(2, 4), (7, 2)].map(|(id, weight)| Group { id, weight });
        assert_eq!(
            groups_said(&nodes, &groups),
            [
                "group 2 weighs 4: nodes [3]",
                "group 7 weighs 2: nodes [0, 5]"
            ]
        );
        let had = [(3, 1), (5, 2), (4, 3)].map(|(v, g)| (v, vec![node(0, g)]));
        assert_eq!(newest_nodes(had.into()), [node(0, 2)]);
        assert_eq!(newest_nodes(vec![]), []);
    }

    /// Why (LabelPlace, crates/models/src/labels.rs): a file asks for zones, or it has none; one of
    /// nodes alone keeps what the cluster has, as it keeps the copies. The list says by its
    /// scheme that it has them, so that a release that does not know them refuses it.
    #[test]
    fn a_list_has_zones_if_its_file_says_so_and_nodes_alone_keep_them() {
        let nodes = r#"[{"id": 0, "domain": "eu/a/r1", "addr": "tcp://h0:1", "group": 0}]"#;
        let place = |text: String, was: &[_]| {
            let by = place_rules(serde_json::from_str(&text).unwrap(), was)
                .unwrap()
                .1;
            (by.zones, by.scheme)
        };
        let list = |more: &str| format!(r#"{{"nodes": {nodes}, "target_copies": 1{more}}}"#);
        assert_eq!(place(list(""), &[]), (false, 3));
        assert_eq!(place(list(r#", "zones": true"#), &[]), (true, 5));
        let file = serde_json::from_str(&list(r#", "zones": true"#)).unwrap();
        let was = [(3, place_rules(file, &[]).unwrap().1)];
        assert_eq!(place(nodes.into(), &was), (true, 5));
        assert_eq!(place(list(""), &was), (false, 3));
        // (and `--groups-of` lays them out so)
        let over = |text: String, lists: &[_]| {
            let mut file = serde_json::from_str(&text).unwrap();
            let (nodes, zones) = laid_out(&mut file, lists);
            assert_eq!(nodes.len(), 1);
            zones
        };
        let flat = (
            2,
            crate::proto::Rules {
                zones: false,
                ..was[0].1.clone()
            },
        );
        let both = [flat, was[0].clone()];
        assert!(over(nodes.into(), &both) && !over(nodes.into(), &both[..1]));
        assert!(!over(nodes.into(), &[]) && !over(list(""), &both));
        assert!(over(list(r#", "zones": true"#), &both[..1]));
    }

    /// Why: an operator who changes the nodes must not change by accident how many nodes a
    /// stream is on, so a file of nodes alone keeps what the newest list says. Before any
    /// list was given that is the nodes' configs, which nothing checked against each other:
    /// if they differ the command must stop and ask, not pick one node's.
    #[test]
    fn a_list_of_nodes_alone_keeps_the_copies_of_the_newest_list_and_asks_if_configs_differ() {
        use crate::proto::{PLACEMENT_SCHEME, Rules};
        let rules = |target, class: Option<u8>| Rules {
            zones: false,
            scheme: PLACEMENT_SCHEME,
            target_copies: target,
            copies: class
                .map(|c| ("scratch/*".to_string(), c))
                .into_iter()
                .collect(),
            owned: Default::default(),
            groups: vec![],
            keys: Default::default(),
        };
        let file = |text: &str| serde_json::from_str::<PlaceFile>(text).unwrap();
        let node = r#"{"id": 1, "domain": "a", "addr": "tcp://h:1"}"#;
        let alone = format!("[{node}]");
        // the newest list's, whatever older ones and configs say
        let lists = [
            (0, rules(5, None)),
            (2, rules(3, Some(2))),
            (1, rules(4, None)),
        ];
        let (nodes, by) = place_rules(file(&alone), &lists).unwrap();
        assert_eq!((nodes.len(), nodes[0].id, by), (1, 1, rules(3, Some(2))));
        // configs that agree are the first list's; configs that differ are asked about
        let same = [(0, rules(3, None)), (0, rules(3, None))];
        assert_eq!(place_rules(file(&alone), &same).unwrap().1, rules(3, None));
        let differ = [(0, rules(3, None)), (0, rules(3, Some(2)))];
        let e = place_rules(file(&alone), &differ).unwrap_err().to_string();
        assert!(e.contains("differ") && e.contains("target_copies"), "{e}");
        assert!(place_rules(file(&alone), &[]).is_err(), "no node answered");
        // a file that says: what it says, whatever the nodes go by
        let says =
            format!(r#"{{"nodes": [{node}], "target_copies": 2, "copies": {{"scratch/*": 1}}}}"#);
        assert_eq!(
            place_rules(file(&says), &differ).unwrap().1,
            rules(2, Some(1))
        );
        let says = format!(r#"{{"nodes": [{node}], "target_copies": 4}}"#);
        assert_eq!(place_rules(file(&says), &[]).unwrap().1, rules(4, None));
        // (the nodes' keys too: leaving them out by accident would revoke every node's)
        let mut keyed = rules(3, None);
        keyed.keys.insert("1".into(), "ab".into());
        keyed.scheme = keyed.scheme_of();
        let lists = [(4, keyed.clone()), (4, keyed.clone())];
        assert_eq!(place_rules(file(&says), &lists).unwrap().1.keys, keyed.keys);
        assert_eq!(place_rules(file(&alone), &lists).unwrap().1, keyed);
        // Why: `place` took the keys the newest list has. One the operator revoked answers with
        // a list of any version, its own key in it, and `place` gave that to every node: where the
        // answers' keys differ, whatever their versions, the operator says whose are meant.
        let none = format!(r#"{{"nodes": [{node}], "target_copies": 4, "keys": {{}}}}"#);
        for other in [0, 3, 4, 99] {
            let lists = [(4, keyed.clone()), (other, rules(3, None))];
            for (text, differs) in [(&says, "other keys"), (&alone, "")] {
                let e = place_rules(file(text), &lists).unwrap_err().to_string();
                assert!(e.contains(differs), "{other}: {e}");
            }
            assert!(place_rules(file(&none), &lists).is_ok());
        }
        // (a node the list has no key of is named, unless no list has keys)
        let (nodes, bare) = place_rules(file(&none), &lists).unwrap();
        assert_eq!(bare, rules(4, None));
        assert_eq!(unkeyed(&nodes, &bare, &lists), [1]);
        assert!(unkeyed(&nodes, &keyed, &lists).is_empty());
        assert!(unkeyed(&nodes, &bare, &[(0, rules(3, None))]).is_empty());
        // (and a file that is neither is refused, not read as a list of no nodes)
        assert!(serde_json::from_str::<PlaceFile>(r#"{"nodes": []}"#).is_err());
    }

    /// Why: `--groups-of` with no number lays groups out of the size docs/ARCHITECTURE.md gives
    /// the reasons for (`placement::GROUP_NODES`); not given, the file's groups stand.
    #[test]
    fn groups_are_laid_out_of_the_default_size_unless_told() {
        let of = |extra: &[&str]| {
            let args = ["leader0-node", "place", "--cluster", "c", "--nodes", "n"];
            let args = args.iter().chain(extra);
            match Cli::<NoCommands>::try_parse_from(args).map(|c| c.cmd) {
                Ok(Of::Core(Cmd::Place { groups_of, .. })) => Ok(groups_of),
                Ok(_) => unreachable!(),
                Err(e) => Err(e.to_string()),
            }
        };
        assert_eq!(of(&[]), Ok(None));
        let default = Some(crate::placement::GROUP_NODES as u32);
        assert_eq!(of(&["--groups-of"]), Ok(default));
        assert_eq!(of(&["--groups-of", "--force"]), Ok(default));
        assert_eq!(of(&["--groups-of", "15"]), Ok(Some(15)));
        assert!(of(&["--groups-of", "0"]).is_err());
    }

    /// Why: a node down since an older list learns from the new one which it skipped, and waits
    /// for that one's nodes (OwnedConfig rule `skip_learns`). It is the newest any node goes by;
    /// a node's config's (version 0) was never given.
    #[test]
    fn a_list_is_given_with_the_newest_one_before_it() {
        let list = |version, copies| ListBefore {
            version,
            nodes: vec![],
            rules: crate::proto::Rules {
                zones: false,
                scheme: crate::proto::PLACEMENT_SCHEME,
                target_copies: copies,
                copies: Default::default(),
                owned: Default::default(),
                groups: Default::default(),
                keys: Default::default(),
            },
        };
        assert_eq!(list_before(vec![]), None, "no node answered");
        assert_eq!(list_before(vec![list(0, 3), list(0, 3)]), None);
        let has = vec![list(0, 1), list(4, 2), list(3, 3)];
        assert_eq!(list_before(has), Some(list(4, 2)));
        assert_eq!(list_before(vec![list(1, 2)]), Some(list(1, 2)));
    }

    /// Why: `place` counted any answer as a node told, so the operator whose list lost to
    /// another of the same version was not shown it. A node that did not take the list is
    /// fine only if it goes by exactly that list already.
    #[test]
    fn a_node_goes_by_the_list_given_only_if_version_nodes_and_rules_are_the_same() {
        use crate::proto::{Member, PLACEMENT_SCHEME, Rules};
        let member = |id: u32, domain: &str| Member {
            id,
            domain: domain.into(),
            addr: format!("tcp://h{id}:1"),
            group: None,
        };
        let rules = |target| Rules {
            zones: false,
            scheme: PLACEMENT_SCHEME,
            target_copies: target,
            copies: Default::default(),
            owned: Default::default(),
            groups: vec![],
            keys: Default::default(),
        };
        let place = Control::Place {
            version: 4,
            nodes: vec![member(0, "a"), member(1, "b")],
            rules: rules(3),
            before: None,
        };
        let has = |version, nodes, target| ControlResp::Placement {
            version,
            nodes,
            rules: rules(target),
            settled: true,
            waits: vec![],
            logged: None,
            before: None,
        };
        let same = vec![member(1, "b"), member(0, "a")];
        assert!(goes_by(&has(4, same.clone(), 3), &place), "in any order");
        assert!(!goes_by(&has(5, same.clone(), 3), &place), "a newer list");
        assert!(!goes_by(&has(3, same.clone(), 3), &place), "an older list");
        assert!(!goes_by(&has(4, same.clone(), 2), &place), "other copies");
        // (nodes that answer must agree on whether lists go through the log; one down has no say)
        let (up, down) = (Some((1, true)), None);
        assert!(through_log(&[up, down, up], &[Some(1), None, Some(0)]).unwrap());
        assert!(!through_log(&[up, down], &[None, None]).unwrap());
        let e = through_log(&[up, up, down, up], &[None, Some(0), None, Some(1)]);
        let e = format!("{:#}", e.unwrap_err());
        assert!(
            e.contains("nodes [1, 3] give lists") && e.contains("nodes [0] do not"),
            "{e}"
        );
        // (the next list is above both what a node goes by and what the log gave)
        let by = [(4, rules(3)), (3, rules(2))];
        assert_eq!(newest(&by, &[Some(0), None]), 4);
        assert_eq!(newest(&by, &[None, Some(6)]), 6);
        assert_eq!(newest(&[], &[]), 0);
        let other = vec![member(1, "c"), member(0, "a")];
        assert!(
            !goes_by(&has(4, other, 3), &place),
            "another list of the version"
        );
        assert!(
            !goes_by(&has(4, same[..1].to_vec(), 3), &place),
            "fewer nodes"
        );
        assert!(!goes_by(&ControlResp::Committed, &place));
    }

    /// Why: a node spends a fifth of its CPU on wake-ups between the runtime's threads, and one
    /// thread for everything takes 8% off at a fixed rate, so it is the default; `--threads`
    /// (worker threads, which only a multi-thread runtime has) keeps meaning what it meant.
    #[test]
    fn serve_runs_on_one_thread_unless_asked_for_workers() {
        let flavor = |extra: &[&str]| {
            let mut a = vec!["leader0-node", "serve", "--config", "c.json"];
            a.extend_from_slice(extra);
            match Cli::<NoCommands>::try_parse_from(a).map(|c| c.cmd) {
                Ok(Of::Core(Cmd::Serve {
                    runtime, threads, ..
                })) => flavor(runtime, threads).map_err(|e| e.to_string()),
                Ok(_) => unreachable!(),
                Err(e) => Err(e.to_string()),
            }
        };
        assert_eq!(flavor(&[]).unwrap(), Runtime::CurrentThread);
        assert_eq!(flavor(&["--threads", "2"]).unwrap(), Runtime::MultiThread);
        let mt = ["--runtime", "multi-thread"];
        assert_eq!(flavor(&mt).unwrap(), Runtime::MultiThread);
        let ct = ["--runtime", "current-thread"];
        assert_eq!(flavor(&ct).unwrap(), Runtime::CurrentThread);
        assert!(flavor(&["--runtime", "current-thread", "--threads", "2"]).is_err());
        assert!(flavor(&["--runtime", "fibers"]).is_err());
        let one = builder(Runtime::CurrentThread, None).build().unwrap();
        assert_eq!(one.metrics().num_workers(), 1);
        let two = builder(Runtime::MultiThread, Some(2)).build().unwrap();
        assert_eq!(two.metrics().num_workers(), 2);
    }
}

#[cfg(all(test, feature = "mimalloc"))]
mod model_allocator {
    /// Why: mimalloc keeps the pages it frees for its purge delay (1 s in this build) before it
    /// gives them back. On a node without a memory cgroup nothing takes them sooner, so its peak
    /// climbs: CI's @memory scenarios peaked up to 38 MiB above glibc's and failed their bounds
    /// (`memory.feature`, "Many streams of one batch": 120-133 MiB against 128). The node sets
    /// its own, shorter, before it does anything else.
    #[test]
    #[allow(unsafe_code)]
    fn the_node_sets_its_allocator_s_purge_delay() {
        super::set_purge_delay();
        // SAFETY: reading an option of the allocator in use.
        let delay = unsafe { libmimalloc_sys::mi_option_get(super::MI_OPTION_PURGE_DELAY) };
        assert_eq!(delay, super::PURGE_DELAY_MS);
        assert!(
            (1..1000).contains(&delay),
            "{delay} ms: not shorter than the default"
        );
    }

    /// The process's resident bytes (`VmRSS`).
    fn rss() -> u64 {
        let s = std::fs::read_to_string("/proc/self/status").unwrap();
        let kb = (s.lines())
            .find_map(|l| l.strip_prefix("VmRSS:"))
            .and_then(|v| v.trim().strip_suffix("kB"))
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap();
        kb << 10
    }

    /// Frees 128 MiB of touched pages and waits up to `wait` for most of them to leave the
    /// process (the allocator purges when it next collects: a node's work does, here a collect
    /// that purges only what its delay let go). Returns whether they did.
    #[allow(unsafe_code)]
    fn given_back_within(wait: std::time::Duration) -> bool {
        // a purge already scheduled (under the delay of the moment: the default 1 s, before the
        // test sets its own, after the harness's own allocations) takes in the pages freed
        // after it at its own deadline, so whatever is pending goes first: else the pages here
        // leave at that deadline, not the delay's (a test named otherwise passed, this one never)
        // SAFETY: a collect that purges all the allocator holds (`force` true).
        unsafe { libmimalloc_sys::mi_collect(true) };
        let before = rss();
        // mimalloc's own blocks: this test binary's global allocator is glibc's (only the node's
        // binaries set mimalloc), whose 1 MiB `Vec`s are mmap'd or trimmed by glibc's own rules:
        // the check passed without the node's delay, and its control failed on hosted runners
        // SAFETY: each block is written within its 1 MiB and freed once, by the allocator that
        // gave it.
        let blocks: Vec<_> = (0..128u8)
            .map(|i| unsafe {
                let p = libmimalloc_sys::mi_malloc(1 << 20).cast::<u8>();
                assert!(!p.is_null());
                p.write_bytes(i | 1, 1 << 20);
                p
            })
            .collect();
        let touched = rss();
        assert!(
            touched >= before + (96 << 20),
            "the pages were not touched: {before} -> {touched}"
        );
        // SAFETY: as above.
        blocks
            .into_iter()
            .for_each(|p| unsafe { libmimalloc_sys::mi_free(p.cast()) });
        let end = crate::clock::now() + wait;
        while crate::clock::now() < end {
            // SAFETY: a collect that purges only what its delay has let go (`force` false).
            unsafe { libmimalloc_sys::mi_collect(false) };
            if rss() < before + (32 << 20) {
                return true;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        false
    }

    /// Set in the process the test below runs its check in.
    const CHILD: &str = "LEADER0_ALLOCATOR_CHILD";

    /// Why: the purge delay is a trade (and the measurement on `set_purge_delay`): freed
    /// pages the allocator keeps count to a node's peak where no memory cgroup takes them
    /// sooner, and pages it gives back at once are faulted and zeroed again by the next batch.
    /// The node's freed pages leave it within 3 times its delay, and no sooner than the
    /// delay asks (the same check with a delay longer than its wait keeps them: it can fail).
    /// The check reads the process's resident bytes, so it runs in a process of its own (this
    /// binary again, with `CHILD` set): beside other tests' threads, as `cargo test` runs them,
    /// their pages came and went within its window (it failed either way in CI).
    #[test]
    fn the_node_s_allocator_gives_freed_pages_back_within_a_few_times_its_purge_delay() {
        if std::env::var_os(CHILD).is_some() {
            return gives_back_within_a_few_times_the_delay();
        }
        let name = "cli::model_allocator::the_node_s_allocator_gives_freed_pages_back_within_a_few_times_its_purge_delay";
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--nocapture", "--test-threads", "1"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&out.stdout);
        assert!(
            said.contains("1 passed"),
            "the check ran in no child:\n{said}"
        );
        assert!(
            out.status.success(),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[allow(unsafe_code)]
    fn gives_back_within_a_few_times_the_delay() {
        // (3 times: under the default delay (1 s) the pages are still held, so the check fails
        // without `set_purge_delay`)
        let (delay, wait) = (
            std::time::Duration::from_millis(super::PURGE_DELAY_MS as u64),
            3,
        );
        super::set_purge_delay();
        assert!(
            given_back_within(delay * wait),
            "freed pages still held {:?} after a purge delay of {delay:?}",
            delay * wait
        );
        // the control, after: a page keeps the delay it was freed under (and what the first
        // check left pending is purged first, `given_back_within`: a full run under load had the
        // control's pages leave at the first's deadline)
        // SAFETY: sets an option of the allocator in use, which it reads at each purge.
        unsafe { libmimalloc_sys::mi_option_set(super::MI_OPTION_PURGE_DELAY, 10_000) };
        let kept = given_back_within(delay * wait);
        super::set_purge_delay();
        assert!(
            !kept,
            "a delay longer than the wait gave its pages back: the check cannot fail"
        );
    }
}

/// `place` on a cluster whose lists go through the control plane's log (`give_logged`; ListLog,
/// crates/models/src/list_log.rs), with a node just added: the cluster's log does not know it yet.
#[cfg(test)]
mod model_place {
    use super::*;
    use crate::node::Node;
    use crate::proto::{Member, PLACEMENT_SCHEME, Rules};
    use std::sync::Arc;

    struct Four {
        nodes: Vec<Arc<Node>>,
        list: Vec<Member>,
        file: PathBuf,
        _dir: tempfile::TempDir,
        // (each port is this test's while the cluster is: bound, not listening)
        _ports: Vec<tokio::net::TcpSocket>,
    }

    /// Nodes 0 to 2 are a cluster, and node 3 is to be added to it. No repair pass runs by itself.
    async fn four() -> Four {
        let dir = tempfile::tempdir().unwrap();
        let (mut ports, mut at, mut list) = (vec![], vec![], vec![]);
        for id in 0..4u32 {
            let (port, addr) = leader0_node::test_util::reserve();
            ports.push(port);
            at.push(addr);
            list.push(Member {
                group: None,
                id,
                domain: format!("d{id}"),
                addr: format!("tcp://{addr}"),
            });
        }
        let mut nodes = vec![];
        for i in 0..4 {
            let data = dir.path().join(format!("n{i}"));
            let domain = &list[i].domain;
            let mut c = leader0_node::test_util::single(i as u32, domain, data, "tok".into());
            c.listen_tcp = Some(at[i]);
            (c.control, c.place_through_log) = (true, true);
            c.repair_interval_ms = 1_000_000;
            c.segment_size = 1 << 20;
            // (the voters know each other alone, as before node 3 was added)
            let peers = list
                .iter()
                .filter(|m| m.id != i as u32 && (i == 3 || m.id < 3));
            c.peers = peers
                .map(|m| PeerConfig {
                    group: None,
                    id: m.id,
                    domain: m.domain.clone(),
                    addr: m.addr.parse().unwrap(),
                })
                .collect();
            let n = Node::open(c).await.unwrap();
            n.spawn_listeners().await.unwrap();
            nodes.push(n);
        }
        let file = dir.path().join("cluster.json");
        let cluster = ClusterFile {
            token: "tok".into(),
            nodes: list.iter().map(|m| m.addr.clone()).collect(),
            ca: None,
        };
        std::fs::write(&file, serde_json::to_vec(&cluster).unwrap()).unwrap();
        Four {
            nodes,
            list,
            file,
            _dir: dir,
            _ports: ports,
        }
    }

    /// A client that waits as long as a node may take to give a list, as the command does.
    fn patient(f: &Four) -> MeshClient {
        let mut c = std::sync::Arc::into_inner(client_from(&f.file).unwrap()).unwrap();
        c.rpc_timeout = Duration::from_secs(60);
        c
    }

    fn place(f: &Four, version: u64, target_copies: u8) -> Control {
        Control::Place {
            version,
            nodes: f.list.clone(),
            rules: Rules {
                keys: Default::default(),
                zones: false,
                groups: vec![],
                scheme: PLACEMENT_SCHEME,
                target_copies,
                copies: Default::default(),
                owned: Default::default(),
            },
            before: None,
        }
    }

    /// Why: a node the log does not know yet cannot commit the list that adds it, nor take it
    /// unasked: it learns the list from its peers, and the command waits until it has. The giver
    /// whose list lost is told so by every node of the cluster, and a node that is down is said
    /// to be, and waited for by nobody.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_list_is_handed_to_the_nodes_that_log_it_and_waited_for_at_the_others() {
        let f = four().await;
        let c = client_from(&f.file).unwrap();
        let up = [Some((0, true)); 4];
        let goes = |took: &[Result<(), NotTaken>]| -> Vec<Option<bool>> {
            (took.iter())
                .map(|t| t.as_ref().err().map(|not| not.other))
                .collect()
        };
        let give = |place| {
            let (c, f) = (&c, &f);
            async move { give_logged(&f.file, c, &place, &up).await.unwrap() }
        };
        // node 3 hears its peers' lists only once the list was given for a while
        let learns = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let t = crate::clock::now();
            while f.nodes[3].placement().0 != 1 {
                assert!(crate::clock::now() - t < LEARN, "the list was never given");
                f.nodes[3].repair_pass().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        let (took, ()) = tokio::join!(give(place(&f, 1, 3)), learns);
        assert_eq!(goes(&took), [None; 4], "every node goes by it");

        // another operator's list of version 2, that node 3 has not heard of yet
        let took = hand(&patient(&f), 0, &place(&f, 2, 3)).await;
        assert!(took.is_ok(), "{}", took.unwrap_err().why);
        let t = crate::clock::now();
        let took = give(place(&f, 2, 2)).await;
        assert_eq!(goes(&took)[..3], [Some(true); 3]);
        assert!(
            goes(&took)[3].is_some(),
            "node 3 took a list the log refused"
        );
        assert!(
            crate::clock::now() - t < LEARN,
            "waited for a list nobody took"
        );

        // (the same list again is given: the answer of the first time may have been lost)
        let (mut said, place) = (up, place(&f, 2, 3));
        f.nodes[3].shutdown().await;
        said[3] = None;
        let t = crate::clock::now();
        let took = give_logged(&f.file, &c, &place, &said).await.unwrap();
        assert_eq!(goes(&took), [None, None, None, Some(false)]);
        assert!(
            crate::clock::now() - t < LEARN,
            "waited for a node that is down"
        );
    }

    /// Why: `place` goes by the list the cluster ends on: a node that settled under another of its
    /// version is still to go by that one, and stands in the way of the next.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_settled_under_another_list_of_the_version_stands_in_the_way() {
        let f = four().await;
        let mut rules = [2, 3].map(|copies| match place(&f, 1, copies) {
            Control::Place { rules, .. } => rules,
            r => panic!("{r:?}"),
        });
        rules.sort_by_key(|r| crate::node::rank(1, &f.list, r));
        for (n, by) in f.nodes.iter().zip([0, 0, 1, 1]) {
            let took = n.adopt_list(1, f.list.clone(), rules[by].clone()).await;
            assert!(took.unwrap());
            n.handed_off
                .store(true, std::sync::atomic::Ordering::Release);
        }
        let nodes = f.file.with_file_name("nodes.json");
        std::fs::write(&nodes, serde_json::to_vec(&f.list).unwrap()).unwrap();
        let next = Cmd::Place {
            groups_of: None,
            cluster: f.file.clone(),
            nodes,
            force: false,
        };
        let e = run::<NoTenants>(next, None).await.expect_err("given");
        let e = format!("{e:#}");
        assert!(e.starts_with("nodes [0, 1] have not settled"), "{e}");
    }

    /// Why (ListLog rule `gate`): the log has a list that no node goes by yet, and each says that it
    /// settled under the one before. An operator who gives the next is refused, as told by the
    /// log's list and not by the nodes' own.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_list_is_refused_while_no_node_goes_by_the_one_the_log_has() {
        let f = four().await;
        let c = client_from(&f.file).unwrap();
        // (no node goes by a list while this is held)
        let mut held = vec![];
        for n in &f.nodes {
            held.push(n.adopting.lock().await);
        }
        let slow = patient(&f);
        let first = place(&f, 1, 3);
        let nodes = f.file.with_file_name("nodes.json");
        std::fs::write(&nodes, serde_json::to_vec(&f.list).unwrap()).unwrap();
        let refused = async {
            let t = crate::clock::now();
            for i in 0..3 {
                loop {
                    let has = c.control(i, &ASK).await;
                    let Ok(ControlResp::Placement {
                        version,
                        logged,
                        settled,
                        ..
                    }) = has
                    else {
                        panic!("{has:?}")
                    };
                    assert_eq!((version, settled), (0, true));
                    if logged == Some(1) {
                        break;
                    }
                    assert!(
                        crate::clock::now() - t < LEARN,
                        "the log never had the list"
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            let next = Cmd::Place {
                groups_of: None,
                cluster: f.file.clone(),
                nodes,
                force: false,
            };
            run::<NoTenants>(next, None).await
        };
        let e = tokio::select! {
            e = refused => e.expect_err("given over a list no node goes by"),
            _ = hand(&slow, 0, &first) => panic!("went by the list"),
        };
        let e = format!("{e:#}");
        assert!(e.starts_with("nodes [0, 1, 2, 3] have not settled"), "{e}");
    }

    /// Why (mutants): of two lists given one version the cluster ends on one, and an operator told
    /// that theirs was given when it lost would go on as if the nodes it adds were in.
    #[test]
    fn the_operator_whose_list_lost_at_any_node_is_told_so() {
        let not = |other| {
            let why = String::new();
            Err(NotTaken { other, why })
        };
        let ends = |took: &[_]| given(took).map_err(|e| format!("{e:#}"));
        assert_eq!(ends(&[Ok(()), not(false), Ok(())]), Ok(()));
        let e = ends(&[not(true), Ok(()), not(true)]).unwrap_err();
        assert!(e.starts_with("2 nodes go by another list"), "{e}");
        assert_eq!(ends(&[not(false)]).unwrap_err(), "no node took the list");
    }

    /// Why (mutants): a node that goes by another list as new never goes by this one: asked for it
    /// on and on, the command would end with the node said to be late, and not that the list lost.
    /// And a node waits out an election before it says that a list cannot be given: a command
    /// that gave up sooner would say that the node did not answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_list_that_lost_and_a_log_with_no_majority_are_each_said_to_be() {
        let f = four().await;
        let c = client_from(&f.file).unwrap();
        let took = hand(&patient(&f), 0, &place(&f, 1, 3)).await;
        assert!(took.is_ok(), "{}", took.unwrap_err().why);
        let other = place(&f, 1, 2);
        let said = tokio::time::timeout(LEARN, learn(&c, 0, &other)).await;
        let not = said.expect("asked on and on").expect_err("it lost");
        assert!(not.other, "{}", not.why);

        f.nodes[1].shutdown().await;
        f.nodes[2].shutdown().await;
        let up = [Some((1, true)), None, None, None];
        let took = give_logged(&f.file, &c, &place(&f, 2, 3), &up).await;
        let not = took.unwrap().swap_remove(0).expect_err("no majority");
        assert!(!not.other && not.why.contains("ask again"), "{}", not.why);
    }
}
