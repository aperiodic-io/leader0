//! A node of a cluster (`Node`): the local node (`leader0_node::node::LocalNode`, reached by
//! name through `Node::local`) and what the cluster adds through its hooks (`ext::Ext`, the
//! seam: the design notes §6.3): placement,
//! replication and repair, hand-off and replacement, the control plane, tenants, rates and
//! the archive.

use crate::consensus::ConsensusOf;
use crate::control::{KeyLease, PlaneOf, Presented, Scope, Tenancy};
use crate::metrics::{Histogram, SECONDS};
use crate::proto::*;
use crate::rpc::{Out, RpcClient};
use crate::store::{Cursor, FLOORS, Recovery, floors_in};
use crate::transport::Addr;
use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use leader0_node::addon::Addon;
pub use leader0_node::node::*;
use leader0_node::owned::decide::{Looked, pulled};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

mod catch_up;
mod fences;
mod follow;
mod list_streams;
mod lists;
mod peer;

mod placed;

mod replicate;

use peer::Peer;

/// The cluster's nodes as this node goes by them (the Placement model in crates/models/src/mesh_b.rs): the list of its
/// config (version 0), or the newest it adopted (`Node::adopt`), kept in streams.redb
/// (`Db::placement`).
#[derive(Clone)]
struct Members {
    key: (u64, u64),
    /// What an ask for a peer's list names this one by (`lists::ask_key`).
    ask_key: (u64, u64),
    version: u64,
    /// Streams' nodes by this list, as last worked out (`NodeOf::nodes_of`).
    placed: placed::Placed,
    /// How the list places streams: its own word, or the config's for the config's list.
    rules: Rules,
    /// The keys of `rules`, as read (`keys_of`).
    keys: HashMap<u32, [u8; 32]>,
    /// Every node of the list, this one included if it is in it.
    nodes: Vec<Member>,
    /// This node's failure domain in the list (its config's, if the list leaves it out).
    domain: String,
    /// The node is in the list. One that is not holds no stream, and hands off what it has.
    member: bool,
    peers: Vec<Arc<Peer>>,
    /// True when every member holds every stream (distinct domains and every copy count >= len).
    all_hold: bool,
    /// The newest operator's list before it the node knows of, which it passes on with it.
    before: Option<Box<Listed>>,
}

/// The list a node adopted, and whether it has handed off every stream the list took from it
/// (until then a restart looks for them again): streams.redb's placement (`Db::placement`), and
/// before streams.redb 11 `<data_dir>/placement.json`, of the same format.
#[derive(Serialize, Deserialize)]
struct PlacementFile {
    format: u8,
    version: u64,
    nodes: Vec<Member>,
    #[serde(flatten)]
    rules: Rules,
    handed_off: bool,
    /// The lists the node went by since it last settled (handed off and followed every peer),
    /// before this one: a node of an owned stream one of them placed elsewhere takes its earlier
    /// nodes' copies before it settles (`Node::pull_copies`), and one new to the stream promises
    /// nothing till then (crates/models/src/owned.rs, OwnedLists rules `gained_refuses`,
    /// `settle_pulls`).
    since: Vec<Listed>,
    forgot: Forgot,
    /// `Members::before`.
    before: Option<Box<Listed>>,
    /// The node came to the cluster's lists with nothing.
    came: Option<Came>,
}

/// A node came to the cluster's lists with nothing: it joined, or was started again on an empty
/// disk. Until it settles it is fresh, no witness of any list (`Node::blank`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Came {
    /// The newest list it knows of before the first it went by.
    before: Option<Listed>,
    /// The list it first settled under.
    settled: Option<Listed>,
}

impl Came {
    /// The newest list it is no witness of, by its version, but maybe of some streams of that very
    /// one (`Came::blank`).
    fn until(&self) -> u64 {
        self.settled.as_ref().map_or(u64::MAX, |l| l.version)
    }

    /// The newest list, by its version, of whose nodes of `stream` node `me` is no witness (0: of
    /// each it is one, `ControlResp::Copy::blank`). Every list, till it settles; then those before
    /// the one it settled under and that one, but of a stream that list placed on it: it took what
    /// the stream's nodes held. That it holds none of another says nothing of what they held
    /// (OwnedSettle rule `emptied_waits`).
    fn blank(&self, stream: &str, me: u32) -> u64 {
        match &self.settled {
            None => u64::MAX,
            Some(l) if placed_by(stream, &l.nodes, &l.rules).contains(&me) => 0,
            Some(l) => l.version,
        }
    }
}

/// A stream's nodes by a list (`Node::earlier`), and the list's version. `config`: it stands in for
/// this node's config, which need never have placed the stream.
#[derive(Clone, Debug)]
struct Earlier {
    config: bool,
    version: u64,
    on: Vec<u32>,
}

/// The nodes the node settled without hearing (`Node::peers_go_by`, Placement rule
/// `forget_dropped`) and has not met since (`Node::meet_forgotten`), and the lists it then went
/// by that name one. What such a node took alone nothing here holds: a plain writer's batch may
/// be acknowledged on it (crates/models/src/owned_config.rs, OwnedConfig rule
/// `forget_refuses`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Forgot {
    nodes: Vec<u32>,
    /// Each with the nodes silent as it settled from that one, not met since. Those of a later
    /// settle do not count for it: enough of that list's nodes were heard by then to meet every
    /// majority of them (`unmet`).
    /// Beside them those that answered, then or since, and are no witness of the list
    /// (`Came::until`): they had lost what they held of it, and say nothing of a stream no other
    /// names.
    lists: Vec<Without>,
}

/// A list, the nodes silent as a node settled from it, and those that answered and are no witness of it.
type Without = (Listed, Vec<u32>, Vec<u32>);

/// Whether node `id` of list `l` came with nothing after it (`came`: `Came::until`). Before the first
/// `place` every node may have: a config's list counts none.
fn lost(l: &Listed, id: u32, came: &BTreeMap<u32, u64>) -> bool {
    l.version > 0 && came.get(&id).is_some_and(|&v| v > l.version)
}

/// The nodes `met` are silent no more; one that lost what it held of the list says nothing of it, and
/// counts beside those that are.
fn back((l, silent, blank): &mut Without, met: &BTreeMap<u32, u64>) {
    let empty = silent.iter().copied().filter(|id| lost(l, *id, met));
    join(blank, empty.collect());
    silent.retain(|id| !met.contains_key(id));
}

/// The `more` that are not in `ids` yet: what several nodes say counts once.
fn join(ids: &mut Vec<u32>, more: Vec<u32>) {
    for id in more {
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
}

/// What the nodes a settle asks said of themselves (`Node::pull_copies`).
#[derive(Debug, Default)]
struct Said {
    /// `Came::until` of each, and of this node.
    came: BTreeMap<u32, u64>,
    /// Whom they settled without (`Forgot::lists`).
    forgot: Vec<Without>,
    /// Every other node of the list had settled before it was asked.
    last: bool,
}

impl Forgot {
    /// The nodes `silent` too, by the lists `since` that name one of them, and of each those that
    /// `came` with nothing after it (rule `forgets_blank`).
    fn add(&mut self, silent: &[u32], came: &BTreeMap<u32, u64>, since: &[Listed]) {
        for l in since {
            let ids = l.nodes.iter().map(|n| n.id);
            let of: Vec<u32> = ids.filter(|id| silent.contains(id)).collect();
            let blank = l.nodes.iter().map(|n| n.id).filter(|id| lost(l, *id, came));
            self.push((l.clone(), of, blank.collect()));
        }
    }

    /// What another node settled without is this one's too, but the nodes it `met` itself
    /// (OwnedSettle rule `takes_forgot`), and those of a config's list, which is that node's alone.
    fn take(&mut self, said: Vec<Without>, met: &BTreeMap<u32, u64>) {
        for mut w in said.into_iter().filter(|w| w.0.version > 0) {
            back(&mut w, met);
            self.push(w);
        }
    }

    /// One list more, if it has a silent node.
    fn push(&mut self, (l, of, blank): Without) {
        if of.is_empty() {
            return;
        }
        join(&mut self.nodes, of.clone());
        match self.lists.iter_mut().find(|(k, ..)| *k == l) {
            Some((_, silent, blanks)) => {
                join(silent, of);
                join(blanks, blank);
            }
            None => self.lists.push((l, of, blank)),
        }
    }

    /// Not `met` any more (each with its `Came::until`), nor a list that names none of the nodes left.
    fn strike(&mut self, met: &BTreeMap<u32, u64>) {
        self.nodes.retain(|id| !met.contains_key(id));
        let nodes = &self.nodes;
        (self.lists).retain(|(l, ..)| l.nodes.iter().any(|n| nodes.contains(&n.id)));
        self.lists.iter_mut().for_each(|w| back(w, met));
    }

    /// A forgotten node that may hold a plain writer's batch of `stream`: one of its nodes by a
    /// list it was on, unless that list owns the stream (a node going by it refuses plain
    /// writes; a config's list, version 0, says nothing of what its node took before).
    fn one_of(&self, stream: &str) -> Option<u32> {
        (self.lists.iter())
            .map(|(l, ..)| l)
            .filter(|l| l.version == 0 || !owned_by(&l.rules, stream))
            .flat_map(|l| placed_by(stream, &l.nodes, &l.rules))
            .find(|id| self.nodes.contains(id))
    }

    /// How many of `stream`'s nodes by one of the lists were silent as the node settled from it
    /// and are not met, or had lost what they held while one that is not met is silent, of how many,
    /// if more than half are: an owner's claim that a majority of them promised, and what it
    /// acknowledged, may be known to none of the others.
    fn most_of(&self, stream: &str) -> Option<(usize, usize)> {
        let gone_of = |(l, silent, blank): &Without| {
            let on = placed_by(stream, &l.nodes, &l.rules);
            let either = |id: &&u32| silent.contains(id) || blank.contains(id);
            let gone = match on.iter().any(|id| silent.contains(id)) {
                true => on.iter().filter(either).count(),
                false => 0,
            };
            (gone, on.len())
        };
        (self.lists.iter())
            .map(gone_of)
            .find(|(gone, of)| gone * 2 > *of)
    }
}

/// A list a node went by, or skipped (`PlacementFile::since`). Version 0: its config's, which
/// places nothing (Placement rule `config_unsettled`).
type Listed = crate::proto::ListBefore;

/// The one format a node writes and reads of its placement (`PlacementFile`): any other release's
/// is refused by name, never read short. 9: of each settle, the nodes it was without (`Forgot`),
/// and a list's placement groups (`Rules::groups`) and nodes' keys (`Rules::keys`). 10: the list
/// before the node came (`PlacementFile::came`), and beside a settle's silent nodes those that had
/// lost their disks. 7 is another's.
const PLACEMENT_FORMAT: u8 = 10;

/// A hand-off's peer that did not answer (`Node::waits`).
#[derive(Debug)]
struct PeerFailed(u32);

impl std::fmt::Display for PeerFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "node {}", self.0)
    }
}

/// Nodes, by id (leader0-models `holders`, rule `counted`: a mask had no bit for one past 31).
type Ids = BTreeSet<u32>;

/// A peer's last list: its `list_key`, and its rules (`Node::peers_newest`).
type LastList = ((u64, u64), Arc<Rules>);

/// The lists of an owned stream's nodes that a settling node must hear enough of, each with its
/// version, and whether it may count itself for one: those it went by since it last settled (`own`),
/// and, of a node new to the stream (`Node::gained`), those the nodes with an owner's log name
/// (`named`, `Node::owner_lists`): it went by none of the lists the stream was placed by before, though
/// a hand-off may have given it a log. Its config's list need never have placed the stream: the node
/// counts itself for it only with a log (`took`) or a promise (`promised`) of its own, and with no log,
/// or one it was given since it came with nothing (`fresh`), goes by it only if none is named
/// (OwnedSettle rule `old_counts`, `MC_owned_settle_config_counts`). A joiner may have promised a stream
/// by its config alone, and so count itself wrongly: no claim goes by that, for with none named every
/// node asked that did not answer is one the node settled without (`Node::forgot_none_of`).
fn to_meet(
    own: &[Earlier],
    (took, promised, fresh): (bool, bool, bool),
    named: &[(u64, Vec<u32>)],
) -> Vec<(u64, Ids, bool)> {
    let ids = |l: &Vec<u32>| l.iter().copied().collect();
    let own = (own.iter())
        .filter(|l| !l.config || took && !fresh || named.is_empty())
        .map(|l| (l.version, ids(&l.on), !l.config || took || promised));
    own.chain(named.iter().map(|(v, l)| (*v, ids(l), true)))
        .collect()
}

/// The first of `lists` (`to_meet`) of which too few answered, with node `me` where it counts: how
/// many did, of how many. Half are enough, which meets every majority (OwnedSettle rule `pull_meets`),
/// but for those that are no witness of the list; or every node but this one, those counted (rule
/// `emptied_waits`): no other has more to say. `answered`: the newest list each node that did, and
/// this one, is no witness of (`Came::blank`).
fn unmet(
    lists: &[(u64, Ids, bool)],
    answered: &BTreeMap<u32, u64>,
    me: u32,
) -> Option<(usize, usize)> {
    let heard = |(version, on, counts): &(u64, Ids, bool)| {
        let of = |id: &&u32| {
            let says = |&blank: &u64| blank == 0 || blank < *version;
            answered.get(id).is_some_and(says) && (*counts || **id != me)
        };
        let all = on.iter().all(|id| *id == me || answered.contains_key(id));
        (on.iter().filter(of).count(), on.len(), all)
    };
    let mut short = lists.iter().map(heard);
    let short = short.find(|(n, of, all)| n * 2 < *of && !all);
    short.map(|(n, of, _)| (n, of))
}

/// The nodes a node's settle waits for (`Node::waits`, the Placement answer's `waits`): none
/// once settled; else those its repair pass and its hand-off did not hear, the peer
/// `peers_go_by` waited for, and itself till it looked. (A peer both passes wait for is named
/// once.)
fn waits_of(
    settled: bool,
    looked: bool,
    me: u32,
    repair: &Ids,
    hand_off: &Ids,
    settle: Option<u32>,
) -> Ids {
    let others = settle.into_iter().chain((!looked).then_some(me));
    match settled {
        true => Ids::new(),
        false => repair.union(hand_off).copied().chain(others).collect(),
    }
}

/// What a stream's hand-off waits for (`Node::hand_off`): nothing once done; the peer that
/// did not answer; else the node itself (not yet, or anything else).
fn hand_off_waits(done: &Result<bool>, me: u32) -> Option<u32> {
    match done {
        Ok(true) => None,
        Err(e) => Some(e.downcast_ref::<PeerFailed>().map_or(me, |p| p.0)),
        Ok(false) => Some(me),
    }
}

/// The nodes that answered at none of the addresses asked (`Node::peers_go_by`), each once.
fn silent_of(asked: impl Iterator<Item = (u32, bool)>) -> Vec<u32> {
    let mut any: BTreeMap<u32, bool> = BTreeMap::new();
    asked.for_each(|(id, answered)| *any.entry(id).or_default() |= answered);
    any.into_iter().filter(|n| !n.1).map(|n| n.0).collect()
}

/// Batches a node asks about at once when it hands a stream off (`Control::Lacks`).
const HAND_OFF_PAGE: usize = 4096;

/// Batches a node hands over at once (it holds that many in memory, of up to a megabyte each).
const HAND_OFF_AT_ONCE: usize = 64;

/// What the controller's probes heard of a peer (`Node::probe`).
#[derive(Clone, Debug)]
struct Heard {
    /// Its last answer (the node's start, if none).
    at: Instant,
    /// The list it goes by (`rank`), and whether it has settled under it, as it last said.
    list: (u64, u64),
    settled: bool,
    /// The nodes its settle waits for, as it last said.
    waits: Ids,
    /// Probes in a row it did not answer.
    missed: u32,
}

/// The node the control plane's leader `me` replaces now, of the list `nodes` it goes by
/// (`list`: its `rank`), if one (the Replace model in crates/models/src/mesh_b.rs, Look). A node is gone once it missed
/// the last `MISSES` probes and its last answer (`heard`; the leader's start if none) is
/// older than `grace`. Each rule is the model's:
/// - One: exactly one node of the list is gone. Two at once is no single node down, and
///   moving a stream off two of its nodes at once leaves it on one.
/// - Settle: every other answered the last probe, goes by this list, and has settled under it (followed every
///   peer and handed off), so no node of the next list learns of two nodes leaving at once.
///   Or it waits only for the node gone (rule `waits`, `MC_replace_dies_unsettled`): one killed
///   before the others settled holds them unsettled until it is replaced.
/// - Floor: the nodes left are in as many failure domains as a stream is on; in a list of
///   placement groups, those left in the node's own group are (GroupReplace rule `floor`,
///   crates/models/src/groups.rs).
#[allow(clippy::too_many_arguments)]
fn replacement(
    me: u32,
    nodes: &[Member],
    rules: &Rules,
    list: (u64, u64),
    heard: &HashMap<u32, Heard>,
    since: Instant,
    now: Instant,
    grace: Duration,
) -> Option<u32> {
    let gone =
        |h: &Heard| h.missed >= MISSES && now.saturating_duration_since(h.at.max(since)) > grace;
    let others = || nodes.iter().map(|n| n.id).filter(move |&id| id != me);
    let gone: Vec<u32> = others()
        .filter(|id| heard.get(id).is_some_and(gone))
        .collect();
    let &[x] = &gone[..] else {
        return None;
    };
    let ready = |id| {
        heard
            .get(&id)
            .is_some_and(|h| h.missed == 0 && settles(h, list, x))
    };
    let group = nodes.iter().find(|n| n.id == x)?.group;
    let left: BTreeSet<&str> = nodes
        .iter()
        .filter(|n| n.id != x && n.group == group)
        .map(|n| &*n.domain)
        .collect();
    let floor = left.len() >= rules.most_copies() as usize;
    (others().filter(|&id| id != x).all(ready) && floor).then_some(x)
}

/// Whether a node goes by `list` and has settled under it, or waits only for node `x` (Replace
/// Settle and rule `waits`, `MC_replace_dies_unsettled`): of each other node as the leader
/// last heard it, and of the leader itself (`Node::replace`).
fn settles(h: &Heard, list: (u64, u64), x: u32) -> bool {
    let waits_x = h.waits.iter().eq([&x]);
    h.list == list && (h.settled || waits_x)
}

/// Whether node `me` decides a replacement now (the Replace model, Look's `l`): it leads the control
/// plane, goes by a list an operator gave (version 0 is each node's own config, which nothing
/// checks), and is in it. Whether it settled, or waits only for the node gone, is
/// `replacement`'s Settle.
fn decides(version: u64, member: bool, leader: Option<u64>, me: u32) -> bool {
    version > 0 && member && leader == Some(me as u64)
}

/// The order of two lists of nodes: the higher version is newer; of two lists an operator
/// gave one version, every node takes the same one.
pub(crate) fn rank(version: u64, nodes: &[Member], rules: &Rules) -> (u64, u64) {
    let mut nodes: Vec<&Member> = nodes.iter().collect();
    nodes.sort_by_key(|n| n.id);
    let bytes = serde_json::to_vec(&(nodes, rules)).unwrap_or_default();
    (version, xxhash_rust::xxh3::xxh3_64(&bytes))
}

/// How `m` places streams, as the list after it is held to (`Node::owned_classes_clean`). The
/// config's list, version 0, owns nothing the cluster went by: a node may have taken a plain
/// batch of a class before its config named it.
fn owned_since(m: &Members) -> Rules {
    let owned = match m.version {
        0 => Default::default(),
        _ => m.rules.owned.clone(),
    };
    Rules {
        owned,
        ..m.rules.clone()
    }
}

/// The list before one of version `version`, as the log is to say it: the newer of the one its giver
/// names and the one the node goes by (`own`). None: no list was given before it.
fn newest_before(version: u64, named: Option<Box<Listed>>, own: Listed) -> Option<Box<Listed>> {
    let lists = named.into_iter().chain([Box::new(own)]);
    let given = lists.filter(|l| l.version > 0 && l.version < version);
    given.max_by_key(|l| rank(l.version, &l.nodes, &l.rules))
}

/// The nodes of a list but `gone`.
fn without(nodes: &[Member], gone: u32) -> Vec<Member> {
    nodes.iter().filter(|n| n.id != gone).cloned().collect()
}

/// The command by which the leader has `nodes` for the list `m` it goes by (`Node::replace`).
fn replaces(m: &Members, nodes: Vec<Member>) -> crate::control::Command {
    crate::control::Command::Replace {
        from: m.version,
        nodes,
        rules: m.rules.clone(),
        before: newest_before(m.version + 1, None, m.listed()),
    }
}

/// How long a node asked to give a list tries for the control plane's answer: an election, and
/// an attempt before and after it (`consensus::PATIENCE` each). `leader0-node place` waits longer.
pub(crate) const GIVE: Duration = Duration::from_secs(15);

/// Whether the node holds no batch. One that cannot read what it holds holds something.
fn no_batch<A: Addon>(local: &LocalNode<A>) -> bool {
    (local.store.frontiers(None)).is_ok_and(|f| f.is_empty())
}

/// Whether the node holds no batch and no owner's promise or log.
fn holds_nothing<A: Addon>(local: &LocalNode<A>) -> bool {
    let copies = local.owned.all();
    no_batch(local) && copies.is_ok_and(|c| c.is_empty())
}

/// Whether a node that went by the lists `since`, oldest first, before the one of version `now`
/// that `before` came just before skipped `before`: it is as new as the last of them of an older
/// version than `now` (another of that version says nothing of what came before both), and none of
/// them (by `list_key`: the addresses place no stream, and a node names itself with none). It is
/// every list the node need know of: the others it skipped left it out as this one did
/// (SkippedLists rule `gate`: crates/models/src/skips.rs).
fn skipped(since: &[Listed], before: &Listed, now: u64) -> bool {
    let last = since.iter().rev().find(|l| l.version < now);
    let newer = last.is_some_and(|l| before.version >= l.version);
    newer && since.iter().all(|l| key_of(l) != key_of(before))
}

/// `list_key` of a list.
fn key_of(l: &Listed) -> (u64, u64) {
    list_key(l.version, &l.nodes, &l.rules)
}

/// Which list a node goes by, as `config_agrees` compares two: its version, and its nodes' ids,
/// failure domains and groups and its rules. Not their addresses: a node's config list names itself
/// with none, and two nodes of one config list must compare the same.
fn list_key(version: u64, nodes: &[Member], rules: &Rules) -> (u64, u64) {
    let mut ids: Vec<_> = nodes.iter().map(|n| (n.id, &n.domain, n.group)).collect();
    ids.sort();
    let bytes = serde_json::to_vec(&(ids, rules)).unwrap_or_default();
    (version, xxhash_rust::xxh3::xxh3_64(&bytes))
}

/// Whether the lists a node heard (`heard`, by `list_key`) agree with its own (`mine`) on its
/// config's list of `nodes` (`Node::config_agrees`): none is another, and a majority of the
/// nodes, the node itself among them, go by it.
fn list_agrees(mine: (u64, u64), heard: &[(u64, u64)], nodes: usize) -> bool {
    let same = 1 + heard.iter().filter(|&&l| l == mine).count();
    heard.iter().all(|&l| l == mine) && 2 * same > nodes
}

/// Whether a node that started heard enough of its list to go by (`Node::look`): `heard` of the
/// `of` nodes the list names, and the node itself if it is `on` it, are more than half of them, or
/// the list names none.
fn heard_half(heard: usize, on: bool, of: usize) -> bool {
    of == 0 || 2 * (heard + on as usize) > of
}

/// A node `id` that goes from the list `old` to `new` (nodes, rules) is given no stream it
/// did not hold: it need not look through its peers' logs for one (`Node::adopt_list`).
/// True when the new list leaves the node out (it holds no stream), and when it only adds
/// nodes or groups to a list the node was in and places streams the same way: a node added takes
/// streams and moves none between the others (`placement::props`), and a stream comes to the
/// node's group only if that weighs more than it did, or another less (GroupMove's `flows`,
/// crates/models/src/groups.rs). False whenever unsure.
fn gains_none(id: u32, old: (&[Member], &Rules), new: (&[Member], &Rules)) -> bool {
    let Some(me) = new.0.iter().find(|n| n.id == id) else {
        return true;
    };
    let same = |o: &Member, n: &Member| (n.id, &n.domain, n.group) == (o.id, &o.domain, o.group);
    let kept = |o: &Member| new.0.iter().any(|n| same(o, n));
    let was_in = old.0.iter().any(|n| n.id == id);
    // (the nodes' keys place nothing: not the scheme, which says a list has some)
    let alike = |r: &Rules| {
        let grouped = !r.groups.is_empty();
        let copies = (r.target_copies, r.copies.clone());
        (grouped, r.zones, copies, r.owned.clone())
    };
    // (each group there was is there still: the node's own no heavier, no other lighter)
    let weighs = |o: &Group| {
        let now = new.1.groups.iter().find(|g| g.id == o.id);
        now.is_some_and(|g| match Some(g.id) == me.group {
            true => g.weight <= o.weight,
            false => g.weight >= o.weight,
        })
    };
    let grown = alike(old.1) == alike(new.1) && old.1.groups.iter().all(weighs);
    was_in && grown && old.0.iter().all(kept)
}

/// The node's peers in a list of nodes (itself left out), dialled as its config says: TLS is
/// all or nothing on a node. A peer the node already has keeps its connection.
fn peers_of(cfg: &NodeConfig, nodes: &[Member], have: &[Arc<Peer>]) -> Result<Vec<Arc<Peer>>> {
    let n = nodes.len();
    anyhow::ensure!(
        n <= MAX_NODES,
        "{n} nodes: a cluster has at most {MAX_NODES}"
    );
    let ca = cfg.tls.as_ref().and_then(|t| t.ca.as_deref());
    let mut peers: Vec<Arc<Peer>> = Vec::new();
    for p in nodes {
        anyhow::ensure!(p.id < HANDOFF, "bad node id {}", p.id);
        anyhow::ensure!(
            nodes.iter().filter(|n| n.id == p.id).count() == 1,
            "node id {} is given twice",
            p.id
        );
        if p.id == cfg.id {
            continue;
        }
        let addr: Addr = p.addr.parse()?;
        anyhow::ensure!(
            addr.is_tls() == cfg.tls.is_some(),
            "peer {} is {addr}, and this node {}: both use TLS or neither",
            p.id,
            if cfg.tls.is_some() {
                "serves TLS"
            } else {
                "has no `tls`"
            }
        );
        anyhow::ensure!(
            !addr.is_tls() || ca.is_some(),
            "`tls.ca` is needed to dial peers"
        );
        let old = have.iter().find(|h| h.cfg == *p);
        peers.push(old.cloned().unwrap_or_else(|| {
            Arc::new(Peer {
                cfg: p.clone(),
                addr,
                link: Default::default(),
                connecting: Default::default(),
                used: Default::default(),
                idle: Default::default(),
                down_until: Default::default(),
                replicate: Histogram::new(SECONDS),
                fetched_bytes: AtomicU64::new(0),
                waiting: Default::default(),
            })
        }));
    }
    Ok(peers)
}

/// Refuses a `placement.json`: a node of a release before streams.redb 11 kept its adopted list
/// there, which the release before this one carried into streams.redb. Started without it, the
/// node would go by its config's list.
fn no_placement_file(cfg: &NodeConfig) -> Result<()> {
    let file = cfg.data_dir.join("placement.json");
    anyhow::ensure!(
        !file.try_exists().context("placement.json")?,
        "{}: the list of nodes of a node before streams.redb 11, which this release does not \
         carry: start the node once with the release before this one, which carries it into \
         streams.redb, then with this one",
        file.display()
    );
    Ok(())
}

/// What `decode_placement` reads.
type Placed = (Members, bool, Vec<Listed>, Forgot, Option<Came>);

/// A list the node adopted (`PlacementFile`), whether it has handed off every stream the list
/// took from it, the lists it went by since it last settled, and the nodes it settled without.
fn decode_placement(cfg: &NodeConfig, b: &[u8]) -> Result<Placed> {
    // the format first: a list of another format need not have this one's fields
    #[derive(Deserialize)]
    struct Format {
        format: u8,
    }
    let f: Format = serde_json::from_slice(b)?;
    anyhow::ensure!(
        f.format == PLACEMENT_FORMAT,
        "the placement has format {}: this node reads {PLACEMENT_FORMAT} alone (another release \
         wrote it: start the node with that one)",
        f.format
    );
    let f: PlacementFile = serde_json::from_slice(b)?;
    for l in f
        .since
        .iter()
        .chain(f.forgot.lists.iter().map(|(l, ..)| l))
        .chain(f.before.as_deref())
    {
        l.rules.known().map_err(anyhow::Error::msg)?;
    }
    let mut m = Members::new(cfg, f.version, f.nodes, f.rules, &[])?;
    m.before = f.before;
    Ok((m, f.handed_off, f.since, f.forgot, f.came))
}

/// Of the first of a stream's `lists` (each its nodes' ids) whose nodes among `heard` are
/// too few to have told a delete of every acknowledged batch, which is on two of them: how many
/// must be heard, and how many were (leader0-models `deletes/Counted`).
fn unheard(lists: &[Vec<u32>], heard: &[u32]) -> Option<(usize, usize)> {
    let short = |l: &Vec<u32>| {
        let (of, on) = (l.len(), l.iter().filter(|id| heard.contains(id)).count());
        let need = of - of.min(2) + 1;
        (on < need).then_some((need, on))
    };
    lists.iter().find_map(short)
}

/// The nodes of `stream` by a list of `nodes` placing streams by `rules`, in the order a request
/// for it tries them (`placement::nodes_among`; the Placement model in crates/models/src/mesh_b.rs,
/// and GroupPlace in groups.rs): as many as its class's `copies`, else `target_copies`. Of the list a node goes by
/// (`Node::nodes_of`), and of a list it went by before (`pull_copies`).
fn placed_by(stream: &str, nodes: &[Member], rules: &Rules) -> Vec<u32> {
    let copies = class_of(&rules.copies, stream).map_or(rules.target_copies, |(_, c)| *c);
    crate::placement::nodes_among(stream, nodes, rules, copies as usize)
}

/// How long after a pass that went on past a page that did not read, and took `took`, the next
/// goes on past it: ten times as long, at most a minute (a pass that fetched for an hour does
/// not keep the logs after that page waiting for ten).
fn past_unread_wait(took: Duration) -> Duration {
    (took * 10).min(Duration::from_secs(60))
}

/// `placed_by`, as the list's members.
fn members_on(stream: &str, nodes: &[Member], rules: &Rules) -> Vec<Member> {
    (placed_by(stream, nodes, rules).into_iter())
        .filter_map(|id| nodes.iter().find(|n| n.id == id).cloned())
        .collect()
}

/// The list the node last adopted (in streams.redb, `Db::placement`), else its config's (itself
/// and its peers), whether it has handed off every stream the list took from it, and the lists
/// since it last settled. A placement.json is refused (`no_placement_file`: `leader0-node
/// backup` opens the local node alone, past `Node::open`'s check).
fn members_of<A: Addon>(local: &LocalNode<A>) -> Result<Placed> {
    let cfg = &local.cfg;
    no_placement_file(cfg)?;
    if let Some(b) = local.store.db().placement()? {
        return decode_placement(cfg, &b).context("the placement in streams.redb");
    }
    let me = Member {
        id: cfg.id,
        domain: cfg.domain.clone(),
        addr: String::new(),
        group: None,
    };
    let nodes = std::iter::once(me)
        .chain(cfg.peers.iter().cloned())
        .collect();
    let m = Members::new(cfg, 0, nodes, cfg.rules(), &[])?;
    Ok((m, true, vec![], Forgot::default(), None))
}

/// Why an export of this stopped node (`leader0-node backup`, which a Community node restores)
/// would hold less than the cluster: a list that does not give it every stream (`all_hold`),
/// or a log with a gap repair has not filled. None: it holds every stream whole
/// (`props_export`, features/import.feature).
pub fn short_export<A: Addon>(local: &LocalNode<A>) -> Result<Option<String>> {
    if !members_of(local)?.0.all_hold {
        return Ok(Some(
            "the list of nodes does not give this node every stream: give the nodes one with as \
             many copies as nodes (at most 64), and let it settle"
                .into(),
        ));
    }
    let frontiers = local.store.frontiers(None)?.into_iter();
    let gaps: Vec<_> = frontiers.filter(|f| f.contiguous < f.high).collect();
    Ok(gaps.first().map(|f| {
        format!(
            "{} logs hold batches past a gap repair has not filled (stream {:?}, writer {:?}): \
             let repair run",
            gaps.len(),
            f.log.stream,
            f.log.writer
        )
    }))
}

/// True when this node is a member, every member is in a distinct failure domain, and every
/// stream's target copy count is at least the cluster size, so every member holds every stream.
fn all_hold(me: bool, nodes: &[Member], rules: &Rules) -> bool {
    if !me
        || nodes.len() > rules.target_copies as usize
        || rules.copies.values().any(|&c| (c as usize) < nodes.len())
    {
        return false;
    }
    let mut seen: Vec<&str> = Vec::with_capacity(nodes.len());
    for n in nodes {
        if seen.contains(&n.domain.as_str()) {
            return false;
        }
        seen.push(&n.domain);
    }
    true
}

/// The keys a list gives (`Rules::keys`): each id once, and no key to two ids, or one node could
/// say it is the other.
fn keys_of(rules: &Rules) -> Result<HashMap<u32, [u8; 32]>> {
    let mut keys = HashMap::new();
    for (id, k) in &rules.keys {
        let n = id.parse::<u32>().ok().filter(|n| n.to_string() == *id);
        let n = n.with_context(|| format!("a key of {id:?}, which is no node's id"))?;
        let k = crate::node_key::public(k).with_context(|| format!("node {id}"))?;
        if let Some((other, _)) = keys.iter().find(|(_, v)| **v == k) {
            bail!("nodes {other} and {n} are given one key");
        }
        keys.insert(n, k);
    }
    Ok(keys)
}

impl Members {
    /// The list alone, as one that comes after it names it.
    fn listed(&self) -> Listed {
        Listed {
            version: self.version,
            nodes: self.nodes.clone(),
            rules: self.rules.clone(),
        }
    }

    fn new(
        cfg: &NodeConfig,
        version: u64,
        nodes: Vec<Member>,
        rules: Rules,
        have: &[Arc<Peer>],
    ) -> Result<Members> {
        // (a list says the scheme its rules are of, or it is not one this node can read)
        rules.known().map_err(anyhow::Error::msg)?;
        crate::placement::check(&nodes, &rules).map_err(anyhow::Error::msg)?;
        let keys = keys_of(&rules)?;
        let none = rules.target_copies == 0 || rules.copies.values().any(|&c| c == 0);
        anyhow::ensure!(!none, "a stream on no node: 0 copies");
        // (as many domains as the list has, at most: copies past them ask for them all)
        let most = rules.copies.values().chain([&rules.target_copies]).max();
        let domains: BTreeSet<&str> = nodes.iter().map(|n| n.domain.as_str()).collect();
        anyhow::ensure!(
            domains.len() <= MAX_DOMAINS || most.is_none_or(|&c| c as usize <= MAX_DOMAINS),
            "a stream on more than {MAX_DOMAINS} failure domains: ask for fewer copies"
        );
        // (a class is owned, or not named: a `false` under an owned class would let its
        // streams take plain writes, and lists never drop an owned class)
        anyhow::ensure!(
            rules.owned.values().all(|&o| o),
            "an owned class is named `true`, or not at all"
        );
        let me = nodes.iter().find(|n| n.id == cfg.id);
        let all_hold = all_hold(me.is_some(), &nodes, &rules);
        Ok(Members {
            key: list_key(version, &nodes, &rules),
            ask_key: lists::ask_key(version, &nodes, &rules),
            version,
            placed: Default::default(),
            rules,
            keys,
            domain: me.map_or(&cfg.domain, |n| &n.domain).clone(),
            member: me.is_some(),
            peers: peers_of(cfg, &nodes, have)?,
            nodes,
            all_hold,
            before: None,
        })
    }
}

/// The sequences of a log a peer acknowledged by replicate, under the incarnation this node
/// knew it by when it sent them (RepairSkip, crates/models/src/repairskip.rs): disjoint runs,
/// merged as acks land, in any order (an append's fan-out answers after the append, its replies
/// out of order). Only a run with no hole says the peer holds it (`contiguous_acks`);
/// acknowledgements of another incarnation start it again (`ack_carries_incarnation`: this
/// node's belief at the send is learned from the peer, `Store::peer`, so it is never newer than
/// the incarnation that took the batch).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Acked {
    inc: u64,
    /// `(lo, hi)`: sorted, neither overlapping nor touching.
    runs: Vec<(u64, u64)>,
}

/// The runs an `Acked` keeps (the lowest goes first past it): a hole that stays (a reply lost)
/// splits a log in two, and replies out of order open a few for as long as they are on the way.
const ACKED_RUNS: usize = 16;

/// The batches a repair pass sends a peer again at most (`Node::resend_unconfirmed`): the rest
/// wait for the next pass.
const RESEND_BATCHES: usize = 256;

/// The bytes a repair pass sends a peer again at most, about (`Node::resend_unconfirmed`: the
/// batch that passes it is the last).
const RESEND_BYTES: usize = 64 << 20;

/// How often a repair pass drops the records of streams that left RAM at most
/// (`Node::prune_acked`): a look clones the names of the streams in RAM under the store's lock,
/// which at every pass cost 5% of appends at 50k streams all written; streams leave RAM after
/// minutes idle.
const PRUNE_EVERY_MS: u64 = 30_000;

/// The contested batches a repair pass tries to settle at most (`Node::settle_contested`).
const CONTESTED_PER_PASS: usize = 16;

impl Acked {
    /// The peer, at `inc`, acknowledged `first..end`.
    pub fn record(&mut self, inc: u64, first: u64, end: u64) {
        if self.inc != inc {
            *self = Acked { inc, runs: vec![] };
        }
        let (mut lo, mut hi) = (first, end);
        self.runs.retain(|&(a, b)| {
            let apart = b < lo || a > hi;
            if !apart {
                (lo, hi) = (lo.min(a), hi.max(b));
            }
            apart
        });
        let at = self.runs.partition_point(|r| r.0 < lo);
        self.runs.insert(at, (lo, hi));
        // Limitation: the lowest run goes past ACKED_RUNS, by holes repair names anyway (the
        // newest acks stay; a log named again is the safe side)
        if self.runs.len() > ACKED_RUNS {
            self.runs.remove(0);
        }
    }

    /// Whether the peer, at `inc`, holds every sequence of `lo..hi` (`reset_on_restart`: an
    /// incarnation of the peer other than the one acknowledged says nothing).
    pub fn covers(&self, inc: u64, lo: u64, hi: u64) -> bool {
        self.inc == inc && self.runs.iter().any(|&(a, b)| a <= lo && hi <= b)
    }
}

/// A log's batches a peer has not confirmed: first sequence -> (end, identity, those peers,
/// whether the append's attempts at them are over, whether it was acknowledged).
type Unconfirmed = BTreeMap<u64, (u64, u64, Vec<u32>, bool, bool)>;

/// The ids of the nodes that may count the rate `key` names, in the order they are tried:
/// the list's, sorted and turned by the key, the
/// same at every node that goes by the list.
fn rate_order(nodes: &[Member], key: &str) -> Vec<u32> {
    let mut ids: Vec<u32> = nodes.iter().map(|n| n.id).collect();
    ids.sort_unstable();
    if !ids.is_empty() {
        let first = crate::control::digest(key.as_bytes())[0] as usize % ids.len();
        ids.rotate_left(first);
    }
    ids
}

/// A node of this build's edition (`control::Edition`).
pub type Node = NodeOf<crate::control::Edition>;

/// What a node hands off before it settles.
struct Leaving {
    /// The streams it holds and is no longer a node of.
    streams: BTreeSet<String>,
    /// It settled, or is about to say so: a copy it stores of such a stream now is none.
    settled: bool,
}

/// A node of a cluster: the local node (`local`) and what the cluster adds, of an edition `T`
/// (its tenants, or none: `control::Tenancy`). No `Deref` to it: each call down names `local`
/// (§6.3).
pub struct NodeOf<T: Tenancy> {
    pub local: Arc<LocalNode<T::Addon>>,
    /// What the node keeps of its edition: the entitlement its file allows
    /// (`NodeConfig::entitlement`).
    pub tenancy: T::Local,
    /// The off-site archive of this node's log, and its cold tier (`NodeConfig::object_store`).
    pub archive: Option<crate::archive::Archive>,
    /// The owners of owned streams this node runs for clients (`Kind::Owner`, `owner`).
    pub(crate) owners: crate::owner::Owners<T>,
    /// Requests for a stream this node does not hold, passed to one of the stream's nodes.
    forwarded: AtomicU64,
    /// The connection to each node that carries one client connection's relayed feeds
    /// (`relay_link`), by the client's connection (its meter) and the node.
    relays: parking_lot::Mutex<HashMap<(usize, u32), RelaySlot>>,
    /// Audit records this node appended to their streams as the control plane's leader.
    audited: AtomicU64,
    /// Terms of the control plane's log this node's audit drain saw it lead: counted before
    /// it appends in one, so a node that reads 0 here appended no audit record.
    terms_led: AtomicU64,
    /// Audit records the store refused for good, which this node dropped (`drain_audit`).
    audit_dropped: AtomicU64,
    /// The rates this node counts for the cluster, by key (`admit_rate`). Limitation: one
    /// counter for each key ever asked, kept: bounded by the tenants and tokens, a key a node.
    rates: parking_lot::Mutex<HashMap<String, Arc<Limiter>>>,
    /// The node's copy of the control plane's state, and the log that keeps it (`cfg.control`;
    /// opened with the listeners, since it speaks to the peers).
    pub plane: Arc<PlaneOf<T>>,
    pub consensus: std::sync::OnceLock<Arc<ConsensusOf<T>>>,
    /// The list of nodes the node goes by (`adopt` replaces it; `adopting` orders them).
    members: parking_lot::RwLock<Arc<Members>>,
    /// (tokio's: its holder writes the placement (streams.redb), and a waiter waits off its
    /// worker, which a stalled disk held as long: an earlier change)
    pub(crate) adopting: tokio::sync::Mutex<()>,
    /// Streams the node holds and is no longer a node of: handed off, then given up
    /// (`hand_off`). `look`: the list changed, or the node started before it had handed all of
    /// them off, and its streams are looked through for them.
    leaving: parking_lot::Mutex<Leaving>,
    look: std::sync::atomic::AtomicBool,
    /// The last such look, if it did not read every stream.
    unread: parking_lot::Mutex<crate::store::Unread>,
    /// The placement says every stream the list took from the node is handed off.
    pub(crate) handed_off: std::sync::atomic::AtomicBool,
    /// A repair pass has followed every peer's log under this list with no error: what the
    /// list gave the node is fetched (as far as its peers held it then).
    followed: std::sync::atomic::AtomicBool,
    /// The same, since this start: a node on an empty disk says `followed` before any pass
    /// (it has no list to hand off), and its logs are yet to be filled (`Exporter::filled`).
    /// The list it was under (`Members::key`): a pass that ends as another list is adopted
    /// says nothing of that one.
    filled: parking_lot::Mutex<Option<(u64, u64)>>,
    /// What it follows after a run with write caching before it says that it has all of a stream.
    catch_up: catch_up::CatchUp,
    /// The lists the node went by since it last settled, before the one it goes by
    /// (`PlacementFile::since`).
    since: parking_lot::Mutex<Vec<Listed>>,
    /// The newest it knew of before its own as it last settled, since this start, for a list of the
    /// streams: its nodes may hold what a node that is yet to settle lacks (ListStreams rule `before`).
    /// `Members::before` stands for it after a restart, but for a config's list, which it never is.
    settled_from: parking_lot::Mutex<Option<Listed>>,
    /// The nodes it settled without (`PlacementFile::forgot`; `adopting` orders its writes).
    forgot: parking_lot::Mutex<Forgot>,
    /// How it came to the cluster's lists (`PlacementFile::came`; `adopting` orders its writes).
    came: parking_lot::Mutex<Option<Came>>,
    /// The peers that asked this node for its log since it last forgot them or found them down
    /// (a forgotten one that is back: `Node::meet_forgotten`).
    asked_by: parking_lot::Mutex<Ids>,
    /// It asked its peers' lists since it started (`Node::look`).
    looked: std::sync::atomic::AtomicBool,
    /// The node started with nothing and has not taken every peer's fences (`take_fences`).
    unfenced: std::sync::atomic::AtomicBool,
    /// The peers whose fences it took since, while it is so, each with the nodes its lists since
    /// it settled name (`ControlResp::Fences`), and the list this node went by.
    fences_from: parking_lot::Mutex<(Weak<Members>, fences::Heard)>,
    /// Held while the node takes its peers' fences: one at a time.
    fencing: tokio::sync::Mutex<()>,
    /// The times it asked for them.
    fence_rounds: AtomicU64,
    /// It started on its config's list, and held nothing (`Node::missed`).
    began_empty: bool,
    /// The list each peer said it goes by at this node's last ask (`Node::repair_peer`), by
    /// `list_key`; a peer that did not answer is not here (`Node::config_agrees`).
    peer_lists: parking_lot::Mutex<HashMap<u32, (u64, u64)>>,
    /// The last list each peer answered with, kept while it does not answer: a node that starts
    /// takes no plain write before it goes by the newest list its peers do (Placement rule
    /// `restart_looks`), so a peer down since goes by that one or a newer (`classed`); with
    /// that list's owned classes, which a newer list need not keep.
    peers_newest: parking_lot::Mutex<HashMap<u32, LastList>>,
    /// The list (`list_key`) each peer said it settled under as it last answered.
    settled_by: parking_lot::Mutex<HashMap<u32, (u64, u64)>>,
    /// The peers of the lists since the node settled that its own list leaves out
    /// (`Node::fan_also`), kept so each append does not dial them anew.
    old_peers: parking_lot::Mutex<Vec<Arc<Peer>>>,
    /// It said in its log that it hears no node of its config's list (`Node::repair_pass`).
    said_alone: std::sync::atomic::AtomicBool,
    /// It heard its config's list agree since it started (`Node::config_agrees`; the model's
    /// `agreed`): it is no joiner, and answers by that list with its nodes down.
    agreed: std::sync::atomic::AtomicBool,
    /// When a read last asked the peers' lists again (`Node::look`): once a down mark's time.
    reasked: tokio::sync::Mutex<Option<std::time::Instant>>,
    /// The peer the node's settle last waited for (`leader0_settle_waits_for`).
    settle_waits: parking_lot::Mutex<Option<u32>>,
    /// The nodes its last repair pass and its last hand-off waited for (peers
    /// that did not answer, itself for anything else; `Node::waits`).
    repair_waits: parking_lot::Mutex<Ids>,
    hand_off_waits: parking_lot::Mutex<Ids>,
    /// Streams the node gave up after handing them off.
    released: AtomicU64,
    /// What the controller's probes heard of each peer (`Node::probe`).
    heard: parking_lot::Mutex<HashMap<u32, Heard>>,
    /// Nodes this node, as the control plane's leader, replaced.
    replaced: AtomicU64,
    repair_pass_time: Histogram,
    placement_requests: AtomicU64,
    /// Peers' answers that brought their list whole (`ask_list`).
    lists_pulled: AtomicU64,
    inventory_requests: AtomicU64,
    fetch_requests: AtomicU64,
    inventory_frontiers: AtomicU64,
    dropped_frontiers: AtomicU64,
    repair_lock: tokio::sync::Mutex<()>,
    /// By peer: when a pass next goes on past a page of its log that did not read
    /// (`repair_peer`).
    past_unread: parking_lot::Mutex<HashMap<u32, std::time::Instant>>,
    /// Held while a follow fetches a writer log (`fetch_missing`), by a hash of the log.
    fetching: [tokio::sync::Mutex<()>; 64],
    /// Batches this node accepted that a peer it sent them to has not confirmed, by log and
    /// first sequence: (end sequence, checksum, those peers). A peer confirms by repair's
    /// inventory of its log (`confirm`). By log in order: a pass re-sends from it log by log
    /// (`resend_unconfirmed`), and a hash map's order differed from one run to the next.
    /// Limitation: an entry a batch while a peer is down (~50 bytes); a count per log if long
    /// outages at high batch rates make that matter
    under: parking_lot::Mutex<BTreeMap<LogId, Unconfirmed>>,
    /// Bytes of the batches whose copies go on after their ack (`append_timed`), at most
    /// `inflight_bytes`: with no room, an append waits for its copies before its ack.
    tail: Arc<tokio::sync::Semaphore>,
    /// What each peer acknowledged of a log, by replicate (`Acked`): what a peer's repair
    /// need not be told of (crates/models/src/repairskip.rs). An entry a log of a stream in RAM,
    /// both peers' in it: a stream that leaves RAM drops its logs' within `PRUNE_EVERY_MS`
    /// (`prune_acked`).
    acked: parking_lot::Mutex<HashMap<LogId, Vec<(u32, Acked)>>>,
    /// When `prune_acked` last looked (ms; 0: not yet).
    pruned_ms: AtomicU64,
    /// Streams this node gave up (`Store::release`), in its `asker`.
    gave_up: AtomicU64,
    /// Batches a repair pass sent a peer again (`resend_unconfirmed`,
    /// `leader0_repair_resent_total`).
    resent: AtomicU64,
    /// Where the next repair pass starts in the contested set (`settle_contested`).
    contested_from: AtomicUsize,
    /// The last log each peer's resend reached (`Node::resend_unconfirmed`): the next begins
    /// after it.
    resend_after: parking_lot::Mutex<HashMap<u32, LogId>>,
    /// Each peer's `asker`, as its last inventory request said (`Node::asker_of`).
    askers: parking_lot::Mutex<HashMap<u32, u64>>,
}

impl<T: Tenancy> NodeOf<T> {
    /// `Consensus::diagnosis`, and what `leader0_control_confirm_age_seconds` is read from
    /// (the last question a leader answered, or the node's start): None without a control plane.
    pub fn control_diagnosis(&self) -> Option<String> {
        let asked = self.plane.asked().map(|at| crate::clock::tokio_now() - at);
        let started = crate::clock::elapsed(self.local.started);
        let said = |c: &Arc<ConsensusOf<T>>| c.diagnosis();
        let said = self.consensus.get().map(said);
        said.map(|c| format!("{c} confirmed {asked:?} ago, started {started:?} ago"))
    }
}

/// the Audit model's Drain: the drains of the records a pass stored (`Node::drain_audit`), each
/// once its append was acknowledged. Err: the first not drained, and why.
async fn propose_drains<T: Tenancy>(c: &ConsensusOf<T>, stored: Vec<(String, u64)>) -> Result<()> {
    let mut first = None;
    for (tenant, seq) in stored {
        // (a drain is never refused: it applies to a record that is gone too)
        let drained = crate::control::Command::Drained { tenant, seq };
        let drained = c
            .propose(drained)
            .await
            .and_then(|r| r.map_err(anyhow::Error::msg));
        if let Err(e) = drained {
            first.get_or_insert(e);
        }
    }
    first.map_or(Ok(()), Err)
}

/// How often the control plane's leader looks for audit records to append (`drain_audit`).
const AUDIT_MS: u64 = 250;

/// One page of a list from the pages its nodes gave, each a node's first names in order and
/// whether it has more: the names every node is known to have named or not, in order, at most
/// `limit`, and whether there are more. A node that has more has said nothing of the names
/// after its last, so the page ends at the first such last name: paging from there asks it
/// again, and no name is passed over or given twice.
fn merge_pages(pages: Vec<(Vec<String>, bool)>, limit: usize) -> (Vec<String>, bool) {
    let known_to = (pages.iter().filter(|p| p.1))
        .filter_map(|p| p.0.last())
        .min()
        .cloned();
    let names: std::collections::BTreeSet<String> = (pages.into_iter())
        .flat_map(|p| p.0)
        .filter(|n| known_to.as_ref().is_none_or(|k| n <= k))
        .collect();
    let more = known_to.is_some() || names.len() > limit;
    (names.into_iter().take(limit).collect(), more)
}

/// Logs an inventory page names: a page is served, and read, on the thread that serves appends,
/// with no break, and its work is a frontier per log it names, so it names few (at 50k streams a
/// page of 16k records named 16k logs and held appends back:
/// `an_inventory_page_is_short_and_the_pages_name_every_log`).
/// Limitation: more round trips for a node far behind; a page of its own off the runtime if that
/// catch-up shows.
const INVENTORY_PAGE: usize = 256;

/// Logs a page names on a node of at most this many streams, where a page of
/// `INVENTORY_RECORDS` names each of them once: cut at 256, a page names ~256 logs of ~300
/// records at 1k streams, a frontier per record, where 16k-record pages had named ~1k, and 1k
/// streams lost ~11% of their throughput
/// (`an_inventory_of_1k_streams_names_each_once_not_a_frontier_per_record`). On a node of more,
/// a page this long saves nothing and stalls longer (p99 at 10k and 50k streams).
const INVENTORY_FEW: usize = 1024;

/// Records of a peer's log per inventory request.
const INVENTORY_RECORDS: u32 = 16 << 10;

/// One request to a peer and its answer, for the control plane's log.
struct PeerWire<T: Tenancy>(std::sync::Weak<NodeOf<T>>);

impl<T: Tenancy> crate::consensus::Wire for PeerWire<T> {
    fn send(
        &self,
        to: u64,
        msg: Bytes,
        within: Option<Duration>,
    ) -> futures::future::BoxFuture<'static, Result<Bytes>> {
        let node = self.0.upgrade();
        Box::pin(async move {
            let node = node.context("the node is gone")?;
            let peer = (node.members().peers.iter())
                .find(|p| p.cfg.id as u64 == to)
                .cloned();
            let peer = peer.context("no such peer")?;
            // (never one a frame cannot carry: its receiver would drop the connection, and
            // replication's requests on it)
            let fits = msg.len() + 64 <= crate::proto::MAX_FRAME_BYTES;
            anyhow::ensure!(fits, "{} bytes do not fit a frame", msg.len());
            let f = node.peer_raw_within(&peer, Kind::Raft, msg, within).await?;
            anyhow::ensure!(f.kind == Kind::Raft, "{}", String::from_utf8_lossy(&f.body));
            Ok(f.body)
        })
    }
}

impl<T: Tenancy> NodeOf<T> {
    pub async fn open(cfg: NodeConfig) -> Result<Arc<Self>> {
        Self::open_with(cfg, Arc::default()).await
    }

    /// `open`, saying in `rec` how far its recovery is (and in the log, as it goes).
    pub async fn open_with(cfg: NodeConfig, rec: Arc<Recovery>) -> Result<Arc<Self>> {
        let enterprise = cfg!(feature = "enterprise");
        // (before anything is written: what the local node checks first, then the cluster's
        // config and files, read only)
        edition(&cfg, enterprise)?;
        // (the store's passes are the archive's: the first fresh node of each stream puts it)
        let mut archive = (cfg.object_store.as_ref())
            .map(crate::archive::Archive::open)
            .transpose()?;
        #[cfg(feature = "export")]
        anyhow::ensure!(
            cfg.export.is_none() || archive.is_some() || cfg.peers.is_empty(),
            "export on a cluster: its streams' exporters are their archivers, by the \
             object_store's heartbeats; set object_store"
        );
        // TLS is all or nothing on a node: it serves it and dials every peer with it, checked
        // against a CA; a mix would send the peers' token and the events in the clear one way
        let ca = cfg.tls.as_ref().and_then(|t| t.ca.as_deref());
        if let Some(ca) = ca {
            crate::transport::trust(ca)?;
        }
        for p in &cfg.peers {
            anyhow::ensure!(p.id != cfg.id, "bad peer id {}", p.id);
        }
        no_placement_file(&cfg)?;
        let local = LocalNode::<T::Addon>::open_with_as(cfg, rec, enterprise).await?;
        if let Some(a) = archive.as_mut() {
            a.share(
                local
                    .uploader
                    .as_ref()
                    .and_then(|u| u.packer.uploads.clone()),
            );
        }
        // (a node that holds nothing and adopted no list has no list it could be stale on to
        // answer by: it looked; one that restarts with what it held asks its peers first,
        // `restart_looks`. Its config's list naming streams it lacks is a joiner's window,
        // MC_move_join, closed by a read that says its list's version)
        // A node whose config names peers asks them all the same, before its first
        // acknowledgement: an operator's list may make a class owned that its config does not,
        // and one wiped and back would take a plain write of it by its config's list (OwnedWriter
        // rule `restart_looks`, `MC_owned_writer_class_wiped_fresh`). Till enough of them answer
        // (`heard_half`) it acknowledges nothing.
        let unlisted = local.store.db().placement()?.is_none();
        let began_empty = unlisted && holds_nothing(&local);
        let fresh = unlisted && no_batch(&local) && local.cfg.peers.is_empty();
        // (one on a new disk may have held a stream's fence and lost it with the disk before)
        // (with no peer to ask, it waits for none while it runs, nor once a list gives it some.
        // Its mark stays: started again with peers in its config, it asks them)
        let unfenced = local.store.db().unfenced()? && !fresh;
        let (members, handed_off, since, forgot, came) = members_of(&local)?;
        // the deletes the log still holds: their chunks in the archive, by the pass that looks
        // at everything first
        let deletes = match archive.is_some() {
            true => local.store.deletes()?,
            false => vec![],
        };
        let node = Arc::new(NodeOf {
            tenancy: T::open(&local.cfg)?,
            archive,
            forwarded: AtomicU64::new(0),
            owners: Default::default(),
            relays: Default::default(),
            audited: AtomicU64::new(0),
            terms_led: AtomicU64::new(0),
            audit_dropped: AtomicU64::new(0),
            rates: Default::default(),
            plane: Default::default(),
            consensus: Default::default(),
            members: parking_lot::RwLock::new(Arc::new(members)),
            since: parking_lot::Mutex::new(since),
            settled_from: Default::default(),
            forgot: parking_lot::Mutex::new(forgot),
            came: parking_lot::Mutex::new(came),
            asked_by: Default::default(),
            adopting: Default::default(),
            leaving: parking_lot::Mutex::new(Leaving {
                streams: Default::default(),
                settled: handed_off,
            }),
            look: std::sync::atomic::AtomicBool::new(!handed_off),
            unread: Default::default(),
            handed_off: std::sync::atomic::AtomicBool::new(handed_off),
            followed: std::sync::atomic::AtomicBool::new(handed_off),
            filled: Default::default(),
            catch_up: catch_up::CatchUp::new((local.wal.stats.was_caching).load(Ordering::Relaxed)),
            looked: std::sync::atomic::AtomicBool::new(fresh),
            unfenced: std::sync::atomic::AtomicBool::new(unfenced),
            fences_from: Default::default(),
            fencing: Default::default(),
            fence_rounds: Default::default(),
            began_empty,
            peer_lists: Default::default(),
            peers_newest: Default::default(),
            settled_by: Default::default(),
            old_peers: Default::default(),
            said_alone: Default::default(),
            agreed: Default::default(),
            reasked: Default::default(),
            settle_waits: parking_lot::Mutex::new(None),
            // (itself, till its passes say whom else)
            repair_waits: parking_lot::Mutex::new(Ids::from([local.cfg.id])),
            hand_off_waits: parking_lot::Mutex::new(Ids::from([local.cfg.id])),
            released: AtomicU64::new(0),
            heard: Default::default(),
            replaced: AtomicU64::new(0),
            repair_pass_time: Histogram::new(SECONDS),
            placement_requests: Default::default(),
            lists_pulled: Default::default(),
            inventory_requests: Default::default(),
            fetch_requests: Default::default(),
            inventory_frontiers: Default::default(),
            dropped_frontiers: Default::default(),
            repair_lock: Default::default(),
            past_unread: Default::default(),
            fetching: std::array::from_fn(|_| Default::default()),
            under: Default::default(),
            tail: Arc::new(tokio::sync::Semaphore::new(
                (local.cfg.inflight_bytes).min(tokio::sync::Semaphore::MAX_PERMITS),
            )),
            acked: Default::default(),
            pruned_ms: AtomicU64::new(0),
            gave_up: AtomicU64::new(0),
            resent: AtomicU64::new(0),
            contested_from: AtomicUsize::new(0),
            resend_after: Default::default(),
            askers: Default::default(),
            local,
        });
        let ext: std::sync::Weak<dyn ext::Ext> = Arc::downgrade(&node) as _;
        let _ = node.local.ext.set(ext);
        if node.catch_up.behind() {
            tracing::warn!(
                "its last run wrote with write caching (flush_delay_ms): it tells no reader that \
                 it has all of a stream till it followed the stream's other nodes"
            );
        }
        // a list adopted and not yet followed to the end (the node stopped on the way): its
        // peers' logs are followed from their start again, as when it was adopted
        if !handed_off {
            node.local.store.forget_peers();
        }
        if let Some(a) = &node.archive {
            // (counted from this start: one that was followed before is done with at the first
            // look at everything)
            let started = crate::store::now_ms();
            for (stream, _, at) in &deletes {
                a.note_deleted(stream, (*at).max(started));
            }
        }
        // a cluster's export follows the archive: a stream's archiver exports it, to its
        // tenant's table (a node alone exports to its one table, as a Core node does)
        #[cfg(feature = "export")]
        if let Some(x) = &node.local.exporter
            && !node.local.cfg.peers.is_empty()
        {
            let weak = Arc::downgrade(&node);
            let route = move |s: &str| weak.upgrade()?.export_route(s);
            _ = x.route.set(Box::new(route));
            let weak = Arc::downgrade(&node);
            let filled =
                move || (weak.upgrade()).is_some_and(|n| *n.filled.lock() == Some(n.members().key));
            _ = x.filled.set(Box::new(filled));
        }
        Ok(node)
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// Opens the node and its listeners. The metrics port answers from before the recovery:
    /// `/live` that the node is alive, everything else that it is not serving yet, both with
    /// how far the recovery is (docs/ARCHITECTURE.md, "Recovery").
    pub async fn start(cfg: NodeConfig) -> Result<Arc<Self>> {
        let rec = Arc::<Recovery>::default();
        let early = match cfg.listen_metrics {
            Some(addr) => Some(Recovering::listen(addr, rec.clone())?),
            None => None,
        };
        let opened = Self::open_with(cfg, rec).await;
        // the same listener: a probe that connects meanwhile waits for the node's answer
        let metrics = early.map(Recovering::stop);
        let node = opened?;
        node.listen(metrics).await?;
        Ok(node)
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// Opens the node and serves until its storage faults (`Ok(false)`: the process exits 70,
    /// so that it restarts and recovers) or `stop` completes, polled first once the node
    /// serves (SIGTERM: it drains, `Ok(true)`, or false if the drain's sync failed). An error:
    /// the node did not open.
    pub async fn run<F: std::future::Future<Output = ()>>(
        cfg: NodeConfig,
        stop: impl FnOnce(Arc<std::sync::atomic::AtomicBool>) -> F,
    ) -> Result<bool> {
        let node = Self::start(cfg).await?;
        // (given the WAL's fault flag: a drain cut at its deadline says whether it faulted)
        let stop = stop(node.local.wal.fatal.clone());
        let n = node.clone();
        tokio::spawn(async move {
            let every = Duration::from_millis(n.local.cfg.repair_interval_ms.max(50));
            loop {
                tokio::time::sleep(every).await;
                n.repair_step().await;
            }
        });
        node.spawn_controller();
        tokio::select! {
            _ = node.local.until_fault() => Ok(false),
            _ = stop => {
                let drained = node.drain().await;
                let fault = |e: &anyhow::Error| tracing::error!("the drain's sync failed: {e:#}");
                Ok(drained.inspect_err(fault).is_ok())
            }
        }
    }

    /// A step of `run`'s repair loop: a repair pass, then the hand-off of what the node holds
    /// of streams no longer its own. How many batches the pass pulled.
    pub async fn repair_step(self: &Arc<Self>) -> u64 {
        // (a fenced node changes nothing on disk until it restarts, a hand-off neither:
        // `LocalNode::is_fatal`)
        if self.local.is_fatal() {
            return 0;
        }
        let (fetched, _) = self.repair_pass().await;
        if fetched > 0 {
            tracing::info!(fetched, "repair pulled missing batches");
        }
        self.hand_off().await;
        fetched
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// The nodes that take a copy of a record of the node's own: itself and its targets.
    fn copies(&self) -> u8 {
        (1 + self.targets(POSITIONS).len()) as u8
    }

    /// The copies the node's own records (reader positions, deletes) are acknowledged at.
    fn majority(&self) -> u8 {
        self.copies().min(2)
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// Each of `peers`' answers to `qs`, all the peers asked at once and each its questions in
    /// order, up to the first it refuses or does not answer. A peer that takes no dial in a third of
    /// `rpc_timeout_ms` counts as one that is down (a frozen one takes none; its dial goes on,
    /// and marks it so): the client of a request that asks them all waits about one timeout.
    /// Limitation: the link to a node that only another's list names (`peer_at`) lasts one list of the
    /// streams, so one that takes longer than that to dial is silent each time, till that node
    /// settles; keep those links if it shows.
    async fn ask_peers(
        self: &Arc<Self>,
        peers: &[Arc<Peer>],
        qs: &[Control],
    ) -> Vec<Vec<ControlResp>> {
        let third = Duration::from_millis(self.local.cfg.rpc_timeout_ms) / 3;
        let ask = |p: &Arc<Peer>| {
            let (node, to, peer) = (self.clone(), p.clone(), p.clone());
            async move {
                let dial = tokio::spawn(async move { node.peer_client(&to).await.is_ok() });
                let mut said = vec![];
                if !matches!(tokio::time::timeout(third, dial).await, Ok(Ok(true))) {
                    return said;
                }
                for q in qs {
                    let r = self.peer_control(&peer, q).await;
                    match r.ok().and_then(|f| serde_json::from_slice(&f.body).ok()) {
                        Some(r) => said.push(r),
                        None => break,
                    }
                }
                said
            }
        };
        futures::future::join_all(peers.iter().map(ask)).await
    }

    /// `LocalNode::delete_stream` on the cluster: every node is asked for the stream's
    /// writers, and the delete is durable on two of its nodes (one, if it has one) and on
    /// every one that answered, of those it is leaving too, before this returns: but for one
    /// that takes longer than a timeout to store it.
    pub async fn delete_stream(self: &Arc<Self>, stream: &str) -> Result<u64> {
        Self::delete_as(self, stream, None).await
    }

    /// `delete_stream`, fenced at the owner epoch `owner` if one is named
    /// (`Control::DeleteOwned`): refused, deleting nothing, if this node or a peer that
    /// answers promised a newer owner. A takeover that finishes before the delete asks the
    /// peers was promised by a majority, of which one answers; one that promises after is
    /// read with the writers and deleted with the stream (owned::Copy, `delete_refuses`).
    pub async fn delete_as(self: &Arc<Self>, stream: &str, owner: Option<u64>) -> Result<u64> {
        let mut fences = vec![self.local.owned_fence(stream)?];
        leader0_node::node::fenced(owner, &fences)?;
        let mut epochs = self.local.delete_writers(stream).await?;
        let end = |stream: &str| Control::CursorAt {
            stream: stream.into(),
            time_ms: u64::MAX,
            settled: false,
        };
        // (a client's delete is served by one of the stream's nodes: `serve`)
        let peers = self.holders(stream);
        let n = peers.len() + 1;
        let mut heard = vec![self.local.cfg.id];
        let own = self.owner_lists(stream).into_iter();
        let mut lists: Vec<Vec<u32>> = own.map(|l| l.1).collect();
        // every peer is asked, and the stream's nodes are counted by each list since this node
        // settled (leader0-models `deletes/Counted`, rule EachList), and by those the answers
        // name (rule Named: this node may be new, and never went by one): while the stream moves
        // (`hand_off`), a node that is leaving it may hold writers its new nodes do not yet.
        // And for the owner epochs it promised, after its writers: an owner taking over is
        // deleted too, with no batch written yet (owned::Copy, rule delete_refuses)
        let owned = Control::Owned {
            stream: stream.into(),
        };
        let mut all = self.members().peers.clone();
        // (one the cluster's list names no more)
        all.extend(self.fan_also(stream, &all));
        // (nor of the one before a node that came with nothing: `earlier` counts by it)
        let came = self.came.lock().clone();
        let before = came.filter(|c| c.settled.is_none()).and_then(|c| c.before);
        all.extend(self.fan_by(stream, before.as_slice(), &all));
        let answers = self.ask_peers(&all, &[end(stream), owned]).await;
        for (p, said) in all.iter().zip(answers) {
            for r in said {
                match r {
                    // (0: no owner was promised, and the copy names no epoch: a stream that
                    // holds nothing is not deleted). Its last answer: heard only now (rule
                    // BothAnswers)
                    ControlResp::Copy {
                        fence, lists: l, ..
                    } => {
                        lists.extend(l);
                        epochs.extend((fence > 0).then_some(fence));
                        fences.push(fence);
                        heard.push(p.cfg.id);
                    }
                    r => epochs.extend(r.cursor().iter().flatten().map(|x| x.1)),
                }
            }
        }
        // (again, after the answers: a node leaving the stream may have handed this one what it
        // held, and answered once it let go of it: rule Again)
        let held = self.local.store.cursor_at(stream, u64::MAX)?;
        epochs.extend(held.keys().map(|l| l.epoch));
        let fence = self.local.owned_fence(stream)?;
        epochs.extend((fence > 0).then_some(fence));
        fences.push(fence);
        leader0_node::node::fenced(owner, &fences)?;
        if let Some((need, on)) = unheard(&lists, &heard) {
            bail!("a delete of {stream:?} asks {need} nodes for its writers: {on} answered");
        }
        let Some((epoch, at, b)) = self.local.delete_record(stream, &epochs)? else {
            return Ok(0);
        };
        // each node that answered, of those the stream is on or is leaving (it serves readers till
        // it settles), has applied the delete when this returns, unless it takes longer than a
        // timeout to store it. One that did not answer is sent it and not waited for: a tenant
        // waits about one timeout for all of this. Repair brings it to every other (the record
        // is the nodes' own: on every node)
        let me = self.local.cfg.id;
        let now: Vec<u32> = (peers.iter().map(|p| p.cfg.id)).chain([me]).collect();
        let leaving = all.into_iter().filter(|p| {
            let on = |ids: &Vec<u32>| ids.contains(&p.cfg.id);
            !on(&now) && on(&heard) && lists.iter().any(on)
        });
        let leaving: Vec<Arc<Peer>> = leaving.collect();
        let ids = (peers.iter().chain(&leaving).map(|p| p.cfg.id)).chain([me]);
        let waits = ids.filter(|id| heard.contains(id)).collect();
        let t = crate::clock::now();
        let ack = self
            .append_waiting(n.min(2) as u8, waits, b, peers, leaving)
            .await;
        self.local.appended(&ack, t);
        // (durable on two of its nodes now: one that leaves is no copy for long)
        let on = ack.nodes.iter().filter(|id| now.contains(id)).count();
        anyhow::ensure!(on >= n.min(2), "delete not acknowledged: {ack:?}");
        // (and by the lists this node goes by now: the nodes of one it took since the record was
        // sent may have settled without it, and serve the stream. `deletes/Recorded`, rules AtAck
        // and Since)
        for (_, l) in self.owner_lists(stream) {
            let on = l.iter().filter(|id| ack.nodes.contains(id)).count();
            anyhow::ensure!(
                on >= l.len().min(2),
                "delete not acknowledged by the stream's nodes {l:?}, though its record is stored \
                 and may still take effect: {ack:?}"
            );
        }
        self.local.deleted(stream, epoch, at);
        Ok(epoch)
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// One pass of the off-site archive (`Archive::pass`): this node's log, and the control
    /// plane's state if this node's copy is confirmed within the lease. Nothing waits for it.
    pub async fn archive_pass(&self) -> Result<()> {
        // (a fenced node archives nothing: its puts and deletes wait for its restart)
        let Some(archive) = self.archive.as_ref().filter(|_| !self.local.is_fatal()) else {
            return Ok(());
        };
        archive.pass(self).await
    }

    /// Where this node exports `stream` to (`leader0_node::export::Route`): its tenant's scope
    /// (`_`: none), while this node is its archiver by the last look of its destination
    /// (`Dest::first`); None otherwise, and for a stream that goes to no destination (a node's
    /// own). A deleted tenant's streams go to its table, by the default destination's archiver,
    /// as deleted (true): the table is emptied, as the archive's packs of it are.
    #[cfg(feature = "export")]
    pub(crate) fn export_route(&self, stream: &str) -> Option<(String, bool)> {
        let tenant = crate::archive::scope(stream);
        let deleted = tenant != "_" && self.plane.state().is_deleted(tenant);
        let dest = match deleted {
            true => crate::archive::DEFAULT.to_string(),
            false => self.archive_dest(stream).filter(|d| !d.is_empty())?,
        };
        let d = self.archive.as_ref()?.dests.get(&dest)?;
        let first = d.first(self.local.cfg.id, &self.archive_list(stream));
        first.then(|| (tenant.to_string(), deleted))
    }

    /// The nodes of a stream in the order of its list: the first of them whose heartbeat
    /// in the archive is fresh archives it (`Dest::pass`).
    pub fn archive_list(&self, stream: &str) -> Vec<u32> {
        self.nodes_of(stream)
    }

    /// The archive's destination for a stream, by name: its tenant's (`Command::SetArchive`),
    /// or the default. None: this node cannot say yet (it has confirmed no copy of the
    /// tenants since it started), and the stream waits: a tenant's batches never go to
    /// another destination than its own. A node's own streams, and a deleted tenant's, go
    /// to none (`""`).
    pub(crate) fn archive_dest(&self, stream: &str) -> Option<String> {
        if stream.starts_with("__") {
            return Some(String::new());
        }
        let default = || Some(crate::archive::DEFAULT.to_string());
        match crate::archive::scope(stream) {
            "_" => default(),
            _ if !self.local.cfg.control => default(),
            _ if self.plane.asked().is_none() => None,
            tenant if self.plane.state().is_deleted(tenant) => Some(String::new()),
            tenant => (self.plane.state().archive_of(tenant))
                .map(String::from)
                .or_else(default),
        }
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// Whether what the stream is kept by is not known yet: the node keeps the control plane,
    /// the stream may be a tenant's (`<id>/...`, and the config has no class for it), and the
    /// node has confirmed no copy of the tenants since it started. Until it has, it answers
    /// nothing about the stream that a client asks (`allow`, `serve_write`) and trims nothing
    /// of it (`class` is None): taken for a stream with no class, it would store what an
    /// arena class refuses and serve what an age limit has ended.
    ///
    /// Once the node has a copy, it goes by it however old (`class`): a class is not
    /// lease-gated as a key is. A node cut off from the leader keeps the last class it
    /// learnt, as a node keeps a class of its config file until it is restarted. The
    /// dangerous direction is trimming by an age limit an operator has since raised, on a
    /// node that cannot learn of it; refusing a tenant's every append on every node that
    /// lost the leader for a lease would be the outage instead, and the limit raised takes
    /// effect there when the node is back, as it does everywhere a quarter of a lease late.
    fn class_unknown(&self, stream: &str) -> bool {
        // (a tenant's streams are `<its id>/...`: no other name can have a tenant's class)
        let tenants = |s: &str| {
            s.split_once('/')
                .is_some_and(|(id, _)| crate::control::is_id(id))
        };
        self.local.cfg.control
            && tenants(stream)
            && self.plane.asked().is_none()
            && self.local.cfg.stream(stream).is_none()
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// Opens the control plane's log and keeps this node's copy of its state confirmed
    /// (the KeyLease model in crates/models/src/control.rs: a question to the leader every quarter of a lease).
    async fn open_control(self: &Arc<Self>) -> Result<()> {
        // (the config's list and this node: a cluster's first start, which names the voters, is
        // of the nodes every config names)
        let cfg = &self.local.cfg;
        let me = (cfg.id, &*cfg.domain);
        let nodes: Vec<(u64, &str)> = (cfg.peers.iter().map(|p| (p.id, &*p.domain)))
            .chain([me])
            .map(|(id, d)| (id as u64, d))
            .collect();
        let voters = crate::consensus::voter_set(&nodes, cfg.control_voters);
        let cfg = crate::consensus::Config {
            id: self.local.cfg.id as u64,
            dir: self.local.cfg.data_dir.join("control"),
            voters,
            nodes: nodes.iter().map(|n| n.0).collect(),
            listed: {
                let node = Arc::downgrade(self);
                Arc::new(move || {
                    let list = node.upgrade()?.members();
                    Some(list.nodes.iter().map(|m| m.id as u64).collect())
                })
            },
            heartbeat_ms: self.local.cfg.control_heartbeat_ms,
            election_ms: self.local.cfg.control_election_ms,
            hold_commit: self.local.cfg.hold_control_commit.clone(),
        };
        let wire = Arc::new(PeerWire(Arc::downgrade(self)));
        self.plane.fence_with(self.local.fence());
        let c = ConsensusOf::open(cfg, wire, self.plane.clone()).await?;
        let _ = self.consensus.set(c.clone());
        // (on every node, audit or not: a leader drains what any node recorded)
        let (node, leader) = (Arc::downgrade(self), c.clone());
        tokio::spawn(async move {
            // (said when it changes, not every pass)
            let (mut waits, mut counted) = (false, None);
            // the drains of what a pass stored, proposed beside the passes: each waits for
            // the control plane's commit (up to `consensus::PATIENCE` on a slow disk), and a
            // record pending meanwhile is appended by the next pass, not after them
            let mut drains: Option<tokio::task::JoinHandle<Result<()>>> = None;
            while let Some(node) = node.upgrade() {
                // (a term counted before the first append in it: a node whose
                // `leader0_control_terms_led_total` is 0 appended no audit record)
                let term = leader.led_term();
                if term.is_some_and(|t| counted != Some(t)) {
                    node.terms_led.fetch_add(1, Ordering::Relaxed);
                    counted = term;
                }
                let pending = !leader.state().pending().is_empty();
                if pending && term.is_some() {
                    let (stored, mut drained) = node.drain_audit(&leader).await;
                    if drains.as_ref().is_none_or(|d| d.is_finished()) {
                        // (the drains before, done: said with this pass)
                        if let Some(d) = drains.take()
                            && let Ok(Err(e)) = d.await
                        {
                            drained = drained.and(Err(e));
                        }
                        let leader = leader.clone();
                        drains = Some(tokio::spawn(async move {
                            propose_drains(&leader, stored).await
                        }));
                    }
                    match (&drained, waits) {
                        (Err(e), false) => tracing::warn!("the audit log waits: {e:#}"),
                        (Ok(()), true) => tracing::info!("the audit log is stored again"),
                        _ => {}
                    }
                    waits = drained.is_err();
                }
                drop(node);
                tokio::time::sleep(Duration::from_millis(AUDIT_MS)).await;
            }
        });
        let node = Arc::downgrade(self);
        let grace = self
            .local
            .cfg
            .replace_voters_after_ms
            .map(Duration::from_millis);
        tokio::spawn(async move {
            // (said when it changes, not every quarter of a lease: `/metrics` has how long)
            let mut answered = true;
            let mut reconciling: Option<tokio::task::JoinHandle<()>> = None;
            while node.strong_count() > 0 {
                let confirmed = c.confirm().await;
                match (&confirmed, answered) {
                    (Err(e), true) => tracing::warn!(
                        "the control plane does not answer (no leader in reach, or this \
                         node's log has failed): it takes no tenant's key a lease after its \
                         last confirmation, until it is answered again: {e:#}"
                    ),
                    (Ok(()), false) => tracing::info!("the control plane answers again"),
                    _ => {}
                }
                answered = confirmed.is_ok();
                // (the leader adds the list's nodes the log lacks as learners, and removes
                // the learners the list leaves out: `Consensus::reconcile`. Only once confirmed,
                // and in a task of its own, one at a time: a change that waits on the voters
                // holds up no confirmation. One refused, or given up, is made by a later pass)
                // (and first the node goes by the list the log gives: a node of any list,
                // whether or not it is handed one, `go_by_log`; if the setting is on)
                let idle = reconciling.as_ref().is_none_or(|r| r.is_finished());
                if answered && idle {
                    let (c, node) = (c.clone(), node.clone());
                    reconciling = Some(tokio::spawn(async move {
                        let Some(node) = node.upgrade() else { return };
                        if node.lists_logged().is_some() {
                            node.go_by_log().await;
                        }
                        let m = node.members();
                        drop(node); // (a change that waits on the voters holds up no shutdown)
                        let nodes = m.nodes.iter().map(|m| m.id as u64).collect();
                        // (version 0 is this node's own config: an operator's list may be newer)
                        let _ = c.reconcile(&nodes, m.version > 0).await;
                        let Some(grace) = grace else { return };
                        let list = (m.nodes.iter())
                            .map(|m| (m.id as u64, m.domain.clone()))
                            .collect();
                        let swap = c.replace_voter(&list, m.version > 0, grace).await;
                        let _ = swap.inspect_err(|e| tracing::warn!("no voter is replaced: {e:#}"));
                    }));
                }
                tokio::time::sleep(Duration::from_millis(crate::control::CONFIRM_MS)).await;
            }
            c.shutdown().await;
        });
        Ok(())
    }

    /// `c` as the control plane is sent it: recorded in its tenant's audit stream with the
    /// time it was asked, on a node that keeps the audit log.
    pub fn logged(&self, c: crate::control::Command) -> crate::control::Command {
        // (a command about no tenant, a list of nodes, is in no tenant's audit log)
        match self.local.cfg.audit && c.tenant().is_some() {
            true => crate::control::Command::Logged {
                at_ms: crate::store::now_ms(),
                command: Box::new(c),
            },
            false => c,
        }
    }

    /// the Audit model's Record, on the leader: each pending audit record appended to its tenant's
    /// stream; what it returns is stored, and its drain is proposed beside the passes
    /// (`propose_drains`). A record sent again (this node, or the next leader, did not see its
    /// drain committed) is the same batch, and stored once. A tenant's records go in order;
    /// one that cannot be stored now (its stream's nodes are down) holds up that tenant's alone
    /// until the next pass (Skip). One stored whose drain does not commit holds up none
    /// (the Audit model, `NoWaitOnStored`): no drain is waited for here. Err: the first that waits,
    /// and why.
    async fn drain_audit(self: &Arc<Self>, c: &ConsensusOf<T>) -> (Vec<(String, u64)>, Result<()>) {
        let state = c.state();
        let (mut waits, mut first, mut stored) = (HashSet::new(), None, vec![]);
        for p in state.pending() {
            if waits.contains(&p.tenant) {
                continue;
            }
            match self.audit_one(p).await {
                Ok(()) => stored.push((p.tenant.clone(), p.seq)),
                Err(e) => {
                    waits.insert(p.tenant.clone());
                    first.get_or_insert(e);
                }
            }
        }
        (stored, first.map_or(Ok(()), Err))
    }

    /// One pending audit record: stored, or refused by the store for good (other bytes under
    /// its identity, a floor above its epoch), which is dropped, counted and logged rather
    /// than retried in front of the others. Its drain is the caller's.
    async fn audit_one(self: &Arc<Self>, p: &crate::control::Pending) -> Result<()> {
        {
            let (b, stream) = (
                crate::control::audit_batch(p)?,
                crate::control::audit_stream(&p.tenant),
            );
            // (as many as the stream's placement holds: a tenant kept on one copy, one)
            let copies = self
                .majority()
                .min(self.nodes_of(&stream).len().max(1) as u8);
            let ack = if self.holds(&stream) {
                self.append(copies, b).await
            } else {
                let body = encode_append(copies, &b);
                let f = self
                    .forward(&stream, Kind::Append, body, ack_unknown, false)
                    .await?;
                parse_frame_ack(&f)?
            };
            match ack.status {
                AckStatus::Ok | AckStatus::Duplicate => {
                    self.audited.fetch_add(1, Ordering::Relaxed);
                }
                // (a floor above it, or retention past it, is a conflict too: `Reserve::Expired`)
                AckStatus::Conflict => {
                    self.audit_dropped.fetch_add(1, Ordering::Relaxed);
                    tracing::error!(
                        "audit record {} of {stream:?} dropped: the stream refuses it for good \
                         (another batch under its identity, or a floor above it)",
                        p.seq
                    );
                }
                // (a rejection is of the request, not the record: more copies than the stream
                // has, or a node that cannot take it now. It waits, and holds up its tenant)
                AckStatus::Unknown | AckStatus::Rejected => {
                    bail!("audit record {} of {stream:?}: {ack:?}", p.seq)
                }
            }
            Ok(())
        }
    }
}

/// A client connection's link to a node (`Node::relay_link`), dialed under its lock.
type RelaySlot = Arc<tokio::sync::Mutex<Weak<RpcClient>>>;

impl<T: Tenancy> NodeOf<T> {
    /// The link to `p` that carries the relayed feeds of the client connection `tx` is
    /// (`relay_feed`): one a client connection and node, dialed by its first feed and closed
    /// with its last. With a link a feed, each feed had a connection's `CONN_OUT_BYTES` at the
    /// stream's node: 256 feeds of one client connection that read nothing took that node past
    /// 384 MiB (features/memory.feature). A client's feed ends only with its connection or an
    /// error (which ends it at its node too), so sharing a link ends no feed early.
    /// Limitation: a feed this node ends (its key refused) goes on at its node, its frames
    /// dropped here, until the client's connection closes; a frame that ends one feed if keys
    /// are refused often on connections that stay
    async fn relay_link(&self, p: &Peer, tx: &Out) -> Result<Arc<RpcClient>> {
        // (a connection's meter is its own: `Out::meter`. One held by the link it keys is not
        // freed, so its address is not another connection's while the link lives. An `Out`
        // with none is a test's: they share one)
        let key = (tx.meter().map_or(0, |m| m.id()), p.cfg.id);
        // (the first feeds come at once: they wait for one dial, not each dial one)
        self.has_key(p.cfg.id)?;
        let slot = self.relays.lock().entry(key).or_default().clone();
        let mut link = slot.lock().await;
        if let Some(c) = link.upgrade().filter(|c| !c.is_closed()) {
            return Ok(c);
        }
        let c = Arc::new(self.dial(p).await?);
        *link = Arc::downgrade(&c);
        drop(link);
        // (the links no feed holds, and no feed is dialing, go)
        let gone = |s: &RelaySlot| {
            Arc::strong_count(s) == 1 && s.try_lock().is_ok_and(|l| l.strong_count() == 0)
        };
        self.relays.lock().retain(|_, s| !gone(s));
        Ok(c)
    }

    /// A live feed of a stream this node does not hold: the feed of one of the stream's nodes,
    /// the first that takes it, frame for frame, over the link that carries the client
    /// connection's feeds to that node (`relay_link`: a feed ends with its connection, and
    /// the link with the last). When that node ends it the client is told, and asks again: it
    /// knows what it has, which this node does not. The stream's node sees a peer: a key's
    /// feed is asked for again here (`feed_goes_on`), before each frame is passed on.
    async fn relay_feed(
        &self,
        stream: &str,
        req: Frame,
        ident: Ident,
        traffic: Option<&Traffic>,
        tx: Out,
    ) {
        self.forwarded.fetch_add(1, Ordering::Relaxed);
        let mut rekeyed = self.local.rekeyed.subscribe(); // (before the look at the list's keys)
        let mut end = format!("none of stream {stream:?}'s nodes took the feed");
        for p in self.holders(stream) {
            let Ok(c) = self.relay_link(&p, &tx).await else {
                continue;
            };
            // (a few frames ahead of the client, each within the room it holds on the client's
            // connection (`feed_admitted`): what it does not read waits on the stream's node)
            let sub = c.feed_admitted(Kind::Subscribe, req.body.clone(), 4, tx.meter().cloned());
            let Ok((_, mut rx)) = sub.await else { continue };
            loop {
                // (the client gone: this returns, and the link's last feed dropping `c` ends
                // the feeds on its node)
                let f = tokio::select! {
                    f = rx.recv() => Some(f),
                    // (NodeKeys rule `closes`: a node whose key is out of the list feeds no one)
                    _ = rekeyed.changed() => match self.has_key(p.cfg.id) {
                        Ok(()) => None,
                        Err(_) => break,
                    },
                    _ = tx.closed() => return,
                    () = key_asked_again(ident) => None,
                };
                // (refused: this returns; the feed goes on at its node until the link ends)
                let (node, mut room) = (&self.local, None);
                let feed = node.feed_goes_on(ident, stream, req.req_id, &tx, &mut room);
                let Some(_admitted) = feed.await else {
                    return;
                };
                let Some(f) = f else { continue };
                let Some((f, mut room)) = f else { break };
                if let Some(t) = traffic {
                    t.sent_bytes
                        .fetch_add(f.body.len() as u64, Ordering::Relaxed);
                }
                // (the client gone: `closed` above ends this at the next turn)
                let f = Frame::new(f.kind, req.req_id, f.body);
                let _ = tx.send(f, &mut room).await;
            }
            end = format!("node {} ended the feed of stream {stream:?}", p.cfg.id);
            break;
        }
        let end = Frame::new(Kind::Error, req.req_id, Bytes::from(end));
        let _ = tx.send(end, &mut None).await;
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// The members of a feed of several streams this node does not hold (MultiRelay:
    /// crates/models/src/multirelay.rs). Each member's changes go to one of its nodes, the
    /// first that takes them, over a feed of several streams this node opens there (a pipe:
    /// one per node, on a connection of its own), and what each pipe sends back, its answers
    /// and its pushes, is passed on as it is: each pipe is that node's `many_feed`.
    /// - `route_kept`: a member's changes go to the pipe its first add went to, while that
    ///   pipe lives: an add after a remove sent elsewhere would race what the pipe still sends.
    /// - `removed_from_peer`: a remove is answered by the pipe's answer, passed on, after what
    ///   it sent of the member before it.
    /// - `end_on_peer_end`: a pipe that ends ends the feed, and its reader asks again, as for
    ///   one stream (`relay_feed`): it knows what it has, which this node does not.
    ///
    /// The member's node sees a peer: a key's feed is asked for again here (`feed_goes_on`),
    /// before each push is passed on.
    async fn relay_many(
        &self,
        req_id: u64,
        ident: Ident,
        traffic: Option<&Traffic>,
        tx: Out,
        mut changes: tokio::sync::mpsc::Receiver<SubscribeMany>,
    ) -> Option<String> {
        self.forwarded.fetch_add(1, Ordering::Relaxed);
        let mut rekeyed = self.local.rekeyed.subscribe(); // (before the look at the list's keys)
        // each node's pipe: its connection, and the feed's req_id on it
        let mut pipes: HashMap<u32, (RpcClient, u64)> = HashMap::new();
        // Limitation: a route per stream added while its pipe lives (`route_kept`), so a feed that
        // turns over many streams keeps one per stream it saw; drop one on its pipe's answer
        // to a remove if that grows
        let mut routes: HashMap<String, u32> = HashMap::new();
        let (from_tx, mut from) =
            tokio::sync::mpsc::channel::<(u32, Option<leader0_wire::rpc::Admitted>)>(16);
        loop {
            let got = tokio::select! {
                c = changes.recv() => {
                    let c = c?;
                    let mut by: BTreeMap<u32, SubscribeMany> = BTreeMap::new();
                    let mut done = FeedChanged::default();
                    for stream in c.remove {
                        match routes.get(&stream) {
                            Some(&p) => by.entry(p).or_default().remove.push(stream),
                            None => done.removed.push(stream),
                        }
                    }
                    for stream in c.add {
                        let mut route = routes.get(&stream).copied();
                        for p in self.holders(&stream) {
                            if route.is_some() {
                                break;
                            }
                            if let std::collections::hash_map::Entry::Vacant(e) = pipes.entry(p.cfg.id) {
                                let Ok(c) = self.dial(&p).await else { continue };
                                e.insert((c, 0));
                            }
                            route = Some(p.cfg.id);
                        }
                        match route {
                            Some(p) => {
                                routes.insert(stream.clone(), p);
                                by.entry(p).or_default().add.push(stream);
                            }
                            None => {
                                let why = format!("none of stream {stream:?}'s nodes took it");
                                done.refused.push((stream, why));
                            }
                        }
                    }
                    for (p, c) in by {
                        let body = Bytes::from(serde_json::to_vec(&c).expect("json"));
                        let (pipe, id) = pipes.get_mut(&p).expect("a route's pipe");
                        if *id != 0 {
                            // (a pipe that fails here ends: its forwarder says so)
                            let _ = pipe.again(Frame::new(Kind::SubscribeMany, *id, body)).await;
                            continue;
                        }
                        // (a few frames ahead of the reader, each within the room it holds on
                        // the reader's connection: what it does not read waits on the member's
                        // node)
                        let rx = pipe.feed_admitted(Kind::SubscribeMany, body, 4, tx.meter().cloned());
                        let rx = rx.await;
                        let rx = rx.map(|(at, rx)| (*id = at, rx).1);
                        let from_tx = from_tx.clone();
                        tokio::spawn(async move {
                            if let Ok(mut rx) = rx {
                                while let Some(f) = rx.recv().await
                                    && from_tx.send((p, Some(f))).await.is_ok()
                                {}
                            }
                            // (ended, or none opened: the relay ends the feed)
                            let _ = from_tx.send((p, None)).await;
                        });
                    }
                    // (the reader gone: `closed` below ends this at the next turn)
                    if done != FeedChanged::default() {
                        let body = serde_json::to_vec(&done).expect("json");
                        tx.send(Frame::new(Kind::ControlResp, req_id, body.into()), &mut None)
                            .await;
                    }
                    continue;
                }
                f = from.recv() => Some(f.expect("a sender: `from_tx`")),
                // (NodeKeys rule `closes`, as for one stream)
                _ = rekeyed.changed() => match pipes.keys().find(|p| self.has_key(**p).is_err()) {
                    Some(p) => return Some(format!("node {p} ended the feed of its streams")),
                    None => None,
                },
                _ = tx.closed() => return None,
                () = key_asked_again(ident) => None,
            };
            // a key's feed asked for again: as it waits, and before each push is passed on
            let ask = match &got {
                None => routes.keys().next().cloned(),
                Some((_, Some((f, _)))) if f.kind == Kind::Push => {
                    let stream = Batch::stream_of(&f.body).unwrap_or_default();
                    Some(String::from_utf8_lossy(stream).into_owned())
                }
                Some(_) => None,
            };
            let _admitted = match ask {
                Some(s) => {
                    let mut room = None;
                    let feed = (self.local).feed_goes_on(ident, &s, req_id, &tx, &mut room);
                    Some(feed.await?)
                }
                None => None,
            };
            let Some((p, f)) = got else { continue };
            // (the client is told, and asks again; dropping the pipes ends the rest. A node's
            // `Error` is passed on, and its pipe ends after it)
            let Some((f, mut room)) = f else {
                return Some(format!("node {p} ended the feed of its streams"));
            };
            if let Some(t) = traffic {
                t.sent_bytes
                    .fetch_add(f.body.len() as u64, Ordering::Relaxed);
            }
            if !tx.send(Frame::new(f.kind, req_id, f.body), &mut room).await {
                return None;
            }
        }
    }

    /// The requests `LocalNode::control` passes to the cluster.
    async fn control_cluster(self: &Arc<Self>, c: Control, ident: Ident) -> Result<ControlResp> {
        let _ = ident;
        Ok(match c {
            Control::Repair => {
                let (fetched, mut errors) = self.repair_pass().await;
                // then what the node holds of streams that are no longer its own goes to
                // their nodes
                errors.extend(self.hand_off().await.1);
                ControlResp::Repair { fetched, errors }
            }
            Control::Admit {
                key,
                rate,
                bytes,
                local,
            } => {
                let wait_ns = self.admit_rate(&key, rate, bytes, local).await;
                ControlResp::Admit { wait_ns }
            }
            // (a tenant's: the edition's, and none in Core, where `edition_serves` says so first)
            c @ (Control::Tenant { .. }
            | Control::Tenants
            | Control::Scope { .. }
            | Control::ScopeOf { .. }) => T::request(self, c).await?,
            Control::Nodes { stream } => {
                let asks = !matches!(ident, Ident::Peer(..));
                let (nodes, earlier) = self.named(&stream, asks).await?;
                ControlResp::Nodes {
                    nodes,
                    dedup: self.local.dedup_window(&stream),
                    earlier,
                }
            }
            // (a peer's page of this node's own: `LocalNode::control` passes on no other)
            Control::Streams {
                prefix,
                after,
                limit,
                have,
                ..
            } => {
                let changing = have.is_some_and(|h| h.changing);
                let page = self.page_of((&prefix, &after, limit), changing).await?;
                let ((names, more), mut of) = page;
                if (of.lists.iter()).all(|l| have.is_some_and(|h| h.key == list_streams::key(l))) {
                    of.lists.clear();
                }
                let of = Some(of);
                ControlResp::Streams { names, more, of }
            }
            Control::Placement { have, last } => {
                let m = self.members();
                let settled = self.handed_off.load(Ordering::Acquire);
                let waits = self.waits().into_iter().collect::<Vec<u32>>();
                match have == Some(m.ask_key) {
                    // the asker's own list, not sent back to it (ListPull `Answer`)
                    true => ControlResp::PlacementSame {
                        settled,
                        waits,
                        before: (m.before.clone()).filter(|b| last.is_some_and(|l| l != key_of(b))),
                    },
                    false => ControlResp::Placement {
                        version: m.version,
                        nodes: m.nodes.clone(),
                        rules: m.rules.clone(),
                        settled,
                        waits,
                        logged: (self.lists_logged())
                            .map(|c| c.state().list().map_or(0, |l| l.version)),
                        before: m.before.clone(),
                    },
                }
            }
            Control::Suspend {
                prefixes,
                level,
                token,
                take,
            } => {
                let c = (self.consensus.get()).context("this node keeps no control plane")?;
                let command = crate::control::Command::Suspend {
                    prefixes,
                    level,
                    token,
                    take,
                };
                let refused = c.propose(command).await?.err();
                ControlResp::Suspended { refused }
            }
            Control::Suspension { prefix, token } => {
                let c = (self.consensus.get()).context("this node keeps no control plane")?;
                c.confirm().await?;
                let now = self.plane.state().suspension(&prefix);
                // (an open feed looks as it wakes, and ends if its stream's reads are suspended)
                self.local.store.wake_watchers();
                // (the Suspend model, `by_token`, then `drained`)
                let quiet = match now.filter(|s| s.token == token && s.level.is_some()) {
                    Some(s) => {
                        let within = Duration::from_secs(1);
                        self.local.drained(&prefix, s, within).await
                    }
                    None => false,
                };
                ControlResp::Suspension {
                    node: self.local.cfg.id,
                    now,
                    quiet,
                }
            }
            Control::Voters { change } => {
                let c = (self.consensus.get()).context("this node keeps no control plane")?;
                // (after a change, the leader's members once the log holds it: this node may
                // not have applied it yet. An answer lost to a stop of the leader: the operator
                // asks again, and a step done is answered done)
                let m = match change {
                    Some(change) => (c.change(change).await?)
                        .map_err(|why| anyhow::anyhow!("refused: {why}"))?,
                    None => c.members(),
                };
                ControlResp::Voters {
                    voters: m.voters,
                    learners: m.learners,
                    leader: m.leader,
                    rejoining: m.rejoining,
                }
            }
            Control::Place {
                version,
                nodes,
                rules,
                before,
            } => ControlResp::Placed {
                adopted: match self.lists_logged() {
                    Some(c) => self.place_logged(c, version, nodes, rules, before).await?,
                    None => self.adopt_after(version, nodes, rules, before).await?,
                },
            },
            Control::Lacks { log, batches } => {
                // (the Placement model in crates/models/src/mesh_b.rs, VouchFor: only a node that holds the stream by
                // its own list vouches. One that is ahead may be leaving the stream itself.)
                anyhow::ensure!(
                    self.holds(&log.stream),
                    "stream {:?} is not this node's by its list (version {})",
                    log.stream,
                    self.members().version
                );
                let lacks = |&(first_seq, ident): &(u64, u64)| {
                    let id = BatchId {
                        log: log.clone(),
                        first_seq,
                    };
                    !self.local.store.has(&id, ident)
                };
                let seqs = batches.iter().filter(|b| lacks(b)).map(|b| b.0).collect();
                // (under write caching, what it vouches for is on disk before it answers: a
                // power cut takes back what was not fsynced, and the hand-off gives its copy up.
                // Synced after it looked, so a batch written between the two is synced too)
                if self.local.cfg.flush_delay_ms > 0 {
                    self.local.wal.sync().await?;
                }
                ControlResp::Lacks { seqs }
            }
            Control::Inventory {
                from,
                max,
                incarnation,
                asker,
                placement,
                ..
            } => {
                let from = self.local.store.rejoin(from, incarnation);
                let max = max.min(INVENTORY_RECORDS) as usize;
                // (one whose index does not read: an error, and the peer's pass ends till the next)
                let h = self.local.store.hot_stats();
                let few = h.hot + h.dormant <= INVENTORY_FEW as u64;
                let page = if few { INVENTORY_FEW } else { INVENTORY_PAGE };
                let peer = match ident {
                    Ident::Peer(p, _) => Some(p),
                    _ => None,
                };
                if let Some(p) = peer {
                    self.askers.lock().insert(p, asker);
                    self.asked_by.lock().insert(p);
                }
                // RepairSkip MC_c1: an unknown list disables only the placement filter.
                // Keep the common, settled path free of history copies and digest work.
                let current = self.members();
                let history;
                let lists = if let Some(view) = placement
                    && view.format == INVENTORY_PLACEMENT_FORMAT
                    && !view.lists.is_empty()
                    && !(current.all_hold
                        && view.lists.contains(&current.key)
                        && peer.is_some_and(|p| current.nodes.iter().any(|n| n.id == p)))
                {
                    history = if view.lists.as_slice() == [current.key] {
                        Vec::new()
                    } else {
                        self.since.lock().clone()
                    };
                    let resolve = |key| {
                        if key == current.key {
                            return Some((&current.nodes, &current.rules));
                        }
                        history
                            .iter()
                            .find(|l| list_key(l.version, &l.nodes, &l.rules) == key)
                            .map(|l| (&l.nodes, &l.rules))
                    };
                    view.lists
                        .into_iter()
                        .map(resolve)
                        .collect::<Option<Vec<_>>>()
                } else {
                    None
                };
                let skip = |log: &LogId, end| {
                    peer.is_some_and(|p| {
                        self.acked_whole(p, asker, log, end)
                            || lists.as_ref().is_some_and(|lists| {
                                // Reader positions and deletes go to every node (nodes_of).
                                !log.stream.starts_with("__")
                                    && !lists.iter().any(|(nodes, rules)| {
                                        placed_by(&log.stream, nodes, rules).contains(&p)
                                    })
                            })
                    })
                };
                let (next, end, logs) = self
                    .local
                    .store
                    .inventory(from, max, page, skip)
                    .map_err(anyhow::Error::msg)?;
                ControlResp::Inventory(Inventory {
                    incarnation: self.local.incarnation,
                    next,
                    end,
                    logs,
                })
            }
            c @ (Control::Delete { .. } | Control::DeleteOwned { .. }) => {
                let (stream, owner) = c.delete_of().context("a delete")?;
                // a tenant's stream: the delete is recorded before it is done (the Audit model,
                // Propose). One that fails then is recorded as asked, and its retry again
                // Whether it is a tenant's is the log's to say: this node's copy may not hold
                // a tenant just created (it is confirmed every few seconds), and a delete sent
                // then went unrecorded. Every name shaped as a tenant's is asked
                let shaped = stream
                    .split_once('/')
                    .is_some_and(|(t, _)| crate::control::is_id(t));
                if self.local.cfg.audit && shaped {
                    let c = (self.consensus.get()).context("this node keeps no control plane")?;
                    let asked = crate::control::Command::StreamDeleted {
                        stream: stream.clone(),
                    };
                    let recorded = c.propose(self.logged(asked)).await?;
                    recorded.map_err(|why| anyhow!("the delete is not recorded: {why}"))?;
                }
                ControlResp::Deleted {
                    epoch: Self::delete_as(self, &stream, owner).await?,
                }
            }
            Control::Fences { after, max } => self.fences(&after, max)?,
            c @ (Control::Promise { .. } | Control::Own { .. } | Control::Owned { .. }) => {
                self.owned_control(c, ident).await?
            }
            c => return self.local.control(c, ident).await,
        })
    }

    /// An owner's requests (`Control::Promise`, `Own`, `Owned`), on this node's copy of the
    /// stream (`LocalNode::owned_control`), if it is one of the stream's nodes: an owner asks
    /// each of them itself. A peer's look (`Owned`, `pull_copies`) is answered by a node the
    /// list left out too, which may still hold the stream. A node new to the stream since it
    /// last settled promises nothing (OwnedLists rule `gained_refuses`): its copy may be short
    /// of what the stream's earlier nodes acknowledged, and a takeover from it would number over
    /// them.
    async fn owned_control(&self, c: Control, ident: Ident) -> Result<ControlResp> {
        let (Control::Promise { stream, .. }
        | Control::Own { stream, .. }
        | Control::Owned { stream }) = &c
        else {
            unreachable!("an owner's request")
        };
        let stream = stream.clone();
        let look = matches!((&c, ident), (Control::Owned { .. }, Ident::Peer(..)));
        // (it takes nothing of an owner's before it goes by the newest list its peers do, as it
        // takes no plain batch: one on an empty disk is on its config's list till then, and would
        // name no other. OwnedSettle rule `emptied_looks`)
        anyhow::ensure!(
            matches!(c, Control::Owned { .. }) || self.look_for(false, false).await,
            "no peer has said which list of nodes it goes by"
        );
        anyhow::ensure!(
            look || self.holds(&stream),
            "this node is not one of {stream:?}'s"
        );
        let new = matches!(c, Control::Promise { .. }) && self.gained(&stream);
        anyhow::ensure!(
            !new,
            "this node is new to {stream:?} and has not settled under the list"
        );
        let promise = matches!(c, Control::Promise { .. });
        // (before the promise is recorded: refused here, it raises no fence)
        if promise {
            self.forgot_none_of(&stream).await?;
        }
        // (before the copy is read, and the lists: one that settles meanwhile may answer with what
        // it held before, and is still said to be no witness)
        let no_witness = self.blank(&stream);
        let mut answer = self.local.owned_asked(c, look).await?;
        if let ControlResp::Copy {
            lists: l,
            versions,
            blank,
            ..
        } = &mut answer
        {
            *blank = no_witness;
            // (named after the durable step: if the node adopted a newer list while an old
            // owner's request was being stored, the reply names it, so that owner's
            // acknowledgement needs its majority too; if the reply still names the old list,
            // the batch was durable before adoption and the next follow sees it)
            (*versions, *l) = self.owner_lists(&stream).into_iter().unzip();
        }
        // (again once the lists are named: a node that settled meanwhile forgets before it
        // names its earlier lists no more, `record_handed_off`; refused here, the fence stays,
        // as any claim's that fails after a node promised it)
        if promise {
            self.forgot_none_of(&stream).await?;
        }
        Ok(answer)
    }

    /// An error if a node this one settled without may hold a plain writer's batch of `stream`,
    /// acknowledged there alone, and no node of the stream that answers holds an owner's log of
    /// it (OwnedConfig rule `forget_refuses`: crates/models/src/owned_config.rs,
    /// `Promise`). A live owner's log was adopted after a claim every node promised, the silent
    /// one too, which refuses plain writes since (OwnedWriter rule `owned_log`): whichever node
    /// holds it, so one that missed the owner's adoption asks the others.
    ///
    /// Nor does it promise one while more than half of the stream's nodes by an earlier list, silent
    /// as it settled from that one, are not back, whatever log is found: down for the last claim,
    /// it may know nothing of the stream, and have asked no one for it (OwnedSettle rule `forgot_most`,
    /// `MC_owned_settle_away_forgot`).
    async fn forgot_none_of(&self, stream: &str) -> Result<()> {
        if let Some((gone, of)) = self.forgot.lock().most_of(stream) {
            bail!(
                "{gone} of the {of} nodes {stream:?} was on did not answer as this node settled \
                 without them, or had lost their disks, and those that did not may hold an owner's \
                 events: start them again, or empty nodes in their place"
            );
        }
        let Some(id) = self.forgot.lock().one_of(stream) else {
            return Ok(());
        };
        let here = self.local.store.floor(stream);
        let live = |log: &[(u64, u64)], floor: u64| {
            !log.is_empty() && log.iter().all(|r| r.0 >= floor.max(here))
        };
        if live(&self.local.owned.get(stream)?.log, here) {
            return Ok(());
        }
        let look = Control::Owned {
            stream: stream.into(),
        };
        let peers = self.holders(stream);
        let mut asked: FuturesUnordered<_> =
            peers.iter().map(|p| self.peer_control(p, &look)).collect();
        while let Some(answer) = asked.next().await {
            let answer = answer.and_then(|f| Ok(serde_json::from_slice(&f.body)?));
            if let Ok(ControlResp::Copy { log, floor, .. }) = answer
                && live(&log, floor)
            {
                return Ok(());
            }
        }
        bail!(
            "node {id} was down as the list dropped it, and may hold a plain writer's batch of \
             {stream:?}: start it again, or an empty node in its place"
        )
    }

    /// The stream's nodes by the list this node goes by, then by each list it went by since it
    /// last settled, each in ascending order, with the lists' versions: what an owner's request needs a majority of
    /// (`ControlResp::Copy`'s `lists`; crates/models/src/owned.rs, OwnedCopies rule `joint`: a
    /// count read at the takeover, from one node's list, let the copies change under it, and two
    /// owners each take a majority of a different number of nodes).
    fn owner_lists(&self, stream: &str) -> Vec<(u64, Vec<u32>)> {
        let now = (self.members().version, self.nodes_of(stream));
        let before = self.earlier(stream).into_iter().map(|l| (l.version, l.on));
        let mut lists: Vec<_> = std::iter::once(now).chain(before).collect();
        lists.iter_mut().for_each(|l| l.1.sort_unstable());
        lists
    }

    /// The stream's nodes but this one, by each of `owner_lists`.
    fn others(&self, stream: &str) -> Ids {
        let me = self.local.cfg.id;
        (self.owner_lists(stream).into_iter().flat_map(|l| l.1))
            .filter(|&id| id != me)
            .collect()
    }

    /// The stream's nodes by each list since the node last settled, and how many of
    /// them an append it accepts must be confirmed by too: `copies`, or as many as the list
    /// places it on (Placement rule `joint_ack`, `MC_move_end_single_ack`: a reader that goes by
    /// a list before finds every acknowledged batch on its nodes). None once it settled.
    pub(crate) fn joint(&self, stream: &str, copies: u8) -> Vec<(Vec<u32>, usize)> {
        let since = self.since.lock();
        (since.iter())
            .map(|l| match stream.starts_with("__") {
                // (a stream of the nodes' own is on each: `nodes_of`)
                true => l.nodes.iter().map(|n| n.id).collect(),
                false => placed_by(stream, &l.nodes, &l.rules),
            })
            .map(|on: Vec<u32>| {
                let need = (copies as usize).min(on.len());
                (on, need)
            })
            .collect()
    }

    /// The node holds `stream` and is new to it since it last settled: not one of its nodes by
    /// one of the lists it went by since (OwnedLists `gained_refuses`). One it does not hold it
    /// neither promises nor takes copies of.
    fn gained(&self, stream: &str) -> bool {
        // (its config's list places nothing: a node added with a config naming it was on no
        // list of the cluster's, Placement rule `config_unsettled`)
        let new = |l: &Listed| {
            l.version == 0 || !placed_by(stream, &l.nodes, &l.rules).contains(&self.local.cfg.id)
        };
        self.holds(stream) && self.since.lock().iter().any(new)
    }

    /// The lists since the node last settled by which `stream` was on more nodes than now: its
    /// nodes by each (ListChange, crates/models/src/lists.rs). A batch acknowledged by one of
    /// them may be missing from more of the stream's nodes than a reader by the list now allows
    /// for: `named`, `unsettled`. None of a stream of the nodes' own, which every node keeps.
    fn fewer(&self, stream: &str) -> Vec<Vec<Member>> {
        let since = self.since.lock();
        if since.is_empty() || stream.starts_with("__") {
            return vec![];
        }
        let m = self.members();
        let now = placed_by(stream, &m.nodes, &m.rules).len();
        (since.iter())
            .map(|l| members_on(stream, &l.nodes, &l.rules))
            .filter(|on| on.len() > now)
            .collect()
    }

    /// The nodes a client is told `stream` is on (`Control::Nodes`), and how many of them, the
    /// last, only the lists `fewer` names have. A reader is caught up once all but one of them
    /// say they hold nothing more, so it waits for as many as those lists need (ListChange rule
    /// `fewer_names`). A node that has not looked since it started names none (`look_names`), nor
    /// does one its own list leaves out (`out_names`): the others may have settled without it
    /// under a list by which the stream is on more nodes. The latter `asks` one its list has,
    /// for a client that knows no other address; that one, asked by a peer, asks no further.
    async fn named(&self, stream: &str, asks: bool) -> Result<(Vec<Member>, u64)> {
        let looked = self.look(false).await;
        anyhow::ensure!(
            looked,
            "this node does not say where stream {stream:?} is: it has not heard more \
             than half of its list's nodes since it started, and the list of nodes may have changed"
        );
        let m = self.members();
        if !m.member {
            let peers = match asks {
                true => self.holders(stream),
                false => vec![],
            };
            for p in peers {
                if let Some(named) = self.named_by(&p, stream).await {
                    return Ok(named);
                }
            }
            bail!(
                "this node does not say where stream {stream:?} is: the list of nodes leaves it out"
            );
        }
        let mut named = match stream.starts_with("__") {
            true => m.nodes.clone(),
            false => members_on(stream, &m.nodes, &m.rules),
        };
        let now = named.len();
        for n in self.fewer(stream).into_iter().flatten() {
            if !named.iter().any(|k| k.id == n.id) {
                named.push(n);
            }
        }
        let earlier = (named.len() - now) as u64;
        Ok((named, earlier))
    }

    /// What peer `p` answers `named` with; None if it does not.
    async fn named_by(&self, p: &Peer, stream: &str) -> Option<(Vec<Member>, u64)> {
        let q = Control::Nodes {
            stream: stream.into(),
        };
        let f = self.peer_control(p, &q).await.ok()?;
        match serde_json::from_slice(&f.body).ok()? {
            ControlResp::Nodes {
                mut nodes, earlier, ..
            } => {
                // (a node on its config's list names itself with no address)
                for n in nodes.iter_mut().filter(|n| n.addr.is_empty()) {
                    n.addr = p.cfg.addr.clone();
                }
                Some((nodes, earlier))
            }
            _ => None,
        }
    }

    /// The nodes of `stream` by each list the node went by since it last settled. Its config's may
    /// place nothing the cluster went by: a fresh node (`Came`) names in its place the list before the
    /// first it was given; if it knows of none, or that list is done with (`before_ended`), no list but
    /// those it was given; and its config's alone if it was given one, the cluster's first as far as it
    /// knows (OwnedSettle rule `config_unnamed`).
    fn earlier(&self, stream: &str) -> Vec<Earlier> {
        let came = self.came.lock().clone();
        let fresh = came.filter(|c| c.settled.is_none());
        let since = self.since.lock();
        let given = since.iter().any(|l| l.version > 0);
        let ended = fresh.is_some() && self.before_ended(stream);
        let placed = |l: &Listed| {
            let config = l.version == 0;
            let of = match &fresh {
                Some(c) if config => match &c.before {
                    Some(_) if ended => return None,
                    before => before.as_ref().or((!given).then_some(l))?,
                },
                _ => l,
            };
            Some(Earlier {
                config,
                version: of.version,
                on: placed_by(stream, &of.nodes, &of.rules),
            })
        };
        since.iter().filter_map(placed).collect()
    }

    /// The lists the node settles from, whose nodes that do not answer it settles without: those it
    /// went by since it last did, and the one before a fresh node came, unless every other node of
    /// its list settled already (`last`: it takes whom they settled without for its own,
    /// `Forgot::take`). OwnedSettle rule `fresh_forgets`, `MC_owned_settle_away_joiner_forgot`.
    /// Not one whose next, by those it knows, left it out: that one's nodes settled from it as this
    /// node was away, and say whom they settled without (`from` in crates/models/src/settled_without.rs),
    /// if one of them answered and none of those lost its disk since.
    fn settles_from(&self, said: &Said) -> Vec<Listed> {
        let since = self.since.lock().clone();
        let me = self.local.cfg.id;
        let says = |next: &Listed| {
            let ids = next.nodes.iter().map(|n| n.id);
            let heard: Vec<u32> = ids.filter(|id| said.came.contains_key(id)).collect();
            let kept = !heard.is_empty() && !heard.iter().any(|id| lost(next, *id, &said.came));
            kept && next.nodes.iter().all(|n| n.id != me)
        };
        let own = |(i, l): (usize, &Listed)| {
            let done = l.version > 0 && since.get(i + 1).is_some_and(says);
            (!done).then(|| l.clone())
        };
        let mut lists: Vec<Listed> = since.iter().enumerate().filter_map(own).collect();
        let came = self.came.lock().clone();
        let before = came.filter(|c| c.settled.is_none()).and_then(|c| c.before);
        lists.extend(before.filter(|l| !said.last && !lists.contains(l)));
        lists
    }

    /// Whether every other node of the list settled under it, or a newer one.
    fn last_to_settle(&self) -> bool {
        let m = self.members();
        let settled = self.settled_by.lock();
        let under = |p: &Arc<Peer>| {
            let key = settled.get(&p.cfg.id);
            key.is_some_and(|k| k.0 > m.version || *k == m.key)
        };
        !m.peers.is_empty() && m.peers.iter().all(under)
    }

    /// Whether a fresh node (`Came`) goes by the list before the one it was given no more for `stream`:
    /// as many of the stream's other nodes settled under its list as are in every majority of them
    /// with it. Each took what that list's nodes held, and a claim or an owner's request needs one of
    /// them; the nodes it left out may be gone for good (OwnedSettle rule `before_ends`,
    /// `MC_owned_settle_late_before_named`).
    fn before_ended(&self, stream: &str) -> bool {
        let m = self.members();
        let settled = self.settled_by.lock();
        let under = |id: &&u32| {
            let key = settled.get(id);
            key.is_some_and(|k| k.0 > m.version || *k == m.key)
        };
        let on = self.nodes_of(stream);
        let n = on.iter().filter(under).count();
        n > 0 && n * 2 >= on.len()
    }

    /// `Came::until` of this node, 0 if it came with what it held.
    pub(super) fn came_until(&self) -> u64 {
        let began = self.began();
        match &*self.came.lock() {
            Some(c) => c.until(),
            None if began => u64::MAX,
            None => 0,
        }
    }

    /// `Came::blank` of this node: 0 if it came with what it held. One that started with nothing and
    /// has heard no peer's list may have lost its disk.
    fn blank(&self, stream: &str) -> u64 {
        // (before how it came: a list it hears is taken before it has looked)
        let began = self.began();
        match &*self.came.lock() {
            Some(c) => c.blank(stream, self.local.cfg.id),
            None if began => u64::MAX,
            None => 0,
        }
    }

    /// The node holds `stream`, and a list it went by since it last settled placed it on other
    /// nodes: the owner's log may be on nodes a majority of the new ones misses, whether this
    /// node is new to it (`gained`) or stays (OwnedSettle rule `pull_every`:
    /// crates/models/src/owned_settle.rs, `MC_owned_settle_gained_only`).
    fn moved(&self, stream: &str) -> bool {
        let on = |mut ids: Vec<u32>| {
            ids.sort_unstable();
            ids
        };
        let now = on(self.nodes_of(stream));
        let other = |l: &Listed| l.version == 0 || on(placed_by(stream, &l.nodes, &l.rules)) != now;
        self.holds(stream) && self.since.lock().iter().any(other)
    }

    /// As the node settles under its list (`hand_off`: every peer goes by it and was followed):
    /// of each owned stream it promised, holds some of or hears of and whose nodes changed (`moved`),
    /// the best copy of enough of the stream's nodes by each list it went by since it last settled to
    /// meet every majority of them, to be taken (`take_copies`) as a hand-off's
    /// (`LocalNode::handed_copy`'s word: the log, how far it is held as gone, the mark, the
    /// checkpoint). Else it says 0 of the batches repair brought it, or counts them by an older
    /// owner's log, and a takeover from it numbers over what they acknowledged
    /// (crates/models/src/owned.rs, OwnedLists `Settle`, rule `settle_pulls`; owned_config.rs,
    /// `MC_owned_config_copies_unpulled`). `sources`: the peers heard to go by the list or a
    /// newer one, those it leaves out included; another may take an old owner's write after it
    /// answered (OwnedSettle rules `fresh_pull`, `sources_go_by`). An error: a list of which
    /// fewer than half answered (`pull_meets`), or a source that did not (it just did: the next
    /// pass asks again). With them, what the sources said of themselves.
    async fn pull_copies(&self, sources: &[Arc<Peer>]) -> Result<(Vec<Control>, Said)> {
        let since = self.since.lock().clone();
        // (no list since it settled, its config's included: no stream's nodes changed, `moved`,
        // and the walk of every frontier, ~1.3 s under the store's lock at 1M streams, is
        // skipped; OwnedLists rule `walk`)
        // Limitation: after a list change the walk still holds the store's lock for all of it; a
        // walk of the owned streams alone if a move at 1M streams shows in appends' p99
        // (looked at before they are asked: whom one settles without after it said is not taken)
        let last = self.last_to_settle();
        let (mut best, mut said) = (
            vec![],
            Said {
                last,
                ..Said::default()
            },
        );
        if since.is_empty() {
            return Ok((best, said));
        }
        said.came.insert(self.local.cfg.id, self.came_until());
        let mut streams: Vec<String> = (self.local.store.frontiers(None)?.into_iter())
            .filter(|f| f.log.writer == OWNER)
            .map(|f| f.log.stream)
            .collect();
        // (and those whose owner's log a source has: one retention left no event of is followed
        // from none, and a node that is new, or was down for its owner, has no word of it;
        // OwnedSettle rule `asks_owned`. A promise alone brings no copy, and none would answer with
        // one)
        // Limitation: every source's list of its owned streams, whichever are this node's; the source
        // leaving the others out if a list change at 1M owned streams is slow to settle
        let list = self.members().key;
        for p in sources {
            let of = self.peer_fences(p, list).await;
            let of = of.with_context(|| format!("peer {}'s owned streams", p.cfg.id))?;
            // (one that came back empty since it said it goes by the list names none)
            anyhow::ensure!(of.goes, "peer {} goes by another list of nodes", p.cfg.id);
            // (one that lost its disk since says nothing of whom it settled without)
            said.last &=
                of.came < u64::MAX || !self.members().nodes.iter().any(|n| n.id == p.cfg.id);
            said.came.insert(p.cfg.id, of.came);
            said.forgot.extend(of.forgot);
            let logged = of.fences.into_iter().filter(|(_, f)| f.owner > 0);
            streams.extend(logged.map(|(s, _)| s));
        }
        // (and those it promised an owner and holds no event of: OwnedSettle rule `asks_unheld`)
        let fences = self.local.owned.fences()?.into_iter();
        let promised: HashSet<String> = fences.map(|f| f.0).collect();
        streams.extend(promised.iter().cloned());
        streams.sort();
        streams.dedup();
        // Limitation: one stream at a time, of every one a node ever owned that the list moved
        // (~7 ms each, looked at and taken, in a build without optimisation): several at once if
        // a list that moves many owned streams is slow to settle
        // (one of a class no owner may write is claimed by none, and takes no copy)
        let moved = |s: &&String| self.moved(s) && !self.local.no_owner(s);
        // (its config's list may place a stream where it never was: then every source is asked)
        let config = since.iter().any(|l| l.version == 0);
        for stream in streams.iter().filter(moved) {
            let of = self.earlier(stream).into_iter().flat_map(|l| l.on);
            let of: Ids = of.chain(self.nodes_of(stream)).collect();
            let of = sources.iter().filter(|p| config || of.contains(&p.cfg.id));
            let of: Vec<_> = of.cloned().collect();
            let promised = promised.contains(stream);
            best.extend(self.pull_copy(stream, promised, &of).await?);
        }
        Ok((best, said))
    }

    /// The best copy of `stream` of the peers `of` (`pull_copies`), which answer for enough of its
    /// earlier nodes. `promised`: this node promised an owner of it.
    async fn pull_copy(
        &self,
        stream: &str,
        promised: bool,
        of: &[Arc<Peer>],
    ) -> Result<Option<Control>> {
        let look = Control::Owned {
            stream: stream.into(),
        };
        // (this node's copy is its own: counted, not asked)
        let mine = self.local.owned_control(look.clone()).await?;
        let took = matches!(&mine, ControlResp::Copy { log, .. } if !log.is_empty());
        let (own, new) = (self.earlier(stream), self.gained(stream));
        let (me, blank) = (self.local.cfg.id, self.blank(stream));
        let mut answered = BTreeMap::from([(me, blank)]);
        let (mut named, mut copies) = (vec![], vec![]);
        for p in of {
            let answer = self.peer_control(p, &look).await;
            let answer = answer.and_then(|f| Ok(serde_json::from_slice(&f.body)?));
            match answer {
                Ok(ControlResp::Copy {
                    log,
                    held,
                    acked,
                    ckpt,
                    lists,
                    versions,
                    blank,
                    ..
                }) => {
                    let id = p.cfg.id;
                    let each = versions.len() == lists.len();
                    anyhow::ensure!(each, "peer {id} names {stream:?}'s lists without versions");
                    // (one that stays goes by its own lists: a peer back from a list of lost
                    // nodes does not have it wait for them; one that skipped a list that
                    // left it out is new here, as one that went by it)
                    if new && !log.is_empty() {
                        named.extend(versions.into_iter().zip(lists));
                    }
                    answered.insert(p.cfg.id, blank);
                    copies.push(Looked {
                        log,
                        held,
                        acked,
                        ckpt,
                    });
                }
                r => anyhow::bail!("peer {}'s copy of {stream:?}: {r:?}", p.cfg.id),
            }
        }
        let lists = to_meet(&own, (took, promised, blank == u64::MAX), &named);
        if let Some((n, of)) = unmet(&lists, &answered, me) {
            anyhow::bail!("{n} of {stream:?}'s {of} earlier nodes answered");
        }
        Ok(pulled(&copies).map(|c| Control::Own {
            stream: stream.into(),
            epoch: c.log.last().map_or(0, |r| r.0),
            log: c.log,
            batch: None,
            gone: c.held,
            acked: c.acked,
            ckpt: c.ckpt,
            handed: true,
        }))
    }

    /// Takes the copies `pull_copies` found, once the batches their nodes held as they answered
    /// are followed: what this node still lacks of them retention took (OwnedSettle rule
    /// `look_first`, `MC_owned_settle_follow_first`). None once the node goes by another list than
    /// `under`, of the same version or not, which may have it follow no more of a stream: it settles under that one (rule
    /// `same_list`, `MC_owned_settle_newer_list`).
    async fn take_copies(&self, under: &Arc<Members>, copies: Vec<Control>) -> Result<()> {
        for own in copies {
            let _g = self.adopting.lock().await;
            anyhow::ensure!(
                Arc::ptr_eq(&self.members(), under),
                "the list of nodes changed as the owned streams' copies were taken"
            );
            // (refused as fenced: this node's own log is newer, and does not go on from it, else
            // it takes its marks: OwnedSettle rule `older_marks`)
            let answer = self.local.owned_control(own).await?;
            let keeps = |r: &Refused| matches!(r, Refused::Fenced(_) | Refused::Deleted(_));
            let took = matches!(&answer, ControlResp::Copy { refused, .. } if refused.as_ref().is_none_or(keeps));
            anyhow::ensure!(took, "an owned stream's copy refused: {answer:?}");
        }
        Ok(())
    }

    /// Follows the logs of every peer `m` names, and of `dropped`, nodes an earlier list alone
    /// names that answer: a plain batch acknowledged on such a one's copy alone is handed off at
    /// its own time, and a claim before that would miss it (crates/models/src/owned_config.rs,
    /// OwnedConfig rule `follow_dropped`, `MC_owned_config_dropped_unfollowed`). What failed,
    /// and the nodes it waits for.
    async fn follow_all(&self, m: &Members, dropped: &[Arc<Peer>]) -> (Vec<String>, Ids) {
        let (_, mut errors, mut waits) = self.follow_peers(m).await;
        for p in dropped {
            if let Err(e) = self.repair_peer(p).await {
                waits.insert(p.cfg.id);
                errors.push(format!("peer {}: {e}", p.cfg.id));
            }
        }
        (errors, waits)
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// The stream's nodes, in the order a request for it tries them (`placement::nodes_of`;
    /// the Placement model in crates/models/src/mesh_b.rs): as many as its config's `copies`, else `target_copies`.
    /// The nodes' own streams (`__...`: reader positions and deletes) are on every node.
    fn nodes_of(&self, stream: &str) -> Vec<u32> {
        let m = self.members();
        if stream.starts_with("__") {
            let peers = m.peers.iter().map(|p| p.cfg.id);
            return std::iter::once(self.local.cfg.id).chain(peers).collect();
        }
        // (a node the list leaves out is in none of its nodes: a node of no stream)
        m.placed
            .of(stream, || placed_by(stream, &m.nodes, &m.rules))
    }

    /// This node takes a peer's batch of the stream: it is one of the stream's nodes by its
    /// list, or by a list since it last settled (Placement rule `joint_fanout`: a node the
    /// stream is leaving takes the batches of what it hands off; crates/models/src/mesh_b.rs,
    /// `accepts`, `MC_move_fanout`). What it takes after its vouches it does not give up for
    /// them (`recompare`). It sends none of them on: a replicate never fans out further.
    pub(crate) fn takes(&self, stream: &str) -> bool {
        let me = self.local.cfg.id;
        self.holds(stream)
            || (self.since.lock().iter())
                .any(|l| placed_by(stream, &l.nodes, &l.rules).contains(&me))
    }

    /// Whether a peer's copy this node just stored counts, by a list that may be newer than the
    /// one it was admitted by. One of a stream it leaves is handed off (again, if the stream was
    /// before: `hand_off` goes by `leaving`), and holds the settle up till then (Placement rule
    /// `puts_back`). False: the node settled before, may be taken away, and is no copy (rule
    /// `refuses_settled`).
    pub(super) fn still_takes(&self, stream: &str) -> bool {
        self.holds(stream) || {
            let mut leaving = self.leaving.lock();
            if !leaving.settled {
                leaving.streams.insert(stream.to_string());
            }
            !leaving.settled
        }
    }

    /// The peers an append of `stream` also goes to, past `targets` (its nodes by the list):
    /// its nodes by each list since this node settled (Placement rule `joint_fanout`), so that
    /// `joint_ack`'s count by an earlier list is met with no wait for a settle. Bounded: they
    /// are some of the cluster's nodes, and `place` gives no list while two nodes have not
    /// settled, so with a node down a stream's lists since are its last two.
    fn fan_also(&self, stream: &str, targets: &[Arc<Peer>]) -> Vec<Arc<Peer>> {
        let since = self.since.lock().clone();
        self.fan_by(stream, &since, targets)
    }

    /// The stream's nodes by each of `lists`, past this one and `targets`.
    fn fan_by(&self, stream: &str, lists: &[Listed], targets: &[Arc<Peer>]) -> Vec<Arc<Peer>> {
        if lists.is_empty() || stream.starts_with("__") {
            return vec![];
        }
        let (m, me) = (self.members(), self.local.cfg.id);
        let mut out: Vec<Arc<Peer>> = Vec::new();
        for l in lists {
            for id in placed_by(stream, &l.nodes, &l.rules) {
                let seen = |p: &Arc<Peer>| p.cfg.id == id;
                if id == me || targets.iter().any(seen) || out.iter().any(seen) {
                    continue;
                }
                out.extend(self.listed_peer(&m, l, id));
            }
        }
        out
    }

    /// The peer `id` of the list `l`, one `m` leaves out included.
    fn listed_peer(&self, m: &Members, l: &Listed, id: u32) -> Option<Arc<Peer>> {
        let mut old = self.old_peers.lock();
        let have = (m.peers.iter().chain(old.iter())).find(|p| p.cfg.id == id);
        have.cloned().or_else(|| {
            let n = l.nodes.iter().find(|n| n.id == id)?;
            let p = peers_of(&self.local.cfg, std::slice::from_ref(n), &[]).ok()?;
            let p = p.into_iter().next()?;
            old.push(p.clone());
            Some(p)
        })
    }

    /// This node stores the stream: it is one of the stream's nodes.
    pub(crate) fn holds(&self, stream: &str) -> bool {
        if self.members.read().all_hold {
            return true;
        }
        self.nodes_of(stream).contains(&self.local.cfg.id)
    }

    /// The peers that store the stream, in the order a request for it tries them.
    fn holders(&self, stream: &str) -> Vec<Arc<Peer>> {
        let m = self.members();
        if m.all_hold {
            return m.peers.clone();
        }
        let peer = |id| m.peers.iter().find(|p| p.cfg.id == id).cloned();
        self.nodes_of(stream).into_iter().filter_map(peer).collect()
    }

    /// Admits `bytes` of the rate `key` names at `rate`: how long the append waits, None if
    /// longer than it may. Counted by the first node of
    /// `rate_order` that answers (`forward`), this one if it comes first or none before it
    /// answers; `local`: a node asked this one, which counts it (a request is passed on once).
    /// So the cluster has one counter for a key while its nodes go by one list and answer;
    /// a fault (that node down, or back) starts another, with one more burst.
    /// Limitation: a node before this one that does not answer costs each append its RPC
    /// timeout; mark it down for a while if that shows.
    pub async fn admit_rate(&self, key: &str, rate: u64, bytes: u64, local: bool) -> Option<u64> {
        if !local {
            let m = self.members();
            let q = Control::Admit {
                key: key.into(),
                rate,
                bytes,
                local: true,
            };
            // (every other node of the list is a peer: `peers_of`)
            let order = rate_order(&m.nodes, key);
            let before = order.iter().take_while(|&&id| id != self.local.cfg.id);
            for p in before.filter_map(|&id| m.peers.iter().find(|p| p.cfg.id == id)) {
                let f = self.peer_control(p, &q).await;
                if let Ok(ControlResp::Admit { wait_ns }) =
                    f.and_then(|f| Ok(serde_json::from_slice(&f.body)?))
                {
                    return wait_ns;
                }
            }
        }
        let new = || Arc::new(Limiter::new(rate));
        let l = self
            .rates
            .lock()
            .entry(key.into())
            .or_insert_with(new)
            .clone();
        l.admit_at(
            bytes,
            crate::clock::elapsed(self.local.started).as_nanos() as u64,
            rate,
        )
    }

    /// The list of nodes the node goes by now.
    fn members(&self) -> Arc<Members> {
        self.members.read().clone()
    }

    /// The list of nodes the node goes by, and its version (0: its config's).
    pub fn placement(&self) -> (u64, Vec<Member>) {
        let m = self.members();
        (m.version, m.nodes.clone())
    }

    /// How the node's list places streams.
    pub fn rules(&self) -> Rules {
        self.members().rules.clone()
    }

    /// Goes by a newer list of the cluster's nodes (`Control::Place`, or a peer's list seen
    /// in repair; the Placement model in crates/models/src/mesh_b.rs, Learn): true if `nodes` at `version` is newer than
    /// the node's list and now is it. The list is on disk before the node goes by it. From
    /// then on the node takes nothing of a stream that is no longer its own and hands off
    /// what it holds of it (`hand_off`); what it lacks of the streams that are now its own it
    /// takes from its peers, whose logs it follows again from their start.
    ///
    /// The list says how it places streams (`rules`): the nodes a stream is on no longer come
    /// from each node's config, which nothing checked against the others'. A list of a scheme
    /// this node does not know is refused: the node stays on its list, and takes nothing its
    /// own list does not give it (the Placement model in crates/models/src/mesh_b.rs: a node that has not learned).
    pub async fn adopt_list(&self, version: u64, nodes: Vec<Member>, rules: Rules) -> Result<bool> {
        self.adopt_after(version, nodes, rules, None).await
    }

    /// `adopt_list`, of a list that says the one before it (`before`). A node that skipped that one
    /// counts it among the lists it went by since it last settled: it asks that list's nodes
    /// before it settles, which may hold an owner's log none of the others does (OwnedConfig rule
    /// `skip_learns`, `MC_owned_config_skip_unlearned`: crates/models/src/owned_config.rs). One
    /// list is enough while no list is given with more than one node not settled (`leader0-node
    /// place`): what the lists before it moved is on its nodes.
    /// Limitation: a list given with `--force` may be the second a node skipped.
    async fn adopt_after(
        &self,
        version: u64,
        nodes: Vec<Member>,
        rules: Rules,
        before: Option<Box<Listed>>,
    ) -> Result<bool> {
        let _g = self.adopting.lock().await;
        let old = self.members();
        let before = before.filter(|b| b.version > 0 && b.version < version);
        // (version 0 is each node's own config: a peer's is not this node's, and it is never
        // adopted, whatever its place among lists of one version)
        let newer = rank(version, &nodes, &rules) > rank(old.version, &old.nodes, &old.rules);
        if version == 0 || !newer {
            if rank(version, &nodes, &rules) == rank(old.version, &old.nodes, &old.rules) {
                self.learn_before(&old, before)?;
            }
            return Ok(false);
        }
        let new = self.members_of(&old, version, nodes, rules);
        let mut new =
            new.inspect_err(|e| tracing::error!("a list of nodes it cannot go by: {e:#}"))?;
        // (a list that makes a class owned: no plain batch admitted between the look at what
        // the node holds and the list going live, rule `adopt_clean`)
        let was = owned_since(&old);
        let adds = new.rules.owned.keys().any(|k| !was.owned.contains_key(k));
        let _held = match adds {
            true => Some(self.local.hold_plain_writes().await),
            false => None,
        };
        let clean = self.owned_classes_clean(&was, &new.rules);
        clean.inspect_err(|e| tracing::error!("a list of nodes it cannot go by: {e:#}"))?;
        // (the list it went by, kept till it settles under this one: OwnedLists `List`)
        let mut since = self.since.lock().clone();
        let left = old.listed();
        since.push(left.clone());
        let missed = before
            .as_deref()
            .filter(|b| self.missed(&since, b, version))
            .cloned();
        since.extend(missed);
        // (the newest it knows of: a peer that skipped the one this node leaves says an older,
        // ListPull rule `newest`; and one of the same version as the new was not before it)
        let known = old.before.clone().into_iter().chain([Box::new(left)]);
        let known = known.filter(|l| l.version > 0 && l.version < version);
        new.before = known.chain(before).max_by_key(|b| b.version);
        // (kept, whatever lists come after: a node may be yet to settle since the ones before)
        let came = match old.version {
            // (one that promised an owner by its config had heard its peers)
            0 => (self.empty() && self.local.owned.fences()?.is_empty()).then(|| Came {
                before: new.before.as_deref().cloned(),
                settled: None,
            }),
            _ => self.came.lock().clone(),
        };
        let forgot = self.forgot.lock().clone();
        self.save_placement(&new, false, &since, &forgot, &came)?;
        // (before the lists: it is a witness of none as soon as it names one)
        *self.came.lock() = came;
        *self.since.lock() = since;
        // what the list gave the node is in its peers' logs, from their start; a list that
        // can have given it nothing leaves it where it is in them (and as far as it had
        // followed them under the list before). Every peer's, not only this list's: one it
        // leaves out may be in the next, and where this node got to in its log was under a
        // list that may have given this node less (the Placement model in crates/models/src/mesh_b.rs, Learn)
        let none = gains_none(
            self.local.cfg.id,
            (&old.nodes, &old.rules),
            (&new.nodes, &new.rules),
        );
        if !none {
            self.local.store.forget_peers();
            self.followed.store(false, Ordering::Release);
        }
        tracing::info!(version, nodes = new.nodes.len(), "adopted a list of nodes");
        let rekeyed = new.keys != old.keys;
        // (before the list, which an answer reads first: Replace rule `clears_first`)
        self.handed_off.store(false, Ordering::Release);
        self.leaving.lock().settled = false;
        // (and it looks at what it holds under it: `hand_off` takes both as one)
        self.go_by(new, || self.look.store(true, Ordering::Release));
        if rekeyed {
            self.local.rekeyed.send_replace(());
        }
        // a batch counted below target for a node that is no longer one of its stream's:
        // that node is sent nothing of it any more, and will not confirm it
        self.under.lock().retain(|log, m| {
            let its = self.holders(&log.stream);
            m.retain(|_, at| {
                at.2.retain(|&id| its.iter().any(|p| p.cfg.id == id));
                !at.2.is_empty()
            });
            !m.is_empty()
        });
        *self.settle_waits.lock() = None;
        // a feed of a stream that is no longer this node's ends (`cursor_feed`): each looks
        self.local.store.wake_watchers();
        Ok(true)
    }

    /// A list as the node would go by it after `old`, or why it cannot, whatever it holds.
    fn members_of(
        &self,
        old: &Members,
        version: u64,
        nodes: Vec<Member>,
        rules: Rules,
    ) -> Result<Members> {
        anyhow::ensure!(!nodes.is_empty(), "a list of no nodes");
        // (a list of nodes asks nothing of the edition: it is never refused)
        // (two nodes at one address would be one node vouching twice for a stream)
        let twice = |n: &Member| nodes.iter().filter(|m| m.addr == n.addr).count() > 1;
        if let Some(n) = nodes.iter().find(|n| twice(n)) {
            bail!("address {} is given twice", n.addr);
        }
        Members::new(&self.local.cfg, version, nodes, rules, &old.peers)
    }

    /// The control plane, if the operator's lists go through its log (`place_through_log`).
    fn lists_logged(&self) -> Option<&Arc<ConsensusOf<T>>> {
        (self.consensus.get()).filter(|_| self.local.cfg.place_through_log)
    }

    /// Goes by the list the control plane's log gave last, if it is newer than the node's own
    /// (ListLog rule `applied`, crates/models/src/list_log.rs; the Replace model's Publish: the
    /// node that gave it may stop before any peer had it to pass on). The log says which list
    /// was before it, as a peer does (SkippedLists rule `log_says`, crates/models/src/skips.rs).
    async fn go_by_log(&self) {
        if let Some(l) = self.plane.state().list() {
            // (one it cannot go by: logged there)
            let (nodes, rules, before) = (l.nodes.clone(), l.rules.clone(), l.before.clone());
            let _ = self.adopt_after(l.version, nodes, rules, before).await;
        }
    }

    /// The list an operator gives this node (`Control::Place`), with `place_through_log` set:
    /// committed to the control plane's log, and only then gone by, so
    /// that of two lists of one version one is the cluster's whoever was asked. True if the
    /// node now goes by it and did not before; false if it did, or if the log holds another as
    /// new, which it then goes by. Err: nothing the node can say, for it cannot go by the list,
    /// the log refused it, or no leader answered in `GIVE` (the list may be given yet: the same
    /// one is asked for again, by anyone, and is given once).
    async fn place_logged(
        &self,
        c: &ConsensusOf<T>,
        version: u64,
        nodes: Vec<Member>,
        rules: Rules,
        before: Option<Box<Listed>>,
    ) -> Result<bool> {
        anyhow::ensure!(version > 0, "version 0 is each node's own config");
        // (looked at before the log has it: a list committed is every node's)
        self.members_of(&self.members(), version, nodes.clone(), rules.clone())?;
        let until = crate::clock::tokio_now() + GIVE;
        let given = loop {
            match self.give(c, version, &nodes, &rules, before.clone()).await {
                Ok(given) => break given.map_err(|why| anyhow::anyhow!("refused: {why}"))?,
                // (a leader that stopped: whether it committed the list, the next one's log says)
                Err(e) if crate::clock::tokio_now() >= until => {
                    return Err(e.context("the control plane does not answer: ask again"));
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        };
        match given {
            true => self.adopt_after(version, nodes, rules, before).await,
            false => {
                self.go_by_log().await;
                Ok(false)
            }
        }
    }

    /// One attempt at `place_logged`'s commit. Ok(Ok(true)): the list is the log's last.
    /// Ok(Ok(false)): the log holds another as new, or the node goes by one. Ok(Err(why)): the state refuses it. Err: not
    /// known.
    async fn give(
        &self,
        c: &ConsensusOf<T>,
        version: u64,
        nodes: &[Member],
        rules: &Rules,
        before: Option<Box<Listed>>,
    ) -> Result<Result<bool, String>> {
        let mine = rank(version, nodes, rules);
        // the log's last list, from a copy as new as the leader's: None if it is older than
        // this one, else whether it is this one (rule `again`: asked for before, and the answer
        // lost)
        let is_last = async || -> Result<Option<bool>> {
            c.confirm().await?;
            let state = c.state();
            let last = state.list().filter(|l| l.version >= version);
            Ok(last.map(|l| rank(l.version, &l.nodes, &l.rules) == mine))
        };
        if let Some(is) = is_last().await? {
            return Ok(Ok(is));
        }
        // (the log's list first: the node may have just started on an older one, which this one
        // may follow where it cannot follow the log's)
        self.go_by_log().await;
        let own = self.members();
        // (made from a list this node has not heard of: what that one rules out it cannot say)
        let last = self.plane.state().list().map_or(0, |l| l.version);
        let known = own.version.max(last);
        if known + 1 < version {
            return Ok(Err(format!(
                "made from list {}, and this node knows of none after {known}: it learns that one first",
                version - 1
            )));
        }
        // (one it was handed with no log, the setting off: another of its version is refused)
        if own.version >= version && rank(own.version, &own.nodes, &own.rules) != mine {
            return Ok(Ok(false));
        }
        if let Err(why) = self.owned_classes_clean(&owned_since(&own), rules) {
            return Ok(Err(format!("{why:#}")));
        }
        let command = crate::control::Command::Replace {
            from: version - 1,
            nodes: nodes.to_vec(),
            rules: rules.clone(),
            before: newest_before(version, before, own.listed()),
        };
        match c.propose(command).await? {
            Ok(()) => Ok(Ok(true)),
            // (another list was given meanwhile, or this one, by another node asked for it)
            Err(why) => Ok(is_last().await?.ok_or(why)),
        }
    }

    /// Whether the node, on a list of version `now` after `since`, `skipped` the list `before` and
    /// has to hear its nodes. Not one that knows its config's list alone and holds nothing: it was
    /// emptied, or is new, and every node may have settled since that list long ago and its nodes
    /// be gone for good. What a peer sent it before it first heard a list counts for nothing:
    /// clients write as it starts. (An empty node counts as one that never held anything, as it
    /// does everywhere: spec/OWNED-CONFIG.md §4, Not covered.)
    fn missed(&self, since: &[Listed], before: &Listed, now: u64) -> bool {
        skipped(since, before, now) && (since.iter().any(|l| l.version > 0) || !self.empty())
    }

    /// Whether the node holds nothing, but for what its peers and clients sent it as it started.
    fn empty(&self) -> bool {
        self.began() || holds_nothing(&self.local)
    }

    /// Whether the node started with nothing, no list either, and has heard of none since.
    fn began(&self) -> bool {
        self.began_empty && !self.looked.load(Ordering::Acquire)
    }

    /// A peer says which list was before the one this node goes by: a node that was given the
    /// list without it, and has not settled, counts the one it skipped (`adopt_after`). A settle
    /// under way records nothing then: it goes by `Members` it no longer has
    /// (`record_handed_off`).
    fn learn_before(&self, m: &Arc<Members>, before: Option<Box<Listed>>) -> Result<()> {
        self.learn_came(m, before.as_deref())?;
        let mut since = self.since.lock().clone();
        // (empty as it was given the list, it was told of the one before and did not miss it)
        let told = m.before.is_some() && since.iter().all(|l| l.version == 0);
        // (none since it settled: it asked whom it knew to ask)
        let Some(before) = before.filter(|b| !told && self.missed(&since, b, m.version)) else {
            return Ok(());
        };
        since.push((*before).clone());
        let mut new = Members::clone(m);
        new.before = Some(before);
        let forgot = self.forgot.lock().clone();
        let came = self.came.lock().clone();
        self.save_placement(&new, false, &since, &forgot, &came)?;
        *self.since.lock() = since;
        self.go_by(new, || {});
        Ok(())
    }

    /// A fresh node (`Came`) that knew of no list before the first it was given hears of one. A settle
    /// under way records nothing then, as it asked none of that list's nodes (`learn_before`).
    fn learn_came(&self, m: &Members, before: Option<&Listed>) -> Result<()> {
        let came = self.came.lock().clone();
        let fresh = came.filter(|c| c.settled.is_none() && c.before.is_none());
        let (Some(mut came), Some(before)) = (fresh, before.cloned()) else {
            return Ok(());
        };
        came.before = Some(before);
        let came = Some(came);
        let (since, forgot) = (self.since.lock().clone(), self.forgot.lock().clone());
        self.save_placement(m, false, &since, &forgot, &came)?;
        *self.came.lock() = came;
        self.go_by(Members::clone(m), || {});
        Ok(())
    }

    /// Goes by `new`, and does `with` as one with it. What the node waits for is of the lists it
    /// knows: itself, till a pass under them (`waited`; Replace rule `waits_anew`).
    fn go_by(&self, new: Members, with: impl FnOnce()) {
        let mut held = [self.repair_waits.lock(), self.hand_off_waits.lock()];
        for waits in &mut held {
            **waits = Ids::from([self.local.cfg.id]);
        }
        *self.members.write() = Arc::new(new);
        with();
    }

    /// Whether the node may go from a list placing streams by `old` to one by `new` (the
    /// OwnedWriter rule `adopt_clean`): `new` drops no owned class of `old` (its streams' nodes
    /// would take plain writes again, and a claim of them by a majority would miss one), and
    /// no owned class it adds names a stream this node holds a plain writer's batch of (a
    /// batch acknowledged on this node alone, which a majority's claim need not meet).
    fn owned_classes_clean(&self, old: &Rules, new: &Rules) -> Result<()> {
        if let Some(k) = old.owned.keys().find(|k| !new.owned.contains_key(*k)) {
            bail!("the list drops the owned class {k:?}: an owned class stays owned");
        }
        if new.owned.keys().all(|k| old.owned.contains_key(k)) {
            return Ok(());
        }
        let store = &self.local.store;
        let newly = |s: &str| owned_by(new, s) && !owned_by(old, s);
        // (every log it holds or keeps a record of, one with no batch durable yet too; one it
        // cannot read refuses the list)
        for l in &store.held_logs()? {
            if l.writer != OWNER && newly(&l.stream) && l.epoch >= store.floor(&l.stream) {
                bail!(
                    "the list makes {:?} owned, and this node holds a plain writer's batch of \
                     it: delete the stream first",
                    l.stream
                );
            }
        }
        Ok(())
    }

    /// Peer `id`'s list as last heard (`peer_lists`; None: it did not answer with one), and the
    /// last it answered with (`peers_newest`, kept while it does not answer).
    fn heard_list(&self, id: u32, list: Option<((u64, u64), &Rules)>) {
        let Some((key, rules)) = list else {
            self.peer_lists.lock().remove(&id);
            return;
        };
        self.peer_lists.lock().insert(id, key);
        // (what it answers now, an older list included: a peer wiped and back on its config)
        self.peers_newest
            .lock()
            .insert(id, (key, Arc::new(rules.clone())));
    }

    /// Whether a claim of `stream` needs only a majority by its owned class (`Mesh::classed`):
    /// the operator's list the node goes by owns it, the node settled under it, and each other
    /// node of the list last answered going by this very list or a newer one, down since or
    /// not (lists never drop an owned class: `owned_classes_clean`; one back takes none before
    /// it goes by the newest, `restart_looks`).
    pub(crate) fn classed(&self, stream: &str) -> bool {
        let m = self.members();
        // (an operator's list alone, version 1 and on: adopted lists persist and never drop an
        // owned class, where a node restarted with another config could go by one that does)
        if m.version == 0 || !owned_by(&m.rules, stream) {
            return false;
        }
        // (settled under it: every node of the stream by each list before, which may hold a
        // plain batch of it and refuse this list, goes by this one, `peers_go_by`)
        if !self.since.lock().is_empty() {
            return false;
        }
        let heard = self.peers_newest.lock();
        // (every node of the list, not the stream's alone: one the list moved the stream from
        // and that refused it, holding a plain batch, is down at the settle, `forget_dropped`,
        // and is heard on the list before)
        m.peers.iter().all(|p| {
            heard.get(&p.cfg.id).is_some_and(|((v, k), r)| {
                // (a newer list goes by its own classes: one that never took this one, a
                // peer gone from its config's list straight to it, does not own the stream)
                (*v > m.version && owned_by(r, stream)) || (*v, *k) == m.key
            })
        })
    }

    /// Whether every peer that may serve a reader goes by the list `m` or a newer
    /// one (Placement rule `settle_waits`): each node of its list answers so, and so does each
    /// node only a list since it last settled names, unless it does not answer at all. One the
    /// newest list drops that is down is forgotten (rule `forget_dropped`): one taken out for
    /// good holds no settle up; back, it is asked as any, and answers nothing till it looked
    /// (`restart_looks`). None: not every one; else those of an earlier list alone, at each
    /// address one gave it, and whether each answered there: the settle follows one that did,
    /// and forgets one that did at none (`silent_of`).
    async fn peers_go_by(&self, m: &Arc<Members>) -> Option<Vec<(Arc<Peer>, bool)>> {
        for p in m.peers.iter() {
            if self.peer_goes_by(p, m).await != Some(true) {
                *self.settle_waits.lock() = Some(p.cfg.id);
                return None;
            }
        }
        let since = self.since.lock().clone();
        let mut dropped: Vec<(Arc<Peer>, bool)> = vec![];
        for l in &since {
            // (a list the node went by is one it could go by, and one it skipped is one its peers
            // did: its nodes are peers)
            let of = peers_of(&self.local.cfg, &l.nodes, &m.peers).unwrap_or_default();
            for p in of
                .iter()
                .filter(|p| !m.peers.iter().any(|q| q.cfg.id == p.cfg.id))
            {
                if dropped.iter().any(|(q, _)| q.cfg == p.cfg) {
                    continue;
                }
                let goes = self.peer_goes_by(p, m).await;
                if goes == Some(false) {
                    *self.settle_waits.lock() = Some(p.cfg.id);
                    return None;
                }
                dropped.push((p.clone(), goes.is_some()));
            }
        }
        // (a fresh node asks the nodes of the list before it came too: a node that settles may have
        // to hear enough of them, `earlier`)
        let came = self.came.lock().clone();
        let before = came.filter(|c| c.settled.is_none()).and_then(|c| c.before);
        for n in before.iter().flat_map(|l| &l.nodes) {
            let l = before.as_ref().expect("its node");
            let known = |q: &Arc<Peer>| q.cfg.id == n.id;
            let me = n.id == self.local.cfg.id;
            if me || m.peers.iter().any(known) || dropped.iter().any(|(q, _)| known(q)) {
                continue;
            }
            let Some(p) = self.listed_peer(m, l, n.id) else {
                continue;
            };
            match self.peer_goes_by(&p, m).await {
                Some(true) => dropped.push((p, true)),
                Some(false) => {
                    *self.settle_waits.lock() = Some(n.id);
                    return None;
                }
                None => dropped.push((p, false)),
            }
        }
        *self.settle_waits.lock() = None;
        Some(dropped)
    }

    /// Whether the peer goes by the list `m` or a newer one, and this node still by `m`. None: it
    /// did not answer.
    async fn peer_goes_by(&self, p: &Peer, m: &Arc<Members>) -> Option<bool> {
        let said = self.ask_list(p).await?;
        let goes = said.as_new_as(m);
        // (what an answer brings is taken here: a peer that gave it may answer no more, and is
        // then forgotten as silent. The settle goes by the lists the node knew: not this one)
        if let Some((version, nodes, rules, before)) = said.sent() {
            // (one it cannot go by: logged there)
            let _ = self.adopt_after(version, nodes, rules, before).await;
        }
        Some(goes && Arc::ptr_eq(&self.members(), m))
    }

    /// Strikes off the nodes this one settled without that are back (OwnedConfig `Meet`, rule
    /// `meet_waits`: crates/models/src/owned_config.rs): each that asked for its log
    /// since, goes by this node's list or a newer one, so takes no plain write by an older, and
    /// has handed off all it held of others' streams (settled), once its log is followed. Asked
    /// only once it asked: a machine lost for good costs no pass a timeout.
    async fn meet_forgotten(&self) -> Result<()> {
        let forgot = self.forgot.lock().clone();
        let asked = self.asked_by.lock().clone();
        let m = self.members();
        let (mut met, mut knew) = (BTreeMap::new(), vec![]);
        // (by the list it is back on, else by the last it was on)
        let last = |id: u32| {
            let mut known =
                (m.nodes.iter()).chain(forgot.lists.iter().rev().flat_map(|(l, ..)| &l.nodes));
            known.find(|n| n.id == id)
        };
        let back = forgot.nodes.iter().filter(|&id| asked.contains(id));
        for n in back.filter_map(|&id| last(id)) {
            let id = n.id;
            // (one whose log does not read keeps no other from being met)
            match self.meet(n, &m).await {
                Ok(Some(of)) => {
                    met.insert(id, of.came);
                    // (it may be the one that knew of another: SettledWithout rule `meets_takes`)
                    if m.member {
                        knew.extend(of.forgot);
                    }
                }
                Ok(None) => {}
                Err(e) => tracing::warn!("node {id}, settled without, is back: {e:#}"),
            }
        }
        let _g = self.adopting.lock().await;
        let now = self.members();
        if met.is_empty() || now.version != m.version {
            return Ok(()); // (a newer list meanwhile: the next pass asks again)
        }
        let mut forgot = self.forgot.lock().clone();
        forgot.strike(&met);
        met.insert(self.local.cfg.id, self.came_until());
        forgot.take(knew, &met);
        let since = self.since.lock().clone();
        self.save_placement(
            &now,
            self.handed_off.load(Ordering::Acquire),
            &since,
            &forgot,
            &self.came.lock().clone(),
        )?;
        *self.forgot.lock() = forgot;
        tracing::info!(nodes = ?met.keys(), "heard the nodes it had settled without");
        Ok(())
    }

    /// Whether the forgotten node `n` is met: it answers, settled by a list as new as `m`'s,
    /// and its log is followed; what it says of itself then. One that does not answer is asked again only
    /// once it asks.
    async fn meet(&self, n: &Member, m: &Members) -> Result<Option<fences::PeerFences>> {
        let p = peers_of(&self.local.cfg, std::slice::from_ref(n), &m.peers)?;
        let p = p.first().context("this node itself")?;
        let Some(said) = self.ask_list(p).await else {
            self.asked_by.lock().remove(&n.id);
            return Ok(None);
        };
        if !said.settled || !said.as_new_as(m) {
            return Ok(None);
        }
        self.repair_peer(p).await?;
        Ok(Some(self.peer_fences(p, m.key).await?))
    }

    /// The nodes the node's settle waits for (the Placement answer's `waits`; the Replace
    /// model's `waits_only`): none once settled; else the peers its last repair pass, hand-off
    /// and `peers_go_by` waited for, and itself for anything else (a look not done yet).
    fn waits(&self) -> Ids {
        waits_of(
            self.handed_off.load(Ordering::Acquire),
            self.looked.load(Ordering::Acquire),
            self.local.cfg.id,
            &self.repair_waits.lock(),
            &self.hand_off_waits.lock(),
            *self.settle_waits.lock(),
        )
    }

    /// Records in `of` whom a pass under the list `m` waited for, if the node goes by it still
    /// (Replace rule `waits_anew`): `go_by` holds `of` as it takes another.
    fn waited(&self, m: &Arc<Members>, of: &parking_lot::Mutex<Ids>, waits: Ids) {
        let mut of = of.lock();
        if Arc::ptr_eq(&self.members(), m) {
            *of = waits;
        }
    }

    /// Whether the node, on its config's list (version 0), agrees with that list's nodes it
    /// heard at its last repair pass (Placement rule `config_agree`: crates/models/src/mesh_b.rs,
    /// `MC_move_join`): none goes by another list (`config_disagree`), and a majority of them,
    /// itself among them, by the very same (`config_majority`). A joiner's config list names
    /// other nodes than the old nodes' own. On an operator's list (a version above 0), true.
    /// Once it agreed it stays agreed till it restarts (`agreed`): a joiner never hears a
    /// majority of its list go by it, and a node that did is one of the cluster's.
    fn config_agrees(&self) -> bool {
        let m = self.members();
        if m.version != 0 || self.agreed.load(Ordering::Acquire) {
            return true;
        }
        let mine = m.key;
        let lists = self.peer_lists.lock();
        let heard: Vec<(u64, u64)> = m
            .peers
            .iter()
            .filter_map(|p| lists.get(&p.cfg.id).copied())
            .collect();
        let agrees = list_agrees(mine, &heard, m.nodes.len());
        if agrees {
            self.agreed.store(true, Ordering::Release);
        }
        agrees
    }

    /// Asks the peers' lists once the node started, and goes by the newest (`repair_peer`'s
    /// adopt): till more than half of its list's nodes, itself among them, are heard (`heard_half`)
    /// it answers no read with nothing more and acknowledges nothing (Placement rule `restart_looks`, `MC_move_end_no_look`: a node
    /// back on a list a newer one dropped it from would answer by it).
    pub(crate) async fn look(&self, read: bool) -> bool {
        self.look_for(read, true).await
    }

    /// `look`; without `fences`, not for the peers' fences. A claim asks its nodes at once: one of
    /// them that took the others' would find that claim's own there, and refuse it
    /// (`owners_keep_the_models_invariants`). A plain write takes them itself (`knows_fence`).
    async fn look_for(&self, read: bool, fences: bool) -> bool {
        // (and, for a read with nothing more, again while on its config's list it does not
        // agree with its list's nodes, as last heard: `config_agrees`, which that read waits
        // on; an append does not, `config_agree` gating no ack)
        let was = self.looked.load(Ordering::Acquire);
        if was && (!read || self.config_agrees()) {
            return true;
        }
        // (one at a time, the first look too: a read or an append that comes while another asks
        // waits for its answer, and goes by it, rather than being refused before it is in or
        // asking every peer again)
        let mut at = self.reasked.lock().await;
        let was = self.looked.load(Ordering::Acquire);
        if was && (!read || self.config_agrees()) {
            return true;
        }
        // (a read's look, the first too, dials a peer marked down: one back within the mark
        // may be the one the read needs, and the read is refused without it)
        let dial_down = was || read;
        if dial_down {
            // (at most once a down mark's time, 250 ms: a read that comes sooner waits out the
            // rest and asks then, not refused for the wait: a peer may just have come back)
            let gap = Duration::from_millis(250);
            if let Some(t) = *at {
                let since = crate::clock::now() - t;
                if since < gap {
                    tokio::time::sleep(gap - since).await;
                }
            }
            *at = Some(crate::clock::now());
        }
        let m = self.members();
        let asks = m.peers.iter().map(|p| async move {
            if dial_down {
                *p.down_until.lock() = None;
            }
            // (an answer that is not a list is none, as a peer that did not answer)
            let said = self.ask_list(p).await;
            self.heard_list(p.cfg.id, said.as_ref().map(|l| (l.key(), l.rules())));
            Some((p.cfg.id, said?))
        });
        // (a read's re-ask ends once the list agrees: a peer that hangs holds up no read whose
        // list a majority already goes by)
        let mut asks: FuturesUnordered<_> = asks.collect();
        let mut heard = Vec::new();
        while let Some(said) = asks.next().await {
            heard.extend(said);
            if was && self.config_agrees() {
                break;
            }
        }
        // (a peer's config's list, version 0, is never adopted: no newer list to take)
        let ids: Vec<u32> = heard.iter().map(|(id, _)| *id).collect();
        let newest = (heard.iter())
            .map(|(_, l)| l)
            .filter(|l| l.version() != 0)
            .map(|l| l.rank())
            .max();
        for (version, nodes, rules, before) in heard.into_iter().filter_map(|(_, l)| l.sent()) {
            let _ = self.adopt_after(version, nodes, rules, before).await;
        }
        // (and it goes by the newest list it heard: one it could not take, a list over a plain
        // batch of a class it makes owned among them, leaves it on its own, by which it
        // acknowledges nothing, rule `restart_looks`; the refusal says why in its log)
        let now = self.members();
        // (more than half of the list it goes by now, itself among them if it is on it: one peer
        // may be as far behind as the node, GroupMove rules `look_half`, `MC_move_look_one`, and
        // `look_taken`, `MC_move_look_before`. Short of it, the next look asks that list's nodes)
        let on = now.nodes.iter().filter(|n| ids.contains(&n.id)).count();
        let mut looked = was || heard_half(on, now.member, now.nodes.len());
        if !was && newest.is_some_and(|r| r > rank(now.version, &now.nodes, &now.rules)) {
            looked = false;
        }
        if looked {
            // (with its first look, the peers' fences if it lost its own: one that goes down
            // before the node's first plain write holds none up. What is missing is asked again)
            if !was
                && fences
                && let Err(e) = self.take_fences(None).await
            {
                tracing::warn!("the peers' fences: {e:#}");
            }
            self.looked.store(true, Ordering::Release);
        }
        looked
    }

    /// Records that the node has handed off and fetched everything under the list `under`,
    /// unless it adopted another meanwhile; `silent`, the nodes an earlier list
    /// names that did not answer (`Forgot`), and what those that did `said`.
    async fn record_handed_off(
        &self,
        under: &Arc<Members>,
        silent: &[u32],
        said: Said,
    ) -> Result<()> {
        let _g = self.adopting.lock().await;
        let m = self.members();
        // (the very list: two may have one version, `adopt_list`; and what the node holds looked at
        // since it took the list, the Replace model's Settled: else the next pass settles)
        let looked = Arc::ptr_eq(&m, under) && !self.look.load(Ordering::Acquire);
        // (from here a copy of a stream it leaves is none, `still_takes`: one before is in
        // `leaving`, and handed off first. Not locked while the placement is written)
        let settles = looked && {
            let mut leaving = self.leaving.lock();
            leaving.settled = leaving.streams.is_empty();
            leaving.settled
        };
        if settles {
            // (settled: the lists before it are done with, OwnedLists `Settle`)
            let was = self.forgot.lock().clone();
            let mut forgot = was.clone();
            let mut came = self.came.lock().clone();
            let fresh = came.as_ref().is_some_and(|c| c.settled.is_none());
            let from = self.settles_from(&said);
            let names = |l: &Listed, id: u32| l.nodes.iter().any(|n| n.id == id);
            // (a spare holds no stream: it keeps no record, which no node put in a lost one's place
            // would ask it to strike, and takes the others' as a list puts it on. One a list leaves
            // out does: its nodes may all be new, and ask it)
            let me = self.local.cfg.id;
            let was_on = !fresh && from.iter().any(|l| names(l, me));
            let kept = |id: &u32| (m.member || was_on) && from.iter().any(|l| names(l, *id));
            let mut silent: Vec<u32> = silent.iter().copied().filter(kept).collect();
            forgot.add(&silent, &said.came, &from);
            // (one that settled under each list too: it may have heard a node that was lost before
            // another, whose stream this list gives it, settled. SettledWithout rule `takes`)
            if m.member {
                forgot.take(said.forgot, &said.came);
            }
            // (what it is a witness of from here on: `Came::blank`)
            if let Some(c) = came.as_mut().filter(|c| c.settled.is_none()) {
                c.settled = Some(Listed {
                    version: m.version,
                    nodes: m.nodes.clone(),
                    rules: m.rules.clone(),
                });
            }
            if let Err(e) = self.save_placement(&m, true, &[], &forgot, &came) {
                self.leaving.lock().settled = false;
                return Err(e);
            }
            // (before `since` goes: a promise names the one or refuses by the other)
            let taken = forgot.nodes.iter().copied();
            join(
                &mut silent,
                taken.filter(|id| !was.nodes.contains(id)).collect(),
            );
            *self.forgot.lock() = forgot;
            self.asked_by.lock().retain(|id| !silent.contains(id));
            // (named before `since` goes: a page reads them in the other order, `goes_by`)
            if let Some(left) = self.since.lock().last() {
                // (`before` is as new or newer: a node that held nothing counts none it missed)
                let from = m.before.as_deref().unwrap_or(left).clone();
                *self.settled_from.lock() = Some(from);
            }
            self.since.lock().clear();
            *self.came.lock() = came;
            if !silent.is_empty() {
                tracing::warn!(
                    nodes = ?silent,
                    "settled without nodes an earlier list names, which do not answer: a stream \
                     of theirs that no owner has held, or that most of its nodes are of them, is \
                     not claimed till they are back, or an empty node in the place of each"
                );
            }
            self.old_peers.lock().clear();
            self.handed_off.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// A newer list of nodes that places streams as the node's list does (`adopt_list`).
    pub async fn adopt(&self, version: u64, nodes: Vec<Member>) -> Result<bool> {
        let rules = self.members().rules.clone();
        self.adopt_list(version, nodes, rules).await
    }

    fn save_placement(
        &self,
        m: &Members,
        handed_off: bool,
        since: &[Listed],
        forgot: &Forgot,
        came: &Option<Came>,
    ) -> Result<()> {
        let f = PlacementFile {
            format: PLACEMENT_FORMAT,
            version: m.version,
            nodes: m.nodes.clone(),
            rules: m.rules.clone(),
            handed_off,
            since: since.to_vec(),
            forgot: forgot.clone(),
            before: m.before.clone(),
            came: came.clone(),
        };
        let db = self.local.store.db();
        db.set_placement(&serde_json::to_vec_pretty(&f)?)
    }

    /// Hands off the streams this node holds and is no longer a node of, and gives up those
    /// their nodes now hold whole (the Placement model in crates/models/src/mesh_b.rs, VouchFor and Release). Returns how
    /// many it gave up, and what stood in the way of the others: they are tried again by the
    /// next pass.
    pub async fn hand_off(&self) -> (u64, Vec<String>) {
        let _g = self.repair_lock.lock().await;
        // (a fenced node releases nothing, nor checkpoints or writes the placement: it waits
        // for its restart; checked under the lock, so a fence set during a repair pass holds)
        if self.local.is_fatal() {
            *self.hand_off_waits.lock() = Ids::from([self.local.cfg.id]);
            return (
                0,
                vec!["the storage is fenced: nothing is handed off".into()],
            );
        }
        // which they are: every stream is looked at once after the list changed (a read of
        // every dormant stream's summary), not by every pass
        let mut errors = vec![];
        let (under, looks) = {
            let _list = self.hand_off_waits.lock();
            let due = !self.unread.lock().waits();
            let looks = due && self.look.swap(false, Ordering::AcqRel);
            (self.members(), looks)
        };
        let version = under.version;
        if looks {
            // (a stream that does not read says nothing of whether it is leaving: those that do
            // go, a later pass looks again, and nothing is settled till a look read them all:
            // the Placement model, `whole_look`)
            let (held, unread) = self.unread.lock().look(&self.local.store);
            let held = held.into_iter().map(|f| f.log.stream);
            let held: BTreeSet<String> = held.filter(|s| !self.holds(s)).collect();
            self.leaving.lock().streams.extend(held);
            if let Some(e) = unread {
                self.look.store(true, Ordering::Release);
                let e = format!("looking for the streams to hand off: {e}");
                tracing::warn!("{e}");
                errors.push(e);
            }
        }
        let leaving: Vec<String> = self.leaving.lock().streams.iter().cloned().collect();
        let (mut gave, mut waits) = (0, Ids::new());
        for stream in leaving {
            // (a newer list may have made the stream this node's again)
            if self.holds(&stream) {
                self.leaving.lock().streams.remove(&stream);
                continue;
            }
            let done = self.hand_off_stream(&stream, &under).await;
            // (not done: a write of it is in flight, or it changed meanwhile; the next pass)
            waits.extend(hand_off_waits(&done, self.local.cfg.id));
            match done {
                Ok(done) => gave += done as u64,
                Err(e) => errors.push(format!("handing off stream {stream:?}: {e:#}")),
            }
        }
        if self.look.load(Ordering::Acquire) {
            waits.insert(self.local.cfg.id);
        }
        self.waited(&under, &self.hand_off_waits, waits);
        self.released.fetch_add(gave, Ordering::Relaxed);
        // all handed off and every peer followed under this list: a restart need not look or
        // follow again. Written once, after a checkpoint: what the store gave up and where
        // it stands in its peers' logs is on disk before the file says so
        let m = self.members();
        let done = m.version == version
            && self.leaving.lock().streams.is_empty()
            && !self.look.load(Ordering::Acquire)
            && self.followed.load(Ordering::Acquire);
        // (and every peer goes by this list or a newer one: one that settled acknowledges by
        // its list alone, and a reader going by a peer's older list must find what it
        // acknowledged, Placement rule `settle_waits`, MC_move_end_settle_early)
        if done
            && !self.handed_off.load(Ordering::Acquire)
            && let Some(dropped) = self.peers_go_by(&m).await
        {
            // (follow every peer's log once more, now that every peer goes by this list or a
            // newer one: a peer can have accepted a batch of an older list after the repair
            // pass that set `followed` and before it adopted this list. `Node::owned_control`
            // names the lists current after its durable step, so a batch stored across
            // adoption replies with the new list (its owner needs the new majority too); one
            // whose reply still names the old list was durable before adoption and this
            // follow sees it. Clearing `since` on that stale follow would let an owner
            // acknowledge a batch the new list's claim never sees:
            // crates/models/src/owned_skew.rs `OwnedSkew`, `fresh_follow`.)
            let left: Vec<_> = (dropped.iter().filter(|(_, answered)| *answered))
                .map(|(p, _)| p.clone())
                .collect();
            let (mut follow_errors, mut follow_waits) = self.follow_all(&m, &left).await;
            let silent = silent_of(dropped.iter().map(|(p, answered)| (p.cfg.id, *answered)));
            let mut said = Said::default();
            // (then the owners' logs, of the streams that follow brought too: a batch is held
            // only with the log that names it. They are followed once more between the look and
            // the taking: OwnedSettle rule `look_first`)
            if follow_errors.is_empty() {
                let sources: Vec<_> = m.peers.iter().chain(&left).cloned().collect();
                let pulled = self.pull_copies(&sources).await.map(|(copies, of)| {
                    said = of;
                    copies
                });
                if matches!(&pulled, Ok(copies) if !copies.is_empty()) {
                    (follow_errors, follow_waits) = self.follow_all(&m, &left).await;
                }
                let took = match pulled {
                    Ok(copies) if follow_errors.is_empty() => self.take_copies(&m, copies).await,
                    Ok(_) => Ok(()),
                    Err(e) => Err(e),
                };
                if let Err(e) = took {
                    follow_waits.insert(self.local.cfg.id);
                    follow_errors.push(format!("{e:#}"));
                }
            }
            let followed = follow_errors.is_empty();
            if let Some(&first) = follow_waits.first() {
                *self.settle_waits.lock() = Some(first);
            }
            errors.extend(follow_errors);
            if followed {
                let saved = async {
                    self.local.checkpoint().await?;
                    self.record_handed_off(&m, &silent, said).await
                };
                errors.extend(saved.await.err().map(|e| format!("the placement: {e:#}")));
            }
        }
        for e in &errors {
            tracing::warn!("{e}");
        }
        (gave, errors)
    }

    /// The controller's own loop, if `replace_after_ms` is set: a probe, then `replace`, every
    /// repair interval, for as long as the node is held. Apart from repair: whether a peer
    /// answers is not how long a repair pass takes.
    pub fn spawn_controller(self: &Arc<Self>) {
        if self.local.cfg.replace_after_ms.is_none() {
            return;
        }
        let node = Arc::downgrade(self);
        let every = Duration::from_millis(self.local.cfg.repair_interval_ms.max(50));
        tokio::spawn(async move {
            while let Some(n) = async {
                tokio::time::sleep(every).await;
                node.upgrade()
            }
            .await
            {
                n.probe().await;
                n.replace().await;
            }
        });
    }

    /// The controller's probe (the Replace model in crates/models/src/mesh_b.rs, the deciders' view): asks every peer of
    /// the list for its list at once, and notes when each answers, what it goes by and whether
    /// it has settled, or that it missed this probe. Apart from the repair pass, so a peer's
    /// fetch or another's timeout never ages the others' answers.
    pub async fn probe(&self) {
        let m = self.members();
        let asks = m
            .peers
            .iter()
            .map(|p| async move { (p.cfg.id, self.ask_list(p).await) });
        for (id, answer) in futures::future::join_all(asks).await {
            // (the list a peer goes by, adopted once `heard` is let go)
            let list = {
                let mut heard = self.heard.lock();
                let h = heard.entry(id).or_insert(Heard {
                    at: self.local.started,
                    list: (0, 0),
                    settled: false,
                    waits: Ids::new(),
                    missed: 0,
                });
                match answer {
                    Some(said) => {
                        *h = Heard {
                            at: crate::clock::now(),
                            list: said.rank(),
                            settled: said.settled,
                            waits: said.waits.iter().copied().collect(),
                            missed: 0,
                        };
                        said.sent()
                    }
                    None => {
                        h.missed += 1;
                        None
                    }
                }
            };
            if let Some((version, nodes, rules, before)) = list {
                let _ = self.adopt_after(version, nodes, rules, before).await;
            }
        }
    }

    /// The controller (docs/ARCHITECTURE.md, "Replacing a node that stays unreachable";
    /// the Replace model in crates/models/src/mesh_b.rs), after each probe. Every node goes by the list the control
    /// plane gave last, if it is newer than its own (Publish: the leader may stop before any
    /// peer had it to pass on). The leader, if `replace_after_ms` is set, replaces the node
    /// `replacement` names: it commits the list without it (`Command::Replace`, refused if
    /// another leader gave one from a newer list) and goes by it; the others pull it, and the
    /// hand-off and repair of any new list bring each stream back to its copies.
    pub async fn replace(&self) {
        let (Some(grace), Some(c)) = (self.local.cfg.replace_after_ms, self.consensus.get()) else {
            return;
        };
        self.go_by_log().await;
        let m = self.members();
        if !decides(m.version, m.member, c.leader(), self.local.cfg.id) {
            return;
        }
        let list = rank(m.version, &m.nodes, &m.rules);
        let now = crate::clock::now();
        let heard = self.heard.lock().clone();
        let mine = Heard {
            at: now,
            list,
            settled: self.handed_off.load(Ordering::Acquire),
            waits: self.waits(),
            missed: 0,
        };
        let grace = Duration::from_millis(grace);
        let gone = replacement(
            self.local.cfg.id,
            &m.nodes,
            &m.rules,
            list,
            &heard,
            self.local.started,
            now,
            grace,
        );
        // (and the leader itself: one that waits for the node gone as its peers do)
        let Some(gone) = gone.filter(|&x| settles(&mine, list, x)) else {
            return;
        };
        let nodes = without(&m.nodes, gone);
        let command = replaces(&m, nodes.clone());
        // refused (a list was given from a newer one), or no leader took it in time
        let took = c.propose(command).await;
        let took = took.unwrap_or_else(|e| Err(format!("no leader took it: {e:#}")));
        if let Err(why) = took {
            tracing::warn!("node {gone} is not replaced: {why}");
            return;
        }
        self.replaced.fetch_add(1, Ordering::Relaxed);
        let version = m.version + 1;
        tracing::warn!(
            node = gone,
            version,
            "node {gone} did not answer for {grace:?}: every node goes by the list without it"
        );
        let _ = self.adopt_list(version, nodes, m.rules.clone()).await; // (one it cannot go by: logged there)
    }

    /// Hands one stream off to its nodes: each is asked which of the batches this node holds
    /// it lacks, and is handed those; then the stream is given up, if it is still what was
    /// handed off (`Store::release`). False: not yet (a write of it is in flight, or it
    /// changed meanwhile).
    async fn hand_off_stream(&self, stream: &str, under: &Arc<Members>) -> Result<bool> {
        let Some(found) = self.local.store.held(stream) else {
            return Ok(false);
        };
        let peers = self.holders(stream);
        anyhow::ensure!(!peers.is_empty() || found.0 == 0, "it has no node");
        for f in self.local.store.frontiers(Some(stream))? {
            let mut from = 0;
            loop {
                let page = self.local.store.ids(&f.log, from, HAND_OFF_PAGE);
                let page = page.map_err(anyhow::Error::msg)?;
                let Some(last) = page.last() else { break };
                from = last.0 + last.1 as u64;
                let ask = Control::Lacks {
                    log: f.log.clone(),
                    batches: page.iter().map(|b| (b.0, b.2)).collect(),
                };
                for p in &peers {
                    let answer = self.peer_control(p, &ask).await;
                    let answer = answer.context(PeerFailed(p.cfg.id))?;
                    let answer: ControlResp = serde_json::from_slice(&answer.body)?;
                    let seqs = answer.lacks().context("not an answer to what it lacks")?;
                    // several at a time: the node's log commits them together, where one
                    // after another each waited for an fsync of its own
                    let hand = |first_seq| {
                        let id = BatchId {
                            log: f.log.clone(),
                            first_seq,
                        };
                        async move {
                            let b = self
                                .local
                                .store
                                .get(&id)
                                .context("a batch it held is gone")?;
                            // (unfenced, as repair: the node may hold a newer epoch of its
                            // writer, and this one may be acknowledged)
                            let (kind, body) =
                                replicate::replicate_one(self.local.cfg.id | HANDOFF, &b);
                            let ack = self.peer_call(p, kind, body).await;
                            let ack = Ack::decode(ack.context(PeerFailed(p.cfg.id))?.body)?;
                            let took = ack.confirms(b.ident(), p.cfg.id);
                            anyhow::ensure!(took, "node {} did not take {id:?}: {ack:?}", p.cfg.id);
                            Ok(())
                        }
                    };
                    let mut handed = futures::stream::iter(seqs.into_iter().map(hand))
                        .buffer_unordered(HAND_OFF_AT_ONCE);
                    while let Some(took) = handed.next().await {
                        took?;
                    }
                }
            }
        }
        // an owned stream's copy after its batches: each node says it holds what it took
        // (`LocalNode::handed_copy`). One fenced at a newer owner keeps its own.
        if let Some(own) = self.local.handed_copy(stream)? {
            for p in &peers {
                let answer = self.peer_control(p, &own).await;
                let answer = answer.context(PeerFailed(p.cfg.id))?;
                let answer: ControlResp = serde_json::from_slice(&answer.body)?;
                let keeps = |r: &Refused| matches!(r, Refused::Fenced(_) | Refused::Deleted(_));
                let took = matches!(&answer, ControlResp::Copy { refused, .. } if refused.as_ref().is_none_or(keeps));
                let id = p.cfg.id;
                anyhow::ensure!(took, "node {id} took no copy of {stream:?}: {answer:?}");
            }
        }
        // by the list the vouches were asked under (the Placement model in crates/models/src/mesh_b.rs: Learn voids
        // them): a newer one may have made the stream this node's again, and a batch it
        // took since was vouched for by no one. No list is adopted while this looks.
        // (a release renews this node's `asker` before it lets a list in: one that gives the
        // stream back is repaired from its peers' start, and no repair runs till this pass
        // ends, `repair_lock`)
        let gave = {
            let _g = self.adopting.lock().await;
            // (nor fenced while it waited on its peers: nothing more changes on its disk)
            let gives = Arc::ptr_eq(&self.members(), under)
                && !self.holds(stream)
                && !self.local.is_fatal();
            // (and an owned stream's copy, before a list can give it back: OwnedLists. First:
            // a copy that says it holds none outranks no one, whatever the node still holds;
            // one that failed to store, or a crash before it, leaves the batches it vouches for)
            if gives {
                self.local.released(stream).await?;
            }
            // (off `leaving` in one step with it: a copy stored before is why it is not given up,
            // and one stored right after puts the stream there again, Placement rule
            // `forgets_at_once`. No settle comes between: one holds `adopting`)
            let gave = gives && {
                let mut leaving = self.leaving.lock();
                let gave = self.local.store.release(stream, found);
                if gave {
                    leaving.streams.remove(stream);
                }
                gave
            };
            self.gave_up.fetch_add(gave as u64, Ordering::AcqRel);
            gave
        };
        if gave {
            // what the node keeps of the stream outside its log
            if let Some(d) = &self.local.dedup {
                d.lock().forget(stream);
            }
            if let Some(m) = self.local.compact.get(stream) {
                m.lock().clear();
            }
        }
        Ok(gave)
    }

    /// The peers this node hands a batch of the stream it accepted: the stream's other nodes.
    /// A record of the nodes' own goes to one peer per failure domain other than this
    /// node's, up to `target_copies - 1` of them (repair takes it to the rest).
    fn targets(&self, stream: &str) -> Vec<Arc<Peer>> {
        if !stream.starts_with("__") {
            return self.holders(stream);
        }
        let m = self.members();
        let mut seen = HashSet::from([m.domain.clone()]);
        let mut out = Vec::new();
        for p in &m.peers {
            if out.len() + 1 >= m.rules.target_copies as usize {
                break;
            }
            if seen.insert(p.cfg.domain.clone()) {
                out.push(p.clone());
            }
        }
        out
    }

    /// A request from `ident` about `stream` goes to one of the stream's nodes: this node
    /// does not hold it. A peer's request is answered here whatever it is about: a peer asks
    /// for what this node has (repair, a delete's count), and a request it passed on is not
    /// passed on again.
    fn passes_on(&self, ident: Ident, stream: &str) -> bool {
        !matches!(ident, Ident::Peer(..)) && !self.holds(stream)
    }

    /// Passes a request about a stream this node does not hold to one of the stream's nodes,
    /// the first that answers, and returns its answer as it is; an answer `next` says is none
    /// (an append's unknown outcome) goes to the stream's next node, and is the answer if
    /// none has a better one. An error: none answered. `once`: a request to be applied at
    /// most once goes to the first node that takes the dial and to no other, as
    /// `MeshClient::once` sends it (leader0-models `deletes/Asked`, rule Once).
    async fn forward(
        &self,
        stream: &str,
        kind: Kind,
        body: Bytes,
        next: impl Fn(&Frame) -> bool,
        once: bool,
    ) -> Result<Frame> {
        self.forwarded.fetch_add(1, Ordering::Relaxed);
        let mut last = Err(anyhow::anyhow!("stream {stream:?} has no node"));
        for p in self.holders(stream) {
            // (a node that does not take the dial was sent nothing)
            if once && let Err(e) = self.peer_client(&p).await {
                last = Err(e.context(format!("node {}", p.cfg.id)));
                continue;
            }
            match self.peer_raw(&p, kind, body.clone()).await {
                Ok(f) if !next(&f) => return Ok(f),
                Ok(f) => last = Ok(f),
                Err(e) => {
                    // (`peer_raw` dropped its connection if it failed, and only that one: the
                    // next request dials, and a node that does not take the dial is left alone
                    // for a moment by `peer_client`; leader0-models `peer_link`)
                    if once {
                        let id = p.cfg.id;
                        return Err(e.context(format!(
                            "outcome unknown: node {id} was sent the request and did not answer"
                        )));
                    }
                    if last.is_err() {
                        last = Err(e.context(format!("node {}", p.cfg.id)));
                    }
                }
            }
        }
        last.map_err(|e| e.context(format!("none of stream {stream:?}'s nodes answered")))
    }
}

impl<T: Tenancy> NodeOf<T> {
    pub async fn append(self: &Arc<Self>, copies: u8, bytes: Bytes) -> Ack {
        let targets = match Batch::stream_of(&bytes).map(std::str::from_utf8) {
            Some(Ok(stream)) => self.targets(stream),
            _ => vec![], // (it does not parse: rejected below)
        };
        self.append_to(copies, bytes, targets).await
    }

    /// Accepts a batch: this node's copy, and one on each of `targets`, acknowledged at
    /// `copies` of them in distinct failure domains (`leader0_append_seconds` times it).
    async fn append_to(self: &Arc<Self>, copies: u8, bytes: Bytes, targets: Vec<Arc<Peer>>) -> Ack {
        let t = crate::clock::now();
        let ack = self.append_timed(copies, bytes, targets).await;
        self.local.appended(&ack, t);
        ack
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// A peer holds other bytes than `ours` under its identity (this node was down while they
    /// were acknowledged, then a writer reused the identity here). Repair cannot
    /// see this: the frontiers agree. If a strict majority of the stream's nodes hold one other batch
    /// there, that batch is logged as a replacement and takes ours' place.
    /// Limitation: a majority of nodes, so an ack at `copies` > n/2 always wins (2 of 3); a crash
    /// before it settles leaves the conflict, which a per-log content digest in repair would find
    /// (the Replication model's `repair_compares`, mesh/MC_contested_restart).
    async fn yield_to_majority(&self, ours: &Batch) -> Result<()> {
        let ask = Control::Fetch {
            ids: vec![ours.id.clone()],
        };
        let peers = self.holders(&ours.id.log.stream);
        // (a node off the stream's list, its batches not handed off yet, is none of its
        // nodes: it counted itself, and two of three were no majority of four, the review of
        // an earlier change, L3)
        let mine = self.holds(&ours.id.log.stream);
        let mut held: Vec<Batch> = vec![];
        for p in &peers {
            if let Ok(f) = self.peer_control(p, &ask).await
                && f.kind == Kind::Batches
                && !f.body.is_empty()
            {
                held.push(Batch::parse(f.body.slice(4..))?);
            }
        }
        let n = peers.len() + usize::from(mine);
        // its own copy counts: the majority's bytes may be this node's, which settles it
        // (the Replication model's `own_majority`: `replace_with` refuses a node's own bytes)
        if mine {
            held.push(ours.clone());
        }
        let Some(theirs) = held
            .iter()
            .find(|b| 2 * held.iter().filter(|x| x.ident() == b.ident()).count() > n)
        else {
            bail!("no batch is held by a majority of {n} nodes");
        };
        if theirs.ident() == ours.ident() {
            return Ok(());
        }
        self.local.replace_with(theirs).await?;
        tracing::warn!(
            "{:?}: replaced bytes a majority does not hold with theirs",
            ours.id
        );
        Ok(())
    }

    /// A peer answered Conflict to `ours`: served to no reader until a majority settles it
    /// (`LocalNode::contest`), tried now and again on each repair pass (`settle_contested`).
    pub(super) async fn contested(&self, ours: &Batch) {
        self.local.contest(ours);
        match self.yield_to_majority(ours).await {
            Ok(()) => self.local.settle(&ours.id),
            Err(e) => tracing::warn!("conflict at {:?} unresolved: {e}", ours.id),
        }
    }

    /// Tries again each contested batch (the Replication model's `contested_retry`: a yield
    /// that found no majority, a partition or a peer down, is never tried again otherwise, and
    /// the batch would be hidden, or before it served, for good). One this node no longer
    /// holds (replaced, retention) is settled too.
    /// Limitation: `CONTESTED_PER_PASS` a pass, each asking every holder (a peer down costs its
    /// timeout): a pass under a partition is bounded; the rest wait for the next. Each pass
    /// starts where the last stopped (the review of an earlier change, M1: the set's order is the same each
    /// pass, and 16 that never settle hid every one past them for good): while the set holds,
    /// each is tried within one pass in 16.
    async fn settle_contested(&self) {
        let mut all = self.local.contested();
        if all.is_empty() {
            return;
        }
        let from = self
            .contested_from
            .fetch_add(CONTESTED_PER_PASS, Ordering::Relaxed);
        let start = from % all.len();
        all.rotate_left(start);
        for (id, ident) in all.into_iter().take(CONTESTED_PER_PASS) {
            let ours = self.local.store.get(&id).filter(|b| b.ident() == ident);
            // (one it knows acknowledged is never in the set: `contest` and `settle_due` skip it)
            let settled = match ours {
                Some(b) => self.yield_to_majority(&b).await,
                None => Ok(()),
            };
            match settled {
                Ok(()) => self.local.settle(&id),
                Err(e) => tracing::debug!("conflict at {id:?} unresolved: {e}"),
            }
        }
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// Logs in the place of `id`'s copy here (at `lsn`), which does not read, the bytes a peer
    /// holds of it, if they are those this node acknowledged (the Scrub model, Restore:
    /// `same_ident`). Till then the damaged copy stays where it is (`keep_until_replaced`): it
    /// is what this node answered for, and a read of it fails rather than finding nothing.
    async fn restore(&self, id: &BatchId, lsn: u64) -> Result<()> {
        let ask = Control::Fetch {
            ids: vec![id.clone()],
        };
        // (why each peer that could not be asked was not: one down, or whose copy does not
        // read either, is not one that does not hold the bytes)
        let mut unasked = vec![];
        for p in self.holders(&id.log.stream) {
            // (a peer whose copy does not read either answers an error: Store::try_get)
            let f = match self.peer_control(&p, &ask).await {
                Ok(f) => f,
                Err(e) => {
                    unasked.push(format!("node {}: {e:#}", p.cfg.id));
                    continue;
                }
            };
            if f.kind != Kind::Batches || f.body.len() <= 4 {
                continue;
            }
            let theirs = Batch::parse(f.body.slice(4..))?;
            if self.local.restore_with(lsn, theirs).await? {
                return Ok(());
            }
        }
        match unasked.is_empty() {
            true => bail!("no peer holds the bytes this node acknowledged"),
            false => bail!("no peer answered with them ({})", unasked.join("; ")),
        }
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// Anti-entropy: pull every batch a peer made durable since our cursor that
    /// we lack. Peers' inventories are their local WAL order, so after a
    /// restart (cursor 0) this is a full scan, otherwise an incremental tail.
    pub async fn repair_pass(&self) -> (u64, Vec<String>) {
        let _g = self.repair_lock.lock().await;
        let started = crate::clock::now();
        self.prune_acked();
        let looked = self.look(false).await;
        let mut fetched = 0;
        let mut errors = Vec::new();
        // (not by a list that may be older than its peers')
        if looked && let Err(e) = self.take_fences(None).await {
            // (no error of the pass: a peer of a version without them holds up no settle)
            tracing::warn!("the peers' fences: {e:#}");
        }
        let m = self.members();
        // (after a run with write caching the first only tells them of this start: the second counts,
        // for the streams on none that did not answer too)
        let (mut follow_errors, mut waits) = Default::default();
        for _ in 0..=usize::from(self.catch_up.behind()) {
            let more;
            (more, follow_errors, waits) = self.follow_peers(&m).await;
            fetched += more;
        }
        if self.since.lock().is_empty()
            && self
                .catch_up
                .end(&m.peers.iter().map(|p| p.cfg.id).collect())
        {
            tracing::info!(
                "it followed every other node since its run with write caching: it counts toward \
                 the end of every stream again"
            );
        }
        errors.extend(follow_errors);
        self.settle_contested().await;
        // (what it heard of its config's list, recorded once it agrees: `agreed`)
        self.config_agrees();
        // (a node on its config's list that hears none of that list's nodes says so once: it
        // says nothing more of any read till it does, `config_agrees`)
        let alone = m.version == 0
            && m.nodes.len() > 1
            && !m
                .peers
                .iter()
                .any(|p| self.peer_lists.lock().contains_key(&p.cfg.id));
        if alone && !self.said_alone.swap(true, Ordering::AcqRel) {
            tracing::warn!(
                "this node goes by its config's list of {} nodes and hears none of the others: \
                 it says nothing more of any read till a majority of them go by the same list \
                 (a node added to a cluster names the cluster's nodes in its config)",
                m.nodes.len()
            );
        }
        // every peer followed to its end under one list (`hand_off` records it once the
        // store's checkpoint has the positions, and it took the owners' logs: `pull_copies`)
        if errors.is_empty() && self.members().version == m.version {
            self.followed.store(true, Ordering::Release);
            *self.filled.lock() = Some(m.key);
        }
        if let Err(e) = self.meet_forgotten().await {
            errors.push(format!("a node it settled without: {e:#}"));
        }
        self.waited(&m, &self.repair_waits, waits);
        self.repair_pass_time.observe_since(started);
        (fetched, errors)
    }

    async fn save_cursor(&self, snapshot: &Arc<Members>, id: u32, boot: u64, next: u64) -> bool {
        let _g = self.adopting.lock().await;
        // RepairSkip MC_c1: a higher rank can win at the same version.
        if !Arc::ptr_eq(&self.members(), snapshot) {
            return false;
        }
        self.local.store.set_peer(id, boot, next);
        true
    }

    /// Follows the peer's log from where the last pass stopped (`Control::Inventory`): compares
    /// the frontiers of the logs it wrote since with ours and fetches only where it holds
    /// sequences we lack. A pass costs O(what the peer logged since), not O(logs): a dormant
    /// stream is not read unless the peer wrote to it. After a peer's restart its log may have
    /// lost an unsynced tail (write caching) and logged other records at those LSNs: the peer
    /// answers from where its log ended when it opened (`rejoin`). This node's position in each
    /// peer's log is in its checkpoint: a new data directory follows every peer from its start.
    async fn repair_peer(&self, p: &Peer) -> Result<u64> {
        // the peer's list of nodes, if it is newer (a node the operator's `place` did not
        // reach learns of the list here; a peer of a version without lists answers an error)
        // (and which list it goes by, `config_agrees`: one that did not answer, none)
        let said = self.ask_list(p).await;
        self.heard_list(p.cfg.id, said.as_ref().map(|l| (l.key(), l.rules())));
        if let Some((version, nodes, rules, before)) = said.and_then(|l| l.sent()) {
            // (one it cannot go by: logged there)
            let _ = self.adopt_after(version, nodes, rules, before).await;
        }
        let id = p.cfg.id;
        let mut fetched = 0;
        // A log the peer could not read keeps the position kept (`save_cursor`) where it is, so
        // that the next pass asks again (the RepairSkip model, `whole_answers`), and not this
        // pass from the logs after it: the error, and where the pass goes on in the peer's log
        let mut failed: Option<(anyhow::Error, (u64, u64))> = None;
        // (all of the peer's log after it, at every pass for as long as it does not read: not
        // again before its time, until which a pass ends at the page that failed)
        let started = crate::clock::now();
        let go_on = (self.past_unread.lock().get(&id)).is_none_or(|at| started >= *at);
        loop {
            // Adoption can rewind every peer. Read the cursor and list as one snapshot,
            // then release the lock before any network or fetch work.
            let (snapshot, incarnation, from, lists) = {
                let _g = self.adopting.lock().await;
                let kept = self.local.store.peer(id).unwrap_or((0, 0));
                let (boot, from) = failed.as_ref().map_or(kept, |f| f.1);
                let m = self.members();
                let mut lists = vec![m.key];
                lists.extend(
                    self.since
                        .lock()
                        .iter()
                        .map(|l| list_key(l.version, &l.nodes, &l.rules)),
                );
                (m, boot, from, lists)
            };
            let req = Control::Inventory {
                from,
                max: INVENTORY_RECORDS,
                incarnation,
                format: INVENTORY_FORMAT,
                asker: self.asker(),
                placement: Some(InventoryPlacement {
                    format: INVENTORY_PLACEMENT_FORMAT,
                    lists,
                }),
            };
            let f = self.peer_control(p, &req).await?;
            let inv = Inventory::decode(&f.body)?;
            self.inventory_frontiers
                .fetch_add(inv.logs.len() as u64, Ordering::Relaxed);
            self.confirm(id, &inv.logs);
            let unread = match self.fetch_missing(p, inv.logs).await {
                Ok(n) => {
                    fetched += n;
                    None
                }
                Err(e) if e.is::<crate::rpc::Remote>() => Some(e),
                Err(e) => return Err(e),
            };
            if let Some(e) = failed.take().map(|f| f.0).or(unread) {
                if !go_on || !Arc::ptr_eq(&self.members(), &snapshot) {
                    return Err(e);
                }
                if inv.next >= inv.end {
                    let now = crate::clock::now();
                    let next = now + past_unread_wait(now - started);
                    self.past_unread.lock().insert(id, next);
                    return Err(e);
                }
                failed = Some((e, (inv.incarnation, inv.next)));
                continue;
            }
            if self
                .save_cursor(&snapshot, id, inv.incarnation, inv.next)
                .await
                && inv.next >= inv.end
            {
                return Ok(fetched);
            }
        }
    }

    /// Fetches from the peer what its frontiers `theirs` hold that ours lack (from our
    /// contiguous end on). One follow fetches a log at a time: several peers hold the same logs,
    /// and are followed at once. A log another follow is fetching is left for the last, waited
    /// for, and looked at again, as the other's peer may fail (the ParallelRepair model,
    /// crates/models/src/parallel_repair.rs, rules `wait`, `release`); the first let go of goes
    /// first, and one not let go of in time is fetched all the same (rule `patience`).
    /// A log the peer answers with an error is not in the others' way: the first such error
    /// comes at the end. Any other (no answer, this node's own) ends it at once.
    async fn fetch_missing(&self, p: &Peer, theirs: Vec<Frontier>) -> Result<u64> {
        let (mut fetched, mut later, mut failed) = (0, Vec::new(), None);
        let mut done = |r: Result<u64>| {
            match r {
                Ok(n) => fetched += n,
                Err(e) if e.is::<crate::rpc::Remote>() => _ = failed.get_or_insert(e),
                Err(e) => return Err(e),
            }
            Ok(())
        };
        for t in theirs {
            // (the Placement model in crates/models/src/mesh_b.rs, Confine: a peer's log holds streams this node does not)
            if !self.holds(&t.log.stream) {
                self.dropped_frontiers.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            if self.local.store.frontier(&t.log).contiguous >= t.high {
                continue; // (nothing to fetch, so none to wait for)
            }
            match self.fetching_of(&t.log).try_lock() {
                Ok(held) => done(self.fetch_log(p, t, Some(held)).await)?,
                Err(_) => later.push(t),
            }
        }
        while !later.is_empty() {
            let any = later.iter().map(|t| self.fetching_of(&t.log).lock());
            let any = futures::future::select_all(any.map(Box::pin));
            let (i, held) = match tokio::time::timeout(self.patience(), any).await {
                Ok((held, i, _)) => (i, Some(held)),
                Err(_) => (0, None),
            };
            let t = later.remove(i);
            done(self.fetch_log(p, t, held).await)?;
        }
        failed.map_or(Ok(fetched), Err)
    }

    /// Fetches from the peer what it holds of one log (its frontier `t`) that this node lacks,
    /// `held` for its first page if no other follow fetches the log. It lets go after each page:
    /// a long log is then fetched by its follows in turn, and none waits for all of it.
    async fn fetch_log(
        &self,
        p: &Peer,
        t: Frontier,
        mut held: Option<tokio::sync::MutexGuard<'_, ()>>,
    ) -> Result<u64> {
        let (mut fetched, mut from, mut first) = (0, 0, true);
        let next = |from| self.local.store.frontier(&t.log).contiguous.max(from);
        loop {
            if !std::mem::take(&mut first) && next(from) < t.high {
                let lock = self.fetching_of(&t.log).lock();
                held = tokio::time::timeout(self.patience(), lock).await.ok();
            }
            // from the first sequence we lack up to the peer's high (nothing, if we lack none;
            // past the last page, if it left a gap)
            from = next(from);
            if from >= t.high {
                break;
            }
            // (with when each was accepted, which it is logged with here: not when repair
            // takes it)
            let req = Control::FetchLog {
                log: t.log.clone(),
                from_seq: from,
                max_bytes: self.local.gate.repair_page(4 << 20),
                times: true,
                end: None,
            };
            let f = self.peer_control(p, &req).await?;
            let (times, all) = match f.kind {
                Kind::TimedBatches => decode_timed_batches(f.body)?,
                k => anyhow::bail!("unexpected fetch response {k:?}"),
            };
            let mut body = &all[..];
            let mut end = from;
            let mut page = Vec::new();
            for i in 0.. {
                if body.len() < 4 {
                    break;
                }
                let n = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
                anyhow::ensure!(body.len() >= 4 + n, "a fetch's batches cut short");
                let mut b = Batch::parse(all.slice_ref(&body[4..4 + n]))?;
                b.accept_ms = times.get(i).copied().filter(|&t| t > 0);
                body = &body[4 + n..];
                end = end.max(b.end_seq());
                // (HoldArena: not one whose arena's start this node has trimmed)
                if !self.local.orphan(&b) {
                    page.push(b);
                }
            }
            // (the write gate's floor, crates/models/src/gate.rs `repair_floor`: the page,
            // counted whole as it is written, must leave what retention needs to free any)
            let bytes = page.iter().map(|b| b.bytes.len() as u64).sum();
            let Some(_taken) = self.local.gate.repair(bytes) else {
                anyhow::bail!(
                    "the disk or the log is under the write gate's floor: repair waits for room"
                );
            };
            // the page's batches go to the log together: one group commit, not one each.
            // Every batch that was stored has its dedup ids recorded, whichever failed
            let stored =
                futures::future::join_all(page.iter().map(|b| self.local.store_local(b, false)));
            let mut failed = None;
            let stored =
                (stored.await.into_iter()).map(|r| r.map_err(|e| failed.get_or_insert(e)).ok());
            for (b, r) in page.iter().zip(stored).filter_map(|(b, r)| Some((b, r?))) {
                match r {
                    Local::Stored => {
                        fetched += 1;
                        p.fetched_bytes
                            .fetch_add(b.bytes.len() as u64, Ordering::Relaxed);
                        self.local.count(&b.id.log.stream, |c| {
                            c.replicated_events += b.kept();
                            c.replicated_bytes += b.bytes.len() as u64;
                        });
                        // as a replica records the ids the origin kept: a node that got the
                        // batch only by repair dedups its events too. Limitation: its ids count
                        // from the repair, so an old batch's are kept up to a window too long
                        // (not one past a gap its writer's newer epoch left: never read)
                        let stranded = self.local.store.stranded(&b.id);
                        if let Some(d) = self.local.dedup.as_ref().filter(|_| !stranded) {
                            let ds: Vec<u64> = digests(b).into_iter().map(|(_, h)| h).collect();
                            d.lock().record(&b.id.log.stream, &ds, dedup_now_s());
                        }
                    }
                    // (what this node forgot is a peer's to keep, not missing here)
                    Local::Duplicate | Local::Expired(_) => {}
                    Local::Conflict(e) | Local::Closed(e) => {
                        tracing::error!("repair conflict from peer {}: {e}", p.cfg.id)
                    }
                }
            }
            failed.map_or(Ok(()), Err)?;
            if end == from {
                break;
            }
            from = end;
            drop(held.take());
        }
        Ok(fetched)
    }
}

impl<T: Tenancy> NodeOf<T> {
    pub async fn spawn_listeners(self: &Arc<Self>) -> Result<()> {
        self.listen(None).await
    }

    /// Starts the control plane and the archive's passes, then the node's listeners
    /// (`LocalNode::listen`).
    pub async fn listen(self: &Arc<Self>, metrics: Option<std::net::TcpListener>) -> Result<()> {
        if self.local.cfg.control {
            self.open_control().await?;
        }
        self.spawn_close_idle();
        // the off-site archive: passes of their own, which nothing waits for (a node opened
        // without its listeners, as a restore's, archives nothing)
        if let Some(every) = self.archive.as_ref().map(|a| a.interval) {
            let node = Arc::downgrade(self);
            tokio::spawn(async move {
                while let Some(node) = node.upgrade() {
                    if let Err(e) = node.archive_pass().await {
                        tracing::warn!("archive: {e:#}; the next pass goes on from there");
                    }
                    drop(node);
                    tokio::time::sleep(every).await;
                }
            });
        }
        self.local.listen(metrics).await
    }

    /// SIGTERM's drain (leader0-node's `sigterm`): `LocalNode::drain`, and meanwhile the
    /// archive and the export handed on (`Archive::leave`) and the control plane left
    /// (`Consensus::leave`: its peers no longer reach it, so it hands on its leadership and
    /// stops its part). It answers the owners' requests it took, as any other; the owners it
    /// holds (`owners`) go with it, and their clients claim again.
    pub async fn drain(&self) -> Result<()> {
        let leave = async {
            let left = self.archive.as_ref().map(|a| a.leave(self.local.cfg.id));
            if let Some(Err(e)) = futures::future::OptionFuture::from(left).await {
                tracing::warn!("archive: a heartbeat is left to lapse: {e:#}");
            }
        };
        let control = async {
            if let Some(c) = self.consensus.get() {
                c.leave().await;
            }
        };
        tokio::join!(self.local.drain(), leave, control).0
    }

    /// How many of its owners' tells run in the background, catching nodes up.
    #[doc(hidden)] // (the tests')
    pub fn catch_ups(&self) -> usize {
        self.owners.catch_ups()
    }

    /// `LocalNode::shutdown`, with the control plane stopped after the listeners and before
    /// the WAL closes.
    pub async fn shutdown(&self) {
        self.local.stop();
        if let Some(c) = self.consensus.get() {
            c.shutdown().await;
        }
        self.local.shutdown().await;
    }

    /// `LocalNode::commit_position`.
    pub async fn commit_position(&self, group: &str, stream: &str, cursor: &Cursor) -> Result<()> {
        self.local.commit_position(group, stream, cursor).await
    }
}

impl<T: Tenancy> NodeOf<T> {
    /// The cluster's nodes by its list, this one first: those an owner on this node asks
    /// (`owner::Mesh`).
    pub(crate) fn owner_ids(&self) -> Vec<u32> {
        let m = self.members();
        let peers = m.peers.iter().map(|p| p.cfg.id);
        std::iter::once(self.local.cfg.id).chain(peers).collect()
    }

    /// Node `id`'s answer to an owner's request `c` (`owner::Mesh::call`): this node's own, as
    /// a peer's request is answered, or a peer's: a `Control::Own` with its batch in binary
    /// (`OwnerReq::Peer`). An error that is
    /// `NotSent`: the peer could not be dialled, or left the list, and was sent nothing.
    pub(crate) async fn owner_call(&self, id: u32, c: Control) -> Result<Frame> {
        if id == self.local.cfg.id {
            return self.local.owner_call(c).await;
        }
        let m = self.members();
        let p = (m.peers.iter().find(|p| p.cfg.id == id).cloned())
            .ok_or_else(|| crate::client::NotSent(anyhow!("node {id} is no peer")))?;
        // (an owner's request names its node, which it dials whatever an earlier dial said, as
        // an SDK's owner did: a node just restarted answers it; and a peer that does not take
        // the dial was sent nothing)
        *p.down_until.lock() = None;
        if let Err(e) = self.peer_client(&p).await {
            return Err(crate::client::NotSent(e).into());
        }
        let (kind, body) = match c {
            Control::Own {
                stream,
                epoch,
                log,
                batch: Some(batch),
                gone,
                acked,
                ckpt,
                handed: false,
            } => {
                let own = Control::Own {
                    stream,
                    epoch,
                    log,
                    batch: None,
                    gone,
                    acked,
                    ckpt,
                    handed: false,
                };
                (Kind::Owner, encode_owner(&OwnerReq::Peer { own }, &batch))
            }
            c => (Kind::Control, Bytes::from(serde_json::to_vec(&c)?)),
        };
        self.peer_raw(&p, kind, body).await
    }
}

impl<T: Tenancy> ext::Ext for NodeOf<T> {
    fn domain(&self) -> String {
        self.members().domain.clone()
    }

    /// The cluster's owner: the multi-node coordinator, over the stream's nodes
    /// (`owner::serve`; crates/models/src/owner_rpc.rs). The hook's default runs one node's owner alone, which
    /// would acknowledge an owned append on one copy.
    fn owner(self: Arc<Self>, req: &OwnerReq, tail: &Bytes) -> Option<BoxFuture<'static, Bytes>> {
        let (req, tail) = (req.clone(), tail.clone());
        Some(Box::pin(async move {
            crate::owner::serve(&self, req, tail).await
        }))
    }

    fn holds(&self, stream: &str) -> bool {
        Self::holds(self, stream)
    }

    fn peer_key(&self, id: u32) -> Option<[u8; 32]> {
        self.members().keys.get(&id).copied()
    }

    fn majority(&self) -> u8 {
        Self::majority(self)
    }

    fn append(self: Arc<Self>, copies: u8, bytes: Bytes) -> BoxFuture<'static, Ack> {
        Box::pin(async move { Self::append(&self, copies, bytes).await })
    }

    fn streams(
        self: Arc<Self>,
        q: (String, String, u32),
    ) -> BoxFuture<'static, Result<(Vec<String>, bool)>> {
        Box::pin(async move { self.streams_of_all(q).await })
    }

    fn durable(&self, batch: &Batch) {
        let Some(a) = &self.archive else { return };
        if batch.id.log.stream == FLOORS {
            for (stream, _, at) in floors_in(batch) {
                a.note_deleted(&stream, at);
            }
        } else if !batch.id.log.stream.starts_with("__") {
            a.note(&batch.id.log);
        }
    }

    fn retained(&self) {
        self.forget_gone();
    }

    fn unready(&self) -> Option<&'static str> {
        let stopped = self.consensus.get().is_some_and(|c| c.stopped());
        stopped.then_some("control plane stopped")
    }

    fn class(&self, stream: &str) -> Option<StreamConfig> {
        let class = self
            .local
            .cfg
            .control
            .then(|| self.plane.state().class(stream))??;
        // (a tenant's audit stream is kept as long as its streams, as plain events)
        let plain = self.local.cfg.audit && crate::control::is_audit(stream.as_bytes());
        Some(StreamConfig {
            retention_ms: class.retention_ms,
            extents: class.extents && !plain,
            // (on a node with no store nothing of the class is put, and nothing dropped)
            tier: class.tier && !plain,
            remote_retention_ms: class.remote_retention_ms,
            ..Default::default()
        })
    }

    fn class_unknown(&self, stream: &str) -> bool {
        Self::class_unknown(self, stream)
    }

    fn suspended(&self, stream: &str) -> Option<crate::control::Suspension> {
        if !self.local.cfg.control {
            return None;
        }
        match self.plane.asked() {
            Some(_) => self.plane.state().suspended(stream),
            // (a node listens once its control plane is open: `open_control`)
            // (by no run: `LocalNode::import` goes through none)
            None => {
                let level = (self.consensus.get()).and_then(|c| c.suspended_unconfirmed(stream));
                let (token, level) = (0, Some(level?));
                Some(crate::control::Suspension { token, level })
            }
        }
    }

    fn owned_class(&self, stream: &str) -> bool {
        owned_by(&self.members().rules, stream)
    }

    fn passes_on(&self, ident: Ident, stream: &str) -> bool {
        Self::passes_on(self, ident, stream)
    }

    fn unsettled(&self, stream: &str) -> bool {
        !self.looked.load(Ordering::Acquire)
            || self.gained(stream)
            // (ListChange rule `fewer_silent`)
            || !self.fewer(stream).is_empty()
            || !self.config_agrees()
            // (Caching rule `follows`)
            || (self.catch_up.behind() && self.catch_up.lacks(&self.others(stream)))
    }

    fn list_key(&self) -> (u64, u64) {
        self.members().key
    }

    fn look(self: Arc<Self>) -> BoxFuture<'static, bool> {
        Box::pin(async move { Self::look(&self, true).await })
    }

    fn peer_holds(&self, peer: u32, stream: &str) -> bool {
        self.holders(stream).iter().any(|p| p.cfg.id == peer)
    }

    fn forward(
        self: Arc<Self>,
        stream: String,
        kind: Kind,
        body: Bytes,
        once: bool,
    ) -> BoxFuture<'static, Result<Frame>> {
        Box::pin(async move {
            match kind {
                Kind::Append => Self::forward(&self, &stream, kind, body, ack_unknown, once).await,
                _ => Self::forward(&self, &stream, kind, body, |_| false, once).await,
            }
        })
    }

    fn relay_feed(
        self: Arc<Self>,
        stream: String,
        req: Frame,
        ident: Ident,
        tx: Out,
    ) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            let traffic = self.local.traffic(ident);
            Self::relay_feed(&self, &stream, req, ident, traffic, tx).await
        })
    }

    fn relay_many(
        self: Arc<Self>,
        req_id: u64,
        ident: Ident,
        tx: Out,
        changes: tokio::sync::mpsc::Receiver<SubscribeMany>,
    ) -> BoxFuture<'static, Option<String>> {
        Box::pin(async move {
            let traffic = self.local.traffic(ident);
            Self::relay_many(&self, req_id, ident, traffic, tx, changes).await
        })
    }

    fn key(&self, token: &str) -> Option<Ident> {
        let k = Presented::parse(token, crate::control::digest)?;
        let taken = self.plane.scope(&k, crate::store::now_ms());
        taken.map(|_| Ident::Key(k))
    }

    fn scope(&self, key: &Presented) -> Option<Scope> {
        self.plane.scope(key, crate::store::now_ms())
    }

    fn admit_rate(
        self: Arc<Self>,
        key: String,
        rate: u64,
        bytes: u64,
    ) -> BoxFuture<'static, Option<u64>> {
        Box::pin(async move { Self::admit_rate(&self, &key, rate, bytes, false).await })
    }

    fn replicate(
        self: Arc<Self>,
        batch: Bytes,
        fenced: bool,
        from: (u32, u64),
        accept: Option<u64>,
    ) -> BoxFuture<'static, Ack> {
        Box::pin(async move { Self::replicate(&self, batch, fenced, from, accept).await })
    }

    fn raft(self: Arc<Self>, from: u32, body: Bytes) -> BoxFuture<'static, Result<Bytes>> {
        Box::pin(async move {
            let c = (self.consensus.get()).context("this node keeps no control plane")?;
            c.receive(u64::from(from), body).await
        })
    }

    fn control(
        self: Arc<Self>,
        c: Control,
        ident: Ident,
    ) -> BoxFuture<'static, Result<ControlResp>> {
        Box::pin(async move { self.control_cluster(c, ident).await })
    }

    fn restore(self: Arc<Self>, id: BatchId, lsn: u64) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move { Self::restore(&self, &id, lsn).await })
    }

    fn replaced(&self, log: &LogId, first_seq: u64) {
        if let Some(a) = &self.archive {
            a.note_replaced(log, first_seq);
        }
    }

    fn metrics(&self, out: &mut String) {
        if let Some(a) = &self.archive {
            a.metrics(self, out);
        }
        T::metrics(&self.tenancy, out);
        // the list of nodes the node goes by, and the streams it is handing off under it
        let (version, leaving) = (self.members().version, self.leaving.lock().streams.len());
        let released = self.released.load(Ordering::Relaxed);
        out.push_str(&format!(
            "# TYPE leader0_placement_version gauge\nleader0_placement_version {version}\n\
             # TYPE leader0_streams_leaving gauge\nleader0_streams_leaving {leaving}\n\
             # TYPE leader0_streams_released_total counter\nleader0_streams_released_total {released}\n"
        ));
        let replaced = self.replaced.load(Ordering::Relaxed);
        out.push_str(&format!(
            "# TYPE leader0_nodes_replaced_total counter\nleader0_nodes_replaced_total {replaced}\n"
        ));
        // the peer the node's settle waits for, still on an older list (`peers_go_by`): one
        // taken out for good is forgotten once a list drops it while it is down
        let waits = self
            .settle_waits
            .lock()
            .map(|id| format!("leader0_settle_waits_for{{node=\"{id}\"}} 1\n"));
        out.push_str("# TYPE leader0_settle_waits_for gauge\n");
        out.push_str(&waits.unwrap_or_default());
        out.push_str("# TYPE leader0_settled_without gauge\n");
        for id in &self.forgot.lock().nodes {
            out.push_str(&format!("leader0_settled_without{{node=\"{id}\"}} 1\n"));
        }
        let looked = self.looked.load(Ordering::Relaxed) as u8;
        out.push_str(&format!(
            "# TYPE leader0_looked gauge\nleader0_looked {looked}\n"
        ));
        // the control plane, on a node that keeps it: how old the node's copy is and whether
        // it knows a leader (a log that failed on its disk stops both for good)
        if self.local.cfg.control {
            let asked = self.plane.asked().map(|at| crate::clock::tokio_now() - at);
            let age = asked
                .unwrap_or_else(|| crate::clock::elapsed(self.local.started))
                .as_secs_f64();
            let leader = self.consensus.get().is_some_and(|c| c.leader().is_some()) as u8;
            let me = Some(self.local.cfg.id as u64);
            let leads = self.consensus.get().is_some_and(|c| c.leader() == me) as u8;
            let rejoining = self.consensus.get().is_some_and(|c| c.rejoining()) as u8;
            let stopped = self.consensus.get().is_some_and(|c| c.stopped()) as u8;
            let pending = self.plane.state().pending().len();
            let audited = self.audited.load(Ordering::Relaxed);
            let terms = self.terms_led.load(Ordering::Relaxed);
            let dropped = self.audit_dropped.load(Ordering::Relaxed);
            let wait = (self.consensus.get().and_then(|c| c.commit_wait()))
                .map_or(0.0, |w| w.as_secs_f64());
            // (who votes, as this node's copy of the log says: `Consensus::members`)
            let members = self
                .consensus
                .get()
                .map(|c| c.members())
                .unwrap_or_default();
            let voter = members.voters.contains(&(self.local.cfg.id as u64)) as u8;
            let (voters, learners) = (members.voters.len(), members.learners.len());
            out.push_str(&format!(
                "# TYPE leader0_control_voter gauge\nleader0_control_voter {voter}\n\
                 # TYPE leader0_control_voters gauge\nleader0_control_voters {voters}\n\
                 # TYPE leader0_control_learners gauge\nleader0_control_learners {learners}\n"
            ));
            out.push_str(&format!(
                "# TYPE leader0_control_commit_wait_seconds gauge\n\
                 leader0_control_commit_wait_seconds {wait:.3}\n\
                 # TYPE leader0_control_confirm_age_seconds gauge\n\
                 leader0_control_confirm_age_seconds {age:.3}\n\
                 # TYPE leader0_control_leader_known gauge\nleader0_control_leader_known {leader}\n\
                 # TYPE leader0_control_leader gauge\nleader0_control_leader {leads}\n\
                 # TYPE leader0_control_rejoining gauge\nleader0_control_rejoining {rejoining}\n\
                 # TYPE leader0_control_stopped gauge\nleader0_control_stopped {stopped}\n\
                 # TYPE leader0_control_terms_led_total counter\n\
                 leader0_control_terms_led_total {terms}\n\
                 # TYPE leader0_audit_pending gauge\nleader0_audit_pending {pending}\n\
                 # TYPE leader0_audit_records_total counter\nleader0_audit_records_total {audited}\n\
                 # TYPE leader0_audit_dropped_total counter\nleader0_audit_dropped_total {dropped}\n"
            ));
        }
        // requests for streams this node does not hold: each cost a hop to one that does
        let forwarded = self.forwarded.load(Ordering::Relaxed);
        out.push_str(&format!(
            "# TYPE leader0_forwarded_total counter\nleader0_forwarded_total {forwarded}\n"
        ));
    }

    fn peer_metrics(&self, out: &mut String) {
        use std::fmt::Write;
        out.push_str("# TYPE leader0_replicate_seconds histogram\n");
        for p in &self.members().peers {
            let peer = format!("peer=\"{}\"", p.cfg.id);
            p.replicate
                .render(out, "leader0_replicate_seconds", &peer, 1e9);
        }
        out.push_str("# TYPE leader0_repair_pass_seconds histogram\n");
        self.repair_pass_time
            .render(out, "leader0_repair_pass_seconds", "", 1e9);
        out.push_str("# TYPE leader0_peer_requests_total counter\n");
        for (kind, count) in [
            ("Placement", &self.placement_requests),
            ("Inventory", &self.inventory_requests),
            ("FetchLog", &self.fetch_requests),
        ] {
            let _ = writeln!(
                out,
                r#"leader0_peer_requests_total{{kind="{kind}"}} {}"#,
                count.load(Ordering::Relaxed)
            );
        }
        for (name, count) in [
            ("leader0_lists_pulled_total", &self.lists_pulled),
            (
                "leader0_inventory_frontiers_total",
                &self.inventory_frontiers,
            ),
            (
                "leader0_inventory_frontiers_dropped_total",
                &self.dropped_frontiers,
            ),
        ] {
            let _ = writeln!(
                out,
                "# TYPE {name} counter\n{name} {}",
                count.load(Ordering::Relaxed)
            );
        }
        // (a batch whose replicates are in flight is not below target yet)
        let under: usize = (self.under.lock().values())
            .map(|m| m.values().filter(|e| e.3).count())
            .sum();
        let _ = writeln!(
            out,
            "# TYPE leader0_under_replicated_batches gauge\nleader0_under_replicated_batches {under}"
        );
        let contested = self.local.contested_count();
        let _ = writeln!(
            out,
            "# TYPE leader0_contested_batches gauge\nleader0_contested_batches {contested}"
        );
        let resent = self.resent.load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "# TYPE leader0_repair_resent_total counter\nleader0_repair_resent_total {resent}"
        );
        out.push_str("# TYPE leader0_repair_fetched_bytes_total counter\n");
        for p in &self.members().peers {
            let n = p.fetched_bytes.load(Ordering::Relaxed);
            let _ = writeln!(
                out,
                "leader0_repair_fetched_bytes_total{{peer=\"{}\"}} {n}",
                p.cfg.id
            );
        }
        out.push_str("# TYPE leader0_peer_up gauge\n");
        for p in &self.members().peers {
            let up = Self::is_up(p) as u8;
            let _ = writeln!(out, "leader0_peer_up{{peer=\"{}\"}} {up}", p.cfg.id);
        }
        let open = |p: &&Arc<Peer>| p.link.lock().as_ref().is_some_and(|c| !c.is_closed());
        let links = self.members().peers.iter().filter(open).count();
        let _ = writeln!(
            out,
            "# TYPE leader0_peer_links gauge\nleader0_peer_links {links}"
        );
    }

    fn oldest_deleted(&self) -> Option<u64> {
        self.archive.as_ref().and_then(|a| a.oldest_deleted())
    }
}

/// Whether a node passed an append answered that it cannot say the batch is stored (its disk
/// failed, or too few copies confirmed): the stream's next node may (`Node::forward`).
fn ack_unknown(f: &Frame) -> bool {
    parse_frame_ack(f).is_ok_and(|a| a.status == AckStatus::Unknown)
}

/// The cluster's tests of the node (`Node`), and of the local node through it.
#[cfg(test)]
// (helpers that only the Enterprise edition's tests use: idle in the Community build)
#[cfg_attr(not(feature = "enterprise"), allow(dead_code, unused_imports))]
// Limitation: its reads of the clock are test-only, so they read it directly as tests/ do;
// route them through `crate::clock` (as the src/ reads are) once a simulated clock drives them
#[allow(clippy::disallowed_methods)]
mod tests;

/// `Control::Voters` on a node that keeps the control plane (`Consensus::members`, `change`):
/// the Voters model's operator steps, through the request an operator's command sends.
#[cfg(test)]
mod model_voters {
    use super::*;

    async fn ask(
        node: &Arc<Node>,
        change: Option<crate::proto::VoterChange>,
    ) -> Result<ControlResp> {
        let body = Bytes::from(serde_json::to_vec(&Control::Voters { change }).unwrap());
        let f = node
            .local
            .handle(Frame::new(Kind::Control, 1, body), Ident::Client)
            .await?;
        ControlResp::decode(&f.body)
    }

    /// Why: an operator reads and changes the voters through any node: it answers what its
    /// copy of the log holds, a change once committed, and a refusal saying "refused:" (the
    /// command line asks again on anything else); a node without the control plane says so.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_voters_are_read_and_a_change_refused_through_the_request() {
        let d = tempfile::tempdir().unwrap();
        let mut c = leader0_node::test_util::single(0, "a", d.path().join("n"), "t".into());
        c.control = true;
        let node = Node::open(c).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let want = serde_json::json!({"op": "voters", "voters": [0], "learners": [], "leader": 0});
        let mut said = None;
        for _ in 0..100 {
            let r = ask(&node, None).await;
            said = r.ok().map(|r| serde_json::to_value(r).unwrap());
            if said.as_ref() == Some(&want) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(said, Some(want));
        let promote = Some(crate::proto::VoterChange::Promote(5));
        let e = ask(&node, promote).await.unwrap_err().to_string();
        assert!(e.contains("refused: node 5 is no learner"), "{e}");
        let mut c = leader0_node::test_util::single(1, "a", d.path().join("m"), "t".into());
        c.control = false;
        let alone = Node::open(c).await.unwrap();
        let e = ask(&alone, None).await.unwrap_err().to_string();
        assert!(e.contains("keeps no control plane"), "{e}");
    }
}

/// A suspended prefix on a node (the Suspend model, crates/models/src/suspend.rs): through the
/// requests an operator's command and a client send.
#[cfg(test)]
mod model_suspend {
    use super::*;
    use crate::control::Level;

    async fn open(dir: &std::path::Path) -> Arc<Node> {
        let mut c = leader0_node::test_util::single(0, "a", dir.into(), "t".into());
        c.control = true;
        let node = Node::open(c).await.unwrap();
        node.spawn_listeners().await.unwrap();
        node
    }

    async fn ask(node: &Arc<Node>, c: &Control, ident: Ident) -> Result<ControlResp> {
        let body = Bytes::from(serde_json::to_vec(c).unwrap());
        let f = Frame::new(Kind::Control, 1, body);
        ControlResp::decode(&node.local.handle(f, ident).await?.body)
    }

    /// Asked again until the control plane leads.
    async fn suspend(node: &Arc<Node>, level: Option<Level>, token: u64) -> Option<String> {
        let c = Control::Suspend {
            prefixes: vec!["a/".into()],
            level,
            token,
            take: false,
        };
        for _ in 0..200 {
            if let Ok(r) = ask(node, &c, Ident::Client).await {
                let ControlResp::Suspended { refused } = r else {
                    panic!("{r:?}")
                };
                // (a node that just started admits a tenant's stream once its copy is confirmed)
                node.consensus.get().unwrap().confirm().await.unwrap();
                return refused;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the control plane does not lead")
    }

    async fn quiet(node: &Arc<Node>, token: u64) -> bool {
        let prefix = "a/".into();
        let asked = Control::Suspension { prefix, token };
        match ask(node, &asked, Ident::Client).await.unwrap() {
            ControlResp::Suspension { quiet, .. } => quiet,
            r => panic!("{r:?}"),
        }
    }

    async fn append(node: &Arc<Node>, stream: &str, writer: &str) -> AckStatus {
        let log = LogId {
            stream: stream.into(),
            writer: writer.into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(1, &b"x"[..])]).unwrap();
        let f = Frame::new(Kind::Append, 1, crate::proto::encode_append(1, &b));
        let f = node.local.handle(f, Ident::Client).await.unwrap();
        parse_frame_ack(&f).unwrap().status
    }

    /// What a client is told of each kind of request to `stream`: a write, a reader's position
    /// (a write that a reader may make), a read.
    async fn told(node: &Arc<Node>, stream: &str, writer: &str) -> [bool; 3] {
        let commit = serde_json::json!({"op": "commit", "stream": stream, "group": "g",
            "cursor": [], "generation": 1});
        let read = serde_json::json!({"op": "read_cursor", "stream": stream, "cursor": [],
            "max_bytes": 1000});
        let mut said = [
            append(node, stream, writer).await == AckStatus::Ok,
            true,
            true,
        ];
        for (i, c) in [(1, commit), (2, read)] {
            let c: Control = serde_json::from_value(c).unwrap();
            let f = Frame::new(Kind::Control, 1, serde_json::to_vec(&c).unwrap().into());
            if let Err(e) = node.local.handle(f, Ident::Client).await {
                let e = e.to_string();
                assert!(e.contains("is suspended: ask again later"), "{e}");
                said[i] = false;
            }
        }
        said
    }

    /// Why: whoever suspended a prefix copies its log, and whatever it does not refuse is lost to
    /// the copy. Every kind of write is refused, reads too once told so, no other stream is,
    /// nor any after it is lifted; and a run that is over changes nothing (`token`,
    /// `by_token`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_suspended_prefix_takes_no_write_until_it_is_lifted() {
        let d = tempfile::tempdir().unwrap();
        let node = open(d.path()).await;
        assert_eq!(suspend(&node, None, 1).await, None);
        assert_eq!(told(&node, "a/s", "w1").await, [true; 3]);
        assert_eq!(suspend(&node, Some(Level::Writes), 2).await, None);
        assert!(quiet(&node, 2).await && !quiet(&node, 1).await);
        assert_eq!(told(&node, "a/s", "w2").await, [false, false, true]);
        assert_eq!(told(&node, "ab/s", "w2").await, [true; 3]);
        assert_eq!(suspend(&node, Some(Level::Reads), 3).await, None);
        assert!(quiet(&node, 3).await);
        assert_eq!(told(&node, "a/s", "w2").await, [false; 3]);
        let why = suspend(&node, None, 2)
            .await
            .expect("a late run is refused");
        assert!(why.contains("a later run"), "{why}");
        assert_eq!(told(&node, "a/s", "w2").await, [false; 3]);
        assert_eq!(suspend(&node, None, 4).await, None);
        assert!(!quiet(&node, 4).await, "lifted is not quiet");
        assert_eq!(told(&node, "a/s", "w2").await, [true; 3]);
    }

    /// Why: a node that starts again serves before its copy is confirmed, and it had said that
    /// the prefix is quiet (`disk`): what its log ever suspended is refused until then.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_started_again_refuses_what_its_disk_suspends() {
        let d = tempfile::tempdir().unwrap();
        let node = open(d.path()).await;
        assert_eq!(suspend(&node, Some(Level::Writes), 1).await, None);
        node.shutdown().await;
        drop(node);
        let node = open(d.path()).await;
        assert_eq!(append(&node, "a/s", "w").await, AckStatus::Unknown);
        let c = node.consensus.get().unwrap();
        assert_eq!(c.suspended_unconfirmed("a/s"), Some(Level::Reads));
        assert_eq!(c.suspended_unconfirmed("b/s"), None);
        // (as it is before the control plane has answered it once)
        node.plane.forget();
        let by_no_run = crate::control::Suspension {
            token: 0,
            level: Some(Level::Reads),
        };
        assert_eq!(ext::Ext::suspended(&*node, "a/s"), Some(by_no_run));
        // (and once it is confirmed, what the copy says)
        assert_eq!(suspend(&node, None, 2).await, None);
        c.confirm().await.unwrap();
        assert_eq!(append(&node, "a/s", "w").await, AckStatus::Ok);
    }

    /// Why: a request admitted before the prefix was suspended writes after it (`drained`): the
    /// node says so only once that one is answered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_is_quiet_once_what_it_admitted_is_answered() {
        let d = tempfile::tempdir().unwrap();
        let node = open(d.path()).await;
        assert_eq!(suspend(&node, None, 1).await, None);
        // (an append waits here once it is admitted)
        let held = node.local.hold_plain_writes().await;
        let n = node.clone();
        let under_way = tokio::spawn(async move { append(&n, "a/s", "w").await });
        while node.local.admissions_now() < 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(suspend(&node, Some(Level::Writes), 2).await, None);
        assert!(!quiet(&node, 2).await);
        assert!(!quiet(&node, 2).await, "asked again, it waits for the same");
        drop(held);
        assert_eq!(under_way.await.unwrap(), AckStatus::Ok);
        assert!(quiet(&node, 2).await);
    }

    /// Why: a feed open since before would go on giving what a suspended stream's readers are to
    /// ask elsewhere. It ends, told so, though nothing is written; and one of an unscoped token
    /// is asked as any other.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_open_feed_ends_once_its_stream_s_reads_are_suspended() {
        let d = tempfile::tempdir().unwrap();
        let node = open(d.path()).await;
        assert_eq!(suspend(&node, None, 1).await, None);
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Frame>(16);
        let sub = serde_json::json!({"stream": "a/s", "cursor": []}).to_string();
        let f = Frame::new(Kind::Subscribe, 7, Bytes::from(sub));
        tokio::spawn(node.local.clone().push_loop(f, Ident::Client, tx));
        assert_eq!(rx.recv().await.unwrap().kind, Kind::Push);
        assert_eq!(suspend(&node, Some(Level::Writes), 2).await, None);
        assert!(quiet(&node, 2).await);
        assert_eq!(append(&node, "a/s", "w").await, AckStatus::Unknown);
        assert_eq!(suspend(&node, Some(Level::Reads), 3).await, None);
        assert!(quiet(&node, 3).await);
        let end = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        let end = end.expect("the feed ends").unwrap();
        assert_eq!(end.kind, Kind::Error);
        assert!(String::from_utf8_lossy(&end.body).contains("suspended"));
    }
}

/// `Node::run` against SIGTERM's rule (leader0-node's `sigterm`): once the node serves, `stop`
/// drains it (`Node::drain`) and `run` says so, true, where a storage fault says false
/// (`tests`, `a_node_run_returns_once_its_storage_faults`).
#[cfg(test)]
mod model_drain {
    use super::*;

    /// Why: SIGTERM ended the node at once, its requests in flight cut.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_told_to_stop_drains_and_its_run_says_so() {
        let d = tempfile::tempdir().unwrap();
        let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.target_copies = 1;
        let (held, at) = leader0_node::test_util::reserve();
        c.listen_tcp = Some(at);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let run = tokio::spawn(Node::run(c, |_| async {
            let _ = stopped.await;
        }));
        // (until it listens or its run ends: a start under a loaded runner took over the 10 s
        // this gave it once, test-community on an earlier change; the cap is a backstop, not a budget)
        let listening = async {
            while tokio::net::TcpStream::connect(at).await.is_err() && !run.is_finished() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let waited = tokio::time::timeout(Duration::from_secs(120), listening).await;
        assert!(
            waited.is_ok() && !run.is_finished(),
            "the node never listened"
        );
        drop(held);
        stop.send(()).unwrap();
        let ran = tokio::time::timeout(Duration::from_secs(10), run).await;
        let ran = ran.expect("run returns once drained").unwrap();
        assert!(matches!(ran, Ok(true)), "{ran:?}");
        assert!(
            tokio::net::TcpStream::connect(at).await.is_err(),
            "it listens on"
        );
    }
}
