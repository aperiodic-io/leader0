//! Which nodes hold a stream (the Placement model in crates/models/src/mesh_b.rs): a cluster may have more nodes than a
//! stream has copies. Every node computes the same answer from the node list and the stream's
//! name alone, so nothing is stored or agreed on per stream.
//!
//! In a list of placement groups (`Rules::groups`; GroupPlace and GroupMove in
//! crates/models/src/groups.rs) a stream's name first chooses a group (`group_of`), and then its
//! nodes among the group's (`nodes_of`): a node shares streams with the nodes of its group alone.

use crate::proto::{Group, Member, Rules};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

/// The nodes `leader0-node place --groups-of` lays a group out with, if not told. Of 12 to 24,
/// the smallest: twelve nodes spread evenly over two, three, four or six failure domains, and
/// - a set of nodes whose loss together loses a stream is one of a group's alone, and at three
///   copies in three domains there are n * g^2 / 27 of them in a cluster of n nodes in groups of
///   g: a quarter as many at 12 as at 24;
/// - a settle waits for 11 nodes, and not 23;
/// - a group is the least a cluster grows by with no stream moved within the other groups.
///
/// What a larger group buys: a dead node's streams go to more nodes (in three domains to the
/// three others of its own, a third more each, where 24 has seven), so a cluster kept fuller than
/// three quarters wants larger ones.
pub const GROUP_NODES: usize = 12;

/// The most a group weighs: `group_of` computes a hash for each unit of weight.
pub const MAX_WEIGHT: u32 = 1024;

/// `nodes` (id, failure domain) with each one's weight for the stream, the heaviest first.
fn by_weight<'a>(stream: &str, nodes: &[(u32, &'a str)]) -> Vec<(u64, u32, &'a str)> {
    let weight = |id: u32| xxhash_rust::xxh3::xxh3_64_with_seed(stream.as_bytes(), id as u64);
    let mut out: Vec<_> = nodes.iter().map(|&(id, d)| (weight(id), id, d)).collect();
    out.sort_unstable_by(|a, b| b.cmp(a)); // (ids are distinct: no tie is left to chance)
    out
}

/// The nodes that hold `stream`, of `nodes` (id, failure domain), in the order a request for
/// it tries them: at most `copies`, one per failure domain (two copies in one domain are lost
/// together, so they count as one, as an ack's copies do).
///
/// Rendezvous hashing: each node's weight for the stream is a hash of the two, and the
/// heaviest nodes take it. A node added to the list takes a share of the streams from the
/// others and moves no stream between them; a node removed gives up only its own.
///
/// The weight is part of the protocol: every node of a cluster, of any version, must compute
/// the same one (xxh3-64 of the name, seeded with the node's id), or two nodes disagree on
/// where a stream is.
pub fn nodes_of(stream: &str, nodes: &[(u32, &str)], copies: usize) -> Vec<u32> {
    let mut domains: Vec<&str> = Vec::with_capacity(copies);
    let mut out = Vec::with_capacity(copies);
    for (_, id, domain) in by_weight(stream, nodes) {
        if out.len() == copies {
            break;
        }
        if !domains.contains(&domain) {
            domains.push(domain);
            out.push(id);
        }
    }
    out
}

/// The placement group that holds `stream`, of `groups` (None: the list has none).
///
/// Rendezvous hashing with weights: a group scores a hash of the stream for each unit of its
/// weight, and the group of the highest score takes it. A unit is a chance like any other, so a
/// group's share is its weight's; and a group's score never falls as its weight rises, so a stream
/// goes from one group to another only if the other weighs more than it did, or the first less
/// (GroupMove's `flows`, crates/models/src/groups.rs). Who is in a group is no part of it: a node
/// that comes or goes changes no stream's group.
///
/// Part of the protocol, as a node's weight is (`nodes_of`): xxh3-64 of the name, seeded with the
/// top bit (no node's id has it, so a group's scores are not its nodes'), the group's id from bit
/// 16, and the unit.
pub fn group_of(stream: &str, groups: &[Group]) -> Option<u32> {
    let score = |g: &Group| {
        let seed = 1 << 63 | (g.id as u64) << 16;
        let unit = |k| xxhash_rust::xxh3::xxh3_64_with_seed(stream.as_bytes(), seed | k as u64);
        (0..g.weight.min(MAX_WEIGHT)).map(unit).max()
    };
    groups.iter().map(|g| (score(g), g.id)).max().map(|g| g.1)
}

/// The nodes that hold `stream` by a list, in the order a request for it tries them: `copies` of
/// its group's (`group_of`), or of all of `nodes` in a list of no groups, by `nodes_of`.
pub fn nodes_among(stream: &str, nodes: &[Member], rules: &Rules, copies: usize) -> Vec<u32> {
    let group = group_of(stream, &rules.groups);
    let its = nodes.iter().filter(|n| n.group == group);
    let its: Vec<(u32, &str)> = its.map(|n| (n.id, &*n.domain)).collect();
    match rules.zones {
        true => nodes_by_zone(stream, &its, copies),
        false => nodes_of(stream, &its, copies),
    }
}

/// `nodes_of` where a failure domain is `region/zone/rack` (`LabelPlace`, crates/models/src/labels.rs):
/// each next node is, of those in a rack the stream has none in, one in a zone that has the fewest
/// of its nodes so far, and there the heaviest. So a zone lost takes as few copies as can be; and
/// a node that comes or goes moves no copy between the others, as with racks alone. Zones of
/// unlike size are not evened (rule `no_sizes`): a node of a small one holds more streams.
fn nodes_by_zone(stream: &str, nodes: &[(u32, &str)], copies: usize) -> Vec<u32> {
    let mut left = by_weight(stream, nodes);
    let mut on: Vec<(u32, &str)> = Vec::with_capacity(copies);
    while on.len() < copies {
        let beside = |d: &str| on.iter().filter(|o| zone_of(o.1) == zone_of(d)).count();
        // (the first of the fewest, so the heaviest)
        let Some(&(_, id, domain)) = left.iter().min_by_key(|n| beside(n.2)) else {
            break;
        };
        on.push((id, domain));
        left.retain(|n| n.2 != domain);
    }
    on.into_iter().map(|n| n.0).collect()
}

/// The zone of a domain `region/zone/rack`: all but its rack.
fn zone_of(domain: &str) -> &str {
    domain.rsplit_once('/').map_or(domain, |d| d.0)
}

/// Its region.
fn region_of(domain: &str) -> &str {
    domain.split('/').next().unwrap_or(domain)
}

/// What an operator is told of a list with zones that holds (`check`): each group, and each number
/// of copies, for which there are too few zones to have one copy in each.
pub fn few_zones(nodes: &[Member], rules: &Rules) -> Vec<String> {
    if !rules.zones {
        return vec![];
    }
    let mut out = vec![];
    for g in &rules.groups {
        let its = nodes.iter().filter(|n| n.group == Some(g.id));
        let zones = its
            .map(|n| zone_of(&n.domain))
            .collect::<BTreeSet<_>>()
            .len();
        let classes = rules.copies.iter().map(|(c, n)| (*n, format!(" ({c})")));
        for (copies, class) in std::iter::once((rules.target_copies, String::new())).chain(classes)
        {
            if zones < copies as usize {
                out.push(format!(
                    "group {} has nodes in {zones} zones: of a stream on {copies} nodes{class}, \
                     some share a zone",
                    g.id
                ));
            }
        }
    }
    out
}

/// Whether a list's groups hold, or why not: each node names one of the list's groups, and each
/// group has nodes in as many failure domains as a stream is on (GroupPlace rule `spans`,
/// crates/models/src/groups.rs), as a stream's copies are all in one group. A list of no groups
/// holds if no node names one.
pub fn check(nodes: &[Member], rules: &Rules) -> Result<(), String> {
    let groups = &rules.groups;
    if !groups.is_sorted_by(|a, b| a.id < b.id) {
        return Err("the groups are not in ascending order of their ids, each given once".into());
    }
    let off = |g: &&Group| !(1..=MAX_WEIGHT).contains(&g.weight);
    if let Some(g) = groups.iter().find(off) {
        let Group { id, weight } = g;
        return Err(format!("group {id} weighs {weight}: 1 to {MAX_WEIGHT}"));
    }
    for n in nodes {
        match n.group {
            None if !groups.is_empty() => {
                return Err(format!("node {} names no group, in a list of groups", n.id));
            }
            Some(g) if !groups.iter().any(|of| of.id == g) => {
                return Err(format!(
                    "node {} names group {g}, which the list has not",
                    n.id
                ));
            }
            _ => {}
        }
    }
    if rules.zones {
        zones_hold(nodes, rules)?;
    }
    let need = rules.most_copies();
    for g in groups {
        let its = nodes.iter().filter(|n| n.group == Some(g.id));
        let domains = its.map(|n| &*n.domain).collect::<BTreeSet<_>>().len();
        if domains < need as usize {
            return Err(format!(
                "group {} has nodes in {domains} failure domains, and a stream is on {need} nodes, \
                 each in its own",
                g.id
            ));
        }
    }
    Ok(())
}

/// Whether each node's domain is `region/zone/rack`.
fn whole(nodes: &[Member]) -> Result<(), String> {
    for n in nodes {
        let parts: Vec<&str> = n.domain.split('/').collect();
        if parts.len() != 3 || parts.contains(&"") {
            return Err(format!(
                "node {}'s domain is {:?}: a list with zones gives each as region/zone/rack",
                n.id, n.domain
            ));
        }
    }
    Ok(())
}

/// Whether a list with zones says where each node is, and has each group in one region, so that no
/// write waits for another (LabelPlace rules `whole_path`, `one_region`).
fn zones_hold(nodes: &[Member], rules: &Rules) -> Result<(), String> {
    if rules.groups.is_empty() {
        return Err("zones are of a list with placement groups, and this one has none".into());
    }
    whole(nodes)?;
    for g in &rules.groups {
        let its = nodes.iter().filter(|n| n.group == Some(g.id));
        let regions: BTreeSet<&str> = its.map(|n| region_of(&n.domain)).collect();
        if regions.len() > 1 {
            let regions: Vec<&str> = regions.into_iter().collect();
            return Err(format!(
                "group {} has nodes in regions {}: a group is in one, as a write waits for its \
                 stream's nodes",
                g.id,
                regions.join(" and ")
            ));
        }
    }
    Ok(())
}

/// Lays the `nodes` that name no group out in new groups of `of` nodes, or more so that none is
/// under it. A failure domain's nodes are dealt over the groups evenly, the domains of most nodes
/// first and what is left of each to the smallest groups: the groups' sizes are even, and so is
/// each domain's share of them, and they hold (`check`) wherever the nodes' domains let them.
///
/// With `zones` (`Rules::zones`) each region's nodes are laid out in groups of their own. A zone's
/// racks are dealt one after another, so where each rack has as many nodes as the others, each zone's
/// are dealt evenly too.
///
/// Nodes that name a group keep it. `had` is the nodes of the list the cluster goes by: one with a
/// group there and none here is refused, not dealt anew, and no new group takes an id of that
/// list's, whose weight and streams would come with it. Refused too if fewer than `of` nodes name
/// none where there are groups (with `zones`, in their region): which one a node joins is for the operator to say.
pub fn lay_out(nodes: &mut [Member], of: usize, had: &[Member], zones: bool) -> Result<(), String> {
    let its: Vec<&Member> = nodes.iter().filter(|n| n.group.is_none()).collect();
    if its.is_empty() {
        return Ok(());
    }
    for h in had {
        if let Some(g) = h.group.filter(|_| its.iter().any(|n| n.id == h.id)) {
            return Err(format!(
                "node {} is in group {g}, and the file does not say so: name the group of each \
                 node that has one",
                h.id
            ));
        }
    }
    if zones {
        whole(nodes)?;
    }
    let region = |n: &Member| match zones {
        true => region_of(&n.domain).to_string(),
        false => String::new(),
    };
    let grouped = || nodes.iter().chain(had).filter(|n| n.group.is_some());
    let there: BTreeSet<String> = grouped().map(region).collect();
    let mut regions: BTreeMap<String, Vec<&Member>> = BTreeMap::new();
    for n in its {
        regions.entry(region(n)).or_default().push(n);
    }
    let highest = grouped().filter_map(|n| n.group).max();
    let mut first = highest.map_or(0, |g| g as u64 + 1);
    let mut group = BTreeMap::new();
    for (region, mut its) in regions {
        if its.len() < of && there.contains(&region) {
            let at = match &*region {
                "" => String::new(),
                r => format!(" of region {r}"),
            };
            return Err(format!(
                "{} nodes{at} name no group, too few for one of {of}: name their group, one of \
                 those there are",
                its.len()
            ));
        }
        let count = (its.len() / of.max(1)).max(1);
        if first + count as u64 > u32::MAX as u64 {
            return Err("no group ids left past the highest one".into());
        }
        let mut size: BTreeMap<&str, usize> = BTreeMap::new();
        for n in &its {
            *size.entry(&n.domain).or_default() += 1;
        }
        its.sort_by_key(|n| (Reverse(size[&*n.domain]), &*n.domain, n.id));
        let mut groups: Vec<BTreeMap<&str, usize>> = vec![BTreeMap::new(); count];
        for n in its {
            let of_domain = |g: &BTreeMap<&str, usize>| g.get(&*n.domain).copied().unwrap_or(0);
            let next = (0..count)
                .min_by_key(|&g| {
                    let g = &groups[g];
                    (of_domain(g), g.values().sum::<usize>(), g.len())
                })
                .expect("a group");
            *groups[next].entry(&n.domain).or_default() += 1;
            group.insert(n.id, (first + next as u64) as u32);
        }
        first += count as u64;
    }
    for n in nodes.iter_mut().filter(|n| n.group.is_none()) {
        n.group = group.get(&n.id).copied();
    }
    Ok(())
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;
    use std::collections::{BTreeSet, HashSet};

    /// Up to 12 nodes with distinct ids, in up to 5 failure domains.
    fn nodes() -> impl Strategy<Value = Vec<(u32, String)>> {
        proptest::collection::btree_map(0u32..32, 0u8..5, 1..12)
            .prop_map(|m| m.into_iter().map(|(id, d)| (id, format!("d{d}"))).collect())
    }

    fn of(stream: &str, nodes: &[(u32, String)], copies: usize) -> Vec<u32> {
        let nodes: Vec<(u32, &str)> = nodes.iter().map(|(i, d)| (*i, d.as_str())).collect();
        nodes_of(stream, &nodes, copies)
    }

    proptest! {
        /// Why: every node works a stream's nodes out for itself, from a list its config gives
        /// in its own order. They agree only if the order does not matter, and each copy
        /// survives another's failure domain only if no two share one.
        #[test]
        fn a_stream_s_nodes_are_one_per_domain_whatever_order_the_list_is_in(
            nodes in nodes(), stream in "[a-z/]{1,12}", copies in 1usize..6, by in any::<u64>(),
        ) {
            let got = of(&stream, &nodes, copies);
            let domain = |id: &u32| &nodes.iter().find(|(i, _)| i == id).unwrap().1;
            let domains: HashSet<&String> = got.iter().map(domain).collect();
            prop_assert_eq!(domains.len(), got.len(), "two of {:?} share a domain", got);
            let all: HashSet<&String> = nodes.iter().map(|(_, d)| d).collect();
            prop_assert_eq!(got.len(), copies.min(all.len()));
            let mut shuffled = nodes.clone();
            shuffled.sort_by_key(|(id, _)| xxhash_rust::xxh3::xxh3_64_with_seed(&id.to_le_bytes(), by));
            prop_assert_eq!(of(&stream, &shuffled, copies), got);
        }

        /// Why: a node added to a cluster must not reshuffle it. The only streams that move
        /// are the ones the new node takes; a stream it does not take stays where it was.
        #[test]
        fn a_node_added_takes_streams_and_moves_none_between_the_others(
            nodes in nodes(), stream in "[a-z/]{1,12}", copies in 1usize..6, domain in 0u8..6,
        ) {
            let before: BTreeSet<u32> = of(&stream, &nodes, copies).into_iter().collect();
            let new = (0..).find(|id| nodes.iter().all(|(i, _)| i != id)).unwrap();
            let mut grown = nodes.clone();
            grown.push((new, format!("d{domain}")));
            let after: BTreeSet<u32> = of(&stream, &grown, copies).into_iter().collect();
            let moved: Vec<&u32> = after.difference(&before).collect();
            prop_assert!(moved.iter().all(|id| **id == new), "{before:?} -> {after:?}");
            // (it joined a domain the stream had no node in, and room was left: nothing leaves)
            prop_assert!(after.len() >= before.len());
        }
    }

    /// Why: placement is what spreads a cluster's load. Each of five nodes in five domains
    /// should hold about three fifths of the streams at three copies, not one node most of them.
    #[test]
    fn streams_spread_evenly_over_the_nodes() {
        let nodes: Vec<(u32, String)> = (0..5).map(|i| (i, format!("d{i}"))).collect();
        let mut held = [0u32; 5];
        for s in 0..10_000 {
            for id in of(&format!("tenant/session-{s}"), &nodes, 3) {
                held[id as usize] += 1;
            }
        }
        for (id, n) in held.iter().enumerate() {
            assert!(
                (5_700..6_300).contains(n),
                "node {id} holds {n} of 10000: {held:?}"
            );
        }
    }

    /// Why: the weight is part of the protocol. A node of another version that computed
    /// another one would store a stream's batches where no reader looks for them. These are
    /// the answers this version gives; a change to them moves every stream of every cluster.
    #[test]
    fn the_nodes_of_a_stream_are_the_same_in_every_version() {
        let nodes: Vec<(u32, String)> = (0..5).map(|i| (i, format!("d{i}"))).collect();
        assert_eq!(of("session-1", &nodes, 3), [0, 4, 3]);
        assert_eq!(of("acme/run-42", &nodes, 3), [3, 4, 1]);
        assert_eq!(of("s", &nodes, 2), [0, 2]);
    }
}

/// Placement groups: the rules `GroupPlace` and `GroupMove` (crates/models/src/groups.rs) take
/// the placement to keep.
#[cfg(test)]
mod props_groups {
    use super::*;
    use crate::proto::PLACEMENT_SCHEME_GROUPS;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    fn node(id: u32, domain: u32, group: Option<u32>) -> Member {
        Member {
            id,
            domain: format!("d{domain}"),
            addr: format!("tcp://h{id}:1"),
            group,
        }
    }

    fn placed_by(stream: &str, nodes: &[Member], rules: &Rules) -> Vec<u32> {
        let class = if stream.starts_with("scratch/") {
            1
        } else {
            rules.target_copies
        };
        nodes_among(stream, nodes, rules, class as usize)
    }

    fn rules(target_copies: u8, groups: Vec<Group>) -> Rules {
        let mut r = Rules {
            zones: false,
            scheme: 0,
            target_copies,
            copies: [("scratch/*".to_string(), 1)].into(),
            owned: Default::default(),
            groups,
            keys: Default::default(),
        };
        r.scheme = r.scheme_of();
        r
    }

    /// Up to five groups of any ids, each of a weight up to 6.
    fn groups() -> impl Strategy<Value = Vec<Group>> {
        prop::collection::btree_map(prop_oneof![0u32..8, any::<u32>()], 1u32..=6, 1..6).prop_map(
            |m| {
                m.into_iter()
                    .map(|(id, weight)| Group { id, weight })
                    .collect()
            },
        )
    }

    /// A list `check` takes: 1 to 4 groups, each of 3 to 6 nodes in 3 domains.
    fn list() -> impl Strategy<Value = (Vec<Member>, Rules)> {
        prop::collection::vec((3u32..=6, 1u32..=6), 1..5).prop_map(|of| {
            let (mut nodes, mut groups) = (vec![], vec![]);
            for (g, (n, weight)) in of.into_iter().enumerate() {
                let id = g as u32 * 7;
                groups.push(Group { id, weight });
                nodes.extend((0..n).map(|i| node(g as u32 * 10 + i, i % 3, Some(id))));
            }
            (nodes, rules(3, groups))
        })
    }

    fn streams() -> impl Iterator<Item = String> {
        (0..60).flat_map(|s| [format!("session-{s}"), format!("scratch/{s}")])
    }

    proptest! {
        /// Why (GroupMove `flows`): a settle that waits for a node's group alone is safe only if
        /// a stream changes groups just as weights let it: to a group that weighs more than it
        /// did (or is new), or from one that weighs less (or is gone), whatever order the groups
        /// are given in.
        #[test]
        fn a_stream_changes_groups_only_as_their_weights_changed(
            old in groups(), new in groups(), near: bool, at in any::<prop::sample::Index>(), to in 0u32..=6,
        ) {
            // any two lists of groups, or two that differ in one group's weight (0: it is gone)
            let mut changed = old.clone();
            let i = at.index(changed.len());
            changed[i].weight = to;
            changed.retain(|g| g.weight > 0);
            let new = if near { changed } else { new };
            let weight = |of: &[Group], id| of.iter().find(|g| g.id == id).map_or(0, |g| g.weight);
            let turned: Vec<Group> = new.iter().rev().copied().collect();
            for s in streams() {
                let (a, b) = (group_of(&s, &old).unwrap(), group_of(&s, &new));
                prop_assert_eq!(group_of(&s, &turned), b);
                let Some(b) = b else {
                    prop_assert!(new.is_empty());
                    continue;
                };
                prop_assert!(weight(&new, b) > 0, "a group of the list");
                prop_assert!(
                    a == b || weight(&new, b) > weight(&old, b) || weight(&new, a) < weight(&old, a),
                    "{s}: {a} -> {b}, {old:?} -> {new:?}"
                );
            }
        }

        /// Why (GroupPlace): in a list a node takes, every stream is on as many nodes as its class
        /// says, one per failure domain, all of one group: the group its name chooses.
        #[test]
        fn a_stream_is_on_its_copies_one_per_domain_in_one_group((nodes, rules) in list()) {
            prop_assert_eq!(check(&nodes, &rules), Ok(()));
            for s in streams() {
                let on = placed_by(&s, &nodes, &rules);
                prop_assert_eq!(on.len(), if s.starts_with("scratch/") { 1 } else { 3 });
                let on: Vec<&Member> =
                    on.iter().map(|id| nodes.iter().find(|n| n.id == *id).unwrap()).collect();
                let domains: BTreeSet<&str> = on.iter().map(|n| &*n.domain).collect();
                prop_assert_eq!(domains.len(), on.len());
                prop_assert!(on.iter().all(|n| n.group == group_of(&s, &rules.groups)));
            }
        }

        /// Why: what groups are for. A node that comes to a group, or goes, moves streams of its
        /// group only, and between itself and the others only.
        #[test]
        fn a_node_that_comes_or_goes_moves_streams_of_its_group_alone(
            (nodes, rules) in list(), at in any::<prop::sample::Index>(), domain in 0u32..4,
        ) {
            let group = nodes[at.index(nodes.len())].group;
            let mut more = nodes.clone();
            more.push(node(99, domain, group));
            for s in streams() {
                let of = |nodes| placed_by(&s, nodes, &rules).into_iter().collect::<BTreeSet<_>>();
                let (without, with) = (of(&nodes), of(&more));
                if group_of(&s, &rules.groups) != group {
                    prop_assert_eq!(&without, &with);
                }
                prop_assert!(with.difference(&without).all(|id| *id == 99));
                prop_assert!(with.contains(&99) || with == without);
            }
        }

        /// Why: a list of no groups places every stream where it always did: scheme 3 is asked
        /// for, and no cluster moves a stream for an upgrade.
        #[test]
        fn a_list_of_no_groups_places_streams_as_before(domains in prop::collection::vec(0u32..5, 1..12), copies in 1u8..5) {
            let nodes: Vec<Member> =
                domains.iter().enumerate().map(|(i, d)| node(i as u32, *d, None)).collect();
            let list: Vec<(u32, &str)> = nodes.iter().map(|n| (n.id, &*n.domain)).collect();
            let rules = rules(copies, vec![]);
            prop_assert_eq!(check(&nodes, &rules), Ok(()));
            for s in streams() {
                let copies = if s.starts_with("scratch/") { 1 } else { copies };
                prop_assert_eq!(placed_by(&s, &nodes, &rules), nodes_of(&s, &list, copies as usize));
            }
        }

        /// Why (GroupPlace `spans`): a list that would leave a stream with fewer copies than its
        /// class says, or on no node, is refused, by the group and by why.
        #[test]
        fn a_list_whose_groups_do_not_hold_is_refused_by_name((nodes, rules) in list(), at in any::<prop::sample::Index>()) {
            let i = at.index(nodes.len());
            let g = nodes[i].group.unwrap();
            let refused = |nodes: &[Member], rules: &Rules, why: &str| {
                let e = check(nodes, rules).expect_err(why);
                prop_assert!(e.contains(why), "{e:?}: {why:?}");
                Ok(())
            };
            // a group in two domains, of streams on three
            let mut two = nodes.clone();
            two.retain(|n| n.group != Some(g) || n.domain != "d2");
            refused(&two, &rules, &format!("group {g} has nodes in 2 failure domains"))?;
            let most = Rules { copies: [("a/*".to_string(), 4)].into(), ..rules.clone() };
            refused(&nodes, &most, "a stream is on 4 nodes")?;
            // a group of no node
            let mut none = nodes.clone();
            none.retain(|n| n.group != Some(g));
            refused(&none, &rules, &format!("group {g} has nodes in 0 failure domains"))?;
            // a node of no group, of one the list has not, and a group in a list of none
            let id = nodes[i].id;
            let mut stray = nodes.clone();
            stray[i].group = None;
            refused(&stray, &rules, &format!("node {id} names no group"))?;
            stray[i].group = Some(5);
            refused(&stray, &rules, &format!("node {id} names group 5"))?;
            let mut bare = rules.clone();
            bare.groups.clear();
            refused(&nodes, &bare, "names group")?;
            // weights, and a group given twice (or out of order: two spellings of one list)
            for weight in [0, MAX_WEIGHT + 1] {
                let mut r = rules.clone();
                r.groups[0].weight = weight;
                refused(&nodes, &r, "weighs")?;
            }
            let mut twice = rules.clone();
            twice.groups.push(twice.groups[0]);
            refused(&nodes, &twice, "ascending")?;
            let mut heaviest = rules.clone();
            heaviest.groups[0].weight = MAX_WEIGHT;
            prop_assert_eq!(check(&nodes, &heaviest), Ok(()));
        }

        /// Why: groups an operator is given must hold (`check`) wherever they can. A layout
        /// deals each failure domain's nodes over the groups evenly, so a group has a domain's
        /// share of nodes to within one; sizes are even to within one, and none is under the size
        /// asked for. Nodes that have a group keep it, and new groups take ids of their own: an id
        /// the cluster's list has (`gone`), named by no node of the file, would bring that group's
        /// weight and streams with it.
        #[test]
        fn a_layout_spreads_each_domain_evenly_and_leaves_the_groups_there_are(
            (had, _) in list(), keep: bool, domains in prop::collection::vec(0u32..4, 1..60), of in 1usize..16,
            gone in prop::option::of(0u32..40), copies in 1u8..=4,
        ) {
            let had = if keep { had } else { vec![] };
            let mut nodes = had.clone();
            nodes.extend(domains.iter().enumerate().map(|(i, d)| node(100 + i as u32, *d, None)));
            let was = [&had[..], &gone.map(|g| node(99, 0, Some(g))).into_iter().collect::<Vec<_>>()].concat();
            let laid = lay_out(&mut nodes, of, &was, false);
            prop_assert_eq!(&nodes[..had.len()], &had[..]);
            if !was.is_empty() && domains.len() < of {
                // (too few for a group: the operator says which of the ones there are they join)
                prop_assert!(laid.unwrap_err().contains("name their group"));
                return Ok(());
            }
            prop_assert_eq!(laid, Ok(()));
            let new = &nodes[had.len()..];
            let ids: BTreeSet<u32> = new.iter().map(|n| n.group.unwrap()).collect();
            prop_assert!(was.iter().all(|n| !ids.contains(&n.group.unwrap())));
            prop_assert_eq!(ids.len(), (domains.len() / of).max(1));
            let even = |n: &dyn Fn(u32) -> usize| {
                let n: Vec<usize> = ids.iter().map(|g| n(*g)).collect();
                n.iter().max().unwrap() - n.iter().min().unwrap() <= 1
            };
            prop_assert!(even(&|g| new.iter().filter(|n| n.group == Some(g)).count()));
            for d in 0..4 {
                let d = format!("d{d}");
                prop_assert!(even(&|g| new.iter().filter(|n| n.group == Some(g) && n.domain == d).count()));
            }
            // (each group needs `copies` domains, and a domain is in no more groups than it has nodes)
            let per_domain = |d| domains.iter().filter(|&&o| o == d).count().min(ids.len());
            if (0..4).map(per_domain).sum::<usize>() >= copies as usize * ids.len() {
                let by = rules(copies, ids.iter().map(|&id| Group { id, weight: 1 }).collect());
                prop_assert_eq!(check(new, &by), Ok(()));
            }
        }
    }

    /// Why (mutation testing): a layout deals the domains of most nodes first. In the order of
    /// their names, these domains of 1, 3, 3 and 1 nodes left a group of two domains, too few for
    /// three copies, where a layout that holds was there to find.
    #[test]
    fn a_layout_deals_the_largest_domains_first() {
        let at = (0..).zip([0u32, 1, 1, 1, 2, 2, 2, 3]);
        let mut nodes: Vec<Member> = at.map(|(id, d)| node(id, d, None)).collect();
        lay_out(&mut nodes, 4, &[], false).unwrap();
        let groups = [0, 1].map(|id| Group { id, weight: 1 });
        assert_eq!(check(&nodes, &rules(3, groups.to_vec())), Ok(()));
    }

    /// Why (review): `place --groups-of` with the file from before the groups dealt every node of
    /// the cluster anew, over groups of the ids and the weights there were: nearly every stream
    /// moved, where the operator meant to add a group. A node the cluster has in a group is laid out
    /// in no other because a file forgot to say it. With nothing to lay out, nothing changes.
    #[test]
    fn a_layout_leaves_no_node_s_group_behind_because_the_file_forgot_it() {
        let had: Vec<Member> = (0..6).map(|i| node(i, i % 3, Some(i / 3))).collect();
        let mut file: Vec<Member> = (0..9).map(|i| node(i, i % 3, None)).collect();
        let was = file.clone();
        let e = lay_out(&mut file, 3, &had, false).unwrap_err();
        assert!(e.contains("node 0 is in group 0") && file == was, "{e}");
        file[..6].clone_from_slice(&had);
        lay_out(&mut file, 3, &had, false).unwrap();
        assert!(file[..6] == had && file[6..].iter().all(|n| n.group == Some(2)));
        let mut last = [node(0, 0, Some(u32::MAX))];
        assert_eq!(lay_out(&mut last, 3, &[], false), Ok(()));
        // (and past the highest id there is no other to give)
        let mut more = [&last[..], &was[..3]].concat();
        let e = lay_out(&mut more, 3, &[], false).unwrap_err();
        assert!(e.contains("no group ids left"), "{e}");
        // (the last ids: one is left past MAX - 2, and of MAX - 1 none that is given out)
        for (highest, left) in [(u32::MAX - 2, true), (u32::MAX - 1, false)] {
            let mut more = [&[node(9, 0, Some(highest))], &was[..3]].concat();
            assert_eq!(lay_out(&mut more, 3, &[], false).is_ok(), left, "{highest}");
            assert_eq!(more[1].group, left.then_some(u32::MAX - 1));
        }
    }

    /// Why: a group's weight is its share of the streams: uneven groups, laid out with 4, 8 and
    /// 12 nodes, give each node the same share.
    #[test]
    fn a_group_takes_streams_by_its_weight() {
        let groups = [(0, 4), (1, 8), (2, 12)].map(|(id, weight)| Group { id, weight });
        let mut held: BTreeMap<u32, u32> = BTreeMap::new();
        for s in 0..24_000 {
            *held
                .entry(group_of(&format!("tenant/session-{s}"), &groups).unwrap())
                .or_default() += 1;
        }
        for g in groups {
            let (n, share) = (held[&g.id], g.weight * 1000);
            assert!(
                n.abs_diff(share) < 400,
                "group {} holds {n}: {held:?}",
                g.id
            );
        }
    }

    /// Why: the group a name chooses is part of the protocol, as a node's weight is
    /// (`the_nodes_of_a_stream_are_the_same_in_every_version`): a change to these answers moves
    /// every stream of every cluster on groups.
    #[test]
    fn the_group_of_a_stream_is_the_same_in_every_version() {
        let groups = [(0, 12), (1, 12), (7, 3)].map(|(id, weight)| Group { id, weight });
        let of = ["session-1", "acme/run-42", "s", "a", "b", "c"].map(|s| group_of(s, &groups));
        assert_eq!(of, [0, 1, 7, 1, 1, 0].map(Some));
        // (and a list says by its scheme what it has: one that says another is refused)
        let mut by = rules(3, groups.to_vec());
        assert_eq!((by.scheme, PLACEMENT_SCHEME_GROUPS), (3, 3));
        by.owned = [("o/*".to_string(), true)].into();
        assert_eq!((by.scheme_of(), by.known()), (3, Ok(())));
        by.groups.clear();
        assert_eq!(by.scheme_of(), 2);
        assert!(by.known().unwrap_err().contains("placement scheme 3"));
        by.owned.clear();
        assert_eq!(by.scheme_of(), 1);
        assert_eq!(group_of("s", &[]), None);
    }
}

/// Failure domains of `region/zone/rack`: the rules `LabelPlace` (crates/models/src/labels.rs)
/// takes the placement to keep, and `place`'s checks of such a list.
#[cfg(test)]
mod props_zones {
    use super::*;
    use proptest::prelude::*;

    fn node(id: u32, (region, zone, rack): (u8, u8, u8), group: Option<u32>) -> Member {
        Member {
            id,
            domain: format!("r{region}/z{zone}/k{rack}"),
            addr: format!("tcp://h{id}:1"),
            group,
        }
    }

    /// The rules of streams on `copies` nodes, spread over zones, in groups of the nodes' ids.
    fn rules(copies: u8, nodes: &[Member]) -> Rules {
        let ids: BTreeSet<u32> = nodes.iter().filter_map(|n| n.group).collect();
        let mut r = Rules {
            keys: Default::default(),
            scheme: 0,
            target_copies: copies,
            copies: Default::default(),
            owned: Default::default(),
            groups: ids.into_iter().map(|id| Group { id, weight: 1 }).collect(),
            zones: true,
        };
        r.scheme = r.scheme_of();
        r
    }

    /// A group's nodes: up to three zones of up to three racks, in one region.
    fn group() -> impl Strategy<Value = Vec<Member>> {
        prop::collection::vec((0u8..3, 0u8..3), 3..10).prop_map(|of| {
            (0..)
                .zip(of)
                .map(|(id, (z, k))| node(id, (0, z, k), Some(0)))
                .collect()
        })
    }

    fn zones_of(nodes: &[Member], on: &[u32]) -> BTreeMap<String, usize> {
        let mut zones = BTreeMap::new();
        for id in on {
            let n = nodes.iter().find(|n| n.id == *id).unwrap();
            let zone = n.domain.rsplit_once('/').unwrap().0;
            *zones.entry(zone.to_string()).or_default() += 1;
        }
        zones
    }

    /// The placement as `LabelPlace` has it, one candidate after another.
    fn reference(stream: &str, nodes: &[Member], copies: usize) -> Vec<u32> {
        let score =
            |n: &Member| xxhash_rust::xxh3::xxh3_64_with_seed(stream.as_bytes(), n.id as u64);
        let mut on: Vec<&Member> = vec![];
        while on.len() < copies {
            let zone = |n: &Member| n.domain.rsplit_once('/').unwrap().0.to_string();
            let beside = |n: &Member| on.iter().filter(|o| zone(o) == zone(n)).count();
            let free = nodes
                .iter()
                .filter(|n| on.iter().all(|o| o.domain != n.domain));
            let Some(n) = free.min_by_key(|n| (beside(n), Reverse(score(n)))) else {
                break;
            };
            on.push(n);
        }
        on.iter().map(|n| n.id).collect()
    }

    proptest! {
        /// Why (LabelPlace `zones_first`, `per_rack`, `whole_path`): a zone lost takes as few of a
        /// stream's copies as the group's zones allow, and a rack one. Every node works the same
        /// nodes out, whatever order its list is in, and the nodes that are not in it.
        #[test]
        fn a_stream_is_spread_over_its_group_s_zones_one_a_rack(
            nodes in group(), copies in 1usize..5, by in any::<u64>(),
        ) {
            let rules = rules(copies as u8, &nodes);
            let racks = |of: &[Member]| of.iter().map(|n| n.domain.clone()).collect::<BTreeSet<_>>().len();
            let mut turned = nodes.clone();
            turned.sort_by_key(|n| xxhash_rust::xxh3::xxh3_64_with_seed(&n.id.to_le_bytes(), by));
            turned.push(node(99, (1, 7, 7), Some(1)));
            let all: Vec<u32> = nodes.iter().map(|n| n.id).collect();
            for s in 0..20 {
                let s = format!("session-{s}");
                let on = nodes_among(&s, &nodes, &rules, copies);
                prop_assert_eq!(&on, &reference(&s, &nodes, copies));
                prop_assert_eq!(&on, &nodes_among(&s, &turned, &rules, copies));
                let its: Vec<Member> = nodes.iter().filter(|n| on.contains(&n.id)).cloned().collect();
                prop_assert_eq!(on.len(), copies.min(racks(&nodes)));
                prop_assert_eq!(racks(&its), on.len());
                prop_assert_eq!(zones_of(&nodes, &on).len(), on.len().min(zones_of(&nodes, &all).len()));
            }
        }

        /// Why (LabelPlace `no_sizes`): a node that comes or goes moves a copy to it or from it and
        /// no other. `gains_none` has a node of the list skip its peers' logs for that.
        #[test]
        fn a_node_that_comes_or_goes_moves_no_copy_between_the_others(
            nodes in group(), z in 0u8..4, k in 0u8..4, copies in 1usize..5,
        ) {
            let mut more = nodes.clone();
            more.push(node(99, (0, z, k), Some(0)));
            let rules = rules(copies as u8, &nodes);
            for s in 0..20 {
                let of = |nodes| -> BTreeSet<u32> {
                    nodes_among(&format!("session-{s}"), nodes, &rules, copies).into_iter().collect()
                };
                let (without, with) = (of(&nodes), of(&more));
                prop_assert!(with.difference(&without).all(|id| *id == 99), "{without:?} {with:?}");
                prop_assert!(with.contains(&99) || with == without);
            }
        }

        /// Why (LabelPlace `one_region`): new groups are laid out each in one region, and hold; each
        /// has a region's nodes and zones as evenly as the others there.
        #[test]
        fn a_layout_puts_no_group_in_two_regions(
            of_region in prop::collection::vec((3usize..14, 2u8..4), 1..4), of in 3usize..7,
        ) {
            let mut nodes = vec![];
            for (r, (n, zones)) in of_region.iter().enumerate() {
                for i in 0..*n {
                    let at = (r as u8, i as u8 % zones, i as u8 / zones);
                    nodes.push(node(nodes.len() as u32, at, None));
                }
            }
            prop_assert_eq!(lay_out(&mut nodes, of, &[], true), Ok(()));
            prop_assert_eq!(check(&nodes, &rules(3, &nodes)), Ok(()));
            let groups: usize = of_region.iter().map(|(n, _)| (n / of).max(1)).sum();
            prop_assert_eq!(rules(3, &nodes).groups.len(), groups);
            for (r, (_, zones)) in of_region.iter().enumerate() {
                let its = nodes.iter().filter(|n| n.domain.starts_with(&format!("r{r}/")));
                let mut held: BTreeMap<u32, BTreeMap<u8, usize>> = BTreeMap::new();
                for n in its {
                    let zone = n.domain.as_bytes()[4] - b'0';
                    *held.entry(n.group.unwrap()).or_default().entry(zone).or_default() += 1;
                }
                for z in 0..*zones {
                    let of = held.values().map(|g| g.get(&z).copied().unwrap_or(0));
                    let (least, most) = (of.clone().min().unwrap(), of.max().unwrap());
                    prop_assert!(most - least <= 1, "zone {z} of region {r}: {held:?}");
                }
            }
        }
    }

    proptest! {
        /// Why (review): a layout over zones is as good as one without in what that promises: no
        /// group under the size asked for, their sizes and each rack's share of them even, and one
        /// that holds wherever the other does. Evening the zones first made groups of 9 and 7 for
        /// two of 8, and one of too few racks.
        #[test]
        fn a_layout_over_zones_keeps_what_one_over_racks_does(
            at in prop::collection::vec((0u8..2, 0u8..3, 0u8..3), 3..40), of in 1usize..9, copies in 1u8..=4,
        ) {
            let laid = |zones: bool, region: u8| {
                let its = at.iter().filter(|a| a.0 == region);
                let mut nodes: Vec<Member> = (0..).zip(its).map(|(id, a)| node(id, *a, None)).collect();
                lay_out(&mut nodes, of, &[], zones).unwrap();
                nodes
            };
            for region in 0..2 {
                let nodes = laid(true, region);
                let ids: BTreeSet<Option<u32>> = nodes.iter().map(|n| n.group).collect();
                let held = |rack: Option<&str>| -> Vec<usize> {
                    let on = |g| nodes.iter().filter(move |n| n.group == g && rack.is_none_or(|r| r == n.domain));
                    ids.iter().map(|g| on(*g).count()).collect()
                };
                let even = |n: &[usize]| n.iter().max() <= n.iter().min().map(|m| m + 1).as_ref();
                prop_assert!(even(&held(None)), "{:?}", held(None));
                prop_assert!(nodes.len() < of || held(None).iter().all(|&n| n >= of));
                for n in &nodes {
                    prop_assert!(even(&held(Some(&n.domain))));
                }
                let flat = laid(false, region);
                if check(&flat, &rules(copies, &flat)).is_ok() {
                    prop_assert_eq!(check(&nodes, &rules(copies, &nodes)), Ok(()));
                }
            }
        }
    }

    /// Why (review): nodes of a region with no group yet were told to join one there was, which is
    /// in another region and refused. They are a group of their own, as a cluster's first are;
    /// nodes too few for one beside their region's group still say which they join. A domain that
    /// is not whole is said to be that, and not to be a region of few nodes.
    #[test]
    fn a_region_with_no_group_gets_one_however_few_its_nodes() {
        let mut nodes: Vec<Member> = (0..4).map(|i| node(i, (0, i as u8, 0), Some(3))).collect();
        nodes.extend((4..7).map(|i| node(i, (1, i as u8, 0), None)));
        let had = nodes[..4].to_vec();
        assert_eq!(lay_out(&mut nodes, 12, &had, true), Ok(()));
        assert!(nodes[..4] == had && nodes[4..].iter().all(|n| n.group == Some(4)));
        assert_eq!(check(&nodes, &rules(3, &nodes)), Ok(()));
        let had = nodes.clone();
        nodes.push(node(7, (1, 9, 0), None));
        let e = lay_out(&mut nodes, 12, &had, true).unwrap_err();
        assert!(e.contains("1 nodes of region r1 name no group"), "{e}");
        nodes[7].domain = "rack-9".into();
        let e = lay_out(&mut nodes, 12, &had, true).unwrap_err();
        assert!(e.contains("node 7's domain is \"rack-9\""), "{e}");
    }

    /// Why (LabelPlace `one_region`, `whole_path`): a list that spreads streams over zones says
    /// where each node is, whole, and has no stream wait for another region.
    #[test]
    fn a_list_of_zones_that_does_not_hold_is_refused_by_name() {
        let nodes: Vec<Member> = (0..4)
            .map(|i| node(i, (0, i as u8 % 2, i as u8 / 2), Some(0)))
            .collect();
        let refused = |nodes: &[Member], rules: &Rules| check(nodes, rules).unwrap_err();
        assert_eq!(check(&nodes, &rules(3, &nodes)), Ok(()));
        for bad in ["rack-1", "eu/a", "eu/a/", "/a/r", "eu//r", "eu/a/r/2", ""] {
            let mut off = nodes.clone();
            off[1].domain = bad.into();
            let e = refused(&off, &rules(3, &nodes));
            let says = format!("node 1's domain is \"{bad}\": a list with zones");
            assert!(e.contains(&says) && e.contains("region/zone/rack"), "{e}");
            // (a list of no zones takes any)
            let mut flat = rules(3, &nodes);
            (flat.zones, flat.scheme) = (false, 3);
            assert_eq!(check(&off, &flat), Ok(()));
        }
        let mut far = nodes.clone();
        far.push(node(9, (1, 0, 0), Some(0)));
        let e = refused(&far, &rules(3, &nodes));
        assert!(e.contains("group 0 has nodes in regions r0 and r1"), "{e}");
        let mut none = nodes.clone();
        none.iter_mut().for_each(|n| n.group = None);
        let e = refused(&none, &rules(3, &none));
        assert!(
            e.contains("zones are of a list with placement groups"),
            "{e}"
        );
    }

    /// Why: a group of fewer zones than a stream has copies is taken, as two zones are better than
    /// one, and the operator is told that a zone then holds more than one of them.
    #[test]
    fn a_group_of_too_few_zones_is_named_with_each_class_it_is_too_few_for() {
        let nodes: Vec<Member> = (0..9)
            .map(|i| node(i, (0, i as u8 % (2 + i as u8 / 6), i as u8), Some(i / 6)))
            .collect();
        let mut by = rules(3, &nodes);
        by.copies = [("a/*".into(), 2), ("b/*".into(), 5)].into();
        let says = few_zones(&nodes, &by);
        assert_eq!(
            says,
            [
                "group 0 has nodes in 2 zones: of a stream on 3 nodes, some share a zone",
                "group 0 has nodes in 2 zones: of a stream on 5 nodes (b/*), some share a zone",
                "group 1 has nodes in 3 zones: of a stream on 5 nodes (b/*), some share a zone",
            ]
        );
        by.zones = false;
        assert_eq!(few_zones(&nodes, &by), Vec::<String>::new());
    }

    /// Why: the nodes a list of zones gives a stream are part of the protocol, as those of the
    /// others are: a change to these answers moves streams of every cluster that has one. A node
    /// of a release that spreads over racks alone refuses the list by its scheme.
    #[test]
    fn the_nodes_of_a_stream_by_zone_are_the_same_in_every_version() {
        let nodes: Vec<Member> = (0..6)
            .map(|i| node(i, (0, i as u8 / 4, i as u8), Some(0)))
            .collect();
        let by = rules(3, &nodes);
        let of = |s| nodes_among(s, &nodes, &by, 3);
        let was = ["session-1", "acme/run-42", "s"].map(of);
        assert_eq!(was, [vec![0, 4, 3], vec![5, 3, 4], vec![0, 4, 2]]);
        assert_eq!((by.scheme, crate::proto::PLACEMENT_SCHEME_ZONES), (5, 5));
        // (a list of none is the bytes it was)
        let flat = Rules {
            zones: false,
            ..by.clone()
        };
        assert_eq!(flat.scheme_of(), 3);
        assert!(!serde_json::to_string(&flat).unwrap().contains("zones"));
        let sent = serde_json::to_string(&by).unwrap();
        assert_eq!(serde_json::from_str::<Rules>(&sent).unwrap(), by);
    }
}
