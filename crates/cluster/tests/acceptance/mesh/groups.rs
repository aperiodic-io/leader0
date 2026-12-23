//! Placement groups (`Rules::groups`, scheme 3) as an operator gives them with `leader0-node
//! place`, and where the streams then are.

use leader0_acceptance::*;
use leader0_cluster::placement::group_of;
use leader0_cluster::proto::{Control, ControlResp, Group, Member, Rules};
use std::collections::BTreeSet;

/// The nodes a scenario names in groups 0 and 1, as an operator's file lists them.
fn grouped(w: &Mesh, zero: &str, one: &str) -> serde_json::Value {
    let of = |ids: &str, group: u32| {
        let mut nodes = members(w, leader0_acceptance::ids(ids).into_iter());
        for n in nodes.as_array_mut().unwrap() {
            n["group"] = group.into();
        }
        nodes.as_array().unwrap().clone()
    };
    [of(zero, 0), of(one, 1)].concat().into()
}

fn taken_by_all(w: &Mesh, said: &str) {
    let all = format!("with {0} of {0} nodes", w.n);
    assert!(said.contains(&all), "{said}");
}

/// The list node `i` goes by.
async fn list(w: &Mesh, i: usize) -> (u64, Vec<Member>, Rules) {
    match w
        .client()
        .control(
            i,
            &Control::Placement {
                have: None,
                last: None,
            },
        )
        .await
        .unwrap()
    {
        ControlResp::Placement {
            version,
            nodes,
            rules,
            ..
        } => (version, nodes, rules),
        r => panic!("node {i}: {r:?}"),
    }
}

/// The nodes a stream is on, as node 0 says, in its order.
async fn on(w: &Mesh, stream: &str) -> BTreeSet<u32> {
    let its = w.client().nodes_of(stream, 0).await.unwrap();
    its.into_iter().map(|n| n.1).collect()
}

fn streams(w: &Mesh) -> BTreeSet<String> {
    w.writers.iter().map(|x| x.stream.clone()).collect()
}

/// `nodes` as a file that also says how many nodes a stream is on.
fn on_nodes(nodes: serde_json::Value, copies: u8) -> serde_json::Value {
    serde_json::json!({ "nodes": nodes, "target_copies": copies })
}

#[when(
    regex = r"^the operator lays all (\d+) nodes out in groups of (\d+), with streams on (\d+) nodes$"
)]
pub async fn lay_out(w: &mut Mesh, n: usize, of: usize, copies: u8) {
    assert_eq!(n, w.n);
    let list = on_nodes(members(w, 0..n), copies);
    let (ok, said, err) = place_with(w, list, &["--groups-of", &of.to_string()]);
    assert!(ok, "{said}{err}");
    // (the operator is shown the layout it gave)
    for g in 0..n / of {
        assert!(said.contains(&format!("group {g} weighs ")), "{said}");
    }
    taken_by_all(w, &said);
}

#[then(
    regex = r#"^the operator laying the (\d+) nodes out again, in a file that names no groups, is refused, told "([^"]+)"$"#
)]
pub async fn lay_out_again(w: &mut Mesh, n: usize, why: String) {
    let list = on_nodes(members(w, 0..n), 2);
    let (ok, said, err) = place_with(w, list, &["--groups-of", "2"]);
    assert!(!ok && err.contains(&why), "{said}{err}");
}

#[when(
    regex = r"^the operator gives every node the list of nodes ([\d, and]+) in group 0 and nodes ([\d, and]+) in group 1, with streams on (\d+) nodes$"
)]
pub async fn place_groups(w: &mut Mesh, zero: String, one: String, copies: u8) {
    // (where the streams were, for `kept_and_took`)
    let mut was = Vec::new();
    for s in streams(w) {
        let its: Vec<String> = on(w, &s).await.iter().map(u32::to_string).collect();
        was.push(format!("{s} {}", its.join(",")));
    }
    let said = run_place(w, on_nodes(grouped(w, &zero, &one), copies));
    taken_by_all(w, &said);
    w.created = was;
}

#[then("the streams are in more groups than one, each stream in one")]
pub async fn in_groups(w: &mut Mesh) {
    let (_, nodes, rules) = list(w, 0).await;
    assert_eq!(rules.scheme, 3);
    let mut groups = BTreeSet::new();
    for s in streams(w) {
        let on = on(w, &s).await;
        let of: BTreeSet<Option<u32>> = (nodes.iter().filter(|n| on.contains(&n.id)))
            .map(|n| n.group)
            .collect();
        assert_eq!(of.len(), 1, "{s} is on {on:?}, of groups {of:?}");
        groups.extend(of);
    }
    assert!(groups.len() > 1, "every stream is in {groups:?}");
}

#[then(
    regex = r"^node (\d+) is one of the nodes of streams of group (\d+), and no stream of group (\d+) moved$"
)]
pub async fn kept_and_took(w: &mut Mesh, node: u32, its: u32, other: u32) {
    let (_, _, rules) = list(w, 0).await;
    let (mut took, mut kept) = (0, 0);
    let was = std::mem::take(&mut w.created);
    for line in was {
        let (stream, before) = line.split_once(' ').unwrap();
        let before: BTreeSet<u32> = before.split(',').map(|i| i.parse().unwrap()).collect();
        let now = on(w, stream).await;
        let group = group_of(stream, &rules.groups).unwrap();
        if group == other {
            assert_eq!(now, before, "{stream}, of group {other}, moved");
            kept += 1;
        } else {
            assert_eq!(group, its);
            let new: Vec<&u32> = now.difference(&before).collect();
            assert!(
                new.iter().all(|&&i| i == node),
                "{stream}: {before:?} -> {now:?}"
            );
            took += new.len();
        }
        // (and is held there: a node of the stream's reads its one batch itself)
        let ws = w.writers.iter().find(|x| x.stream == stream).unwrap();
        for i in 0..w.n {
            let held = w.fetch(i, ws, &[0]).await.len();
            assert_eq!(held == 1, now.contains(&(i as u32)), "{stream} at node {i}");
        }
    }
    assert!(took > 0 && kept > 0, "{took} streams taken, {kept} kept");
}

#[then(
    regex = r#"^the operator giving the list of nodes ([\d, and]+) in group 0 and nodes ([\d, and]+) in group 1 is refused, told "([^"]+)"$"#
)]
pub async fn groups_refused(w: &mut Mesh, zero: String, one: String, why: String) {
    let (ok, said, err) = try_place(w, grouped(w, &zero, &one), false);
    assert!(!ok && err.contains(&why), "{said}{err}");
}

/// A list handed to each node as `place` hands it: each says why it does not take it.
async fn each_refuses(w: &Mesh, change: impl Fn(&mut Vec<Member>, &mut Rules), why: &str) {
    for i in 0..w.n {
        let (version, mut nodes, mut rules) = list(w, i).await;
        change(&mut nodes, &mut rules);
        let place = Control::Place {
            before: None,
            version: version + 1,
            nodes,
            rules,
        };
        let e = w.client().control(i, &place).await.unwrap_err();
        assert!(format!("{e:#}").contains(why), "node {i}: {e:#}");
    }
}

#[then("every node refuses that list handed to it past the command, naming the group")]
pub async fn nodes_refuse_groups(w: &mut Mesh) {
    let change = |nodes: &mut Vec<Member>, rules: &mut Rules| {
        for n in nodes {
            n.group = Some(n.id / 3);
        }
        rules.groups = vec![Group { id: 0, weight: 3 }, Group { id: 1, weight: 2 }];
        rules.scheme = 3;
    };
    each_refuses(w, change, "group 1 has nodes in 2 failure domains").await;
}

#[then("every node refuses a list of a placement scheme it does not know, naming the scheme")]
pub async fn nodes_refuse_scheme(w: &mut Mesh) {
    each_refuses(w, |_, rules| rules.scheme = 4, "placement scheme 4").await;
}

#[then(regex = r"^within (\d+) seconds every node up goes by list (\d+), of nodes ([\d, and]+)$")]
pub async fn goes_by_nodes(w: &mut Mesh, secs: u64, version: u64, nodes: String) {
    let want: Vec<u32> = (leader0_acceptance::ids(&nodes).iter())
        .map(|&i| i as u32)
        .collect();
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let mut lists = vec![];
        for i in (0..w.n).filter(|&i| w.is_up(i)) {
            let (v, nodes, _) = list(w, i).await;
            let mut ids: Vec<u32> = nodes.iter().map(|n| n.id).collect();
            ids.sort();
            lists.push((v, ids));
        }
        if lists.iter().all(|(v, ids)| *v == version && *ids == want) {
            return;
        }
        assert!(Instant::now() < deadline, "{lists:?}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// The nodes of a list, all of group 0, each in the zone (`region/zone`) given and a rack of its own.
fn in_zones(w: &Mesh, zones: &[(&str, &str)]) -> serde_json::Value {
    let mut out = vec![];
    for (zone, ids) in zones {
        let mut nodes = members(w, leader0_acceptance::ids(ids).into_iter());
        for n in nodes.as_array_mut().unwrap() {
            n["domain"] = format!("{zone}/rack-{}", n["id"]).into();
            n["group"] = 0.into();
        }
        out.extend(nodes.as_array().unwrap().clone());
    }
    out.into()
}

fn on_zones(nodes: serde_json::Value, copies: u8) -> serde_json::Value {
    serde_json::json!({ "nodes": nodes, "target_copies": copies, "zones": true })
}

#[when(
    regex = r#"^the operator gives every node a list of one group, nodes ([\d, and]+) in zone "([^"]+)" and nodes? ([\d, and]+) in zone "([^"]+)", with streams on (\d+) nodes(?: and is told "([^"]+)")?$"#
)]
pub async fn place_zones(
    w: &mut Mesh,
    a: String,
    in_a: String,
    b: String,
    in_b: String,
    copies: u8,
    told: String,
) {
    let nodes = in_zones(w, &[(&in_a, &a), (&in_b, &b)]);
    let said = run_place(w, on_zones(nodes, copies));
    taken_by_all(w, &said);
    // (told of zones only where they are too few)
    assert_eq!(said.contains("share a zone"), !told.is_empty(), "{said}");
    assert!(said.contains(&told), "{said}");
    assert_eq!(list(w, 0).await.2.scheme, 5);
}

#[then(regex = r"^node (\d+) alone still has the batch of each of the (\d+) streams$")]
pub async fn alone_has_all(w: &mut Mesh, node: usize, k: usize) {
    let of_k: Vec<_> = w
        .writers
        .iter()
        .filter(|x| x.stream.starts_with('d'))
        .collect();
    assert_eq!(of_k.len(), k);
    for ws in of_k {
        assert_eq!(w.fetch(node, ws, &[0]).await.len(), 1, "{}", ws.stream);
    }
}

#[then(
    regex = r#"^the operator giving a list of one group, nodes ([\d, and]+) in zone "([^"]+)" and nodes? ([\d, and]+) in zone "([^"]+)", is refused, told "([^"]+)"$"#
)]
pub async fn zones_refused(
    w: &mut Mesh,
    a: String,
    in_a: String,
    b: String,
    in_b: String,
    why: String,
) {
    let nodes = in_zones(w, &[(&in_a, &a), (&in_b, &b)]);
    let (ok, said, err) = place_with(w, on_zones(nodes, 2), &[]);
    assert!(!ok && err.contains(&why), "{said}{err}");
}
