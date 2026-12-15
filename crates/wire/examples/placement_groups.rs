//! Offline placement study. Each node has a distinct domain.
use leader0_wire::placement::nodes_of;
use std::collections::HashSet;

// g = 0 means flat rendezvous. Count moved copies, not just affected streams.
fn measure(n: usize, g: usize, streams: usize) -> (usize, usize, usize, usize, usize, usize) {
    let domains: Vec<_> = (0..n + 12).map(|i| i.to_string()).collect();
    let nodes: Vec<_> = domains
        .iter()
        .enumerate()
        .map(|(i, d)| (i as u32, d.as_str()))
        .collect();
    let count = if g == 0 { 1 } else { n.div_ceil(g) };
    // Balance partial groups. Use separate seeds for group and node scores.
    let groups: Vec<_> = (0..=count).map(|i| (10000 + i as u32, "group")).collect();
    let mut members = vec![vec![]; count];
    for (i, &node) in nodes[..n].iter().enumerate() {
        members[i % count].push(node);
    }
    let mut grown = members[count - 1].clone();
    grown.push(nodes[n]);
    let mut load = vec![0; n];
    let mut peers = vec![HashSet::new(); n];
    let mut triples = HashSet::new();
    let (mut one, mut group) = (0, 0);
    for i in 0..streams {
        let key = format!("stream-{i}");
        let winner = |k| (nodes_of(&key, &groups[..k], 1)[0] - 10000) as usize;
        let index = if g == 0 { 0 } else { winner(count) };
        let mut ids = nodes_of(&key, &members[index], 3);
        if index == count - 1 {
            one += usize::from(nodes_of(&key, &grown, 3).contains(&(n as u32)));
        }
        if g > 0 && winner(count + 1) == count {
            group += 3;
        }
        ids.sort_unstable();
        triples.insert([ids[0], ids[1], ids[2]]);
        for &id in &ids {
            load[id as usize] += 1;
            for &other in &ids {
                if other != id {
                    peers[id as usize].insert(other);
                }
            }
        }
    }
    (
        *load.iter().max().unwrap(),
        one,
        group,
        peers.iter().map(HashSet::len).sum::<usize>() / 2,
        peers.iter().map(HashSet::len).min().unwrap(),
        triples.len(),
    )
}

fn main() {
    println!(
        "nodes,streams,group,peak_over_mean,add_one_over_ideal,add_group_over_ideal,pairs,min_sources,p_loss"
    );
    let mut jobs = vec![];
    for n in [64, 72, 128, 144, 256, 288, 512] {
        for g in [0, 6, 9, 12] {
            jobs.push(std::thread::spawn(move || {
                let mut rows = vec![];
                for s in [100_000, 1_000_000] {
                    let (peak, one, group, pairs, sources, losses) = measure(n, g, s);
                    let ratio = |x: usize| x as f64 / (3 * s) as f64;
                    let added = if g == 0 {
                        "NA".to_string()
                    } else {
                        format!("{:.5}", ratio(group) * (n + g) as f64 / g as f64)
                    };
                    let loss = losses as f64 / ((n * (n - 1) * (n - 2)) / 6) as f64;
                    rows.push(format!(
                        "{n},{s},{g},{:.5},{:.5},{added},{pairs},{sources},{loss:.9}",
                        ratio(peak) * n as f64,
                        ratio(one) * (n + 1) as f64
                    ));
                }
                rows
            }));
        }
    }
    for job in jobs {
        for row in job.join().unwrap() {
            println!("{row}");
        }
    }
}
#[test]
fn two_triples_have_two_losing_failure_sets_and_no_cross_pairs() {
    // Every stream fills one whole group. Adding a group moves all three
    // copies of each affected stream. Adding a node can move only one.
    let (peak, one, group, pairs, sources, losses) = measure(6, 3, 10000);
    assert_eq!((pairs, sources, losses), (6, 2, 2));
    assert!((5000..5500).contains(&peak));
    assert!((3400..4100).contains(&one));
    assert!((9000..11000).contains(&group));
}
