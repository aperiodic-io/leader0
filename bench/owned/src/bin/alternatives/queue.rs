use super::driver::{Cluster, config};
use quepaxa::{Replica, Timestamp};

pub fn replica(i: usize) -> Replica {
    Replica::new(config((i % 3) as u32, &[0, 1, 2], 0), [], Timestamp(0)).unwrap()
}
pub fn exercise() {
    let mut c = Cluster::from_configs((0..5).map(|i| config(i, &[0, 1, 2], 0)).collect());
    c.propose(0, "writer");
    c.settle();
    let base = c.nodes[0].disk.len();
    let bytes = |c: &Cluster| c.nodes[0].disk.iter().map(|b| b.len()).sum::<usize>();
    let start = bytes(&c);
    for _ in 0..100 {
        let id = c.propose(0, "x");
        c.settle();
        assert_eq!(c.nodes[0].committed.last(), Some(&id));
    }
    println!(
        "que: 100 local fast writes, {} leader records {} bytes",
        c.nodes[0].disk.len() - base,
        bytes(&c) - start
    );
    for members in [&[0, 1, 2, 3, 4][..], &[0, 1, 2]] {
        c.propose_reconfiguration(0, members, &[]);
        c.settle();
        for _ in 0..70 {
            c.propose(0, "fill");
            c.settle();
        }
        assert_eq!(
            c.nodes[0].reconfigured.last().unwrap().2.len(),
            members.len()
        );
        if members.len() == 5 {
            c.cut = true;
            let lost = c.propose(3, "unknown");
            let win = c.propose(0, "majority");
            c.run_for(100_000_000);
            assert!(!c.nodes[3].committed.contains(&lost));
            assert!(c.nodes[0].committed.contains(&win));
            c.cut = false;
            c.run_for(1_000_000_000);
            for n in &c.nodes {
                assert_eq!(n.applied, c.nodes[0].applied);
            }
        }
    }
    c.crash(0);
    let id = c.propose(1, "after");
    c.run_for(1_000_000_000);
    assert!(c.nodes[1].committed.contains(&id));
    c.restart(0, 1);
    c.run_for(1_000_000_000);
    assert_eq!(c.nodes[0].applied, c.nodes[1].applied);
    assert_eq!(c.nodes[0].applied[0], "writer");
    assert!(c.nodes[0].applied.iter().any(|b| b == "majority"));
    println!(
        "que: 3-5-3, cut, leader crash, replay, {} applied",
        c.nodes[0].applied.len()
    );
}
