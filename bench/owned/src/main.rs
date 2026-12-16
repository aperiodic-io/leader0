use omnipaxos::{OmniPaxos, OmniPaxosConfig, macros::Entry, messages::Message};
use omnipaxos_storage::memory_storage::MemoryStorage;

#[derive(Clone, Debug, Entry)]
struct Batch(Vec<u8>);
type Replica = OmniPaxos<Batch, MemoryStorage<Batch>>;

fn replica(pid: u64) -> Replica {
    let mut c = OmniPaxosConfig::default();
    c.cluster_config.configuration_id = 1;
    c.cluster_config.nodes = vec![1, 2, 3];
    c.server_config.pid = pid;
    c.server_config.buffer_size = 1;
    c.build(MemoryStorage::default()).unwrap()
}
// Drain to quiescence. Node 1 can miss an arbitrary number of takeovers.
fn drain(nodes: &mut [Replica], isolated: bool) {
    for _ in 0..100 {
        let mut queue = vec![];
        for node in &mut *nodes {
            node.take_outgoing_messages(&mut queue);
        }
        if queue.is_empty() {
            return;
        }
        for m in queue {
            if matches!(m, Message::BLE(_))
                || isolated && (m.get_receiver() == 1 || m.get_sender() == 1)
            {
                continue;
            }
            nodes[m.get_receiver() as usize - 1].handle_incoming(m);
        }
    }
    panic!("did not quiesce")
}

fn leadership() {
    let mut nodes = [replica(1), replica(2), replica(3)];
    for i in 0..41 {
        let j = 1 + i % 2;
        nodes[j].try_become_leader();
        drain(&mut nodes, true);
        assert_eq!(nodes[j].get_current_leader(), Some((j as u64 + 1, true)));
    }
    nodes[1].append(Batch(vec![7])).unwrap();
    drain(&mut nodes, true);
    assert_eq!(nodes[1].get_decided_idx(), 1);
    assert_eq!(nodes[1].get_promise().n, 41);
    for round in 1..=42 {
        nodes[0].try_become_leader();
        drain(&mut nodes, false);
        assert_eq!(nodes[0].get_promise().n, round);
        assert_eq!(nodes[0].get_current_leader(), Some((1, round == 42)));
    }
    let Some(omnipaxos::util::LogEntry::Decided(Batch(bytes))) = nodes[0].read(0) else {
        panic!("missing decision")
    };
    assert_eq!(bytes, [7]);
    println!("missed 41 rounds, acquired on attempt 42, recovered decision");
}

fn rss() -> usize {
    std::fs::read_to_string("/proc/self/smaps_rollup")
        .unwrap()
        .lines()
        .find(|s| s.starts_with("Rss:"))
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<usize>()
        .unwrap()
        * 1024
}
fn measure<T>(kind: &str, n: usize, make: impl Fn(usize) -> T) {
    let before = rss();
    let start = std::time::Instant::now();
    let items: Vec<_> = (0..n).map(make).collect();
    let ns = start.elapsed().as_nanos();
    let delta = rss() - before;
    std::hint::black_box(&items);
    println!("{kind},{n},{delta},{ns}");
}
fn main() {
    let mut args = std::env::args().skip(1);
    let kind = args.next().unwrap();
    if kind == "leadership" {
        return leadership();
    }
    let n = args.next().unwrap().parse().unwrap();
    match kind.as_str() {
        "op" => measure(&kind, n, |i| replica(1 + (i % 3) as u64)),
        "owner" => {
            let make = leader0_node::owner::idle_owners();
            measure(&kind, n, |i| {
                (
                    make(i),
                    leader0_node::owned::Copy {
                        fence: 1,
                        log: vec![(1, 0)],
                        ..Default::default()
                    },
                )
            })
        }
        _ => panic!("expected leadership, op or owner"),
    }
}
