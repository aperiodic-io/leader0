use protobuf::Message as _;
use raft::{Config, RawNode, StateRole, eraftpb::*, storage::MemStorage};
type R = RawNode<MemStorage>;
pub fn replica(id: u64) -> R {
    let c = Config {
        id,
        ..Default::default()
    };
    R::new(
        &c,
        MemStorage::new_with_conf_state((vec![1, 2, 3], vec![])),
        &slog::Logger::root(slog::Discard, slog::o!()),
    )
    .unwrap()
}
struct Node {
    r: R,
    applied: Vec<Vec<u8>>,
}
impl Node {
    fn apply(&mut self, entries: Vec<Entry>) {
        for e in entries {
            if e.get_entry_type() == EntryType::EntryConfChangeV2 {
                let cc = ConfChangeV2::parse_from_bytes(&e.data).unwrap();
                let cs = self.r.apply_conf_change(&cc).unwrap();
                self.r.mut_store().wl().set_conf_state(cs);
            } else if !e.data.is_empty() {
                self.applied.push(e.data.to_vec());
            }
        }
    }
}
fn drain(nodes: &mut [Node], cut: &[u64]) -> usize {
    let mut sent = 0;
    for _ in 0..256 {
        let mut net = vec![];
        let mut progress = false;
        for n in nodes.iter_mut() {
            if !n.r.has_ready() {
                continue;
            }
            progress = true;
            let mut rd = n.r.ready();
            assert!(rd.snapshot().is_empty());
            n.r.mut_store().wl().append(rd.entries()).unwrap();
            if let Some(h) = rd.hs() {
                n.r.mut_store().wl().set_hardstate(h.clone());
            }
            net.extend(rd.take_messages());
            net.extend(rd.take_persisted_messages());
            n.apply(rd.take_committed_entries());
            let mut lr = n.r.advance(rd);
            if let Some(index) = lr.commit_index() {
                n.r.mut_store().wl().commit_to(index).unwrap();
            }
            net.extend(lr.take_messages());
            n.apply(lr.take_committed_entries());
            n.r.advance_apply();
        }
        if !progress {
            return sent;
        }
        sent += net.len();
        for m in net {
            if cut.contains(&m.from) != cut.contains(&m.to) {
                continue;
            }
            let from = m.from;
            let dest = &mut nodes[m.to as usize - 1].r;
            if let Err(e) = dest.step(m) {
                assert!(
                    matches!(e, raft::Error::StepPeerNotFound)
                        && from >= 4
                        && dest.raft.prs().get(from).is_none(),
                    "{e:?}"
                );
            }
        }
    }
    panic!("did not settle")
}
fn change(nodes: &mut [Node], grow: bool) {
    let mut cc = ConfChangeV2::default();
    cc.set_transition(ConfChangeTransition::Explicit);
    for id in [4, 5] {
        let mut one = ConfChangeSingle {
            node_id: id,
            ..Default::default()
        };
        one.set_change_type(if grow {
            ConfChangeType::AddNode
        } else {
            ConfChangeType::RemoveNode
        });
        cc.mut_changes().push(one);
    }
    nodes[0].r.propose_conf_change(vec![], cc).unwrap();
    drain(nodes, &[]);
    assert!(
        !nodes[0]
            .r
            .raft
            .prs()
            .conf()
            .to_conf_state()
            .voters_outgoing
            .is_empty()
    );
    nodes[0]
        .r
        .propose_conf_change(vec![], ConfChangeV2::default())
        .unwrap();
    drain(nodes, &[1, 4, 5]);
    // A,D,E are a majority of five but cannot leave joint configuration alone.
    let pending = nodes[0].r.raft.raft_log.last_index();
    for id in [1, 4, 5] {
        assert_eq!(nodes[0].r.raft.prs().get(id).unwrap().matched, pending);
    }
    assert!(nodes[0].r.raft.raft_log.committed < pending);
    assert!(
        !nodes[0]
            .r
            .raft
            .prs()
            .conf()
            .to_conf_state()
            .voters_outgoing
            .is_empty()
    );
    for _ in 0..5 {
        nodes[0].r.tick();
        drain(nodes, &[]);
    }
    let cs = nodes[0].r.raft.prs().conf().to_conf_state();
    assert!(cs.voters_outgoing.is_empty());
    assert_eq!(cs.voters.len(), if grow { 5 } else { 3 });
}
pub fn exercise() {
    owned_group();
    let mut ns: Vec<_> = (1..=5)
        .map(|id| Node {
            r: replica(id),
            applied: vec![],
        })
        .collect();
    ns[0].r.campaign().unwrap();
    let campaign = drain(&mut ns, &[]);
    assert_eq!(ns[0].r.raft.state, StateRole::Leader);
    ns[0].r.propose(vec![], b"writer".to_vec()).unwrap();
    let first = drain(&mut ns, &[]);
    assert_eq!(ns[0].applied, [b"writer"]);
    change(&mut ns, true);
    ns[3].r.campaign().unwrap();
    drain(&mut ns, &[]);
    assert_eq!(ns[3].r.raft.state, StateRole::Leader);
    ns[3].r.propose(vec![], b"minority".to_vec()).unwrap();
    drain(&mut ns, &[4, 5]);
    assert_eq!(ns[3].applied, [b"writer"]);
    ns[0].r.campaign().unwrap();
    drain(&mut ns, &[4, 5]);
    assert_eq!(ns[0].r.raft.state, StateRole::Leader);
    ns[0].r.propose(vec![], b"majority".to_vec()).unwrap();
    drain(&mut ns, &[4, 5]);
    let expected = [b"writer".to_vec(), b"majority".to_vec()];
    assert_eq!(ns[0].applied, expected);
    for _ in 0..5 {
        ns[0].r.tick();
        drain(&mut ns, &[]);
    }
    for n in &ns {
        assert_eq!(n.applied, expected);
    }
    change(&mut ns, false);
    ns[0].r.propose(vec![], b"tail".to_vec()).unwrap();
    drain(&mut ns, &[]);
    for n in &ns[..3] {
        assert_eq!(n.applied.last().unwrap(), b"tail");
    }
    println!(
        "raft: campaign {campaign} messages, first proposal {first}, 3-5-3 old leader isolated, divergent tail replaced"
    );
}

// A second group. Interpret its committed commands as two streams.
fn owned_group() {
    let mut ns: Vec<_> = (1..=3)
        .map(|id| Node {
            r: replica(id),
            applied: vec![],
        })
        .collect();
    ns[0].r.campaign().unwrap();
    drain(&mut ns, &[]);
    // Each log byte indexes the same immutable command table at each node.
    enum Command {
        Plain,
        Claim(u64),
        Append(u64, usize, u8),
    }
    use super::register::Mode::*;
    use Command::*;
    let commands = [
        (0, Plain),
        (0, Claim(1)),
        (1, Claim(1)),
        (1, Append(1, 0, 7)),
        (1, Claim(42)),
        (1, Append(1, 1, 8)),
        (1, Plain),
        (1, Claim(2)),
        (1, Append(42, 1, 9)),
        (1, Append(42, 1, 10)),
    ];
    for i in 0..commands.len() as u8 {
        if i == 4 {
            ns[1].r.campaign().unwrap();
            drain(&mut ns, &[]);
            assert_eq!(ns[1].r.raft.state, StateRole::Leader);
        }
        ns[usize::from(i >= 4)].r.propose(vec![], vec![i]).unwrap();
        drain(&mut ns, &[]);
    }
    for n in ns {
        assert_eq!(n.applied.len(), commands.len());
        let mut mode = [Empty; 2];
        let mut data = [Vec::new(), Vec::new()];
        let replies: Vec<_> = n
            .applied
            .iter()
            .map(|entry| {
                let (stream, ref command) = commands[entry[0] as usize];
                let m = &mut mode[stream];
                match (*m, command) {
                    (Empty, Plain) => *m = Writer,
                    (Empty, Claim(e)) => *m = Owned(*e),
                    (Owned(old), Claim(e)) if *e > old => *m = Owned(*e),
                    (Owned(old), Append(e, seq, value))
                        if *e == old && *seq == data[stream].len() =>
                    {
                        data[stream].push(*value)
                    }
                    _ => return false,
                }
                true
            })
            .collect();
        assert_eq!(mode, [Writer, Owned(42)]);
        assert_eq!(data[1], [7, 9]);
        assert_eq!(
            replies,
            [
                true, false, true, true, true, false, false, false, true, false
            ]
        );
    }
    println!(
        "raft: two streams across a new leader, 10 committed commands, 5 admitted, bytes [7,9]"
    );
}
