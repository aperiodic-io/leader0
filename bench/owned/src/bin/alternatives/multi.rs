use openpaxos_engine::{Engine, NodeState};
use openpaxos_testing::sim::Sim;
use openpaxos_types::{Ballot, LogState, declare_paxos_types};
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Ms(u64);
impl From<u64> for Ms {
    fn from(v: u64) -> Self {
        Self(v)
    }
}
impl std::ops::Add<std::time::Duration> for Ms {
    type Output = Self;
    fn add(self, d: std::time::Duration) -> Self {
        Self(self.0 + d.as_millis() as u64)
    }
}
declare_paxos_types! {pub Types {Cmd=u64,Instant=Ms}}
pub fn replica(n: usize) -> impl Fn(usize) -> Engine<Types> {
    let members = Sim::<Types>::new(&[1, 2, 3], n as u64).cluster(&[1, 2, 3]);
    move |i| {
        Engine::new(
            (i % 3 + 1) as u64,
            Default::default(),
            NodeState::restore(LogState {
                promised: Ballot::zero(),
                accepted_ballot: Ballot::zero(),
                accepted_idx: 0,
                decided_idx: 0,
                first_index: 1,
                last_index: 0,
                last_config: Some((0, members.clone())),
            }),
            Ms(0),
            0,
        )
    }
}
pub fn exercise() {
    for seed in 1..=3 {
        let mut s =
            Sim::<Types>::with_config_and_learners(&[1, 2, 3], &[4, 5], &Default::default(), seed);
        s.step(300);
        let (mut leader, first) = s.write_round_robin(&1).expect("first ack");
        for ids in [&[1, 2, 3, 4, 5][..], &[1, 2, 3]] {
            assert!(s.change_membership(&leader, s.cluster(ids)));
            s.step(300);
            assert_eq!(
                s.engine(&leader)
                    .unwrap()
                    .state
                    .committed_config
                    .voters
                    .len(),
                ids.len()
            );
            if ids.len() == 5 {
                for i in 1..=3 {
                    for j in 4..=5 {
                        s.isolate(i, j);
                        s.isolate(j, i);
                    }
                }
                assert!(s.write(&4, 4).is_none());
                assert!(s.write(&5, 5).is_none());
                let (l, index) = s.write_round_robin(&2).expect("majority ack");
                assert!(l <= 3 && index > first);
                s.heal_all();
                s.step(300);
                leader = s.write_round_robin(&3).unwrap().0;
            }
        }
        s.restart(&leader);
        s.step(300);
        let (_, last) = s.write_round_robin(&6).unwrap();
        assert!(last > first);
        println!("open: seed {seed} 3-5-3, cut and restart, ack indices {first}..{last}");
    }
}
