use pnyx::{Acceptor, Change, Chosen, Proposer, Step};
use std::collections::VecDeque;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Empty,
    Writer,
    Owned(u64),
}
type A = Acceptor<u8, Mode>;
type P = Proposer<u8, Mode>;

// Only reachable acceptors see requests. A missing quorum cannot complete.
fn update(p: &mut P, nodes: &mut [A], live: &[u8], members: &[u8], want: Mode) -> Option<Mode> {
    drive(p, nodes, live, members, want, |_| {})
}

fn drive(
    p: &mut P,
    nodes: &mut [A],
    live: &[u8],
    members: &[u8],
    want: Mode,
    after_read: impl FnOnce(&mut [A]),
) -> Option<Mode> {
    let mut pause = Some(after_read);
    let mut q = VecDeque::new();
    let mut step = p.begin();
    for _ in 0..256 {
        match step {
            Step::Send(req) => q.extend(req),
            Step::Wait => {}
            Step::Retry { .. } => {
                q.clear();
                step = p.begin();
                continue;
            }
            Step::Read(old) => {
                if let Some(interleave) = pause.take() {
                    interleave(nodes);
                }
                step = p.decide(if !members.is_empty() {
                    Change::Close(
                        old.value,
                        old.config
                            .successor(members.iter().copied().collect(), false),
                    )
                } else {
                    match (old.value, want) {
                        (Mode::Empty, _) => Change::Set(want),
                        (Mode::Owned(a), Mode::Owned(b)) if b > a => Change::Set(want),
                        _ => Change::Keep,
                    }
                });
                continue;
            }
            Step::Done(c) => return Some(*c.state()),
            Step::OutOfBallots => panic!(),
        }
        let (id, r) = q.pop_front()?;
        if !live.contains(&id) {
            step = p.unreachable(id);
            continue;
        }
        let (reply, _) = nodes[id as usize].handle(r).unwrap();
        step = p.receive(id, reply);
    }
    None
}
const ABC: &[u8] = &[0, 1, 2];
const ALL: &[u8] = &[0, 1, 2, 3, 4];
fn cluster() -> (P, Vec<A>) {
    let c = Chosen::genesis(0, Mode::Empty);
    let mut nodes = vec![A::default(); 5];
    nodes[0] = A::genesis(c.clone(), ());
    let mut p = P::new(0, c);
    update(&mut p, &mut nodes, ABC, ABC, Mode::Empty).unwrap();
    (p, nodes)
}
pub fn replica() -> A {
    let (mut p, mut a) = cluster();
    update(&mut p, &mut a, ABC, &[], Mode::Owned(1)).unwrap();
    a.remove(1)
}
pub fn exercise() {
    use Mode::*;
    for (first, second) in [(Writer, Owned(1)), (Owned(1), Writer)] {
        let (mut p, mut a) = cluster();
        let mut stale = P::new(2, p.known().clone());
        // Read Empty on B,C, then let A,B finish the rival before accepting.
        let mut raced = a.clone();
        let mut rival = P::new(0, p.known().clone());
        let mut reader = P::new(2, p.known().clone());
        let outcome = drive(&mut reader, &mut raced, &[1, 2], &[], second, |nodes| {
            assert_eq!(update(&mut rival, nodes, &[0, 1], &[], first), Some(first));
        });
        assert_eq!(outcome, Some(first));
        assert_eq!(update(&mut p, &mut a, &[0, 1], &[], first), Some(first));
        assert_eq!(
            update(&mut stale, &mut a, &[1, 2], &[], second),
            Some(first)
        );
    }
    let (mut p, mut a) = cluster();
    assert_eq!(update(&mut p, &mut a, ABC, &[], Owned(1)), Some(Owned(1)));
    update(&mut p, &mut a, ABC, ALL, Empty).unwrap();
    let mut old = P::new(4, p.known().clone());
    assert_eq!(update(&mut p, &mut a, ABC, &[], Owned(42)), Some(Owned(42)));
    assert_eq!(update(&mut old, &mut a, &[3, 4], &[], Owned(2)), None);
    old.abort();
    update(&mut p, &mut a, ABC, ABC, Empty).unwrap();
    assert_eq!(
        update(&mut old, &mut a, ALL, &[], Owned(2)),
        Some(Owned(42))
    );
    println!("pnyx: intersecting writer/claim quorums both orders, 3-5-3, stale epoch refused");
}
