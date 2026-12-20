//! Appends pipelined through one coordinator (`Coordinator::pipe` with appends in flight,
//! crates/models/src/owner_pipeline.rs): each at the number after the one before it, decided
//! in their order, the first's failure failing every one after it.

use super::*;
use leader0_wire::proto::LogId;

const STREAM: &str = "s";

fn batch(seq: u64, n: usize) -> Bytes {
    let log = LogId {
        stream: STREAM.into(),
        writer: OWNER.into(),
        epoch: 2,
    };
    let ev: Vec<(u64, &[u8])> = (0..n).map(|_| (seq, &b"x"[..])).collect();
    Batch::encode(&log, seq, &ev).expect("a batch")
}

fn copy(held: u64) -> Reply {
    Ok(Answer::Resp(ControlResp::Copy {
        fence: 2,
        log: vec![(2, 0)],
        held,
        refused: None,
        ckpt: None,
        acked: 0,
        lists: vec![],
    }))
}

/// An owner of epoch 2 that holds nothing yet, on three nodes.
fn owner() -> Coordinator {
    let (mut co, _) = Coordinator::takeover(STREAM, 2, vec![0, 1, 2]);
    co.set(vec![(2, 0)], 0, 0, vec![(0, 0), (1, 0), (2, 0)]);
    // (a majority of the three, as the takeover would have it)
    co.need = 2;
    co
}

/// The sends of `acts`, by node.
fn sends(acts: &[Action]) -> Vec<(usize, Call)> {
    acts.iter()
        .filter_map(|a| match a {
            Action::Send { call, node, .. } => Some((*node, *call)),
            _ => None,
        })
        .collect()
}

/// The outcomes in `acts`, in order: Ok(seq) stored, Err(why) failed.
fn outcomes(acts: &[Action]) -> Vec<Result<u64, String>> {
    acts.iter()
        .filter_map(|a| match a {
            Action::Done(Done::Stored(s)) => Some(Ok(*s)),
            Action::Done(Done::Failed(e)) => Some(Err(format!("{e:#}"))),
            Action::Done(d) => panic!("{d:?}"),
            _ => None,
        })
        .collect()
}

/// Every send of `calls` answered `reply`, the outcomes they release.
fn answer(co: &mut Coordinator, calls: &[(usize, Call)], reply: impl Fn() -> Reply) -> Vec<Action> {
    let mut out = vec![];
    for &(_, call) in calls {
        out.extend(co.step(Event::Answered {
            call,
            reply: reply(),
        }));
    }
    out
}

/// Why: a second append goes out while the first is in flight, at the number after it, and
/// its acknowledgement waits for the first's however their answers come (`in_order`).
#[test]
fn a_second_append_goes_out_before_the_first_is_answered_and_is_acknowledged_after_it() {
    let mut co = owner();
    let first = sends(&co.pipe(&batch(0, 1), false));
    let second = sends(&co.pipe(&batch(1, 2), false));
    assert_eq!((first.len(), second.len()), (3, 3));
    // (the second's answers first: nothing is acknowledged yet)
    let acts = answer(&mut co, &second, || copy(3));
    assert!(outcomes(&acts).is_empty(), "{acts:?}");
    let acts = answer(&mut co, &first, || copy(3));
    assert_eq!(outcomes(&acts), [Ok(0), Ok(1)]);
    assert_eq!(co.len(), 3);
    // (nothing in flight: the next append is a round of its own)
    assert_eq!(sends(&co.pipe(&batch(3, 1), false)).len(), 3);
}

/// Why: a node that took the second append's request before the first's holds less than its
/// number and answers short; once the first is answered there it is sent the second again
/// (model `Resend`), and the second is acknowledged.
#[test]
fn a_node_that_took_the_second_before_the_first_is_sent_it_again() {
    let mut co = owner();
    let first = sends(&co.pipe(&batch(0, 1), false));
    let second = sends(&co.pipe(&batch(1, 1), false));
    let acts = answer(&mut co, &second, || copy(0));
    assert!(outcomes(&acts).is_empty(), "{acts:?}");
    let acts = answer(&mut co, &first, || copy(1));
    assert_eq!(outcomes(&acts), [Ok(0)]);
    let again = sends(&acts);
    assert_eq!(again.len(), 3, "{acts:?}");
    let acts = answer(&mut co, &again, || copy(2));
    assert_eq!(outcomes(&acts), [Ok(1)]);
}

/// Why: a later append is decided only once every send of it is answered (`join_round`),
/// though the one before it is decided: a node that answers later may hold it.
#[test]
fn a_later_append_waits_for_each_of_its_answers() {
    let mut co = owner();
    let first = sends(&co.pipe(&batch(0, 1), false));
    let second = sends(&co.pipe(&batch(1, 1), false));
    assert!(answer(&mut co, &second[..2], || copy(2)).is_empty());
    let acts = answer(&mut co, &first, || copy(2));
    assert_eq!(outcomes(&acts), [Ok(0)]);
    let acts = answer(&mut co, &second[2..], || copy(2));
    assert_eq!(outcomes(&acts), [Ok(1)]);
}

/// Why: the first append's outcome not known fails it and every append after it, and the
/// owner takes no other (`poison_later`): none is acknowledged past an outcome not known.
#[test]
fn an_unknown_first_fails_every_append_after_it() {
    let mut co = owner();
    let first = sends(&co.pipe(&batch(0, 1), false));
    let second = sends(&co.pipe(&batch(1, 1), false));
    let acts = answer(&mut co, &second, || copy(2));
    assert!(outcomes(&acts).is_empty());
    let acts = answer(&mut co, &first[..1], || copy(2));
    assert!(outcomes(&acts).is_empty());
    // (the two that failed are caught up from the one that took it, and fail again)
    let mut acts = answer(&mut co, &first[1..], || Err(anyhow!("lost")));
    let mut all = vec![];
    while !sends(&acts).is_empty() {
        all.extend(outcomes(&acts));
        acts = answer(&mut co, &sends(&acts), || Err(anyhow!("lost")));
    }
    all.extend(outcomes(&acts));
    let got = all;
    assert!(matches!(&got[..], [Err(_)]), "{got:?}");
    // (the second's answers are stale now, and the owner takes nothing more)
    assert!(answer(&mut co, &second, || copy(2)).is_empty());
    let acts = co.pipe(&batch(1, 1), false);
    assert!(
        matches!(&outcomes(&acts)[..], [Err(e)] if e.contains("unknown")),
        "{acts:?}"
    );
}

/// Why: at most `DEPTH` appends are in flight; one past it is refused at once, sending
/// nothing.
#[test]
fn no_more_than_depth_appends_are_in_flight() {
    let mut co = owner();
    for k in 0..DEPTH as u64 {
        assert_eq!(sends(&co.pipe(&batch(k, 1), false)).len(), 3);
    }
    let acts = co.pipe(&batch(DEPTH as u64, 1), false);
    assert!(sends(&acts).is_empty());
    assert!(
        matches!(&outcomes(&acts)[..], [Err(e)] if e.contains("in flight")),
        "{acts:?}"
    );
}

/// Why: an append `append` started is dropped with its request (the owner's own host), its
/// outcome not known: no append is pipelined behind it, and its number is still the next
/// (`poison_first`; the differential check found a pipelined one slipping in there).
#[test]
fn nothing_is_pipelined_behind_an_append_that_was_not_piped() {
    let mut co = owner();
    assert_eq!(sends(&co.append(&batch(0, 1), false)).len(), 3);
    assert_eq!((co.next(), co.in_flight()), (0, 0));
    let acts = co.pipe(&batch(1, 1), false);
    assert!(sends(&acts).is_empty());
    assert!(
        matches!(&outcomes(&acts)[..], [Err(e)] if e.contains("unknown")),
        "{acts:?}"
    );
}

mod model {
    //! Random schedules of pipelined appends against simulated nodes (the differential
    //! check's `Sim`): requests delivered in any order (a later append's before an earlier
    //! one's), answers fed in any order, doubled, or lost before or after the node took the
    //! request, and a rival's claim landing on a node. After every step: acknowledgements in
    //! order and without a gap, none past an outcome not known, each acknowledged append held
    //! by a majority, none told refused held anywhere, and no node holding other bytes than
    //! the owner's at a number of its epoch (model `OwnerPipeline`'s `InOrder`,
    //! `NoAckPastUnknown`, `AckHeld`, `RefusedHeldNowhere`, `OneLogPerEpoch`). Once everything lands,
    //! every append has its outcome.
    use super::super::model_coordinator::Sim;
    use super::*;
    use crate::owner::{self, Net};
    use leader0_wire::proto::Kind;
    use proptest::prelude::*;
    use std::sync::Arc;

    /// A call to node `node`, run on the simulated nodes now: its answer.
    fn deliver(sim: &Arc<Sim>, node: usize, c: Control) -> Reply {
        let mut fut = sim.call(node as u32, c);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        match fut.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(r) => r.and_then(|f| match f.kind {
                Kind::Batches => Ok(Answer::Batches(owner::batches(&f)?)),
                _ => Ok(Answer::Resp(serde_json::from_slice(&f.body)?)),
            }),
            std::task::Poll::Pending => panic!("a simulated node with no faults answers at once"),
        }
    }

    /// The pipeline's state as a host keeps it: the requests not delivered, the answers not
    /// fed, each append sent (number, end, bytes) and the outcomes seen.
    struct Host {
        sim: Arc<Sim>,
        co: Coordinator,
        pending: Vec<(Call, usize, Control)>,
        waiting: Vec<(Call, Reply)>,
        sent: Vec<(u64, u64, Bytes)>,
        stored: Vec<u64>,
        failed: bool,
        /// The appends told refused (number, bytes).
        refused: Vec<(u64, Bytes)>,
    }

    impl Host {
        fn new() -> Host {
            let sim = Sim::new(0, 0, 3);
            let (mut co, acts) = Coordinator::takeover(STREAM, 2, vec![0, 1, 2]);
            // (the takeover in order, every answer at once)
            let mut queue: VecDeque<Action> = acts.into_iter().collect();
            while let Some(a) = queue.pop_front() {
                match a {
                    Action::Send { call, node, req } => {
                        let (Request::Control(c) | Request::Fetch(c)) = req;
                        let reply = deliver(&sim, node, c);
                        queue.extend(co.step(Event::Answered { call, reply }));
                    }
                    Action::Done(Done::Claimed) => break,
                    Action::Tell => {}
                    a => panic!("{a:?}"),
                }
            }
            Host {
                sim,
                co,
                pending: vec![],
                waiting: vec![],
                sent: vec![],
                stored: vec![],
                failed: false,
                refused: vec![],
            }
        }

        fn take(&mut self, acts: Acts, own: bool) {
            for a in acts {
                match a {
                    Action::Send { call, node, req } => {
                        let (Request::Control(c) | Request::Fetch(c)) = req;
                        self.pending.push((call, node, c));
                    }
                    Action::Done(Done::Stored(s)) => self.stored.push(s),
                    Action::Done(Done::Failed(_)) if own => {}
                    Action::Done(Done::Failed(e)) => {
                        // (the first in flight's: the one after the last stored)
                        if e.downcast_ref::<Refused>().is_some() {
                            let a = &self.sent[self.stored.len()];
                            self.refused.push((a.0, a.2.clone()));
                        }
                        self.failed = true;
                    }
                    Action::Tell => {}
                    a => panic!("{a:?}"),
                }
            }
        }

        fn step(&mut self, what: u8, pick: usize, n: usize) {
            match what % 8 {
                // (the client's next append, of 1 or 2 events)
                0 => {
                    let seq = self.co.next();
                    let b = batch(seq, 1 + pick % 2);
                    let acts = self.co.pipe(&b, false);
                    let sent = acts.iter().any(|a| matches!(a, Action::Send { .. }));
                    if sent {
                        let end = Batch::parse(b.clone()).unwrap().end_seq();
                        self.sent.push((seq, end, b));
                    }
                    // (one refused at once is its own: in flight already, or poisoned)
                    self.take(acts, true);
                }
                // (a request lands, its answer in flight)
                1 | 2 if !self.pending.is_empty() => {
                    let (call, node, c) = self.pending.remove(pick % self.pending.len());
                    let reply = deliver(&self.sim, node, c);
                    self.waiting.push((call, reply));
                }
                // (an answer reaches the coordinator, once or twice)
                3 | 4 if !self.waiting.is_empty() => {
                    let (call, reply) = self.waiting.remove(pick % self.waiting.len());
                    let twice = n % 5 == 0;
                    let copy = match (&reply, twice) {
                        (Ok(Answer::Resp(r)), true) => Some(Ok(Answer::Resp(r.clone()))),
                        _ => None,
                    };
                    let acts = self.co.step(Event::Answered { call, reply });
                    self.take(acts, false);
                    if let Some(reply) = copy {
                        assert!(self.co.step(Event::Answered { call, reply }).is_empty());
                    }
                }
                // (a request lost, before its node took it or after)
                5 if !self.pending.is_empty() => {
                    let (call, node, c) = self.pending.remove(pick % self.pending.len());
                    if n % 2 == 0 {
                        deliver(&self.sim, node, c);
                    }
                    let reply = Err(anyhow!("node {node}: lost"));
                    let acts = self.co.step(Event::Answered { call, reply });
                    self.take(acts, false);
                }
                // (a rival's claim lands on a node: it refuses this owner from now on)
                6 if n % 3 == 0 => {
                    self.sim.nodes.lock().unwrap()[pick % 3].fence = 3;
                }
                _ => {}
            }
        }

        fn check(&self) {
            // (in order, without a gap, from the takeover's length 0)
            let want: Vec<u64> = self
                .sent
                .iter()
                .take(self.stored.len())
                .map(|a| a.0)
                .collect();
            assert_eq!(self.stored, want, "InOrder");
            if self.failed {
                assert!(
                    self.co.in_flight() == 0,
                    "NoAckPastUnknown: {}",
                    self.co.in_flight()
                );
            }
            let nodes = self.sim.nodes.lock().unwrap();
            for &s in &self.stored {
                let (_, end, b) = self.sent.iter().find(|a| a.0 == s).unwrap();
                let holding = (nodes.iter())
                    .filter(|n| n.held() >= *end && n.batches.get(&s).is_some_and(|x| x.2 == *b))
                    .count();
                assert!(holding >= 2, "AckHeld: {s} held by {holding}");
            }
            for (s, b) in &self.refused {
                let held = nodes
                    .iter()
                    .any(|n| n.batches.get(s).is_some_and(|x| x.2 == *b));
                assert!(!held, "RefusedHeldNowhere: {s}");
            }
            for n in nodes.iter() {
                for (s, (epoch, _, b)) in &n.batches {
                    if *epoch == 2
                        && let Some(a) = self.sent.iter().find(|a| a.0 == *s)
                    {
                        assert_eq!(*b, a.2, "OneLogPerEpoch at {s}");
                    }
                }
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(400))]
        /// Why: the pipeline's rules against any order of its requests and answers, doubled
        /// or lost: in order, none past an unknown, each ack held, one log of the epoch, and
        /// every append settled once the rest is delivered.
        #[test]
        fn pipelined_appends_keep_their_order_and_their_acks_held(
            steps in prop::collection::vec((any::<u8>(), any::<usize>()), 1..120),
        ) {
            let mut h = Host::new();
            for (n, &(what, pick)) in steps.iter().enumerate() {
                h.step(what, pick, n);
                h.check();
            }
            // (everything lands, every answer fed: nothing is left in flight)
            let mut n = 0;
            while !h.pending.is_empty() || !h.waiting.is_empty() {
                h.step(if h.waiting.is_empty() { 1 } else { 3 }, 0, n + 1);
                h.check();
                n += 1;
                assert!(n < 10_000, "the pipeline settles");
            }
            prop_assert_eq!(h.co.in_flight(), 0, "every append settled");
        }
    }
}
