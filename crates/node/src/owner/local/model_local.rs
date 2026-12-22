//! `owner::Local` on a real node against a reference that takes the same steps
//! (crates/models/src/owned_local.rs, `OwnedLocal`): claims (some cut by a restart between the
//! promise and the answer), appends at the number their client expects or one past it,
//! restarts, deletes, reads and looks. After every step the node's answer is the reference's,
//! and the model's invariants hold of what the clients were told.

use super::*;
use crate::node::NodeConfig;
use leader0_wire::owned::ControlEvent;
use leader0_wire::proto::{Frame, Kind};
use proptest::prelude::*;
use std::collections::BTreeMap;

const STREAM: &str = "s";

#[derive(Clone, Debug)]
enum Step {
    /// A claim at the epoch, answered (`Promise` then `Answer`).
    Claim(u64),
    /// A claim at the epoch whose node restarts between the promise and the answer.
    PromiseCrash(u64),
    /// The claim of the epoch appends at its length plus `skip` (`Store`, `Ack`).
    Append(u64, u64),
    Crash,
    Delete,
    Read(u64),
    Current(u64),
    /// The claim of the epoch appends a checkpoint, and waits for its mark (`told`).
    Checkpoint(u64),
    /// The claim of the epoch appends a handoff, and waits for its mark.
    Handoff(u64),
    /// The claim's control look: its latest checkpoint, and the last event if a handoff.
    Control(u64),
    /// The claim of the epoch sends a batch of another epoch's log.
    Malformed(u64),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        3 => (1u64..7).prop_map(Step::Claim),
        1 => (1u64..7).prop_map(Step::PromiseCrash),
        5 => ((1u64..7), prop_oneof![4 => Just(0u64), 1 => Just(1u64)])
            .prop_map(|(e, s)| Step::Append(e, s)),
        1 => Just(Step::Crash),
        1 => Just(Step::Delete),
        1 => (1u64..7).prop_map(Step::Read),
        1 => (1u64..7).prop_map(Step::Current),
        1 => (1u64..7).prop_map(Step::Checkpoint),
        1 => (1u64..7).prop_map(Step::Handoff),
        1 => (1u64..7).prop_map(Step::Control),
        1 => (1u64..7).prop_map(Step::Malformed),
    ]
}

/// What a client is answered, as the reference and the node say it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Said {
    Claimed(u64),
    Stored(u64),
    Refused(OwnerCode, u64),
    Events(Vec<Vec<u8>>),
    Current(bool),
    Control(Option<(u64, String)>, Option<(u64, u64, String, String)>),
}

/// A claim the reference holds: its length, and the latest checkpoint it knows.
#[derive(Clone, Copy, Debug, Default)]
struct Held {
    len: u64,
    ckpt: Option<u64>,
}

/// The model's state: the copy (fence, floor, log) and the claims in RAM by epoch.
#[derive(Default, Debug)]
struct Reference {
    fence: u64,
    floor: u64,
    log: Vec<Vec<u8>>,
    /// The copy's latest checkpoint, as its owner told it.
    ckpt: Option<u64>,
    claims: BTreeMap<u64, Held>,
    /// How many claims at each epoch were answered (`OneOwnerPerEpoch`).
    answered: BTreeMap<u64, u32>,
}

impl Reference {
    fn missing(&self, e: u64) -> Said {
        match decide::missing_owner(e, Some((self.fence, self.floor))) {
            decide::MissingOwner::Deleted(f) => Said::Refused(OwnerCode::Deleted, f),
            decide::MissingOwner::Fenced(f) => Said::Refused(OwnerCode::Fenced, f),
            decide::MissingOwner::Reclaim => Said::Refused(OwnerCode::Reclaim, 0),
        }
    }

    /// `Promise(e)`: refused below the floor or at or below the fence, else the fence raised.
    fn promise(&mut self, e: u64) -> Option<Said> {
        if e < self.floor {
            return Some(Said::Refused(OwnerCode::Deleted, self.floor));
        }
        if e <= self.fence {
            return Some(Said::Refused(OwnerCode::Fenced, self.fence));
        }
        self.fence = e;
        None
    }

    fn claim(&mut self, e: u64) -> Said {
        if let Some(r) = self.promise(e) {
            return r;
        }
        let len = self.log.len() as u64;
        let ckpt = self.ckpt;
        self.claims.insert(e, Held { len, ckpt });
        *self.answered.entry(e).or_default() += 1;
        Said::Claimed(len)
    }

    fn append(&mut self, e: u64, skip: u64, payload: Vec<u8>, ckpt: bool) -> Said {
        let Some(&Held { len, .. }) = self.claims.get(&e) else {
            return self.missing(e);
        };
        if skip != 0 {
            return Said::Refused(OwnerCode::SeqMismatch, len);
        }
        if e < self.floor {
            self.claims.remove(&e);
            return Said::Refused(OwnerCode::Deleted, self.floor);
        }
        if e < self.fence {
            self.claims.remove(&e);
            return Said::Refused(OwnerCode::Fenced, self.fence);
        }
        assert_eq!(
            len,
            self.log.len() as u64,
            "the owner at the fence is the log's"
        );
        self.log.push(payload);
        let held = self.claims.get_mut(&e).expect("held");
        held.len = len + 1;
        if ckpt {
            (held.ckpt, self.ckpt) = (Some(len), Some(len));
        }
        Said::Stored(len)
    }

    fn read(&self, e: u64) -> Said {
        match self.claims.get(&e) {
            None => self.missing(e),
            // (a claim a delete ended reads nothing of the stream named again)
            Some(_) if e < self.floor => Said::Refused(OwnerCode::Deleted, self.floor),
            Some(h) => Said::Events(self.log[..h.len as usize].to_vec()),
        }
    }

    fn malformed(&self, e: u64) -> Said {
        match self.claims.get(&e) {
            None => self.missing(e),
            Some(_) => Said::Refused(OwnerCode::Malformed, 0),
        }
    }

    fn control(&self, e: u64) -> Said {
        let h = match self.claims.get(&e) {
            None => return self.missing(e),
            Some(_) if e < self.floor => return Said::Refused(OwnerCode::Deleted, self.floor),
            Some(h) => *h,
        };
        let ckpt = h
            .ckpt
            .map(|k| match ControlEvent::parse(&self.log[k as usize]) {
                Some(ControlEvent::Checkpoint { state }) => (k, state.to_string()),
                e => panic!("no checkpoint at {k}: {e:?}"),
            });
        let last = h.len.checked_sub(1);
        let handoff = last.and_then(|l| match ControlEvent::parse(&self.log[l as usize]) {
            Some(ControlEvent::Handoff { from, to, note }) => Some((l, from, to, note)),
            _ => None,
        });
        Said::Control(ckpt, handoff)
    }

    fn current(&self, e: u64) -> Said {
        match self.claims.get(&e) {
            None => self.missing(e),
            Some(_) => Said::Current(self.fence <= e && self.floor <= e),
        }
    }
}

fn said(body: &Bytes) -> Said {
    let (head, tail) = leader0_wire::proto::decode_owner(body).unwrap();
    match head {
        OwnerResp::Claimed { len, .. } => Said::Claimed(len),
        OwnerResp::Stored { seq } => Said::Stored(seq),
        OwnerResp::Refused { code, at, .. } => Said::Refused(code, at),
        OwnerResp::Current { owns } => Said::Current(owns),
        OwnerResp::Control { ckpt, handoff } => {
            Said::Control(ckpt.map(|(k, v)| (k, v.to_string())), handoff)
        }
        OwnerResp::Events => Said::Events(match tail.is_empty() {
            true => vec![],
            false => (Batch::parse(tail).unwrap().events())
                .map(|e| e.payload.to_vec())
                .collect(),
        }),
        r => panic!("unexpected {r:?}"),
    }
}

fn config(d: &std::path::Path) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", d.join("n"), "tok".into());
    c.target_copies = 1;
    c.segment_size = 1 << 20;
    c
}

async fn restart(node: Arc<LocalNode>, c: &NodeConfig) -> Arc<LocalNode> {
    node.shutdown().await;
    drop(node);
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    LocalNode::start(c.clone()).await.unwrap()
}

/// `req` through the node's door, as a client sends it (`Kind::Owner`).
async fn ask(node: &Arc<LocalNode>, req: OwnerReq, tail: Bytes) -> Said {
    let f = Frame::new(Kind::Owner, 1, encode_owner(&req, &tail));
    let f = node.handle(f, crate::node::Ident::Client).await.unwrap();
    assert_eq!(f.kind, Kind::Owner);
    said(&f.body)
}

fn batch(e: u64, seq: u64, p: &[u8]) -> Bytes {
    batch_of(STREAM, e, seq, p)
}

fn batch_of(stream: &str, e: u64, seq: u64, p: &[u8]) -> Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: OWNER.into(),
        epoch: e,
    };
    Batch::encode(&log, seq, &[(1, p)]).unwrap()
}

/// Claim `e`'s append of `p` at its length plus `skip`, as the node and the reference answer it.
async fn append(
    node: &Arc<LocalNode>,
    r: &mut Reference,
    (e, skip): (u64, u64),
    p: Vec<u8>,
    (ckpt, told): (bool, bool),
) -> (Said, Said) {
    let len = r.claims.get(&e).map_or(0, |h| h.len);
    let append = OwnerReq::Append {
        stream: STREAM.into(),
        epoch: e,
        expect: Some(len + skip),
        ckpt,
        told,
    };
    let b = batch(e, len + skip, &p);
    (ask(node, append, b).await, r.append(e, skip, p, ckpt))
}

async fn walk(steps: Vec<Step>) {
    let d = tempfile::tempdir().unwrap();
    let c = config(d.path());
    let mut node = LocalNode::start(c.clone()).await.unwrap();
    let mut r = Reference::default();
    for (i, s) in steps.into_iter().enumerate() {
        let (got, want) = match s {
            Step::Claim(e) => {
                let claim = OwnerReq::Claim {
                    stream: STREAM.into(),
                    epoch: e,
                };
                (ask(&node, claim, Bytes::new()).await, r.claim(e))
            }
            Step::PromiseCrash(e) => {
                let got = Local::promise(&node, STREAM, e).await;
                let want = r.promise(e);
                node = restart(node, &c).await;
                r.claims.clear();
                let got = got.err().map(|e| super::answer_of::<NoAddonFor>(&e));
                let got = got.map(|h| match h {
                    OwnerResp::Refused { code, at, .. } => Said::Refused(code, at),
                    h => panic!("unexpected {h:?}"),
                });
                (
                    got.unwrap_or(Said::Current(true)),
                    want.unwrap_or(Said::Current(true)),
                )
            }
            Step::Append(e, skip) => {
                let p = format!("{i}").into_bytes();
                append(&node, &mut r, (e, skip), p, (false, false)).await
            }
            Step::Checkpoint(e) => {
                let state = serde_json::json!({ "step": i });
                let p = ControlEvent::Checkpoint { state }.encode();
                append(&node, &mut r, (e, 0), p, (true, true)).await
            }
            Step::Handoff(e) => {
                let (to, note) = ("next".to_string(), format!("{i}"));
                let p = ControlEvent::Handoff { from: e, to, note }.encode();
                append(&node, &mut r, (e, 0), p, (false, true)).await
            }
            Step::Control(e) => {
                let control = OwnerReq::Control {
                    stream: STREAM.into(),
                    epoch: e,
                };
                (ask(&node, control, Bytes::new()).await, r.control(e))
            }
            Step::Malformed(e) => {
                let len = r.claims.get(&e).map_or(0, |h| h.len);
                let append = OwnerReq::Append {
                    stream: STREAM.into(),
                    epoch: e,
                    expect: Some(len),
                    ckpt: false,
                    told: false,
                };
                let b = batch(e + 1, len, b"other");
                (ask(&node, append, b).await, r.malformed(e))
            }
            Step::Crash => {
                node = restart(node, &c).await;
                r.claims.clear();
                continue;
            }
            Step::Delete => {
                let floor = node.delete_stream(STREAM).await.unwrap();
                if floor != 0 {
                    // (the model's `Delete`: above every fence)
                    assert!(
                        floor > r.fence,
                        "a floor {floor} at or below the fence {}",
                        r.fence
                    );
                    (r.floor, r.log, r.ckpt) = (floor, vec![], None);
                }
                continue;
            }
            Step::Read(e) => {
                let read = OwnerReq::Read {
                    stream: STREAM.into(),
                    epoch: e,
                    from: 0,
                    max_bytes: u32::MAX,
                };
                (ask(&node, read, Bytes::new()).await, r.read(e))
            }
            Step::Current(e) => {
                let current = OwnerReq::Current {
                    stream: STREAM.into(),
                    epoch: e,
                    told: false,
                };
                (ask(&node, current, Bytes::new()).await, r.current(e))
            }
        };
        assert_eq!(got, want, "step {i}: {r:?}");
        assert!(r.answered.values().all(|&n| n <= 1), "OneOwnerPerEpoch");
    }
    node.shutdown().await;
}

type NoAddonFor = crate::addon::NoAddon;

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

    /// Why: the one-node owner is the model's (`OwnedLocal`): a claim's fence is durable
    /// before its answer (a restart between them keeps it: the same epoch is refused), a
    /// claim at or below the fence or below a delete's floor is refused, an append is stored
    /// at the claim's length alone, and a claim a restart or a newer claim took is answered
    /// `reclaim` or `fenced`, never served.
    #[test]
    fn a_one_node_owner_answers_as_its_reference(steps in prop::collection::vec(step(), 1..14)) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(walk(steps));
    }
}

/// Why: the model's `MC_owned_local_answer_first` path, on the node: a promise whose node
/// restarts before the answer keeps its fence, so a claim sent again at its epoch is refused,
/// and no two claims at one epoch are answered.
#[tokio::test]
async fn a_promise_cut_by_a_restart_keeps_its_fence() {
    walk(vec![
        Step::Claim(1),
        Step::Append(1, 0),
        Step::PromiseCrash(2),
        Step::Claim(2),
        Step::Append(1, 0),
        Step::Claim(3),
        Step::Read(3),
    ])
    .await;
}

/// Why (the walk proptest shrank to): a claim a delete ended was read from the log the delete
/// took, and failed as an outcome unknown; it is refused `deleted`, as its next append is.
#[tokio::test]
async fn a_claim_a_delete_ended_is_refused_a_read() {
    walk(vec![
        Step::Claim(6),
        Step::Append(6, 0),
        Step::Delete,
        Step::Read(6),
        Step::Current(6),
    ])
    .await;
}

/// Why: the model's `MC_owned_local_gaps` and `MC_owned_local_no_floor` paths: an append one
/// past the claim's length is refused `seq_mismatch`, and a batch of another epoch's log
/// `malformed`, each storing nothing; after a delete, the
/// owner from before it is refused, across a restart too, and a claim above the floor numbers
/// from 0.
#[tokio::test]
async fn an_append_past_the_length_or_below_the_floor_is_refused() {
    walk(vec![
        Step::Claim(1),
        Step::Append(1, 1),
        Step::Malformed(1),
        Step::Append(1, 0),
        Step::Delete,
        Step::Append(1, 0),
        Step::Claim(2),
        Step::Crash,
        Step::Append(1, 0),
        Step::Claim(5),
        Step::Append(5, 0),
        Step::Read(5),
        Step::Current(5),
    ])
    .await;
}

/// Why (review): an append whose expected number is not the claim's next is answered
/// `seq_mismatch` before its batch is looked at, whatever the tail holds: the client reads the
/// claim's number, rather than claim again on an outcome it was told unknown. At the right
/// number, a batch of another stream's log or of another first number is `malformed`, and
/// stores nothing.
#[tokio::test]
async fn a_wrong_expect_is_answered_before_the_batch_is_read() {
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(config(d.path())).await.unwrap();
    let claim = OwnerReq::Claim {
        stream: STREAM.into(),
        epoch: 1,
    };
    assert_eq!(ask(&node, claim, Bytes::new()).await, Said::Claimed(0));
    let append = |expect| OwnerReq::Append {
        stream: STREAM.into(),
        epoch: 1,
        expect: Some(expect),
        ckpt: false,
        told: true,
    };
    let r = ask(&node, append(1), Bytes::from_static(b"not a batch")).await;
    assert_eq!(r, Said::Refused(OwnerCode::SeqMismatch, 0));
    for bad in [batch_of("another", 1, 0, b"x"), batch(1, 1, b"x")] {
        let r = ask(&node, append(0), bad).await;
        assert_eq!(r, Said::Refused(OwnerCode::Malformed, 0));
    }
    let r = ask(&node, append(0), batch(1, 0, b"x")).await;
    assert_eq!(r, Said::Stored(0), "nothing stored before it");
    node.shutdown().await;
}

/// Why: a cluster's layer supplies its own owner (`Ext::owner`, the cluster's coordinator): its
/// answer is the node's, and the node's own owner is not asked; a cluster that supplies none
/// leaves the node's (`owner::Local`), as a node with no cluster has.
#[tokio::test]
async fn a_cluster_s_owner_answers_in_place_of_the_node_s() {
    use crate::node::fake_ext::Fake;
    let claim = || OwnerReq::Claim {
        stream: STREAM.into(),
        epoch: 4,
    };
    let theirs = encode_owner(&refusal(OwnerCode::Unknown, 9, "the cluster's"), &[]);
    for (supplied, want) in [
        (Some(theirs), Said::Refused(OwnerCode::Unknown, 9)),
        (None, Said::Claimed(0)),
    ] {
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(config(d.path())).await.unwrap();
        let fake = Fake {
            owner: supplied,
            ..Fake::default()
        };
        let _x = fake.attach(&node);
        assert_eq!(ask(&node, claim(), Bytes::new()).await, want);
        node.shutdown().await;
    }
}

/// Why (review): an append whose batch the copy stored, and whose mark a newer claim refused
/// (the claim landed between the two), was answered `fenced`: a refusal says nothing was
/// stored, and the client sent the event again, which the newer claim's log already held at
/// its number. Stored is stored: the answer is `Stored`, and the newer claim holds it.
#[tokio::test]
async fn an_append_stored_before_a_newer_claim_is_answered_stored() {
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(config(d.path())).await.unwrap();
    let mut c = Local::claim(&node, STREAM, 5).await.unwrap();
    let newer = async {
        let n = Local::claim(&node, STREAM, 6).await.unwrap();
        assert_eq!(n.len, 1, "the newer claim holds the stored batch");
    };
    let got = (c.append_with(&node, &batch(5, 0, b"x"), 1, (false, true), newer)).await;
    assert_eq!(got.unwrap(), 0);
    node.shutdown().await;
}

/// Why: what no request through the node's door reaches is still the owner's: past its bound
/// it forgets the idle claims, never one a request holds; a claim whose append's outcome is
/// unknown takes no other; a peer's request is not its own, and a fork is an addon's; and an answer of the
/// copy that is not a copy is an error, not a copy read as empty.
#[tokio::test]
async fn the_owner_s_bounds_and_the_requests_not_its_own() {
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(config(d.path())).await.unwrap();
    let local = Local {
        most: 2,
        ..Local::default()
    };
    for (k, s) in ["a", "b", "c"].into_iter().enumerate() {
        local.claimed(Local::claim(&node, s, 1).await.unwrap());
        if k == 0 {
            // (a request holds "a")
            std::mem::forget(local.get("a", 1).expect("a held"));
        }
    }
    assert!(local.get("a", 1).is_some(), "a held by a request");
    assert!(local.get("b", 1).is_none(), "b idle, forgotten");
    assert!(local.get("c", 1).is_some());

    let mut c = Local::claim(&node, STREAM, 3).await.unwrap();
    c.poisoned = true;
    let e = c.append(&node, &batch(3, 0, b"x"), 1, (false, false)).await;
    assert!(format!("{:#}", e.unwrap_err()).contains("unknown"));

    let own = Control::Owned {
        stream: STREAM.into(),
    };
    let fork = OwnerReq::Fork {
        from: "a".into(),
        at: 0,
        to: "b".into(),
        epoch: 1,
    };
    // (a fork is the addon's, which this build has none of and refuses by name)
    let Said::Refused(OwnerCode::Unknown, 0) = ask(&node, fork.clone(), Bytes::new()).await else {
        panic!("a fork in a build without one");
    };
    for req in [OwnerReq::Peer { own }, fork] {
        let r = node.owner_local.serve_(&node, req, Bytes::new()).await;
        assert!(r.is_err(), "{r:?}");
    }
    // (a checkpoint number at an event that is not one: an error, not a state read as one)
    let mut c = Local::claim(&node, "k", 1).await.unwrap();
    c.append(&node, &batch_of("k", 1, 0, b"x"), 1, (false, true))
        .await
        .unwrap();
    c.ckpt = Some(0);
    let e = c.read_checkpoint(&node).await.unwrap_err();
    assert!(format!("{e:#}").contains("no checkpoint at 0"), "{e:#}");

    let not_a_copy = || ControlResp::Repair {
        fetched: 0,
        errors: vec![],
    };
    assert!(copy_of(not_a_copy()).is_err());
    assert!(fence_floor(not_a_copy()).is_err());
    node.shutdown().await;
}

/// Why: a claim's control look names the stream's latest checkpoint and a last event that is
/// a handoff, across a newer claim and a restart (the claim is handed the copy's checkpoint),
/// and a read of a claim with nothing yet is empty; the random walks reach these only by
/// chance.
#[tokio::test]
async fn a_claim_looks_up_its_checkpoint_and_a_last_handoff() {
    walk(vec![
        Step::Claim(1),
        Step::Read(1),
        Step::Control(1),
        Step::Append(1, 0),
        Step::Checkpoint(1),
        Step::Control(1),
        Step::Append(1, 0),
        Step::Handoff(1),
        Step::Control(1),
        Step::Crash,
        Step::Claim(2),
        Step::Control(2),
        Step::Append(2, 0),
        Step::Control(2),
        Step::Read(2),
    ])
    .await;
}

/// Why (mutants): a claim whose append the copy refused is forgotten (its client claims
/// again): a read of it is then refused `fenced`, not served from a claim that lost the
/// stream; and a claim at the delete floor is the stream's new owner, which reads its log.
#[tokio::test]
async fn a_refused_claim_is_forgotten_and_one_at_the_floor_reads() {
    walk(vec![
        Step::Claim(1),
        Step::Claim(2),
        Step::Append(1, 0),
        Step::Read(1),
        Step::Control(1),
        // (the newest claim, forgotten by a restart: claim again)
        Step::Crash,
        Step::Read(2),
    ])
    .await;
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(config(d.path())).await.unwrap();
    let floor = |node: &Arc<LocalNode>| node.store.floor(STREAM);
    let c = Local::claim(&node, STREAM, 1).await.unwrap();
    drop(c);
    let claim = |e| OwnerReq::Claim {
        stream: STREAM.into(),
        epoch: e,
    };
    assert_eq!(
        ask(&node, claim(1), Bytes::new()).await,
        Said::Refused(OwnerCode::Fenced, 1)
    );
    let f = node.delete_stream(STREAM).await.unwrap();
    assert_eq!((f, floor(&node)), (2, 2), "the floor just above the fence");
    assert_eq!(ask(&node, claim(2), Bytes::new()).await, Said::Claimed(0));
    let read = OwnerReq::Read {
        stream: STREAM.into(),
        epoch: 2,
        from: 0,
        max_bytes: u32::MAX,
    };
    assert_eq!(ask(&node, read, Bytes::new()).await, Said::Events(vec![]));
    node.shutdown().await;
}

/// Why (mutants): a claim takes the copy's log as its own, all of it acknowledged
/// (`Local::adopt`): a batch an append stored and never answered (its node killed after the
/// store) is the claim's, and a reader of the node reads it once claimed, as an owner does.
#[tokio::test]
async fn a_claim_makes_what_it_took_over_readable() {
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(config(d.path())).await.unwrap();
    let plain = |node: Arc<LocalNode>| async move {
        let read = Control::Read {
            stream: STREAM.into(),
            from_time_us: 0,
            limit: 10,
        };
        match node
            .control(read, crate::node::Ident::Client)
            .await
            .unwrap()
        {
            ControlResp::Read { events, .. } => events.len(),
            r => panic!("{r:?}"),
        }
    };
    let c = Local::claim(&node, STREAM, 1).await.unwrap();
    // (stored, its mark never told: the answer lost)
    c.own(&node, Some(batch(1, 0, b"x").to_vec()))
        .await
        .unwrap();
    assert_eq!(plain(node.clone()).await, 0, "not acknowledged yet");
    let n = Local::claim(&node, STREAM, 2).await.unwrap();
    assert_eq!(n.len, 1);
    assert_eq!(plain(node.clone()).await, 1, "the claim's, acknowledged");
    node.shutdown().await;
}

/// Why (mutants): a read gives the claim's log from `from` at the numbers it holds, a batch
/// cut by `from` included, no further than the claim's length (a batch a failed append left
/// past it is not the log's), and stops at the first batch past `max_bytes` (each event
/// counted as its payload and 14 bytes, as the answer carries it).
#[tokio::test]
async fn a_read_is_the_claim_s_log_from_its_number_within_its_budget() {
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(config(d.path())).await.unwrap();
    let log = LogId {
        stream: STREAM.into(),
        writer: OWNER.into(),
        epoch: 1,
    };
    let mut c = Local::claim(&node, STREAM, 1).await.unwrap();
    let two = Batch::encode(&log, 0, &[(1, b"a"), (1, b"b")]).unwrap();
    c.append(&node, &two, 2, (false, true)).await.unwrap();
    c.append(&node, &batch(1, 2, b"c"), 3, (false, true))
        .await
        .unwrap();
    // (a batch past the claim's length, as an append whose outcome is unknown leaves one)
    c.own(&node, Some(batch(1, 3, b"d").to_vec()))
        .await
        .unwrap();
    let got = |v: Vec<(u64, Bytes)>| -> Vec<(u64, Vec<u8>)> {
        v.into_iter().map(|(s, p)| (s, p.to_vec())).collect()
    };
    let all = vec![(0, b"a".to_vec()), (1, b"b".to_vec()), (2, b"c".to_vec())];
    assert_eq!(got(c.read(&node, 0, u32::MAX).await.unwrap()), all);
    assert_eq!(got(c.read(&node, 1, u32::MAX).await.unwrap()), all[1..]);
    // (the first batch costs 2 × (1 + 14) = 30: a budget of 29 is spent by it, of 31 not)
    assert_eq!(got(c.read(&node, 0, 29).await.unwrap()), all[..2]);
    assert_eq!(got(c.read(&node, 0, 31).await.unwrap()), all);
    node.shutdown().await;
}

/// Why: a read carries what one wire batch carries, a stored batch whole and at least one
/// (`decide::overfull`): 4 events of 3 MiB
/// are read 1 or 2 at a time, whatever the reader's `max_bytes`.
#[tokio::test]
async fn a_read_is_cut_at_what_one_wire_batch_carries() {
    use leader0_wire::proto::MAX_BATCH_BYTES;
    let d = tempfile::tempdir().unwrap();
    let mut c = config(d.path());
    // (segments that hold a batch of 3 MiB)
    c.segment_size = 64 << 20;
    let node = LocalNode::start(c).await.unwrap();
    let claim = OwnerReq::Claim {
        stream: STREAM.into(),
        epoch: 1,
    };
    assert_eq!(ask(&node, claim, Bytes::new()).await, Said::Claimed(0));
    let payload = vec![7u8; 3 << 20];
    for seq in 0..4u64 {
        let append = OwnerReq::Append {
            stream: STREAM.into(),
            epoch: 1,
            expect: Some(seq),
            ckpt: false,
            told: true,
        };
        let r = ask(&node, append, batch(1, seq, &payload)).await;
        assert_eq!(r, Said::Stored(seq));
    }
    for max_bytes in [MAX_BATCH_BYTES as u32, u32::MAX] {
        let mut from = 0u64;
        while from < 4 {
            let read = OwnerReq::Read {
                stream: STREAM.into(),
                epoch: 1,
                from,
                max_bytes,
            };
            let Said::Events(got) = ask(&node, read, Bytes::new()).await else {
                panic!("not events at {from}");
            };
            let n = got.len() as u64;
            assert!((1..=2).contains(&n), "{n} events of 3 MiB in one batch");
            from += n;
        }
    }
    node.shutdown().await;
}

/// Why (review): an owner's `told` look (`OwnerReq::Current { told: true }`, `Owner::told`)
/// answered at once while an append's mark was still on its way in the background: a reader
/// of the node that asked next read nothing of the batch (F1-1). It tells the copy first.
#[tokio::test]
async fn a_told_look_answers_once_the_copy_knows_what_is_acknowledged() {
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(config(d.path())).await.unwrap();
    let mut c = Local::claim(&node, STREAM, 1).await.unwrap();
    // (an append stored and answered, its mark not told yet: the background's)
    c.own(&node, Some(batch(1, 0, b"x").to_vec()))
        .await
        .unwrap();
    c.len = 1;
    node.owner_local.claimed(c);
    let current = OwnerReq::Current {
        stream: STREAM.into(),
        epoch: 1,
        told: true,
    };
    assert_eq!(ask(&node, current, Bytes::new()).await, Said::Current(true));
    let read = Control::Read {
        stream: STREAM.into(),
        from_time_us: 0,
        limit: 10,
    };
    match node
        .control(read, crate::node::Ident::Client)
        .await
        .unwrap()
    {
        ControlResp::Read { events, .. } => assert_eq!(events.len(), 1, "read once told"),
        r => panic!("{r:?}"),
    }
    node.shutdown().await;
}

/// Why (mutants): a read counts each batch's events as its length (`end - first`), not by
/// where it starts: past a first batch of `MAX_EVENTS_PER_BATCH` events, a read from there
/// takes the two small batches after it in one answer.
#[tokio::test]
async fn a_read_counts_a_batch_s_events_by_its_length() {
    use leader0_wire::proto::MAX_EVENTS_PER_BATCH;
    let d = tempfile::tempdir().unwrap();
    let mut cfg = config(d.path());
    cfg.segment_size = 64 << 20;
    let node = LocalNode::start(cfg).await.unwrap();
    let log = LogId {
        stream: STREAM.into(),
        writer: OWNER.into(),
        epoch: 1,
    };
    let mut c = Local::claim(&node, STREAM, 1).await.unwrap();
    let full = u64::from(MAX_EVENTS_PER_BATCH);
    let events: Vec<(u64, &[u8])> = (0..full).map(|_| (1, &b"x"[..])).collect();
    let first = Batch::encode(&log, 0, &events).unwrap();
    c.append(&node, &first, full, (false, true)).await.unwrap();
    for at in [full, full + 1] {
        c.append(&node, &batch(1, at, b"y"), at + 1, (false, true))
            .await
            .unwrap();
    }
    let got = c.read(&node, full, u32::MAX).await.unwrap();
    let seqs: Vec<u64> = got.iter().map(|e| e.0).collect();
    assert_eq!(seqs, [full, full + 1]);
    node.shutdown().await;
}

/// Why (review): the cut counted the stored batches' own bytes, but the answer is one new
/// format-3 batch of all their events, and an event costs 2 bytes more there than in format 1:
/// 9 stored batches of 65,536 one-byte events (7.5 MiB) were one answer of 8.4 MiB, past
/// `MAX_BATCH_BYTES`, and the read failed on every try.
#[tokio::test]
async fn a_read_is_cut_at_the_size_it_is_answered_in() {
    let d = tempfile::tempdir().unwrap();
    let node = LocalNode::start(config(d.path())).await.unwrap();
    let mut c = Local::claim(&node, STREAM, 1).await.unwrap();
    let log = LogId {
        stream: STREAM.into(),
        writer: OWNER.into(),
        epoch: 1,
    };
    let per = 65_536u64;
    let events: Vec<(u64, &[u8])> = (0..per).map(|_| (0, &b"x"[..])).collect();
    for k in 0..9 {
        let b = Batch::encode_v1(&log, k * per, &events).unwrap();
        c.append(&node, &b, (k + 1) * per, (false, true))
            .await
            .unwrap();
    }
    node.owner_local.claimed(c);
    let mut from = 0;
    while from < 9 * per {
        let read = OwnerReq::Read {
            stream: STREAM.into(),
            epoch: 1,
            from,
            max_bytes: u32::MAX,
        };
        let Said::Events(got) = ask(&node, read, Bytes::new()).await else {
            panic!("not events at {from}");
        };
        assert!(!got.is_empty());
        from += got.len() as u64;
    }
    node.shutdown().await;
}
