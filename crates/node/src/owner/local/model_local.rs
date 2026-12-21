//! `owner::Local` on a real node against a reference that takes the same steps
//! (crates/models/src/owned_local.rs, `OwnedLocal`): claims (some cut by a restart between the
//! promise and the answer), appends at the number their client expects or one past it,
//! restarts, deletes, reads and looks. After every step the node's answer is the reference's,
//! and the model's invariants hold of what the clients were told.

use super::*;
use crate::node::NodeConfig;
use leader0_wire::proto::Frame;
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
}

/// The model's state: the copy (fence, floor, log) and the claims in RAM by epoch.
#[derive(Default, Debug)]
struct Reference {
    fence: u64,
    floor: u64,
    log: Vec<Vec<u8>>,
    claims: BTreeMap<u64, u64>,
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
        self.claims.insert(e, len);
        *self.answered.entry(e).or_default() += 1;
        Said::Claimed(len)
    }

    fn append(&mut self, e: u64, skip: u64, payload: Vec<u8>) -> Said {
        let Some(&len) = self.claims.get(&e) else {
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
        self.claims.insert(e, len + 1);
        Said::Stored(len)
    }

    fn read(&self, e: u64) -> Said {
        match self.claims.get(&e) {
            None => self.missing(e),
            // (a claim a delete ended reads nothing of the stream named again)
            Some(_) if e < self.floor => Said::Refused(OwnerCode::Deleted, self.floor),
            Some(&len) => Said::Events(self.log[..len as usize].to_vec()),
        }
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
    let log = LogId {
        stream: STREAM.into(),
        writer: OWNER.into(),
        epoch: e,
    };
    Batch::encode(&log, seq, &[(1, p)]).unwrap()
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
                let len = r.claims.get(&e).copied().unwrap_or(0);
                let p = format!("{i}").into_bytes();
                let append = OwnerReq::Append {
                    stream: STREAM.into(),
                    epoch: e,
                    expect: Some(len + skip),
                    ckpt: false,
                    told: false,
                };
                let b = batch(e, len + skip, &p);
                (ask(&node, append, b).await, r.append(e, skip, p))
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
                    (r.floor, r.log) = (floor, vec![]);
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
/// past the claim's length is refused `seq_mismatch` and stores nothing; after a delete, the
/// owner from before it is refused, across a restart too, and a claim above the floor numbers
/// from 0.
#[tokio::test]
async fn an_append_past_the_length_or_below_the_floor_is_refused() {
    walk(vec![
        Step::Claim(1),
        Step::Append(1, 1),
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
