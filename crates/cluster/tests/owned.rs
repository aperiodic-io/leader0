//! Owned streams at the node's door: an owner's requests (`Control::Promise`, `Own`, `Owned`)
//! to three nodes over TCP, against `owned::Copy` (which `owned::model_owned` holds to the
//! model, `crates/models/src/owned.rs`) and the batches each node should hold.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use bytes::Bytes;
use leader0_cluster::client::MeshClient;
use leader0_cluster::node::{Node, NodeConfig, PeerConfig};
use leader0_cluster::owned::Copy;
use leader0_cluster::proto::*;
use proptest::prelude::*;
use std::collections::BTreeSet;

/// The longest a step here waits for what it means: a node's answer to a peer, the client's
/// answer, a delete asked again until it is taken. The nodes store through fsyncs, and on a
/// loaded runner a delete took the 5 s the client had ("delete: Err(rpc timeout after
/// 5.000007s)", `owners_keep_the_models_invariants`). A node that is down refuses its
/// connection at once, so no step waits on it.
const PATIENCE: Duration = Duration::from_secs(120);
use std::sync::{Arc, OnceLock};
use std::time::Duration;

struct Cluster {
    cfgs: Vec<NodeConfig>,
    nodes: Vec<Arc<Node>>,
    mc: Arc<MeshClient>,
    /// each node's port, held (`test_util::reserve`) for as long as the cluster lives: a node
    /// stopped (`Step::Kill`) and started again binds it again, and no other test takes it
    _held: Vec<tokio::net::TcpSocket>,
    _dir: tempfile::TempDir,
}

async fn cluster() -> Cluster {
    cluster_of(3, 3).await
}

/// The configs of `nodes` nodes, of a domain each, that put a stream on `copies` of them, with
/// their addresses and what holds their ports and their directory.
fn configs(
    nodes: u32,
    copies: u8,
) -> (
    Vec<NodeConfig>,
    Vec<String>,
    Vec<tokio::net::TcpSocket>,
    tempfile::TempDir,
) {
    const DOMAINS: [&str; 5] = ["a", "b", "c", "d", "e"];
    let dir = tempfile::tempdir().unwrap();
    let (held, at): (Vec<_>, Vec<_>) = (0..nodes)
        .map(|_| leader0_node::test_util::reserve())
        .unzip();
    let addrs: Vec<String> = at.iter().map(|a| format!("tcp://{a}")).collect();
    let cfgs: Vec<NodeConfig> = (0..nodes)
        .map(|i| {
            let mut c = leader0_node::test_util::single(
                i,
                DOMAINS[i as usize],
                dir.path().join(format!("n{i}")),
                "t".into(),
            );
            c.listen_tcp = Some(at[i as usize]);
            c.target_copies = copies;
            c.peers = (0..nodes)
                .filter(|&j| j != i)
                .map(|j| PeerConfig {
                    id: j,
                    domain: DOMAINS[j as usize].into(),
                    addr: addrs[j as usize].clone(),
                    group: None,
                })
                .collect();
            c.rpc_timeout_ms = PATIENCE.as_millis() as u64;
            c.repair_interval_ms = 1_000_000;
            c.segment_size = 1 << 20;
            c
        })
        .collect();
    (cfgs, addrs, held, dir)
}

/// `nodes` nodes, of a domain each, that put a stream on `copies` of them.
async fn cluster_of(nodes: u32, copies: u8) -> Cluster {
    let (cfgs, addrs, held, dir) = configs(nodes, copies);
    let mut nodes = vec![];
    for c in &cfgs {
        let n = Node::open(c.clone()).await.unwrap();
        n.spawn_listeners().await.unwrap();
        nodes.push(n);
    }
    let mut mc = Arc::into_inner(
        MeshClient::new(
            addrs.iter().map(|a| a.parse().unwrap()).collect(),
            "t".into(),
        )
        .unwrap(),
    )
    .unwrap();
    mc.rpc_timeout = PATIENCE;
    Cluster {
        cfgs,
        nodes,
        mc: Arc::new(mc),
        _held: held,
        _dir: dir,
    }
}

/// The batch of owner `epoch`'s log at `seq`: the same bytes whoever sends it.
fn batch(stream: &str, epoch: u64, seq: u64) -> Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: OWNER.into(),
        epoch,
    };
    Batch::encode(&log, seq, &[(seq, format!("{epoch}/{seq}").as_bytes())]).unwrap()
}

/// Node `n`'s answer to an owner's request `c`, asked as a peer (a coordinator) asks it: a
/// client's is refused since the owner runs on a node (`OWNER_MOVED`).
async fn ask(cl: &Cluster, n: usize, c: Control) -> (u64, Vec<(u64, u64)>, u64, Option<Refused>) {
    try_ask(cl, n, c).await.unwrap()
}

/// `ask`, or the error the node answered.
async fn try_ask(
    cl: &Cluster,
    n: usize,
    c: Control,
) -> Result<(u64, Vec<(u64, u64)>, u64, Option<Refused>), String> {
    let addr: leader0_cluster::transport::Addr =
        format!("tcp://{}", cl.cfgs[n].listen_tcp.unwrap())
            .parse()
            .unwrap();
    let conn = leader0_cluster::transport::connect(&addr, PATIENCE)
        .await
        .unwrap();
    let hello = Hello {
        token: "t".into(),
        node_id: Some(((n + 1) % 3) as u32),
        incarnation: Some(1),
        protocol: Some(PEER_PROTOCOL),
    };
    let hello = Bytes::from(serde_json::to_vec(&hello).unwrap());
    conn.call(Kind::Hello, hello, PATIENCE).await.unwrap();
    let body = Bytes::from(serde_json::to_vec(&c).unwrap());
    let f = conn.call(Kind::Control, body, PATIENCE).await;
    match serde_json::from_slice(&f.map_err(|e| format!("{e:#}"))?.body).unwrap() {
        ControlResp::Copy {
            fence,
            log,
            held,
            refused,
            ..
        } => Ok((fence, log, held, refused)),
        r => Err(format!("{c:?}: {r:?}")),
    }
}

/// A client's owner requests, since the owner runs on a node.
mod props_owner_moved {
    use super::*;

    /// Why: an owner's requests to the nodes are a node's (the cluster's `owner`): a client's
    /// `Promise` or `Own` (an SDK of a version before it, which ran the owner itself) is refused,
    /// loudly, as forbidden, and fences nothing; a peer's is taken.
    #[test]
    fn a_client_s_promise_is_refused_as_an_sdk_to_upgrade() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let c = cluster().await;
            let promise = |epoch| Control::Promise {
                stream: "old/s".into(),
                epoch,
            };
            let e = c.mc.control(0, &promise(5)).await.unwrap_err();
            let said = format!("{e:#}");
            assert!(
                said.contains("forbidden") && said.contains("upgrade the SDK"),
                "{said}"
            );
            assert_eq!(
                ask(&c, 0, promise(1)).await.3,
                None,
                "a client's promise fenced"
            );
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }
}

/// A node as the reference has it: its copy, its floor, the batches it holds.
#[derive(Clone, Default)]
struct Ref {
    copy: Copy,
    floor: u64,
    batches: BTreeSet<(u64, u64)>,
}

impl Ref {
    fn held(&self, c: &Copy) -> u64 {
        c.held(0, |e, s| self.batches.contains(&(e, s)).then_some(s + 1))
    }
}

type Runs = Vec<(u64, u64)>;

/// An owner: the best copy it was handed (rank, held, runs), and what it appended past it.
#[derive(Clone, Default)]
struct Owner {
    best: Option<(u64, u64, Runs)>,
    len: u64,
}

impl Owner {
    /// Its runs (`Control::Own`): the best copy's, cut where it held, then its own epoch's.
    fn runs(&self, e: u64) -> Vec<(u64, u64)> {
        let (_, held, log) = self.best.clone().unwrap_or_default();
        let mut r: Vec<_> = log.into_iter().filter(|x| x.1 < held).collect();
        if r.last().is_none_or(|x| x.0 != e) {
            r.push((e, held));
        }
        r
    }
}

#[derive(Clone, Debug)]
enum Step {
    Promise(u64, usize),
    /// Owner, node, which sequence number of its log (past its end: the next), and whether
    /// its batch is of another owner log than the runs name there.
    Own(u64, usize, u64, bool),
    Delete,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        2 => (1u64..6, 0usize..3).prop_map(|(o, n)| Step::Promise(o, n)),
        3 => (1u64..6, 0usize..3, 0u64..5, prop::bool::weighted(0.15)).prop_map(|(o, n, k, bad)| Step::Own(o, n, k, bad)),
        1 => Just(Step::Delete),
    ]
}

static C: OnceLock<(tokio::runtime::Runtime, Cluster)> = OnceLock::new();
static CASE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn shared() -> &'static (tokio::runtime::Runtime, Cluster) {
    C.get_or_init(|| {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let c = rt.block_on(cluster());
        // (each knows its peers' fences: one that asks for them amid the steps takes a promise
        // of a peer's that no step made)
        for n in &c.nodes {
            rt.block_on(n.repair_pass());
            assert!(!n.local.store.db().unfenced().unwrap());
        }
        (rt, c)
    })
}

async fn walk(c: &Cluster, steps: Vec<Step>) -> Result<(), TestCaseError> {
    let stream = format!(
        "o/{}",
        CASE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let mut refs = vec![Ref::default(); 3];
    let mut owners = vec![Owner::default(); 6];
    for st in steps {
        match st {
            Step::Promise(o, n) => {
                let got = ask(
                    c,
                    n,
                    Control::Promise {
                        stream: stream.clone(),
                        epoch: o,
                    },
                )
                .await;
                let r = &mut refs[n];
                let want = match r.copy.promise(o, r.floor) {
                    Ok(handed) => {
                        let h = r.held(&handed);
                        // (the runs it holds to, and their last's epoch: rule `rank_held`)
                        let runs = handed.runs_held(h);
                        let rank = runs.last().map_or(0, |r| r.0);
                        let w = &mut owners[o as usize];
                        if w.best.as_ref().is_none_or(|b| (rank, h) > (b.0, b.1)) {
                            w.best = Some((rank, h, runs.clone()));
                            w.len = h;
                        }
                        (handed.fence, runs, h, None)
                    }
                    Err(why) => {
                        // (refused, the copy as it is, its runs held to: an owner's request
                        // alone is answered them whole)
                        let h = r.held(&r.copy);
                        (r.copy.fence, r.copy.runs_held(h), h, Some(why))
                    }
                };
                prop_assert_eq!(got, want, "{:?}", st);
            }
            Step::Own(o, n, k, bad) => {
                let w = &owners[o as usize];
                if w.best.is_none() {
                    continue;
                }
                let runs = w.runs(o);
                let seq = k.min(w.len);
                let e = (runs.iter().rev().find(|x| x.1 <= seq)).unwrap().0;
                let b = batch(&stream, e + 10 * bad as u64, seq);
                let own = Control::Own {
                    stream: stream.clone(),
                    epoch: o,
                    log: runs.clone(),
                    batch: Some(b.to_vec()),
                    gone: 0,
                    acked: 0,
                    ckpt: None,
                    handed: false,
                };
                let got = ask(c, n, own).await;
                let r = &mut refs[n];
                let want = match r.copy.accept(o, &runs, r.floor) {
                    // (the log is taken, the batch refused)
                    Ok(_) if bad => (
                        r.copy.fence,
                        r.copy.log.clone(),
                        r.held(&r.copy),
                        Some(Refused::Malformed),
                    ),
                    Ok(_) => {
                        r.batches.insert((e, seq));
                        if seq == w.len {
                            owners[o as usize].len += 1;
                        }
                        (r.copy.fence, r.copy.log.clone(), r.held(&r.copy), None)
                    }
                    Err(why) => (r.copy.fence, r.copy.log.clone(), r.held(&r.copy), Some(why)),
                };
                prop_assert_eq!(got, want, "{:?}", st);
            }
            Step::Delete => {
                let floor = match c
                    .mc
                    .control(
                        0,
                        &Control::Delete {
                            stream: stream.clone(),
                        },
                    )
                    .await
                    .unwrap()
                {
                    ControlResp::Deleted { epoch } => epoch,
                    r => panic!("{r:?}"),
                };
                // the floor is just above every owner a node promised (an owner taking over
                // is deleted too) and every owner log a node holds, and no lower than the
                // floor before; with nothing promised or held, nothing is deleted
                let top = (refs.iter())
                    .flat_map(|r| r.batches.iter().map(|b| b.0).chain([r.copy.fence]))
                    .max()
                    .unwrap_or(0);
                let before = refs[0].floor;
                let want = if top > 0 {
                    (top + 1).max(before)
                } else {
                    before
                };
                prop_assert_eq!(floor, want, "the delete's floor");
                for r in refs.iter_mut().filter(|_| floor > 0) {
                    r.floor = r.floor.max(floor);
                    r.batches.retain(|b| b.0 >= floor);
                }
            }
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, failure_persistence: None, ..ProptestConfig::default() })]
    /// Why: an owner counts on each node's answer: a promise that fences, a log taken in
    /// place of a loser's, a batch kept only where its log names it, a refusal of a zombie
    /// or of a deleted stream, and how far the node holds the log. Over the wire, any steps
    /// of five owners and deletes, three nodes answer what `owned::Copy` does with the
    /// batches each was sent, and a delete's floor is above every owner a node promised.
    #[test]
    fn model_owned_requests_answer_as_the_copies_do(steps in prop::collection::vec(step(), 1..30)) {
        let (rt, c) = shared();
        rt.block_on(walk(c, steps))?;
    }
}

/// Why: CI's case (run 47213234228): a promise a deleted node refuses answers the runs the
/// copy holds to, as every answer but an owner's request does (rule `rank_held`); the
/// walk's reference expected them whole.
#[test]
fn a_refused_promise_hands_the_runs_the_copy_holds_to() {
    use Step::*;
    let (rt, c) = shared();
    let steps = vec![
        Promise(4, 0),
        Own(4, 2, 0, false),
        Promise(5, 2),
        Own(5, 2, 0, false),
        Delete,
        Promise(1, 2),
    ];
    rt.block_on(walk(c, steps)).unwrap();
}

/// Why: a batch of an owner log appended as any other would pass the owner's fence: a
/// zombie's would be stored. Only `Control::Own` writes an owner log.
#[test]
fn an_owner_log_takes_no_plain_append() {
    let (rt, c) = shared();
    rt.block_on(async {
        let b = batch("o/plain", 1, 0);
        let ack = c.mc.append(0, &b, 2).await;
        assert!(
            ack.is_err()
                || ack
                    .as_ref()
                    .is_ok_and(|a| a.ack.status == AckStatus::Rejected),
            "{ack:?}"
        );
    });
}

/// Why: a node a walk stops (`Step::Kill`) and starts again keeps its port meanwhile. Let go,
/// another test's bind took it and the node's restart failed ("bind 127.0.0.1:40809",
/// `owners_keep_the_models_invariants`, CI run 47541892404).
#[test]
fn a_stopped_node_s_port_is_held_until_it_starts_again() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let c = cluster().await;
        let at = c.cfgs[0].listen_tcp.unwrap();
        c.nodes[0].shutdown().await;
        // (its listener is gone once a connection is refused: `shutdown` aborts it)
        while tokio::net::TcpStream::connect(at).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let other = tokio::net::TcpSocket::new_v4().unwrap();
        assert!(other.bind(at).is_err(), "{at} is free to another test");
    });
}

/// Why: a fence forgotten in a restart lets a zombie write again.
#[test]
fn a_restarted_node_keeps_its_fence() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut c = cluster().await;
        let promise = |epoch| Control::Promise {
            stream: "o/r".into(),
            epoch,
        };
        assert_eq!(ask(&c, 1, promise(4)).await.3, None);
        c.nodes[1].shutdown().await;
        c.nodes[1] = Node::open(c.cfgs[1].clone()).await.unwrap();
        c.nodes[1].spawn_listeners().await.unwrap();
        assert_eq!(ask(&c, 1, promise(3)).await.3, Some(Refused::Fenced(4)));
        let own = Control::Own {
            stream: "o/r".into(),
            epoch: 3,
            log: vec![(3, 0)],
            batch: Some(batch("o/r", 3, 0).to_vec()),
            gone: 0,
            acked: 0,
            ckpt: None,
            handed: false,
        };
        assert_eq!(
            ask(&c, 1, own).await,
            (4, vec![], 0, Some(Refused::Fenced(4)))
        );
    });
}

/// Why (the models' `MC_owned_retention_delete`, with `reach` as the code's): a node that
/// takes a newer owner's log before it holds the log's inherited prefix (a catch-up whose
/// source went away after its first request, `Owner::sync`) ranks by the newer owner's epoch
/// holding less, and a takeover that ranks copies by (epoch, held), as `best` does, takes it
/// over an older copy holding an acknowledged entry: that entry's number is given out again.
#[test]
fn a_copy_that_took_a_newer_log_without_its_prefix_never_outranks_an_acknowledged_entry() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let c = cluster().await;
        let s = "o/p";
        let (a, b, cc) = (0, 1, 2);
        let promise = |epoch| Control::Promise {
            stream: s.into(),
            epoch,
        };
        let own = |epoch, log: Vec<(u64, u64)>, b: Option<(u64, u64)>| Control::Own {
            stream: s.into(),
            epoch,
            log,
            batch: b.map(|(e, k)| batch(s, e, k).to_vec()),
            gone: 0,
            acked: 0,
            ckpt: None,
            handed: false,
        };
        // owner 1, promised by A and B: seq 0 at A and B (acknowledged), seq 1 at B
        for n in [a, b] {
            assert_eq!(ask(&c, n, promise(1)).await.3, None);
        }
        assert_eq!(ask(&c, a, own(1, vec![(1, 0)], Some((1, 0)))).await.2, 1);
        assert_eq!(ask(&c, b, own(1, vec![(1, 0)], Some((1, 0)))).await.2, 1);
        assert_eq!(ask(&c, b, own(1, vec![(1, 0)], Some((1, 1)))).await.2, 2);
        // owner 2, promised by A and B: B's copy is the best, 2 long (seq 1 inherited)
        for n in [a, b] {
            assert_eq!(ask(&c, n, promise(2)).await.3, None);
        }
        // owner 3 is promised by B, handed (owner 1's log, 2)
        let (_, log_b, held_b, r) = ask(&c, b, promise(3)).await;
        assert_eq!((log_b.clone(), held_b, r), (vec![(1, 0)], 2, None));
        // owner 2 brings A up: its log first (`Owner::sync`), and then its source is gone
        let (_, log_a, held_a, r) = ask(&c, a, own(2, vec![(1, 0), (2, 2)], None)).await;
        assert_eq!(r, None);
        assert_eq!((log_a, held_a), (vec![(1, 0), (2, 2)], 1));
        // owner 1, never fenced at C, writes seq 0 and 1 there: seq 1 acknowledged (B, C)
        assert_eq!(ask(&c, cc, own(1, vec![(1, 0)], Some((1, 0)))).await.2, 1);
        assert_eq!(ask(&c, cc, own(1, vec![(1, 0)], Some((1, 1)))).await.2, 2);
        // owner 3 is promised by A: a majority (A, B); it takes the best copy as `best` does
        let (_, log_a3, held_a3, r) = ask(&c, a, promise(3)).await;
        assert_eq!(r, None);
        let rank = |log: &[(u64, u64)]| log.last().map_or(0, |r| r.0);
        let best = [(rank(&log_b), held_b), (rank(&log_a3), held_a3)]
            .into_iter()
            .max()
            .unwrap();
        assert!(
            best.1 >= 2,
            "owner 3 takes a copy of length {} ({best:?}): seq 1 was acknowledged",
            best.1
        );
    });
}

/// The SDK's owner (`leader0_client::owned::Owner`) against the model's invariants: owners
/// taking over in turn, appends by any of them (superseded ones included), a node killed and
/// started again, deletes.
mod model_owner {
    use super::*;
    use leader0_client::owned::Owner;
    use std::collections::BTreeMap;

    #[derive(Clone, Debug)]
    enum Step {
        Takeover,
        /// Which owner, newest first.
        Append(usize),
        Kill(usize),
        Delete,
        /// Every node up drops what it holds of the stream by retention (F1-2).
        Trim,
        /// Which owner, newest first, writes a checkpoint, or a handoff (F1-4).
        Checkpoint(usize),
        Handoff(usize),
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            2 => Just(Step::Takeover),
            5 => (0usize..3).prop_map(Step::Append),
            1 => (0usize..3).prop_map(Step::Kill),
            1 => Just(Step::Delete),
            1 => Just(Step::Trim),
            2 => (0usize..3).prop_map(Step::Checkpoint),
            1 => (0usize..3).prop_map(Step::Handoff),
        ]
    }

    /// What a reader with its own cursor reads of the stream from node `i`, by sequence number.
    pub(super) async fn read_node(
        c: &Cluster,
        i: usize,
        stream: &str,
    ) -> Result<BTreeMap<u64, Bytes>, String> {
        let (mut cursor, mut got) = (BTreeMap::<(String, u64), u64>::new(), BTreeMap::new());
        loop {
            let req = Control::ReadCursor {
                stream: stream.into(),
                cursor: (cursor.iter())
                    .map(|((w, e), s)| (w.clone(), *e, *s))
                    .collect(),
                max_bytes: 1 << 16,
                times: false,
            };
            let body = Bytes::from(serde_json::to_vec(&req).unwrap());
            let f =
                c.mc.call(i, Kind::Control, body)
                    .await
                    .map_err(|e| format!("{e:#}"))?;
            if f.kind != Kind::Batches {
                return Err(String::from_utf8_lossy(&f.body).into());
            }
            if f.body.is_empty() {
                return Ok(got);
            }
            let mut b = f.body.clone();
            while b.len() >= 4 {
                let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
                let x = Batch::parse(b.slice(4..4 + n)).unwrap();
                b = b.slice(4 + n..);
                for (k, e) in x.events().enumerate() {
                    let seq = x.id.first_seq + k as u64;
                    if got.insert(seq, e.payload).is_some() {
                        return Err(format!("node {i}: seq {seq} twice"));
                    }
                }
                cursor.insert((x.id.log.writer.clone(), x.id.log.epoch), x.end_seq());
            }
        }
    }

    async fn walk(c: &mut Cluster, steps: Vec<Step>) -> Result<(), TestCaseError> {
        let stream = format!(
            "w/{}",
            CASE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        // owners by epoch, newest last, each with whether a delete came after its takeover
        let mut owners: Vec<(Owner, bool)> = vec![];
        let mut acked: BTreeMap<u64, Bytes> = BTreeMap::new();
        // every event acknowledged at its number, deleted ones too
        let mut ever: std::collections::BTreeSet<(u64, Bytes)> = Default::default();
        let (mut epoch, mut down, mut n) = (0u64, None::<usize>, 0u64);
        // (how many were acknowledged, and below which retention may have taken them)
        let (mut count, mut cut) = (0u64, 0u64);
        // the checkpoints acknowledged since the last delete, and the last event acknowledged
        let mut ckpts: BTreeMap<u64, serde_json::Value> = BTreeMap::new();
        let mut last: Option<(u64, Bytes)> = None;
        for st in steps {
            match st {
                Step::Takeover => {
                    epoch += 1;
                    let mut o = Owner::takeover(c.mc.clone(), &stream, epoch).await;
                    // (a claim its node took and did not answer, killed just before: claimed
                    // again, newer, as `Client::own` does; it fences the lost one)
                    for _ in 0..3 {
                        if !o
                            .as_ref()
                            .is_err_and(|e| e.to_string().contains("did not answer"))
                        {
                            break;
                        }
                        epoch += 1;
                        o = Owner::takeover(c.mc.clone(), &stream, epoch).await;
                    }
                    // (a stream no owner has held since its delete, or ever, needs every node's
                    // promise, crates/models/src/owned_writer.rs rule `fence_set`: with one down
                    // the claim says so; the node down is started again and the claim made
                    // again, so the walk still checks what the next owner holds)
                    if let (Err(e), Some(d)) = (&o, down)
                        && format!("{e:#}").contains("no owner has held the stream")
                    {
                        c.nodes[d] = Node::open(c.cfgs[d].clone()).await.unwrap();
                        c.nodes[d].spawn_listeners().await.unwrap();
                        down = None;
                        epoch += 1;
                        o = Owner::takeover(c.mc.clone(), &stream, epoch).await;
                    }
                    let o =
                        o.map_err(|e| TestCaseError::fail(format!("{st:?} at {epoch}: {e:#}")))?;
                    // NoLostAck: it holds every event acknowledged before it, at its number
                    let log = o
                        .read(cut, u32::MAX)
                        .await
                        .map_err(|e| TestCaseError::fail(format!("{e:#}")))?;
                    let got: BTreeMap<u64, Bytes> = log.into_iter().collect();
                    for (seq, p) in &acked {
                        prop_assert_eq!(
                            got.get(seq),
                            Some(p),
                            "seq {} lost by owner {}",
                            seq,
                            epoch
                        );
                    }
                    prop_assert!(o.len() >= count);
                    // CheckpointOnLog, CheckpointKept (F1-4): the claim's checkpoint is one
                    // acknowledged since the delete, at its number, and reads, past retention
                    let ck = (o.read_checkpoint().await)
                        .map_err(|e| TestCaseError::fail(format!("{st:?} at {epoch}: {e:#}")))?;
                    prop_assert_eq!(ck.as_ref().map(|c| c.0), o.checkpoint_seq());
                    if let Some((k, state)) = &ck {
                        prop_assert_eq!(ckpts.get(k), Some(state), "checkpoint {}", k);
                    }
                    // the stream's last event, a handoff, is the claim's last word
                    let h = (o.last_handoff().await)
                        .map_err(|e| TestCaseError::fail(format!("{e:#}")))?;
                    if let Some((seq, p)) = last.as_ref().filter(|l| l.0 + 1 == o.len()) {
                        let typed = leader0_client::owned::ControlEvent::parse(p);
                        let is = matches!(
                            typed,
                            Some(leader0_client::owned::ControlEvent::Handoff { .. })
                        );
                        prop_assert_eq!(h.as_ref().map(|h| h.0), is.then_some(*seq));
                    }
                    owners.push((o, false));
                }
                Step::Append(k) | Step::Checkpoint(k) | Step::Handoff(k) => {
                    let Some(i) = owners.len().checked_sub(1 + k) else {
                        continue;
                    };
                    n += 1;
                    let state = serde_json::json!({ "n": n });
                    let p = Bytes::from(match st {
                        Step::Checkpoint(_) => leader0_client::owned::ControlEvent::Checkpoint {
                            state: state.clone(),
                        }
                        .encode(),
                        Step::Handoff(_) => leader0_client::owned::ControlEvent::Handoff {
                            from: owners[i].0.epoch(),
                            to: "next".into(),
                            note: format!("{n}"),
                        }
                        .encode(),
                        _ => format!("{n}").into_bytes(),
                    });
                    let superseded = i + 1 < owners.len() || owners[i].1;
                    let o = &mut owners[i].0;
                    let r = match st {
                        Step::Checkpoint(_) => o.checkpoint(n, state.clone()).await,
                        Step::Handoff(_) => o.handoff(n, "next", &format!("{n}")).await,
                        _ => o.append(&[(n, &p)]).await,
                    };
                    match r {
                        Ok(seq) => {
                            // a zombie stops at its next batch; a deleted stream stays deleted
                            prop_assert!(
                                !superseded,
                                "owner {} of {} appended at {}",
                                i,
                                owners.len(),
                                seq
                            );
                            prop_assert!(seq >= cut, "seq {} reused below a trim", seq);
                            prop_assert!(
                                acked.insert(seq, p.clone()).is_none(),
                                "seq {} reused",
                                seq
                            );
                            count += 1;
                            if matches!(st, Step::Checkpoint(_)) {
                                ckpts.insert(seq, state);
                            }
                            last = Some((seq, p));
                        }
                        // (the newest, with a node down: a majority is up, and it may still
                        // be refused only once poisoned by an earlier unknown)
                        Err(e) => {
                            // (or its node down or restarted since: it claims again)
                            let lost = e.reclaim();
                            prop_assert!(superseded || lost || e.outcome_unknown(), "{:#}", e)
                        }
                    }
                }
                Step::Kill(i) => {
                    if let Some(d) = down.take() {
                        c.nodes[d] = Node::open(c.cfgs[d].clone()).await.unwrap();
                        c.nodes[d].spawn_listeners().await.unwrap();
                    }
                    if down.is_none() && i != usize::MAX {
                        c.nodes[i].shutdown().await;
                        down = Some(i);
                    }
                }
                Step::Delete => {
                    let up = (0..3).find(|&i| Some(i) != down).unwrap();
                    let delete = Control::Delete {
                        stream: stream.clone(),
                    };
                    // (a node's link to a peer just started again may fail: a client retries a
                    // delete, which is idempotent, for as long as it waits)
                    let end = std::time::Instant::now() + PATIENCE;
                    let mut r = c.mc.control(up, &delete).await;
                    while r.is_err() && std::time::Instant::now() < end {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        r = c.mc.control(up, &delete).await;
                    }
                    let floor = match r {
                        Ok(ControlResp::Deleted { epoch }) => epoch,
                        r => return Err(TestCaseError::fail(format!("delete: {r:?}"))),
                    };
                    for o in &mut owners {
                        o.1 = true;
                    }
                    acked.clear();
                    (count, cut) = (0, 0);
                    (ckpts, last) = (BTreeMap::new(), None);
                    epoch = epoch.max(floor);
                }
                Step::Trim => {
                    for i in (0..3).filter(|&i| Some(i) != down) {
                        c.nodes[i]
                            .local
                            .store
                            .trim_stream(&stream, None, Some(0), u64::MAX / 2);
                    }
                    cut = acked.keys().next_back().map_or(cut, |s| s + 1);
                    acked.clear();
                    // (the last event too, unless a checkpoint before it keeps it)
                    last = None;
                }
            }
            // ReadsOnlyLog (F1-1): a reader of any node up reads acknowledged events only, each
            // at its number, whatever owners took over or wrote late (the owners' tells come
            // in the background: a reader may read less, never other). A node down during a
            // delete serves the stream until repair brings the delete, as any stream's: what
            // it reads was acknowledged then
            ever.extend(acked.iter().map(|(s, p)| (*s, p.clone())));
            for i in (0..3).filter(|&i| Some(i) != down) {
                let got = read_node(c, i, &stream)
                    .await
                    .map_err(TestCaseError::fail)?;
                for (seq, p) in got {
                    prop_assert!(ever.contains(&(seq, p)), "node {} reads seq {}", i, seq);
                }
            }
        }
        if let Some(d) = down {
            c.nodes[d] = Node::open(c.cfgs[d].clone()).await.unwrap();
            c.nodes[d].spawn_listeners().await.unwrap();
        }
        Ok(())
    }

    /// Why: an owner that goes idle after an append must still have it read: the next request
    /// would carry what it knows acknowledged, but there may be none, and the last event would
    /// be read from no node until the owner wrote again (F1-1, `Owner::tell`). Every node comes
    /// to read every acknowledged event of an idle owner.
    #[test]
    fn an_idle_owner_s_last_append_is_read_from_every_node() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let c = cluster().await;
            let stream = "idle/s";
            let mut o = Owner::takeover(c.mc.clone(), stream, 1).await.unwrap();
            let mut want = BTreeMap::new();
            for n in 0..2u64 {
                let p = Bytes::from(format!("{n}"));
                want.insert(o.append(&[(n, &p)]).await.unwrap(), p);
            }
            // (the tell is a request a node: well within seconds)
            for i in 0..3 {
                let end = std::time::Instant::now() + Duration::from_secs(5);
                loop {
                    let got = read_node(&c, i, stream).await.unwrap();
                    if got == want {
                        break;
                    }
                    assert!(std::time::Instant::now() < end, "node {i} reads {got:?}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }

    /// Why: a node that missed an owner's append (down, or its request failed: CI's
    /// `model_fork` walk, run 47320982289) must still come to read it while the owner is idle:
    /// nothing else brings it up, and its readers would read short for good (model rule
    /// `catch_up_idle`, `MC_owned_idle_no_catch_up`). A node down for an append, back up,
    /// reads it with no append after.
    #[test]
    fn a_node_down_for_an_idle_owner_s_append_comes_to_read_it() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let stream = "probe/s";
            // (run by node 1, which stays up)
            let mut o = Owner::takeover_on(c.mc.clone(), 1, stream, 1)
                .await
                .unwrap();
            c.nodes[0].shutdown().await;
            let p = Bytes::from_static(b"0");
            let seq = o.append(&[(0, &p)]).await.unwrap();
            c.nodes[0] = Node::open(c.cfgs[0].clone()).await.unwrap();
            c.nodes[0].spawn_listeners().await.unwrap();
            let want: BTreeMap<u64, Bytes> = [(seq, p)].into();
            let end = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                let got = read_node(&c, 0, stream).await.unwrap();
                if got == want {
                    break;
                }
                assert!(std::time::Instant::now() < end, "node 0 reads {got:?}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }

    /// Why (review of an earlier change): every append starts a tell, and a tell superseded mid catch-up
    /// went on copying: under a stream of appends, as many copies of one node's catch-up ran at
    /// once as appends came, on the source and the node. A superseded tell stops at its next
    /// batch: once the appends stop, one catch-up at most runs, it brings the node up, and
    /// none outlives the owner.
    #[test]
    fn one_catch_up_at_most_runs_under_a_stream_of_appends() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let stream = "catchup/s";
            // (run by node 1, which stays up)
            let mut o = Owner::takeover_on(c.mc.clone(), 1, stream, 1)
                .await
                .unwrap();
            c.nodes[0].shutdown().await;
            let mut want = BTreeMap::new();
            for n in 0..3000u64 {
                let p = Bytes::from(format!("{n}"));
                want.insert(o.append(&[(n, &p)]).await.unwrap(), p);
            }
            c.nodes[0] = Node::open(c.cfgs[0].clone()).await.unwrap();
            c.nodes[0].spawn_listeners().await.unwrap();
            // (each append a tell, each tell a catch-up of node 0's 3000 batches)
            for n in 3000..3030u64 {
                let p = Bytes::from(format!("{n}"));
                want.insert(o.append(&[(n, &p)]).await.unwrap(), p);
            }
            let live = |c: &Cluster| c.nodes[1].catch_ups();
            assert!(live(&c) > 0, "no catch-up counted with node 0 behind");
            let end = std::time::Instant::now() + Duration::from_secs(2);
            while live(&c) > 1 {
                assert!(
                    std::time::Instant::now() < end,
                    "{} catch-ups at once",
                    live(&c)
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let end = std::time::Instant::now() + Duration::from_secs(60);
            loop {
                let got = read_node(&c, 0, stream).await.unwrap();
                if got == want {
                    break;
                }
                assert!(
                    std::time::Instant::now() < end,
                    "node 0 reads {}",
                    got.len()
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            // (a newer claim drops the owner on its node)
            drop(o);
            let _o = Owner::takeover_on(c.mc.clone(), 1, stream, 2)
                .await
                .unwrap();
            let end = std::time::Instant::now() + Duration::from_secs(3);
            while live(&c) > 0 {
                assert!(
                    std::time::Instant::now() < end,
                    "a catch-up outlives its owner"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }

    /// Why: a node down while the stream was deleted hands a new owner the entries the
    /// delete forgot; the nodes that have the delete refuse that log, and an owner that took
    /// it could never take over: the stream would stay unwritable until repair. (Found by the
    /// walk below.)
    #[test]
    fn an_owner_goes_on_past_a_node_that_missed_a_delete_or_a_batch() {
        use self::Step::*;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let r = walk(
                &mut c,
                vec![Takeover, Append(0), Kill(0), Delete, Kill(1), Takeover],
            )
            .await;
            r.unwrap();
            // and a node back from being down, behind by a batch, takes what it lacks when
            // the next append finds a majority only with it (found by the walk too: it held
            // the append's own batch past its gap, and the owner gave up on it)
            let r = walk(
                &mut c,
                vec![Kill(0), Takeover, Append(0), Kill(1), Append(0)],
            )
            .await;
            for n in &c.nodes {
                n.shutdown().await;
            }
            r.unwrap();
        });
    }

    /// Why (review of F1-2): a node down while the others' retention took what it lacks can
    /// be brought up from no node (the model's `CatchUp`): with another node down, a takeover
    /// that needs it never finished, and the stream stayed unwritable.
    #[test]
    fn a_takeover_brings_up_a_node_that_was_down_while_retention_ran() {
        use self::Step::*;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let steps = vec![
                Takeover,
                Append(0),
                Kill(2),
                Append(0),
                Append(0),
                Trim,
                Kill(0),
                Takeover,
                Append(0),
            ];
            let r = walk(&mut c, steps).await;
            for n in &c.nodes {
                n.shutdown().await;
            }
            r.unwrap();
        });
    }

    /// A `FetchLog` of `stream`'s owner log `epoch` at node 0 from `from` (below `end`, if
    /// named), by a client (`mc`) or a peer: the kind of frame it answers, or the refusal.
    async fn fetch_at(
        c: &Cluster,
        peer: bool,
        (stream, epoch): (&str, u64),
        (from_seq, end, times): (u64, Option<u64>, bool),
    ) -> anyhow::Result<Kind> {
        let f = Control::FetchLog {
            log: LogId {
                stream: stream.into(),
                writer: OWNER.into(),
                epoch,
            },
            from_seq,
            max_bytes: 1 << 20,
            times,
            end,
        };
        let body = Bytes::from(serde_json::to_vec(&f).unwrap());
        if !peer {
            return (c.mc.call(0, Kind::Control, body).await).map(|f| f.kind);
        }
        let t = Duration::from_secs(5);
        let at = format!("tcp://{}", c.cfgs[0].listen_tcp.unwrap());
        let conn = leader0_cluster::transport::connect(&at.parse()?, t).await?;
        let hello = Hello {
            token: "t".into(),
            node_id: Some(1),
            incarnation: None,
            protocol: Some(PEER_PROTOCOL),
        };
        conn.call(Kind::Hello, serde_json::to_vec(&hello)?.into(), t)
            .await?;
        let f = conn.call(Kind::Control, body, t).await?;
        anyhow::ensure!(
            f.kind != Kind::Error,
            "{}",
            String::from_utf8_lossy(&f.body)
        );
        Ok(f.kind)
    }

    /// `Control::Own` at node 0 of `stream`'s owner log `epoch` (one run, from 0),
    /// acknowledged to `acked`: the batch at `b`, or the gone point (an owner says gone only
    /// below what it knows acknowledged: `Copy::go`). How far the node then holds the log.
    async fn own_at(
        c: &Cluster,
        (stream, epoch): (&str, u64),
        b: Option<u64>,
        gone: u64,
        acked: u64,
    ) -> u64 {
        let own = Control::Own {
            stream: stream.into(),
            epoch,
            log: vec![(epoch, 0)],
            batch: b.map(|s| batch(stream, epoch, s).to_vec()),
            gone,
            acked,
            ckpt: None,
            handed: false,
        };
        let (_, _, held, refused) = ask(c, 0, own).await;
        assert_eq!(refused, None);
        held
    }

    /// Why (Jepsen `owned` under `membership`, run 48233758237): an owner takes a gap at the
    /// node it catches another up from for that node's retention, and the node caught up then
    /// holds it as gone, and vouches for it to a hand-off. A node refuses an owner's (a
    /// client's) fetch at a number it neither holds nor holds as gone (it gave the stream up);
    /// past its own retention, or what an owner said went, it answers what follows. A peer's
    /// fetch (repair's, with `times` or, from a node before an earlier change, without) is answered with
    /// what is here, as before: an older peer's repair pass is not cut short at the hole.
    #[test]
    fn a_fetch_at_a_number_the_node_does_not_hold_is_refused_to_an_owner() {
        let (rt, c) = shared();
        rt.block_on(async {
            let s = ("o/hole", 7);
            assert_eq!(own_at(c, s, Some(1), 0, 2).await, 0);
            let hole = fetch_at(c, false, s, (0, None, false)).await;
            assert!(hole.is_err(), "an owner's fetch at the hole: {hole:?}");
            let peer = fetch_at(c, true, s, (0, None, false)).await;
            assert_eq!(peer.unwrap(), Kind::Batches, "an older peer's repair");
            let peer = fetch_at(c, true, s, (0, None, true)).await;
            assert_eq!(peer.unwrap(), Kind::TimedBatches, "repair's");
            assert_eq!(own_at(c, s, None, 1, 2).await, 2, "held, past what went");
            let past = fetch_at(c, false, s, (0, None, false)).await;
            assert_eq!(past.unwrap(), Kind::Batches, "past what an owner said went");
            // a log the node never had (a fetch passed to it before an earlier change's review)
            for end in [Some(1), None] {
                let never = fetch_at(c, false, ("o/never", 7), (0, end, false)).await;
                assert!(never.is_err(), "to {end:?}, a log it never had: {never:?}");
            }
        });
    }

    /// Why (review of an earlier change): an owner takes as gone everything from its fetch's number up to
    /// the first batch the node answers, or to the end it fetches to with none (`Owner::
    /// sync`). A node that holds a number as gone, and nothing past that gone range up to its
    /// next batch (or the end), refuses: the owner would take the hole for gone (OwnedLists
    /// rule `whole_range`).
    #[test]
    fn a_fetch_inside_a_gone_range_that_ends_at_a_hole_is_refused_to_an_owner() {
        let (rt, c) = shared();
        rt.block_on(async {
            // gone 0..2, nothing at 2 and 3, a batch at 4
            let s = ("o/range", 7);
            assert_eq!(own_at(c, s, Some(4), 0, 4).await, 0);
            assert_eq!(own_at(c, s, None, 2, 4).await, 2);
            for end in [None, Some(5)] {
                let hole = fetch_at(c, false, s, (1, end, false)).await;
                assert!(hole.is_err(), "to {end:?}, gone to the hole: {hole:?}");
            }
            let to = fetch_at(c, false, s, (1, Some(2), false)).await;
            assert_eq!(to.unwrap(), Kind::Batches, "to the end of what went");
            let at = fetch_at(c, false, s, (4, Some(5), false)).await;
            assert_eq!(at.unwrap(), Kind::Batches, "at the batch");
            // gone 0..2 and no batch: to its end, and no further; an owner before an earlier change names
            // no end, and the node vouches for its log's end alone
            let s = ("o/range-none", 7);
            assert_eq!(own_at(c, s, None, 2, 2).await, 2);
            for end in [Some(2), None] {
                let to = fetch_at(c, false, s, (0, end, false)).await;
                assert_eq!(to.unwrap(), Kind::Batches, "to {end:?}");
            }
            let past = fetch_at(c, false, s, (0, Some(3), false)).await;
            assert!(past.is_err(), "past what went: {past:?}");
        });
    }

    /// Why: a claim resumes from the stream's checkpoint (F1-4): retention on every node
    /// keeps the log from it (model rule `keep_checkpoint`), the next owner is handed it and
    /// reads it whatever retention took before it, and a handoff its writer leaves last is
    /// the next claim's to read, fencing no one (decision 6: an owner not named takes over).
    #[test]
    fn a_claim_reads_the_checkpoint_retention_kept_and_the_handoff_left_last() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let c = cluster().await;
            let s = "ckpt/s";
            let mut o = Owner::takeover(c.mc.clone(), s, 1).await.unwrap();
            for n in 0..2u64 {
                o.append(&[(n, b"e")]).await.unwrap();
            }
            let state = serde_json::json!({ "step": 2 });
            let k = o.checkpoint(2, state.clone()).await.unwrap();
            // (its own, read from any node of its log)
            assert_eq!(o.read_checkpoint().await.unwrap(), Some((k, state.clone())));
            o.append(&[(3, b"after")]).await.unwrap();
            o.told().await;
            for n in &c.nodes {
                n.local.store.trim_stream(s, None, Some(0), u64::MAX / 2);
            }
            let mut o2 = Owner::takeover(c.mc.clone(), s, 2).await.unwrap();
            assert_eq!(o2.checkpoint_seq(), Some(k));
            assert_eq!(o2.read_checkpoint().await.unwrap(), Some((k, state)));
            let tail = o2.read(k, u32::MAX).await.unwrap();
            assert_eq!(tail.iter().map(|e| e.0).collect::<Vec<_>>(), vec![k, k + 1]);
            assert_eq!(o2.last_handoff().await.unwrap(), None);
            let h = o2.handoff(4, "worker-b", "over to you").await.unwrap();
            let o3 = Owner::takeover(c.mc.clone(), s, 3).await.unwrap();
            let want = Some((h, 2, "worker-b".to_string(), "over to you".to_string()));
            assert_eq!(o3.last_handoff().await.unwrap(), want);
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }

    /// Why: CI's case (an earlier change's test-velo, run 47022556114): after retention took an
    /// acknowledged event on the nodes that held it, a takeover with a node down and two more
    /// kills, the next owner numbered from below what was acknowledged.
    #[test]
    fn a_takeover_after_retention_and_kills_numbers_on_from_what_was_acknowledged() {
        use self::Step::*;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let steps = vec![
                Takeover,
                Kill(2),
                Append(0),
                Kill(1),
                Trim,
                Takeover,
                Kill(2),
                Kill(0),
                Takeover,
            ];
            let r = walk(&mut c, steps).await;
            for n in &c.nodes {
                n.shutdown().await;
            }
            r.unwrap();
        });
    }

    /// Why: the walk's case on main: a checkpoint, a node killed, a delete, the next killed
    /// (the first back), a checkpoint, then a takeover that needs a node which missed the delete.
    #[test]
    fn a_takeover_after_a_delete_a_node_missed_finds_its_quorum() {
        use self::Step::*;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let steps = vec![
                Takeover,
                Checkpoint(0),
                Kill(1),
                Append(0),
                Delete,
                Kill(2),
                Checkpoint(0),
                Takeover,
            ];
            let r = walk(&mut c, steps).await;
            for n in &c.nodes {
                n.shutdown().await;
            }
            r.unwrap();
        });
    }

    /// Why: the walk's case on main: a node down across a delete comes back holding
    /// the pre-delete log's checkpoint, and the takeover after the next kill needs it.
    #[test]
    fn a_takeover_after_a_delete_and_two_kills_reads_its_checkpoint() {
        use self::Step::*;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let steps = vec![
                Takeover,
                Checkpoint(0),
                Checkpoint(1),
                Takeover,
                Takeover,
                Kill(2),
                Takeover,
                Delete,
                Takeover,
                Append(0),
                Kill(0),
                Takeover,
            ];
            let r = walk(&mut c, steps).await;
            for n in &c.nodes {
                n.shutdown().await;
            }
            r.unwrap();
        });
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, failure_persistence: None, ..ProptestConfig::default() })]
        /// Why: what an owned stream promises: no sequence number acknowledged is lost or given
        /// to another event across takeovers, a node killed or a delete; a superseded owner
        /// stops at its next batch; nothing an owner from before a delete appends is
        /// acknowledged after it (the model's `NoLostAck`, `DeletedStaysDeleted`).
        #[test]
        fn owners_keep_the_models_invariants(steps in prop::collection::vec(step(), 1..24)) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let mut c = cluster().await;
                let r = walk(&mut c, steps).await;
                for n in &c.nodes { n.shutdown().await; }
                r
            })?;
        }
    }
}

/// An owner's reads from any sequence number (`Owner::read`), against a reference read of the
/// events it appended.
mod model_owner_read {
    use super::*;
    use leader0_client::owned::Owner;

    /// A batch of this many events, and whether a new owner takes the stream over before it.
    fn batches() -> impl Strategy<Value = Vec<(usize, bool)>> {
        prop::collection::vec((1usize..6, prop::bool::weighted(0.2)), 1..8)
    }

    /// Why: a superseded owner's batch that only a minority took (its append refused) stays in
    /// that node's copy of the old run, past the run's end in the new owner's log; a node
    /// answers the run's batches whole, so only the run's end keeps it out of a read (the
    /// review of an earlier change). Read from the node that holds it, from every sequence number, the new
    /// owner's events are the reference's, and the loser's is never read.
    #[test]
    fn a_read_leaves_out_a_superseded_owner_s_batch_past_its_run() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            let restart = |c: &mut Cluster, i: usize| {
                let cfg = c.cfgs[i].clone();
                async move {
                    let n = Node::open(cfg).await.unwrap();
                    n.spawn_listeners().await.unwrap();
                    n
                }
            };
            let stream = "loser/s";
            // (run by node 0, which takes its batch alone; the next owner by node 1, which stays up)
            let mut a = Owner::takeover_on(c.mc.clone(), 0, stream, 1)
                .await
                .unwrap();
            a.append(&[(0, b"a0")]).await.unwrap();
            // (only node 0 takes the old owner's next batch: refused, at a minority)
            c.nodes[1].shutdown().await;
            c.nodes[2].shutdown().await;
            assert!(a.append(&[(0, b"loser"), (0, b"loser")]).await.is_err());
            c.nodes[1] = restart(&mut c, 1).await;
            c.nodes[2] = restart(&mut c, 2).await;
            // (a new owner from the other two, which never saw it)
            c.nodes[0].shutdown().await;
            let mut b = Owner::takeover_on(c.mc.clone(), 1, stream, 2)
                .await
                .unwrap();
            b.append(&[(0, b"b1")]).await.unwrap();
            c.nodes[0] = restart(&mut c, 0).await;
            // (node 0 brought up to the new owner's log: with node 2 down, it is needed)
            c.nodes[2].shutdown().await;
            b.append(&[(0, b"b2"), (0, b"b3")]).await.unwrap();
            let all: Vec<Bytes> = ["a0", "b1", "b2", "b3"].map(Bytes::from).to_vec();
            for from in 0..=all.len() as u64 {
                let got = b.read(from, 1 << 20).await.unwrap();
                let want: Vec<(u64, Bytes)> = (all.iter().cloned().enumerate())
                    .map(|(i, p)| (i as u64, p))
                    .skip(from as usize)
                    .collect();
                assert_eq!(got, want, "from {from}");
            }
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 32, failure_persistence: None, ..ProptestConfig::default() })]
        /// Why: a read from a sequence number inside a batch (an offset a client made up, or a
        /// fork's sub-offset) was answered nothing ("holds nothing at"), as a fetch answers
        /// the batches from a sequence number on. A read from any sequence number gets the
        /// events from it, in order, as the reference has them, however the owner's appends
        /// fell into batches and runs, and whatever the most it asks for.
        #[test]
        fn an_owner_reads_from_any_sequence_number(batches in batches(), max in 1u32..64) {
            let (rt, c) = shared();
            rt.block_on(async {
                let n = CASE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let stream = format!("r/{n}");
                let mut epoch = 1;
                let mut o = Owner::takeover(c.mc.clone(), &stream, epoch).await.unwrap();
                let mut all: Vec<Bytes> = vec![];
                for (k, (size, takeover)) in batches.into_iter().enumerate() {
                    if takeover {
                        epoch += 1;
                        o = Owner::takeover(c.mc.clone(), &stream, epoch).await.unwrap();
                    }
                    let ps: Vec<Bytes> = (0..size).map(|i| Bytes::from(format!("{k}.{i}"))).collect();
                    let events: Vec<(u64, &[u8])> = ps.iter().map(|p| (0, &p[..])).collect();
                    o.append(&events).await.unwrap();
                    all.extend(ps);
                }
                for from in 0..=all.len() as u64 {
                    let got = o.read(from, max).await.map_err(|e| TestCaseError::fail(format!("from {from}: {e:#}")))?;
                    let want: Vec<(u64, Bytes)> = (all.iter().cloned().enumerate())
                        .map(|(i, p)| (i as u64, p))
                        .skip(from as usize)
                        .take(got.len())
                        .collect();
                    prop_assert_eq!(&got, &want, "from {}", from);
                    prop_assert!(got.is_empty() == (from == all.len() as u64), "from {}: {:?}", from, got);
                }
                Ok(())
            })?;
        }
    }
}

/// A delete fenced at an owner's epoch (`Control::DeleteOwned`) on three nodes, as a caller that
/// holds the stream's claim sends it.
mod model_fenced_delete {
    use super::*;

    /// Why: a Durable Streams gateway deletes an expired stream as the owner it took over as;
    /// another gateway that took the stream over since was acknowledged a write, which an
    /// unfenced delete wiped (the review of an earlier change). A delete fenced at the first owner's epoch is
    /// refused through any node, and deletes nothing; at the newest owner's it deletes.
    #[test]
    fn a_delete_fenced_at_an_owner_s_epoch_deletes_nothing_once_a_newer_owner_is_promised() {
        use leader0_client::owned::Owner;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let c = cluster().await;
            let stream = "fenced/s";
            let mut first = Owner::takeover(c.mc.clone(), stream, 10).await.unwrap();
            first.append(&[(0, b"a")]).await.unwrap();
            // (an owner asks whether it still holds the stream with a read that fences no one)
            assert!(first.current().await.unwrap());
            let mut second = Owner::takeover(c.mc.clone(), stream, 20).await.unwrap();
            assert!(!first.current().await.unwrap() && second.current().await.unwrap());
            second.append(&[(0, b"b")]).await.unwrap();
            let delete = |epoch| Control::DeleteOwned {
                stream: stream.into(),
                epoch,
            };
            for n in 0..3 {
                let e = c.mc.control(n, &delete(10)).await.unwrap_err();
                assert!(format!("{e:#}").contains("fenced"), "node {n}: {e:#}");
            }
            assert_eq!(second.read(0, 1 << 20).await.unwrap().len(), 2);
            assert!(second.append(&[(0, b"c")]).await.is_ok());
            let floor = c.mc.control(0, &delete(20)).await.unwrap();
            assert!(floor.deleted().unwrap() > 20, "{floor:?}");
            assert!(second.append(&[(0, b"d")]).await.is_err());
            assert!(!second.current().await.unwrap(), "deleted above it");
            // (and with no majority to answer, it cannot say)
            c.nodes[1].shutdown().await;
            c.nodes[2].shutdown().await;
            assert!(second.current().await.is_err());
        });
    }
}

/// The owner on a node against `OwnerRpc` (crates/models/src/owner_rpc.rs): a client claims
/// through any node, its node is killed or restarted, a request is given up on mid-flight, and
/// the client claims again through another node and sends again at the number it expected.
mod model_owner_rpc {
    use super::*;
    use leader0_client::Error;
    use leader0_client::owned::Owner;
    use std::collections::BTreeMap;

    #[derive(Clone, Debug)]
    enum Step {
        /// The client claims through node `n` (the model's `Claim`).
        Claim(usize),
        /// A rival claims through node `n` (`Rival`), which fences the client.
        Rival(usize),
        /// The client's next event (`Send`, `Serve`, `Commit`), or given up on after so many
        /// ms (`Lost`: it may still be stored).
        Append(Option<u64>),
        /// Node `n` killed, or the one down started again (`Crash`, `Restart`).
        Kill(usize),
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            2 => (0usize..3).prop_map(Step::Claim),
            1 => (0usize..3).prop_map(Step::Rival),
            6 => prop::option::weighted(0.2, 0u64..4).prop_map(Step::Append),
            2 => (0usize..4).prop_map(Step::Kill),
        ]
    }

    static CASE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    /// Claims `stream` through node `i` above `epoch`. A node sent the claim that did not answer
    /// may have run it (`MeshClient::once`: the claim is not sent again), so the client claims
    /// again, at a newer epoch, which settles it. Only after a link found dead as it is used,
    /// which fails at once and once a node at most: a claim that hangs fails the test.
    async fn claim(c: &Cluster, i: usize, stream: &str, epoch: &mut u64) -> Result<Owner, Error> {
        let mut dead = 0;
        loop {
            *epoch += 1;
            let asked = std::time::Instant::now();
            match Owner::takeover_on(c.mc.clone(), i, stream, *epoch).await {
                Err(e)
                    if format!("{e:#}").contains("was sent the request and did not answer")
                        && asked.elapsed() < Duration::from_secs(5)
                        && dead < c.nodes.len() =>
                {
                    dead += 1;
                }
                r => return r,
            }
        }
    }

    async fn walk(c: &mut Cluster, steps: Vec<Step>) -> Result<(), TestCaseError> {
        let stream = format!(
            "rpc/{}",
            CASE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let fail = |e: leader0_client::Error| TestCaseError::fail(format!("{e:#}"));
        let (mut epoch, mut down, mut n) = (0u64, None::<usize>, 0u64);
        // the client's owner, the events acknowledged to it, refused to it, and the one whose
        // outcome it does not know (its number and bytes)
        let mut client: Option<Owner> = None;
        let mut acked: BTreeMap<u64, Bytes> = BTreeMap::new();
        let mut refused: Vec<Bytes> = vec![];
        let mut unknown: Option<(u64, Bytes)> = None;
        let up = |down: Option<usize>, i: usize| Some(i) != down;
        for st in steps {
            match st {
                Step::Claim(i) | Step::Rival(i) if up(down, i) => {
                    let mut o = claim(c, i, &stream, &mut epoch).await;
                    // (a stream no owner has held needs every node's promise, rule `fence_set`
                    // of crates/models/src/owned_writer.rs: the node down is started again and
                    // the claim made again)
                    if let (Err(e), Some(d)) = (&o, down)
                        && format!("{e:#}").contains("no owner has held the stream")
                    {
                        c.nodes[d] = Node::open(c.cfgs[d].clone()).await.unwrap();
                        c.nodes[d].spawn_listeners().await.unwrap();
                        down = None;
                        o = claim(c, i, &stream, &mut epoch).await;
                    }
                    let o = o.map_err(fail)?;
                    // NoLostAck, OkIsAcked: the claim holds each acknowledged event at its number
                    let log: BTreeMap<u64, Bytes> = o
                        .read(0, u32::MAX)
                        .await
                        .map_err(fail)?
                        .into_iter()
                        .collect();
                    for (seq, p) in &acked {
                        prop_assert_eq!(log.get(seq), Some(p), "seq {} lost", seq);
                    }
                    // OnceOnly, RefusedNotAcked
                    let mut seen = std::collections::BTreeSet::new();
                    for p in log.values() {
                        prop_assert!(seen.insert(p.clone()), "{:?} stored twice", p);
                        prop_assert!(!refused.contains(p), "{:?} refused, and stored", p);
                    }
                    if matches!(st, Step::Rival(_)) {
                        // (its events are none of the client's: they take what the log holds)
                        acked = log;
                        continue;
                    }
                    // the claim's next number says whether the event in doubt was stored
                    // (rule `expect_seq`): at its number, or nowhere
                    if let Some((at, p)) = unknown.take() {
                        match log.get(&at) {
                            Some(q) if *q == p => {
                                acked.insert(at, p);
                            }
                            _ => prop_assert!(!log.values().any(|q| *q == p), "{:?} elsewhere", p),
                        }
                    }
                    acked = log;
                    client = Some(o);
                }
                Step::Append(giving_up) => {
                    let Some(o) = client.as_mut().filter(|_| unknown.is_none()) else {
                        continue;
                    };
                    n += 1;
                    let p = Bytes::from(format!("e{n}"));
                    let at = o.len();
                    let r = match giving_up {
                        Some(ms) => {
                            let events = [(n, &p[..])];
                            let append = o.append(&events);
                            match tokio::time::timeout(Duration::from_millis(ms), append).await {
                                Ok(r) => r,
                                Err(_) => {
                                    unknown = Some((at, p));
                                    client = None;
                                    continue;
                                }
                            }
                        }
                        None => o.append(&[(n, &p)]).await,
                    };
                    match r {
                        Ok(seq) => {
                            prop_assert_eq!(seq, at);
                            acked.insert(seq, p);
                        }
                        Err(e)
                            if e.downcast_ref::<leader0_cluster::proto::Refused>()
                                .is_some() =>
                        {
                            refused.push(p);
                            client = None;
                        }
                        Err(_) => {
                            unknown = Some((at, p));
                            client = None;
                        }
                    }
                }
                Step::Kill(i) => {
                    if let Some(d) = down.take() {
                        c.nodes[d] = Node::open(c.cfgs[d].clone()).await.unwrap();
                        c.nodes[d].spawn_listeners().await.unwrap();
                    } else if i < 3 {
                        c.nodes[i].shutdown().await;
                        down = Some(i);
                    }
                }
                _ => {}
            }
        }
        if let Some(d) = down {
            c.nodes[d] = Node::open(c.cfgs[d].clone()).await.unwrap();
            c.nodes[d].spawn_listeners().await.unwrap();
        }
        Ok(())
    }

    /// Why: a claim whose answer was lost, while the node that runs it goes on (the client gave
    /// up on it at any moment). The next claim, on that node or another, settles it: that one is
    /// the owner, it holds every acknowledged event at its number, and neither the lost claim's
    /// owner nor a plain writer has an event acknowledged that it does not hold.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_claim_whose_answer_was_lost_is_settled_by_the_next() {
        let c = cluster().await;
        let event = |seq: usize, p: &'static str| (seq as u64, Bytes::from_static(p.as_bytes()));
        let mut given_up = 0;
        // (in ms: before the node has the claim, as it runs it, and once it has answered)
        for ms in [0, 2, 5, 10, 15, 20, 25, 30, 40, 10_000] {
            for (first, next) in [(true, 0), (true, 1), (false, 0), (false, 1)] {
                let stream = format!("lost/{ms}/{first}/{next}");
                let mut want = vec![];
                if !first {
                    let o = Owner::takeover_on(c.mc.clone(), 1, &stream, 1).await;
                    assert_eq!(o.unwrap().append(&[(0, b"a")]).await.unwrap(), 0);
                    want.push(event(0, "a"));
                }
                let lost = Owner::takeover_on(c.mc.clone(), 0, &stream, 2);
                match tokio::time::timeout(Duration::from_millis(ms), lost).await {
                    Ok(o) => assert_eq!(o.unwrap().len(), want.len() as u64),
                    Err(_) => given_up += 1,
                }
                // (the owner the lost claim made, if it did, appends as the next claim runs)
                let held = |len| Owner::held(c.mc.clone(), 0, &stream, 2, len, None);
                let mut old = held(want.len() as u64);
                let mut epoch = 2;
                let (olds, o) = tokio::join!(
                    old.append(&[(1, b"old")]),
                    claim(&c, next, &stream, &mut epoch)
                );
                let mut o = o.unwrap_or_else(|e| panic!("{stream}: {e:#}"));
                let log = o.read(0, u32::MAX).await.unwrap();
                // (acknowledged, it is there; refused, nowhere; else it is there or nowhere)
                let nowhere = |e: &Error| {
                    e.downcast_ref::<leader0_cluster::proto::Refused>()
                        .is_some()
                        || e.reclaim()
                };
                let stored = match &olds {
                    Ok(seq) => {
                        assert_eq!(*seq, want.len() as u64, "{stream}");
                        true
                    }
                    Err(e) if nowhere(e) => false,
                    Err(_) => log.len() > want.len(),
                };
                if stored {
                    want.push(event(want.len(), "old"));
                }
                assert_eq!(log, want, "{stream}, the older claim's append: {olds:?}");
                // (a new handle of it: `old` may be poisoned, and would send nothing)
                let mut old = held(log.len() as u64);
                match old.current().await {
                    Ok(owns) => assert!(!owns, "{stream}: two owners"),
                    Err(e) => assert!(e.reclaim(), "{stream}: {e:#}"),
                }
                let e = old.append(&[(2, b"older")]).await.unwrap_err();
                assert!(nowhere(&e), "{stream}: {e:#}");
                let writer = LogId {
                    stream: stream.clone(),
                    writer: "w".into(),
                    epoch: 1,
                };
                let plain = Batch::encode(&writer, 0, &[(0, b"plain")]).unwrap();
                for n in &c.nodes {
                    let ack = n.append(1, plain.clone()).await;
                    assert!(!ack.is_success(), "{stream}: {ack:?}");
                }
                let seq = o.append(&[(3, b"new")]).await.unwrap();
                assert_eq!(seq, want.len() as u64, "{stream}");
                want.push(event(want.len(), "new"));
                assert_eq!(o.read(0, u32::MAX).await.unwrap(), want, "{stream}");
            }
        }
        // (0 ms: every one of those at least; and none of the last)
        assert!(
            (4..=36).contains(&given_up),
            "{given_up} claims given up on"
        );
        for n in &c.nodes {
            n.shutdown().await;
        }
    }

    /// Why: the model's counterexamples, each a rule of the coordinator's: a node holding no
    /// owner of the claim (restarted) answers `reclaim`, never serves (`no_resume`); a request
    /// given up on mid-flight is stored at its number or nowhere (`expect_seq`); a fenced
    /// client's event is refused and never stored (`fence`, `unknown_not_refused`).
    #[test]
    fn a_coordinator_restarted_or_given_up_on_loses_and_doubles_nothing() {
        use self::Step::*;
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let mut c = cluster().await;
            for steps in [
                vec![
                    Claim(0),
                    Append(None),
                    Kill(0),
                    Append(None),
                    Kill(0),
                    Claim(1),
                    Append(None),
                ],
                vec![Claim(1), Append(Some(0)), Claim(2), Append(None)],
                vec![
                    Claim(0),
                    Append(None),
                    Rival(1),
                    Append(None),
                    Claim(2),
                    Append(None),
                ],
                vec![
                    Claim(2),
                    Kill(1),
                    Append(Some(1)),
                    Kill(3),
                    Claim(0),
                    Append(None),
                ],
            ] {
                walk(&mut c, steps.clone())
                    .await
                    .unwrap_or_else(|e| panic!("{steps:?}: {e}"));
            }
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 16, ..ProptestConfig::default() })]
        #[test]
        fn owners_on_nodes_keep_the_models_invariants(steps in prop::collection::vec(step(), 1..20)) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let mut c = cluster().await;
                let r = walk(&mut c, steps).await;
                for n in &c.nodes { n.shutdown().await; }
                r
            })?;
        }
    }
}

/// An owner's majority as the stream's copies change (crates/models/src/owned.rs, OwnedCopies),
/// and a newer owner's fence.
mod model_owner_copies {
    use super::*;
    use leader0_client::owned::Owner;

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    }

    /// Why: a node that answers an owner's append fenced promised a newer owner. The owner
    /// acknowledged the append when the other two nodes took it, and appended on, beside the
    /// newer owner taking over: it steps down instead (the outcome not known), as a Raft leader
    /// does on a higher term.
    #[test]
    fn an_owner_a_node_answers_fenced_acknowledges_nothing_more() {
        runtime().block_on(async {
            let c = cluster().await;
            let stream = "copies/fenced";
            let mut o = Owner::takeover_on(c.mc.clone(), 0, stream, 1)
                .await
                .unwrap();
            let p = Bytes::from_static(b"0");
            o.append(&[(0, &p)]).await.unwrap();
            // a newer owner's promise at node 2 alone (it takes over no further)
            let promise = Control::Promise {
                stream: stream.into(),
                epoch: 2,
            };
            assert_eq!(ask(&c, 2, promise).await.3, None);
            let e = o.append(&[(1, &p)]).await;
            assert!(e.is_err(), "acknowledged beside a fenced answer: {e:?}");
            for n in &c.nodes {
                n.shutdown().await;
            }
        });
    }

    /// Why (OwnedSkew `MC_owned_skew_raise_no_lists`): a settling node that followed every
    /// peer's log before a peer accepted an old-list owner's batch must not forget its old
    /// list and settle on the older follow. A peer's log can grow after the repair pass and
    /// before every peer goes by the new list; `record_handed_off` must not clear `since` on
    /// that stale follow.
    #[test]
    fn a_settle_after_a_peer_s_log_grew_keeps_the_old_owner_s_acknowledged_entry() {
        runtime().block_on(async {
            let c = cluster_of(5, 3).await;
            let stream = "copies/settle-after-grow";
            let on: Vec<usize> = (c.mc.nodes_of(stream, 0).await.unwrap().into_iter())
                .map(|n| n.1 as usize)
                .collect();
            assert_eq!(on.len(), 3);
            let added: Vec<usize> = (0..5).filter(|i| !on.contains(i)).collect();
            let members: Vec<Member> = (0..5)
                .map(|i| Member {
                    id: i as u32,
                    domain: c.cfgs[i].domain.clone(),
                    addr: format!("tcp://{}", c.cfgs[i].listen_tcp.unwrap()),
                    group: None,
                })
                .collect();
            let five = Rules {
                zones: false,
                scheme: PLACEMENT_SCHEME,
                target_copies: 5,
                copies: Default::default(),
                owned: Default::default(),
                groups: vec![],
                keys: Default::default(),
            };
            // old owner on the three-node list, no event yet
            let old_owner = Owner::takeover_on(c.mc.clone(), on[0], stream, 1)
                .await
                .unwrap();
            assert_eq!(old_owner.len(), 0);
            // C, D and E go by the new list and follow every peer's log before A and B do
            let followers = vec![on[2], added[0], added[1]];
            for &i in &followers {
                assert!(
                    c.nodes[i]
                        .adopt_list(2, members.clone(), five.clone())
                        .await
                        .unwrap()
                );
            }
            for &i in &followers {
                let (_, errors) = c.nodes[i].repair_pass().await;
                assert!(errors.is_empty(), "node {i}: {errors:?}");
            }
            // the old owner's batch is acknowledged on A and B, after those follows
            let log = LogId {
                stream: stream.into(),
                writer: OWNER.into(),
                epoch: 1,
            };
            let batch = Batch::encode(&log, 0, &[(0, &b"old"[..])]).unwrap();
            let own = Control::Own {
                stream: stream.into(),
                epoch: 1,
                log: vec![(1, 0)],
                batch: Some(batch.to_vec()),
                gone: 0,
                acked: 0,
                ckpt: None,
                handed: false,
            };
            for &i in &on[..2] {
                let (_, _, held, refused) = ask(&c, i, own.clone()).await;
                assert_eq!(refused, None, "node {i} refused the old owner's batch");
                assert_eq!(held, 1, "node {i} did not hold the old owner's batch");
            }
            // A and B now go by the new list too; C, D and E settle
            for &i in &on[..2] {
                assert!(
                    c.nodes[i]
                        .adopt_list(2, members.clone(), five.clone())
                        .await
                        .unwrap()
                );
            }
            for &i in &followers {
                let (_, errors) = c.nodes[i].hand_off().await;
                assert!(errors.is_empty(), "node {i}: {errors:?}");
            }
            // A and B are gone; a new owner claims through C, D and E
            for &i in &on[..2] {
                c.nodes[i].shutdown().await;
            }
            let new_owner = Owner::takeover_on(c.mc.clone(), followers[0], stream, 2)
                .await
                .unwrap();
            assert!(
                !new_owner.is_empty(),
                "the new owner lost the acknowledged event (len {})",
                new_owner.len()
            );
            for i in 0..5 {
                c.nodes[i].shutdown().await;
            }
        });
    }

    /// Why (OwnedWriter, rules `owner_refuses_write`, `commit_check`): a cluster node refuses
    /// a plain writer's batch once it has promised an owner, and still takes a plain stream and
    /// a retry of a batch it holds. The explicit edge of the same gate on the cluster path.
    #[test]
    fn a_plain_write_is_refused_once_an_owner_has_promised_the_stream() {
        runtime().block_on(async {
            let c = cluster().await;
            let plain = |stream: &str| {
                let log = LogId {
                    stream: stream.into(),
                    writer: "w".into(),
                    epoch: 0,
                };
                Batch::encode(&log, 0, &[(0, &b"plain"[..])]).unwrap()
            };
            assert_eq!(
                c.nodes[0].append(1, plain("plain")).await.status,
                AckStatus::Ok
            );
            assert!(c.nodes[0].append(1, plain("plain")).await.is_success());
            let other = Batch::encode(
                &LogId {
                    stream: "plain".into(),
                    writer: "w".into(),
                    epoch: 0,
                },
                0,
                &[(0, &b"other"[..])],
            )
            .unwrap();
            assert_eq!(
                c.nodes[0].append(1, other).await.status,
                AckStatus::Conflict
            );
            assert_eq!(
                ask(
                    &c,
                    0,
                    Control::Promise {
                        stream: "owned".into(),
                        epoch: 1
                    }
                )
                .await
                .3,
                None
            );
            assert_eq!(
                c.nodes[0].append(1, plain("owned")).await.status,
                AckStatus::Rejected
            );
            // (a repair with a peer down takes the error path of `follow_peers`, and an
            // unsettled node says it waits for that peer)
            let members: Vec<Member> = (0..3)
                .map(|i| Member {
                    id: i as u32,
                    domain: c.cfgs[i].domain.clone(),
                    addr: format!("tcp://{}", c.cfgs[i].listen_tcp.unwrap()),
                    group: None,
                })
                .collect();
            let rules = Rules {
                zones: false,
                scheme: PLACEMENT_SCHEME,
                target_copies: 3,
                copies: Default::default(),
                owned: Default::default(),
                groups: vec![],
                keys: Default::default(),
            };
            assert!(c.nodes[0].adopt_list(1, members, rules).await.unwrap());
            c.nodes[2].shutdown().await;
            let (_, errors) = c.nodes[0].repair_pass().await;
            assert!(!errors.is_empty(), "a down peer gave no repair error");
            match c
                .mc
                .control(
                    0,
                    &Control::Placement {
                        have: None,
                        last: None,
                    },
                )
                .await
                .unwrap()
            {
                ControlResp::Placement { waits, .. } => {
                    assert!(
                        waits.contains(&2),
                        "node 0 did not wait for node 2: {waits:?}"
                    )
                }
                r => panic!("{r:?}"),
            }
            for n in &c.nodes[..2] {
                n.shutdown().await;
            }
        });
    }

    /// Why (OwnedCopies `MC_owned_copies_fixed_need`): an owner kept the majority it read at its
    /// takeover. On three of five nodes it needs two; the copies raised to five, the two nodes
    /// the list adds took its next append with the first three down, and it was acknowledged
    /// on two of five: a newer owner promised by those three numbers over it. A majority of
    /// each list the nodes name is needed (the old three's too, until they settle).
    #[test]
    fn an_append_two_of_five_nodes_took_is_not_acknowledged_as_the_copies_grow() {
        runtime().block_on(async {
            let c = cluster_of(5, 3).await;
            let stream = "copies/raised";
            let on: Vec<u32> = (c.mc.nodes_of(stream, 0).await.unwrap().into_iter())
                .map(|n| n.1)
                .collect();
            assert_eq!(on.len(), 3);
            let added: Vec<usize> = (0..5).filter(|i| !on.contains(&(*i as u32))).collect();
            // (run by a node the list adds, which stays up)
            let mut o = Owner::takeover_on(c.mc.clone(), added[0], stream, 1)
                .await
                .unwrap();
            let p = Bytes::from_static(b"0");
            o.append(&[(0, &p)]).await.unwrap();
            let members: Vec<Member> = (0..5)
                .map(|i| Member {
                    id: i as u32,
                    domain: c.cfgs[i].domain.clone(),
                    addr: format!("tcp://{}", c.cfgs[i].listen_tcp.unwrap()),
                    group: None,
                })
                .collect();
            let five = Rules {
                zones: false,
                scheme: PLACEMENT_SCHEME,
                target_copies: 5,
                copies: Default::default(),
                owned: Default::default(),
                groups: vec![],
                keys: Default::default(),
            };
            for n in &c.nodes {
                assert!(
                    n.adopt_list(2, members.clone(), five.clone())
                        .await
                        .unwrap()
                );
            }
            // (all five up: the two added take the log, brought up by the owner's tell, and
            // are what one more append needs)
            o.append(&[(1, &p)]).await.unwrap();
            let look = Control::Owned {
                stream: stream.into(),
            };
            let end = std::time::Instant::now() + Duration::from_secs(10);
            for &i in &added {
                while ask(&c, i, look.clone()).await.2 < 2 {
                    assert!(std::time::Instant::now() < end, "node {i} never caught up");
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            for &i in &on {
                c.nodes[i as usize].shutdown().await;
            }
            let e = o.append(&[(2, &p)]).await;
            assert!(e.is_err(), "acknowledged on two of five: {e:?}");
            for i in added {
                c.nodes[i].shutdown().await;
            }
        });
    }
}

/// A plain writer's batch on one node alone, which a list then leaves out
/// (crates/models/src/owned_config.rs, OwnedConfig: `forget_refuses`, `follow_dropped`,
/// `meet_waits`).
mod model_owner_dropped {
    use super::*;
    use leader0_client::owned::Owner;

    fn plain(stream: &str) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 0,
        };
        Batch::encode(&log, 0, &[(0, &b"plain"[..])]).unwrap()
    }

    async fn reopen(c: &mut Cluster, i: usize) {
        c.nodes[i] = Node::open(c.cfgs[i].clone()).await.unwrap();
        c.nodes[i].spawn_listeners().await.unwrap();
    }

    /// Four nodes, a stream on three of them, `d` one of those, and the other nodes: a plain
    /// writer's batch of it acknowledged on `d` alone, the others down for it and back since.
    async fn batch_on_one() -> (Cluster, String, usize, Vec<usize>) {
        let mut c = cluster_of(4, 3).await;
        let stream = "dropped/s".to_string();
        let d = c.mc.nodes_of(&stream, 0).await.unwrap()[0].1 as usize;
        let rest: Vec<usize> = (0..4).filter(|&i| i != d).collect();
        c.nodes[d].repair_pass().await; // (it heard its peers: it may acknowledge)
        for &i in &rest {
            c.nodes[i].shutdown().await;
        }
        let ack = c.nodes[d].append(1, plain(&stream)).await;
        assert_eq!(ack.status, AckStatus::Ok);
        for &i in &rest {
            reopen(&mut c, i).await;
        }
        (c, stream, d, rest)
    }

    /// Node `i` goes by list `version`, of the nodes `on`.
    async fn adopt(c: &Cluster, i: usize, version: u64, on: &[usize]) {
        let members = (on.iter())
            .map(|&i| Member {
                id: i as u32,
                domain: c.cfgs[i].domain.clone(),
                addr: format!("tcp://{}", c.cfgs[i].listen_tcp.unwrap()),
                group: None,
            })
            .collect();
        let rules = Rules {
            zones: false,
            scheme: PLACEMENT_SCHEME,
            target_copies: 3,
            copies: Default::default(),
            owned: Default::default(),
            groups: vec![],
            keys: Default::default(),
        };
        assert!(
            c.nodes[i]
                .adopt_list(version, members, rules)
                .await
                .unwrap()
        );
    }

    /// `adopt`, by a list that owns `o/`.
    async fn adopt_owning(c: &Cluster, i: usize, version: u64, on: &[usize]) {
        let members = (on.iter()).map(|&i| Member {
            id: i as u32,
            domain: c.cfgs[i].domain.clone(),
            addr: format!("tcp://{}", c.cfgs[i].listen_tcp.unwrap()),
            group: None,
        });
        let rules = Rules {
            scheme: leader0_cluster::proto::PLACEMENT_SCHEME_OWNED,
            target_copies: 3,
            copies: Default::default(),
            owned: [("o/*".into(), true)].into(),
            groups: vec![],
            zones: false,
            keys: Default::default(),
        };
        let took = c.nodes[i].adopt_list(version, members.collect(), rules);
        assert!(took.await.unwrap());
    }

    async fn settled(c: &Cluster, i: usize) -> bool {
        match c
            .mc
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
            ControlResp::Placement { settled, .. } => settled,
            r => panic!("{r:?}"),
        }
    }

    async fn settle(c: &Cluster, on: &[usize]) {
        for _ in 0..40 {
            let mut all = true;
            for &i in on {
                c.nodes[i].repair_pass().await;
                c.nodes[i].hand_off().await;
                all &= settled(c, i).await;
            }
            if all {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{on:?} do not settle");
    }

    async fn claim(c: &Cluster, i: usize, stream: &str, epoch: u64) -> Result<(), String> {
        let o = Owner::takeover_on(c.mc.clone(), i, stream, epoch).await;
        o.map(drop).map_err(|e| format!("{e:#}"))
    }

    /// Why (OwnedConfig `MC_owned_config_down_forgotten`): a node the list leaves out while it
    /// is down holds no settle up, and what it took on its own copy no other node knows of. A
    /// claim by the list's nodes would then own the stream beside the acknowledged batch. They
    /// promise none till that node is back and heard; then the claim is refused as a writer's
    /// stream, and one no writer wrote is claimed, the node struck off.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_claim_waits_for_a_node_the_list_dropped_while_it_was_down() {
        let (mut c, stream, d, rest) = batch_on_one().await;
        c.nodes[d].shutdown().await;
        for &i in &rest {
            adopt(&c, i, 1, &rest).await;
        }
        settle(&c, &rest).await; // (`forget_dropped`: it does not wait for `d`)
        let e = claim(&c, rest[0], &stream, 1).await;
        assert!(
            e.is_err(),
            "claimed beside a batch acknowledged on node {d}"
        );
        let without = format!("leader0_settled_without{{node=\"{d}\"}} 1\n");
        assert!(c.nodes[rest[0]].local.metrics().contains(&without));
        // (refused before it is recorded: no fence shuts the writer out of its stream)
        let copy = c.nodes[rest[0]].local.owned.get(&stream).unwrap();
        assert_eq!(copy.fence, 0);
        // (what the nodes forgot is on disk, and a newer list keeps it)
        for &i in &rest {
            c.nodes[i].shutdown().await;
            reopen(&mut c, i).await;
        }
        settle(&c, &rest).await;
        for &i in &rest {
            adopt(&c, i, 2, &rest).await;
        }
        settle(&c, &rest).await;
        let e = claim(&c, rest[0], &stream, 2).await;
        assert!(e.is_err(), "claimed after a restart and a newer list");
        // `d` is back and asked, but has not handed off its batch yet; then it is gone again
        let without_d = |c: &Cluster| c.nodes[rest[0]].local.metrics().contains(&without);
        reopen(&mut c, d).await;
        c.nodes[d].repair_pass().await;
        c.nodes[rest[0]].repair_pass().await;
        assert!(without_d(&c), "met before it handed off");
        c.nodes[d].repair_pass().await;
        c.nodes[d].shutdown().await;
        c.nodes[rest[0]].repair_pass().await;
        assert!(without_d(&c), "met, down");
        // back, it hands off what it holds
        reopen(&mut c, d).await;
        settle(&c, &[d]).await;
        settle(&c, &rest).await;
        let e = claim(&c, rest[0], &stream, 3).await.unwrap_err();
        assert!(e.contains("writer"), "{e}");
        assert_eq!(claim(&c, rest[0], "dropped/new", 4).await, Ok(()));
        assert!(!c.nodes[rest[0]].local.metrics().contains(&without));
    }

    /// Why (OwnedSettle rule `forgot_most`): two of a stream's three nodes gave it an owner while
    /// the third was down, and are down as a list leaves them out. The third holds nothing of the
    /// stream and knows nothing of it, so settles: a claim it promised would number over the
    /// owner's event. It promises none till one of the two is back and has handed off its copy.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_settled_without_most_of_a_stream_s_nodes_promises_no_claim() {
        let mut c = cluster_of(3, 3).await;
        let stream = "o/most";
        for i in 0..3 {
            adopt_owning(&c, i, 1, &[0, 1, 2]).await;
        }
        settle(&c, &[0, 1, 2]).await;
        c.nodes[0].shutdown().await;
        let o = Owner::takeover_on(c.mc.clone(), 1, stream, 1).await;
        o.unwrap().append(&[(0, b"x")]).await.unwrap();
        // (opened again and not listening: the owner's node, still in this process, would bring
        // node 0 up to date as it is back)
        for i in [1, 2] {
            c.nodes[i].shutdown().await;
            c.nodes[i] = Node::open(c.cfgs[i].clone()).await.unwrap();
        }
        reopen(&mut c, 0).await;
        adopt_owning(&c, 0, 2, &[0]).await;
        settle(&c, &[0]).await;
        // (what it settled without is on disk)
        c.nodes[0].shutdown().await;
        reopen(&mut c, 0).await;
        c.nodes[0].repair_pass().await;
        let e = claim(&c, 0, stream, 2).await;
        assert!(e.is_err(), "claimed without the nodes of an owner's event");
        let promise = Control::Promise {
            stream: stream.into(),
            epoch: 2,
        };
        let ask = Bytes::from(serde_json::to_vec(&promise).unwrap());
        let ask = Frame::new(Kind::Control, 1, ask);
        let peer = leader0_cluster::node::Ident::Peer(1, 0);
        let e = c.nodes[0].local.handle(ask, peer).await.err();
        let said = format!("{:#}", e.unwrap());
        assert!(said.contains("2 of the 3 nodes"), "{said}");
        // (with one of the two back and what it held handed off, half of the three are heard)
        c.nodes[1].shutdown().await;
        reopen(&mut c, 1).await;
        adopt_owning(&c, 1, 2, &[0]).await;
        settle(&c, &[1, 0]).await;
        c.nodes[0].repair_pass().await;
        let o = Owner::takeover_on(c.mc.clone(), 0, stream, 3).await;
        assert_eq!(o.unwrap().len(), 1, "the owner's event");
    }

    /// Why (OwnedSettle rules `pull_meets`, `forgot_most`): two of a stream's three nodes are lost
    /// one after the other, each replaced before the next. Each settle heard enough of the nodes it
    /// left, so those that stay hold the owner's events: both lost counted together are most of the
    /// first list, and must keep no claim out.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nodes_replaced_one_after_the_other_keep_no_claim_out() {
        let mut c = cluster_of(5, 3).await;
        let stream = "o/replaced";
        for i in 0..5 {
            adopt_owning(&c, i, 1, &[0, 1, 2]).await;
        }
        settle(&c, &[0, 1, 2, 3, 4]).await;
        let o = Owner::takeover_on(c.mc.clone(), 0, stream, 1).await;
        o.unwrap().append(&[(0, b"x")]).await.unwrap();
        let (first, second): (&[usize], &[usize]) = (&[0, 2, 3, 4], &[0, 3, 4]);
        for (lost, version, on, up) in [(1, 2, [0, 2, 3], first), (2, 3, [0, 3, 4], second)] {
            c.nodes[lost].shutdown().await;
            for &i in up {
                adopt_owning(&c, i, version, &on).await;
            }
            settle(&c, up).await;
        }
        // (what each settle heard is on disk)
        c.nodes[0].shutdown().await;
        reopen(&mut c, 0).await;
        c.nodes[0].repair_pass().await;
        let o = Owner::takeover_on(c.mc.clone(), 0, stream, 2).await;
        assert_eq!(o.unwrap().len(), 1, "the owner's event");
        assert_eq!(claim(&c, 0, "o/new", 3).await, Ok(()));
    }

    /// Why (OwnedSettle rule `asks_owned`): one of a stream's three nodes is replaced, and of
    /// those that stay one was down for the stream's owner and the other holds its log, but no
    /// event: retention took them. The first, and the new node, follow no event of the stream. They
    /// hear of it as they settle, so a claim they alone promise goes on past the events, and is
    /// handed the checkpoint, which retention keeps.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_settles_hears_of_a_stream_whose_events_retention_took() {
        for ckpt in [false, true] {
            let mut c = cluster_of(4, 3).await;
            let stream = "o/trimmed";
            for i in 0..4 {
                adopt_owning(&c, i, 1, &[0, 1, 2]).await;
            }
            settle(&c, &[0, 1, 2, 3]).await;
            c.nodes[0].shutdown().await;
            let o = Owner::takeover_on(c.mc.clone(), 1, stream, 1).await;
            let mut o = o.unwrap();
            for _ in 0..3 {
                o.append(&[(0, b"x")]).await.unwrap();
            }
            let state = serde_json::json!({ "step": 3 });
            if ckpt {
                assert_eq!(o.checkpoint(3, state.clone()).await.unwrap(), 3);
            }
            o.told().await;
            drop(o);
            // (the owner's node starts again: it brings no node up to date any more)
            for i in [1, 2] {
                c.nodes[i].shutdown().await;
            }
            reopen(&mut c, 1).await;
            let store = &c.nodes[1].local.store;
            assert!(store.trim_stream(stream, Some(0), None, 0) > 0);
            reopen(&mut c, 0).await;
            for i in [0, 1, 3] {
                adopt_owning(&c, i, 2, &[0, 1, 3]).await;
            }
            settle(&c, &[0, 1, 3]).await;
            c.nodes[1].shutdown().await;
            let o = Owner::takeover_on(c.mc.clone(), 0, stream, 2).await;
            let o = o.unwrap();
            assert_eq!(
                o.len(),
                3 + ckpt as u64,
                "numbered over events, ckpt {ckpt}"
            );
            let kept = o.read_checkpoint().await.unwrap();
            assert_eq!(kept, ckpt.then_some((3, state)));
        }
    }

    /// Why (OwnedSettle rule `asks_owned`): a claim that failed leaves its promise on a node, and
    /// no owner's log. A node that joins and took that for an owned stream would wait for half of
    /// the nodes its config places it on, lost ones among them, and never settle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_promise_no_owner_followed_up_keeps_no_joining_node_from_settling() {
        let mut c = cluster_of(5, 3).await;
        // (its nodes by node 4's config, a list of all five, are the three gone or new to it)
        let all: Vec<(u32, &str)> = (c.cfgs.iter()).map(|c| (c.id, c.domain.as_str())).collect();
        let lost = |s: &String| {
            let on = leader0_cluster::placement::nodes_of(s, &all, 3);
            on.contains(&1) && on.contains(&2)
        };
        let stray = (0..).map(|i| format!("o/stray{i}")).find(lost).unwrap();
        // (it hears its peers have no fence for it to take, before there is one)
        c.nodes[4].repair_pass().await;
        c.nodes[4].shutdown().await;
        for i in 0..4 {
            adopt_owning(&c, i, 1, &[0, 1, 2]).await;
        }
        settle(&c, &[0, 1, 2, 3]).await;
        let promise = Control::Promise {
            stream: stray,
            epoch: 1,
        };
        let f = Frame::new(
            Kind::Control,
            1,
            serde_json::to_vec(&promise).unwrap().into(),
        );
        let peer = leader0_cluster::node::Ident::Peer(1, 0);
        c.nodes[0].local.handle(f, peer).await.unwrap();
        for i in 0..4 {
            adopt_owning(&c, i, 2, &[0, 1, 3]).await;
        }
        settle(&c, &[0, 1, 2, 3]).await;
        c.nodes[1].shutdown().await;
        c.nodes[2].shutdown().await;
        reopen(&mut c, 4).await;
        for i in [0, 3, 4] {
            adopt_owning(&c, i, 3, &[0, 3, 4]).await;
        }
        settle(&c, &[0, 3, 4]).await;
    }

    /// Why (OwnedConfig rule `forget_refuses`): a node struck off in memory alone would be
    /// forgotten again by a restart. One whose placement does not write strikes none: it says
    /// so, still names it, and after its restart meets the node that is back and writes it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_met_is_struck_off_only_once_that_is_written() {
        let (mut c, _, d, rest) = batch_on_one().await;
        c.nodes[d].shutdown().await;
        for &i in &rest {
            adopt(&c, i, 1, &rest).await;
        }
        settle(&c, &rest).await;
        reopen(&mut c, d).await;
        settle(&c, &[d]).await;
        let n = rest[0];
        let without = format!("leader0_settled_without{{node=\"{d}\"}} 1\n");
        let without_d = |c: &Cluster| c.nodes[n].local.metrics().contains(&without);
        assert!(without_d(&c), "met before it looked");
        c.nodes[n]
            .local
            .store
            .set_failpoint(Some("placement:write"));
        let (_, errors) = c.nodes[n].repair_pass().await;
        let said = |e: &String| e.contains("a node it settled without");
        assert!(errors.iter().any(said), "{errors:?}");
        assert!(without_d(&c), "struck off, not written");
        c.nodes[n].shutdown().await;
        reopen(&mut c, n).await;
        assert!(without_d(&c), "forgotten by the restart");
        // (`d` asks the node, which then asks it: again if its link to it had not closed yet)
        let end = std::time::Instant::now() + PATIENCE;
        while without_d(&c) {
            assert!(std::time::Instant::now() < end, "not met once it writes");
            c.nodes[d].repair_pass().await;
            c.nodes[n].repair_pass().await;
        }
    }

    /// Why (OwnedWriter rule `owned_log`): an owner's log on any one of the stream's nodes says
    /// every node promised its claim, the one forgotten too, so no writer's batch is on it. The
    /// log may be on a majority alone, and the node forgotten one of them: a takeover that
    /// those left without it refused would wait for a dead node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_takeover_needs_no_forgotten_node_where_one_node_left_holds_the_owner_s_log() {
        let c = cluster_of(4, 3).await;
        let stream = "dropped/owned";
        let on = c.mc.nodes_of(stream, 0).await.unwrap();
        let on: Vec<usize> = on.iter().map(|n| n.1 as usize).collect();
        let (d, holder) = (on[0], on[1]);
        // (given its list once, as docs/runbooks/replace-a-node.md, 4, has it: a node that holds
        // nothing yet is else taken for one on an empty disk)
        for i in 0..4 {
            adopt(&c, i, 1, &[0, 1, 2, 3]).await;
        }
        settle(&c, &[0, 1, 2, 3]).await;
        for i in [d, holder] {
            let own = Control::Own {
                stream: stream.into(),
                epoch: 1,
                log: vec![(1, 0)],
                batch: None,
                gone: 0,
                acked: 0,
                ckpt: None,
                handed: false,
            };
            assert_eq!(ask(&c, i, own).await.3, None);
        }
        c.nodes[d].shutdown().await;
        let rest: Vec<usize> = (0..4).filter(|&i| i != d).collect();
        for &i in &rest {
            adopt(&c, i, 2, &rest).await;
        }
        settle(&c, &rest).await;
        assert_eq!(claim(&c, holder, stream, 2).await, Ok(()));
    }

    /// Why (Placement rule `settle_waits`): a node the list drops may have moved between two
    /// lists. It answers at its later address alone, still by the older list, and serves
    /// readers by it: a settle that asked only its first address would take it for down.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_settle_waits_for_a_dropped_node_that_answers_at_its_later_address() {
        let mut c = cluster_of(3, 3).await;
        let (_held, gone) = leader0_node::test_util::reserve();
        c.nodes[0].shutdown().await;
        let old = c.cfgs[0].peers.iter_mut().find(|p| p.id == 2).unwrap();
        old.addr = format!("tcp://{gone}");
        reopen(&mut c, 0).await;
        for i in 0..3 {
            adopt(&c, i, 2, &[0, 1, 2]).await;
        }
        for i in 0..2 {
            adopt(&c, i, 3, &[0, 1]).await;
        }
        for _ in 0..2 {
            c.nodes[0].repair_pass().await;
            c.nodes[0].hand_off().await;
        }
        assert!(!settled(&c, 0).await, "node 2 answers, by list 2");
        adopt(&c, 2, 3, &[0, 1]).await;
        settle(&c, &[0]).await;
        assert!(
            !c.nodes[0]
                .local
                .metrics()
                .contains("leader0_settled_without{")
        );
    }

    /// Why (OwnedConfig `Meet`): each node forgotten is met on its own. One back with a log
    /// that does not read is not, and keeps no other from being struck off.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_back_with_a_damaged_log_keeps_no_other_from_being_met() {
        let mut c = cluster_of(5, 3).await;
        let rest = [0, 1, 2];
        for d in [3, 4] {
            c.nodes[d].repair_pass().await;
        }
        for i in rest {
            c.nodes[i].shutdown().await;
        }
        for d in [3, 4] {
            fill(&c, d).await;
        }
        for d in [3, 4] {
            c.nodes[d].shutdown().await;
        }
        for i in rest {
            reopen(&mut c, i).await;
        }
        for i in rest {
            adopt(&c, i, 1, &rest).await;
        }
        settle(&c, &rest).await;
        for d in [3, 4] {
            reopen(&mut c, d).await;
        }
        settle(&c, &[3, 4]).await;
        damage(&c, 3).await;
        for i in rest {
            c.nodes[i].repair_pass().await;
        }
        let m = c.nodes[0].local.metrics();
        let without = |d: u32| m.contains(&format!("leader0_settled_without{{node=\"{d}\"}} 1\n"));
        assert!(without(3), "met, its log not followed");
        assert!(!without(4), "node 3 keeps node 4 from being met");
    }

    /// Why (OwnedConfig rule `follow_dropped`): a node the list leaves out that answers, and
    /// whose log cannot be followed, may hold a batch no other has: the settle waits for it, and
    /// names it. Stopped, it holds no settle up, and is recorded.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_settle_waits_for_a_leaving_node_whose_log_does_not_read_till_it_is_stopped() {
        let c = cluster_of(4, 3).await;
        for i in 0..4 {
            c.nodes[i].repair_pass().await;
        }
        fill(&c, 3).await;
        damage(&c, 3).await;
        for i in 0..4 {
            adopt(&c, i, 1, &[0, 1, 2]).await;
        }
        for _ in 0..2 {
            for i in 0..3 {
                c.nodes[i].repair_pass().await;
                c.nodes[i].hand_off().await;
            }
        }
        assert!(!settled(&c, 0).await, "node 3's log was not followed");
        let m = c.nodes[0].local.metrics();
        assert!(
            m.contains("leader0_settle_waits_for{node=\"3\"} 1\n"),
            "{m}"
        );
        c.nodes[3].shutdown().await;
        settle(&c, &[0, 1, 2]).await;
        let m = c.nodes[0].local.metrics();
        assert!(m.contains("leader0_settled_without{node=\"3\"} 1\n"));
    }

    /// Batches of a stream of the nodes' own (on every node) at node `d`, past two segments' ends:
    /// the second waits for the first's index, which is then read from the disk.
    async fn fill(c: &Cluster, d: usize) {
        for epoch in 0..7 {
            let log = LogId {
                stream: "__damaged/s".into(),
                writer: "w".into(),
                epoch,
            };
            let b = Batch::encode(&log, 0, &[(0, &vec![7; 300_000][..])]).unwrap();
            assert_eq!(c.nodes[d].append(1, b).await.status, AckStatus::Ok);
        }
    }

    /// Node `i`'s segments' indexes, overwritten in place, once a sealed segment's is written: a
    /// thread of the log's own writes it after the segment's last append is acknowledged.
    async fn damage(c: &Cluster, i: usize) {
        use std::os::unix::fs::FileExt;
        let end = std::time::Instant::now() + PATIENCE;
        let indexes = loop {
            let of = |x: &str| -> Vec<std::path::PathBuf> {
                let dir = std::fs::read_dir(c.cfgs[i].data_dir.join("log")).unwrap();
                (dir.map(|e| e.unwrap().path()))
                    .filter(|p| p.extension().is_some_and(|e| e == x))
                    .collect()
            };
            match (of("tmp"), of("idx")) {
                (writing, done) if writing.is_empty() && !done.is_empty() => break done,
                _ => assert!(std::time::Instant::now() < end, "node {i} has no index"),
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        for p in indexes {
            let len = p.metadata().unwrap().len();
            let f = std::fs::File::options().write(true).open(&p).unwrap();
            f.write_all_at(&vec![0xff; len as usize], 0).unwrap();
        }
    }

    /// Why (OwnedConfig `MC_owned_config_dropped_unfollowed`): a node the list leaves out that
    /// answers has gone by the list, and hands its batches off at its own time. The list's nodes
    /// follow it before they settle: else a claim between the two misses its batch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_claim_meets_a_batch_on_a_node_the_list_dropped_before_it_hands_it_off() {
        let (c, stream, d, rest) = batch_on_one().await;
        for i in 0..4 {
            adopt(&c, i, 1, &rest).await;
        }
        settle(&c, &rest).await;
        assert!(!settled(&c, d).await, "node {d} handed off already");
        let e = claim(&c, rest[0], &stream, 1).await;
        assert!(
            e.as_ref().is_err_and(|e| e.contains("writer")),
            "node {d}'s batch: {e:?}"
        );
    }

    /// Why (OwnedConfig rule `settle_hears`, `MC_owned_config_skip_settled_unheard`): a stream
    /// goes from `a` and `b` to `b` and `d` and back, and `a` goes from the first list straight to
    /// the third. It knows nothing of the one between, so its acknowledgement asks for none of
    /// that list's nodes. Were `b` and `d` to settle by that list, a claim they alone promise
    /// would own the stream beside a plain write `a` acknowledged. As they settle they hear `a`,
    /// and go by its list.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn no_node_settles_by_a_list_another_node_skipped() {
        let c = cluster_of(3, 2).await;
        let (a, b, d) = (0, 1, 2);
        for i in [a, b, d] {
            adopt(&c, i, 1, &[a, b]).await;
        }
        settle(&c, &[a, b, d]).await;
        for i in [b, d] {
            adopt(&c, i, 2, &[b, d]).await;
        }
        c.nodes[b].repair_pass().await; // (`a` is on no newer list yet)
        adopt(&c, a, 3, &[a, b]).await;
        for i in [b, d] {
            c.nodes[i].hand_off().await;
            let by = c.nodes[i].placement().0;
            assert!(
                by == 3 || !settled(&c, i).await,
                "node {i} settled by list {by}"
            );
        }
        settle(&c, &[b, d]).await;
        let stream = "dropped/skipped";
        assert_eq!(claim(&c, b, stream, 1).await, Ok(()));
        let ack = c.nodes[a].append(1, plain(stream)).await;
        assert_ne!(ack.status, AckStatus::Ok, "acknowledged beside an owner");
    }
}

/// An owned stream's copies shrink, and the nodes that stay name an older owner's log than the
/// nodes that leave do (crates/models/src/owned_config.rs, `CODE`; crates/models/src/owned_settle.rs).
mod model_owner_shrunk {
    use super::*;
    use leader0_client::owned::Owner;

    /// Five nodes, a stream on all five, and those nodes in the order the lists name them: the
    /// first `n` are its nodes at `n` copies. Owner 1's event is on every node.
    async fn five(stream: &str) -> (Cluster, Vec<usize>) {
        let c = cluster_of(5, 5).await;
        let on = c.mc.nodes_of(stream, 0).await.unwrap();
        let on: Vec<usize> = on.iter().map(|n| n.1 as usize).collect();
        assert_eq!(on.len(), 5);
        // (an operator's list: to a node on its config's alone every stream is new, `gained`)
        place(&c, 1, 5).await;
        settle(&c, &on).await;
        for &i in &on {
            promise(&c, i, stream, 1).await;
        }
        write(&c, &on, stream, 1, &[(1, 0)], 0).await;
        (c, on)
    }

    async fn promise(c: &Cluster, i: usize, stream: &str, epoch: u64) {
        let stream = stream.into();
        let said = ask(c, i, Control::Promise { stream, epoch }).await;
        assert_eq!(said.3, None, "node {i}'s promise");
    }

    /// The owner of `epoch`, whose log is `log`, writes its event `seq` to the nodes `to`: each
    /// takes the log and holds it past the event.
    async fn write(
        c: &Cluster,
        to: &[usize],
        stream: &str,
        epoch: u64,
        log: &[(u64, u64)],
        seq: u64,
    ) {
        for &i in to {
            let own = Control::Own {
                stream: stream.into(),
                epoch,
                log: log.to_vec(),
                batch: Some(batch(stream, epoch, seq).to_vec()),
                gone: 0,
                acked: 0,
                ckpt: None,
                handed: false,
            };
            let (_, _, held, refused) = ask(c, i, own).await;
            assert_eq!((held, refused), (seq + 1, None), "node {i}");
        }
    }

    /// Owner 2 takes the stream over and has its event acknowledged, on the nodes `to` alone.
    async fn second_owner(c: &Cluster, to: &[usize], stream: &str) {
        for &i in to {
            promise(c, i, stream, 2).await;
        }
        write(c, to, stream, 2, &[(1, 0), (2, 1)], 1).await;
    }

    /// Every node goes by list `version`, of all five, which places a stream on `copies` of
    /// them; `adopt`, node `i` alone.
    async fn place(c: &Cluster, version: u64, copies: u8) {
        for i in 0..5 {
            adopt(c, i, version, copies).await;
        }
    }

    async fn adopt(c: &Cluster, i: usize, version: u64, copies: u8) {
        let members: Vec<Member> = (0..5)
            .map(|i| Member {
                group: None,
                id: i as u32,
                domain: c.cfgs[i].domain.clone(),
                addr: format!("tcp://{}", c.cfgs[i].listen_tcp.unwrap()),
            })
            .collect();
        let rules = Rules {
            zones: false,
            groups: vec![],
            scheme: PLACEMENT_SCHEME,
            target_copies: copies,
            copies: Default::default(),
            owned: Default::default(),
            keys: Default::default(),
        };
        let took = c.nodes[i].adopt_list(version, members, rules).await;
        assert!(took.unwrap());
    }

    async fn settle(c: &Cluster, on: &[usize]) {
        for &i in on {
            let (_, errors) = c.nodes[i].repair_pass().await;
            assert!(errors.is_empty(), "node {i}: {errors:?}");
            let (_, errors) = c.nodes[i].hand_off().await;
            assert!(errors.is_empty(), "node {i}: {errors:?}");
            match c
                .mc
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
                ControlResp::Placement { settled: true, .. } => {}
                r => panic!("node {i} has not settled: {r:?}"),
            }
        }
    }

    /// The next owner, through node `i`, holds both events.
    async fn takes_both(c: &Cluster, i: usize, stream: &str) {
        let o = Owner::takeover_on(c.mc.clone(), i, stream, 9).await;
        let len = o.unwrap().len();
        assert_eq!(len, 2, "the new owner lost the acknowledged event");
    }

    /// Why (OwnedConfig `MC_owned_config_copies_unpulled`): copies 5 to 3, the newest owner's
    /// log on the two nodes that leave and on one that stays. The two others follow its batch
    /// as they settle; if their copies still name the older owner's log, they hold none of
    /// it, and a takeover from them numbers over an acknowledged event.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_stays_takes_the_owner_s_log_as_it_settles() {
        let stream = "shrunk/stays";
        let (c, on) = five(stream).await;
        second_owner(&c, &on[2..], stream).await;
        place(&c, 2, 3).await;
        settle(&c, &on[..3]).await;
        c.nodes[on[2]].shutdown().await;
        takes_both(&c, on[0], stream).await;
    }

    /// Why (OwnedSettle rule `fresh_pull`): the newest owner may take the stream over after a
    /// node's repair pass and before every node goes by the list. A copy taken in that pass
    /// says nothing of it, and nothing takes it again once the node settled.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_settle_takes_the_log_of_an_owner_that_came_after_its_repair_pass() {
        let stream = "shrunk/late";
        let (c, on) = five(stream).await;
        for &i in &on[..2] {
            adopt(&c, i, 2, 3).await;
            c.nodes[i].repair_pass().await;
        }
        second_owner(&c, &on[2..], stream).await;
        for &i in &on[2..] {
            adopt(&c, i, 2, 3).await;
        }
        for &i in &on[..2] {
            let (_, errors) = c.nodes[i].hand_off().await;
            assert!(errors.is_empty(), "node {i}: {errors:?}");
        }
        settle(&c, &on[2..3]).await;
        c.nodes[on[2]].shutdown().await;
        takes_both(&c, on[0], stream).await;
    }

    /// Why (OwnedSettle rule `under_fence`): a claim that got no majority leaves its fence on
    /// the nodes that promised it. The newest owner's log is older than that fence, and a node
    /// that refused it for that would settle on the log before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_fenced_by_a_claim_that_failed_takes_the_owner_s_log_as_it_settles() {
        let stream = "shrunk/fenced";
        let (c, on) = five(stream).await;
        second_owner(&c, &on[2..], stream).await;
        for &i in &on[..2] {
            promise(&c, i, stream, 3).await;
        }
        place(&c, 2, 3).await;
        settle(&c, &on[..3]).await;
        for &i in &on[..2] {
            let fence = c.nodes[i].local.owned.get(stream).unwrap().fence;
            assert_eq!(fence, 3, "node {i} forgot its promise");
        }
        c.nodes[on[2]].shutdown().await;
        takes_both(&c, on[0], stream).await;
    }

    /// Why (rule `under_fence`): the two nodes that stay have the newest owner's log but missed
    /// its last events, which retention then took everywhere, and a claim that failed fenced
    /// them. The copy they take as they settle is of the log they have, and says how far it was
    /// held: refused for the fence, they hold it only to where they missed, and a takeover from
    /// them numbers over acknowledged events.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fenced_node_takes_how_far_its_own_log_was_held() {
        let stream = "shrunk/trimmed";
        let (c, on) = five(stream).await;
        second_owner(&c, &on, stream).await;
        let log = [(1, 0), (2, 1)];
        write(&c, &on[2..], stream, 2, &log, 2).await;
        for &i in &on[2..] {
            // (the owner's next request tells them it was acknowledged)
            let own = Control::Own {
                stream: stream.into(),
                epoch: 2,
                log: log.to_vec(),
                batch: None,
                gone: 0,
                acked: 3,
                ckpt: None,
                handed: false,
            };
            assert_eq!(ask(&c, i, own).await.3, None);
            let store = &c.nodes[i].local.store;
            assert!(store.trim_stream(stream, Some(0), None, 0) > 0);
        }
        for &i in &on[..2] {
            promise(&c, i, stream, 3).await;
        }
        place(&c, 2, 3).await;
        settle(&c, &on[..3]).await;
        c.nodes[on[2]].shutdown().await;
        let o = Owner::takeover_on(c.mc.clone(), on[0], stream, 9).await;
        assert_eq!(o.unwrap().len(), 3, "the new owner numbers over an event");
    }

    /// Why (OwnedSettle rule `asks_unheld`): the two nodes that stay promised the stream's owner
    /// and hold none of its events. They ask for its copies as they settle, as for a stream they
    /// hold some of: with too few of its earlier nodes up they wait, and with enough they have
    /// its event.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_holds_no_event_of_a_stream_asks_for_its_copies_as_it_settles() {
        // (`config`: the nodes go by their config's list till the one that lowers the copies)
        for (up, settled, config) in [
            (2, false, false),
            (3, true, false),
            (2, false, true),
            (3, true, true),
        ] {
            let c = cluster_of(5, 5).await;
            let stream = "shrunk/unheld";
            let on = c.mc.nodes_of(stream, 0).await.unwrap();
            let on: Vec<usize> = on.iter().map(|n| n.1 as usize).collect();
            if !config {
                place(&c, 1, 5).await;
                settle(&c, &on).await;
            }
            for &i in &on {
                promise(&c, i, stream, 1).await;
            }
            write(&c, &on[2..], stream, 1, &[(1, 0)], 0).await;
            for &i in &on[up..] {
                c.nodes[i].shutdown().await;
            }
            stay(&c, &on[..up], &on[..2]).await;
            for &i in &on[..2] {
                let is = settles(&c, i).await;
                assert_eq!(is, settled, "node {i}, {up} of 5 nodes up, {config}");
            }
            if settled {
                let o = Owner::takeover_on(c.mc.clone(), on[0], stream, 9).await;
                assert_eq!(o.unwrap().len(), 1);
            }
        }
    }

    /// The nodes `up` go by list 2, of the nodes `on` alone, each stream on all of them; those
    /// repair and hand off.
    async fn stay(c: &Cluster, up: &[usize], on: &[usize]) {
        let members = on.iter().map(|&i| Member {
            group: None,
            id: i as u32,
            domain: c.cfgs[i].domain.clone(),
            addr: format!("tcp://{}", c.cfgs[i].listen_tcp.unwrap()),
        });
        let members: Vec<Member> = members.collect();
        let rules = Rules {
            zones: false,
            groups: Default::default(),
            scheme: PLACEMENT_SCHEME,
            target_copies: on.len() as u8,
            copies: Default::default(),
            owned: Default::default(),
            keys: Default::default(),
        };
        for &i in up {
            let took = c.nodes[i].adopt_list(2, members.clone(), rules.clone());
            assert!(took.await.unwrap());
        }
        for &i in on.iter().chain(on) {
            c.nodes[i].repair_pass().await;
            c.nodes[i].hand_off().await;
        }
    }

    async fn settles(c: &Cluster, i: usize) -> bool {
        match c
            .mc
            .control(
                i,
                &Control::Placement {
                    have: None,
                    last: None,
                },
            )
            .await
        {
            Ok(ControlResp::Placement { settled, .. }) => settled,
            r => panic!("{r:?}"),
        }
    }

    /// Why: a fence no claim lifts holds up no settle. The nodes go by their config's list. One
    /// is lost and a list leaves it out: each node that stays promised the stream, so it counts
    /// itself among its earlier nodes, and with the other that is enough.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fence_that_holds_no_event_does_not_keep_a_node_from_settling() {
        let c = cluster_of(3, 3).await;
        for i in [0, 1] {
            promise(&c, i, "shrunk/failed-claim", 1).await;
        }
        c.nodes[2].shutdown().await;
        stay(&c, &[0, 1], &[0, 1]).await;
        for i in [0, 1] {
            assert!(settles(&c, i).await, "node {i}");
        }
    }

    /// Why (OwnedSettle rule `under_fence`): the newest owner's log on the nodes that leave
    /// alone, which hand it off and give the stream up before the two that stay settle. Those
    /// are fenced by a claim that failed. If they refused the copy handed to them, the giver
    /// would take that for a newer copy, and drop the last ones of the log.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_leaves_keeps_the_owner_s_log_till_a_fenced_node_has_it() {
        let stream = "shrunk/given-up";
        let (c, on) = five(stream).await;
        second_owner(&c, &on[2..], stream).await;
        for &i in &on[..2] {
            promise(&c, i, stream, 3).await;
        }
        place(&c, 2, 2).await;
        for &i in &on[2..] {
            c.nodes[i].repair_pass().await;
            c.nodes[i].hand_off().await;
        }
        settle(&c, &on[..2]).await;
        settle(&c, &on[2..]).await; // (and then they give it up)
        for &i in &on[2..] {
            let copy = c.nodes[i].local.owned.get(stream).unwrap();
            assert!(copy.log.is_empty(), "node {i} still holds {copy:?}");
        }
        takes_both(&c, on[0], stream).await;
    }

    /// Why (OwnedSettle rule `older_marks`, `MC_owned_settle_dies_older_refused_ckpt`): an owner
    /// that died in its takeover left its log, with no event, on the one node that stays, which
    /// the owner before it never told of its checkpoint. That log ranks newest, and the copies
    /// the node asks for name the older: refused whole, the next owner is handed no checkpoint.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_an_owner_died_at_takes_the_checkpoint_of_the_owner_before() {
        let stream = "shrunk/died";
        let (c, on) = five(stream).await;
        let own = |epoch, log: &[(u64, u64)], acked, ckpt| Control::Own {
            stream: stream.into(),
            epoch,
            log: log.to_vec(),
            batch: None,
            gone: 0,
            acked,
            ckpt,
            handed: false,
        };
        for &i in &on[1..] {
            assert_eq!(ask(&c, i, own(1, &[(1, 0)], 1, Some(0))).await.3, None);
        }
        promise(&c, on[0], stream, 2).await;
        let died = own(2, &[(1, 0), (2, 1)], 0, None);
        assert_eq!(ask(&c, on[0], died).await.3, None);
        place(&c, 2, 1).await;
        settle(&c, &on[..1]).await;
        let copy = c.nodes[on[0]].local.owned.get(stream).unwrap();
        assert_eq!((copy.acked, copy.ckpt), (1, Some(0)));
    }

    /// A stream on `a` and `b`, then on `d`, whose owner's second event is acknowledged there with
    /// `a` down; then on `a` alone. `a` is back with `d` and `b` stopped, and has none of the last
    /// two lists yet.
    async fn skipped(stream: &str) -> Cluster {
        let mut c = cluster_of(3, 2).await;
        let (a, b, d) = (0, 1, 2);
        for i in 0..3 {
            on_nodes(&c, i, 1, &[a, b], 2).await;
        }
        settle(&c, &[a, b, d]).await;
        for i in [a, b] {
            promise(&c, i, stream, 1).await;
        }
        write(&c, &[a, b], stream, 1, &[(1, 0)], 0).await;
        c.nodes[a].shutdown().await;
        for i in [b, d] {
            on_nodes(&c, i, 2, &[d], 2).await;
        }
        for i in [d, b, d, b] {
            c.nodes[i].repair_pass().await;
            c.nodes[i].hand_off().await;
        }
        promise(&c, d, stream, 2).await;
        write(&c, &[d], stream, 2, &[(1, 0), (2, 1)], 1).await;
        c.nodes[d].shutdown().await;
        c.nodes[b].shutdown().await;
        reopen(&mut c, a).await;
        c
    }

    async fn reopen(c: &mut Cluster, i: usize) {
        c.nodes[i] = Node::open(c.cfgs[i].clone()).await.unwrap();
        c.nodes[i].spawn_listeners().await.unwrap();
    }

    /// `a` settles only once `d`, which holds the last owner's log, hands it over.
    async fn waits_for_d(mut c: Cluster, stream: &str) {
        let (a, d) = (0, 2);
        for _ in 0..3 {
            c.nodes[a].repair_pass().await;
            c.nodes[a].hand_off().await;
        }
        let said =
            c.mc.control(
                a,
                &Control::Placement {
                    have: None,
                    last: None,
                },
            )
            .await
            .unwrap();
        let settled = matches!(said, ControlResp::Placement { settled: true, .. });
        assert!(!settled, "settled without the nodes of the list it skipped");
        // (on disk: a restart waits for them too)
        c.nodes[a].shutdown().await;
        reopen(&mut c, a).await;
        c.nodes[a].repair_pass().await;
        c.nodes[a].hand_off().await;
        reopen(&mut c, d).await;
        on_nodes(&c, d, 3, &[a], 1).await;
        for i in [a, d, a, d, a] {
            c.nodes[i].repair_pass().await;
            c.nodes[i].hand_off().await;
        }
        takes_both(&c, a, stream).await;
    }

    /// Why (OwnedConfig rule `skip_learns`, `MC_owned_config_skip_unlearned`): `a` asks the nodes
    /// of the lists it knows, and `b` let the stream go. If it settles without `d`, the next owner
    /// numbers over an acknowledged event. The list it is given names the one before it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_waits_for_the_nodes_of_a_list_it_skipped() {
        let stream = "shrunk/skipped";
        let c = skipped(stream).await;
        let (list, before) = (listed(&c, 3, &[0], 1), listed(&c, 2, &[2], 2));
        let place = Control::Place {
            version: list.version,
            nodes: list.nodes,
            rules: list.rules,
            before: Some(Box::new(before)),
        };
        let took = c.mc.control(0, &place).await.unwrap();
        assert!(matches!(took, ControlResp::Placed { adopted: true }));
        waits_for_d(c, stream).await;
    }

    /// Why (the same): given the list by one that knows of none before it, `a` hears of the one it
    /// skipped from a peer that went by it, as it follows that peer's log to settle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_learns_from_a_peer_of_a_list_it_skipped() {
        let stream = "shrunk/heard";
        let mut c = skipped(stream).await;
        on_nodes(&c, 0, 3, &[0], 1).await;
        reopen(&mut c, 1).await;
        on_nodes(&c, 1, 3, &[0], 1).await;
        waits_for_d(c, stream).await;
    }

    /// Why (the review of `skip_learns`): a node started on an empty disk goes from its config's
    /// list to the cluster's, as one does that was down for every list between. Every node settled
    /// since the list before, and its nodes are gone for good: waiting for them, it would never
    /// settle, and refuse every claim.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_emptied_after_a_move_waits_for_no_node_of_the_list_before() {
        let stream = "shrunk/emptied";
        let mut c = cluster_of(4, 2).await;
        let (old, new) = ([0, 1], [2, 3]);
        for i in 0..4 {
            on_nodes(&c, i, 1, &old, 2).await;
        }
        settle(&c, &[0, 1, 2, 3]).await;
        for i in old {
            promise(&c, i, stream, 1).await;
        }
        write(&c, &old, stream, 1, &[(1, 0)], 0).await;
        for i in 0..4 {
            on_nodes(&c, i, 2, &new, 2).await;
        }
        for _ in 0..3 {
            settle(&c, &[2, 3, 0, 1]).await;
        }
        for i in old {
            c.nodes[i].shutdown().await;
        }
        // (its disk replaced, its config the nodes there are: docs/runbooks/replace-a-node.md, 4)
        c.nodes[2].shutdown().await;
        let dir = c.cfgs[2].data_dir.with_extension("new");
        c.cfgs[2].data_dir = dir;
        c.cfgs[2].peers.retain(|p| p.id == 3);
        reopen(&mut c, 2).await;
        for _ in 0..4 {
            c.nodes[2].repair_pass().await;
            c.nodes[2].hand_off().await;
        }
        let said =
            c.mc.control(
                2,
                &Control::Placement {
                    have: None,
                    last: None,
                },
            )
            .await
            .unwrap();
        let settled = matches!(
            said,
            ControlResp::Placement {
                version: 2,
                settled: true,
                ..
            }
        );
        assert!(settled, "waits for a node gone for good: {said:?}");
        let m = c.nodes[2].local.metrics();
        assert!(!m.contains("leader0_settled_without{"), "{m}");
    }

    /// The owner of `log` tells node `i` that `acked` of it is acknowledged.
    async fn told_acked(c: &Cluster, i: usize, stream: &str, log: &[(u64, u64)], acked: u64) {
        let told = Control::Own {
            stream: stream.into(),
            epoch: log.last().unwrap().0,
            log: log.to_vec(),
            batch: None,
            gone: 0,
            acked,
            ckpt: None,
            handed: false,
        };
        assert_eq!(ask(c, i, told).await.3, None);
    }

    /// `told`, and retention took the log's events since.
    async fn trimmed(c: &Cluster, i: usize, stream: &str, log: &[(u64, u64)], acked: u64) {
        told_acked(c, i, stream, log, acked).await;
        let store = &c.nodes[i].local.store;
        assert!(store.trim_stream(stream, Some(0), None, 0) > 0);
    }

    /// Why (OwnedSettle rule `asks_owned`, `MC_owned_settle_trims_older_handed`): retention took every
    /// event, so repair brings two nodes new
    /// to the stream nothing of it, and one that leaves has an older owner's log. Did they not ask the
    /// others for the stream's as they settle, they would go by that one, and the next owner, with the
    /// node that stays down, number over an acknowledged event.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_older_owner_s_log_handed_on_is_not_the_newest_to_nodes_new_to_a_stream() {
        let stream = "shrunk/leaver";
        let c = cluster_of(5, 3).await;
        for i in 0..5 {
            on_nodes(&c, i, 1, &[0, 1, 2], 3).await;
        }
        settle(&c, &[0, 1, 2, 3, 4]).await;
        let (a, l, m) = (0, 1, 2);
        for i in [a, l, m] {
            promise(&c, i, stream, 1).await;
        }
        write(&c, &[a, l, m], stream, 1, &[(1, 0)], 0).await;
        for i in [a, m] {
            promise(&c, i, stream, 2).await;
        }
        let log = [(1, 0), (2, 1)];
        write(&c, &[a, m], stream, 2, &log, 1).await;
        for i in [a, m] {
            trimmed(&c, i, stream, &log, 2).await;
        }
        trimmed(&c, l, stream, &log[..1], 1).await;
        for i in 0..5 {
            on_nodes(&c, i, 2, &[a, 3, 4], 3).await;
        }
        for i in 0..5 {
            c.nodes[i].repair_pass().await;
        }
        settle(&c, &[3, 4]).await;
        let (_, errors) = c.nodes[l].hand_off().await;
        assert!(errors.is_empty(), "{errors:?}");
        c.nodes[a].shutdown().await;
        let next = Owner::takeover_on(c.mc.clone(), 3, stream, 9).await;
        let len = next.map(|o| o.len()).map_err(|e| format!("{e:#}"));
        assert!(!matches!(len, Ok(..=1)), "numbers over event 1: {len:?}");
    }

    /// Why (OwnedSettle rule `emptied_waits`, `MC_owned_settle_emptied_counts`): a node of the list
    /// before that lost its disk holds nothing, and says nothing of what the list's nodes held. The
    /// node that stays waits for the third, which has the newest owner's log.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_started_on_an_empty_disk_is_no_word_of_what_it_held() {
        no_word("shrunk/no-word", false).await;
    }

    /// Why (the same): the list it came to is the first the cluster was given, so it knows of none
    /// before it. It is no more a witness of that list for it, once another drops it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_emptied_under_the_cluster_s_first_list_is_no_word_of_it() {
        no_word("shrunk/first-list", true).await;
    }

    /// Node 1 lost its disk, and came back as the cluster went by list 1 (`first`), or by 2.
    async fn no_word(stream: &str, first: bool) {
        let mut c = cluster_of(3, 3).await;
        for i in 0..3 {
            on_nodes(&c, i, 1, &[0, 1, 2], 3).await;
        }
        settle(&c, &[0, 1, 2]).await;
        for i in 0..3 {
            promise(&c, i, stream, 1).await;
        }
        write(&c, &[0, 1, 2], stream, 1, &[(1, 0)], 0).await;
        second_owner(&c, &[1, 2], stream).await;
        c.nodes[1].shutdown().await;
        c.nodes[2].shutdown().await;
        if !first {
            on_nodes(&c, 0, 2, &[0], 1).await;
        }
        c.cfgs[1].data_dir = c.cfgs[1].data_dir.with_extension("new");
        reopen(&mut c, 1).await;
        c.nodes[1].repair_pass().await;
        if first {
            on_nodes(&c, 0, 2, &[0], 1).await;
        }
        for i in [1, 0, 1, 0, 1, 0] {
            c.nodes[i].repair_pass().await;
            c.nodes[i].hand_off().await;
        }
        assert!(!settles(&c, 0).await, "settled without the log");
        reopen(&mut c, 2).await;
        for i in [2, 1, 0, 2, 1, 0] {
            c.nodes[i].repair_pass().await;
            c.nodes[i].hand_off().await;
        }
        takes_both(&c, 0, stream).await;
    }

    /// Why (OwnedSettle rule `emptied_waits`): a node emptied under a list settled under a later one,
    /// which places the stream elsewhere: it took nothing of the stream, and is still no witness of
    /// the list it was emptied under. The others wait for the node that has the newest owner's log.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_settled_off_a_stream_is_no_word_of_what_it_held() {
        let stream = "shrunk/settled-off";
        let mut c = cluster_of(5, 3).await;
        for i in 0..5 {
            on_nodes(&c, i, 1, &[0, 1, 2], 3).await;
        }
        settle(&c, &[0, 1, 2, 3, 4]).await;
        for i in 0..3 {
            promise(&c, i, stream, 1).await;
        }
        write(&c, &[0, 1, 2], stream, 1, &[(1, 0)], 0).await;
        second_owner(&c, &[1, 2], stream).await;
        c.nodes[1].shutdown().await;
        c.nodes[2].shutdown().await;
        c.cfgs[1].data_dir = c.cfgs[1].data_dir.with_extension("new");
        reopen(&mut c, 1).await;
        c.nodes[1].repair_pass().await;
        for i in [0, 1, 3, 4] {
            on_nodes(&c, i, 2, &[0, 3, 4], 3).await;
        }
        settle(&c, &[1]).await;
        for i in [0, 3, 4, 0, 3, 4] {
            c.nodes[i].repair_pass().await;
            c.nodes[i].hand_off().await;
        }
        assert!(!settles(&c, 0).await, "settled without the log");
        reopen(&mut c, 2).await;
        for _ in 0..3 {
            for i in [2, 0, 3, 4] {
                c.nodes[i].repair_pass().await;
                c.nodes[i].hand_off().await;
            }
        }
        takes_both(&c, 0, stream).await;
    }

    /// Why (the same): every node joined once. One that settled before a list placed the stream on
    /// it is a witness of that list, named by another too: with it half of the list's nodes answer,
    /// and no node waits for the third, gone for good.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nodes_that_joined_before_a_list_are_witnesses_of_it() {
        let stream = "shrunk/joined-before";
        let c = cluster_of(5, 3).await;
        for i in 0..5 {
            on_nodes(&c, i, 1, &[0], 1).await;
        }
        settle(&c, &[0, 1, 2, 3, 4]).await;
        for i in 0..5 {
            on_nodes(&c, i, 2, &[0, 1, 2], 3).await;
        }
        settle(&c, &[0, 1, 2, 3, 4]).await;
        for i in 0..3 {
            promise(&c, i, stream, 1).await;
        }
        write(&c, &[0, 1, 2], stream, 1, &[(1, 0)], 0).await;
        second_owner(&c, &[1, 2], stream).await;
        c.nodes[2].shutdown().await;
        for i in [0, 1, 3, 4] {
            on_nodes(&c, i, 3, &[0, 3, 4], 3).await;
        }
        settle(&c, &[1, 0, 3, 4]).await;
        takes_both(&c, 0, stream).await;
    }

    /// Why (OwnedSettle rule `asks_owned`, `MC_owned_settle_classed_unasked`): retention took every
    /// event of a stream of an owned class, so repair brings the nodes new to it nothing. They ask the
    /// others which streams there are: the next owner, with no other node, numbers on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nodes_new_to_a_stream_take_the_log_of_one_retention_emptied() {
        let stream = "shrunk/emptied";
        let c = cluster_of(5, 3).await;
        for i in 0..5 {
            on_owned(&c, i, 1, &[0, 1, 2]).await;
        }
        settle(&c, &[0, 1, 2, 3, 4]).await;
        for i in 0..3 {
            promise(&c, i, stream, 1).await;
        }
        write(&c, &[0, 1, 2], stream, 1, &[(1, 0)], 0).await;
        for i in 0..3 {
            trimmed(&c, i, stream, &[(1, 0)], 1).await;
        }
        for i in 0..5 {
            on_owned(&c, i, 2, &[0, 3, 4]).await;
        }
        settle(&c, &[3, 4]).await;
        c.nodes[0].shutdown().await;
        let next = Owner::takeover_on(c.mc.clone(), 3, stream, 9).await;
        assert_eq!(next.unwrap().len(), 1, "numbers over event 0");
    }

    /// Why (OwnedSettle rule `forgets_blank`, `MC_owned_settle_away_emptied_counts`): the one node
    /// that has a stream's event is silent, another lost it with its disk, and the third was down for
    /// all of it: no node that answers names the stream, of an owned class, so the settle waits for
    /// nothing. A claim is refused all the same till the silent one is back, and then numbers on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stream_no_node_that_answers_heard_of_is_not_claimed_without_the_one_that_has_it() {
        let stream = "shrunk/unheard";
        let mut c = cluster_of(4, 3).await;
        for i in 0..4 {
            on_owned(&c, i, 1, &[0, 1, 2]).await;
        }
        settle(&c, &[0, 1, 2, 3]).await;
        c.nodes[0].shutdown().await;
        for i in [1, 2] {
            promise(&c, i, stream, 1).await;
        }
        write(&c, &[1, 2], stream, 1, &[(1, 0)], 0).await;
        for i in [1, 2] {
            c.nodes[i].shutdown().await;
        }
        c.cfgs[1].data_dir = c.cfgs[1].data_dir.with_extension("new");
        for i in [0, 1] {
            reopen(&mut c, i).await;
            c.nodes[i].repair_pass().await;
        }
        for i in [0, 1, 3] {
            on_owned(&c, i, 2, &[0, 1, 3]).await;
        }
        settle_in_time(&c, &[0, 1, 3]).await;
        let next = Owner::takeover_on(c.mc.clone(), 3, stream, 9).await;
        assert!(next.is_err(), "claimed beside node 2's event 0");
        reopen(&mut c, 2).await;
        claimed_at(&c, &[2, 0, 1, 3], 3, stream, 1).await;
    }

    /// Why (OwnedSettle rule `fresh_forgets`, `MC_owned_settle_away_joiner_forgot`): both nodes of a
    /// stream are silent as two empty ones take their place. Those were told the list before, so they
    /// claim no stream of its silent nodes till these are back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nodes_that_join_claim_no_stream_whose_nodes_are_all_silent() {
        let mut c = cluster_of(5, 2).await;
        for i in 0..5 {
            on_nodes(&c, i, 1, &[0, 1, 2], 2).await;
        }
        settle(&c, &[0, 1, 2, 3, 4]).await;
        let (list, before) = (listed(&c, 2, &[2, 3, 4], 2), listed(&c, 1, &[0, 1, 2], 2));
        // (each list places the stream on two of its three nodes)
        let on = |of: &[u32], s: &str| {
            let nodes: Vec<(u32, &str)> = of
                .iter()
                .map(|&i| (i, &*c.cfgs[i as usize].domain))
                .collect();
            let mut on = leader0_cluster::placement::nodes_of(s, &nodes, 2);
            on.sort_unstable();
            on
        };
        let stream = (0..500)
            .map(|k| format!("shrunk/{k}"))
            .find(|s| on(&[0, 1, 2], s) == [0, 1] && on(&[2, 3, 4], s) == [3, 4]);
        let stream = &stream.unwrap();
        for i in [0, 1] {
            promise(&c, i, stream, 1).await;
        }
        write(&c, &[0, 1], stream, 1, &[(1, 0)], 0).await;
        for i in [0, 1, 3, 4] {
            c.nodes[i].shutdown().await;
        }
        for i in [3, 4] {
            c.cfgs[i].data_dir = c.cfgs[i].data_dir.with_extension("new");
            c.cfgs[i].peers.retain(|p| p.id >= 2);
            reopen(&mut c, i).await;
        }
        let place = Control::Place {
            version: 2,
            nodes: list.nodes,
            rules: list.rules,
            before: Some(Box::new(before)),
        };
        for i in [2, 3, 4] {
            c.mc.control(i, &place).await.unwrap();
        }
        settle_in_time(&c, &[2, 3, 4]).await;
        let next = Owner::takeover_on(c.mc.clone(), 3, stream, 9).await;
        assert!(next.is_err(), "claimed beside event 0 of nodes 0 and 1");
        for i in [0, 1] {
            reopen(&mut c, i).await;
        }
        claimed_at(&c, &[0, 1, 2, 3, 4], 3, stream, 1).await;
    }

    /// Why (OwnedSettle rule `takes_forgot`, `MC_owned_settle_away_late_untaken`): both nodes of a stream
    /// are silent as a list leaves them out, and the two in their place then lose their disks, one after
    /// the other, and with them what each settled without. Each takes it from the other: no claim is
    /// promised till one of the silent is back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nodes_emptied_in_turn_keep_whom_the_others_settled_without() {
        let stream = "shrunk/in-turn";
        let mut c = cluster_of(4, 2).await;
        for i in 0..4 {
            on_nodes(&c, i, 1, &[0, 1], 2).await;
        }
        settle(&c, &[0, 1, 2, 3]).await;
        for i in [0, 1] {
            promise(&c, i, stream, 1).await;
        }
        write(&c, &[0, 1], stream, 1, &[(1, 0)], 0).await;
        for i in [0, 1] {
            c.nodes[i].shutdown().await;
        }
        for i in [2, 3] {
            on_nodes(&c, i, 2, &[2, 3], 2).await;
        }
        settle_in_time(&c, &[2, 3]).await;
        for (i, other) in [(2, 3), (3, 2)] {
            c.nodes[i].shutdown().await;
            c.cfgs[i].data_dir = c.cfgs[i].data_dir.with_extension("new");
            c.cfgs[i].peers.retain(|p| p.id == other);
            reopen(&mut c, i).await;
            // (it hears list 2, and settles under it)
            for _ in 0..4 {
                c.nodes[i].repair_pass().await;
                c.nodes[i].hand_off().await;
            }
            let m = c.nodes[i].local.metrics();
            assert!(m.contains("leader0_settled_without{"), "{m}");
        }
        let next = Owner::takeover_on(c.mc.clone(), 2, stream, 9).await;
        assert!(next.is_err(), "claimed beside event 0 of nodes 0 and 1");
        // (no node of their list is on the new one: the operator gives it to them)
        for i in [0, 1] {
            reopen(&mut c, i).await;
            on_nodes(&c, i, 2, &[2, 3], 2).await;
        }
        claimed_at(&c, &[0, 1, 2, 3], 2, stream, 1).await;
    }

    /// Why (OwnedSettle rule `forgets_blank`, `MC_owned_settle_away_back_uncounted`): two nodes have a
    /// stream's event and are silent as the others settle without them. One comes back on an empty disk:
    /// it says nothing of what it lost, and the other still has it. No claim till that one is back too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_empty_node_in_the_place_of_one_of_two_silent_ones_frees_no_claim() {
        let stream = "shrunk/one-empty";
        let mut c = cluster_of(5, 3).await;
        for i in 0..5 {
            on_owned(&c, i, 1, &[0, 1, 2]).await;
        }
        settle(&c, &[0, 1, 2, 3, 4]).await;
        for i in [1, 2] {
            promise(&c, i, stream, 1).await;
        }
        write(&c, &[1, 2], stream, 1, &[(1, 0)], 0).await;
        for i in [1, 2] {
            c.nodes[i].shutdown().await;
        }
        for i in [0, 3, 4] {
            on_owned(&c, i, 2, &[0, 3, 4]).await;
        }
        settle_in_time(&c, &[0, 3, 4]).await;
        c.cfgs[1].data_dir = c.cfgs[1].data_dir.with_extension("new");
        reopen(&mut c, 1).await;
        for _ in 0..6 {
            for i in [1, 0, 3, 4] {
                c.nodes[i].repair_pass().await;
                c.nodes[i].hand_off().await;
            }
        }
        for i in [0, 3, 4] {
            let m = c.nodes[i].local.metrics();
            assert!(!m.contains("leader0_settled_without{node=\"1\"}"), "{m}");
        }
        let next = Owner::takeover_on(c.mc.clone(), 3, stream, 9).await;
        assert!(next.is_err(), "claimed beside node 2's event 0");
        reopen(&mut c, 2).await;
        claimed_at(&c, &[0, 1, 2, 3, 4], 3, stream, 1).await;
    }

    /// Why (docs/runbooks/replace-a-node.md, 5): a spare node on no list hears of a lost node from the
    /// others, and no node put in that one's place ever asks it. It keeps no record then, and takes the
    /// others' as a list puts it on: none, once they met the lost one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_spare_keeps_no_node_the_others_have_met_and_takes_the_rest_as_it_joins() {
        let mut c = cluster_of(5, 1).await;
        for i in 0..5 {
            on_nodes(&c, i, 1, &[0, 1, 2], 1).await;
        }
        settle(&c, &[0, 1, 2, 3, 4]).await;
        let without = |c: &Cluster, i: usize| {
            let m = c.nodes[i].local.metrics();
            m.contains("leader0_settled_without{node=\"2\"}")
        };
        c.nodes[2].shutdown().await;
        for i in [0, 1, 3] {
            on_nodes(&c, i, 2, &[0, 1, 3], 1).await;
        }
        settle_in_time(&c, &[0, 1, 3]).await;
        assert!(without(&c, 0) && without(&c, 3));
        on_nodes(&c, 4, 2, &[0, 1, 3], 1).await;
        settle_in_time(&c, &[4]).await;
        assert!(!without(&c, 4), "a spare that settled before keeps it");
        c.nodes[4].shutdown().await;
        c.cfgs[4].data_dir = c.cfgs[4].data_dir.with_extension("new");
        c.cfgs[4].peers.retain(|p| p.id != 2);
        reopen(&mut c, 4).await;
        for _ in 0..4 {
            c.nodes[4].repair_pass().await;
            c.nodes[4].hand_off().await;
        }
        assert!(!without(&c, 4), "a spare keeps it");
        for i in [0, 1, 3, 4] {
            on_nodes(&c, i, 3, &[0, 1, 3, 4], 1).await;
        }
        settle_in_time(&c, &[0, 1, 3, 4]).await;
        assert!(without(&c, 4), "it joined, and does not know");
    }

    /// A stream of 1 copy that each list of `on` places on its node.
    fn stream_of(c: &Cluster, on: &[(&[usize], u32)]) -> String {
        let placed = |s: &str, of: &[usize]| {
            let nodes: Vec<(u32, &str)> = (of.iter())
                .map(|&i| (i as u32, &*c.cfgs[i].domain))
                .collect();
            leader0_cluster::placement::nodes_of(s, &nodes, 1)
        };
        (0..5000)
            .map(|k| format!("shrunk/{k}"))
            .find(|s| on.iter().all(|(of, i)| placed(s, of) == [*i]))
            .unwrap()
    }

    /// The nodes `up` go by list `v` of `on`, one copy, and settle.
    async fn settle_on(c: &Cluster, up: &[usize], v: u64, on: &[usize]) {
        for &i in up {
            on_nodes(c, i, v, on, 1).await;
        }
        settle_in_time(c, up).await;
    }

    /// Node 2 acknowledges event 0 of `stream`, alone, and is lost.
    async fn lost_with_event(c: &Cluster, stream: &str) {
        promise(c, 2, stream, 1).await;
        write(c, &[2], stream, 1, &[(1, 0)], 0).await;
        c.nodes[2].shutdown().await;
    }

    /// Node `by` is refused a claim of `stream` till node 2 is back, and then numbers after its event.
    async fn claimed_with_node_2(c: &mut Cluster, up: &[usize], by: usize, stream: &str) {
        for _ in 0..4 {
            for &i in up {
                c.nodes[i].repair_pass().await;
                c.nodes[i].hand_off().await;
            }
        }
        let next = Owner::takeover_on(c.mc.clone(), by, stream, 9).await;
        assert!(next.is_err(), "claimed beside node 2's event 0");
        reopen(c, 2).await;
        claimed_at(c, &[&[2], up].concat(), by, stream, 1).await;
    }

    /// Why (SettledWithout rule `takes`): a spare that a list puts on, and one more list keeps on
    /// before it settled, was never a node that settled: it takes whom the others settled without.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_put_on_by_a_list_it_did_not_settle_under_takes_whom_the_others_settled_without()
    {
        let mut c = cluster_of(5, 1).await;
        let stream = &stream_of(&c, &[(&[0, 1, 2], 2), (&[0, 1, 4], 4)]);
        settle_on(&c, &[0, 1, 2, 3, 4], 1, &[0, 1, 2]).await;
        lost_with_event(&c, stream).await;
        c.nodes[4].shutdown().await;
        c.cfgs[4].data_dir = c.cfgs[4].data_dir.with_extension("new");
        reopen(&mut c, 4).await;
        settle_on(&c, &[0, 1, 3, 4], 2, &[0, 1, 3]).await;
        for i in [0, 1, 3, 4] {
            on_nodes(&c, i, 3, &[0, 1, 3, 4], 1).await;
        }
        settle_on(&c, &[0, 1, 3, 4], 4, &[0, 1, 4]).await;
        claimed_with_node_2(&mut c, &[0, 1, 3, 4], 4, stream).await;
    }

    /// Why (SettledWithout rule `takes`): node 3 is down as a stream's node is lost and the others
    /// settle without that one, under a list that leaves node 3 out. Back with its data, it takes whom
    /// they settled without: its own old list names it, and says nothing of the ones it missed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_away_from_a_settle_takes_whom_the_others_settled_without() {
        let mut c = cluster_of(5, 1).await;
        let stream = &stream_of(&c, &[(&[0, 1, 3], 0), (&[0, 1, 2], 2), (&[1, 3, 4], 3)]);
        settle_on(&c, &[0, 1, 2, 3, 4], 1, &[0, 1, 3]).await;
        c.nodes[3].shutdown().await;
        settle_on(&c, &[0, 1, 2, 4], 2, &[0, 1, 2]).await;
        lost_with_event(&c, stream).await;
        settle_on(&c, &[0, 1, 4], 3, &[0, 1, 4]).await;
        reopen(&mut c, 3).await;
        settle_on(&c, &[0, 1, 4, 3], 4, &[1, 3, 4]).await;
        claimed_with_node_2(&mut c, &[0, 1, 3, 4], 3, stream).await;
    }

    /// Why (SettledWithout rule `takes`): node 0 settles as node 2 is up still, and does not take
    /// the log of a stream that is not its own. Node 2 is lost before node 1, the stream's now, settles.
    /// The next list puts the stream on node 0: it takes node 2 from node 1, though it settled under
    /// each list itself.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_settled_before_another_was_lost_takes_that_one_from_the_others() {
        let mut c = cluster_of(4, 1).await;
        let stream = &stream_of(&c, &[(&[0, 1, 2], 2), (&[0, 1, 3], 1), (&[0, 3], 0)]);
        settle_on(&c, &[0, 1, 2, 3], 1, &[0, 1, 2]).await;
        promise(&c, 2, stream, 1).await;
        write(&c, &[2], stream, 1, &[(1, 0)], 0).await;
        for i in [0, 1, 2, 3] {
            on_nodes(&c, i, 2, &[0, 1, 3], 1).await;
        }
        settle_in_time(&c, &[0]).await;
        c.nodes[2].shutdown().await;
        settle_in_time(&c, &[1, 3]).await;
        settle_on(&c, &[0, 1, 3], 3, &[0, 3]).await;
        claimed_with_node_2(&mut c, &[0, 1, 3], 0, stream).await;
    }

    /// Why (SettledWithout rule `meets_takes`): node 1 alone knows that node 2 was silent, and is down as
    /// the next list gives the stream to node 0. Back, it frees no claim: node 0 takes node 2 from it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_met_says_whom_it_had_settled_without() {
        let mut c = cluster_of(4, 1).await;
        let stream = &stream_of(&c, &[(&[0, 1, 2], 2), (&[0, 1, 3], 1), (&[0, 3], 0)]);
        settle_on(&c, &[0, 1, 2, 3], 1, &[0, 1, 2]).await;
        promise(&c, 2, stream, 1).await;
        write(&c, &[2], stream, 1, &[(1, 0)], 0).await;
        for i in [0, 1, 2, 3] {
            on_nodes(&c, i, 2, &[0, 1, 3], 1).await;
        }
        settle_in_time(&c, &[0, 3]).await;
        c.nodes[2].shutdown().await;
        settle_in_time(&c, &[1]).await;
        c.nodes[1].shutdown().await;
        settle_on(&c, &[0, 3], 3, &[0, 3]).await;
        reopen(&mut c, 1).await;
        on_nodes(&c, 1, 3, &[0, 3], 1).await;
        settle_in_time(&c, &[1]).await;
        claimed_with_node_2(&mut c, &[0, 3, 1], 0, stream).await;
    }

    /// Why (`Node::settles_from`): node 3 is away as node 2 leaves the cluster, handed off and
    /// retired for good. Its own old list names node 2 still, but those of the list it missed settled
    /// from that one: no claim waits for a machine that no longer is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_back_waits_for_none_retired_as_it_was_away() {
        let mut c = cluster_of(5, 1).await;
        settle_on(&c, &[0, 1, 2, 3, 4], 1, &[1, 2, 3]).await;
        c.nodes[3].shutdown().await;
        settle_on(&c, &[0, 1, 2, 4], 2, &[0, 1, 4]).await;
        c.nodes[2].shutdown().await;
        reopen(&mut c, 3).await;
        let place = Control::Place {
            version: 3,
            nodes: listed(&c, 3, &[0, 1, 3], 1).nodes,
            rules: listed(&c, 3, &[0, 1, 3], 1).rules,
            before: Some(Box::new(listed(&c, 2, &[0, 1, 4], 1))),
        };
        for i in [0, 1, 3, 4] {
            c.mc.control(i, &place).await.unwrap();
        }
        settle_in_time(&c, &[0, 1, 3, 4]).await;
        for i in [0, 1, 3] {
            let m = c.nodes[i].local.metrics();
            assert!(
                !m.contains("leader0_settled_without{node=\"2\"}"),
                "node {i}: {m}"
            );
        }
    }

    /// Why (`Node::settles_from`): node 3 was off the list that nodes 1 and 2 settled under, and that
    /// one's nodes say whom they were without. But node 1, that knew node 2 silent, has lost its disk
    /// since: node 3 goes by its own old list, which names node 2.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_back_goes_by_its_own_list_where_the_next_one_s_nodes_lost_their_disks() {
        let mut c = cluster_of(4, 1).await;
        let stream = &stream_of(&c, &[(&[1, 2, 3], 2), (&[1, 2], 2)]);
        settle_on(&c, &[0, 1, 2, 3], 1, &[1, 2, 3]).await;
        c.nodes[3].shutdown().await;
        settle_on(&c, &[0, 1, 2], 2, &[1, 2]).await;
        lost_with_event(&c, stream).await;
        settle_on(&c, &[0, 1], 3, &[1]).await;
        c.nodes[1].shutdown().await;
        reopen(&mut c, 3).await;
        let to = |v: u64, on: &[usize]| listed(&c, v, on, 1);
        let place = Control::Place {
            version: 4,
            nodes: to(4, &[3]).nodes,
            rules: to(4, &[3]).rules,
            before: Some(Box::new(to(3, &[1]))),
        };
        for i in [0, 3] {
            c.mc.control(i, &place).await.unwrap();
        }
        c.cfgs[1].data_dir = c.cfgs[1].data_dir.with_extension("new");
        c.cfgs[1].peers.retain(|p| p.id != 2);
        reopen(&mut c, 1).await;
        c.mc.control(1, &place).await.unwrap();
        settle_in_time(&c, &[3, 1, 0]).await;
        claimed_with_node_2(&mut c, &[0, 1, 3], 3, stream).await;
    }

    /// Why: a list has none of the nodes of the one before, which are all down. They know whom they had
    /// settled without, and the new ones do not: those take it as they hear them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nodes_none_of_which_was_on_the_list_before_take_whom_its_nodes_settled_without() {
        let mut c = cluster_of(5, 1).await;
        let stream = &stream_of(&c, &[(&[0, 1, 2], 2), (&[3, 4], 4)]);
        settle_on(&c, &[0, 1, 2, 3, 4], 1, &[0, 1, 2]).await;
        lost_with_event(&c, stream).await;
        settle_on(&c, &[0, 1, 3, 4], 2, &[0, 1]).await;
        for i in [0, 1] {
            c.nodes[i].shutdown().await;
        }
        settle_on(&c, &[3, 4], 3, &[3, 4]).await;
        for i in [0, 1] {
            reopen(&mut c, i).await;
            on_nodes(&c, i, 3, &[3, 4], 1).await;
        }
        claimed_with_node_2(&mut c, &[0, 1, 3, 4], 4, stream).await;
    }

    /// Why (docs/runbooks/replace-a-node.md, 5): a node of a new cluster is lost before any settled under
    /// the first list. The others came with nothing and cannot tell this from their own disks lost, so
    /// they claim no stream of the lost one's, till an empty node is started in its place.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_new_cluster_that_lost_a_node_as_it_began_claims_once_an_empty_one_takes_its_place() {
        let stream = "shrunk/began";
        let mut c = cluster_of(4, 3).await;
        for i in 0..4 {
            on_owned(&c, i, 1, &[0, 1, 2]).await;
        }
        c.nodes[2].shutdown().await;
        for i in [0, 1, 3] {
            on_owned(&c, i, 2, &[0, 1, 3]).await;
        }
        settle_in_time(&c, &[0, 1, 3]).await;
        let next = Owner::takeover_on(c.mc.clone(), 3, stream, 9).await;
        assert!(next.is_err(), "claimed without node 2");
        c.cfgs[2].data_dir = c.cfgs[2].data_dir.with_extension("new");
        reopen(&mut c, 2).await;
        claimed_at(&c, &[2, 0, 1, 3], 3, stream, 0).await;
    }

    /// Node `i` goes by list `v` of the nodes `on`, three copies, the streams `shrunk/` of an owned class.
    async fn on_owned(c: &Cluster, i: usize, v: u64, on: &[usize]) {
        let mut l = listed(c, v, on, 3);
        l.rules.scheme = leader0_cluster::proto::PLACEMENT_SCHEME_OWNED;
        l.rules.owned = [("shrunk/*".to_string(), true)].into();
        let took = c.nodes[i].adopt_list(l.version, l.nodes, l.rules).await;
        assert!(took.unwrap());
    }

    /// `settle`, of nodes just started again: a peer's connection may need another pass.
    async fn settle_in_time(c: &Cluster, on: &[usize]) {
        let end = std::time::Instant::now() + PATIENCE;
        for &i in on {
            while !settles(c, i).await {
                assert!(std::time::Instant::now() < end, "node {i} has not settled");
                c.nodes[i].repair_pass().await;
                c.nodes[i].hand_off().await;
            }
        }
    }

    /// Node `by` claims `stream` once the nodes `up` have met, and numbers on from `len`.
    async fn claimed_at(c: &Cluster, up: &[usize], by: usize, stream: &str, len: u64) {
        let end = std::time::Instant::now() + PATIENCE;
        for epoch in 10.. {
            for &i in up {
                c.nodes[i].repair_pass().await;
                c.nodes[i].hand_off().await;
            }
            match Owner::takeover_on(c.mc.clone(), by, stream, epoch).await {
                Ok(o) => return assert_eq!(o.len(), len, "numbers over an event"),
                Err(e) => assert!(std::time::Instant::now() < end, "{e:#}"),
            }
        }
    }

    /// Nodes 1 and 2, left out by list 2, handed all they held off and are gone for good.
    async fn two_replaced(c: &Cluster) {
        for v in [1, 2] {
            let on = [&[0, 1, 2], &[0, 3, 4]][v - 1];
            for i in 0..5 {
                on_nodes(c, i, v as u64, on, 3).await;
            }
            settle(c, &[0, 1, 2, 3, 4]).await;
        }
        for i in [1, 2] {
            c.nodes[i].shutdown().await;
        }
    }

    /// Node 3's disk is lost, and it is back, on an empty one, with a config of the nodes as they are
    /// now (docs/runbooks/replace-a-node.md, 4).
    async fn back_empty(c: &mut Cluster) {
        c.nodes[3].shutdown().await;
        c.cfgs[3].data_dir = c.cfgs[3].data_dir.with_extension("new");
        c.cfgs[3].peers.retain(|p| ![1, 2].contains(&p.id));
        reopen(c, 3).await;
        c.nodes[3].repair_pass().await;
    }

    /// Why (OwnedSettle rule `before_ends`, `MC_owned_settle_late_before_named`): a node whose disk was
    /// lost long after a list took two of a stream's nodes out hears of the list before it. It names
    /// that one to no owner: those nodes are gone, and nothing would be acknowledged till it settled.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_owner_appends_with_a_node_on_an_empty_disk_without_the_nodes_of_a_list_done_with() {
        let mut c = cluster_of(5, 3).await;
        two_replaced(&c).await;
        let mut o = (Owner::takeover_on(c.mc.clone(), 0, "shrunk/later", 8).await).unwrap();
        o.append(&[(0, b"a")]).await.unwrap();
        back_empty(&mut c).await;
        c.nodes[4].shutdown().await;
        o.append(&[(0, b"b")]).await.unwrap();
        reopen(&mut c, 4).await;
        settle(&c, &[3]).await;
        assert!(settles(&c, 3).await);
        c.nodes[4].shutdown().await;
        takes_both(&c, 3, "shrunk/later").await;
    }

    /// Why (the same): nor does it wait for them to settle, for a stream that nodes promised an owner
    /// who then failed, and that no owner has written: no node names a list of it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_on_an_empty_disk_settles_without_the_nodes_of_a_list_done_with() {
        let mut c = cluster_of(5, 3).await;
        two_replaced(&c).await;
        for i in [0, 4] {
            promise(&c, i, "shrunk/promised", 1).await;
        }
        back_empty(&mut c).await;
        settle(&c, &[3]).await;
        assert!(settles(&c, 3).await, "waits for nodes gone for good");
        for i in [0, 3, 4] {
            promise(&c, i, "shrunk/promised", 2).await;
        }
    }

    /// Why (OwnedSettle rule `emptied_looks`, `MC_owned_settle_emptied_serves`): a node started on an
    /// empty disk goes by its config's list till a peer told it the newest. An owner's write it takes
    /// before counts by that list alone: it takes none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_takes_no_owner_s_write_before_it_heard_which_list_its_peers_go_by() {
        let mut c = cluster_of(2, 2).await;
        for i in 0..2 {
            c.nodes[i].shutdown().await;
        }
        c.cfgs[1].data_dir = c.cfgs[1].data_dir.with_extension("new");
        reopen(&mut c, 1).await;
        let own = Control::Own {
            stream: "s".into(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: None,
            gone: 0,
            acked: 0,
            ckpt: None,
            handed: false,
        };
        let said = try_ask(&c, 1, own.clone()).await.unwrap_err();
        assert!(said.contains("no peer has said"), "{said}");
        reopen(&mut c, 0).await;
        let end = std::time::Instant::now() + PATIENCE;
        while try_ask(&c, 1, own.clone()).await.is_err() {
            assert!(
                std::time::Instant::now() < end,
                "refused with a peer to hear"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Why (Placement rule `settle_waits`): node 3 joins with nothing by list 2, which leaves node 2
    /// out, and node 2 has not heard of it: it may still take a write by list 1. Node 3's config does
    /// not name node 2, the list before does: it waits for it, and says so.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_joins_waits_for_one_still_on_the_list_before_it() {
        let mut c = cluster_of(4, 1).await;
        for i in 0..4 {
            on_nodes(&c, i, 1, &[0, 1, 2], 1).await;
        }
        settle_in_time(&c, &[0, 1, 2, 3]).await;
        c.nodes[3].shutdown().await;
        c.cfgs[3].data_dir = c.cfgs[3].data_dir.with_extension("new");
        c.cfgs[3].peers.retain(|p| p.id != 2);
        reopen(&mut c, 3).await;
        let to = listed(&c, 2, &[0, 1, 3], 1);
        let place = Control::Place {
            version: 2,
            nodes: to.nodes,
            rules: to.rules,
            before: Some(Box::new(listed(&c, 1, &[0, 1, 2], 1))),
        };
        for i in [0, 1, 3] {
            c.mc.control(i, &place).await.unwrap();
        }
        for _ in 0..3 {
            c.nodes[3].repair_pass().await;
            c.nodes[3].hand_off().await;
        }
        assert!(!settles(&c, 3).await, "node 2 still goes by list 1");
        let waits = "leader0_settle_waits_for{node=\"2\"} 1\n";
        assert!(c.nodes[3].local.metrics().contains(waits));
        c.mc.control(2, &place).await.unwrap();
        settle_in_time(&c, &[2, 0, 1, 3]).await;
    }

    /// Why (leader0-models `deletes/Counted`, rule EachList): two of a stream's three nodes are
    /// replaced, and one of the new ones is asked to delete it before the other settled. It counts the
    /// delete by the list before it came too, so it asks that list's nodes, and sends them the record:
    /// else none is done till the other settles, and the nodes replaced still serve the stream.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_delete_a_joined_node_serves_reaches_the_nodes_replaced() {
        let mut c = cluster_of(5, 3).await;
        for i in 0..5 {
            on_nodes(&c, i, 1, &[0, 1, 2], 3).await;
        }
        settle_in_time(&c, &[0, 1, 2, 3, 4]).await;
        let log = LogId {
            stream: "plain/moved".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, &b"plain"[..])]).unwrap();
        assert_eq!(c.nodes[0].append(3, b).await.status, AckStatus::Ok);
        c.nodes[3].shutdown().await;
        c.cfgs[3].data_dir = c.cfgs[3].data_dir.with_extension("new");
        c.cfgs[3].peers.retain(|p| p.id == 2 || p.id == 4);
        reopen(&mut c, 3).await;
        let to = listed(&c, 2, &[2, 3, 4], 3);
        let place = Control::Place {
            version: 2,
            nodes: to.nodes,
            rules: to.rules,
            before: Some(Box::new(listed(&c, 1, &[0, 1, 2], 3))),
        };
        for i in [3, 0, 1, 2, 4] {
            c.mc.control(i, &place).await.unwrap();
        }
        settle_in_time(&c, &[2]).await;
        c.nodes[3].repair_pass().await;
        c.nodes[3].delete_stream(&log.stream).await.unwrap();
        for i in 0..4 {
            let floor = c.nodes[i].local.store.floor(&log.stream);
            assert!(floor > log.epoch, "node {i} has the record: {floor}");
        }
    }

    /// Why (OwnedSettle rule `config_unnamed`, `MC_owned_settle_lost_config_named`): two nodes join by
    /// configs that name a node long gone, and take the stream over from its one node. Neither waits
    /// for the node its own config or the other's names.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nodes_that_join_wait_for_no_node_their_configs_alone_name() {
        let stream = "shrunk/joined";
        let mut c = cluster_of(4, 2).await;
        let lost = 3;
        for i in 0..4 {
            on_nodes(&c, i, 1, &[0], 1).await;
        }
        settle(&c, &[0, 1, 2, 3]).await;
        c.nodes[lost].shutdown().await;
        promise(&c, 0, stream, 1).await;
        write(&c, &[0], stream, 1, &[(1, 0)], 0).await;
        for i in [1, 2] {
            c.nodes[i].shutdown().await;
            c.cfgs[i].data_dir = c.cfgs[i].data_dir.with_extension("new");
            c.cfgs[i].peers.retain(|p| p.id == lost as u32);
            reopen(&mut c, i).await;
        }
        let (list, before) = (listed(&c, 2, &[1, 2], 2), listed(&c, 1, &[0], 1));
        let place = Control::Place {
            version: list.version,
            nodes: list.nodes,
            rules: list.rules,
            before: Some(Box::new(before)),
        };
        for i in [1, 2, 0] {
            let took = c.mc.control(i, &place).await.unwrap();
            assert!(matches!(took, ControlResp::Placed { adopted: true }));
        }
        for _ in 0..3 {
            c.nodes[0].repair_pass().await;
            c.nodes[0].hand_off().await;
        }
        let copy = c.nodes[0].local.owned.get(stream).unwrap();
        assert!(copy.log.is_empty(), "still held: {copy:?}");
        for i in [1, 2, 1, 2] {
            c.nodes[i].repair_pass().await;
            c.nodes[i].hand_off().await;
        }
        settle(&c, &[1, 2]).await;
    }

    fn listed(c: &Cluster, version: u64, on: &[usize], copies: u8) -> ListBefore {
        let member = |&i: &usize| Member {
            group: None,
            id: i as u32,
            domain: c.cfgs[i].domain.clone(),
            addr: format!("tcp://{}", c.cfgs[i].listen_tcp.unwrap()),
        };
        ListBefore {
            version,
            nodes: on.iter().map(member).collect(),
            rules: Rules {
                zones: false,
                groups: Default::default(),
                scheme: PLACEMENT_SCHEME,
                target_copies: copies,
                copies: Default::default(),
                owned: Default::default(),
                keys: Default::default(),
            },
        }
    }

    /// Node `i` goes by list `version`, of the nodes `on`, which places a stream on `copies`.
    async fn on_nodes(c: &Cluster, i: usize, version: u64, on: &[usize], copies: u8) {
        let l = listed(c, version, on, copies);
        let took = c.nodes[i].adopt_list(l.version, l.nodes, l.rules).await;
        assert!(took.unwrap());
    }

    /// Five nodes under list 1, which has `stream` on the first three of `on`: those promised it to
    /// owner 1.
    async fn three_of_five(stream: &str) -> (Cluster, Vec<usize>) {
        let c = cluster_of(5, 5).await;
        let on = c.mc.nodes_of(stream, 0).await.unwrap();
        let on: Vec<usize> = on.iter().map(|n| n.1 as usize).collect();
        place(&c, 1, 3).await;
        settle(&c, &on).await;
        for &i in &on[..3] {
            promise(&c, i, stream, 1).await;
        }
        (c, on)
    }

    /// Every node goes by list 2, of the nodes `ids`, three copies a stream.
    async fn list_two(c: &Cluster, ids: &[usize]) {
        let member = |&i: &usize| Member {
            group: None,
            id: i as u32,
            domain: c.cfgs[i].domain.clone(),
            addr: format!("tcp://{}", c.cfgs[i].listen_tcp.unwrap()),
        };
        let members: Vec<Member> = ids.iter().map(member).collect();
        for n in &c.nodes {
            let rules = Rules {
                target_copies: 3,
                ..n.rules()
            };
            assert!(n.adopt_list(2, members.clone(), rules).await.unwrap());
        }
    }

    /// Owner 1 tells node `i` that `acked` events are acknowledged, and its checkpoint; retention
    /// then takes what it may below event 1 there. How many batches it took.
    async fn told(c: &Cluster, i: usize, stream: &str, (acked, ckpt): (u64, Option<u64>)) -> u64 {
        let own = Control::Own {
            stream: stream.into(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: None,
            gone: 0,
            acked,
            ckpt,
            handed: false,
        };
        assert_eq!(ask(c, i, own).await.3, None);
        let store = &c.nodes[i].local.store;
        store.trim_stream(stream, Some(0), None, 0) as u64
    }

    fn held(c: &Cluster, i: usize, stream: &str) -> Vec<u64> {
        let log = LogId {
            stream: stream.into(),
            writer: OWNER.into(),
            epoch: 1,
        };
        let ids = c.nodes[i].local.store.ids(&log, 0, 10).unwrap();
        ids.iter().map(|b| b.0).collect()
    }

    /// Why (no acknowledged event's number is used again): two nodes new to a stream settle while the
    /// one that has its event is down, and the node they hear has the owner's log alone, as
    /// retention took the event there. They know from it how far the log goes (OwnedSettle rule
    /// `asks_owned`): a claim of theirs numbers on, with the node that has the event down too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nodes_new_to_a_stream_number_on_without_the_node_that_has_its_event() {
        let stream = "moved/down";
        let (mut c, on) = three_of_five(stream).await;
        let (a, b, x, d, e) = (on[0], on[1], on[2], on[3], on[4]);
        write(&c, &[b, x], stream, 1, &[(1, 0)], 0).await;
        told(&c, b, stream, (1, Some(0))).await;
        assert!(told(&c, x, stream, (1, None)).await > 0);
        list_two(&c, &[a, d, e]).await;
        c.nodes[b].shutdown().await;
        settle(&c, &[d, e]).await;
        c.nodes[b] = Node::open(c.cfgs[b].clone()).await.unwrap();
        c.nodes[b].spawn_listeners().await.unwrap();
        settle(&c, &[a]).await;
        assert_eq!(held(&c, a, stream), [0]);
        assert!(held(&c, d, stream).is_empty() && held(&c, e, stream).is_empty());
        c.nodes[a].shutdown().await;
        let mut o = (Owner::takeover_on(c.mc.clone(), d, stream, 9).await).unwrap();
        assert_eq!(o.len(), 1, "the new owner numbers over an event");
        assert_eq!(o.append(&[(0, b"next")]).await.unwrap(), 1);
    }

    /// Why (a checkpoint's events are kept): the node that stays was not told of the checkpoint, and
    /// retention took all it had. It settles before the nodes new to the stream: those still take
    /// the events from the nodes that leave, and the next owner has the checkpoint.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nodes_new_to_a_stream_take_a_checkpoint_the_node_that_stays_was_not_told() {
        let stream = "moved/ckpt";
        let (c, on) = three_of_five(stream).await;
        let (n, q, r, new) = (on[0], on[1], on[2], &on[3..]);
        for seq in 0..4 {
            write(&c, &on[..3], stream, 1, &[(1, 0)], seq).await;
        }
        for (i, ckpt) in [(n, None), (q, Some(1)), (r, Some(1))] {
            told(&c, i, stream, (4, ckpt)).await;
        }
        list_two(&c, &[n, new[0], new[1]]).await;
        settle(&c, &[n, new[0], new[1]]).await;
        for i in [q, r, q, r] {
            c.nodes[i].repair_pass().await;
            let (_, errors) = c.nodes[i].hand_off().await;
            assert!(errors.is_empty(), "node {i}: {errors:?}");
        }
        for &i in new {
            assert_eq!(held(&c, i, stream), [1, 2, 3], "node {i}");
        }
        let o = Owner::takeover_on(c.mc.clone(), new[0], stream, 9).await;
        let o = o.unwrap();
        assert_eq!((o.len(), o.checkpoint_seq()), (4, Some(1)));
    }
}

/// An addon's fork over a cluster's nodes (`ForkHost`, which `owner::Forks` is there).
mod props_fork_host {
    use super::*;
    use anyhow::Result;
    use leader0_cluster::control::NoTenants;
    use leader0_cluster::node::{Ident, NodeOf};
    use leader0_node::addon::{Addon, Cut};
    use leader0_node::node::LocalNode;
    use leader0_node::owner::{ForkHost, batches, best, from_zero, run_of};
    use leader0_node::store::Store;

    fn reads(stream: &str) -> Control {
        Control::ReadCursor {
            stream: stream.into(),
            cursor: Default::default(),
            max_bytes: 1 << 20,
            times: false,
        }
    }

    fn payloads(f: &Frame) -> Vec<Bytes> {
        let got = batches(f).unwrap();
        let events = got.iter().flat_map(|b| b.events());
        events.map(|e| e.payload.to_vec().into()).collect()
    }

    /// The first `n` events of owner 1, as `batch` has them.
    fn want(n: u64) -> Vec<Bytes> {
        (0..n).map(|seq| format!("1/{seq}").into()).collect()
    }

    /// Copies the first `at` events of a stream by each of the host's calls.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    struct Toy;

    impl Addon for Toy {
        const ON: bool = true;
        #[cfg(feature = "export")]
        type Export = leader0_node::export::NoExt;
        fn check(_: &NodeConfig) -> Result<()> {
            Ok(())
        }
        fn refuses(_: &LocalNode<Self>, _: &Bytes, _: u64) -> Option<&'static str> {
            None
        }
        fn orphan(_: &LocalNode<Self>, _: &Batch) -> bool {
            false
        }
        fn trim(_: &Store, _: &str, _: u64, _: u64) -> usize {
            0
        }
        fn cut(_: &LocalNode<Self>, _: Cut<'_>) -> usize {
            0
        }
        async fn read_event(
            _: &LocalNode<Self>,
            _: &LogId,
            _: u64,
        ) -> Result<Result<Vec<u8>, bool>> {
            Ok(Err(false))
        }
        fn fork_refused(_: &anyhow::Error) -> Option<(OwnerCode, u64)> {
            None
        }
        async fn fork<H: ForkHost>(
            host: &H,
            from: &str,
            at: u64,
            to: &str,
            epoch: u64,
        ) -> Result<(Option<H::Owner>, u64)> {
            let copies = host.copies(from).await?;
            anyhow::ensure!(copies.len() >= 2, "{} copies answered", copies.len());
            let c = best(&copies).expect("a copy").clone();
            anyhow::ensure!(from_zero(&c.log) && c.held >= at);
            let mut o = host.takeover(to, epoch).await?;
            let (mut k, mut copied) = (0, 0);
            while k < at {
                let (run, end) = run_of(&c.log, k);
                let got = (host.fetch_log(c.node, from, (run, k, end.min(at)), 1 << 20)).await?;
                anyhow::ensure!(!got.is_empty(), "nothing at {k}");
                for e in got.iter().flat_map(|b| b.events()) {
                    let next = host.append(&mut o, &[(1, &e.payload[..])]).await?;
                    anyhow::ensure!(next == k && host.next_seq(&o) == k + 1, "after {k}: {next}");
                    copied += e.payload.len() as u64;
                    k += 1;
                }
            }
            // (a node reads as far as it was told acknowledged, which may come after the append's
            // answer: `TOLD_WAIT`)
            let end = std::time::Instant::now() + PATIENCE;
            loop {
                let read = payloads(&host.read(&reads(from)).await?);
                if read == want(3) {
                    break;
                }
                anyhow::ensure!(want(3).starts_with(&read), "{from} reads {read:?}");
                anyhow::ensure!(std::time::Instant::now() < end, "{from} reads {read:?}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok((Some(o), copied))
        }
    }

    type Node = NodeOf<NoTenants<Toy>>;

    async fn ask(n: &Arc<Node>, req: OwnerReq, tail: &[u8]) -> OwnerResp {
        let f = Frame::new(Kind::Owner, 1, encode_owner(&req, tail));
        let f = n.local.handle(f, Ident::Client).await.unwrap();
        decode_owner::<OwnerResp>(&f.body).unwrap().0
    }

    async fn append(n: &Arc<Node>, stream: &str, seq: u64) -> OwnerResp {
        let req = OwnerReq::Append {
            stream: stream.into(),
            epoch: 1,
            expect: Some(seq),
            ckpt: false,
            told: true,
        };
        ask(n, req, &batch(stream, 1, seq)).await
    }

    /// Why: an addon's fork reaches the stream's nodes through the cluster's host alone, and the
    /// owner it hands back is the node's to go on with: asked of one node of three, it copies
    /// what a majority holds, says its length and bytes, and the fork's next append needs no
    /// new claim. Every node then reads the copied events and that one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_addon_forks_an_owned_stream_across_a_cluster() {
        let (cfgs, _, _held, _dir) = configs(3, 3);
        let mut nodes = vec![];
        for c in cfgs {
            let n = Node::open(c).await.unwrap();
            n.spawn_listeners().await.unwrap();
            nodes.push(n);
        }
        let claim = OwnerReq::Claim {
            stream: "a".into(),
            epoch: 1,
        };
        let r = ask(&nodes[0], claim, &[]).await;
        assert!(matches!(r, OwnerResp::Claimed { len: 0, .. }), "{r:?}");
        for seq in 0..3 {
            let r = append(&nodes[0], "a", seq).await;
            assert!(
                matches!(r, OwnerResp::Stored { seq: s } if s == seq),
                "{r:?}"
            );
        }
        let fork = OwnerReq::Fork {
            from: "a".into(),
            at: 2,
            to: "b".into(),
            epoch: 1,
        };
        let r = ask(&nodes[1], fork, &[]).await;
        let forked = matches!(
            r,
            OwnerResp::Forked {
                whole: false,
                epoch: 1,
                len: 2,
                bytes: 6,
            }
        );
        assert!(forked, "{r:?}");
        let r = append(&nodes[1], "b", 2).await;
        assert!(matches!(r, OwnerResp::Stored { seq: 2 }), "{r:?}");
        // (every node comes to read the fork: the copied events and its own)
        for n in &nodes {
            let end = std::time::Instant::now() + PATIENCE;
            loop {
                let body = Bytes::from(serde_json::to_vec(&reads("b")).unwrap());
                let f = Frame::new(Kind::Control, 1, body);
                let read = payloads(&n.local.handle(f, Ident::Client).await.unwrap());
                if read == want(3) {
                    break;
                }
                let so_far = want(3).starts_with(&read) && std::time::Instant::now() < end;
                assert!(so_far, "node {} reads {read:?}", n.local.cfg.id);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
}

/// A node whose data directory was lost after it promised an owner (crates/node/src/owned.rs,
/// `Copy::fence`): crates/models/src/owned_writer.rs, `MC_owned_writer_wiped_promised`.
mod model_wiped_fence {
    use super::*;
    use leader0_client::owned::Owner;

    fn plain(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 0,
        };
        Batch::encode(&log, seq, &[(0, &b"plain"[..])]).unwrap()
    }

    /// The nodes, each out of here while it is down: a stopped node still held keeps the files of
    /// the directory a wipe removed, which no process that ended does.
    type Nodes = Vec<Option<Arc<Node>>>;

    fn nodes_of(c: &mut Cluster) -> Nodes {
        std::mem::take(&mut c.nodes).into_iter().map(Some).collect()
    }

    async fn stop(nodes: &mut Nodes, i: usize) {
        nodes[i].take().unwrap().shutdown().await;
    }

    async fn start(c: &Cluster, nodes: &mut Nodes, i: usize) {
        let n = Node::open(c.cfgs[i].clone()).await.unwrap();
        n.spawn_listeners().await.unwrap();
        nodes[i] = Some(n);
    }

    async fn wipe(c: &Cluster, nodes: &mut Nodes, i: usize) {
        stop(nodes, i).await;
        std::fs::remove_dir_all(&c.cfgs[i].data_dir).unwrap();
    }

    async fn append(nodes: &Nodes, copies: u8, stream: &str) -> Ack {
        let n = nodes[2].as_ref().unwrap();
        n.append(copies, plain(stream, 0)).await
    }

    /// Why (rule `empty_asks`): the node acknowledged a plain writer's batch, `copies` 1, on a
    /// stream whose owner went on appending: the owner's log and a writer's, both acknowledged.
    /// So whether the owner has appended or only claimed, and whether repair has run; a stream
    /// no owner claimed takes the batch, and the owner goes on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_wiped_node_takes_no_plain_batch_of_an_owned_stream() {
        for (appends, passes) in [(false, false), (true, false), (true, true)] {
            let mut c = cluster_of(3, 3).await;
            let mut nodes = nodes_of(&mut c);
            let mut o = Owner::takeover_on(c.mc.clone(), 0, "wiped/s", 1)
                .await
                .unwrap();
            if appends {
                o.append(&[(0, &Bytes::from_static(b"0"))]).await.unwrap();
            }
            wipe(&c, &mut nodes, 2).await;
            start(&c, &mut nodes, 2).await;
            for _ in 0..if passes { 3 } else { 0 } {
                for n in nodes.iter().flatten() {
                    n.repair_pass().await;
                }
            }
            for copies in [1, 2] {
                let ack = append(&nodes, copies, "wiped/s").await;
                assert_eq!(
                    ack.status,
                    AckStatus::Rejected,
                    "{appends} {passes} {ack:?}"
                );
            }
            let ack = append(&nodes, 1, "wiped/none").await;
            assert_eq!(ack.status, AckStatus::Ok);
            o.append(&[(9, &Bytes::from_static(b"9"))]).await.unwrap();
        }
    }

    /// Whether node `i` has heard enough of its list since it started (`Node::look`).
    fn looked(nodes: &Nodes, i: usize) -> bool {
        let m = nodes[i].as_ref().unwrap().local.metrics();
        m.lines().any(|l| l == "leader0_looked 1")
    }

    /// A stream that node `on` holds, and none of `off` does.
    async fn placed(c: &Cluster, on: usize, off: &[usize]) -> String {
        for i in 0.. {
            let s = format!("wiped/{i}");
            let ids = c.mc.nodes_of(&s, 0).await.unwrap();
            let is = |n: usize| ids.iter().any(|x| x.1 as usize == n);
            if is(on) && !off.iter().any(|&n| is(n)) {
                return s;
            }
        }
        unreachable!()
    }

    /// What node 2 answers a plain batch node `from` passes it for `stream`.
    async fn replicated(c: &Cluster, from: u32, stream: &str) -> AckStatus {
        let to = format!("tcp://{}", c.cfgs[2].listen_tcp.unwrap());
        let to = to.parse().unwrap();
        let conn = leader0_cluster::transport::connect(&to, PATIENCE);
        let conn = conn.await.unwrap();
        let hello = Hello {
            token: "t".into(),
            node_id: Some(from),
            incarnation: Some(1),
            protocol: Some(PEER_PROTOCOL),
        };
        let hello = serde_json::to_vec(&hello).unwrap().into();
        conn.call(Kind::Hello, hello, PATIENCE).await.unwrap();
        let body = encode_replicate(from, &plain(stream, 0));
        let f = conn.call(Kind::Replicate, body, PATIENCE).await.unwrap();
        Ack::decode(f.body).unwrap().status
    }

    /// Why (rule `empty_asks`): the node knows of no fence until a node of the stream said so. It
    /// has heard a peer, which holds none of the stream, and acknowledges no plain batch of it,
    /// its own or a peer's; nor once it holds another stream's and was started again, by the
    /// record that it had lost its disk.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_wiped_node_takes_no_plain_batch_before_a_node_told_it_its_fences() {
        // (nodes 3 and 4 stay up, more than half with node 2, and hold none of `s`)
        let mut c = cluster_of(5, 3).await;
        let (s, other) = (placed(&c, 2, &[3, 4]).await, placed(&c, 3, &[0, 4]).await);
        let mut nodes = nodes_of(&mut c);
        let _o = Owner::takeover_on(c.mc.clone(), 0, &s, 1).await.unwrap();
        wipe(&c, &mut nodes, 2).await;
        stop(&mut nodes, 0).await;
        stop(&mut nodes, 1).await;
        for _ in 0..2 {
            start(&c, &mut nodes, 2).await;
            assert_eq!(append(&nodes, 1, &s).await.status, AckStatus::Unknown);
            assert_eq!(replicated(&c, 0, &s).await, AckStatus::Unknown);
            // (node 3 holds this one, and says it has no fence of it)
            // (the second time a Duplicate: it has the batch)
            assert!(append(&nodes, 1, &other).await.is_success());
            stop(&mut nodes, 2).await;
        }
        start(&c, &mut nodes, 2).await;
        // (one of them is enough)
        start(&c, &mut nodes, 1).await;
        assert_eq!(append(&nodes, 1, &s).await.status, AckStatus::Rejected);
        assert_eq!(replicated(&c, 0, &s).await, AckStatus::Rejected);
    }

    /// Why: a peer says its fences a page at a time, and a wiped node that stopped at the first
    /// took a plain batch of a stream named past it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_wiped_node_takes_every_page_of_a_peer_s_fences() {
        use futures::StreamExt;
        let mut c = cluster_of(3, 3).await;
        let mut nodes = nodes_of(&mut c);
        let peers: Vec<_> = nodes[..2].iter().flatten().cloned().collect();
        let promises = (0..4100).flat_map(|i| peers.iter().map(move |n| (i, n)));
        futures::stream::iter(promises)
            .map(|(i, n)| {
                n.local.owned_control(Control::Promise {
                    stream: format!("wiped/{i:04}"),
                    epoch: 1,
                })
            })
            .buffer_unordered(512)
            .for_each(|r| async { drop(r.unwrap()) })
            .await;
        wipe(&c, &mut nodes, 2).await;
        start(&c, &mut nodes, 2).await;
        for s in ["wiped/0000", "wiped/4099"] {
            assert_eq!(append(&nodes, 1, s).await.status, AckStatus::Rejected);
        }
    }

    /// Why: a peer the list has just placed the stream on holds no fence of it till it settles.
    /// That it names none is no word of an owner, and the wiped node took a plain batch by it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_wiped_node_does_not_go_by_a_peer_new_to_the_stream() {
        let mut c = cluster_of(4, 3).await;
        let s = placed(&c, 2, &[3]).await;
        let mut nodes = nodes_of(&mut c);
        let _o = Owner::takeover_on(c.mc.clone(), 0, &s, 1).await.unwrap();
        // node 3 in the place of node 0
        let list = (1..4).map(|i| Member {
            group: None,
            id: i as u32,
            domain: c.cfgs[i].domain.clone(),
            addr: format!("tcp://{}", c.cfgs[i].listen_tcp.unwrap()),
        });
        let rules = Rules {
            zones: false,
            groups: Default::default(),
            scheme: PLACEMENT_SCHEME,
            target_copies: 3,
            copies: Default::default(),
            owned: Default::default(),
            keys: Default::default(),
        };
        wipe(&c, &mut nodes, 2).await;
        stop(&mut nodes, 0).await;
        stop(&mut nodes, 1).await;
        // (with no node up that holds the owner's log: it takes the fence with it as it settles)
        let joins = nodes[3].as_ref().unwrap();
        assert!(joins.adopt_list(1, list.collect(), rules).await.unwrap());
        start(&c, &mut nodes, 2).await;
        assert_eq!(append(&nodes, 1, &s).await.status, AckStatus::Unknown);
        assert!(
            looked(&nodes, 2),
            "it is refused for its fence, not for its look"
        );
        start(&c, &mut nodes, 1).await;
        // (node 1 is asked once its link is back)
        let mut said = AckStatus::Unknown;
        for _ in 0..200 {
            said = append(&nodes, 1, &s).await.status;
            if said != AckStatus::Unknown {
                break;
            }
            nodes[2].as_ref().unwrap().repair_pass().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(said, AckStatus::Rejected);
    }

    /// Why (OwnedSettle rule `same_or_newer`): a peer that still goes by the older list, which
    /// does not place the stream on it, says it settled and names no fence. The wiped node, on
    /// the newer list, took that for no owner's word, and acknowledged a plain batch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_wiped_node_does_not_go_by_a_peer_on_an_older_list() {
        let mut c = cluster_of(4, 3).await;
        let s = placed(&c, 2, &[3]).await;
        let mut nodes = nodes_of(&mut c);
        let _o = Owner::takeover_on(c.mc.clone(), 0, &s, 1).await.unwrap();
        let list = (1..4).map(|i| Member {
            group: None,
            id: i as u32,
            domain: c.cfgs[i].domain.clone(),
            addr: format!("tcp://{}", c.cfgs[i].listen_tcp.unwrap()),
        });
        let list: Vec<Member> = list.collect();
        let rules = Rules {
            zones: false,
            groups: Default::default(),
            scheme: PLACEMENT_SCHEME,
            target_copies: 3,
            copies: Default::default(),
            owned: Default::default(),
            keys: Default::default(),
        };
        wipe(&c, &mut nodes, 2).await;
        stop(&mut nodes, 0).await;
        stop(&mut nodes, 1).await;
        start(&c, &mut nodes, 2).await;
        let wiped = nodes[2].as_ref().unwrap();
        assert!(wiped.adopt_list(1, list, rules).await.unwrap());
        assert_eq!(append(&nodes, 1, &s).await.status, AckStatus::Unknown);
        assert!(
            looked(&nodes, 2),
            "it is refused for its fence, not for its look"
        );
    }

    /// The nodes `up` go by list `version`, of the nodes `on`, a stream on `copies` of them.
    async fn list(
        c: &Cluster,
        nodes: &Nodes,
        up: &[usize],
        version: u64,
        on: &[usize],
        copies: u8,
    ) {
        let members = on.iter().map(|&i| Member {
            group: None,
            id: i as u32,
            domain: c.cfgs[i].domain.clone(),
            addr: format!("tcp://{}", c.cfgs[i].listen_tcp.unwrap()),
        });
        let members: Vec<Member> = members.collect();
        let rules = Rules {
            zones: false,
            groups: Default::default(),
            scheme: PLACEMENT_SCHEME,
            target_copies: copies,
            copies: Default::default(),
            owned: Default::default(),
            keys: Default::default(),
        };
        for &i in up {
            let n = nodes[i].as_ref().unwrap();
            let took = n.adopt_list(version, members.clone(), rules.clone());
            assert!(took.await.unwrap(), "node {i}");
        }
    }

    /// Why (rule `joint_fanout`): a node takes a batch of a stream an earlier list alone has it
    /// hold (`Node::takes`), so it takes that stream's fence too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_wiped_node_the_list_leaves_out_takes_no_plain_batch_of_an_owned_stream() {
        let mut c = cluster_of(4, 3).await;
        let s = placed(&c, 2, &[3]).await;
        let mut nodes = nodes_of(&mut c);
        let _o = Owner::takeover_on(c.mc.clone(), 0, &s, 1).await.unwrap();
        // (node 3 knows the fences there are, and takes none after)
        nodes[3].as_ref().unwrap().repair_pass().await;
        wipe(&c, &mut nodes, 2).await;
        list(&c, &nodes, &[0, 1, 3], 1, &[0, 1, 3], 3).await;
        start(&c, &mut nodes, 2).await;
        // (it goes by the list, which leaves it out, before the batch comes)
        nodes[2].as_ref().unwrap().repair_pass().await;
        assert_eq!(replicated(&c, 3, &s).await, AckStatus::Rejected);
        let joins = nodes[3].as_ref().unwrap();
        let ack = joins.append(1, plain(&s, 0)).await;
        assert!(!ack.is_success(), "{ack:?}");
    }

    /// Why: a list that has the wiped node alone hold a stream names no peer to ask, but the
    /// nodes of the list before it may hold its fence.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_wiped_node_alone_with_a_stream_asks_the_nodes_of_the_list_before() {
        // (nodes 3 and 4 stay up, more than half with node 2, and hold none of `s`)
        let mut c = cluster_of(5, 3).await;
        let mut s = String::new();
        for i in 0.. {
            s = format!("wiped/{i}");
            let ids = c.mc.nodes_of(&s, 0).await.unwrap();
            if ids[0].1 == 2 && ids.iter().all(|x| x.1 < 3) {
                break;
            }
        }
        let mut nodes = nodes_of(&mut c);
        let _o = Owner::takeover_on(c.mc.clone(), 0, &s, 1).await.unwrap();
        wipe(&c, &mut nodes, 2).await;
        stop(&mut nodes, 0).await;
        stop(&mut nodes, 1).await;
        list(&c, &nodes, &[3, 4], 1, &[0, 1, 2, 3, 4], 1).await;
        start(&c, &mut nodes, 2).await;
        assert_eq!(append(&nodes, 1, &s).await.status, AckStatus::Unknown);
        assert!(
            looked(&nodes, 2),
            "it is refused for its fence, not for its look"
        );
        start(&c, &mut nodes, 0).await;
        start(&c, &mut nodes, 1).await;
        let mut said = AckStatus::Unknown;
        for _ in 0..200 {
            said = append(&nodes, 1, &s).await.status;
            if said != AckStatus::Unknown {
                break;
            }
            nodes[2].as_ref().unwrap().repair_pass().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(said, AckStatus::Rejected);
    }

    /// Why: a stream the empty node alone holds, by every list it goes by, has no other node to
    /// ask: it takes a plain batch of it while a peer is down.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_empty_node_asks_no_one_of_a_stream_it_alone_ever_held() {
        let mut c = cluster_of(3, 1).await;
        let mut s = String::new();
        for i in 0.. {
            s = format!("wiped/{i}");
            if c.mc.nodes_of(&s, 0).await.unwrap()[0].1 == 2 {
                break;
            }
        }
        let mut nodes = nodes_of(&mut c);
        wipe(&c, &mut nodes, 2).await;
        stop(&mut nodes, 0).await;
        list(&c, &nodes, &[1], 1, &[0, 1, 2], 1).await;
        start(&c, &mut nodes, 2).await;
        assert_eq!(append(&nodes, 1, &s).await.status, AckStatus::Ok);
        let on = nodes[2].as_ref().unwrap().local.store.db().unfenced();
        assert!(on.unwrap(), "it has not heard node 0");
    }

    /// Why (rule `restart_looks`): a peer's batch may come before the wiped node has asked for
    /// the newest list. By its config's it is alone with the stream; by the newest it is not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_wiped_node_looks_before_it_takes_a_peer_s_plain_batch() {
        let mut c = cluster_of(3, 1).await;
        let mut s = String::new();
        for i in 0.. {
            s = format!("wiped/{i}");
            if c.mc.nodes_of(&s, 0).await.unwrap()[0].1 == 2 {
                break;
            }
        }
        let mut nodes = nodes_of(&mut c);
        list(&c, &nodes, &[0, 1, 2], 1, &[0, 1, 2], 3).await;
        for _ in 0..2 {
            for n in nodes.iter().flatten() {
                n.repair_pass().await;
                n.hand_off().await;
            }
        }
        let _o = Owner::takeover_on(c.mc.clone(), 0, &s, 1).await.unwrap();
        wipe(&c, &mut nodes, 2).await;
        // (nor while none answers)
        stop(&mut nodes, 0).await;
        stop(&mut nodes, 1).await;
        start(&c, &mut nodes, 2).await;
        assert_eq!(replicated(&c, 0, &s).await, AckStatus::Unknown);
        start(&c, &mut nodes, 0).await;
        // (it dials a peer it found down again after 250 ms)
        let t = std::time::Instant::now();
        let mut said = replicated(&c, 0, &s).await;
        while said == AckStatus::Unknown && t.elapsed() < Duration::from_secs(20) {
            tokio::time::sleep(Duration::from_millis(20)).await;
            said = replicated(&c, 0, &s).await;
        }
        assert_eq!(said, AckStatus::Rejected);
    }

    /// Why: every config's list is of version 0. A peer whose config names other nodes than the
    /// empty node's may not hold the stream, and that it names no fence is no word of an owner.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_empty_node_does_not_go_by_a_peer_whose_config_names_other_nodes() {
        let mut c = cluster_of(4, 2).await;
        let mut nodes = nodes_of(&mut c);
        for i in 0..4 {
            wipe(&c, &mut nodes, i).await;
        }
        // (nodes 0 to 2, and node 3 with node 2 alone: by its config the two hold every stream)
        c.cfgs[3].peers.retain(|p| p.id == 2);
        for i in 0..3 {
            c.cfgs[i].peers.retain(|p| p.id != 3);
            start(&c, &mut nodes, i).await;
        }
        let mut owned = None;
        for s in (0..200).map(|i| format!("wiped/{i}")) {
            let o = Owner::takeover_on(c.mc.clone(), 0, &s, 1).await;
            let fence = |i: usize| {
                nodes[i]
                    .as_ref()
                    .unwrap()
                    .local
                    .owned
                    .get(&s)
                    .unwrap()
                    .fence
            };
            if o.is_ok() && fence(2) == 0 {
                owned = Some(s);
                break;
            }
        }
        let s = owned.expect("a stream nodes 0 and 1 hold");
        start(&c, &mut nodes, 3).await;
        let ack = nodes[3].as_ref().unwrap().append(1, plain(&s, 0)).await;
        assert!(!ack.is_success(), "{ack:?}");
        // (by a list they all go by it takes a stream no owner holds)
        list(&c, &nodes, &[0, 1, 2, 3], 1, &[0, 1, 2, 3], 4).await;
        let joins = nodes[3].as_ref().unwrap();
        let ack = joins.append(1, plain("wiped/none", 0)).await;
        assert_eq!(ack.status, AckStatus::Ok);
    }

    /// Why: a node that ran on its own lost no fence. Once a list gives it peers, it waits for
    /// none that is down.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_ran_alone_waits_for_no_peer_s_fences_once_it_has_some() {
        let mut c = cluster_of(3, 3).await;
        let mut nodes = nodes_of(&mut c);
        wipe(&c, &mut nodes, 2).await;
        c.cfgs[2].peers.clear();
        start(&c, &mut nodes, 2).await;
        assert_eq!(append(&nodes, 1, "wiped/a").await.status, AckStatus::Ok);
        stop(&mut nodes, 0).await;
        list(&c, &nodes, &[1, 2], 1, &[0, 1, 2], 3).await;
        assert_eq!(append(&nodes, 1, "wiped/b").await.status, AckStatus::Ok);
    }

    /// Why: a wiped node started with a config that names no peer, an operator's slip, has none
    /// to ask, and may have lost a fence all the same: started again with its peers it asks them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_wiped_node_started_once_with_no_peers_asks_them_when_it_has_them() {
        let mut c = cluster_of(3, 3).await;
        let mut nodes = nodes_of(&mut c);
        let _o = Owner::takeover_on(c.mc.clone(), 0, "wiped/s", 1).await;
        wipe(&c, &mut nodes, 2).await;
        let peers = std::mem::take(&mut c.cfgs[2].peers);
        for i in 0..2 {
            start(&c, &mut nodes, 2).await;
            nodes[2].as_ref().unwrap().repair_pass().await;
            let ack = append(&nodes, 1, &format!("wiped/none/{i}")).await;
            assert_eq!(ack.status, AckStatus::Ok);
            stop(&mut nodes, 2).await;
        }
        c.cfgs[2].peers = peers;
        start(&c, &mut nodes, 2).await;
        let ack = append(&nodes, 1, "wiped/s").await;
        assert_eq!(ack.status, AckStatus::Rejected);
    }

    /// Why: a stream whose class takes no owner since refuses a promise, and the wiped node took
    /// no peer's fences at all for it: it answered every plain batch Unknown from then on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fence_of_a_class_no_owner_writes_holds_up_no_other_stream() {
        let mut c = cluster_of(3, 3).await;
        let mut nodes = nodes_of(&mut c);
        for s in ["wiped/s", "latest/s"] {
            Owner::takeover_on(c.mc.clone(), 0, s, 1).await.unwrap();
        }
        wipe(&c, &mut nodes, 2).await;
        let class = leader0_node::node::StreamConfig {
            compacted: true,
            ..Default::default()
        };
        c.cfgs[2].streams.insert("latest/s".into(), class);
        start(&c, &mut nodes, 2).await;
        assert_eq!(
            append(&nodes, 1, "wiped/s").await.status,
            AckStatus::Rejected
        );
        assert_eq!(append(&nodes, 1, "wiped/none").await.status, AckStatus::Ok);
    }

    /// Why (`fences::fence_of`): a claim one node promised and another refused owns nothing. A
    /// node wiped since took no fence for it, and two copies of a plain batch can still be had.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_wiped_node_takes_no_fence_of_a_claim_that_failed() {
        let mut c = cluster_of(3, 3).await;
        let mut nodes = nodes_of(&mut c);
        let promise = Control::Promise {
            stream: "wiped/s".into(),
            epoch: 1,
        };
        ask(&c, 0, promise).await;
        wipe(&c, &mut nodes, 2).await;
        start(&c, &mut nodes, 2).await;
        let ack = append(&nodes, 2, "wiped/s").await;
        assert_eq!((ack.status, ack.copies), (AckStatus::Ok, 2));
    }

    /// Why (`take_fences`): so though its nodes answered one after the other, the one that
    /// promised last. Judged by its answer alone, the fence shut the wiped node too, and no two
    /// nodes were left to take a plain batch of a stream nobody owns.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_failed_claim_s_fence_is_told_from_an_owner_s_by_every_answer_so_far() {
        let mut c = cluster_of(3, 3).await;
        let mut nodes = nodes_of(&mut c);
        let promise = Control::Promise {
            stream: "wiped/s".into(),
            epoch: 1,
        };
        ask(&c, 0, promise).await;
        wipe(&c, &mut nodes, 2).await;
        stop(&mut nodes, 0).await;
        start(&c, &mut nodes, 2).await;
        nodes[2].as_ref().unwrap().repair_pass().await;
        start(&c, &mut nodes, 0).await;
        // (node 0 is asked again once its link is back)
        let n = nodes[2].as_ref().unwrap();
        for _ in 0..200 {
            if !n.local.store.db().unfenced().unwrap() {
                break;
            }
            n.repair_pass().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(!n.local.store.db().unfenced().unwrap());
        let ack = append(&nodes, 2, "wiped/s").await;
        assert_eq!((ack.status, ack.copies), (AckStatus::Ok, 2));
    }
}

/// Nodes that came back with nothing, as a list changes the stream's nodes (OwnedSettle rules
/// `emptied_waits`, `emptied_looks`: crates/models/src/owned_settle.rs).
mod model_wiped_settle {
    use super::*;
    use leader0_client::owned::Owner;

    struct T {
        c: Cluster,
        n: Vec<Option<Arc<Node>>>,
    }
    const S: &str = "wiped/settle";

    impl T {
        async fn new(nodes: u32, copies: u8) -> T {
            let mut c = cluster_of(nodes, copies).await;
            let n = std::mem::take(&mut c.nodes).into_iter().map(Some).collect();
            T { c, n }
        }
        async fn stop(&mut self, i: usize) {
            self.n[i].take().unwrap().shutdown().await;
        }
        async fn start(&mut self, i: usize) {
            let n = Node::open(self.c.cfgs[i].clone()).await.unwrap();
            n.spawn_listeners().await.unwrap();
            self.n[i] = Some(n);
        }
        async fn wipe(&mut self, i: usize) {
            if self.n[i].is_some() {
                self.stop(i).await;
            }
            std::fs::remove_dir_all(&self.c.cfgs[i].data_dir).unwrap();
        }
        async fn claim(&self, i: usize, epoch: u64) -> Result<Owner, String> {
            let o = Owner::takeover_on(self.c.mc.clone(), i, S, epoch).await;
            o.map_err(|e| format!("{e:#}"))
        }
        /// A claim that must go through: links to a node just started may need a retry.
        async fn claims(&self, i: usize, from: u64) -> Owner {
            let end = std::time::Instant::now() + PATIENCE;
            for epoch in from.. {
                match self.claim(i, epoch).await {
                    Ok(o) => return o,
                    Err(e) => assert!(std::time::Instant::now() < end, "never claimed: {e}"),
                }
                self.passes(1).await;
            }
            unreachable!()
        }
        async fn passes(&self, k: usize) {
            for _ in 0..k {
                for n in self.n.iter().flatten() {
                    n.repair_pass().await;
                    n.hand_off().await;
                }
            }
        }
        async fn pass(&self, i: usize, k: usize) {
            for _ in 0..k {
                self.n[i].as_ref().unwrap().repair_pass().await;
            }
        }
        async fn list(&self, v: u64, on: &[usize], copies: u8) {
            for n in self.n.iter().flatten() {
                let m = on.iter().map(|&i| Member {
                    id: i as u32,
                    domain: self.c.cfgs[i].domain.clone(),
                    addr: format!("tcp://{}", self.c.cfgs[i].listen_tcp.unwrap()),
                    group: None,
                });
                let rules = Rules {
                    zones: false,
                    scheme: PLACEMENT_SCHEME,
                    target_copies: copies,
                    copies: Default::default(),
                    owned: Default::default(),
                    groups: vec![],
                    keys: Default::default(),
                };
                n.adopt_list(v, m.collect(), rules).await.unwrap();
            }
        }
        async fn is_settled(&self, i: usize) -> bool {
            let ask = Control::Placement {
                have: None,
                last: None,
            };
            let r = self.c.mc.control(i, &ask).await;
            matches!(r, Ok(ControlResp::Placement { settled: true, .. }))
        }
        async fn settle(&self, on: &[usize]) {
            let end = std::time::Instant::now() + Duration::from_secs(40);
            loop {
                let mut left = vec![];
                for &i in on {
                    if !self.is_settled(i).await {
                        left.push(i);
                    }
                }
                if left.is_empty() {
                    return;
                }
                assert!(std::time::Instant::now() < end, "{left:?} never settle");
                self.passes(1).await;
            }
        }
    }

    async fn put(o: &mut Owner) -> Result<u64, String> {
        o.append(&[(0, b"x")]).await.map_err(|e| format!("{e:#}"))
    }

    /// Five nodes, list 1 on 0 to 2. Event 0 is on nodes 1 and 2; node 2's disk is lost, node 1 is
    /// down, and node 0 has no word of it. By list 2 no claim goes through till node 1 is back.
    /// `off`: list 2 leaves node 2 out too. `part`: it caught up from node 0 first, else from node 1,
    /// for a moment.
    async fn lost_with_two_down(off: bool, part: bool) {
        let nodes = if off { 5 } else { 4 };
        let mut t = T::new(nodes, 3).await;
        t.list(1, &[0, 1, 2], 3).await;
        t.settle(&[0, 1, 2]).await;
        let mut o = t.claim(1, 1).await.unwrap();
        o.told().await;
        t.stop(0).await;
        put(&mut o).await.unwrap();
        t.stop(1).await;
        t.wipe(2).await;
        t.start(0).await;
        t.start(2).await;
        if part {
            t.pass(2, 5).await;
        }
        let (on, up): (&[usize], &[usize]) = match off {
            true => (&[0, 3, 4], &[0, 2, 3, 4]),
            false => (&[0, 2, 3], &[0, 2, 3]),
        };
        t.list(2, on, 3).await;
        if off && !part {
            t.start(1).await;
            t.pass(2, 1).await;
            t.stop(1).await;
        }
        t.passes(20).await;
        let r = t.claim(0, 2).await.map(|o| o.len());
        assert!(r.is_err(), "claimed at {r:?} beside event 0");
        t.start(1).await;
        t.settle(up).await;
        assert_eq!(t.claims(0, 3).await.len(), 1, "numbers over an event");
    }

    /// Why (rule `emptied_waits`): a node that stays, and lost its disk, is no word of the event.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_stays_and_lost_its_disk_is_no_word_of_an_event() {
        lost_with_two_down(false, false).await
    }

    /// Why (rule `emptied_waits`): nor is one the list leaves out, which takes no log of the stream
    /// from those it hears.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_left_out_that_lost_its_disk_is_no_word_of_an_event() {
        lost_with_two_down(true, false).await
    }

    /// Why (rule `emptied_waits`): nor as it holds the owner's log, from a node without the event.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_log_taken_from_a_node_without_the_event_is_no_word_of_it() {
        lost_with_two_down(true, true).await
    }

    /// Why: two of a stream's three nodes lost their disks and no list has them any more. Those of
    /// the new list wait for the second, and once every node of the old one answered they settle:
    /// that they are no witnesses keeps none waiting for good.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn every_node_of_a_list_heard_is_enough_though_two_lost_their_disks() {
        let mut t = T::new(5, 3).await;
        t.list(1, &[0, 1, 2], 3).await;
        t.settle(&[0, 1, 2]).await;
        let mut o = t.claim(0, 1).await.unwrap();
        put(&mut o).await.unwrap();
        t.wipe(1).await;
        t.wipe(2).await;
        t.start(1).await;
        t.list(2, &[0, 3, 4], 3).await;
        t.passes(10).await;
        assert!(
            !t.is_settled(3).await,
            "settled with one of two empty nodes heard"
        );
        t.start(2).await;
        t.settle(&[0, 3, 4]).await;
        assert_eq!(t.claims(0, 2).await.len(), 1, "numbers over an event");
    }

    /// Why: node 3 lost its disk and joins the stream, and is asked for its copy as the others settle.
    /// One that refused till it had settled would wait for them as they wait for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_with_nothing_answers_those_that_settle() {
        let mut t = T::new(4, 3).await;
        t.list(1, &[0, 1, 2], 3).await;
        t.settle(&[0, 1, 2]).await;
        let mut o = t.claim(0, 1).await.unwrap();
        t.stop(2).await;
        put(&mut o).await.unwrap();
        t.wipe(3).await;
        t.start(3).await;
        t.list(2, &[0, 1, 3], 3).await;
        t.settle(&[0, 1, 3]).await;
        t.stop(0).await;
        assert_eq!(t.claims(1, 2).await.len(), 1, "numbers over an event");
    }

    /// Why: node 4 lost its disk and node 1, which list 2 leaves out, is gone for good: it waits for no
    /// log of node 1.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_lost_its_disk_waits_for_none_taken_out() {
        let mut t = T::new(5, 5).await;
        t.list(1, &[0, 1, 2, 3, 4], 5).await;
        t.settle(&[0, 1, 2, 3, 4]).await;
        let mut o = t.claim(0, 1).await.unwrap();
        put(&mut o).await.unwrap();
        t.wipe(4).await;
        t.start(4).await;
        t.stop(1).await;
        t.list(2, &[0, 2, 3, 4], 5).await;
        t.settle(&[0, 2, 3, 4]).await;
        assert_eq!(t.claims(0, 2).await.len(), 1, "numbers over an event");
    }
}
