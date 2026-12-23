//! Forks of owned streams (`leader0_client_agents::fork`) on a node of the agents' build
//! (`LocalNode<Agents>`) over TCP.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

use bytes::Bytes;
use leader0_node::client::MeshClient;
use leader0_node::proto::*;
use leader0_node_agents::Node;
use proptest::prelude::*;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// The longest a step here waits for what it means: the client's answer, a delete asked again
/// until it is taken. The node stores through fsyncs, and on a loaded runner a delete took the
/// 5 s the client had ("delete: Err(rpc timeout after 5.000007s)").
const PATIENCE: Duration = Duration::from_secs(120);

struct One {
    addr: String,
    node: Arc<Node>,
    mc: Arc<MeshClient>,
    /// the node's port, held (`test_util::reserve`): no other test takes it
    _held: tokio::net::TcpSocket,
    _dir: tempfile::TempDir,
}

async fn one() -> One {
    let dir = tempfile::tempdir().unwrap();
    let (held, at) = leader0_node::test_util::reserve();
    let mut c = leader0_node::test_util::single(0, "a", dir.path().join("n0"), "t".into());
    c.listen_tcp = Some(at);
    c.rpc_timeout_ms = PATIENCE.as_millis() as u64;
    c.segment_size = 1 << 20;
    let node = Node::open_as(c).await.unwrap();
    node.spawn_listeners().await.unwrap();
    let addr = format!("tcp://{at}");
    let mc = MeshClient::new(vec![addr.parse().unwrap()], "t".into()).unwrap();
    let mut mc = Arc::into_inner(mc).unwrap();
    mc.rpc_timeout = PATIENCE;
    One {
        addr,
        node,
        mc: Arc::new(mc),
        _held: held,
        _dir: dir,
    }
}

/// The node's copy's answer to an owner's request `c` (its fence, its log, how far it holds
/// it), as the node's own owner asks it: a client's is refused, since the owner runs on the
/// node (`OWNER_MOVED`).
async fn ask(cl: &One, c: Control) -> (u64, Vec<(u64, u64)>, u64) {
    match cl.node.owned_control(c).await.unwrap() {
        ControlResp::Copy {
            fence,
            log,
            held,
            refused: None,
            ..
        } => (fence, log, held),
        r => panic!("{r:?}"),
    }
}

/// Events of `stream` (time, payload) from its first, by its owner at epoch 1, that the node
/// holds and no reader was told of yet (the owner's `acked` not sent).
async fn untold(c: &One, stream: &str, evs: &[(u64, &[u8])]) {
    let log = LogId {
        stream: stream.into(),
        writer: OWNER.into(),
        epoch: 1,
    };
    let promise = Control::Promise {
        stream: stream.into(),
        epoch: 1,
    };
    ask(c, promise).await;
    let own = Control::Own {
        stream: stream.into(),
        epoch: 1,
        log: vec![(1, 0)],
        batch: Some(Batch::encode(&log, 0, evs).unwrap().to_vec()),
        gone: 0,
        acked: 0,
        ckpt: None,
        handed: false,
    };
    assert_eq!(ask(c, own).await.2, evs.len() as u64);
}

/// What the node's copy of `stream` answers (`Control::Owned`): its fence and its log.
async fn copy(c: &One, stream: &str) -> (u64, Vec<(u64, u64)>) {
    let owned = Control::Owned {
        stream: stream.into(),
    };
    let (fence, log, _) = ask(c, owned).await;
    (fence, log)
}

static C: OnceLock<(tokio::runtime::Runtime, One)> = OnceLock::new();
static CASE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn shared() -> &'static (tokio::runtime::Runtime, One) {
    C.get_or_init(|| {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let c = rt.block_on(one());
        (rt, c)
    })
}

/// What a reader with its own cursor reads of the stream, by sequence number.
async fn read_node(c: &One, stream: &str) -> Result<BTreeMap<u64, Bytes>, String> {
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
            c.mc.call(0, Kind::Control, body)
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
                    return Err(format!("seq {seq} twice"));
                }
            }
            cursor.insert((x.id.log.writer.clone(), x.id.log.epoch), x.end_seq());
        }
    }
}

/// Forks by copy on a node over TCP, against the model's steps
/// (`crates/models/src/fork.rs`, `Forks`): A's owner appends and is taken over, fork attempts
/// of A at `at` to B are cut short at any point (the client gone mid-fork) and retried,
/// another client claims B and writes, and the fork's owner writes B's own events. After
/// every step a reader reads, of B, A's committed events each at its number and
/// a fork event only at its `at` after all of them (`CommittedOnly`, `NoSuperseded`,
/// `PrefixIntact`, `Provenance`); an owner of B a newer claim superseded is refused
/// (`Fenced`); and a fork with nothing in its way finishes.
mod model_fork {
    use super::*;
    use leader0_client::owned::Owner;
    use leader0_client_agents::{ClientExt, ForkRefused, fork_event};

    /// `leader0_client_agents::fork`, its owner.
    async fn fork(
        cl: &leader0_client::Client,
        from: &str,
        at: u64,
        to: &str,
        epoch: u64,
    ) -> leader0_client::Result<Option<Owner>> {
        Ok(leader0_client_agents::fork(cl, from, at, to, epoch)
            .await?
            .0)
    }

    #[derive(Clone, Debug)]
    enum Step {
        AAppend,
        ATakeover,
        /// A fork attempt: at the walk's `at` or one past it, cut short after this many µs.
        Fork(bool, Option<u64>),
        Claim,
        Own,
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => Just(Step::AAppend),
            1 => Just(Step::ATakeover),
            4 => (prop::bool::weighted(0.15), prop::option::of(0u64..30_000))
                .prop_map(|(o, cut)| Step::Fork(o, cut)),
            1 => Just(Step::Claim),
            2 => Just(Step::Own),
        ]
    }

    fn client(c: &One) -> leader0_client::Client {
        leader0_client::Client::connect_with_timeout(&[&c.addr], "t", PATIENCE).unwrap()
    }

    /// Until the node's readers read `want` of `stream` (an owner tells the node what is
    /// acknowledged in the background).
    async fn told(c: &One, stream: &str, want: &[Bytes]) {
        let want: BTreeMap<u64, Bytes> = (want.iter().cloned().enumerate())
            .map(|(i, p)| (i as u64, p))
            .collect();
        let end = std::time::Instant::now() + Duration::from_secs(10);
        while read_node(c, stream).await.unwrap() != want {
            assert!(std::time::Instant::now() < end, "{stream} is read short");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn fail(e: impl std::fmt::Display) -> TestCaseError {
        TestCaseError::fail(e.to_string())
    }

    async fn walk(c: &One, at: u64, steps: Vec<Step>) -> Result<(), TestCaseError> {
        let n = CASE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (a_name, b_name) = (format!("f/{n}/a"), format!("f/{n}/b"));
        let cl = client(c);
        let mut a_epoch = 1;
        let mut a = Owner::takeover(c.mc.clone(), &a_name, a_epoch)
            .await
            .map_err(fail)?;
        let mut a_acked: Vec<Bytes> = vec![];
        // B's claims by epoch: the fork's owner, and whether a newer claim superseded it
        // (None: it may have, by an attempt cut short)
        let mut b_epoch = 0u64;
        let mut pen: Option<(Owner, Option<bool>)> = None;
        // B holds what a fork at `at` refuses: another's event, or a copy past `at`
        let mut other = false;
        let mut e = 0u64;
        for st in steps {
            e += 1;
            match &st {
                Step::AAppend => {
                    let p = Bytes::from(format!("a{e}"));
                    a.append(&[(e, &p)]).await.map_err(fail)?;
                    a_acked.push(p);
                    told(c, &a_name, &a_acked).await;
                }
                Step::ATakeover => {
                    a_epoch += 1;
                    let old = std::mem::replace(
                        &mut a,
                        Owner::takeover(c.mc.clone(), &a_name, a_epoch)
                            .await
                            .map_err(fail)?,
                    );
                    // the superseded owner's late event is refused, and never read
                    let mut old = old;
                    prop_assert!(old.append(&[(e, b"late")]).await.is_err());
                    told(c, &a_name, &a_acked).await;
                }
                Step::Fork(past, cut) => {
                    let at = at + *past as u64;
                    b_epoch += 1;
                    let f = fork(&cl, &a_name, at, &b_name, b_epoch);
                    let r = match cut {
                        Some(us) => tokio::time::timeout(Duration::from_micros(*us), f)
                            .await
                            .ok(),
                        None => Some(f.await),
                    };
                    // a copy past the walk's `at` is in B's way
                    other |= *past && at <= a_acked.len() as u64;
                    // (whole, or refused before it claims B: no claim; a copy refused or
                    // fenced may have claimed)
                    let claimed = match &r {
                        None => None,
                        Some(Ok(o)) => Some(o.is_some()),
                        Some(Err(e)) => match e.downcast_ref::<ForkRefused>() {
                            Some(ForkRefused::Conflict) => None,
                            Some(_) => Some(false),
                            None => Some(true),
                        },
                    };
                    if let Some(p) = &mut pen {
                        p.1 = match claimed {
                            Some(false) => p.1,
                            Some(true) => Some(true),
                            None => p.1.filter(|&s| s),
                        };
                    }
                    let finished = matches!(r, Some(Ok(_)));
                    match r {
                        None | Some(Ok(None)) => {}
                        Some(Ok(Some(mut o))) => {
                            prop_assert!(at <= a_acked.len() as u64, "forked past A's end");
                            let mut b = vec![];
                            while (b.len() as u64) <= at {
                                let got = o.read(b.len() as u64, 1 << 20).await.map_err(fail)?;
                                prop_assert!(!got.is_empty());
                                b.extend(got.into_iter().map(|e| e.1));
                            }
                            let mut want = a_acked[..at as usize].to_vec();
                            want.push(Bytes::from(fork_event(&a_name, at)));
                            prop_assert_eq!(&b[..=at as usize], &want[..]);
                            if *past {
                                other = true;
                            }
                            // (the fork's owner writes on)
                            let p = Bytes::from(format!("o{e}"));
                            o.append(&[(e, &p)]).await.map_err(fail)?;
                            pen = Some((o, Some(false)));
                        }
                        Some(Err(err)) => match err.downcast_ref::<ForkRefused>() {
                            Some(ForkRefused::BeyondEnd(len)) => {
                                prop_assert_eq!(*len, a_acked.len() as u64);
                                prop_assert!(at > *len);
                            }
                            Some(ForkRefused::Conflict | ForkRefused::Exists) => {
                                prop_assert!(other, "{:#}", err)
                            }
                            r => return Err(fail(format!("{st:?}: {r:?} {err:#}"))),
                        },
                    }
                    // a fork with nothing in its way, not cut short, finishes
                    if cut.is_none() && !other && at <= a_acked.len() as u64 {
                        prop_assert!(finished, "{:?} did not finish", st);
                    }
                }
                Step::Claim => {
                    b_epoch += 1;
                    if let Some(p) = &mut pen {
                        p.1 = Some(true);
                    }
                    let mut o = Owner::takeover(c.mc.clone(), &b_name, b_epoch)
                        .await
                        .map_err(fail)?;
                    o.append(&[(e, format!("x{e}").as_bytes())])
                        .await
                        .map_err(fail)?;
                    other = true;
                }
                Step::Own => {
                    if let Some((o, superseded)) = &mut pen {
                        let r = o.append(&[(e, format!("o{e}").as_bytes())]).await;
                        if let Some(s) = *superseded {
                            prop_assert_eq!(r.is_ok(), !s, "{:?}", r);
                        }
                        *superseded = Some(r.is_err());
                    }
                }
            }
            // what a reader reads of B: A's committed events each at its number, and
            // a fork event only at its `at`, after A's first `at`
            let got = read_node(c, &b_name).await.map_err(fail)?;
            for (&seq, p) in &got {
                let s = String::from_utf8_lossy(p);
                if s.starts_with('a') {
                    prop_assert_eq!(a_acked.get(seq as usize), Some(p), "B's {}", seq);
                }
                if s.starts_with('{') {
                    let v: serde_json::Value = serde_json::from_slice(p).unwrap();
                    let j = v["at"].as_u64().unwrap();
                    prop_assert_eq!(seq, j, "a fork event out of place");
                    for k in 0..j {
                        prop_assert_eq!(got.get(&k), a_acked.get(k as usize), "B's {}", k);
                    }
                }
            }
        }
        Ok(())
    }

    async fn read(o: &Owner) -> Vec<Bytes> {
        o.read(0, u32::MAX)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.1)
            .collect()
    }

    /// Why: a fork copies A's events at their numbers, then its event; a retry after a crash
    /// at any point goes on and gives the same B; one after the fork finished returns it; a
    /// fork at another point, of a plain stream, or past A's end is refused.
    #[test]
    fn a_fork_resumes_returns_and_refuses() {
        let (rt, c) = shared();
        rt.block_on(async {
            let cl = client(c);
            let (a_name, b_name) = ("fx/a", "fx/b");
            let mut a = Owner::takeover(c.mc.clone(), a_name, 1).await.unwrap();
            let events: Vec<Bytes> = (0..5).map(|i| Bytes::from(format!("a{i}"))).collect();
            for (i, p) in events.iter().enumerate() {
                a.append(&[(i as u64, p)]).await.unwrap();
            }
            told(c, a_name, &events).await;
            // a crashed fork's B: A's first two copied, no fork event
            let mut b = Owner::takeover(c.mc.clone(), b_name, 1).await.unwrap();
            b.append(&[(0, &events[0]), (1, &events[1])]).await.unwrap();
            let mut o = fork(&cl, a_name, 3, b_name, 2).await.unwrap().unwrap();
            assert_eq!(o.len(), 4);
            let fe = Bytes::from(fork_event(a_name, 3));
            let mut want = events[..3].to_vec();
            want.push(fe.clone());
            assert_eq!(read(&o).await, want);
            // the superseded crashed fork is fenced
            assert!(b.append(&[(9, b"late")]).await.is_err());
            o.append(&[(9, b"own")]).await.unwrap();
            // a retry finds it whole, and leaves its owner be, its own event kept
            assert!(fork(&cl, a_name, 3, b_name, 3).await.unwrap().is_none());
            o.append(&[(10, b"own")]).await.unwrap();
            want.extend([Bytes::from_static(b"own"), Bytes::from_static(b"own")]);
            assert_eq!(read(&o).await, want);
            let refused = |r: leader0_client::Result<Option<Owner>>| {
                r.err()
                    .and_then(|e| e.downcast_ref::<ForkRefused>().copied())
            };
            assert_eq!(
                refused(fork(&cl, a_name, 2, b_name, 4).await),
                Some(ForkRefused::Conflict)
            );
            assert_eq!(
                refused(fork(&cl, a_name, 6, "fx/c", 1).await),
                Some(ForkRefused::BeyondEnd(5))
            );
            // a plain stream
            let mut p = cl.producer("fx/plain", "w");
            p.send(0, b"", b"plain");
            p.sync().await.unwrap();
            assert_eq!(
                refused(fork(&cl, "fx/plain", 1, "fx/d", 1).await),
                Some(ForkRefused::NotOwned)
            );
            // a fork at 0: its event alone
            let o = fork(&cl, a_name, 0, "fx/e", 1).await.unwrap().unwrap();
            assert_eq!(read(&o).await, vec![Bytes::from(fork_event(a_name, 0))]);
        });
    }

    /// Why: a fork that is refused, or that finds its B whole, takes nothing over: B's owner
    /// writes on (a fork that took B over before it looked would fence a live writer only to
    /// refuse). B that exists and is no fork of A, a writer's stream or
    /// another owner's, is refused, and keeps its own; so is a prefix that matches A's bytes
    /// but not their times. A fork far past A's end is refused before anything is read or
    /// claimed, and two forks of one B at once leave it this fork.
    #[test]
    fn a_fork_fences_no_owner_it_does_not_write_for() {
        let (rt, c) = shared();
        rt.block_on(async {
            let cl = client(c);
            let a_name = "fr/a";
            let mut a = Owner::takeover(c.mc.clone(), a_name, 1).await.unwrap();
            let events: Vec<Bytes> = (0..3).map(|i| Bytes::from(format!("a{i}"))).collect();
            for (i, p) in events.iter().enumerate() {
                a.append(&[(i as u64, p)]).await.unwrap();
            }
            told(c, a_name, &events).await;
            let refused = |r: leader0_client::Result<Option<Owner>>| {
                r.err()
                    .and_then(|e| e.downcast_ref::<ForkRefused>().copied())
            };
            let mut o = fork(&cl, a_name, 2, "fr/b", 1).await.unwrap().unwrap();
            o.append(&[(9, b"own")]).await.unwrap();
            assert_eq!(
                refused(fork(&cl, a_name, 1, "fr/b", 2).await),
                Some(ForkRefused::Conflict)
            );
            assert!(fork(&cl, a_name, 2, "fr/b", 3).await.unwrap().is_none());
            o.append(&[(9, b"own")])
                .await
                .expect("B's owner was fenced");
            // a writer's stream
            let mut p = cl.producer("fr/plain", "w");
            p.send(0, b"", b"plain");
            p.sync().await.unwrap();
            assert_eq!(
                refused(fork(&cl, a_name, 2, "fr/plain", 1).await),
                Some(ForkRefused::Exists)
            );
            let copies = copy(c, "fr/plain").await;
            assert!(
                copies.1.is_empty(),
                "the writer's stream was taken over: {copies:?}"
            );
            // another owner's stream, and one with A's bytes at other times
            for (name, ev) in [
                ("fr/other", (0, &b"x"[..])),
                ("fr/times", (99, &events[0][..])),
            ] {
                let mut x = Owner::takeover(c.mc.clone(), name, 1).await.unwrap();
                x.append(&[ev]).await.unwrap();
                told(c, name, &[Bytes::copy_from_slice(ev.1)]).await;
                assert_eq!(
                    refused(fork(&cl, a_name, 2, name, 2).await),
                    Some(ForkRefused::Exists)
                );
                x.append(&[(1, b"y")]).await.expect("its owner was fenced");
            }
            // another owner's event the node holds and no reader was told of yet: B is no
            // fork, and its owner is not fenced
            untold(c, "fr/untold", &[(0, b"1/0")]).await;
            assert_eq!(
                refused(fork(&cl, a_name, 2, "fr/untold", 2).await),
                Some(ForkRefused::Exists)
            );
            let (fence, _) = copy(c, "fr/untold").await;
            assert_eq!(fence, 1, "the untold owner was fenced");
            // far past A's end: refused at once, nothing claimed
            let t = std::time::Instant::now();
            assert_eq!(
                refused(fork(&cl, a_name, u64::MAX, "fr/far", 1).await),
                Some(ForkRefused::BeyondEnd(3))
            );
            assert!(t.elapsed() < Duration::from_secs(5));
            let copies = copy(c, "fr/far").await;
            assert!(copies.1.is_empty(), "{copies:?}");
            // two forks of one B at once
            let (x, y) = tokio::join!(
                fork(&cl, a_name, 3, "fr/two", 1),
                fork(&cl, a_name, 3, "fr/two", 2)
            );
            assert!(x.is_ok() || y.is_ok(), "{:?} {:?}", x.err(), y.err());
            let mut want = events.clone();
            want.push(Bytes::from(fork_event(a_name, 3)));
            told(c, "fr/two", &want).await;
        });
    }

    /// Why: a crashed fork's events that the node holds and no reader was told of yet (its
    /// owner's `acked` not sent) are compared before B is claimed: a prefix of A's goes on
    /// from where it got to, one with the fork event is whole and its owner left be. And the
    /// SDK's `Client::fork` forks.
    #[test]
    fn a_fork_resumes_over_events_no_reader_was_told_of() {
        let (rt, c) = shared();
        rt.block_on(async {
            let cl = client(c);
            let a_name = "fu/a";
            let mut a = Owner::takeover(c.mc.clone(), a_name, 1).await.unwrap();
            let events: Vec<Bytes> = (0..3).map(|i| Bytes::from(format!("a{i}"))).collect();
            for (i, p) in events.iter().enumerate() {
                a.append(&[(i as u64, p)]).await.unwrap();
            }
            told(c, a_name, &events).await;
            let a_ev = |i: usize| (i as u64, &events[i][..]);
            // two of A's copied: the fork goes on at 2
            untold(c, "fu/half", &[a_ev(0), a_ev(1)]).await;
            let o = fork(&cl, a_name, 3, "fu/half", 2).await.unwrap().unwrap();
            let mut want = events.clone();
            want.push(Bytes::from(fork_event(a_name, 3)));
            assert_eq!(read(&o).await, want);
            // copied and its fork event written: whole, its owner not fenced
            let whole = [a_ev(0), a_ev(1), (7, &fork_event(a_name, 2)[..])];
            untold(c, "fu/whole", &whole).await;
            assert!(fork(&cl, a_name, 2, "fu/whole", 2).await.unwrap().is_none());
            let (fence, _) = copy(c, "fu/whole").await;
            assert_eq!(fence, 1, "the fork's owner was fenced");
            // A whose copy holds events its readers were not told of: past what they read
            untold(c, "fu/ua", &[a_ev(0), a_ev(1)]).await;
            let r = fork(&cl, "fu/ua", 2, "fu/ub", 1).await;
            assert_eq!(
                r.err()
                    .and_then(|e| e.downcast_ref::<ForkRefused>().copied()),
                Some(ForkRefused::BeyondEnd(0))
            );
            // the SDK's fork
            let o = cl.fork(a_name, 2, "fu/sdk").await.unwrap().unwrap();
            assert_eq!(read(&o).await[2], Bytes::from(fork_event(a_name, 2)));
        });
    }

    /// Why: a stream forked to itself would read as its own copied prefix: the fork would
    /// fence the stream's live owner and write a fork event into it. It is refused, at any
    /// `at`, and the owner goes on.
    #[test]
    fn a_stream_is_not_forked_to_itself() {
        let (rt, c) = shared();
        rt.block_on(async {
            let cl = client(c);
            let name = "fs/a";
            let mut a = Owner::takeover(c.mc.clone(), name, 1).await.unwrap();
            let events = [Bytes::from("a0"), Bytes::from("a1")];
            for (i, p) in events.iter().enumerate() {
                a.append(&[(i as u64, p)]).await.unwrap();
            }
            told(c, name, &events).await;
            for at in (0..=2).rev() {
                let r = fork(&cl, name, at, name, 2).await;
                assert_eq!(
                    r.err()
                        .and_then(|e| e.downcast_ref::<ForkRefused>().copied()),
                    Some(ForkRefused::Exists),
                    "at {at}"
                );
            }
            a.append(&[(2, b"a2")]).await.expect("its owner goes on");
        });
    }

    /// Why: a fork of a large stream is copied in batches an append takes (a node takes a
    /// batch within its segment and frame), an event larger than a batch alone; and the fork
    /// event is stamped with the time it was written, in microseconds.
    #[test]
    fn a_large_fork_is_copied_in_batches_an_append_takes() {
        let (rt, c) = shared();
        rt.block_on(async {
            let cl = client(c);
            let (a_name, b_name) = ("fl/a", "fl/b");
            let mut a = Owner::takeover(c.mc.clone(), a_name, 1).await.unwrap();
            // one event past a batch's 256 KiB, then 5 MiB of events of other sizes
            let events: Vec<Bytes> = std::iter::once(300 << 10)
                .chain((0..24).map(|i| (200 << 10) + i * 1024))
                .enumerate()
                .map(|(i, n)| Bytes::from(vec![i as u8; n]))
                .collect();
            for (i, p) in events.iter().enumerate() {
                a.append(&[(i as u64, p)]).await.unwrap();
            }
            told(c, a_name, &events).await;
            let before = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros() as u64;
            let o = fork(&cl, a_name, 25, b_name, 1).await.unwrap().unwrap();
            let after = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros() as u64;
            let mut want = events.clone();
            want.push(Bytes::from(fork_event(a_name, 25)));
            assert!(read(&o).await == want, "B is not A's 25 and the fork event");
            // (a node serves an owner's events once the owner has told it they are
            // acknowledged, in the background, as A's above: before that a poll there is
            // empty)
            told(c, b_name, &want).await;
            let mut r = cl.consumer_at(b_name, leader0_client::Cursor::new());
            let mut evs = vec![];
            while evs.len() < 26 {
                let got = r.poll(8 << 20).await.unwrap();
                assert!(!got.is_empty(), "B reads {} events", evs.len());
                evs.extend(got);
            }
            let fe = evs.iter().find(|e| e.seq == 25).unwrap();
            // (stamped while the fork ran, however long it took: between the two reads of the clock)
            assert!(
                (before..=after).contains(&fe.event_time_us),
                "the fork event's time {} is not between {before} and {after} µs",
                fe.event_time_us
            );
        });
    }

    /// Why: a case the walk found: a fork attempt cut short, A's append, a claim of B, A's
    /// append again: a reader reads A's acknowledged events.
    #[test]
    fn a_fork_cut_short_then_a_claim_leaves_a_read_whole() {
        use self::Step::*;
        let (rt, c) = shared();
        let steps = vec![
            Own,
            Fork(false, Some(19236)),
            AAppend,
            Claim,
            AAppend,
            Own,
            Claim,
            Claim,
        ];
        rt.block_on(walk(c, 3, steps)).unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 48, failure_persistence: None, ..ProptestConfig::default() })]
        /// Why: what a fork promises (the model's invariants, above), whatever A's owner does
        /// meanwhile and wherever a fork attempt is cut short.
        #[test]
        fn forks_keep_the_models_invariants(at in 0u64..4, steps in prop::collection::vec(step(), 1..16)) {
            let (rt, c) = shared();
            rt.block_on(walk(c, at, steps))?;
        }
    }
}
