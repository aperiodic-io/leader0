//! Copying a prefix's streams from one cluster into another (`leader0-node copy`; the Import
//! model, crates/models/src/import.rs): every batch the source's nodes and its object store hold,
//! its bytes, identity and accept time as they are; where each log begins; the deletes; the owned
//! streams' copies; and the readers' positions. Copied again, it goes on from what the target has.

use crate::client::MeshClient;
use crate::proto::{
    Batch, Control, ControlResp, Kind, LogId, decode_timed_batches, encode_owner,
    encode_timed_batches,
};
use anyhow::{Context, Result, bail, ensure};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt};
use leader0_wire::import::{HeldLog, Import, Imported, Position, Settle};
use std::collections::{BTreeMap, BTreeSet, HashSet};

/// Streams copied at once.
const AT_ONCE: usize = 8;

/// What a copy did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Copied {
    pub streams: usize,
    /// Batches sent to the target's nodes, and their bytes: each once, however many nodes took it.
    pub batches: u64,
    pub bytes: u64,
    pub positions: usize,
}

async fn ask(c: &MeshClient, node: usize, req: &Import) -> Result<Imported> {
    send(c, node, req, &[]).await
}

async fn send(c: &MeshClient, node: usize, req: &Import, tail: &[u8]) -> Result<Imported> {
    let f = c.call(node, Kind::Import, encode_owner(req, tail)).await?;
    ensure!(f.kind == Kind::ControlResp, "unexpected {:?}", f.kind);
    Ok(serde_json::from_slice(&f.body)?)
}

/// Copies every stream with `prefix` of cluster `from` into cluster `to`, whose prefix is under
/// the suspension of run `token` (None: under none). As this returns, each of the target's nodes
/// of a stream holds what any of the source's held of it, on disk. What the source takes meanwhile
/// may be left behind: its writes are suspended for the last copy (`leader0-node suspend`).
pub async fn copy(
    from: &MeshClient,
    to: &MeshClient,
    prefix: &str,
    token: Option<u64>,
) -> Result<Copied> {
    let names = streams(from, prefix).await?;
    let done = Copied {
        streams: names.len(),
        ..Copied::default()
    };
    let one = |stream: String| async move {
        (copy_stream(from, to, &stream, token).await).with_context(|| format!("stream {stream:?}"))
    };
    let mut done = (futures::stream::iter(names.into_iter().map(one)))
        .buffer_unordered(AT_ONCE)
        .try_fold(done, |mut all, (batches, bytes)| async move {
            all.batches += batches;
            all.bytes += bytes;
            Ok(all)
        })
        .await?;
    // (after the batches they name. A position is a join of what is committed, so each node's goes)
    for at in positions(from, prefix).await? {
        let stream = at.stream.clone();
        let req = Import::Commit { token, at };
        // (a commit is taken by any node, and is on a majority of them as it answers)
        ask(to, 0, &req)
            .await
            .with_context(|| format!("a position in {stream:?}"))?;
        done.positions += 1;
    }
    Ok(done)
}

/// The names of every stream with `prefix` any of the cluster's nodes knows: each is asked.
async fn streams(c: &MeshClient, prefix: &str) -> Result<BTreeSet<String>> {
    let (mut all, mut said, mut nodes) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    for at in 0..c.node_count() {
        let mut after = String::new();
        loop {
            let prefix = prefix.into();
            let Imported::Streams { node, names, more } =
                ask(c, at, &Import::Streams { prefix, after }).await?
            else {
                bail!("not a list of streams");
            };
            said.insert(node);
            after = names.last().cloned().unwrap_or_default();
            all.extend(names);
            if !more {
                break;
            }
        }
        // (one node alone has no placement, and says so)
        if let Ok(ControlResp::Placement { nodes: list, .. }) =
            c.control(at, &Control::Placement).await
        {
            nodes.extend(list.iter().map(|n| n.id));
        }
    }
    let missing: Vec<&u32> = nodes.difference(&said).collect();
    ensure!(
        missing.is_empty(),
        "nodes {missing:?} are in the source and not in --from: it has to name every one"
    );
    Ok(all)
}

async fn positions(c: &MeshClient, prefix: &str) -> Result<BTreeSet<Position>> {
    let mut all = BTreeSet::new();
    for at in 0..c.node_count() {
        let mut after = None;
        loop {
            let prefix = prefix.into();
            let Imported::Positions { of, more } =
                ask(c, at, &Import::Positions { prefix, after }).await?
            else {
                bail!("not a list of positions");
            };
            after = of.last().map(|p| (p.group.clone(), p.stream.clone()));
            all.extend(of);
            if !more {
                break;
            }
        }
    }
    Ok(all)
}

/// A stream on one of its nodes.
struct Held {
    node: usize,
    floor: u64,
    logs: BTreeMap<(String, u64), HeldLog>,
    own: Option<Box<Control>>,
}

/// What each of the stream's nodes holds of it: all of them say.
async fn held(c: &MeshClient, stream: &str) -> Result<Vec<Held>> {
    let mut all = vec![];
    for (node, _) in c.nodes_of(stream, 0).await? {
        all.push(held_by(c, node, stream).await?);
    }
    Ok(all)
}

async fn held_by(c: &MeshClient, node: usize, stream: &str) -> Result<Held> {
    let stream = stream.into();
    let Imported::Held { floor, logs, own } = ask(c, node, &Import::Held { stream }).await? else {
        bail!("not what a node holds");
    };
    let logs = (logs.into_iter()).map(|l| ((l.writer.clone(), l.epoch), l));
    Ok(Held {
        node,
        floor,
        logs: logs.collect(),
        own,
    })
}

/// Copies one stream: how many batches went, and their bytes.
async fn copy_stream(
    from: &MeshClient,
    to: &MeshClient,
    stream: &str,
    token: Option<u64>,
) -> Result<(u64, u64)> {
    let (source, target) = (held(from, stream).await?, held(to, stream).await?);
    let mut floor = 0;
    let mut begins: BTreeMap<(String, u64), u64> = BTreeMap::new();
    let (mut sent, mut seen) = ((0, 0), HashSet::new());
    // ponytail: every node of the source is read, and what one before it gave is not sent again;
    // ask each for what the others lack if the source's own traffic ever matters
    for h in &source {
        let mut read = BTreeMap::new();
        for (key, l) in h.logs.iter().filter(|(k, _)| k.1 >= h.floor) {
            let log = LogId {
                stream: stream.into(),
                writer: key.0.clone(),
                epoch: key.1,
            };
            // (each node of the target is whole to here)
            let whole = target
                .iter()
                .map(|h| h.logs.get(key).map_or(0, |l| l.whole));
            let mut at = whole.min().unwrap_or(0);
            loop {
                let req = Import::Fetch {
                    log: log.clone(),
                    from: at,
                };
                let f = (from.call(h.node, Kind::Import, encode_owner(&req, &[]))).await?;
                ensure!(f.kind == Kind::TimedBatches, "unexpected {:?}", f.kind);
                let (times, mut rest) = decode_timed_batches(f.body)?;
                if times.is_empty() {
                    break;
                }
                let (mut new, mut body, mut ends) = (vec![], BytesMut::new(), vec![]);
                for t in times {
                    let len = rest.get_u32_le() as usize;
                    let b = Batch::parse(rest.split_to(len))?;
                    ensure!(b.end_seq() > at, "{log:?} is answered from before {at}");
                    at = b.end_seq();
                    if seen.insert((b.id.clone(), b.ident())) {
                        new.push(t);
                        ends.push(at);
                        body.put_u32_le(len as u32);
                        body.put_slice(&b.bytes);
                        sent = (sent.0 + 1, sent.1 + len as u64);
                    }
                }
                let body = encode_timed_batches(&new, &body);
                let took = target.iter().map(|h| take(to, h.node, token, &body));
                for expired in futures::future::try_join_all(took).await? {
                    // (gone there already, and so for the target's others)
                    for end in expired.iter().filter_map(|&i| ends.get(i as usize)) {
                        let begin = begins.entry(key.clone()).or_default();
                        *begin = (*begin).max(*end);
                    }
                }
            }
            read.insert(key, (at, l.end));
        }
        // (asked once it is read: what its retention took meanwhile is gone too)
        let now = held_by(from, h.node, stream).await?;
        floor = floor.max(now.floor);
        for (key, (at, end)) in read {
            let trimmed = now.logs.get(key).map_or(0, |l| l.trimmed);
            // (it says no more at a batch the source's nodes do not agree on yet)
            ensure!(
                at.max(trimmed) >= end || key.1 < now.floor,
                "{key:?}: a node of the source holds it to {end} and gives it to {at}: run a \
                 repair there first"
            );
            let begin = begins.entry(key.clone()).or_default();
            *begin = (*begin).max(trimmed);
        }
    }
    begins.retain(|k, begin| *begin > 0 && k.1 >= floor);
    let begins: Vec<_> = (begins.into_iter()).map(|((w, e), b)| (w, e, b)).collect();
    for h in &target {
        if floor > 0 || !begins.is_empty() {
            let with = Settle {
                floor,
                begins: begins.clone(),
            };
            let stream = stream.into();
            ask(
                to,
                h.node,
                &Import::Settle {
                    token,
                    stream,
                    with,
                },
            )
            .await?;
        }
        for own in source.iter().filter_map(|h| h.own.clone()) {
            ask(to, h.node, &Import::Own { token, own }).await?;
        }
    }
    Ok(sent)
}

async fn take(c: &MeshClient, node: usize, token: Option<u64>, body: &Bytes) -> Result<Vec<u32>> {
    match send(c, node, &Import::Take { token }, body).await? {
        Imported::Took { expired } => Ok(expired),
        r => bail!("unexpected {r:?}"),
    }
}

#[cfg(test)]
mod model_copy {
    use super::*;
    use crate::control::Level;
    use crate::node::{LocalNode, Node, NodeConfig};
    use crate::proto::{BatchId, ControlResp};
    use leader0_node::addon::Addon;
    use leader0_node::test_util::{reserve, single};
    use proptest::prelude::*;
    use std::path::Path;
    use std::sync::Arc;

    fn config(dir: &Path) -> (NodeConfig, Arc<MeshClient>, tokio::net::TcpSocket) {
        let mut c = single(0, "a", dir.into(), "t".into());
        (c.target_copies, c.segment_size) = (1, 1 << 20);
        let (held, at) = reserve();
        c.listen_tcp = Some(at);
        let mut mc =
            MeshClient::new(vec![format!("tcp://{at}").parse().unwrap()], "t".into()).unwrap();
        Arc::get_mut(&mut mc).unwrap().rpc_timeout = std::time::Duration::from_secs(30);
        (c, mc, held)
    }

    async fn alone(dir: &Path) -> (Arc<LocalNode>, Arc<MeshClient>) {
        let (c, mc, held) = config(dir);
        let node = LocalNode::start(c).await.unwrap();
        drop(held);
        (node, mc)
    }

    /// A node with a control plane, its prefix `a/` under token 7.
    async fn target(dir: &Path) -> (Arc<Node>, Arc<MeshClient>) {
        let (mut c, mc, held) = config(dir);
        c.control = true;
        (c.control_heartbeat_ms, c.control_election_ms) = (20, (60, 120));
        let node = Node::open(c).await.unwrap();
        node.spawn_listeners().await.unwrap();
        drop(held);
        suspend(&mc, Some(Level::Reads), 7).await;
        (node, mc)
    }

    async fn suspend(mc: &MeshClient, level: Option<Level>, token: u64) {
        let prefixes = vec!["a/".into()];
        let asked = Control::Suspend {
            prefixes,
            level,
            token,
        };
        // (until its control plane leads)
        for _ in 0..400 {
            if let Ok(ControlResp::Suspended { refused }) = mc.control(0, &asked).await {
                assert_eq!(refused, None);
                // (and until the node goes by it)
                let prefix = "a/".into();
                let now = mc.control(0, &Control::Suspension { prefix, token }).await;
                if matches!(&now, Ok(ControlResp::Suspension { now: Some(now), .. })
                    if now.token == token && now.level == level)
                {
                    return;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        panic!("the control plane does not lead")
    }

    fn log(stream: &str, epoch: u64) -> LogId {
        let (stream, writer) = (stream.into(), "w".into());
        LogId {
            stream,
            writer,
            epoch,
        }
    }

    async fn append<A: Addon>(node: &Arc<LocalNode<A>>, log: &LogId, seq: u64) -> bool {
        let e = format!("{seq}");
        let b = Batch::encode(log, seq, &[(seq, e.as_bytes()), (seq, b"y")]).unwrap();
        node.append(1, b).await.is_success()
    }

    /// The batches of a log on a node, each with when it was accepted.
    fn batches<A: Addon>(node: &LocalNode<A>, log: &LogId) -> BTreeMap<u64, (u64, Option<u64>)> {
        let ids = node.store.ids(log, 0, 1 << 20).unwrap();
        let at = |first_seq| {
            let log = log.clone();
            node.store.time_of_batch(&BatchId { log, first_seq })
        };
        ids.iter().map(|b| (b.0, (b.2, at(b.0)))).collect()
    }

    /// That `to` has of the source's streams what the source has: no batch more than those it had
    /// before the source dropped them, and as whole.
    fn same<A: Addon>(from: &LocalNode, to: &LocalNode<A>, epochs: &[u64]) {
        for (i, &newest) in epochs.iter().enumerate() {
            let s = format!("a/{i}");
            assert_eq!(from.store.floor(&s), to.store.floor(&s), "{s}");
            for epoch in from.store.floor(&s).max(1)..=newest {
                let l = log(&s, epoch);
                let (theirs, ours) = (batches(from, &l), batches(to, &l));
                for (seq, b) in &ours {
                    let gone = from.store.trimmed(&l, *seq);
                    assert!(theirs.get(seq) == Some(b) || gone, "{l:?} {seq}");
                }
                assert!(theirs.keys().all(|q| ours.contains_key(q)), "{l:?}");
                let whole = |f: leader0_wire::proto::Frontier| f.contiguous;
                let of = (whole(from.store.frontier(&l)), whole(to.store.frontier(&l)));
                assert_eq!(of.0, of.1, "{l:?} is whole as far: {theirs:?} {ours:?}");
            }
            let at = |p: Option<(_, u64, _)>| p.map(|p: (crate::node::Order, _, _)| (p.1, p.2));
            let theirs = at(from.position_ordered("g", &s));
            assert_eq!(theirs, at(to.position_ordered("g", &s)), "{s}");
        }
    }

    #[derive(Clone, Debug)]
    enum Op {
        /// The writer's next batch, or the one after it: what it left out is a gap.
        Append(usize, bool),
        /// The oldest gap's batch.
        Fill(usize),
        /// Retention keeps this many bytes.
        Trim(usize, u64),
        /// The stream is deleted, and written again by a newer epoch.
        Delete(usize),
        Commit(usize),
        /// Copied, and the target killed and started again.
        Copy(bool),
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        let s = 0usize..3;
        let op = prop_oneof![
            8 => (s.clone(), prop::bool::weighted(0.2)).prop_map(|(s, g)| Op::Append(s, g)),
            2 => s.clone().prop_map(Op::Fill),
            2 => (s.clone(), prop_oneof![Just(0), Just(150), Just(400)])
                .prop_map(|(s, n)| Op::Trim(s, n)),
            1 => s.clone().prop_map(Op::Delete),
            2 => s.prop_map(Op::Commit),
            2 => any::<bool>().prop_map(Op::Copy),
        ];
        prop::collection::vec(op, 1..40)
    }

    async fn run(ops: Vec<Op>) {
        let dir = tempfile::tempdir().unwrap();
        let (from, a) = alone(&dir.path().join("a")).await;
        let mut at = dir.path().join("b0");
        let (mut to, mut b) = alone(&at).await;
        let mut epochs = [1u64; 3];
        let mut next = [0u64; 3];
        let mut gaps: [Vec<u64>; 3] = Default::default();
        let mut generation = 0;
        let ops = ops.into_iter().chain([Op::Copy(true)]);
        for (n, op) in ops.enumerate() {
            match op {
                Op::Append(i, gap) => {
                    if gap {
                        gaps[i].push(next[i]);
                        next[i] += 2;
                    }
                    let l = log(&format!("a/{i}"), epochs[i]);
                    assert!(append(&from, &l, next[i]).await);
                    next[i] += 2;
                }
                Op::Fill(i) if !gaps[i].is_empty() => {
                    let l = log(&format!("a/{i}"), epochs[i]);
                    let seq = gaps[i].remove(0);
                    append(&from, &l, seq).await;
                }
                Op::Fill(_) => {}
                Op::Trim(i, keep) => {
                    from.store
                        .trim_stream(&format!("a/{i}"), Some(keep), None, 0);
                }
                Op::Delete(i) => {
                    from.delete_stream(&format!("a/{i}")).await.unwrap();
                    epochs[i] += 1;
                    (next[i], gaps[i]) = (0, vec![]);
                }
                Op::Commit(i) => {
                    let s = format!("a/{i}");
                    let cursor = from.store.cursor_at(&s, u64::MAX);
                    generation += 1;
                    from.commit_ranked("g", &s, &cursor, generation / 2)
                        .await
                        .unwrap();
                }
                Op::Copy(restart) => {
                    copy(&a, &b, "a/", None).await.unwrap();
                    same(&from, &to, &epochs);
                    // (copied again, nothing goes: each node says what it has)
                    let again = copy(&a, &b, "a/", None).await.unwrap();
                    let open = gaps.iter().any(|g| !g.is_empty());
                    assert!(again.batches == 0 || open, "{again:?}");
                    if restart {
                        // (it writes no checkpoint as it stops: what it did not write before is lost)
                        to.shutdown().await;
                        let killed = dir.path().join(format!("b{}", n + 1));
                        let cp = std::process::Command::new("cp")
                            .arg("-r")
                            .args([&at, &killed])
                            .status();
                        assert!(cp.unwrap().success());
                        at = killed;
                        (to, b) = alone(&at).await;
                        same(&from, &to, &epochs);
                    }
                }
            }
        }
        // the writers go on there: what a gap lacks, and what comes next
        for i in 0..3 {
            let l = log(&format!("a/{i}"), epochs[i]);
            for seq in gaps[i].iter().chain([&next[i]]) {
                let gone = from.store.trimmed(&l, *seq);
                assert!(append(&to, &l, *seq).await != gone, "{l:?} {seq}");
            }
            let whole = to.store.frontier(&l).contiguous;
            assert_eq!(whole, next[i] + 2, "{l:?}: nothing is waited for");
        }
        to.shutdown().await;
        from.shutdown().await;
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 32, ..Default::default() })]
        /// Why (the Import model's invariants, on nodes): what a copy leaves behind is lost once
        /// the target serves, and what it leaves out of a log's beginning, or takes for gone,
        /// holds up its readers or refuses its writer. Against the source's own store.
        #[test]
        fn a_copy_leaves_the_target_as_the_source_is(ops in ops()) {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
                .block_on(run(ops));
        }
    }

    /// Why: an owned stream's next owner reads its log from the copies its nodes hold, and one
    /// that says it holds none starts the stream again at 0.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_owned_stream_s_copy_goes_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let (from, a) = alone(&dir.path().join("a")).await;
        let (to, b) = target(&dir.path().join("b")).await;
        let stream = || "a/s".to_string();
        let l = LogId {
            writer: crate::proto::OWNER.into(),
            ..log("a/s", 1)
        };
        let promise = Control::Promise {
            stream: stream(),
            epoch: 1,
        };
        from.owned_control(promise).await.unwrap();
        for q in 0..4 {
            let own = Control::Own {
                stream: stream(),
                epoch: 1,
                log: vec![(1, 0)],
                batch: Some(Batch::encode(&l, q, &[(q, b"e")]).unwrap().to_vec()),
                gone: 0,
                acked: q,
                ckpt: None,
                handed: false,
            };
            let r = from.owned_control(own).await.unwrap();
            assert!(
                matches!(r, ControlResp::Copy { refused: None, .. }),
                "{r:?}"
            );
        }
        copy(&a, &b, "a/", Some(7)).await.unwrap();
        let handed = |c: Option<Control>| serde_json::to_value(c.expect("a copy")).unwrap();
        let ours = handed(to.local.handed_copy("a/s").unwrap());
        assert_eq!(handed(from.handed_copy("a/s").unwrap()), ours);
        assert_eq!(batches(&from, &l), batches(&to.local, &l));
        // (and again: the target's is as new)
        copy(&a, &b, "a/", Some(7)).await.unwrap();
        assert_eq!(handed(to.local.handed_copy("a/s").unwrap()), ours);
    }

    /// Why (the Import model, `batches_first`): what the source's disk no longer holds is in its
    /// object store alone. It comes with when it was accepted, or its class's retention would
    /// take it from the target at another time than from the source.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_only_the_object_store_holds_is_copied_with_its_times() {
        let dir = tempfile::tempdir().unwrap();
        let (mut c, a, held) = config(&dir.path().join("a"));
        let url = format!("file://{}", dir.path().join("store").display());
        std::fs::create_dir(dir.path().join("store")).unwrap();
        c.object_store = Some(serde_json::from_value(serde_json::json!({"url": url})).unwrap());
        let age = 3_600_000;
        let class = serde_json::json!({"retention_ms": age, "tier": true});
        (c.streams).insert("a/s".into(), serde_json::from_value(class).unwrap());
        let from: Arc<LocalNode> = LocalNode::start(c).await.unwrap();
        drop(held);
        let l = log("a/s", 1);
        for q in 0..5 {
            assert!(append(&from, &l, q * 2).await);
        }
        let want = batches(&from, &l);
        assert_eq!(want.len(), 5);
        from.upload_pass().await.unwrap();
        let later = leader0_node::store::now_ms() + 2 * age;
        from.apply_retention_at(later).await.unwrap();
        assert!(from.store.trimmed(&l, 9), "off the disk");
        for q in 5..8 {
            assert!(append(&from, &l, q * 2).await);
        }
        let (to, b) = target(&dir.path().join("b")).await;
        let did = copy(&a, &b, "a/", Some(7)).await.unwrap();
        assert_eq!((did.streams, did.batches), (1, 8));
        let mut got = batches(&to.local, &l);
        assert_eq!(got.split_off(&10), batches(&from, &l));
        assert_eq!(got, want);
        assert_eq!(to.local.store.frontier(&l).contiguous, 16);
    }

    /// Why (the Import model, `token`): who suspended a prefix takes it for quiet, and a request
    /// of an earlier copy may arrive then. And only the cluster's own token copies.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copy_goes_through_its_own_suspension_and_no_other() {
        let dir = tempfile::tempdir().unwrap();
        let (from, a) = alone(&dir.path().join("a")).await;
        let (to, b) = target(&dir.path().join("b")).await;
        assert!(append(&from, &log("a/s", 1), 0).await);
        for token in [None, Some(0), Some(6), Some(8)] {
            let e = copy(&a, &b, "a/", token).await.unwrap_err();
            assert!(
                format!("{e:#}").contains("is not under the copy's token"),
                "{e:#}"
            );
        }
        assert!(batches(&to.local, &log("a/s", 1)).is_empty());
        copy(&a, &b, "a/", Some(7)).await.unwrap();
        suspend(&b, None, 8).await;
        assert!(copy(&a, &b, "a/", Some(7)).await.is_ok(), "nothing is sent");
        assert!(append(&from, &log("a/s", 1), 2).await);
        copy(&a, &b, "a/", Some(7)).await.unwrap_err();
        copy(&a, &b, "a/", None).await.unwrap();
        assert_eq!(batches(&to.local, &log("a/s", 1)).len(), 2);
        // (the node's own streams are no copy's to write)
        let l = log("__positions", 1);
        let bytes = Batch::encode(&l, 0, &[(0, b"x")]).unwrap();
        let mut body = BytesMut::new();
        body.put_u32_le(bytes.len() as u32);
        body.put_slice(&bytes);
        let body = encode_timed_batches(&[1], &body);
        let e = take(&b, 0, None, &body).await.unwrap_err();
        assert!(format!("{e:#}").contains("is not this node's"), "{e:#}");
    }
}
