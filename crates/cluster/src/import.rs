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
/// Ranges of a stream a request names at most.
const GONE: usize = 20_000;

/// What a copy did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Copied {
    pub streams: usize,
    /// Batches sent to the target's nodes, and their bytes: each once, however many nodes took it.
    pub batches: u64,
    pub bytes: u64,
    /// Of those, the ones that no node of the target took: its retention had them already.
    pub refused: u64,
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
///
/// A tenant's audit stream is left out, unless `prefix` is its whole name: each cluster numbers
/// the records it writes there itself, so two clusters' are two batches of one identity.
pub async fn copy(
    from: &MeshClient,
    to: &MeshClient,
    prefix: &str,
    token: Option<u64>,
) -> Result<Copied> {
    settled(to).await?;
    let mut names = streams(from, prefix).await?;
    let theirs = |n: &str| n != prefix && leader0_wire::keys::is_audit(n.as_bytes());
    names.retain(|n| !theirs(n));
    let done = Copied {
        streams: names.len(),
        ..Copied::default()
    };
    let one = |stream: String| async move {
        (copy_stream(from, to, &stream, token).await).with_context(|| format!("stream {stream:?}"))
    };
    let mut done = (futures::stream::iter(names.into_iter().map(one)))
        .buffer_unordered(AT_ONCE)
        .try_fold(done, |mut all, (batches, bytes, refused)| async move {
            all.refused += refused;
            all.batches += batches;
            all.bytes += bytes;
            Ok(all)
        })
        .await?;
    // (after the batches they name. A position is a join of what is committed, so each node's goes)
    for at in positions(from, prefix).await? {
        if theirs(&at.stream) {
            continue;
        }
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

/// The ids of the cluster's nodes, each settled in its list: until then a stream's nodes by the
/// list may hold less of it than those before them.
async fn settled(c: &MeshClient) -> Result<BTreeSet<u32>> {
    let mut all = BTreeSet::new();
    for at in 0..c.node_count() {
        let (nodes, settled) = match c
            .control(
                at,
                &Control::Placement {
                    have: None,
                    last: None,
                },
            )
            .await
        {
            Ok(ControlResp::Placement { nodes, settled, .. }) => (nodes, settled),
            // (one node alone has no placement, and says so)
            Err(_) if c.node_count() == 1 => continue,
            Err(e) => return Err(e.context("a node does not say whether it is settled")),
            Ok(r) => bail!("unexpected {r:?}"),
        };
        ensure!(
            settled,
            "a node is still taking over streams from others (`leader0-node placement`): copy \
             again once it is done"
        );
        all.extend(nodes.iter().map(|n| n.id));
    }
    Ok(all)
}

/// The names of every stream with `prefix` any of the cluster's nodes knows: each is asked.
async fn streams(c: &MeshClient, prefix: &str) -> Result<BTreeSet<String>> {
    let (mut all, mut said) = (BTreeSet::new(), BTreeSet::new());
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
    }
    let nodes = settled(c).await?;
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
    let (mut all, mut after) = (BTreeMap::new(), None);
    loop {
        let stream = stream.into();
        let Imported::Held {
            floor,
            logs,
            more,
            own,
        } = ask(c, node, &Import::Held { stream, after }).await?
        else {
            bail!("not what a node holds");
        };
        all.extend((logs.into_iter()).map(|l| ((l.writer.clone(), l.epoch), l)));
        after = all.last_key_value().map(|(k, _)| k.clone());
        if !more {
            return Ok(Held {
                node,
                floor,
                logs: all,
                own,
            });
        }
    }
}

type Ranges = Vec<(u64, u64)>;

/// The ranges, joined where they touch, in order.
fn joined(mut of: Ranges) -> Ranges {
    of.sort_unstable();
    let mut out: Ranges = vec![];
    for (lo, hi) in of {
        match out.last_mut() {
            Some(r) if lo <= r.1 => r.1 = r.1.max(hi),
            _ => out.push((lo, hi)),
        }
    }
    out
}

/// What of a log is gone for good, of what each of its stream's `nodes` nodes (`had`: those that
/// know the log) holds or dropped, and what any dropped (`went`): where a majority had it, as no
/// two of the others are left to acknowledge a batch there. A node that drops what lies around a
/// gap forgets the gap too, which the others still take a batch in (the Import model, `agreed`).
fn agreed(went: Ranges, had: Vec<Ranges>, nodes: usize) -> Ranges {
    let mut steps: BTreeMap<u64, (i64, i64)> = BTreeMap::new();
    for (lo, hi) in went {
        steps.entry(lo).or_default().0 += 1;
        steps.entry(hi).or_default().0 -= 1;
    }
    for (lo, hi) in had.into_iter().flat_map(joined) {
        steps.entry(lo).or_default().1 += 1;
        steps.entry(hi).or_default().1 -= 1;
    }
    let (mut out, mut at, mut now) = (vec![], None, (0, 0));
    for (seq, by) in steps {
        now = (now.0 + by.0, now.1 + by.1);
        match (now.0 > 0 && now.1 > nodes as i64 / 2, at) {
            (true, None) => at = Some(seq),
            (false, Some(lo)) => {
                out.push((lo, seq));
                at = None;
            }
            _ => {}
        }
    }
    out
}

/// Where the target's retention keeps an owned stream from while it is copied, as the source's
/// does: the earliest checkpoint of its owner's copies `own` (None: none has one yet).
fn keep_from<'a>(own: impl Iterator<Item = &'a Control>) -> Option<u64> {
    let ckpt = own.filter_map(|c| match c {
        Control::Own { ckpt, .. } => *ckpt,
        _ => None,
    });
    ckpt.min()
}

/// Copies one stream: how many batches went, their bytes, and how many no node took.
async fn copy_stream(
    from: &MeshClient,
    to: &MeshClient,
    stream: &str,
    token: Option<u64>,
) -> Result<(u64, u64, u64)> {
    let (source, target) = (held(from, stream).await?, held(to, stream).await?);
    let own = || source.iter().filter_map(|h| h.own.as_ref());
    let keep = keep_from(own().map(|c| &**c));
    let mut floor = 0;
    // (of each log: what any node dropped, and what each had)
    let mut logs: BTreeMap<(String, u64), (Ranges, Vec<Ranges>)> = BTreeMap::new();
    let (mut sent, mut seen) = ((0, 0, 0), HashSet::new());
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
            let mut had = vec![(0, at)];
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
                let (mut new, mut body) = (vec![], BytesMut::new());
                for t in times {
                    let len = rest.get_u32_le() as usize;
                    let b = Batch::parse(rest.split_to(len))?;
                    ensure!(b.end_seq() > at, "{log:?} is answered from before {at}");
                    at = b.end_seq();
                    match had.last_mut() {
                        Some(r) if r.1 >= b.id.first_seq => r.1 = at,
                        _ => had.push((b.id.first_seq, at)),
                    }
                    if seen.insert((b.id.clone(), b.ident())) {
                        new.push(t);
                        body.put_u32_le(len as u32);
                        body.put_slice(&b.bytes);
                        (sent.0, sent.1) = (sent.0 + 1, sent.1 + len as u64);
                    }
                }
                let body = encode_timed_batches(&new, &body);
                let took = target.iter().map(|h| take(to, h.node, token, keep, &body));
                // (one that a node's retention dropped there is gone from that node alone)
                let all = futures::future::try_join_all(took).await?;
                let (first, others) = all.split_first().context("no node of the target")?;
                let by_all = |i: &&u32| others.iter().all(|o| o.contains(i));
                sent.2 += first.iter().filter(by_all).count() as u64;
            }
            read.insert(key, (at, l.end, had));
        }
        // (asked once it is read: what its retention took meanwhile is gone too)
        let now = held_by(from, h.node, stream).await?;
        floor = floor.max(now.floor);
        for (key, (at, end, mut had)) in read {
            let went = now.logs.get(key).map_or(&[][..], |l| &l.gone);
            // (it says no more at a batch the source's nodes do not agree on yet)
            ensure!(
                went.last().map_or(at, |r| at.max(r.1)) >= end || key.1 < now.floor,
                "{key:?}: a node of the source holds it to {end} and gives it to {at}: run a \
                 repair there first"
            );
            let of = logs.entry(key.clone()).or_default();
            of.0.extend(went);
            had.extend(went);
            of.1.push(had);
        }
    }
    // (what is below it a node refuses as it does what retention took: the copy would be of nothing)
    let deleted = target.iter().map(|h| h.floor).max().unwrap_or(0);
    ensure!(
        deleted <= floor,
        "it was deleted in the target below epoch {deleted}, and in the source below {floor}: \
         its batches are refused there for good"
    );
    logs.retain(|k, _| k.1 >= floor);
    let mut gone = vec![];
    for ((writer, epoch), (went, had)) in logs {
        let of = agreed(went, had, source.len()).into_iter();
        gone.extend(of.map(|(lo, hi)| (writer.clone(), epoch, lo, hi)));
    }
    for h in &target {
        // (once at least: what the node took is on its disk as it answers)
        for part in gone.chunks(GONE).chain(gone.is_empty().then_some(&[][..])) {
            let with = Settle {
                floor,
                gone: part.to_vec(),
            };
            let stream = stream.into();
            let req = Import::Settle {
                token,
                stream,
                with,
            };
            ask(to, h.node, &req).await?;
        }
        for own in own().cloned() {
            ask(to, h.node, &Import::Own { token, own }).await?;
        }
    }
    Ok(sent)
}

async fn take(
    c: &MeshClient,
    node: usize,
    token: Option<u64>,
    keep: Option<u64>,
    body: &Bytes,
) -> Result<Vec<u32>> {
    match send(c, node, &Import::Take { token, keep }, body).await? {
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
            take: false,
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

    /// Whether the source's node dropped the log's batch `seq`.
    fn went(from: &LocalNode, l: &LogId, seq: u64) -> bool {
        let held = from.store.logs_held(&l.stream).unwrap();
        let of = held.get(&(l.writer.clone(), l.epoch));
        of.is_some_and(|h| h.gone.iter().any(|r| (r.0..r.1).contains(&seq)))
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
                    let gone = went(from, &l, *seq);
                    assert!(theirs.get(seq) == Some(b) || gone, "{l:?} {seq}");
                }
                assert!(theirs.keys().all(|q| ours.contains_key(q)), "{l:?}");
                let whole = |f: leader0_wire::proto::Frontier| f.contiguous;
                let of = (whole(from.store.frontier(&l)), whole(to.store.frontier(&l)));
                assert_eq!(of.0, of.1, "{l:?} is whole as far: {theirs:?} {ours:?}");
            }
            // (and what its readers missed)
            let theirs = from.position_ordered("g", &s).unwrap();
            let theirs = theirs.map(|p| (p.1, p.2, p.3));
            let ours = to.position_ordered("g", &s).unwrap();
            assert_eq!(theirs, ours.map(|p| (p.1, p.2, p.3)), "{s}");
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
                    // (retention goes by when a batch came)
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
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
                    let cursor = from.store.cursor_at(&s, u64::MAX).unwrap();
                    generation += 1;
                    let mut missed = leader0_node::node::Missed::default();
                    for (l, at) in cursor.iter().filter(|c| *c.1 > 0) {
                        missed.add(&l.writer, l.epoch, at - 1);
                    }
                    from.commit_ranked("g", &s, &cursor, missed, generation / 2)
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
                let gone = went(&from, &l, *seq);
                assert!(append(&to, &l, *seq).await != gone, "{l:?} {seq}");
            }
            let whole = to.store.frontier(&l).contiguous;
            assert_eq!(whole, next[i] + 2, "{l:?}: nothing is waited for");
        }
        to.shutdown().await;
        from.shutdown().await;
    }

    fn covers(of: &[(u64, u64)], seq: u64) -> bool {
        of.iter().any(|r| (r.0..r.1).contains(&seq))
    }

    proptest! {
        /// Why: a sequence taken for gone while an acknowledgement of it can still come is a batch
        /// lost, and one not taken for gone while none can is waited for. Against each sequence by
        /// itself.
        #[test]
        fn what_is_gone_is_what_a_majority_had(
            nodes in prop::collection::vec(
                prop::collection::vec((0u64..12, 0u64..4, any::<bool>()), 0..5), 1..6),
            silent in 0usize..3,
        ) {
            let of = |n: &Vec<(u64, u64, bool)>, gone_only: bool| -> Ranges {
                let of = n.iter().filter(|r| r.1 > 0 && (r.2 || !gone_only));
                of.map(|r| (r.0, r.0 + r.1)).collect()
            };
            let went: Ranges = nodes.iter().flat_map(|n| of(n, true)).collect();
            let had: Vec<Ranges> = nodes.iter().map(|n| of(n, false)).collect();
            // (some of the stream's nodes know nothing of the log)
            let all = nodes.len() + silent;
            let got = agreed(went.clone(), had.clone(), all);
            for seq in 0..16 {
                let by = had.iter().filter(|h| covers(h, seq)).count();
                prop_assert_eq!(covers(&got, seq), covers(&went, seq) && 2 * by > all, "{}", seq);
            }
            prop_assert!(got.windows(2).all(|w| w[0].1 < w[1].0), "{:?}", got);
        }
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

    /// Why: until a node has settled in the cluster's list, a stream's nodes may hold less of it
    /// than those before them. One that does not say was passed over, as if it had.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_does_not_say_it_has_settled_fails_the_copy() {
        let dir = tempfile::tempdir().unwrap();
        let mut at = vec![];
        let mut nodes = vec![];
        for n in ["a", "b"] {
            let (c, mc, held) = config(&dir.path().join(n));
            at.push(format!("tcp://{}", c.listen_tcp.unwrap()).parse().unwrap());
            nodes.push(LocalNode::start(c).await.unwrap());
            drop(held);
            settled(&mc).await.unwrap();
        }
        let both = MeshClient::new(at, "t".into()).unwrap();
        settled(&both).await.unwrap_err();
    }

    /// Why: an answer that is another request's (a node of another version, a proxy between) is an
    /// error of the copy, and never taken for a list that is empty.
    #[tokio::test]
    async fn a_node_that_answers_with_something_else_fails_the_copy() {
        use crate::proto::Frame;
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = format!("tcp://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            let (s, _) = l.accept().await.unwrap();
            let (mut r, mut w) = s.into_split();
            let mut buf = BytesMut::new();
            while let Ok(Some(f)) = crate::rpc::read_frame(&mut r, &mut buf).await {
                let said = |v: &serde_json::Value| (Kind::ControlResp, v.to_string().into_bytes());
                let (kind, body) = match f.kind {
                    Kind::Hello => (
                        Kind::Ack,
                        crate::proto::PEER_PROTOCOL.to_le_bytes().to_vec(),
                    ),
                    Kind::Control => {
                        said(&serde_json::to_value(ControlResp::Deleted { epoch: 7 }).unwrap())
                    }
                    _ => said(&serde_json::to_value(Imported::Done).unwrap()),
                };
                let mut out = BytesMut::new();
                Frame::new(kind, f.req_id, body.into()).encode_into(&mut out);
                w.write_all(&out).await.unwrap();
            }
        });
        let c = MeshClient::new(vec![at.parse().unwrap()], "t".into()).unwrap();
        let says = [
            settled(&c).await.map(|_| ()),
            streams(&c, "a/").await.map(|_| ()),
            positions(&c, "a/").await.map(|_| ()),
            held_by(&c, 0, "a/s").await.map(|_| ()),
            take(&c, 0, None, None, &Bytes::new()).await.map(|_| ()),
        ];
        let says = says.map(|r| r.unwrap_err().to_string());
        let want = [
            "unexpected",
            "not a list of",
            "not a list of",
            "not what",
            "unexpected",
        ];
        for (said, want) in says.iter().zip(want) {
            assert!(said.contains(want), "{says:?}");
        }
    }

    /// Why: the target knows of an owned stream's checkpoint only from its copy, which comes last:
    /// what retention took of the log before that, from the checkpoint on, the next owner lacks.
    #[test]
    fn a_log_is_kept_from_the_earliest_checkpoint_of_its_copies() {
        let own = |ckpt| Control::Own {
            stream: "a/s".into(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: None,
            gone: 0,
            acked: 9,
            ckpt,
            handed: true,
        };
        assert_eq!(
            keep_from([own(Some(7)), own(None), own(Some(4))].iter()),
            Some(4)
        );
        assert_eq!(keep_from([own(None)].iter()), None);
        // (what is no copy says nothing of one)
        assert_eq!(keep_from([Control::Tenants, own(Some(5))].iter()), Some(5));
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
                ckpt: (q > 2).then_some(2), // (none at first)
                handed: false,
            };
            let r = from.owned_control(own).await.unwrap();
            assert!(
                matches!(r, ControlResp::Copy { refused: None, .. }),
                "{r:?}"
            );
            if q == 2 {
                // (while it writes, with no checkpoint yet)
                copy(&a, &b, "a/", Some(7)).await.unwrap();
            }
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
    /// object store alone. It comes with when it was accepted, by which the target's object store
    /// keeps it as long as the source's would.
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
        let e = take(&b, 0, None, None, &body).await.unwrap_err();
        assert!(format!("{e:#}").contains("is not this node's"), "{e:#}");
    }

    /// Why: what the command prints is all an operator has to compare with what the source holds,
    /// over all its streams. A batch that retention took in the target is not sent there again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copy_counts_what_it_sent() {
        let dir = tempfile::tempdir().unwrap();
        let (from, a) = alone(&dir.path().join("a")).await;
        let (to, b) = alone(&dir.path().join("b")).await;
        let sizes = |s: &str| -> Vec<u64> {
            let held = from.log_batches_shared(&log(s, 1), 0, 1 << 20, leader0_storage::Lsn::MAX);
            held.unwrap().iter().map(|b| b.0.len() as u64).collect()
        };
        for s in ["a/1", "a/2"] {
            // (2 and 6 are still to come: the target asks for all after them each time)
            for seq in [0, 4, 8] {
                assert!(append(&from, &log(s, 1), seq).await);
            }
        }
        let (one, two) = (sizes("a/1"), sizes("a/2"));
        let all = Copied {
            streams: 2,
            batches: 6,
            bytes: one.iter().chain(&two).sum(),
            refused: 0,
            positions: 0,
        };
        assert_eq!(copy(&a, &b, "a/", None).await.unwrap(), all);
        for (s, of) in [("a/1", &one), ("a/2", &two)] {
            to.store.trim_stream(s, Some(of[0]), None, 0);
        }
        // (the last alone is above what the target's node dropped)
        let again = Copied {
            batches: 2,
            bytes: one[2] + two[2],
            ..all
        };
        assert_eq!(copy(&a, &b, "a/", None).await.unwrap(), again);
    }

    /// Why: each cluster has a CA of its own, and a process trusts one set of them: that of the
    /// file read last alone would leave the copy unable to reach the source.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copy_reaches_both_clusters_each_with_its_own_ca() {
        let dir = tempfile::tempdir().unwrap();
        let (mut files, mut nodes) = (vec![], vec![]);
        for i in 0..2 {
            let d = dir.path().join(i.to_string());
            let (mut c, _, held) = config(&d);
            let (cert, key) = (d.with_extension("pem"), d.with_extension("key"));
            let own = rcgen::generate_simple_self_signed(["127.0.0.1".to_string()]).unwrap();
            std::fs::write(&cert, own.cert.pem()).unwrap();
            std::fs::write(&key, own.key_pair.serialize_pem()).unwrap();
            let file = crate::cli::ClusterFile {
                token: "t".into(),
                nodes: vec![format!("tls://{}", c.listen_tcp.unwrap())],
                ca: Some(cert.clone()),
            };
            files.push(d.with_extension("json"));
            std::fs::write(&files[i], serde_json::to_vec(&file).unwrap()).unwrap();
            let ca = None;
            c.tls = Some(leader0_wire::serve::TlsConfig { cert, key, ca });
            nodes.push(LocalNode::start(c).await.unwrap());
            drop(held);
        }
        assert!(append(&nodes[0], &log("a/s", 1), 0).await);
        let clients = crate::cli::clients_from(&[&files[0], &files[1]]).unwrap();
        let did = copy(&clients[0], &clients[1], "a/", None).await.unwrap();
        assert_eq!((did.streams, did.batches), (1, 1));
        assert_eq!(batches(&nodes[1], &log("a/s", 1)).len(), 1);
    }

    /// Why: a node refuses for good what is below the epoch its stream was deleted at, as it does
    /// what retention took. A copy into such a target, of nothing, would end as one that is done.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stream_deleted_in_the_target_alone_is_not_copied_as_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (from, a) = alone(&dir.path().join("a")).await;
        let (to, b) = alone(&dir.path().join("b")).await;
        assert!(append(&from, &log("a/s", 1), 0).await);
        copy(&a, &b, "a/", None).await.unwrap();
        to.delete_stream("a/s").await.unwrap();
        let e = copy(&a, &b, "a/", None).await.unwrap_err();
        assert!(
            format!("{e:#}").contains("deleted in the target below epoch 2"),
            "{e:#}"
        );
        // (deleted in the source too, and written again)
        from.delete_stream("a/s").await.unwrap();
        assert!(append(&from, &log("a/s", 2), 0).await);
        copy(&a, &b, "a/", None).await.unwrap();
        assert_eq!(batches(&to, &log("a/s", 2)), batches(&from, &log("a/s", 2)));
    }

    /// Why: each cluster writes a tenant's audit stream itself, numbering the records from 0: two
    /// clusters' are different batches of one identity, and one of them would stop the copy of
    /// all of the tenant's streams.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tenant_s_audit_stream_is_copied_when_it_is_named() {
        let dir = tempfile::tempdir().unwrap();
        let (from, a) = alone(&dir.path().join("a")).await;
        let (to, b) = alone(&dir.path().join("b")).await;
        for s in ["a/s", "a/_audit"] {
            assert!(append(&from, &log(s, 1), 0).await);
            let cursor = from.store.cursor_at(s, u64::MAX).unwrap();
            from.commit_ranked("g", s, &cursor, Default::default(), 0)
                .await
                .unwrap();
        }
        let did = copy(&a, &b, "a/", None).await.unwrap();
        assert_eq!((did.streams, did.positions), (1, 1));
        assert!(batches(&to, &log("a/_audit", 1)).is_empty());
        assert_eq!(copy(&a, &b, "a/_audit", None).await.unwrap().streams, 1);
        assert_eq!(batches(&to, &log("a/_audit", 1)).len(), 1);
    }
}
