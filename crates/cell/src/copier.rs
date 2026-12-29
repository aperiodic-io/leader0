//! `leader0-node copy`: a prefix's streams copied from one cell into another (or into a cell from
//! a cluster of releases up to 0.10, whose nodes answer the same requests): every batch the
//! source's nodes and its object store hold, its bytes, identity and accept time as they are;
//! where each log begins; the deletes; the owned streams' copies; and the readers' positions.
//! Copied again, it goes on from what the target has. The target takes each request as an op of
//! its log (`carry`; the CellCopy model, crates/models/src/cell_copy.rs). This is the copier of
//! releases up to 0.10 (the Import model, crates/models/src/import.rs): a cell answers its
//! questions of placement as a cluster of one placement whose every node holds every stream.

use anyhow::{Context, Result, bail, ensure};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt};
use leader0_wire::client::MeshClient;
use leader0_wire::import::{HeldLog, Import, Imported, Position, Settle};
use leader0_wire::proto::{
    Batch, Control, ControlResp, Kind, LogId, decode_timed_batches, encode_owner,
    encode_timed_batches,
};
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
    /// Of those, the ones that no node of the target took: its retention had them already. (A
    /// cell's nodes say none: one takes such a batch as a batch it has)
    pub refused: u64,
    pub positions: usize,
}

impl Copied {
    /// What `leader0-node copy` says of prefix `p`'s copy.
    pub fn said(&self, p: &str) -> String {
        let mut out = format!(
            "{p}: {} streams, {} batches of {} bytes and {} positions copied\n",
            self.streams, self.batches, self.bytes, self.positions
        );
        if self.refused > 0 {
            let r = self.refused;
            out += &format!("{p}: {r} of them no node took: retention took their place there\n");
        }
        out
    }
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
mod props {
    use super::*;
    use proptest::prelude::*;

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

    /// Why: an operator is told how much a copy sent, and how much of it the target's retention
    /// had already taken the place of.
    #[test]
    fn a_copy_says_what_it_sent_and_what_no_node_took() {
        let mut c = Copied {
            streams: 2,
            batches: 5,
            bytes: 50,
            refused: 0,
            positions: 1,
        };
        assert_eq!(
            c.said("a/"),
            "a/: 2 streams, 5 batches of 50 bytes and 1 positions copied\n"
        );
        c.refused = 3;
        assert!(
            c.said("a/")
                .ends_with("a/: 3 of them no node took: retention took their place there\n")
        );
    }
}
