//! The extents class's rules (`StreamConfig::extents`): retention that keeps whole arenas, a
//! writer log closed before its age limit, the appends refused, and one event rebuilt from its
//! arena. A child of `node`, so its rules reach the node's fields as they did there; the codec is
//! `leader0_wire::codec` (an arena is now a chain: its root and the events after it), which
//! `crate::extents` re-exports from `leader0_wire`.

use crate::Node;
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use leader0_node::node::{NodeConfig, fits};
use leader0_node::proto::{Batch, BatchId, LogId, MAX_FRAME_BYTES};
use leader0_node::store::{Kept, Store};
use leader0_wire_agents::extents as codec;
use std::collections::{BTreeMap, HashMap};

/// What the object store holds of a log, as one pack for an event's read (`Node::tier_pack`):
/// its batches from sequence `from` on.
#[derive(Debug)]
pub struct Pack {
    pub from: u64,
    /// Each with its sequences.
    pub batches: Vec<(std::ops::Range<u64>, Bytes)>,
}

/// An extents class is kept by age (`StreamConfig::extents`): not compacted, and no
/// `retention_bytes`, which would cut its logs anywhere in an arena.
pub fn kept_by_age(cfg: &NodeConfig) -> Result<()> {
    if let Some((k, _)) = (cfg.streams.iter())
        .find(|(_, c)| c.extents && (c.compacted || c.retention_bytes.is_some()))
    {
        bail!("extents stream {k:?} is kept by age: not compacted, and no retention_bytes");
    }
    Ok(())
}

/// Retention on an extents stream (the ExtentsTrim model in crates/models/src/extents.rs, WholeArenas): what is past
/// the age limit goes, but of a writer log nothing from the arena start of the first event
/// the limit keeps, since that event and those after it are rebuilt from there. An event is
/// so kept for up to one arena longer than the limit, and never left without its bytes.
///
/// The first batch each log keeps is read to see where its arena starts (one batch a log, and
/// only when something is due). A log whose first kept batch does not say (it holds only the
/// middle of an event larger than a batch) is not trimmed this time. Limitation: the batches go
/// oldest first across the stream's logs, so one log's arena that is not yet whole holds
/// back the younger batches of the stream's other logs; a cut per log if streams of many
/// writers are kept by age.
pub fn trim_arenas(store: &Store, stream: &str, age: u64, now: u64) -> usize {
    if !store.due(stream, age, now) {
        return 0;
    }
    // (what a log keeps is not known where that does not read: nothing goes this time)
    let logs = store.frontiers(Some(stream));
    let kept = logs.and_then(|l| Ok((l, store.cursor_at(stream, now.saturating_sub(age))?)));
    let (logs, kept) = match kept {
        Ok(known) => known,
        Err(e) => {
            tracing::error!("retention of stream {stream:?}: {e}");
            return 0;
        }
    };
    // the stream's logs: all of one with nothing to keep goes; one that appears meanwhile
    // (not in this list) is not touched
    let high: BTreeMap<LogId, u64> = logs.into_iter().map(|f| (f.log, f.high)).collect();
    let mut below: BTreeMap<LogId, u64> = high.keys().map(|l| (l.clone(), u64::MAX)).collect();
    for (log, first) in kept {
        // (a log with nothing at or after that time stands at its end)
        if high.get(&log).is_none_or(|&h| first >= h) {
            continue;
        }
        let id = BatchId {
            log: log.clone(),
            first_seq: first,
        };
        let start = store.get(&id).and_then(|b| {
            let mut starts = b.events().map(|e| codec::arena_start(&e));
            starts.find_map(|s| s.transpose()).and_then(|s| s.ok())
        });
        below.insert(log, start.unwrap_or(0));
    }
    store.trim_stream_below(stream, age, now, &below)
}

/// How long before its age limit a writer log of an extents stream is closed to appends
/// (the ExtentsTrim model in crates/models/src/extents.rs, Slack): more than two nodes' views of what has expired can
/// differ (a pass each, and their clocks), and at most half the limit.
fn idle_slack_ms(age: u64, pass_ms: u64) -> u64 {
    (2 * pass_ms + 10_000).min(age / 2)
}

/// Why a batch is not taken into a stream of an extents class (`StreamConfig::extents`),
/// if it is not: it carries a dedup id (an event the broker dropped would take with it
/// bytes that later events name), or it is for a writer log gone idle (the
/// ExtentsTrim model, CloseIdle): the log's newest batch is within `idle_slack_ms` of its
/// age limit, so a node may already have trimmed the arena this batch would be stored
/// against. The writer starts a new log (a new producer), which is a new arena.
/// Limitation: the batch is parsed here and again by `append`.
pub fn refuses(node: &Node, batch: &Bytes, now: u64) -> Option<&'static str> {
    let stream = std::str::from_utf8(Batch::stream_of(batch)?).ok()?;
    // (of an extents class: `LocalNode::class_refuses` calls this for no other)
    let c = node.config_of(stream)?;
    // (one that does not parse is refused where every batch is parsed)
    let b = Batch::parse(batch.clone()).ok()?;
    if b.keys().any(|k| k.is_some_and(|k| !k.is_empty())) {
        return Some("a dedup id on an extents stream");
    }
    if node.orphan(&b) {
        return Some("an event of an arena whose start retention has taken here");
    }
    let age = c.retention_ms?;
    // a log the node holds nothing of starts here, whatever its first sequence. And a
    // node that lacks the batch before this one cannot say the log is idle: what it
    // misses is newer than what it holds (it was down, or a copy has not reached it)
    let high = node.store.frontier(&b.id.log).high;
    if high == 0 || b.id.first_seq != high {
        return None;
    }
    let limit = now.saturating_sub(age - idle_slack_ms(age, node.cfg.retention_interval_ms));
    let fresh = match node.store.log_newest_ms(&b.id.log) {
        Some(t) => t >= limit,
        // (none of it in RAM: its segments' indexes say. A log with nothing since the
        // limit is at its end in that cursor, not absent from it)
        // (nor is one whose index does not read known to be fresh)
        None => (node.store.cursor_at(stream, limit))
            .is_ok_and(|c| c.get(&b.id.log).is_some_and(|s| *s < high)),
    };
    (!fresh).then_some("a writer log gone idle: its writer starts a new one")
}

/// Whether `b` is of an extents class and its first event is stored against an arena
/// whose start this node has trimmed (the ExtentsTrim model in crates/models/src/extents.rs, HoldArena): the node
/// could never rebuild it, so it does not take it, from a client (`class_refuses`), a
/// peer (`replicate`) or repair (`repair_from`), and is not a copy of it. A fact about
/// what the node holds: the idle rule goes by the time each node's copy landed, which
/// repair makes hours younger on a node that was away. A batch that starts inside an
/// event does not say (its event's first chunk did). Costs a batch of the class a parse
/// of its events and a look at its log's floor.
pub fn orphan(node: &Node, b: &Batch) -> bool {
    (node.config_of(&b.id.log.stream)).is_some_and(|c| c.extents)
        && (b.events().next())
            .and_then(|e| codec::arena_start(&e).ok().flatten())
            .is_some_and(|base| node.store.trimmed(&b.id.log, base))
}

/// The bound's cut of extents stream `stream` (`LocalNode::fit`): how many batches it cut,
/// with what `keep` holds of it and the `cost` of all `keep` brought up to date.
#[allow(clippy::too_many_arguments)]
pub fn cut_arenas(
    node: &Node,
    keep: &mut HashMap<String, Vec<Kept>>,
    stream: &str,
    cost: &mut u64,
    limit: u64,
    budget: u64,
    next: u64,
    bases: &[u64],
    min: u64,
) -> usize {
    // (an event is rebuilt from its arena's start: the ExtentsTrim model in crates/models/src/extents.rs,
    // WholeArenas) what is older than the batch it would fit at goes, as by age,
    // and the arena that batch is in stays whole
    let mut v = keep[stream].clone();
    v.sort_unstable_by_key(|k| (k.time, k.lsn));
    let (mut left, mut bytes, mut until) = (*cost, node.store.stream_bytes(stream), 0);
    for k in &v {
        if fits(left, limit, budget) || bytes < next {
            break;
        }
        (left, bytes, until) = (left - k.cost, bytes.saturating_sub(k.cost), k.time + 1);
    }
    let cut = trim_arenas(&node.store, stream, 0, until);
    // (of what it kept: `bases` also has the segments a delete dooms, whose
    // records the rewrite copies, never this)
    let was: std::collections::HashSet<_> = v.iter().map(|k| k.lsn).collect();
    let mut still = node.store.retained(bases, &[stream], min);
    let mut still = still.remove(stream).unwrap_or_default();
    still.retain(|k| was.contains(&k.lsn));
    let sum = |v: &[Kept]| v.iter().map(|k| k.cost).sum::<u64>();
    *cost = *cost - sum(&v) + sum(&still);
    keep.insert(stream.to_string(), still);
    cut
}

/// One event of an extents stream, rebuilt here from its arena's stored events
/// (the ExtentsRead model in crates/models/src/extents.rs; `Start`, `Read` and `Answer` are its steps). `Err`:
/// there is no such event to serve. `Err(true)`, gone: retention took it or its arena's
/// start (`Recheck`: asked again as it answers, so nothing a trim made unreadable is
/// served after it, and what it made unreadable is gone, not missing). `Err(false)`: this
/// node does not hold every event from the arena's start (`Whole`).
///
/// `cold`: what the object store holds of the log, where the node trimmed some of it
/// (`Node::tier_pack`): the events below the pack's end are read from it, the rest from
/// the node, and only what lies below the pack's start is gone.
pub fn read_event(
    node: &Node,
    log: &LogId,
    seq: u64,
    cold: Option<&Pack>,
) -> Result<Result<Vec<u8>, bool>> {
    node.expire(&log.stream, leader0_node::store::now_ms());
    let packed = cold.and_then(|p| p.batches.last()).map_or(0, |b| b.0.end);
    let gone = |seq: u64| match cold {
        Some(p) => seq < p.from,
        None => node.store.trimmed(log, seq),
    };
    // the log's events from `from` on: the pack's, then a read of the store at a time; a
    // batch that does not read ends them, and the read fails (`Store::read_batch`)
    let damage = std::cell::RefCell::new(None);
    let damaged = &damage;
    let events = |from: u64| {
        let (mut at, mut page) = (from, std::collections::VecDeque::new());
        // (Limitation: the pack's batches before `from` are parsed and passed over)
        let of_pack = cold.into_iter().flat_map(|p| &p.batches);
        let mut of_pack = of_pack.map(|(_, b)| b.clone());
        std::iter::from_fn(move || {
            let fill = |page: &mut std::collections::VecDeque<_>, read: Vec<Bytes>| {
                let batches = read.into_iter().filter_map(|b| Batch::parse(b).ok());
                page.extend(batches.flat_map(|b| b.events()).filter(|e| e.seq >= at));
                !page.is_empty()
            };
            if page.is_empty() && !of_pack.by_ref().any(|b| fill(&mut page, vec![b])) {
                match node.store.log_batches(log, at.max(packed), 1 << 20) {
                    Ok(read) => drop(fill(&mut page, read)),
                    Err(e) => *damaged.borrow_mut() = Some(e),
                }
            }
            let e = page.pop_front()?;
            at = e.seq + 1;
            Some(e)
        })
    };
    let first = events(seq).next().filter(|e| e.seq == seq);
    let rebuilt = first.map(|first| {
        codec::arena_start(&first).and_then(|base| {
            let base = base.context("not the start of an event")?;
            let event = codec::rebuild(events(base), base, seq)?;
            let fits = event
                .as_ref()
                .is_none_or(|e| e.len() < MAX_FRAME_BYTES - 1024);
            anyhow::ensure!(fits, "an event larger than a frame is read with the SDK");
            Ok(event.filter(|_| !gone(base)).ok_or(base))
        })
    });
    if let Some(e) = damaged.take() {
        bail!("{}/{} seq {seq}: {e}", log.stream, log.writer);
    }
    let Some(rebuilt) = rebuilt else {
        return Ok(Err(gone(seq)));
    };
    match rebuilt {
        Ok(event) => Ok(event.map_err(gone)),
        Err(e) => bail!("{}/{} seq {seq}: {e:#}", log.stream, log.writer),
    }
}

/// What the object store holds of tier log `log`, as one pack for an event's read (its
/// arena from its start): every chunk `REMOTE` names, from where the store's log begins.
/// None: it holds none, or the log is deleted.
// Limitation: every chunk of the log for one event; chunks cut where arenas start, and the
// arena's alone read, if sessions grow past a few chunks
pub async fn tier_pack(node: &Node, log: &LogId) -> Result<Option<Pack>> {
    let u = node.uploader.as_ref().context("no object store")?;
    // (a log deleted is not asked of the store, whose packs of it may be gone already)
    if node.store.floor(&log.stream) > log.epoch {
        return Ok(None);
    }
    let unknown = || {
        format!(
            "unknown: {}/{} did not read from the object store; try again",
            log.stream, log.writer
        )
    };
    u.adopted(node).await.with_context(unknown)?;
    let mut pack: Option<Pack> = None;
    let mut at = 0;
    while let Some(chunk) = u
        .read_cold(node, log, at, &leader0_node::obj::FOREGROUND)
        .await
        .with_context(unknown)?
    {
        let p = pack.get_or_insert_with(|| Pack {
            from: chunk.batches.first().map_or(at, |b| {
                Batch::parse(b.clone()).map_or(at, |b| b.id.first_seq)
            }),
            batches: vec![],
        });
        for b in chunk.batches {
            let x = Batch::parse(b.clone())?;
            at = x.end_seq();
            p.batches.push((x.id.first_seq..at, b));
        }
    }
    Ok(pack.filter(|_| node.store.floor(&log.stream) <= log.epoch))
}

/// `Control::ReadEvent` (`addon::Addon::read_event`): the event from the node first (an event
/// it holds whole asks the object store nothing, and reads with the store away), then, for a
/// tier class whose log the node trimmed, from the object store's pack of it.
pub async fn read(node: &Node, log: &LogId, seq: u64) -> Result<Result<Vec<u8>, bool>> {
    let tier = node.uploader.is_some() && node.tier_class(&log.stream);
    match read_event(node, log, seq, None) {
        Ok(Ok(event)) => Ok(Ok(event)),
        warm if !tier => warm,
        _ => {
            let cold = tier_pack(node, log).await?;
            read_event(node, log, seq, cold.as_ref())
        }
    }
}

/// The bound's cut of an extents class (`LocalNode::cut_arenas`), through `LocalNode::fit`.
#[cfg(test)]
mod props_bound {
    use super::*;
    use crate::test_util::{Node, config, log, open, write};
    use leader0_node::node::{StreamConfig, copy_bytes};
    use leader0_node::test_util::logged;
    use std::sync::Arc;
    use std::time::Duration;

    /// Why: an event of an extents stream is rebuilt from its arena's first event on
    /// (the ExtentsTrim model in crates/models/src/extents.rs, WholeArenas). The bound's cut of a class of them that
    /// retains more than the credit copies took the oldest batches wherever the bytes fell:
    /// the rest of the arena it cut into stayed, never to be rebuilt, and an event of it
    /// still to come would be refused as an orphan. It cuts only where an arena starts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_bound_cuts_an_extents_class_only_where_an_arena_starts() {
        let cap = 128u64 << 10;
        let d = tempfile::tempdir().unwrap();
        let class = StreamConfig {
            retention_ms: Some(1 << 40),
            extents: true,
            ..Default::default()
        };
        let mut c = config(&d, &[("acme/*", class)]);
        (c.retention_bytes, c.copy_ratio) = (Some(cap), Some(1.0));
        let node = open(c).await;
        let id = log("acme/s");
        // arenas of 7 events, each event a batch of its own, stored as a producer stores it
        for i in 0..1_200u64 {
            write(&node, "high", 2 * i, 1_000).await;
            write(&node, "high", 2 * i + 1, 1_000).await;
            let mut e = vec![leader0_node::chunks::WHOLE, codec::VERSION, (i % 7) as u8];
            e.resize(1_000, 0);
            let b = Batch::encode(&id, i, &[(i, &e[..])]).unwrap();
            assert!(node.append(1, b).await.is_success(), "event {i} refused");
            if i % 3 == 2 {
                node.apply_retention().await.unwrap();
            }
        }
        let forced = node.forced.lock().get("acme/*").copied().unwrap_or(0);
        assert!(forced > 0, "the bound cut nothing");
        let held = node.store.ids(&id, 0, 1 << 20).unwrap();
        let held: Vec<u64> = held.iter().map(|x| x.0).collect();
        assert_eq!(
            held.first().map(|f| f % 7),
            Some(0),
            "inside an arena: {held:?}"
        );
    }

    /// Why: a delete's rewrite and the cap's cut run in the same pass, the rewrite's copies
    /// (`whole`) apart from the cap's (`keep`). The cut of an extents class rebuilt what it
    /// keeps from every segment the pass drops, the doomed ones too: the records a rewrite
    /// copies came back into what the cap copies, the class's cost grew instead of shrinking,
    /// and the bound cut it further, or cut a stream that fits. A cut leaves what is kept of
    /// the segments it was kept from.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_bound_s_cut_of_an_extents_class_keeps_out_what_a_rewrite_copies() {
        let d = tempfile::tempdir().unwrap();
        let class = StreamConfig {
            retention_ms: Some(1 << 40),
            extents: true,
            ..Default::default()
        };
        let low = StreamConfig {
            retention_bytes: Some(1 << 30),
            ..Default::default()
        };
        let node = open(config(&d, &[("acme/*", class), ("low", low)])).await;
        let id = log("acme/s");
        // arenas of 5 events, each a batch of its own, the class retaining more than "low"
        for i in 0..30u64 {
            let mut e = vec![leader0_node::chunks::WHOLE, codec::VERSION, (i % 5) as u8];
            e.resize(1_500, 0);
            let b = Batch::encode(&id, i, &[(i, &e[..])]).unwrap();
            assert!(node.append(1, b).await.is_success(), "event {i} refused");
            write(&node, "low", i, 300).await;
        }
        node.store.absorb();
        let bases: Vec<u64> = node.wal.reader.sealed().iter().map(|s| s.0).collect();
        assert!(bases.len() >= 3, "{bases:?}");
        // the cap drops the first segment, a delete dooms the next two (their records the
        // rewrite copies: not the cap's)
        let mut keep = node.store.retained(&bases[..1], &["acme/s", "low"], 0);
        let seqs = |s: &str| keep[s].len();
        let n = seqs("acme/s");
        assert!(
            n % 5 != 0 && n > 5,
            "an arena runs on into the doomed segments: {n}"
        );
        // room for all but the first arena
        let mut by_age = keep["acme/s"].clone();
        by_age.sort_unstable_by_key(|k| (k.time, k.lsn));
        let first: u64 = by_age.iter().take(5).map(|k| k.cost).sum();
        let cost: u64 = keep.values().flatten().map(|k| k.cost).sum();
        let budget = copy_bytes(cost - first, node.copy_limit());
        node.fit(&mut keep, budget, &bases[..3], 0);
        let forced = node.forced.lock().clone();
        assert_eq!(
            forced.get("low"),
            None,
            "a stream that fits was cut: {forced:?}"
        );
        let held = node.store.ids(&id, 0, 1 << 20).unwrap();
        assert_eq!(
            held.first().map(|x| x.0),
            Some(5),
            "cut past the first arena"
        );
        let left: u64 = keep.values().flatten().map(|k| k.cost).sum();
        assert!(
            fits(left, node.copy_limit(), budget),
            "{left} over {budget}"
        );
    }

    /// Events of extents stream `stream`, `n` of `size` bytes from sequence and time `from`,
    /// each a batch of its own, in arenas of `arena`.
    async fn arenas(node: &Arc<Node>, stream: &str, from: u64, n: u64, arena: u64, size: usize) {
        for i in from..from + n {
            let mut e = vec![
                leader0_node::chunks::WHOLE,
                codec::VERSION,
                (i % arena) as u8,
            ];
            e.resize(size, 0);
            let b = Batch::encode(&log(stream), i, &[(i, &e[..])]).unwrap();
            assert!(node.append(1, b).await.is_success(), "event {i} refused");
            // (each its own millisecond: an extents cut goes by append time and takes a
            // millisecond's events together)
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    fn extents_class() -> StreamConfig {
        StreamConfig {
            retention_ms: Some(1 << 40),
            extents: true,
            ..Default::default()
        }
    }

    /// Why: the cut of an extents class goes no further than the bound needs, to the first
    /// arena start past the batches whose copies it cannot afford, and says so once a key:
    /// the oldest arena of a class kept by age, not every arena the dropped segments hold.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_bound_s_cut_of_an_extents_class_goes_to_the_first_arena_that_fits() {
        let d = tempfile::tempdir().unwrap();
        let node = open(config(&d, &[("acme/*", extents_class())])).await;
        arenas(&node, "acme/s", 0, 60, 5, 1_000).await;
        node.store.absorb();
        let bases: Vec<u64> = node.wal.reader.sealed().iter().map(|s| s.0).collect();
        let mut keep = node.store.retained(&bases, &["acme/s"], 0);
        assert!(keep["acme/s"].len() > 20, "{}", keep["acme/s"].len());
        // room for all but the first arena
        let first: u64 = (keep["acme/s"].iter()).take(5).map(|k| k.cost).sum();
        let cost: u64 = keep.values().flatten().map(|k| k.cost).sum();
        let budget = copy_bytes(cost - first, node.copy_limit());
        let ((), said) = logged(|| node.fit(&mut keep, budget, &bases, 0));
        let held = node.store.ids(&log("acme/s"), 0, 1 << 20).unwrap();
        assert_eq!(
            held.first().map(|x| x.0),
            Some(5),
            "cut past the first arena"
        );
        let left: u64 = keep.values().flatten().map(|k| k.cost).sum();
        assert_eq!(left, cost - first, "the cost kept is not what is left");
        let warned = |s: &str| {
            s.matches("cut stream acme/* short of its retention")
                .count()
        };
        assert_eq!(warned(&said), 1, "{said}");
        // the next cut of the class is not said again
        let budget = copy_bytes(cost - 2 * first, node.copy_limit());
        let ((), said) = logged(|| node.fit(&mut keep, budget, &bases, 0));
        let held = node.store.ids(&log("acme/s"), 0, 1 << 20).unwrap();
        assert_eq!(held.first().map(|x| x.0), Some(10), "{said}");
        assert_eq!(warned(&said), 0, "{said}");
    }

    /// Why: the bound cuts the stream furthest over its share down to the next one, then
    /// both. Two extents streams that retain the same bytes are cut by turns: the one that
    /// is only level with the next is still over it, and stopping there cut it nothing and
    /// left the other to be cut for both.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_bound_cuts_extents_streams_level_with_each_other_by_turns() {
        let d = tempfile::tempdir().unwrap();
        let node = open(config(&d, &[("acme/*", extents_class())])).await;
        // (every event an arena's start: any cut is at one; and each its own millisecond,
        // since the cut goes by append time and takes a millisecond's events together: two
        // of one stream's in one would be cut as one, and the bound met before the turn)
        for i in 0..30 {
            arenas(&node, "acme/a", i, 1, 1, 1_000).await;
            tokio::time::sleep(Duration::from_millis(2)).await;
            arenas(&node, "acme/b", i, 1, 1, 1_000).await;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        node.store.absorb();
        assert_eq!(
            node.store.stream_bytes("acme/a"),
            node.store.stream_bytes("acme/b")
        );
        let bases: Vec<u64> = node.wal.reader.sealed().iter().map(|s| s.0).collect();
        let mut keep = node.store.retained(&bases, &["acme/a", "acme/b"], 0);
        // room for all but each stream's oldest event (an event's cost is its share of the
        // group commit it was in, so the two need not cost the same)
        let oldest = |s: &str| {
            (keep[s].iter())
                .min_by_key(|k| (k.time, k.lsn))
                .unwrap()
                .cost
        };
        let two = oldest("acme/a") + oldest("acme/b");
        let cost: u64 = keep.values().flatten().map(|k| k.cost).sum();
        node.fit(
            &mut keep,
            copy_bytes(cost - two, node.copy_limit()),
            &bases,
            0,
        );
        for s in ["acme/a", "acme/b"] {
            let held = node.store.ids(&log(s), 0, 1 << 20).unwrap();
            assert_eq!(held.first().map(|x| x.0), Some(1), "{s}");
        }
    }

    /// Why: what the cut of an extents class leaves kept is what the bound counts on: had
    /// it lost the cost of the other streams, the bound would stop with the copies still
    /// over the budget (or count a later cut below nothing).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_bound_counts_what_the_others_keep_past_an_extents_cut() {
        let d = tempfile::tempdir().unwrap();
        let low = StreamConfig {
            retention_bytes: Some(1 << 30),
            ..Default::default()
        };
        let node = open(config(&d, &[("acme/*", extents_class()), ("low", low)])).await;
        for i in 0..40 {
            arenas(&node, "acme/s", i, 1, 1, 1_000).await;
            write(&node, "low", i, 500).await;
        }
        node.store.absorb();
        let bases: Vec<u64> = node.wal.reader.sealed().iter().map(|s| s.0).collect();
        let mut keep = node.store.retained(&bases, &["acme/s", "low"], 0);
        let low: u64 = keep["low"].iter().map(|k| k.cost).sum();
        let budget = copy_bytes(low / 2, node.copy_limit());
        node.fit(&mut keep, budget, &bases, 0);
        let left: u64 = keep.values().flatten().map(|k| k.cost).sum();
        assert!(
            fits(left, node.copy_limit(), budget),
            "{left} over {budget}"
        );
    }
}

/// One event of an extents stream, rebuilt by the node that holds its log (`read_event`).
#[cfg(test)]
mod props_event {
    use super::*;
    use crate::test_util::{Node, open};
    use codec::{Encoder, Extents};
    use std::sync::Arc;

    fn log(writer: &str) -> LogId {
        LogId {
            stream: "s".into(),
            writer: writer.into(),
            epoch: 1,
        }
    }

    /// Writes `events` to the log as an extents producer sends them (a stored event in chunks,
    /// a chunk a batch), and returns where each starts.
    async fn send(node: &Arc<Node>, log: &LogId, events: &[Vec<u8>]) -> Vec<u64> {
        let (mut enc, mut seq, mut firsts) = (Encoder::new(Extents::default()), 0, vec![]);
        for e in events {
            firsts.push(seq);
            let stored = enc.encode(seq, e).unwrap();
            for chunk in leader0_node::chunks::chunks(&stored, leader0_node::chunks::CHUNK_BYTES) {
                let b = Batch::encode(log, seq, &[(seq, &chunk)]).unwrap();
                assert!(node.append(1, b).await.is_success());
                seq += 1;
            }
        }
        firsts
    }

    fn bytes(len: usize, salt: u64) -> Vec<u8> {
        let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ salt;
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect()
    }

    /// Why: a reader that holds no arena (a debugger opening one request) asks a node for one
    /// event. The node must give back the bytes that were sent, for an event of any size up
    /// to what a frame holds: one of a few bytes, one that takes several of the node's reads
    /// of its log, one that copies from the events before it. And it must say what is not an
    /// event: a sequence number inside one is an error, one past the log's end is not there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_gives_back_each_event_of_a_log_as_it_was_sent() {
        let d = tempfile::tempdir().unwrap();
        let node = open(NodeConfig::single(0, "a", d.path().into(), "tok".into())).await;
        let large = bytes(3 << 20, 1);
        let again = [&large[..40_000], b"and what is new"].concat();
        let events = [bytes(20_000, 0), large, again, b"small".to_vec()];
        let firsts = send(&node, &log("w"), &events).await;
        for (first, event) in firsts.iter().zip(&events) {
            let got = read_event(&node, &log("w"), *first, None).unwrap();
            assert!(got.as_ref() == Ok(event), "the event at {first}");
        }
        // the 3 MiB event is several stored events: none but its first is an event's start
        assert!(firsts[2] - firsts[1] > 2);
        let e = read_event(&node, &log("w"), firsts[1] + 1, None).unwrap_err();
        assert!(
            format!("{e:#}").contains("not the start of an event"),
            "{e:#}"
        );
        let end = firsts[3] + 1;
        assert_eq!(read_event(&node, &log("w"), end, None).unwrap(), Err(false));
        assert_eq!(
            read_event(&node, &log("none"), 0, None).unwrap(),
            Err(false)
        );
    }

    /// Why: the node's answer is one frame. An event that fits one is served, to the byte;
    /// one byte more and it is refused with what to do instead, not cut and not sent as a
    /// frame the reader's connection would drop.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_event_is_served_up_to_what_a_frame_holds_and_refused_past_it() {
        let d = tempfile::tempdir().unwrap();
        let node = open(NodeConfig::single(0, "a", d.path().into(), "tok".into())).await;
        let most = MAX_FRAME_BYTES - 1024 - 1;
        let fits = bytes(most, 2);
        send(&node, &log("fits"), std::slice::from_ref(&fits)).await;
        assert!(read_event(&node, &log("fits"), 0, None).unwrap() == Ok(fits));
        send(&node, &log("over"), &[bytes(most + 1, 3)]).await;
        let e = read_event(&node, &log("over"), 0, None).unwrap_err();
        assert!(format!("{e:#}").contains("larger than a frame"), "{e:#}");
    }
}

/// Model-based test of retention on an extents stream (`trim_arenas`) against
/// the ExtentsTrim model in crates/models/src/extents.rs: a writer log of arenas on a real store, appended to and
/// trimmed at any age, through absorbed segments, streams out of RAM and restarts.
#[cfg(test)]
mod model_arenas {
    use super::*;
    use leader0_node::node::{StreamConfig, trim};
    use leader0_node::proto::{batch_ident, encode_log_key};
    use leader0_node::store::Dormancy;
    use leader0_node::summary::Db;
    use leader0_storage::record::Meta;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Op {
        /// the log's next event: a reset, or stored against its arena
        Append(bool),
        /// a retention pass that keeps the newest `keep` time units
        Trim(u64),
        /// absorbed, a checkpoint, then every stream that can leaves RAM
        Doze,
        /// the same, then a crash and a restart
        Crash,
        /// the cleaner copies the oldest batch the log holds in an absorbed segment forward
        Copy,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        prop::collection::vec(
            prop_oneof![
                6 => prop::bool::weighted(0.3).prop_map(Op::Append),
                3 => (0u64..12).prop_map(Op::Trim),
                1 => Just(Op::Doze),
                1 => Just(Op::Crash),
                2 => Just(Op::Copy),
            ],
            1..50,
        )
    }

    fn log_id(writer: &str) -> LogId {
        LogId {
            stream: "acme/session".into(),
            writer: writer.into(),
            epoch: 1,
        }
    }

    /// An event as an extents producer stores it, as far as a trim reads it: whole, of this
    /// version, its arena `back` events back.
    fn stored(back: u64) -> Vec<u8> {
        assert!(back < 128, "one byte of varint");
        vec![
            leader0_node::chunks::WHOLE,
            codec::VERSION,
            back as u8,
            0,
            0,
        ]
    }

    /// Appends one event to the log at append time `time`, durable at once: where it is, and
    /// its record.
    fn append(
        log: &mut leader0_storage::Log,
        s: &Store,
        id: &LogId,
        seq: u64,
        back: u64,
        time: u64,
    ) -> (leader0_storage::Lsn, Meta, Bytes) {
        let bytes = Batch::encode(id, seq, &[(seq, &stored(back)[..])]).unwrap();
        let b = Batch::parse(bytes).unwrap();
        assert!(matches!(s.reserve(&b), leader0_node::store::Reserve::New));
        let m = Meta {
            key: encode_log_key(id),
            first_seq: seq,
            count: 1,
            tag: batch_ident(&b.bytes),
            time_ms: time,
            accept_ms: time,
        };
        let lsn = log.append(&[(m.clone(), &b.bytes[..])]).unwrap();
        s.mark_durable(&b, lsn);
        (lsn, m, b.bytes)
    }

    /// The sequences the node holds of the log, in order.
    fn held(s: &Store, id: &LogId) -> Vec<u64> {
        s.ids(id, 0, 1 << 20).unwrap().iter().map(|x| x.0).collect()
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]

        /// Why: an event of an extents stream is rebuilt from its arena's first event on. A
        /// trim that cuts where the age limit falls leaves the rest of that arena on disk
        /// and unreadable, for as long as the stream is kept. Whatever the arenas and the
        /// age, after a trim every event the node holds must have its arena's first event
        /// there too (NoOrphan), nothing younger than the limit may be gone (OnlyExpired),
        /// and nothing may be kept past the arena that the limit falls in. A second log of
        /// the stream, never trimmed here, must not be touched by the first one's cut.
        #[test]
        fn a_trim_cuts_a_log_only_where_an_arena_starts(small: bool, ops in ops()) {
            let dir = tempfile::tempdir().unwrap();
            let mut c = leader0_storage::Config::new(dir.path().join("log"));
            c.segment_size = if small { 4096 + 400 } else { 1 << 20 };
            c.spares = 0;
            let mut log = leader0_storage::Log::open(c).unwrap();
            let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
            let mut s = Store::open(log.reader(), db).unwrap();
            let (id, other) = (log_id("agent"), log_id("tool"));
            // the reference: each event's arena start; the clock is one unit an event
            let mut start: Vec<u64> = vec![];
            let mut floor = 0u64;
            // the furthest any trim's age limit has reached
            let mut limit = 0u64;
            let mut clock = 100u64;
            // where each event of the log is, and its record (the cleaner's view)
            let mut at_lsn = vec![];
            for op in ops {
                match op {
                    Op::Append(reset) => {
                        let seq = start.len() as u64;
                        // (a log's first event starts its arena; so does the one after a trim
                        // took all of it: the node closes a log gone idle, the ExtentsTrim model)
                        let begins = reset || seq == 0 || floor == seq;
                        let at = if begins { seq } else { start[seq as usize - 1] };
                        clock += 1;
                        at_lsn.push(append(&mut log, &s, &id, seq, seq - at, clock));
                        append(&mut log, &s, &other, seq, 0, clock);
                        start.push(at);
                    }
                    Op::Trim(keep) => {
                        // an event appended at `t` is past the limit when clock - t > keep
                        let n = trim_arenas(&s, "acme/session", keep, clock);
                        // (the event appended at the clock's `now` is 0 old: `keep + 1` are kept)
                        let first_kept = (start.len() as u64).saturating_sub(keep + 1);
                        let want = match start.get(first_kept as usize) {
                            Some(at) => *at,
                            None => start.len() as u64,
                        };
                        // the other log's events are all resets. It is cut no further than
                        // the limit, and holds no hole (it may be cut less: the batches go
                        // oldest first, and the first that stays ends the trim)
                        let theirs = held(&s, &other);
                        limit = limit.max(first_kept);
                        prop_assert!(theirs.first().is_none_or(|f| *f <= limit), "{:?}", theirs);
                        let whole: Vec<u64> = (theirs.first().copied().unwrap_or(0)..start.len() as u64).collect();
                        prop_assert!(theirs.is_empty() || theirs == whole, "a hole: {:?}", theirs);
                        floor = floor.max(want);
                        let _ = n;
                    }
                    Op::Copy => {
                        // (as `Node::clean`: a batch it sees retained in an absorbed segment
                        // is written again with its record, and takes the old one's place)
                        let end = s.absorbed_end();
                        let old = (at_lsn.iter_mut().skip(floor as usize))
                            .find(|(lsn, m, _)| *lsn < end && s.retains(*lsn, m));
                        if let Some((lsn, m, bytes)) = old {
                            let new = log.append(&[(m.clone(), &bytes[..])]).unwrap();
                            s.moved([(*lsn, new, &*m, bytes.len() as u32)]);
                            *lsn = new;
                        }
                    }
                    Op::Doze | Op::Crash => {
                        s.absorb();
                        s.checkpoint().unwrap();
                        s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                        if matches!(op, Op::Crash) {
                            let db = s.db_for_test();
                            drop(s);
                            s = Store::open(log.reader(), db).unwrap();
                        }
                    }
                }
                let got = held(&s, &id);
                // NoOrphan: what is held starts at an arena's first event, and is all there
                if let Some(first) = got.first() {
                    prop_assert_eq!(start[*first as usize], *first, "the log starts inside an arena: {:?}", got);
                }
                let all: Vec<u64> = (got.first().copied().unwrap_or(0)..start.len() as u64).collect();
                prop_assert!(got.is_empty() || got == all, "a hole: {:?}", got);
                // exactly the reference: the arena start of the first event the limit kept
                let want: Vec<u64> = (floor..start.len() as u64).collect();
                prop_assert_eq!(got, want, "floor {}", floor);
                // what the idle rule goes by (`class_refuses`): the log's newest batch is its
                // last event, never an older one the cleaner put back in RAM (None: the
                // segments' indexes say, `cursor_at`)
                if let Some(t) = s.log_newest_ms(&id) {
                    prop_assert_eq!(t, clock, "the log's newest batch is its last event");
                }
            }
        }
    }

    /// Why: a trim that finds nothing due must cost nothing (a read asks before it is
    /// served), and a log whose first kept batch does not say where its arena starts (not
    /// an extents event) must be left whole: cutting it would be a guess.
    #[test]
    fn nothing_due_costs_nothing_and_a_log_that_does_not_say_is_left_whole() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = leader0_storage::Config::new(dir.path().join("log"));
        c.spares = 0;
        let mut log = leader0_storage::Log::open(c).unwrap();
        let s = Store::open(log.reader(), Db::memory()).unwrap();
        let id = log_id("agent");
        for seq in 0..4 {
            append(&mut log, &s, &id, seq, seq, 100 + seq);
        }
        assert_eq!(
            trim_arenas(&s, "acme/session", 50, 104),
            0,
            "nothing is due"
        );
        assert_eq!(
            trim_arenas(&s, "acme/none", 0, 104),
            0,
            "a stream it does not hold"
        );
        // one arena: with its last event kept, all of it is
        assert_eq!(trim_arenas(&s, "acme/session", 0, 103), 0);
        assert_eq!(held(&s, &id), [0, 1, 2, 3]);
        // all of it past the limit: all of it goes
        assert_eq!(trim_arenas(&s, "acme/session", 0, 104), 4);
        // events that are not an extents producer's
        let plain = log_id("plain");
        for seq in 0..4 {
            let bytes = Batch::encode(&plain, seq, &[(seq, b"not an extents event")]).unwrap();
            let b = Batch::parse(bytes).unwrap();
            assert!(matches!(s.reserve(&b), leader0_node::store::Reserve::New));
            let m = Meta {
                key: encode_log_key(&plain),
                first_seq: seq,
                count: 1,
                tag: batch_ident(&b.bytes),
                time_ms: 200 + seq,
                accept_ms: 200 + seq,
            };
            let lsn = log.append(&[(m, &b.bytes[..])]).unwrap();
            s.mark_durable(&b, lsn);
        }
        assert_eq!(trim_arenas(&s, "acme/session", 1, 203), 0);
        assert_eq!(held(&s, &plain), [0, 1, 2, 3]);
        // a class with a size limit and no age: a cut by bytes falls anywhere in an arena, so
        // nothing is cut
        let by_size = StreamConfig {
            extents: true,
            retention_bytes: Some(1),
            ..Default::default()
        };
        assert_eq!(
            trim::<crate::Agents>(&s, "acme/session", &by_size, u64::MAX),
            0
        );
        assert_eq!(held(&s, &plain), [0, 1, 2, 3]);
        let plain_class = StreamConfig {
            retention_bytes: Some(1),
            ..Default::default()
        };
        assert!(trim::<crate::Agents>(&s, "acme/session", &plain_class, u64::MAX) > 0);
    }

    /// Why: what a trim keeps is what the store lists. An arena over two segments, its first
    /// events past the limit: where the later segment's index does not read, a list cut short
    /// takes the log for one with nothing to keep, and the arena's start goes from under the
    /// events that are kept. Nothing goes while it does not read, nor while the summary does not.
    #[test]
    fn a_stream_that_does_not_read_is_not_trimmed() {
        use std::os::unix::fs::FileExt;
        let dir = tempfile::tempdir().unwrap();
        let mut c = leader0_storage::Config::new(dir.path().join("log"));
        c.spares = 0;
        let mut log = leader0_storage::Log::open(c).unwrap();
        let s = Store::open(log.reader(), Db::memory()).unwrap();
        let id = log_id("agent");
        for seq in 0..4 {
            append(&mut log, &s, &id, seq, seq, 100 + seq);
            if seq % 2 == 1 {
                assert!(log.seal_active().unwrap());
                log.wait_index().unwrap();
            }
        }
        s.absorb();
        s.checkpoint().unwrap();
        let idle = Dormancy {
            idle_ms: 0,
            budget: 0,
        };
        s.evict(idle, 0);
        s.set_failpoint(Some("summary:read"));
        assert_eq!(trim_arenas(&s, "acme/session", 0, 104), 0);
        s.set_failpoint(None);
        // the limit keeps the last two events, and so the arena they are in
        let trim = || trim_arenas(&s, "acme/session", 2, 104);
        let files = std::fs::read_dir(dir.path().join("log")).unwrap();
        let files = files.map(|e| e.unwrap().path());
        let last = files.filter(|p| p.extension().is_some_and(|x| x == "idx"));
        let file = (std::fs::File::options().read(true).write(true))
            .open(last.max().unwrap())
            .unwrap();
        let mut whole = vec![0; file.metadata().unwrap().len() as usize];
        file.read_exact_at(&mut whole, 0).unwrap();
        file.set_len(0).unwrap();
        assert!(s.due("acme/session", 2, 104));
        assert_eq!(trim(), 0);
        file.write_all_at(&whole, 0).unwrap();
        assert_eq!(held(&s, &id), [0, 1, 2, 3]);
        assert_eq!(trim(), 0);
        assert_eq!(trim_arenas(&s, "acme/session", 0, 104), 4);
    }

    /// Why: the margin before its age limit at which a log is closed must be more than two
    /// nodes can differ by (a pass each and their clocks), and can never be the whole limit,
    /// or a class with a short limit would take no second event at all.
    #[test]
    fn the_margin_is_two_passes_and_ten_seconds_and_at_most_half_the_limit() {
        assert_eq!(idle_slack_ms(3_600_000, 5_000), 20_000);
        assert_eq!(idle_slack_ms(30_000, 5_000), 15_000);
        assert_eq!(idle_slack_ms(2_000, 0), 1_000);
    }
}

/// What a client's append to an extents class is refused for (`LocalNode::class_refuses`,
/// `LocalNode::orphan`), on the client's path (`LocalNode::handle`).
#[cfg(test)]
mod props_class_refuses {
    use super::*;
    use crate::test_util::{Node, config, log, open, write};
    use leader0_node::node::{Ident, StreamConfig};
    use leader0_node::proto::{AckStatus, Frame, Kind};
    use leader0_wire::proto::{encode_append, parse_frame_ack};
    use std::sync::Arc;

    async fn append(node: &Arc<Node>, b: Bytes) -> AckStatus {
        let f = Frame::new(Kind::Append, 1, encode_append(1, &b));
        let f = node.handle(f, Ident::Client).await.unwrap();
        parse_frame_ack(&f).unwrap().status
    }

    /// One event as an extents producer stores it: whole, its arena `back` events back.
    fn event(stream: &str, seq: u64, back: u8) -> Bytes {
        let stored = [leader0_node::chunks::WHOLE, codec::VERSION, back, 0, 0];
        Batch::encode(&log(stream), seq, &[(seq, &stored[..])]).unwrap()
    }

    fn class(retention_ms: u64) -> StreamConfig {
        StreamConfig {
            retention_ms: Some(retention_ms),
            extents: true,
            ..Default::default()
        }
    }

    /// Why: an event the broker drops as a duplicate takes with it bytes later events of its
    /// arena name, so a batch with a dedup id is refused on an extents stream. On a stream of
    /// any other class the id is what dedup goes by, and the batch is taken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dedup_id_is_refused_on_an_extents_stream_alone() {
        let d = tempfile::tempdir().unwrap();
        let other = StreamConfig {
            retention_ms: Some(60_000),
            ..Default::default()
        };
        let node = open(config(&d, &[("acme/*", class(60_000)), ("other/*", other)])).await;
        let keyed = |stream: &str| {
            Batch::encode_keyed(
                &log(stream),
                0,
                &[(0, b"id", &[leader0_node::chunks::WHOLE][..])],
            )
            .unwrap()
        };
        assert_eq!(append(&node, keyed("acme/s")).await, AckStatus::Rejected);
        assert_eq!(append(&node, keyed("plain")).await, AckStatus::Ok);
        assert_eq!(append(&node, keyed("other/s")).await, AckStatus::Ok);
        assert_eq!(append(&node, event("acme/s", 0, 0)).await, AckStatus::Ok);
    }

    /// Why: a node never takes an event of an extents class whose arena's start it has
    /// trimmed (spec/extents/ExtentsTrim.tla, HoldArena): it could never rebuild it. Only an
    /// extents class's batch is such an orphan: the same bytes on a stream of another class
    /// are events like any other.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_event_whose_arena_start_is_trimmed_is_an_orphan_of_an_extents_class_alone() {
        let d = tempfile::tempdir().unwrap();
        let plain = StreamConfig {
            retention_ms: Some(60_000),
            ..Default::default()
        };
        let node = open(config(&d, &[("acme/*", class(60_000)), ("free/*", plain)])).await;
        for s in ["acme/s", "free/s"] {
            for seq in 0..2 {
                assert_eq!(append(&node, event(s, seq, 0)).await, AckStatus::Ok);
            }
        }
        node.apply_retention_at(leader0_node::store::now_ms() + 120_000)
            .await
            .unwrap();
        for s in ["acme/s", "free/s"] {
            assert!(
                node.store.trimmed(&log(s), 0),
                "{s}: the arena's start is trimmed"
            );
        }
        // (past the log's high: the idle rule does not look at it)
        let orphan = |s: &str| Batch::parse(event(s, 3, 3)).unwrap();
        assert!(node.orphan(&orphan("acme/s")));
        assert!(!node.orphan(&orphan("free/s")), "not an extents class");
        assert_eq!(
            append(&node, event("acme/s", 3, 3)).await,
            AckStatus::Rejected
        );
        assert_eq!(append(&node, event("free/s", 3, 3)).await, AckStatus::Ok);
    }

    /// Why: a node may already have trimmed the arena of a writer log gone idle (its newest
    /// batch within `idle_slack_ms` of the age limit: spec/extents/ExtentsTrim.tla,
    /// CloseIdle), so the batch that would go on with it is refused and its writer starts a
    /// new log. Only the batch at the log's high is asked about: a log the node holds nothing
    /// of starts here, and a node that lacks the batch before cannot say the log is idle.
    /// Whether the log is idle is read from its newest batch in RAM, or, out of RAM, from
    /// where the log stands in a cursor at the limit: at its end there, nothing came since.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_writer_log_is_idle_once_its_newest_batch_is_within_the_slack_of_its_age() {
        let age = 3_600_000;
        let d = tempfile::tempdir().unwrap();
        let mut c = config(&d, &[("acme/*", class(age))]);
        (c.dormant_after_ms, c.hot_streams_bytes) = (0, 0);
        let node = open(c).await;
        for seq in 0..2 {
            assert_eq!(
                append(&node, event("acme/s", seq, seq as u8)).await,
                AckStatus::Ok
            );
        }
        let id = log("acme/s");
        let t = node.store.log_newest_ms(&id).expect("in RAM");
        let idle_at = t + age - idle_slack_ms(age, node.cfg.retention_interval_ms);
        let refuses = |b: Bytes, now: u64| refuses(&node, &b, now).is_some();
        let next = event("acme/s", 2, 2);
        // in RAM: fresh within the slack, a millisecond in, at its edge; idle past it
        assert!(!refuses(next.clone(), t + 5_000));
        assert!(!refuses(next.clone(), idle_at));
        assert!(refuses(next.clone(), idle_at + 1), "idle");
        // not at the log's high: one past it, or of a log the node holds nothing of
        assert!(!refuses(event("acme/s", 3, 3), idle_at + 1));
        let other = |seq| {
            let id = LogId {
                writer: "v".into(),
                ..log("acme/s")
            };
            let stored = [leader0_node::chunks::WHOLE, codec::VERSION, 0, 0, 0];
            Batch::encode(&id, seq, &[(seq, &stored[..])]).unwrap()
        };
        assert!(!refuses(other(0), idle_at + 1));
        assert!(!refuses(other(5), idle_at + 1));
        // out of RAM: the log's place in a cursor at the limit says
        for seq in 0..8 {
            write(&node, "filler", seq, 5_000).await;
        }
        node.apply_retention().await.unwrap();
        assert_eq!(node.store.streams_in_ram(), ["filler"], "acme/s on disk");
        assert_eq!(node.store.log_newest_ms(&id), None, "out of RAM");
        assert!(!refuses(next.clone(), t + 5_000));
        assert!(refuses(next.clone(), t + age), "idle");
    }
}

/// An event read of a damaged record (Core's `node::props_damage`).
#[cfg(test)]
mod props_damage {
    use super::*;
    use crate::test_util::Node;
    use std::os::unix::fs::FileExt;
    use std::sync::Arc;

    fn payload(seq: u64) -> Vec<u8> {
        format!("the payload of batch {seq:04}, and of no other batch of the log").into_bytes()
    }

    fn batch(seq: u64) -> Bytes {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, &payload(seq)[..])]).unwrap()
    }

    /// A node of one, with no tail cache: every read reads its disk.
    async fn node(d: &tempfile::TempDir) -> Arc<Node> {
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        (c.target_copies, c.tail_cache_bytes) = (1, 0);
        crate::test_util::open(c).await
    }

    /// Flips a bit of batch `seq`'s payload where the log holds it.
    fn damage(d: &tempfile::TempDir, seq: u64) {
        let want = payload(seq);
        for e in std::fs::read_dir(d.path().join("log")).unwrap() {
            let p = e.unwrap().path();
            let n = p.file_name().unwrap().to_string_lossy().to_string();
            if !(n.starts_with("seg-") && n.ends_with(".log")) {
                continue;
            }
            let b = std::fs::read(&p).unwrap();
            if let Some(at) = b.windows(want.len()).position(|w| w == &want[..]) {
                let f = std::fs::File::options().write(true).open(&p).unwrap();
                f.write_all_at(&[b[at + 4] ^ 0x20], (at + 4) as u64)
                    .unwrap();
                return;
            }
        }
        panic!("batch {seq} not found");
    }

    /// Why: an event read of a batch whose record does not read is an error, not an event
    /// retention took (`gone`): a reader told it is gone passes over it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_event_read_of_a_batch_that_does_not_read_fails() {
        let d = tempfile::tempdir().unwrap();
        let node = node(&d).await;
        for seq in 0..2 {
            assert!(node.append(1, batch(seq)).await.is_success());
        }
        let log = Batch::parse(batch(0)).unwrap().id.log;
        damage(&d, 0);
        // (the record's error, not what the event is: an event of no extents arena)
        let e = read_event(&node, &log, 0, None).unwrap_err();
        assert!(format!("{e:#}").contains("reading lsn"), "{e:#}");
    }
}

#[cfg(test)]
mod model_tier_events;
