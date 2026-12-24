//! The ids the export's dedup window holds, on the node's own disk (`streams.redb`), so that a
//! restarted exporter reads none of the table's files for them (the Export model,
//! crates/models/src/export.rs):
//!
//!   ids_first     `Exporter::record`: a commit's ids and how far each log is read are durable
//!                 here before anything of the commit is sent
//!   ids_below     `Exporter::rebuild`: only ids below the table's watermark are held
//!   gap_first     `Exporter::fill`: a stream is read on only once the ids of its logs are held
//!                 up to the table's watermarks, those past the list read from the logs
//!   ids_whole     `Exporter::fill`: what the logs gave is written here too, and a log's mark
//!                 moves only where the list is whole below it (`Exporter::record`)
//!   log_window    `short_logs`: the operator is told of a log kept for less than the window
//!   wait_fill     `Exporter::fill`: a stream whose logs its peers still fill waits
//!
//! Two tables beside the node's others, both only a memory of what the export's table and the
//! node's log say. A release before them ignores them and one after it finds each log's mark
//! behind the watermark, and reads its log: `summary::VERSION` stays.
//!
//! Limitation: a commit that never landed leaves its ids here, and the read after it may keep
//! another of an id's copies: a later copy at the window's very edge may then be skipped.
//! Limitation: a window made longer misses the ids let go under the shorter one, for that long.
//! Limitation: a mark a log is kept until its stream is deleted, as the table's own watermarks
//! are for good.
//! Limitation: ids read from the logs are the first copies by accept time, where the table may
//! hold a later one that was read first.
//! Limitation: a node that restarts while another exports a stream it exported before, and then
//! takes it back, holds the ids its list kept: a copy accepted within the window of an id let go
//! of meanwhile, and never read by the other, is exported.
//! Limitation: a log no node was seen to hold is given up at once: one so new that this replica
//! has nothing of it, its exporter dead meanwhile, is one too, and its ids are not read should
//! a peer bring it later: the list says there is nothing of it to hold. So is the start of a
//! log it holds only from later on, taken for one retention took.
//! Limitation: ids read from the logs may hold a copy that was skipped, the first just outside
//! the window: a later one, more than a window after the first, is skipped with it.
//! Limitation: a deleted scope's list is let go of by the node that exports it; one that did
//! before keeps it until its streams' own floors say so.

use super::{Exporter, Ext, Row, State, app_id};
use crate::addon::Addon;
use crate::node::{LocalNode, NodeConfig, blocking};
use crate::proto::{Batch, LogId, decode_log_key, encode_log_key};
use crate::summary::Db;
use anyhow::{Context, Result};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

/// Each id exported within the window: by the table's scope, when its event was accepted (ms),
/// its log's key and its sequence; the dedup key itself (`proto::id_digest`'s seed is a
/// process's own).
pub(crate) const IDS: TableDefinition<(&str, u64, &[u8], u64), &[u8]> =
    TableDefinition::new("export_ids");
/// How far `IDS` holds all a log's ids: by the table's scope and the log's key.
pub(crate) const MARKS: TableDefinition<(&str, &[u8]), u64> = TableDefinition::new("export_marks");

/// How much of a log `fill` reads at a time (a test: a batch).
const READ_BYTES: usize = if cfg!(test) { 1 } else { 4 << 20 };
/// How many ids one commit of the database takes: its other writers wait for it.
const CHUNK: usize = if cfg!(test) { 4 } else { 10_000 };
/// How long a stream waits for the ids of its logs (`Exporter::fill`).
const FILL_WAIT: Duration = Duration::from_secs(600);

/// An id the table holds, of the event `seq` of `log`, accepted at `accept`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Id {
    pub accept: u64,
    pub log: LogId,
    pub seq: u64,
    pub key: Vec<u8>,
}

impl Db {
    /// The ids and the marks of the table `scope`.
    pub(crate) fn export_ids(&self, scope: &str) -> Result<(Vec<Id>, HashMap<LogId, u64>)> {
        let tx = self.redb().begin_read()?;
        let (mut ids, mut marks) = (vec![], HashMap::new());
        for kv in tx.open_table(IDS)?.range((scope, 0, &[][..], 0)..)? {
            let (k, v) = kv?;
            let (s, accept, log, seq) = k.value();
            if s != scope {
                break;
            }
            let (log, key) = (decode_log_key(log)?, v.value().to_vec());
            ids.push(Id {
                accept,
                log,
                seq,
                key,
            });
        }
        for kv in tx.open_table(MARKS)?.range((scope, &[][..])..)? {
            let (k, v) = kv?;
            let (s, log) = k.value();
            if s != scope {
                break;
            }
            marks.insert(decode_log_key(log)?, v.value());
        }
        Ok((ids, marks))
    }

    /// Lets go of the ids of the table `scope` accepted before `before`, adds `ids`, and moves
    /// its marks up to `marks` (none goes back), durable before it returns: the marks in the
    /// last commit, so that none is ahead of its ids.
    pub(crate) fn set_export_ids(
        &self,
        scope: &str,
        ids: &[Id],
        marks: &[(LogId, u64)],
        before: u64,
    ) -> Result<()> {
        let mut chunks = ids.chunks(CHUNK).peekable();
        loop {
            let chunk = chunks.next().unwrap_or(&[]);
            let last = chunks.peek().is_none();
            let tx = self.write()?;
            {
                let mut t = tx.open_table(IDS)?;
                if last {
                    let old = (scope, 0, &[][..], 0)..(scope, before, &[][..], 0);
                    t.retain_in(old, |_, _| false)?;
                }
                for i in chunk {
                    let log = encode_log_key(&i.log);
                    t.insert((scope, i.accept, &log[..], i.seq), &i.key[..])?;
                }
                let mut t = tx.open_table(MARKS)?;
                for (log, to) in marks.iter().filter(|_| last) {
                    let log = encode_log_key(log);
                    let was = t.get((scope, &log[..]))?.map_or(0, |v| v.value());
                    t.insert((scope, &log[..]), was.max(*to))?;
                }
            }
            self.durable(tx)?;
            if last {
                return Ok(());
            }
        }
    }

    /// Every log with a mark, of every table: every log with ids has one.
    pub(crate) fn export_logs(&self) -> Result<std::collections::BTreeSet<LogId>> {
        (self.redb().begin_read()?.open_table(MARKS)?.iter()?)
            .map(|kv| decode_log_key(kv?.0.value().1))
            .collect()
    }

    /// Deletes the ids and the marks of the logs `dead`, in commits of `CHUNK` ids, the marks
    /// last: until then a later call finds what is left.
    pub(crate) fn forget_export_ids(&self, dead: &HashSet<LogId>) -> Result<()> {
        let dead: HashSet<Vec<u8>> = dead.iter().map(encode_log_key).collect();
        let mut keys = vec![];
        for kv in self.redb().begin_read()?.open_table(IDS)?.iter()? {
            let k = kv?.0;
            let (scope, accept, log, seq) = k.value();
            if dead.contains(log) {
                keys.push((scope.to_string(), accept, log.to_vec(), seq));
            }
        }
        for chunk in keys.chunks(CHUNK) {
            let tx = self.write()?;
            {
                let mut t = tx.open_table(IDS)?;
                for (scope, accept, log, seq) in chunk {
                    t.remove((&scope[..], *accept, &log[..], *seq))?;
                }
            }
            self.durable(tx)?;
        }
        let tx = self.write()?;
        (tx.open_table(MARKS)?).retain(|k, _| !dead.contains(k.1))?;
        Ok(self.durable(tx)?)
    }
}

/// The log an `app_id` names; None: it is not of a log of Leader0's.
fn log_of(id: &str) -> Option<LogId> {
    let (stream, rest) = split_id(id)?;
    let (writer, epoch) = rest.rsplit_once(':')?;
    Some(LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch: epoch.parse().ok()?,
    })
}

/// The stream of an `app_id`, and what follows it (the writer and the epoch).
fn split_id(id: &str) -> Option<(&str, &str)> {
    let (len, rest) = id.strip_prefix("leader0:")?.split_once(':')?;
    let (stream, rest) = rest.split_at_checked(len.parse().ok()?)?;
    Some((stream, rest.strip_prefix(':')?))
}

/// What of a stream's logs `Exporter::fill` found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Gap {
    /// Their ids are held.
    None,
    /// Some are not, and may be yet: the stream is not read.
    Waits,
    /// Some are not, and are waited for no more: the stream is read on.
    Lost,
}

/// The model's `wait_fill`: a stream with ids `missing` that a peer `may` still bring waits, not
/// for good: the peer may be gone too.
fn gap(missing: bool, may: bool, waited: Duration) -> Gap {
    match missing {
        false => Gap::None,
        true if may && waited < FILL_WAIT => Gap::Waits,
        true => Gap::Lost,
    }
}

/// Whether what a log lacks between the ids `known` and its `first` batch here may still come.
/// `contiguous` counts from 0: short of that batch, the log's start is retention's, gone for
/// good once every peer was followed, or a hole after a start this node holds, a peer's to bring.
fn short(known: u64, first: u64, contiguous: u64, filled: Option<bool>) -> bool {
    known < first && contiguous < first && (contiguous > 0 || filled == Some(false))
}

/// What an operator is told at the start of the export's streams whose log is kept for less
/// than the dedup window: with the node's disk lost, or a stream's export moved to another
/// node, the first copy of an id may be gone from the log and a later one exported.
pub fn short_logs(cfg: &NodeConfig) -> Option<String> {
    let w = (cfg.export.as_ref()?.dedup_window_ms).or(cfg.dedup_window_ms)?;
    let node = cfg.retention_ms;
    let short: Vec<&str> = (cfg.streams.iter())
        .filter(|(_, c)| c.export && !c.compacted)
        .filter(|(_, c)| c.retention_ms.into_iter().chain(node).any(|r| r < w))
        .map(|(k, _)| k.as_str())
        .collect();
    (!short.is_empty()).then(|| {
        format!(
            "export: streams {short:?} keep their log for less than the dedup window ({w} ms): \
             after this node loses its disk, a stream's export moves to another node, or the \
             first start of this release, a copy of an event may be in the table twice; keep \
             retention_ms at the window or more"
        )
    })
}

/// What `Exporter::fill` read of the logs and has not listed yet: ids, and how far each log's
/// are held with them.
#[derive(Default)]
struct Found {
    ids: Vec<Id>,
    to: Vec<(LogId, u64)>,
}

impl<X: Ext> State<X> {
    /// How far the table holds the log `id` names (`app_id`).
    fn mark(&self, id: &str) -> u64 {
        let delta = self.table.as_ref().and_then(|t| t.txns.get(id));
        let ice = || self.ice.as_ref().and_then(|t| t.watermarks.get(id));
        delta.or_else(ice).copied().unwrap_or(0)
    }

    /// Of each of `streams`, its logs the table holds past the ids held of them, with how far
    /// it holds each.
    fn behind(
        &self,
        streams: &BTreeSet<String>,
        lost: impl Fn(&str) -> bool,
    ) -> BTreeMap<String, Vec<(LogId, u64)>> {
        let delta = self.table.iter().flat_map(|t| t.txns.iter());
        let ice = self.ice.iter().flat_map(|t| t.watermarks.iter());
        let mut out = BTreeMap::<_, Vec<_>>::new();
        for (id, &mark) in delta.chain(ice) {
            let ours = split_id(id).is_some_and(|(s, _)| streams.contains(s));
            if !ours || lost(id) || self.known.get(id).is_some_and(|&k| k >= mark) {
                continue;
            }
            if let Some(log) = log_of(id).filter(|_| mark > 0) {
                out.entry(log.stream.clone()).or_default().push((log, mark));
            }
        }
        out
    }

    /// The newest accept time of each stream's files of the table: another stream's say nothing
    /// of one that waited while they were written.
    fn newest(&self) -> HashMap<String, u64> {
        let delta = self.table.iter().flat_map(|t| t.files.values());
        let ice = self.ice.iter().flat_map(|t| t.files.values());
        let delta = delta.map(|f| (&f.topic, f.max_accept_ms));
        let mut out = HashMap::new();
        for (s, at) in delta.chain(ice.map(|f| (&f.part.topic, f.max_accept_ms))) {
            match out.get_mut(s) {
                None => _ = out.insert(s.clone(), at),
                Some(was) => *was = at.max(*was),
            }
        }
        out
    }
}

impl<X: Ext> Exporter<X> {
    /// The model's `rebuild`, of a table just loaded: the ids the node's list holds below its
    /// watermarks. Those past the list are the logs' (`fill`); none is read from its files.
    pub(super) async fn rebuild<A: Addon>(
        &self,
        node: &LocalNode<A>,
        st: &mut State<X>,
    ) -> Result<()> {
        if self.window(node).is_none() {
            return Ok(());
        }
        let (db, scope) = (node.store.db().share(), st.scope.clone());
        let (ids, listed) = blocking(move || db.export_ids(&scope)).await??;
        for (log, to) in listed {
            let id = app_id(&log);
            st.known.insert(id.clone(), to.min(st.mark(&id)));
        }
        // (as they were held: each is an id kept, whatever came between)
        for i in ids {
            if i.seq < st.mark(&app_id(&i.log)) {
                (st.seen).hold(&i.log.stream, &i.key, i.log.epoch, i.accept);
            }
        }
        Ok(())
    }

    /// The model's `gap_first`, before a pass reads `logs`, and again after each commit on the
    /// way (it may have learnt of another node's): of each of their streams, the ids the table's
    /// watermarks are past (a list lost with its disk, another node's commits, a table of an
    /// earlier release) are read from the node's logs. The logs of a stream whose ids are not all
    /// there yet are taken out of `logs`: they stay noted, for the next pass.
    pub(super) async fn fill<A: Addon>(
        &self,
        node: &LocalNode<A>,
        now_ms: u64,
        logs: &mut BTreeSet<LogId>,
        st: &mut State<X>,
    ) -> Result<()> {
        let Some(w) = self.window(node).filter(|_| !logs.is_empty()) else {
            return Ok(());
        };
        // (a compacted stream's puts are looked up under no id: it waits for none)
        let streams: BTreeSet<String> = (logs.iter().map(|l| l.stream.clone()))
            .filter(|s| !node.compacts(s))
            .collect();
        // (a stream another node exported meanwhile: the ids swept here since may be those of
        // a copy it did not read)
        let back: Vec<String> = {
            let away = self.away.lock();
            streams.intersection(&away).cloned().collect()
        };
        if !back.is_empty() {
            let stays = |id: &str| split_id(id).is_none_or(|(s, _)| !back.iter().any(|b| b == s));
            st.known.retain(|id, _| stays(id));
            // (and it is waited for anew: its logs may have come meanwhile)
            self.lost.lock().retain(|id, _| stays(id));
            let mut waiting = self.waiting.lock();
            back.iter().for_each(|s| _ = waiting.remove(s));
        }
        let now = crate::clock::now();
        let mut behind = {
            let lost = self.lost.lock();
            st.behind(&streams, |id| {
                lost.get(id).is_some_and(|&(at, w)| now - at < w)
            })
        };
        behind.retain(|s, own| {
            let floor = self.floor(node, s);
            own.retain(|(l, _)| l.epoch >= floor);
            !own.is_empty()
        });
        (self.waiting.lock()).retain(|s, _| !streams.contains(s) || behind.contains_key(s));
        if !behind.is_empty() {
            let newest = st.newest();
            let mut found = Found::default();
            for (s, own) in behind {
                tokio::task::yield_now().await;
                let newest = newest.get(&s).copied().unwrap_or(0);
                self.fill_stream(node, (&s, own), (now_ms, newest, w), st, &mut found)
                    .await?;
                if st.waits.contains(&s) {
                    logs.retain(|l| l.stream != s);
                }
                if found.ids.len() >= CHUNK {
                    self.found(node, st, std::mem::take(&mut found)).await?;
                }
            }
            self.found(node, st, found).await?;
        }
        let mut away = self.away.lock();
        back.iter().for_each(|s| _ = away.remove(s));
        Ok(())
    }

    /// `fill`, of one stream: its logs `own` behind the table's watermarks.
    async fn fill_stream<A: Addon>(
        &self,
        node: &LocalNode<A>,
        (s, own): (&str, Vec<(LogId, u64)>),
        (now_ms, newest, w): (u64, u64, u64),
        st: &mut State<X>,
        found: &mut Found,
    ) -> Result<()> {
        let floor = self.floor(node, s);
        // (asked before the logs are looked at: one its peers bring meanwhile is not one that
        // no node holds; a node alone has no peer to bring what it does not hold)
        let filled = self.filled.get().map(|f| f());
        let here: HashMap<LogId, u64> = (node.store.frontiers(Some(s))?.into_iter())
            .map(|f| (f.log, f.contiguous))
            .collect();
        // (waited for no more: every id held here is, whatever is missing below it)
        let now = crate::clock::now();
        let asked = self.waiting.lock().get(s).copied();
        let waited = now - asked.unwrap_or(now);
        let over = gap(true, filled.is_some(), waited) == Gap::Lost;
        let since = newest.saturating_sub(w);
        let start = node.store.cursor_at(s, since)?;
        let (mut ids, mut missing, mut gone) = (vec![], vec![], 0);
        for (log, mark) in own {
            let id = app_id(&log);
            let known = st.known.get(&id).copied().unwrap_or(0);
            let lost = self.lost.lock().get(&id).copied();
            let to = match here.get(&log) {
                None if filled == Some(false) => known,
                // (every peer followed, no node holds it: nothing more of it comes)
                None => {
                    gone += 1;
                    mark
                }
                Some(&contiguous) => {
                    // (the first batch of the window held here)
                    let first = start.get(&log).copied().unwrap_or(mark).min(mark);
                    let short = short(known, first, contiguous, filled);
                    let over = over || lost.is_some();
                    let at = known.max(first);
                    if short && !over {
                        missing.push(id);
                        continue;
                    }
                    let had = ids.len();
                    let (read, failed) =
                        (self.read_ids(node, &log, (at, mark), over, &mut ids)).await;
                    if ids
                        .get(had)
                        .is_some_and(|i| known < at && i.accept >= since)
                    {
                        self.cut(node, &log, at, w);
                    }
                    match read < mark && !failed && filled.is_none() {
                        // (a node alone: no peer brings the rest)
                        true => {
                            gone += 1;
                            mark
                        }
                        false if short && filled.is_some() => known,
                        false => read.max(known),
                    }
                }
            };
            if to > known {
                found.to.push((log, to));
            }
            match (to < mark, lost) {
                (false, _) => _ = self.lost.lock().remove(&id),
                // (looked at again, twice as long after: it may be whole then, or never)
                (true, Some((_, w))) => _ = self.lost.lock().insert(id, (now, w * 2)),
                (true, None) => missing.push(id),
            }
        }
        // (the window goes by accept time, whatever order the logs were read in)
        ids.sort();
        ids.retain(|i: &Id| (st.seen).admit(s, &i.key, (i.log.epoch, floor), i.accept, w));
        if let Some(oldest) = ids.first() {
            // (a copy of it may be unread: the list keeps it until a pass read every log)
            st.swept = st.swept.min(oldest.accept);
            st.landed = st.landed.min(oldest.accept);
        }
        found.ids.extend(ids);
        if gone > 0 && newest.saturating_add(w) > now_ms {
            tracing::warn!(
                "export: stream {s:?} has {gone} logs in the table that no node holds to their \
                 end there: a copy of an event of theirs within the dedup window may be exported \
                 again"
            );
        }
        let mut waiting = self.waiting.lock();
        let n = missing.len();
        match gap(!missing.is_empty(), filled.is_some(), waited) {
            Gap::None => _ = waiting.remove(s),
            Gap::Waits => {
                if asked.is_none() {
                    waiting.insert(s.to_string(), now);
                    tracing::info!(
                        "export: stream {s:?} waits for {n} of its logs, which this node does \
                         not hold to where the table does: its peers may bring them"
                    );
                }
                st.waits.insert(s.to_string());
            }
            Gap::Lost => {
                waiting.remove(s);
                tracing::warn!(
                    "export: stream {s:?} is exported on without all the dedup ids of {n} of its \
                     logs, which this node does not hold whole: a copy of their events may be in \
                     the table twice"
                );
                let at = |id| (id, (now, FILL_WAIT));
                self.lost.lock().extend(missing.into_iter().map(at));
            }
        }
        Ok(())
    }

    /// The model's `ids_whole`: what `fill` found is on the list, and only then held as known.
    async fn found<A: Addon>(
        &self,
        node: &LocalNode<A>,
        st: &mut State<X>,
        Found { ids, to }: Found,
    ) -> Result<()> {
        if ids.is_empty() && to.is_empty() {
            return Ok(());
        }
        let known: Vec<_> = to.iter().map(|(l, m)| (app_id(l), *m)).collect();
        let (db, scope) = (node.store.db().share(), st.scope.clone());
        blocking(move || db.set_export_ids(&scope, &ids, &to, 0)).await??;
        st.known.extend(known);
        Ok(())
    }

    /// Says that `log`, read from `at` on, begins there on this node, if it does.
    fn cut<A: Addon>(&self, node: &LocalNode<A>, log: &LogId, at: u64, w: u64) {
        let held = node.store.log_batches(log, 0, 1).unwrap_or_default();
        let first = held.into_iter().next().and_then(|b| Batch::parse(b).ok());
        if first.is_none_or(|b| b.id.first_seq >= at) {
            tracing::warn!(
                "export: {log:?} begins at {at} here, within the dedup window ({w} ms): a copy \
                 of an event before it may be exported again"
            );
        }
    }

    /// The ids of `log` from `at` to `end` into `out`, from the node's disk alone, and how far
    /// it is read with nothing missing: short of `end` where the log is or has a hole (`over`:
    /// the ids past it are read too), or (true) where a batch does not read, said in the log.
    /// Limitation: what is past a batch that does not read is not read, `over` or not.
    async fn read_ids<A: Addon>(
        &self,
        node: &LocalNode<A>,
        log: &LogId,
        (mut at, end): (u64, u64),
        over: bool,
        out: &mut Vec<Id>,
    ) -> (u64, bool) {
        let mut hole = None;
        while at < end {
            tokio::task::yield_now().await;
            let read = (node.store).log_batches_below(log, at, READ_BYTES, u64::MAX);
            let read = read.map_err(anyhow::Error::msg).and_then(|got| {
                let (mut next, mut ids, mut hole) = (at, vec![], hole);
                for (bytes, lsn) in got {
                    let b = Batch::parse(bytes)?;
                    // (a range that went here, brought out of its order, is no hole)
                    if b.id.first_seq > next && b.id.first_seq > node.store.past_gone(log, next) {
                        hole = hole.or(Some(next));
                        if !over {
                            break;
                        }
                    }
                    let accept = self.accept_of(&b, node.store.time_at(lsn));
                    next = next.max(b.end_seq());
                    for (seq, _, key, _) in b.keyed()? {
                        if (at..end).contains(&seq) && !key.is_empty() {
                            ids.push(Id {
                                accept,
                                log: log.clone(),
                                seq,
                                key,
                            });
                        }
                    }
                }
                Ok((next, ids, hole))
            });
            match read {
                Ok((next, ids, h)) => {
                    out.extend(ids);
                    hole = h;
                    if next == at || h.is_some() && !over {
                        return (hole.unwrap_or(next).min(end), false);
                    }
                    at = next;
                }
                Err(e) => {
                    tracing::warn!("export: the dedup ids of {log:?} from {at}: {e:#}");
                    return (hole.unwrap_or(at).min(end), true);
                }
            }
        }
        (hole.unwrap_or(end).min(end), false)
    }

    /// Lets go of what the lists hold of deleted streams (`node::deleted` asks, and each start:
    /// a delete the node stopped before the pass of).
    pub(super) async fn forget<A: Addon>(&self, node: &LocalNode<A>) -> Result<()> {
        if !self.purge.swap(false, Relaxed) {
            return Ok(());
        }
        let r = self.forget_dead(node).await;
        // (or'ed: a delete meanwhile asked for it too)
        self.purge.fetch_or(r.is_err(), Relaxed);
        r
    }

    async fn forget_dead<A: Addon>(&self, node: &LocalNode<A>) -> Result<()> {
        let db = node.store.db().share();
        let logs = blocking(move || db.export_logs()).await??;
        let dead: HashSet<LogId> = (logs.into_iter())
            .filter(|l| l.epoch < self.floor(node, &l.stream))
            .collect();
        if dead.is_empty() {
            return Ok(());
        }
        let db = node.store.db().share();
        blocking(move || db.forget_export_ids(&dead)).await?
    }

    /// The model's `ids_first`: the ids of the `rows` a commit writes, and how far it takes each
    /// log, durable on this node before anything of the commit is sent.
    pub(super) async fn record<'r, A: Addon>(
        &self,
        node: &LocalNode<A>,
        st: &mut State<X>,
        rows: impl Iterator<Item = &'r Row>,
    ) -> Result<()> {
        let Some(w) = self.window(node).filter(|_| !st.read.is_empty()) else {
            return Ok(());
        };
        let mut ids: Vec<Id> = (rows.filter(|r| !r.key.is_empty()))
            .map(|r| Id {
                accept: r.accept_ms,
                log: LogId {
                    stream: r.stream.clone(),
                    writer: r.writer.clone(),
                    epoch: r.epoch,
                },
                seq: r.seq,
                key: r.key.clone(),
            })
            .collect();
        // (a log whose ids are not all held keeps the mark they reach: a later start reads on)
        // (and one of a stream deleted since it was read, whose rows go, is not listed again)
        let mut marks = vec![];
        for (log, &(_, to)) in &st.read {
            if log.epoch < self.floor(node, &log.stream) {
                continue;
            }
            let id = app_id(log);
            let was = st.known.get(&id).copied().unwrap_or(0);
            let to = if was < st.mark(&id) { was } else { to };
            st.known.insert(id, to);
            marks.push((log.clone(), to));
        }
        let dead: HashSet<&LogId> = (st.read.keys())
            .filter(|l| l.epoch < self.floor(node, &l.stream))
            .collect();
        ids.retain(|i| !dead.contains(&i.log));
        // (an id a window before the last sweep whose rows are all in the table: a row read
        // again after a crash is newer)
        let before = st.landed.checked_sub(w).map_or(0, |t| t + 1);
        let (db, scope) = (node.store.db().share(), st.scope.clone());
        blocking(move || db.set_export_ids(&scope, &ids, &marks, before))
            .await?
            .context("the export's dedup ids")
    }
}

#[cfg(test)]
mod model_ids {
    use super::*;
    use crate::node::{LocalNode, NodeConfig, StreamConfig};
    use crate::proto::{Batch, LogId};
    use crate::test_util::Buf;
    use proptest::prelude::*;
    use std::sync::Arc;
    use std::sync::atomic::Ordering::Relaxed;

    fn log(writer: &str) -> LogId {
        LogId {
            stream: "s".into(),
            writer: writer.into(),
            epoch: 1,
        }
    }

    fn cfg(data: &std::path::Path, table: &std::path::Path, format: &str) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", data.into(), "tok".into());
        c.tail_cache_bytes = 0; // (every read is the disk's)
        let x = serde_json::json!({
            "url": format!("file://{}", table.display()),
            "format": format,
            "max_delay_ms": 0,
            "dedup_window_ms": 60_000,
        });
        c.export = Some(serde_json::from_value(x).unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams.insert("s".into(), class);
        c
    }

    async fn append(node: &Arc<LocalNode>, writer: &str, key: &[u8]) {
        let b = Batch::encode_keyed(&log(writer), 0, &[(1, key, b"{}")]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }

    fn no_data(dir: &std::path::Path) -> usize {
        let mut n = 0;
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                n += no_data(&p);
            } else if p.extension().is_some_and(|x| x == "parquet") {
                std::fs::remove_file(p).unwrap();
                n += 1;
            }
        }
        n
    }

    /// Why: a restarted node holds the ids it exported from its own disk: with the table's data
    /// files gone from the store, the restart exports on and still skips the copy of an id
    /// (rebuilt from the files, each pass failed on the first it could not read).
    async fn no_file_is_read(format: &str) {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let c = cfg(data.path(), table.path(), format);
        let node = LocalNode::open(c.clone()).await.unwrap();
        append(&node, "a", b"k").await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        node.shutdown().await;
        drop(node);
        assert_eq!(no_data(table.path()), 1);
        let node = LocalNode::open(c).await.unwrap();
        append(&node, "b", b"k").await;
        append(&node, "c", b"new").await;
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        assert_eq!(x.stats.late_copies.load(Relaxed), 1);
        assert_eq!(x.stats.rows.load(Relaxed), 1);
    }

    async fn copies(node: &LocalNode, want: u64) {
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        assert_eq!(x.stats.late_copies.load(Relaxed), want);
    }

    /// Why: the list lost with the disk, or never written (a table of a release before it), the
    /// ids are the node's log's, which its peers fill again; and what the log gave is on the
    /// list then (the model's `ids_whole`: the next start no longer reads it there).
    #[tokio::test]
    async fn the_list_lost_the_ids_are_the_logs_and_listed_again() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let c = cfg(data.path(), table.path(), "delta");
        let node = LocalNode::open(c.clone()).await.unwrap();
        append(&node, "a", b"k").await;
        append(&node, "n", b"").await;
        copies(&node, 0).await;
        let was = node.store.db().export_ids("_").unwrap();
        assert_eq!(
            (was.0.len(), was.1.len()),
            (1, 2),
            "a keyless event has no id"
        );
        node.shutdown().await;
        forget(node.store.db());
        drop(node);
        let node = LocalNode::open(c).await.unwrap();
        append(&node, "b", b"k").await;
        let (said, _on) = logs();
        copies(&node, 1).await;
        let said = said.text();
        assert!(!said.contains(GONE) && !said.contains(BEGINS), "{said}");
        let (ids, marks) = node.store.db().export_ids("_").unwrap();
        assert_eq!(ids, was.0);
        assert_eq!(marks.get(&log("a")), Some(&1));
    }

    fn forget(db: &Db) {
        let tx = db.write().unwrap();
        tx.open_table(IDS).unwrap().retain(|_, _| false).unwrap();
        tx.open_table(MARKS).unwrap().retain(|_, _| false).unwrap();
        tx.commit().unwrap();
    }

    /// Why (the model's `wait_fill`): a cluster's node whose disk was wiped exports nothing
    /// until its peers filled its logs, or it would take a copy of what the table holds for new.
    #[tokio::test]
    async fn a_wiped_node_waits_for_its_logs() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        append(&node, "a", b"k").await;
        copies(&node, 0).await;
        node.shutdown().await;
        let wiped = tempfile::tempdir().unwrap();
        let node = LocalNode::open(cfg(wiped.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        let full = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let f = full.clone();
        _ = x.filled.set(Box::new(move || f.load(Relaxed)));
        append(&node, "b", b"k").await;
        copies(&node, 0).await;
        assert_eq!(x.stats.rows.load(Relaxed), 0, "it waits");
        // (its peers have not filled log a: the list says so, not that it is whole)
        assert_eq!(
            node.store.db().export_ids("_").unwrap().1.get(&log("a")),
            None
        );
        // (a peer's repair: the log it holds)
        append(&node, "a", b"k").await;
        full.store(true, Relaxed);
        copies(&node, 1).await;
        assert_eq!(x.stats.rows.load(Relaxed), 0);
    }

    /// Why: a compacted stream has no dedup window, so none of its puts waits for the ids of a
    /// log its node does not hold yet.
    #[tokio::test]
    async fn a_wiped_node_waits_for_no_log_of_a_compacted_stream() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let wiped = tempfile::tempdir().unwrap();
        for (dir, writer) in [(&data, "a"), (&wiped, "b")] {
            let mut c = cfg(dir.path(), table.path(), "delta");
            c.streams.get_mut("s").unwrap().compacted = true;
            let node = LocalNode::open(c).await.unwrap();
            let x = node.exporter.as_ref().unwrap();
            _ = x.filled.set(Box::new(|| false));
            append(&node, writer, b"k").await;
            copies(&node, 0).await;
            assert_eq!(x.stats.rows.load(Relaxed), 1, "{writer}");
            node.shutdown().await;
        }
    }

    /// What this thread's node logs from here on.
    fn logs() -> (Buf, tracing::subscriber::DefaultGuard) {
        let buf = Buf::default();
        let sub = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(buf.clone());
        (buf, tracing::subscriber::set_default(sub.finish()))
    }
    const GONE: &str = "logs in the table that no node holds";
    const BEGINS: &str = "within the dedup window";

    fn state_known(x: &Exporter, id: &LogId) -> impl Future<Output = Option<u64>> {
        let id = app_id(id);
        async move { x.state.lock().await["_"].known.get(&id).copied() }
    }

    /// Why (review of this change): a node with the table loaded reads a stream on from another
    /// node's watermark (a takeover): the ids below it are its logs' to give, before it reads,
    /// and its list is whole then, so a later start holds them too.
    #[tokio::test]
    async fn a_loaded_table_takes_over_a_stream_with_its_ids() {
        let table = tempfile::tempdir().unwrap();
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let a = LocalNode::open(cfg(da.path(), table.path(), "delta"));
        let a = a.await.unwrap();
        let c = cfg(db.path(), table.path(), "delta");
        let b = LocalNode::open(c.clone()).await.unwrap();
        // (b loads the table; then a exports its log, which b holds as a replica would)
        copies(&b, 0).await;
        append(&a, "a", b"k").await;
        copies(&a, 0).await;
        {
            let x = b.exporter.as_ref().unwrap();
            let mut states = x.state.lock().await;
            x.catch_up(states.get_mut("_").unwrap(), true)
                .await
                .unwrap();
        }
        append(&b, "a", b"k").await;
        append(&b, "b", b"k").await;
        copies(&b, 1).await;
        assert_eq!(
            state_known(b.exporter.as_ref().unwrap(), &log("a")).await,
            Some(1)
        );
        b.shutdown().await;
        drop(b);
        let b = LocalNode::open(c).await.unwrap();
        append(&b, "c", b"k").await;
        // (the pass before wrote no row, so no commit: log b's copy is read again)
        copies(&b, 2).await;
    }

    /// Why (review of this change): a log this node does not hold, and no peer will bring, does
    /// not stop its stream, now or at a later start with a peer down: there is nothing more of
    /// it to hold, and the list says so.
    #[tokio::test]
    async fn a_log_no_node_holds_is_given_up_once() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        append(&node, "a", b"k").await;
        copies(&node, 0).await;
        node.shutdown().await;
        let wiped = tempfile::tempdir().unwrap();
        let node = LocalNode::open(cfg(wiped.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        append(&node, "b", b"new").await;
        let (said, _on) = logs();
        copies(&node, 0).await;
        assert!(said.text().contains(&format!("has 1 {GONE}")));
        let x = node.exporter.as_ref().unwrap();
        assert_eq!(x.stats.rows.load(Relaxed), 1);
        let (_, marks) = node.store.db().export_ids("_").unwrap();
        assert_eq!(
            (marks.get(&log("a")), marks.get(&log("b"))),
            (Some(&1), Some(&1))
        );
    }

    /// Why: a log lost whose events are all a window old costs no id: the operator is not told
    /// of copies that cannot come.
    #[tokio::test]
    async fn a_lost_log_older_than_the_window_is_not_said() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        append(&node, "a", b"k").await;
        copies(&node, 0).await;
        let accept = node.store.db().export_ids("_").unwrap().0[0].accept;
        node.shutdown().await;
        for (later, told) in [(59_999, true), (60_000, false), (90_000, false)] {
            let wiped = tempfile::tempdir().unwrap();
            let node = LocalNode::open(cfg(wiped.path(), table.path(), "delta"));
            let node = node.await.unwrap();
            append(&node, "a2", b"").await;
            let (said, _on) = logs();
            // (its rows wait: the table's newest stays log a's)
            node.exporter.as_ref().unwrap().faults.lock().fail_commit = true;
            _ = node.export_pass_at(accept + later).await;
            assert_eq!(said.text().contains(GONE), told, "{later}");
            node.shutdown().await;
        }
    }

    /// A node on an empty disk, over the table that `log` a's events `from` and on are in, its
    /// peers having filled it with what they hold: the log from there.
    async fn replaced(from: u64) -> (Vec<tempfile::TempDir>, Arc<LocalNode>) {
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let node = LocalNode::open(cfg(dirs[0].path(), dirs[2].path(), "delta"));
        let node = node.await.unwrap();
        let held = Batch::encode_keyed(&log("a"), from, &[(1, b"k", b"{}")]).unwrap();
        for seq in 0..from {
            let b = Batch::encode_keyed(&log("a"), seq, &[(1, b"", b"{}")]).unwrap();
            assert!(node.append(1, b).await.is_success());
        }
        assert!(node.append(1, held.clone()).await.is_success());
        copies(&node, 0).await;
        node.shutdown().await;
        let node = LocalNode::open(cfg(dirs[1].path(), dirs[2].path(), "delta"));
        let node = node.await.unwrap();
        assert!(node.append(1, held).await.is_success());
        (dirs, node)
    }

    /// Why (third review): a stream given up after `FILL_WAIT` stays so when a pass fails and
    /// the table is read again: a store that fails now and then does not stop it for good. It
    /// is waited for however long the passes are apart.
    #[tokio::test]
    async fn a_stream_given_up_is_not_waited_for_after_a_failed_pass() {
        let (_dirs, node) = replaced(1).await;
        let x = node.exporter.as_ref().unwrap();
        _ = x.filled.set(Box::new(|| false));
        let rows = || x.stats.rows.load(Relaxed);
        append(&node, "b", b"one").await;
        copies(&node, 0).await;
        assert_eq!(rows(), 0, "it waits");
        // (a pass 11 minutes later is the next)
        let ago = crate::clock::now() - FILL_WAIT - Duration::from_secs(60);
        *x.waiting.lock().get_mut("s").unwrap() = ago;
        x.faults.lock().fail_commit = true;
        assert!(node.export_pass_at(crate::store::now_ms()).await.is_err());
        copies(&node, 0).await;
        append(&node, "c", b"two").await;
        copies(&node, 0).await;
        assert!(x.waiting.lock().is_empty() && !x.lost.lock().is_empty());
        assert_eq!(
            x.state.lock().await["_"].table.as_ref().unwrap().txns.len(),
            3
        );
    }

    /// Why (fourth review): a stream is given up because of what its peers may still hold, not of
    /// what this node does: every id on its disk is held then, past a hole or a start not known
    /// to be gone; and the list does not say the log is whole.
    #[tokio::test]
    async fn a_stream_given_up_has_every_id_held_here() {
        // (given up at the first pass that sees it: an earlier one's reading does not help)
        for (from, hole) in [(5, false), (3, true)] {
            let (_dirs, node) = replaced(from).await;
            let x = node.exporter.as_ref().unwrap();
            _ = x.filled.set(Box::new(move || hole));
            if hole {
                append(&node, "a", b"").await; // (0 of it, and 3: a hole between)
            }
            append(&node, "b", b"k").await;
            let ago = crate::clock::now() - FILL_WAIT;
            x.waiting.lock().insert("s".into(), ago);
            copies(&node, 1).await;
            assert_eq!(x.stats.rows.load(Relaxed), 0);
            let (_, marks) = node.store.db().export_ids("_").unwrap();
            assert!(marks.get(&log("a")).is_none_or(|&m| m <= 1), "{marks:?}");
        }
    }

    async fn append_at(node: &Arc<LocalNode>, writer: &str, seq: u64, key: &[u8]) {
        let b = Batch::encode_keyed(&log(writer), seq, &[(1, key, b"{}")]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }

    /// Exports log a's events of `keys`; then a node on an empty disk, which its peers filled
    /// with those of `held`, in that order.
    async fn refilled(keys: &[&[u8]], held: &[u64]) -> (Vec<tempfile::TempDir>, Arc<LocalNode>) {
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let node = LocalNode::open(cfg(dirs[0].path(), dirs[2].path(), "delta"));
        let node = node.await.unwrap();
        for (seq, key) in keys.iter().enumerate() {
            append_at(&node, "a", seq as u64, key).await;
        }
        copies(&node, 0).await;
        node.shutdown().await;
        let node = LocalNode::open(cfg(dirs[1].path(), dirs[2].path(), "delta"));
        let node = node.await.unwrap();
        for &seq in held {
            append_at(&node, "a", seq, keys[seq as usize]).await;
            // (a millisecond each: of two of the same one, retention takes the lower first)
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        (dirs, node)
    }

    /// Why: a log longer than one read is read to its end, and past a hole only once its stream
    /// is given up: then to its end too.
    #[tokio::test]
    async fn a_log_longer_than_one_read_is_read_to_its_end() {
        let keys: [&[u8]; 5] = [b"k0", b"k1", b"k2", b"k3", b"k4"];
        let (_dirs, node) = refilled(&keys, &[0, 1, 2, 3, 4]).await;
        let x = node.exporter.as_ref().unwrap();
        _ = x.filled.set(Box::new(|| true));
        append(&node, "b", b"k4").await;
        copies(&node, 1).await;
        assert_eq!(state_known(x, &log("a")).await, Some(5));

        let (_dirs, node) = refilled(&keys, &[0, 1, 3, 4]).await;
        let x = node.exporter.as_ref().unwrap();
        _ = x.filled.set(Box::new(|| true));
        append(&node, "b", b"k4").await;
        copies(&node, 0).await;
        assert_eq!(x.stats.rows.load(Relaxed), 0, "it waits");
        let ago = crate::clock::now() - FILL_WAIT;
        x.waiting.lock().insert("s".into(), ago);
        copies(&node, 1).await;
        assert_eq!(x.stats.rows.load(Relaxed), 0);
        assert_eq!(state_known(x, &log("a")).await, Some(2), "to the hole");
    }

    /// Why: a range retention took between batches this node holds (a peer brought them out of
    /// their order) is no hole: no peer is waited for to bring it.
    #[tokio::test]
    async fn a_range_retention_took_is_no_hole() {
        let (_dirs, node) = refilled(&[b"k0", b"k1", b"k2"], &[1, 0, 2]).await;
        let x = node.exporter.as_ref().unwrap();
        _ = x.filled.set(Box::new(|| true));
        let now = crate::store::now_ms();
        let trim = |max: u64| node.store.trim_stream("s", Some(max), None, now);
        assert_eq!((0..5000).rev().map(trim).find(|&n| n > 0), Some(1));
        assert_eq!(node.store.past_gone(&log("a"), 1), 2);
        append(&node, "b", b"k2").await;
        copies(&node, 1).await;
        assert_eq!(state_known(x, &log("a")).await, Some(3));
    }

    /// Why: what a log lacks is waited for only where a peer may hold it.
    #[test]
    fn a_log_is_short_of_what_a_peer_may_bring() {
        let all = [None, Some(false), Some(true)];
        // (known, first, contiguous; when it is short)
        for (known, first, contiguous, want) in [
            // its start is not here: retention's, once every peer was followed
            (0, 5, 0, [false, true, false]),
            // a hole after the start this node holds
            (0, 5, 1, [true; 3]),
            (0, 5, 4, [true; 3]),
            // nothing is missing below the first
            (0, 5, 5, [false; 3]),
            (0, 5, 9, [false; 3]),
            (0, 0, 0, [false; 3]),
            // the ids of what is missing are held
            (5, 5, 0, [false; 3]),
            (5, 5, 1, [false; 3]),
            (6, 5, 1, [false; 3]),
        ] {
            let got = all.map(|f| short(known, first, contiguous, f));
            assert_eq!(got, want, "{known} {first} {contiguous}");
        }
    }

    /// Why: only the logs of the streams asked for, past the ids held of them and not given up,
    /// are filled.
    #[test]
    fn a_log_is_behind_only_past_its_ids() {
        let mut st = State::<crate::export::NoExt>::default();
        let mut t = crate::export::Table::default();
        let other = LogId {
            stream: "r".into(),
            ..log("a")
        };
        for (l, mark, known) in [
            (log("whole"), 5, Some(5)),
            (log("ahead"), 5, Some(4)),
            (log("new"), 5, None),
            (log("empty"), 0, None),
            (log("lost"), 5, None),
            (other, 5, None),
        ] {
            t.txns.insert(app_id(&l), mark);
            known.map(|k| st.known.insert(app_id(&l), k));
        }
        st.table = Some(t);
        let lost = |id: &str| id == app_id(&log("lost"));
        let mut got = st.behind(&["s".to_string()].into(), lost);
        got.values_mut().for_each(|v| v.sort());
        let want = vec![(log("ahead"), 5), (log("new"), 5)];
        assert_eq!(got, [("s".to_string(), want)].into());
    }

    /// Why: a stream's wait is counted from when it began to wait: over passes that do not read
    /// it too, and anew once its logs were whole.
    #[tokio::test]
    async fn a_wait_ends_when_its_logs_are_whole() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        for s in ["s", "r"] {
            x.waiting.lock().insert(s.into(), crate::clock::now());
        }
        append(&node, "a", b"k").await;
        copies(&node, 0).await;
        assert_eq!(x.waiting.lock().keys().collect::<Vec<_>>(), ["r"]);
    }

    /// Why: a stream deleted and written again is listed as any: its new log is at the floor.
    #[tokio::test]
    async fn a_stream_written_again_after_its_delete_is_listed() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        append(&node, "a", b"k").await;
        copies(&node, 0).await;
        node.delete_stream("s").await.unwrap();
        let again = LogId {
            epoch: node.store.floor("s"),
            ..log("a")
        };
        assert!(again.epoch > 1);
        let b = Batch::encode_keyed(&again, 0, &[(1, b"k", b"{}")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        copies(&node, 0).await;
        let (ids, marks) = node.store.db().export_ids("_").unwrap();
        assert_eq!(ids.iter().map(|i| &i.log).collect::<Vec<_>>(), [&again]);
        assert_eq!(marks, [(again.clone(), 1)].into());
        // (the next look for deleted logs, after a delete or a start, leaves it there)
        let x = node.exporter.as_ref().unwrap();
        x.purge.store(true, Relaxed);
        copies(&node, 0).await;
        assert!(!x.purge.load(Relaxed));
        let (ids, marks) = node.store.db().export_ids("_").unwrap();
        assert_eq!(ids.len(), 1);
        assert_eq!(marks, [(again, 1)].into());
    }

    /// Why: a restart takes the ids from the node's list: with its disk whole, a log that
    /// retention took within the window costs no copy.
    #[tokio::test]
    async fn a_restart_holds_the_ids_of_a_log_that_is_gone() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let c = cfg(data.path(), table.path(), "delta");
        let node = LocalNode::open(c.clone()).await.unwrap();
        append(&node, "a", b"k").await;
        copies(&node, 0).await;
        node.shutdown().await;
        drop(node);
        let node = LocalNode::open(c).await.unwrap();
        let now = crate::store::now_ms();
        assert_eq!(node.store.trim_stream("s", Some(0), None, now), 1);
        append(&node, "b", b"k").await;
        copies(&node, 1).await;
    }

    /// Why: the list holds a window, no more: an id a window before a sweep goes with the next
    /// commit, one a millisecond newer stays.
    #[tokio::test]
    async fn an_id_leaves_the_list_a_window_after_it() {
        for (later, held) in [(59_999, true), (60_000, false)] {
            let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
            let node = node.await.unwrap();
            append(&node, "a", b"k").await;
            copies(&node, 0).await;
            let list = || node.store.db().export_ids("_").unwrap().0;
            let at = list()[0].accept + later;
            for w in ["b", "c"] {
                append(&node, w, w.as_bytes()).await;
                node.export_pass_at(at).await.unwrap();
            }
            assert_eq!(list().iter().any(|i| i.key == b"k"), held, "{later}");
        }
    }

    /// Why: a node alone has no peer to bring what it lost: it reads on at once, and says once
    /// that the ids are gone. The ids of many streams are listed in more than one commit.
    #[tokio::test]
    async fn a_node_alone_reads_on_without_what_it_lost() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut c = cfg(data.path(), table.path(), "delta");
        c.streams.insert("r".into(), c.streams["s"].clone());
        let node = LocalNode::open(c.clone()).await.unwrap();
        let keys: Vec<Vec<u8>> = (0..CHUNK as u8).map(|k| vec![k]).collect();
        let many: Vec<_> = keys.iter().map(|k| (1, &k[..], &b"{}"[..])).collect();
        let from = |stream: &str| LogId {
            stream: stream.into(),
            ..log("a")
        };
        let batches = ["r", "s"].map(|s| Batch::encode_keyed(&from(s), 0, &many).unwrap());
        let tail = Batch::encode_keyed(&log("a"), CHUNK as u64, &[(1, b"tail", b"{}")]).unwrap();
        for b in batches.iter().chain([&tail]) {
            assert!(node.append(1, b.clone()).await.is_success());
        }
        copies(&node, 0).await;
        node.shutdown().await;
        let wiped = tempfile::tempdir().unwrap();
        c.data_dir = wiped.path().into();
        let node = LocalNode::open(c).await.unwrap();
        for b in &batches {
            assert!(node.append(1, b.clone()).await.is_success());
        }
        append(&node, "b", &keys[0]).await;
        put(&node, "r", "b", &keys[1]).await;
        let (said, _on) = logs();
        copies(&node, 2).await;
        assert!(said.text().contains(&format!("has 1 {GONE}")));
        let (ids, marks) = node.store.db().export_ids("_").unwrap();
        assert_eq!(ids.len(), 2 * CHUNK);
        assert_eq!(marks.get(&log("a")), Some(&(CHUNK as u64 + 1)), "for good");
    }

    /// Why: a record damaged on the disk below the watermark does not stop a node alone, which
    /// has no peer to repair it from; the log is not said to be whole, and is looked at again.
    #[tokio::test]
    async fn a_batch_that_does_not_read_is_not_said_whole() {
        use std::os::unix::fs::FileExt;
        let (dirs, node) = replaced(0).await;
        let held = Batch::encode_keyed(&log("a"), 0, &[(1, b"k", b"{}")]).unwrap();
        let hit = (std::fs::read_dir(dirs[1].path().join("log")).unwrap())
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "log"))
            .find_map(|p| {
                let b = std::fs::read(&p).unwrap();
                let at = b.windows(held.len()).position(|w| w == &held[..])?;
                Some((p, (at + held.len() - 1) as u64, b[at + held.len() - 1]))
            });
        let (p, at, was) = hit.expect("the batch on the disk");
        let f = std::fs::File::options().write(true).open(p).unwrap();
        f.write_all_at(&[was ^ 0x20], at).unwrap();
        append(&node, "b", b"new").await;
        copies(&node, 0).await;
        let x = node.exporter.as_ref().unwrap();
        assert_eq!(x.stats.rows.load(Relaxed), 1);
        assert!(x.lost.lock().contains_key(&app_id(&log("a"))));
        let (_, marks) = node.store.db().export_ids("_").unwrap();
        assert_eq!(marks.get(&log("a")).copied().unwrap_or(0), 0);
    }

    /// Why (fourth review): a log given up is looked at again: once its peers brought it, the
    /// ids of it are held, and the list says it is whole.
    #[tokio::test]
    async fn a_log_given_up_is_looked_at_again() {
        let (dirs, node) = replaced(1).await;
        node.shutdown().await;
        drop(node);
        let dir = tempfile::tempdir().unwrap();
        let node = LocalNode::open(cfg(dir.path(), dirs[2].path(), "delta"));
        let node = node.await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        _ = x.filled.set(Box::new(|| false));
        append(&node, "b", b"new").await;
        copies(&node, 0).await;
        let ago = crate::clock::now() - FILL_WAIT;
        *x.waiting.lock().get_mut("s").unwrap() = ago;
        copies(&node, 0).await;
        assert_eq!(x.stats.rows.load(Relaxed), 1, "it is given up");
        append(&node, "e", b"early").await;
        copies(&node, 0).await;
        let a = app_id(&log("a"));
        assert_eq!(x.lost.lock()[&a].1, FILL_WAIT, "not looked at before");
        // (looked at again, and not there yet: twice as long till the next)
        let again = |x: &Exporter| {
            for at in x.lost.lock().values_mut() {
                at.0 -= at.1;
            }
        };
        again(x);
        append(&node, "d", b"more").await;
        copies(&node, 0).await;
        assert_eq!(x.lost.lock()[&app_id(&log("a"))].1, FILL_WAIT * 2);
        // (its peer is back)
        append(&node, "a", b"").await;
        let held = Batch::encode_keyed(&log("a"), 1, &[(1, b"k", b"{}")]).unwrap();
        assert!(node.append(1, held).await.is_success());
        again(x);
        append(&node, "c", b"k").await;
        copies(&node, 1).await;
        assert!(x.lost.lock().is_empty());
        let (_, marks) = node.store.db().export_ids("_").unwrap();
        assert_eq!(marks.get(&log("a")), Some(&2));
    }

    /// Why (third review): a long-lived writer's log begins past 0 on every node, retention
    /// having taken its start: a replaced node holds it from there, a gap below for good, and
    /// reads its ids all the same; while its peers may still bring the start, it waits.
    #[tokio::test]
    async fn a_replaced_node_reads_a_log_whose_start_is_gone() {
        let (_dirs, node) = replaced(5).await;
        let x = node.exporter.as_ref().unwrap();
        let full = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let f = full.clone();
        _ = x.filled.set(Box::new(move || f.load(Relaxed)));
        append(&node, "b", b"k").await;
        copies(&node, 0).await;
        assert_eq!(x.stats.rows.load(Relaxed), 0, "it waits");
        full.store(true, Relaxed);
        let (said, _on) = logs();
        copies(&node, 1).await;
        assert!(said.text().contains(BEGINS), "{}", said.text());
        assert_eq!(x.stats.rows.load(Relaxed), 0);
        let (_, marks) = node.store.db().export_ids("_").unwrap();
        assert_eq!(marks.get(&log("a")), Some(&6));
    }

    /// Why (second review): a takeover may be ahead of this replica's repair: a log short of the
    /// table's watermark waits for the rest though every peer was followed once.
    #[tokio::test]
    async fn a_replica_short_of_the_watermark_waits_for_the_rest() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        let next = Batch::encode_keyed(&log("a"), 1, &[(1, b"k", b"{}")]).unwrap();
        append(&node, "a", b"first").await;
        assert!(node.append(1, next.clone()).await.is_success());
        copies(&node, 0).await;
        node.shutdown().await;
        let wiped = tempfile::tempdir().unwrap();
        let node = LocalNode::open(cfg(wiped.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        _ = x.filled.set(Box::new(|| true));
        append(&node, "a", b"first").await;
        append(&node, "b", b"k").await;
        copies(&node, 0).await;
        assert_eq!(x.stats.rows.load(Relaxed), 0, "it waits");
        assert!(node.append(1, next).await.is_success());
        copies(&node, 1).await;
        assert_eq!(x.stats.rows.load(Relaxed), 0);
    }

    /// Why (review of this change): a deleted stream's keys and names leave the node's database
    /// with the next pass, though nothing more is exported.
    #[tokio::test]
    async fn a_deleted_stream_leaves_the_list_of_a_delta_table() {
        a_deleted_stream_leaves_the_list("delta").await;
    }
    #[tokio::test]
    async fn a_deleted_stream_leaves_the_list_of_an_iceberg_table() {
        a_deleted_stream_leaves_the_list("iceberg").await;
    }
    async fn a_deleted_stream_leaves_the_list(format: &str) {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(cfg(data.path(), table.path(), format));
        let node = node.await.unwrap();
        append(&node, "a", b"k").await;
        copies(&node, 0).await;
        assert_eq!(node.store.db().export_ids("_").unwrap().0.len(), 1);
        let x = node.exporter.as_ref().unwrap();
        let route = |_: &str| Some(("_".to_string(), false));
        assert!(x.route.set(Box::new(route)).is_ok());
        node.delete_stream("s").await.unwrap();
        copies(&node, 0).await;
        let (ids, marks) = node.store.db().export_ids("_").unwrap();
        assert!(ids.is_empty() && marks.is_empty(), "{ids:?} {marks:?}");
        // (its files went: a scope deleted with no delete here is looked for at the next pass)
        assert!(x.purge.load(Relaxed));
    }

    /// A copy of `id`'s log on `node`, as a peer's repair brings it.
    async fn put(node: &Arc<LocalNode>, stream: &str, writer: &str, key: &[u8]) {
        let id = LogId {
            stream: stream.into(),
            ..log(writer)
        };
        let b = Batch::encode_keyed(&id, 0, &[(1, key, b"{}")]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }

    /// Why (second review): while a stream waits for one of its logs, the ids of the others are
    /// held, however long it waits: nothing of it is read, so an unread copy may be as old.
    #[tokio::test]
    async fn a_waiting_stream_s_ids_are_not_swept() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        append(&node, "a", b"k").await;
        append(&node, "b", b"other").await;
        copies(&node, 0).await;
        node.shutdown().await;
        let wiped = tempfile::tempdir().unwrap();
        let node = LocalNode::open(cfg(wiped.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        let full = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let f = full.clone();
        _ = x.filled.set(Box::new(move || f.load(Relaxed)));
        append(&node, "a", b"k").await;
        append(&node, "c", b"k").await;
        let later = crate::store::now_ms() + 120_000;
        node.export_pass_at(later).await.unwrap();
        append(&node, "b", b"other").await;
        full.store(true, Relaxed);
        copies(&node, 1).await;
        assert_eq!(x.stats.rows.load(Relaxed), 0);
    }

    /// Why (second review): a commit in the middle of a pass may learn of another node's (the
    /// one that died): the streams read after it are filled again first.
    async fn a_commit_in_a_pass_learns_of_a_gap(format: &str) {
        let table = tempfile::tempdir().unwrap();
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let conf = |d: &tempfile::TempDir| {
            let mut c = cfg(d.path(), table.path(), format);
            c.export.as_mut().unwrap().target_file_bytes = 1;
            c.streams.insert("r".into(), c.streams["s"].clone());
            c
        };
        let a = LocalNode::open(conf(&da)).await.unwrap();
        let b = LocalNode::open(conf(&db)).await.unwrap();
        copies(&b, 0).await;
        append(&a, "a", b"k").await;
        copies(&a, 0).await;
        put(&b, "r", "w", b"backlog").await;
        append(&b, "a", b"k").await;
        append(&b, "b", b"k").await;
        copies(&b, 1).await;
        let x = b.exporter.as_ref().unwrap();
        assert_eq!(x.stats.rows.load(Relaxed), 1);
    }
    #[tokio::test]
    async fn a_commit_in_a_pass_learns_of_a_gap_in_delta() {
        a_commit_in_a_pass_learns_of_a_gap("delta").await;
    }
    #[tokio::test]
    async fn a_commit_in_a_pass_learns_of_a_gap_in_iceberg() {
        a_commit_in_a_pass_learns_of_a_gap("iceberg").await;
    }

    /// Why (second review, N2's other shape): a stream another node exported for a while, and
    /// read nothing of, comes back with an unread copy of an id this node swept meanwhile.
    #[tokio::test]
    async fn a_stream_back_from_another_node_has_its_ids() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        let ours = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let o = ours.clone();
        let route = move |_: &str| o.load(Relaxed).then(|| ("_".to_string(), false));
        assert!(x.route.set(Box::new(route)).is_ok());
        append(&node, "a", b"k").await;
        copies(&node, 0).await;
        ours.store(false, Relaxed);
        append(&node, "b", b"k").await;
        let later = crate::store::now_ms() + 120_000;
        node.export_pass_at(later).await.unwrap();
        ours.store(true, Relaxed);
        copies(&node, 1).await;
        assert_eq!(x.stats.rows.load(Relaxed), 1);
    }

    /// Why (second review): the rows of a stream deleted while they waited go with a commit,
    /// which writes nothing of the stream's names back to the list.
    #[tokio::test]
    async fn a_stream_deleted_with_rows_waiting_leaves_the_list() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut c = cfg(data.path(), table.path(), "delta");
        c.export.as_mut().unwrap().max_delay_ms = 60_000;
        c.streams.insert("r".into(), c.streams["s"].clone());
        let node = LocalNode::open(c).await.unwrap();
        append(&node, "a", b"k").await;
        put(&node, "r", "w", b"k").await;
        copies(&node, 0).await;
        node.delete_stream("s").await.unwrap();
        let later = crate::store::now_ms() + 61_000;
        node.export_pass_at(later).await.unwrap();
        let (ids, marks) = node.store.db().export_ids("_").unwrap();
        assert_eq!((ids.len(), marks.len()), (1, 1), "{ids:?} {marks:?}");
        assert!(ids[0].log.stream == "r" && marks.keys().all(|l| l.stream == "r"));
    }

    /// Why (second review): a gap is read from a window before the newest row of its stream: a
    /// row of another stream, exported while this one waited, says nothing of it.
    #[test]
    fn the_newest_row_is_the_stream_s_own() {
        let file = |topic: &str, at| crate::export::File {
            topic: topic.into(),
            size: 1,
            max_accept_ms: at,
            max_epoch: 1,
            min_epoch: 1,
        };
        let mut st = State::<crate::export::NoExt>::default();
        let mut t = crate::export::Table::default();
        for (i, (s, at)) in [("s", 5), ("s", 7), ("r", 900)].into_iter().enumerate() {
            t.files.insert(i.to_string(), file(s, at));
        }
        st.table = Some(t);
        let got = st.newest();
        assert_eq!(
            (got.get("s"), got.get("r"), got.get("x")),
            (Some(&7), Some(&900), None)
        );
    }

    /// Why: a list longer than one commit takes is whole, and so is what it lets go of.
    #[test]
    fn a_long_list_is_written_in_commits_and_read_back() {
        let db = Db::memory();
        let ids: Vec<Id> = (0..CHUNK as u64 * 2 + 1)
            .map(|seq| Id {
                accept: seq,
                log: log("a"),
                seq,
                key: vec![1],
            })
            .collect();
        db.set_export_ids("_", &ids, &[(log("a"), 7)], 0).unwrap();
        let got = db.export_ids("_").unwrap();
        assert_eq!((got.0, got.1.get(&log("a"))), (ids, Some(&7)));
        assert_eq!(db.export_logs().unwrap(), [log("a")].into());
        db.forget_export_ids(&[log("b")].into()).unwrap();
        assert_eq!(db.export_ids("_").unwrap().1.len(), 1);
        db.forget_export_ids(&[log("a")].into()).unwrap();
        assert_eq!(db.export_ids("_").unwrap(), (vec![], HashMap::new()));
    }

    /// Why: only a log kept for less than the window can lose an id's first copy, and the
    /// operator is told of its stream, whichever limit is the shorter; the node still starts.
    #[tokio::test]
    async fn a_log_shorter_than_the_window_is_said() {
        let dir = std::path::Path::new("/d");
        let mut c = cfg(dir, dir, "delta");
        assert_eq!(short_logs(&c), None);
        c.streams.get_mut("s").unwrap().retention_ms = Some(60_000);
        assert_eq!(short_logs(&c), None);
        c.streams.get_mut("s").unwrap().retention_ms = Some(59_999);
        assert!(short_logs(&c).unwrap().contains("[\"s\"]"));
        c.streams.get_mut("s").unwrap().retention_ms = None;
        c.retention_ms = Some(1);
        assert!(short_logs(&c).is_some());
        c.streams.get_mut("s").unwrap().export = false;
        assert_eq!(short_logs(&c), None);
        c.streams.get_mut("s").unwrap().export = true;
        c.streams.get_mut("s").unwrap().compacted = true;
        assert_eq!(short_logs(&c), None, "no window, no copy");
        c.streams.get_mut("s").unwrap().compacted = false;
        c.export.as_mut().unwrap().dedup_window_ms = None;
        assert_eq!(short_logs(&c), None);
        c.dedup_window_ms = Some(2);
        assert!(short_logs(&c).is_some());
        let dir = tempfile::tempdir().unwrap();
        c.data_dir = dir.path().into();
        LocalNode::open(c).await.unwrap().shutdown().await;
    }

    proptest! {
        /// Why: a stream waits only for ids that may still come, and never past `FILL_WAIT`.
        #[test]
        fn a_stream_waits_only_for_ids_that_may_come(missing: bool, may: bool, s in prop_oneof![Just(600), 0..1200u64]) {
            let want = match (missing, may && s < 600) {
                (false, _) => Gap::None,
                (true, true) => Gap::Waits,
                (true, false) => Gap::Lost,
            };
            prop_assert_eq!(gap(missing, may, Duration::from_secs(s)), want);
        }

        /// Why: a table's watermark is matched to its log by its name alone, whatever `:` is in
        /// it; one another program wrote is no log's.
        #[test]
        fn an_app_id_names_its_log(stream in "[a:é1]{0,6}", writer in "[b:2]{0,6}", epoch: u64, other in "[leadr0:13]{0,16}") {
            let log = LogId { stream, writer, epoch };
            prop_assert_eq!(log_of(&app_id(&log)), Some(log));
            if let Some(l) = log_of(&other) {
                prop_assert_eq!(l.stream.len(), split_id(&other).unwrap().0.len());
            }
        }

        /// Why: the list is what was written to it, by table: each id once, none accepted before
        /// the last bound, and no log's mark ever back.
        #[test]
        fn the_list_is_a_reference_s(steps in proptest::collection::vec(
            (0..2usize, proptest::collection::vec((0..50u64, 0..2u8, 0..5u64), 0..4), 0..9u64, 0..40u64),
            1..12,
        )) {
            let db = Db::memory();
            let mut want = [(); 2].map(|_| (std::collections::BTreeSet::new(), HashMap::new()));
            for (scope, ids, mark, before) in steps {
                let ids: Vec<Id> = (ids.into_iter())
                    .map(|(accept, w, seq)| Id {
                        accept,
                        log: log(&w.to_string()),
                        seq,
                        key: vec![w, seq as u8],
                    })
                    .collect();
                db.set_export_ids(["_", "t"][scope], &ids, &[(log("0"), mark)], before).unwrap();
                let (held, marks) = &mut want[scope];
                held.retain(|i: &Id| i.accept >= before);
                held.extend(ids);
                let m: &mut u64 = marks.entry(log("0")).or_default();
                *m = mark.max(*m);
                for (scope, (held, marks)) in ["_", "t"].iter().zip(&want) {
                    let mut got = db.export_ids(scope).unwrap();
                    got.0.sort();
                    prop_assert_eq!(&got.0, &held.iter().cloned().collect::<Vec<_>>());
                    prop_assert_eq!(&got.1, marks);
                }
            }
        }
    }

    #[tokio::test]
    async fn a_restart_reads_no_file_of_a_delta_table() {
        no_file_is_read("delta").await;
    }

    #[tokio::test]
    async fn a_restart_reads_no_file_of_an_iceberg_table() {
        no_file_is_read("iceberg").await;
    }
}
