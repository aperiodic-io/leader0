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

use super::ExportConfig;
use super::Host;
use super::{Exporter, Ext, Row, State, app_id};
use crate::config::StreamConfig;
use crate::proto::{Batch, LogId, decode_log_key, encode_log_key};
use crate::summary::Db;
use anyhow::{Context, Result};
use redb::{ReadableDatabase, ReadableTable};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

test_pub! { pub(crate) use crate::summary::{IDS, MARKS}; }

/// How much of a log `fill` reads at a time (a test: a batch).
const READ_BYTES: usize = if cfg!(any(test, feature = "test-sizes")) {
    1
} else {
    4 << 20
};
test_pub! {
/// How many ids one commit of the database takes: its other writers wait for it.
const CHUNK: usize = if cfg!(any(test, feature = "test-sizes")) { 4 } else { 10_000 };
}
/// `f` on a blocking thread (`spawn_blocking`), as leader0-node's `node::blocking`: a slow disk
/// holds that, not a worker that answers requests. In the simulation's build (`sim`) on the
/// calling thread, in no virtual time, so that a seed replays.
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    #[cfg(feature = "sim")]
    return Ok(f());
    #[cfg(not(feature = "sim"))]
    Ok(tokio::task::spawn_blocking(f).await?)
}

test_pub! {
/// How long a stream waits for the ids of its logs (`Exporter::fill`).
const FILL_WAIT: Duration = Duration::from_secs(600);
}

test_pub! {
/// An id the table holds, of the event `seq` of `log`, accepted at `accept`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Id {
    pub accept: u64,
    pub log: LogId,
    pub seq: u64,
    pub key: Vec<u8>,
}
}

test_pub! {
/// What the export keeps of its ids in the node's database (`IDS`, `MARKS`).
pub(crate) trait Ids {
    fn export_ids(&self, scope: &str) -> Result<(Vec<Id>, HashMap<LogId, u64>)>;
    fn set_export_ids(
        &self,
        scope: &str,
        ids: &[Id],
        marks: &[(LogId, u64)],
        before: u64,
    ) -> Result<()>;
    fn export_logs(&self) -> Result<std::collections::BTreeSet<LogId>>;
    fn forget_export_ids(&self, dead: &HashSet<LogId>) -> Result<()>;
}
}

impl Ids for Db {
    /// The ids and the marks of the table `scope`.
    fn export_ids(&self, scope: &str) -> Result<(Vec<Id>, HashMap<LogId, u64>)> {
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
    fn set_export_ids(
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
    fn export_logs(&self) -> Result<std::collections::BTreeSet<LogId>> {
        (self.redb().begin_read()?.open_table(MARKS)?.iter()?)
            .map(|kv| decode_log_key(kv?.0.value().1))
            .collect()
    }

    /// Deletes the ids and the marks of the logs `dead`, in commits of `CHUNK` ids, the marks
    /// last: until then a later call finds what is left.
    fn forget_export_ids(&self, dead: &HashSet<LogId>) -> Result<()> {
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

test_pub! {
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
}

test_pub! {
/// The stream of an `app_id`, and what follows it (the writer and the epoch).
fn split_id(id: &str) -> Option<(&str, &str)> {
    let (len, rest) = id.strip_prefix("leader0:")?.split_once(':')?;
    let (stream, rest) = rest.split_at_checked(len.parse().ok()?)?;
    Some((stream, rest.strip_prefix(':')?))
}
}

test_pub! {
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
}

test_pub! {
/// The model's `wait_fill`: a stream with ids `missing` that a peer `may` still bring waits, not
/// for good: the peer may be gone too.
fn gap(missing: bool, may: bool, waited: Duration) -> Gap {
    match missing {
        false => Gap::None,
        true if may && waited < FILL_WAIT => Gap::Waits,
        true => Gap::Lost,
    }
}
}

test_pub! {
/// Whether what a log lacks between the ids `known` and its `first` batch here may still come.
/// `contiguous` counts from 0: short of that batch, the log's start is retention's, gone for
/// good once every peer was followed, or a hole after a start this node holds, a peer's to bring.
fn short(known: u64, first: u64, contiguous: u64, filled: Option<bool>) -> bool {
    known < first && contiguous < first && (contiguous > 0 || filled == Some(false))
}
}

/// What an operator is told at the start of the export's streams whose log is kept for less
/// than the dedup window: with the node's disk lost, or a stream's export moved to another
/// node, the first copy of an id may be gone from the log and a later one exported.
/// (`export`, `dedup_window_ms`, `retention_ms` and `streams`: the node's config's.)
pub fn short_logs(
    export: Option<&ExportConfig>,
    dedup_window_ms: Option<u64>,
    retention_ms: Option<u64>,
    streams: &HashMap<String, StreamConfig>,
) -> Option<String> {
    let w = (export?.dedup_window_ms).or(dedup_window_ms)?;
    let node = retention_ms;
    let short: Vec<&str> = (streams.iter())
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

    test_pub! {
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
    }

    test_pub! {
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
}

impl<X: Ext> Exporter<X> {
    /// The model's `rebuild`, of a table just loaded: the ids the node's list holds below its
    /// watermarks. Those past the list are the logs' (`fill`); none is read from its files.
    pub(super) async fn rebuild<H: Host>(&self, node: &H, st: &mut State<X>) -> Result<()> {
        if self.window(node).is_none() {
            return Ok(());
        }
        let (db, scope) = (node.db(), st.scope.clone());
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
    pub(super) async fn fill<H: Host>(
        &self,
        node: &H,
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
    async fn fill_stream<H: Host>(
        &self,
        node: &H,
        (s, own): (&str, Vec<(LogId, u64)>),
        (now_ms, newest, w): (u64, u64, u64),
        st: &mut State<X>,
        found: &mut Found,
    ) -> Result<()> {
        let floor = self.floor(node, s);
        // (asked before the logs are looked at: one its peers bring meanwhile is not one that
        // no node holds; a node alone has no peer to bring what it does not hold)
        let filled = self.filled.get().map(|f| f());
        let here: HashMap<LogId, u64> = (node.logs_of(s)?.into_iter())
            .map(|f| (f.log, f.contiguous))
            .collect();
        // (waited for no more: every id held here is, whatever is missing below it)
        let now = crate::clock::now();
        let asked = self.waiting.lock().get(s).copied();
        let waited = now - asked.unwrap_or(now);
        let over = gap(true, filled.is_some(), waited) == Gap::Lost;
        let since = newest.saturating_sub(w);
        let start = node.cursor_at(s, since)?;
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
    async fn found<H: Host>(
        &self,
        node: &H,
        st: &mut State<X>,
        Found { ids, to }: Found,
    ) -> Result<()> {
        if ids.is_empty() && to.is_empty() {
            return Ok(());
        }
        let known: Vec<_> = to.iter().map(|(l, m)| (app_id(l), *m)).collect();
        let (db, scope) = (node.db(), st.scope.clone());
        blocking(move || db.set_export_ids(&scope, &ids, &to, 0)).await??;
        st.known.extend(known);
        Ok(())
    }

    /// Says that `log`, read from `at` on, begins there on this node, if it does.
    fn cut<H: Host>(&self, node: &H, log: &LogId, at: u64, w: u64) {
        let held = node.batches(log, 0, 1).unwrap_or_default();
        let first = held.into_iter().next().and_then(|b| Batch::parse(b.0).ok());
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
    async fn read_ids<H: Host>(
        &self,
        node: &H,
        log: &LogId,
        (mut at, end): (u64, u64),
        over: bool,
        out: &mut Vec<Id>,
    ) -> (u64, bool) {
        let mut hole = None;
        while at < end {
            tokio::task::yield_now().await;
            let read = node.batches(log, at, READ_BYTES).and_then(|got| {
                let (mut next, mut ids, mut hole) = (at, vec![], hole);
                for (bytes, took) in got {
                    let b = Batch::parse(bytes)?;
                    // (a range that went here, brought out of its order, is no hole)
                    if b.id.first_seq > next && b.id.first_seq > node.past_gone(log, next) {
                        hole = hole.or(Some(next));
                        if !over {
                            break;
                        }
                    }
                    let accept = self.accept_of(&b, took);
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
    pub(super) async fn forget<H: Host>(&self, node: &H) -> Result<()> {
        if !self.purge.swap(false, Relaxed) {
            return Ok(());
        }
        let r = self.forget_dead(node).await;
        // (or'ed: a delete meanwhile asked for it too)
        self.purge.fetch_or(r.is_err(), Relaxed);
        r
    }

    async fn forget_dead<H: Host>(&self, node: &H) -> Result<()> {
        let db = node.db();
        let logs = blocking(move || db.export_logs()).await??;
        let dead: HashSet<LogId> = (logs.into_iter())
            .filter(|l| l.epoch < self.floor(node, &l.stream))
            .collect();
        if dead.is_empty() {
            return Ok(());
        }
        let db = node.db();
        blocking(move || db.forget_export_ids(&dead)).await?
    }

    /// The model's `ids_first`: the ids of the `rows` a commit writes, and how far it takes each
    /// log, durable on this node before anything of the commit is sent.
    pub(super) async fn record<'r, H: Host>(
        &self,
        node: &H,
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
        let (db, scope) = (node.db(), st.scope.clone());
        blocking(move || db.set_export_ids(&scope, &ids, &marks, before))
            .await?
            .context("the export's dedup ids")
    }
}
