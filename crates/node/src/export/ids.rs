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

use super::{Exporter, Ext, Row, State, app_id};
use crate::addon::Addon;
use crate::node::{LocalNode, NodeConfig, blocking};
use crate::proto::{Batch, LogId, decode_log_key, encode_log_key};
use crate::summary::Db;
use anyhow::{Context, Result, ensure};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use std::collections::HashMap;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

/// Each id exported within the window: by the table's scope, when its event was accepted (ms),
/// its log's key and its sequence; the dedup key itself (`proto::id_digest`'s seed is a
/// process's own).
pub(crate) const IDS: TableDefinition<(&str, u64, &[u8], u64), &[u8]> =
    TableDefinition::new("export_ids");
/// How far `IDS` holds all a log's ids: by the table's scope and the log's key.
pub(crate) const MARKS: TableDefinition<(&str, &[u8]), u64> = TableDefinition::new("export_marks");

/// How much of a log a rebuild reads at a time.
const READ_BYTES: usize = 4 << 20;
/// How many ids one commit of the database takes: its other writers wait for it.
const CHUNK: usize = 10_000;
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

    /// Deletes the ids and the marks of every table's logs that are `dead` (their stream
    /// deleted below them): every log with ids has a mark, which goes last.
    pub(crate) fn forget_export_ids(&self, dead: impl Fn(&LogId) -> bool) -> Result<()> {
        let mut gone = std::collections::HashSet::new();
        for kv in self.redb().begin_read()?.open_table(MARKS)?.iter()? {
            let key = kv?.0.value().1.to_vec();
            if dead(&decode_log_key(&key)?) {
                gone.insert(key);
            }
        }
        if gone.is_empty() {
            return Ok(());
        }
        let tx = self.write()?;
        (tx.open_table(IDS)?).retain(|k, _| !gone.contains(k.2))?;
        (tx.open_table(MARKS)?).retain(|k, _| !gone.contains(k.1))?;
        Ok(self.durable(tx)?)
    }
}

/// The epoch in a log's `app_id` (its last part).
fn epoch_of(id: &str) -> Option<u64> {
    id.rsplit(':').next()?.parse().ok()
}

/// What of a stream's logs `Exporter::fill` found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Gap {
    /// Their ids are held.
    None,
    /// Some are not, and may be yet: the stream is not read.
    Waits,
    /// Some are not, and will not be: the stream is read on.
    Lost,
}

/// The model's `wait_fill`: a stream with ids `missing` waits while its peers may still bring
/// them (its node not `filled`) or a read of them `failed`; not for good, since a peer may be
/// gone or a record damaged. A log no node holds is one no peer brings.
fn gap(missing: bool, failed: bool, filled: bool, waited: Duration) -> Gap {
    match missing {
        false => Gap::None,
        true if (failed || !filled) && waited < FILL_WAIT => Gap::Waits,
        true => Gap::Lost,
    }
}

/// What an operator is told at the start of the export's streams whose log is kept for less
/// than the dedup window: with the node's disk lost, or a stream's export moved to another
/// node, the first copy of an id may be gone from the log and a later one exported.
pub fn short_logs(cfg: &NodeConfig) -> Option<String> {
    let w = (cfg.export.as_ref()?.dedup_window_ms).or(cfg.dedup_window_ms)?;
    let node = cfg.retention_ms;
    let short: Vec<&str> = (cfg.streams.iter())
        .filter(|(_, c)| c.export)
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

impl<X: Ext> State<X> {
    /// How far the table holds the log `id` names (`app_id`).
    fn mark(&self, id: &str) -> u64 {
        let delta = self.table.as_ref().and_then(|t| t.txns.get(id));
        let ice = || self.ice.as_ref().and_then(|t| t.watermarks.get(id));
        delta.or_else(ice).copied().unwrap_or(0)
    }

    /// Each log the table holds past the ids held of it, with how far it holds it.
    fn behind(&self) -> Vec<(String, u64)> {
        let delta = self.table.iter().flat_map(|t| t.txns.iter());
        let ice = self.ice.iter().flat_map(|t| t.watermarks.iter());
        let known = |id: &str| self.known.get(id).copied().unwrap_or(0);
        (delta.chain(ice))
            .filter(|&(id, &m)| known(id) < m)
            .map(|(id, &m)| (id.clone(), m))
            .collect()
    }

    /// The newest accept time of the table's files.
    fn newest(&self) -> u64 {
        let delta = self.table.iter().flat_map(|t| t.files.values());
        let ice = self.ice.iter().flat_map(|t| t.files.values());
        let (a, b) = (
            delta.map(|f| f.max_accept_ms).max(),
            ice.map(|f| f.max_accept_ms).max(),
        );
        a.max(b).unwrap_or(0)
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

    /// The model's `gap_first`, before a pass reads `logs`: of each of their streams, the ids
    /// the table's watermarks are past (a list lost with its disk, another node's commits, a
    /// table of an earlier release) are read from the node's logs. The logs of a stream whose
    /// ids are not all there yet are taken out of `logs`: they stay noted, for the next pass.
    pub(super) async fn fill<A: Addon>(
        &self,
        node: &LocalNode<A>,
        logs: &mut std::collections::BTreeSet<LogId>,
        st: &mut State<X>,
    ) -> Result<()> {
        let Some(w) = self.window(node).filter(|_| !logs.is_empty()) else {
            return Ok(());
        };
        let behind = st.behind();
        if behind.is_empty() {
            return Ok(());
        }
        let filled = self.filled.get().is_none_or(|f| f());
        let streams: std::collections::BTreeSet<String> =
            logs.iter().map(|l| l.stream.clone()).collect();
        for s in streams {
            let floor = self.floor(node, &s);
            let own = format!("leader0:{}:{s}:", s.len());
            let own: Vec<_> = (behind.iter())
                .filter(|(id, _)| id.starts_with(&own) && !st.lost.contains(id))
                .filter(|(id, _)| epoch_of(id).is_none_or(|e| e >= floor))
                .collect();
            if own.is_empty() {
                continue;
            }
            let here: HashMap<String, (LogId, u64)> = (node.store.frontiers(Some(&s)).into_iter())
                .map(|f| (app_id(&f.log), (f.log, f.contiguous)))
                .collect();
            let since = st.newest().saturating_sub(w);
            let start = node.store.cursor_at(&s, since);
            let (mut ids, mut to) = (vec![], vec![]);
            let (mut missing, mut failed) = (vec![], false);
            for (id, mark) in own {
                let Some((log, contiguous)) = here.get(id) else {
                    missing.push(id.clone());
                    continue;
                };
                let (from, end) = (
                    st.known.get(id).copied().unwrap_or(0),
                    *mark.min(contiguous),
                );
                let begins = node.store.begins(log).0;
                let first = start.get(log).copied().unwrap_or(end);
                if from < begins && first <= begins && begins > 0 {
                    tracing::warn!(
                        "export: {log:?} begins at {begins} here, within the dedup window ({w} \
                         ms): a copy of an event before it may be exported again"
                    );
                }
                let at = from.max(first).max(begins).min(end);
                let read = self.read_ids(node, log, at, end, &mut ids).await;
                failed |= read < end;
                if read < *mark {
                    missing.push(id.clone());
                }
                to.push((id.clone(), log.clone(), read.max(from)));
            }
            // (the window goes by accept time, whatever order the logs were read in)
            ids.sort();
            ids.retain(|i: &Id| (st.seen).admit(&s, &i.key, (i.log.epoch, floor), i.accept, w));
            let marks: Vec<_> = to.iter().map(|(_, l, m)| (l.clone(), *m)).collect();
            let (db, scope) = (node.store.db().share(), st.scope.clone());
            blocking(move || db.set_export_ids(&scope, &ids, &marks, 0)).await??;
            st.known.extend(to.into_iter().map(|(id, _, m)| (id, m)));
            let now = crate::clock::now();
            let waited = now - *self.waiting.lock().entry(s.clone()).or_insert(now);
            match gap(!missing.is_empty(), failed, filled, waited) {
                Gap::None => _ = self.waiting.lock().remove(&s),
                Gap::Waits => logs.retain(|l| l.stream != s),
                Gap::Lost => {
                    tracing::warn!(
                        "export: stream {s:?} is exported on without the dedup ids of {} of its \
                         logs, which this node does not hold: a copy of their events may be in \
                         the table twice",
                        missing.len()
                    );
                    st.lost.extend(missing);
                }
            }
        }
        Ok(())
    }

    /// The ids of `log` from `at` to `end` into `out`, from the node's disk alone, and how far
    /// they are read: short of `end` where a batch does not read (said in the log).
    async fn read_ids<A: Addon>(
        &self,
        node: &LocalNode<A>,
        log: &LogId,
        mut at: u64,
        end: u64,
        out: &mut Vec<Id>,
    ) -> u64 {
        while at < end {
            tokio::task::yield_now().await;
            let read = (node.store).log_batches_below(log, at, READ_BYTES, u64::MAX);
            let read = read.map_err(anyhow::Error::msg).and_then(|got| {
                let (mut next, mut ids) = (at, vec![]);
                for (bytes, lsn) in got {
                    let b = Batch::parse(bytes)?;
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
                ensure!(next > at, "no batch reads there");
                Ok((next, ids))
            });
            match read {
                Ok((next, ids)) => {
                    out.extend(ids);
                    at = next;
                }
                Err(e) => {
                    tracing::warn!("export: the dedup ids of {log:?} from {at}: {e:#}");
                    return at;
                }
            }
        }
        end
    }

    /// Lets go of what the lists hold of deleted streams (`node::deleted` asks, and each start:
    /// a delete the node stopped before the pass of).
    pub(super) async fn forget<A: Addon>(&self, node: &LocalNode<A>) -> Result<()> {
        if !self.purge.swap(false, Relaxed) {
            return Ok(());
        }
        let (db, store) = (node.store.db().share(), node.store.clone());
        let r = blocking(move || db.forget_export_ids(|l| l.epoch < store.floor(&l.stream))).await;
        let r = r.and_then(|r| r);
        if r.is_err() {
            self.purge.store(true, Relaxed);
        }
        r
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
        let ids: Vec<Id> = (rows.filter(|r| !r.key.is_empty()))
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
        let mut marks = vec![];
        for (log, &(_, to)) in &st.read {
            let id = app_id(log);
            let was = st.known.get(&id).copied().unwrap_or(0);
            let to = if was < st.mark(&id) { was } else { to };
            st.known.insert(id, to);
            marks.push((log.clone(), to));
        }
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
        copies(&node, 1).await;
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
    /// not stop its stream; nor is it said to be whole, or a later start would not look again.
    #[tokio::test]
    async fn a_log_no_node_holds_is_given_up_and_not_said_whole() {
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
        copies(&node, 0).await;
        let x = node.exporter.as_ref().unwrap();
        assert_eq!(x.stats.rows.load(Relaxed), 1);
        let (_, marks) = node.store.db().export_ids("_").unwrap();
        assert_eq!(
            (marks.get(&log("a")), marks.get(&log("b"))),
            (None, Some(&1))
        );
    }

    /// Why (review of this change): a deleted stream's keys and names leave the node's database
    /// with the next pass, though nothing more is exported.
    #[tokio::test]
    async fn a_deleted_stream_leaves_the_list() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = LocalNode::open(cfg(data.path(), table.path(), "delta"));
        let node = node.await.unwrap();
        append(&node, "a", b"k").await;
        copies(&node, 0).await;
        assert_eq!(node.store.db().export_ids("_").unwrap().0.len(), 1);
        node.delete_stream("s").await.unwrap();
        copies(&node, 0).await;
        let (ids, marks) = node.store.db().export_ids("_").unwrap();
        assert!(ids.is_empty() && marks.is_empty(), "{ids:?} {marks:?}");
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
        db.forget_export_ids(|l| l.writer == "b").unwrap();
        assert_eq!(db.export_ids("_").unwrap().1.len(), 1);
        db.forget_export_ids(|l| l.writer == "a").unwrap();
        assert_eq!(db.export_ids("_").unwrap(), (vec![], HashMap::new()));
    }

    /// Why: only a log kept for less than the window can lose an id's first copy, and the
    /// operator is told of its stream, whichever limit is the shorter; the node still starts.
    #[test]
    fn a_log_shorter_than_the_window_is_said() {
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
        c.export.as_mut().unwrap().dedup_window_ms = None;
        assert_eq!(short_logs(&c), None);
        c.dedup_window_ms = Some(2);
        assert!(short_logs(&c).is_some());
    }

    proptest! {
        /// Why: a stream waits only for ids that may still come, and never past `FILL_WAIT`.
        #[test]
        fn a_stream_waits_only_for_ids_that_may_come(
            missing: bool, failed: bool, filled: bool, s in 0..1200u64,
        ) {
            let want = match (missing, s < 600 && (failed || !filled)) {
                (false, _) => Gap::None,
                (true, true) => Gap::Waits,
                (true, false) => Gap::Lost,
            };
            prop_assert_eq!(gap(missing, failed, filled, Duration::from_secs(s)), want);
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
