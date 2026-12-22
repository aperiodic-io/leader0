//! The ids the export's dedup window holds, on the node's own disk (`streams.redb`), so that a
//! restarted exporter reads none of the table's files for them (the Export model,
//! crates/models/src/export.rs):
//!
//!   ids_first     `Exporter::record`: a commit's ids and how far each log is read are durable
//!                 here before anything of the commit is sent
//!   ids_below     `Exporter::rebuild`: only ids below the table's watermark are held
//!   ids_whole     `Exporter::rebuild`: what the log gave is written here before it is held
//!   log_window    `short_logs`: the operator is told of a log kept for less than the window
//!   wait_fill     `Exporter::rebuild`: a cluster's node waits for its peers to fill its logs
//!
//! Two tables beside the node's others, both only a memory of what the export's table and the
//! node's log say. A release before them ignores them and one after it finds each log's mark
//! behind the watermark, and reads its log: `summary::VERSION` stays.
//!
//! Limitation: a commit that never landed leaves its ids here, and the read after it may keep
//! another of an id's copies: a later copy at the window's very edge may then be skipped.
//! Limitation: a window made longer misses the ids let go under the shorter one, for that long.
//! Limitation: a mark a log is kept for good, as the table's own watermarks are.

use super::{Exporter, Ext, Row, State, app_id};
use crate::addon::Addon;
use crate::node::{LocalNode, NodeConfig, blocking};
use crate::proto::{Batch, LogId, decode_log_key, encode_log_key};
use crate::summary::Db;
use anyhow::{Context, Result, ensure};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use std::collections::HashMap;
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
/// How long after its start a cluster's node waits for its peers to fill its logs.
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

    /// Adds `ids` to the table `scope`'s, moves its marks up to `marks` (none goes back), and
    /// lets go of the ids accepted before `before`: one commit, durable before it returns.
    pub(crate) fn set_export_ids(
        &self,
        scope: &str,
        ids: &[Id],
        marks: &[(LogId, u64)],
        before: u64,
    ) -> Result<()> {
        let tx = self.write()?;
        {
            let mut t = tx.open_table(IDS)?;
            t.retain_in(
                (scope, 0, &[][..], 0)..(scope, before, &[][..], 0),
                |_, _| false,
            )?;
            for i in ids {
                let log = encode_log_key(&i.log);
                t.insert((scope, i.accept, &log[..], i.seq), &i.key[..])?;
            }
            let mut t = tx.open_table(MARKS)?;
            for (log, to) in marks {
                let log = encode_log_key(log);
                let was = t.get((scope, &log[..]))?.map_or(0, |v| v.value());
                t.insert((scope, &log[..]), was.max(*to))?;
            }
        }
        self.fault("export_ids:before_commit")
            .map_err(anyhow::Error::msg)?;
        Ok(self.durable(tx)?)
    }
}

/// The model's `wait_fill`: whether a node `up` this long waits for its peers, its logs not
/// `filled` and one `behind` the table; not for good, since a peer may be gone, and one log
/// that no node holds any more must not stop the rest.
fn waits(filled: bool, up: Duration, behind: bool) -> bool {
    !filled && behind && up < FILL_WAIT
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
             after this node loses its disk, or a stream's export moves to another node, a copy \
             of an event may be in the table twice; keep retention_ms at the window or more"
        )
    })
}

impl<X: Ext> Exporter<X> {
    /// The model's `rebuild`: the ids the table holds, from this node's disk and never from the
    /// table's files: those listed below its watermarks (`marks`, by `app_id`), and from the
    /// node's logs what a watermark is past the list, back to a window before `newest`, the
    /// newest accept time of the table's files.
    pub(super) async fn rebuild<A: Addon>(
        &self,
        node: &LocalNode<A>,
        marks: &HashMap<String, u64>,
        newest: u64,
        st: &mut State<X>,
    ) -> Result<()> {
        let Some(w) = self.window(node) else {
            return Ok(());
        };
        let (db, scope) = (node.store.db().share(), st.scope.clone());
        let (ids, listed) = blocking(move || db.export_ids(&scope)).await??;
        let listed: HashMap<String, u64> =
            (listed.into_iter()).map(|(l, m)| (app_id(&l), m)).collect();
        let list = |id: &str| listed.get(id).copied().unwrap_or(0);
        let logs: HashMap<String, (LogId, u64)> = (node.store.frontiers(None).into_iter())
            .map(|f| (app_id(&f.log), (f.log, f.contiguous)))
            .collect();
        let behind = |(id, &mark): (&String, &u64)| {
            list(id) < mark && logs.get(id).is_none_or(|l| l.1 < mark)
        };
        let filled = self.filled.get().is_none_or(|f| f());
        ensure!(
            !waits(
                filled,
                crate::clock::now() - self.opened,
                marks.iter().any(behind)
            ),
            "export: its dedup window waits for this node's peers to fill its logs"
        );
        // (as they were held: each is an id kept, whatever came between)
        for i in ids {
            if marks.get(&app_id(&i.log)).is_some_and(|&m| i.seq < m) {
                st.seen.hold(&i.log.stream, &i.key, i.log.epoch, i.accept);
            }
        }
        let (mut gap, mut to) = (vec![], vec![]);
        let mut starts: HashMap<String, leader0_wire::cursor::Cursor> = HashMap::new();
        for (id, &mark) in marks {
            let from = list(id);
            let Some((log, contiguous)) = logs.get(id).filter(|_| from < mark) else {
                continue;
            };
            let end = mark.min(*contiguous);
            let start = (starts.entry(log.stream.clone()))
                .or_insert_with(|| node.store.cursor_at(&log.stream, newest.saturating_sub(w)));
            let at = start.get(log).copied().unwrap_or(end).max(from);
            self.read_ids(node, log, at, end, &mut gap).await;
            to.push((log.clone(), end));
        }
        // (the window goes by accept time, whatever order the logs were read in)
        gap.sort();
        gap.retain(|i: &Id| {
            let epoch = (i.log.epoch, self.floor(node, &i.log.stream));
            (st.seen).admit(&i.log.stream, &i.key, epoch, i.accept, w)
        });
        if to.is_empty() {
            return Ok(());
        }
        let (db, scope) = (node.store.db().share(), st.scope.clone());
        blocking(move || db.set_export_ids(&scope, &gap, &to, 0)).await?
    }

    /// The ids of `log` from `at` to `end` into `out`, from the node's disk alone. One that does
    /// not read ends them (said in the log): the export goes on, that log's copies not known.
    async fn read_ids<A: Addon>(
        &self,
        node: &LocalNode<A>,
        log: &LogId,
        mut at: u64,
        end: u64,
        out: &mut Vec<Id>,
    ) {
        while at < end {
            tokio::task::yield_now().await;
            let read = (node.store).log_batches_below(log, at, READ_BYTES, u64::MAX);
            let read = read.map_err(anyhow::Error::msg).and_then(|got| {
                let mut next = at;
                for (bytes, lsn) in got {
                    let b = Batch::parse(bytes)?;
                    let accept = self.accept_of(&b, node.store.time_at(lsn));
                    next = next.max(b.end_seq());
                    for (seq, _, key, _) in b.keyed()? {
                        if (at..end).contains(&seq) && !key.is_empty() {
                            out.push(Id {
                                accept,
                                log: log.clone(),
                                seq,
                                key,
                            });
                        }
                    }
                }
                Ok(next)
            });
            match read {
                Ok(next) if next > at => at = next,
                Ok(_) => return,
                Err(e) => {
                    tracing::warn!("export: the dedup ids of {log:?} from {at}: {e:#}");
                    return;
                }
            }
        }
    }

    /// The model's `ids_first`: the ids of the `rows` a commit writes, and how far it takes each
    /// log, durable on this node before anything of the commit is sent.
    pub(super) async fn record<'r, A: Addon>(
        &self,
        node: &LocalNode<A>,
        st: &State<X>,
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
        let marks: Vec<_> = (st.read.iter()).map(|(l, r)| (l.clone(), r.1)).collect();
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
        let e = node.export_pass_at(crate::store::now_ms()).await;
        assert!(format!("{:#}", e.unwrap_err()).contains("waits for this node's peers"));
        // (a peer's repair: the log it holds)
        append(&node, "a", b"k").await;
        full.store(true, Relaxed);
        copies(&node, 1).await;
        assert_eq!(x.stats.rows.load(Relaxed), 0);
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
        /// Why: only a node still being filled waits, and not past `FILL_WAIT`.
        #[test]
        fn only_a_node_being_filled_waits(filled: bool, behind: bool, s in 0..1200u64) {
            let w = waits(filled, Duration::from_secs(s), behind);
            prop_assert_eq!(w, !filled && behind && s < 600);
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
