//! The table export of a cell: leader0-export's exporter (`leader0_export::export`), on a thread of its
//! own, reading this node's copy of the log through `export::Host`. What the loop knows (the table,
//! the floors) is asked of it between turns; the files are read off it, as any read's are.
//!
//! One node exports, the leader, while its lease lasts (`Core::fresh`): it has all that was
//! acknowledged, and a leader that was cut off stops. That is to have the work done once, not for
//! safety: two at once are what the ExportShared model takes (`PutMode::Create`, and a commit on
//! another's is read and rebased on). A node that comes to lead reads the table again and each log
//! from its watermark there (the model's takeover); the dedup ids past its own list it reads from
//! its copy of the log, which is the whole log, as a node alone's (`ids`, `gap_first`).

use crate::node::{Node, say};
use crate::read::{self, Place, View};
use anyhow::{Context, Result};
use bytes::Bytes;
use leader0_export::config::NodeConfig;
use leader0_export::config::StreamConfig;
use leader0_export::export::{Host, Next};
use leader0_export_agents::Traces;

/// The cell's exporter: the envelope, and the agents' kind `otel_traces` (`leader0_export_agents::Traces`).
pub type Exporter = leader0_export::export::Exporter<Traces>;
use leader0_export::pass::Unread;
use leader0_export::summary::Db;
use leader0_storage::Lsn;
use leader0_wire::proto::{Batch, Frontier, LogId};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc::sync_channel;
use std::time::Duration;

/// What the loop is asked to do between two turns.
pub type Ask = Box<dyn FnOnce(&Node) + Send>;
/// Hands an ask to the loop. False: it has stopped.
pub type Post = Box<dyn Fn(Ask) -> bool + Send + Sync>;

const CACHE: usize = 8 << 20;

/// The export, as the node's loop holds it.
pub struct Export {
    pub x: Arc<Exporter>,
    /// The export's ids could not be written: the node stops (`Ack means durable`).
    pub fatal: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
}

impl Drop for Export {
    fn drop(&mut self) {
        // (not joined: it may be waiting for the loop that drops this)
        self.stop.store(true, Relaxed);
    }
}

/// Refused before anything is written: a stream to export, and nothing to export it to.
pub fn check(cfg: &NodeConfig) -> Result<()> {
    let k = cfg.streams.iter().find(|(_, c)| c.export);
    if let Some((k, _)) = k.filter(|_| cfg.export.is_none()) {
        anyhow::bail!("stream {k:?} export: that takes the node's export");
    }
    leader0_export_agents::check(cfg)
}

/// What an operator is told of the export's streams whose log is kept for less than the dedup
/// window (`export::ids::short_logs`, of `cfg`'s parts).
pub fn short_logs(cfg: &NodeConfig) -> Option<String> {
    leader0_export::export::ids::short_logs(
        cfg.export.as_ref(),
        cfg.dedup_window_ms,
        cfg.retention_ms,
        &cfg.streams,
    )
}

/// The exporter of `cfg`, not yet running; None: the config has none.
pub fn open(cfg: &NodeConfig) -> Result<Option<(Arc<Exporter>, Db)>> {
    let Some(of) = &cfg.export else {
        return Ok(None);
    };
    let x = Exporter::open_as(of).context("export")?;
    if let Some(w) = short_logs(cfg) {
        say(format_args!("{w}"));
    }
    let db = Db::open(&cfg.data_dir.join("export.redb"), CACHE).map_err(anyhow::Error::msg)?;
    Ok(Some((Arc::new(x), db)))
}

impl Export {
    /// `tables`: a table a scope (`edition::Local::tables`).
    pub fn start(
        (x, db): (Arc<Exporter>, Db),
        cfg: Arc<NodeConfig>,
        send: Post,
        tables: bool,
    ) -> Result<Export> {
        let fatal = Arc::new(AtomicBool::new(false));
        db.fence_with(fatal.clone());
        let stop = Arc::new(AtomicBool::new(false));
        let mut cell = Cell::new(cfg, db, send);
        if tables {
            let routes = Arc::new(Mutex::new(HashMap::new()));
            let of = routes.clone();
            let route = move |s: &str| of.lock().get(s).cloned();
            _ = x.route.set(Box::new(route));
            let of = routes.clone();
            let scopes = move || {
                let all: std::collections::BTreeSet<String> =
                    of.lock().values().map(|r| r.0.clone()).collect();
                all.into_iter().collect()
            };
            _ = x.scopes.set(Box::new(scopes));
            cell.routes = Some(routes);
        }
        let (its, stopped) = (x.clone(), stop.clone());
        let every = Duration::from_millis(x.cfg().interval_ms.max(1));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        std::thread::Builder::new()
            .name("export".into())
            .spawn(move || {
                let mut led = None;
                while !stopped.load(Relaxed) {
                    // (a pass that panicked starts afresh: it may have left what it led half done)
                    if !crate::panics::guarded("an export's pass", || {
                        rt.block_on(step(&its, &cell, &mut led))
                    }) {
                        led = None;
                    }
                    std::thread::sleep(every);
                }
            })?;
        Ok(Export { x, fatal, stop })
    }
}

/// A pass, where this node is the one to make it. `led`: the term it made its last in.
async fn step(x: &Exporter, cell: &Cell, led: &mut Option<u64>) {
    // (no answer: the node stops)
    let tables = cell.routes.is_some();
    let asked = cell.ask(move |n| {
        let routes = tables.then(|| routes(n));
        (n.exports_in(), n.core.table.gone, routes)
    });
    let Ok((term, deletes, routes)) = asked else {
        return;
    };
    // (a deleted scope's dedup ids go at the pass that empties its table, by its removes)
    if let (Some(of), Some(routes)) = (&cell.routes, routes) {
        *of.lock() = routes;
    }
    if term != *led {
        // (what was read under another lead is another's by now)
        x.restart().await;
        cell.forget();
        *led = term;
    }
    if term.is_none() {
        return;
    }
    if cell.deleted(deletes) {
        x.deleted();
    }
    if let Err(e) = x.pass(cell, leader0_wire::cursor::now_ms()).await {
        say(format_args!(
            "export: {e:#}; the next pass reads from the table"
        ));
    }
}

/// Each stream's scope, and whether it was deleted (`routes`).
type Routes = HashMap<String, (String, bool)>;

/// Where each stream of an export class is exported to (`Exporter::route`), on the node that exports:
/// its scope's table, and whether the scope was deleted, its table then emptied; `_`, of none.
// ponytail: each stream at each pass, a map of them all; kept as streams are made if that is slow
fn routes(n: &Node) -> Routes {
    if n.exports_in().is_none() {
        return Routes::new();
    }
    let e = &n.core.table.edition;
    let gone: std::collections::HashSet<String> = e.deleted().into_iter().collect();
    let exports = |s: &&crate::table::Stream| n.cfg.stream(&s.name).is_some_and(|c| c.1.export);
    let route = |s: &str| {
        let t = e.tenant(s);
        let deleted = t.is_some_and(|t| gone.contains(t));
        (s.to_string(), (t.unwrap_or("_").to_string(), deleted))
    };
    n.core
        .table
        .streams
        .iter()
        .filter(exports)
        .map(|s| route(&s.name))
        .collect()
}

/// `export::Host` of a cell's node.
pub(crate) struct Cell {
    cfg: Arc<NodeConfig>,
    db: Db,
    send: Post,
    /// How far each log went when it was last told of (`appended`).
    seen: Mutex<HashMap<LogId, u64>>,
    deletes: Mutex<u64>,
    /// Where each stream goes (`routes`), where the export keeps a table a scope.
    routes: Option<Arc<Mutex<Routes>>>,
    /// How many times the export looked at every log the node holds (`held`), for a test.
    #[cfg(test)]
    pub(crate) looks: std::sync::atomic::AtomicU64,
}

/// A cell's host, which asks its node by `send`.
#[cfg(test)]
pub(crate) fn host(cfg: Arc<NodeConfig>, db: Db, send: Post) -> Cell {
    Cell::new(cfg, db, send)
}

/// The logs of the streams that `of` takes, as far as readers see them.
fn frontiers(n: &Node, of: impl Fn(&str) -> bool) -> Vec<Frontier> {
    let t = &n.core.table;
    let streams = t.streams.iter();
    // (a tenant that moved away is exported where it is read)
    let streams = streams.filter(|s| of(&s.name) && t.marks.reads(&s.name));
    streams
        .flat_map(|s| {
            s.logs.iter().map(|l| Frontier {
                log: LogId {
                    stream: s.name.to_string(),
                    writer: l.writer.to_string(),
                    epoch: l.epoch,
                },
                contiguous: l.next,
                high: l.high(),
            })
        })
        .collect()
}

impl Cell {
    fn new(cfg: Arc<NodeConfig>, db: Db, send: Post) -> Cell {
        Cell {
            cfg,
            db,
            send,
            seen: Default::default(),
            deletes: Default::default(),
            routes: None,
            #[cfg(test)]
            looks: Default::default(),
        }
    }

    fn ask<T: Send + 'static>(&self, f: impl FnOnce(&Node) -> T + Send + 'static) -> Result<T> {
        let (tx, rx) = sync_channel(1);
        let sent = (self.send)(Box::new(move |n| _ = tx.send(f(n))));
        anyhow::ensure!(sent, "the node stops");
        rx.recv().context("the node stops")
    }

    fn forget(&self) {
        self.seen.lock().clear();
    }

    /// Whether something was deleted since the last ask.
    pub(crate) fn deleted(&self, now: u64) -> bool {
        std::mem::replace(&mut *self.deletes.lock(), now) != now
    }

    fn exported(&self, stream: &str) -> bool {
        // (the node's own streams are none's)
        !stream.starts_with("__") && self.cfg.stream(stream).is_some_and(|c| c.1.export)
    }

    /// The batches of `log` from `at`, as many as `max` bytes and at least one, with when each was
    /// accepted; or, where retention left nothing before a later sequence, that one.
    fn read(&self, log: &LogId, at: u64, max: usize) -> Result<Next> {
        let id = log.clone();
        let view = move |n: &Node| {
            let t = &n.core.table;
            let s = t.get(&id.stream);
            let floor = s.map_or(0, |s| s.floor);
            let v = s.and_then(|s| s.log_of(&id.writer, id.epoch)).map(|l| {
                let range = (at.min(l.next), l.next);
                let v = View::of(t, &id.stream, |of| match of.lid == l.lid {
                    true => range,
                    false => (0, 0),
                });
                (v, at.max(l.start), l.next)
            });
            (floor, v, n.core.segs.clone(), n.core.wal.store.clone())
        };
        let (floor, v, segs, store) = self.ask(view)?;
        let Some((Some(v), from, next)) = v else {
            return Ok(Next {
                floor,
                got: Ok(vec![]),
            });
        };
        let stream = log.stream.as_str();
        let (recs, _) = v.records(&segs)?;
        // (retention takes a log from its start on: a hole before the first kept is its)
        let first = recs.first().map_or(next, |r| r.first);
        if first > from {
            return Ok(Next {
                floor,
                got: Err(first),
            });
        }
        let at = Place {
            stream,
            segs: &segs,
            store: &store,
        };
        // (an entry that does not read is this log's error alone: the pass reads the others, and
        // this one again once a client's read or a scrub has a peer's put in its place)
        let got = read::batches(at, &recs, max)?;
        let got = got
            .into_iter()
            .map(|(b, ms)| Ok((Some(ms), Batch::parse(b)?)))
            .collect::<Result<_>>()?;
        Ok(Next {
            floor,
            got: Ok(got),
        })
    }
}

impl Host for Cell {
    fn id(&self) -> u32 {
        self.cfg.id
    }

    fn class(&self, stream: &str) -> Option<StreamConfig> {
        self.cfg.stream(stream).map(|c| c.1.clone())
    }

    fn window_ms(&self) -> Option<u64> {
        self.cfg.dedup_window_ms
    }

    // (0 of a node that stops: nothing is taken for deleted that may not be)
    fn deleted_below(&self, stream: &str) -> u64 {
        let stream = stream.to_string();
        // Limitation: a turn of the loop for each file of the table, at each pass; floors kept
        // beside the table if tables get to very many files
        let floor = self.ask(move |n| n.core.table.get(&stream).map_or(0, |s| s.floor));
        floor.unwrap_or(0)
    }

    fn db(&self) -> Db {
        self.db.share()
    }

    fn appended(&self) -> Vec<LogId> {
        let cfg = self.cfg.clone();
        let exported = move |s: &str| cfg.stream(s).is_some_and(|c| c.1.export);
        // Limitation: every exported log is looked at, at each pass
        let Ok(all) = self.ask(move |n| frontiers(n, exported)) else {
            return vec![];
        };
        let mut seen = self.seen.lock();
        all.into_iter()
            .filter(|f| seen.insert(f.log.clone(), f.contiguous) != Some(f.contiguous))
            .map(|f| f.log)
            .collect()
    }

    fn held(&self, _: &mut Unread) -> (Vec<Frontier>, Option<anyhow::Error>) {
        #[cfg(test)]
        self.looks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match self.ask(|n| frontiers(n, |_| true)) {
            Ok(mut all) => {
                all.retain(|f| self.exported(&f.log.stream));
                (all, None)
            }
            Err(e) => (vec![], Some(e)),
        }
    }

    fn logs_of(&self, stream: &str) -> Result<Vec<Frontier>> {
        let stream = stream.to_string();
        self.ask(move |n| frontiers(n, |s| s == stream))
    }

    // (what a cell applied is committed: on a majority's disks)
    async fn synced(&self) -> Result<Lsn> {
        Ok(Lsn::MAX)
    }

    async fn next(&self, log: &LogId, at: u64, _: Lsn, max: usize) -> Result<Next> {
        self.read(log, at, max)
    }

    fn batches(&self, log: &LogId, at: u64, max: usize) -> Result<Vec<(Bytes, Option<u64>)>> {
        let mut next = self.read(log, at, max)?;
        if let Err(first) = next.got {
            next = self.read(log, first, max)?;
        }
        Ok((next.got.unwrap_or_default().into_iter())
            .map(|(ms, b)| (b.bytes, ms))
            .collect())
    }

    // (a log shows nothing past a gap: it has no hole but what retention took from its start)
    fn past_gone(&self, _: &LogId, _: u64) -> u64 {
        u64::MAX
    }

    fn cursor_at(&self, stream: &str, time_ms: u64) -> Result<HashMap<LogId, u64>> {
        let name = stream.to_string();
        let (v, segs) = self.ask(move |n| {
            let v = View::of(&n.core.table, &name, |l| (l.start, l.next));
            (v, n.core.segs.clone())
        })?;
        let Some(v) = v else {
            return Ok(Default::default());
        };
        let (recs, logs) = v.records(&segs)?;
        let at = read::at_time(&recs, &logs, time_ms).into_iter();
        Ok(at
            .map(|(writer, epoch, seq)| {
                let stream = stream.to_string();
                (
                    LogId {
                        stream,
                        writer,
                        epoch,
                    },
                    seq,
                )
            })
            .collect())
    }
}
