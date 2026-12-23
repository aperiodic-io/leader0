//! The export's compactor as a process of its own (`leader0-export-compactor`), so that merging
//! files takes none of a broker's CPU or memory (the ExportCompactor model). It reads and
//! writes the table alone and asks no node anything: a stream's delete is the floor the nodes
//! say in the table's log (`Exporter::unsaid`). Run it with the nodes' `export.compact_files` at
//! 0; a node that compacts too is another writer, as a second compactor is, and each merge
//! lands once (`live_check`).
//!
//! Limitations of the prototype: a Delta table of events (no Iceberg, no kind a build adds); one
//! table a process; `remote_retention_ms` is not known here, so an event past it goes with the
//! newest it is merged with, of the day it was accepted on (`picks`); and a floor stands in the
//! table though the one node that knew it lost its disk: a writer that then takes an older epoch
//! has its events dropped.

use super::*;

const DAY_MS: u64 = 86_400_000;

/// A table's compactor.
pub struct Compactor {
    x: Exporter,
    st: State,
}

impl Compactor {
    /// Of the table a node's `export` section `cfg` names.
    pub fn open(cfg: &ExportConfig) -> Result<Compactor> {
        ensure!(
            cfg.format == ExportFormat::Delta && cfg.kind == ExportKind::default(),
            "a compactor takes a Delta table of events"
        );
        ensure!(
            cfg.compact_files >= 2,
            "export.compact_files: 2 or more for a compactor"
        );
        let x = Exporter::open(cfg)?;
        let st = State {
            prefix: x.prefix.clone(),
            ..Default::default()
        };
        Ok(Compactor { x, st })
    }

    /// How often it is to pass.
    pub fn interval(&self) -> Duration {
        self.x.interval
    }

    /// Merges committed since it started.
    pub fn merged(&self) -> u64 {
        self.x.stats.compactions.load(Relaxed)
    }

    /// One pass: the versions committed since the last are read, the files of both sides of a
    /// floor are written again, each partition's small files merged, and the files removed a
    /// grace ago deleted. One that fails may be tried again: what it did not learn of is read at
    /// the next.
    pub async fn pass(&mut self, now: u64) -> Result<()> {
        let prefix = self.st.prefix.clone();
        // (one it fails to follow, made again say, is read whole at the next pass)
        if let Some(mut table) = self.st.table.take() {
            self.x.missed(&prefix, &mut table, false).await?;
            self.st.table = Some(table);
        } else {
            let table = self.x.read_log_table(&prefix).await?;
            if table.next == 0 {
                // (a cluster's nodes write a table a scope, each under the url: it is named whole)
                tracing::warn!(
                    "no table at {prefix}: no node made it yet, or it is under this url"
                );
                return Ok(());
            }
            self.x.cfg.fits(&table)?;
            self.st.table = Some(table);
        }
        let table = self.st.table.as_ref().context("no table")?;
        let mut work = self.mixed(table);
        // (one repaired here is live no more, and a merge that took it too is dropped)
        work.extend(self.picks(table));
        let mut failed = Ok(());
        for (dir, picked) in work {
            let topic = picked[0].1.topic.clone();
            let what = format!("merging {} and {} more", picked[0].0, picked.len() - 1);
            let by = By {
                id: "compactor".into(),
                keep: None,
                floor: &|t| floor_said(t, &topic),
            };
            let r = self.x.merge_by(&by, &mut self.st, &dir, picked, now).await;
            // (the first said once the rest is done: a file that does not read stops no other's)
            failed = failed.and(r.context(what));
        }
        self.x.purge(&prefix, self.st.table.as_mut(), now).await?;
        failed
    }

    /// What it merges: a partition's small files accepted on one day. A file expires by its
    /// newest event, which a compactor cannot drop events by (it knows no class).
    fn picks(&self, table: &Table) -> Vec<(String, Vec<(String, File)>)> {
        self.x.picks_by(table, |f| f.max_accept_ms / DAY_MS)
    }

    /// The files that may hold rows of both sides of their stream's floor, by their tags (the
    /// model's `mixed`): no node removes one, its newest epoch being live. One wholly under the
    /// floor is the nodes' to remove.
    fn mixed(&self, table: &Table) -> Vec<(String, Vec<(String, File)>)> {
        (table.files.iter())
            .filter(|(_, f)| {
                let floor = floor_said(table, &f.topic);
                f.min_epoch < floor && floor <= f.max_epoch
            })
            .map(|(path, f)| {
                let dir = path.rsplit_once('/').map_or("", |d| d.0);
                (dir.to_string(), vec![(path.clone(), f.clone())])
            })
            .collect()
    }
}

#[cfg(test)]
mod model_compactor {
    use super::*;
    use crate::node::{NodeConfig, StreamConfig};
    use crate::proto::{Batch, LogId};
    use proptest::prelude::*;

    fn table_cfg(table: &std::path::Path, compact_files: usize) -> ExportConfig {
        let x = serde_json::json!({
            "url": format!("file://{}", table.display()),
            "max_delay_ms": 0,
            "interval_ms": 60_000,
            "compact_files": compact_files,
            "compact_grace_ms": 0,
            "checkpoint_interval": 3,
        });
        serde_json::from_value(x).unwrap()
    }

    async fn node(data: &std::path::Path, table: &std::path::Path) -> Arc<LocalNode> {
        let mut c = NodeConfig::single(0, "a", data.into(), "tok".into());
        c.export = Some(table_cfg(table, 0));
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams.insert("r".into(), class.clone());
        c.streams.insert("s".into(), class);
        LocalNode::open(c).await.unwrap()
    }

    fn now() -> u64 {
        crate::store::now_ms()
    }

    /// Appends event `seq` of the stream's log of `epoch`, and exports it in a file of its own.
    async fn export(node: &Arc<LocalNode>, epoch: u64, seq: u64) {
        export_of(node, "s", epoch, seq).await;
    }

    async fn export_of(node: &Arc<LocalNode>, stream: &str, epoch: u64, seq: u64) {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch,
        };
        let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(now()).await.unwrap();
    }

    /// The events a reader of the table finds: (epoch, seq), sorted, a copy twice.
    async fn rows(table: &std::path::Path) -> Vec<(u64, u64)> {
        let got = scan(&format!("file://{}", table.display())).await.unwrap();
        let mut got: Vec<_> = got.iter().map(|r| (r.1.epoch, r.1.seq)).collect();
        got.sort_unstable();
        got
    }

    async fn live(table: &std::path::Path) -> BTreeMap<String, File> {
        let x = Exporter::open(&table_cfg(table, 0)).unwrap();
        (x.read_log_table(&x.prefix).await.unwrap().files)
            .into_iter()
            .collect()
    }

    async fn files(table: &std::path::Path) -> Vec<File> {
        live(table).await.into_values().collect()
    }

    async fn files_at(table: &std::path::Path) -> Vec<String> {
        live(table).await.into_keys().collect()
    }

    /// Why: the compactor merges the files a node exports and leaves each event once, the node
    /// exporting on with nothing told: its next commit reads what the compactor's took.
    #[tokio::test]
    async fn merges_beside_a_node_that_exports_on() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut c = Compactor::open(&table_cfg(table.path(), 3)).unwrap();
        assert_eq!(c.interval(), Duration::from_secs(60));
        c.pass(now()).await.unwrap(); // (no table yet: nothing made of one)
        assert!(std::fs::read_dir(table.path()).unwrap().next().is_none());
        let node = node(data.path(), table.path()).await;
        for seq in 0..2 {
            export(&node, 1, seq).await;
        }
        c.pass(now()).await.unwrap();
        assert_eq!((c.merged(), files(table.path()).await.len()), (0, 2));
        export(&node, 1, 2).await;
        c.pass(now()).await.unwrap();
        assert_eq!((c.merged(), files(table.path()).await.len()), (1, 1));
        export(&node, 1, 3).await;
        assert_eq!(rows(table.path()).await, [(1, 0), (1, 1), (1, 2), (1, 3)]);
        assert_eq!(files(table.path()).await.len(), 2);
        assert_eq!(
            node.exporter.as_ref().unwrap().stats.failures.load(Relaxed),
            0
        );
    }

    /// Why (the ExportCompactor model's `publish`, `min_tag`, `repair`): events written after a
    /// delete may be exported before the node learns of it; merged with the deleted ones, no node
    /// removes their file. The table then says the floor, and the file is written again.
    #[tokio::test]
    async fn a_merge_across_a_delete_learnt_late_is_repaired() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = node(data.path(), table.path()).await;
        let mut c = Compactor::open(&table_cfg(table.path(), 2)).unwrap();
        export(&node, 1, 0).await;
        export(&node, 5, 0).await;
        c.pass(now()).await.unwrap();
        let got = files(table.path()).await;
        assert_eq!(got.len(), 1);
        assert_eq!((got[0].min_epoch, got[0].max_epoch), (1, 5));
        node.deleted("s", 5, now());
        node.export_pass_at(now()).await.unwrap();
        assert_eq!(
            rows(table.path()).await,
            [(1, 0), (5, 0)],
            "no file of the node's to remove"
        );
        c.pass(now()).await.unwrap();
        assert_eq!(rows(table.path()).await, [(5, 0)]);
        let v = c.st.table.as_ref().unwrap().next;
        node.export_pass_at(now()).await.unwrap();
        c.pass(now()).await.unwrap();
        assert_eq!(
            c.st.table.as_ref().unwrap().next,
            v,
            "said once, repaired once"
        );
    }

    /// Why: a delete is of its own stream. Another's events of older epochs stay, merged too.
    #[tokio::test]
    async fn a_delete_takes_no_other_stream_s_events() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = node(data.path(), table.path()).await;
        let mut c = Compactor::open(&table_cfg(table.path(), 2)).unwrap();
        export(&node, 5, 0).await;
        for seq in 0..2 {
            export_of(&node, "r", 1, seq).await;
        }
        node.deleted("s", 5, now());
        node.export_pass_at(now()).await.unwrap();
        c.pass(now()).await.unwrap();
        assert_eq!(c.merged(), 1);
        assert_eq!(rows(table.path()).await, [(1, 0), (1, 1), (5, 0)]);
    }

    /// Why: a node that learns of a delete after another said its floor has the file it exported
    /// late to remove, and that alone: no row, and no floor, goes with it.
    #[tokio::test]
    async fn a_file_deleted_after_its_floor_was_said_is_removed() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let late = tempfile::tempdir().unwrap();
        let (a, b) = (
            node(data.path(), table.path()).await,
            node(late.path(), table.path()).await,
        );
        export(&a, 5, 0).await;
        a.deleted("s", 5, now());
        a.export_pass_at(now()).await.unwrap();
        export(&b, 1, 0).await;
        assert_eq!(rows(table.path()).await, [(1, 0), (5, 0)]);
        b.deleted("s", 5, now());
        b.export_pass_at(now()).await.unwrap();
        assert_eq!(rows(table.path()).await, [(5, 0)]);
    }

    /// Why (`floor_check`, `live_check`): a merge whose files were read before the table said a
    /// delete is dropped, whether or not its files are live still.
    #[tokio::test]
    async fn a_merge_a_delete_overtook_is_dropped() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = node(data.path(), table.path()).await;
        let mut c = Compactor::open(&table_cfg(table.path(), 2)).unwrap();
        // (two files of both sides, which the node leaves; then one more to merge with them)
        for (epoch, seq) in [(1, 0), (5, 0)] {
            export(&node, epoch, seq).await;
        }
        c.pass(now()).await.unwrap();
        export(&node, 5, 1).await;
        let prefix = c.st.prefix.clone();
        let t = c.st.table.as_mut().unwrap();
        c.x.missed(&prefix, t, true).await.unwrap();
        let (dir, picked) = c.x.picks(t).remove(0);
        node.deleted("s", 5, now());
        node.export_pass_at(now()).await.unwrap();
        let by = By {
            id: "compactor".into(),
            keep: None,
            floor: &|t| floor_said(t, "s"),
        };
        let merged = c.merged();
        c.x.merge_by(&by, &mut c.st, &dir, picked, now())
            .await
            .unwrap();
        assert_eq!(c.merged(), merged);
        c.pass(now()).await.unwrap();
        c.pass(now()).await.unwrap();
        assert_eq!(rows(table.path()).await, [(5, 0), (5, 1)]);
    }

    /// Why: Delta's log cleanup deletes the commits a checkpoint covers. A compactor that slept
    /// through it finds no next version, which is not that there is none: it would stand still,
    /// or put a merge there that nobody reads and delete files live to everyone else.
    #[tokio::test]
    async fn a_log_cleaned_up_past_it_is_read_again() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = node(data.path(), table.path()).await;
        let mut c = Compactor::open(&table_cfg(table.path(), 3)).unwrap();
        for seq in 0..2 {
            export(&node, 1, seq).await;
        }
        c.pass(now()).await.unwrap(); // (two files of the three)
        let slept = c.st.table.as_ref().unwrap().next;
        let mut seq = 2;
        let log = table.path().join("_delta_log");
        let checkpoint = |v: u64| log.join(format!("{v:020}.checkpoint.parquet"));
        let v = loop {
            export(&node, 1, seq).await;
            seq += 1;
            let next = node.exporter.as_ref().unwrap();
            let next = next.read_log_table(&c.st.prefix).await.unwrap().next;
            if next > slept + 1 && checkpoint(next - 1).exists() {
                break next - 1;
            }
        };
        for v in 0..=v {
            let _ = std::fs::remove_file(log.join(format!("{v:020}.json")));
        }
        c.pass(now()).await.unwrap();
        c.pass(now()).await.unwrap(); // (what it removed is deleted)
        let want: Vec<_> = (0..seq).map(|s| (1, s)).collect();
        assert_eq!(rows(table.path()).await, want);
        assert_eq!((c.merged(), files(table.path()).await.len()), (1, 1));
    }

    /// Why: a table made again where the last was (its directory emptied) is not the one read:
    /// the pass that finds so fails, and the next reads the new one.
    #[tokio::test]
    async fn a_table_made_again_is_read_at_the_next_pass() {
        let table = tempfile::tempdir().unwrap();
        let mut c = Compactor::open(&table_cfg(table.path(), 2)).unwrap();
        for n in [5, 2] {
            let data = tempfile::tempdir().unwrap();
            let node = node(data.path(), table.path()).await;
            for seq in 0..n {
                export(&node, 1, seq).await;
            }
            if n == 2 {
                let e = c.pass(now()).await.unwrap_err();
                assert!(format!("{e:#}").contains("made again"), "{e:#}");
            }
            c.pass(now()).await.unwrap();
            let want: Vec<_> = (0..n).map(|s| (1, s)).collect();
            assert_eq!(rows(table.path()).await, want);
            assert_eq!(files(table.path()).await.len(), 1);
            node.shutdown().await;
            for e in std::fs::read_dir(table.path()).unwrap().flatten() {
                std::fs::remove_dir_all(e.path()).unwrap();
            }
        }
    }

    /// Why: a table's log grows till its cleanup. A pass reads the commits since the last alone,
    /// not the log from its start.
    #[tokio::test]
    async fn a_pass_reads_no_commit_twice() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = node(data.path(), table.path()).await;
        let mut c = Compactor::open(&table_cfg(table.path(), 3)).unwrap();
        export(&node, 1, 0).await;
        c.pass(now()).await.unwrap();
        export(&node, 1, 1).await;
        let first = table.path().join("_delta_log/00000000000000000000.json");
        std::fs::write(first, "no JSON\n").unwrap();
        c.pass(now()).await.unwrap();
        assert_eq!(c.st.table.as_ref().unwrap().files.len(), 2);
    }

    /// Why (`compact_grace_ms`): a pass over a backlog may take longer than the grace. A reader
    /// of the version before a merge finds its files for the grace from that merge on, not from
    /// the pass's start.
    #[tokio::test]
    async fn a_long_pass_s_merges_leave_their_files_the_whole_grace() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = node(data.path(), table.path()).await;
        for seq in 0..2 {
            export(&node, 1, seq).await;
        }
        let mut cfg = table_cfg(table.path(), 2);
        cfg.compact_grace_ms = 60_000;
        let open = || Compactor::open(&cfg).unwrap();
        let mut c = open();
        let before = files_at(table.path()).await;
        c.pass(now() - 90_000).await.unwrap(); // (one that began 90 s ago)
        assert_eq!(c.merged(), 1);
        open().pass(now()).await.unwrap();
        assert!(before.iter().all(|p| table.path().join(p).exists()));
        open().pass(now() + 61_000).await.unwrap();
        assert!(before.iter().all(|p| !table.path().join(p).exists()));
    }

    /// Why: a file expires by its newest event (`remote_retention_ms`), and a partition is of
    /// event time, which may stand still: merged with each day's new events, the first would
    /// never leave. Files are merged with those accepted on their own day.
    #[tokio::test]
    async fn events_accepted_on_other_days_are_not_merged() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = node(data.path(), table.path()).await;
        let mut c = Compactor::open(&table_cfg(table.path(), 2)).unwrap();
        c.pass(now()).await.unwrap();
        for seq in 0..2 {
            export(&node, 1, seq).await;
        }
        let mut t = c.x.read_log_table(&c.st.prefix).await.unwrap();
        for (f, at) in t.files.values_mut().zip([DAY_MS - 1, DAY_MS]) {
            f.max_accept_ms = at;
        }
        assert!(c.picks(&t).is_empty());
        t.files.values_mut().for_each(|f| f.max_accept_ms = DAY_MS);
        assert_eq!(c.picks(&t)[0].1.len(), 2);
    }

    /// Why: a file that does not read stops the work on it alone, and the pass says so.
    #[tokio::test]
    async fn a_file_that_does_not_read_leaves_the_rest_merged() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = node(data.path(), table.path()).await;
        let mut c = Compactor::open(&table_cfg(table.path(), 2)).unwrap();
        for epoch in [1, 5] {
            export(&node, epoch, 0).await;
        }
        c.pass(now()).await.unwrap();
        for seq in 1..3 {
            export(&node, 5, seq).await;
        }
        node.deleted("s", 5, now());
        node.export_pass_at(now()).await.unwrap();
        let x = Exporter::open(&table_cfg(table.path(), 0)).unwrap();
        let t = x.read_log_table(&x.prefix).await.unwrap();
        let mixed = t.files.iter().find(|(_, f)| f.min_epoch == 1).unwrap().0;
        std::fs::write(table.path().join(mixed), b"no Parquet").unwrap();
        let e = c.pass(now()).await.unwrap_err();
        assert!(format!("{e:#}").contains(mixed), "{e:#}");
        assert_eq!(c.merged(), 2, "the two others merged");
        let t = x.read_log_table(&x.prefix).await.unwrap();
        assert!(t.files.contains_key(mixed) && t.files.len() == 2);
    }

    /// Why (`live_check`): two compactors (one started twice, or a node that compacts too) that
    /// took the same files merge them once.
    #[tokio::test]
    async fn two_that_take_the_same_files_merge_them_once() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = node(data.path(), table.path()).await;
        for seq in 0..2 {
            export(&node, 1, seq).await;
        }
        let mut c = Compactor::open(&table_cfg(table.path(), 3)).unwrap();
        c.pass(now()).await.unwrap(); // (the table read, too few files to merge)
        let t = c.st.table.as_ref().unwrap();
        let picked: Vec<_> = t.files.clone().into_iter().collect();
        let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
        let mut other = table_cfg(table.path(), 2);
        other.compact_grace_ms = 60_000; // (the files are there still to read)
        let mut other = Compactor::open(&other).unwrap();
        other.pass(now()).await.unwrap();
        assert_eq!(other.merged(), 1);
        let by = By {
            id: "compactor".into(),
            keep: None,
            floor: &|t| floor_said(t, "s"),
        };
        c.x.merge_by(&by, &mut c.st, &dir, picked, now())
            .await
            .unwrap();
        assert_eq!(c.merged(), 0);
        assert_eq!(rows(table.path()).await, [(1, 0), (1, 1)]);
    }

    /// Why: what a compactor cannot serve is refused at its start, and by name.
    #[test]
    fn a_table_it_cannot_compact_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let refused = |f: fn(&mut ExportConfig)| {
            let mut c = table_cfg(dir.path(), 2);
            f(&mut c);
            Compactor::open(&c).err().map(|e| e.to_string())
        };
        assert_eq!(refused(|_| {}), None);
        assert!(
            refused(|c| c.compact_files = 1)
                .unwrap()
                .contains("compact_files")
        );
        let iceberg = refused(|c| c.format = ExportFormat::Iceberg);
        assert!(iceberg.unwrap().contains("Delta"));
        let named = refused(|c| c.kind = ExportKind::Named("spans".into()));
        assert!(named.unwrap().contains("Delta"));
    }

    /// The model's steps, on the real code.
    #[derive(Clone, Copy, Debug)]
    enum Op {
        /// An event of the epoch written now, or of the next (a delete's other side).
        Export(bool),
        /// The node learns of a delete below the newest epoch written.
        Delete,
        Pass,
        /// Compactor `0` or `1` passes (each its own view), or starts again.
        Compact(usize),
        Restart(usize),
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            4 => any::<bool>().prop_map(Op::Export),
            1 => Just(Op::Delete),
            1 => Just(Op::Pass),
            3 => (0..2usize).prop_map(Op::Compact),
            1 => (0..2usize).prop_map(Op::Restart),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 48, ..Default::default() })]

        /// Why: the reference is the set of events exported and not deleted. After every step
        /// the table holds each of them once, and once all are done nothing deleted.
        #[test]
        fn the_table_is_a_reference_s(ops in prop::collection::vec(op(), 1..16)) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
                let node = node(data.path(), table.path()).await;
                let open = || Compactor::open(&table_cfg(table.path(), 2)).unwrap();
                let mut cs = [open(), open()];
                let (mut epoch, mut floor, mut seq) = (1, 0, 0);
                let (mut want, mut held) = (vec![], vec![]);
                for op in ops {
                    match op {
                        Op::Export(next) => {
                            if next {
                                (epoch, seq) = (epoch + 1, 0);
                            }
                            export(&node, epoch, seq).await;
                            want.push((epoch, seq));
                            seq += 1;
                        }
                        Op::Delete if epoch > 1 => {
                            node.deleted("s", epoch, now());
                            floor = epoch;
                            want.retain(|w| w.0 >= floor);
                        }
                        Op::Delete => {}
                        Op::Pass => node.export_pass_at(now()).await.unwrap(),
                        Op::Compact(i) => cs[i].pass(now()).await.unwrap(),
                        Op::Restart(i) => cs[i] = open(),
                    }
                    let mut got = if want.is_empty() && floor == 0 {
                        vec![]
                    } else {
                        rows(table.path()).await
                    };
                    let old: Vec<_> = got.iter().copied().filter(|r| r.0 < floor).collect();
                    assert!(old.iter().all(|r| held.contains(r)), "back after {op:?}");
                    held = got.clone();
                    got.retain(|r| r.0 >= floor);
                    assert_eq!(got, want, "after {op:?}");
                }
                if want.is_empty() && floor == 0 {
                    return;
                }
                for _ in 0..2 {
                    node.export_pass_at(now()).await.unwrap();
                    cs[0].pass(now()).await.unwrap();
                }
                assert_eq!(rows(table.path()).await, want, "nothing deleted is left");
                let x = node.exporter.as_ref().unwrap();
                assert_eq!(x.stats.failures.load(Relaxed), 0);
            });
        }
    }
}
