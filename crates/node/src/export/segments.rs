//! Experimental single-log export. See docs/IMMUTABLE-PARQUET.md.
use super::*;
use parquet::file::metadata::KeyValue;
use parquet::file::reader::{FileReader, SerializedFileReader};

const MAX_OBJECT: u64 = 256 << 20;

// Acceptance time is a replica observation, not part of event identity.
fn digest(rows: &[Row]) -> String {
    let mut hash = blake3::Hasher::new();
    for r in rows {
        hash.update(&r.seq.to_le_bytes());
        hash.update(&r.event_time_us.to_le_bytes());
        for v in [&r.key, &r.payload] {
            hash.update(&(v.len() as u64).to_le_bytes());
            hash.update(v);
        }
    }
    hash.finalize().to_hex().to_string()
}

/// What a scope's immutable Parquet export has validated: each log's exclusive chain end.
#[derive(Default)]
pub(crate) struct SegState {
    pub(crate) at: HashMap<LogId, u64>,
}

impl<X: Ext> Exporter<X> {
    fn segment_path_at(&self, prefix: &Path, log: &LogId, at: u64) -> Path {
        prefix
            .clone()
            .join("segments-v1")
            .join(format!("topic={}", escape(&log.stream)))
            .join(format!("log-{}-{}", escape(&log.writer), log.epoch))
            .join(format!("{at:020}.parquet"))
    }

    fn footer(&self, log: &LogId, at: u64, rows: &[Row]) -> Result<(u64, Vec<KeyValue>)> {
        ensure!(!rows.is_empty(), "empty segment");
        let mut next = at;
        for r in rows {
            ensure!(
                r.stream == log.stream
                    && r.writer == log.writer
                    && r.epoch == log.epoch
                    && r.seq == next,
                "unexpected segment row at {next}"
            );
            next = next.checked_add(1).context("sequence overflow")?;
        }
        let fields = [
            ("schema_version", "1".into()),
            ("columns", serde_json::to_string(&self.cfg.columns)?),
            ("stream", log.stream.clone()),
            ("writer", log.writer.clone()),
            ("epoch", log.epoch.to_string()),
            ("from_seq", at.to_string()),
            ("next_seq", next.to_string()),
            (
                "max_accept_ms",
                rows.iter().map(|r| r.accept_ms).max().unwrap().to_string(),
            ),
            ("source_digest", digest(rows)),
        ];
        Ok((
            next,
            fields
                .into_iter()
                .map(|(k, v)| KeyValue::new(format!("leader0.{k}"), v))
                .collect(),
        ))
    }

    /// Whether `log` has no hidden conflict at or below `at`: false when an unresolved conflict
    /// waits at a later sequence (the log is not exported yet), an error when one appeared below
    /// data already published (immutable segments cannot be retracted).
    fn segment_conflict<A: Addon>(
        &self,
        node: &LocalNode<A>,
        log: &LogId,
        at: u64,
    ) -> Result<bool> {
        let end = node.hidden_end(log);
        if end == u64::MAX {
            return Ok(true);
        }
        ensure!(
            end >= at,
            "export: conflict at sequence {end} below published end {at} of {log:?}; immutable \
             Parquet segments cannot be rewritten"
        );
        Ok(false)
    }

    // With an end, replay precisely the winner, independent of our target size.
    #[cfg(test)]
    async fn segment_rows<A: Addon>(
        &self,
        node: &LocalNode<A>,
        log: &LogId,
        at: u64,
        end: Option<u64>,
    ) -> Result<Vec<Row>> {
        let synced = node.wal.sync().await?;
        self.segment_rows_at(node, log, at, end, synced).await
    }

    async fn segment_rows_at<A: Addon>(
        &self,
        node: &LocalNode<A>,
        log: &LogId,
        mut at: u64,
        end: Option<u64>,
        synced: leader0_storage::Lsn,
    ) -> Result<Vec<Row>> {
        let class = node.class(&log.stream).context("unknown stream")?.1;
        ensure!(
            class.export && log.epoch >= self.floor(node, &log.stream),
            "log ineligible"
        );
        let mut rows = vec![];
        let mut size = 0u64;
        loop {
            let (local, floor) = node.store.begins(log);
            ensure!(log.epoch >= floor, "deleted log");
            let batches = self
                .source_batches(node, log, at, synced, local, class.tier)
                .await?
                .with_context(|| format!("missing history at {at}"))?;
            let start = at;
            for (accept, b) in batches {
                ensure!(
                    b.id.log == *log && b.end_seq() <= node.hidden_end(log),
                    "wrong or contested batch at {at}"
                );
                for (seq, t, key, payload) in b.keyed()? {
                    if seq < at {
                        continue;
                    }
                    ensure!(seq == at, "source gap at {at}");
                    size += (key.len() + payload.len() + 32) as u64;
                    let mut r = row(log, seq, t, accept, key, payload.to_vec());
                    if !self.cfg.columns.is_empty() {
                        let doc = serde_json::from_slice(&r.payload).ok();
                        self.promote(&mut r, doc.as_ref());
                    }
                    rows.push(r);
                    at = at.checked_add(1).context("sequence overflow")?;
                    if end.map_or(size >= self.cfg.target_file_bytes, |n| at == n) {
                        return Ok(rows);
                    }
                }
            }
            if at == start {
                ensure!(
                    at >= local && !node.store.trimmed(log, at),
                    "missing history at {at}"
                );
                return Ok(rows);
            }
        }
    }

    async fn winner_at<A: Addon>(
        &self,
        node: &LocalNode<A>,
        log: &LogId,
        prefix: &Path,
        at: u64,
    ) -> Result<Option<u64>> {
        let path = self.segment_path_at(prefix, log, at);
        let Some((_, bytes)) = self.get_object(&path, MAX_OBJECT).await? else {
            return Ok(None);
        };
        let reader = SerializedFileReader::new(bytes.clone())?;
        let meta = reader.metadata().file_metadata();
        let rows = rows_of(bytes)?;
        let (next, expected) = self.footer(log, at, &rows)?;
        ensure!(
            meta.num_rows() == rows.len() as i64 && meta.key_value_metadata() == Some(&expected),
            "invalid footer or schema at {path}"
        );
        let synced = node.wal.sync().await?;
        let source = self
            .segment_rows_at(node, log, at, Some(next), synced)
            .await?;
        ensure!(source.len() == rows.len(), "source incomplete at {path}");
        ensure!(
            digest(&source) == digest(&rows),
            "source divergence at {path}"
        );
        Ok(Some(next))
    }

    async fn publish_at<A: Addon>(
        &self,
        node: &LocalNode<A>,
        log: &LogId,
        prefix: &Path,
        at: u64,
        rows: &[Row],
    ) -> Result<u64> {
        let (next, footer) = self.footer(log, at, rows)?;
        let bytes = write_with_metadata(rows, &self.cfg.columns, self.level(), Some(footer))?;
        ensure!(bytes.len() as u64 <= MAX_OBJECT, "segment too large");
        let path = self.segment_path_at(prefix, log, at);
        let n = rows.len() as u64;
        match self.put_object(&path, bytes.into(), PutMode::Create).await {
            Ok(()) => {
                self.stats.rows.fetch_add(n, Relaxed);
                self.stats.files.fetch_add(1, Relaxed);
                self.stats.commits.fetch_add(1, Relaxed);
                Ok(next)
            }
            // Covers both a competing create and a lost acknowledgement.
            Err(e) => self
                .winner_at(node, log, prefix, at)
                .await?
                .ok_or_else(|| e.into()),
        }
    }

    /// Drain `log` from `at` into immutable segments under `prefix`: `Some(end)` when the chain
    /// is validated and no hidden conflict remains; `None` when an unresolved conflict waits at
    /// or after `at` (nothing was published for it this pass).
    async fn drain_segments<A: Addon>(
        &self,
        node: &LocalNode<A>,
        log: &LogId,
        prefix: &Path,
        mut at: u64,
        synced: leader0_storage::Lsn,
    ) -> Result<Option<u64>> {
        loop {
            if !self.segment_conflict(node, log, at)? {
                return Ok(None);
            }
            if let Some(next) = self.winner_at(node, log, prefix, at).await? {
                at = next;
                continue;
            }
            let rows = self.segment_rows_at(node, log, at, None, synced).await?;
            if rows.is_empty() {
                return Ok(Some(at));
            }
            // A conflict that arrived during the read waits for settlement before any PUT.
            if !self.segment_conflict(node, log, at)? {
                return Ok(None);
            }
            at = self.publish_at(node, log, prefix, at, &rows).await?;
        }
    }

    pub(super) async fn pass_inner_segments<A: Addon>(
        &self,
        node: &LocalNode<A>,
        _now: u64,
        st: &mut State<X>,
        logs: &mut std::collections::BTreeSet<LogId>,
        synced: leader0_storage::Lsn,
    ) -> Result<()> {
        let mut blocked = vec![];
        for log in logs.iter() {
            tokio::task::yield_now().await;
            let at = st.seg.at.get(log).copied().unwrap_or(0);
            match self
                .drain_segments(node, log, &st.prefix, at, synced)
                .await?
            {
                Some(end) => {
                    st.seg.at.insert(log.clone(), end);
                }
                None => blocked.push(log.clone()),
            }
        }
        for log in blocked {
            logs.remove(&log);
        }
        st.loaded = true;
        Ok(())
    }

    /// Experimental standalone entry point (see docs/IMMUTABLE-PARQUET.md): one trusted scope,
    /// a fresh permanent prefix and full source history from zero. No deletion or dedup.
    /// Returns the exclusive end of the validated chain, or the current end while a hidden
    /// conflict waits to settle.
    pub async fn export_segments<A: Addon>(&self, node: &LocalNode<A>, log: &LogId) -> Result<u64> {
        let synced = node.wal.sync().await?;
        Ok(self
            .drain_segments(node, log, &self.prefix, 0, synced)
            .await?
            .unwrap_or(0))
    }
}

/// The rows immutable Parquet segments under `url` hold (tests and the acceptance suite's
/// reader where they do not use DuckDB).
pub async fn scan_parquet(url: &str) -> Result<Vec<(Part, Row)>> {
    let x = Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url }))?)?;
    let dir = x.prefix.clone().join("segments-v1");
    let mut out = vec![];
    for meta in x.list_objects(&dir).await? {
        if !meta
            .location
            .filename()
            .is_some_and(|n| n.ends_with(".parquet"))
        {
            continue;
        }
        let (_, bytes) = (x.get_object(&meta.location, MAX_OBJECT).await?)
            .with_context(|| format!("{}: gone while scan", meta.location))?;
        for r in rows_of(bytes)? {
            let us = if r.event_time_us > 0 {
                r.event_time_us
            } else {
                r.accept_ms * 1000
            };
            let (dt, hr) = day_hour(us);
            out.push((
                Part {
                    topic: r.stream.clone(),
                    key: None,
                    dt,
                    hr: Some(hr),
                },
                r,
            ));
        }
    }
    Ok(out)
}

/// The data files of immutable Parquet segments under `url`, relative to its root.
pub async fn live_files_parquet(url: &str) -> Result<Vec<String>> {
    let x = Exporter::open(&serde_json::from_value(serde_json::json!({ "url": url }))?)?;
    let dir = x.prefix.clone().join("segments-v1");
    let root = x.prefix.clone();
    Ok(x.list_objects(&dir)
        .await?
        .into_iter()
        .filter(|m| {
            m.location
                .filename()
                .is_some_and(|n| n.ends_with(".parquet"))
        })
        .filter_map(|m| {
            let s = m.location.to_string();
            let p = root.to_string();
            Some(s.strip_prefix(&format!("{p}/"))?.to_string())
        })
        .collect())
}

#[cfg(test)]
mod model_segments {
    use super::*;
    use crate::node::{NodeConfig, StreamConfig};
    use async_trait::async_trait;
    use futures::stream::BoxStream;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    };

    type Hook = Arc<dyn Fn() + Send + Sync>;

    #[derive(Clone)]
    struct HookStore {
        inner: object_store::memory::InMemory,
        hook: Arc<parking_lot::Mutex<Option<Hook>>>,
    }

    impl std::fmt::Debug for HookStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "hook-store")
        }
    }

    impl std::fmt::Display for HookStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "hook-store")
        }
    }

    #[async_trait]
    impl ObjectStore for HookStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if let Some(hook) = self.hook.lock().take() {
                hook();
            }
            self.inner.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[std::ops::Range<u64>],
        ) -> object_store::Result<Vec<Bytes>> {
            self.inner.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        fn list_with_offset(
            &self,
            prefix: Option<&Path>,
            offset: &Path,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list_with_offset(prefix, offset)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }

        async fn rename_opts(
            &self,
            from: &Path,
            to: &Path,
            options: RenameOptions,
        ) -> object_store::Result<()> {
            self.inner.rename_opts(from, to, options).await
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_proposal_follows_winner_and_restarts() -> Result<()> {
        let data = tempfile::tempdir()?;
        let dir = tempfile::tempdir()?;
        let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        cfg.streams.insert(
            "s".into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
        let delta = tempfile::tempdir()?;
        cfg.export = Some(serde_json::from_value(
            serde_json::json!({"url":format!("file://{}",delta.path().display())}),
        )?);
        let node = LocalNode::open(cfg.clone()).await?;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let config: ExportConfig = serde_json::from_value(serde_json::json!({
            "url":format!("file://{}",dir.path().display()),
            "columns":[{"name":"n","from":{"json":"/n"},"type":"long"}]
        }))?;
        let a = Exporter::open(&config)?;
        let b = Exporter::open(&config)?;
        for seq in 0..3 {
            let bytes = Batch::encode_keyed(&log, seq, &[(1, b"k", br#"{"n":42}"#)])?;
            assert!(node.append(1, bytes).await.is_success());
        }
        let rows = a.segment_rows(&node, &log, 0, None).await?;
        assert_eq!(rows.len(), 3);
        assert_eq!(
            a.publish_at(&node, &log, a.prefix(), 0, &rows[..1]).await?,
            1
        );
        assert_eq!(b.publish_at(&node, &log, b.prefix(), 0, &rows).await?, 1);
        assert_eq!(b.export_segments(&node, &log).await?, 3);
        assert_eq!(
            Exporter::open(&config)?
                .export_segments(&node, &log)
                .await?,
            3
        );
        assert_eq!(a.list_objects(a.prefix()).await?.len(), 2);
        let (_, bytes) = a
            .get_object(&a.segment_path_at(a.prefix(), &log, 1), 1 << 20)
            .await?
            .unwrap();
        let tail = rows_of(bytes)?;
        assert_eq!(tail.iter().map(|r| r.seq).collect::<Vec<_>>(), [1, 2]);
        assert!(matches!(tail[0].cols[0], Some(Val::Long(42))));
        let other = tempfile::tempdir()?;
        cfg.data_dir = other.path().into();
        let other_node = LocalNode::open(cfg).await?;
        let different = Batch::encode_keyed(&log, 0, &[(1, b"k", b"different")])?;
        assert!(other_node.append(1, different).await.is_success());
        assert!(
            a.export_segments(&other_node, &log)
                .await
                .unwrap_err()
                .to_string()
                .contains("source divergence")
        );

        let race = tempfile::tempdir()?;
        let mut config = config;
        config.url = format!("file://{}", race.path().display());
        let large = Exporter::open(&config)?;
        config.target_file_bytes = 1;
        let small = Exporter::open(&config)?;
        let (x, y) = tokio::try_join!(
            large.export_segments(&node, &log),
            small.export_segments(&node, &log)
        )?;
        assert_eq!((x, y), (3, 3));
        let mut seqs = vec![];
        for file in large.list_objects(large.prefix()).await? {
            let (_, bytes) = large.get_object(&file.location, 1 << 20).await?.unwrap();
            seqs.extend(rows_of(bytes)?.into_iter().map(|r| r.seq));
        }
        seqs.sort();
        assert_eq!(seqs, [0, 1, 2]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_scheduled_parquet_format_waits_for_conflicts_and_resumes() -> Result<()> {
        let data = tempfile::tempdir()?;
        let table = tempfile::tempdir()?;
        let url = format!("file://{}", table.path().display());
        let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        cfg.export = Some(serde_json::from_value(serde_json::json!({
            "url": url,
            "format": "parquet",
            "max_delay_ms": 0,
            "columns": [{"name": "n", "from": {"json": "/n"}, "type": "long"}],
        }))?);
        cfg.streams.insert(
            "s".into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
        let node = LocalNode::open(cfg.clone()).await?;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let mut batches = vec![];
        for seq in 0..3u64 {
            let bytes = Batch::encode_keyed(
                &log,
                seq,
                &[(seq + 1, b"k", format!(r#"{{"n":{seq}}}"#).as_bytes())],
            )?;
            assert!(node.append(1, bytes.clone()).await.is_success());
            batches.push(Batch::parse(bytes)?);
        }
        // An unresolved conflict over one batch holds the whole log: nothing immutable is published.
        node.contest(&batches[1]);
        node.export_pass_at(crate::store::now_ms()).await?;
        assert!(scan_parquet(&url).await?.is_empty());
        node.settle(&batches[1].id);
        node.export_pass_at(crate::store::now_ms()).await?;
        let mut seqs: Vec<u64> = (scan_parquet(&url).await?)
            .into_iter()
            .map(|(_, r)| r.seq)
            .collect();
        seqs.sort();
        assert_eq!(seqs, [0, 1, 2]);
        assert!(!live_files_parquet(&url).await?.is_empty());
        // A restarted node resumes beyond the chain it published, without repeats.
        node.shutdown().await;
        let node = LocalNode::open(cfg.clone()).await?;
        assert!(
            node.append(
                1,
                Batch::encode_keyed(&log, 3, &[(4, b"k", br#"{"n":3}"#)])?
            )
            .await
            .is_success()
        );
        node.export_pass_at(crate::store::now_ms()).await?;
        let mut seqs: Vec<u64> = (scan_parquet(&url).await?)
            .into_iter()
            .map(|(_, r)| r.seq)
            .collect();
        seqs.sort();
        assert_eq!(seqs, [0, 1, 2, 3]);
        // A conflict discovered below published immutable data is an error, never a rewrite.
        node.contest(&batches[0]);
        let e = node
            .export_pass_at(crate::store::now_ms())
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("below published"), "{e:#}");
        Ok(())
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_spanning_the_resume_point_is_trimmed_and_a_mid_read_conflict_waits()
    -> Result<()> {
        let data = tempfile::tempdir()?;
        let base = tempfile::tempdir()?;
        let config: ExportConfig = serde_json::from_value(serde_json::json!({
            "url": format!("file://{}", base.path().display()),
        }))?;
        let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        cfg.export = Some(config.clone());
        cfg.streams.insert(
            "s".into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
        let node = Arc::new(LocalNode::open(cfg).await?);
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let bytes = Batch::encode_keyed(
            &log,
            0,
            &[(1, b"k", b"a"), (2, b"k", b"b"), (3, b"k", b"c")],
        )?;
        assert!(node.append(1, bytes).await.is_success());
        let a = Exporter::open(&config)?;
        // A resume point inside a batch skips the events before it.
        let rows = a.segment_rows(&node, &log, 1, Some(2)).await?;
        assert_eq!(rows.iter().map(|r| r.seq).collect::<Vec<_>>(), [1]);

        // A conflict appearing while the source is read stops before publishing.
        let race = tempfile::tempdir()?;
        let mut race_cfg = config.clone();
        race_cfg.url = format!("file://{}", race.path().display());
        let mut ex = Exporter::open(&race_cfg)?;
        let fake = Batch::encode_keyed(&log, 10, &[(1, b"k", b"x")])?;
        let node2 = node.clone();
        let hook: Hook = Arc::new(move || {
            let b = Batch::parse(fake.clone()).unwrap();
            node2.contest(&b);
        });
        ex.store = Arc::new(HookStore {
            inner: object_store::memory::InMemory::new(),
            hook: Arc::new(parking_lot::Mutex::new(Some(hook))),
        });
        let synced = node.wal.sync().await?;
        let end = ex
            .drain_segments(&node, &log, &ex.prefix, 0, synced)
            .await?;
        assert_eq!(end, None);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scan_parquet_skips_non_parquet_and_derives_day_from_accept_time() -> Result<()> {
        let data = tempfile::tempdir()?;
        let table = tempfile::tempdir()?;
        let url = format!("file://{}", table.path().display());
        let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        cfg.export = Some(serde_json::from_value(serde_json::json!({
            "url": url,
            "format": "parquet",
        }))?);
        cfg.streams.insert(
            "s".into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
        let node = LocalNode::open(cfg).await?;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let bytes = Batch::encode(&log, 0, &[(0, b"zero")])?;
        assert!(node.append(1, bytes).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await?;
        let x = Exporter::open(&serde_json::from_value(serde_json::json!({
            "url": url,
            "format": "parquet",
        }))?)?;
        x.put_object(
            &x.prefix.clone().join("segments-v1").join("note.txt"),
            Bytes::from_static(b"ignored"),
            PutMode::Create,
        )
        .await?;
        let rows = scan_parquet(&url).await?;
        assert_eq!(rows.len(), 1);
        let (part, row) = &rows[0];
        assert_eq!(row.event_time_us, 0);
        let (dt, hr) = day_hour(row.accept_ms * 1000);
        assert_eq!(part.topic, "s");
        assert_eq!(part.dt, dt);
        assert_eq!(part.hr, Some(hr));
        Ok(())
    }
}
