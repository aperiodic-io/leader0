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

impl Exporter {
    fn segment_path(&self, log: &LogId, at: u64) -> Path {
        self.prefix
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

    // With an end, replay precisely the winner, independent of our target size.
    async fn segment_rows(
        &self,
        node: &LocalNode,
        log: &LogId,
        mut at: u64,
        end: Option<u64>,
    ) -> Result<Vec<Row>> {
        let class = node.class(&log.stream).context("unknown stream")?.1;
        ensure!(
            class.export && log.epoch >= self.floor(node, &log.stream),
            "log ineligible"
        );
        let synced = node.wal.sync().await?;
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

    async fn winner(&self, node: &LocalNode, log: &LogId, at: u64) -> Result<Option<u64>> {
        let path = self.segment_path(log, at);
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
        let source = self.segment_rows(node, log, at, Some(next)).await?;
        ensure!(source.len() == rows.len(), "source incomplete at {path}");
        ensure!(
            digest(&source) == digest(&rows),
            "source divergence at {path}"
        );
        Ok(Some(next))
    }

    async fn publish(&self, node: &LocalNode, log: &LogId, at: u64, rows: &[Row]) -> Result<u64> {
        let (next, footer) = self.footer(log, at, rows)?;
        let bytes = write_with_metadata(rows, &self.cfg.columns, self.level(), Some(footer))?;
        ensure!(bytes.len() as u64 <= MAX_OBJECT, "segment too large");
        let path = self.segment_path(log, at);
        match self.put_object(&path, bytes.into(), PutMode::Create).await {
            Ok(()) => Ok(next),
            // Covers both a competing create and a lost acknowledgement.
            Err(e) => self.winner(node, log, at).await?.ok_or_else(|| e.into()),
        }
    }

    /// Experimental. Use a standalone exporter with a fresh, permanent prefix,
    /// one trusted scope and full source history from zero. No deletion or dedup.
    /// Returns the exclusive end of the validated chain.
    pub async fn export_segments(&self, node: &LocalNode, log: &LogId) -> Result<u64> {
        ensure!(self.route.get().is_none(), "scoped routing unsupported");
        let mut at = 0;
        loop {
            if let Some(next) = self.winner(node, log, at).await? {
                at = next;
                continue;
            }
            let rows = self.segment_rows(node, log, at, None).await?;
            if rows.is_empty() {
                return Ok(at);
            }
            at = self.publish(node, log, at, &rows).await?;
        }
    }
}

#[cfg(test)]
mod model_segments {
    use super::*;
    use crate::node::{NodeConfig, StreamConfig};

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
        assert_eq!(a.publish(&node, &log, 0, &rows[..1]).await?, 1);
        assert_eq!(b.publish(&node, &log, 0, &rows).await?, 1);
        assert_eq!(b.export_segments(&node, &log).await?, 3);
        assert_eq!(
            Exporter::open(&config)?
                .export_segments(&node, &log)
                .await?,
            3
        );
        assert_eq!(a.list_objects(a.prefix()).await?.len(), 2);
        let (_, bytes) = a
            .get_object(&a.segment_path(&log, 1), 1 << 20)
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
}
