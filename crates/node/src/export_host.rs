//! The export's host (`export::Host`) that a node is: its config's classes, the delete floors,
//! its WAL and store, and its database.

use crate::addon::Addon;
use crate::export::{Host, Next};
use crate::node::{LocalNode, StreamConfig};
use crate::proto::{Batch, Frontier, LogId};
use crate::store::Unread;
use crate::summary::Db;
use anyhow::Result;
use bytes::Bytes;
use leader0_storage::Lsn;
use std::collections::HashMap;

impl<A: Addon> Host for LocalNode<A> {
    fn id(&self) -> u32 {
        self.cfg.id
    }

    fn class(&self, stream: &str) -> Option<StreamConfig> {
        LocalNode::class(self, stream).map(|c| c.1)
    }

    fn compacts(&self, stream: &str) -> bool {
        LocalNode::compacts(self, stream)
    }

    fn window_ms(&self) -> Option<u64> {
        self.cfg.dedup_window_ms
    }

    fn deleted_below(&self, stream: &str) -> u64 {
        self.store.floor(stream)
    }

    fn db(&self) -> Db {
        self.store.db().share()
    }

    fn held(&self, unread: &mut Unread) -> (Vec<Frontier>, Option<anyhow::Error>) {
        let (held, e) = unread.look(|| self.store.frontiers_read(None));
        (held, e.map(anyhow::Error::from))
    }

    fn logs_of(&self, stream: &str) -> Result<Vec<Frontier>> {
        Ok(self.store.frontiers(Some(stream))?)
    }

    fn reads(&self, stream: &str) -> Result<()> {
        Ok(self.store.reads(stream)?)
    }

    async fn synced(&self) -> Result<Lsn> {
        self.wal.sync().await
    }

    /// From the node's disk, or from the object store where a tier class's left it (`tier`).
    async fn next(&self, log: &LogId, at: u64, synced: Lsn, max: usize) -> Result<Next> {
        let (local, floor) = self.store.begins(log)?;
        let tier = Host::class(self, &log.stream).is_some_and(|c| c.tier);
        let mut got = vec![];
        // (behind local retention: a tier class's from `PCAP`, else skipped; a tier log
        // that left the disk whole says so by `trimmed` alone, its start then unknown here)
        if at < local || (tier && self.store.trimmed(log, at)) {
            let cold = match (tier, self.uploader.as_ref()) {
                (true, Some(u)) => u.read_cold(self, log, at, &crate::obj::BACKGROUND).await?,
                _ => None,
            };
            // (nothing anywhere at or past where the log begins here: none read; behind it, skipped)
            let Some(chunk) = cold else {
                let got = if local <= at { Ok(got) } else { Err(local) };
                return Ok(Next { floor, got });
            };
            got.extend(chunk.parsed()?.into_iter().map(|b| (None, b)));
        } else {
            let read = self.store.log_batches_below(log, at, max, synced);
            for (bytes, lsn) in read.map_err(anyhow::Error::msg)? {
                got.push((self.store.time_at(lsn), Batch::parse(bytes)?));
            }
        }
        Ok(Next {
            floor,
            got: Ok(got),
        })
    }

    fn batches(&self, log: &LogId, at: u64, max: usize) -> Result<Vec<(Bytes, Option<u64>)>> {
        let read = self.store.log_batches_below(log, at, max, Lsn::MAX);
        let read = read.map_err(anyhow::Error::msg)?;
        Ok((read.into_iter())
            .map(|(b, lsn)| (b, self.store.time_at(lsn)))
            .collect())
    }

    fn past_gone(&self, log: &LogId, seq: u64) -> u64 {
        self.store.past_gone(log, seq)
    }

    fn cursor_at(&self, stream: &str, time_ms: u64) -> Result<HashMap<LogId, u64>> {
        Ok(self.store.cursor_at(stream, time_ms)?.into_iter().collect())
    }
}

/// What an operator is told of the export's streams whose log is kept for less than the dedup
/// window (`export::ids::short_logs`, of `cfg`'s parts).
pub fn short_logs(cfg: &crate::node::NodeConfig) -> Option<String> {
    crate::export::ids::short_logs(
        cfg.export.as_ref(),
        cfg.dedup_window_ms,
        cfg.retention_ms,
        &cfg.streams,
    )
}
