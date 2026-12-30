//! What the export asks of the node it runs in: its config's classes, the delete floors, the logs
//! and what is durable of them, and the database its dedup ids are kept in. A node answers from its
//! own WAL and store (`LocalNode`, leader0-node's `export_host`); another engine from what it has (a cell's, leader0-cell's).

use crate::config::StreamConfig;
use crate::pass::Unread;
use crate::proto::{Batch, Frontier, LogId};
use crate::summary::Db;
use anyhow::Result;
use bytes::Bytes;
use leader0_storage::Lsn;
use std::collections::HashMap;
use std::future::Future;

/// A read of a log from where the export stands.
pub struct Next {
    /// No event of an epoch below it is exported.
    pub floor: u64,
    /// The batches from there, each with when it was accepted (None: the batch says, or nothing
    /// does); or, where the log holds nothing before a later sequence, that one.
    pub got: std::result::Result<Vec<(Option<u64>, Batch)>, u64>,
}

pub trait Host: Send + Sync {
    /// The node's id, in the names of the files it merges.
    fn id(&self) -> u32;
    /// What the config says of `stream` (None: nothing).
    fn class(&self, stream: &str) -> Option<StreamConfig>;
    /// Whether `stream` keeps the newest event of each key alone: its keys are no dedup ids.
    fn compacts(&self, _stream: &str) -> bool {
        false
    }
    /// The node's dedup window (the export's own goes first).
    fn window_ms(&self) -> Option<u64>;
    /// The epoch the node has `stream` deleted below (0: never).
    fn deleted_below(&self, stream: &str) -> u64;
    /// How long the class of `stream` keeps its rows (`remote_retention_ms`; None: for ever).
    fn keeps_ms(&self, stream: &str) -> Option<u64> {
        self.class(stream).and_then(|c| c.remote_retention_ms)
    }
    /// Where the export's dedup ids are kept (`ids`).
    fn db(&self) -> Db;
    /// The logs that got batches since the last ask, where the node does not note them itself.
    fn appended(&self) -> Vec<LogId> {
        vec![]
    }
    /// Every log the node holds, and why some did not read; `unread` says when to look again.
    fn held(&self, unread: &mut Unread) -> (Vec<Frontier>, Option<anyhow::Error>);
    /// The logs of one stream.
    fn logs_of(&self, stream: &str) -> Result<Vec<Frontier>>;
    /// Why `stream` does not read, if it does not.
    fn reads(&self, _stream: &str) -> Result<()> {
        Ok(())
    }
    /// What is durable now: `next` reads nothing past it.
    fn synced(&self) -> impl Future<Output = Result<Lsn>> + Send;
    /// The batches of `log` at and past `at`, at most `max` bytes of them and at least one.
    fn next(
        &self,
        log: &LogId,
        at: u64,
        synced: Lsn,
        max: usize,
    ) -> impl Future<Output = Result<Next>> + Send;
    /// The batches of `log` held from `at`, for their dedup ids, each with when it was accepted.
    fn batches(&self, log: &LogId, at: u64, max: usize) -> Result<Vec<(Bytes, Option<u64>)>>;
    /// Where `log` goes on after what of it went at `seq`: `seq` if nothing did.
    fn past_gone(&self, log: &LogId, seq: u64) -> u64;
    /// Where each log of `stream` begins to hold what was accepted at or after `time_ms`.
    fn cursor_at(&self, stream: &str, time_ms: u64) -> Result<HashMap<LogId, u64>>;
}

impl<H: Host> Host for std::sync::Arc<H> {
    fn id(&self) -> u32 {
        (**self).id()
    }
    fn class(&self, stream: &str) -> Option<StreamConfig> {
        (**self).class(stream)
    }
    fn compacts(&self, stream: &str) -> bool {
        (**self).compacts(stream)
    }
    fn window_ms(&self) -> Option<u64> {
        (**self).window_ms()
    }
    fn deleted_below(&self, stream: &str) -> u64 {
        (**self).deleted_below(stream)
    }
    fn keeps_ms(&self, stream: &str) -> Option<u64> {
        (**self).keeps_ms(stream)
    }
    fn db(&self) -> Db {
        (**self).db()
    }
    fn appended(&self) -> Vec<LogId> {
        (**self).appended()
    }
    fn held(&self, unread: &mut Unread) -> (Vec<Frontier>, Option<anyhow::Error>) {
        (**self).held(unread)
    }
    fn logs_of(&self, stream: &str) -> Result<Vec<Frontier>> {
        (**self).logs_of(stream)
    }
    fn reads(&self, stream: &str) -> Result<()> {
        (**self).reads(stream)
    }
    fn synced(&self) -> impl Future<Output = Result<Lsn>> + Send {
        (**self).synced()
    }
    fn next(
        &self,
        log: &LogId,
        at: u64,
        synced: Lsn,
        max: usize,
    ) -> impl Future<Output = Result<Next>> + Send {
        (**self).next(log, at, synced, max)
    }
    fn batches(&self, log: &LogId, at: u64, max: usize) -> Result<Vec<(Bytes, Option<u64>)>> {
        (**self).batches(log, at, max)
    }
    fn past_gone(&self, log: &LogId, seq: u64) -> u64 {
        (**self).past_gone(log, seq)
    }
    fn cursor_at(&self, stream: &str, time_ms: u64) -> Result<HashMap<LogId, u64>> {
        (**self).cursor_at(stream, time_ms)
    }
}
