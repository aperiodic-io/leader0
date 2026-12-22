//! What the platform needs from its store, and the two stores.
//!
//! | Need | PostgreSQL | Leader0 |
//! |---|---|---|
//! | A webhook starts a workflow | one transaction: the workflow row, its first task, its history | one append to the orchestrator's inbox |
//! | Workers take tasks | `UPDATE .. FOR UPDATE SKIP LOCKED` on one queue table, polled | a queue stream per worker shard, read through the worker's reader group, woken by a live tail |
//! | An agent's transcript | a row per event in `session_events` | a stream per session, one producer each |
//! | Fan-in (the last reviewer starts triage) | the completing worker's transaction locks the workflow row, counts down, inserts the next stage | completions go to an orchestrator shard's inbox; the orchestrator holds workflow state, dispatches, checkpoints it on a compacted stream |
//! | A crashed worker's tasks | leases, heartbeats and a reaper | the shard's committed position: its next owner reads on from there |
//! | A live viewer of a session | polls the session's rows | tails the session's stream |

pub mod pg;
pub mod leader0;

use crate::model::{Outcome, Pr, Session, Task};
use crate::stats::Stats;
use anyhow::Result;
use serde_json::Value;
use std::sync::Arc;

/// A task a worker holds, with the backend's handle for it.
#[derive(Clone, Debug)]
pub struct Claimed {
    pub task: Task,
    /// PostgreSQL: the task's row id. Leader0: the queue poll it came in (for the commit).
    pub handle: i64,
}

#[async_trait::async_trait]
pub trait Backend: Send + Sync + 'static {
    fn name(&self) -> &'static str;
    /// Starts the background work the backend needs (Leader0's orchestrators, PostgreSQL's
    /// lease reaper).
    async fn start(self: Arc<Self>, stats: Arc<Stats>) -> Result<()>;
    /// A webhook: creates workflow `wf` for `pr` and dispatches its first stage.
    async fn submit(&self, wf: u64, pr: &Pr) -> Result<()>;
    /// Up to `max` tasks for worker `w`; waits a little when there are none, then returns none.
    async fn claim(&self, w: usize, max: usize) -> Result<Vec<Claimed>>;
    async fn open_session(&self, c: &Claimed) -> Result<Box<dyn Session>>;
    /// Records the outcome and advances the workflow: a retry, the next stage, or its end.
    async fn complete(&self, w: usize, c: &Claimed, outcome: &Outcome) -> Result<()>;
    /// Keeps worker `w`'s tasks its own.
    async fn heartbeat(&self, w: usize, running: &[i64]) -> Result<()>;
    /// Follows session `c` live until it finishes, recording how late each event is seen.
    async fn watch(&self, c: &Claimed, stats: &Stats) -> Result<()>;
    /// What the backend stores, by its own accounting.
    async fn storage(&self) -> Result<Value>;
}
