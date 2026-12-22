//! The platform on PostgreSQL, built the way PostgreSQL-backed job and workflow engines are
//! (graphile-worker, River, Oban, Hatchet's first engine, LangGraph's checkpointer):
//!
//! - one `tasks` table is the queue; workers claim with `FOR UPDATE SKIP LOCKED` and poll;
//! - a claimed task has a lease that its worker's heartbeat extends; a reaper puts expired
//!   leases back in the queue;
//! - every transcript event is a row of `session_events`, inserted as the agent goes;
//! - fan-in is transactional: the worker that records the last outcome of a stage, holding
//!   the workflow's row lock, reads the stage's results and inserts the next stage.

use super::{Backend, Claimed};
use crate::model::{self, Kind, Outcome, Pr, Session, SessionEvent, Task, now_us};
use crate::listen::{Hub, head};
use crate::stats::Stats;
use anyhow::{Context, Result};
use deadpool_postgres::{Config, ManagerConfig, Pool, PoolConfig, RecyclingMethod, Runtime};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;
use tokio_postgres::NoTls;

pub struct Pg {
    pool: Pool,
    /// the viewers' own pool (a UI's API servers), so their polls do not queue the agents'
    watch_pool: Pool,
    stats: OnceLock<Arc<Stats>>,
    lease_s: u32,
    poll_ms: u64,
    url: String,
    /// every session event reaches a listener: by NOTIFY ("notify"), fanned out from one
    /// LISTEN connection, or read from the WAL by logical decoding ("cdc")
    listen: Option<String>,
    hub: OnceLock<Arc<Hub>>,
    wal_start: OnceLock<i64>,
}

const SCHEMA: &str = r#"
DROP TABLE IF EXISTS session_events, workflow_events, tasks, workflows;
CREATE TABLE workflows (
  id bigint PRIMARY KEY,
  status text NOT NULL DEFAULT 'running',
  stage text NOT NULL,
  pending int NOT NULL,
  pr jsonb NOT NULL,
  created_us bigint NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz
);
CREATE TABLE tasks (
  id bigserial PRIMARY KEY,
  workflow_id bigint NOT NULL REFERENCES workflows(id),
  kind text NOT NULL,
  idx int NOT NULL,
  attempt int NOT NULL,
  status text NOT NULL DEFAULT 'queued',
  input jsonb NOT NULL,
  result jsonb,
  ok boolean,
  tokens jsonb,
  worker int,
  lease_until timestamptz,
  dispatched_us bigint NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  started_at timestamptz,
  finished_at timestamptz
);
CREATE INDEX tasks_queued ON tasks (id) WHERE status = 'queued';
CREATE INDEX tasks_running_lease ON tasks (lease_until) WHERE status = 'running';
CREATE INDEX tasks_workflow ON tasks (workflow_id, kind, idx);
CREATE TABLE session_events (
  task_id bigint NOT NULL,
  seq int NOT NULL,
  kind text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  body jsonb NOT NULL,
  PRIMARY KEY (task_id, seq)
);
CREATE TABLE workflow_events (
  id bigserial PRIMARY KEY,
  workflow_id bigint NOT NULL,
  kind text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  body jsonb NOT NULL
);
CREATE INDEX workflow_events_wf ON workflow_events (workflow_id, id);
"#;

impl Pg {
    /// `listen`: None, Some("notify") (LISTEN/NOTIFY) or Some("cdc") (logical decoding).
    pub async fn connect(url: &str, pool_size: usize, reset: bool, poll_ms: u64, listen: Option<String>) -> Result<Arc<Pg>> {
        let mut cfg = Config::new();
        cfg.url = Some(url.into());
        cfg.manager = Some(ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        });
        cfg.pool = Some(PoolConfig::new(pool_size));
        let pool = cfg.create_pool(Some(Runtime::Tokio1), NoTls)?;
        cfg.pool = Some(PoolConfig::new(16));
        let watch_pool = cfg.create_pool(Some(Runtime::Tokio1), NoTls)?;
        let c = pool.get().await.context("connect to postgres")?;
        if reset {
            c.batch_execute(SCHEMA).await?;
        }
        let wal: i64 = c
            .query_one("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint", &[])
            .await?
            .get(0);
        let pg = Pg {
            pool,
            watch_pool,
            stats: OnceLock::new(),
            lease_s: 60,
            poll_ms,
            wal_start: OnceLock::new(),
            url: url.to_string(),
            listen,
            hub: OnceLock::new(),
        };
        pg.wal_start.set(wal).unwrap();
        Ok(Arc::new(pg))
    }

    fn stats(&self) -> &Stats {
        self.stats.get().expect("started")
    }
}

fn kind_of(s: &str) -> Kind {
    match s {
        "plan" => Kind::Plan,
        "review" => Kind::Review,
        "triage" => Kind::Triage,
        "fix" => Kind::Fix,
        _ => Kind::Verify,
    }
}

async fn insert_tasks(tx: &deadpool_postgres::Transaction<'_>, tasks: &[Task]) -> Result<()> {
    let st = tx
        .prepare_cached(
            "INSERT INTO tasks (workflow_id, kind, idx, attempt, input, dispatched_us)
             SELECT * FROM unnest($1::bigint[], $2::text[], $3::int[], $4::int[], $5::jsonb[], $6::bigint[])",
        )
        .await?;
    let wf: Vec<i64> = tasks.iter().map(|t| t.wf as i64).collect();
    let kind: Vec<&str> = tasks.iter().map(|t| t.kind.as_str()).collect();
    let idx: Vec<i32> = tasks.iter().map(|t| t.index as i32).collect();
    let att: Vec<i32> = tasks.iter().map(|t| t.attempt as i32).collect();
    let input: Vec<Value> = tasks.iter().map(|t| t.input.clone()).collect();
    let at: Vec<i64> = tasks.iter().map(|t| t.dispatched_us as i64).collect();
    tx.execute(&st, &[&wf, &kind, &idx, &att, &input, &at]).await?;
    Ok(())
}

#[async_trait::async_trait]
impl Backend for Pg {
    fn name(&self) -> &'static str {
        "postgres"
    }

    async fn start(self: Arc<Self>, stats: Arc<Stats>) -> Result<()> {
        let _ = self.stats.set(stats.clone());
        if let Some(mode) = self.listen.clone() {
            let hub = Hub::new(stats);
            let _ = self.hub.set(hub.clone());
            match mode.as_str() {
                "cdc" => self.clone().cdc(hub).await?,
                _ => self.clone().listener(hub).await?,
            }
        }
        // the reaper: expired leases go back in the queue as their next attempt would
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                if let Ok(c) = me.pool.get().await {
                    // the lapsed attempt is lost; its next attempt is a new row (its own session)
                    let _ = c
                        .execute(
                            "WITH lost AS (UPDATE tasks SET status = 'lost', lease_until = NULL
                                           WHERE status = 'running' AND lease_until < now()
                                           RETURNING workflow_id, kind, idx, attempt, input)
                             INSERT INTO tasks (workflow_id, kind, idx, attempt, input, dispatched_us)
                             SELECT workflow_id, kind, idx, attempt + 1, input,
                                    (extract(epoch FROM clock_timestamp()) * 1e6)::bigint FROM lost",
                            &[],
                        )
                        .await;
                }
            }
        });
        Ok(())
    }

    async fn submit(&self, wf: u64, pr: &Pr) -> Result<()> {
        let mut c = self.pool.get().await?;
        let tx = c.transaction().await?;
        let tasks = model::initial_tasks(wf, pr);
        let st = tx
            .prepare_cached(
                "INSERT INTO workflows (id, stage, pending, pr, created_us) VALUES ($1, 'plan', $2, $3, $4)",
            )
            .await?;
        let prj = serde_json::to_value(pr)?;
        tx.execute(&st, &[&(wf as i64), &(tasks.len() as i32), &prj, &(now_us() as i64)])
            .await?;
        insert_tasks(&tx, &tasks).await?;
        let st = tx
            .prepare_cached("INSERT INTO workflow_events (workflow_id, kind, body) VALUES ($1, $2, $3)")
            .await?;
        tx.execute(&st, &[&(wf as i64), &"started", &json!({"repo": pr.repo, "number": pr.number})])
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn claim(&self, w: usize, max: usize) -> Result<Vec<Claimed>> {
        let c = self.pool.get().await?;
        let st = c
            .prepare_cached(
                "UPDATE tasks SET status = 'running', worker = $1, started_at = now(),
                        lease_until = now() + make_interval(secs => $3)
                 WHERE id IN (SELECT id FROM tasks WHERE status = 'queued'
                              ORDER BY id LIMIT $2 FOR UPDATE SKIP LOCKED)
                 RETURNING id, workflow_id, kind, idx, attempt, input, dispatched_us",
            )
            .await?;
        let rows = c
            .query(&st, &[&(w as i32), &(max as i64), &(self.lease_s as f64)])
            .await?;
        drop(c);
        if rows.is_empty() {
            // a polling worker's idle wait (River polls every second by default; this is kinder)
            tokio::time::sleep(Duration::from_millis(self.poll_ms)).await;
        }
        Ok(rows
            .into_iter()
            .map(|r| Claimed {
                handle: r.get(0),
                task: Task {
                    wf: r.get::<_, i64>(1) as u64,
                    kind: kind_of(r.get(2)),
                    index: r.get::<_, i32>(3) as u32,
                    attempt: r.get::<_, i32>(4) as u32,
                    input: r.get(5),
                    dispatched_us: r.get::<_, i64>(6) as u64,
                },
            })
            .collect())
    }

    async fn open_session(&self, c: &Claimed) -> Result<Box<dyn Session>> {
        if let Some(hub) = self.hub.get() {
            hub.register(&c.handle.to_string());
        }
        Ok(Box::new(PgSession {
            pool: self.pool.clone(),
            task: c.handle,
            stats: self.stats.get().unwrap().clone(),
            notify: self.listen.as_deref() == Some("notify"),
        }))
    }

    async fn complete(&self, _w: usize, c: &Claimed, o: &Outcome) -> Result<()> {
        let t = &c.task;
        let mut conn = self.pool.get().await?;
        let tx = conn.transaction().await?;
        let st = tx
            .prepare_cached(
                "UPDATE tasks SET status = CASE WHEN $2 THEN 'done' ELSE 'failed' END, ok = $2,
                        result = $3, tokens = $4, finished_at = now(), lease_until = NULL
                 WHERE id = $1 AND status = 'running'",
            )
            .await?;
        let n = tx.execute(&st, &[&c.handle, &o.ok, &o.result, &serde_json::to_value(o.tokens)?]).await?;
        if n != 1 {
            // the reaper took it back (its lease lapsed): its next attempt owns the outcome
            tx.rollback().await?;
            return Ok(());
        }
        if let Some(again) = model::retry(t, o) {
            insert_tasks(&tx, &[again]).await?;
            tx.commit().await?;
            self.stats().retries.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(());
        }
        if !o.ok {
            self.stats().failed_fixes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        // the workflow's row lock serializes the stage's last outcomes
        let st = tx
            .prepare_cached(
                "UPDATE workflows SET pending = pending - 1, updated_at = now() WHERE id = $1
                 RETURNING pending, pr, created_us",
            )
            .await?;
        let row = tx.query_one(&st, &[&(t.wf as i64)]).await?;
        let pending: i32 = row.get(0);
        if pending > 0 {
            tx.commit().await?;
            return Ok(());
        }
        let pr: Pr = serde_json::from_value(row.get(1))?;
        let created_us: i64 = row.get(2);
        let st = tx
            .prepare_cached(
                "SELECT DISTINCT ON (idx) result FROM tasks
                 WHERE workflow_id = $1 AND kind = $2 AND status IN ('done', 'failed')
                 ORDER BY idx, attempt DESC",
            )
            .await?;
        let results: Vec<Value> = (tx.query(&st, &[&(t.wf as i64), &t.kind.as_str()]).await?)
            .iter()
            .map(|r| r.get(0))
            .collect();
        let ev = tx
            .prepare_cached("INSERT INTO workflow_events (workflow_id, kind, body) VALUES ($1, $2, $3)")
            .await?;
        match model::next_stage(t.wf, &pr, t.kind, &results, o.finished_us) {
            Some(next) => {
                insert_tasks(&tx, &next).await?;
                let st = tx
                    .prepare_cached("UPDATE workflows SET stage = $2, pending = $3 WHERE id = $1")
                    .await?;
                tx.execute(&st, &[&(t.wf as i64), &next[0].kind.as_str(), &(next.len() as i32)])
                    .await?;
                let body = json!({"done": t.kind.as_str(), "next": next[0].kind.as_str(), "tasks": next.len()});
                tx.execute(&ev, &[&(t.wf as i64), &"stage", &body]).await?;
                tx.commit().await?;
            }
            None => {
                let st = tx
                    .prepare_cached("UPDATE workflows SET status = 'done', finished_at = now() WHERE id = $1")
                    .await?;
                tx.execute(&st, &[&(t.wf as i64)]).await?;
                tx.execute(&ev, &[&(t.wf as i64), &"finished", &o.result]).await?;
                tx.commit().await?;
                let s = self.stats();
                s.workflow.record(now_us().saturating_sub(created_us as u64));
                s.workflows.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        Ok(())
    }

    async fn heartbeat(&self, w: usize, running: &[i64]) -> Result<()> {
        if running.is_empty() {
            return Ok(());
        }
        let c = self.pool.get().await?;
        let st = c
            .prepare_cached(
                "UPDATE tasks SET lease_until = now() + make_interval(secs => $3)
                 WHERE id = ANY($1) AND worker = $2 AND status = 'running'",
            )
            .await?;
        c.execute(&st, &[&running, &(w as i32), &(self.lease_s as f64)]).await?;
        Ok(())
    }

    async fn watch(&self, c: &Claimed, stats: &Stats) -> Result<()> {
        // a UI's poll: the rows after the last one seen, every 250 ms
        let mut next = 0i32;
        loop {
            let conn = self.watch_pool.get().await?;
            let st = conn
                .prepare_cached(
                    "SELECT seq, kind, body FROM session_events WHERE task_id = $1 AND seq >= $2 ORDER BY seq",
                )
                .await?;
            let rows = conn.query(&st, &[&c.handle, &next]).await?;
            drop(conn);
            for r in &rows {
                let body: Value = r.get(2);
                stats.watch.record(now_us().saturating_sub(body["ts_us"].as_u64().unwrap_or(0)));
                next = r.get::<_, i32>(0) + 1;
                if r.get::<_, &str>(1) == "session.finished" {
                    return Ok(());
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn storage(&self) -> Result<Value> {
        let c = self.pool.get().await?;
        c.batch_execute("CHECKPOINT").await?;
        let db: i64 = c.query_one("SELECT pg_database_size(current_database())", &[]).await?.get(0);
        let wal: i64 = c
            .query_one("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint", &[])
            .await?
            .get(0);
        let mut tables = serde_json::Map::new();
        for t in ["session_events", "tasks", "workflows", "workflow_events"] {
            let n: i64 = c
                .query_one(&format!("SELECT pg_total_relation_size('{t}')"), &[])
                .await?
                .get(0);
            tables.insert(t.into(), json!(n));
        }
        Ok(json!({"database_bytes": db, "wal_bytes_written": wal - self.wal_start.get().unwrap(),
                  "tables": tables}))
    }
}

impl Pg {
    /// Change data capture: one connection drains a logical replication slot (test_decoding)
    /// and hands each committed session event to its session's listener. No lock at commit,
    /// no read back: the WAL carries the row whole.
    async fn cdc(self: Arc<Self>, hub: Arc<Hub>) -> Result<()> {
        let (client, conn) = tokio_postgres::connect(&self.url, NoTls).await?;
        tokio::spawn(async move {
            if let Err(e) = conn.await {
                eprintln!("cdc connection: {e:#}");
            }
        });
        let _ = client.batch_execute("SELECT pg_drop_replication_slot('agentflow')").await;
        client
            .batch_execute("SELECT pg_create_logical_replication_slot('agentflow', 'test_decoding')")
            .await
            .context("logical decoding needs wal_level = logical")?;
        tokio::spawn(async move {
            let q = "SELECT data FROM pg_logical_slot_get_changes('agentflow', NULL, 20000, \
                     'skip-empty-xacts', '1', 'include-xids', '0')";
            loop {
                let rows = match client.query(q, &[]).await {
                    Ok(r) => r,
                    Err(e) => {
                        eprintln!("cdc: {e:#}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let mut n = 0;
                for r in &rows {
                    let line: &str = r.get(0);
                    let Some(rest) = line.strip_prefix("table public.session_events: INSERT: ") else { continue };
                    n += 1;
                    let field = |name: &str| -> Option<&str> {
                        let at = rest.find(name)? + name.len();
                        Some(rest[at..].split(' ').next().unwrap_or(""))
                    };
                    let (Some(task), Some(seq)) = (field("task_id[bigint]:"), field("seq[integer]:")) else { continue };
                    let finished = rest.contains("kind[text]:'session.finished'");
                    let ts = rest.find("\"ts_us\": ").and_then(|at| {
                        let d = &rest[at + 9..];
                        d[..d.find(|c: char| !c.is_ascii_digit()).unwrap_or(d.len())].parse::<u64>().ok()
                    });
                    hub.deliver(task, seq.parse().unwrap_or(0), ts.unwrap_or(0), finished);
                }
                if n == 0 && rows.len() < 20000 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        });
        Ok(())
    }

    /// The fan-out: one connection LISTENs to every session's notifications and hands each to
    /// its session's listener; an event too large for its notification is read from its row.
    async fn listener(self: Arc<Self>, hub: Arc<Hub>) -> Result<()> {
        use futures::StreamExt;
        let (client, mut conn) = tokio_postgres::connect(&self.url, NoTls).await?;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut msgs = futures::stream::poll_fn(move |cx| conn.poll_message(cx));
            while let Some(m) = msgs.next().await {
                match m {
                    Ok(tokio_postgres::AsyncMessage::Notification(n)) => {
                        let _ = tx.send(n);
                    }
                    Ok(_) => {}
                    Err(e) => return eprintln!("listener connection: {e:#}"),
                }
            }
            eprintln!("listener connection closed");
        });
        client.batch_execute("LISTEN session_events").await?;
        let me = self.clone();
        tokio::spawn(async move {
            let _client = client; // its connection lives as long as it does
            // a session whose large event is being read holds its later notifications back
            let mut held: HashMap<String, VecDeque<(u32, String)>> = HashMap::new();
            let (done_tx, mut done) = tokio::sync::mpsc::unbounded_channel::<(String, u32, String)>();
            let read = |task: String, seq: u32| {
                let (me, done_tx) = (me.clone(), done_tx.clone());
                me.stats().listen_fetched.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tokio::spawn(async move {
                    let task_id: i64 = task.parse().unwrap_or(0);
                    let row = async {
                        let c = me.watch_pool.get().await?;
                        let st = c.prepare_cached("SELECT body::text FROM session_events WHERE task_id = $1 AND seq = $2").await?;
                        anyhow::Ok(c.query_one(&st, &[&task_id, &(seq as i32)]).await?.get::<_, String>(0))
                    };
                    match row.await {
                        Ok(b) => { let _ = done_tx.send((task, seq, b)); }
                        Err(e) => eprintln!("listener read {task}/{seq}: {e:#}"),
                    }
                });
            };
            let hand = |task: &str, seq: u32, body: &str| {
                let (ts, fin) = head(body.as_bytes());
                hub.deliver(task, seq, ts, fin);
            };
            loop {
                tokio::select! {
                    n = rx.recv() => {
                        let Some(n) = n else { break };
                        let mut it = n.payload().splitn(3, '|');
                        let (Some(task), Some(seq), Some(body)) = (it.next(), it.next(), it.next()) else { continue };
                        let seq: u32 = seq.parse().unwrap_or(0);
                        if let Some(q) = held.get_mut(task) {
                            q.push_back((seq, body.to_string()));
                        } else if body.is_empty() {
                            held.insert(task.to_string(), VecDeque::new());
                            read(task.to_string(), seq);
                        } else {
                            hand(task, seq, body);
                        }
                    }
                    d = done.recv() => {
                        let Some((task, seq, body)) = d else { break };
                        hand(&task, seq, &body);
                        let q = held.get_mut(&task).unwrap();
                        loop {
                            match q.pop_front() {
                                None => { held.remove(&task); break }
                                Some((s, b)) if b.is_empty() => { read(task.clone(), s); break }
                                Some((s, b)) => hand(&task, s, &b),
                            }
                        }
                    }
                }
            }
        });
        Ok(())
    }
}

struct PgSession {
    pool: Pool,
    task: i64,
    stats: Arc<Stats>,
    notify: bool,
}

/// NOTIFY's payload limit is 8000 bytes: an event that fits travels in it whole, a larger one
/// as its key, and the listener reads it.
const INLINE: i32 = 7900;

#[async_trait::async_trait]
impl Session for PgSession {
    async fn append(&mut self, e: SessionEvent) -> Result<()> {
        let t0 = std::time::Instant::now();
        let c = self.pool.get().await?;
        if self.notify {
            // one statement, one commit: the row and its notification (delivered at commit)
            let st = c
                .prepare_cached(
                    "WITH e AS (INSERT INTO session_events (task_id, seq, kind, body)
                                VALUES ($1, $2, $3, $4::text::jsonb) RETURNING 1)
                     SELECT pg_notify('session_events', $1::text || '|' || $2::text || '|' ||
                            CASE WHEN octet_length($4::text) < $5 THEN $4::text ELSE '' END) FROM e",
                )
                .await?;
            c.execute(&st, &[&self.task, &(e.seq as i32), &e.kind, &e.json, &INLINE]).await?;
        } else {
            let st = c
                .prepare_cached("INSERT INTO session_events (task_id, seq, kind, body) VALUES ($1, $2, $3, $4::text::jsonb)")
                .await?;
            c.execute(&st, &[&self.task, &(e.seq as i32), &e.kind, &e.json]).await?;
        }
        self.stats.append.record(t0.elapsed().as_micros() as u64);
        Ok(())
    }

    async fn close(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}
