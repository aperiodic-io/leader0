//! The domain: a code-review workflow ("review this pull request, then fix what you found"),
//! the agents that run it and what they write to their session logs.
//!
//! The workflow, as review bots run it:
//!
//! ```text
//! plan (1, Opus) -> review (1 per changed file, Sonnet) -> triage (1, Opus)
//!     -> fix (1 per accepted finding, Sonnet; failed tests retried up to 3 attempts)
//!     -> verify (1, Haiku: CI and the summary comment)
//! ```
//!
//! The LLM is simulated: latencies, token counts and transcripts are drawn from distributions
//! shaped like production agent traces (time to first token plus output at a model's rate;
//! context that grows by each tool result; tool results that are real source code from a
//! corpus). Nothing here knows which backend stores it.

use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use rand_distr::{Distribution, LogNormal};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

pub const MAX_ATTEMPTS: u32 = 3;
/// At most this many findings are fixed per pull request (triage picks the worst).
pub const MAX_FIXES: usize = 6;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Hash)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Plan,
    Review,
    Triage,
    Fix,
    Verify,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Plan => "plan",
            Kind::Review => "review",
            Kind::Triage => "triage",
            Kind::Fix => "fix",
            Kind::Verify => "verify",
        }
    }
    pub fn stage(self) -> u8 {
        self as u8
    }
    pub fn model(self) -> Model {
        match self {
            Kind::Plan | Kind::Triage => Model::Opus,
            Kind::Review | Kind::Fix => Model::Sonnet,
            Kind::Verify => Model::Haiku,
        }
    }
    pub const ALL: [Kind; 5] = [
        Kind::Plan,
        Kind::Review,
        Kind::Triage,
        Kind::Fix,
        Kind::Verify,
    ];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub enum Model {
    Opus,
    Sonnet,
    Haiku,
}

impl Model {
    pub fn id(self) -> &'static str {
        match self {
            Model::Opus => "claude-opus-5-5",
            Model::Sonnet => "claude-sonnet-5-5",
            Model::Haiku => "claude-haiku-5-5",
        }
    }
    /// $ per million tokens: (input, output, cache read, cache write). Cache writes at 1.25x
    /// input (5-minute cache); Haiku's cache read assumed at 10% of input.
    pub fn price(self) -> (f64, f64, f64, f64) {
        match self {
            Model::Opus => (4.0, 20.0, 0.20, 5.0),
            Model::Sonnet => (2.0, 10.0, 0.10, 2.5),
            Model::Haiku => (0.10, 0.50, 0.01, 0.125),
        }
    }
    /// (time to first token s, output tokens/s)
    fn speed(self) -> (f64, f64) {
        match self {
            Model::Opus => (2.0, 55.0),
            Model::Sonnet => (1.2, 75.0),
            Model::Haiku => (0.5, 160.0),
        }
    }
}

/// Tokens an agent spent, by model.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct Tokens {
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
}

impl Tokens {
    pub fn add(&mut self, o: &Tokens) {
        self.input += o.input;
        self.output += o.output;
        self.cache_read += o.cache_read;
        self.cache_write += o.cache_write;
    }
    pub fn dollars(&self, m: Model) -> f64 {
        let (i, o, cr, cw) = m.price();
        (self.input as f64 * i
            + self.output as f64 * o
            + self.cache_read as f64 * cr
            + self.cache_write as f64 * cw)
            / 1e6
    }
}

/// A pull request to review: what the webhook that starts a workflow carries.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Pr {
    pub repo: String,
    pub number: u64,
    pub head: String,
    pub files: Vec<FileRef>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FileRef {
    pub path: String,
    pub added: u32,
    pub removed: u32,
}

/// One unit of work: one agent session.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Task {
    pub wf: u64,
    pub kind: Kind,
    pub index: u32,
    pub attempt: u32,
    pub input: Value,
    /// When the orchestrator dispatched it (µs since the epoch): dispatch-to-start latency.
    pub dispatched_us: u64,
}

impl Task {
    pub fn id(&self) -> String {
        format!("{}-{}-{}", self.wf, self.kind.as_str(), self.index)
    }
    /// The task's id with its attempt: a session, and the dedup id of its completion.
    pub fn attempt_id(&self) -> String {
        format!("{}-a{}", self.id(), self.attempt)
    }
    pub fn session(&self, tenant: &str) -> String {
        format!(
            "{tenant}/sessions/{}/{}-{}-a{}",
            self.wf,
            self.kind.as_str(),
            self.index,
            self.attempt
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Outcome {
    pub ok: bool,
    pub result: Value,
    pub tokens: Tokens,
    pub events: u32,
    pub bytes: u64,
    /// When the agent finished (µs since the epoch): the next task's handoff starts here.
    #[serde(default)]
    pub finished_us: u64,
}

pub fn now_us() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64
}

fn seed(s: &str) -> u64 {
    xxhash_rust::xxh3::xxh3_64(s.as_bytes())
}

/// A pull request drawn from what review bots see: 1 to ~40 files, most PRs small.
pub fn pr(wf: u64, corpus: &Corpus) -> Pr {
    let mut rng = SmallRng::seed_from_u64(wf ^ 0x5eed);
    let n = (LogNormal::new(1.9, 0.6).unwrap().sample(&mut rng) as usize).clamp(1, 40);
    let files = (0..n)
        .map(|_| FileRef {
            path: corpus.path(&mut rng).to_string(),
            added: rng.gen_range(1..400),
            removed: rng.gen_range(0..200),
        })
        .collect();
    Pr {
        repo: format!("acme/service-{}", wf % 97),
        number: 1000 + wf,
        head: format!("{:040x}", seed(&wf.to_string()) as u128 * 0x9e3779b97f4a7c15),
        files,
    }
}

/// The plan stage's single task.
pub fn initial_tasks(wf: u64, pr: &Pr) -> Vec<Task> {
    vec![Task {
        wf,
        kind: Kind::Plan,
        index: 0,
        attempt: 1,
        input: json!({ "pr": pr }),
        dispatched_us: now_us(),
    }]
}

/// The same task once more, after a failed attempt; None when its attempts are spent.
pub fn retry(task: &Task, outcome: &Outcome) -> Option<Task> {
    (!outcome.ok && task.attempt < MAX_ATTEMPTS).then(|| {
        let mut t = Task { attempt: task.attempt + 1, dispatched_us: now_us(), ..task.clone() };
        t.input["after_us"] = json!(outcome.finished_us);
        t
    })
}

/// The stage after `done` given its results (in task index order); None: the workflow is done.
/// `done_us`: when the stage's last agent finished (each next task's handoff starts there).
/// None also when the next stage has no task (a plan that failed every attempt): the
/// workflow ends there.
pub fn next_stage(wf: u64, pr: &Pr, done: Kind, results: &[Value], done_us: u64) -> Option<Vec<Task>> {
    next_stage_tasks(wf, pr, done, results, done_us).filter(|t| !t.is_empty())
}

fn next_stage_tasks(wf: u64, pr: &Pr, done: Kind, results: &[Value], done_us: u64) -> Option<Vec<Task>> {
    let task = |kind, index, mut input: Value| {
        input["after_us"] = json!(done_us);
        Task { wf, kind, index, attempt: 1, input, dispatched_us: now_us() }
    };
    match done {
        Kind::Plan => {
            let files = results[0]["shards"].as_array().cloned().unwrap_or_default();
            Some(
                (files.into_iter().enumerate())
                    .map(|(i, f)| task(Kind::Review, i as u32, json!({ "file": f, "repo": pr.repo })))
                    .collect(),
            )
        }
        Kind::Review => {
            let findings: Vec<Value> = (results.iter())
                .flat_map(|r| r["findings"].as_array().cloned().unwrap_or_default())
                .collect();
            Some(vec![task(Kind::Triage, 0, json!({ "findings": findings }))])
        }
        Kind::Triage => {
            let accepted = results[0]["accepted"].as_array().cloned().unwrap_or_default();
            if accepted.is_empty() {
                return Some(vec![task(Kind::Verify, 0, json!({ "fixes": [] }))]);
            }
            Some(
                (accepted.into_iter().enumerate())
                    .map(|(i, f)| task(Kind::Fix, i as u32, json!({ "finding": f, "repo": pr.repo })))
                    .collect(),
            )
        }
        Kind::Fix => Some(vec![task(Kind::Verify, 0, json!({ "fixes": results }))]),
        Kind::Verify => None,
    }
}

/// Source text the simulated tools return (real code: compresses as real code does).
pub struct Corpus {
    text: String,
    lines: Vec<usize>,
    paths: Vec<String>,
}

impl Corpus {
    pub fn load(dir: &std::path::Path) -> anyhow::Result<Arc<Corpus>> {
        let mut text = String::new();
        let mut paths = vec![];
        let mut stack = vec![dir.to_path_buf()];
        while let Some(d) = stack.pop() {
            for e in std::fs::read_dir(&d)? {
                let p = e?.path();
                if p.is_dir() {
                    stack.push(p);
                } else if p.extension().is_some_and(|x| x == "rs" || x == "go" || x == "py") {
                    if let Ok(s) = std::fs::read_to_string(&p) {
                        paths.push(p.strip_prefix(dir).unwrap_or(&p).display().to_string());
                        text.push_str(&s);
                    }
                }
                if text.len() > 24 << 20 {
                    break;
                }
            }
        }
        anyhow::ensure!(text.len() > 100_000, "corpus at {} too small", dir.display());
        let lines = std::iter::once(0)
            .chain(text.match_indices('\n').map(|(i, _)| i + 1))
            .collect();
        Ok(Arc::new(Corpus { text, lines, paths }))
    }

    pub fn path(&self, rng: &mut impl Rng) -> &str {
        &self.paths[rng.gen_range(0..self.paths.len())]
    }

    /// About `bytes` of source, starting at a line.
    pub fn slice(&self, rng: &mut impl Rng, bytes: usize) -> &str {
        let start = self.lines[rng.gen_range(0..self.lines.len() - 1)];
        let end = (start + bytes).min(self.text.len());
        let end = (start..=end).rev().find(|&i| self.text.is_char_boundary(i)).unwrap();
        &self.text[start..end]
    }
}

/// How agents are simulated.
#[derive(Clone, Debug)]
pub struct SimConfig {
    /// LLM and tool latencies are multiplied by this: 0 for the throughput benchmark (the
    /// backend is the only wait), 1 for wall-clock-realistic sessions.
    pub time_scale: f64,
    /// Each llm.request event carries the whole conversation, as frameworks that checkpoint
    /// the full state each step do; otherwise only what is new since the last request.
    pub full_context: bool,
    pub tenant: String,
}

/// An event an agent appends to its session log.
pub struct SessionEvent {
    pub seq: u32,
    pub kind: &'static str,
    /// The event as JSON (its `kind` and `ts_us` included).
    pub json: String,
}

/// Where an agent writes its transcript. Each append is durable before the agent goes on.
#[async_trait::async_trait]
pub trait Session: Send {
    async fn append(&mut self, e: SessionEvent) -> anyhow::Result<()>;
    async fn close(self: Box<Self>) -> anyhow::Result<()>;
}

const RULES: &[(&str, &str, u8)] = &[
    ("unwrap-on-fallible-io", "`unwrap()` on a fallible I/O call panics the worker on a transient error", 3),
    ("lock-held-across-await", "a mutex guard is held across an `.await`: other tasks stall behind it", 3),
    ("unbounded-channel", "an unbounded channel between producer and consumer: memory grows with backlog", 2),
    ("missing-fsync", "the file is renamed into place without an fsync of its directory", 3),
    ("integer-overflow", "`as u32` truncates lengths above 4 GiB silently", 2),
    ("error-swallowed", "the error is logged and dropped; the caller sees success", 2),
    ("missing-test", "the new branch has no test that fails without it", 1),
    ("quadratic-loop", "`Vec::contains` inside the loop makes this O(n^2) in the stream count", 2),
    ("toctou", "the existence check and the open race with a concurrent delete", 3),
    ("naming", "the name says `bytes` but the value counts events", 1),
    ("sql-injection", "the stream name is interpolated into SQL without a bind parameter", 4),
    ("timeout-missing", "the RPC has no deadline: a hung peer hangs the caller forever", 3),
];

struct Convo {
    model: Model,
    context: u64,
    cached: u64,
    tokens: Tokens,
    seq: u32,
    events: u32,
    bytes: u64,
    history: Vec<Value>,
}

impl Convo {
    async fn emit(&mut self, s: &mut dyn Session, kind: &'static str, mut body: Value) -> anyhow::Result<()> {
        body["ts_us"] = json!(now_us());
        body["kind"] = json!(kind);
        let json = body.to_string();
        self.bytes += json.len() as u64;
        s.append(SessionEvent { seq: self.seq, kind, json }).await?;
        self.seq += 1;
        self.events += 1;
        Ok(())
    }

    /// One LLM call: the request, the wait, the response. `out` is the assistant content.
    async fn llm(
        &mut self,
        s: &mut dyn Session,
        cfg: &SimConfig,
        rng: &mut SmallRng,
        new_messages: Vec<Value>,
        out: Value,
    ) -> anyhow::Result<()> {
        let new_tokens: u64 = new_messages.iter().map(|m| m.to_string().len() as u64 / 4).sum();
        self.context += new_tokens;
        let input = self.context;
        let cache_read = self.cached.min(input);
        let usage = Tokens {
            input: 0,
            output: 0,
            cache_read,
            cache_write: input - cache_read,
        };
        self.tokens.add(&usage);
        let messages = match cfg.full_context {
            true => {
                self.history.extend(new_messages);
                Value::Array(self.history.clone())
            }
            false => Value::Array(new_messages),
        };
        let req = json!({
            "model": self.model.id(), "max_tokens": 16000,
            "thinking": {"type": "adaptive"}, "output_config": {"effort": "medium"},
            "context_tokens": input, "messages": messages,
        });
        self.emit(s, "llm.request", req).await?;
        let out_tokens = (out.to_string().len() as u64 / 4).max(40)
            + rng.gen_range(50..400); // thinking
        let (ttft, rate) = self.model.speed();
        let secs = (ttft * LogNormal::new(0.0, 0.35).unwrap().sample(rng)) + out_tokens as f64 / rate;
        sleep(cfg, secs).await;
        self.tokens.output += out_tokens;
        self.context += out_tokens;
        self.cached = self.context;
        let resp = json!({
            "id": format!("msg_{:024x}", rng.r#gen::<u128>() >> 32), "model": self.model.id(),
            "stop_reason": if out.get("tool_use").is_some() { "tool_use" } else { "end_turn" },
            "usage": {"input_tokens": usage.cache_write, "cache_read_input_tokens": cache_read,
                       "output_tokens": out_tokens},
            "latency_ms": (secs * 1000.0) as u64,
            "content": out,
        });
        if cfg.full_context {
            self.history.push(json!({"role": "assistant", "content": resp["content"].clone()}));
        }
        self.emit(s, "llm.response", resp).await
    }

    async fn tool(
        &mut self,
        s: &mut dyn Session,
        cfg: &SimConfig,
        name: &str,
        output: String,
        secs: f64,
        is_error: bool,
    ) -> anyhow::Result<Value> {
        sleep(cfg, secs).await;
        let msg = json!({"role": "user", "content": [{"type": "tool_result", "tool": name,
            "is_error": is_error, "content": output}]});
        let body = json!({"tool": name, "duration_ms": (secs * 1000.0) as u64,
            "is_error": is_error, "output": output});
        self.emit(s, "tool.result", body).await?;
        Ok(msg)
    }
}

async fn sleep(cfg: &SimConfig, secs: f64) {
    if cfg.time_scale > 0.0 {
        tokio::time::sleep(Duration::from_secs_f64(secs * cfg.time_scale)).await;
    }
}

fn tool_use(name: &str, input: Value, text: &str) -> Value {
    json!({"text": text, "tool_use": {"name": name, "input": input}})
}

/// Runs one agent session to its outcome, writing its transcript to `s`.
pub async fn run_agent(
    task: &Task,
    s: &mut dyn Session,
    cfg: &SimConfig,
    corpus: &Corpus,
) -> anyhow::Result<Outcome> {
    let mut rng = SmallRng::seed_from_u64(seed(&task.attempt_id()));
    let model = task.kind.model();
    let system = format!(
        "You are the {} agent of acme's code-review platform. Follow the repository's \
         CONTRIBUTING.md. Cite file:line for every claim. Tools: get_pr_diff, read_file, grep, \
         apply_patch, run_tests, run_ci, post_comment.\n{}",
        task.kind.as_str(),
        corpus.slice(&mut rng, 2400)
    );
    let mut c = Convo {
        model,
        context: system.len() as u64 / 4,
        cached: 0,
        tokens: Tokens::default(),
        seq: 0,
        events: 0,
        bytes: 0,
        history: vec![],
    };
    c.emit(s, "session.started", json!({
        "task": task.attempt_id(), "kind": task.kind.as_str(), "model": model.id(),
        "attempt": task.attempt, "system": system, "input": task.input,
    }))
    .await?;
    let user = json!({"role": "user", "content": task.input.to_string()});
    let (ok, result) = match task.kind {
        Kind::Plan => {
            c.llm(s, cfg, &mut rng, vec![user], tool_use("get_pr_diff", json!({}), "Reading the diff.")).await?;
            let files = task.input["pr"]["files"].as_array().cloned().unwrap_or_default();
            let diff: String = (0..files.len().min(12)).map(|_| corpus.slice(&mut rng, 900)).collect();
            let m = c.tool(s, cfg, "get_pr_diff", diff, 0.3, false).await?;
            let shards: Vec<Value> = files.iter().map(|f| f["path"].clone()).collect();
            let out = json!({"text": format!("{} files; one reviewer each.", shards.len()), "shards": shards});
            c.llm(s, cfg, &mut rng, vec![m], out.clone()).await?;
            (true, json!({"shards": out["shards"]}))
        }
        Kind::Review => {
            let file = task.input["file"].as_str().unwrap_or("src/lib.rs").to_string();
            let turns = rng.gen_range(2..6);
            let mut msgs = vec![user];
            for t in 0..turns {
                let (name, input, secs, bytes) = match t % 3 {
                    0 => ("read_file", json!({"path": file}), 0.02, rng.gen_range(2000..7000)),
                    1 => ("grep", json!({"pattern": "fn |unwrap|await"}), 0.15, rng.gen_range(400..2000)),
                    _ => ("read_file", json!({"path": corpus.path(&mut rng)}), 0.02, rng.gen_range(1500..5000)),
                };
                let text = format!("Checking {name} for {file}.");
                c.llm(s, cfg, &mut rng, std::mem::take(&mut msgs), tool_use(name, input, &text)).await?;
                let out = corpus.slice(&mut rng, bytes).to_string();
                msgs.push(c.tool(s, cfg, name, out, secs, false).await?);
            }
            let n = [0, 0, 1, 1, 1, 2, 3][rng.gen_range(0..7)];
            let findings: Vec<Value> = (0..n)
                .map(|_| {
                    let (rule, why, sev) = RULES[rng.gen_range(0..RULES.len())];
                    json!({"file": file, "line": rng.gen_range(1..900), "rule": rule,
                           "severity": sev, "message": why})
                })
                .collect();
            let out = json!({"text": format!("{} findings in {file}.", findings.len()), "findings": findings});
            c.llm(s, cfg, &mut rng, msgs, out.clone()).await?;
            (true, json!({"file": file, "findings": out["findings"]}))
        }
        Kind::Triage => {
            let mut all = task.input["findings"].as_array().cloned().unwrap_or_default();
            all.sort_by_key(|f| std::cmp::Reverse(f["severity"].as_u64().unwrap_or(0)));
            let accepted: Vec<Value> = (all.into_iter())
                .filter(|f| f["severity"].as_u64().unwrap_or(0) >= 2)
                .take(MAX_FIXES)
                .collect();
            let out = json!({"text": format!("Fixing {} findings; the rest are notes.", accepted.len()),
                             "accepted": accepted});
            c.llm(s, cfg, &mut rng, vec![user], out.clone()).await?;
            (true, json!({"accepted": out["accepted"]}))
        }
        Kind::Fix => {
            let f = &task.input["finding"];
            let path = f["file"].as_str().unwrap_or("src/lib.rs").to_string();
            let mut msgs = vec![user];
            c.llm(s, cfg, &mut rng, std::mem::take(&mut msgs),
                  tool_use("read_file", json!({"path": path}), "Reading the code around the finding.")).await?;
            let src = { let n = rng.gen_range(2500..8000); corpus.slice(&mut rng, n) }.to_string();
            msgs.push(c.tool(s, cfg, "read_file", src, 0.02, false).await?);
            let edits = rng.gen_range(1..3);
            let fail_p = if task.attempt == 1 { 0.18 } else { 0.08 };
            let fails = rng.gen_bool(fail_p);
            for _ in 0..edits {
                let patch = format!("--- a/{path}\n+++ b/{path}\n{}", { let n = rng.gen_range(300..1800); corpus.slice(&mut rng, n) });
                c.llm(s, cfg, &mut rng, std::mem::take(&mut msgs),
                      tool_use("apply_patch", json!({"patch": patch}), "Applying the fix.")).await?;
                msgs.push(c.tool(s, cfg, "apply_patch", "patch applied".into(), 0.05, false).await?);
            }
            c.llm(s, cfg, &mut rng, std::mem::take(&mut msgs),
                  tool_use("run_tests", json!({"filter": path}), "Running the tests.")).await?;
            let log = { let n = rng.gen_range(1000..6000); corpus.slice(&mut rng, n) }.to_string();
            let secs = LogNormal::new(1.5, 0.6).unwrap().sample(&mut rng);
            msgs.push(c.tool(s, cfg, "run_tests", log, secs, fails).await?);
            let out = json!({"text": if fails { "Tests fail; giving up this attempt." } else { "Fixed; tests pass." },
                             "fixed": !fails, "rule": f["rule"], "file": path});
            c.llm(s, cfg, &mut rng, msgs, out).await?;
            (!fails, json!({"rule": f["rule"], "file": path, "fixed": !fails, "attempt": task.attempt}))
        }
        Kind::Verify => {
            c.llm(s, cfg, &mut rng, vec![user], tool_use("run_ci", json!({}), "Running CI.")).await?;
            let log = corpus.slice(&mut rng, 2500).to_string();
            let secs = LogNormal::new(2.5, 0.4).unwrap().sample(&mut rng);
            let m = c.tool(s, cfg, "run_ci", log, secs, false).await?;
            let fixes = task.input["fixes"].as_array().map_or(0, |a| a.len());
            let body = format!("Reviewed by acme-bot: {fixes} fixes pushed, CI green.");
            c.llm(s, cfg, &mut rng, vec![m], tool_use("post_comment", json!({"body": body}), "Posting.")).await?;
            let m = c.tool(s, cfg, "post_comment", "{\"id\": 1}".into(), 0.2, false).await?;
            c.llm(s, cfg, &mut rng, vec![m], json!({"text": "Done."})).await?;
            (true, json!({"ci": "pass", "fixes": fixes}))
        }
    };
    c.emit(s, "session.finished", json!({"ok": ok, "result": result, "usage": c.tokens})).await?;
    Ok(Outcome { ok, result, tokens: c.tokens, events: c.events, bytes: c.bytes, finished_us: now_us() })
}
