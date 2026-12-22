//! The Jepsen suite's client: one request a line on stdin, one answer a line on stdout, both
//! JSON (jepsen/README.md, "The client"). Each answer's `type` is the SDK's own classification
//! of the operation, which the Clojure client copies into the history as is:
//!
//! - `ok`: acknowledged (an append durable on its copies, an owner's append on a majority);
//! - `fail`: certainly not applied, and never read (`Error::append_refused`: nothing of the
//!   batch is stored, or what was lies past its gap; an owner's `Refused`; a read or a
//!   position's lookup, which change nothing);
//! - `info`: indeterminate (`Error::outcome_unknown`, an earlier change's "not sent again";
//!   `Error::still_in_flight` past the operation's deadline; an owner's append that did not
//!   settle; any error the SDK does not classify, and every timeout of a write).
//!
//! One request at a time: a Jepsen worker is sequential, and so a producer here has at most one
//! batch in flight, whose outcome is the answer's. A write that times out drops its producer
//! (its tasks abort): the next write of the writer is a new epoch, and nothing of the old one is
//! sent again by this process.

use anyhow::{Context, Result, bail};
use leader0_client::{Client, Cursor, Error, Producer, Start, owned::Owner};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

struct Sidecar {
    client: Option<Client>,
    producers: HashMap<(String, String), Producer>,
    owners: HashMap<String, Owner>,
    consumers: HashMap<(String, String), leader0_client::Consumer>,
    deadline: Duration,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut s = Sidecar {
        client: None,
        producers: HashMap::new(),
        owners: HashMap::new(),
        consumers: HashMap::new(),
        deadline: Duration::from_secs(10),
    };
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut out = tokio::io::stdout();
    while let Some(line) = lines.next_line().await? {
        let answer = match serde_json::from_str::<Value>(&line) {
            Ok(req) => s.serve(&req).await,
            Err(e) => json!({"type": "fail", "error": "bad-request", "msg": e.to_string()}),
        };
        out.write_all(format!("{answer}\n").as_bytes()).await?;
        out.flush().await?;
    }
    Ok(())
}

/// The one clock the sidecar reads (the repository's clippy.toml refuses the others): an
/// operation's deadline.
#[allow(clippy::disallowed_methods)]
fn now() -> tokio::time::Instant {
    tokio::time::Instant::now()
}

fn str_of<'a>(req: &'a Value, k: &str) -> Result<&'a str> {
    req.get(k)
        .and_then(Value::as_str)
        .with_context(|| format!("no {k}"))
}

fn u64_of(req: &Value, k: &str) -> Result<u64> {
    req.get(k)
        .and_then(Value::as_u64)
        .with_context(|| format!("no {k}"))
}

/// An event to send: (time in µs, dedup id, payload).
type Ev = (u64, Vec<u8>, Vec<u8>);

/// The events of a request: `[{"t": µs, "id": dedup id or null, "v": payload}]`.
fn events_of(req: &Value) -> Result<Vec<Ev>> {
    let evs = req
        .get("events")
        .and_then(Value::as_array)
        .context("no events")?;
    evs.iter()
        .map(|e| {
            let t = e.get("t").and_then(Value::as_u64).context("no t")?;
            let id = e.get("id").and_then(Value::as_str).unwrap_or("");
            let v = e.get("v").and_then(Value::as_str).context("no v")?;
            Ok((t, id.as_bytes().to_vec(), v.as_bytes().to_vec()))
        })
        .collect()
}

/// A cursor as JSON: `{"<writer>/<epoch>": next seq}`.
fn cursor_json(c: &Cursor) -> Value {
    let m: serde_json::Map<String, Value> = c
        .iter()
        .map(|(l, s)| (format!("{}/{}", l.writer, l.epoch), json!(s)))
        .collect();
    Value::Object(m)
}

/// The SDK's classification of a producer's failed `sync` (README "When an append fails").
fn append_error(e: &Error) -> Value {
    let msg = format!("{e:#}");
    if e.append_refused() {
        json!({"type": "fail", "error": "refused", "msg": msg})
    } else if e.outcome_unknown() {
        json!({"type": "info", "error": "outcome-unknown", "msg": msg})
    } else if e.still_in_flight() {
        json!({"type": "info", "error": "still-in-flight", "msg": msg})
    } else {
        // (nothing else settles a batch: a panicked task, an old protocol; unknown either way)
        json!({"type": "info", "error": "unclassified", "msg": msg})
    }
}

/// An owner's error: refused (fenced, deleted, malformed) changed nothing a reader reads;
/// anything else may have.
fn owner_error(e: &Error) -> Value {
    let msg = format!("{e:#}");
    match e.refused() {
        Some(r) => {
            json!({"type": "fail", "error": "owner-refused", "refused": r.to_string(), "msg": msg})
        }
        None => json!({"type": "info", "error": "owner-unknown", "msg": msg}),
    }
}

impl Sidecar {
    fn client(&self) -> Result<&Client> {
        self.client.as_ref().context("not connected")
    }

    async fn serve(&mut self, req: &Value) -> Value {
        let op = req.get("op").and_then(Value::as_str).unwrap_or("");
        let r = match op {
            "connect" => self.connect(req),
            "append" => self.append(req, false).await,
            "replay" => self.append(req, true).await,
            "read" => self.read(req).await,
            "end" => self.end(req).await,
            "nodes" => self.nodes(req).await,
            "snapshot" => self.snapshot(req).await,
            "own" => self.own(req).await,
            "owned-append" => self.owned_append(req).await,
            "consume" => self.consume(req).await,
            "commit" => self.commit(req).await,
            "reopen" => self.reopen(req).await,
            _ => Err(anyhow::anyhow!("unknown op {op:?}")),
        };
        // (a request this process could not even start: nothing was sent)
        r.unwrap_or_else(
            |e| json!({"type": "fail", "error": "bad-request", "msg": format!("{e:#}")}),
        )
    }

    fn connect(&mut self, req: &Value) -> Result<Value> {
        let nodes: Vec<String> = req
            .get("nodes")
            .and_then(Value::as_array)
            .context("no nodes")?
            .iter()
            .filter_map(|n| n.as_str().map(String::from))
            .collect();
        let token = str_of(req, "token")?;
        let rpc = Duration::from_millis(
            req.get("rpc_timeout_ms")
                .and_then(Value::as_u64)
                .unwrap_or(1000),
        );
        let mut c = Client::connect_with_timeout(&nodes, token, rpc)?;
        self.deadline = Duration::from_millis(u64_of(req, "deadline_ms").unwrap_or(10_000));
        // (the SDK's append deadline below the operation's, so a batch is told still in flight
        // and re-synced within it rather than cut off with no answer)
        c.set_append_deadline(self.deadline.mul_f32(0.6))?;
        self.client = Some(c);
        Ok(json!({"type": "ok"}))
    }

    /// An append (`replay`: a byte-identical resend of a batch at the identity the request
    /// names, `producer_at`), as one batch, and its outcome.
    async fn append(&mut self, req: &Value, replay: bool) -> Result<Value> {
        let (stream, writer) = (
            str_of(req, "stream")?.to_string(),
            str_of(req, "writer")?.to_string(),
        );
        let events = events_of(req)?;
        let client = self.client()?.clone();
        let key = (stream.clone(), writer.clone());
        let mut p = match replay {
            true => {
                client.producer_at(&stream, &writer, u64_of(req, "epoch")?, u64_of(req, "seq")?)
            }
            false => match self.producers.remove(&key) {
                Some(p) => p,
                None => client.producer(&stream, &writer),
            },
        };
        let (log, seq) = p.position();
        let (epoch, seq) = (log.epoch, seq);
        for (t, id, v) in &events {
            p.send(*t, id, v);
        }
        let stop = now() + self.deadline;
        let answer = loop {
            match tokio::time::timeout_at(stop, p.sync()).await {
                Ok(Ok(())) => break json!({"type": "ok", "epoch": epoch, "seq": seq}),
                // (sent again in its place: wait again, within the operation's deadline)
                Ok(Err(e)) if e.still_in_flight() && now() < stop => continue,
                Ok(Err(e)) => {
                    let mut a = append_error(&e);
                    a["epoch"] = json!(epoch);
                    a["seq"] = json!(seq);
                    if e.still_in_flight() {
                        drop(p); // (its outcome stays unknown: nothing more of it from here)
                        return Ok(a);
                    }
                    break a;
                }
                Err(_) => {
                    drop(p);
                    return Ok(
                        json!({"type": "info", "error": "timeout", "epoch": epoch, "seq": seq}),
                    );
                }
            }
        };
        if !replay {
            self.producers.insert(key, p);
        }
        Ok(answer)
    }

    /// Every event of the stream from its start, in read order, as one consumer reads them
    /// (`dedup`: false leaves the consumer's own dedup window out: what the nodes store).
    async fn read(&mut self, req: &Value) -> Result<Value> {
        let stream = str_of(req, "stream")?;
        let mut c = self.client()?.consumer_at(stream, Cursor::new());
        if req.get("dedup").and_then(Value::as_bool) == Some(false) {
            c.set_dedup_max_entries(0);
        }
        let read = async {
            let mut evs = vec![];
            loop {
                let got = c.poll(1 << 20).await?;
                if got.is_empty() {
                    return Ok::<_, Error>(evs);
                }
                evs.extend(got.into_iter().map(|e| {
                    json!([
                        e.writer,
                        e.epoch,
                        e.seq,
                        e.event_time_us,
                        String::from_utf8_lossy(&e.payload)
                    ])
                }));
            }
        };
        Ok(match tokio::time::timeout(self.deadline, read).await {
            Ok(Ok(evs)) => json!({"type": "ok", "events": evs}),
            Ok(Err(e)) => json!({"type": "fail", "error": "read", "msg": format!("{e:#}")}),
            Err(_) => json!({"type": "fail", "error": "timeout"}),
        })
    }

    async fn end(&mut self, req: &Value) -> Result<Value> {
        let stream = str_of(req, "stream")?;
        let client = self.client()?;
        Ok(
            match tokio::time::timeout(self.deadline, client.end(stream)).await {
                Ok(Ok(c)) => json!({"type": "ok", "cursor": cursor_json(&c)}),
                Ok(Err(e)) => json!({"type": "fail", "error": "end", "msg": format!("{e:#}")}),
                Err(_) => json!({"type": "fail", "error": "timeout"}),
            },
        )
    }

    /// The stream's nodes, in its order (the first is its home: where producers send).
    async fn nodes(&mut self, req: &Value) -> Result<Value> {
        let stream = str_of(req, "stream")?;
        let mc = self.client()?.mesh().clone();
        Ok(
            match tokio::time::timeout(self.deadline, mc.nodes_of(stream, 0)).await {
                Ok(Ok(ns)) => {
                    json!({"type": "ok", "nodes": ns.iter().map(|n| n.0).collect::<Vec<_>>()})
                }
                Ok(Err(e)) => json!({"type": "fail", "error": "nodes", "msg": format!("{e:#}")}),
                Err(_) => json!({"type": "fail", "error": "timeout"}),
            },
        )
    }

    /// The event-time snapshot read of a stream on node `node` (`Control::Read`, what
    /// `leader0-node read` asks): its events as the node orders them.
    async fn snapshot(&mut self, req: &Value) -> Result<Value> {
        let (stream, node) = (str_of(req, "stream")?, u64_of(req, "node")? as usize);
        let q = leader0_wire::proto::Control::Read {
            stream: stream.into(),
            from_time_us: 0,
            limit: u32::MAX,
        };
        let mc = self.client()?.mesh().clone();
        Ok(
            match tokio::time::timeout(self.deadline, mc.control(node, &q)).await {
                Ok(Ok(r)) => {
                    let r = serde_json::to_value(&r)?;
                    let evs: Vec<Value> = (r.get("events").and_then(Value::as_array).cloned())
                        .unwrap_or_default()
                        .iter()
                        .map(|e| {
                            json!([
                                e["writer"],
                                e["epoch"],
                                e["seq"],
                                e["event_time_us"],
                                e["payload"]
                            ])
                        })
                        .collect();
                    json!({"type": "ok", "events": evs, "answer": if evs.is_empty() { r } else { Value::Null }})
                }
                Ok(Err(e)) => json!({"type": "fail", "error": "snapshot", "msg": format!("{e:#}")}),
                Err(_) => json!({"type": "fail", "error": "timeout"}),
            },
        )
    }

    /// Takes an owned stream over (`Client::own`): its epoch and log length.
    async fn own(&mut self, req: &Value) -> Result<Value> {
        let stream = str_of(req, "stream")?.to_string();
        self.owners.remove(&stream);
        let client = self.client()?.clone();
        Ok(
            match tokio::time::timeout(self.deadline, client.own(&stream)).await {
                Ok(Ok(o)) => {
                    let a = json!({"type": "ok", "epoch": o.epoch(), "len": o.len()});
                    self.owners.insert(stream, o);
                    a
                }
                Ok(Err(e)) => owner_error(&e),
                Err(_) => json!({"type": "info", "error": "timeout"}),
            },
        )
    }

    async fn owned_append(&mut self, req: &Value) -> Result<Value> {
        let stream = str_of(req, "stream")?.to_string();
        let events = events_of(req)?;
        let Some(mut o) = self.owners.remove(&stream) else {
            bail!("no owner of {stream}: own it first");
        };
        let epoch = o.epoch();
        let evs: Vec<(u64, &[u8])> = events.iter().map(|(t, _, v)| (*t, v.as_slice())).collect();
        let answer = match tokio::time::timeout(self.deadline, o.append(&evs)).await {
            Ok(Ok(seq)) => json!({"type": "ok", "epoch": epoch, "seq": seq}),
            Ok(Err(e)) => {
                let mut a = owner_error(&e);
                a["epoch"] = json!(epoch);
                a
            }
            Err(_) => json!({"type": "info", "error": "timeout", "epoch": epoch}),
        };
        // (refused or unknown: this owner appends nothing more; the next takes over again)
        if answer["type"] == "ok" {
            self.owners.insert(stream, o);
        }
        Ok(answer)
    }

    /// One poll of the group's consumer (opened from its committed position the first time).
    async fn consume(&mut self, req: &Value) -> Result<Value> {
        let key = (
            str_of(req, "stream")?.to_string(),
            str_of(req, "group")?.to_string(),
        );
        // (a consumer opened here, from the group's committed position, is a reopen: its
        // cursor is told, so the checker sees where it resumed)
        let (mut c, reopened) = match self.consumers.remove(&key) {
            Some(c) => (c, None),
            None => match self.open(&key).await? {
                Ok(c) => {
                    let at = cursor_json(c.cursor());
                    (c, Some(at))
                }
                Err(a) => return Ok(a),
            },
        };
        let r = tokio::time::timeout(self.deadline, c.poll(1 << 16)).await;
        Ok(match r {
            Ok(Ok(evs)) => {
                let evs: Vec<Value> = evs
                    .iter()
                    .map(|e| {
                        json!([
                            e.writer,
                            e.epoch,
                            e.seq,
                            e.event_time_us,
                            String::from_utf8_lossy(&e.payload)
                        ])
                    })
                    .collect();
                let mut a = json!({"type": "ok", "events": evs, "cursor": cursor_json(c.cursor())});
                if let Some(at) = reopened {
                    a["reopened"] = at;
                }
                self.consumers.insert(key, c);
                a
            }
            Ok(Err(e)) => json!({"type": "fail", "error": "poll", "msg": format!("{e:#}")}),
            Err(_) => json!({"type": "fail", "error": "timeout"}),
        })
    }

    async fn open(
        &self,
        (stream, group): &(String, String),
    ) -> Result<Result<leader0_client::Consumer, Value>> {
        let start = Start::Committed {
            or: Box::new(Start::Beginning),
        };
        let client = self.client()?;
        Ok(
            match tokio::time::timeout(self.deadline, client.consumer(stream, group, start)).await {
                Ok(Ok(c)) => Ok(c),
                Ok(Err(e)) => {
                    Err(json!({"type": "fail", "error": "open", "msg": format!("{e:#}")}))
                }
                Err(_) => Err(json!({"type": "fail", "error": "timeout"})),
            },
        )
    }

    /// Commits the group's consumer's position: the cursor committed.
    async fn commit(&mut self, req: &Value) -> Result<Value> {
        let key = (
            str_of(req, "stream")?.to_string(),
            str_of(req, "group")?.to_string(),
        );
        let Some(c) = self.consumers.get(&key) else {
            return Ok(json!({"type": "fail", "error": "no-consumer"}));
        };
        let cursor = cursor_json(c.cursor());
        Ok(
            match tokio::time::timeout(self.deadline, c.commit()).await {
                Ok(Ok(())) => json!({"type": "ok", "cursor": cursor}),
                Ok(Err(e)) => {
                    json!({"type": "info", "error": "commit", "msg": format!("{e:#}"), "cursor": cursor})
                }
                Err(_) => json!({"type": "info", "error": "timeout", "cursor": cursor}),
            },
        )
    }

    /// Drops the group's consumer and opens it again from its committed position: where it
    /// resumes.
    async fn reopen(&mut self, req: &Value) -> Result<Value> {
        let key = (
            str_of(req, "stream")?.to_string(),
            str_of(req, "group")?.to_string(),
        );
        self.consumers.remove(&key);
        Ok(match self.open(&key).await? {
            Ok(c) => {
                let a = json!({"type": "ok", "cursor": cursor_json(c.cursor())});
                self.consumers.insert(key, c);
                a
            }
            Err(a) => a,
        })
    }
}
