//! The agents' export (`Traces`, a `leader0_node::export::Ext`): the events the gateway stores
//! encoded, decoded (`Readers`), and kind `otel_traces`, OpenTelemetry spans as the gateway
//! stores them, two tables a scope (E5): `spans` (partitioned by `service_name` and the hour, a
//! span's fields as columns, its messages as the hashes of each, sorted by conversation and
//! start, Bloom filters on `trace_id` and `conversation_id`) and `messages` (each distinct
//! message once a topic and day). Its logic is in free functions; `Traces` names them.

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use leader0_node::addon::Addon;
use leader0_node::export::{
    Action, Add, Column, ExportConfig, ExportKind, Exporter, File, KeyConfig, Kind, Layout,
    Message, Part, Remove, Row, Source, State, Table, Val, encode, un_uri, unreadable, uri,
};
use leader0_node::node::{LocalNode, StreamConfig};
use leader0_node::obj::Bucket;
use leader0_node::proto::{Batch, Event, LogId};
use leader0_wire_agents::extents::Readers;
use object_store::PutMode;
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

/// The kind's name in `export.kind`.
pub const KIND: &str = "otel_traces";

pub const DAY_MS: u64 = 86_400_000;

/// The agents' export.
#[derive(Default)]
pub struct Traces;

/// What it keeps of a scope: each stream's reader of encoded events, and, with two tables a
/// scope, the messages table's root and table, and what it holds.
#[derive(Default)]
pub struct Scope {
    pub readers: HashMap<String, Readers>,
    pub mprefix: Path,
    pub mtable: Option<Table>,
    /// The hashes of each messages file read, by its partition, with when the partition was
    /// last written: the messages a partition holds (`known`).
    /// Limitation: 16 B a distinct message of each partition written within a day; one let go
    /// (unwritten for a day) is read again from its files when next written to
    pub known: BTreeMap<Part, (u64, HashMap<String, HashSet<u128>>)>,
    /// The topics of the spans a commit writes (`commit`, for `put`).
    topics: BTreeSet<String>,
}

type X = Exporter<Traces>;
type St = State<Traces>;

impl leader0_node::export::Ext for Traces {
    type Scope = Scope;
    fn preset(cfg: &mut ExportConfig, kind: &str) -> Result<()> {
        preset(cfg, kind)
    }
    fn fits(cfg: &ExportConfig, table: &Table) -> Result<()> {
        fits(cfg, table)
    }
    #[inline]
    fn take(name: &str, doc: &serde_json::Value) -> Option<serde_json::Value> {
        take(name, doc)
    }
    #[inline]
    fn list(v: &serde_json::Value) -> Vec<String> {
        messages(v).iter().map(|m| hex(m.hash)).collect()
    }
    #[inline]
    fn split(cfg: &ExportConfig, r: &mut Row, doc: Option<&serde_json::Value>) {
        split(cfg, r, doc)
    }
    fn sort(cfg: &ExportConfig, rows: &mut [Row]) {
        sort(cfg, rows)
    }
    fn table(_: &ExportConfig, base: Path) -> Path {
        base.join("spans")
    }
    #[inline]
    fn decode(
        side: &mut Scope,
        b: &Batch,
        at: u64,
        class: &StreamConfig,
        room: usize,
    ) -> Option<(Vec<Event>, Option<u64>)> {
        decode(side, b, at, class.extents, room)
    }
    #[inline]
    fn resume(side: &Scope, log: &LogId) -> Option<u64> {
        side.readers.get(&log.stream).and_then(|r| r.resume(log))
    }
    async fn open(x: &X, st: &mut St) -> Result<()> {
        open(x, st).await
    }
    async fn commit<A: Addon>(
        x: &X,
        node: &LocalNode<A>,
        st: &mut St,
        parts: &[(Part, Vec<Row>)],
        removes: &[String],
        now: u64,
    ) -> Result<()> {
        st.side.topics = parts.iter().map(|(p, _)| p.topic.clone()).collect();
        commit_messages(x, node, st, parts, removes, now).await
    }
    async fn put(x: &X, st: &mut St) -> Result<()> {
        let topics = std::mem::take(&mut st.side.topics);
        messages_moved(x, &mut st.side, &topics, false).await
    }
    fn due<A: Addon>(x: &X, node: &LocalNode<A>, st: &St, now: u64) -> bool {
        (st.side.mtable.as_ref()).is_some_and(|t| !gone(x, node, t, now).is_empty())
    }
    async fn tidy<A: Addon>(x: &X, node: &LocalNode<A>, st: &mut St, now: u64) -> Result<()> {
        tidy(x, node, &mut st.side, now).await
    }
}

/// The GenAI attributes a span the OTLP door stored as version 3 holds as fields of their own,
/// by its attribute's key: a
/// named source takes them by the key, as of a span of version 1 or 2.
const OTLP_FIELDS: [(&str, &str); 9] = [
    ("gen_ai.conversation.id", "conversationId"),
    ("gen_ai.operation.name", "operationName"),
    ("gen_ai.provider.name", "providerName"),
    ("gen_ai.system", "system"),
    ("gen_ai.request.model", "requestModel"),
    ("gen_ai.usage.input_tokens", "inputTokens"),
    ("gen_ai.usage.output_tokens", "outputTokens"),
    ("gen_ai.input.messages", "inputMessages"),
    ("gen_ai.output.messages", "outputMessages"),
];

/// An attribute of a span the OTLP door stored (`span_json`'s `attributes`, by its key), or
/// the field a version 3 span holds it in. A field of one value wins: it is the door's
/// reading, and an attribute left under its key is one the door could not use (docs/OTLP.md).
pub fn take(a: &str, doc: &serde_json::Value) -> Option<serde_json::Value> {
    let field = || doc.get(OTLP_FIELDS.iter().find(|(k, _)| *k == a)?.1);
    let v = (field().filter(|v| !v.is_array()))
        .or_else(|| doc.get("attributes").and_then(|x| x.get(a)))
        .or_else(field)?
        .clone();
    (!v.is_null()).then_some(v)
}

/// Whether a stored event is a trace-codec event's first chunk, as the gateway writes each
/// event of a stream not raw: a whole or first chunk's tag, the codec's version, its `back` (a
/// varint), then a zstd frame's magic (`leader0_codec`'s layout).
pub fn encoded(p: &[u8]) -> bool {
    use leader0_node::chunks::{FIRST, WHOLE};
    let head = matches!(p, [WHOLE | FIRST, v, ..] if *v == leader0_wire_agents::extents::VERSION);
    let back = (p.iter().skip(2)).position(|b| b & 0x80 == 0);
    head && back.is_some_and(|n| p.get(3 + n..7 + n) == Some(&[0x28, 0xb5, 0x2f, 0xfd][..]))
}

/// A trace-codec log's events decoded: its reader goes back to its chain's root for one it
/// starts inside, and resumes there (`Readers::resume`); it stops once it decoded `room` bytes,
/// and is read again after them (an event of a few KB stored may be `MAX_EVENT_BYTES`). A log is one when its class
/// says so, or its events do: the gateway stores every event it writes encoded, whatever the
/// class says.
pub fn decode(
    side: &mut Scope,
    b: &Batch,
    at: u64,
    flagged: bool,
    mut room: usize,
) -> Option<(Vec<Event>, Option<u64>)> {
    let log = &b.id.log;
    let ours = flagged
        || (side.readers.get(&log.stream)).is_some_and(|r| r.resume(log).is_some())
        || b.events()
            .find(|e| e.seq >= at)
            .is_some_and(|e| encoded(&e.payload));
    if !ours {
        return None;
    }
    let r = side.readers.entry(log.stream.clone()).or_default();
    let mut out = vec![];
    let events = b.events().filter(|e| e.seq >= at);
    let back = r.batch(log, events, &mut out, &mut room);
    if let Some(e) = r.take_error() {
        tracing::warn!("export: {e:#}");
    }
    Some((out, back))
}

/// A message's hash: BLAKE3 of its role (whether it has one, then its length, so no role cut
/// into the content names another message, and none is the empty one) and its content, the
/// first 128 bits.
pub fn hash_of(role: Option<&str>, content: &str) -> u128 {
    let mut h = blake3::Hasher::new();
    if let Some(role) = role {
        h.update(&[1]);
        h.update(&(role.len() as u64).to_le_bytes());
        h.update(role.as_bytes());
    } else {
        h.update(&[0]);
    }
    h.update(content.as_bytes());
    let b = h.finalize();
    u128::from_be_bytes(b.as_bytes()[..16].try_into().expect("16 bytes"))
}

/// A hash as the tables say it: 32 lower-case hex digits.
pub fn hex(h: u128) -> String {
    format!("{h:032x}")
}

/// The messages of a span's list (a JSON array, or a string of one: a span stored before
/// version 3): each its role (a string's; any other `role` stays in the content, so `1` and
/// `"1"`, or `null` and none, are two messages) and content, the message less
/// its role as JSON (keys sorted: one message one text), and its hash. None for a value of no
/// list.
pub fn messages(v: &serde_json::Value) -> Vec<Message> {
    let parsed;
    let v = match v {
        serde_json::Value::String(s) => match serde_json::from_str(s) {
            Ok(p) => {
                parsed = p;
                &parsed
            }
            Err(_) => return vec![],
        },
        v => v,
    };
    let Some(list) = v.as_array() else {
        return vec![];
    };
    (list.iter())
        .map(|m| {
            let (role, content) = match m {
                serde_json::Value::Object(o) => {
                    let mut rest = o.clone();
                    let role = o.get("role").and_then(|r| r.as_str()).map(str::to_string);
                    if role.is_some() {
                        rest.remove("role");
                    }
                    (role, serde_json::Value::Object(rest).to_string())
                }
                m => (None, m.to_string()),
            };
            Message {
                hash: hash_of(role.as_deref(), &content),
                role,
                content,
                first_seen_ns: 0,
                conversation_id: None,
            }
        })
        .collect()
}

/// The table `otel_traces` fixes: its partitions and columns (none may be set), the fields of
/// a span the gateway stored (its `span_json`).
pub fn preset(cfg: &mut ExportConfig, kind: &str) -> Result<()> {
    ensure!(kind == KIND, "export.kind {kind:?}: no such kind");
    ensure!(
        cfg.key.is_none() && cfg.columns.is_empty(),
        "export.kind otel_traces: its partitions and columns are its own (no key, no columns)"
    );
    let json = |p: &str| Source::Json(p.into());
    cfg.key = Some(KeyConfig {
        name: "service_name".into(),
        from: json("/resource/service.name"),
        hash: None,
    });
    cfg.hour = true;
    let col = |name: &str, p: &str, kind| Column {
        name: name.into(),
        from: json(p),
        kind,
    };
    let otlp = |name: &str, a: &str, kind| Column {
        name: name.into(),
        from: Source::Named(a.into()),
        kind,
    };
    cfg.columns = vec![
        col("trace_id", "/traceId", Kind::String),
        col("span_id", "/spanId", Kind::String),
        col("parent_span_id", "/parentSpanId", Kind::String),
        col("name", "/name", Kind::String),
        col("kind", "/kind", Kind::Long),
        col("start_time_unix_nano", "/startTimeUnixNano", Kind::Long),
        col("end_time_unix_nano", "/endTimeUnixNano", Kind::Long),
        col("status_code", "/status/code", Kind::Long),
        col("status_message", "/status/message", Kind::String),
        col("span_attributes", "/attributes", Kind::Map),
        col("resource_attributes", "/resource", Kind::Map),
        otlp("conversation_id", "gen_ai.conversation.id", Kind::String),
        otlp("operation_name", "gen_ai.operation.name", Kind::String),
        otlp("provider_name", "gen_ai.provider.name", Kind::String),
        otlp("gen_ai_system", "gen_ai.system", Kind::String),
        otlp("request_model", "gen_ai.request.model", Kind::String),
        otlp("input_tokens", "gen_ai.usage.input_tokens", Kind::Long),
        otlp("output_tokens", "gen_ai.usage.output_tokens", Kind::Long),
        otlp("input_messages", "gen_ai.input.messages", Kind::List),
        otlp("output_messages", "gen_ai.output.messages", Kind::List),
        col("events", "/events", Kind::String),
        col("links", "/links", Kind::String),
        col(
            "dropped_attributes_count",
            "/droppedAttributesCount",
            Kind::Long,
        ),
        col("dropped_events_count", "/droppedEventsCount", Kind::Long),
        col("dropped_links_count", "/droppedLinksCount", Kind::Long),
        // (a log record's, `"signal": "log"`: its time, severity, event and body)
        col("signal", "/signal", Kind::String),
        col("time_unix_nano", "/timeUnixNano", Kind::Long),
        col("severity_text", "/severityText", Kind::String),
        col("event_name", "/eventName", Kind::String),
        col("body", "/body", Kind::String),
    ];
    Ok(())
}

/// An `otel_traces` table of E3's, its attributes strings: refused by name, with what to do.
pub fn fits(cfg: &ExportConfig, table: &Table) -> Result<()> {
    let e3 = |s: &str| {
        let s: serde_json::Value = serde_json::from_str(s).unwrap_or_default();
        (s["fields"].as_array().into_iter().flatten())
            .any(|f| f["name"] == "span_attributes" && f["type"] == "string")
    };
    let ours = cfg.kind == ExportKind::Named(KIND.into());
    ensure!(
        !(ours && table.schema.as_deref().is_some_and(e3)),
        "the Delta table at {} is an otel_traces table made before E4 (its attributes \
         strings, no messages): a table's columns are fixed, so export to a new url",
        cfg.url
    );
    Ok(())
}

/// An `otel_traces` file's rows by conversation and start (its partition is one service's),
/// so a conversation's spans are together: a query of one reads a run of them, and its pages
/// compress as one.
pub fn sort(cfg: &ExportConfig, rows: &mut [Row]) {
    let col = |n: &str| cfg.columns.iter().position(|c| c.name == n);
    if let (Some(c), Some(t)) = (col("conversation_id"), col("start_time_unix_nano")) {
        rows.sort_by_key(|r| {
            let conv = match &r.cols[c] {
                Some(Val::Str(s)) => Some(s.clone()),
                _ => None,
            };
            (conv, r.cols[t].clone().and_then(Val::long))
        });
    }
}

/// A span's messages taken out of it (E5): each its `Kind::List` column names, with when it
/// was first seen (the span's start, a log record's time) and its conversation, go to the
/// messages table; its payload keeps what no column holds.
pub fn split(cfg: &ExportConfig, r: &mut Row, doc: Option<&serde_json::Value>) {
    let cols = &cfg.columns;
    let val = |n: &str| {
        cols.iter()
            .position(|c| c.name == n)
            .and_then(|i| r.cols[i].clone())
    };
    let at = val("start_time_unix_nano").or_else(|| val("time_unix_nano"));
    let seen = at.and_then(Val::long).unwrap_or(0);
    let conv =
        val("conversation_id").and_then(|v| if let Val::Str(s) = v { Some(s) } else { None });
    for c in cols.iter().filter(|c| c.kind == Kind::List) {
        let (Source::Named(a), Some(doc)) = (&c.from, doc) else {
            continue;
        };
        let Some(v) = take(a, doc) else {
            continue;
        };
        for mut m in messages(&v) {
            (m.first_seen_ns, m.conversation_id) = (seen, conv.clone());
            r.messages.push(m);
        }
    }
    // (a member any column takes from: `/a` or `/a/...`, or a GenAI field by its name)
    fn top(c: &Column) -> Option<&str> {
        if let Source::Json(p) = &c.from {
            p.strip_prefix('/')?.split('/').next()
        } else {
            None
        }
    }
    fn field(c: &Column) -> Option<&'static str> {
        if let Source::Named(a) = &c.from {
            OTLP_FIELDS.iter().find(|x| x.0 == a).map(|x| x.1)
        } else {
            None
        }
    }
    let taken = |k: &str| {
        cols.iter()
            .any(|c| top(c) == Some(k) || field(c) == Some(k))
    };
    if let Some(serde_json::Value::Object(o)) = doc {
        let rest: serde_json::Map<_, _> = o
            .iter()
            .filter(|(k, _)| !taken(k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        r.payload = serde_json::Value::Object(rest).to_string().into_bytes();
    }
}

/// A scope's tables read (`Ext::open`): an E4 table where E5's two go, `<scope>/_delta_log`,
/// refused, as its VACUUM would delete them; then the messages table beside
/// the spans', `<scope>/messages`.
pub async fn open(x: &X, st: &mut St) -> Result<()> {
    let parts: Vec<_> = st.prefix.parts().collect();
    let base = Path::from_iter(parts[..parts.len().saturating_sub(1)].iter().cloned());
    let old = x.list_objects(&base.clone().join("_delta_log")).await?;
    ensure!(
        old.is_empty(),
        "the export table at {base} is an otel_traces table made before E5: E5 writes \
         <scope>/spans and <scope>/messages, inside it, where its VACUUM would delete \
         them, so export to a new url"
    );
    let mprefix = base.join("messages");
    let table = x
        .replay(&mprefix, messages_schema(), MESSAGES_LAYOUT)
        .await?;
    ensure!(
        table.layout == Some(MESSAGES_LAYOUT) && table.schema == Some(messages_schema()),
        "the Delta table at {mprefix} is no messages table this node writes"
    );
    (st.side.mprefix, st.side.mtable) = (mprefix, Some(table));
    Ok(())
}

/// The messages table's versions other writers committed, applied, refused if one touched a
/// partition of `topics` (the ExportCompact model's `topic_check`, and before a spans commit
/// its `recheck`): what the pass chose against it may have gone, so the pass goes.
pub async fn messages_moved(
    x: &X,
    side: &mut Scope,
    topics: &BTreeSet<String>,
    need: bool,
) -> Result<()> {
    let table = side.mtable.as_mut().context("no table")?;
    let before: BTreeSet<String> = table.files.keys().cloned().collect();
    x.missed(&side.mprefix, table, need).await?;
    let after = table.files.keys().cloned().collect();
    for p in before.symmetric_difference(&after) {
        let part = Part::of_path(p, &MESSAGES_LAYOUT).map_err(anyhow::Error::msg)?;
        ensure!(
            !topics.contains(&part.topic),
            "export: messages of {} were committed by another node since this one read \
             them; the tables are read again",
            part.topic
        );
    }
    Ok(())
}

/// The oldest and the newest epoch of some spans.
type Epochs = (u64, u64);

/// Of no span.
const NONE: Epochs = (u64::MAX, 0);

fn both(a: Epochs, b: Epochs) -> Epochs {
    (a.0.min(b.0), a.1.max(b.1))
}

/// The messages files a commit removes: those of deleted or expired spans, and those that spans
/// of both sides of a delete named (the ExportCompact model's `msg_repair`), for what deleted
/// ones alone named. What surviving spans name of them is written again (`carried`).
fn gone<A: Addon>(x: &X, node: &LocalNode<A>, table: &Table, now: u64) -> Vec<String> {
    let mut out = x.follow(node, table, now);
    let mixed = x.mixed(table, |topic| x.own_floor(node, topic));
    out.extend(mixed.into_iter().map(|f| f.0));
    out.sort();
    out.dedup();
    out
}

/// What `files`, the messages files a commit removes of the partition `mp`, hold that the
/// live spans of it that survive (not in `spans_removes`, of a log at or past the floor, within
/// retention) still name, with those spans' newest accept time and oldest and newest epoch:
/// written again by the commit that removes them (the ExportCompact model's `carry`: a delete
/// below some spans of a stream only, or a file expiring before a later span of its day, left
/// a hash naming nothing).
async fn carried<A: Addon>(
    x: &X,
    node: &LocalNode<A>,
    st: &St,
    (mp, files): (&Part, &[String]),
    spans_removes: &[String],
    now: u64,
) -> Result<(Vec<Message>, u64, Epochs)> {
    let (mt, table) = (st.side.mtable.as_ref(), st.table.as_ref());
    let (mt, table) = (mt.context("no table")?, table.context("no table")?);
    let (mut named, mut accept, mut epochs) = (HashSet::new(), 0, NONE);
    if files.is_empty() {
        return Ok((vec![], accept, epochs));
    }
    let cfg = x.cfg();
    let cols: Vec<usize> = (cfg.columns.iter().enumerate())
        .filter(|(_, c)| c.kind == Kind::List)
        .map(|(i, _)| i)
        .collect();
    let layout = cfg.layout();
    let floor = x.floor(node, &mp.topic);
    let keep = node.class(&mp.topic).and_then(|c| c.1.remote_retention_ms);
    for (path, f) in (table.files.iter()).filter(|(p, _)| !spans_removes.contains(p)) {
        let part = Part::of_path(path, &layout).map_err(anyhow::Error::msg)?;
        if part.topic != mp.topic || part.dt != mp.dt {
            continue;
        }
        for r in x.read_file(&st.prefix, path, f.size).await? {
            let live = keep.is_none_or(|k| r.accept_ms.saturating_add(k) >= now);
            if r.epoch < floor || !live {
                continue;
            }
            (accept, epochs) = (accept.max(r.accept_ms), both(epochs, (r.epoch, r.epoch)));
            for &i in &cols {
                if let Some(Val::List(l)) = &r.cols[i] {
                    for h in l {
                        named.insert(u128::from_str_radix(h, 16)?);
                    }
                }
            }
        }
    }
    let mut msgs = vec![];
    for path in files.iter().filter(|_| !named.is_empty()) {
        let size = mt.files.get(path).context("a file removed is live")?.size;
        let held = read_messages(x, &st.side.mprefix, path, size).await?;
        msgs.extend(held.into_iter().filter(|m| named.contains(&m.hash)));
    }
    Ok((msgs, accept, epochs))
}

/// The messages of the file at `path` of the messages table at `prefix`.
async fn read_messages(x: &X, prefix: &Path, path: &str, size: u64) -> Result<Vec<Message>> {
    messages_of(messages_bytes(x, prefix, path, size).await?)
}

/// The bytes of the messages file at `path`, of `size` bytes, as the store gives them.
async fn messages_bytes(x: &X, prefix: &Path, path: &str, size: u64) -> Result<Bytes> {
    let at = X::at(prefix, &un_uri(path).map_err(anyhow::Error::msg)?)?;
    let (_, bytes) = (x.get_object(&at, size).await?)
        .with_context(|| format!("{path}: a file of the table not in the store"))?;
    Ok(bytes)
}

/// The messages the spans of `parts` name that their partitions (a topic and day each) do
/// not hold yet, written as a file a partition, and committed with the messages table's
/// removes (a deleted stream's files, expired ones) in one version, `PutMode::Create`.
/// Refused, the versions missed are read, and if one touched a partition of these topics, or
/// of what is carried, the
/// pass goes (the ExportCompact model's `topic_check`): what it chose may be there now.
pub async fn commit_messages<A: Addon>(
    x: &X,
    node: &LocalNode<A>,
    st: &mut St,
    parts: &[(Part, Vec<Row>)],
    spans_removes: &[String],
    now: u64,
) -> Result<()> {
    // (what surviving spans still name of the files removed is written again: against both tables
    // as they are, the versions other writers made read first; a file another replaced since is
    // none that does not read)
    if !gone(x, node, st.side.mtable.as_ref().context("no table")?, now).is_empty() {
        x.catch_up(st, false).await?;
        messages_moved(x, &mut st.side, &BTreeSet::new(), false).await?;
    }
    let table = st.side.mtable.as_ref().context("no table")?;
    let mut removes: BTreeMap<Part, Vec<String>> = BTreeMap::new();
    for p in gone(x, node, table, now) {
        let part = Part::of_path(&p, &MESSAGES_LAYOUT).map_err(anyhow::Error::msg)?;
        removes.entry(part).or_default().push(p);
    }
    type By = BTreeMap<Part, (HashSet<u128>, Vec<Message>, u64, Epochs)>;
    let mut by: By = BTreeMap::new();
    for (mp, files) in &mut removes {
        let mut got = carried(x, node, st, (mp, files), spans_removes, now).await;
        if got.as_ref().is_err_and(unreadable) {
            // (a file of the partition does not read: those that live spans name too are left
            // as they are, or no pass would come past it; those of deleted ones alone go)
            let table = st.side.mtable.as_ref().context("no table")?;
            let whole = x.follow(node, table, now);
            for p in files.extract_if(.., |p| !whole.contains(p)) {
                x.leave(&p);
                let e = got.as_ref().err();
                tracing::warn!("export: {p} left with what deleted spans named: {e:?}");
            }
            got = carried(x, node, st, (mp, files), spans_removes, now).await;
        }
        let (msgs, at, ep) = got?;
        if msgs.is_empty() {
            continue;
        }
        let mut known = known(x, &mut st.side, mp, files, now).await?;
        let new = msgs.into_iter().filter(|m| known.insert(m.hash)).collect();
        by.insert(mp.clone(), (known, new, at, ep));
    }
    // (refused, a commit whose carried messages another wrote meanwhile goes too)
    let mut topics: BTreeSet<String> = by.keys().map(|p| p.topic.clone()).collect();
    topics.extend(parts.iter().map(|(p, _)| p.topic.clone()));
    let removes: Vec<String> = removes.into_values().flatten().collect();
    for (part, rows) in parts {
        let mp = Part {
            topic: part.topic.clone(),
            key: None,
            dt: part.dt.clone(),
            hr: None,
        };
        if !by.contains_key(&mp) {
            let known = known(x, &mut st.side, &mp, &removes, now).await?;
            by.insert(mp.clone(), (known, vec![], 0, NONE));
        }
        let (known, new, accept, epochs) = by.get_mut(&mp).context("a partition")?;
        for r in rows {
            for m in r.messages.iter().filter(|m| known.insert(m.hash)) {
                new.push(m.clone());
                (*accept, *epochs) = (
                    (*accept).max(r.accept_ms),
                    both(*epochs, (r.epoch, r.epoch)),
                );
            }
        }
    }
    let side = &mut st.side;
    let v = side.mtable.as_ref().context("no table")?.next;
    let mut adds = vec![];
    let limit = x.merge_bytes.load(Relaxed);
    let files = by
        .into_iter()
        .flat_map(|(mp, (_, mut new, accept, epochs))| {
            new.sort_by(|a, b| {
                (&a.conversation_id, a.first_seen_ns).cmp(&(&b.conversation_id, b.first_seen_ns))
            });
            (leader0_node::export::split_by(new, limit, message_bytes).into_iter())
                .map(move |new| (mp.clone(), new, accept, epochs))
        });
    for (n, (mp, new, accept, epochs)) in files.enumerate() {
        let (Some(min), Some(max)) = (
            new.iter().map(|m| m.first_seen_ns / 1000).min(),
            new.iter().map(|m| m.first_seen_ns / 1000).max(),
        ) else {
            continue;
        };
        let bytes = write_messages(&new)?;
        let r = rand::random::<u64>();
        let name = format!(
            "{}/{min}-{max}-{}-{v}_{n}-{r:016x}.parquet",
            mp.dir(),
            node.cfg.id
        );
        let size = bytes.len() as u64;
        x.put_object(&X::at(&side.mprefix, &name)?, bytes.into(), PutMode::Create)
            .await?;
        // (a message's file is kept a day past the newest span that first named one of its
        // messages: a later span of its day names them too; one that outlives it has them
        // written again by the commit that removes the file, `carried`)
        let tags = BTreeMap::from([
            (
                "maxAcceptMs".into(),
                accept.saturating_add(DAY_MS).to_string(),
            ),
            ("minEpoch".into(), epochs.0.to_string()),
            ("maxEpoch".into(), epochs.1.to_string()),
        ]);
        let hashes = new.iter().map(|m| m.hash).collect();
        let path = uri(&name);
        (side.known.entry(mp.clone()).or_default().1).insert(path.clone(), hashes);
        adds.push(Action {
            add: Some(Add {
                path,
                partition_values: mp.values(),
                size,
                modification_time: now,
                data_change: true,
                tags,
            }),
            ..Default::default()
        });
    }
    loop {
        let table = side.mtable.as_ref().context("no table")?;
        let mut actions = adds.clone();
        for path in removes.iter().filter(|p| table.files.contains_key(*p)) {
            actions.push(Action {
                remove: Some(Remove {
                    path: path.clone(),
                    deletion_timestamp: now,
                    data_change: true,
                }),
                ..Default::default()
            });
        }
        if actions.is_empty() {
            return Ok(());
        }
        let bytes = encode(&actions);
        if x.land(&side.mprefix, table, &bytes).await? {
            let table = side.mtable.as_mut().context("no table")?;
            table.apply(&bytes)?;
            x.stats.commits.fetch_add(1, Relaxed);
            return x.checkpointed(&side.mprefix, Some(table), now).await;
        }
        messages_moved(x, side, &topics, true).await?;
    }
}

/// The hashes of the messages partition `mp` holds: its live files' (the ExportCompact model's
/// `live_set`), less those `removes` takes, each file's read once and held.
async fn known(
    x: &X,
    side: &mut Scope,
    mp: &Part,
    removes: &[String],
    now: u64,
) -> Result<HashSet<u128>> {
    let table = side.mtable.as_ref().context("no table")?;
    let files: Vec<(String, u64)> = (table.files.iter())
        .filter(|(p, _)| !removes.contains(p))
        .filter(|(p, _)| Part::of_path(p, &MESSAGES_LAYOUT).is_ok_and(|x| x == *mp))
        .map(|(p, f)| (p.clone(), f.size))
        .collect();
    let held = side.known.entry(mp.clone()).or_default();
    held.0 = now;
    let mut out = HashSet::new();
    for (path, size) in files {
        if !held.1.contains_key(&path) {
            let msgs = read_messages(x, &side.mprefix, &path, size).await?;
            held.1
                .insert(path.clone(), msgs.iter().map(|m| m.hash).collect());
        }
        out.extend(&held.1[&path]);
    }
    // (the files no longer live let go)
    held.1.retain(|p, _| table.files.contains_key(p));
    Ok(out)
}

/// A pass's end (`Ext::tidy`): the messages table compacted, a partition's hashes unwritten
/// for a day let go, and its removed files purged.
pub async fn tidy<A: Addon>(x: &X, node: &LocalNode<A>, side: &mut Scope, now: u64) -> Result<()> {
    compact(x, node, side, now).await?;
    side.known
        .retain(|_, (t, _)| t.saturating_add(DAY_MS) > now);
    x.purge(&side.mprefix, side.mtable.as_mut(), now).await
}

/// The messages table's compaction (E5, the ExportCompact model), as the spans' (`Exporter::
/// compact`): a messages file of deleted or expired spans alone is the removing commit's, which
/// writes again what surviving spans name: `merge` drops a merge that holds one (`carry`).
pub async fn compact<A: Addon>(
    x: &X,
    node: &LocalNode<A>,
    side: &mut Scope,
    now: u64,
) -> Result<()> {
    let table = side.mtable.as_ref().context("no table")?;
    for (dir, picked) in x.picks(table) {
        merge(x, node, side, &dir, picked, now).await?;
    }
    Ok(())
}

/// One compaction of the messages table: `picked`, files of the partition at `dir`, merged.
pub async fn merge<A: Addon>(
    x: &X,
    node: &LocalNode<A>,
    side: &mut Scope,
    dir: &str,
    picked: Vec<(String, File)>,
    now: u64,
) -> Result<()> {
    let topic = picked[0].1.topic.clone();
    let floor = x.floor(node, &topic);
    let keep = node.class(&topic).and_then(|c| c.1.remote_retention_ms);
    let live = |accept: u64| keep.is_none_or(|k| accept.saturating_add(k) >= now);
    let prefix = side.mprefix.clone();
    let (mut accept, mut epochs, mut msgs) = (0, NONE, vec![]);
    let (mut taken, mut bytes) = (vec![], 0);
    for (path, f) in picked {
        // (a messages file of deleted or expired spans is not merged: the commit that removes
        // it writes again what surviving spans name, the ExportCompact model's `carry`; one a
        // delete made so since `compact` picked it drops the merge)
        if f.max_epoch < floor || !live(f.max_accept_ms) {
            return Ok(());
        }
        // (as the spans' compaction: a file not read, or too big, left as it is)
        // (a store's failure fails the pass, which the next one tries again)
        let bytes_of = messages_bytes(x, &prefix, &path, f.size).await?;
        let read = messages_of(bytes_of);
        let charge = |m: &[Message]| m.iter().map(message_bytes).sum();
        let Some(file) = x.mergeable(&path, read, &mut bytes, charge) else {
            continue;
        };
        let Some(file) = file else { break };
        msgs.extend(file);
        accept = accept.max(f.max_accept_ms);
        epochs = both(epochs, (f.min_epoch, f.max_epoch));
        taken.push((path, f));
    }
    let picked = taken;
    if picked.len() < 2 {
        return Ok(());
    }
    let v = side.mtable.as_ref().context("no table")?.next;
    let r = rand::random::<u64>();
    msgs.sort_by(|a, b| {
        (&a.conversation_id, a.first_seen_ns).cmp(&(&b.conversation_id, b.first_seen_ns))
    });
    let times = msgs.iter().map(|m| (m.first_seen_ns / 1000) as u64);
    let (min, max) = (times.clone().min(), times.max());
    let bytes = write_messages(&msgs)?;
    let mut actions: Vec<Action> = (picked.iter())
        .map(|(path, _)| Action {
            remove: Some(Remove {
                path: path.clone(),
                deletion_timestamp: now,
                data_change: false,
            }),
            ..Default::default()
        })
        .collect();
    if let (Some(min), Some(max)) = (min, max) {
        let dir = un_uri(dir).map_err(anyhow::Error::msg)?;
        let name = format!("{dir}/{min}-{max}-{}-{v}_c-{r:016x}.parquet", node.cfg.id);
        let size = bytes.len() as u64;
        x.put_object(&X::at(&prefix, &name)?, bytes.into(), PutMode::Create)
            .await?;
        let part = Part::of_path(&uri(&name), &MESSAGES_LAYOUT).map_err(anyhow::Error::msg)?;
        actions.push(Action {
            add: Some(Add {
                path: uri(&name),
                partition_values: part.values(),
                size,
                modification_time: now,
                data_change: false,
                tags: BTreeMap::from([
                    ("maxAcceptMs".into(), accept.to_string()),
                    ("minEpoch".into(), epochs.0.to_string()),
                    ("maxEpoch".into(), epochs.1.to_string()),
                ]),
            }),
            ..Default::default()
        });
    }
    // (a delete since the files were read: the merged file may hold its rows; dropped)
    if x.overtaken()? || x.floor(node, &topic) != floor {
        return Ok(());
    }
    let bytes = encode(&actions);
    loop {
        let table = side.mtable.as_mut().context("no table")?;
        if picked.iter().any(|(p, _)| !table.files.contains_key(p)) {
            return Ok(());
        }
        if x.land(&prefix, table, &bytes).await? {
            table.apply(&bytes)?;
            x.stats.compactions.fetch_add(1, Relaxed);
            return x.checkpointed(&prefix, Some(table), now).await;
        }
        // (refused: the versions missed read)
        x.missed(&prefix, table, true).await?;
    }
}

/// The messages table's Parquet schema: the hash (hex), the role, the content, when first
/// seen, the conversation.
const MESSAGES: &str = "message messages {
    REQUIRED BYTE_ARRAY hash (UTF8);
    OPTIONAL BYTE_ARRAY role (UTF8);
    REQUIRED BYTE_ARRAY content (UTF8);
    REQUIRED INT64 first_seen_ns;
    OPTIONAL BYTE_ARRAY conversation_id (UTF8);
}";

/// The messages table's schema, as Delta says it, with its partitions (`topic`, `dt`).
pub fn messages_schema() -> String {
    let field = |name: &str, t: &str| serde_json::json!({"name": name, "type": t, "nullable": true, "metadata": {}});
    let fields = [
        ("hash", "string"),
        ("role", "string"),
        ("content", "string"),
        ("first_seen_ns", "long"),
        ("conversation_id", "string"),
        ("topic", "string"),
        ("dt", "string"),
    ];
    let fields: Vec<_> = fields.iter().map(|(n, t)| field(n, t)).collect();
    serde_json::json!({"type": "struct", "fields": fields}).to_string()
}

/// The messages table's partitions: its topic and day.
pub const MESSAGES_LAYOUT: Layout = Layout {
    key: None,
    hour: false,
};

/// `rows` as one file of the messages table: the content zstd at 19 in pages of up to 8 MiB
/// (a conversation's messages share most of their text: the larger the page, the more of it
/// one frame removes), the role and conversation dictionary-coded, the hash and content not.
pub fn write_messages(rows: &[Message]) -> Result<Vec<u8>> {
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::data_type::{ByteArray, ByteArrayType, Int64Type};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::types::ColumnPath;
    let schema = Arc::new(parquet::schema::parser::parse_message_type(MESSAGES)?);
    let names = [
        "hash",
        "role",
        "content",
        "first_seen_ns",
        "conversation_id",
    ];
    let content = ColumnPath::from("content");
    let props = leader0_node::export::props(&names, rows.len(), 9, &["hash", "content"])?
        .set_column_compression(content.clone(), Compression::ZSTD(ZstdLevel::try_new(19)?))
        .set_column_data_page_size_limit(content, 8 << 20)
        .build();
    let mut w = SerializedFileWriter::new(vec![], schema, Arc::new(props))?;
    let mut g = w.next_row_group()?;
    let text = |f: &dyn Fn(&Message) -> String| -> Vec<ByteArray> {
        rows.iter()
            .map(|m| ByteArray::from(f(m).into_bytes()))
            .collect()
    };
    // (an optional column's values where a row has one, and each row's level)
    let opt = |f: fn(&Message) -> Option<&String>| -> (Vec<ByteArray>, Vec<i16>) {
        let v = rows
            .iter()
            .filter_map(|m| f(m).map(|c| c.as_bytes().into()));
        (
            v.collect(),
            rows.iter().map(|m| i16::from(f(m).is_some())).collect(),
        )
    };
    let (roles, role_defs) = opt(|m| m.role.as_ref());
    let (conv, defs) = opt(|m| m.conversation_id.as_ref());
    let mut n = 0;
    while let Some(mut col) = g.next_column()? {
        let c = &mut col;
        let strs =
            |c: &mut parquet::file::writer::SerializedColumnWriter<'_>, v: &[ByteArray], d| {
                c.typed::<ByteArrayType>().write_batch(v, d, None).map(drop)
            };
        match n {
            0 => strs(c, &text(&|m| hex(m.hash)), None)?,
            1 => strs(c, &roles, Some(&role_defs))?,
            2 => strs(c, &text(&|m| m.content.clone()), None)?,
            3 => {
                let v: Vec<i64> = rows.iter().map(|m| m.first_seen_ns).collect();
                c.typed::<Int64Type>().write_batch(&v, None, None)?;
            }
            _ => strs(c, &conv, Some(&defs))?,
        }
        col.close()?;
        n += 1;
    }
    g.close()?;
    Ok(w.into_inner()?)
}

/// The rows of a messages file this module wrote (`write_messages`), or why it is none.
pub fn messages_of(bytes: Bytes) -> Result<Vec<Message>> {
    use parquet::record::RowAccessor;
    leader0_node::export::parquet_rows(bytes, |row| {
        let hash = row.get_string(0)?;
        ensure!(hash.len() == 32, "a bad hash: {hash:?}");
        Ok(Message {
            hash: u128::from_str_radix(hash, 16)?,
            role: row.get_string(1).ok().cloned(),
            content: row.get_string(2)?.clone(),
            first_seen_ns: row.get_long(3)?,
            conversation_id: row.get_string(4).ok().cloned(),
        })
    })
}

/// What a message of a file is charged, at least what reading it charges (the export's
/// bounds): the row and its values, and each string's bytes.
fn message_bytes(m: &Message) -> u64 {
    let strings = [&m.role, &m.conversation_id].into_iter().flatten();
    let bytes = strings.map(String::len).sum::<usize>() + m.content.len();
    // (the row, five values, and the hash's 32 hex digits)
    (128 + 5 * 32 + 32 + bytes) as u64
}

/// What a reader of the messages table at `url` reads: each live file's messages, with its
/// partition.
pub async fn scan_messages(url: &str) -> Result<Vec<(Part, Message)>> {
    let x = X::open_as(&serde_json::from_value(serde_json::json!({ "url": url }))?)?;
    let table = x.read_log_table(x.prefix()).await?;
    let mut out = vec![];
    for (path, f) in &table.files {
        let part = Part::of_path(path, &MESSAGES_LAYOUT).map_err(anyhow::Error::msg)?;
        let msgs = read_messages(&x, x.prefix(), path, f.size).await?;
        out.extend(msgs.into_iter().map(|m| (part.clone(), m)));
    }
    Ok(out)
}

/// A node's config refused for the export (`Addon::check`): kind `otel_traces` reads the spans
/// the gateway stores encoded, as every event it writes; a class read as stored would export
/// their bytes, every column null.
pub fn check(cfg: &leader0_node::node::NodeConfig) -> Result<()> {
    if (cfg.export.as_ref()).is_some_and(|x| x.kind == ExportKind::Named(KIND.into()))
        && let Some((k, _)) = cfg.streams.iter().find(|(_, c)| c.export && !c.extents)
    {
        bail!(
            "stream {k:?} export: export.kind otel_traces reads the spans the gateway \
             stores, encoded: the class needs extents: true"
        );
    }
    Ok(())
}

#[cfg(test)]
mod props;
