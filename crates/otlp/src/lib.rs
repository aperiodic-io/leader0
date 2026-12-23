//! `POST /v1/traces` and `POST /v1/logs`: OTLP/HTTP ingest of GenAI traces.
//!
//! - **Encodings.** `application/x-protobuf` (`decode_protobuf`, a hand-written decoder of the
//!   few messages a span or a log record takes) or `application/json` (`decode_json`: hex ids,
//!   integer enums, 64-bit numbers as strings or numbers); either may be `Content-Encoding: gzip`.
//! - **Where a record goes** (`stream_of`, docs/OTLP.md): one with a conversation or session id
//!   to `{prefix}/{id}`, one with none to `{prefix}/traces/{trace id}`, a log record of neither
//!   to `{prefix}/services/{service.name}`, under the tenant's first prefix. Each is one event,
//!   its JSON (`span_json`, `log_json`, `SPAN_VERSION`): every attribute it was sent (the GenAI
//!   ones of `TYPED` as fields of their own, those fields filled from other conventions'
//!   (`ALIASES`) where it has none, the rest a map within `MAX_ATTRIBUTES`), a span's events and
//!   links, the message content wherever it was sent (`Content`) as one list in and one out,
//!   and its resource's attributes whole (`service.name` among them).
//! - **Answers.** 200 `{}`, or `partialSuccess` counting the records no stream could take and
//!   those a stream refuses for good (it has an owner, the tenant is at its quota), the others
//!   stored; 400 for bad data; a refused append's own answer (429, 503) otherwise, which the
//!   exporter retries.
#![forbid(unsafe_code)]

/// The GenAI attributes stored as fields of their own (a string's not empty, a count an
/// integer: of another value, the attribute stays among the others), by the field's name.
/// Message content is `Content`'s.
pub const TYPED: [(&str, &str); 7] = [
    ("gen_ai.conversation.id", "conversationId"),
    ("gen_ai.operation.name", "operationName"),
    ("gen_ai.provider.name", "providerName"),
    ("gen_ai.system", "system"),
    ("gen_ai.request.model", "requestModel"),
    ("gen_ai.usage.input_tokens", "inputTokens"),
    ("gen_ai.usage.output_tokens", "outputTokens"),
];
/// Other conventions' attributes that fill a field of `TYPED`'s where its GenAI one does not,
/// each field's in the order they are taken (the precedence: GenAI's, then OpenInference's,
/// LangSmith's, Traceloop's). Each stays among the other attributes too. As
/// openinference-semantic-conventions 0.1.48, langsmith 0.18.2 (its OTel exporter and its
/// threads' metadata keys) and opentelemetry-semantic-conventions-ai 0.5.1 (OpenLLMetry
/// 0.64.2; its token counts are GenAI's earlier names) write them. LangSmith's
/// `langsmith.trace.session_id` is its project, not a conversation, and is not here.
pub const ALIASES: [(&str, &str); 13] = [
    ("session.id", "conversationId"),
    ("langsmith.metadata.session_id", "conversationId"),
    ("langsmith.metadata.thread_id", "conversationId"),
    (
        "traceloop.association.properties.session_id",
        "conversationId",
    ),
    ("openinference.span.kind", "operationName"),
    ("langsmith.span.kind", "operationName"),
    ("traceloop.span.kind", "operationName"),
    ("llm.model_name", "requestModel"),
    ("langsmith.metadata.ls_model_name", "requestModel"),
    ("llm.token_count.prompt", "inputTokens"),
    ("gen_ai.usage.prompt_tokens", "inputTokens"),
    ("llm.token_count.completion", "outputTokens"),
    ("gen_ai.usage.completion_tokens", "outputTokens"),
];
/// Codex CLI 0.179.0's name for its conversation, last in the precedence and read from
/// Codex's records alone (`of_codex`): other tools write the key on some spans of a trace
/// and not on others, which it would split across two streams.
const CODEX_CONVERSATION: &str = "conversation.id";
/// How deep values nest in arrays and maps: deeper is refused. (A map is 4 levels of
/// OTLP/JSON, whose parser stops at 128: 16 is where both encodings take the same values.)
pub const MAX_DEPTH: usize = 16;
/// Most bytes of a service's name in its stream's (`services/{name}`).
pub const MAX_SERVICE: usize = 128;

/// Why a request's bytes are not records.
pub type Bad = &'static str;

/// A record whose ids are not a trace id of 16 bytes and a span id of 8 (a log record's may be
/// none; a span's links' must be): not taken, and named in `partialSuccess` (the request's
/// other records are).
pub const BAD_ID: Bad = "a trace id of other than 16 bytes, or a span id of other than 8";
/// Most records a request holds: past it, 413 (an SDK's batch is 512, a collector's 8,192).
pub const MAX_SPANS: usize = 1 << 14;
/// Most events a span keeps, and most links (an SDK's default, 128): past it, dropped and
/// counted (`droppedEventsCount`, `droppedLinksCount`). Each is 2 bytes on the
/// wire and far more stored, and a span of a million took the door to 1.6 GB.
pub const MAX_EVENTS: usize = 128;
/// Most values a request decodes to (attributes, the values in them, events, links): past
/// it, 413. A value is 2 bytes on the wire at least and ~100 decoded, so `MAX_REQUEST` bytes
/// of empty ones were ~800 MB; an SDK's batch of 512 spans of 100 attributes
/// is 100K, a collector's of 8,192, 1.6M.
pub const MAX_VALUES: usize = MAX_REQUEST / 8;
pub const TOO_MANY: Bad = "more records than a request may hold";
/// No room now for what a request decodes to: 503, sent again.
const NO_ROOM: Bad = "no room for the request among those in flight: try again";
/// A request that decodes to more than all the door's room: 413.
const PAST_ROOM: Bad = "a request that decodes to more than the door holds in flight";
/// Times its length an ordinary protobuf request decodes to, beside its strings, at most (a
/// span's attribute is ~35 bytes and 56 decoded): let in with its body, as room taken without
/// waiting there is none of while another waits for some.
const ORDINARY: usize = 8;
/// The most of it let in with a body: an exporter's batch is ~1 MiB, and a body of no length
/// said counts as the largest there is.
const ORDINARY_MOST: usize = 8 << 20;
/// What a request's room grows by, at least, as it decodes.
const ROOM_STEP: usize = 64 << 10;

/// A request's records, and how many it held whose ids were bad (`BAD_ID`).
#[derive(Debug, PartialEq)]
pub struct Decoded<R> {
    pub records: Vec<R>,
    pub bad_ids: u64,
}

impl<R> Decoded<R> {
    /// Takes one more record, or counts a bad one: refused past `MAX_SPANS`.
    fn add(&mut self, s: Result<R, Bad>) -> Result<(), Bad> {
        if self.records.len() + self.bad_ids as usize >= MAX_SPANS {
            return Err(TOO_MANY);
        }
        match s {
            Ok(s) => self.records.push(s),
            Err(BAD_ID) => self.bad_ids += 1,
            Err(why) => return Err(why),
        }
        Ok(())
    }
}

/// An attribute's value (OTLP's `AnyValue`; `Empty` is one with none set).
#[derive(Clone, Debug, Default, PartialEq)]
pub enum Value {
    #[default]
    Empty,
    Str(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(Vec<u8>),
    Array(Vec<Value>),
    Map(Vec<(String, Value)>),
}

type Resource = std::sync::Arc<Vec<(String, Value)>>;

/// A span as sent.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Span {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub parent_span_id: Option<[u8; 8]>,
    pub name: String,
    pub kind: i32,
    pub start_ns: u64,
    pub end_ns: u64,
    pub status_code: i32,
    pub status_message: String,
    /// Every one, in the order sent.
    pub attributes: Vec<(String, Value)>,
    /// The attributes its SDK dropped, its own, its events' and its links' together.
    pub dropped_attributes: u32,
    /// Up to `MAX_EVENTS` each, in the order sent; those past it, and those its SDK dropped,
    /// counted.
    pub events: Vec<Event>,
    pub dropped_events: u32,
    pub links: Vec<Link>,
    pub dropped_links: u32,
    /// Its resource's attributes (`service.name` among them), as sent: one copy for the spans
    /// of its group.
    pub resource: Resource,
}

/// A span's event (`Span.Event`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Event {
    pub time_ns: u64,
    pub name: String,
    pub attributes: Vec<(String, Value)>,
}

/// A span's link to another (`Span.Link`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Link {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub attributes: Vec<(String, Value)>,
}

/// A log record as sent (`LogRecord`), with the trace and span it was written in, if any.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Log {
    pub time_ns: u64,
    pub observed_ns: u64,
    pub severity_number: i32,
    pub severity_text: String,
    pub event_name: String,
    pub body: Value,
    pub attributes: Vec<(String, Value)>,
    pub dropped_attributes: u32,
    pub trace_id: Option<[u8; 16]>,
    pub span_id: Option<[u8; 8]>,
    pub resource: Resource,
}

/// What `/v1/traces` and `/v1/logs` take: a request is resources of scopes of records, the
/// same field numbers in either.
pub trait Record: Sized + Send + 'static {
    /// OTLP/JSON's names of a request's groups, a group's scopes, and a scope's records.
    const JSON: [&'static str; 3];
    /// `partialSuccess`'s count of those not taken, in OTLP/JSON.
    const REJECTED: &'static str;
    /// Its event on a routed tenant's route stream (`Route`), if it is teed there: a span as a
    /// request of its own (`encode_spans`), which the router decodes as the door does; a log
    /// record is not.
    fn route_body(&self) -> Option<Vec<u8>>;
    /// It decoded, taking each value it holds of what is `left` to the request.
    fn pb(b: &[u8], left: &mut Left<'_>) -> Result<Self, Bad>;
    fn js(v: &Json, left: &mut Left<'_>) -> Result<Self, Bad>;
    fn set_resource(&mut self, r: Resource);
    fn attributes(&self) -> &[(String, Value)];
    fn resource(&self) -> &[(String, Value)];
    fn trace(&self) -> Option<[u8; 16]>;
    /// The event it is stored as.
    fn json(&self) -> Json;
    /// Its name in `Seen`, stored to `stream` as `body`: hashed by this process's secret
    /// (`id_digest`), so an exporter that chooses ids crafts no record of another's name.
    fn digest(&self, stream: &str, body: &[u8]) -> u64;
}

impl Record for Span {
    const JSON: [&'static str; 3] = ["resourceSpans", "scopeSpans", "spans"];
    const REJECTED: &'static str = "rejectedSpans";
    fn route_body(&self) -> Option<Vec<u8>> {
        Some(encode_spans(std::slice::from_ref(self)))
    }
    fn pb(b: &[u8], left: &mut Left<'_>) -> Result<Self, Bad> {
        pb_span(b, left)
    }
    fn js(v: &Json, left: &mut Left<'_>) -> Result<Self, Bad> {
        js_span(v, left)
    }
    fn set_resource(&mut self, r: Resource) {
        self.resource = r;
    }
    fn attributes(&self) -> &[(String, Value)] {
        &self.attributes
    }
    fn resource(&self) -> &[(String, Value)] {
        &self.resource
    }
    fn trace(&self) -> Option<[u8; 16]> {
        Some(self.trace_id)
    }
    fn json(&self) -> Json {
        span_json(self)
    }
    /// Its stream, trace id and span id: a retry of it is the same span whatever it holds.
    fn digest(&self, stream: &str, _: &[u8]) -> u64 {
        let key = [stream.as_bytes(), &[0], &self.trace_id, &self.span_id].concat();
        leader0_wire::proto::id_digest(&key)
    }
}

impl Record for Log {
    fn route_body(&self) -> Option<Vec<u8>> {
        None
    }
    const JSON: [&'static str; 3] = ["resourceLogs", "scopeLogs", "logRecords"];
    const REJECTED: &'static str = "rejectedLogRecords";
    fn pb(b: &[u8], left: &mut Left<'_>) -> Result<Self, Bad> {
        pb_log(b, left)
    }
    fn js(v: &Json, left: &mut Left<'_>) -> Result<Self, Bad> {
        js_log(v, left)
    }
    fn set_resource(&mut self, r: Resource) {
        self.resource = r;
    }
    fn attributes(&self) -> &[(String, Value)] {
        &self.attributes
    }
    fn resource(&self) -> &[(String, Value)] {
        &self.resource
    }
    fn trace(&self) -> Option<[u8; 16]> {
        self.trace_id
    }
    fn json(&self) -> Json {
        log_json(self)
    }
    /// Its stream and what is stored of it (a log record has no id): a retry sends the same
    /// bytes.
    // Limitation: two records identical to the nanosecond in one window (`Seen`) are one, the
    // second taken as a retry and not counted; a record's own id if an SDK
    // ever sends one
    fn digest(&self, stream: &str, body: &[u8]) -> u64 {
        let key = [stream.as_bytes(), &[1], body].concat();
        leader0_wire::proto::id_digest(&key)
    }
}

// ---- protobuf (opentelemetry/proto/collector/{trace,logs}/v1, {trace,logs}/v1, common/v1) ----

/// A field's value, by its wire type (groups, 3 and 4, are refused).
enum Wire<'a> {
    Varint(u64),
    I64(u64),
    Len(&'a [u8]),
    I32,
}

fn varint(b: &mut &[u8]) -> Result<u64, Bad> {
    let (mut x, mut shift) = (0u64, 0);
    loop {
        let (&c, rest) = b.split_first().ok_or("a varint cut short")?;
        *b = rest;
        // (the tenth byte holds the 64th bit alone: it ends the varint, or it is too long)
        if shift == 63 && c > 1 {
            return Err("a varint past 64 bits");
        }
        x |= ((c & 0x7f) as u64) << shift;
        if c < 0x80 {
            return Ok(x);
        }
        shift += 7;
    }
}

fn take<'a>(b: &mut &'a [u8], n: usize) -> Result<&'a [u8], Bad> {
    let (head, rest) = b.split_at_checked(n).ok_or("a field cut short")?;
    *b = rest;
    Ok(head)
}

/// Each field of a message, in order: its number and value.
fn fields<'a>(mut b: &'a [u8]) -> impl Iterator<Item = Result<(u64, Wire<'a>), Bad>> {
    std::iter::from_fn(move || {
        if b.is_empty() {
            return None;
        }
        let mut field = || {
            let tag = varint(&mut b)?;
            let number = tag >> 3;
            if number == 0 || number > (1 << 29) - 1 {
                return Err("a field numbered out of range");
            }
            let w = match tag & 7 {
                0 => Wire::Varint(varint(&mut b)?),
                1 => Wire::I64(u64::from_le_bytes(take(&mut b, 8)?.try_into().unwrap())),
                2 => {
                    let n = usize::try_from(varint(&mut b)?).map_err(|_| "a field cut short")?;
                    Wire::Len(take(&mut b, n)?)
                }
                5 => take(&mut b, 4).map(|_| Wire::I32)?,
                _ => return Err("a wire type OTLP does not use"),
            };
            Ok((number, w))
        };
        let f = field();
        if f.is_err() {
            b = &[]; // (nothing after the error)
        }
        Some(f)
    })
}

const WRONG: Bad = "a field of the wrong wire type";

fn len_of(w: Wire<'_>) -> Result<&[u8], Bad> {
    match w {
        Wire::Len(b) => Ok(b),
        _ => Err(WRONG),
    }
}

fn string(w: Wire<'_>) -> Result<String, Bad> {
    String::from_utf8(len_of(w)?.to_vec()).map_err(|_| "a string that is not UTF-8")
}

fn varint_of(w: Wire<'_>) -> Result<u64, Bad> {
    match w {
        Wire::Varint(x) => Ok(x),
        _ => Err(WRONG),
    }
}

/// A `uint32` count: the low 32 bits of its varint, as protobuf reads one.
fn count(w: Wire<'_>) -> Result<u32, Bad> {
    varint_of(w).map(|x| x as u32)
}

fn fixed64(w: Wire<'_>) -> Result<u64, Bad> {
    match w {
        Wire::I64(x) => Ok(x),
        _ => Err(WRONG),
    }
}

fn id<const N: usize>(b: &[u8]) -> Result<[u8; N], Bad> {
    b.try_into().map_err(|_| BAD_ID)
}

/// An id that may be none (empty, or all zeros: OTLP's none): a log record's, a parent's.
fn maybe_id<const N: usize>(b: &[u8]) -> Result<Option<[u8; N]>, Bad> {
    Ok(nonzero((!b.is_empty()).then(|| id(b)).transpose()?))
}

/// An id of all zeros is none (no `traces/000…` stream).
fn nonzero<const N: usize>(id: Option<[u8; N]>) -> Option<[u8; N]> {
    id.filter(|i| *i != [0; N])
}

/// What a request may still decode to: values (`MAX_VALUES`), and the bytes they take, taken of
/// the request's room before they are built.
pub struct Left<'a> {
    values: usize,
    /// Bytes `room` gave and nothing took yet.
    free: usize,
    /// Asked for this many bytes more: how many it gives (that many at least), or why none.
    /// None: not counted (a JSON body's room is `JSON_FACTOR` times its length; the router's
    /// batches are bounded by theirs).
    room: Option<&'a mut Room<'a>>,
}

type Room<'a> = dyn FnMut(usize) -> Result<usize, Bad> + 'a;

/// What a value's strings take past their bytes (an allocation each, a key's and its own).
const VALUE: usize = 32;

impl<'a> Left<'a> {
    fn new(room: Option<&'a mut Room<'a>>) -> Left<'a> {
        Left {
            values: MAX_VALUES,
            free: 0,
            room,
        }
    }

    /// Takes one of the request's values: past them, `TOO_LARGE`.
    fn value(&mut self) -> Result<(), Bad> {
        self.values = self.values.checked_sub(1).ok_or(TOO_LARGE)?;
        self.bytes(VALUE)
    }

    fn bytes(&mut self, n: usize) -> Result<(), Bad> {
        if let Some(room) = &mut self.room {
            if n > self.free {
                self.free += room(n - self.free)?;
            }
            self.free -= n;
        }
        Ok(())
    }

    /// `to`, with room for one more: it doubles once full, the bytes it grows by taken first.
    fn grow<T>(&mut self, to: &mut Vec<T>) -> Result<(), Bad> {
        if to.len() == to.capacity() {
            let more = to.len().max(4);
            self.bytes(more * size_of::<T>())?;
            to.reserve_exact(more);
        }
        Ok(())
    }
}

/// The records of an `Export{Trace,Logs}ServiceRequest`.
pub fn decode_protobuf<R: Record>(b: &[u8]) -> Result<Decoded<R>, Bad> {
    decode_protobuf_in(b, Left::new(None))
}

/// `decode_protobuf`, what it builds taken of `left`.
fn decode_protobuf_in<R: Record>(b: &[u8], mut left: Left<'_>) -> Result<Decoded<R>, Bad> {
    let mut out = Decoded {
        records: vec![],
        bad_ids: 0,
    };
    let mut budget = 0;
    for f in fields(b) {
        if let (1, w) = f? {
            // Resource{Spans,Logs}: its resource (1: its attributes, 1) and scopes (2)
            let (from, mut resource, mut bytes) = (out.records.len(), vec![], 0);
            for f in fields(len_of(w)?) {
                match f? {
                    (1, w) => {
                        let r = len_of(w)?;
                        bytes += r.len();
                        for f in fields(r) {
                            if let (1, w) = f? {
                                pb_attribute(w, &mut resource, &mut left)?;
                            }
                        }
                    }
                    (2, w) => {
                        // Scope{Spans,Logs}: its records (2)
                        for f in fields(len_of(w)?) {
                            if let (2, w) = f? {
                                left.grow(&mut out.records)?;
                                out.add(R::pb(len_of(w)?, &mut left))?;
                            }
                        }
                    }
                    _ => {}
                }
            }
            share(&mut out.records[from..], resource, bytes, &mut budget)?;
        }
    }
    Ok(out)
}

/// A group's resource (`bytes` of the request) on each of its records, one copy shared,
/// counted against `MAX_RESOURCES` as it is stored with each.
fn share<R: Record>(
    records: &mut [R],
    resource: Vec<(String, Value)>,
    bytes: usize,
    budget: &mut usize,
) -> Result<(), Bad> {
    *budget = budget.saturating_add(bytes.saturating_mul(records.len()));
    if *budget > MAX_RESOURCES {
        return Err(RESOURCE_TOO_LARGE);
    }
    let resource = std::sync::Arc::new(resource);
    records
        .iter_mut()
        .for_each(|s| s.set_resource(resource.clone()));
    Ok(())
}

/// Attributes (`KeyValue`s) as they come, one at a time.
fn pb_attribute(
    w: Wire<'_>,
    to: &mut Vec<(String, Value)>,
    left: &mut Left<'_>,
) -> Result<(), Bad> {
    left.grow(to)?;
    to.push(pb_kv(len_of(w)?, 0, left)?);
    Ok(())
}

fn pb_span(b: &[u8], left: &mut Left<'_>) -> Result<Span, Bad> {
    let (mut trace, mut span, mut parent): (&[u8], &[u8], &[u8]) = (&[], &[], &[]);
    let (mut s, mut bad_link) = (Span::default(), false);
    for f in fields(b) {
        match f? {
            (1, w) => trace = len_of(w)?,
            (2, w) => span = len_of(w)?,
            (4, w) => parent = len_of(w)?,
            (5, w) => s.name = string(w)?,
            (6, w) => s.kind = varint_of(w)? as i32,
            (7, w) => s.start_ns = fixed64(w)?,
            (8, w) => s.end_ns = fixed64(w)?,
            (9, w) => pb_attribute(w, &mut s.attributes, left)?,
            (10, w) => s.dropped_attributes = s.dropped_attributes.saturating_add(count(w)?),
            (11, _) if s.events.len() == MAX_EVENTS => {
                s.dropped_events = s.dropped_events.saturating_add(1)
            }
            (11, w) => {
                // Event: its time (1), name (2), attributes (3), those dropped (4)
                left.value()?;
                left.grow(&mut s.events)?;
                let mut e = Event::default();
                for f in fields(len_of(w)?) {
                    match f? {
                        (1, w) => e.time_ns = fixed64(w)?,
                        (2, w) => e.name = string(w)?,
                        (3, w) => pb_attribute(w, &mut e.attributes, left)?,
                        (4, w) => {
                            s.dropped_attributes = s.dropped_attributes.saturating_add(count(w)?)
                        }
                        _ => {}
                    }
                }
                s.events.push(e);
            }
            (12, w) => s.dropped_events = s.dropped_events.saturating_add(count(w)?),
            (13, _) if s.links.len() == MAX_EVENTS => {
                s.dropped_links = s.dropped_links.saturating_add(1)
            }
            (13, w) => {
                // Link: its trace id (1), span id (2), attributes (4), those dropped (5)
                left.value()?;
                left.grow(&mut s.links)?;
                let (mut trace, mut span): (&[u8], &[u8]) = (&[], &[]);
                let mut attributes = vec![];
                for f in fields(len_of(w)?) {
                    match f? {
                        (1, w) => trace = len_of(w)?,
                        (2, w) => span = len_of(w)?,
                        (4, w) => pb_attribute(w, &mut attributes, left)?,
                        (5, w) => {
                            s.dropped_attributes = s.dropped_attributes.saturating_add(count(w)?)
                        }
                        _ => {}
                    }
                }
                // (a link of bad ids is the span's: not taken, the others' errors still said)
                bad_link |= trace.len() != 16 || span.len() != 8;
                s.links.push(Link {
                    trace_id: id(trace).unwrap_or_default(),
                    span_id: id(span).unwrap_or_default(),
                    attributes,
                });
            }
            (14, w) => s.dropped_links = s.dropped_links.saturating_add(count(w)?),
            (15, w) => {
                for f in fields(len_of(w)?) {
                    match f? {
                        (2, w) => s.status_message = string(w)?,
                        (3, w) => s.status_code = varint_of(w)? as i32,
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    (s.trace_id, s.span_id) = (id(trace)?, id(span)?);
    s.parent_span_id = maybe_id(parent)?;
    if bad_link {
        return Err(BAD_ID);
    }
    Ok(s)
}

fn pb_log(b: &[u8], left: &mut Left<'_>) -> Result<Log, Bad> {
    let (mut trace, mut span): (&[u8], &[u8]) = (&[], &[]);
    let mut l = Log::default();
    for f in fields(b) {
        match f? {
            (1, w) => l.time_ns = fixed64(w)?,
            (2, w) => l.severity_number = varint_of(w)? as i32,
            (3, w) => l.severity_text = string(w)?,
            (5, w) => l.body = pb_value(len_of(w)?, 0, left)?,
            (6, w) => pb_attribute(w, &mut l.attributes, left)?,
            (7, w) => l.dropped_attributes = l.dropped_attributes.saturating_add(count(w)?),
            (9, w) => trace = len_of(w)?,
            (10, w) => span = len_of(w)?,
            (11, w) => l.observed_ns = fixed64(w)?,
            (12, w) => l.event_name = string(w)?,
            _ => {}
        }
    }
    (l.trace_id, l.span_id) = (maybe_id(trace)?, maybe_id(span)?);
    Ok(l)
}

fn pb_kv(b: &[u8], depth: usize, left: &mut Left<'_>) -> Result<(String, Value), Bad> {
    left.value()?;
    let (mut k, mut v) = (String::new(), Value::Empty);
    for f in fields(b) {
        match f? {
            (1, w) => k = string(w)?,
            (2, w) => v = pb_value(len_of(w)?, depth, left)?,
            _ => {}
        }
    }
    Ok((k, v))
}

fn pb_value(b: &[u8], depth: usize, left: &mut Left<'_>) -> Result<Value, Bad> {
    if depth > MAX_DEPTH {
        return Err(DEEP);
    }
    let mut v = Value::Empty;
    for f in fields(b) {
        v = match f? {
            (1, w) => Value::Str(string(w)?),
            (2, w) => Value::Bool(varint_of(w)? != 0),
            (3, w) => Value::Int(varint_of(w)? as i64),
            (4, w) => Value::Double(f64::from_bits(fixed64(w)?)),
            (5, w) => {
                let mut a = vec![];
                for f in fields(len_of(w)?) {
                    if let (1, w) = f? {
                        left.value()?;
                        left.grow(&mut a)?;
                        a.push(pb_value(len_of(w)?, depth + 1, left)?);
                    }
                }
                Value::Array(a)
            }
            (6, w) => {
                let mut m = vec![];
                for f in fields(len_of(w)?) {
                    if let (1, w) = f? {
                        left.grow(&mut m)?;
                        m.push(pb_kv(len_of(w)?, depth + 1, left)?);
                    }
                }
                Value::Map(m)
            }
            (7, w) => Value::Bytes(len_of(w)?.to_vec()),
            _ => continue,
        };
    }
    Ok(v)
}

const DEEP: Bad = "a value nested too deep";

// ---- JSON (OTLP/JSON: protobuf's JSON, with hex ids and integer enums) ----

type Json = serde_json::Value;

/// `v[key]` as a list: absent or null is none.
fn list<'a>(v: &'a Json, key: &str) -> Result<&'a [Json], Bad> {
    match v.get(key) {
        None | Some(Json::Null) => Ok(&[]),
        Some(Json::Array(a)) => Ok(a),
        Some(_) => Err("a list that is not one"),
    }
}

fn text<'a>(v: &'a Json, key: &str) -> Result<&'a str, Bad> {
    match v.get(key) {
        None | Some(Json::Null) => Ok(""),
        Some(Json::String(s)) => Ok(s),
        Some(_) => Err("a string that is not one"),
    }
}

/// A 64-bit number, as a number or a string.
fn number<T: TryFrom<i64> + TryFrom<u64> + std::str::FromStr>(
    v: &Json,
    key: &str,
) -> Result<Option<T>, Bad> {
    const NOT: Bad = "a number that is not one, or out of range";
    let n = match v.get(key) {
        None | Some(Json::Null) => return Ok(None),
        Some(Json::String(s)) => s.parse().ok(),
        Some(Json::Number(n)) => match (n.as_u64(), n.as_i64()) {
            (Some(u), _) => T::try_from(u).ok(),
            (_, Some(i)) => T::try_from(i).ok(),
            _ => None,
        },
        Some(_) => None,
    };
    n.ok_or(NOT).map(Some)
}

fn hex_id<const N: usize>(v: &Json, key: &str) -> Result<Option<[u8; N]>, Bad> {
    let s = text(v, key)?;
    if s.is_empty() {
        return Ok(None);
    }
    let b = s.as_bytes();
    // (hex digits alone: `from_str_radix` takes a sign, "+f")
    if b.len() != 2 * N || !b.iter().all(u8::is_ascii_hexdigit) {
        return Err(BAD_ID);
    }
    let mut out = [0u8; N];
    for (o, pair) in out.iter_mut().zip(b.chunks(2)) {
        let pair = std::str::from_utf8(pair).expect("hex digits");
        *o = u8::from_str_radix(pair, 16).expect("hex digits");
    }
    Ok(Some(out))
}

/// The records of an `Export{Trace,Logs}ServiceRequest` in OTLP/JSON.
// Limitation: parsed whole before `MAX_VALUES` counts it (serde_json's tree, ~30× the bytes at
// worst: ~500 MB of `MAX_REQUEST`); a streaming parse if JSON senders are many
pub fn decode_json<R: Record>(b: &[u8]) -> Result<Decoded<R>, Bad> {
    let v: Json = serde_json::from_slice(b).map_err(|_| "not JSON")?;
    if !v.is_object() {
        return Err("not an object");
    }
    let mut out = Decoded {
        records: vec![],
        bad_ids: 0,
    };
    let [groups, scopes, records] = R::JSON;
    let (mut budget, mut left) = (0, Left::new(None));
    for rs in list(&v, groups)? {
        let from = out.records.len();
        for ss in list(rs, scopes)? {
            for s in list(ss, records)? {
                out.add(R::js(s, &mut left))?;
            }
        }
        let (resource, bytes) = match rs.get("resource").filter(|r| !r.is_null()) {
            Some(r) => (js_attributes(r, &mut left)?, r.to_string().len()),
            None => (vec![], 0),
        };
        share(&mut out.records[from..], resource, bytes, &mut budget)?;
    }
    Ok(out)
}

fn js_attributes(v: &Json, left: &mut Left<'_>) -> Result<Vec<(String, Value)>, Bad> {
    (list(v, "attributes")?.iter())
        .map(|kv| js_kv(kv, 0, left))
        .collect()
}

/// `droppedAttributesCount`, a `uint32` (0 if none).
fn js_dropped(v: &Json) -> Result<u32, Bad> {
    Ok(number(v, "droppedAttributesCount")?.unwrap_or(0))
}

fn js_span(v: &Json, left: &mut Left<'_>) -> Result<Span, Bad> {
    let missing = || BAD_ID;
    let mut s = Span {
        trace_id: hex_id(v, "traceId")?.ok_or_else(missing)?,
        span_id: hex_id(v, "spanId")?.ok_or_else(missing)?,
        parent_span_id: nonzero(hex_id(v, "parentSpanId")?),
        name: text(v, "name")?.into(),
        kind: number(v, "kind")?.unwrap_or(0),
        start_ns: number(v, "startTimeUnixNano")?.unwrap_or(0),
        end_ns: number(v, "endTimeUnixNano")?.unwrap_or(0),
        attributes: js_attributes(v, left)?,
        dropped_attributes: js_dropped(v)?,
        dropped_events: number(v, "droppedEventsCount")?.unwrap_or(0),
        dropped_links: number(v, "droppedLinksCount")?.unwrap_or(0),
        ..Span::default()
    };
    if let Some(st) = v.get("status").filter(|s| !s.is_null()) {
        s.status_code = number(st, "code")?.unwrap_or(0);
        s.status_message = text(st, "message")?.into();
    }
    for e in list(v, "events")? {
        if s.events.len() == MAX_EVENTS {
            s.dropped_events = s.dropped_events.saturating_add(1);
            continue;
        }
        left.value()?;
        s.dropped_attributes = s.dropped_attributes.saturating_add(js_dropped(e)?);
        s.events.push(Event {
            time_ns: number(e, "timeUnixNano")?.unwrap_or(0),
            name: text(e, "name")?.into(),
            attributes: js_attributes(e, left)?,
        });
    }
    for l in list(v, "links")? {
        if s.links.len() == MAX_EVENTS {
            s.dropped_links = s.dropped_links.saturating_add(1);
            continue;
        }
        left.value()?;
        s.dropped_attributes = s.dropped_attributes.saturating_add(js_dropped(l)?);
        s.links.push(Link {
            trace_id: hex_id(l, "traceId")?.ok_or_else(missing)?,
            span_id: hex_id(l, "spanId")?.ok_or_else(missing)?,
            attributes: js_attributes(l, left)?,
        });
    }
    Ok(s)
}

fn js_log(v: &Json, left: &mut Left<'_>) -> Result<Log, Bad> {
    let body = match v.get("body") {
        None | Some(Json::Null) => Value::Empty,
        Some(b) => js_value(b, 0, left)?,
    };
    Ok(Log {
        time_ns: number(v, "timeUnixNano")?.unwrap_or(0),
        observed_ns: number(v, "observedTimeUnixNano")?.unwrap_or(0),
        severity_number: number(v, "severityNumber")?.unwrap_or(0),
        severity_text: text(v, "severityText")?.into(),
        event_name: text(v, "eventName")?.into(),
        body,
        attributes: js_attributes(v, left)?,
        dropped_attributes: js_dropped(v)?,
        trace_id: nonzero(hex_id(v, "traceId")?),
        span_id: nonzero(hex_id(v, "spanId")?),
        resource: Default::default(),
    })
}

fn js_kv(v: &Json, depth: usize, left: &mut Left<'_>) -> Result<(String, Value), Bad> {
    left.value()?;
    let k = text(v, "key")?.to_string();
    match v.get("value") {
        None | Some(Json::Null) => Ok((k, Value::Empty)),
        Some(x) => Ok((k, js_value(x, depth, left)?)),
    }
}

fn js_value(v: &Json, depth: usize, left: &mut Left<'_>) -> Result<Value, Bad> {
    if depth > MAX_DEPTH {
        return Err(DEEP);
    }
    let Json::Object(o) = v else {
        return Err("a value that is not an object");
    };
    let some = |k: &str| o.get(k).filter(|x| !x.is_null());
    let x = if let Some(s) = some("stringValue") {
        Value::Str(s.as_str().ok_or("a string that is not one")?.into())
    } else if let Some(b) = some("boolValue") {
        Value::Bool(b.as_bool().ok_or("a bool that is not one")?)
    } else if some("intValue").is_some() {
        Value::Int(number(v, "intValue")?.unwrap_or(0))
    } else if let Some(d) = some("doubleValue") {
        Value::Double(d.as_f64().ok_or("a double that is not one")?)
    } else if let Some(a) = some("arrayValue") {
        let values = list(a, "values")?.iter();
        Value::Array(
            values
                .map(|x| {
                    left.value()?;
                    js_value(x, depth + 1, left)
                })
                .collect::<Result<_, _>>()?,
        )
    } else if let Some(m) = some("kvlistValue") {
        let values = list(m, "values")?.iter();
        Value::Map(
            values
                .map(|x| js_kv(x, depth + 1, left))
                .collect::<Result<_, _>>()?,
        )
    } else if let Some(b) = some("bytesValue") {
        use base64::Engine;
        let b = b.as_str().ok_or("bytes that are not a string")?;
        let b = base64::engine::general_purpose::STANDARD.decode(b);
        Value::Bytes(b.map_err(|_| "bytes that are not base64")?)
    } else {
        Value::Empty
    };
    Ok(x)
}

// ---- the route ----

/// Most bytes of a request, as sent and inflated: past it, 413 (a collector's default is
/// 20 MiB; an SDK's batch of 512 spans is far below).
pub const MAX_REQUEST: usize = 16 << 20;
pub const TOO_LARGE: Bad = "a request inflated past its bound";
/// The bytes a request's resources may come to on their spans, each stored with every span of
/// its group (one large resource on many spans).
pub const MAX_RESOURCES: usize = 4 * MAX_REQUEST;
pub const RESOURCE_TOO_LARGE: Bad = "a resource repeated on its spans past its bound";
/// Spans the door remembers it stored, a tenant (`Spans`): about 24 bytes each.
pub const SEEN: usize = 1 << 16;
/// How long a request's spans are stored for: past it, between two spans, 503 for the rest
/// (each append has its own deadline: `Config::append_deadline_ms`).
pub const STORE_FOR: std::time::Duration = std::time::Duration::from_secs(30);

/// `b` inflated from gzip, `most` bytes at most.
pub fn gunzip(b: &[u8], most: usize) -> Result<Vec<u8>, Bad> {
    use std::io::Read;
    let mut out = vec![];
    // (every member: a body of several, `cat a.gz b.gz`, is one gzip stream to HTTP)
    let mut z = flate2::read::MultiGzDecoder::new(b).take(most as u64 + 1);
    z.read_to_end(&mut out)
        .map_err(|_| "a body that is not gzip")?;
    if out.len() > most {
        return Err(TOO_LARGE);
    }
    Ok(out)
}

// ---- writing what `decode_protobuf` reads (the route streams' events, the router's sends) ----

fn put_varint(mut x: u64, out: &mut Vec<u8>) {
    while x >= 0x80 {
        out.push(x as u8 | 0x80);
        x >>= 7;
    }
    out.push(x as u8);
}

fn put_tag(field: u32, wire: u8, out: &mut Vec<u8>) {
    put_varint(((field as u64) << 3) | wire as u64, out);
}

fn put_len(field: u32, b: &[u8], out: &mut Vec<u8>) {
    put_tag(field, 2, out);
    put_varint(b.len() as u64, out);
    out.extend_from_slice(b);
}

fn put_u64(field: u32, x: u64, out: &mut Vec<u8>) {
    put_tag(field, 0, out);
    put_varint(x, out);
}

fn put_fixed64(field: u32, x: u64, out: &mut Vec<u8>) {
    put_tag(field, 1, out);
    out.extend_from_slice(&x.to_le_bytes());
}

fn encode_value(v: &Value) -> Vec<u8> {
    let mut o = vec![];
    match v {
        Value::Empty => {}
        Value::Str(s) => put_len(1, s.as_bytes(), &mut o),
        Value::Bool(b) => put_u64(2, *b as u64, &mut o),
        Value::Int(i) => put_u64(3, *i as u64, &mut o),
        Value::Double(d) => put_fixed64(4, d.to_bits(), &mut o),
        Value::Array(a) => {
            let mut inner = vec![];
            a.iter()
                .for_each(|v| put_len(1, &encode_value(v), &mut inner));
            put_len(5, &inner, &mut o);
        }
        Value::Map(m) => put_len(6, &encode_attributes(1, m), &mut o),
        Value::Bytes(b) => put_len(7, b, &mut o),
    }
    o
}

/// `kv` as `KeyValue`s, each as field `field`.
fn encode_attributes(field: u32, kv: &[(String, Value)]) -> Vec<u8> {
    let mut o = vec![];
    for (k, v) in kv {
        let mut x = vec![];
        put_len(1, k.as_bytes(), &mut x);
        put_len(2, &encode_value(v), &mut x);
        put_len(field, &x, &mut o);
    }
    o
}

fn encode_span(s: &Span) -> Vec<u8> {
    let mut o = vec![];
    put_len(1, &s.trace_id, &mut o);
    put_len(2, &s.span_id, &mut o);
    if let Some(p) = s.parent_span_id {
        put_len(4, &p, &mut o);
    }
    put_len(5, s.name.as_bytes(), &mut o);
    put_u64(6, s.kind as i64 as u64, &mut o);
    put_fixed64(7, s.start_ns, &mut o);
    put_fixed64(8, s.end_ns, &mut o);
    o.extend(encode_attributes(9, &s.attributes));
    // (its events' and links' dropped attributes are counted in the span's: the door adds
    // them up when it reads them)
    put_u64(10, s.dropped_attributes as u64, &mut o);
    for e in &s.events {
        let mut x = vec![];
        put_fixed64(1, e.time_ns, &mut x);
        put_len(2, e.name.as_bytes(), &mut x);
        x.extend(encode_attributes(3, &e.attributes));
        put_len(11, &x, &mut o);
    }
    put_u64(12, s.dropped_events as u64, &mut o);
    for l in &s.links {
        let mut x = vec![];
        put_len(1, &l.trace_id, &mut x);
        put_len(2, &l.span_id, &mut x);
        x.extend(encode_attributes(4, &l.attributes));
        put_len(13, &x, &mut o);
    }
    put_u64(14, s.dropped_links as u64, &mut o);
    let mut status = vec![];
    put_len(2, s.status_message.as_bytes(), &mut status);
    put_u64(3, s.status_code as i64 as u64, &mut status);
    put_len(15, &status, &mut o);
    o
}

/// `spans` as an OTLP `ExportTraceServiceRequest`, each in a resource spans of its own with
/// its resource: what `decode_protobuf` reads back as they are. Two such requests one after
/// the other are one request of both (protobuf's repeated fields), so the router sends a
/// batch of the route stream's events joined.
pub fn encode_spans(spans: &[Span]) -> Vec<u8> {
    let mut out = vec![];
    for s in spans {
        let mut scope = vec![];
        put_len(2, &encode_span(s), &mut scope);
        let mut rs = vec![];
        put_len(1, &encode_attributes(1, &s.resource), &mut rs);
        put_len(2, &scope, &mut rs);
        put_len(1, &rs, &mut out);
    }
    out
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub const NO_STREAM: Bad =
    "a conversation id of other than [A-Za-z0-9._~-], or too long: its record is not stored";
/// The stream a record is stored to, under the tenant's `prefix`: its conversation's (a
/// non-empty string `gen_ai.conversation.id`, else `session.id`, else another convention's of
/// `ALIASES`), else its trace's, else (a log record of no id at all) its service's,
/// `services/{service.name}`. A conversation id is the name's last part and nothing else, so
/// none names another stream (`traces/…`), a request on one (`…/events`), a query or a line:
/// a GenAI or `session.id` one that is not is `NO_STREAM`; another convention's is then not
/// the stream's (it was not read before, and its record was taken).
pub fn stream_of<R: Record>(prefix: &str, s: &R) -> Result<String, Bad> {
    let prefix = prefix.trim_end_matches('/');
    let stream_named = |c: &str| {
        let all = c.bytes().all(plain);
        all.then(|| named(format!("{prefix}/{c}"))).flatten()
    };
    // (Claude Code names its session `session.id`, and sends most log records of no trace)
    let said = |key: &str| text_of(s.attributes(), "conversationId", key);
    if let Some(c) = said("gen_ai.conversation.id").or_else(|| said("session.id")) {
        return stream_named(c).ok_or(NO_STREAM);
    }
    let other = (ALIASES.iter())
        .filter(|(_, field)| *field == "conversationId")
        .find_map(|(key, _)| said(key))
        .or_else(|| {
            of_codex(s.resource())
                .then(|| said(CODEX_CONVERSATION))
                .flatten()
        });
    if let Some(stream) = other.and_then(stream_named) {
        return Ok(stream);
    }
    if let Some(trace) = s.trace() {
        return Ok(format!("{prefix}/traces/{}", hex(&trace)));
    }
    named(format!("{prefix}/services/{}", service_of(s.resource()))).ok_or(NO_STREAM)
}

/// Whether a record is Codex CLI's: its service is named for the client (`codex_exec`,
/// `codex_cli_rs`, `codex-tui`, `codex_vscode`).
fn of_codex(resource: &[(String, Value)]) -> bool {
    resource
        .iter()
        .any(|(k, v)| k == "service.name" && matches!(v, Value::Str(n) if n.starts_with("codex")))
}

/// A byte a conversation's or a service's stream name holds.
fn plain(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"._~-".contains(&b)
}

/// A resource's `service.name` as its stream's name holds it: `_` for what it cannot, the
/// first `MAX_SERVICE` of it, and an SDK's `unknown_service` for none.
fn service_of(resource: &[(String, Value)]) -> String {
    let name = resource.iter().rev().find_map(|(k, v)| match v {
        Value::Str(n) if k == "service.name" => Some(n.as_str()),
        _ => None,
    });
    let name: String = (name.unwrap_or("").chars())
        .map(|c| match u8::try_from(c) {
            Ok(b) if plain(b) => c,
            _ => '_',
        })
        .take(MAX_SERVICE)
        .collect();
    match name.as_str() {
        "" | "." | ".." => "unknown_service".into(),
        _ => name,
    }
}

/// Whether `field` of `TYPED`'s takes `v`: a count an integer, the others a string that is
/// not empty.
fn takes(field: &str, v: &Value) -> bool {
    match (field, v) {
        ("inputTokens" | "outputTokens", v) => matches!(v, Value::Int(_)),
        (_, Value::Str(s)) => !s.is_empty(),
        _ => false,
    }
}

/// The last value of attribute `key` that `field` takes.
fn typed<'a>(kv: &'a [(String, Value)], field: &str, key: &str) -> Option<&'a Value> {
    (kv.iter().rev())
        .find(|(k, v)| k == key && takes(field, v))
        .map(|(_, v)| v)
}

/// `typed` of a field that takes a string.
fn text_of<'a>(kv: &'a [(String, Value)], field: &str, key: &str) -> Option<&'a str> {
    kv.iter().rev().find_map(|(k, v)| match v {
        Value::Str(s) if k == key && takes(field, v) => Some(s.as_str()),
        _ => None,
    })
}

/// A convention's span kind as `gen_ai.operation.name` says it: GenAI's name where there is
/// one, else the kind in lower case; `unknown` says nothing.
fn operation(kind: &str) -> Option<String> {
    let kind = kind.to_ascii_lowercase();
    let name = match kind.as_str() {
        "llm" => "chat",
        "tool" => "execute_tool",
        "agent" => "invoke_agent",
        "embedding" => "embeddings",
        "retriever" => "retrieval",
        "chain" | "workflow" => "invoke_workflow",
        "unknown" => return None,
        _ => return Some(kind),
    };
    Some(name.into())
}

fn value_json(v: &Value) -> Json {
    use base64::Engine;
    match v {
        Value::Empty => Json::Null,
        Value::Str(s) => s.as_str().into(),
        Value::Bool(b) => (*b).into(),
        Value::Int(i) => (*i).into(),
        Value::Double(d) => (*d).into(),
        Value::Bytes(b) => base64::engine::general_purpose::STANDARD.encode(b).into(),
        Value::Array(a) => a.iter().map(value_json).collect(),
        Value::Map(m) => Json::Object(m.iter().map(|(k, v)| (k.clone(), value_json(v))).collect()),
    }
}

/// The stored record's format (`span_json`, `log_json`): 3 holds every attribute (the GenAI
/// ones of `TYPED` as fields), a span's events and links, log records (`"signal": "log"`) and
/// the messages (`Content`); 2 holds `resource` and the attributes of `TYPED` alone; an event
/// with no `version` is 1, of no resource (`service.name` unknown). A reader of a stream reads
/// each (`leader0_node::export`'s `otel_traces` does).
pub const SPAN_VERSION: u64 = 3;
/// Most bytes of a record's attributes as stored (a span's own, its events' and its links'
/// together; each its key and its value's JSON): past it, an attribute is dropped and counted
/// in `droppedAttributesCount`. Message content is not counted (`Content`): it is what is kept.
// Limitation: one bound for every tenant; a tenant's own if one sends larger attributes
pub const MAX_ATTRIBUTES: usize = 256 << 10;
/// Most values a record's message content parses to where it was sent as JSON in a string, all
/// of the record's strings together (`parsed`): they are not of the request's `MAX_VALUES`, nor
/// in its room. Content past it is kept as text.
pub const MAX_PARSED: usize = 1 << 18;

type Object = serde_json::Map<String, Json>;

/// A call's messages, from wherever they were sent, as the GenAI conventions write them: one
/// list in, one out, each message `{role, parts: [{type: "text", content}], …}`.
#[derive(Default)]
struct Content {
    input: Vec<Json>,
    output: Vec<Json>,
    /// `gen_ai.{prompt,completion}.<i>.<field>`: by out or in, then the index as a number.
    indexed: std::collections::BTreeMap<(bool, u64), Object>,
    /// The values parsed out of the record's strings so far (`parsed`).
    parsed: usize,
}

const INPUT: &str = "gen_ai.input.messages";
const OUTPUT: &str = "gen_ai.output.messages";

/// The list or object a string holds as JSON, if the values it may be (one for each `[`, `{`, `,`
/// and `:` in it, in its strings too: never fewer than it holds) are within what is left of
/// `MAX_PARSED` after `used`, which they are added to.
fn parsed(s: &str, used: &mut usize) -> Option<Json> {
    if !s.trim_start().starts_with(['[', '{']) {
        return None;
    }
    let values = (s.bytes())
        .filter(|b| matches!(b, b'[' | b'{' | b',' | b':'))
        .count();
    let all = *used + values;
    if all > MAX_PARSED {
        return None;
    }
    *used = all;
    serde_json::from_str(s).ok()
}

/// A list of messages as an attribute holds it: a JSON list of objects, or a string of one
/// (`parsed`, whose `used` this is).
fn listed(v: &Json, used: &mut usize) -> Option<Vec<Json>> {
    let list;
    let a = match v {
        Json::Array(a) => a,
        Json::String(s) => match parsed(s, used) {
            Some(Json::Array(a)) => {
                list = a;
                &list
            }
            _ => return None,
        },
        _ => return None,
    };
    a.iter().all(Json::is_object).then(|| a.clone())
}

/// `m` as the conventions' message: its role (`role` if it says none), its content as a text
/// part (if it has no `parts`), everything else it holds as it was.
fn message(m: Json, role: &str) -> Json {
    let mut o = match m {
        Json::Object(o) => o,
        other => Object::from_iter([("content".into(), other)]),
    };
    if !matches!(o.get("role"), Some(Json::String(_))) {
        o.insert("role".into(), role.into());
    }
    if !o.contains_key("parts") {
        let parts = match o.remove("content") {
            None | Some(Json::Null) => vec![],
            Some(c) => vec![serde_json::json!({ "type": "text", "content": c })],
        };
        o.insert("parts".into(), parts.into());
    }
    Json::Object(o)
}

impl Content {
    fn to(&mut self, out: bool) -> &mut Vec<Json> {
        match out {
            true => &mut self.output,
            false => &mut self.input,
        }
    }

    /// Whether attribute `k` = `v` is message content: then it is taken.
    fn attribute(&mut self, k: &str, v: &Json) -> bool {
        let out = k == OUTPUT || k == "gen_ai.completion" || k.starts_with("gen_ai.completion.");
        let role = if out { "assistant" } else { "user" };
        match k {
            INPUT | OUTPUT => {
                let messages = match (listed(v, &mut self.parsed), v) {
                    (Some(list), _) => list.into_iter().map(|m| message(m, role)).collect(),
                    // (past what is parsed: text, where as an attribute it would be past
                    // `MAX_ATTRIBUTES` and dropped)
                    (None, Json::String(s)) if s.len() > MAX_ATTRIBUTES => {
                        vec![message(s.as_str().into(), role)]
                    }
                    _ => return false,
                };
                self.to(out).extend(messages);
                true
            }
            "gen_ai.prompt" | "gen_ai.completion" => {
                let Json::String(s) = v else { return false };
                let messages = match listed(v, &mut self.parsed) {
                    Some(list) => list.into_iter().map(|m| message(m, role)).collect(),
                    None => vec![message(s.as_str().into(), role)],
                };
                self.to(out).extend(messages);
                true
            }
            _ => {
                let rest = (k.strip_prefix("gen_ai.prompt."))
                    .or_else(|| k.strip_prefix("gen_ai.completion."));
                let Some((i, field)) = rest.and_then(|r| r.split_once('.')) else {
                    return false;
                };
                let digits = !i.is_empty() && i.bytes().all(|b| b.is_ascii_digit());
                let Some(i) = digits.then(|| i.parse::<u64>().ok()).flatten() else {
                    return false;
                };
                if field.is_empty() {
                    return false;
                }
                let m = self.indexed.entry((out, i)).or_default();
                m.insert(field.into(), v.clone());
                true
            }
        }
    }

    /// The keys of `body` taken as message content, if an event (a span's, or a log record's)
    /// named `name` holds any: the rest stays where it was sent. The
    /// conventions' events: a message by its role and a reply (`gen_ai.choice`), each its
    /// whole body; the older prompt and completion, and an operation's details, their lists.
    fn event(&mut self, name: &str, body: &Object) -> Vec<String> {
        let all = || body.keys().cloned().collect();
        let role = match name {
            "gen_ai.system.message" => "system",
            "gen_ai.user.message" => "user",
            "gen_ai.assistant.message" => "assistant",
            "gen_ai.tool.message" => "tool",
            "gen_ai.choice" => {
                let mut o = body.clone();
                let inner = match o.remove("message") {
                    Some(m @ Json::Object(_)) => m,
                    None => Json::Object(Object::new()),
                    Some(_) => return vec![],
                };
                let mut m = message(inner, "assistant");
                if let Json::Object(m) = &mut m {
                    o.into_iter().for_each(|(k, v)| {
                        m.entry(k).or_insert(v);
                    });
                }
                self.output.push(m);
                return all();
            }
            "gen_ai.content.prompt" | "gen_ai.content.completion" => {
                let k = &name["gen_ai.content.".len()..];
                let k = format!("gen_ai.{k}");
                let taken = body.get(&k).is_some_and(|v| self.attribute(&k, v));
                return if taken { vec![k] } else { vec![] };
            }
            "gen_ai.client.inference.operation.details" => {
                let held: Vec<_> = [INPUT, OUTPUT]
                    .into_iter()
                    .filter_map(|k| Some((k, body.get(k)?)))
                    .collect();
                // (each list it holds taken, or none: a list of no known shape keeps the event)
                if held.is_empty() || !held.iter().all(|(_, v)| listed(v, &mut 0).is_some()) {
                    return vec![];
                }
                return (held.into_iter())
                    .map(|(k, v)| {
                        // (past what is left to parse of the record's: the text it is)
                        if !self.attribute(k, v) {
                            let role = if k == OUTPUT { "assistant" } else { "user" };
                            self.to(k == OUTPUT).push(message(v.clone(), role));
                        }
                        k.to_string()
                    })
                    .collect();
            }
            _ => return vec![],
        };
        if !body.get("content").is_some_and(|c| !c.is_null()) {
            return vec![];
        }
        self.input.push(message(Json::Object(body.clone()), role));
        all()
    }

    /// The messages: in, then out.
    fn messages(mut self) -> (Vec<Json>, Vec<Json>) {
        for ((out, _), m) in std::mem::take(&mut self.indexed) {
            let role = if out { "assistant" } else { "user" };
            self.to(out).push(message(Json::Object(m), role));
        }
        (self.input, self.output)
    }
}

fn kv_json(kv: &[(String, Value)]) -> Vec<(String, Json)> {
    kv.iter().map(|(k, v)| (k.clone(), value_json(v))).collect()
}

/// A record's attributes: its GenAI fields (`TYPED`) into `fields`, message content into
/// `content`, the others given back.
fn split(
    kv: &[(String, Value)],
    fields: &mut Object,
    content: &mut Content,
    codex: bool,
) -> Vec<(String, Json)> {
    let mut rest = vec![];
    for (k, v) in kv {
        let field = TYPED.iter().find(|(a, _)| a == k).map(|(_, f)| *f);
        let j = value_json(v);
        if let Some(f) = field.filter(|f| takes(f, v)) {
            fields.insert(f.into(), j);
        } else if !content.attribute(k, &j) {
            rest.push((k.clone(), j));
        }
    }
    for (alias, field) in ALIASES {
        if fields.contains_key(field) {
            continue;
        }
        let v = match field {
            "operationName" => (text_of(kv, field, alias).and_then(operation)).map(Json::from),
            _ => typed(kv, field, alias).map(value_json),
        };
        if let Some(v) = v {
            fields.insert(field.into(), v);
        }
    }
    if codex
        && !fields.contains_key("conversationId")
        && let Some(v) = typed(kv, "conversationId", CODEX_CONVERSATION)
    {
        fields.insert("conversationId".into(), value_json(v));
    }
    rest
}

/// `kv` as an object, each attribute kept while `budget` holds it, the others counted in
/// `dropped`.
fn capped(kv: Vec<(String, Json)>, budget: &mut usize, dropped: &mut u64) -> Json {
    let mut m = Object::new();
    for (k, v) in kv {
        let n = k.len() + v.to_string().len();
        match budget.checked_sub(n) {
            Some(left) => {
                *budget = left;
                m.insert(k, v);
            }
            None => *dropped += 1,
        }
    }
    Json::Object(m)
}

fn object(kv: &[(String, Value)]) -> Json {
    Json::Object(kv_json(kv).into_iter().collect())
}

const EVENT_CONTENT: &str = "gen_ai.event.content";

/// An event's attributes less those taken as message content (`Content::event`): of what it
/// holds, its attributes or (older instrumentations) the object of its `gen_ai.event.content`,
/// a JSON string, that one attribute if any of the object is taken.
fn event_rest(content: &mut Content, name: &str, kv: &[(String, Value)]) -> Vec<(String, Json)> {
    let inner = kv.iter().rev().find_map(|(k, v)| match v {
        Value::Str(s) if k == EVENT_CONTENT => parsed(s, &mut content.parsed),
        _ => None,
    });
    let all = kv_json(kv);
    let taken = match inner {
        Some(Json::Object(o)) => match content.event(name, &o).is_empty() {
            true => vec![],
            false => vec![EVENT_CONTENT.to_string()],
        },
        _ => content.event(name, &all.iter().cloned().collect()),
    };
    all.into_iter()
        .filter(|(k, _)| !taken.contains(k))
        .collect()
}

/// The event a span is stored as.
pub fn span_json(s: &Span) -> Json {
    let (mut fields, mut content) = (Object::new(), Content::default());
    let rest = split(
        &s.attributes,
        &mut fields,
        &mut content,
        of_codex(&s.resource),
    );
    let events: Vec<(&Event, Vec<(String, Json)>)> = (s.events.iter())
        .map(|e| (e, event_rest(&mut content, &e.name, &e.attributes)))
        .collect();
    let (input, output) = content.messages();
    let (mut budget, mut dropped) = (MAX_ATTRIBUTES, u64::from(s.dropped_attributes));
    let attributes = capped(rest, &mut budget, &mut dropped);
    let events: Vec<Json> = (events.into_iter())
        .map(|(e, rest)| {
            serde_json::json!({
                "timeUnixNano": e.time_ns.to_string(),
                "name": e.name,
                "attributes": capped(rest, &mut budget, &mut dropped),
            })
        })
        .collect();
    let links: Vec<Json> = (s.links.iter())
        .map(|l| {
            serde_json::json!({
                "traceId": hex(&l.trace_id),
                "spanId": hex(&l.span_id),
                "attributes": capped(kv_json(&l.attributes), &mut budget, &mut dropped),
            })
        })
        .collect();
    let mut j = serde_json::json!({
        "version": SPAN_VERSION,
        "traceId": hex(&s.trace_id),
        "spanId": hex(&s.span_id),
        "parentSpanId": s.parent_span_id.map_or(String::new(), |p| hex(&p)),
        "name": s.name,
        "kind": s.kind,
        "startTimeUnixNano": s.start_ns.to_string(),
        "endTimeUnixNano": s.end_ns.to_string(),
        "status": { "code": s.status_code, "message": s.status_message },
        "attributes": attributes,
        "droppedAttributesCount": dropped,
        "events": events,
        "droppedEventsCount": s.dropped_events,
        "links": links,
        "droppedLinksCount": s.dropped_links,
        "inputMessages": input,
        "outputMessages": output,
        "resource": object(&s.resource),
    });
    j.as_object_mut().expect("an object").extend(fields);
    j
}

/// The event a log record is stored as: its body is message content if its event (its
/// `event_name`, or an `event.name` attribute) is one of the conventions' (`Content::event`),
/// then taken into its messages and not kept again; what the body holds besides is kept as
/// its body.
pub fn log_json(l: &Log) -> Json {
    let (mut fields, mut content) = (Object::new(), Content::default());
    let rest = split(
        &l.attributes,
        &mut fields,
        &mut content,
        of_codex(&l.resource),
    );
    let named = l.attributes.iter().rev().find_map(|(k, v)| match v {
        Value::Str(n) if k == "event.name" => Some(n.as_str()),
        _ => None,
    });
    let name = Some(l.event_name.as_str())
        .filter(|n| !n.is_empty())
        .or(named);
    let mut body = value_json(&l.body);
    let as_object = match &body {
        Json::String(s) => parsed(s, &mut content.parsed),
        b => Some(b.clone()),
    };
    let as_object = match as_object {
        Some(Json::Object(o)) => Some(o),
        _ => None,
    };
    if let (Some(name), Some(mut b)) = (name, as_object) {
        let taken = content.event(name, &b);
        if !taken.is_empty() {
            b.retain(|k, _| !taken.contains(k));
            body = if b.is_empty() { Json::Null } else { b.into() };
        }
    }
    let (input, output) = content.messages();
    let (mut budget, mut dropped) = (MAX_ATTRIBUTES, u64::from(l.dropped_attributes));
    let attributes = capped(rest, &mut budget, &mut dropped);
    let mut j = serde_json::json!({
        "version": SPAN_VERSION,
        "signal": "log",
        "traceId": l.trace_id.map_or(String::new(), |t| hex(&t)),
        "spanId": l.span_id.map_or(String::new(), |s| hex(&s)),
        "timeUnixNano": l.time_ns.to_string(),
        "observedTimeUnixNano": l.observed_ns.to_string(),
        "severityNumber": l.severity_number,
        "severityText": l.severity_text,
        "eventName": name.unwrap_or(""),
        "body": body,
        "attributes": attributes,
        "droppedAttributesCount": dropped,
        "inputMessages": input,
        "outputMessages": output,
        "resource": object(&l.resource),
    });
    j.as_object_mut().expect("an object").extend(fields);
    j
}

/// A 200's body (`Export{Trace,Logs}ServiceResponse`): `rejected` records not taken, and why
/// (`rejected`: the count's name in OTLP/JSON, `Record::REJECTED`).
pub fn answer_body(protobuf: bool, rejected: u64, why: &str, what: &str) -> Vec<u8> {
    match (protobuf, rejected) {
        (false, 0) => b"{}".to_vec(),
        (true, 0) => vec![],
        (false, _) => serde_json::to_vec(&serde_json::json!({
            "partialSuccess": { what: rejected.to_string(), "errorMessage": why },
        }))
        .expect("JSON"),
        (true, _) => {
            let mut partial = vec![0x08];
            varint_to(rejected, &mut partial);
            partial.push(0x12);
            varint_to(why.len() as u64, &mut partial);
            partial.extend_from_slice(why.as_bytes());
            let mut out = vec![0x0a];
            varint_to(partial.len() as u64, &mut out);
            out.extend_from_slice(&partial);
            out
        }
    }
}

/// The spans this door stored lately, and those it is storing, by `digest`: an exporter's
/// retry stores none of them again. Through this gateway process, and the latest `most`
/// stored.
// Limitation: in memory, per process: a retry through another gateway, or a restarted one,
// stores the span again; a read of the stream's spans by id if exporters retry across them
pub struct Seen {
    most: usize,
    stored: std::collections::HashSet<u64>,
    order: std::collections::VecDeque<u64>,
    storing: std::collections::HashSet<u64>,
}

#[derive(Debug, PartialEq)]
pub enum Begin {
    New,
    Stored,
    Storing,
}

impl Seen {
    pub fn new(most: usize) -> Seen {
        Seen {
            most,
            stored: Default::default(),
            order: Default::default(),
            storing: Default::default(),
        }
    }

    /// Whether `key` is to be stored now: then it is storing until `end`.
    pub fn begin(&mut self, key: u64) -> Begin {
        if self.stored.contains(&key) {
            return Begin::Stored;
        }
        match self.storing.insert(key) {
            true => Begin::New,
            false => Begin::Storing,
        }
    }

    pub fn end(&mut self, key: u64, stored: bool) {
        self.storing.remove(&key);
        if stored && self.stored.insert(key) {
            self.order.push_back(key);
            if self.order.len() > self.most {
                let oldest = self.order.pop_front().expect("one");
                self.stored.remove(&oldest);
            }
        }
    }
}

/// Each tenant's `Seen`, of `most` spans: one tenant's spans push none of another's out.
// Limitation: a window a tenant seen by this process, kept for its life; dropped when idle if
// tenants come and go by the thousand
pub struct Spans {
    most: usize,
    by_tenant: std::collections::HashMap<String, Seen>,
}

impl Spans {
    pub fn new(most: usize) -> Spans {
        Spans {
            most,
            by_tenant: Default::default(),
        }
    }

    pub fn of(&mut self, tenant: &str) -> &mut Seen {
        let most = self.most;
        (self.by_tenant.entry(tenant.into())).or_insert_with(|| Seen::new(most))
    }
}

/// `key` of `tenant` storing until dropped: stored if `ok` was set.
struct Storing<'a> {
    spans: &'a parking_lot::Mutex<Spans>,
    tenant: &'a str,
    key: u64,
    ok: bool,
}

impl Drop for Storing<'_> {
    fn drop(&mut self) {
        self.spans.lock().of(self.tenant).end(self.key, self.ok);
    }
}

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::header::{CONTENT_ENCODING, CONTENT_TYPE};
use hyper::{Response, StatusCode};
use leader0_gateway::http::{
    Body, Http, JSON_FACTOR, Refusal, Tenant, content_length, named, refusal_body, refuse,
};
use std::sync::Arc;

/// OTLP/HTTP (`POST /v1/traces`, `/v1/logs`) as a product of the door: the spans it stored
/// lately, and is storing, a tenant, and the tenants whose spans it tees to the router.
pub struct Otlp {
    pub(crate) spans: parking_lot::Mutex<Spans>,
    route: Route,
}

impl Default for Otlp {
    fn default() -> Self {
        let spans = parking_lot::Mutex::new(Spans::new(SEEN));
        Otlp {
            spans,
            route: Route::default(),
        }
    }
}

impl Otlp {
    /// The door's OTLP, teeing to the route streams of the tenants `cfg.router` names.
    pub fn new(cfg: &leader0_gateway::Config) -> anyhow::Result<Otlp> {
        let route = match &cfg.router {
            None => Route::default(),
            Some(r) => Route::of(r)?,
        };
        Ok(Otlp {
            route,
            ..Otlp::default()
        })
    }
}

/// The route streams' prefix (docs/TRACE-ROUTER.md): a tenant's are
/// `_route/<prefix><shard>`. No tenant's token reaches them (its prefixes are its own), so a
/// tenant cannot write around the router's redaction or read another's spans there.
pub const ROUTE: &str = "_route/";

/// The tenants whose spans the door tees to their route streams, by their first prefix less
/// its `/` (`acme` for `acme/`), and the shards a tenant's spans are spread over by trace.
/// The router's section of the gateway's config (`router`): its `shards` and the names
/// of its `prefixes`, whatever else each holds.
#[derive(Debug, Default, PartialEq)]
pub struct Route {
    pub shards: u32,
    pub prefixes: std::collections::BTreeSet<String>,
}

/// A tenant's route streams.
pub const SHARDS: u32 = 4;

impl Route {
    pub fn of(router: &Json) -> anyhow::Result<Route> {
        let shards = match router.get("shards") {
            None => SHARDS,
            Some(n) => (n.as_u64())
                .and_then(|n| u32::try_from(n).ok())
                .filter(|n| (1..=256).contains(n))
                .ok_or_else(|| anyhow::anyhow!("router.shards: 1 to 256"))?,
        };
        // (its earlier name: passed over, no span would be routed and nothing would say so)
        anyhow::ensure!(
            router.get("tenants").is_none(),
            "router.tenants is router.prefixes now, its entries the same: rename it"
        );
        let prefixes = match router.get("prefixes") {
            None => Default::default(),
            Some(t) => (t.as_object())
                .ok_or_else(|| anyhow::anyhow!("router.prefixes: an object, a prefix each"))?
                .keys()
                .cloned()
                .collect(),
        };
        Ok(Route { shards, prefixes })
    }

    /// The route stream of a span of `trace` of the tenant whose first prefix is `prefix`, if
    /// the tenant is routed: its shard the trace id's last 8 bytes (W3C's random part) modulo
    /// `shards`, so a trace's spans are in one shard, in the order they came.
    pub fn stream(&self, prefix: &str, trace: [u8; 16]) -> Option<String> {
        let name = prefix.strip_suffix('/')?;
        if !self.prefixes.contains(name) {
            return None;
        }
        let low = u64::from_be_bytes(trace[8..].try_into().expect("8 bytes"));
        Some(format!("{ROUTE}{prefix}{}", low % u64::from(self.shards)))
    }
}

impl leader0_gateway::http::Adapter for Otlp {
    fn take(
        &self,
        door: &Arc<Http>,
        req: hyper::Request<hyper::body::Incoming>,
    ) -> Result<leader0_gateway::http::Answer, hyper::Request<hyper::body::Incoming>> {
        let path = req.uri().path();
        let spans = path == "/v1/traces";
        if req.method() != hyper::Method::POST || !(spans || path == "/v1/logs") {
            return Err(req);
        }
        let door = door.clone();
        Ok(Box::pin(async move {
            let tenant = door.tenant(&req).await?;
            match spans {
                true => post::<Span>(&door, tenant, req).await,
                false => post::<Log>(&door, tenant, req).await,
            }
        }))
    }
}

/// `POST /v1/traces` (`R`: `Span`) or `/v1/logs` (`Log`) from `tenant`. A refusal is a
/// `google.rpc.Status` for a protobuf request (its code, 1, and message, 2), the door's
/// `{error, code}` for a JSON one.
pub(crate) async fn post<R: Record>(
    door: &Arc<Http>,
    tenant: Arc<Tenant>,
    req: hyper::Request<hyper::body::Incoming>,
) -> Result<Response<Body>, Refusal> {
    let header = |name| req.headers().get(name).and_then(|v| v.to_str().ok());
    let kind = header(CONTENT_TYPE)
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("");
    let protobuf = match kind.trim() {
        "application/x-protobuf" => true,
        "application/json" => false,
        _ => {
            let why = "Content-Type: application/x-protobuf or application/json";
            return refuse(StatusCode::UNSUPPORTED_MEDIA_TYPE, why);
        }
    };
    match ingest::<R>(door, tenant, req, protobuf).await {
        Ok((rejected, why)) => Ok(answer(
            protobuf,
            StatusCode::OK,
            answer_body(protobuf, rejected, &why, R::REJECTED),
        )),
        Err(r) if !protobuf => Err(r),
        Err(Refusal(status, body)) => {
            let why = body["error"].as_str().unwrap_or("");
            Ok(answer(true, status, status_body(status, why)))
        }
    }
}

fn answer(protobuf: bool, status: StatusCode, body: Vec<u8>) -> Response<Body> {
    let ct = match protobuf {
        true => "application/x-protobuf",
        false => "application/json",
    };
    let mut r = Response::new(http_body_util::Full::new(Bytes::from(body)).boxed());
    *r.status_mut() = status;
    r.headers_mut()
        .insert(CONTENT_TYPE, ct.parse().expect("a header"));
    r
}

fn varint_to(mut x: u64, out: &mut Vec<u8>) {
    while x >= 0x80 {
        out.push(x as u8 | 0x80);
        x >>= 7;
    }
    out.push(x as u8);
}

/// A refusal as a `google.rpc.Status`: its gRPC code (`INVALID_ARGUMENT`, `UNAVAILABLE`, …,
/// as OTLP/HTTP maps them) and its words.
pub fn status_body(status: StatusCode, why: &str) -> Vec<u8> {
    let code = match status.as_u16() {
        400 | 411 | 413 | 415 => 3, // INVALID_ARGUMENT
        401 => 16,                  // UNAUTHENTICATED
        403 => 7,                   // PERMISSION_DENIED
        408 => 4,                   // DEADLINE_EXCEEDED
        429 | 507 => 8,             // RESOURCE_EXHAUSTED
        503 => 14,                  // UNAVAILABLE
        _ => 2,                     // UNKNOWN
    };
    let mut out = vec![0x08];
    varint_to(code, &mut out);
    out.push(0x12);
    varint_to(why.len() as u64, &mut out);
    out.extend_from_slice(why.as_bytes());
    out
}

/// The request's records stored: how many were not taken, and why.
async fn ingest<R: Record>(
    door: &Arc<Http>,
    tenant: Arc<Tenant>,
    req: hyper::Request<hyper::body::Incoming>,
    protobuf: bool,
) -> Result<(u64, String), Refusal> {
    let header = |name| req.headers().get(name).and_then(|v| v.to_str().ok());
    let gzip = match header(CONTENT_ENCODING).unwrap_or("identity") {
        "identity" => false,
        "gzip" => true,
        _ => {
            let why = "Content-Encoding: gzip or none";
            return refuse(StatusCode::UNSUPPORTED_MEDIA_TYPE, why);
        }
    };
    // a JSON body is built as a `Value` (~100 times its size), and held as that much: past
    // what the door's room holds of it, it is not let in (the protobuf body is as it comes)
    let most = match protobuf {
        true => MAX_REQUEST,
        false => MAX_REQUEST.min(door.most_held(JSON_FACTOR)),
    };
    // (a gzip body of JSON inflates to a sixteenth of that at most: its room is held before it
    // is known how much it holds)
    let gz_most = most / 16;
    // a body of no length said is chunked: taken up to the bound, and held as that much
    let chunked = header(hyper::header::TRANSFER_ENCODING).is_some_and(|t| t.contains("chunked"));
    let len = match (content_length(&req), chunked) {
        (Err(_), true) => most,
        (len, _) => len?,
    };
    let large = |what: &str| {
        let why = format!("a request {what} past {most} bytes");
        refuse(StatusCode::PAYLOAD_TOO_LARGE, why)
    };
    if len > most {
        return large("of");
    }
    // a compressed body is held as what it may inflate to, as well: what it says it is
    // counts for nothing of what it holds once inflated. In the body's own admission: taken
    // after it, holding it, two exporters each waited for the other's (`MC_door_room_extra_
    // after`)
    // (and a protobuf body for the strings copied out of it and what an ordinary one decodes
    // to; what is past that is taken as it decodes, `decode_held`)
    let inflating = match (protobuf, gzip) {
        (true, false) => len + (len * ORDINARY).min(ORDINARY_MOST) + ROOM_STEP,
        (true, true) => MAX_REQUEST,
        (false, false) => len * (JSON_FACTOR - 1),
        (false, true) => gz_most * JSON_FACTOR,
    };
    let (body, mut room) = door.body(req, len, inflating).await?;
    let compressed = if gzip { body.len() } else { 0 };
    let bad = |why: Bad| {
        Refusal(
            StatusCode::BAD_REQUEST,
            refusal_body(StatusCode::BAD_REQUEST, why),
        )
    };
    let inflated;
    let body = match gzip {
        false => &body[..],
        true => match gunzip(&body, if protobuf { most } else { gz_most }) {
            Err(TOO_LARGE) => return large("inflated"),
            Err(why) => return Err(bad(why)),
            Ok(b) => {
                inflated = b;
                &inflated[..]
            }
        },
    };
    let decoded = match protobuf {
        true => decode_held::<R>(door, body, compressed, &mut room),
        false => decode_json::<R>(body),
    };
    let decoded = match decoded {
        Err(TOO_MANY) => {
            let why = format!("a request of more than {MAX_SPANS} records");
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
        }
        Err(PAST_ROOM) => return refuse(StatusCode::PAYLOAD_TOO_LARGE, PAST_ROOM),
        Err(NO_ROOM) => return refuse(StatusCode::SERVICE_UNAVAILABLE, NO_ROOM),
        d => d.map_err(bad)?,
    };
    // (stored apart from the request, holding the request's room until it ends: an exporter
    // that gives up on it mid-way, and closes the connection, does not cut a span's append
    // off with its outcome unknown; its retry finds the span storing, then stored)
    let door = door.clone();
    let stored = tokio::spawn(async move {
        let _room = room;
        store(&door, &tenant, decoded.records, STORE_FOR).await
    });
    let (mut rejected, mut why) = stored.await.expect("storing records does not panic")?;
    if decoded.bad_ids > 0 {
        (rejected, why) = (rejected + decoded.bad_ids, BAD_ID.into());
    }
    Ok((rejected, why))
}

/// `decode_protobuf` of `body` (inflated from `compressed` bytes, if any), in `room`: what it
/// decodes to is counted there as it is built, as a JSON body's is at once: a value takes
/// 2 bytes on the wire and 50 times that decoded, so small bodies held far more than their
/// length (`MC_door_room_extra_uncounted`). Room past what the request holds is taken only if
/// there is some now (`Extra::Try` of `DoorRoom`): waiting for it, holding its body's, two
/// requests would each wait for the other (`MC_door_room_extra_after`); room for the most it
/// may decode to, taken with its body, would let few requests in at once.
fn decode_held<R: Record>(
    door: &Http,
    body: &[u8],
    compressed: usize,
    room: &mut Option<tokio::sync::OwnedSemaphorePermit>,
) -> Result<Decoded<R>, Bad> {
    let limit = door.admitted.limit();
    // (the body, and the strings copied out of it)
    let copies = compressed + 2 * body.len();
    let mut decoded = 0;
    let mut more = |n: usize| {
        let n = n.max(ROOM_STEP);
        decoded += n;
        if decoded > limit {
            return Err(PAST_ROOM);
        }
        // (the whole of the door's room at most, as `Meter::admit`)
        let held = room.as_ref().map_or(0, |r| r.num_permits());
        let want = (copies + decoded).min(limit).saturating_sub(held);
        let mut got = door.admitted.try_admit(want).ok_or(NO_ROOM)?;
        if let Some(had) = room.take() {
            got.merge(had);
        }
        *room = Some(got);
        Ok(n)
    };
    let out = decode_protobuf_in(body, Left::new(Some(&mut more)))?;
    // (what a gzip body was held as and did not inflate to)
    Http::shrink(room, copies + decoded);
    Ok(out)
}

/// Whether an append refused with `status` is refused however often it is sent: the event is
/// too large for its stream, or not one it takes, or the tenant is at its quota (507, which no
/// exporter sends again).
fn for_good(status: StatusCode) -> bool {
    matches!(status.as_u16(), 400 | 413 | 507)
}

/// Each record appended to its stream as `tenant`'s (`Http::append_as`), but those stored
/// already or storing (`Spans`): how many no stream could take, and why. An append refused for
/// good (`for_good`) is its record's alone, counted among those: the others are stored. One
/// refused for now is the request's answer (429 and 503 are retried): what was stored before it
/// is not again.
/// Past `deadline`, between two records, the rest is told to come back (503).
// Limitation: a record an append, one after another; appends of a stream's records in one batch
// if exporters' requests take long
async fn store<R: Record>(
    door: &Http,
    tenant: &Tenant,
    spans: Vec<R>,
    deadline: std::time::Duration,
) -> Result<(u64, String), Refusal> {
    let started = leader0_gateway::clock::now();
    let prefix = tenant.cfg.prefixes.first().map_or("", String::as_str);
    let (mut rejected, mut why) = (0, String::new());
    // (the streams an owner has: asked about once, not a record each)
    let mut owned = std::collections::BTreeSet::new();
    'records: for s in spans {
        if leader0_gateway::clock::elapsed(started) >= deadline {
            let why = "the request's records took past their deadline: send it again for the rest";
            return refuse(StatusCode::SERVICE_UNAVAILABLE, why);
        }
        let stream = match stream_of(prefix, &s) {
            Ok(stream) => stream,
            Err(no) => {
                (rejected, why) = (rejected + 1, no.into());
                continue;
            }
        };
        // (before what the door remembers: a token that does not write is told so, whatever
        // was stored)
        if !tenant.cfg.writes(&stream) {
            return refuse(StatusCode::FORBIDDEN, format!("forbidden: {stream}"));
        }
        let body = Bytes::from(serde_json::to_vec(&s.json()).expect("JSON"));
        let otlp = door.part::<Otlp>();
        // its stream, then a routed tenant's span its route stream too, each once by its own
        // key: the answer is 200 only once both hold it (`TraceRouter`'s `ack_after_both`)
        let route = (s.trace().and_then(|t| otlp.route.stream(prefix, t)))
            .and_then(|r| Some((r, Bytes::from(s.route_body()?))));
        let own = [(stream, body)].into_iter().map(|(to, b)| (to, b, false));
        for (to, body, own) in own.chain(route.map(|(to, b)| (to, b, true))) {
            let key = s.digest(&to, &body);
            let begun = otlp.spans.lock().of(prefix).begin(key);
            let mut storing = match begun {
                Begin::Stored => continue,
                Begin::Storing => {
                    let why =
                        "a record of this request is being stored by an earlier try: try again";
                    return refuse(StatusCode::SERVICE_UNAVAILABLE, why);
                }
                Begin::New => Storing {
                    spans: &otlp.spans,
                    tenant: prefix,
                    key,
                    ok: false,
                },
            };
            // (in the request's room: its body's and what it inflates to, `Http::body`)
            let stored = match own {
                _ if owned.contains(&to) => Err(None),
                false => door.append_as_held(tenant, &to, body).await.map_err(Some),
                true => door.append_own(&to, body).await.map_err(Some),
            };
            let no = match stored {
                Ok(_) => {
                    storing.ok = true;
                    continue;
                }
                Err(Some(Refusal(status, body))) if for_good(status) => {
                    body["error"].as_str().unwrap_or("refused").to_string()
                }
                // (a tenant past its rate is told so, and costs the nodes no question)
                Err(Some(refusal))
                    if refusal.0 == StatusCode::TOO_MANY_REQUESTS || !door.has_owner(&to).await =>
                {
                    return Err(refusal);
                }
                Err(_) => {
                    let no = format!("{to} has an owner, which alone writes to it");
                    owned.insert(to);
                    no
                }
            };
            (rejected, why) = (rejected + 1, no);
            continue 'records;
        }
    }
    Ok((rejected, why))
}

#[cfg(kani)]
mod proofs {
    use super::*;

    // (The whole of `decode_protobuf` is not proved: each nested message, and each value in
    // a value, costs CBMC a copy of every loop below it to the unwind bound, whatever the
    // input's length; 3 bytes ran past 25 minutes and 10 GB. Every byte it reads goes through
    // `varint` and `fields`, proved here; what it makes of them is `props`'.)

    /// `varint` never panics, and reads what a reference reads: the 7-bit groups of the
    /// bytes up to the first under 0x80, at most ten, the tenth holding one bit.
    #[kani::proof]
    #[kani::unwind(12)]
    fn varint_reads_what_a_reference_reads() {
        let b: [u8; 11] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let mut rest = &b[..n];
        let got = varint(&mut rest);
        let end = b[..n].iter().position(|&c| c < 0x80);
        match end {
            Some(i) if i < 9 || (i == 9 && b[9] <= 1) => {
                let want = (0..=i).fold(0u64, |x, j| x | ((b[j] & 0x7f) as u64) << (7 * j));
                assert!(got == Ok(want) && rest.len() == n - i - 1);
            }
            _ => assert!(got.is_err()),
        }
    }

    /// `maybe_id` (a log record's ids, which may be none) never panics, and takes
    /// none for no bytes or all zeros, the bytes for exactly its length, and
    /// refuses any other length.
    #[kani::proof]
    #[kani::unwind(19)]
    fn an_id_that_may_be_none_is_none_its_length_or_refused() {
        let b: [u8; 17] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        match (maybe_id::<16>(&b[..n]), n) {
            (Ok(None), 0) => {}
            (Ok(None), 16) => assert!(b[..16].iter().all(|&x| x == 0)),
            (Ok(Some(id)), 16) => assert!(id[..] == b[..16] && id.iter().any(|&x| x != 0)),
            (Err(_), _) => assert!(n != 0 && n != 16),
            _ => panic!("another answer"),
        }
    }

    /// `fields` never panics, and the values it gives take no more than the message's bytes
    /// between them: a length the network says is never taken past the end.
    #[kani::proof]
    #[kani::unwind(11)]
    fn fields_take_only_bytes_of_the_message() {
        let b: [u8; 8] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let mut taken = 0;
        for f in fields(&b[..n]) {
            let Ok((number, w)) = f else { break };
            assert!(number >= 1 && number < 1 << 29);
            if let Wire::Len(x) = w {
                taken += x.len();
                assert!(taken < n);
            }
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use base64::Engine;
    use proptest::prelude::*;

    /// The decoders as these tests read them: a span with a bad id is refused (where the
    /// route takes the others and names it in `partialSuccess`).
    fn pb_records<R: Record>(b: &[u8]) -> Result<Vec<R>, Bad> {
        let d = decode_protobuf(b)?;
        if d.bad_ids > 0 {
            return Err(BAD_ID);
        }
        Ok(d.records)
    }

    fn js_records<R: Record>(b: &[u8]) -> Result<Vec<R>, Bad> {
        let d = decode_json(b)?;
        if d.bad_ids > 0 {
            return Err(BAD_ID);
        }
        Ok(d.records)
    }

    fn pb_spans(b: &[u8]) -> Result<Vec<Span>, Bad> {
        pb_records(b)
    }

    fn js_spans(b: &[u8]) -> Result<Vec<Span>, Bad> {
        js_records(b)
    }

    // ---- an exporter's encodings, for the tests ----

    fn varint(mut x: u64, out: &mut Vec<u8>) {
        while x >= 0x80 {
            out.push(x as u8 | 0x80);
            x >>= 7;
        }
        out.push(x as u8);
    }

    fn tag(field: u32, wire: u8, out: &mut Vec<u8>) {
        varint(((field as u64) << 3) | wire as u64, out);
    }

    fn len(field: u32, b: &[u8], out: &mut Vec<u8>) {
        tag(field, 2, out);
        varint(b.len() as u64, out);
        out.extend_from_slice(b);
    }

    fn pb_value(v: &Value) -> Vec<u8> {
        let mut o = vec![];
        tag(8, 0, &mut o); // (unknown: skipped)
        varint(1, &mut o);
        match v {
            Value::Empty => {}
            Value::Str(s) => len(1, s.as_bytes(), &mut o),
            Value::Bool(b) => {
                tag(2, 0, &mut o);
                varint(*b as u64, &mut o);
            }
            Value::Int(i) => {
                tag(3, 0, &mut o);
                varint(*i as u64, &mut o);
            }
            Value::Double(d) => {
                tag(4, 1, &mut o);
                o.extend_from_slice(&d.to_le_bytes());
            }
            Value::Array(a) => {
                let mut inner = vec![];
                a.iter().for_each(|v| len(1, &pb_value(v), &mut inner));
                len(5, &inner, &mut o);
            }
            Value::Map(m) => {
                let mut inner = vec![];
                m.iter().for_each(|(k, v)| len(1, &pb_kv(k, v), &mut inner));
                len(6, &inner, &mut o);
            }
            Value::Bytes(b) => len(7, b, &mut o),
        }
        o
    }

    fn pb_kv(k: &str, v: &Value) -> Vec<u8> {
        let mut o = vec![];
        tag(3, 0, &mut o); // (unknown: skipped)
        varint(7, &mut o);
        len(1, k.as_bytes(), &mut o);
        len(2, &pb_value(v), &mut o);
        o
    }

    fn pb_span(s: &Span) -> Vec<u8> {
        let mut o = vec![];
        len(1, &s.trace_id, &mut o);
        len(2, &s.span_id, &mut o);
        len(3, b"tracestate=1", &mut o); // (not kept)
        if let Some(p) = s.parent_span_id {
            len(4, &p, &mut o);
        }
        len(5, s.name.as_bytes(), &mut o);
        tag(6, 0, &mut o);
        varint(s.kind as i64 as u64, &mut o);
        tag(7, 1, &mut o);
        o.extend_from_slice(&s.start_ns.to_le_bytes());
        tag(8, 1, &mut o);
        o.extend_from_slice(&s.end_ns.to_le_bytes());
        for (k, v) in &s.attributes {
            len(9, &pb_kv(k, v), &mut o);
        }
        // (the dropped count said in parts: the span's, its first event's and its first link's)
        let (span_dropped, event_dropped, link_dropped) = dropped_parts(s);
        tag(10, 0, &mut o);
        varint(span_dropped as u64, &mut o);
        for (i, e) in s.events.iter().enumerate() {
            let mut x = vec![];
            tag(1, 1, &mut x);
            x.extend_from_slice(&e.time_ns.to_le_bytes());
            len(2, e.name.as_bytes(), &mut x);
            len(5, b"x", &mut x); // (unknown: skipped)
            (e.attributes.iter()).for_each(|(k, v)| len(3, &pb_kv(k, v), &mut x));
            if i == 0 {
                tag(4, 0, &mut x);
                varint(event_dropped as u64, &mut x);
            }
            len(11, &x, &mut o);
        }
        for (i, l) in s.links.iter().enumerate() {
            let mut x = vec![];
            len(1, &l.trace_id, &mut x);
            len(2, &l.span_id, &mut x);
            len(3, b"k=v", &mut x); // (its trace state: not kept)
            (l.attributes.iter()).for_each(|(k, v)| len(4, &pb_kv(k, v), &mut x));
            if i == 0 {
                tag(5, 0, &mut x);
                varint(link_dropped as u64, &mut x);
            }
            len(13, &x, &mut o);
        }
        tag(12, 0, &mut o);
        varint(s.dropped_events as u64, &mut o);
        tag(14, 0, &mut o);
        varint(s.dropped_links as u64, &mut o);
        let mut status = vec![];
        len(1, b"unknown", &mut status);
        len(2, s.status_message.as_bytes(), &mut status);
        tag(3, 0, &mut status);
        varint(s.status_code as i64 as u64, &mut status);
        len(15, &status, &mut o);
        tag(16, 5, &mut o); // flags (not kept)
        o.extend_from_slice(&1u32.to_le_bytes());
        o
    }

    /// A span's dropped count as an exporter may say it: some on its first event, some on its
    /// first link, the rest on the span (the door adds them up).
    fn dropped_parts(s: &Span) -> (u32, u32, u32) {
        let d = s.dropped_attributes;
        let e = if s.events.is_empty() { 0 } else { d / 3 };
        let l = if s.links.is_empty() { 0 } else { d / 3 };
        (d - e - l, e, l)
    }

    /// The spans in `groups` resource spans of one scope spans each.
    fn protobuf(spans: &[Span], groups: usize) -> Vec<u8> {
        let resources: Vec<_> = spans.iter().map(|s| &s.resource[..]).collect();
        let records: Vec<_> = spans.iter().map(pb_span).collect();
        pb_request(&records, &resources, groups)
    }

    /// Records encoded, with their resources, in `groups` resources of one scope each.
    fn pb_request(records: &[Vec<u8>], resources: &[&[(String, Value)]], groups: usize) -> Vec<u8> {
        let mut out = vec![];
        let n = records.len().div_ceil(groups).max(1);
        for (part, rs) in records.chunks(n).zip(resources.chunks(n)) {
            let mut scope = vec![];
            len(1, b"\x0a\x01s", &mut scope); // (a scope, named)
            part.iter().for_each(|s| len(2, s, &mut scope));
            let mut resource = vec![];
            for (k, v) in rs[0].iter() {
                len(1, &pb_kv(k, v), &mut resource);
            }
            let mut rs = vec![];
            len(1, &resource, &mut rs);
            len(2, &scope, &mut rs);
            len(3, b"https://opentelemetry.io/schemas/1.26.0", &mut rs); // (its schema_url: not kept)
            len(1, &rs, &mut out);
        }
        out
    }

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    /// A 64-bit number as a string or a number, as an exporter may send it.
    fn n(x: impl ToString + Into<serde_json::Value>, string: bool) -> serde_json::Value {
        match string {
            true => serde_json::Value::String(x.to_string()),
            false => x.into(),
        }
    }

    fn js_value(v: &Value, strings: bool) -> serde_json::Value {
        use serde_json::json;
        match v {
            Value::Empty => json!({}),
            Value::Str(s) => json!({ "stringValue": s }),
            Value::Bool(b) => json!({ "boolValue": b }),
            Value::Int(i) => json!({ "intValue": n(*i, strings) }),
            Value::Double(d) => json!({ "doubleValue": d }),
            Value::Bytes(b) => {
                json!({ "bytesValue": base64::engine::general_purpose::STANDARD.encode(b) })
            }
            Value::Array(a) => {
                let values: Vec<_> = a.iter().map(|v| js_value(v, strings)).collect();
                json!({ "arrayValue": { "values": values } })
            }
            Value::Map(m) => {
                let values: Vec<_> = m.iter().map(|(k, v)| js_kv(k, v, strings)).collect();
                json!({ "kvlistValue": { "values": values } })
            }
        }
    }

    /// (a key-value of no value has none, where an array's empty value is `{}`)
    fn js_kv(k: &str, v: &Value, strings: bool) -> serde_json::Value {
        match v {
            Value::Empty => serde_json::json!({ "key": k }),
            v => serde_json::json!({ "key": k, "value": js_value(v, strings) }),
        }
    }

    fn json(spans: &[Span], strings: bool) -> Vec<u8> {
        let resource: Vec<_> = (spans.first().map(|s| &s.resource[..]).unwrap_or_default())
            .iter()
            .map(|(k, v)| js_kv(k, v, strings))
            .collect();
        let spans: Vec<_> = spans
            .iter()
            .map(|s| {
                let attributes: Vec<_> = s
                    .attributes
                    .iter()
                    .map(|(k, v)| js_kv(k, v, strings))
                    .collect();
                let mut j = serde_json::json!({
                    "traceId": hex(&s.trace_id),
                    "spanId": hex(&s.span_id),
                    "name": s.name,
                    "kind": s.kind,
                    "startTimeUnixNano": n(s.start_ns, strings),
                    "endTimeUnixNano": n(s.end_ns, strings),
                    "attributes": attributes,
                    "status": { "code": s.status_code, "message": s.status_message },
                    "flags": 1,
                    "droppedAttributesCount": dropped_parts(s).0,
                    "droppedEventsCount": s.dropped_events,
                    "droppedLinksCount": s.dropped_links,
                    "events": s.events.iter().enumerate().map(|(i, e)| serde_json::json!({
                        "timeUnixNano": n(e.time_ns, strings),
                        "name": e.name,
                        "attributes": e.attributes.iter().map(|(k, v)| js_kv(k, v, strings)).collect::<Vec<_>>(),
                        "droppedAttributesCount": if i == 0 { dropped_parts(s).1 } else { 0 },
                    })).collect::<Vec<_>>(),
                    "links": s.links.iter().enumerate().map(|(i, l)| serde_json::json!({
                        "traceId": hex(&l.trace_id),
                        "spanId": hex(&l.span_id),
                        "traceState": "k=v",
                        "attributes": l.attributes.iter().map(|(k, v)| js_kv(k, v, strings)).collect::<Vec<_>>(),
                        "droppedAttributesCount": if i == 0 { dropped_parts(s).2 } else { 0 },
                    })).collect::<Vec<_>>(),
                });
                if let Some(p) = s.parent_span_id {
                    j["parentSpanId"] = hex(&p).into();
                }
                j
            })
            .collect();
        let req = serde_json::json!({ "resourceSpans": [{
            "resource": { "attributes": resource },
            "scopeSpans": [{ "scope": { "name": "s" }, "spans": spans }],
        }]});
        serde_json::to_vec(&req).unwrap()
    }

    // ---- the spans an exporter sends ----

    fn value() -> impl Strategy<Value = Value> {
        let leaf = prop_oneof![
            Just(Value::Empty),
            ".{0,8}".prop_map(Value::Str),
            any::<bool>().prop_map(Value::Bool),
            any::<i64>().prop_map(Value::Int),
            (-1e9f64..1e9).prop_map(Value::Double),
            proptest::collection::vec(any::<u8>(), 0..8).prop_map(Value::Bytes),
        ];
        leaf.prop_recursive(3, 12, 4, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
                proptest::collection::vec(("[a-z]{1,4}", inner), 0..4).prop_map(Value::Map),
            ]
        })
    }

    fn key() -> impl Strategy<Value = String> {
        let typed: Vec<&str> = TYPED.iter().map(|(a, _)| *a).collect();
        prop_oneof![
            proptest::sample::select(typed).prop_map(String::from),
            proptest::sample::select(&["gen_ai.input.messages", "gen_ai.prompt.0.content"][..])
                .prop_map(String::from),
            "[a-z.]{1,12}",
        ]
    }

    fn attributes(most: usize) -> impl Strategy<Value = Vec<(String, Value)>> {
        proptest::collection::vec((key(), value()), 0..most)
    }

    fn event() -> impl Strategy<Value = Event> {
        (any::<u64>(), ".{0,8}", attributes(3)).prop_map(|(time_ns, name, attributes)| Event {
            time_ns,
            name,
            attributes,
        })
    }

    fn link() -> impl Strategy<Value = Link> {
        (any::<[u8; 16]>(), any::<[u8; 8]>(), attributes(3)).prop_map(
            |(trace_id, span_id, attributes)| Link {
                trace_id,
                span_id,
                attributes,
            },
        )
    }

    fn span() -> impl Strategy<Value = Span> {
        (
            (
                any::<[u8; 16]>(),
                any::<[u8; 8]>(),
                any::<Option<[u8; 8]>>(),
            ),
            (
                ".{0,12}",
                0i32..6,
                any::<u64>(),
                any::<u64>(),
                0i32..3,
                ".{0,8}",
            ),
            (
                attributes(6),
                any::<u32>(),
                proptest::collection::vec(event(), 0..3),
                proptest::collection::vec(link(), 0..2),
                any::<(u32, u32)>(),
            ),
        )
            .prop_map(
                |(
                    (t, s, p),
                    (name, kind, a, b, code, msg),
                    (
                        attributes,
                        dropped_attributes,
                        events,
                        links,
                        (dropped_events, dropped_links),
                    ),
                )| Span {
                    trace_id: t,
                    span_id: s,
                    parent_span_id: p,
                    name,
                    kind,
                    start_ns: a,
                    end_ns: b,
                    status_code: code,
                    status_message: msg,
                    attributes,
                    dropped_attributes,
                    events,
                    dropped_events,
                    links,
                    dropped_links,
                    resource: Default::default(),
                },
            )
    }

    proptest! {
        /// Why (E3): a span's resource (`service.name`, the host, the deployment) is what an
        /// operator groups traces by; it reaches the stored event whole, in either encoding,
        /// each request's own resource on its spans.
        #[test]
        fn a_span_s_resource_reaches_its_stored_event(
            spans in proptest::collection::vec(span(), 1..4),
            resource in proptest::collection::vec((key(), value()), 0..4),
            strings in any::<bool>(),
        ) {
            let spans: Vec<Span> = spans.into_iter().map(|s| Span { resource: resource.clone().into(), ..s }).collect();
            let want = kept(spans.clone());
            prop_assert_eq!(pb_spans(&protobuf(&spans, 1)), Ok(want.clone()));
            prop_assert_eq!(js_spans(&json(&spans, strings)), Ok(want.clone()));
            let stored = span_json(&want[0]);
            prop_assert_eq!(&stored["version"], &serde_json::json!(SPAN_VERSION));
            let r = stored["resource"].as_object().unwrap();
            for (k, v) in &resource {
                prop_assert!(r.get(k) == Some(&value_json(v)) || resource.iter().filter(|x| &x.0 == k).count() > 1, "{}", k);
            }
        }
    }

    // ---- log records ----

    fn pb_log(l: &Log) -> Vec<u8> {
        let mut o = vec![];
        tag(1, 1, &mut o);
        o.extend_from_slice(&l.time_ns.to_le_bytes());
        tag(11, 1, &mut o);
        o.extend_from_slice(&l.observed_ns.to_le_bytes());
        tag(2, 0, &mut o);
        varint(l.severity_number as i64 as u64, &mut o);
        len(3, l.severity_text.as_bytes(), &mut o);
        len(5, &pb_value(&l.body), &mut o);
        l.attributes
            .iter()
            .for_each(|(k, v)| len(6, &pb_kv(k, v), &mut o));
        tag(7, 0, &mut o);
        varint(l.dropped_attributes as u64, &mut o);
        tag(8, 5, &mut o); // flags (not kept)
        o.extend_from_slice(&1u32.to_le_bytes());
        if let Some(t) = l.trace_id {
            len(9, &t, &mut o);
        }
        if let Some(s) = l.span_id {
            len(10, &s, &mut o);
        }
        len(12, l.event_name.as_bytes(), &mut o);
        o
    }

    fn pb_logs(logs: &[Log], groups: usize) -> Vec<u8> {
        let resources: Vec<_> = logs.iter().map(|l| &l.resource[..]).collect();
        let records: Vec<_> = logs.iter().map(pb_log).collect();
        pb_request(&records, &resources, groups)
    }

    fn js_logs(logs: &[Log], strings: bool) -> Vec<u8> {
        let resource: Vec<_> = (logs.first().map(|s| &s.resource[..]).unwrap_or_default())
            .iter()
            .map(|(k, v)| js_kv(k, v, strings))
            .collect();
        let records: Vec<_> = logs
            .iter()
            .map(|l| {
                serde_json::json!({
                    "timeUnixNano": n(l.time_ns, strings),
                    "observedTimeUnixNano": n(l.observed_ns, strings),
                    "severityNumber": l.severity_number,
                    "severityText": l.severity_text,
                    "body": js_value(&l.body, strings),
                    "attributes": l.attributes.iter().map(|(k, v)| js_kv(k, v, strings)).collect::<Vec<_>>(),
                    "droppedAttributesCount": l.dropped_attributes,
                    "flags": 1,
                    "traceId": l.trace_id.map_or(String::new(), |t| hex(&t)),
                    "spanId": l.span_id.map_or(String::new(), |s| hex(&s)),
                    "eventName": l.event_name,
                })
            })
            .collect();
        let req = serde_json::json!({ "resourceLogs": [{
            "resource": { "attributes": resource },
            "scopeLogs": [{ "scope": { "name": "s" }, "logRecords": records }],
        }]});
        serde_json::to_vec(&req).unwrap()
    }

    fn log() -> impl Strategy<Value = Log> {
        (
            (any::<u64>(), any::<u64>(), 0i32..25, ".{0,6}", ".{0,10}"),
            (value(), attributes(4), any::<u32>()),
            (any::<Option<[u8; 16]>>(), any::<Option<[u8; 8]>>()),
        )
            .prop_map(
                |(
                    (time_ns, observed_ns, severity_number, severity_text, event_name),
                    (body, attributes, dropped_attributes),
                    (trace_id, span_id),
                )| Log {
                    time_ns,
                    observed_ns,
                    severity_number,
                    severity_text,
                    event_name,
                    body,
                    attributes,
                    dropped_attributes,
                    trace_id,
                    span_id,
                    resource: Default::default(),
                },
            )
    }

    proptest! {
        /// Why: GenAI instrumentations write message content in log records, each with the
        /// trace and span it was written in; a log record is the same record, with its ids,
        /// body and every attribute, in either encoding, and a request cut short or damaged
        /// stores none that was not sent.
        #[test]
        fn log_records_decode_the_same_from_json_and_protobuf(
            logs in proptest::collection::vec(log(), 1..4),
            resource in attributes(3),
            groups in 1usize..3,
            strings in any::<bool>(),
            cut in any::<proptest::sample::Index>(),
        ) {
            let logs: Vec<Log> = logs.into_iter().map(|l| Log { resource: resource.clone().into(), ..l }).collect();
            let pb = pb_logs(&logs, groups);
            prop_assert_eq!(pb_records::<Log>(&pb), Ok(logs.clone()));
            prop_assert_eq!(js_records::<Log>(&js_logs(&logs, strings)), Ok(logs.clone()));
            if let Ok(got) = pb_records::<Log>(&pb[..cut.index(pb.len())]) {
                prop_assert!(logs.starts_with(&got) && got.len() < logs.len());
            }
            let js = js_logs(&logs, strings);
            prop_assert!(js_records::<Log>(&js[..cut.index(js.len())]).is_err());
        }

        /// Why: the bytes are the network's: no input panics the log records' decoders.
        #[test]
        fn any_bytes_are_log_records_or_refused(b in proptest::collection::vec(any::<u8>(), 0..64)) {
            let _ = pb_records::<Log>(&b);
            let _ = js_records::<Log>(&b);
        }
    }

    /// Why: a log record's ids are what joins it to its span: a trace id of other than 16
    /// bytes, or a span id of other than 8, is not taken (none at all is: a log record need not
    /// be in a span), and a span's link of bad ids is the span's.
    #[test]
    fn a_log_record_or_link_of_bad_ids_is_not_taken() {
        let mut o = vec![];
        len(9, &[1; 15], &mut o);
        let (mut scope, mut rs, mut req) = (vec![], vec![], vec![]);
        len(2, &o, &mut scope);
        len(2, &[], &mut scope); // (a record of no ids: taken)
        len(2, &scope, &mut rs);
        len(1, &rs, &mut req);
        let d = decode_protobuf::<Log>(&req).unwrap();
        assert_eq!((d.records.len(), d.bad_ids), (1, 1));
        let r = serde_json::json!({ "resourceLogs": [{ "scopeLogs": [{ "logRecords": [
            { "traceId": "ab".repeat(16), "spanId": "cd".repeat(7) }, {},
        ]}]}]});
        let d = decode_json::<Log>(&serde_json::to_vec(&r).unwrap()).unwrap();
        assert_eq!((d.records.len(), d.bad_ids), (1, 1));
        let mut s = Span {
            trace_id: [1; 16],
            span_id: [2; 8],
            links: vec![Link::default()],
            ..Span::default()
        };
        // (a trace id cut short; a good trace id with no span id)
        for trace in [&[1; 15][..], &[1; 16]] {
            let mut pb = pb_span(&s);
            let mut link = vec![];
            len(1, trace, &mut link);
            len(13, &link, &mut pb);
            let (mut scope, mut rs, mut req) = (vec![], vec![], vec![]);
            len(2, &pb, &mut scope);
            len(2, &scope, &mut rs);
            len(1, &rs, &mut req);
            let d = decode_protobuf::<Span>(&req).unwrap();
            assert_eq!((d.records.len(), d.bad_ids), (0, 1));
        }
        s.links[0].trace_id = [3; 16];
        assert_eq!(
            pb_spans(&protobuf(std::slice::from_ref(&s), 1)),
            Ok(vec![s])
        );
        let r = serde_json::json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": [
            { "traceId": "ab".repeat(16), "spanId": "cd".repeat(8), "links": [{ "traceId": "ab".repeat(16) }] },
        ]}]}]});
        let d = decode_json::<Span>(&serde_json::to_vec(&r).unwrap()).unwrap();
        assert_eq!((d.records.len(), d.bad_ids), (0, 1));
    }

    proptest! {
        /// Why: an event or a link is 2 bytes on the wire and far more
        /// stored; a span of a million took the door to 1.6 GB. A span keeps `MAX_EVENTS`
        /// events and as many links, in either encoding; those past it are dropped and
        /// counted, with those its SDK said it dropped.
        #[test]
        fn a_span_s_events_and_links_past_their_bound_are_dropped_and_counted(
            events in 0..300usize,
            links in 0..300usize,
            said in 0..9u32,
            strings in any::<bool>(),
        ) {
            let link = Link { trace_id: [3; 16], span_id: [4; 8], ..Link::default() };
            let spans = [Span {
                trace_id: [1; 16],
                span_id: [2; 8],
                events: vec![Event::default(); events],
                links: vec![link; links],
                dropped_events: said,
                dropped_links: said,
                ..Span::default()
            }];
            let kept = |n: usize| n.min(MAX_EVENTS);
            let dropped = |n: usize| Some((n - kept(n)) as u64 + u64::from(said));
            for got in [pb_spans(&protobuf(&spans, 1)), js_spans(&json(&spans, strings))] {
                let got = got.unwrap();
                prop_assert_eq!((got[0].events.len(), got[0].links.len()), (kept(events), kept(links)));
                let j = span_json(&got[0]);
                prop_assert_eq!(j["droppedEventsCount"].as_u64(), dropped(events));
                prop_assert_eq!(j["droppedLinksCount"].as_u64(), dropped(links));
            }
        }
    }

    /// Why: a value is 2 bytes on the wire and ~100 decoded: a request of
    /// `MAX_REQUEST` bytes of empty attributes took ~800 MB. A request of `MAX_VALUES` values
    /// is taken; of one more, refused as too large, in either encoding.
    #[test]
    fn a_request_of_more_values_than_its_bound_is_refused() {
        for (n, taken) in [(MAX_VALUES, true), (MAX_VALUES + 1, false)] {
            // (an attribute of no value is one value: its key)
            let s = Span {
                attributes: vec![(String::new(), Value::Empty); n],
                ..Span::default()
            };
            let want = if taken { Ok(1) } else { Err(TOO_LARGE) };
            let spans = std::slice::from_ref(&s);
            assert_eq!(pb_spans(&protobuf(spans, 1)).map(|s| s.len()), want);
            assert_eq!(js_spans(&json(spans, false)).map(|s| s.len()), want);
        }
    }

    /// The bytes the lists of `kv` take, and how many values are in them.
    fn lists(kv: &[(String, Value)], capacity: usize) -> (usize, usize) {
        let of = |v: &Value| match v {
            Value::Map(m) => lists(m, m.capacity()),
            Value::Array(a) => array(a, a.capacity()),
            _ => (0, 0),
        };
        fn array(a: &[Value], capacity: usize) -> (usize, usize) {
            let own = (capacity * size_of::<Value>(), a.len());
            a.iter().fold(own, |(b, n), v| {
                let (x, y) = match v {
                    Value::Map(m) => lists(m, m.capacity()),
                    Value::Array(a) => array(a, a.capacity()),
                    _ => (0, 0),
                };
                (b + x, n + y)
            })
        }
        let own = (capacity * size_of::<(String, Value)>(), kv.len());
        kv.iter().fold(own, |(b, n), (_, v)| {
            let (x, y) = of(v);
            (b + x, n + y)
        })
    }

    /// The bytes `records` were decoded to, their strings' own left out.
    fn decoded_to(records: &Vec<Span>) -> usize {
        let (mut bytes, mut values) = (records.capacity() * size_of::<Span>(), 0);
        let mut add = |(b, n): (usize, usize)| (bytes, values) = (bytes + b, values + n);
        // (one group: one resource, shared)
        if let Some(s) = records.first() {
            add(lists(&s.resource, s.resource.capacity()));
        }
        for s in records {
            add(lists(&s.attributes, s.attributes.capacity()));
            add((s.events.capacity() * size_of::<Event>(), s.events.len()));
            add((s.links.capacity() * size_of::<Link>(), s.links.len()));
            (s.events.iter()).for_each(|e| add(lists(&e.attributes, e.attributes.capacity())));
            (s.links.iter()).for_each(|l| add(lists(&l.attributes, l.attributes.capacity())));
        }
        bytes + values * VALUE
    }

    proptest! {
        /// Why: what a request's values take decoded is many times their bytes on the wire, and
        /// the door's room must know of it before it is built: whatever the spans, what was
        /// asked for is what they came to, and with a byte less than that the request stops
        /// there, told there is no room.
        #[test]
        fn a_request_takes_room_for_what_it_decodes_to(
            spans in proptest::collection::vec(span(), 0..6), less in 1usize..2000,
        ) {
            let b = protobuf(&spans, 1);
            let mut taken = 0;
            let mut give = |n: usize| {
                taken += n;
                Ok(n)
            };
            let got = decode_protobuf_in::<Span>(&b, Left::new(Some(&mut give))).unwrap();
            prop_assert_eq!(got.records.len(), spans.len());
            let want = decoded_to(&got.records);
            prop_assert_eq!(taken, want);
            // (room given in steps past what is asked is used before more is asked for)
            let (mut asked, mut given) = (0, 0);
            let mut give = |n: usize| {
                asked += 1;
                given += n + 1000;
                Ok(n + 1000)
            };
            decode_protobuf_in::<Span>(&b, Left::new(Some(&mut give))).unwrap();
            prop_assert!(asked <= 1 + want / 1000 && given >= want, "{} {} {}", asked, given, want);
            if want > 0 {
                let mut left = want.saturating_sub(less);
                let mut give = |n: usize| {
                    left = left.checked_sub(n).ok_or(NO_ROOM)?;
                    Ok(n)
                };
                let got = decode_protobuf_in::<Span>(&b, Left::new(Some(&mut give)));
                prop_assert_eq!(got.err(), Some(NO_ROOM));
            }
        }
    }

    /// Why: an all-zero trace or span id is OTLP's "none": a log record of
    /// them is in no trace (no `traces/000…` stream), and a span of an all-zero parent is a
    /// root, in either encoding.
    #[test]
    fn an_id_of_zeros_is_none() {
        let mut o = vec![];
        len(9, &[0; 16], &mut o);
        len(10, &[0; 8], &mut o);
        let (mut scope, mut rs, mut req) = (vec![], vec![], vec![]);
        len(2, &o, &mut scope);
        len(2, &scope, &mut rs);
        len(1, &rs, &mut req);
        let r = serde_json::json!({ "resourceLogs": [{ "scopeLogs": [{ "logRecords": [
            { "traceId": "0".repeat(32), "spanId": "0".repeat(16) },
        ]}]}]});
        for got in [
            pb_records::<Log>(&req),
            js_records::<Log>(&serde_json::to_vec(&r).unwrap()),
        ] {
            let l = &got.unwrap()[0];
            assert_eq!((l.trace_id, l.span_id), (None, None));
            assert_eq!(
                stream_of("acme", l),
                Ok("acme/services/unknown_service".into())
            );
        }
        let mut s = Span {
            trace_id: [1; 16],
            span_id: [2; 8],
            parent_span_id: Some([0; 8]),
            ..Span::default()
        };
        let spans = [s.clone()];
        s.parent_span_id = None;
        assert_eq!(pb_spans(&protobuf(&spans, 1)), Ok(vec![s.clone()]));
        assert_eq!(js_spans(&json(&spans, false)), Ok(vec![s]));
    }

    // ---- message content, from every place it is sent ----

    fn s(x: &str) -> Value {
        Value::Str(x.into())
    }

    fn map(kv: &[(&str, Value)]) -> Value {
        Value::Map(kv.iter().map(|(k, v)| (k.to_string(), v.clone())).collect())
    }

    /// Where a call's messages were sent: each source an instrumentation uses.
    #[derive(Clone, Copy, Debug)]
    enum Source {
        /// `gen_ai.{input,output}.messages`, a JSON string (the semantic conventions' own).
        Semconv,
        /// The same, as an array of maps.
        SemconvArray,
        /// `gen_ai.{system,user,assistant,tool}.message` and `gen_ai.choice` span events.
        Events,
        /// A `gen_ai.client.inference.operation.details` span event.
        Details,
        /// `gen_ai.prompt` and `gen_ai.completion`, JSON strings (older conventions).
        Legacy,
        /// The same as plain text, no JSON: one message each.
        LegacyText,
        /// `gen_ai.content.prompt` and `gen_ai.content.completion` span events holding them.
        ContentEvents,
        /// The message and choice events with their content in a `gen_ai.event.content`
        /// attribute, a JSON string.
        EventContent,
        /// `gen_ai.prompt.<i>.role`, `.content`, `gen_ai.completion.<i>.…` (OpenLLMetry).
        Indexed,
        /// Log records of the events' names (named in `event_name`, or in an `event.name`
        /// attribute), their content in the body.
        Logs,
    }

    /// What is sent for `input` (role, text) and `output` (text, finish reason) from `source`,
    /// and the messages it is to be stored as: the conventions' `{role, parts}`, each text a
    /// part, a reply's finish reason (and an event's index) beside.
    fn sent(
        source: Source,
        input: &[(String, String)],
        output: &[(String, String)],
    ) -> (Span, Vec<Log>, Vec<Json>, Vec<Json>) {
        use serde_json::json;
        let part = |t: &str| json!([{ "type": "text", "content": t }]);
        // (plain text is one message, of the side's role: no JSON, so none parses as a list)
        let (text_in, text_out);
        let (input, output) = match source {
            Source::LegacyText => {
                text_in = [("user".to_string(), format!("say: {}", input[0].1))];
                text_out = [(format!("said: {}", output[0].0), String::new())];
                (&text_in[..], &text_out[..])
            }
            _ => (input, output),
        };
        let want_in: Vec<Json> = input
            .iter()
            .map(|(r, t)| json!({ "role": r, "parts": part(t) }))
            .collect();
        let mut want_out: Vec<Json> = output
            .iter()
            .map(|(t, f)| match source {
                Source::LegacyText => json!({ "role": "assistant", "parts": part(t) }),
                _ => json!({ "role": "assistant", "parts": part(t), "finish_reason": f }),
            })
            .collect();
        let mut span = Span {
            trace_id: [7; 16],
            span_id: [8; 8],
            attributes: vec![("server.address".into(), s("api.example.com"))],
            ..Span::default()
        };
        let mut logs = vec![];
        let a = &mut span.attributes;
        let semconv = |w: &[Json]| s(&Json::from(w.to_vec()).to_string());
        let parts_value =
            |t: &str| Value::Array(vec![map(&[("type", s("text")), ("content", s(t))])]);
        match source {
            Source::Semconv => {
                a.push(("gen_ai.input.messages".into(), semconv(&want_in)));
                a.push(("gen_ai.output.messages".into(), semconv(&want_out)));
            }
            Source::SemconvArray => {
                let i = input
                    .iter()
                    .map(|(r, t)| map(&[("role", s(r)), ("parts", parts_value(t))]));
                let o = output.iter().map(|(t, f)| {
                    map(&[
                        ("role", s("assistant")),
                        ("parts", parts_value(t)),
                        ("finish_reason", s(f)),
                    ])
                });
                a.push(("gen_ai.input.messages".into(), Value::Array(i.collect())));
                a.push(("gen_ai.output.messages".into(), Value::Array(o.collect())));
            }
            Source::LegacyText => {
                a.push(("gen_ai.prompt".into(), s(&input[0].1)));
                a.push(("gen_ai.completion".into(), s(&output[0].0)));
            }
            Source::ContentEvents => {
                let i: Vec<Json> = (input.iter())
                    .map(|(r, t)| json!({ "role": r, "content": t }))
                    .collect();
                let o: Vec<Json> = (output.iter())
                    .map(|(t, f)| json!({ "role": "assistant", "content": t, "finish_reason": f }))
                    .collect();
                for (name, k, v) in [
                    ("gen_ai.content.prompt", "gen_ai.prompt", i),
                    ("gen_ai.content.completion", "gen_ai.completion", o),
                ] {
                    let attributes = vec![(k.to_string(), semconv(&v)), sibling()];
                    let name = name.into();
                    span.events.push(Event {
                        time_ns: 1,
                        name,
                        attributes,
                    });
                }
            }
            Source::EventContent => {
                let content = |j: Json| {
                    vec![
                        ("gen_ai.event.content".to_string(), s(&j.to_string())),
                        sibling(),
                    ]
                };
                for (r, t) in input {
                    let attributes = content(json!({ "content": t }));
                    let name = format!("gen_ai.{r}.message");
                    span.events.push(Event {
                        time_ns: 1,
                        name,
                        attributes,
                    });
                }
                for (i, (t, f)) in output.iter().enumerate() {
                    let body =
                        json!({ "index": i, "finish_reason": f, "message": { "content": t } });
                    let (attributes, name) = (content(body), "gen_ai.choice".into());
                    span.events.push(Event {
                        time_ns: 1,
                        name,
                        attributes,
                    });
                    want_out[i]["index"] = i.into();
                }
            }
            Source::Events | Source::Logs => {
                let ev: Vec<(String, Vec<(String, Value)>)> = (input.iter())
                    .map(|(r, t)| {
                        (
                            format!("gen_ai.{r}.message"),
                            vec![("content".to_string(), s(t))],
                        )
                    })
                    .chain(output.iter().enumerate().map(|(i, (t, f))| {
                        let message = map(&[("content", s(t))]);
                        let kv = vec![
                            ("index".to_string(), Value::Int(i as i64)),
                            ("finish_reason".into(), s(f)),
                            ("message".into(), message),
                        ];
                        ("gen_ai.choice".to_string(), kv)
                    }))
                    .collect();
                for (i, w) in want_out.iter_mut().enumerate() {
                    w["index"] = i.into();
                }
                for (i, (name, kv)) in ev.into_iter().enumerate() {
                    match source {
                        Source::Events => span.events.push(Event {
                            time_ns: i as u64,
                            name,
                            attributes: kv,
                        }),
                        _ => {
                            let mut l = Log {
                                trace_id: Some(span.trace_id),
                                span_id: Some(span.span_id),
                                body: Value::Map(kv),
                                ..Log::default()
                            };
                            match i % 2 {
                                0 => l.event_name = name,
                                _ => l.attributes.push(("event.name".into(), s(&name))),
                            }
                            logs.push(l);
                        }
                    }
                }
            }
            Source::Details => {
                let kv = vec![
                    ("gen_ai.input.messages".to_string(), semconv(&want_in)),
                    ("gen_ai.output.messages".into(), semconv(&want_out)),
                    sibling(),
                ];
                let name = "gen_ai.client.inference.operation.details".into();
                span.events.push(Event {
                    time_ns: 1,
                    name,
                    attributes: kv,
                });
            }
            Source::Legacy => {
                let i: Vec<Json> = input
                    .iter()
                    .map(|(r, t)| json!({ "role": r, "content": t }))
                    .collect();
                let o: Vec<Json> = output
                    .iter()
                    .map(|(t, f)| json!({ "role": "assistant", "content": t, "finish_reason": f }))
                    .collect();
                a.push(("gen_ai.prompt".into(), semconv(&i)));
                a.push(("gen_ai.completion".into(), semconv(&o)));
            }
            Source::Indexed => {
                // (indices 0, 5, 10, …: taken in their order as numbers, not as text)
                for (i, (r, t)) in input.iter().enumerate() {
                    a.push((format!("gen_ai.prompt.{}.role", 5 * i), s(r)));
                    a.push((format!("gen_ai.prompt.{}.content", 5 * i), s(t)));
                }
                for (i, (t, f)) in output.iter().enumerate() {
                    a.push((format!("gen_ai.completion.{}.content", 5 * i), s(t)));
                    a.push((format!("gen_ai.completion.{}.finish_reason", 5 * i), s(f)));
                }
            }
        }
        (span, logs, want_in, want_out)
    }

    /// What an event of content holds beside it (an operation's model, its instructions, …).
    fn sibling() -> (String, Value) {
        ("gen_ai.system_instructions".into(), s("be brief"))
    }

    fn source() -> impl Strategy<Value = Source> {
        use Source::*;
        proptest::sample::select(vec![
            Semconv,
            SemconvArray,
            Events,
            Details,
            LegacyText,
            ContentEvents,
            EventContent,
            Legacy,
            Indexed,
            Logs,
        ])
    }

    proptest! {
        /// Why: instrumentations put a call's messages in different places (the
        /// conventions' attributes, span events, log records, older attributes); a reader asks
        /// for one list in and one out, whichever: each source, through either encoding, is
        /// stored as the same messages, and its content is stored there alone (not again among
        /// the attributes, events or body it came in); what it came with stays where it came:
        /// each event, its time and its other attributes.
        #[test]
        fn messages_from_each_source_are_stored_as_one_list_in_and_one_out(
            source in source(),
            input in proptest::collection::vec((proptest::sample::select(vec!["system", "user", "assistant", "tool"]).prop_map(String::from), ".{0,10}"), 1..4),
            output in proptest::collection::vec((".{0,10}", proptest::sample::select(vec!["stop", "length"]).prop_map(String::from)), 1..3),
            strings in any::<bool>(),
        ) {
            let (span, logs, want_in, want_out) = sent(source, &input, &output);
            let spans = [span];
            for got in [pb_spans(&protobuf(&spans, 1)), js_spans(&json(&spans, strings))] {
                let got = span_json(&got.unwrap()[0]);
                let a = got["attributes"].as_object().unwrap();
                prop_assert_eq!(a.keys().collect::<Vec<_>>(), ["server.address"], "{}", got);
                let want_events: Vec<Json> = (spans[0].events.iter())
                    .map(|e| {
                        let (k, v) = sibling();
                        let kept: Object = (e.attributes.iter())
                            .filter(|a| a.0 == k)
                            .map(|_| (k.clone(), value_json(&v)))
                            .collect();
                        let time = e.time_ns.to_string();
                        serde_json::json!({ "timeUnixNano": time, "name": e.name, "attributes": kept })
                    })
                    .collect();
                prop_assert_eq!(&got["events"], &Json::from(want_events));
                if !matches!(source, Source::Logs) {
                    prop_assert_eq!(&got["inputMessages"], &Json::from(want_in.clone()));
                    prop_assert_eq!(&got["outputMessages"], &Json::from(want_out.clone()));
                }
            }
            if let Source::Logs = source {
                for got in [pb_records::<Log>(&pb_logs(&logs, 1)), js_records::<Log>(&js_logs(&logs, strings))] {
                    let stored: Vec<Json> = got.unwrap().iter().map(log_json).collect();
                    let all = |k: &str| stored.iter().flat_map(|l| l[k].as_array().unwrap().clone()).collect::<Vec<_>>();
                    prop_assert_eq!(all("inputMessages"), want_in.clone());
                    prop_assert_eq!(all("outputMessages"), want_out.clone());
                    for l in &stored {
                        prop_assert_eq!(&l["body"], &Json::Null, "{}", l);
                        prop_assert_eq!(&l["spanId"], &Json::from(hex(&[8; 8])));
                    }
                }
            }
        }
    }

    /// Why: content that is not of a shape the conventions give (a string that is no JSON
    /// list, an event of another name, a body of no content) is not message content: it is
    /// kept as it was sent, where it was sent.
    #[test]
    fn content_of_no_known_shape_is_kept_where_it_was_sent() {
        let event = |name: &str, attributes: Vec<(String, Value)>| Event {
            name: name.into(),
            attributes,
            ..Event::default()
        };
        let span = Span {
            attributes: vec![
                ("gen_ai.input.messages".into(), s("not json")),
                ("gen_ai.output.messages".into(), Value::Int(3)),
                ("gen_ai.prompt.x.content".into(), s("x")),
                ("gen_ai.prompt.1".into(), s("y")),
                ("gen_ai.prompt.1.".into(), s("z")),
                ("gen_ai.prompt.+0.content".into(), s("w")), // (a number's sign is no index)
                ("gen_ai.completion".into(), Value::Bool(true)),
            ],
            events: vec![
                event("exception", vec![]),
                event("gen_ai.choice", vec![("message".into(), s("x"))]),
                // (a message of no content; operation details of no list, and of one that is
                // no list beside one that is; a prompt event of no prompt)
                event("gen_ai.user.message", vec![("role".into(), s("user"))]),
                event("gen_ai.client.inference.operation.details", vec![]),
                event(
                    "gen_ai.client.inference.operation.details",
                    vec![
                        ("gen_ai.input.messages".into(), s(r#"[{"role":"user"}]"#)),
                        ("gen_ai.output.messages".into(), s("x")),
                    ],
                ),
                event("gen_ai.content.prompt", vec![]),
                // (a message's `gen_ai.event.content` of no content: kept as it was sent)
                event(
                    "gen_ai.user.message",
                    vec![(EVENT_CONTENT.into(), s(r#"{"role":"user"}"#))],
                ),
            ],
            ..Span::default()
        };
        let got = span_json(&span);
        assert_eq!(got["attributes"].as_object().unwrap().len(), 7, "{got}");
        assert_eq!(got["events"].as_array().unwrap().len(), 7, "{got}");
        assert_eq!(got["events"][4]["attributes"].as_object().unwrap().len(), 2);
        assert_eq!(
            got["events"][6]["attributes"][EVENT_CONTENT],
            r#"{"role":"user"}"#
        );
        assert_eq!(got["outputMessages"], serde_json::json!([]));
        assert_eq!(got["inputMessages"], serde_json::json!([]));
        // a reply of no message (content capture off): its finish reason, as a message of no parts
        let span = Span {
            events: vec![event(
                "gen_ai.choice",
                vec![("finish_reason".into(), s("stop"))],
            )],
            ..Span::default()
        };
        let want =
            serde_json::json!([{ "role": "assistant", "parts": [], "finish_reason": "stop" }]);
        assert_eq!(span_json(&span)["outputMessages"], want);
        // content in an attribute that is not `gen_ai.event.content`: an attribute of the reply
        let note = r#"{"message":{"content":"x"}}"#;
        let span = Span {
            events: vec![event("gen_ai.choice", vec![("app.note".into(), s(note))])],
            ..Span::default()
        };
        let want = serde_json::json!([{ "role": "assistant", "parts": [], "app.note": note }]);
        assert_eq!(span_json(&span)["outputMessages"], want);
        // a log record's body that is no object: kept as its body
        for body in [s("hello"), Value::Int(3), s("[1]")] {
            let log = Log {
                event_name: "gen_ai.choice".into(),
                body: body.clone(),
                ..Log::default()
            };
            let got = log_json(&log);
            assert_eq!(
                (got["body"].clone(), got["outputMessages"].clone()),
                (value_json(&body), serde_json::json!([]))
            );
        }
        // a log record's body of content and more: the more kept as its body
        let m = r#"[{"role":"user","parts":[{"type":"text","content":"hi"}]}]"#;
        let log = Log {
            event_name: "gen_ai.client.inference.operation.details".into(),
            body: map(&[
                ("gen_ai.input.messages", s(m)),
                ("gen_ai.system_instructions", s("be brief")),
            ]),
            ..Log::default()
        };
        let got = log_json(&log);
        let want_in: Json = serde_json::from_str(m).unwrap();
        assert_eq!(
            (got["body"].clone(), got["inputMessages"].clone()),
            (
                serde_json::json!({ "gen_ai.system_instructions": "be brief" }),
                want_in
            )
        );
        // a log record named by no event (a content event's name in another attribute): its
        // body is kept as its body
        let body = map(&[("message", map(&[("content", s("x"))]))]);
        let log = Log {
            attributes: vec![("app.note".into(), s("gen_ai.choice"))],
            body: body.clone(),
            ..Log::default()
        };
        let got = log_json(&log);
        assert_eq!(
            (got["body"].clone(), got["outputMessages"].clone()),
            (value_json(&body), serde_json::json!([]))
        );
    }

    /// Why: the GenAI attributes an operator filters by are fields of their own (typed
    /// columns once exported); every other attribute is kept, as is one of them of another
    /// type than its field's (nothing sent is lost).
    #[test]
    fn the_genai_attributes_are_fields_of_their_own_and_every_other_attribute_is_kept() {
        let span = Span {
            attributes: vec![
                ("gen_ai.conversation.id".into(), s("c-1")),
                ("gen_ai.operation.name".into(), s("chat")),
                ("gen_ai.provider.name".into(), s("openai")),
                ("gen_ai.system".into(), s("openai")),
                ("gen_ai.request.model".into(), s("")),
                ("gen_ai.usage.input_tokens".into(), Value::Int(12)),
                ("gen_ai.usage.output_tokens".into(), s("many")),
                ("server.address".into(), s("api.example.com")),
                ("gen_ai.request.temperature".into(), Value::Double(0.5)),
            ],
            ..Span::default()
        };
        let got = span_json(&span);
        let want = serde_json::json!({
            "conversationId": "c-1", "operationName": "chat", "providerName": "openai",
            "system": "openai", "inputTokens": 12,
        });
        for (k, v) in want.as_object().unwrap() {
            assert_eq!(&got[k], v, "{k}: {got}");
        }
        assert_eq!(got["requestModel"], Json::Null);
        assert_eq!(got["outputTokens"], Json::Null);
        assert_eq!(
            got["attributes"],
            serde_json::json!({
                "gen_ai.request.model": "", "gen_ai.usage.output_tokens": "many",
                "server.address": "api.example.com", "gen_ai.request.temperature": 0.5,
            })
        );
    }

    /// Why: message content comes as JSON in a string, which a request's `MAX_VALUES` does not
    /// count. A few MiB of `{},` parsed to gigabytes, and any token that writes could end the
    /// gateway. A record's strings are parsed to `MAX_PARSED` values in all; the content past
    /// it is kept as the text it is.
    #[test]
    fn content_in_a_string_is_parsed_within_a_bound_and_kept_as_text_past_it() {
        let list = |n: usize| format!("[{}]", vec!["{}"; n].join(","));
        // (`[`, a `{` each and a `,` between: 2n values)
        let most = list(MAX_PARSED / 2);
        let past = list(MAX_PARSED / 2 + 1);
        let sent = |attributes: Vec<(&str, &str)>| {
            let attributes = (attributes.into_iter())
                .map(|(k, v)| (k.to_string(), s(v)))
                .collect();
            span_json(&Span {
                attributes,
                ..Span::default()
            })
        };
        for key in ["gen_ai.prompt", INPUT] {
            let j = sent(vec![(key, &most)]);
            assert_eq!(j["inputMessages"].as_array().unwrap().len(), MAX_PARSED / 2);
            let j = sent(vec![(key, &past)]);
            assert_eq!(
                j["inputMessages"],
                serde_json::json!([{"role": "user",
                    "parts": [{"type": "text", "content": past}]}]),
                "{key}"
            );
            assert_eq!(j["droppedAttributesCount"], 0);
        }
        // the bound is the record's, not each string's
        let j = sent(vec![
            ("gen_ai.prompt", &most),
            ("gen_ai.completion", "[{}]"),
        ]);
        assert_eq!(j["outputMessages"][0]["parts"][0]["content"], "[{}]");
        // (of one event's lists, its attributes or its JSON content: the one past it is text too)
        // (the JSON content's own values count: half the bound, then its input's the other)
        let (half, two) = (MAX_PARSED / 4 - 2, "[{},{}]");
        let inner = serde_json::json!({INPUT: list(half), OUTPUT: two}).to_string();
        for (n, attributes) in [
            (
                MAX_PARSED / 2,
                vec![(INPUT.into(), s(&most)), (OUTPUT.into(), s(two))],
            ),
            (half, vec![(EVENT_CONTENT.into(), s(&inner))]),
        ] {
            let j = span_json(&Span {
                events: vec![Event {
                    name: "gen_ai.client.inference.operation.details".into(),
                    attributes,
                    ..Event::default()
                }],
                ..Span::default()
            });
            assert_eq!(j["inputMessages"].as_array().unwrap().len(), n);
            assert_eq!(j["outputMessages"][0]["parts"][0]["content"], two);
            assert_eq!(j["outputMessages"][0]["role"], "assistant");
        }
        // a log's body and an event's content: as they came
        let body = format!("{{\"content\":{past}}}");
        let l = log_json(&Log {
            event_name: "gen_ai.user.message".into(),
            body: s(&body),
            ..Log::default()
        });
        assert_eq!(
            (&l["body"], &l["inputMessages"]),
            (&body.as_str().into(), &serde_json::json!([]))
        );
        let j = span_json(&Span {
            events: vec![Event {
                name: "gen_ai.user.message".into(),
                attributes: vec![(EVENT_CONTENT.into(), s(&body))],
                ..Event::default()
            }],
            ..Span::default()
        });
        assert_eq!(j["inputMessages"], serde_json::json!([]));
    }

    /// Why: a span's attributes are kept whole up to `MAX_ATTRIBUTES` bytes (its own, its
    /// events' and its links' together), so one span is never more than its content and that
    /// much; past it an attribute is dropped and counted with those its SDK dropped.
    #[test]
    fn a_span_s_attributes_past_their_cap_are_dropped_and_counted() {
        let big = |k: &str| (k.to_string(), s(&"x".repeat(MAX_ATTRIBUTES / 4)));
        let span = Span {
            attributes: vec![big("a"), big("b")],
            dropped_attributes: 5,
            events: vec![Event {
                name: "e".into(),
                attributes: vec![big("c")],
                ..Event::default()
            }],
            links: vec![Link {
                attributes: vec![big("d"), ("small".into(), Value::Int(1))],
                ..Link::default()
            }],
            ..Span::default()
        };
        let got = span_json(&span);
        assert_eq!(got["attributes"].as_object().unwrap().len(), 2);
        assert_eq!(got["events"][0]["attributes"].as_object().unwrap().len(), 1);
        assert_eq!(
            got["links"][0]["attributes"],
            serde_json::json!({ "small": 1 })
        );
        assert_eq!(got["droppedAttributesCount"], 6);
        // what fits is kept, to the byte
        let at = |n: usize| Span {
            attributes: vec![("k".into(), s(&"x".repeat(n)))],
            ..Span::default()
        };
        let fits = MAX_ATTRIBUTES - 3; // (the key, and the value's quotes)
        assert_eq!(span_json(&at(fits))["droppedAttributesCount"], 0);
        assert_eq!(span_json(&at(fits + 1))["droppedAttributesCount"], 1);
    }

    /// Why: a resource is stored with every span of its group, so one large
    /// resource on many spans would be many times the request, in memory and in the log: a
    /// request whose resources come to more than `MAX_RESOURCES` on their spans is refused, in
    /// either encoding, and one under it is taken.
    #[test]
    fn a_large_resource_on_many_spans_is_refused() {
        let base = Span {
            trace_id: [1; 16],
            span_id: [2; 8],
            parent_span_id: None,
            name: "s".into(),
            kind: 1,
            start_ns: 1,
            end_ns: 2,
            status_code: 0,
            status_message: String::new(),
            attributes: vec![],
            resource: vec![("big".into(), Value::Str("x".repeat(64 << 10)))].into(),
            ..Span::default()
        };
        for (n, ok) in [(512, true), (2048, false)] {
            let spans = vec![base.clone(); n];
            let pb = pb_spans(&protobuf(&spans, 1)).map(|s| s.len());
            let js = js_spans(&json(&spans, true)).map(|s| s.len());
            let want = if ok { Ok(n) } else { Err(RESOURCE_TOO_LARGE) };
            assert_eq!((pb, js), (want, want), "{n} spans");
        }
        // The bound itself is taken; a byte past it is not.
        for (bytes, ok) in [(MAX_RESOURCES, true), (MAX_RESOURCES + 1, false)] {
            let mut budget = 0;
            let r = share(&mut [base.clone()], vec![], bytes, &mut budget);
            assert_eq!(r.is_ok(), ok, "{bytes} bytes");
        }
    }

    /// What the door keeps of `spans`: all of each (every attribute, event and link).
    fn kept(spans: Vec<Span>) -> Vec<Span> {
        spans
    }

    proptest! {
        /// Why (docs/TRACE-ROUTER.md): a route stream's event is its span encoded as a
        /// request of its own, and the router sends a batch of them joined; each must decode
        /// to the span the door took, its resource with it, and a batch to its spans in order.
        #[test]
        fn spans_encoded_decode_as_they_were_and_requests_join(
            a in proptest::collection::vec(span(), 0..4),
            b in proptest::collection::vec(span(), 0..4),
            resource in proptest::collection::vec((key(), value()), 0..4),
        ) {
            let a: Vec<Span> = a.into_iter().map(|s| Span { resource: resource.clone().into(), ..s }).collect();
            prop_assert_eq!(pb_spans(&encode_spans(&a)), Ok(a.clone()));
            let joined = [encode_spans(&a), encode_spans(&b)].concat();
            prop_assert_eq!(pb_spans(&joined), Ok([a, b].concat()));
        }
    }

    proptest! {
        /// Why: an exporter sends either encoding (the Python SDK's protobuf by default, a
        /// browser's JSON); a span must be the same span, the same stored JSON, whichever.
        #[test]
        fn json_and_protobuf_decode_to_the_same_spans(
            spans in proptest::collection::vec(span(), 0..5),
            groups in 1usize..3,
            strings in any::<bool>(),
        ) {
            let want = kept(spans.clone());
            prop_assert_eq!(pb_spans(&protobuf(&spans, groups)), Ok(want.clone()));
            prop_assert_eq!(js_spans(&json(&spans, strings)), Ok(want));
        }

        /// Why: a request cut short (a client that died mid-send, a proxy's limit) must never
        /// store a span that was not sent: it is refused, or (cut between two resource spans,
        /// where protobuf cannot tell) it holds the spans before the cut and no other.
        #[test]
        fn a_cut_request_is_refused_or_holds_only_whole_spans_that_were_sent(
            spans in proptest::collection::vec(span(), 1..4),
            groups in 1usize..3,
            cut in any::<proptest::sample::Index>(),
        ) {
            let want = kept(spans.clone());
            let pb = protobuf(&spans, groups);
            let at = cut.index(pb.len());
            if let Ok(got) = pb_spans(&pb[..at]) {
                prop_assert!(want.starts_with(&got), "{got:?}");
                prop_assert!(got.len() < want.len());
            }
            let js = json(&spans, false);
            prop_assert!(js_spans(&js[..cut.index(js.len())]).is_err());
        }

        /// Why: the bytes are the network's: no input panics either decoder.
        #[test]
        fn any_bytes_are_spans_or_refused(b in proptest::collection::vec(any::<u8>(), 0..64)) {
            let _ = pb_spans(&b);
            let _ = js_spans(&b);
        }

        /// Why: a byte changed in transit is caught where the format can catch it, and never
        /// panics where it cannot (a string's byte is still a string).
        #[test]
        fn a_damaged_request_never_panics(
            spans in proptest::collection::vec(span(), 1..3),
            at in any::<proptest::sample::Index>(),
            x in 1u8..,
        ) {
            let mut pb = protobuf(&spans, 1);
            let i = at.index(pb.len());
            pb[i] ^= x;
            let _ = pb_spans(&pb);
        }
    }

    /// Why: a value nested past `MAX_DEPTH` would recurse on the network's say-so: refused,
    /// in either encoding.
    #[test]
    fn a_value_nested_too_deep_is_refused() {
        // in maps
        let mut map = Value::Int(1);
        for _ in 0..MAX_DEPTH + 1 {
            map = Value::Map(vec![("k".into(), map)]);
        }
        let s = |v| Span {
            trace_id: [1; 16],
            span_id: [2; 8],
            attributes: vec![("gen_ai.input.messages".into(), v)],
            ..Span::default()
        };
        assert!(pb_spans(&protobuf(&[s(map.clone())], 1)).is_err());
        assert!(js_spans(&json(&[s(map.clone())], false)).is_err());
        let Value::Map(m) = map else { unreachable!() };
        let fits = s(m[0].1.clone());
        assert_eq!(
            pb_spans(&protobuf(std::slice::from_ref(&fits), 1)),
            Ok(vec![fits.clone()])
        );
        assert_eq!(
            js_spans(&json(std::slice::from_ref(&fits), false)),
            Ok(vec![fits])
        );
        // in arrays
        let mut deep = Value::Int(1);
        for _ in 0..MAX_DEPTH + 1 {
            deep = Value::Array(vec![deep]);
        }
        let mut s = Span {
            trace_id: [1; 16],
            span_id: [2; 8],
            parent_span_id: None,
            name: "chat".into(),
            kind: 3,
            start_ns: 1,
            end_ns: 2,
            status_code: 0,
            status_message: String::new(),
            attributes: vec![("gen_ai.input.messages".into(), deep)],
            ..Span::default()
        };
        assert!(pb_spans(&protobuf(&[s.clone()], 1)).is_err());
        assert!(js_spans(&json(&[s.clone()], false)).is_err());
        let Value::Array(a) = s.attributes[0].1.clone() else {
            unreachable!()
        };
        s.attributes[0].1 = a[0].clone();
        assert!(pb_spans(&protobuf(&[s.clone()], 1)).is_ok());
        assert!(js_spans(&json(&[s], false)).is_ok());
    }

    /// Why: ids are what a span is found by and deduplicated on: a trace id of other than 16
    /// bytes, a span id of other than 8, an id that is not hex, is no span; it is named among
    /// those not taken, and the request's other spans are (an exporter never sends a 400
    /// again: the batch would be lost for one span).
    #[test]
    fn a_span_whose_ids_are_not_their_length_is_not_taken_and_the_others_are() {
        let good = |o: &mut Vec<u8>| {
            len(1, &[1; 16], o);
            len(2, &[2; 8], o);
        };
        let (mut bad, mut ok) = (vec![], vec![]);
        len(1, &[1; 15], &mut bad);
        len(2, &[2; 8], &mut bad);
        good(&mut ok);
        let (mut scope, mut rs, mut req) = (vec![], vec![], vec![]);
        len(2, &bad, &mut scope);
        len(2, &ok, &mut scope);
        len(2, &scope, &mut rs);
        len(1, &rs, &mut req);
        let d = decode_protobuf::<Span>(&req).unwrap();
        assert_eq!((d.records.len(), d.bad_ids), (1, 1));
        let j = |t: &str, s: &str| {
            let r = serde_json::json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": [
                { "traceId": t, "spanId": s },
                { "traceId": "ab".repeat(16), "spanId": "cd".repeat(8) },
            ]}]}]});
            let d = decode_json::<Span>(&serde_json::to_vec(&r).unwrap()).unwrap();
            (d.records.len(), d.bad_ids)
        };
        assert_eq!(j(&"ab".repeat(16), &"cd".repeat(8)), (2, 0));
        assert_eq!(j(&"ab".repeat(15), &"cd".repeat(8)), (1, 1));
        assert_eq!(j(&"ab".repeat(16), &"cd".repeat(9)), (1, 1));
        assert_eq!(j(&"zz".repeat(16), &"cd".repeat(8)), (1, 1), "not hex");
        assert_eq!(
            j(&format!("+f{}", "ab".repeat(15)), &"cd".repeat(8)),
            (1, 1),
            "a sign"
        );
        assert_eq!(j("", &"cd".repeat(8)), (1, 1), "none");
        // (base64, as protobuf's own JSON writes bytes, is not OTLP's)
        let b64 = base64::engine::general_purpose::STANDARD.encode([1u8; 16]);
        assert_eq!(j(&b64, &"cd".repeat(8)), (1, 1));
    }

    /// Why: a request's spans are held while they are stored, one append each: past
    /// `MAX_SPANS` a request of small spans would hold more than its bytes say, for long.
    #[test]
    fn a_request_of_more_spans_than_its_bound_is_refused() {
        let req = |n: usize| {
            let mut scope = vec![];
            for _ in 0..n {
                let mut o = vec![];
                len(1, &[1; 16], &mut o);
                len(2, &[2; 8], &mut o);
                len(2, &o, &mut scope);
            }
            let (mut rs, mut req) = (vec![], vec![]);
            len(2, &scope, &mut rs);
            len(1, &rs, &mut req);
            req
        };
        assert_eq!(
            decode_protobuf::<Span>(&req(MAX_SPANS))
                .unwrap()
                .records
                .len(),
            MAX_SPANS
        );
        assert_eq!(decode_protobuf::<Span>(&req(MAX_SPANS + 1)), Err(TOO_MANY));
        let span = serde_json::json!({ "traceId": "ab".repeat(16), "spanId": "cd".repeat(8) });
        let req = |n: usize| {
            let r = serde_json::json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": vec![span.clone(); n] }]}]});
            serde_json::to_vec(&r).unwrap()
        };
        assert_eq!(
            decode_json::<Span>(&req(MAX_SPANS)).unwrap().records.len(),
            MAX_SPANS
        );
        assert_eq!(decode_json::<Span>(&req(MAX_SPANS + 1)), Err(TOO_MANY));
    }

    /// Why: a field of a known number in the wrong wire type is a sender that is not
    /// speaking OTLP: refused, where an unknown field is skipped whatever its type.
    #[test]
    fn a_known_field_of_the_wrong_type_is_refused_and_an_unknown_one_skipped() {
        let mut req = vec![];
        tag(1, 0, &mut req); // resource_spans as a varint
        varint(5, &mut req);
        assert!(pb_spans(&req).is_err());
        let mut req = vec![];
        tag(9, 0, &mut req);
        varint(5, &mut req);
        tag(10, 5, &mut req);
        req.extend_from_slice(&[0; 4]);
        len(11, b"x", &mut req);
        tag(12, 1, &mut req);
        req.extend_from_slice(&[0; 8]);
        assert_eq!(pb_spans(&req), Ok(vec![]));
        for wire in [3, 4, 6, 7] {
            let mut req = vec![];
            tag(9, wire, &mut req);
            assert!(pb_spans(&req).is_err(), "wire type {wire}");
        }
        // a span whose kind is bytes
        let mut o = vec![];
        len(1, &[1; 16], &mut o);
        len(2, &[2; 8], &mut o);
        len(6, b"x", &mut o);
        let (mut scope, mut rs, mut req) = (vec![], vec![], vec![]);
        len(2, &o, &mut scope);
        len(2, &scope, &mut rs);
        len(1, &rs, &mut req);
        assert_eq!(pb_spans(&req), Err(WRONG));
        // and one whose start time is a varint
        let mut o = vec![];
        len(1, &[1; 16], &mut o);
        len(2, &[2; 8], &mut o);
        tag(7, 0, &mut o);
        varint(5, &mut o);
        let (mut scope, mut rs, mut req) = (vec![], vec![], vec![]);
        len(2, &o, &mut scope);
        len(2, &scope, &mut rs);
        len(1, &rs, &mut req);
        assert_eq!(pb_spans(&req), Err(WRONG));
        // field numbers stop at 2^29 - 1
        let mut req = vec![];
        tag((1 << 29) - 1, 0, &mut req);
        varint(5, &mut req);
        assert_eq!(pb_spans(&req), Ok(vec![]));
        let mut req = vec![];
        varint((1 << 29) << 3, &mut req);
        varint(5, &mut req);
        assert!(pb_spans(&req).is_err(), "field 2^29");
        let req = [0x00, 0x00]; // field 0
        assert!(pb_spans(&req).is_err());
        let req = [
            0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02,
        ];
        assert!(pb_spans(&req).is_err(), "a varint past 64 bits");
        assert!(js_spans(b"[]").is_err(), "not an object");
        let span = |extra: serde_json::Value| {
            let mut s = serde_json::json!({ "traceId": "ab".repeat(16), "spanId": "cd".repeat(8) });
            s.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            let r = serde_json::json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": [s] }] }] });
            js_spans(&serde_json::to_vec(&r).unwrap())
        };
        assert!(span(serde_json::json!({})).is_ok());
        let attribute =
            |v| serde_json::json!({ "attributes": [{ "key": "gen_ai.system", "value": v }] });
        for (why, extra) in [
            ("a name that is no string", serde_json::json!({ "name": 5 })),
            ("a kind of a fraction", serde_json::json!({ "kind": 1.5 })),
            (
                "a kind that is no number",
                serde_json::json!({ "kind": true }),
            ),
            (
                "a time past 64 bits",
                serde_json::json!({ "endTimeUnixNano": "18446744073709551616" }),
            ),
            ("a value that is no object", attribute(serde_json::json!(5))),
            (
                "an int that is no number",
                attribute(serde_json::json!({ "intValue": "x" })),
            ),
        ] {
            assert!(span(extra).is_err(), "{why}");
        }
        assert!(js_spans(br#"{"resourceSpans": {}}"#).is_err(), "not a list");
        assert_eq!(js_spans(b"{}"), Ok(vec![]));
    }

    // ---- other conventions' attributes, and records of no id ----

    /// A call's session, kind, model and token counts as each convention writes them
    /// (`ALIASES`), in the order of the precedence rule: GenAI, OpenInference, LangSmith,
    /// Traceloop. `n` tells the conventions' values apart.
    fn spelled(convention: usize, n: u64) -> Vec<(String, Value)> {
        let s = |v: String| Value::Str(v);
        let (session, kind, kind_value, model, input, output) = [
            (
                "gen_ai.conversation.id",
                "gen_ai.operation.name",
                "chat",
                "gen_ai.request.model",
                "gen_ai.usage.input_tokens",
                "gen_ai.usage.output_tokens",
            ),
            (
                "session.id",
                "openinference.span.kind",
                "LLM",
                "llm.model_name",
                "llm.token_count.prompt",
                "llm.token_count.completion",
            ),
            (
                "langsmith.metadata.session_id",
                "langsmith.span.kind",
                "llm",
                "langsmith.metadata.ls_model_name",
                // (LangSmith has no counts of its own: its SDK writes GenAI's)
                "llm.token_count.prompt",
                "llm.token_count.completion",
            ),
            (
                "traceloop.association.properties.session_id",
                "traceloop.span.kind",
                "tool",
                "gen_ai.request.model",
                "gen_ai.usage.prompt_tokens",
                "gen_ai.usage.completion_tokens",
            ),
        ][convention];
        [
            (session, s(format!("s-{n}"))),
            (kind, s(kind_value.into())),
            (model, s(format!("m-{n}"))),
            (input, Value::Int(n as i64)),
            (output, Value::Int(n as i64 + 1)),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect()
    }

    fn with(attributes: Vec<(String, Value)>) -> Span {
        Span {
            trace_id: [0xab; 16],
            span_id: [0xcd; 8],
            attributes,
            ..Span::default()
        }
    }

    fn operation_of(convention: usize) -> &'static str {
        ["chat", "chat", "chat", "execute_tool"][convention]
    }

    proptest! {
        /// Why (F4): a tenant queries one set of columns, whichever convention its
        /// instrumentation speaks: each fills what the GenAI one fills, and its own
        /// attributes are kept among the others, as anything unknown is.
        #[test]
        fn every_convention_fills_the_genai_columns(
            convention in 0usize..4,
            n in 0u64..1000,
            unknown in proptest::collection::btree_map("x\\.[a-z]{1,6}", "[a-z]{0,6}", 0..4),
        ) {
            let mut attributes = spelled(convention, n);
            attributes.extend(unknown.iter().map(|(k, v)| (k.clone(), Value::Str(v.clone()))));
            let sent = attributes.clone();
            for j in [span_json(&with(attributes.clone())), log_json(&Log { attributes, ..Log::default() })] {
                prop_assert_eq!(&j["conversationId"], &format!("s-{n}"));
                prop_assert_eq!(&j["operationName"], operation_of(convention));
                prop_assert_eq!(&j["requestModel"], &format!("m-{n}"));
                prop_assert_eq!(&j["inputTokens"], n);
                prop_assert_eq!(&j["outputTokens"], n + 1);
                for (k, v) in &sent {
                    let typed = TYPED.iter().any(|(a, _)| a == k);
                    let kept = (!typed).then(|| value_json(v));
                    prop_assert_eq!(j["attributes"].get(k), kept.as_ref());
                }
            }
        }

        /// Why: two conventions on one record (LangSmith's SDK writes GenAI's and its own) are
        /// one value a column, the same whatever order they are sent in: GenAI's, else
        /// OpenInference's, else LangSmith's, else Traceloop's; a value of no use (empty, or
        /// of the wrong type) is as if absent.
        #[test]
        fn the_precedence_rule_holds(
            present in proptest::sample::subsequence(vec![0usize, 1, 2, 3], 1..=4),
            reversed in any::<bool>(),
            useless in proptest::sample::select(vec![None, Some(Value::Str(String::new())), Some(Value::Bool(true))]),
        ) {
            // (conventions that share a key, LangSmith's counts and Traceloop's model, cannot
            // say two things in it: the first of them is its value)
            let mut attributes: Vec<(String, Value)> = vec![];
            for &c in &present {
                for (k, v) in spelled(c, 10 * (c as u64 + 1)) {
                    if !attributes.iter().any(|(a, _)| *a == k) {
                        attributes.push((k, v));
                    }
                }
            }
            if reversed {
                attributes.reverse();
            }
            if let Some(v) = useless {
                for k in ["gen_ai.conversation.id", "gen_ai.request.model", "gen_ai.usage.input_tokens"] {
                    if !attributes.iter().any(|(a, _)| a == k) {
                        attributes.push((k.to_string(), v.clone()));
                    }
                }
            }
            let first = present[0];
            let n = 10 * (first as u64 + 1);
            let j = span_json(&with(attributes));
            // (the rule is by the key: Traceloop's model is under GenAI's)
            let model = [0, 3].into_iter().find(|c| present.contains(c)).unwrap_or(first);
            prop_assert_eq!(&j["requestModel"], &format!("m-{}", 10 * (model as u64 + 1)));
            prop_assert_eq!(&j["conversationId"], &format!("s-{n}"));
            prop_assert_eq!(&j["operationName"], operation_of(first));
            prop_assert_eq!(&j["inputTokens"], n);
            prop_assert_eq!(&j["outputTokens"], n + 1);
        }

        /// Why: what the column says is the conversation the record is filed by.
        #[test]
        fn a_record_of_any_convention_s_session_is_in_its_stream(convention in 0usize..4, n in 0u64..1000) {
            let s = with(spelled(convention, n));
            prop_assert_eq!(stream_of("acme/", &s), Ok(format!("acme/s-{n}")));
        }

        /// Why (F4): a log record of no conversation and no trace is all some tools send:
        /// it is filed by its service, whatever that is called, under a name
        /// no conversation or trace has, and not refused.
        #[test]
        fn a_log_record_of_no_id_is_filed_by_its_service(service in proptest::option::of(".{0,300}")) {
            let resource = service.iter()
                .map(|s| ("service.name".to_string(), Value::Str(s.clone())))
                .collect::<Vec<_>>();
            let l = Log { resource: resource.into(), ..Log::default() };
            let stream = stream_of("acme/", &l).unwrap();
            let name = stream.strip_prefix("acme/services/").expect("under services/");
            prop_assert!(!name.is_empty() && name.len() <= MAX_SERVICE, "{}", name);
            prop_assert!(name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._~-".contains(&b)));
            prop_assert!(named(stream.clone()).is_some());
            prop_assert!(name != "." && name != "..");
        }
    }

    /// Why: `.` for what a stream name cannot hold, the name kept otherwise; none is
    /// `unknown_service`, as an SDK names a service it was not told.
    #[test]
    fn a_service_s_stream_is_named_after_it() {
        let of = |v: Option<Value>| {
            let resource: Vec<_> = (v.into_iter())
                .map(|v| ("service.name".to_string(), v))
                .collect();
            stream_of(
                "acme/",
                &Log {
                    resource: resource.into(),
                    ..Log::default()
                },
            )
            .unwrap()
        };
        let named = |s: &str| of(Some(Value::Str(s.into())));
        assert_eq!(named("batch-job"), "acme/services/batch-job");
        assert_eq!(named("my app/v2"), "acme/services/my_app_v2");
        for none in [None, Some(Value::Str(String::new())), Some(Value::Int(1))] {
            assert_eq!(of(none), "acme/services/unknown_service");
        }
        assert_eq!(named(".."), "acme/services/unknown_service");
        // (named by `service.name` and no other attribute of its resource)
        let resource: Vec<_> = [("service.name", "api"), ("host.name", "h-1")]
            .into_iter()
            .map(|(k, v)| (k.to_string(), Value::Str(v.into())))
            .collect();
        let l = Log {
            resource: resource.into(),
            ..Log::default()
        };
        assert_eq!(stream_of("acme/", &l), Ok("acme/services/api".into()));
        // (a span has a trace and is never filed by its service, but says its resource too)
        let mut s = with(vec![]);
        let kv: Vec<_> = vec![("service.name".to_string(), Value::Str("api".into()))];
        s.set_resource(kv.clone().into());
        assert_eq!(Record::resource(&s), kv);
    }

    /// Why: LangSmith's `langsmith.trace.session_id` is its project, not a conversation:
    /// taken for one, every run of a project would be one stream. Its threads are its
    /// metadata's `session_id` or `thread_id`. A thread id that no stream name holds is
    /// kept in the column, and its record is in its trace's stream as before.
    #[test]
    fn a_langsmith_project_is_no_conversation() {
        let kv = |k: &str, v: &str| vec![(k.to_string(), Value::Str(v.into()))];
        let trace = format!("acme/traces/{}", "ab".repeat(16));
        let project = with(kv("langsmith.trace.session_id", "p-1"));
        assert_eq!(stream_of("acme/", &project), Ok(trace.clone()));
        assert_eq!(span_json(&project).get("conversationId"), None);
        let thread = with(kv("langsmith.metadata.thread_id", "t-1"));
        assert_eq!(stream_of("acme/", &thread), Ok("acme/t-1".into()));
        for k in [
            "langsmith.metadata.thread_id",
            "traceloop.association.properties.session_id",
        ] {
            let odd = with(kv(k, "user 7/chat"));
            assert_eq!(stream_of("acme/", &odd), Ok(trace.clone()));
            assert_eq!(span_json(&odd)["conversationId"], "user 7/chat");
        }
    }

    /// Why: Codex CLI names its conversation `conversation.id`, on events of no trace and on
    /// spans of one: they are one conversation's, not scattered by trace and service. Other
    /// tools write so plain a key on some spans of a trace and not on others (Pipecat), so
    /// it is read from Codex's records alone: theirs are not split across two streams.
    #[test]
    fn a_codex_conversation_is_a_conversation() {
        let kv = |pairs: &[(&str, &str)]| -> Vec<(String, Value)> {
            (pairs.iter())
                .map(|(k, v)| (k.to_string(), Value::Str(v.to_string())))
                .collect()
        };
        let record = |service: &str, attributes: &[(&str, &str)]| {
            let mut s = with(kv(attributes));
            s.set_resource(kv(&[("service.name", service)]).into());
            let l = Log {
                attributes: kv(attributes),
                resource: kv(&[("service.name", service)]).into(),
                ..Log::default()
            };
            (s, l)
        };
        for service in ["codex_exec", "codex_cli_rs", "codex-tui"] {
            let (span, event) = record(service, &[("conversation.id", "c-1")]);
            assert_eq!(
                stream_of("acme/", &span),
                Ok("acme/c-1".into()),
                "{service}"
            );
            assert_eq!(
                stream_of("acme/", &event),
                Ok("acme/c-1".into()),
                "{service}"
            );
            assert_eq!(span_json(&span)["conversationId"], "c-1", "{service}");
            assert_eq!(log_json(&event)["conversationId"], "c-1", "{service}");
        }
        let (span, event) = record("pipecat", &[("conversation.id", "c-1")]);
        let trace = format!("acme/traces/{}", "ab".repeat(16));
        assert_eq!(stream_of("acme/", &span), Ok(trace));
        assert_eq!(
            stream_of("acme/", &event),
            Ok("acme/services/pipecat".into())
        );
        assert_eq!(span_json(&span).get("conversationId"), None);
        assert_eq!(log_json(&event).get("conversationId"), None);
        for other in [
            "gen_ai.conversation.id",
            "session.id",
            "langsmith.metadata.session_id",
            "langsmith.metadata.thread_id",
            "traceloop.association.properties.session_id",
        ] {
            let (both, _) = record("codex_exec", &[("conversation.id", "c-1"), (other, "s-1")]);
            assert_eq!(stream_of("acme/", &both), Ok("acme/s-1".into()), "{other}");
            assert_eq!(span_json(&both)["conversationId"], "s-1", "{other}");
        }
    }

    /// Why: a span's kind is one vocabulary in `operationName`, GenAI's: a convention's kind
    /// is its GenAI name where there is one, itself in lower case where there is none, and
    /// `unknown` says nothing.
    #[test]
    fn a_span_s_kind_is_said_in_genai_s_words() {
        let op = |k: &str, v: &str| {
            span_json(&with(vec![(k.to_string(), Value::Str(v.into()))]))
                .get("operationName")
                .cloned()
        };
        for (kind, want) in [
            ("LLM", "chat"),
            ("llm", "chat"),
            ("TOOL", "execute_tool"),
            ("AGENT", "invoke_agent"),
            ("EMBEDDING", "embeddings"),
            ("RETRIEVER", "retrieval"),
            ("CHAIN", "invoke_workflow"),
            ("workflow", "invoke_workflow"),
            ("GUARDRAIL", "guardrail"),
            ("task", "task"),
        ] {
            assert_eq!(
                op("openinference.span.kind", kind),
                Some(want.into()),
                "{kind}"
            );
        }
        assert_eq!(op("openinference.span.kind", "UNKNOWN"), None);
        assert_eq!(op("traceloop.span.kind", "unknown"), None);
        // (GenAI's own is kept as it was sent)
        assert_eq!(op("gen_ai.operation.name", "LLM"), Some("LLM".into()));
    }
}

#[cfg(test)]
mod props_route {
    use super::*;
    use proptest::prelude::*;
    use std::io::Write;

    proptest! {
        /// Why (docs/TRACE-ROUTER.md): a routed tenant's span goes to one of its own
        /// route streams, `_route/<prefix><shard>`, the shard its trace's, so a trace's spans
        /// keep their order in one stream; a tenant the router does not name has none.
        #[test]
        fn a_routed_tenant_s_span_goes_to_its_trace_s_shard(
            trace: [u8; 16],
            other: [u8; 8],
            shards in 1u32..=256,
        ) {
            let route = Route::of(&serde_json::json!({"shards": shards, "prefixes": {"acme": {}}}))
                .unwrap();
            let stream = route.stream("acme/", trace).unwrap();
            let shard: u32 = stream.strip_prefix("_route/acme/").unwrap().parse().unwrap();
            prop_assert!(shard < shards);
            let low = u64::from_be_bytes(trace[8..].try_into().unwrap());
            prop_assert_eq!(u64::from(shard), low % u64::from(shards));
            // (the trace's other spans: its random part decides, whatever the rest)
            let same = [&other[..], &trace[8..]].concat().try_into().unwrap();
            prop_assert_eq!(route.stream("acme/", same), Some(stream));
            prop_assert_eq!(route.stream("bolt/", trace), None);
            prop_assert_eq!(route.stream("acme", trace), None);
            prop_assert_eq!(route.stream("acme/team/", trace), None);
        }
    }

    /// Why: the door tees the tenants the gateway's own `router` section names, read when
    /// it starts; a section it cannot keep stops the gateway, and none tees nobody.
    #[test]
    fn the_door_tees_the_tenants_the_gateway_s_config_names() {
        let cfg = |router: Option<serde_json::Value>| {
            let mut c = serde_json::json!({"nodes": [], "node_token": "t", "tokens": []});
            if let Some(r) = router {
                c["router"] = r;
            }
            serde_json::from_value::<leader0_gateway::Config>(c).unwrap()
        };
        let r = serde_json::json!({"shards": 2, "prefixes": {"acme": {}}});
        let otlp = Otlp::new(&cfg(Some(r.clone()))).unwrap();
        assert_eq!(otlp.route, Route::of(&r).unwrap());
        assert_eq!(Otlp::new(&cfg(None)).unwrap().route, Route::default());
        assert!(Otlp::new(&cfg(Some(serde_json::json!({"shards": 0})))).is_err());
    }

    /// Why (docs/TRACE-ROUTER.md): the router delivers traces; a routed tenant's log
    /// records are stored in their streams and not copied to its route streams, which hold
    /// spans alone.
    #[test]
    fn a_log_record_is_not_teed() {
        assert_eq!(Log::default().route_body(), None);
        assert!(Span::default().route_body().is_some());
    }

    /// Why: the router's section is read when the gateway starts, and a shard count it cannot
    /// keep is refused then, not met at the first span.
    #[test]
    fn the_router_s_section_names_its_tenants_and_shards() {
        let of = |j| Route::of(&j);
        let acme = || ["acme".to_string()].into();
        let want = Route {
            shards: SHARDS,
            prefixes: acme(),
        };
        assert_eq!(
            of(serde_json::json!({"prefixes": {"acme": {}}})).unwrap(),
            want
        );
        let want = Route {
            shards: 256,
            prefixes: Default::default(),
        };
        assert_eq!(of(serde_json::json!({"shards": 256})).unwrap(), want);
        for bad in [
            serde_json::json!({"shards": 0}),
            serde_json::json!({"shards": 257}),
            serde_json::json!({"shards": "4"}),
            serde_json::json!({"prefixes": ["acme"]}),
        ] {
            assert!(of(bad.clone()).is_err(), "{bad}");
        }
        // (the section's earlier key says what it is called now)
        let old = of(serde_json::json!({"tenants": {"acme": {}}})).unwrap_err();
        assert!(old.to_string().contains("router.prefixes"), "{old}");
    }

    fn span(attributes: Vec<(String, Value)>) -> Span {
        Span {
            trace_id: [0xab; 16],
            span_id: [0xcd; 8],
            parent_span_id: Some([0xef; 8]),
            name: "chat gpt-5".into(),
            kind: 3,
            start_ns: u64::MAX,
            end_ns: 2,
            status_code: 2,
            status_message: "boom".into(),
            attributes,
            ..Span::default()
        }
    }

    fn conversation(v: Value) -> Vec<(String, Value)> {
        vec![("gen_ai.conversation.id".into(), v)]
    }

    /// Why: a conversation's spans are found in its stream, and a span of no conversation in
    /// its trace's, under the tenant's own prefix (said with its `/` or without).
    #[test]
    fn a_span_goes_to_its_conversation_s_stream_or_its_trace_s() {
        let c = |v| stream_of("acme/", &span(conversation(v))).unwrap();
        assert_eq!(c(Value::Str("c-1".into())), "acme/c-1");
        assert_eq!(c(Value::Str("A.z_~-9".into())), "acme/A.z_~-9");
        assert_eq!(
            stream_of("acme", &span(conversation(Value::Str("c-1".into())))),
            Ok("acme/c-1".into())
        );
        let trace = format!("acme/traces/{}", "ab".repeat(16));
        assert_eq!(stream_of("acme/", &span(vec![])), Ok(trace.clone()));
        // a conversation id is a name's last part, and nothing else: one that would name
        // another stream (`traces/…`), a request on it (`c/events`), a query, a line or no
        // name at all is not taken
        for id in [
            "traces/ab",
            "c/events",
            "a?b",
            "a\r\nb",
            "a b",
            "é",
            "",
            "x".repeat(300).as_str(),
        ] {
            let got = stream_of("acme/", &span(conversation(Value::Str(id.into()))));
            match id {
                "" => assert_eq!(got, Ok(trace.clone())),
                _ => assert_eq!(got, Err(NO_STREAM), "{id:?}"),
            }
        }
        // (an id that is no string, or an empty one, is no conversation)
        assert_eq!(c(Value::Int(7)), trace);
        assert_eq!(c(Value::Str(String::new())), trace);
    }

    /// Why: Claude Code names its session `session.id`, never `gen_ai.conversation.id`, and
    /// sends most of its log records with no trace id: by `session.id` a session's records
    /// are one stream, `{prefix}/{session id}`, not one per prompt or not stored at all
    /// (its service's stream). A record that names both is its conversation's, whatever their order,
    /// and a session id is held to a conversation id's rules (`NO_STREAM`).
    #[test]
    fn a_record_of_a_claude_code_session_goes_to_its_session_s_stream() {
        let session = |v: &str| ("session.id".to_string(), Value::Str(v.into()));
        let log = |attributes| Log {
            attributes,
            event_name: "claude_code.user_prompt".into(),
            ..Log::default()
        };
        assert_eq!(
            stream_of("acme/", &log(vec![session("s-1")])),
            Ok("acme/s-1".into())
        );
        assert_eq!(
            stream_of("acme/", &span(vec![session("s-1")])),
            Ok("acme/s-1".into())
        );
        let both = vec![
            session("s-1"),
            conversation(Value::Str("c-1".into())).remove(0),
        ];
        assert_eq!(
            stream_of("acme/", &span(both.clone())),
            Ok("acme/c-1".into())
        );
        let both: Vec<_> = both.into_iter().rev().collect();
        assert_eq!(stream_of("acme/", &span(both)), Ok("acme/c-1".into()));
        assert_eq!(
            stream_of("acme/", &log(vec![session("traces/ab")])),
            Err(NO_STREAM)
        );
        assert_eq!(
            stream_of("acme/", &log(vec![session("")])),
            Ok("acme/services/unknown_service".into())
        );
    }

    /// Why: the stored span is what a reader of the conversation gets (version 3):
    /// its ids as hex, its 64-bit times as strings (as OTLP/JSON writes them, exact in any
    /// language), its status, its GenAI fields, every other attribute, its events and links,
    /// its messages, as plain JSON values.
    #[test]
    fn a_span_is_stored_as_json_with_all_it_was_sent() {
        let mut attributes = vec![
            ("gen_ai.request.model".into(), Value::Str("gpt-5".into())),
            ("gen_ai.usage.input_tokens".into(), Value::Int(12)),
            (
                "server.address".into(),
                Value::Str("api.example.com".into()),
            ),
            (
                "gen_ai.input.messages".into(),
                Value::Array(vec![Value::Map(vec![
                    ("role".into(), Value::Str("user".into())),
                    ("raw".into(), Value::Bytes(vec![1, 2])),
                    ("t".into(), Value::Double(0.5)),
                    ("ok".into(), Value::Bool(true)),
                    ("none".into(), Value::Empty),
                ])]),
            ),
        ];
        let mut s = span(std::mem::take(&mut attributes));
        (s.dropped_attributes, s.dropped_events, s.dropped_links) = (2, 3, 4);
        s.events = vec![Event {
            time_ns: u64::MAX,
            name: "exception".into(),
            attributes: vec![("exception.type".into(), Value::Str("Boom".into()))],
        }];
        s.links = vec![Link {
            trace_id: [1; 16],
            span_id: [2; 8],
            attributes: vec![("why".into(), Value::Str("retry".into()))],
        }];
        let want = serde_json::json!({
            "version": 3, "resource": {},
            "traceId": "ab".repeat(16), "spanId": "cd".repeat(8), "parentSpanId": "ef".repeat(8),
            "name": "chat gpt-5", "kind": 3,
            "startTimeUnixNano": u64::MAX.to_string(), "endTimeUnixNano": "2",
            "status": { "code": 2, "message": "boom" },
            "requestModel": "gpt-5", "inputTokens": 12,
            "attributes": { "server.address": "api.example.com" },
            "droppedAttributesCount": 2, "droppedEventsCount": 3, "droppedLinksCount": 4,
            "events": [{ "timeUnixNano": u64::MAX.to_string(), "name": "exception", "attributes": { "exception.type": "Boom" } }],
            "links": [{ "traceId": "01".repeat(16), "spanId": "02".repeat(8), "attributes": { "why": "retry" } }],
            "inputMessages": [
                { "role": "user", "parts": [], "raw": "AQI=", "t": 0.5, "ok": true, "none": null }
            ],
            "outputMessages": [],
        });
        assert_eq!(span_json(&s), want);
        let mut root = span(vec![]);
        root.parent_span_id = None;
        assert_eq!(span_json(&root)["parentSpanId"], "");
    }

    /// Why: a log record is stored in its trace's stream (the SDKs put the conversation
    /// on its span, not on it), or its conversation's if it names one itself,
    /// with the ids that join it to its span, its time, severity, event name, body and
    /// attributes, its resource's attributes, as `log_json` writes them; one of no trace and
    /// no conversation is in its service's.
    #[test]
    fn a_log_record_is_stored_in_its_trace_s_stream_with_its_ids() {
        let mut l = Log {
            time_ns: u64::MAX,
            observed_ns: 3,
            severity_number: 9,
            severity_text: "INFO".into(),
            event_name: "app.started".into(),
            body: Value::Str("hello".into()),
            attributes: vec![("k".into(), Value::Int(1))],
            dropped_attributes: 1,
            trace_id: Some([0xab; 16]),
            span_id: Some([0xcd; 8]),
            resource: vec![("service.name".into(), Value::Str("api".into()))].into(),
        };
        let trace = format!("acme/traces/{}", "ab".repeat(16));
        assert_eq!(stream_of("acme/", &l), Ok(trace));
        let want = serde_json::json!({
            "version": 3, "signal": "log",
            "traceId": "ab".repeat(16), "spanId": "cd".repeat(8),
            "timeUnixNano": u64::MAX.to_string(), "observedTimeUnixNano": "3",
            "severityNumber": 9, "severityText": "INFO", "eventName": "app.started",
            "body": "hello", "attributes": { "k": 1 }, "droppedAttributesCount": 1,
            "inputMessages": [], "outputMessages": [],
            "resource": { "service.name": "api" },
        });
        assert_eq!(log_json(&l), want);
        l.attributes
            .push(("gen_ai.conversation.id".into(), Value::Str("c-1".into())));
        assert_eq!(stream_of("acme/", &l), Ok("acme/c-1".into()));
        assert_eq!(log_json(&l)["conversationId"], "c-1");
        l.attributes.clear();
        (l.trace_id, l.span_id) = (None, None);
        assert_eq!(stream_of("acme/", &l), Ok("acme/services/api".into()));
        assert_eq!(
            (
                log_json(&l)["traceId"].clone(),
                log_json(&l)["spanId"].clone()
            ),
            ("".into(), "".into())
        );
    }

    /// Why: the exporter reads the answer in its request's encoding: `{}` or nothing when
    /// every span was taken, else `partialSuccess` with how many were not and why
    /// (`ExportTracePartialSuccess`: rejected_spans 1, error_message 2).
    #[test]
    fn the_answer_says_in_the_request_s_encoding_how_many_spans_were_not_taken() {
        let rs = Span::REJECTED;
        assert_eq!(answer_body(false, 0, "", rs), b"{}");
        assert_eq!(answer_body(true, 0, "", rs), b"");
        let j: serde_json::Value =
            serde_json::from_slice(&answer_body(false, 3, "why", rs)).unwrap();
        assert_eq!(
            j,
            serde_json::json!({ "partialSuccess": { "rejectedSpans": "3", "errorMessage": "why" } })
        );
        // (a log request's: `ExportLogsPartialSuccess`, the same field numbers)
        let j: serde_json::Value =
            serde_json::from_slice(&answer_body(false, 3, "why", Log::REJECTED)).unwrap();
        assert_eq!(
            j,
            serde_json::json!({ "partialSuccess": { "rejectedLogRecords": "3", "errorMessage": "why" } })
        );
        assert_eq!(
            answer_body(true, 3, "why", rs),
            [0x0a, 7, 0x08, 3, 0x12, 3, b'w', b'h', b'y']
        );
        let long = "x".repeat(200);
        let pb = answer_body(true, 300, &long, rs);
        assert_eq!(&pb[..7], [0x0a, 206, 1, 0x08, 0xac, 2, 0x12]);
    }

    fn gzip(b: &[u8]) -> Vec<u8> {
        let mut e = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
        e.write_all(b).unwrap();
        e.finish().unwrap()
    }

    /// Why: the bound is what may be held: a body of exactly it is taken.
    #[test]
    fn gzip_of_exactly_its_bound_is_taken() {
        let b = vec![7u8; 100];
        assert_eq!(gunzip(&gzip(&b), 100), Ok(b.clone()));
        assert_eq!(gunzip(&gzip(&b), 99), Err(TOO_LARGE));
        // every member of a body of several (`cat a.gz b.gz`), each bound by the whole
        let two = [gzip(b"ab"), gzip(b"cd")].concat();
        assert_eq!(gunzip(&two, 4), Ok(b"abcd".to_vec()));
        assert_eq!(gunzip(&two, 3), Err(TOO_LARGE));
    }

    /// Why: an exporter tells a refusal it retries from one it drops by its gRPC code
    /// (OTLP/HTTP's mapping): each status the door answers has its code.
    #[test]
    fn a_refusal_s_status_has_its_grpc_code() {
        for (status, code) in [
            (400, 3),
            (411, 3),
            (413, 3),
            (415, 3),
            (401, 16),
            (403, 7),
            (408, 4),
            (429, 8),
            (507, 8),
            (503, 14),
            (500, 2),
        ] {
            let b = status_body(StatusCode::from_u16(status).unwrap(), "why");
            assert_eq!(b, [&[0x08, code, 0x12, 3][..], b"why"].concat(), "{status}");
        }
    }

    /// Why: one tenant's spans must not push another's out of the door's memory: a tenant
    /// that sends many new spans would make every other tenant's retries store twice.
    #[test]
    fn a_tenant_s_spans_do_not_push_another_s_out_of_the_door_s_memory() {
        let mut spans = Spans::new(2);
        let a = spans.of("acme/").begin(1);
        assert_eq!(a, Begin::New);
        spans.of("acme/").end(1, true);
        for k in 10..20 {
            assert_eq!(spans.of("bolt/").begin(k), Begin::New);
            spans.of("bolt/").end(k, true);
        }
        assert_eq!(spans.of("acme/").begin(1), Begin::Stored);
        assert_eq!(spans.of("bolt/").begin(10), Begin::New, "its own window: 2");
    }

    proptest! {
        /// Why: an exporter that compresses sends the same spans; a body that is not gzip is
        /// bad data, and one that inflates past `most` is refused before it is all held.
        #[test]
        fn gzip_comes_back_as_it_was_sent_up_to_its_bound(
            b in proptest::collection::vec(any::<u8>(), 0..2000),
            most in 0usize..2500,
        ) {
            let z = gzip(&b);
            match gunzip(&z, most) {
                Ok(got) => prop_assert!(got == b && b.len() <= most),
                Err(e) => prop_assert!(b.len() > most && e == TOO_LARGE, "{e}"),
            }
            prop_assert!(gunzip(&b, 4000).is_err() || b.starts_with(&[0x1f, 0x8b]));
        }

        /// Why: the door remembers the spans it stored so that a retry stores none twice, and
        /// a span being stored is not stored again beside it; it forgets the oldest past its
        /// bound, and never one it did not store. Against a list of every span stored.
        #[test]
        fn the_door_s_memory_of_spans_is_a_window_of_those_it_stored(
            steps in proptest::collection::vec((0u64..6, any::<bool>()), 0..60),
            most in 1usize..5,
        ) {
            let mut seen = Seen::new(most);
            let mut stored: Vec<u64> = vec![];
            for (key, ok) in steps {
                let recent = stored.iter().rev().take(most).any(|&k| k == key);
                match seen.begin(key) {
                    Begin::Stored => prop_assert!(recent),
                    Begin::Storing => prop_assert!(false, "nothing is being stored"),
                    Begin::New => {
                        prop_assert!(!recent);
                        prop_assert_eq!(seen.begin(key), Begin::Storing);
                        seen.end(key, ok);
                        if ok {
                            stored.push(key);
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use leader0_gateway::http::{Http, Products};
    use leader0_gateway::testkit::one_node;

    /// The door's products in these tests: OTLP alone.
    const PRODUCTS: Products = |_| Ok(vec![Arc::new(Otlp::default())]);

    async fn door_to(node: SocketAddr, change: impl FnOnce(&mut Http)) -> (Arc<Http>, SocketAddr) {
        leader0_gateway::testkit::door_to(node, PRODUCTS, change).await
    }
    use leader0_gateway::testkit::Node;
    use std::io::Write;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// One request: its status and body. `len` is the Content-Length said (the body's own if
    /// None).
    async fn ask(at: SocketAddr, head: &str, body: &[u8], len: Option<usize>) -> (u16, Vec<u8>) {
        let mut s = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "{head}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
            len.unwrap_or(body.len())
        );
        s.write_all(&[head.as_bytes(), body].concat())
            .await
            .unwrap();
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        let end = got.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let status = String::from_utf8_lossy(&got[9..12]).parse().unwrap();
        (status, got[end + 4..].to_vec())
    }

    /// The status of a request sent as `bytes`, its writing side closed after them if `close`.
    async fn raw(at: SocketAddr, bytes: &[u8], close: bool) -> u16 {
        let mut s = TcpStream::connect(at).await.unwrap();
        s.write_all(bytes).await.unwrap();
        if close {
            s.shutdown().await.unwrap();
        }
        let mut got = vec![];
        s.read_to_end(&mut got).await.unwrap();
        String::from_utf8_lossy(&got[9..12]).parse().unwrap()
    }

    async fn post(at: SocketAddr, token: &str, more: &str, body: &[u8]) -> (u16, Vec<u8>) {
        let head = format!("POST /v1/traces HTTP/1.1\r\nauthorization: Bearer {token}{more}");
        ask(at, &head, body, None).await
    }

    const PB: &str = "\r\ncontent-type: application/x-protobuf";
    const JS: &str = "\r\ncontent-type: application/json";

    /// Why: a share link reads, tails and digests its one stream, nothing else: a request to
    /// OTLP that comes with one is refused, never served by the token it also names (as the
    /// door's own routes refuse one, `a_share_link_reads_and_tails_its_stream_alone`).
    #[tokio::test]
    async fn a_request_with_a_share_link_is_refused() {
        let (_door, at) = door_to("127.0.0.1:1".parse().unwrap(), |_| {}).await;
        for path in ["/v1/traces", "/v1/logs"] {
            for (path, more) in [
                (format!("{path}?share=x"), ""),
                (path.into(), "\r\nleader0-share: x"),
            ] {
                let head = format!("POST {path} HTTP/1.1\r\nauthorization: Bearer acme{JS}{more}");
                assert_eq!(ask(at, &head, b"{}", None).await.0, 403, "{path} {more}");
            }
        }
    }

    /// The events of `stream`, as the read route gives them.
    async fn events(at: SocketAddr, stream: &str) -> Vec<serde_json::Value> {
        let head =
            format!("GET /v1/streams/{stream}/events HTTP/1.1\r\nauthorization: Bearer acme");
        let (status, body) = ask(at, &head, b"", None).await;
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
        let page: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let events = page["events"].as_array().unwrap().iter();
        events
            .map(|e| serde_json::from_str(e["text"].as_str().unwrap()).unwrap())
            .collect()
    }

    fn span(trace: u8, id: u8, conversation: Option<&str>) -> Span {
        let mut attributes = vec![("gen_ai.request.model".into(), Value::Str("gpt-5".into()))];
        if let Some(c) = conversation {
            attributes.push(("gen_ai.conversation.id".into(), Value::Str(c.into())));
        }
        Span {
            trace_id: [trace; 16],
            span_id: [id; 8],
            name: "chat".into(),
            kind: 3,
            attributes,
            ..Span::default()
        }
    }

    /// `spans` as an exporter's protobuf (the encoding `answer_body`'s test pins).
    fn protobuf(spans: &[Span]) -> Vec<u8> {
        fn len(field: u8, b: &[u8], out: &mut Vec<u8>) {
            out.push(field << 3 | 2);
            let mut n = b.len();
            while n >= 0x80 {
                out.push(n as u8 | 0x80);
                n >>= 7;
            }
            out.push(n as u8);
            out.extend_from_slice(b);
        }
        let mut scope = vec![];
        for s in spans {
            let mut o = vec![];
            len(1, &s.trace_id, &mut o);
            len(2, &s.span_id, &mut o);
            len(5, s.name.as_bytes(), &mut o);
            for (k, v) in &s.attributes {
                let (mut kv, mut any) = (vec![], vec![]);
                match v {
                    Value::Str(v) => len(1, v.as_bytes(), &mut any),
                    // (of empty values: an `ArrayValue`'s `values`, 1)
                    Value::Array(a) => len(5, &[0x0a, 0].repeat(a.len()), &mut any),
                    _ => unreachable!(),
                }
                len(1, k.as_bytes(), &mut kv);
                len(2, &any, &mut kv);
                len(9, &kv, &mut o);
            }
            o.extend_from_slice(&[6 << 3, s.kind as u8]);
            len(2, &o, &mut scope);
        }
        let (mut rs, mut req) = (vec![], vec![]);
        len(2, &scope, &mut rs);
        len(1, &rs, &mut req);
        req
    }

    fn gzip(b: &[u8]) -> Vec<u8> {
        let mut e = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
        e.write_all(b).unwrap();
        e.finish().unwrap()
    }

    /// Why: an exporter's spans fill their conversation's stream (and a span of none, its
    /// trace's), each stored once however often the exporter sends it: after an answer it
    /// lost, after a refusal it was told to retry, and while its first try is still storing.
    /// Bad data is refused and not retried; a span no stream can take is named in
    /// `partialSuccess` and the others are stored. Against one node over loopback.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_exporter_s_spans_fill_their_streams_once_however_often_they_are_sent() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = leader0_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, at): (Arc<Http>, _) =
            door_to(node_at, |h| h.body_timeout = Duration::from_millis(200)).await;
        let (a, b, c) = (
            span(1, 1, Some("c-1")),
            span(1, 2, Some("c-1")),
            span(2, 3, None),
        );
        let req = protobuf(&[a.clone(), b.clone(), c.clone()]);
        let trace = format!("acme/traces/{}", "02".repeat(16));
        let stored = [span_json(&a), span_json(&b)];
        for _ in 0..2 {
            // (the second: an exporter whose answer was lost)
            assert_eq!(post(at, "acme", PB, &req).await, (200, vec![]));
            assert_eq!(events(at, "acme/c-1").await, stored);
            assert_eq!(events(at, &trace).await, [span_json(&c)]);
        }
        // in JSON, compressed: `{}`
        let d = span(1, 4, Some("c-1"));
        let js = serde_json::json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": [{
            "traceId": "01".repeat(16), "spanId": "04".repeat(8), "name": "chat", "kind": 3,
            "attributes": [
                { "key": "gen_ai.request.model", "value": { "stringValue": "gpt-5" } },
                { "key": "gen_ai.conversation.id", "value": { "stringValue": "c-1" } },
            ],
        }]}]}]});
        let js = gzip(&serde_json::to_vec(&js).unwrap());
        let gz = format!("{JS}; charset=utf-8\r\ncontent-encoding: gzip");
        assert_eq!(post(at, "acme", &gz, &js).await, (200, b"{}".to_vec()));
        assert_eq!(events(at, "acme/c-1").await[2], span_json(&d));
        // a refusal to retry (no room among the requests in flight), and the retry
        let e = span(1, 5, Some("c-1"));
        let full = door.admitted.admit(usize::MAX).await;
        let (status, _) = post(at, "acme", PB, &protobuf(std::slice::from_ref(&e))).await;
        assert_eq!(status, 503);
        drop(full);
        // a retry while its first try is storing: told to come back, and the span is stored
        // by that first try alone
        let key = e.digest("acme/c-1", &[]);
        assert_eq!(
            door.part::<Otlp>().spans.lock().of("acme/").begin(key),
            Begin::New
        );
        let (status, _) = post(at, "acme", PB, &protobuf(std::slice::from_ref(&e))).await;
        assert_eq!(status, 503);
        door.part::<Otlp>().spans.lock().of("acme/").end(key, false);
        let sent = protobuf(std::slice::from_ref(&e));
        assert_eq!(post(at, "acme", PB, &sent).await, (200, vec![]));
        assert_eq!(events(at, "acme/c-1").await.len(), 4);
        // a span no stream can take, beside one that is stored
        let bad = span(3, 6, Some("c\0nul"));
        let f = span(3, 7, Some("c-2"));
        let (status, body) = post(at, "acme", PB, &protobuf(&[bad.clone(), f.clone()])).await;
        assert_eq!(
            (status, &body[..5]),
            (200, &[0x0a, body.len() as u8 - 2, 0x08, 1, 0x12][..])
        );
        assert_eq!(events(at, "acme/c-2").await, [span_json(&f)]);
        // bad data, an encoding the door does not speak, a token that does not write, a
        // body past the bound (said, or inflated to)
        let zeros = gzip(&vec![0; MAX_REQUEST + 1]);
        let refused = [
            (post(at, "acme", PB, b"\x0a\x05ab").await, 400),
            (post(at, "acme", JS, b"{").await, 400),
            (
                post(
                    at,
                    "acme",
                    &format!("{PB}\r\ncontent-encoding: gzip"),
                    b"no",
                )
                .await,
                400,
            ),
            (
                post(at, "acme", "\r\ncontent-type: text/plain", b"{}").await,
                415,
            ),
            (
                post(at, "acme", &format!("{JS}\r\ncontent-encoding: br"), b"{}").await,
                415,
            ),
            (post(at, "acme-reads", PB, &sent).await, 403),
            (
                post(
                    at,
                    "acme",
                    &format!("{PB}\r\ncontent-encoding: gzip"),
                    &zeros,
                )
                .await,
                413,
            ),
        ];
        for (i, ((status, body), want)) in refused.into_iter().enumerate() {
            assert_eq!(status, want, "{i}: {}", String::from_utf8_lossy(&body));
        }
        let head = format!("POST /v1/traces HTTP/1.1\r\nauthorization: Bearer acme{PB}");
        assert_eq!(ask(at, &head, b"", Some(MAX_REQUEST + 1)).await.0, 413);
        // (exactly the bound is taken: then waited for, as it does not come)
        assert_eq!(ask(at, &head, b"", Some(MAX_REQUEST)).await.0, 408);
        // no length said, a body shorter than said, one that does not come
        let head = format!("{head}\r\nconnection: close\r\n");
        assert_eq!(raw(at, format!("{head}\r\n").as_bytes(), false).await, 411);
        let short = format!("{head}content-length: 100\r\n\r\nshort");
        assert_eq!(raw(at, short.as_bytes(), true).await, 400);
        assert_eq!(raw(at, short.as_bytes(), false).await, 408);
        // a protobuf request's refusal is a `google.rpc.Status` (code 1, message 2)
        let (status, body) = post(at, "acme", PB, b"\x0a\x05ab").await;
        assert_eq!((status, &body[..3]), (400, &[0x08, 3, 0x12][..]));
        let (status, body) = post(at, "acme", JS, b"{").await;
        let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            (status, &j["code"]),
            (400, &serde_json::json!("bad_request"))
        );
        // a chunked body, as an exporter that streams it sends
        let g = span(4, 8, Some("c-3"));
        let pb = protobuf(std::slice::from_ref(&g));
        let chunked = format!(
            "POST /v1/traces HTTP/1.1\r\nauthorization: Bearer acme{PB}\r\nconnection: close\r\n\
             transfer-encoding: chunked\r\n\r\n{:x}\r\n",
            pb.len()
        );
        let chunked = [chunked.as_bytes(), &pb, b"\r\n0\r\n\r\n"].concat();
        assert_eq!(raw(at, &chunked, false).await, 200);
        assert_eq!(events(at, "acme/c-3").await, [span_json(&g)]);
        // a conversation id that is no name's last part: not taken, the others are
        let (h, i) = (span(5, 9, Some("c-4/events")), span(5, 10, Some("c-4")));
        let (status, body) = post(at, "acme", PB, &protobuf(&[h, i.clone()])).await;
        assert_eq!((status, &body[2..4]), (200, &[0x08, 1][..]));
        assert!(body.ends_with(NO_STREAM.as_bytes()), "it says why");
        assert_eq!(events(at, "acme/c-4").await, [span_json(&i)]);
        assert_eq!(events(at, "acme/c-1").await.len(), 4);
        drop(node);
    }

    /// The spans a route stream holds, read from its start by the door's reader, each event
    /// decoded as the router decodes it.
    async fn held(door: &Http, stream: &str) -> Vec<Span> {
        let mut c = door.reader(stream, "").unwrap();
        let mut out = vec![];
        loop {
            let evs = c.poll(1 << 20).await.unwrap();
            if evs.is_empty() {
                return out;
            }
            for e in evs {
                out.extend(decode_protobuf::<Span>(&e.payload).unwrap().records);
            }
        }
    }

    /// Why (docs/TRACE-ROUTER.md, `TraceRouter`'s `ack_after_both`): a routed tenant's
    /// spans fill its route streams as they fill their conversations', each once however
    /// often it is sent, in its trace's shard; the exporter is told 200 only once both hold
    /// it, so a retry while the route stream's append is storing is told to come back. A
    /// tenant the router does not name has no route stream, and no tenant reads one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_routed_tenant_s_spans_fill_its_route_streams_once() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = leader0_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        const ROUTED: Products = |_| {
            let router = serde_json::json!({"shards": 2, "prefixes": {"acme": {}}});
            let otlp = Otlp {
                route: Route::of(&router).unwrap(),
                ..Otlp::default()
            };
            Ok(vec![Arc::new(otlp)])
        };
        let (door, at) = leader0_gateway::testkit::door_to(node_at, ROUTED, |_| {}).await;
        // (traces 1 and 2 end in an odd and an even byte: shards 1 and 0)
        let (a, b, c) = (
            span(1, 1, Some("c-1")),
            span(1, 2, Some("c-1")),
            span(2, 3, None),
        );
        let req = protobuf(&[a.clone(), b.clone(), c.clone()]);
        for _ in 0..2 {
            // (the second: an exporter whose answer was lost)
            assert_eq!(post(at, "acme", PB, &req).await, (200, vec![]));
            assert_eq!(held(&door, "_route/acme/1").await, [a.clone(), b.clone()]);
            assert_eq!(held(&door, "_route/acme/0").await, std::slice::from_ref(&c));
        }
        // a retry while the route stream's append of its first try is storing: 503, and the
        // span is in each stream once
        let d = span(1, 4, Some("c-1"));
        let key = d.digest("_route/acme/1", &[]);
        let spans = || door.part::<Otlp>().spans.lock();
        assert_eq!(spans().of("acme/").begin(key), Begin::New);
        let one = protobuf(std::slice::from_ref(&d));
        assert_eq!(post(at, "acme", PB, &one).await.0, 503);
        assert_eq!(
            events(at, "acme/c-1").await.len(),
            3,
            "its own stream's append stored"
        );
        spans().of("acme/").end(key, false);
        assert_eq!(post(at, "acme", PB, &one).await, (200, vec![]));
        assert_eq!(events(at, "acme/c-1").await.len(), 3);
        assert_eq!(held(&door, "_route/acme/1").await.len(), 3);
        // a tenant not routed: its spans in their stream alone
        let e = span(1, 5, Some("c-9"));
        let req = protobuf(std::slice::from_ref(&e));
        assert_eq!(post(at, "bolt", PB, &req).await, (200, vec![]));
        assert_eq!(
            door.client.streams("_route/").await.unwrap(),
            ["_route/acme/0", "_route/acme/1"]
        );
        // no tenant reads or writes a route stream
        for (method, path) in [("GET", "events"), ("POST", "events")] {
            let head = format!(
                "{method} /v1/streams/_route%2Facme%2F1/{path} HTTP/1.1\r\nauthorization: Bearer acme"
            );
            assert_eq!(ask(at, &head, b"x", None).await.0, 403, "{method}");
        }
        drop(node);
    }

    /// Why (`DoorRoom` in crates/models, `MC_door_room_extra_after`): two exporters' gzip
    /// bodies, each with what it may inflate to, that fit one at a time are both stored. The
    /// room to inflate into was taken after the body's, holding it: an exporter holding its
    /// body's room waited for the other's to inflate, and that one for it.
    /// Taken in the one admission at the body's first part, the second waits holding nothing.
    /// Why: an exporter's log records fill the stream of their trace (or the conversation
    /// they name), each once however often it is sent; one of no trace and no conversation
    /// is in its service's; one of a conversation id no stream holds is named in
    /// `partialSuccess` (`rejectedLogRecords`) and the others are stored. Against one node over
    /// loopback.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_exporter_s_log_records_fill_their_streams_once() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = leader0_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (_door, at): (Arc<Http>, _) = door_to(node_at, |_| {}).await;
        let logs = serde_json::json!({ "resourceLogs": [{
            "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "api" } }] },
            "scopeLogs": [{ "logRecords": [
                { "traceId": "01".repeat(16), "spanId": "02".repeat(8), "eventName": "gen_ai.user.message",
                  "body": { "kvlistValue": { "values": [{ "key": "content", "value": { "stringValue": "hi" } }] } },
                  "attributes": [{ "key": "gen_ai.conversation.id", "value": { "stringValue": "c-1" } }] },
                { "traceId": "01".repeat(16), "spanId": "03".repeat(8), "severityText": "WARN",
                  "body": { "stringValue": "slow" } },
                { "body": { "stringValue": "of no trace" } },
                { "body": { "stringValue": "of no stream" },
                  "attributes": [{ "key": "gen_ai.conversation.id", "value": { "stringValue": "a b" } }] },
            ]}],
        }]});
        let body = serde_json::to_vec(&logs).unwrap();
        let head = "POST /v1/logs HTTP/1.1\r\nauthorization: Bearer acme\r\ncontent-type: application/json";
        let trace = format!("acme/traces/{}", "01".repeat(16));
        for _ in 0..2 {
            // (the second: an exporter whose answer was lost)
            let (status, said) = ask(at, head, &body, None).await;
            assert_eq!(status, 200, "{}", String::from_utf8_lossy(&said));
            let said: serde_json::Value = serde_json::from_slice(&said).unwrap();
            assert_eq!(said["partialSuccess"]["rejectedLogRecords"], "1", "{said}");
            let c = events(at, "acme/c-1").await;
            assert_eq!(c.len(), 1, "{c:?}");
            assert_eq!(
                (c[0]["signal"].as_str(), c[0]["spanId"].as_str()),
                (Some("log"), Some("0202020202020202"))
            );
            assert_eq!(c[0]["inputMessages"][0]["parts"][0]["content"], "hi");
            assert_eq!(c[0]["resource"]["service.name"], "api");
            let service = events(at, "acme/services/api").await;
            assert_eq!(service.len(), 1, "{service:?}");
            assert_eq!(service[0]["body"], "of no trace");
            let t = events(at, &trace).await;
            assert_eq!(t.len(), 1, "{t:?}");
            assert_eq!(
                (t[0]["severityText"].as_str(), t[0]["body"].as_str()),
                (Some("WARN"), Some("slow"))
            );
        }
        // in protobuf: what an SDK sends (`ExportLogsServiceRequest`), its answer protobuf
        let mut rec = vec![0x4a, 16];
        rec.extend_from_slice(&[4; 16]);
        rec.extend_from_slice(&[0x2a, 7, 0x0a, 5]);
        rec.extend_from_slice(b"hello");
        let mut scope = vec![0x12, rec.len() as u8];
        scope.extend_from_slice(&rec);
        let mut rs = vec![0x12, scope.len() as u8];
        rs.extend_from_slice(&scope);
        let mut req = vec![0x0a, rs.len() as u8];
        req.extend_from_slice(&rs);
        let head = "POST /v1/logs HTTP/1.1\r\nauthorization: Bearer acme\r\ncontent-type: application/x-protobuf";
        assert_eq!(ask(at, head, &req, None).await, (200, vec![]));
        let t = events(at, &format!("acme/traces/{}", "04".repeat(16))).await;
        assert_eq!((t.len(), t[0]["body"].as_str()), (1, Some("hello")));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_gzip_exports_that_fit_one_at_a_time_are_both_stored() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = leader0_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (a, b) = (
            gzip(&protobuf(&[span(1, 1, Some("x"))])),
            gzip(&protobuf(&[span(2, 2, Some("y"))])),
        );
        // (room for both bodies and one inflation, less a byte)
        let room = MAX_REQUEST + a.len() + b.len() - 1;
        let (door, at): (Arc<Http>, _) = door_to(node_at, |h| {
            h.body_timeout = Duration::from_secs(10);
            h.admitted = leader0_wire::rpc::Meter::new(room);
        })
        .await;
        // b's head and the first half of its body, then a whole, then the rest of b
        let mut slow = TcpStream::connect(at).await.unwrap();
        let head = format!(
            "POST /v1/traces HTTP/1.1\r\nauthorization: Bearer acme{PB}\r\ncontent-encoding: gzip\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
            b.len()
        );
        slow.write_all(&[head.as_bytes(), &b[..b.len() / 2]].concat())
            .await
            .unwrap();
        while door.admitted.held() == 0 {
            tokio::task::yield_now().await;
        }
        let gz = format!("{PB}\r\ncontent-encoding: gzip");
        let whole = tokio::spawn(async move { post(at, "acme", &gz, &a).await.0 });
        // (time for the door to take a's request: slower, the test only passes more easily)
        tokio::time::sleep(Duration::from_millis(300)).await;
        // and a ready append, behind them
        let ready = tokio::spawn(async move {
            let head = "POST /v1/streams/acme/r/events HTTP/1.1\r\nauthorization: Bearer acme";
            ask(at, head, b"r", None).await.0
        });
        slow.write_all(&b[b.len() / 2..]).await.unwrap();
        let mut got = vec![];
        slow.read_to_end(&mut got).await.unwrap();
        let got = String::from_utf8_lossy(&got).to_string();
        assert!(got.starts_with("HTTP/1.1 200"), "{got}");
        assert_eq!(whole.await.unwrap(), 200);
        assert_eq!(ready.await.unwrap(), 200);
        assert_eq!(door.admitted.held(), 0, "all of it given back once stored");
    }

    /// Why: a JSON body is built as a `Value` of ~100 times its size, and its room is
    /// `JSON_FACTOR` times its length (a protobuf body's is its length): one past what the
    /// door's room holds of it is refused (413) before it is parsed, one a protobuf body of
    /// the same size is not, and one that fits is served.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_json_body_is_held_as_what_it_parses_to() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = leader0_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let most = (1 << 20) / JSON_FACTOR;
        let (_door, at): (Arc<Http>, _) = door_to(node_at, |h| {
            (h.admitted, h.budget) = (leader0_wire::rpc::Meter::new(1 << 20), 1 << 20);
        })
        .await;
        let json_of = |len: usize| {
            let head = br#"{"resourceSpans":[],"pad":""#;
            [&head[..], &vec![b'x'; len - head.len() - 2], br#""}"#].concat()
        };
        assert_eq!(post(at, "acme", JS, &json_of(most)).await.0, 200);
        assert_eq!(post(at, "acme", JS, &json_of(most + 1)).await.0, 413);
        // (a gzip body of JSON inflates to a sixteenth of that)
        let gz = format!("{JS}\r\ncontent-encoding: gzip");
        let gz_most = most / 16;
        assert_eq!(post(at, "acme", &gz, &gzip(&json_of(gz_most))).await.0, 200);
        assert_eq!(
            post(at, "acme", &gz, &gzip(&json_of(gz_most + 1))).await.0,
            413
        );
        // a body of no length said (chunked) is taken up to that, whatever the door's room
        let json = json_of(most);
        let chunked = format!(
            "POST /v1/traces HTTP/1.1\r\nauthorization: Bearer acme{JS}\r\nconnection: close\r\n\
             transfer-encoding: chunked\r\n\r\n{:x}\r\n",
            json.len()
        );
        let chunked = [chunked.as_bytes(), &json, b"\r\n0\r\n\r\n"].concat();
        assert_eq!(raw(at, &chunked, false).await, 200);
        let pb = protobuf(&[span(1, 1, Some("r"))]);
        assert_eq!(
            post(at, "acme", PB, &[pb, vec![0; most]].concat()).await.0,
            400
        );
        // the room it holds: `JSON_FACTOR` times a JSON body (and a gzip one's inflated bound)
        let (door, at): (Arc<Http>, _) = door_to(node_at, |h| {
            h.body_timeout = Duration::from_millis(200);
            (h.admitted, h.budget) = (leader0_wire::rpc::Meter::new(1 << 20), 1 << 20);
        })
        .await;
        let len = most / 2;
        let cost = len * JSON_FACTOR;
        let taken = door.admitted.admit((1 << 20) - cost + 1).await;
        assert_eq!(post(at, "acme", JS, &json_of(len)).await.0, 503);
        drop(taken);
        let taken = door.admitted.admit((1 << 20) - cost).await;
        assert_eq!(post(at, "acme", JS, &json_of(len)).await.0, 200);
        drop(taken);
        // (a gzip one holds a sixteenth's, not all: with all but that taken, a small one is served)
        let gz_cost = gz_most * JSON_FACTOR;
        let small = gzip(&json_of(100));
        let taken = door
            .admitted
            .admit((1 << 20) - gz_cost - small.len() + 1)
            .await;
        assert_eq!(post(at, "acme", &gz, &small).await.0, 503);
        drop(taken);
        let taken = door.admitted.admit((1 << 20) - gz_cost - small.len()).await;
        assert_eq!(post(at, "acme", &gz, &small).await.0, 200);
        drop(taken);
    }

    /// Why (`Bounded` of `DoorRoom`): a protobuf value is 4 bytes on the wire and ~90 decoded,
    /// and a request held its bytes alone: requests let in together held many times the door's
    /// room. What it decodes to is held too, until its spans are stored; with no room for it now
    /// it is told to come back (503), and one that decodes to more than all of the room is too
    /// large (413). All it took is given back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_protobuf_request_holds_what_it_decodes_to_until_it_is_stored() {
        const VALUES: usize = 80_000;
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = leader0_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let limit = 8 << 20;
        let body_of = |id: u8| {
            // (the costliest there is: past what an ordinary request is let in with; of a few
            // spans, each an event its stream takes)
            let spans = (0..4).map(|n| {
                let mut s = span(id, n + 1, Some("v"));
                let empty = Value::Array(vec![Value::Empty; VALUES / 4]);
                s.attributes.push((String::new(), empty));
                s
            });
            protobuf(&spans.collect::<Vec<_>>())
        };
        let (door, at): (Arc<Http>, _) = door_to(node_at, |h| {
            h.admitted = leader0_wire::rpc::Meter::new(limit);
        })
        .await;
        let decoded = VALUES * size_of::<Value>();
        assert!(decoded > (ORDINARY + 1) * body_of(1).len() / 2 + ROOM_STEP);
        let gz = format!("{PB}\r\ncontent-encoding: gzip");
        for (head, body) in [(PB.to_string(), body_of(1)), (gz, gzip(&body_of(2)))] {
            let sent = tokio::spawn(async move { post(at, "acme", &head, &body).await.0 });
            // (what it holds while its span's append is under way)
            let (mut least, mut most) = (usize::MAX, 0);
            while !sent.is_finished() {
                let storing = |d: &Http| {
                    let otlp = d.part::<Otlp>();
                    !otlp.spans.lock().of("acme/").storing.is_empty()
                };
                if storing(&door) {
                    let held = door.admitted.held();
                    if storing(&door) {
                        (least, most) = (least.min(held), most.max(held));
                    }
                }
                tokio::task::yield_now().await;
            }
            assert_eq!(sent.await.unwrap(), 200);
            assert!((decoded..limit).contains(&least), "{least}, of {decoded}");
            assert!(most < limit, "a gzip body's bound is given back: {most}");
            assert_eq!(door.admitted.held(), 0);
        }
        // no room for its values beside another's: it does not wait holding its body's
        let other = door.admitted.admit(limit - (2 << 20)).await;
        let started = leader0_gateway::clock::now();
        assert_eq!(post(at, "acme", PB, &body_of(3)).await.0, 503);
        assert!(
            leader0_gateway::clock::now() - started < door.body_timeout,
            "it waited"
        );
        assert_eq!(door.admitted.held(), limit - (2 << 20));
        drop(other);
        assert_eq!(post(at, "acme", PB, &body_of(3)).await.0, 200);
        assert_eq!(events(at, "acme/v").await.len(), 12);
        // an ordinary request, let in behind others that wait for the door's room: a semaphore
        // with a queue has none to take without waiting, so what one decodes to is let in with it
        let mut others = door.admitted.admit(limit).await.unwrap();
        let ordinary: Vec<_> = (10..60).map(|id| span(2, id, Some("o"))).collect();
        let ordinary = protobuf(&ordinary);
        let next = tokio::spawn(async move { post(at, "acme", PB, &ordinary).await.0 });
        // (it asks for its room, and then the other does)
        tokio::time::sleep(Duration::from_millis(500)).await;
        let queued = tokio::spawn({
            let admitted = door.admitted.clone();
            async move { admitted.admit(limit).await.is_some() }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(others.split(1 << 20));
        assert_eq!(next.await.unwrap(), 200);
        assert!(!queued.is_finished(), "it still waits");
        drop(others);
        assert!(queued.await.unwrap());
        // a body of no length said, its first part sent: held as the most it may be, not as
        // many times that, or two that stall hold the door
        let (door, slow): (Arc<Http>, _) = door_to(node_at, |_| {}).await;
        let mut conn = tokio::net::TcpStream::connect(slow).await.unwrap();
        let begun = format!(
            "POST /v1/traces HTTP/1.1\r\nauthorization: Bearer acme{PB}\r\ntransfer-encoding: chunked\r\n\r\n1\r\n\n\r\n"
        );
        conn.write_all(begun.as_bytes()).await.unwrap();
        let begun = async {
            while door.admitted.held() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        (tokio::time::timeout(Duration::from_secs(20), begun).await).expect("its room");
        assert!(
            door.admitted.held() < 3 * MAX_REQUEST,
            "{}",
            door.admitted.held()
        );
        drop(conn);
        // more than all of the room
        let (door, at): (Arc<Http>, _) = door_to(node_at, |h| {
            h.admitted = leader0_wire::rpc::Meter::new(1 << 20);
        })
        .await;
        assert_eq!(post(at, "acme", PB, &body_of(4)).await.0, 413);
        assert_eq!(door.admitted.held(), 0);
        drop(node);
    }

    /// Why: room is asked for only when what was given is used up, and only for what is
    /// missing: asked for more, a request is told there is none while there is.
    #[test]
    fn a_request_asks_for_the_room_it_lacks_and_no_more() {
        let asked = std::cell::RefCell::new(vec![]);
        let mut room = |n: usize| {
            asked.borrow_mut().push(n);
            Ok(n.max(10))
        };
        let mut left = Left::new(Some(&mut room));
        // (4 of 10 given; the other 6; 3 of the next 10; 9, of which 7 are there)
        for n in [4, 6, 3, 9] {
            left.bytes(n).unwrap();
        }
        assert_eq!(*asked.borrow(), [4, 3, 2]);
    }

    /// Why (`Bounded` of `DoorRoom`): a request holds its body, the strings copied out of it
    /// and what it decodes to, in steps: let in with an ordinary one's, and, decoded, with what
    /// it came to. One that comes to exactly all the door's room is let in.
    #[tokio::test]
    async fn a_protobuf_request_s_room_is_its_body_twice_and_what_it_decodes_to() {
        let nowhere = || "127.0.0.1:1".parse().unwrap();
        let (door, at): (Arc<Http>, _) = door_to(nowhere(), |_| {}).await;
        let mut conn = TcpStream::connect(at).await.unwrap();
        let begun = format!(
            "POST /v1/traces HTTP/1.1\r\nhost: x\r\nauthorization: Bearer acme{PB}\r\ncontent-length: 1000\r\n\r\n\n"
        );
        conn.write_all(begun.as_bytes()).await.unwrap();
        let let_in = 2 * 1000 + 8 * 1000 + (64 << 10);
        let begun = async {
            while door.admitted.held() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        (tokio::time::timeout(Duration::from_secs(20), begun).await).expect("its room");
        assert_eq!(door.admitted.held(), let_in, "as it is let in");

        let body = protobuf(&[span(1, 1, Some(&"c".repeat(500)))]);
        let (compressed, step) = (10, 64 << 10);
        let mut room = door.admitted.admit(1 << 20).await;
        decode_held::<Span>(&door, &body, compressed, &mut room).unwrap();
        let held = room.map(|r| r.num_permits());
        assert_eq!(held, Some(compressed + 2 * body.len() + step), "decoded");

        for (limit, fits) in [(step, Ok(1)), (step - 1, Err(PAST_ROOM))] {
            let (door, _): (Arc<Http>, _) = door_to(nowhere(), |h| {
                h.admitted = leader0_wire::rpc::Meter::new(limit);
            })
            .await;
            let got = decode_held::<Span>(&door, &body, 0, &mut None);
            assert_eq!(got.map(|d| d.records.len()), fits, "{limit}");
        }
    }

    /// A tenancy that counts what is asked to be stored.
    #[derive(Default)]
    struct Asked(std::sync::atomic::AtomicU64);

    impl leader0_gateway::admit::Held for Asked {
        fn admit<'a>(
            &'a self,
            _: &'a str,
            _: u64,
        ) -> leader0_gateway::admit::Fut<'a, Result<(), leader0_gateway::admit::Refused>> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Box::pin(async { Ok(()) })
        }

        fn rate(
            &self,
            _: u64,
        ) -> leader0_gateway::admit::Fut<'_, Result<(), leader0_gateway::admit::Refused>> {
            Box::pin(async { Ok(()) })
        }

        fn meter(&self, _: leader0_gateway::admit::Use, _: u64) {}

        fn meters(&self) -> bool {
            false
        }
    }

    /// Why: a batch is a gateway's or a collector's, of many conversations: one whose stream
    /// refuses its spans for good (an owner has it; the tenant's quota) must not hold the
    /// others back. They are stored, and the answer is a partial success that counts the spans
    /// refused and says why, which an exporter does not send again; told 503 for the whole
    /// batch, it sent it again until it gave all of it up. A stream that refuses for now is
    /// still the whole request's answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stream_that_refuses_its_spans_for_good_does_not_hold_the_others_back() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = leader0_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, at): (Arc<Http>, _) = door_to(node_at, |_| {}).await;
        let client = leader0_client::Client::connect(&[format!("tcp://{node_at}")], "tok").unwrap();
        let _owner = client.own("acme/owned").await.unwrap();
        let batch = [
            span(1, 1, Some("owned")),
            span(1, 2, Some("free")),
            span(1, 3, Some("owned")),
            span(1, 4, None),
        ];
        for _ in 0..2 {
            let (status, body) = post(at, "acme", PB, &protobuf(&batch)).await;
            let said = String::from_utf8_lossy(&body);
            assert_eq!(status, 200, "{said}");
            // (`partial_success`, 1: `rejected_spans`, 1, and `error_message`, 2)
            assert_eq!((body[0], &body[2..4]), (0x0a, &[0x08, 2][..]), "{said}");
            assert!(said.contains("acme/owned has an owner"), "{said}");
        }
        assert_eq!(events(at, "acme/free").await.len(), 1);
        let trace = format!("acme/traces/{}", "01".repeat(16));
        assert_eq!(events(at, &trace).await.len(), 1);
        // the same of a log record's stream
        let head = format!("POST /v1/logs HTTP/1.1\r\nauthorization: Bearer acme{JS}");
        let logs = serde_json::json!({ "resourceLogs": [{ "scopeLogs": [{ "logRecords": [
            { "body": { "stringValue": "x" }, "attributes": [
                { "key": "gen_ai.conversation.id", "value": { "stringValue": "owned" } }] },
        ]}]}]});
        let (status, body) = ask(at, &head, &serde_json::to_vec(&logs).unwrap(), None).await;
        let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            (status, &j["partialSuccess"]["rejectedLogRecords"]),
            (200, &serde_json::json!("1"))
        );
        // a tenant that may store to one stream more: the others are refused, by its quota
        let counted = leader0_gateway::admit::testing::Counted::new();
        let held = counted.quota(leader0_gateway::admit::testing::Room::Streams(1));
        let one = leader0_gateway::testkit::tenant_held(&door, 0, held);
        let spans = vec![
            span(2, 1, Some("q1")),
            span(2, 2, Some("q2")),
            span(2, 3, Some("q1")),
        ];
        let got = store(&door, &one, spans, STORE_FOR).await.ok();
        assert_eq!(got, Some((1, "at its quota: acme/q2".into())));
        assert_eq!(events(at, "acme/q1").await.len(), 2);
        // a stream that said it has an owner is not asked again, nor its tenant charged for it
        let asked = Arc::new(Asked::default());
        let one = leader0_gateway::testkit::tenant_held(&door, 0, asked.clone());
        let spans = (1..4).map(|n| span(3, n, Some("owned"))).collect();
        let got = store(&door, &one, spans, STORE_FOR).await.ok();
        assert_eq!(got.map(|g| g.0), Some(3));
        assert_eq!(asked.0.load(std::sync::atomic::Ordering::Relaxed), 1);
        // no node to ask: the request's answer, to be sent again
        drop((client, node));
        let (_door, at) = door_to("127.0.0.1:1".parse().unwrap(), |h| {
            h.body_timeout = Duration::from_millis(200);
            let nowhere = ["tcp://127.0.0.1:1".to_string()];
            let mut client = leader0_client::Client::connect(&nowhere, "tok").unwrap();
            let soon = Duration::from_millis(200);
            client.set_append_deadline(soon).unwrap();
            h.client = client;
        })
        .await;
        assert_eq!(post(at, "acme", PB, &protobuf(&batch)).await.0, 503);
    }

    /// Why: a request's bytes are held among the door's requests in flight for as long as
    /// its spans are: a compressed one as what it may inflate to (else small bodies that
    /// inflate past the door's room hold memory nobody counts), and through the store,
    /// which goes on after an exporter gives up. The store stops between two spans at its
    /// deadline, never mid-append, and the request is told to come back for the rest.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_holds_its_room_while_its_spans_are_stored_and_stops_at_its_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = leader0_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (door, at): (Arc<Http>, _) = door_to(node_at, |h| {
            h.body_timeout = Duration::from_millis(200);
            h.admitted = leader0_wire::rpc::Meter::new(MAX_REQUEST + (1 << 20));
        })
        .await;
        let a = protobuf(&[span(1, 1, Some("r"))]);
        let held = door.admitted.admit(2 << 20).await;
        // (room for a plain body, none for what a compressed one may inflate to)
        assert_eq!(post(at, "acme", PB, &a).await.0, 200);
        let gz = format!("{PB}\r\ncontent-encoding: gzip");
        assert_eq!(post(at, "acme", &gz, &gzip(&a)).await.0, 503);
        drop(held);
        assert_eq!(post(at, "acme", &gz, &gzip(&a)).await, (200, vec![]));
        assert_eq!(door.admitted.held(), 0, "all of it given back once stored");
        // more spans than a request may hold; a span with a bad id beside one taken
        let many: Vec<Span> = (0..=MAX_SPANS).map(|_| span(3, 3, None)).collect();
        assert_eq!(post(at, "acme", PB, &protobuf(&many)).await.0, 413);
        let attrs = serde_json::json!([
            { "key": "gen_ai.conversation.id", "value": { "stringValue": "b" } }
        ]);
        let js = serde_json::json!({ "resourceSpans": [{ "scopeSpans": [{ "spans": [
            { "traceId": "04".repeat(15), "spanId": "04".repeat(8), "attributes": attrs },
            { "traceId": "04".repeat(16), "spanId": "05".repeat(8), "attributes": attrs },
        ]}]}]});
        let (status, body) = post(at, "acme", JS, &serde_json::to_vec(&js).unwrap()).await;
        let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            (status, &j["partialSuccess"]["rejectedSpans"]),
            (200, &serde_json::json!("1"))
        );
        assert_eq!(events(at, "acme/b").await.len(), 1);
        // a chunked body past the bound
        let head = format!(
            "POST /v1/traces HTTP/1.1\r\nauthorization: Bearer acme{PB}\r\nconnection: close\r\n\
             transfer-encoding: chunked\r\n\r\n"
        );
        let mut s = TcpStream::connect(at).await.unwrap();
        s.write_all(head.as_bytes()).await.unwrap();
        let (mut r, mut w) = s.into_split();
        let writer = tokio::spawn(async move {
            let chunk = [
                format!("{:x}\r\n", 1 << 20).into_bytes(),
                vec![0x0a; 1 << 20],
                b"\r\n".to_vec(),
            ]
            .concat();
            for _ in 0..17 {
                if w.write_all(&chunk).await.is_err() {
                    return;
                }
            }
            let _ = w.write_all(b"0\r\n\r\n").await;
        });
        let mut got = vec![];
        let _ = r.read_to_end(&mut got).await;
        writer.abort();
        assert_eq!(&got[9..12], b"413");
        // the store's deadline: nothing more after it, and 503 for the rest
        let tenant = leader0_gateway::testkit::tenant_of(&door, 0);
        let spans = vec![span(2, 1, Some("d")), span(2, 2, Some("d"))];
        let got = store(&door, &tenant, spans.clone(), Duration::ZERO).await;
        assert_eq!(got.err().map(|r| r.0.as_u16()), Some(503));
        assert!(events(at, "acme/d").await.is_empty());
        let got = store(&door, &tenant, spans, Duration::from_secs(60)).await;
        assert_eq!(got.ok(), Some((0, String::new())));
        assert_eq!(events(at, "acme/d").await.len(), 2);
        drop(node);
    }
}
