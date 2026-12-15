//! The Kafka protocol's primitive types, in both encodings: the classic one (`i16`/`i32`
//! lengths) and the flexible one of KIP-482 (unsigned-varint lengths plus one, tagged fields
//! after each structure), and the request and response headers. Every read is checked: a
//! request is untrusted bytes from the network, and nothing here panics or allocates by a count
//! it was told (`#[cfg(kani)] mod proofs`, `props`). From darkfiber#954 (almostintuitive).

use bytes::{BufMut, BytesMut};

/// Why bytes do not read: what was expected and not there. A reason of its own, no formatting
/// and no backtrace, so that a refusal costs no more than a read (and a proof's model stays
/// small: `proofs`). The listener's handlers take it as any error (`anyhow`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Malformed(pub &'static str);

impl std::fmt::Display for Malformed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Malformed {}

/// A read's result.
pub type Result<T, E = Malformed> = std::result::Result<T, E>;

/// `Ok`, or refused for `why`.
pub fn check(ok: bool, why: &'static str) -> Result<()> {
    match ok {
        true => Ok(()),
        false => Err(Malformed(why)),
    }
}

/// A request's body, read in its version's encoding (`flex`: KIP-482's compact one).
pub struct Rd<'a> {
    pub buf: &'a [u8],
    pub flex: bool,
}

impl<'a> Rd<'a> {
    pub fn new(buf: &'a [u8], flex: bool) -> Self {
        Rd { buf, flex }
    }

    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        check(self.buf.len() >= n, "truncated")?;
        let (head, tail) = self.buf.split_at(n);
        self.buf = tail;
        Ok(head)
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut a = [0u8; N];
        a.copy_from_slice(self.take(N)?);
        Ok(a)
    }

    pub fn i8(&mut self) -> Result<i8> {
        Ok(i8::from_be_bytes(self.fixed()?))
    }
    pub fn bool(&mut self) -> Result<bool> {
        Ok(self.i8()? != 0)
    }
    pub fn i16(&mut self) -> Result<i16> {
        Ok(i16::from_be_bytes(self.fixed()?))
    }
    pub fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.fixed()?))
    }
    pub fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.fixed()?))
    }
    pub fn uuid(&mut self) -> Result<[u8; 16]> {
        self.fixed()
    }

    /// An unsigned varint of at most 5 bytes (a `u32`): the fifth holds the top 4 bits alone,
    /// and so ends it.
    pub fn uvarint(&mut self) -> Result<u32> {
        let (mut v, mut i) = (0u32, 0);
        loop {
            let b = self.take(1)?[0];
            check(i < 4 || b <= 0x0f, "an unsigned varint past 32 bits")?;
            v |= ((b & 0x7f) as u32) << (7 * i);
            if b & 0x80 == 0 {
                return Ok(v);
            }
            i += 1;
        }
    }

    /// A length: `None` for null (`-1`, or a compact `0`).
    fn len(&mut self, classic: i32) -> Result<Option<usize>> {
        if self.flex {
            let n = self.uvarint()?;
            return Ok(n.checked_sub(1).map(|n| n as usize));
        }
        check(classic >= -1, "a negative length")?;
        Ok(usize::try_from(classic).ok())
    }

    pub fn nbytes(&mut self) -> Result<Option<&'a [u8]>> {
        let classic = if self.flex { 0 } else { self.i32()? };
        match self.len(classic)? {
            None => Ok(None),
            Some(n) => Ok(Some(self.take(n)?)),
        }
    }

    pub fn bytes(&mut self) -> Result<&'a [u8]> {
        match self.nbytes()? {
            Some(b) => Ok(b),
            None => Err(Malformed("null bytes where bytes are required")),
        }
    }

    pub fn nstring(&mut self) -> Result<Option<String>> {
        let classic = if self.flex { 0 } else { self.i16()? as i32 };
        match self.len(classic)? {
            None => Ok(None),
            Some(n) => match std::str::from_utf8(self.take(n)?) {
                Ok(s) => Ok(Some(s.to_string())),
                Err(_) => Err(Malformed("a string that is not UTF-8")),
            },
        }
    }

    pub fn string(&mut self) -> Result<String> {
        match self.nstring()? {
            Some(s) => Ok(s),
            None => Err(Malformed("null string where a string is required")),
        }
    }

    /// An array's length (`None`: null), checked against the bytes left at `min` bytes an
    /// entry, so that a count never sizes an allocation the request does not carry.
    pub fn narray(&mut self, min: usize) -> Result<Option<usize>> {
        let classic = if self.flex { 0 } else { self.i32()? };
        let n = self.len(classic)?;
        let carried = n.is_none_or(|n| n.saturating_mul(min.max(1)) <= self.buf.len());
        check(carried, "an array of more entries than its bytes carry")?;
        Ok(n)
    }

    pub fn array(&mut self, min: usize) -> Result<usize> {
        match self.narray(min)? {
            Some(n) => Ok(n),
            None => Err(Malformed("null array where an array is required")),
        }
    }

    /// Skips a structure's tagged fields (flexible versions only): this listener reads none.
    pub fn tags(&mut self) -> Result<()> {
        if !self.flex {
            return Ok(());
        }
        let n = self.uvarint()? as usize;
        // (a field takes 2 bytes at least, its tag and its size: a count is checked as an
        // array's is)
        check(
            n <= self.buf.len() / 2,
            "more tagged fields than their bytes carry",
        )?;
        for _ in 0..n {
            let _tag = self.uvarint()?;
            let size = self.uvarint()? as usize;
            self.take(size)?;
        }
        Ok(())
    }
}

/// A response's body, written in its version's encoding, with the error codes it carries
/// (`errs`), which the listener counts (`leader0_kafka_errors_total`).
pub struct Wr {
    pub b: BytesMut,
    pub flex: bool,
    pub errs: Vec<i16>,
}

impl Wr {
    pub fn new(flex: bool) -> Self {
        Wr {
            b: BytesMut::new(),
            flex,
            errs: vec![],
        }
    }
    pub fn bool(&mut self, v: bool) {
        self.b.put_u8(v as u8);
    }
    pub fn i16(&mut self, v: i16) {
        self.b.put_i16(v);
    }
    pub fn i32(&mut self, v: i32) {
        self.b.put_i32(v);
    }
    pub fn i64(&mut self, v: i64) {
        self.b.put_i64(v);
    }
    /// An error code, counted.
    pub fn err(&mut self, code: i16) {
        if code != 0 {
            self.errs.push(code);
        }
        self.b.put_i16(code);
    }
    pub fn uvarint(&mut self, mut v: u32) {
        while v >= 0x80 {
            self.b.put_u8((v as u8) | 0x80);
            v >>= 7;
        }
        self.b.put_u8(v as u8);
    }
    fn len(&mut self, n: Option<usize>, classic16: bool) {
        match (self.flex, n) {
            (true, n) => self.uvarint(n.map_or(0, |n| n as u32 + 1)),
            (false, None) if classic16 => self.b.put_i16(-1),
            (false, None) => self.b.put_i32(-1),
            (false, Some(n)) if classic16 => self.b.put_i16(n as i16),
            (false, Some(n)) => self.b.put_i32(n as i32),
        }
    }
    pub fn nstring(&mut self, s: Option<&str>) {
        self.len(s.map(str::len), true);
        if let Some(s) = s {
            self.b.put_slice(s.as_bytes());
        }
    }
    pub fn string(&mut self, s: &str) {
        self.nstring(Some(s));
    }
    pub fn nbytes(&mut self, v: Option<&[u8]>) {
        self.len(v.map(<[u8]>::len), false);
        if let Some(v) = v {
            self.b.put_slice(v);
        }
    }
    pub fn array(&mut self, n: usize) {
        self.len(Some(n), false);
    }
    pub fn narray(&mut self, n: Option<usize>) {
        self.len(n, false);
    }
    /// No tagged fields (flexible versions only).
    pub fn tags(&mut self) {
        if self.flex {
            self.b.put_u8(0);
        }
    }
}

// Kafka API keys this listener knows.
pub const PRODUCE: i16 = 0;
pub const FETCH: i16 = 1;
pub const LIST_OFFSETS: i16 = 2;
pub const METADATA: i16 = 3;
pub const OFFSET_COMMIT: i16 = 8;
pub const OFFSET_FETCH: i16 = 9;
pub const FIND_COORDINATOR: i16 = 10;
pub const JOIN_GROUP: i16 = 11;
pub const HEARTBEAT: i16 = 12;
pub const LEAVE_GROUP: i16 = 13;
pub const SYNC_GROUP: i16 = 14;
pub const SASL_HANDSHAKE: i16 = 17;
pub const API_VERSIONS: i16 = 18;
pub const CREATE_TOPICS: i16 = 19;
pub const DELETE_TOPICS: i16 = 20;
pub const INIT_PRODUCER_ID: i16 = 22;
pub const SASL_AUTHENTICATE: i16 = 36;

/// What the listener serves: `(api key, min version, max version, first flexible version)`, the
/// versions librdkafka 2.x, the Java client 3.x/4.x and franz-go pick from (each takes the
/// highest both sides know). Not here, and so refused (`docs/KAFKA-COMPATIBILITY.md`): every
/// transaction API, and every admin API beyond creating and deleting topics.
pub const APIS: &[(i16, i16, i16, i16)] = &[
    (PRODUCE, 3, 9, 9),
    (INIT_PRODUCER_ID, 0, 2, 2),
    (FETCH, 4, 12, 12),
    (LIST_OFFSETS, 1, 6, 6),
    (METADATA, 0, 12, 9),
    (OFFSET_COMMIT, 2, 7, 8),
    (OFFSET_FETCH, 1, 5, 6),
    (FIND_COORDINATOR, 0, 2, 3),
    (JOIN_GROUP, 0, 3, i16::MAX),
    (HEARTBEAT, 0, 2, i16::MAX),
    (LEAVE_GROUP, 0, 2, i16::MAX),
    (SYNC_GROUP, 0, 2, i16::MAX),
    (SASL_HANDSHAKE, 1, 1, i16::MAX),
    (API_VERSIONS, 0, 3, 3),
    (CREATE_TOPICS, 0, 6, 5),
    (DELETE_TOPICS, 0, 5, 4),
    (SASL_AUTHENTICATE, 0, 2, 2),
];

/// The first flexible version of `INIT_PRODUCER_ID`.
pub const INIT_PRODUCER_ID_FLEX: i16 = 2;

/// Whether `(key, version)` is served, and if so whether it is flexible.
pub fn served(key: i16, version: i16) -> Option<bool> {
    APIS.iter()
        .find(|a| a.0 == key && (a.1..=a.2).contains(&version))
        .map(|a| version >= a.3)
}

/// The lowercase name of an API, as `/metrics` labels it (`kind`).
pub fn api_name(key: i16) -> &'static str {
    match key {
        PRODUCE => "produce",
        FETCH => "fetch",
        LIST_OFFSETS => "list_offsets",
        METADATA => "metadata",
        OFFSET_COMMIT => "offset_commit",
        OFFSET_FETCH => "offset_fetch",
        FIND_COORDINATOR => "find_coordinator",
        JOIN_GROUP => "join_group",
        HEARTBEAT => "heartbeat",
        LEAVE_GROUP => "leave_group",
        SYNC_GROUP => "sync_group",
        SASL_HANDSHAKE => "sasl_handshake",
        API_VERSIONS => "api_versions",
        CREATE_TOPICS => "create_topics",
        DELETE_TOPICS => "delete_topics",
        INIT_PRODUCER_ID => "init_producer_id",
        SASL_AUTHENTICATE => "sasl_authenticate",
        _ => "other",
    }
}

// Kafka error codes the listener answers.
pub const UNKNOWN_SERVER_ERROR: i16 = -1;
pub const OFFSET_OUT_OF_RANGE: i16 = 1;
pub const CORRUPT_MESSAGE: i16 = 2;
pub const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
pub const REQUEST_TIMED_OUT: i16 = 7;
pub const MESSAGE_TOO_LARGE: i16 = 10;
pub const INVALID_TOPIC_EXCEPTION: i16 = 17;
pub const INVALID_REQUIRED_ACKS: i16 = 21;
pub const ILLEGAL_GENERATION: i16 = 22;
pub const UNKNOWN_MEMBER_ID: i16 = 25;
pub const TOPIC_AUTHORIZATION_FAILED: i16 = 29;
pub const GROUP_AUTHORIZATION_FAILED: i16 = 30;
pub const UNSUPPORTED_SASL_MECHANISM: i16 = 33;
pub const ILLEGAL_SASL_STATE: i16 = 34;
pub const UNSUPPORTED_VERSION: i16 = 35;
pub const TOPIC_ALREADY_EXISTS: i16 = 36;
pub const INVALID_PARTITIONS: i16 = 37;
pub const INVALID_REPLICATION_FACTOR: i16 = 38;
pub const INVALID_REPLICA_ASSIGNMENT: i16 = 39;
pub const OUT_OF_ORDER_SEQUENCE_NUMBER: i16 = 45;
pub const INVALID_PRODUCER_EPOCH: i16 = 47;
pub const UNKNOWN_PRODUCER_ID: i16 = 59;
pub const INCONSISTENT_GROUP_PROTOCOL: i16 = 23;
pub const INVALID_SESSION_TIMEOUT: i16 = 26;
pub const REBALANCE_IN_PROGRESS: i16 = 27;
pub const INVALID_REQUEST: i16 = 42;
pub const INVALID_CONFIG: i16 = 40;
pub const TOPIC_DELETION_DISABLED: i16 = 73;
pub const POLICY_VIOLATION: i16 = 44;
pub const KAFKA_STORAGE_ERROR: i16 = 56;
pub const SASL_AUTHENTICATION_FAILED: i16 = 58;
pub const UNSUPPORTED_COMPRESSION_TYPE: i16 = 76;
pub const UNKNOWN_TOPIC_ID: i16 = 100;

/// The lowercase name of an error code, as `/metrics` labels it (`outcome`).
pub fn error_name(code: i16) -> &'static str {
    match code {
        UNKNOWN_SERVER_ERROR => "unknown_server_error",
        OFFSET_OUT_OF_RANGE => "offset_out_of_range",
        CORRUPT_MESSAGE => "corrupt_message",
        UNKNOWN_TOPIC_OR_PARTITION => "unknown_topic_or_partition",
        REQUEST_TIMED_OUT => "request_timed_out",
        MESSAGE_TOO_LARGE => "message_too_large",
        INVALID_TOPIC_EXCEPTION => "invalid_topic_exception",
        INVALID_REQUIRED_ACKS => "invalid_required_acks",
        ILLEGAL_GENERATION => "illegal_generation",
        UNKNOWN_MEMBER_ID => "unknown_member_id",
        TOPIC_AUTHORIZATION_FAILED => "topic_authorization_failed",
        GROUP_AUTHORIZATION_FAILED => "group_authorization_failed",
        UNSUPPORTED_SASL_MECHANISM => "unsupported_sasl_mechanism",
        ILLEGAL_SASL_STATE => "illegal_sasl_state",
        UNSUPPORTED_VERSION => "unsupported_version",
        TOPIC_ALREADY_EXISTS => "topic_already_exists",
        INVALID_PARTITIONS => "invalid_partitions",
        INVALID_REPLICATION_FACTOR => "invalid_replication_factor",
        INVALID_REPLICA_ASSIGNMENT => "invalid_replica_assignment",
        OUT_OF_ORDER_SEQUENCE_NUMBER => "out_of_order_sequence_number",
        INVALID_PRODUCER_EPOCH => "invalid_producer_epoch",
        UNKNOWN_PRODUCER_ID => "unknown_producer_id",
        INCONSISTENT_GROUP_PROTOCOL => "inconsistent_group_protocol",
        INVALID_SESSION_TIMEOUT => "invalid_session_timeout",
        REBALANCE_IN_PROGRESS => "rebalance_in_progress",
        INVALID_REQUEST => "invalid_request",
        INVALID_CONFIG => "invalid_config",
        TOPIC_DELETION_DISABLED => "topic_deletion_disabled",
        POLICY_VIOLATION => "policy_violation",
        KAFKA_STORAGE_ERROR => "kafka_storage_error",
        SASL_AUTHENTICATION_FAILED => "sasl_authentication_failed",
        UNSUPPORTED_COMPRESSION_TYPE => "unsupported_compression_type",
        UNKNOWN_TOPIC_ID => "unknown_topic_id",
        _ => "other",
    }
}

/// A request's header: v1 (classic) or, for a flexible version, v2 (tagged fields after the
/// client id, which stays a classic nullable string in both).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestHeader {
    pub api_key: i16,
    pub api_version: i16,
    pub correlation_id: i32,
    pub client_id: Option<String>,
}

/// Reads a request's header and leaves `cur` at its body. Its tagged fields are read only
/// for a version this listener serves as flexible: of any other only the key, version and
/// correlation id matter (the answer to it is an error or a closed connection).
pub fn parse_request_header(cur: &mut &[u8]) -> Result<RequestHeader> {
    let mut r = Rd::new(cur, false);
    let api_key = r.i16()?;
    let api_version = r.i16()?;
    let correlation_id = r.i32()?;
    let client_id = r.nstring()?;
    let flex = served(api_key, api_version).unwrap_or(false)
        || (api_key == INIT_PRODUCER_ID && api_version >= INIT_PRODUCER_ID_FLEX);
    r.flex = flex;
    r.tags()?;
    *cur = r.buf;
    Ok(RequestHeader {
        api_key,
        api_version,
        correlation_id,
        client_id,
    })
}

/// Whether the answer to `(key, version)` has a flexible (v1) response header. ApiVersions'
/// answer keeps the v0 header at every version (KIP-511), so a client that does not yet know
/// what the listener speaks can read it.
pub fn flexible_response_header(key: i16, flex: bool) -> bool {
    flex && key != API_VERSIONS
}

/// Parses RFC 4616 SASL/PLAIN bytes (`[authzid] NUL authcid NUL passwd`) into `(username,
/// password)`: the password is the listener's token (`admit::Admission::sign_in`). An empty
/// password is no password.
pub fn parse_sasl_plain(auth: &[u8]) -> Option<(&str, &str)> {
    let mut parts = auth.split(|&b| b == 0);
    let _authzid = parts.next()?;
    let user = std::str::from_utf8(parts.next()?).ok()?;
    let pass = std::str::from_utf8(parts.next()?).ok()?;
    if parts.next().is_some() || pass.is_empty() {
        return None;
    }
    Some((user, pass))
}

/// The partitions a topic may have.
pub const MAX_PARTITIONS: i32 = 1024;

/// Whether `topic` is a name a tenant may give a topic: Kafka's characters, not a name the listener
/// keeps for itself, and short enough that `{prefix}kafka/{topic}/{MAX_PARTITIONS - 1}` fits a
/// stream name (`leader0_wire::proto::MAX_NAME`).
pub fn valid_topic_name(prefix: &str, topic: &str) -> bool {
    !topic.is_empty()
        && topic != "."
        && topic != ".."
        && !topic.starts_with("__")
        && topic
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        && prefix.len() + "kafka/".len() + topic.len() + "/1023".len()
            <= leader0_wire::proto::MAX_NAME
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// A varint of at most 5 bytes is read, never a panic: Ok only when a byte below 0x80 ends
    /// it within the bytes given, and then it took those bytes and no more.
    #[kani::proof]
    #[kani::unwind(10)]
    fn uvarint_never_panics_and_takes_only_its_bytes() {
        let buf: [u8; 6] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= buf.len());
        let mut r = Rd::new(&buf[..len], true);
        if r.uvarint().is_ok() {
            let used = len - r.buf.len();
            assert!((1..=5).contains(&used));
            assert!(buf[used - 1] < 0x80);
            assert!(buf[..used - 1].iter().all(|b| *b >= 0x80));
        }
    }

    /// UTF-8 validation (the library's, a word at a time): valid or not, either.
    fn utf8_any(_b: &[u8]) -> std::result::Result<&str, std::str::Utf8Error> {
        match kani::any() {
            true => Ok(""),
            false => std::str::from_utf8(&[0xff]),
        }
    }

    /// A request's header never panics, and is accepted only with its fixed fields whole: the
    /// key, version and correlation id it returns are its first 8 bytes. (A null client id:
    /// a string's reads are `compact_string_and_tags_never_panic`'s.)
    #[kani::proof]
    #[kani::unwind(19)]
    #[kani::stub(core::str::from_utf8, utf8_any)]
    fn request_header_never_panics_and_reads_its_fields() {
        let buf: [u8; 13] = kani::any();
        kani::assume(buf[8] == 0xff && buf[9] == 0xff);
        let mut slice = &buf[..];
        if let Ok(h) = parse_request_header(&mut slice) {
            assert!(slice.len() <= 3 && h.client_id.is_none());
            assert_eq!(h.api_key, i16::from_be_bytes([buf[0], buf[1]]));
            assert_eq!(h.api_version, i16::from_be_bytes([buf[2], buf[3]]));
            assert_eq!(
                h.correlation_id,
                i32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]])
            );
        }
    }

    /// A compact string and the tagged fields after it never panic, and a string read is
    /// within the bytes given.
    #[kani::proof]
    #[kani::unwind(8)]
    fn compact_string_and_tags_never_panic() {
        let buf: [u8; 6] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= buf.len());
        let mut r = Rd::new(&buf[..len], true);
        if let Ok(s) = r.nstring() {
            assert!(s.map_or(0, |s| s.len()) < len);
            let _ = r.tags();
        }
    }

    /// An array's count is accepted only when the bytes left carry that many entries of the
    /// least size given: a count never sizes an allocation the request does not carry.
    #[kani::proof]
    #[kani::unwind(8)]
    fn array_counts_fit_the_bytes_left() {
        let buf: [u8; 6] = kani::any();
        let len: usize = kani::any();
        let flex: bool = kani::any();
        let min: usize = kani::any();
        kani::assume(len <= buf.len() && min <= 16);
        let mut r = Rd::new(&buf[..len], flex);
        if let Ok(Some(n)) = r.narray(min) {
            assert!(n * min.max(1) <= r.buf.len());
        }
    }

    /// SASL/PLAIN bytes never panic, and a password taken is never empty.
    #[kani::proof]
    #[kani::unwind(9)]
    fn sasl_plain_never_panics() {
        let buf: [u8; 7] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= buf.len());
        if let Some((_, pass)) = parse_sasl_plain(&buf[..len]) {
            assert!(!pass.is_empty() && pass.len() < len);
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Every primitive reads back what was written, in both encodings, and the reader ends
        /// exactly where the writer did.
        #[test]
        fn primitives_round_trip(
            flex in any::<bool>(),
            a in any::<i8>(), b in any::<i16>(), c in any::<i32>(), d in any::<i64>(),
            u in any::<u32>(), t in any::<bool>(),
            s in proptest::option::of("[ -~]{0,40}"),
            bs in proptest::option::of(proptest::collection::vec(any::<u8>(), 0..300)),
            n in proptest::option::of(0usize..50),
        ) {
            let mut w = Wr::new(flex);
            w.b.put_i8(a); w.i16(b); w.i32(c); w.i64(d); w.uvarint(u); w.bool(t);
            w.nstring(s.as_deref()); w.nbytes(bs.as_deref()); w.narray(n); w.tags();
            for _ in 0..n.unwrap_or(0) { w.b.put_i8(0) }
            let mut r = Rd::new(&w.b, flex);
            prop_assert_eq!(r.i8().unwrap(), a);
            prop_assert_eq!(r.i16().unwrap(), b);
            prop_assert_eq!(r.i32().unwrap(), c);
            prop_assert_eq!(r.i64().unwrap(), d);
            prop_assert_eq!(r.uvarint().unwrap(), u);
            prop_assert_eq!(r.bool().unwrap(), t);
            prop_assert_eq!(r.nstring().unwrap(), s);
            prop_assert_eq!(r.nbytes().unwrap().map(<[u8]>::to_vec), bs);
            prop_assert_eq!(r.narray(1).unwrap(), n);
            r.tags().unwrap();
            r.take(n.unwrap_or(0)).unwrap();
            prop_assert!(r.buf.is_empty());
        }

        /// A tagged field the listener does not know is skipped whole, whatever it holds.
        #[test]
        fn unknown_tagged_fields_are_skipped(
            fields in proptest::collection::vec((any::<u32>(), proptest::collection::vec(any::<u8>(), 0..40)), 0..5),
            after in any::<i32>(),
        ) {
            let mut w = Wr::new(true);
            w.uvarint(fields.len() as u32);
            for (tag, data) in &fields {
                w.uvarint(*tag);
                w.uvarint(data.len() as u32);
                w.b.put_slice(data);
            }
            w.i32(after);
            let mut r = Rd::new(&w.b, true);
            r.tags().unwrap();
            prop_assert_eq!(r.i32().unwrap(), after);
        }

        /// A header of either version reads back, and leaves the body where it starts.
        #[test]
        fn request_headers_round_trip(
            key in prop_oneof![Just(PRODUCE), Just(FETCH), Just(METADATA), Just(API_VERSIONS), Just(99i16)],
            version in 0i16..14,
            corr in any::<i32>(),
            client in proptest::option::of("[a-z0-9-]{0,20}"),
            body in proptest::collection::vec(any::<u8>(), 0..16),
        ) {
            let flex = served(key, version).unwrap_or(false);
            let mut w = Wr::new(false);
            w.i16(key); w.i16(version); w.i32(corr); w.nstring(client.as_deref());
            if flex { w.b.put_u8(0) }
            w.b.put_slice(&body);
            let mut cur = &w.b[..];
            let h = parse_request_header(&mut cur).unwrap();
            prop_assert_eq!(h, RequestHeader { api_key: key, api_version: version, correlation_id: corr, client_id: client });
            prop_assert_eq!(cur, &body[..]);
        }

        /// Arbitrary bytes are refused or read, never a panic, and never an allocation by a
        /// count the bytes do not carry.
        #[test]
        fn arbitrary_bytes_never_panic(raw in proptest::collection::vec(any::<u8>(), 0..64), flex in any::<bool>()) {
            let mut cur = &raw[..];
            let _ = parse_request_header(&mut cur);
            let _ = parse_sasl_plain(&raw);
            let mut r = Rd::new(&raw, flex);
            let _ = (r.nstring(), r.nbytes(), r.narray(8), r.tags(), r.uvarint());
        }

        #[test]
        fn sasl_plain_round_trip(user in "[a-zA-Z0-9_-]{0,20}", token in "[a-zA-Z0-9_-]{1,32}") {
            let raw = [&b"\0"[..], user.as_bytes(), b"\0", token.as_bytes()].concat();
            prop_assert_eq!(parse_sasl_plain(&raw), Some((user.as_str(), token.as_str())));
        }
    }

    #[test]
    fn damaged_primitives_are_refused() {
        // a varint past 32 bits, and one longer than 5 bytes
        assert!(
            Rd::new(&[0xff, 0xff, 0xff, 0xff, 0x1f], true)
                .uvarint()
                .is_err()
        );
        assert!(Rd::new(&[0x80; 6], true).uvarint().is_err());
        assert_eq!(
            Rd::new(&[0xff, 0xff, 0xff, 0xff, 0x0f], true)
                .uvarint()
                .unwrap(),
            u32::MAX
        );
        // a classic length below -1, and a count more than the bytes carry
        assert!(Rd::new(&(-2i16).to_be_bytes(), false).nstring().is_err());
        assert!(Rd::new(&i32::MAX.to_be_bytes(), false).narray(1).is_err());
        assert!(
            Rd::new(&[0xff, 0xff, 0xff, 0xff, 0x07], true)
                .narray(1)
                .is_err()
        );
        // a null where a value is required
        assert!(Rd::new(&[0], true).string().is_err());
        assert!(Rd::new(&[0], true).bytes().is_err());
        assert!(Rd::new(&(-1i32).to_be_bytes(), false).array(1).is_err());
        // a string that is not UTF-8, and a tagged field longer than what is left
        assert!(Rd::new(&[2, 0xff], true).string().is_err());
        assert!(Rd::new(&[1, 0, 5, 1], true).tags().is_err());
        let e = Rd::new(&[3, 0, 0, 0, 0], true).tags().unwrap_err();
        assert_eq!(e, Malformed("more tagged fields than their bytes carry"));
        assert_eq!(e.to_string(), "more tagged fields than their bytes carry");
        assert!(Rd::new(&[2, 0, 0, 0, 0], true).tags().is_ok());
        // classic: no tagged fields at all
        let mut r = Rd::new(&[7], false);
        r.tags().unwrap();
        assert_eq!(r.buf, &[7]);
        // an empty password, a fourth field
        assert_eq!(parse_sasl_plain(b"\0user\0"), None);
        assert_eq!(parse_sasl_plain(b"\0user\0tok\0x"), None);
        assert_eq!(parse_sasl_plain(b"user"), None);
    }

    #[test]
    fn served_versions_and_their_encoding() {
        for key in [11, 12, 13, 14] {
            assert_eq!(served(key, 0), Some(false));
        }
        assert_eq!(served(PRODUCE, 2), None);
        assert_eq!(served(PRODUCE, 3), Some(false));
        assert_eq!(served(PRODUCE, 9), Some(true));
        assert_eq!(served(PRODUCE, 10), None);
        assert_eq!(
            served(SASL_HANDSHAKE, 0),
            None,
            "v0 sends SASL bytes unframed"
        );
        assert_eq!(served(SASL_HANDSHAKE, 1), Some(false));
        assert_eq!(served(INIT_PRODUCER_ID, 1), Some(false));
        assert_eq!(served(INIT_PRODUCER_ID, 2), Some(true));
        assert!(!flexible_response_header(API_VERSIONS, true));
        assert!(flexible_response_header(METADATA, true));
        assert!(!flexible_response_header(METADATA, false));
        // a flexible InitProducerId's header tags are read
        let mut w = Wr::new(false);
        w.i16(INIT_PRODUCER_ID);
        w.i16(2);
        w.i32(9);
        w.nstring(None);
        w.b.put_u8(0);
        w.b.put_i8(5);
        let mut cur = &w.b[..];
        parse_request_header(&mut cur).unwrap();
        assert_eq!(cur, &[5]);
        for &(k, ..) in APIS {
            assert_ne!(api_name(k), "other");
        }
        assert_eq!(api_name(INIT_PRODUCER_ID), "init_producer_id");
        assert_eq!(api_name(68), "other");
        for c in [
            -1, 1, 2, 3, 7, 10, 17, 21, 22, 23, 25, 26, 27, 29, 30, 33, 34, 35, 36, 37, 38, 39, 40,
            42, 44, 45, 47, 56, 58, 59, 73, 76, 100,
        ] {
            assert_ne!(error_name(c), "other", "{c}");
        }
        assert_eq!(error_name(9999), "other");
    }

    #[test]
    fn topic_names() {
        assert!(valid_topic_name("acme/", "orders.v1-east_0"));
        for bad in [
            "",
            ".",
            "..",
            "__consumer_offsets",
            "__metadata",
            "a/b",
            "ü",
        ] {
            assert!(!valid_topic_name("acme/", bad), "{bad}");
        }
        let fits = leader0_wire::proto::MAX_NAME - "acme/kafka//1023".len();
        assert!(valid_topic_name("acme/", &"a".repeat(fits)));
        assert!(!valid_topic_name("acme/", &"a".repeat(fits + 1)));
    }
}
