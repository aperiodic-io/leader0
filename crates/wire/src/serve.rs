//! What any server of the protocol checks, whichever stands at the connection (a node, or a door
//! in front of the nodes): what a request needs of its token and what a token may do, a
//! connection's bounds, a token's rate, and the files that hold a token.
//!
//! Behind the feature `serve`: the servers' half, not part of the API a client may build on. It may
//! change in any minor version.
use crate::control::Scope;
use crate::keys::LEDGER;
use crate::proto::*;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

mod feeds;
pub use feeds::Feeds;
mod stalled;
pub use stalled::Stalled;

#[cfg(test)]
mod model_limiter;
#[cfg(all(test, unix))]
mod props_private;
#[cfg(test)]
mod props_serve;

/// What a request needs of its connection's token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Need<'a> {
    Read(&'a str),
    Write(&'a str),
    /// To read the stream or to write to it: where the stream is (`Control::Nodes`).
    Reach(&'a str),
    /// To read every stream whose name starts with this: a list of them (`Control::Streams`,
    /// `Control::Stored`).
    List(&'a str),
    /// Not about one stream: no scoped token has it.
    All,
}

/// What a control request needs: its stream to read (a commit moves a reader's position, which
/// is its to read), or everything.
pub fn need(c: &Control) -> Need<'_> {
    match c {
        Control::Read { stream, .. }
        | Control::ReadCursor { stream, .. }
        | Control::CursorAt { stream, .. }
        | Control::Ends { stream }
        | Control::Commit { stream, .. }
        | Control::Position { stream, .. }
        | Control::Floor { stream }
        | Control::Latest { stream } => Need::Read(stream),
        // (an owner log by its sequence is an owner's read, and a peer's: past what readers read)
        Control::FetchLog { log, .. } if log.writer == OWNER => Need::Write(&log.stream),
        Control::FetchLog { log, .. } => Need::Read(&log.stream),
        Control::ReadEvent { log, .. } => Need::Read(&log.stream),
        Control::Delete { stream }
        | Control::DeleteOwned { stream, .. }
        | Control::Promise { stream, .. }
        | Control::Own { stream, .. } => Need::Write(stream),
        Control::Owned { stream } => Need::Read(stream),
        Control::Nodes { stream } => Need::Reach(stream),
        // a token that reads every stream the prefix can name reads the list
        Control::Streams { prefix, .. } | Control::Stored { prefix } => Need::List(prefix),
        Control::Status
        | Control::Repair
        | Control::Scrub
        | Control::Fetch { .. }
        | Control::Inventory { .. }
        | Control::Placement { .. }
        | Control::Place { .. }
        | Control::Voters { .. }
        | Control::Suspend { .. }
        | Control::Suspension { .. }
        | Control::Tenant { .. }
        | Control::Tenants
        | Control::Scope { .. }
        | Control::ScopeOf { .. }
        | Control::Admit { .. }
        | Control::Fences { .. }
        | Control::Lacks { .. } => Need::All,
    }
}

/// Whether a key of this scope may do what the request needs: as a token of its prefix may.
pub fn key_allows(s: &Scope, need: Need<'_>) -> bool {
    allows_need(s.read, s.write, need, std::iter::once(s.prefix.as_str()))
}

/// A client token that reaches only the streams whose name starts with one of `prefixes`, to
/// read them, write them or both. It never reaches the node's own `__` streams, a request that
/// is not about one stream (status, repair, a feed of every stream), or replication.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenConfig {
    pub token: String,
    pub prefixes: Vec<String>,
    #[serde(default = "yes")]
    pub read: bool,
    #[serde(default = "yes")]
    pub write: bool,
    /// At most this many bytes of appends a second through this node, after a burst of one
    /// second's worth: an append over it waits, and is refused past `LIMIT_MAX_WAIT_NS`
    /// (`Limiter`). None: no limit. Each node counts on its own: a client that appends
    /// through all three gets three times this.
    #[serde(default)]
    pub append_bytes_per_s: Option<u64>,
}

/// Whether a token's `prefix` reaches past its own name: it ends in neither `/` nor `.` (and
/// is not empty, which reaches every stream), so `acme` reaches `acme-corp/...` as well
/// (`TokenConfig::allows` matches by `starts_with`).
pub fn open_prefix(prefix: &str) -> bool {
    !prefix.is_empty() && !prefix.ends_with(['/', '.'])
}

/// Warns, at the start, of each of `tokens`' prefixes that is `open_prefix`.
pub fn warn_unbounded(tokens: &[TokenConfig]) {
    for p in tokens
        .iter()
        .flat_map(|t| &t.prefixes)
        .filter(|p| open_prefix(p))
    {
        tracing::warn!(
            "token prefix {p:?} ends in neither '/' nor '.': it reaches {p:?} and the streams \
             under {p}/ and {p}. alone, no longer {p}-other/... (it did before this release); \
             end it with '/'"
        );
    }
}

impl TokenConfig {
    /// Whether the token reads `stream` (a list: `allows(Need::List(prefix))`).
    pub fn reads(&self, stream: &str) -> bool {
        self.allows(Need::Read(stream))
    }

    /// Whether the token writes `stream`.
    pub fn writes(&self, stream: &str) -> bool {
        self.allows(Need::Write(stream))
    }

    pub fn allows(&self, need: Need<'_>) -> bool {
        allows_need(
            self.read,
            self.write,
            need,
            self.prefixes.iter().map(String::as_str),
        )
    }
}

fn allows_need<'p>(
    read: bool,
    write: bool,
    need: Need<'_>,
    mut prefixes: impl Iterator<Item = &'p str>,
) -> bool {
    let (stream, may, list) = match need {
        Need::Read(s) => (s, read, false),
        Need::Write(s) => (s, write, false),
        Need::Reach(s) => (s, read || write, false),
        Need::List(s) => (s, read, true),
        Need::All => return false,
    };
    may && prefixes.any(|p| reaches(p, stream, list))
        && !stream.starts_with("__")
        && !stream.starts_with(LEDGER)
}

/// Whether a token's or a key's `prefix` reaches `stream` (`list`: every stream whose name
/// starts with `stream`), at a boundary: a prefix that ends in `/` or `.` (or is empty)
/// reaches every name that starts with it; any other, `p`, reaches `p` and the names that go
/// on from it with `/` or `.`, never `p-corp/...` (P1). A list of `p` itself would name
/// `p-corp`: only a prefix at a boundary reaches it.
pub fn reaches(prefix: &str, stream: &str, list: bool) -> bool {
    let Some(rest) = stream.strip_prefix(prefix) else {
        return false;
    };
    !open_prefix(prefix) || rest.starts_with(['/', '.']) || (rest.is_empty() && !list)
}

fn yes() -> bool {
    true
}

/// A node's TLS: its certificate chain and key (PEM files, read again when they change:
/// `transport::acceptor`), and the CAs its peers' certificates are checked against.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    pub cert: PathBuf,
    pub key: PathBuf,
    /// CA certificates (PEM) for dialing peers. A node with peers needs it.
    #[serde(default)]
    pub ca: Option<PathBuf>,
}

/// Whether a reader's position names only writer logs `stream` has (`has`: the writer logs
/// its nodes hold): a commit is durable, replicated and kept in RAM on every node, and one a
/// token that may only read makes holds no more than the stream's writers put there. A node
/// checks a scoped token's and a key's commits by it, and the frames gateway its tenants'
/// (the gateway sends them under the nodes' own token).
pub fn names_its_writers(
    stream: &str,
    cursor: &[(String, u64, u64)],
    has: &HashSet<(String, u64)>,
) -> Result<()> {
    let known = (cursor.iter()).all(|(w, e, _)| has.contains(&(w.clone(), *e)));
    anyhow::ensure!(
        known && !has.is_empty(),
        "a position names only writer logs stream {stream:?} has on its nodes"
    );
    Ok(())
}

/// An idle token saves up this much of its rate, and an append waits at most this long for
/// its turn: under a client's RPC timeout, so a waiting append is not also retried elsewhere.
const LIMIT_BURST_NS: u64 = 1_000_000_000;

const LIMIT_MAX_WAIT_NS: u64 = 500_000_000;

/// A byte rate limit (the generic cell rate algorithm): one time, when the bytes admitted so
/// far are paid for at the rate. An append goes ahead then, and adds its own bytes' time.
pub struct Limiter {
    /// The rate, and the time the bytes admitted so far are paid for at it.
    paid: parking_lot::Mutex<(u64, u64)>,
    /// What an idle limit saves up, and the longest a request waits (past it, refused).
    burst_ns: u64,
    max_wait_ns: u64,
}

impl Limiter {
    /// A tenant's: a second's burst, half a second's wait at most.
    pub fn new(bytes_per_s: u64) -> Limiter {
        Limiter {
            paid: parking_lot::Mutex::new((bytes_per_s, 0)),
            burst_ns: LIMIT_BURST_NS,
            max_wait_ns: LIMIT_MAX_WAIT_NS,
        }
    }

    /// The uploads' (`ObjectStoreConfig::upload_bytes_per_sec`): `burst` bytes saved up while
    /// idle, and no request refused, however long it waits.
    pub fn with(bytes_per_s: u64, burst: u64) -> Limiter {
        let rate = bytes_per_s.max(1) as u128;
        Limiter {
            paid: parking_lot::Mutex::new((bytes_per_s, 0)),
            burst_ns: (burst as u128 * 1_000_000_000 / rate).min(u64::MAX as u128) as u64,
            max_wait_ns: u64::MAX,
        }
    }

    /// Admits an append of `bytes` at `now_ns`: how long it waits before it goes ahead. None:
    /// longer than an append may wait, and nothing is charged.
    pub fn admit(&self, bytes: u64, now_ns: u64) -> Option<u64> {
        let rate = self.paid.lock().0;
        self.admit_at(bytes, now_ns, rate)
    }

    /// `admit` at `rate` from now on: what was counted stays counted, so a rate that changes
    /// (a class changed, two gateways' configs that differ) grants no fresh burst
    /// (crates/models-private/src/rate.rs, `keep_on_rate`). What is owed, or saved up, is bytes: at
    /// another rate it is owed for as long as those bytes take at it, so a rate raised is
    /// not held back by a debt run up at the old one.
    pub fn admit_at(&self, bytes: u64, now_ns: u64, rate: u64) -> Option<u64> {
        let mut paid = self.paid.lock();
        let rate = rate.max(1);
        if paid.0 != rate {
            let off = paid.1 as i128 - now_ns as i128;
            let at = now_ns as i128 + off * paid.0 as i128 / rate as i128;
            (paid.0, paid.1) = (rate, at.clamp(0, u64::MAX as i128) as u64);
        }
        let cost = bytes as u128 * 1_000_000_000 / paid.0 as u128;
        // (time unused is credit, up to the burst)
        let start = paid.1.max(now_ns.saturating_sub(self.burst_ns));
        let wait = start.saturating_sub(now_ns);
        if wait > self.max_wait_ns {
            return None;
        }
        paid.1 = start.saturating_add(cost.min(u64::MAX as u128) as u64);
        Some(wait)
    }
}

/// The name a token's rate is counted under across the cluster (`Control::Admit`): its
/// digest, so the token is not sent about. The nodes and the gateways that hold one token
/// count it once.
pub fn rate_key(token: &str) -> String {
    let d = crate::keys::digest(token.as_bytes());
    let hex: String = d[..16].iter().map(|b| format!("{b:02x}")).collect();
    format!("token/{hex}")
}

/// Live feeds one connection carries at a time.
pub const MAX_FEEDS_PER_CONN: usize = 1024;

/// Most bytes of a connection's first frame, its hello: until it is read nothing says who
/// sends it, so anyone could have the node hold a frame.
pub const MAX_HELLO_BYTES: usize = 64 << 10;

/// Most bytes of answers and pushes a connection has read, built or queued for its socket
/// (`Out`): a reader that stops reading costs this, not what it asked for.
pub const CONN_OUT_BYTES: usize = 4 * MAX_FRAME_BYTES;

/// The most bytes the answer to a control request takes of its connection's `CONN_OUT_BYTES`
/// before it is read or built.
pub fn answer_bound(c: &Control) -> usize {
    match c {
        Control::ReadCursor { max_bytes, .. } | Control::FetchLog { max_bytes, .. } => {
            (*max_bytes as usize).min(MAX_FRAME_BYTES / 2) + MAX_BATCH_BYTES
        }
        // a line each
        Control::Commit { .. }
        | Control::Delete { .. }
        | Control::DeleteOwned { .. }
        | Control::Floor { .. }
        | Control::Repair => 0,
        _ => MAX_FRAME_BYTES,
    }
}

/// How long a failed accept waits before the next.
pub const ACCEPT_PAUSE: Duration = Duration::from_millis(50);

/// What `accept` gives once it succeeds, with `ACCEPT_PAUSE` after each failure: out of
/// descriptors an accept fails at once each time, and a loop without a pause would take a
/// core while nothing can be accepted; a loop that ended at a failure listened no more
/// (the node's metrics port did).
pub async fn retried<T, F: std::future::Future<Output = std::io::Result<T>>>(
    mut accept: impl FnMut() -> F,
) -> T {
    loop {
        if let Ok(got) = accept().await {
            return got;
        }
        tokio::time::sleep(ACCEPT_PAUSE).await;
    }
}

/// `init`'s directory, owner-only (0700) whatever the umask, and made so again on a rerun:
/// the files in it hold the cluster's token.
#[cfg(unix)]
pub fn private_dir(dir: &std::path::Path) -> Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    Ok(())
}

/// A file that holds a token, owner-only (0600) from its creation, whatever the umask: written
/// beside its name and put in place, so a file or a link already there is replaced, never
/// written through or left with its own mode.
#[cfg(unix)]
pub fn private_file(path: &std::path::Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let tmp = path.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?;
    f.write_all(bytes)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}
