//! The HTTP/1.1 client the S3 store goes on: one endpoint, over TCP or rustls on ring, straight
//! or through the environment's proxy, with a few idle connections kept. A response is framed
//! by its length or its chunks, never by the close, and one that cannot be is refused: a body
//! cut short is never taken for the whole of one. It retries nothing: a failure says whether
//! anything was sent (`Fail`), and the caller knows whether a repeat is safe.

use bytes::{Bytes, BytesMut};
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls;

/// The most a response's head, a chunk's size line or a trailer takes.
const MAX_HEAD: usize = 64 * 1024;
const MAX_IDLE: usize = 16;
/// Under the 20 s after which S3 closes an idle connection.
const IDLE: Duration = Duration::from_secs(15);

#[derive(Debug, PartialEq, Eq)]
pub enum Fail {
    /// Nothing of the request was sent. `again`: another attempt may go better (a certificate
    /// that is refused will be refused again).
    Unsent { why: String, again: bool },
    /// The endpoint may have done what was asked.
    Unknown(String),
}

impl std::fmt::Display for Fail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Fail::Unsent { why, .. } => write!(f, "not sent: {why}"),
            Fail::Unknown(e) => write!(f, "no answer (the outcome is not known): {e}"),
        }
    }
}

/// How a response's body ends.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Framing {
    Length(u64),
    Chunked,
}

/// A response's status and headers (names in lower case).
#[derive(Debug, PartialEq, Eq)]
pub struct Head {
    pub status: u16,
    pub headers: Vec<(String, String)>,
}

impl Head {
    pub fn header(&self, name: &str) -> Option<&str> {
        (self.headers.iter())
            .find(|h| h.0 == name)
            .map(|h| h.1.as_str())
    }

    /// How the body ends; None: it cannot be told, or is told twice over.
    pub fn framing(&self, head_request: bool) -> Option<Framing> {
        if head_request || matches!(self.status, 100..=199 | 204 | 304) {
            return Some(Framing::Length(0));
        }
        let all = |n: &'static str| self.headers.iter().filter(move |h| h.0 == n);
        let lengths: Vec<&str> = all("content-length").map(|h| h.1.as_str()).collect();
        let coding: Vec<&str> = all("transfer-encoding").map(|h| h.1.as_str()).collect();
        match (lengths.as_slice(), coding.as_slice()) {
            ([l], []) => decimal(l.as_bytes()).map(Framing::Length),
            ([], [c]) if c.eq_ignore_ascii_case("chunked") => Some(Framing::Chunked),
            _ => None,
        }
    }

    /// Whether the connection it came on may serve another request.
    fn kept(&self) -> bool {
        !(self.headers.iter().filter(|h| h.0 == "connection"))
            .flat_map(|h| h.1.split(','))
            .any(|v| v.trim().eq_ignore_ascii_case("close"))
    }
}

fn decimal(digits: &[u8]) -> Option<u64> {
    if digits.is_empty() {
        return None;
    }
    digits.iter().try_fold(0u64, |n, &d| {
        let d = d.is_ascii_digit().then(|| u64::from(d - b'0'))?;
        n.checked_mul(10)?.checked_add(d)
    })
}

/// A status line's code (`HTTP/1.1 200 OK`), without its CRLF.
pub fn parse_status(line: &[u8]) -> Option<u16> {
    let rest = line.strip_prefix(b"HTTP/1.1 ")?;
    let code = rest.get(..3)?;
    let reason_ends_a_line = rest.iter().any(|&c| c != b'\t' && (c < b' ' || c == 0x7f));
    if reason_ends_a_line
        || !matches!(rest.get(3), None | Some(b' '))
        || !matches!(code[0], b'1'..=b'5')
    {
        return None;
    }
    decimal(code)?.try_into().ok()
}

/// A header line's name and value, without its CRLF. A folded line, a space before the colon
/// and a control character in the value are refused.
pub fn parse_header(line: &[u8]) -> Option<(&[u8], &[u8])> {
    let colon = line.iter().position(|&c| c == b':')?;
    let (name, mut value) = (&line[..colon], &line[colon + 1..]);
    let token = |c: &u8| c.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(c);
    if name.is_empty() || !name.iter().all(token) {
        return None;
    }
    if value.iter().any(|&c| c != b'\t' && (c < b' ' || c == 0x7f)) {
        return None;
    }
    while let [b' ' | b'\t', rest @ ..] = value {
        value = rest;
    }
    while let [rest @ .., b' ' | b'\t'] = value {
        value = rest;
    }
    Some((name, value))
}

/// The head at the start of `b`, which ends with its blank line.
pub fn parse_head(b: &[u8]) -> Option<Head> {
    let mut rest = b.strip_suffix(b"\r\n")?;
    let mut lines = std::iter::from_fn(|| {
        let end = rest.windows(2).position(|w| w == b"\r\n")?;
        let line = &rest[..end];
        rest = &rest[end + 2..];
        Some(line)
    });
    let status = parse_status(lines.next()?)?;
    let mut headers = vec![];
    for line in lines {
        let (name, value) = parse_header(line)?;
        // (a value may hold bytes that are no text: none of those we read does)
        let name = String::from_utf8_lossy(name).to_ascii_lowercase();
        headers.push((name, String::from_utf8_lossy(value).into_owned()));
    }
    (b.ends_with(b"\r\n\r\n")).then_some(Head { status, headers })
}

/// A chunk's size line, without its CRLF.
pub fn parse_chunk_size(line: &[u8]) -> Option<u64> {
    // (the extensions are not read, but a line break in one is not one to every reader)
    if line.iter().any(|&c| c != b'\t' && (c < b' ' || c == 0x7f)) {
        return None;
    }
    let mut digits = line.split(|&c| c == b';').next()?;
    while let [rest @ .., b' ' | b'\t'] = digits {
        digits = rest;
    }
    if digits.is_empty() || digits.len() > 16 {
        return None;
    }
    digits.iter().try_fold(0u64, |n, &d| {
        Some(n << 4 | u64::from(char::from(d).to_digit(16)?))
    })
}

/// A request's line and headers, through the blank line. None: a part of it could end a line
/// or the request (nothing a name or a key holds may add a header of its own).
pub fn encode_request(method: &str, target: &str, headers: &[(&str, &str)]) -> Option<Vec<u8>> {
    let visible = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_graphic());
    if !visible(method) || !visible(target) {
        return None;
    }
    let mut out = format!("{method} {target} HTTP/1.1\r\n").into_bytes();
    for (name, value) in headers {
        let line = format!("{name}: {value}");
        parse_header(line.as_bytes())?;
        if name.contains(':') {
            return None;
        }
        out.extend_from_slice(line.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(b"\r\n");
    Some(out)
}

/// The bytes of one connection, read as a response.
pub(crate) struct Reader<T> {
    io: T,
    buf: BytesMut,
}

impl<T: AsyncRead + Unpin> Reader<T> {
    pub(crate) fn new(io: T) -> Self {
        Reader {
            io,
            buf: BytesMut::new(),
        }
    }

    async fn fill(&mut self) -> Result<(), String> {
        self.buf.reserve(16 * 1024);
        match self.io.read_buf(&mut self.buf).await {
            Ok(0) => Err("the connection closed".into()),
            Ok(_) => Ok(()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Through the next `end`, which must come within `MAX_HEAD`.
    async fn until(&mut self, end: &[u8]) -> Result<BytesMut, String> {
        let mut from = 0;
        loop {
            let found = self.buf[from..].windows(end.len()).position(|w| w == end);
            let through = found.map(|i| from + i + end.len());
            if through.unwrap_or(self.buf.len()) > MAX_HEAD {
                return Err("a header too long".into());
            }
            if let Some(n) = through {
                return Ok(self.buf.split_to(n));
            }
            from = self.buf.len().saturating_sub(end.len() - 1);
            self.fill().await?;
        }
    }

    /// The next response's head, past any that only say to go on (1xx).
    pub(crate) async fn head(&mut self) -> Result<Head, String> {
        loop {
            let raw = self.until(b"\r\n\r\n").await?;
            let head = parse_head(&raw).ok_or("not an HTTP/1.1 response")?;
            if head.status >= 200 {
                return Ok(head);
            }
        }
    }

    /// Exactly `n` bytes onto `out`.
    async fn take(&mut self, mut n: u64, out: &mut BytesMut) -> Result<(), String> {
        out.reserve(n.min(8 << 20) as usize);
        while n > 0 {
            if self.buf.is_empty() {
                self.fill().await?;
            }
            let take = (self.buf.len() as u64).min(n) as usize;
            out.extend_from_slice(&self.buf.split_to(take));
            n -= take as u64;
        }
        Ok(())
    }

    /// The body, whole and no more than `max` bytes, or an error.
    #[cfg(any(test, feature = "fuzz"))]
    pub(crate) async fn body(&mut self, framing: Framing, max: u64) -> Result<Bytes, String> {
        let mut out = BytesMut::new();
        self.body_into(framing, max, &mut out).await?;
        Ok(out.freeze())
    }

    /// The body onto the empty `out`, which keeps what arrived of it if it is cut.
    async fn body_into(
        &mut self,
        framing: Framing,
        max: u64,
        out: &mut BytesMut,
    ) -> Result<(), String> {
        let over = || format!("a body over {max} bytes");
        match framing {
            Framing::Length(n) => {
                if n > max {
                    return Err(over());
                }
                self.take(n, out).await?;
            }
            Framing::Chunked => loop {
                let line = self.until(b"\r\n").await?;
                let n = parse_chunk_size(&line[..line.len() - 2]).ok_or("a chunk's size")?;
                if n == 0 {
                    // the trailers, through the blank line
                    while self.until(b"\r\n").await?.len() > 2 {}
                    break;
                }
                if n > max.saturating_sub(out.len() as u64) {
                    return Err(over());
                }
                self.take(n, out).await?;
                let mut end = BytesMut::new();
                self.take(2, &mut end).await?;
                if &end[..] != b"\r\n" {
                    return Err("a chunk longer than it said".into());
                }
            },
        }
        Ok(())
    }
}

/// How long one address is given alone before the next is tried beside it.
const STAGGER: Duration = Duration::from_millis(300);

/// The first of `addresses` to connect: each is tried `STAGGER` after the one before (at once
/// if that one failed), so one that does not answer keeps none of the others waiting.
async fn race<T, F: Future<Output = std::io::Result<T>>>(
    addresses: Vec<std::net::SocketAddr>,
    connect: impl Fn(std::net::SocketAddr) -> F,
) -> std::io::Result<T> {
    use futures::StreamExt;
    use futures::future::{Either, select};
    let mut tried = futures::stream::FuturesUnordered::new();
    let mut waiting = addresses.into_iter();
    let mut last = std::io::Error::other("no address");
    loop {
        if let Some(a) = waiting.next() {
            tried.push(connect(a));
        }
        let got = match waiting.len() {
            0 => tried.next().await,
            _ => match select(tried.next(), std::pin::pin!(tokio::time::sleep(STAGGER))).await {
                Either::Left((got, _)) => got,
                Either::Right(_) => continue,
            },
        };
        match got {
            Some(Ok(c)) => return Ok(c),
            Some(Err(e)) => last = e,
            None => return Err(last),
        }
    }
}

/// A number drawn for one connection.
pub(crate) fn drawn() -> usize {
    use ring::rand::SecureRandom;
    let mut b = [0; 2];
    // (without randomness the addresses are tried as resolved)
    let _ = ring::rand::SystemRandom::new().fill(&mut b);
    usize::from(u16::from_le_bytes(b))
}

/// `addresses`, begun at the `by`th of them, so that not every node takes a name's first.
fn rotated(mut addresses: Vec<std::net::SocketAddr>, by: usize) -> Vec<std::net::SocketAddr> {
    if !addresses.is_empty() {
        let at = by % addresses.len();
        addresses.rotate_left(at);
    }
    addresses
}

/// A proxy the environment names: where it is, and its `Proxy-Authorization`.
#[derive(Clone, PartialEq, Eq)]
pub struct Proxy {
    pub host: String,
    pub port: u16,
    pub authorization: Option<String>,
}

impl std::fmt::Debug for Proxy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // (its credentials are in no log)
        write!(f, "{}:{}", self.host, self.port)
    }
}

fn base64(b: &[u8]) -> String {
    const OF: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(b.len().div_ceil(3) * 4);
    for chunk in b.chunks(3) {
        let n =
            (chunk.iter().enumerate()).fold(0u32, |n, (i, &c)| n | u32::from(c) << (16 - 8 * i));
        for i in 0..4 {
            out.push(match i <= chunk.len() {
                true => char::from(OF[(n >> (18 - 6 * i)) as usize & 63]),
                false => '=',
            });
        }
    }
    out
}

/// Whether `list` (`NO_PROXY`: `*`, names that take their subdomains with them, addresses and
/// networks) holds `host`.
fn excluded(host: &str, list: &str) -> bool {
    let host = host.trim_matches(['[', ']']).to_ascii_lowercase();
    let ip: Option<IpAddr> = host.parse().ok();
    list.split(',').map(str::trim).any(|entry| {
        if entry == "*" {
            return true;
        }
        if let Some(ip) = ip {
            let (net, bits) = entry.split_once('/').unwrap_or((entry, "128"));
            let Ok(net) = net.trim_matches(['[', ']']).parse::<IpAddr>() else {
                return false;
            };
            // (a prefix that is no number is of no network)
            return (bits.parse()).is_ok_and(|bits| within(ip, net, bits, entry.contains('/')));
        }
        let entry = entry.trim_start_matches('.').to_ascii_lowercase();
        !entry.is_empty()
            && (host.strip_suffix(&entry)).is_some_and(|sub| sub.is_empty() || sub.ends_with('.'))
    })
}

fn within(ip: IpAddr, net: IpAddr, bits: u32, network: bool) -> bool {
    if !network {
        return ip == net;
    }
    let (ip, net, width) = match (ip, net) {
        (IpAddr::V4(a), IpAddr::V4(b)) => (u128::from(a.to_bits()), u128::from(b.to_bits()), 32),
        (IpAddr::V6(a), IpAddr::V6(b)) => (a.to_bits(), b.to_bits(), 128),
        _ => return false,
    };
    bits <= width && (bits == 0 || (ip ^ net) >> (width - bits) == 0)
}

/// The proxy for `host` as `env` names it, read as reqwest reads it: `HTTPS_PROXY` or
/// `HTTP_PROXY` by the endpoint's scheme, the upper-case name first, then `ALL_PROXY`, and
/// none for a host `NO_PROXY` holds. Unlike it, a proxy this client cannot use (`https://`,
/// `socks5://`, an address that does not read) is an error, not passed over.
pub fn proxy_for(
    host: &str,
    https: bool,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Option<Proxy>, String> {
    let var = |name: &str| {
        (env(name).or_else(|| env(&name.to_ascii_lowercase()))).filter(|v| !v.is_empty())
    };
    let scheme = if https { "HTTPS_PROXY" } else { "HTTP_PROXY" };
    let Some((named, url)) =
        (var(scheme).map(|v| (scheme, v))).or_else(|| Some(("ALL_PROXY", var("ALL_PROXY")?)))
    else {
        return Ok(None);
    };
    if var("NO_PROXY").is_some_and(|list| excluded(host, &list)) {
        return Ok(None);
    }
    // (the URL may hold a password: no error says it)
    let bad = || format!("{named}: not an http://[user:password@]host[:port] proxy");
    let rest = match url.split_once("://") {
        Some(("http", rest)) => rest,
        Some(_) => return Err(bad()),
        None => &url,
    };
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    let (user, at) = match rest.rsplit_once('@') {
        Some((user, at)) => (Some(user), at),
        None => (None, rest),
    };
    let (host, port) = match at.rsplit_once(':') {
        Some((host, port)) if !port.ends_with(']') => (host, port.parse().map_err(|_| bad())?),
        _ => (at, 80),
    };
    let host = host.trim_matches(['[', ']']);
    if host.is_empty() || host.contains(['/', '?', '#', ' ']) {
        return Err(bad());
    }
    let authorization = user.map(|u| {
        let mut plain = crate::path::percent_decode(u.as_bytes());
        if !u.contains(':') {
            plain.push(b':');
        }
        format!("Basic {}", base64(&plain))
    });
    Ok(Some(Proxy {
        host: host.into(),
        port,
        authorization,
    }))
}

/// TLS with the system's certificate roots, as `SSL_CERT_FILE` and `SSL_CERT_DIR` override
/// them.
pub fn system_tls() -> Result<Arc<rustls::ClientConfig>, String> {
    let found = rustls_native_certs::load_native_certs();
    tls_from(found.certs, &format!("{:?}", found.errors))
}

/// TLS that trusts what `certs` holds; `why` says what was wrong if that is nothing.
fn tls_from(
    certs: Vec<rustls::pki_types::CertificateDer<'static>>,
    why: &str,
) -> Result<Arc<rustls::ClientConfig>, String> {
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(certs);
    if roots.is_empty() {
        return Err(format!("no certificate roots: {why}"));
    }
    tls_with(roots)
}

/// TLS that trusts `roots`.
pub(crate) fn tls_with(roots: rustls::RootCertStore) -> Result<Arc<rustls::ClientConfig>, String> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

/// A connection: what is read of it, and what is written to it, each by itself.
struct Conn {
    r: Reader<ReadHalf<Box<dyn Io>>>,
    w: WriteHalf<Box<dyn Io>>,
}
type Idle = Arc<Mutex<Vec<(Conn, Instant)>>>;

/// The time a connection is idle for is read from tokio's clock, which a test sets.
#[allow(clippy::disallowed_methods)]
fn now() -> Instant {
    Instant::now()
}

/// Where the requests go, and how long they are given.
#[derive(Clone)]
pub struct Endpoint {
    /// A name or an address, an IPv6 one without brackets.
    pub host: String,
    pub port: u16,
    /// None: plain TCP.
    pub tls: Option<Arc<rustls::ClientConfig>>,
    pub proxy: Option<Proxy>,
    /// For a connection to be made, its handshakes included.
    pub connect: Duration,
    /// For a request to be sent and its head answered, and then for its body to be read.
    pub attempt: Duration,
}

/// The connections to one endpoint.
pub struct Client {
    at: Endpoint,
    tls: Option<(TlsConnector, rustls::pki_types::ServerName<'static>)>,
    idle: Idle,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.authority())?;
        match &self.at.proxy {
            Some(p) => write!(f, " (through {p:?})"),
            None => Ok(()),
        }
    }
}

/// An answer whose body has not been read: the connection is this one's alone until it is.
pub struct Response {
    pub head: Head,
    framing: Framing,
    conn: Conn,
    idle: Idle,
    attempt: Duration,
}

/// Writes a request and reads its answer's head, and says whether the request was sent whole.
async fn exchange<R: AsyncRead + Unpin, W: tokio::io::AsyncWrite + Unpin>(
    r: &mut Reader<R>,
    w: &mut W,
    head: &[u8],
    body: &[u8],
) -> Result<(Head, bool), String> {
    use futures::future::{Either, select};
    let write = async {
        w.write_all(head).await?;
        w.write_all(body).await?;
        w.flush().await
    };
    // (read while writing: an endpoint may answer before it has read the body, and
    // then close or read no more, and its answer says more than the write does)
    match select(std::pin::pin!(r.head()), std::pin::pin!(write)).await {
        // (an answer there before the request was written whole, whatever goes out after it)
        Either::Left((head, _)) => Ok((head?, false)),
        Either::Right((written, answer)) => match (answer.await, written) {
            (Ok(head), written) => Ok((head, written.is_ok())),
            (Err(e), written) => Err(written.err().map_or(e, |e| e.to_string())),
        },
    }
}

impl Response {
    /// The body, whole and no more than `max` bytes. The connection is kept if nothing is
    /// left on it.
    pub async fn body(self, max: u64) -> Result<Bytes, Fail> {
        let mut out = BytesMut::new();
        self.body_into(max, &mut out).await?;
        Ok(out.freeze())
    }

    /// `body` onto the empty `out`, which keeps what arrived of it if it is cut or too slow.
    pub async fn body_into(mut self, max: u64, out: &mut BytesMut) -> Result<(), Fail> {
        let read = self.conn.r.body_into(self.framing, max, out);
        let read = tokio::time::timeout(self.attempt, read).await;
        read.unwrap_or_else(|_| Err("timed out".into()))
            .map_err(Fail::Unknown)?;
        if self.head.kept() && self.conn.r.buf.is_empty() {
            let mut idle = self.idle.lock().unwrap_or_else(|e| e.into_inner());
            idle.retain(|(_, since)| now() - *since < IDLE);
            if idle.len() < MAX_IDLE {
                idle.push((self.conn, now()));
            }
        }
        Ok(())
    }
}

impl Client {
    pub fn new(at: Endpoint) -> Result<Client, String> {
        let tls = match &at.tls {
            Some(config) => {
                let name = rustls::pki_types::ServerName::try_from(at.host.clone())
                    .map_err(|e| format!("{}: {e}", at.host))?;
                Some((TlsConnector::from(config.clone()), name))
            }
            None => None,
        };
        Ok(Client {
            at,
            tls,
            idle: Default::default(),
        })
    }

    /// `host`, or `host:port` where the port is not the scheme's: what `Host` says.
    pub fn authority(&self) -> String {
        let host = match self.at.host.contains(':') {
            true => format!("[{}]", self.at.host),
            false => self.at.host.clone(),
        };
        match (self.at.port, self.tls.is_some()) {
            (443, true) | (80, false) => host,
            (port, _) => format!("{host}:{port}"),
        }
    }

    /// The tunnel a proxy opens to the endpoint, over `tcp`.
    async fn tunnel(&self, tcp: TcpStream, proxy: &Proxy) -> Result<TcpStream, (String, bool)> {
        let authority = match self.at.host.contains(':') {
            true => format!("[{}]:{}", self.at.host, self.at.port),
            false => format!("{}:{}", self.at.host, self.at.port),
        };
        let mut headers = vec![("Host", authority.as_str())];
        if let Some(a) = &proxy.authorization {
            headers.push(("Proxy-Authorization", a));
        }
        let ask = encode_request("CONNECT", &authority, &headers)
            .ok_or(("not a host to connect to".to_string(), false))?;
        let mut reader = Reader::new(tcp);
        let again = |e: String| (format!("the proxy {proxy:?}: {e}"), true);
        reader
            .io
            .write_all(&ask)
            .await
            .map_err(|e| again(e.to_string()))?;
        let raw = reader.until(b"\r\n\r\n").await.map_err(again)?;
        // (a proxy may answer as HTTP/1.0)
        let code = raw
            .strip_prefix(b"HTTP/1.")
            .and_then(|r| r.get(2..5))
            .and_then(decimal);
        match code {
            Some(200..=299) if reader.buf.is_empty() => Ok(reader.io),
            // (408 and 429 pass; another refusal of the request does not)
            Some(c @ (400..=499)) if !matches!(c, 408 | 429) => {
                Err((format!("the proxy {proxy:?} answered {c}"), false))
            }
            _ => Err(again(format!("answered {code:?}"))),
        }
    }

    async fn connect(&self) -> Result<Conn, (String, bool)> {
        let (host, port) = match &self.at.proxy {
            Some(p) => (&p.host, p.port),
            None => (&self.at.host, self.at.port),
        };
        let failed = |e: std::io::Error| (format!("{self:?}: {e}"), true);
        let addresses = tokio::net::lookup_host((host.as_str(), port))
            .await
            .map_err(failed)?;
        let mut tcp = race(rotated(addresses.collect(), drawn()), TcpStream::connect)
            .await
            .map_err(failed)?;
        tcp.set_nodelay(true).map_err(failed)?;
        let io: Box<dyn Io> = match &self.tls {
            Some((tls, name)) => {
                if let Some(proxy) = &self.at.proxy {
                    tcp = self.tunnel(tcp, proxy).await?;
                }
                let tls = tls.connect(name.clone(), tcp).await.map_err(|e| {
                    // (what is wrong with a certificate is wrong the next time too)
                    let refused = (e.get_ref())
                        .and_then(|e| e.downcast_ref::<rustls::Error>())
                        .is_some_and(|e| matches!(e, rustls::Error::InvalidCertificate(_)));
                    (format!("{self:?}: {e}"), !refused)
                })?;
                Box::new(tls)
            }
            None => Box::new(tcp),
        };
        let (r, w) = tokio::io::split(io);
        Ok(Conn {
            r: Reader::new(r),
            w,
        })
    }

    /// An idle connection the endpoint has not closed.
    fn pooled(&self) -> Option<Conn> {
        use futures::FutureExt;
        loop {
            let (mut c, since) = self.idle.lock().unwrap_or_else(|e| e.into_inner()).pop()?;
            // (a read that would wait is a connection still open and quiet; unconstrained, or
            // a task that has used its turn up is told to wait whatever the socket holds)
            let quiet = tokio::task::unconstrained(c.r.io.read_u8())
                .now_or_never()
                .is_none();
            if now() - since < IDLE && quiet {
                return Some(c);
            }
        }
    }

    /// Sends a request and reads its answer's head. `headers` hold neither `Host` nor
    /// `Content-Length`: both are added here.
    pub async fn send(
        &self,
        method: &str,
        target: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<Response, Fail> {
        let unsent = |why, again| Fail::Unsent { why, again };
        let (authority, length) = (self.authority(), body.len().to_string());
        let mut all = vec![("Host", authority.as_str())];
        all.extend_from_slice(headers);
        if !body.is_empty() || matches!(method, "PUT" | "POST") {
            all.push(("Content-Length", &length));
        }
        // (a proxy that is not tunnelled through is told the whole address)
        let absolute;
        let (asked, mut target) = (target, target);
        if let (Some(proxy), None) = (&self.at.proxy, &self.tls) {
            absolute = format!("http://{authority}{target}");
            target = &absolute;
            if let Some(a) = &proxy.authorization {
                all.push(("Proxy-Authorization", a));
            }
        }
        // (a target that is no path could name another host to a proxy)
        let ours = |name: &str| {
            name.eq_ignore_ascii_case("host") || name.eq_ignore_ascii_case("content-length")
        };
        if !asked.starts_with('/') || headers.iter().any(|(name, _)| ours(name)) {
            return Err(unsent("not a request that can be sent".into(), false));
        }
        let head = encode_request(method, target, &all)
            .ok_or_else(|| unsent("not a request that can be sent".into(), false))?;
        let mut conn = match self.pooled() {
            Some(c) => c,
            None => tokio::time::timeout(self.at.connect, self.connect())
                .await
                .unwrap_or_else(|_| Err((format!("{self:?}: the connect timed out"), true)))
                .map_err(|(why, again)| unsent(why, again))?,
        };
        let answer = async {
            let Conn { r, w } = &mut conn;
            exchange(r, w, &head, body).await
        };
        let (head, sent) = tokio::time::timeout(self.at.attempt, answer)
            .await
            .unwrap_or_else(|_| Err("timed out".into()))
            .map_err(Fail::Unknown)?;
        let mut framing = head.framing(method == "HEAD").ok_or_else(|| {
            let status = head.status;
            Fail::Unknown(format!(
                "answered {status}: a body whose end cannot be told"
            ))
        })?;
        if !sent && head.status < 300 {
            return Err(Fail::Unknown("answered before the request was sent".into()));
        }
        let mut head = head;
        if !sent {
            head.headers
                .insert(0, ("connection".into(), "close".into()));
        }
        if method == "HEAD" {
            framing = Framing::Length(0);
        }
        Ok(Response {
            head,
            framing,
            conn,
            idle: self.idle.clone(),
            attempt: self.at.attempt,
        })
    }
}

/// The response reader over `data` as one connection's bytes (`fuzz/fuzz_targets/s3_response`).
#[cfg(feature = "fuzz")]
pub fn fuzz(data: &[u8]) {
    futures::executor::block_on(async {
        let mut r = Reader::new(data);
        while let Ok(head) = r.head().await {
            let Some(framing) = head.framing(false) else {
                return;
            };
            let Ok(body) = r.body(framing, 1 << 16).await else {
                return;
            };
            assert!(body.len() <= 1 << 16);
        }
    });
}

#[cfg(test)]
mod props;

#[cfg(kani)]
mod proofs {
    use super::*;

    /// A status line of any 14 bytes is read or refused, and a code read is a code.
    #[kani::proof]
    #[kani::unwind(16)]
    fn a_status_line_is_read_or_refused() {
        let line: [u8; 14] = kani::any();
        let len: usize = kani::any_where(|&n| n <= line.len());
        if let Some(code) = parse_status(&line[..len]) {
            assert!((100..600).contains(&code));
            assert!(line.starts_with(b"HTTP/1.1 "));
        }
    }

    /// A header line never panics, and what is read holds no line break.
    #[kani::proof]
    #[kani::unwind(17)]
    fn a_header_line_is_read_or_refused() {
        let line: [u8; 6] = kani::any();
        let len: usize = kani::any_where(|&n| n <= line.len());
        if let Some((name, value)) = parse_header(&line[..len]) {
            assert!(!name.is_empty());
            assert!(!value.contains(&b'\r') && !value.contains(&b'\n'));
        }
    }

    /// A chunk's size line never panics; what is read starts with up to 16 hex digits and is
    /// their value.
    #[kani::proof]
    #[kani::unwind(20)]
    fn a_chunk_size_is_read_or_refused() {
        let line: [u8; 18] = kani::any();
        let len: usize = kani::any_where(|&n| n <= line.len());
        if let Some(n) = parse_chunk_size(&line[..len]) {
            let digits = line[..len]
                .iter()
                .take_while(|c| c.is_ascii_hexdigit())
                .count();
            assert!(digits > 0 && digits <= 16);
            let mut want = 0u64;
            for &c in &line[..digits] {
                want = want << 4 | u64::from(char::from(c).to_digit(16).unwrap());
            }
            assert!(n == want);
        }
    }
}
