//! The HTTP/1.1 client under the S3 store: one endpoint, over TCP or rustls, with a few idle
//! connections kept. A response is framed by its length or its chunks, never by the close.

use bytes::{Bytes, BytesMut};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls;

const MAX_HEAD: usize = 64 * 1024;
const MAX_IDLE: usize = 16;
/// Under the 20 s after which S3 closes an idle connection.
const IDLE: Duration = Duration::from_secs(15);
const CONNECT: Duration = Duration::from_secs(5);
/// An attempt's whole time, its body's read apart.
const ATTEMPT: Duration = Duration::from_secs(30);

trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

struct Conn {
    io: Box<dyn Io>,
    buf: BytesMut,
}

#[derive(Debug)]
pub enum Fail {
    /// Nothing of the request was sent.
    Unsent(String),
    /// The store may have done what was asked.
    Unknown(String),
}

impl std::fmt::Display for Fail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Fail::Unsent(e) => write!(f, "not sent: {e}"),
            Fail::Unknown(e) => write!(f, "no answer (the outcome is not known): {e}"),
        }
    }
}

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
            ([l], []) if l.bytes().all(|b| b.is_ascii_digit()) => {
                Some(Framing::Length(l.parse().ok()?))
            }
            ([], [c]) if c.eq_ignore_ascii_case("chunked") => Some(Framing::Chunked),
            _ => None,
        }
    }
}

/// The head at the start of `b` (its blank line included in `b`).
pub fn parse_head(b: &[u8]) -> Option<Head> {
    let text = std::str::from_utf8(b).ok()?.strip_suffix("\r\n\r\n")?;
    let mut lines = text.split("\r\n");
    let status = lines.next()?.strip_prefix("HTTP/1.1 ")?;
    let code = status.get(..3)?;
    if !code.bytes().all(|b| b.is_ascii_digit())
        || !matches!(status.get(3..4), Some(" ") | None | Some(""))
    {
        return None;
    }
    let mut headers = vec![];
    for line in lines {
        let (name, value) = line.split_once(':')?;
        let token = |c: char| c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c);
        if name.is_empty() || !name.chars().all(token) || value.contains(['\r', '\n', '\0']) {
            return None;
        }
        let value = value.trim_matches([' ', '\t']);
        headers.push((name.to_ascii_lowercase(), value.to_string()));
    }
    Some(Head {
        status: code.parse().ok()?,
        headers,
    })
}

/// A chunk's size line, without its CRLF.
pub fn parse_chunk_size(line: &[u8]) -> Option<u64> {
    let digits = line.split(|&c| c == b';').next()?;
    if digits.is_empty() || digits.len() > 16 || !digits.iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    u64::from_str_radix(std::str::from_utf8(digits).ok()?, 16).ok()
}

impl Conn {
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
        let mut seen = 0;
        loop {
            let from = seen;
            if let Some(i) = self.buf[from..].windows(end.len()).position(|w| w == end) {
                return Ok(self.buf.split_to(from + i + end.len()));
            }
            seen = self.buf.len().saturating_sub(end.len() - 1);
            if self.buf.len() > MAX_HEAD {
                return Err("a header too long".into());
            }
            self.fill().await?;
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

    async fn body(&mut self, framing: Framing, max: u64) -> Result<Bytes, String> {
        let over = || format!("a body over {max} bytes");
        let mut out = BytesMut::new();
        match framing {
            Framing::Length(n) => {
                if n > max {
                    return Err(over());
                }
                self.take(n, &mut out).await?;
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
                self.take(n, &mut out).await?;
                if &self.until(b"\r\n").await?[..] != b"\r\n" {
                    return Err("a chunk longer than it said".into());
                }
            },
        }
        Ok(out.freeze())
    }
}

/// Where the requests go.
pub struct Client {
    host: String,
    port: u16,
    tls: Option<(TlsConnector, rustls::pki_types::ServerName<'static>)>,
    idle: Arc<Mutex<Vec<(Conn, Instant)>>>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.host, self.port)
    }
}

/// The system's certificate roots, as `SSL_CERT_FILE` and `SSL_CERT_DIR` override them.
fn tls() -> Result<TlsConnector, String> {
    let mut roots = rustls::RootCertStore::empty();
    let found = rustls_native_certs::load_native_certs();
    roots.add_parsable_certificates(found.certs);
    if roots.is_empty() {
        return Err(format!("no certificate roots: {:?}", found.errors));
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
}

/// An answer whose body has not been read: the connection is this one's alone until it is.
pub struct Response {
    pub head: Head,
    framing: Framing,
    conn: Conn,
    idle: Arc<Mutex<Vec<(Conn, Instant)>>>,
}

impl Response {
    /// The body, no more than `max` bytes of it.
    pub async fn body(mut self, max: u64) -> Result<Bytes, Fail> {
        let read = tokio::time::timeout(ATTEMPT, self.conn.body(self.framing, max)).await;
        let body = read
            .unwrap_or_else(|_| Err("timed out".into()))
            .map_err(Fail::Unknown)?;
        let close =
            (self.head.header("connection")).is_some_and(|v| v.eq_ignore_ascii_case("close"));
        if !close && self.conn.buf.is_empty() {
            let mut idle = self.idle.lock().unwrap_or_else(|e| e.into_inner());
            if idle.len() < MAX_IDLE {
                idle.push((self.conn, Instant::now()));
            }
        }
        Ok(body)
    }
}

impl Client {
    pub fn new(host: &str, port: u16, https: bool) -> Result<Client, String> {
        let tls = match https {
            true => {
                let name = rustls::pki_types::ServerName::try_from(host.to_string())
                    .map_err(|e| format!("{host}: {e}"))?;
                Some((tls()?, name))
            }
            false => None,
        };
        Ok(Client {
            host: host.into(),
            port,
            tls,
            idle: Default::default(),
        })
    }

    async fn connect(&self) -> Result<Conn, String> {
        let tcp = TcpStream::connect((self.host.as_str(), self.port))
            .await
            .map_err(|e| format!("{self:?}: {e}"))?;
        tcp.set_nodelay(true).map_err(|e| e.to_string())?;
        let io: Box<dyn Io> = match &self.tls {
            Some((c, name)) => Box::new(
                (c.connect(name.clone(), tcp).await).map_err(|e| format!("{self:?}: {e}"))?,
            ),
            None => Box::new(tcp),
        };
        Ok(Conn {
            io,
            buf: BytesMut::new(),
        })
    }

    /// An idle connection the server has not closed.
    fn pooled(&self) -> Option<Conn> {
        use futures::FutureExt;
        loop {
            let (mut c, since) = self.idle.lock().unwrap_or_else(|e| e.into_inner()).pop()?;
            // (a read that would wait is a connection still open and quiet)
            let quiet = c.io.read_u8().now_or_never().is_none();
            if since.elapsed() < IDLE && quiet {
                return Some(c);
            }
        }
    }

    /// Sends `head` (the request line and headers, through the blank line) and `body`, and reads
    /// the answer's head.
    pub async fn send(&self, head: &[u8], body: &[u8]) -> Result<Response, Fail> {
        let mut conn = match self.pooled() {
            Some(c) => c,
            None => tokio::time::timeout(CONNECT, self.connect())
                .await
                .unwrap_or_else(|_| Err(format!("{self:?}: the connect timed out")))
                .map_err(Fail::Unsent)?,
        };
        let answer = async {
            conn.io.write_all(head).await.map_err(|e| e.to_string())?;
            conn.io.write_all(body).await.map_err(|e| e.to_string())?;
            conn.io.flush().await.map_err(|e| e.to_string())?;
            loop {
                let raw = conn.until(b"\r\n\r\n").await?;
                let head = parse_head(&raw).ok_or("not an HTTP/1.1 response")?;
                if head.status >= 200 {
                    return Ok::<_, String>(head);
                }
            }
        };
        let head = tokio::time::timeout(ATTEMPT, answer)
            .await
            .unwrap_or_else(|_| Err("timed out".into()))
            .map_err(Fail::Unknown)?;
        let framing = head
            .framing(false)
            .ok_or_else(|| Fail::Unknown("a body whose end cannot be told".into()))?;
        Ok(Response {
            head,
            framing,
            conn,
            idle: self.idle.clone(),
        })
    }
}
