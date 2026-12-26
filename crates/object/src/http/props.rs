//! The response reader and the request encoder against what a server may send: split anywhere,
//! cut anywhere, a length that lies; and the client over real sockets, TLS and a proxy.

use super::*;
use proptest::prelude::*;
use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::ReadBuf;
use tokio::net::TcpListener;

/// A connection that gives its bytes in these pieces, then closes.
struct Pieces(VecDeque<Vec<u8>>);

impl AsyncRead for Pieces {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if let Some(mut p) = self.0.pop_front() {
            let n = p.len().min(out.remaining());
            out.put_slice(&p[..n]);
            if n < p.len() {
                self.0.push_front(p.split_off(n));
            }
        }
        Poll::Ready(Ok(()))
    }
}

fn pieces(all: &[u8], cuts: &[prop::sample::Index]) -> Pieces {
    let mut at: Vec<usize> = cuts.iter().map(|c| c.index(all.len() + 1)).collect();
    at.extend([0, all.len()]);
    at.sort();
    at.dedup();
    Pieces(at.windows(2).map(|w| all[w[0]..w[1]].to_vec()).collect())
}

/// `body` as a server frames it: by its length, or in chunks of `sizes`.
fn response(body: &[u8], sizes: Option<&[usize]>, trailer: bool) -> Vec<u8> {
    let Some(sizes) = sizes else {
        let mut out =
            format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).into_bytes();
        out.extend_from_slice(body);
        return out;
    };
    let mut out = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
    let (mut rest, mut i) = (body, 0);
    while !rest.is_empty() {
        let n = sizes[i % sizes.len()].min(rest.len());
        out.extend_from_slice(format!("{n:x};ext=1\r\n").as_bytes());
        out.extend_from_slice(&rest[..n]);
        out.extend_from_slice(b"\r\n");
        (rest, i) = (&rest[n..], i + 1);
    }
    out.extend_from_slice(b"0\r\n");
    if trailer {
        out.extend_from_slice(b"x-amz-checksum: a\r\n");
    }
    out.extend_from_slice(b"\r\n");
    out
}

async fn read(io: Pieces, max: u64) -> Result<(Head, Bytes, usize), String> {
    let mut r = Reader::new(io);
    let head = r.head().await?;
    let framing = head.framing(false).ok_or("framing")?;
    let body = r.body(framing, max).await?;
    Ok((head, body, r.buf.len()))
}

fn run<T>(f: impl Future<Output = T>) -> T {
    (tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap())
    .block_on(f)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Why: a response arrives in whatever pieces the network makes of it, and only a whole
    /// one is an answer: cut anywhere, it is an error, never a shorter object.
    #[test]
    fn a_response_is_read_however_it_arrives_and_never_when_cut(
        body in prop::collection::vec(any::<u8>(), 0..200),
        sizes in prop::option::of(prop::collection::vec(1usize..40, 1..4)),
        trailer in any::<bool>(),
        early in any::<bool>(),
        cuts in prop::collection::vec(any::<prop::sample::Index>(), 0..8),
        short in any::<prop::sample::Index>(),
    ) {
        let mut all = Vec::new();
        if early {
            all.extend_from_slice(b"HTTP/1.1 100 Continue\r\n\r\n");
        }
        all.extend(response(&body, sizes.as_deref(), trailer));
        let (head, got, left) = run(read(pieces(&all, &cuts), 1 << 20)).expect("a whole one");
        prop_assert_eq!((head.status, &got[..], left), (200, &body[..], 0));
        let cut = &all[..short.index(all.len())];
        prop_assert!(run(read(pieces(cut, &cuts), 1 << 20)).is_err(), "{:?}", cut);
        if !body.is_empty() {
            prop_assert!(run(read(pieces(&all, &cuts), body.len() as u64 - 1)).is_err());
        }
    }

    /// Why: what the network sends is anyone's: it is read within the limit or refused, never
    /// a panic.
    #[test]
    fn any_bytes_are_read_or_refused(
        start in prop::sample::select(vec!["", "HTTP/1.1 200 OK\r\n", "HTTP/1.1 200\r\nTransfer-Encoding: chunked\r\n\r\n"]),
        rest in prop::collection::vec(any::<u8>(), 0..120),
        cuts in prop::collection::vec(any::<prop::sample::Index>(), 0..4),
    ) {
        let all = [start.as_bytes(), &rest].concat();
        if let Ok((_, body, _)) = run(read(pieces(&all, &cuts), 100)) {
            prop_assert!(body.len() <= 100);
        }
        let _ = parse_head(&all);
        let _ = parse_chunk_size(&rest);
    }

    /// Why: a name or a key holds whatever its writer chose: none of it may add a header or
    /// a second request.
    #[test]
    fn a_request_is_what_was_given_or_is_refused(
        target in "(?s)/.{0,12}",
        value in "(?s).{0,12}",
    ) {
        let Some(sent) = encode_request("PUT", &target, &[("x-a", &value)]) else {
            let odd = target.bytes().any(|b| !b.is_ascii_graphic())
                || value.chars().any(|c| c.is_ascii_control() && c != '\t');
            prop_assert!(odd, "{:?} {:?}", target, value);
            return Ok(());
        };
        let text = String::from_utf8(sent).unwrap();
        let want = format!("PUT {target} HTTP/1.1\r\nx-a: {value}\r\n\r\n");
        prop_assert_eq!(&text, &want);
        prop_assert_eq!(text.matches("\r\n").count(), 3);
    }
}

/// Why: a body whose end is told twice, or not at all, is where one response is taken for
/// two (request smuggling) or a cut one for a whole one.
#[test]
fn a_framing_that_could_be_read_two_ways_is_refused() {
    let framing = |headers: &str| {
        let text = format!("HTTP/1.1 200 OK\r\n{headers}\r\n");
        parse_head(text.as_bytes()).and_then(|h| h.framing(false))
    };
    assert_eq!(framing("Content-Length: 7\r\n"), Some(Framing::Length(7)));
    assert_eq!(
        framing("TRANSFER-ENCODING: Chunked\r\n"),
        Some(Framing::Chunked)
    );
    for bad in [
        "",
        "Content-Length: 7\r\nContent-Length: 7\r\n",
        "Content-Length: 7\r\nTransfer-Encoding: chunked\r\n",
        "Content-Length: +7\r\n",
        "Content-Length: 99999999999999999999\r\n",
        "Content-Length:\r\n",
        "Transfer-Encoding: gzip, chunked\r\n",
    ] {
        assert_eq!(framing(bad), None, "{bad:?}");
    }
    for bad in [
        "HTTP/1.0 200 OK",
        "HTTP/1.1 2000",
        "HTTP/1.1 099 x",
        "HTTP/2 200",
    ] {
        assert_eq!(parse_status(bad.as_bytes()), None, "{bad}");
    }
    for bad in ["a b: c", "a : c", " folded", ": c", "a: \u{1}"] {
        assert_eq!(parse_header(bad.as_bytes()), None, "{bad:?}");
    }
    assert_eq!(parse_header(b"A:\t b c "), Some((&b"A"[..], &b"b c"[..])));
    let head = parse_head(b"HTTP/1.1 204 No Content\r\n\r\n").unwrap();
    assert_eq!(head.framing(false), Some(Framing::Length(0)));
    assert_eq!(parse_chunk_size(b"10000000000000000"), None);
    assert_eq!(parse_chunk_size(b"ff;a"), Some(255));
    assert_eq!(encode_request("GET", "/", &[("a:b", "c")]), None);
    assert_eq!(encode_request("", "/", &[]), None);
}

/// Why: an endpoint that sends headers without end must not grow the node's memory.
#[tokio::test]
async fn a_head_without_end_is_refused() {
    let mut all = b"HTTP/1.1 200 OK\r\n".to_vec();
    all.extend(std::iter::repeat_n(&b"a: b\r\n"[..], 20_000).flatten());
    all.extend_from_slice(b"\r\n");
    let mut r = Reader::new(Pieces(VecDeque::from([all])));
    let got = r.head().await;
    assert_eq!(got.err().as_deref(), Some("a header too long"));
}

/// What a test server does with a connection's requests, in turn.
#[derive(Clone, Copy)]
enum Answer {
    Say(&'static str),
    /// Say this and close.
    Last(&'static str),
    Close,
    Silence,
}

/// Reads one request (head, and the body its `Content-Length` says).
async fn request<T: AsyncRead + Unpin>(io: &mut T) -> Option<String> {
    let mut all = vec![];
    loop {
        if let Some(end) = all.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&all[..end + 4]).into_owned();
            let length: usize = (head.lines())
                .find_map(|l| l.strip_prefix("Content-Length: "))
                .map_or(0, |n| n.parse().unwrap());
            if all.len() >= end + 4 + length {
                return Some(String::from_utf8_lossy(&all).into_owned());
            }
        }
        let mut b = [0; 4096];
        match io.read(&mut b).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => all.extend_from_slice(&b[..n]),
        }
    }
}

async fn answer<T: AsyncRead + AsyncWrite + Unpin>(
    mut io: T,
    more: &mut tokio::sync::broadcast::Receiver<&'static str>,
    answers: &Mutex<VecDeque<Answer>>,
    seen: &Mutex<Vec<(usize, String)>>,
    conn: usize,
) {
    loop {
        let r = tokio::select! {
            r = request(&mut io) => r,
            Ok(s) = more.recv() => {
                io.write_all(s.as_bytes()).await.unwrap();
                io.flush().await.unwrap();
                continue;
            }
        };
        let Some(r) = r else { return };
        seen.lock().unwrap().push((conn, r));
        let next = answers.lock().unwrap().pop_front();
        match next {
            Some(Answer::Say(s)) => io.write_all(s.as_bytes()).await.unwrap(),
            Some(Answer::Last(s)) => return io.write_all(s.as_bytes()).await.unwrap(),
            Some(Answer::Silence) => std::future::pending().await,
            Some(Answer::Close) | None => return,
        }
        io.flush().await.unwrap();
    }
}

struct Server {
    port: u16,
    more: tokio::sync::broadcast::Sender<&'static str>,
    seen: Arc<Mutex<Vec<(usize, String)>>>,
}

impl Server {
    async fn start(tls: Option<tokio_rustls::TlsAcceptor>, answers: Vec<Answer>) -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen: Arc<Mutex<Vec<(usize, String)>>> = Default::default();
        let answers = Arc::new(Mutex::new(VecDeque::from(answers)));
        let held = seen.clone();
        let (more, _) = tokio::sync::broadcast::channel::<&'static str>(4);
        let sends = more.clone();
        tokio::spawn(async move {
            for conn in 0.. {
                let (tcp, _) = listener.accept().await.unwrap();
                let (answers, seen, tls) = (answers.clone(), held.clone(), tls.clone());
                let mut more = sends.subscribe();
                tokio::spawn(async move {
                    match tls {
                        Some(tls) => {
                            if let Ok(io) = tls.accept(tcp).await {
                                answer(io, &mut more, &answers, &seen, conn).await;
                            }
                        }
                        None => answer(tcp, &mut more, &answers, &seen, conn).await,
                    }
                });
            }
        });
        Server { port, more, seen }
    }

    /// Sends `s`, unasked, on the connections open.
    async fn push(&self, s: &'static str) {
        self.more.send(s).unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    fn seen(&self) -> Vec<(usize, String)> {
        self.seen.lock().unwrap().clone()
    }
}

fn endpoint(port: u16) -> Endpoint {
    Endpoint {
        host: "127.0.0.1".into(),
        port,
        tls: None,
        proxy: None,
        connect: Duration::from_secs(5),
        attempt: Duration::from_secs(5),
    }
}

async fn call(c: &Client, method: &str, body: &[u8]) -> Result<(u16, Bytes), Fail> {
    let r = c.send(method, "/a", &[("x-k", "v")], body).await?;
    let status = r.head.status;
    Ok((status, r.body(1 << 20).await?))
}

const OK: &str = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi";

/// Why: a node's PUTs and GETs share a few connections; one the endpoint said it closes, or
/// did close, is not used again.
#[tokio::test]
async fn a_connection_is_kept_until_the_endpoint_ends_it() {
    let close = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let head = "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n";
    let server = Server::start(
        None,
        vec![
            Answer::Say(OK),
            Answer::Say(OK),
            Answer::Say(head),
            Answer::Say(close),
            Answer::Last(OK),
            Answer::Say(OK),
        ],
    )
    .await;
    let c = Client::new(endpoint(server.port)).unwrap();
    assert_eq!(call(&c, "PUT", b"abc").await, Ok((200, "hi".into())));
    assert_eq!(call(&c, "GET", b"").await, Ok((200, "hi".into())));
    assert_eq!(call(&c, "HEAD", b"").await, Ok((200, "".into())));
    assert_eq!(call(&c, "GET", b"").await, Ok((200, "".into())));
    assert_eq!(call(&c, "GET", b"").await, Ok((200, "hi".into())));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(call(&c, "GET", b"").await, Ok((200, "hi".into())));
    let seen = server.seen();
    let conns: Vec<usize> = seen.iter().map(|s| s.0).collect();
    assert_eq!(conns, [0, 0, 0, 0, 1, 2]);
    let port = server.port;
    let want = format!(
        "PUT /a HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nx-k: v\r\nContent-Length: 3\r\n\r\nabc"
    );
    assert_eq!(seen[0].1, want);
    assert!(!seen[1].1.contains("Content-Length"), "{}", seen[1].1);
}

/// Why: "an unknown outcome is an error", and it must say which it is: a request that never
/// left may be sent again, one that did may have been done.
#[tokio::test]
async fn a_failure_says_whether_anything_was_sent() {
    let gone = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = gone.local_addr().unwrap().port();
    drop(gone);
    let c = Client::new(endpoint(port)).unwrap();
    let got = call(&c, "PUT", b"abc").await;
    assert!(
        matches!(got, Err(Fail::Unsent { again: true, .. })),
        "{got:?}"
    );

    let server = Server::start(None, vec![Answer::Close, Answer::Silence]).await;
    let mut at = endpoint(server.port);
    at.attempt = Duration::from_millis(200);
    let c = Client::new(at).unwrap();
    for _ in 0..2 {
        let got = call(&c, "PUT", b"abc").await;
        assert!(matches!(got, Err(Fail::Unknown(_))), "{got:?}");
    }
    let cut = "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nhi";
    let none = "HTTP/1.1 200 OK\r\n\r\nhi";
    let server = Server::start(None, vec![Answer::Last(cut), Answer::Last(none)]).await;
    let c = Client::new(endpoint(server.port)).unwrap();
    for _ in 0..2 {
        let got = call(&c, "GET", b"").await;
        assert!(matches!(got, Err(Fail::Unknown(_))), "{got:?}");
    }
    let got = call(&c, "GET /b", b"").await;
    assert!(
        matches!(got, Err(Fail::Unsent { again: false, .. })),
        "{got:?}"
    );
}

/// Why: a store that refuses a PUT (403, too large) answers before it has read the body and
/// closes: the node's log must say what it answered, not that the write failed.
#[tokio::test]
async fn an_answer_sent_before_the_body_was_read_is_heard() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut tcp, _) = listener.accept().await.unwrap();
        let mut b = [0; 16];
        tcp.read_exact(&mut b).await.unwrap();
        let no = "HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno";
        tcp.write_all(no.as_bytes()).await.unwrap();
        tcp.shutdown().await.unwrap();
        // (read no more: the sender's writes fail)
        tokio::time::sleep(Duration::from_millis(100)).await;
    });
    let c = Client::new(endpoint(port)).unwrap();
    let got = call(&c, "PUT", &vec![0; 32 << 20]).await;
    assert_eq!(got, Ok((403, "no".into())));
}

/// A CA and a certificate of its for 127.0.0.1: what a client trusts, and what a server shows.
fn certificates() -> (rustls::RootCertStore, tokio_rustls::TlsAcceptor) {
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca = rcgen::CertificateParams::new(vec![]).unwrap();
    ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = ca.self_signed(&ca_key).unwrap();
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["127.0.0.1".into()])
        .unwrap()
        .signed_by(&key, &ca, &ca_key)
        .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca.der().clone()).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let server = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
        .unwrap();
    (roots, tokio_rustls::TlsAcceptor::from(Arc::new(server)))
}

/// Why: certificates are checked as before, and one that is refused is not tried again for a
/// minute before the operator is told.
#[tokio::test]
async fn a_certificate_is_checked_and_a_refused_one_is_not_tried_again() {
    let (roots, acceptor) = certificates();
    let server = Server::start(Some(acceptor), vec![Answer::Say(OK)]).await;
    let mut at = endpoint(server.port);
    at.tls = Some(tls_with(roots).unwrap());
    let c = Client::new(at.clone()).unwrap();
    assert_eq!(call(&c, "GET", b"").await, Ok((200, "hi".into())));
    at.tls = Some(tls_with(certificates().0).unwrap());
    let got = call(&Client::new(at).unwrap(), "GET", b"").await;
    assert!(
        matches!(got, Err(Fail::Unsent { again: false, .. })),
        "{got:?}"
    );
    assert!(system_tls().is_ok());
}

/// A proxy: a tunnel for `CONNECT`, and for a plain request its own answer.
async fn proxy(say: &'static str) -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen: Arc<Mutex<Vec<String>>> = Default::default();
    let held = seen.clone();
    tokio::spawn(async move {
        loop {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let seen = held.clone();
            tokio::spawn(async move {
                let first = request(&mut tcp).await.unwrap();
                seen.lock().unwrap().push(first.clone());
                tcp.write_all(say.as_bytes()).await.unwrap();
                if let Some(to) = first.strip_prefix("CONNECT ") {
                    let to = to.split(' ').next().unwrap();
                    if say.contains(" 200 ") {
                        let mut there = TcpStream::connect(to).await.unwrap();
                        let _ = tokio::io::copy_bidirectional(&mut tcp, &mut there).await;
                    }
                }
            });
        }
    });
    (port, seen)
}

/// Why: a node behind a proxy reaches its store through it, as the client it replaces did:
/// TLS end to end through a tunnel, and a plain request named in full.
#[tokio::test]
async fn a_proxy_is_gone_through() {
    let (roots, acceptor) = certificates();
    let server = Server::start(Some(acceptor), vec![Answer::Say(OK)]).await;
    let (port, asked) = proxy("HTTP/1.0 200 Connection established\r\n\r\n").await;
    let through = |port| Proxy {
        host: "127.0.0.1".into(),
        port,
        authorization: Some("Basic dTpw".into()),
    };
    let mut at = endpoint(server.port);
    at.tls = Some(tls_with(roots).unwrap());
    at.proxy = Some(through(port));
    let c = Client::new(at.clone()).unwrap();
    assert!(!format!("{c:?}").contains("dTpw"), "{c:?}");
    assert_eq!(call(&c, "GET", b"").await, Ok((200, "hi".into())));
    let to = format!("127.0.0.1:{}", server.port);
    let want =
        format!("CONNECT {to} HTTP/1.1\r\nHost: {to}\r\nProxy-Authorization: Basic dTpw\r\n\r\n");
    assert_eq!(asked.lock().unwrap()[0], want);

    for (say, again) in [
        ("HTTP/1.1 407 Proxy Authentication Required\r\n\r\n", false),
        ("HTTP/1.1 502 Bad Gateway\r\n\r\n", true),
    ] {
        let (port, _) = proxy(say).await;
        at.proxy = Some(through(port));
        let got = call(&Client::new(at.clone()).unwrap(), "GET", b"").await;
        let Err(Fail::Unsent { again: a, why }) = got else {
            panic!("{got:?}")
        };
        assert_eq!(a, again, "{why}");
    }

    let (port, asked) = proxy(OK).await;
    let mut plain = endpoint(9);
    plain.proxy = Some(through(port));
    let c = Client::new(plain).unwrap();
    assert_eq!(call(&c, "GET", b"").await, Ok((200, "hi".into())));
    let first = asked.lock().unwrap()[0].clone();
    assert!(
        first.starts_with("GET http://127.0.0.1:9/a HTTP/1.1\r\n"),
        "{first}"
    );
    assert!(
        first.contains("Proxy-Authorization: Basic dTpw\r\n"),
        "{first}"
    );
}

/// Why: the proxy variables are read as the client it replaces read them, and a proxy's
/// password is in no error.
#[test]
fn the_environment_names_the_proxy() {
    let of = |vars: &[(&str, &str)], host: &str, https: bool| {
        let held: std::collections::HashMap<&str, &str> = vars.iter().copied().collect();
        proxy_for(host, https, &|n| held.get(n).map(|v| v.to_string()))
    };
    let at = |vars: &[(&str, &str)], host: &str, https: bool| {
        of(vars, host, https)
            .unwrap()
            .map(|p| (p.host, p.port, p.authorization))
    };
    let p = |h: &str, port, a: Option<&str>| Some((h.to_string(), port, a.map(str::to_string)));
    let vars = [
        ("HTTPS_PROXY", "http://u:p%40@proxy:3128/"),
        ("http_proxy", "plain"),
    ];
    assert_eq!(
        at(&vars, "s3.example", true),
        p("proxy", 3128, Some("Basic dTpwQA=="))
    );
    assert_eq!(at(&vars, "s3.example", false), p("plain", 80, None));
    assert_eq!(
        at(&[("ALL_PROXY", "[::1]:8")], "a", true),
        p("::1", 8, None)
    );
    assert_eq!(at(&[("ALL_PROXY", "[::1]")], "a", true), p("::1", 80, None));
    assert_eq!(at(&[("HTTPS_PROXY", "")], "a", true), None);
    for bad in [
        "https://proxy",
        "socks5://proxy",
        "http://",
        "http://h:x",
        "http://u:secret@h/p",
    ] {
        let why = of(&[("HTTPS_PROXY", bad)], "a", true).unwrap_err();
        assert!(!why.contains("secret"), "{why}");
    }
    let no = "localhost, .internal ,example.com,10.0.0.0/8,192.168.1.1,fd00::/8,::2";
    let vars = [("HTTPS_PROXY", "proxy"), ("NO_PROXY", no)];
    for host in [
        "localhost",
        "a.internal",
        "internal",
        "A.Example.com",
        "10.2.3.4",
        "192.168.1.1",
        "[fd00::1]",
        "::2",
    ] {
        assert_eq!(at(&vars, host, true), None, "{host}");
    }
    for host in [
        "badexample.com",
        "11.0.0.1",
        "192.168.1.2",
        "fe80::1",
        "other",
    ] {
        assert!(at(&vars, host, true).is_some(), "{host}");
    }
    let all = [("HTTPS_PROXY", "proxy"), ("no_proxy", "*")];
    assert_eq!(at(&all, "a", true), None);
    for (plain, coded) in [
        ("", ""),
        ("f", "Zg=="),
        ("fo", "Zm8="),
        ("foo", "Zm9v"),
        ("foobar", "Zm9vYmFy"),
    ] {
        assert_eq!(base64(plain.as_bytes()), coded);
    }
}

/// Why ("a PUT is answered only once stored"): a connection the endpoint closed, or sent more
/// on, is not used again, whatever the task did before (tokio answers "not ready" to a task
/// that has used its turn up, whatever the socket holds).
#[tokio::test]
async fn a_connection_that_ended_is_seen_to_have_after_any_amount_of_work() {
    let more = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhiHTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nno";
    for n in 100..=130 {
        let server = Server::start(None, vec![Answer::Say(OK), Answer::Say(OK)]).await;
        let c = Client::new(endpoint(server.port)).unwrap();
        assert_eq!(call(&c, "GET", b"").await, Ok((200, "hi".into())));
        // (the second answer comes, unasked, after the first was taken)
        let stray = &more[OK.len()..];
        server.push(stray).await;
        for _ in 0..n {
            tokio::task::coop::consume_budget().await;
        }
        assert_eq!(call(&c, "PUT", b"x").await, Ok((200, "hi".into())), "{n}");
        let conns: Vec<usize> = server.seen().iter().map(|s| s.0).collect();
        assert_eq!(conns, [0, 1], "{n}");
    }
}

/// An endpoint that answers `say` once it has read 16 bytes, then reads no more and keeps the
/// connection open.
async fn early(say: &'static str) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut held = vec![];
        loop {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let mut b = [0; 16];
            tcp.read_exact(&mut b).await.unwrap();
            tcp.write_all(say.as_bytes()).await.unwrap();
            held.push(tcp);
        }
    });
    port
}

/// Why: a store that refuses a PUT may stop reading it and keep the connection: its answer is
/// what happened. One that says "stored" before it had the bytes has stored nothing we know of.
#[tokio::test]
async fn an_answer_before_the_body_is_sent_is_heard_and_is_never_a_success() {
    let body = vec![0; 32 << 20];
    let port = early("HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\n\r\nno").await;
    let c = Client::new(endpoint(port)).unwrap();
    for _ in 0..2 {
        // (the connection it came on holds half a request: not used again)
        assert_eq!(call(&c, "PUT", &body).await, Ok((403, "no".into())));
    }
    let c = Client::new(endpoint(early(OK).await)).unwrap();
    let got = call(&c, "PUT", &body).await;
    assert!(matches!(got, Err(Fail::Unknown(_))), "{got:?}");
}

/// Why: a node behind an endpoint of several addresses reaches it while one of them answers,
/// as the client it replaces did.
#[tokio::test(start_paused = true)]
async fn an_address_that_does_not_answer_does_not_keep_the_others_waiting() {
    let at = |n: u8| std::net::SocketAddr::from(([10, 0, 0, n], 1));
    let connect = |a: std::net::SocketAddr| async move {
        match a.ip() == at(1).ip() {
            true => std::future::pending().await,
            false => match a.ip() == at(2).ip() {
                true => Err(std::io::Error::other("refused")),
                false => Ok(a),
            },
        }
    };
    let got = tokio::time::timeout(
        Duration::from_secs(2),
        race(vec![at(1), at(2), at(3)], connect),
    );
    assert_eq!(got.await.expect("in time").unwrap(), at(3));
    assert!(race(vec![at(2)], connect).await.is_err());
    assert!(race(vec![], connect).await.is_err());
}

/// Why: `Connection: close` may come in a list or a second header; a PUT written to a
/// connection that then closes is an outcome not known.
#[test]
fn a_close_is_seen_wherever_it_is_said() {
    let kept = |headers: &str| {
        let text = format!("HTTP/1.1 200 OK\r\n{headers}\r\n");
        parse_head(text.as_bytes()).unwrap().kept()
    };
    assert!(kept("") && kept("Connection: keep-alive\r\n"));
    for close in [
        "Connection: keep-alive, Close\r\n",
        "Connection: keep-alive\r\nConnection: close\r\n",
    ] {
        assert!(!kept(close), "{close:?}");
    }
    // (a bare line feed hides a header from one reader and not another)
    assert_eq!(
        parse_head(b"HTTP/1.1 200 OK\nContent-Length: 5\r\nContent-Length: 0\r\n\r\n"),
        None
    );
    let latin = parse_head(b"HTTP/1.1 200 OK\r\nx-a: \xe9\r\n\r\n").expect("a value of any bytes");
    assert_eq!(latin.header("x-a"), Some("\u{fffd}"));
    assert_eq!(parse_chunk_size(b"5  "), Some(5));
}

/// Why: a connection is kept for less long than the endpoint keeps it, and a body that stops
/// coming ends the call.
#[tokio::test]
async fn an_idle_connection_and_a_stalled_body_are_given_up() {
    let half = "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nhi";
    let server = Server::start(
        None,
        vec![Answer::Say(OK), Answer::Say(OK), Answer::Say(half)],
    )
    .await;
    let mut at = endpoint(server.port);
    at.attempt = Duration::from_millis(200);
    let c = Client::new(at).unwrap();
    call(&c, "GET", b"").await.unwrap();
    tokio::time::pause();
    tokio::time::advance(IDLE + Duration::from_secs(1)).await;
    tokio::time::resume();
    call(&c, "GET", b"").await.unwrap();
    let got = call(&c, "GET", b"").await;
    assert!(matches!(got, Err(Fail::Unknown(_))), "{got:?}");
    let conns: Vec<usize> = server.seen().iter().map(|s| s.0).collect();
    assert_eq!(conns, [0, 1, 1]);
}

/// Why: an endpoint or a proxy that says nothing while the connection is made ends the call,
/// with nothing sent; bytes a proxy sends past its answer are not the endpoint's.
#[tokio::test]
async fn a_connection_that_is_never_made_is_not_sent() {
    let server = Server::start(None, vec![]).await;
    let mut at = endpoint(server.port);
    at.tls = Some(tls_with(certificates().0).unwrap());
    at.connect = Duration::from_millis(200);
    let got = call(&Client::new(at.clone()).unwrap(), "PUT", b"x").await;
    assert!(
        matches!(got, Err(Fail::Unsent { again: true, .. })),
        "{got:?}"
    );
    for (say, again) in [
        ("HTTP/1.1 200 OK\r\n\r\nstray", true),
        ("HTTP/1.1 429 Too Many Requests\r\n\r\n", true),
        ("HTTP/1.1 408 Request Timeout\r\n\r\n", true),
        ("HTTP/1.1 403 Forbidden\r\n\r\n", false),
    ] {
        let (port, _) = proxy(say).await;
        at.proxy = Some(Proxy {
            host: "127.0.0.1".into(),
            port,
            authorization: Some("Basic c2VjcmV0".into()),
        });
        let got = call(&Client::new(at.clone()).unwrap(), "PUT", b"x").await;
        let Err(Fail::Unsent { again: a, why }) = got else {
            panic!("{got:?}")
        };
        assert_eq!(a, again, "{say}: {why}");
        assert!(why.contains("the proxy"), "{why}");
        assert!(!why.contains("c2VjcmV0"), "{why}");
    }
}

/// Why: the proxy variables are read as the client it replaces read them, and a network that
/// cannot be read takes nothing with it.
#[test]
fn the_proxy_variables_are_read_as_before() {
    let of = |vars: &[(&str, &str)], host: &str| {
        let held: std::collections::HashMap<&str, &str> = vars.iter().copied().collect();
        proxy_for(host, true, &|n| held.get(n).map(|v| v.to_string())).unwrap()
    };
    let both = [("HTTPS_PROXY", "upper"), ("https_proxy", "lower")];
    assert_eq!(of(&both, "a").unwrap().host, "upper");
    let token = of(&[("HTTPS_PROXY", "http://token@p")], "a").unwrap();
    assert_eq!(token.authorization.as_deref(), Some("Basic dG9rZW46"));
    for bad in [
        "10.0.0.0/255.0.0.0",
        "10.0.0.0/",
        "10.0.0.0/8 x",
        "10.0.0.0/33",
    ] {
        let vars = [("HTTPS_PROXY", "p"), ("NO_PROXY", bad)];
        assert!(of(&vars, "52.1.2.3").is_some(), "{bad}");
    }
}

/// Why: the limits are where they say: a head, a body and a chunk of just the size allowed are
/// read, one byte more is not.
#[tokio::test]
async fn a_limit_is_the_last_size_that_is_taken() {
    let head = |n: usize| {
        let start = "HTTP/1.1 200 OK\r\nx: ";
        let all = format!("{start}{}\r\n\r\n", "a".repeat(n - start.len() - 4));
        Reader::new(Pieces(VecDeque::from([all.into_bytes()])))
    };
    assert_eq!(MAX_HEAD, 65536);
    assert!(head(MAX_HEAD).head().await.is_ok());
    assert!(head(MAX_HEAD + 1).head().await.is_err());
    for sizes in [None, Some(&[256usize][..])] {
        let all = response(&[7; 256], sizes, false);
        let got = read(Pieces(VecDeque::from([all.clone()])), 256).await;
        assert_eq!(got.expect("just the size").1.len(), 256);
        assert!(read(Pieces(VecDeque::from([all])), 255).await.is_err());
    }
    assert_eq!(parse_chunk_size(b"ffffffffffffffff"), Some(u64::MAX));
}

/// Why: a node's log names the endpoint and what became of the request.
#[test]
fn a_failure_and_an_endpoint_are_named() {
    let unsent = Fail::Unsent {
        why: "w".into(),
        again: true,
    };
    assert_eq!(unsent.to_string(), "not sent: w");
    let unknown = Fail::Unknown("w".into()).to_string();
    assert_eq!(unknown, "no answer (the outcome is not known): w");
    let mut at = endpoint(8);
    assert_eq!(
        format!("{:?}", Client::new(at.clone()).unwrap()),
        "127.0.0.1:8"
    );
    at.host = "::1".into();
    at.port = 80;
    at.proxy = Some(Proxy {
        host: "p".into(),
        port: 3,
        authorization: Some("Basic c2VjcmV0".into()),
    });
    assert_eq!(
        format!("{:?}", Client::new(at).unwrap()),
        "[::1] (through p:3)"
    );
}

/// Why: a PUT of an empty object says it is empty, a redirect answered early is heard, and no
/// more than `MAX_IDLE` connections are held for later.
#[tokio::test]
async fn an_empty_put_says_so_and_few_connections_are_kept() {
    let n = MAX_IDLE + 2;
    let server = Server::start(None, vec![Answer::Say(OK); 2 * n + 1]).await;
    let c = Client::new(endpoint(server.port)).unwrap();
    for _ in 0..2 {
        let open = futures::future::join_all((0..n).map(|_| c.send("GET", "/", &[], b""))).await;
        for r in open {
            r.unwrap().body(100).await.unwrap();
        }
    }
    let conns: std::collections::HashSet<usize> = server.seen().iter().map(|s| s.0).collect();
    assert_eq!(conns.len(), n + 2);
    call(&c, "PUT", b"").await.unwrap();
    let put = server.seen().pop().unwrap().1;
    assert!(put.contains("Content-Length: 0\r\n"), "{put}");

    let port = early("HTTP/1.1 300 Elsewhere\r\nContent-Length: 0\r\n\r\n").await;
    let c = Client::new(endpoint(port)).unwrap();
    assert_eq!(
        call(&c, "PUT", &vec![0; 32 << 20]).await,
        Ok((300, "".into()))
    );
}

/// A connection that fails.
struct Broken;

impl AsyncRead for Broken {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Err(std::io::Error::other("reset")))
    }
}

/// Why: what ends a read is in the node's log, and a chunk that runs past its size is no body.
#[tokio::test]
async fn a_broken_connection_and_a_long_chunk_say_so() {
    let got = Reader::new(Broken).head().await;
    assert_eq!(got.err().as_deref(), Some("reset"));
    let long = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nab\r\n0\r\n\r\n";
    let got = read(Pieces(VecDeque::from([long.to_vec()])), 9).await;
    assert_eq!(got.err().as_deref(), Some("a chunk longer than it said"));
    let size = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n100\r\n";
    let all = format!("{size}{}\r\n0\r\n\r\n", "a".repeat(256));
    let got = read(Pieces(VecDeque::from([all.into_bytes()])), 256).await;
    assert_eq!(got.expect("a chunk with no extension").1.len(), 256);
}

/// Why: a machine with no certificate roots cannot check a store's: it says so at once.
#[test]
fn no_certificate_roots_is_an_error() {
    let why = tls_from(vec![], "nothing there").unwrap_err();
    assert_eq!(why, "no certificate roots: nothing there");
}

/// Why: a tunnel to an IPv6 address names it in brackets.
#[tokio::test]
async fn a_tunnel_to_an_ipv6_address_brackets_it() {
    let (port, asked) = proxy("HTTP/1.1 403 Forbidden\r\n\r\n").await;
    let mut at = endpoint(8);
    at.host = "::1".into();
    at.tls = Some(tls_with(certificates().0).unwrap());
    at.proxy = Some(Proxy {
        host: "127.0.0.1".into(),
        port,
        authorization: None,
    });
    let got = call(&Client::new(at).unwrap(), "GET", b"").await;
    assert!(matches!(got, Err(Fail::Unsent { .. })), "{got:?}");
    let first = asked.lock().unwrap()[0].clone();
    assert!(first.starts_with("CONNECT [::1]:8 HTTP/1.1\r\n"), "{first}");
}

/// Why: a name with several addresses (a MinIO of several servers) is not every node's first
/// address: each connection starts at one drawn for it, and still tries them all.
#[test]
fn a_connection_starts_at_any_of_a_name_s_addresses_and_tries_them_all() {
    let all: Vec<std::net::SocketAddr> = (1..=5u16)
        .map(|p| std::net::SocketAddr::from(([127, 0, 0, 1], p)))
        .collect();
    let mut firsts = std::collections::BTreeSet::new();
    for _ in 0..200 {
        let mut got = rotated(all.clone(), drawn());
        firsts.insert(got[0]);
        got.sort();
        assert_eq!(got, all);
    }
    assert_eq!(firsts.len(), all.len());
    assert!(rotated(vec![], drawn()).is_empty());
}

/// Why: an answer there before the request was written answers something else, however soon
/// the request then goes out (here: all of it at once).
#[test]
fn an_answer_that_was_there_first_is_not_one_to_a_request_sent_whole() {
    let mut r = Reader::new(OK.as_bytes());
    let got = run(exchange(&mut r, &mut tokio::io::sink(), b"PUT", b"x"));
    assert_eq!(
        got.map(|(head, sent)| (head.status, sent)),
        Ok((200, false))
    );
}

/// Why: an operator reads which status a store answered even when its body cannot be read.
#[tokio::test]
async fn an_answer_whose_body_cannot_be_told_still_says_its_status() {
    let server = Server::start(
        None,
        vec![Answer::Say(
            "HTTP/1.1 503 x\r\nConnection: close\r\n\r\nbusy",
        )],
    )
    .await;
    let c = Client::new(endpoint(server.port)).unwrap();
    let got = call(&c, "GET", b"").await;
    assert!(
        matches!(&got, Err(Fail::Unknown(why)) if why.contains("503")),
        "{got:?}"
    );
}

/// Why: only the client says which host a request is for and how long it is.
#[tokio::test]
async fn a_request_that_could_go_elsewhere_is_not_sent() {
    let c = Client::new(endpoint(1)).unwrap();
    let requests: [(&str, &[(&str, &str)]); 3] = [
        ("@other/x", &[]),
        ("/x", &[("host", "other")]),
        ("/x", &[("Content-Length", "0")]),
    ];
    for (target, headers) in requests {
        let got = c.send("GET", target, headers, b"").await.map(|_| ());
        assert!(
            matches!(got, Err(Fail::Unsent { again: false, .. })),
            "{target} {headers:?}: {got:?}"
        );
    }
}

/// Why: a connection the endpoint has given up is not held open here for as long as newer
/// ones are in use.
#[tokio::test]
async fn an_expired_connection_under_a_fresh_one_is_closed() {
    let server = Server::start(None, vec![Answer::Say(OK); 4]).await;
    let c = Client::new(endpoint(server.port)).unwrap();
    let (a, b) = tokio::join!(call(&c, "GET", b""), call(&c, "GET", b""));
    a.and(b).unwrap();
    {
        let mut idle = c.idle.lock().unwrap();
        assert_eq!(idle.len(), 2);
        idle[0].1 -= IDLE;
    }
    call(&c, "GET", b"").await.unwrap();
    assert_eq!(c.idle.lock().unwrap().len(), 1);
}

/// Why: a bare line break in a chunk's extension hides the rest from one reader and not
/// another; an operator is told the variable they set.
#[test]
fn what_a_line_holds_and_what_a_variable_is_called_are_minded() {
    for line in [&b"5;a\nb"[..], b"5;a\rb", b"5\0"] {
        assert_eq!(parse_chunk_size(line), None, "{line:?}");
    }
    assert_eq!(parse_chunk_size(b"5;a=\"b\""), Some(5));
    let env = |name: &str| (name == "ALL_PROXY").then(|| "socks5://p:1".to_string());
    let e = proxy_for("s3.example", true, &env).unwrap_err();
    assert!(e.starts_with("ALL_PROXY:"), "{e}");
}
