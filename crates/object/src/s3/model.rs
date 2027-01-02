//! The S3 store against an S3 of the test's own, which keeps the objects, checks each
//! request's signature and fails where it is told to, against the memory store.

use super::*;
use crate::memory::InMemory;
use futures::TryStreamExt;
use proptest::prelude::*;
use std::collections::VecDeque;
use std::sync::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const KEY_ID: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const MODIFIED: &str = "Fri, 24 May 2013 00:00:00 GMT";
const LISTED: &str = "2013-05-24T00:00:00.000Z";

/// What the server does with the next request.
#[derive(Clone, Debug)]
enum Fault {
    /// Answers this error, having done nothing.
    Refuse(u16, &'static str),
    /// Does what was asked and answers this error.
    Failed(u16, &'static str),
    /// Closes with no answer, having done it or not.
    Cut { done: bool },
    /// The head and half of the body, then closes.
    Half,
    /// Does what was asked, answers its head with one byte more than its body, and sends no
    /// more: the rest of the answer never comes.
    Stall,
    /// `Half`, of an answer with no `ETag`.
    UntaggedHalf,
    /// Answers this, whatever was asked.
    Say(u16, Vec<(&'static str, String)>, String),
}

#[derive(Default)]
struct Fake {
    objects: BTreeMap<String, (Vec<u8>, String)>,
    written: u64,
    faults: VecDeque<Fault>,
    /// The requests seen: method and target.
    seen: Vec<(String, String)>,
    /// The session token of each request that had one.
    tokens: Vec<String>,
    /// The `Range` of each GET that had one.
    ranges: Vec<String>,
    /// The most a list's page holds; 0: 1000.
    page: usize,
}

#[derive(Clone)]
struct Server {
    fake: Arc<Mutex<Fake>>,
    port: u16,
}

struct Asked {
    method: String,
    path: String,
    query: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

struct Said {
    status: u16,
    headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
}

fn said(status: u16, body: impl Into<Vec<u8>>) -> Said {
    Said {
        status,
        headers: vec![],
        body: body.into(),
    }
}

fn error(status: u16, code: &str) -> Said {
    let doc =
        format!("<?xml version=\"1.0\"?><Error><Code>{code}</Code><Message>no</Message></Error>");
    said(status, doc)
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(&crate::path::percent_decode(b)).into_owned()
}

fn escaped(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

async fn read_request(c: &mut TcpStream) -> Option<(Asked, String)> {
    let mut b = vec![];
    let end = loop {
        if let Some(i) = b.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        if c.read_buf(&mut b).await.ok()? == 0 {
            return None;
        }
    };
    let head = String::from_utf8(b[..end].to_vec()).ok()?;
    let mut lines = head.split("\r\n");
    let mut line = lines.next()?.split(' ');
    let (method, target) = (line.next()?.to_string(), line.next()?.to_string());
    let headers: BTreeMap<String, String> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(n, v)| (n.to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    let length: usize = match headers.get("content-length") {
        Some(v) => v.parse().ok()?,
        None => 0,
    };
    while b.len() < end + length {
        if c.read_buf(&mut b).await.ok()? == 0 {
            return None;
        }
    }
    let (path, raw) = target.split_once('?').unwrap_or((&target, ""));
    let query = (raw.split('&').filter(|p| !p.is_empty()))
        .map(|p| p.split_once('=').unwrap_or((p, "")))
        // (a query's `+` is a space, as the library writes one)
        .map(|(n, v)| (n.replace('+', " "), v.replace('+', " ")))
        .map(|(n, v)| (text(n.as_bytes()), text(v.as_bytes())))
        .collect();
    let asked = Asked {
        method,
        path: path.to_string(),
        query,
        headers,
        body: b[end..end + length].to_vec(),
    };
    Some((asked, target.clone()))
}

/// Whether the request is signed as its `SignedHeaders` say, its body included.
fn signed(a: &Asked) -> bool {
    let Some(auth) = a.headers.get("authorization") else {
        return false;
    };
    let Some(names) = auth
        .split("SignedHeaders=")
        .nth(1)
        .and_then(|r| r.split(',').next())
    else {
        return false;
    };
    // (what S3 requires to be among the signed ones)
    let unsigned = (a.headers.keys())
        .filter(|n| *n == "host" || n.starts_with("x-amz-"))
        .any(|n| !names.split(';').any(|s| s == n));
    if unsigned {
        return false;
    }
    let headers: Vec<(&str, &str)> = names
        .split(';')
        .map(|n| (n, a.headers.get(n).map_or("", String::as_str)))
        .collect();
    let query: Vec<(&str, &str)> = (a.query.iter())
        .map(|(n, v)| (n.as_str(), v.as_str()))
        .collect();
    let (date, payload) = (&a.headers["x-amz-date"], &a.headers["x-amz-content-sha256"]);
    let request = sigv4::Request {
        method: &a.method,
        path: &a.path,
        query: &sigv4::query_string(&query),
        headers: &headers,
        payload_sha256: payload,
    };
    sigv4::authorization(&request, date, "us-east-1", "s3", KEY_ID, SECRET) == *auth
        && (payload == "UNSIGNED-PAYLOAD" || *payload == sigv4::sha256_hex(&a.body))
}

impl Fake {
    fn does(&mut self, a: &Asked) -> Said {
        // `/bucket` or `/bucket/key`
        let after = a.path.strip_prefix("/bucket").unwrap_or(&a.path);
        let key = text(after.strip_prefix('/').unwrap_or(after).as_bytes());
        match a.method.as_str() {
            "GET" if key.is_empty() => self.list(&a.query),
            "GET" | "HEAD" => {
                self.ranges.extend(a.headers.get("range").cloned());
                self.get(&key, a.headers.get("range"), a.headers.get("if-match"))
            }
            "PUT" => {
                let there = self.objects.get(&key).map(|o| o.1.clone());
                if a.headers.contains_key("if-none-match") && there.is_some() {
                    return error(412, "PreconditionFailed");
                }
                if let Some(tag) = a.headers.get("if-match") {
                    match &there {
                        None => return error(404, "NoSuchKey"),
                        Some(t) if t != tag => return error(412, "PreconditionFailed"),
                        Some(_) => {}
                    }
                }
                self.written += 1;
                let tag = format!("\"v{}\"", self.written);
                self.objects.insert(key, (a.body.clone(), tag.clone()));
                let mut s = said(200, "");
                s.headers.push(("ETag", tag));
                s
            }
            "DELETE" => {
                self.objects.remove(&key);
                said(204, "")
            }
            _ => error(405, "MethodNotAllowed"),
        }
    }

    fn get(&self, key: &str, range: Option<&String>, if_match: Option<&String>) -> Said {
        let Some((body, tag)) = self.objects.get(key) else {
            return error(404, "NoSuchKey");
        };
        if if_match.is_some_and(|t| t != tag) {
            return error(412, "PreconditionFailed");
        }
        let mut s = match range.and_then(|r| r.strip_prefix("bytes=")?.split_once('-')) {
            None => said(200, body.clone()),
            Some((a, b)) => {
                let n = body.len() as u64;
                let a: u64 = a.parse().unwrap_or(u64::MAX);
                let b: u64 = b.parse().unwrap_or(u64::MAX).min(n.saturating_sub(1));
                if a >= n {
                    return error(416, "InvalidRange");
                }
                let mut s = said(206, body[a as usize..=b as usize].to_vec());
                s.headers
                    .push(("Content-Range", format!("bytes {a}-{b}/{n}")));
                s
            }
        };
        s.headers.push(("ETag", tag.clone()));
        s.headers.push(("Last-Modified", MODIFIED.into()));
        s
    }

    fn list(&self, query: &BTreeMap<String, String>) -> Said {
        let get = |n: &str| query.get(n).map(String::as_str);
        let prefix = get("prefix").unwrap_or("");
        let after = get("continuation-token")
            .or(get("start-after"))
            .unwrap_or("");
        let most = if self.page == 0 { 1000 } else { self.page };
        let (mut out, mut held, mut last, mut cut) = (String::new(), 0, String::new(), false);
        let mut dirs: Vec<String> = vec![];
        for (key, (body, tag)) in &self.objects {
            if !key.starts_with(prefix) || key.as_str() <= after {
                continue;
            }
            let rest = &key[prefix.len()..];
            let dir = get("delimiter")
                .and_then(|_| rest.split_once('/'))
                .map(|(d, _)| format!("{prefix}{d}/"));
            if let Some(d) = &dir
                && (dirs.contains(d) || after.starts_with(d.as_str()))
            {
                continue;
            }
            if held == most {
                cut = true;
                break;
            }
            held += 1;
            match dir {
                Some(d) => {
                    out.push_str(&format!(
                        "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                        escaped(&d)
                    ));
                    // (the token of a page that ends on a directory is past all under it)
                    last = format!("{d}\u{10ffff}");
                    dirs.push(d);
                }
                None => {
                    out.push_str(&format!(
                        "<Contents><Key>{}</Key><LastModified>{LISTED}</LastModified><ETag>{}\
                         </ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                        escaped(key),
                        escaped(tag),
                        body.len()
                    ));
                    last = key.clone();
                }
            }
        }
        let next = match cut {
            true => format!(
                "<NextContinuationToken>{}</NextContinuationToken>",
                escaped(&last)
            ),
            false => String::new(),
        };
        said(
            200,
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult \
                 xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>bucket</Name>\
                 <Prefix>{}</Prefix><KeyCount>{held}</KeyCount><IsTruncated>{cut}</IsTruncated>\
                 {out}{next}</ListBucketResult>",
                escaped(prefix)
            ),
        )
    }
}

async fn serve(fake: Arc<Mutex<Fake>>, mut c: TcpStream) {
    while let Some((asked, target)) = read_request(&mut c).await {
        let mut stall = false;
        let (said, half) = {
            let mut f = fake.lock().unwrap();
            f.seen.push((asked.method.clone(), target));
            f.tokens
                .extend(asked.headers.get("x-amz-security-token").cloned());
            if !signed(&asked) {
                (error(403, "SignatureDoesNotMatch"), false)
            } else {
                match f.faults.pop_front() {
                    None => (f.does(&asked), false),
                    Some(Fault::Refuse(status, code)) => (error(status, code), false),
                    Some(Fault::Failed(status, code)) => {
                        f.does(&asked);
                        (error(status, code), false)
                    }
                    Some(Fault::Cut { done }) => {
                        if done {
                            f.does(&asked);
                        }
                        return;
                    }
                    Some(Fault::Half) => (f.does(&asked), true),
                    Some(Fault::Stall) => {
                        stall = true;
                        (f.does(&asked), false)
                    }
                    Some(Fault::UntaggedHalf) => {
                        let mut said = f.does(&asked);
                        said.headers.retain(|(n, _)| *n != "ETag");
                        (said, true)
                    }
                    Some(Fault::Say(status, headers, body)) => (
                        Said {
                            status,
                            headers,
                            body: body.into_bytes(),
                        },
                        false,
                    ),
                }
            }
        };
        let mut out = format!("HTTP/1.1 {} X\r\n", said.status);
        for (n, v) in &said.headers {
            out.push_str(&format!("{n}: {v}\r\n"));
        }
        if said.status != 204 {
            let length = said.body.len() + usize::from(stall);
            out.push_str(&format!("Content-Length: {length}\r\n"));
        }
        out.push_str("\r\n");
        let mut out = out.into_bytes();
        let body = if half {
            said.body.len() / 2
        } else {
            said.body.len()
        };
        out.extend_from_slice(&said.body[..body]);
        if c.write_all(&out).await.is_err() || half {
            return;
        }
        if stall {
            tokio::time::sleep(Duration::from_secs(120)).await;
            return;
        }
    }
}

impl Server {
    async fn start() -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let fake: Arc<Mutex<Fake>> = Default::default();
        let kept = fake.clone();
        tokio::spawn(async move {
            while let Ok((c, _)) = listener.accept().await {
                tokio::spawn(serve(kept.clone(), c));
            }
        });
        Server { fake, port }
    }

    fn options(&self) -> BTreeMap<String, String> {
        [
            ("aws_endpoint", format!("http://127.0.0.1:{}", self.port)),
            ("aws_allow_http", "true".into()),
            ("aws_access_key_id", KEY_ID.into()),
            ("aws_secret_access_key", SECRET.into()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect()
    }

    /// Our store on this server, one that waits next to nothing between attempts.
    fn store(&self) -> S3 {
        S3::open_with("bucket", [], &self.options(), &|_| None)
            .unwrap()
            .retrying(Retry {
                attempts: 4,
                budget: Duration::from_secs(20),
                first: Duration::from_millis(1),
                most: Duration::from_millis(2),
            })
    }

    fn fail(&self, faults: impl IntoIterator<Item = Fault>) {
        let mut f = self.fake.lock().unwrap();
        f.faults.extend(faults);
        f.seen.clear();
    }

    fn requests(&self) -> usize {
        self.fake.lock().unwrap().seen.len()
    }
}

fn path(s: &str) -> Path {
    Path::parse(s).unwrap()
}

fn kind<T>(r: &Result<T>) -> &'static str {
    match r {
        Ok(_) => "done",
        Err(Error::NotFound { .. }) => "not found",
        Err(Error::AlreadyExists { .. }) => "already there",
        Err(Error::Precondition { .. }) => "not that object",
        Err(_) => "failed",
    }
}

async fn put(store: &dyn ObjectStore, name: &str, body: &[u8], mode: PutMode) -> Result<PutResult> {
    let body = Bytes::copy_from_slice(body);
    store.put_opts(&path(name), body, PutOptions { mode }).await
}

#[derive(Clone, Debug)]
enum Op {
    Put(usize, Vec<u8>),
    Create(usize, Vec<u8>),
    /// Over the object as last read, or over one that has gone.
    Update(usize, Vec<u8>, bool),
    Get(usize),
    Range(usize, u64, u64),
    Delete(usize),
    List(usize, Option<usize>),
    Level(usize),
}

const NAMES: [&str; 7] = [
    "a",
    "a b+c=d&e",
    "d/one",
    "d/two",
    "d/e/three",
    "d-x",
    "\u{e9}<>\u{4e2d}",
];
const PREFIXES: [&str; 5] = ["", "d", "d/e", "none", "a"];

fn op() -> impl Strategy<Value = Op> {
    let name = 0..NAMES.len();
    let body = prop::collection::vec(any::<u8>(), 0..24);
    prop_oneof![
        (name.clone(), body.clone()).prop_map(|(n, b)| Op::Put(n, b)),
        (name.clone(), body.clone()).prop_map(|(n, b)| Op::Create(n, b)),
        (name.clone(), body, any::<bool>()).prop_map(|(n, b, s)| Op::Update(n, b, s)),
        name.clone().prop_map(Op::Get),
        (name.clone(), 0u64..30, 0u64..30).prop_map(|(n, a, b)| Op::Range(n, a, b)),
        name.clone().prop_map(Op::Delete),
        (0..PREFIXES.len(), prop::option::of(name)).prop_map(|(p, o)| Op::List(p, o)),
        (0..PREFIXES.len()).prop_map(Op::Level),
    ]
}

/// What an operation answered, as text two stores' answers are compared by.
async fn does(store: &dyn ObjectStore, op: &Op) -> String {
    let of = |m: &ObjectMeta| format!("{} {} {:?}", m.location, m.size, m.last_modified);
    let under = |p: usize| (!PREFIXES[p].is_empty()).then(|| path(PREFIXES[p]));
    match op {
        Op::Put(n, b) => kind(&put(store, NAMES[*n], b, PutMode::Overwrite).await).into(),
        Op::Create(n, b) => kind(&put(store, NAMES[*n], b, PutMode::Create).await).into(),
        Op::Update(n, b, stale) => {
            let now = match store.get(&path(NAMES[*n])).await {
                Ok(got) => got.meta.e_tag,
                Err(_) => Some("\"v0\"".into()),
            };
            let e_tag = if *stale { Some("\"v0\"".into()) } else { now };
            let over = UpdateVersion {
                e_tag,
                version: None,
            };
            kind(&put(store, NAMES[*n], b, PutMode::Update(over)).await).into()
        }
        Op::Get(n) => match store.get(&path(NAMES[*n])).await {
            Ok(got) => {
                let meta = format!("{} {:?}", of(&got.meta), got.meta.e_tag);
                format!("{meta} {:?}", got.bytes().await.unwrap())
            }
            e => kind(&e).into(),
        },
        Op::Range(n, a, b) => match store.get_range(&path(NAMES[*n]), *a..*b).await {
            Ok(b) => format!("{b:?}"),
            e => kind(&e).into(),
        },
        Op::Delete(n) => kind(&store.delete(&path(NAMES[*n])).await).into(),
        Op::List(p, after) => {
            let prefix = under(*p);
            let all = match after {
                Some(o) => store.list_with_offset(prefix.as_ref(), &path(NAMES[*o])),
                None => store.list(prefix.as_ref()),
            };
            match all.try_collect::<Vec<ObjectMeta>>().await {
                Ok(all) => all.iter().map(of).collect::<Vec<_>>().join("; "),
                e => kind(&e).into(),
            }
        }
        Op::Level(p) => match store.list_with_delimiter(under(*p).as_ref()).await {
            Ok(level) => {
                let objects: Vec<_> = level.objects.iter().map(of).collect();
                format!("{:?} {objects:?}", level.common_prefixes)
            }
            e => kind(&e).into(),
        },
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// Why: whatever a store loses or refuses on the way, an answer is never wrong: done is
    /// done, "already there" is another's object, and a write that failed left the object as it
    /// was or as it was to be. An error may be either.
    #[test]
    fn an_answer_is_true_whatever_fails(
        ops in prop::collection::vec((op(), prop::collection::vec(fault(), 0..3)), 1..16),
    ) {
        runtime().block_on(async {
            let server = Server::start().await;
            let store = server.store();
            let model = InMemory::new();
            for (op, faults) in ops {
                server.fail(faults);
                let got = does(&store, &op).await;
                server.fake.lock().unwrap().faults.clear();
                // the write this was, and whether it was to leave what `Create` would not
                let wrote = match &op {
                    Op::Put(n, b) | Op::Create(n, b) | Op::Update(n, b, _) => {
                        Some((NAMES[*n], Some(b.clone())))
                    }
                    Op::Delete(n) => Some((NAMES[*n], None)),
                    _ => None,
                };
                if let Some((name, to_be)) = wrote {
                    let was = held(&model, name).await;
                    let is = held(&store, name).await;
                    match got.as_str() {
                        "failed" => prop_assert!(is == was || is == to_be, "{:?}", op),
                        "done" => prop_assert_eq!(&is, &to_be, "{:?}", op),
                        // refused: nothing changed
                        _ => prop_assert_eq!(&is, &was, "{:?}", op),
                    }
                    match &op {
                        Op::Create(..) if got != "failed" => {
                            prop_assert_eq!(got == "already there", was.is_some(), "{:?}", op);
                        }
                        Op::Update(_, _, true) => prop_assert_ne!(got, "done", "{:?}", op),
                        _ => {}
                    }
                    // the reference follows what the store now holds
                    match is {
                        Some(b) => drop(put(&model, name, &b, PutMode::Overwrite).await),
                        None => drop(model.delete(&path(name)).await),
                    }
                    continue;
                }
                if got == "failed" {
                    continue;
                }
                let want = does(&model, &op).await;
                match &op {
                    // (the memory store's ETag and dates are its own)
                    Op::Get(..) if want != "not found" => {
                        let tail = |s: &str| s.rsplit_once(" b\"").map(|x| x.1.to_string());
                        prop_assert_eq!(tail(&got), tail(&want), "{:?}", op);
                    }
                    Op::List(..) | Op::Level(..) => {
                        prop_assert_eq!(undated(&got), undated(&want), "{:?}", op);
                    }
                    _ => prop_assert_eq!(got, want, "{:?}", op),
                }
            }
            Ok(())
        })?;
    }
}

/// The bytes `name` holds.
async fn held(store: &dyn ObjectStore, name: &str) -> Option<Vec<u8>> {
    match store.get(&path(name)).await {
        Ok(got) => Some(got.bytes().await.unwrap().to_vec()),
        Err(Error::NotFound { .. }) => None,
        Err(e) => panic!("{e}"),
    }
}

/// A list without its objects' dates, which are each store's own.
fn undated(listed: &str) -> String {
    let mut out = String::new();
    let mut rest = listed;
    while let Some((before, after)) = rest.split_once("Time(") {
        out.push_str(before);
        rest = after.split_once(')').map_or("", |x| x.1);
    }
    out + rest
}

fn fault() -> impl Strategy<Value = Fault> {
    // after it was done, or not: the answers that do not say which
    let either = prop_oneof![
        Just((500, "InternalError")),
        Just((503, "ServiceUnavailable")),
        Just((400, "RequestTimeout")),
        Just((502, "")),
        Just((504, "")),
        Just((408, "")),
    ];
    // before, by what S3 says of them
    let before = prop_oneof![
        Just((503, "SlowDown")),
        Just((409, "ConditionalRequestConflict")),
        Just((429, "TooManyRequests")),
    ];
    // and after, as some stores (older MinIO releases) answered a write they had done
    let busy = prop_oneof![Just((503, "SlowDown")), Just((429, "TooManyRequests"))];
    prop_oneof![
        either.clone().prop_map(|(s, c)| Fault::Failed(s, c)),
        either.prop_map(|(s, c)| Fault::Refuse(s, c)),
        before.prop_map(|(s, c)| Fault::Refuse(s, c)),
        busy.prop_map(|(s, c)| Fault::Failed(s, c)),
        any::<bool>().prop_map(|done| Fault::Cut { done }),
        Just(Fault::Half),
    ]
}

/// The faults that pass: a request that may be repeated is, and succeeds.
fn passing() -> Vec<Fault> {
    vec![
        Fault::Refuse(503, "SlowDown"),
        Fault::Refuse(500, "InternalError"),
        Fault::Refuse(502, ""),
        Fault::Refuse(504, ""),
        Fault::Refuse(408, ""),
        Fault::Refuse(429, ""),
        Fault::Refuse(400, "RequestTimeout"),
        Fault::Cut { done: false },
    ]
}

/// Why: a busy or failing moment of the store must not fail what a repeat does no harm to.
#[tokio::test]
async fn what_is_the_same_done_twice_is_tried_again() {
    let server = Server::start().await;
    let store = server.store();
    put(&store, "a", b"body", PutMode::Overwrite).await.unwrap();
    for fault in passing() {
        for op in [
            Op::Put(0, b"body".to_vec()),
            Op::Get(0),
            Op::Range(0, 1, 3),
            Op::List(0, None),
            Op::Level(0),
            Op::Delete(3),
        ] {
            server.fail([fault.clone()]);
            let got = does(&store, &op).await;
            assert_ne!(got, "failed", "{fault:?} {op:?}");
            assert_eq!(server.requests(), 2, "{fault:?} {op:?}");
        }
    }
    // and not for ever
    server.fail(std::iter::repeat_n(Fault::Refuse(503, "SlowDown"), 9));
    let e = store.get(&path("a")).await.err().unwrap();
    assert!(e.to_string().contains("503 SlowDown"), "{e}");
    assert_eq!(server.requests(), 4);
}

/// Why: a create-only PUT done twice meets itself and says the object is another's
/// (model `S3Put`, rules `once`, `slow_down`, `conflict`).
#[tokio::test]
async fn a_conditional_put_is_sent_again_only_if_nothing_was_done() {
    let server = Server::start().await;
    let store = server.store();
    let nothing_done = [
        Fault::Refuse(503, "SlowDown"),
        Fault::Refuse(429, ""),
        Fault::Refuse(409, "ConditionalRequestConflict"),
    ];
    for (i, fault) in nothing_done.into_iter().enumerate() {
        server.fail([fault.clone()]);
        let done = put(&store, &format!("n{i}"), b"mine", PutMode::Create).await;
        done.unwrap_or_else(|e| panic!("{fault:?}: {e}"));
        assert_eq!(server.requests(), 2, "{fault:?}");
    }
    let not_known = [
        Fault::Cut { done: true },
        Fault::Cut { done: false },
        Fault::Failed(500, "InternalError"),
        Fault::Failed(502, ""),
        Fault::Failed(503, "ServiceUnavailable"),
        Fault::Failed(504, ""),
        Fault::Failed(408, ""),
        Fault::Failed(400, "RequestTimeout"),
    ];
    for (i, fault) in not_known.into_iter().enumerate() {
        server.fail([fault.clone()]);
        let e = put(&store, &format!("u{i}"), b"mine", PutMode::Create).await;
        let e = e.expect_err("an outcome not known is no success");
        assert!(matches!(e, Error::Generic { .. }), "{fault:?}: {e}");
        assert!(e.to_string().contains("not known"), "{fault:?}: {e}");
        assert_eq!(server.requests(), 1, "{fault:?}");
    }
    // a conflict that does not pass is no "already there"
    server.fail(std::iter::repeat_n(
        Fault::Refuse(409, "ConditionalRequestConflict"),
        9,
    ));
    let e = put(&store, "c", b"mine", PutMode::Create).await;
    assert_eq!(kind(&e), "failed");
}

/// Why: the node drops its copy of the bytes on a PUT's answer ("Ack means durable"): only a
/// store's own 200 says stored.
#[tokio::test]
async fn only_a_200_with_an_etag_says_stored() {
    let server = Server::start().await;
    let store = server.store();
    let tag = vec![("ETag", "\"x\"".to_string())];
    for say in [
        Fault::Say(200, vec![], String::new()),
        Fault::Say(200, vec![("ETag", String::new())], String::new()),
        Fault::Say(202, tag.clone(), String::new()),
        Fault::Say(204, tag.clone(), String::new()),
        Fault::Say(301, tag.clone(), String::new()),
    ] {
        for mode in [PutMode::Overwrite, PutMode::Create] {
            server.fail([say.clone()]);
            let done = put(&store, "a", b"x", mode).await;
            assert_eq!(kind(&done), "failed", "{say:?}");
        }
    }
    // a GET is answered 200 and nothing else, a ranged one 206 with what was asked
    put(&store, "a", b"0123456789", PutMode::Overwrite)
        .await
        .unwrap();
    server.fail([Fault::Say(203, tag.clone(), "x".into())]);
    assert_eq!(kind(&store.get(&path("a")).await), "failed");
    let meta = |range: &str| {
        let mut h = tag.clone();
        h.push(("Content-Range", range.to_string()));
        h
    };
    for say in [
        Fault::Say(200, tag.clone(), "0123456789".into()),
        Fault::Say(206, tag.clone(), "23".into()),
        Fault::Say(206, meta("bytes 0-1/10"), "01".into()),
        Fault::Say(206, meta("bytes 2-4/10"), "234".into()),
        Fault::Say(206, meta("bytes 2-3/*"), "23".into()),
        Fault::Say(206, meta("items 2-3/10"), "23".into()),
        Fault::Say(200, meta("bytes 2-3/10"), "23".into()),
    ] {
        server.fail([say.clone()]);
        let got = store.get_range(&path("a"), 2..4).await;
        assert_eq!(kind(&got), "failed", "{say:?}");
    }
    // a body that is not the range's length, however often it is asked
    server.fail(std::iter::repeat_n(
        Fault::Say(206, meta("bytes 2-3/10"), "2".into()),
        4,
    ));
    assert_eq!(kind(&store.get_range(&path("a"), 2..4).await), "failed");
    server.fail([]);
    assert_eq!(
        &store.get_range(&path("a"), 8..20).await.unwrap()[..],
        b"89"
    );
    assert_eq!(kind(&store.get_range(&path("a"), 10..20).await), "failed");
    server.fail([]);
    assert_eq!(kind(&store.get_range(&path("a"), 3..3).await), "failed");
    assert_eq!(server.requests(), 0);
}

/// Why: a body cut on the way is asked for again, and is the same object's or an error.
#[tokio::test]
async fn a_body_cut_short_is_read_again_from_the_same_object() {
    let server = Server::start().await;
    let store = server.store();
    put(&store, "a", b"0123456789", PutMode::Overwrite)
        .await
        .unwrap();
    server.fail([Fault::Half]);
    assert_eq!(
        &store.get_range(&path("a"), 2..8).await.unwrap()[..],
        b"234567"
    );
    assert_eq!(server.requests(), 2);
    server.fail([Fault::Half]);
    let got = store.get(&path("a")).await.unwrap();
    assert_eq!(&got.bytes().await.unwrap()[..], b"0123456789");
    assert_eq!(server.requests(), 2);
    // replaced meanwhile: not the object the answer described
    server.fail([Fault::Half]);
    let got = store.get(&path("a")).await.unwrap();
    put(&store, "a", b"another!!!", PutMode::Overwrite)
        .await
        .unwrap();
    let e = got.bytes().await.unwrap_err();
    assert!(matches!(e, Error::Generic { .. }), "{e}");
    // a store that passes over `If-Match` answers with another object's bytes
    put(&store, "a", b"0123456789", PutMode::Overwrite)
        .await
        .unwrap();
    let other = vec![
        ("ETag", "\"other\"".to_string()),
        ("Content-Range", "bytes 5-9/10".to_string()),
    ];
    server.fail([Fault::Half, Fault::Say(206, other, "!!!!!".into())]);
    let got = store.get(&path("a")).await.unwrap();
    assert!(got.bytes().await.is_err());
}

/// Why: the read of a large object ends only as the whole of it or an error, however the
/// answers after a cut go wrong.
#[tokio::test]
async fn a_read_again_that_goes_wrong_ends_whole_or_in_an_error() {
    let server = Server::start().await;
    let store = server.store();
    let tag = put(&store, "a", b"0123456789", PutMode::Overwrite)
        .await
        .unwrap()
        .e_tag
        .unwrap();
    let rest = |range: &str, body: &str| {
        let headers = vec![("ETag", tag.clone()), ("Content-Range", range.to_string())];
        Fault::Say(206, headers, body.to_string())
    };
    // fewer bytes than were asked for, with nothing cut: the rest is asked for again
    server.fail([Fault::Half, rest("bytes 5-9/10", "56")]);
    let got = store.get(&path("a")).await.unwrap();
    assert_eq!(&got.bytes().await.unwrap()[..], b"0123456789");
    // another part than the one asked for
    server.fail([Fault::Half, rest("bytes 4-9/10", "456789")]);
    let got = store.get(&path("a")).await.unwrap();
    assert!(got.bytes().await.is_err());
    // cut as often as there are attempts
    server.fail(std::iter::repeat_n(Fault::Half, 4));
    let got = store.get(&path("a")).await.unwrap();
    assert!(got.bytes().await.is_err());
    assert_eq!(server.requests(), 4);
    // with no ETag there is no asking for the same object's rest
    server.fail([Fault::UntaggedHalf]);
    let got = store.get(&path("a")).await.unwrap();
    assert!(got.bytes().await.is_err());
    assert_eq!(server.requests(), 1);
}

/// Why: what was never sent is safe to send again, a conditional PUT too, and a request ends
/// within its time budget.
#[tokio::test]
async fn a_request_that_cannot_be_sent_is_tried_again_within_its_budget() {
    let gone = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap().port()
    };
    let server = Server::start().await;
    let mut options = server.options();
    options.insert("aws_endpoint".into(), format!("http://127.0.0.1:{gone}"));
    let store = S3::open("bucket", [], &options).unwrap().retrying(Retry {
        attempts: 3,
        budget: Duration::from_secs(20),
        first: Duration::from_millis(1),
        most: Duration::from_millis(2),
    });
    let e = put(&store, "a", b"x", PutMode::Create).await;
    let e = e.unwrap_err().to_string();
    assert!(e.contains("not sent") && !e.contains("not known"), "{e}");
    // no attempt that would end past the budget
    let store = server.store().retrying(Retry {
        attempts: 100,
        budget: Duration::from_millis(1),
        first: Duration::from_secs(5),
        most: Duration::from_secs(5),
    });
    server.fail([Fault::Refuse(503, "SlowDown")]);
    assert_eq!(kind(&store.get(&path("a")).await), "failed");
    assert_eq!(server.requests(), 1);
}

/// Why: a setting read as other than it says sends the node's data elsewhere.
#[test]
fn an_endpoint_is_read_or_refused() {
    let open = |more: (&str, &str)| {
        let o: BTreeMap<String, String> = [
            ("aws_access_key_id", KEY_ID),
            ("aws_secret_access_key", SECRET),
            more,
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        S3::open_with("bucket", [], &o, &|_| None)
    };
    let store = open(("aws_endpoint", "https://[::1]:9000")).unwrap();
    assert!(format!("{store:?}").contains("::1"), "{store:?}");
    assert!(open(("aws_endpoint", "https://[::1:9000")).is_err());
    // (a colon or a bracket outside brackets is no host's, over plain HTTP too, where no
    // certificate's name is checked)
    for bad in ["http://a:b:80", "http://a]:80"] {
        let o: BTreeMap<String, String> = [
            ("aws_access_key_id", KEY_ID),
            ("aws_secret_access_key", SECRET),
            ("aws_allow_http", "true"),
            ("aws_endpoint", bad),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let e = S3::open_with("bucket", [], &o, &|_| None)
            .map(|_| ())
            .unwrap_err();
        assert!(e.to_string().contains("not an endpoint"), "{bad}: {e}");
    }
    assert!(open(("aws_endpoint", "https://[::1]")).is_ok());
    assert!(open(("aws_endpoint", "https://a:b:443")).is_err());
    let store = open(("aws_region", "eu-west-1")).unwrap();
    for shown in [format!("{store:?}"), format!("{store}")] {
        assert!(shown.contains("s3.eu-west-1.amazonaws.com"), "{shown}");
    }
    assert!(open(("aws_virtual_hosted_style_request", "maybe")).is_err());
}

/// Why: a store that is struggling is given longer each time, never less than half the wait
/// nor more than it, and no attempt is given up on that fits the budget.
#[tokio::test(start_paused = true)]
#[allow(clippy::disallowed_methods)] // tokio's clock, which this test sets
async fn the_waits_double_to_a_limit() {
    let retry = Retry {
        attempts: 7,
        budget: Duration::from_secs(60),
        first: Duration::from_millis(100),
        most: Duration::from_millis(1000),
    };
    let mut attempts = Attempts {
        retry,
        began: tokio::time::Instant::now(),
        made: 0,
    };
    for full in [100, 200, 400, 800, 1000, 1000] {
        let before = tokio::time::Instant::now();
        assert!(attempts.again().await);
        let waited = before.elapsed().as_millis() as u64;
        // (the clock's grain is a millisecond)
        assert!(
            (full / 2..=full + 2).contains(&waited),
            "{waited} of {full}"
        );
    }
    assert!(!attempts.again().await);
    // a wait that ends as the budget does is within it
    let mut attempts = Attempts {
        retry: Retry {
            budget: Duration::ZERO,
            first: Duration::ZERO,
            ..retry
        },
        began: tokio::time::Instant::now(),
        made: 0,
    };
    assert!(attempts.again().await);
}

/// Why: a conditional PUT that was never sent is safe to send again, and is.
#[tokio::test]
#[allow(clippy::disallowed_methods)] // real time, over a real socket
async fn a_conditional_put_that_could_not_be_sent_is_tried_again() {
    let gone = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap().port()
    };
    let mut options = Server::start().await.options();
    options.insert("aws_endpoint".into(), format!("http://127.0.0.1:{gone}"));
    let store = S3::open_with("bucket", [], &options, &|_| None)
        .unwrap()
        .retrying(Retry {
            attempts: 3,
            budget: Duration::from_secs(20),
            first: Duration::from_millis(40),
            most: Duration::from_millis(80),
        });
    let began = std::time::Instant::now();
    assert!(put(&store, "a", b"x", PutMode::Create).await.is_err());
    // two waits, of at least half of 40 ms and of 80 ms
    assert!(began.elapsed() >= Duration::from_millis(60));
}

/// Why: an operator tells a read that failed from a write that may have happened.
#[tokio::test]
async fn a_read_that_fails_says_nothing_of_an_outcome() {
    let server = Server::start().await;
    let store = server.store();
    server.fail([Fault::Refuse(500, "InternalError"); 1]);
    server.fail(std::iter::repeat_n(Fault::Refuse(500, "InternalError"), 3));
    let e = store.get(&path("a")).await.err().unwrap().to_string();
    assert!(e.contains("500") && !e.contains("not known"), "{e}");
}

/// Why: a body or a list cut on the way is asked for again, as often as there are attempts
/// and no more, and only the bytes asked for are kept.
#[tokio::test]
async fn a_cut_answer_is_asked_for_again_as_often_as_there_are_attempts() {
    let server = Server::start().await;
    let store = server.store();
    let tag = put(&store, "d/a", b"0123456789", PutMode::Overwrite)
        .await
        .unwrap()
        .e_tag
        .unwrap();
    let listed: Vec<ObjectMeta> = store.list(None).try_collect().await.unwrap();
    assert_eq!(listed[0].e_tag.as_deref(), Some(tag.as_str()));
    server.fail([Fault::Half]);
    let listed = store.list_with_delimiter(None).await.unwrap();
    assert_eq!(listed.common_prefixes, [path("d")]);
    assert_eq!(server.requests(), 2);
    server.fail(std::iter::repeat_n(Fault::Half, 4));
    assert!(store.list_with_delimiter(None).await.is_err());
    assert_eq!(server.requests(), 4);
    // more bytes than the rest: none of them is taken
    let long = vec![
        ("ETag", tag.clone()),
        ("Content-Range", "bytes 5-9/10".to_string()),
    ];
    server.fail([Fault::Half, Fault::Say(206, long, "56789xx".into())]);
    let got = store.get(&path("d/a")).await.unwrap();
    assert_eq!(&got.bytes().await.unwrap()[..], b"0123456789");
    // cut before its first byte: the whole is asked for, not a part of it
    put(&store, "one", b"x", PutMode::Overwrite).await.unwrap();
    server.fake.lock().unwrap().ranges.clear();
    server.fail([Fault::Half]);
    let got = store.get(&path("one")).await.unwrap();
    assert_eq!(&got.bytes().await.unwrap()[..], b"x");
    assert!(server.fake.lock().unwrap().ranges.is_empty());
}

/// Why: a part taken for another would join the wrong bytes.
#[test]
fn a_content_range_that_is_no_range_is_refused() {
    assert_eq!(content_range("bytes 0-4/5"), Some((0, 4, 5)));
    for value in ["bytes 1-0/5", "bytes 0-5/5", "bytes +1-2/5", "bytes 1-2/"] {
        assert_eq!(content_range(value), None, "{value}");
    }
}

/// Why: an operator reads the error: one that says refused, or not sent, of a write an earlier
/// attempt may have done misleads.
#[tokio::test]
async fn a_write_says_when_an_earlier_attempt_may_have_done_it() {
    let server = Server::start().await;
    let store = server.store();
    for done in [true, false] {
        let faults = [Fault::Cut { done }, Fault::Refuse(403, "ExpiredToken")];
        server.fail(faults.clone());
        let e = put(&store, "a", b"x", PutMode::Overwrite).await;
        let e = e.unwrap_err().to_string();
        assert!(e.contains("not known"), "{e}");
        server.fail(faults);
        let e = store.delete(&path("a")).await.unwrap_err().to_string();
        assert!(e.contains("not known"), "{e}");
    }
    server.fail([Fault::Refuse(403, "AccessDenied")]);
    let e = put(&store, "a", b"x", PutMode::Overwrite).await;
    let e = e.unwrap_err().to_string();
    assert!(!e.contains("not known"), "{e}");
}

/// Why: an empty `If-Match` may be passed over, which makes the PUT unconditional, and
/// `DELETE /bucket/` is the bucket's own.
#[tokio::test]
async fn an_empty_etag_or_name_is_not_sent() {
    let server = Server::start().await;
    let store = server.store();
    server.fail([]);
    let over = PutMode::Update(crate::UpdateVersion {
        e_tag: Some(String::new()),
        version: None,
    });
    assert!(put(&store, "a", b"x", over).await.is_err());
    assert!(store.delete(&Path::default()).await.is_err());
    assert_eq!(server.requests(), 0);
}

/// Why: a session's credentials are refused without their token, and it must be signed.
#[tokio::test]
async fn a_session_token_is_sent_and_signed() {
    let server = Server::start().await;
    let mut options = server.options();
    options.insert("aws_session_token".into(), "the-token".into());
    let store = S3::open_with("bucket", [], &options, &|_| None).unwrap();
    put(&store, "a", b"x", PutMode::Create).await.unwrap();
    let tokens = server.fake.lock().unwrap().tokens.clone();
    assert_eq!(tokens, ["the-token"]);
}

/// Why: a large object over a slow link is cut again and again: what has arrived is kept and
/// the rest asked for, so the read ends.
#[tokio::test]
async fn a_cut_body_is_resumed_where_it_stopped() {
    let server = Server::start().await;
    let store = server.store();
    put(&store, "a", b"0123456789", PutMode::Overwrite)
        .await
        .unwrap();
    server.fail([Fault::Half, Fault::Half]);
    let got = store.get(&path("a")).await.unwrap();
    assert_eq!(&got.bytes().await.unwrap()[..], b"0123456789");
    let ranges = server.fake.lock().unwrap().ranges.clone();
    assert_eq!(ranges, ["bytes=5-9", "bytes=7-9"]);
}

/// Why: "not found" is what a node deletes or rebuilds on: only a store that has looked says
/// so, not a wrong endpoint or bucket.
#[tokio::test]
async fn only_no_such_key_is_not_found() {
    let server = Server::start().await;
    let store = server.store();
    assert_eq!(kind(&store.get(&path("a")).await), "not found");
    for code in ["NoSuchBucket", "", "NoSuchUpload"] {
        server.fail([Fault::Refuse(404, code)]);
        assert_eq!(kind(&store.get(&path("a")).await), "failed", "{code}");
    }
    server.fail([Fault::Say(404, vec![], "<html>not here</html>".into())]);
    assert_eq!(kind(&store.get(&path("a")).await), "failed");
    // what a store says is in the error, cut and printable
    let long = "x".repeat(10_000);
    server.fail([Fault::Say(
        403,
        vec![],
        format!("<Error><Code>AccessDenied</Code><Message>no&#10;{long}</Message></Error>"),
    )]);
    let e = store.get(&path("a")).await.err().unwrap().to_string();
    assert!(e.contains("403 AccessDenied no\\n"), "{e}");
    assert!(e.len() < 600 && !e.contains('\n'), "{e}");
}

/// A list's answer holding `inner`.
fn listing(inner: &str) -> Fault {
    let doc = format!("<ListBucketResult>{inner}</ListBucketResult>");
    Fault::Say(200, vec![], doc)
}

fn entry(key: &str) -> String {
    format!(
        "<Contents><Key>{key}</Key><LastModified>{LISTED}</LastModified><Size>0</Size></Contents>"
    )
}

/// Why: what is listed is what a node deletes or restores: a list that cannot be trusted is an
/// error, never a shorter list.
#[tokio::test]
async fn a_list_that_cannot_be_trusted_is_refused() {
    let server = Server::start().await;
    let store = server.store();
    let done = "<IsTruncated>false</IsTruncated>";
    let next = "<IsTruncated>true</IsTruncated><NextContinuationToken>t</NextContinuationToken>";
    let under = Some(path("d"));
    let all = async |prefix: Option<&Path>| -> Result<Vec<String>> {
        let all: Vec<ObjectMeta> = store.list(prefix).try_collect().await?;
        Ok(all.iter().map(|m| m.location.to_string()).collect())
    };
    // a directory marker is no object
    server.fail([listing(&format!("{done}{}{}", entry("d/"), entry("d/a")))]);
    assert_eq!(all(under.as_ref()).await.unwrap(), ["d/a"]);
    for inner in [
        entry("d/a"),
        format!("{done}{}", entry("e/a")),
        format!("{done}{}", entry("d//a")),
        format!("{done}<Contents><Key>d/a</Key><Size>0</Size></Contents>"),
        format!("<IsTruncated>true</IsTruncated>{}", entry("d/a")),
        format!("<IsTruncated>yes</IsTruncated>{}", entry("d/a")),
        // more to come, or not: it says both
        format!("{done}<NextContinuationToken>t</NextContinuationToken>"),
        format!("{done}<Contents></Contents>"),
        format!("{done}<Contents/>"),
        format!("{done}<CommonPrefixes><Prefix>d//</Prefix></CommonPrefixes>"),
    ] {
        server.fail([listing(&inner)]);
        assert!(all(under.as_ref()).await.is_err(), "{inner}");
    }
    server.fail([Fault::Say(200, vec![], "<Error/>".into())]);
    assert!(all(under.as_ref()).await.is_err());
    // the same page again and again
    server.fail([listing(next), listing(next), listing(next)]);
    assert!(all(None).await.is_err());
    assert_eq!(server.requests(), 2);
    server.fail([listing(next), listing(next)]);
    assert!(store.list_with_delimiter(None).await.is_err());
    // a key at or before the offset
    server.fail([listing(&format!("{done}{}", entry("d/a")))]);
    let after = store.list_with_offset(None, &path("d/a"));
    assert!(after.try_collect::<Vec<_>>().await.is_err());
}

/// Why: a setting the node does not act on (encryption, unsigned requests) must stop it at its
/// start, not be passed over; and no key is in any log.
#[test]
fn a_setting_that_is_not_taken_is_refused_and_no_key_is_shown() {
    let options = |more: &[(&str, &str)]| {
        let mut o: BTreeMap<String, String> = [
            ("aws_access_key_id", KEY_ID),
            ("aws_secret_access_key", SECRET),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        o.extend(more.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        o
    };
    let open = |env: &[(&str, &str)], o: &BTreeMap<String, String>| {
        let env = env.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        S3::open_with("bucket", env, o, &|_| None)
    };
    for name in [
        "AWS_SERVER_SIDE_ENCRYPTION",
        "AWS_SSE_KMS_KEY_ID",
        "AWS_SSE_CUSTOMER_KEY_BASE64",
        "AWS_SKIP_SIGNATURE",
        "AWS_UNSIGNED_PAYLOAD",
        "AWS_CHECKSUM_ALGORITHM",
        "AWS_REQUEST_PAYER",
        "AWS_CONDITIONAL_PUT",
        "AWS_PROXY_URL",
        "AWS_S3_EXPRESS",
        "AWS_TIMEOUT",
        "AWS_DEFAULT_CONTENT_TYPE",
        "AWS_DISABLE_SYSTEM_CERTIFICATES",
    ] {
        let value = if name.ends_with("CERTIFICATES") || name.ends_with("EXPRESS") {
            "true"
        } else {
            "x"
        };
        let e = open(&[(name, value)], &options(&[])).expect_err(name);
        assert!(e.to_string().to_uppercase().contains(name), "{e}");
    }
    // where to get credentials matters only to a node with none of its own: a pod of EKS or
    // ECS has these whatever its store is; without, one that cannot be used stops the start
    for (name, value, why) in [
        ("AWS_WEB_IDENTITY_TOKEN_FILE", "/t", "no aws_role_arn"),
        (
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            "x",
            "not an endpoint: x",
        ),
        (
            "AWS_METADATA_ENDPOINT",
            "ftp://x",
            "not an endpoint: ftp://x",
        ),
        (
            "AWS_IMDSV1_FALLBACK",
            "maybe",
            "aws_imdsv1_fallback: neither",
        ),
    ] {
        open(&[(name, value)], &options(&[])).expect(name);
        let e = open(&[(name, value)], &BTreeMap::new()).expect_err(name);
        assert!(e.to_string().contains(why), "{e}");
    }
    let half = open(&[("AWS_ACCESS_KEY_ID", KEY_ID)], &BTreeMap::new()).expect_err("half");
    assert!(
        half.to_string().contains("no aws_secret_access_key"),
        "{half}"
    );
    let half = open(&[("AWS_SECRET_ACCESS_KEY", SECRET)], &BTreeMap::new()).expect_err("half");
    assert!(half.to_string().contains("no aws_access_key_id"), "{half}");
    // (a task's endpoint by its path alone, as ECS names it, is taken as an option too)
    let mut relative = BTreeMap::new();
    relative.insert(
        "aws_container_credentials_relative_uri".to_string(),
        "/v2/credentials/x".to_string(),
    );
    open(&[], &relative).expect("a relative uri");
    // (with nothing said, the instance is asked, at the first request)
    open(
        &[("AWS_ROLE_ARN", "arn:aws:iam::1:role/r")],
        &BTreeMap::new(),
    )
    .unwrap();
    // one turned off is not acted on, and what this store does anyway may be asked for
    let off = [
        ("AWS_SKIP_SIGNATURE", "false"),
        ("AWS_S3_EXPRESS", "false"),
        ("AWS_DISABLE_SYSTEM_CERTIFICATES", "0"),
    ];
    open(&off, &options(&[])).unwrap();
    let done = [
        ("aws_disable_bulk_delete", "true"),
        ("aws_disable_tagging", "true"),
    ];
    open(&[], &options(&done)).unwrap();
    // what this store does anyway, and what is turned off, as an option too
    for (name, value) in [
        ("aws_conditional_put", "etag"),
        ("aws_http1_only", "true"),
        ("aws_copy_if_not_exists", "multipart"),
        ("aws_skip_signature", "false"),
    ] {
        open(&[], &options(&[(name, value)])).expect(name);
        open(&[(&name.to_uppercase(), value)], &options(&[])).expect(name);
    }
    for name in ["AWS_READ_TIMEOUT", "AWS_USER_AGENT"] {
        assert!(open(&[(name, "x")], &options(&[])).is_err(), "{name}");
    }
    for url in [
        "https://me:hunter2@host",
        "http://host/me:hunter2@x",
        "ftp://me:hunter2@host",
    ] {
        let e = open(&[], &options(&[("aws_endpoint", url)])).expect_err(url);
        assert!(!e.to_string().contains("hunter2"), "{e}");
    }
    assert!(open(&[], &options(&[("aws_disable_bulk_delete", "no!")])).is_err());
    // turned off or not, an option this store does not know is refused
    for (name, value) in [("aws_bogus", "false"), ("aws_skip_signature", "true")] {
        assert!(open(&[], &options(&[(name, value)])).is_err(), "{name}");
    }
    // half a pair of credentials is named as such, whatever else could give some
    let half: BTreeMap<String, String> =
        [("aws_access_key_id".to_string(), KEY_ID.to_string())].into();
    let e = open(&[("AWS_ROLE_ARN", "x")], &half).expect_err("no secret");
    assert!(e.to_string().contains("aws_secret_access_key"), "{e}");
    // another service's variables are not ours to judge
    let other = [
        ("AWS_EXECUTION_ENV", "x"),
        ("AWS_PROFILE", "p"),
        ("PATH", "/"),
    ];
    let store = open(&other, &options(&[])).unwrap();
    assert!(!format!("{store:?} {store}").contains(SECRET));
    assert!(format!("{store:?}").contains("https://s3.us-east-1.amazonaws.com/bucket"));
    assert!(open(&[], &options(&[("aws_skip_signatur", "x")])).is_err());
    // (no keys at all: the instance's, as the library's)
    assert!(open(&[], &BTreeMap::new()).is_ok());
    let endpoints = [
        ("AWS_ENDPOINT", "https://generic.example"),
        ("AWS_ENDPOINT_URL_S3", "https://s3.example:9000/base/"),
    ];
    let store = open(&endpoints, &options(&[])).unwrap();
    assert!(
        format!("{store:?}").contains("https://s3.example:9000/base/bucket"),
        "{store:?}"
    );
    let region = [("AWS_DEFAULT_REGION", "eu-west-1")];
    let style = options(&[("aws_virtual_hosted_style_request", "true")]);
    let store = open(&region, &style).unwrap();
    assert!(
        format!("{store:?}").contains("https://bucket.s3.eu-west-1.amazonaws.com"),
        "{store:?}"
    );
    for bad in [
        ("aws_endpoint", "http://s3.example"),
        ("aws_endpoint", "ftp://s3.example"),
        ("aws_endpoint", "https://u:p@s3.example"),
        ("aws_endpoint", "https://s3.example:port"),
        ("aws_endpoint", "https://s3.example/?x"),
        ("aws_allow_http", "perhaps"),
    ] {
        assert!(open(&[], &options(&[bad])).is_err(), "{bad:?}");
    }
}

proptest! {
    /// Why: a ranged GET's answer is checked by its `Content-Range`: read over bytes (for the
    /// Kani proof), it reads what `str::parse` read, and refuses what it refused.
    #[test]
    fn a_content_range_reads_as_the_parser_did(
        text in prop_oneof!["bytes [0-9/-]{0,26}", "bytes [0-9]{1,21}-[0-9]{1,21}/[0-9]{1,21}", ".{0,12}"],
    ) {
        let parser = |value: &str| -> Option<(u64, u64, u64)> {
            let digits = |s: &str| {
                let all = !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
                all.then(|| s.parse::<u64>().ok())?
            };
            let (range, length) = value.strip_prefix("bytes ")?.split_once('/')?;
            let (first, last) = range.split_once('-')?;
            let (first, last, length) = (digits(first)?, digits(last)?, digits(length)?);
            (first <= last && last < length).then_some((first, last, length))
        };
        prop_assert_eq!(content_range(&text), parser(&text), "{:?}", text);
    }
}

/// Why: a PUT answered 200 with its ETag is stored, whatever the rest of the answer does: the
/// node's ack waits for no body that carries nothing.
#[tokio::test]
#[allow(clippy::disallowed_methods)] // the wall clock the ack waits by
async fn a_put_is_answered_once_its_head_says_stored() {
    let server = Server::start().await;
    let store = server.store();
    server.fail([Fault::Stall]);
    let began = std::time::Instant::now();
    let done = put(&store, "a", b"mine", PutMode::Create).await.unwrap();
    assert!(
        began.elapsed() < Duration::from_secs(5),
        "{:?}",
        began.elapsed()
    );
    assert!(done.e_tag.is_some());
    assert_eq!(held(&store, "a").await.as_deref(), Some(&b"mine"[..]));
}

/// Why: a store that did a conditional PUT and answered that it was busy is asked again; the
/// second answer, "taken" or "not the one named", is of our own write, which is read back: a
/// node that took it for another's would fail a pass whose object is stored.
#[tokio::test]
async fn a_conditional_put_done_and_answered_busy_is_read_back() {
    let server = Server::start().await;
    let store = server.store();
    for (i, busy) in [Fault::Failed(503, "SlowDown"), Fault::Failed(429, "")]
        .into_iter()
        .enumerate()
    {
        let name = format!("c{i}");
        server.fail([busy.clone()]);
        let done = put(&store, &name, b"mine", PutMode::Create).await;
        let done = done.unwrap_or_else(|e| panic!("{busy:?}: {e}"));
        let got = store.get(&path(&name)).await.unwrap();
        assert_eq!(done.e_tag, got.meta.e_tag, "{busy:?}");
        // over the version read, done and answered busy: ours again
        server.fail([busy.clone()]);
        let over = UpdateVersion {
            e_tag: done.e_tag.clone(),
            version: None,
        };
        let again = put(&store, &name, b"next", PutMode::Update(over)).await;
        again.unwrap_or_else(|e| panic!("{busy:?}: {e}"));
        assert_eq!(held(&store, &name).await.as_deref(), Some(&b"next"[..]));
    }
    // another's object, there before: still taken, and by no read of it
    put(&store, "theirs", b"theirs", PutMode::Create)
        .await
        .unwrap();
    server.fail([Fault::Refuse(503, "SlowDown")]);
    let taken = put(&store, "theirs", b"mine", PutMode::Create).await;
    assert!(
        matches!(taken, Err(Error::AlreadyExists { .. })),
        "{taken:?}"
    );
    // with no busy answer, no read: a taken name is another's, even of the same bytes
    put(&store, "same", b"mine", PutMode::Create).await.unwrap();
    server.fail([]);
    let taken = put(&store, "same", b"mine", PutMode::Create).await;
    assert!(
        matches!(taken, Err(Error::AlreadyExists { .. })),
        "{taken:?}"
    );
    assert_eq!(server.requests(), 1, "nothing read back");
}

/// Why: a create-only PUT stored, answered busy, and then refused as taken is read back; where
/// that read fails, nothing says whose object it is, and the answer is that the outcome is not
/// known, never "already there" (the node would take its own acknowledged write for another's).
#[tokio::test]
async fn a_read_back_that_fails_says_the_outcome_is_not_known() {
    let server = Server::start().await;
    let store = server.store();
    server.fail([
        Fault::Failed(503, "SlowDown"),
        Fault::Refuse(412, "PreconditionFailed"),
        Fault::Refuse(403, "AccessDenied"),
    ]);
    let done = put(&store, "a", b"mine", PutMode::Create).await;
    let e = done.expect_err("the read back failed");
    assert!(!matches!(e, Error::AlreadyExists { .. }), "{e:?}");
    assert!(e.to_string().contains("not known"), "{e}");
    assert_eq!(held(&store, "a").await.as_deref(), Some(&b"mine"[..]));
    // nor where it reads as gone: whose it was is not known
    server.fail([
        Fault::Failed(503, "SlowDown"),
        Fault::Refuse(412, "PreconditionFailed"),
        Fault::Refuse(404, "NoSuchKey"),
    ]);
    let e = put(&store, "b", b"mine", PutMode::Create)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("not known"), "{e}");
}

/// Why: the last page of a list may name an empty next token; a list is not refused for it.
/// One that says it was cut and names none is.
#[tokio::test]
async fn an_empty_token_ends_a_list_only_where_it_was_not_cut() {
    let server = Server::start().await;
    let store = server.store();
    let last = format!(
        "{}<IsTruncated>false</IsTruncated><NextContinuationToken/>",
        entry("a")
    );
    server.fail([listing(&last)]);
    let all: Vec<_> = store.list(None).try_collect().await.unwrap();
    assert_eq!(all.len(), 1);
    let cut = format!(
        "{}<IsTruncated>true</IsTruncated><NextContinuationToken/>",
        entry("a")
    );
    server.fail([listing(&cut)]);
    let refused: Result<Vec<_>> = store.list(None).try_collect().await;
    assert!(refused.is_err());
}

/// A request a source of keys saw: method, target (and body), the header that proves who asks.
type Seen = (String, String, Option<String>);

/// A source of keys: answers each request with the next of its answers, and keeps what was
/// asked (method, target, and the header that proves who asks).
#[derive(Clone)]
struct Keeper {
    answers: Arc<Mutex<VecDeque<(u16, String)>>>,
    seen: Arc<Mutex<Vec<Seen>>>,
    port: u16,
}

impl Keeper {
    async fn start(answers: impl IntoIterator<Item = (u16, String)>) -> Keeper {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let k = Keeper {
            answers: Arc::new(Mutex::new(answers.into_iter().collect())),
            seen: Default::default(),
            port: listener.local_addr().unwrap().port(),
        };
        let kept = k.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = listener.accept().await {
                let k = kept.clone();
                tokio::spawn(async move {
                    while let Some((asked, target)) = read_request(&mut c).await {
                        let proof = ["authorization", "x-aws-ec2-metadata-token"]
                            .iter()
                            .find_map(|h| asked.headers.get(*h).cloned());
                        let body = String::from_utf8_lossy(&asked.body).into_owned();
                        let target = if body.is_empty() {
                            target
                        } else {
                            format!("{target} {body}")
                        };
                        k.seen.lock().unwrap().push((asked.method, target, proof));
                        let next = k.answers.lock().unwrap().pop_front();
                        let (status, body) = next.unwrap_or((500, String::new()));
                        // (0: never answered; past 1000: answered late)
                        if status == 0 {
                            std::future::pending::<()>().await;
                        }
                        let status = match status {
                            1000.. => {
                                tokio::time::sleep(Duration::from_millis(300)).await;
                                status - 1000
                            }
                            s => s,
                        };
                        let out = format!(
                            "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        if c.write_all(out.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        k
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn seen(&self) -> Vec<Seen> {
        std::mem::take(&mut self.seen.lock().unwrap())
    }
}

/// Keys as a container or the instance answers with them, lapsing `in_s` seconds from now.
fn keys_json(token: &str, in_s: i64) -> String {
    #[allow(clippy::disallowed_methods)]
    let at = Time::of(SystemTime::now()).0 + in_s * 1000;
    format!(
        r#"{{"Code":"Success","AccessKeyId":"{KEY_ID}","SecretAccessKey":"{SECRET}","Token":"{token}","Expiration":"{}"}}"#,
        iso(at)
    )
}

fn iso(ms: i64) -> String {
    let s = Time(ms).sigv4();
    format!(
        "{}-{}-{}T{}:{}:{}Z",
        &s[0..4],
        &s[4..6],
        &s[6..8],
        &s[9..11],
        &s[11..13],
        &s[13..15]
    )
}

/// The store on `server` with no static keys, and `more` saying where keys come from.
fn keyless(server: &Server, more: &[(&str, String)]) -> Result<S3> {
    let mut options = server.options();
    options.remove("aws_access_key_id");
    options.remove("aws_secret_access_key");
    options.extend(more.iter().map(|(k, v)| (k.to_string(), v.clone())));
    let store = S3::open_with("bucket", [], &options, &|_| None)?;
    Ok(store.retrying(Retry {
        attempts: 2,
        budget: Duration::from_secs(20),
        first: Duration::from_millis(1),
        most: Duration::from_millis(2),
    }))
}

/// Why: a node on EC2 with a role and no keys of its own gets its keys from the instance,
/// asked with an IMDSv2 token, once while they are good (the library did so).
#[tokio::test]
async fn keys_come_from_the_instance_with_a_token_once_while_they_are_good() {
    let server = Server::start().await;
    let imds = Keeper::start([
        (200, "imds-token".into()),
        (200, "the-role\n".into()),
        (200, keys_json("t1", 3600)),
    ])
    .await;
    let store = keyless(&server, &[("aws_metadata_endpoint", imds.url())]).unwrap();
    for n in ["a", "b"] {
        put(&store, n, b"x", PutMode::Overwrite).await.unwrap();
    }
    assert_eq!(server.fake.lock().unwrap().tokens, ["t1", "t1"]);
    let token = Some("imds-token".to_string());
    assert_eq!(
        imds.seen(),
        [
            ("PUT".into(), "/latest/api/token".into(), None),
            (
                "GET".into(),
                "/latest/meta-data/iam/security-credentials/".into(),
                token.clone()
            ),
            (
                "GET".into(),
                "/latest/meta-data/iam/security-credentials/the-role".into(),
                token
            ),
        ]
    );
}

/// Why: without IMDSv2 the instance is asked without a token only where the operator said
/// so; otherwise the error says why, naming the source.
#[tokio::test]
async fn imdsv1_is_asked_only_if_the_operator_said_so() {
    let server = Server::start().await;
    let imds = Keeper::start([(403, String::new())]).await;
    let store = keyless(&server, &[("aws_metadata_endpoint", imds.url())]).unwrap();
    let e = put(&store, "a", b"x", PutMode::Overwrite)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("the instance's keys at http://127.0.0.1"), "{e}");
    assert!(e.contains("no IMDSv2 token"), "{e}");
    assert_eq!(server.requests(), 0, "nothing is sent without keys");
    let imds = Keeper::start([
        (404, String::new()),
        (200, "r".into()),
        (200, keys_json("t1", 3600)),
    ])
    .await;
    let more = [
        ("aws_metadata_endpoint", imds.url()),
        ("aws_imdsv1_fallback", "true".into()),
    ];
    let store = keyless(&server, &more).unwrap();
    put(&store, "a", b"x", PutMode::Overwrite).await.unwrap();
    assert!(
        imds.seen()
            .iter()
            .skip(1)
            .all(|(_, _, proof)| proof.is_none())
    );
    // (an instance with no role, or a name that is no role's, has no keys)
    for role in ["\n", "a/b\n"] {
        let none = [(200, "t".into()), (200, role.into())];
        let imds = Keeper::start([none.clone(), none].concat()).await;
        let store = keyless(&server, &[("aws_metadata_endpoint", imds.url())]).unwrap();
        let e = put(&store, "b", b"x", PutMode::Overwrite)
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("no role of the instance"), "{role:?}: {e}");
    }
}

/// Why: a task of ECS or a pod of EKS Pod Identity gets its keys from the container's
/// endpoint, with the token of its file.
#[tokio::test]
async fn keys_come_from_the_container_with_the_token_of_its_file() {
    let server = Server::start().await;
    let agent = Keeper::start([(200, keys_json("t2", 3600))]).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    std::fs::write(&file, "pod-token\n").unwrap();
    let more = [
        (
            "aws_container_credentials_full_uri",
            format!("{}/v1/credentials", agent.url()),
        ),
        (
            "aws_container_authorization_token_file",
            file.display().to_string(),
        ),
    ];
    put(
        &keyless(&server, &more).unwrap(),
        "a",
        b"x",
        PutMode::Overwrite,
    )
    .await
    .unwrap();
    assert_eq!(server.fake.lock().unwrap().tokens, ["t2"]);
    let asked = (
        "GET".into(),
        "/v1/credentials".into(),
        Some("pod-token".into()),
    );
    assert_eq!(agent.seen(), [asked]);
}

/// Why: an operator's option is the last word over the environment: a full URI given as an
/// option is asked, though the task's environment names a relative one.
#[tokio::test]
async fn a_container_uri_of_the_options_wins_over_the_environment_s() {
    let server = Server::start().await;
    let agent = Keeper::start([(200, keys_json("opt", 3600))]).await;
    let mut options = server.options();
    options.remove("aws_access_key_id");
    options.remove("aws_secret_access_key");
    options.insert(
        "aws_container_credentials_full_uri".into(),
        format!("{}/c", agent.url()),
    );
    let env = [(
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI".to_string(),
        "/v2/credentials/x".to_string(),
    )];
    let store = S3::open_with("bucket", env, &options, &|_| None).unwrap();
    put(&store, "a", b"x", PutMode::Overwrite).await.unwrap();
    assert_eq!(server.fake.lock().unwrap().tokens, ["opt"]);
}

/// Why: a pod of EKS with a service account's role (IRSA) trades its token file for keys at
/// STS; the token is read again each time, as the kubelet turns it over.
#[tokio::test]
async fn keys_come_from_a_web_identity_at_sts() {
    let server = Server::start().await;
    #[allow(clippy::disallowed_methods)]
    let at = iso(Time::of(SystemTime::now()).0 + 3_600_000);
    let answer = format!(
        "<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials>\
         <AccessKeyId>{KEY_ID}</AccessKeyId><SecretAccessKey>{SECRET}</SecretAccessKey>\
         <SessionToken>t3</SessionToken><Expiration>{at}</Expiration></Credentials>\
         </AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>"
    );
    let sts = Keeper::start([(200, answer)]).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    std::fs::write(&file, "jwt.of.pod\n").unwrap();
    let more = [
        ("aws_web_identity_token_file", file.display().to_string()),
        ("aws_role_arn", "arn:aws:iam::1:role/r".into()),
        ("aws_role_session_name", "node-7".into()),
        ("aws_endpoint_url_sts", sts.url()),
    ];
    put(
        &keyless(&server, &more).unwrap(),
        "a",
        b"x",
        PutMode::Overwrite,
    )
    .await
    .unwrap();
    assert_eq!(server.fake.lock().unwrap().tokens, ["t3"]);
    let (method, target, _) = sts.seen().remove(0);
    assert_eq!(method, "POST");
    assert!(
        target.contains("Action=AssumeRoleWithWebIdentity"),
        "{target}"
    );
    assert!(
        target.contains("RoleArn=arn%3Aaws%3Aiam%3A%3A1%3Arole%2Fr"),
        "{target}"
    );
    assert!(target.contains("RoleSessionName=node-7"), "{target}");
    assert!(
        target.contains("WebIdentityToken=jwt.of.pod&")
            || target.ends_with("WebIdentityToken=jwt.of.pod"),
        "{target}"
    );
    // (a token file that is not there is an error that names it)
    std::fs::remove_file(&file).unwrap();
    let e = put(
        &keyless(&server, &more).unwrap(),
        "b",
        b"x",
        PutMode::Overwrite,
    )
    .await;
    let e = e.unwrap_err().to_string();
    assert!(
        e.contains("a web identity at http://127.0.0.1") && e.contains("token"),
        "{e}"
    );
}

/// Why: a renewal under way holds up no request whose keys are still good: the source is
/// asked by one request at a time, and the others sign with the keys held.
#[tokio::test]
async fn a_renewal_under_way_holds_up_no_request_with_good_keys() {
    let server = Server::start().await;
    // within the renewal's five minutes, and then a source that never answers
    let agent = Keeper::start([(200, keys_json("soon", 120)), (0, String::new())]).await;
    let more = [(
        "aws_container_credentials_full_uri",
        format!("{}/c", agent.url()),
    )];
    let store = Arc::new(keyless(&server, &more).unwrap());
    put(&*store, "a", b"x", PutMode::Overwrite).await.unwrap();
    let renewing = {
        let store = store.clone();
        tokio::spawn(async move { put(&*store, "b", b"x", PutMode::Overwrite).await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    let other = put(&*store, "c", b"x", PutMode::Overwrite);
    let other = tokio::time::timeout(Duration::from_secs(2), other).await;
    other.expect("held up by the renewal").unwrap();
    renewing.abort();
    assert_eq!(agent.seen().len(), 2, "one renewal under way");
}

/// Why: requests with no keys wait for the one renewal under way, and none asks again.
#[tokio::test]
async fn requests_with_no_keys_wait_for_the_one_renewal() {
    let server = Server::start().await;
    let agent = Keeper::start([(1200, keys_json("t", 3600))]).await;
    let more = [(
        "aws_container_credentials_full_uri",
        format!("{}/c", agent.url()),
    )];
    let store = keyless(&server, &more).unwrap();
    let (a, b) = tokio::join!(
        put(&store, "a", b"x", PutMode::Overwrite),
        put(&store, "b", b"x", PutMode::Overwrite)
    );
    a.unwrap();
    b.unwrap();
    assert_eq!(agent.seen().len(), 1);
    assert_eq!(server.fake.lock().unwrap().tokens, ["t", "t"]);
}

/// Why: a source that failed is not asked again at once: while it is paused, keys still good
/// are used, and a request with none is refused without a request to it.
#[tokio::test]
async fn a_source_that_failed_is_paused() {
    let server = Server::start().await;
    let agent = Keeper::start([(500, String::new()), (200, keys_json("t", 3600))]).await;
    let more = [(
        "aws_container_credentials_full_uri",
        format!("{}/c", agent.url()),
    )];
    let store = keyless(&server, &more).unwrap().retrying(Retry {
        attempts: 3,
        budget: Duration::from_secs(20),
        first: Duration::from_millis(1),
        most: Duration::from_millis(2),
    });
    let e = put(&store, "a", b"x", PutMode::Overwrite)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("the container's keys"), "{e}");
    assert_eq!(agent.seen().len(), 1, "paused after its failure");
    assert_eq!(server.requests(), 0);
}

/// Why: keys that lapse soon are renewed before they do; if the source cannot answer, they are
/// used while still good, and after that nothing is sent; no key is in the error.
#[tokio::test]
async fn keys_are_renewed_before_they_lapse_and_kept_while_good() {
    let server = Server::start().await;
    let agent = Keeper::start([
        // within the renewal's five minutes, past its last one
        (200, keys_json("soon", 120)),
        (500, String::new()),
        (200, keys_json("later", 3600)),
    ])
    .await;
    let more = [(
        "aws_container_credentials_full_uri",
        format!("{}/c", agent.url()),
    )];
    let store = keyless(&server, &more).unwrap().retrying(Retry {
        attempts: 1,
        budget: Duration::from_secs(20),
        first: Duration::from_millis(1),
        most: Duration::from_millis(2),
    });
    for n in ["a", "b", "c"] {
        put(&store, n, b"x", PutMode::Overwrite).await.unwrap();
    }
    // (the source paused after its failure: not asked again until its pause is over)
    assert_eq!(agent.seen().len(), 2);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    put(&store, "d", b"x", PutMode::Overwrite).await.unwrap();
    assert_eq!(
        server.fake.lock().unwrap().tokens,
        ["soon", "soon", "soon", "later"]
    );
    assert_eq!(agent.seen().len(), 1);
    // keys in their last minute, and the source gone: refused, and nothing sent
    let agent = Keeper::start([(200, keys_json("last", 30))]).await;
    let more = [(
        "aws_container_credentials_full_uri",
        format!("{}/c", agent.url()),
    )];
    let before = server.requests();
    let e = put(
        &keyless(&server, &more).unwrap(),
        "e",
        b"x",
        PutMode::Overwrite,
    )
    .await;
    let e = e.unwrap_err().to_string();
    assert!(
        e.contains("the container's keys at http://127.0.0.1"),
        "{e}"
    );
    assert!(!e.contains(SECRET) && !e.contains(KEY_ID), "{e}");
    assert_eq!(server.requests(), before);
}
