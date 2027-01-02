//! S3: ListObjectsV2, GET, conditional PUT and DELETE, each signed (`sigv4`) and sent on `http`,
//! tried again only where doing it twice is the same as doing it once (`sent_again`; the model
//! `S3Put` of `crates/models`). An answer that is not the one a request asks for is an error,
//! and a write's says when its outcome is not known.
//!
//! The credentials are static, of a web identity, a container or the instance (`creds`).

use crate::creds::{self, Credentials};
use crate::http::{Client, Endpoint, Fail, Framing, Response, proxy_for, system_tls};
use crate::path::Path;
use crate::sigv4::{self, uri_encode};
use crate::time::Time;
use crate::*;
use bytes::BytesMut;
use futures::{FutureExt, StreamExt, TryStreamExt};
use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, SystemTime};
use tokio::time::Instant;

#[cfg(test)]
mod model;

const STORE: &str = "S3";
/// The most an error's document takes, and a list's page.
const ERROR: u64 = 64 << 10;
const PAGE: u64 = 16 << 20;
const CONNECT: Duration = Duration::from_secs(5);
const ATTEMPT: Duration = Duration::from_secs(30);

/// How long a request is tried for.
#[derive(Clone, Copy, Debug)]
pub struct Retry {
    /// The most attempts of one request.
    pub attempts: u32,
    /// No attempt begins after this.
    pub budget: Duration,
    /// The wait before the second attempt, doubled before each later one up to `most`, and
    /// drawn from the upper half.
    pub first: Duration,
    pub most: Duration,
}

impl Default for Retry {
    fn default() -> Retry {
        Retry {
            attempts: 10,
            budget: Duration::from_secs(180),
            first: Duration::from_millis(100),
            most: Duration::from_secs(15),
        }
    }
}

/// The attempts one request has left.
struct Attempts {
    retry: Retry,
    began: Instant,
    made: u32,
}

impl Attempts {
    /// Waits, and says whether another attempt is to be made.
    #[allow(clippy::disallowed_methods)] // tokio's clock, which a test sets
    async fn again(&mut self) -> bool {
        self.made += 1;
        if self.made >= self.retry.attempts {
            return false;
        }
        let doubled = self
            .retry
            .first
            .saturating_mul(1 << (self.made - 1).min(20));
        let wait = doubled.min(self.retry.most);
        let wait = wait / 2 + (wait / 2).mul_f64(crate::http::drawn() as f64 / 65_535.0);
        if self.began.elapsed() + wait > self.retry.budget {
            return false;
        }
        tokio::time::sleep(wait).await;
        true
    }
}

/// How an attempt that did not succeed ended.
#[derive(Clone, Copy, Debug)]
enum End<'a> {
    /// Nothing was sent; `again`: another attempt may go better.
    Unsent { again: bool },
    /// No answer, or not the whole of one.
    Unknown,
    /// The store's refusal: its status and code.
    Status(u16, &'a str),
}

/// Whether the request is sent again. `conditional`: a PUT that holds only while the object is
/// as it says, which done twice is not done once (model `S3Put`).
fn sent_again(conditional: bool, end: End) -> bool {
    match end {
        End::Unsent { again } => again,
        End::Unknown => !conditional,
        // (nothing was done)
        End::Status(409, "ConditionalRequestConflict")
        | End::Status(429, _)
        | End::Status(503, "SlowDown") => true,
        End::Status(408 | 500 | 502 | 503 | 504, _) | End::Status(400, "RequestTimeout") => {
            !conditional
        }
        End::Status(..) => false,
    }
}

/// Whether what a write ended with says that nothing was done.
fn nothing_done(end: End) -> bool {
    match end {
        End::Unsent { .. } | End::Status(503, "SlowDown") => true,
        End::Status(408, _) | End::Status(400, "RequestTimeout") => false,
        End::Status(status, _) => (400..500).contains(&status),
        End::Unknown => false,
    }
}

/// A request that did not succeed.
struct Refused {
    /// None: no answer.
    status: Option<u16>,
    code: String,
    what: String,
    /// A write an attempt before may have done: one answered busy, whose object is read back
    /// before another's is said to be there (`put_now`).
    busy: bool,
}

struct Inner {
    client: Client,
    /// `http[s]://authority`, to say where the store is.
    origin: String,
    /// What a key's path follows: the endpoint's base and, path-style, the bucket.
    base: String,
    region: String,
    creds: Credentials,
}

#[derive(Clone)]
pub struct S3 {
    inner: Arc<Inner>,
    retry: Retry,
}

impl std::fmt::Debug for S3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // (no key)
        write!(f, "S3 {}{}", self.inner.origin, self.inner.base)
    }
}

impl std::fmt::Display for S3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self, f)
    }
}

fn refuse(why: impl Into<String>) -> Error {
    Error::generic(STORE, why.into())
}

/// The settings taken, by the names the library gave them.
fn setting(name: &str) -> Option<&'static str> {
    Some(match name {
        "aws_access_key_id" | "access_key_id" => "key_id",
        "aws_secret_access_key" | "secret_access_key" => "secret",
        "aws_session_token" | "aws_token" | "session_token" | "token" => "token",
        "aws_region" | "region" => "region",
        "aws_default_region" | "default_region" => "default_region",
        "aws_endpoint" | "aws_endpoint_url" | "endpoint_url" | "endpoint" => "endpoint",
        "aws_endpoint_url_s3" => "s3_endpoint",
        "aws_allow_http" | "allow_http" => "allow_http",
        "aws_virtual_hosted_style_request" | "virtual_hosted_style_request" => "virtual_hosted",
        // (where keys come from when there are no static ones: `creds`)
        "aws_web_identity_token_file" | "web_identity_token_file" => "web_identity_token_file",
        "aws_role_arn" | "role_arn" => "role_arn",
        "aws_role_session_name" | "role_session_name" => "role_session_name",
        "aws_endpoint_url_sts" | "endpoint_url_sts" => "sts_endpoint",
        "aws_container_credentials_full_uri" => "container_full_uri",
        "aws_container_credentials_relative_uri" => "container_relative_uri",
        "aws_container_authorization_token_file" => "container_token_file",
        "aws_metadata_endpoint" | "metadata_endpoint" => "metadata_endpoint",
        "aws_imdsv1_fallback" | "imdsv1_fallback" => "imdsv1_fallback",
        // (what this store does anyway, or never does)
        "aws_conditional_put" | "conditional_put" => "conditional_put",
        "aws_http1_only" | "http1_only" => "http1_only",
        "aws_copy_if_not_exists" | "copy_if_not_exists" => "no_copy",
        "aws_disable_bulk_delete" | "disable_bulk_delete" => "no_bulk_delete",
        "aws_disable_tagging" | "disable_tagging" => "no_tagging",
        _ => return None,
    })
}

/// The `AWS_*` variables the library acted on, on what is stored or how it is reached and
/// trusted, and this store does not: to pass one over would be to store unencrypted, or reach
/// the store as the operator did not say, without a word. (Those that only tune the library's
/// connections, `AWS_POOL_*`, `AWS_HTTP2_*`, `AWS_RANDOMIZE_ADDRESSES`, are passed over.)
const NOT_TAKEN: [&str; 20] = [
    "allow_invalid_certificates",
    "checksum_algorithm",
    "connect_timeout",
    "default_content_type",
    "disable_system_certificates",
    "http2_only",
    "proxy_ca_certificate",
    "proxy_excludes",
    "proxy_url",
    "read_timeout",
    "request_payer",
    "s3_express",
    "server_side_encryption",
    "skip_signature",
    "sse_bucket_key_enabled",
    "sse_customer_key_base64",
    "sse_kms_key_id",
    "timeout",
    "unsigned_payload",
    "user_agent",
];

fn truth(name: &str, v: Option<&String>) -> Result<bool> {
    match v.map(|v| v.to_ascii_lowercase()).as_deref() {
        None | Some("false" | "0" | "no" | "off" | "n") => Ok(false),
        Some("true" | "1" | "yes" | "on" | "y") => Ok(true),
        Some(v) => Err(refuse(format!("{name}: neither true nor false: {v}"))),
    }
}

/// `http[s]://host[:port][/base]`: whether TLS, the host (no brackets), the port and the base.
pub(crate) fn endpoint(url: &str) -> Option<(bool, &str, u16, &str)> {
    let (https, rest) = match url.split_once("://")? {
        ("https", rest) => (true, rest),
        ("http", rest) => (false, rest),
        _ => return None,
    };
    if rest.contains(['?', '#', '@']) || !rest.bytes().all(|b| b.is_ascii_graphic()) {
        return None;
    }
    let (authority, base) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) if !p.contains(']') => (h, p.parse().ok()?),
        _ => (authority, if https { 443 } else { 80 }),
    };
    let host = match host.strip_prefix('[') {
        Some(v6) => v6.strip_suffix(']')?,
        None if host.contains([':', ']']) => return None,
        None => host,
    };
    (!host.is_empty()).then_some((https, host, port, base.trim_end_matches('/')))
}

/// What a request asks for.
#[derive(Default)]
struct Ask {
    method: &'static str,
    /// The encoded path, `/` included.
    path: String,
    /// The encoded query.
    query: String,
    headers: Vec<(&'static str, String)>,
    body: Bytes,
    /// The body's SHA-256.
    payload: String,
    /// The statuses that say it was done.
    done: &'static [u16],
    conditional: bool,
}

impl Ask {
    fn new(method: &'static str, path: String, done: &'static [u16]) -> Ask {
        Ask {
            method,
            path,
            done,
            payload: sigv4::sha256_hex(b""),
            ..Default::default()
        }
    }

    fn writes(&self) -> bool {
        matches!(self.method, "PUT" | "DELETE")
    }
}

/// What a store says, cut and made printable.
fn said(text: &str, most: usize) -> String {
    let mut out = String::new();
    for c in text.chars().take(most) {
        match c.is_control() {
            true => out.extend(c.escape_default()),
            false => out.push(c),
        }
    }
    out
}

impl S3 {
    /// The store of `bucket`, with `options` over the `AWS_*` variables `env`.
    pub fn open(
        bucket: &str,
        env: impl IntoIterator<Item = (String, String)>,
        options: &BTreeMap<String, String>,
    ) -> Result<S3> {
        S3::open_with(bucket, env, options, &|name| std::env::var(name).ok())
    }

    /// `open`, with the proxy's variables read by `proxy`.
    fn open_with(
        bucket: &str,
        env: impl IntoIterator<Item = (String, String)>,
        options: &BTreeMap<String, String>,
        proxy: &dyn Fn(&str) -> Option<String>,
    ) -> Result<S3> {
        let mut set = BTreeMap::new();
        for (name, value) in env {
            let lower = name.to_ascii_lowercase();
            let aws = lower.strip_prefix("aws_").unwrap_or_default();
            // (one turned off asks for nothing)
            let off = matches!(truth(&name, Some(&value)), Ok(false));
            if let Some(s) = setting(&lower) {
                set.insert(s, value);
            } else if NOT_TAKEN.contains(&aws) && !off {
                return Err(refuse(format!("{name}: a setting that is not taken")));
            }
        }
        // (a container's endpoint of the options is the last word: the environment's, of either
        // kind, goes)
        let container = ["container_full_uri", "container_relative_uri"];
        let named =
            |n: &String| setting(&n.to_ascii_lowercase()).is_some_and(|s| container.contains(&s));
        if options.keys().any(named) {
            container.iter().for_each(|s| drop(set.remove(s)));
        }
        for (name, value) in options {
            let lower = name.to_ascii_lowercase();
            if let Some(s) = setting(&lower) {
                set.insert(s, value.clone());
                continue;
            }
            let aws = lower.strip_prefix("aws_").unwrap_or(&lower);
            // (one turned off asks for nothing)
            if !NOT_TAKEN.contains(&aws) || !matches!(truth(name, Some(value)), Ok(false)) {
                return Err(refuse(format!("{name}: an option that is not taken")));
            }
        }
        // (the one conditional PUT there is here)
        if set.get("conditional_put").is_some_and(|v| v != "etag") {
            return Err(refuse("aws_conditional_put: only etag is taken"));
        }
        let region = (set.get("region").or(set.get("default_region")))
            .cloned()
            .unwrap_or_else(|| "us-east-1".into());
        let virtual_hosted = truth(
            "aws_virtual_hosted_style_request",
            set.get("virtual_hosted"),
        )?;
        let url = match set.get("s3_endpoint").or(set.get("endpoint")) {
            Some(e) => e.clone(),
            None if virtual_hosted => format!("https://{bucket}.s3.{region}.amazonaws.com"),
            None => format!("https://s3.{region}.amazonaws.com"),
        };
        let allow_http = truth("aws_allow_http", set.get("allow_http"))?;
        // (what stands before an `@` may be a password: it is in no error)
        let shown = match url.rsplit_once('@') {
            Some((_, after)) => format!("***@{after}"),
            None => url.clone(),
        };
        let (https, host, port, base) =
            endpoint(&url).ok_or_else(|| refuse(format!("not an endpoint: {shown}")))?;
        if !https && !allow_http {
            return Err(refuse(format!("endpoint {shown}: needs aws_allow_http")));
        }
        // (virtual-host style: an endpoint of the operator's names the bucket itself)
        let base = match virtual_hosted {
            true => base.to_string(),
            false => format!("{base}/{}", uri_encode(bucket, false)),
        };
        for (name, option) in [
            ("no_bulk_delete", "aws_disable_bulk_delete"),
            ("no_tagging", "aws_disable_tagging"),
        ] {
            truth(option, set.get(name))?;
        }
        let creds = Credentials::of(&creds::Settings {
            get: &|name| set.get(name).cloned(),
            region: &region,
            env: proxy,
        })
        .map_err(refuse)?;
        let client = Client::new(Endpoint {
            host: host.to_string(),
            port,
            tls: https.then(system_tls).transpose().map_err(refuse)?,
            proxy: proxy_for(host, https, proxy).map_err(refuse)?,
            connect: CONNECT,
            attempt: ATTEMPT,
        })
        .map_err(refuse)?;
        let scheme = if https { "https" } else { "http" };
        let inner = Inner {
            origin: format!("{scheme}://{}", client.authority()),
            client,
            base,
            region,
            creds,
        };
        Ok(S3 {
            inner: Arc::new(inner),
            retry: Retry::default(),
        })
    }

    pub fn retrying(mut self, retry: Retry) -> S3 {
        self.retry = retry;
        self
    }

    #[allow(clippy::disallowed_methods)] // tokio's clock, which a test sets
    fn attempts(&self) -> Attempts {
        Attempts {
            retry: self.retry,
            began: Instant::now(),
            made: 0,
        }
    }

    fn object(&self, key: &Path) -> String {
        format!("{}/{}", self.inner.base, uri_encode(key.as_ref(), true))
    }

    /// One attempt, signed now.
    async fn send(&self, ask: &Ask) -> Result<Response, Fail> {
        let i = &*self.inner;
        // (nothing is sent without keys; a source may answer the next attempt)
        let keys = (i.creds.keys().await).map_err(|why| Fail::Unsent { why, again: true })?;
        #[allow(clippy::disallowed_methods)] // the signature says when it was made
        let date = Time::of(SystemTime::now()).sigv4();
        let host = i.client.authority();
        let mut headers: Vec<(&str, &str)> = vec![
            ("x-amz-content-sha256", &ask.payload),
            ("x-amz-date", &date),
        ];
        if let Some(t) = &keys.token {
            headers.push(("x-amz-security-token", t));
        }
        headers.extend(ask.headers.iter().map(|(n, v)| (*n, v.as_str())));
        let mut signed_headers = vec![("host", host.as_str())];
        signed_headers.extend_from_slice(&headers);
        let signed = sigv4::Request {
            method: ask.method,
            path: &ask.path,
            query: &ask.query,
            headers: &signed_headers,
            payload_sha256: &ask.payload,
        };
        let auth =
            sigv4::authorization(&signed, &date, &i.region, "s3", &keys.key_id, &keys.secret);
        headers.push(("authorization", &auth));
        let question = if ask.query.is_empty() { "" } else { "?" };
        let target = format!("{}{question}{}", ask.path, ask.query);
        (i.client.send(ask.method, &target, &headers, &ask.body)).await
    }

    /// The answer that says `ask` was done, its body unread; or why not.
    async fn call(&self, ask: &Ask, attempts: &mut Attempts) -> Result<Response, Refused> {
        // whether an attempt before this one may have been done
        let mut maybe = false;
        // whether an attempt before this one was answered busy (S3Put's `read_back`)
        let mut busy = false;
        loop {
            let (mut status, mut code, mut message) = (None, String::new(), String::new());
            let failed;
            match self.send(ask).await {
                Ok(r) if ask.done.contains(&r.head.status) => return Ok(r),
                Ok(r) => {
                    status = Some(r.head.status);
                    let body = r.body(ERROR).await.unwrap_or_default();
                    let _ = xml::walk(&String::from_utf8_lossy(&body), |p, v| match (p, v) {
                        ("Error/Code", Some(v)) => code = said(&v, 64),
                        ("Error/Message", Some(v)) => message = said(&v, 256),
                        _ => {}
                    });
                    failed = None;
                }
                Err(e) => failed = Some(e),
            }
            let end = match (&failed, status) {
                (Some(Fail::Unsent { again, .. }), _) => End::Unsent { again: *again },
                (_, Some(status)) => End::Status(status, &code),
                _ => End::Unknown,
            };
            let unsure = !matches!(end, End::Unsent { .. }) && !nothing_done(end);
            if sent_again(ask.conditional, end) && attempts.again().await {
                maybe |= unsure;
                busy |= matches!(end, End::Status(429, _) | End::Status(503, "SlowDown"));
                continue;
            }
            let method = ask.method;
            let mut what = match &failed {
                Some(e) => format!("{method}: {e}"),
                None => format!(
                    "{method} answered {} {code} {message}",
                    status.unwrap_or_default()
                ),
            };
            // (of the last attempt, a failure to answer says it in its own words)
            if ask.writes() && (maybe || failed.is_none() && unsure) {
                what.push_str(" (the outcome is not known)");
            }
            return Err(Refused {
                status,
                code,
                what,
                busy,
            });
        }
    }

    fn error(path: &Path, r: Refused) -> Error {
        let path = path.to_string();
        match (r.status, r.code.as_str()) {
            (Some(404), "NoSuchKey") => Error::NotFound {
                path,
                source: r.what.into(),
            },
            (Some(412), _) => Error::Precondition {
                path,
                source: r.what.into(),
            },
            _ => refuse(format!("{path}: {}", r.what)),
        }
    }

    async fn put_now(&self, path: &Path, bytes: Bytes, mode: PutMode) -> Result<PutResult> {
        let mut ask = Ask::new("PUT", self.object(path), &[200]);
        match &mode {
            PutMode::Overwrite => {}
            PutMode::Create => ask.headers.push(("if-none-match", "*".into())),
            PutMode::Update(v) => {
                let tag = v.e_tag.clone().filter(|t| !t.is_empty());
                let tag = tag.ok_or_else(|| refuse("no ETag to PUT over"))?;
                ask.headers.push(("if-match", tag));
            }
        }
        ask.conditional = mode != PutMode::Overwrite;
        ask.payload = sigv4::sha256_hex(&bytes);
        ask.body = bytes.clone();
        match self.call(&ask, &mut self.attempts()).await {
            Ok(r) => {
                let e_tag = r.head.header("etag").filter(|t| !t.is_empty());
                let e_tag = e_tag.ok_or_else(|| {
                    refuse(format!(
                        "{path}: a PUT answered with no ETag (the outcome is not known)"
                    ))
                })?;
                let done = PutResult {
                    e_tag: Some(e_tag.to_string()),
                    version: r.head.header("x-amz-version-id").map(str::to_string),
                };
                // (the status says stored: what is left of the answer only frees the connection,
                // and is waited for only where there is none; else the connection goes)
                if r.head.framing(false) == Some(Framing::Length(0)) {
                    let _ = r.body(ERROR).await;
                }
                Ok(done)
            }
            Err(e)
                if e.busy && matches!(e.status, Some(304 | 412)) && mode != PutMode::Overwrite =>
            {
                // (model S3Put's `read_back`, and `unsure` where the read fails)
                match self.ours(path, &bytes).await {
                    Ok(Some(done)) => Ok(done),
                    Ok(None) => Err(Self::refused_put(path, e, mode)),
                    Err(read) => Err(refuse(format!(
                        "{path}: a PUT answered busy, then taken, and not read back (the outcome is not known): {read}"
                    ))),
                }
            }
            Err(e) => Err(Self::refused_put(path, e, mode)),
        }
    }

    /// After a busy answer, a conditional PUT's object read back: if it holds our bytes, it is
    /// our write, stored (S3Put's `read_back`).
    /// Whether the object at `path` holds `mine`: `None` if it holds other bytes, an error if
    /// it could not be read (or is gone: whose it was is not known).
    async fn ours(&self, path: &Path, mine: &Bytes) -> Result<Option<PutResult>> {
        let got = self.get(path).await?;
        let (e_tag, version) = (got.meta.e_tag.clone(), got.meta.version.clone());
        if got.meta.size != mine.len() as u64 {
            return Ok(None);
        }
        Ok((got.bytes().await? == *mine).then_some(PutResult { e_tag, version }))
    }

    fn refused_put(path: &Path, e: Refused, mode: PutMode) -> Error {
        match (e.status, e.code.as_str(), mode) {
            (Some(304 | 412), _, PutMode::Create) => Error::AlreadyExists {
                path: path.to_string(),
                source: e.what.into(),
            },
            (Some(404), "NoSuchKey", PutMode::Update(_)) => Error::Precondition {
                path: path.to_string(),
                source: e.what.into(),
            },
            _ => Self::error(path, e),
        }
    }

    fn meta(path: &Path, r: &Response) -> Result<ObjectMeta> {
        let header = |name: &str| r.head.header(name);
        let last_modified = (header("last-modified").and_then(Time::parse_http))
            .ok_or_else(|| refuse(format!("{path}: no Last-Modified")))?;
        let size = (header("content-length").and_then(|v| v.parse().ok()))
            .ok_or_else(|| refuse(format!("{path}: a GET with no length")))?;
        Ok(ObjectMeta {
            location: path.clone(),
            last_modified,
            size,
            e_tag: header("etag").filter(|t| !t.is_empty()).map(str::to_string),
            version: header("x-amz-version-id").map(str::to_string),
        })
    }

    async fn get_now(&self, path: &Path) -> Result<GetResult> {
        let mut ask = Ask::new("GET", self.object(path), &[200]);
        let mut attempts = self.attempts();
        let first = self.call(&ask, &mut attempts).await;
        let mut r = first.map_err(|e| Self::error(path, e))?;
        let meta = Self::meta(path, &r)?;
        let (store, path, size, tag) = (self.clone(), path.clone(), meta.size, meta.e_tag.clone());
        let body = async move {
            // what has arrived, and is not asked for again
            let mut had = BytesMut::new();
            loop {
                let mut part = BytesMut::new();
                let read = r.body_into(size - had.len() as u64, &mut part).await;
                had.extend_from_slice(&part);
                let why = match read {
                    _ if had.len() as u64 == size => return Ok(had.freeze()),
                    Ok(()) => format!("{} bytes of {size}", had.len()),
                    Err(e) => e.to_string(),
                };
                let cut = || refuse(format!("{path}: a GET cut short: {why}"));
                // asked for again: of the same object, or not at all
                let Some(tag) = &tag else { return Err(cut()) };
                if !attempts.again().await {
                    return Err(cut());
                }
                ask.headers = vec![("if-match", tag.clone())];
                let from = had.len() as u64;
                if from > 0 {
                    let rest = format!("bytes={from}-{}", size - 1);
                    ask.headers.push(("range", rest));
                    ask.done = &[206];
                }
                let next = store.call(&ask, &mut attempts).await;
                r = next.map_err(|e| refuse(format!("{path}: read again: {}", e.what)))?;
                // (not every store acts on `If-Match`)
                if r.head.header("etag") != Some(tag) {
                    return Err(refuse(format!("{path}: read again: another object")));
                }
                let told = r.head.header("content-range").and_then(content_range);
                if from > 0 && told != Some((from, size - 1, size)) {
                    return Err(refuse(format!(
                        "{path}: bytes from {from} of {size} asked, {told:?} answered"
                    )));
                }
            }
        };
        Ok(GetResult {
            meta,
            body: body.boxed(),
        })
    }

    async fn range_now(&self, path: &Path, range: Range<u64>) -> Result<Bytes> {
        if range.start >= range.end {
            return Err(refuse(format!("no bytes {range:?}")));
        }
        let mut ask = Ask::new("GET", self.object(path), &[206]);
        let header = format!("bytes={}-{}", range.start, range.end - 1);
        ask.headers.push(("range", header));
        let mut attempts = self.attempts();
        loop {
            let r = self.call(&ask, &mut attempts).await;
            let r = r.map_err(|e| Self::error(path, e))?;
            // what was asked, cut at the object's end alone
            let told = r.head.header("content-range").and_then(content_range);
            let length = match told {
                Some((a, b, n))
                    if a == range.start && b.checked_add(1) == Some(range.end.min(n)) =>
                {
                    b + 1 - a
                }
                told => {
                    return Err(refuse(format!(
                        "{path}: bytes {range:?} asked, {told:?} answered"
                    )));
                }
            };
            let why = match r.body(length).await {
                Ok(b) if b.len() as u64 == length => return Ok(b),
                Ok(b) => format!("{} bytes of {length}", b.len()),
                Err(e) => e.to_string(),
            };
            if !attempts.again().await {
                return Err(refuse(format!("{path}: a GET cut short: {why}")));
            }
        }
    }

    async fn delete_now(&self, path: &Path) -> Result<()> {
        // (`DELETE /bucket/` is the bucket's own)
        if path.as_ref().is_empty() {
            return Err(refuse("a DELETE of no object"));
        }
        let ask = Ask::new("DELETE", self.object(path), &[200, 204]);
        let r = self.call(&ask, &mut self.attempts()).await;
        let _ = r.map_err(|e| Self::error(path, e))?.body(ERROR).await;
        Ok(())
    }

    /// One page of a list of `prefix` (empty, or ending in `/`).
    async fn page(
        &self,
        prefix: &str,
        after: Option<&str>,
        token: Option<&str>,
        delimiter: bool,
    ) -> Result<Listed> {
        let mut query = vec![("list-type", "2")];
        if delimiter {
            query.push(("delimiter", "/"));
        }
        if !prefix.is_empty() {
            query.push(("prefix", prefix));
        }
        query.extend(after.map(|a| ("start-after", a)));
        query.extend(token.map(|t| ("continuation-token", t)));
        let path = match self.inner.base.as_str() {
            "" => "/",
            base => base,
        };
        let mut ask = Ask::new("GET", path.to_string(), &[200]);
        ask.query = sigv4::query_string(&query);
        let mut attempts = self.attempts();
        let body = loop {
            let r = self.call(&ask, &mut attempts).await;
            match r.map_err(|e| refuse(e.what))?.body(PAGE).await {
                Ok(body) => break body,
                Err(e) if !attempts.again().await => return Err(refuse(e.to_string())),
                Err(_) => {}
            }
        };
        let page = parse_list(&body).ok_or_else(|| refuse("a list that cannot be read"))?;
        let names = page.objects.iter().map(|m| &m.location);
        for name in names.chain(&page.prefixes) {
            let name = name.as_ref();
            // (a directory's own name is read without the `/` it was listed with)
            let under = name.starts_with(prefix) || prefix.strip_suffix('/') == Some(name);
            if !under {
                return Err(refuse(format!("a list of {prefix:?} holds {name:?}")));
            }
        }
        if let Some(after) = after
            && page.objects.iter().any(|m| m.location.as_ref() <= after)
        {
            return Err(refuse(format!("a list after {after:?} holds what is not")));
        }
        Ok(page)
    }

    fn listed(
        &self,
        prefix: Option<&Path>,
        offset: Option<&Path>,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let prefix = directory(prefix);
        let after = offset.map(|o| o.to_string());
        let start = (self.clone(), prefix, after, Some(None), HashSet::new());
        futures::stream::try_unfold(
            start,
            |(store, prefix, after, token, mut seen)| async move {
                let Some(token): Option<Option<String>> = token else {
                    return Ok::<_, Error>(None);
                };
                let page = store.page(&prefix, after.as_deref(), token.as_deref(), false);
                let page = page.await?;
                let next = next_of(page.next, &mut seen)?;
                Ok(Some((page.objects, (store, prefix, after, next, seen))))
            },
        )
        .map_ok(|page| futures::stream::iter(page.into_iter().map(Ok)))
        .try_flatten()
        .boxed()
    }
}

/// The token of the page to read next, if any: a store that gives one again would be read
/// for ever.
fn next_of(token: Option<String>, seen: &mut HashSet<String>) -> Result<Option<Option<String>>> {
    match token {
        None => Ok(None),
        Some(t) if seen.insert(t.clone()) => Ok(Some(Some(t))),
        Some(t) => Err(refuse(format!("a list's page twice: {:?}", said(&t, 64)))),
    }
}

/// What a key under `prefix` begins with.
fn directory(prefix: Option<&Path>) -> String {
    match prefix.map_or("", |p| p.as_ref()) {
        "" => String::new(),
        p => format!("{p}/"),
    }
}

/// `bytes a-b/n`.
fn content_range(value: &str) -> Option<(u64, u64, u64)> {
    // (over bytes, as `parse::<u64>` reads digits, overflow refused: std's parser and string
    // search are more than the Kani proof below can unwind)
    let digits = |s: &[u8]| {
        let each = |n: u64, b: &u8| {
            b.is_ascii_digit()
                .then(|| n.checked_mul(10)?.checked_add(u64::from(b - b'0')))?
        };
        (!s.is_empty()).then(|| s.iter().try_fold(0, each))?
    };
    let rest = value.as_bytes().strip_prefix(b"bytes ")?;
    let dash = rest.iter().position(|&b| b == b'-')?;
    let slash = rest.iter().position(|&b| b == b'/')?;
    if slash < dash {
        return None;
    }
    let first = digits(&rest[..dash])?;
    let last = digits(&rest[dash + 1..slash])?;
    let length = digits(&rest[slash + 1..])?;
    (first <= last && last < length).then_some((first, last, length))
}

/// One page of a list.
#[derive(Debug)]
struct Listed {
    objects: Vec<ObjectMeta>,
    /// The directories, when listed by one level.
    prefixes: Vec<Path>,
    /// The token of the next page, if the list was cut.
    next: Option<String>,
}

/// A ListObjectsV2 answer. A key that ends in `/` marks a directory and is no object.
fn parse_list(body: &[u8]) -> Option<Listed> {
    let (mut objects, mut prefixes, mut next, mut cut) = (vec![], vec![], None, None);
    let (mut key, mut at, mut size, mut tag) = (None::<String>, None, None, None);
    let (mut bad, mut root) = (false, false);
    xml::walk(std::str::from_utf8(body).ok()?, |path, v| {
        let Some(path) = path.strip_prefix("ListBucketResult") else {
            return;
        };
        match (path, v) {
            ("", _) => root = true,
            ("/Contents/Key", Some(v)) => key = Some(v),
            ("/Contents/LastModified", Some(v)) => at = Time::parse_iso(&v),
            ("/Contents/Size", Some(v)) => size = v.parse::<u64>().ok(),
            ("/Contents/ETag", Some(v)) => tag = Some(v),
            // (an element with nothing in it is visited once, with its text)
            ("/Contents", _) => match (key.take(), at.take(), size.take(), tag.take()) {
                (Some(key), _, _, _) if key.ends_with('/') => {}
                (Some(key), Some(last_modified), Some(size), e_tag) => {
                    // (a name we would not give an object is not passed over)
                    match Path::parse(&key).ok().filter(|p| p.as_ref() == key) {
                        Some(location) => objects.push(ObjectMeta {
                            location,
                            last_modified,
                            size,
                            e_tag,
                            version: None,
                        }),
                        None => bad = true,
                    }
                }
                _ => bad = true,
            },
            ("/CommonPrefixes/Prefix", Some(v)) => match Path::parse(&v) {
                Ok(p) => prefixes.push(p),
                Err(_) => bad = true,
            },
            ("/IsTruncated", Some(v)) => cut = v.parse::<bool>().ok(),
            // (an empty one names no page: the last page's, where the list was not cut)
            ("/NextContinuationToken", Some(v)) => next = Some(v).filter(|v| !v.is_empty()),
            _ => {}
        }
    })?;
    let next = match (bad || !root, cut?, next) {
        (false, true, Some(next)) => Some(next),
        (false, false, None) => None,
        _ => return None,
    };
    Some(Listed {
        objects,
        prefixes,
        next,
    })
}

/// The parsers of what a store sends, over `data` (`fuzz/fuzz_targets/s3_document`).
#[cfg(feature = "fuzz")]
pub fn fuzz(data: &[u8]) {
    if let Some(page) = parse_list(data) {
        assert!(
            page.objects
                .iter()
                .all(|m| !m.location.as_ref().ends_with('/'))
        );
    }
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    if let Some((first, last, length)) = content_range(text) {
        assert!(first <= last && last < length);
    }
    let _ = (
        Time::parse_http(text),
        Time::parse_iso(text),
        endpoint(text),
    );
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// A conditional PUT is sent again only where the store has said that nothing was done, or
    /// nothing was sent (model `S3Put`).
    #[kani::proof]
    #[kani::unwind(32)]
    fn a_conditional_put_is_repeated_only_if_nothing_was_done() {
        const CODES: [&str; 4] = [
            "",
            "SlowDown",
            "ConditionalRequestConflict",
            "RequestTimeout",
        ];
        let code = CODES[kani::any_where(|&i: &usize| i < CODES.len())];
        let end = match kani::any_where(|&k: &u8| k < 3) {
            0 => End::Unsent { again: kani::any() },
            1 => End::Unknown,
            _ => End::Status(kani::any(), code),
        };
        if sent_again(true, end) {
            assert!(match end {
                End::Unsent { again } => again,
                End::Unknown => false,
                End::Status(status, code) => {
                    status == 429
                        || (status == 503 && code == "SlowDown")
                        || (status == 409 && code == "ConditionalRequestConflict")
                }
            });
        }
    }

    /// A `Content-Range` of any short text never panics, and what is read is a range within
    /// its object.
    #[kani::proof]
    #[kani::unwind(16)]
    fn a_content_range_is_read_or_refused() {
        let mut value = *b"bytes \0\0\0\0\0\0\0";
        let rest: [u8; 7] = kani::any();
        kani::assume(rest.iter().all(u8::is_ascii));
        value[6..].copy_from_slice(&rest);
        let value = std::str::from_utf8(&value).unwrap();
        if let Some((first, last, length)) = content_range(value) {
            assert!(first <= last && last < length);
        }
    }
}

impl ObjectStore for S3 {
    fn put_opts<'a>(
        &'a self,
        path: &'a Path,
        bytes: Bytes,
        opts: PutOptions,
    ) -> BoxFuture<'a, Result<PutResult>> {
        self.put_now(path, bytes, opts.mode).boxed()
    }

    fn get<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, Result<GetResult>> {
        self.get_now(path).boxed()
    }

    fn get_range<'a>(&'a self, path: &'a Path, range: Range<u64>) -> BoxFuture<'a, Result<Bytes>> {
        self.range_now(path, range).boxed()
    }

    fn delete<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, Result<()>> {
        self.delete_now(path).boxed()
    }

    fn list_with_delimiter<'a>(
        &'a self,
        prefix: Option<&'a Path>,
    ) -> BoxFuture<'a, Result<ListResult>> {
        async move {
            let dir = directory(prefix);
            let (mut out, mut token, mut seen) = (ListResult::default(), None, HashSet::new());
            loop {
                let page = self.page(&dir, None, token.as_deref(), true).await?;
                out.objects.extend(page.objects);
                out.common_prefixes.extend(page.prefixes);
                match next_of(page.next, &mut seen)? {
                    Some(next) => token = next,
                    None => return Ok(out),
                }
            }
        }
        .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.listed(prefix, None)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.listed(prefix, Some(offset))
    }
}
