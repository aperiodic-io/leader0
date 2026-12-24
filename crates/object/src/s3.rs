//! S3: ListObjectsV2, GET, conditional PUT and DELETE, each signed (`sigv4`), tried again only
//! where doing it twice is the same as once.

use crate::http::{Client, Fail, Response};
use crate::path::Path;
use crate::sigv4::{self, uri_encode};
use crate::time::Time;
use crate::*;
use futures::{FutureExt, StreamExt, TryStreamExt};
use std::collections::BTreeMap;
use std::time::{Duration, Instant, SystemTime};

const STORE: &str = "S3";
const RETRIES: u32 = 10;
const RETRY_FOR: Duration = Duration::from_secs(180);
/// A list's page or an error's document.
const DOCUMENT: u64 = 16 << 20;

struct Inner {
    client: Client,
    /// The `Host` header.
    host: String,
    /// What a key's path follows: the endpoint's base and, path-style, the bucket.
    base: String,
    region: String,
    key_id: String,
    secret: String,
    token: Option<String>,
}

#[derive(Clone)]
pub struct S3 {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for S3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // (no key)
        write!(f, "S3 {:?}{}", self.inner.client, self.inner.base)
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

/// The setting each name an operator or an `AWS_*` variable gives, by `object_store`'s names.
fn setting(name: &str) -> Option<&'static str> {
    Some(match name {
        "aws_access_key_id" | "access_key_id" => "key_id",
        "aws_secret_access_key" | "secret_access_key" => "secret",
        "aws_session_token" | "aws_token" | "session_token" | "token" => "token",
        "aws_region" | "region" => "region",
        "aws_default_region" | "default_region" => "default_region",
        "aws_endpoint" | "aws_endpoint_url" | "endpoint_url" | "endpoint" => "endpoint",
        "aws_allow_http" | "allow_http" => "allow_http",
        "aws_virtual_hosted_style_request" | "virtual_hosted_style_request" => "virtual_hosted",
        _ => return None,
    })
}

fn truth(name: &str, v: Option<&String>) -> Result<bool> {
    match v.map(|v| v.to_ascii_lowercase()).as_deref() {
        None | Some("false" | "0" | "no" | "off" | "n") => Ok(false),
        Some("true" | "1" | "yes" | "on" | "y") => Ok(true),
        Some(v) => Err(refuse(format!("{name}: neither true nor false: {v}"))),
    }
}

/// What a request asks for, beside its key.
#[derive(Default)]
struct Ask<'a> {
    method: &'static str,
    /// The encoded path, `/` included.
    path: String,
    query: &'a [(&'a str, &'a str)],
    headers: Vec<(&'static str, String)>,
    body: Bytes,
    /// Whether doing it twice is doing it once.
    twice: bool,
}

/// An answer's error: its status, and the code and message of its document.
struct Refused {
    status: u16,
    what: String,
}

impl S3 {
    pub fn open(
        bucket: &str,
        env: impl IntoIterator<Item = (String, String)>,
        options: &BTreeMap<String, String>,
    ) -> Result<S3> {
        let mut set = BTreeMap::new();
        for (k, v) in env {
            if let Some(s) = setting(&k.to_ascii_lowercase()) {
                set.insert(s, v);
            }
        }
        for (k, v) in options {
            let s = setting(&k.to_ascii_lowercase())
                .ok_or_else(|| refuse(format!("an option that is not taken: {k}")))?;
            set.insert(s, v.clone());
        }
        let region = (set.get("region").or(set.get("default_region")))
            .cloned()
            .unwrap_or_else(|| "us-east-1".into());
        let virtual_hosted = truth(
            "aws_virtual_hosted_style_request",
            set.get("virtual_hosted"),
        )?;
        let endpoint = match set.get("endpoint") {
            Some(e) => e.clone(),
            None if virtual_hosted => format!("https://{bucket}.s3.{region}.amazonaws.com"),
            None => format!("https://s3.{region}.amazonaws.com"),
        };
        let u = url::parse(&endpoint).ok_or_else(|| refuse(format!("endpoint: {endpoint}")))?;
        let https = match u.scheme {
            "https" => true,
            "http" if truth("aws_allow_http", set.get("allow_http"))? => false,
            "http" => return Err(refuse(format!("endpoint {endpoint}: needs aws_allow_http"))),
            _ => return Err(refuse(format!("endpoint: {endpoint}"))),
        };
        let (host, port) = match u.authority.rsplit_once(':') {
            Some((h, p)) if !p.contains(']') => {
                let p = p
                    .parse()
                    .map_err(|_| refuse(format!("endpoint: {endpoint}")))?;
                (h, p)
            }
            _ => (u.authority, if https { 443 } else { 80 }),
        };
        let bare = host.trim_start_matches('[').trim_end_matches(']');
        let mut base = u.path.trim_end_matches('/').to_string();
        // (virtual-host style: an endpoint of the operator's names the bucket itself)
        if !virtual_hosted {
            base = format!("{base}/{}", uri_encode(bucket, false));
        }
        let need = |name: &str, option: &str| {
            (set.get(name).cloned()).ok_or_else(|| refuse(format!("no {option}")))
        };
        let inner = Inner {
            client: Client::new(bare, port, https).map_err(refuse)?,
            host: match (https, port) {
                (true, 443) | (false, 80) => host.to_string(),
                _ => format!("{host}:{port}"),
            },
            base,
            region,
            key_id: need("key_id", "aws_access_key_id")?,
            secret: need("secret", "aws_secret_access_key")?,
            token: set.get("token").cloned(),
        };
        Ok(S3 {
            inner: Arc::new(inner),
        })
    }

    fn object(&self, key: &Path) -> String {
        format!("{}/{}", self.inner.base, uri_encode(key.as_ref(), true))
    }

    /// The request's head: its line and headers, signed now.
    fn head(&self, ask: &Ask) -> Result<Vec<u8>> {
        let i = &*self.inner;
        let date = Time::of(SystemTime::now()).sigv4();
        let payload = sigv4::sha256_hex(&ask.body);
        let mut headers: Vec<(&str, &str)> = vec![
            ("host", &i.host),
            ("x-amz-content-sha256", &payload),
            ("x-amz-date", &date),
        ];
        if let Some(t) = &i.token {
            headers.push(("x-amz-security-token", t));
        }
        headers.extend(ask.headers.iter().map(|(n, v)| (*n, v.as_str())));
        if headers.iter().any(|h| h.1.contains(['\r', '\n', '\0'])) {
            return Err(refuse("a header's value with a line break"));
        }
        let query = sigv4::query_string(ask.query);
        let signed = sigv4::Request {
            method: ask.method,
            path: &ask.path,
            query: &query,
            headers: &headers,
            payload_sha256: &payload,
        };
        let auth = sigv4::authorization(&signed, &date, &i.region, "s3", &i.key_id, &i.secret);
        let question = if query.is_empty() { "" } else { "?" };
        let mut out = format!("{} {}{question}{query} HTTP/1.1\r\n", ask.method, ask.path);
        for (name, value) in &headers {
            out.push_str(&format!("{name}: {value}\r\n"));
        }
        if ask.method == "PUT" {
            out.push_str(&format!("content-length: {}\r\n", ask.body.len()));
        }
        out.push_str(&format!("authorization: {auth}\r\n\r\n"));
        Ok(out.into_bytes())
    }

    /// The answer to `ask`: a 2xx with its body unread, or why not.
    async fn call(&self, ask: Ask<'_>) -> Result<std::result::Result<Response, Refused>> {
        let (began, mut tries) = (Instant::now(), 0);
        loop {
            let head = self.head(&ask)?;
            let again = tries < RETRIES && began.elapsed() < RETRY_FOR;
            match self.inner.client.send(&head, &ask.body).await {
                Ok(r) if r.head.status / 100 == 2 => return Ok(Ok(r)),
                Ok(r) => {
                    let status = r.head.status;
                    let body = r.body(DOCUMENT).await.unwrap_or_default();
                    let (mut code, mut message) = (String::new(), String::new());
                    let _ = xml::walk(&String::from_utf8_lossy(&body), |p, v| match (p, v) {
                        ("Error/Code", Some(v)) => code = v,
                        ("Error/Message", Some(v)) => message = v,
                        _ => {}
                    });
                    let busy = matches!(status, 429 | 500 | 502 | 503 | 504);
                    if !(busy && ask.twice && again) {
                        let what = format!("{} answered {status} {code} {message}", ask.method);
                        return Ok(Err(Refused { status, what }));
                    }
                }
                Err(Fail::Unsent(_)) if again => {}
                Err(Fail::Unknown(_)) if ask.twice && again => {}
                Err(e) => return Err(refuse(format!("{}: {e}", ask.method))),
            }
            tries += 1;
            tokio::time::sleep(Duration::from_millis(100 << tries.min(7))).await;
        }
    }

    fn error(path: &Path, r: Refused) -> Error {
        let path = path.to_string();
        let source: Source = r.what.clone().into();
        match r.status {
            404 if !r.what.contains("NoSuchBucket") => Error::NotFound { path, source },
            412 => Error::Precondition { path, source },
            _ => Error::generic(STORE, r.what),
        }
    }

    fn meta(path: &Path, r: &Response, size: u64) -> Result<ObjectMeta> {
        let last_modified = (r.head.header("last-modified"))
            .and_then(Time::parse_http)
            .ok_or_else(|| refuse(format!("{path}: no Last-Modified")))?;
        Ok(ObjectMeta {
            location: path.clone(),
            last_modified,
            size,
            e_tag: r.head.header("etag").map(str::to_string),
            version: r.head.header("x-amz-version-id").map(str::to_string),
        })
    }

    async fn put_now(&self, path: &Path, bytes: Bytes, mode: PutMode) -> Result<PutResult> {
        let mut headers = vec![];
        match &mode {
            PutMode::Overwrite => {}
            PutMode::Create => headers.push(("if-none-match", "*".to_string())),
            PutMode::Update(v) => {
                let tag = v
                    .e_tag
                    .clone()
                    .ok_or_else(|| refuse("no ETag to PUT over"))?;
                headers.push(("if-match", tag));
            }
        }
        let ask = Ask {
            method: "PUT",
            path: self.object(path),
            headers,
            body: bytes,
            twice: mode == PutMode::Overwrite,
            ..Default::default()
        };
        match self.call(ask).await? {
            Ok(r) => {
                let done = PutResult {
                    e_tag: r.head.header("etag").map(str::to_string),
                    version: r.head.header("x-amz-version-id").map(str::to_string),
                };
                // (the status says stored: what is left of the answer only frees the connection)
                let _ = r.body(DOCUMENT).await;
                Ok(done)
            }
            Err(e) => Err(match (e.status, mode) {
                (304 | 412, PutMode::Create) => Error::AlreadyExists {
                    path: path.to_string(),
                    source: e.what.into(),
                },
                (404, PutMode::Update(_)) => Error::Precondition {
                    path: path.to_string(),
                    source: e.what.into(),
                },
                _ => Self::error(path, e),
            }),
        }
    }

    async fn get_now(&self, path: &Path) -> Result<GetResult> {
        let ask = Ask {
            method: "GET",
            path: self.object(path),
            twice: true,
            ..Default::default()
        };
        let r = self.call(ask).await?.map_err(|e| Self::error(path, e))?;
        let size = (r.head.header("content-length"))
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| refuse(format!("{path}: a GET with no length")))?;
        let meta = Self::meta(path, &r, size)?;
        let body = async move {
            let body = r.body(size).await.map_err(|e| refuse(e.to_string()))?;
            match body.len() as u64 == size {
                true => Ok(body),
                false => Err(refuse("a GET cut short")),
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
        let ask = Ask {
            method: "GET",
            path: self.object(path),
            headers: vec![("range", format!("bytes={}-{}", range.start, range.end - 1))],
            twice: true,
            ..Default::default()
        };
        let r = self.call(ask).await?.map_err(|e| Self::error(path, e))?;
        // `bytes a-b/n`: what was asked, cut at the object's end alone
        let told = (r.head.header("content-range"))
            .and_then(|v| v.strip_prefix("bytes "))
            .and_then(|v| v.split_once('/'))
            .and_then(|(r, n)| {
                let (a, b) = r.split_once('-')?;
                Some((
                    a.parse::<u64>().ok()?,
                    b.parse::<u64>().ok()?,
                    n.parse::<u64>().ok()?,
                ))
            });
        let (first, end) = match (r.head.status, told) {
            (206, Some((a, b, n)))
                if a == range.start && b.checked_add(1) == Some(range.end.min(n)) =>
            {
                (a, b + 1)
            }
            (status, told) => {
                return Err(refuse(format!(
                    "{path}: bytes {range:?} asked, {status} {told:?} answered"
                )));
            }
        };
        let body = r
            .body(end - first)
            .await
            .map_err(|e| refuse(e.to_string()))?;
        match body.len() as u64 == end - first {
            true => Ok(body),
            false => Err(refuse("a GET cut short")),
        }
    }

    async fn delete_now(&self, path: &Path) -> Result<()> {
        let ask = Ask {
            method: "DELETE",
            path: self.object(path),
            twice: true,
            ..Default::default()
        };
        let r = self.call(ask).await?.map_err(|e| Self::error(path, e))?;
        let _ = r.body(DOCUMENT).await;
        Ok(())
    }

    /// One page of a list: its objects, and the token of the next.
    async fn page(
        self,
        prefix: String,
        after: Option<String>,
        token: Option<String>,
        delimiter: bool,
    ) -> Result<Listed> {
        let mut query = vec![("list-type", "2")];
        if delimiter {
            query.push(("delimiter", "/"));
        }
        if !prefix.is_empty() {
            query.push(("prefix", prefix.as_str()));
        }
        if let Some(a) = &after {
            query.push(("start-after", a.as_str()));
        }
        if let Some(t) = &token {
            query.push(("continuation-token", t.as_str()));
        }
        let (began, mut tries) = (Instant::now(), 0);
        let body = loop {
            let ask = Ask {
                method: "GET",
                path: match self.inner.base.as_str() {
                    "" => "/".into(),
                    b => b.into(),
                },
                query: &query,
                twice: true,
                ..Default::default()
            };
            let r = self.call(ask).await?.map_err(|e| refuse(e.what))?;
            match r.body(DOCUMENT).await {
                Ok(b) => break b,
                Err(e) if tries >= RETRIES || began.elapsed() > RETRY_FOR => {
                    return Err(refuse(e.to_string()));
                }
                Err(_) => tries += 1,
            }
        };
        parse_list(&body).ok_or_else(|| refuse("a list that cannot be read"))
    }

    fn listed(
        &self,
        prefix: Option<&Path>,
        offset: Option<&Path>,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let prefix = match prefix.map_or("", |p| p.as_ref()) {
            "" => String::new(),
            p => format!("{p}/"),
        };
        let after = offset.map(|o| o.to_string());
        let store = self.clone();
        futures::stream::try_unfold(Some(None), move |token: Option<Option<String>>| {
            let (store, prefix, after) = (store.clone(), prefix.clone(), after.clone());
            async move {
                let Some(token) = token else { return Ok(None) };
                let page = store.page(prefix, after, token, false).await?;
                let (page, next) = (page.objects, page.next);
                Ok::<_, Error>(Some((page, next.map(Some))))
            }
        })
        .map_ok(|page| futures::stream::iter(page.into_iter().map(Ok)))
        .try_flatten()
        .boxed()
    }
}

/// One page of a list.
#[derive(Debug)]
pub struct Listed {
    pub objects: Vec<ObjectMeta>,
    /// The directories, when listed by one level.
    pub prefixes: Vec<Path>,
    /// The token of the next page, if the list was cut.
    pub next: Option<String>,
}

/// A ListObjectsV2 answer.
pub fn parse_list(body: &[u8]) -> Option<Listed> {
    let (mut all, mut next, mut cut) = (vec![], None, None);
    let mut prefixes = vec![];
    let (mut key, mut at, mut size, mut tag) = (None, None, None, None);
    let mut bad = false;
    let mut root = false;
    xml::walk(std::str::from_utf8(body).ok()?, |path, v| {
        let Some(path) = path.strip_prefix("ListBucketResult") else {
            return;
        };
        match (path, v) {
            ("", _) => root = true,
            ("/Contents/Key", Some(v)) => key = Path::parse(&v).ok().filter(|p| p.as_ref() == v),
            ("/Contents/LastModified", Some(v)) => at = Time::parse_iso(&v),
            ("/Contents/Size", Some(v)) => size = v.parse::<u64>().ok(),
            ("/Contents/ETag", Some(v)) => tag = Some(v),
            ("/Contents", None) => match (key.take(), at.take(), size.take()) {
                (Some(location), Some(last_modified), Some(size)) => all.push(ObjectMeta {
                    location,
                    last_modified,
                    size,
                    e_tag: tag.take(),
                    version: None,
                }),
                _ => bad = true,
            },
            ("/CommonPrefixes/Prefix", Some(v)) => match Path::parse(&v) {
                Ok(p) => prefixes.push(p),
                Err(_) => bad = true,
            },
            ("/IsTruncated", Some(v)) => cut = v.parse::<bool>().ok(),
            ("/NextContinuationToken", Some(v)) => next = Some(v),
            _ => {}
        }
    })?;
    let next = match (bad || !root, cut?, next) {
        (false, true, Some(next)) => Some(next),
        (false, false, _) => None,
        _ => return None,
    };
    Some(Listed {
        objects: all,
        prefixes,
        next,
    })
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
            let dir = match prefix.map_or("", |p| p.as_ref()) {
                "" => String::new(),
                p => format!("{p}/"),
            };
            let (mut out, mut token) = (ListResult::default(), None);
            loop {
                let page = self.clone().page(dir.clone(), None, token, true).await?;
                out.objects.extend(page.objects);
                out.common_prefixes.extend(page.prefixes);
                token = page.next;
                if token.is_none() {
                    return Ok(out);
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
