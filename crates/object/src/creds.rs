//! Where the S3 store's keys come from, in the order the `object_store` library looked: static
//! keys (with a session token or not), a web identity (STS `AssumeRoleWithWebIdentity`), a
//! container's endpoint, the instance's metadata (IMDSv2, v1 only if asked). Keys that lapse are
//! renewed `RENEW` before they do; one that could not be renewed is used while it is still good
//! (`MARGIN` left), and an error names the source. No key is in an error or a `Debug`.

use crate::http::{Client, Endpoint, proxy_for, system_tls};
use crate::time::Time;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

/// Renewed this long before they lapse, as the library did.
const RENEW: i64 = 5 * 60 * 1000;
/// Used after a failed renewal only while this much of them is left: a request signed with them
/// is answered before they lapse.
const MARGIN: i64 = 60 * 1000;
/// The most of an answer with keys that is read.
const MOST: u64 = 64 << 10;
/// After a source failed, it is not asked again for this long, doubled at each failure after
/// it up to `MOST_PAUSE`: keys still good are used meanwhile, and a request with none is
/// refused without asking.
const PAUSE: i64 = 1000;
const MOST_PAUSE: i64 = 60 * 1000;
const CONNECT: Duration = Duration::from_secs(2);
const ATTEMPT: Duration = Duration::from_secs(10);

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Keys {
    pub key_id: String,
    pub secret: String,
    pub token: Option<String>,
    /// When they lapse, in milliseconds since the epoch; never, for static keys.
    pub expires: Option<i64>,
}

impl std::fmt::Debug for Keys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Keys {{ expires: {:?} }}", self.expires)
    }
}

/// A source's endpoint: where, and the path asked.
pub(crate) struct At {
    client: Client,
    shown: String,
}

pub(crate) enum Source {
    WebIdentity {
        sts: At,
        token_file: PathBuf,
        role_arn: String,
        session: String,
    },
    Container {
        at: At,
        path: String,
        token_file: Option<PathBuf>,
    },
    Instance {
        at: At,
        v1: bool,
    },
}

pub(crate) enum Credentials {
    Static(Keys),
    Lapsing {
        source: Box<Source>,
        /// (held only to read or change it, never across a request to the source)
        held: std::sync::Mutex<Held>,
        /// Held by the one request that asks the source.
        renewing: tokio::sync::Mutex<()>,
    },
}

/// The keys held, and the source's last failure.
#[derive(Default)]
pub(crate) struct Held {
    keys: Option<Keys>,
    /// When it failed (by the monotonic clock), for how long it is not asked, and why.
    failed: Option<(i64, i64, String)>,
}

/// A moment: by the wall clock, which keys lapse by, and by a monotonic one, which a pause is
/// timed by (a wall clock set back or on neither lengthens nor ends one), in milliseconds.
#[derive(Clone, Copy, Debug)]
struct When {
    wall: i64,
    mono: i64,
}

/// What a request does at a moment, by what is held.
#[derive(Debug, PartialEq)]
enum Next {
    Use(Keys),
    Ask,
    Refuse(String),
}

fn good_for(k: &Keys, now: i64, left: i64) -> bool {
    k.expires.is_none_or(|e| now + left < e)
}

impl Held {
    /// Keys not to be renewed yet; else, while the source is paused, keys still good or its
    /// failure; else ask it.
    fn next(&self, now: When) -> Next {
        let keys = |left| self.keys.as_ref().filter(|k| good_for(k, now.wall, left));
        if let Some(k) = keys(RENEW) {
            return Next::Use(k.clone());
        }
        match &self.failed {
            Some((at, pause, why)) if now.mono < at + pause => match keys(MARGIN) {
                Some(k) => Next::Use(k.clone()),
                None => Next::Refuse(why.clone()),
            },
            _ => Next::Ask,
        }
    }

    /// Keys still good at `now`, for a request that does not wait for a renewal.
    fn good(&self, now: i64) -> Option<Keys> {
        self.keys.clone().filter(|k| good_for(k, now, MARGIN))
    }

    /// What the source answered at `now` kept: new keys, or its failure (and keys still good).
    fn took(&mut self, now: When, got: Result<Keys, String>) -> Result<Keys, String> {
        let why = match got {
            Ok(k) if good_for(&k, now.wall, MARGIN) => {
                (self.keys, self.failed) = (Some(k.clone()), None);
                return Ok(k);
            }
            // (keys of the source's that lapse too soon are no better than none)
            Ok(k) => format!("keys that lapse at {:?}", k.expires.map(Time)),
            Err(e) => e,
        };
        let pause = match &self.failed {
            Some((_, pause, _)) => (pause * 2).min(MOST_PAUSE),
            None => PAUSE,
        };
        self.failed = Some((now.mono, pause, why.clone()));
        self.good(now.wall).ok_or(why)
    }
}

#[allow(clippy::disallowed_methods)] // the keys lapse by the machine's clock
fn now() -> When {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let start = START.get_or_init(std::time::Instant::now);
    When {
        wall: Time::of(SystemTime::now()).0,
        mono: i64::try_from(start.elapsed().as_millis()).unwrap_or(i64::MAX),
    }
}

/// What the settings of `open` say of where keys come from: each by the name `s3::setting`
/// gives it.
pub(crate) struct Settings<'a> {
    pub get: &'a dyn Fn(&str) -> Option<String>,
    pub region: &'a str,
    pub env: &'a dyn Fn(&str) -> Option<String>,
}

fn at(url: &str, env: &dyn Fn(&str) -> Option<String>) -> Result<(At, String), String> {
    let (https, host, port, path) =
        crate::s3::endpoint(url).ok_or_else(|| format!("not an endpoint: {url}"))?;
    // (a link-local or loopback endpoint is the machine's own, reached through no proxy)
    let proxy = match local(host) || loopback(host) {
        true => None,
        false => proxy_for(host, https, env)?,
    };
    let client = Client::new(Endpoint {
        host: host.to_string(),
        port,
        tls: https.then(system_tls).transpose()?,
        proxy,
        connect: CONNECT,
        attempt: ATTEMPT,
    })?;
    let scheme = if https { "https" } else { "http" };
    let shown = format!("{scheme}://{}", client.authority());
    Ok((At { client, shown }, path.to_string()))
}

fn local(host: &str) -> bool {
    host.starts_with("169.254.") || host.starts_with("fd00:ec2::")
}

fn loopback(host: &str) -> bool {
    host == "localhost"
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// A container's endpoint, where its token may go in plain HTTP: the machine itself, or the
/// addresses ECS (169.254.170.2) and EKS Pod Identity (169.254.170.23, fd00:ec2::23) give
/// their agents, as the AWS SDKs allow.
fn container_host(host: &str) -> bool {
    loopback(host) || ["169.254.170.2", "169.254.170.23", "fd00:ec2::23"].contains(&host)
}

impl Credentials {
    /// The source the settings name, the first of static keys, a web identity, a container
    /// and the instance.
    pub(crate) fn of(s: &Settings) -> Result<Credentials, String> {
        let get = s.get;
        Ok(match (get("key_id"), get("secret")) {
            (Some(key_id), Some(secret)) => Credentials::Static(Keys {
                key_id,
                secret,
                token: get("token"),
                expires: None,
            }),
            (Some(_), None) => return Err("no aws_secret_access_key".into()),
            (None, Some(_)) => return Err("no aws_access_key_id".into()),
            (None, None) => Credentials::Lapsing {
                source: Box::new(Source::of(s)?),
                held: Default::default(),
                renewing: Default::default(),
            },
        })
    }

    /// Keys good for a request now.
    pub(crate) async fn keys(&self) -> Result<Keys, String> {
        let (source, held, renewing) = match self {
            Credentials::Static(k) => return Ok(k.clone()),
            Credentials::Lapsing {
                source,
                held,
                renewing,
            } => (source, held, renewing),
        };
        let held = || held.lock().unwrap_or_else(|e| e.into_inner());
        let settled = |next| match next {
            Next::Use(k) => Some(Ok(k)),
            Next::Refuse(why) => Some(Err(format!("{}: {why}", source.name()))),
            Next::Ask => None,
        };
        if let Some(done) = settled(held().next(now())) {
            return done;
        }
        // one request asks the source; one whose keys are still good does not wait for it
        let _renewing = match renewing.try_lock() {
            Ok(g) => g,
            Err(_) => {
                let good = held().good(now().wall);
                match good {
                    Some(k) => return Ok(k),
                    None => renewing.lock().await,
                }
            }
        };
        // (another may have renewed them meanwhile)
        if let Some(done) = settled(held().next(now())) {
            return done;
        }
        let got = source.fetch().await;
        let got = held().took(now(), got);
        got.map_err(|why| format!("{}: {why}", source.name()))
    }
}

impl Source {
    fn of(s: &Settings) -> Result<Source, String> {
        let get = s.get;
        if let Some(token_file) = get("web_identity_token_file") {
            let role_arn = get("role_arn").ok_or("aws_web_identity_token_file: no aws_role_arn")?;
            let sts = get("sts_endpoint")
                .unwrap_or_else(|| format!("https://sts.{}.amazonaws.com", s.region));
            return Ok(Source::WebIdentity {
                sts: at(&sts, s.env)?.0,
                token_file: token_file.into(),
                role_arn,
                session: get("role_session_name").unwrap_or_else(|| "WebIdentitySession".into()),
            });
        }
        let container = match (get("container_relative_uri"), get("container_full_uri")) {
            (Some(relative), _) => Some(format!("http://169.254.170.2{relative}")),
            (None, Some(full)) => Some(full),
            (None, None) => None,
        };
        if let Some(url) = container {
            let (https, host, ..) =
                crate::s3::endpoint(&url).ok_or_else(|| format!("not an endpoint: {url}"))?;
            if !https && !container_host(host) {
                return Err(format!(
                    "aws_container_credentials_full_uri: {url}: plain http only to this machine or its agent's address; https for any other host"
                ));
            }
            let (at, path) = at(&url, s.env)?;
            return Ok(Source::Container {
                at,
                path: if path.is_empty() { "/".into() } else { path },
                token_file: get("container_token_file").map(Into::into),
            });
        }
        let metadata = get("metadata_endpoint").unwrap_or_else(|| "http://169.254.169.254".into());
        let v1 = match get("imdsv1_fallback")
            .map(|v| v.to_ascii_lowercase())
            .as_deref()
        {
            None | Some("false" | "0" | "no" | "off") => false,
            Some("true" | "1" | "yes" | "on") => true,
            Some(v) => return Err(format!("aws_imdsv1_fallback: neither true nor false: {v}")),
        };
        Ok(Source::Instance {
            at: at(&metadata, s.env)?.0,
            v1,
        })
    }

    /// What the source is, for an error.
    fn name(&self) -> String {
        match self {
            Source::WebIdentity { sts, .. } => format!("a web identity at {}", sts.shown),
            Source::Container { at, .. } => format!("the container's keys at {}", at.shown),
            Source::Instance { at, .. } => format!("the instance's keys at {}", at.shown),
        }
    }

    async fn fetch(&self) -> Result<Keys, String> {
        match self {
            Source::WebIdentity {
                sts,
                token_file,
                role_arn,
                session,
            } => {
                let token = std::fs::read_to_string(token_file)
                    .map_err(|e| format!("{}: {e}", token_file.display()))?;
                let form = crate::sigv4::query_string(&[
                    ("Action", "AssumeRoleWithWebIdentity"),
                    ("DurationSeconds", "3600"),
                    ("RoleArn", role_arn),
                    ("RoleSessionName", session),
                    ("Version", "2011-06-15"),
                    ("WebIdentityToken", token.trim()),
                ]);
                let headers = [("Content-Type", "application/x-www-form-urlencoded")];
                let body = ask(sts, "POST", "/", &headers, form.as_bytes()).await?;
                from_sts(&body).ok_or_else(|| "an answer with no keys".into())
            }
            Source::Container {
                at,
                path,
                token_file,
            } => {
                let token = match token_file {
                    Some(f) => Some(
                        std::fs::read_to_string(f).map_err(|e| format!("{}: {e}", f.display()))?,
                    ),
                    None => None,
                };
                let mut headers = vec![];
                if let Some(t) = &token {
                    headers.push(("Authorization", t.trim()));
                }
                let body = ask(at, "GET", path, &headers, b"").await?;
                from_json(&body).ok_or_else(|| "an answer with no keys".into())
            }
            Source::Instance { at, v1 } => {
                let ttl = [("X-aws-ec2-metadata-token-ttl-seconds", "21600")];
                let token = match ask(at, "PUT", "/latest/api/token", &ttl, b"").await {
                    Ok(t) => Some(String::from_utf8_lossy(&t).trim().to_string()),
                    Err(_) if *v1 => None,
                    Err(e) => return Err(format!("no IMDSv2 token: {e}")),
                };
                let mut headers = vec![];
                if let Some(t) = &token {
                    headers.push(("X-aws-ec2-metadata-token", t.as_str()));
                }
                let roles = "/latest/meta-data/iam/security-credentials/";
                let role = ask(at, "GET", roles, &headers, b"").await?;
                let role = String::from_utf8_lossy(&role);
                let role = role.lines().next().map(str::trim).unwrap_or_default();
                if role.is_empty() || !role.bytes().all(|b| b.is_ascii_graphic() && b != b'/') {
                    return Err("no role of the instance".into());
                }
                let body = ask(at, "GET", &format!("{roles}{role}"), &headers, b"").await?;
                from_json(&body).ok_or_else(|| "an answer with no keys".into())
            }
        }
    }
}

/// The body of a 200 answer to one request.
async fn ask(
    at: &At,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Result<Vec<u8>, String> {
    let r = (at.client.send(method, path, headers, body).await).map_err(|e| e.to_string())?;
    let status = r.head.status;
    let body = r.body(MOST).await.map_err(|e| e.to_string())?;
    match status {
        200 => Ok(body.to_vec()),
        s => Err(format!("{method} {path} answered {s}")),
    }
}

/// Keys of a container's or the instance's answer.
pub(crate) fn from_json(body: &[u8]) -> Option<Keys> {
    let v: serde_json::Value = serde_json::from_slice(body).ok()?;
    let text = |name: &str| v.get(name)?.as_str().map(str::to_string);
    keys(
        text("AccessKeyId"),
        text("SecretAccessKey"),
        text("Token"),
        text("Expiration"),
    )
}

/// Keys of STS's answer.
pub(crate) fn from_sts(body: &[u8]) -> Option<Keys> {
    let at = "AssumeRoleWithWebIdentityResponse/AssumeRoleWithWebIdentityResult/Credentials/";
    let (mut id, mut secret, mut token, mut expires) = (None, None, None, None);
    crate::xml::walk(&String::from_utf8_lossy(body), |p, v| {
        let Some(field) = p.strip_prefix(at) else {
            return;
        };
        match field {
            "AccessKeyId" => id = v,
            "SecretAccessKey" => secret = v,
            "SessionToken" => token = v,
            "Expiration" => expires = v,
            _ => {}
        }
    })?;
    keys(id, secret, token, expires)
}

fn keys(
    key_id: Option<String>,
    secret: Option<String>,
    token: Option<String>,
    expires: Option<String>,
) -> Option<Keys> {
    let (key_id, secret) = (key_id?, secret?);
    (!key_id.is_empty() && !secret.is_empty()).then_some(())?;
    Some(Keys {
        key_id,
        secret,
        token: token.filter(|t| !t.is_empty()),
        expires: Some(Time::parse_iso(&expires?)?.0),
    })
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn at(key_id: &str, secret: &str, token: &str, expires: i64) -> Keys {
        Keys {
            key_id: key_id.into(),
            secret: secret.into(),
            token: Some(token.into()),
            expires: Some(expires),
        }
    }

    fn iso(ms: i64) -> String {
        let s = Time(ms).sigv4();
        let (d, t) = (&s[..8], &s[9..15]);
        format!(
            "{}-{}-{}T{}:{}:{}Z",
            &d[..4],
            &d[4..6],
            &d[6..],
            &t[..2],
            &t[2..4],
            &t[4..]
        )
    }

    proptest! {
        /// Why: a request is signed only with keys that are good while it is under way; keys are
        /// asked for again only within `RENEW` of their end, a source that fails costs nothing
        /// while the keys held are still good, and one that failed is not asked again until its
        /// pause is over (doubled at each failure, up to `MOST_PAUSE`).
        #[test]
        fn keys_are_good_renewed_late_and_kept_through_a_failure(
            steps in prop::collection::vec(
                (0i64..600_000, prop::option::of(0i64..7_200_000), prop::option::of(-3_600_000i64..3_600_000)),
                1..40,
            ),
        ) {
            let mut held = Held::default();
            // the monotonic clock, and the wall clock's distance from it, set back or on at times
            let (mut mono, mut skew) = (1_000_000_000, 0);
            // the reference: when the keys held lapse, and the last failure's time and pause
            let (mut lapses, mut failed): (Option<i64>, Option<(i64, i64)>) = (None, None);
            for (n, (wait, lasts, set)) in steps.into_iter().enumerate() {
                mono += wait % 3 * [1, 700, 200_000][n % 3];
                skew += set.unwrap_or(0);
                let now = mono + skew;
                let at_now = When { wall: now, mono };
                let due = lapses.is_none_or(|e| e <= now + RENEW);
                let paused = failed.is_some_and(|(at, pause)| mono < at + pause);
                let got = match held.next(at_now) {
                    Next::Ask => {
                        prop_assert!(due && !paused, "asked at {}", now);
                        let answer = match lasts {
                            Some(l) => Ok(at("id", "secret", &n.to_string(), now + l)),
                            None => Err("down".to_string()),
                        };
                        match lasts.filter(|l| MARGIN < *l) {
                            Some(l) => (lapses, failed) = (Some(now + l), None),
                            None => {
                                let pause = failed.map_or(PAUSE, |(_, p)| (p * 2).min(MOST_PAUSE));
                                failed = Some((mono, pause));
                            }
                        }
                        held.took(at_now, answer)
                    }
                    Next::Use(k) => {
                        prop_assert!(!due || paused, "not asked at {}", now);
                        Ok(k)
                    }
                    Next::Refuse(why) => {
                        prop_assert!(!due || paused, "not asked at {}", now);
                        Err(why)
                    }
                };
                let good = lapses.filter(|e| now + MARGIN < *e);
                match (&got, good) {
                    (Ok(k), Some(e)) => prop_assert_eq!(k.expires, Some(e)),
                    (Err(_), None) => {}
                    _ => prop_assert!(false, "{:?} against {:?}", got, good),
                }
            }
        }

        /// Why: the keys a container, the instance or STS answer with are read whole, and an
        /// answer cut or without a field is no keys.
        #[test]
        fn an_answer_s_keys_are_read_whole_or_not_at_all(
            id in "AKIA[A-Z0-9]{8,16}",
            secret in "[a-z]{16,40}",
            token in "[A-Za-z0-9/+=]{0,40}",
            secs in 0i64..4_000_000_000,
            cut in any::<prop::sample::Index>(),
        ) {
            let expires = iso(secs * 1000);
            let want = at(&id, &secret, &token, secs * 1000);
            let want = Keys { token: want.token.filter(|t| !t.is_empty()), ..want };
            let json = format!(
                r#"{{"AccessKeyId":"{id}","SecretAccessKey":"{secret}","Token":"{token}","Expiration":"{expires}"}}"#
            );
            prop_assert_eq!(from_json(json.as_bytes()), Some(want.clone()));
            let sts = format!(
                "<?xml version=\"1.0\"?><AssumeRoleWithWebIdentityResponse>\
                 <AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>{id}</AccessKeyId>\
                 <SecretAccessKey>{secret}</SecretAccessKey><SessionToken>{token}</SessionToken>\
                 <Expiration>{expires}</Expiration></Credentials>\
                 </AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>"
            );
            prop_assert_eq!(from_sts(sts.as_bytes()), Some(want.clone()));
            let n = cut.index(json.len());
            prop_assert_eq!(from_json(&json.as_bytes()[..n]), None);
            let n = cut.index(sts.len());
            prop_assert_eq!(from_sts(&sts.as_bytes()[..n]), None);
            for gone in ["AccessKeyId", "SecretAccessKey", "Expiration"] {
                let without = json.replace(gone, "Other");
                prop_assert_eq!(from_json(without.as_bytes()), None);
                let without = sts.replace(gone, "Other");
                prop_assert_eq!(from_sts(without.as_bytes()), None);
            }
            // (no key shows in what is printed)
            let shown = format!("{want:?}");
            prop_assert!(!shown.contains(&secret) && !shown.contains(&id), "{}", shown);
        }
    }

    fn of(settings: &[(&str, &str)]) -> Result<Credentials, String> {
        let get = |name: &str| {
            let found = settings.iter().find(|(n, _)| *n == name);
            found.map(|(_, v)| v.to_string())
        };
        Credentials::of(&Settings {
            get: &get,
            region: "eu-west-1",
            env: &|_| None,
        })
    }

    /// Why: an operator reads where the node looked for its keys; ECS names the container's
    /// endpoint by its path alone, and STS is the region's.
    #[test]
    fn a_source_is_named_by_where_it_is() {
        let name = |c: Result<Credentials, String>| match c.unwrap() {
            Credentials::Lapsing { source, .. } => source.name(),
            Credentials::Static(_) => "static".into(),
        };
        let relative = of(&[("container_relative_uri", "/v2/credentials/x")]);
        assert_eq!(
            name(relative),
            "the container's keys at http://169.254.170.2"
        );
        let web = of(&[("web_identity_token_file", "/t"), ("role_arn", "r")]);
        assert_eq!(
            name(web),
            "a web identity at https://sts.eu-west-1.amazonaws.com"
        );
        assert_eq!(
            name(of(&[])),
            "the instance's keys at http://169.254.169.254"
        );
        // (a name TLS cannot take stops the start)
        let bad = of(&[("container_full_uri", "https://a..b/c")]).err();
        assert!(bad.is_some_and(|e| e.contains("a..b")));
    }

    /// Why: a container's token goes in plain HTTP only to the machine itself (loopback, or the
    /// addresses ECS and EKS give their agents), and over TLS anywhere else: a full URI of
    /// another host in plain HTTP stops the node at its start. ECS's relative URI, where both
    /// are set, is the one taken, as the AWS SDKs take it.
    #[test]
    fn a_container_s_token_goes_in_plain_http_only_to_the_machine() {
        let name = |c: Result<Credentials, String>| match c {
            Ok(Credentials::Lapsing { source, .. }) => Ok(source.name()),
            Ok(Credentials::Static(_)) => Ok("static".into()),
            Err(e) => Err(e),
        };
        let both = of(&[
            ("container_relative_uri", "/v2/credentials/x"),
            ("container_full_uri", "https://agent.example/c"),
        ]);
        assert_eq!(
            name(both).unwrap(),
            "the container's keys at http://169.254.170.2"
        );
        for url in [
            "http://127.0.0.1:9/c",
            "http://127.1.2.3/c",
            "http://localhost:9/c",
            "http://[::1]:9/c",
            "http://169.254.170.2/v1",
            "http://169.254.170.23/v1/credentials",
            "http://[fd00:ec2::23]/v1/credentials",
            "https://10.0.0.1/c",
            "https://agent.example/c",
        ] {
            assert!(of(&[("container_full_uri", url)]).is_ok(), "{url}");
        }
        for url in [
            "http://10.0.0.1/c",
            "http://agent.example/c",
            "http://169.254.169.254/c",
            "http://127.0.0.1.example/c",
        ] {
            let e = name(of(&[("container_full_uri", url)])).unwrap_err();
            assert!(e.contains(url) && e.contains("https"), "{url}: {e}");
        }
    }

    /// Why: the machine's own endpoints (the instance's, a task's, loopback) are reached through
    /// no proxy; any other through the environment's.
    #[test]
    fn a_link_local_endpoint_is_reached_through_no_proxy() {
        let env = |name: &str| (name == "HTTP_PROXY").then(|| "http://proxy:3128".to_string());
        for (url, through) in [
            ("http://169.254.169.254", false),
            ("http://[fd00:ec2::254]", false),
            ("http://127.0.0.1:8080", false),
            ("http://[::1]:8080", false),
            ("http://localhost:8080", false),
            ("http://10.0.0.1:8080", true),
        ] {
            let shown = format!("{:?}", super::at(url, &env).unwrap().0.client);
            assert_eq!(shown.contains("through"), through, "{url}: {shown}");
        }
    }

    /// Why: keys are renewed once no more than `RENEW` of them is left, the last instant
    /// included; a failed source is paused `PAUSE`, doubled up to `MOST_PAUSE`; what prints of
    /// keys is when they lapse, and no key; an answer with an empty key or secret is no keys.
    #[test]
    fn keys_at_their_edges() {
        let w = |t| When { wall: t, mono: t };
        let now = 1_000_000_000;
        let mut held = Held {
            keys: Some(at("old", "s", "t", now + RENEW)),
            failed: None,
        };
        assert_eq!(held.next(w(now)), Next::Ask);
        assert_eq!(
            held.next(w(now - 1)),
            Next::Use(at("old", "s", "t", now + RENEW))
        );
        let got = held.took(w(now), Ok(at("new", "s", "t", now + 3_600_000)));
        assert_eq!(got.unwrap().key_id, "new");
        // failures: paused, the pause doubled up to its most, and kept keys used meanwhile
        let mut held = Held::default();
        let mut t = now;
        for secs in [1, 2, 4, 8, 16, 32, 60, 60, 60] {
            let pause = secs * 1000;
            assert_eq!(held.next(w(t)), Next::Ask);
            assert!(held.took(w(t), Err("down".into())).is_err());
            assert_eq!(held.next(w(t + pause - 1)), Next::Refuse("down".into()));
            t += pause;
        }
        let lasting = at("k", "s", "t", t + MARGIN + 10);
        assert!(held.took(w(t), Ok(lasting.clone())).is_ok());
        assert_eq!(held.failed, None, "a success ends the pause");
        assert_eq!(held.next(w(t)), Next::Ask, "within RENEW: asked");
        let _ = held.took(w(t), Err("down".into()));
        assert_eq!(held.next(w(t + 1)), Next::Use(lasting.clone()));
        assert_eq!(held.good(t + 10), None, "within MARGIN: none");
        // a pause is timed by the monotonic clock: a wall clock set on an hour ends none
        let mut held = Held::default();
        let _ = held.took(When { wall: now, mono: 0 }, Err("down".into()));
        let later = When {
            wall: now + 3_600_000,
            mono: PAUSE - 1,
        };
        assert_eq!(held.next(later), Next::Refuse("down".into()));
        let set_back = When {
            wall: now - 3_600_000,
            mono: PAUSE,
        };
        assert_eq!(held.next(set_back), Next::Ask);
        assert_eq!(
            format!("{:?}", at("id", "s", "t", 7)),
            "Keys { expires: Some(7) }"
        );
        for (id, secret) in [("", "s"), ("id", "")] {
            let json = format!(
                r#"{{"AccessKeyId":"{id}","SecretAccessKey":"{secret}","Expiration":"2030-01-01T00:00:00Z"}}"#
            );
            assert_eq!(from_json(json.as_bytes()), None, "{json}");
        }
    }

    /// Why: keys that never lapse are not asked for again.
    #[test]
    fn static_keys_are_never_renewed() {
        let keys = Keys {
            expires: None,
            ..at("id", "s", "t", 0)
        };
        let held = Held {
            keys: Some(keys.clone()),
            failed: None,
        };
        let late = When {
            wall: i64::MAX / 2,
            mono: 0,
        };
        assert_eq!(held.next(late), Next::Use(keys));
    }
}
