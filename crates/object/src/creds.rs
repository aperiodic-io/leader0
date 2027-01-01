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
        held: tokio::sync::Mutex<Option<Keys>>,
    },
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
    // (a link-local endpoint is the machine's own, reached through no proxy)
    let local = host.starts_with("169.254.") || host.starts_with("fd00:ec2::");
    let proxy = match local {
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
            },
        })
    }

    /// Keys good for a request now.
    pub(crate) async fn keys(&self) -> Result<Keys, String> {
        let (source, held) = match self {
            Credentials::Static(k) => return Ok(k.clone()),
            Credentials::Lapsing { source, held } => (source, held),
        };
        let mut held = held.lock().await;
        #[allow(clippy::disallowed_methods)] // the keys lapse by the machine's clock
        let now = Time::of(SystemTime::now()).0;
        let got = renewed(&mut held, now, source.fetch()).await;
        got.map_err(|e| format!("{}: {e}", source.name()))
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
        let container = match (get("container_full_uri"), get("container_relative_uri")) {
            (Some(full), _) => Some(full),
            (None, Some(relative)) => Some(format!("http://169.254.170.2{relative}")),
            (None, None) => None,
        };
        if let Some(url) = container {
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

/// `held` if it is not to be renewed at `now`; else what `fetch` gives, kept; else `held` while
/// it is still good.
async fn renewed(
    held: &mut Option<Keys>,
    now: i64,
    fetch: impl Future<Output = Result<Keys, String>>,
) -> Result<Keys, String> {
    let good_for = |k: &Keys, left: i64| k.expires.is_none_or(|e| now + left < e);
    if let Some(k) = held.as_ref().filter(|k| good_for(k, RENEW)) {
        return Ok(k.clone());
    }
    let e = match fetch.await {
        Ok(k) if good_for(&k, MARGIN) => {
            *held = Some(k.clone());
            return Ok(k);
        }
        // (keys of the source's that lapse too soon are no better than none)
        Ok(k) => format!("keys that lapse at {:?}", k.expires.map(Time)),
        Err(e) => e,
    };
    match held.as_ref().filter(|k| good_for(k, MARGIN)) {
        Some(k) => Ok(k.clone()),
        None => Err(e),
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
        /// asked for again only within `RENEW` of their end, and a source that fails costs
        /// nothing while the keys held are still good.
        #[test]
        fn keys_are_good_renewed_late_and_kept_through_a_failure(
            steps in prop::collection::vec((0i64..600_000, prop::option::of(0i64..7_200_000)), 1..40),
        ) {
            let run = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let (mut held, mut now, mut reference): (Option<Keys>, i64, Option<i64>) =
                (None, 1_000_000_000, None);
            for (n, (wait, lasts)) in steps.into_iter().enumerate() {
                now += wait;
                let asked = std::cell::Cell::new(false);
                let fetch = async {
                    asked.set(true);
                    match lasts {
                        Some(l) => Ok(at("id", "secret", &n.to_string(), now + l)),
                        None => Err("down".to_string()),
                    }
                };
                let got = run.block_on(renewed(&mut held, now, fetch));
                let due = reference.is_none_or(|e| e <= now + RENEW);
                prop_assert_eq!(asked.get(), due);
                let fresh = lasts.filter(|l| due && now + MARGIN < now + l);
                if fresh.is_some() {
                    reference = Some(now + fresh.unwrap());
                }
                let good = reference.filter(|e| now + MARGIN < *e);
                match (&got, good) {
                    (Ok(k), Some(e)) => prop_assert_eq!(k.expires, Some(e)),
                    (Err(_), None) => {}
                    _ => prop_assert!(false, "{:?} against {:?}", got, good),
                }
                if let Ok(k) = &got {
                    prop_assert!(k.expires.is_some_and(|e| now + MARGIN < e));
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

    /// Why: the machine's own endpoints (the instance's, a task's) are reached through no
    /// proxy; any other through the environment's.
    #[test]
    fn a_link_local_endpoint_is_reached_through_no_proxy() {
        let env = |name: &str| (name == "HTTP_PROXY").then(|| "http://proxy:3128".to_string());
        for (url, through) in [
            ("http://169.254.169.254", false),
            ("http://[fd00:ec2::254]", false),
            ("http://10.0.0.1:8080", true),
        ] {
            let shown = format!("{:?}", super::at(url, &env).unwrap().0.client);
            assert_eq!(shown.contains("through"), through, "{url}: {shown}");
        }
    }

    /// Why: keys are renewed once no more than `RENEW` of them is left, the last instant
    /// included; what prints of them is when they lapse, and no key; an answer with an empty
    /// key or secret is no keys.
    #[test]
    fn keys_at_their_edges() {
        let run = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let now = 1_000_000_000;
        let mut held = Some(at("old", "s", "t", now + RENEW));
        let got = run.block_on(renewed(&mut held, now, async {
            Ok(at("new", "s", "t", now + 3_600_000))
        }));
        assert_eq!(got.unwrap().key_id, "new");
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

    /// Why: keys that never lapse are not asked for again, and a source's error names it.
    #[test]
    fn static_keys_are_never_renewed() {
        let run = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut held = Some(Keys {
            expires: None,
            ..at("id", "s", "t", 0)
        });
        let got = run.block_on(renewed(&mut held, i64::MAX / 2, async {
            Err("asked".to_string())
        }));
        assert_eq!(got.unwrap().expires, None);
    }
}
