//! The tenant's CLI (`precog`, docs/SERVICE-PLAN.md G6): the HTTP door's requests from a
//! shell, for whoever holds a key. `PRECOG_URL` is the service and `PRECOG_KEY` the key
//! (never an argument: arguments are in `ps`).
//!
//! What it prints is the door's JSON, a line each, so that a script goes on from it: `read`
//! and `tail` print a page a line (`{"events": [...], "cursor": ...}`), and a page's cursor
//! is what `--cursor` takes. A refusal is an error that starts with its status.
use crate::http::percent_encode;
use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use reqwest::{Method, StatusCode};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// A tail that hears nothing this long is dead: the door says "nothing new" every 15 s.
const IDLE: Duration = Duration::from_secs(45);

/// Sessions on a Precog service. Set PRECOG_URL (the service) and PRECOG_KEY (your key);
/// PRECOG_CA (a PEM file) if the service's certificate is under a CA of your own.
#[derive(Parser)]
#[command(name = "precog", version)]
pub struct Cli {
    /// Seconds a request waits for the service's answer (a tail: for its first).
    #[arg(long, global = true, default_value_t = 60)]
    timeout_s: u64,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Appends one event: the file's bytes, or standard input's. Prints where it is stored.
    Append {
        stream: String,
        file: Option<PathBuf>,
    },
    /// Prints the stream's events from a position to its end, a page a line.
    Read {
        stream: String,
        /// A page's "cursor": the events after it (default: from the stream's start).
        #[arg(long, default_value = "")]
        cursor: String,
    },
    /// Prints the stream's events from a position, then each new one as it is stored, until
    /// interrupted. A connection that drops is opened again from the last page printed.
    Tail {
        stream: String,
        #[arg(long, default_value = "")]
        cursor: String,
    },
    /// Deletes the stream.
    Rm { stream: String },
    /// Prints the names of the streams under a prefix (the key's own, if it has one).
    Ls { prefix: Option<String> },
    /// Prints what the tenant used, and the last sample of what it stores.
    Usage,
}

/// The door answered with an error: the answer is its last word if it is the client's doing.
#[derive(Debug)]
struct Refused(StatusCode, String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.0, self.1)
    }
}

impl std::error::Error for Refused {}

/// Where the service is, and how it is reached.
struct Door {
    base: String,
    /// `host:port` (for error context and tests).
    at: String,
    client: reqwest::Client,
    key: String,
    /// How long a request waits for its answer's head.
    answer: Duration,
}

/// The server-sent messages that are complete in `held`, each `(event, id, data)`, taken
/// out of it: what is left is the start of a message still on its way.
pub fn messages(held: &mut Vec<u8>) -> Vec<(String, String, String)> {
    let mut out = vec![];
    while let Some(end) = held.windows(2).position(|w| w == b"\n\n") {
        let block: Vec<u8> = held.drain(..end + 2).collect();
        let (mut event, mut id, mut data) = Default::default();
        for line in String::from_utf8_lossy(&block).lines() {
            match line.split_once(": ") {
                Some(("event", v)) => event = v.to_string(),
                Some(("id", v)) => id = v.to_string(),
                Some(("data", v)) => data = Some(v.to_string()),
                _ => {}
            }
        }
        if let Some(data) = data {
            out.push((event, id, data));
        }
    }
    out
}

impl Door {
    fn new(url: &str, key: &str, ca: Option<&Path>) -> Result<Door> {
        let bad =
            || format!("PRECOG_URL is http://host[:port] or https://host[:port], not {url:?}");
        ensure!(
            url.starts_with("http://") || url.starts_with("https://"),
            "{}",
            bad()
        );
        let parsed = reqwest::Url::parse(url).with_context(bad)?;
        let host = parsed.host_str().with_context(bad)?;
        ensure!(
            matches!(parsed.path(), "" | "/")
                && parsed.query().is_none()
                && parsed.fragment().is_none()
                && parsed.username().is_empty()
                && parsed.password().is_none(),
            "PRECOG_URL has no path: {url:?}"
        );
        let port = parsed.port_or_known_default().with_context(bad)?;
        let at = format!("{host}:{port}");
        let tls = parsed.scheme() == "https";
        let base = format!("{}://{at}", parsed.scheme());
        let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
        let mut builder = reqwest::Client::builder();
        if tls && let Some(ca) = ca {
            let pem = std::fs::read(ca)
                .with_context(|| format!("the CAs in {} (PRECOG_CA)", ca.display()))?;
            let certs = reqwest::Certificate::from_pem_bundle(&pem)
                .with_context(|| format!("the CAs in {} (PRECOG_CA)", ca.display()))?;
            ensure!(!certs.is_empty(), "no certificate in {}", ca.display());
            builder = builder.tls_certs_only(certs);
        }
        Ok(Door {
            base,
            at,
            client: builder.build()?,
            key: key.into(),
            answer: Duration::from_secs(60),
        })
    }

    /// One request: the answer if it is 200, else `Refused`.
    async fn ask(&self, method: Method, path: &str, body: Vec<u8>) -> Result<reqwest::Response> {
        // (a service that takes the connection and says nothing must not hold a script)
        let send = self
            .client
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(&self.key)
            .body(body)
            .send();
        let res = tokio::time::timeout(self.answer, send)
            .await
            .with_context(|| format!("no answer in {} s", self.answer.as_secs()))?
            .with_context(|| format!("connect to {}", self.at))?;
        if res.status() == StatusCode::OK {
            return Ok(res);
        }
        let status = res.status();
        let said = res.bytes().await?;
        let why = serde_json::from_slice::<serde_json::Value>(&said).ok();
        let why = why.and_then(|v| Some(v.get("error")?.as_str()?.to_string()));
        Err(Refused(status, why.unwrap_or_default()).into())
    }

    async fn json(&self, method: Method, path: &str, body: Vec<u8>) -> Result<serde_json::Value> {
        let res = self.ask(method, path, body).await?;
        let said = res.bytes().await?;
        Ok(serde_json::from_slice(&said)?)
    }

    /// A GET, which changes nothing: sent again while the door is busy (429) or has no node
    /// to ask for now (502, 503), as a tail is. Never an append or a delete: either may have
    /// been applied when its answer says 503.
    async fn get(&self, path: &str) -> Result<serde_json::Value> {
        let mut tries = 0;
        loop {
            let said = self.json(Method::GET, path, vec![]).await;
            let busy = |e: &anyhow::Error| {
                let status = e.downcast_ref::<Refused>().map(|Refused(s, _)| s.as_u16());
                matches!(status, Some(429 | 502 | 503))
            };
            match said {
                Err(e) if tries < 5 && busy(&e) => {
                    eprintln!("precog: {e:#}: trying again");
                    tokio::time::sleep(Duration::from_millis(200 << tries)).await;
                    tries += 1;
                }
                said => return said,
            }
        }
    }
}

impl Cli {
    /// Does what was asked at the service `url` as `key`, and prints the answer to `out`.
    /// `input`: standard input, an event appended with no file named.
    pub async fn run(
        self,
        url: &str,
        key: &str,
        ca: Option<&Path>,
        input: &mut impl std::io::Read,
        out: &mut impl Write,
    ) -> Result<()> {
        let mut door = Door::new(url, key, ca)?;
        door.answer = Duration::from_secs(self.timeout_s);
        if let Cmd::Append { stream, .. }
        | Cmd::Read { stream, .. }
        | Cmd::Tail { stream, .. }
        | Cmd::Rm { stream } = &self.cmd
        {
            // (anything that resolves a path on the way would reach another stream)
            let dots = stream.split('/').any(|part| part == "." || part == "..");
            anyhow::ensure!(
                !dots,
                "a stream name with a \".\" or \"..\" segment: {stream}"
            );
        }
        let of = |stream: &str| format!("/v1/streams/{}", percent_encode(stream));
        match self.cmd {
            Cmd::Append { stream, file } => {
                let body = match file {
                    Some(f) => std::fs::read(&f).with_context(|| format!("{}", f.display()))?,
                    None => {
                        let mut body = vec![];
                        input.read_to_end(&mut body)?;
                        body
                    }
                };
                let path = format!("{}/events", of(&stream));
                writeln!(out, "{}", door.json(Method::POST, &path, body).await?)?;
            }
            Cmd::Read { stream, mut cursor } => loop {
                let path = format!("{}/events?cursor={}", of(&stream), percent_encode(&cursor));
                let page = door.get(&path).await?;
                if page["events"].as_array().is_none_or(Vec::is_empty) {
                    break;
                }
                writeln!(out, "{page}")?;
                cursor = page["cursor"].as_str().context("a page's cursor")?.into();
            },
            Cmd::Tail { stream, mut cursor } => loop {
                let path = format!("{}/tail?cursor={}", of(&stream), percent_encode(&cursor));
                match door.ask(Method::GET, &path, vec![]).await {
                    Ok(mut res) => {
                        let mut held = vec![];
                        // until the connection ends, says nothing for too long, or the door
                        // ends the tail by saying why (the next answer says if for good)
                        'open: while let Ok(Ok(Some(chunk))) =
                            tokio::time::timeout(IDLE, res.chunk()).await
                        {
                            held.extend_from_slice(&chunk);
                            for (event, id, data) in messages(&mut held) {
                                if event == "error" {
                                    break 'open;
                                }
                                writeln!(out, "{data}")?;
                                cursor = id;
                            }
                        }
                    }
                    Err(e) => match e.downcast_ref::<Refused>() {
                        Some(Refused(status, _))
                            if status.is_client_error()
                                && *status != StatusCode::TOO_MANY_REQUESTS =>
                        {
                            return Err(e);
                        }
                        _ => eprintln!("precog: {e:#}: trying again"),
                    },
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            },
            Cmd::Rm { stream } => {
                let said = door.json(Method::DELETE, &of(&stream), vec![]).await?;
                writeln!(out, "{said}")?;
            }
            Cmd::Ls { prefix } => {
                let prefix =
                    prefix.map_or(String::new(), |p| format!("prefix={}&", percent_encode(&p)));
                let mut after = String::new();
                loop {
                    let path = format!("/v1/streams?{prefix}after={}", percent_encode(&after));
                    let page = door.get(&path).await?;
                    let names = page["streams"].as_array().context("streams")?;
                    for name in names {
                        writeln!(out, "{}", name.as_str().context("a stream's name")?)?;
                    }
                    match (names.last().and_then(|n| n.as_str()), page["more"] == true) {
                        (Some(last), true) => after = last.into(),
                        _ => break,
                    }
                }
            }
            Cmd::Usage => {
                let said = door.get("/v1/usage").await?;
                writeln!(out, "{said}")?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    /// Why: the URL is the first thing a tenant types. It must reach the port it names, or
    /// the scheme's own, and anything else must be refused with the URL in the error and
    /// not dialled as something it is not.
    #[test]
    fn a_url_is_a_host_and_its_port_or_the_scheme_s_and_anything_else_is_refused() {
        let at =
            |url: &str| Door::new(url, "k", None).map(|d| (d.at, d.base.starts_with("https://")));
        let plain = |at: &str| (at.to_string(), false);
        assert_eq!(at("http://door.example").unwrap(), plain("door.example:80"));
        assert_eq!(
            at("http://door.example:8080/").unwrap(),
            plain("door.example:8080")
        );
        assert_eq!(at("http://127.0.0.1:9").unwrap(), plain("127.0.0.1:9"));
        assert_eq!(at("http://[::1]").unwrap(), plain("[::1]:80"));
        assert_eq!(at("http://[::1]:8080/").unwrap(), plain("[::1]:8080"));
        assert_eq!(
            at("https://[::1]:8443").unwrap(),
            ("[::1]:8443".to_string(), true)
        );
        for bad in [
            "door.example",
            "ftp://door",
            "http://",
            "http:///",
            "http://door/v1",
        ] {
            let said = at(bad).map(|_| ()).unwrap_err().to_string();
            assert!(said.contains("PRECOG_URL") && said.contains(bad), "{said}");
        }
        // https: the CAs of a file, and the scheme's port; a file with none is refused
        let dir = tempfile::tempdir().unwrap();
        let none = dir.path().join("none.pem");
        std::fs::write(&none, "").unwrap();
        let said = Door::new("https://door.example", "k", Some(&none)).map(|_| ());
        assert!(said.unwrap_err().to_string().contains("no certificate"));
        let missing = Door::new("https://door.example", "k", Some(&dir.path().join("x")));
        assert!(format!("{:#}", missing.map(|_| ()).unwrap_err()).contains("PRECOG_CA"));
    }

    proptest! {
        /// Why: the network cuts an event stream anywhere, inside a character too. However
        /// it is cut, the pages printed are the ones sent, in order, each with its position,
        /// and half a message is none.
        #[test]
        fn messages_come_out_the_same_however_the_bytes_are_cut(
            sent in prop::collection::vec(("(error)?", "[a-zA-Z0-9_-]{0,12}", "[^\n\r]{0,40}", any::<bool>()), 0..8),
            cuts in prop::collection::vec(any::<prop::sample::Index>(), 0..6),
            tail in "(id: x\ndata: half)?",
        ) {
            let mut stream = String::new();
            for (event, id, data, quiet) in &sent {
                if *quiet {
                    stream.push_str(": nothing new\n\n");
                }
                if !event.is_empty() {
                    stream.push_str(&format!("event: {event}\n"));
                }
                stream.push_str(&format!("id: {id}\ndata: {data}\n\n"));
            }
            stream.push_str(&tail);
            let bytes = stream.as_bytes();
            let mut cuts: Vec<usize> = cuts.iter().map(|c| c.index(bytes.len() + 1)).collect();
            cuts.sort();
            let (mut held, mut got, mut from) = (vec![], vec![], 0);
            for cut in cuts.into_iter().chain([bytes.len()]) {
                held.extend_from_slice(&bytes[from..cut]);
                got.extend(messages(&mut held));
                from = cut;
            }
            let want: Vec<_> = sent.into_iter().map(|(e, i, d, _)| (e, i, d)).collect();
            prop_assert_eq!(got, want);
            prop_assert_eq!(held, tail.as_bytes());
        }
    }
}
