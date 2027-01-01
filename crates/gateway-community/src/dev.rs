//! `leader0-gateway-community dev` (docs/QUICKSTART.md, "On your machine"): a node and the HTTP
//! door with no config. The node is a process of its own (`NODE`), found beside this binary or on
//! PATH, that `dev` starts and ends with. It keeps its data under `./.leader0/node` and listens on
//! a loopback port of its own; its config is `./.leader0/node.json` and its log
//! `./.leader0/node.log`. The door listens on `127.0.0.1:8080`, and a non-loopback address only
//! with `--listen`. One token reaches the streams under `dev/`: the first run makes it and keeps
//! it in `./.leader0/token`, so a restart serves the same clients.
use anyhow::{Context, Result};
use leader0_gateway::Config;
use leader0_wire::serve::{TokenConfig, private_dir, private_file};
use std::ffi::OsString;
use std::net::SocketAddr;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use tokio::process::{Child, Command};
use tokio::sync::mpsc::Receiver;

/// Where a dev run keeps its data, under the directory it runs in.
pub const DIR: &str = ".leader0";
/// The streams the dev token reaches.
pub const PREFIX: &str = "dev/";
/// The node `dev` starts: the cell's binary, as a cell of one node.
pub const NODE: &str = "leader0-node";
/// The lines of the node's log that `dev` prints when the node ends.
const TAIL: usize = 20;

/// Whether the door may listen at `http`: on a loopback address, or anywhere with `--listen`.
/// Anything else serves the token's streams to whoever reaches the machine, and is refused.
pub fn allowed(http: SocketAddr, listen: bool) -> Result<()> {
    anyhow::ensure!(
        listen || http.ip().is_loopback(),
        "{http} is not a loopback address: whoever reaches it with the token reads and writes \
         its streams. Add --listen to serve beyond this machine"
    );
    Ok(())
}

/// The node to start: `named` if given, else `NODE` beside this binary (`exe`), else on `path`.
pub fn find_node(named: Option<PathBuf>, exe: &Path, path: Option<OsString>) -> Result<PathBuf> {
    let beside = exe.with_file_name(NODE);
    let looked: Vec<PathBuf> = match named {
        Some(named) => vec![named],
        None => std::iter::once(beside)
            .chain((path.iter()).flat_map(|p| std::env::split_paths(p).map(|d| d.join(NODE))))
            .collect(),
    };
    // (absolute: a name alone would be looked for on PATH when started)
    let found = looked.iter().find(|p| p.is_file());
    let found = found.map(std::path::absolute).transpose()?;
    found.with_context(|| {
        format!(
            "no node binary at {}: install {NODE} beside this binary or on PATH (from a clone: \
             `cargo build -p leader0-cell`, with the profile this binary was built with), or name one with --node-bin",
            looked[0].display()
        )
    })
}

/// The node's config and the door's for a dev run under `dir`: the door at `http` holding
/// `token` for `PREFIX`, the node at `node` (a loopback port) holding `node_token`.
pub fn configs(
    dir: &Path,
    http: SocketAddr,
    node: SocketAddr,
    token: &str,
    node_token: &str,
) -> (serde_json::Value, Config) {
    let n = serde_json::json!({
        "id": 0,
        "domain": "dev",
        "data_dir": dir.join("node"),
        "token": node_token,
        "listen_tcp": node,
        "peers": [],
        "target_copies": 1,
        // (not the default 1 GiB, zero-filled at the first start and again for the spare)
        "segment_size": 64 << 20,
        // (the cell refuses a stream with no age limit: a week of a dev run's streams)
        "retention_ms": 7 * 24 * 3600 * 1000u64,
    });
    let cors: &[&str] = if http.ip().is_loopback() { &["*"] } else { &[] };
    let gw = serde_json::json!({
        "listen_http": http,
        "nodes": [format!("tcp://{node}")],
        "node_token": node_token,
        "tokens": [TokenConfig {
            token: token.into(),
            prefixes: vec![PREFIX.into()],
            read: true,
            write: true,
            append_bytes_per_s: None,
        }],
        "cors_origins": cors,
    });
    let gw = serde_json::from_value(gw).expect("a gateway's config");
    (n, gw)
}

/// The dev token under `dir`: the one a run before made, else a new one, kept owner-only.
pub fn token(dir: &Path) -> Result<String> {
    let file = dir.join("token");
    private_dir(dir).with_context(|| format!("make {}", dir.display()))?;
    if let Ok(kept) = std::fs::read_to_string(&file) {
        return Ok(kept.trim().into());
    }
    let made = format!("dev_{:032x}", rand::random::<u128>());
    private_file(&file, made.as_bytes())?;
    Ok(made)
}

/// A dev run: its node, where its door listens, and the token.
pub struct Dev {
    node: Child,
    log: PathBuf,
    pub http: SocketAddr,
    pub token: String,
}

/// In a child of `parent`, before its program starts: it is killed when its parent is, and does
/// not start if the parent is gone already (nothing would send the signal).
fn die_with(parent: u32) -> std::io::Result<()> {
    use rustix::process::{Pid, Signal, getppid, set_parent_process_death_signal};
    set_parent_process_death_signal(Some(Signal::KILL))?;
    if getppid().map(Pid::as_raw_nonzero).map(|p| p.get() as u32) != Some(parent) {
        return Err(std::io::ErrorKind::NotConnected.into());
    }
    Ok(())
}

/// Starts `bin serve` under `dir`: its log in `dir/node.log`, in a process group of its own (a
/// terminal's Ctrl-C reaches `dev` alone, which ends the node after its door), and killed by the
/// kernel if `dev` is, however that ends. Call it from the thread that lives as long as `dev`: the
/// kernel's signal follows the thread that spawned.
#[allow(unsafe_code)]
fn spawn(bin: &Path, dir: &Path, log: &Path) -> Result<Child> {
    // (appended to: a run before may have left why it ended, and a second `dev` here, refused by
    // the first's node, must not cut the first's log)
    let out = std::fs::File::options().create(true).append(true).open(log);
    let out = out.with_context(|| format!("write {}", log.display()))?;
    let mut c = Command::new(bin);
    c.arg("serve")
        .arg("--config")
        .arg(dir.join("node.json"))
        .stdout(out.try_clone()?)
        .stderr(out)
        .process_group(0)
        .kill_on_drop(true);
    let parent = std::process::id();
    // SAFETY: between fork and exec, `die_with` alone: two system calls, which are
    // async-signal-safe, and no allocation.
    unsafe { c.pre_exec(move || die_with(parent)) };
    c.spawn()
        .with_context(|| format!("start the node {}", bin.display()))
}

/// What `dev` says of a node that ended with `status`: that, and the end of its log.
fn ended(status: ExitStatus, log: &Path) -> String {
    let said = std::fs::read_to_string(log).unwrap_or_default();
    let lines: Vec<&str> = said.lines().collect();
    let tail = lines[lines.len().saturating_sub(TAIL)..].join("\n");
    format!(
        "the node ended ({status}); the end of {}:\n{tail}",
        log.display()
    )
}

/// What `dev` says of a node it stopped that ended with `status`: nothing of a clean drain.
fn failed(status: ExitStatus, log: &Path) -> Option<String> {
    (!status.success()).then(|| ended(status, log))
}

/// The status `dev` exits with when its node ended with `status`: the node's own, or 128 and the
/// signal that killed it, as a shell says it.
fn code(status: ExitStatus) -> i32 {
    (status.code()).unwrap_or_else(|| 128 + status.signal().unwrap_or(0))
}

/// Starts a dev run under `dir` with its door at `http` (`listen`: anywhere, else loopback
/// alone) and the node binary at `node_bin`, else the one `find_node` finds. Nothing is written
/// before the address is allowed and a node is found.
pub async fn start(
    dir: &Path,
    http: SocketAddr,
    listen: bool,
    node_bin: Option<PathBuf>,
) -> Result<Dev> {
    allowed(http, listen)?;
    let exe = std::env::current_exe().context("where this binary is")?;
    let bin = find_node(node_bin, &exe, std::env::var_os("PATH"))?;
    let token = token(dir)?;
    // the node's port, held until the node listens on it (`SO_REUSEADDR` on both lets it)
    let held = tokio::net::TcpSocket::new_v4()?;
    held.set_reuseaddr(true)?;
    held.bind(([127, 0, 0, 1], 0).into())?;
    let at = held.local_addr()?;
    let node_token = format!("{:032x}", rand::random::<u128>());
    let (node, gw) = configs(dir, http, at, &token, &node_token);
    private_file(&dir.join("node.json"), &serde_json::to_vec_pretty(&node)?)?;
    let log = dir.join("node.log");
    let mut node = spawn(&bin, dir, &log)?;
    // (no deadline: a node with much to recover takes long, and one that ends is said)
    while tokio::net::TcpStream::connect(at).await.is_err() {
        if let Some(status) = node.try_wait()? {
            anyhow::bail!("{}", ended(status, &log));
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    drop(held);
    let doors = leader0_gateway::open(gw, crate::PRODUCTS)
        .await
        .context("the door")?;
    let http = doors.http.expect("the HTTP door listens");
    Ok(Dev {
        node,
        log,
        http,
        token,
    })
}

impl Dev {
    /// Serves until `stop` says so or the node ends, and gives the status to exit with. The first
    /// stop drains the node (SIGTERM, which it takes for that) while the door goes on, so that
    /// requests under way are answered; a second kills it (everything acknowledged is on disk).
    pub async fn serve(mut self, mut stop: Receiver<()>) -> Result<i32> {
        let status = tokio::select! {
            status = self.node.wait() => {
                let status = status?;
                eprintln!("{}", ended(status, &self.log));
                return Ok(code(status));
            }
            _ = stop.recv() => {
                let pid = self.node.id().and_then(|p| rustix::process::Pid::from_raw(p as i32));
                if let Some(pid) = pid {
                    rustix::process::kill_process(pid, rustix::process::Signal::TERM)?;
                }
                tokio::select! {
                    status = self.node.wait() => status?,
                    _ = stop.recv() => {
                        self.node.kill().await?;
                        return Ok(0);
                    }
                }
            }
        };
        if let Some(said) = failed(status, &self.log) {
            eprintln!("{said}");
        }
        Ok(code(status))
    }

    /// The door's URL, as a client on this machine reaches it.
    pub fn url(&self) -> String {
        let mut at = self.http;
        if at.ip().is_unspecified() {
            at.set_ip(std::net::Ipv4Addr::LOCALHOST.into());
        }
        format!("http://{at}")
    }

    /// What `leader0-gateway dev` prints: the variables the quickstart and the `leader0`
    /// command read, and the viewer's link.
    pub fn banner(&self) -> String {
        let url = self.url();
        format!(
            "leader0 dev: a node under ./{DIR} and its door at {url}\n\n\
             export LEADER0_URL={url}\n\
             export LEADER0_KEY={key}\n\n\
             The key reaches the streams under {PREFIX}. The viewer: {url}/ui\n",
            key = self.token
        )
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    fn addr() -> impl Strategy<Value = SocketAddr> {
        let v4 = any::<[u8; 4]>().prop_map(|b| IpAddr::V4(Ipv4Addr::from(b)));
        let v6 = any::<[u8; 16]>().prop_map(|b| IpAddr::V6(Ipv6Addr::from(b)));
        // (the addresses a developer types, as often as any)
        let typed = prop_oneof![
            Just(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            Just(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
            Just(IpAddr::V6(Ipv6Addr::LOCALHOST)),
            Just(IpAddr::V6(Ipv6Addr::UNSPECIFIED)),
            Just(IpAddr::V4(Ipv4Addr::new(127, 3, 2, 1))),
        ];
        (prop_oneof![typed, v4, v6], any::<u16>()).prop_map(|(ip, port)| (ip, port).into())
    }

    proptest! {
        /// Why: `dev` is run with no config, so what it generates must be what both sides
        /// take: the node as Community takes it (`edition`: one copy, whatever this build's
        /// features), and the gateway's
        /// doors as they check a config they open (`doors`). And it serves beyond the machine
        /// only when told to: at any address and with `--listen` or not, the door listens
        /// where it is allowed (loopback, or `--listen`), any page may call it (`*`) only on
        /// loopback, the node listens on loopback alone, and the token reaches `dev/` and
        /// neither other streams nor the usage ledgers.
        #[test]
        fn a_dev_config_passes_both_doors_checks_and_serves_beyond_loopback_only_when_told(
            http in addr(), node_port in 1..u16::MAX, listen: bool,
        ) {
            let loopback = http.ip().is_loopback();
            prop_assert_eq!(allowed(http, listen).is_ok(), loopback || listen);
            let node_at: SocketAddr = ([127, 0, 0, 1], node_port).into();
            let dir = Path::new("/nowhere/.leader0");
            let (node, gw) = configs(dir, http, node_at, "dev_t", "node_t");
            prop_assert_eq!(&node["target_copies"], 1);
            let listens: SocketAddr = serde_json::from_value(node["listen_tcp"].clone()).unwrap();
            prop_assert!(listens.ip().is_loopback());
            prop_assert!(Path::new(node["data_dir"].as_str().unwrap()).starts_with(dir));
            let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let checked = rt.block_on(async { leader0_gateway::doors(&gw, leader0_gateway::DEFAULT_ADMIT, crate::PRODUCTS).map(|_| ()) });
            prop_assert!(checked.is_ok(), "{:?}", checked.err());
            prop_assert_eq!(gw.listen_http, Some(http));
            prop_assert_eq!(gw.listen_tcp, None);
            prop_assert_eq!(gw.cors_origins.clone(), match loopback {
                true => vec!["*".to_string()],
                false => vec![],
            });
            let t = &gw.tokens[0];
            prop_assert_eq!(gw.tokens.len(), 1);
            prop_assert_eq!(t.token.as_str(), "dev_t");
            prop_assert!(t.reads("dev/hello") && t.writes("dev/hello"));
            prop_assert!(!t.reads("acme/hello") && !t.reads("_usage/dev/"));
        }
    }

    /// Why: a restart serves the clients of the run before, so the token is the one it made;
    /// and the token opens the developer's streams, so no other user of the machine reads it.
    #[test]
    fn the_dev_token_is_made_once_kept_and_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path().join(DIR);
        let first = token(&dir).unwrap();
        assert!(first.starts_with("dev_") && first.len() > 30, "{first}");
        assert_eq!(token(&dir).unwrap(), first);
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir.join("token")), 0o600);
        assert_eq!(mode(&dir), 0o700);
        let other = tempfile::tempdir().unwrap();
        assert_ne!(token(&other.path().join(DIR)).unwrap(), first);
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// One request to the door: the status and the body.
    async fn ask(at: SocketAddr, method: &str, path: &str, token: &str, body: &str) -> String {
        let mut s = tokio::net::TcpStream::connect(at).await.unwrap();
        let head = format!(
            "{method} {path} HTTP/1.1\r\nauthorization: Bearer {token}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        s.write_all(head.as_bytes()).await.unwrap();
        let mut got = String::new();
        s.read_to_string(&mut got).await.unwrap();
        got
    }

    /// The node binary the tests start: `LEADER0_NODE_BIN`, else where cargo put this test's own.
    fn node_bin() -> Option<PathBuf> {
        let exe = std::env::current_exe().unwrap();
        let beside = exe.parent().unwrap().parent().unwrap().join(NODE);
        let named = std::env::var_os("LEADER0_NODE_BIN").map(PathBuf::from);
        Some(named.unwrap_or(beside))
    }

    /// Asks a dev run to stop, and waits for the status it would exit with.
    async fn stopped(dev: Dev) -> i32 {
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        tx.send(()).await.unwrap();
        let status = dev.serve(rx).await.unwrap();
        drop(tx);
        status
    }

    /// Why: a developer with no node installed is told what is missing and where it was looked
    /// for, and a node beside `dev` wins over one on PATH, so a build's own two binaries go
    /// together.
    #[test]
    fn the_node_is_the_named_one_else_the_one_beside_dev_else_the_one_on_path() {
        let d = tempfile::tempdir().unwrap();
        let (beside, on) = (d.path().join("bin"), d.path().join("path"));
        for dir in [&beside, &on] {
            std::fs::create_dir(dir).unwrap();
        }
        let exe = beside.join("leader0-gateway-community");
        let path = Some(std::env::join_paths([d.path().join("none"), on.clone()]).unwrap());
        let find = |named: Option<PathBuf>| find_node(named, &exe, path.clone());
        let none = format!("{:#}", find(None).unwrap_err());
        assert!(none.contains(beside.join(NODE).to_str().unwrap()), "{none}");
        assert!(none.contains("--node-bin"), "{none}");
        assert!(none.contains("cargo build -p leader0-cell`"), "{none}");
        std::fs::write(on.join(NODE), "").unwrap();
        assert_eq!(find(None).unwrap(), on.join(NODE));
        std::fs::write(beside.join(NODE), "").unwrap();
        assert_eq!(find(None).unwrap(), beside.join(NODE));
        let named = d.path().join("named");
        assert!(
            find(Some(named.clone())).is_err(),
            "never another than the named one"
        );
        std::fs::write(&named, "").unwrap();
        assert_eq!(find(Some(named.clone())).unwrap(), named);
        // (a name alone is the file here, never one the shell's PATH would give: this test's
        // directory has the manifest)
        let here = find(Some("Cargo.toml".into())).unwrap();
        assert!(
            here.is_absolute() && here.ends_with("Cargo.toml"),
            "{here:?}"
        );
    }

    /// Why: one command is the whole service on a machine: what it acknowledged is read back
    /// with the token it printed, and again after a restart in the same directory, which prints
    /// the same token. An address beyond the machine is refused before anything is written. A
    /// node that ends ends `dev` with its status; a second stop kills a node that has not
    /// drained.
    #[tokio::test]
    async fn a_dev_run_serves_its_token_and_keeps_its_streams_across_a_restart() {
        let cwd = tempfile::tempdir().unwrap();
        let dir = cwd.path().join(DIR);
        let anywhere: SocketAddr = "0.0.0.0:0".parse().unwrap();
        let refused = start(&dir, anywhere, false, node_bin())
            .await
            .err()
            .unwrap();
        assert!(format!("{refused:#}").contains("--listen"), "{refused:#}");
        assert!(!dir.exists());

        let here: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let dev = start(&dir, here, false, node_bin()).await.unwrap();
        assert!(dev.http.ip().is_loopback() && dev.http.port() != 0);
        let banner = dev.banner();
        assert!(banner.contains(&format!("export LEADER0_URL={}", dev.url())));
        assert!(banner.contains(&format!("export LEADER0_KEY={}", dev.token)));
        assert!(banner.contains(&format!("{}/ui", dev.url())));
        let path = "/v1/streams/dev/hello/events";
        let put = ask(dev.http, "POST", path, &dev.token, "hello from dev").await;
        assert!(put.starts_with("HTTP/1.1 200"), "{put}");
        let token = dev.token.clone();
        assert_eq!(stopped(dev).await, 0);

        let first = std::fs::read_to_string(dir.join("node.log")).unwrap();
        assert!(!first.is_empty());
        let dev = start(&dir, here, false, node_bin()).await.unwrap();
        assert_eq!(dev.token, token);
        // (the log of the run before, which a developer reads after a crash, is kept)
        let both = std::fs::read_to_string(dir.join("node.log")).unwrap();
        assert!(
            both.starts_with(&first) && both.len() > first.len(),
            "{both}"
        );
        let got = ask(dev.http, "GET", path, &dev.token, "").await;
        assert!(got.contains("hello from dev"), "{got}");
        let other = ask(dev.http, "GET", "/v1/streams/acme/x/events", &dev.token, "").await;
        assert!(other.starts_with("HTTP/1.1 403"), "{other}");
        let node = rustix::process::Pid::from_raw(dev.node.id().unwrap() as i32).unwrap();
        rustix::process::kill_process(node, rustix::process::Signal::KILL).unwrap();
        let (_tx, rx) = tokio::sync::mpsc::channel(1);
        assert_eq!(dev.serve(rx).await.unwrap(), 128 + libc::SIGKILL);

        // a node that ends badly while it drains gives `dev` its status
        let dev = start(&dir, here, false, node_bin()).await.unwrap();
        let node = rustix::process::Pid::from_raw(dev.node.id().unwrap() as i32).unwrap();
        rustix::process::kill_process(node, rustix::process::Signal::STOP).unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tx.send(()).await.unwrap();
        let killer = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            rustix::process::kill_process(node, rustix::process::Signal::KILL).unwrap();
        });
        assert_eq!(dev.serve(rx).await.unwrap(), 128 + libc::SIGKILL);
        killer.await.unwrap();

        // a wildcard address with --listen is served, and named as this machine reaches it
        let dev = start(&cwd.path().join("other"), anywhere, true, node_bin())
            .await
            .unwrap();
        assert!(dev.url().starts_with("http://127.0.0.1:"), "{}", dev.url());
        let node = rustix::process::Pid::from_raw(dev.node.id().unwrap() as i32).unwrap();
        // (a frozen node does not drain: the second stop ends it)
        rustix::process::kill_process(node, rustix::process::Signal::STOP).unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        tx.send(()).await.unwrap();
        tx.send(()).await.unwrap();
        assert_eq!(dev.serve(rx).await.unwrap(), 0);
    }

    /// Why: a node must never outlive its `dev`: the kernel is asked to kill it with its parent,
    /// and one whose parent is already gone does not start.
    #[test]
    fn a_child_asks_to_die_with_its_parent_unless_that_is_already_gone() {
        use rustix::process::{Signal, set_parent_process_death_signal as set};
        die_with(std::os::unix::process::parent_id()).unwrap();
        let asked = rustix::process::parent_process_death_signal().unwrap();
        assert_eq!(asked, Some(Signal::KILL));
        let gone = die_with(0).unwrap_err();
        assert_eq!(gone.kind(), std::io::ErrorKind::NotConnected);
        // (this test's own process is not to die with the runner)
        set(None).unwrap();
    }

    /// Why: a developer who stops `dev` is told of a node that did not drain cleanly, and of
    /// nothing otherwise.
    #[test]
    fn a_stopped_node_is_said_only_if_it_did_not_end_well() {
        let log = Path::new("/nowhere/node.log");
        assert_eq!(failed(ExitStatus::from_raw(0), log), None);
        // (a wait status: the exit code in its second byte)
        let said = failed(ExitStatus::from_raw(70 << 8), log).unwrap();
        assert!(said.contains("exit status: 70"), "{said}");
    }

    /// Why: a node that cannot start says why in its log, which `dev` shows: a developer is not
    /// left with a status alone.
    #[tokio::test]
    async fn a_node_that_does_not_start_is_said_with_the_end_of_its_log() {
        let cwd = tempfile::tempdir().unwrap();
        let fake = cwd.path().join("node");
        std::fs::write(&fake, "#!/bin/sh\necho 'the disk is on fire' >&2\nexit 3\n").unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        let dir = cwd.path().join(DIR);
        let here: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let said = start(&dir, here, false, Some(fake)).await.err().unwrap();
        let said = format!("{said:#}");
        assert!(
            said.contains("exit status: 3") && said.contains("on fire"),
            "{said}"
        );
    }
}
