//! A node for a test, as a process of its own: what stands in front of the nodes (a gateway, the
//! Kafka listener, the trace router) is tested against the node's binary and links no node.
//!
//! ```no_run
//! # async fn a_test() {
//! let mut node = leader0_testkit::node().start().await;
//! let client = node.client();
//! node.kill(); // SIGKILL
//! node.restart().await; // on its directory and its port
//! # }
//! ```
//!
//! The binary is `LEADER0_NODE_BIN`, else `leader0-node` (the cell, as a cell of one) where cargo put this test's
//! own. It is never built here: two tests would wait on one build lock. The process ends with its
//! handle, and with the test's process however that ends.
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::sync::mpsc::{Sender, channel};
use std::time::{Duration, SystemTime};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};

/// The cell's binary: a cell of one node, with every stream class a test asks for.
const BIN: &str = "leader0-node";
/// This repository, as the test was built in it.
const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
/// How long a start, or a stop, may take before the test fails.
const PATIENCE: Duration = Duration::from_secs(30);
/// The node's token (`Node::client` presents it).
pub const TOKEN: &str = "tok";

/// A node to start, with its config as an operator writes it.
pub struct Builder(Value);

/// A node of one, on a free port of this machine, with a directory of its own.
pub fn node() -> Builder {
    Builder(json!({
        "id": 0,
        "domain": "d0",
        "token": TOKEN,
        "peers": [],
        // (a test's writes are taken on a host with little free; a segment is zero-filled at the
        // start, and 1 GiB of them took longer than the test)
        "disk_reserve_bytes": 0,
        "segment_size": 8 << 20,
        // (the cell refuses a stream with no age limit: a week is more than a test lasts)
        "retention_ms": 7 * 24 * 3600 * 1000u64,
        "streams": {},
    }))
}

impl Builder {
    /// Sets a field of the node's config.
    pub fn set(mut self, field: &str, value: impl Into<Value>) -> Builder {
        self.0[field] = value.into();
        self
    }

    /// Removes a field of the node's config: a binary that refuses it by name (the cell refuses
    /// the mesh's and its not-built settings) is given a config without it.
    pub fn without(mut self, field: &str) -> Builder {
        if let Value::Object(ref mut map) = self.0 {
            map.remove(field);
        }
        self
    }

    /// Adds a class of streams: `streams.<pattern>` of the config.
    pub fn stream(mut self, pattern: &str, class: Value) -> Builder {
        self.0["streams"][pattern] = class;
        self
    }

    /// Starts the node, and returns once it takes connections.
    pub async fn start(mut self) -> Node {
        let bin = bin();
        let dir = tempfile::tempdir().unwrap();
        // (held for the node's life, also while it restarts)
        let [(held, at), (held_metrics, metrics_at)] = [reserve(), reserve()];
        self.0["listen_tcp"] = json!(at);
        self.0["listen_metrics"] = json!(metrics_at);
        self.0["data_dir"] = json!(dir.path().join("data"));
        std::fs::write(dir.path().join("node.json"), self.0.to_string()).unwrap();
        let mut node = Node {
            child: None,
            at,
            bin,
            dir,
            metrics_at,
            _held: [held, held_metrics],
        };
        node.restart().await;
        node
    }
}

/// A running node. Dropped, it is killed and its directory removed.
pub struct Node {
    child: Option<Child>,
    at: SocketAddr,
    bin: PathBuf,
    dir: tempfile::TempDir,
    metrics_at: SocketAddr,
    _held: [TcpSocket; 2],
}

/// A port of this machine that no other test is given while the socket is held: bound, and not
/// listening, so a call to it is refused until a node binds it too.
pub fn reserve() -> (TcpSocket, SocketAddr) {
    let held = TcpSocket::new_v4().unwrap();
    held.set_reuseaddr(true).unwrap();
    held.bind(([127, 0, 0, 1], 0).into()).unwrap();
    let at = held.local_addr().unwrap();
    (held, at)
}

impl Node {
    /// Where it listens.
    pub fn addr(&self) -> SocketAddr {
        self.at
    }

    /// Where it listens, as a client's or a gateway's config names a node.
    pub fn url(&self) -> String {
        format!("tcp://{}", self.at)
    }

    /// A client of it, with its token.
    pub fn client(&self) -> leader0_client::Client {
        leader0_client::Client::connect(&[self.url()], TOKEN).unwrap()
    }

    /// What it says at `/metrics`.
    pub async fn metrics(&self) -> String {
        let mut s = TcpStream::connect(self.metrics_at).await.unwrap();
        s.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").await.unwrap();
        let mut said = String::new();
        s.read_to_string(&mut said).await.unwrap();
        let (head, body) = said.split_once("\r\n\r\n").unwrap();
        assert!(head.contains(" 200 "), "{head}");
        body.into()
    }

    /// Its process, while it runs.
    pub fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(Child::id)
    }

    /// Kills it (SIGKILL): nothing it held in RAM is written.
    pub fn kill(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    /// Stops it as a supervisor does (SIGTERM): it exits 0 once it has
    /// answered what it took and synced, or once its `drain_timeout_ms` is over.
    pub async fn stop(&mut self) {
        // (it stays this handle's until it has ended: a caller may give up on this future)
        let Some(c) = &mut self.child else {
            return;
        };
        signal(c.id(), libc::SIGTERM);
        let ended = async {
            loop {
                if let Some(status) = c.try_wait().unwrap() {
                    return status;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let Ok(status) = tokio::time::timeout(PATIENCE, ended).await else {
            self.kill();
            panic!("the node did not stop in {PATIENCE:?}:\n{}", self.log());
        };
        self.child = None;
        assert!(status.success(), "the node ended {status}:\n{}", self.log());
    }

    /// Starts it again on its directory and its port; stops it first if it runs.
    pub async fn restart(&mut self) {
        self.stop().await;
        let log = std::fs::File::options()
            .create(true)
            .append(true)
            .open(self.dir.path().join("node.log"))
            .unwrap();
        let mut cmd = Command::new(&self.bin);
        cmd.arg("serve")
            .arg("--config")
            .arg(self.dir.path().join("node.json"))
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        if std::env::var_os("RUST_LOG").is_none() {
            cmd.env("RUST_LOG", "warn");
        }
        let child = spawn(cmd).unwrap_or_else(|e| panic!("start {}: {e}", self.bin.display()));
        let child = self.child.insert(child);
        let listens = async {
            while TcpStream::connect(self.at).await.is_err() {
                if let Some(status) = child.try_wait().unwrap() {
                    return Err(status);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok(())
        };
        match tokio::time::timeout(PATIENCE, listens).await {
            Ok(Ok(())) => {}
            Ok(Err(status)) => {
                // (waited for: its id may be another process's by now)
                self.child = None;
                panic!("the node ended at its start, {status}:\n{}", self.log())
            }
            Err(_) => panic!("the node did not listen in {PATIENCE:?}:\n{}", self.log()),
        }
    }

    /// What it logged so far (warnings and worse, unless `RUST_LOG` says).
    pub fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("node.log")).unwrap_or_default()
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.kill();
    }
}

#[allow(unsafe_code)]
fn signal(pid: u32, signal: i32) {
    // SAFETY: a signal to a child that was not waited for yet, so the id is still its own.
    unsafe { libc::kill(pid as i32, signal) };
}

/// Starts `cmd` so that the kernel kills it once this process ends, whatever ends it (an abort,
/// a runner's SIGKILL: no `Drop` runs). Linux sends that signal when the *thread* that started the
/// child ends, and a test's thread may end before the test, so one thread kept for the process's
/// life starts them all.
fn spawn(cmd: Command) -> std::io::Result<Child> {
    type Ask = (Command, Sender<std::io::Result<Child>>);
    static STARTER: OnceLock<Sender<Ask>> = OnceLock::new();
    let starter = STARTER.get_or_init(|| {
        let (to, asks) = channel::<Ask>();
        std::thread::Builder::new()
            .name("testkit-starter".into())
            .spawn(move || {
                for (mut cmd, answer) in asks {
                    ends_with(&mut cmd, std::process::id());
                    let _ = answer.send(cmd.spawn());
                }
            })
            .unwrap();
        to
    });
    let (answer, got) = channel();
    starter.send((cmd, answer)).unwrap();
    got.recv().unwrap()
}

/// The kernel kills `cmd`'s process once the thread of `parent`, this process, that starts it ends.
#[allow(unsafe_code)]
fn ends_with(cmd: &mut Command, parent: u32) {
    use std::os::unix::process::CommandExt;
    // SAFETY: between the fork and the exec the closure makes two system calls, about the child
    // alone, with no pointer, allocation or lock.
    unsafe {
        cmd.pre_exec(move || {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            // (a parent that ended before the call sends no signal: the child has another by now)
            match libc::getppid() == parent as i32 {
                true => Ok(()),
                false => Err(std::io::ErrorKind::BrokenPipe.into()),
            }
        });
    }
}

/// The node's binary, looked for once per process. One older than its sources fails the test: a
/// passing test's output is shown to no one, so a warning would be read by none.
fn bin() -> PathBuf {
    static BIN: OnceLock<Result<PathBuf, String>> = OnceLock::new();
    let looked = BIN.get_or_init(|| {
        let named = std::env::var_os("LEADER0_NODE_BIN").map(PathBuf::from);
        let bin = find(named, &std::env::current_exe().unwrap())?;
        match newer_than(&bin) {
            None => Ok(bin),
            Some(newer) => Err(format!(
                "{} is older than its source {}: run `{}`",
                bin.display(),
                newer.display(),
                build()
            )),
        }
    });
    looked.clone().unwrap_or_else(|e| panic!("{e}"))
}

fn build() -> String {
    format!("cargo build -p leader0-cell --bin {BIN}")
}

/// The binary `named`, else the one beside `test`, a test's executable (`target/<profile>/deps/`).
fn find(named: Option<PathBuf>, test: &Path) -> Result<PathBuf, String> {
    let beside = || {
        let deps = test.parent()?;
        Some(deps.parent()?.join(BIN))
    };
    let bin = named.or_else(beside).unwrap_or_else(|| BIN.into());
    match bin.is_file() {
        true => Ok(bin),
        false => Err(format!(
            "no node binary at {}: run `{}`, and name what it built in LEADER0_NODE_BIN if this \
             test is not of target/debug (a release's, a coverage run's)",
            bin.display(),
            build()
        )),
    }
}

/// The libraries of this repository that the package in `dir`, a path in it, is built from, its own
/// among them: what each manifest's `[dependencies]` names by a path.
fn crates_of(dir: &str) -> BTreeSet<String> {
    let mut crates = BTreeSet::new();
    let mut dirs = vec![Path::new(ROOT).join(dir)];
    while let Some(dir) = dirs.pop() {
        let manifest = std::fs::read_to_string(dir.join("Cargo.toml")).unwrap_or_default();
        let mut section = "";
        let quoted = |line: &str, key: &str| {
            let (_, value) = line.split_once(key)?;
            Some(value.split_once('"')?.0.to_string())
        };
        for line in manifest.lines() {
            if line.starts_with('[') {
                section = line;
            } else if section == "[package]" && line.starts_with("name = ") {
                let name = quoted(line, "name = \"").unwrap_or_default();
                if !crates.insert(name.replace('-', "_")) {
                    break;
                }
            } else if section == "[dependencies]" {
                dirs.extend(quoted(line, "path = \"").map(|p| dir.join(p)));
            }
        }
    }
    crates
}

/// The lists of the sources `bin` was built from, each a line of make's (`<built>: <source>...`).
/// Cargo writes one of them all beside a binary it was asked for (`<bin>.d`). It writes none beside
/// one that it built for another package's tests, as a run of the whole workspace does: then they
/// are the compiler's, of the binary's own file and of each library in it. A copy has none.
fn lists(bin: &Path) -> Vec<String> {
    if let Ok(all) = std::fs::read_to_string(bin.with_extension("d")) {
        return vec![all];
    }
    let deps = bin.with_file_name("deps");
    let crates = crates_of("crates/cell");
    let of_the_node = |list: &Path| {
        let unit = list.file_stem()?.to_str()?;
        let (name, _) = unit.rsplit_once('-')?;
        // (a unit with no library is a test of the crate: its sources are not the node's)
        let lib = || deps.join(format!("lib{unit}.rlib")).exists();
        let ours = name == BIN.replace('-', "_") || crates.contains(name) && lib();
        (list.extension()? == "d" && ours).then(|| std::fs::read_to_string(list).ok())?
    };
    (std::fs::read_dir(&deps).into_iter().flatten().flatten())
        .filter_map(|f| of_the_node(&f.path()))
        .collect()
}

/// A source file changed after `bin` was built from it, if there is one: a test would pass or fail
/// on the node as it was. (A change to a manifest alone, or a file removed, is not seen.)
fn newer_than(bin: &Path) -> Option<PathBuf> {
    let time = |p: &Path| p.metadata().and_then(|m| m.modified()).ok();
    let built: SystemTime = time(bin)?;
    lists(bin).iter().find_map(|list| {
        let (_, sources) = list.lines().next()?.split_once(": ")?;
        // (a space in a path is escaped; the compiler's paths are from the repository's root)
        let sources = sources.replace("\\ ", "\0");
        (sources.split(' '))
            .map(|s| Path::new(ROOT).join(s.replace('\0', " ")))
            .find(|s| time(s).is_some_and(|t| t > built))
    })
}

/// The tokens the node behind the relay was presented, one a connection.
pub type Seen = std::sync::Arc<std::sync::Mutex<BTreeSet<String>>>;

/// The bytes each token's connections sent the node behind the relay, after their hellos.
pub type Sent = std::sync::Arc<std::sync::Mutex<std::collections::BTreeMap<String, u64>>>;

/// A relay to `node`, as a gateway's `nodes` names it, and the tokens its connections' hellos
/// presented.
pub async fn seen_by(node: SocketAddr) -> (String, Seen) {
    let (at, seen, _) = sent_by(node).await;
    (at, seen)
}

/// `seen_by`, and what each token's connections sent through it: which token a request
/// reached the node with.
pub async fn sent_by(node: SocketAddr) -> (String, Seen, Sent) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = format!("tcp://{}", l.local_addr().unwrap());
    let (seen, sent) = (Seen::default(), Sent::default());
    let keep = (seen.clone(), sent.clone());
    tokio::spawn(async move {
        while let Ok((mut from, _)) = l.accept().await {
            let (seen, sent) = keep.clone();
            tokio::spawn(async move {
                let mut buf = bytes::BytesMut::new();
                let read = leader0_wire::rpc::read_frame(&mut from, &mut buf).await;
                let Ok(Some(hello)) = read else { return };
                let h: leader0_wire::proto::Hello = serde_json::from_slice(&hello.body).unwrap();
                seen.lock().unwrap().insert(h.token.clone());
                let mut to = TcpStream::connect(node).await.unwrap();
                let mut out = bytes::BytesMut::new();
                hello.encode_into(&mut out);
                out.extend_from_slice(&buf);
                to.write_all(&out).await.unwrap();
                let count = |n: usize| {
                    *sent.lock().unwrap().entry(h.token.clone()).or_default() += n as u64
                };
                count(buf.len());
                let ((mut r, mut w), (mut nr, mut nw)) = (from.into_split(), to.into_split());
                tokio::spawn(async move { tokio::io::copy(&mut nr, &mut w).await });
                let mut chunk = vec![0; 64 << 10];
                while let Ok(n @ 1..) = r.read(&mut chunk).await {
                    count(n);
                    if nw.write_all(&chunk[..n]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (at, seen, sent)
}

/// A relay to `node` that holds the frames a client sends while `true` is sent on the
/// channel, and counts them on the returned receiver: a link paused before the node. A
/// test cancels a request provably in flight with it: polled once, the request's frame is
/// on its connection's way out, and once the link holds it (the count grows) the whole
/// frame has left the client and the node has not seen it, so no answer can come. Let go,
/// the link drops what it held (the sender modelled as gone, one way a cancelled
/// request's outcome comes out; its owner could not know it) and forwards what is sent
/// new. (A client that connects while the link is paused is held at its hello.)
pub async fn paused(
    node: SocketAddr,
) -> (
    SocketAddr,
    tokio::sync::watch::Sender<bool>,
    tokio::sync::watch::Receiver<u64>,
) {
    let relay = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let via = relay.local_addr().unwrap();
    let (pause, paused) = tokio::sync::watch::channel(false);
    let (taken, held) = tokio::sync::watch::channel(0u64);
    tokio::spawn(async move {
        while let Ok((from, _)) = relay.accept().await {
            let (paused, taken) = (paused.clone(), taken.clone());
            tokio::spawn(async move {
                let (mut asks, mut answers) = from.into_split();
                let (mut said, mut to) = TcpStream::connect(node).await.unwrap().into_split();
                tokio::spawn(async move { tokio::io::copy(&mut said, &mut answers).await });
                let (mut buf, mut out) = (bytes::BytesMut::new(), bytes::BytesMut::new());
                let mut on_hold = vec![];
                while let Ok(Some(f)) = leader0_wire::rpc::read_frame(&mut asks, &mut buf).await {
                    if *paused.borrow() {
                        on_hold.push(f);
                        taken.send_modify(|n| *n += 1);
                        continue;
                    }
                    // (let go: what the link held died on it, and what is sent new flows)
                    on_hold.clear();
                    f.encode_into(&mut out);
                    if to.write_all(&out).await.is_err() {
                        break;
                    }
                    out.clear();
                }
            });
        }
    });
    (via, pause, held)
}

/// Waits until a paused link (`paused`) holds more than `before` frames: a request sent
/// through it is then provably in flight, its whole frame held before the node. Fails
/// after 30 s (a slow runner's frame takes seconds to cross a relay).
pub async fn frame_held(held: &mut tokio::sync::watch::Receiver<u64>, before: u64) {
    tokio::time::timeout(Duration::from_secs(30), held.wait_for(|n| *n > before))
        .await
        .expect("no frame reached the paused link in 30 s")
        .unwrap();
}

#[cfg(test)]
mod props {
    use super::*;

    /// Why: a binary that refuses a setting by name (the cell refuses the mesh's and its
    /// not-built ones) is given a config without it: `without` removes the field, and leaves
    /// the others.
    #[test]
    fn without_removes_a_field_and_leaves_the_others() {
        let b = node().without("memory_reserve_bytes");
        assert!(b.0.get("memory_reserve_bytes").is_none(), "removed");
        assert!(b.0.get("disk_reserve_bytes").is_some(), "the others stay");
        assert!(b.0.get("segment_size").is_some(), "the others stay");
        let b = b.without("a field not there");
        assert!(
            b.0.get("disk_reserve_bytes").is_some(),
            "no field is a no-op"
        );
    }

    /// Why: a test with no node binary says what to run, and one is taken from where the test was
    /// built (a coverage run and a mutant's have target directories of their own), unless named.
    #[test]
    fn the_binary_is_the_one_named_or_the_one_built_beside_the_test() {
        let dir = tempfile::tempdir().unwrap();
        let test = dir.path().join("debug/deps/a_test-0123");
        std::fs::create_dir_all(test.parent().unwrap()).unwrap();
        let missing = find(None, &test).unwrap_err();
        assert!(
            missing.contains("`cargo build -p leader0-cell --bin leader0-node`")
                && missing.contains("LEADER0_NODE_BIN"),
            "{missing}"
        );
        let beside = dir.path().join("debug").join(BIN);
        std::fs::write(&beside, "").unwrap();
        assert_eq!(find(None, &test), Ok(beside));
        let named = dir.path().join("other");
        assert!(
            find(Some(named.clone()), &test).is_err(),
            "never another than the one named"
        );
        std::fs::write(&named, "").unwrap();
        assert_eq!(find(Some(named.clone()), &test), Ok(named));
    }

    /// Why: a test's process killed between the fork and the `prctl` sends no signal for it: that
    /// node would run on. Its parent is another by then, and it does not start.
    #[test]
    fn a_node_whose_parent_ended_before_it_asked_for_the_signal_does_not_start() {
        let start = |parent| {
            let mut cmd = Command::new("true");
            ends_with(&mut cmd, parent);
            cmd.spawn().map(|mut c| c.wait().unwrap().success())
        };
        assert!(start(std::process::id()).unwrap());
        assert!(start(std::os::unix::process::parent_id()).is_err());
    }

    /// Why: a node built before a change to its sources tests the code as it was, and passes. The
    /// newer file is named, whichever crate it is of (cargo's list beside the binary names them
    /// all), with a space in its path too; a file the binary is not built from is none (a test's,
    /// which no build would clear), and a binary with no list (a copy) is taken as it is.
    #[test]
    fn a_source_newer_than_the_binary_is_named() {
        let dir = tempfile::tempdir().unwrap();
        let [bin, a, b, other] = ["bin", "a.rs", "b c.rs", "props.rs"].map(|n| dir.path().join(n));
        let at = |p: &Path, s: u64| {
            let f = std::fs::File::create(p).unwrap();
            f.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(s))
                .unwrap();
        };
        for (p, s) in [(&bin, 100), (&a, 99), (&b, 100), (&other, 200)] {
            at(p, s);
        }
        assert_eq!(newer_than(&bin), None, "no list");
        let named = |p: &Path| p.to_str().unwrap().replace(' ', "\\ ");
        let list = format!("{}: {} {}\n", named(&bin), named(&a), named(&b));
        std::fs::write(bin.with_extension("d"), list).unwrap();
        assert_eq!(newer_than(&bin), None);
        at(&b, 101);
        assert_eq!(newer_than(&bin), Some(b));
    }

    /// Why: a run of the whole workspace builds the node for another package's tests, and cargo
    /// lists nothing beside it then. A change to the node after such a run, and a run of one
    /// adapter's tests, passed on the old node. The compiler's lists of the node's libraries say
    /// it; a test's sources and another crate's are not the node's, and no build of it would clear
    /// them.
    #[test]
    fn a_source_newer_than_a_binary_the_workspace_s_run_built_is_named() {
        let dir = tempfile::tempdir().unwrap();
        let deps = dir.path().join("deps");
        std::fs::create_dir(&deps).unwrap();
        let bin = dir.path().join(BIN);
        let at = |p: &Path, s: u64| {
            let f = std::fs::File::create(p).unwrap();
            f.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(s))
                .unwrap();
        };
        at(&bin, 100);
        let unit = |name: &str, lib: bool| {
            let src = dir.path().join(format!("{name}.rs"));
            at(&src, 99);
            std::fs::write(
                deps.join(format!("{name}-0a1b.d")),
                format!("{name}: {}\n", src.display()),
            )
            .unwrap();
            if lib {
                at(&deps.join(format!("lib{name}-0a1b.rlib")), 99);
            }
            src
        };
        let main = unit("leader0_node", false);
        let storage = unit("leader0_storage", true);
        let others = [unit("leader0_cell", false), unit("leader0_kafka", true)];
        for o in &others {
            at(o, 200);
        }
        assert_eq!(newer_than(&bin), None, "{others:?}");
        for src in [storage, main] {
            at(&src, 101);
            assert_eq!(newer_than(&bin), Some(src.clone()));
            at(&src, 99);
        }
    }

    /// Why: a crate of the node's left out is one whose changes are missed again. The node's own
    /// dependencies count, whatever name one is taken by, and not its tests' (the cluster).
    #[test]
    fn the_node_s_crates_are_those_its_manifests_name() {
        let got = crates_of("crates/cell");
        for of in [
            "cell",
            "node_agents",
            "node",
            "storage",
            "wire",
            "wire_agents",
            "object",
        ] {
            assert!(got.contains(&format!("leader0_{of}")), "{of}: {got:?}");
        }
        assert!(!got.contains("leader0_cluster"), "{got:?}");
    }
}
