//! What docs/runbooks/replace-a-node.md ("What a whole cell shows") tells an operator to look at and to expect while nodes are down, on
//! the node's binary and the SDK.
#![allow(clippy::disallowed_methods)]
mod common;

use leader0_client::{Client, Start, now_ms};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_leader0-node");
static PORT: std::sync::LazyLock<u16> = std::sync::LazyLock::new(|| common::ports(2));

struct Cell {
    dir: PathBuf,
    up: [Option<Child>; 3],
}

impl Drop for Cell {
    fn drop(&mut self) {
        (0..3).for_each(|i| self.kill(i));
    }
}

impl Cell {
    /// Three nodes on `*PORT` and the two after it, their metrics a hundred ports up.
    fn new(dir: &Path) -> Cell {
        let init = Command::new(BIN)
            .args(["init", "--segment-mb", "16", "--base-port"])
            .arg((*PORT).to_string())
            .arg("--dir")
            .arg(dir)
            .output()
            .unwrap();
        assert!(init.status.success(), "{init:?}");
        let c = Cell {
            dir: dir.into(),
            up: [None, None, None],
        };
        for i in 0..3 {
            let p = c.config(i);
            let mut v: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
            v["listen_metrics"] = format!("127.0.0.1:{}", *PORT + 100 + i as u16).into();
            std::fs::write(&p, serde_json::to_vec(&v).unwrap()).unwrap();
        }
        c
    }

    fn config(&self, i: usize) -> PathBuf {
        self.dir.join(format!("node-{i}.json"))
    }

    fn start(&mut self, i: usize) {
        let mut c = Command::new(BIN);
        c.args(["serve", "--config"]).arg(self.config(i));
        self.up[i] = Some(c.stderr(Stdio::null()).spawn().unwrap());
    }

    fn kill(&mut self, i: usize) {
        if let Some(mut n) = self.up[i].take() {
            let _ = n.kill();
            let _ = n.wait();
        }
    }

    fn signal(&self, i: usize, what: &str) {
        let id = self.up[i].as_ref().unwrap().id().to_string();
        let kill = Command::new("kill").args(["-s", what, &id]).status();
        assert!(kill.unwrap().success());
    }

    fn client(&self) -> Client {
        let text = std::fs::read(self.dir.join("cluster.json")).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&text).unwrap();
        let nodes: Vec<String> = serde_json::from_value(v["nodes"].clone()).unwrap();
        Client::connect(&nodes, v["token"].as_str().unwrap()).unwrap()
    }
}

/// Node `i`'s answer to `path` on its metrics' port; empty if none.
fn get(i: usize, path: &str) -> String {
    let get = || -> std::io::Result<String> {
        let mut s = TcpStream::connect(("127.0.0.1", *PORT + 100 + i as u16))?;
        s.set_read_timeout(Some(Duration::from_secs(5)))?;
        write!(s, "GET {path} HTTP/1.1\r\n\r\n")?;
        let mut b = String::new();
        s.read_to_string(&mut b)?;
        Ok(b)
    };
    get().unwrap_or_default()
}

fn metric(i: usize, name: &str) -> Option<u64> {
    let name = format!("leader0_{name} ");
    (get(i, "/metrics").lines()).find_map(|l| l.strip_prefix(&name)?.parse().ok())
}

async fn until(what: &str, mut is: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(30);
    while !is() {
        assert!(Instant::now() < end, "never {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn ready(i: usize, is: &str) -> bool {
    get(i, "/ready").contains(is)
}

/// As the runbook has it: one leads, every peer up, none behind.
fn whole() -> bool {
    let leads = (0..3).filter(|&i| metric(i, "leads") == Some(1)).count();
    let applied = |i| metric(i, "applied_entry");
    leads == 1
        && (0..3).all(|i| {
            ready(i, "200 OK")
                && (0..3)
                    .all(|p| p == i || metric(i, &format!("peer_up{{peer=\"{p}\"}}")) == Some(1))
                && metric(i, "under_replicated_batches") == Some(0)
                && applied(i) == applied(0)
        })
}

async fn append(c: &Client, n: u64) {
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let mut p = c.producer("h/s", "w");
        p.send(now_ms() * 1000, b"", n.to_string().as_bytes());
        match p.sync().await {
            Ok(()) => return,
            Err(e) => assert!(Instant::now() < end, "no append: {e}"),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// What a reader has once all of `want` came, or 30 s passed: a node may answer before it has
/// applied the latest.
async fn read(c: &Client, want: &[u64]) -> Vec<u64> {
    let mut r = c.consumer("h/s", "g", Start::Beginning).await.unwrap();
    let mut got = vec![];
    let end = Instant::now() + Duration::from_secs(30);
    while !want.iter().all(|w| got.contains(w)) && Instant::now() < end {
        for e in r.poll(1 << 20).await.unwrap() {
            got.push(std::str::from_utf8(&e.payload).unwrap().parse().unwrap());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    got
}

/// Why: the runbook's checks are what an on-call goes by. "Whole" must be what a healthy cell
/// shows, and a node down must show on those that stand; with two down, writes and reads stop and
/// nothing acknowledged is lost.
#[tokio::test(flavor = "multi_thread")]
async fn the_cell_shows_what_the_runbook_says_as_nodes_go_and_come_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut cell = Cell::new(dir.path());

    // one node of three: it runs, but knows no leader
    cell.start(0);
    until("live", || get(0, "/live").contains("200 OK")).await;
    until("no leader", || ready(0, "503") && ready(0, "no leader")).await;

    // two of three blank disks are no cell yet: all three must be up once before a write is taken
    cell.start(1);
    // (both run and are linked: a write not taken is the rule, not a slow start)
    until("two linked", || {
        get(1, "/live").contains("200 OK") && metric(0, "peer_up{peer=\"1\"}") == Some(1)
    })
    .await;
    let c = cell.client();
    let mut p = c.producer("h/s", "early");
    // (a number, as all here: were it stored once the third is up, a reader gets it)
    p.send(now_ms() * 1000, b"", b"9");
    let sent = tokio::time::timeout(Duration::from_secs(3), p.sync()).await;
    assert!(
        !matches!(sent, Ok(Ok(()))),
        "a new cell of two took a write"
    );
    drop(p);

    cell.start(2);
    append(&c, 0).await;
    until("whole", whole).await;

    // a follower dies: the other two say so, and go on
    let down = (0..3).find(|&i| metric(i, "leads") == Some(0)).unwrap();
    cell.kill(down);
    let up: Vec<usize> = (0..3).filter(|&i| i != down).collect();
    let peer = format!("peer_up{{peer=\"{down}\"}}");
    for &i in &up {
        until("the dead peer shows", || metric(i, &peer) == Some(0)).await;
    }
    append(&c, 1).await;

    // a second one: no write is taken, reads go on
    cell.kill(up[1]);
    let mut p = c.producer("h/s", "x");
    p.send(now_ms() * 1000, b"", b"2");
    let sent = tokio::time::timeout(Duration::from_secs(3), p.sync()).await;
    assert!(
        !matches!(sent, Ok(Ok(()))),
        "acknowledged with one node of three"
    );
    drop(p);
    // (the write above waited the lease's 3 s out: the one left answers no read any more)
    let alone = async {
        let mut r = c.consumer("h/s", "g", Start::Beginning).await?;
        r.poll(1 << 20).await
    };
    let read_alone = tokio::time::timeout(Duration::from_secs(10), alone).await;
    assert!(
        !matches!(&read_alone, Ok(Ok(events)) if !events.is_empty()),
        "a node alone still serves reads"
    );

    // one comes back: appends resume, and nothing acknowledged is lost
    cell.start(up[1]);
    append(&c, 3).await;
    let got = read(&c, &[0, 1, 3]).await;
    for want in [0, 1, 3] {
        assert!(got.contains(&want), "{want} lost: {got:?}");
    }
    cell.start(down);
    until("whole again", whole).await;

    // a leader that hangs is replaced too
    let hung = (0..3).find(|&i| metric(i, "leads") == Some(1)).unwrap();
    cell.signal(hung, "STOP");
    append(&c, 4).await;
    let led = (0..3).any(|i| i != hung && metric(i, "leads") == Some(1));
    cell.signal(hung, "CONT");
    assert!(led, "acknowledged with no other leader");
    until("whole after the hang", whole).await;
}
