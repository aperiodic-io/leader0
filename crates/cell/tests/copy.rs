//! The scenario of `leader0-node copy`, on what an operator and a client have: an operator copies a
//! prefix's streams from one cell into another while its writer goes on, and once more with its
//! writes suspended, then sends the writer to the other cell. Today's copier sends a stream's
//! batches before what is gone below them, so the other cell holds them past a gap till that comes
//! (`CellCopy` of crates/models/src/cell_copy.rs). `kill -9` is whoever dies.
#![allow(clippy::disallowed_methods)]
mod common;

use leader0_wire::client::MeshClient;
use leader0_wire::proto::{AckStatus, Batch, Control, Kind, LogId, encode_append, parse_frame_ack};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_leader0-node");
const KEY: &str = "pk_acme_k1_secret";
const STREAM: &str = "acme/s";

struct Running(Child);
impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A cell of three nodes, its files under `root/name`, and `root/clusters/name.json`.
struct Nodes {
    dir: PathBuf,
    file: PathBuf,
    port: u16,
    up: Vec<Option<Running>>,
}

impl Nodes {
    fn new(root: &Path, name: &str, port: u16, with: &[&str]) -> Nodes {
        let dir = root.join(name);
        let mut init = Command::new(BIN);
        init.args(["init", "--base-port", &port.to_string()]);
        init.args(with).arg("--dir");
        assert!(init.arg(&dir).output().unwrap().status.success());
        for i in 0..3u16 {
            let p = dir.join(format!("node-{i}.json"));
            let mut v: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
            v["peer_token"] = "peers".into();
            v["retention_interval_ms"] = 200.into();
            v["listen_metrics"] = format!("127.0.0.1:{}", port + 10 + i).into();
            let t = serde_json::json!({"token": KEY, "prefixes": ["acme/"], "read": true, "write": true});
            v["tokens"] = serde_json::json!([t]);
            std::fs::write(&p, serde_json::to_vec(&v).unwrap()).unwrap();
        }
        let file = root.join(format!("clusters/{name}.json"));
        std::fs::copy(dir.join("cluster.json"), &file).unwrap();
        let mut n = Nodes {
            dir,
            file,
            port,
            up: vec![None, None, None],
        };
        (0..3).for_each(|i| n.start(i));
        n
    }

    fn start(&mut self, i: usize) {
        let mut c = Command::new(BIN);
        c.args(["serve", "--config"])
            .arg(self.dir.join(format!("node-{i}.json")));
        self.up[i] = Some(Running(c.stderr(Stdio::null()).spawn().unwrap()));
    }

    fn client(&self) -> Arc<MeshClient> {
        self.client_of(KEY)
    }

    /// With the cell's own token, as an operator's command has it.
    fn operators(&self) -> Arc<MeshClient> {
        let c: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&self.file).unwrap()).unwrap();
        self.client_of(c["token"].as_str().unwrap())
    }

    fn client_of(&self, token: &str) -> Arc<MeshClient> {
        let at = (0..3).map(|i| format!("tcp://127.0.0.1:{}", self.port + i));
        let at = at.map(|a| a.parse().unwrap()).collect();
        MeshClient::new(at, token.into()).unwrap()
    }

    /// The operator's command against this cell, and what it said.
    fn operator(&self, what: &[&str]) -> (bool, String) {
        let mut c = Command::new(BIN);
        let out = c
            .args(what)
            .arg("--cluster")
            .arg(&self.file)
            .output()
            .unwrap();
        let said = [out.stdout, out.stderr].concat();
        (out.status.success(), String::from_utf8_lossy(&said).into())
    }
}

/// The writer's batch `n`: 10 KB, so that a few hundred of them are past a small retention.
fn batch(n: u64) -> bytes::Bytes {
    let log = LogId {
        stream: STREAM.into(),
        writer: "w".into(),
        epoch: 1,
    };
    let text = format!("{STREAM} {n} ").repeat(2000);
    Batch::encode(&log, n, &[(n, &text.as_bytes()[..10_000])]).unwrap()
}

/// Batch `n` to node `at`, till it is answered: how.
async fn append(to: &MeshClient, at: usize, n: u64) -> AckStatus {
    let since = Instant::now();
    loop {
        let ask = to.raw(at, Kind::Append, encode_append(2, &batch(n)));
        let got = tokio::time::timeout(Duration::from_secs(3), ask).await;
        let ack = got.ok().and_then(|f| f.ok()).map(|f| parse_frame_ack(&f));
        match ack.and_then(|a| a.ok()).map(|a| a.status) {
            None | Some(AckStatus::Unknown) => {}
            Some(s) => return s,
        }
        assert!(
            since.elapsed() < Duration::from_secs(40),
            "{n}: never taken"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// What node `at` gives a reader from the stream's beginning: the writer's batches by number, each
/// as it was sent, to `to`.
async fn read(c: &MeshClient, at: usize, to: u64) -> Vec<u64> {
    let (mut got, mut from, since) = (vec![], 0, Instant::now());
    while got.last().is_none_or(|&n| n + 1 < to) {
        let c2 = Control::ReadCursor {
            stream: STREAM.into(),
            cursor: vec![("w".into(), 1, from)],
            max_bytes: 1 << 20,
            times: false,
        };
        let body = serde_json::to_vec(&c2).unwrap().into();
        match c.raw(at, Kind::Control, body).await {
            Ok(f) if f.kind == Kind::Batches => {
                let mut b = f.body;
                while !b.is_empty() {
                    let len = u32::from_le_bytes(b.split_to(4)[..].try_into().unwrap());
                    let one = Batch::parse(b.split_to(len as usize)).unwrap();
                    let n = one.id.first_seq;
                    assert_eq!(one.bytes, batch(n), "node {at}: batch {n}");
                    got.push(n);
                    from = n + 1;
                }
            }
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "node {at} gives {} batches, to {:?}, of {to}",
            got.len(),
            got.last()
        );
    }
    got
}

/// Why: an operator moves a prefix to another cell by copying it there, while its writer goes on
/// and once more with its writes suspended. Every batch the writer was told is stored is then read
/// in the other cell from every node, once each and in order, though retention had taken the
/// stream's beginning and a node of the other cell was killed during a copy; and the writer goes on
/// there where it was.
#[tokio::test(flavor = "multi_thread")]
async fn a_prefix_copied_into_a_cell_while_one_of_its_nodes_is_killed_is_read_whole_there() {
    let base = common::ports(1);
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir(root.join("clusters")).unwrap();
    let small = ["--segment-mb", "1", "--retention-mb", "4"];
    let mut cells = [
        Nodes::new(root, "one", base, &small),
        Nodes::new(root, "two", base + 20, &["--segment-mb", "4"]),
    ];
    let here = cells[0].client();
    for n in 0..800 {
        assert_eq!(append(&here, 0, n).await, AckStatus::Ok, "{n}");
    }
    // (till retention took the stream's beginning)
    let since = Instant::now();
    while read(&here, 0, 800).await[0] == 0 {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "retention took nothing"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let (ok, said) =
        cells[1].operator(&["suspend", "--prefix", "acme/", "--reads", "--token", "5"]);
    assert!(ok, "{said}");
    let from = cells[0].file.clone();
    let copy = move |file: PathBuf| {
        let mut c = Command::new(BIN);
        c.args(["copy", "--prefix", "acme/", "--token", "5", "--from"]);
        c.arg(&from).arg("--cluster").arg(file).output().unwrap()
    };
    // (a copy that a node's death ends is run again, as an operator would)
    let (file, mut killed) = (cells[1].file.clone(), false);
    for run in 0.. {
        let going = std::thread::spawn({
            let (copy, file) = (copy.clone(), file.clone());
            move || copy(file)
        });
        if !killed {
            std::thread::sleep(Duration::from_millis(150));
            cells[1].up[0] = None;
            std::thread::sleep(Duration::from_millis(300));
            cells[1].start(0);
            killed = true;
        }
        let out = going.join().unwrap();
        if out.status.success() {
            // (the node died while the first ran: it said so)
            assert!(run > 0, "the copy ended before its node was killed");
            break;
        }
        assert!(run < 40, "{}", String::from_utf8_lossy(&out.stderr));
        std::thread::sleep(Duration::from_millis(250));
    }
    // (more of the writer's, then its writes suspended and the last copy)
    for n in 800..820 {
        assert_eq!(append(&here, 1, n).await, AckStatus::Ok, "{n}");
    }
    let (ok, said) = cells[0].operator(&["suspend", "--prefix", "acme/", "--token", "6"]);
    assert!(ok, "{said}");
    let out = copy(file);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let (ok, said) = cells[1].operator(&["resume", "--prefix", "acme/", "--token", "5"]);
    assert!(ok, "{said}");

    let there = cells[1].client();
    let first = read(&here, 0, 820).await[0];
    // (whole and in turn from where the first copy found the source to begin, which retention has
    // taken more of since)
    for at in 0..3 {
        let got = read(&there, at, 820).await;
        assert!(
            got[0] <= first,
            "node {at} begins at {}, the source at {first}",
            got[0]
        );
        assert_eq!(got, (got[0]..820).collect::<Vec<_>>(), "node {at}");
    }
    assert_eq!(append(&there, 2, 819).await, AckStatus::Duplicate);
    assert_eq!(append(&there, 2, 820).await, AckStatus::Ok);
    drop(cells);
}

/// A metric of the node whose metrics are at `port`.
fn metric(port: u16, name: &str) -> u64 {
    use std::io::{Read, Write};
    let mut s = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    let _ = s.write_all(b"GET /metrics HTTP/1.1\r\n\r\n");
    let mut b = String::new();
    let _ = s.read_to_string(&mut b);
    let v = b
        .lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' '));
    v.unwrap_or_else(|| panic!("no {name}: {b}"))
        .parse()
        .unwrap()
}

/// Why: a run of the copy that ended before its last word on a stream (where its log begins), and
/// whose prefix the operator resumed, is copied whole by a run again: what waited for that word
/// stays though retention runs, till patience passes (the node's
/// `a_batch_that_waits_at_a_gap_holds_retention_back_for_patience_and_no_longer`).
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_cut_short_and_resumed_is_copied_whole_again() {
    let base = common::ports(1);
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    std::fs::create_dir(root.join("clusters")).unwrap();
    let small = ["--segment-mb", "1", "--retention-mb", "4"];
    let cells = [
        Nodes::new(root, "one", base, &small),
        Nodes::new(root, "two", base + 20, &small),
    ];
    let here = cells[0].client();
    for n in 0..800 {
        assert_eq!(append(&here, 0, n).await, AckStatus::Ok, "{n}");
    }
    let since = Instant::now();
    while read(&here, 0, 800).await[0] == 0 {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "retention took nothing"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let first = read(&here, 0, 800).await[0];
    // (a run's batches, past the gap where the source's log begins, and no more of it)
    let (ok, said) =
        cells[1].operator(&["suspend", "--prefix", "acme/", "--reads", "--token", "5"]);
    assert!(ok, "{said}");
    // (with the operator's token alone: this process's connections go by address)
    let there = cells[1].operators();
    let mut body = bytes::BytesMut::new();
    let mut times = vec![];
    for n in first..first + 20 {
        let b = batch(n);
        bytes::BufMut::put_u32_le(&mut body, b.len() as u32);
        bytes::BufMut::put_slice(&mut body, &b);
        times.push(0);
    }
    let take = leader0_wire::import::Import::Take {
        token: Some(5),
        keep: None,
    };
    let tail = leader0_wire::proto::encode_timed_batches(&times, &body);
    let f = there
        .raw(
            0,
            Kind::Import,
            leader0_wire::proto::encode_owner(&take, &tail),
        )
        .await
        .unwrap();
    assert_eq!(f.kind, Kind::ControlResp, "{:?}", f.body);
    let (ok, said) = cells[1].operator(&["resume", "--prefix", "acme/", "--token", "5"]);
    assert!(ok, "{said}");
    // (retention runs there: another stream's writes fill it)
    let gone = |i: u16| metric(base + 30 + i, "leader0_batches_forgotten_at_gap_total");
    for n in 0..600 {
        let b = Batch::encode(
            &LogId {
                stream: "acme/x".into(),
                writer: "w".into(),
                epoch: 1,
            },
            n,
            &[(n, &[7u8; 10_000][..])],
        )
        .unwrap();
        let ask = there
            .raw(0, Kind::Append, encode_append(2, &b))
            .await
            .unwrap();
        assert_eq!(parse_frame_ack(&ask).unwrap().status, AckStatus::Ok);
    }
    assert!(
        (0..3).all(|i| gone(i) == 0),
        "what waited is forgotten in patience"
    );
    // (and a run again, from its start)
    let (ok, said) = cells[0].operator(&["suspend", "--prefix", "acme/", "--token", "6"]);
    assert!(ok, "{said}");
    let (ok, said) =
        cells[1].operator(&["suspend", "--prefix", "acme/", "--reads", "--token", "7"]);
    assert!(ok, "{said}");
    let mut c = Command::new(BIN);
    c.args(["copy", "--prefix", "acme/", "--token", "7", "--from"]);
    let out = c
        .arg(&cells[0].file)
        .arg("--cluster")
        .arg(&cells[1].file)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let (ok, said) = cells[1].operator(&["resume", "--prefix", "acme/", "--token", "7"]);
    assert!(ok, "{said}");
    for at in 0..3 {
        let got = read(&there, at, 800).await;
        assert!(got[0] <= first, "node {at} begins at {}", got[0]);
        assert_eq!(got, (got[0]..800).collect::<Vec<_>>(), "node {at}");
    }
    drop(cells);
}
