//! The node's binary, where a scenario does not reach.
mod common;

use std::io::{BufRead, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

struct Running(Child);
impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// One node on `port`, metrics on the next, its config changed by `with`.
fn node(dir: &Path, port: u16, with: impl Fn(&mut serde_json::Value)) -> Running {
    let bin = env!("CARGO_BIN_EXE_leader0-node");
    let mut init = Command::new(bin);
    init.args(["init", "--nodes", "1", "--base-port", &port.to_string()]);
    // (a node takes no write on a disk with less free than some segments)
    init.args(["--segment-mb", "16"]);
    assert!(
        init.arg("--dir")
            .arg(dir)
            .output()
            .unwrap()
            .status
            .success()
    );
    let p = dir.join("node-0.json");
    let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
    v["listen_metrics"] = format!("127.0.0.1:{}", port + 1).into();
    with(&mut v);
    std::fs::write(&p, serde_json::to_vec(&v).unwrap()).unwrap();
    let mut serve = Command::new(bin);
    serve.args(["serve", "--config"]).arg(p);
    Running(serve.stderr(Stdio::piped()).spawn().unwrap())
}

fn dial(port: u16) -> TcpStream {
    for _ in 0..1000 {
        if let Ok(s) = TcpStream::connect(("127.0.0.1", port)) {
            s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            return s;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("no node on {port}");
}

/// Why: a peer with a wrong address, certificate or token leaves a node alone, and nothing but its
/// log says why.
#[test]
fn a_peer_that_is_not_reached_is_named_with_the_reason() {
    let base = common::ports(2);
    let dir = tempfile::tempdir().unwrap();
    let l = std::net::TcpListener::bind(format!("127.0.0.1:{}", base + 2)).unwrap();
    std::thread::spawn(move || l.incoming().for_each(drop));
    let mut n = node(dir.path(), base, |v| {
        let peer = |id, port| serde_json::json!({"id": id, "domain": format!("d{id}"), "addr": format!("tcp://127.0.0.1:{port}")});
        v["peers"] = vec![peer(1, base + 2), peer(2, base + 3)].into();
        v["peer_token"] = "p".into();
    });
    let (tx, rx) = std::sync::mpsc::channel();
    let log = std::io::BufReader::new(n.0.stderr.take().unwrap());
    std::thread::spawn(move || {
        log.lines()
            .map_while(Result::ok)
            .try_for_each(|l| tx.send(l))
    });
    let mut said = vec![];
    while said.len() < 2 {
        let l = rx
            .recv_timeout(Duration::from_secs(30))
            .expect("it says so");
        said.extend(l.split_once(" is not reached: ").map(|x| x.0.to_string()));
    }
    // (it dials them ten times a second, and says so once a minute)
    std::thread::sleep(Duration::from_secs(1));
    said.extend(rx.try_iter().filter(|l| l.contains("not reached")));
    said.sort_by_key(|l| l.chars().last());
    assert!(
        said.len() == 2 && said[0].ends_with("node 1") && said[1].ends_with("node 2"),
        "{said:?}"
    );
}

/// Why: a node that starts has applied less than it had, and may not know so: what it showed a
/// reader before, a delete too, must not be undone. It asks the leader first; one that is alone
/// says that it cannot tell, and its client asks another.
#[tokio::test]
async fn a_node_that_starts_shows_nothing_till_it_asked_the_leader() {
    let base = common::ports(2);
    use leader0_wire::proto::*;
    let dir = tempfile::tempdir().unwrap();
    let bin = env!("CARGO_BIN_EXE_leader0-node");
    let mut init = Command::new(bin);
    init.args(["init", "--nodes", "3", "--base-port", &base.to_string()]);
    // (a node takes no write with less free than six segments)
    init.args(["--segment-mb", "16", "--dir"]);
    assert!(init.arg(dir.path()).output().unwrap().status.success());
    let cfg = |i: u16| dir.path().join(format!("node-{i}.json"));
    let token = std::cell::RefCell::new(String::new());
    let waits = |i: u16, ms: u64| {
        let mut v: serde_json::Value =
            serde_json::from_slice(&std::fs::read(cfg(i)).unwrap()).unwrap();
        v["rpc_timeout_ms"] = ms.into();
        *token.borrow_mut() = v["token"].as_str().unwrap().into();
        std::fs::write(cfg(i), serde_json::to_vec(&v).unwrap()).unwrap();
    };
    (0..3).for_each(|i| waits(i, 1000));
    let start = |i: u16| {
        let mut serve = Command::new(bin);
        Running(
            serve
                .args(["serve", "--config"])
                .arg(cfg(i))
                .spawn()
                .unwrap(),
        )
    };
    let client = || {
        let at = |i| format!("tcp://127.0.0.1:{}", base + i).parse().unwrap();
        let to = (0..3).map(at).collect();
        let mut c = leader0_wire::client::MeshClient::new(to, token.borrow().clone()).unwrap();
        // (more than a node waits)
        std::sync::Arc::get_mut(&mut c).unwrap().rpc_timeout = Duration::from_secs(40);
        c
    };
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let batch = |first| Batch::encode(&log, first, &[(1, &b"x"[..])]).unwrap();
    let b = batch(0);
    let read = Control::ReadCursor {
        stream: "s".into(),
        cursor: vec![],
        max_bytes: 1 << 20,
        times: false,
    };
    let read = bytes::Bytes::from(serde_json::to_vec(&read).unwrap());
    let sub = Subscribe {
        stream: "s".into(),
        cursor: vec![],
    };
    let tries = std::cell::Cell::new(0);
    let soon = || {
        tries.set(tries.get() + 1);
        // (a node whose disk is nearly full takes no writes, and says so in its log)
        assert!(tries.get() < 3000, "never: is there room on the disk?");
        tokio::time::sleep(Duration::from_millis(20))
    };
    let first = async |c: &leader0_wire::client::MeshClient| {
        let mut feed = c.subscribe_raw(0, &sub).await.ok()?;
        let f = tokio::time::timeout(Duration::from_secs(40), feed.recv());
        Some(f.await.ok()??.kind)
    };

    let nodes: Vec<_> = (0..3).map(start).collect();
    (0..3).for_each(|i| drop(dial(base + i)));
    let c = client();
    // (the word that one is committed goes to the disk with the next)
    for first in 0..2 {
        let put = encode_append(3, &batch(first));
        while !c.raw(0, Kind::Append, put.clone()).await.is_ok_and(|f| {
            let a = parse_frame_ack(&f).unwrap().status;
            matches!(a, AckStatus::Ok | AckStatus::Duplicate)
        }) {
            soon().await;
        }
    }
    let has = async |c: &leader0_wire::client::MeshClient| {
        let f = c.raw(0, Kind::Control, read.clone()).await;
        f.is_ok_and(|f| f.kind == Kind::Batches && f.body.len() >= b.len())
    };
    while !has(&c).await {
        soon().await;
    }
    drop(nodes);

    let alone = start(0);
    drop(dial(base));
    let c = client();
    // (it has the batch, and cannot know that it is not deleted)
    let ids = vec![BatchId {
        log: log.clone(),
        first_seq: 0,
    }];
    let fetch = serde_json::to_vec(&Control::Fetch { ids }).unwrap();
    let (has_it, fetched, fed) =
        tokio::join!(has(&c), c.raw(0, Kind::Control, fetch.into()), first(&c));
    assert!(!has_it);
    assert_eq!(fetched.unwrap().kind, Kind::Error);
    assert_eq!(fed, Some(Kind::Error));

    // (and it waits for as long as a busy disk may take to have a majority)
    drop(alone);
    waits(0, 30_000);
    let alone = start(0);
    drop(dial(base));
    let c = client();
    // what is asked before it knows is answered then, in the order it was asked: a set of
    // streams is what the last change left
    let set = |add: &[&str], remove: &[&str]| SubscribeMany {
        add: add.iter().map(|s| s.to_string()).collect(),
        remove: remove.iter().map(|s| s.to_string()).collect(),
    };
    let (feeds, id, mut said) = (c.subscribe_many_raw(0, &set(&["s"], &[])).await).unwrap();
    for i in 0..20 {
        let change = match i % 2 {
            0 => set(&[], &["s"]),
            _ => set(&["s"], &[]),
        };
        let body = serde_json::to_vec(&change).unwrap().into();
        let f = Frame {
            kind: Kind::SubscribeMany,
            req_id: id,
            body,
        };
        feeds.again(f).await.unwrap();
    }
    // (and many ask at once)
    let ends = Control::Ends { stream: "s".into() };
    let ends: bytes::Bytes = serde_json::to_vec(&ends).unwrap().into();
    let mut many = tokio::task::JoinSet::new();
    for _ in 0..500 {
        let (c, ends) = (c.clone(), ends.clone());
        many.spawn(async move { c.raw(0, Kind::Control, ends).await });
    }
    let _other = start(1);
    let fed = first(&c);
    let changes = async {
        let mut got = vec![];
        while got.len() < 21 {
            let f = said.recv().await.unwrap();
            assert_eq!(f.kind, Kind::ControlResp, "{f:?}");
            let r: FeedChanged = serde_json::from_slice(&f.body).unwrap();
            got.push(r.added.len());
        }
        got
    };
    let changes = tokio::time::timeout(Duration::from_secs(40), changes);
    let (fed, changes, many) = tokio::join!(fed, changes, many.join_all());
    let ok = |f: &anyhow::Result<Frame>| f.as_ref().is_ok_and(|f| f.kind == Kind::ControlResp);
    assert_eq!(many.iter().filter(|f| ok(f)).count(), 500);
    assert_eq!(fed, Some(Kind::Push));
    let want: Vec<usize> = (0..21).map(|i| 1 - i % 2).collect();
    assert_eq!(changes.unwrap(), want);
    assert!(has(&c).await);

    // what was deleted while it was away is not shown, nor what came then left out
    drop(alone);
    let _third = start(2);
    drop(dial(base + 2));
    let delete = Control::Delete { stream: "s".into() };
    let delete: bytes::Bytes = serde_json::to_vec(&delete).unwrap().into();
    let deleted = async || {
        let f = client().raw(1, Kind::Control, delete.clone()).await;
        f.is_ok_and(|f| f.kind == Kind::ControlResp)
    };
    while !deleted().await {
        soon().await;
    }
    let _again = start(0);
    drop(dial(base));
    let f = client().raw(0, Kind::Control, read.clone()).await.unwrap();
    assert_eq!((f.kind, f.body.len()), (Kind::Batches, 0), "{f:?}");
}

/// Why: the metrics' port asks nobody who they are: what it is sent may not fill the memory, nor
/// may who connects there keep a client or another node out.
#[test]
fn the_metrics_port_is_bounded() {
    let base = common::ports(2);
    let dir = tempfile::tempdir().unwrap();
    let _n = node(dir.path(), base, |v| v["max_conns"] = 8.into());
    let idle: Vec<_> = (0..80).map(|_| dial(base + 1)).collect();
    // (one past the bound is dropped, not kept)
    let mut one = [0; 1];
    let gone = |mut s: &TcpStream| matches!(s.read(&mut one.clone()), Ok(0) | Err(_));
    assert!(gone(&idle[79]));
    // a client is served all the same: a frame that is no hello is answered by the end
    let mut c = dial(base);
    c.write_all(&[9, 0, 0, 0, 200, 0, 0, 0, 0, 0, 0, 0, 0])
        .unwrap();
    assert!(matches!(c.read(&mut one), Ok(0) | Err(_)));
    drop(idle);
    std::thread::sleep(Duration::from_millis(100));
    // a request that never ends
    let mut s = dial(base + 1);
    let sent = (0..1024).find(|_| s.write_all(&[b'x'; 16 << 10]).is_err());
    assert!(sent.is_some(), "16 MiB of no request were taken");
    let mut s = dial(base + 1);
    s.write_all(b"GET /metrics HTTP/1.1\r\n\r\n").unwrap();
    let mut b = String::new();
    s.read_to_string(&mut b).unwrap();
    assert!(b.contains("leader0_applied_entry"), "{b}");
}

/// Why: a leader drops by age by what its peers say of their clocks. One that does not hear them
/// keeps all there is, till no disk has room.
#[tokio::test]
async fn three_nodes_drop_by_age_by_each_others_clocks() {
    let base = common::ports(2);
    use leader0_wire::proto::{AckStatus, Batch, Kind, LogId, encode_append, parse_frame_ack};
    let dir = tempfile::tempdir().unwrap();
    let bin = env!("CARGO_BIN_EXE_leader0-node");
    let mut init = Command::new(bin);
    init.args(["init", "--nodes", "3", "--base-port", &base.to_string()]);
    init.args(["--segment-mb", "1", "--dir"]).arg(dir.path());
    assert!(init.output().unwrap().status.success());
    let (mut to, mut token) = (vec![], String::new());
    let _nodes: Vec<_> = (0..3u16)
        .map(|i| {
            let p = dir.path().join(format!("node-{i}.json"));
            let b = std::fs::read(&p).unwrap();
            let mut v: serde_json::Value = serde_json::from_slice(&b).unwrap();
            v["listen_metrics"] = format!("127.0.0.1:{}", base + 5 + i).into();
            v["retention_ms"] = 1500.into();
            token = v["token"].as_str().unwrap().into();
            to.push(format!("tcp://127.0.0.1:{}", base + i).parse().unwrap());
            std::fs::write(&p, serde_json::to_vec(&v).unwrap()).unwrap();
            Running(
                Command::new(bin)
                    .args(["serve", "--config"])
                    .arg(p)
                    .spawn()
                    .unwrap(),
            )
        })
        .collect();
    let c = leader0_wire::client::MeshClient::new(to, token).unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    // (half a minute of them, 100 ms apart)
    for first in 0..300 {
        let b = Batch::encode(&log, first, &[(1, &[7; 200_000][..])]).unwrap();
        while !c
            .raw(0, Kind::Append, encode_append(1, &b))
            .await
            .is_ok_and(|f| {
                let a = parse_frame_ack(&f).unwrap().status;
                matches!(a, AckStatus::Ok | AckStatus::Duplicate)
            })
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let dropped = |i: u16| {
            let mut s = dial(base + 5 + i);
            s.write_all(b"GET /metrics HTTP/1.1\r\n\r\n").unwrap();
            let mut b = String::new();
            s.read_to_string(&mut b).unwrap();
            let oldest = (b.lines())
                .find(|l| l.starts_with("leader0_retention_oldest_entry "))
                .unwrap();
            // (the first entries are the cell's own)
            oldest
                .split(' ')
                .next_back()
                .unwrap()
                .parse::<u64>()
                .unwrap()
                > 5
        };
        if (0..3).all(dropped) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("nothing was dropped");
}

/// Why: the age limit is how long an operator may say that what a customer deletes lasts. The one event of
/// a cell that nobody writes to again fills no segment, and is to go from every disk all the same; and one
/// in a segment that was full, whose file is not to be kept for a next one with all it holds.
#[tokio::test]
async fn an_event_goes_from_the_disks_of_a_cell_that_nobody_writes_to_again() {
    let base = common::ports(2);
    use leader0_wire::proto::{AckStatus, Batch, Kind, LogId, encode_append, parse_frame_ack};
    let dir = tempfile::tempdir().unwrap();
    let bin = env!("CARGO_BIN_EXE_leader0-node");
    let mut init = Command::new(bin);
    init.args(["init", "--nodes", "3", "--base-port", &base.to_string()]);
    init.args(["--segment-mb", "4", "--dir"]).arg(dir.path());
    assert!(init.output().unwrap().status.success());
    let (mut to, mut token) = (vec![], String::new());
    let start = |i: u16| {
        let mut serve = Command::new(bin);
        serve.args(["serve", "--config"]);
        serve.arg(dir.path().join(format!("node-{i}.json")));
        Running(serve.spawn().unwrap())
    };
    for i in 0..3 {
        let p = dir.path().join(format!("node-{i}.json"));
        let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        v["retention_ms"] = 6000.into();
        token = v["token"].as_str().unwrap().into();
        to.push(format!("tcp://127.0.0.1:{}", base + i).parse().unwrap());
        std::fs::write(&p, serde_json::to_vec(&v).unwrap()).unwrap();
    }
    let mut nodes: Vec<_> = (0..3).map(start).collect();
    let c = leader0_wire::client::MeshClient::new(to, token).unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let event = b"what is to be forgotten";
    let filler = vec![7; 1 << 20];
    for (first, e) in (0..).zip([
        &event[..],
        &filler,
        &filler,
        &filler,
        &filler,
        &filler,
        event,
    ]) {
        let b = Batch::encode(&log, first, &[(1, e)]).unwrap();
        while !c
            .raw(0, Kind::Append, encode_append(3, &b))
            .await
            .is_ok_and(|f| {
                let a = parse_frame_ack(&f).unwrap().status;
                matches!(a, AckStatus::Ok | AckStatus::Duplicate)
            })
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    // The files under `at` that hold the event.
    fn hold(at: &Path, event: &[u8]) -> Vec<std::path::PathBuf> {
        let mut v = vec![];
        for f in std::fs::read_dir(at).into_iter().flatten().flatten() {
            let p = f.path();
            if p.is_dir() {
                v.extend(hold(&p, event));
            } else if std::fs::read(&p).is_ok_and(|b| b.windows(event.len()).any(|w| w == event)) {
                v.push(p);
            }
        }
        v
    }
    let held = hold(dir.path(), event);
    assert!(held.len() >= 6, "{held:?}");
    // (one starts again before its segment ended)
    drop(nodes.remove(2));
    nodes.push(start(2));
    let mut held = vec![];
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        held = hold(dir.path(), event);
        if held.is_empty() {
            return;
        }
    }
    panic!("five times its age on, it is in {held:?}");
}

/// Why: with scoped tokens given out, an unscoped one that makes a peer reaches every stream.
#[test]
fn scoped_tokens_without_a_peers_token_are_refused() {
    let base = common::ports(2);
    let dir = tempfile::tempdir().unwrap();
    let tokens = serde_json::json!([{"token": "t", "prefixes": ["a/"]}]);
    let mut n = node(dir.path(), base, |v| v["tokens"] = tokens.clone());
    let mut said = String::new();
    let mut out = n.0.stderr.take().unwrap();
    assert!(!n.0.wait().unwrap().success());
    out.read_to_string(&mut said).unwrap();
    assert!(said.contains("peer_token"), "{said}");
}

/// Why: without one the clients' token makes a peer, which is given the whole log.
#[test]
fn a_cell_of_several_without_a_peers_token_is_refused() {
    let base = common::ports(2);
    let dir = tempfile::tempdir().unwrap();
    let peer = serde_json::json!([{"id": 1, "domain": "d1", "addr": "tcp://127.0.0.1:1"}]);
    let mut n = node(dir.path(), base, |v| v["peers"] = peer.clone());
    let mut out = n.0.stderr.take().unwrap();
    let ended = (0..250).find_map(|_| {
        std::thread::sleep(Duration::from_millis(20));
        n.0.try_wait().unwrap()
    });
    assert!(ended.is_some_and(|e| !e.success()), "it runs");
    let mut said = String::new();
    out.read_to_string(&mut said).unwrap();
    assert!(said.contains("peer_token"), "{said}");
}

/// Why: a reader comes back to a node that has applied less than its cursor says (it was paused,
/// or started again). What it has read already comes after it subscribed, and is not news.
#[tokio::test]
async fn a_feed_does_not_repeat_what_its_cursor_is_past() {
    let base = common::ports(2);
    use leader0_wire::proto::{AckStatus, Batch, Kind, LogId, Subscribe, parse_frame_ack};
    let dir = tempfile::tempdir().unwrap();
    let _n = node(dir.path(), base, |_| {});
    drop(dial(base));
    let cfg = std::fs::read(dir.path().join("node-0.json")).unwrap();
    let cfg: serde_json::Value = serde_json::from_slice(&cfg).unwrap();
    let token = cfg["token"].as_str().unwrap().to_string();
    let to = vec![format!("tcp://127.0.0.1:{}", base).parse().unwrap()];
    let c = leader0_wire::client::MeshClient::new(to, token).unwrap();
    let batch = |writer: &str, epoch, first, n: u64| {
        let log = LogId {
            stream: "s".into(),
            writer: writer.into(),
            epoch,
        };
        let events: Vec<(u64, &[u8])> = (first..first + n).map(|i| (i, &b"x"[..])).collect();
        Batch::encode(&log, first, &events).unwrap()
    };
    let put = async |b: bytes::Bytes| {
        for _ in 0..1000 {
            let body = leader0_wire::proto::encode_append(1, &b);
            let f = c.raw(0, Kind::Append, body).await;
            // (a node just started has no leader yet)
            match f.map(|f| parse_frame_ack(&f).unwrap().status) {
                Ok(AckStatus::Ok | AckStatus::Duplicate) => return,
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
        panic!("never taken");
    };
    put(batch("a", 1, 0, 2)).await;
    let sub = Subscribe {
        stream: "s".into(),
        cursor: vec![
            ("a".into(), 1, 5),
            ("b".into(), 1, 3),
            // every epoch of c's below 3 was read to its end, and 3
            ("c".into(), 3, leader0_wire::cursor::FOLDED),
        ],
    };
    let mut feed = c.subscribe_raw(0, &sub).await.unwrap();
    let mut next = async || {
        let f = tokio::time::timeout(Duration::from_secs(10), feed.recv());
        f.await.unwrap().unwrap().body
    };
    assert!(next().await.is_empty());
    for b in [
        batch("a", 1, 2, 3),
        batch("b", 1, 0, 1),
        batch("c", 2, 0, 1),
        batch("c", 3, 0, 1),
        batch("b", 1, 1, 1),
    ] {
        put(b).await;
    }
    // (what it is partly past comes whole, as it does from the log)
    let news = [
        batch("b", 1, 2, 2),
        batch("a", 1, 5, 1),
        batch("c", 4, 0, 1),
        batch("d", 1, 0, 1),
    ];
    for b in &news {
        put(b.clone()).await;
        let got = Batch::parse(next().await).unwrap().id;
        assert_eq!(got, Batch::parse(b.clone()).unwrap().id);
    }
}

/// Why: a feed that reads slower than its stream is written reads on from the log, from where it
/// was: that place is not its cursor's, which may be past it, nor may it be read twice.
#[tokio::test]
async fn a_slow_feed_goes_on_from_its_place_and_its_cursor() {
    let base = common::ports(2);
    use leader0_wire::proto::{AckStatus, Batch, Kind, LogId, Subscribe, parse_frame_ack};
    let dir = tempfile::tempdir().unwrap();
    let _n = node(dir.path(), base, |_| {});
    drop(dial(base));
    let cfg = std::fs::read(dir.path().join("node-0.json")).unwrap();
    let cfg: serde_json::Value = serde_json::from_slice(&cfg).unwrap();
    let token = cfg["token"].as_str().unwrap().to_string();
    let to = vec![format!("tcp://127.0.0.1:{}", base).parse().unwrap()];
    let c = leader0_wire::client::MeshClient::new(to, token.clone()).unwrap();
    let batch = |writer: &str, epoch, first, n: u64| {
        let log = LogId {
            stream: "s".into(),
            writer: writer.into(),
            epoch,
        };
        let body = vec![7; if writer == "big" { 400_000 } else { 1 }];
        let events: Vec<_> = (first..first + n).map(|i| (i, &body[..])).collect();
        Batch::encode(&log, first, &events).unwrap()
    };
    let put = async |b: bytes::Bytes| {
        for _ in 0..500 {
            let body = leader0_wire::proto::encode_append(1, &b);
            let f = c.raw(0, Kind::Append, body).await;
            // (a node just started has no leader yet)
            match f.map(|f| parse_frame_ack(&f).unwrap().status) {
                Ok(AckStatus::Ok | AckStatus::Duplicate) => return,
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
        panic!("the node takes no append");
    };
    // more than a page of it is there before the feed is, and more than a socket takes after
    for i in 0..10 {
        put(batch("big", 1, i, 1)).await;
    }
    let sub = Subscribe {
        stream: "s".into(),
        cursor: vec![("big".into(), 1, 2), ("ahead".into(), 1, 90)],
    };
    // (its client reads all it is sent: a relay holds that back till all is written)
    let relay = tokio::net::TcpListener::bind(format!("127.0.0.1:{}", base + 2))
        .await
        .unwrap();
    let (open, mut gate) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let (mut from, _) = relay.accept().await.unwrap();
        let mut to = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", base))
            .await
            .unwrap();
        let ((mut r, mut w), (mut back, mut out)) = (from.split(), to.split());
        let reads = async {
            // (the answer to its hello, and the word that it is subscribed)
            let (mut b, mut all) = (vec![0; 1 << 16], 0);
            while !*gate.borrow_and_update() {
                tokio::select! {
                    n = tokio::io::AsyncReadExt::read(&mut back, &mut b), if all < 200_000 => {
                        all += n.as_ref().map_or(0, |n| *n);
                        tokio::io::AsyncWriteExt::write_all(&mut w, &b[..n.unwrap()]).await.unwrap();
                    }
                    _ = gate.changed() => {}
                }
            }
            tokio::io::copy(&mut back, &mut w).await
        };
        let _ = tokio::join!(tokio::io::copy(&mut r, &mut out), reads);
    });
    let to = vec![format!("tcp://127.0.0.1:{}", base + 2).parse().unwrap()];
    let slow = leader0_wire::client::MeshClient::new(to, token).unwrap();
    let mut feed = slow.subscribe_raw(0, &sub).await.unwrap();
    for i in 10..90 {
        put(batch("big", 1, i, 1)).await;
        put(batch("ahead", 1, i - 10, 1)).await;
    }
    for i in 80..91 {
        put(batch("ahead", 1, i, 1)).await;
    }
    open.send(true).unwrap();
    let mut got = std::collections::BTreeMap::<String, Vec<u64>>::new();
    while !got.contains_key("ahead") || got.get("big").is_none_or(|v| v.len() < 88) {
        let f = tokio::time::timeout(Duration::from_secs(10), feed.recv());
        let b = f.await.expect("more of the stream").unwrap().body;
        if b.is_empty() {
            continue;
        }
        let id = Batch::parse(b).unwrap().id;
        let of = got.entry(id.log.writer.clone()).or_default();
        of.push(id.first_seq);
    }
    assert_eq!(got["big"], (2..90).collect::<Vec<_>>());
    assert_eq!(got["ahead"], [90]);
}

/// Why: an append that asks for more copies than the cell has can never have them. Stored and
/// answered "not known", its client sends it again until it gives up, of a batch that is there.
#[tokio::test]
async fn an_append_that_asks_for_more_copies_than_the_cell_has_is_refused_unstored() {
    let base = common::ports(2);
    use leader0_wire::proto::{AckStatus, Batch, Kind, LogId, encode_append, parse_frame_ack};
    let dir = tempfile::tempdir().unwrap();
    let mut n = node(dir.path(), base, |_| {});
    drop(dial(base));
    let cfg = std::fs::read(dir.path().join("node-0.json")).unwrap();
    let cfg: serde_json::Value = serde_json::from_slice(&cfg).unwrap();
    let to = vec![format!("tcp://127.0.0.1:{}", base).parse().unwrap()];
    let token = cfg["token"].as_str().unwrap().to_string();
    let c = leader0_wire::client::MeshClient::new(to, token).unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let batch = |first| Batch::encode(&log, first, &[(first, &b"x"[..])]).unwrap();
    let put = async |copies, b: &bytes::Bytes| {
        let f = c.raw(0, Kind::Append, encode_append(copies, b)).await;
        parse_frame_ack(&f.unwrap()).unwrap().status
    };
    // (a node just started has no leader yet)
    let mut tries = 0;
    while put(1, &batch(0)).await == AckStatus::Unknown {
        tokio::time::sleep(Duration::from_millis(20)).await;
        tries += 1;
        assert!(tries < 1_000, "it takes no append");
    }
    for copies in [2, u8::MAX, 2] {
        assert_eq!(put(copies, &batch(1)).await, AckStatus::Rejected);
    }
    // it was not stored: this is its first time
    assert_eq!(put(1, &batch(1)).await, AckStatus::Ok);
    let mut out = n.0.stderr.take().unwrap();
    drop(n);
    let mut said = String::new();
    out.read_to_string(&mut said).unwrap();
    let why = "an append asks for 2 copies and the cell has 1 node";
    assert_eq!(said.matches(why).count(), 1, "{said}");
}

/// Why: a rollback, or a wrong path in a config, puts today's node on a cell's directory or the
/// cell's on today's. Each would take the other's log for its own: both must say whose it is, and
/// leave it as it was.
#[tokio::test]
async fn a_cell_and_today_s_node_each_refuse_the_other_s_directory_by_name() {
    let base = common::ports(2);
    use leader0_storage::log::{Config, Log};
    let files = |d: &Path| {
        let mut all = vec![];
        let mut todo = vec![d.to_path_buf()];
        while let Some(d) = todo.pop() {
            for e in std::fs::read_dir(d).unwrap() {
                let e = e.unwrap();
                match e.file_type().unwrap().is_dir() {
                    true => todo.push(e.path()),
                    // (a lock taken and let go is no change, nor a spare that a thread of the node
                    // that just closed is still at)
                    false
                        if ["LOCK", "spare-tmp"]
                            .iter()
                            .any(|x| e.file_name().to_string_lossy().contains(x)) => {}
                    // (in pieces: a log's files are written ahead, a quarter of a GiB each)
                    false => {
                        let mut f = std::fs::File::open(e.path()).unwrap();
                        let (mut b, mut len, mut crc) = (vec![0; 1 << 20], 0, 0);
                        while let n @ 1.. = f.read(&mut b).unwrap() {
                            (len, crc) = (len + n, crc32c::crc32c_append(crc, &b[..n]));
                        }
                        all.push((e.path(), len, crc));
                    }
                }
            }
        }
        all.sort();
        all
    };
    let stop = |mut n: Running| {
        n.0.kill().unwrap();
        n.0.wait().unwrap();
    };
    let dir = tempfile::tempdir().unwrap();
    let n = node(dir.path(), base, |_| {});
    drop(dial(base));
    stop(n);
    let cfg = std::fs::read(dir.path().join("node-0.json")).unwrap();
    let cfg: serde_json::Value = serde_json::from_slice(&cfg).unwrap();
    let data = std::path::PathBuf::from(cfg["data_dir"].as_str().unwrap());
    let was = files(&data);
    // (a node of today's, which keeps its log at <data_dir>/log as the release before it did)
    let e = Log::open(Config::new(data.join("log"))).err().unwrap();
    assert!(format!("{e:#}").contains("MANIFEST is format"), "{e:#}");
    assert_eq!(files(&data), was);

    let old = dir.path().join("old");
    // (what a node of 0.10 leaves: its log, in the storage's format of then)
    drop(Log::open(Config::new(old.join("log"))).unwrap());
    let was = files(&old);
    let to = old.clone();
    let mut n = node(dir.path(), base, move |v| {
        v["data_dir"] = to.to_str().unwrap().into();
    });
    let mut out = n.0.stderr.take().unwrap();
    assert!(!n.0.wait().unwrap().success());
    let mut said = String::new();
    out.read_to_string(&mut said).unwrap();
    assert!(
        said.contains(
            "a data directory of leader0 0.10 or before: this release does not read it, and \
             nothing copies its streams into a cell yet: keep the 0.10 cluster"
        ) && !said.contains("corrupt"),
        "{said}"
    );
    assert_eq!(files(&old), was);
}

/// Why: nobody was told that a batch is stored which waits for one before it. So when retention comes to
/// it, it may go, and its writer, who sends it again, needs no new epoch and is never refused: a refusal
/// would cost it all that it has on its way. The operator reads that it was so.
#[tokio::test]
async fn a_writer_stuck_at_a_gap_past_retention_goes_on_once_it_is_filled() {
    let base = common::ports(2);
    let port = base;
    use leader0_wire::proto::{AckStatus, Batch, Kind, LogId, encode_append, parse_frame_ack};
    let dir = tempfile::tempdir().unwrap();
    let mut node = node(dir.path(), port, |v| {
        v["segment_size"] = (1 << 20).into();
        v["retention_bytes"] = (4 << 20).into();
    });
    let said = node.0.stderr.take().unwrap();
    drop(dial(port));
    let cfg = std::fs::read(dir.path().join("node-0.json")).unwrap();
    let cfg: serde_json::Value = serde_json::from_slice(&cfg).unwrap();
    let to = vec![format!("tcp://127.0.0.1:{port}").parse().unwrap()];
    let token = cfg["token"].as_str().unwrap().to_string();
    let c = leader0_wire::client::MeshClient::new(to, token).unwrap();
    let put = async |stream: &str, epoch, first, len: usize| {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch,
        };
        let b = Batch::encode(&log, first, &[(1, &vec![7; len][..])]).unwrap();
        for _ in 0..500 {
            if let Ok(f) = c.raw(0, Kind::Append, encode_append(1, &b)).await
                && let Ok(a) = parse_frame_ack(&f)
                && a.status != AckStatus::Unknown
            {
                return a.status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("no answer")
    };
    // (it waits for the one before it, sent again and again, and has no other word: nobody reads it)
    let late = put("s", 1, 1, 10);
    let forgot = || metric(port + 1, "leader0_batches_forgotten_at_gap_total");
    assert_eq!(forgot(), Some(0));
    let turn = async {
        for first in 0..200 {
            put("other", 1, first, 200_000).await;
            if forgot() > Some(0) {
                break;
            }
        }
        // the one before it comes at last, in the same epoch
        put("s", 1, 0, 10).await
    };
    let (late, first) = tokio::join!(late, turn);
    assert_eq!((first, late), (AckStatus::Ok, AckStatus::Ok));
    assert!(forgot() > Some(0));
    drop(node);
    let mut log = String::new();
    std::io::BufReader::new(said)
        .read_to_string(&mut log)
        .unwrap();
    assert!(log.contains("waited at a gap till retention came"), "{log}");
    let of = "The last: of s by w in epoch 1, which has all below 0";
    assert!(log.contains(of), "{log}");
    assert!(!log.contains("0 batches forgotten"), "{log}");
}

/// Why: with two of three disks lost the third has no majority, and nothing brings one back: the
/// cell would serve reads and take no write for good. The operator says that they are lost.
#[tokio::test]
async fn a_cell_goes_on_from_one_disk_on_the_operator_s_word() {
    let base = common::ports(2);
    use leader0_wire::proto::{AckStatus, Batch, Kind, LogId, encode_append, parse_frame_ack};
    let bin = env!("CARGO_BIN_EXE_leader0-node");
    let dir = tempfile::tempdir().unwrap();
    let mut init = Command::new(bin);
    let of = [
        "init",
        "--base-port",
        &base.to_string(),
        "--segment-mb",
        "16",
        "--dir",
    ];
    init.args(of);
    assert!(init.arg(dir.path()).output().unwrap().status.success());
    let config = |i: u32| dir.path().join(format!("node-{i}.json"));
    let serve = |i: u32| {
        let mut c = Command::new(bin);
        c.args(["serve", "--config"]).arg(config(i));
        Running(c.stderr(Stdio::piped()).spawn().unwrap())
    };
    let form = |i: u32| {
        let mut c = Command::new(bin);
        let o = c.args(["form", "--config"]).arg(config(i)).output();
        let o = o.unwrap();
        let said = [o.stdout, o.stderr].concat();
        (o.status.success(), String::from_utf8(said).unwrap())
    };
    let cfg: serde_json::Value =
        serde_json::from_slice(&std::fs::read(config(0)).unwrap()).unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    // (till a leader takes it, on that many disks)
    let put = async |first, copies| {
        let token = cfg["token"].as_str().unwrap().to_string();
        let to = vec![format!("tcp://127.0.0.1:{}", base).parse().unwrap()];
        let c = leader0_wire::client::MeshClient::new(to, token).unwrap();
        let b = Batch::encode(&log, first, &[(first, &b"x"[..])]).unwrap();
        for _ in 0..200 {
            let f = c.raw(0, Kind::Append, encode_append(copies, &b)).await;
            if let Ok(f) = f
                && let status = parse_frame_ack(&f).unwrap().status
                && matches!(status, AckStatus::Ok | AckStatus::Duplicate)
            {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("batch {first} was never taken by {copies}");
    };
    let mut nodes: Vec<_> = (0..3).map(serve).collect();
    put(0, 3).await; // (a duplicate, if two disks had it when three were first asked for)
    // while another node runs, the cell may well have its majority
    nodes.remove(0);
    let (ok, said) = form(0);
    assert!(!ok && said.contains("node 1 answers"), "{said}");
    drop(nodes);
    let old = dir.path().join("n1-old");
    std::fs::rename(dir.path().join("n1"), &old).unwrap();
    std::fs::remove_dir_all(dir.path().join("n2")).unwrap();
    let (ok, said) = form(0);
    assert!(ok, "{said}");
    let nodes: Vec<_> = (0..3).map(serve).collect();
    // what it had is there, and what comes is on every disk
    assert_eq!(put(0, 1).await, AckStatus::Duplicate);
    put(1, 3).await;
    drop(nodes);
    // the disk that was only away says why it does not serve
    std::fs::remove_dir_all(dir.path().join("n1")).unwrap();
    std::fs::rename(old, dir.path().join("n1")).unwrap();
    let _two = [serve(0), serve(2)];
    let mut away = serve(1);
    let mut out = away.0.stderr.take().unwrap();
    assert!(!away.0.wait().unwrap().success());
    let mut said = String::new();
    out.read_to_string(&mut said).unwrap();
    assert!(
        said.contains("made again from the disk of another"),
        "{said}"
    );
}

/// Why: a cell made again from a disk that was behind lacks batches that their producer was told are
/// stored, and it never sends them again. What it sends next would wait for them for good: were that
/// acknowledged, no reader would ever have it. It is refused, and the SDKs go on in a new epoch.
#[tokio::test]
async fn a_cell_made_again_acknowledges_nothing_past_what_it_lost() {
    let base = common::ports(2);
    use leader0_wire::proto::*;
    let bin = env!("CARGO_BIN_EXE_leader0-node");
    let dir = tempfile::tempdir().unwrap();
    let (data, behind) = (dir.path().join("n0"), dir.path().join("behind"));
    let config = dir.path().join("node-0.json");
    let to = vec![format!("tcp://127.0.0.1:{}", base).parse().unwrap()];
    let c = leader0_wire::client::MeshClient::new(to, "cell".into()).unwrap();
    let batch = |epoch, first| {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch,
        };
        Batch::encode(&log, first, &[(first, &b"x"[..])]).unwrap()
    };
    let put = async |epoch, first| {
        let b = encode_append(1, &batch(epoch, first));
        for _ in 0..200 {
            if let Ok(f) = c.raw(0, Kind::Append, b.clone()).await
                && let status = parse_frame_ack(&f).unwrap().status
                && status != AckStatus::Unknown
            {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{first} of {epoch} was never answered");
    };
    let serve = || {
        let mut c = Command::new(bin);
        Running(c.args(["serve", "--config"]).arg(&config).spawn().unwrap())
    };
    let copy = |from: &Path, to: &Path| {
        let done = Command::new("cp").arg("-r").args([from, to]).status();
        assert!(done.unwrap().success());
    };
    let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos() as u64;

    let n = node(dir.path(), base, |v| v["token"] = "cell".into());
    assert_eq!(put(now, 0).await, AckStatus::Ok);
    drop(n);
    copy(&data, &behind);
    let n = serve();
    for first in 1..4 {
        assert_eq!(put(now, first).await, AckStatus::Ok);
    }
    drop(n);
    std::fs::remove_dir_all(&data).unwrap();
    copy(&behind, &data);
    let form = Command::new(bin)
        .args(["form", "--config"])
        .arg(&config)
        .status();
    assert!(form.unwrap().success());

    let n = serve();
    assert_eq!(put(now, 4).await, AckStatus::Rejected);
    // (what is there is, and what it still had to send comes in its turn: that heals no gap)
    assert_eq!(put(now, 0).await, AckStatus::Duplicate);
    assert_eq!(put(now, 1).await, AckStatus::Ok);
    assert_eq!(put(now, 4).await, AckStatus::Rejected);
    assert_eq!(
        metric(base + 1, "leader0_refused_past_a_loss_total"),
        Some(2)
    );
    // (so is that of a producer whose clock is most of a day ahead)
    let ahead = now + 23 * 3600 * 1_000_000_000;
    assert_eq!(put(ahead, 4).await, AckStatus::Rejected);
    // the producer's next epoch is read, and one of long after may come out of order, as ever
    assert_eq!(put(now + 1, 0).await, AckStatus::Ok);
    let later = now + 3 * 24 * 3600 * 1_000_000_000;
    let (one, none) = tokio::join!(put(later, 1), put(later, 0));
    assert_eq!((one, none), (AckStatus::Ok, AckStatus::Ok));
    drop(n);

    // a cell whose disks are all gone lost all: a blank one in its place is no new cell
    std::fs::remove_dir_all(&data).unwrap();
    let form = Command::new(bin)
        .args(["form", "--config"])
        .arg(&config)
        .status();
    assert!(form.unwrap().success());
    let _n = serve();
    assert_eq!(put(now, 4).await, AckStatus::Rejected);
    assert_eq!(put(now + 1, 0).await, AckStatus::Ok);
}

/// Why: a setting this build lacks and says nothing of is a promise broken in silence: a compacted
/// stream's values gone with the log's start, a deleted one's bytes kept, a plain disk under data
/// that must be on an encrypted one.
#[test]
fn a_setting_this_build_lacks_is_refused_by_name() {
    let base = common::ports(2);
    let of = |v: serde_json::Value| serde_json::json!({"a/*": v});
    let cases = [
        ("flush_delay_ms", 5.into(), "flush_delay_ms"),
        ("delete_within_ms", 2000.into(), "delete_within_ms"),
        // (a class that has its own age does not give the other streams one; and 0 would keep nothing)
        ("retention_ms", serde_json::Value::Null, "retention_ms"),
        ("retention_ms", 0.into(), "retention_ms"),
        ("retention_ms", u64::MAX.into(), "retention_ms"),
        (
            "streams",
            of(serde_json::json!({"retention_ms": 0})),
            "streams.a/*.retention_ms",
        ),
        (
            "require_encrypted_volume",
            true.into(),
            "require_encrypted_volume",
        ),
        (
            "streams",
            of(serde_json::json!({"export": true})),
            "that takes the node's export",
        ),
        (
            "streams",
            of(serde_json::json!({"compacted": true})),
            "streams.a/*.compacted",
        ),
        (
            "streams",
            of(serde_json::json!({"copies": 1})),
            "streams.a/*.copies",
        ),
        (
            "peers",
            serde_json::json!([{"id": 1, "domain": "domain-0", "addr": "tcp://127.0.0.1:1"}]),
            "domain",
        ),
    ];
    for (key, value, name) in cases {
        let dir = tempfile::tempdir().unwrap();
        let mut n = node(dir.path(), base, |v| v[key] = value.clone());
        let mut said = String::new();
        let mut out = n.0.stderr.take().unwrap();
        let ended = (0..250).find_map(|_| {
            std::thread::sleep(Duration::from_millis(20));
            n.0.try_wait().unwrap()
        });
        assert!(ended.is_some_and(|e| !e.success()), "{key}: it runs");
        out.read_to_string(&mut said).unwrap();
        assert!(said.contains(name), "{key}: {said}");
        assert!(
            !dir.path().join("n0").exists(),
            "{key}: written before it was refused"
        );
    }
}

/// Why: a cap of more segments than a log lists drops nothing: the cell takes writes till the list is
/// nearly full, and then none for good. Today's node says so at its start. So does one whose cap only
/// just fits: no segment is filled to its end, and the list would be full first.
#[test]
fn a_cap_that_the_log_cannot_reach_is_said_at_the_start() {
    let base = common::ports(2);
    for (segments, said) in [(2048u64, true), (1250, true), (1000, false)] {
        let dir = tempfile::tempdir().unwrap();
        let mut n = node(dir.path(), base, |v| {
            v["segment_size"] = (1u64 << 20).into();
            v["retention_bytes"] = (segments << 20).into();
        });
        let log = std::io::BufReader::new(n.0.stderr.take().unwrap());
        let mut lines = log.lines().map(Result::unwrap);
        let cap = lines.find(|l| l.contains("raise segment_size") || l.contains("serves on"));
        assert_eq!(
            cap.as_ref().map(|l| l.contains("segment_size")),
            Some(said),
            "{segments}: {cap:?}"
        );
    }
}

/// What `n` says of itself under `name` on its metrics' port.
fn metric(port: u16, name: &str) -> Option<u64> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    s.write_all(b"GET /metrics HTTP/1.1\r\n\r\n").ok()?;
    let mut b = String::new();
    s.read_to_string(&mut b).ok()?;
    let line = b.lines().find(|l| l.split(' ').next() == Some(name))?;
    line.split(' ').nth(1)?.parse().ok()
}

/// Why: with one log a cell, a leader's death stops every write of the cell, and every
/// read that is to show what was acknowledged, till another leads:
/// through the binary, its sockets and a client, that is the time of an election and not of
/// waiting for one, which was 150 ms at least. (The middle one of five: the machine is shared)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::disallowed_methods)] // (a real cell's time)
async fn a_killed_leader_stops_the_cell_for_a_moment_only() {
    let base = common::ports(2);
    let port = base;
    use leader0_wire::client::MeshClient;
    use leader0_wire::proto::{Batch, LogId};
    use std::sync::Arc;
    use std::time::Instant;
    // (in memory: the tests beside this one fill the disk, and a sync then takes 100 ms and more)
    let shm = Path::new("/dev/shm");
    let dir = match shm.is_dir() {
        true => tempfile::tempdir_in(shm).unwrap(),
        false => tempfile::tempdir().unwrap(),
    };
    let bin = env!("CARGO_BIN_EXE_leader0-node");
    let mut init = Command::new(bin);
    init.args(["init", "--base-port", &port.to_string()]);
    init.args(["--segment-mb", "16", "--dir"]).arg(dir.path());
    assert!(init.output().unwrap().status.success());
    let start = |i: u16| {
        let p = dir.path().join(format!("node-{i}.json"));
        let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        v["listen_metrics"] = format!("127.0.0.1:{}", port + 5 + i).into();
        std::fs::write(&p, serde_json::to_vec(&v).unwrap()).unwrap();
        let mut serve = Command::new(bin);
        serve.args(["serve", "--config"]).arg(p);
        let log = dir.path().join(format!("{i}.log"));
        let log = std::fs::File::options().create(true).append(true).open(log);
        Running(serve.stderr(log.unwrap()).spawn().unwrap())
    };
    let mut nodes: Vec<Running> = (0..3).map(start).collect();
    let at = |i| format!("tcp://127.0.0.1:{}", port + i).parse().unwrap();
    let cluster = std::fs::read(dir.path().join("cluster.json")).unwrap();
    let cluster: serde_json::Value = serde_json::from_slice(&cluster).unwrap();
    let token = cluster["token"].as_str().unwrap();
    let to = Arc::new(MeshClient::new((0..3).map(at).collect(), token.into()).unwrap());
    let mut seq = 0;
    let (mut stalls, mut reads) = (vec![], vec![]);
    for _ in 0..5 {
        // (one that leads, and all three with the log)
        let l = loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let of = |name| (0..3).map(move |i| metric(port + 5 + i, name));
            let applied: Vec<_> = of("leader0_applied_entry").collect();
            let leads = of("leader0_leads").position(|m| m == Some(1));
            if let Some(l) =
                leads.filter(|_| applied.iter().all(|a| *a > Some(0) && *a == applied[0]))
            {
                break l;
            }
        };
        let mut last = Instant::now();
        let (mut longest, mut killed) = (Duration::ZERO, false);
        let end = last + Duration::from_millis(600);
        let client = to.clone();
        let reader = tokio::spawn(async move {
            let (mut last, mut longest) = (Instant::now(), Duration::ZERO);
            while last < end {
                client.streams("", (l + 2) % 3).await.unwrap();
                longest = longest.max(last.elapsed());
                last = Instant::now();
            }
            longest
        });
        while last < end {
            if !killed && last + Duration::from_millis(500) > end {
                nodes[l].0.kill().unwrap();
                killed = true;
            }
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let b = Batch::encode(&log, seq, &[(0, b"x")]).unwrap();
            to.append((l + 1) % 3, &b, 2).await.unwrap();
            seq += 1;
            longest = longest.max(last.elapsed());
            last = Instant::now();
        }
        stalls.push(longest);
        reads.push(reader.await.unwrap());
        nodes[l] = start(l as u16);
    }
    // (an operator reads who leads since when, once a change)
    let logs = (0..3).map(|i| std::fs::read_to_string(dir.path().join(format!("{i}.log"))));
    let logs: String = logs.map(Result::unwrap).collect();
    let said = logs
        .lines()
        .filter(|l| l.contains(" leads, in term "))
        .count();
    assert!((6..100).contains(&said), "{said}: {logs}");
    stalls.sort_unstable();
    reads.sort_unstable();
    println!("writes {stalls:?}, reads {reads:?}");
    assert!(stalls[2] < Duration::from_millis(100), "{stalls:?}");
    // (asked again every 20 ms, till a leader has committed in its term)
    assert!(reads[2] < Duration::from_millis(40), "{reads:?}");
}

/// Why: nodes on hosts of their own (containers, machines) must be told of each other by address:
/// `init` wrote 127.0.0.1 alone, and nobody would have reached another host's node.
#[test]
fn init_with_hosts_gives_each_node_its_own_address() {
    let dir = tempfile::tempdir().unwrap();
    let init = |more: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_leader0-node"))
            .args(["init", "--base-port", "7000", "--dir"])
            .arg(dir.path())
            .args(more)
            .output()
            .unwrap();
        (
            out.status.success(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    let (ok, said) = init(&["--hosts", "a.example,10.0.0.2,c"]);
    assert!(ok, "{said}");
    let read = |f: &str| -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(dir.path().join(f)).unwrap()).unwrap()
    };
    let all = [
        "tcp://a.example:7000",
        "tcp://10.0.0.2:7000",
        "tcp://c:7000",
    ];
    assert_eq!(read("cluster.json")["nodes"], serde_json::json!(all));
    let one = read("node-1.json");
    assert_eq!(one["listen_tcp"], "0.0.0.0:7000");
    let peers: Vec<_> = one["peers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| &p["addr"])
        .collect();
    assert_eq!(peers, [all[0], all[2]]);
    // two nodes at one address, a port in a host, or a count that disagrees are refused
    for bad in [
        &["--hosts", "a,a,b"][..],
        &["--hosts", "a:1,b,c"],
        &["--hosts", "a,,c"],
        &["--hosts", "a,b,c", "--nodes", "1"],
        &["--hosts", "a,b,c,d"],
    ] {
        assert!(!init(bad).0, "{bad:?}");
    }
}

/// Why: a peer is given the whole log. The token that clients hold, `cluster.json`'s, makes none.
#[test]
fn the_clients_token_of_an_inited_cell_makes_no_peer() {
    let base = common::ports(2);
    use leader0_wire::proto::{Hello, Kind, PEER_PROTOCOL};
    let dir = tempfile::tempdir().unwrap();
    let bin = env!("CARGO_BIN_EXE_leader0-node");
    let init = Command::new(bin)
        .args([
            "init",
            "--base-port",
            &base.to_string(),
            "--segment-mb",
            "16",
            "--dir",
        ])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(init.status.success());
    let read = |f: &str| -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(dir.path().join(f)).unwrap()).unwrap()
    };
    let serve = Command::new(bin)
        .args(["serve", "--config"])
        .arg(dir.path().join("node-0.json"))
        .spawn()
        .unwrap();
    let _n = Running(serve);
    let said = |token: String, node_id, protocol: u32| {
        let h = Hello {
            token,
            node_id,
            incarnation: None,
            protocol: Some(protocol),
        };
        let h = serde_json::to_vec(&h).unwrap();
        let mut b = (h.len() as u32 + 9).to_le_bytes().to_vec();
        b.push(Kind::Hello as u8);
        b.extend([0; 8]);
        b.extend(h);
        let mut s = dial(base);
        s.write_all(&b).unwrap();
        // (an answer's first byte, or the end)
        matches!(s.read(&mut [0; 1]), Ok(1))
    };
    let hello = |token: String| said(token, Some(1), PEER_PROTOCOL);
    let (clients, node) = (read("cluster.json"), read("node-0.json"));
    let text = |v: &serde_json::Value| v.as_str().unwrap().to_string();
    assert!(
        !hello(text(&clients["token"])),
        "a client was taken for a peer"
    );
    assert!(hello(text(&node["peer_token"])), "a peer was refused");
    // (a client of before batch format 4 would connect, and then fail at every batch: it is
    // refused as a node of Core refuses it)
    let client = |protocol| said(text(&clients["token"]), None, protocol);
    assert!(client(PEER_PROTOCOL), "a client was refused");
    assert!(!client(17), "an old client was taken");
    // every node has the one peers' token, and no client is given it
    for i in 1..3 {
        assert_eq!(
            read(&format!("node-{i}.json"))["peer_token"],
            node["peer_token"]
        );
    }
    assert!(!clients.to_string().contains(&text(&node["peer_token"])));
}

/// Why: every stream has an age limit, and it is how long deleted data lasts: a config from `init`
/// has one, and the operator sees it.
#[test]
fn init_writes_an_age_limit() {
    let init = |more: &[&str]| {
        let dir = tempfile::tempdir().unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_leader0-node"))
            .args(["init", "--dir"])
            .arg(dir.path())
            .args(more)
            .output()
            .unwrap();
        let ages: Vec<u64> = (0..3)
            .filter_map(|i| std::fs::read(dir.path().join(format!("node-{i}.json"))).ok())
            .filter_map(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
            .filter_map(|v| v["retention_ms"].as_u64())
            .collect();
        let said = String::from_utf8_lossy(&out.stdout).into_owned();
        (out.status.success(), ages, said)
    };
    let (ok, ages, said) = init(&[]);
    assert!(ok && ages == [168 * 3_600_000; 3], "{ages:?}");
    assert!(said.contains("168 h"), "{said}");
    assert_eq!(init(&["--retention-hours", "2"]).1, [7_200_000; 3]);
    // (nor one that the node would refuse at start)
    for h in ["0", "876001"] {
        assert!(!init(&["--retention-hours", h]).0, "{h}");
    }
}

/// Why: a config that must be edited by hand on three machines is where they come to differ. `init`
/// writes where the data is and where metrics are served when it is told.
#[test]
fn init_writes_the_data_directory_and_the_metrics_port_it_is_told() {
    let dir = tempfile::tempdir().unwrap();
    let init = Command::new(env!("CARGO_BIN_EXE_leader0-node"))
        .args(["init", "--hosts", "a,b,c", "--data-dir", "/var/lib/leader0"])
        .args(["--metrics-port", "9100", "--dir"])
        .arg(dir.path())
        .status()
        .unwrap();
    assert!(init.success());
    for i in 0..3 {
        let b = std::fs::read(dir.path().join(format!("node-{i}.json"))).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
        assert_eq!(v["data_dir"], "/var/lib/leader0", "{v}");
        assert_eq!(v["listen_metrics"], "0.0.0.0:9100", "{v}");
    }
    // (and serves none that was not asked for: it has no token)
    let dir = tempfile::tempdir().unwrap();
    let init = Command::new(env!("CARGO_BIN_EXE_leader0-node"))
        .args(["init", "--dir"])
        .arg(dir.path())
        .status()
        .unwrap();
    assert!(init.success());
    let b = std::fs::read(dir.path().join("node-0.json")).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
    assert!(v["listen_metrics"].is_null(), "{v}");
}

/// Why: an operator types what today's node takes. What a cell has none of is said by name, with the
/// reason, and what nobody knows is not taken for a question to a cell.
#[test]
fn a_command_that_a_cell_has_none_of_says_why() {
    let says = |what: &str| {
        let bin = env!("CARGO_BIN_EXE_leader0-node");
        let out = Command::new(bin).arg(what).output().unwrap();
        let all = [out.stdout, out.stderr].concat();
        (out.status.success(), String::from_utf8(all).unwrap())
    };
    let (ok, version) = says("--version");
    assert!(ok && version.starts_with("leader0"), "{version}");
    let (ok, why) = says("place");
    assert!(!ok && why.contains("no place in a cell: "), "{why}");
    // a flag of the mesh's is not taken without a word
    let serve = |more: &[&str]| {
        let bin = env!("CARGO_BIN_EXE_leader0-node");
        let dir = tempfile::tempdir().unwrap();
        let init = Command::new(bin)
            .args(["init", "--dir"])
            .arg(dir.path())
            .status();
        assert!(init.unwrap().success());
        let out = Command::new(bin)
            .args(["serve", "--config"])
            .arg(dir.path().join("node-0.json"))
            .args(more)
            .env("HOSTNAME", "leader0-9")
            .output()
            .unwrap();
        assert!(!out.status.success());
        String::from_utf8(out.stderr).unwrap()
    };
    let why = serve(&["--force"]);
    assert!(why.contains("--force: not taken"), "{why}");
    // (a StatefulSet's pod is the node its name ends in)
    let why = serve(&["--member-from-hostname"]);
    assert!(why.contains("node 9 is not in the peer list"), "{why}");
    let (ok, usage) = says("plaice");
    assert!(!ok && usage.contains("leader0-node init"), "{usage}");
}

/// Why: a disk that fills is seen before writes stop, and a dashboard says which build each node
/// runs: under the mesh's names, so that one reads both.
#[test]
fn metrics_say_how_full_the_disk_is_and_which_build_runs() {
    let base = common::ports(2);
    let dir = tempfile::tempdir().unwrap();
    let _n = node(dir.path(), base, |_| {});
    drop(dial(base));
    let until = leader0_cell::clock::mono() + 20_000;
    let size = loop {
        if let Some(size) = metric(base + 1, "leader0_data_dir_capacity_bytes") {
            break size;
        }
        assert!(
            leader0_cell::clock::mono() < until,
            "no size of the disk: {}",
            page(base + 1)
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    let free = metric(base + 1, "leader0_data_dir_free_bytes").unwrap();
    assert!(0 < free && free <= size, "{free} of {size}");
    let page = page(base + 1);
    let build = page.lines().find(|l| l.starts_with("leader0_build_info{"));
    assert!(build.is_some_and(|b| b.contains("commit=\"")), "{build:?}");
    assert!(
        build.is_some_and(|b| b.contains("edition=\"cell\"")),
        "{build:?}"
    );
}

fn page(port: u16) -> String {
    let mut s = dial(port);
    s.write_all(b"GET /metrics HTTP/1.1\r\n\r\n").unwrap();
    let mut page = String::new();
    s.read_to_string(&mut page).unwrap();
    page
}

/// Why: the cell's build is the Enterprise one (`leader0-export/enterprise`): a stream has three
/// copies by default. The feature once came with the dependency on `leader0-node`; a build that
/// lost it would keep one copy of everything and say nothing.
#[test]
fn the_cell_s_default_is_three_copies_of_a_stream() {
    let c = leader0_export::config::NodeConfig::single(0, "d", "/x".into(), "t".into());
    assert_eq!(c.target_copies, 3);
}
