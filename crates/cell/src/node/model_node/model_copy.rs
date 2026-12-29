//! `leader0-node copy` into a cell, as today's copier sends it (`crate::copier::copy`):
//! a stream's batches to each node of the cell, and what is gone below them after
//! (crates/models/src/cell_copy.rs; the code is `crate::carry`).
use super::*;
use leader0_wire::client::MeshClient;
use leader0_wire::import::{Import, Position, Settle};
use leader0_wire::proto::{decode_timed_batches, encode_owner, encode_timed_batches};

fn client(c: &Cell) -> Arc<MeshClient> {
    let nodes =
        (c.cfgs.iter()).map(|c| format!("tcp://{}", c.listen_tcp.unwrap()).parse().unwrap());
    MeshClient::new(nodes.collect(), "own".into()).unwrap()
}

/// Sends a copy's request as the copier does, and says why it was refused.
fn ask(to: &mut To, req: Import, tail: &[u8]) -> Option<String> {
    let f = to.ask(Kind::Import, &encode_owner(&req, tail)).unwrap();
    (f.kind == Kind::Error).then(|| String::from_utf8_lossy(&f.body).into())
}

/// A `Take`'s body of these batches, each of no known time.
fn takes(of: &[Bytes]) -> Bytes {
    let mut body = bytes::BytesMut::new();
    for b in of {
        bytes::BufMut::put_u32_le(&mut body, b.len() as u32);
        bytes::BufMut::put_slice(&mut body, b);
    }
    encode_timed_batches(&vec![0; of.len()], &body)
}

/// What a reader from `at` gets of writer `w`'s log: the first batches of it.
fn read(to: &mut To, stream: &str, at: u64) -> Vec<Bytes> {
    let c = Control::ReadCursor {
        stream: stream.into(),
        cursor: vec![("w".into(), 1, at)],
        max_bytes: 16 << 20,
        times: false,
    };
    let f = to.control(&c).unwrap();
    assert_eq!(f.kind, Kind::Batches, "{:?}", f.body);
    unframed(f.body)
}

fn kib(stream: &str, i: u64) -> Bytes {
    big(&log(stream, "w", 1), i, 100 << 10)
}

/// A cell of one node whose retention keeps `mb` MiB.
fn keeps(n: u32, mb: Option<u64>) -> Cell {
    Cell::new(n, |c| c.retention_bytes = mb.map(|mb| mb << 20))
}

/// Why: a copy's writers and readers go on in the other cell where they were: batches, an owner's
/// stream, positions and a stream's beginning that retention took are all there, though each of
/// the cell's nodes was sent each batch, and a run again adds nothing.
#[test]
fn a_prefix_is_copied_from_a_cell_into_another() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (src, dst) = (keeps(1, Some(2)), keeps(3, None));
    let mut to = src.to(0);
    let mut n = 0;
    until("retention took the stream's beginning", || {
        assert_eq!(to.store(1, &kib("acme/s", n)), AckStatus::Ok);
        n += 1;
        read(&mut to, "acme/s", 0)[0] != kib("acme/s", 0)
    });
    // (two logs more than a page of positions, or of names, has)
    for s in ["acme/t", "acme/u"] {
        assert_eq!(to.store(1, &batch(&log(s, "w", 1), 0, 2, 0)), AckStatus::Ok);
        for g in ["g", "h"] {
            assert!(to.tell(&commit(s, g, vec![("w".into(), 1, 1)])).is_ok());
        }
    }
    let claim = OwnerReq::Claim {
        stream: "acme/own".into(),
        epoch: 7,
    };
    to.own(&claim, &[]).unwrap();
    let mine = Batch::encode(&log("acme/own", OWNER, 7), 0, &[(1, b"mine")]).unwrap();
    let append = OwnerReq::Append {
        stream: "acme/own".into(),
        epoch: 7,
        expect: Some(0),
        ckpt: true,
        told: false,
    };
    let (r, _) = to.own(&append, &mine).unwrap();
    assert!(matches!(r, OwnerResp::Stored { .. }), "{r:?}");

    // (a cell with no edition has no suspensions: a copy goes under none, and none of a run's
    // token is taken)
    let mut there = dst.to(leader(&dst, &[0, 1, 2]));
    let copy = |token| {
        rt.block_on(crate::copier::copy(
            &client(&src),
            &client(&dst),
            "acme/",
            token,
        ))
    };
    let e = format!("{:#}", copy(Some(4)).unwrap_err());
    assert!(e.contains("is not under the copy's token"), "{e}");
    let done = copy(None).unwrap();
    assert_eq!((done.streams, done.positions, done.refused), (4, 4, 0));
    let again = copy(None).unwrap();
    assert_eq!((again.batches, again.streams), (0, 4));

    let here = read(&mut to, "acme/s", 0);
    for at in 0..3 {
        let mut on = dst.to(at);
        until("each node applied the copy", || {
            read(&mut on, "acme/s", 0).len() == here.len()
        });
        assert_eq!(read(&mut on, "acme/s", 0), here, "node {at}");
    }
    for s in ["acme/t", "acme/u"] {
        assert_eq!(read(&mut there, s, 0), [batch(&log(s, "w", 1), 0, 2, 0)]);
        let c = Control::Position {
            group: "h".into(),
            stream: s.into(),
        };
        let r = there.tell(&c).unwrap();
        let ControlResp::Cursor { cursor, .. } = r else {
            panic!("{r:?}")
        };
        assert_eq!(cursor, Some(vec![("w".into(), 1, 1)]));
    }
    // (a batch sent again is a duplicate, and its writer goes on)
    assert_eq!(there.store(1, &kib("acme/s", n - 1)), AckStatus::Duplicate);
    assert_eq!(there.store(1, &kib("acme/s", n)), AckStatus::Ok);
    let claim = OwnerReq::Claim {
        stream: "acme/own".into(),
        epoch: 8,
    };
    let (claimed, _) = there.own(&claim, &[]).unwrap();
    let want = OwnerResp::Claimed {
        epoch: 8,
        len: 1,
        ckpt: Some(0),
    };
    assert_eq!(claimed, want);
}

/// Why: a copy's request is what a peer of the cluster sends: one that no copier sends is refused
/// whole, and a batch other than the one that is there under its identity is said to be.
#[test]
fn a_copy_s_request_that_cannot_be_taken_is_refused() {
    let dst = keeps(1, None);
    let mut there = dst.to(0);
    let token = None;
    let l = log("acme/s", "w", 1);
    let first = batch(&l, 0, 2, 0);
    let asks = Import::Take { token, keep: None };
    for _ in 0..2 {
        assert_eq!(
            ask(
                &mut there,
                asks.clone(),
                &takes(std::slice::from_ref(&first))
            ),
            None
        );
    }
    let other = batch(&l, 0, 2, 1);
    let why = ask(&mut there, asks.clone(), &takes(&[other])).unwrap();
    assert!(why.contains("conflict"), "{why}");
    // (past a gap it waits, the same once more too; another in its place does not)
    let past = batch(&l, 4, 2, 0);
    for _ in 0..2 {
        assert_eq!(
            ask(
                &mut there,
                asks.clone(),
                &takes(std::slice::from_ref(&past))
            ),
            None
        );
    }
    let why = ask(&mut there, asks.clone(), &takes(&[batch(&l, 4, 2, 1)])).unwrap();
    assert!(why.contains("waits there"), "{why}");
    assert_eq!(read(&mut there, "acme/s", 0), std::slice::from_ref(&first));
    let settle = |floor, gone| Import::Settle {
        token,
        stream: "acme/s".into(),
        with: Settle { floor, gone },
    };
    let gone = vec![("w".into(), 1, 2, 4)];
    assert_eq!(ask(&mut there, settle(0, gone), &[]), None);
    assert_eq!(read(&mut there, "acme/s", 0), [first.clone(), past]);
    // (deleted below the next epoch, its batches are refused for good)
    let gone = vec![("w".into(), 1, 0, 9)];
    assert_eq!(ask(&mut there, settle(2, gone), &[]), None);
    let why = ask(&mut there, asks.clone(), &takes(&[first])).unwrap();
    assert!(why.contains("deleted below"), "{why}");

    assert!(ask(&mut there, asks.clone(), &[9, 9]).is_some());
    assert_eq!(ask(&mut there, asks.clone(), &takes(&[])), None);
    let at = Position {
        group: "g".into(),
        stream: "__own".into(),
        generation: 0,
        cursor: vec![],
        missed: vec![],
    };
    let why = ask(&mut there, Import::Commit { token, at }, &[]).unwrap();
    assert!(why.contains("takes no copy"), "{why}");
    // (nor may a scoped token ask)
    let mut scoped = dst.bare(0, 20).greeted("scoped");
    let held = Import::Held {
        stream: "acme/s".into(),
        after: None,
    };
    assert_eq!(ask(&mut scoped, held, &[]).unwrap(), "forbidden");
}

/// Why: a copy reads a cell as it reads today's nodes: what it holds of a stream and from where,
/// each batch with when it was accepted, and the positions of its readers.
#[test]
fn a_cell_is_read_by_a_copy_as_a_node_is() {
    let src = keeps(1, None);
    let mut to = src.to(0);
    let l = log("acme/s", "w", 1);
    assert_eq!(to.store(1, &batch(&l, 0, 2, 0)), AckStatus::Ok);
    assert!(
        to.tell(&commit("acme/s", "g", vec![("w".into(), 1, 1)]))
            .is_ok()
    );
    let f = to.ask(
        Kind::Import,
        &encode_owner(
            &Import::Fetch {
                log: l.clone(),
                from: 0,
            },
            &[],
        ),
    );
    let f = f.unwrap();
    assert_eq!(f.kind, Kind::TimedBatches);
    let (times, _) = decode_timed_batches(f.body).unwrap();
    assert!(times.len() == 1 && times[0] > 0, "{times:?}");
    // (a log the cell does not have: nothing)
    let none = Import::Fetch {
        log: log("acme/s", "w", 9),
        from: 0,
    };
    let f = to.ask(Kind::Import, &encode_owner(&none, &[])).unwrap();
    assert_eq!(decode_timed_batches(f.body).unwrap().0, Vec::<u64>::new());
    let held = Import::Held {
        stream: "acme/s".into(),
        after: None,
    };
    let f = to.ask(Kind::Import, &encode_owner(&held, &[])).unwrap();
    let said: serde_json::Value = serde_json::from_slice(&f.body).unwrap();
    assert_eq!(said["logs"][0]["whole"], 2, "{said}");
    let streams = Import::Streams {
        prefix: "acme/".into(),
        after: String::new(),
    };
    let f = to.ask(Kind::Import, &encode_owner(&streams, &[])).unwrap();
    let said: serde_json::Value = serde_json::from_slice(&f.body).unwrap();
    assert_eq!(said["names"], serde_json::json!(["acme/s"]), "{said}");
    let positions = Import::Positions {
        prefix: "acme/".into(),
        after: None,
    };
    let f = to
        .ask(Kind::Import, &encode_owner(&positions, &[]))
        .unwrap();
    let said: serde_json::Value = serde_json::from_slice(&f.body).unwrap();
    assert_eq!(said["of"][0]["group"], "g", "{said}");
}

/// Why: a copier reads a cell a page at a time, from after the last it was told: each stream
/// and position once, a stream that has only its delete's floor too, and `more` only while some
/// are left; a fetch of a log's batches has all of them that fit.
#[test]
fn a_copy_reads_a_cell_a_page_at_a_time() {
    let src = keeps(1, None);
    let mut to = src.to(0);
    for s in ["acme/a", "acme/b"] {
        assert_eq!(to.store(1, &batch(&log(s, "w", 1), 0, 1, 0)), AckStatus::Ok);
    }
    let l = log("acme/s", "w", 1);
    assert_eq!(to.store(1, &batch(&l, 0, 1, 0)), AckStatus::Ok);
    assert_eq!(to.store(1, &batch(&l, 1, 1, 0)), AckStatus::Ok);
    let settle = Import::Settle {
        token: None,
        stream: "acme/f".into(),
        with: Settle {
            floor: 2,
            gone: vec![],
        },
    };
    assert_eq!(ask(&mut to, settle, &[]), None);
    // (one a Settle of nothing named has nothing to copy)
    let none = Import::Settle {
        token: None,
        stream: "acme/e".into(),
        with: Settle {
            floor: 0,
            gone: vec![],
        },
    };
    assert_eq!(ask(&mut to, none, &[]), None);
    for g in ["g1", "g2", "g3"] {
        assert!(
            to.tell(&commit("acme/s", g, vec![("w".into(), 1, 1)]))
                .is_ok()
        );
    }
    let mut said = |req: &Import| {
        let f = to.ask(Kind::Import, &encode_owner(req, &[])).unwrap();
        serde_json::from_slice::<serde_json::Value>(&f.body).unwrap()
    };
    let streams = |after: &str| Import::Streams {
        prefix: "acme/".into(),
        after: after.into(),
    };
    let page = said(&streams(""));
    assert_eq!(
        page["names"],
        serde_json::json!(["acme/a", "acme/b"]),
        "{page}"
    );
    assert_eq!(page["more"], true, "{page}");
    let page = said(&streams("acme/b"));
    assert_eq!(
        page["names"],
        serde_json::json!(["acme/f", "acme/s"]),
        "{page}"
    );
    assert_eq!(page["more"], false, "{page}");
    let positions = |after: Option<(&str, &str)>| Import::Positions {
        prefix: "acme/".into(),
        after: after.map(|(g, s)| (g.into(), s.into())),
    };
    let page = said(&positions(None));
    assert_eq!(
        (page["of"].as_array().unwrap().len(), &page["more"]),
        (2, &serde_json::json!(true)),
        "{page}"
    );
    let page = said(&positions(Some(("g1", "acme/s"))));
    let groups: Vec<_> = page["of"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["group"].clone())
        .collect();
    assert_eq!(
        (groups, &page["more"]),
        (vec!["g2".into(), "g3".into()], &serde_json::json!(false)),
        "{page}"
    );
    let fetch = Import::Fetch { log: l, from: 0 };
    let f = to.ask(Kind::Import, &encode_owner(&fetch, &[])).unwrap();
    assert_eq!(decode_timed_batches(f.body).unwrap().0.len(), 2);
}

/// Why: a copy's batch sent with no token that waits at a gap holds the leader's retention back
/// till patience passes, and no longer: a copy's Settle that comes in time finds it, and one that
/// never comes leaves no log kept for ever (`patience` and `lets_go` of `CellCopy`). A client's
/// holds nothing back, as before: it goes when retention comes to it. A copy with no token whose
/// batch was forgotten so is not the last one, and its rerun sends that batch again.
#[test]
fn a_batch_that_waits_at_a_gap_holds_retention_back_for_patience_and_no_longer() {
    let (_dir, mut n, mut to, t) = lone(|c| c.retention_bytes = Some(2 << 20));
    until("it leads", || {
        n.turn().unwrap();
        n.caught && n.core.leads()
    });
    let take = Import::Take {
        token: None,
        keep: None,
    };
    let mut put = |n: &mut Node, b: &Bytes| {
        let id = to.put(Kind::Append, &encode_append(1, b)).unwrap();
        until("it is answered", || {
            n.turn().unwrap();
            true
        });
        id
    };
    put(&mut n, &batch(&log("a/c", "w", 1), 2, 1, 0));
    // (after the client's: what is before the copy's goes)
    let copied = takes(&[batch(&log("a/s", "w", 1), 2, 1, 0)]);
    n.copy_asks((t, 1), encode_owner(&take, &copied)).unwrap();
    let other = log("a/o", "w", 1);
    for i in 0..40 {
        put(&mut n, &big(&other, i, 200 << 10));
    }
    let gapped = |n: &Node| n.core.table.gapped().count();
    until("the copy's waits at its gap", || {
        n.turn().unwrap();
        n.core
            .table
            .get("a/s")
            .is_some_and(|s| !s.logs[0].held.is_empty())
            && n.core
                .table
                .get("a/o")
                .is_some_and(|s| s.logs[0].next == 40)
    });
    let now = n.times().0;
    until("the client's is forgotten at retention", || {
        // (the leader retains at every tenth tick)
        (0..10).for_each(|_| n.core.tick(now));
        n.turn().unwrap();
        n.core.table.forgot == 1
    });
    for _ in 0..50 {
        (0..10).for_each(|_| n.core.tick(now));
        n.turn().unwrap();
    }
    assert_eq!((gapped(&n), n.core.table.forgot), (1, 1));
    assert!(n.core.table.get("a/c").unwrap().logs[0].held.is_empty());
    // (nine minutes on, it is kept still)
    for _ in 0..5 {
        (0..10).for_each(|_| n.core.tick(now + 9 * 60_000));
        n.turn().unwrap();
    }
    assert_eq!((gapped(&n), n.core.table.forgot), (1, 1));
    let later = now + crate::carry::PATIENCE_MS + 60_000;
    until("patience passed, the copy's is forgotten", || {
        (0..10).for_each(|_| n.core.tick(later));
        n.turn().unwrap();
        n.core.table.forgot == 2
    });
    assert_eq!(gapped(&n), 0);
    // (a rerun sends it again: the log is whole to before it, where the copier's Fetch begins)
    let s = |n: &Node| {
        n.core
            .table
            .get("a/s")
            .map(|s| (s.logs[0].next, s.logs[0].held.len()))
    };
    assert_eq!(s(&n), Some((0, 0)));
    n.copy_asks((t, 2), encode_owner(&take, &copied)).unwrap();
    let settle = Import::Settle {
        token: None,
        stream: "a/s".into(),
        with: Settle {
            floor: 0,
            gone: vec![("w".into(), 1, 0, 2)],
        },
    };
    n.copy_asks((t, 3), encode_owner(&settle, &[])).unwrap();
    until("the rerun's batch shows", || {
        n.turn().unwrap();
        s(&n) == Some((3, 0))
    });
}

/// Why: a node whose log is full takes no more of a copy's batches or positions, but takes its Settle and an owner's copy, which
/// lets what waited show and retention go on: the copy is not stuck where it fills the log.
#[test]
fn a_full_log_takes_a_copy_s_settle_and_no_batch() {
    let (_dir, mut n, _to, t) = lone(|_| {});
    until("it leads", || {
        n.turn().unwrap();
        n.caught && n.core.leads()
    });
    n.no_room = true;
    let to: crate::serve::To = (t, 1);
    let l = log("a/s", "w", 1);
    let take = Import::Take {
        token: None,
        keep: None,
    };
    let body = encode_owner(&take, &takes(&[batch(&l, 2, 1, 0)]));
    let why = n.copy_asks(to, body).unwrap_err().to_string();
    assert!(why.contains("the log is full"), "{why}");
    let settle = Import::Settle {
        token: None,
        stream: "a/s".into(),
        with: Settle {
            floor: 0,
            gone: vec![("w".into(), 1, 0, 2)],
        },
    };
    n.copy_asks(to, encode_owner(&settle, &[])).unwrap();
    // (and an owned stream's copy, which lets what waits in its owner's log show)
    let own = Control::Own {
        stream: "a/s".into(),
        epoch: 1,
        log: vec![(1, 0)],
        batch: None,
        gone: 0,
        acked: 0,
        ckpt: None,
        handed: false,
    };
    let own = Import::Own {
        token: None,
        own: Box::new(own),
    };
    n.copy_asks(to, encode_owner(&own, &[])).unwrap();
    // (but no more of what fills it, a position say)
    let commit = Import::Commit {
        token: None,
        at: Position {
            group: "g".into(),
            stream: "a/s".into(),
            generation: 1,
            cursor: vec![],
            missed: vec![],
        },
    };
    let why = n.copy_asks(to, encode_owner(&commit, &[])).unwrap_err();
    assert!(why.to_string().contains("the log is full"), "{why}");
}

/// Why: an operator runs `leader0-node copy` as typed, from one cell's cluster file into
/// another's, each of `tls://` nodes and their CA: the other cell is to have what the first holds.
#[test]
fn an_operator_s_copy_reaches_the_other_cell_as_it_is_typed() {
    let dir = tempfile::tempdir().unwrap();
    let tls = crate::tls::model::files(dir.path());
    let (src, dst) = (
        Cell::new(1, |c| c.tls = Some(tls.clone())),
        Cell::new(1, |c| c.tls = Some(tls.clone())),
    );
    let file = |c: &Cell, name: &str| {
        let node = format!("tls://{}", c.cfgs[0].listen_tcp.unwrap());
        let json = serde_json::json!({"token": "own", "nodes": [node], "ca": tls.ca});
        let f = dir.path().join(name);
        std::fs::write(&f, json.to_string()).unwrap();
        f
    };
    let (from, to) = (file(&src, "from.json"), file(&dst, "to.json"));
    let b = |first| batch(&log("a/s", "w", 1), first, 1, 0);
    for i in 0..3 {
        assert_eq!(src.to(0).store(1, &b(i)), AckStatus::Ok);
    }
    let args = ["leader0-node", "copy", "--prefix", "a/", "--from"];
    let all = args.iter().map(Into::into);
    let all = all.chain([from.into(), "--cluster".into(), to.as_os_str().to_owned()]);
    crate::cli::main_of(all).unwrap();
    let mut there = dst.to(0);
    let c = Control::ReadCursor {
        stream: "a/s".into(),
        cursor: vec![("w".into(), 1, 0)],
        max_bytes: 1 << 20,
        times: false,
    };
    let f = there.control(&c).unwrap();
    assert_eq!(unframed(f.body), [b(0), b(1), b(2)]);
}
