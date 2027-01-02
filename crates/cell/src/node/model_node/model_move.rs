//! A tenant moved between two cells of whole nodes while its clients write and read, with the
//! mover killed at every step, and the source's leader too.
use super::*;
use crate::mover::{Moved, Mover};
use crate::serve::MOVING;
use std::sync::atomic::{AtomicU64, AtomicUsize};

const TENANT: [&str; 2] = ["acme/", "_route/acme/"];

fn reach(c: &Cell) -> crate::mover::Cell {
    let nodes = (c.cfgs.iter()).map(|c| c.listen_tcp.unwrap().to_string());
    crate::mover::Cell::new(nodes.collect(), "own".into())
}

/// A run of the mover's from `src` to `dst`, that dies before its `dies`th step.
fn a_run<T>(
    (src, dst, token): (&Cell, &Cell, u64),
    told: &mut dyn FnMut(&str) -> Result<()>,
    f: impl FnOnce(&mut Mover) -> Result<T>,
) -> Result<T> {
    f(&mut Mover {
        tenant: "acme".into(),
        prefixes: TENANT.map(Into::into).into(),
        token,
        src: reach(src),
        dst: reach(dst),
        told,
    })
}

/// What the clients share: where the directory has the tenant, and what was acknowledged.
struct World {
    at: Vec<Vec<std::net::SocketAddr>>,
    home: AtomicUsize,
    stop: AtomicBool,
    /// Of each stream, how many batches.
    acked: [AtomicU64; 3],
    read: [AtomicU64; 3],
}

fn stream(i: usize) -> String {
    ["acme/a", "acme/b", "_route/acme/c"][i].into()
}

fn nth(i: usize, n: u64) -> Bytes {
    batch(&log(&stream(i), "w", 1), n, 1, 0)
}

impl World {
    /// A connection to a node of the tenant's cell, as the front would give one.
    fn dial(&self, n: &mut usize) -> (usize, Option<To>) {
        *n += 1;
        let home = self.home.load(Relaxed);
        let at = self.at[home][*n % 3];
        let Ok(s) = Tcp::connect(at) else {
            std::thread::sleep(Duration::from_millis(5));
            return (home, None);
        };
        let _ = s.set_nodelay(true);
        let mut to = To::plain(s);
        to.wait(Duration::from_millis(500));
        let greeted = to.hello("own", None, Some(PEER_PROTOCOL)).is_ok();
        (home, greeted.then_some(to))
    }

    /// Writes one batch after another, each until it is acknowledged.
    fn writes(&self, i: usize) {
        let (mut turn, mut on, mut n) = (i, (9, None), 0);
        while !self.stop.load(Relaxed) {
            let (b, since) = (nth(i, n), now());
            loop {
                if on.0 != self.home.load(Relaxed) || on.1.is_none() {
                    on = self.dial(&mut turn);
                }
                let Some(to) = &mut on.1 else { continue };
                let got = to.ask(Kind::Append, &encode_append(2, &b));
                match got.and_then(|f| parse_frame_ack(&f)).map(|a| a.status) {
                    Ok(AckStatus::Ok | AckStatus::Duplicate) => break,
                    Ok(AckStatus::Unknown) => std::thread::sleep(Duration::from_millis(2)),
                    Ok(s) => panic!("{} {n}: {s:?}", stream(i)),
                    Err(_) => on.1 = None,
                }
                assert!(now() - since < Duration::from_secs(30), "never taken");
            }
            n += 1;
            self.acked[i].store(n, Relaxed);
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Follows a stream, whichever cell it is in: every batch once, in order.
    fn follows(&self, i: usize) {
        let (mut turn, mut n) = (i, 0);
        while !(self.stop.load(Relaxed) && n >= self.acked[i].load(Relaxed)) {
            let Some(mut to) = self.dial(&mut turn).1 else {
                continue;
            };
            let Ok(id) = to.subscribe(&stream(i), vec![("w".into(), 1, n)]) else {
                continue;
            };
            while let Ok(f) = to.frame() {
                if f.kind != Kind::Push || f.req_id != id {
                    break;
                }
                if !f.body.is_empty() {
                    assert_eq!(f.body, nth(i, n), "{} {n}", stream(i));
                    n += 1;
                    self.read[i].store(n, Relaxed);
                }
            }
        }
    }
}

/// The tenant is in `cell` whole, on every node that is up; and in `other` nothing of it is
/// written or read.
fn is_in(w: &World, cell: &Cell, other: &Cell) {
    for i in 0..3 {
        let n = w.acked[i].load(Relaxed);
        for x in (0..3).filter(|&x| cell.up[x].is_some()) {
            let mut to = cell.to(x);
            let mut at = 0;
            until("all is there", || {
                let c = Control::ReadCursor {
                    stream: stream(i),
                    cursor: vec![("w".into(), 1, at)],
                    max_bytes: 1 << 20,
                    times: false,
                };
                // (a node that has yet to apply that the cell has it says so, and is asked again)
                let f = to.control(&c).unwrap();
                if f.kind == Kind::Error {
                    assert_eq!(&f.body[..], MOVING.as_bytes());
                    return false;
                }
                assert_eq!(f.kind, Kind::Batches);
                for b in unframed(f.body) {
                    assert_eq!(b, nth(i, at), "{}", stream(i));
                    at += 1;
                }
                at >= n
            });
        }
        for x in (0..3).filter(|&x| other.up[x].is_some()) {
            let mut to = other.to(x);
            assert_eq!(to.append(2, &nth(i, 0)).status, AckStatus::Unknown);
            until("reads are refused", || {
                to.tell(&all_of(&stream(i))).is_err()
            });
        }
    }
}

/// Why: a tenant is moved while it works. Whatever dies, and at whichever step, no write that was
/// acknowledged may be lost or stored twice, no reader may miss one or see one twice, and a move
/// that is run again ends, or is given up and leaves the tenant where it was.
#[test]
fn a_tenant_moves_under_load_whoever_dies() {
    let mut cells = [Cell::new(3, |_| {}), Cell::new(3, |_| {})];
    let at = |c: &Cell| c.cfgs.iter().map(|c| c.listen_tcp.unwrap()).collect();
    let w = World {
        at: cells.iter().map(at).collect(),
        home: AtomicUsize::new(0),
        stop: AtomicBool::new(false),
        acked: Default::default(),
        read: Default::default(),
    };
    std::thread::scope(|s| {
        // (a test that fails lets go of its clients)
        struct Stops<'a>(&'a World);
        impl Drop for Stops<'_> {
            fn drop(&mut self) {
                self.0.stop.store(true, Relaxed);
            }
        }
        let _stops = Stops(&w);
        let writers: Vec<_> = (0..3)
            .map(|i| {
                let w = &w;
                s.spawn(move || w.follows(i));
                s.spawn(move || w.writes(i))
            })
            .collect();
        until("they write", || {
            w.acked.iter().all(|n| n.load(Relaxed) > 20)
        });
        let (mut token, mut killed) = (0, 0);
        // one move after another, there and back, each with the mover killed a step later. A move
        // copies all the tenant has, in passes (a list, then pulls of what the target's log takes),
        // and there are more of them as the clients write: a pass is as many as the machine is slow
        // for them (up to `mover::PASSES`). A copy step past four in a row, the next pass's list
        // too, is no new place to die, or on a slow machine (llvm-cov's) the moves would have more
        // steps than the kills come to
        for dies in 0.. {
            let home = w.home.load(Relaxed);
            let [a, b] = &mut cells;
            let (src, dst) = if home == 0 { (a, b) } else { (b, a) };
            assert!(dies < 60, "a move of ever more steps");
            token += 1;
            let (mut steps, mut places) = (Vec::<String>::new(), 0);
            let mut down = None;
            let got: Result<Moved> = {
                let mut told = |what: &str| {
                    let copies = |s: &str| matches!(s, "list" | "pull" | "import");
                    let again = copies(what)
                        && steps.len() >= 4
                        && steps[steps.len() - 4..].iter().all(|s| copies(s));
                    if !again {
                        ensure!(places != dies, "killed");
                        places += 1;
                    }
                    steps.push(what.to_string());
                    Ok(())
                };
                a_run((src, dst, token), &mut told, |m| m.run())
            };
            let whole = got.is_ok();
            if let Err(e) = &got {
                assert_eq!(e.to_string(), "killed", "{steps:?}");
                // the source's leader dies too, once in a while
                if dies % 5 == 3 {
                    let n = leader(src, &[0, 1, 2]);
                    src.stop(n);
                    (down, killed) = (Some(n), killed + 1);
                }
                token += 1;
                let mut told = |_: &str| Ok(());
                if dies % 2 == 0 {
                    a_run((src, dst, token), &mut told, |m| m.run()).unwrap();
                } else {
                    let back = a_run((src, dst, token), &mut told, |m| {
                        m.back()?;
                        m.forget()
                    });
                    // (the last step but one closed the source, and the last may have opened it)
                    back.unwrap();
                }
            }
            if whole || dies % 2 == 0 {
                w.home.store(1 - home, Relaxed);
                is_in(&w, dst, src);
                token += 1;
                a_run((src, dst, token), &mut |_| Ok(()), |m| {
                    m.retire(0, std::time::Duration::from_secs(30))
                })
                .unwrap();
                let list = Control::Streams {
                    prefix: "".into(),
                    after: "".into(),
                    limit: 10,
                    local: false,
                    have: None,
                };
                let names = (0..3)
                    .find(|&n| src.up[n].is_some())
                    .map(|n| src.to(n).tell(&list));
                let Some(Ok(ControlResp::Streams { names, .. })) = names else {
                    panic!("{names:?}")
                };
                assert!(names.is_empty(), "{names:?}");
            } else {
                is_in(&w, src, dst);
            }
            if let Some(n) = down {
                src.start(n);
                until("it is back", || {
                    src.page(n, "/ready").starts_with("HTTP/1.1 200")
                });
            }
            if whole {
                assert!(dies > 10 && killed > 1, "{steps:?}");
                break;
            }
        }
        w.stop.store(true, Relaxed);
        writers.into_iter().for_each(|w| w.join().unwrap());
    });
    let n = |a: &[AtomicU64; 3]| a.iter().map(|n| n.load(Relaxed)).collect::<Vec<_>>();
    assert_eq!(n(&w.acked), n(&w.read));
    let home = w.home.load(Relaxed);
    is_in(&w, &cells[home], &cells[1 - home]);
}

/// Two cells of a node each, and a tenant in the first: a stream, an owned one, a position.
fn two() -> [Cell; 2] {
    let cells = [Cell::new(1, |_| {}), Cell::new(1, |_| {})];
    let mut to = cells[0].to(0);
    assert_eq!(to.store(1, &nth(0, 0)), AckStatus::Ok);
    assert_eq!(
        to.store(1, &batch(&log("other/x", "w", 1), 0, 1, 0)),
        AckStatus::Ok
    );
    let (r, _) = to.own(&claim("acme/own"), &[]).unwrap();
    assert!(matches!(r, OwnerResp::Claimed { .. }), "{r:?}");
    let c = Control::Commit {
        missed: vec![],
        group: "g".into(),
        stream: stream(0),
        cursor: vec![("w".into(), 1, 1)],
        generation: 0,
    };
    assert!(to.tell(&c).is_ok());
    cells
}

fn claim(stream: &str) -> OwnerReq {
    OwnerReq::Claim {
        stream: stream.into(),
        epoch: 1,
    }
}

/// Why: once the target is open the source is the wrong cell to ask. An answer of its own, a
/// "nothing there" not the least, would have a client write twice or start again.
#[test]
fn a_cell_that_a_tenant_left_says_so_whatever_it_is_asked() {
    let cells = two();
    let (a, b) = (&cells[0], &cells[1]);
    // a move here of names that are in use is refused, with nothing done
    let e = a_run((b, a, 1), &mut |_| Ok(()), |m| m.run()).unwrap_err();
    assert!(e.to_string().contains("already"), "{e:#}");
    a_run((a, b, 1), &mut |_| Ok(()), |m| m.run()).unwrap();
    let id = |s: &str| BatchId {
        log: log(s, "w", 1),
        first_seq: 0,
    };
    let s = stream(0);
    let asks = [
        all_of(&s),
        Control::Floor { stream: s.clone() },
        Control::Ends { stream: s.clone() },
        Control::Latest { stream: s.clone() },
        Control::FetchLog {
            log: log(&s, "w", 1),
            from_seq: 0,
            end: None,
            max_bytes: 100,
            times: false,
        },
        // (an owner's log is read by who may write it)
        Control::FetchLog {
            log: log("acme/own", OWNER, 1),
            from_seq: 0,
            end: None,
            max_bytes: 100,
            times: false,
        },
        Control::Position {
            group: "g".into(),
            stream: s.clone(),
        },
        Control::Commit {
            missed: vec![],
            group: "g".into(),
            stream: s.clone(),
            cursor: vec![("w".into(), 1, 1)],
            generation: 0,
        },
        Control::Delete { stream: s.clone() },
        Control::Fetch {
            ids: vec![id("other/x"), id(&s)],
        },
        Control::Streams {
            prefix: "acme/a".into(),
            after: "".into(),
            limit: 10,
            local: false,
            have: None,
        },
    ];
    let mut to = a.to(0);
    for c in &asks {
        let f = to.control(c).unwrap();
        assert_eq!(
            (f.kind, &f.body[..]),
            (Kind::Error, MOVING.as_bytes()),
            "{c:?}"
        );
        let f = b.to(0).control(c).unwrap();
        assert!(
            f.kind != Kind::Error || matches!(c, Control::Fetch { .. }),
            "{c:?}: {f:?}"
        );
    }
    for r in [
        claim("acme/own"),
        OwnerReq::Control {
            stream: "acme/own".into(),
            epoch: 1,
        },
    ] {
        let (r, _) = to.own(&r, &[]).unwrap();
        let unknown = matches!(
            r,
            OwnerResp::Refused {
                code: OwnerCode::Unknown,
                ..
            }
        );
        assert!(unknown, "{r:?}");
    }
    let r = OwnerReq::Append {
        stream: "acme/own".into(),
        epoch: 1,
        expect: None,
        ckpt: false,
        told: false,
    };
    let e = Batch::encode(&log("acme/own", OWNER, 1), 0, &[(0, b"x")]).unwrap();
    let (r, _) = to.own(&r, &e).unwrap();
    assert!(format!("{r:?}").contains(MOVING), "{r:?}");
    let sub = to.subscribe(&s, vec![]).unwrap();
    assert_eq!(to.answer(sub).unwrap().kind, Kind::Error);
    let many = SubscribeMany {
        add: vec![s.clone(), "other/x".into()],
        ..SubscribeMany::default()
    };
    let f = to
        .ask(Kind::SubscribeMany, &serde_json::to_vec(&many).unwrap())
        .unwrap();
    let r: FeedChanged = serde_json::from_slice(&f.body).unwrap();
    assert_eq!(
        (r.added, r.refused),
        (vec!["other/x".into()], vec![(s.clone(), MOVING.into())])
    );
    // a list of all names those that are here, and the other tenant's are as they were
    let all = Control::Streams {
        prefix: "".into(),
        after: "".into(),
        limit: 10,
        local: false,
        have: None,
    };
    let names = |to: &mut To| match to.tell(&all) {
        Ok(ControlResp::Streams { names, .. }) => names,
        x => panic!("{x:?}"),
    };
    assert_eq!(names(&mut to), ["other/x"]);
    // (the one asked to delete `acme/a` above did)
    assert_eq!(names(&mut b.to(0)), ["acme/own"]);
    assert_eq!(to.read(&all_of("other/x")).len(), 1);
}

/// Why: a run that was killed may have opened the target with its last word. Given up then, the
/// tenant would be served by both cells.
#[test]
fn a_move_that_is_through_is_not_given_up() {
    let cells = two();
    let (a, b) = (&cells[0], &cells[1]);
    let ok = &mut |_: &str| Ok(());
    let e = a_run((a, b, 1), ok, |m| {
        m.retire(0, std::time::Duration::from_secs(30))
    })
    .unwrap_err();
    assert!(e.to_string().contains("not open"), "{e:#}");
    a_run((a, b, 2), ok, |m| m.run()).unwrap();
    let e = a_run((a, b, 3), ok, |m| m.back()).unwrap_err();
    assert!(e.to_string().contains("goes forward"), "{e:#}");
    assert!(a.to(0).tell(&all_of(&stream(0))).is_err());
    assert_eq!(b.to(0).read(&all_of(&stream(0))), [nth(0, 0)]);
    // run again, it finds all done (and says which stay the move began); and a run before it does
    // nothing any more
    let done = Moved {
        born: 2,
        ..Moved::default()
    };
    assert_eq!(a_run((a, b, 4), ok, |m| m.run()).unwrap(), done);
    a_run((a, b, 5), ok, |m| {
        m.retire(0, std::time::Duration::from_secs(30))
    })
    .unwrap();
    let e = a_run((a, b, 4), ok, |m| {
        m.retire(0, std::time::Duration::from_secs(30))
    })
    .unwrap_err();
    assert!(e.to_string().contains("later run"), "{e:#}");
}

/// Why: names, batches and rows go a page at a time, and the first and the last of a page are
/// where one is forgotten.
#[test]
fn a_tenant_of_many_streams_moves_page_by_page() {
    let cells = two();
    let (a, b) = (&cells[0], &cells[1]);
    let of = |i: usize| log(&format!("acme/m{i:02}"), "w", 1);
    let mut to = a.to(0);
    for i in 0..20 {
        // (one larger than a page is, and one of many small ones)
        for n in 0..if i == 7 { 40 } else { 3 } {
            let l = if i == 5 && n == 1 {
                big(&of(i), n, 5000)
            } else {
                batch(&of(i), n, 1, 0)
            };
            assert_eq!(to.store(1, &l), AckStatus::Ok);
        }
        let c = Control::Commit {
            missed: vec![],
            group: "g".into(),
            stream: of(i).stream,
            cursor: vec![("w".into(), 1, i as u64)],
            generation: 0,
        };
        assert!(i % 3 == 0 || to.tell(&c).is_ok());
    }
    let position = |to: &mut To, i| {
        let c = Control::Position {
            group: "g".into(),
            stream: of(i).stream,
        };
        match to.tell(&c) {
            Ok(ControlResp::Cursor { cursor, .. }) => cursor,
            x => panic!("{x:?}"),
        }
    };
    let all = |to: &mut To| -> Vec<_> {
        let of = |i| (to.read(&all_of(&of(i).stream)), position(to, i));
        (0..20).map(of).collect()
    };
    let was = all(&mut to);
    // (a page is one op of the target's: larger than what is asked for only if one stream is)
    let (mut after, mut pages) = (String::new(), 0);
    loop {
        let ask = asks(&crate::moves::Ask::Rows {
            prefixes: TENANT.map(Into::into).into(),
            after,
            most: 4 << 10,
        });
        let f = to.ask(Kind::Raft, &ask).unwrap();
        let crate::moves::Said::Rows(p) = serde_json::from_slice(&f.body[1..]).unwrap() else {
            panic!("{f:?}");
        };
        let len = |b: serde_json::Result<Vec<u8>>| b.unwrap().len();
        let bytes = len(serde_json::to_vec(&p.rows)) + len(serde_json::to_vec(&p.positions));
        assert!(p.rows.len() == 1 || bytes <= 1 << 10, "{bytes} bytes");
        pages += 1;
        match p.upto {
            Some(n) => after = n,
            None => break,
        }
    }
    assert!(pages > 3, "{pages}");
    // (each name is a view of the stream: one named again and again is refused, not read so often)
    let twice = asks(&crate::moves::Ask::Pull {
        streams: vec![(of(0).stream.to_string(), (0, 0)); 2],
        most: 4 << 10,
    });
    let e = format!("{:?}", to.ask(Kind::Raft, &twice));
    assert!(e.contains("named twice"), "{e}");
    let mut steps = vec![];
    let told = &mut |what: &str| {
        steps.push(what.to_string());
        Ok(())
    };
    a_run((a, b, 1), told, |m| m.run()).unwrap();
    let n = |what: &str| steps.iter().filter(|s| *s == what).count();
    assert!(
        (4..20).contains(&n("rows")) && n("list") > 7 && n("import") > 6,
        "{steps:?}"
    );
    assert_eq!(all(&mut b.to(0)), was);
}

/// Why: a run that ends after the fence is run again while the tenant may not write. In a cell that
/// was restored the tenant's stay is the cell's, before the fence as after it: else the target would
/// take the source for another, and all would be copied once more.
#[test]
fn a_move_out_of_a_restored_cell_goes_on_where_it_was() {
    let cells = [Cell::new(1, |_| {}), Cell::new(1, |_| {})];
    let (a, b) = (&cells[0], &cells[1]);
    let mut to = a.to(0);
    use crate::mv::Step::*;
    for step in [Hold { src: (1, 0) }, Rows(Default::default()), Open] {
        let m = crate::mv::Move {
            tenant: "".into(),
            prefixes: vec!["".into()],
            token: 5,
            step,
        };
        let mut b = vec![0];
        serde_json::to_writer(&mut b, &crate::moves::Ask::Step(m)).unwrap();
        let f = to.ask(Kind::Raft, &b).unwrap();
        assert!(f.body.starts_with(b"\x00{\"step\":{\"Ok\""), "{f:?}");
    }
    assert_eq!(to.store(1, &nth(0, 0)), AckStatus::Ok);
    let ends = &mut |what: &str| {
        ensure!(what != "close", "it dies");
        Ok(())
    };
    a_run((a, b, 6), ends, |m| m.run()).unwrap_err();
    let mut copied = 0;
    let told = &mut |what: &str| {
        copied += (what == "import") as usize;
        Ok(())
    };
    a_run((a, b, 7), told, |m| m.run()).unwrap();
    assert_eq!(copied, 0);
    assert_eq!(b.to(0).read(&all_of(&stream(0))), [nth(0, 0)]);
}

/// Why: whoever may send a mover's frames may empty a cell; and what the log took once, every
/// node applies.
#[test]
fn only_a_mover_with_the_cell_s_token_is_heard_and_only_whole_batches() {
    let cells = two();
    let a = &cells[0];
    let step = |prefix: &str| {
        let m = crate::mv::Move {
            tenant: "acme".into(),
            prefixes: vec![prefix.into()],
            token: 9,
            step: crate::mv::Step::Hold { src: (1, 0) },
        };
        let mut b = vec![0];
        b.extend(serde_json::to_vec(&crate::moves::Ask::Step(m)).unwrap());
        b
    };
    let mut scoped = To::new(a.cfgs[0].listen_tcp.unwrap(), "scoped");
    let refused = |to: &mut To, b: &[u8]| {
        let f = to.ask(Kind::Raft, b).unwrap();
        assert_eq!(f.kind, Kind::Error);
        String::from_utf8(f.body.to_vec()).unwrap()
    };
    assert_eq!(refused(&mut scoped, &step("a")), "forbidden");
    let mut to = a.to(0);
    for p in ["", "_", "__positions"] {
        refused(&mut to, &step(p));
    }
    // (nor the whole cell, but by its own name)
    let nameless = |prefix| {
        let b = String::from_utf8(step(prefix)).unwrap();
        b.replace("acme", "").into_bytes()
    };
    assert_eq!(refused(&mut scoped, &nameless("")), "forbidden");
    refused(&mut to, &nameless("a"));
    let f = to.ask(Kind::Raft, &nameless("")).unwrap();
    assert_eq!(&f.body[..], b"\x00{\"step\":{\"Err\":\"in_use\"}}");
    for b in [&b""[..], b"\x02", b"\x00{", b"\x01short"] {
        refused(&mut to, b);
    }
    let import = |ident: u64, b: &[u8]| {
        let mut o = vec![1];
        o.extend(crate::mv::import_head(9, "acme"));
        let recs = [(false, 1, ident, b)];
        crate::mv::put_chunk(&mut o, ("acme/a", (0, 0), (1, 0), false), recs.into_iter());
        o
    };
    let b = nth(0, 0);
    let mut rotten = b.to_vec();
    *rotten.last_mut().unwrap() ^= 1;
    let ident = crate::op::ident(&b);
    refused(&mut to, &import(ident, &rotten));
    refused(&mut to, &import(ident ^ 1, &b));
    // (a whole one goes to the log, where no move is on)
    let f = to.ask(Kind::Raft, &import(ident, &b)).unwrap();
    assert_eq!(&f.body[..], b"\x00{\"step\":{\"Err\":\"phase\"}}");
}

/// A node on this test's thread that a tenant's one stream is moved to in one group: a batch, then
/// one that waits at a gap and that retention took in the source; and what the node has a client
/// told of each step.
fn moved_in_one_group(
    n: &mut Node,
    t: usize,
    (tenant, prefixes): (&str, &[&str]),
    held: (u64, u32, u64, u64),
) {
    let (s, b) = (stream(0), nth(0, 0));
    let step = |step| crate::mv::Move {
        tenant: tenant.into(),
        prefixes: prefixes.iter().map(|p| p.to_string()).collect(),
        token: 1,
        step,
    };
    let row = crate::mv::Row {
        forgot: false,
        whole: false,
        tier: false,
        name: s.clone(),
        floor: 0,
        newest: (5, 0),
        logs: vec![crate::mv::RowLog {
            writer: "w".into(),
            epoch: 1,
            start: 0,
            next: 1,
            last: (0, crate::op::ident(&b)),
            held: vec![held],
        }],
        own: None,
        aged: Default::default(),
    };
    let page = crate::mv::Page {
        rows: vec![row],
        ..Default::default()
    };
    let mut import = vec![1];
    import.extend(crate::mv::import_head(1, tenant));
    let recs = [(false, 1, crate::op::ident(&b), &b[..])];
    crate::mv::put_chunk(&mut import, (&s, (0, 0), (5, 0), false), recs.into_iter());
    use crate::mv::Step::*;
    let mut ask = |id, b: Vec<u8>| n.mover((t, id), b.into()).unwrap();
    let steps = [Hold { src: (1, 0) }, Rows(page), Open].map(|x| {
        let mut b = vec![0];
        serde_json::to_writer(&mut b, &crate::moves::Ask::Step(step(x))).unwrap();
        b
    });
    let [hold, rows, open] = steps;
    [hold, import, rows, open]
        .into_iter()
        .zip(101..)
        .for_each(|(b, id)| ask(id, b));
}

/// What a node on this thread answers `id`; the node is turned meanwhile.
pub fn said_to(n: &mut Node, to: &mut To, id: u64) -> Frame {
    to.wait(Duration::from_millis(5));
    let mut got = None;
    until("it answers", || {
        n.turn().unwrap();
        got = to.frame().ok().filter(|f| f.req_id == id);
        got.is_some()
    });
    got.unwrap()
}

/// Why: a node that was cut off from its cell takes a whole move in one group, and a reader may
/// have come to it before that. Shown only what is written after the move, the reader would never
/// know that it missed all that was moved.
#[test]
fn a_reader_that_came_before_the_tenant_did_is_sent_away() {
    // (or the whole cell, from its archive)
    for of in [("acme", &TENANT[..]), ("", &[""])] {
        let (_dir, mut n, mut to, t) = lone(|_| {});
        let sub = |stream: String| Subscribe {
            stream,
            cursor: vec![],
        };
        n.subscribe((t, 7), sub(stream(0))).unwrap();
        assert_eq!(said_to(&mut n, &mut to, 7).body, b""[..]);
        moved_in_one_group(&mut n, t, of, (3, 1, 9, 5));
        let f = Frame::new(Kind::Append, 6, encode_append(1, &nth(0, 1)));
        n.frame(t, f);
        until("it is cut off", || {
            n.turn().unwrap();
            !n.conns.contains_key(&t)
        });
        while let Ok(f) = to.frame() {
            assert_ne!(f.kind, Kind::Push, "a batch past a hole: {f:?}");
        }
    }
}

/// Why: a batch that waits at a gap and that retention took is known here by its number alone:
/// nobody may be given nothing in its place, nor may it count as waiting. (It never came here, so it is
/// the source that counts it as forgotten.)
#[test]
fn a_batch_that_was_gone_before_the_move_is_not_here_either() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    moved_in_one_group(&mut n, t, ("acme", &TENANT), (3, 1, 9, 500));
    said_to(&mut n, &mut to, 104);
    // (a node with more than so much on its way reads no more)
    assert_eq!(n.inflight, 0);
    let id = |first_seq| BatchId {
        log: log(&stream(0), "w", 1),
        first_seq,
    };
    let c = Control::Fetch {
        ids: vec![id(0), id(3)],
    };
    n.control((t, 9), c, true).unwrap();
    assert_eq!(unframed(said_to(&mut n, &mut to, 9).body), [nth(0, 0)]);
    assert_eq!((n.core.table.gaps(501), n.core.table.forgot), (0, 0));
}

/// Why: rows are in the log once taken, and every node reads them at each start: one that no cell
/// could have sent would stop them all.
#[test]
fn rows_whose_numbers_run_over_are_refused() {
    for held in [(u64::MAX, 2, 9, 5), (0, 1, 9, 5), (1, 1, 9, 5)] {
        let (_dir, mut n, mut to, t) = lone(|_| {});
        moved_in_one_group(&mut n, t, ("acme", &TENANT), held);
        let said = said_to(&mut n, &mut to, 103).body;
        assert_eq!(
            &said[..],
            b"\x00{\"step\":{\"Err\":\"malformed\"}}",
            "{held:?}"
        );
    }
}

/// Why: a log that other tenants filled may not keep one that is between two cells from being
/// given back to its own, which the target has to be asked for first.
#[test]
fn a_full_log_still_says_that_a_copy_is_not_open() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let step = |step| {
        let m = crate::mv::Move {
            tenant: "acme".into(),
            prefixes: TENANT.map(Into::into).into(),
            token: 1,
            step,
        };
        let mut b = vec![0];
        serde_json::to_writer(&mut b, &crate::moves::Ask::Step(m)).unwrap();
        b
    };
    let rows = || step(crate::mv::Step::Rows(crate::mv::Page::default()));
    // (a disk with no room for a client's write has none for a tenant's either)
    n.core.has(Some(0), u64::MAX, 0);
    let no = n.mover((t, 5), rows().into()).unwrap_err();
    assert!(no.to_string().contains("nearly full"), "{no:#}");
    n.core.has(None, u64::MAX, 0);
    n.no_room = true;
    let no = n.mover((t, 5), rows().into()).unwrap_err();
    assert!(no.to_string().contains("the log is full"), "{no:#}");
    let hold = step(crate::mv::Step::Hold { src: (1, 0) });
    // (a step is the log's to answer, and no read's)
    n.mover_read((t, 4), serde_json::from_slice(&hold[1..]).unwrap());
    n.mover((t, 5), hold.into()).unwrap();
    let said = said_to(&mut n, &mut to, 5);
    assert!(said.body.starts_with(b"\x00{\"step\":{\"Ok\""), "{said:?}");
}

/// Why: a node behind its cell's log has not heard of a tenant that was moved there. Told "no
/// position", a reader would begin again, or miss what is there.
#[test]
fn a_node_that_never_heard_of_it_does_not_say_there_is_nothing() {
    let mut cell = Cell::new(3, |c| c.rpc_timeout_ms = 400);
    let mut to = cell.to(0);
    assert_eq!(to.store(3, &nth(0, 0)), AckStatus::Ok);
    let position = |stream: &str| Control::Position {
        group: "g".into(),
        stream: stream.into(),
    };
    let c = Control::Commit {
        missed: vec![],
        group: "g".into(),
        stream: stream(0),
        cursor: vec![("w".into(), 1, 1)],
        generation: 0,
    };
    until("a position", || to.tell(&c).is_ok());
    assert!(to.tell(&position("acme/none")).is_ok());
    // one that was deleted, and one that a move brought with nothing in it
    assert_eq!(to.store(3, &nth(1, 0)), AckStatus::Ok);
    let c = Control::Delete { stream: stream(1) };
    until("it is deleted", || to.tell(&c).is_ok());
    let mut none = vec![1];
    none.extend(crate::mv::import_head(1, "gone"));
    crate::mv::put_chunk(&mut none, ("gone/x", (0, 0), (5, 0), false), [].into_iter());
    use crate::mv::Step::*;
    let step = |step| {
        let m = crate::mv::Move {
            tenant: "gone".into(),
            prefixes: vec!["gone/".into()],
            token: 1,
            step,
        };
        asks(&crate::moves::Ask::Step(m))
    };
    let rows = Rows(Default::default());
    for b in [step(Hold { src: (1, 0) }), none, step(rows), step(Open)] {
        until("a step is taken", || {
            let f = to.ask(Kind::Raft, &b).unwrap();
            f.body.starts_with(b"\x00{\"step\":{\"Ok\"")
        });
    }
    // (the one that leads last: node 0 would lead for a moment, and wait for its first entry)
    let l = leader(&cell, &[0, 1, 2]);
    let last = if l == 1 { [2, 1] } else { [1, 2] };
    last.into_iter().for_each(|n| cell.stop(n));
    until("nobody leads", || {
        cell.page(0, "/ready").starts_with("HTTP/1.1 503")
    });
    let s = stream(0);
    for c in [all_of(&s), Control::Ends { stream: s.clone() }] {
        assert_ne!(to.control(&c).unwrap().kind, Kind::Error, "{c:?}");
    }
    // (nor does it tell a mover how far a copy is)
    let ask = crate::moves::Ask::Mark {
        tenant: "acme".into(),
    };
    let f = to.ask(Kind::Raft, &asks(&ask)).unwrap();
    assert_eq!(f.kind, Kind::Error, "{f:?}");
    let s = "acme/none".to_string();
    // (a position or a floor is one node's word for a client that has no other: never said
    // without a majority, known or not)
    for c in [
        position(&stream(0)),
        Control::Floor { stream: stream(0) },
        Control::Floor { stream: stream(1) },
        Control::Position {
            group: "never".into(),
            stream: stream(0),
        },
        Control::Floor {
            stream: "gone/x".into(),
        },
        Control::FetchLog {
            log: log(&s, OWNER, 1),
            from_seq: 0,
            end: None,
            max_bytes: 100,
            times: false,
        },
        position(&s),
        all_of(&s),
        Control::Ends { stream: s.clone() },
        Control::Floor { stream: s.clone() },
        Control::Latest { stream: s.clone() },
        Control::FetchLog {
            log: log(&s, "w", 1),
            from_seq: 0,
            end: None,
            max_bytes: 100,
            times: false,
        },
    ] {
        let f = to.control(&c).unwrap();
        let said = String::from_utf8_lossy(&f.body);
        assert!(said.contains("a majority"), "{c:?}: {f:?}");
    }
}

/// Why: a client may delete a stream between the list of what is to be copied and its copy. The
/// mover would ask for it for ever, with the directory locked.
#[test]
fn a_stream_deleted_as_it_is_copied_does_not_hold_the_move_up() {
    let cells = two();
    let (a, b) = (&cells[0], &cells[1]);
    let mut asked = 0;
    let told = &mut |what: &str| {
        asked += 1;
        ensure!(asked < 200, "it never ends");
        if what == "pull" && asked < 9 {
            let c = Control::Delete { stream: stream(0) };
            a.to(0).tell(&c).map_err(anyhow::Error::msg)?;
        }
        Ok(())
    };
    a_run((a, b, 1), told, |m| m.run()).unwrap();
    assert!(b.to(0).read(&all_of(&stream(0))).is_empty());
}

/// Why: a target may refuse the tenant, or be lost for good. The operator then gives the move up,
/// and the tenant's own cell is all that this may need.
#[test]
fn a_move_the_target_never_took_is_given_up() {
    let mut cells = two();
    let mut other = Cell::new(1, |_| {});
    assert_eq!(other.to(0).store(1, &nth(0, 0)), AckStatus::Ok);
    let ok = &mut |_: &str| Ok(());
    let [a, b] = &mut cells;
    let e = a_run((a, &other, 1), ok, |m| m.run()).unwrap_err();
    assert!(e.to_string().contains("already"), "{e:#}");
    let both = |m: &mut Mover| m.back().and_then(|()| m.forget());
    a_run((a, &other, 2), ok, both).unwrap();
    // (what was there before is not the move's to delete)
    assert_eq!(other.to(0).read(&all_of(&stream(0))).len(), 1);
    // one that is fenced, whose target is gone
    let fenced = &mut |what: &str| {
        ensure!(what != "close", "killed");
        Ok(())
    };
    a_run((a, b, 3), fenced, |m| m.run()).unwrap_err();
    assert_eq!(a.to(0).append(1, &nth(0, 1)).status, AckStatus::Unknown);
    other.stop(0);
    b.stop(0);
    a_run((a, b, 4), ok, |m| m.back()).unwrap();
    assert_eq!(a.to(0).store(1, &nth(0, 1)), AckStatus::Ok);
}

/// Why: a stream whose row no entry of the log takes would be found out with the tenant fenced,
/// at every run again.
#[test]
fn a_stream_too_large_to_move_is_refused_while_the_tenant_writes() {
    let cells = two();
    let (a, b) = (&cells[0], &cells[1]);
    let mut to = a.to(0);
    for e in 0..300 {
        let b = batch(&log("acme/many", &format!("w{e}"), 1), 0, 1, 0);
        assert_eq!(to.store(1, &b), AckStatus::Ok);
    }
    let e = a_run((a, b, 1), &mut |_| Ok(()), |m| m.run()).unwrap_err();
    assert!(e.to_string().contains("too many writers"), "{e:#}");
    assert_eq!(to.store(1, &nth(0, 1)), AckStatus::Ok);
}

/// Why: a run that closed the source and died left the tenant in neither cell. Given up, it is
/// served by its own again, which first has the target's word that it is not open.
#[test]
fn a_move_that_died_between_the_cells_is_given_up() {
    let cells = two();
    let (a, b) = (&cells[0], &cells[1]);
    let closed = &mut |what: &str| {
        ensure!(what != "open", "killed");
        Ok(())
    };
    a_run((a, b, 1), closed, |m| m.run()).unwrap_err();
    assert!(a.to(0).tell(&all_of(&stream(0))).is_err());
    // (all of it is there, and it is not open: the source may go on yet)
    assert!(b.to(0).tell(&all_of(&stream(0))).is_err());
    let mut steps = vec![];
    let told = &mut |what: &str| {
        steps.push(what.to_string());
        Ok(())
    };
    a_run((a, b, 2), told, |m| m.back()).unwrap();
    assert_eq!(steps, ["lift", "mark", "hold", "lift"]);
    assert_eq!(a.to(0).read(&all_of(&stream(0))), [nth(0, 0)]);
    assert_eq!(a.to(0).store(1, &nth(0, 1)), AckStatus::Ok);
    // the dead run's last word comes late
    let open = |m: &mut Mover| {
        let m = crate::mv::Move {
            tenant: m.tenant.clone(),
            prefixes: m.prefixes.clone(),
            token: 1,
            step: crate::mv::Step::Open,
        };
        let mut o = vec![0];
        serde_json::to_writer(&mut o, &crate::moves::Ask::Step(m))?;
        b.to(0).ask(Kind::Raft, &o)
    };
    let f = a_run((a, b, 2), &mut |_| Ok(()), open).unwrap();
    assert_eq!(&f.body[..], b"\x00{\"step\":{\"Err\":\"older\"}}");
    assert_eq!(b.to(0).append(1, &nth(0, 1)).status, AckStatus::Unknown);
    // and the copy is deleted
    let names = |c: &Cell| {
        let list = crate::moves::Ask::List {
            prefixes: TENANT.map(Into::into).into(),
            after: "".into(),
            limit: 9,
        };
        let f = c.to(0).ask(Kind::Raft, &asks(&list)).unwrap();
        match serde_json::from_slice(&f.body[1..]).unwrap() {
            crate::moves::Said::List(l) => l.into_iter().filter(|x| x.1 > (0, 0)).count(),
            x => panic!("{x:?}"),
        }
    };
    assert_eq!((names(a), names(b)), (1, 1));
    a_run((a, b, 2), &mut |_| Ok(()), |m| m.forget()).unwrap();
    assert_eq!((names(a), names(b)), (1, 0));
}

/// Why: the mover says the cell's own token first, which reads and deletes all there is. It goes to nobody
/// whom the cell's CA does not vouch for. (That no address is dialled in the clear by mistake is `main`'s)
#[test]
fn the_mover_says_nothing_to_whoever_the_cells_ca_does_not_vouch_for() {
    let at = tempfile::tempdir().unwrap();
    let (ours, theirs) = (at.path().join("a"), at.path().join("b"));
    let [ours, theirs] = [ours, theirs].map(|d| {
        std::fs::create_dir(&d).unwrap();
        crate::tls::model::files(&d)
    });
    let cell = Cell::new(1, |c| c.tls = Some(ours.clone()));
    let ask = |scheme: &str, ca: Option<&leader0_wire::serve::TlsConfig>| {
        let mut to = reach(&cell);
        to.nodes = vec![format!("{scheme}{}", to.nodes[0])];
        to.patience = Duration::from_millis(500);
        let ca = ca.map(|t| crate::tls::trusts(t.ca.as_ref().unwrap()).unwrap());
        to.tls = ca.map(Arc::new);
        let mut said = |_: &str| Ok(());
        let mut m = Mover {
            tenant: "acme".into(),
            prefixes: TENANT.map(Into::into).into(),
            token: 1,
            src: reach(&cell),
            // (asked first)
            dst: to,
            told: &mut said,
        };
        format!("{:?}", m.retire(0, Duration::from_secs(30)))
    };
    // (the cell answers: that it never had the tenant)
    let good = ask("tls://", Some(&ours));
    assert!(!good.contains("no node of the cell answers"), "{good}");
    let e = ask("tls://", Some(&theirs));
    assert!(e.contains("invalid peer certificate"), "{e}");
    let e = ask("tls://", None);
    assert!(e.contains("no `ca`"), "{e}");
}

/// A frame of a mover's.
fn asks(a: &crate::moves::Ask) -> Vec<u8> {
    let mut b = vec![0];
    serde_json::to_writer(&mut b, a).unwrap();
    b
}

/// A cell that gives these answers in turn, and then none.
fn says(all: Vec<Vec<u8>>) -> crate::mover::Cell {
    let l = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let mut c = crate::mover::Cell::new(vec![l.local_addr().unwrap().to_string()], "own".into());
    (c.patience, c.wait) = (Duration::ZERO, Duration::from_secs(5));
    std::thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        // (its hello first)
        for body in [vec![]].into_iter().chain(all) {
            let mut h = [0; 4];
            if s.read_exact(&mut h).is_err() {
                return;
            }
            let mut rest = vec![0; u32::from_le_bytes(h) as usize];
            s.read_exact(&mut rest).unwrap();
            let kind = if body == b"error" {
                Kind::Error
            } else {
                Kind::Raft
            };
            let mut o = (body.len() as u32 + 9).to_le_bytes().to_vec();
            o.push(kind as u8);
            o.extend([0; 8]);
            o.extend(body);
            s.write_all(&o).unwrap();
        }
    });
    c
}

/// Why: a tenant suspended in its source is suspended in its target too, from when the source takes
/// no more of it: else a move lifts the suspension. A target that holds no more suspensions says
/// so, and the run stops before the source closes.
#[test]
fn a_run_carries_the_source_s_suspensions_or_stops_at_a_target_that_holds_no_more() {
    use crate::moves::Said;
    use crate::mv::{Mark, Page, Phase, Why};
    let json = |s: Said| [&[0][..], &serde_json::to_vec(&s).unwrap()].concat();
    let mark = Mark {
        prefixes: vec![],
        token: 1,
        phase: Phase::Import {
            src: (1, 0),
            rows: "".into(),
            whole: false,
        },
    };
    let none = || json(Said::Mark(1, None, 1 << 20));
    let held = |of| json(Said::Held { of, shorter: false });
    let ok = || json(Said::Step(Ok(mark.clone())));
    let rows = || json(Said::Rows(Page::default()));
    let none_left = || json(Said::List(vec![]));
    let level = leader0_wire::control::Suspension {
        token: 3,
        level: None,
    };
    let suspended = vec![("acme/".to_string(), level)];
    let run = |carry: Vec<u8>| {
        // (its mark, its hold, its first rows and pass, the fence, its last pass and rows, what it
        // holds, and its close)
        let src = vec![
            none(),
            none(),
            held(vec![]),
            rows(),
            none_left(),
            ok(),
            none_left(),
            rows(),
            held(suspended.clone()),
            ok(),
        ];
        // (its mark, the hold, the rows taken, what it holds, the carry, and its open)
        let dst = vec![none(), ok(), ok(), held(vec![]), carry, ok()];
        let mut asked = vec![];
        let got = Mover {
            tenant: "acme".into(),
            prefixes: TENANT.map(Into::into).into(),
            token: 1,
            src: says(src),
            dst: says(dst),
            told: &mut |what| {
                asked.push(what.to_string());
                Ok(())
            },
        }
        .run();
        (got, asked)
    };
    let (got, asked) = run(ok());
    assert_eq!(got.unwrap().born, 1);
    assert_eq!(
        asked.iter().filter(|a| *a == "carry").count(),
        1,
        "{asked:?}"
    );
    let (got, asked) = run(json(Said::Step(Err(Why::Full))));
    let e = format!("{:#}", got.unwrap_err());
    assert!(e.contains("carry: refused: that cell takes no more"), "{e}");
    assert!(!asked.iter().any(|a| a == "close"), "{asked:?}");
}

/// Why: a cell that answers what it was not asked, or refuses, is one the mover must not go on
/// from: every later step takes the ones before it for done. The operator is told which it was.
#[test]
fn a_run_ends_at_an_answer_it_cannot_go_on_from() {
    use crate::moves::Said;
    use crate::mv::{Mark, Page, Phase, Why};
    let json = |s: Said| [&[0][..], &serde_json::to_vec(&s).unwrap()].concat();
    let mark = |phase| Mark {
        prefixes: vec![],
        token: 1,
        phase,
    };
    let import = Phase::Import {
        src: (1, 0),
        rows: "".into(),
        whole: false,
    };
    let none = || json(Said::Mark(1, None, 1 << 20));
    let held = |shorter| {
        let of = vec![];
        json(Said::Held { of, shorter })
    };
    let ok = || json(Said::Step(Ok(mark(import.clone()))));
    let err = |why| json(Said::Step(Err(why)));
    let odd = || json(Said::From(vec![]));
    let rows = || json(Said::Rows(Page::default()));
    let list = || json(Said::List(vec![("acme/a".into(), (5, 0))]));
    let from = |n| json(Said::From(vec![(n, 0)]));
    let mut one = vec![1];
    crate::mv::put_chunk(&mut one, ("acme/a", (0, 0), (5, 0), false), [].into_iter());
    // what the source says, what the target says, and what the operator is told
    let source = || vec![none(), none(), held(false), rows(), list(), one.clone()];
    let target = |last: Vec<u8>| vec![none(), ok(), from(0), last];
    let odd_one = "not what was asked";
    let cases = [
        (vec![], vec![odd()], odd_one),
        // (what is suspended is asked before anything is done)
        (vec![none(), none(), odd()], vec![none()], odd_one),
        (
            vec![none(), none(), held(true)],
            vec![none()],
            "shorter prefix",
        ),
        (
            vec![],
            vec![b"error".to_vec()],
            "no node of the cell answers",
        ),
        (
            vec![json(Said::Mark(1, Some(mark(import.clone())), 1 << 20))],
            vec![none()],
            "not in the cell",
        ),
        (
            vec![none(), none(), held(false)],
            vec![none(), odd()],
            odd_one,
        ),
        (
            vec![none(), none(), held(false)],
            vec![none(), err(Why::Phase)],
            "hold: refused: the cell is not at that",
        ),
        (
            vec![none(), none(), held(false)],
            vec![none(), err(Why::Prefixes)],
            "hold: refused: the prefixes are not",
        ),
        (
            vec![none(), none(), held(false)],
            vec![none(), err(Why::Malformed)],
            "hold: refused: malformed",
        ),
        (
            vec![none(), none(), held(false)],
            vec![none(), err(Why::Behind)],
            "hold: refused: the copy is not whole",
        ),
        (
            vec![none(), none(), held(false), odd()],
            vec![none(), ok()],
            odd_one,
        ),
        (
            vec![none(), none(), held(false), rows(), odd()],
            vec![none(), ok()],
            odd_one,
        ),
        (source(), vec![none(), ok(), odd()], odd_one),
        (source(), vec![none(), ok(), rows()], odd_one),
        (source(), target(odd()), odd_one),
        (
            source(),
            target(err(Why::Older)),
            "import: refused: a later run",
        ),
        // (a row that the target's log would not take: said before anything is copied)
        (
            vec![none(), none(), held(false), rows()],
            vec![json(Said::Mark(1, None, 8)), ok()],
            "too many writers",
        ),
        // (one sent twice: it asks how far the copy is, and goes on)
        (
            source(),
            [target(err(Why::Behind)), vec![odd()]].concat(),
            odd_one,
        ),
    ];
    let run = |src, dst| {
        Mover {
            tenant: "acme".into(),
            prefixes: TENANT.map(Into::into).into(),
            token: 1,
            src: says(src),
            dst: says(dst),
            told: &mut |_| Ok(()),
        }
        .run()
    };
    for (i, (src, dst, want)) in cases.into_iter().enumerate() {
        let e = format!("{:#}", run(src, dst).unwrap_err());
        assert!(e.contains(want), "{i}: {e}");
    }
    // (a batch waited when the stream was listed, and had shown when it was read: another may by
    // the next list, so it is not listed again)
    let waited = json(Said::List(vec![("acme/a".into(), (4, 7))]));
    let none_left = || json(Said::List(vec![]));
    let src = vec![
        none(),
        none(),
        held(false),
        rows(),
        waited,
        one.clone(),
        none_left(),
    ];
    let dst = vec![none(), ok(), from(0), ok(), from(5)];
    let e = format!("{:#}", run(src, dst).unwrap_err());
    assert!(e.starts_with("fence"), "{e}");
    // (opened by a run whose last answer was lost, after this one asked)
    let open = json(Said::Step(Ok(mark(Phase::Serves { born: 1 }))));
    let done = Moved {
        born: 1,
        ..Moved::default()
    };
    assert_eq!(
        run(vec![none(), none(), held(false)], vec![none(), open]).unwrap(),
        done
    );
    // (a tenant is opened again where it was only if the cell it went to has none of it, whatever
    // its mark there says)
    let copy = mark(Phase::Import {
        src: (1, 1),
        rows: String::new(),
        whole: false,
    });
    let there = json(Said::List(vec![("acme/a".into(), (1, 1))]));
    let e = Mover {
        tenant: "acme".into(),
        prefixes: TENANT.map(Into::into).into(),
        token: 1,
        src: says(vec![]),
        dst: says(vec![
            json(Said::Mark(2, Some(copy.clone()), 1 << 22)),
            there,
        ]),
        told: &mut |_| Ok(()),
    }
    .reopen()
    .unwrap_err();
    assert!(e.to_string().contains("may serve"), "{e:#}");
    let served = mark(Phase::Serves { born: 1 });
    let mut asked = vec![];
    Mover {
        tenant: "acme".into(),
        prefixes: TENANT.map(Into::into).into(),
        token: 1,
        src: says(vec![json(Said::Step(Ok(served)))]),
        dst: says(vec![
            json(Said::Mark(2, Some(copy), 1 << 22)),
            json(Said::List(vec![])),
        ]),
        told: &mut |what| {
            asked.push(what.to_string());
            Ok(())
        },
    }
    .reopen()
    .unwrap();
    assert_eq!(asked.last().map(|s| &s[..]), Some("reopen"));
    // (and a source is not retired after a target that says what its archive has as another kind)
    let serves = || {
        json(Said::Mark(
            2,
            Some(mark(Phase::Serves { born: 1 })),
            1 << 22,
        ))
    };
    let e = Mover {
        tenant: "acme".into(),
        prefixes: TENANT.map(Into::into).into(),
        token: 1,
        src: says(vec![serves()]),
        dst: says(vec![serves(), odd()]),
        told: &mut |_| Ok(()),
    }
    .retire(0, Duration::ZERO)
    .unwrap_err();
    assert_eq!(format!("{e:#}"), odd_one);
}

/// Why: a commit is an entry, and the log says whether the tenant is here by then. A node that
/// has yet to apply that it is would have its readers begin again.
#[test]
fn a_commit_sent_before_the_node_knows_that_the_tenant_is_here_is_the_log_s_to_decide() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let hold = crate::moves::Ask::Step(crate::mv::Move {
        tenant: "acme".into(),
        prefixes: TENANT.map(Into::into).into(),
        token: 1,
        step: crate::mv::Step::Hold { src: (1, 0) },
    });
    n.mover((t, 5), asks(&hold).into()).unwrap();
    said_to(&mut n, &mut to, 5);
    moved_in_one_group(&mut n, t, ("acme", &TENANT), (3, 1, 9, 5));
    let c = Control::Commit {
        missed: vec![],
        group: "g".into(),
        stream: stream(0),
        cursor: vec![("w".into(), 1, 1)],
        generation: 0,
    };
    n.control((t, 9), c, false).unwrap();
    let f = said_to(&mut n, &mut to, 9);
    assert_eq!(f.kind, Kind::ControlResp, "{f:?}");
}

/// Why: an op that no node reads back, once in the log, stops the cell for good.
#[test]
fn a_step_larger_than_any_op_is_refused() {
    let (_dir, mut n, _to, t) = lone(|c| c.segment_size = 64 << 20);
    let of = |len: usize| {
        let mut b = vec![1];
        b.extend(crate::mv::import_head(1, "acme"));
        let name = "n".repeat(60_000);
        // (chunks of no batch: 39 bytes and a name)
        while b.len() - 1 < len {
            let n = (len - (b.len() - 1)).min(60_000) - 39;
            crate::mv::put_chunk(
                &mut b,
                (&name[..n], (0, 0), (1, 0), false),
                std::iter::empty(),
            );
        }
        assert_eq!(b.len() - 1, len);
        b
    };
    let most = leader0_wire::proto::MAX_BATCH_BYTES + 1024;
    n.mover((t, 5), of(most).into()).unwrap();
    let e = n.mover((t, 6), of(most + 1).into()).unwrap_err();
    assert!(e.to_string().contains("larger than"), "{e:#}");
}

/// Why: a mover goes by what each pass copied, to tell when it is near enough to fence, and the
/// operator by what the move did.
#[test]
fn a_move_says_how_much_it_copied_and_takes_the_largest_batch_there_is() {
    let large = |c: &mut NodeConfig| c.segment_size = 64 << 20;
    let cells = [Cell::new(1, large), Cell::new(1, large)];
    let (a, b) = (&cells[0], &cells[1]);
    let mut to = a.to(0);
    let of = |i: usize| log(&format!("acme/m{i}"), "w", 1);
    let head = big(&of(0), 0, 100).len() - 100;
    let most = leader0_wire::proto::MAX_BATCH_BYTES - head;
    // (in the first page of names and in the second)
    let all = [0, 1, 4].map(|i| big(&of(i), 0, if i == 1 { most } else { 5000 }));
    for x in all.iter().chain([2, 3].map(|i| big(&of(i), 0, 10)).iter()) {
        assert_eq!(to.store(1, x), AckStatus::Ok);
    }
    // (and one as the last pass is done)
    let late = big(&of(4), 1, 200);
    let told = &mut |what: &str| {
        if what == "fence" {
            assert_eq!(a.to(0).store(1, &late), AckStatus::Ok);
        }
        Ok(())
    };
    let bytes = a_run((a, b, 1), told, |m| m.run()).unwrap().bytes;
    let sent = all.iter().map(|b| b.len()).sum::<usize>() + late.len();
    assert!((sent..sent + 2000).contains(&bytes), "{bytes} of {sent}");
    let mut there = b.to(0);
    let c = Control::Fetch {
        ids: vec![BatchId {
            log: of(1),
            first_seq: 0,
        }],
    };
    assert!(there.read(&c) == all[1..2]);
    assert_eq!(there.read(&all_of(&of(4).stream)), [all[2].clone(), late]);
}

/// Why: what a cell of small segments took it must be able to give away. A pull, or one entry, was
/// as large as the target's largest entry before the import's own words came to it: no node took
/// it, however often it was sent. (The whole-node seeds 46, 63 and 67 found it)
#[test]
fn a_tenant_of_a_cell_of_small_segments_can_be_moved() {
    // (the smallest that there may be, `edition::LEAST_SEGMENT`)
    let small = |c: &mut NodeConfig| c.segment_size = 1 << 20;
    let cells = [Cell::new(1, small), Cell::new(1, small)];
    let mut to = cells[0].to(0);
    // the largest batch it takes
    let of = |i: usize| log(&format!("acme/m{i}"), "w", 1);
    let head = big(&of(0), 0, 100).len() - 100;
    let took = |to: &mut To, n| {
        let f = to.ask(Kind::Append, &encode_append(1, &big(&of(0), 0, n - head)));
        parse_frame_ack(&f.unwrap()).is_ok_and(|a| a.status == AckStatus::Ok)
    };
    let mut sizes = (1..=512 << 10).rev().step_by(16);
    let most = sizes.find(|&n| took(&mut to, n)).unwrap();
    assert!(most > 500 << 10, "{most}");
    // and entries as full as they get: many at once, of one stream, that wait for the first, so
    // that each entry's go together (200 of them fill one to the last 200 bytes)
    let all: Vec<_> = (0..300).map(|i| big(&of(1), i, 2600 - head)).collect();
    for b in &all[1..] {
        to.late(1, b);
    }
    // (they are in the log once what is sent after them is answered)
    assert_eq!(to.store(1, &big(&of(2), 0, 10)), AckStatus::Ok);
    a_run((&cells[0], &cells[1], 1), &mut |_| Ok(()), |m| {
        m.src.patience = Duration::from_secs(2);
        m.dst.patience = Duration::from_secs(2);
        m.run()
    })
    .unwrap();
    let mut there = cells[1].to(0);
    assert_eq!(
        there.read(&all_of("acme/m0")),
        [big(&of(0), 0, most - head)]
    );
    assert_eq!(there.store(1, &all[0]), AckStatus::Ok);
    let mut got: Vec<Bytes> = vec![];
    while got.len() < all.len() {
        got.extend(there.read(&Control::ReadCursor {
            stream: "acme/m1".into(),
            cursor: vec![("w".into(), 1, got.len() as u64)],
            max_bytes: 1 << 20,
            times: false,
        }));
    }
    assert!(got == all);
}

/// Why: a tenant that writes as fast as it is copied is never caught up with: each pass has as much
/// to copy as the one before, or more, and every one that is made for nothing makes the last, for
/// which its writes wait, no smaller. (The whole-node seed 171 found it)
#[test]
fn a_tenant_that_is_not_caught_up_with_is_fenced_soon() {
    let cells = [Cell::new(1, |_| {}), Cell::new(1, |_| {})];
    let mut to = cells[0].to(0);
    let l = log(&stream(0), "w", 1);
    let (mut n, mut lists, mut fenced) = (0, 0, false);
    let told = &mut |what: &str| {
        fenced |= what == "fence";
        if what == "list" && !fenced {
            lists += 1;
            // (more than what a last pass may be of)
            for _ in 0..4 {
                assert_eq!(to.store(1, &big(&l, n, 20_000)), AckStatus::Ok);
                n += 1;
            }
        }
        Ok(())
    };
    a_run((&cells[0], &cells[1], 1), told, |m| m.run()).unwrap();
    // (a pass asks for the names twice: the second time there are none)
    assert!((6..=8).contains(&lists), "{lists}");
}

/// Why: any node of a cell may be down, or all of them; the move goes on with the next, and the
/// operator is told when there is none.
#[test]
fn a_mover_asks_the_next_node_and_says_when_none_is_left() {
    let dead = format!("127.0.0.1:{}", ports(1)[0]);
    let none = |m: &mut Mover| {
        m.src = crate::mover::Cell::new(vec![dead.clone()], "own".into());
        m.src.patience = Duration::from_millis(100);
        m.retire(0, std::time::Duration::from_secs(30))
    };
    let cells = two();
    let (a, b) = (&cells[0], &cells[1]);
    a_run((a, b, 1), &mut |_| Ok(()), |m| {
        m.src.nodes.insert(0, dead.clone());
        m.dst.nodes.insert(0, dead.clone());
        m.run()
    })
    .unwrap();
    let e = a_run((a, b, 2), &mut |_| Ok(()), none).unwrap_err();
    assert!(format!("{e:#}").contains(&dead), "{e:#}");
}

/// Why: the usage meter adds up what the cells say. A tenant's streams are in two of them from the
/// copy till the source lets go, and are paid for once.
#[test]
fn a_stream_is_stored_where_it_is_read() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    moved_in_one_group(&mut n, t, ("acme", &TENANT), (3, 1, 9, 500));
    said_to(&mut n, &mut to, 104);
    let mut stored = |n: &mut Node, id| {
        // (one that the tenant's begin with: its own is refused once it is closed)
        let prefix = "ac".into();
        n.control((t, id), Control::Stored { prefix }, true)
            .unwrap();
        match serde_json::from_slice(&said_to(n, &mut to, id).body).unwrap() {
            ControlResp::Stored { streams, bytes } => (streams, bytes),
            x => panic!("{x:?}"),
        }
    };
    let bytes = nth(0, 0).len() as u64;
    assert_eq!(stored(&mut n, 8), (1, bytes));
    for (id, step) in [(9, crate::mv::Step::Fence), (10, crate::mv::Step::Close)] {
        assert_eq!(stored(&mut n, id + 10), (1, bytes));
        let m = crate::mv::Move {
            tenant: "acme".into(),
            prefixes: TENANT.map(Into::into).into(),
            token: 1,
            step,
        };
        let b = asks(&crate::moves::Ask::Step(m));
        n.mover((t, id), b.into()).unwrap();
        until("it is taken", || {
            n.turn().unwrap();
            n.inflight == 0
        });
    }
    assert_eq!(stored(&mut n, 30), (0, 0));
}
