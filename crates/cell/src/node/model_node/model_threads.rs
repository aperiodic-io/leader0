//! A node the system will not start a thread for (`spawn_named`, as one that ran out of threads):
//! what it does then, thread by thread.
use super::*;

/// The error a node's run ended with, once it has ended by itself.
fn ended(cell: &mut Cell, n: usize) -> String {
    until("the node stops", || {
        cell.up[n]
            .as_ref()
            .unwrap()
            .at
            .as_ref()
            .unwrap()
            .is_finished()
    });
    match cell.up[n].take().unwrap().end() {
        Ok(Some(e)) | Err(e) => format!("{e:#}"),
        Ok(None) => panic!("it stopped with no error"),
    }
}

/// Why: a peer whose name the node cannot look up for want of a thread is one it has not reached,
/// and it tries again: once the system has threads again the two link and form their cell.
#[test]
fn a_peer_whose_lookup_gets_no_thread_is_dialled_again_later() {
    let mut cell = Cell::new(2, |_| {});
    (0..2).for_each(|n| cell.stop(n));
    // (the lower id dials the higher: node 1 waits to be dialled)
    cell.refuse(0, &["name"]);
    (0..2).for_each(|n| cell.start(n));
    let begun = now();
    while now() - begun < Duration::from_secs(3) {
        for n in 0..2 {
            assert_eq!(cell.metric(n, "leader0_leads"), 0, "node {n} leads");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    cell.refuse(0, &[]);
    leader(&cell, &[0, 1]);
    let l = log("a", "w", 1);
    assert_eq!(cell.to(0).store(2, &batch(&l, 0, 1, 0)), AckStatus::Ok);
    (0..2).for_each(|n| cell.stop(n));
}

/// Why: an operator who asks for a scrub is told that none runs, and why; and the next one asked for
/// runs, not one refused as under way.
#[test]
fn a_scrub_that_gets_no_thread_is_answered_with_the_error() {
    let mut cell = Cell::new(1, |_| {});
    let l = log("a", "w", 1);
    assert_eq!(cell.to(0).store(1, &batch(&l, 0, 1, 0)), AckStatus::Ok);
    cell.refuse(0, &["scrub"]);
    let got = cell.to(0).tell(&Control::Scrub);
    let e = got.expect_err("a scrub with no thread");
    assert!(e.contains("scrub"), "{e}");
    cell.refuse(0, &[]);
    let (checked, damaged, _, errors) = scrub(&mut cell.to(0));
    assert!(
        checked > 0 && damaged == 0 && errors.is_empty(),
        "{errors:?}"
    );
    cell.stop(0);
}

/// Why: a node without the threads that serve reads, write its log and keep its time does not run
/// without them: it does not start, and says which it lacks.
#[test]
fn a_node_that_gets_no_thread_of_its_own_does_not_start() {
    let mut cell = Cell::new(1, |_| {});
    cell.stop(0);
    for name in ["same", "read", "log", "still"] {
        cell.refuse(0, &[name]);
        cell.start(0);
        let e = ended(&mut cell, 0);
        assert!(e.contains(&format!("{name:?}")), "{name}: {e}");
    }
    cell.refuse(0, &[]);
    cell.start(0);
    let l = log("a", "w", 1);
    assert_eq!(cell.to(0).store(1, &batch(&l, 0, 1, 0)), AckStatus::Ok);
    cell.stop(0);
}

/// Why: a node that cannot seal what it wrote cannot go on writing without bound: it stops and says
/// why, and what it acknowledged is there when it starts again.
#[test]
fn a_node_that_gets_no_thread_to_seal_stops_and_keeps_what_it_acked() {
    let mut cell = Cell::new(1, |_| {});
    cell.refuse(0, &["seal"]);
    let l = log("f", "w", 1);
    let mut acked = vec![];
    let mut to = cell.to(0);
    for i in 0..40 {
        let b = big(&l, i, 300_000);
        let got = to.ask(Kind::Append, &encode_append(1, &b)).ok();
        let ack = got.and_then(|f| parse_frame_ack(&f).ok());
        if ack.is_none_or(|a| a.status != AckStatus::Ok) {
            break;
        }
        acked.push(b);
    }
    let e = ended(&mut cell, 0);
    assert!(e.contains("\"seal\""), "{e}");
    assert!(!acked.is_empty());
    cell.refuse(0, &[]);
    cell.start(0);
    let mut to = cell.to(0);
    until("it serves", || {
        to.control(&all_of("f")).unwrap().kind == Kind::Batches
    });
    // (and one whose answer it did not give may be there too)
    let all = Control::ReadCursor {
        stream: "f".into(),
        cursor: vec![],
        max_bytes: 64 << 20,
        times: false,
    };
    let got = to.read(&all);
    assert!(got.starts_with(&acked), "{} of {}", got.len(), acked.len());
    cell.stop(0);
}

/// Has the system refuse the node driven on this thread the threads of these names.
fn refuse_here(names: &[&'static str]) {
    let r = Arc::new(parking_lot::Mutex::new(names.to_vec()));
    crate::node::REFUSED.with(|x| *x.borrow_mut() = Some(r));
}

/// Why: a node that cannot start the copy it is behind for says so, and is not left as one that
/// waits for a copy that never comes: its loop ends with the error (`run`), and it starts again.
#[test]
fn a_copy_that_gets_no_thread_is_the_node_s_error() {
    let (_dir, mut n, ..) = lone(|_| {});
    let hangs = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    n.peers
        .insert(1, format!("tcp://{}", hangs.local_addr().unwrap()));
    refuse_here(&["copy"]);
    let e = n.copy(1).expect_err("a copy with no thread");
    assert!(format!("{e:#}").contains("\"copy\""), "{e:#}");
}

/// Why: a peer that asks for a copy the node has no thread to send is let go, and the node serves
/// on; one that asks again once there are threads is sent it.
#[test]
fn a_copy_asked_for_that_gets_no_thread_closes_the_asker_alone() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    n.peers.insert(1, "tcp://127.0.0.1:1".into());
    let at = n.cfg.listen_tcp.unwrap();
    let ask = |n: &mut Node| {
        let mut s = To::bare(at);
        let h = serde_json::json!({
            "token": "own", "protocol": PEER_PROTOCOL, "node_id": 1, "incarnation": COPY,
        });
        let _ = s.put(Kind::Hello, h.to_string().as_bytes()).unwrap();
        (0..20).for_each(|_| n.turn().unwrap());
        s
    };
    refuse_here(&["send-copy"]);
    let mut s = ask(&mut n);
    let mut sent = [0; 1];
    let got = s.s.read(&mut sent);
    assert!(
        matches!(got, Ok(0) | Err(_)),
        "a copy with no thread to send it: {got:?}"
    );
    // (the node serves its client on)
    let b = encode_append(1, &batch(&log("s", "w", 1), 0, 1, 0));
    let f = asked_of(&mut n, &mut to, t, Kind::Append, &b);
    assert_eq!(Ack::decode(f.body).unwrap().status, AckStatus::Ok);
    refuse_here(&[]);
    let mut s = ask(&mut n);
    s.s.read_exact(&mut sent).unwrap();
}

/// Why: what the archive is to have is kept till it has it: a node with no thread to put it there
/// stops and says why, and once it starts again with threads the archive is given it.
#[test]
fn an_archive_put_that_gets_no_thread_stops_the_node_and_comes_after() {
    let puts = Arc::new(AtomicU64::new(0));
    let p = puts.clone();
    let put = move |s: &crate::archive::Sealed| {
        p.fetch_add(1, Relaxed);
        let (h, _) = s.table()?;
        Ok(crate::archive::Put {
            last: h.upto,
            chunks: 1,
            index: vec![],
        })
    };
    let mut cell = Cell::archived(1, |_| {}, Some((300, Arc::new(put))));
    cell.refuse(0, &["archive"]);
    let l = log("a", "w", 1);
    assert_eq!(cell.to(0).store(1, &batch(&l, 0, 1, 0)), AckStatus::Ok);
    let e = ended(&mut cell, 0);
    assert!(e.contains("\"archive\""), "{e}");
    assert_eq!(puts.load(Relaxed), 0);
    cell.refuse(0, &[]);
    cell.start(0);
    until("the archive has it", || puts.load(Relaxed) > 0);
    cell.stop(0);
}
