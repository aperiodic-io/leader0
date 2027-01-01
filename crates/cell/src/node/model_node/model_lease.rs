//! How long a node that is cut off is read (`CellLease` in crates/models).
use super::model_move::said_to;
use super::*;
use crate::core::LEASE;

/// Why: such a node knows nothing of what is deleted since, a tenant's streams or a token of its. It
/// may go on for the lease, so that a new leader takes nobody's reads away, and no longer: a client
/// then asks another node.
#[test]
fn a_node_that_is_cut_off_is_read_for_a_while_and_then_refuses() {
    let mut cell = Cell::new(3, |_| {});
    let l = log("a", "w", 1);
    let b: Vec<Bytes> = (0..3).map(|i| batch(&l, i, 1, 0)).collect();
    let mut to = cell.to(0);
    assert_eq!(to.store(3, &b[0]), AckStatus::Ok);
    // (idle for longer than the lease, it is read all the same)
    std::thread::sleep(Duration::from_millis(LEASE + 1000));
    let mut idle = cell.to(0);
    let id = idle.subscribe("a", vec![]).unwrap();
    assert_eq!(idle.pushed(id), b[0]);
    let since = now();
    assert_eq!(to.read(&all_of("a")), b[..1]);
    assert!(now() - since < Duration::from_millis(500));

    cell.stop(1);
    cell.stop(2);
    let cut = now();
    assert_eq!(to.read(&all_of("a")), b[..1]);
    // its feed ends, and says so, and every kind of read is refused by name
    assert!(idle.frame().is_err());
    let after = (now() - cut).as_millis() as u64;
    assert!((1000..LEASE + 1500).contains(&after), "{after} ms");
    let position = Control::Position {
        group: "g".into(),
        stream: "a".into(),
    };
    let local = Control::Streams {
        prefix: "".into(),
        local: true,
        after: "".into(),
        limit: 9,
        have: None,
    };
    let floor = Control::Floor { stream: "a".into() };
    for c in [all_of("a"), position, local, floor] {
        let e = to.tell(&c).unwrap_err();
        assert!(e.contains("a majority of the cell did not answer"), "{e}");
    }
    to.subscribe("a", vec![]).unwrap();
    assert_eq!(to.frame().unwrap().kind, Kind::Error);

    // and it is read again with its cell
    cell.start(1);
    let mut to = cell.to(0);
    until("it is read", || {
        to.control(&all_of("a")).unwrap().kind == Kind::Batches
    });
    assert_eq!(to.read(&all_of("a")), b[..1]);
}

/// Why: a machine that stood still had asked in time, by its own reckoning. What it was asked before is
/// answered by the clock as it wakes.
#[test]
fn a_node_that_stood_still_shows_nothing_deleted_since() {
    let cell = Cell::new(3, |_| {});
    let lead = leader(&cell, &[0, 1, 2]);
    for n in [(lead + 1) % 3, lead] {
        let name = format!("s{n}");
        let b = batch(&log(&name, "w", 1), 0, 1, 0);
        let mut other = cell.to((lead + 2) % 3);
        assert_eq!(other.store(3, &b), AckStatus::Ok);
        let mut to = cell.to(n);
        assert_eq!(to.read(&all_of(&name)), [b]);
        cell.freeze(n, true);
        std::thread::sleep(Duration::from_millis(100));
        let asked = serde_json::to_vec(&all_of(&name)).unwrap();
        let id = to.put(Kind::Control, &asked).unwrap();
        let gone = Control::Delete { stream: name };
        until("it is deleted", || other.tell(&gone).is_ok());
        std::thread::sleep(Duration::from_millis(LEASE));
        cell.freeze(n, false);
        let f = to.answer(id).unwrap();
        assert!(f.kind == Kind::Error || unframed(f.body).is_empty());
    }
}

/// Why: what a thread read, or what waits in this turn for the socket, was looked up under an older
/// lease than the node has by the time it goes out. The delete that the node had to apply for the newer
/// one is not in it. But a long read of a stream that nobody deletes is answered, however long it took.
#[test]
fn what_was_read_before_a_delete_is_not_shown_by_a_later_lease() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    until("it is read", || {
        n.turn().unwrap();
        n.core.fresh()
    });
    let old = By { until: 0, ..n.by() };
    let some = || Ok(Got::Frame(Kind::Batches, vec![Bytes::from_static(b"x")]));
    n.got(Who::Client((t, 7), vec![]), old, some());
    assert_eq!(said_to(&mut n, &mut to, 7).kind, Kind::Batches);
    let by = n.by();
    let at = n.core.table.row("a");
    n.core.table.clear(at);
    // (within its lease a read is good whatever is deleted, and not at its end)
    n.core.mono = by.until - 1;
    assert!(n.shows(by));
    n.core.mono = by.until;
    assert!(!n.shows(by));
    n.core.mono = by.until - 1;
    n.got(Who::Client((t, 8), vec![]), old, some());
    let f = said_to(&mut n, &mut to, 8);
    assert_eq!(f.kind, Kind::Error);
    assert!(f.body.starts_with(b"something was deleted"), "{f:?}");
    // (nor by a feed, which reads it again)
    let body = serde_json::to_vec(&Subscribe {
        stream: "a".into(),
        cursor: vec![],
    });
    let f = Frame::new(Kind::Subscribe, 10, body.unwrap().into());
    n.frame(t, f);
    let id = *n.feeds.keys().next().unwrap();
    let queued = |n: &Node| n.conns[&t].wire.queued;
    let was = queued(&n);
    for (by, shown) in [(old, false), (n.by(), true)] {
        let b = batch(&log("a", "w", 1), 0, 1, 0);
        n.got(Who::Feed(id), by, Ok(Got::Feed(vec![b], true, vec![])));
        assert_eq!(queued(&n) > was, shown);
    }
    // (one queued by a lease that is over, and one by this)
    n.conns.get_mut(&t).unwrap().shown = Some(0);
    n.show_to((t, 9), Kind::Batches, &[]);
    n.flush();
    assert!(!n.conns.contains_key(&t));
    assert!(to.frame().is_err());
}
