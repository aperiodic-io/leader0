//! Forks of owned streams on a cell (`serve::fork`; the model is crates/models/src/cell_fork.rs,
//! `CellFork`), over TCP: A's owner appends, forks of A to B are asked through any node, asked
//! again while one copies, and given up as the leader is killed mid-copy; another client claims B
//! and writes, and a fork's caller writes B's own events. After every step a reader reads B, and
//! it is what the model's invariants say of the reference's steps; the old engine's fork tests
//! (crates/node-agents/src/fork.rs, tests/agents/fork.rs) follow, as a cell's.
use super::*;
use leader0_wire::fork::{ForkRefused, fork_event};

const A: &str = "fork/a";

fn fork(from: &str, at: u64, to: &str, epoch: u64) -> OwnerReq {
    OwnerReq::Fork {
        from: from.into(),
        at,
        to: to.into(),
        epoch,
    }
}

/// What a node said to an owner's request: its answer, its error, or nothing (it went).
#[derive(Debug)]
enum Said {
    Owner(OwnerResp),
    Error(String),
    Gone,
}

fn said(f: Result<Frame>) -> Said {
    match f {
        Ok(f) if f.kind == Kind::Owner => Said::Owner(decode_owner(&f.body).unwrap().0),
        Ok(f) => Said::Error(String::from_utf8_lossy(&f.body).into()),
        Err(_) => Said::Gone,
    }
}

fn ask(to: &mut To, r: &OwnerReq, tail: &[u8]) -> Said {
    said(to.ask(Kind::Owner, &encode_owner(r, tail)))
}

/// A fork's answer, of a cell where nothing goes wrong.
fn forked(to: &mut To, r: &OwnerReq) -> OwnerResp {
    match ask(to, r, &[]) {
        Said::Owner(r) => r,
        s => panic!("{s:?}"),
    }
}

fn code(r: &OwnerResp) -> Option<OwnerCode> {
    match r {
        OwnerResp::Refused { code, .. } => Some(*code),
        _ => None,
    }
}

/// `stream` claimed at `epoch`, asked until it is known: its length (None: an earlier try took it),
/// or the refusal.
fn claim(to: &mut To, stream: &str, epoch: u64) -> std::result::Result<Option<u64>, OwnerCode> {
    let r = OwnerReq::Claim {
        stream: stream.into(),
        epoch,
    };
    let (mut got, mut tries) = (Err(OwnerCode::Unknown), 0);
    until("a claim is answered", || {
        tries += 1;
        got = match ask(to, &r, &[]) {
            Said::Owner(OwnerResp::Claimed { len, .. }) => Ok(Some(len)),
            Said::Owner(OwnerResp::Refused {
                code: OwnerCode::Fenced,
                at,
                ..
            }) if tries > 1 && at == epoch => Ok(None),
            Said::Owner(OwnerResp::Refused { code, .. }) => Err(code),
            _ => Err(OwnerCode::Unknown),
        };
        got != Err(OwnerCode::Unknown)
    });
    got
}

/// `events` as one batch of the owner of `epoch` at `first`, sent until it is known: where it
/// is stored, or the refusal.
fn append(
    to: &mut To,
    stream: &str,
    epoch: u64,
    first: u64,
    events: &[(u64, &[u8])],
) -> std::result::Result<u64, OwnerCode> {
    let r = OwnerReq::Append {
        stream: stream.into(),
        epoch,
        expect: Some(first),
        ckpt: false,
        told: false,
    };
    let b = Batch::encode(&log(stream, OWNER, epoch), first, events).unwrap();
    let mut got = Err(OwnerCode::Unknown);
    until("an append is answered", || {
        got = match ask(to, &r, &b) {
            Said::Owner(OwnerResp::Stored { seq }) => Ok(seq),
            Said::Owner(OwnerResp::Refused { code, .. }) => Err(code),
            _ => Err(OwnerCode::Unknown),
        };
        got != Err(OwnerCode::Unknown)
    });
    got
}

/// An event of B as a reader reads it: its owner's epoch, its time, its payload.
type Ev = (u64, u64, Bytes);

/// Every event of `stream`, by number from 0, as a reader of `to`'s node reads them.
fn read_all(to: &mut To, stream: &str) -> Vec<Ev> {
    let (mut cursor, mut got) = (BTreeMap::<(String, u64), u64>::new(), BTreeMap::new());
    loop {
        let c = Control::ReadCursor {
            stream: stream.into(),
            cursor: (cursor.iter())
                .map(|((w, e), s)| (w.clone(), *e, *s))
                .collect(),
            max_bytes: 1 << 20,
            times: false,
        };
        let mut batches = None;
        until("a read is answered", || {
            batches = match to.control(&c) {
                Ok(f) if f.kind == Kind::Batches => Some(unframed(f.body)),
                _ => None,
            };
            batches.is_some()
        });
        let batches = batches.unwrap();
        if batches.is_empty() {
            break;
        }
        for b in batches {
            let b = Batch::parse(b).unwrap();
            assert_eq!(&*b.id.log.writer, OWNER, "a writer's batch in {stream}");
            for e in b.try_events().unwrap() {
                let ev = (b.id.log.epoch, e.event_time_us, e.payload);
                assert!(
                    got.insert(e.seq, ev).is_none(),
                    "{stream}'s {} twice",
                    e.seq
                );
            }
            let end = cursor.entry((b.id.log.writer.to_string(), b.id.log.epoch));
            *end.or_default() = b.end_seq();
        }
    }
    let all: Vec<u64> = got.keys().copied().collect();
    assert!(
        all.iter().copied().eq(0..all.len() as u64),
        "{stream}: {all:?}"
    );
    got.into_values().collect()
}

/// The first of `b`'s events that is not of the fork of `a` at `at`: B is no fork of it there.
fn unlike(a: &[(u64, Bytes)], b: &[Ev], at: u64) -> Option<usize> {
    let fe = fork_event(A, at);
    (0..b.len().min(at as usize + 1)).find(|&k| match k < at as usize {
        true => a.get(k).is_none_or(|x| (x.0, &x.1) != (b[k].1, &b[k].2)),
        false => b[k].2 != fe[..],
    })
}

/// The model's invariants of B, as a reader reads it (`b`), of A's events acknowledged (`a`),
/// the forks answered done (`done`), B's appends acknowledged (`acked`) and its claims known
/// applied at their lengths (`claims`).
fn holds(
    a: &[(u64, Bytes)],
    b: &[Ev],
    done: &[u64],
    acked: &BTreeMap<u64, Bytes>,
    claims: &[(u64, u64)],
) {
    let is_a = |k: usize| a.get(k).is_some_and(|x| (x.0, &x.1) == (b[k].1, &b[k].2));
    let fork_at = |p: &Bytes| match ControlEvent::parse(p) {
        Some(ControlEvent::Fork { from, at }) => {
            assert_eq!(from, A);
            Some(at)
        }
        _ => None,
    };
    for (k, (_, _, p)) in b.iter().enumerate() {
        // CommittedOnly, PrefixIntact: A's event is copied only at its own number, as acknowledged
        if p.starts_with(b"a") {
            assert!(
                is_a(k),
                "B's {k} is no acknowledged event of A's there: {p:?}"
            );
        }
        // Provenance: a fork event at its `at`, after A's first `at`
        if let Some(at) = fork_at(p) {
            assert_eq!(at, k as u64, "a fork event out of place");
            assert!((0..k).all(is_a), "a fork event at {k} after other events");
        }
    }
    // ForkExact: a fork answered done is there whole, and nothing is copied past it
    for &at in done {
        let at = at as usize;
        assert!(
            b.len() > at && b[at].2 == fork_event(A, at as u64)[..],
            "fork at {at}"
        );
        assert!((0..at).all(is_a), "fork at {at}");
        let past = |e: &Ev| e.2.starts_with(b"a") || fork_at(&e.2).is_some();
        assert!(
            !b[at + 1..].iter().any(past),
            "copied past the fork at {at}"
        );
    }
    // AckKept
    for (&seq, p) in acked {
        assert_eq!(
            b.get(seq as usize).map(|e| &e.2),
            Some(p),
            "B's acknowledged {seq}"
        );
    }
    // Fenced: no op of an epoch below a claim applied after it
    for &(epoch, len) in claims {
        for (k, e) in b.iter().enumerate() {
            assert!(
                e.0 >= epoch || (k as u64) < len,
                "B's {k} of epoch {} past claim {epoch} at {len}",
                e.0
            );
        }
    }
}

/// A's event `k`: big ones make a copy of several batches.
fn a_event(rng: &mut StdRng, k: usize) -> (u64, Bytes) {
    let mut p = format!("a{k}|").into_bytes();
    if rng.random_bool(0.3) {
        p.resize(150 << 10, b'.');
    }
    (rng.random_range(1..1 << 40), p.into())
}

struct Walk {
    cell: Cell,
    rng: StdRng,
    down: Option<usize>,
    a: Vec<(u64, Bytes)>,
    b: String,
    /// The walk's `at`, which most asks fork at.
    at: u64,
    epochs: u64,
    /// Asks not answered yet: through which connection, its request, `at`, its epoch.
    asks: Vec<(To, u64, u64, u64)>,
    done: Vec<u64>,
    acked: BTreeMap<u64, Bytes>,
    claims: Vec<(u64, u64)>,
    /// Who may write B: a fork's caller or the other client, at its epoch and next number.
    owners: Vec<(u64, u64)>,
    n: u64,
}

impl Walk {
    fn up(&mut self) -> usize {
        loop {
            let n = self.rng.random_range(0..3);
            if self.down != Some(n) {
                return n;
            }
        }
    }

    fn to(&mut self) -> To {
        let n = self.up();
        self.cell.to(n)
    }

    /// A fork's answer, as the model has it.
    fn answered(&mut self, at: u64, epoch: u64, s: Said) {
        let r = match s {
            Said::Owner(r) => r,
            // (its node went: it died with its leader)
            Said::Gone => return,
            Said::Error(e) => panic!("{e}"),
        };
        match r {
            OwnerResp::Forked {
                whole,
                epoch: e,
                len,
                bytes,
            } => {
                assert_eq!(len, at + 1, "{r:?}");
                match whole {
                    true => assert_eq!((e, bytes), (0, 0)),
                    false => {
                        assert_eq!(e, epoch);
                        self.owners.push((e, at + 1));
                    }
                }
                self.done.push(at);
            }
            OwnerResp::Refused { code, .. } => match code {
                OwnerCode::Exists | OwnerCode::Conflict => {
                    let mut to = self.to();
                    let b = read_all(&mut to, &self.b);
                    let k = unlike(&self.a, &b, at);
                    assert!(
                        k.is_some(),
                        "{code:?}, and B is a prefix of the fork at {at}"
                    );
                    assert_eq!(code == OwnerCode::Exists, k == Some(0), "{code:?} at {k:?}");
                }
                // (a newer claim, or its leader went)
                OwnerCode::Fenced | OwnerCode::Unknown => {}
                c => panic!("{c:?}: {r:?}"),
            },
            r => panic!("{r:?}"),
        }
    }

    /// A fork asked through node `n`, its answer not waited for: mostly at the walk's `at`.
    fn ask(&mut self, n: usize) {
        let len = self.a.len() as u64;
        let at = match self.rng.random_range(0..8) {
            0 => self.rng.random_range(0..=len),
            1 => (self.at + 1).min(len),
            _ => self.at.min(len),
        };
        self.epochs += 1;
        let mut to = self.cell.to(n);
        let r = fork(A, at, &self.b, self.epochs);
        let id = to.put(Kind::Owner, &encode_owner(&r, &[])).unwrap();
        self.asks.push((to, id, at, self.epochs));
    }

    fn step(&mut self) {
        self.n += 1;
        let n = self.n;
        match self.rng.random_range(0..12) {
            0..2 => {
                let k = self.a.len();
                let e = a_event(&mut self.rng, k);
                let mut to = self.to();
                assert_eq!(
                    append(&mut to, A, 1, k as u64, &[(e.0, &e.1)]),
                    Ok(k as u64)
                );
                self.a.push(e);
            }
            2..5 if self.asks.len() < 3 => {
                let n = self.up();
                self.ask(n);
            }
            5..7 if !self.asks.is_empty() => {
                let i = self.rng.random_range(0..self.asks.len());
                let (mut to, id, at, epoch) = self.asks.remove(i);
                let s = said(to.answer(id));
                self.answered(at, epoch, s);
            }
            7 => {
                self.epochs += 1;
                let (mut to, epoch) = (self.to(), self.epochs);
                let Ok(Some(len)) = claim(&mut to, &self.b.clone(), epoch) else {
                    return;
                };
                self.claims.push((epoch, len));
                self.owners.push((epoch, len));
            }
            8..10 if !self.owners.is_empty() => {
                let (epoch, next) = *self.owners.last().unwrap();
                let p = format!("o{n}").into_bytes();
                let mut to = self.to();
                match append(&mut to, &self.b.clone(), epoch, next, &[(n, &p)]) {
                    Ok(seq) => {
                        assert_eq!(seq, next);
                        self.acked.insert(seq, p.into());
                        self.owners.last_mut().unwrap().1 += 1;
                    }
                    Err(OwnerCode::Fenced | OwnerCode::SeqMismatch) => {
                        self.owners.pop();
                    }
                    Err(c) => panic!("{c:?}"),
                }
            }
            10 if self.down.is_some() => {
                let d = self.down.take().unwrap();
                self.cell.start(d);
            }
            // the leader killed, mostly as a fork asked through it copies
            10 | 11 if self.down.is_none() => {
                let l = leader(&self.cell, &[0, 1, 2]);
                if self.rng.random_bool(0.8) {
                    self.ask(l);
                    std::thread::sleep(Duration::from_millis(self.rng.random_range(0..30)));
                }
                self.cell.stop(l);
                self.down = Some(l);
            }
            _ => {}
        }
        self.check();
    }

    fn check(&mut self) {
        let mut to = self.to();
        let a = read_all(&mut to, A);
        let a: Vec<(u64, Bytes)> = a.into_iter().map(|e| (e.1, e.2)).collect();
        assert_eq!(a, self.a, "A as a reader reads it");
        let b = read_all(&mut to, &self.b);
        holds(&self.a, &b, &self.done, &self.acked, &self.claims);
    }

    /// Once nothing goes wrong: every ask answered, and a fork asked again finishes, unless B is no
    /// fork of A there.
    fn end(&mut self) {
        if let Some(d) = self.down.take() {
            self.cell.start(d);
        }
        while let Some((mut to, id, at, epoch)) = self.asks.pop() {
            let s = said(to.answer(id));
            self.answered(at, epoch, s);
        }
        let at = self.a.len() as u64;
        let mut to = self.to();
        let b = read_all(&mut to, &self.b);
        let other = unlike(&self.a, &b, at);
        let r = loop {
            self.epochs += 1;
            let r = forked(&mut to, &fork(A, at, &self.b.clone(), self.epochs));
            if code(&r) != Some(OwnerCode::Unknown) {
                break r;
            }
        };
        match other {
            Some(_) => assert!(
                matches!(code(&r), Some(OwnerCode::Exists | OwnerCode::Conflict)),
                "{r:?}"
            ),
            None => assert!(matches!(r, OwnerResp::Forked { .. }), "{r:?}"),
        }
        self.answered(at, self.epochs, Said::Owner(r));
        self.check();
    }
}

/// Why: what a fork on a cell promises (the model's invariants), whatever A's owner and
/// another client of B do meanwhile, wherever the leader dies, and however often it is asked.
#[test]
fn forks_on_a_cell_keep_the_models_invariants() {
    let steps = std::env::var("NODE_STEPS").map_or(40, |v| v.parse().unwrap());
    let cell = Cell::new(3, |_| {});
    let mut to = cell.to(0);
    assert_eq!(claim(&mut to, A, 1), Ok(Some(0)));
    let mut w = Walk {
        cell,
        rng: StdRng::seed_from_u64(0),
        down: None,
        a: vec![],
        b: String::new(),
        at: 0,
        epochs: 0,
        asks: vec![],
        done: vec![],
        acked: BTreeMap::new(),
        claims: vec![],
        owners: vec![],
        n: 0,
    };
    for seed in 1..=5 {
        w.rng = StdRng::seed_from_u64(seed);
        (w.b, w.epochs) = (format!("fork/b{seed}"), 0);
        for _ in 0..4 {
            let k = w.a.len();
            let e = a_event(&mut w.rng, k);
            assert_eq!(
                append(&mut w.cell.to(0), A, 1, k as u64, &[(e.0, &e.1)]),
                Ok(k as u64)
            );
            w.a.push(e);
        }
        w.at = w.rng.random_range(0..=w.a.len() as u64);
        (w.done, w.acked, w.claims, w.owners) = Default::default();
        for _ in 0..steps {
            w.step();
        }
        w.end();
    }
}

// ---- the old engine's, on a cell ----

fn owned(to: &mut To, stream: &str, events: &[(u64, Bytes)]) {
    assert_eq!(claim(to, stream, 1), Ok(Some(0)));
    for (k, e) in events.iter().enumerate() {
        assert_eq!(
            append(to, stream, 1, k as u64, &[(e.0, &e.1)]),
            Ok(k as u64)
        );
    }
}

fn small(n: usize) -> Vec<(u64, Bytes)> {
    (0..n)
        .map(|i| (i as u64 + 1, format!("a{i}").into()))
        .collect()
}

fn refused(r: &OwnerResp, want: ForkRefused) {
    let (c, at) = match want {
        ForkRefused::NotOwned => (OwnerCode::NotOwned, 0),
        ForkRefused::BeyondEnd(n) => (OwnerCode::BeyondEnd, n),
        ForkRefused::Conflict => (OwnerCode::Conflict, 0),
        ForkRefused::Exists => (OwnerCode::Exists, 0),
    };
    let why = want.to_string();
    assert!(
        matches!(r, OwnerResp::Refused { code, at: a, why: w } if (*code, *a, w) == (c, at, &why)),
        "{r:?}, not {want:?}"
    );
}

fn payloads(b: &[Ev]) -> Vec<Bytes> {
    b.iter().map(|e| e.2.clone()).collect()
}

/// Why: a fork's owner holds the events copied, each at its number and time, a batch of at most
/// 256 KiB an append (an event larger than that alone), then the fork event, stamped now, at `at`;
/// the fork is charged the bytes it copied and its event's; and asked again, it is whole, nothing
/// taken over or charged.
#[test]
fn a_large_fork_is_copied_in_batches_and_charges_its_bytes() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    let a: Vec<(u64, Bytes)> = std::iter::once(300 << 10)
        .chain((0..24).map(|i| (200 << 10) + i * 1024))
        .enumerate()
        .map(|(i, n)| (i as u64 + 1, vec![i as u8; n].into()))
        .collect();
    owned(&mut to, A, &a);
    let before = leader0_wire::cursor::now_ms() * 1000;
    let r = forked(&mut to, &fork(A, 25, "fork/big", 1));
    let after = leader0_wire::cursor::now_ms() * 1000 + 999;
    let fe = fork_event(A, 25);
    let bytes = a.iter().map(|e| e.1.len() as u64).sum::<u64>() + fe.len() as u64;
    let want = OwnerResp::Forked {
        whole: false,
        epoch: 1,
        len: 26,
        bytes,
    };
    assert_eq!(r, want);
    let b = read_all(&mut to, "fork/big");
    assert_eq!(b.len(), 26);
    for (k, e) in a.iter().enumerate() {
        assert!((b[k].1, &b[k].2) == (e.0, &e.1), "B's {k}");
    }
    assert_eq!(b[25].2, fe[..]);
    assert!(
        (before..=after).contains(&b[25].1),
        "{before} <= {} <= {after}",
        b[25].1
    );
    // (each batch as it was appended)
    let c = Control::ReadCursor {
        stream: "fork/big".into(),
        cursor: vec![],
        max_bytes: 64 << 20,
        times: false,
    };
    let mut batches = 0;
    for x in to.read(&c) {
        let e = Batch::parse(x).unwrap().try_events().unwrap();
        let n: usize = e.iter().map(|e| e.payload.len()).sum();
        assert!(e.len() == 1 || n <= 256 << 10, "a batch of {n} bytes");
        batches += 1;
    }
    assert!(batches > 10, "{batches} batches");
    let whole = OwnerResp::Forked {
        whole: true,
        epoch: 0,
        len: 26,
        bytes: 0,
    };
    assert_eq!(forked(&mut to, &fork(A, 25, "fork/big", 2)), whole);
}

/// Why: a fork copies A's events at their numbers, then its event; a retry after a crash goes on
/// from where it got to and gives the same B, fencing the crashed one; one after the fork finished
/// is whole; a fork at another point, of a plain stream, or past A's end is refused.
#[test]
fn a_fork_resumes_returns_and_refuses() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    let a = small(5);
    owned(&mut to, A, &a);
    // a crashed fork's B: A's first two copied, no fork event
    owned(&mut to, "fork/b", &a[..2]);
    let r = forked(&mut to, &fork(A, 3, "fork/b", 2));
    assert!(
        matches!(
            r,
            OwnerResp::Forked {
                whole: false,
                epoch: 2,
                len: 4,
                ..
            }
        ),
        "{r:?}"
    );
    let mut want: Vec<Bytes> = a[..3].iter().map(|e| e.1.clone()).collect();
    want.push(fork_event(A, 3).into());
    assert_eq!(payloads(&read_all(&mut to, "fork/b")), want);
    // the superseded crashed fork is fenced; the fork's owner writes on
    assert_eq!(
        append(&mut to, "fork/b", 1, 4, &[(9, b"late")]),
        Err(OwnerCode::Fenced)
    );
    assert_eq!(append(&mut to, "fork/b", 2, 4, &[(9, b"own")]), Ok(4));
    // a retry finds it whole, and leaves its owner be
    let r = forked(&mut to, &fork(A, 3, "fork/b", 3));
    assert!(
        matches!(
            r,
            OwnerResp::Forked {
                whole: true,
                len: 4,
                ..
            }
        ),
        "{r:?}"
    );
    assert_eq!(append(&mut to, "fork/b", 2, 5, &[(10, b"own")]), Ok(5));
    refused(
        &forked(&mut to, &fork(A, 2, "fork/b", 4)),
        ForkRefused::Conflict,
    );
    refused(
        &forked(&mut to, &fork(A, 6, "fork/c", 1)),
        ForkRefused::BeyondEnd(5),
    );
    // a plain stream
    let plain = batch(&log("fork/plain", "w", 1), 0, 1, 0);
    assert_eq!(to.store(1, &plain), AckStatus::Ok);
    refused(
        &forked(&mut to, &fork("fork/plain", 1, "fork/d", 1)),
        ForkRefused::NotOwned,
    );
    // a fork at 0: its event alone
    let r = forked(&mut to, &fork(A, 0, "fork/e", 1));
    assert!(
        matches!(
            r,
            OwnerResp::Forked {
                whole: false,
                len: 1,
                ..
            }
        ),
        "{r:?}"
    );
    assert_eq!(
        payloads(&read_all(&mut to, "fork/e")),
        [Bytes::from(fork_event(A, 0))]
    );
}

/// Why: a fork that is refused, or that finds its B whole, takes nothing over: B's owner writes
/// on. B that exists and is no fork of A, a writer's stream or another owner's, is refused, and
/// keeps its own; so is a prefix that matches A's bytes but not their times. A fork far past A's
/// end is refused before anything is read or claimed, and two forks of one B at once leave it
/// this fork.
#[test]
fn a_fork_fences_no_owner_it_does_not_write_for() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    let a = small(3);
    owned(&mut to, A, &a);
    assert!(matches!(
        forked(&mut to, &fork(A, 2, "fork/b", 1)),
        OwnerResp::Forked { .. }
    ));
    assert_eq!(append(&mut to, "fork/b", 1, 3, &[(9, b"own")]), Ok(3));
    refused(
        &forked(&mut to, &fork(A, 1, "fork/b", 2)),
        ForkRefused::Conflict,
    );
    let r = forked(&mut to, &fork(A, 2, "fork/b", 3));
    assert!(matches!(r, OwnerResp::Forked { whole: true, .. }), "{r:?}");
    assert_eq!(
        append(&mut to, "fork/b", 1, 4, &[(9, b"own")]),
        Ok(4),
        "B's owner was fenced"
    );
    // a writer's stream
    let plain = batch(&log("fork/plain", "w", 1), 0, 1, 0);
    assert_eq!(to.store(1, &plain), AckStatus::Ok);
    refused(
        &forked(&mut to, &fork(A, 2, "fork/plain", 1)),
        ForkRefused::Exists,
    );
    let next = batch(&log("fork/plain", "w", 1), 1, 1, 0);
    assert_eq!(
        to.store(1, &next),
        AckStatus::Ok,
        "the writer's stream was taken over"
    );
    // another owner's stream, and one with A's bytes at other times
    for (name, ev) in [
        ("fork/other", (0, &b"x"[..])),
        ("fork/times", (99, &a[0].1[..])),
    ] {
        assert_eq!(claim(&mut to, name, 1), Ok(Some(0)));
        assert_eq!(append(&mut to, name, 1, 0, &[ev]), Ok(0));
        refused(&forked(&mut to, &fork(A, 2, name, 2)), ForkRefused::Exists);
        assert_eq!(
            append(&mut to, name, 1, 1, &[(1, b"y")]),
            Ok(1),
            "its owner was fenced"
        );
    }
    // far past A's end: refused, nothing claimed
    refused(
        &forked(&mut to, &fork(A, u64::MAX, "fork/far", 1)),
        ForkRefused::BeyondEnd(3),
    );
    assert_eq!(claim(&mut to, "fork/far", 1), Ok(Some(0)));
    // two forks of one B at once
    let mut other = cell.to(0);
    let id = other
        .put(Kind::Owner, &encode_owner(&fork(A, 3, "fork/two", 1), &[]))
        .unwrap();
    let y = forked(&mut to, &fork(A, 3, "fork/two", 2));
    let x = said(other.answer(id));
    let ok = |s: &Said| matches!(s, Said::Owner(OwnerResp::Forked { len: 4, .. }));
    assert!(ok(&x) || ok(&Said::Owner(y.clone())), "{x:?} {y:?}");
    let mut want: Vec<Bytes> = a.iter().map(|e| e.1.clone()).collect();
    want.push(fork_event(A, 3).into());
    assert_eq!(payloads(&read_all(&mut to, "fork/two")), want);
}

/// Why: a fork that died leaves B as far as it got, which is compared before B is claimed: a
/// prefix of A's goes on from where it got to, one with the fork event is whole and its owner left
/// be. (The old engine's events a node holds and no reader was told of are none on a cell: what
/// its table holds is what readers read.)
#[test]
fn a_fork_resumes_over_the_events_of_one_that_died() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    let a = small(3);
    owned(&mut to, A, &a);
    owned(&mut to, "fork/half", &a[..2]);
    let r = forked(&mut to, &fork(A, 3, "fork/half", 2));
    assert!(
        matches!(
            r,
            OwnerResp::Forked {
                whole: false,
                len: 4,
                ..
            }
        ),
        "{r:?}"
    );
    let mut want: Vec<Bytes> = a.iter().map(|e| e.1.clone()).collect();
    want.push(fork_event(A, 3).into());
    assert_eq!(payloads(&read_all(&mut to, "fork/half")), want);
    let mut whole = a[..2].to_vec();
    whole.push((7, fork_event(A, 2).into()));
    owned(&mut to, "fork/whole", &whole);
    let r = forked(&mut to, &fork(A, 2, "fork/whole", 2));
    assert!(matches!(r, OwnerResp::Forked { whole: true, .. }), "{r:?}");
    assert_eq!(
        append(&mut to, "fork/whole", 1, 3, &[(8, b"own")]),
        Ok(3),
        "the fork's owner was fenced"
    );
}

/// Why: a stream forked to itself would read as its own copied prefix: the fork would fence the
/// stream's live owner and write a fork event into it. It is refused, at any `at`, and the owner
/// goes on.
#[test]
fn a_stream_is_not_forked_to_itself() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    owned(&mut to, A, &small(2));
    for at in (0..=2).rev() {
        refused(&forked(&mut to, &fork(A, at, A, 2)), ForkRefused::Exists);
    }
    assert_eq!(
        append(&mut to, A, 1, 2, &[(3, b"a2")]),
        Ok(2),
        "its owner goes on"
    );
}

/// Why: a fork a client gave up on goes on at its node (a request is served whole), and a fork
/// asked again meanwhile waits for it: it finds the fork copied, or copies what is left, and is
/// never told the stream changed under it.
#[test]
fn a_fork_asked_while_the_node_still_copies_it_waits_for_it() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    let big: Bytes = vec![7u8; (128 << 10) + 1].into();
    let a: Vec<(u64, Bytes)> = (0..12).map(|k| (k + 1, big.clone())).collect();
    owned(&mut to, A, &a);
    for (k, wait) in [0u64, 1, 3, 10, 30].into_iter().enumerate() {
        let b = format!("fork/b{k}");
        let mut first = cell.to(0);
        let id = first
            .put(Kind::Owner, &encode_owner(&fork(A, 12, &b, 1), &[]))
            .unwrap();
        std::thread::sleep(Duration::from_millis(wait));
        let r = forked(&mut to, &fork(A, 12, &b, 2));
        assert!(
            matches!(r, OwnerResp::Forked { len: 13, .. }),
            "{wait} ms: {r:?}"
        );
        let r = said(first.answer(id));
        assert!(
            matches!(
                r,
                Said::Owner(OwnerResp::Forked { len: 13, .. })
                    | Said::Owner(OwnerResp::Refused {
                        code: OwnerCode::Fenced,
                        ..
                    })
            ),
            "{wait} ms, the first: {r:?}"
        );
    }
    // (and one whose client went is copied whole)
    let mut gone = cell.to(0);
    gone.put(
        Kind::Owner,
        &encode_owner(&fork(A, 12, "fork/gone", 1), &[]),
    )
    .unwrap();
    until("the copy has begun", || {
        !read_all(&mut to, "fork/gone").is_empty()
    });
    drop(gone);
    until("the fork is copied", || {
        read_all(&mut to, "fork/gone").len() == 13
    });
    let r = forked(&mut to, &fork(A, 12, "fork/gone", 2));
    assert!(matches!(r, OwnerResp::Forked { whole: true, .. }), "{r:?}");
}

/// Why: the old engine's walk found it: a fork cut short (its client gone), A's append, a claim
/// of B, A's append again: a reader reads A's acknowledged events, and B as the model says.
#[test]
fn a_fork_cut_short_then_a_claim_leaves_a_read_whole() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    let mut a = small(3);
    owned(&mut to, A, &a);
    let mut gone = cell.to(0);
    gone.put(Kind::Owner, &encode_owner(&fork(A, 3, "fork/b", 1), &[]))
        .unwrap();
    drop(gone);
    let e = (4, Bytes::from("a3"));
    assert_eq!(append(&mut to, A, 1, 3, &[(e.0, &e.1)]), Ok(3));
    a.push(e);
    let len = claim(&mut to, "fork/b", 2).unwrap().unwrap();
    assert_eq!(append(&mut to, "fork/b", 2, len, &[(5, b"x")]), Ok(len));
    let e = (6, Bytes::from("a4"));
    assert_eq!(append(&mut to, A, 1, 4, &[(e.0, &e.1)]), Ok(4));
    a.push(e);
    let read: Vec<(u64, Bytes)> = read_all(&mut to, A)
        .into_iter()
        .map(|e| (e.1, e.2))
        .collect();
    assert_eq!(read, a);
    let acked = [(len, Bytes::from("x"))].into();
    holds(&a, &read_all(&mut to, "fork/b"), &[], &acked, &[(2, len)]);
}

/// Why: the leader of B killed mid-copy ends that fork, its client not told it is done; asked
/// again of the cell, it goes on from where the copy got to and gives the same B.
#[test]
fn a_fork_whose_leader_dies_mid_copy_goes_on_when_asked_again() {
    let mut cell = Cell::new(3, |_| {});
    let l = leader(&cell, &[0, 1, 2]);
    let other = (l + 1) % 3;
    let mut to = cell.to(other);
    let a: Vec<(u64, Bytes)> = (0..40)
        .map(|k| (k + 1, format!("a{k}|").repeat(40_000).into_bytes().into()))
        .collect();
    owned(&mut to, A, &a);
    let mut asks = cell.to(l);
    let id = asks
        .put(Kind::Owner, &encode_owner(&fork(A, 40, "fork/b", 1), &[]))
        .unwrap();
    until("the copy has begun", || {
        !read_all(&mut to, "fork/b").is_empty()
    });
    cell.stop(l);
    let r = said(asks.answer(id));
    let b = read_all(&mut to, "fork/b");
    holds(&a, &b, &[], &BTreeMap::new(), &[]);
    assert!(
        b.len() < 41 || matches!(r, Said::Owner(OwnerResp::Forked { .. })),
        "{r:?}"
    );
    cell.start(l);
    let mut epoch = 1;
    let r = loop {
        epoch += 1;
        let r = forked(&mut to, &fork(A, 40, "fork/b", epoch));
        if code(&r) != Some(OwnerCode::Unknown) {
            break r;
        }
    };
    assert!(matches!(r, OwnerResp::Forked { len: 41, .. }), "{r:?}");
    holds(
        &a,
        &read_all(&mut to, "fork/b"),
        &[40],
        &BTreeMap::new(),
        &[],
    );
}

/// Why: a stream deleted and written again to the length a fork compared, between its read and its
/// claim, holds another's events where the fork read A's: its claim is answered at that length, and
/// a copy then would go on over them (the model's rule `unchanged`). It is told to ask again.
#[test]
fn a_fork_whose_stream_is_written_again_as_it_claims_is_told_to_ask_again() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let mut id = 0;
    let mut ask = |n: &mut Node, kind: Kind, body: Bytes| {
        id += 1;
        n.frame(t, Frame::new(kind, id, body));
        until("it is answered", || {
            n.turn().unwrap();
            n.inflight == 0 && n.parked.is_empty() && n.conns[&t].wire.queued == 0
        });
        let f = to.frame().unwrap();
        assert_eq!(f.kind, Kind::Owner, "{f:?}");
    };
    let claim = |stream: &str, epoch| {
        encode_owner(
            &OwnerReq::Claim {
                stream: stream.into(),
                epoch,
            },
            &[],
        )
    };
    let put = |stream: &str, epoch, first, p: &[u8]| {
        let r = OwnerReq::Append {
            stream: stream.into(),
            epoch,
            expect: Some(first),
            ckpt: false,
            told: false,
        };
        let b = Batch::encode(&log(stream, OWNER, epoch), first, &[(first + 1, p)]).unwrap();
        encode_owner(&r, &b)
    };
    ask(&mut n, Kind::Owner, claim(A, 1));
    ask(&mut n, Kind::Owner, put(A, 1, 0, b"a0"));
    ask(&mut n, Kind::Owner, put(A, 1, 1, b"a1"));
    ask(&mut n, Kind::Owner, claim("fork/b", 1));
    ask(&mut n, Kind::Owner, put("fork/b", 1, 0, b"a0"));
    // the fork reads B (A's first event), and before its claim B is deleted and written again
    n.fork((t, 50), (A.into(), 2, "fork/b".into(), 9));
    let delete = Control::DeleteOwned {
        stream: "fork/b".into(),
        epoch: 2,
    };
    let again = [
        (
            Kind::Control,
            Bytes::from(serde_json::to_vec(&delete).unwrap()),
        ),
        (Kind::Owner, claim("fork/b", 3)),
        (Kind::Owner, put("fork/b", 3, 0, b"x")),
    ];
    for (i, (kind, body)) in again.into_iter().enumerate() {
        n.frame(t, Frame::new(kind, 60 + i as u64, body));
    }
    until("the fork is answered", || {
        n.turn().unwrap();
        n.forks.running() == 0 && n.inflight == 0 && n.conns[&t].wire.queued == 0
    });
    let f = loop {
        let f = to.frame().unwrap();
        if f.req_id == 50 {
            break f;
        }
    };
    let r = said(Ok(f));
    let why = "fork/b changed as it was compared: ask again";
    assert!(
        matches!(&r, Said::Owner(OwnerResp::Refused { code: OwnerCode::Unknown, why: w, .. }) if w == why),
        "{r:?}"
    );
}

/// Why: the copy reads only the A it compared (the model's rule `same_from`): A deleted after the
/// look and written again holds other events at the same numbers, and a copy that went on would
/// put them after the old ones. It is told to ask again.
#[test]
fn a_fork_whose_source_is_deleted_as_it_copies_is_told_to_ask_again() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let mut id = 0;
    let mut ask = |n: &mut Node, kind: Kind, body: Bytes| {
        id += 1;
        n.frame(t, Frame::new(kind, id, body));
        until("it is answered", || {
            n.turn().unwrap();
            n.inflight == 0 && n.parked.is_empty() && n.conns[&t].wire.queued == 0
        });
        assert_eq!(to.frame().unwrap().kind, Kind::Owner);
    };
    let claim = |stream: &str, epoch| {
        encode_owner(
            &OwnerReq::Claim {
                stream: stream.into(),
                epoch,
            },
            &[],
        )
    };
    let put = |epoch, first, p: &[u8]| {
        let r = OwnerReq::Append {
            stream: A.into(),
            epoch,
            expect: Some(first),
            ckpt: false,
            told: false,
        };
        let b = Batch::encode(&log(A, OWNER, epoch), first, &[(first + 1, p)]).unwrap();
        encode_owner(&r, &b)
    };
    ask(&mut n, Kind::Owner, claim(A, 1));
    ask(&mut n, Kind::Owner, put(1, 0, b"a0"));
    ask(&mut n, Kind::Owner, put(1, 1, b"a1"));
    // the fork looks (B is empty: it claims at once), then A is deleted and written again
    n.fork((t, 50), (A.into(), 2, "fork/b".into(), 9));
    let delete = Control::DeleteOwned {
        stream: A.into(),
        epoch: 2,
    };
    let again = [
        (
            Kind::Control,
            Bytes::from(serde_json::to_vec(&delete).unwrap()),
        ),
        (Kind::Owner, claim(A, 3)),
        (Kind::Owner, put(3, 0, b"z0")),
        (Kind::Owner, put(3, 1, b"z1")),
    ];
    for (i, (kind, body)) in again.into_iter().enumerate() {
        n.frame(t, Frame::new(kind, 60 + i as u64, body));
    }
    until("the fork is answered", || {
        n.turn().unwrap();
        n.forks.running() == 0 && n.inflight == 0 && n.conns[&t].wire.queued == 0
    });
    let f = loop {
        let f = to.frame().unwrap();
        if f.req_id == 50 {
            break f;
        }
    };
    let r = said(Ok(f));
    let why = "fork/b changed as it was compared: ask again";
    assert!(
        matches!(&r, Said::Owner(OwnerResp::Refused { code: OwnerCode::Unknown, why: w, .. }) if w == why),
        "{r:?}"
    );
}

/// Why: a fork asked again at an epoch at or below its stream's owner's (an `OwnerReq::Fork` sent
/// again names the same one; a slow clock's is below) is refused fenced (the table's rule
/// `claim_above`), and the owner writes on (`at_len`: at its own length alone).
#[test]
fn a_fork_at_or_below_its_stream_s_owner_s_epoch_is_fenced() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    let a = small(3);
    owned(&mut to, A, &a);
    assert_eq!(claim(&mut to, "fork/b", 5), Ok(Some(0)));
    assert_eq!(append(&mut to, "fork/b", 5, 0, &[(a[0].0, &a[0].1)]), Ok(0));
    for epoch in [5, 3] {
        let r = forked(&mut to, &fork(A, 3, "fork/b", epoch));
        assert!(
            matches!(
                r,
                OwnerResp::Refused {
                    code: OwnerCode::Fenced,
                    at: 5,
                    ..
                }
            ),
            "{epoch}: {r:?}"
        );
    }
    assert_eq!(append(&mut to, "fork/b", 5, 1, &[(a[1].0, &a[1].1)]), Ok(1));
    let r = forked(&mut to, &fork(A, 3, "fork/b", 6));
    assert!(
        matches!(
            r,
            OwnerResp::Forked {
                whole: false,
                epoch: 6,
                len: 4,
                ..
            }
        ),
        "{r:?}"
    );
    // the same ask sent again: whole, nothing claimed
    let r = forked(&mut to, &fork(A, 3, "fork/b", 6));
    assert!(matches!(r, OwnerResp::Forked { whole: true, .. }), "{r:?}");
    assert_eq!(append(&mut to, "fork/b", 6, 4, &[(9, b"own")]), Ok(4));
}

/// Why: what goes wrong for a fork on its way is said to its client as a read's or an owner's
/// request's is, and the fork ends: its stream hidden or moved as it begins or as a thread reads
/// it, a read that saw a delete or failed, B read short of what the table said or A's events gone
/// under the copy, a copy batch the log cannot take, an epoch no owner has, an op whose outcome is
/// not known. (The threads' reads are done when the test says.)
#[test]
fn a_fork_that_cannot_go_on_says_why_and_ends() {
    use crate::edition::model::Names;
    use crate::mv::Marks;
    use crate::serve::MOVING;
    use crate::serve::fork::Seen;
    crate::edition::model::of_the_tests();
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let flush = |n: &mut Node| {
        until("it is answered", || {
            n.turn().unwrap();
            n.inflight == 0 && n.parked.is_empty() && n.conns[&t].wire.queued == 0
        })
    };
    let mut id = 100;
    let mut ask = |n: &mut Node, to: &mut To, r: OwnerReq, tail: &[u8]| {
        id += 1;
        n.frame(t, Frame::new(Kind::Owner, id, encode_owner(&r, tail)));
        flush(n);
        said(to.answer(id))
    };
    let claim = |s: &str| OwnerReq::Claim {
        stream: s.into(),
        epoch: 1,
    };
    let put = |s: &str, first: u64, p: &[u8]| {
        let r = OwnerReq::Append {
            stream: s.into(),
            epoch: 1,
            expect: Some(first),
            ckpt: false,
            told: false,
        };
        let b = Batch::encode(&log(s, OWNER, 1), first, &[(first + 1, p)]).unwrap();
        (r, b)
    };
    // A, and B streams each with A's first event (a fork's look reads them on a thread)
    let streams = [
        "fork/b1", "fork/b2", "fork/b3", "fork/b4", "fork/b5", "fork/b6", "fork/b7", "fork/b8",
    ];
    for s in [A].into_iter().chain(streams) {
        assert!(matches!(
            ask(&mut n, &mut to, claim(s), &[]),
            Said::Owner(OwnerResp::Claimed { .. })
        ));
        let (r, b) = put(s, 0, b"a0");
        assert!(matches!(
            ask(&mut n, &mut to, r, &b),
            Said::Owner(OwnerResp::Stored { .. })
        ));
    }
    let (r, b) = put(A, 1, b"a1");
    assert!(matches!(
        ask(&mut n, &mut to, r, &b),
        Said::Owner(OwnerResp::Stored { .. })
    ));
    let (tx, jobs) = std::sync::mpsc::channel();
    n.jobs[0] = Jobs::new();
    let taker = n.jobs[0].taker();
    std::thread::spawn(move || while taker.take(|j| drop(tx.send(j))) {});
    let job = |n: &mut Node| {
        let mut job = None;
        until("a thread has the fork's read", || {
            n.turn().unwrap();
            job = jobs.try_recv().ok();
            job.is_some()
        });
        n.away -= 1;
        job.unwrap().0
    };
    let mut asked = 0;
    let mut fork_ = |n: &mut Node, b: &str, epoch| {
        asked += 1;
        n.fork((t, asked), (A.into(), 2, b.into(), epoch));
        asked
    };
    let told = |n: &mut Node, to: &mut To, id| {
        flush(n);
        said(to.answer(id))
    };
    let unknown = |s: &Said, why: &str| matches!(s, Said::Owner(OwnerResp::Refused { code: OwnerCode::Unknown, why: w, .. }) if w.contains(why));
    let error = |s: &Said, why: &str| matches!(s, Said::Error(e) if e.contains(why));
    let clear = |n: &mut Node| {
        n.core.table.edition = Box::new(Names::default());
        n.core.table.marks = Marks::default();
    };
    // hidden, or on its way to another cell, as it begins
    hide_of(&mut n, "fork/b1");
    let i = fork_(&mut n, "fork/b1", 9);
    assert!(error(&told(&mut n, &mut to, i), "the edition hides it"));
    moving_of(&mut n, A);
    let i = fork_(&mut n, "fork/b1", 9);
    assert!(unknown(&told(&mut n, &mut to, i), MOVING));
    clear(&mut n);
    // and as a thread reads it; a read that saw a delete; one that failed
    type Then = fn(&mut Node);
    let cases: [(&str, Then, bool, &str); 4] = [
        (
            "fork/b1",
            |n| hide_of(n, "fork/b1"),
            false,
            "the edition hides it",
        ),
        ("fork/b2", |n| moving_of(n, "fork/b2"), false, MOVING),
        (
            "fork/b3",
            |_| {},
            true,
            "something was deleted while this was read",
        ),
        ("fork/b4", |_| {}, false, "its index does not read"),
    ];
    for (b, then, late, why) in cases {
        let i = fork_(&mut n, b, 9);
        let j = job(&mut n);
        then(&mut n);
        let got = match b {
            "fork/b4" => Err(anyhow::anyhow!("its index does not read")),
            _ => (j.run)(&n.core.segs.clone(), &n.core.wal.store.clone()),
        };
        // (one that saw what is gone since)
        let gone = By {
            until: 0,
            seen: (u64::MAX, 0, 0),
        };
        let by = if late { gone } else { j.by };
        n.got(j.who, by, got);
        let s = told(&mut n, &mut to, i);
        assert!(error(&s, why) || unknown(&s, why), "{b}: {s:?}");
        clear(&mut n);
    }
    // B read short of what the table said: its claim finds it changed
    let i = fork_(&mut n, "fork/b5", 9);
    let j = job(&mut n);
    n.got(j.who, j.by, Ok(Got::Fork(Seen::Looked(0, None))));
    let changed = "fork/b5 changed as it was compared: ask again";
    assert!(unknown(&told(&mut n, &mut to, i), changed));
    // an op whose outcome is not known
    let i = fork_(&mut n, "fork/b6", 9);
    let Who::Fork(f, _) = job(&mut n).who else {
        panic!("no fork's read")
    };
    n.expired(Req::Fork(f, 0));
    assert!(unknown(&told(&mut n, &mut to, i), "no majority answered"));
    // a key taken back while a thread read for it (rule `once_more`, as a client's read)
    let i = fork_(&mut n, "fork/b8", 9);
    let j = job(&mut n);
    n.conns.get_mut(&t).unwrap().end = End::Key(Presented::of("t", "k", [0; 32]).unwrap());
    let got = (j.run)(&n.core.segs.clone(), &n.core.wal.store.clone());
    n.got(j.who, j.by, got);
    let s = told(&mut n, &mut to, i);
    assert!(error(&s, "forbidden"), "{s:?}");
    n.conns.get_mut(&t).unwrap().end = End::Client;
    // (and what is no fork's read ends it too, the node going on)
    let i = fork_(&mut n, "fork/b7", 9);
    let j = job(&mut n);
    n.got(j.who, j.by, Ok(Got::Same(None)));
    assert!(error(&told(&mut n, &mut to, i), "no fork's read"));
    // an epoch no owner has
    let i = fork_(&mut n, "fork/c0", 0);
    assert!(error(&told(&mut n, &mut to, i), "no owner's epoch"));
    // A's events gone under the copy, and a batch too large for the log
    let huge = vec![0u8; 9 << 20];
    let reads: [(&str, Vec<_>, &str); 2] = [
        ("fork/c1", vec![], "past the stream's end: it has 0 events"),
        ("fork/c2", vec![(1, huge.into())], "too large"),
    ];
    for (b, read, why) in reads {
        let i = fork_(&mut n, b, 9);
        let j = job(&mut n);
        n.got(j.who, j.by, Ok(Got::Fork(Seen::Read(read))));
        let s = told(&mut n, &mut to, i);
        assert!(
            error(&s, why)
                || matches!(&s, Said::Owner(OwnerResp::Refused { why: w, .. }) if w.contains(why)),
            "{b}: {s:?}"
        );
    }
    // A deleted while a thread read it for the copy (rule `same_from`)
    let i = fork_(&mut n, "fork/c3", 9);
    let j = job(&mut n);
    let delete = Control::DeleteOwned {
        stream: A.into(),
        epoch: 2,
    };
    n.frame(
        t,
        Frame::new(
            Kind::Control,
            99,
            serde_json::to_vec(&delete).unwrap().into(),
        ),
    );
    flush(&mut n);
    let got = (j.run)(&n.core.segs.clone(), &n.core.wal.store.clone());
    n.got(j.who, j.by, got);
    let s = told(&mut n, &mut to, i);
    assert!(unknown(&s, "fork/c3 changed as it was compared"), "{s:?}");
}

fn hide_of(n: &mut Node, of: &str) {
    use crate::edition::{State as _, model::Names};
    let mut names = Names::default();
    names
        .apply(format!("hide:{of}").as_bytes(), (1, 1))
        .unwrap()
        .unwrap();
    n.core.table.edition = Box::new(names);
}

fn moving_of(n: &mut Node, of: &str) {
    use crate::mv::{Mark, Marks, Phase};
    let mark = Mark {
        prefixes: vec![of.into()],
        token: 1,
        phase: Phase::Closed { born: 0 },
    };
    n.core.table.marks = Marks::from([(of.into(), mark)].into());
}

/// Why: a fork asked of a node that could not say what was committed in time (its barrier not
/// passed) is not run on what it has: it is told it is not known, as any owner's request.
#[test]
fn a_fork_that_waited_too_long_is_told_its_node_cannot_say() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    n.park(None, Ask::Owner(fork(A, 0, A, 1)), (t, 9));
    let now = n.now;
    n.parked.values_mut().for_each(|p| p.until = now);
    // (no barrier passed for it: its time is up first)
    n.wake_parked().unwrap();
    until("it is answered", || {
        n.turn().unwrap();
        n.parked.is_empty() && n.conns[&t].wire.queued == 0
    });
    let s = said(to.answer(9));
    let cut = matches!(&s, Said::Owner(OwnerResp::Refused { code: OwnerCode::Unknown, why, .. }) if why == CUT);
    assert!(cut, "{s:?}");
}

/// Why: a stream claimed by an owner that wrote nothing is empty: a fork into it copies at once,
/// its empty claim no change of what was compared (rule `unchanged` counts runs that hold events).
#[test]
fn a_fork_into_a_stream_claimed_and_never_written_copies_at_once() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    let a = small(2);
    owned(&mut to, A, &a);
    assert_eq!(claim(&mut to, "fork/b", 1), Ok(Some(0)));
    let r = forked(&mut to, &fork(A, 2, "fork/b", 2));
    assert!(
        matches!(
            r,
            OwnerResp::Forked {
                whole: false,
                epoch: 2,
                len: 3,
                ..
            }
        ),
        "{r:?}"
    );
}

/// Why: forks into different streams run at once on one node, each its own: both are copied
/// whole and answered.
#[test]
fn forks_into_two_streams_at_once_are_each_copied() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    let big: Bytes = vec![7u8; (128 << 10) + 1].into();
    let a: Vec<(u64, Bytes)> = (0..12).map(|k| (k + 1, big.clone())).collect();
    owned(&mut to, A, &a);
    let ids: Vec<u64> = ["fork/x", "fork/y"]
        .map(|b| {
            to.put(Kind::Owner, &encode_owner(&fork(A, 12, b, 1), &[]))
                .unwrap()
        })
        .into();
    for id in ids {
        let s = said(to.answer(id));
        assert!(
            matches!(
                s,
                Said::Owner(OwnerResp::Forked {
                    whole: false,
                    len: 13,
                    ..
                })
            ),
            "{s:?}"
        );
    }
    for b in ["fork/x", "fork/y"] {
        assert_eq!(read_all(&mut to, b).len(), 13, "{b}");
    }
}

/// Why: each append of the copy carries as many of A's events as 256 KiB of them take, an event
/// larger than that alone (the old engine's `FORK_BATCH_BYTES`).
#[test]
fn a_copy_appends_as_many_events_as_256_kib_take() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    let sizes = (0..100)
        .map(|_| 10 << 10)
        .chain([300 << 10])
        .chain((0..10).map(|_| 10 << 10));
    let a: Vec<(u64, Bytes)> = sizes
        .enumerate()
        .map(|(i, n)| (i as u64 + 1, vec![i as u8; n].into()))
        .collect();
    // (A's own batches larger than the copy's: 50 events, the large one, the rest)
    assert_eq!(claim(&mut to, A, 1), Ok(Some(0)));
    for (first, end) in [(0, 50), (50, 100), (100, 101), (101, 111)] {
        let e: Vec<(u64, &[u8])> = a[first..end].iter().map(|e| (e.0, &e.1[..])).collect();
        assert_eq!(append(&mut to, A, 1, first as u64, &e), Ok(first as u64));
    }
    let r = forked(&mut to, &fork(A, 111, "fork/b", 1));
    assert!(matches!(r, OwnerResp::Forked { len: 112, .. }), "{r:?}");
    let c = Control::ReadCursor {
        stream: "fork/b".into(),
        cursor: vec![],
        max_bytes: 64 << 20,
        times: false,
    };
    let mut each: Vec<(u64, usize)> = (to.read(&c).into_iter())
        .map(|x| {
            let b = Batch::parse(x).unwrap();
            (b.id.first_seq, b.try_events().unwrap().len())
        })
        .collect();
    each.sort();
    let counts: Vec<usize> = each.into_iter().map(|e| e.1).collect();
    // (25 of 10 KiB in 256 KiB, the large one alone, the rest, the fork event)
    assert_eq!(counts, [25, 25, 25, 25, 1, 10, 1]);
}

/// A node on this test's thread with A (two events) and B (`fork/q`, A's first, at epoch 1), whose
/// threads' reads are done when the test says.
struct Held {
    _dir: tempfile::TempDir,
    n: Node,
    to: To,
    t: usize,
    jobs: std::sync::mpsc::Receiver<(Job, crate::seg::Segs, crate::wal::Store)>,
}

const Q: &str = "fork/q";

impl Held {
    fn new(with: impl Fn(&mut NodeConfig)) -> Held {
        let (_dir, mut n, mut to, t) = lone(with);
        let mut id = 0;
        let mut put = |n: &mut Node, r: OwnerReq, tail: Bytes| {
            id += 1;
            n.frame(t, Frame::new(Kind::Owner, id, encode_owner(&r, &tail)));
            until("it is answered", || {
                n.turn().unwrap();
                n.inflight == 0 && n.parked.is_empty() && n.conns[&t].wire.queued == 0
            });
            assert_eq!(to.answer(id).unwrap().kind, Kind::Owner);
        };
        for (s, n_) in [(A, 2), (Q, 1)] {
            let claim = OwnerReq::Claim {
                stream: s.into(),
                epoch: 1,
            };
            put(&mut n, claim, Bytes::new());
            for k in 0..n_ {
                let r = OwnerReq::Append {
                    stream: s.into(),
                    epoch: 1,
                    expect: Some(k),
                    ckpt: false,
                    told: false,
                };
                let p = format!("a{k}");
                let b = Batch::encode(&log(s, OWNER, 1), k, &[(k + 1, p.as_bytes())]).unwrap();
                put(&mut n, r, b);
            }
        }
        let (tx, jobs) = std::sync::mpsc::channel();
        n.jobs[0] = Jobs::new();
        let taker = n.jobs[0].taker();
        std::thread::spawn(move || while taker.take(|j| drop(tx.send(j))) {});
        Held {
            _dir,
            n,
            to,
            t,
            jobs,
        }
    }

    /// The next read a thread is given, not done.
    fn job(&mut self) -> Job {
        let mut job = None;
        until("a thread has a read", || {
            self.n.turn().unwrap();
            job = self.jobs.try_recv().ok();
            job.is_some()
        });
        self.n.away -= 1;
        job.unwrap().0
    }

    fn done(&mut self, j: Job) {
        let got = (j.run)(&self.n.core.segs.clone(), &self.n.core.wal.store.clone());
        self.n.got(j.who, j.by, got);
    }

    /// A turn, every read it gave done.
    fn turn(&mut self) {
        self.n.turn().unwrap();
        while let Ok((j, ..)) = self.jobs.try_recv() {
            self.n.away -= 1;
            self.done(j);
        }
    }

    /// Fork `r` asked on connection `t` as request `id`, till it waits (behind a fork that runs).
    fn queue(&mut self, t: usize, id: u64, r: OwnerReq) {
        self.n
            .frame(t, Frame::new(Kind::Owner, id, encode_owner(&r, &[])));
        // (past its barrier)
        for _ in 0..30 {
            self.turn();
        }
    }

    fn answer(&mut self, id: u64) -> Said {
        let t = self.t;
        until("it is answered", || {
            self.turn();
            let n = &self.n;
            (n.forks.running() == 0 || n.parked.is_empty()) && n.conns[&t].wire.queued == 0
        });
        said(self.to.answer(id))
    }

    /// Another client's connection.
    fn other(&mut self) -> (To, usize) {
        let mut to = To::bare(self.n.cfg.listen_tcp.unwrap());
        let h = serde_json::json!({ "token": "own", "protocol": PEER_PROTOCOL });
        let id = to.put(Kind::Hello, h.to_string().as_bytes()).unwrap();
        let had: Vec<usize> = self.n.conns.keys().copied().collect();
        let new = |n: &Node| {
            let mut c = n.conns.iter().filter(|(t, _)| !had.contains(t));
            c.find(|(_, c)| matches!(c.end, End::Client))
                .map(|(t, _)| *t)
        };
        until("it is greeted", || {
            self.n.turn().unwrap();
            new(&self.n).is_some()
        });
        to.answer(id).unwrap();
        let t = new(&self.n).unwrap();
        (to, t)
    }
}

/// Why: forks of one stream wait for the one that runs, and then run: one that ends at once
/// (past A's end) leaves the next to run, not to wait for a fork that never comes.
#[test]
fn a_fork_waiting_behind_one_that_ends_at_once_runs() {
    let mut h = Held::new(|_| {});
    h.n.fork((h.t, 50), (A.into(), 2, Q.into(), 5));
    let j = h.job();
    let t = h.t;
    h.queue(t, 51, fork(A, 9, Q, 6));
    h.queue(t, 52, fork(A, 2, Q, 7));
    h.done(j);
    assert!(matches!(
        h.answer(50),
        Said::Owner(OwnerResp::Forked { whole: false, .. })
    ));
    let r = h.answer(51);
    assert!(
        matches!(
            r,
            Said::Owner(OwnerResp::Refused {
                code: OwnerCode::BeyondEnd,
                ..
            })
        ),
        "{r:?}"
    );
    let r = h.answer(52);
    assert!(
        matches!(r, Said::Owner(OwnerResp::Forked { whole: true, .. })),
        "{r:?}"
    );
}

/// Why: a fork that waits behind another is a request that waits: its client's to answer for
/// (counted as it holds the node), told it is not known once its time is up, and dropped with its
/// connection, which does not claim the stream (fencing its owner) for a client that went.
#[test]
fn a_fork_waiting_behind_another_is_a_parked_request() {
    let mut h = Held::new(|_| {});
    let t = h.t;
    h.n.fork((t, 50), (A.into(), 2, Q.into(), 5));
    let j = h.job();
    h.queue(t, 51, fork(A, 2, Q, 6));
    assert_eq!(h.n.conns[&t].waits, 1, "its client's request");
    let now = h.n.now;
    h.n.parked.values_mut().for_each(|p| p.until = now);
    let r = h.answer(51);
    let cut = matches!(&r, Said::Owner(OwnerResp::Refused { code: OwnerCode::Unknown, why, .. }) if why == CUT);
    assert!(cut, "{r:?}");
    h.n.got(j.who, j.by, Err(anyhow::anyhow!("its index does not read")));
    assert!(matches!(h.answer(50), Said::Error(_)));
}

/// Why: a fork that waits behind another goes with its connection: it does not claim the stream
/// (fencing its owner) for a client that went.
#[test]
fn a_fork_waiting_for_a_client_that_went_never_runs() {
    let mut h = Held::new(|_| {});
    let t = h.t;
    h.n.fork((t, 50), (A.into(), 2, Q.into(), 5));
    let j = h.job();
    // the fork before it fails, and B is left to its owner
    let (other, t2) = h.other();
    h.queue(t2, 61, fork(A, 2, Q, 8));
    drop(other);
    h.n.close(t2, "gone");
    h.n.got(j.who, j.by, Err(anyhow::anyhow!("its index does not read")));
    assert!(matches!(h.answer(50), Said::Error(_)));
    for _ in 0..20 {
        h.turn();
    }
    let own =
        h.n.core
            .table
            .get(Q)
            .and_then(|s| s.own.as_deref())
            .map(|o| o.epoch);
    assert_eq!(own, Some(1), "a fork of a client that went took B over");
}

/// Why: a fork that waited is checked again as it runs, as a request is: its key may read the
/// stream forked from no more, or write the stream forked to no more (its writes are refused as
/// any client's), and the log may have no room.
#[test]
fn a_fork_that_waited_is_checked_again_as_it_runs() {
    let token = |read, write| TokenConfig {
        token: "scoped".into(),
        prefixes: vec!["fork".into()],
        read,
        write,
        append_bytes_per_s: None,
    };
    let mut h = Held::new(|c| c.tokens = vec![token(true, true)]);
    let t = h.t;
    h.n.conns.get_mut(&t).unwrap().end = End::Scoped(0);
    for (id, refused) in [
        (51, "forbidden"),
        (53, "forbidden"),
        (52, "the log is full"),
    ] {
        h.n.fork((t, 50), (A.into(), 2, Q.into(), 5));
        let j = h.job();
        h.queue(t, id, fork(A, 2, Q, 6));
        if id == 51 || id == 53 {
            let mut c = (*h.n.cfg).clone();
            c.tokens = vec![token(id == 53, id == 51)];
            h.n.cfg = Arc::new(c);
        }
        h.n.got(j.who, j.by, Err(anyhow::anyhow!("its index does not read")));
        // (the log full as it runs, in the same turn)
        if id == 52 {
            h.n.room(LIST);
            h.n.wake_parked().unwrap();
        }
        assert!(matches!(h.answer(50), Said::Error(_)));
        let r = h.answer(id);
        let says = match &r {
            Said::Error(e) => e.contains(refused),
            Said::Owner(OwnerResp::Refused { why, .. }) => why.contains(refused),
            _ => false,
        };
        assert!(says, "{id}: {r:?}");
        let mut c = (*h.n.cfg).clone();
        c.tokens = vec![token(true, true)];
        h.n.cfg = Arc::new(c);
        h.n.room(LIST + 1);
    }
}

/// Why: a fork whose client went goes on (a request is served whole), and what it writes is still
/// its client's, under its token's rate.
#[test]
fn a_fork_whose_client_went_writes_under_its_rate() {
    let mut h = Held::new(|c| {
        c.tokens = vec![TokenConfig {
            token: "scoped".into(),
            prefixes: vec!["fork".into()],
            read: true,
            write: true,
            append_bytes_per_s: Some(1 << 10),
        }]
    });
    let t = h.t;
    h.n.conns.get_mut(&t).unwrap().end = End::Scoped(0);
    h.n.fork((t, 50), (A.into(), 2, "fork/r".into(), 5));
    h.n.close(t, "gone");
    let waited = |n: &Node| n.count.rated.get(&Payer::Token(0)).map_or(0, |c| c[0]);
    let before = waited(&h.n);
    until(
        "a copy of the fork waits its turn under the token's rate",
        || {
            h.turn();
            waited(&h.n) > before
        },
    );
}

/// Why: a running fork's key that may write the stream forked to no more stops it at its next
/// read, as a client's append would be refused: it writes nothing more there.
#[test]
fn a_running_fork_whose_key_may_write_its_stream_no_more_is_stopped() {
    let token = |write| TokenConfig {
        token: "scoped".into(),
        prefixes: vec!["fork".into()],
        read: true,
        write,
        append_bytes_per_s: None,
    };
    let mut h = Held::new(|c| c.tokens = vec![token(true)]);
    let t = h.t;
    h.n.conns.get_mut(&t).unwrap().end = End::Scoped(0);
    h.n.fork((t, 50), (A.into(), 2, Q.into(), 5));
    let j = h.job();
    let mut c = (*h.n.cfg).clone();
    c.tokens = vec![token(false)];
    h.n.cfg = Arc::new(c);
    h.done(j);
    let r = h.answer(50);
    assert!(
        matches!(&r, Said::Error(e) if e.contains("forbidden")),
        "{r:?}"
    );
}
