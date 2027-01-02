//! A tenant moved between two cells' logs, on real files, against a cell that it never left: the
//! same clients' ops, and every one must come to the same, and be read the same.
use super::*;
use crate::op::{self, Kind};
use crate::seg::{self, SnapHead};
use crate::table::Refusal;
use crate::table::model_table::{Do, STREAMS, encode_at, step, time};
use crate::wal::Wal;
use bytes::Bytes;
use leader0_wire::proto::{Batch, LogId};
use proptest::prelude::*;
use raft::eraftpb::{ConfState, Entry};
use std::sync::Arc;

const SRC: [u64; 3] = [70, 71, 72];

/// A group and a stream, and its position with when it was committed.
type Told<'a> = (&'a (String, String), (&'a Kept, u64));

/// A cell of one node, its loop done by hand.
struct Cell {
    dir: tempfile::TempDir,
    wal: Wal,
    segs: Segs,
    t: Table,
    idx: u64,
    /// What the time goes by: one for all the cells of a test.
    now: u64,
    cut_at: u64,
    oldest: u64,
    /// What its feeds were shown.
    shown: Vec<(u32, Rec)>,
}

impl Cell {
    fn new() -> Cell {
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config {
            segment_size: 1 << 20,
            spares: 0,
            ..leader0_storage::Config::new(dir.path().join("log"))
        };
        let wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let (segs, t) = (Segs::default(), Table::new(1));
        Cell {
            dir,
            wal,
            segs,
            t,
            idx: 0,
            now: 0,
            cut_at: 0,
            oldest: 0,
            shown: vec![],
        }
    }

    /// Entry `b`, of one op.
    fn entry(&mut self, b: Vec<u8>) -> Done {
        self.idx += 1;
        let (b, mut done): (Bytes, _) = (b.into(), None);
        let e = Entry {
            index: self.idx,
            term: 1,
            data: b.clone(),
            ..Entry::default()
        };
        self.wal.write(&[e], None, 0, false).unwrap();
        let each = |_: &Table, _: &Op, _, d| done = Some(d);
        let shown = &mut self.shown;
        let mut show = |at, r: &Rec| shown.push((at, *r));
        seg::apply(&mut self.t, self.idx, &b, &mut show, each).unwrap();
        done.unwrap()
    }

    fn put(&mut self, kind: Kind, body: &[u8]) -> Result<Mark, Why> {
        let mut b = time(self.now).to_le_bytes().to_vec();
        op::put(&mut b, kind, 0, 0, &[body]);
        match self.entry(b) {
            Done::Moved(m) => m.map(|m| *m),
            d => panic!("{d:?}"),
        }
    }

    fn step(&mut self, token: u64, step: Step) -> Result<Mark, Why> {
        self.put(
            Kind::Move,
            &serde_json::to_vec(&a_move(token, step)).unwrap(),
        )
    }

    fn client(&mut self, d: &Do) -> Option<Done> {
        if let Do::Cut = d {
            self.cut(false);
            return None;
        }
        let t = &self.t;
        let len = |s: usize| (t.get(STREAMS[s]).and_then(|s| s.own.as_ref())).map_or(0, |o| o.len);
        let b = encode_at(d, len, (self.idx + 1, self.now), &mut self.oldest);
        Some(self.entry(b))
    }

    /// Reader `g` has read a stream so far.
    fn commit(&mut self, (g, s, n): (u8, usize, u64)) -> Done {
        let c = vec![("w".to_string(), 1u64, n)];
        let b = serde_json::to_vec(&(format!("g{g}"), STREAMS[s], 0u64, c)).unwrap();
        let mut o = time(self.now).to_le_bytes().to_vec();
        op::put(&mut o, Kind::Commit, 0, 0, &[&b]);
        self.entry(o)
    }

    /// Its log lets go of all before entry `to`.
    fn drop_to(&mut self, to: u64) {
        self.oldest = self.oldest.max(to);
        let gone = (self.oldest, serde_json::json!({"halved": 0, "most": {}}));
        let mut o = 9u64.to_le_bytes().to_vec();
        op::put(
            &mut o,
            Kind::Drop,
            0,
            0,
            &[&serde_json::to_vec(&gone).unwrap()],
        );
        assert_eq!(self.entry(o), Done::Committed);
    }

    /// It takes what the fenced `from` has, and opens.
    fn opens(&mut self, from: &Cell, token: u64) {
        while copy(from, self, token, 1).is_some() {}
        for p in pages(from) {
            self.step(token, Step::Rows(p)).unwrap();
        }
        self.step(token, Step::Open).unwrap();
    }

    fn positions(&self) -> Vec<Told<'_>> {
        let all = self.t.positions(None);
        all.map(|(k, p)| (k, (&p.0, p.2))).collect()
    }

    /// Its segment ends, its files are made; and it may start again from them.
    fn cut(&mut self, again: bool) {
        if self.cut_at == self.idx {
            return;
        }
        self.cut_at = self.idx;
        let f = Arc::new(self.t.cut());
        self.segs.sealing(f.clone());
        let h = SnapHead {
            seg: f.seg,
            upto: self.idx,
            term: 1,
            ..SnapHead::default()
        };
        let made = seg::seal(self.dir.path(), (&self.wal.store, &self.segs), &h, &|_| {
            true
        })
        .unwrap();
        self.segs.sealed(made);
        self.wal.drop_to(self.oldest).unwrap();
        self.segs.drop_to(self.oldest).unwrap();
        let (h, t) = seg::load(&seg::name(self.dir.path(), "snap", f.seg)).unwrap();
        assert_eq!(t.marks.all(), self.t.marks.all());
        for s in &self.t.streams {
            assert_eq!(Row::of(&t, t.get(&s.name).unwrap()), Row::of(&self.t, s));
            assert_eq!(t.get(&s.name).unwrap().from, s.from);
        }
        assert_eq!(t.gaps(u64::MAX), self.t.gaps(u64::MAX));
        assert!(t.positions(None).eq(self.t.positions(None)));
        if again {
            self.t = t;
            self.segs = Segs::open(self.dir.path(), &h, self.t.left.oldest).unwrap();
        }
    }

    /// Every batch of a stream that readers see, in their order.
    fn batches(&self, s: &str) -> Vec<(u64, Bytes)> {
        let v = View::past(&self.t, s, 0);
        self.bytes(s, &v.map_or(vec![], |v| v.rest(&self.segs).unwrap().0))
    }

    /// Those that wait at a gap.
    fn waits(&self, s: &str) -> Vec<(u64, Bytes)> {
        let logs = self.t.get(s).into_iter().flat_map(|s| &s.logs);
        let recs: Vec<Rec> = logs.flat_map(|l| l.held.values().copied()).collect();
        let mut all = self.bytes(s, &recs);
        all.sort_unstable();
        all
    }

    fn bytes(&self, s: &str, recs: &[Rec]) -> Vec<(u64, Bytes)> {
        let at = Place {
            stream: s,
            segs: &self.segs,
            store: &self.wal.store,
        };
        let mut read = Batches::new(at);
        let of = |r: &Rec| {
            let b = read.get(r).unwrap().unwrap();
            assert_eq!(op::ident(&b), r.ident);
            (r.accept_ms, b)
        };
        recs.iter().map(of).collect()
    }

    /// What the reader of a stream gets, from its start.
    fn read(&self, s: &str) -> Vec<(u32, u64, u64)> {
        let v = View::of(&self.t, s, |l| (l.start, l.next));
        let recs = v.map_or(vec![], |v| v.records(&self.segs).unwrap().0);
        let of = |r: &Rec| (r.count, r.first, r.ident);
        recs.iter().map(of).collect()
    }
}

fn a_move(token: u64, step: Step) -> Move {
    Move {
        tenant: "t".into(),
        prefixes: vec!["b/".into(), "a".into()],
        token,
        step,
    }
}

/// What happens while a tenant is copied.
#[derive(Clone, Debug)]
enum Mover {
    Client(Do),
    Commit((u8, usize, u64)),
    /// Copies a page of about this many bytes.
    Copy(usize),
    /// Reads one, and it is on its way for long.
    Slow(usize),
    /// The last import comes again.
    Twice,
    /// The run dies, and another goes on.
    Again,
    /// The target's segment ends; and it may start again.
    Cut(bool),
    /// The source's.
    CutSource(bool),
}

fn mover() -> impl Strategy<Value = Mover> {
    prop_oneof![
        16 => step().prop_map(Mover::Client),
        1 => (0u8..2, 0usize..2, 0u64..9).prop_map(Mover::Commit),
        6 => (1usize..600).prop_map(Mover::Copy),
        1 => (1usize..600).prop_map(Mover::Slow),
        2 => Just(Mover::Twice),
        2 => Just(Mover::Again),
        2 => any::<bool>().prop_map(Mover::Cut),
        2 => any::<bool>().prop_map(Mover::CutSource),
    ]
}

/// How a run ends.
#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    Moves,
    /// It is given up: before the fence, before the close, after it.
    Copied,
    Fenced,
    Closed,
}

fn page(from: &Cell, to: &Cell, token: u64, most: usize) -> Option<Vec<u8>> {
    let of = |s: &&str| Pull::of(&from.t, s, to.t.get(s).map_or((0, 0), |s| s.from));
    let all: Vec<_> = STREAMS.iter().filter_map(of).collect();
    let mut b = import_head(token, "t");
    b.extend(pull(&all, &from.segs, &from.wal.store, most).unwrap());
    (!all.is_empty()).then_some(b)
}

fn copy(from: &Cell, to: &mut Cell, token: u64, most: usize) -> Option<Vec<u8>> {
    let b = page(from, to, token, most)?;
    to.put(Kind::Import, &b).unwrap();
    Some(b)
}

/// A batch taken last is known at once, any other by the index: they say one thing.
fn plain(d: Option<Done>) -> Option<Done> {
    d.map(|d| match d {
        Done::Duplicate => Done::Taken,
        d => d,
    })
}

/// The cells, the one that stayed, and all that it ever showed of a stream and did not delete.
struct All {
    cells: [Cell; 3],
    stay: Cell,
    all: [Vec<(u64, Bytes)>; 2],
    home: usize,
    dropped: bool,
}

impl All {
    fn tick(&mut self) {
        let all = self.cells.iter_mut().chain([&mut self.stay]);
        // (by what `time` never goes back: `what_is_copied_is_no_younger...` has clocks that differ)
        all.for_each(|c| c.now += 7);
    }

    /// A client's op, at the cell the tenant is at.
    fn client(&mut self, d: &Do) -> Result<(), TestCaseError> {
        self.dropped |= matches!(d, Do::Drop { .. } | Do::Stored { .. });
        self.tick();
        let c = &mut self.cells[self.home];
        let was = (c.shown.len(), self.stay.shown.len());
        let got = plain(c.client(d));
        prop_assert_eq!(got, plain(self.stay.client(d)), "{:?}", d);
        for (s, all) in STREAMS.iter().zip(&mut self.all) {
            let of = |(at, _): &&(u32, Rec)| self.stay.t.streams[*at as usize].name.as_ref() == *s;
            let new = self.stay.shown[was.1..].iter().filter(of);
            let new: Vec<Rec> = new.map(|x| x.1).collect();
            all.extend(self.stay.bytes(s, &new));
            let floor = self.stay.t.get(s).map_or(0, |s| s.floor);
            all.retain(|b| Head::of(&b.1).unwrap().epoch >= floor);
        }
        if !self.dropped {
            let new = |c: &Cell, was| -> Vec<_> {
                c.shown[was..]
                    .iter()
                    .map(|x| (x.1.first, x.1.ident))
                    .collect()
            };
            prop_assert_eq!(
                new(&self.cells[self.home], was.0),
                new(&self.stay, was.1),
                "{:?}",
                d
            );
        }
        Ok(())
    }

    fn commit(&mut self, c: (u8, usize, u64)) {
        self.tick();
        for x in [&mut self.cells[self.home], &mut self.stay] {
            assert_eq!(x.commit(c), Done::Committed);
        }
    }

    /// The cell with the tenant is read as the one that stayed. (What retention took there may be
    /// here still, if it was copied before.)
    fn same(&self) -> Result<(), TestCaseError> {
        let (cell, stay) = (&self.cells[self.home], &self.stay);
        prop_assert_eq!(cell.positions(), stay.positions());
        if !self.dropped {
            prop_assert_eq!(cell.t.gaps(u64::MAX), stay.t.gaps(u64::MAX));
        }
        for s in STREAMS {
            prop_assert_eq!(cell.waits(s), stay.waits(s), "{}", s);
            let (got, want) = (cell.batches(s), stay.batches(s));
            prop_assert!(got.ends_with(&want), "{}: {:?}, not {:?}", s, got, want);
            // (in one order, and none missing of a writer's log from the first that is there on)
            let all = &self.all[STREAMS.iter().position(|x| *x == s).unwrap()];
            let mut left = all.iter();
            prop_assert!(
                got.iter().all(|b| left.any(|x| x == b)),
                "{}: {:?} of {:?}",
                s,
                got,
                all
            );
            for (_, b) in &got {
                let h = Head::of(b).unwrap();
                let of = |all: &[(u64, Bytes)]| -> Vec<Bytes> {
                    let same = |b: &&Bytes| {
                        let x = Head::of(b).unwrap();
                        (x.writer, x.epoch) == (h.writer, h.epoch)
                    };
                    all.iter().map(|b| &b.1).filter(same).cloned().collect()
                };
                let whole = of(all).ends_with(&of(&got));
                prop_assert!(whole, "{}: {:?} of {:?}", s, got, all);
            }
            let row = |c: &Cell| {
                let mut r = c.t.get(s).and_then(|s| Row::of(&c.t, s));
                if let Some(r) = &mut r {
                    r.newest = (0, 0);
                    r.logs
                        .sort_by(|a, b| (&a.writer, a.epoch).cmp(&(&b.writer, b.epoch)));
                }
                r
            };
            let (mut a, b) = (row(cell), row(stay));
            if !self.dropped {
                prop_assert_eq!(got.len(), want.len());
                prop_assert_eq!(cell.read(s), stay.read(s));
            } else if let (Some(a), Some(b)) = (&mut a, &b) {
                // (a log that retention emptied goes when its writer starts another)
                let has = |l: &RowLog| {
                    b.logs
                        .iter()
                        .any(|x| (&x.writer, x.epoch) == (&l.writer, l.epoch))
                };
                a.logs.retain(has);
            }
            prop_assert_eq!(a, b);
        }
        Ok(())
    }
}

fn two(cells: &mut [Cell; 3], a: usize, b: usize) -> (&mut Cell, &mut Cell) {
    let [a, b] = cells.get_disjoint_mut([a, b]).unwrap();
    (a, b)
}

type Round = (Vec<Mover>, usize, End);

fn round() -> impl Strategy<Value = Round> {
    let end = prop_oneof![
        3 => Just(End::Moves), 1 => Just(End::Copied), 1 => Just(End::Fenced), 1 => Just(End::Closed),
    ];
    (prop::collection::vec(mover(), 1..40), 1usize..3, end)
}

proptest! {
    /// Why: a tenant's clients are not told that it moved. Whatever they did and do, whatever was
    /// deleted, taken over, held at a gap or dropped by retention on the way, however often the
    /// mover died and whichever moves were given up, the cell that has it answers and is read as
    /// if it had stayed in the first.
    #[test]
    fn a_tenant_that_moves_is_the_one_that_stayed(
        rounds in prop::collection::vec(round(), 1..5),
        after in prop::collection::vec(step(), 1..12),
    ) {
        let mut x = All {
            cells: std::array::from_fn(|_| Cell::new()),
            stay: Cell::new(),
            all: Default::default(),
            home: 0,
            dropped: false,
        };
        let (mut token, mut born) = (0, 0);
        for (round, (steps, by, end)) in rounds.into_iter().enumerate() {
            token += 1;
            let (first, home, new) = (token, x.home, (x.home + by) % 3);
            let src = (SRC[home], born);
            let begun = x.cells[new].step(token, Step::Hold { src }).unwrap();
            let imports = matches!(begun.phase, Phase::Import { .. });
            prop_assert!(imports);
            let (mut last, mut slow) = (None, None);
            for s in steps {
                let (from, to) = two(&mut x.cells, home, new);
                match s {
                    // (retention and the archive go by places in the log, which are other ones once a move had entries there)
                    Mover::Client(Do::Drop { .. } | Do::Stored { .. }) if round > 0 => {}
                    Mover::Client(d) => {
                        if let Do::Append { .. } | Do::Claim { .. } | Do::Delete { .. } = d {
                            prop_assert_eq!(to.client(&d), Some(Done::Refused(Refusal::Moving)));
                        }
                        x.client(&d)?;
                    }
                    Mover::Commit(c) => {
                        prop_assert_eq!(to.commit(c), Done::Refused(Refusal::Moving));
                        x.commit(c);
                    }
                    Mover::Copy(most) => last = copy(from, to, token, most).or(last),
                    Mover::Slow(most) => slow = page(from, to, token, most).or(slow),
                    Mover::Twice => if let Some(b) = &last {
                        let was = STREAMS.map(|s| (to.batches(s), to.waits(s)));
                        let _ = to.put(Kind::Import, b);
                        prop_assert_eq!(STREAMS.map(|s| (to.batches(s), to.waits(s))), was);
                    },
                    Mover::Again => {
                        token += 1;
                        to.step(token, Step::Hold { src }).unwrap();
                    }
                    Mover::Cut(again) => to.cut(again),
                    Mover::CutSource(again) => from.cut(again),
                }
            }
            if end == End::Copied {
                token = gives_up(&mut x, new, src, token)?;
                continue;
            }
            let (from, to) = two(&mut x.cells, home, new);
            from.step(token, Step::Fence).unwrap();
            for s in 0..STREAMS.len() {
                let d = Do::Append { s, w: 0, epoch: 9, first: 0, n: 1, salt: 1 };
                prop_assert_eq!(from.client(&d), Some(Done::Refused(Refusal::Moving)));
                prop_assert_eq!(from.commit((0, s, 1)), Done::Refused(Refusal::Moving));
            }
            // (rows whose batches are not all here are refused)
            let pages = pages(from);
            let newest = |c: &Cell, s| c.t.get(s).map_or((0, 0), newest);
            let behind = pages[0].rows.iter().any(|r| to.t.get(&r.name).map_or((0, 0), |s| s.from) < newest(from, &r.name));
            if behind {
                prop_assert_eq!(to.step(token, Step::Rows(pages[0].clone())), Err(Why::Behind));
            }
            while copy(from, to, token, 200).is_some() {}
            prop_assert_eq!(to.step(token, Step::Rows(pages[1].clone())), Err(Why::Behind));
            for p in pages {
                prop_assert_eq!(to.step(token, Step::Open), Err(Why::Phase));
                let got = to.step(token, Step::Rows(p.clone()));
                prop_assert!(got.is_ok(), "{:?}", got);
                prop_assert_eq!(to.step(token, Step::Rows(p)), got);
                // (what was read before a delete, say: the row has said all)
                if let Some(b) = &slow {
                    prop_assert!(to.put(Kind::Import, b).is_err());
                }
            }
            if end == End::Fenced {
                token = gives_up(&mut x, new, src, token)?;
                continue;
            }
            from.step(token, Step::Close).unwrap();
            if end == End::Closed {
                token = gives_up(&mut x, new, src, token)?;
                continue;
            }
            if first < token {
                prop_assert_eq!(to.step(first, Step::Open), Err(Why::Older));
            }
            let open = to.step(token, Step::Open).unwrap();
            prop_assert_eq!(open.phase, Phase::Serves { born: token });
            // the hold and the fence again, late
            prop_assert_eq!(to.step(token, Step::Hold { src }).unwrap().phase, Phase::Serves { born: token });
            prop_assert_eq!(from.step(token, Step::Fence).unwrap().phase, Phase::Closed { born });
            born = token;
            token += 1;
            from.step(token, Step::Retire).unwrap();
            prop_assert!(STREAMS.iter().all(|s| from.batches(s).is_empty()));
            x.home = new;
            x.same()?;
        }
        for d in after.iter().filter(|d| !matches!(d, Do::Drop { .. } | Do::Stored { .. })) {
            x.client(d)?;
            x.same()?;
        }
    }
}

/// The source serves again, once the target can not open.
fn gives_up(x: &mut All, new: usize, src: Src, token: u64) -> Result<u64, TestCaseError> {
    let (from, to) = two(&mut x.cells, x.home, new);
    let token = token + 1;
    let closed = matches!(
        from.t.marks.all().get("t").map(|m| &m.phase),
        Some(Phase::Closed { .. })
    );
    let lifted = from.step(token, Step::Lift { sure: false });
    prop_assert_eq!(lifted.is_err(), closed);
    if closed {
        to.step(token, Step::Hold { src }).unwrap();
        prop_assert!(to.step(token - 1, Step::Open).is_err());
        from.step(token, Step::Lift { sure: true }).unwrap();
    }
    // (or the mover dies first, and the copy stays till a move there begins)
    if token.is_multiple_of(2) {
        to.step(token, Step::Retire).unwrap();
        prop_assert!(STREAMS.iter().all(|s| to.batches(s).is_empty()));
    }
    x.same()?;
    Ok(token)
}

/// The rows of a fenced cell, a name a page.
fn pages(c: &Cell) -> [Page; 2] {
    let mut names = STREAMS;
    names.sort_unstable();
    let page = |after: &str, upto: Option<&str>, s: &str| Page {
        after: after.into(),
        upto: upto.map(Into::into),
        rows: c
            .t
            .get(s)
            .and_then(|s| Row::of(&c.t, s))
            .into_iter()
            .collect(),
        positions: (c.t.positions(None))
            .filter(|(k, _)| k.1 == s)
            .map(|(k, p)| (k.clone(), (p.0.clone(), p.2)))
            .collect(),
        ..Page::of(&c.t)
    };
    [
        page("", Some(names[0]), names[0]),
        page(names[0], None, names[1]),
    ]
}

/// Why: what is late, or not from a run of ours, is in the log all the same, and every node goes
/// by it at each start.
#[test]
fn what_no_run_sends_in_its_turn_changes_nothing() {
    let mut c = Cell::new();
    let l = |s: &str| LogId {
        stream: s.into(),
        writer: "w".into(),
        epoch: 1,
    };
    let of = |s: &str| Batch::encode(&l(s), 0, &[(0, b"x")]).unwrap();
    let import = |s: &str, from: u64, b: &Bytes| {
        let from = (from, 0);
        let mut o = import_head(1, "t");
        let recs = [(false, 1, op::ident(b), &b[..])];
        put_chunk(&mut o, (s, from, (9, 0), false), recs.into_iter());
        o
    };
    let good = import(STREAMS[0], 0, &of(STREAMS[0]));
    assert_eq!(c.put(Kind::Import, &good), Err(Why::Phase));
    assert_eq!(c.put(Kind::Move, b"{"), Err(Why::Malformed));
    assert_eq!(c.put(Kind::Import, b"{"), Err(Why::Malformed));
    c.step(1, Step::Hold { src: (7, 0) }).unwrap();
    let was = c.t.marks.clone();
    let refused = [
        // (a batch of another stream than its chunk's, a stream of another tenant's, a hole)
        (import(STREAMS[0], 0, &of(STREAMS[1])), Why::Malformed),
        (import("c", 0, &of("c")), Why::Malformed),
        (import(STREAMS[0], 3, &of(STREAMS[0])), Why::Behind),
    ];
    for (b, why) in refused {
        assert_eq!(c.put(Kind::Import, &b), Err(why));
    }
    assert!(c.t.marks == was && !c.t.has(&["b/".into(), "a".into(), "c".into()]));
    // (nor are another run's suspensions this copy's)
    assert!(c.step(2, Step::Held(vec![])).is_err());
    c.put(Kind::Import, &good).unwrap();
    c.step(1, Step::Rows(Page::default())).unwrap();
    // (an open that comes twice opens nothing else, and an import is late)
    let open = c.step(1, Step::Open).unwrap();
    assert_eq!(c.step(1, Step::Open), Ok(open));
    assert_eq!(c.put(Kind::Import, &good), Err(Why::Phase));
    assert_eq!(c.step(2, Step::Open), Err(Why::Phase));
    // (what was written since the copy, with no fence before the close, or another run's, would be
    // in neither cell: rules `fence`, `fence_token`)
    assert_eq!(c.step(1, Step::Close), Err(Why::Phase));
    // (nor is what is served, or may be yet, taken away: no run asks for that)
    assert_eq!(c.step(2, Step::Retire), Err(Why::Phase));
    c.step(2, Step::Fence).unwrap();
    assert_eq!(c.step(2, Step::Retire), Err(Why::Phase));
    assert_eq!(c.step(3, Step::Close), Err(Why::Phase));
    c.step(2, Step::Close).unwrap();
}

/// Why: a thread reads what is copied after the loop has said which it is, and retention may take
/// it in between. Sent as if that were all, the target would step over the rest.
#[test]
fn a_page_whose_batches_are_gone_is_empty() {
    let mut c = Cell::new();
    let l = LogId {
        stream: STREAMS[0].into(),
        writer: "w".into(),
        epoch: 1,
    };
    for n in 0..2 {
        let b = Batch::encode(&l, n, &[(0, b"x")]).unwrap();
        let mut o = 100_009u64.to_le_bytes().to_vec();
        op::put(&mut o, Kind::Append, 5, op::ident(&b), &[&b]);
        assert!(matches!(c.entry(o), Done::Stored(_)));
    }
    let p = Pull::of(&c.t, STREAMS[0], (0, 0)).unwrap();
    let read =
        |c: &Cell| super::pull(std::slice::from_ref(&p), &c.segs, &c.wal.store, 999).unwrap();
    assert_eq!(chunks(&read(&c), 0).unwrap()[0].recs.len(), 2);
    c.wal.store = Cell::new().wal.store.clone();
    assert!(read(&c).is_empty());
}

/// A client's batch in `stream`, of one event of 100 bytes.
fn append(c: &mut Cell, stream: &str, first: u64) -> Done {
    append_at(c, stream, first, 100_009)
}

fn append_at(c: &mut Cell, stream: &str, first: u64, ms: u64) -> Done {
    let l = LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&l, first, &[(0, &[7; 100])]).unwrap();
    let mut o = ms.to_le_bytes().to_vec();
    op::put(&mut o, Kind::Append, 5, op::ident(&b), &[&b]);
    c.entry(o)
}

/// A reader of group `g` is past the first batch of `stream`.
fn reads(c: &mut Cell, stream: &str) {
    let at = vec![("w".to_string(), 1u64, 1u64)];
    let b = serde_json::to_vec(&("g", stream, 0u64, at)).unwrap();
    let mut o = 100_009u64.to_le_bytes().to_vec();
    op::put(&mut o, Kind::Commit, 0, 0, &[&b]);
    assert_eq!(c.entry(o), Done::Committed);
}

/// Why: a cell has many tenants, and starts again from files made of the rows that a segment
/// touched. A step that took too few there brings a deleted copy back, one that took another
/// tenant's loses what was acknowledged to them.
#[test]
fn a_copy_that_is_deleted_goes_alone_and_stays_away() {
    const OTHER: &str = "c/x";
    let (mut from, mut to) = (Cell::new(), Cell::new());
    for s in STREAMS {
        append(&mut from, s, 0);
        append(&mut from, s, 1);
        reads(&mut from, s);
    }
    from.step(1, Step::Fence).unwrap();
    append(&mut to, OTHER, 0);
    reads(&mut to, OTHER);
    to.cut(true);
    let ends = [Step::Hold { src: (8, 0) }, Step::Retire];
    for (i, end) in ends.into_iter().enumerate() {
        let token = 2 * i as u64 + 1;
        to.step(token, Step::Hold { src: (7, 0) }).unwrap();
        while copy(&from, &mut to, token, 999).is_some() {}
        // (each in a segment of its own, so what it is done to is in the files alone)
        to.cut(true);
        for p in pages(&from) {
            to.step(token, Step::Rows(p)).unwrap();
        }
        to.cut(true);
        assert_eq!(STREAMS.map(|s| to.batches(s).len()), [2, 2]);
        assert_eq!(to.positions().len(), 3);
        append(&mut to, OTHER, i as u64 + 1);
        to.step(token + 1, end).unwrap();
        to.cut(true);
        assert!(STREAMS.iter().all(|s| to.batches(s).is_empty()));
        assert!(
            STREAMS
                .iter()
                .all(|s| to.t.get(s).and_then(|s| Row::of(&to.t, s)).is_none())
        );
        assert_eq!(to.batches(OTHER).len(), i + 2);
        let left: Vec<_> = to.positions().iter().map(|p| &*p.0.1).collect();
        assert_eq!(left, [OTHER]);
    }
}

/// Why: a run that died is run again. A copy of hours that began anew each time would never end;
/// and a hold that was late may not take back what came after it.
#[test]
fn a_hold_that_comes_again_keeps_the_copy() {
    let (mut from, mut to) = (Cell::new(), Cell::new());
    STREAMS.iter().for_each(|s| _ = append(&mut from, s, 0));
    from.step(1, Step::Fence).unwrap();
    let hold = Step::Hold { src: (7, 0) };
    to.step(1, hold.clone()).unwrap();
    while copy(&from, &mut to, 1, 999).is_some() {}
    let [first, _] = pages(&from);
    let was = to.step(1, Step::Rows(first)).unwrap();
    assert_eq!(to.step(1, hold.clone()), Ok(was));
    let anew = to.step(2, hold).unwrap().phase;
    let rows = String::new();
    let want = Phase::Import {
        src: (7, 0),
        rows,
        whole: false,
    };
    assert_eq!(anew, want);
    assert!(copy(&from, &mut to, 2, 999).is_none(), "it has all");
    assert_eq!(STREAMS.map(|s| to.batches(s).len()), [1, 1]);
    // (whose import it is that is refused, the mover is told: a later run's, or none's)
    let b = |token| import_head(token, "t");
    assert_eq!(to.put(Kind::Import, &b(1)), Err(Why::Older));
    assert_eq!(to.put(Kind::Import, &b(3)), Err(Why::Phase));
}

/// Why: a stream may have no batch and still be somebody's: its owner's claim, its deleted
/// epochs or a reader's position would be overwritten by a tenant that came there.
#[test]
fn a_name_that_has_only_an_owner_a_floor_or_a_reader_is_in_use() {
    let uses: [&dyn Fn(&mut Cell); 4] = [
        &|c| _ = append(c, STREAMS[0], 0),
        &|c| _ = c.client(&Do::Claim { s: 0, epoch: 1 }),
        &|c| {
            append(c, STREAMS[0], 0);
            c.client(&Do::Delete { s: 0, by: None });
            assert!(c.batches(STREAMS[0]).is_empty());
        },
        &|c| reads(c, STREAMS[0]),
    ];
    for (i, f) in uses.into_iter().enumerate() {
        let mut c = Cell::new();
        f(&mut c);
        let got = c.step(1, Step::Hold { src: (7, 0) });
        assert_eq!(got, Err(Why::InUse), "{i}");
    }
    let mut c = Cell::new();
    append(&mut c, "c/x", 0);
    c.step(1, Step::Hold { src: (7, 0) }).unwrap();
}

/// Why: a pull goes in one entry of the target's log, which has a most: a stream larger than that
/// could not be moved.
#[test]
fn a_pull_is_no_larger_than_asked_unless_one_batch_is() {
    let mut c = Cell::new();
    (0..7).for_each(|n| _ = append(&mut c, STREAMS[0], n));
    (0..2).for_each(|n| _ = append(&mut c, STREAMS[1], n));
    let one = c.batches(STREAMS[0])[0].1.len();
    let pages = |most| {
        let (mut at, mut out) = ([(0, 0); 2], vec![]);
        loop {
            let of = |i: usize| Pull::of(&c.t, STREAMS[i], at[i]);
            let all: Vec<_> = (0..2).filter_map(of).collect();
            if all.is_empty() {
                return out;
            }
            let b = pull(&all, &c.segs, &c.wal.store, most).unwrap();
            let got = chunks(&b, 0).unwrap();
            for c in &got {
                at[STREAMS.iter().position(|s| *s == c.stream).unwrap()] = c.to;
            }
            let of = |c: &Chunk| c.recs.iter().map(|r| r.batch.len()).collect::<Vec<_>>();
            let lens: Vec<_> = got.iter().flat_map(of).collect();
            assert!(out.len() < 20, "{out:?}");
            out.push(lens.len());
            assert!(lens.len() == 1 || lens.iter().sum::<usize>() <= most);
        }
    };
    assert_eq!(pages(1), [1; 9]);
    assert_eq!(pages(3 * one + one / 2), [3, 3, 3]);
    assert_eq!(pages(99 * one), [9]);
}

/// Why: a page that begins past what retention took since the one before has a hole before it. With
/// what the copy had, readers would step over it unseen (rule `anew`).
#[test]
fn a_page_past_what_retention_took_begins_the_copy_again() {
    let s = STREAMS[0];
    let mut c = Cell::new();
    c.step(1, Step::Hold { src: (7, 0) }).unwrap();
    let of = LogId {
        stream: s.into(),
        writer: "w".into(),
        epoch: 1,
    };
    for (first, (from, to, anew)) in [(0, ((0, 0), (5, 0), false)), (3, ((5, 0), (9, 0), true))] {
        let b = Batch::encode(&of, first, &[(first, b"x")]).unwrap();
        let mut o = import_head(1, "t");
        let recs = [(false, 1, op::ident(&b), &b[..])];
        put_chunk(&mut o, (s, from, to, anew), recs.into_iter());
        c.put(Kind::Import, &o).unwrap();
    }
    let has = c
        .batches(s)
        .into_iter()
        .map(|(_, b)| Batch::parse(b).unwrap());
    assert_eq!(has.map(|b| b.id.first_seq).collect::<Vec<_>>(), [3]);
}

/// Why: a stream that has nothing left still has its words in a pull. Many of them and then a batch
/// as large as an entry may be came to an import that no node takes, the same one each time.
#[test]
fn streams_that_have_nothing_left_leave_a_large_batch_its_room() {
    let mut c = Cell::new();
    let names: Vec<_> = (0..30).map(|i| format!("a/{i:02}")).collect();
    names.iter().for_each(|s| _ = append(&mut c, s, 0));
    c.oldest = c.idx + 1;
    let limits = serde_json::json!({"halved": 0, "most": {}});
    let mut o = 100_009u64.to_le_bytes().to_vec();
    let b = serde_json::to_vec(&(c.oldest, limits)).unwrap();
    op::put(&mut o, Kind::Drop, 0, 0, &[&b]);
    assert_eq!(c.entry(o), Done::Committed);
    append(&mut c, "a/zz", 0);
    c.cut(false);
    let most = c.batches("a/zz")[0].1.len();
    let mut left: Vec<_> = names.iter().map(|s| &**s).chain(["a/zz"]).collect();
    let mut last = 0;
    while !left.is_empty() {
        let all: Vec<_> = left
            .iter()
            .map(|s| Pull::of(&c.t, s, (0, 0)).unwrap())
            .collect();
        let b = pull(&all, &c.segs, &c.wal.store, most).unwrap();
        let got = chunks(&b, 0).unwrap();
        // (one more may come to it than goes in)
        let alone = got.len() == 1 || b.len() < most + 50;
        assert!(
            alone && !got.is_empty(),
            "{} of {} streams",
            b.len(),
            got.len()
        );
        last = got.iter().map(|c| c.recs.len()).sum();
        left.retain(|s| got.iter().all(|c| c.stream != *s));
    }
    assert_eq!(last, 1);
}

/// Why: a batch may be copied while it waits at a gap, and show before the next page is asked for.
/// Its entry was copied by then: a copy that went by that would never show it, or show it twice.
#[test]
fn a_batch_that_shows_after_it_was_copied_is_read_once_in_its_place() {
    let (s, mut from, mut to) = (STREAMS[0], Cell::new(), Cell::new());
    to.step(1, Step::Hold { src: (7, 0) }).unwrap();
    for n in [0, 3, 2] {
        append(&mut from, s, n);
    }
    while copy(&from, &mut to, 1, 999).is_some() {}
    assert_eq!((to.batches(s).len(), to.waits(s).len()), (1, 2));
    // (each of its segments is made without the other's)
    to.cut(true);
    for n in [1, 6, 4] {
        append(&mut from, s, n);
    }
    from.step(1, Step::Fence).unwrap();
    while copy(&from, &mut to, 1, 1).is_some() {}
    for p in pages(&from) {
        to.step(1, Step::Rows(p)).unwrap();
    }
    to.step(1, Step::Open).unwrap();
    // (those sent again are not counted again, and the one log waits for 5)
    assert_eq!((to.t.batches, to.t.gapped().count()), (3, 1));
    to.cut(true);
    append(&mut to, s, 5);
    let got: Vec<_> = to.read(s).iter().map(|r| r.1).collect();
    assert_eq!(got, (0..7).collect::<Vec<_>>());
}

/// Why: when what was copied is gone in the source, the target begins the stream anew, and what
/// waits at a gap with it: that is still there in the source, and was acknowledged.
#[test]
fn a_copy_that_begins_anew_has_what_waits_too() {
    let s = STREAMS[0];
    let (mut from, mut to) = (Cell::new(), Cell::new());
    to.step(1, Step::Hold { src: (7, 0) }).unwrap();
    append(&mut from, s, 0);
    append(&mut from, s, 2);
    while copy(&from, &mut to, 1, 999).is_some() {}
    // (the first goes, and another writer's shows)
    from.drop_to(2);
    let other = Do::Append {
        s: 0,
        w: 1,
        epoch: 1,
        first: 0,
        n: 1,
        salt: 0,
    };
    assert!(matches!(from.client(&other), Some(Done::Stored(_))));
    from.step(1, Step::Fence).unwrap();
    while copy(&from, &mut to, 1, 1).is_some() {}
    for p in pages(&from) {
        to.step(1, Step::Rows(p)).unwrap();
    }
    to.step(1, Step::Open).unwrap();
    assert_eq!((to.batches(s), to.waits(s).len()), (from.batches(s), 1));
    assert_eq!(append(&mut to, s, 1), Done::Stored(1));
}

/// Why: a row that names one writer's epoch twice has two logs where one is looked for (`Logs::at`): a node that
/// took the page and one that reads its snapshot could each find another.
#[test]
fn a_row_that_names_a_log_twice_is_refused() {
    let s = STREAMS[0];
    let (mut from, mut to) = (Cell::new(), Cell::new());
    to.step(1, Step::Hold { src: (7, 0) }).unwrap();
    append(&mut from, s, 0);
    while copy(&from, &mut to, 1, 999).is_some() {}
    from.step(1, Step::Fence).unwrap();
    let mut p = (pages(&from).into_iter())
        .find(|p| p.rows.iter().any(|r| r.name == s))
        .expect("a page of it");
    let r = p.rows.iter_mut().find(|r| r.name == s).unwrap();
    r.logs.push(r.logs[0].clone());
    assert!(matches!(to.step(1, Step::Rows(p)), Err(Why::Malformed)));
}

/// Why: what only waited in the target is no copy to begin anew: what comes again is counted once. And a
/// page that is sent twice, as its answer was lost, is passed over.
#[test]
fn what_only_waited_and_what_comes_twice_is_counted_once() {
    let s = STREAMS[0];
    let (mut from, mut to) = (Cell::new(), Cell::new());
    to.step(1, Step::Hold { src: (7, 0) }).unwrap();
    append(&mut from, s, 2);
    while copy(&from, &mut to, 1, 999).is_some() {}
    append(&mut from, s, 0);
    while let Some(b) = copy(&from, &mut to, 1, 999) {
        to.put(Kind::Import, &b).unwrap();
    }
    assert_eq!((to.batches(s).len(), to.waits(s).len()), (1, 1));
    assert_eq!(to.t.batches, 2);
}

/// Why: a page goes in one entry of the target's log, which has a most, and a thousand batches may
/// show with one.
#[test]
fn what_shows_with_one_entry_goes_in_many_pages() {
    let (s, mut from, mut to) = (STREAMS[0], Cell::new(), Cell::new());
    to.step(1, Step::Hold { src: (7, 0) }).unwrap();
    (1..40).for_each(|n| _ = append(&mut from, s, n));
    append(&mut from, s, 0);
    let one = from.batches(s)[0].1.len();
    let mut pages = 0;
    while let Some(b) = copy(&from, &mut to, 1, 4 * one) {
        assert!(b.len() < 6 * one, "{} of {one}", b.len());
        pages += 1;
    }
    assert_eq!((pages, to.batches(s).len()), (10, 40));
}

/// Why: the target's own retention may take a batch that waits at a gap while the tenant is copied.
/// It is forgotten there, as one of a tenant that stayed is: its writer sends it again.
#[test]
fn a_waiting_batch_that_the_target_let_go_of_is_taken_again() {
    let s = STREAMS[0];
    let (mut from, mut to) = (Cell::new(), Cell::new());
    to.step(1, Step::Hold { src: (7, 0) }).unwrap();
    append(&mut from, s, 0);
    append(&mut from, s, 2);
    while copy(&from, &mut to, 1, 999).is_some() {}
    to.drop_to(to.idx + 1);
    from.step(1, Step::Fence).unwrap();
    for p in [pages(&from), pages(&from)].concat() {
        to.step(1, Step::Rows(p)).unwrap();
    }
    to.step(1, Step::Open).unwrap();
    assert_eq!(to.t.forgot, 1); // (an operator reads it; a page may come twice)
    to.cut(true);
    assert_eq!((to.waits(s).len(), to.t.gaps(u64::MAX)), (0, 0));
    assert_eq!(append(&mut to, s, 1), Done::Stored(1));
    assert_eq!(append(&mut to, s, 2), Done::Stored(2));
}

/// Why: a tenant may come from a cell of the build before this one, whose rows say of each log whether
/// it ended at a gap. Such a log holds nothing, and goes on here.
#[test]
fn a_row_of_the_build_before_is_read() {
    let mut from = Cell::new();
    append(&mut from, STREAMS[0], 0);
    let row = Row::of(&from.t, from.t.get(STREAMS[0]).unwrap()).unwrap();
    let mut old = serde_json::to_value(&row).unwrap();
    old["logs"][0]["shut"] = true.into();
    assert_eq!(serde_json::from_value::<Row>(old).unwrap(), row);
}

/// Why: that the target let go of one that waits says nothing of the others, or of one that shows
/// in the source before the end: it comes again. That one was acknowledged.
#[test]
fn a_batch_the_target_let_go_of_comes_again_once_it_shows() {
    let s = STREAMS[0];
    let (mut from, mut to) = (Cell::new(), Cell::new());
    to.step(1, Step::Hold { src: (7, 0) }).unwrap();
    for n in [0, 2, 4] {
        append(&mut from, s, n);
        while copy(&from, &mut to, 1, 999).is_some() {}
    }
    to.drop_to(to.idx); // (2's entry, and not 4's)
    append(&mut from, s, 1);
    from.step(1, Step::Fence).unwrap();
    to.opens(&from, 1);
    assert_eq!(append(&mut to, s, 3), Done::Stored(3));
    // (0 had shown, and is due)
    let got: Vec<_> = to.read(s).iter().map(|r| r.1).collect();
    assert_eq!(got, [1, 2, 3, 4]);
}

/// Why: a run may end past the rows, and the tenant go on where it was: what was forgotten here
/// is there still, and the next run is to bring it.
#[test]
fn what_a_run_forgot_is_there_in_the_next() {
    let s = STREAMS[0];
    let (mut from, mut to) = (Cell::new(), Cell::new());
    to.step(1, Step::Hold { src: (7, 0) }).unwrap();
    for n in [0, 2, 4] {
        append(&mut from, s, n);
        while copy(&from, &mut to, 1, 999).is_some() {}
    }
    to.drop_to(to.idx);
    from.step(1, Step::Fence).unwrap();
    for p in pages(&from) {
        to.step(1, Step::Rows(p)).unwrap();
    }
    from.step(2, Step::Lift { sure: false }).unwrap();
    append(&mut from, s, 1);
    to.step(3, Step::Hold { src: (7, 0) }).unwrap();
    from.step(3, Step::Fence).unwrap();
    to.opens(&from, 3);
    assert_eq!(append(&mut to, s, 3), Done::Stored(3));
    // (0 had shown, and is due)
    let got: Vec<_> = to.read(s).iter().map(|r| r.1).collect();
    assert_eq!(got, [1, 2, 3, 4]);
}

/// What the target does while a tenant that goes on writing is copied there.
#[derive(Clone, Debug)]
enum There {
    /// The tenant writes this batch of a writer's.
    Writes(usize, u64),
    Copy(usize),
    /// Its log lets go of all but the last so many entries.
    Drop(u64),
    /// The run ends once it took the rows, and another goes on.
    Again,
    Cut,
}

fn there() -> impl Strategy<Value = There> {
    prop_oneof![
        6 => (0usize..2, 0u64..9).prop_map(|(s, n)| There::Writes(s, n)),
        4 => (1usize..600).prop_map(There::Copy),
        3 => (0u64..5).prop_map(There::Drop),
        1 => Just(There::Again),
        2 => Just(There::Cut),
    ]
}

proptest! {
    /// Why: the target has a log of its own, which may turn over while a large tenant is copied.
    /// Each of its nodes comes to the same then, whether it ran on or began again from its files;
    /// readers see all that they did in the source, and what waits is there or forgotten.
    #[test]
    fn nodes_of_a_target_that_lets_go_of_entries_agree(
        all in prop::collection::vec(there(), 1..50),
        last in prop::option::of(0u64..9),
    ) {
        let (mut from, mut to) = (Cell::new(), [Cell::new(), Cell::new()]);
        let mut token = 1;
        let hold = |token| (token, Step::Hold { src: (7, 0) });
        let both = |to: &mut [Cell; 2], (token, step): (u64, Step)| {
            let got = to.each_mut().map(|c| c.step(token, step.clone()));
            assert!(got[0].is_ok() && got[0] == got[1], "{got:?}");
        };
        both(&mut to, hold(1));
        for x in all {
            match x {
                There::Writes(s, n) => _ = append(&mut from, STREAMS[s], n),
                There::Copy(most) => to.each_mut().iter_mut().for_each(|c| _ = copy(&from, c, token, most)),
                There::Drop(back) => to.each_mut().iter_mut().for_each(|c| c.drop_to(c.idx + 1 - back.min(c.idx))),
                There::Again => {
                    from.step(token, Step::Fence).unwrap();
                    for c in &mut to {
                        while copy(&from, c, token, 1).is_some() {}
                    }
                    for p in pages(&from) {
                        both(&mut to, (token, Step::Rows(p)));
                    }
                    token += 1;
                    from.step(token, Step::Lift { sure: false }).unwrap();
                    both(&mut to, hold(token));
                }
                There::Cut => {
                    to[0].cut(false);
                    to[1].cut(true);
                }
            }
        }
        from.step(token, Step::Fence).unwrap();
        for (c, again) in to.iter_mut().zip([false, true]) {
            while copy(&from, c, token, 1).is_some() {}
            for p in pages(&from) {
                c.step(token, Step::Rows(p)).unwrap();
            }
            // (it may let go of more before it opens, and a node of it may start again)
            if let Some(back) = last {
                c.drop_to(c.idx + 1 - back.min(c.idx));
                c.cut(again);
            }
            c.step(token, Step::Open).unwrap();
            let due = |l: &Log| l.held.values().any(|r| r.idx < c.t.left.oldest);
            prop_assert!(!c.t.streams.iter().any(|s| s.logs.iter().any(due)));
        }
        let mut missing = 0;
        for s in STREAMS {
            let [a, b] = to.each_ref().map(|c| c.t.get(s).and_then(|s| Row::of(&c.t, s)));
            prop_assert_eq!(&a, &b);
            let Some(there) = from.t.get(s).and_then(|s| Row::of(&from.t, s)) else { continue };
            let (a, l) = (a.unwrap(), &there.logs[0]);
            prop_assert_eq!(a.logs[0].next, l.next);
            // (what waits is what the source has there, but for what was let go of)
            let [here, there] = [&a.logs[0], l].map(|l| l.held.iter().map(|h| h.0).collect::<Vec<_>>());
            prop_assert!(here.iter().all(|h| there.contains(h)));
            missing += (there.len() - here.len()) as u64;
        }
        prop_assert_eq!(missing, to[0].t.forgot);
        for n in 0..10 {
            for s in STREAMS {
                let [a, b] = to.each_mut().map(|c| plain(Some(append(c, s, n))));
                prop_assert_eq!(a, b);
            }
        }
        let shown = to.each_ref().map(|c| std::array::from_fn::<_, 2, _>(|i| c.t.get(STREAMS[i]).and_then(|s| Row::of(&c.t, s))));
        prop_assert_eq!(&shown[0], &shown[1]);
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 300, ..Default::default() })]
    /// Why: a leader of the source stamped by a clock far ahead, and the copy was made before that was put
    /// right, after, or both. A batch that came with the wrong time is there after it is past its age, or
    /// comes back once an older one of its stream is let go of, and not on every node.
    #[test]
    fn what_is_copied_is_as_old_as_it_was_and_in_order(
        at in prop::collection::vec((0u64..5, any::<bool>()), 2..9), now in 0u64..5,
    ) {
        let s = STREAMS[0];
        let (mut from, mut to) = (Cell::new(), Cell::new());
        to.step(1, Step::Hold { src: (7, 0) }).unwrap();
        append_at(&mut to, "other", 0, now * 100_000);
        let mut early = false;
        for (first, (ms, copied)) in at.iter().enumerate() {
            append_at(&mut from, s, first as u64, ms * 100_000);
            if *copied {
                early |= first + 1 < at.len();
                copy(&from, &mut to, 1, 1 << 20);
            }
        }
        copy(&from, &mut to, 1, 1 << 20);
        let ages = |c: &Cell| -> Vec<u64> {
            c.t.fill.recs.iter().filter(|r| c.t.get(s).unwrap().log(r.lid).is_some() && r.len > 0)
                .filter(|r| r.prev.0 > 0 || r.first == 0).map(|r| c.t.counted(r.seen, r.accept_ms)).collect()
        };
        let (was, got) = (ages(&from), ages(&to));
        let got = &got[got.len() - was.len()..];
        prop_assert!(got.is_sorted(), "{:?} {:?}", was, got);
        prop_assert!(got.iter().all(|&ms| ms <= to.t.left.ms));
        // (all of it came once the times were right)
        if !early {
            let least = |ms: &u64| (*ms).min(to.t.left.ms);
            prop_assert_eq!(got, was.iter().map(least).collect::<Vec<_>>());
        }
    }
}

/// Why: a stream is read back to the first batch that is past its age, so none may be younger than
/// one after it. The source's clock may be ahead of the target's.
#[test]
fn what_is_copied_is_no_younger_than_what_is_written_after_it() {
    let (s, mut c) = (STREAMS[0], Cell::new());
    c.step(1, Step::Hold { src: (7, 0) }).unwrap();
    let l = LogId {
        stream: s.into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = [0, 1, 5].map(|n| Batch::encode(&l, n, &[(0, b"x")]).unwrap());
    let mut o = import_head(1, "t");
    // (the last waits at a gap: here too as of no later than now)
    let recs = [
        (false, 4, &b[0]),
        (true, 500_000, &b[2]),
        (false, 500_000, &b[1]),
    ];
    let recs = recs.map(|(held, ms, b)| (held, ms, op::ident(b), &b[..]));
    put_chunk(&mut o, (s, (0, 0), (9, 9), false), recs.into_iter());
    c.put(Kind::Import, &o).unwrap();
    let mut row = Row::of(&c.t, c.t.get(s).unwrap()).unwrap();
    (row.newest, row.logs[0].next) = ((9, 9), 2);
    let rows = vec![row];
    let page = Page {
        rows,
        ..Page::default()
    };
    c.step(1, Step::Rows(page)).unwrap();
    assert_eq!(c.t.gaps(100_101), 1);
    c.step(1, Step::Open).unwrap();
    append(&mut c, s, 2);
    let ms: Vec<_> = c.batches(s).iter().map(|b| b.0).collect();
    assert_eq!(ms, [4, 100_100, 100_100]);
}

/// Why: an owner's newest checkpoint, and what came after it, stays whatever its class says. The
/// target knows which that is only from the row, which comes last: till then it lets go of none.
#[test]
fn a_checkpoint_outlives_retention_while_it_is_copied() {
    let (s, mut from, mut to) = (STREAMS[0], Cell::new(), Cell::new());
    from.client(&Do::Claim { s: 0, epoch: 1 });
    let l = LogId {
        stream: s.into(),
        writer: leader0_wire::proto::OWNER.into(),
        epoch: 1,
    };
    for n in 0..4 {
        let b = Batch::encode(&l, n, &[(0, b"x")]).unwrap();
        let mut o = 100_009u64.to_le_bytes().to_vec();
        let head = [&u64::MAX.to_le_bytes()[..], &[(n == 1) as u8]].concat();
        op::put(&mut o, Kind::Own, 5, op::ident(&b), &[&head, &b]);
        assert_eq!(from.entry(o), Done::Stored(n));
    }
    from.step(1, Step::Fence).unwrap();
    to.step(1, Step::Hold { src: (7, 0) }).unwrap();
    while copy(&from, &mut to, 1, 999).is_some() {}
    let drops = |c: &mut Cell| {
        c.oldest = c.idx + 1;
        let limits = serde_json::json!({"halved": 0, "most": {s: {"most": 1, "from_ms": 0}}});
        let mut o = 100_009u64.to_le_bytes().to_vec();
        let b = serde_json::to_vec(&(c.oldest, limits)).unwrap();
        op::put(&mut o, Kind::Drop, 0, 0, &[&b]);
        assert_eq!(c.entry(o), Done::Committed);
        c.cut(true);
    };
    drops(&mut to);
    for p in pages(&from) {
        to.step(1, Step::Rows(p)).unwrap();
    }
    to.step(1, Step::Open).unwrap();
    assert_eq!(to.batches(s), from.batches(s)[1..]);
    drops(&mut to);
    assert_eq!(to.batches(s), from.batches(s)[1..]);
}

/// Why: a tenant's sessions past their age would be read again once it is moved, till the next cell's
/// leader says the age anew, and for good if its class has none there. And the source's clock may be ahead:
/// what is written in the next cell is read there.
#[test]
fn a_tenant_s_floor_goes_along_and_hides_nothing_that_is_written_after_it() {
    use crate::edition::{Floor, model::Names};
    let s = STREAMS[0];
    for ahead in [false, true] {
        let (mut from, mut to) = (Cell::new(), Cell::new());
        (from.t.edition, to.t.edition) = (Box::<Names>::default(), Box::<Names>::default());
        for (n, ms) in [(0, 100_000), (1, 150_000)] {
            append_at(&mut from, s, n, ms);
        }
        append_at(&mut to, "other", 0, 155_000);
        to.step(1, Step::Hold { src: (7, 0) }).unwrap();
        while copy(&from, &mut to, 1, 999).is_some() {}
        from.step(1, Step::Fence).unwrap();
        // (raised once the batch was copied)
        let ms = if ahead { 900_000 } else { 120_000 };
        from.t.edition.aged(s, Floor { ms, sure: 7 });
        for p in pages(&from) {
            to.step(1, Step::Rows(p)).unwrap();
        }
        to.step(1, Step::Open).unwrap();
        let floor = if ahead { 155_000 } else { 120_000 };
        assert_eq!(to.t.edition.floor(s), Floor { ms: floor, sure: 7 });
        append_at(&mut to, s, 2, 155_000);
        let sees = to.t.sees(to.t.get(s).unwrap());
        let of_s = to.t.fill.recs.iter().skip(1);
        let left: Vec<_> = of_s
            .filter(|r| sees.has(r.born()))
            .map(|r| r.first)
            .collect();
        assert_eq!(left, if ahead { vec![2] } else { vec![1, 2] });
    }
}

/// Why: the archive asks for what came since the entry it has all up to. A batch that waited then is on
/// no disk one day, so it is given as it waits; and again as it shows, for it is as old as that. A
/// stream with nothing new is not looked up on the disk for it.
#[test]
fn what_came_since_an_entry_has_what_waits_and_what_shows() {
    let (s, mut c) = (STREAMS[0], Cell::new());
    let since = |c: &Cell, entry| -> Vec<(bool, u64, u64)> {
        // (a batch at a time, as an upload goes on where a pack was full)
        let (mut out, mut next) = (vec![], Pull::since(&c.t, s, entry));
        while let Some(p) = next {
            let got = pull(&[p], &c.segs, &c.wal.store, 1).unwrap();
            let of = chunks(&got, 0).unwrap().pop().unwrap();
            let one = |r: &Copied| (r.held, Head::of(r.batch).unwrap().first, r.accept_ms);
            out.extend(of.recs.iter().map(one));
            next = Pull::of(&c.t, s, of.to);
        }
        out
    };
    append_at(&mut c, s, 0, 100_000);
    append_at(&mut c, s, 2, 200_000);
    let had = c.idx;
    assert_eq!(since(&c, 0), [(false, 0, 100_000), (true, 2, 200_000)]);
    assert_eq!(since(&c, had - 1), [(true, 2, 200_000)]);
    assert!(Pull::since(&c.t, s, had).is_none());
    c.cut(true);
    append_at(&mut c, s, 1, 300_000);
    assert_eq!(since(&c, had), [(false, 1, 300_000), (false, 2, 300_000)]);
    assert!(Pull::since(&c.t, s, c.idx).is_none());
}

/// Why: a class's age goes by when a batch showed. One that waited for longer than that is not gone
/// before the one that filled its gap, nor is it where a clock was put right while it waited: a reader
/// would be led past a hole.
#[test]
fn an_age_takes_nothing_that_waited_before_what_showed_it() {
    let s = STREAMS[0];
    for back in [false, true] {
        let mut c = Cell::new();
        append_at(&mut c, s, 0, 500_000);
        append_at(&mut c, s, 2, 500_000);
        if back {
            append_at(&mut c, "other", 0, 100_000);
        }
        let shown: u64 = if back { 200_000 } else { 600_000 };
        let drop = |c: &mut Cell, from_ms: u64| {
            let limits = serde_json::json!({"halved": 0, "most": {s: {"most": u64::MAX, "from_ms": from_ms}}});
            let mut o = shown.to_le_bytes().to_vec();
            let b = serde_json::to_vec(&(0, limits)).unwrap();
            op::put(&mut o, Kind::Drop, 0, 0, &[&b]);
            assert_eq!(c.entry(o), Done::Committed);
        };
        // (past the age of the one that waits, which its class does not count yet)
        drop(&mut c, shown - 50_000);
        assert_eq!((c.batches(s).len(), c.waits(s).len()), (0, 1), "{back}");
        append_at(&mut c, s, 1, shown);
        let ms: Vec<_> = c.batches(s).iter().map(|b| b.0).collect();
        assert_eq!(ms, [shown, shown], "{back}");
        drop(&mut c, shown - 1);
        assert_eq!(c.batches(s).len(), 2, "{back}");
    }
}

/// Why: found by the property above. One that waits at a gap is due while its tenant is copied, and the
/// gap is filled after that: what was acknowledged then is in the cell that the tenant moved to.
#[test]
fn a_gap_that_is_filled_after_a_drop_moves_with_its_tenant() {
    let put = |epoch, first| Do::Append {
        s: 0,
        w: 1,
        epoch,
        first,
        n: 1,
        salt: 0,
    };
    let (mut from, mut to) = (Cell::new(), Cell::new());
    to.step(1, Step::Hold { src: (7, 0) }).unwrap();
    let mut says = vec![from.client(&put(1, 0)), from.client(&put(1, 2))];
    copy(&from, &mut to, 1, 1);
    from.drop_to(from.idx + 1);
    says.extend([from.client(&put(1, 1)), from.client(&put(1, 2))]);
    from.step(1, Step::Fence).unwrap();
    to.opens(&from, 1);
    use Done::*;
    assert_eq!(says, [Stored(0), Waits, Stored(1), Stored(2)].map(Some));
    let firsts: Vec<_> = to.read(STREAMS[0]).iter().map(|r| r.1).collect();
    assert_eq!(firsts, [1, 2]); // (0 had shown, and is due)
}

/// Why: the target's nodes and its archive go by the table alone. What a cell that was made again lost of
/// a tenant's is lost in the cell it moves to as well (`CellGap`'s `travels`).
#[test]
fn the_newest_epoch_that_may_lack_something_stays_the_larger() {
    for (source, target) in [(5, 9), (9, 5)] {
        let (from, mut to) = (Cell::new(), Cell::new());
        to.t.left.again = target;
        to.step(1, Step::Hold { src: (7, 0) }).unwrap();
        for mut p in pages(&from) {
            p.again = source;
            to.step(1, Step::Rows(p)).unwrap();
        }
        assert_eq!(to.t.left.again, 9);
    }
}

// ---- a whole cell, from its archive (`CellRestore`) ----

/// The steps for the cell itself: no tenant is named so.
fn whole(c: &mut Cell, token: u64, step: Step) -> Result<Mark, Why> {
    let m = Move {
        tenant: String::new(),
        prefixes: vec![String::new()],
        token,
        step,
    };
    c.put(Kind::Move, &serde_json::to_vec(&m).unwrap())
}

const HOLD: Step = Step::Hold { src: (7, 0) };

/// Every batch of `from` and all its rows, as a restore sends them.
fn restores(from: &Cell, to: &mut Cell, token: u64) {
    while let Some(mut b) = page(from, to, token, 200) {
        let head = import_head(token, "t").len();
        b.splice(..head, import_head(token, ""));
        to.put(Kind::Import, &b).unwrap();
    }
    for p in pages(from) {
        whole(to, token, Step::Rows(p)).unwrap();
    }
}

/// Why: a whole cell is lost, and what its archive has goes into one that was never used. It then
/// serves as the first did, and tenants move to it and from it as to any.
#[test]
fn a_cell_is_restored_whole_and_is_then_as_any() {
    let (mut from, mut to) = (Cell::new(), Cell::new());
    for s in STREAMS {
        (0..4).for_each(|n| _ = append(&mut from, s, n));
        append(&mut from, s, 9);
        reads(&mut from, s);
    }
    whole(&mut to, 1, HOLD).unwrap();
    // (no stream is a client's till it is over, nor is another tenant's)
    for s in [STREAMS[0], "zz"] {
        assert_eq!(append(&mut to, s, 0), Done::Refused(Refusal::Moving));
        assert!(!to.t.marks.reads(s) && to.t.marks.imports(s));
    }
    assert_eq!(to.step(1, HOLD), Err(Why::Prefixes));
    to.cut(true);
    restores(&from, &mut to, 1);
    whole(&mut to, 1, Step::Open).unwrap();
    to.cut(true);
    for s in STREAMS {
        assert_eq!(to.batches(s), from.batches(s));
        assert_eq!(to.waits(s).len(), 1);
        assert_eq!(append(&mut to, s, 4), Done::Stored(4));
        // (a feed that was open before the cell was restored is not one of it)
        assert_eq!(to.t.marks.stay(s), Some(1));
    }
    let told = |c: &Cell| c.positions().len();
    assert_eq!(told(&to), told(&from));
    // no other restore, and no giving up of this one, takes any of it
    assert_eq!(whole(&mut to, 2, Step::Retire), Err(Why::Phase));
    assert!(matches!(
        whole(&mut to, 3, HOLD).unwrap().phase,
        Phase::Serves { born: 1 }
    ));
    assert_eq!(to.batches(STREAMS[0]).len(), 5);
    let other = Move {
        tenant: "u".into(),
        prefixes: vec!["u/".into()],
        token: 1,
        step: HOLD,
    };
    let b = serde_json::to_vec(&other).unwrap();
    assert!(to.put(Kind::Move, &b).is_ok());
    assert_eq!(append(&mut to, "u/x", 0), Done::Refused(Refusal::Moving));
    assert_eq!(append(&mut to, "v", 0), Done::Stored(0));
}

/// Why: what an operator suspended of a tenant stays suspended in the cell it moves to, and of a
/// cell in the one it is restored to. A target whose state holds no more says so, and takes none
/// of them: a prefix carried in part would have its clients back while the rest wait.
#[test]
fn suspensions_go_along_and_a_target_that_holds_no_more_takes_none() {
    let held = |from: usize, n: usize| -> Vec<(String, Suspension)> {
        let s = Suspension {
            token: 1,
            level: Some(leader0_wire::control::Level::Writes),
        };
        (from..from + n).map(|i| (format!("p{i}/"), s)).collect()
    };
    // (the other tests of this process may have set theirs)
    let core = || crate::edition::core_state(b"").unwrap();
    let mut c = Cell::new();
    c.t.edition = core();
    c.step(1, HOLD).unwrap();
    c.step(1, Step::Held(held(0, 2))).unwrap();
    assert!(c.t.edition.suspension("p1/").is_some());
    // (nor does an operator suspend what is copied in: the suspensions of its source cell come)
    let suspend = serde_json::to_vec(&leader0_wire::control::Command::Suspend {
        prefixes: vec!["b/x".into()],
        level: None,
        token: 2,
        take: false,
    });
    let mut b = time(c.now).to_le_bytes().to_vec();
    op::put(&mut b, Kind::Command, 0, 0, &[&suspend.unwrap()]);
    let Done::Ruled(Err(why)) = c.entry(b) else {
        panic!("taken")
    };
    assert!(why.to_string().contains("is moving"), "{why}");
    assert!(c.t.edition.suspension("b/x").is_none());
    assert_eq!(c.step(1, Step::Held(held(2, 1 << 12))), Err(Why::Full));
    assert!(c.t.edition.suspension("p2/").is_none());
    let mut w = Cell::new();
    w.t.edition = core();
    whole(&mut w, 1, Step::Hold { src: (7, 5) }).unwrap();
    restores(&Cell::new(), &mut w, 1);
    let open = |held| Step::OpenBut(vec![], held);
    assert_eq!(whole(&mut w, 1, open(held(0, 1 << 13))), Err(Why::Full));
    assert!(w.t.edition.suspended().is_empty());
    // (the restored cell's stay is the archive that filled it)
    let m = whole(&mut w, 1, open(held(0, 1))).unwrap();
    assert!(matches!(m.phase, Phase::Serves { born: 5 }), "{m:?}");
    assert!(w.t.edition.suspension("p0/").is_some());
}

/// Why: a feed that a node had before the restore came to it goes on by its stay alone. A move of one
/// tenant that is begun and given up in the restored cell is no other stay: the feed would go on past
/// all that was restored, and those opened since would be cut off for nothing.
#[test]
fn a_tenant_s_stay_in_a_restored_cell_is_the_cell_s() {
    let mut c = Cell::new();
    whole(&mut c, 7, HOLD).unwrap();
    for p in pages(&Cell::new()) {
        whole(&mut c, 7, Step::Rows(p)).unwrap();
    }
    whole(&mut c, 7, Step::Open).unwrap();
    let stay = |c: &Cell| c.t.marks.stay("a");
    assert_eq!(stay(&c), Some(7));
    for step in [Step::Fence, Step::Lift { sure: false }] {
        c.step(1, step).unwrap();
        assert_eq!(stay(&c), Some(7));
    }
}

/// Why: a restore that was given up is begun again on the same disks. The tenants and keys that it
/// brought, or that were made meanwhile, would have it refused for good.
#[test]
fn giving_up_a_restore_takes_the_edition_s_state_too() {
    crate::edition::model::of_the_tests();
    let mut c = Cell::new();
    whole(&mut c, 1, HOLD).unwrap();
    c.t.edition.apply(b"acme", (1, 1)).unwrap().unwrap();
    whole(&mut c, 1, Step::Retire).unwrap();
    assert!(c.t.edition.save().is_empty());
    whole(&mut c, 2, HOLD).unwrap();
    // (a tenant's own copy is not all there is)
    let mut c = Cell::new();
    c.t.edition.apply(b"acme", (1, 1)).unwrap().unwrap();
    c.step(1, HOLD).unwrap();
    c.step(1, Step::Retire).unwrap();
    assert!(!c.t.edition.save().is_empty());
}

/// Why: a log of the build before, with a move in it and no snapshot yet, has nothing that says so.
#[test]
fn rows_with_no_word_of_what_was_lost_still_read() {
    let mut v = serde_json::to_value(Page::default()).unwrap();
    v.as_object_mut().unwrap().remove("again").unwrap();
    assert_eq!(serde_json::from_value::<Page>(v).unwrap(), Page::default());
}

/// Why: the empty prefix is everybody's. A restore into a cell with anything in it would delete that, or
/// mix two cells.
#[test]
fn a_cell_with_anything_in_it_takes_no_restore() {
    let refused = |c: &mut Cell| {
        assert_eq!(whole(c, 1, HOLD), Err(Why::InUse));
        assert!(c.t.marks.all().get("").is_none());
        // (nor is it one that was given up)
        whole(c, 1, Step::Retire).unwrap();
        assert_eq!(whole(c, 2, HOLD), Err(Why::InUse));
    };
    let mut c = Cell::new();
    append(&mut c, "v", 0);
    refused(&mut c);
    assert_eq!(c.batches("v").len(), 1);
    let mut c = Cell::new();
    reads(&mut c, "v");
    refused(&mut c);
    let mut c = Cell::new();
    c.step(1, HOLD).unwrap();
    c.step(2, Step::Retire).unwrap();
    refused(&mut c);
    crate::edition::model::of_the_tests();
    let mut c = Cell::new();
    c.t.edition.apply(b"acme", (1, 1)).unwrap().unwrap();
    refused(&mut c);
}

/// Why: a mark that says the cell serves would have the restore that comes after told that it is done.
#[test]
fn no_step_but_a_hold_makes_a_cell_one_that_was_restored() {
    let lift = |sure| Step::Lift { sure };
    let rows = Step::Rows(Page::default());
    for step in [rows, Step::Open, Step::Fence, Step::Close, lift(true)] {
        let mut c = Cell::new();
        assert_eq!(whole(&mut c, 0, step.clone()), Err(Why::Phase));
        whole(&mut c, 1, HOLD).unwrap();
        for p in pages(&Cell::new()) {
            whole(&mut c, 1, Step::Rows(p)).unwrap();
        }
        whole(&mut c, 1, Step::Open).unwrap();
        for step in [Step::Fence, Step::Close, lift(false)] {
            assert_eq!(whole(&mut c, 1, step), Err(Why::Phase));
        }
    }
}

/// What an operator, clients and a slow network do to a cell that is restored.
#[derive(Clone, Copy, Debug)]
enum Does {
    Hold,
    Copy,
    Open(bool),
    Retire,
    /// What a run sent arrives late, or again.
    Late(prop::sample::Index),
    Writes(u64),
    Cut(bool),
}

fn does() -> impl Strategy<Value = Does> {
    prop_oneof![
        3 => Just(Does::Hold),
        3 => Just(Does::Copy),
        3 => any::<bool>().prop_map(Does::Open),
        2 => Just(Does::Retire),
        2 => any::<prop::sample::Index>().prop_map(Does::Late),
        3 => (0u64..3).prop_map(Does::Writes),
        1 => any::<bool>().prop_map(Does::Cut),
    ]
}

/// An open of a restored cell, which may leave a tenant out.
fn open(leaving: bool) -> Step {
    match leaving {
        true => Step::OpenBut(vec![("z".into(), vec!["z/".into()])], vec![]),
        false => Step::Open,
    }
}

/// Why: what is left out is marked in the entry that opens the cell, so no moment has the cell open
/// and serving it. What is no tenant's mark is refused, and opens nothing.
#[test]
fn an_open_that_marks_what_is_left_out_refuses_what_is_no_tenants_mark() {
    let one = |t: &str, p: &[&str]| (t.to_string(), p.iter().map(|p| p.to_string()).collect());
    let held = || {
        let mut c = Cell::new();
        whole(&mut c, 1, HOLD).unwrap();
        whole(&mut c, 1, Step::Rows(Page::default())).unwrap();
        c
    };
    for of in [
        vec![one("", &["a/"])],
        vec![one("a", &[])],
        vec![one("a", &[""])],
        vec![one("a", &["a/"]), one("b", &["a/x"])],
        vec![one("a", &["a/"]), one("a", &["b/"])],
        vec![one("a", &["a/", "a/"])],
    ] {
        let mut c = held();
        assert_eq!(
            whole(&mut c, 1, Step::OpenBut(of.clone(), vec![])),
            Err(Why::Prefixes),
            "{of:?}"
        );
        assert!(!c.t.marks.writes("v"), "{of:?} opened");
    }
    // (another run's open is not this copy's)
    let mut c = held();
    assert!(whole(&mut c, 2, Step::Open).is_err());
    assert!(!c.t.marks.writes("v"), "opened");
    // (of a tenant, it is no step)
    let mut c = Cell::new();
    c.step(1, Step::Hold { src: (7, 0) }).unwrap();
    c.step(1, Step::Rows(Page::default())).unwrap();
    assert_eq!(
        c.step(1, Step::OpenBut(vec![one("b", &["b/"])], vec![])),
        Err(Why::Prefixes)
    );
    // (and it says the same again, and changes nothing)
    let mut c = held();
    let but = Step::OpenBut(
        vec![one("a", &["a/", "_route/a/"]), one("b", &["b/"])],
        vec![],
    );
    let opened = whole(&mut c, 1, but.clone()).unwrap();
    let marks = c.t.marks.all().clone();
    assert_eq!(whole(&mut c, 1, but), Ok(opened));
    assert_eq!(c.t.marks.all(), &marks);
    assert!(c.t.marks.writes("v") && !c.t.marks.writes("a/x") && !c.t.marks.writes("b/x"));
}

proptest! {
    /// Why: `CellRestore`'s invariants, on the code. What a client was told is stored stays, whatever
    /// is run again, given up or late; and one that was given up takes clients.
    #[test]
    fn a_restore_that_is_run_again_or_given_up_takes_nothing_of_a_clients(all in prop::collection::vec(does(), 1..40)) {
        let mut from = Cell::new();
        append(&mut from, STREAMS[0], 0);
        append(&mut from, STREAMS[1], 0);
        let (mut c, mut token, mut acked) = (Cell::new(), 0, std::collections::BTreeSet::new());
        let mut sent = vec![];
        for d in all {
            match d {
                Does::Hold => {
                    token += 1;
                    let empty = c.t.streams.iter().all(|s| s.logs.is_empty());
                    let was = c.t.marks.all().get("").map(|m| m.phase.clone());
                    sent.extend([(token, HOLD), (token, Step::Open), (token, open(true))]);
                    let got = whole(&mut c, token, HOLD);
                    let begins = empty || matches!(was, Some(Phase::Import { .. } | Phase::Serves { .. }));
                    prop_assert_eq!(got.is_ok(), begins, "{:?}", got);
                }
                Does::Copy if matches!(c.t.marks.all().get(""), Some(m) if m.token == token && matches!(m.phase, Phase::Import { .. })) => {
                    restores(&from, &mut c, token);
                }
                Does::Copy => {}
                Does::Open(leaving) if token > 0 => if whole(&mut c, token, open(leaving)).is_ok() {
                    prop_assert_eq!(c.batches(STREAMS[0])[0].1.clone(), from.batches(STREAMS[0])[0].1.clone());
                },
                Does::Open(_) => {}
                Does::Retire => {
                    token += 1;
                    sent.push((token, Step::Retire));
                    if whole(&mut c, token, Step::Retire).is_ok() {
                        prop_assert!(c.t.marks.writes("v"));
                    }
                }
                Does::Late(at) => if let Some((t, step)) = (!sent.is_empty()).then(|| at.get(&sent).clone()) {
                    let was = c.t.marks.all().clone();
                    let _ = whole(&mut c, t, step);
                    prop_assert!(t == token || c.t.marks.all() == &was);
                },
                Does::Writes(n) => {
                    let got = append(&mut c, "v", n);
                    let barred = matches!(c.t.marks.all().get(""), Some(m) if matches!(m.phase, Phase::Import { .. }));
                    prop_assert_eq!(got == Done::Refused(Refusal::Moving), barred);
                    if !barred {
                        acked.insert(n);
                    }
                }
                Does::Cut(again) => c.cut(again),
            }
            let has: std::collections::BTreeSet<u64> = c.t.get("v").into_iter().flat_map(|s| &s.logs)
                .flat_map(|l| (0..l.next).chain(l.held.keys().copied())).collect();
            prop_assert_eq!(&has, &acked);
            // (what a restore left out takes no write here)
            prop_assert!(!c.t.marks.all().contains_key("z") || !c.t.marks.writes("z/x"));
        }
    }
}

/// Why: a stream that is kept whole is so in the cell it is moved to, whatever that cell's config says: its
/// class is not looked up there, and its batches would be trimmed in the middle (rule `whole` of the table).
#[test]
fn a_stream_kept_whole_is_so_where_it_is_moved_to() {
    let mut a = Cell::new();
    append(&mut a, STREAMS[0], 0);
    let at = a.t.row(STREAMS[0]);
    a.t.streams[at as usize].whole = true;
    let mut row = Row::of(&a.t, a.t.get(STREAMS[0]).unwrap()).unwrap();
    assert!(row.whole);
    let row_back = serde_json::from_value::<Row>(serde_json::to_value(&row).unwrap()).unwrap();
    assert!(row_back.whole);
    row.newest = (0, 0);
    let mut b = Cell::new();
    b.step(1, HOLD).unwrap();
    let page = Page {
        rows: vec![row],
        ..Page::default()
    };
    b.step(1, Step::Rows(page)).unwrap();
    assert!(b.t.get(STREAMS[0]).unwrap().whole);
}

/// Why: the batches of a stream that is kept whole come with the word that it is, not after them: rows come
/// last, and a target that gave up the copy between had them as any stream's, which retention trims. (Rule
/// `whole` of the table.)
#[test]
fn a_stream_kept_whole_is_so_from_its_first_chunk() {
    let (s, mut c) = (STREAMS[0], Cell::new());
    c.step(1, HOLD).unwrap();
    let l = LogId {
        stream: s.into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = [0, 1].map(|n| Batch::encode(&l, n, &[(0, b"x")]).unwrap());
    let mut o = import_head(1, "t");
    let recs = b.iter().map(|b| (false, 4, op::ident(b), &b[..]));
    put_chunk_as(&mut o, (s, (0, 0), (9, 0), false), true, recs);
    assert!(import(&o).unwrap().2.iter().all(|c| c.whole && !c.anew));
    // (a cell that does not know the mark reads the name as it was, a string, and refuses the import:
    // it would take the stream for any other and trim it)
    let name_at = import_head(1, "t").len() + 2;
    assert!(std::str::from_utf8(&o[name_at..name_at + s.len() + 1]).is_err());
    c.put(Kind::Import, &o).unwrap();
    assert!(c.t.get(s).unwrap().whole, "no row came yet");
    let sees = c.t.sees(c.t.get(s).unwrap());
    assert!(c.t.fill.recs.iter().all(|r| sees.has(r.born())));
}

/// Why: a tiered stream is so in the cell it is moved to, or restored into, whatever that cell's config
/// says: its class is not looked up there, and its history would end there (`Stream::tier`). A stream that is
/// not tiered is not made so.
#[test]
fn a_tiered_stream_is_so_where_it_is_moved_to() {
    for tier in [true, false] {
        let mut a = Cell::new();
        append(&mut a, STREAMS[0], 0);
        let at = a.t.row(STREAMS[0]);
        a.t.streams[at as usize].tier = tier;
        let mut row = Row::of(&a.t, a.t.get(STREAMS[0]).unwrap()).unwrap();
        assert_eq!(row.tier, tier);
        let back = serde_json::from_value::<Row>(serde_json::to_value(&row).unwrap()).unwrap();
        assert_eq!(back.tier, tier);
        row.newest = (0, 0);
        let mut b = Cell::new();
        b.step(1, HOLD).unwrap();
        let page = Page {
            rows: vec![row],
            ..Page::default()
        };
        b.step(1, Step::Rows(page)).unwrap();
        assert_eq!(b.t.get(STREAMS[0]).unwrap().tier, tier);
    }
}
