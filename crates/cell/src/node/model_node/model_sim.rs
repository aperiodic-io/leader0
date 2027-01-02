//! Whole nodes by one seed: `node::run` as it ships, with its loop, threads, sockets and files, three
//! machines of them and the machines of their clients, in a `world` whose seed says who runs when,
//! what the network and the disks do, and which fault comes. A seed is a process of its own
//! (`whole_nodes_by_seed` starts them), as a killed node's threads are never heard of again.
//!
//! What clients are promised, checked at every answer they get:
//! - `Order`: a writer's events are read in their order, each once, as they were written, with none
//!   left out (but the oldest, if retention takes them).
//! - `Acked`: what was acknowledged is there once the faults end, at every node.
//! - `Stored`: with an archive, what retention takes is in it, whatever that went through.
//! - `Owner`: an owner reads all that was acknowledged before it asked; a number of its stream is
//!   one event for good; no owner stores once a later one's claim was answered.
//! - `Content`: of two batches of one number one is there, and all are told the same one.
//! - `Deleted`: a deleted stream takes nothing of the epochs that were deleted.
//! - `Lease`: what was deleted is shown by no node to who asks `LEASE` after the delete was answered;
//!   and, in the scenes `deleted_everywhere` and `cut_off_and_read`, `Unseen`: by no node once it was.
//! - `Place`: a reader's position, once committed, is not one before it.
//! - `OneLead`: no two nodes lead in one term.
//! - `Alive`: once the faults end every client goes on within `HEALS`, and the nodes come to say the same.
use super::*;
use crate::disk::{Order as Kept, Recorder};
use crate::mover::Mover;
use crate::world::{self, MS, US};
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::Mutex;

/// Simulated time, in ms, from the end of the faults to when all must go on.
const HEALS: u64 = 20_000;
const NODES: usize = 3;
const PORT: u16 = 7000;

/// What a seed draws for its whole run.
struct Plan {
    /// Milliseconds of faults.
    long: u64,
    /// How often each of `Fault` comes, of all.
    rates: Vec<u32>,
    /// Between faults, at most.
    apart: u64,
    writers: usize,
    /// The most bytes of an event.
    size: usize,
    /// Milliseconds a writer waits between batches, at most.
    rests: u64,
    retention: Option<u64>,
    /// What stream s1 keeps past the log, in bytes.
    keeps: Option<u64>,
    segment: u64,
    /// There is an archive: how old a segment gets, in ms, and how often a try of it fails.
    archive: Option<(u64, f64)>,
    /// All of it is said over TLS.
    tls: bool,
    /// All its streams are a tenant's, that is moved between two cells.
    moves: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    Kill,
    Power,
    PowerAll,
    Cut,
    CutOneWay,
    Alone,
    Heal,
    Pause,
    Clock,
    Lag,
    Reset,
    Slow,
    SyncFails,
    Full,
    NoRoom,
    Lost,
    Drain,
    Renew,
}
use Fault::*;
const FAULTS: [Fault; 18] = [
    Kill, Power, PowerAll, Cut, CutOneWay, Alone, Heal, Pause, Clock, Lag, Reset, Slow, SyncFails,
    Full, NoRoom, Lost, Drain, Renew,
];

fn plan(rng: &mut StdRng) -> Plan {
    let tls = rng.random_bool(0.3);
    // (each fault often, seldom or never: what two of them do together is hidden by the others)
    let rates = FAULTS
        .map(|_| [0, 0, 1, 4, 16][rng.random_range(0..5)])
        .to_vec();
    let retention = (rng.random_bool(0.5)).then_some(1 << rng.random_range(19..23));
    Plan {
        long: rng.random_range(3_000..15_000),
        rates,
        apart: [50, 400, 2_000][rng.random_range(0..3)],
        writers: rng.random_range(1..5),
        size: [30, 2_000, 60_000][rng.random_range(0..3)],
        rests: [1, 20, 200][rng.random_range(0..3)],
        retention,
        keeps: retention
            .filter(|_| rng.random_bool(0.5))
            .map(|r| r / rng.random_range(3..20)),
        segment: 1 << rng.random_range(17..21),
        archive: (rng.random_bool(0.5)).then(|| {
            (
                rng.random_range(200..3_000),
                [0.0, 0.3, 0.9][rng.random_range(0..3)],
            )
        }),
        tls,
        // (the mover speaks no TLS)
        moves: !tls && rng.random_bool(0.4),
    }
}

/// What is known of the cell from what clients were told.
#[derive(Default)]
struct Book {
    /// By writer: how many of its batches were acknowledged.
    acked: Vec<u64>,
    /// The most that were sent.
    sent: Vec<u64>,
    /// The owned stream: its events by number as someone was told, and up to where all are
    /// acknowledged; the highest claim that was answered.
    owned: BTreeMap<u64, Bytes>,
    len: u64,
    claimed: u64,
    /// The highest claim that anyone heard of.
    above: u64,
    /// The position's highest generation acknowledged.
    place: u64,
    /// Whose batch each number of the log is that two write.
    won: BTreeMap<u64, u8>,
    /// Of a stream that was deleted: the epoch it is deleted below, and how many were written since.
    floors: BTreeMap<String, (u64, u64)>,
    /// The deletes that were answered: below which epoch, and when.
    gone: Vec<(String, u64, u64)>,
    /// The epochs an owner stored in.
    stored: BTreeSet<u64>,
    /// By what a client does: how often it was done.
    went: BTreeMap<String, u64>,
    /// Answers got, of appends, owners' and reads.
    did: [u64; 4],
}

/// The batches of s0 and s1 that an archive has (`op::ident`).
type Bucket = Arc<Mutex<BTreeSet<u64>>>;

struct Shared {
    book: Mutex<Book>,
    bucket: Option<Bucket>,
    /// The faults are over.
    healed: Arc<AtomicBool>,
    healed_at: AtomicU64,
    /// The clients are to end.
    end: AtomicBool,
    /// Disks lost so far.
    lost: Arc<AtomicU64>,
    size: usize,
    rests: u64,
    /// Answers to writes after which the log may be near the end of its list, and nothing is to free
    /// some: clients then write little, or the cell would refuse them for good, as it should.
    many: u64,
    takes: bool,
    /// A writer's batches may come in another order than theirs.
    swaps: bool,
}
impl Shared {
    fn book(&self) -> std::sync::MutexGuard<'_, Book> {
        self.book.lock().unwrap()
    }
    fn went(&self, what: impl Into<String>) {
        *self.book().went.entry(what.into()).or_default() += 1;
    }
    fn epochs(&self) -> Vec<u64> {
        self.book().stored.iter().copied().collect()
    }
    fn ends(&self) -> bool {
        self.end.load(Relaxed)
    }
    /// A client's wait between two writes.
    fn rest(&self, rng: &mut StdRng) {
        let did = self.book().did;
        let most = if did[0] + did[1] > self.many {
            2_000
        } else {
            self.rests
        };
        nap(rng.random_range(0..=most));
    }
}

fn nap(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

/// Whether the streams are a tenant's that moves; and how often it did: from cell 0 to 1, and back.
static MOVES: AtomicBool = AtomicBool::new(false);
static MOVED: AtomicU64 = AtomicU64::new(0);
const TENANT: [&str; 2] = ["acme/", "_route/acme/"];
/// The hosts of the other cell's nodes are those past this one.
const OTHER: usize = 24;
fn home() -> usize {
    MOVED.load(Relaxed) as usize % 2
}

/// A stream's whole name.
fn name(s: &str) -> String {
    match (MOVES.load(Relaxed), s) {
        (false, _) => s.into(),
        (_, "c") => format!("{}c", TENANT[1]),
        _ => format!("{}{s}", TENANT[0]),
    }
}
fn stream(w: usize) -> String {
    name(&format!("s{}", w % 2))
}
/// Writer `w`'s batch `n`: one event of a size of its own.
fn nth(w: usize, n: u64, size: usize) -> Bytes {
    let l = log(&stream(w), &format!("w{w}"), 1);
    big(&l, n, 10 + (n as usize * 7919 + w * 31) % size)
}

/// What clients dial with, if the cell serves TLS.
static DIALS: std::sync::OnceLock<Tls> = std::sync::OnceLock::new();

/// A connection to any node, if one answers.
fn reach(rng: &mut StdRng, wait: u64) -> Option<To> {
    let n = rng.random_range(0..NODES);
    reach_at(home() * OTHER + n, wait)
}
fn reach_at(n: usize, wait: u64) -> Option<To> {
    let at = world::at(n + 1, PORT);
    let s = Tcp::connect_timeout(&at, Duration::from_millis(wait)).ok()?;
    s.set_write_timeout(Some(Duration::from_millis(wait)))
        .ok()?;
    s.set_read_timeout(Some(Duration::from_millis(wait)))
        .unwrap();
    let tls = DIALS
        .get()
        .map(|t| t.dials(&format!("tls://{at}")).unwrap());
    let mut to = To::over(crate::tls::blocking(s, tls));
    let f = to.hello("own", None, Some(PEER_PROTOCOL)).ok()?;
    (f.kind == Kind::Ack).then_some(to)
}

/// Runs `f` with a connection to a node, and again with another when that one fails.
fn at_any(sh: &Shared, seed: u64, mut f: impl FnMut(&mut To, &mut StdRng) -> Result<()>) {
    let mut rng = StdRng::seed_from_u64(seed);
    while !sh.ends() {
        let wait = rng.random_range(500..3_000);
        if let Some(mut to) = reach(&mut rng, wait) {
            while !sh.ends() && !rng.random_bool(0.01) && f(&mut to, &mut rng).is_ok() {}
        }
        nap(rng.random_range(1..100));
    }
}

/// `Copies`: a node that an acknowledgement names has the batch, if no disk was lost since it was
/// sent (`lost`). One that does not answer says nothing.
fn copied(sh: &Shared, w: usize, n: u64, nodes: &[u32], was: (u64, u64), rng: &mut StdRng) {
    let (lost, moved) = was;
    let Some(&at) = nodes.get(rng.random_range(0..nodes.len().max(1))) else {
        panic!("Copies: writer {w}'s {n} is acknowledged, and by no node");
    };
    let Some(mut to) = reach_at(moved as usize % 2 * OTHER + at as usize, 1_000) else {
        return;
    };
    let id = Batch::parse(nth(w, n, sh.size)).unwrap().id;
    let Ok(f) = to.control(&Control::Fetch { ids: vec![id] }) else {
        return;
    };
    if f.kind == Kind::Batches && f.body.is_empty() {
        // (it may have left that cell since)
        let same = sh.takes || (sh.lost.load(Relaxed), MOVED.load(Relaxed)) != (lost, moved);
        assert!(
            same,
            "Copies: writer {w}'s {n} is said to be on node {at}, and is not"
        );
    }
}

fn writes(sh: &Shared, w: usize, seed: u64) {
    let mut n = 0;
    at_any(sh, seed, |to, rng| {
        // (many on their way at once, some of them again)
        let many = rng.random_range(1..=4);
        let again;
        {
            let mut b = sh.book();
            again = b.sent[w];
            b.sent[w] = b.sent[w].max(n + many);
        }
        // (a node may have a later one first: it shows once the gap is filled)
        let was = (sh.lost.load(Relaxed), MOVED.load(Relaxed));
        let mut order: Vec<u64> = (n..n + many).collect();
        if sh.swaps && rng.random_bool(0.3) {
            order.reverse();
        }
        let mut ids = vec![];
        for i in order {
            let copies = rng.random_range(1..=2);
            ids.push((
                i,
                to.put(Kind::Append, &encode_append(copies, &nth(w, i, sh.size)))?,
            ));
        }
        ids.sort();
        for (_, id) in ids {
            let a = parse_frame_ack(&to.answer(id)?)?;
            match a.status {
                AckStatus::Ok | AckStatus::Duplicate => {
                    if rng.random_bool(0.1) {
                        copied(sh, w, n, &a.nodes, was, rng);
                    }
                    n += 1;
                    let mut b = sh.book();
                    b.acked[w] = n;
                    b.did[0] += 1;
                }
                AckStatus::Unknown => {
                    nap(20);
                    bail!("not known")
                }
                // (sent before, stored then, and taken by retention since: nobody can say what it was)
                AckStatus::Rejected if sh.takes && again > n => n += 1,
                s => panic!("Order: writer {w}'s {n} is {s:?}"),
            }
        }
        sh.rest(rng);
        Ok(())
    });
}

/// A batch as a reader gets it from the node of `to`: its writer's next. If it is a later one, that
/// node has those between no more: retention took them, and nothing else may leave one out.
fn follows(sh: &Shared, to: &mut To, next: &mut HashMap<String, u64>, b: &Bytes) -> Result<()> {
    let p = Batch::parse(b.clone()).unwrap();
    let w: usize = p.id.log.writer[1..].parse().unwrap();
    let first = p.id.first_seq;
    let at = next.entry(p.id.log.writer.clone()).or_default();
    let ok = first == *at || first > *at && sh.takes;
    assert!(ok, "Order: writer {w}: {first} is read, and {at} was next");
    assert!(
        first < sh.book().sent[w],
        "Order: writer {w}: {first} was never sent"
    );
    assert!(
        *b == nth(w, first, sh.size),
        "Order: writer {w}: {first} is another"
    );
    if first > *at {
        let has = log_from(to, &p.id.log, *at, 1)?;
        let has = has
            .first()
            .map(|b| Batch::parse(b.clone()).unwrap().id.first_seq);
        assert!(
            has.is_none_or(|n| n >= first),
            "Order: writer {w}: {first} is read, {at} was next, and {has:?} is there"
        );
    }
    *at = p.end_seq();
    Ok(())
}

fn cursor(next: &HashMap<String, u64>) -> WireCursor {
    let mut c: Vec<_> = next.iter().map(|(w, n)| (w.clone(), 1, *n)).collect();
    c.sort();
    c
}

/// Reads stream `s` page by page, over and over, on from where it was or from the start.
fn reads(sh: &Shared, s: &str, seed: u64) {
    let mut next = HashMap::new();
    at_any(sh, seed, |to, rng| {
        if rng.random_bool(0.02) {
            next.clear();
        }
        let c = Control::ReadCursor {
            stream: s.into(),
            cursor: cursor(&next),
            max_bytes: rng.random_range(1..200_000),
            times: false,
        };
        let f = to.control(&c)?;
        ensure!(f.kind == Kind::Batches, "{:?}", f.body);
        let got = unframed(f.body);
        if got.is_empty() {
            nap(rng.random_range(1..100));
        }
        for b in &got {
            follows(sh, to, &mut next, b)?;
        }
        sh.went(format!("reads {}", &s[s.len() - 2..]));
        sh.book().did[2] += got.len() as u64;
        Ok(())
    });
}

/// Follows stream `s` by feeds, each on from where the one before ended.
fn feeds(sh: &Shared, s: &str, seed: u64) {
    let mut next = HashMap::new();
    at_any(sh, seed, |to, _| {
        to.pushed.clear();
        let mut before = None;
        let id = to.subscribe(s, cursor(&next))?;
        while !sh.ends() {
            // (some may have come while `follows` asked)
            let (of, b) = match to.pushed.is_empty() {
                true => {
                    let f = to.frame()?;
                    ensure!(f.kind == Kind::Push, "{:?}", f.body);
                    (f.req_id, f.body)
                }
                false => to.pushed.remove(0),
            };
            ensure!(of == id, "another's");
            if b.is_empty() {
                continue;
            }
            follows(sh, to, &mut next, &b)?;
            sh.book().did[2] += 1;
            // (written once it had said something, so it was open: it is no backlog)
            let id = Batch::parse(b)?.id;
            let sent = sh.book().sent.clone();
            let w: usize = id.log.writer[1..].parse()?;
            if id.first_seq >= before.get_or_insert(sent).get(w).copied().unwrap_or(0) {
                sh.went(format!("feeds {}", &s[s.len() - 2..]));
            }
        }
        Ok(())
    });
}

/// As `To::own`, of a node that may go away.
fn asks(to: &mut To, r: &OwnerReq, tail: &[u8]) -> Result<(OwnerResp, Bytes)> {
    let f = to.ask(Kind::Owner, &encode_owner(r, tail))?;
    ensure!(f.kind == Kind::Owner, "{:?}", f.body);
    decode_owner(&f.body)
}

/// Takes the one owned stream over, reads it, writes on, and loses it to another like it.
fn owns(sh: &Shared, me: u64, seed: u64) {
    let own = || name("own");
    // (one that lost the stream leaves it a while: two that take it back at once never write on slow links)
    let yields = |rng: &mut StdRng| {
        if sh.healed.load(Relaxed) {
            nap(rng.random_range(0..2_000));
        }
    };
    at_any(sh, seed, |to, rng| {
        let (epoch, len) = {
            let b = sh.book();
            // (no two ask for the same)
            (
                (b.claimed.max(b.above) / 2 + 1 + rng.random_range(0..2)) * 2 + me,
                b.len,
            )
        };
        let known = |b: &mut Book, at: u64, x: &Bytes| {
            let was = b.owned.entry(at).or_insert_with(|| x.clone());
            assert!(was == x, "Owner: event {at} is two");
        };
        let (r, _) = asks(
            to,
            &OwnerReq::Claim {
                stream: own(),
                epoch,
            },
            &[],
        )?;
        let mut at = match r {
            OwnerResp::Claimed {
                epoch: e, len: l, ..
            } => {
                assert_eq!(e, epoch);
                assert!(
                    l >= len,
                    "Owner: {len} were acknowledged, and the claim says {l}"
                );
                let mut b = sh.book();
                b.claimed = b.claimed.max(epoch);
                l
            }
            OwnerResp::Refused {
                code: OwnerCode::Fenced,
                at,
                ..
            } => {
                // (one whose answer never came took it)
                let mut b = sh.book();
                b.above = b.above.max(at);
                bail!("fenced")
            }
            _ => bail!("refused"),
        };
        let mut from = match sh.takes || rng.random_bool(0.5) {
            true => at.saturating_sub(20),
            false => 0,
        };
        while from < at {
            let mut first = true;
            let r = OwnerReq::Read {
                stream: own(),
                epoch,
                from,
                max_bytes: 20_000,
            };
            let len = sh.book().len;
            let (r, b) = asks(to, &r, &[])?;
            if !matches!(r, OwnerResp::Events) {
                yields(rng);
                bail!("refused");
            }
            if b.is_empty() {
                assert!(
                    sh.takes || from >= len,
                    "Owner: {len} were acknowledged, and it reads {from}"
                );
                break;
            }
            for e in Batch::parse(b)?.try_events()? {
                assert!(
                    e.seq == from || first && sh.takes,
                    "Owner: it reads {}, not {from}",
                    e.seq
                );
                first = false;
                from = e.seq + 1;
                known(&mut sh.book(), e.seq, &Bytes::copy_from_slice(&e.payload));
            }
        }
        sh.book().did[1] += 1;
        for _ in 0..rng.random_range(1..60) {
            if sh.ends() {
                break;
            }
            let p = Bytes::from(format!(
                "{epoch} {at} {}",
                "x".repeat(rng.random_range(0..sh.size))
            ));
            let b = Batch::encode(&log(&name("own"), OWNER, epoch), at, &[(0, &p)])?;
            let r = OwnerReq::Append {
                stream: own(),
                epoch,
                expect: Some(at),
                ckpt: rng.random_bool(0.1),
                told: false,
            };
            let before = sh.book().claimed;
            sh.book().stored.insert(epoch);
            let (mut a, _) = asks(to, &r, &b)?;
            let mut again = false;
            // (not known: the very batch again, which is stored once)
            while let OwnerResp::Refused {
                code: OwnerCode::Unknown,
                why,
                ..
            } = &a
                && !sh.ends()
            {
                // (it is asked where the stream is by now)
                ensure!(why != crate::serve::MOVING, "moved");
                again = true;
                nap(20);
                a = asks(to, &r, &b)?.0;
            }
            match a {
                OwnerResp::Refused {
                    code: OwnerCode::SeqMismatch,
                    at: next,
                    ..
                } => {
                    panic!("Owner: {epoch}'s {at}, asked again: {again}, and the next is {next}")
                }
                OwnerResp::Stored { seq } => {
                    assert_eq!(seq, at, "Owner: stored elsewhere");
                    assert!(
                        before <= epoch,
                        "Owner: {epoch} stores, and {before} had claimed"
                    );
                    let mut b = sh.book();
                    known(&mut b, at, &p);
                    b.len = b.len.max(at + 1);
                    b.did[1] += 1;
                }
                _ => {
                    yields(rng);
                    bail!("refused")
                }
            }
            at += 1;
            sh.rest(rng);
        }
        Ok(())
    });
}

/// Two that write one log as if each were alone: of each number one's batch is there for good, and
/// both hear which.
fn rivals(sh: &Shared, me: u8, seed: u64) {
    let l = log(&name("c"), "w", 1);
    let mut n = 0;
    at_any(sh, seed, |to, rng| {
        let a = to.ask(Kind::Append, &encode_append(1, &batch(&l, n, 1, me)))?;
        let won = match parse_frame_ack(&a)?.status {
            AckStatus::Ok | AckStatus::Duplicate => me,
            AckStatus::Conflict => 1 - me,
            AckStatus::Rejected if sh.takes => {
                n += 1;
                // (it is behind what retention took, and is told so)
                sh.went(format!("rivals {me}"));
                return Ok(());
            }
            AckStatus::Unknown => bail!("not known"),
            s => panic!("Content: {n} is {s:?}"),
        };
        let was = *sh.book().won.entry(n).or_insert(won);
        assert_eq!(was, won, "Content: {n} was told to be another's");
        sh.went(format!("rivals {me}"));
        n += 1;
        sh.rest(rng);
        Ok(())
    });
}

/// Writes a stream, deletes it, and writes it anew: what was deleted takes nothing any more.
fn deletes(sh: &Shared, seed: u64) {
    let (mut of, mut epoch, mut n) = (0, 1, 0);
    at_any(sh, seed, |to, rng| {
        let name = name(&format!("d{of}"));
        let put = |to: &mut To, e, n| {
            let f = to.ask(
                Kind::Append,
                &encode_append(1, &batch(&log(&name, "w", e), n, 1, 0)),
            )?;
            Ok::<_, anyhow::Error>(parse_frame_ack(&f)?.status)
        };
        if rng.random_bool(0.8) {
            match put(to, epoch, n)? {
                AckStatus::Ok | AckStatus::Duplicate => {
                    n += 1;
                    if let Some(f) = sh.book().floors.get_mut(&name) {
                        f.1 = n;
                    }
                }
                AckStatus::Unknown => bail!("not known"),
                AckStatus::Rejected if sh.takes => n += 1,
                s => panic!("Deleted: {epoch} {n} is {s:?}"),
            }
        } else if n > 0 {
            let f = to.control(&Control::Delete {
                stream: name.clone(),
            });
            // (one that is not answered may be done or not, and may still come: another stream)
            let Ok(ControlResp::Deleted { epoch: floor }) =
                f.and_then(|f| ControlResp::decode(&f.body))
            else {
                sh.book().floors.remove(&name);
                (of, epoch, n) = (of + 1, 1, 0);
                bail!("not known");
            };
            assert!(
                floor > epoch,
                "Deleted: {epoch} was there, and the floor is {floor}"
            );
            let (old, at) = (epoch, n);
            (epoch, n) = (floor, 0);
            let mut b = sh.book();
            b.floors.insert(name.clone(), (floor, 0));
            b.gone.push((name.clone(), floor, world::now()));
            drop(b);
            let s = put(to, old, at)?;
            let ok = matches!(s, AckStatus::Rejected | AckStatus::Unknown);
            assert!(ok, "Deleted: {old} {at} is {s:?}, and the floor is {floor}");
            sh.went("deletes");
        }
        nap(rng.random_range(0..=sh.rests));
        Ok(())
    });
}

/// Reads what was deleted `LEASE` ago and before, of any node: one that is cut off, or stood still.
fn lapses(sh: &Shared, seed: u64) {
    at_any(sh, seed, |to, rng| {
        nap(rng.random_range(0..200));
        // (a clock may be a little slow)
        let old = world::now().saturating_sub((crate::core::LEASE + 100) * MS);
        let last = (sh.book().gone.iter()).rfind(|g| g.2 < old).cloned();
        let Some((stream, floor, _)) = last else {
            return Ok(());
        };
        let c = Control::ReadCursor {
            stream: stream.clone(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let f = to.control(&c)?;
        ensure!(f.kind == Kind::Batches, "{:?}", f.body);
        for b in unframed(f.body) {
            let epoch = Batch::parse(b)?.id.log.epoch;
            assert!(
                epoch >= floor,
                "Lease: {stream} shows {epoch}, below {floor}"
            );
        }
        sh.went("lapses");
        Ok(())
    });
}

/// Commits a reader's position, and asks for it.
fn places(sh: &Shared, seed: u64) {
    let mut g = 0;
    at_any(sh, seed, |to, rng| {
        let (group, stream) = ("g".to_string(), stream(0));
        if rng.random_bool(0.5) {
            g += 1;
            let c = Control::Commit {
                missed: vec![],
                group,
                stream,
                cursor: vec![("w0".into(), 1, g)],
                generation: g,
            };
            let f = to.control(&c)?;
            ensure!(f.kind == Kind::ControlResp, "{:?}", f.body);
            sh.book().place = g;
            sh.went("commits");
        } else {
            let f = to.control(&Control::Position { group, stream })?;
            if f.kind == Kind::ControlResp
                && let ControlResp::Cursor {
                    cursor, generation, ..
                } = ControlResp::decode(&f.body)?
            {
                assert!(
                    generation <= g,
                    "Place: {generation} was never committed, {g} was"
                );
                let of = cursor.map_or(0, |c| c[0].2);
                assert_eq!(of, generation, "Place: another's");
                sh.went("asks its place");
                sh.book().did[3] += 1;
            }
        }
        nap(rng.random_range(1..200));
        Ok(())
    });
}

/// What an operator asks of a cell, of any node and at any time. A node answers, or says in words why
/// not.
fn operates(sh: &Shared, seed: u64) {
    at_any(sh, seed, |to, rng| {
        let acked = sh.book().acked.clone();
        let what = rng.random_range(0..ASKS.len());
        let s = stream(rng.random_range(0..2));
        let c = match what {
            0 => Control::Status,
            1 => Control::Nodes { stream: s.clone() },
            2 => Control::Streams {
                prefix: name("s"),
                after: String::new(),
                limit: 10,
                local: false,
                have: None,
            },
            3 => Control::Ends { stream: s.clone() },
            4 => Control::Latest { stream: name("c") },
            5 => Control::Stored { prefix: name("s") },
            _ => Control::Repair,
        };
        let f = to.control(&c)?;
        ensure!(f.kind == Kind::ControlResp, "{:?}", f.body);
        match ControlResp::decode(&f.body)? {
            ControlResp::Status(s) => assert!(s.node_id < NODES as u32, "{s:?}"),
            // (an SDK counts them: each, whoever is away)
            ControlResp::Nodes { nodes, follows, .. } => {
                let ids: BTreeSet<_> = nodes.iter().map(|m| m.id).collect();
                assert!(ids == (0..NODES as u32).collect(), "{nodes:?}");
                // (and goes to the leader that it names, of these)
                let f = follows.expect("a cell's node says whom it follows");
                assert!(f.leader.is_none_or(|l| ids.contains(&l)), "{f:?}");
            }
            // (the whole cell's: all that was acknowledged before it was asked)
            ControlResp::Streams { names, more, .. } => {
                assert!(!more && names.is_sorted(), "{names:?}");
                for (w, n) in acked.iter().enumerate().filter(|a| *a.1 > 0) {
                    if names.contains(&stream(w)) {
                        continue;
                    }
                    // (or retention took all of that, and then this node reads none of it)
                    assert!(sh.takes, "Acked: {names:?} lacks {w}'s");
                    let f = to.control(&Control::Ends { stream: stream(w) })?;
                    let ControlResp::Ends { ends, .. } = ControlResp::decode(&f.body)? else {
                        bail!("{:?}", f.body);
                    };
                    let its = format!("w{w}");
                    for (_, _, first, _) in ends.iter().filter(|e| e.0 == its) {
                        assert!(first >= n, "Acked: {names:?} lacks {w}'s, of {first} on");
                    }
                    sh.went("asks for a stream with nothing left");
                }
            }
            ControlResp::Ends { ends, .. } => {
                let sent = sh.book().sent.clone();
                for (w, _, first, end) in ends {
                    let w: usize = w[1..].parse()?;
                    assert!(
                        stream(w) == s && first <= end && end <= sent[w],
                        "{w} of {s}"
                    );
                }
            }
            ControlResp::Latest { floor, .. } => assert_eq!(floor, 0),
            ControlResp::Stored { streams, bytes } => {
                assert!(
                    streams <= 2 && (streams > 0 || bytes == 0),
                    "{streams} {bytes}"
                );
            }
            ControlResp::Repair { errors, .. } => ensure!(errors.is_empty(), "{errors:?}"),
            r => panic!("{c:?} was answered {r:?}"),
        }
        sh.went(ASKS[what]);
        nap(rng.random_range(1..100));
        Ok(())
    });
}
const ASKS: [&str; 7] = [
    "asks status",
    "asks nodes",
    "asks streams",
    "asks ends",
    "asks latest",
    "asks stored",
    "asks repair",
];

/// Moves the tenant there and back: a run may die at any step, and is then run again or given up. (Of
/// a log that nothing is taken from few moves are made: each writes it all again)
fn moves(sh: &Shared, seed: u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let (mut token, mut done, mut after) = (0, 0, false);
    // (a stream that many owned has more to say of itself than a move takes: the tenant stays)
    let mut stays = false;
    let mut told = false;
    // (since when no cell takes its writes)
    let shut = std::cell::Cell::new(None);
    let cell = |of: usize, healed: bool| {
        let nodes = (0..NODES).map(|n| world::at(of * OTHER + n + 1, PORT).to_string());
        let mut c = crate::mover::Cell::new(nodes.collect(), "own".into());
        if !healed {
            (c.wait, c.patience) = (Duration::from_secs(1), Duration::from_secs(3));
        }
        c
    };
    while !sh.ends() {
        let healed = sh.healed.load(Relaxed);
        if stays || done >= 4 && (!healed || after) {
            if stays {
                sh.went("moves");
                // (in the seed's line: how many end so)
                (!told).then(|| sh.went("stays"));
                told = true;
            }
            nap(50);
            continue;
        }
        nap(rng.random_range(1..1_000));
        let from = home();
        let mut run = |rng: &mut StdRng, f: &mut dyn FnMut(&mut Mover) -> Result<()>| {
            token += 1;
            let healed = sh.healed.load(Relaxed);
            let mut left = match !healed && rng.random_bool(0.7) {
                true => rng.random_range(0..40),
                false => u32::MAX,
            };
            let r = f(&mut Mover {
                tenant: "acme".into(),
                prefixes: TENANT.map(Into::into).into(),
                token,
                src: cell(from, healed),
                dst: cell(1 - from, healed),
                told: &mut |what| {
                    if what == "fence" {
                        shut.set(shut.get().or(Some(world::now())));
                    }
                    left = left.checked_sub(1).context("killed")?;
                    Ok(())
                },
            });
            let how = r.as_ref().map_err(|e| format!("{e:#}"));
            say!("run {token} of the mover, from cell {from}: {how:?}");
            nap(rng.random_range(1..200));
            r
        };
        // (till it is through or given up: what a run left undone the next one finds)
        shut.set(None);
        let through = loop {
            let on = !stays && rng.random_bool(0.7);
            let r = run(&mut rng, &mut |m| match on {
                true => m.run().map(|_| ()),
                false => m.back(),
            });
            match r {
                Ok(()) => break on,
                Err(e) => {
                    let e = e.to_string();
                    stays |= e.contains("too many writers' logs");
                    assert!(
                        !stays || !e.contains("too many") || e.contains(&name("own")),
                        "Moves: {e}"
                    );
                }
            }
        };
        // (whichever run fenced it, and since the faults ended)
        if let (Some(t), true) = (shut.get(), sh.healed.load(Relaxed)) {
            let ms = (world::now() - sh.healed_at.load(Relaxed).max(t)) / MS;
            assert!(ms < HEALS, "Alive: it was in neither cell for {ms} ms");
        }
        if through {
            MOVED.fetch_add(1, Relaxed);
            sh.went("moves");
            (done, after) = (done + 1, healed);
        }
        let mut last = |m: &mut Mover| {
            if through {
                // (the others write on: the archive has all there is now a while later)
                m.retire(0, Duration::from_secs(30))
            } else {
                m.forget()
            }
        };
        while run(&mut rng, &mut last).is_err() {}
    }
}

// ---- the nodes ----

/// An archive that is slow, is away now and then, and may have all it was given and not say so. What
/// it is given it has at once: a node that ends in the middle is one that did not say so.
fn archive(age: u64, fails: f64, seed: u64, healed: Arc<AtomicBool>) -> (Archived, Bucket) {
    let bucket = Bucket::default();
    let (b, rng) = (bucket.clone(), Mutex::new(StdRng::seed_from_u64(seed)));
    let puts = move |s: &crate::archive::Sealed| {
        let fails = if healed.load(Relaxed) { 0.0 } else { fails };
        let (slow, how) = {
            let mut r = rng.lock().unwrap();
            let slow = [2, 100, 3_000][r.random_range(0..3)];
            (
                r.random_range(0..slow),
                r.random_bool(fails).then(|| r.random_bool(0.5)),
            )
        };
        nap(slow);
        ensure!(how != Some(false), "the bucket is away");
        let (h, t) = s.table()?;
        let of = [0, 1].map(|w| crate::mv::Pull::since(&t, &stream(w), s.first - 1));
        let of: Vec<_> = of.into_iter().flatten().collect();
        let got = crate::mv::pull(&of, &s.segs, &s.store, usize::MAX)?;
        let of = crate::mv::chunks(&got, 0).context("no chunks")?;
        let all: Vec<_> = of.iter().flat_map(|c| &c.recs).map(|r| r.ident).collect();
        b.lock().unwrap().extend(all);
        ensure!(how.is_none(), "it has all, and its answer was lost");
        Ok(crate::archive::Put {
            last: h.upto,
            chunks: 1,
            index: vec![],
        })
    };
    (Some((age, Arc::new(puts))), bucket)
}

struct Machine {
    cfg: NodeConfig,
    archive: Archived,
    /// How its run ended, if it did.
    ended: Arc<Mutex<Option<Ended>>>,
    leave: Arc<AtomicBool>,
    /// Once it is to stop: its process ends then, whatever it still does (`serve` in main.rs).
    till: u64,
    up: bool,
    /// Since it was started, a certificate was there without its key.
    odd: bool,
    /// Its disk's size; 0: it does not say.
    disk: Arc<AtomicU64>,
    rec: Recorder,
}

impl Machine {
    fn start(&mut self, h: usize) {
        world::light(h);
        self.ended = Arc::default();
        self.leave = Arc::default();
        let (cfg, ended, leave) = (self.cfg.clone(), self.ended.clone(), self.leave.clone());
        let (of, dir) = (self.disk.clone(), cfg.data_dir.clone());
        let archive = self.archive.clone();
        let room = move || {
            let of = Some(of.load(Relaxed)).filter(|&n| n > 0)?;
            Some(of.saturating_sub(leader0_export::disk::du(&dir)))
        };
        let run = move || {
            let stop = || {
                if leave.load(Relaxed) {
                    Stop::Drained
                } else {
                    Stop::No
                }
            };
            let r = run(cfg, Shares::default(), stop, Arc::new(room), archive);
            *ended.lock().unwrap() = Some(r);
        };
        world::on(h, || std::thread::spawn(run));
        self.up = true;
    }
}

/// The file is of the world's time: the system's is another in each run.
fn seen_at(p: &std::path::Path) {
    let f = std::fs::File::options().write(true).open(p).unwrap();
    f.set_modified(std::time::UNIX_EPOCH + Duration::from_nanos(world::now()))
        .unwrap();
}

/// Puts a file in the place of another, as an operator does.
fn put(p: &std::path::Path, b: String) {
    let new = p.with_extension("new");
    std::fs::write(&new, b).unwrap();
    seen_at(&new);
    std::fs::rename(new, p).unwrap();
}

struct Cells {
    /// Its nodes are the hosts past this one.
    base: usize,
    at: Vec<Machine>,
    rng: StdRng,
    /// How many disks were lost, and which of them is not made good.
    turns: usize,
    lost: Option<usize>,
    losses: Arc<AtomicU64>,
    /// The node whose disk says that it synced, and most times did not; and whether that came out.
    liar: Option<usize>,
    lied: bool,
    down: Vec<(u64, usize)>,
    /// Pairs of a certificate and its key to come, and a key whose certificate is there already.
    renews: Vec<[String; 2]>,
    torn: Option<String>,
    pub did: BTreeMap<String, usize>,
}

impl Cells {
    fn new(base: usize, dir: PathBuf, plan: &Plan, archive: Archived, rng: StdRng) -> Cells {
        let mut renews = vec![];
        let tls = plan.tls.then(|| {
            let at = dir.join("tls");
            std::fs::create_dir_all(&at).unwrap();
            let of = (0..NODES).map(|i| world::at(base + i + 1, PORT).ip().to_string());
            let (c, more) = crate::tls::model::issued(&at, of.collect(), 4);
            renews = more;
            seen_at(&c.cert);
            seen_at(&c.key);
            let _ = DIALS.set(Tls::open(&c).unwrap());
            c
        });
        let scheme = if plan.tls { "tls" } else { "tcp" };
        let one = |i: usize| {
            let at = dir.join(format!("n{}", base + i));
            std::fs::create_dir_all(&at).unwrap();
            let mut c =
                NodeConfig::single(i as u32, &format!("domain-{i}"), at.clone(), "own".into());
            c.retention_ms = Some(YEAR);
            c.listen_tcp = Some(world::at(base + i + 1, PORT));
            c.listen_metrics = Some(world::at(base + i + 1, PORT + 1));
            c.peers = (0..NODES)
                .filter(|&j| j != i)
                .map(|j| PeerConfig {
                    group: None,
                    id: j as u32,
                    domain: format!("domain-{j}"),
                    addr: format!("{scheme}://{}", world::at(base + j + 1, PORT)),
                })
                .collect();
            c.tls = tls.clone();
            c.target_copies = 2;
            c.rpc_timeout_ms = 2000;
            c.segment_size = plan.segment;
            c.retention_interval_ms = 50;
            c.retention_bytes = plan.retention;
            if plan.keeps.is_some() {
                let s = StreamConfig {
                    retention_bytes: plan.keeps,
                    ..Default::default()
                };
                c.streams.insert(stream(1), s);
            }
            c.peer_token = Some("peers".into());
            Machine {
                cfg: c,
                archive: archive.clone(),
                ended: Arc::default(),
                leave: Arc::default(),
                till: 0,
                up: false,
                odd: false,
                disk: Arc::default(),
                rec: Recorder::new(&at),
            }
        };
        let at = (0..NODES).map(one).collect();
        Cells {
            base,
            at,
            rng,
            turns: 0,
            lost: None,
            losses: Arc::default(),
            liar: None,
            lied: false,
            down: vec![],
            renews,
            torn: None,
            did: BTreeMap::new(),
        }
    }

    /// The node ends where it is, with its machine or alone, and is up again later.
    fn kill(&mut self, n: usize, power: bool) {
        world::kill(self.base + n + 1, power);
        self.at[n].up = false;
        // (it may have ended by itself just before)
        let r = self.at[n].ended.lock().unwrap().take();
        r.iter().for_each(|r| _ = self.may_end(n, r));
        let most = [100, 1_000, 5_000][self.rng.random_range(0..3)];
        let t = world::now() + self.rng.random_range(1..most) * MS;
        self.down.push((t, n));
    }

    /// A node that lost power has what its disk kept.
    fn dark(&mut self, all: &[usize]) {
        let order = [Kept::One, Kept::Each, Kept::Any][self.rng.random_range(0..3)];
        let more = [0.0, 0.5, 1.0][self.rng.random_range(0..3)];
        for &n in all {
            self.kill(n, true);
            if let Some(d) = self.at[n].rec.differs() {
                panic!("the notes of node {n}'s disk lack a call: {d}");
            }
            let i = self.at[n].rec.now().lost(order, more, &mut self.rng);
            self.at[n].rec.put(&i);
        }
    }

    fn start(&mut self, n: usize) {
        if self.liar == Some(n) {
            self.at[n].rec.lying();
        }
        self.at[n].odd = self.torn.is_some();
        self.at[n].start(self.base + n + 1);
    }

    /// Node `n` ended by itself, and may: it was told to, or its disk failed it and it says how, or
    /// the disk had lied. Whether it is one of the latter.
    fn may_end(&self, n: usize, r: &Ended) -> (bool, bool) {
        let m = &self.at[n];
        let left = m.leave.load(Relaxed) && matches!(r, Ok(None));
        let said = match r {
            Err(e) | Ok(Some(e)) => format!("{e:#}"),
            Ok(None) => String::new(),
        };
        let of = |e: i32| said.contains(&std::io::Error::from_raw_os_error(e).to_string());
        let failed = m.rec.failed().into_iter().any(of);
        // (what is wrong with its files it says, and its operator has it join anew)
        let wrong = self.lied && self.liar == Some(n) && !said.is_empty();
        // (it starts on no certificate that is not its key's: started again it finds both)
        let torn = m.odd && said.contains("the node's certificate and key");
        assert!(left || failed || wrong || torn, "node {n} ended: {r:?}");
        (failed, wrong)
    }

    /// What ended by itself, and may; and what is to be up again.
    fn look(&mut self) {
        for n in 0..NODES {
            let m = &self.at[n];
            let over = m.up && m.leave.load(Relaxed) && world::now() > m.till;
            if over && m.ended.lock().unwrap().is_none() {
                self.kill(n, false);
            }
            let Some(r) = self.at[n].ended.lock().unwrap().take() else {
                continue;
            };
            let (failed, wrong) = self.may_end(n, &r);
            let m = &mut self.at[n];
            m.up = false;
            world::kill(self.base + n + 1, false);
            // (a sync that failed: what it was to keep may be gone, as with the power)
            if wrong {
                m.rec.put(&crate::disk::Image::new());
                *self.did.entry("Wrong".into()).or_default() += 1;
            } else if failed {
                let i = m.rec.now().lost(Kept::Each, 0.5, &mut self.rng);
                m.rec.put(&i);
            }
            self.down
                .push((world::now() + self.rng.random_range(1..2_000) * MS, n));
        }
        let now = world::now();
        let (due, later) = std::mem::take(&mut self.down)
            .into_iter()
            .partition(|d| d.0 <= now);
        self.down = later;
        let due: Vec<(u64, usize)> = due;
        for (_, n) in due {
            self.start(n);
        }
    }

    fn links(&mut self, f: impl Fn(usize, usize) -> bool) {
        for a in 0..NODES {
            for b in 0..NODES {
                if a != b {
                    world::cut(self.base + a + 1, self.base + b + 1, f(a, b));
                }
            }
        }
    }

    /// A page of a node's metrics' port.
    fn metric(&self, n: usize, name: &str) -> Option<u64> {
        let mut s = Tcp::connect_timeout(
            &world::at(self.base + n + 1, PORT + 1),
            Duration::from_secs(2),
        )
        .ok()?;
        s.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
        write!(s, "GET /metrics HTTP/1.1\r\n\r\n").ok()?;
        let mut p = String::new();
        s.read_to_string(&mut p).ok()?;
        let v = p
            .lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(' '))?;
        v.parse().ok()
    }

    /// The disk that came for one lost is made good: the node says that it knows all there is, which
    /// only a member under its own name can, and every node applied what it had by then.
    fn good(&mut self) {
        let Some(n) = self.lost else { return };
        let member = || {
            let mut to = reach_at(self.base + n, 1_000)?;
            let c = Control::Position {
                group: "none".into(),
                stream: "none".into(),
            };
            (to.control(&c).ok()?.kind == Kind::ControlResp).then_some(())?;
            self.metric(n, "leader0_applied_entry")
        };
        if !self.at.iter().all(|m| m.up) {
            return;
        }
        let Some(upto) = member() else { return };
        if (0..NODES).all(|m| {
            self.metric(m, "leader0_applied_entry")
                .is_some_and(|a| a >= upto)
        }) {
            self.lost = None;
        }
    }

    fn fault(&mut self, f: Fault) {
        self.look();
        let n = self.rng.random_range(0..NODES);
        let up = self.at[n].up;
        match f {
            Kill if up => self.kill(n, false),
            Power if up => self.dark(&[n]),
            PowerAll => {
                let up: Vec<_> = (0..NODES).filter(|&n| self.at[n].up).collect();
                self.dark(&up);
            }
            Cut => {
                let m = (n + 1) % NODES;
                world::cut(self.base + n + 1, self.base + m + 1, true);
                world::cut(self.base + m + 1, self.base + n + 1, true);
            }
            CutOneWay => {
                let m = (n + self.rng.random_range(1..NODES)) % NODES;
                world::cut(self.base + n + 1, self.base + m + 1, true);
            }
            Alone => self.links(|a, b| a == n || b == n),
            Heal => self.links(|_, _| false),
            Pause => {
                let most = [50, 500, 5_000][self.rng.random_range(0..3)];
                world::pause(self.base + n + 1, self.rng.random_range(1..most) * MS);
            }
            Clock => {
                let off = [100, 60_000, 90_000_000][self.rng.random_range(0..3)];
                world::skew(
                    self.base + n + 1,
                    self.rng.random_range(-off..off),
                    self.rng.random_range(-50_000..50_000),
                );
            }
            Lag => {
                let m = (n + self.rng.random_range(1..NODES)) % NODES;
                let lo = [20 * US, MS, 50 * MS][self.rng.random_range(0..3)];
                world::lag(
                    self.base + n + 1,
                    self.base + m + 1,
                    lo,
                    lo * self.rng.random_range(2..10),
                );
            }
            Reset => world::reset(self.base + n + 1, self.base + (n + 1) % NODES + 1),
            Slow => {
                let one = self.rng.random_range(5..200);
                let most = [5, 100, 1_000][self.rng.random_range(0..3)] * MS;
                world::with(|w| w.disk.stall = (one, most));
            }
            SyncFails if up => {
                self.at[n].rec.fails(true);
            }
            NoRoom if up => self.at[n].rec.full(),
            Full => {
                let d = &self.at[n].disk;
                let had = leader0_export::disk::du(&self.at[n].cfg.data_dir);
                let full = d.load(Relaxed) == 0;
                d.store(
                    if full {
                        had + self.rng.random_range(1..4 << 20)
                    } else {
                        0
                    },
                    Relaxed,
                );
            }
            Lost if up && self.lost.is_none() && self.at.iter().all(|m| m.up) => {
                self.kill(n, true);
                self.at[n].rec.put(&crate::disk::Image::new());
                self.lost = Some(n);
                self.turns += 1;
                self.losses.fetch_add(1, Relaxed);
            }
            Drain if up => {
                let m = &mut self.at[n];
                if !m.leave.swap(true, Relaxed) {
                    m.till = world::now() + m.cfg.drain_timeout_ms * MS;
                }
            }
            Renew if self.at[0].cfg.tls.is_some() => self.renew(),
            _ => return,
        }
        *self.did.entry(format!("{f:?}")).or_default() += 1;
    }

    /// What an operator runs on the machine of node `n`, which is stopped.
    fn command<T: Send + 'static>(
        &self,
        n: usize,
        f: impl FnOnce(NodeConfig) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        world::light(self.base + n + 1);
        let cfg = self.at[n].cfg.clone();
        let r = world::on(self.base + n + 1, || std::thread::spawn(move || f(cfg))).join();
        world::kill(self.base + n + 1, false);
        r.unwrap()
    }

    /// All lose power, two of them their disks, and an operator makes the cell again from the third.
    /// It has all: every node did.
    fn made_again(&mut self, sh: &Shared) {
        let n = self.rng.random_range(0..NODES);
        let others: Vec<_> = (0..NODES).filter(|&m| m != n).collect();
        // (refused while another node answers, whatever else is so)
        self.look();
        if self.at.iter().all(|m| m.up) {
            self.kill(n, false);
            let r = self.command(n, |c| form(c, Default::default()));
            let e = format!("{:#}", r.unwrap_err());
            assert!(e.contains("answers at"), "{e}");
        }
        let up: Vec<_> = (0..NODES).filter(|&m| self.at[m].up).collect();
        self.dark(&up);
        self.down.clear();
        // (what an operator asks a new build first: `leader0-node check`)
        for m in 0..NODES {
            let r = self.command(m, |c| super::super::verify(c, Default::default()));
            r.unwrap_or_else(|e| panic!("node {m}'s files do not open: {e:#}"));
        }
        for &m in &others {
            self.at[m].rec.put(&crate::disk::Image::new());
        }
        self.command(n, |c| form(c, Default::default())).unwrap();
        sh.lost.fetch_add(2, Relaxed);
        self.start(n);
        nap(self.rng.random_range(1..2_000));
        others.into_iter().for_each(|m| self.start(m));
        *self.did.entry("Again".into()).or_default() += 1;
    }

    /// The next certificate is put in the last one's place, then its key: a node that looks between
    /// the two goes on with what it had. (All go by the same files)
    fn renew(&mut self) {
        let c = self.at[0].cfg.tls.clone().unwrap();
        self.at.iter_mut().for_each(|m| m.odd = true);
        if self.torn.is_none()
            && let Some([cert, key]) = self.renews.pop()
        {
            put(&c.cert, cert);
            self.torn = Some(key);
            if self.rng.random_bool(0.5) {
                return;
            }
        }
        if let Some(key) = self.torn.take() {
            put(&c.key, key);
        }
    }

    fn heal(&mut self) {
        if self.torn.is_some() {
            self.renew();
        }
        let known = self.rng.random_bool(0.5);
        self.links(|_, _| false);
        let had = |m: &Machine| leader0_export::disk::du(&m.cfg.data_dir);
        let had = self.at.iter().map(had).max().unwrap();
        for n in 0..NODES {
            for m in 0..NODES + 1 {
                world::lag(self.base + n + 1, self.base + m + 1, 20 * US, 300 * US);
            }
            // (of a size that nobody knows, or with room for what comes till the end and for a peer's
            // copy, which may be of far more than a node has that was away: what an owner's checkpoint
            // keeps has no bound)
            let m = &self.at[n];
            let most = if known { 2 * had + (1 << 30) } else { 0 };
            m.disk.store(most, Relaxed);
            m.rec.fails(false);
        }
        world::with(|w| w.disk.stall = (0, 0));
        world::window(1 << 20);
    }
}

/// Reads one writer's log from any number of it, and a stream by its events' time.
fn looks(sh: &Shared, seed: u64) {
    at_any(sh, seed, |to, rng| {
        let w = rng.random_range(0..sh.book().sent.len());
        let sent = sh.book().sent[w];
        let from = rng.random_range(0..=sent);
        let l = log(&stream(w), &format!("w{w}"), 1);
        if rng.random_bool(0.7) {
            for b in log_from(to, &l, from, rng.random_range(1..200_000))? {
                let at = Batch::parse(b.clone())?.id.first_seq;
                assert!(at >= from, "Order: writer {w}: {at} is read from {from} on");
                assert!(
                    b == nth(w, at, sh.size),
                    "Order: writer {w}: {at} is another"
                );
            }
        } else {
            let limit = rng.random_range(1..50);
            let c = Control::Read {
                stream: stream(w),
                from_time_us: from,
                limit,
            };
            let f = to.control(&c)?;
            ensure!(f.kind == Kind::ControlResp, "{:?}", f.body);
            let ControlResp::Read { events, .. } = ControlResp::decode(&f.body)? else {
                bail!("no read");
            };
            let order = |e: &Event| (e.event_time_us, e.writer.clone(), e.seq);
            assert!(events.len() <= limit as usize && events.is_sorted_by_key(order));
            for e in events {
                let w = e.writer[1..].parse()?;
                assert!(e.event_time_us >= from && e.seq < sh.book().sent[w]);
                let b = Batch::parse(nth(w, e.seq, sh.size))?.try_events()?;
                assert!(
                    e.payload == b[0].payload,
                    "Order: writer {w}: {} is another",
                    e.seq
                );
            }
        }
        sh.book().did[2] += 1;
        sh.went("looks");
        nap(rng.random_range(1..100));
        Ok(())
    });
}

/// The batches of log `l` that a node has from number `from` on, with none missing between.
fn log_from(to: &mut To, l: &LogId, from: u64, max_bytes: u32) -> Result<Vec<Bytes>> {
    let c = Control::FetchLog {
        log: l.clone(),
        from_seq: from,
        max_bytes,
        times: false,
        end: None,
    };
    let f = to.control(&c)?;
    ensure!(f.kind == Kind::Batches, "{:?}", f.body);
    Ok(unframed(f.body))
}

/// All of log `l` that a node has, from its start.
fn whole(to: &mut To, l: &LogId) -> Result<Vec<Bytes>> {
    let (mut all, mut from) = (vec![], 0);
    loop {
        let got = log_from(to, l, from, 1 << 20)?;
        let Some(last) = got.last() else {
            return Ok(all);
        };
        from = Batch::parse(last.clone())?.end_seq();
        all.extend(got);
    }
}

/// `Content`, `Owner` and `Deleted` of what the node of `to` has, and what it has of those streams.
fn kept(sh: &Shared, to: &mut To, out: &mut Vec<String>) -> Result<()> {
    let c = whole(to, &log(&name("c"), "w", 1))?;
    let had: Vec<u64> = c
        .iter()
        .map(|b| Batch::parse(b.clone()).unwrap().id.first_seq)
        .collect();
    let won = sh.book().won.clone();
    for (n, b) in had.iter().zip(&c) {
        let of = |me| batch(&log(&name("c"), "w", 1), *n, 1, me);
        // (one that nobody was told of: a node has it all the same)
        let ok = won
            .get(n)
            .map_or(*b == of(0) || *b == of(1), |&me| *b == of(me));
        assert!(ok, "Content: {n} is not the one that both were told of");
    }
    for n in won.keys().filter(|_| !sh.takes) {
        ensure!(had.contains(n), "Acked: c's {n} is not there");
    }
    out.push(format!("c {:?}", had.last()));

    let f = to.control(&Control::Owned {
        stream: name("own"),
    })?;
    ensure!(f.kind == Kind::ControlResp, "{:?}", f.body);
    let ControlResp::Copy { fence, held, .. } = ControlResp::decode(&f.body)? else {
        bail!("no owned stream");
    };
    let (len, claimed) = {
        let b = sh.book();
        (b.len, b.claimed)
    };
    ensure!(
        held >= len && fence >= claimed,
        "Acked: {len} events owned by {claimed}, and it has {held} by {fence}"
    );
    let mut has = std::collections::HashMap::new();
    for epoch in sh.epochs() {
        for b in whole(to, &log(&name("own"), OWNER, epoch))? {
            for e in Batch::parse(b)?.try_events()? {
                has.insert(e.seq, Bytes::copy_from_slice(&e.payload));
            }
        }
    }
    for (n, x) in &sh.book().owned {
        let same = has.get(n).map_or(sh.takes, |h| h == x);
        assert!(same, "Owner: event {n} is not there, or another");
    }
    out.push(format!("own {held} {fence}"));

    let floors = sh.book().floors.clone();
    for (name, (floor, next)) in floors {
        for epoch in 1..floor {
            let old = log_from(to, &log(&name, "w", epoch), 0, 1 << 20)?;
            assert!(
                old.is_empty(),
                "Deleted: {name} shows {epoch}, below {floor}"
            );
        }
        let has = whole(to, &log(&name, "w", floor))?.len() as u64;
        ensure!(sh.takes || has >= next, "Acked: {name} has {has} of {next}");
    }
    Ok(())
}

/// Every event of every stream as node `n` has it: each log's first and next, and the owned
/// stream's and the position's state.
fn state(sh: &Shared, n: usize) -> Result<Vec<String>> {
    let mut to = reach_at(n, 2_000).context("no answer")?;
    let mut out = vec![];
    for s in [stream(0), stream(1)] {
        let (mut next, mut holes) = (HashMap::new(), HashMap::new());
        let mut here = BTreeSet::new();
        loop {
            let c = Control::ReadCursor {
                stream: s.clone(),
                cursor: cursor(&next),
                max_bytes: 1 << 20,
                times: false,
            };
            let f = to.control(&c)?;
            if f.kind != Kind::Batches {
                bail!("{:?}", f.body);
            }
            let got = unframed(f.body);
            if got.is_empty() {
                break;
            }
            for b in &got {
                let id = Batch::parse(b.clone())?.id;
                let first = *holes.entry(id.log.writer.clone()).or_insert(id.first_seq);
                let hole = next.get(&id.log.writer).is_some_and(|&n| n < id.first_seq);
                // (retention takes the log's start: what is left out is before all that is left,
                // but for what came in another order than its numbers')
                ensure!(
                    !hole || id.first_seq < first + 16,
                    "Order: {next:?} was read, then {id:?}, and {first} was the first"
                );
                here.insert((id.log.writer, id.first_seq));
                follows(sh, &mut to, &mut next, b)?;
            }
        }
        if let Some(b) = &sh.bucket {
            // (of a stream that keeps some past the log too)
            let (acked, b) = (sh.book().acked.clone(), b.lock().unwrap());
            for (w, &most) in acked.iter().enumerate().filter(|x| stream(x.0) == s) {
                let gone = |&n: &u64| {
                    !here.contains(&(format!("w{w}"), n))
                        && !b.contains(&crate::op::ident(&nth(w, n, sh.size)))
                };
                let gone = (0..most).find(gone);
                ensure!(
                    gone.is_none(),
                    "Stored: {gone:?} of {w} is neither here nor there"
                );
            }
        }
        let f = to.control(&Control::CursorAt {
            stream: s.clone(),
            time_ms: u64::MAX,
            settled: false,
        })?;
        if f.kind != Kind::ControlResp {
            bail!("{:?}", f.body);
        }
        let ControlResp::Cursor {
            cursor: Some(mut ends),
            ..
        } = ControlResp::decode(&f.body)?
        else {
            bail!("no cursor")
        };
        ends.sort();
        // (all that is there was read, but what retention took)
        ensure!(
            sh.takes || ends == cursor(&next),
            "{s}: {ends:?} are there, and {next:?} was read"
        );
        let next = ends;
        let f = to.control(&Control::Ends { stream: s.clone() })?;
        ensure!(f.kind == Kind::ControlResp, "{:?}", f.body);
        let ControlResp::Ends { mut ends, .. } = ControlResp::decode(&f.body)? else {
            bail!("no ends");
        };
        ends.sort();
        // (`agree` looks for a stream's line by its place)
        out.push(format!("{s} {next:?} {ends:?}"));
    }
    let c = Control::Position {
        group: "g".into(),
        stream: stream(0),
    };
    let f = to.control(&c)?;
    ensure!(f.kind == Kind::ControlResp, "{:?}", f.body);
    let r = ControlResp::decode(&f.body)?;
    let place = sh.book().place;
    let at = matches!(r, ControlResp::Cursor { generation, .. } if generation >= place);
    ensure!(at, "Place: {place} was committed, and it has {r:?}");
    out.push(format!("{r:?}"));
    kept(sh, &mut to, &mut out)?;
    Ok(out)
}

/// What a client does till the end, with a seed of its own.
type Client = Box<dyn FnOnce(&Shared, u64) + Send>;

/// Scenes: not a seed's faults but the ones of a defect a seed found, in the same world.
/// Its name, what the log keeps, and what is done.
type Scene = (&'static str, Option<u64>, fn(&mut Cells));
const SCENES: [Scene; 5] = [
    ("clock_set_back", None, clock_set_back),
    ("cut_off_and_read", None, cut_off_and_read),
    ("deleted_everywhere", None, deleted_everywhere),
    ("disk_waits", None, disk_waits),
    ("disk_lets_go", Some(4 << 20), disk_lets_go),
];

/// Why: a node that is cut off does not hear of a delete. Whoever still reaches it was shown what was
/// deleted for as long as it was alone; then for `LEASE` after the delete was answered; now the delete
/// is answered once the node's lease is over, and it is read again once it is back.
/// (Not a seed's: few of them delete while a node is alone, and read it so long after)
fn cut_off_and_read(cell: &mut Cells) {
    let read = |n: usize| {
        let c = Control::ReadCursor {
            stream: "s0".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let f = reach_at(n, 5_000)?.control(&c).ok()?;
        (f.kind == Kind::Batches).then(|| unframed(f.body).len())
    };
    until("it takes writes", || {
        let to = reach_at(1, 10_000);
        to.is_some_and(|mut to| to.append(1, &nth(0, 0, 100)).status == AckStatus::Ok)
    });
    until("node 0 has it", || read(0) == Some(1));
    cell.links(|a, b| a == 0 || b == 0);
    until("it is deleted", || {
        let c = Control::Delete {
            stream: "s0".into(),
        };
        let f = reach_at(1, 10_000).and_then(|mut to| to.control(&c).ok());
        let r = f.and_then(|f| ControlResp::decode(&f.body).ok());
        matches!(r, Some(ControlResp::Deleted { .. }))
    });
    let since = world::now();
    loop {
        let at = (world::now() - since) / MS;
        if at > 3 * crate::core::LEASE {
            break;
        }
        match read(0) {
            Some(n) if n > 0 => panic!("Unseen: shown {at} ms after the delete was answered"),
            Some(_) => panic!("it cannot know that it is deleted"),
            None => {}
        }
        nap(20);
    }
    cell.links(|_, _| false);
    until("it is read again", || read(0) == Some(0));
}

/// Why: a reader asks more than one node, and takes what any of them has (R11 of clients/ARCHITECTURE.md):
/// once a delete is answered, no node that is read shows the stream, the one a moment behind
/// included (the `Unseen` invariant of `CellDeleteAck`, crates/models/src/cell_delete_ack.rs).
/// (Not a seed's: a seed reads what was deleted `LEASE` ago)
fn deleted_everywhere(cell: &mut Cells) {
    let read = |n: usize, s: &str| {
        let c = Control::ReadCursor {
            stream: s.into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        let f = reach_at(n, 5_000)?.control(&c).ok()?;
        (f.kind == Kind::Batches).then(|| unframed(f.body).len())
    };
    // (what the leader says reaches one node later than the other)
    for n in 0..NODES {
        world::lag(
            cell.base + n + 1,
            cell.base + (n + 2) % NODES + 1,
            MS,
            30 * MS,
        );
    }
    for k in 0..30 {
        let s = format!("gone{k}");
        let l = log(&s, "w", 1);
        until("it takes writes", || {
            let to = reach_at(k % NODES, 10_000);
            to.is_some_and(|mut to| to.append(1, &big(&l, 0, 100)).status == AckStatus::Ok)
        });
        let c = Control::Delete { stream: s.clone() };
        if k % 3 == 2 {
            // (its answer not read: a floor of another node says that it took effect)
            let Some(mut to) = reach_at(k % NODES, 10_000) else {
                continue;
            };
            to.put(Kind::Control, &serde_json::to_vec(&c).unwrap())
                .unwrap();
            let floor = Control::Floor { stream: s.clone() };
            let n = (k + 1) % NODES;
            let risen = (0..200).any(|_| {
                let f = reach_at(n, 10_000).and_then(|mut to| to.control(&floor).ok());
                let r = f.and_then(|f| ControlResp::decode(&f.body).ok());
                matches!(r, Some(ControlResp::Deleted { epoch: 1.. })) || {
                    nap(10);
                    false
                }
            });
            assert!(risen, "the floor of {s} did not rise");
            for n in 0..NODES {
                let shown = read(n, &s);
                assert!(
                    shown.is_none_or(|b| b == 0),
                    "Unseen: node {n} shows {s} after a floor above 0 was answered"
                );
            }
            continue;
        }
        let f = reach_at(k % NODES, 10_000).and_then(|mut to| to.control(&c).ok());
        let r = f.and_then(|f| ControlResp::decode(&f.body).ok());
        let Some(ControlResp::Deleted { epoch }) = r else {
            continue;
        };
        assert!(epoch > 1, "the floor is {epoch}");
        for n in 0..NODES {
            let shown = read(n, &s);
            assert!(
                shown.is_none_or(|b| b == 0),
                "Unseen: node {n} shows {s} after its delete was answered by node {}",
                k % NODES
            );
        }
        // (and so once a floor, or a delete sent again, says that it took effect)
        let n = (k + 1) % NODES;
        let floor = Control::Floor { stream: s.clone() };
        let ask = |c: &Control| {
            let f = reach_at(n, 10_000).and_then(|mut to| to.control(c).ok());
            f.and_then(|f| ControlResp::decode(&f.body).ok())
        };
        if k % 2 == 0 {
            let said = ask(&floor);
            assert!(
                said.as_ref()
                    .is_none_or(|r| matches!(r, ControlResp::Deleted { epoch: e } if *e == epoch)),
                "{said:?}"
            );
        } else {
            let said = ask(&c);
            assert!(
                matches!(said, None | Some(ControlResp::Deleted { epoch: 0 })),
                "{said:?}"
            );
        }
    }
}

/// Writes `n` batches of about `size` bytes, `rest` ms apart, to a leader whose syncs take `ms` more:
/// it leads on. (On this clock no CPU is waited for. On the machine's own, three times as busy as it
/// has CPUs, one wait in ten was past the 150 ms that a leader is waited for, and another led)
fn leads_on(cell: &mut Cells, ms: u64, (n, size, rest): (u64, usize, u64)) {
    // (as each says: "node 1 leads, in term 1")
    let led = || {
        let said = world::with(|w| w.said.clone());
        let of = |l: &str| {
            Some(l.split_once(" node ")?.1.to_string()).filter(|l| l.contains(" leads, "))
        };
        let of = said.iter().filter_map(|x| x.2.lines().find_map(of));
        of.collect::<Vec<_>>()
    };
    until("each knows who leads", || led().len() >= NODES);
    let was = led().pop();
    let l: usize = was.as_ref().unwrap()[..1].parse().unwrap();
    let mut to = None;
    until("it lets a client in", || {
        to = reach_at(l, 1_000);
        to.is_some()
    });
    let mut to = to.unwrap();
    let _slow = crate::disk::slow(&cell.at[l].cfg.data_dir, Duration::from_millis(ms));
    let first = world::with(|w| w.said.len());
    for i in 0..n {
        let b = big(&log(&stream(0), "w0", ms), i, size);
        assert_eq!(to.append(2, &b).status, AckStatus::Ok);
        nap(rest);
    }
    let since = world::with(|w| w.said[first..].to_vec());
    let lost = since.iter().find(|x| x.2.contains("no node leads"));
    assert!(lost.is_none() && led().pop() == was, "{ms} ms: {lost:?}");
}

/// Why: a disk that syncs for 65 ms now and then, as any does under load, is no dead leader. A cell
/// that changes leaders at each of them stands still twice: for the sync, and for the election.
fn disk_waits(cell: &mut Cells) {
    leads_on(cell, 65, (8, 100, 30));
    leads_on(cell, 100, (8, 100, 50));
}

/// Why: retention syncs too, three times for a segment, and before the round's own sync. (Letting go
/// of one is three syncs in a row, and beginning another five: under the 150 ms for which a leader is
/// waited for)
fn disk_lets_go(cell: &mut Cells) {
    leads_on(cell, 20, (50, 400_000, 0));
    let gone = (0..NODES).filter_map(|n| cell.metric(n, "leader0_retention_oldest_entry"));
    let gone: Vec<_> = gone.collect();
    assert!(
        gone.len() == NODES && gone.iter().all(|&n| n > 20),
        "{gone:?}"
    );
}

/// Why: how long a request waits is by a clock that is never set. One that was asked before the wall
/// clock went an hour back was waited for that hour, and a node told to stop did not till then.
/// (Seeds 167, 212 and 360 found it. It found too that a node which nobody led since it began never
/// was done with what it took)
fn clock_set_back(cell: &mut Cells) {
    let mut to = None;
    until("it takes writes", || {
        to = reach_at(0, 10_000);
        (to.as_mut()).is_some_and(|to| to.append(1, &nth(0, 0, 100)).status == AckStatus::Ok)
    });
    let mut to = to.unwrap();
    cell.links(|a, b| a == 0 || b == 0);
    let id = to
        .put(Kind::Append, &encode_append(1, &nth(0, 1, 100)))
        .unwrap();
    nap(100);
    world::skew(1, -3_600_000, 0);
    let since = world::now();
    let a = parse_frame_ack(&to.answer(id).expect("an answer")).unwrap();
    assert_eq!(a.status, AckStatus::Unknown);
    assert!(
        world::now() - since < 4_000 * MS,
        "it waited longer than rpc_timeout_ms"
    );
    to.put(Kind::Append, &encode_append(1, &nth(0, 2, 100)))
        .unwrap();
    nap(100);
    world::skew(1, -7_200_000, 0);
    cell.at[0].leave.store(true, Relaxed);
    until("it stops", || cell.at[0].ended.lock().unwrap().is_some());
}

/// The run of `seed`, or of a scene, in this process, which ends with it.
fn run_seed(seed: u64, scene: Option<Scene>) -> ! {
    std::panic::set_hook(Box::new(move |p| {
        let (n, h) = world::trace();
        let said = world::with(|w| w.tail(var("CELL_SAY").unwrap_or(80) as usize));
        world::end(
            1,
            &format!("{said}\nseed {seed} failed after {h} turns ({n:016x}): {p}\n"),
        );
    }));
    // (a run's files have the same names each time: another of this seed waits till this one ends)
    let dir = PathBuf::from(format!("/dev/shm/cell-sim/{seed}"));
    std::fs::create_dir_all(dir.parent().unwrap()).unwrap();
    let one = std::fs::File::create(dir.with_extension("lock")).unwrap();
    one.lock().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    world::begin(seed, OTHER + NODES + 1);
    let at = dir.clone();
    // (a thread that the world made: what std draws once a thread is the seed's too)
    let run = move || match scene {
        None => drives(seed, dir.clone()),
        Some((_, retention, f)) => {
            let mut rng = StdRng::seed_from_u64(seed);
            let plan = Plan {
                retention,
                keeps: None,
                segment: 1 << 20,
                ..plan(&mut rng)
            };
            let mut cell = Cells::new(0, dir.clone(), &plan, None, rng);
            (0..NODES).for_each(|n| cell.at[n].start(n + 1));
            f(&mut cell);
            (String::new(), 0)
        }
    };
    let r = std::thread::spawn(run).join();
    let _ = std::fs::remove_dir_all(&at);
    let (n, h) = world::trace();
    let (did, took) = r.unwrap();
    world::end(
        0,
        &format!("seed {seed}: {n:016x}, {h} turns, {took} ms: {did}\n"),
    )
}

fn drives(seed: u64, dir: PathBuf) -> (String, u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let plan = plan(&mut rng);
    MOVES.store(plan.moves, Relaxed);
    world::with(|w| {
        w.disk.sync =
            [(20 * US, 100 * US), (200 * US, 2 * MS), (2 * MS, 20 * MS)][rng.random_range(0..3)];
        w.disk.other = [0.0, 0.05, 0.3][rng.random_range(0..3)];
    });
    world::window([4 << 10, 64 << 10, 1 << 20][rng.random_range(0..3)]);
    let healed = Arc::<AtomicBool>::default();
    let (archive, bucket) = match plan.archive {
        Some((age, fails)) => {
            let (a, b) = archive(age, fails, rng.random(), healed.clone());
            (a, Some(b))
        }
        None => (None, None),
    };
    let sh = Arc::new(Shared {
        bucket,
        book: Mutex::new(Book {
            acked: vec![0; plan.writers],
            sent: vec![0; plan.writers],
            ..Book::default()
        }),
        healed,
        healed_at: AtomicU64::new(0),
        end: AtomicBool::new(false),
        lost: Arc::default(),
        size: plan.size,
        rests: plan.rests,
        // (a run of more finds no more, and takes minutes. Each move writes all there is again)
        many: match (plan.retention, plan.moves) {
            (Some(_), false) => 8_000,
            (Some(_), true) => 3_000,
            (None, false) => (300 * plan.segment / (plan.size as u64 + 500)).min(8_000),
            (None, true) => (100 * plan.segment / (plan.size as u64 + 500)).min(3_000),
        },
        takes: plan.retention.is_some(),
        swaps: rng.random_bool(0.4),
    });
    let mut cells: Vec<Cells> = [0, OTHER][..1 + plan.moves as usize]
        .iter()
        .map(|&base| {
            let own = StdRng::seed_from_u64(rng.random());
            let mut cell = Cells::new(base, dir.clone(), &plan, archive.clone(), own);
            cell.losses = sh.lost.clone();
            cell
        })
        .collect();
    cells[0].liar = rng.random_bool(0.2).then(|| rng.random_range(0..NODES));
    for cell in &mut cells {
        (0..NODES).for_each(|n| cell.start(n));
    }

    let mut clients = vec![];
    let mut host = NODES + 1;
    let mut client = |f: Client| {
        let (sh, seed) = (sh.clone(), rng.random());
        clients.push(world::on(host, || std::thread::spawn(move || f(&sh, seed))));
        host += 1;
    };
    for w in 0..plan.writers {
        client(Box::new(move |sh, seed| writes(sh, w, seed)));
    }
    client(Box::new(|sh, seed| reads(sh, &stream(0), seed)));
    client(Box::new(|sh, seed| reads(sh, &stream(1), seed)));
    client(Box::new(|sh, seed| feeds(sh, &stream(0), seed)));
    client(Box::new(|sh, seed| feeds(sh, &stream(1), seed)));
    client(Box::new(|sh, seed| owns(sh, 0, seed)));
    client(Box::new(|sh, seed| owns(sh, 1, seed)));
    client(Box::new(places));
    client(Box::new(|sh, seed| rivals(sh, 0, seed)));
    client(Box::new(|sh, seed| rivals(sh, 1, seed)));
    client(Box::new(deletes));
    client(Box::new(lapses));
    client(Box::new(looks));
    client(Box::new(operates));
    if plan.moves {
        client(Box::new(moves));
    }

    // the faults
    let all: u32 = plan.rates.iter().sum();
    let until = world::now() + plan.long * MS;
    while world::now() < until {
        nap(rng.random_range(1..=plan.apart));
        for cell in &mut cells {
            cell.look();
            cell.good();
        }
        let of = rng.random_range(0..cells.len());
        let cell = &mut cells[of];
        if all > 0 {
            let mut at = cell.rng.random_range(0..all);
            let i = plan
                .rates
                .iter()
                .position(|&r| {
                    at < r || {
                        at -= r;
                        false
                    }
                })
                .unwrap();
            cell.fault(FAULTS[i]);
        }
    }
    cells.iter_mut().for_each(Cells::heal);
    sh.healed_at.store(world::now(), Relaxed);
    sh.healed.store(true, Relaxed);

    // every client goes on
    let since = world::now();
    let late = |most: u64, what: &str| {
        let ms = (world::now() - since) / MS;
        assert!(ms < most, "Alive: {ms} ms after the faults: {what}");
    };
    let was = {
        let b = sh.book();
        (b.acked.clone(), b.len, b.did, b.went.clone())
    };
    let mut all = vec![
        "reads s0",
        "reads s1",
        "feeds s0",
        "commits",
        "asks its place",
    ];
    all.extend(["rivals 0", "rivals 1", "deletes", "looks"]);
    all.extend(ASKS);
    all.extend((plan.writers > 1).then_some("feeds s1"));
    all.extend(plan.moves.then_some("moves"));
    loop {
        nap(20);
        cells.iter_mut().for_each(Cells::look);
        let b = sh.book();
        let mut each = b.acked.iter().zip(&was.0);
        let on = each.all(|(a, w)| a > w);
        let waits: Vec<_> = (all.iter().copied())
            .filter(|&w| b.went.get(w) <= was.3.get(w))
            .collect();
        let rest = on && b.len > was.1;
        if rest && waits.is_empty() {
            break;
        }
        let what = format!(
            "acked {:?} of {:?}, owned {} of {}, {:?} of {:?}, and none {waits:?}",
            b.acked, was.0, b.len, was.1, b.did, was.2
        );
        drop(b);
        // (a test's pull is small, and some seeds' tenants write faster than it copies: a few passes)
        let moves = rest && waits == ["moves"];
        late(if moves { 4 * HEALS } else { HEALS }, &what);
    }
    let took = (world::now() - since) / MS;
    sh.end.store(true, Relaxed);
    // (one that moves the tenant has it all in one cell first)
    while clients.iter().any(|c| !c.is_finished()) {
        nap(20);
        cells.iter_mut().for_each(Cells::look);
    }
    clients.into_iter().for_each(|c| c.join().unwrap());

    agree(&sh, &mut cells);
    left(&mut cells);
    let cell = home();
    // a disk that lied: its node has less than it told of. The others have all there is by now: that
    // it starts or says what is wrong is its own affair, and nothing may be missing for it
    let own = cells[cell].liar;
    if let Some(n) = own {
        let cell = &mut cells[cell];
        let order = [Kept::One, Kept::Each, Kept::Any][rng.random_range(0..3)];
        let i = cell.at[n].rec.lies().lost(order, 0.0, &mut rng);
        cell.kill(n, true);
        cell.at[n].rec.put(&i);
        cell.lied = true;
        *cell.did.entry("Lied".into()).or_default() += 1;
        agree(&sh, &mut cells);
    } else if rng.random_bool(0.3) {
        cells[cell].made_again(&sh);
        agree(&sh, &mut cells);
    }
    leads();
    let b = sh.book();
    let did = format!(
        "{:?} acked, {} owned, {:?}, {} disks lost, {} moves{}, {:?}",
        b.acked,
        b.len,
        b.did,
        cells.iter().map(|c| c.turns).sum::<usize>(),
        MOVED.load(Relaxed),
        if b.went.contains_key("stays") {
            " and it stays"
        } else {
            ""
        },
        cells.iter().map(|c| &c.did).collect::<Vec<_>>()
    );
    (did, took)
}

/// Every node has all that was acknowledged, and the same, before long.
fn agree(sh: &Shared, cells: &mut [Cells]) {
    let since = world::now();
    let late = |what: &str| {
        let ms = (world::now() - since) / MS;
        assert!(
            ms < HEALS,
            "Alive: {ms} ms after the clients went on: {what}"
        );
    };
    loop {
        cells.iter_mut().for_each(Cells::look);
        let all: Vec<_> = (0..NODES).map(|n| state(sh, home() * OTHER + n)).collect();
        let b = sh.book();
        let has = |s: &Vec<String>| {
            b.acked.iter().enumerate().all(|(w, &a)| {
                let s = &s[w % 2];
                let at = s
                    .find(&format!("\"w{w}\", 1, "))
                    .map(|i| &s[i + format!("\"w{w}\", 1, ").len()..]);
                a == 0
                    || at.is_some_and(|x| x.split(')').next().unwrap().parse::<u64>().unwrap() >= a)
            })
        };
        if all.iter().all(|s| s.as_ref().is_ok_and(has))
            && all.iter().all(|s| s.as_ref().ok() == all[0].as_ref().ok())
        {
            break;
        }
        let what = format!("Acked: {:?}, and the nodes have {all:?}", b.acked);
        drop(b);
        late(&what);
        nap(50);
    }
}

/// `Moved`: the cell that the tenant is not in shows nothing of it, and each of its nodes says so.
fn left(cells: &mut [Cells]) {
    if cells.len() < 2 {
        return;
    }
    let read = |stream| Control::ReadCursor {
        stream,
        cursor: vec![],
        max_bytes: 1 << 20,
        times: false,
    };
    let mut asks: Vec<_> = [stream(0), stream(1), name("c"), name("own"), name("d0")]
        .map(read)
        .into();
    asks.push(Control::Position {
        group: "g".into(),
        stream: stream(0),
    });
    let since = world::now();
    let mut said = String::new();
    for n in 0..NODES {
        for c in &asks {
            loop {
                let there = (1 - home()) * OTHER + n;
                let f = reach_at(there, 1_000).and_then(|mut to| to.control(c).ok());
                if let Some(f) = f {
                    said = String::from_utf8_lossy(&f.body).into_owned();
                    let batches = f.kind == Kind::Batches && !f.body.is_empty();
                    assert!(!batches, "Moved: node {n} of the cell it left shows {c:?}");
                    // (one that it was never in has not heard of it)
                    let never = MOVED.load(Relaxed) == 0 && f.kind != Kind::Error;
                    if never || said.contains(crate::serve::MOVING) {
                        break;
                    }
                }
                let ms = (world::now() - since) / MS;
                assert!(ms < HEALS, "Moved: node {n} to {c:?}: {said}");
                nap(50);
                cells.iter_mut().for_each(Cells::look);
            }
        }
    }
}

/// `OneLead`, from what the nodes said.
fn leads() {
    let said = world::with(|w| w.said.clone());
    let mut lead = HashMap::new();
    for (_, h, s) in said {
        for l in s.lines() {
            let Some((n, t)) = l
                .split_once(" node ")
                .and_then(|x| x.1.split_once(" leads, in term "))
            else {
                continue;
            };
            let was = lead
                .entry((h > OTHER, t.to_string()))
                .or_insert_with(|| n.to_string());
            assert!(
                was == n,
                "OneLead: host {h} says that {n} leads in term {t}, and {was} did"
            );
        }
    }
}

fn var(n: &str) -> Option<u64> {
    std::env::var(n).ok().map(|s| s.parse().unwrap())
}

/// One seed, in a process of its own: `CELL_SIM=<seed>`.
#[test]
fn a_seed_of_whole_nodes() {
    if let Ok(what) = std::env::var("CELL_SIM") {
        // ("disk_waits 3": a scene, and its seed)
        let (name, seed) = what.split_once(' ').unwrap_or(("", &what));
        let scene = SCENES.into_iter().find(|s| s.0 == name);
        assert!(name.is_empty() || scene.is_some(), "no scene {name}");
        run_seed(seed.parse().unwrap(), scene);
    }
}

fn a_seed(seed: impl ToString) -> std::process::Output {
    let mut c = std::process::Command::new(std::env::current_exe().unwrap());
    c.args([
        "node::model_node::model_sim::a_seed_of_whole_nodes",
        "--exact",
        "--nocapture",
    ]);
    c.env("CELL_SIM", seed.to_string());
    // SAFETY: a system call of numbers alone. What this process starts has the same addresses every
    // time. (Not `pre_exec`: a fork of this process has the locks of the tests beside it a while)
    #[allow(unsafe_code)]
    unsafe {
        libc::personality(libc::ADDR_NO_RANDOMIZE as libc::c_ulong)
    };
    c.output().unwrap()
}

#[test]
fn scenes() {
    // (who leads, how long each waits before it would, and whether it is over TLS are the seed's)
    for name in (0..10).flat_map(|n| SCENES.map(|s| format!("{} {n}", s.0))) {
        let o = a_seed(&name);
        assert!(
            o.status.success(),
            "CELL_SIM={name}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
    }
}

/// Why: a node's promises are kept by all of it, its loop and threads and files too, and by every
/// order they may run in; a seed that fails here is run again as it was.
#[test]
fn whole_nodes_by_seed() {
    let (from, seeds) = (
        var("CELL_FROM").unwrap_or(0),
        var("CELL_SEEDS").unwrap_or(16),
    );
    let next = AtomicU64::new(from);
    let bad = Mutex::new(vec![]);
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    std::thread::scope(|t| {
        for _ in 0..cpus {
            t.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Relaxed);
                    if seed >= from + seeds {
                        return;
                    }
                    let o = a_seed(seed);
                    let said = String::from_utf8_lossy(&o.stderr).into_owned();
                    if !o.status.success() {
                        eprintln!("{said}\nagain: CELL_SIM={seed}, {}", o.status);
                        bad.lock().unwrap().push(seed);
                    } else if var("CELL_SAY").is_some() {
                        eprint!("{said}");
                    }
                }
            });
        }
    });
    let bad = bad.into_inner().unwrap();
    assert!(
        bad.is_empty(),
        "failed (CELL_FROM=<seed> CELL_SEEDS=1): {bad:?}"
    );
}

/// Why: a failure is worth what running it again shows. The same seed is the same run, to the last
/// turn, whatever else the machine does meanwhile.
#[test]
fn a_seed_is_one_run() {
    for seed in 0..var("CELL_AGAIN").unwrap_or(4) {
        // (not its last line: an instrumented run may say after it that its profile was not written)
        let line = || {
            let o = a_seed(seed);
            let s = String::from_utf8_lossy(&o.stderr);
            let l = s.lines().find(|l| l.starts_with(&format!("seed {seed}: ")));
            l.unwrap_or_else(|| panic!("{}: {s}", o.status)).to_string()
        };
        assert_eq!(line(), line());
    }
}
