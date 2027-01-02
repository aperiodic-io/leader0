//! Whole nodes, each with its loop and its threads on real files, asked over TCP by a client that
//! goes by today's wire protocol alone: every answer is that of a plain reference, whichever node
//! gives it and whichever node was killed before.
#[cfg(test)]
mod model_compactor;
#[cfg(test)]
mod model_export;
#[cfg(test)]
mod model_export_hold;
#[cfg(test)]
mod model_export_node;
#[cfg(test)]
mod model_iceberg;
#[cfg(test)]
mod model_iceberg_review;
#[cfg(test)]
mod model_ids;
#[cfg(test)]
mod model_power;
#[cfg(test)]
mod props_bounds;
#[cfg(test)]
mod props_ext;
#[cfg(test)]
mod rig;

use super::*;
use crate::serve::{FEED_OUT, FEED_READ, FEEDS_PER_CONN, INFLATE, JSON, LOOKS, NAMES_PER_CONN};
use crate::table::{self, Done, Refusal};
use leader0_export::config::PeerConfig;
use leader0_wire::owned::ControlEvent;
use proptest::prelude::*;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::{BTreeMap, HashMap};
use std::io::Read;
use std::net::TcpStream as Tcp;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::thread::JoinHandle;

#[cfg(test)]
mod model_feed;
#[cfg(test)]
mod model_fork;
#[cfg(test)]
mod model_lease;
#[cfg(test)]
mod model_move;
#[cfg(test)]
mod model_sim;
#[cfg(test)]
mod model_threads;

type Ended = Result<Option<anyhow::Error>>;

thread_local! {
    /// How far the wall clock of the node on this thread has stepped, in ms.
    pub static STEP: std::cell::Cell<i64> = const { std::cell::Cell::new(0) };
}
/// And that of the node that `a_clock_that_steps_...` runs.
static STEPPED: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// A node that runs, till it is stopped (its files as a kill leaves them: nothing is written on
/// the way out).
struct Up {
    stop: Arc<AtomicBool>,
    leave: Arc<AtomicBool>,
    /// Its loop stands still while set, its sockets open: a frozen process.
    frozen: Arc<AtomicBool>,
    /// The size of its disk; 0: it does not say.
    disk: Arc<AtomicU64>,
    at: Option<JoinHandle<Ended>>,
}
impl Up {
    fn new(cfg: NodeConfig, archive: Archived) -> Up {
        let stop = Arc::new(AtomicBool::new(false));
        let leave = Arc::new(AtomicBool::new(false));
        let (s, l) = (stop.clone(), leave.clone());
        let frozen = Arc::new(AtomicBool::new(false));
        let f = frozen.clone();
        let disk = Arc::new(AtomicU64::new(0));
        let (of, dir) = (disk.clone(), cfg.data_dir.clone());
        let room = move || {
            let of = Some(of.load(Relaxed)).filter(|&n| n > 0)?;
            Some(of.saturating_sub(leader0_export::disk::du(&dir)))
        };
        let refused = refused(&cfg.data_dir);
        let at = std::thread::spawn(move || {
            super::REFUSED.with(|r| *r.borrow_mut() = Some(refused));
            let stop = || {
                while f.load(Relaxed) && !s.load(Relaxed) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                match (s.load(Relaxed), l.load(Relaxed)) {
                    (true, _) => Stop::Now,
                    (_, true) => Stop::Drained,
                    _ => Stop::No,
                }
            };
            run(cfg, Shares::default(), stop, Arc::new(room), archive)
        });
        let at = Some(at);
        Up {
            stop,
            leave,
            frozen,
            disk,
            at,
        }
    }
    fn end(&mut self) -> Ended {
        self.stop.store(true, Relaxed);
        self.at.take().unwrap().join().unwrap()
    }
}
impl Drop for Up {
    fn drop(&mut self) {
        if self.at.is_some() {
            let _ = self.end();
        }
    }
}

/// The threads the node of a data directory is refused (`spawn_named`), as its test sets them.
fn refused(dir: &std::path::Path) -> Arc<parking_lot::Mutex<Vec<&'static str>>> {
    type Of = HashMap<std::path::PathBuf, Arc<parking_lot::Mutex<Vec<&'static str>>>>;
    static OF: std::sync::LazyLock<parking_lot::Mutex<Of>> =
        std::sync::LazyLock::new(Default::default);
    OF.lock().entry(dir.to_path_buf()).or_default().clone()
}

/// Free ports, none of the range that the system hands out: between the look and the node's start
/// another process's test, or any client, would take one of those, and its cell be talked to for
/// this one. (Each process begins at a place of its own)
fn ports(n: usize) -> Vec<u16> {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let next = || {
        let at = std::process::id().wrapping_mul(64) + NEXT.fetch_add(1, Relaxed);
        (10_000 + at % 22_000) as u16
    };
    let is_free = |p: &u16| std::net::TcpListener::bind(("127.0.0.1", *p)).is_ok();
    std::iter::repeat_with(next)
        .filter(is_free)
        .take(n)
        .collect()
}

const YEAR: u64 = 365 * 86_400_000;

struct Cell {
    dir: tempfile::TempDir,
    cfgs: Vec<NodeConfig>,
    up: Vec<Option<Up>>,
    archive: Archived,
}

impl Cell {
    fn new(n: u32, with: impl Fn(&mut NodeConfig)) -> Cell {
        Cell::archived(n, with, None)
    }
    fn archived(n: u32, with: impl Fn(&mut NodeConfig), archive: Archived) -> Cell {
        let dir = tempfile::tempdir().unwrap();
        let p = ports(2 * n as usize);
        let cfg = |i: u32| {
            let at = dir.path().join(format!("n{i}"));
            let mut c = NodeConfig::single(i, &format!("domain-{i}"), at, "own".into());
            c.retention_ms = Some(YEAR);
            c.listen_tcp = Some(([127, 0, 0, 1], p[i as usize]).into());
            c.listen_metrics = Some(([127, 0, 0, 1], p[(n + i) as usize]).into());
            c.peers = (0..n)
                .filter(|&j| j != i)
                .map(|j| PeerConfig {
                    group: None,
                    id: j,
                    domain: format!("domain-{j}"),
                    addr: format!("tcp://127.0.0.1:{}", p[j as usize]),
                })
                .collect();
            c.target_copies = 2.min(n as u8);
            c.rpc_timeout_ms = 2000;
            c.segment_size = 1 << 20;
            c.retention_interval_ms = 50;
            c.tokens = vec![TokenConfig {
                token: "scoped".into(),
                prefixes: vec!["a".into()],
                read: true,
                write: true,
                append_bytes_per_s: None,
            }];
            c.peer_token = Some("peers".into());
            with(&mut c);
            c
        };
        let cfgs: Vec<_> = (0..n).map(cfg).collect();
        let up = cfgs
            .iter()
            .map(|c| Some(Up::new(c.clone(), archive.clone())))
            .collect();
        Cell {
            dir,
            cfgs,
            up,
            archive,
        }
    }

    fn to(&self, n: usize) -> To {
        self.bare(n, 20).greeted("own")
    }

    /// To node `n`, with TLS if it has it; an answer is waited for that many seconds.
    fn bare(&self, n: usize, secs: u64) -> To {
        let c = &self.cfgs[n];
        let s = dial(c.listen_tcp.unwrap());
        s.set_read_timeout(Some(Duration::from_secs(secs))).unwrap();
        let tls = c.tls.as_ref().map(|t| {
            let at = format!("tls://{}", c.listen_tcp.unwrap());
            Tls::open(t).unwrap().dials(&at).unwrap()
        });
        To::over(crate::tls::blocking(s, tls))
    }

    fn start(&mut self, n: usize) {
        self.up[n] = Some(Up::new(self.cfgs[n].clone(), self.archive.clone()));
    }

    /// Has the system refuse node `n` the threads of these names, from now on (`spawn_named`).
    fn refuse(&self, n: usize, names: &[&'static str]) {
        *refused(&self.cfgs[n].data_dir).lock() = names.to_vec();
    }

    fn freeze(&self, n: usize, on: bool) {
        self.up[n].as_ref().unwrap().frozen.store(on, Relaxed);
    }

    fn stop(&mut self, n: usize) {
        let failed = self.up[n].take().unwrap().end().unwrap();
        assert!(failed.is_none(), "{failed:?}");
    }

    /// A page of node `n`'s metrics' port.
    fn page(&self, n: usize, path: &str) -> String {
        let mut s = dial(self.cfgs[n].listen_metrics.unwrap());
        write!(s, "GET {path} HTTP/1.1\r\n\r\n").unwrap();
        let mut b = String::new();
        s.read_to_string(&mut b).unwrap();
        b
    }

    fn metric(&self, n: usize, name: &str) -> u64 {
        let mut p = String::new();
        // (a node that recovers answers that it does)
        until("the metrics", || {
            p = self.page(n, "/metrics");
            !p.contains("\nrecovering: ")
        });
        let v = p
            .lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(' '));
        v.unwrap_or_else(|| panic!("no {name}: {p}"))
            .parse()
            .unwrap()
    }
}

/// Waits for `f`, which must come.
fn until(what: &str, mut f: impl FnMut() -> bool) {
    let end = now() + Duration::from_secs(20);
    while !f() {
        assert!(now() < end, "never: {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn dial(at: std::net::SocketAddr) -> Tcp {
    let mut got = None;
    until("it listens", || {
        got = Tcp::connect(at).ok();
        got.is_some()
    });
    let s = got.unwrap();
    s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    s.set_nodelay(true).unwrap();
    s
}

/// A client's connection.
pub struct To {
    s: Box<dyn crate::tls::Duplex>,
    /// The same, for its timeouts, if it is in the clear.
    sock: Option<Tcp>,
    id: u64,
    pushed: Vec<(u64, Bytes)>,
    /// Answers that came before those that were waited for.
    early: HashMap<u64, Frame>,
}

impl To {
    fn new(at: std::net::SocketAddr, token: &str) -> To {
        To::bare(at).greeted(token)
    }
    fn greeted(mut self, token: &str) -> To {
        let at = self.sock.as_ref().and_then(|s| s.peer_addr().ok());
        let f = self
            .hello(token, None, Some(PEER_PROTOCOL))
            .unwrap_or_else(|e| {
                let said: Vec<_> = crate::node::CLOSES
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(a, _)| *a == at)
                    .map(|(_, why)| why.clone())
                    .collect();
                panic!("no answer to the hello of {at:?}: {e:#}; that node closed: {said:?}")
            });
        assert_eq!(f.kind, Kind::Ack);
        self
    }
    fn bare(at: std::net::SocketAddr) -> To {
        To::plain(dial(at))
    }
    fn plain(s: Tcp) -> To {
        let sock = s.try_clone().ok();
        To {
            sock,
            ..To::over(Box::new(s))
        }
    }
    fn wait(&self, most: Duration) {
        let _ = (self.sock.as_ref()).map(|s| s.set_read_timeout(Some(most)));
    }
    fn over(s: Box<dyn crate::tls::Duplex>) -> To {
        To {
            s,
            sock: None,
            id: 0,
            pushed: vec![],
            early: HashMap::new(),
        }
    }
    fn hello(&mut self, token: &str, node: Option<u32>, protocol: Option<u32>) -> Result<Frame> {
        let h = Hello {
            token: token.into(),
            node_id: node,
            incarnation: None,
            protocol,
        };
        self.ask(Kind::Hello, &serde_json::to_vec(&h).unwrap())
    }
    fn put(&mut self, kind: Kind, body: &[u8]) -> Result<u64> {
        self.id += 1;
        let mut b = (body.len() as u32 + 9).to_le_bytes().to_vec();
        b.push(kind as u8);
        b.extend(self.id.to_le_bytes());
        b.extend(body);
        self.s.write_all(&b)?;
        Ok(self.id)
    }
    /// The head of a frame, and `n` bytes of it.
    fn put_part(&mut self, kind: Kind, body: &[u8], n: usize) -> Result<()> {
        let mut b = (body.len() as u32 + 9).to_le_bytes().to_vec();
        b.push(kind as u8);
        b.extend((self.id + 1).to_le_bytes());
        b.extend(&body[..n.min(body.len())]);
        Ok(self.s.write_all(&b)?)
    }
    /// A frame in pieces of `chunk` bytes, with `pause` between.
    fn put_paced(&mut self, kind: Kind, body: &[u8], chunk: usize, pause: Duration) -> u64 {
        self.id += 1;
        let mut b = (body.len() as u32 + 9).to_le_bytes().to_vec();
        b.push(kind as u8);
        b.extend(self.id.to_le_bytes());
        b.extend(body);
        for piece in b.chunks(chunk) {
            self.s.write_all(piece).unwrap();
            std::thread::sleep(pause);
        }
        self.id
    }
    pub fn frame(&mut self) -> Result<Frame> {
        let mut h = [0; 13];
        self.s.read_exact(&mut h)?;
        let n = u32::from_le_bytes(h[..4].try_into()?) as usize - 9;
        let mut b = vec![0; n];
        self.s.read_exact(&mut b)?;
        let id = u64::from_le_bytes(h[5..].try_into()?);
        Ok(Frame::new(Kind::from_u8(h[4])?, id, b.into()))
    }
    fn answer(&mut self, id: u64) -> Result<Frame> {
        if let Some(f) = self.early.remove(&id) {
            return Ok(f);
        }
        loop {
            let f = self.frame()?;
            if f.kind == Kind::Push {
                self.pushed.push((f.req_id, f.body));
            } else if f.req_id == id {
                return Ok(f);
            } else {
                self.early.insert(f.req_id, f);
            }
        }
    }
    fn ask(&mut self, kind: Kind, body: &[u8]) -> Result<Frame> {
        let id = self.put(kind, body)?;
        self.answer(id)
    }
    fn control(&mut self, c: &Control) -> Result<Frame> {
        self.ask(Kind::Control, &serde_json::to_vec(c)?)
    }
    /// The answer, or what the node says is wrong.
    fn tell(&mut self, c: &Control) -> std::result::Result<ControlResp, String> {
        let f = self.control(c).unwrap();
        match f.kind {
            Kind::ControlResp => Ok(ControlResp::decode(&f.body).unwrap()),
            Kind::Error => Err(String::from_utf8(f.body.to_vec()).unwrap()),
            k => panic!("{k:?} for {c:?}"),
        }
    }
    /// The batches of the answer.
    fn read(&mut self, c: &Control) -> Vec<Bytes> {
        let f = self.control(c).unwrap();
        match f.kind {
            Kind::Batches => unframed(f.body),
            Kind::TimedBatches => {
                let (ms, b) = decode_timed_batches(f.body).unwrap();
                let b = unframed(b);
                assert_eq!(ms.len(), b.len());
                assert!(ms.iter().all(|&ms| ms > 0));
                b
            }
            k => panic!("{k:?} {:?} for {c:?}", f.body),
        }
    }
    fn append(&mut self, copies: u8, b: &Bytes) -> Ack {
        let f = self.ask(Kind::Append, &encode_append(copies, b)).unwrap();
        parse_frame_ack(&f).unwrap()
    }
    /// One that waits at a gap: it is in the log once what is sent after it is answered.
    fn late(&mut self, copies: u8, b: &Bytes) -> u64 {
        self.put(Kind::Append, &encode_append(copies, b)).unwrap()
    }
    /// Till one that waits at a gap is in the log, and applied by this node. (With one in its frame
    /// that is no batch: it has its answer at once, which is no `Ok`.)
    fn waits(&mut self, b: &Bytes) {
        let two = [b, &Bytes::from_static(b"none")].map(|b| encode_append(1, b));
        let ids = vec![Batch::parse(b.clone()).unwrap().id];
        until("it waits at its gap", || {
            let f = self.ask(Kind::AppendMany, &encode_append_many(&two));
            let acks = decode_acks(f.unwrap().body, 2).unwrap();
            assert_eq!(acks[0].status, AckStatus::Unknown);
            self.read(&Control::Fetch { ids: ids.clone() }) == [b.clone()]
        });
    }
    /// Till it is known whether it was taken.
    fn store(&mut self, copies: u8, b: &Bytes) -> AckStatus {
        let mut got = None;
        let mut before = false;
        until("an append is answered", || {
            let a = self.append(copies, b);
            let known = a.status != AckStatus::Unknown;
            got = Some(match a.status {
                // (an earlier try of the very same, whose answer was not known)
                AckStatus::Duplicate if before => AckStatus::Ok,
                s => s,
            });
            before |= !known;
            known
        });
        got.unwrap()
    }
    fn own(
        &mut self,
        r: &OwnerReq,
        tail: &[u8],
    ) -> std::result::Result<(OwnerResp, Bytes), String> {
        let f = self.ask(Kind::Owner, &encode_owner(r, tail)).unwrap();
        match f.kind {
            Kind::Owner => Ok(decode_owner(&f.body).unwrap()),
            _ => Err(String::from_utf8(f.body.to_vec()).unwrap()),
        }
    }
    fn subscribe(&mut self, stream: &str, cursor: WireCursor) -> Result<u64> {
        let s = Subscribe {
            stream: stream.into(),
            cursor,
        };
        let id = self.put(Kind::Subscribe, &serde_json::to_vec(&s)?)?;
        Ok(id)
    }
    /// The next batch of feed `id`.
    fn pushed(&mut self, id: u64) -> Bytes {
        loop {
            if let Some(i) = self
                .pushed
                .iter()
                .position(|p| p.0 == id && !p.1.is_empty())
            {
                return self.pushed.remove(i).1;
            }
            let f = self.frame().unwrap();
            assert_eq!(f.kind, Kind::Push, "{:?}", f.body);
            self.pushed.push((f.req_id, f.body));
        }
    }
}

fn unframed(mut b: Bytes) -> Vec<Bytes> {
    let mut out = vec![];
    while !b.is_empty() {
        let n = u32::from_le_bytes(b.split_to(4)[..].try_into().unwrap());
        out.push(b.split_to(n as usize));
    }
    out
}

fn log(stream: &str, writer: &str, epoch: u64) -> LogId {
    LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch,
    }
}

fn batch(l: &LogId, first: u64, n: u64, salt: u8) -> Bytes {
    let p: Vec<_> = (first..first + n)
        .map(|i| format!("{} {} {i} {salt}", l.stream, l.writer))
        .collect();
    let e: Vec<_> = p
        .iter()
        .zip(first..)
        .map(|(p, i)| (i, p.as_bytes()))
        .collect();
    Batch::encode(l, first, &e).unwrap()
}

/// What the cell is to hold of a plain stream.
#[derive(Default)]
struct Plain {
    floor: u64,
    /// By writer and first number.
    has: BTreeMap<(String, u64), Bytes>,
}

fn end(b: &Bytes) -> u64 {
    Batch::parse(b.clone()).unwrap().end_seq()
}

impl Plain {
    fn epoch(&self) -> u64 {
        self.floor.max(1)
    }
    /// A writer's batches that readers see.
    fn seen(&self, w: &str) -> Vec<Bytes> {
        let (mut at, mut out) = (0, vec![]);
        while let Some(b) = self.has.get(&(w.into(), at)) {
            at = end(b);
            out.push(b.clone());
        }
        out
    }
    fn next(&self, w: &str) -> u64 {
        self.seen(w).last().map_or(0, end)
    }
    fn take(&mut self, w: &str, first: u64, b: &Bytes) -> AckStatus {
        let mut mine = self.has.iter().filter(|(k, _)| k.0 == w);
        match mine.find(|(k, x)| k.1 < end(b) && first < end(x)) {
            Some((_, x)) if x == b => AckStatus::Duplicate,
            Some(_) => AckStatus::Conflict,
            None => {
                self.has.insert((w.into(), first), b.clone());
                AckStatus::Ok
            }
        }
    }
}

const WRITERS: [&str; 2] = ["w", "x"];

struct Sim {
    cell: Cell,
    to: Vec<Option<To>>,
    rng: StdRng,
    plain: BTreeMap<String, Plain>,
    /// The owned stream: its claim, its events, its checkpoint and what the last event is.
    claim: u64,
    events: Vec<Vec<u8>>,
    ckpt: Option<u64>,
    position: Option<(u64, WireCursor)>,
    down: Option<usize>,
}

impl Sim {
    fn to(&mut self) -> &mut To {
        let n = loop {
            let n = self.rng.random_range(0..3);
            if self.down != Some(n) {
                break n;
            }
        };
        let cell = &self.cell;
        self.to[n].get_or_insert_with(|| cell.to(n))
    }

    /// Every node that is up comes to say `want`, and none says what is not so on the way.
    fn all_say<T: PartialEq + std::fmt::Debug>(
        &mut self,
        want: &T,
        mut ask: impl FnMut(&mut To) -> T,
        part: impl Fn(&T) -> bool,
    ) {
        for n in (0..3).filter(|&n| self.down != Some(n)).collect::<Vec<_>>() {
            let cell = &self.cell;
            let to = self.to[n].get_or_insert_with(|| cell.to(n));
            let mut got = None;
            let end = now() + Duration::from_secs(20);
            while got.as_ref() != Some(want) {
                assert!(now() < end, "node {n}: {got:?}, not {want:?}");
                let g = ask(to);
                assert!(part(&g), "node {n}: {g:?}, of {want:?}");
                got = Some(g);
            }
        }
    }

    fn step(&mut self) {
        let s = ["a", "b"][self.rng.random_range(0..2)].to_string();
        let w = WRITERS[self.rng.random_range(0..2)];
        let copies = self.rng.random_range(1..=2 + self.down.is_none() as u8);
        match self.rng.random_range(0..100) {
            0..30 => {
                let (first, n, salt) = {
                    let p = self.plain.entry(s.clone()).or_default();
                    let at = p.next(w) + self.rng.random_range(0..4);
                    (
                        at.saturating_sub(1),
                        self.rng.random_range(1..4),
                        self.rng.random_range(0..5) / 4,
                    )
                };
                let p = &self.plain[&s];
                let b = batch(&log(&s, w, p.epoch()), first, n, salt);
                let want = self.plain.get_mut(&s).unwrap().take(w, first, &b);
                // (more than there are nodes: refused, and it is as if it was never sent)
                if self.rng.random_bool(0.2) {
                    let got = self.to().append(4, &b).status;
                    assert_eq!(got, AckStatus::Rejected);
                }
                // (rules `at_shown`, `again_too` of `CellHole`)
                if want != AckStatus::Conflict && self.plain[&s].next(w) <= first {
                    self.to().waits(&b);
                } else {
                    let got = self.to().store(copies, &b);
                    assert_eq!(got, want, "{s} {w} {first}");
                }
            }
            30..36 => {
                // (of an epoch deleted, of no batch at all, and one that is well)
                let p = self.plain.entry(s.clone()).or_default();
                let (floor, e, first) = (p.floor, p.epoch(), p.next(w));
                let good = batch(&log(&s, w, e), first, 1, 0);
                let want = p.take(w, first, &good);
                let old = batch(&log(&s, w, floor.saturating_sub(1)), 0, 1, 0);
                let bodies =
                    [&good, &old, &Bytes::from_static(b"none")].map(|b| encode_append(1, b));
                let to = self.to();
                let mut was = false;
                until("the frame is answered", || {
                    let f = to
                        .ask(Kind::AppendMany, &encode_append_many(&bodies))
                        .unwrap();
                    let a = decode_acks(f.body, 3).unwrap();
                    assert_eq!(a[2].status, AckStatus::Rejected);
                    assert_ne!(a[1].status, AckStatus::Conflict);
                    if floor > 0 && a[1].status != AckStatus::Unknown {
                        assert_eq!(a[1].status, AckStatus::Rejected);
                    }
                    let known = a[0].status != AckStatus::Unknown;
                    let again = was && a[0].status == AckStatus::Duplicate;
                    assert!(!known || again || a[0].status == want, "{:?}", a[0]);
                    was |= !known;
                    known && (floor == 0 || a[1].status != AckStatus::Unknown)
                });
                if floor == 0 {
                    // (epoch 0 of a stream never deleted is a log like another: gone from here)
                    self.delete(&s);
                }
            }
            36..39 => self.delete(&s),
            39..50 => self.reads(&s, w),
            50..55 => self.feed(&s, w),
            55..60 => {
                let at = vec![(w.to_string(), 1, self.rng.random_range(1..9))];
                let g = self.position.as_ref().map_or(0, |p| p.0) + 1;
                let c = Control::Commit {
                    missed: vec![],
                    group: "g".into(),
                    stream: "a".into(),
                    cursor: at.clone(),
                    generation: g,
                };
                let to = self.to();
                until("a position is taken", || {
                    matches!(to.tell(&c), Ok(ControlResp::Committed))
                });
                self.position = Some((g, at));
                let c = Control::Position {
                    group: "g".into(),
                    stream: "a".into(),
                };
                let want = self.position.clone();
                let ask = |to: &mut To| match to.tell(&c) {
                    Ok(ControlResp::Cursor {
                        cursor, generation, ..
                    }) => cursor.map(|c| (generation, c)),
                    x => panic!("{x:?}"),
                };
                self.all_say(&want, ask, |_| true);
            }
            60..64 => self.lists(),
            64..92 => self.owned(),
            92..95 if self.down.is_none() => {
                let n = self.rng.random_range(0..3);
                self.cell.stop(n);
                (self.to[n], self.down) = (None, Some(n));
            }
            _ => {
                if let Some(n) = self.down.take() {
                    self.cell.start(n);
                }
            }
        }
    }

    fn delete(&mut self, s: &str) {
        let c = Control::Delete { stream: s.into() };
        let had = self
            .plain
            .get(s)
            .map_or(0, |p| p.floor + !p.has.is_empty() as u64);
        let to = self.to();
        let mut epoch = 0;
        until("a delete is answered", || match to.tell(&c) {
            Ok(ControlResp::Deleted { epoch: e }) => {
                epoch = e.max(epoch);
                true
            }
            Err(e) => {
                assert!(e.contains("no majority"), "{e}");
                false
            }
            x => panic!("{x:?}"),
        });
        let c = Control::Floor { stream: s.into() };
        let mut floor = 0;
        let had = had.max(epoch);
        until("the floor is said", || match self.to().tell(&c) {
            // (the first it says: any node asks its leader before it answers)
            Ok(ControlResp::Deleted { epoch }) => {
                assert!(epoch >= had, "{epoch} {had}");
                floor = epoch;
                true
            }
            Err(e) => {
                assert!(e.contains("a majority"), "{e}");
                false
            }
            x => panic!("{x:?}"),
        });
        assert!(epoch == 0 || epoch == floor, "{epoch} {floor}");
        let p = self.plain.entry(s.into()).or_default();
        (p.floor, p.has) = (p.floor.max(floor), BTreeMap::new());
        let want = p.floor;
        let ask = |to: &mut To| match to.tell(&c) {
            Ok(ControlResp::Deleted { epoch }) => epoch,
            x => panic!("{x:?}"),
        };
        self.all_say(&want, ask, |&e| e <= want);
    }

    /// The stream, by each request that reads it.
    fn reads(&mut self, s: &str, w: &str) {
        let p = self.plain.entry(s.into()).or_default();
        let (e, next, seen) = (p.epoch(), p.next(w), p.seen(w));
        let held: Vec<Bytes> = (p.has.iter().filter(|(k, _)| k.0 == w))
            .map(|x| x.1.clone())
            .collect();
        let all: Vec<Event> = {
            let of = |b: Bytes| Batch::parse(b).unwrap().try_events().unwrap();
            let mut v: Vec<_> = WRITERS
                .iter()
                .flat_map(|w| p.seen(w))
                .flat_map(of)
                .collect();
            v.sort_by_key(|e| (e.event_time_us, e.writer.clone(), e.epoch, e.seq));
            v
        };
        let ends: Vec<(String, u64)> = (WRITERS.iter().map(|w| (w.to_string(), p.next(w))))
            .filter(|x| x.1 > 0)
            .collect();
        let from = self.rng.random_range(0..=next);
        let (stream, times) = (s.to_string(), self.rng.random());
        let past: Vec<Bytes> = seen.iter().filter(|b| end(b) > from).cloned().collect();
        let start = |a: &[Bytes], b: &[Bytes]| b.starts_with(a);
        // a cursor's page by page, to its end
        let pages = |to: &mut To| {
            let mut at: WireCursor = vec![(w.into(), e, from)];
            let mut out = vec![];
            loop {
                let c = Control::ReadCursor {
                    stream: stream.clone(),
                    cursor: at.clone(),
                    max_bytes: 100,
                    times,
                };
                let got = to.read(&c);
                if got.is_empty() {
                    return out;
                }
                for b in got {
                    let p = Batch::parse(b.clone()).unwrap();
                    let (x, n) = (p.id.log.writer.clone(), p.end_seq());
                    match at.iter_mut().find(|l| l.0 == x) {
                        Some(l) => l.2 = n,
                        None => at.push((x.clone(), e, n)),
                    }
                    if x == w {
                        out.push(b);
                    }
                }
            }
        };
        self.all_say(&past, pages, |g| start(g, &past));
        let c = Control::FetchLog {
            log: log(s, w, e),
            from_seq: from,
            max_bytes: 1 << 20,
            times,
            end: None,
        };
        self.all_say(&past, |to| to.read(&c), |g| start(g, &past));
        let ids = held
            .iter()
            .map(|b| Batch::parse(b.clone()).unwrap().id)
            .collect();
        let c = Control::Fetch { ids };
        let fetch = |to: &mut To| {
            let mut v = to.read(&c);
            v.sort_by_key(|b| Batch::parse(b.clone()).unwrap().id.first_seq);
            v
        };
        self.all_say(&held, fetch, |g| g.iter().all(|b| held.contains(b)));
        let c = Control::Read {
            stream: s.into(),
            from_time_us: 1,
            limit: 5,
        };
        let some: Vec<Event> = all
            .iter()
            .filter(|e| e.event_time_us >= 1)
            .take(5)
            .cloned()
            .collect();
        let read = |to: &mut To| match to.tell(&c) {
            Ok(ControlResp::Read { events, .. }) => events,
            x => panic!("{x:?}"),
        };
        self.all_say(&some, read, |_| true);
        let c = Control::Ends { stream: s.into() };
        let of = |to: &mut To| match to.tell(&c) {
            Ok(ControlResp::Ends { ends, newest }) => {
                assert!(
                    ends.iter()
                        .all(|x| x.2 == 0 && newest.contains(&(x.0.clone(), e)))
                );
                let mut v: Vec<_> = ends
                    .into_iter()
                    .map(|x| (x.0, x.3))
                    .filter(|x| x.1 > 0)
                    .collect();
                v.sort();
                v
            }
            x => panic!("{x:?}"),
        };
        self.all_say(&ends, of, |_| true);
        for (time_ms, want) in [(u64::MAX, ends.clone()), (0, vec![])] {
            let c = Control::CursorAt {
                stream: s.into(),
                time_ms,
                settled: false,
            };
            let of = |to: &mut To| match to.tell(&c) {
                Ok(ControlResp::Cursor { cursor, .. }) => {
                    let mut v: Vec<_> = cursor
                        .unwrap()
                        .into_iter()
                        .map(|x| (x.0, x.2))
                        .filter(|x| x.1 > 0)
                        .collect();
                    v.sort();
                    v
                }
                x => panic!("{x:?}"),
            };
            self.all_say(&want, of, |_| true);
        }
        let c = Control::Latest { stream: s.into() };
        let latest = |to: &mut To| match to.tell(&c) {
            Ok(ControlResp::Latest { entries, floor, .. }) => (entries.len(), floor),
            x => panic!("{x:?}"),
        };
        // (no event has a key: all are of one)
        let want = (!all.is_empty() as usize, self.plain[s].floor);
        self.all_say(&want, latest, |_| true);
    }

    /// A feed from anywhere: what is there, and then what comes.
    fn feed(&mut self, s: &str, w: &str) {
        let p = self.plain.entry(s.into()).or_default();
        let (e, next) = (p.epoch(), p.next(w));
        let from = self.rng.random_range(0..=next);
        let many = from == next && self.rng.random();
        let other = WRITERS[(w == "w") as usize];
        let cursor = vec![(w.into(), e, from), (other.into(), e, u64::MAX - 1)];
        let mut want: Vec<Bytes> = self.plain[s]
            .seen(w)
            .into_iter()
            .filter(|b| end(b) > from)
            .collect();
        let n = (0..3).find(|&n| self.down != Some(n)).unwrap();
        let mut to = self.cell.to(n);
        let change = |add: &[&str], remove: &[&str]| {
            let own = |v: &[&str]| v.iter().map(|x| x.to_string()).collect();
            let c = SubscribeMany {
                add: own(add),
                remove: own(remove),
            };
            serde_json::to_vec(&c).unwrap()
        };
        let id = match many {
            false => to.subscribe(s, cursor).unwrap(),
            true => {
                // (it has no past: the node must hold what is there first)
                self.all_say(&next, |to| at(to, s, w, e), |&x| x <= next);
                let id = to
                    .put(Kind::SubscribeMany, &change(&[s, "", s], &["gone"]))
                    .unwrap();
                let r: FeedChanged = serde_json::from_slice(&to.answer(id).unwrap().body).unwrap();
                assert_eq!((r.added.len(), r.refused.len(), r.removed.len()), (2, 1, 1));
                id
            }
        };
        for _ in 0..2 {
            let p = self.plain.get_mut(s).unwrap();
            let b = batch(&log(s, w, e), p.next(w), 1, 0);
            let before = p.seen(w).len();
            assert_eq!(p.take(w, p.next(w), &b), AckStatus::Ok);
            want.extend(p.seen(w).drain(before..));
            assert_eq!(self.to().store(1, &b), AckStatus::Ok);
        }
        for b in want {
            let got = loop {
                let got = to.pushed(id);
                if Batch::parse(got.clone()).unwrap().id.log.writer == w {
                    break got;
                }
            };
            assert_eq!(got, b);
        }
        if many {
            // (the feed's id is its first request's; a change goes over it)
            to.id = id - 1;
            let f = to.ask(Kind::SubscribeMany, &change(&[], &[s])).unwrap();
            let r: FeedChanged = serde_json::from_slice(&f.body).unwrap();
            assert_eq!(r.removed, [s]);
        }
    }

    fn lists(&mut self) {
        let mut names: Vec<String> = (self.plain.iter().filter(|p| !p.1.has.is_empty()))
            .map(|p| p.0.clone())
            .collect();
        if self.claim > 0 {
            names.push("own".into());
        }
        for (limit, local) in [(1, false), (100, true)] {
            let page = |to: &mut To| {
                let mut out: Vec<String> = vec![];
                loop {
                    let c = Control::Streams {
                        prefix: String::new(),
                        after: out.last().cloned().unwrap_or_default(),
                        limit,
                        local,
                        have: None,
                    };
                    match to.tell(&c) {
                        Ok(ControlResp::Streams { names, more, .. }) => {
                            out.extend(names);
                            if !more {
                                return out;
                            }
                        }
                        Err(e) => {
                            assert!(e.contains("a majority"), "{e}");
                            return vec!["?".into()];
                        }
                        x => panic!("{x:?}"),
                    }
                }
            };
            self.all_say(&names, page, |g| local || g == &names || g == &["?"]);
        }
        // (every node is named, down or not)
        let of = |to: &mut To| {
            let Ok(ControlResp::Status(s)) = to.tell(&Control::Status) else {
                panic!("no status")
            };
            assert_eq!(s.logs_total as usize, s.logs.len());
            let r = to.tell(&Control::Nodes { stream: "a".into() });
            let nodes = matches!(&r, Ok(ControlResp::Nodes { nodes, .. }) if nodes.len() == 3);
            let r = to.tell(&Control::Repair);
            let whole = matches!(&r, Ok(ControlResp::Repair { errors, .. }) if errors.is_empty());
            nodes && whole
        };
        self.all_say(&true, of, |_| true);
    }

    fn owned(&mut self) {
        let (stream, epoch) = ("own".to_string(), self.claim);
        let refused = |r: std::result::Result<(OwnerResp, Bytes), String>| match r {
            Ok((OwnerResp::Refused { code, .. }, _)) => code,
            x => panic!("{x:?}"),
        };
        let kind = self.rng.random_range(0..12);
        if kind == 0 || epoch == 0 {
            let r = OwnerReq::Claim {
                stream,
                epoch: epoch + 1,
            };
            let (events, ckpt) = (self.events.len() as u64, self.ckpt);
            let to = self.to();
            let mut tries = 0;
            until("a claim is answered", || {
                tries += 1;
                match to.own(&r, &[]).unwrap().0 {
                    OwnerResp::Claimed {
                        epoch: e,
                        len,
                        ckpt: c,
                    } => {
                        assert_eq!((e, len, c), (epoch + 1, events, ckpt));
                        true
                    }
                    OwnerResp::Refused { code, .. } => {
                        // (an earlier try took it)
                        assert!(
                            code == OwnerCode::Unknown || tries > 1 && code == OwnerCode::Fenced,
                            "{code:?}"
                        );
                        code == OwnerCode::Fenced
                    }
                    x => panic!("{x:?}"),
                }
            });
            self.claim += 1;
            return;
        }
        let at = self.events.len() as u64;
        let put = |epoch: u64, first: u64, p: &[u8], ckpt: bool| {
            let r = OwnerReq::Append {
                stream: "own".into(),
                epoch,
                expect: Some(first),
                ckpt,
                told: false,
            };
            (
                r,
                Batch::encode(&log("own", OWNER, epoch), first, &[(0, p)]).unwrap(),
            )
        };
        match kind {
            1..7 => {
                let e = match kind {
                    1 => ControlEvent::Checkpoint {
                        state: serde_json::json!({ "at": at }),
                    }
                    .encode(),
                    2 => ControlEvent::Handoff {
                        from: epoch,
                        to: "next".into(),
                        note: "n".into(),
                    }
                    .encode(),
                    _ => format!("event {at}").into_bytes(),
                };
                let (r, b) = put(epoch, at, &e, kind == 1);
                let to = self.to();
                until("an owner's append is answered", || {
                    match to.own(&r, &b).unwrap().0 {
                        OwnerResp::Stored { seq } => seq == at,
                        OwnerResp::Refused {
                            code: OwnerCode::Unknown,
                            ..
                        } => false,
                        x => panic!("{x:?}"),
                    }
                });
                if kind == 1 {
                    self.ckpt = Some(at);
                }
                self.events.push(e);
            }
            7 => {
                // (what no owner may: a claim that is past, a number taken, a batch of another)
                let to = self.to();
                let known = |to: &mut To, r: &OwnerReq, b: &[u8]| {
                    let mut code = OwnerCode::Unknown;
                    until("it is refused", || {
                        code = refused(to.own(r, b));
                        code != OwnerCode::Unknown
                    });
                    code
                };
                let (r, b) = put(epoch, at + 7, b"x", false);
                assert_eq!(known(to, &r, &b), OwnerCode::SeqMismatch);
                assert_eq!(known(to, &r, b"none"), OwnerCode::Malformed);
                let (r, _) = put(epoch, at, b"x", false);
                let b = batch(&log("other", "w", 1), at, 1, 0);
                assert_eq!(known(to, &r, &b), OwnerCode::Malformed);
                let (r, b) = put(epoch + 1, at, b"x", false);
                assert_eq!(known(to, &r, &b), OwnerCode::Reclaim);
                if epoch > 1 {
                    let (r, b) = put(epoch - 1, at, b"x", false);
                    assert_eq!(known(to, &r, &b), OwnerCode::Fenced);
                }
                let r = OwnerReq::Claim { stream, epoch };
                assert_eq!(known(to, &r, &[]), OwnerCode::Fenced);
                let b = batch(&log("own", "w", 1), 0, 1, 0);
                assert_eq!(to.store(1, &b), AckStatus::Rejected);
            }
            8 | 9 => {
                let (from, events) = (self.rng.random_range(0..=at), self.events.clone());
                let r = OwnerReq::Read {
                    stream,
                    epoch,
                    from,
                    max_bytes: 1 << 20,
                };
                let ask = |to: &mut To| {
                    let (head, b) = to.own(&r, &[]).unwrap();
                    match head {
                        OwnerResp::Events if b.is_empty() => vec![],
                        OwnerResp::Events => {
                            let e = Batch::parse(b).unwrap().try_events().unwrap();
                            assert_eq!(e[0].seq, from);
                            e.into_iter().map(|e| e.payload.to_vec()).collect()
                        }
                        // (no majority answered: asked again)
                        _ => vec![b"?".to_vec()],
                    }
                };
                let want = events[from as usize..].to_vec();
                self.all_say(&want, ask, |g| *g == want || *g == [b"?".to_vec()]);
            }
            _ => {
                let of = |e: &Vec<u8>| ControlEvent::parse(e);
                let ckpt = self.ckpt.map(|c| match of(&self.events[c as usize]) {
                    Some(ControlEvent::Checkpoint { state }) => (c, state),
                    x => panic!("{x:?}"),
                });
                let handoff = match self.events.last().and_then(of) {
                    Some(ControlEvent::Handoff { from, to, note }) => {
                        Some((at - 1, from, to, note))
                    }
                    _ => None,
                };
                let r = OwnerReq::Control {
                    stream: stream.clone(),
                    epoch,
                };
                let ask = |to: &mut To| match to.own(&r, &[]).unwrap().0 {
                    OwnerResp::Control { ckpt, handoff } => Some((ckpt, handoff)),
                    _ => None,
                };
                let want = Some((ckpt, handoff));
                self.all_say(&want, ask, |g| g.is_none() || *g == want);
                for (e, owns) in [(epoch, true), (epoch + 1, false)] {
                    let r = OwnerReq::Current {
                        stream: stream.clone(),
                        epoch: e,
                        told: true,
                    };
                    let ask = |to: &mut To| match to.own(&r, &[]).unwrap().0 {
                        OwnerResp::Current { owns } => Some(owns),
                        _ => None,
                    };
                    self.all_say(&Some(owns), ask, |g| g.is_none() || *g == Some(owns));
                }
                for e in [epoch - 1, epoch + 1] {
                    let r = OwnerReq::Control {
                        stream: stream.clone(),
                        epoch: e,
                    };
                    let want = match e < epoch {
                        true => OwnerCode::Fenced,
                        false => OwnerCode::Reclaim,
                    };
                    let ask = |to: &mut To| refused(to.own(&r, &[]));
                    self.all_say(&want, ask, |g| *g == want || *g == OwnerCode::Unknown);
                }
            }
        }
    }
}

/// How far `to` has the log of `s`, `w` and `epoch` (one that is behind has older ones).
fn at(to: &mut To, s: &str, w: &str, epoch: u64) -> u64 {
    let c = Control::CursorAt {
        stream: s.into(),
        time_ms: u64::MAX,
        settled: false,
    };
    match to.tell(&c) {
        Ok(ControlResp::Cursor { cursor, .. }) => {
            let c = cursor.unwrap();
            c.iter()
                .find(|l| l.0 == w && l.1 == epoch)
                .map_or(0, |l| l.2)
        }
        x => panic!("{x:?}"),
    }
}

/// Why: a client knows a cell by its answers alone. Whichever node it asks, and whichever was
/// killed or came back before, they must be those of one plain list of each stream's batches.
#[test]
fn every_answer_is_the_reference_s() {
    let steps = std::env::var("NODE_STEPS").map_or(250, |v| v.parse().unwrap());
    for seed in 1..=2 {
        let mut s = Sim {
            cell: Cell::new(3, |_| {}),
            to: vec![None, None, None],
            rng: StdRng::seed_from_u64(seed),
            plain: BTreeMap::new(),
            claim: 0,
            events: vec![],
            ckpt: None,
            position: None,
            down: None,
        };
        for _ in 0..steps {
            s.step();
        }
        for w in WRITERS {
            s.reads("a", w);
        }
    }
}

// ---- the paths that chance seldom takes ----

fn big(l: &LogId, first: u64, len: usize) -> Bytes {
    let p = format!("{} {} {first} ", l.stream, l.writer).repeat(len / 6 + 1);
    Batch::encode(l, first, &[(first, &p.as_bytes()[..len])]).unwrap()
}

fn all_of(stream: &str) -> Control {
    Control::ReadCursor {
        stream: stream.into(),
        cursor: vec![],
        max_bytes: 1 << 20,
        times: false,
    }
}

/// Batches of `s`, about 15 MiB: a read of all of them is an answer as large as they come.
fn fifteen(cell: &Cell, s: &str) -> Vec<Bytes> {
    let l = log(s, "w", 1);
    let all: Vec<Bytes> = (0..30).map(|i| big(&l, i, 500_000)).collect();
    let mut w = cell.to(0);
    for b in &all {
        assert_eq!(w.store(1, b), AckStatus::Ok);
    }
    all
}

fn whole(stream: &str) -> Vec<u8> {
    let c = Control::ReadCursor {
        stream: stream.into(),
        cursor: vec![],
        max_bytes: 15 << 20,
        times: false,
    };
    serde_json::to_vec(&c).unwrap()
}

/// Why: a client that asks and does not read makes the node hold its answers: some kilobytes of
/// requests were gigabytes of them, and the system ends the node. Once it reads, it gets them all.
#[test]
fn what_a_client_does_not_read_is_not_made_for_it() {
    // (of its log's files, which threads read; and of the segment in memory, on the loop)
    for segment in [1 << 20, 64 << 20] {
        let cell = Cell::new(1, |c| c.segment_size = segment);
        let all = fifteen(&cell, "s");
        let mut c = cell.to(0);
        let ids: Vec<u64> = (0..40)
            .map(|_| c.put(Kind::Control, &whole("s")).unwrap())
            .collect();
        let (mut most, end) = (0, now() + Duration::from_secs(2));
        while now() < end {
            most = most.max(cell.metric(0, "leader0_unsent_bytes") as usize);
            std::thread::sleep(Duration::from_millis(5));
        }
        // (no more than what each thread was at when it was past the bound)
        assert!(most > CONN_OUT / 2, "{most} bytes");
        assert!(most <= CONN_OUT + READERS * MAX_FRAME_BYTES, "{most} bytes");
        // (two threads read: in any order)
        let mut left: std::collections::BTreeSet<u64> = ids.into_iter().collect();
        while !left.is_empty() {
            let f = c.frame().unwrap();
            assert!(left.remove(&f.req_id), "answer {} twice", f.req_id);
            assert!(unframed(f.body) == all, "answer {}", f.req_id);
        }
        // (but the scrape that asks it)
        assert!(cell.metric(0, "leader0_unsent_bytes") < 1000);
    }
}

/// Why: what is asked of a node that cannot answer yet is held till it can, and a client that goes on
/// asking is not to fill the memory with that either. Each is answered in the end.
#[test]
fn what_waits_to_be_answered_is_bounded_too() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    n.caught = false;
    let mut one = serde_json::to_vec(&all_of("s")).unwrap();
    one.resize(12 << 20, b' ');
    let asks = std::thread::spawn(move || {
        let ids: Vec<u64> = (0..9)
            .map(|_| to.put(Kind::Control, &one).unwrap())
            .collect();
        ids.iter().for_each(|&id| drop(to.answer(id).unwrap()));
    });
    let mut most = 0;
    for _ in 0..2000 {
        n.conns.get_mut(&t).unwrap().wire.came(false);
        n.ready.push(t);
        n.read().unwrap();
        most = most.max(n.conns[&t].asks);
        // (and what it sent of the next, which is not taken)
        let next = n.conns[&t].wire.text().len();
        assert_eq!(n.unsent(), n.conns[&t].asks + next);
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(most > CONN_OUT, "{most} bytes");
    assert!(most <= CONN_OUT + (12 << 20), "{most} bytes");
    // (nor any number of small ones)
    let c = n.conns.get_mut(&t).unwrap();
    let (held, waits) = (std::mem::take(&mut c.asks), c.waits);
    assert!(!c.stopped());
    c.waits = CONN_WAITS + 1;
    assert!(c.stopped());
    (c.asks, c.waits) = (held, waits);
    until("each is answered", || {
        n.turn().unwrap();
        asks.is_finished()
    });
    asks.join().unwrap();
    assert_eq!(n.conns.get(&t).map_or(0, |c| c.asks + c.waits + c.early), 0);
}

/// Why: small answers fill the memory as well as large ones, only later.
#[test]
fn who_does_not_read_is_not_heard() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    n.caught = true;
    for _ in 0..5 {
        n.send(t, Kind::Push, 0, &[vec![0; 15 << 20].into()]);
    }
    // (one copy for all the feeds it goes to: nobody is closed for it)
    assert_eq!(n.unsent(), 0);
    let ask = serde_json::to_vec(&Control::Status).unwrap();
    let id = to.put(Kind::Control, &ask).unwrap();
    let had = n.count.asked;
    let hear = |n: &mut Node| {
        n.conns.get_mut(&t).unwrap().wire.came(false);
        n.ready.push(t);
        n.read().unwrap();
        n.count.asked != had
    };
    for _ in 0..50 {
        assert!(!hear(&mut n));
        std::thread::sleep(Duration::from_millis(1));
    }
    let reads = std::thread::spawn(move || (to.answer(id).unwrap().kind, to));
    until("it is answered once it reads", || {
        n.turn().unwrap();
        reads.is_finished()
    });
    let (kind, _to) = reads.join().unwrap();
    assert_eq!(kind, Kind::ControlResp);
    until("all it had is read", || {
        n.turn().unwrap();
        n.conns.get(&t).is_none_or(|c| c.own == 0)
    });
}

/// Why: each client within its own bound, many of them together still take all the memory there is.
#[test]
fn clients_that_read_nothing_are_closed_once_they_hold_too_much_together() {
    let cell = Cell::new(1, |c| c.segment_size = 64 << 20);
    let all = fifteen(&cell, "s");
    let mut good = cell.to(0);
    let mut bad: Vec<To> = (0..6).map(|_| cell.to(0)).collect();
    for c in &mut bad {
        (0..8).for_each(|_| drop(c.put(Kind::Control, &whole("s"))));
    }
    let (mut most, end) = (0, now() + Duration::from_secs(3));
    while now() < end {
        most = most.max(cell.metric(0, "leader0_unsent_bytes") as usize);
        // (who reads is answered all along)
        let got = good.read(&all_of("s"));
        assert!(!got.is_empty() && all.starts_with(&got));
    }
    assert!(most <= ALL_OUT + CONN_OUT + MAX_FRAME_BYTES, "{most} bytes");
    assert!(cell.metric(0, "leader0_unsent_bytes") as usize <= ALL_OUT);
    let ended = |c: &mut To| (0..8).any(|_| c.frame().is_err());
    let n = bad
        .iter_mut()
        .filter_map(|c| ended(c).then_some(()))
        .count();
    assert!((1..6).contains(&n), "{n} were closed");
}

/// `lone`, with a stream `s` of 15 MiB in memory, and `more` clients.
fn asked_much(more: usize) -> (tempfile::TempDir, Node, To, usize, Vec<To>) {
    let (dir, mut n, mut to, t) = lone(|c| c.segment_size = 64 << 20);
    let l = log("s", "w", 1);
    let writes = std::thread::spawn(move || {
        for i in 0..30 {
            assert_eq!(to.store(1, &big(&l, i, 500_000)), AckStatus::Ok);
        }
        to
    });
    until("they are written", || {
        n.turn().unwrap();
        writes.is_finished()
    });
    let at = n.cfg.listen_tcp.unwrap();
    let h = serde_json::json!({ "token": "own", "protocol": PEER_PROTOCOL });
    let mut all: Vec<To> = (0..more).map(|_| To::bare(at)).collect();
    for c in &mut all {
        c.put(Kind::Hello, h.to_string().as_bytes()).unwrap();
    }
    until("they are let in", || {
        n.turn().unwrap();
        let is = |c: &&Conn| matches!(c.end, End::Client);
        n.conns.values().filter(is).count() == more + 1 && n.parked.is_empty()
    });
    all.iter_mut().for_each(|c| drop(c.frame().unwrap()));
    (dir, n, writes.join().unwrap(), t, all)
}

/// Why: the clients that read too little are found between two turns, so all the answers there are to
/// make are not made in one. And clients that always ask for much, and read it, are not to keep what
/// waited for the leader's word waiting, nor each other.
#[test]
fn a_turn_makes_no_more_answers_than_one_client_may_have() {
    let (_dir, mut n, mut to, t, mut more) = asked_much(4);
    let had = n.count.asked;
    for c in &mut more {
        for _ in 0..2 {
            c.put(Kind::Control, &whole("s")).unwrap();
        }
    }
    std::thread::sleep(Duration::from_millis(100));
    n.park(Some(0), Ask::Control(Control::Status), (t, 77));
    n.turn().unwrap();
    // (five are more than 64 MiB)
    assert_eq!(n.count.asked[0] - had[0], 6);
    assert_eq!(to.frame().unwrap().req_id, 77);
    // (the third client had but one of its two: the next turn begins with the fourth)
    let mut all: Vec<usize> = n.conns.keys().copied().filter(|&c| c != t).collect();
    all.sort_unstable();
    assert_eq!(n.read_last.last, all[2]);
    let reads: Vec<_> = (more.into_iter())
        .map(|mut c| std::thread::spawn(move || (0..2).for_each(|_| drop(c.frame().unwrap()))))
        .collect();
    until("the rest are answered", || {
        n.turn().unwrap();
        reads.iter().all(JoinHandle::is_finished)
    });
    reads.into_iter().for_each(|r| r.join().unwrap());
    assert_eq!(n.count.asked[1], had[1]);
}

/// Why: a node that is told to stop lets its clients go to the others once they have their answers.
/// One that reads none of its own kept them all, though what it asked waits for nothing but itself.
#[test]
fn a_client_that_does_not_read_keeps_no_other_from_being_let_go() {
    let (_dir, mut n, _to, t, mut more) = asked_much(1);
    n.caught = false;
    for _ in 0..40 {
        more[0].put(Kind::Control, &whole("s")).unwrap();
    }
    until("they wait", || {
        n.read().unwrap();
        n.poll
            .poll(&mut Events::with_capacity(8), Some(Duration::ZERO))
            .unwrap();
        let c = n.conns.iter_mut().find(|c| *c.0 != t).unwrap();
        c.1.wire.came(false);
        n.ready.push(*c.0);
        n.parked.len() >= 40
    });
    n.caught = true;
    n.turn().unwrap();
    assert!(n.parked.len() > 20, "{} wait", n.parked.len());
    n.leaving = true;
    until("the other is told that it is the end", || {
        n.turn().unwrap();
        assert!(!n.left());
        n.conns.get(&t).is_none_or(|c| c.ended.is_some())
    });
    assert!(n.parked.len() > 20, "{} wait still", n.parked.len());
}

/// Why: what waited for the leader's word is answered all at once when it comes: thousands of large
/// answers it may be.
#[test]
fn what_waited_is_not_all_answered_in_one_turn() {
    let (_dir, mut n, _to, t, _more) = asked_much(4);
    let all: Vec<usize> = n.conns.keys().copied().filter(|&c| c != t).collect();
    for i in 0..8 {
        let ask = Ask::Control(serde_json::from_slice(&whole("s")).unwrap());
        n.park(Some(0), ask, (all[i % 4], i as u64));
    }
    n.made = 0;
    n.wake_parked().unwrap();
    assert_eq!((n.parked.len(), n.unsent() > CONN_OUT), (3, true));
}

/// Why: what is read for a client is bounded, and what is past it waits for the client, not for the
/// leader's word: a node cut off from the others would then refuse what it has.
#[test]
fn a_node_with_no_majority_answers_all_that_a_client_asks_at_once() {
    let mut cell = Cell::new(3, |c| c.rpc_timeout_ms = 2000);
    let l = leader(&cell, &[0, 1, 2]);
    let id = log("s", "w", 1);
    let mut to = cell.to(l);
    for i in 0..6 {
        assert_eq!(to.store(3, &big(&id, i, 300_000)), AckStatus::Ok);
    }
    (0..3).filter(|&n| n != l).for_each(|n| cell.stop(n));
    // (at the log's end, and never decided)
    to.put(Kind::Append, &encode_append(3, &batch(&id, 6, 1, 0)))
        .unwrap();
    let mut c = cell.to(l);
    let mut one: serde_json::Value = serde_json::from_slice(&whole("s")).unwrap();
    one["max_bytes"] = 1.into();
    let ids: Vec<u64> = (0..200)
        .map(|_| c.put(Kind::Control, one.to_string().as_bytes()).unwrap())
        .collect();
    for _ in ids {
        let f = c.frame().unwrap();
        assert_eq!(f.kind, Kind::Batches, "{:?}", f.body);
    }
}

/// Why: what is stored of some streams takes a view of each, megabytes of them, and is asked for in
/// forty bytes. The views of many at once filled the memory, and kept the threads from others' reads.
#[test]
fn what_is_stored_is_asked_of_one_at_a_time() {
    let (_dir, mut n, mut to, _) = lone(|_| {});
    let stored = Control::Stored { prefix: "".into() };
    let stored = serde_json::to_vec(&stored).unwrap();
    let asks = std::thread::spawn(move || {
        for i in 0..5 {
            assert_eq!(
                to.store(1, &batch(&log("s", "w", 1), i, 1, 0)),
                AckStatus::Ok
            );
        }
        let ids: Vec<u64> = (0..100)
            .map(|_| to.put(Kind::Control, &stored).unwrap())
            .collect();
        ids.iter()
            .map(|_| to.frame().unwrap().kind)
            .collect::<Vec<_>>()
    });
    let mut most = 0;
    let one = n.stored.clone();
    until("they wait for one that is read", || {
        n.turn().unwrap();
        n.stores.len() == 100
    });
    // (and are not asked after all the time)
    let since = now();
    (0..5).for_each(|_| n.turn().unwrap());
    assert!(now() - since > 2 * TICK);
    assert_eq!((n.stores.len(), n.away), (100, 0));
    // (what else goes through the table does not wait for that)
    n.walks.push_back(Box::new(|_| true));
    n.turn().unwrap();
    assert_eq!((n.walks.len(), n.stores.len()), (0, 100));
    drop(one);
    until("all are answered", || {
        n.turn().unwrap();
        most = most.max(n.away);
        asks.is_finished()
    });
    let said = asks.join().unwrap();
    assert!(said.iter().all(|k| *k == Kind::ControlResp), "{said:?}");
    assert!(most == 1 && !n.storing(), "{most} at once");
    assert!(n.conns.values().all(|c| c.asks + c.waits == 0));
    // (and one that is under way is not waited for between its pieces, ten milliseconds each)
    let (mut w, one) = (0, n.stored.clone());
    n.walks.push_back(Box::new(move |n| {
        w += 1;
        assert!(n.storing() && Arc::ptr_eq(&one, &n.stored));
        w == 100
    }));
    let since = now();
    while !n.walks.is_empty() {
        n.turn().unwrap();
    }
    assert!(
        now() - since < Duration::from_millis(500),
        "it slept: {:?}",
        now() - since
    );
}

/// Why: a list goes a piece a turn, and a node that takes a peer's files has another table under it, its
/// streams in another order: some would be left out, or named twice. It is told to ask again.
#[test]
fn a_list_whose_node_took_another_s_files_is_told_to_ask_again() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let list = Control::Streams {
        prefix: "".into(),
        after: "".into(),
        limit: 10,
        local: false,
        have: None,
    };
    let body = serde_json::to_vec(&list).unwrap();
    let asks = std::thread::spawn(move || {
        let many: Vec<_> = (0..2500)
            .map(|i| encode_append(1, &batch(&log(&format!("s/{i}"), "w", 1), 0, 1, 0)))
            .collect();
        let f = to
            .ask(Kind::AppendMany, &encode_append_many(&many))
            .unwrap();
        assert_eq!(f.kind, Kind::Ack, "{}", String::from_utf8_lossy(&f.body));
        while !matches!(to.tell(&list), Ok(ControlResp::Streams { more: true, .. })) {}
        to
    });
    until("they are listed", || {
        n.turn().unwrap();
        asks.is_finished()
    });
    let mut to = asks.join().unwrap();
    // (another list holds the turn: this one waits, and is begun here)
    let other = n.listed.clone();
    n.frame(t, Frame::new(Kind::Control, 7, body.clone().into()));
    until("it waits for its turn", || {
        n.turn().unwrap();
        !n.lists.is_empty()
    });
    drop(other);
    n.list();
    let mut walk = n.walks.pop_front().expect("it lists");
    assert!(!walk(&mut n), "it goes a piece a turn");
    // (as `again` has it)
    n.run += 1;
    while !walk(&mut n) {}
    n.turn().unwrap();
    let f = to.answer(7).unwrap();
    let said = (f.kind, String::from_utf8_lossy(&f.body).to_string());
    assert!(
        said.0 == Kind::Error && said.1.contains("ask again"),
        "{said:?}"
    );
    // (and a client that goes, before its list begins or as it goes, leaves none of it behind)
    drop(walk);
    for begun in [false, true] {
        let other = n.listed.clone();
        n.frame(t, Frame::new(Kind::Control, 8, body.clone().into()));
        until("it waits for its turn", || {
            n.turn().unwrap();
            !n.lists.is_empty()
        });
        drop(other);
        let conn = n.conns.remove(&t).unwrap();
        if begun {
            n.conns.insert(t, conn);
            n.list();
            let mut walk = n.walks.pop_front().expect("it lists");
            let conn = n.conns.remove(&t).unwrap();
            assert!(walk(&mut n), "it ends with its client");
            drop(walk);
            n.conns.insert(t, conn);
        } else {
            n.list();
            n.conns.insert(t, conn);
        }
        assert!(n.lists.is_empty() && !n.listing(), "{begun}");
    }
}

/// Why: a list looks at every stream there is. Many at once stopped the node, so each goes a piece a turn, and
/// is the same list: the first of them, in order, and whether there are more.
#[test]
fn lists_go_in_pieces_and_leave_none_out() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let name = |i: usize| format!("{}/{}", ["a", "b", "c"][i % 3], i * 7919 % 2500);
    let mut all: Vec<String> = (0..2500).map(name).collect();
    let made: Vec<_> = all
        .iter()
        .map(|s| batch(&log(s, "w", 1), 0, 1, 0))
        .collect();
    all.sort();
    let lists: Vec<_> = [
        ("", "", 1),
        ("", "", 0),
        ("b/", "", 5000),
        ("b/", "b/2", 7),
        ("", "c/9", 200),
        ("", "", 2500),
        ("", "", 2499),
        ("x", "", 9),
    ]
    .map(|(prefix, after, limit)| Control::Streams {
        prefix: prefix.into(),
        after: after.into(),
        limit,
        local: false,
        have: None,
    })
    .into();
    let asks = std::thread::spawn(move || {
        let many: Vec<_> = made.iter().map(|b| encode_append(1, b)).collect();
        to.ask(Kind::AppendMany, &encode_append_many(&many))
            .unwrap();
        for c in &lists {
            let Ok(ControlResp::Streams { names, more, .. }) = to.tell(c) else {
                panic!("no list");
            };
            let Control::Streams {
                prefix,
                after,
                limit,
                ..
            } = c
            else {
                unreachable!()
            };
            let its = all.iter().filter(|s| s.starts_with(prefix) && *s > after);
            let its: Vec<_> = its.cloned().collect();
            let most = (*limit as usize).clamp(1, 10_000);
            assert_eq!(names, its[..its.len().min(most)], "{c:?}");
            assert_eq!(more, its.len() > most, "{c:?}");
        }
        // (at once: one goes after the other)
        let c = serde_json::to_vec(&lists[0]).unwrap();
        let ids: Vec<_> = (0..20)
            .map(|_| to.put(Kind::Control, &c).unwrap())
            .collect();
        for id in ids {
            assert_eq!(to.answer(id).unwrap().kind, Kind::ControlResp);
        }
        to
    });
    let mut most = 0;
    until("all are answered", || {
        n.turn().unwrap();
        most = most.max(Arc::strong_count(&n.listed));
        asks.is_finished()
    });
    let _to = asks.join().unwrap();
    assert_eq!((most, Arc::strong_count(&n.listed)), (2, 1));
    // one whose client does not read waits, and holds up neither a scrape nor the node's end
    let _more = dial(n.cfg.listen_tcp.unwrap());
    until("another client is here", || {
        n.turn().unwrap();
        n.conns.len() == 2
    });
    let two = *n.conns.keys().find(|c| **c != t).unwrap();
    let ask = |n: &mut Node| {
        let c = Control::Streams {
            prefix: "".into(),
            after: "".into(),
            limit: 1,
            local: true,
            have: None,
        };
        n.control((t, 1), c, true).unwrap();
    };
    n.conns.get_mut(&t).unwrap().wire.queued = CONN_OUT + 1;
    n.conns[&t].room.queued.store(CONN_OUT + 1, Relaxed);
    (0..3).for_each(|_| ask(&mut n));
    n.list();
    assert!(n.halted && n.walks.is_empty());
    assert_eq!((n.lists.len(), n.conns[&t].waits), (3, 3));
    // (a node that stops waits for them: they alone are asked still)
    let lists = std::mem::take(&mut n.lists);
    let none = n.asked_still();
    n.lists = lists;
    assert_eq!((none, n.asked_still()), (0, 3));
    // (nor does it leave a delete's answer that waits till no member shows the stream)
    n.deleting.push(crate::serve::Deleting {
        to: (t, 2),
        idx: u64::MAX,
        answer: Got::Frame(Kind::Batches, vec![]),
        until: n.now + Duration::from_secs(9),
    });
    assert_eq!(n.asked_still(), 4);
    n.deleting.clear();
    // (nor another's list, that came after)
    let other = Box::new(|n: &mut Node, one| {
        n.walks
            .push_back(Box::new(move |_| Arc::strong_count(&one) == 0))
    });
    n.lists.push_back((two, 0, other));
    n.list();
    assert!(!n.halted && n.listing());
    n.walks.clear();
    n.leaving = true;
    n.list();
    assert!(n.lists.is_empty() && n.conns[&t].waits == 0);
}

/// Why: a list keeps the first of the names it has seen, and one more to say that there are more. Streams are in
/// the table as they came: in order, a stream past the first page was never kept, and the list said there were
/// none.
#[test]
fn a_list_of_streams_that_came_in_order_says_there_are_more() {
    let (_dir, mut n, mut to, _) = lone(|_| {});
    let asks = std::thread::spawn(move || {
        for i in 0..10 {
            assert_eq!(
                to.store(1, &batch(&log(&format!("s/{i:02}"), "w", 1), 0, 1, 0)),
                AckStatus::Ok
            );
        }
        let list = |limit| Control::Streams {
            prefix: "".into(),
            after: "".into(),
            limit,
            local: false,
            have: None,
        };
        let mut lists = vec![];
        for limit in [5, 9, 10] {
            let r = loop {
                match to.tell(&list(limit)) {
                    Ok(ControlResp::Streams { names, more, .. })
                        if names.len() == limit as usize =>
                    {
                        break (names, more);
                    }
                    _ => {}
                }
            };
            lists.push(r);
        }
        lists
    });
    until("they are listed", || {
        n.turn().unwrap();
        asks.is_finished()
    });
    let lists = asks.join().unwrap();
    let all: Vec<_> = (0..10).map(|i| format!("s/{i:02}")).collect();
    for ((names, more), limit) in lists.into_iter().zip([5, 9, 10]) {
        assert_eq!(names, all[..limit], "{limit}");
        assert_eq!(more, limit < 10, "{limit}");
    }
}

/// Why: a read is of a batch at least, however little is asked for, and small ones are many: what is
/// held is what they gave, not what they said. What a client that is gone asked goes with it, and
/// what it is refused in is held like any answer.
#[test]
fn what_is_held_is_counted_as_it_is() {
    let (_dir, mut n, mut to, t) = lone(|c| c.segment_size = 16 << 20);
    let l = log("s", "w", 1);
    let writes = std::thread::spawn(move || {
        for i in 0..13 {
            // (of 7 MiB each, in segments on disk, and the last in memory)
            assert_eq!(to.store(1, &big(&l, i, 7 << 20)), AckStatus::Ok);
        }
        to
    });
    until("they are written", || {
        n.turn().unwrap();
        writes.is_finished()
    });
    let mut to = writes.join().unwrap();
    let least = |i: u64| Control::FetchLog {
        log: log("s", "w", 1),
        from_seq: i % 10,
        max_bytes: 1,
        times: false,
        end: None,
    };
    for i in 0..100 {
        to.put(Kind::Control, &serde_json::to_vec(&least(i)).unwrap())
            .unwrap();
    }
    // (all are taken: they are small, till they are read)
    let mut most = 0;
    until("no more is read for it", || {
        n.turn().unwrap();
        most = most.max(n.conns[&t].holds());
        n.conns[&t].later.len() > 80 && n.away == 0
    });
    assert!(most > CONN_OUT && most <= CONN_OUT + (READERS + 1) * MAX_FRAME_BYTES);
    // (what waits is its bytes, and what it is to be read by)
    let c = &n.conns[&t];
    let bytes = serde_json::to_vec(&least(0)).unwrap().len();
    assert!(c.asks > c.waits * (bytes + HELD), "{} bytes", c.asks);
    // (it waits for no thread, and no turn is made for it)
    assert!(n.conns[&t].stopped() && n.ready.is_empty());
    // (nor is what is stored, which others wait to ask: a client that reads nothing keeps nobody from it)
    let stored = Control::Stored { prefix: "".into() };
    n.control((t, 1 << 40), stored, true).unwrap();
    until("what is stored is said all the same", || {
        n.turn().unwrap();
        n.stores.is_empty() && n.walks.is_empty() && !n.storing() && n.away == 0
    });
    let reads = std::thread::spawn(move || {
        let of = |f: Frame| assert!(f.kind == Kind::Batches || f.req_id == 1 << 40);
        (0..101).for_each(|_| of(to.frame().unwrap()));
        to
    });
    until("each is answered", || {
        n.turn().unwrap();
        reads.is_finished()
    });
    let mut to = reads.join().unwrap();
    n.turn().unwrap();
    let c = &n.conns[&t];
    assert_eq!((c.asks, c.waits, c.room.made.load(Relaxed)), (0, 0, 0));

    // (an answer's head counts too)
    n.conns.get_mut(&t).unwrap().own = 0;
    n.error((t, 3), "no");
    assert_eq!(n.conns[&t].own, n.conns[&t].wire.queued);

    // (refusals)
    for _ in 0..1000 {
        to.put(Kind::Control, b"x").unwrap();
    }
    let had = n.count.asked[1];
    let mut own = 0;
    until("all are refused", || {
        n.read().unwrap();
        n.conns.get_mut(&t).unwrap().wire.came(false);
        n.ready.push(t);
        own = own.max(n.unsent());
        n.count.asked[1] == had + 1000
    });
    assert!(own > 10_000, "{own} bytes");

    // (what is asked again once more is applied takes as much as before)
    let ids = vec![BatchId {
        log: log("s", "w", 1),
        first_seq: 1 << 30,
    }];
    let ask = serde_json::to_vec(&Control::Fetch { ids }).unwrap();
    n.frame(t, Frame::new(Kind::Control, 8, Bytes::from(ask.clone())));
    let b = n.back.1.recv_timeout(Duration::from_secs(9)).unwrap();
    n.came(b).unwrap();
    let held: Vec<usize> = n.parked.values().map(|p| p.held).collect();
    assert_eq!(held, [ask.len() + HELD]);
    until("it is answered", || {
        n.turn().unwrap();
        n.parked.is_empty() && n.away == 0
    });

    // (and what is read by the places of files that are gone is asked again, not read)
    n.control((t, 9), least(0), true).unwrap();
    let Back::Read(job, _) = n.back.1.recv_timeout(Duration::from_secs(9)).unwrap() else {
        panic!("no read");
    };
    let had = n.count.asked[1];
    n.run += 1;
    n.came(Back::Later(job)).unwrap();
    n.run -= 1;
    assert_eq!((n.count.asked[1], n.away), (had + 1, 0));
    assert_eq!((n.conns[&t].asks, n.conns[&t].waits), (0, 0));

    // (what it asked last, and does not wait for)
    n.caught = false;
    for ask in [serde_json::to_vec(&least(0)).unwrap(), b"{}".to_vec()] {
        to.put(Kind::Control, &ask).unwrap();
    }
    let stored = Control::Stored { prefix: "".into() };
    n.control((t, 5), stored, true).unwrap();
    n.park(None, Ask::Control(Control::Status), (t, 6));
    n.park(Some(1 << 40), Ask::Control(Control::Status), (t, 7));
    assert_eq!((n.stores.len(), n.parked.len()), (1, 2));
    let room = n.conns[&t].room.clone();
    n.close(t, "it left");
    assert!(n.parked.is_empty() && room.full());
    n.turn().unwrap();
    assert!(n.stores.is_empty() && n.walks.is_empty() && n.away == 0);
}

/// Why: a read that waits for its client to read is of what the table had when it was asked. By then a stream of
/// it may be deleted, and its answer would show what is gone.
#[test]
fn a_read_that_waited_shows_nothing_deleted_since() {
    let (_dir, mut n, _to, t) = lone(|_| {});
    until("it leads", || {
        n.turn().unwrap();
        n.caught && n.core.leads()
    });
    for (gone, refused) in [(0, 0), (1, 1)] {
        let latest = Control::Latest { stream: "s".into() };
        n.control((t, 9), latest, true).unwrap();
        let Back::Read(mut job, _) = n.back.1.recv_timeout(Duration::from_secs(9)).unwrap() else {
            panic!("no read");
        };
        // (its lease was over long ago)
        job.by.until = 0;
        n.core.table.gone += gone;
        let had = n.count.asked[1];
        n.came(Back::Later(job)).unwrap();
        let b = n.back.1.recv_timeout(Duration::from_secs(9)).unwrap();
        n.came(b).unwrap();
        assert_eq!(n.count.asked[1] - had, refused);
    }
}

/// Why: each log that is asked for takes a view, and each view names every log of the stream: one request of a stream
/// of many logs took gigabytes, and was counted once it had them. A reader that is at the end takes one too.
#[test]
fn what_many_logs_take_is_counted_as_it_is_made() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let of = |i: u64| log("s", &format!("{i:0>250}"), 1);
    let writes = std::thread::spawn(move || {
        // (one frame: 500 appends of their own, each waiting for its fsync, outlast `until` on a busy runner)
        let many: Vec<_> = (0..500)
            .map(|i| encode_append(1, &batch(&of(i), 0, 1, 0)))
            .collect();
        let f = to
            .ask(Kind::AppendMany, &encode_append_many(&many))
            .unwrap();
        assert_eq!(f.kind, Kind::Ack, "{}", String::from_utf8_lossy(&f.body));
        let acks = decode_acks(f.body, 500).unwrap();
        assert!(acks.iter().all(|a| a.status == AckStatus::Ok));
        to
    });
    until("they are written", || {
        n.turn().unwrap();
        writes.is_finished()
    });
    let _to = writes.join().unwrap();
    let ids = |all: u64| {
        let ids = (0..all).map(|i| BatchId {
            log: of(i),
            first_seq: 0,
        });
        Control::Fetch { ids: ids.collect() }
    };
    n.made = 0;
    let e = n.control((t, 1), ids(500), true).unwrap_err();
    assert!(e.to_string().contains("too many logs"), "{e:#}");
    assert!(
        (CONN_OUT..CONN_OUT + (1 << 20)).contains(&n.made),
        "{}",
        n.made
    );
    n.made = 0;
    n.control((t, 2), ids(3), true).unwrap();
    assert!((3 * 500 * 250..1 << 20).contains(&n.made), "{}", n.made);
    let c = Control::ReadCursor {
        stream: "s".into(),
        cursor: (0..500).map(|i| (of(i).writer, 1, 1)).collect(),
        max_bytes: 1,
        times: false,
    };
    n.made = 0;
    n.control((t, 3), c, true).unwrap();
    assert!(n.made > 500 * 250, "{}", n.made);
}

/// Why: who has many connections that read nothing had another closed, for one answer larger than any of theirs.
#[test]
fn who_has_the_node_hold_the_most_is_closed() {
    let (_dir, mut n, _to, one) = lone(|_| {});
    let more: Vec<_> = (0..3).map(|_| dial(n.cfg.listen_tcp.unwrap())).collect();
    until("they are here", || {
        n.turn().unwrap();
        n.conns.len() == 1 + more.len()
    });
    for (&t, c) in &mut n.conns {
        (c.end, c.asks) = match t == one {
            // (once two of the others are closed, exactly as much as all may hold is: no more goes)
            true => (End::Client, ALL_OUT / 2 + 1),
            false => (End::Scoped(0), ALL_OUT / 2 - 1),
        };
    }
    n.shed();
    assert!(n.conns.contains_key(&one));
    assert_eq!(n.conns.len(), 2);
    n.conns.values_mut().for_each(|c| c.asks = 0);
}

/// Why: a client subscribes, and then no more: answered the other way round it hears for good what it
/// wants no more. What waited since before the leader's word is served before what comes after it.
#[test]
fn what_a_client_asked_first_is_served_first() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    n.caught = false;
    let latest = |s: &str| {
        Frame::new(Kind::Control, 0, {
            Bytes::from(serde_json::to_vec(&Control::Latest { stream: s.into() }).unwrap())
        })
    };
    n.frame(t, latest("a"));
    n.made = CONN_OUT + 1;
    n.caught = true;
    // (no room for it in this turn)
    n.wake_parked().unwrap();
    assert_eq!((n.parked.len(), n.conns[&t].early), (1, 1));
    n.frame(t, latest("b"));
    assert_eq!((n.parked.len(), n.conns[&t].early), (2, 2));
    // (what is held of it is what came)
    let body = latest("a").body.len();
    assert_eq!(n.conns[&t].asks, 2 * (body + HELD));
    // (nor is one refused that waits for its client only, however long)
    n.parked.values_mut().for_each(|p| p.until = n.now);
    n.wake_parked().unwrap();
    assert_eq!(n.parked.len(), 2);
    n.made = 0;
    n.wake_parked().unwrap();
    // (served in their order, and then they wait for what the log has)
    let wait: Vec<_> = n
        .parked
        .values()
        .map(|p| match &p.ask {
            Ask::Control(Control::Latest { stream }) => stream.clone(),
            _ => panic!("not served"),
        })
        .collect();
    assert_eq!((wait, n.conns[&t].early), (vec!["a".into(), "b".into()], 0));
    n.frame(t, latest("c"));
    assert_eq!((n.parked.len(), n.conns[&t].early), (3, 0));
    let reads = std::thread::spawn(move || (0..3).for_each(|_| drop(to.frame().unwrap())));
    until("all are answered", || {
        n.turn().unwrap();
        reads.is_finished()
    });
    reads.join().unwrap();
}

/// Why: a group's position of many logs takes the loop long to encode, for 60 bytes that ask. As many in a turn as
/// there is room for of what is only passed on, and the whole cell waits.
#[test]
fn what_the_loop_encodes_takes_more_of_a_turn() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    until("it leads", || {
        n.turn().unwrap();
        n.caught && n.core.leads()
    });
    let position = Control::Position {
        group: "g".into(),
        stream: "s".into(),
    };
    n.made = 0;
    n.control((t, 1), position, true).unwrap();
    n.flush();
    let len = to.frame().unwrap().body.len();
    assert!(
        // (and its frame's head)
        (JSON * len..=JSON * len + 13).contains(&n.made),
        "{} of {len}",
        n.made
    );
}

/// Why: whose turn it is goes by who was refused one, for whatever was short. Small answers to one
/// client had the turns begin again with another that always has more to decompress.
#[test]
fn who_was_refused_a_turn_has_the_next() {
    let (_dir, mut n, _a, _, mut more) = asked_much(3);
    let mut all: Vec<usize> = n.conns.keys().copied().collect();
    all.sort_unstable();
    let status = serde_json::to_vec(&Control::Status).unwrap();
    let mut ask = |n: &mut Node| {
        more.iter_mut()
            .for_each(|c| _ = c.put(Kind::Control, &status).unwrap());
        std::thread::sleep(Duration::from_millis(20));
        for &t in &all[1..] {
            let closed = &n.closed;
            let Some(c) = n.conns.get_mut(&t) else {
                panic!("connection {t} is gone; closed: {closed:?}");
            };
            c.wire.came(false);
            n.ready.push(t);
        }
        n.count.asked[0]
    };
    for _ in 0..2 {
        let had = ask(&mut n);
        (n.made, n.inflated) = (0, 0);
        // (whose turn ended with its last has nothing in hand: it is looked at first, then read)
        (0..2).for_each(|_| n.read().unwrap());
        assert_eq!(n.count.asked[0] - had, 3);
        // (room for one at a time)
        let had = ask(&mut n);
        for i in 1..=3 {
            n.made = CONN_OUT;
            n.read().unwrap();
            let is = (n.count.asked[0] - had, n.read_last.last);
            assert_eq!(is, (i, all[i as usize]));
        }
    }
    for (made, inflated) in [(CONN_OUT + 1, 0), (0, INFLATE + 1)] {
        (n.made, n.inflated, n.read_last.last) = (made, inflated, all[1]);
        n.ready.clear();
        n.ready.extend(&all[1..]);
        n.read().unwrap();
        assert_eq!((n.read_last.last, n.ready.len()), (all[1], 3));
        n.ready.clear();
        // (but nobody waits so to say who it is)
        let mut new = To::bare(n.cfg.listen_tcp.unwrap());
        let find = |n: &Node| Some(*n.conns.iter().find(|c| matches!(c.1.end, End::New(_)))?.0);
        until("it is there", || {
            n.turn().unwrap();
            find(&n).is_some()
        });
        let t = find(&n).unwrap();
        let h = serde_json::json!({ "token": "own", "protocol": PEER_PROTOCOL });
        new.put(Kind::Hello, h.to_string().as_bytes()).unwrap();
        std::thread::sleep(Duration::from_millis(20));
        (n.made, n.inflated) = (made, inflated);
        n.conns.get_mut(&t).unwrap().wire.came(false);
        n.ready.push(t);
        n.read().unwrap();
        assert!(matches!(n.conns[&t].end, End::Client));
        n.close(t, "done");
    }
}

/// Flips a byte of `what` wherever node `n`'s log has it.
fn damage(cell: &Cell, n: usize, what: &[u8]) {
    assert!(spoil(&cell.cfgs[n].data_dir.join(LOG), ".log", what) > 0);
}

fn leader(cell: &Cell, of: &[usize]) -> usize {
    let mut l = None;
    until("a node leads", || {
        l = of
            .iter()
            .copied()
            .find(|&n| cell.metric(n, "leader0_leads") == 1);
        l.is_some()
    });
    l.unwrap()
}

/// Why: with none of the log's newest in memory each reader at its end goes to the disk, and with all that
/// today's node keeps, a node has several times that in memory.
#[test]
fn of_the_logs_newest_as_much_is_in_memory_as_is_asked_up_to_a_bound() {
    let mut c = NodeConfig::single(0, "d", "x".into(), "own".into());
    let mut kept = |asked| {
        c.tail_cache_bytes = asked;
        core_cfg(&c, Shares::default())
            .unwrap()
            .log
            .tail_cache_bytes
    };
    assert_eq!([kept(0), kept(5000), kept(1 << 30)], [0, 5000, 64 << 20]);
}

/// Why: a segment that is due and not made yet is made by the thread that all else waits for. Written with
/// zeros that is seconds, for a whole cell: appends fail and another leads.
#[test]
fn a_segment_s_space_is_reserved_unless_the_config_has_it_written() {
    let mut c = NodeConfig::single(0, "d", "x".into(), "own".into());
    let mut reserved = |asked| {
        c.fallocate_spares = asked;
        core_cfg(&c, Shares::default())
            .unwrap()
            .log
            .fallocate_spares
    };
    let asked = [None, Some(true), Some(false)];
    assert_eq!(asked.map(&mut reserved), [true, true, false]);
}

/// Why: a client writes to the node it knows, and learns from its answers how long that takes. One cut
/// off that holds each append as long as a request may take has the client wait so long for each,
/// though the others have a new leader: in staging, a second an append for as long as the cut lasted.
#[test]
fn a_node_that_knows_no_leader_does_not_hold_what_it_is_sent() {
    let mut cell = Cell::new(3, |c| c.rpc_timeout_ms = 20_000);
    let mut to = cell.to(0);
    let l = log("a", "w", 1);
    assert_eq!(to.store(3, &batch(&l, 0, 1, 0)), AckStatus::Ok);
    cell.stop(1);
    cell.stop(2);
    until("it knows no leader", || {
        cell.metric(0, "leader0_control_leader_known") == 0
    });
    for i in 1..4 {
        let at = now();
        assert_eq!(to.append(1, &batch(&l, i, 1, 0)).status, AckStatus::Unknown);
        let took = now() - at;
        assert!(took < Duration::from_secs(5), "{took:?}");
        // (and not at once: a client counts its attempts, and an election takes a while)
        assert!(took > Duration::from_millis(200), "{took:?}");
    }
}

/// Why: a node cut off from the others must say that it does not know. A "no" of its own, or an
/// old answer given as the cell's, would have a client write twice or stop short of the end.
#[test]
fn without_a_majority_a_node_says_it_cannot_know() {
    let mut cell = Cell::new(3, |c| c.rpc_timeout_ms = 400);
    let mut to = cell.to(0);
    let l = log("a", "w", 1);
    let b = [0, 1, 2].map(|i| batch(&l, i, 1, 0));
    assert_eq!(to.store(3, &b[0]), AckStatus::Ok);
    let claim = |epoch| OwnerReq::Claim {
        stream: "own".into(),
        epoch,
    };
    until("a claim", || {
        matches!(to.own(&claim(1), &[]).unwrap().0, OwnerResp::Claimed { .. })
    });
    cell.stop(2);
    // (taken by two, and not by the three it asks for)
    until("two have it", || {
        let a = to.append(3, &b[1]);
        assert_eq!(a.status, AckStatus::Unknown);
        a.copies == 2
    });
    cell.stop(1);
    until("nobody leads", || {
        cell.page(0, "/ready").starts_with("HTTP/1.1 503")
    });
    // (what it has, it still gives for the lease: all it is asked for that is here)
    let none = batch(&l, 7, 1, 0);
    let ids = b[..2].iter().chain([&none]);
    let ids = ids.map(|b| Batch::parse(b.clone()).unwrap().id).collect();
    assert_eq!(to.read(&Control::Fetch { ids }), b[..2]);
    assert_eq!(to.append(1, &b[2]).status, AckStatus::Unknown);
    let own = OwnerReq::Append {
        stream: "own".into(),
        epoch: 1,
        expect: None,
        ckpt: false,
        told: false,
    };
    let e = Batch::encode(&log("own", OWNER, 1), 0, &[(0, b"x")]).unwrap();
    let ask = [
        (claim(2), Bytes::new()),
        (own, e),
        (
            OwnerReq::Current {
                stream: "own".into(),
                epoch: 1,
                told: false,
            },
            Bytes::new(),
        ),
    ];
    for (r, tail) in ask {
        let got = to.own(&r, &tail).unwrap().0;
        assert!(
            matches!(
                got,
                OwnerResp::Refused {
                    code: OwnerCode::Unknown,
                    ..
                }
            ),
            "{got:?} for {r:?}"
        );
    }
    let e = to
        .tell(&Control::Delete { stream: "a".into() })
        .unwrap_err();
    assert!(e.contains("no majority"), "{e}");
    let c = Control::Streams {
        prefix: String::new(),
        after: String::new(),
        limit: 9,
        local: false,
        have: None,
    };
    let e = to.tell(&c).unwrap_err();
    assert!(e.contains("a majority"), "{e}");
    // (nor to a mover, which would take what this one has for all there is)
    let f = to
        .ask(Kind::Raft, b"\0{\"mark\":{\"tenant\":\"acme\"}}")
        .unwrap();
    assert_eq!(f.kind, Kind::Error, "{f:?}");
    let Ok(ControlResp::Repair { errors, .. }) = to.tell(&Control::Repair) else {
        panic!("no answer")
    };
    assert_eq!(errors.len(), 1);
    // (nor does it give what it has any more: `model_lease`)
    let of = |what: &Bytes| Batch::parse(what.clone()).unwrap().id;
    until("the lease is over", || {
        let ids = vec![of(&b[0])];
        to.control(&Control::Fetch { ids }).unwrap().kind == Kind::Error
    });
}

/// Why: a client asks which nodes there are before anything else. The one node left of three refused
/// to say, and so nothing could be read from it. But one that heard nobody since it started may lack
/// what the others acknowledged, and a client is to wait for them.
/// Why: a name server that hangs must not stop the node that asks it: its peer's name is looked up
/// off the loop, and the two that are there go on.
#[test]
fn a_peer_whose_name_is_never_answered_for_stops_no_write() {
    let mut cell = Cell::new(3, |_| {});
    leader(&cell, &[0, 1, 2]);
    (0..3).for_each(|n| cell.stop(n));
    for n in 0..2 {
        for p in cell.cfgs[n].peers.iter_mut().filter(|p| p.id == 2) {
            p.addr = format!("tcp://{}:1", super::NEVER);
        }
        cell.start(n);
    }
    let l = leader(&cell, &[0, 1]);
    let mut to = cell.to(l);
    let log = log("a", "w", 1);
    // (for longer than a lookup takes here: on the loop, one of these would wait for one)
    let begun = crate::clock::mono();
    let mut i = 0;
    while crate::clock::mono() - begun < 10_000 {
        let asked = crate::clock::mono();
        assert_eq!(to.store(2, &batch(&log, i, 1, 0)), AckStatus::Ok);
        let took = crate::clock::mono() - asked;
        assert!(took < 5000, "{took} ms");
        i += 1;
        std::thread::sleep(Duration::from_millis(50));
    }
    // (one lookup at a time a node: not one more each tick while it hangs)
    let asked = super::ASKED.load(Relaxed);
    assert!((2..=6).contains(&asked), "{asked} lookups");
}

#[test]
fn a_node_that_is_alone_says_which_nodes_there_are() {
    let mut cell = Cell::new(3, |_| {});
    leader(&cell, &[0, 1, 2]);
    let ids = |cell: &Cell, n| match cell.to(n).tell(&Control::Nodes { stream: "a".into() }) {
        Ok(ControlResp::Nodes { nodes, .. }) => nodes.iter().map(|m| m.id).collect::<Vec<_>>(),
        x => panic!("{x:?}"),
    };
    // the one that does not answer is named last, whoever leads
    cell.stop(1);
    until("it is last", || {
        ids(&cell, 2) == [0, 2, 1] || ids(&cell, 2) == [2, 0, 1]
    });
    cell.stop(0);
    until("both are", || ids(&cell, 2) == [2, 0, 1]);
    assert_eq!(cell.metric(2, "leader0_peer_up{peer=\"0\"}"), 0);
    cell.stop(2);
    cell.start(2);
    let c = Control::Nodes { stream: "a".into() };
    let e = cell.to(2).tell(&c).unwrap_err();
    assert!(e.contains("heard none"), "{e}");
    // one that is the cell, on the operator's word, waits for nobody
    cell.stop(2);
    // (what an upgrade asks first: that its files open, and it changes none)
    let at = super::verify(cell.cfgs[2].clone(), Shares::default()).unwrap();
    assert!(at.1 > 0 && at.0 <= at.1, "{at:?}");
    assert_eq!(
        super::verify(cell.cfgs[2].clone(), Shares::default()).unwrap(),
        at
    );
    let mut none = cell.cfgs[2].clone();
    none.data_dir.push("none");
    let e = super::verify(none, Shares::default())
        .unwrap_err()
        .to_string();
    assert!(e.contains("holds no node of a cell"), "{e}");
    super::form(cell.cfgs[2].clone(), Shares::default()).unwrap();
    cell.start(2);
    until("it answers", || cell.to(2).tell(&c).is_ok());
    assert_eq!(ids(&cell, 2), [2, 0, 1]);
}

/// Why: an SDK asks which nodes there are as soon as the cell listens, and does not ask again
/// once refused. A node that has heard no peer yet holds the question until it has, and `/health`,
/// which testkits and probes wait for, says when it may be asked as `/ready` does.
#[test]
fn a_node_just_started_holds_the_question_of_its_nodes_until_it_hears_a_peer() {
    // (a question held is answered at this whatever it waited for: far past what hearing takes)
    let mut cell = Cell::new(3, |c| c.rpc_timeout_ms = 10_000);
    leader(&cell, &[0, 1, 2]);
    (0..3).for_each(|n| cell.stop(n));
    cell.start(2);
    // (it may still say that it replays its log)
    until("no leader", || {
        cell.page(2, "/health").contains("no leader")
    });
    let mut to = cell.to(2);
    let c = serde_json::to_vec(&Control::Nodes { stream: "a".into() }).unwrap();
    let id = to.put(Kind::Control, &c).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    let at = now();
    cell.start(0);
    let f = to.answer(id).unwrap();
    let took = now() - at;
    assert!(took < Duration::from_secs(5), "{took:?}");
    let said = String::from_utf8_lossy(&f.body);
    assert_eq!(f.kind, Kind::ControlResp, "{said}");
    until("it is healthy", || cell.page(2, "/health").contains("ok"));
}

/// Why: a client tries the nodes in the order it is told them, and counts them: an SDK reader is
/// at the end when all but one of them said so. So a frozen node is named last until it is heard
/// again, and is never left out: two names would let one node that lags answer alone. Asked of a
/// follower about a follower, the two that hear least of each other.
#[test]
fn a_frozen_node_is_named_last_and_never_left_out() {
    let cell = Cell::new(3, |_| {});
    let l = leader(&cell, &[0, 1, 2]);
    let (a, b) = ((l + 1) % 3, (l + 2) % 3);
    // (by its id it would come before the one that is asked)
    let (frozen, asked) = (a.min(b), a.max(b));
    let c = Control::Nodes { stream: "a".into() };
    let ids = |cell: &Cell| match cell.to(asked).tell(&c) {
        Ok(ControlResp::Nodes { nodes, .. }) => nodes.iter().map(|m| m.id).collect::<Vec<_>>(),
        x => panic!("{x:?}"),
    };
    let [l, frozen_id, asked_id] = [l, frozen, asked].map(|n| n as u32);
    let heard = [l, frozen_id, asked_id];
    until("all are heard", || ids(&cell) == heard);
    cell.freeze(frozen, true);
    let at = now();
    until("it is last", || ids(&cell) == [l, asked_id, frozen_id]);
    let took = now() - at;
    assert!(took < Duration::from_millis(2500), "{took:?}");
    cell.freeze(frozen, false);
    until("it is back in its place", || ids(&cell) == heard);
}

/// Passes what a node dials to the node at `to`, without what a leader appends to it while `lag`
/// is set: a follower that hears the cell, and falls behind it.
fn lagging(to: std::net::SocketAddr, lag: Arc<AtomicBool>) -> impl FnOnce(std::net::TcpListener) {
    move |l| {
        for from in l.incoming() {
            let (mut from, lag) = (from.unwrap(), lag.clone());
            let Ok(mut on) = Tcp::connect(to) else {
                continue;
            };
            let (mut back, mut answers) = (on.try_clone().unwrap(), from.try_clone().unwrap());
            std::thread::spawn(move || std::io::copy(&mut back, &mut answers));
            std::thread::spawn(move || {
                // (length, kind and id; a peer's frame of raft's: 1, its checksum, its type)
                let mut h = [0; 13];
                while from.read_exact(&mut h).is_ok() {
                    let n = u32::from_le_bytes(h[..4].try_into().unwrap()) as usize - 9;
                    let mut b = vec![0; n];
                    let append = h[4] == Kind::Raft as u8;
                    if from.read_exact(&mut b).is_err() {
                        break;
                    }
                    let append = append && b[0] == 1 && b[5] == 3;
                    if append && lag.load(Relaxed) {
                        continue;
                    }
                    if on.write_all(&h).and_then(|()| on.write_all(&b)).is_err() {
                        break;
                    }
                }
                let _ = on.shutdown(std::net::Shutdown::Both);
            });
        }
    }
}

/// Why: an SDK reader takes the newest values from all but one of the nodes it is told of. A node
/// that hears nothing of one peer and lags the other must not be told as one of two: it would be
/// asked alone, and answer without a write that was acknowledged.
#[test]
fn a_reader_of_a_follower_that_lags_still_reads_what_was_acknowledged() {
    let proxy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let at = format!("tcp://{}", proxy.local_addr().unwrap());
    let mut cell = Cell::new(3, |c| {
        for p in c.peers.iter_mut().filter(|p| p.id == 2) {
            p.addr = at.clone();
        }
    });
    let lag = Arc::new(AtomicBool::new(false));
    let to = cell.cfgs[2].listen_tcp.unwrap();
    let pass = lagging(to, lag.clone());
    std::thread::spawn(move || pass(proxy));
    // (node 2 is the one that lags: it does not lead)
    if leader(&cell, &[0, 1, 2]) == 2 {
        cell.stop(2);
        leader(&cell, &[0, 1]);
        cell.start(2);
    }
    // (it listens)
    drop(cell.to(2));
    let l = leader(&cell, &[0, 1]);
    let at = [0, 1, 2].map(|n| format!("tcp://{}", cell.cfgs[n].listen_tcp.unwrap()));
    let client = |n: usize| leader0_client::Client::connect(&at[n..=n], "own").unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    // (written without an SDK: its hedge could log a second copy that node 2 alone would lack)
    let of = log("s", "w", 1);
    let mut to = cell.to(l);
    let mut put = |seq: u64, v: &str| {
        let events = [(seq + 1, &b"k"[..], v.as_bytes())];
        let b = Batch::encode_keyed(&of, seq, &events).unwrap();
        assert_eq!(to.store(2, &b), AckStatus::Ok);
    };
    put(0, "old");
    // (a new reader each time: one keeps the nodes it was told of for a while)
    let latest = || rt.block_on(client(2).latest("s")).unwrap();
    let is = |v: &'static str| [(b"k".to_vec(), Bytes::from(v))];
    until("node 2 has it", || latest() == is("old"));
    lag.store(true, Relaxed);
    put(1, "new");
    cell.stop(1 - l);
    // (long past `QUIET`: node 2 knows that it hears nothing of the one that stopped)
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(latest(), is("new"));
    // (node 2 was never appended to past the proxy)
    assert_eq!(cell.metric(l, "leader0_leads"), 1);
}

/// Why: a group's position and a stream's floor are each answered by one node if the client has no
/// other. A node that knows the group or the stream and lags would answer what was so before: an SDK's
/// `rewind` counts its generation from that answer, so one from it is answered and does nothing.
#[test]
fn a_follower_that_lags_answers_no_older_position_or_floor() {
    let proxy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let at = format!("tcp://{}", proxy.local_addr().unwrap());
    let mut cell = Cell::new(3, |c| {
        for p in c.peers.iter_mut().filter(|p| p.id == 2) {
            p.addr = at.clone();
        }
    });
    let lag = Arc::new(AtomicBool::new(false));
    let pass = lagging(cell.cfgs[2].listen_tcp.unwrap(), lag.clone());
    std::thread::spawn(move || pass(proxy));
    // (node 2 is the one that lags: it does not lead)
    if leader(&cell, &[0, 1, 2]) == 2 {
        cell.stop(2);
        leader(&cell, &[0, 1]);
        cell.start(2);
    }
    // (it listens)
    drop(cell.to(2));
    let l = leader(&cell, &[0, 1]);
    let at = [0, 1, 2].map(|n| format!("tcp://{}", cell.cfgs[n].listen_tcp.unwrap()));
    let client = |n: usize| leader0_client::Client::connect(&at[n..=n], "own").unwrap();
    let (writer, alone) = (client(l), client(2));
    let rt = tokio::runtime::Runtime::new().unwrap();
    let to_seq = |seq| [(log("s", "w", 1), seq)].into_iter().collect();
    let position = |c: &leader0_client::Client| {
        let p = rt.block_on(c.position("g", "s"));
        p.map(|p| {
            p.0.unwrap_or_default()
                .iter()
                .map(|x| x.2)
                .collect::<Vec<_>>()
        })
    };
    assert_eq!(
        cell.to(l).store(2, &batch(&log("s", "w", 1), 0, 9, 0)),
        AckStatus::Ok
    );
    rt.block_on(writer.commit("g", "s", &to_seq(5))).unwrap();
    until("node 2 has it", || position(&alone).ok() == Some(vec![5]));
    lag.store(true, Relaxed);
    rt.block_on(writer.rewind("g", "s", &to_seq(2))).unwrap();
    let Ok(ControlResp::Deleted { epoch }) =
        cell.to(l).tell(&Control::Delete { stream: "s".into() })
    else {
        panic!("not deleted")
    };
    // what it cannot say as of now, it does not say
    let said = position(&alone);
    assert!(said.as_ref().map_or(true, |p| *p != [5]), "{said:?}");
    let floor = rt.block_on(alone.deleted_below("s"));
    assert!(floor.as_ref().map_or(true, |f| *f == epoch), "{floor:?}");
    // and says it once it has caught up
    lag.store(false, Relaxed);
    until("it has caught up", || {
        position(&alone).ok() == position(&writer).ok()
            && rt.block_on(alone.deleted_below("s")).ok() == Some(epoch)
    });
}

/// Why: a client leaves a node that does not answer for whom another names (`CellTold`, rule `level`). A node
/// that is back follows the leader long before it has the log, and answers for an append only then: a client
/// that it told so stayed with it, and was not answered for 0.6 s.
#[test]
fn a_node_names_its_leader_once_it_is_level() {
    let proxy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let at = format!("tcp://{}", proxy.local_addr().unwrap());
    let mut cell = Cell::new(3, |c| {
        for p in c.peers.iter_mut().filter(|p| p.id == 2) {
            p.addr = at.clone();
        }
    });
    let lag = Arc::new(AtomicBool::new(false));
    let pass = lagging(cell.cfgs[2].listen_tcp.unwrap(), lag.clone());
    std::thread::spawn(move || pass(proxy));
    // (a cell is formed by all of its nodes)
    leader(&cell, &[0, 1, 2]);
    cell.stop(2);
    let l = leader(&cell, &[0, 1]);
    let said = |cell: &Cell, n| match cell.to(n).tell(&Control::Nodes { stream: "a".into() }) {
        Ok(ControlResp::Nodes { follows, .. }) => follows.map(|f| (f.leader, f.term)),
        r => panic!("{r:?}"),
    };
    let b = batch(&log("a", "w", 1), 0, 1, 0);
    assert_eq!(cell.to(l).store(2, &b), AckStatus::Ok);
    lag.store(true, Relaxed);
    cell.start(2);
    until("node 2 follows it", || {
        cell.metric(2, "leader0_control_leader_known") == 1
    });
    // (a runner that stalls has another elected: each is asked anew, and those that are level say the same)
    let level = |cell: &Cell, n| said(cell, n).filter(|f| f.0.is_some());
    until("those that are level name it", || {
        level(&cell, 0).is_some() && level(&cell, 0) == level(&cell, 1)
    });
    assert_eq!(said(&cell, 2).unwrap().0, None, "behind");
    lag.store(false, Relaxed);
    until("it is level", || {
        level(&cell, 2).is_some() && level(&cell, 2) == level(&cell, 0)
    });
}

/// Why: where all nodes are behind, as after a power cut, a client whose home is dead would hear of no
/// leader (`CellTold`, rule `leads`).
#[test]
fn a_node_that_leads_names_itself_behind_or_not() {
    let (_dir, mut n, _to, _) = lone(|_| {});
    n.caught = false;
    let f = n.follows();
    assert_eq!((f.leader, f.term), (Some(n.cfg.id), n.core.term()));
}

/// Why: what a node says of itself goes to every peer, for as long as the cell runs, so an idle one is
/// to say it as often as its peers need it to be heard (`QUIET`), and no more.
#[test]
fn an_idle_node_says_its_word_ten_times_a_second() {
    let (_dir, mut n, _to, _) = lone(|_| {});
    let (_far, p) = joined(&mut n, End::Peer(5));
    n.links.insert(5, p);
    let mut words = |ticks: std::ops::Range<u64>| {
        let said = ticks.filter(|&i| {
            let was = n.conns[&p].wire.queued;
            n.tick(i).unwrap();
            n.conns[&p].wire.queued > was
        });
        said.count()
    };
    words(1..101); // (it comes to lead)
    assert_eq!(words(101..201), 10);
}

/// Why: a node is stopped for every upgrade. What it took is answered, whether it leads or not, and
/// the cell goes on without an election's wait; a client that does not read holds up that node only.
#[test]
fn a_node_that_is_to_stop_answers_what_it_took_and_hands_over_the_lead() {
    for leads in [true, false] {
        let mut cell = Cell::new(3, |_| {});
        let l = leader(&cell, &[0, 1, 2]);
        let n = if leads { l } else { (l + 1) % 3 };
        let rest: Vec<usize> = (0..3).filter(|&x| x != n).collect();
        let big = big(&log("big", "w", 1), 0, 300_000);
        let mut slow = cell.to(n);
        assert_eq!(slow.store(3, &big), AckStatus::Ok);
        // (hundreds of answers of that, which nobody reads)
        for _ in 0..100 {
            slow.put(Kind::Control, &serde_json::to_vec(&all_of("big")).unwrap())
                .unwrap();
        }
        let of = log("a", "w", 1);
        let mut to = cell.to(n);
        let all: Vec<Bytes> = (0..2000).map(|i| batch(&of, i, 1, 0)).collect();
        for b in &all {
            to.put(Kind::Append, &encode_append(3, b)).unwrap();
        }
        let reads = "leader0_requests_total{kind=\"control\",outcome=\"ok\"}";
        // (and it takes no more of who does not read)
        until("it took them", || cell.metric(n, reads) >= 20);
        let mut acked = 0;
        cell.up[n].as_ref().unwrap().leave.store(true, Relaxed);
        let e = loop {
            match to.frame() {
                Ok(f) => assert_eq!(parse_frame_ack(&f).unwrap().status, AckStatus::Ok),
                Err(e) => break e.downcast::<io::Error>().unwrap(),
            }
            acked += 1;
        };
        // (an end, and no reset, which takes back the last answers: it did not read all it was sent)
        assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof);
        assert!(std::net::TcpStream::connect(cell.cfgs[n].listen_tcp.unwrap()).is_err());
        let other = leader(&cell, &rest);
        let next = batch(&log("b", "w", 1), 0, 1, 0);
        assert_eq!(cell.to(other).append(2, &next).status, AckStatus::Ok);
        assert!(leads || other == l);
        assert!(
            !cell.up[n]
                .as_ref()
                .unwrap()
                .at
                .as_ref()
                .unwrap()
                .is_finished()
        );
        drop(slow);
        let up = cell.up[n].as_mut().unwrap();
        until("it stops", || up.at.as_ref().unwrap().is_finished());
        assert!(up.end().unwrap().is_none());
        cell.up[n] = None;
        // all that is in the cell of its writer was answered, and nothing more
        assert_eq!(cell.to(other).read(&all_of("a")), all[..acked]);
        cell.start(n);
        until("it is back", || {
            cell.to(n).read(&all_of("a")).len() == acked
        });
    }
}

/// Why: while a lost disk is made good the cell counts on its two others, and a node that went in the
/// middle left it with no majority till it was back. One that is to stop waits for the new disk to be
/// a member.
#[test]
fn a_node_that_is_to_stop_waits_for_a_disk_that_is_taken_in() {
    for leads in [true, false] {
        let mut cell = Cell::new(3, |_| {});
        let l = leader(&cell, &[0, 1, 2]);
        let of = log("a", "w", 1);
        (0..50).for_each(|i| _ = cell.to(l).store(3, &batch(&of, i, 1, 0)));
        let (n, lost) = if leads {
            (l, (l + 1) % 3)
        } else {
            ((l + 1) % 3, (l + 2) % 3)
        };
        cell.stop(lost);
        std::fs::remove_dir_all(&cell.cfgs[lost].data_dir).unwrap();
        let slow = crate::disk::slow(&cell.cfgs[lost].data_dir, Duration::from_millis(300));
        cell.start(lost);
        let (third, mut waited) = (3 - n - lost, 0);
        until("the new disk is heard of", || {
            let knows = |n: usize| cell.metric(n, "leader0_voters_changing") == 1;
            knows(n) && knows(third)
        });
        cell.up[n].as_ref().unwrap().leave.store(true, Relaxed);
        // (as the third sees it, asked after: it was not through when it was looked at)
        until("it is taken in", || {
            let gone = cell.up[n].as_ref().unwrap();
            let gone = gone.at.as_ref().unwrap().is_finished();
            let through = cell.metric(third, "leader0_voters_changing") == 0;
            assert!(through || !gone, "it stopped in the middle");
            waited += !through as u32;
            through
        });
        assert!(waited > 0);
        drop(slow);
        let left = cell.up[n].as_mut().unwrap();
        until("it stops", || left.at.as_ref().unwrap().is_finished());
        assert!(left.end().unwrap().is_none());
        cell.up[n] = None;
        let rest: Vec<usize> = (0..3).filter(|&x| x != n).collect();
        let other = leader(&cell, &rest);
        assert_eq!(
            cell.to(other).store(2, &batch(&of, 50, 1, 0)),
            AckStatus::Ok
        );
    }
}

/// Why: over TLS an end with no word of it may be anyone's who cut the line, and a client's library
/// says so as an error. A node that is stopped for an upgrade says that it was the end.
#[test]
fn a_node_that_stops_says_so_over_tls() {
    let dir = tempfile::tempdir().unwrap();
    let tls = crate::tls::model::files(dir.path());
    let mut cell = Cell::new(1, |c| c.tls = Some(tls.clone()));
    let mut to = cell.to(0);
    assert_eq!(
        to.store(1, &batch(&log("a", "w", 1), 0, 1, 0)),
        AckStatus::Ok
    );
    let up = cell.up[0].as_mut().unwrap();
    up.leave.store(true, Relaxed);
    assert_eq!(to.s.read(&mut [0; 9]).map_err(|e| e.to_string()), Ok(0));
    drop(to);
    until("it stops", || up.at.as_ref().unwrap().is_finished());
}

/// Why: an operator runs `leader0-node suspend`, `resume`, `demo` and `read` as typed, with a
/// cluster file of `tls://` nodes and their CA: the cell is to do what each says, and a run with a
/// file that is not there to fail.
#[test]
fn an_operator_s_commands_reach_the_cell_as_they_are_typed() {
    let dir = tempfile::tempdir().unwrap();
    let tls = crate::tls::model::files(dir.path());
    let cell = Cell::new(1, |c| c.tls = Some(tls.clone()));
    let file = dir.path().join("cluster.json");
    let node = format!("tls://{}", cell.cfgs[0].listen_tcp.unwrap());
    let json = serde_json::json!({"token": "own", "nodes": [node], "ca": tls.ca});
    std::fs::write(&file, json.to_string()).unwrap();
    let cli = |args: &[&str], at: &std::path::Path| {
        let all = ["leader0-node"].iter().chain(args).copied().map(Into::into);
        crate::cli::main_of(all.chain(["--cluster".into(), at.into()]))
    };
    let b = |first| batch(&log("a/s", "w", 1), first, 1, 0);
    assert_eq!(cell.to(0).store(1, &b(0)), AckStatus::Ok);
    cli(&["suspend", "--prefix", "a/", "--reads"], &file).unwrap();
    // (a client of a suspended prefix is told to ask again)
    assert_eq!(cell.to(0).append(1, &b(1)).status, AckStatus::Unknown);
    cli(&["resume", "--prefix", "a/"], &file).unwrap();
    assert_eq!(cell.to(0).store(1, &b(1)), AckStatus::Ok);
    cli(&["demo", "--count", "2", "--stream", "a/d"], &file).unwrap();
    cli(&["read", "--stream", "a/d"], &file).unwrap();
    let e = cli(&["streams"], &dir.path().join("none.json")).unwrap_err();
    assert!(format!("{e:#}").contains("none.json"), "{e:#}");
}

/// Why: a write that meets a full disk ends the node, and three nodes that hold the same meet it
/// together. The cell stops short of that, answers what a client may send again, still serves and
/// deletes, and goes on once a majority has room, its leader in it.
#[test]
fn a_cell_whose_disks_fill_refuses_writes_and_goes_on_once_there_is_room() {
    let cell = Cell::new(3, |_| {});
    let l = leader(&cell, &[0, 1, 2]);
    let size = |n: usize, mb: u64| (cell.up[n].as_ref().unwrap().disk).store(mb << 20, Relaxed);
    let used = |n: usize| leader0_export::disk::du(&cell.cfgs[n].data_dir);
    (0..3).for_each(|n| size(n, 24));
    let of = log("a", "w", 1);
    let (mut all, mut to) = (vec![], cell.to(l));
    let refused = (0..1_000).find(|&i| {
        let b = big(&of, i, 100_000);
        let a = to.append(3, &b);
        match a.status {
            AckStatus::Ok => all.push(b),
            s => assert_eq!((s, a.copies), (AckStatus::Unknown, 0)),
        }
        a.status != AckStatus::Ok
    });
    assert!(refused.is_some_and(|i| i > 100), "{refused:?}");
    let gate = |n: usize, of: &str| {
        cell.metric(n, &format!("leader0_write_gate_{of}{{resource=\"disk\"}}"))
    };
    assert_eq!((gate(l, "closed"), gate(l, "refused_total")), (1, 1));
    let next = |i: u64| big(&log("b", "w", 1), i, 100_000);
    until("each says so", || (0..3).all(|n| gate(n, "closed") == 1));
    // (for good: a segment's files, once made, take a little less than they did)
    (0..3).for_each(|n| size(n, 23));
    for n in 0..3 {
        assert_eq!(cell.to(n).append(1, &next(0)).status, AckStatus::Unknown);
        assert!(used(n) < 24 << 20);
        // (a position takes room too)
        let no = cell.to(n).tell(&commit("a", "g", vec![("w".into(), 1, 1)]));
        assert!(no.unwrap_err().contains("nearly full"));
        let got = cell.to(n).read(&all_of("a"));
        assert_eq!(got[..], all[..got.len()]);
    }
    let gone = Control::Delete { stream: "a".into() };
    cell.to(0).tell(&gone).unwrap();
    // one with room is no majority
    let (one, other) = ((l + 1) % 3, (l + 2) % 3);
    size(one, 1000);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(cell.to(one).append(1, &next(0)).status, AckStatus::Unknown);
    // two are, and the one without gives up the lead
    size(other, 1000);
    assert_eq!(cell.to(one).store(2, &next(0)), AckStatus::Ok);
    assert_ne!(leader(&cell, &[0, 1, 2]), l);
    let mut to = cell.to(other);
    for i in 1..200 {
        assert_eq!(to.store(2, &next(i)), AckStatus::Ok);
    }
    // (it takes what it has room for, and stays up)
    assert_eq!(cell.to(l).append(1, &next(200)).status, AckStatus::Unknown);
    assert!(used(l) < 24 << 20);
    size(l, 1000);
    assert_eq!(cell.to(l).store(3, &next(200)), AckStatus::Ok);
}

fn commit(stream: &str, group: &str, cursor: WireCursor) -> Control {
    Control::Commit {
        group: group.into(),
        stream: stream.into(),
        cursor,
        generation: 1,
        missed: vec![],
    }
}

/// Why: the log is every tenant's, and retention by its size drops the oldest of it, whoever wrote
/// what is new. A position that names one log thousands of times was a megabyte of it.
#[test]
fn a_position_is_in_the_log_with_each_name_once() {
    let cell = Cell::new(1, |_| {});
    let mut to = To::new(cell.cfgs[0].listen_tcp.unwrap(), "scoped");
    let w = "w".repeat(250);
    assert_eq!(
        to.store(1, &batch(&log("a", &w, 1), 0, 5, 0)),
        AckStatus::Ok
    );
    let used = || leader0_export::disk::du(&cell.cfgs[0].data_dir);
    let had = used();
    // (the first counts, as where positions are joined)
    let mut cursor = vec![(w.clone(), 1, 3)];
    cursor.resize(4096, (w.clone(), 1, 4));
    for _ in 0..8 {
        to.tell(&commit("a", "g", cursor.clone())).unwrap();
    }
    let more = used().saturating_sub(had);
    assert!(more < 2 << 20, "{more} bytes for eight positions of a log");
    let at = Control::Position {
        group: "g".into(),
        stream: "a".into(),
    };
    let ControlResp::Cursor { cursor, .. } = to.tell(&at).unwrap() else {
        panic!("no position");
    };
    assert_eq!(cursor, Some(vec![(w, 1, 3)]));
}

/// Why: a group is held in memory by every node for as long as the cell. A token that only reads could
/// make them without end. Those it has go on, and so do another token's.
#[test]
fn a_token_s_groups_are_bounded() {
    let cell = Cell::new(1, |c| {
        let one = |t: &str, p: &str| TokenConfig {
            token: t.into(),
            prefixes: vec![p.into()],
            append_bytes_per_s: Some(100 << 20),
            ..c.tokens[0].clone()
        };
        c.tokens = vec![one("scoped", "a"), one("other", "b")];
    });
    let at = cell.cfgs[0].listen_tcp.unwrap();
    for s in ["a", "b"] {
        let b = batch(&log(s, "w", 1), 0, 5, 0);
        assert_eq!(cell.to(0).store(1, &b), AckStatus::Ok);
    }
    let mut to = To::new(at, "scoped");
    let mut take = |g: usize, n: u64| {
        let group = format!("{g:0>200}");
        to.tell(&commit("a", &group, vec![("w".into(), 1, n)]))
    };
    // (256, a group's name of 200, `a`, and `w` with 64)
    let most = table::MOST_HELD / (256 + 200 + 1 + 65);
    for g in 0..most {
        take(g, 1).unwrap();
    }
    let why = take(most, 1).unwrap_err();
    assert!(why.contains("a group that is there"), "{why}");
    take(0, 2).unwrap();
    // (into the logs that the writer begins later too: refused, it reads again from its old place whenever it
    // starts, for good)
    let b = batch(&log("a", "w", 2), 0, 5, 0);
    assert_eq!(cell.to(0).store(1, &b), AckStatus::Ok);
    let of = vec![("w".into(), 1, 2), ("w".into(), 2, 1)];
    To::new(at, "scoped")
        .tell(&commit("a", &format!("{:0>200}", 0), of))
        .unwrap();
    let mut other = To::new(at, "other");
    other
        .tell(&commit("b", "g", vec![("w".into(), 1, 1)]))
        .unwrap();
}

/// Why: a rate that holds for appends alone is none: whatever else a token may write is in the same
/// log, and takes the room of the others'.
#[test]
fn a_token_s_rate_is_of_all_that_it_writes() {
    let cell = Cell::new(1, |c| {
        c.tokens[0].append_bytes_per_s = Some(20_000);
        let reads = TokenConfig {
            token: "reads".into(),
            write: false,
            append_bytes_per_s: None,
            ..c.tokens[0].clone()
        };
        c.tokens.push(reads);
    });
    let at = cell.cfgs[0].listen_tcp.unwrap();
    let logs: Vec<_> = (0..40).map(|i| format!("{i:0>250}")).collect();
    for w in &logs {
        let b = batch(&log("a", w, 1), 0, 5, 0);
        assert_eq!(cell.to(0).store(1, &b), AckStatus::Ok);
    }
    // (10 KB)
    let cursor: WireCursor = logs.iter().map(|w| (w.clone(), 1, 1)).collect();
    let body = |c: &Control| serde_json::to_vec(c).unwrap();
    let owner = |r: &OwnerReq, tail: &[u8]| encode_owner(r, tail).to_vec();
    let commits = body(&commit("a", "g", cursor));
    let deletes = body(&Control::DeleteOwned {
        stream: format!("a/{:0>240}", 1),
        epoch: 1,
    });
    let claims = owner(
        &OwnerReq::Claim {
            stream: format!("a/{:0>240}", 1),
            epoch: 1,
        },
        &[],
    );
    let own = big(&log("a/owned", OWNER, 1), 0, 10_000);
    let owns = owner(
        &OwnerReq::Append {
            stream: "a/owned".into(),
            epoch: 1,
            expect: None,
            ckpt: false,
            told: false,
        },
        &own,
    );
    let over = |of: &str| {
        cell.metric(
            0,
            &format!("leader0_token_over_rate_total{{token=\"{of}\"}}"),
        )
    };
    let mut had = 0;
    let all = [
        (Kind::Control, commits.clone(), 20),
        (Kind::Control, deletes, 600),
        (Kind::Owner, claims, 600),
        (Kind::Owner, owns, 20),
    ];
    // (each many times what the rate gives in a second)
    for (kind, body, n) in all {
        let mut to = To::new(at, "scoped");
        let ids: Vec<u64> = (0..n).map(|_| to.put(kind, &body).unwrap()).collect();
        // (each is answered, that it was not done too)
        let said: Vec<Frame> = ids.iter().map(|_| to.frame().unwrap()).collect();
        let now = over("a");
        assert!(
            now > had + n / 4,
            "{kind:?}: {} of {n}: {:?}",
            now - had,
            said[0].body
        );
        let why = |f: &Frame| f.body.windows(8).any(|w| w == b"the rate");
        let refused = said.iter().filter(|f| why(f)).count() as u64;
        assert_eq!(refused, now - had);
        had = now;
        std::thread::sleep(Duration::from_millis(2000));
    }
    // one that may only read says where it is, and has a rate though nobody gave it one
    let mut to = To::new(at, "reads");
    let moved = commit("a", "readers", vec![(logs[0].clone(), 1, 2)]);
    assert!(matches!(to.tell(&moved), Ok(ControlResp::Committed)));
    let ids: Vec<u64> = (0..200)
        .map(|_| to.put(Kind::Control, &commits).unwrap())
        .collect();
    let said = ids.iter().map(|_| to.frame().unwrap());
    let refused = said.filter(|f| f.kind == Kind::Error).count();
    assert!((50..180).contains(&refused), "{refused} of 200");
}

/// Zeros, nearly 8 MiB of them in a few hundred bytes: no number of these is `INFLATE` to the byte.
fn zeros(l: &LogId, first: u64) -> Bytes {
    let p = vec![0; (8 << 20) - 1000];
    Batch::encode_with(BatchCodec::Zstd, l, first, &[(1, b"", &p)]).unwrap()
}

/// Why: a frame of some kilobytes decompresses to gigabytes. On the loop in one go that is longer than
/// the peers wait for a leader. In pieces it is still in the order it was sent in.
#[test]
fn a_frame_is_decompressed_a_piece_a_turn_and_in_its_order() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let l = log("a", "w", 1);
    let all: Vec<Bytes> = (0..20).map(|i| encode_append(1, &zeros(&l, i))).collect();
    // (the next of the writer comes in a frame of its own, right behind)
    let next = encode_append(1, &batch(&l, 20, 1, 0));
    let asks = std::thread::spawn(move || {
        let many = to.put(Kind::AppendMany, &encode_append_many(&all)).unwrap();
        let one = to.put(Kind::Append, &next).unwrap();
        let acks = decode_acks(to.answer(many).unwrap().body, 20).unwrap();
        (acks, parse_frame_ack(&to.answer(one).unwrap()).unwrap(), to)
    });
    let (mut turns, mut most) = (0, 0);
    until("they are answered", || {
        n.turn().unwrap();
        turns += (n.inflated > 0) as u32;
        most = most.max(n.inflated);
        asks.is_finished()
    });
    let (acks, last, mut to) = asks.join().unwrap();
    assert!(acks.len() == 20 && acks.iter().all(|a| a.status == AckStatus::Ok));
    assert_eq!(last.status, AckStatus::Ok);
    assert!(most <= INFLATE + (8 << 20), "{most} bytes in a turn");
    assert!(turns >= 7, "{turns} turns");

    // a client that goes with its frame half taken leaves nothing behind, and a node that stops
    // answers a frame that it has begun
    let l = log("a", "v", 1);
    let all: Vec<Bytes> = (0..20).map(|i| encode_append(1, &zeros(&l, i))).collect();
    for goes in [false, true] {
        to.put(Kind::AppendMany, &encode_append_many(&all)).unwrap();
        until("it is begun", || {
            n.turn().unwrap();
            n.conns[&t].rest.is_some()
        });
        match goes {
            true => n.close(t, "gone"),
            false => n.leaving = true,
        }
        until("no frame is left", || {
            n.turn().unwrap();
            n.frames.is_empty()
        });
        n.leaving = false;
        if !goes {
            let acks = decode_acks(to.frame().unwrap().body, 20).unwrap();
            assert!(acks.iter().all(|a| a.status == AckStatus::Ok));
        }
    }
}

/// Why: who opens a connection for each frame would always have a newer one, and be read before the others.
#[test]
fn who_always_comes_anew_keeps_nobody_waiting() {
    let (_dir, mut n, mut to, _) = lone(|_| {});
    let at = n.cfg.listen_tcp.unwrap();
    let h = serde_json::json!({ "token": "own", "protocol": PEER_PROTOCOL }).to_string();
    let bomb = |i| encode_append(1, &zeros(&log("b", "w", 1), i));
    let frame = encode_append_many(&(0..3).map(bomb).collect::<Vec<_>>());
    let mut all = vec![];
    let mut comes = |n: &mut Node| {
        let mut b = To::bare(at);
        b.put(Kind::Hello, h.as_bytes()).unwrap();
        b.put(Kind::AppendMany, &frame).unwrap();
        all.push(b);
        std::thread::sleep(Duration::from_millis(5));
        n.turn().unwrap();
    };
    // (from here on each turn has a new one that takes all of it)
    (0..3).for_each(|_| comes(&mut n));
    let asked = to.put(
        Kind::Control,
        &serde_json::to_vec(&Control::Status).unwrap(),
    );
    let reads = std::thread::spawn(move || to.answer(asked.unwrap()).unwrap().kind);
    let mut turns = 0;
    while !reads.is_finished() {
        comes(&mut n);
        turns += 1;
        assert!(turns < 40, "it never has a turn");
    }
    assert_eq!(reads.join().unwrap(), Kind::ControlResp);
}

/// Why: what a client sends ahead waits on its side. Read and not taken, it is memory that nothing counts, and
/// some bytes of it keep a turn from taking more.
#[test]
fn what_is_not_decompressed_yet_is_not_read_ahead() {
    for many in [false, true] {
        let (_dir, mut n, to, t) = lone(|_| {});
        // (each more than a turn decompresses, and larger than it need be, for the sockets hold little of it)
        let one = |i| {
            let p: Vec<u8> = (0..24 << 20)
                .map(|b: u32| {
                    if b < 64 << 10 {
                        (b.wrapping_mul(b | 1).wrapping_mul(0x9E37_79B9) >> 24) as u8
                    } else {
                        0
                    }
                })
                .collect();
            let l = log("a", "w", 1);
            encode_append(
                1,
                &Batch::encode_with(BatchCodec::Zstd, &l, i, &[(1, b"", &p)]).unwrap(),
            )
        };
        let (kind, body) = match many {
            false => (Kind::Append, one(0)),
            true => (Kind::AppendMany, encode_append_many(&[one(0), one(1)])),
        };
        let size = body.len();
        let all = (24 << 20) / size;
        let s = to.sock.as_ref().unwrap().try_clone().unwrap();
        let sends = std::thread::spawn(move || {
            let mut to = to;
            (0..all).all(|_| to.put(kind, &body).is_ok())
        });
        let mut most = 0;
        for _ in 0..40 {
            n.turn().unwrap();
            most = most.max(n.conns[&t].wire.input.len());
        }
        assert!(size > 32 << 10 && most > size, "{size} {most}");
        assert!(most <= 3 << 20, "{most} bytes read ahead");
        s.shutdown(std::net::Shutdown::Both).unwrap();
        sends.join().unwrap();
        // (nor is anything taken for who is gone)
        until("it is gone", || {
            n.turn().unwrap();
            n.conns.is_empty() && n.frames.is_empty()
        });
    }
}

/// Why: one that always has more to decompress is not to keep another's waiting.
#[test]
fn who_has_much_to_decompress_takes_turns() {
    let (_dir, mut n, mut a, t) = lone(|_| {});
    let at = n.cfg.listen_tcp.unwrap();
    let mut b = To::bare(at);
    let h = serde_json::json!({ "token": "own", "protocol": PEER_PROTOCOL });
    b.put(Kind::Hello, h.to_string().as_bytes()).unwrap();
    until("the other is greeted", || {
        n.turn().unwrap();
        let clients = n.conns.values().filter(|c| matches!(c.end, End::Client));
        clients.count() == 2
    });
    let other = *n.conns.keys().find(|&&x| x != t).unwrap();
    let frame = |s: &str| {
        let l = log(s, "w", 1);
        let all: Vec<Bytes> = (0..12).map(|i| encode_append(1, &zeros(&l, i))).collect();
        encode_append_many(&all)
    };
    a.put(Kind::AppendMany, &frame("a")).unwrap();
    b.put(Kind::AppendMany, &frame("b")).unwrap();
    until("both are begun", || {
        n.turn().unwrap();
        [t, other].iter().all(|x| n.conns[x].rest.is_some())
    });
    let left =
        |n: &Node| [t, other].map(|x| n.conns[&x].rest.as_ref().map_or(0, |r| r.bodies.len()));
    let had = left(&n);
    n.turn().unwrap();
    n.turn().unwrap();
    let now = left(&n);
    assert!((0..2).all(|i| now[i] < had[i]), "{had:?} {now:?}");
    // (and one whose every frame is taken whole in a turn, with the next there by then)
    until("all is taken", || {
        n.turn().unwrap();
        n.inflated == 0 && n.frames.is_empty()
    });
    let whole = |s: &str, i: u64, n: u64| {
        let l = log(s, "x", 1);
        let all: Vec<Bytes> = (i..i + n)
            .map(|i| encode_append(1, &zeros(&l, i)))
            .collect();
        encode_append_many(&all)
    };
    b.put(Kind::AppendMany, &whole("d", 0, 9)).unwrap();
    until("it is begun", || {
        n.turn().unwrap();
        n.conns[&other].rest.is_some()
    });
    let mut turns = 0;
    while n.conns[&other].rest.is_some() {
        a.put(Kind::AppendMany, &whole("c", 3 * turns, 3)).unwrap();
        std::thread::sleep(Duration::from_millis(20));
        n.turn().unwrap();
        turns += 1;
        assert!(turns < 12, "it never has a turn");
    }
}

/// Why: a batch of an owner's, and one of a frame each, take the loop as long as those of one frame. What
/// comes behind them in the same bytes is answered too, though nothing more comes, and its client reads
/// late.
#[test]
fn all_that_is_decompressed_counts_and_nothing_behind_it_is_forgotten() {
    let (_dir, mut n, mut to, _) = lone(|_| {});
    let own = |i| {
        let r = OwnerReq::Append {
            stream: "o".into(),
            epoch: 1,
            expect: None,
            ckpt: false,
            told: false,
        };
        encode_owner(&r, &zeros(&log("o", OWNER, 1), i))
    };
    let status = serde_json::to_vec(&Control::Status).unwrap();
    for i in 0..20 {
        to.put(Kind::Owner, &own(i)).unwrap();
        let b = encode_append(1, &zeros(&log("a", "w", 1), i));
        to.put(Kind::Append, &b).unwrap();
    }
    let last = to.put(Kind::Control, &status).unwrap();
    let reads = std::thread::spawn(move || to.answer(last).unwrap().kind == Kind::ControlResp);
    let (mut turns, mut most) = (0, 0);
    until("all of it is answered", || {
        n.turn().unwrap();
        turns += (n.inflated > 0) as u32;
        most = most.max(n.inflated);
        reads.is_finished()
    });
    assert!(reads.join().unwrap());
    assert!(most <= INFLATE + (8 << 20), "{most} bytes in a turn");
    assert!(turns >= 14, "{turns} turns");

    // (its answers pile up while a frame is half taken)
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let all: Vec<Bytes> = (0..9)
        .map(|i| encode_append(1, &zeros(&log("a", "w", 1), i)))
        .collect();
    to.put(Kind::AppendMany, &encode_append_many(&all)).unwrap();
    let last = to.put(Kind::Control, &status).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    until("it is begun", || {
        n.turn().unwrap();
        n.conns[&t].rest.is_some()
    });
    let much = Bytes::from(vec![0; 15 << 20]);
    for _ in 0..5 {
        n.send(t, Kind::Push, 1 << 40, std::slice::from_ref(&much));
    }
    until("the frame is taken", || {
        n.turn().unwrap();
        n.conns[&t].rest.is_none()
    });
    (0..5).for_each(|_| n.turn().unwrap());
    let reads = std::thread::spawn(move || to.answer(last).unwrap().kind == Kind::ControlResp);
    until("what came behind it is answered", || {
        n.turn().unwrap();
        reads.is_finished()
    });
    assert!(reads.join().unwrap());
}

/// Why: batches asked for by their ids are of any streams. Those that make more than a frame between
/// them were sent in one all the same, and the connection ended at it, at every try.
#[test]
fn batches_of_many_streams_come_in_a_frame() {
    let cell = Cell::new(1, |c| c.segment_size = 256 << 20);
    let mut to = cell.to(0);
    let p = vec![7; 104_857];
    let all = [("a", 78), ("b", 69), ("c", 78)].map(|(s, n)| {
        let events: Vec<_> = (0..n).map(|i| (i, &p[..])).collect();
        Batch::encode(&log(s, "w", 1), 0, &events).unwrap()
    });
    for b in &all {
        assert_eq!(to.store(1, b), AckStatus::Ok);
    }
    let id = |b: &Bytes| Batch::parse(b.clone()).unwrap().id;
    let ids = all.iter().map(id).collect();
    assert_eq!(to.read(&Control::Fetch { ids }), all[..2]);
}

/// Why: an operator's probes and scrapes go by these pages, and must cost the cell nothing: not
/// one that says nothing, nor hundreds of them.
#[test]
fn the_metrics_port_answers_and_keeps_to_its_bounds() {
    let cell = Cell::new(1, |c| c.gap_held_ms = 0);
    let mut to = cell.to(0);
    until("it leads", || {
        cell.page(0, "/ready").starts_with("HTTP/1.1 200")
    });
    to.late(1, &batch(&log("a", "w", 1), 5, 1, 0));
    until("the gap is told", || {
        cell.metric(0, "leader0_logs_held_at_gap") == 1
    });
    assert_eq!(cell.metric(0, "leader0_streams"), 1);
    assert_eq!(cell.metric(0, "leader0_under_replicated_batches"), 0);
    assert!(cell.page(0, "/live").ends_with("\r\n\r\nok\n"));
    assert!(cell.page(0, "/none").starts_with("HTTP/1.1 404"));
    let at = cell.cfgs[0].listen_metrics.unwrap();
    let mut long = dial(at);
    long.write_all(&vec![b'x'; MAX_HELLO + 1]).unwrap();
    assert!(
        matches!(long.read(&mut [0; 9]), Ok(0) | Err(_)),
        "it is closed"
    );
    let mut all: Vec<_> = (0..2 * MAX_HTTP).map(|_| dial(at)).collect();
    // (past the bound at once, the others once they were silent for long enough)
    for s in &mut all {
        assert!(
            matches!(s.read(&mut [0; 9]), Ok(0) | Err(_)),
            "it is closed"
        );
    }
    assert!(cell.page(0, "/live").starts_with("HTTP/1.1 200"));
    assert_eq!(
        to.store(1, &batch(&log("a", "w", 1), 0, 1, 0)),
        AckStatus::Ok
    );
}

/// Why: an op that no node reads, once it is in the log, ends every node that comes to it, at each start
/// again. So one that is too large is refused before it is anywhere, a position's and a command's too.
#[test]
fn an_op_too_large_to_be_read_is_refused_and_ends_no_node() {
    use leader0_wire::control::Command;
    crate::edition::model::of_the_tests();
    let mut cell = Cell::new(3, |c| c.segment_size = 64 << 20);
    let l = leader(&cell, &[0, 1, 2]);
    let name = |over: usize| "x".repeat(MAX_BATCH_BYTES + over);
    for over in [2 << 10, 400 << 10] {
        let id = name(over);
        let c = Control::Tenant {
            command: Command::CreateTenant { id },
        };
        let e = cell.to(l).tell(&c).unwrap_err();
        assert!(e.contains("too large"), "{e}");
        let c = Control::Commit {
            missed: vec![],
            group: "g".into(),
            stream: "a".into(),
            cursor: vec![(name(over), 1, 0)],
            generation: 0,
        };
        let e = cell.to(l).tell(&c).unwrap_err();
        assert!(e.contains("too large"), "{e}");
    }
    let b = batch(&log("a", "w", 1), 0, 4, 0);
    assert_eq!(cell.to(l).store(3, &b), AckStatus::Ok);
    (0..3).for_each(|n| cell.stop(n));
}

/// Why: with an archive a cell's loss costs no more than `/metrics` says is not stored yet. So all that
/// was written gets there in a bounded time, with no more writes to push it, over a bucket that is
/// away, an archive that panics and a leader that dies; and a quiet cell comes to rest.
#[test]
fn all_that_is_written_gets_to_the_archive() {
    const FAILED: &str = "leader0_archive_failures_total{destination=\"default\"}";
    const LAG: &str = "leader0_archive_lag_seconds{destination=\"default\"}";
    let bucket: Arc<parking_lot::Mutex<BTreeMap<u64, u64>>> = Default::default();
    let away = Arc::new(AtomicU32::new(1));
    let (b, a) = (bucket.clone(), away.clone());
    let put = move |s: &crate::archive::Sealed| {
        match a.load(Relaxed) {
            1 => anyhow::bail!("the bucket is away"),
            3 => return Err(Damaged(s.first, vec![]).into()),
            2 => panic!("a fault of the archive's"),
            _ => {}
        }
        let (h, t) = s.table()?;
        let all = crate::mv::Pull::since(&t, "a", s.first - 1);
        let got = crate::mv::pull(
            &all.into_iter().collect::<Vec<_>>(),
            &s.segs,
            &s.store,
            1 << 30,
        )?;
        let of = crate::mv::chunks(&got, 0).unwrap();
        let recs = of.iter().flat_map(|c| &c.recs).map(|r| (r.ident, h.upto));
        b.lock().extend(recs);
        Ok(crate::archive::Put {
            last: h.upto,
            chunks: 1,
            index: vec![],
        })
    };
    let mut cell = Cell::archived(3, |_| {}, Some((300, Arc::new(put))));
    let l = leader(&cell, &[0, 1, 2]);
    let log = log("a", "w", 1);
    let sent = |cell: &Cell, n: usize, of: std::ops::Range<u64>| {
        let mut to = cell.to(n);
        of.map(|i| batch(&log, i * 4, 4, 0)).for_each(|b| {
            assert_eq!(to.store(2, &b), AckStatus::Ok);
        })
    };
    sent(&cell, l, 0..5);
    until("it fails and says so", || {
        cell.metric(l, FAILED) > 0 && cell.metric(l, LAG) > 0
    });
    // (in seconds)
    let late = cell.metric(l, LAG);
    assert!((1..120).contains(&late), "{late}");
    assert_eq!(cell.metric(l, "leader0_archived_entry"), 0);
    away.store(2, Relaxed);
    let was = cell.metric(l, FAILED);
    until("it dies, and is tried again", || {
        cell.metric(l, FAILED) > was + 1
    });
    // (with the leader that tried goes what it knew)
    cell.stop(l);
    let rest: Vec<usize> = (0..3).filter(|&n| n != l).collect();
    let l2 = leader(&cell, &rest);
    // (an entry that does not read there is asked of a peer, and it is tried again)
    away.store(3, Relaxed);
    let was = cell.metric(l2, FAILED);
    until("an entry does not read", || {
        cell.metric(l2, FAILED) > was + 1
    });
    away.store(0, Relaxed);
    sent(&cell, l2, 5..10);
    until("all is there", || bucket.lock().len() == 10);
    // (what `put` below says it put, on the node that put it)
    let chunks = "leader0_archive_chunks_total{destination=\"default\"}";
    until("its chunks are counted", || cell.metric(l2, chunks) > 0);
    cell.start(l);
    until("each node knows, and nothing is left", || {
        (0..3).all(|n| cell.metric(n, "leader0_archived_entry") > 0 && cell.metric(n, LAG) == 0)
    });
    // (the cell's own entries make no segment)
    std::thread::sleep(Duration::from_millis(1200));
    let at = || {
        (0..3)
            .map(|n| cell.metric(n, "leader0_applied_entry"))
            .max()
    };
    let was = at();
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(at(), was);
}

/// Why: an operator, or a step that waits for the archive, reads "nothing behind" as "all is
/// stored": so neither gauge reads 0 while an acknowledged batch is not in the archive, however new
/// it is (the lag is a ceiling in seconds, the entries a count from the oldest owed one).
#[test]
fn a_batch_not_archived_is_behind_from_its_first_millisecond() {
    const LAG: &str = "leader0_archive_lag_seconds{destination=\"default\"}";
    const OWED: &str = "leader0_archive_owed_entries{destination=\"default\"}";
    let put = |_: &crate::archive::Sealed| -> anyhow::Result<crate::archive::Put> {
        anyhow::bail!("the bucket is away")
    };
    let mut cell = Cell::archived(3, |_| {}, Some((300, Arc::new(put))));
    let l = leader(&cell, &[0, 1, 2]);
    until("nothing is behind", || cell.metric(l, LAG) == 0);
    let applied = cell.metric(l, "leader0_applied_entry");
    let b = batch(&log("a", "w", 1), 0, 4, 0);
    assert_eq!(cell.to(l).store(3, &b), AckStatus::Ok);
    until("the leader applied it", || {
        cell.metric(l, "leader0_applied_entry") > applied
    });
    // (read at once: well within its first second)
    assert!(cell.metric(l, LAG) >= 1);
    assert!(cell.metric(l, OWED) >= 1);
    (0..3).for_each(|n| cell.stop(n));
}

/// Why: an operator asks any node for a tenant or a key, and is told "done" only of what the whole cell
/// holds, and why not of what it does not. Nobody but the cell's own token may ask.
#[test]
fn a_command_of_the_edition_is_in_the_log_before_it_is_answered() {
    use leader0_wire::control::Command;
    crate::edition::model::of_the_tests();
    let mut cell = Cell::new(3, |_| {});
    leader(&cell, &[0, 1, 2]);
    let make = |id: &str| Control::Tenant {
        command: Command::CreateTenant { id: id.into() },
    };
    let ruled = |cell: &Cell, n: usize, c: &Control| match cell.to(n).tell(c) {
        Ok(ControlResp::Tenant { refused }) => refused,
        r => panic!("{r:?}"),
    };
    // (whichever node is asked, and the next one knows of it)
    for n in 0..3 {
        let c = make(&format!("t{n}"));
        assert_eq!(ruled(&cell, n, &c), None);
        let again = ruled(&cell, (n + 1) % 3, &c);
        assert!(again.is_some_and(|w| w.contains("taken")), "{n}");
    }
    let drained = Command::Drained {
        tenant: "t0".into(),
        seq: 1,
    };
    let forged = cell.to(0).tell(&Control::Tenant { command: drained });
    assert!(forged.is_err_and(|e| e.contains("not a command")));
    let at = cell.cfgs[0].listen_tcp.unwrap();
    let scoped = To::new(at, "scoped").tell(&make("t3"));
    assert!(scoped.is_err_and(|e| e.contains("forbidden")));
    // (with no majority it is not known)
    cell.stop(1);
    cell.stop(2);
    let alone = cell.to(0).tell(&make("t4"));
    assert!(alone.is_err(), "{alone:?}");
}

/// Why: whoever reaches the port must be told apart before anything it says is done: a client
/// that passes for a node votes, and a token of some streams must reach no other.
#[test]
fn a_connection_is_what_its_token_makes_it() {
    // (node 1 is this test)
    let mut cell = Cell::new(3, |c| c.max_conns = 6);
    leader(&cell, &[0, 1, 2]);
    cell.stop(1);
    let at = cell.cfgs[0].listen_tcp.unwrap();
    let mut own = cell.to(0);
    let refused = [
        ("none", None),
        ("own", Some(1)),
        ("scoped", Some(1)),
        ("peers", Some(7)),
        ("peers", None),
    ];
    for (token, node) in refused {
        let r = To::bare(at).hello(token, node, None);
        assert!(r.is_err(), "{token} {node:?}: {r:?}");
    }
    assert!(To::bare(at).ask(Kind::Control, b"{}").is_err());
    let mut t = To::bare(at);
    t.s.write_all(&(MAX_HELLO as u32 + 1).to_le_bytes())
        .unwrap();
    assert!(t.frame().is_err());
    // a node's link: the newer of two stands, and it says what nodes say alone
    let mut peers: Vec<To> = (0..2).map(|_| To::bare(at)).collect();
    for p in &mut peers {
        p.hello("peers", Some(1), Some(PEER_PROTOCOL)).unwrap();
    }
    let gone = |t: &mut To| while t.frame().is_ok() {};
    gone(&mut peers[0]);
    peers[1].put(Kind::Control, b"{}").unwrap();
    gone(&mut peers[1]);
    // (nor does it move a tenant: that takes the cell's own token)
    let ask = b"\0{\"mark\":{\"tenant\":\"acme\"}}";
    let mut p = To::bare(at);
    p.hello("peers", Some(1), Some(PEER_PROTOCOL)).unwrap();
    let id = p.put(Kind::Raft, ask).unwrap();
    while let Ok(f) = p.frame() {
        assert_ne!(f.req_id, id, "an answer: {f:?}");
    }
    assert_eq!(own.ask(Kind::Raft, ask).unwrap().body.first(), Some(&0));

    let mut to = To::new(at, "scoped");
    let mine = batch(&log("a", "w", 1), 0, 1, 0);
    assert_eq!(to.store(1, &mine), AckStatus::Ok);
    assert_eq!(
        to.append(1, &batch(&log("b", "w", 1), 0, 1, 0)).status,
        AckStatus::Rejected
    );
    let commit = |stream: &str, writer: &str| Control::Commit {
        missed: vec![],
        group: "a".into(),
        stream: stream.into(),
        cursor: vec![(writer.into(), 1, 1)],
        generation: 1,
    };
    until("node 0 has the batch", || at_of(&mut own, "a") == 1);
    until("a position is taken", || to.tell(&commit("a", "w")).is_ok());
    let e = to.tell(&commit("a", "other")).unwrap_err();
    assert!(e.contains("only writer logs"), "{e}");
    for c in [commit("b", "w"), all_of("b")] {
        assert_eq!(to.tell(&c).unwrap_err(), "forbidden");
    }
    let id = to.subscribe("b", vec![]).unwrap();
    assert_eq!(&to.answer(id).unwrap().body[..], b"forbidden");
    let add = SubscribeMany {
        add: vec!["b".into()],
        remove: vec![],
    };
    let f = to
        .ask(Kind::SubscribeMany, &serde_json::to_vec(&add).unwrap())
        .unwrap();
    let r: FeedChanged = serde_json::from_slice(&f.body).unwrap();
    assert_eq!(r.refused, [("b".to_string(), "forbidden".to_string())]);

    // a fork reads the stream it is from and writes the one it is to (crates/node/src/node/rpc.rs)
    for (from, to_) in [("b", "a/f"), ("a", "b")] {
        let fork = OwnerReq::Fork {
            from: from.into(),
            at: 0,
            to: to_.into(),
            epoch: 1,
        };
        let f = to.ask(Kind::Owner, &encode_owner(&fork, &[])).unwrap();
        assert_eq!((f.kind, &f.body[..]), (Kind::Error, &b"forbidden"[..]));
    }
    // what is no request of a client's
    let bad = [
        (Kind::Push, vec![]),
        (Kind::AppendMany, encode_append_many(&[]).to_vec()),
        (Kind::Control, b"{}".to_vec()),
    ];
    for (kind, body) in bad {
        assert_eq!(own.ask(kind, &body).unwrap().kind, Kind::Error, "{kind:?}");
    }
    let mut some = vec![];
    let r = loop {
        let mut t = To::bare(at);
        // (it is told so by the end, as a hello may have been answered)
        let ok = t.hello("own", None, None).is_ok() && t.control(&Control::Status).is_ok();
        if !ok {
            break some.len();
        }
        some.push(t);
        assert!(some.len() < 9, "no bound");
    };
    assert_eq!(r, 4, "of 6, two were there");
    drop(some);
    // one that says nothing does not stay
    let mut silent = To::bare(at);
    assert!(silent.frame().is_err());
    assert!(own.tell(&Control::Status).is_ok());
}

/// Why: who has no token opens connections too. They are not to keep out a client or a node of the cell,
/// and what each holds goes with it.
#[test]
fn who_says_nothing_keeps_nobody_out() {
    let (_dir, mut n, mut to, t) = lone(|c| c.max_conns = 1);
    let at = n.cfg.listen_tcp.unwrap();
    // (more than the clients' bound and the silent ones' together, and those that said who they are
    // are in neither's way)
    let mut silent: Vec<_> = (0..STRANGERS + 40)
        .map(|_| {
            n.turn().unwrap();
            To::bare(at)
        })
        .collect();
    until("they are all taken", || {
        n.turn().unwrap();
        n.strangers.all.len() == STRANGERS && n.conns.len() == STRANGERS + 1
    });
    assert!(n.conns.contains_key(&t));
    // the newest is still there to say who it is, though there is no room for another client
    let last = silent.last_mut().unwrap();
    let h = serde_json::json!({ "token": "own", "protocol": PEER_PROTOCOL });
    last.put(Kind::Hello, h.to_string().as_bytes()).unwrap();
    until("the one over the bound is closed", || {
        n.turn().unwrap();
        n.conns.len() == STRANGERS
    });
    assert_eq!(n.strangers.all.len(), STRANGERS - 1);
    drop(silent);
    until("they are gone", || {
        n.turn().unwrap();
        n.strangers.all.is_empty() && n.conns.len() == 1
    });
    to.put(Kind::Control, br#"{"op":"status"}"#).unwrap();
    until("the client is answered", || {
        n.turn().unwrap();
        n.count.asked[0] > 0
    });
}

proptest! {
    /// Why: a flood of one address is to close its own connections, not a node's that dials again.
    #[test]
    fn the_one_closed_is_the_oldest_of_where_most_are_from(
        steps in prop::collection::vec((0u8..4, any::<Option<prop::sample::Index>>()), 1..60),
        most in 1usize..20,
    ) {
        let (mut s, mut all) = (Strangers::default(), vec![]);
        for (t, (n, goes)) in steps.into_iter().enumerate() {
            s.come(t, [10, 0, 0, n].into());
            all.push((t, n));
            if let Some(i) = goes {
                let (t, _) = all.remove(i.index(all.len()));
                s.leave(t);
                s.leave(t);
            }
            let of = |n: u8| all.iter().filter(|x| x.1 == n).count();
            let much = (0..4).map(of).max().unwrap();
            let want = all.iter().find(|x| of(x.1) == much).filter(|_| all.len() > most);
            prop_assert_eq!(s.crowding(most), want.map(|x| x.0));
        }
    }

    /// Why: one address with thousands of handshakes is to keep nobody else's waiting, nor its newest its oldest,
    /// which has less time left.
    #[test]
    fn handshakes_go_on_by_address_and_the_oldest_first(
        from in prop::collection::vec(0u8..8, 1..60),
        some in any::<prop::sample::Index>(),
    ) {
        let mut s = Strangers::default();
        from.iter().enumerate().for_each(|(t, &n)| s.come(t, [10, 0, 0, n].into()));
        let mut left: Vec<_> = (0..from.len()).collect();
        let one = some.index(from.len());
        let ahead = from[..one].iter().filter(|&&n| n == from[one]).count();
        let mut turns = 0;
        while left.contains(&one) {
            let now = s.signs(left.iter().copied());
            prop_assert_eq!(now.len(), SHAKES.min(left.len()));
            for t in now {
                prop_assert_eq!(left.iter().find(|&&x| from[x] == from[t]), Some(&t));
                left.retain(|&x| x != t);
            }
            turns += 1;
        }
        // (each of the eight has one before any has another)
        prop_assert!(turns <= ((ahead + 1) * 8).div_ceil(SHAKES), "{} of {:?}", one, from);
    }

    /// Why: each has its turn before any has another, though ever new ones come.
    #[test]
    fn all_that_were_there_have_their_turn_before_any_again(there in 1usize..20, new in 0usize..3) {
        let (mut r, mut all) = (Round::default(), (1..=there).collect::<Vec<_>>());
        let mut had = vec![];
        r.last = 1;
        r.to = there;
        while had.len() < 3 * (there + 1) * (new + 1) {
            let mut turn = all.clone();
            r.next(&mut turn);
            r.last = turn[0];
            had.push(turn[0]);
            let n = all.len();
            all.extend((n + 1)..=(n + new));
        }
        prop_assert!((1..=there).all(|t| had.contains(&t)), "{:?}", had);
    }
}

/// Why: whoever has an address of its own is not kept out by another's flood, nor by how fast it comes; and a
/// machine has as many addresses of its /64 as it likes: they are one.
#[test]
fn a_flood_of_one_address_closes_its_own_alone() {
    let (_dir, mut n, _to, _) = lone(|c| c.max_conns = 300);
    let at = n.cfg.listen_tcp.unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let other = rt.block_on(async {
        let s = tokio::net::TcpSocket::new_v4().unwrap();
        s.bind(([127, 0, 0, 2], 0).into()).unwrap();
        s.connect(at).await.unwrap().into_std().unwrap()
    });
    other.set_nonblocking(false).unwrap();
    until("it is taken", || {
        n.turn().unwrap();
        n.strangers.all.len() == 1
    });
    // (as many as may be clients have room: all of them come at once after a restart)
    // (a hundred at once: the listener holds no more than it was told to)
    let (mut flood, mut most) = (vec![], 0);
    for all in [100, 200, 300] {
        flood.extend((flood.len() + 1..all).map(|_| dial(at)));
        until("they are taken", || {
            let had = n.strangers.all.len();
            n.turn().unwrap();
            most = most.max(n.strangers.all.len() - had);
            n.strangers.all.len() == all
        });
    }
    assert!(most <= ACCEPTS, "{most} in a turn");
    // (or a flood of them would leave no room to who asks for the metrics)
    assert_eq!(n.https, 0);
    let first = n.strangers.all[1].0;
    flood.push(dial(at));
    until("one of the flood is closed", || {
        n.turn().unwrap();
        !n.conns.contains_key(&first)
    });
    let mut to = To::plain(other);
    let h = serde_json::json!({ "token": "own", "protocol": PEER_PROTOCOL });
    to.put(Kind::Hello, h.to_string().as_bytes()).unwrap();
    until("the other is let in", || {
        n.turn().unwrap();
        n.clients() == 2
    });
    let net = |a: &str| net(a.parse().unwrap());
    assert_eq!(net("2001:db8:1:2::1"), net("2001:db8:1:2:ffff::9"));
    assert_ne!(net("2001:db8:1:2::1"), net("2001:db8:1:3::1"));
    assert_ne!(net("10.0.0.1"), net("10.0.0.2"));
    assert_ne!(net("::ffff:10.0.0.1"), net("::ffff:10.0.0.2"));
    assert_eq!(net("::ffff:10.0.0.1"), net("10.0.0.1"));
}

fn at_of(to: &mut To, s: &str) -> u64 {
    at(to, s, "w", 1)
}

/// Why: what this build does not do must be refused at the start, by a config's own words: a node
/// that starts without it would leave a promise unkept, or a token too wide.
#[test]
fn a_config_it_cannot_keep_is_refused() {
    // (what a segment is to have room for is an edition's)
    crate::edition::model::of_the_tests();
    let base = || {
        let mut c = NodeConfig::single(0, "d", "/nowhere".into(), "own".into());
        (c.target_copies, c.retention_ms) = (1, Some(YEAR));
        c
    };
    let token = |t: &str, p: &str| TokenConfig {
        token: t.into(),
        prefixes: vec![p.into()],
        read: true,
        write: true,
        append_bytes_per_s: None,
    };
    let peer = |id| PeerConfig {
        group: None,
        id,
        domain: "d".into(),
        addr: "tcp://127.0.0.1:1".into(),
    };
    type With<'a> = Box<dyn Fn(&mut NodeConfig) + 'a>;
    let bad: Vec<(&str, With)> = vec![
        (
            "three nodes",
            Box::new(|c| c.peers = (1..5).map(peer).collect()),
        ),
        ("token is empty", Box::new(|c| c.token.clear())),
        (
            "the clients' token",
            Box::new(|c| c.peer_token = Some("own".into())),
        ),
        (
            "need a peers' token",
            Box::new(|c| c.tokens = vec![token("t", "a")]),
        ),
        (
            "given twice",
            Box::new(|c| {
                c.peer_token = Some("p".into());
                c.tokens = vec![token("t", "a"), token("t", "b")];
            }),
        ),
        (
            "scoped token is empty",
            Box::new(|c| {
                c.peer_token = Some("p".into());
                c.tokens = vec![token("", "a")];
            }),
        ),
        (
            "prefix is empty",
            Box::new(|c| {
                c.peer_token = Some("p".into());
                c.tokens = vec![token("t", "")];
            }),
        ),
        (
            "ledgers",
            Box::new(|c| {
                c.peer_token = Some("p".into());
                c.tokens = vec![token("t", leader0_wire::keys::LEDGER)];
            }),
        ),
        (
            "append rate is 0",
            Box::new(|c| {
                c.peer_token = Some("p".into());
                c.tokens = vec![token("t", "a")];
                c.tokens[0].append_bytes_per_s = Some(0);
            }),
        ),
        ("target_copies 2", Box::new(|c| c.target_copies = 2)),
        ("segment_size", Box::new(|c| c.segment_size = (1 << 20) - 1)),
        (
            "a cell of several needs a peers' token",
            Box::new(|c| {
                c.peers = vec![peer(1)];
                c.peers[0].domain = "e".into();
            }),
        ),
    ];
    assert!(check(&base()).is_ok());
    // (a cap that the log cannot reach is said, and refused no more than today's node does:
    // `a_cap_that_the_log_cannot_reach_is_said_at_the_start`)
    let mut c = base();
    (c.segment_size, c.retention_bytes) = (1 << 20, Some(2 << 30));
    assert!(c.segments_warning().is_some() && check(&c).is_ok());
    for (why, with) in bad {
        let mut c = base();
        with(&mut c);
        let e = check(&c).unwrap_err().to_string();
        assert!(e.contains(why), "{e}, not {why}");
    }
    // (a setting it lacks is the config file's to refuse: `config::props`; `audit`, which goes by
    // whether the process has an edition, is `tests/node.rs`'s)
    // (off a device mapper's volume, or where none can be told)
    let mut c = base();
    c.require_encrypted_volume = true;
    assert!(
        check(&c)
            .unwrap_err()
            .to_string()
            .contains("require_encrypted_volume")
    );
    // (a stream by name goes by its own words, not its class's)
    let mut c = base();
    c.retention_bytes = Some(100);
    assert_eq!(keeps(&c), BTreeMap::new());
    let of = |json: &str| serde_json::from_str::<StreamConfig>(json).unwrap();
    c.streams.insert("c/a".into(), StreamConfig::default());
    assert_eq!(keeps(&c), BTreeMap::new(), "none says what it keeps");
    let more = [
        ("a", r#"{"retention_bytes": 60}"#),
        ("c/*", r#"{"retention_ms": 7}"#),
        ("d/*", r#"{"retention_ms": 99}"#),
    ];
    c.streams.extend(more.map(|(n, s)| (n.into(), of(s))));
    c.retention_ms = Some(50);
    assert!(check(&c).is_ok());
    // (a class that would keep nothing)
    let none = serde_json::from_str(r#"{"retention_ms": 0}"#).unwrap();
    c.streams.insert("e".into(), none);
    let e = check(&c).unwrap_err().to_string();
    assert!(e.contains("streams.e.retention_ms is 0"), "{e}");
    c.streams.remove("e");
    let want = [
        ("a", Some((60, Some(50)))),
        ("c/*", Some((100, Some(7)))),
        ("c/a", None),
        ("d/*", Some((100, Some(50)))),
    ];
    assert_eq!(keeps(&c), want.map(|(k, b)| (k.to_string(), b)).into());

    // two of one id, and two of one directory
    let dir = tempfile::tempdir().unwrap();
    let mut c = base();
    c.data_dir = dir.path().join("n");
    c.listen_tcp = Some(([127, 0, 0, 1], 0).into());
    let first = Node::new(c.clone(), Shares::default(), Arc::new(|| None), None).unwrap();
    let e = Node::new(c.clone(), Shares::default(), Arc::new(|| None), None)
        .err()
        .unwrap()
        .to_string();
    assert!(e.contains("another node holds"), "{e}");
    drop(first);
    c.peers = vec![peer(0)];
    assert!(Node::new(c.clone(), Shares::default(), Arc::new(|| None), None).is_err());
    // (a node whose address is gone is one that is lost: the disk left goes on without it)
    c.peers = vec![peer(1)];
    (c.peers[0].addr, c.peers[0].domain) = ("tcp://nowhere.invalid:1".into(), "e".into());
    (c.token, c.peer_token) = ("own".into(), Some("p".into()));
    form(c, Shares::default()).unwrap();
}

/// Why: `object_store` is a field of the cell's config: the node, and the command that makes it a
/// cell of one, take the operator's file with it in.
#[test]
fn a_config_with_an_object_store_is_the_node_s_own() {
    crate::edition::model::of_the_tests();
    let dir = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "d", dir.path().join("n"), "own".into());
    (c.target_copies, c.retention_ms) = (1, Some(YEAR));
    c.listen_tcp = Some(([127, 0, 0, 1], 0).into());
    c.object_store = Some(
        serde_json::from_value(serde_json::json!({
            "url": format!("file://{}", dir.path().join("bucket").display()),
        }))
        .unwrap(),
    );
    // (the node's own check takes the config as it is, `object_store` in it)
    assert!(check(&c).is_ok());
    let n = Node::new(c.clone(), Shares::default(), Arc::new(|| None), None).unwrap();
    assert!(
        n.archive.is_some(),
        "the archive is the config's, not the caller's"
    );
    assert_eq!(
        n.core.cfg.archive,
        c.object_store.as_ref().map(|s| s.interval_ms)
    );
    drop(n);
    // (`leader0-node form` takes the same file: it was refused, for the archive in it)
    form(c, Shares::default()).unwrap();
}

/// Why: after a sync that failed nothing more may be acknowledged, so the node ends; and what a
/// torn write left at its log's end is cut, not served.
#[test]
fn a_node_ends_with_its_storage_and_comes_back_without_the_torn_end() {
    let mut cell = Cell::new(1, |c| c.storage_failpoints.fail_data_sync_after = Some(8));
    let l = log("a", "w", 1);
    let mut to = cell.to(0);
    let mut acked = vec![];
    for i in 0.. {
        let b = batch(&l, i, 1, 0);
        match to.ask(Kind::Append, &encode_append(1, &b)) {
            Ok(f) if parse_frame_ack(&f).unwrap().status == AckStatus::Ok => acked.push(b),
            Ok(_) => {}
            Err(_) => break,
        }
        assert!(i < 100, "it goes on");
    }
    assert!(cell.up[0].take().unwrap().end().unwrap().is_some());
    cell.cfgs[0].storage_failpoints = Default::default();
    cell.start(0);
    let mut to = cell.to(0);
    until("it has all it acknowledged", || {
        to.read(&all_of("a")).starts_with(&acked)
    });
    let last = batch(&l, at_of(&mut to, "a"), 1, 7);
    assert_eq!(to.store(1, &last), AckStatus::Ok);
    cell.stop(0);
    damage(
        &cell,
        0,
        &Batch::parse(last).unwrap().try_events().unwrap()[0].payload,
    );
    cell.start(0);
    until("the cut is told", || {
        cell.metric(0, "leader0_recovery_truncated_bytes") > 0
    });
    let mut c = cell.cfgs[0].clone();
    c.data_dir = cell.dir.path().join("served");
    c.listen_tcp = Some(([127, 0, 0, 1], ports(1)[0]).into());
    c.listen_metrics = None;
    // (the first is the cell's forming, at the start)
    c.storage_failpoints.fail_data_sync_after = Some(1);
    assert!(
        run(c, Shares::default(), || Stop::No, Arc::new(|| None), None)
            .is_ok_and(|e| e.unwrap().to_string().contains("sync"))
    );
}

/// Why: a node away for longer than the log goes back must take what the others hold as it is,
/// and answer from it as they do; its clients of before must not hang.
#[test]
fn a_node_behind_the_log_copies_a_peer_and_answers_as_it_does() {
    behind(|_| {});
}

/// Why: what a node said and wrote while its files were being replaced would go with the old ones: a
/// vote given twice, a batch it answered for that it does not have.
#[test]
fn a_node_that_takes_a_copy_writes_nothing_till_it_has_it_or_not() {
    let (_dir, mut n, mut to, _) = lone(|_| {});
    // (a peer that never says a word)
    let hangs = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("tcp://{}", hangs.local_addr().unwrap());
    n.peers.insert(1, addr);
    n.copy(1).unwrap();
    let was = (n.core.last(), n.core.hard().clone());
    let b = Batch::encode(&log("s", "w", 1), 0, &[(0, b"x")]).unwrap();
    let id = to.put(Kind::Append, &encode_append(1, &b)).unwrap();
    for i in 0..50 {
        n.tick(i).unwrap();
        n.turn().unwrap();
    }
    assert!((n.core.last(), n.core.hard().clone()) == was);
    drop(hangs);
    until("it goes on with its own", || {
        n.turn().unwrap();
        n.core.applied > was.0
    });
    (0..3).for_each(|_| n.turn().unwrap());
    to.answer(id).unwrap();
}

/// Why: while its files are replaced a node is no member. An op that it took from a peer then would
/// go with the log that it had, and who sent it would wait for nothing.
#[test]
fn a_node_that_takes_a_copy_takes_no_op_of_a_peer() {
    let (_dir, mut n, ..) = lone(|_| {});
    until("it leads", || {
        n.turn().unwrap();
        n.core.leads() && !n.core.due()
    });
    let mut op = vec![];
    crate::op::put(&mut op, crate::op::Kind::Append, 1, 1, &[b"x"]);
    let body = Peer::Ops(u64::MAX, n.core.term(), op.into())
        .encode()
        .concat();
    let mut b = (body.len() as u32 + 9).to_le_bytes().to_vec();
    b.push(Kind::Raft as u8);
    b.extend([0; 8]);
    b.extend(body);
    let (t, mut far) = with_end(&mut n, End::Peer(1));
    for copying in [true, false] {
        n.copying = copying;
        far.write_all(&b).unwrap();
        until("the frame came", || {
            let w = &mut n.conns.get_mut(&t).unwrap().wire;
            w.came(false);
            assert!(w.fill(&mut [0; 4096], 1).unwrap());
            w.text().len() == b.len()
        });
        n.take(t).unwrap();
        assert_eq!(n.core.due(), !copying);
    }
}

/// Why: a node that takes a peer's log for its own keeps its vote (rule `keep_vote`; `copy_own_vote`
/// of `CellOrder`): without it, it would vote again in a term that it voted in, for another.
#[test]
fn a_node_that_took_a_copy_is_in_the_term_that_it_voted_in() {
    let (_dir, mut n, ..) = lone(|_| {});
    // (it voted since, for one that did not come to lead: the log says nothing of that term)
    let mut was = n.core.hard().clone();
    (was.term, was.vote) = (was.term + 5, 2);
    let upto = n.core.applied;
    n.core.wal.write(&[], Some(&was), upto, true).unwrap();
    // (what a peer sends that has just these entries: the log, and no word of a vote)
    let mut sent = vec![];
    let (store, say) = (n.core.wal.store.clone(), n.core.say());
    crate::copy::send(&n.core_cfg.dir, &store, n.core.applied, &say, &mut sent).unwrap();
    drop(store);
    let peer = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    n.peers
        .insert(1, format!("tcp://{}", peer.local_addr().unwrap()));
    let sends = std::thread::spawn(move || {
        let mut s = peer.accept().unwrap().0;
        let mut len = [0; 4];
        s.read_exact(&mut len).unwrap();
        s.read_exact(&mut vec![0; u32::from_le_bytes(len) as usize])
            .unwrap();
        s.write_all(&sent).unwrap();
    });
    let run = n.run;
    n.copy(1).unwrap();
    until("it goes on from the copy", || {
        n.turn().unwrap();
        n.run > run && n.core.leads()
    });
    sends.join().unwrap();
    // (alone it asks for the next term's lead, which is past the one it had)
    assert!(n.core.hard().term > was.term);
}

/// Why: a copy leaves the loop for threads of its own, in the middle of a connection's TLS: what
/// it sends must still be read, and as much of it.
#[test]
fn a_copy_is_whole_over_tls_too() {
    let dir = tempfile::tempdir().unwrap();
    let tls = crate::tls::model::files(dir.path());
    behind(|c| {
        c.tls = Some(tls.clone());
        for p in &mut c.peers {
            p.addr = p.addr.replace("tcp://", "tls://");
        }
    });
}

fn behind(with: impl Fn(&mut NodeConfig)) {
    let mut cell = Cell::new(3, |c| {
        c.retention_bytes = Some(24 << 20);
        c.segment_size = 4 << 20;
        let s = serde_json::from_str(r#"{"retention_bytes": 60}"#).unwrap();
        c.streams = [("kept".to_string(), s)].into();
        with(c);
    });
    let mut to = cell.to(0);
    let idle = log("kept", "w", 1);
    let kept = batch(&idle, 0, 1, 0);
    assert_eq!(to.store(3, &kept), AckStatus::Ok);
    assert_eq!(
        to.store(3, &batch(&log("gone", "w", 1), 0, 1, 0)),
        AckStatus::Ok
    );
    cell.stop(2);
    let l = log("a", "w", 1);
    let mut n = 0;
    let mut more = |to: &mut To, k: u64| {
        for _ in 0..k {
            assert_eq!(to.store(1, &big(&l, n, 700_000)), AckStatus::Ok);
            n += 1;
        }
        n
    };
    more(&mut to, 60);
    until("retention passed it", || {
        cell.metric(0, "leader0_retention_oldest_entry") > 9
    });
    cell.start(2);
    // (whoever asks it meanwhile is answered or let go, never left waiting)
    until("it has all", || {
        let mut t = cell.bare(2, 4);
        let _ = t.hello("own", None, Some(PEER_PROTOCOL));
        let _ = t.subscribe("kept", vec![]);
        let a = t.ask(Kind::Append, &encode_append(1, &kept));
        let r = t.control(&all_of("none"));
        let timed = |e: &anyhow::Error| {
            let e = e.downcast_ref::<io::Error>().map(|e| e.kind());
            e == Some(io::ErrorKind::WouldBlock)
        };
        assert!(!a.as_ref().is_err_and(timed) && !r.as_ref().is_err_and(timed));
        r.is_ok() && at_of(&mut t, "a") == 60
    });
    let mut on2 = cell.to(2);
    assert_eq!(on2.read(&all_of("kept")), std::slice::from_ref(&kept));
    let newest = Control::FetchLog {
        log: l.clone(),
        from_seq: 59,
        max_bytes: 1 << 20,
        times: true,
        end: None,
    };
    assert_eq!(on2.read(&newest), [big(&l, 59, 700_000)]);
    // (retention took all of this one: its end is waited for, and there is nothing)
    assert_eq!(on2.read(&all_of("gone")), [] as [Bytes; 0]);
    // and it goes on with the others
    cell.stop(1);
    assert_eq!(on2.store(2, &batch(&idle, 1, 1, 0)), AckStatus::Ok);
    assert_eq!(more(&mut to, 1), 61);
    until("both have it", || at_of(&mut on2, "a") == 61);
}

/// Why: a node that is far behind after a start needs longer to apply what it asked for than any
/// request may wait. If its own question ended with them, it would ask again, each time for more,
/// and refuse its readers till it had nearly nothing left to apply.
#[test]
fn what_a_node_asks_at_its_start_waits_longer_than_a_request() {
    let mut cell = Cell::new(3, |_| {});
    let b = batch(&log("a", "w", 1), 0, 1, 0);
    assert_eq!(cell.to(1).store(3, &b), AckStatus::Ok);
    cell.stop(0);
    cell.cfgs[0].rpc_timeout_ms = 0;
    cell.start(0);
    let mut to = cell.to(0);
    until("it serves reads", || {
        to.control(&all_of("a")).unwrap().kind == Kind::Batches
    });
    assert_eq!(to.read(&all_of("a")), [b]);
}

/// Why: an entry that rots on one disk is on two others: a read, a feed, a peer that lacks it and
/// retention must get it from there, and one node alone must say what it lost, not leave it out.
#[test]
fn a_rotten_entry_is_put_back_from_a_peer() {
    let mut cell = Cell::new(3, |c| {
        c.retention_bytes = Some(8 << 20);
        let s = serde_json::from_str(r#"{"retention_bytes": 60}"#).unwrap();
        c.streams = [("kept".to_string(), s)].into();
        c.tail_cache_bytes = 0;
    });
    let lead = leader(&cell, &[0, 1, 2]);
    let (away, other) = ((lead + 1) % 3, (lead + 2) % 3);
    let mut to = cell.to(lead);
    let l = log("a", "w", 1);
    let b: Vec<Bytes> = (0..6).map(|i| batch(&l, i, 1, 0)).collect();
    let text = |b: &Bytes| {
        Batch::parse(b.clone()).unwrap().try_events().unwrap()[0]
            .payload
            .to_vec()
    };
    // a read of it, on a follower and on the leader
    assert_eq!(to.store(3, &b[0]), AckStatus::Ok);
    for n in [other, lead] {
        damage(&cell, n, &text(&b[0]));
        assert_eq!(cell.to(n).read(&all_of("a")), b[..1], "node {n}");
    }
    // a feed, of a batch that waited at a gap
    let mut feed = cell.to(other);
    let id = feed.subscribe("a", vec![("w".into(), 1, 1)]).unwrap();
    feed.waits(&b[2]);
    damage(&cell, other, &text(&b[2]));
    assert_eq!(to.store(3, &b[1]), AckStatus::Ok);
    assert_eq!([feed.pushed(id), feed.pushed(id)], b[1..3]);
    // a peer that was away for it, whom the leader is to send it
    cell.stop(away);
    assert_eq!(to.store(2, &b[3]), AckStatus::Ok);
    let kept = batch(&log("kept", "w", 1), 0, 1, 0);
    assert_eq!(to.store(2, &kept), AckStatus::Ok);
    damage(&cell, lead, &text(&b[3]));
    cell.start(away);
    let mut back = cell.to(away);
    until("it comes", || back.read(&all_of("a")) == b[..4]);
    // what retention copies forward
    damage(&cell, lead, &text(&kept));
    let filler = log("f", "w", 1);
    for i in 0..60 {
        assert_eq!(to.store(1, &big(&filler, i, 300_000)), AckStatus::Ok);
    }
    until("retention passed it", || {
        cell.metric(lead, "leader0_retention_oldest_entry") > 9
    });
    assert_eq!(cell.to(lead).read(&all_of("kept")), [kept]);

    // alone
    let cell = Cell::new(1, |c| (c.tail_cache_bytes, c.rpc_timeout_ms) = (0, 300));
    let mut to = cell.to(0);
    assert_eq!(to.store(1, &b[0]), AckStatus::Ok);
    damage(&cell, 0, &text(&b[0]));
    let e = to.tell(&all_of("a")).unwrap_err();
    assert!(e.contains("does not read"), "{e}");
    let id = to.subscribe("a", vec![]).unwrap();
    let f = loop {
        let f = to.frame().unwrap();
        if f.req_id == id && f.kind == Kind::Error {
            break f;
        }
    };
    assert!(String::from_utf8_lossy(&f.body).contains("does not read"));
}

/// Why: a start refuses a log whose last segment is damaged before its end. An entry that is put back is
/// written at the end, so the segment with the damaged one is not to be the last any more.
#[test]
fn a_node_that_put_an_entry_back_starts_again() {
    let mut cell = Cell::new(3, |c| c.tail_cache_bytes = 0);
    let lead = leader(&cell, &[0, 1, 2]);
    let n = (lead + 1) % 3;
    let l = log("a", "w", 1);
    let b = [batch(&l, 0, 1, 0), batch(&l, 1, 1, 0)];
    let mut to = cell.to(lead);
    assert_eq!(to.store(3, &b[0]), AckStatus::Ok);
    assert_eq!(to.store(3, &b[1]), AckStatus::Ok);
    let text = Batch::parse(b[0].clone()).unwrap().try_events().unwrap()[0]
        .payload
        .to_vec();
    until("it has them", || cell.to(n).read(&all_of("a")) == b);
    damage(&cell, n, &text);
    assert_eq!(cell.to(n).read(&all_of("a")), b);
    cell.stop(n);
    cell.start(n);
    until("it serves", || {
        let got = cell.to(n).control(&all_of("a")).unwrap();
        got.kind == Kind::Batches
    });
    assert_eq!(cell.to(n).read(&all_of("a")), b);
}

/// What a scrub of the node behind `to` says: checked, damaged, restored, and why not.
fn scrub(to: &mut To) -> (u64, u64, u64, Vec<String>) {
    match to.tell(&Control::Scrub).unwrap() {
        ControlResp::Scrub {
            checked,
            damaged,
            restored,
            errors,
        } => (checked, damaged, restored, errors),
        r => panic!("{r:?}"),
    }
}

/// Why: what nobody reads can rot on one disk after another, till no node has it. An operator's scrub finds
/// it while the others still do, wherever it is, and what it says is back is there after a restart too.
#[test]
fn a_scrub_puts_back_what_does_not_read_for_good() {
    let mut cell = Cell::new(3, |c| {
        c.retention_bytes = Some(8 << 20);
        let s = serde_json::from_str(r#"{"retention_bytes": 1000}"#).unwrap();
        c.streams = [("kept".to_string(), s)].into();
    });
    let lead = leader(&cell, &[0, 1, 2]);
    let n = (lead + 1) % 3;
    let mut to = cell.to(lead);
    let text = |b: &Bytes| {
        Batch::parse(b.clone()).unwrap().try_events().unwrap()[0]
            .payload
            .to_vec()
    };
    // one batch that its stream alone keeps, and one in the log
    let kept = batch(&log("kept", "w", 1), 0, 1, 3);
    assert_eq!(to.store(3, &kept), AckStatus::Ok);
    let filler = log("f", "w", 1);
    for i in 0..60 {
        assert_eq!(to.store(3, &big(&filler, i, 300_000)), AckStatus::Ok);
    }
    until("retention passed it", || {
        cell.metric(n, "leader0_retention_oldest_entry") > 9
    });
    let last = batch(&log("a", "w", 1), 0, 1, 4);
    assert_eq!(to.store(3, &last), AckStatus::Ok);
    let (all, ..) = scrub(&mut cell.to(n));
    assert!(all > 2, "{all}");
    assert_eq!(scrub(&mut cell.to(n)).1, 0);

    damage(&cell, n, &text(&last));
    let dir = cell.cfgs[n].data_dir.clone();
    assert!(spoil(&dir, "old-", &text(&kept)) > 0);
    let got = scrub(&mut cell.to(n));
    assert_eq!((got.1, got.2, &got.3[..]), (2, 2, &[][..]));
    assert_eq!(scrub(&mut cell.to(n)).1, 0);
    cell.stop(n);
    cell.start(n);
    let mut to = cell.to(n);
    until("it serves", || {
        to.control(&all_of("a")).unwrap().kind == Kind::Batches
    });
    assert_eq!(scrub(&mut to).1, 0);
    assert_eq!(to.read(&all_of("a")), [last]);
    assert_eq!(to.read(&all_of("kept")), [kept]);
    // a sealed segment's index is said to be damaged too: no peer gives that
    let idx = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path());
    let idx = idx.filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("idx-"));
    // (one that a seal is writing may end before the byte that is flipped)
    let idx: Vec<_> = idx
        .filter(|p| p.extension().is_none() && p.metadata().is_ok_and(|m| m.len() > 80))
        .collect();
    assert!(!idx.is_empty());
    for p in idx {
        use std::os::unix::fs::FileExt;
        let f = std::fs::File::options()
            .read(true)
            .write(true)
            .open(p)
            .unwrap();
        let mut b = [0];
        f.read_exact_at(&mut b, 80).unwrap();
        f.write_all_at(&[b[0] ^ 1], 80).unwrap();
    }
    let errors = scrub(&mut to).3;
    assert!(
        errors.iter().any(|e| e.contains("damaged index")),
        "{errors:?}"
    );
}

/// Why: an operator is to know that a batch is lost, and which node might have it still; and that a scrub
/// asked for twice reads the disk once.
#[test]
fn a_scrub_says_what_it_could_not_put_back() {
    let text = b"what rots";
    let l = log("a", "w", 1);
    let b = Batch::encode(&l, 0, &[(1, &text[..])]).unwrap();
    let cell = Cell::new(1, |_| {});
    assert_eq!(cell.to(0).store(1, &b), AckStatus::Ok);
    // (not in memory any more)
    let mut cell = cell;
    cell.stop(0);
    cell.start(0);
    let mut to = cell.to(0);
    until("it serves", || {
        to.control(&all_of("a")).unwrap().kind == Kind::Batches
    });
    let sealed = big(&log("f", "w", 1), 0, 300_000);
    assert_eq!(to.store(1, &sealed), AckStatus::Ok);
    damage(&cell, 0, text);
    for _ in 0..2 {
        let (_, damaged, restored, errors) = scrub(&mut to);
        assert_eq!((damaged, restored, errors.len()), (1, 0, 1), "{errors:?}");
        assert!(errors[0].contains("no peer gave it"), "{errors:?}");
    }
    // (two batches, and none of the entries that hold no batch)
    assert_eq!(scrub(&mut to).0, 2);
}

/// Why: what was not put back may be at a node that is away: an operator is to know to ask again with it.
#[test]
fn a_scrub_names_the_peers_it_could_not_ask() {
    let mut cell = Cell::new(3, |c| c.tail_cache_bytes = 0);
    let lead = leader(&cell, &[0, 1, 2]);
    let mut to = cell.to(lead);
    let l = log("a", "w", 1);
    let b = batch(&l, 0, 1, 0);
    assert_eq!(to.store(3, &b), AckStatus::Ok);
    let text = Batch::parse(b.clone()).unwrap().try_events().unwrap()[0]
        .payload
        .to_vec();
    let n = (lead + 1) % 3;
    until("it has it", || cell.to(n).read(&all_of("a")) == [b.clone()]);
    let gone = (lead + 2) % 3;
    cell.stop(gone);
    damage(&cell, n, &text);
    // the other has it: nobody is missed
    let got = scrub(&mut cell.to(n));
    assert_eq!((got.1, got.2, &got.3[..]), (1, 1, &[][..]));
    cell.stop(lead);
    assert!(spoil(&cell.cfgs[n].data_dir.join(LOG), ".log", &text) > 0);
    let (_, damaged, restored, errors) = scrub(&mut cell.to(n));
    assert_eq!((damaged, restored), (1, 0), "{errors:?}");
    let away = |n: usize| format!("node {n} was not asked: it is not connected");
    let mut want = [away(lead), away(gone)];
    want.sort();
    assert_eq!(&errors[1..], &want[..], "{errors:?}");
}

/// Why: its thread writes in files by their names, which may be another node's copies next: the node is
/// to go on only once it ended.
#[test]
fn a_scrub_that_is_given_up_has_ended_as_that_returns() {
    let stop = Arc::new(AtomicBool::new(false));
    let ended = Arc::new(AtomicBool::new(false));
    let (s, e) = (stop.clone(), ended.clone());
    let t = std::thread::spawn(move || {
        while !s.load(Relaxed) {
            std::thread::sleep(Duration::from_millis(1));
        }
        std::thread::sleep(Duration::from_millis(50));
        e.store(true, Relaxed);
    });
    drop(super::Scrubs(stop, Some(t)));
    assert!(ended.load(Relaxed));
}

/// Flips a byte of `what` in the files of `dir` with `kind` in their names: how many times.
fn spoil(dir: &std::path::Path, kind: &str, what: &[u8]) -> usize {
    use std::os::unix::fs::FileExt;
    let mut found = 0;
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.file_name().unwrap().to_string_lossy().contains(kind) {
            // (a seal may take one away meanwhile)
            let Ok(f) = std::fs::File::options().read(true).write(true).open(&p) else {
                continue;
            };
            let mut b = vec![];
            (&f).read_to_end(&mut b).unwrap();
            for i in (0..b.len()).filter(|&i| b[i..].starts_with(what)) {
                f.write_all_at(&[b[i] ^ 1], i as u64).unwrap();
                found += 1;
            }
        }
    }
    found
}

/// Why: how long a request waits is no matter of what time it is. A clock set forward would end all
/// that are on their way as unknown, though each may be taken a moment later; one set back would
/// keep a client waiting for as long as the step was.
#[test]
fn a_clock_that_steps_ends_no_request_and_keeps_none() {
    let mut cell = Cell::new(3, |_| {});
    (0..3).for_each(|n| cell.stop(n));
    // (alone, it can take nothing: a request waits for 0.3 s, `ALONE_MS`)
    let cfg = cell.cfgs[0].clone();
    let stop = Arc::new(AtomicBool::new(false));
    let s = stop.clone();
    let at = std::thread::spawn(move || {
        let stop = || {
            STEP.set(STEPPED.load(Relaxed));
            match s.load(Relaxed) {
                true => Stop::Now,
                false => Stop::No,
            }
        };
        run(cfg, Shares::default(), stop, Arc::new(|| None), None)
    });
    cell.up[0] = Some(Up {
        frozen: Default::default(),
        stop,
        leave: Arc::default(),
        disk: Arc::default(),
        at: Some(at),
    });
    let mut to = cell.to(0);
    for (i, step) in [3_600_000, -3_600_000].into_iter().enumerate() {
        let asked = now();
        let b = batch(&log("a", "w", 1), i as u64, 1, 0);
        let id = to.put(Kind::Append, &encode_append(1, &b)).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        STEPPED.fetch_add(step, Relaxed);
        let a = parse_frame_ack(&to.answer(id).unwrap()).unwrap();
        let took = (now() - asked).as_millis();
        assert_eq!(a.status, AckStatus::Unknown);
        assert!((250..10_000).contains(&took), "{step}: {took} ms");
    }
}

/// Why: a reader slower than its stream must neither fill the node's memory nor lose a batch.
#[test]
fn a_slow_reader_gets_all_and_holds_nobody_up() {
    let cell = Cell::new(1, |c| c.segment_size = 256 << 20);
    let mut to = cell.to(0);
    let l = log("a", "w", 1);
    let mut slow = cell.to(0);
    let id = slow.subscribe("a", vec![]).unwrap();
    let mut b = vec![];
    for i in 0..50 {
        b.push(big(&l, i, 1 << 20));
        assert_eq!(to.store(1, &b[i as usize]), AckStatus::Ok);
    }
    // (answers past what a client may have waiting: it is read no further till it reads)
    let mut deaf = cell.to(0);
    let c = Control::FetchLog {
        log: l.clone(),
        from_seq: 0,
        max_bytes: 15 << 20,
        times: false,
        end: None,
    };
    let ids: Vec<u64> = (0..12)
        .map(|_| {
            std::thread::sleep(Duration::from_millis(50));
            deaf.put(Kind::Control, &serde_json::to_vec(&c).unwrap())
                .unwrap()
        })
        .collect();
    assert!(to.tell(&Control::Status).is_ok());
    for b in &b {
        assert!(slow.pushed(id) == *b);
    }
    // (in the order they were read, which two threads do)
    let mut got: Vec<u64> = ids.iter().map(|_| deaf.frame().unwrap().req_id).collect();
    got.sort_unstable();
    assert_eq!(got, ids);
}

/// Why: what a write is charged, to its token's rate and to what the node has in hand, is what it takes of
/// the log. Counted as less, a tenant writes more than it may.
#[test]
fn a_write_is_charged_what_it_takes_of_the_log() {
    let (_dir, mut n, mut to, t) = lone_with(&["tell:s/told"]);
    begin(&mut n, &mut to, t, &["s/told"]);
    let owner = |r: &OwnerReq, tail: &[u8]| (Kind::Owner, encode_owner(r, tail).to_vec());
    let control = |c: &Control| (Kind::Control, serde_json::to_vec(c).unwrap());
    let own = batch(&log("s/owned", OWNER, 1), 0, 1, 0);
    let all = [
        (
            Kind::Append,
            encode_append(1, &batch(&log("s", "w", 1), 0, 1, 0)).to_vec(),
        ),
        control(&commit("s", "g", vec![])),
        control(&Control::DeleteOwned {
            stream: "s/gone".into(),
            epoch: 1,
        }),
        // (with the edition's record of it)
        control(&Control::Delete {
            stream: "s/told".into(),
        }),
        owner(
            &OwnerReq::Claim {
                stream: "s/owned".into(),
                epoch: 1,
            },
            &[],
        ),
        owner(
            &OwnerReq::Append {
                stream: "s/owned".into(),
                epoch: 1,
                expect: None,
                ckpt: false,
                told: false,
            },
            &own,
        ),
    ];
    for (id, (kind, body)) in (10..).zip(all) {
        let had = n.core.wal.store.last();
        n.frame(t, Frame::new(kind, id, Bytes::from(body)));
        let charged = n.inflight;
        // (nor does one with no rate count as one that had some: `/metrics`)
        assert!(
            n.turns.is_empty() && n.count.rated.is_empty(),
            "{kind:?} {id}"
        );
        until("it is done", || {
            n.turn().unwrap();
            n.inflight == 0
        });
        let new =
            (had + 1..=n.core.wal.store.last()).filter_map(|i| n.core.wal.store.entry(i).unwrap());
        let of = new.flat_map(|b| op::ops(&b, op::GROUP_HEAD).unwrap());
        let of: Vec<usize> = of.map(|o| op::OP_HEAD + o.len).collect();
        assert_eq!(of.len(), 1, "{kind:?} {id}");
        assert_eq!(of.iter().sum::<usize>(), charged, "{kind:?} {id}");
    }
}

/// Why: who is at its share must be told so by name, whatever it asked and whether the node it asked
/// saw it or the leader did: "try again" alone is asked again for ever, and nobody finds out why. And its
/// readers still commit.
#[test]
fn who_is_at_its_share_is_told_so_by_name() {
    let of = [("s/".to_string(), 160_000)].into();
    let (_dir, mut n, mut to, t) = lone_of(Shares::new(of, 40_000, 1), |_| {});
    until("it leads", || {
        n.turn().unwrap();
        n.core.leads()
    });
    let mut ask = |n: &mut Node, kind, body: &[u8]| {
        n.frame(t, Frame::new(kind, 7, Bytes::copy_from_slice(body)));
        until("it is answered", || {
            n.turn().unwrap();
            n.inflight == 0 && n.conns[&t].wire.queued == 0
        });
        to.frame().unwrap()
    };
    let body = |c: &Control| serde_json::to_vec(c).unwrap();
    let commits = body(&commit("s/a", "g", vec![("w".into(), 1, 1)]));
    let status = |f: Frame| Ack::decode(f.body).unwrap().status;
    // (150,000 are for batches)
    let b = |i| big(&log("s/a", "w", 1), i, 70_000);
    assert_eq!(
        status(ask(&mut n, Kind::Append, &encode_append(1, &b(0)))),
        AckStatus::Ok
    );
    assert_eq!(
        status(ask(&mut n, Kind::Append, &encode_append(1, &b(1)))),
        AckStatus::Ok
    );
    let had = n.core.wal.store.last();
    assert_eq!(
        status(ask(&mut n, Kind::Append, &encode_append(1, &b(2)))),
        AckStatus::Unknown
    );
    assert_eq!(n.core.wal.store.last(), had);
    // (but one that is stored is, whichever, and its producer may not have heard; another in its place is not)
    let other = big(&log("s/a", "w", 1), 0, 60_000);
    for (b, says) in [
        (b(1), AckStatus::Duplicate),
        (b(0), AckStatus::Duplicate),
        (other, AckStatus::Conflict),
    ] {
        let f = ask(&mut n, Kind::Append, &encode_append(1, &b));
        assert_eq!(status(f), says);
    }
    let own = encode_owner(
        &OwnerReq::Append {
            stream: "s/owned".into(),
            epoch: 1,
            expect: None,
            ckpt: false,
            told: false,
        },
        &big(&log("s/owned", OWNER, 1), 0, 70_000),
    );
    let f = ask(&mut n, Kind::Owner, &own);
    let said = String::from_utf8_lossy(&f.body).to_string();
    assert!(
        said.contains("tenant s/ is at its share of 160000 bytes"),
        "{said}"
    );
    // (others go on, and its readers)
    let other = big(&log("x", "w", 1), 0, 30_000);
    assert_eq!(
        status(ask(&mut n, Kind::Append, &encode_append(1, &other))),
        AckStatus::Ok
    );
    assert_eq!(ask(&mut n, Kind::Control, &commits).kind, Kind::ControlResp);
    // (what the leader alone sees to be too much, as when another node's are on their way)
    n.core.submit(
        crate::op::Kind::Append,
        vec![],
        b(2),
        Req::Delete((t, 9), 0),
        n.mono,
    );
    until("the leader refused it", || {
        n.turn().unwrap();
        n.core.waits().0 == 0 && n.conns[&t].wire.queued == 0
    });
    let f = to.frame().unwrap();
    assert_eq!((f.kind, f.req_id), (Kind::Error, 9));
    assert!(String::from_utf8_lossy(&f.body).contains("tenant s/ is at its share"));
    assert_eq!(n.core.wal.store.last(), had + 3);
    // (each of these is a look at the disk, that no rate and no share counts: so many at a time)
    let jobs = std::mem::replace(&mut n.jobs[1], crate::jobs::Jobs::new());
    let again = encode_append_many(&vec![encode_append(1, &b(0)); 200]);
    n.frame(t, Frame::new(Kind::AppendMany, 8, again));
    n.turn().unwrap();
    let looks = std::mem::replace(&mut n.jobs[1], jobs).drain();
    assert_eq!(looks.len(), LOOKS);
    for (of, job) in looks {
        n.jobs[1].send(of, job);
    }
    until("they are answered", || {
        n.turn().unwrap();
        n.frames.is_empty() && n.conns[&t].wire.queued == 0
    });
    let acks = decode_acks(to.frame().unwrap().body, 200).unwrap();
    let of = |s| acks.iter().filter(|a| a.status == s).count();
    let of = [AckStatus::Duplicate, AckStatus::Unknown].map(of);
    assert_eq!(of, [LOOKS, 200 - LOOKS]);
    let page = n.scrape(&Lags::default());
    for (name, value) in [
        ("bytes_limit{prefix=\"s/\"}", 160_000),
        ("refused_total{prefix=\"s/\"}", 3 + 200 - LOOKS),
        ("refused_total{prefix=\"\"}", 0),
    ] {
        let l = format!("leader0_share_{name} {value}\n");
        assert!(page.contains(&l), "{l}");
    }
}

/// A node on this test's thread, and its client.
pub fn lone(with: impl Fn(&mut NodeConfig)) -> (tempfile::TempDir, Node, To, usize) {
    lone_of(Shares::default(), with)
}

/// Why: what an owner's stream keeps goes by no age, only with its next checkpoint or a delete. In a cell where
/// nobody else writes, no segment ended after that, and the tenant was refused for good. (With no age the log lets
/// go of nothing, and nothing but what was made room for ends one)
#[test]
fn who_makes_room_in_a_full_share_has_it_in_a_quiet_cell() {
    for (ckpt, age) in [(true, true), (false, true), (true, false), (false, false)] {
        let of = [("t/".to_string(), 4 << 20)].into();
        let (_dir, mut n, mut to, t) = lone_of(Shares::new(of, 1 << 20, 256 << 10), |c| {
            (c.segment_size, c.retention_ms) = (1 << 20, age.then_some(1000));
            c.retention_interval_ms = 100;
            c.retention_bytes = Some(if age { 16 << 20 } else { 2 << 20 });
            let keep = serde_json::json!({ "retention_bytes": 1 << 20 });
            c.streams = [("t/*".to_string(), serde_json::from_value(keep).unwrap())].into();
        });
        let mut ask = |n: &mut Node, r: &OwnerReq, b: &[u8]| {
            n.frame(t, Frame::new(Kind::Owner, 7, encode_owner(r, b)));
            until("it is answered", || {
                n.turn().unwrap();
                n.inflight == 0 && n.conns[&t].wire.queued == 0
            });
            let f = to.frame().unwrap();
            assert_ne!(f.kind, Kind::Error);
            String::from_utf8_lossy(&f.body).to_string()
        };
        until("it leads", || {
            n.turn().unwrap();
            n.core.leads()
        });
        let stream = || "t/o".to_string();
        ask(
            &mut n,
            &OwnerReq::Claim {
                stream: stream(),
                epoch: 1,
            },
            &[],
        );
        let mut at = 0;
        let mut write = |n: &mut Node, ckpt, len| {
            let r = OwnerReq::Append {
                stream: stream(),
                epoch: 1,
                expect: None,
                ckpt,
                told: false,
            };
            let said = ask(n, &r, &big(&log("t/o", OWNER, 1), at, len));
            let stored = !said.contains("at its share");
            at += stored as u64;
            stored
        };
        assert!(write(&mut n, true, 10));
        while write(&mut n, false, 100_000) {}
        until("it is all kept, past the log", || {
            n.turn().unwrap();
            n.core.count.kept.get("t/").is_some_and(|&k| k > 2 << 20)
        });
        while write(&mut n, false, 100_000) {}
        let since = now();
        while now() - since < Duration::from_millis(400) {
            n.turn().unwrap();
        }
        assert!(n.core.count.of("t/") > 3 << 20 && !write(&mut n, false, 500_000));
        match ckpt {
            true => assert!(write(&mut n, true, 10)),
            false => {
                let c = Control::Delete { stream: stream() };
                n.control((t, 8), c, true).unwrap();
            }
        }
        until("there is room", || {
            n.turn().unwrap();
            n.core.count.of("t/") < 1 << 20
        });
        // (and that was all: nothing is written again for nothing)
        let seg = n.core.table.fill.seg;
        let since = now();
        while now() - since < Duration::from_millis(400) {
            n.turn().unwrap();
        }
        assert!(n.core.table.fill.seg <= seg + 1);
        if ckpt {
            assert!(write(&mut n, false, 500_000));
            // (and again, once it has made room before)
            while write(&mut n, false, 100_000) {}
            // (what a seal keeps is counted before its drop lets the log's pieces go: for a moment, twice)
            until("a checkpoint is let in", || write(&mut n, true, 10));
            // (what the log has of it since is not let go of by a checkpoint, only what was kept)
            until("there is room again", || {
                n.turn().unwrap();
                n.core.count.of("t/") < 3 << 20
            });
        }
    }
}

/// Why: a share counts what small records take of the disk, a few times what they are. A segment ended by what they
/// are, so a tenant that alone writes was at its share before its first segment ended, and nothing of an open one
/// goes by its age: it was refused for good.
#[test]
fn small_records_at_a_share_go_by_their_age_in_a_quiet_cell() {
    let of = [("t/".to_string(), 3 << 20)].into();
    let (_dir, mut n, _to, _) = lone_of(Shares::new(of, 3 << 20, 256 << 10), |c| {
        (c.segment_size, c.retention_ms) = (1 << 20, Some(100));
        c.retention_interval_ms = 100;
        c.retention_bytes = Some(16 << 20);
    });
    until("it leads", || {
        n.turn().unwrap();
        n.core.leads()
    });
    let b = |i| batch(&log("t/s", "w", 1), i, 1, 0);
    // (one an entry: these take the most past what they are)
    let first = n.core.table.fill.seg;
    let mut i = 0;
    while n
        .core
        .count
        .over(crate::op::Kind::Append, &[], &b(i))
        .is_none()
    {
        let req = Req::Delete((99, 0), 0);
        n.core
            .submit(crate::op::Kind::Append, vec![], b(i), req, n.mono);
        n.turn().unwrap();
        i += 1;
        // (a slow machine has its first segments past their age by now, as is right)
        if i == 15_000 {
            break;
        }
        // (a segment of what is counted, and a turn or two for it to end)
        if n.core.count.of("t/") > (1 << 20) + (64 << 10) {
            assert!(n.core.table.fill.seg > first, "{i} entries, and it is open");
        }
    }
    until("there is room", || {
        n.turn().unwrap();
        n.core.count.of("t/") < 2 << 20
    });
}

/// Why: a tenant that is moved to a cell where it has no share fills what is for the streams of none, and once it
/// is there writes nothing more. Its mover is told before anything is copied.
#[test]
fn a_tenant_with_no_share_is_not_moved_here() {
    use crate::mv::{Move, Step};
    let of = [("t/".to_string(), 3 << 20)].into();
    let (_dir, mut n, _to, t) = lone_of(Shares::new(of, 3 << 20, 256 << 10), |_| {});
    // (a mover asks for a tenant's streams and the router's of them)
    for (prefixes, taken) in [
        (&["u/", "_route/u/"][..], false),
        (&["t/", "_route/t/"], true),
        (&["t/a/"], true),
        (&["t/", "_route/u/"], false),
    ] {
        let m = Move {
            tenant: "x".into(),
            token: 1,
            prefixes: prefixes.iter().map(|p| p.to_string()).collect(),
            step: Step::Hold { src: (1, 1) },
        };
        let mut b = vec![crate::moves::JSON];
        b.extend(serde_json::to_vec(&crate::moves::Ask::Step(m)).unwrap());
        let e = n.mover((t, 1), b.into()).map_err(|e| e.to_string());
        match taken {
            true => e.unwrap(),
            false => assert!(e.clone().unwrap_err().contains("u/ has no share"), "{e:?}"),
        }
    }
    // (only a hold is: the later steps of a move are the source's and the target's own)
    let m = Move {
        tenant: "x".into(),
        token: 1,
        prefixes: vec!["u/".into()],
        step: Step::Open,
    };
    let mut b = vec![crate::moves::JSON];
    b.extend(serde_json::to_vec(&crate::moves::Ask::Step(m)).unwrap());
    let e = n.mover((t, 2), b.into()).map_err(|e| e.to_string());
    assert!(
        !e.clone().is_err_and(|e| e.contains("has no share")),
        "{e:?}"
    );
}

/// Why: a feed at its stream's end is sent what comes as it comes, while its client has room. Only one whose client
/// has its fill queued goes on from the log: else every feed would read again what was just shown.
#[test]
fn a_feed_whose_client_has_room_is_sent_what_comes() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let l = log("s", "w", 1);
    let client = std::thread::spawn(move || {
        assert_eq!(to.store(1, &batch(&l, 0, 1, 0)), AckStatus::Ok);
        let id = to.subscribe("s", vec![]).unwrap();
        assert!(!to.pushed(id).is_empty());
        to
    });
    until("it is at the end", || {
        n.turn().unwrap();
        client.is_finished() && n.feeds.values().all(|f| f.behind.is_none())
    });
    let _to = client.join().unwrap();
    let next = batch(&log("s", "w", 1), 1, 1, 0);
    let had = n.conns[&t].wire.queued;
    n.show(0, &next, &[]);
    let id = *n.feeds.keys().next().unwrap();
    assert!(n.feeds[&id].behind.is_none() && n.conns[&t].wire.queued > had);
    // (and one whose client has its fill queued is not)
    n.conns.get_mut(&t).unwrap().wire.queued = FEED_OUT + 1;
    n.show(0, &next, &[]);
    assert!(n.feeds[&id].behind.is_some());
    assert_eq!(n.conns[&t].wire.queued, FEED_OUT + 1);
}

/// Why: a client may have many feeds of one stream at its end, and read none of them. Each was sent every batch of
/// a group as it was applied, before the node looked whether the client reads: a group's bytes for each feed, a
/// gigabyte or more for one connection. A feed whose client has its fill queued goes on from the log.
#[test]
fn live_feeds_of_a_client_that_does_not_read_go_on_from_the_log() {
    const FEEDS: usize = 120;
    let (_dir, mut n, mut to, t) = lone(|c| c.segment_size = 16 << 20);
    let at = n.cfg.listen_tcp.unwrap();
    // (two writers, their batches in turn in one group: each feed has each one's once, in its order)
    let logs = [log("s", "w", 1), log("s", "v", 1)];
    let all: Vec<_> = (0..3002)
        .map(|i| (i % 2, batch(&logs[i % 2], i as u64 / 2, 1, 0)))
        .collect();
    let rest: Vec<_> = all[2..].iter().map(|b| encode_append(1, &b.1)).collect();
    let (go, may) = std::sync::mpsc::channel::<()>();
    let client = std::thread::spawn(move || {
        assert_eq!(to.store(1, &all[0].1), AckStatus::Ok);
        assert_eq!(to.store(1, &all[1].1), AckStatus::Ok);
        let ids: Vec<_> = (0..FEEDS)
            .map(|_| to.subscribe("s", vec![]).unwrap())
            .collect();
        may.recv().unwrap();
        let mut at: HashMap<(u64, usize), usize> = (ids.iter())
            .flat_map(|&id| [((id, 0), 0), ((id, 1), 1)])
            .collect();
        let place: HashMap<&[u8], usize> = (all.iter().enumerate())
            .map(|(i, b)| (&b.1[..], i))
            .collect();
        for _ in 0..all.len() * FEEDS {
            let f = loop {
                let f = to.frame().unwrap();
                if f.kind == Kind::Push && !f.body.is_empty() {
                    break f;
                }
            };
            let i = place[&f.body[..]];
            let at = at.get_mut(&(f.req_id, all[i].0)).unwrap();
            assert_eq!(i, *at, "feed {}", f.req_id);
            *at += 2;
        }
        assert!(at.values().all(|&n| n >= all.len()));
    });
    until("all are at the end", || {
        n.turn().unwrap();
        n.feeds.len() == FEEDS && n.feeds.values().all(|f| f.behind.is_none())
    });
    let writes = std::thread::spawn(move || {
        let h = serde_json::json!({ "token": "own", "protocol": PEER_PROTOCOL });
        let mut w = To::bare(at);
        w.put(Kind::Hello, h.to_string().as_bytes()).unwrap();
        w.put(Kind::AppendMany, &encode_append_many(&rest)).unwrap();
        w
    });
    until("they go on from the log", || {
        n.turn().unwrap();
        let queued = n.conns[&t].wire.queued;
        assert!(queued <= FEED_OUT + (64 << 10), "{queued} queued");
        writes.is_finished() && n.core.table.streams[0].logs.iter().all(|l| l.next == 1501)
    });
    let _w = writes.join().unwrap();
    go.send(()).unwrap();
    until("all is read", || {
        n.turn().unwrap();
        client.is_finished()
    });
    client.join().unwrap();
}

fn lone_of(shares: Shares, with: impl Fn(&mut NodeConfig)) -> (tempfile::TempDir, Node, To, usize) {
    lone_in(tempfile::tempdir().unwrap(), shares, with)
}

/// A node on this test's thread, its data in `dir`: one that was there is recovered.
pub fn lone_in(
    dir: tempfile::TempDir,
    shares: Shares,
    with: impl Fn(&mut NodeConfig),
) -> (tempfile::TempDir, Node, To, usize) {
    let mut c = NodeConfig::single(0, "d", dir.path().join("n"), "own".into());
    c.retention_ms = Some(YEAR);
    c.listen_tcp = Some(([127, 0, 0, 1], ports(1)[0]).into());
    (c.target_copies, c.segment_size) = (1, 1 << 20);
    with(&mut c);
    let mut n = Node::new(c.clone(), shares, Arc::new(|| None), None).unwrap();
    let mut to = To::bare(c.listen_tcp.unwrap());
    let h = serde_json::json!({ "token": "own", "protocol": PEER_PROTOCOL });
    let id = to.put(Kind::Hello, h.to_string().as_bytes()).unwrap();
    until("it is greeted", || {
        n.turn().unwrap();
        n.conns.values().any(|c| matches!(c.end, End::Client))
    });
    to.answer(id).unwrap();
    let t = *n.conns.keys().next().unwrap();
    (dir, n, to, t)
}

/// Why: a node that hears another may have a leader in a moment, and what it was sent goes there at once. Told
/// that nobody knows, a client sends it all again, to nodes that are at the same election.
#[test]
fn a_node_is_alone_only_if_it_knows_no_leader_and_hears_nobody() {
    let peer = |id| PeerConfig {
        id,
        domain: format!("e{id}"),
        addr: "tcp://127.0.0.1:1".into(),
        group: None,
    };
    let (_dir, mut n, _to, _) = lone(|c| c.peers = vec![peer(1), peer(2)]);
    assert_eq!(n.core.leader(), None);
    assert!(n.alone());
    let (_far, p) = joined(&mut n, End::Peer(2));
    n.links.insert(2, p);
    assert!(!n.alone());
    n.now += QUIET;
    assert!(n.alone());
    // (whom it hears does not count while one leads)
    let (_dir, n, ..) = lone(|_| {});
    assert!(n.core.leads() && !n.alone());
}

/// Why: every client waits while a request is served, so a change of a feed costs what that feed
/// has, not what the connection has.
#[test]
fn a_change_of_a_feed_does_not_look_at_all_feeds() {
    const FEEDS: u64 = FEEDS_PER_CONN as u64;
    let (_dir, mut n, _to, t) = lone(|_| {});
    let ask = |n: &mut Node, id, add: Vec<String>, remove: Vec<String>| {
        let c = serde_json::to_vec(&SubscribeMany { add, remove }).unwrap();
        n.frame(t, Frame::new(Kind::SubscribeMany, id, c.into()));
    };
    let a = || vec!["s/a".to_string()];
    let many = || (0..60).map(|i| format!("s/{i}")).chain(a()).collect();
    let begun = now();
    (0..FEEDS).for_each(|id| ask(&mut n, id, many(), vec![]));
    let all = 61 * FEEDS as usize;
    assert_eq!((n.feeds.len(), n.conns[&t].names), (all, all));
    // (each is sent every batch, so there are no more of them. One that has gone leaves its room)
    ask(&mut n, FEEDS, a(), vec![]);
    assert_eq!((n.feeds.len(), n.conns[&t].subs), (all, FEEDS_PER_CONN));
    ask(&mut n, 0, vec![], many());
    ask(&mut n, FEEDS, a(), vec![]);
    let all = all - 60;
    assert_eq!((n.feeds.len(), n.conns[&t].subs), (all, FEEDS_PER_CONN));
    // (last of all)
    for id in [FEEDS - 1, FEEDS] {
        ask(
            &mut n,
            id,
            vec![a()[0].clone(); 30_000],
            vec![a()[0].clone(); 30_000],
        );
    }
    assert_eq!(n.feeds.len(), all);
    (1..5000).for_each(|id| ask(&mut n, id % FEEDS + 1, a(), a()));
    n.close(t, "enough");
    assert!(n.feeds.is_empty() && n.core.table.named() == 0);
    // (nor are their rows kept)
    let rows = &n.core.table.streams;
    assert!(rows.is_empty() && rows.capacity() < 100);
    // (a second or two in a build for tests)
    assert!(now() - begun < Duration::from_secs(20));
}

/// Why: a node without a majority waits, for hours it may be: what it asks must not pile up
/// meanwhile, and an answer must stay the one that its reader waits for. One that is always asked
/// again is always further on, and a node that applies slower than it is written to never gets there.
#[test]
fn a_node_asks_for_each_that_waits_and_no_more() {
    let (_dir, mut n, _to, t) = lone(|_| {});
    until("it has asked", || {
        n.turn().unwrap();
        n.caught && n.parked.is_empty()
    });
    // (ticks alone, no rounds: nobody answers)
    let tick = |n: &mut Node, i: u64| {
        let before = n.core.barriers;
        n.tick(i).unwrap();
        if !n.copying {
            n.ask();
        }
        n.core.barriers - before
    };
    assert_eq!((tick(&mut n, 2), n.parked.len()), (0, 0));
    n.caught = false;
    assert_eq!((tick(&mut n, 4), n.parked.len()), (1, 1));
    for i in 3..10 {
        assert_eq!((tick(&mut n, 2 * i), n.parked.len()), (1, 1));
    }
    n.copying = true;
    assert_eq!(tick(&mut n, 22), 0);
    n.copying = false;
    // answered, and not there yet
    n.parked.values_mut().for_each(|p| p.at = Some(1 << 40));
    assert_eq!(tick(&mut n, 24), 0);
    // what waits for this node's own log asks nobody, nor what waits for the first answer
    let before = n.core.barriers;
    n.park(Some(1 << 40), Ask::Control(Control::Status), (t, 1));
    let f = Frame {
        kind: Kind::Control,
        req_id: 2,
        body: Bytes::new(),
    };
    n.park(None, Ask::Early(f), (t, 2));
    assert_eq!((n.core.barriers - before, tick(&mut n, 26)), (0, 0));
    // one is enough for many that come together, and each has its answer by it
    for i in 0..100 {
        n.park(None, Ask::Control(Control::Status), (t, 3 + i));
    }
    let waits = |n: &Node| {
        n.parked
            .values()
            .filter(|p| p.asks() && p.at.is_none())
            .count()
    };
    assert_eq!(waits(&n), 100);
    until("all are answered", || {
        n.turn().unwrap();
        waits(&n) == 0
    });
    assert_eq!(n.core.barriers - before, 1);
}

/// Why: a thread that ended with a panic was one fewer for good, and what it did was waited for by a
/// drain, and by its client, for ever.
#[test]
fn a_read_that_panics_is_answered_and_the_next_is_read() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    for i in 0..3 * READERS as u64 {
        n.job(
            Who::Client((t, i), vec![]),
            0,
            Box::new(|_, _| panic!("as a fault in it would")),
        );
    }
    until("each is answered", || {
        n.turn().unwrap();
        n.away == 0 && n.conns[&t].wire.queued == 0
    });
    for _ in 0..3 * READERS {
        let f = to.frame().unwrap();
        assert!(f.kind == Kind::Error && String::from_utf8_lossy(&f.body).contains("panicked"));
    }
    n.job(
        Who::Client((t, 99), vec![]),
        0,
        Box::new(|_, _| Ok(Got::Frame(Kind::Error, vec![]))),
    );
    until("the next is read", || {
        n.turn().unwrap();
        n.away == 0 && n.conns[&t].wire.queued == 0
    });
    assert_eq!(to.frame().unwrap().req_id, 99);
}

/// Why: the bytes held for clients are what an operator reads to see who reads nothing. A page of the metrics
/// had its own request among them, so a node with no client said it held some.
#[test]
fn a_page_of_the_metrics_is_not_among_what_clients_hold() {
    let cell = Cell::new(1, |_| {});
    for _ in 0..3 {
        assert_eq!(cell.metric(0, "leader0_unsent_bytes"), 0);
    }
}

/// Why: with one token's connections all that the node takes, the others' clients have none. And what a
/// client sent of a frame counts for it: thousands with all but the last byte of 16 MiB are its memory.
#[test]
fn a_token_leaves_the_others_connections_and_parts_of_frames_count() {
    let cell = Cell::new(1, |c| {
        c.max_conns = 9;
        let other = TokenConfig {
            token: "other".into(),
            ..c.tokens[0].clone()
        };
        c.tokens.push(other);
    });
    let at = cell.cfgs[0].listen_tcp.unwrap();
    let greeted = |token: &str| {
        let mut to = To::bare(at);
        let f = to.hello(token, None, Some(PEER_PROTOCOL)).ok();
        f.filter(|f| f.kind == Kind::Ack).map(|_| to)
    };
    let mut all: Vec<_> = (0..5).map(|_| greeted("scoped").unwrap()).collect();
    assert!(greeted("scoped").is_none());
    all.extend((0..4).map(|_| greeted("other").unwrap()));
    assert!(greeted("other").is_none());
    drop(all);

    let (_dir, mut n, mut to, t) = lone(|_| {});
    to.s.write_all(&(8u32 << 20).to_le_bytes()).unwrap();
    to.s.write_all(&vec![Kind::Control as u8; 1 << 20]).unwrap();
    until("it came", || {
        n.turn().unwrap();
        n.conns[&t].holds() == (1 << 20) + 4
    });
}

/// Why: a drain goes on to the next machine once this one is ready: one that has not applied what
/// the cell had committed, or that is taking a peer's files, is a copy short if another goes.
#[test]
fn a_node_is_not_ready_till_it_has_caught_up() {
    let (_dir, mut n, _to, _t) = lone(|_| {});
    until("it has caught up", || {
        n.turn().unwrap();
        n.caught
    });
    assert_eq!(n.unready(), None);
    n.caught = false;
    assert_eq!(n.unready().as_deref(), Some("behind"));
    n.caught = true;
    n.copying = true;
    assert_eq!(n.unready().as_deref(), Some("behind"));
}

/// Why: a node says who it is without a time when its cell is formed. Taken for its clock, that
/// has the cell stamp and drop by the year 1970, till it speaks again.
#[test]
fn a_peer_s_word_without_a_time_leaves_what_its_clock_said() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    n.conns.get_mut(&t).unwrap().end = End::Peer(1);
    let mut said = |n: &mut Node, clock| {
        let s = Peer::Said(crate::peer::Said {
            clock,
            ..n.core.say()
        });
        to.put(Kind::Raft, &s.encode().concat()).unwrap();
        for _ in 0..20 {
            n.turn().unwrap();
        }
        // (the earlier of the two, of three nodes)
        n.clocks.now(3, u64::MAX, crate::clock::mono()).0
    };
    assert_eq!(said(&mut n, 0), 0);
    let hour = 3_600_000;
    assert!((hour..2 * hour).contains(&said(&mut n, hour)));
    assert!((hour..2 * hour).contains(&said(&mut n, 0)));
}

/// Why: an operator sees by this count that retention still runs: it is once an interval, and none
/// for a pass that left something.
#[test]
fn a_pass_of_retention_counts_once_an_interval() {
    let (_dir, mut n, ..) = lone(|c| c.retention_interval_ms = 1000);
    n.turn().unwrap();
    n.count.retentions = 0;
    assert!(n.core.retained(n.times().0));
    (1..100).for_each(|i| n.tick(i).unwrap());
    assert_eq!(n.count.retentions, 0);
    n.tick(100).unwrap();
    assert_eq!(n.count.retentions, 1);
}

/// Why: a read that another thread has, or that waits for a peer's entry in place of a damaged one,
/// is not answered yet. A node that stops ends no client's connection before it is.
#[test]
fn a_node_that_stops_waits_for_the_reads_it_took() {
    for (away, damaged) in [(1, 0), (0, 1), (1, 1), (0, 0)] {
        let (_dir, mut n, _to, t) = lone(|_| {});
        n.leave();
        n.away = away;
        for _ in 0..damaged {
            let job = Job {
                who: Who::Client((t, 1), vec![]),
                held: 0,
                size: 0,
                of: n.run,
                run: Box::new(|_, _| anyhow::bail!("not run")),
                room: None,
                by: n.by(),
            };
            n.damaged.push((job, Damaged(1, vec![]), n.now));
        }
        assert!(!n.left());
        let over = n.conns[&t].ended.is_some();
        assert_eq!(over, away + damaged == 0, "{away} {damaged}");
    }
}

/// Why: what became of a write is told in one word, and a wrong one has a client write twice or
/// drop what is stored.
#[test]
fn each_outcome_has_its_answer() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    // (a scrub that ends in an error says the error)
    n.scrubbed((t, 1), Err(anyhow::anyhow!("the disk does not read")));
    n.flush();
    let f = to.frame().unwrap();
    assert!(f.kind == Kind::Error && String::from_utf8_lossy(&f.body).contains("does not read"));
    let mut tell = |n: &mut Node, req: Req, done: Option<Done>| {
        n.done(crate::core::Answer {
            req,
            idx: 1,
            ident: 0,
            done,
        });
        n.settle();
        n.flush();
        to.frame().unwrap()
    };
    let b = batch(&log("a", "w", 1), 0, 1, 0);
    let refused = |r| Some(Done::Refused(r));
    let of = |n: &mut Node, frame: u64| {
        let f = Frame1 {
            waits: 0,
            since: now(),
            to: (t, 1),
            many: false,
            left: 1,
            acks: vec![Ack {
                status: AckStatus::Rejected,
                copies: 0,
                nodes: vec![],
                crc: 0,
            }],
            payer: Payer::Cell,
            sizes: vec![0],
        };
        n.frames.insert(frame, f);
    };
    let ack = |f: Frame| parse_frame_ack(&f).unwrap().status;
    for (done, want) in [
        (None, AckStatus::Unknown),
        (refused(Refusal::Far), AckStatus::Unknown),
        (refused(Refusal::Fenced(3)), AckStatus::Rejected),
    ] {
        of(&mut n, 77);
        n.inflight += op::OP_HEAD + b.len();
        let req = Req::Append {
            frame: 77,
            at: 0,
            copies: 1,
            batch: b.clone(),
        };
        assert_eq!(ack(tell(&mut n, req, done)), want);
    }
    for (done, want) in [
        (None, "no majority"),
        (refused(Refusal::Fenced(3)), "3"),
        (refused(Refusal::Other), "refused"),
    ] {
        let f = tell(&mut n, Req::Commit((t, 1), 0), done);
        assert!(f.kind == Kind::Error && String::from_utf8_lossy(&f.body).contains(want));
    }
    // (a mover sends its step again)
    n.inflight += 5;
    let f = tell(&mut n, Req::Move((t, 1), 5), None);
    assert!(f.kind == Kind::Error && String::from_utf8_lossy(&f.body).contains("no majority"));
    // (and an operator's suspension, or command, is told it may be done or not)
    for req in [Req::Suspend((t, 1)), Req::Command((t, 1))] {
        let f = tell(&mut n, req, None);
        assert!(f.kind == Kind::Error && String::from_utf8_lossy(&f.body).contains("no majority"));
    }
    for (done, want) in [
        (None, OwnerCode::Unknown),
        (refused(Refusal::Deleted(3)), OwnerCode::Deleted),
        (refused(Refusal::Other), OwnerCode::Exists),
        (refused(Refusal::Malformed), OwnerCode::Malformed),
        (refused(Refusal::Fenced(0)), OwnerCode::Reclaim),
    ] {
        for req in [Req::Claim((t, 1), 1, 0), Req::Own((t, 1), 0, Bytes::new())] {
            let f = tell(&mut n, req, done.clone());
            let (OwnerResp::Refused { code, .. }, _) = decode_owner(&f.body).unwrap() else {
                panic!("{f:?}")
            };
            assert_eq!(code, want);
        }
    }
    // a retry compared with what is stored
    for (got, want) in [
        (Ok(Got::Same(Some(false))), AckStatus::Conflict),
        (Ok(Got::Same(None)), AckStatus::Rejected),
        (
            Err(anyhow::anyhow!("its index does not read")),
            AckStatus::Unknown,
        ),
    ] {
        of(&mut n, 78);
        let who = Who::Same {
            frame: 78,
            at: 0,
            copies: 1,
            idx: 1,
            crc: 0,
        };
        n.got(who, n.by(), got);
        n.flush();
        assert_eq!(ack(to.frame().unwrap()), want);
    }
    // a log with no room for more
    n.room(LIST);
    let c = serde_json::to_vec(&Control::Delete { stream: "a".into() }).unwrap();
    n.frame(t, Frame::new(Kind::Control, 5, c.into()));
    n.frame(t, Frame::new(Kind::Append, 6, encode_append(1, &b)));
    n.flush();
    assert_eq!(&to.frame().unwrap().body[..], b"the log is full");
    // (what was not stored may be sent again)
    assert_eq!(ack(to.frame().unwrap()), AckStatus::Unknown);
    assert_eq!(n.refused, [0, 1]);
    // an owner's claim and its append are shut out too, and it is told which may be sent again
    let own = |n: &mut Node, r: &OwnerReq, tail: &[u8]| {
        n.frame(t, Frame::new(Kind::Owner, 7, encode_owner(r, tail)));
        n.flush();
    };
    let (stream, epoch) = ("o".to_string(), 1);
    let claim = OwnerReq::Claim { stream, epoch };
    own(&mut n, &claim, &[]);
    assert_eq!(&to.frame().unwrap().body[..], b"the log is full");
    let append = OwnerReq::Append {
        stream: "o".into(),
        epoch,
        expect: None,
        ckpt: false,
        told: false,
    };
    own(&mut n, &append, &batch(&log("o", OWNER, 1), 0, 1, 0));
    let (r, _) = decode_owner::<OwnerResp>(&to.frame().unwrap().body).unwrap();
    assert!(
        matches!(
            &r,
            OwnerResp::Refused {
                code: OwnerCode::Unknown,
                ..
            }
        ),
        "{r:?}"
    );
    // and a fork, whose copies are writes, before anything is read (the write gate)
    let fork = OwnerReq::Fork {
        from: "a".into(),
        at: 0,
        to: "b".into(),
        epoch,
    };
    own(&mut n, &fork, &[]);
    let (r, _) = decode_owner::<OwnerResp>(&to.frame().unwrap().body).unwrap();
    assert!(
        matches!(&r, OwnerResp::Refused { code: OwnerCode::Unknown, why, .. } if why == "the log is full"),
        "{r:?}"
    );
    assert_eq!(n.refused, [0, 4]);
    n.room(LIST + 1);
    assert!(!n.no_room);
    // what this release does not serve is said to be so
    let peer = OwnerReq::Peer {
        own: Control::Status,
    };
    own(&mut n, &peer, &[]);
    let f = to.frame().unwrap();
    assert_eq!(f.kind, Kind::Error, "{peer:?}");
    let said = "a peer's owner request is not in this build";
    assert_eq!(String::from_utf8_lossy(&f.body), said);
    let c = serde_json::to_vec(&Control::Voters { change: None }).unwrap();
    n.frame(t, Frame::new(Kind::Control, 5, c.into()));
    n.wake_parked().unwrap(); // (as a turn ends)
    n.flush();
    let f = to.frame().unwrap();
    assert!(String::from_utf8_lossy(&f.body).contains("does not serve"));
    // (also of one that waited to be asked)
    n.park(
        Some(0),
        Ask::Control(Control::Voters { change: None }),
        (t, 9),
    );
    n.wake_parked().unwrap();
    n.flush();
    assert_eq!(to.frame().unwrap().kind, Kind::Error);
    // no append at all, and bytes that are no batch
    n.frame(t, Frame::new(Kind::Append, 6, Bytes::new()));
    n.flush();
    assert_eq!(ack(to.frame().unwrap()), AckStatus::Rejected);
    n.frame(
        t,
        Frame::new(
            Kind::Append,
            6,
            encode_append(1, &Bytes::from_static(b"what")),
        ),
    );
    n.flush();
    assert_eq!(ack(to.frame().unwrap()), AckStatus::Rejected);
    // one that closed as its request was read
    let c = serde_json::to_vec(&Control::Voters { change: None }).unwrap();
    n.frame(99, Frame::new(Kind::Control, 5, c.into()));
}

/// Why: a stream that nobody wrote to is empty, and is no error: a reader starts before its
/// writer.
#[test]
fn a_stream_that_is_not_there_yet_is_empty() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    assert_eq!(
        to.store(1, &batch(&log("a", "w", 1), 0, 1, 0)),
        AckStatus::Ok
    );
    let stream = || "none".to_string();
    assert!(to.read(&all_of("none")).is_empty());
    assert!(
        to.read(&Control::FetchLog {
            log: log("none", "w", 1),
            from_seq: 0,
            max_bytes: 100,
            times: true,
            end: None
        })
        .is_empty()
    );
    let mut tell = |c| to.tell(&c).unwrap();
    let r = tell(Control::Read {
        stream: stream(),
        from_time_us: 0,
        limit: 10,
    });
    assert!(
        matches!(r, ControlResp::Read { events, coverage } if events.is_empty() && coverage.is_empty())
    );
    let r = tell(Control::Latest { stream: stream() });
    assert!(matches!(r, ControlResp::Latest { entries, floor: 0, .. } if entries.is_empty()));
    let r = tell(Control::Ends { stream: stream() });
    assert!(
        matches!(r, ControlResp::Ends { ends, newest } if ends.is_empty() && newest.is_empty())
    );
    let r = tell(Control::CursorAt {
        stream: stream(),
        time_ms: 0,
        settled: false,
    });
    assert!(matches!(r, ControlResp::Cursor { cursor: Some(c), .. } if c.is_empty()));
    let r = tell(Control::DeleteOwned {
        stream: stream(),
        epoch: 3,
    });
    assert!(matches!(r, ControlResp::Deleted { .. }), "{r:?}");
}

/// Why: a client may ask for any number. The last one there is made the range that was read end
/// before it began, and hid the batch asked for beside it (the `client` fuzz target).
#[test]
fn a_batch_is_found_beside_one_numbered_as_none_can_be() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    let l = log("a", "w", 1);
    let b = batch(&l, 0, 1, 0);
    assert_eq!(to.store(1, &b), AckStatus::Ok);
    let ids = [0, u64::MAX].map(|first_seq| BatchId {
        log: l.clone(),
        first_seq,
    });
    assert_eq!(to.read(&Control::Fetch { ids: ids.into() }), [b]);
}

/// Why: an answer is one frame. What does not fit is left for the client to ask again, and is not
/// said to be missing.
#[test]
fn batches_past_a_frame_are_left_for_the_next_ask() {
    let cell = Cell::new(1, |c| c.segment_size = 64 << 20);
    let mut to = cell.to(0);
    let mut ids = vec![];
    for w in ["u", "v", "w"] {
        let l = log("a", w, 1);
        assert_eq!(to.store(1, &big(&l, 0, 7 << 20)), AckStatus::Ok);
        ids.push(BatchId {
            log: l,
            first_seq: 0,
        });
    }
    assert_eq!(to.read(&Control::Fetch { ids: ids.clone() }).len(), 2);
    assert_eq!(
        to.read(&Control::Fetch {
            ids: ids[2..].to_vec()
        })
        .len(),
        1
    );
}

/// Why: one that subscribes takes no other's feed away.
#[test]
fn two_feeds_each_get_what_is_stored() {
    let cell = Cell::new(1, |_| {});
    let mut feeds = [cell.to(0), cell.to(0)].map(|mut to| {
        let id = to.subscribe("a", vec![]).unwrap();
        // (answered: both feeds are there before there is something to say)
        to.tell(&Control::Status).unwrap();
        (to, id)
    });
    let b = big(&log("a", "w", 1), 0, 10);
    assert_eq!(cell.to(0).store(1, &b), AckStatus::Ok);
    for (to, id) in &mut feeds {
        assert_eq!(to.pushed(*id), b);
    }
}

/// Why: a thread's answer, or a peer's, may come after whoever asked is gone; it must then touch
/// nothing, the next asker's least of all.
#[test]
fn what_comes_too_late_is_let_be() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    n.close(99, "gone");
    n.send(99, Kind::Ack, 0, &[]);
    n.write(99);
    n.http(99);
    n.send_copy(99).unwrap();
    n.copy(9).unwrap();
    n.tell(9, &Peer::Said(n.core.say()));
    n.unfeed(99);
    n.answer(99);
    let none = Ack {
        status: AckStatus::Ok,
        copies: 1,
        nodes: vec![],
        crc: 0,
    };
    n.ack(99, 0, none);
    n.fed(99, Ok(Got::Same(None)));
    n.behind.push(99);
    n.catch_up();
    let run = n.run + 1;
    n.came(Back::Copied(run, Ok(1))).unwrap();
    n.came(Back::Copied(n.run, Err(anyhow::anyhow!("cut"))))
        .unwrap();
    let job = |to| Job {
        by: By::default(),
        held: 0,
        size: 0,
        of: n.run,
        room: None,
        who: Who::Client(to, vec![]),
        run: Box::new(|_, _| Ok(Got::Same(None))),
    };
    let (late, rotten) = (job((t, 8)), job((t, 9)));
    // a feed that reads nothing more: an answer for before it caught up
    n.subscribe(
        (t, 7),
        Subscribe {
            stream: "a".into(),
            cursor: vec![],
        },
    )
    .unwrap();
    let id = *n.feeds.keys().next().unwrap();
    n.fed(id, Ok(Got::Same(None)));
    n.catch_up();
    n.fed(id, Err(anyhow::anyhow!("late")));
    n.behind.push(id);
    n.catch_up();
    // an entry that reads again runs its job again
    n.damaged.push((late, Damaged(1, vec![]), n.now));
    until("the job is run again", || {
        n.turn().unwrap();
        n.damaged.is_empty()
    });
    // the files of a peer in the place of this node's: whoever waited for the old is told
    n.damaged.push((rotten, Damaged(1, vec![]), n.now));
    n.park(Some(1 << 40), Ask::Control(Control::Status), (t, 1));
    n.park(None, Ask::Control(Control::Status), (t, 2));
    n.again().unwrap();
    assert!(n.damaged.is_empty() && n.feeds.is_empty() && n.conns.is_empty());
    n.turn().unwrap();
    let mut end = vec![];
    let _ = to.s.read_to_end(&mut end);

    // a write whose stream a delete took meanwhile
    let b = batch(&log("gone", "w", 1), 0, 1, 0);
    n.inflight += op::OP_HEAD + b.len();
    n.done(crate::core::Answer {
        req: Req::Append {
            frame: 99,
            at: 0,
            copies: 1,
            batch: b,
        },
        idx: 1,
        ident: 0,
        done: Some(Done::Taken),
    });
    // a segment's files that are being made, as a copy comes in the place of all
    n.sealing = Some(std::thread::spawn(|| ()));
    n.again().unwrap();
    assert!(n.sealing.is_none());

    let interrupted = io::ErrorKind::Interrupted.into();
    assert!(goes_on(&interrupted) && !goes_on(&io::ErrorKind::WouldBlock.into()));
    assert!(!goes_on(&io::Error::other("no more files")));
    // a socket that the poll does not take
    let s = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut s = TcpStream::connect(s.local_addr().unwrap()).unwrap();
    n.poll
        .registry()
        .register(&mut s, Token(9), Interest::READABLE)
        .unwrap();
    let t = n.add(s, End::Http, None);
    assert!(!n.conns.contains_key(&t));
}

/// Why: a peer's files take the place of what a node had, and with them goes what it asked the leader
/// for its clients. One that is not told waits till its own time is up. (A delete does:
/// `a_node_that_starts_over_answers_a_delete_no_sooner_than_its_time_is_over`)
#[test]
fn a_write_that_waits_as_a_node_starts_over_has_no_known_outcome() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let now = n.mono;
    let req = Req::Commit((t, 7), 0);
    (n.core).submit(op::Kind::Commit, vec![], "x".into(), req, now);
    // (nor what waits for its full time at a node that is cut off)
    let req = Req::Commit((t, 8), 0);
    (n.core).submit(op::Kind::Claim, vec![], "x".into(), req, now);
    n.again().unwrap();
    n.flush();
    let mut ids = [0; 2].map(|_| {
        let f = to.frame().unwrap();
        assert!(f.kind == Kind::Error, "{f:?}");
        assert!(String::from_utf8_lossy(&f.body).contains("may be done or not"));
        f.req_id
    });
    ids.sort_unstable();
    assert_eq!(ids, [7, 8]);
}

/// Why: a reopen (`Node::again`) drops the old core before opening the new one on the same
/// directory: the old holds its lock, which the new waits for, so one that outlived the reopen would
/// fail it. Nor is a second core opened in `dir/none` to take the old one's place meanwhile.
#[test]
fn a_reopen_drops_the_old_core_without_a_throwaway_one() {
    let (_dir, mut n, _to, _t) = lone(|_| {});
    let data_dir = n.cfg.data_dir.clone();
    // (a file where a throwaway core's directory would go: the reopen makes none)
    std::fs::write(data_dir.join("none"), b"not a directory").unwrap();
    n.again().unwrap();
    // (the node goes on serving on the same files, and the new core holds the directory's lock)
    n.turn().unwrap();
    assert!(
        crate::core::lock(&data_dir).is_err(),
        "the new core holds its directory"
    );
    assert!(!data_dir.join("none").is_dir());
}

/// Why: a leader puts no delete in the log whose asker was told that nobody knows. What it did before in the
/// turn, a disk that hangs say, may have taken longer than that one waited.
#[test]
fn a_round_goes_by_the_time_it_begins_at() {
    let (_dir, mut n, ..) = lone(|_| {});
    n.core.mono = 0;
    n.round().unwrap();
    assert!(n.core.mono > 0);
}

/// Why: a stream's class says for how long its events are kept, on every node and after a restart
/// too; and an owned stream's class takes no writer but its owner.
#[test]
fn a_class_s_streams_lose_what_is_past_its_age_and_take_no_other_writer() {
    let of = |json: &str| serde_json::from_str::<StreamConfig>(json).unwrap();
    let mut cell = Cell::new(3, |c| {
        c.streams = [
            ("a/*", of(r#"{"retention_ms": 1500}"#)),
            ("o/*", of(r#"{"owned": true}"#)),
        ]
        .map(|(k, s)| (k.to_string(), s))
        .into();
    });
    let mut to = cell.to(0);
    let (old, kept) = (
        batch(&log("a/s", "w", 1), 0, 2, 0),
        batch(&log("b", "w", 1), 0, 2, 0),
    );
    let begun = now();
    assert_eq!(to.store(3, &old), AckStatus::Ok);
    assert_eq!(to.store(3, &kept), AckStatus::Ok);
    let got = to.read(&all_of("a/s"));
    assert!(got == [old] || now() - begun > Duration::from_millis(1500));
    until("its age is past", || to.read(&all_of("a/s")).is_empty());
    assert!(now() - begun >= Duration::from_millis(1400));
    let theirs = batch(&log("o/s", "w", 1), 0, 1, 0);
    assert_eq!(to.append(1, &theirs).status, AckStatus::Rejected);
    cell.stop(1);
    cell.start(1);
    for n in 0..3 {
        let mut to = cell.to(n);
        until("it has the drop", || to.read(&all_of("a/s")).is_empty());
        until("it has the rest", || {
            to.read(&all_of("b")) == [kept.clone()]
        });
    }
}

/// Why: an extents class stores each event as what it adds to the events before it, so what retention takes
/// out of the middle of a stream cannot be read: a class of the kind is kept whole, till it is deleted
/// (docs/ARCHITECTURE.md, "Not built yet"), and every setting that would trim it is refused by name, not ignored.
#[test]
fn an_extents_class_is_kept_whole_and_what_would_trim_it_is_refused() {
    let of = |json: &str| serde_json::from_str::<StreamConfig>(json).unwrap();
    let mut c = NodeConfig::single(0, "d", "/nowhere".into(), "own".into());
    (c.target_copies, c.retention_ms) = (1, Some(50));
    c.streams.insert("x/*".into(), of(r#"{"extents": true}"#));
    check(&c).unwrap();
    assert_eq!(
        keeps(&c)["x/*"],
        Some((u64::MAX, None)),
        "all of it, for ever"
    );
    for (more, said) in [
        (
            r#"{"extents": true, "retention_ms": 7}"#,
            "streams.x/*.retention_ms",
        ),
        (
            r#"{"extents": true, "retention_bytes": 7}"#,
            "streams.x/*.retention_bytes",
        ),
        (r#"{"extents": true, "owned": true}"#, "streams.x/*.owned"),
    ] {
        let mut c = c.clone();
        c.streams.insert("x/*".into(), of(more));
        let e = check(&c).unwrap_err().to_string();
        assert!(e.contains(said) && e.contains("extents"), "{e}");
    }
    // (the node's cap would cut it, as it cuts any stream)
    let mut capped = c.clone();
    capped.retention_bytes = Some(1 << 20);
    let e = check(&capped).unwrap_err().to_string();
    assert!(
        e.contains("retention_bytes") && e.contains("extents"),
        "{e}"
    );
}

/// Why: an extents stream is kept past the node's age, and a batch whose events carry dedup keys is
/// refused: a key the broker took for one it had dropped would leave a hole in a chain that
/// later events name. (An event with an empty key is never deduplicated.)
#[test]
fn an_extents_stream_outlives_the_node_s_age_and_takes_no_dedup_key() {
    let of = |json: &str| serde_json::from_str::<StreamConfig>(json).unwrap();
    let cell = Cell::new(1, |c| {
        c.retention_ms = Some(1000);
        c.streams = [("x/*".to_string(), of(r#"{"extents": true}"#))].into();
    });
    let mut to = cell.to(0);
    let keyed = Batch::encode_keyed(&log("x/s", "w", 1), 0, &[(1, b"k", b"a")]).unwrap();
    assert_eq!(to.append(1, &keyed).status, AckStatus::Rejected);
    let (kept, other) = (
        batch(&log("x/s", "w", 1), 0, 2, 0),
        batch(&log("y", "w", 1), 0, 2, 0),
    );
    assert_eq!(to.store(1, &kept), AckStatus::Ok);
    assert_eq!(to.store(1, &other), AckStatus::Ok);
    // (the node's age, and a drop after it: what is not extents is gone)
    until("its age is past", || to.read(&all_of("y")).is_empty());
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(to.read(&all_of("x/s")), [kept]);
}

/// Why: an extents class set on a node that has trimmed other streams keeps what it is given from its first
/// write, across a restart, a snapshot and a node that lacks the class: kept whole is said by the append
/// that opens the stream, and no node's config takes it back. A stream that held batches before the class
/// was set is refused, not trimmed in the middle.
#[test]
fn a_class_set_on_a_running_node_keeps_its_new_streams_and_refuses_an_old_one() {
    let of = |json: &str| serde_json::from_str::<StreamConfig>(json).unwrap();
    let mut cell = Cell::new(1, |c| {
        c.retention_ms = Some(1000);
        c.streams = [("y/*".to_string(), of(r#"{"retention_ms": 1000}"#))].into();
    });
    let mut to = cell.to(0);
    let old = batch(&log("x/old", "w", 1), 0, 1, 0);
    assert_eq!(to.store(1, &old), AckStatus::Ok);
    until("a drop is logged", || to.read(&all_of("y/s")).is_empty());
    drop(to);
    cell.stop(0);
    cell.cfgs[0]
        .streams
        .insert("x/*".into(), of(r#"{"extents": true}"#));
    cell.start(0);
    let mut to = cell.to(0);
    let kept = batch(&log("x/s", "w", 1), 0, 2, 0);
    assert_eq!(to.store(1, &kept), AckStatus::Ok);
    // (what held batches before: refused, with why)
    let more = batch(&log("x/old", "w", 1), 1, 1, 0);
    let a = to.append(1, &more);
    assert_eq!(a.status, AckStatus::Rejected);
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(to.read(&all_of("x/s")), std::slice::from_ref(&kept));
    // (and a node that is told no more of the class, after a restart, takes none of it back)
    drop(to);
    cell.stop(0);
    cell.cfgs[0].streams.remove("x/*");
    cell.start(0);
    let mut to = cell.to(0);
    let next = batch(&log("x/s", "w", 1), 2, 1, 0);
    assert_eq!(to.store(1, &next), AckStatus::Ok);
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(to.read(&all_of("x/s")), [kept, next]);
}

/// Why: what a gap holds back is counted for a feed over all its streams, and one past the bound
/// is told so and ended, not left to wait without end; one that opens after it is not.
#[test]
fn a_feed_with_too_much_behind_gaps_is_ended() {
    let cell = Cell::new(1, |c| c.max_held_batches_per_feed = 3);
    let (mut to, mut w) = (cell.to(0), cell.to(0));
    let b = |s: &str, i| batch(&log(s, "w", 1), i, 1, 0);
    w.late(1, &b("a", 5));
    assert_eq!(w.store(1, &b("c", 0)), AckStatus::Ok);
    let id = to.put(Kind::SubscribeMany, &[]).unwrap();
    assert_eq!(to.answer(id).unwrap().kind, Kind::Error);
    let ids = ["a", "b"].map(|s| to.subscribe(s, vec![]).unwrap());
    let add = SubscribeMany {
        add: vec!["a".into(), "b".into()],
        remove: vec![],
    };
    let mut many = cell.to(0);
    let add = serde_json::to_vec(&add).unwrap();
    let all = many.ask(Kind::SubscribeMany, &add).unwrap();
    assert_ne!(all.kind, Kind::Error);
    // (what was there before is not counted: 3 of `a`, and 1 of `b`)
    for (s, i) in [("a", 7), ("a", 9), ("a", 11), ("b", 5)] {
        w.late(1, &b(s, i));
    }
    let f = many.answer(all.req_id).unwrap();
    let why = String::from_utf8(f.body.to_vec()).unwrap();
    assert_eq!(f.kind, Kind::Error);
    assert!(why.contains("max_held_batches_per_feed (3)"), "{why}");
    // (a feed of one of them is still there, till it has too many too)
    assert_eq!(w.store(1, &b("b", 0)), AckStatus::Ok);
    assert_eq!(to.pushed(ids[1]), b("b", 0));
    w.late(1, &b("a", 13));
    assert_eq!(to.answer(ids[0]).unwrap().kind, Kind::Error);
    assert_eq!(w.store(1, &b("b", 1)), AckStatus::Ok);
    assert_eq!(to.pushed(ids[1]), b("b", 1));
}

/// Why: an acknowledged batch that waits at a gap is one that nobody reads, and retention ends its
/// log if the gap stays: five that were acknowledged were lost so. It has its ack when a reader has
/// it, and so has one that is sent again while it waits: `Duplicate` would say that it is safe.
/// (Rules `at_shown`, `again_too` of `CellHole`.)
#[test]
fn a_batch_behind_a_gap_is_acknowledged_once_it_is_read() {
    let cell = Cell::new(3, |c| c.rpc_timeout_ms = 60_000);
    let b = |i| batch(&log("a", "w", 1), i, 1, 0);
    let mut to = [cell.to(0), cell.to(1)];
    let late = |to: &mut To, i| to.late(3, &b(i));
    // (a frame of no others waits as one)
    let two = encode_append_many(&[encode_append(3, &b(7)), encode_append(3, &b(8))]);
    let mut ids = vec![];
    for to in &mut to {
        ids.push([
            late(to, 5),
            late(to, 6),
            late(to, 7),
            to.put(Kind::AppendMany, &two).unwrap(),
        ]);
        // (what came by this node is in the log, and applied)
        assert_eq!(
            to.store(3, &batch(&log("c", "w", 1), 0, 1, 0)),
            if ids.len() == 1 {
                AckStatus::Ok
            } else {
                AckStatus::Duplicate
            }
        );
    }
    for i in 0..4 {
        assert_eq!(to[0].store(3, &b(i)), AckStatus::Ok);
    }
    assert_eq!(to[1].store(3, &b(3)), AckStatus::Duplicate);
    assert!(to.iter().all(|t| t.early.is_empty()), "nobody reads them");
    assert_eq!(to[1].store(3, &b(4)), AckStatus::Ok);
    for (to, ids) in to.iter_mut().zip(ids) {
        for id in ids {
            let f = to.answer(id).unwrap();
            let acks = match f.kind {
                Kind::Ack if id == ids[3] => decode_acks(f.body, 2).unwrap(),
                _ => vec![parse_frame_ack(&f).unwrap()],
            };
            assert_eq!(acks[0].status, AckStatus::Ok);
            assert_eq!(acks[0].copies, 3);
        }
        assert_eq!(to.read(&all_of("a")), (0..9).map(b).collect::<Vec<_>>());
    }
}

/// Why: a frame has one answer, and a client that waits for it does not send again what of it was not
/// taken: the very batch, it may be, that the others wait for. Nor is a client left with no word for
/// as long as a gap stays.
#[test]
fn what_waits_at_a_gap_holds_up_no_word_of_what_was_not_taken() {
    let b = |s: &str, i| encode_append(1, &batch(&log(s, "w", 1), i, 1, 0));
    let say = |to: &mut To, of: &[Bytes]| {
        let f = to.ask(Kind::AppendMany, &encode_append_many(of)).unwrap();
        let acks = decode_acks(f.body, of.len()).unwrap();
        acks.iter().map(|a| a.status).collect::<Vec<_>>()
    };
    use AckStatus::*;
    let cell = Cell::new(1, |c| c.rpc_timeout_ms = 60_000);
    let mut to = cell.to(0);
    let t = now();
    assert_eq!(say(&mut to, &[b("a", 1), b("__a", 0)]), [Unknown, Rejected]);
    // (nor of another's, whom a client has in the same frame: a gateway has every tenant in one)
    let mixed = [b("a", 1), b("b", 0), b("c", 0)];
    assert_eq!(say(&mut to, &mixed), [Unknown, Ok, Ok]);
    let filled = say(&mut to, &[b("a", 1), b("a", 0)]);
    assert!(matches!(filled[..], [Ok | Duplicate, Ok]), "{filled:?}");
    assert!(now() - t < Duration::from_secs(30));
    let cell = Cell::new(1, |c| c.rpc_timeout_ms = 300);
    assert_eq!(say(&mut cell.to(0), &[b("a", 1)]), [Unknown]);
}

/// Why: those that wait are given up only once nothing else of their frame is waited for. Given up
/// sooner, a writer whose gap fills meanwhile is told `Unknown` of a batch that readers see.
#[test]
fn what_waits_at_a_gap_waits_as_long_as_another_of_its_frame() {
    let mut cell = Cell::new(3, |c| c.rpc_timeout_ms = 4_000);
    let l = leader(&cell, &[0, 1, 2]);
    let mut to = cell.to(l);
    let b = |s: &str, i| batch(&log(s, "w", 1), i, 1, 0);
    assert_eq!(to.store(3, &b("d", 0)), AckStatus::Ok);
    // (so that one is short of its copies for as long as it may be)
    cell.stop((l + 1) % 3);
    let of = [
        (1, b("__a", 0)),
        (1, b("a", 1)),
        (1, b("b", 1)),
        (3, b("c", 0)),
    ];
    let of = of.map(|(copies, b)| encode_append(copies, &b));
    let id = to.put(Kind::AppendMany, &encode_append_many(&of)).unwrap();
    // one gap filled and answered before the other
    for s in ["a", "b"] {
        assert_eq!(to.append(1, &b(s, 0)).status, AckStatus::Ok);
    }
    let acks = decode_acks(to.answer(id).unwrap().body, 4).unwrap();
    use AckStatus::*;
    let says: Vec<_> = acks.iter().map(|a| a.status).collect();
    assert_eq!(says, [Rejected, Ok, Ok, Unknown]);
}

/// Why: a client sends one that waits again and again, to every node. If each were written to the
/// log, a gap would fill it, and bring on the drop that ends the waiting. Nor is a writer told that
/// it is lost, in a cell that was made again with it: it shows as its gap is filled.
#[test]
fn one_that_waits_is_sent_again_and_not_stored_again() {
    let (_dir, mut n, mut to, _t) = lone(|c| c.rpc_timeout_ms = 60_000);
    let b = |i| batch(&log("a", "w", 1), i, 1, 0);
    let mut ids = vec![to.late(1, &b(1))];
    until("it waits", || {
        n.turn().unwrap();
        n.pend.len() == 1
    });
    let last = n.core.last();
    n.core.table.left.again = 5;
    // (another at its place is no retry of it)
    let other = to.late(1, &batch(&log("a", "w", 1), 1, 1, 9));
    ids.extend([to.late(1, &b(1)), to.late(1, &b(1))]);
    until("they wait too", || {
        n.turn().unwrap();
        n.pend.len() == 3 && n.frames.len() == 3
    });
    assert_eq!(n.core.last(), last + 1);
    ids.push(to.late(1, &b(0)));
    until("all are answered", || {
        n.turn().unwrap();
        n.pend.is_empty() && n.frames.is_empty()
    });
    let mut says = |id| parse_frame_ack(&to.answer(id).unwrap()).unwrap().status;
    assert_ne!(says(other), AckStatus::Ok);
    for id in ids {
        assert_eq!(says(id), AckStatus::Ok);
    }
}

/// Why: `Rejected` has a writer give up its epoch, and all that it has on its way. A node answers one that
/// was sent again from the table as it is by then: a drop may have come right after, and what waited at
/// the gap is forgotten. It is to be sent again, as nobody has it.
#[test]
fn one_that_was_forgotten_as_it_came_again_is_not_refused() {
    let (_dir, mut n, mut to, t) = lone(|c| c.rpc_timeout_ms = 60_000);
    let b = |i| batch(&log("a", "w", 1), i, 2, 0);
    let first = to.late(1, &b(4));
    until("it waits", || {
        n.turn().unwrap();
        n.pend.len() == 1
    });
    forget(&mut n);
    n.turn().unwrap();
    assert_eq!(
        parse_frame_ack(&to.answer(first).unwrap()).unwrap().status,
        AckStatus::Unknown
    );
    let none = Ack {
        status: AckStatus::Rejected,
        copies: 0,
        nodes: vec![],
        crc: 0,
    };
    // (one that lies over it, too)
    for i in [4, 3, 0] {
        let id = 900 + i;
        let since = n.now;
        let f = crate::serve::Frame1 {
            to: (t, id),
            many: false,
            left: 1,
            acks: vec![none.clone()],
            payer: Payer::Cell,
            sizes: vec![0],
            since,
            waits: 0,
        };
        n.frames.insert(id, f);
        n.inflight += op::OP_HEAD + b(i).len();
        let req = Req::Append {
            frame: id,
            at: 0,
            copies: 1,
            batch: b(i),
        };
        n.done(crate::core::Answer {
            req,
            idx: 1,
            ident: crate::op::ident(&b(i)),
            done: Some(Done::Taken),
        });
        n.turn().unwrap();
        let f = parse_frame_ack(&to.answer(id).unwrap()).unwrap();
        assert_eq!(f.status, AckStatus::Unknown, "{i}");
    }
}

/// Why: what waits is known by its number. Forgotten, its place may go to other bytes, of a writer that
/// starts again in its old epoch: the first is not to hear `Ok` because those are read.
#[test]
fn one_whose_place_another_took_is_not_acknowledged() {
    let (_dir, mut n, mut to, _t) = lone(|c| c.rpc_timeout_ms = 60_000);
    let b = |i, salt| batch(&log("a", "w", 1), i, 1, salt);
    let was = to.late(1, &b(1, 0));
    until("it waits", || {
        n.turn().unwrap();
        n.pend.len() == 1
    });
    forget(&mut n);
    // (all in one turn: nobody looked at the first meanwhile)
    let held = std::mem::take(&mut n.pend);
    let ids = [to.late(1, &b(1, 9)), to.late(1, &b(0, 0))];
    until("the others are stored", || {
        n.turn().unwrap();
        n.core.table.get("a").is_some_and(|s| s.logs[0].next == 2)
    });
    n.pend.extend(held);
    until("all are answered", || {
        n.turn().unwrap();
        n.pend.is_empty() && n.frames.is_empty()
    });
    let mut says = |id| parse_frame_ack(&to.answer(id).unwrap()).unwrap().status;
    assert_eq!(says(was), AckStatus::Unknown);
    assert_eq!(ids.map(says), [AckStatus::Ok; 2]);
}

/// A drop that takes all there is so far.
fn forget(n: &mut Node) {
    n.core.table.left.oldest = n.core.applied + 1;
    n.core.table.forget();
}

/// Why: what a connection's feeds name is bounded, and once it names a stream no more, nothing is
/// left of one that nobody wrote.
#[test]
fn a_connection_s_feeds_name_so_many_and_leave_no_row() {
    let mut cell = Cell::new(1, |_| {});
    let rows = |c: &Cell| c.metric(0, "leader0_streams");
    let change = |to: &mut To, id: Option<u64>, add: Vec<String>, remove: Vec<String>| {
        let c = serde_json::to_vec(&SubscribeMany { add, remove }).unwrap();
        to.id = id.map_or(to.id, |id| id - 1);
        let f = to.ask(Kind::SubscribeMany, &c).unwrap();
        let r = match f.kind {
            Kind::Error => Err(String::from_utf8(f.body.to_vec()).unwrap()),
            _ => Ok(serde_json::from_slice::<FeedChanged>(&f.body).unwrap()),
        };
        (f.req_id, r)
    };
    let of = |r: std::ops::Range<usize>| r.map(|i| format!("n{i}")).collect::<Vec<_>>();
    let mut to = cell.to(0);
    let (id, r) = change(&mut to, None, of(0..3), vec![]);
    assert_eq!((r.unwrap().added.len(), rows(&cell)), (3, 3));
    // (the row is there for the stream, once it is written)
    let mut w = cell.to(0);
    let one = batch(&log("n1", "w", 1), 0, 1, 0);
    assert_eq!(w.store(1, &one), AckStatus::Ok);
    assert_eq!(to.pushed(id), one);
    let (_, r) = change(&mut to, Some(id), vec![], of(0..5));
    assert_eq!((r.unwrap().removed.len(), rows(&cell)), (5, 1));
    // (another's in the place of one that went)
    let (id, r) = change(&mut to, None, of(5..7), vec![]);
    assert_eq!((r.unwrap().added.len(), rows(&cell)), (2, 3));
    for i in [6, 1, 5] {
        let b = batch(&log(&format!("n{i}"), "x", 1), 0, 1, 0);
        assert_eq!(w.store(1, &b), AckStatus::Ok);
        if i > 1 {
            assert_eq!(to.pushed(id), b);
        }
    }
    // as many as there may be: two are there, a feed's own cursor counts, and none is taken twice
    let logs = |n: u64| (0..n).map(|e| ("w".to_string(), e, 1)).collect::<Vec<_>>();
    let sub = to.subscribe("n1", logs(4096)).unwrap();
    let (_, r) = change(&mut to, Some(id), of(9..10), vec![]);
    assert_eq!((r.unwrap().added.len(), rows(&cell)), (1, 4));
    let (_, r) = change(&mut to, Some(id), of(0..NAMES_PER_CONN + 1), vec![]);
    assert!(r.unwrap_err().contains("a request names"));
    // (that ended the feed, as its client takes it. And millions of names are not even looked at)
    assert_eq!(rows(&cell), 3);
    let (_, r) = change(&mut to, Some(id), vec![String::new(); 4 << 20], vec![]);
    assert!(r.unwrap_err().contains("a request names"));
    // (they are counted before the request is parsed: what follows them is never read)
    let mut many = br#"{"add":["#.to_vec();
    many.extend(br#""","#.repeat(NAMES_PER_CONN + 3));
    to.id = id - 1;
    let f = to.ask(Kind::SubscribeMany, &many).unwrap();
    let why = String::from_utf8_lossy(&f.body);
    assert!(why.contains("a request names"), "{:?} {why}", f.kind);
    let (_, r) = change(&mut to, Some(id), of(0..NAMES_PER_CONN), vec![]);
    let r = r.unwrap();
    assert_eq!(r.added.len(), NAMES_PER_CONN - 4097);
    assert!(r.refused[0].1.contains("a connection's feeds name"));
    let again = to.subscribe("n1", vec![]).unwrap();
    assert_eq!(to.answer(again).unwrap().kind, Kind::Error);
    let (_, r) = change(&mut to, Some(id), of(0..1), of(1..2));
    assert_eq!(r.unwrap().added.len(), 1);
    let (_, r) = change(&mut to, Some(id), of(1..3), vec![]);
    assert_eq!(r.unwrap().added.len(), 2);
    let _ = sub;
    drop(to);
    until("nothing is left of what was asked for", || rows(&cell) == 3);

    // (feeds with cursors: 16 of 4,096 names each and no more)
    let mut to = cell.to(0);
    for _ in 0..16 {
        to.subscribe("n1", logs(4095)).unwrap();
    }
    let sub = to.subscribe("n1", logs(4095)).unwrap();
    assert_eq!(to.answer(sub).unwrap().kind, Kind::Error);
    assert!(to.early.is_empty());
    // what a feed has let go of counts for nothing
    let mut to = cell.to(0);
    let (id, _) = change(&mut to, None, of(0..2000), vec![]);
    change(&mut to, Some(id), vec![], of(0..2000)).1.unwrap();
    to.subscribe("n1", vec![]).unwrap();
    change(&mut to, None, vec![], vec![]).1.unwrap();
    assert!(to.early.is_empty());

    // a cursor of more logs than today's node takes is none, wherever it is
    let mut to = cell.to(0);
    let sub = to.subscribe("n1", logs(4097)).unwrap();
    assert_eq!(to.answer(sub).unwrap().kind, Kind::Error);
    for (n, want) in [(4096, Kind::Batches), (4097, Kind::Error)] {
        let c = Control::ReadCursor {
            stream: "n1".into(),
            cursor: logs(n),
            max_bytes: 1,
            times: false,
        };
        let f = to.ask(Kind::Control, &serde_json::to_vec(&c).unwrap());
        assert_eq!(f.unwrap().kind, want);
    }
    cell.stop(0);
}

/// Why: a tenant's rate is its own whichever nodes it writes to, so one of them counts; past it an
/// append waits, and past the longest wait it is refused before it is stored, to be sent again.
/// Nobody else waits for it.
#[test]
fn a_token_s_rate_is_one_for_the_cell() {
    let mut cell = Cell::new(3, |c| c.tokens[0].append_bytes_per_s = Some(20_000));
    let l = leader(&cell, &[0, 1, 2]);
    let at = |c: &Cell, n: usize| To::new(c.cfgs[n].listen_tcp.unwrap(), "scoped");
    let mut both = [at(&cell, l), at(&cell, (l + 1) % 3)];
    let mut own = cell.to(l);
    let begun = now();
    let (mut sent, mut over) = ([0; 2], 0);
    // (a burst of a second's, and then 3 s of the rate)
    while sent[0] + sent[1] < 80 {
        for (i, to) in both.iter_mut().enumerate() {
            let b = big(&log("a", ["w", "v"][i], 1), sent[i], 950);
            match to.append(1, &b).status {
                AckStatus::Unknown => over += 1,
                s => {
                    assert!(matches!(s, AckStatus::Ok | AckStatus::Duplicate), "{s:?}");
                    sent[i] += 1;
                }
            }
        }
    }
    let took = now() - begun;
    assert!(
        took > Duration::from_millis(2500),
        "over its rate: {took:?}"
    );
    assert!(took < Duration::from_secs(8), "held for longer: {took:?}");
    let t = now();
    assert_eq!(
        own.store(1, &big(&log("b", "w", 1), 0, 400_000)),
        AckStatus::Ok
    );
    assert!(now() - t < Duration::from_millis(900));
    // one append of more than the wait allows, at once with others (each in a log of its own: one that
    // is let in after a refused one would wait for that)
    let ids: Vec<u64> = (0..60)
        .map(|i| {
            let b = big(&log("a", &format!("many{i}"), 1), 0, 950);
            both[1].put(Kind::Append, &encode_append(1, &b)).unwrap()
        })
        .collect();
    // (a refusal comes before the answer of one that waits)
    for _ in ids {
        let a = parse_frame_ack(&both[1].frame().unwrap()).unwrap();
        if a.status == AckStatus::Unknown {
            assert_eq!(a.copies, 0, "refused before it is stored");
            over += 1;
        }
    }
    let of = |c: &Cell, n, what: &str, of: &str| {
        c.metric(n, &format!("leader0_token_{what}_total{{token=\"{of}\"}}"))
    };
    let sum = |what| {
        [0, 1, 2]
            .map(|n| of(&cell, n, what, "a"))
            .iter()
            .sum::<u64>()
    };
    assert!(over > 0);
    assert_eq!(sum("over_rate"), over);
    assert!(sum("rate_wait_microseconds") > 100_000);
    assert_eq!(of(&cell, l, "over_rate", "*"), 0);
    // the leader gone, the next one counts
    cell.stop(l);
    let b = big(&log("a", "after", 1), 0, 950);
    assert_eq!(both[1].store(1, &b), AckStatus::Ok);
}

/// Why: the usage meter bills by it: what a prefix's streams hold, without a deleted one, and the
/// same on every node.
#[test]
fn every_node_says_what_a_prefix_stores() {
    let cell = Cell::new(3, |_| {});
    let mut to = cell.to(0);
    let mut bytes = 0;
    for (s, n) in [("a/1", 3), ("a/2", 2), ("b", 4)] {
        for i in 0..n {
            let b = batch(&log(s, "w", 1), i, 1, 0);
            bytes += if s == "b" { 0 } else { b.len() as u64 };
            assert_eq!(to.store(3, &b), AckStatus::Ok);
        }
    }
    // (one behind a gap is held, and paid for)
    for s in ["a/2", "a/3"] {
        let held = batch(&log(s, "w", 1), 5, 1, 0);
        to.late(3, &held);
        bytes += held.len() as u64;
    }
    assert_eq!(
        to.store(3, &batch(&log("b", "w", 1), 4, 1, 0)),
        AckStatus::Ok
    );
    let says = |to: &mut To| match to.tell(&Control::Stored {
        prefix: "a/".into(),
    }) {
        Ok(ControlResp::Stored { streams, bytes }) => (streams, bytes),
        x => panic!("{x:?}"),
    };
    for n in 0..3 {
        let mut to = cell.to(n);
        until("it has them", || says(&mut to) == (3, bytes));
    }
    to.tell(&Control::Delete {
        stream: "a/2".into(),
    })
    .unwrap();
    until("the deleted one is gone", || says(&mut to).0 == 2);
}

/// Why: a node with many streams looks through them a piece a turn, for its writes go on: all of
/// them are looked at, and each once.
#[test]
fn what_is_looked_through_in_pieces_is_looked_through_whole() {
    let (_dir, mut n, mut to, _) = lone(|c| {
        c.streams = [("c/*".to_string(), StreamConfig::default())].into();
    });
    until("it leads", || {
        n.turn().unwrap();
        n.core.leads()
    });
    let all = 2 * PIECE + 1;
    for i in 0..all {
        let b = batch(&log(&format!("s{i}"), "w", 1), 0, 2, 0);
        to.put(Kind::Append, &encode_append(1, &b)).unwrap();
    }
    until("it has them", || {
        n.turn().unwrap();
        n.core.table.streams.len() == all
    });
    // three positions in streams of one log each: a piece ends once it looked at so many rows
    for group in ["g1", "g2", "g3"] {
        let c = Control::Commit {
            missed: vec![],
            group: group.into(),
            stream: "s0".into(),
            cursor: vec![("w".into(), 1, 1)],
            generation: 1,
        };
        to.put(Kind::Control, &serde_json::to_vec(&c).unwrap())
            .unwrap();
    }
    until("it has them too", || {
        n.turn().unwrap();
        n.core.table.positions(None).count() == 3
    });
    let mut lags = Lags::new(&n.cfg);
    let ms = n.core.table.left.ms + 2500;
    assert!(!lags.step(&n.core.table, &n.cfg, ms, 6));
    assert_eq!(lags.groups.len(), 2);
    assert!(lags.step(&n.core.table, &n.cfg, ms, 6));
    let of = |g| format!("{{group=\"{g}\",stream=\"s0\"}}");
    let got: Vec<_> = lags.groups.iter().map(|g| (g.0.clone(), g.1[0])).collect();
    assert_eq!(got, ["g1", "g2", "g3"].map(|g| (of(g), 1)));
    assert!(lags.groups.iter().all(|g| (2..60).contains(&g.1[1])));

    let c = Control::Stored { prefix: "s".into() };
    let id = to
        .put(Kind::Control, &serde_json::to_vec(&c).unwrap())
        .unwrap();
    until("it looks", || {
        n.turn().unwrap();
        !n.walks.is_empty()
    });
    // (asked before it is to stop: it does not go without having answered)
    n.leave();
    assert!(!n.left());
    let mut turns = 1;
    while !n.walks.is_empty() {
        n.turn().unwrap();
        turns += 1;
    }
    assert_eq!(turns, 3);
    let answer = std::thread::spawn(move || to.answer(id).unwrap());
    until("it answers", || {
        n.turn().unwrap();
        answer.is_finished()
    });
    match serde_json::from_slice(&answer.join().unwrap().body).unwrap() {
        ControlResp::Stored { streams, .. } => assert_eq!(streams, all as u64),
        x => panic!("{x:?}"),
    }
}

/// A connection of `n`'s that is `end`'s, and its other end.
fn with_end(n: &mut Node, end: End) -> (usize, Tcp) {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let s = Tcp::connect(l.local_addr().unwrap()).unwrap();
    s.set_nonblocking(true).unwrap();
    let t = n.add(TcpStream::from_std(s), end, None);
    (t, l.accept().unwrap().0)
}

/// Why: a scrape looks through the whole table, so who asks again on the same connection before it
/// is answered must not have it looked through again.
#[test]
fn a_connection_has_one_scrape() {
    let (_dir, mut n, ..) = lone(|_| {});
    let (t, mut s) = with_end(&mut n, End::Http);
    s.write_all(b"GET /metrics HTTP/1.1\r\n\r\n").unwrap();
    let mut b = [0; 99];
    until("it came", || {
        let w = &mut n.conns.get_mut(&t).unwrap().wire;
        w.came(false);
        w.fill(&mut b, TURN).unwrap() && !w.text().is_empty()
    });
    n.http(t);
    n.http(t);
    assert_eq!(n.walks.len(), 1);
}

/// Why: a node that is away is dialled ten times a second, and its operator is told once a minute.
#[test]
fn why_a_node_is_not_reached_is_said_once_a_minute() {
    let (_dir, mut n, ..) = lone(|_| {});
    let first = n.now;
    for (secs, said) in [(0, 0), (30, 0), (60, 0), (61, 61), (90, 61)] {
        n.now = first + Duration::from_secs(secs);
        n.unlinked(1, "refused");
        assert_eq!(n.why[&1], first + Duration::from_secs(said), "{secs}");
    }
}

/// Why: two nodes that both count a token's rate give it twice. One that leads no more says nothing,
/// and the node that asked finds the one that does.
#[test]
fn a_node_that_does_not_lead_counts_no_other_s_appends() {
    let (_dir, mut n, ..) = lone(|c| {
        c.peers = vec![PeerConfig {
            group: None,
            id: 1,
            domain: "e".into(),
            addr: "tcp://127.0.0.1:1".into(),
        }];
    });
    let (_, mut s) = with_end(&mut n, End::Peer(1));
    let q = Peer::Rate(crate::peer::Rate {
        tag: 1,
        key: "k".into(),
        rate: 9,
        bytes: 9,
    });
    let body = q.encode().concat();
    let mut b = (body.len() as u32 + 9).to_le_bytes().to_vec();
    b.push(Kind::Raft as u8);
    b.extend([0; 8]);
    b.extend(body);
    s.write_all(&b).unwrap();
    // (and what no node sends, which ends the connection: it read all before it)
    s.write_all(&[255; 4]).unwrap();
    until("it read that", || {
        n.turn().unwrap();
        !n.conns.values().any(|c| matches!(c.end, End::Peer(_)))
    });
    assert!(!n.core.leads() && n.rates.is_empty());
}

/// Why: a handshake costs the loop a signature. Thousands of clients that come back at once must
/// not hold up the cell's writes till each has its own.
#[test]
fn few_handshakes_are_made_in_a_turn() {
    let (_dir, mut n, ..) = lone(|_| {});
    let dir = tempfile::tempdir().unwrap();
    let files = crate::tls::model::files(dir.path());
    let tls = Tls::open(&files).unwrap();
    let at = n.cfg.listen_tcp.unwrap();
    n.tls = Some(Arc::new(Tls::open(&files).unwrap()));
    let mut all: Vec<_> = (0..3 * SHAKES)
        .map(|_| {
            let mut s = Tcp::connect(at).unwrap();
            let mut t = tls.dials(&format!("tls://{at}")).unwrap();
            t.write_tls(&mut s).unwrap();
            (t, s)
        })
        .collect();
    until("they are here", || {
        n.accept(false);
        n.conns.len() > all.len()
    });
    std::thread::sleep(Duration::from_millis(100));
    let shook = |n: &Node| n.conns.values().filter(|c| c.wire.owes()).count();
    for turn in 1..=3 {
        n.ready = n.conns.keys().copied().collect();
        // (those that have their answer are not read again)
        let had: Vec<_> = (n.conns.iter().filter(|c| c.1.wire.owes()))
            .map(|c| *c.0)
            .collect();
        n.ready.retain(|t| !had.contains(t));
        n.read().unwrap();
        assert_eq!(shook(&n), turn * SHAKES);
    }
    // (what is left of them costs little, and has no turn to wait for: they have 5 s)
    until("they go on", || {
        n.conns
            .keys()
            .copied()
            .collect::<Vec<_>>()
            .into_iter()
            .for_each(|t| n.dirt(t));
        n.turn().unwrap();
        n.conns.values().all(|c| !c.wire.owes())
    });
    for s in &mut all {
        s.0.complete_io(&mut s.1).unwrap();
    }
    std::thread::sleep(Duration::from_millis(100));
    n.conns.values_mut().for_each(|c| c.wire.came(false));
    n.ready = n.conns.keys().copied().collect();
    n.read().unwrap();
    assert!(n.conns.values().all(|c| !c.wire.shaking()));
}

/// Why: a tenant has a stream a session, and no node's config names it. Its readers are one series,
/// but for a stream that the config names, or the page grows for as long as the cell runs.
#[test]
fn a_tenant_s_positions_are_one_series() {
    crate::edition::model::of_the_tests();
    let cell = Cell::new(1, |c| {
        c.streams = ["t/own", "t/b*"]
            .map(|s| (s.to_string(), StreamConfig::default()))
            .into()
    });
    let mut to = cell.to(0);
    assert_eq!(name_it(&mut to, &format!("keep:t:{}", u64::MAX)), None);
    for s in ["t/1", "t/2", "t/b1", "t/own", "u/1"] {
        assert_eq!(to.store(1, &batch(&log(s, "w", 1), 0, 3, 0)), AckStatus::Ok);
        for g in ["g", "h"] {
            let c = Control::Commit {
                missed: vec![],
                group: g.into(),
                stream: s.into(),
                cursor: vec![("w".into(), 1, 2)],
                generation: 1,
            };
            to.tell(&c).unwrap();
        }
    }
    let page = cell.page(0, "/metrics");
    let all = page.lines().filter(|l| l.starts_with("leader0_class_"));
    let all: Vec<_> = all.collect();
    let want = [
        "leader0_class_positions{stream=\"t/*\"} 4",
        "leader0_class_positions{stream=\"t/b*\"} 2",
        "leader0_class_lag_events{stream=\"t/*\"} 4",
        "leader0_class_lag_events{stream=\"t/b*\"} 2",
    ];
    assert_eq!(all, want);
    let of = page.lines().filter(|l| l.starts_with("leader0_group_lag"));
    let of: Vec<_> = of.map(|l| l.split("stream=").last().unwrap()).collect();
    assert_eq!(of, ["\"t/own\"} 1", "\"u/1\"} 1"].repeat(2));
}

/// Why: a key that commits under one new name after another fills the memory of each node.
#[test]
fn a_reader_group_too_many_is_refused_by_name_and_the_others_go_on() {
    crate::edition::model::of_the_tests();
    let cell = Cell::new(1, |_| ());
    let mut to = cell.to(0);
    assert_eq!(name_it(&mut to, "most:t:2"), None);
    let commit = |to: &mut To, group: &str, stream: &str| {
        let c = Control::Commit {
            missed: vec![],
            group: group.into(),
            stream: stream.into(),
            cursor: vec![],
            generation: 1,
        };
        to.tell(&c)
    };
    for (g, s) in [("a", "t/1"), ("b", "t/2"), ("a", "t/2"), ("c", "u/1")] {
        commit(&mut to, g, s).unwrap();
    }
    let e = commit(&mut to, "c", "t/1").unwrap_err();
    assert!(e.contains("holds 2 of 2 reader groups"), "{e}");
    commit(&mut to, "b", "t/1").unwrap();
}

/// Why: an operator sees from these how far readers are behind, and a class of a million sessions
/// must not be a million series; and who holds an owned stream, from each node.
#[test]
fn positions_are_counted_by_class_and_an_owned_stream_s_owner_is_told() {
    let cell = Cell::new(1, |c| {
        c.streams = [("a/*".to_string(), StreamConfig::default())].into()
    });
    let mut to = cell.to(0);
    for (s, seen) in [("a/1", 1), ("a/2", 3), ("b\"", 2)] {
        assert_eq!(to.store(1, &batch(&log(s, "w", 1), 0, 3, 0)), AckStatus::Ok);
        let c = Control::Commit {
            missed: vec![],
            group: "g".into(),
            stream: s.into(),
            cursor: vec![("w".into(), 1, seen)],
            generation: 1,
        };
        to.tell(&c).unwrap();
    }
    assert_eq!(cell.metric(0, "leader0_class_positions{stream=\"a/*\"}"), 2);
    assert_eq!(
        cell.metric(0, "leader0_class_lag_events{stream=\"a/*\"}"),
        2
    );
    let of = "{group=\"g\",stream=\"b\\\"\"}";
    assert_eq!(cell.metric(0, &format!("leader0_group_lag_events{of}")), 1);
    assert!(cell.metric(0, &format!("leader0_group_commit_age_seconds{of}")) < 20);
    let page = cell.page(0, "/metrics");
    let types: Vec<_> = page.lines().filter(|l| l.starts_with("# TYPE")).collect();
    let once: std::collections::BTreeSet<_> = types.iter().collect();
    assert_eq!(types.len(), once.len(), "a series' type is said once");

    let (stream, epoch) = ("own".to_string(), 3);
    let claim = OwnerReq::Claim {
        stream: stream.clone(),
        epoch,
    };
    to.own(&claim, &[]).unwrap();
    let r = OwnerReq::Append {
        stream: stream.clone(),
        epoch,
        expect: None,
        ckpt: false,
        told: false,
    };
    let e = Batch::encode(&log("own", OWNER, 3), 0, &[(0, b"x"), (0, b"y")]).unwrap();
    let (got, _) = to.own(&r, &e).unwrap();
    assert!(!matches!(got, OwnerResp::Refused { .. }), "{got:?}");
    let owned = |to: &mut To, stream: &str| match to.tell(&Control::Owned {
        stream: stream.into(),
    }) {
        Ok(ControlResp::Copy {
            fence, log, held, ..
        }) => (fence, log, held),
        x => panic!("{x:?}"),
    };
    assert_eq!(owned(&mut to, "own"), (3, vec![(3, 0)], 2));
    assert_eq!(owned(&mut to, "none"), (0, vec![], 0));
}

/// Why: an owner's newest checkpoint and what came after it are all there is of its state: they stay
/// though they are more than the log may have, and the node says so and goes on.
#[test]
fn what_an_owner_s_checkpoint_pins_stays_past_the_cap() {
    let cell = Cell::new(1, |c| {
        c.retention_bytes = Some(4 << 20);
        let s = serde_json::from_str(r#"{"owned": true, "retention_bytes": 1000}"#).unwrap();
        c.streams = [("own".to_string(), s)].into();
    });
    let mut to = cell.to(0);
    let (stream, epoch) = ("own".to_string(), 1);
    let claim = OwnerReq::Claim {
        stream: stream.clone(),
        epoch,
    };
    to.own(&claim, &[]).unwrap();
    let of = log("own", OWNER, epoch);
    let oldest = || cell.metric(0, "leader0_retention_oldest_entry");
    // (the second takes entries while what is kept is past the cap)
    for (from, to_go) in [(0, 30), (40, 60)] {
        for i in from..from + 40 {
            let r = OwnerReq::Append {
                stream: stream.clone(),
                epoch,
                expect: None,
                ckpt: i == 0,
                told: false,
            };
            let (got, _) = to.own(&r, &big(&of, i, 300_000)).unwrap();
            assert!(matches!(got, OwnerResp::Stored { .. }), "{got:?}");
        }
        until("the log let go of most", || oldest() > to_go);
    }
    let ids = [0, 79].map(|first_seq| BatchId {
        log: of.clone(),
        first_seq,
    });
    assert_eq!(to.read(&Control::Fetch { ids: ids.into() }).len(), 2);
}

/// A connection from outside to `n`, as `end`, and its number.
fn joined(n: &mut Node, end: End) -> (Tcp, usize) {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let far = Tcp::connect(l.local_addr().unwrap()).unwrap();
    let near = l.accept().unwrap().0;
    near.set_nonblocking(true).unwrap();
    let t = n.add(TcpStream::from_std(near), end, None);
    (far, t)
}

/// Why: the same, of one that is gone before its answer is made, and one that TLS makes nothing of.
#[test]
fn the_loop_goes_on_past_a_connection_that_is_none() {
    let (_dir, mut n, _to, _) = lone(|_| {});
    n.page(99, "200 OK", "");
    n.end_feed((99, 1), "gone".into());
    // one that TLS makes nothing of
    n.tls = Some(crate::tls::model::broken().into());
    let at = n.cfg.listen_tcp.unwrap();
    let mut none = Tcp::connect(at).unwrap();
    none.set_nonblocking(true).unwrap();
    until("it is dropped", || {
        n.turn().unwrap();
        matches!(none.read(&mut [0]), Ok(0))
    });
}

/// Why: the loop goes on whatever one connection does: another's end, a peer that does not take
/// what it is sent, or a name that is no address.
#[test]
fn the_loop_goes_on_past_a_connection_that_does_not() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    n.ready.push(99);
    n.read().unwrap();
    // a peer without an address any more
    n.peers.insert(5, "tcp://nowhere".into());
    n.dial();
    assert_eq!(n.conns.len(), 1);
    // one whose queue is full is sent no more entries, and its state still
    let (_far, p) = joined(&mut n, End::Peer(5));
    n.links.insert(5, p);
    n.conns.get_mut(&p).unwrap().wire.queued = PEER_OUT + 1;
    n.tell(
        5,
        &Peer::Raft(Box::default(), 0, 0, crate::peer::Shows::default()),
    );
    assert_eq!(n.conns[&p].wire.queued, PEER_OUT + 1);
    n.tell(5, &Peer::Said(n.core.say()));
    assert!(n.conns[&p].wire.queued > PEER_OUT + 1);
    // a client is read once there is room for what it writes, and not before
    let c = serde_json::to_vec(&Control::Status).unwrap();
    n.inflight = 65 << 20;
    let id = to.put(Kind::Control, &c).unwrap();
    for _ in 0..20 {
        n.turn().unwrap();
    }
    assert_eq!(n.count.asked, [0, 0]);
    n.inflight = 0;
    until("it is answered", || {
        n.turn().unwrap();
        n.count.asked == [1, 0]
    });
    to.answer(id).unwrap();
    // a node that stops feeds nobody more
    let s = Subscribe {
        stream: "a".into(),
        cursor: vec![],
    };
    n.subscribe((t, 7), s).unwrap();
    assert_eq!(n.feeds.len(), 1);
    n.leave();
    n.leave();
    assert!(n.feeds.is_empty());
}

/// Why: once as much is in hand as is taken, a client is read as another's appends are answered. If that
/// is always the same one, the others wait for as long as it writes.
#[test]
fn a_client_is_read_though_another_always_has_more() {
    let (_dir, mut n, mut first, t) = lone(|_| {});
    let (mut second, u) = joined(&mut n, End::Client);
    assert!(t < u);
    let c = serde_json::to_vec(&Control::Status).unwrap();
    let mut b = (c.len() as u32 + 9).to_le_bytes().to_vec();
    b.push(Kind::Control as u8);
    b.extend([0; 8]);
    b.extend(c);
    second.write_all(&b).unwrap();
    second.set_nonblocking(true).unwrap();
    let log = LogId {
        stream: "a".into(),
        writer: "w".into(),
        epoch: 1,
    };
    // (both have come; then one is read a turn)
    std::thread::sleep(Duration::from_millis(50));
    for seq in 0..3 {
        let b = batch(&log, seq, 1, 0);
        first.put(Kind::Append, &encode_append(1, &b)).unwrap();
        // (one more, and it is full)
        n.inflight = 64 << 20;
        n.turn().unwrap();
        if second.read(&mut [0]).is_ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("it is not read");
}

/// Why: a node hears its peers between two rounds. One that puts all that waits in the log at once, or
/// applies all that is committed, is silent for as long as that takes, and one that leads is replaced.
#[test]
fn a_round_takes_a_part_of_much() {
    let (_dir, mut n, _to, t) = lone(|c| c.segment_size = 64 << 20);
    until("it leads", || {
        n.turn().unwrap();
        n.core.leads() && !n.core.due()
    });
    let (was, big) = (n.core.last(), vec![0; 900 << 10]);
    for i in 0..12 {
        let log = LogId {
            stream: format!("s{i}"),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, &big)]).unwrap();
        n.frame(t, Frame::new(Kind::Append, i, encode_append(1, &b)));
    }
    let mut last = was;
    // (or the disk has what a leader may have under way, and the rest waits)
    while n.core.due() || n.core.syncing() {
        n.round().unwrap();
        assert!(
            n.core.last() <= last + 4,
            "{} at once",
            n.core.last() - last
        );
        last = n.core.last();
    }
    assert_eq!(last, was + 12);
    // the same as it starts, and has all to apply
    let c = (*n.cfg).clone();
    drop(n);
    let mut n = Node::new(c, Shares::default(), Arc::new(|| None), None).unwrap();
    let mut applied = n.core.applied;
    until("it applied all", || {
        n.turn().unwrap();
        assert!(n.parts.0.iter().all(|p| !p.is_zero()), "{:?}", n.parts.0);
        let of = n.core.applied - applied;
        assert!(of <= 4 + was, "{of} at once");
        applied = n.core.applied;
        applied >= last
    });
}

/// Why: a cell that changes its leader under load gave no sign of why. The log says which part of the
/// loop kept a node from its peers, once a second, and only if that is long enough to be replaced for.
#[test]
fn the_log_says_what_kept_a_node_from_its_peers() {
    let (at, ms) = (now(), Duration::from_millis);
    let mut l = Longest::default();
    let none = Duration::ZERO;
    assert_eq!(l.turn(at, [none; 5]), None);
    assert_eq!(
        l.turn(at + ms(300), [ms(1), ms(30), none, ms(9), none]),
        None
    );
    // (one as long says nothing new)
    assert_eq!(l.turn(at + ms(600), [none, none, none, ms(40), none]), None);
    assert_eq!(
        l.turn(at + ms(1000), [none; 5]).unwrap(),
        "a turn of the loop took 40 ms: reads 1, round 30, answers 0, disk 9, rest 0"
    );
    assert_eq!(
        l.turn(at + ms(1900), [ms(39), none, none, none, none]),
        None
    );
    assert_eq!(l.turn(at + ms(2000), [none; 5]), None);
    assert_eq!(l.turn(at + ms(2100), [ms(50); 5]), None);
}

/// Why: a node whose files cannot be brought up to its peers' says so, once, and one that hears
/// that its cell went on without it ends.
#[test]
fn a_copy_that_does_not_fit_is_not_begun_and_a_cells_heir_ends_the_node() {
    let (tmp, mut n, _to, _) = lone(|_| {});
    let mut said = n.core.say();
    (said.id, said.whole) = (7, 1 << 50);
    n.core.peers.insert(5, said.clone());
    n.core.has(Some(1 << 40), u64::MAX, 0);
    for _ in 0..2 {
        n.out.copy = Some(5);
        n.round().unwrap();
        assert!(n.cramped && !n.copying);
    }
    n.core.peers.get_mut(&5).unwrap().whole = 1;
    n.out.copy = Some(5);
    n.round().unwrap();
    assert!(!n.cramped);
    // a copy for a peer that is there no more
    let (far, t) = joined(&mut n, End::Peer(5));
    drop(far);
    n.send_copy(t).unwrap();
    // nor for one that this node has none to give
    let (mut far, t) = joined(&mut n, End::Peer(5));
    let dir = std::mem::replace(&mut n.core_cfg.dir, tmp.path().join("nowhere"));
    n.send_copy(t).unwrap();
    let mut got = vec![];
    far.read_to_end(&mut got).unwrap();
    assert!(got.is_empty());
    n.core_cfg.dir = dir;
    // another line of the same cell
    let (mut far, _) = joined(&mut n, End::Peer(5));
    let mut heir = said;
    heir.line.push(9);
    let b = Peer::Said(heir).encode().concat();
    let mut f = (b.len() as u32 + 9).to_le_bytes().to_vec();
    f.push(Kind::Raft as u8);
    f.extend([0; 8]);
    f.extend(b);
    far.write_all(&f).unwrap();
    let end = now() + Duration::from_secs(20);
    let e = loop {
        assert!(now() < end);
        if let Err(e) = n.turn() {
            break e;
        }
    };
    assert!(e.is::<Heir>(), "{e:#}");
}

/// Why: an owner's batch is held to what any other is: one that does not read, or that no move could
/// take on, is no entry. Nor is one of another log than the owner's, or that goes by another's
/// identity: a retry of that one would be told that it is stored.
#[test]
fn an_owner_s_batch_is_whole_and_no_larger_than_a_move_takes() {
    let cell = Cell::new(1, |c| c.segment_size = 1 << 20);
    let mut to = cell.to(0);
    let claim = OwnerReq::Claim {
        stream: "own".into(),
        epoch: 1,
    };
    until("a claim", || {
        matches!(to.own(&claim, &[]).unwrap().0, OwnerResp::Claimed { .. })
    });
    let r = OwnerReq::Append {
        stream: "own".into(),
        epoch: 1,
        expect: None,
        ckpt: false,
        told: false,
    };
    let most = (512 << 10) - 512 - 1024;
    let of = log("own", OWNER, 1);
    let head = big(&of, 0, 100).len() - 100;
    let two = Batch::parse(batch(&of, 0, 2, 0)).unwrap();
    for bad in [
        big(&of, 0, most + 1 - head),
        big(&of, 0, most + 9 - head),
        Bytes::from_static(b"none"),
        batch(&log("own", "w", 1), 0, 1, 0),
        batch(&log("own", OWNER, 2), 0, 1, 0),
        batch(&log("other", OWNER, 1), 0, 1, 0),
        two.without(&[true, false]).unwrap(),
    ] {
        let OwnerResp::Refused { code, .. } = to.own(&r, &bad).unwrap().0 else {
            panic!("{} bytes were taken", bad.len());
        };
        assert_eq!(code, OwnerCode::Malformed);
    }
    let b = big(&of, 0, most - head);
    assert_eq!(b.len(), most);
    let a = to.own(&r, &b).unwrap().0;
    assert!(matches!(a, OwnerResp::Stored { .. }), "{a:?}");
}

/// Why: a disk that does not come back holds the cell up as a dead leader does. The others write on
/// before it is back: also if the loop itself did not wait for it (a round that is not small).
#[test]
fn a_leader_whose_disk_does_not_come_back_is_replaced() {
    for len in [8, 9000] {
        let cell = Cell::new(3, |_| {});
        let l = leader(&cell, &[0, 1, 2]);
        let (mut to, of) = (cell.to((l + 1) % 3), log("a", "w", 1));
        let _slow = crate::disk::slow(&cell.cfgs[l].data_dir, Duration::from_secs(2));
        let at = now();
        assert_eq!(to.store(2, &big(&of, 0, len)), AckStatus::Ok);
        let took = now() - at;
        assert!(took < Duration::from_millis(1500), "{len}: {took:?}");
        assert_ne!(leader(&cell, &[(l + 1) % 3, (l + 2) % 3]), l);
    }
}

/// Why: a write that is not small is for the disk alone to wait for, till it is over the limit: the loop goes
/// on meanwhile, and then stands still, that a node whose disk hangs says nothing (rule `says` of
/// `CellFailover`). The time counts from when the write began, not from the last one, or a node that was
/// idle stands still at once. And an operator reads in `/metrics` of the syncs of both.
#[test]
fn the_loop_goes_on_while_its_disk_is_not_late() {
    let (_dir, mut n, _to, t) = lone_with(&[]);
    n.core.cfg.log.segment_size = 1 << 20;
    let of = log("a", "w", 1);
    let ask = |n: &mut Node, first, len| {
        let b = encode_append(1, &big(&of, first, len));
        n.frame(t, Frame::new(Kind::Append, first + 1, b));
    };
    until("nothing is under way", || {
        n.turn().unwrap();
        !n.core.syncing()
    });
    let had = n.count.fsyncs;
    ask(&mut n, 0, 8);
    n.round().unwrap();
    assert!(!n.core.syncing());
    assert_eq!(n.count.fsyncs, had + 1);
    // (one that is to stop has yet to answer this)
    ask(&mut n, 1, 9000);
    assert!(n.core.waits().0 > 0);
    assert!(!n.left());
    assert!(n.conns[&t].ended.is_none());
    let slow = crate::disk::slow(&n.cfg.data_dir, Duration::from_secs(1));
    let long = Still::MOST * 2;
    n.writes = now().checked_sub(long).unwrap();
    n.now = now();
    n.round().unwrap();
    assert!(n.core.syncing() && !n.left());
    n.round().unwrap();
    assert!(n.core.syncing(), "it waited for a disk that is not late");
    assert_eq!(n.count.fsyncs, had + 1);
    // (whatever else the loop waits for the disk for)
    let still = n.still.clone();
    let since = n.at_disk(|_| Ok(still.lock().as_ref().unwrap().since));
    assert_eq!(since.unwrap(), n.writes);
    n.now += long;
    n.round().unwrap();
    assert!(!n.core.syncing(), "it went on with a disk that hangs");
    drop(slow);
    // (whichever thread made it)
    assert_eq!(n.count.fsyncs, had + 2);
    n.came(Back::Wrote).unwrap();
    assert_eq!(n.writes, n.now);
    let s = n.status();
    assert!(s.bytes > 9000 && s.wal_bytes > s.bytes, "{s:?}");
}

/// Why: a disk that does not come back is no leader's excuse; and a peer that takes no more is
/// sent the rest of its frame, and nothing in the middle of it.
#[test]
fn a_leader_says_that_it_leads_for_so_long_and_between_frames() {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut far = Tcp::connect(l.local_addr().unwrap()).unwrap();
    let near = l.accept().unwrap().0;
    near.set_nonblocking(true).unwrap();
    let mut wire = Wire::new(TcpStream::from_std(near), None);
    let body = Bytes::from(vec![7; 12 << 20]);
    wire.send(Kind::Raft, 1, std::slice::from_ref(&body));
    wire.flush().unwrap();
    assert!(wire.queued > 0);
    let c = Conn {
        shown: None,
        early: 0,
        room: Arc::default(),
        later: vec![],
        waits: 0,
        asks: 0,
        own: 0,
        wire,
        end: End::Peer(1),
        feeds: Default::default(),
        subs: 0,
        names: 0,
        rest: None,
        held: false,
        heard: now(),
        reserved: 0,
        due: None,
        waiting: false,
        stuck: None,
        dirty: false,
        scraped: false,
        closing: false,
        ended: None,
    };
    let since = now();
    let beat = Peer::Want(1, vec![]);
    let one = beat.encode().concat().len() + 13;
    let mut s = Still {
        since,
        links: vec![(1, c, beat)],
    };
    s.say(since);
    let mut got = vec![0; 13 + body.len()];
    let reads = std::thread::spawn(move || {
        far.read_exact(&mut got).unwrap();
        assert!(got[13..].iter().all(|&b| b == 7));
        far
    });
    until("the rest is sent", || {
        s.say(since);
        s.links[0].1.wire.queued == 0
    });
    let mut far = reads.join().unwrap();
    far.set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    // (what was said as the last of the frame went)
    let mut rest = vec![0; 1 << 16];
    let _ = far.read(&mut rest);
    s.say(since + Still::MOST);
    assert!(far.read(&mut rest).is_err());
    s.say(since + Still::MOST - Duration::from_millis(1));
    assert_eq!(far.read(&mut rest).unwrap(), one);
}

/// Why: a client is stopped once it has more than its bounds, not at them: one that asks for exactly
/// as much as a connection may hold is still read.
#[test]
fn a_client_is_stopped_past_its_bounds_not_at_them() {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let _far = Tcp::connect(l.local_addr().unwrap()).unwrap();
    let near = l.accept().unwrap().0;
    near.set_nonblocking(true).unwrap();
    let mut c = Conn {
        shown: None,
        early: 0,
        room: Arc::default(),
        later: vec![],
        waits: 0,
        asks: CONN_OUT,
        own: 0,
        wire: Wire::new(TcpStream::from_std(near), None),
        end: End::Client,
        feeds: Default::default(),
        subs: 0,
        names: 0,
        rest: None,
        held: false,
        heard: now(),
        reserved: 0,
        due: None,
        waiting: false,
        stuck: None,
        dirty: false,
        scraped: false,
        closing: false,
        ended: None,
    };
    assert!(!c.stopped());
    c.asks += 1;
    assert!(c.stopped());
    (c.asks, c.waits) = (0, CONN_WAITS);
    assert!(!c.stopped());
    c.waits += 1;
    assert!(c.stopped());
    c.waits = 0;
    c.room.queued.store(CONN_OUT, Relaxed);
    assert!(!c.room.full() && !c.stopped());
    c.room.made.store(1, Relaxed);
    assert!(c.room.full() && c.stopped());
}

/// Why: two collectors send the same events, and the second's are left out, also by the leader after
/// the one that took the first's; and what may still be there twice, a consumer leaves out itself,
/// as far back as any node tells it to.
#[test]
fn an_event_sent_twice_is_stored_once_by_the_next_leader_too() {
    let mut cell = Cell::new(3, |c| c.dedup_window_ms = Some(300_000));
    let keyed = |writer: &str, keys: &[&str]| {
        let e: Vec<_> = keys
            .iter()
            .map(|k| (1, k.as_bytes(), writer.as_bytes()))
            .collect();
        Batch::encode_keyed(&log("raw", writer, 1), 0, &e).unwrap()
    };
    let lead = leader(&cell, &[0, 1, 2]);
    let (a, b) = (keyed("a", &["x", "y"]), keyed("b", &["y", "z"]));
    let mut to = cell.to(lead);
    assert_eq!(to.store(3, &a), AckStatus::Ok);
    assert_eq!(to.store(3, &b), AckStatus::Ok);
    // (the same bytes again are that batch, though it was stored without one of its events)
    assert_eq!(to.append(3, &b).status, AckStatus::Duplicate);
    let r = to.tell(&Control::Nodes {
        stream: "raw".into(),
    });
    let ControlResp::Nodes { dedup, .. } = r.unwrap() else {
        panic!("no nodes")
    };
    assert_eq!(
        dedup,
        Some((300_000, cell.cfgs[0].dedup_max_entries as u64))
    );
    let ControlResp::Status(s) = to.tell(&Control::Status).unwrap() else {
        panic!("no status")
    };
    assert_eq!((s.dedup_dropped, s.dedup_entries), (1, 3));
    assert_eq!((s.streams_hot, s.streams_dormant), (1, 0));

    cell.stop(lead);
    let left: Vec<usize> = (0..3).filter(|&i| i != lead).collect();
    let next = leader(&cell, &left);
    let mut to = cell.to(next);
    assert_eq!(
        to.store(2, &keyed("c", &["x", "y", "z", "new"])),
        AckStatus::Ok
    );
    let (of, all) = (
        "leader0_dedup_entries{state=\"indexed\"}",
        Control::ReadCursor {
            stream: "raw".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        },
    );
    for n in left {
        until("it is there", || cell.metric(n, of) == 4);
        let got = cell.to(n).read(&all);
        let keys = |b: &Bytes| -> Vec<Vec<u8>> {
            let b = Batch::parse(b.clone()).unwrap();
            b.keys().flatten().map(<[u8]>::to_vec).collect()
        };
        let got: Vec<_> = got.iter().flat_map(keys).collect();
        assert_eq!(got, ["x", "y", "z", "new"].map(|k| k.as_bytes().to_vec()));
    }
}

/// Why: a batch that overtook another is read once that is there. Its events are then copies that readers
/// have, and one sent again is left out as any other.
#[test]
fn an_event_that_waited_at_a_gap_is_left_out_once_it_is_shown() {
    let cell = Cell::new(1, |c| c.dedup_window_ms = Some(300_000));
    let mut to = cell.to(0);
    let keyed = |writer: &str, first, key: &str| {
        let e = [(1, key.as_bytes(), writer.as_bytes())];
        Batch::encode_keyed(&log("raw", writer, 1), first, &e).unwrap()
    };
    let dropped = |to: &mut To| {
        let Ok(ControlResp::Status(s)) = to.tell(&Control::Status) else {
            panic!("no status")
        };
        s.dedup_dropped
    };
    let waits = to
        .put(Kind::Append, &encode_append(1, &keyed("a", 1, "late")))
        .unwrap();
    // (nobody reads it yet: a copy is stored)
    assert_eq!(to.store(1, &keyed("b", 0, "late")), AckStatus::Ok);
    assert_eq!(dropped(&mut to), 0);
    let waits_too = to
        .put(Kind::Append, &encode_append(1, &keyed("a", 2, "later")))
        .unwrap();
    // (what fills the gap is in a later entry than each that waited)
    assert_eq!(to.store(1, &keyed("b", 1, "other")), AckStatus::Ok);
    assert_eq!(to.store(1, &keyed("a", 0, "first")), AckStatus::Ok);
    to.answer(waits).unwrap();
    to.answer(waits_too).unwrap();
    assert_eq!(to.store(1, &keyed("c", 0, "later")), AckStatus::Ok);
    assert_eq!(dropped(&mut to), 1);
}

/// Why: an operator is to see that the keys do not go back as far as the window that was set, for as long as
/// that is so.
#[test]
fn a_node_says_how_far_back_its_keys_go() {
    let cell = Cell::new(1, |c| {
        (c.dedup_window_ms, c.dedup_max_entries) = (Some(5_000), 1);
    });
    let mut to = cell.to(0);
    let mut says = || {
        let ControlResp::Status(s) = to.tell(&Control::Status).unwrap() else {
            panic!("no status")
        };
        (
            s.dedup_window_s,
            cell.metric(0, "leader0_dedup_window_seconds"),
        )
    };
    assert_eq!(says(), (5, 5));
    let e = [(1, &b"x"[..], &b"a"[..]), (1, b"y", b"a")];
    let b = Batch::encode_keyed(&log("raw", "a", 1), 0, &e).unwrap();
    assert_eq!(cell.to(0).store(1, &b), AckStatus::Ok);
    let short = says();
    assert!(short.0 < 5 && short.1 < 5, "{short:?}");
    until("a window has gone by", || says() == (5, 5));
}

/// `name` in the edition's state (`edition::model::Names`), as the cell's own token has it put there.
fn name_it(to: &mut To, name: &str) -> Option<String> {
    let id = name.into();
    let command = leader0_wire::control::Command::CreateTenant { id };
    match to.tell(&Control::Tenant { command }) {
        Ok(ControlResp::Tenant { refused }) => refused,
        r => panic!("{r:?}"),
    }
}

/// Why: a tenant's key is all that a customer's process has. It opens the tenant's streams on every node
/// as soon as it is given, nothing else, and nothing at all once it is taken back: not on a connection
/// opened before, nor its feeds, which would go on for as long as the customer's process runs.
#[test]
fn a_key_opens_its_tenant_s_streams_on_every_node_till_it_is_taken_back() {
    crate::edition::model::of_the_tests();
    let mut cell = Cell::new(3, |_| {});
    leader(&cell, &[0, 1, 2]);
    let token = "pk_t_k1_secret";
    let hello = |cell: &Cell, n: usize| {
        let mut t = To::bare(cell.cfgs[n].listen_tcp.unwrap());
        let f = t.hello(token, None, Some(PEER_PROTOCOL));
        match f.map(|f| (f.kind, f)) {
            Ok((Kind::Ack, _)) => Ok(t),
            Ok((_, f)) => Err(String::from_utf8(f.body.to_vec()).unwrap()),
            Err(e) => Err(e.to_string()),
        }
    };
    let mut own = cell.to(0);
    for n in 0..3 {
        let e = hello(&cell, n).err().unwrap();
        assert!(!e.contains("secret"), "{e}");
    }
    assert_eq!(name_it(&mut own, "key:k1"), None);
    // (each node is asked at once: none refuses a key for that it has not heard of it yet)
    let mut keys: Vec<To> = (0..3).map(|n| hello(&cell, n).unwrap()).collect();
    let mut feeds = vec![];
    let read = |stream: &str| Control::Read {
        stream: stream.into(),
        from_time_us: 0,
        limit: 9,
    };
    for (n, to) in (0..).zip(&mut keys) {
        let b = batch(&log("t/s", "w", 1), n, 1, 0);
        assert_eq!(to.store(2, &b), AckStatus::Ok);
        let b = batch(&log("a", "w", 1), 0, 1, 0);
        assert_eq!(to.append(2, &b).status, AckStatus::Rejected);
        assert!(to.tell(&read("t/s")).is_ok());
        for c in [read("a"), Control::Tenants, Control::Status] {
            assert!(to.tell(&c).is_err_and(|e| e.contains("forbidden")), "{c:?}");
        }
        // (a position in a log that is not there would hide it from the group)
        let c = Control::Commit {
            group: "g".into(),
            stream: "t/s".into(),
            cursor: vec![("none".into(), 1, 0)],
            generation: 0,
            missed: vec![],
        };
        assert!(to.tell(&c).is_err());
        let id = to.subscribe("t/s", vec![]).unwrap();
        assert_eq!(to.pushed(id), batch(&log("t/s", "w", 1), 0, 1, 0));
        feeds.push(id);
    }
    // (who does not wait for the answer to its hello is answered in turn)
    let mut t = To::bare(cell.cfgs[1].listen_tcp.unwrap());
    let h = Hello {
        token: token.into(),
        node_id: None,
        incarnation: None,
        protocol: Some(PEER_PROTOCOL),
    };
    let ids = [
        t.put(Kind::Hello, &serde_json::to_vec(&h).unwrap())
            .unwrap(),
        t.put(Kind::Control, &serde_json::to_vec(&read("t/s")).unwrap())
            .unwrap(),
    ];
    assert_eq!(t.answer(ids[0]).unwrap().kind, Kind::Ack);
    assert_eq!(t.answer(ids[1]).unwrap().kind, Kind::ControlResp);

    assert_eq!(name_it(&mut own, "unkey:k1"), None);
    for ((n, to), feed) in (0..).zip(&mut keys).zip(feeds) {
        let end = to.answer(feed).unwrap();
        assert_eq!(end.kind, Kind::Error);
        assert!(String::from_utf8_lossy(&end.body).contains("forbidden"));
        assert!(
            to.tell(&read("t/s"))
                .is_err_and(|e| e.contains("forbidden"))
        );
        let b = batch(&log("t/s", "w", 1), 3, 1, 0);
        assert_eq!(to.append(1, &b).status, AckStatus::Rejected);
        assert!(hello(&cell, n).is_err());
    }
    // (a node that knows no majority may have missed that the key was taken back)
    assert_eq!(name_it(&mut own, "key:k2"), None);
    cell.stop(1);
    cell.stop(2);
    let mut t = To::bare(cell.cfgs[0].listen_tcp.unwrap());
    let f = t.hello("pk_t_k2_s", None, Some(PEER_PROTOCOL)).unwrap();
    assert!(f.kind == Kind::Error && String::from_utf8_lossy(&f.body).contains("cannot say"));
    // (nor does it say to a gateway which tenants there are, or what a key opens)
    let token = "pk_t_k1_secret".into();
    for c in [Control::Tenants, Control::Scope { token }] {
        assert!(
            own.tell(&c).is_err_and(|e| e.contains("cannot say")),
            "{c:?}"
        );
    }
}

/// Why: a feed whose stream is hidden ends with the entry that hides it, or what is stored next is shown
/// still; and nothing of it stays, or a node keeps some of each feed that ever ended.
#[test]
fn a_feed_ends_with_the_entry_that_hides_its_stream() {
    crate::edition::model::of_the_tests();
    let (_dir, mut n, mut to, _) = lone(|_| {});
    let turns = |n: &mut Node, done: &dyn Fn(&Node) -> bool| {
        until("it is done", || {
            n.turn().unwrap();
            done(n)
        });
    };
    for s in ["a", "b"] {
        let b = batch(&log(s, "w", 1), 0, 1, 0);
        to.put(Kind::Append, &encode_append(1, &b)).unwrap();
        to.subscribe(s, vec![]).unwrap();
    }
    turns(&mut n, &|n| n.feeds.len() == 2 && n.core.watched.len() == 2);
    let command = leader0_wire::control::Command::CreateTenant {
        id: "hide:a".into(),
    };
    let c = serde_json::to_vec(&Control::Tenant { command }).unwrap();
    to.put(Kind::Control, &c).unwrap();
    turns(&mut n, &|n| n.core.table.edition.hides("a").is_some());
    assert_eq!(n.feeds.len(), 1);
    let b = n.core.table.find("b").unwrap();
    assert_eq!(n.by_row.keys().collect::<Vec<_>>(), [&b]);
    assert_eq!(n.core.watched.iter().collect::<Vec<_>>(), [&b]);
}

/// Why: an operator copies a prefix once every node says it is quiet. Core's build, which has no
/// edition, takes the command and says so, stops the prefix's writes (with its reads, its feeds
/// too), keeps others going, and takes them again once that is lifted.
#[test]
fn a_node_of_core_suspends_a_prefix_and_resumes_it() {
    use leader0_wire::control::Level;
    // (the mesh's `control` is taken: a cell's control plane is its log)
    let mut cfg = NodeConfig::single(0, "", std::path::PathBuf::new(), "own".into());
    (cfg.control, cfg.retention_ms, cfg.target_copies) = (true, Some(1000), 1);
    crate::node::check(&cfg).unwrap();
    let (_dir, mut n, mut to, t) = lone(|_| {});
    until("it leads", || {
        n.turn().unwrap();
        n.caught && n.core.leads()
    });
    // (the other tests of this process may have set theirs)
    n.core.table.edition = crate::edition::core_state(b"").unwrap();
    let append = |n: &mut Node, to: &mut To, stream: &str, first: u64| {
        let b = encode_append(1, &batch(&log(stream, "w", 1), first, 1, 0));
        Ack::decode(asked_of(n, to, t, Kind::Append, &b).body)
            .unwrap()
            .status
    };
    let ask = |n: &mut Node, to: &mut To, c: Control| {
        // (a command is answered once its entry is applied)
        let logged = matches!(c, Control::Suspend { .. });
        let was = n.core.applied;
        let body = serde_json::to_vec(&c).unwrap();
        n.frame(t, Frame::new(Kind::Control, 7, body.into()));
        until("it is answered", || {
            n.turn().unwrap();
            (!logged || n.core.applied > was) && n.conns[&t].wire.queued == 0
        });
        ControlResp::decode(&to.frame().unwrap().body).unwrap()
    };
    let suspend = |level, token| Control::Suspend {
        prefixes: vec!["a/".into()],
        level,
        token,
        take: false,
    };
    let quiet = |token| Control::Suspension {
        prefix: "a/".into(),
        token,
    };
    let is_quiet = |r: ControlResp| {
        matches!(
            r,
            ControlResp::Suspension {
                quiet: true,
                node: 0,
                ..
            }
        )
    };
    assert_eq!(append(&mut n, &mut to, "a/s", 0), AckStatus::Ok);
    assert!(!is_quiet(ask(&mut n, &mut to, quiet(1))));
    let taken = |r: ControlResp| matches!(r, ControlResp::Suspended { refused: None });
    assert!(taken(ask(&mut n, &mut to, suspend(Some(Level::Writes), 2))));
    assert!(is_quiet(ask(&mut n, &mut to, quiet(2))));
    // (a mover of a tenant under the prefix is told that it holds others too, and one of the
    // prefix itself is given the suspension to carry)
    for (prefix, shorter) in [("a/s/", true), ("a/", false)] {
        let held = crate::moves::Ask::Held {
            prefixes: vec![prefix.into()],
            also: vec![],
        };
        n.mover_read((t, 10), held);
        n.flush();
        let body = to.frame().unwrap().body;
        let said: crate::moves::Said = serde_json::from_slice(&body[1..]).unwrap();
        let crate::moves::Said::Held { of, shorter: s } = said else {
            panic!("{said:?}")
        };
        assert_eq!((of.len(), s), (!shorter as usize, shorter), "{prefix}");
    }
    assert_eq!(append(&mut n, &mut to, "a/s", 1), AckStatus::Unknown);
    assert_eq!(append(&mut n, &mut to, "b/s", 0), AckStatus::Ok);
    // (a run that died, whose command arrives late)
    let late = ask(&mut n, &mut to, suspend(None, 1));
    assert!(matches!(late, ControlResp::Suspended { refused: Some(_) }));

    let feed = serde_json::json!({"stream": "a/s", "cursor": []});
    n.frame(
        t,
        Frame::new(
            Kind::Subscribe,
            8,
            serde_json::to_vec(&feed).unwrap().into(),
        ),
    );
    until("the feed begins", || {
        n.turn().unwrap();
        !n.feeds.is_empty()
    });
    let c = serde_json::to_vec(&suspend(Some(Level::Reads), 3)).unwrap();
    n.frame(t, Frame::new(Kind::Control, 9, c.into()));
    until("the feed ends", || {
        n.turn().unwrap();
        n.feeds.is_empty() && n.inflight == 0 && n.conns[&t].wire.queued == 0
    });
    let end = loop {
        let f = to.frame().unwrap();
        if f.req_id == 8 && f.kind == Kind::Error {
            break String::from_utf8(f.body.to_vec()).unwrap();
        }
    };
    assert!(end.contains("is suspended"), "{end}");
    while to.frame().unwrap().req_id != 9 {}

    assert!(taken(ask(&mut n, &mut to, suspend(None, 4))));
    assert_eq!(append(&mut n, &mut to, "a/s", 1), AckStatus::Ok);
}

/// Why: a deleted tenant's data reads out to nobody, the operator's token too, and a feed that began before
/// is told so and ends, or its reader waits for ever; the connection's other feeds go on. A write that
/// is refused for now is one to send again, and one refused for good is not.
#[test]
fn what_the_edition_hides_or_refuses_is_neither_read_nor_written() {
    crate::edition::model::of_the_tests();
    let cell = Cell::new(3, |_| {});
    leader(&cell, &[0, 1, 2]);
    let mut own = cell.to(0);
    let one = |s: &str, i| batch(&log(s, "w", 1), i, 1, 0);
    for s in ["a", "b", "c"] {
        assert_eq!(own.store(2, &one(s, 0)), AckStatus::Ok);
    }
    let claim = OwnerReq::Claim {
        stream: "o".into(),
        epoch: 1,
    };
    assert!(own.own(&claim, b"").is_ok());
    let current = OwnerReq::Current {
        stream: "o".into(),
        epoch: 1,
        told: false,
    };
    let mut to = cell.to(1);
    let ids = ["a", "b"].map(|s| to.subscribe(s, vec![]).unwrap());
    for (id, s) in ids.iter().zip(["a", "b"]) {
        assert_eq!(to.pushed(*id), one(s, 0));
    }
    let hides = |e: String| e.contains("the edition hides it");
    for s in ["a", "o"] {
        assert_eq!(name_it(&mut own, &format!("hide:{s}")), None);
    }
    let end = to.answer(ids[0]).unwrap();
    assert!(end.kind == Kind::Error && hides(String::from_utf8(end.body.to_vec()).unwrap()));
    assert_eq!(own.store(2, &one("b", 1)), AckStatus::Ok);
    assert_eq!(to.pushed(ids[1]), one("b", 1));
    until("the node knows of it", || to.own(&current, b"").is_err());
    let cursor = vec![];
    for c in [
        Control::ReadCursor {
            stream: "a".into(),
            cursor: cursor.clone(),
            max_bytes: 9,
            times: false,
        },
        Control::Ends { stream: "a".into() },
        Control::Fetch {
            ids: vec![BatchId {
                log: log("a", "w", 1),
                first_seq: 0,
            }],
        },
    ] {
        assert!(to.tell(&c).is_err_and(hides), "{c:?}");
    }
    let id = to.subscribe("a", cursor).unwrap();
    let end = to.answer(id).unwrap();
    assert!(end.kind == Kind::Error && hides(String::from_utf8(end.body.to_vec()).unwrap()));
    let many = br#"{"add":["a","c"]}"#;
    let f = to.ask(Kind::SubscribeMany, many).unwrap();
    let r: FeedChanged = serde_json::from_slice(&f.body).unwrap();
    assert_eq!((r.added, r.refused.len()), (vec!["c".to_string()], 1));
    // (its name is still listed to who may list all: it is the operator's to delete)
    let all = Control::Streams {
        prefix: "".into(),
        after: "".into(),
        limit: 9,
        local: false,
        have: None,
    };
    let Ok(ControlResp::Streams { names, .. }) = to.tell(&all) else {
        panic!()
    };
    assert_eq!(names, ["a", "b", "c", "o"]);

    for (word, status) in [
        ("hold:c", AckStatus::Unknown),
        ("shut:c", AckStatus::Rejected),
    ] {
        assert_eq!(name_it(&mut own, word), None);
        assert_eq!(own.append(2, &one("c", 1)).status, status);
        assert_eq!(own.append(2, &one("c", 0)).status, AckStatus::Duplicate);
        let e = own.tell(&Control::Delete { stream: "c".into() });
        assert!(e.is_err_and(|e| e.contains("the edition refuses it")));
    }
    assert_eq!(name_it(&mut own, "shut:o"), None);
    let claim = OwnerReq::Claim {
        stream: "o".into(),
        epoch: 2,
    };
    let e = own.own(&claim, b"").unwrap_err();
    assert!(e.contains("the edition refuses it"), "{e}");

    // what the cell writes itself: whoever leads, once each, and soon
    for i in 0..20 {
        assert_eq!(name_it(&mut own, &format!("note:log#{i}")), None);
    }
    let began = now();
    let read = |c: &Cell, n: usize| {
        c.to(n).read(&Control::ReadCursor {
            stream: "log".into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        })
    };
    let all: Vec<_> = (0..20)
        .map(|i| crate::edition::model::note("log", i))
        .collect();
    until("each is there", || (0..3).all(|n| read(&cell, n) == all));
    assert!(now() - began < Duration::from_secs(5));

    // what the edition is asked itself
    let said = name_it(&mut own, "refused");
    assert_eq!(said.as_deref(), Some("not in this cell"));
    for n in 0..3 {
        let Ok(ControlResp::Tenants { tenants }) = cell.to(n).tell(&Control::Tenants) else {
            panic!()
        };
        assert_eq!(tenants.last().unwrap().0, "note:log#19");
    }
    let c = Control::Scope {
        token: "pk_t_k_secret".into(),
    };
    let e = own.tell(&c).unwrap_err();
    assert!(e.contains("does not serve") && !e.contains("secret"), "{e}");
}

/// Why: a read may wait for seconds on the log, and the key it was asked with be taken back by an entry that
/// it waits for: what is shown after that is shown to who has no key.
#[test]
fn a_read_that_waited_is_answered_by_what_its_key_opens_then() {
    use crate::edition::{State as _, model::Names};
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let key = Presented::of("t", "k", [0; 32]).unwrap();
    n.conns.get_mut(&t).unwrap().end = End::Key(key);
    let ends = || Control::Ends {
        stream: "t/s".into(),
    };
    let current = || OwnerReq::Current {
        stream: "t/s".into(),
        epoch: 1,
        told: false,
    };
    let mut names = Names::default();
    for (name, opens) in [("key:k", true), ("unkey:k", false)] {
        names.apply(name.as_bytes(), (1, 1)).unwrap().unwrap();
        n.core.table.edition = Box::new(Names(names.0.clone(), Default::default()));
        let nodes = Control::Nodes {
            stream: "t/s".into(),
        };
        for ask in [
            Ask::Control(ends()),
            Ask::Nodes(nodes),
            Ask::Owner(current()),
        ] {
            n.park(Some(0), ask, (t, 9));
            until("it is answered", || {
                n.turn().unwrap();
                n.parked.is_empty() && n.away == 0 && n.conns[&t].wire.queued == 0
            });
            let f = to.frame().unwrap();
            let forbidden = f.kind == Kind::Error && f.body.starts_with(b"forbidden");
            assert_eq!(forbidden, !opens, "{f:?}");
        }
    }
}

/// Why: anyone may give a made-up key. Those that wait to hear that they open nothing took the clients'
/// places: as many as `max_conns` of them, and no client was let in.
#[test]
fn made_up_keys_keep_no_client_out() {
    crate::edition::model::of_the_tests();
    let (_dir, mut n, _to, _) = lone(|c| c.max_conns = 2);
    let at = n.cfg.listen_tcp.unwrap();
    let hello = |token: &str| {
        let h = serde_json::json!({ "token": token, "protocol": PEER_PROTOCOL });
        Frame::new(Kind::Hello, 1, h.to_string().into_bytes().into())
    };
    let _held: Vec<_> = (0..3).map(|_| TcpStream::connect(at).unwrap()).collect();
    until("they are taken in", || {
        n.turn().unwrap();
        n.conns.len() == 4
    });
    let new = |n: &Node| n.strangers.all.iter().map(|s| s.0).collect::<Vec<_>>();
    let all = new(&n);
    for &t in &all[..2] {
        n.greet(t, hello("pk_t_k_x")).unwrap();
        assert!(matches!(n.conns[&t].end, End::Asked(..)));
    }
    // (they are of those that say nothing, of which there are so many at most)
    assert_eq!(new(&n), all);
    n.greet(all[2], hello("own")).unwrap();
    assert!(matches!(n.conns[&all[2]].end, End::Client));
    assert_eq!(new(&n), all[..2]);
}

/// Why: a key is known only later than its hello, and `max_conns` is of those too.
#[test]
fn a_known_key_takes_a_client_s_place_if_there_is_one() {
    let (_dir, mut n, _to, _) = lone_with(&["key:k"]);
    for most in [2, 1] {
        Arc::make_mut(&mut n.cfg).max_conns = most;
        let mut to = To::bare(n.cfg.listen_tcp.unwrap());
        let h = serde_json::json!({ "token": "pk_t_k_x", "protocol": PEER_PROTOCOL });
        to.put(Kind::Hello, h.to_string().as_bytes()).unwrap();
        let mut came = false;
        until("it is let in or closed", || {
            n.turn().unwrap();
            came |= n.conns.len() == 2;
            let let_in = n.conns.values().any(|c| matches!(c.end, End::Key(_)));
            assert!(!let_in || most == 2);
            came && (let_in || n.conns.len() == 1)
        });
        assert_eq!(n.clients(), most);
        drop(to);
        until("it is gone", || {
            n.turn().unwrap();
            n.conns.len() == 1
        });
    }
}

/// Why: what is left of a turn comes with no event. A turn that waited for one would take in a flood, or read who
/// has more to say, by the clock's ticks alone.
#[test]
fn a_turn_that_left_something_waits_for_nothing() {
    let (_dir, mut n, _to, t) = lone(|_| {});
    (n.ready, n.comes) = (vec![], [false; 2]);
    assert!(!n.goes_on());
    for comes in [[true, false], [false, true]] {
        n.comes = comes;
        assert!(n.goes_on());
    }
    n.comes = [false; 2];
    n.ready.push(t);
    assert!(n.goes_on());
    // (no client is read then: it would turn for nothing)
    n.inflight = IN_HAND + 1;
    assert!(!n.goes_on());
}

/// Why: anyone may say nothing yet, and many at once. Each is read a hello at the most in a turn, whatever it sent.
#[test]
fn who_has_yet_to_say_hello_is_read_no_more_than_one() {
    use crate::net::HEAD;
    let (_dir, mut n, _to, had) = lone(|_| {});
    let mut to = TcpStream::connect(n.cfg.listen_tcp.unwrap()).unwrap();
    let h = serde_json::json!({ "token": "own", "protocol": PEER_PROTOCOL }).to_string();
    let mut all = ((HEAD - 4 + h.len()) as u32).to_le_bytes().to_vec();
    all.push(Kind::Hello as u8);
    all.resize(HEAD, 0);
    all.extend_from_slice(h.as_bytes());
    // (a frame of a megabyte that has yet to end)
    all.extend((1u32 << 20).to_le_bytes());
    all.resize(3 * MAX_HELLO, 0);
    to.write_all(&all).unwrap();
    until("it is let in", || {
        n.turn().unwrap();
        n.clients() == 2
    });
    let c = n.conns.iter().find(|c| *c.0 != had).unwrap().1;
    let read = c.wire.text().len();
    assert!(read < MAX_HELLO, "{read}");
}

/// Why: a peer that comes for a copy is no connection of the loop's any more. Had it kept its place among those that
/// say nothing, each copy would leave one place less, for as long as the node runs.
#[test]
fn a_peer_that_takes_a_copy_leaves_its_place() {
    let (_dir, mut n, _to, _) = lone(|_| {});
    let _peer = TcpStream::connect(n.cfg.listen_tcp.unwrap()).unwrap();
    until("it is taken in", || {
        n.turn().unwrap();
        n.strangers.all.len() == 1
    });
    let t = n.strangers.all[0].0;
    n.send_copy(t).unwrap();
    assert!(!n.conns.contains_key(&t) && n.strangers.all.is_empty());
}

fn key(tenant: &str, key: &str) -> End {
    End::Key(Presented::of(tenant, key, [0; 32]).unwrap())
}

/// `lone`, with an edition that holds `names`.
fn lone_with(names: &[&str]) -> (tempfile::TempDir, Node, To, usize) {
    lone_sharing(names, Shares::default())
}

fn lone_sharing(names: &[&str], shares: Shares) -> (tempfile::TempDir, Node, To, usize) {
    use crate::edition::State as _;
    crate::edition::model::of_the_tests();
    let (dir, mut n, to, t) = lone_of(shares, |_| {});
    until("it leads", || {
        n.turn().unwrap();
        n.caught && n.core.leads()
    });
    let mut e = crate::edition::model::Names::default();
    for name in names {
        e.apply(name.as_bytes(), (1, 1)).unwrap().unwrap();
    }
    n.core.table.edition = Box::new(e);
    (dir, n, to, t)
}

/// A batch of each stream, by the unscoped token.
fn begin(n: &mut Node, to: &mut To, t: usize, streams: &[&str]) {
    for s in streams {
        let b = encode_append(1, &batch(&log(s, "w", 1), 0, 5, 0));
        let f = asked_of(n, to, t, Kind::Append, &b);
        assert_eq!(Ack::decode(f.body).unwrap().status, AckStatus::Ok);
    }
}

fn moves_on(stream: &str, group: &str) -> Vec<u8> {
    let c = commit(stream, group, vec![("w".into(), 1, 1)]);
    serde_json::to_vec(&c).unwrap()
}

fn asked_of(n: &mut Node, to: &mut To, t: usize, kind: Kind, body: &[u8]) -> Frame {
    n.frame(t, Frame::new(kind, 7, Bytes::copy_from_slice(body)));
    until("it is answered", || {
        n.turn().unwrap();
        n.inflight == 0 && n.conns[&t].wire.queued == 0
    });
    to.frame().unwrap()
}

/// Why: the log is every tenant's. A key had no rate at all, whatever its class said, and one that may only
/// read could fill the log with positions. A tenant has one rate, or a second key would double it.
#[test]
fn a_tenant_s_keys_write_at_its_rate_together() {
    let names = ["key:k", "slow:k", "key:j", "slow:j", "key:r", "reads:r"];
    let (_dir, mut n, mut to, t) = lone_with(&names);
    let far = format!("t/{:0>250}", 1);
    begin(&mut n, &mut to, t, &["t/s", "u/s", &far]);
    let tenant = key("t", "k").pays();
    let over = |n: &Node| n.count.rated.get(&tenant).map_or(0, |c| c[1]);
    // (all by one look at the clock, which is one a turn: its other key has no more)
    let (mut sent, mut had) = (0, 0);
    for (k, refused) in [("k", 1), ("j", 2)] {
        n.conns.get_mut(&t).unwrap().end = key("t", k);
        while over(&n) < refused {
            let c = moves_on(&far, &"g".repeat(250));
            n.frame(t, Frame::new(Kind::Control, 7, c.into()));
            sent += 1;
            assert!(sent < 100, "no rate");
        }
        assert!(k == "k" || sent == had + 1, "a rate of its own");
        had = sent;
    }
    until("they are answered", || {
        n.turn().unwrap();
        n.inflight == 0 && n.conns[&t].wire.queued == 0
    });
    let said: Vec<_> = (0..sent).map(|_| to.frame().unwrap()).collect();
    let refused = |f: &&Frame| f.body.windows(8).any(|w| w == b"the rate");
    assert_eq!(said.iter().filter(refused).count(), 2);
    let over = over(&n);
    let page = n.scrape(&Lags::default());
    let l = format!("leader0_token_over_rate_total{{token=\"t/\"}} {over}\n");
    assert!(page.contains(&l), "{l}");
    // (a token of the config may have the same prefix: neither is told without the other)
    let mut cfg = (*n.cfg).clone();
    let of = serde_json::json!({ "token": "x", "prefixes": ["t/"] });
    cfg.tokens = vec![serde_json::from_value(of).unwrap()];
    let cfg = std::mem::replace(&mut n.cfg, cfg.into());
    n.count.rated.insert(Payer::Token(0), [0, 5]);
    let page = n.scrape(&Lags::default());
    let l = format!(
        "leader0_token_over_rate_total{{token=\"t/\"}} {}\n",
        over + 5
    );
    assert!(page.contains(&l), "{l}");
    n.cfg = cfg;
    // (another tenant has its own)
    n.conns.get_mut(&t).unwrap().end = key("u", "k");
    let f = asked_of(&mut n, &mut to, t, Kind::Control, &moves_on("u/s", "g"));
    assert_eq!(f.kind, Kind::ControlResp);
    // one that may only read has a rate though nobody gave it one, and commits
    n.rates.clear();
    n.conns.get_mut(&t).unwrap().end = key("t", "r");
    let f = asked_of(&mut n, &mut to, t, Kind::Control, &moves_on("t/s", "g"));
    assert_eq!(f.kind, Kind::ControlResp);
    assert_eq!(n.rates.len(), 1);
}

/// Why: an operator sees which tenant sends the traffic, under its token's prefixes and never the
/// token itself (a secret, and `/metrics` is behind no token): a scoped token's appends are counted
/// under its prefixes, two tokens with the same prefixes together, and the unscoped token's under `*`.
#[test]
fn a_tenant_s_appends_are_counted_under_its_tokens_prefixes() {
    let token = |secret: &str| leader0_wire::serve::TokenConfig {
        token: secret.into(),
        prefixes: vec!["a/".into()],
        read: true,
        write: true,
        append_bytes_per_s: None,
    };
    let (_dir, mut n, mut to, t) = lone(|c| {
        c.tokens = vec![token("secret-one"), token("secret-two")];
    });
    until("it leads", || {
        n.turn().unwrap();
        n.caught && n.core.leads()
    });
    let l = log("a/s", "w", 1);
    let mut sent = 0u64;
    let (mut star, mut prefix) = (0u64, 0u64);
    // (the unscoped token first, under `*`; then each scoped token, with the same prefixes)
    for (end, unscoped) in [
        (End::Client, true),
        (End::Scoped(0), false),
        (End::Scoped(1), false),
    ] {
        n.conns.get_mut(&t).unwrap().end = end;
        let b = batch(&l, sent, 5, 0);
        if unscoped {
            star += b.len() as u64;
        } else {
            prefix += b.len() as u64;
        }
        sent += 5;
        let f = asked_of(&mut n, &mut to, t, Kind::Append, &encode_append(1, &b));
        assert_eq!(Ack::decode(f.body).unwrap().status, AckStatus::Ok);
    }
    let counts = |n: &mut Node, appends: u64, bytes: u64| {
        let page = n.scrape(&Lags::default());
        for (name, appends, bytes) in [("*", 1, star), ("a/", appends, bytes)] {
            for (what, n) in [("appends", appends), ("append_bytes", bytes)] {
                let l = format!("leader0_token_{what}_total{{token=\"{name}\"}} {n}\n");
                assert!(page.contains(&l), "{l}");
            }
        }
        assert!(!page.contains("secret"), "a part of a token");
    };
    counts(&mut n, 2, prefix);
    // (one frame: what is refused as it came, and as it is applied, is no traffic, whatever is beside it. One sent
    // again, whose answer was lost, is acknowledged once more, and counts as that)
    n.conns.get_mut(&t).unwrap().end = End::Scoped(0);
    let again = batch(&l, sent - 5, 5, 0);
    let many = [
        batch(&log("b/s", "w", 1), 0, 5, 0),
        batch(&log("a/s", "w", 0), 0, 5, 0),
        again.clone(),
    ];
    let many: Vec<_> = many.iter().map(|b| encode_append(1, b)).collect();
    let many = encode_append_many(&many);
    let f = asked_of(&mut n, &mut to, t, Kind::AppendMany, &many);
    let acks = decode_acks(f.body, 3).unwrap();
    let said: Vec<_> = acks.iter().map(|a| a.status).collect();
    use AckStatus::{Duplicate, Rejected};
    assert_eq!(said, [Rejected, Rejected, Duplicate]);
    counts(&mut n, 3, prefix + again.len() as u64);
}

/// Why: an owner's appends must be in the log as they were sent, and an operator may take a class's rate away
/// while some of them wait for their turn. The next went by those that waited.
#[test]
fn what_is_sent_once_a_rate_is_gone_is_behind_what_waits_under_it() {
    let (_dir, mut n, mut to, t) = lone_with(&["key:k", "slow:k"]);
    begin(&mut n, &mut to, t, &["t/s"]);
    n.conns.get_mut(&t).unwrap().end = key("t", "k");
    let had = n.core.wal.store.last();
    let mut sent = 0;
    let mut send = |n: &mut Node| {
        let c = moves_on("t/s", &format!("group{sent:03}"));
        n.frame(t, Frame::new(Kind::Control, 7, c.into()));
        sent += 1;
    };
    until("some wait", || {
        send(&mut n);
        n.waits.len() == 2
    });
    (n.core.table.edition.apply(b"fast:k", (1, 1)).unwrap()).unwrap();
    n.scope.take();
    send(&mut n);
    until("they are applied", || {
        n.turn().unwrap();
        n.inflight == 0
    });
    let new =
        (had + 1..=n.core.wal.store.last()).filter_map(|i| n.core.wal.store.entry(i).unwrap());
    let of = new.flat_map(|b| {
        let at = |b: &[u8], i: usize| b[i..].starts_with(b"group");
        let at = (0..b.len()).filter(|i| at(&b, *i)).collect::<Vec<_>>();
        at.into_iter()
            .map(move |i| String::from_utf8(b[i..i + 8].to_vec()).unwrap())
    });
    let sent: Vec<_> = (0..sent).map(|i| format!("group{i:03}")).collect();
    assert_eq!(of.collect::<Vec<_>>(), sent);
}

/// Why: the audit says "deleted" before the delete is logged. Had the rate its say between the two, a tenant that
/// writes at its rate would be told "ask again" with its stream still there, and have another such record for each time.
#[test]
fn a_delete_that_is_told_of_has_passed_its_rate() {
    use crate::edition::model::Names;
    let (_dir, mut n, mut to, t) = lone_with(&["key:k", "slow:k", "tell:t/s"]);
    begin(&mut n, &mut to, t, &["t/s", "t/r"]);
    let payer = key("t", "k").pays();
    n.conns.get_mut(&t).unwrap().end = key("t", "k");
    let c = Control::Delete {
        stream: "t/s".into(),
    };
    let c = serde_json::to_vec(&c).unwrap();
    n.frame(t, Frame::new(Kind::Control, 99, c.into()));
    // (what the tenant sends meanwhile takes all that its rate has: a commit is a quarter of a second's)
    let c = moves_on("t/r", &"g".repeat(250));
    for _ in 0..20 {
        n.frame(t, Frame::new(Kind::Control, 7, c.clone().into()));
    }
    assert!(n.count.rated[&payer][1] > 0);
    until("it is recorded", || {
        n.turn().unwrap();
        if n.inflight > 0 {
            n.frame(t, Frame::new(Kind::Control, 7, c.clone().into()));
        }
        let first = n.core.table.edition.any().downcast_ref::<Names>().unwrap();
        first.0.iter().any(|n| n.0 == "deletes t/s")
    });
    until("they are answered", || {
        n.turn().unwrap();
        n.inflight == 0 && n.conns[&t].wire.queued == 0
    });
    let said = loop {
        let f = to.frame().unwrap();
        if f.req_id == 99 {
            break f;
        }
    };
    let said = String::from_utf8_lossy(&said.body);
    assert!(said.contains("deleted"), "{said}");
}

/// Why: a key that may only read is given to who is trusted less. Where the tenant has no rate, its
/// positions have one, and the tenant's writers are not to wait behind them.
#[test]
fn a_key_that_only_reads_holds_up_no_writer_of_its_tenant() {
    let (_dir, mut n, mut to, t) = lone_with(&["key:k", "key:r", "reads:r"]);
    begin(&mut n, &mut to, t, &["t/s"]);
    n.conns.get_mut(&t).unwrap().end = key("t", "r");
    let c = moves_on("t/s", &"g".repeat(250));
    while n.waits.is_empty() {
        n.frame(t, Frame::new(Kind::Control, 7, c.clone().into()));
    }
    n.conns.get_mut(&t).unwrap().end = key("t", "k");
    let waits = n.waits.len();
    let had = n.core.waits().0;
    n.frame(t, Frame::new(Kind::Control, 8, c.into()));
    assert_eq!((n.waits.len(), n.core.waits().0), (waits, had + 1));
    // (they are in the same sum of `/metrics`)
    let readers = n.count.rated.keys().next().unwrap();
    assert_eq!(readers.prefix().unwrap(), "t/");
}

/// Why: a client may send the next request before the last is answered. What it writes after a delete is not to
/// go with it, though the delete has its record in the log first.
#[test]
fn a_write_sent_after_a_delete_is_not_taken_by_it() {
    let (_dir, mut n, mut to, t) = lone_with(&["tell:t/s"]);
    begin(&mut n, &mut to, t, &["t/s"]);
    let c = Control::Delete {
        stream: "t/s".into(),
    };
    let c = serde_json::to_vec(&c).unwrap();
    n.frame(t, Frame::new(Kind::Control, 98, c.into()));
    let b = encode_append(1, &batch(&log("t/s", "w", 2), 0, 5, 0));
    n.frame(t, Frame::new(Kind::Append, 99, b));
    until("they are answered", || {
        n.turn().unwrap();
        n.inflight == 0 && n.conns[&t].wire.queued == 0
    });
    let mut got = [to.frame().unwrap(), to.frame().unwrap()];
    got.sort_by_key(|f| f.req_id);
    assert!(String::from_utf8_lossy(&got[0].body).contains("deleted"));
    let ack = Ack::decode(got[1].body.clone()).unwrap();
    let l = (n.core.table.get("t/s")).and_then(|s| s.log_of("w", 2).map(|l| l.next));
    assert_eq!((ack.status, l), (AckStatus::Ok, Some(5)));
}

/// Why: a stream has `LOGS_MAX` writer logs at most. One more writer is refused, and the node's log says why, for the
/// operator: else a producer that names each process anew is refused with no word of it.
#[test]
fn a_writer_past_a_stream_s_logs_is_refused_and_said() {
    let (_dir, mut n, mut to, _) = lone(|_| {});
    let writes = std::thread::spawn(move || {
        let many: Vec<_> = (0..crate::table::LOGS_MAX)
            .map(|i| encode_append(1, &batch(&log("s", &format!("w{i}"), 1), 0, 1, 0)))
            .collect();
        let f = to
            .ask(Kind::AppendMany, &encode_append_many(&many))
            .unwrap();
        assert_eq!(f.kind, Kind::Ack, "{}", String::from_utf8_lossy(&f.body));
        to.append(1, &batch(&log("s", "one-more", 1), 0, 1, 0))
            .status
    });
    until("it is answered", || {
        n.turn().unwrap();
        writes.is_finished()
    });
    assert_eq!(writes.join().unwrap(), AckStatus::Rejected);
    assert!(n.full.contains_key(&(u64::MAX - 1)));
}

/// Why: a reader's position goes on naming a log that the cell let go of, which holds nothing to read. Refused for
/// it, a tenant's reader could never commit again.
#[test]
fn a_position_may_name_a_log_that_went() {
    let (_dir, mut n, mut to, t) = lone_with(&["key:k"]);
    begin(&mut n, &mut to, t, &["t/s"]);
    let b = encode_append(1, &batch(&log("t/s", "w", 7), 0, 5, 0));
    asked_of(&mut n, &mut to, t, Kind::Append, &b);
    n.conns.get_mut(&t).unwrap().end = key("t", "k");
    let mut names = |n: &mut Node, writer: &str, epoch| {
        let c = commit(
            "t/s",
            "g",
            vec![(writer.into(), epoch, 2), ("w".into(), 7, 2)],
        );
        let c = serde_json::to_vec(&c).unwrap();
        asked_of(n, &mut to, t, Kind::Control, &c).kind
    };
    // (an older epoch goes as its writer starts again. A later one, or another's, is not there yet)
    assert_eq!(names(&mut n, "w", 6), Kind::ControlResp);
    assert_eq!(names(&mut n, "w", 8), Kind::Error);
    assert_eq!(names(&mut n, "v", 1), Kind::Error);
    n.core.table.streams[0].forgot = true;
    assert_eq!(names(&mut n, "v", 1), Kind::ControlResp);
    let key = ("g".to_string(), "t/s".to_string());
    let read: Vec<_> = n.core.table.position(&key).unwrap().0.1.iter().collect();
    assert_eq!(read, [("w", 7, 2)]);
}

/// Why: a key that was taken back writes nothing more, and what it sent may wait a second for its turn.
#[test]
fn what_waits_under_a_rate_is_not_written_for_a_key_taken_back() {
    let (_dir, mut n, mut to, t) = lone_with(&["key:k", "slow:k"]);
    begin(&mut n, &mut to, t, &["t/s"]);
    n.conns.get_mut(&t).unwrap().end = key("t", "k");
    for back in [false, true] {
        n.turns.clear();
        n.rates.clear();
        let c = moves_on("t/s", "g");
        // (one is taken at once, and the next waits)
        let mut sent = 0;
        until("one waits", || {
            n.frame(t, Frame::new(Kind::Control, 7, c.clone().into()));
            sent += 1;
            !n.waits.is_empty()
        });
        if back {
            (n.core.table.edition.apply(b"unkey:k", (1, 1)).unwrap()).unwrap();
            // (by no entry, as it is of any other)
            n.scope.take();
        }
        until("they are answered", || {
            n.turn().unwrap();
            n.inflight == 0 && n.conns[&t].wire.queued == 0
        });
        let all: Vec<_> = (0..sent).map(|_| to.frame().unwrap()).collect();
        let refused = all.iter().filter(|f| f.body.starts_with(b"forbidden"));
        assert_eq!(refused.count(), back as usize);
    }
}

/// Why: with shares the log holds what they promise only if all that is written is of one. A tenant made
/// since would write in the room of the streams that are no tenant's, and drop them.
#[test]
fn a_tenant_with_no_share_writes_nothing_once_others_have_one() {
    let of = [("u/".to_string(), 160_000)].into();
    let names = ["key:k", "tell:t/s"];
    let (_dir, mut n, mut to, t) = lone_sharing(&names, Shares::new(of, 1 << 20, 1));
    begin(&mut n, &mut to, t, &["t/s", "u/s"]);
    let delete = |s: &str| serde_json::to_vec(&Control::Delete { stream: s.into() }).unwrap();
    for (tenant, taken) in [("t", false), ("u", true)] {
        n.conns.get_mut(&t).unwrap().end = key(tenant, "k");
        let had = n.core.wal.store.last();
        let s = format!("{tenant}/s");
        let b = encode_append(1, &batch(&log(&s, "w", 1), 5, 1, 0));
        let f = asked_of(&mut n, &mut to, t, Kind::Append, &b);
        let status = Ack::decode(f.body).unwrap().status;
        assert_eq!(status == AckStatus::Ok, taken);
        for c in [moves_on(&s, "g"), delete(&s)] {
            let f = asked_of(&mut n, &mut to, t, Kind::Control, &c);
            let said = String::from_utf8_lossy(&f.body);
            assert_eq!(said.contains("tenant t/ has no share"), !taken, "{said}");
        }
        // (nor is the delete told of, which is not done)
        assert_eq!(n.core.wal.store.last() > had, taken);
    }
}

/// Why: an operator who comes to see why a cell is full of connections must get in, whoever has them.
#[test]
fn an_operator_gets_in_where_tenants_have_all_connections() {
    let (_dir, mut n, _to, t) = lone_with(&[]);
    let mut cfg = (*n.cfg).clone();
    cfg.max_conns = 32;
    n.cfg = cfg.into();
    let at = n.cfg.listen_tcp.unwrap();
    let _held: Vec<_> = (0..32).map(|_| TcpStream::connect(at).unwrap()).collect();
    until("they are taken in", || {
        n.turn().unwrap();
        n.conns.len() == 33
    });
    let all: Vec<usize> = n.strangers.all.iter().map(|s| s.0).collect();
    n.conns.get_mut(&t).unwrap().end = key("a", "k");
    for (i, t) in all[..30].iter().enumerate() {
        let of = ["a", "b", "c"][i % 3];
        assert!(n.welcome((*t, 1), key(of, "k")).is_ok(), "{i}");
    }
    let e = n.welcome((all[30], 1), key("d", "k")).unwrap_err();
    assert!(e.to_string().contains("too many connections"), "{e}");
    assert!(n.welcome((all[30], 1), End::Client).is_ok());
    assert!(n.welcome((all[31], 1), End::Client).is_err());
}

/// Why: a tenant's connections and long reads are its own trouble, by however many keys.
#[test]
fn a_tenant_s_keys_share_its_connections_and_its_reads_turn() {
    let (_dir, mut n, _to, t) = lone_with(&["key:k", "key:j"]);
    let mut cfg = (*n.cfg).clone();
    cfg.max_conns = 5;
    n.cfg = cfg.into();
    let at = n.cfg.listen_tcp.unwrap();
    let _held: Vec<_> = (0..4).map(|_| TcpStream::connect(at).unwrap()).collect();
    until("they are taken in", || {
        n.turn().unwrap();
        n.conns.len() == 5
    });
    let all: Vec<usize> = n.strangers.all.iter().map(|s| s.0).collect();
    n.conns.get_mut(&t).unwrap().end = key("t", "k");
    assert!(n.welcome((all[0], 1), key("t", "j")).is_ok());
    assert!(n.welcome((all[1], 1), key("t", "j")).is_ok());
    let e = n.welcome((all[2], 1), key("t", "k")).unwrap_err();
    assert!(e.to_string().contains("half of max_conns"), "{e}");
    assert!(n.welcome((all[3], 1), key("u", "k")).is_ok());
    // (what they have read is given to no thread here)
    n.jobs[0] = Jobs::new();
    for t in [t, all[0], all[3]] {
        let run: Run = Box::new(|_, _| anyhow::bail!("not run"));
        n.job(Who::Client((t, 1), vec![]), 0, run);
    }
    assert_eq!(
        n.jobs[0].lanes(),
        [key("t", "k").pays(), key("u", "k").pays()]
    );
}

/// Why: a thread reads for as long as a disk or a peer takes, and the key may be taken back meanwhile:
/// what it reads by then is not its any more.
#[test]
fn what_was_read_for_a_key_taken_back_meanwhile_is_not_given() {
    use crate::edition::{State as _, model::Names};
    crate::edition::model::of_the_tests();
    let (_dir, mut n, mut to, t) = lone(|_| {});
    n.conns.get_mut(&t).unwrap().end = End::Key(Presented::of("t", "k", [0; 32]).unwrap());
    let mut names = Names::default();
    for (name, given) in [("key:k", true), ("unkey:k", false)] {
        names.apply(name.as_bytes(), (1, 1)).unwrap().unwrap();
        n.core.table.edition = crate::edition::load(&names.save()).unwrap();
        let read = || Got::Frame(Kind::Batches, vec![Bytes::from_static(b"read")]);
        n.got(Who::Client((t, 7), vec![]), n.by(), Ok(read()));
        until("it is answered", || {
            n.turn().unwrap();
            n.conns[&t].wire.queued == 0
        });
        let f = to.answer(7).unwrap();
        assert_eq!(
            (f.kind == Kind::Batches, &f.body[..] == b"read"),
            (given, given)
        );
        assert_eq!(f.body.starts_with(b"forbidden"), !given);
    }
}

/// Why: whoever deleted a tenant, or moved it away, tells its customer that nobody reads it: nor does who
/// asked just before, and waits for a disk or a peer.
#[test]
fn what_is_hidden_while_a_thread_reads_it_is_not_given() {
    use crate::edition::{State as _, model::Names};
    use crate::mv::{Mark, Marks, Phase};
    use crate::serve::MOVING;
    crate::edition::model::of_the_tests();
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let (l, stream) = (log("a", "w", 1), || "a".to_string());
    // (so much that the first is in a segment on disk: what is in memory is read at once)
    for i in 0..40 {
        let b = big(&l, i, 100_000);
        to.put(Kind::Append, &encode_append(1, &b)).unwrap();
        until("it is stored", || {
            n.turn().unwrap();
            (n.core.table.get("a")).is_some_and(|s| s.logs.iter().any(|l| l.next > i))
        });
    }
    let claim = OwnerReq::Claim {
        stream: "o".into(),
        epoch: 1,
    };
    to.put(Kind::Owner, &encode_owner(&claim, b"")).unwrap();
    until("they are answered", || {
        n.turn().unwrap();
        let s = n.core.table.get("o");
        let v = crate::read::View::of(&n.core.table, "a", |l| (0, l.next));
        s.is_some_and(|s| s.own.is_some()) && v.is_some_and(|v| v.on_disk())
    });
    let id = BatchId {
        log: l.clone(),
        first_seq: 0,
    };
    let asks = [
        all_of("a"),
        Control::Read {
            stream: stream(),
            from_time_us: 0,
            limit: 9,
        },
        Control::FetchLog {
            log: l,
            from_seq: 0,
            max_bytes: 1 << 20,
            times: false,
            end: None,
        },
        Control::Fetch { ids: vec![id] },
        Control::Latest { stream: stream() },
        Control::Ends { stream: stream() },
        Control::CursorAt {
            stream: stream(),
            time_ms: 5,
            settled: false,
        },
    ];
    let asks = asks.map(|c| (Kind::Control, serde_json::to_vec(&c).unwrap()));
    let owners = [
        OwnerReq::Read {
            stream: "o".into(),
            epoch: 1,
            from: 0,
            max_bytes: 99,
        },
        OwnerReq::Control {
            stream: "o".into(),
            epoch: 1,
        },
    ];
    let owners = owners.map(|r| (Kind::Owner, encode_owner(&r, b"").to_vec()));
    // (the threads' jobs come here, and are done when the test says)
    let (tx, jobs) = std::sync::mpsc::channel();
    n.jobs[0] = Jobs::new();
    let taker = n.jobs[0].taker();
    std::thread::spawn(move || while taker.take(|j| drop(tx.send(j))) {});
    for (kind, body) in asks.into_iter().chain(owners) {
        let of = if kind == Kind::Owner { "o" } else { "a" };
        for by in ["nothing", "the edition", "a move"] {
            n.core.table.edition = Box::new(Names::default());
            n.core.table.marks = Marks::default();
            let id = to.put(kind, &body).unwrap();
            let mut job = None;
            let what = String::from_utf8_lossy(&body).into_owned();
            until(&format!("a thread has {what}"), || {
                n.turn().unwrap();
                job = jobs.try_recv().ok();
                job.is_some()
            });
            let (job, segs, store) = job.unwrap();
            match by {
                "the edition" => {
                    let mut names = Names::default();
                    let hide = format!("hide:{of}");
                    names.apply(hide.as_bytes(), (1, 1)).unwrap().unwrap();
                    n.core.table.edition = Box::new(names);
                }
                "a move" => {
                    let mark = Mark {
                        prefixes: vec![of.into()],
                        token: 1,
                        phase: Phase::Closed { born: 0 },
                    };
                    n.core.table.marks = Marks::from([(of.into(), mark)].into());
                }
                _ => {}
            }
            let got = (job.run)(&segs, &store);
            n.away -= 1;
            n.read_for(&job);
            n.got(job.who, job.by, got);
            until("it is answered", || {
                n.turn().unwrap();
                n.conns[&t].wire.queued == 0
            });
            let f = to.answer(id).unwrap();
            let said = String::from_utf8_lossy(&f.body[..f.body.len().min(200)]).into_owned();
            let why = match by {
                "the edition" => "the edition hides it",
                _ => MOVING,
            };
            assert_eq!(said.contains(why), by != "nothing", "{kind:?} {by}: {said}");
            // (an owner's client is told in its own words to ask again)
            let owner = kind == Kind::Owner && by == "a move";
            let told = f.kind == if owner { Kind::Owner } else { Kind::Error };
            assert!(by == "nothing" || told, "{:?}", f.kind);
        }
    }
}

/// Why: who is not let in yet may send without an end, and what a node that stops reads by then gets no
/// answer. What neither sent is read: it stays with who sent it.
#[test]
fn nothing_is_read_of_who_waits_for_a_key_nor_by_a_node_that_stops() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let asked = End::Asked(now(), 0);
    for (leaving, end, reads) in [
        (true, End::Client, false),
        (false, asked, false),
        (false, End::Client, true),
    ] {
        n.leaving = leaving;
        n.conns.get_mut(&t).unwrap().end = end;
        if !reads {
            to.put(Kind::Control, &serde_json::to_vec(&all_of("a")).unwrap())
                .unwrap();
        }
        let left = |n: &Node| n.conns[&t].wire.sock.peek(&mut [0]).is_ok();
        until("it is there", || left(&n));
        n.conns.get_mut(&t).unwrap().wire.readable = true;
        n.ready.push(t);
        n.read().unwrap();
        assert_eq!(left(&n), !reads);
    }
}

/// Why: a client may ask with a made-up key and go away, over and over: what it asked for goes with it,
/// or a cell with no majority asks for each again and again.
#[test]
fn what_a_key_waits_for_goes_with_its_connection() {
    crate::edition::model::of_the_tests();
    let (_dir, mut n, _to, _) = lone(|_| {});
    let mut to = To::bare(n.cfg.listen_tcp.unwrap());
    until("it is taken in", || {
        n.turn().unwrap();
        n.conns.len() == 2
    });
    let t = *n
        .conns
        .iter()
        .find(|c| matches!(c.1.end, End::New(_)))
        .unwrap()
        .0;
    let h = serde_json::json!({ "token": "pk_t_k_x", "protocol": PEER_PROTOCOL });
    n.greet(t, Frame::new(Kind::Hello, 1, h.to_string().into()))
        .unwrap();
    assert_eq!(n.parked.len(), 1);
    // (and one that is not answered goes in a while)
    for (secs, stays) in [(4, true), (6, false)] {
        let End::Asked(at, _) = &mut n.conns.get_mut(&t).unwrap().end else {
            panic!()
        };
        *at = now() - Duration::from_secs(secs);
        n.now = now();
        // (a tick alone: nothing is said of the key, as by a cell with no majority)
        n.tick(50).unwrap();
        assert_eq!(n.conns.contains_key(&t), stays);
    }
    assert!(n.parked.is_empty());
    assert!(to.frame().is_err());
}

/// Why: a delete is told of before it is done, and is not done if it cannot be: a tenant reads who
/// deleted what, or what is deleted is still there.
#[test]
fn a_delete_waits_for_what_is_to_be_logged_before_it() {
    crate::edition::model::of_the_tests();
    let cell = Cell::new(1, |_| {});
    let mut own = cell.to(0);
    let one = |s: &str| batch(&log(s, "w", 1), 0, 1, 0);
    let delete = |to: &mut To, s: &str| to.tell(&Control::Delete { stream: s.into() });
    for s in ["a", "b"] {
        assert_eq!(own.store(1, &one(s)), AckStatus::Ok);
    }
    let named = |to: &mut To| {
        let Ok(ControlResp::Tenants { tenants }) = to.tell(&Control::Tenants) else {
            panic!()
        };
        tenants
            .iter()
            .filter(|t| t.0.starts_with("deletes "))
            .count()
    };
    assert!(delete(&mut own, "a").is_ok());
    assert_eq!(named(&mut own), 0);
    assert_eq!(name_it(&mut own, "tell:b"), None);
    // (one that is refused is not told of)
    assert_eq!(name_it(&mut own, "tell:c"), None);
    assert_eq!(name_it(&mut own, "shut:c"), None);
    assert!(delete(&mut own, "c").is_err());
    assert_eq!(named(&mut own), 0);
    assert!(matches!(
        delete(&mut own, "b"),
        Ok(ControlResp::Deleted { epoch: 2 })
    ));
    assert_eq!(named(&mut own), 1);
    let m = |name: &str| cell.metric(0, &format!("leader0_{name}"));
    assert_eq!((m("control_leader_known"), m("control_leader")), (1, 1));
    assert_eq!(
        (m("control_terms_led_total"), m("control_rejoining")),
        (1, 0)
    );
    let still = (
        m("control_commit_wait_seconds"),
        m("control_confirm_age_seconds"),
    );
    assert_eq!(still, (0, 0));
    assert_eq!((m("audit_pending"), m("audit_records_total")), (0, 0));
    assert_eq!(name_it(&mut own, "note:d"), None);
    until("it is written", || m("audit_records_total") == 1);
    // (it is told once, in these tests, so the second is refused, and what came since is there)
    let again = batch(&log("b", "w", 2), 0, 1, 0);
    assert_eq!(own.store(1, &again), AckStatus::Ok);
    let e = delete(&mut own, "b").unwrap_err();
    assert!(e.contains("not recorded"), "{e}");
    assert_eq!(own.append(1, &again).status, AckStatus::Duplicate);
}

/// Why: an alert on a cell that takes no writes looks at how long the oldest has waited. A node that
/// waits and says 0 pages nobody.
#[test]
fn a_node_without_a_majority_says_how_long_its_writes_wait() {
    let since = now();
    let mut cell = Cell::new(3, |_| {});
    let one = batch(&log("a", "w", 1), 0, 1, 0);
    assert_eq!(cell.to(0).store(2, &one), AckStatus::Ok);
    let waits = |cell: &Cell| cell.metric(0, "leader0_control_commit_wait_seconds");
    assert_eq!(waits(&cell), 0);
    (1..3).for_each(|n| cell.stop(n));
    let next = encode_append(2, &batch(&log("a", "w", 1), 1, 1, 0));
    let mut to = cell.to(0);
    let mut said = 0;
    until("it waits, and says so", || {
        // (refused till the node knows again that the cell has room, and a client asks again)
        to.put(Kind::Append, &next).unwrap();
        said = waits(&cell);
        said > 0
    });
    // (in seconds, and no more of them than went by: it may have known who led for less than a tick, and
    // counts from its start then. A node reads its clock once a turn, so what came
    // in the middle of one is a little older to it)
    let went_by = now() - since + Duration::from_millis(100);
    assert!(Duration::from_secs(said) <= went_by, "{said}");
}

/// Why: who is not let in yet is not heard, and what it sent meanwhile may be no frame at all.
#[test]
fn what_a_key_s_holder_sends_is_looked_at_once_it_is_let_in() {
    crate::edition::model::of_the_tests();
    let (_dir, mut n, _to, _) = lone(|_| {});
    (n.core.table.edition.apply(b"key:k", (1, 1)).unwrap()).unwrap();
    let mut to = To::bare(n.cfg.listen_tcp.unwrap());
    let h = serde_json::json!({ "token": "pk_t_k_x", "protocol": PEER_PROTOCOL }).to_string();
    let mut b = (h.len() as u32 + 9).to_le_bytes().to_vec();
    b.push(Kind::Hello as u8);
    b.extend([1; 8]);
    b.extend(h.as_bytes());
    b.extend([0xff; 64]);
    to.s.write_all(&b).unwrap();
    let mut came = false;
    until("it is let in, then closed", || {
        n.turn().unwrap();
        came |= n.conns.len() == 2;
        came && n.conns.len() == 1
    });
    assert!(n.parked.is_empty());
}

/// Why: a key that has run out opens nothing, though this node's own clock is an hour behind.
#[test]
fn a_key_runs_out_by_the_cell_s_clock() {
    use crate::edition::{State as _, model::Names};
    let (_dir, mut n, _to, t) = lone(|_| {});
    let peer = |id| leader0_export::config::PeerConfig {
        group: None,
        id,
        domain: String::new(),
        addr: String::new(),
    };
    let mut cfg = (*n.cfg).clone();
    cfg.peers = [1, 2].map(peer).into();
    n.cfg = cfg.into();
    let end = End::Key(Presented::of("t", "k", [0; 32]).unwrap());
    n.conns.get_mut(&t).unwrap().end = end;
    let mut names = Names::default();
    names.apply(b"key:k", (1, 1)).unwrap().unwrap();
    // (it is good for half an hour)
    let ends = n.now_ms + 1_800_000;
    names.apply(b"ends:k", (2, ends)).unwrap().unwrap();
    n.core.table.edition = Box::new(names);
    assert!(n.may(t, leader0_wire::serve::Need::Read("t/s")));
    for id in [1, 2] {
        n.clocks.heard(id, n.now_ms + 3_600_000, n.mono);
    }
    assert!(!n.may(t, leader0_wire::serve::Need::Read("t/s")));
}

/// Why: a token's rate is the cell's, whichever node its appends come by: the leader is asked for each, and
/// several are on their way at once. One that is mixed up with another is never answered.
#[test]
fn appends_under_a_rate_are_each_answered_by_a_node_that_asks_the_leader() {
    let cell = Cell::new(3, |c| c.tokens[0].append_bytes_per_s = Some(100_000));
    let lead = leader(&cell, &[0, 1, 2]);
    for n in [(lead + 1) % 3, lead] {
        let mut to = cell.bare(n, 20).greeted("scoped");
        until("it takes appends", || {
            let b = batch(&log("a/0", &format!("first{n}"), 1), 0, 1, 0);
            to.append(1, &b).status != AckStatus::Unknown
        });
        // (in one frame: they are asked about before the leader answers the first)
        let many: Vec<_> = (0..8)
            .map(|i| encode_append(1, &batch(&log("a/1", &format!("w{n}{i}"), 1), 0, 1, 0)))
            .collect();
        let f = to
            .ask(Kind::AppendMany, &encode_append_many(&many))
            .unwrap();
        let acks = decode_acks(f.body, 8).unwrap();
        assert!(acks.len() == 8 && acks.iter().all(|a| a.status == AckStatus::Ok));
    }
}

/// Why: a node that is made a cell again alone, or has heard nobody yet, may have a clock that was reset.
/// What it stamps by it would be as much too old, and with it all that its streams keep.
#[test]
fn a_node_that_heard_no_majority_s_clock_does_not_go_back() {
    let (_dir, mut n, ..) = lone(|c| {
        let peer = |id| serde_json::json!({"id": id, "domain": "p", "addr": "tcp://127.0.0.1:1"});
        c.peers = serde_json::from_value(serde_json::json!([peer(1), peer(2)])).unwrap();
        c.peer_token = Some("p".into());
    });
    let last = n.now_ms + 1_000_000;
    n.core.table.left.ms = last;
    assert_eq!(n.times(), (0, last));
    n.clocks.heard(1, n.now_ms, n.mono);
    assert!(n.times().1 < last, "two of three are right");
}

/// Why: a tenant's age is said in its class alone, and holds with no limit in any node's config. A cell
/// that nobody writes to comes to rest: each entry is a sync on three disks, for good.
#[test]
fn a_tenant_s_age_hides_its_streams_on_every_node_and_then_the_cell_rests() {
    crate::edition::model::of_the_tests();
    let mut cell = Cell::new(3, |_| {});
    for s in ["a", "b"] {
        assert_eq!(
            cell.to(0).store(2, &batch(&log(s, "w", 1), 0, 1, 0)),
            AckStatus::Ok
        );
    }
    let read = |cell: &Cell, n: usize, s: &str| {
        let q = Control::ReadCursor {
            stream: s.into(),
            cursor: vec![],
            max_bytes: 1 << 20,
            times: false,
        };
        cell.to(n).read(&q).len()
    };
    until("both are read", || {
        [read(&cell, 2, "a"), read(&cell, 2, "b")] == [1, 1]
    });
    // (one that has an owner and nothing yet)
    let (stream, epoch) = ("c".into(), 1);
    let claimed = cell.to(0).own(&OwnerReq::Claim { stream, epoch }, &[]);
    assert!(matches!(claimed.unwrap().0, OwnerResp::Claimed { .. }));
    assert_eq!(name_it(&mut cell.to(1), "keep:a:300"), None);
    // (a tenant has no other record of its sessions than the list of them, here in pages of one)
    let names = |cell: &Cell, n: usize| {
        let mut all = vec![String::new()];
        loop {
            let after = all.last().unwrap().clone();
            let page = Control::Streams {
                prefix: String::new(),
                after: after.clone(),
                limit: 1,
                local: true,
                have: None,
            };
            let Ok(ControlResp::Streams { names, more, .. }) = cell.to(n).tell(&page) else {
                panic!("no list")
            };
            assert!(names.len() == 1 && names[0] > after, "{names:?}");
            all.extend(names);
            if !more {
                return all.split_off(1);
            }
        }
    };
    for n in 0..3 {
        until("it is past its age", || read(&cell, n, "a") == 0);
        assert_eq!(read(&cell, n, "b"), 1);
        assert_eq!(names(&cell, n), ["b", "c"]);
    }
    let applied = |cell: &Cell| cell.metric(0, "leader0_applied_entry");
    until("the cell rests", || {
        let was = applied(&cell);
        std::thread::sleep(Duration::from_millis(600));
        was == applied(&cell)
    });
    // (one that waits at a gap has no age till it shows; it is read then, and goes too)
    let of = |n| batch(&log("a", "w", 1), n, 1, 0);
    cell.to(0).waits(&of(2));
    std::thread::sleep(Duration::from_millis(700));
    let ids = vec![Batch::parse(of(2)).unwrap().id];
    let fetch = Control::Fetch { ids };
    until("it is there", || cell.to(2).read(&fetch) == [of(2)]);
    assert_eq!(names(&cell, 2), ["a", "b", "c"]);
    assert_eq!(cell.to(0).store(2, &of(1)), AckStatus::Ok);
    until("both are read", || read(&cell, 2, "a") == 2);
    until("it goes", || read(&cell, 2, "a") == 0);
    cell.stop(2);
    cell.start(2);
    until("it is as it was", || read(&cell, 2, "b") == 1);
    assert_eq!(read(&cell, 2, "a"), 0);
}

/// Why: a delete that this node gave the leader may be on its way still as the node starts over on a
/// peer's files, and the leader takes it up to when its time is over. Who is told sooner that nobody
/// knows writes again, and has that deleted.
#[test]
fn a_node_that_starts_over_answers_a_delete_no_sooner_than_its_time_is_over() {
    let (_dir, mut n, to, t) = lone(|_| {});
    let one = |n: &mut Node, kind, req| {
        let at = n.mono;
        n.core.submit(kind, vec![], "s".into(), req, at);
    };
    one(&mut n, op::Kind::Delete, Req::Delete((t, 7), 0));
    one(&mut n, op::Kind::Commit, Req::Commit((t, 8), 0));
    n.again().unwrap();
    assert_eq!(n.core.waits(), (1, 0));
    // (nor is it given to anyone again)
    until("it leads", || {
        n.turn().unwrap();
        n.core.leads()
    });
    assert_eq!(n.core.waits(), (1, 0));
    let over = n.mono + 1;
    assert_eq!(n.core.expire(over, 0).len(), 1);
    drop(to);
}

/// Why: what a client waits for holds its request and what the node keeps of each: counted as less,
/// many such reads together go past what a connection may hold.
#[test]
fn a_read_holds_its_request_and_what_is_kept_of_it() {
    let (_dir, mut n, _to, t) = lone(|_| {});
    n.size = 100;
    n.job(
        Who::Client((t, 1), vec![]),
        7,
        Box::new(|_, _| Ok(Got::Same(None))),
    );
    n.size = 0;
    assert_eq!(n.conns[&t].asks, 7 + 100 + HELD);
    until("it is answered", || {
        n.turn().unwrap();
        n.away == 0
    });
    assert_eq!(n.conns[&t].asks, 0);
}

/// Why: each feed that is behind reads a page at a time, as long as its connection has room, and the
/// room was looked at for each feed alone: 1,024 of one connection that reads nothing began 1,024 reads
/// at once, a GiB held before any of it was queued.
#[test]
fn the_feeds_of_a_connection_read_no_more_at_once_than_it_may_queue() {
    let (_dir, mut n, mut to, t) = lone(|_| {});
    let writes = std::thread::spawn(move || {
        assert_eq!(
            to.store(1, &batch(&log("s", "w", 1), 0, 1, 0)),
            AckStatus::Ok
        );
        to
    });
    until("it is written", || {
        n.turn().unwrap();
        writes.is_finished()
    });
    let _to = writes.join().unwrap();
    for i in 0..64 {
        let s = Subscribe {
            stream: "s".into(),
            cursor: vec![],
        };
        n.subscribe((t, 100 + i), s).unwrap();
    }
    n.catch_up();
    let reading = (n.feeds.values()).filter(|f| matches!(f.behind, Some((_, true))));
    // (each subscription's answer is queued too)
    let reading = reading.count();
    assert!((1..=FEED_OUT / FEED_READ).contains(&reading), "{reading}");
}

/// Why: what a payer holds is not lowered as its connections are closed, so once all of its that hold
/// something were, those that hold nothing came next: idle clients cut for reading too little.
/// Why: a cursor's size is the client's to choose, and every read and feed from it looks its logs up.
#[test]
fn a_cursor_of_more_writer_logs_than_a_reader_has_is_refused() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    to.store(1, &batch(&log("s", "w", 1), 0, 1, 0));
    let cursor = |n: usize| -> WireCursor { (0..n).map(|i| (format!("w{i}"), 1, 0)).collect() };
    let read = |n| Control::ReadCursor {
        stream: "s".into(),
        cursor: cursor(n),
        max_bytes: 1 << 20,
        times: false,
    };
    assert_eq!(to.read(&read(MAX_CURSOR_LOGS)).len(), 1);
    let why = to.tell(&read(MAX_CURSOR_LOGS + 1)).unwrap_err();
    assert!(why.contains("writer logs"), "{why}");
    for (n, taken) in [(MAX_CURSOR_LOGS, true), (MAX_CURSOR_LOGS + 1, false)] {
        let id = to.subscribe("s", cursor(n)).unwrap();
        let f = to.frame().unwrap();
        assert_eq!((f.req_id, f.kind != Kind::Error), (id, taken));
        // (and what the feed that was taken brings)
        if taken {
            to.pushed(id);
        }
    }
}

/// Why: a client that takes nothing of its answers holds their memory, and a node that stops is
/// held up by it, for as long as it likes to.
#[test]
fn a_client_that_takes_none_of_its_answer_is_dropped() {
    let cell = Cell::new(1, |c| {
        c.segment_size = 64 << 20;
        c.write_timeout_ms = 300;
    });
    fifteen(&cell, "s");
    let mut deaf = cell.to(0);
    for _ in 0..10 {
        deaf.put(Kind::Control, &whole("s")).unwrap();
    }
    std::thread::sleep(Duration::from_millis(100));
    until("it is dropped", || {
        cell.metric(0, "leader0_unsent_bytes") == 0
    });
    // (what the socket had is read, and then its end: not all that was asked)
    let got = std::iter::from_fn(|| deaf.frame().ok()).count();
    assert!(got < 10, "{got} answers");
}

/// Why: a byte-identical retry is a duplicate, also once the operator has made the segments smaller
/// than the batch: refused, its writer would take it for lost and write it under another name.
#[test]
fn a_batch_stored_under_larger_segments_is_a_duplicate_under_smaller_ones() {
    let mut cell = Cell::new(1, |c| c.segment_size = 4 << 20);
    let l = log("s", "w", 1);
    let large = big(&l, 0, 1_100_000);
    assert_eq!(cell.to(0).store(1, &large), AckStatus::Ok);
    cell.stop(0);
    cell.cfgs[0].segment_size = 1 << 20;
    cell.start(0);
    let mut to = cell.to(0);
    // (not `store`, which takes a duplicate after an unknown for the first try's)
    until("it says what it holds", || {
        let status = to.append(1, &large).status;
        status != AckStatus::Unknown && {
            assert_eq!(status, AckStatus::Duplicate);
            true
        }
    });
    assert_eq!(to.store(1, &big(&l, 0, 1_100_001)), AckStatus::Conflict);
    assert_eq!(to.store(1, &big(&l, 1, 1_100_000)), AckStatus::Rejected);
}

#[test]
fn a_client_that_holds_nothing_is_not_closed_for_it() {
    let (_dir, mut n, _to, idle) = lone(|_| {});
    let more: Vec<_> = (0..2).map(|_| dial(n.cfg.listen_tcp.unwrap())).collect();
    until("they are here", || {
        n.turn().unwrap();
        n.conns.len() == 1 + more.len()
    });
    let ts: Vec<usize> = n.conns.keys().copied().filter(|&t| t != idle).collect();
    for (t, end, asks) in [
        (idle, End::Scoped(0), 0),
        (ts[0], End::Scoped(0), 2 * ALL_OUT),
        (ts[1], End::Client, ALL_OUT + 1),
    ] {
        let c = n.conns.get_mut(&t).unwrap();
        (c.end, c.asks) = (end, asks);
    }
    n.shed();
    assert_eq!(n.conns.keys().copied().collect::<Vec<_>>(), [idle]);
}

/// Why: an operator reads how many streams there are in `status`: one that is not written to now is
/// still one.
#[test]
fn status_counts_the_streams_that_there_are() {
    let cell = Cell::new(1, |c| c.segment_size = 1 << 20);
    let mut to = cell.to(0);
    assert_eq!(
        to.store(1, &batch(&log("a", "w", 1), 0, 1, 0)),
        AckStatus::Ok
    );
    // (past a segment: `a` is no longer in the one that is filled; `b` may be)
    for i in 0..12 {
        assert_eq!(
            to.store(1, &big(&log("b", "w", 1), i, 200 << 10)),
            AckStatus::Ok
        );
    }
    let ControlResp::Status(s) = to.tell(&Control::Status).unwrap() else {
        panic!("no status")
    };
    assert_eq!(s.streams_hot + s.streams_dormant, 2);
    assert!(s.streams_dormant > 0);
}

/// Why: a client may ask for a batch by any sequence number, the last there is too: the node answers,
/// in a debug build as in any.
#[test]
fn a_fetch_of_the_last_sequence_number_is_answered() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    let l = log("a", "w", 1);
    let b = batch(&l, 0, 2, 0);
    assert_eq!(to.store(1, &b), AckStatus::Ok);
    let mut id = Batch::parse(b.clone()).unwrap().id;
    let mut other = id.clone();
    other.log = log("none", "w", 1);
    for seqs in [
        &[u64::MAX][..],
        &[0, u64::MAX],
        &[u64::MAX - 1, u64::MAX],
        &[1 << 63, 2],
    ] {
        for of in [&id, &other] {
            let ids = seqs
                .iter()
                .map(|&s| BatchId {
                    first_seq: s,
                    ..of.clone()
                })
                .collect();
            let got = to.read(&Control::Fetch { ids });
            assert_eq!(got.len(), (seqs[0] == 0 && of == &id) as usize, "{seqs:?}");
        }
    }
    id.first_seq = 0;
    assert_eq!(to.read(&Control::Fetch { ids: vec![id] }), [b]);
}

/// Why: who hears an error takes its feed for ended. A subscribe refused on a request that has a
/// feed left that feed sending, and its names counted, till the connection closed.
#[test]
fn a_subscribe_refused_ends_the_feed_of_its_request() {
    let cell = Cell::new(1, |_| {});
    let rows = |c: &Cell| c.metric(0, "leader0_streams");
    let mut to = cell.to(0);
    let id = to.subscribe("x", vec![]).unwrap();
    until("its row", || rows(&cell) == 1);
    let many = (0..4097).map(|e| ("w".to_string(), e, 1)).collect();
    to.id = id - 1;
    let s = Subscribe {
        stream: "x".into(),
        cursor: many,
    };
    let f = to
        .ask(Kind::Subscribe, &serde_json::to_vec(&s).unwrap())
        .unwrap();
    assert_eq!((f.kind, f.req_id), (Kind::Error, id));
    until("no row", || rows(&cell) == 0);
}

/// Why: a status names no more than `STATUS_LOGS` logs, and they are the first of all there are, in
/// their order, whatever order they were written in: an operator looks for a writer by its place.
#[test]
fn status_names_the_first_logs_in_their_order() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    for (s, w) in [("b", "w2"), ("b", "w1"), ("a", "w3"), ("b", "w0")] {
        assert_eq!(to.store(1, &batch(&log(s, w, 1), 0, 1, 0)), AckStatus::Ok);
    }
    let ControlResp::Status(s) = to.tell(&Control::Status).unwrap() else {
        panic!("no status")
    };
    let got: Vec<_> = (s.logs.iter())
        .map(|f| (&*f.log.stream, &*f.log.writer))
        .collect();
    assert_eq!(got, [("a", "w3"), ("b", "w0"), ("b", "w1"), ("b", "w2")]);
}

/// Why: a byte that is no text takes six in a read's answer, which is one frame: a node gives the
/// first events that fit, or refuses one that never would, and serves on.
#[test]
fn a_read_by_time_is_no_larger_than_a_frame() {
    let cell = Cell::new(1, |c| c.segment_size = 16 << 20);
    let mut to = cell.to(0);
    let zeros = |s: &str, first: u64, len: usize| {
        Batch::encode(&log(s, "w", 1), first, &[(first, &vec![0u8; len][..])]).unwrap()
    };
    for i in 0..6 {
        assert_eq!(to.store(1, &zeros("some", i, 1 << 20)), AckStatus::Ok);
    }
    assert_eq!(to.store(1, &zeros("one", 0, 4 << 20)), AckStatus::Ok);
    let read = |stream: &str| Control::Read {
        stream: stream.into(),
        from_time_us: 0,
        limit: 10,
    };
    let ControlResp::Read { events, .. } = to.tell(&read("some")).unwrap() else {
        panic!("not a read's answer")
    };
    let got: Vec<_> = events.iter().map(|e| e.seq).collect();
    assert_eq!(got, [0, 1]);
    let why = to.tell(&read("one")).unwrap_err();
    assert!(why.contains("too large for one answer"), "{why}");
}

/// Why: the leader refuses a write that its tenant's share has no room for, and so a retry of a batch
/// that was stored after the node that was asked looked: its producer may not have heard. That one is
/// told it is stored, and its tenant is not said to be full for it.
#[test]
fn a_retry_that_the_leader_refuses_for_its_share_is_told_it_is_stored() {
    let of = [("t/".to_string(), 4 << 20)].into();
    let (_dir, mut n, to, t) = lone_of(Shares::new(of, 1 << 20, 256 << 10), |c| {
        (c.segment_size, c.retention_ms) = (1 << 20, Some(1000));
        c.retention_bytes = Some(16 << 20);
    });
    until("it leads", || {
        n.turn().unwrap();
        n.core.leads()
    });
    let b = batch(&log("t/a", "w", 1), 0, 1, 0);
    let c = b.clone();
    let writes = std::thread::spawn(move || {
        let mut to = to;
        (to.store(1, &c), to)
    });
    until("it is written", || {
        n.turn().unwrap();
        writes.is_finished()
    });
    let (stored, mut to) = writes.join().unwrap();
    assert_eq!(stored, AckStatus::Ok);
    let refused = |batch: &Bytes| crate::core::Answer {
        req: Req::Append {
            frame: u64::MAX,
            at: 0,
            copies: 1,
            batch: batch.clone(),
        },
        idx: 0,
        ident: 0,
        done: Some(Done::Refused(Refusal::Share(1))),
    };
    // (as `put` had it in hand)
    let done = |n: &mut Node, a: crate::core::Answer<Req>| {
        n.inflight += a.req.len();
        n.done(a);
        assert_eq!(n.inflight, 0);
    };
    done(&mut n, refused(&b));
    assert!(n.full.is_empty(), "{:?}", n.full);
    done(&mut n, refused(&batch(&log("t/a", "w", 1), 1, 1, 0)));
    assert_eq!(n.full.len(), 1);
    // (an owner's too)
    let ask = |n: &mut Node, to: &mut To, r: &OwnerReq, b: &[u8]| {
        n.frame(t, Frame::new(Kind::Owner, 7, encode_owner(r, b)));
        until("it is answered", || {
            n.turn().unwrap();
            n.inflight == 0 && n.conns[&t].wire.queued == 0
        });
        String::from_utf8_lossy(&to.frame().unwrap().body).to_string()
    };
    let stream = || "t/o".to_string();
    let claim = OwnerReq::Claim {
        stream: stream(),
        epoch: 1,
    };
    ask(&mut n, &mut to, &claim, &[]);
    let r = OwnerReq::Append {
        stream: stream(),
        epoch: 1,
        expect: None,
        ckpt: false,
        told: false,
    };
    let own = batch(&log("t/o", OWNER, 1), 0, 1, 0);
    let said = ask(&mut n, &mut to, &r, &own);
    assert!(said.contains("Stored") || said.contains("stored"), "{said}");
    let mut a = refused(&own);
    a.req = Req::Own((t, 8), a.req.len(), own.clone());
    let said = n.full[&1].0;
    done(&mut n, a);
    assert_eq!(n.full[&1].0, said, "not said to be full for it");
    until("it is told", || {
        n.turn().unwrap();
        n.conns[&t].wire.queued == 0
    });
    let f = to.frame().unwrap();
    assert_eq!(f.req_id, 8);
    let said = String::from_utf8_lossy(&f.body).to_string();
    assert!(said.contains("Stored") || said.contains("stored"), "{said}");
}

/// Why: a start that applies much of its log again says how far it is, every so often, and no more
/// once it is done: the thread that says it ends with its replay, or a node holds one for each
/// start for as long as it runs.
#[test]
fn a_replay_says_how_far_it_is_till_it_ends() {
    for every in [Duration::ZERO, Duration::from_millis(2)] {
        let rec = Arc::new(Recovery::default());
        rec.phase("replay", "entries", 10);
        let ticks = report(rec.clone(), every);
        std::thread::sleep(Duration::from_millis(20));
        drop(ticks);
        until("its thread ends", || Arc::strong_count(&rec) == 1);
    }
}

/// Why: a node started again may find its directory held still by its run before, which lets go
/// of it as it ends. It waits for it so long, and then says that another holds it, not that its
/// files are bad.
#[test]
fn a_start_waits_so_long_for_the_directory_that_its_run_before_holds() {
    let dir = tempfile::tempdir().unwrap();
    let held = crate::core::lock(dir.path()).unwrap();
    let began = now();
    let e = hold(dir.path(), Duration::from_millis(50)).unwrap_err();
    assert!(
        now() - began >= Duration::from_millis(50),
        "it did not wait"
    );
    let e = format!("{e:#}");
    assert!(e.contains("another node holds this data directory"), "{e}");
    // (past the while that a look at the lock waits)
    let goes = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(1500));
        drop(held);
    });
    let began = now();
    hold(dir.path(), Duration::from_secs(20)).unwrap();
    assert!(
        now() - began >= Duration::from_millis(1400),
        "it did not wait"
    );
    goes.join().unwrap();
}

/// Why: a node whose log thread is gone (a panic on it ends the process, `panics`; this is the
/// belt over those braces) took writes it never synced: its loop sent the group to nobody, and
/// each client waited for ever, while reads were answered. Its send failing fences the node.
#[test]
fn a_node_whose_log_thread_is_gone_stops_at_its_first_write() {
    let (_dir, mut n, mut to, _t) = lone(|c| c.segment_size = 1 << 20);
    // (the receiver is dropped at once: no thread takes what is sent)
    n.writer = std::sync::mpsc::channel().0;
    let id = log("s", "w", 1);
    // (past what a small round hands in line)
    to.put(Kind::Append, &encode_append(1, &big(&id, 0, 4000)))
        .unwrap();
    let mut ended = None;
    for _ in 0..200 {
        if let Err(e) = n.turn() {
            ended = Some(e);
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    let e = ended.expect("the node went on");
    assert!(
        matches!(
            e.downcast_ref::<leader0_storage::Error>(),
            Some(leader0_storage::Error::Fatal(_))
        ),
        "{e:#}"
    );
}

/// Why: a node in a 256 MiB cgroup that held what `ALL_OUT` allows, 1 GiB, was killed by the kernel
/// under connections that each claimed a frame; what it holds for clients is an eighth of what it may use,
/// and never less than two frames, which one client may send.
#[test]
fn the_budget_for_clients_is_an_eighth_of_the_memory_the_node_may_use() {
    assert_eq!(budget(Some(512 << 20)), 64 << 20);
    assert_eq!(budget(Some(256 << 20)), 32 << 20);
    assert_eq!(budget(Some(1 << 40)), ALL_OUT, "never more than ALL_OUT");
    assert_eq!(budget(None), ALL_OUT, "no limit: ALL_OUT");
    assert_eq!(
        budget(Some(0)),
        2 * MAX_FRAME_BYTES,
        "a frame of the most is not shed"
    );
    assert_eq!(budget(Some(100 << 20)), 2 * MAX_FRAME_BYTES);
}

/// A node of 512 MiB (a bound of 64 MiB, and 32 MiB for one that pays), and `k` clients that said hello to it, not yet answered.
fn clients_of_a_small_node(k: usize) -> (tempfile::TempDir, Node, To, Vec<To>) {
    let (dir, mut n, to, _t) = lone(|_| {});
    n.size_to(Some(512 << 20));
    let at = to.sock.as_ref().unwrap().peer_addr().unwrap();
    let mut all = vec![];
    for i in 0..k {
        let mut c = To::bare(at);
        let h = serde_json::json!({ "token": "own", "protocol": PEER_PROTOCOL });
        let id = c.put(Kind::Hello, h.to_string().as_bytes()).unwrap();
        until("it is greeted", || {
            n.turn().unwrap();
            n.conns
                .values()
                .filter(|c| matches!(c.end, End::Client))
                .count()
                > i + 1
        });
        c.answer(id).unwrap();
        c.sock.as_ref().unwrap().set_nonblocking(true).unwrap();
        all.push(c);
    }
    (dir, n, to, all)
}

/// Gives `c` the head of a frame of `claim` bytes, and `body` bytes of it.
fn begin_frame(c: &mut To, claim: usize, body: usize) {
    use std::io::Write;
    c.s.write_all(&(claim as u32).to_le_bytes()).unwrap();
    c.s.write_all(&vec![0u8; body]).unwrap();
}

/// Why: the bound was kept by closing the client that held the most after reads were made, and a round
/// reads every connection that is ready: many that claim a large frame each took memory by a read of each
/// before any was closed, and the nearest to done were closed in turn, so that none finished. A frame
/// is reserved whole when its head is read; what does not fit waits in order and is not read.
#[test]
fn a_frame_that_does_not_fit_the_bound_waits_unread_and_is_let_in_in_order() {
    let (_dir, mut n, _to, mut all) = clients_of_a_small_node(5);
    // (15 MiB each: two fit in 32 MiB)
    for c in &mut all {
        begin_frame(c, 15 << 20, 1 << 20);
    }
    until("two are let in and three wait", || {
        n.turn().unwrap();
        n.waiters.len() == 3
    });
    assert_eq!(n.reserved, 30 << 20);
    // (each has its frame's room, once: grown by doubling it would copy, and hold, up to twice the frame)
    for c in n.conns.values().filter(|c| c.reserved > 0) {
        assert_eq!(c.wire.input.capacity(), 4 + (15 << 20));
    }
    // (and one that has begun none holds none)
    let idle = n.conns.values().filter(|c| c.reserved == 0 && !c.waiting);
    assert!(idle.clone().all(|c| c.due.is_none()));
    assert!(idle.count() >= 1);
    let waiting = |n: &Node| n.conns.values().filter(|c| c.waiting).count();
    assert_eq!(waiting(&n), 3);
    // (they are not asked for again: nothing spins)
    for _ in 0..20 {
        n.turn().unwrap();
        std::thread::sleep(Duration::from_millis(5));
    }
    n.ready.clear();
    n.turn().unwrap();
    assert!(n.ready.is_empty(), "{:?} are asked for again", n.ready);
    // (the first that was let in goes: the next in order is let in, and no other)
    let first = n
        .conns
        .iter()
        .find(|(_, c)| c.reserved > 0)
        .map(|(t, _)| *t)
        .unwrap();
    let next = n.waiters[0];
    n.close(first, "a test");
    assert_eq!(n.reserved, 30 << 20, "one went, the next came");
    assert!(n.conns[&next].reserved > 0 && !n.conns[&next].waiting);
    assert_eq!(n.waiters.len(), 2);
    // (one that waits and goes is none that waits)
    let last = *n.waiters.back().unwrap();
    n.close(last, "a test");
    assert_eq!(n.waiters.len(), 1);
    assert_eq!(n.reserved, 30 << 20);
}

/// Why: who waits and has gone was never found out, for it was not read: its bytes stayed held for good.
/// A waiter that hangs up is let go, and who is behind it comes in.
#[test]
fn a_client_that_waits_for_room_and_hangs_up_is_let_go() {
    let (_dir, mut n, _to, mut all) = clients_of_a_small_node(3);
    for c in &mut all {
        begin_frame(c, 15 << 20, 64 << 10);
    }
    until("two are let in", || {
        n.turn().unwrap();
        n.waiters.len() == 1
    });
    // (the first two go, and then the one that waits)
    let waiter = all.pop().unwrap();
    drop(waiter);
    until("it is let go", || {
        n.turn().unwrap();
        n.waiters.is_empty()
    });
    assert_eq!(n.reserved, 30 << 20);
    drop(all);
    until("all are let go and nothing is held", || {
        n.turn().unwrap();
        n.reserved == 0 && n.conns.len() == 1
    });
}

/// Why: a frame that was let in and trickles is due at once and not a byte later: a byte every few
/// seconds had the clock begin again, and a few such connections held the node's room from all.
#[test]
fn a_frame_that_trickles_is_closed_at_its_time() {
    use std::io::Write;
    let (_dir, mut n, _to, mut all) = clients_of_a_small_node(2);
    let mut slow = all.remove(0);
    begin_frame(&mut slow, 200 << 10, 0);
    let begun = now();
    let mut closed_at = None;
    while now() < begun + FRAME_FLOOR * 5 && closed_at.is_none() {
        let _ = slow.s.write_all(&[0]);
        std::thread::sleep(Duration::from_millis(10));
        n.turn().unwrap();
        if n.conns.len() == 2 {
            closed_at = Some(now() - begun);
        }
    }
    let at = closed_at.expect("it was not closed");
    assert!(at >= FRAME_FLOOR && at < FRAME_FLOOR * 3, "{at:?}");
    assert_eq!(n.reserved, 0);
}

/// Why: of six clients that send frames that do not fit together, one by one or in pieces, every one is
/// answered, and the one that goes on the way frees its room: the leader of the ready was a deadlock, for
/// the frames that were let in were left unfinished, and what was held was held for good.
#[test]
fn clients_sending_frames_that_do_not_fit_together_are_all_answered() {
    let (_dir, mut n, to, _) = clients_of_a_small_node(0);
    let at = to.sock.as_ref().unwrap().peer_addr().unwrap();
    let mut one = serde_json::to_vec(&all_of("s")).unwrap();
    one.resize(12 << 20, b' ');
    let small = serde_json::to_vec(&all_of("s")).unwrap();
    let sends: Vec<_> = (0..8)
        .map(|k| {
            let (body, small) = (one.clone(), small.clone());
            std::thread::spawn(move || {
                let mut c = To::new(at, "own");
                if k == 6 {
                    // (a seventh, whose request is small, does not wait for them)
                    let id = c.put(Kind::Control, &small).unwrap();
                    return c.answer(id).map(|_| ());
                }
                if k == 7 {
                    // (an eighth begins a frame and hangs up)
                    let _ = c.put_part(Kind::Control, &body, 1 << 20);
                    return Ok(());
                }
                if k % 2 == 0 {
                    let id = c.put(Kind::Control, &body).unwrap();
                    c.answer(id).map(|_| ())
                } else {
                    // (paced, in pieces of a MiB)
                    let id = c.put_paced(Kind::Control, &body, 1 << 20, Duration::from_millis(5));
                    c.answer(id).map(|_| ())
                }
            })
        })
        .collect();
    until("all are answered", || {
        n.turn().unwrap();
        sends.iter().all(|s| s.is_finished())
    });
    for s in sends {
        s.join().unwrap().unwrap();
    }
    until("nothing is held", || {
        n.turn().unwrap();
        n.reserved == 0 && n.waiters.is_empty()
    });
    // (and who finished its frame has no time to finish a frame in)
    assert!(n.conns.values().all(|c| c.due.is_none() && c.reserved == 0));
}

/// Why: a frame fits if it is alone, or what is held and it are no more than the bound.
#[test]
fn a_frame_fits_if_it_is_alone_or_with_what_is_held_it_is_within_the_bound() {
    assert!(fits(0, 100, 10), "alone, whatever it is");
    assert!(fits(5, 5, 10));
    assert!(!fits(5, 6, 10));
    assert!(!fits(10, 1, 10));
    assert!(fits(10, 0, 10));
}

/// Why: what a frame claims, and only more than a page's request is reserved.
#[test]
fn a_frame_reserves_what_it_claims_if_it_claims_more_than_a_pages_request() {
    let claim = |n: usize| (n as u32).to_le_bytes();
    assert_eq!(big_claim(&[]), None);
    assert_eq!(big_claim(&[1, 2, 3]), None);
    assert_eq!(big_claim(&claim(MAX_HELLO)), None);
    assert_eq!(big_claim(&claim(MAX_HELLO + 1)), Some(MAX_HELLO + 1));
    assert_eq!(big_claim(&claim(16 << 20)), Some(16 << 20));
    assert_eq!(big_claim(&claim(MAX_FRAME_BYTES)), Some(MAX_FRAME_BYTES));
    assert_eq!(
        big_claim(&claim(MAX_FRAME_BYTES + 1)),
        None,
        "refused when taken"
    );
    assert_eq!(big_claim(&claim(u32::MAX as usize)), None);
    assert_eq!(
        big_claim(&[0, 1, 0, 0, 9, 9]),
        None,
        "256 bytes, little endian"
    );
}

/// Why: a frame is due at a floor and a minimum rate from when it was let in, and who says nothing is
/// closed past its time: a stranger and a page's 5 seconds, a peer's 3, a client's frame by its due.
#[test]
fn a_frame_is_due_at_a_floor_and_a_rate_and_who_says_nothing_is_closed_past_its_time() {
    let n = now() + Duration::from_secs(100);
    assert_eq!(due_at(n, 1 << 20), n + FRAME_FLOOR + Duration::from_secs(4));
    assert_eq!(
        due_at(n, (16 << 20) + 5),
        n + FRAME_FLOOR + Duration::from_secs(64)
    );
    let ago = |s: u64| n - Duration::from_secs(s);
    for (end, heard, closed) in [
        (End::Http, ago(5), false),
        (End::Http, ago(6), true),
        (End::Peer(1), ago(3), false),
        (End::Peer(1), ago(4), true),
        (End::New(ago(5)), n, false),
        (End::New(ago(6)), n, true),
        (End::Dialled(1, ago(5)), n, false),
        (End::Dialled(1, ago(6)), n, true),
        (End::Client, ago(60), false),
    ] {
        assert_eq!(silent(&end, heard, None, n), closed, "{end:?}");
    }
    assert!(!silent(&End::Client, n, Some(n), n));
    assert!(silent(
        &End::Client,
        n,
        Some(n - Duration::from_millis(1)),
        n
    ));
    assert!(!silent(
        &End::Client,
        n,
        Some(n + Duration::from_secs(1)),
        n
    ));
}

/// Why: a producer of frames of one size, whose reads end mid-frame, kept the clock of the frame before:
/// the head of the next was the same claim, so it had nothing new to reserve, and it was closed as silent.
#[test]
fn a_client_that_streams_frames_of_one_size_is_not_closed_for_the_time_of_the_first() {
    use std::io::Write;
    let (_dir, mut n, _to, mut all) = clients_of_a_small_node(1);
    let c = &mut all[0];
    let mut one = (100u32 << 10).to_le_bytes().to_vec();
    one.push(Kind::Control as u8);
    one.extend(1u64.to_le_bytes());
    one.resize(4 + (100 << 10), 0);
    let begun = now();
    // (each write ends in the middle of a frame, for three times the floor)
    while now() < begun + FRAME_FLOOR * 3 {
        let _ = c.s.write_all(&one);
        let _ = c.s.write_all(&one[..one.len() / 2]);
        std::thread::sleep(Duration::from_millis(20));
        n.turn().unwrap();
        n.conns.values().for_each(|c| {
            assert!(c.due.is_none_or(|d| d > n.now), "closed: {:?}", c.due);
        });
        let _ = c.s.write_all(&one[one.len() / 2..]);
    }
    assert_eq!(n.conns.len(), 2, "it was closed");
}

/// Why: a client that finished a frame and began another of the size that was left, took the room that
/// was freed before the one that waited first: three that stream 8 MiB frames kept a 16 MiB frame out of
/// a bound of 32 MiB for good.
#[test]
fn room_that_is_freed_goes_to_who_waited_first() {
    let (_dir, mut n, _to, mut all) = clients_of_a_small_node(4);
    // (three hold 8 MiB each; the fourth claims 16 MiB and waits)
    for c in all.iter_mut().take(3) {
        begin_frame(c, 8 << 20, 1 << 10);
    }
    until("three are let in", || {
        n.turn().unwrap();
        n.reserved == 24 << 20
    });
    begin_frame(&mut all[3], 16 << 20, 1 << 10);
    until("it waits", || {
        n.turn().unwrap();
        n.waiters.len() == 1
    });
    let waiter = n.waiters[0];
    // (the first finishes its frame and begins another of 8 MiB: the room it frees is the waiter's)
    let first = n
        .conns
        .iter()
        .find(|(_, c)| c.reserved > 0)
        .map(|(t, _)| *t)
        .unwrap();
    let c = n.conns.get_mut(&first).unwrap();
    c.wire.input.clear();
    c.wire.input.extend_from_slice(&(8u32 << 20).to_le_bytes());
    n.reserved -= std::mem::take(&mut n.conns.get_mut(&first).unwrap().reserved);
    n.reserve(first);
    assert_eq!(
        n.conns[&waiter].reserved,
        16 << 20,
        "the first that waited is let in"
    );
    assert_eq!(n.waiters.iter().copied().collect::<Vec<_>>(), vec![first]);
}

/// Why: a connection that has the head of a big frame and waits for room had read up to a megabyte past
/// it before it was held back: 200 of them held 200 MiB outside the bound. While any waits, a client that
/// holds no room reads no more than a page.
#[test]
fn what_waiters_hold_is_a_head_and_a_page_each() {
    let (_dir, mut n, _to, mut all) = clients_of_a_small_node(8);
    for c in &mut all {
        begin_frame(c, 15 << 20, 1 << 20);
    }
    until("two are let in and the rest wait", || {
        n.turn().unwrap();
        n.waiters.len() == 6
    });
    for _ in 0..50 {
        n.turn().unwrap();
        std::thread::sleep(Duration::from_millis(2));
    }
    let held = |w: bool| -> usize {
        (n.conns.values())
            .filter(|c| c.waiting == w && c.of_client())
            .map(|c| c.wire.text().len())
            .sum()
    };
    assert!(held(true) <= 6 * MAX_HELLO, "waiters hold {}", held(true));
}

/// Why: while the node holds more than it takes (a disk or a quorum that stalls), clients are not read,
/// and a frame that was begun was due all the same: honest clients were closed mid-frame.
#[test]
fn a_frame_is_not_due_for_the_time_the_node_does_not_read() {
    let (_dir, mut n, _to, mut all) = clients_of_a_small_node(1);
    begin_frame(&mut all[0], 200 << 10, 0);
    until("it is let in", || {
        n.turn().unwrap();
        n.reserved > 0
    });
    let due = |n: &Node| n.conns.values().find_map(|c| c.due).unwrap();
    let was = due(&n);
    let tick = Duration::from_millis(500);
    n.defer_frames(tick);
    assert_eq!(due(&n), was, "the node reads");
    // (the loop itself stopped for longer than its tick: not for as long as it)
    n.defer_frames(Duration::from_secs(1));
    assert_eq!(due(&n), was, "a second is its tick's");
    n.defer_frames(Duration::from_secs(3));
    assert_eq!(due(&n), was + Duration::from_secs(3));
    // (the node holds more than it takes)
    n.inflight = IN_HAND + 1;
    n.defer_frames(tick);
    assert_eq!(due(&n), was + Duration::from_secs(3) + tick);
    n.inflight = 0;
    // (a client that is not read for it asks for more than the node gets to)
    n.conns.values_mut().for_each(|c| c.asks = CONN_OUT + 1);
    n.defer_frames(tick);
    assert_eq!(due(&n), was + Duration::from_secs(3) + tick * 2);
}

/// Why: a payer that claims frames and sends nothing held the whole bound, in the order it came: twelve
/// connections of one token that each sent the 4 bytes of a 16 MiB claim left another's request of 100 KiB
/// unread for as long as they held it, and a half-sent frame of each took 74 seconds.
#[test]
fn one_that_pays_has_no_more_than_half_the_bound_and_the_others_pass_it() {
    let (_dir, mut n, _to, mut all) = clients_of_a_small_node(12);
    for c in &mut all {
        begin_frame(c, 16 << 20, 0);
    }
    until("what fits is let in and the rest wait", || {
        n.turn().unwrap();
        n.waiters.len() == 10
    });
    assert_eq!(n.reserved, 32 << 20, "a half of the bound of 64 MiB");
    // (another that pays comes with a frame of 100 KiB: it is let in at once, past those that wait)
    let other = n.waiters.pop_back().unwrap();
    let c = n.conns.get_mut(&other).unwrap();
    (c.end, c.waiting) = (End::Scoped(7), false);
    c.wire.input.clear();
    c.wire
        .input
        .extend_from_slice(&(100u32 << 10).to_le_bytes());
    n.reserve(other);
    assert_eq!(
        n.conns[&other].reserved,
        100 << 10,
        "it passes those that wait"
    );
    assert_eq!(n.waiters.len(), 9);
}

/// Why: the order is kept where the bound is the node's and not the payer's: a frame that does not fit
/// the room that is left waits, and no later one is let in before it.
#[test]
fn a_frame_that_does_not_fit_the_room_that_is_left_is_not_passed() {
    let (_dir, mut n, _to, mut all) = clients_of_a_small_node(5);
    // (each of five pays for itself but the first two: 15 MiB each, of 64)
    let ts: Vec<usize> = n
        .conns
        .iter()
        .filter(|(_, c)| matches!(c.end, End::Client))
        .map(|(t, _)| *t)
        .collect();
    for (i, t) in ts.iter().enumerate().skip(2) {
        n.conns.get_mut(t).unwrap().end = End::Scoped(i);
    }
    for c in &mut all {
        begin_frame(c, 15 << 20, 1 << 10);
    }
    until("four are let in and one waits", || {
        n.turn().unwrap();
        n.reserved == 60 << 20 && n.waiters.len() == 1
    });
}

/// Why: those that waited and fit together are let in by one call, and what one that pays has been let in
/// for in it counts for the next of its own.
#[test]
fn what_one_that_pays_is_let_in_for_counts_in_the_call_that_lets_it_in() {
    let (_dir, mut n, _to, mut all) = clients_of_a_small_node(3);
    // (the bound is taken, so all three wait)
    n.reserved = 64 << 20;
    for c in &mut all {
        begin_frame(c, 15 << 20, 1 << 10);
    }
    until("all wait", || {
        n.turn().unwrap();
        n.waiters.len() == 3
    });
    n.reserved = 0;
    n.admit();
    // (two of 15 MiB are half the bound of 64 MiB, a third is more)
    assert_eq!((n.reserved, n.waiters.len()), (30 << 20, 1));
}

/// Why: a lookup of a peer's name that panicked sent nothing, and the loop, which skips a peer it
/// waits for (`dial`), never dialled it again before a restart. It is an answer that failed.
#[test]
fn a_name_lookup_that_panics_answers_as_one_that_failed() {
    let Back::Found(n, got) = looked_up(7, || panic!("the resolver")) else {
        panic!("not an answer of a lookup");
    };
    assert_eq!((n, got.is_err()), (7, true));
    let Back::Found(n, got) = looked_up(8, || Ok("127.0.0.1:1".parse().unwrap())) else {
        panic!("not an answer of a lookup");
    };
    assert_eq!((n, got.unwrap().port()), (8, 1));
}

/// Why: a frame of a payer that was past its half was judged by the room that is left first, and when
/// that was not enough it held up every other payer's behind it: the cap is looked at before the room.
#[test]
fn a_frame_of_a_payer_past_its_half_does_not_hold_up_the_others_for_the_room_that_is_left() {
    let (_dir, mut n, _to, mut all) = clients_of_a_small_node(4);
    n.size_to(Some(256 << 20)); // (a bound of 32 MiB, and 16 for one that pays)
    let ts: Vec<usize> = n
        .conns
        .iter()
        .filter(|(_, c)| matches!(c.end, End::Client))
        .map(|(t, _)| *t)
        .collect();
    let mut ts = ts;
    ts.sort_unstable();
    // (the first is the cell's own client, `to`)
    let ts: Vec<usize> = ts.split_off(ts.len() - 4);
    // (A is the first two, B the third, C the fourth)
    n.conns.get_mut(&ts[2]).unwrap().end = End::Scoped(1);
    n.conns.get_mut(&ts[3]).unwrap().end = End::Scoped(2);
    for (c, claim) in all
        .iter_mut()
        .zip([16 << 20, 16 << 20, 100 << 10, 100 << 10])
    {
        // (in the order they are sent: A's two, then B's and C's small ones)
        begin_frame(c, claim, 0);
        for _ in 0..30 {
            n.turn().unwrap();
        }
    }
    until("A and B are let in, and A's second waits", || {
        n.turn().unwrap();
        n.waiters.len() == 1
    });
    assert_eq!(
        n.reserved,
        (16 << 20) + (100 << 10) * 2,
        "C is let in past A's second"
    );
}

/// Why: a reader that holds no arena (a debugger opening one request) asks for one event of an extents
/// stream and is given the bytes that were sent, for an event of any size up to a frame: a few bytes, one of
/// several chunks, one that copies from the events before it. What is not an event is said: a sequence number
/// inside one is an error, and one past the log's end is no event here, not a gone one (rule `rebuilt`).
#[test]
fn a_cell_gives_back_each_event_of_an_extents_stream_as_it_was_sent() {
    use leader0_wire::chunks::chunks;
    use leader0_wire::extents::{Encoder, Extents};
    let cell = Cell::new(1, |c| {
        c.streams = [(
            "x/*".to_string(),
            serde_json::from_str::<StreamConfig>(r#"{"extents": true}"#).unwrap(),
        )]
        .into();
    });
    let mut to = cell.to(0);
    let bytes = |len: usize, salt: u64| {
        let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ salt;
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect::<Vec<u8>>()
    };
    let large = bytes(300_000, 1);
    let again = [&large[..40_000], b"and what is new"].concat();
    let events = [bytes(20_000, 0), large, again, b"small".to_vec()];
    let (mut enc, mut seq, mut firsts) = (Encoder::new(Extents::default()), 0, vec![]);
    let id = log("x/s", "w", 1);
    for e in &events {
        firsts.push(seq);
        for chunk in chunks(&enc.encode(seq, e).unwrap(), 100_000) {
            let b = Batch::encode(&id, seq, &[(seq, &chunk)]).unwrap();
            let a = to.append(1, &b);
            assert_eq!(a.status, AckStatus::Ok, "{seq} {} {a:?}", chunk.len());
            seq += 1;
        }
    }
    let ask = |to: &mut To, log: &LogId, seq: u64| {
        to.control(&Control::ReadEvent {
            log: log.clone(),
            seq,
        })
    };
    for (first, event) in firsts.iter().zip(&events) {
        let f = ask(&mut to, &id, *first).unwrap();
        assert_eq!(f.kind, Kind::Batches, "the event at {first}");
        assert_eq!(&f.body[..], &event[..], "the event at {first}");
    }
    // (the 300 kB event is several stored events: none but its first is an event's start)
    assert!(firsts[2] - firsts[1] > 1);
    let f = ask(&mut to, &id, firsts[1] + 1).unwrap();
    assert_eq!(f.kind, Kind::Error);
    assert!(String::from_utf8_lossy(&f.body).contains("not the start of an event"));
    for (log, seq) in [(&id, firsts[3] + 1), (&log("x/s", "none", 1), 0)] {
        let f = ask(&mut to, log, seq).unwrap();
        let r: ControlResp = serde_json::from_slice(&f.body).unwrap();
        assert!(matches!(r, ControlResp::Event { gone: false }), "{r:?}");
    }
}

/// Why: an operator (and a gateway's test) reads how many feeds a node opened from `/metrics`: a node's
/// subscribe requests are counted by their outcome, as `append` and `control` are, and a feed a node refuses
/// is an error, not an ok.
#[test]
fn a_node_counts_the_feeds_it_opened_and_the_ones_it_refused() {
    let cell = Cell::new(1, |_| {});
    let mut to = cell.to(0);
    let ok = "leader0_requests_total{kind=\"subscribe\",outcome=\"ok\"}";
    let bad = "leader0_requests_total{kind=\"subscribe\",outcome=\"error\"}";
    assert_eq!((cell.metric(0, ok), cell.metric(0, bad)), (0, 0));
    to.subscribe("s", vec![]).unwrap();
    until("it counted the feed", || cell.metric(0, ok) == 1);
    // (a stream of a name that is none: the feed ends with why, and is counted)
    to.subscribe("", vec![]).unwrap();
    until("it counted the refusal", || cell.metric(0, bad) == 1);
    assert_eq!(cell.metric(0, ok), 1);
}

/// Why: whether a stream is tiered is said by the node whose client opened it, by its class, and is from then
/// on a fact of the stream (`Stream::tier`): a restart with a config that lacks the
/// class takes it back from no stream, a class set later makes no stream that was opened before it tiered, and
/// it opens new ones so.
#[test]
fn a_tiered_class_says_so_of_the_streams_it_opens_and_no_config_after_takes_it_back() {
    let of = |json: &str| serde_json::from_str::<StreamConfig>(json).unwrap();
    let tiered = |c: &mut NodeConfig, class: &str| {
        c.streams = [(class.to_string(), of(r#"{"tier": true}"#))].into();
    };
    let (dir, mut n, mut to, t) = lone(|c| tiered(c, "x/*"));
    let append = |n: &mut Node, to: &mut To, t, id, stream: &str| {
        let b = batch(&log(stream, "w", 1), id, 1, 0);
        n.frame(t, Frame::new(Kind::Append, id, encode_append(1, &b)));
        until("it is answered", || {
            n.turn().unwrap();
            n.inflight == 0 && n.conns[&t].wire.queued == 0
        });
        assert_eq!(
            parse_frame_ack(&to.frame().unwrap()).unwrap().status,
            AckStatus::Ok
        );
    };
    until("it leads", || {
        n.turn().unwrap();
        n.core.leads()
    });
    append(&mut n, &mut to, t, 0, "x/s");
    append(&mut n, &mut to, t, 0, "y/old");
    let tier = |n: &Node, s: &str| n.core.table.get(s).map(|s| s.tier);
    assert_eq!(
        (tier(&n, "x/s"), tier(&n, "y/old")),
        (Some(true), Some(false))
    );
    // (a restart with the class gone, and another tiered)
    let mut c = (*n.cfg).clone();
    drop((n, to));
    tiered(&mut c, "y/*");
    let mut n = Node::new(c.clone(), Shares::default(), Arc::new(|| None), None).unwrap();
    let mut to = To::bare(c.listen_tcp.unwrap());
    let h = serde_json::json!({ "token": "own", "protocol": PEER_PROTOCOL });
    let id = to.put(Kind::Hello, h.to_string().as_bytes()).unwrap();
    until("it is greeted", || {
        n.turn().unwrap();
        n.conns.values().any(|c| matches!(c.end, End::Client))
    });
    to.answer(id).unwrap();
    let t = *n.conns.keys().next().unwrap();
    until("it leads", || {
        n.turn().unwrap();
        n.core.leads()
    });
    append(&mut n, &mut to, t, 1, "x/s");
    append(&mut n, &mut to, t, 1, "y/old");
    append(&mut n, &mut to, t, 0, "y/new");
    let got = ["x/s", "y/old", "y/new"].map(|s| tier(&n, s));
    assert_eq!(got, [Some(true), Some(false), Some(true)]);
    drop(dir);
}

/// Why: a tiered class is kept in the object store past its age on the disk, and read from there
/// (issue #497, T): one with no store to keep it in, or a store's age for a class that is not
/// tiered, would be a setting that does nothing, so each is refused by name. The archive's age of each
/// tiered class is the leader's to say (`Limits::remote`), and a class with none keeps it for good.
#[test]
fn a_tiered_class_needs_a_store_and_only_it_has_a_store_s_age() {
    let of = |json: &str| serde_json::from_str::<StreamConfig>(json).unwrap();
    let mut c = NodeConfig::single(0, "d", "/nowhere".into(), "own".into());
    (c.target_copies, c.retention_ms) = (1, Some(50));
    c.streams.insert(
        "x/*".into(),
        of(r#"{"tier": true, "remote_retention_ms": 9}"#),
    );
    c.streams.insert("y/*".into(), of(r#"{"tier": true}"#));
    let e = check(&c).unwrap_err().to_string();
    assert!(
        (e.contains("streams.x/*.tier") || e.contains("streams.y/*.tier"))
            && e.contains("object_store"),
        "{e}"
    );
    c.object_store =
        Some(serde_json::from_value(serde_json::json!({ "url": "file:///s" })).unwrap());
    check(&c).unwrap();
    assert_eq!(remotes(&c), [("x/*".to_string(), 9)].into());
    c.streams
        .insert("z/*".into(), of(r#"{"remote_retention_ms": 9}"#));
    let e = check(&c).unwrap_err().to_string();
    assert!(
        e.contains("streams.z/*.remote_retention_ms") && e.contains("tier"),
        "{e}"
    );
    c.streams
        .insert("z/*".into(), of(r#"{"extents": true, "tier": true}"#));
    let e = check(&c).unwrap_err().to_string();
    assert!(e.contains("streams.z/*") && e.contains("tiered"), "{e}");
    c.streams
        .insert("z/*".into(), of(r#"{"owned": true, "tier": true}"#));
    let e = check(&c).unwrap_err().to_string();
    assert!(
        e.contains("streams.z/*.owned") && e.contains("tiered"),
        "{e}"
    );
}

/// Why: once the disk's age took a tiered stream, a cursor from its start reads it all from the archive,
/// byte for byte and in order, through the node's own read path and its ranged GETs (`CellTier`'s
/// `cold_read`). The archive's packs are the only copy then.
#[test]
fn a_tiered_stream_the_disk_let_go_of_reads_whole_from_the_archive() {
    let store = tempfile::tempdir().unwrap();
    let url = format!("file://{}", store.path().display());
    let os: leader0_export::config::ObjectStoreConfig =
        serde_json::from_value(serde_json::json!({ "url": url })).unwrap();
    let put = crate::bucket::archive(&os).unwrap();
    let tiered: StreamConfig = serde_json::from_str(r#"{"tier": true}"#).unwrap();
    let cell = Cell::archived(
        1,
        |c| {
            c.object_store = Some(os.clone());
            (c.retention_ms, c.segment_size) = (Some(500), 64 << 10);
            c.streams = [("t/*".to_string(), tiered.clone())].into();
        },
        Some((300, put)),
    );
    let l = log("t/s", "w", 1);
    let all: Vec<Bytes> = (0..40).map(|i| big(&l, i, 4000)).collect();
    let mut to = cell.to(0);
    for b in &all {
        assert_eq!(to.store(1, b), AckStatus::Ok);
    }
    let fetch = Control::FetchLog {
        log: l.clone(),
        from_seq: 0,
        max_bytes: 1 << 20,
        times: false,
        end: None,
    };
    until("the disk holds none of it", || to.read(&fetch).is_empty());
    let mut got = vec![];
    loop {
        let next = got.last().map_or(0, |b: &Bytes| {
            Batch::parse(b.clone()).unwrap().id.first_seq + 1
        });
        let c = Control::ReadCursor {
            stream: "t/s".into(),
            cursor: vec![("w".into(), 1, next)],
            max_bytes: 64 << 10,
            times: false,
        };
        let more = to.read(&c);
        if more.is_empty() {
            break;
        }
        got.extend(more);
    }
    assert_eq!(got, all);
    // (and a feed from its start, as a client's tail: it is behind, and catches up through the archive)
    let mut tail = cell.to(0);
    let id = tail.subscribe("t/s", vec![]).unwrap();
    let fed: Vec<Bytes> = (0..all.len()).map(|_| tail.pushed(id)).collect();
    assert_eq!(fed, all);
}
