//! One process, all of whose threads run by one seed: a thread runs till it waits (for a socket, a
//! lock, a time, the disk), and the seed says who runs then, when, and what the network and the
//! disks do meanwhile. The code under it is as it ships: what it asks of the system (epoll, sockets,
//! clocks, threads, futexes, random numbers) comes here, for this binary has functions of libc's
//! names, as `disk` has the file calls'. Time is a number that goes on when nobody runs.
//!
//! A *host* is a machine: its threads, sockets and clock. A thread of a host that is killed never
//! runs again, wherever it waited; its files stay, or go as a power loss has them (`disk`).
//!
//! What it does not do: two threads never run at once, so what depends on the order of two memory
//! accesses is not tried; a thread is taken off only where it calls the system. The network is TCP
//! as its users see it: bytes of a connection come late, in pieces or not at all, and never out of
//! order or twice.
#![allow(unsafe_code)]
use rand::rngs::StdRng;
use rand::{Rng, RngCore, SeedableRng};
use std::cell::{Cell, UnsafeCell};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashSet, VecDeque};
use std::ffi::{c_int, c_long, c_void};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering::SeqCst};

pub const US: u64 = 1_000;
pub const MS: u64 = 1_000_000;
/// What the clocks say as the world begins: a wall clock's date, and a machine up for a while.
const WALL: u64 = 1_800_000_000_000 * MS;
const UP: u64 = 100_000 * MS;
/// A run of more is one that goes round and round.
const TURNS: u64 = 2_000_000;
const NEVER: u64 = u64::MAX;

// ---- the system itself ----

/// The system call, and what the kernel answers: a negative number is an error.
unsafe fn raw(n: c_long, a: [i64; 6]) -> i64 {
    let r: i64;
    // SAFETY: as the call itself is.
    unsafe {
        std::arch::asm!("syscall", inlateout("rax") n => r, in("rdi") a[0], in("rsi") a[1],
            in("rdx") a[2], in("r10") a[3], in("r8") a[4], in("r9") a[5],
            lateout("rcx") _, lateout("r11") _, options(nostack));
    }
    r
}
fn fail(e: c_int) -> i64 {
    // SAFETY: this thread's own `errno`.
    unsafe { *libc::__errno_location() = e };
    -1
}
/// The call as libc gives it.
unsafe fn sys(n: c_long, a: [i64; 6]) -> i64 {
    // SAFETY: as the call itself is.
    match unsafe { raw(n, a) } {
        r if (-4095..0).contains(&r) => fail(-r as c_int),
        r => r,
    }
}
macro_rules! sys {
    ($n:expr $(, $a:expr)*) => {{
        #[allow(unused_mut, unused_assignments)]
        let mut a = [0i64; 6];
        let mut _i = 0;
        $( a[_i] = $a as i64; _i += 1; )*
        #[allow(unused_unsafe)]
        // SAFETY: the call as it was asked for.
        unsafe { sys($n, a) }
    }};
}

// ---- where things are ----

/// The heap of the world's threads, at one address in every run: who waits for a lock is found by
/// where the lock is (`parking_lot`), and libc's heap goes by which threads were busy at once.
/// Everything else has libc's.
struct Heap;
thread_local! {
    /// What this thread asks for is not of the world's heap.
    static ASIDE: Cell<bool> = const { Cell::new(false) };
}
/// Whether it was so before.
pub fn aside(yes: bool) -> bool {
    ASIDE.replace(yes)
}
#[global_allocator]
static HEAP: Heap = Heap;
const HEAP_AT: usize = 0x1000_0000_0000;
const HEAP_LEN: usize = 1 << 40;
/// Up to where it is used; 0: there is none.
static HEAP_END: AtomicUsize = AtomicUsize::new(0);
/// What was let go of, by size: the last first. (One thread runs at a time)
static FREE: [AtomicUsize; 256] = [const { AtomicUsize::new(0) }; 256];

/// The size that `n` bytes take, four to a doubling, and its place in `FREE`.
fn class(n: usize) -> (usize, usize) {
    let n = n.max(64);
    let step = 1 << ((n - 1).ilog2() - 2);
    let n = n.next_multiple_of(step);
    let p = n.ilog2() as usize;
    (n, 4 * p + ((n >> (p - 2)) & 3))
}

fn heap() {
    let flags = libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE;
    // SAFETY: new pages, where there are none yet or not at all.
    let p = unsafe {
        libc::mmap(
            HEAP_AT as *mut c_void,
            HEAP_LEN,
            libc::PROT_READ | libc::PROT_WRITE,
            flags | libc::MAP_FIXED_NOREPLACE,
            -1,
            0,
        )
    };
    assert_eq!(p as usize, HEAP_AT, "no room for the world's heap");
    HEAP_END.store(HEAP_AT, SeqCst);
}

/// Thread `i`'s stack, with what it has of its own (`thread_local!`): locks are there too. Its end is
/// not mapped, for one that runs over.
const STACKS_AT: usize = 0x2000_0000_0000;
const STACK: usize = 16 << 20;
fn stack(i: usize, n: usize) -> *mut c_void {
    let n = n.next_multiple_of(4096);
    assert!(n < STACK, "a stack of {n} bytes");
    let at = STACKS_AT + (i + 1) * STACK - n;
    let flags = libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE;
    // SAFETY: new pages, where there are none yet or not at all.
    let p = unsafe {
        libc::mmap(
            at as *mut c_void,
            n,
            libc::PROT_READ | libc::PROT_WRITE,
            flags | libc::MAP_FIXED_NOREPLACE,
            -1,
            0,
        )
    };
    assert_eq!(p as usize, at, "no room for a stack");
    p
}
/// Threads that ended: the kernel's name of each, and its number. Their stacks go once the kernel
/// has none of that name.
fn stacks_gone(w: &mut World) {
    while let Some(&(tid, i)) = w.gone.front() {
        // SAFETY: it asks whether there is such a thread.
        if unsafe { libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, 0) } == 0 {
            return;
        }
        w.gone.pop_front();
        // SAFETY: the stack of a thread that is no more; not its descriptor, which who joins it reads.
        unsafe {
            libc::madvise(
                (STACKS_AT + i * STACK) as *mut c_void,
                STACK - (64 << 10),
                libc::MADV_DONTNEED,
            )
        };
    }
}

// SAFETY: a piece is given once till it is let go of, as large as was asked for, and at a
// multiple of the alignment.
unsafe impl std::alloc::GlobalAlloc for Heap {
    unsafe fn alloc(&self, l: std::alloc::Layout) -> *mut u8 {
        if ME.get() == 0 || ASIDE.get() || HEAP_END.load(SeqCst) == 0 || l.align() > 64 {
            // SAFETY: as it was asked for.
            return unsafe { std::alloc::System.alloc(l) };
        }
        let (n, c) = class(l.size());
        let p = FREE[c].load(SeqCst);
        if p != 0 {
            // SAFETY: a free piece begins with where the next one is.
            FREE[c].store(unsafe { *(p as *const usize) }, SeqCst);
            return p as *mut u8;
        }
        let p = HEAP_END.fetch_add(n.next_multiple_of(64), SeqCst);
        match p + n < HEAP_AT + HEAP_LEN {
            true => p as *mut u8,
            false => std::ptr::null_mut(),
        }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: std::alloc::Layout) {
        if !(HEAP_AT..HEAP_AT + HEAP_LEN).contains(&(p as usize)) {
            // SAFETY: it is one of that heap's.
            return unsafe { std::alloc::System.dealloc(p, l) };
        }
        // (by one that has no turn: it is never used again)
        if ME.get() != 0 {
            let c = class(l.size()).1;
            // SAFETY: a piece of 64 bytes at least, which is nobody's now.
            unsafe { *p.cast::<usize>() = FREE[c].load(SeqCst) };
            FREE[c].store(p as usize, SeqCst);
        }
    }
}

// ---- who runs ----

/// Threads of a run, ended ones too.
const MOST: usize = 1 << 17;
static ON: AtomicBool = AtomicBool::new(false);
static WORDS: [AtomicU32; MOST] = [const { AtomicU32::new(0) }; MOST];
thread_local! {
    /// This thread's number, from 1; 0: not of the world.
    static ME: Cell<usize> = const { Cell::new(0) };
}

struct Global(UnsafeCell<Option<World>>);
// SAFETY: `lock` lets one thread at a time at it.
unsafe impl Sync for Global {}
static WORLD: Global = Global(UnsafeCell::new(None));
static LOCK: AtomicBool = AtomicBool::new(false);

struct Guard;
fn lock() -> Guard {
    // (one thread runs at a time: only one that ends or begins is ever met here)
    let mut n = 0u64;
    while LOCK.swap(true, SeqCst) {
        std::hint::spin_loop();
        n += 1;
        if n > 1 << 31 {
            // (what panics with it held comes here from the panic's hook)
            out("a panic in the world itself, or its lock is lost\n");
            sys!(libc::SYS_exit_group, 4);
        }
    }
    Guard
}
impl Drop for Guard {
    fn drop(&mut self) {
        LOCK.store(false, SeqCst);
    }
}
impl std::ops::Deref for Guard {
    type Target = World;
    fn deref(&self) -> &World {
        // SAFETY: the lock is held.
        unsafe { (*WORLD.0.get()).as_ref().unwrap() }
    }
}
impl std::ops::DerefMut for Guard {
    fn deref_mut(&mut self) -> &mut World {
        // SAFETY: the lock is held.
        unsafe { (*WORLD.0.get()).as_mut().unwrap() }
    }
}

/// Whether this process is a world.
pub fn is_on() -> bool {
    ON.load(SeqCst)
}
/// The world, for a thread of it.
fn here() -> Option<(usize, Guard)> {
    let me = ME.get();
    (me != 0 && ON.load(SeqCst)).then(|| (me, lock()))
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum On {
    Time,
    Futex(usize),
    /// Something of this socket, or of what this epoll watches.
    Fd(c_int),
    Join(usize),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum State {
    Ready(u64),
    Runs,
    /// Till something comes, or till then at most.
    Waits(On, u64),
    Done,
}

struct Thread {
    host: usize,
    state: State,
    /// It waited its time out.
    late: bool,
    handle: u64,
}

#[derive(Clone, Default)]
struct Host {
    /// How far its wall clock is off, in ns.
    off: i64,
    /// How fast its clocks go, in millionths too much.
    ppm: i64,
    /// When that began, and what its clock of the time it is up said then: it never goes back.
    since: (u64, u64),
    /// Its process is stopped till then (SIGSTOP).
    paused: u64,
    /// Its machine has no power: nothing answers.
    dark: bool,
}

pub struct World {
    now: u64,
    rng: StdRng,
    threads: Vec<Thread>,
    live: Vec<usize>,
    hosts: Vec<Host>,
    socks: BTreeMap<c_int, Sock>,
    /// Files that are open, and by which host.
    files: BTreeMap<c_int, usize>,
    conns: Vec<Conn>,
    events: BinaryHeap<std::cmp::Reverse<(u64, u64)>>,
    what: BTreeMap<u64, Ev>,
    seq: u64,
    port: u16,
    /// Directions that carry nothing, and how long each takes at least and at most.
    cut: HashSet<(usize, usize)>,
    lag: BTreeMap<(usize, usize), (u64, u64)>,
    /// Bytes on their way in one direction of a connection, and not read there yet, at most.
    window: usize,
    pub said: Vec<(u64, usize, String)>,
    /// Of all that happened, in its order.
    trace: u64,
    gone: VecDeque<(c_int, usize)>,
    switches: u64,
    pub disk: DiskTime,
}

/// How long a disk takes: a sync, and now and then any other call.
#[derive(Clone, Copy, Default)]
pub struct DiskTime {
    pub sync: (u64, u64),
    /// One sync of so many stalls, for so long at most.
    pub stall: (u32, u64),
    pub other: f64,
}

impl World {
    fn note(&mut self, a: u64, b: u64) {
        let x = self.trace ^ self.now ^ a.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ b.rotate_left(32);
        self.trace = x.wrapping_mul(0xbf58_476d_1ce4_e5b9).rotate_left(29);
    }
    fn spend(&mut self, most: u64) {
        self.now += self.rng.random_range(1..=most);
    }
    fn at(&mut self, t: u64, e: Ev) {
        self.seq += 1;
        self.what.insert(self.seq, e);
        self.events.push(std::cmp::Reverse((t, self.seq)));
    }
    fn wake(&mut self, on: On, most: usize) -> usize {
        let is = |w: &World, i: usize| matches!(w.threads[i].state, State::Waits(o, _) if o == on);
        let mut who: Vec<usize> = self.live.iter().copied().filter(|&i| is(self, i)).collect();
        let mut n = 0;
        while n < most && !who.is_empty() {
            let i = who.remove(self.rng.random_range(0..who.len()));
            let at = self.now + self.rng.random_range(500..20 * US);
            self.threads[i].state = State::Ready(at);
            self.threads[i].late = false;
            n += 1;
        }
        n
    }
    /// The thread that runs next, once all that comes before it came.
    fn next(&mut self) -> usize {
        loop {
            let when = |i: usize| {
                let t = &self.threads[i];
                let at = match t.state {
                    State::Ready(at) => at,
                    State::Waits(_, until) => until,
                    _ => NEVER,
                };
                (at.max(self.hosts[t.host].paused * (at != NEVER) as u64), i)
            };
            let first = self
                .live
                .iter()
                .map(|&i| when(i))
                .min()
                .unwrap_or((NEVER, 0));
            if let Some(&std::cmp::Reverse((t, id))) = self.events.peek()
                && t <= first.0
            {
                self.events.pop();
                self.now = self.now.max(t);
                let e = self.what.remove(&id).unwrap();
                self.happens(e);
                continue;
            }
            if first.0 == NEVER {
                self.die("nobody can go on");
            }
            self.now = self.now.max(first.0);
            let t = &mut self.threads[first.1];
            t.late = matches!(t.state, State::Waits(..));
            t.state = State::Runs;
            self.note(first.1 as u64, 1);
            self.switches += 1;
            if self.switches > TURNS {
                self.die("too many turns");
            }
            return first.1;
        }
    }
    fn die(&self, why: &str) -> ! {
        let mut s = self.tail(60);
        s += &format!("\n{why}, at {} us\n", self.now / US);
        for &i in &self.live {
            let t = &self.threads[i];
            s += &format!("thread {i} of host {}: {:?}\n", t.host, t.state);
        }
        out(&s);
        sys!(libc::SYS_exit_group, 3);
        unreachable!()
    }
    pub fn tail(&self, n: usize) -> String {
        let from = self.said.len().saturating_sub(n);
        let line = |x: &(u64, usize, String)| format!("{:>10} us  {}: {}", x.0 / US, x.1, x.2);
        self.said[from..]
            .iter()
            .map(line)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

fn out(s: &str) {
    let mut b = s.as_bytes();
    while !b.is_empty() {
        let n = sys!(libc::SYS_write, 2, b.as_ptr(), b.len());
        if n <= 0 {
            return;
        }
        b = &b[n as usize..];
    }
}

fn hand(to: usize) {
    WORDS[to].store(1, SeqCst);
    sys!(
        libc::SYS_futex,
        WORDS[to].as_ptr(),
        libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG,
        1
    );
}
fn mine(me: usize) {
    while WORDS[me].swap(0, SeqCst) == 0 {
        sys!(
            libc::SYS_futex,
            WORDS[me].as_ptr(),
            libc::FUTEX_WAIT | libc::FUTEX_PRIVATE_FLAG,
            0,
            0
        );
    }
}

/// This thread waits: whether its time ran out.
fn wait(me: usize, mut w: Guard, state: State) -> bool {
    w.threads[me].state = state;
    let next = w.next();
    drop(w);
    if next != me {
        hand(next);
        mine(me);
    }
    lock().threads[me].late
}
/// Gives way for up to `most` ns.
fn step(me: usize, mut w: Guard, most: u64) {
    let at = w.now + w.rng.random_range(1..=most.max(1));
    wait(me, w, State::Ready(at));
}

// ---- the network ----

#[derive(Debug)]
enum Kind {
    Fresh,
    Listens {
        port: u16,
        queue: VecDeque<usize>,
    },
    /// Of connection `.0`, this side.
    Stream(usize, usize),
    Epoll {
        watch: BTreeMap<c_int, (u32, u64)>,
        ready: BTreeSet<c_int>,
    },
    Event(u64),
}
#[derive(Debug)]
struct Sock {
    host: usize,
    kind: Kind,
    async_: bool,
    read_in: u64,
    write_in: u64,
    port: u16,
}
#[derive(Default, Debug)]
struct Side {
    host: usize,
    port: u16,
    fd: Option<c_int>,
    input: VecDeque<u8>,
    /// Sent to it and not there yet.
    coming: usize,
    end: bool,
    /// The connection is broken: once what came is read, this.
    broken: Option<c_int>,
    open: bool,
    /// A write found no room.
    full: bool,
    shut: bool,
    /// The last that was sent to it comes then: nothing sent later comes sooner.
    last: u64,
    held: VecDeque<Ev>,
}
#[derive(Debug)]
struct Conn([Side; 2]);

#[derive(Debug)]
enum Ev {
    Syn(usize),
    Open(usize),
    Refused(usize),
    /// To a side of a connection.
    Bytes(usize, usize, Vec<u8>),
    End(usize, usize),
    Broken(usize, usize),
    Room(usize, usize),
    /// What a cut link held up.
    Again(usize, usize),
}

const IN: u32 = libc::EPOLLIN as u32;
const OUT: u32 = libc::EPOLLOUT as u32;
const OVER: u32 = (libc::EPOLLRDHUP | libc::EPOLLHUP | libc::EPOLLERR) as u32;

impl World {
    /// Something changed at `fd`: who watches it or waits at it hears of it.
    fn news(&mut self, fd: c_int) {
        let mut by = vec![];
        for (e, s) in &mut self.socks {
            if let Kind::Epoll { watch, ready } = &mut s.kind
                && watch.contains_key(&fd)
            {
                ready.insert(fd);
                by.push(*e);
            }
        }
        by.push(fd);
        by.into_iter()
            .for_each(|f| _ = self.wake(On::Fd(f), usize::MAX));
    }
    fn side(&mut self, c: usize, s: usize) -> &mut Side {
        &mut self.conns[c].0[s]
    }
    fn tell(&mut self, c: usize, s: usize) {
        if let Some(fd) = self.side(c, s).fd {
            self.news(fd);
        }
    }
    fn ready(&self, fd: c_int) -> u32 {
        match self.socks.get(&fd).map(|s| &s.kind) {
            Some(Kind::Listens { queue, .. }) if !queue.is_empty() => IN,
            Some(Kind::Event(n)) if *n > 0 => IN,
            Some(Kind::Stream(c, s)) => {
                let x = &self.conns[*c].0[*s];
                let mut r = 0;
                if !x.input.is_empty() || x.end || x.broken.is_some() {
                    r |= IN;
                }
                if x.broken.is_some() {
                    r |= OVER | OUT;
                }
                if x.end {
                    r |= libc::EPOLLRDHUP as u32;
                }
                if x.open && self.space(*c, 1 - *s) > 0 {
                    r |= OUT;
                }
                r
            }
            _ => 0,
        }
    }
    fn space(&self, c: usize, to: usize) -> usize {
        let x = &self.conns[c].0[to];
        self.window.saturating_sub(x.input.len() + x.coming)
    }
    /// When what is sent now to a side is there: not before what was sent before it.
    fn arrives(&mut self, c: usize, to: usize) -> u64 {
        let (a, b) = (self.conns[c].0[1 - to].host, self.conns[c].0[to].host);
        let (lo, hi) = self
            .lag
            .get(&(a, b))
            .copied()
            .unwrap_or((20 * US, 200 * US));
        let t = (self.now + self.rng.random_range(lo..=hi)).max(self.conns[c].0[to].last + 1);
        self.conns[c].0[to].last = t;
        t
    }
    fn is_cut(&self, c: usize, to: usize) -> bool {
        let (a, b) = (self.conns[c].0[1 - to].host, self.conns[c].0[to].host);
        self.cut.contains(&(a, b))
    }
    /// Where `e` goes, and whether it gets there now.
    fn way(&self, e: &Ev) -> ((usize, usize), bool) {
        let (c, to) = match *e {
            Ev::Syn(c) => (c, 1),
            Ev::Open(c) | Ev::Refused(c) => (c, 0),
            Ev::Bytes(c, s, _) | Ev::End(c, s) | Ev::Broken(c, s) | Ev::Room(c, s) => (c, s),
            Ev::Again(c, s) => (c, s),
        };
        let dark = matches!(e, Ev::Syn(_)) && self.hosts[self.conns[c].0[1].host].dark;
        ((c, to), !self.is_cut(c, to) && !dark)
    }
    /// What meets a link that carries nothing waits, and all that is sent after it: it is sent
    /// again, and comes in its order.
    fn happens(&mut self, e: Ev) {
        let ((c, to), goes) = self.way(&e);
        let again = (self.now / (20 * MS) + 1) * 20 * MS;
        if let Ev::Again(..) = e {
            while let Some(e) = self.side(c, to).held.pop_front() {
                if !self.way(&e).1 {
                    self.side(c, to).held.push_front(e);
                    return self.at(again, Ev::Again(c, to));
                }
                self.comes(e);
            }
        } else if goes && self.side(c, to).held.is_empty() {
            self.comes(e);
        } else {
            if self.side(c, to).held.is_empty() {
                self.at(again, Ev::Again(c, to));
            }
            self.side(c, to).held.push_back(e);
        }
    }
    fn comes(&mut self, e: Ev) {
        match e {
            Ev::Syn(c) => {
                let (host, port) = (self.side(c, 1).host, self.side(c, 1).port);
                let l = self.socks.iter().find(|(_, s)| {
                    s.host == host && matches!(&s.kind, Kind::Listens { port: p, .. } if *p == port)
                });
                let l = l.map(|l| *l.0);
                self.note(c as u64, 2);
                let t = self.arrives(c, 0);
                match l {
                    Some(fd) => {
                        self.side(c, 1).open = true;
                        if let Some(Kind::Listens { queue, .. }) =
                            self.socks.get_mut(&fd).map(|s| &mut s.kind)
                        {
                            queue.push_back(c);
                        }
                        self.news(fd);
                        self.at(t, Ev::Open(c));
                    }
                    None => self.at(t, Ev::Refused(c)),
                }
            }
            Ev::Open(c) => {
                self.side(c, 0).open = true;
                self.tell(c, 0);
            }
            Ev::Refused(c) => {
                self.side(c, 0).broken = Some(libc::ECONNREFUSED);
                self.tell(c, 0);
            }
            Ev::Bytes(c, s, b) => {
                self.note(c as u64, b.len() as u64);
                let dark = self.hosts[self.conns[c].0[s].host].dark;
                let x = self.side(c, s);
                x.coming -= b.len();
                if x.fd.is_none() && x.open && !self.waiting(c, s) && !dark {
                    // (nobody is there any more: it says so)
                    let t = self.arrives(c, 1 - s);
                    return self.at(t, Ev::Broken(c, 1 - s));
                }
                let x = self.side(c, s);
                if x.broken.is_none() {
                    x.input.extend(b);
                    self.tell(c, s);
                }
            }
            Ev::End(c, s) => {
                self.side(c, s).end = true;
                self.tell(c, s);
            }
            Ev::Broken(c, s) => {
                self.side(c, s).broken.get_or_insert(libc::ECONNRESET);
                self.tell(c, s);
            }
            Ev::Again(..) => {}
            Ev::Room(c, s) => {
                // (one sent before it was filled again is no news: its writer waits for the next)
                if self.space(c, 1 - s) > 0 {
                    self.side(c, s).full = false;
                    self.tell(c, s);
                }
            }
        }
    }
    /// The side is in a listener's queue, taken by nobody yet.
    fn waiting(&self, c: usize, s: usize) -> bool {
        s == 1
            && (self.socks.values())
                .any(|x| matches!(&x.kind, Kind::Listens { queue, .. } if queue.contains(&c)))
    }
    /// The side's process let go of it.
    fn drops(&mut self, c: usize, s: usize) {
        self.side(c, s).fd = None;
        if self.side(c, s).broken.is_some()
            || self.side(c, 1 - s).fd.is_none() && s == 1 && !self.side(c, 0).open
        {
            return;
        }
        let unread = !self.side(c, s).input.is_empty();
        let shut = self.side(c, s).shut;
        let t = self.arrives(c, 1 - s);
        match unread {
            true => self.at(t, Ev::Broken(c, 1 - s)),
            false if !shut => self.at(t, Ev::End(c, 1 - s)),
            false => {}
        }
    }
    fn close(&mut self, fd: c_int) {
        let Some(s) = self.socks.remove(&fd) else {
            return;
        };
        for x in self.socks.values_mut() {
            if let Kind::Epoll { watch, ready } = &mut x.kind {
                watch.remove(&fd);
                ready.remove(&fd);
            }
        }
        match s.kind {
            Kind::Stream(c, x) => self.drops(c, x),
            Kind::Listens { queue, .. } => queue.into_iter().for_each(|c| {
                let t = self.arrives(c, 0);
                self.at(t, Ev::Broken(c, 0));
            }),
            _ => {}
        }
        sys!(libc::SYS_close, fd);
    }
    fn made(&mut self, host: usize, kind: Kind, async_: bool) -> c_int {
        // (a number that no file gets)
        let fd = sys!(libc::SYS_eventfd2, 0, libc::EFD_CLOEXEC) as c_int;
        assert!(fd >= 0, "no fd");
        let s = Sock {
            host,
            kind,
            async_,
            read_in: NEVER,
            write_in: NEVER,
            port: 0,
        };
        self.socks.insert(fd, s);
        fd
    }
}

fn addr(p: *const libc::sockaddr) -> (usize, u16) {
    // SAFETY: the caller gives an address, IPv4's here alone.
    let a = unsafe { *p.cast::<libc::sockaddr_in>() };
    let ip = u32::from_be(a.sin_addr.s_addr);
    ((ip & 0xff) as usize, u16::from_be(a.sin_port))
}
unsafe fn put_addr(host: usize, port: u16, p: *mut libc::sockaddr, len: *mut libc::socklen_t) {
    if p.is_null() {
        return;
    }
    let a = libc::sockaddr_in {
        sin_family: libc::AF_INET as u16,
        sin_port: port.to_be(),
        sin_addr: libc::in_addr {
            s_addr: ip(host).to_be(),
        },
        sin_zero: [0; 8],
    };
    // SAFETY: the caller gives room for an address and says so.
    unsafe {
        *p.cast::<libc::sockaddr_in>() = a;
        *len = size_of::<libc::sockaddr_in>() as u32;
    }
}
fn ip(host: usize) -> u32 {
    0x0a00_0000 | host as u32
}
pub fn at(host: usize, port: u16) -> std::net::SocketAddr {
    (std::net::Ipv4Addr::from(ip(host)), port).into()
}

/// Whether `fd` is of this world, for a thread of it.
fn sock(fd: c_int) -> Option<(usize, Guard)> {
    let (me, w) = here()?;
    w.socks.contains_key(&fd).then_some((me, w))
}

fn receive(fd: c_int, buf: *mut c_void, n: usize) -> Option<i64> {
    let (me, mut w) = sock(fd)?;
    w.spend(2 * US);
    let s = &w.socks[&fd];
    let until = match s.read_in {
        NEVER => NEVER,
        t => w.now + t,
    };
    loop {
        let s = w.socks.get_mut(&fd).unwrap();
        let async_ = s.async_;
        match &mut s.kind {
            Kind::Event(k) => {
                if *k > 0 {
                    // SAFETY: an eventfd is read eight bytes at a time.
                    unsafe { *buf.cast::<u64>() = std::mem::take(k) };
                    return Some(8);
                }
            }
            &mut Kind::Stream(c, x) => {
                let side = w.side(c, x);
                if !side.input.is_empty() {
                    let k = n.min(side.input.len());
                    for (i, b) in side.input.drain(..k).enumerate() {
                        // SAFETY: the caller's buffer has `n` bytes.
                        unsafe { *buf.cast::<u8>().add(i) = b };
                    }
                    if w.side(c, 1 - x).full {
                        let t = w.arrives(c, 1 - x);
                        w.at(t, Ev::Room(c, 1 - x));
                    }
                    return Some(k as i64);
                }
                if let Some(e) = side.broken {
                    return Some(match std::mem::replace(&mut side.end, true) {
                        true => 0,
                        false => fail(e),
                    });
                }
                if side.end || n == 0 {
                    return Some(0);
                }
            }
            _ => return Some(fail(libc::ENOTCONN)),
        }
        if async_ {
            return Some(fail(libc::EAGAIN));
        }
        if wait(me, w, State::Waits(On::Fd(fd), until)) {
            return Some(fail(libc::EAGAIN));
        }
        w = lock();
    }
}

fn give(fd: c_int, parts: &[(*const u8, usize)]) -> Option<i64> {
    let (me, mut w) = sock(fd)?;
    w.spend(3 * US);
    let until = match w.socks[&fd].write_in {
        NEVER => NEVER,
        t => w.now + t,
    };
    loop {
        let s = w.socks.get_mut(&fd).unwrap();
        let async_ = s.async_;
        match &mut s.kind {
            Kind::Event(k) => {
                *k += 1;
                w.news(fd);
                return Some(8);
            }
            &mut Kind::Stream(c, x) => {
                if let Some(e) = w.side(c, x).broken {
                    let e = if e == libc::ECONNREFUSED {
                        e
                    } else {
                        libc::EPIPE
                    };
                    return Some(fail(e));
                }
                if w.side(c, x).shut {
                    return Some(fail(libc::EPIPE));
                }
                let space = w.space(c, 1 - x) * w.side(c, x).open as usize;
                if space > 0 {
                    // (now and then less than it could)
                    let most = match w.rng.random_bool(0.05) {
                        true => w.rng.random_range(1..=space),
                        false => space,
                    };
                    let mut b = vec![];
                    for &(p, n) in parts {
                        let n = n.min(most - b.len());
                        // SAFETY: the caller's buffers are as long as it says.
                        b.extend_from_slice(unsafe { std::slice::from_raw_parts(p, n) });
                    }
                    let n = b.len();
                    if n > 0 {
                        w.side(c, 1 - x).coming += n;
                        let t = w.arrives(c, 1 - x);
                        w.at(t, Ev::Bytes(c, 1 - x, b));
                    }
                    return Some(n as i64);
                }
                w.side(c, x).full = true;
            }
            _ => return Some(fail(libc::ENOTCONN)),
        }
        if async_ {
            return Some(fail(libc::EAGAIN));
        }
        if wait(me, w, State::Waits(On::Fd(fd), until)) {
            return Some(fail(libc::EAGAIN));
        }
        w = lock();
    }
}

// ---- the calls ----
// SAFETY (all of these): each takes what the libc function of its name takes, and does that system
// call with it, or what the world has in its place.

#[unsafe(no_mangle)]
unsafe extern "C" fn socket(d: c_int, t: c_int, p: c_int) -> c_int {
    match here() {
        None => sys!(libc::SYS_socket, d, t, p) as c_int,
        Some((me, mut w)) => {
            let host = w.threads[me].host;
            w.made(host, Kind::Fresh, t & libc::SOCK_NONBLOCK != 0)
        }
    }
}
#[unsafe(no_mangle)]
unsafe extern "C" fn bind(fd: c_int, a: *const libc::sockaddr, n: libc::socklen_t) -> c_int {
    let Some((_, mut w)) = sock(fd) else {
        return sys!(libc::SYS_bind, fd, a, n) as c_int;
    };
    let port = addr(a).1;
    let host = w.socks[&fd].host;
    if (w.socks.values())
        .any(|s| s.host == host && matches!(s.kind, Kind::Listens { port: p, .. } if p == port))
    {
        return fail(libc::EADDRINUSE) as c_int;
    }
    w.socks.get_mut(&fd).unwrap().port = port;
    0
}
#[unsafe(no_mangle)]
unsafe extern "C" fn listen(fd: c_int, n: c_int) -> c_int {
    let Some((_, mut w)) = sock(fd) else {
        return sys!(libc::SYS_listen, fd, n) as c_int;
    };
    let s = w.socks.get_mut(&fd).unwrap();
    s.kind = Kind::Listens {
        port: s.port,
        queue: VecDeque::new(),
    };
    0
}
#[unsafe(no_mangle)]
unsafe extern "C" fn accept4(
    fd: c_int,
    a: *mut libc::sockaddr,
    n: *mut libc::socklen_t,
    f: c_int,
) -> c_int {
    let Some((me, mut w)) = sock(fd) else {
        return sys!(libc::SYS_accept4, fd, a, n, f) as c_int;
    };
    loop {
        w.spend(2 * US);
        let s = w.socks.get_mut(&fd).unwrap();
        let (host, port, async_) = (s.host, s.port, s.async_);
        let Kind::Listens { queue, .. } = &mut s.kind else {
            return fail(libc::EINVAL) as c_int;
        };
        if let Some(c) = queue.pop_front() {
            let new = w.made(host, Kind::Stream(c, 1), f & libc::SOCK_NONBLOCK != 0);
            w.socks.get_mut(&new).unwrap().port = port;
            w.side(c, 1).fd = Some(new);
            let from = (w.side(c, 0).host, w.side(c, 0).port);
            // SAFETY: the caller's room for an address.
            unsafe { put_addr(from.0, from.1, a, n) };
            return new;
        }
        if async_ {
            return fail(libc::EAGAIN) as c_int;
        }
        wait(me, w, State::Waits(On::Fd(fd), NEVER));
        w = lock();
    }
}
#[unsafe(no_mangle)]
unsafe extern "C" fn connect(fd: c_int, a: *const libc::sockaddr, n: libc::socklen_t) -> c_int {
    let Some((me, mut w)) = sock(fd) else {
        return sys!(libc::SYS_connect, fd, a, n) as c_int;
    };
    let (to, port) = addr(a);
    w.port = w.port.checked_add(1).unwrap_or(20_000);
    let (host, own, async_) = (w.socks[&fd].host, w.port, w.socks[&fd].async_);
    let c = w.conns.len();
    let side = |host, port| Side {
        host,
        port,
        ..Side::default()
    };
    let near = Side {
        fd: Some(fd),
        ..side(host, own)
    };
    w.conns.push(Conn([near, side(to, port)]));
    let s = w.socks.get_mut(&fd).unwrap();
    (s.kind, s.port) = (Kind::Stream(c, 0), own);
    let t = w.arrives(c, 1);
    w.at(t, Ev::Syn(c));
    if async_ {
        return fail(libc::EINPROGRESS) as c_int;
    }
    loop {
        // (a name that does not answer: as long as Linux tries)
        let until = w.now + 127_000 * MS;
        let late = wait(me, w, State::Waits(On::Fd(fd), until));
        w = lock();
        if let Some(e) = w.side(c, 0).broken {
            return fail(e) as c_int;
        }
        if w.side(c, 0).open {
            return 0;
        }
        if late {
            return fail(libc::ETIMEDOUT) as c_int;
        }
    }
}
#[unsafe(no_mangle)]
unsafe extern "C" fn poll(p: *mut libc::pollfd, n: libc::nfds_t, ms: c_int) -> c_int {
    // SAFETY: the caller gives `n` of them.
    let fds = unsafe { std::slice::from_raw_parts_mut(p, n as usize) };
    let Some((me, mut w)) = fds.first().and_then(|f| sock(f.fd)) else {
        return sys!(libc::SYS_poll, p, n, ms) as c_int;
    };
    assert_eq!(fds.len(), 1, "one socket at a time is polled");
    let until = if ms < 0 {
        NEVER
    } else {
        w.now + ms as u64 * MS
    };
    loop {
        // (EPOLL* and POLL* are the same numbers)
        let r = w.ready(fds[0].fd) & (fds[0].events as u32 | OVER);
        if r != 0 || w.now >= until {
            fds[0].revents = r as i16;
            return (r != 0) as c_int;
        }
        wait(me, w, State::Waits(On::Fd(fds[0].fd), until));
        w = lock();
    }
}
#[unsafe(no_mangle)]
unsafe extern "C" fn read(fd: c_int, b: *mut c_void, n: usize) -> isize {
    receive(fd, b, n).unwrap_or_else(|| sys!(libc::SYS_read, fd, b, n)) as isize
}
#[unsafe(no_mangle)]
unsafe extern "C" fn recv(fd: c_int, b: *mut c_void, n: usize, f: c_int) -> isize {
    receive(fd, b, n).unwrap_or_else(|| sys!(libc::SYS_recvfrom, fd, b, n, f, 0, 0)) as isize
}
#[unsafe(no_mangle)]
unsafe extern "C" fn send(fd: c_int, b: *const c_void, n: usize, f: c_int) -> isize {
    give(fd, &[(b.cast(), n)]).unwrap_or_else(|| sys!(libc::SYS_sendto, fd, b, n, f, 0, 0)) as isize
}
#[unsafe(no_mangle)]
unsafe extern "C" fn writev(fd: c_int, v: *const libc::iovec, n: c_int) -> isize {
    if sock(fd).is_none() {
        return sys!(libc::SYS_writev, fd, v, n) as isize;
    }
    // SAFETY: the caller gives `n` of them.
    let v = unsafe { std::slice::from_raw_parts(v, n as usize) };
    let parts: Vec<_> = v
        .iter()
        .map(|x| (x.iov_base.cast_const().cast(), x.iov_len))
        .collect();
    give(fd, &parts).unwrap() as isize
}
#[unsafe(no_mangle)]
unsafe extern "C" fn shutdown(fd: c_int, how: c_int) -> c_int {
    let Some((_, mut w)) = sock(fd) else {
        return sys!(libc::SYS_shutdown, fd, how) as c_int;
    };
    if let Kind::Stream(c, x) = w.socks[&fd].kind
        && how != libc::SHUT_RD
        && !std::mem::replace(&mut w.side(c, x).shut, true)
    {
        let t = w.arrives(c, 1 - x);
        w.at(t, Ev::End(c, 1 - x));
    }
    0
}
#[unsafe(no_mangle)]
unsafe extern "C" fn close(fd: c_int) -> c_int {
    if let Some((_, mut w)) = here() {
        w.files.remove(&fd);
    }
    match sock(fd) {
        None => sys!(libc::SYS_close, fd) as c_int,
        Some((_, mut w)) => {
            w.close(fd);
            0
        }
    }
}
#[unsafe(no_mangle)]
unsafe extern "C" fn setsockopt(
    fd: c_int,
    l: c_int,
    k: c_int,
    v: *const c_void,
    n: libc::socklen_t,
) -> c_int {
    let Some((_, mut w)) = sock(fd) else {
        return sys!(libc::SYS_setsockopt, fd, l, k, v, n) as c_int;
    };
    if l == libc::SOL_SOCKET && [libc::SO_RCVTIMEO, libc::SO_SNDTIMEO].contains(&k) {
        // SAFETY: the option's value is a `timeval`.
        let t = unsafe { *v.cast::<libc::timeval>() };
        let ns = t.tv_sec as u64 * 1_000 * MS + t.tv_usec as u64 * US;
        let s = w.socks.get_mut(&fd).unwrap();
        let most = match k == libc::SO_RCVTIMEO {
            true => &mut s.read_in,
            false => &mut s.write_in,
        };
        *most = if ns == 0 { NEVER } else { ns };
    }
    0
}
#[unsafe(no_mangle)]
unsafe extern "C" fn getsockopt(
    fd: c_int,
    l: c_int,
    k: c_int,
    v: *mut c_void,
    n: *mut libc::socklen_t,
) -> c_int {
    let Some((_, mut w)) = sock(fd) else {
        return sys!(libc::SYS_getsockopt, fd, l, k, v, n) as c_int;
    };
    assert_eq!(
        (l, k),
        (libc::SOL_SOCKET, libc::SO_ERROR),
        "an option nobody has"
    );
    let e = match w.socks[&fd].kind {
        Kind::Stream(c, x) => w.side(c, x).broken.unwrap_or(0),
        _ => 0,
    };
    // SAFETY: the option's value is an `int`.
    unsafe { *v.cast::<c_int>() = e };
    0
}
#[unsafe(no_mangle)]
unsafe extern "C" fn getsockname(
    fd: c_int,
    a: *mut libc::sockaddr,
    n: *mut libc::socklen_t,
) -> c_int {
    let Some((_, w)) = sock(fd) else {
        return sys!(libc::SYS_getsockname, fd, a, n) as c_int;
    };
    let s = &w.socks[&fd];
    // SAFETY: the caller's room for an address.
    unsafe { put_addr(s.host, s.port, a, n) };
    0
}
#[unsafe(no_mangle)]
unsafe extern "C" fn ioctl(fd: c_int, k: libc::c_ulong, v: *mut c_int) -> c_int {
    let Some((_, mut w)) = sock(fd) else {
        return sys!(libc::SYS_ioctl, fd, k, v) as c_int;
    };
    assert_eq!(k, libc::FIONBIO as libc::c_ulong, "an ioctl nobody has");
    // SAFETY: the value is an `int`.
    w.socks.get_mut(&fd).unwrap().async_ = unsafe { *v } != 0;
    0
}
#[unsafe(no_mangle)]
unsafe extern "C" fn epoll_create1(f: c_int) -> c_int {
    match here() {
        None => sys!(libc::SYS_epoll_create1, f) as c_int,
        Some((me, mut w)) => {
            let host = w.threads[me].host;
            w.made(
                host,
                Kind::Epoll {
                    watch: BTreeMap::new(),
                    ready: BTreeSet::new(),
                },
                false,
            )
        }
    }
}
#[unsafe(no_mangle)]
unsafe extern "C" fn eventfd(n: libc::c_uint, f: c_int) -> c_int {
    match here() {
        None => sys!(libc::SYS_eventfd2, n, f) as c_int,
        Some((me, mut w)) => {
            let host = w.threads[me].host;
            w.made(host, Kind::Event(n as u64), f & libc::EFD_NONBLOCK != 0)
        }
    }
}
#[unsafe(no_mangle)]
unsafe extern "C" fn epoll_ctl(e: c_int, op: c_int, fd: c_int, v: *mut libc::epoll_event) -> c_int {
    let Some((_, mut w)) = sock(e) else {
        return sys!(libc::SYS_epoll_ctl, e, op, fd, v) as c_int;
    };
    let Kind::Epoll { watch, ready } = &mut w.socks.get_mut(&e).unwrap().kind else {
        return fail(libc::EINVAL) as c_int;
    };
    if op == libc::EPOLL_CTL_DEL {
        ready.remove(&fd);
        return if watch.remove(&fd).is_some() {
            0
        } else {
            fail(libc::ENOENT) as c_int
        };
    }
    // SAFETY: the caller gives the event.
    let x = unsafe { *v };
    watch.insert(fd, (x.events, x.u64));
    ready.insert(fd);
    0
}
#[unsafe(no_mangle)]
unsafe extern "C" fn epoll_wait(
    e: c_int,
    out: *mut libc::epoll_event,
    n: c_int,
    ms: c_int,
) -> c_int {
    let Some((me, mut w)) = sock(e) else {
        return sys!(libc::SYS_epoll_wait, e, out, n, ms) as c_int;
    };
    w.spend(3 * US);
    let until = if ms < 0 {
        NEVER
    } else {
        w.now + ms as u64 * MS
    };
    // (whoever polls lets others run)
    step(me, w, 2 * US);
    w = lock();
    loop {
        let Kind::Epoll { watch, ready } = &mut w.socks.get_mut(&e).unwrap().kind else {
            return fail(libc::EINVAL) as c_int;
        };
        let (all, watch) = (std::mem::take(ready), watch.clone());
        let mut got = vec![];
        for fd in all {
            let Some(&(want, data)) = watch.get(&fd) else {
                continue;
            };
            // (edges, as mio asks for: said once till there is news)
            let r = w.ready(fd) & (want | (libc::EPOLLHUP | libc::EPOLLERR) as u32);
            if r != 0 {
                got.push(libc::epoll_event {
                    events: r,
                    u64: data,
                });
            }
        }
        if !got.is_empty() {
            assert!(got.len() <= n as usize, "more events than are asked for");
            for i in (1..got.len()).rev() {
                let j = w.rng.random_range(0..=i);
                got.swap(i, j);
            }
            for (i, x) in got.iter().enumerate() {
                // SAFETY: the caller has room for `n`.
                unsafe { *out.add(i) = *x };
            }
            return got.len() as c_int;
        }
        if w.now >= until {
            return 0;
        }
        wait(me, w, State::Waits(On::Fd(e), until));
        w = lock();
    }
}

// ---- time ----

impl Host {
    fn own(&self, now: u64) -> u64 {
        let (at, own) = self.since;
        own + ((now - at) as u128 * (1_000_000 + self.ppm) as u128 / 1_000_000) as u64
    }
}

impl World {
    fn clock(&self, host: usize, wall: bool) -> u64 {
        let h = &self.hosts[host];
        let own = h.own(self.now) as i64;
        match wall {
            true => (WALL as i64 + own + h.off) as u64,
            false => UP + own as u64,
        }
    }
    /// When `ns` went by on a host's clock.
    fn after(&self, host: usize, ns: u64) -> u64 {
        let ppm = (1_000_000 + self.hosts[host].ppm) as u128;
        self.now + (ns as u128 * 1_000_000 / ppm) as u64
    }
}
fn ns(t: *const libc::timespec) -> u64 {
    // SAFETY: the caller gives a time.
    let t = unsafe { *t };
    (t.tv_sec as u64)
        .saturating_mul(1_000 * MS)
        .saturating_add(t.tv_nsec as u64)
}
#[unsafe(no_mangle)]
unsafe extern "C" fn clock_gettime(c: libc::clockid_t, t: *mut libc::timespec) -> c_int {
    let Some((me, mut w)) = here() else {
        return sys!(libc::SYS_clock_gettime, c, t) as c_int;
    };
    w.now += 50;
    let x = w.clock(
        w.threads[me].host,
        c == libc::CLOCK_REALTIME || c == libc::CLOCK_REALTIME_COARSE,
    );
    let ts = libc::timespec {
        tv_sec: (x / (1_000 * MS)) as i64,
        tv_nsec: (x % (1_000 * MS)) as i64,
    };
    // SAFETY: the caller's room for a time.
    unsafe { *t = ts };
    0
}
fn sleeps(c: libc::clockid_t, abs: bool, t: *const libc::timespec) -> Option<()> {
    let (me, mut w) = here()?;
    let host = w.threads[me].host;
    let for_ = match abs {
        true => ns(t).saturating_sub(w.clock(host, c == libc::CLOCK_REALTIME)),
        false => ns(t),
    };
    let until = w.after(host, for_) + w.rng.random_range(1..60 * US);
    wait(me, w, State::Waits(On::Time, until));
    Some(())
}
#[unsafe(no_mangle)]
unsafe extern "C" fn nanosleep(t: *const libc::timespec, r: *mut libc::timespec) -> c_int {
    match sleeps(libc::CLOCK_MONOTONIC, false, t) {
        None => sys!(libc::SYS_nanosleep, t, r) as c_int,
        Some(()) => 0,
    }
}
#[unsafe(no_mangle)]
unsafe extern "C" fn clock_nanosleep(
    c: libc::clockid_t,
    f: c_int,
    t: *const libc::timespec,
    r: *mut libc::timespec,
) -> c_int {
    match sleeps(c, f == libc::TIMER_ABSTIME, t) {
        // (it returns its error)
        // SAFETY: the call as it was asked for.
        None => -unsafe {
            raw(
                libc::SYS_clock_nanosleep,
                [c as i64, f as i64, t as i64, r as i64, 0, 0],
            )
        } as c_int,
        Some(()) => 0,
    }
}
#[unsafe(no_mangle)]
unsafe extern "C" fn sched_yield() -> c_int {
    match here() {
        None => sys!(libc::SYS_sched_yield) as c_int,
        Some((me, w)) => {
            step(me, w, 5 * US);
            0
        }
    }
}

// ---- threads, locks and chance ----

fn random(b: *mut u8, n: usize) -> Option<i64> {
    let (_, mut w) = here()?;
    // SAFETY: the caller has room for `n`.
    w.rng
        .fill_bytes(unsafe { std::slice::from_raw_parts_mut(b, n) });
    Some(n as i64)
}
#[unsafe(no_mangle)]
unsafe extern "C" fn getrandom(b: *mut c_void, n: usize, f: libc::c_uint) -> isize {
    random(b.cast(), n).unwrap_or_else(|| sys!(libc::SYS_getrandom, b, n, f)) as isize
}

fn futex(at: usize, op: c_int, val: u32, t: *const libc::timespec) -> Option<i64> {
    let clock = op & libc::FUTEX_CLOCK_REALTIME != 0;
    let op = op & !(libc::FUTEX_PRIVATE_FLAG | libc::FUTEX_CLOCK_REALTIME);
    match op {
        libc::FUTEX_WAIT | libc::FUTEX_WAIT_BITSET => {
            let (me, mut w) = here()?;
            // SAFETY: a futex is a word of the caller's.
            let is = unsafe { (*(at as *const AtomicU32)).load(SeqCst) };
            if is != val {
                return Some(fail(libc::EAGAIN));
            }
            w.spend(US);
            let host = w.threads[me].host;
            let until = match t.is_null() {
                true => NEVER,
                false if op == libc::FUTEX_WAIT => w.after(host, ns(t)),
                false => w.after(host, ns(t).saturating_sub(w.clock(host, clock))),
            };
            Some(match wait(me, w, State::Waits(On::Futex(at), until)) {
                true => fail(libc::ETIMEDOUT),
                false => 0,
            })
        }
        libc::FUTEX_WAKE | libc::FUTEX_WAKE_BITSET => {
            // (one that ends has no turn, and wakes who waits for it all the same)
            let mut w = ON.load(SeqCst).then(lock)?;
            let n = w.wake(On::Futex(at), val as i32 as usize);
            if n == 0 && ME.get() == 0 {
                return None;
            }
            Some(n as i64)
        }
        _ => {
            here()?;
            panic!("a futex call nobody has: {op}")
        }
    }
}
#[unsafe(no_mangle)]
unsafe extern "C" fn syscall(n: c_long, a: i64, b: i64, c: i64, d: i64, e: i64, f: i64) -> c_long {
    let own = match n {
        libc::SYS_futex => futex(a as usize, b as c_int, c as u32, d as *const _),
        libc::SYS_getrandom => random(a as *mut u8, b as usize),
        _ => None,
    };
    own.unwrap_or_else(|| sys!(n, a, b, c, d, e, f))
}

type Start = extern "C" fn(*mut c_void) -> *mut c_void;
type Create = unsafe extern "C" fn(
    *mut libc::pthread_t,
    *const libc::pthread_attr_t,
    Start,
    *mut c_void,
) -> c_int;
type Join = unsafe extern "C" fn(libc::pthread_t, *mut *mut c_void) -> c_int;
/// libc's own function of a name that is ours.
fn theirs(name: &std::ffi::CStr, at: &AtomicUsize) -> usize {
    if at.load(SeqCst) == 0 {
        // SAFETY: a name that ends.
        at.store(
            unsafe { libc::dlsym(libc::RTLD_NEXT, name.as_ptr()) } as usize,
            SeqCst,
        );
    }
    at.load(SeqCst)
}

/// Has `ends` called as a thread ends.
static LAST: AtomicU32 = AtomicU32::new(0);
fn last() {
    let mut k = 0;
    // SAFETY: `k` is a key to be made.
    let r = unsafe { libc::pthread_key_create(&mut k, Some(ends)) };
    assert_eq!(r, 0, "no key");
    LAST.store(k, SeqCst);
}
/// So many times: libc's last look at what a thread still has to drop.
const LOOKS: usize = 4;

extern "C" fn begins(p: *mut c_void) -> *mut c_void {
    let p = p.cast::<(usize, Start, usize)>();
    // SAFETY: `pthread_create`, below, gave it this.
    let me = unsafe { (*p).0 };
    mine(me);
    ME.set(me);
    // SAFETY: as above, and once. It is let go of in this thread's turn, as all is.
    let (_, start, arg) = *unsafe { Box::from_raw(p) };
    // (its turn ends when what it has of its own is dropped too: that goes to the one heap, and
    // where things are there is to be the same every time)
    // SAFETY: the key is made.
    unsafe { libc::pthread_setspecific(LAST.load(SeqCst), LOOKS as *const c_void) };
    start(arg as *mut c_void)
}
unsafe extern "C" fn ends(looks: *mut c_void) {
    if looks as usize > 1 {
        // (std drops a thread's own handle in such a call too, before this one or after it)
        // SAFETY: as in `begins`.
        unsafe { libc::pthread_setspecific(LAST.load(SeqCst), (looks as usize - 1) as *const _) };
        return;
    }
    let me = ME.replace(0);
    let mut w = lock();
    // SAFETY: it asks for this thread's name.
    w.gone.push_back((unsafe { libc::gettid() }, me));
    w.threads[me].state = State::Done;
    w.live.retain(|&i| i != me);
    w.wake(On::Join(me), usize::MAX);
    let next = w.next();
    drop(w);
    hand(next);
}
#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_create(
    t: *mut libc::pthread_t,
    a: *const libc::pthread_attr_t,
    f: Start,
    x: *mut c_void,
) -> c_int {
    static REAL: AtomicUsize = AtomicUsize::new(0);
    // SAFETY: it is libc's function of this name.
    let real: Create = unsafe { std::mem::transmute(theirs(c"pthread_create", &REAL)) };
    let Some((me, mut w)) = here() else {
        // SAFETY: as it was asked for.
        return unsafe { real(t, a, f, x) };
    };
    let i = w.threads.len();
    if i >= MOST {
        w.die("too many threads");
    }
    let host = w.threads[me].host;
    let at = w.now + w.rng.random_range(US..100 * US);
    w.threads.push(Thread {
        host,
        state: State::Ready(at),
        late: false,
        handle: 0,
    });
    w.live.push(i);
    let b = Box::into_raw(Box::new((i, f, x as usize)));
    stacks_gone(&mut w);
    // SAFETY: as it was asked for, but that it waits for its turn, and where its stack is.
    let r = unsafe {
        let (mut n, mut at): (usize, libc::pthread_attr_t) = (2 << 20, std::mem::zeroed());
        if !a.is_null() {
            libc::pthread_attr_getstacksize(a, &mut n);
        }
        libc::pthread_attr_init(&mut at);
        libc::pthread_attr_setstack(&mut at, stack(i, n), n.next_multiple_of(4096));
        let r = real(t, &at, begins, b.cast());
        libc::pthread_attr_destroy(&mut at);
        r
    };
    assert_eq!(r, 0, "no thread");
    // SAFETY: it was just made.
    w.threads[i].handle = unsafe { *t };
    0
}
/// std asks how large the guard of a thread's stack is, and stops at one that has none. Those of `stack`
/// have the pages that are not mapped, which libc does not know of.
#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_attr_getguardsize(
    a: *const libc::pthread_attr_t,
    n: *mut usize,
) -> c_int {
    static REAL: AtomicUsize = AtomicUsize::new(0);
    type Get = unsafe extern "C" fn(*const libc::pthread_attr_t, *mut usize) -> c_int;
    // SAFETY: it is libc's function of this name, asked as it was, and `n` is the caller's.
    unsafe {
        let r =
            std::mem::transmute::<usize, Get>(theirs(c"pthread_attr_getguardsize", &REAL))(a, n);
        *n = (*n).max(4096);
        r
    }
}
#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_join(t: libc::pthread_t, r: *mut *mut c_void) -> c_int {
    static REAL: AtomicUsize = AtomicUsize::new(0);
    if let Some((me, w)) = here()
        && let Some(i) = w.threads.iter().rposition(|x| x.handle == t && t != 0)
        && w.threads[i].state != State::Done
    {
        wait(me, w, State::Waits(On::Join(i), NEVER));
    }
    // SAFETY: it is libc's function of this name.
    let real: Join = unsafe { std::mem::transmute(theirs(c"pthread_join", &REAL)) };
    // SAFETY: as it was asked for: it ends without a turn.
    unsafe { real(t, r) }
}

// ---- the disk's time (`disk` calls these) ----

/// A sync takes a while, some of it before it is done, and some after.
pub fn syncs() {
    let Some((me, mut w)) = here() else { return };
    let (lo, hi) = w.disk.sync;
    let mut t = w.rng.random_range(lo..=hi.max(lo)) / 2;
    let (one, most) = w.disk.stall;
    if one > 0 && w.rng.random_range(0..one) == 0 {
        t += w.rng.random_range(0..=most);
    }
    step(me, w, t.max(1));
}
/// A file was opened, by a process that may be killed: its locks go with it then.
pub fn opens(fd: c_int) {
    if fd >= 0
        && let Some((me, mut w)) = here()
    {
        let host = w.threads[me].host;
        w.files.insert(fd, host);
    }
}
/// Any other call on a file may give way.
pub fn touches() {
    if let Some((me, mut w)) = here() {
        w.now += 500;
        let p = w.disk.other;
        if p > 0.0 && w.rng.random_bool(p) {
            step(me, w, 300 * US);
        }
    }
}
/// What is written to a socket, or said.
pub fn writes(fd: c_int, b: *const c_void, n: usize) -> Option<i64> {
    if fd == 2
        && let Some((me, mut w)) = here()
    {
        // SAFETY: the caller's buffer.
        let b = unsafe { std::slice::from_raw_parts(b.cast::<u8>(), n) };
        let (now, host) = (w.now, w.threads[me].host);
        let s = String::from_utf8_lossy(b).into_owned();
        // (a line comes in pieces)
        match w.said.last_mut() {
            Some(l) if l.1 == host && !l.2.ends_with('\n') => l.2 += &s,
            _ => w.said.push((now, host, s)),
        }
        return Some(n as i64);
    }
    give(fd, &[(b.cast(), n)])
}

// ---- what a run does with it ----

/// Runs `f` as the first thread of a world, on host 0.
pub fn begin(seed: u64, hosts: usize) {
    heap();
    last();
    let world = World {
        now: 0,
        rng: StdRng::seed_from_u64(seed),
        threads: vec![],
        live: vec![1],
        hosts: vec![Host::default(); hosts],
        socks: BTreeMap::new(),
        files: BTreeMap::new(),
        conns: vec![],
        events: BinaryHeap::new(),
        what: BTreeMap::new(),
        seq: 0,
        port: 20_000,
        cut: HashSet::new(),
        lag: BTreeMap::new(),
        window: 256 << 10,
        said: vec![],
        trace: seed,
        gone: VecDeque::new(),
        switches: 0,
        disk: DiskTime {
            sync: (50 * US, 500 * US),
            stall: (0, 0),
            other: 0.0,
        },
    };
    // SAFETY: no other thread is of the world yet.
    unsafe { *WORLD.0.get() = Some(world) };
    let mut w = lock();
    for _ in 0..2 {
        w.threads.push(Thread {
            host: 0,
            state: State::Runs,
            late: false,
            handle: 0,
        });
    }
    drop(w);
    ME.set(1);
    ON.store(true, SeqCst);
}

pub fn with<T>(f: impl FnOnce(&mut World) -> T) -> T {
    f(&mut lock())
}
/// The world's time, in ns.
pub fn now() -> u64 {
    lock().now
}
/// What came of a run, the same for the same seed.
pub fn trace() -> (u64, u64) {
    let w = lock();
    (w.trace, w.switches)
}
/// The threads that `f` makes are host `h`'s.
pub fn on<T>(h: usize, f: impl FnOnce() -> T) -> T {
    let me = ME.get();
    let was = std::mem::replace(&mut lock().threads[me].host, h);
    let r = f();
    lock().threads[me].host = was;
    r
}
/// The process of host `h` ends where it stands; with the power, nothing says so to who is
/// connected to it.
pub fn kill(h: usize, power: bool) {
    let mut w = lock();
    let dead: Vec<usize> = w
        .live
        .iter()
        .copied()
        .filter(|&i| w.threads[i].host == h)
        .collect();
    for i in dead {
        w.threads[i].state = State::Done;
        w.live.retain(|&x| x != i);
    }
    w.hosts[h].dark = power;
    w.hosts[h].paused = 0;
    let fds: Vec<c_int> = w
        .socks
        .iter()
        .filter(|s| s.1.host == h)
        .map(|s| *s.0)
        .collect();
    for fd in fds {
        if power && let Some(Kind::Stream(c, x)) = w.socks.get(&fd).map(|s| &s.kind) {
            let (c, x) = (*c, *x);
            w.side(c, x).fd = None;
            w.socks.get_mut(&fd).unwrap().kind = Kind::Fresh;
        } else if power && let Some(s) = w.socks.get_mut(&fd) {
            s.kind = Kind::Fresh;
        }
        w.close(fd);
    }
    let files: Vec<c_int> = w.files.iter().filter(|f| *f.1 == h).map(|f| *f.0).collect();
    for fd in files {
        w.files.remove(&fd);
        sys!(libc::SYS_close, fd);
    }
}
/// The machine is up again: it knows no connection of before.
pub fn light(h: usize) {
    let mut w = lock();
    if !std::mem::replace(&mut w.hosts[h].dark, false) {
        return;
    }
    for c in 0..w.conns.len() {
        for x in 0..2 {
            if w.side(c, x).host == h && w.side(c, x).open && w.side(c, x).fd.is_none() {
                let t = w.arrives(c, 1 - x);
                w.at(t, Ev::Broken(c, 1 - x));
            }
        }
    }
}
pub fn pause(h: usize, ns: u64) {
    let mut w = lock();
    w.hosts[h].paused = w.now + ns;
}
/// What `a` sends does not come to `b`, or does again.
pub fn cut(a: usize, b: usize, cut: bool) {
    let mut w = lock();
    match cut {
        true => _ = w.cut.insert((a, b)),
        false => _ = w.cut.remove(&(a, b)),
    }
}
pub fn lag(a: usize, b: usize, lo: u64, hi: u64) {
    lock().lag.insert((a, b), (lo, hi));
}
/// Every connection between the two breaks, as when what is between them forgets it.
pub fn reset(a: usize, b: usize) {
    let mut w = lock();
    for c in 0..w.conns.len() {
        let of = (w.side(c, 0).host, w.side(c, 1).host);
        if of == (a, b) || of == (b, a) {
            for x in 0..2 {
                let t = w.arrives(c, x);
                w.at(t, Ev::Broken(c, x));
            }
        }
    }
}
/// The wall clock of `h` is off by so much, and its clocks go so much too fast.
pub fn skew(h: usize, off_ms: i64, ppm: i64) {
    let mut w = lock();
    let now = w.now;
    let h = &mut w.hosts[h];
    h.since = (now, h.own(now));
    (h.off, h.ppm) = (off_ms * MS as i64, ppm);
}
pub fn window(n: usize) {
    lock().window = n;
}
/// The process ends, with what it has to say.
pub fn end(code: i32, s: &str) -> ! {
    ME.set(0);
    out(s);
    // (which lines ran: written as a process exits, and this one does not)
    #[cfg(coverage)]
    {
        #[allow(unsafe_code)]
        unsafe extern "C" {
            safe fn __llvm_profile_write_file() -> c_int;
        }
        __llvm_profile_write_file();
    }
    sys!(libc::SYS_exit_group, code);
    unreachable!()
}
