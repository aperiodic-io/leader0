//! `Archive`: off-site archive and restore. A tenant's restore is archive_tenants.rs.

use crate::checker::{Case, CheckResult, Model, check_safety};

const N: usize = 2;
const ALL_NODES: u8 = 0b11;

// Slots for (from, to) with 1 <= from <= to <= 3.
// For B = 2 only slots 0..3 are reachable; for B = 3 slots 0..6 are reachable.
const SLOTS: [(u8, u8); 6] = [(1, 1), (1, 2), (2, 2), (1, 3), (2, 3), (3, 3)];
const SLOT_MASK: [u8; 6] = [0b001, 0b011, 0b010, 0b111, 0b110, 0b100];

const STATUS_EMPTY: u8 = 0;
const STATUS_OK: u8 = 1; // ok = true, whole = true
const STATUS_BAD_WHOLE: u8 = 2; // ok = false, whole = true
const STATUS_TORN: u8 = 3; // ok = false, whole = false

const RES_NONE: u8 = 0;
const RES_OK: u8 = 1;
const RES_REFUSED: u8 = 2;

#[inline]
fn slot_of(from: u8, to: u8) -> usize {
    match (from, to) {
        (1, 1) => 0,
        (1, 2) => 1,
        (2, 2) => 2,
        (1, 3) => 3,
        (2, 3) => 4,
        (3, 3) => 5,
        _ => unreachable!(),
    }
}

#[inline]
fn encode_flight(sl: usize, begin: u8, answered: bool) -> u8 {
    0x80 | (sl as u8) | (begin << 3) | ((answered as u8) << 5)
}

#[inline]
fn decode_flight(f: u8) -> (usize, u8, bool) {
    ((f & 0x07) as usize, (f >> 3) & 0x03, (f & 0x20) != 0)
}

#[inline]
fn range_mask(lo: u8, hi: u8) -> u8 {
    if lo > hi {
        0
    } else {
        ((1u8 << hi) - 1) & !((1u8 << (lo - 1)) - 1)
    }
}

/// Compact 12-byte state representation for `Archive` (`N = 2`, `B <= 3`).
///
/// `chunks`:
/// - bits 0..24: 6 x 4-bit nibbles indexed by `SLOTS`. Each nibble is `0` (absent) or
///   `(begin << 2) | status` (`begin in 1..=3`, `status in 1..=3`). `Stored(c)` guarantees at most
///   one chunk per `(from, to)` pair in every reachable state.
/// - bits 24..26: `stable[0]` (`0..=3`), bits 26..28: `stable[1]` (`0..=3`)
///
/// `pos`: per node, `len (0..=3) | (floor (0..=3) << 2) | (cur (0..=4) << 4)`.
///
/// `flags`:
/// - bits 0..2: `deleted`
/// - bits 2..4: `up`
/// - bits 4..6: `beat`
/// - bits 6..8: `lapsed`
/// - bits 8..10: `looked`
/// - bit 10: `took`, bit 11: `rotted`, bit 12: `swept`, bit 13: `stale`
/// - bits 14..16: `res` (`0=none`, `1=ok`, `2=refused`)
///
/// `sets`:
/// - bits 0..2: `seen[0]`, bits 2..4: `seen[1]`
/// - bits 4..6: `wait[0]`, bits 6..8: `wait[1]`
/// - bits 8..10: `since[0]`, bits 10..12: `since[1]`
/// - bits 12..15: `got` (bit `s - 1` for `s in 1..=B`)
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    chunks: u32,
    flight: [u8; N],
    pos: [u8; N],
    flags: u16,
    sets: u16,
}

impl State {
    #[inline]
    fn len(self, n: usize) -> u8 {
        self.pos[n] & 0x03
    }
    #[inline]
    fn set_len(&mut self, n: usize, v: u8) {
        self.pos[n] = (self.pos[n] & !0x03) | (v & 0x03);
    }

    #[inline]
    fn floor(self, n: usize) -> u8 {
        (self.pos[n] >> 2) & 0x03
    }
    #[inline]
    fn set_floor(&mut self, n: usize, v: u8) {
        self.pos[n] = (self.pos[n] & !(0x03 << 2)) | ((v & 0x03) << 2);
    }

    #[inline]
    fn cur(self, n: usize) -> u8 {
        (self.pos[n] >> 4) & 0x07
    }
    #[inline]
    fn set_cur(&mut self, n: usize, v: u8) {
        self.pos[n] = (self.pos[n] & !(0x07 << 4)) | ((v & 0x07) << 4);
    }

    #[inline]
    fn deleted_mask(self) -> u8 {
        (self.flags & 0x03) as u8
    }
    #[inline]
    fn deleted(self, n: usize) -> bool {
        (self.flags & (1u16 << n)) != 0
    }
    #[inline]
    fn set_deleted(&mut self, n: usize) {
        self.flags |= 1u16 << n;
    }

    #[inline]
    fn up(self, n: usize) -> bool {
        (self.flags & (1u16 << (2 + n))) != 0
    }
    #[inline]
    fn set_up(&mut self, n: usize, v: bool) {
        if v {
            self.flags |= 1u16 << (2 + n);
        } else {
            self.flags &= !(1u16 << (2 + n));
        }
    }

    #[inline]
    fn beat_mask(self) -> u8 {
        ((self.flags >> 4) & 0x03) as u8
    }
    #[inline]
    fn beat(self, n: usize) -> bool {
        (self.flags & (1u16 << (4 + n))) != 0
    }
    #[inline]
    fn set_beat(&mut self, n: usize, v: bool) {
        if v {
            self.flags |= 1u16 << (4 + n);
        } else {
            self.flags &= !(1u16 << (4 + n));
        }
    }

    #[inline]
    fn lapsed(self, n: usize) -> bool {
        (self.flags & (1u16 << (6 + n))) != 0
    }
    #[inline]
    fn set_lapsed(&mut self, n: usize, v: bool) {
        if v {
            self.flags |= 1u16 << (6 + n);
        } else {
            self.flags &= !(1u16 << (6 + n));
        }
    }

    #[inline]
    fn looked(self, n: usize) -> bool {
        (self.flags & (1u16 << (8 + n))) != 0
    }
    #[inline]
    fn set_looked(&mut self, n: usize, v: bool) {
        if v {
            self.flags |= 1u16 << (8 + n);
        } else {
            self.flags &= !(1u16 << (8 + n));
        }
    }

    #[inline]
    fn took(self) -> bool {
        (self.flags & (1u16 << 10)) != 0
    }
    #[inline]
    fn set_took(&mut self) {
        self.flags |= 1u16 << 10;
    }

    #[inline]
    fn rotted(self) -> bool {
        (self.flags & (1u16 << 11)) != 0
    }
    #[inline]
    fn set_rotted(&mut self) {
        self.flags |= 1u16 << 11;
    }

    #[inline]
    fn swept(self) -> bool {
        (self.flags & (1u16 << 12)) != 0
    }
    #[inline]
    fn set_swept(&mut self) {
        self.flags |= 1u16 << 12;
    }

    #[inline]
    fn stale(self) -> bool {
        (self.flags & (1u16 << 13)) != 0
    }
    #[inline]
    fn set_stale(&mut self) {
        self.flags |= 1u16 << 13;
    }

    #[inline]
    fn res(self) -> u8 {
        ((self.flags >> 14) & 0x03) as u8
    }
    #[inline]
    fn set_res(&mut self, v: u8) {
        self.flags = (self.flags & !(0x03 << 14)) | (((v & 0x03) as u16) << 14);
    }

    #[inline]
    fn seen(self, n: usize) -> u8 {
        ((self.sets >> (n * 2)) & 0x03) as u8
    }
    #[inline]
    fn set_seen(&mut self, n: usize, v: u8) {
        let sh = n * 2;
        self.sets = (self.sets & !(0x03 << sh)) | (((v & 0x03) as u16) << sh);
    }

    #[inline]
    fn wait(self, n: usize) -> u8 {
        ((self.sets >> (4 + n * 2)) & 0x03) as u8
    }
    #[inline]
    fn set_wait(&mut self, n: usize, v: u8) {
        let sh = 4 + n * 2;
        self.sets = (self.sets & !(0x03 << sh)) | (((v & 0x03) as u16) << sh);
    }

    #[inline]
    fn since(self, n: usize) -> u8 {
        ((self.sets >> (8 + n * 2)) & 0x03) as u8
    }
    #[inline]
    fn set_since(&mut self, n: usize, v: u8) {
        let sh = 8 + n * 2;
        self.sets = (self.sets & !(0x03 << sh)) | (((v & 0x03) as u16) << sh);
    }

    #[inline]
    fn got(self) -> u8 {
        ((self.sets >> 12) & 0x07) as u8
    }
    #[inline]
    fn set_got(&mut self, v: u8) {
        self.sets = (self.sets & !(0x07 << 12)) | (((v & 0x07) as u16) << 12);
    }

    #[inline]
    fn chunk_nib(self, sl: usize) -> u8 {
        ((self.chunks >> (sl * 4)) & 0x0f) as u8
    }
    #[inline]
    fn chunk_status(self, sl: usize) -> u8 {
        self.chunk_nib(sl) & 0x03
    }
    #[inline]
    fn chunk_begin(self, sl: usize) -> u8 {
        self.chunk_nib(sl) >> 2
    }
    #[inline]
    fn set_chunk_nib(&mut self, sl: usize, nib: u8) {
        let sh = sl * 4;
        self.chunks = (self.chunks & !(0x0fu32 << sh)) | ((nib as u32) << sh);
    }
    #[inline]
    fn store_chunk(&mut self, sl: usize, begin: u8, status: u8) {
        if self.chunk_status(sl) != STATUS_OK {
            self.set_chunk_nib(sl, (begin << 2) | status);
        }
    }
    #[inline]
    fn clear_chunks(&mut self) {
        self.chunks &= !0x00ff_ffff;
    }

    #[inline]
    fn stable(self, n: usize) -> u8 {
        ((self.chunks >> (24 + n * 2)) & 0x03) as u8
    }
    #[inline]
    fn set_stable(&mut self, n: usize, v: u8) {
        let sh = 24 + n * 2;
        self.chunks = (self.chunks & !(0x03u32 << sh)) | (((v & 0x03) as u32) << sh);
    }
}

#[derive(Clone, Copy)]
struct Invs {
    mirror: bool,
    single: bool,
    ahead: bool,
    fresh: bool,
    loud: bool,
    joined: bool,
    whole: bool,
    no_resurrect: bool,
    sound: bool,
    synced: bool,
    /// A strict restore that says it restored all covers every object it listed: a torn
    /// (short) object's range is restored from another, or the restore refuses.
    listed: bool,
}

impl Invs {
    const ALL: Self = Self {
        mirror: true,
        single: true,
        ahead: true,
        fresh: false,
        loud: true,
        joined: true,
        whole: true,
        no_resurrect: true,
        sound: true,
        synced: false,
        listed: true,
    };

    const NO_AHEAD: Self = Self {
        ahead: false,
        ..Self::ALL
    };

    const CACHING: Self = Self {
        single: false,
        synced: true,
        ..Self::ALL
    };

    const SOUND_ONLY: Self = Self {
        mirror: false,
        single: false,
        ahead: false,
        fresh: false,
        loud: false,
        joined: false,
        whole: false,
        no_resurrect: false,
        sound: true,
        synced: false,
        listed: false,
    };

    const FRESH_ONLY: Self = Self {
        mirror: false,
        single: false,
        ahead: false,
        fresh: true,
        loud: false,
        joined: false,
        whole: false,
        no_resurrect: false,
        sound: false,
        synced: false,
        listed: false,
    };

    const SYNCED_ONLY: Self = Self {
        mirror: false,
        single: false,
        ahead: false,
        fresh: false,
        loud: false,
        joined: false,
        whole: false,
        no_resurrect: false,
        sound: false,
        synced: true,
        listed: false,
    };
}

struct Archive {
    b: u8,
    confirm: bool,
    reads: bool,
    first: bool,
    resume: bool,
    lapse: bool,
    yield_: bool,
    handover: bool,
    deadline: bool,
    begin: bool,
    lowest: bool,
    verify: bool,
    gone: bool,
    caching: bool,
    bound: bool,
    /// `Archive::restore` takes a short object's name into its log's (`Listing::torn`): its
    /// range is named and not read, so a restore without another copy of it refuses.
    torn_named: bool,
    /// Settle: a node that drains (SIGTERM, `Node::drain`'s `Archive::leave`) removes its
    /// heartbeat only once its pass is over, no put of its in flight (`Leave(n)`).
    settled: bool,
    invs: Invs,
}

impl Archive {
    #[inline]
    fn none(&self) -> u8 {
        self.b + 1
    }

    #[inline]
    fn num_slots(&self) -> usize {
        if self.b == 2 { 3 } else { 6 }
    }

    #[inline]
    fn archiver(&self, s: State, n: usize) -> bool {
        let before = (1u8 << n) - 1;
        s.up(n) && s.beat(n) && (!self.first || (s.beat_mask() & before) == 0)
    }

    #[inline]
    fn acts(s: State, n: usize) -> bool {
        s.up(n) && s.looked(n) && s.wait(n) == 0 && s.flight[n] == 0
    }

    #[inline]
    fn listed_top(&self, s: State) -> u8 {
        let mut top = 0u8;
        for (sl, &(_, to)) in SLOTS.iter().enumerate().take(self.num_slots()) {
            let st = s.chunk_status(sl);
            if st == STATUS_OK || st == STATUS_BAD_WHOLE {
                top = top.max(to);
            }
        }
        top
    }
}

impl Model for Archive {
    type State = State;

    fn init(&self) -> Vec<State> {
        let mut s = State {
            chunks: 0,
            flight: [0; N],
            pos: [0; N],
            flags: 0,
            sets: 0,
        };
        let none = self.none();
        for n in 0..N {
            s.set_cur(n, none);
            s.set_up(n, true);
        }
        vec![s]
    }

    fn next(&self, &s: &State, out: &mut Vec<State>) {
        if s.res() != RES_NONE {
            return;
        }
        let none = self.none();
        let nslots = self.num_slots();

        // Rot & Lose (once)
        if !s.rotted() {
            for sl in 0..nslots {
                let st = s.chunk_status(sl);
                if st == STATUS_OK {
                    let mut ns = s;
                    ns.set_chunk_nib(sl, (s.chunk_begin(sl) << 2) | STATUS_BAD_WHOLE);
                    ns.set_rotted();
                    out.push(ns);
                    // cut short: its size no longer what its name says
                    let mut ns = s;
                    ns.set_chunk_nib(sl, (s.chunk_begin(sl) << 2) | STATUS_TORN);
                    ns.set_rotted();
                    out.push(ns);
                }
                if st != STATUS_EMPTY {
                    let mut ns = s;
                    ns.set_chunk_nib(sl, 0);
                    ns.set_rotted();
                    out.push(ns);
                }
            }
        }

        // Restore
        {
            let mut named = 0u8;
            let mut all = 0u8;
            let mut top = 0u8;
            for sl in 0..nslots {
                let st = s.chunk_status(sl);
                let torn = st == STATUS_TORN && self.torn_named;
                if st == STATUS_OK || st == STATUS_BAD_WHOLE || torn {
                    let m = SLOT_MASK[sl];
                    named |= m;
                    if st == STATUS_OK || (!self.verify && !torn) {
                        all |= m;
                    }
                    top = top.max(SLOTS[sl].1);
                }
            }
            let mut ns = s;
            if named == 0 {
                ns.set_res(RES_OK);
                ns.set_got(0);
            } else if !self.begin {
                ns.set_res(RES_OK);
                ns.set_got(all);
            } else {
                let mut r = top;
                while r > 1 && (named & (1u8 << (r - 2))) != 0 {
                    r -= 1;
                }
                let mut newest_begin = 0u8;
                let mut low_begin = u8::MAX;
                let mut has_below_r = false;
                for (sl, &(from, to)) in SLOTS.iter().enumerate().take(nslots) {
                    let st = s.chunk_status(sl);
                    let torn = st == STATUS_TORN && self.torn_named;
                    if st == STATUS_OK || st == STATUS_BAD_WHOLE || torn {
                        let beg = s.chunk_begin(sl);
                        if to == top && beg > newest_begin {
                            newest_begin = beg;
                        }
                        if from == r && beg < low_begin {
                            low_begin = beg;
                        }
                        if to < r {
                            has_below_r = true;
                        }
                    }
                }
                let missing = low_begin < r && has_below_r;
                let run = range_mask(r, top);
                if (run & all) == run && !missing {
                    ns.set_res(RES_OK);
                    ns.set_got(range_mask(r.max(newest_begin), top));
                } else {
                    ns.set_res(RES_REFUSED);
                }
            }
            out.push(ns);
        }

        // Per-node actions
        for n in 0..N {
            let nbit = 1u8 << n;
            let up_n = s.up(n);
            let len_n = s.len(n);
            let stable_n = s.stable(n);
            let floor_n = s.floor(n);
            let del_n = s.deleted(n);

            // Write(n)
            if up_n && len_n < self.b && !del_n {
                let mut ns = s;
                ns.set_len(n, len_n + 1);
                if !self.caching {
                    ns.set_stable(n, len_n + 1);
                }
                out.push(ns);
            }

            // Trim(n)
            if up_n && floor_n < stable_n {
                let mut ns = s;
                ns.set_floor(n, floor_n + 1);
                out.push(ns);
            }

            // Delete(n)
            if up_n && !del_n {
                let mut ns = s;
                ns.set_deleted(n);
                out.push(ns);
            }

            // Crash(n) / Start(n)
            if up_n {
                let mut ns = s;
                ns.set_up(n, false);
                ns.set_len(n, stable_n);
                ns.set_cur(n, none);
                ns.set_looked(n, false);
                ns.set_seen(n, 0);
                out.push(ns);
            } else {
                let mut ns = s;
                ns.set_up(n, true);
                out.push(ns);
            }

            // Leave(n): the node drains (SIGTERM): it stops, and removes its heartbeat, so
            // the next node takes over at its next Beat rather than at Expire. Settle: only
            // once no put of its is in flight (`Archive::leave` waits for the pass)
            if up_n && s.beat(n) && (!self.settled || s.flight[n] == 0) {
                let mut ns = s;
                ns.set_up(n, false);
                ns.set_len(n, stable_n);
                ns.set_cur(n, none);
                ns.set_looked(n, false);
                ns.set_seen(n, 0);
                ns.set_beat(n, false);
                ns.set_took();
                out.push(ns);
            }

            // Expire(n)
            if s.beat(n) && (!self.deadline || s.flight[n] == 0) {
                let mut ns = s;
                ns.set_beat(n, false);
                ns.set_lapsed(n, true);
                ns.set_took();
                if self.deadline {
                    ns.set_looked(n, false);
                }
                out.push(ns);
            }

            // Beat(n)
            if up_n && s.flight[n] == 0 {
                let mut ns = s;
                ns.set_stable(n, len_n);
                ns.set_beat(n, true);
                ns.set_lapsed(n, false);
                let fresh = ns.beat_mask();
                let old_seen = s.seen(n);
                let old_since = s.since(n);
                let old_lapsed = s.lapsed(n);
                let came = ((ALL_NODES & !old_seen) & old_since) != 0;
                let forget =
                    (self.lapse && old_lapsed) || (self.yield_ && (fresh != old_seen || came));
                if forget {
                    ns.set_cur(n, none);
                }
                ns.set_seen(n, fresh);
                let new_wait = if self.handover && (old_seen == 0 || old_lapsed) {
                    fresh & !nbit
                } else {
                    s.wait(n) & s.beat_mask() & !old_since
                };
                ns.set_wait(n, new_wait);
                for k in 0..N {
                    if k == n {
                        ns.set_since(k, 0);
                    } else {
                        ns.set_since(k, s.since(k) | nbit);
                    }
                }
                let before = nbit - 1;
                ns.set_looked(n, !self.first || (fresh & before) == 0);
                out.push(ns);
            }

            // Land(n)
            if s.flight[n] != 0 {
                let (sl, begin, answered) = decode_flight(s.flight[n]);
                let to = SLOTS[sl].1;
                let mut ns = s;
                ns.store_chunk(sl, begin, STATUS_OK);
                if up_n {
                    if answered || !self.confirm {
                        ns.set_cur(n, to);
                    } else if self.resume {
                        ns.set_cur(n, none);
                    }
                }
                ns.flight[n] = 0;
                if !self.archiver(s, n) {
                    ns.set_stale();
                }
                out.push(ns);
            }

            if Self::acts(s, n) {
                // List_(n)
                if s.cur(n) == none {
                    let mut ns = s;
                    let top = if self.resume { self.listed_top(s) } else { 0 };
                    ns.set_cur(n, top);
                    for sl in 0..nslots {
                        if s.chunk_status(sl) == STATUS_TORN {
                            ns.set_chunk_nib(sl, 0);
                        }
                    }
                    out.push(ns);
                }

                // Prune(n)
                for (sl, &(_, to)) in SLOTS.iter().enumerate().take(nslots) {
                    if s.chunk_status(sl) != STATUS_EMPTY && to <= floor_n {
                        let ok_lowest = !self.lowest
                            || SLOTS
                                .iter()
                                .enumerate()
                                .take(nslots)
                                .all(|(sl2, &(_, to2))| {
                                    s.chunk_status(sl2) == STATUS_EMPTY || to2 >= to
                                });
                        if ok_lowest {
                            let mut ns = s;
                            ns.set_chunk_nib(sl, 0);
                            out.push(ns);
                        }
                    }
                }

                // Remove(n)
                if del_n {
                    let mut ns = s;
                    if self.gone {
                        ns.clear_chunks();
                    }
                    if s.deleted_mask() == ALL_NODES {
                        ns.set_swept();
                    }
                    out.push(ns);
                }

                // Send(n, to, a), PutLost(n, to), Tear(n, to)
                let cur_n = s.cur(n);
                if cur_n != none && !del_n {
                    let min_to = cur_n.max(floor_n) + 1;
                    let max_to = if self.bound {
                        len_n.min(stable_n)
                    } else {
                        len_n
                    };
                    let from = min_to;
                    let begin = floor_n + 1;
                    for to in min_to..=max_to {
                        let sl = slot_of(from, to);

                        // Send(n, to, false) and Send(n, to, true)
                        for answered in [false, true] {
                            let mut ns = s;
                            ns.flight[n] = encode_flight(sl, begin, answered);
                            out.push(ns);
                        }

                        // PutLost(n, to)
                        {
                            let mut ns = s;
                            if !self.confirm {
                                ns.set_cur(n, to);
                            } else if self.resume {
                                ns.set_cur(n, none);
                            }
                            out.push(ns);
                        }

                        // Tear(n, to)
                        if s.chunk_status(sl) != STATUS_OK {
                            let mut ns = s;
                            let status = if self.reads {
                                STATUS_TORN
                            } else {
                                STATUS_BAD_WHOLE
                            };
                            ns.store_chunk(sl, begin, status);
                            ns.set_cur(n, if self.reads { none } else { to });
                            if !self.archiver(s, n) {
                                ns.set_stale();
                            }
                            out.push(ns);
                        }
                    }
                }
            }
        }
    }

    fn check_inv(&self, &s: &State, _has_next: bool) -> Result<(), &'static str> {
        let none = self.none();
        let nslots = self.num_slots();
        let high = s.floor(0).max(s.floor(1));
        let quiet = !s.rotted() && s.deleted_mask() == 0;

        let mut ok_cov = 0u8;
        let mut single_dup = false;
        for (sl, &m) in SLOT_MASK.iter().enumerate().take(nslots) {
            if s.chunk_status(sl) == STATUS_OK {
                if (ok_cov & m) != 0 {
                    single_dup = true;
                }
                ok_cov |= m;
            }
        }

        // Mirror
        if self.invs.mirror && quiet {
            for n in 0..N {
                let c = s.cur(n);
                if c != none && c > high {
                    let need = range_mask(high + 1, c);
                    if (ok_cov & need) != need {
                        return Err("Mirror");
                    }
                }
            }
        }

        // Single
        if self.invs.single && !s.took() && !s.rotted() && !s.stale() && single_dup {
            return Err("Single");
        }

        // Ahead
        if self.invs.ahead && !s.stale() {
            let top = self.listed_top(s);
            let beat_m = s.beat_mask();
            for n in 0..N {
                let seen_n = s.seen(n);
                let cur_n = s.cur(n);
                if Self::acts(s, n)
                    && self.archiver(s, n)
                    && seen_n == beat_m
                    && ((ALL_NODES & !seen_n) & s.since(n)) == 0
                    && cur_n != none
                    && cur_n < top
                {
                    return Err("Ahead");
                }
            }
        }

        // Fresh
        if self.invs.fresh && s.stale() {
            return Err("Fresh");
        }

        let res = s.res();
        let got = s.got();

        // Loud
        if self.invs.loud && res == RES_OK && (got & !ok_cov) != 0 {
            return Err("Loud");
        }

        // Joined
        if self.invs.joined && res == RES_OK && got != 0 {
            let shifted = got >> got.trailing_zeros();
            if (shifted & (shifted + 1)) != 0 {
                return Err("Joined");
            }
        }

        // Whole
        if self.invs.whole && res == RES_OK && quiet {
            for n in 0..N {
                let c = s.cur(n);
                if c != none && c > high {
                    let need = range_mask(high + 1, c);
                    if (got & need) != need {
                        return Err("Whole");
                    }
                }
            }
        }

        // NoResurrect
        if self.invs.no_resurrect && res == RES_OK && s.swept() && got != 0 {
            return Err("NoResurrect");
        }

        // Sound: a strict restore refuses only for damage, or a torn object it lists (a PUT
        // cut short: whether its range was confirmed, the object does not say; --lossy
        // names it)
        let torn = (0..nslots).any(|sl| s.chunk_status(sl) == STATUS_TORN);
        if self.invs.sound && res == RES_REFUSED && !s.rotted() && !torn {
            return Err("Sound");
        }

        // Listed: a strict restore that says it restored all covers every torn object's
        // range, or what it restored begins above it
        if self.invs.listed && res == RES_OK {
            let low = if got == 0 {
                u8::MAX
            } else {
                got.trailing_zeros() as u8 + 1
            };
            for (sl, &(_, to)) in SLOTS.iter().enumerate().take(nslots) {
                if s.chunk_status(sl) == STATUS_TORN
                    && (SLOT_MASK[sl] & !got) != 0
                    && (got == 0 || to >= low)
                {
                    return Err("Listed");
                }
            }
        }

        // Synced
        if self.invs.synced {
            let max_stable = s.stable(0).max(s.stable(1));
            for (sl, &(_, to)) in SLOTS.iter().enumerate().take(nslots) {
                if s.chunk_status(sl) != STATUS_EMPTY && to > max_stable {
                    return Err("Synced");
                }
            }
        }

        Ok(())
    }
}

fn default_model() -> Archive {
    Archive {
        b: 2,
        confirm: true,
        reads: true,
        first: true,
        resume: true,
        lapse: true,
        yield_: true,
        handover: true,
        deadline: true,
        begin: true,
        lowest: true,
        verify: true,
        gone: true,
        caching: false,
        bound: true,
        torn_named: true,
        settled: true,
        invs: Invs::ALL,
    }
}

fn run_with(f: fn(&mut Archive)) -> CheckResult {
    let mut m = default_model();
    f(&mut m);
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "archive/MC_archive",
            spec: "Archive",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_with(|_| {}),
        },
        Case {
            name: "archive/MC_archive_caching",
            spec: "Archive",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_with(|m| {
                    m.caching = true;
                    m.invs = Invs::CACHING;
                })
            },
        },
        Case {
            name: "archive/MC_archive_no_begin",
            spec: "Archive",
            source_file: file!(),
            expect: Some("Joined"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.b = 3;
                    m.begin = false;
                    // (without Begin every name is taken whole, a torn one's too: Listed
                    // fails first, and this config is of Joined)
                    m.invs = Invs {
                        listed: false,
                        ..Invs::ALL
                    };
                })
            },
        },
        Case {
            name: "archive/MC_archive_no_bound",
            spec: "Archive",
            source_file: file!(),
            expect: Some("Synced"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.caching = true;
                    m.bound = false;
                    m.invs = Invs::SYNCED_ONLY;
                })
            },
        },
        Case {
            name: "archive/MC_archive_no_confirm",
            spec: "Archive",
            source_file: file!(),
            expect: Some("Mirror"),
            nightly: false,
            run: || run_with(|m| m.confirm = false),
        },
        Case {
            name: "archive/MC_archive_no_deadline",
            spec: "Archive",
            source_file: file!(),
            expect: Some("NoResurrect"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.b = 3;
                    m.deadline = false;
                })
            },
        },
        Case {
            name: "archive/MC_archive_no_deadline_sound",
            spec: "Archive",
            source_file: file!(),
            expect: Some("Sound"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.b = 3;
                    m.deadline = false;
                    m.invs = Invs::SOUND_ONLY;
                })
            },
        },
        Case {
            name: "archive/MC_archive_no_first",
            spec: "Archive",
            source_file: file!(),
            expect: Some("NoResurrect"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.first = false;
                    m.invs = Invs::NO_AHEAD;
                })
            },
        },
        Case {
            name: "archive/MC_archive_no_gone",
            spec: "Archive",
            source_file: file!(),
            expect: Some("NoResurrect"),
            nightly: false,
            run: || run_with(|m| m.gone = false),
        },
        Case {
            name: "archive/MC_archive_no_handover",
            spec: "Archive",
            source_file: file!(),
            expect: Some("NoResurrect"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.b = 3;
                    m.handover = false;
                })
            },
        },
        Case {
            name: "archive/MC_archive_no_handover_sound",
            spec: "Archive",
            source_file: file!(),
            expect: Some("Sound"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.b = 3;
                    m.handover = false;
                    m.invs = Invs::SOUND_ONLY;
                })
            },
        },
        Case {
            name: "archive/MC_archive_no_lapse",
            spec: "Archive",
            source_file: file!(),
            expect: Some("Ahead"),
            nightly: false,
            run: || run_with(|m| m.lapse = false),
        },
        Case {
            name: "archive/MC_archive_no_lowest",
            spec: "Archive",
            source_file: file!(),
            expect: Some("Sound"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.b = 3;
                    m.lowest = false;
                })
            },
        },
        Case {
            name: "archive/MC_archive_no_reads",
            spec: "Archive",
            source_file: file!(),
            expect: Some("Mirror"),
            nightly: false,
            run: || run_with(|m| m.reads = false),
        },
        Case {
            name: "archive/MC_archive_no_resume",
            spec: "Archive",
            source_file: file!(),
            expect: Some("Single"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.resume = false;
                    m.invs = Invs::NO_AHEAD;
                })
            },
        },
        Case {
            name: "archive/MC_archive_torn_unnamed",
            spec: "Archive",
            source_file: file!(),
            expect: Some("Listed"),
            nightly: false,
            run: || run_with(|m| m.torn_named = false),
        },
        Case {
            name: "archive/MC_archive_no_verify",
            spec: "Archive",
            source_file: file!(),
            expect: Some("Loud"),
            nightly: false,
            run: || run_with(|m| m.verify = false),
        },
        Case {
            name: "archive/MC_archive_no_yield",
            spec: "Archive",
            source_file: file!(),
            expect: Some("Ahead"),
            nightly: false,
            run: || run_with(|m| m.yield_ = false),
        },
        Case {
            name: "archive/MC_archive_leave_unsettled",
            spec: "Archive",
            source_file: file!(),
            expect: Some("NoResurrect"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.b = 3;
                    m.settled = false;
                })
            },
        },
        Case {
            name: "archive/MC_archive_per_pass",
            spec: "Archive",
            source_file: file!(),
            expect: Some("Fresh"),
            nightly: false,
            run: || run_with(|m| m.invs = Invs::FRESH_ONLY),
        },
        Case {
            name: "archive/Nightly_archive",
            spec: "Archive",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || run_with(|m| m.b = 3),
        },
    ]
}
