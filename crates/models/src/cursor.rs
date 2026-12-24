//! `CursorBound`: bounded reader cursor across writer starts.
//!
//! With `clock_ahead`, also the writer's epochs across producers whose clocks disagree
//! (`ClockAhead`, `WriterResumes`): epoch 2 is a producer's whose clock ran ahead by more than
//! the bound (no clock reading of the others reaches it), epoch 1 the class of every epoch a
//! restarted producer reads off its own clock (`max(now, old + 1)`: clients/rust/src/clock.rs
//! `epoch_nanos`, all below the one ahead), and epoch 3 what it takes with `newest_plus_one`.

use crate::checker::{Case, CheckResult, FairModel, Model, check_liveness, check_safety};

const MAX_N: usize = 3;
const E: usize = 3;
const MAX_BATCHES: usize = 6; // E * max(MaxSeq) = 3 * 2

// The fair actions of `WriterResumes` (bits of `FairModel::next_fair`'s masks): the restarted
// producer's and the replication that acknowledges its batch.
const F_SEND: u64 = 1 << 0;
const F_REEPOCH: u64 = 1 << 1;
const F_REPLICATE: u64 = 1 << 2;
const F_SYNC: u64 = 1 << 3;
const F_COUNT: u64 = 1 << 4;
const F_ACK: u64 = 1 << 5;
const N_FAIR: usize = 6;
const NONE: i8 = -1;

const PERMS_2: [[usize; MAX_N]; 2] = [[0, 1, 2], [1, 0, 2]];
const PERMS_3: [[usize; MAX_N]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];

#[inline]
fn batch_idx(ei: usize, seq: u8) -> usize {
    ei * 2 + seq as usize
}

#[inline]
fn batch_bit(ei: usize, seq: u8) -> u8 {
    1u8 << batch_idx(ei, seq)
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct AskReply {
    newest: u8,
    ends: [u8; E],
    trim: [u8; E],
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct State {
    pend: [u8; MAX_N],
    dur: [u8; MAX_N],
    trim: [[u8; E]; MAX_N],
    next: [u8; E],
    counted: [u8; MAX_BATCHES],
    acked: u8,
    pos: [i8; E],
    mark: u8,
    asked: [Option<AskReply>; MAX_N],
    delivered: u8,
    twice: bool,
    dead: bool,
    floor: [u8; MAX_N],
    wipes: u8,
    /// Per epoch, how many rounds in a row found it gone (the client's `forget`).
    gone: [u8; E],
    /// A read was sent with a cursor longer than a node takes, and refused.
    refused: bool,
    /// `clock_ahead`: the restarted producer's epoch (index: 0, its own clock's, or 2, past
    /// the newest a node named), and whether a node refused it (`Reserve::Closed`,
    /// `AckStatus::Rejected`).
    r_ei: u8,
    shut: bool,
}

struct CursorBound {
    nodes: usize,
    max_seq: u8,
    copies: u8,
    floor: u8,
    max_wipes: u8,
    trims: bool,
    fence: bool,
    all_newer: bool,
    all_ends: bool,
    pending: bool,
    name_unread: bool,
    no_fenced_copy: bool,
    trim_done: bool,
    /// Whole: a fold and a forget go by the answer of every node of the stream, whoever asked them
    /// for the reader (the client's `ends`; a gateway's door, which says how many it lacks:
    /// `ControlResp::EndsOf`). Off: by those that answered, as if there were no other.
    whole: bool,
    /// `Forget`: a named epoch above the mark is dropped from the cursor, no
    /// fence needed, once retention took all of it (the client's `fold`, `gone`).
    forget: bool,
    /// ForgetAll: every node's answer says so, not the node read from alone.
    forget_all: bool,
    /// ForgetTaken: retention took it (trim at the end), not the reader at the end.
    forget_taken: bool,
    /// Rounds: by this many rounds in a row, one per hop a copy can take. A node takes a batch
    /// once (but after it starts with nothing), so a copy can hop from a node not yet asked to
    /// one already asked, and hide from a round, at most nodes - 1 times plus once a wipe: a
    /// round per node and per wipe (the client: nodes + 1, the bound `MC_cursorbound` keeps).
    forget_rounds: u8,
    /// AskThenRead: no read while a fold's round is asked (the client's `poll_batches` folds,
    /// all its asks, then reads).
    ask_then_read: bool,
    /// The most entries of a cursor a node reads from (`MAX_CURSOR_LOGS`); one longer is
    /// refused. None: no cap (the configs before it).
    cap: Option<u8>,
    /// Hold: the client sends no read with a cursor longer than the cap; it folds and forgets
    /// till it fits (the client's `poll_batches`: a cursor over the cap is not read from).
    /// Off: it reads with what it has, and a node refuses it.
    hold: bool,
    /// Epochs the writer sends (`Send`): 2, or 3 with `clock_ahead` (whose sends are its own).
    epochs: usize,
    /// ClockAhead: epoch 2's producer's clock is ahead of the restarted producer's (epoch 1)
    /// by more than the bound; the restarted one sends one batch, retried until acknowledged,
    /// and must have it acknowledged (`WriterResumes`, a liveness property).
    clock_ahead: bool,
    /// NewestPlusOne: a producer refused re-epochs to `max(clock, newest + 1)`, newest the
    /// largest epoch the nodes that answer its `Control::Ends` name (`Client::ends`). Off: to
    /// `max(clock, old + 1)` alone, which stays below the epoch ahead (no move in the model).
    newest_plus_one: bool,
    /// The reader's actions (Read, Ask and what follows asks). Off: the writer's side alone,
    /// for `WriterResumes`, whose graph the checker keeps whole.
    reader: bool,
}

impl CursorBound {
    /// The entries the client's cursor names: each epoch above the mark it has a position
    /// in, and the mark's (which stands for every epoch at or below it).
    fn cursor_len(s: &State) -> u8 {
        let named = (0..E).filter(|&ei| (ei + 1) as u8 > s.mark && s.pos[ei] != NONE);
        named.count() as u8 + (s.mark > 0) as u8
    }

    #[inline]
    fn held(s: &State, n: usize) -> u8 {
        s.pend[n] | s.dur[n]
    }

    fn newest(&self, s: &State, n: usize) -> u8 {
        let mut m = 0u8;
        for ei in 0..E {
            let ep = (ei + 1) as u8;
            let has_dur = (0..self.max_seq).any(|seq| (s.dur[n] & batch_bit(ei, seq)) != 0);
            if has_dur || s.trim[n][ei] > 0 {
                m = m.max(ep);
            }
        }
        m
    }

    #[inline]
    fn closed(&self, s: &State, n: usize, ei: usize) -> bool {
        let ep = (ei + 1) as u8;
        (self.fence && self.newest(s, n) > ep) || ep < s.floor[n]
    }

    /// Per epoch, whether this round of asks (every node's, or `r`'s alone without ForgetAll)
    /// says retention took all of it, above the mark and named (the client's `gone`).
    fn gone(&self, s: &State, r: usize) -> u8 {
        let mut bits = 0;
        for ei in 0..E {
            let fr = Self::from(s, ei);
            if (ei + 1) as u8 <= s.mark || s.pos[ei] == NONE {
                continue;
            }
            let gone = |n: usize| {
                let ask = s.asked[n].unwrap();
                if !self.forget_taken {
                    return fr as u8 >= ask.ends[ei];
                }
                ask.trim[ei] >= ask.ends[ei]
            };
            let ok = if self.forget_all {
                Self::said(s).all(gone)
            } else {
                gone(r)
            };
            if ok {
                bits |= 1 << ei;
            }
        }
        bits
    }

    /// The nodes that answered this round.
    fn said(s: &State) -> impl Iterator<Item = usize> {
        let asked = s.asked;
        (0..MAX_N).filter(move |&n| asked[n].is_some())
    }

    /// Whether the round is one to fold or forget by.
    fn round(&self, s: &State) -> bool {
        match self.whole {
            true => (0..self.nodes).all(|n| s.asked[n].is_some()),
            false => Self::said(s).next().is_some(),
        }
    }

    fn end(&self, mask: u8, ei: usize) -> u8 {
        let mut m = 0u8;
        for seq in 0..self.max_seq {
            if (mask & batch_bit(ei, seq)) != 0 {
                m = m.max(seq + 1);
            }
        }
        m
    }

    #[inline]
    fn from(s: &State, ei: usize) -> i8 {
        if s.pos[ei] != NONE {
            s.pos[ei]
        } else if (ei + 1) as u8 <= s.mark {
            NONE
        } else {
            0
        }
    }

    fn permute(s: &State, perm: &[usize; MAX_N], nodes: usize) -> State {
        let mut out = *s;
        for (i, &src) in perm.iter().enumerate().take(nodes) {
            out.pend[i] = s.pend[src];
            out.dur[i] = s.dur[src];
            out.trim[i] = s.trim[src];
            out.asked[i] = s.asked[src];
            out.floor[i] = s.floor[src];
        }
        for b in 0..MAX_BATCHES {
            let old = s.counted[b];
            let mut mapped = 0u8;
            for (i, &src) in perm.iter().enumerate().take(nodes) {
                if (old & (1u8 << src)) != 0 {
                    mapped |= 1u8 << i;
                }
            }
            out.counted[b] = mapped;
        }
        out
    }
}

impl Model for CursorBound {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            pend: [0; MAX_N],
            dur: [0; MAX_N],
            trim: [[0; E]; MAX_N],
            next: [0; E],
            counted: [0; MAX_BATCHES],
            acked: 0,
            pos: [NONE; E],
            mark: 0,
            asked: [None; MAX_N],
            delivered: 0,
            twice: false,
            dead: false,
            floor: [0; MAX_N],
            wipes: 0,
            gone: [0; E],
            refused: false,
            r_ei: 0,
            shut: false,
        }]
    }

    fn canonicalize(&self, state: State) -> State {
        let perms: &[[usize; MAX_N]] = match self.nodes {
            2 => &PERMS_2,
            3 => &PERMS_3,
            _ => unreachable!(),
        };
        let mut best = state;
        for perm in &perms[1..] {
            let cand = Self::permute(&state, perm, self.nodes);
            if cand < best {
                best = cand;
            }
        }
        best
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let mut fair = Vec::new();
        self.steps(s, &mut fair);
        out.extend(fair.into_iter().map(|(ns, _)| ns));
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        self.invariants(s)
    }
}

impl FairModel for CursorBound {
    fn property_name(&self) -> &'static str {
        "WriterResumes"
    }

    fn num_fair_actions(&self) -> usize {
        N_FAIR
    }

    fn next_fair(&self, s: &State, out: &mut Vec<(State, u64)>) {
        self.steps(s, out)
    }

    /// WriterResumes: the restarted producer's batch is acknowledged, at the epoch it began
    /// with or the one it took after a refusal.
    fn goal(&self, s: &State) -> bool {
        s.acked & (batch_bit(0, 0) | batch_bit(2, 0)) != 0
    }
}

impl CursorBound {
    /// `Model::next`, each step with the fair actions it takes (`FairModel::next_fair`).
    fn steps(&self, s: &State, out: &mut Vec<(State, u64)>) {
        if self.clock_ahead {
            let bm = batch_bit(s.r_ei as usize, 0);
            for n in 0..self.nodes {
                // RSend(n): the restarted producer sends its batch to n, or again (a
                // byte-identical retry) while it is not acknowledged; a node whose newest
                // epoch is above it refuses it, held there or not (store/write.rs
                // `reserve_as`, `Reserve::Closed`: a retry of one held is no copy either).
                if s.acked & bm == 0 {
                    let mut ns = *s;
                    if self.closed(s, n, s.r_ei as usize) {
                        ns.shut = true;
                    } else {
                        ns.pend[n] |= bm & !s.dur[n];
                    }
                    out.push((ns, F_SEND));
                }
                // Reepoch(n): refused, it asks the nodes' ends (`Client::ends`) and n answers:
                // it re-epochs past n's newest. The rule is what lets it past an epoch
                // ahead of its clock; a node that answers with less moves it nowhere.
                if self.newest_plus_one && s.shut && s.r_ei == 0 && self.newest(s, n) >= 2 {
                    let mut ns = *s;
                    (ns.r_ei, ns.shut) = (2, false);
                    out.push((ns, F_REEPOCH));
                }
                // ClockAhead(n): the producer whose clock is ahead sends at its epoch.
                if s.next[1] < self.max_seq {
                    let mut ns = *s;
                    ns.next[1] = s.next[1] + 1;
                    if !self.closed(s, n, 1) {
                        ns.pend[n] |= batch_bit(1, s.next[1]);
                    }
                    out.push((ns, 0));
                }
            }
        }
        // Send(e, n), Read(n, e), Trim(n, e)
        for ei in 0..E {
            for n in 0..self.nodes {
                // Send(e, n)
                if !self.clock_ahead && ei < self.epochs && s.next[ei] < self.max_seq {
                    let mut ns = *s;
                    ns.next[ei] = s.next[ei] + 1;
                    if !self.closed(s, n, ei) {
                        ns.pend[n] |= batch_bit(ei, s.next[ei]);
                    }
                    out.push((ns, 0));
                }

                // Read(n, e)
                let fr = Self::from(s, ei);
                let asking =
                    self.forget && self.ask_then_read && s.asked.iter().any(|a| a.is_some());
                let over = self.cap.is_some_and(|c| Self::cursor_len(s) > c);
                if self.reader && fr != NONE && !asking && !(over && self.hold) {
                    let at = (fr as u8).max(s.trim[n][ei]);
                    if at < self.max_seq {
                        let bm = batch_bit(ei, at);
                        // (a cursor over the cap: held, the read is not sent; else the node
                        // refuses it, and the reader gets nothing of what it would have)
                        if (s.dur[n] & bm) != 0 && over {
                            let mut ns = *s;
                            ns.refused = true;
                            out.push((ns, 0));
                        } else if (s.dur[n] & bm) != 0 {
                            let mut ns = *s;
                            ns.twice = s.twice || (s.delivered & bm) != 0;
                            ns.delivered |= bm;
                            ns.pos[ei] = (at + 1) as i8;
                            out.push((ns, 0));
                        }
                    }
                }

                // Trim(n, e)
                if self.trims {
                    let end_val = self.end(s.dur[n], ei);
                    if end_val > s.trim[n][ei] {
                        let mut ns = *s;
                        ns.trim[n][ei] = end_val;
                        for seq in 0..self.max_seq {
                            ns.dur[n] &= !batch_bit(ei, seq);
                        }
                        out.push((ns, 0));
                    }
                }
            }
        }

        // Replicate(b, n), Repair(b, n), Sync(n, b), Count(n, b), Ack(b)
        for ei in 0..E {
            let ep = (ei + 1) as u8;
            for seq in 0..self.max_seq {
                let bi = batch_idx(ei, seq);
                let bm = batch_bit(ei, seq);
                let any_held = (0..self.nodes).any(|m| (Self::held(s, m) & bm) != 0);
                let any_dur = (0..self.nodes).any(|m| (s.dur[m] & bm) != 0);

                for n in 0..self.nodes {
                    let nbit = 1u8 << n;
                    let held_n = (Self::held(s, n) & bm) != 0;

                    // Replicate(b, n)
                    if any_held && !held_n && !self.closed(s, n, ei) && seq >= s.trim[n][ei] {
                        let mut ns = *s;
                        ns.pend[n] |= bm;
                        out.push((ns, F_REPLICATE));
                    }

                    // Repair(b, n)
                    if any_dur && !held_n && ep >= s.floor[n] && seq >= s.trim[n][ei] {
                        let mut ns = *s;
                        ns.dur[n] |= bm;
                        out.push((ns, 0));
                    }

                    // Sync(n, b)
                    if (s.pend[n] & bm) != 0 {
                        let mut ns = *s;
                        ns.pend[n] &= !bm;
                        ns.dur[n] |= bm;
                        ns.counted[bi] |= nbit;
                        out.push((ns, F_SYNC));
                    }

                    // Count(n, b)
                    if (s.dur[n] & bm) != 0
                        && (s.counted[bi] & nbit) == 0
                        && (!self.no_fenced_copy || !self.closed(s, n, ei))
                    {
                        let mut ns = *s;
                        ns.counted[bi] |= nbit;
                        out.push((ns, F_COUNT));
                    }
                }

                // Ack(b)
                if (s.acked & bm) == 0 && s.counted[bi].count_ones() as u8 >= self.copies {
                    let mut ns = *s;
                    ns.acked |= bm;
                    out.push((ns, F_ACK));
                }
            }
        }

        // Ask(n), Delete(n), Wipe(n)
        for n in 0..self.nodes {
            // Ask(n) (and so Fold, Forget and GiveUp, which follow asks)
            if self.reader && s.asked[n].is_none() {
                let mask = if self.pending {
                    Self::held(s, n)
                } else {
                    s.dur[n]
                };
                let mut ends = [0u8; E];
                for (ei, end_slot) in ends.iter_mut().enumerate() {
                    *end_slot = self.end(mask, ei).max(s.trim[n][ei]);
                }
                let mut ns = *s;
                ns.asked[n] = Some(AskReply {
                    newest: self.newest(s, n),
                    ends,
                    trim: s.trim[n],
                });
                out.push((ns, 0));
            }

            // Delete(n)
            if s.floor[n] < self.floor {
                let mut ns = *s;
                ns.floor[n] = self.floor;
                for ei in 0..E {
                    if ((ei + 1) as u8) < self.floor {
                        for seq in 0..self.max_seq {
                            let bm = batch_bit(ei, seq);
                            ns.pend[n] &= !bm;
                            ns.dur[n] &= !bm;
                        }
                    }
                }
                out.push((ns, 0));
            }

            // Wipe(n)
            if s.wipes < self.max_wipes {
                let mut ns = *s;
                ns.wipes += 1;
                ns.pend[n] = 0;
                ns.dur[n] = 0;
                ns.trim[n] = [0; E];
                out.push((ns, 0));
            }
        }

        // Fold(f, r)
        if self.round(s) {
            for fi in 0..E {
                let f = (fi + 1) as u8;
                if f <= s.mark {
                    continue;
                }
                for r in Self::said(s) {
                    let newer_ok = if self.all_newer {
                        Self::said(s).all(|n| s.asked[n].unwrap().newest > f)
                    } else {
                        s.asked[r].unwrap().newest > f
                    };
                    if !newer_ok {
                        continue;
                    }

                    let past = |ei: usize, n: usize, fr: i8| -> bool {
                        let ask = s.asked[n].unwrap();
                        let trim_v = if self.trim_done { ask.trim[ei] } else { 0 };
                        (fr as u8).max(trim_v) >= ask.ends[ei]
                    };

                    let mut new_pos = [NONE; E];
                    let mut new_dead = s.dead;
                    for (ei, slot) in new_pos.iter_mut().enumerate() {
                        let ep = (ei + 1) as u8;
                        let fr = Self::from(s, ei);
                        let done = fr == NONE
                            || if self.all_ends {
                                Self::said(s).all(|n| past(ei, n, fr))
                            } else {
                                past(ei, r, fr)
                            };
                        *slot = if ep > f {
                            s.pos[ei]
                        } else if done {
                            NONE
                        } else if self.name_unread {
                            fr
                        } else {
                            s.pos[ei]
                        };
                        if ep <= f && *slot != NONE {
                            let gone = Self::said(s).all(|n| {
                                let ask = s.asked[n].unwrap();
                                ask.trim[ei] >= ask.ends[ei]
                            });
                            if gone {
                                new_dead = true;
                            }
                        }
                    }

                    let mut ns = *s;
                    ns.pos = new_pos;
                    ns.dead = new_dead;
                    ns.mark = f;
                    if self.forget {
                        // (the client's fold is the first round of its forget, same answers)
                        let now = self.gone(&ns, r);
                        ns.gone = std::array::from_fn(|ei| (now >> ei) & 1);
                    }
                    ns.asked = [None; MAX_N];
                    out.push((ns, 0));
                }
            }
        }

        // Forget(r): a fold's round drops each unfenced epoch above the mark that retention
        // took all of, by `forget_rounds` rounds in a row (the client's `forget`).
        // Unnamed, it reads from each node's trim on: what retention took is read by no one
        // again, and a batch after is read.
        if self.forget && self.round(s) {
            for r in Self::said(s) {
                let now = self.gone(s, r);
                let mut ns = *s;
                for ei in 0..E {
                    ns.gone[ei] = if now & (1 << ei) != 0 {
                        s.gone[ei] + 1
                    } else {
                        0
                    };
                    if ns.gone[ei] >= self.forget_rounds {
                        ns.pos[ei] = NONE;
                        ns.gone[ei] = 0;
                    }
                }
                ns.asked = [None; MAX_N];
                out.push((ns, 0));
            }
        }

        // GiveUp
        if (0..self.nodes).any(|n| s.asked[n].is_some()) {
            let mut ns = *s;
            ns.asked = [None; MAX_N];
            out.push((ns, 0));
        }
    }

    fn invariants(&self, s: &State) -> Result<(), &'static str> {
        // TypeOK
        if s.mark > E as u8
            || s.pos
                .iter()
                .any(|&p| p != NONE && (p < 0 || (p as u8) > self.max_seq))
        {
            return Err("TypeOK");
        }

        // NoAckedSkipped
        for ei in 0..E {
            let ep = (ei + 1) as u8;
            for seq in 0..self.max_seq {
                let bm = batch_bit(ei, seq);
                if (s.acked & bm) != 0 && (s.delivered & bm) == 0 {
                    let deleted = (0..self.nodes).any(|n| ep < s.floor[n]);
                    let trimmed = (0..self.nodes).any(|n| seq < s.trim[n][ei]);
                    if !deleted && !trimmed {
                        let fr = Self::from(s, ei);
                        if fr == NONE || fr > seq as i8 {
                            return Err("NoAckedSkipped");
                        }
                    }
                }
            }
        }

        // Once
        if s.twice {
            return Err("Once");
        }

        // NoDead
        if s.dead {
            return Err("NoDead");
        }

        // NoRefusedRead: no read is sent with a cursor a node refuses
        if s.refused {
            return Err("NoRefusedRead");
        }

        Ok(())
    }
}

fn default_model() -> CursorBound {
    CursorBound {
        nodes: 3,
        max_seq: 1,
        copies: 2,
        floor: 0,
        max_wipes: 0,
        trims: false,
        fence: true,
        all_newer: true,
        all_ends: true,
        pending: true,
        name_unread: true,
        no_fenced_copy: true,
        trim_done: true,
        whole: true,
        forget: false,
        forget_all: true,
        forget_taken: true,
        forget_rounds: 3,
        ask_then_read: true,
        cap: None,
        hold: true,
        epochs: 2,
        clock_ahead: false,
        newest_plus_one: true,
        reader: true,
    }
}

fn run_with(f: fn(&mut CursorBound)) -> CheckResult {
    let mut m = default_model();
    f(&mut m);
    check_safety(&m)
}

/// `WriterResumes` with a producer whose clock is ahead: the writer's side alone (the checker
/// keeps the graph whole for a liveness property; the reader's invariants are
/// `run_clock_ahead_read`'s).
fn run_clock_ahead(f: fn(&mut CursorBound)) -> CheckResult {
    let mut m = default_model();
    (m.clock_ahead, m.epochs, m.max_wipes, m.reader) = (true, 3, 1, false);
    f(&mut m);
    check_liveness(&m)
}

/// The reader's invariants (`NoAckedSkipped`, `Once`, ...) with a producer whose clock is ahead
/// and the restarted one past it.
fn run_clock_ahead_read(f: fn(&mut CursorBound)) -> CheckResult {
    let mut m = default_model();
    (m.clock_ahead, m.epochs) = (true, 3);
    f(&mut m);
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "cursor/MC_cursorbound",
            spec: "CursorBound",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_with(|m| m.max_wipes = 1),
        },
        // one producer's clock ahead of the others' by more than the bound; one of the others
        // restarts and must have a batch acknowledged (re-epoching past the newest epoch a node
        // names), and every invariant still holds
        Case {
            name: "cursor/MC_cursorbound_clock_ahead",
            spec: "CursorBound",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_clock_ahead(|_| {}),
        },
        // re-epoching to max(clock, old + 1) alone: shut out while the clock is behind
        Case {
            name: "cursor/MC_cursorbound_clock_ahead_own_clock",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("WriterResumes"),
            nightly: false,
            run: || run_clock_ahead(|m| m.newest_plus_one = false),
        },
        Case {
            name: "cursor/MC_cursorbound_clock_ahead_read",
            spec: "CursorBound",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_clock_ahead_read(|m| {
                    (m.nodes, m.max_wipes) = (2, 1);
                })
            },
        },
        Case {
            name: "cursor/MC_cursorbound_counts_fenced",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("NoAckedSkipped"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.max_wipes = 1;
                    m.no_fenced_copy = false;
                })
            },
        },
        Case {
            name: "cursor/MC_cursorbound_delete",
            spec: "CursorBound",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_with(|m| m.floor = 2),
        },
        Case {
            name: "cursor/MC_cursorbound_durable_ends",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("NoAckedSkipped"),
            nightly: false,
            run: || run_with(|m| m.pending = false),
        },
        Case {
            name: "cursor/MC_cursorbound_ends_here",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("NoAckedSkipped"),
            nightly: false,
            run: || run_with(|m| m.all_ends = false),
        },
        Case {
            name: "cursor/MC_cursorbound_forget",
            spec: "CursorBound",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_with(|m| {
                    m.trims = true;
                    m.forget = true;
                    m.max_wipes = 0;
                })
            },
        },
        // more epochs live than the cap names (a cap of none: one named is over it, as 4,097
        // are over a node's 4,096), retention lagging on a node (trims are each node's own)
        // and a node that does not answer a round (no fold, no forget)
        Case {
            name: "cursor/MC_cursorbound_cap_hold",
            spec: "CursorBound",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_with(|m| {
                    (m.trims, m.forget, m.cap) = (true, true, Some(0));
                })
            },
        },
        Case {
            name: "cursor/MC_cursorbound_cap_no_hold",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("NoRefusedRead"),
            nightly: false,
            run: || {
                run_with(|m| {
                    (m.trims, m.forget, m.cap, m.hold) = (true, true, Some(0), false);
                })
            },
        },
        Case {
            name: "cursor/MC_cursorbound_forget_wipe",
            spec: "CursorBound",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_with(|m| {
                    m.trims = true;
                    m.forget = true;
                    m.max_wipes = 1;
                    m.nodes = 2;
                })
            },
        },
        Case {
            name: "cursor/MC_cursorbound_forget_rounds_wipe",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("Once"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.trims = true;
                    m.forget = true;
                    m.max_wipes = 1;
                    m.nodes = 2;
                    m.forget_rounds = 2;
                })
            },
        },
        Case {
            name: "cursor/MC_cursorbound_forget_here",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("Once"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.trims = true;
                    m.forget = true;
                    m.forget_all = false;
                })
            },
        },
        Case {
            name: "cursor/MC_cursorbound_forget_rounds",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("Once"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.trims = true;
                    m.forget = true;
                    m.forget_rounds = 2;
                })
            },
        },
        Case {
            name: "cursor/MC_cursorbound_forget_read_between",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("Once"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.trims = true;
                    m.forget = true;
                    m.ask_then_read = false;
                })
            },
        },
        Case {
            name: "cursor/MC_cursorbound_forget_read",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("Once"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.trims = true;
                    m.forget = true;
                    m.forget_taken = false;
                })
            },
        },
        Case {
            name: "cursor/MC_cursorbound_newer_here",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("NoAckedSkipped"),
            nightly: false,
            run: || run_with(|m| m.all_newer = false),
        },
        // two batches an epoch: the newest a node names is itself not folded, as it takes more
        Case {
            name: "cursor/MC_cursorbound_two_batches",
            spec: "CursorBound",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_with(|m| {
                    m.nodes = 2;
                    m.max_seq = 2;
                })
            },
        },
        // the nodes that answered taken for all of them: a gateway that asked one, or lacks one's
        // answer and does not say so
        Case {
            name: "cursor/MC_cursorbound_not_whole",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("NoAckedSkipped"),
            nightly: false,
            run: || run_with(|m| m.whole = false),
        },
        Case {
            name: "cursor/MC_cursorbound_forget_not_whole",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("Once"),
            nightly: false,
            run: || {
                run_with(|m| {
                    // (every fence closed to it: forget alone)
                    (m.trims, m.forget, m.whole, m.epochs) = (true, true, false, 1);
                })
            },
        },
        Case {
            name: "cursor/MC_cursorbound_no_fence",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("NoAckedSkipped"),
            nightly: false,
            run: || run_with(|m| m.fence = false),
        },
        Case {
            name: "cursor/MC_cursorbound_trim",
            spec: "CursorBound",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                run_with(|m| {
                    m.nodes = 2;
                    m.copies = 1;
                    m.trims = true;
                })
            },
        },
        Case {
            name: "cursor/MC_cursorbound_trim_named",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("NoDead"),
            nightly: false,
            run: || {
                run_with(|m| {
                    m.nodes = 2;
                    m.copies = 1;
                    m.trims = true;
                    m.trim_done = false;
                })
            },
        },
        Case {
            name: "cursor/MC_cursorbound_two_wipes",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("NoAckedSkipped"),
            nightly: false,
            run: || run_with(|m| m.max_wipes = 2),
        },
        Case {
            name: "cursor/MC_cursorbound_unnamed",
            spec: "CursorBound",
            source_file: file!(),
            expect: Some("NoAckedSkipped"),
            nightly: false,
            run: || run_with(|m| m.name_unread = false),
        },
        Case {
            name: "cursor/Nightly_cursorbound_clock_ahead_read",
            spec: "CursorBound",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || run_clock_ahead_read(|_| {}),
        },
        Case {
            name: "cursor/Nightly_cursorbound",
            spec: "CursorBound",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                run_with(|m| {
                    m.max_seq = 2;
                    m.max_wipes = 1;
                })
            },
        },
    ]
}
