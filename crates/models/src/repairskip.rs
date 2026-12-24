//! RepairSkip (the 50k list's item (c)): a peer's inventory for a node's repair leaves out a log
//! the node has acknowledged, by replicate, up to its frontier. Repair then reads, decodes and
//! looks up only what replication has not confirmed. Modelled before it is built, as AGENTS.md
//! asks: each rule of the design has a switch, and a config that turns it off must fail.
//!
//! One log, written at node A (its origin) and replicated to node B. A replicate can be lost;
//! B acknowledges what it took, under write caching before it syncs; B can crash and lose its
//! unsynced tail, and start again in its next incarnation. B's repair asks A's inventory, with
//! B's incarnation (`Control::Inventory`, `Node::repair_peer`); A answers with the log's frontier
//! unless it skips the log for B (`Store::inventory`'s `skip`, `Node::acked_whole`), and B
//! fetches what it lacks of it (`Node::fetch_missing`).
//!
//! The rules, and what each is for:
//! - `contiguous_acks`: A skips the log only if B acknowledged every sequence of it up to its
//!   high, not only the highest. Otherwise a replicate that was lost, below one acknowledged,
//!   hides its batch.
//! - `reset_on_restart`: a request carries B's incarnation, and A forgets B's acknowledgements
//!   of an older one. Otherwise what B acknowledged and then lost in a crash (write caching) is
//!   skipped for good.
//! - `ack_carries_incarnation`: an acknowledgement carries the incarnation that sent it, and A
//!   records only one of the incarnation it holds acknowledgements of. Otherwise an
//!   acknowledgement on the wire as B restarts is counted for its next incarnation, though the
//!   crash lost its batch: hidden once a repair's fetch after the restart fails.
//!
//! Repair follows A's log a page at a time (`Control::Inventory { from, .. }`): B's position is
//! the LSN it has followed A's log to (`Store::set_peer`), kept with its checkpoint, which
//! covers only what B synced (`Store::begin_checkpoint`); a crash puts B back at the position
//! its checkpoint kept. Here A's log holds one log, sequence `k` at LSN `k`. Two more rules:
//! - `skip_by_page` (`Judge::Page`): A judges a page by the page's own records, skipping the
//!   log if B acknowledged every sequence up to the end of the last of them, before it looks up
//!   the log's frontier (`Store::inventory`'s `skip`). Each record is judged in the page that
//!   holds its LSN, and B reads every LSN once. `Judge::Log` is an earlier change's rule: up to the log's
//!   high, after the frontier (an earlier change's `leave_acked`, which this replaced). `Judge::Outside`
//!   judges a page by the records before it, an LSN outside the page: it must fail.
//! - `synced_checkpoint`: B's checkpoint keeps its position only with what it holds synced.
//!   Otherwise a crash loses a batch whose LSN its position has passed.
//!
//! `from_b`: the log is written at B (its origin) and replicated to A, and A's log holds what it
//! took, in the order it took it. B holds what it sends (`Node::append` writes before it fans
//! out); A records a replicate B sent as it records an acknowledgement (`Node::replicate`'s
//! `acked_by` of the link's peer), and skips the log for B on it alike. Without it A named every
//! log B wrote to B's own repair (a frontier looked up on both nodes for each: a tenth of a
//! node's CPU at 50k streams). One more rule, the same as `ack_carries_incarnation` and switched
//! by it: a replicate is recorded under the incarnation B said in its hello on the link that
//! carried it (`Hello::incarnation`, `Ident::Peer`), never under the one A has heard of last:
//! one on the way as B restarts carries the batch its crash lost. A replicate can be lost, and
//! B writes the lowest sequence it does not hold next (a writer's retry of one a crash lost).
//! `contiguous_acks` is not needed this way (B holds all it sent in an incarnation), and its
//! config passes. One more rule: `send_held`: B sends a batch on only once it holds it
//! (`Node::append` stores a batch whose reserve was not new before it fans out: a closed epoch
//! or an index that did not read is not sent). Otherwise A records a batch B never took.
//!
//! Releases (both ways): B gives the log's stream up (`Store::release`, a hand-off) and later
//! gets it back, in the same process, and repairs from A's start again (`Node::adopt_list`'s
//! `forget_peers`). Rule `release_renews`: B's identity in A's records (`Node::asker`: its
//! incarnation and the streams it has given up) changes at a release, so what A recorded of
//! it before says nothing after. Otherwise what B gave up is skipped for good.
//!
//! Lost replies (A to B): B takes a replicate and its acknowledgement is lost on the way (`lose_acks`:
//! the sender gave up on the reply, a timeout or a link that went down). A counts each batch below
//! target for B from its send until an acknowledgement says B holds it (`Node::track`, `under`,
//! `leader0_under_replicated_batches`); B's inventory leaves out what A sent it (`from_b`), so no
//! frontier of B's clears it either. Rule `resend`: A sends B again a batch it still counts
//! (`Node::resend_unconfirmed`, at each repair pass to B), and B's acknowledgement of the copy it
//! holds clears it and records it. Otherwise the count, and the log's name in A's inventory for B,
//! stay for good: invariant `Overcounted`.
//!
//! Dormancy (`dormancy`): A's stream leaves RAM (`Store::evict`, idle or over the budget) and
//! comes back with its next write. Rule `prune`: A drops its record of the log then
//! (`Node::prune_acked`, at each repair pass), which bounds the records by the logs in RAM, not
//! every log A ever sent (at 1M streams the record held one entry each, ~0.5 GiB a node and a
//! third of its appends' throughput: an earlier change). A dropped record only names the log again, so
//! `Hidden` holds with it, the log written again after it included (its record then starts
//! mid-log and names it at every write). Off, a dormant log keeps its record for good:
//! invariant `Kept`.
//!
//! Rule `whole_answers`: a read that fails at A (its index, a dormant stream's summary) is an
//! error, which leaves B's position where it is, never an answer without what did not read
//! (`Store::log_batches_below`, `Store::inventory`). Otherwise B goes past a batch no page names.
//!
//! Rule `keeps_place`: past a page that failed so, B goes on to A's later pages in the same pass
//! and stores what they name, and its position stays before the page that failed
//! (`NodeOf::repair_peer`'s `failed`). Otherwise the position it saves after a later page is past
//! what the failed one had.
//!
//! Invariant: `Hidden` never holds: a batch A holds that B neither holds nor has a replicate of
//! on the way, whose LSN B's position has passed, and that A's inventory would skip for B in
//! every page of the rest of its log now.

use crate::checker::{Case, CheckResult, FairModel, Model, check_liveness, check_safety};

const ACKS: usize = 3;
const SEQS: usize = 5;

/// What A judges a page by: the log's high, the page's own records
/// (`Store::inventory`'s `skip`), or (wrong) the records before the page.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Judge {
    Log,
    Page,
    Outside,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct St {
    /// A holds sequences `0..end` of the log.
    end: u8,
    /// What B holds (durable or not), and of that what is durable: bit `k` for sequence `k`.
    has: u8,
    durable: u8,
    /// Replicates on the way to B.
    reps: u8,
    /// Acknowledgements on the way to A: (sequence, B's incarnation then).
    acks: [Option<(u8, u8)>; ACKS],
    /// What A counts below target for B (`under`): sent, and no acknowledgement of it recorded.
    under: u8,
    /// What B took by replicate from A, as B records it (`Node::replicate`'s `acked_by`: in
    /// memory, lost when it crashes or gives the stream up).
    rep_got: u8,
    /// A's record of B's acknowledgements: the incarnation they are of, and the sequences
    /// (`Acked`, which `Node::acked_by` records and `Acked::covers` reads: runs, merged in any
    /// order, the same set of sequences while they are fewer than `ACKED_RUNS`; past it the lowest
    /// run goes, which only names the log again).
    acked: (u8, u8),
    /// B's identity in A's records (its incarnation and releases); crashes and releases so far.
    inc: u8,
    crashes: u8,
    released: u8,
    /// B's position in A's log, and the one its checkpoint keeps.
    pos: u8,
    cp: u8,
    /// `from_b`: the sequence at each LSN of A's log (else sequence `k` is at LSN `k`).
    alog: [u8; SEQS],
    /// A's stream is out of RAM (`dormancy`), till A writes to it again.
    dormant: bool,
}

struct RepairSkip {
    max_seq: u8,
    crashes: u8,
    write_caching: bool,
    contiguous_acks: bool,
    reset_on_restart: bool,
    ack_carries_incarnation: bool,
    judge: Judge,
    synced_checkpoint: bool,
    /// Records of A's log a page names.
    page: u8,
    /// The log is written at B and replicated to A (`acks` are the replicates on the way).
    from_b: bool,
    send_held: bool,
    releases: u8,
    release_renews: bool,
    /// An acknowledgement can be lost on the way to A.
    lose_acks: bool,
    resend: bool,
    /// A's stream can leave RAM (`Store::evict`).
    dormancy: bool,
    prune: bool,
    /// A read that fails at A (its index, a dormant stream's summary) answers an error, not
    /// what it read as if it were all.
    whole_answers: bool,
    /// B's position stays before a page that failed, whatever it stores of the later ones.
    keeps_place: bool,
}

impl RepairSkip {
    fn base() -> Self {
        Self {
            max_seq: 4,
            crashes: 2,
            write_caching: true,
            contiguous_acks: true,
            reset_on_restart: true,
            ack_carries_incarnation: true,
            judge: Judge::Page,
            synced_checkpoint: true,
            page: 2,
            from_b: false,
            send_held: true,
            releases: 0,
            release_renews: true,
            lose_acks: false,
            resend: false,
            dormancy: false,
            prune: false,
            whole_answers: true,
            keeps_place: true,
        }
    }

    /// The sequence at LSN `i` of A's log.
    fn seq_at(&self, s: &St, i: u8) -> u8 {
        if self.from_b { s.alog[i as usize] } else { i }
    }

    /// The sequences at LSNs `lo..hi` of A's log (bits).
    fn seqs(&self, s: &St, lo: u8, hi: u8) -> u8 {
        (lo..hi).fold(0, |b, i| b | 1 << self.seq_at(s, i))
    }

    /// The end of the highest sequence at LSNs `lo..hi` (0 if none): a page whose records
    /// the record covers up to it is skipped, each record judged by its own end.
    fn seq_end(&self, s: &St, lo: u8, hi: u8) -> u8 {
        (lo..hi).map(|i| self.seq_at(s, i) + 1).max().unwrap_or(0)
    }

    /// Whether A's inventory skips the log for B at incarnation `inc`, given its record, in the
    /// page of LSNs `lo..hi`.
    fn skips(&self, s: &St, acked: (u8, u8), inc: u8, lo: u8, hi: u8) -> bool {
        if self.reset_on_restart && acked.0 != inc {
            return false;
        }
        let to = match self.judge {
            Judge::Log => self.seq_end(s, 0, s.end),
            Judge::Page => self.seq_end(s, lo, hi),
            Judge::Outside => self.seq_end(s, 0, lo),
        };
        if to == 0 {
            return self.judge == Judge::Outside;
        }
        let all = (1u8 << to) - 1;
        match self.contiguous_acks {
            true => acked.1 & all == all,
            false => acked.1 & (1 << (to - 1)) != 0,
        }
    }

    /// What B's inventory says it holds that A still counts below target (`Node::confirm`): its
    /// contiguous run from the first, unless all it holds it took from A by replicate (its
    /// inventory then leaves the log out for A: `from_b`'s skip). None if that clears nothing.
    fn frontier_clears(&self, s: &St) -> Option<u8> {
        let pre = (1u8 << (!s.has).trailing_zeros()) - 1;
        let skipped = s.has != 0 && s.has & !s.rep_got == 0 && s.has == pre;
        (!skipped && s.under & pre != 0).then_some(pre)
    }

    /// Whether A would skip the log for B in every page of the rest of its log, from B's
    /// position: none of them names it.
    fn skips_rest(&self, s: &St) -> bool {
        let mut lo = s.pos;
        while lo < s.end {
            let hi = (lo + self.page).min(s.end);
            if !self.skips(s, s.acked, s.inc, lo, hi) {
                return false;
            }
            lo = hi;
        }
        true
    }
}

impl Model for RepairSkip {
    type State = St;

    fn init(&self) -> Vec<St> {
        vec![St {
            end: 0,
            has: 0,
            durable: 0,
            reps: 0,
            acks: [None; ACKS],
            under: 0,
            rep_got: 0,
            acked: (0, 0),
            inc: 0,
            crashes: 0,
            released: 0,
            pos: 0,
            cp: 0,
            alog: [0; SEQS],
            dormant: false,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        // B appends the lowest sequence it does not hold and replicates it to A (`Node::append`:
        // its own write begun first); the replicate carries B's incarnation (its link's hello)
        let next = (!s.has).trailing_zeros() as u8;
        if self.from_b
            && next < self.max_seq
            && let Some(slot) = s.acks.iter().position(|a| a.is_none())
        {
            let mut ns = *s;
            ns.acks[slot] = Some((next, s.inc));
            // (`send_held` off: its own write failed after it sent, a closed epoch or an
            // index read that failed)
            if !self.send_held {
                out.push(ns);
            }
            ns.has |= 1 << next;
            if !self.write_caching {
                ns.durable |= 1 << next;
            }
            out.push(ns);
        }
        // A appends its log's next batch and replicates it to B (`Node::append`)
        if !self.from_b && s.end < self.max_seq {
            let mut ns = *s;
            ns.reps |= 1 << s.end;
            ns.under |= 1 << s.end;
            ns.end += 1;
            ns.dormant = false;
            out.push(ns);
        }
        // A sends B again a batch it still counts below target, none of it on the way
        // (`Node::resend_unconfirmed`)
        if self.resend {
            for k in 0..s.end {
                let bit = 1 << k;
                let on_way = s.reps & bit != 0 || s.acks.contains(&Some((k, s.inc)));
                if s.under & bit != 0 && !on_way {
                    let mut ns = *s;
                    ns.reps |= bit;
                    out.push(ns);
                }
            }
        }
        for k in 0..s.end {
            let bit = 1 << k;
            if s.reps & bit == 0 {
                continue;
            }
            // lost on the way
            let mut ns = *s;
            ns.reps &= !bit;
            out.push(ns);
            // B takes it (`Node::replicate`), and acknowledges it: under write caching before
            // it syncs
            if let Some(slot) = s.acks.iter().position(|a| a.is_none()) {
                let mut ns = *s;
                ns.reps &= !bit;
                ns.has |= bit;
                ns.rep_got |= bit;
                if !self.write_caching {
                    ns.durable |= bit;
                }
                ns.acks[slot] = Some((k, s.inc));
                out.push(ns);
            }
        }
        // A records an acknowledgement; `from_b`: A takes B's replicate into its log (once) and
        // records it as one (`Node::replicate`), or it is lost on the way
        for (slot, a) in s.acks.iter().enumerate() {
            let Some((k, inc)) = *a else { continue };
            let mut ns = *s;
            ns.acks[slot] = None;
            // (lost on the way: the sender gave up on the reply)
            if self.from_b || self.lose_acks {
                out.push(ns);
            }
            ns.under &= !(1 << k);
            if self.from_b && self.seqs(s, 0, s.end) & 1 << k == 0 {
                ns.alog[s.end as usize] = k;
                ns.end += 1;
                ns.dormant = false;
            }
            if !self.ack_carries_incarnation || inc == s.acked.0 {
                ns.acked.1 |= 1 << k;
            } else if inc > s.acked.0 {
                ns.acked = (inc, 1 << k);
            }
            out.push(ns);
        }
        // A's repair asks B's inventory (`Node::repair_peer`, `Node::confirm`): B names the log
        // with its contiguous frontier unless all it holds of it, from the first, it took from A
        // by replicate (`from_b`'s skip), and A counts no sequence below that frontier
        if !self.from_b
            && let Some(pre) = self.frontier_clears(s)
        {
            let mut ns = *s;
            ns.under &= !pre;
            out.push(ns);
        }
        // A's stream leaves RAM; `prune`: A drops its record of the log (`Node::prune_acked`)
        if self.dormancy && !s.dormant {
            let mut ns = *s;
            ns.dormant = true;
            out.push(ns);
        }
        if self.prune && s.dormant && s.acked.1 != 0 {
            let mut ns = *s;
            ns.acked.1 = 0;
            out.push(ns);
        }
        // B syncs what it holds
        if s.durable != s.has {
            let mut ns = *s;
            ns.durable = s.has;
            out.push(ns);
        }
        // B checkpoints (`Store::begin_checkpoint`): its position, with what it holds synced
        let mut ns = *s;
        ns.cp = s.pos;
        if self.synced_checkpoint {
            ns.durable = s.has;
        }
        if ns != *s {
            out.push(ns);
        }
        // B crashes: what it had not synced is lost, it is back at its checkpoint's position,
        // and it starts again in its next incarnation
        if s.crashes < self.crashes {
            let mut ns = *s;
            ns.has = s.durable;
            ns.rep_got = 0;
            ns.pos = s.cp;
            ns.inc += 1;
            ns.crashes += 1;
            out.push(ns);
        }
        // B gives the stream up (a hand-off) and gets it back, in the same process: it holds
        // none of it and follows A's log from its start again
        if s.released < self.releases {
            let mut ns = *s;
            (ns.has, ns.durable, ns.pos, ns.cp, ns.rep_got) = (0, 0, 0, 0, 0);
            ns.released += 1;
            if self.release_renews {
                ns.inc += 1;
            }
            out.push(ns);
        }
        // B's repair asks A's inventory for the page from its position, with its incarnation
        // (`Node::repair_peer`), and fetches what it lacks of a log A does not skip, from its
        // contiguous end to A's high (`Node::fetch_missing`); then goes on from the page's end.
        // Or its fetch fails, after A answered (a `FetchLog` that errs: it asks again)
        let mut ns = *s;
        if self.reset_on_restart && s.acked.0 != s.inc {
            ns.acked = (s.inc, 0);
        }
        if ns != *s {
            out.push(ns);
        }
        if s.pos < s.end {
            let hi = (s.pos + self.page).min(s.end);
            if !self.skips(&ns, ns.acked, s.inc, s.pos, hi) {
                let all = self.seqs(s, 0, s.end);
                ns.has |= all;
                if !self.write_caching {
                    ns.durable |= all;
                }
            }
            ns.pos = hi;
            out.push(ns);
            // A's read of its index fails, and it answers as if it held no more
            // (`Store::log_batches`, `Store::inventory`): B goes on past what it did not get
            if !self.whole_answers {
                (ns.has, ns.durable) = (s.has, s.durable);
                out.push(ns);
            }
            // A's read for that page fails, and B asks for a later one in the same pass
            // (`repair_peer`'s `failed`), any of them: those between may fail too. Named there,
            // the log is fetched from B's contiguous end (`fetch_log`), whole, or that fails too
            let acked = ns.acked;
            let mut lo = hi;
            while lo < s.end {
                let hi = (lo + self.page).min(s.end);
                let mut ns = St { acked, ..*s };
                if !self.keeps_place {
                    ns.pos = hi;
                    out.push(ns);
                }
                if !self.skips(s, acked, s.inc, lo, hi) {
                    let all = self.seqs(s, 0, s.end);
                    ns.has |= all;
                    if !self.write_caching {
                        ns.durable |= all;
                    }
                    out.push(ns);
                }
                lo = hi;
            }
        }
    }

    fn check_inv(&self, s: &St, _has_next: bool) -> Result<(), &'static str> {
        let all = self.seqs(s, 0, s.end);
        let passed = self.seqs(s, 0, s.pos);
        let lacks = all & !s.has & !s.reps & passed;
        if lacks != 0 && self.skips_rest(s) {
            return Err("Hidden");
        }
        // nothing on the way, B holds a batch A counts below target for it, and no step can
        // clear the count: B's frontier does not name it, and A does not send it again (the
        // checker checks safety: this names the states the count can never leave)
        let quiet = s.reps == 0 && s.acks.iter().all(Option::is_none);
        let stuck = self.frontier_clears(s).is_none() && !self.resend;
        if !self.from_b && quiet && s.under & s.has != 0 && stuck {
            return Err("Overcounted");
        }
        // a dormant log's record, nothing on the way that would add to it, and no step drops it
        if s.dormant && s.acked.1 != 0 && quiet {
            let mut dropped = *s;
            dropped.acked.1 = 0;
            let mut next = Vec::new();
            self.next(s, &mut next);
            if !next.contains(&dropped) {
                return Err("Kept");
            }
        }
        Ok(())
    }
}

// C1 (private:docs/MESH-SCALING.md). Project RepairSkip onto one durable page at A,
// missing at B after a lost replicate. No acknowledgement can suppress it.
// Bits are distinct list_key identities in adoption rank order. The first
// two share a version. Only the middle list assigns the stream to B.
const HOLDER: u8 = 2;

fn current(lists: u8) -> u8 {
    1 << lists.ilog2()
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Page {
    Idle,
    Asked(u8),
    Answered(u8, bool),
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct Move {
    server: u8,
    asker: u8,
    page: Page,
    passed: bool,
    has: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum Filter {
    Safe,
    ServerOnly,
    CurrentOnly,
    VersionOnly,
    NoRewind,
}

impl Filter {
    // Control::Inventory at A. Unknown list keys force the unfiltered answer.
    fn names(self, server: u8, asked: u8) -> bool {
        let needed = match self {
            Self::ServerOnly => current(server),
            Self::CurrentOnly => current(asked),
            _ => asked,
        };
        needed & !server != 0 || needed & HOLDER != 0
    }

    fn accepts(self, asked: u8, now: u8) -> bool {
        // Node::repair_peer before C1 compared only the version at set_peer;
        // NodeOf::save_cursor now compares the placement snapshot itself.
        if self == Self::VersionOnly {
            (current(asked) == 4) == (current(now) == 4)
        } else {
            current(asked) == current(now)
        }
    }
}

impl Model for Filter {
    type State = Move;

    fn init(&self) -> Vec<Move> {
        vec![Move {
            server: 1,
            asker: 1,
            page: Page::Idle,
            passed: false,
            has: false,
        }]
    }

    fn next(&self, s: &Move, out: &mut Vec<Move>) {
        // Node::adopt_list on either side, including skipping a list. A gain
        // rewinds B's cursor. A delayed request or response survives the move.
        for key in [HOLDER, 4] {
            if key > current(s.server) {
                out.push(Move {
                    server: s.server | key,
                    ..*s
                });
            }
            if key > current(s.asker) {
                out.push(Move {
                    asker: s.asker | key,
                    passed: s.passed && (key != HOLDER || *self == Self::NoRewind),
                    ..*s
                });
            }
        }
        // Hand-off completes (record_handed_off). Forget previous lists.
        if current(s.server) != s.server {
            out.push(Move {
                server: current(s.server),
                ..*s
            });
        }
        if current(s.asker) != s.asker && s.passed {
            out.push(Move {
                asker: current(s.asker),
                ..*s
            });
        }
        if s.page != Page::Idle {
            // Lost request, reply or failed fetch. Retry from the same cursor.
            out.push(Move {
                page: Page::Idle,
                ..*s
            });
        }
        match s.page {
            Page::Idle if !s.passed => out.push(Move {
                page: Page::Asked(s.asker),
                ..*s
            }),
            Page::Asked(keys) => out.push(Move {
                page: Page::Answered(keys, self.names(s.server, keys)),
                ..*s
            }),
            Page::Answered(keys, named) if self.accepts(keys, s.asker) => {
                // Node::fetch_missing fetches for current holders only.
                out.push(Move {
                    page: Page::Idle,
                    passed: true,
                    has: s.has || (named && current(s.asker) == HOLDER),
                    ..*s
                });
            }
            _ => {}
        }
    }

    fn check_step(&self, _: &Move, s: &Move) -> Result<(), &'static str> {
        if s.passed && current(s.asker) == HOLDER && !s.has {
            return Err("Hidden");
        }
        Ok(())
    }

    fn check_inv(&self, s: &Move, _: bool) -> Result<(), &'static str> {
        // Conservative C1 contract (Node::takes). Stronger than fetch_missing:
        // omission for a former holder alone does not demonstrate data loss.
        if let Page::Answered(keys, false) = s.page
            && current(keys) != HOLDER
            && keys & HOLDER != 0
        {
            return Err("OmittedDuringMove");
        }
        Ok(())
    }
}

/// The resend of what peers have not confirmed (`Node::resend_unconfirmed`), over several logs:
/// log 0's batch the peer refuses for good (a closed epoch, other bytes it keeps), log 1 is
/// busy (a batch unconfirmed again and again: the adversary's `Arrive`), log 2 is quiet with
/// one unconfirmed batch. A pass sends at most `budget` batches (count and bytes alike here).
/// Rules: `rotate` (each pass starts where the last stopped, as `settle_contested`), and
/// `skip_refused` (a refusal skips its log; only a send that fails stops the pass, the link
/// down). Today's code had neither: the pass started at the lowest log every time and stopped
/// at the first refusal, and the quiet log behind the refused one waited for good.
/// Property `ResendDrains`: under weak fairness of the pass, a log that takes no new batch
/// is eventually confirmed.
mod resend {
    use super::*;

    const LOGS: u8 = 3;
    const REFUSED: u8 = 0;
    const BUSY: u8 = 1;
    const QUIET: u8 = 2;

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub struct St {
        /// Logs with an unconfirmed batch, bits.
        under: u8,
        /// Logs a pass sent to and the peer confirmed, bits: the goal is the quiet log's, so a
        /// pass that clears what it did not send counts nothing.
        confirmed: u8,
        /// Where the next pass starts.
        start: u8,
    }

    pub struct Resend {
        pub rotate: bool,
        pub skip_refused: bool,
        pub budget: u8,
    }

    impl Resend {
        fn pass(&self, s: &St) -> St {
            let mut ns = *s;
            let mut sent = 0;
            let from = if self.rotate { s.start } else { 0 };
            for k in 0..LOGS {
                let l = (from + k) % LOGS;
                if s.under & (1 << l) == 0 {
                    continue;
                }
                if sent == self.budget {
                    break;
                }
                sent += 1;
                if l == REFUSED {
                    if !self.skip_refused {
                        break;
                    }
                    continue;
                }
                ns.under &= !(1 << l);
                ns.confirmed |= 1 << l;
            }
            if self.rotate {
                ns.start = (s.start + 1) % LOGS;
            }
            ns
        }
    }

    impl Model for Resend {
        type State = St;
        fn init(&self) -> Vec<St> {
            vec![St {
                under: 0b111,
                confirmed: 0,
                start: 0,
            }]
        }
        fn next(&self, s: &St, out: &mut Vec<St>) {
            let mut v = vec![];
            self.next_fair(s, &mut v);
            out.extend(v.into_iter().map(|x| x.0));
        }
        fn check_inv(&self, _s: &St, _has_next: bool) -> Result<(), &'static str> {
            Ok(())
        }
    }

    impl FairModel for Resend {
        fn property_name(&self) -> &'static str {
            "ResendDrains"
        }
        fn num_fair_actions(&self) -> usize {
            1
        }
        fn next_fair(&self, s: &St, out: &mut Vec<(St, u64)>) {
            // Pass (fair)
            out.push((self.pass(s), 1));
            // Arrive: the busy log has a new unconfirmed batch (not fair: whenever)
            if s.under & (1 << BUSY) == 0 {
                out.push((
                    St {
                        under: s.under | 1 << BUSY,
                        ..*s
                    },
                    0,
                ));
            }
        }
        fn goal(&self, s: &St) -> bool {
            s.confirmed & (1 << QUIET) != 0
        }
    }
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, nightly, run: fn() -> CheckResult| Case {
        name,
        spec: "RepairSkip",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    vec![
        // the resend rotating and skipping a refused log: the quiet log is confirmed
        // (`ResendDrains`)...
        case(
            "repairskip/MC_repairskip_resend_drains",
            None,
            false,
            || {
                check_liveness(&resend::Resend {
                    rotate: true,
                    skip_refused: true,
                    budget: 2,
                })
            },
        ),
        // ...not as the code was, from the lowest log each pass and stopping at the first
        // refusal: the refused log first, the pass stops, every pass...
        case(
            "repairskip/MC_repairskip_resend_stops",
            Some("ResendDrains"),
            false,
            || {
                check_liveness(&resend::Resend {
                    rotate: false,
                    skip_refused: false,
                    budget: 2,
                })
            },
        ),
        // ...nor skipping the refusal without rotating: the refused log and the busy one take
        // the pass's budget each time (`rotate`; `skip_refused` is for the pass's throughput,
        // and rotation alone drains here)
        case(
            "repairskip/MC_repairskip_resend_unrotated",
            Some("ResendDrains"),
            false,
            || {
                check_liveness(&resend::Resend {
                    rotate: false,
                    skip_refused: true,
                    budget: 2,
                })
            },
        ),
        case("repairskip/MC_c1_safe", None, false, || {
            check_safety(&Filter::Safe)
        }),
        // (it breaks `Hidden` too, `server_only_filtering_hides_a_batch`: the search names the
        // first it meets)
        case(
            "repairskip/MC_c1_server_only",
            Some("OmittedDuringMove"),
            false,
            || check_safety(&Filter::ServerOnly),
        ),
        case(
            "repairskip/MC_c1_current_only",
            Some("OmittedDuringMove"),
            false,
            || check_safety(&Filter::CurrentOnly),
        ),
        case(
            "repairskip/MC_c1_version_only",
            Some("Hidden"),
            false,
            || check_safety(&Filter::VersionOnly),
        ),
        case("repairskip/MC_c1_no_rewind", Some("Hidden"), false, || {
            check_safety(&Filter::NoRewind)
        }),
        case("repairskip/MC_repairskip", None, false, || {
            check_safety(&RepairSkip::base())
        }),
        // a reply lost on the way, sent again (`resend`), and kept counted without
        case("repairskip/MC_repairskip_lost_reply", None, false, || {
            check_safety(&RepairSkip {
                lose_acks: true,
                resend: true,
                crashes: 1,
                max_seq: 3,
                ..RepairSkip::base()
            })
        }),
        case(
            "repairskip/Nightly_repairskip_lost_reply",
            None,
            true,
            || {
                check_safety(&RepairSkip {
                    lose_acks: true,
                    resend: true,
                    crashes: 1,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_lost_reply_kept",
            Some("Overcounted"),
            false,
            || {
                check_safety(&RepairSkip {
                    lose_acks: true,
                    crashes: 1,
                    ..RepairSkip::base()
                })
            },
        ),
        // a read that failed at A answered as if A held no more (`whole_answers`)
        case(
            "repairskip/MC_repairskip_short_answer",
            Some("Hidden"),
            false,
            || {
                check_safety(&RepairSkip {
                    whole_answers: false,
                    ..RepairSkip::base()
                })
            },
        ),
        // the position saved after a page past one that failed (`keeps_place`)
        case(
            "repairskip/MC_repairskip_place_lost",
            Some("Hidden"),
            false,
            || {
                check_safety(&RepairSkip {
                    keeps_place: false,
                    ..RepairSkip::base()
                })
            },
        ),
        // records of dormant logs dropped (`prune`), and kept for good without
        case("repairskip/MC_repairskip_pruned", None, false, || {
            check_safety(&RepairSkip {
                dormancy: true,
                prune: true,
                ..RepairSkip::base()
            })
        }),
        // (one crash in the PR job: two are 28M states, 73 s)
        case(
            "repairskip/MC_repairskip_from_b_pruned",
            None,
            false,
            || {
                check_safety(&RepairSkip {
                    from_b: true,
                    dormancy: true,
                    prune: true,
                    crashes: 1,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/Nightly_repairskip_from_b_pruned",
            None,
            true,
            || {
                check_safety(&RepairSkip {
                    from_b: true,
                    dormancy: true,
                    prune: true,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_lost_reply_pruned",
            None,
            false,
            || {
                check_safety(&RepairSkip {
                    lose_acks: true,
                    resend: true,
                    dormancy: true,
                    prune: true,
                    crashes: 1,
                    max_seq: 3,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_unpruned",
            Some("Kept"),
            false,
            || {
                check_safety(&RepairSkip {
                    dormancy: true,
                    ..RepairSkip::base()
                })
            },
        ),
        case("repairskip/MC_repairskip_synced", None, false, || {
            check_safety(&RepairSkip {
                write_caching: false,
                ..RepairSkip::base()
            })
        }),
        case(
            "repairskip/MC_repairskip_highest_ack",
            Some("Hidden"),
            false,
            || {
                check_safety(&RepairSkip {
                    contiguous_acks: false,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_acks_outlive_restart",
            Some("Hidden"),
            false,
            || {
                check_safety(&RepairSkip {
                    reset_on_restart: false,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_late_ack",
            Some("Hidden"),
            false,
            || {
                check_safety(&RepairSkip {
                    ack_carries_incarnation: false,
                    ..RepairSkip::base()
                })
            },
        ),
        case("repairskip/MC_repairskip_by_log", None, false, || {
            check_safety(&RepairSkip {
                judge: Judge::Log,
                ..RepairSkip::base()
            })
        }),
        case(
            "repairskip/MC_repairskip_one_record_pages",
            None,
            false,
            || {
                check_safety(&RepairSkip {
                    page: 1,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_judged_outside_page",
            Some("Hidden"),
            false,
            || {
                check_safety(&RepairSkip {
                    judge: Judge::Outside,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_unsynced_checkpoint",
            Some("Hidden"),
            false,
            || {
                check_safety(&RepairSkip {
                    synced_checkpoint: false,
                    ..RepairSkip::base()
                })
            },
        ),
        case("repairskip/MC_repairskip_from_b", None, false, || {
            check_safety(&RepairSkip {
                from_b: true,
                ..RepairSkip::base()
            })
        }),
        case(
            "repairskip/MC_repairskip_from_b_synced",
            None,
            false,
            || {
                check_safety(&RepairSkip {
                    from_b: true,
                    write_caching: false,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_from_b_one_record_pages",
            None,
            false,
            || {
                check_safety(&RepairSkip {
                    from_b: true,
                    page: 1,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_from_b_late_replicate",
            Some("Hidden"),
            false,
            || {
                check_safety(&RepairSkip {
                    from_b: true,
                    ack_carries_incarnation: false,
                    ..RepairSkip::base()
                })
            },
        ),
        // (`contiguous_acks` is not needed this way: B holds all it sent in an incarnation, and
        // a replicate lost leaves A short, not B. The code keeps one contiguous record anyway)
        case(
            "repairskip/MC_repairskip_from_b_highest",
            None,
            false,
            || {
                check_safety(&RepairSkip {
                    from_b: true,
                    contiguous_acks: false,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_from_b_outlive_restart",
            Some("Hidden"),
            false,
            || {
                check_safety(&RepairSkip {
                    from_b: true,
                    reset_on_restart: false,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_from_b_unsynced_checkpoint",
            Some("Hidden"),
            false,
            || {
                check_safety(&RepairSkip {
                    from_b: true,
                    synced_checkpoint: false,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_from_b_sent_unheld",
            Some("Hidden"),
            false,
            || {
                check_safety(&RepairSkip {
                    from_b: true,
                    send_held: false,
                    ..RepairSkip::base()
                })
            },
        ),
        // (a release with one crash: with two, `from_b`'s states do not fit the PR job)
        case("repairskip/MC_repairskip_release", None, false, || {
            check_safety(&RepairSkip {
                releases: 1,
                crashes: 1,
                ..RepairSkip::base()
            })
        }),
        case(
            "repairskip/MC_repairskip_from_b_release",
            None,
            false,
            || {
                check_safety(&RepairSkip {
                    from_b: true,
                    releases: 1,
                    crashes: 1,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_release_kept",
            Some("Hidden"),
            false,
            || {
                check_safety(&RepairSkip {
                    release_renews: false,
                    releases: 1,
                    crashes: 1,
                    ..RepairSkip::base()
                })
            },
        ),
        case(
            "repairskip/MC_repairskip_from_b_release_kept",
            Some("Hidden"),
            false,
            || {
                check_safety(&RepairSkip {
                    from_b: true,
                    release_renews: false,
                    releases: 1,
                    crashes: 1,
                    ..RepairSkip::base()
                })
            },
        ),
        case("repairskip/Nightly_repairskip_from_b", None, true, || {
            check_safety(&RepairSkip {
                from_b: true,
                max_seq: 5,
                crashes: 3,
                ..RepairSkip::base()
            })
        }),
        case("repairskip/Nightly_repairskip", None, true, || {
            check_safety(&RepairSkip {
                max_seq: 5,
                crashes: 3,
                ..RepairSkip::base()
            })
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: `MC_c1_server_only` is there for a batch missed, and names the page left out during
    /// the move, which it meets first and which alone loses nothing.
    #[test]
    fn server_only_filtering_hides_a_batch() {
        let hides = |f| check_safety(&crate::checker::Only(f, "Hidden")).violated;
        assert_eq!(hides(Filter::ServerOnly), Some("Hidden"));
        assert_eq!(hides(Filter::Safe), None);
    }

    #[test]
    fn c1_losing_either_message_retries_without_advancing() {
        // A retry returns to a state already seen. Counting states cannot tell
        // whether the edge back to it is present.
        let start = Filter::Safe.init()[0];
        for page in [Page::Asked(1), Page::Answered(1, false)] {
            let mut next = Vec::new();
            Filter::Safe.next(&Move { page, ..start }, &mut next);
            assert!(next.contains(&start), "{page:?}");
        }
    }

    #[test]
    fn c1_cannot_skip_a_missing_copy_or_publish_a_stale_page() {
        let filter = Filter::Safe;
        assert!(!filter.names(1, 1)); // agreed non-holder
        assert!(filter.names(1, 4)); // unknown current, even for a non-holder
        assert!(filter.names(4, 1 | 4)); // unknown history
        assert!(filter.names(2 | 4, 2 | 4)); // former holder
        assert!(!filter.accepts(1, 1 | 2)); // same version, gained the stream
        assert!(filter.accepts(1 | 2, 2)); // settlement alone is harmless
        assert!(!filter.accepts(2, 2 | 4));
        assert!(filter.names(1 | 2, 2));
        let result = check_safety(&filter);
        assert_eq!(result.violated, None);
        assert_eq!(
            result.distinct, 218,
            "keep all move and retry interleavings"
        );
    }

    /// Why: a model whose good step is gone still holds, and says nothing of it. Past a page that
    /// failed, B stores what a later one names and keeps its position, unless A skips the log;
    /// and A's record is then of the incarnation that asked.
    #[test]
    fn a_pass_past_a_page_that_failed_stores_the_log_and_keeps_its_place() {
        for write_caching in [true, false] {
            let m = RepairSkip {
                write_caching,
                ..RepairSkip::base()
            };
            let start = St {
                end: 4,
                inc: 1,
                ..m.init()[0]
            };
            let next = |s: St| {
                let mut out = Vec::new();
                m.next(&s, &mut out);
                out
            };
            let stored = St {
                has: 0b1111,
                durable: if write_caching { 0 } else { 0b1111 },
                acked: (1, 0),
                ..start
            };
            assert!(next(start).contains(&stored), "caching {write_caching}");
            let skipped = St {
                acked: (1, 0b1111),
                ..start
            };
            assert!(next(skipped).iter().all(|n| n.pos > 0 || n.has == 0));
        }
    }

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases().into_iter().filter(|c| !c.nightly) {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }
}
