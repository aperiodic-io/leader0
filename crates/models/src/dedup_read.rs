//! Exact delivery by dedup id over a log that may hold an id twice. Write-path dedup is
//! per node and best effort: two producers' copies of one event, two batch identities under one
//! dedup id, may both be stored (a failover, a node restarted in the window).
//! What a reader and the off-site archive see must still hold the id once.
//!
//! Two nodes. A copy is created on either node (a producer's append, a failover's later one) and
//! arrives on the other at any time after (replication, a repair after a long absence): each node
//! holds the copies in its own order. A consumer reads a node in that order, by a per-log cursor
//! (a copy read is past it), moves to the other node at any time, commits its cursor, and restarts
//! from the committed one with nothing else. One archive uploads, pass by pass, what the node it
//! runs on holds past its point; the other node takes it over at any time.
//!
//! Invariants:
//!   OnceDelivered  the consumer delivers the id from at most one copy, over what its committed
//!                  cursor covers and what it delivered since (what it delivered past its commit
//!                  before a restart is delivered again, perhaps as the other copy: at least once,
//!                  as for any event past a commit)
//!   AtLeastOnce    a consumer that read a copy delivered the id
//!   DeliveredBoth  two copies a window or more apart (when they were created) are two events: a
//!                  consumer that read both delivered both (an earlier change's review)
//!   ArchiveOnce    the archive holds the id in at most one copy
//!   ArchiveSome    an archive that went past a copy holds the id, once no failed put waits for
//!                  its log's retry
//!   ArchiveBoth    two copies of the id a window or more apart (when their nodes took them)
//!                  are two events, not a copy: an archive that went past both holds both, once
//!                  no retry waits (an earlier change's review). OnceDelivered and ArchiveOnce are of copies
//!                  within the window
//!
//! Rules, a switch each, each off in a config that fails:
//!   window        the consumer keeps the ids it delivered and skips a later copy (`Consumer`'s
//!                 window). Off: a consumer that moves nodes, or reads one that holds both,
//!                 delivers both (OnceDelivered)
//!   rebuild       a consumer that restarts first indexes the ids of what its committed cursor is
//!                 past, without delivering them, from the node it reads. Off: it delivers the copy
//!                 it had skipped (OnceDelivered)
//!   carried       a copy's time is when it was accepted (its first node took it from a
//!                 producer), carried with it to every node: a replicate and a repair log it with
//!                 that time, not when they take it. Off (`MC_dedup_read_stamped_on_arrival`, A2
//!                 before an earlier change's review): each node stamps a copy when it takes it, and a copy one
//!                 takes late (a repair after a long absence) is that much later there: compared
//!                 with the other copy as another node took it, or as the same node did, it is
//!                 let through as past the window (OnceDelivered; both cases, `tests`)
//!   window gap    the window holds an id by the time of the copy it kept, and skips a copy within
//!                 the window of it, whichever came first: a node's batches past the cursor may be
//!                 older than ones it read back before it, of other logs. By how long after it
//!                 instead (`MC_dedup_read_window_since`): an earlier event is skipped
//!                 (DeliveredBoth)
//!   whole         it rebuilds only from a node that holds everything its commit covers (each
//!                 writer log up to the cursor's position); on one that does not, it reads another
//!                 of the stream's nodes, or waits for repair. Off (`MC_dedup_read_rebuild_partial`):
//!                 it restarts on a node that lacks the copy it delivered, finds nothing, and
//!                 delivers the other (OnceDelivered; an earlier change's review)
//!   named         where a node's logs end does not say it holds all of them: one that lacks the copy
//!                 and holds a later batch of its log looks whole. It names the gap
//!                 (`ControlResp::Cursor`'s `gaps`), and a rebuild takes a node that names none
//!                 first; one that does only if no other answered with all of it (the
//!                 gap may never fill: retention's, at a log's start the node never held). Off
//!                 (`MC_dedup_read_gap_unnamed`): it rebuilds there, and delivers the other copy
//!                 (OnceDelivered). A gap that ends before the window is none of it, and is not
//!                 named (`MC_dedup_read_gap_named_old`: every node named one, and the reader took
//!                 the one that lacks the copy). Not modelled: the others not answering, when the
//!                 other copy may be delivered as before
//!   known         the consumer reads only once a node said the stream's window (`Consumer::poll`
//!                 waits while no node answers its `Nodes`, as for `whole`). Off
//!                 (`MC_dedup_read_window_unknown`, the code until the Jepsen suite's `dedup` found it
//!                 under a pause of every node): it reads without the window while none answers,
//!                 and delivers both (OnceDelivered)
//!   index         the archive skips a copy of an id it uploaded (`archive`'s digest index). Off:
//!                 a copy that arrives after a pass is uploaded too (ArchiveOnce)
//!   from_archive  a takeover rebuilds that index from what the archive holds. From its own log
//!                 instead (`MC_dedup_read_index_from_log`): the new node may not hold the copy
//!                 the old one uploaded, and uploads the other (ArchiveOnce); not at all: the same
//!   gap           the index skips a copy only within the window of the copy it holds, both by
//!                 when their nodes took them, whichever came first; a pass takes a node's logs
//!                 one after another, so it meets them in no order of time. By how long ago the
//!                 held one came instead (`MC_dedup_read_index_by_now`: the clock it lets ids go
//!                 by runs back from one log to the next): an id sent again a window later is
//!                 skipped, an event lost (ArchiveBoth)
//!   identity      the index holds which copy it kept (its batch identity), and skips only
//!                 another: a put that failed (`Fail`) is put again by the log's retry, though its
//!                 id is indexed. By the id alone (`MC_dedup_read_index_by_id`): the retry skips
//!                 its own copy, and the archive went past it holding none (ArchiveSome)
//!
//! The bounds, each a config expected to fail: an id the consumer's window dropped
//! (`dedup_max_entries`) is delivered again (`MC_dedup_read_window_expired`), and one the archive's
//! index no longer holds (a copy later than it is kept) is uploaded again
//! (`MC_dedup_read_index_expired`). The code counts both. Abstracted: the nodes' clocks agree (a
//! copy's accept time is its first node's clock; skew between two nodes is a gap that much
//! off: spec/README, Not verified).
//!
//! Abstracted: an archive pass and its upload are one step, so a takeover's rebuild of the index
//! sees every put the old archive made; the code relies on Archive's `Deadline` for that (a
//! takeover waits out the old archive's last put).
//!
//! The code, by action:
//!   Create, Arrive  an append (`LocalNode::begin_local`), a replicate or a repair: the copy is
//!                   held, after what the node held before, with its accept time (rule
//!                   `carried`: the replicate and the repair's fetch carry it); the archive's
//!                   index goes by the same (`Store::time_of_batch`)
//!   Later           a later batch of a copy's log reaches a node, whether or not it holds the copy
//!                   (`MC_dedup_read_gap_named`: a node back from being down took the next one)
//!   Tick            time goes on (to `MAX_T`)
//!   Read            `Consumer::poll`: the next batch past the cursor, its keyed events filtered
//!                   by the window, by the time the node says of it (`Seen::at`)
//!   Move            `Consumer` reading another of the stream's nodes
//!   Learn           a node answers the consumer's `Nodes` with the window (`MeshClient::nodes_and_dedup`)
//!   Commit, Restart a consumer group's commit; a consumer opened at the committed cursor
//!   Pass            an archive pass (`Dest::archive_log`): a batch past the point, of any log
//!                   (it takes them one after another), its keyed events filtered by the index
//!   Fail            a chunk's put (or a pack's) fails after the pass indexed it: the log is
//!                   archived again from its last chunk at the next pass (`Pass::retry`); any
//!                   put, at any time (the Archive model's `Deadline` allows fewer)
//!   Takeover        another node's archive takes the stream over (its heartbeat lapsed)
//!   Expire          an entry dropped at the cap, or past how long it is kept

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 2;
/// Copies of the one id, as bits.
const COPIES: usize = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// The copies created anywhere.
    created: u8,
    /// Each node's copies, in the order they came (0: none).
    order: [[u8; COPIES]; NODES],
    /// The time each node holds each copy by (its accept time, or when it took it).
    stamp: [[u8; COPIES]; NODES],
    // the consumer
    at: u8,
    read: u8,
    seen: bool,
    /// Whether a node said the consumer the window (it was told, since it opened).
    known: bool,
    /// The time the window holds the id by.
    seen_at: u8,
    delivered: u8,
    committed: u8,
    // the archive
    on: u8,
    passed: u8,
    uploaded: u8,
    /// The copy the index holds (0: none).
    indexed: u8,
    /// Copies whose put failed, not yet passed again (their log's retry).
    retry: u8,
    /// The time, and when each copy was created (by its bit's place).
    clock: u8,
    time: [u8; COPIES],
    /// The copies each node holds a later batch of the log of.
    later: [u8; NODES],
    /// Whether each node lacks batches from long before the window (retention's, that it never
    /// held): of no copy, and never filled.
    old: [bool; NODES],
}

/// How far time goes, and the window: two copies `WINDOW` apart are two events.
const MAX_T: u8 = 2;
const WINDOW: u8 = 2;

#[derive(Clone, Copy, PartialEq)]
enum Gap {
    /// Within the window of the held copy, whichever came first (`Ids::other`).
    Either,
    /// By how long ago the held copy came, as of the copy met now (an earlier change before its review).
    SinceHeld,
}

fn t(s: &State, c: u8) -> u8 {
    s.time[c as usize - 1]
}

/// Whether the two copies are two events: both created, a window or more apart.
fn far(s: &State) -> bool {
    s.created == 3 && s.time[0].abs_diff(s.time[1]) >= WINDOW
}

#[derive(Clone, Copy, PartialEq)]
enum Rebuild {
    None,
    FromLog,
    FromArchive,
}

/// What a rebuild asks of the node it reads (rule `whole`).
#[derive(Clone, Copy, PartialEq)]
enum Whole {
    Nothing,
    /// That its logs end past the cursor: a gap before a later batch is not seen.
    End,
    /// Every copy the cursor is past.
    Held,
    /// As `End`, on a node that lacks one only if the other lacks one too (rule `named`).
    Named,
    /// `Named`, a node naming a gap from before the window too: it does not say which it is.
    NamedOld,
}

struct DedupRead {
    window: bool,
    known: bool,
    rebuild: bool,
    index: bool,
    takeover: Rebuild,
    gap: Gap,
    identity: bool,
    whole: Whole,
    /// Whether the action `Later` is taken.
    later: bool,
    carried: bool,
    window_gap: Gap,
    expire_window: bool,
    expire_index: bool,
}

fn held(s: &State, n: usize) -> u8 {
    s.order[n]
        .iter()
        .filter(|&&c| c != 0)
        .fold(0, |m, &c| m | c)
}

fn hold(s: &mut State, n: usize, c: u8) {
    let slot = s.order[n].iter().position(|&x| x == 0).unwrap();
    s.order[n][slot] = c;
}

/// The window a rebuild on node `n` makes of the copies `past` (its cursor is past them): their
/// ids indexed in the node's order by its times, a copy a window or more from the held one, either
/// way, held instead (`Seen::index`). None if the node does not hold them all (rule `whole`: it waits).
fn rebuilt(s: &State, n: usize, past: u8) -> Option<(bool, u8)> {
    if past & held(s, n) != past {
        return None;
    }
    let mut w = (false, 0);
    for &c in s.order[n].iter().filter(|&&c| c != 0 && past & c != 0) {
        let st = s.stamp[n][c as usize - 1];
        if !w.0 || st.abs_diff(w.1) >= WINDOW {
            w = (true, st);
        }
    }
    Some(w)
}

impl Model for DedupRead {
    type State = State;

    fn init(&self) -> Vec<State> {
        let s = State {
            created: 0,
            order: [[0; COPIES]; NODES],
            stamp: [[0; COPIES]; NODES],
            at: 0,
            read: 0,
            seen: false,
            known: false,
            seen_at: 0,
            delivered: 0,
            committed: 0,
            on: 0,
            passed: 0,
            uploaded: 0,
            indexed: 0,
            retry: 0,
            clock: 0,
            time: [0; COPIES],
            later: [0; NODES],
            old: [false; NODES],
        };
        let olds = [[false; NODES], [true, false], [false, true], [true; NODES]];
        let n = if self.whole == Whole::NamedOld { 4 } else { 1 };
        olds[..n].iter().map(|&old| State { old, ..s }).collect()
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for c in [1u8, 2] {
            for n in 0..NODES {
                // Create: a copy appended on node n
                if s.created & c == 0 {
                    let mut ns = *s;
                    ns.created |= c;
                    ns.time[c as usize - 1] = s.clock;
                    ns.stamp[n][c as usize - 1] = s.clock;
                    hold(&mut ns, n, c);
                    out.push(ns);
                }
                // Arrive: a copy created elsewhere reaches node n (a replicate at once, a repair
                // after a long absence), with its accept time (or stamped when it does)
                if s.created & c != 0 && held(s, n) & c == 0 {
                    let mut ns = *s;
                    ns.stamp[n][c as usize - 1] = match self.carried {
                        true => t(s, c),
                        false => s.clock,
                    };
                    hold(&mut ns, n, c);
                    out.push(ns);
                }
            }
        }
        // Later
        for n in (0..NODES).filter(|_| self.later) {
            for c in [1u8, 2].into_iter().filter(|c| s.created & c != 0) {
                let mut ns = *s;
                ns.later[n] |= c;
                if ns != *s {
                    out.push(ns);
                }
            }
        }
        // Tick
        if s.clock < MAX_T {
            let mut ns = *s;
            ns.clock += 1;
            out.push(ns);
        }
        // Learn: a node says the window
        if !s.known {
            let mut ns = *s;
            ns.known = true;
            out.push(ns);
        }
        // Read: the next copy on the consumer's node past its cursor (rule `known`: once it knows
        // the window; off, a read while no node answered goes without it)
        let at = s.at as usize;
        let windowed = self.window && s.known;
        if let Some(&c) = s.order[at]
            .iter()
            .find(|&&c| c != 0 && s.read & c == 0)
            .filter(|_| s.known || !self.known)
        {
            let mut ns = *s;
            {
                let (seen, seen_at) = (s.seen, s.seen_at);
                let st = s.stamp[at][c as usize - 1];
                // (a copy within the window of the one held, whichever came first: a node's
                // batches past the cursor may be older than ones before it, of other logs; by
                // how long after it instead, `MC_dedup_read_window_since`, an earlier event is
                // skipped)
                let near = match self.window_gap {
                    Gap::Either => st.abs_diff(seen_at) < WINDOW,
                    Gap::SinceHeld => st.saturating_sub(seen_at) < WINDOW,
                };
                let seen = seen && near;
                ns.read |= c;
                (ns.seen, ns.seen_at) = (seen, seen_at);
                if !windowed || !seen {
                    ns.delivered |= c;
                    (ns.seen, ns.seen_at) = (true, st);
                }
                out.push(ns);
            }
        }
        // Move, Commit, Restart
        let mut ns = *s;
        ns.at = 1 - s.at;
        out.push(ns);
        if s.committed != s.read {
            let mut ns = *s;
            ns.committed = s.read;
            out.push(ns);
        }
        // (what it delivered past its commit is delivered again, as ever: at least once; the
        // history that holds is what the commit covers)
        // (its rebuild reads the node it is on)
        let here = held(s, at);
        let lacks = s.committed & !here;
        let whole = match self.whole {
            Whole::Nothing => true,
            Whole::End => lacks & !s.later[at] == 0,
            Whole::Held => lacks == 0,
            Whole::Named | Whole::NamedOld => {
                let old = |n: usize| self.whole == Whole::NamedOld && s.old[n];
                let other = s.committed & !held(s, 1 - at);
                let (here, there) = (lacks != 0 || old(at), other != 0 || old(1 - at));
                lacks & !s.later[at] == 0 && (!here || there)
            }
        };
        if !self.rebuild || whole {
            let mut ns = *s;
            ns.read = s.committed;
            ns.delivered = s.delivered & s.committed;
            ns.known = false;
            let (seen, seen_at) = rebuilt(s, at, s.committed & here).unwrap();
            (ns.seen, ns.seen_at) = (self.rebuild && seen, seen_at);
            if ns != *s {
                out.push(ns);
            }
        }
        // Pass: a copy the archive's node holds past its point, of any of its logs
        let on = s.on as usize;
        for c in [1u8, 2]
            .into_iter()
            .filter(|&c| held(s, on) & c != 0 && s.passed & c == 0)
        {
            let mut ns = *s;
            ns.passed |= c;
            ns.retry &= !c;
            let i = s.indexed;
            let near = i != 0
                && match self.gap {
                    Gap::Either => t(s, c).abs_diff(t(s, i)) < WINDOW,
                    Gap::SinceHeld => t(s, c).saturating_sub(t(s, i)) < WINDOW,
                };
            let other = near && !(self.identity && i == c);
            if !self.index || !other {
                ns.uploaded |= c;
                // (held: the first; the code holds each kept copy, `Ids`, which two copies
                // cannot tell from holding the first)
                if i == 0 {
                    ns.indexed = c;
                }
            }
            out.push(ns);
        }
        // Fail: a put fails, of a copy kept or skipped (its batch is put with the event dropped):
        // any, at any time (the model asks no more of when); the log is passed again from
        // before it
        for c in [1u8, 2].into_iter().filter(|&c| s.passed & c != 0) {
            let mut ns = *s;
            ns.uploaded &= !c;
            ns.passed &= !c;
            ns.retry |= c;
            out.push(ns);
        }
        // Takeover: the other node's archive, its index rebuilt (or not)
        let mut ns = *s;
        ns.on = 1 - s.on;
        let other = held(s, ns.on as usize);
        // (the copy the archive or the log holds; of two, the one the code's rebuild meets first)
        let first = |m: u8| m & m.wrapping_neg();
        ns.indexed = match self.takeover {
            Rebuild::None => 0,
            Rebuild::FromLog => first(s.uploaded & other),
            Rebuild::FromArchive => first(s.uploaded),
        };
        out.push(ns);
        // Expire: the window's entry and the index's dropped
        if self.expire_window && s.seen {
            let mut ns = *s;
            ns.seen = false;
            out.push(ns);
        }
        if self.expire_index && s.indexed != 0 {
            let mut ns = *s;
            ns.indexed = 0;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.delivered.count_ones() > 1 && !far(s) {
            return Err("OnceDelivered");
        }
        if s.read != 0 && s.delivered == 0 {
            return Err("AtLeastOnce");
        }
        if far(s) && s.read == 3 && s.delivered != 3 {
            return Err("DeliveredBoth");
        }
        if s.uploaded.count_ones() > 1 && !far(s) {
            return Err("ArchiveOnce");
        }
        if far(s) && s.passed == 3 && s.retry == 0 && s.uploaded != 3 {
            return Err("ArchiveBoth");
        }
        // (a copy skipped for one whose put then failed is held again once that one's log is
        // retried: the archive holds the id when no retry is pending)
        if s.passed != 0 && s.uploaded == 0 && s.retry == 0 {
            return Err("ArchiveSome");
        }
        Ok(())
    }
}

const ALL: DedupRead = DedupRead {
    window: true,
    known: true,
    rebuild: true,
    index: true,
    takeover: Rebuild::FromArchive,
    gap: Gap::Either,
    identity: true,
    whole: Whole::Held,
    later: false,
    carried: true,
    window_gap: Gap::Either,
    expire_window: false,
    expire_index: false,
};

fn run(m: DedupRead) -> CheckResult {
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "DedupRead",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("dedup_read/MC_dedup_read", None, || run(ALL)),
        case(
            "dedup_read/MC_dedup_read_no_window",
            Some("OnceDelivered"),
            || {
                run(DedupRead {
                    window: false,
                    ..ALL
                })
            },
        ),
        // the Jepsen suite's `dedup` (every node paused while a consumer opened): it read
        // without the window none had said
        case(
            "dedup_read/MC_dedup_read_window_unknown",
            Some("OnceDelivered"),
            || {
                run(DedupRead {
                    known: false,
                    ..ALL
                })
            },
        ),
        case(
            "dedup_read/MC_dedup_read_no_rebuild",
            Some("OnceDelivered"),
            || {
                run(DedupRead {
                    rebuild: false,
                    ..ALL
                })
            },
        ),
        case(
            "dedup_read/MC_dedup_read_no_index",
            Some("ArchiveOnce"),
            || {
                run(DedupRead {
                    index: false,
                    ..ALL
                })
            },
        ),
        case(
            "dedup_read/MC_dedup_read_index_lost",
            Some("ArchiveOnce"),
            || {
                run(DedupRead {
                    takeover: Rebuild::None,
                    ..ALL
                })
            },
        ),
        case(
            "dedup_read/MC_dedup_read_index_from_log",
            Some("ArchiveOnce"),
            || {
                run(DedupRead {
                    takeover: Rebuild::FromLog,
                    ..ALL
                })
            },
        ),
        // an earlier change's review: the index let ids go by a clock that ran back from one log to the next
        case(
            "dedup_read/MC_dedup_read_index_by_now",
            Some("ArchiveBoth"),
            || {
                run(DedupRead {
                    gap: Gap::SinceHeld,
                    ..ALL
                })
            },
        ),
        // an earlier change's archive index: a retry after a failed put skips its own copy
        case(
            "dedup_read/MC_dedup_read_index_by_id",
            Some("ArchiveSome"),
            || {
                run(DedupRead {
                    identity: false,
                    ..ALL
                })
            },
        ),
        // an earlier change's review: the rebuild read a node lacking what the commit covers
        case(
            "dedup_read/MC_dedup_read_rebuild_partial",
            Some("OnceDelivered"),
            || {
                run(DedupRead {
                    whole: Whole::Nothing,
                    ..ALL
                })
            },
        ),
        // a node lacked the copy, held a later batch of its log, and did not say so
        case(
            "dedup_read/MC_dedup_read_gap_unnamed",
            Some("OnceDelivered"),
            || {
                run(DedupRead {
                    whole: Whole::End,
                    later: true,
                    ..ALL
                })
            },
        ),
        // it named every gap, as one retention left long before the window: both nodes named one,
        // and the reader took the one that lacks the copy (a review of the change that has a node
        // name its gaps)
        case(
            "dedup_read/MC_dedup_read_gap_named_old",
            Some("OnceDelivered"),
            || {
                run(DedupRead {
                    whole: Whole::NamedOld,
                    later: true,
                    ..ALL
                })
            },
        ),
        case("dedup_read/MC_dedup_read_gap_named", None, || {
            run(DedupRead {
                whole: Whole::Named,
                later: true,
                ..ALL
            })
        }),
        // an earlier change's review: each node stamped a copy when it took it, a repair late
        case(
            "dedup_read/MC_dedup_read_stamped_on_arrival",
            Some("OnceDelivered"),
            || {
                run(DedupRead {
                    carried: false,
                    ..ALL
                })
            },
        ),
        // an earlier change's review: a copy older than the one the window holds was taken for one after it
        case(
            "dedup_read/MC_dedup_read_window_since",
            Some("DeliveredBoth"),
            || {
                run(DedupRead {
                    window_gap: Gap::SinceHeld,
                    ..ALL
                })
            },
        ),
        // the bounds: the code counts what these deliver or upload twice
        case(
            "dedup_read/MC_dedup_read_window_expired",
            Some("OnceDelivered"),
            || {
                run(DedupRead {
                    expire_window: true,
                    ..ALL
                })
            },
        ),
        case(
            "dedup_read/MC_dedup_read_index_expired",
            Some("ArchiveOnce"),
            || {
                run(DedupRead {
                    expire_index: true,
                    ..ALL
                })
            },
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: each rule's config fails with the invariant it keeps, and all of them on hold
    /// (crates/models' `pr` run checks the same; here a change to the model that turns a
    /// config green or red fails a test too). And the full model explores a space: a model
    /// with no states would hold anything.
    #[test]
    fn each_config_gives_its_expected_outcome() {
        assert_eq!(cases().len(), 17);
        for c in cases() {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
        // (the bound spec/README states: a change to the model changes it)
        assert_eq!(run(ALL).distinct, 193_984);
    }

    /// Why (an earlier change's review): two copies a window or more apart are two events: delivered or
    /// archived both, that is right (no OnceDelivered, no ArchiveOnce), and archived one, after
    /// passing both, an event is lost (ArchiveBoth). Within the window, both is a copy kept.
    #[test]
    fn copies_a_window_apart_are_two_events_and_within_it_one() {
        let at = |delivered, uploaded, a, b| {
            let mut s = ALL.init()[0];
            (s.created, s.delivered, s.uploaded, s.passed) = (3, delivered, uploaded, 3);
            s.time = [a, b];
            ALL.check_inv(&s, true)
        };
        assert_eq!(at(3, 3, 0, MAX_T), Ok(()));
        assert_eq!(at(3, 3, 0, 1), Err("OnceDelivered"));
        assert_eq!(at(1, 3, 0, 1), Err("ArchiveOnce"));
        assert_eq!(at(1, 1, 0, MAX_T), Err("ArchiveBoth"));
        assert_eq!(at(1, 1, 0, 1), Ok(()));
    }

    /// The consumer, past copy 1 (delivered, held by time 0), on node `at`, which holds copy 2
    /// by `late`: what its next read gives (both copies accepted at 0, one event).
    fn read_on(
        m: &DedupRead,
        at: usize,
        stamps: [[u8; COPIES]; NODES],
    ) -> Result<(), &'static str> {
        let mut s = m.init()[0];
        (s.created, s.time, s.clock) = (3, [0, 0], MAX_T);
        (s.order, s.stamp) = ([[1, 2], [1, 2]], stamps);
        (s.at, s.read, s.seen, s.seen_at, s.delivered) = (at as u8, 1, true, 0, 1);
        s.known = true; // (rule `known`: it read copy 1, so a node said the window)
        let mut out = vec![];
        m.next(&s, &mut out);
        let read = out
            .iter()
            .find(|ns| ns.read == 3)
            .expect("a read of copy 2");
        m.check_inv(read, true)
    }

    /// Why (rule `carried`, an earlier change's review): stamped when each node took it, a copy repaired late
    /// is delivered again, compared with the other copy as another node took it (the consumer
    /// moved: node 0 took both at once, node 1 both by repair) or as the same node did (node 1
    /// took copy 1 at once and copy 2 by repair). Carried, each node holds both by when they
    /// were accepted, and the copy is skipped either way.
    #[test]
    fn a_copy_repaired_late_is_one_by_its_accept_time_on_any_node() {
        let stamped = DedupRead {
            carried: false,
            ..ALL
        };
        let late = MAX_T;
        let across = [[0, 0], [late, late]];
        let same = [[0, 0], [0, late]];
        assert_eq!(read_on(&stamped, 1, across), Err("OnceDelivered"));
        assert_eq!(read_on(&stamped, 1, same), Err("OnceDelivered"));
        assert_eq!(read_on(&ALL, 1, [[0, 0], [0, 0]]), Ok(()));
    }

    /// Why (action `Fail`): a copy whose put failed waits for its log's retry, and once the
    /// archive passes it again it waits no more: `ArchiveSome` is suspended only meanwhile.
    #[test]
    fn a_copy_passed_again_after_a_failed_put_no_longer_waits_for_its_retry() {
        let mut s = ALL.init()[0];
        (s.created, s.order[0][0], s.retry) = (1, 1, 1);
        let mut out = vec![];
        ALL.next(&s, &mut out);
        let passed: Vec<_> = out.iter().filter(|ns| ns.passed & 1 != 0).collect();
        assert!(!passed.is_empty());
        assert!(passed.iter().all(|ns| ns.retry == 0 && ns.uploaded == 1));
        // (and a copy the archive never passed has no put to fail)
        let mut s = ALL.init()[0];
        (s.created, s.order[0][0]) = (1, 1);
        let mut out = vec![];
        ALL.next(&s, &mut out);
        assert!(out.iter().all(|ns| ns.retry == 0));
    }
}
