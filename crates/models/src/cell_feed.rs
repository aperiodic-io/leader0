//! A cell's feed of one stream (`Kind::Subscribe`, from a cursor, and `Kind::SubscribeMany`, from
//! now on): what it sends as the node applies each group (the live push, `Node::show`, `unread`)
//! and what it reads from the log when it is behind (the cursor feed, `Node::catch_up`, `fed`).
//! The code is `serve.rs`'s feeds section in crates/cell; `model_node::model_feed` drives a node
//! through the same steps and checks what its client is sent against the same reference.
//!
//! Three logs: writer `w` in epochs 1 and 2 (no batch of epoch 1 comes once epoch 2 has one) and
//! writer `v` in epoch 1. Batches are one record each. A cursor may be ahead of this node's table
//! (it was read from another node).
//!
//! `NoDup`: the client is never sent a batch it has (its cursor, or sent before). `NoGap`: nor one
//! past what it lacks, in each log. `Whole`: a feed that sends as entries come, with no read out,
//! has sent all that is applied.
//!   - `skips_past`: the live push leaves out a batch the cursor has (`show`'s `read(past)`; off: sent).
//!   - `keeps_past`: going live, the feed keeps of its cursor what the table may yet be before
//!     (`ahead`; off: it forgets the cursor).
//!   - `from_rest`: a feed that falls behind in a group goes on from the first batch of it not
//!     shown (`from`; off: from each log's end, past the rest of the group).
//!   - `unread_behind`: a batch that does not read puts the live feeds behind (`unread`; off: it is
//!     left out).
//!   - `skips_behind`: the live push leaves out the feeds that read from the log (`behind.is_none()`;
//!     off: they are sent it too).
//!   - `one_read`: a feed has one read out at a time (`reading`; off: two).
//!   - `ends_all`: a read moves the feed to each log's end only if it had all (`all && !cut`; off:
//!     also when the page was cut short).
//!   - `rechecks`: a feed goes live only from a look at the table that finds nothing to read
//!     (`catch_up`; off: as soon as a read had all, though more was applied while it was out).
//!
//! Not modelled: deletes (a read that a delete passes is read again: `got`'s `late`, rule `its_own`
//! in `cell_lease`), many feeds (each is its own; `from` is shared as the same value), and the bounds
//! on what a client has queued (`FEED_OUT`: here the client is full, or not, at any step).

use crate::checker::{Case, CheckResult, Model, check_safety};

const LOGS: usize = 3;
/// The logs' writers: `w` twice, then `v`.
const W1: usize = 0;
const W2: usize = 1;
const READS: usize = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Read {
    /// Each log's range, and how many of it the page has (from its start).
    from: [u8; LOGS],
    to: [u8; LOGS],
    got: [u8; LOGS],
    all: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// The logs in the order the table applied their batches, and each log's next number.
    order: [u8; 9],
    applied: u8,
    next: [u8; LOGS],
    /// 0: no feed yet; 1: from a cursor; 2: from now on.
    mode: u8,
    past: [u8; LOGS],
    /// Reads from the log from `at`; `None`: sends as entries are applied.
    behind: Option<[u8; LOGS]>,
    reads: [Option<Read>; READS],
    /// The client's next number of each log.
    has: [u8; LOGS],
    bad: Option<&'static str>,
}

struct Feed {
    batches: u8,
    group: usize,
    page: u8,
    skips_past: bool,
    keeps_past: bool,
    from_rest: bool,
    unread_behind: bool,
    skips_behind: bool,
    one_read: bool,
    ends_all: bool,
    rechecks: bool,
}

const FEED: Feed = Feed {
    batches: 2,
    group: 2,
    page: 1,
    skips_past: true,
    keeps_past: true,
    from_rest: true,
    unread_behind: true,
    skips_behind: true,
    one_read: true,
    ends_all: true,
    rechecks: true,
};

#[derive(Clone, Copy, PartialEq)]
enum Client {
    Reads,
    Full,
    /// The batch is not in memory (`unread`).
    Unread,
}

fn deliver(s: &mut State, l: usize, seq: u8) {
    if s.bad.is_some() {
        return;
    }
    if seq < s.has[l] {
        s.bad = Some("NoDup");
    } else if seq > s.has[l] {
        s.bad = Some("NoGap");
    } else {
        s.has[l] += 1;
    }
}

/// `ahead`: what of the cursor the table may yet be before.
fn ahead(s: &mut State) {
    for l in 0..LOGS {
        let newer = l == W1 && s.next[W2] > 0;
        if newer || s.next[l] >= s.past[l] {
            s.past[l] = 0;
        }
    }
}

impl Feed {
    /// The logs that may take a batch now.
    fn open(&self, next: &[u8; LOGS]) -> impl Iterator<Item = usize> {
        let next = *next;
        let b = self.batches;
        (0..LOGS).filter(move |&l| next[l] < b && !(l == W1 && next[W2] > 0))
    }

    /// A group of `logs`, the client as `how` at each.
    fn group(&self, s: &State, logs: &[usize], how: &[Client]) -> State {
        let mut ns = *s;
        let mut seqs = vec![];
        for &l in logs {
            ns.order[ns.applied as usize] = l as u8;
            ns.applied += 1;
            seqs.push(ns.next[l]);
            ns.next[l] += 1;
        }
        if ns.mode == 0 {
            return ns;
        }
        for (i, (&l, &seq)) in logs.iter().zip(&seqs).enumerate() {
            let from = |ns: &State| {
                let mut at = ns.next;
                if self.from_rest {
                    for (&m, &q) in logs[i..].iter().zip(&seqs[i..]) {
                        at[m] = at[m].min(q);
                    }
                }
                at
            };
            let live = ns.behind.is_none();
            if how[i] == Client::Unread {
                if live && self.unread_behind {
                    ns.behind = Some(from(&ns));
                }
                continue;
            }
            if !live && self.skips_behind {
                continue;
            }
            if self.skips_past && ns.past[l] > seq {
                continue;
            }
            if live && how[i] == Client::Full {
                ns.behind = Some(from(&ns));
                continue;
            }
            deliver(&mut ns, l, seq);
        }
        ns
    }

    fn groups(&self, s: &State, logs: &mut Vec<usize>, out: &mut Vec<State>) {
        if !logs.is_empty() {
            let n = logs.len();
            for pick in 0..3usize.pow(n as u32) {
                let how: Vec<_> = (0..n)
                    .map(|i| {
                        [Client::Reads, Client::Full, Client::Unread]
                            [pick / 3usize.pow(i as u32) % 3]
                    })
                    .collect();
                out.push(self.group(s, logs, &how));
            }
        }
        if logs.len() == self.group {
            return;
        }
        let mut next = s.next;
        for &l in logs.iter() {
            next[l] += 1;
        }
        for l in self.open(&next).collect::<Vec<_>>() {
            logs.push(l);
            self.groups(s, logs, out);
            logs.pop();
        }
    }
}

impl Model for Feed {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.bad.is_some() {
            return;
        }
        // Apply: a group, and what it shows to the feed
        self.groups(s, &mut vec![], out);
        if s.mode == 0 {
            // Subscribe, from a cursor (perhaps ahead of this table), or from now on
            let b = self.batches + 1;
            for c in 0..b.pow(LOGS as u32) {
                let past = [c % b, c / b % b, c / b / b];
                out.push(State {
                    mode: 1,
                    past,
                    has: past,
                    behind: Some([0; LOGS]),
                    ..*s
                });
            }
            out.push(State {
                mode: 2,
                has: s.next,
                ..*s
            });
            return;
        }
        let Some(at) = s.behind else {
            // Full between groups: it reads on from each log's end (`catch_up`)
            out.push(State {
                behind: Some(s.next),
                ..*s
            });
            return;
        };
        // CatchUp: one read, or none left and it sends as entries come
        let slot = match self.one_read {
            true => s.reads[0].is_none().then_some(0),
            false => s.reads.iter().position(Option::is_none),
        };
        if let Some(slot) = slot {
            let from: [u8; LOGS] = std::array::from_fn(|l| at[l].max(s.past[l]));
            if (0..LOGS).all(|l| from[l] >= s.next[l]) {
                let mut ns = State { behind: None, ..*s };
                match self.keeps_past {
                    true => ahead(&mut ns),
                    false => ns.past = [0; LOGS],
                }
                out.push(ns);
            } else {
                let mut r = Read {
                    from,
                    to: s.next,
                    ..Default::default()
                };
                let (mut seen, mut left) = ([0u8; LOGS], self.page);
                for &l in &s.order[..s.applied as usize] {
                    let l = l as usize;
                    let seq = seen[l];
                    seen[l] += 1;
                    if seq >= from[l] && left > 0 {
                        r.got[l] += 1;
                        left -= 1;
                    }
                }
                r.all = (0..LOGS).all(|l| from[l] + r.got[l] >= s.next[l]);
                let mut ns = *s;
                ns.reads[slot] = Some(r);
                out.push(ns);
            }
        }
        // Fed: a read comes back
        for i in 0..READS {
            let Some(r) = s.reads[i] else { continue };
            let mut ns = *s;
            ns.reads[i] = None;
            let Some(mut at) = ns.behind else {
                out.push(ns);
                continue;
            };
            for (l, at) in at.iter_mut().enumerate() {
                for k in 0..r.got[l] {
                    deliver(&mut ns, l, r.from[l] + k);
                }
                if r.got[l] > 0 {
                    *at = r.from[l] + r.got[l];
                }
                if r.all || !self.ends_all {
                    *at = r.to[l];
                }
            }
            ns.behind = Some(at);
            if r.all && !self.rechecks {
                ns.behind = None;
                ahead(&mut ns);
            }
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if let Some(bad) = s.bad {
            return Err(bad);
        }
        let quiet = s.mode > 0 && s.behind.is_none() && s.reads.iter().all(Option::is_none);
        if quiet && (0..LOGS).any(|l| s.has[l] < s.next[l]) {
            return Err("Whole");
        }
        Ok(())
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_feed/", $name),
            spec: "CellFeed",
            source_file: file!(),
            expect: $expect,
            nightly: $nightly,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    cases! {
        "MC_feed", None, false, FEED;
        "Nightly_feed", None, true, Feed { batches: 3, group: 3, page: 2, ..FEED };
        "MC_feed_no_skip_past", Some("NoDup"), false, Feed { skips_past: false, ..FEED };
        "MC_feed_forgets_past", Some("NoDup"), false, Feed { keeps_past: false, ..FEED };
        "MC_feed_from_end", Some("Whole"), false, Feed { from_rest: false, ..FEED };
        "MC_feed_unread_dropped", Some("Whole"), false, Feed { unread_behind: false, ..FEED };
        "MC_feed_behind_pushed", Some("NoGap"), false, Feed { skips_behind: false, ..FEED };
        "MC_feed_two_reads", Some("NoDup"), false, Feed { one_read: false, ..FEED };
        "MC_feed_cut_ends", Some("Whole"), false, Feed { ends_all: false, ..FEED };
        "MC_feed_live_at_once", Some("Whole"), false, Feed { rechecks: false, ..FEED };
    }
}
