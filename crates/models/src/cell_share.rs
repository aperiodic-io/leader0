//! What each tenant may have in a cell's log. The log is one, and `retention_bytes` drops the oldest of it,
//! whoever wrote that: so one that writes much has others' data dropped, though they are told it is
//! stored. How a cell orders its log is `CellOrder`'s
//! (`cell_log.rs`), and that a drop can be committed at all `CellRoom`'s (`cell_room.rs`).
//!
//! A write goes from the node that is asked to the leader, which puts it in its log or refuses it. A drop
//! is an entry, and takes whole segments: here of two entries. The nodes' logs are the leader's as
//! far as they go; what a leader had past the next one's log is gone. A write is of size 1, a drop of 0.
//!
//! `Share`: no drop by bytes takes a committed write of a tenant that has no more than its share.
//!   - `leader_counts`: the leader counts, in all of its log (off: the node that is asked, by what it
//!     has applied: it is behind, and others are asked too).
//!   - `counts_tail`: what is not committed yet too, and what a leader before it left in its log (off:
//!     what it has applied).
//!   - `till_dropped`: a write counts till its segment is dropped (off: till it is past its age. Its room is not
//!     free before, for others' writes are in the segment).
//!   - `counts_kept`: and so does what a stream keeps of what was dropped, which is under the cap too.
//!   - `apart`: a delete, which is what lets go of what is kept, is taken past the share too, for so many
//!     that the log has (off: as long as the log alone has less than the share. What is kept is there
//!     besides, and with a share of deletes it is two shares).
//!   - `rest`: what no tenant's prefix reaches has a share as well.
//!   - `sum`: the shares are no more than the cap together. Else the cell does not start.
//!
//! Not here: that a write is refused at the node that is asked when it sees that it would be, which spares
//! the log the refusals; that sizes are the bytes on the disk, which the frames and the cell's own entries
//! are part of (`share::props` in crates/cell); and who gets a stream when prefixes are of one another.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;
const MOST: usize = 8;
/// The kinds of an entry: a write of the tenant's, one of nobody's, a delete of the tenant's (of a stream
/// that there never was: it lets go of nothing), and a drop (of all before `x - DROP`).
const TENANT: u8 = 0;
const REST: u8 = 1;
const DELETE: u8 = 2;
const DROP: u8 = 3;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct State {
    /// The leader's log. The others have its first `len`.
    log: [u8; MOST],
    len: [u8; NODES],
    commit: u8,
    applied: [u8; NODES],
    leader: u8,
    /// Writes on their way to the leader, of each kind.
    sent: [u8; 2],
    /// All entries before it are past their age.
    old: u8,
    broke: bool,
}

struct Share {
    entries: u8,
    cap: u8,
    /// The tenant's, and of what is nobody's.
    shares: [u8; 2],
    /// How many of the tenant's writes its stream keeps past the log.
    keeps: u8,
    /// How many deletes it may have past its share.
    deletes: u8,
    leader_counts: bool,
    counts_tail: bool,
    till_dropped: bool,
    counts_kept: bool,
    apart: bool,
    rest: bool,
}

const SHARE: Share = Share {
    entries: 6,
    cap: 4,
    shares: [2, 2],
    keeps: 0,
    deletes: 0,
    leader_counts: true,
    counts_tail: true,
    till_dropped: true,
    counts_kept: true,
    apart: true,
    rest: true,
};

impl State {
    /// Where the log begins, by its first `upto` entries.
    fn oldest(&self, upto: u8) -> u8 {
        let drops = self.log[..upto as usize].iter().filter(|&&x| x >= DROP);
        drops.map(|x| x - DROP).max().unwrap_or(0)
    }

    /// The writes of `kind` in entries `from` to `to`.
    fn of(&self, kind: u8, from: u8, to: u8) -> u8 {
        let all = self.log[from as usize..to.max(from) as usize].iter();
        all.filter(|&&x| x == kind).count() as u8
    }
}

impl Share {
    fn kept(&self, s: &State, kind: u8, oldest: u8) -> u8 {
        match kind {
            TENANT => s.of(kind, 0, oldest).min(self.keeps),
            _ => 0,
        }
    }

    /// What `kind` has, of the first `upto` entries.
    fn has(&self, s: &State, kind: u8, upto: u8) -> u8 {
        let oldest = s.oldest(upto);
        s.of(kind, oldest, upto) + self.kept(s, kind, oldest)
    }

    /// Whether the leader takes one more delete.
    fn deletes(&self, s: &State, upto: u8) -> bool {
        let had = s.of(DELETE, s.oldest(upto), upto);
        let share = self.shares[TENANT as usize];
        match self.apart {
            true => self.has(s, TENANT, upto) + had < share || had < self.deletes,
            false => s.of(TENANT, s.oldest(upto), upto) + had < share + self.deletes,
        }
    }

    /// Whether one more of `kind` is taken by who counts the first `upto` entries.
    fn takes(&self, s: &State, kind: u8, upto: u8) -> bool {
        let oldest = s.oldest(upto);
        let from = if self.till_dropped {
            oldest
        } else {
            oldest.max(s.old)
        };
        let kept = if self.counts_kept {
            self.kept(s, kind, oldest)
        } else {
            0
        };
        let free = kind == REST && !self.rest;
        let had = match kind {
            TENANT => s.of(DELETE, from, upto),
            _ => 0,
        };
        free || s.of(kind, from, upto) + had + kept < self.shares[kind as usize]
    }
}

impl Model for Share {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let l = s.leader as usize;
        let last = s.len[l];
        let push = |x: u8| {
            let mut ns = *s;
            ns.log[last as usize] = x;
            ns.len[l] += 1;
            ns
        };
        for kind in [TENANT, REST] {
            let k = kind as usize;
            // Ask(kind, n): at any node. One that counts refuses what it would be over with. (If the leader
            // counts, a write on its way changes nothing: none is seen before)
            let may = |n: usize| self.takes(s, kind, s.applied[n]);
            if !self.leader_counts && s.sent[k] < 2 && (0..NODES).any(may) {
                let mut ns = *s;
                ns.sent[k] += 1;
                out.push(ns);
            }
            // Take(kind): or it is refused
            if (s.sent[k] > 0 || self.leader_counts) && last < self.entries {
                let upto = if self.counts_tail { last } else { s.applied[l] };
                let mut ns = *s;
                if !self.leader_counts || self.takes(s, kind, upto) {
                    ns = push(kind);
                }
                ns.sent[k] = s.sent[k].saturating_sub(1);
                out.push(ns);
            }
        }
        // Delete
        if self.deletes > 0 && last < self.entries && self.deletes(s, last) {
            out.push(push(DELETE));
        }
        // Drop: by age, or by bytes; what is committed, of the log as the leader has applied it. (Its log may have one more, of a leader
        // before it: the sizes it goes by are then of what that takes too, and it goes no further)
        let (from, upto) = (s.oldest(s.applied[l]), s.applied[l]);
        let gone = s.oldest(last);
        let whole = |to: u8| to.is_multiple_of(2) && to > from && to <= upto;
        if last < self.entries {
            for to in (0..=s.old).filter(|&to| whole(to)) {
                out.push(push(DROP + to));
            }
            let size = |to: u8| {
                let all = [TENANT, REST, DELETE].map(|k| s.of(k, to, last) + self.kept(s, k, to));
                all.iter().sum::<u8>()
            };
            if size(from) > self.cap {
                let to = (0..=upto).filter(|&to| whole(to));
                // (the first that is enough, or as many as there are)
                let enough = to.clone().find(|&to| size(to) <= self.cap);
                if let Some(to) = enough.or(to.max()) {
                    let mut ns = push(DROP + to);
                    let k = |k: u8| {
                        let within = self.has(s, k, last) <= self.shares[k as usize];
                        // (what its stream keeps is not lost)
                        let more = to.max(gone);
                        let kept = self.kept(s, k, more) - self.kept(s, k, gone);
                        let lost = kept < s.of(k, gone, more);
                        within && lost
                    };
                    ns.broke = k(TENANT) || k(REST);
                    out.push(ns);
                }
            }
        }
        // Age
        if s.old < s.commit {
            out.push(State {
                old: s.old + 1,
                ..*s
            });
        }
        for n in 0..NODES {
            // Replicate(n)
            if s.len[n] < last {
                let mut ns = *s;
                ns.len[n] += 1;
                out.push(ns);
            }
            // Apply(n)
            if s.applied[n] < s.commit.min(s.len[n]) {
                let mut ns = *s;
                ns.applied[n] += 1;
                out.push(ns);
            }
            // Lead(n): it has all that is committed; what another had past its log goes
            if n != l && s.len[n] >= s.commit {
                let mut ns = *s;
                ns.leader = n as u8;
                ns.len = s.len.map(|x| x.min(s.len[n]));
                ns.log[s.len[n] as usize..].fill(0);
                // (what was sent to the last one is lost)
                ns.sent = [0; 2];
                out.push(ns);
            }
        }
        // Commit
        let mut len = s.len;
        len.sort_unstable();
        if len[1] > s.commit {
            out.push(State {
                commit: len[1],
                ..*s
            });
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        match s.broke {
            true => Err("Share"),
            false => Ok(()),
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_share/", $name),
            spec: "CellShare",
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
        "MC_share", None, false, SHARE;
        "MC_share_keeps", None, false, Share { cap: 3, shares: [2, 1], keeps: 1, ..SHARE };
        "Nightly_share", None, true, Share { entries: 7, keeps: 1, ..SHARE };
        "MC_share_asked", Some("Share"), false, Share { leader_counts: false, ..SHARE };
        "MC_share_applied", Some("Share"), false, Share { counts_tail: false, ..SHARE };
        "MC_share_aged", Some("Share"), false, Share { till_dropped: false, ..SHARE };
        "MC_share_kept", Some("Share"), false, Share { entries: 7, cap: 3, shares: [2, 1], keeps: 1, counts_kept: false, ..SHARE };
        "MC_share_deletes", None, false, Share { cap: 3, shares: [1, 1], keeps: 1, deletes: 1, ..SHARE };
        "Nightly_share_deletes", None, true, Share { entries: 7, cap: 3, shares: [1, 1], keeps: 1, deletes: 1, ..SHARE };
        "MC_share_deletes_past", Some("Share"), false, Share { entries: 7, cap: 3, shares: [1, 1], keeps: 1, deletes: 1, apart: false, ..SHARE };
        "MC_share_nobody", Some("Share"), false, Share { rest: false, ..SHARE };
        "MC_share_sum", Some("Share"), false, Share { shares: [2, 3], ..SHARE };
    }
}
