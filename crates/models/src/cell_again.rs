//! A cell made again from one disk, on an operator's word (`leader0-node form`): two of three disks
//! are gone, or a new cell is to start without its third node. The code is `Core::form_alone` and
//! `Core::apart` in crates/cell. How a cell orders its log is `CellOrder`'s (`cell_log.rs`); here an
//! entry's number stands for its term too: a later one is newer, and who heard of it follows no older.
//!
//! Each cell has a line: how often it was made again, and from which disk. A cell made from a disk
//! of another is that one's heir. The operator promises that the disks left out are gone. The model
//! breaks that promise: they were only away, went on by themselves, and come back.
//!
//! `NoLostAck`: what was acknowledged and is on the disk that was chosen is in the heir for good, at
//! one place. `OneOrder`: members of one cell have committed the same at each place. `OneCell`: the
//! command makes no cell beside one that has a member there to say so. `HeirServes`: a cell whose
//! heir is there takes no more writes.
//!   - `whole_tail`: the disk's whole log is the heir's, not only what it knew to be committed: it
//!     may be the one disk left of two that an append was acknowledged on.
//!   - `apart`: a disk of another line is no member and becomes none (off: it is taken for a
//!     member's new disk, its own log in it).
//!   - `asks_first`: the command is refused while another node of the cell answers.
//!   - `older_stops`: a cell that hears its heir takes nothing more.
//!
//! With `copies` the command may be given on an older copy of a disk (docs/runbooks/replace-a-node.md, 3), its node's
//! id in it, while the disks of the cell that it is a copy of come back.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;
const LOG: usize = 5;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Node {
    /// Its cell's line, 0 for a blank disk: 1, then `4 * line + 1 + n` for each time it was made
    /// again from the disk of node `n`.
    line: u8,
    log: [u8; LOG],
    len: u8,
    commit: u8,
    /// The newest entry it heard of: its term.
    term: u8,
    /// Its cell's members, by bit.
    members: u8,
    away: bool,
}

impl Node {
    fn log(&self) -> &[u8] {
        &self.log[..self.len as usize]
    }
    fn newness(&self) -> (u8, u8) {
        (self.log().last().copied().unwrap_or(0), self.len)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct State {
    nodes: [Node; NODES],
    /// Entries written, any cell's; the acknowledged, by bit.
    written: u8,
    acked: u8,
    /// The lines made again, and the acknowledged that were on the disk each was made from.
    must: [(u8, u8); 2],
    again: u8,
    lost: u8,
    /// An older copy of a disk, and whose.
    copy: Option<(u8, Node)>,
    broke: Option<&'static str>,
}

struct Again {
    writes: u8,
    again: u8,
    lost: u8,
    /// The disks that are left out may come back.
    back: bool,
    copies: bool,
    whole_tail: bool,
    apart: bool,
    asks_first: bool,
    older_stops: bool,
}

const AGAIN: Again = Again {
    writes: 3,
    again: 1,
    lost: 2,
    back: true,
    copies: false,
    whole_tail: true,
    apart: true,
    asks_first: true,
    older_stops: true,
};

/// Whether `heir` was made from `of`, however often.
fn heir(mut heir: u8, of: u8) -> bool {
    while heir > of {
        heir = (heir - 1) / 4;
        if heir == of {
            return of > 0;
        }
    }
    false
}

impl State {
    /// Those of `n`'s cell that it reaches, itself too.
    fn with(&self, n: usize) -> impl Iterator<Item = usize> + '_ {
        let me = self.nodes[n];
        (0..NODES).filter(move |&o| {
            let to = &self.nodes[o];
            me.members >> o & 1 == 1 && to.line == me.line && (o == n || !(me.away || to.away))
        })
    }

    /// Whether `n` leads by its last entry: nobody of its majority heard of a newer.
    fn current(&self, n: usize) -> bool {
        let last = self.nodes[n].newness().0;
        let with = self.with(n).filter(|&o| self.nodes[o].term <= last);
        last > 0 && 2 * with.count() as u32 > self.nodes[n].members.count_ones()
    }

    /// Whether `n` may lead: a majority of its members is there, and none of them is newer.
    fn leads(&self, n: usize) -> bool {
        let me = &self.nodes[n];
        let with = self.with(n).count() as u32;
        me.line > 0
            && 2 * with > me.members.count_ones()
            && self
                .with(n)
                .all(|o| self.nodes[o].newness() <= me.newness())
    }

    /// Whether a cell made from `n`'s is there to tell it so.
    fn has_heir(&self, n: usize) -> bool {
        let me = &self.nodes[n];
        let there = self.nodes.iter().filter(|o| !o.away && !me.away);
        there.into_iter().any(|o| heir(o.line, me.line))
    }
}

impl Model for Again {
    type State = State;

    fn init(&self) -> Vec<State> {
        let node = Node {
            line: 1,
            members: 0b111,
            ..Node::default()
        };
        vec![State {
            nodes: [node; NODES],
            ..State::default()
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for n in 0..NODES {
            let me = s.nodes[n];
            // Leave(n), Back(n): stopped, or cut off from the others
            if !me.away || self.back {
                let mut ns = *s;
                ns.nodes[n].away = !me.away;
                out.push(ns);
            }
            // Lose(n): it comes back blank
            if s.lost < self.lost && me.line > 0 {
                let mut ns = *s;
                ns.nodes[n] = Node {
                    away: me.away,
                    ..Node::default()
                };
                ns.lost += 1;
                out.push(ns);
            }
            self.form_alone(s, n, out);
            // Copy(n), of a node that runs or is stopped
            if self.copies && s.copy.is_none() && me.line > 0 {
                let mut ns = *s;
                ns.copy = Some((n as u8, me));
                out.push(ns);
            }
            // Restore(n): the copy is put in its node's place, and the command given there
            if let Some((_, of)) = s.copy.filter(|c| c.0 == n as u8) {
                let mut ns = *s;
                ns.nodes[n] = Node {
                    away: me.away,
                    ..of
                };
                self.form_alone(&ns, n, out);
            }
            if !s.leads(n) || (self.older_stops && s.has_heir(n)) {
                continue;
            }
            // Write(n)
            if s.written < self.writes + s.again {
                let mut ns = *s;
                ns.written += 1;
                ns.nodes[n].log[me.len as usize] = ns.written;
                ns.nodes[n].len += 1;
                s.with(n).for_each(|o| ns.nodes[o].term = ns.written);
                out.push(ns);
            }
            if !s.current(n) {
                continue;
            }
            for o in s.with(n).filter(|&o| o != n) {
                // Replicate(n, o)
                let to = &s.nodes[o];
                let new = (to.log, to.commit, to.members) != (me.log, me.commit, me.members);
                if new && to.term <= me.newness().0 {
                    let mut ns = *s;
                    ns.nodes[o] = Node {
                        away: to.away,
                        ..me
                    };
                    out.push(ns);
                }
            }
            // Commit(n), and the acknowledgement: a majority has its log
            let have = s.with(n).filter(|&o| s.nodes[o].log() == me.log());
            if me.commit < me.len && 2 * have.count() as u32 > me.members.count_ones() {
                let mut ns = *s;
                ns.nodes[n].commit = me.len;
                me.log().iter().for_each(|e| ns.acked |= 1 << e);
                if s.has_heir(n) {
                    ns.broke = Some("HeirServes");
                }
                out.push(ns);
            }
            // Join(o): a blank disk takes the leader's files and is a member in the old one's
            // place (`copy::receive`, `Core::swap`), one at a time: a majority has the last change
            let same = s.with(n).filter(|&o| s.nodes[o].members == me.members);
            if me.commit < me.len || 2 * same.count() as u32 <= me.members.count_ones() {
                continue;
            }
            for o in (0..NODES).filter(|&o| o != n && !me.away && !s.nodes[o].away) {
                let to = &s.nodes[o];
                let other = to.line > 0 && to.line != me.line;
                if !(to.line == 0 || (other && !self.apart)) {
                    continue;
                }
                let mut ns = *s;
                ns.nodes[n].members |= 1 << o;
                ns.nodes[o] = match other {
                    true => Node {
                        line: me.line,
                        members: me.members | 1 << o,
                        ..*to
                    },
                    false => Node {
                        away: false,
                        ..ns.nodes[n]
                    },
                };
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if let Some(broke) = s.broke {
            return Err(broke);
        }
        for a in &s.nodes {
            let all = a.log().iter().fold(0, |m, e| m | 1u8 << e);
            let of = s.must.iter().filter(|m| a.line == m.0 || heir(a.line, m.0));
            if a.line > 0 && of.into_iter().any(|m| m.1 & !all != 0) {
                return Err("NoLostAck");
            }
            for b in s.nodes.iter().filter(|b| b.line == a.line && a.line > 0) {
                let both = a.commit.min(b.commit) as usize;
                if a.log[..both] != b.log[..both] {
                    return Err("OneOrder");
                }
            }
        }
        Ok(())
    }
}

impl Again {
    /// The operator's command, on a node that is stopped: the disk of `n` is a cell's one member.
    fn form_alone(&self, s: &State, n: usize, out: &mut Vec<State>) {
        let me = s.nodes[n];
        let there = s.nodes.iter().enumerate();
        let answers = there
            .filter(|&(o, x)| o != n && !x.away && x.line > 0)
            .count();
        if s.again == self.again || me.line == 0 || (self.asks_first && !me.away && answers > 0) {
            return;
        }
        let mut ns = *s;
        if !me.away && answers > 0 {
            ns.broke = Some("OneCell");
        }
        let to = &mut ns.nodes[n];
        to.line = 4 * me.line + 1 + n as u8;
        to.members = 1 << n;
        if !self.whole_tail {
            to.len = me.commit;
            to.log[me.commit as usize..].fill(0);
        }
        // (its members are an entry too)
        ns.written += 1;
        to.log[to.len as usize] = ns.written;
        to.len += 1;
        (to.commit, to.term) = (to.len, ns.written);
        let had = me.log().iter().fold(0, |m, e| m | 1u8 << e);
        ns.must[s.again as usize] = (ns.nodes[n].line, s.acked & had);
        ns.again += 1;
        out.push(ns);
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_again/", $name),
            spec: "CellAgain",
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
        "MC_again", None, false, Again { writes: 2, ..AGAIN };
        "MC_again_twice", None, false, Again { writes: 1, again: 2, ..AGAIN };
        "Nightly_again", None, true, AGAIN;
        "Nightly_again_twice", None, true, Again { writes: 2, again: 2, ..AGAIN };
        "MC_again_restored", None, false, Again { writes: 2, lost: 0, copies: true, ..AGAIN };
        "Nightly_again_restored", None, true, Again { writes: 2, copies: true, ..AGAIN };
        "MC_again_restored_mixed", Some("OneOrder"), false, Again { writes: 2, lost: 0, copies: true, apart: false, ..AGAIN };
        "MC_again_short", Some("NoLostAck"), false, Again { whole_tail: false, ..AGAIN };
        "MC_again_mixed", Some("OneOrder"), false, Again { apart: false, ..AGAIN };
        "MC_again_unasked", Some("OneCell"), false, Again { asks_first: false, ..AGAIN };
        "MC_again_older_serves", Some("HeirServes"), false, Again { older_stops: false, ..AGAIN };
    }
}
