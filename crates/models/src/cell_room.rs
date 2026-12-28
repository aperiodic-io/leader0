//! A cell whose disks fill up. The code is `Core::has`, `room`, `takes` and `floor` in crates/cell, what
//! a node says of its disk (`Said.spare`, `Said.closed`), and the refusals in `serve.rs`. How a cell
//! orders its log is `CellOrder`'s (`cell_log.rs`).
//!
//! What frees a disk is an entry too (retention's drop, a delete): it takes room on a majority
//! before it gives any. A write that takes the last of that room stops the cell for good.
//!
//! The disks are of any size, and one of them other files fill as well. Rooms are in entries.
//!
//! `NoFault`: no node writes to a full disk, which would end it. `Frees`: a drop can be committed.
//!   - `floor`: a node with no room takes no entry of the leader's. It falls behind.
//!   - `counts_queued`: and in that room is none that an entry under way to the disk is about to take: a
//!     node writes beside its loop (`Core::has`, `Wal::owes`; off: as the disk is when it is looked at).
//!   - `reserve`: a write is taken only while a majority, the leader in it, has room past it for the
//!     drop and for what other files take meanwhile (off: for the write alone).
//!   - `gates_all`: and so is all else that clients ask for: positions, deletes. (Off: deletes are taken
//!     as long as there is any room. In the code writes stop half a roll of the log before these)
//!   - `majority`: and not on the leader's word alone.
//!   - `counts_lag`: a node that is behind has less room than it says: what it lacks is to come.
//!   - `yields`: a leader that has no room for an entry, a drop too, gives the lead to one that has
//!     (`Core::yields`). Off, it leads on, for it is alive and the others hear it.
//!   - `copy_fits`: a node that takes a copy of a peer's files, beside its own, writes no more of it than
//!     there is room for (`copy::receive`'s `room`; half a copy goes again). Meanwhile it takes no entry.
//!   - `archive`, `stores_shut`: with an archive a drop takes only what an entry before it said is stored, so
//!     it is two that free a disk, and the first is taken with writes shut, as the drop is. (Off: it waits for
//!     room that only the drop after it would give.)
//!
//! `Write` is a write that goes in the log. One that a client sends while a peer is away waits for a second
//! for what that peer says, and is logged by these rules (`Core::sure`, `Core::give`).
//!
//! Not here, and in the simulator (`core/model_cell.rs`): what streams keep of what is dropped, which
//! is written before that goes.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct State {
    /// The log, by bit: which entries are drops, each of all before it.
    drops: u16,
    /// And which say that all before them is stored.
    stores: u16,
    /// How far each node has it, and how far it is committed.
    len: [u8; NODES],
    commit: u8,
    /// The rest of each node's disk: what the log may take.
    size: [u8; NODES],
    /// The room each said last that it has, and at which entry.
    said: [(u8, u8); NODES],
    leader: u8,
    /// Which node's disk other files fill (none yet: `NODES`), and by how much.
    others: (u8, u8),
    /// The node that takes a copy (none: `NODES`), whose files, and how many entries of it are written.
    copy: (u8, u8, u8),
    broke: Option<&'static str>,
}

struct Room {
    entries: u8,
    /// The disks' sizes, from and to.
    sizes: (u8, u8),
    others: u8,
    floor: bool,
    counts_queued: bool,
    reserve: u8,
    gates_all: bool,
    majority: bool,
    counts_lag: bool,
    yields: bool,
    copies: bool,
    copy_fits: bool,
    archive: bool,
    stores_shut: bool,
}

const ROOM: Room = Room {
    entries: 4,
    sizes: (3, 4),
    others: 1,
    floor: true,
    counts_queued: true,
    reserve: 2,
    gates_all: true,
    majority: true,
    counts_lag: true,
    yields: true,
    copies: false,
    copy_fits: true,
    archive: false,
    stores_shut: true,
};

/// (one entry more is to have room)
const STORED: Room = Room {
    entries: 5,
    sizes: (5, 6),
    reserve: 3,
    archive: true,
    ..ROOM
};

/// The place past the last of `of`, or 0.
fn past(of: u16) -> u8 {
    16 - of.leading_zeros() as u8
}

impl State {
    /// What a node with `len` entries has of them. One goes with the next drop, not its own; and one
    /// that says what is stored with the drop after the next such.
    fn whole(&self, len: u8) -> i8 {
        let drop = past(self.drops & ((1 << len) - 1)).saturating_sub(1);
        let from = match self.stores {
            0 => drop,
            of => past(of & ((1 << drop) - 1)).saturating_sub(1),
        };
        (len - from) as i8
    }

    /// What node `n` has free once it has `len` entries. (A copy that finds no room gives back its own)
    fn free(&self, n: usize, len: u8) -> i8 {
        self.size[n] as i8 - self.whole(len)
    }

    /// Whether node `n` has room to come to entry `to`, one by one.
    fn comes(&self, n: usize, to: u8) -> bool {
        (self.len[n]..to).all(|at| self.free(n, at) > 0)
    }
}

impl Room {
    /// What node `n` takes its disk to have free. (An entry may be under way at any time)
    fn sees(&self, s: &State, n: usize) -> i8 {
        s.free(n, s.len[n]) + (!self.counts_queued && s.len[n] > 0) as i8
    }

    /// Whether the leader takes what clients ask for.
    fn opens(&self, s: &State) -> bool {
        let (l, last) = (s.leader as usize, s.len[s.leader as usize]);
        let has = |n: usize| {
            let (room, at) = s.said[n];
            let lag = if self.counts_lag { last - at } else { 0 };
            room > lag + self.reserve
        };
        let own = self.sees(s, l) > self.reserve as i8;
        let with = (0..NODES).filter(|&n| n != l && has(n)).count();
        own && (with > 0 || !self.majority) || !self.gates_all
    }
}

impl Model for Room {
    type State = State;

    fn init(&self) -> Vec<State> {
        let sizes = self.sizes.0..=self.sizes.1;
        let mut all = vec![];
        for a in sizes.clone() {
            for b in sizes.clone() {
                for c in sizes.clone() {
                    all.push(State {
                        size: [a, b, c],
                        said: [(a, 0), (b, 0), (c, 0)],
                        others: (NODES as u8, 0),
                        copy: (NODES as u8, 0, 0),
                        ..State::default()
                    });
                }
            }
        }
        all
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let l = s.leader as usize;
        let last = s.len[l];
        // Write (or what else clients ask for), Drop: the leader takes one more. (It has room, or it does nothing)
        let open = self.opens(s);
        // (Store: when there is a write that is not stored; and a drop, when there is one to take)
        let write = past(!(s.drops | s.stores) & ((1 << last) - 1));
        let to_drop = !self.archive || past(s.stores) > past(s.drops);
        let to_store = self.archive && write > past(s.stores) && (self.stores_shut || open);
        for (may, drop, store) in [
            (open, false, false),
            (to_drop, true, false),
            (to_store, false, true),
        ] {
            if last < self.entries && may && (self.sees(s, l) > 0 || !self.floor) {
                let mut ns = *s;
                if s.free(l, last) <= 0 {
                    ns.broke = Some("NoFault");
                }
                ns.drops &= (1 << last) - 1;
                ns.drops |= (drop as u16) << last;
                ns.stores &= (1 << last) - 1;
                ns.stores |= (store as u16) << last;
                ns.len[l] += 1;
                out.push(ns);
            }
        }
        for n in 0..NODES {
            // Replicate(n)
            if n != l
                && n != s.copy.0 as usize
                && s.len[n] < last
                && (self.sees(s, n) > 0 || !self.floor)
            {
                let mut ns = *s;
                if s.free(n, s.len[n]) <= 0 {
                    ns.broke = Some("NoFault");
                }
                ns.len[n] += 1;
                out.push(ns);
            }
            let copying = s.copy.0 as usize == n;
            let left = s.free(n, s.len[n]) - s.copy.2 as i8 * copying as i8;
            // Say(n)
            let room = (left.max(0) as u8, s.len[n]);
            if s.said[n] != room {
                let mut ns = *s;
                ns.said[n] = room;
                out.push(ns);
            }
            // Fill(n): by files that are not the cell's
            let may = s.others.0 as usize == NODES || s.others.0 as usize == n;
            if may && s.others.1 < self.others && left > 0 {
                let mut ns = *s;
                ns.others = (n as u8, s.others.1 + 1);
                ns.size[n] -= 1;
                out.push(ns);
            }
            // Copy(n, m): begun, and entry by entry; then its files are m's. Or it is given up
            for m in (0..NODES).filter(|&m| self.copies && s.copy.0 as usize == NODES && m != n) {
                if n != l && s.len[m] > s.len[n] {
                    out.push(State {
                        copy: (n as u8, m as u8, 0),
                        ..*s
                    });
                }
            }
            if copying {
                let none = (NODES as u8, 0, 0);
                out.push(State { copy: none, ..*s });
                let of = s.len[s.copy.1 as usize];
                if s.copy.2 as i8 >= s.whole(of) && of > s.len[n] {
                    let mut ns = State { copy: none, ..*s };
                    ns.len[n] = of;
                    out.push(ns);
                } else if left > 0 || !self.copy_fits {
                    let mut ns = *s;
                    ns.copy.2 += 1;
                    if left <= 0 {
                        ns.broke = Some("NoFault");
                    }
                    out.push(ns);
                }
            }
            // Lead(n): it has all that is committed; what another had past its log goes
            if n != l && !copying && s.len[n] >= s.commit {
                let mut ns = *s;
                ns.leader = n as u8;
                ns.len = s.len.map(|x| x.min(s.len[n]));
                ns.said = ns.said.map(|(room, at)| match at > s.len[n] {
                    // (a new leader has heard nothing yet)
                    true => (0, s.len[n]),
                    false => (room, at),
                });
                ns.drops &= (1 << s.len[n]) - 1;
                ns.stores &= (1 << s.len[n]) - 1;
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
        if let Some(broke) = s.broke {
            return Err(broke);
        }
        // the leader takes a drop, or one that it gives the lead to once that has the whole log,
        // and another comes to it
        let (l, last) = (s.leader as usize, s.len[s.leader as usize]);
        // (with an archive, once what is stored is said, if there is any to say)
        let write = past(!(s.drops | s.stores) & ((1 << last) - 1));
        let says = self.archive && write > past(s.stores) && past(s.stores) <= past(s.drops);
        if says && !self.stores_shut && !self.opens(s) {
            return Err("Frees");
        }
        let to = last + 1 + says as u8;
        let frees = |n: usize| {
            let next = (n == l || self.yields && !s.comes(l, to)) && s.comes(n, to);
            next && (0..NODES).any(|m| m != n && s.comes(m, to))
        };
        match (0..NODES).any(frees) {
            true => Ok(()),
            false => Err("Frees"),
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_room/", $name),
            spec: "CellRoom",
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
        "MC_room", None, false, ROOM;
        "MC_room_copies", None, false, Room { copies: true, entries: 3, sizes: (3, 3), ..ROOM };
        "MC_room_copy_any", Some("NoFault"), false, Room { copies: true, copy_fits: false, ..ROOM };
        "Nightly_room", None, true, Room { sizes: (3, 5), ..ROOM };
        "MC_room_full", Some("NoFault"), false, Room { floor: false, ..ROOM };
        "MC_room_queued", Some("NoFault"), false, Room { counts_queued: false, ..ROOM };
        "MC_room_last", Some("Frees"), false, Room { reserve: 0, ..ROOM };
        "MC_room_small", Some("Frees"), false, Room { gates_all: false, ..ROOM };
        "MC_room_alone", Some("Frees"), false, Room { sizes: (3, 6), majority: false, ..ROOM };
        "MC_room_leads_on", Some("Frees"), false, Room { yields: false, ..ROOM };
        "MC_room_archive", None, false, Room { sizes: (5, 5), ..STORED };
        "Nightly_room_archive", None, true, STORED;
        "MC_room_unsaid", Some("Frees"), false, Room { stores_shut: false, ..STORED };
        "MC_room_behind", Some("Frees"), false, Room { sizes: (3, 6), counts_lag: false, ..ROOM };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A copy's steps, which only a large case takes: what each finds, and over how many states.
    #[test]
    fn a_copy_has_the_states_it_had() {
        let small = |entries, sizes| Room {
            copies: true,
            entries,
            sizes,
            ..ROOM
        };
        let got = [small(1, (3, 3)), small(2, (3, 3))].map(|m| {
            let r = check_safety(&m);
            (r.violated, r.distinct)
        });
        assert_eq!(got, [(None, 138_336), (None, 1_672_068)]);
    }
}
