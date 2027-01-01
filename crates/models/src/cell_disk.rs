//! One node's directory (`crates/cell`): what is on it after a crash between any two steps, or once a part
//! of it is lost, and whether the node may start on it. And an entry that does not read any more, had from
//! a peer.
//!
//! `CellDisk`: a disk is made, formed or given a copy, votes and takes entries, and seals. A crash
//! leaves the steps done so far, in their order (which names a power loss keeps is
//! `core::model_cell::model_power`'s). Then an operator or the disk may lose a part of it: `cell.json`, the log, or the snapshots.
//! `KeepsWord`: a node that runs under a name holds the vote and the entries that name spoke for.
//! `NewIsBlank`: one that runs under a new name holds nothing. `StartsAgain`: no crash alone leaves
//! what a start refuses. `TableInLog`: a node's snapshot is of entries that its log goes past.
//!
//! - `log_first`: a cell is formed by a record in the log, and then by `cell.json` (`Core::form`; off:
//!   a crash between leaves what looks like a lost log).
//! - `lost_log`: a disk of a cell whose log was never written to is refused (`Core::open`).
//! - `lost_name`: so are a log or a snapshot with no `cell.json`, or beside one of a new disk.
//! - `copy_writes`: a copy's log has its taker's vote, though it has no entry (`copy::receive`).
//! - `whole_first`: a copy is made beside the node's own files, and named `new` once all is there.
//! - `cleared`: the node's own files go before the copy's come (`copy::take`).
//! - `by_move`: `new` is renamed before its files are moved (off: a start that goes on with it takes those
//!   that came already for the node's own).
//!
//! `CellMend`: an entry of node L does not read, and a peer sends its own (`Core::heard`: `Want`,
//! `Have`). Meanwhile leaders change, and what no majority had is replaced; the answer comes late.
//! `OneOrder`: what L has at a place is the entry of the term that its log has there, and what was chosen if
//! it was applied.
//!
//! - `same_term`: L takes it only for an entry of that term (`Wal::again`).
//! - `applied_only`: a peer sends only what it applied (off: what L let go of, and needs for a file, has
//!   no term here any more to compare; a peer behind may have another entry there).

use crate::checker::{Case, CheckResult, Model, check_safety};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Log {
    /// Something was written to it: a vote's record, or an entry.
    written: bool,
    voted: bool,
    end: u8,
}

/// The names in a directory. `json`: whether it says that the disk is of a cell.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Files {
    json: Option<bool>,
    log: Option<Log>,
    snap: Option<u8>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Dir {
    own: Files,
    /// `new`, and `move`.
    new: Option<Files>,
    mv: Option<Files>,
    /// How often a disk of this directory was given a name: which one it has.
    name: u8,
    /// The node runs, or what it does first; none: it is down.
    runs: Option<Does>,
    /// What the name it has spoke for.
    said: Log,
    /// A part of the directory was lost.
    lost: bool,
    crashes: u8,
    broke: Option<&'static str>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Does {
    /// `copy::take`, then the checks of `Core::open`.
    Takes,
    Opens,
    Runs,
    /// Halfway through `Core::form`.
    Forms,
    /// It has a copy, and stops to start on it.
    Copied,
}

struct Disk {
    end: u8,
    crashes: u8,
    log_first: bool,
    lost_log: bool,
    lost_name: bool,
    copy_writes: bool,
    whole_first: bool,
    cleared: bool,
    by_move: bool,
}

const DISK: Disk = Disk {
    end: 3,
    crashes: 3,
    log_first: true,
    lost_log: true,
    lost_name: true,
    copy_writes: true,
    whole_first: true,
    cleared: true,
    by_move: true,
};

impl Disk {
    /// The next of `copy::take`'s steps; none: there is none left.
    fn take(&self, d: &Dir, out: &mut Vec<Dir>) -> bool {
        let mut nd = *d;
        // moves one name of `from` to the node's own; none left: true
        let one = |nd: &mut Dir, mut from: Files, out: &mut Vec<Dir>, put: fn(&mut Dir, Files)| {
            let was = from;
            for part in 0..3 {
                let mut to = *nd;
                from = was;
                let there = match part {
                    0 => from.json.take().map(|j| to.own.json = Some(j)).is_some(),
                    // (a directory that is not empty is not replaced)
                    1 if from.log.is_some() && to.own.log.is_some() => {
                        to.broke = Some("StartsAgain");
                        true
                    }
                    1 => from.log.take().map(|l| to.own.log = Some(l)).is_some(),
                    _ => (from.snap.take())
                        .map(|s| to.own.snap = Some(to.own.snap.map_or(s, |o| o.max(s))))
                        .is_some(),
                };
                if there {
                    put(&mut to, from);
                    out.push(to);
                }
            }
            was == Files::default()
        };
        if let Some(new) = d.new {
            if self.cleared && d.own.log.is_some() {
                nd.own.log = None;
                out.push(nd);
            } else if self.cleared && d.own.snap.is_some() {
                nd.own.snap = None;
                out.push(nd);
            } else if self.by_move {
                (nd.new, nd.mv) = (None, Some(new));
                out.push(nd);
            } else if one(&mut nd, new, out, |d, f| d.new = Some(f)) {
                nd.new = None;
                out.push(nd);
            }
            return true;
        }
        if let Some(mv) = d.mv {
            if one(&mut nd, mv, out, |d, f| d.mv = Some(f)) {
                nd.mv = None;
                out.push(nd);
            }
            return true;
        }
        false
    }

    /// `Core::open`, past the copy.
    fn open(&self, d: &Dir) -> Dir {
        let mut nd = *d;
        let refused = Dir {
            runs: None,
            // (what is there stays: an operator empties the directory)
            broke: (!d.lost).then_some("StartsAgain"),
            ..*d
        };
        let f = &mut nd.own;
        if f.json.is_none() {
            if self.lost_name && (f.log.is_some() || f.snap.is_some()) {
                return refused;
            }
            f.json = Some(false);
            nd.name += 1;
            nd.said = Log::default();
        }
        let log = *f.log.get_or_insert_default();
        if self.lost_log && f.json == Some(true) && !log.written {
            return refused;
        }
        nd.runs = Some(Does::Runs);
        nd
    }

    fn run(&self, d: &Dir, out: &mut Vec<Dir>) {
        let log = d.own.log.unwrap_or_default();
        if d.own.json == Some(false) {
            // Form: two steps
            let mut nd = *d;
            nd.runs = Some(Does::Forms);
            match self.log_first {
                true => {
                    nd.own.log = Some(Log {
                        written: true,
                        ..log
                    })
                }
                false => nd.own.json = Some(true),
            }
            out.push(nd);
        } else {
            // Vote, Take
            for l in [
                Log { voted: true, ..log },
                Log {
                    end: (log.end + 1).min(self.end),
                    ..log
                },
            ] {
                let mut nd = *d;
                nd.own.log = Some(l);
                nd.said = l;
                out.push(nd);
            }
            // Seal
            let mut nd = *d;
            nd.own.snap = Some(log.end);
            out.push(nd);
        }
        // Copy: of a peer that is past this log, with a snapshot or none, or with no entry left (0)
        for (end, snap) in [(0, None), (self.end, None), (self.end, Some(self.end))] {
            if end < log.end || d.name > 2 {
                continue;
            }
            let written = self.copy_writes || end > 0;
            let copy = Files {
                json: Some(true),
                log: Some(Log {
                    written,
                    voted: log.voted,
                    end,
                }),
                snap,
            };
            let mut nd = *d;
            nd.runs = Some(Does::Copied);
            if !self.whole_first {
                // (its files are named one by one, and a crash may come between)
                nd.new = Some(Files { log: None, ..copy });
                out.push(nd);
            }
            nd.new = Some(copy);
            out.push(nd);
        }
    }
}

impl Model for Disk {
    type State = Dir;

    fn init(&self) -> Vec<Dir> {
        vec![Dir {
            own: Files::default(),
            new: None,
            mv: None,
            name: 0,
            runs: None,
            said: Log::default(),
            lost: false,
            crashes: 0,
            broke: None,
        }]
    }

    fn next(&self, d: &Dir, out: &mut Vec<Dir>) {
        let Some(does) = d.runs else {
            out.push(Dir {
                runs: Some(Does::Takes),
                ..*d
            });
            // Lose(part), or the whole directory: that is a new disk
            if !d.lost {
                let mut lose = |f: fn(&mut Files)| {
                    let mut nd = Dir { lost: true, ..*d };
                    f(&mut nd.own);
                    out.push(nd);
                };
                lose(|f| f.json = None);
                lose(|f| f.log = None);
                lose(|f| f.snap = None);
                lose(|f| *f = Files::default());
            }
            return;
        };
        if d.crashes < self.crashes {
            out.push(Dir {
                runs: None,
                crashes: d.crashes + 1,
                ..*d
            });
        }
        match does {
            Does::Takes => {
                if !self.take(d, out) {
                    out.push(Dir {
                        runs: Some(Does::Opens),
                        ..*d
                    });
                }
            }
            Does::Opens => out.push(self.open(d)),
            Does::Runs => self.run(d, out),
            Does::Forms => {
                let mut nd = *d;
                nd.own.json = Some(true);
                nd.own.log = d.own.log.map(|l| Log { written: true, ..l });
                nd.runs = Some(Does::Runs);
                out.push(nd);
            }
            Does::Copied => out.push(Dir {
                runs: Some(Does::Takes),
                ..*d
            }),
        }
    }

    fn check_inv(&self, d: &Dir, _: bool) -> Result<(), &'static str> {
        if let Some(b) = d.broke {
            return Err(b);
        }
        if d.runs != Some(Does::Runs) {
            return Ok(());
        }
        let log = d.own.log.unwrap_or_default();
        if d.own.json == Some(false) && (log.end > 0 || log.voted || d.own.snap.is_some()) {
            return Err("NewIsBlank");
        }
        if (d.said.voted && !log.voted) || log.end < d.said.end {
            return Err("KeepsWord");
        }
        if d.own.snap.is_some_and(|s| s > log.end) {
            return Err("TableInLog");
        }
        Ok(())
    }
}

// ---- Mend ----

/// The entry at the one place looked at: its term, which says its bytes. 0: none.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct MendState {
    /// L's log has one of this term there, and what it reads (0: it does not).
    term: u8,
    bytes: u8,
    /// Retention took it from L's log; L asks for it, for the file of what streams keep.
    dropped: bool,
    peer: u8,
    /// The one that a majority had, and whether the peer, and L, applied it.
    chosen: u8,
    applied: [bool; 2],
    asked: bool,
    answer: u8,
    rots: u8,
}

struct Mend {
    same_term: bool,
    applied_only: bool,
}

impl Model for Mend {
    type State = MendState;

    fn init(&self) -> Vec<MendState> {
        vec![MendState {
            term: 0,
            bytes: 0,
            dropped: false,
            peer: 0,
            chosen: 0,
            applied: [false; 2],
            asked: false,
            answer: 0,
            rots: 0,
        }]
    }

    fn next(&self, s: &MendState, out: &mut Vec<MendState>) {
        // Take(term): a leader's entry, in the place of an older one; once one is chosen no other comes
        for term in 1..=3 {
            let may = |has: u8| term > has && (s.chosen == 0 || s.chosen == term);
            if may(s.term) && !s.dropped {
                out.push(MendState {
                    term,
                    bytes: term,
                    ..*s
                });
            }
            if may(s.peer) {
                out.push(MendState { peer: term, ..*s });
            }
            // Choose: the third node and one of these two have it; no leader of a later term came
            let newest = s.term.max(s.peer);
            if s.chosen == 0 && (s.term == term || s.peer == term) && term == newest {
                out.push(MendState { chosen: term, ..*s });
            }
        }
        if s.chosen > 0 && s.peer == s.chosen {
            out.push(MendState {
                applied: [true, s.applied[1]],
                ..*s
            });
        }
        // (an entry that does not read is not applied)
        if s.chosen > 0 && s.term == s.chosen && s.bytes > 0 {
            out.push(MendState {
                applied: [s.applied[0], true],
                ..*s
            });
        }
        if s.rots < 2 && s.bytes > 0 {
            out.push(MendState {
                bytes: 0,
                rots: s.rots + 1,
                ..*s
            });
        }
        if s.applied[1] {
            out.push(MendState {
                dropped: true,
                ..*s
            });
        }
        if s.bytes == 0 && s.term > 0 {
            out.push(MendState { asked: true, ..*s });
        }
        if s.asked && s.peer > 0 && (s.applied[0] || !self.applied_only) {
            out.push(MendState {
                answer: s.peer,
                ..*s
            });
        }
        if s.asked && s.answer > 0 {
            let done = MendState {
                asked: false,
                answer: 0,
                ..*s
            };
            out.push(match s.dropped || s.answer == s.term || !self.same_term {
                true => MendState {
                    bytes: s.answer,
                    ..done
                },
                false => done,
            });
        }
    }

    fn check_inv(&self, s: &MendState, _: bool) -> Result<(), &'static str> {
        if (s.bytes > 0 && s.bytes != s.term) || (s.applied[1] && s.term != s.chosen) {
            return Err("OneOrder");
        }
        Ok(())
    }
}

pub fn cases() -> Vec<Case> {
    macro_rules! cases {
        ($($name:literal, $spec:literal, $expect:expr, $model:expr;)*) => {
            vec![$(Case {
                name: concat!("cell_disk/", $name),
                spec: $spec,
                source_file: file!(),
                expect: $expect,
                nightly: false,
                run: || -> CheckResult { check_safety(&$model) },
            }),*]
        };
    }
    cases! {
        "MC_disk", "CellDisk", None, DISK;
        "MC_disk_name_first", "CellDisk", Some("StartsAgain"), Disk { log_first: false, ..DISK };
        "MC_disk_lost_log", "CellDisk", Some("KeepsWord"), Disk { lost_log: false, ..DISK };
        "MC_disk_lost_name", "CellDisk", Some("NewIsBlank"), Disk { lost_name: false, ..DISK };
        "MC_disk_copy_of_nothing", "CellDisk", Some("StartsAgain"), Disk { copy_writes: false, ..DISK };
        "MC_disk_half_a_copy", "CellDisk", Some("StartsAgain"), Disk { whole_first: false, ..DISK };
        "MC_disk_copy_over", "CellDisk", Some("StartsAgain"), Disk { cleared: false, ..DISK };
        "MC_disk_half_switched", "CellDisk", Some("StartsAgain"), Disk { by_move: false, ..DISK };
        "MC_mend", "CellMend", None, Mend { same_term: true, applied_only: true };
        "MC_mend_any_term", "CellMend", Some("OneOrder"), Mend { same_term: false, applied_only: true };
        "MC_mend_from_a_node_behind", "CellMend", Some("OneOrder"), Mend { same_term: true, applied_only: false };
    }
}
