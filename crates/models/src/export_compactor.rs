//! The export's compactor as a program of its own (`crates/export/src/export/compactor.rs`),
//! beside the nodes that export: it reads a Delta table's log and files, merges small files and
//! commits. Modelled before it was built. It never asks a node anything: what it must know of deletes, the table's
//! log says (`publish`), so a commit it makes on a version is made knowing every delete the
//! versions before it tell of.
//!
//! One stream of `N` events, an event a commit, the first `DEL` of them under the delete's floor
//! and the others written after it (at or above it). A node exports them, and removes files as
//! `Exporter::follow` does: those whose newest epoch is under the floor. A node may learn of the
//! delete after it has exported events written since (`known`: the delete's record and the
//! appends reach it in any order), and a commit in the middle of a pass adds events before the
//! pass's removes. Until then old and new events are both live, in files of their own, and a
//! merge may put them in one, which no `follow` ever removes: its newest epoch is above the floor.
//!
//! The rules:
//! - `publish`: the node's commit that follows a delete says the stream's floor in the table's
//!   log (a `txn` of its own). Off: the compactor knows of no delete.
//! - `drop_deleted`: what the compactor writes holds nothing under the floor it has read. Off:
//!   it writes deleted events again.
//! - `floor_check`: its commit goes only if the floor is the one it merged by, the versions it
//!   missed read. Off: a merge a delete overtook brings the events back.
//! - `min_tag`: a merged file says its oldest epoch as well as its newest. Off: a file that
//!   holds events of both sides of a floor is not told from one that does not.
//! - `repair`: a file of both sides of a floor is written again without what is under it. Off:
//!   the deleted events of a merge that landed before the floor stay for good.
//! - `refollow`: a node looks for files to remove at each pass, not once a delete. Off: a merge
//!   of deleted events that landed before its commit is never removed.
//! - `live_check`: a merge commits only while every file it took is live. Off: it lands beside
//!   another of the same files, or brings a removed one back.
//! - `create`: a commit is `PutMode::Create` of the next version. Off: it replaces another's.
//!
//! A node's own file may hold events of both sides too (exported before it learnt of the floor):
//! it says its oldest epoch as a merged one does, and is repaired as one that landed before.
//!
//! The nodes merge too (`inside`; `Exporter::compact`), in the pass that exports or in another
//! node's beside it: they know of a delete by its record, not by the table, and the same rules
//! hold, `publish` aside. `repair` is `Exporter::mixed`'s there as well.
//!
//! The compactor may crash with a commit in flight, which lands or not, and its next start (or a
//! second compactor) works beside it.
//!
//! Invariants. `Once`: no event in two live files. `NoLoss`: every event exported and not deleted
//! is in a live file. `NoResurrect`: no version after the one that says the floor holds an event
//! under it. `DeletesPropagate`: once neither the node nor the compactor has anything to do, no
//! live file holds a deleted event.
//!
//! Not modelled: a merged file put and never committed is an orphan, as a node's; a file purged
//! while the compactor reads it fails that merge alone. Retention is the node's `follow`, by a
//! merged file's newest event: an event merged with newer ones goes with them.

use crate::checker::{Case, CheckResult, Model, check_safety};

const N: u8 = 4;
/// The events under the delete's floor: `0..DEL`.
const DEL: u8 = 2;
const OLD: u8 = 0b0011;
const V: usize = 8;

fn bit(i: u8) -> u8 {
    1 << i
}

/// A commit of the compactor's: the version it goes at, its file and the versions it removes.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Fly {
    v: u8,
    file: u8,
    rem: u8,
}

/// What the compactor merges: the versions whose files it took, what it writes of them, whether
/// it knew the floor then.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Merge {
    from: u8,
    file: u8,
    floor: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct St {
    del: bool,
    // the table: each version's file (events) and the versions it removes; whether a merge wrote
    // it; the version that says the floor (V: none)
    nv: u8,
    files: [u8; V],
    rem: [u8; V],
    merged: u8,
    floor: u8,
    // the node: whether it knows of the delete, the versions it has read, the next event it
    // exports, and the commit it is at (whether it adds the event; the versions it removes)
    known: bool,
    ver: u8,
    rd: u8,
    commit: Option<(bool, u8, bool)>,
    // the compactor
    cver: u8,
    merge: Option<Merge>,
    fly: Option<Fly>,
    /// A crashed one's commit, still to land.
    zombie: Option<Fly>,
    crashed: bool,
}

#[allow(clippy::struct_excessive_bools)]
struct Compactor {
    goal: bool,
    /// Not a rule: a node merges, which knows what the nodes do.
    inside: bool,
    publish: bool,
    drop_deleted: bool,
    floor_check: bool,
    min_tag: bool,
    repair: bool,
    refollow: bool,
    live_check: bool,
    create: bool,
}

impl Compactor {
    const ALL: Self = Self {
        goal: false,
        inside: false,
        publish: true,
        drop_deleted: true,
        floor_check: true,
        min_tag: true,
        repair: true,
        refollow: true,
        live_check: true,
        create: true,
    };

    /// The versions below `at` whose file is live there.
    fn live(s: &St, at: u8) -> impl Iterator<Item = u8> {
        let gone = (0..at as usize).fold(0, |m, v| m | s.rem[v]);
        let files = s.files;
        (0..at).filter(move |&v| gone & bit(v) == 0 && files[v as usize] != 0)
    }

    /// What the node removes, by the versions it has read (`Exporter::follow`).
    fn due(&self, s: &St) -> u8 {
        if !s.known || (!self.refollow && s.floor != V as u8) {
            return 0;
        }
        Self::live(s, s.ver)
            .filter(|&v| s.files[v as usize] & !OLD == 0)
            .fold(0, |m, v| m | bit(v))
    }

    /// Whether who merges knows of the delete, the versions below `at` read.
    fn knows(&self, s: &St, at: u8) -> bool {
        match self.inside {
            true => s.known,
            false => s.floor < at,
        }
    }

    /// The files of both sides of the floor, by the versions below `at` and the files' tags.
    fn mixed(&self, s: &St, at: u8) -> impl Iterator<Item = u8> {
        let known = self.repair && self.min_tag && self.knows(s, at);
        let files = s.files;
        Self::live(s, at).filter(move |&v| {
            known && files[v as usize] & OLD != 0 && files[v as usize] & !OLD != 0
        })
    }

    fn merge(&self, s: &St, from: u8, out: &mut Vec<St>) {
        let floor = self.knows(s, s.cver);
        let mut file = (0..V as u8)
            .filter(|&v| from & bit(v) != 0)
            .fold(0, |m, v| m | s.files[v as usize]);
        if floor && self.drop_deleted {
            file &= !OLD;
        }
        out.push(St {
            merge: Some(Merge { from, file, floor }),
            ..*s
        });
    }

    fn land(&self, s: &St, f: Fly, mine: bool, out: &mut Vec<St>) {
        let mut ns = *s;
        if s.nv == f.v || !self.create {
            ns.files[f.v as usize] = f.file;
            ns.rem[f.v as usize] = f.rem;
            ns.merged |= bit(f.v);
            ns.nv = s.nv.max(f.v + 1);
            if mine {
                ns.cver = f.v + 1;
                ns.merge = None;
            }
        }
        out.push(ns);
    }
}

impl Model for Compactor {
    type State = St;

    fn init(&self) -> Vec<St> {
        vec![St {
            del: false,
            nv: 0,
            files: [0; V],
            rem: [0; V],
            merged: 0,
            floor: V as u8,
            known: false,
            ver: 0,
            rd: 0,
            commit: None,
            cver: 0,
            merge: None,
            fly: None,
            zombie: None,
            crashed: false,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        let full = s.nv as usize == V;
        // Delete, and the node learns of it
        if !s.del {
            out.push(St { del: true, ..*s });
        } else if !s.known {
            out.push(St { known: true, ..*s });
        }
        match s.commit {
            // A pass: an event to add, unless it is deleted, and the removes due, or (a commit in
            // the middle of the pass) the event alone
            None => {
                let there = s.rd < DEL || s.del;
                if s.rd < N && there && s.known && s.rd < DEL {
                    out.push(St { rd: s.rd + 1, ..*s });
                } else if s.rd < N && there {
                    out.push(St {
                        commit: Some((true, 0, false)),
                        ..*s
                    });
                }
                let due = self.due(s);
                let say = self.publish && s.known && s.floor as usize == V;
                if due != 0 || say {
                    out.push(St {
                        commit: Some((false, due, say)),
                        ..*s
                    });
                }
            }
            // Refused: the versions missed are read, and it goes at the next
            Some(_) if s.ver < s.nv => out.push(St { ver: s.nv, ..*s }),
            Some((add, due, say)) if !full => {
                let live = Self::live(s, s.nv).fold(0, |m, v| m | bit(v));
                let v = s.nv as usize;
                let mut ns = *s;
                ns.commit = None;
                // (the event read before the node learnt of its delete is not written)
                let add = add && !(s.known && s.rd < DEL);
                if add {
                    ns.files[v] = bit(s.rd);
                    ns.rd += 1;
                }
                ns.rem[v] = due & live;
                if add || ns.rem[v] != 0 || say {
                    if say {
                        ns.floor = s.nv;
                    }
                    ns.nv += 1;
                    ns.ver = ns.nv;
                }
                out.push(ns);
            }
            Some(_) => {}
        }
        // The compactor reads the versions it missed, and takes two files, or one to repair
        if s.merge.is_none() {
            if s.cver < s.nv {
                out.push(St { cver: s.nv, ..*s });
            }
            let live: Vec<u8> = Self::live(s, s.cver).collect();
            for (i, a) in live.iter().enumerate() {
                for b in &live[i + 1..] {
                    self.merge(s, bit(*a) | bit(*b), out);
                }
            }
            for v in self.mixed(s, s.cver) {
                self.merge(s, bit(v), out);
            }
        }
        if let (Some(m), None) = (s.merge, s.fly) {
            let live = Self::live(s, s.cver).fold(0, |l, v| l | bit(v));
            if self.live_check && m.from & !live != 0
                || self.floor_check && m.floor != self.knows(s, s.cver)
            {
                out.push(St { merge: None, ..*s });
            } else if (s.cver as usize) < V {
                let fly = Fly {
                    v: s.cver,
                    file: m.file,
                    rem: m.from,
                };
                out.push(St {
                    fly: Some(fly),
                    ..*s
                });
            }
        }
        if let Some(f) = s.fly {
            // (refused: the versions missed are read, then the checks again)
            let cver = if self.create { s.nv } else { s.cver };
            self.land(
                &St {
                    fly: None,
                    cver,
                    ..*s
                },
                f,
                true,
                out,
            );
        }
        if let Some(f) = s.zombie {
            self.land(&St { zombie: None, ..*s }, f, false, out);
        }
        if !s.crashed && (s.merge.is_some() || s.fly.is_some()) {
            out.push(St {
                merge: None,
                fly: None,
                zombie: s.fly,
                crashed: true,
                ..*s
            });
        }
    }

    fn check_inv(&self, s: &St, _has_next: bool) -> Result<(), &'static str> {
        let mut held = 0;
        for v in Self::live(s, s.nv) {
            let f = s.files[v as usize];
            if held & f != 0 {
                return Err("Once");
            }
            held |= f;
        }
        let want = (0..s.rd).fold(0, |m, k| m | bit(k));
        let deleted = if s.del { OLD } else { 0 };
        if want & !deleted & !held != 0 {
            return Err("NoLoss");
        }
        if (s.floor + 1..s.nv).any(|v| s.files[v as usize] & OLD != 0) {
            return Err("NoResurrect");
        }
        let node = s.known
            && s.commit.is_none()
            && self.due(s) == 0
            && (!self.publish || s.floor < V as u8);
        let compactor = s.merge.is_none()
            && s.fly.is_none()
            && s.zombie.is_none()
            && self.mixed(s, s.nv).next().is_none();
        let settled = node && compactor;
        if settled && held & OLD != 0 {
            return Err("DeletesPropagate");
        }
        if self.goal && settled && s.rd == N && s.merged != 0 && s.crashed {
            return Err("Reached");
        }
        Ok(())
    }
}

macro_rules! case {
    ($name:literal, $expect:expr, $f:expr) => {
        Case {
            name: concat!("export_compactor/", $name),
            spec: "ExportCompactor",
            source_file: file!(),
            expect: $expect,
            nightly: false,
            run: || off($f),
        }
    };
}

fn off(f: fn(&mut Compactor)) -> CheckResult {
    let mut m = Compactor::ALL;
    f(&mut m);
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    vec![
        case!("MC_compactor", None, |_| {}),
        case!("MC_compactor_reaches_the_end", Some("Reached"), |m| m
            .goal =
            true),
        case!(
            "MC_compactor_no_floor_said",
            Some("DeletesPropagate"),
            |m| m.publish = false
        ),
        case!("MC_compactor_keeps_deleted", Some("NoResurrect"), |m| m
            .drop_deleted =
            false),
        case!("MC_compactor_no_floor_check", Some("NoResurrect"), |m| m
            .floor_check =
            false),
        case!("MC_compactor_no_min_tag", Some("DeletesPropagate"), |m| m
            .min_tag =
            false),
        case!("MC_compactor_no_repair", Some("DeletesPropagate"), |m| m
            .repair =
            false),
        case!(
            "MC_compactor_followed_once",
            Some("DeletesPropagate"),
            |m| m.refollow = false
        ),
        case!("MC_compactor_no_live_check", Some("Once"), |m| m
            .live_check =
            false),
        case!("MC_compactor_overwrite", Some("NoLoss"), |m| m.create =
            false),
        case!("MC_node_merges", None, |m| m.inside = true),
        case!("MC_node_merges_keeps_deleted", Some("NoResurrect"), |m| {
            (m.inside, m.drop_deleted) = (true, false)
        }),
        case!("MC_node_merges_no_floor_check", Some("NoResurrect"), |m| {
            (m.inside, m.floor_check) = (true, false)
        }),
        case!("MC_node_merges_no_min_tag", Some("DeletesPropagate"), |m| {
            (m.inside, m.min_tag) = (true, false)
        }),
        case!("MC_node_merges_no_repair", Some("DeletesPropagate"), |m| {
            (m.inside, m.repair) = (true, false)
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: each rule is needed and the design holds, with the states each case reaches: a step
    /// that changes what the model explores changes a count, though no verdict.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        let got: Vec<_> = (cases().into_iter())
            .map(|c| {
                let r = (c.run)();
                assert_eq!(r.violated, c.expect, "{} ({} states)", c.name, r.distinct);
                (c.name, r.distinct)
            })
            .collect();
        let want = vec![
            ("export_compactor/MC_compactor", 38435),
            ("export_compactor/MC_compactor_reaches_the_end", 1837),
            ("export_compactor/MC_compactor_no_floor_said", 1170),
            ("export_compactor/MC_compactor_keeps_deleted", 5900),
            ("export_compactor/MC_compactor_no_floor_check", 12670),
            ("export_compactor/MC_compactor_no_min_tag", 1284),
            ("export_compactor/MC_compactor_no_repair", 1284),
            ("export_compactor/MC_compactor_followed_once", 1008),
            ("export_compactor/MC_compactor_no_live_check", 1841),
            ("export_compactor/MC_compactor_overwrite", 486),
            ("export_compactor/MC_node_merges", 161562),
            ("export_compactor/MC_node_merges_keeps_deleted", 8844),
            ("export_compactor/MC_node_merges_no_floor_check", 32963),
            ("export_compactor/MC_node_merges_no_min_tag", 4130),
            ("export_compactor/MC_node_merges_no_repair", 4130),
        ];
        assert_eq!(got, want);
    }
}
