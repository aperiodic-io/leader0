//! What a directory store (`crates/object/src/file.rs`) answers for is on disk: a node drops its
//! batches on a PUT's answer, and on a read that shows the object after a PUT that failed.
//!
//! One create-only PUT of one name, and reads of it, over a filesystem that loses what a failed
//! directory fsync covered: the name stays visible, and a later fsync succeeds without it.
//!
//! Actions: `Link` (`put_file`: the name is in its directory), `Fsync` by the PUT or a read
//! (`sync_dir`: it succeeds, fails, or the directory cannot be opened), `Note` (its failure is
//! noted), `Other` (another change in the directory, whose fsync may fail), `Read` (a GET or a list sees the name, `settle`), `Restart` (the process dies: what
//! it noted is gone).
//!
//! Invariant `AnsweredIsStored`: a name answered for is there and on disk.
//!
//! Its rules, a switch each:
//! - `settle`: a read syncs the directory before it answers. Off: it answers for a name whose
//!   PUT has not synced yet.
//! - `refuse`: a directory whose fsync failed is refused from then on (`refused`). Off: a
//!   second fsync succeeds, and a read answers for a name that is not on disk.
//! - `locked`: an fsync and the note of its failure are one step (`Synced::syncing`). Off: a
//!   read's fsync between the two succeeds.
//! - `take_back`: a create-only name whose directory's fsync failed is unlinked. Off: after a
//!   restart a read syncs the directory, successfully, and answers for it.
//! - `hold`: the PUT holds the directory's lock from before its name is there, so no read syncs
//!   it in between. Off: a read answers, then another change makes the PUT's fsync fail, and it
//!   unlinks a name that was answered for.
//!
//! - `again`: a PUT that holds the directory looks once more whether it is refused before it
//!   places its name. Off: it renames into a directory refused since it began
//!   (`NothingPlacedInRefused`).
//! - `process`: what failed, and each directory's lock, are the process's: a second store opened
//!   on the directory goes by them. Off: it syncs the directory again, successfully, and answers.
//! - `keep`: a name whose directory could not be opened stays (`is_not_synced`). Off: it is
//!   unlinked, though a read that had opened it may sync the directory and answer for it.
//!
//! Not modelled: a restart after a failed fsync whose name was not taken back (a read's, an
//! overwrite's, a process that died before the unlink): what a filesystem keeps of that name is
//! its own affair. Nor the entries of the directories above (`make_dirs`).

use crate::checker::{Case, CheckResult, Model, check_safety};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Step {
    Start,
    /// The name is linked (the PUT), or was seen (a read).
    Sees,
    /// Its fsync failed, and that is not noted yet.
    Failed,
    Done,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    there: bool,
    /// The name is in the page cache and no fsync has covered it.
    dirty: bool,
    durable: bool,
    refused: bool,
    put: Step,
    read: Step,
    restarted: bool,
    answered: bool,
    /// A read's fsync failed: the name is not the read's to take back.
    read_failed: bool,
    /// Another change in the directory: none yet, unsynced, or gone by.
    other: Other,
    /// A read by a second store opened on the same directory.
    second: Step,
    /// The PUT placed its name in a directory already refused: over an object there, one on
    /// disk would be gone.
    placed_refused: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Other {
    Not,
    Unsynced,
    Past,
}

struct FileStore {
    settle: bool,
    refuse: bool,
    locked: bool,
    take_back: bool,
    hold: bool,
    keep: bool,
    process: bool,
    again: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum Who {
    Put,
    Read,
    Second,
}

impl FileStore {
    fn at(s: &mut State, who: Who) -> &mut Step {
        match who {
            Who::Put => &mut s.put,
            Who::Read => &mut s.read,
            Who::Second => &mut s.second,
        }
    }

    /// Whether `who` goes by the failed syncs and the locks of the PUT's store.
    fn shares(&self, who: Who) -> bool {
        who != Who::Second || self.process
    }

    /// The failure is noted, and the PUT takes its name back.
    fn note(&self, s: &mut State, who: Who) {
        s.refused |= self.refuse && self.shares(who);
        if who == Who::Put && self.take_back {
            s.there = false;
        }
        *Self::at(s, who) = Step::Done;
    }

    fn fsync(&self, s: &State, who: Who, out: &mut Vec<State>) {
        // (the lock is held until the failure is noted)
        let failing = [
            (Who::Put, s.put),
            (Who::Read, s.read),
            (Who::Second, s.second),
        ]
        .into_iter()
        .any(|(w, at)| w != who && self.shares(w) && at == Step::Failed);
        if self.locked && self.shares(who) && failing {
            return;
        }
        // (and by the PUT from before its name is there)
        if self.hold && who != Who::Put && self.shares(who) && s.put == Step::Sees {
            return;
        }
        if s.refused && self.shares(who) {
            let mut ns = *s;
            self.note(&mut ns, who);
            out.push(ns);
            return;
        }
        // it succeeds
        let mut ns = *s;
        if ns.other == Other::Unsynced {
            ns.other = Other::Past;
        }
        ns.durable |= ns.dirty;
        ns.dirty = false;
        ns.answered = true;
        *Self::at(&mut ns, who) = Step::Done;
        out.push(ns);
        // it fails: only what it had to write is lost
        if s.dirty || s.other == Other::Unsynced {
            let mut ns = *s;
            ns.dirty = false;
            if ns.other == Other::Unsynced {
                ns.other = Other::Past;
            }
            *Self::at(&mut ns, who) = Step::Failed;
            ns.read_failed |= who != Who::Put;
            out.push(ns);
        }
        // the directory cannot be opened: nothing was tried
        let mut ns = *s;
        *Self::at(&mut ns, who) = Step::Done;
        if who == Who::Put && !self.keep {
            ns.there = false;
        }
        out.push(ns);
    }
}

impl Model for FileStore {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            there: false,
            dirty: false,
            durable: false,
            refused: false,
            put: Step::Start,
            read: Step::Start,
            restarted: false,
            answered: false,
            read_failed: false,
            other: Other::Not,
            second: Step::Start,
            placed_refused: false,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        match s.put {
            Step::Start if self.again && s.refused => {
                let mut ns = *s;
                ns.put = Step::Done;
                out.push(ns);
            }
            Step::Start => {
                let mut ns = *s;
                (ns.there, ns.dirty, ns.put) = (true, true, Step::Sees);
                ns.placed_refused = s.refused;
                out.push(ns);
            }
            Step::Sees => self.fsync(s, Who::Put, out),
            Step::Failed => {
                let mut ns = *s;
                self.note(&mut ns, Who::Put);
                out.push(ns);
            }
            Step::Done => {}
        }
        for (who, at) in [(Who::Read, s.read), (Who::Second, s.second)] {
            match at {
                Step::Start if s.there => {
                    let mut ns = *s;
                    if s.refused && self.shares(who) {
                        *Self::at(&mut ns, who) = Step::Done;
                    } else if self.settle {
                        *Self::at(&mut ns, who) = Step::Sees;
                    } else {
                        (*Self::at(&mut ns, who), ns.answered) = (Step::Done, true);
                    }
                    out.push(ns);
                }
                Step::Sees => self.fsync(s, who, out),
                Step::Failed => {
                    let mut ns = *s;
                    self.note(&mut ns, who);
                    out.push(ns);
                }
                _ => {}
            }
        }
        if s.other == Other::Not {
            let mut ns = *s;
            ns.other = Other::Unsynced;
            out.push(ns);
        }
        // another PUT's sync of the directory fails, unless this one holds it
        if s.other == Other::Unsynced && !(self.hold && s.put == Step::Sees) {
            let mut ns = *s;
            (ns.other, ns.dirty) = (Other::Past, false);
            ns.refused |= self.refuse;
            // (a name it covered is no one's to take back: see Not modelled)
            ns.read_failed |= s.dirty;
            out.push(ns);
        }
        // the process dies: a new one reads what the filesystem still shows
        if !s.restarted && !s.read_failed && s.put != Step::Failed {
            let mut ns = *s;
            (ns.restarted, ns.refused, ns.put) = (true, false, Step::Done);
            (ns.read, ns.second) = (Step::Start, Step::Start);
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.placed_refused {
            return Err("NothingPlacedInRefused");
        }
        match s.answered && !(s.there && s.durable) {
            true => Err("AnsweredIsStored"),
            false => Ok(()),
        }
    }
}

fn run(rules: [bool; 8]) -> CheckResult {
    let [
        settle,
        refuse,
        locked,
        take_back,
        hold,
        keep,
        process,
        again,
    ] = rules;
    check_safety(&FileStore {
        settle,
        refuse,
        locked,
        take_back,
        hold,
        keep,
        process,
        again,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "FileStore",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    let lost = Some("AnsweredIsStored");
    vec![
        case("file_store/MC_file_store", None, || run([true; 8])),
        case("file_store/MC_file_store_unsettled_read", lost, || {
            run([false, true, true, true, true, true, true, true])
        }),
        case("file_store/MC_file_store_synced_again", lost, || {
            run([true, false, true, true, true, true, true, true])
        }),
        case("file_store/MC_file_store_unlocked", lost, || {
            run([true, true, false, true, true, true, true, true])
        }),
        case("file_store/MC_file_store_left", lost, || {
            run([true, true, true, false, true, true, true, true])
        }),
        case("file_store/MC_file_store_read_between", lost, || {
            run([true, true, true, true, false, true, true, true])
        }),
        case("file_store/MC_file_store_unopened_taken", lost, || {
            run([true, true, true, true, true, false, true, true])
        }),
        case("file_store/MC_file_store_store_of_its_own", lost, || {
            run([true, true, true, true, true, true, false, true])
        }),
        case(
            "file_store/MC_file_store_placed_after_refused",
            Some("NothingPlacedInRefused"),
            || run([true, true, true, true, true, true, true, false]),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: a read that cannot open the directory tried no sync and put nothing there: only a
    /// PUT has a name of its own to take back.
    #[test]
    fn only_a_put_takes_its_name_back() {
        let m = FileStore {
            settle: true,
            refuse: true,
            locked: true,
            take_back: true,
            hold: true,
            keep: false,
            process: true,
            again: true,
        };
        let mut s = m.init()[0];
        (s.there, s.dirty) = (true, true);
        for (who, stays) in [(Who::Put, false), (Who::Read, true)] {
            let mut out = Vec::new();
            m.fsync(&s, who, &mut out);
            let unopened = out.last().unwrap();
            assert_eq!(unopened.there, stays);
        }
    }

    /// Why: the rule is about a second store alone: the PUT's store goes by its own failed
    /// syncs with the rule or without, and a store of its own by neither.
    #[test]
    fn only_a_second_store_may_be_one_of_its_own() {
        let m = FileStore {
            settle: true,
            refuse: true,
            locked: true,
            take_back: true,
            hold: true,
            keep: true,
            process: false,
            again: true,
        };
        for (who, refused) in [(Who::Put, true), (Who::Read, true), (Who::Second, false)] {
            let mut s = m.init()[0];
            m.note(&mut s, who);
            assert_eq!(s.refused, refused);
        }
    }

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases().into_iter().filter(|c| !c.nightly) {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            // the design's state graph, pinned: a model's step changed changes it
            if c.name == "file_store/MC_file_store" {
                assert_eq!(r.distinct, 279, "{}", c.name);
            }
        }
    }
}
