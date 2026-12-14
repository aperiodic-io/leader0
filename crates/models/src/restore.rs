//! A Community node restored from its backup file (the design notes, B2; modelled before
//! it is built): the operator runs `restore` into an empty node, the process may be killed at
//! any step, and runs it again or starts the node. The code is `leader0_node::backup`, each
//! action naming what it is there; `backup::props` takes these steps against the real node.
//!
//! The backup is `CHUNKS` chunks, one of which may be damaged. A chunk taken is on the node's
//! disk once taken (`LocalNode::take`: ack means durable, and a Community node has no write
//! caching).
//! - `Run(f)` (`backup::restore`'s start, and the binary's `restore`): the operator starts a
//!   restore of one of two backup files; refused into a node that holds anything, unless the
//!   node is marked, and into a marked node unless the marker names that file.
//! - `Verify` (`backup::verify`): every chunk is read and checked before the node is written.
//! - `Mark` (`backup::restore`, `RESTORING`): the marker is durable in the data directory.
//! - `Take` (`backup::restore`, `LocalNode::take` of a chunk's batches): the next chunk; a
//!   damaged one ends the run with an error.
//! - `Finish` (`backup::restore`: `LocalNode::checkpoint`, then the marker removed).
//! - `Crash`: the process is killed; what was taken stays.
//! - `Serve` (`LocalNode::start`) and `ServeEnterprise` (leader0-cluster's `Node::open_with`,
//!   through `LocalNode::open_with`): the node is started and serves what it holds.
//!
//! Invariants: `OneBackup` (the node never holds chunks of two backup files), `NoPartialServe` (the node never serves some of the backup's chunks and not the
//! others), `EmptyOnDamage` (a damaged backup writes nothing), `Finishes` (every end is the node
//! serving: never one that neither serves nor restores).
//!
//! Its rules, a switch each:
//! - `verify`: every chunk is checked before the node is written.
//! - `mark`: the marker is durable before the first chunk is taken.
//! - `unmark_last`: the marker goes only once every chunk is taken.
//! - `refuse`: a marked node does not serve; `refuse_enterprise`: nor does the Enterprise node
//!   of the same directory.
//! - `resume`: a restore runs again into a marked node (it holds part of the backup: a chunk
//!   taken again is a byte-identical duplicate).
//! - `named`: the marker names its backup file, and a restore of another into the marked node
//!   is refused.
//! - `digest`: the name is a digest of the whole file (`backup::Verified::digest`). Off, it is
//!   what the marker held before, the file's length and a CRC-32C of its sealed index, which is
//!   the same for every index (a CRC over a message and its own CRC): two files of one length
//!   share a name.
//!
//! What the model says: each rule is needed. `verify` off fails `EmptyOnDamage`; `mark`,
//! `unmark_last`, `refuse` and `refuse_enterprise` off each fail `NoPartialServe`; `resume`
//! off fails `Finishes` (a killed restore leaves a node that neither serves nor restores);
//! `named` off fails `OneBackup` (found in review of an earlier change: a restore killed and run again
//! with another file); `digest` off fails `OneBackup` (audit 2026-12-10: the files are of one
//! length, and a restore killed and run again with the other took both).

use crate::checker::{Case, CheckResult, Model, check_safety};

const CHUNKS: u8 = 3;
const ALL: u8 = (1 << CHUNKS) - 1;
/// Backup files the operator has: two, of other contents (another node's, another day's), and
/// of one length (what the length names cannot tell them apart).
const FILES: u8 = 2;
const LENGTH: u8 = 0;
const CRASHES: u8 = 2;
/// Runs of the operator's at most: one after each crash, and one more.
const RUNS: u8 = CRASHES + 2;
const NONE: u8 = u8::MAX;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// The damaged chunk of file 0, or NONE.
    damaged: u8,
    /// Chunks on the node's disk (a bit each), the files they came from (a bit each), and
    /// the marker: the file it names (any file, `named` off), or NONE.
    taken: u8,
    taken_from: u8,
    marker: u8,
    /// A restore runs: of which file, whether it verified, and the chunk it takes next.
    running: bool,
    file: u8,
    verified: bool,
    next: u8,
    runs: u8,
    crashes: u8,
    served: bool,
    partial_served: bool,
    damage_written: bool,
}

struct Restore {
    verify: bool,
    mark: bool,
    unmark_last: bool,
    refuse: bool,
    /// The Enterprise node refuses a marked directory too (`LocalNode::open_with`).
    refuse_enterprise: bool,
    resume: bool,
    /// The marker names its file, and a restore of another is refused.
    named: bool,
    /// The name is the file's digest; off, its length (`LENGTH` for each file).
    digest: bool,
}

impl Restore {
    /// What the marker holds for file `f` (`backup::marker`).
    fn name(&self, f: u8) -> u8 {
        if self.digest { f } else { LENGTH }
    }
}

impl Model for Restore {
    type State = State;

    fn init(&self) -> Vec<State> {
        (0..CHUNKS)
            .chain([NONE])
            .map(|damaged| State {
                damaged,
                taken: 0,
                taken_from: 0,
                marker: NONE,
                running: false,
                file: 0,
                verified: false,
                next: 0,
                runs: 0,
                crashes: 0,
                served: false,
                partial_served: false,
                damage_written: false,
            })
            .collect()
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.served {
            return;
        }
        let marked = s.marker != NONE;
        if !s.running {
            // Run(f)
            for f in 0..FILES {
                // (a marked node is the run's that marked it, empty or not: `backup::restore`)
                let allowed = match marked {
                    true => self.resume && (!self.named || s.marker == self.name(f)),
                    false => s.taken == 0,
                };
                if s.runs < RUNS && allowed {
                    let mut n = *s;
                    (n.running, n.file, n.verified) = (true, f, !self.verify);
                    (n.next, n.runs) = (0, s.runs + 1);
                    out.push(n);
                }
            }
            // Serve (the Community node), ServeEnterprise
            for refuse in [self.refuse, self.refuse_enterprise] {
                if !(refuse && marked) {
                    let mut n = *s;
                    n.served = true;
                    n.partial_served = (s.taken != 0 && s.taken != ALL) || s.taken_from == 0b11;
                    out.push(n);
                }
            }
            return;
        }
        let damaged = if s.file == 0 { s.damaged } else { NONE };
        // Crash
        if s.crashes < CRASHES {
            let mut n = *s;
            (n.running, n.crashes) = (false, s.crashes + 1);
            out.push(n);
        }
        // Verify: a damaged chunk ends the run before anything is written
        if !s.verified {
            let mut n = *s;
            // (a run refused here wrote nothing: it is not one of the runs the bound counts)
            match damaged == NONE {
                true => n.verified = true,
                false => (n.running, n.runs) = (false, s.runs - 1),
            }
            out.push(n);
            return;
        }
        // Mark (named: with the run's file; a marked node keeps the file it names)
        if self.mark && !marked && s.next == 0 {
            let mut n = *s;
            n.marker = self.name(s.file);
            out.push(n);
            return;
        }
        // Take
        if s.next < CHUNKS {
            let mut n = *s;
            if s.next == damaged {
                n.running = false;
            } else {
                n.taken |= 1 << s.next;
                n.taken_from |= 1 << s.file;
                n.next += 1;
            }
            n.damage_written = s.file == 0 && s.damaged != NONE && n.taken != 0;
            out.push(n);
        }
        // Finish (unmark_last off: the marker may go at any step of the run)
        if marked && (s.next == CHUNKS || !self.unmark_last) {
            let mut n = *s;
            n.marker = NONE;
            n.running = s.next < CHUNKS;
            out.push(n);
        } else if s.next == CHUNKS {
            let mut n = *s;
            n.running = false;
            out.push(n);
        }
    }

    fn check_inv(&self, s: &State, has_next: bool) -> Result<(), &'static str> {
        if s.taken_from == 0b11 {
            return Err("OneBackup");
        }
        if s.partial_served {
            return Err("NoPartialServe");
        }
        if s.damage_written {
            return Err("EmptyOnDamage");
        }
        if !has_next && !s.served {
            return Err("Finishes");
        }
        Ok(())
    }
}

/// The rules, all on but those `off` names.
fn run(off: &[&str]) -> CheckResult {
    let on = |r: &str| !off.contains(&r);
    check_safety(&Restore {
        verify: on("verify"),
        mark: on("mark"),
        unmark_last: on("unmark_last"),
        refuse: on("refuse"),
        refuse_enterprise: on("refuse_enterprise"),
        resume: on("resume"),
        named: on("named"),
        digest: on("digest"),
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "Restore",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("restore/MC_restore", None, || run(&[])),
        // a damaged chunk met after the first was taken: the node holds part of the backup
        case(
            "restore/MC_restore_no_verify",
            Some("EmptyOnDamage"),
            || run(&["verify"]),
        ),
        // killed after a chunk and before the marker: the node serves that chunk alone
        case("restore/MC_restore_no_mark", Some("NoPartialServe"), || {
            run(&["mark"])
        }),
        // the marker gone before the last chunk, then killed: the rest never comes
        case(
            "restore/MC_restore_unmark_early",
            Some("NoPartialServe"),
            || run(&["unmark_last"]),
        ),
        // killed in the middle, then started: a marked node serves what it holds
        case(
            "restore/MC_restore_no_refuse",
            Some("NoPartialServe"),
            || run(&["refuse"]),
        ),
        // killed in the middle, then the same directory started by the Enterprise node
        case(
            "restore/MC_restore_no_refuse_enterprise",
            Some("NoPartialServe"),
            || run(&["refuse_enterprise"]),
        ),
        // killed in the middle: the node is not empty, and refuses to serve
        case("restore/MC_restore_no_resume", Some("Finishes"), || {
            run(&["resume"])
        }),
        // killed in the middle of one file, run again with the other: the node holds both
        case("restore/MC_restore_unnamed", Some("OneBackup"), || {
            run(&["named"])
        }),
        // the marker as it was before the audit of 2026-12-10, the file's length (and a
        // checksum of its index the same for every index): killed in the middle of one file,
        // run again with the other of the same length, the node holds both
        case(
            "restore/MC_restore_named_by_length",
            Some("OneBackup"),
            || run(&["digest"]),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: the design holds with every rule on, and each config that turns a rule off (or
    /// keeps a bug's counterexample: `MC_restore_named_by_length`) fails what it says.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases() {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }
}
