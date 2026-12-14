//! Batch identity: a writer's retry is matched by `(stream, writer, epoch, first_seq)`
//! and a checksum of the batch, its identity. A byte-identical retry is a duplicate; any other
//! batch under the same id is a conflict.
//!
//! Actions: `Send` (a writer sends one of its contents under the one id: `Store::reserve_as`
//! compares the identity it parses, `Batch::parse`, with the one the store holds, `Entry::crc`),
//! `Rewrite` (dedup drops an event of the stored batch: `Batch::without`), `Upgrade` (the node
//! restarts on the release that reads identities 64 bits wide: what it stored reads from its
//! record, `record::decode`, as it was stored).
//!
//! Contents: `A` and `B` differ, and their 32-bit CRCs are equal (a CRC is forged in four bytes:
//! `proto::tests::forge`); `Z` is a batch whose own identity is 0, the header's word for "my
//! own" (1 in 2^64). Each is sent in the new format (64-bit identity) or, before `Upgrade`, the
//! old one (its CRC).
//!
//! Invariants:
//! - `DifferentIsConflict`: a batch whose bytes differ from what the store took under the id is
//!   never answered `Duplicate`, unless both are of the old format, whose identity is its CRC
//!   still (spec/README.md, Not verified).
//! - `RetryIsDuplicate`: the batch the store took, sent again, is never answered `Conflict`.
//!
//! Its rules, a switch each:
//! - `wide`: a new-format batch's own identity is 64 bits (`Batch::parse`: `xxh3_64` of its
//!   body). Off: its CRC, and `A` passes for `B` (`DifferentIsConflict`).
//! - `keep`: a rewrite carries the original's identity (`Batch::without`, the header's `ident`).
//!   Off: it is named by its own bytes, and a retry of the original is a conflict
//!   (`RetryIsDuplicate`).
//! - `whole`: a batch whose own identity is 0 is kept whole (`Batch::without`): its rewrite's
//!   header would say 0, "my own", and name it by the rewrite's bytes. Off: `RetryIsDuplicate`.
//! - `legacy`: an old-format batch keeps its old identity, its CRC widened, and so does the
//!   record that stored it (`record::decode` of format 2, `Batch::parse` of PCB2/PCZ2/PCZ3).
//!   Off: the new release names an old-format batch by its 64-bit hash, the record that stored
//!   it still says its CRC, and a retry across the upgrade is a conflict (`RetryIsDuplicate`).
//!
//! Abstracted: one id, one node (replicas compare the same identity: `Ack::confirms`), a
//! checksum as a function of a content's name.

use crate::checker::{Case, CheckResult, Model, check_safety};

const A: u8 = 0;
const B: u8 = 1;
const Z: u8 = 2;
/// A rewrite of `c` (an event dropped): other bytes.
const fn rewrite(c: u8) -> u8 {
    c + 3
}

/// What the store holds under the id: the content it took (sent), the bytes it holds now
/// (rewritten), the identity it compares with.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Held {
    sent: (u8, bool),
    bytes: u8,
    ident: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    held: Option<Held>,
    upgraded: bool,
    sends: u8,
    /// The last answer: 0 none, 1 stored, 2 duplicate, 3 conflict; and of which content.
    answer: (u8, (u8, bool)),
}

struct Identity {
    wide: bool,
    keep: bool,
    whole: bool,
    legacy: bool,
}

const SENDS: u8 = 3;

impl Identity {
    /// A content's CRC: `A` and `B` forged to one.
    fn crc(c: u8) -> u64 {
        match c {
            A | B => 7,
            c => 100 + c as u64,
        }
    }

    /// A content's own 64-bit hash: `Z`'s is 0.
    fn hash(c: u8) -> u64 {
        match c {
            Z => 0,
            c => 1000 + c as u64,
        }
    }

    /// The identity a node of release `upgraded` parses for bytes `c` in format `new`, with
    /// header `field` (0: its own).
    fn parse(&self, c: u8, new: bool, field: u64, upgraded: bool) -> u64 {
        if field != 0 {
            return field;
        }
        // (an old release reads only the old format)
        let wide = upgraded && (new || !self.legacy);
        match wide && self.wide {
            true => Self::hash(c),
            false => Self::crc(c),
        }
    }
}

impl Model for Identity {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            held: None,
            upgraded: false,
            sends: 0,
            answer: (0, (A, false)),
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.sends < SENDS {
            for c in [A, B, Z] {
                for new in [false, true] {
                    // (the new format only from the new release's writers)
                    if new && !s.upgraded {
                        continue;
                    }
                    let mut ns = *s;
                    ns.sends += 1;
                    let ident = self.parse(c, new, 0, s.upgraded);
                    match s.held {
                        None => {
                            ns.held = Some(Held {
                                sent: (c, new),
                                bytes: c,
                                ident,
                            });
                            ns.answer = (1, (c, new));
                        }
                        Some(h) if h.ident == ident => ns.answer = (2, (c, new)),
                        Some(_) => ns.answer = (3, (c, new)),
                    }
                    out.push(ns);
                }
            }
        }
        // Rewrite: `Batch::without`, once
        if let Some(h) = s.held
            && h.bytes == h.sent.0
        {
            let (c, new) = h.sent;
            let field = self.parse(c, new, 0, s.upgraded);
            if !(self.whole && field == 0) {
                let mut ns = *s;
                let r = rewrite(c);
                // the rewrite's header carries the identity (0 says "my own")
                let carried = if self.keep { field } else { 0 };
                ns.held = Some(Held {
                    bytes: r,
                    ident: self.parse(r, new, carried, s.upgraded),
                    ..h
                });
                out.push(ns);
            }
        }
        // Upgrade: a record says the identity it stored (`record::decode`), whatever the
        // release that reads it
        if !s.upgraded {
            let mut ns = *s;
            ns.upgraded = true;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        let Some(h) = s.held else { return Ok(()) };
        let (answer, sent) = s.answer;
        // (a content in the other format is other bytes)
        let same = sent == h.sent;
        // (two batches of the old format keep its 32 bits: `legacy`)
        if answer == 2 && !same && (sent.1 || h.sent.1) {
            return Err("DifferentIsConflict");
        }
        if answer == 3 && same {
            return Err("RetryIsDuplicate");
        }
        Ok(())
    }
}

fn run(wide: bool, keep: bool, whole: bool, legacy: bool) -> CheckResult {
    check_safety(&Identity {
        wide,
        keep,
        whole,
        legacy,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "Identity",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("identity/MC_identity", None, || run(true, true, true, true)),
        // an earlier change: a 32-bit CRC, and a retry of other bytes with the same CRC a duplicate
        case(
            "identity/MC_identity_narrow",
            Some("DifferentIsConflict"),
            || run(false, true, true, true),
        ),
        case(
            "identity/MC_identity_renamed",
            Some("RetryIsDuplicate"),
            || run(true, false, true, true),
        ),
        case(
            "identity/MC_identity_zero",
            Some("RetryIsDuplicate"),
            || run(true, true, false, true),
        ),
        case(
            "identity/MC_identity_rehashed",
            Some("RetryIsDuplicate"),
            || run(true, true, true, false),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases().into_iter().filter(|c| !c.nightly) {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            // the design's state graph, pinned: a model's step changed changes it
            if c.name == "identity/MC_identity" {
                assert_eq!(r.distinct, 187, "{}", c.name);
            }
        }
    }
}
