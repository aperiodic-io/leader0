//! ExportIceberg: the commit protocol of the Iceberg export (`ExportFormat::Iceberg`,
//! `crates/export/src/export/iceberg.rs`). Modelled before it is trusted, as AGENTS.md asks: each
//! rule of the design has a switch, and a config that turns it off must fail.
//!
//! One log of `N` events, an Iceberg table that is its metadata versions `v0..v<nv-1>`
//! (`metadata/v<N>.metadata.json`, each one snapshot: the data file it adds and the log's
//! watermark in its summary), and `metadata/version-hint.text`, which readers (DuckDB's
//! `iceberg_scan`) follow. Two exporters, the second standing for an old owner whose commit is
//! still in flight after the lease moved, so the table is safe with no lease at all. Either
//! may crash at any step (what it read and staged goes, an orphan data file stays), and a
//! commit may land with its answer lost (the exporter then still holds the version it read).
//!
//! The rules, and the code each is (`iceberg_commit_files`, `iceberg_load`,
//! `iceberg_version_hint`):
//! - `create`: the next metadata version is `PutMode::Create`. Off: one writer's version
//!   replaces another's and the watermark goes down.
//! - `atomic`: a snapshot adds its file and moves the watermark at once (`leader0.watermarks`
//!   in its summary). Off: the file lands in one version and the watermark in the next, and a
//!   crash between reads the events again into a second file.
//! - `wm_check`: a commit refused reloads the table, and goes on only if the watermark of the
//!   log it read is what it read (`initial`); else it is read again. Off: an old owner commits
//!   its events twice, as does an exporter whose own commit landed with the answer lost.
//! - `hint_raise`: the hint is written only when it is below the version (`iceberg_version_hint`
//!   reads it first). Off: a slow writer lowers it.
//! - `hint_cas`: the write is conditional on what it read (`PutMode::Update` with the ETag).
//!   Off: another writer's raise between the read and the write is overwritten by a lower one.
//! - `heal`: a load puts the hint at the version it loaded (`iceberg_load`'s caller,
//!   `iceberg_ensure_table`/`pass_inner_iceberg`). Off: a crash between a version and its hint
//!   leaves readers on the older snapshot until the next commit, however long that is.
//! - `compact_check` (review of this change): a compaction (`merge_iceberg`, which moves no
//!   watermark) refused reloads the table and goes on only if the watermark of every log the
//!   pass read is what it read, as a commit does; else it is read again. Off: it adopts a table
//!   another node moved the log in, the next commit's check compares against that, and the
//!   events the pass read go in twice.
//!
//! The hint is a reader's convenience and the table is its newest version: a node loads by
//! listing `metadata/`, never by the hint, so a lagging hint costs a reader staleness and
//! never a lost or duplicated event.
//!
//! Invariants. `Once`: no event in two versions' files. `NoLoss`: every event below the newest
//! version's watermark is in a file. `Monotone`: the watermark never goes down from one version
//! to the next. `HintValid`: the hint names a version that exists. `HintMonotone`: the hint is
//! never lower than it was. `HintFresh`: at the end (nothing left to do) the hint is the
//! newest version.

use crate::checker::{Case, CheckResult, Model, check_safety};

const N: u8 = 2;
const V: usize = 5;
const NONE: u8 = u8::MAX;
const CRASHES: u8 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Ice {
    /// Events durable in the log.
    end: u8,
    /// Versions in the table, and each one's file (events as a set) and watermark.
    nv: u8,
    file: [u8; V],
    wm: [u8; V],
    /// The hint plus one (0: no file), and the highest it was.
    hint: u8,
    hint_hi: u8,
    crashes: u8,
    ex: [Exp; 2],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Exp {
    loaded: bool,
    /// The newest version it knows, the watermark it read at (`initial`), what it has read.
    ver: u8,
    mark: u8,
    rd: u8,
    /// Events read and staged in a data file.
    buf: u8,
    /// A watermark version still to commit (`atomic` off).
    half: bool,
    /// A hint write still to make: the version plus one it wants, and what it read of the hint
    /// (NONE: not read yet).
    want: u8,
    seen: u8,
}

const IDLE: Exp = Exp {
    loaded: false,
    ver: 0,
    mark: 0,
    rd: 0,
    buf: 0,
    half: false,
    want: 0,
    seen: NONE,
};

struct ExportIceberg {
    create: bool,
    atomic: bool,
    wm_check: bool,
    hint_raise: bool,
    hint_cas: bool,
    heal: bool,
    compact_check: bool,
}

impl ExportIceberg {
    const ALL: Self = Self {
        create: true,
        atomic: true,
        wm_check: true,
        hint_raise: true,
        hint_cas: true,
        heal: true,
        compact_check: true,
    };

    /// A crash, or a failed pass: what it read and staged goes (`Exporter::pass`'s reset).
    fn forget(e: &mut Exp) {
        *e = IDLE;
    }

    /// A version landed at `at` with `file` and `wm`: the table's newest, and its write.
    fn put(&self, s: &mut Ice, at: usize, file: u8, wm: u8) {
        s.file[at] = file;
        s.wm[at] = wm;
        s.nv = s.nv.max(at as u8 + 1);
    }
}

impl Model for ExportIceberg {
    type State = Ice;

    fn init(&self) -> Vec<Ice> {
        // (the table's first version, `iceberg_ensure_table`, is the empty `v0`)
        vec![Ice {
            end: 0,
            nv: 1,
            file: [0; V],
            wm: [0; V],
            hint: 0,
            hint_hi: 0,
            crashes: 0,
            ex: [IDLE; 2],
        }]
    }

    fn next(&self, s: &Ice, out: &mut Vec<Ice>) {
        if s.end < N {
            let mut ns = *s;
            ns.end += 1;
            out.push(ns);
        }
        let newest = s.nv as usize - 1;
        for i in 0..2 {
            let e = s.ex[i];
            // Crash
            if s.crashes < CRASHES && (e.loaded || e.want != 0) {
                let mut ns = *s;
                ns.crashes += 1;
                Self::forget(&mut ns.ex[i]);
                out.push(ns);
            }
            // Load: the newest version listed, and the hint healed to it
            if !e.loaded {
                let mut ns = *s;
                ns.ex[i] = Exp {
                    loaded: true,
                    ver: newest as u8,
                    mark: s.wm[newest],
                    rd: s.wm[newest],
                    buf: 0,
                    half: false,
                    want: if self.heal { newest as u8 + 1 } else { 0 },
                    seen: NONE,
                };
                out.push(ns);
                continue;
            }
            // Read the next event
            if e.rd < s.end && !e.half {
                let mut ns = *s;
                ns.ex[i].buf |= 1 << e.rd;
                ns.ex[i].rd += 1;
                out.push(ns);
            }
            // Commit: `PutMode::Create` of the version after the one it knows
            if (e.buf != 0 && !e.half) || e.half {
                let at = e.ver as usize + 1;
                if at < V {
                    let taken = at < s.nv as usize;
                    if taken && self.create {
                        // Refused: the table is read again, and it goes on only if nothing moved
                        // the watermark it read (`wm_check`); else it is read again whole
                        let mut ns = *s;
                        if self.wm_check && s.wm[newest] != e.mark {
                            Self::forget(&mut ns.ex[i]);
                        } else {
                            ns.ex[i].ver = newest as u8;
                        }
                        out.push(ns);
                    } else {
                        // Lands, with its answer kept or lost
                        for kept in [true, false] {
                            let mut ns = *s;
                            if e.half {
                                self.put(&mut ns, at, 0, e.rd);
                            } else if self.atomic {
                                self.put(&mut ns, at, e.buf, e.rd);
                            } else {
                                self.put(&mut ns, at, e.buf, s.wm[newest]);
                            }
                            if kept {
                                let x = &mut ns.ex[i];
                                x.ver = at as u8;
                                x.want = at as u8 + 1;
                                x.seen = NONE;
                                if e.half {
                                    (x.half, x.mark) = (false, e.rd);
                                } else if self.atomic {
                                    (x.buf, x.mark) = (0, e.rd);
                                } else {
                                    (x.buf, x.half) = (0, true);
                                }
                            }
                            out.push(ns);
                        }
                    }
                }
            }
            // Compact: a merge of the table's files while what it read waits; a version that
            // adds no event and moves no watermark (`merge_iceberg`)
            if e.buf != 0 && !e.half && self.create {
                let at = e.ver as usize + 1;
                if at < V {
                    let mut ns = *s;
                    if at < s.nv as usize {
                        // Refused: the table read again; the logs read checked or adopted
                        if self.compact_check && s.wm[newest] != e.mark {
                            Self::forget(&mut ns.ex[i]);
                        } else {
                            (ns.ex[i].ver, ns.ex[i].mark) = (newest as u8, s.wm[newest]);
                        }
                    } else {
                        // (and its hint, as every version's: `iceberg_commit_files`)
                        self.put(&mut ns, at, 0, s.wm[newest]);
                        (ns.ex[i].ver, ns.ex[i].want, ns.ex[i].seen) =
                            (at as u8, at as u8 + 1, NONE);
                    }
                    out.push(ns);
                }
            }
            // The hint: read it, then write what was read about
            if e.want != 0 {
                if e.seen == NONE {
                    let mut ns = *s;
                    ns.ex[i].seen = s.hint;
                    if self.hint_raise && s.hint >= e.want {
                        ns.ex[i].want = 0;
                        ns.ex[i].seen = NONE;
                    }
                    out.push(ns);
                } else {
                    let mut ns = *s;
                    if !self.hint_cas || s.hint == e.seen {
                        ns.hint = e.want;
                        ns.hint_hi = ns.hint_hi.max(ns.hint);
                        ns.ex[i].want = 0;
                    }
                    ns.ex[i].seen = NONE;
                    out.push(ns);
                }
            }
        }
    }

    fn check_inv(&self, s: &Ice, has_next: bool) -> Result<(), &'static str> {
        let nv = s.nv as usize;
        let mut held = 0u8;
        for &f in &s.file[..nv] {
            if held & f != 0 {
                return Err("Once");
            }
            held |= f;
        }
        let w = s.wm[nv - 1];
        if held & ((1u8 << w) - 1) != (1u8 << w) - 1 {
            return Err("NoLoss");
        }
        if s.wm[..nv].windows(2).any(|p| p[1] < p[0]) {
            return Err("Monotone");
        }
        if s.hint as usize > nv {
            return Err("HintValid");
        }
        if s.hint < s.hint_hi {
            return Err("HintMonotone");
        }
        if !has_next && s.hint as usize != nv {
            return Err("HintFresh");
        }
        Ok(())
    }
}

fn off(f: fn(&mut ExportIceberg)) -> CheckResult {
    let mut m = ExportIceberg::ALL;
    f(&mut m);
    check_safety(&m)
}

macro_rules! ice_case {
    ($name:literal, $expect:expr, $f:expr) => {
        Case {
            name: concat!("export/", $name),
            spec: "ExportIceberg",
            source_file: file!(),
            expect: $expect,
            nightly: false,
            run: || off($f),
        }
    };
}

pub fn cases() -> Vec<Case> {
    vec![
        ice_case!("MC_export_iceberg", None, |_| {}),
        ice_case!("MC_export_iceberg_overwrite", Some("Once"), |m| m.create =
            false),
        ice_case!("MC_export_iceberg_apart", Some("Once"), |m| m.atomic =
            false),
        ice_case!("MC_export_iceberg_no_wm_check", Some("Once"), |m| m
            .wm_check =
            false),
        ice_case!(
            "MC_export_iceberg_no_hint_raise",
            Some("HintMonotone"),
            |m| m.hint_raise = false
        ),
        ice_case!("MC_export_iceberg_no_hint_cas", Some("HintMonotone"), |m| {
            m.hint_cas = false
        }),
        ice_case!("MC_export_iceberg_no_heal", Some("HintFresh"), |m| m.heal =
            false),
        ice_case!("MC_export_iceberg_no_compact_check", Some("Once"), |m| m
            .compact_check =
            false),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: each case holds or fails as its `expect` says, and reaches the states it did (a
    /// change to the model that leaves a case's verdict but not its reach is still a change).
    #[test]
    fn the_cases_reach_the_states_they_did() {
        let got: Vec<_> = cases()
            .into_iter()
            .map(|c| {
                let r = (c.run)();
                assert_eq!(r.violated, c.expect, "{}", c.name);
                (c.name, r.distinct)
            })
            .collect();
        let want: Vec<(&str, usize)> = vec![
            ("export/MC_export_iceberg", 134613),
            ("export/MC_export_iceberg_overwrite", 1859),
            ("export/MC_export_iceberg_apart", 609),
            ("export/MC_export_iceberg_no_wm_check", 525),
            ("export/MC_export_iceberg_no_hint_raise", 6615),
            ("export/MC_export_iceberg_no_hint_cas", 6397),
            ("export/MC_export_iceberg_no_heal", 2623),
            ("export/MC_export_iceberg_no_compact_check", 525),
        ];
        assert_eq!(got, want);
    }
}
