//! `ExtentsRead` and `ExtentsTrim`: retention against the trace codec's chains, and trimming at
//! a chain's root. An event of the codec (`leader0_codec`, clients/codec) is a zstd frame with
//! its writer log's previous event as its prefix; a root names nothing, and every event says
//! how far back its root is. Here a log's `base[i]` (`start[i]`) is event `i`'s root, the
//! "arena" the names keep from the extents codec that the chains replaced (format version 1;
//! nothing of the model changed with it).
//!
//! - ExtentsRead: `whole` is `leader0_wire_agents::extents::rebuild` refusing a chain with an event
//!   missing; `recheck` is the node's read (crates/node-agents/src/extents.rs) asking again,
//!   after it read the chain, whether retention took its root; `resets` is `Encoder::encode`
//!   starting a new chain after `Extents::reset_events` events.
//! - ExtentsTrim: the node's `trim_arenas` (same file), which trims a log only at a root
//!   (`leader0_wire_agents::extents::arena_start`).

use crate::checker::{Case, CheckResult, Model, check_safety};

// ---------------------------------------------------------------------------
// ExtentsRead
// ---------------------------------------------------------------------------

const READ_N: usize = 5;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum ReadPc {
    Idle,
    Body,
    Done,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Answer {
    None,
    Event,
    Gone,
    Missing,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct ReadState {
    len: u8,
    base: [u8; READ_N],
    held: u8,
    trimmed: u8,
    pc: ReadPc,
    want: u8,
    next: u8,
    got: u8,
    answer: Answer,
    stale: bool,
}

struct ExtentsRead {
    reset_every: u8,
    whole: bool,
    recheck: bool,
    resets: bool,
}

#[inline]
fn range_mask(lo: u8, hi: u8) -> u8 {
    ((1u8 << (hi + 1)) - 1) & !((1u8 << lo) - 1)
}

impl Model for ExtentsRead {
    type State = ReadState;

    fn init(&self) -> Vec<ReadState> {
        vec![ReadState {
            len: 0,
            base: [0, 1, 2, 3, 4],
            held: 0,
            trimmed: 0,
            pc: ReadPc::Idle,
            want: 0,
            next: 0,
            got: 0,
            answer: Answer::None,
            stale: false,
        }]
    }

    fn next(&self, s: &ReadState, out: &mut Vec<ReadState>) {
        // Append
        if (s.len as usize) < READ_N {
            let mut ns = *s;
            let b = if s.len == 0
                || (self.resets && s.len - s.base[(s.len - 1) as usize] >= self.reset_every)
            {
                s.len
            } else {
                s.base[(s.len - 1) as usize]
            };
            ns.base[s.len as usize] = b;
            ns.len += 1;
            out.push(ns);
        }

        // Read
        if s.pc == ReadPc::Body && s.next <= s.want {
            let mut ns = *s;
            if s.next >= s.trimmed && (s.held & (1u8 << s.next)) != 0 {
                ns.got |= 1u8 << s.next;
            }
            ns.next += 1;
            out.push(ns);
        }

        // Answer
        if s.pc == ReadPc::Body && s.next > s.want {
            let mut ns = *s;
            let base_want = s.base[s.want as usize];
            let whole = s.got == range_mask(base_want, s.want);
            let late = self.recheck && base_want < s.trimmed;
            let answer = if late {
                Answer::Gone
            } else if self.whole && !whole {
                Answer::Missing
            } else {
                Answer::Event
            };
            ns.answer = answer;
            ns.stale = answer == Answer::Event && base_want < s.trimmed;
            ns.pc = ReadPc::Done;
            out.push(ns);
        }

        // Arrive(i), Trim(i + 1), Start(i)
        for i in 0..READ_N as u8 {
            // Arrive(i)
            if i < s.len && (s.held & (1u8 << i)) == 0 {
                let mut ns = *s;
                ns.held |= 1u8 << i;
                out.push(ns);
            }

            // Trim(i + 1)
            let t = i + 1;
            if t > s.trimmed && t <= s.len {
                let mut ns = *s;
                ns.trimmed = t;
                out.push(ns);
            }

            // Start(i)
            if matches!(s.pc, ReadPc::Idle | ReadPc::Done) && i < s.len {
                let mut ns = *s;
                ns.want = i;
                ns.got = 0;
                if i < s.trimmed || (s.held & (1u8 << i)) == 0 {
                    ns.pc = ReadPc::Done;
                    ns.next = 0;
                    ns.answer = if i < s.trimmed {
                        Answer::Gone
                    } else {
                        Answer::Missing
                    };
                } else {
                    ns.pc = ReadPc::Body;
                    ns.answer = Answer::None;
                    ns.next = s.base[i as usize];
                }
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &ReadState, _has_next: bool) -> Result<(), &'static str> {
        let base_want = s.base[s.want as usize];
        // NothingButTheEvent
        if s.pc == ReadPc::Done
            && s.answer == Answer::Event
            && s.got != range_mask(base_want, s.want)
        {
            return Err("NothingButTheEvent");
        }
        // GoneOnlyIfTrimmed
        if s.pc == ReadPc::Done && s.answer == Answer::Gone && base_want >= s.trimmed {
            return Err("GoneOnlyIfTrimmed");
        }
        // OrphansAreBounded
        let mut orphans = 0u8;
        for i in s.trimmed..s.len {
            if s.base[i as usize] < s.trimmed {
                orphans += 1;
            }
        }
        if orphans >= self.reset_every {
            return Err("OrphansAreBounded");
        }
        // NothingExpired
        if s.stale {
            return Err("NothingExpired");
        }
        Ok(())
    }
}

fn run_read(whole: bool, recheck: bool, resets: bool) -> CheckResult {
    check_safety(&ExtentsRead {
        reset_every: 2,
        whole,
        recheck,
        resets,
    })
}

// ---------------------------------------------------------------------------
// ExtentsTrim
// ---------------------------------------------------------------------------

const TRIM_NODES: usize = 2;
const TRIM_MAX_LEN: usize = 6;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct TrimState {
    len: u8,
    start: [u8; TRIM_MAX_LEN],
    expired: [u8; TRIM_NODES],
    floor: [u8; TRIM_NODES],
    young: u8,
}

struct ExtentsTrim {
    skew: u8,
    slack: u8,
    whole_arenas: bool,
    close_idle: bool,
    restamp: bool,
    hold_arena: bool,
}

impl Model for ExtentsTrim {
    type State = TrimState;

    fn init(&self) -> Vec<TrimState> {
        vec![TrimState {
            len: 0,
            start: [0; TRIM_MAX_LEN],
            expired: [0; TRIM_NODES],
            floor: [0; TRIM_NODES],
            young: 0,
        }]
    }

    fn canonicalize(&self, mut s: TrimState) -> TrimState {
        let y0 = s.young & 1;
        let y1 = (s.young >> 1) & 1;
        if (s.expired[1], s.floor[1], y1) < (s.expired[0], s.floor[0], y0) {
            s.expired.swap(0, 1);
            s.floor.swap(0, 1);
            s.young = y1 | (y0 << 1);
        }
        s
    }

    fn next(&self, s: &TrimState, out: &mut Vec<TrimState>) {
        // Reset
        if (s.len as usize) < TRIM_MAX_LEN {
            let mut ns = *s;
            ns.start[s.len as usize] = s.len + 1;
            ns.len += 1;
            out.push(ns);
        }

        for n in 0..TRIM_NODES {
            // Extend(n)
            if s.len > 0 && (s.len as usize) < TRIM_MAX_LEN {
                let last_start = s.start[(s.len - 1) as usize];
                let idle_ok = !self.close_idle || s.len > s.expired[n] + self.slack;
                let hold_ok = !self.hold_arena || s.floor.iter().all(|&f| last_start > f);
                if idle_ok && hold_ok {
                    let mut ns = *s;
                    ns.start[s.len as usize] = last_start;
                    ns.len += 1;
                    out.push(ns);
                }
            }

            // Expire(n)
            if s.expired[n] < s.len {
                let next_exp = s.expired[n] + 1;
                let skew_ok = (0..TRIM_NODES)
                    .all(|m| (s.young & (1u8 << m)) != 0 || next_exp <= s.expired[m] + self.skew);
                if skew_ok {
                    let mut ns = *s;
                    ns.expired[n] = next_exp;
                    out.push(ns);
                }
            }

            // Trim(n)
            {
                let keep = s.expired[n] + 1;
                let cut = if keep > s.len {
                    s.len
                } else if self.whole_arenas {
                    s.start[(keep - 1) as usize] - 1
                } else {
                    s.expired[n]
                };
                let mut ns = *s;
                if cut > ns.floor[n] {
                    ns.floor[n] = cut;
                }
                out.push(ns);
            }

            // Repair(n)
            if self.restamp {
                let mut ns = *s;
                ns.expired[n] = s.floor[n];
                ns.young |= 1u8 << n;
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &TrimState, _has_next: bool) -> Result<(), &'static str> {
        // NoOrphan
        for n in 0..TRIM_NODES {
            for i in (s.floor[n] + 1)..=s.len {
                if s.start[(i - 1) as usize] <= s.floor[n] {
                    return Err("NoOrphan");
                }
            }
        }
        // OnlyExpired
        for n in 0..TRIM_NODES {
            if s.floor[n] > s.expired[n] {
                return Err("OnlyExpired");
            }
        }
        Ok(())
    }
}

fn run_trim(
    slack: u8,
    whole_arenas: bool,
    close_idle: bool,
    restamp: bool,
    hold_arena: bool,
) -> CheckResult {
    check_safety(&ExtentsTrim {
        skew: 1,
        slack,
        whole_arenas,
        close_idle,
        restamp,
        hold_arena,
    })
}

pub fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "extents/MC_read",
            spec: "ExtentsRead",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_read(true, true, true),
        },
        Case {
            name: "extents/MC_read_no_recheck",
            spec: "ExtentsRead",
            source_file: file!(),
            expect: Some("NothingExpired"),
            nightly: false,
            run: || run_read(true, false, true),
        },
        Case {
            name: "extents/MC_read_no_resets",
            spec: "ExtentsRead",
            source_file: file!(),
            expect: Some("OrphansAreBounded"),
            nightly: false,
            run: || run_read(true, true, false),
        },
        Case {
            name: "extents/MC_read_not_whole",
            spec: "ExtentsRead",
            source_file: file!(),
            expect: Some("NothingButTheEvent"),
            nightly: false,
            run: || run_read(false, true, true),
        },
        Case {
            name: "extents/MC_trim",
            spec: "ExtentsTrim",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_trim(2, true, true, true, true),
        },
        Case {
            name: "extents/MC_trim_idle",
            spec: "ExtentsTrim",
            source_file: file!(),
            expect: Some("NoOrphan"),
            nightly: false,
            run: || run_trim(2, true, false, false, false),
        },
        Case {
            name: "extents/MC_trim_inside",
            spec: "ExtentsTrim",
            source_file: file!(),
            expect: Some("NoOrphan"),
            nightly: false,
            run: || run_trim(2, false, true, false, false),
        },
        Case {
            name: "extents/MC_trim_no_slack",
            spec: "ExtentsTrim",
            source_file: file!(),
            expect: Some("NoOrphan"),
            nightly: false,
            run: || run_trim(0, true, true, false, false),
        },
        Case {
            name: "extents/MC_trim_restamp",
            spec: "ExtentsTrim",
            source_file: file!(),
            expect: Some("NoOrphan"),
            nightly: false,
            run: || run_trim(2, true, true, true, false),
        },
    ]
}
