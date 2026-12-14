//! `LiveFeed` and `CursorFeed`: live subscription and cursor
//! feed protocols.

use crate::checker::{Case, CheckResult, Model, check_safety};

// ---------------------------------------------------------------------------
// LiveFeed
// ---------------------------------------------------------------------------

const LF_CAP: usize = 7; // MaxSeq = 6 -> 7 sequences (0..=6)

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct LfState {
    order_len: u8,
    order: [u8; LF_CAP],
    start: i8,
    next: u8,
    held: u8,
    fed: u8,
    wire_len: u8,
    wire: [u8; LF_CAP],
    cnext: i8,
    cheld: u8,
    delivered_len: u8,
    delivered: [u8; LF_CAP],
}

struct LiveFeed {
    max_seq: u8,
    send_below_start: bool,
}

impl LiveFeed {
    fn below_mask(s: &LfState) -> u8 {
        if s.start <= 0 {
            return 0;
        }
        let mut mask = 0u8;
        for i in 0..s.start as usize {
            mask |= 1u8 << s.order[i];
        }
        mask
    }

    fn order_mask(s: &LfState) -> u8 {
        let mut mask = 0u8;
        for i in 0..s.order_len as usize {
            mask |= 1u8 << s.order[i];
        }
        mask
    }
}

impl Model for LiveFeed {
    type State = LfState;

    fn init(&self) -> Vec<LfState> {
        vec![LfState {
            order_len: 0,
            order: [0; LF_CAP],
            start: -1,
            next: 0,
            held: 0,
            fed: 0,
            wire_len: 0,
            wire: [0; LF_CAP],
            cnext: -1,
            cheld: 0,
            delivered_len: 0,
            delivered: [0; LF_CAP],
        }]
    }

    fn next(&self, s: &LfState, out: &mut Vec<LfState>) {
        let o_mask = Self::order_mask(s);

        // Arrive(seq)
        for seq in 0..=self.max_seq {
            if (o_mask & (1u8 << seq)) == 0 {
                let mut ns = *s;
                ns.order[ns.order_len as usize] = seq;
                ns.order_len += 1;
                out.push(ns);
            }
        }

        // Subscribe
        if s.start == -1 {
            let mut ns = *s;
            ns.start = s.order_len as i8;
            let mut run = 0u8;
            while run < 8 && (o_mask & (1u8 << run)) != 0 {
                run += 1;
            }
            ns.next = run;
            ns.fed = s.order_len;
            out.push(ns);
        }

        // Feed
        if s.start >= 0 && s.fed < s.order_len {
            let mut ns = *s;
            let b = s.order[s.fed as usize];
            if b > s.next {
                ns.held |= 1u8 << b;
            } else if b == s.next {
                let below = Self::below_mask(s);
                ns.wire[ns.wire_len as usize] = b;
                ns.wire_len += 1;
                let mut cur = b + 1;
                loop {
                    if cur < 8 && (below & (1u8 << cur)) != 0 {
                        if self.send_below_start {
                            ns.wire[ns.wire_len as usize] = cur;
                            ns.wire_len += 1;
                        }
                        cur += 1;
                    } else if cur < 8 && (ns.held & (1u8 << cur)) != 0 {
                        ns.held &= !(1u8 << cur);
                        ns.wire[ns.wire_len as usize] = cur;
                        ns.wire_len += 1;
                        cur += 1;
                    } else {
                        break;
                    }
                }
                ns.next = cur;
            }
            ns.fed += 1;
            out.push(ns);
        }

        // Receive
        if s.wire_len > 0 {
            let mut ns = *s;
            let b = ns.wire[0];
            let wlen = ns.wire_len as usize;
            for i in 1..wlen {
                ns.wire[i - 1] = ns.wire[i];
            }
            ns.wire_len -= 1;
            ns.wire[ns.wire_len as usize] = 0;

            let n = if ns.cnext == -1 { b } else { ns.cnext as u8 };
            if b > n {
                ns.cheld |= 1u8 << b;
                ns.cnext = n as i8;
            } else if b == n {
                ns.delivered[ns.delivered_len as usize] = b;
                ns.delivered_len += 1;
                let mut cur = b + 1;
                while cur < 8 && (ns.cheld & (1u8 << cur)) != 0 {
                    ns.cheld &= !(1u8 << cur);
                    ns.delivered[ns.delivered_len as usize] = cur;
                    ns.delivered_len += 1;
                    cur += 1;
                }
                ns.cnext = cur as i8;
            }
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &LfState, _has_next: bool) -> Result<(), &'static str> {
        // InOrder
        for i in 0..s.delivered_len.saturating_sub(1) as usize {
            if s.delivered[i + 1] != s.delivered[i] + 1 {
                return Err("InOrder");
            }
        }

        // NothingStuck
        let done = s.start >= 0
            && s.order_len == self.max_seq + 1
            && s.fed == s.order_len
            && s.wire_len == 0;
        if done {
            if s.cheld != 0 || s.held != 0 {
                return Err("NothingStuck");
            }
            let mut del_mask = 0u8;
            for i in 0..s.delivered_len as usize {
                del_mask |= 1u8 << s.delivered[i];
            }
            for i in (s.start as usize)..(s.order_len as usize) {
                if (del_mask & (1u8 << s.order[i])) == 0 {
                    return Err("NothingStuck");
                }
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// CursorFeed
// ---------------------------------------------------------------------------

const CF_NODES: usize = 2;
const CF_LOG_CAP: usize = 4; // MaxSeq = 2, Others = 1 -> 2 + 1 + 1 = 4
const CF_WIRE_CAP: usize = 3; // MaxSeq = 2 -> 3 sequences (0..=2)
const CF_X: i8 = -1;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
enum CfPc {
    Off,
    Arm,
    Read,
    Wait,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct CfState {
    log_len: [u8; CF_NODES],
    log: [[i8; CF_LOG_CAP]; CF_NODES],
    synced: [u8; CF_NODES],
    held: u8,
    pc: CfPc,
    node: u8,
    cursor: u8,
    armed: bool,
    woken: bool,
    wire_len: u8,
    wire: [u8; CF_WIRE_CAP],
    delivered: u8,
    damaged: [u8; CF_NODES],
}

impl CfState {
    fn swap_nodes(self) -> Self {
        let swapped_held = ((self.held & 1) << 1) | ((self.held >> 1) & 1);
        Self {
            log_len: [self.log_len[1], self.log_len[0]],
            log: [self.log[1], self.log[0]],
            synced: [self.synced[1], self.synced[0]],
            held: swapped_held,
            node: 1 - self.node,
            damaged: [self.damaged[1], self.damaged[0]],
            ..self
        }
    }
}

struct CursorFeed {
    max_seq: u8,
    others: u8,
    arm_first: bool,
    wake_on_readable: bool,
    end_on_move: bool,
    damages: u8,
    stop_at_damage: bool,
    check_no_stall: bool,
}

impl CursorFeed {
    fn contig(synced: u8) -> usize {
        let mut i = 0usize;
        while i < CF_LOG_CAP && (synced & (1u8 << i)) != 0 {
            i += 1;
        }
        i
    }

    fn readable_mask(s: &CfState, n: usize) -> u8 {
        let c = Self::contig(s.synced[n]);
        let mut mask = 0u8;
        for i in 0..c {
            let v = s.log[n][i];
            if v != CF_X {
                mask |= 1u8 << (v as u8);
            }
        }
        mask
    }

    fn run(start: u8, mask: u8) -> u8 {
        let mut cur = start;
        while cur < 8 && (mask & (1u8 << cur)) != 0 {
            cur += 1;
        }
        cur
    }
}

impl Model for CursorFeed {
    type State = CfState;

    fn init(&self) -> Vec<CfState> {
        (0..CF_NODES)
            .map(|n| CfState {
                log_len: [0; CF_NODES],
                log: [[0; CF_LOG_CAP]; CF_NODES],
                synced: [0; CF_NODES],
                held: (1u8 << CF_NODES) - 1,
                pc: CfPc::Off,
                node: n as u8,
                cursor: 0,
                armed: false,
                woken: false,
                wire_len: 0,
                wire: [0; CF_WIRE_CAP],
                delivered: 0,
                damaged: [0; CF_NODES],
            })
            .collect()
    }

    fn canonicalize(&self, s: CfState) -> CfState {
        // Nodes `{n1, n2}` are completely symmetric.
        let swapped = s.swap_nodes();
        if swapped < s { swapped } else { s }
    }

    fn next(&self, s: &CfState, out: &mut Vec<CfState>) {
        // Write(n, v)
        for n in 0..CF_NODES {
            let len = s.log_len[n] as usize;
            // v = X
            let x_count = s.log[n][..len].iter().filter(|&&v| v == CF_X).count() as u8;
            if x_count < self.others {
                let mut ns = *s;
                ns.log[n][len] = CF_X;
                ns.log_len[n] += 1;
                out.push(ns);
            }
            // v in 0..=max_seq
            if (s.held & (1u8 << n)) != 0 {
                for seq in 0..=self.max_seq {
                    let v = seq as i8;
                    if !s.log[n][..len].contains(&v) {
                        let mut ns = *s;
                        ns.log[n][len] = v;
                        ns.log_len[n] += 1;
                        out.push(ns);
                    }
                }
            }
        }

        // Sync(n, i)
        for n in 0..CF_NODES {
            let len = s.log_len[n] as usize;
            let before = Self::contig(s.synced[n]);
            for i in 0..len {
                if (s.synced[n] & (1u8 << i)) == 0 {
                    let mut ns = *s;
                    ns.synced[n] |= 1u8 << i;
                    let after = Self::contig(ns.synced[n]);
                    let passed = (before..after).any(|j| s.log[n][j] != CF_X);
                    let fires = if self.wake_on_readable {
                        passed
                    } else {
                        s.log[n][i] != CF_X
                    };
                    ns.woken = s.woken || (s.armed && s.node as usize == n && fires);
                    out.push(ns);
                }
            }
        }

        // Open(n) and Move(n)
        for n in 0..CF_NODES {
            let bit = 1u8 << n;
            if s.pc == CfPc::Off && (s.held & bit) != 0 {
                let mut ns = *s;
                ns.node = n as u8;
                ns.cursor = s.delivered;
                ns.pc = if self.arm_first {
                    CfPc::Arm
                } else {
                    CfPc::Read
                };
                out.push(ns);
            }
            if (s.held & bit) != 0 && (s.held & !bit) != 0 {
                let mut ns = *s;
                ns.held &= !bit;
                ns.woken = s.woken || (self.end_on_move && s.armed && s.node as usize == n);
                out.push(ns);
            }
        }

        // Arm
        if s.pc == CfPc::Arm {
            let mut ns = *s;
            ns.armed = true;
            ns.pc = if self.arm_first {
                CfPc::Read
            } else {
                CfPc::Wait
            };
            out.push(ns);
        }

        // Read
        let node_held = (s.held & (1u8 << s.node)) != 0;
        if s.pc == CfPc::Read && !(self.end_on_move && !node_held) {
            let end = Self::run(s.cursor, Self::readable_mask(s, s.node as usize));
            let dmg = s.damaged[s.node as usize];
            let first_bad = (s.cursor..end).find(|&v| (dmg & (1u8 << v)) != 0);
            let stop = if self.stop_at_damage {
                first_bad.unwrap_or(end)
            } else {
                end
            };
            if self.stop_at_damage && stop == s.cursor && end > s.cursor {
                if s.wire_len == 0 {
                    let mut ns = *s;
                    ns.pc = CfPc::Off;
                    ns.armed = false;
                    ns.woken = false;
                    out.push(ns);
                }
            } else if stop > s.cursor {
                let mut ns = *s;
                for v in s.cursor..stop {
                    if (dmg & (1u8 << v)) == 0 {
                        ns.wire[ns.wire_len as usize] = v;
                        ns.wire_len += 1;
                    }
                }
                ns.cursor = stop;
                ns.pc = if self.arm_first {
                    CfPc::Arm
                } else {
                    CfPc::Read
                };
                ns.armed = false;
                ns.woken = false;
                out.push(ns);
            } else {
                let mut ns = *s;
                ns.pc = if self.arm_first {
                    CfPc::Wait
                } else {
                    CfPc::Arm
                };
                out.push(ns);
            }
        }

        // Damage(n, v)
        let damaged_union = s.damaged.iter().fold(0u8, |acc, &m| acc | m);
        if (damaged_union.count_ones() as u8) < self.damages {
            for n in 0..CF_NODES {
                let candidates = Self::readable_mask(s, n) & !s.damaged[n];
                for seq in 0..=self.max_seq {
                    let bit = 1u8 << seq;
                    if (candidates & bit) != 0 {
                        let mut ns = *s;
                        ns.damaged[n] |= bit;
                        out.push(ns);
                    }
                }
            }
        }

        // End
        if self.end_on_move && s.pc == CfPc::Read && !node_held && s.wire_len == 0 {
            let mut ns = *s;
            ns.pc = CfPc::Off;
            ns.armed = false;
            ns.woken = false;
            out.push(ns);
        }

        // Wake
        if s.pc == CfPc::Wait && s.woken {
            let mut ns = *s;
            ns.armed = false;
            ns.woken = false;
            ns.pc = if self.arm_first {
                CfPc::Arm
            } else {
                CfPc::Read
            };
            out.push(ns);
        }

        // Receive
        if s.wire_len > 0 {
            let mut ns = *s;
            ns.delivered = s.wire[0] + 1;
            let wlen = ns.wire_len as usize;
            for i in 1..wlen {
                ns.wire[i - 1] = ns.wire[i];
            }
            ns.wire_len -= 1;
            ns.wire[ns.wire_len as usize] = 0;
            out.push(ns);
        }

        // Close
        if s.pc != CfPc::Off {
            let mut ns = *s;
            ns.pc = CfPc::Off;
            ns.wire_len = 0;
            ns.wire = [0; CF_WIRE_CAP];
            ns.armed = false;
            ns.woken = false;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &CfState, _has_next: bool) -> Result<(), &'static str> {
        // InOrder
        for i in 0..s.wire_len as usize {
            if s.wire[i] != s.delivered + i as u8 {
                return Err("InOrder");
            }
        }

        if s.pc == CfPc::Wait && !s.woken && s.wire_len == 0 {
            // NothingMissed
            if s.delivered < 8
                && (Self::readable_mask(s, s.node as usize) & (1u8 << s.delivered)) != 0
            {
                return Err("NothingMissed");
            }
            // NoStall
            if self.check_no_stall && (s.held & (1u8 << s.node)) == 0 {
                return Err("NoStall");
            }
        }
        Ok(())
    }
}

fn run_lf(max_seq: u8, send_below_start: bool) -> CheckResult {
    check_safety(&LiveFeed {
        max_seq,
        send_below_start,
    })
}

impl CursorFeed {
    fn base() -> Self {
        Self {
            max_seq: 1,
            others: 1,
            arm_first: true,
            wake_on_readable: true,
            end_on_move: true,
            damages: 0,
            stop_at_damage: true,
            check_no_stall: true,
        }
    }
}

pub fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "livefeed/MC_livefeed",
            spec: "LiveFeed",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || run_lf(4, true),
        },
        Case {
            name: "livefeed/MC_livefeed_skip",
            spec: "LiveFeed",
            source_file: file!(),
            expect: Some("NothingStuck"),
            nightly: false,
            run: || run_lf(4, false),
        },
        Case {
            name: "livefeed/Nightly_livefeed",
            spec: "LiveFeed",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || run_lf(6, true),
        },
        Case {
            name: "livefeed/MC_cursorfeed",
            spec: "CursorFeed",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&CursorFeed::base()),
        },
        Case {
            name: "livefeed/MC_cursorfeed_damage",
            spec: "CursorFeed",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&CursorFeed {
                    damages: 1,
                    ..CursorFeed::base()
                })
            },
        },
        Case {
            name: "livefeed/MC_cursorfeed_read_first",
            spec: "CursorFeed",
            source_file: file!(),
            expect: Some("NothingMissed"),
            nightly: false,
            run: || {
                check_safety(&CursorFeed {
                    arm_first: false,
                    check_no_stall: false,
                    ..CursorFeed::base()
                })
            },
        },
        Case {
            name: "livefeed/MC_cursorfeed_skip_damage",
            spec: "CursorFeed",
            source_file: file!(),
            expect: Some("InOrder"),
            nightly: false,
            run: || {
                check_safety(&CursorFeed {
                    damages: 1,
                    stop_at_damage: false,
                    ..CursorFeed::base()
                })
            },
        },
        Case {
            name: "livefeed/MC_cursorfeed_stay_on_move",
            spec: "CursorFeed",
            source_file: file!(),
            expect: Some("NoStall"),
            nightly: false,
            run: || {
                check_safety(&CursorFeed {
                    end_on_move: false,
                    ..CursorFeed::base()
                })
            },
        },
        Case {
            name: "livefeed/MC_cursorfeed_wake_on_durable",
            spec: "CursorFeed",
            source_file: file!(),
            expect: Some("NothingMissed"),
            nightly: false,
            run: || {
                check_safety(&CursorFeed {
                    max_seq: 2,
                    wake_on_readable: false,
                    check_no_stall: false,
                    ..CursorFeed::base()
                })
            },
        },
        Case {
            name: "livefeed/Nightly_cursorfeed",
            spec: "CursorFeed",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                check_safety(&CursorFeed {
                    max_seq: 2,
                    ..CursorFeed::base()
                })
            },
        },
        Case {
            name: "livefeed/MC_tailwatch",
            spec: "TailWatch",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&TailWatch {
                    damages: 1,
                    ..TailWatch::base()
                })
            },
        },
        Case {
            name: "livefeed/MC_tailwatch_read_first",
            spec: "TailWatch",
            source_file: file!(),
            expect: Some("NothingMissed"),
            nightly: false,
            run: || {
                check_safety(&TailWatch {
                    arm_first: false,
                    ..TailWatch::base()
                })
            },
        },
        Case {
            name: "livefeed/MC_tailwatch_wake_on_durable",
            spec: "TailWatch",
            source_file: file!(),
            expect: Some("NothingMissed"),
            nightly: false,
            run: || {
                check_safety(&TailWatch {
                    wake_on_readable: false,
                    ..TailWatch::base()
                })
            },
        },
        Case {
            name: "livefeed/MC_tailwatch_skip_damage",
            spec: "TailWatch",
            source_file: file!(),
            expect: Some("InOrder"),
            nightly: false,
            run: || {
                check_safety(&TailWatch {
                    damages: 1,
                    stop_at_damage: false,
                    ..TailWatch::base()
                })
            },
        },
        Case {
            name: "livefeed/MC_tailwatch_park_on_advance",
            spec: "TailWatch",
            source_file: file!(),
            expect: Some("NothingMissed"),
            nightly: false,
            run: || {
                check_safety(&TailWatch {
                    retry_on_advance: false,
                    ..TailWatch::base()
                })
            },
        },
    ]
}

// ---------------------------------------------------------------------------
// TailWatch (P19: per-stream `Store::watch` + `Store::tail_raw` + `try_get_raw`, now the read
// loop of a live feed's member, `Node::many_feed` / `feed_read`, preserving `StopAtDamage` from
// an earlier change; `retry_on_advance` is `Read::Moved => continue`, checked by
// `props_damage::a_live_feed_does_not_park_when_a_read_moves_past_another_stream_to_damage`)
// ---------------------------------------------------------------------------

const TW_LOG_CAP: usize = 4; // max_seq=2 (3 seqs) + others=1 -> 4 WAL slots
const TW_WIRE_CAP: usize = 3;
const TW_OTHER: i8 = -1;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum TwPc {
    Off,
    Arm,
    Read,
    Wait,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct TwState {
    log_len: u8,
    log: [i8; TW_LOG_CAP],
    synced: u8,
    damaged: u8,
    pos: u8,
    next: u8,
    held: u8,
    pc: TwPc,
    armed: bool,
    woken: bool,
    wire_len: u8,
    wire: [u8; TW_WIRE_CAP],
    delivered: u8,
}

struct TailWatch {
    max_seq: u8,
    others: u8,
    arm_first: bool,
    wake_on_readable: bool,
    retry_on_advance: bool,
    damages: u8,
    stop_at_damage: bool,
}

impl TailWatch {
    fn base() -> Self {
        Self {
            max_seq: 2,
            others: 1,
            arm_first: true,
            wake_on_readable: true,
            retry_on_advance: true,
            damages: 0,
            stop_at_damage: true,
        }
    }

    fn contig(synced: u8) -> u8 {
        let mut i = 0u8;
        while (i as usize) < TW_LOG_CAP && (synced & (1u8 << i)) != 0 {
            i += 1;
        }
        i
    }
}

impl Model for TailWatch {
    type State = TwState;

    fn init(&self) -> Vec<TwState> {
        vec![TwState {
            log_len: 0,
            log: [0; TW_LOG_CAP],
            synced: 0,
            damaged: 0,
            pos: 0,
            next: 0,
            held: 0,
            pc: TwPc::Off,
            armed: false,
            woken: false,
            wire_len: 0,
            wire: [0; TW_WIRE_CAP],
            delivered: 0,
        }]
    }

    fn next(&self, s: &TwState, out: &mut Vec<TwState>) {
        // Write (`Store::reserve` + `Wal::append`): unrelated stream or watched stream seq
        let len = s.log_len as usize;
        if len < TW_LOG_CAP {
            let x_count = s.log[..len].iter().filter(|&&v| v == TW_OTHER).count() as u8;
            if x_count < self.others {
                let mut ns = *s;
                ns.log[len] = TW_OTHER;
                ns.log_len += 1;
                out.push(ns);
            }
            for seq in 0..=self.max_seq {
                let v = seq as i8;
                if !s.log[..len].contains(&v) {
                    let mut ns = *s;
                    ns.log[len] = v;
                    ns.log_len += 1;
                    out.push(ns);
                }
            }
        }

        // Sync (`Store::mark_durable` + `Inner::advance_contiguous` -> `wake_feeds`)
        let before = Self::contig(s.synced);
        for i in 0..len {
            if (s.synced & (1u8 << i)) == 0 {
                let mut ns = *s;
                ns.synced |= 1u8 << i;
                let after = Self::contig(ns.synced);
                let passed = (before..after).any(|j| s.log[j as usize] != TW_OTHER);
                let fires = if self.wake_on_readable {
                    passed
                } else {
                    s.log[i] != TW_OTHER
                };
                ns.woken = s.woken || (s.armed && fires);
                out.push(ns);
            }
        }

        // Damage (disk bitflip on a durable batch of the watched stream)
        if (s.damaged.count_ones() as u8) < self.damages {
            for i in 0..before as usize {
                let v = s.log[i];
                if v != TW_OTHER {
                    let bit = 1u8 << (v as u8);
                    if (s.damaged & bit) == 0 {
                        let mut ns = *s;
                        ns.damaged |= bit;
                        out.push(ns);
                    }
                }
            }
        }

        // Open (from pos 0; `many_feed` opens at the live start, a state this one reaches)
        if s.pc == TwPc::Off && s.delivered == 0 && s.pos == 0 {
            let mut ns = *s;
            ns.pc = if self.arm_first {
                TwPc::Arm
            } else {
                TwPc::Read
            };
            out.push(ns);
        }

        // Arm (`notified.as_mut().enable()` on `Store::watch(stream)`)
        if s.pc == TwPc::Arm {
            let mut ns = *s;
            ns.armed = true;
            ns.pc = if self.arm_first {
                TwPc::Read
            } else {
                TwPc::Wait
            };
            out.push(ns);
        }

        // Read (`Store::tail_raw` + `in_log_order` + `Store::try_get_raw`)
        if s.pc == TwPc::Read {
            if s.pos < before {
                let mut ns = *s;
                let v = s.log[s.pos as usize];
                if v == TW_OTHER {
                    ns.pos += 1;
                    if self.retry_on_advance {
                        ns.armed = false;
                        ns.woken = false;
                        ns.pc = if self.arm_first {
                            TwPc::Arm
                        } else {
                            TwPc::Read
                        };
                    } else {
                        ns.pc = if self.arm_first {
                            TwPc::Wait
                        } else {
                            TwPc::Arm
                        };
                    }
                    out.push(ns);
                } else {
                    let seq = v as u8;
                    let is_bad = (s.damaged & (1u8 << seq)) != 0;
                    if is_bad && self.stop_at_damage {
                        // Send Kind::Error and end the feed without advancing past `seq`.
                        ns.pc = TwPc::Off;
                        ns.armed = false;
                        ns.woken = false;
                        out.push(ns);
                    } else if is_bad {
                        // Buggy: skip damaged batch and advance past it.
                        ns.pos += 1;
                        if seq == ns.next {
                            ns.next += 1;
                            while ns.next < 8 && (ns.held & (1u8 << ns.next)) != 0 {
                                ns.held &= !(1u8 << ns.next);
                                ns.wire[ns.wire_len as usize] = ns.next;
                                ns.wire_len += 1;
                                ns.next += 1;
                            }
                        }
                        ns.armed = false;
                        ns.woken = false;
                        ns.pc = if self.arm_first {
                            TwPc::Arm
                        } else {
                            TwPc::Read
                        };
                        out.push(ns);
                    } else {
                        ns.pos += 1;
                        let mut errored = false;
                        if seq > ns.next {
                            ns.held |= 1u8 << seq;
                        } else if seq == ns.next {
                            ns.wire[ns.wire_len as usize] = seq;
                            ns.wire_len += 1;
                            let mut cur = seq + 1;
                            while cur < 8 && (ns.held & (1u8 << cur)) != 0 {
                                ns.held &= !(1u8 << cur);
                                if (s.damaged & (1u8 << cur)) != 0 {
                                    if self.stop_at_damage {
                                        errored = true;
                                        break;
                                    }
                                    cur += 1;
                                    continue;
                                }
                                ns.wire[ns.wire_len as usize] = cur;
                                ns.wire_len += 1;
                                cur += 1;
                            }
                            ns.next = cur;
                        }
                        ns.armed = false;
                        ns.woken = false;
                        ns.pc = if errored {
                            TwPc::Off
                        } else if self.arm_first {
                            TwPc::Arm
                        } else {
                            TwPc::Read
                        };
                        out.push(ns);
                    }
                }
            } else {
                let mut ns = *s;
                ns.pc = if self.arm_first {
                    TwPc::Wait
                } else {
                    TwPc::Arm
                };
                out.push(ns);
            }
        }

        // Wake (`notified.await` returns)
        if s.pc == TwPc::Wait && s.woken {
            let mut ns = *s;
            ns.armed = false;
            ns.woken = false;
            ns.pc = if self.arm_first {
                TwPc::Arm
            } else {
                TwPc::Read
            };
            out.push(ns);
        }

        // Receive (client drains one frame from wire)
        if s.wire_len > 0 {
            let mut ns = *s;
            ns.delivered = s.wire[0] + 1;
            let wlen = ns.wire_len as usize;
            for i in 1..wlen {
                ns.wire[i - 1] = ns.wire[i];
            }
            ns.wire_len -= 1;
            ns.wire[ns.wire_len as usize] = 0;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &TwState, _has_next: bool) -> Result<(), &'static str> {
        // InOrder: no holes, no duplicates, no out-of-order frames.
        for i in 0..s.wire_len as usize {
            if s.wire[i] != s.delivered + i as u8 {
                return Err("InOrder");
            }
        }
        // NothingMissed: never parked in Wait without a wakeup when a watched batch is readable.
        if s.pc == TwPc::Wait && !s.woken && s.wire_len == 0 {
            let contig = Self::contig(s.synced);
            if (s.pos..contig).any(|i| s.log[i as usize] != TW_OTHER) {
                return Err("NothingMissed");
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// CursorNews (`CursorFeed`'s feed, reading only the logs with news:
// `Store::news`, `Store::read_logs`, `Node::cursor_feed`)
// ---------------------------------------------------------------------------

/// Two writer logs of the stream, each with batches `0..=max_seq`, and another stream's
/// records, in one node's log: an entry is 0 (the other stream's) or `1 + log * 2 + seq`.
const CN_LOGS: usize = 2;
const CN_CAP: usize = 6;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
enum CnPc {
    Arm,
    Pick,
    Read,
    Wait,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct CnState {
    len: u8,
    log: [u8; CN_CAP],
    synced: u8,
    pc: CnPc,
    armed: bool,
    woken: bool,
    /// Per log, where the feed's cursor stands.
    cursor: [u8; CN_LOGS],
    /// The logs with news since the feed's mark (`Inner::stamp`), and those it was behind in
    /// at its last pick (`News::behind`); the logs its read takes (`Store::news`'s answer).
    fresh: u8,
    behind: u8,
    picked: u8,
}

struct CursorNews {
    max_seq: u8,
    others: u8,
    /// Behind: a pick keeps the logs it was behind in (cursor below the log's durable end):
    /// one durable but not yet readable (behind the node's contiguous point) is news to no one
    /// when it becomes readable.
    keep_behind: bool,
    /// MarkAtPick: the mark is the stamp at the pick, under the lock it reads news under, not
    /// once the read is done: news in between is the next wake's.
    mark_at_pick: bool,
}

impl CursorNews {
    fn contig(s: &CnState) -> usize {
        (0..s.len as usize)
            .take_while(|&i| s.synced & (1 << i) != 0)
            .count()
    }

    /// The log's batches below the contiguous point, by sequence.
    fn readable(s: &CnState, l: usize) -> u8 {
        (s.log[..Self::contig(s)].iter())
            .filter(|&&v| v != 0 && (v as usize - 1) / 2 == l)
            .fold(0, |m, &v| m | 1 << ((v - 1) % 2))
    }

    /// The end of the log's furthest durable batch (`Log::high`).
    fn high(s: &CnState, l: usize) -> u8 {
        (0..s.len as usize)
            .filter(|&i| s.synced & (1 << i) != 0 && s.log[i] != 0)
            .map(|i| s.log[i] - 1)
            .filter(|&v| v as usize / 2 == l)
            .map(|v| v % 2 + 1)
            .max()
            .unwrap_or(0)
    }
}

impl Model for CursorNews {
    type State = CnState;

    fn init(&self) -> Vec<CnState> {
        vec![CnState {
            len: 0,
            log: [0; CN_CAP],
            synced: 0,
            pc: CnPc::Arm,
            armed: false,
            woken: false,
            cursor: [0; CN_LOGS],
            fresh: 0,
            behind: 0,
            picked: 0,
        }]
    }

    fn next(&self, s: &CnState, out: &mut Vec<CnState>) {
        let entries = &s.log[..s.len as usize];
        // Write(v): a record takes its place, not durable yet (a log's batches in any order)
        if (s.len as usize) < CN_CAP {
            let others = entries.iter().filter(|&&v| v == 0).count() as u8;
            let batches =
                (0..CN_LOGS as u8).flat_map(|l| (0..=self.max_seq).map(move |q| 1 + l * 2 + q));
            for v in batches.chain((others < self.others).then_some(0)) {
                if v != 0 && entries.contains(&v) {
                    continue;
                }
                let mut ns = *s;
                ns.log[s.len as usize] = v;
                ns.len += 1;
                out.push(ns);
            }
        }
        // Sync(i): durable (`Inner::index`, which stamps its log); the feed is woken if a
        // batch of the stream becomes readable (CursorFeed's WakeOnReadable)
        for i in 0..s.len as usize {
            if s.synced & (1 << i) != 0 {
                continue;
            }
            let mut ns = *s;
            ns.synced |= 1 << i;
            if s.log[i] != 0 {
                ns.fresh |= 1 << ((s.log[i] - 1) / 2);
            }
            let passed = (Self::contig(s)..Self::contig(&ns)).any(|j| s.log[j] != 0);
            ns.woken |= s.armed && passed;
            out.push(ns);
        }
        match s.pc {
            CnPc::Arm => {
                let mut ns = *s;
                (ns.armed, ns.woken, ns.pc) = (true, false, CnPc::Pick);
                out.push(ns);
            }
            // `Store::news`
            CnPc::Pick => {
                let mut ns = *s;
                let behind = |l: usize| s.cursor[l] < Self::high(s, l);
                ns.picked = (0..CN_LOGS)
                    .filter(|&l| (s.fresh | s.behind) & (1 << l) != 0 && behind(l))
                    .fold(0, |m, l| m | 1 << l);
                ns.behind = if self.keep_behind { ns.picked } else { 0 };
                if self.mark_at_pick {
                    ns.fresh = 0;
                }
                ns.pc = CnPc::Read;
                out.push(ns);
            }
            // `Store::read_logs`: each picked log in sequence, as far as it is readable
            CnPc::Read => {
                let mut ns = *s;
                for l in (0..CN_LOGS).filter(|&l| s.picked & (1 << l) != 0) {
                    let r = Self::readable(s, l);
                    while ns.cursor[l] <= self.max_seq && r & (1 << ns.cursor[l]) != 0 {
                        ns.cursor[l] += 1;
                    }
                }
                if !self.mark_at_pick {
                    ns.fresh = 0;
                }
                ns.pc = if ns.cursor != s.cursor {
                    CnPc::Arm
                } else {
                    CnPc::Wait
                };
                out.push(ns);
            }
            CnPc::Wait if s.woken => {
                let mut ns = *s;
                (ns.armed, ns.woken, ns.pc) = (false, false, CnPc::Arm);
                out.push(ns);
            }
            CnPc::Wait => {}
        }
    }

    fn check_inv(&self, s: &CnState, _has_next: bool) -> Result<(), &'static str> {
        // NothingMissed: a feed never waits, with no wake-up due, while a log's batch at its
        // cursor is readable
        let due = (0..CN_LOGS).any(|l| Self::readable(s, l) & (1 << s.cursor[l]) != 0);
        if s.pc == CnPc::Wait && !s.woken && due {
            return Err("NothingMissed");
        }
        Ok(())
    }
}

impl CursorNews {
    fn base() -> Self {
        Self {
            max_seq: 1,
            others: 2,
            keep_behind: true,
            mark_at_pick: true,
        }
    }
}

pub fn news_cases() -> Vec<Case> {
    vec![
        Case {
            name: "livefeed/MC_cursornews",
            spec: "CursorNews",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&CursorNews::base()),
        },
        Case {
            name: "livefeed/MC_cursornews_forget_behind",
            spec: "CursorNews",
            source_file: file!(),
            expect: Some("NothingMissed"),
            nightly: false,
            run: || {
                check_safety(&CursorNews {
                    keep_behind: false,
                    ..CursorNews::base()
                })
            },
        },
        Case {
            name: "livefeed/MC_cursornews_mark_after_read",
            spec: "CursorNews",
            source_file: file!(),
            expect: Some("NothingMissed"),
            nightly: false,
            run: || {
                check_safety(&CursorNews {
                    mark_at_pick: false,
                    ..CursorNews::base()
                })
            },
        },
    ]
}

// ---------------------------------------------------------------------------
// LivePush (a caught-up `cursor_feed` takes newly readable batches from its stream's ring,
// `Watched::push` from `Store::mark_durable` / `Inner::advance_contiguous`, instead of reading
// the store; anything else that changes what a read gives wakes it back to the store's read)
// ---------------------------------------------------------------------------

/// Three batches of the stream: log A's sequences 0 and 1 (0, 1), log B's 0 (2).
const LP_N: usize = 3;
const LP_RING: usize = 2;

fn lp_log(b: u8) -> usize {
    b as usize / 2
}

fn lp_seq(b: u8) -> u8 {
    b % 2
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum LpPc {
    Arm,
    Read,
    Live,
    Send,
    Off,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct LpState {
    /// The node's log in LSN order (`len` written: `Wal::submit`), and the slots on stable
    /// storage (`mark_durable`, in any order); a batch is readable below the contiguous point.
    len: u8,
    slot: [u8; LP_N],
    done: u8,
    /// The bytes the node holds of each batch now: 1 once a majority's took their place
    /// (`LocalNode::replace_with`, `Store::replace`, which fires the feeds).
    ver: [u8; LP_N],
    replaced: u8,
    /// Batches no reader is served (an earlier change's contested, `owner_ends`' cap: from the first one on
    /// in its log), hidden without a wake (`LocalNode::contest`) and shown with one (`settle`).
    hidden: u8,
    hides: u8,
    /// The stream is this node's and the feed's key is good (`holds`, `feed_goes_on`).
    held: bool,
    pc: LpPc,
    armed: bool,
    woken: bool,
    /// Per log, the next sequence the feed is due.
    cursor: [u8; 2],
    /// The feed's receiver of the ring (`Watch::live`): (batch, bytes) oldest first, and
    /// whether it lost the oldest to a full ring (`RecvError::Lagged`).
    ring_len: u8,
    ring: [(u8, u8); LP_RING],
    lagged: bool,
    inflight: (u8, u8),
    /// The first invariant a take broke (at the take: what was sent after it is the read's
    /// window too, read then sent).
    bad: Option<&'static str>,
}

struct LivePush {
    ring_cap: u8,
    replaces: u8,
    /// DurableOnly: the ring is pushed by `mark_durable` (off: at the write, before the sync:
    /// a speculative multicast, which "Ack means durable" rules out for readers too).
    durable_only: bool,
    /// TipOnly: a batch is pushed only at its log's tip with nothing released behind it
    /// (`advance_contiguous`'s guard: `end_seq == contiguous == high`); else the feeds are fired.
    tip_only: bool,
    /// WakeFirst: a wake beats the ring (`cursor_feed`'s biased select): a replace, a delete or
    /// a move after a push sends the feed back to the store before it takes what the ring held.
    wake_first: bool,
    /// LagReads: a receiver that lagged goes back to the store (`Err(Lagged) => break`).
    lag_reads: bool,
    /// GapReads: a batch past the cursor's next goes back to the store (`first_seq != expected`).
    gap_reads: bool,
    /// HoldsEach: `holds` and `feed_goes_on` before each batch sent from the ring.
    holds_each: bool,
    /// CapEach: `owner_end` of its log before each batch sent from the ring: the read's cap.
    cap_each: bool,
}

impl LivePush {
    fn contig(s: &LpState) -> usize {
        (0..s.len as usize)
            .take_while(|&i| s.done & (1 << i) != 0)
            .count()
    }

    fn readable(s: &LpState, b: u8) -> bool {
        s.slot[..Self::contig(s)].contains(&b)
    }

    /// Past its log's cap: it, or one before it in its log, hidden.
    fn capped(s: &LpState, b: u8) -> bool {
        (0..LP_N as u8)
            .any(|x| lp_log(x) == lp_log(b) && lp_seq(x) <= lp_seq(b) && s.hidden & (1 << x) != 0)
    }

    fn durable(s: &LpState, b: u8) -> bool {
        (0..s.len as usize).any(|i| s.slot[i] == b && s.done & (1 << i) != 0)
    }

    fn fire(s: &mut LpState) {
        s.woken |= s.armed;
    }

    fn push(&self, s: &mut LpState, b: u8) {
        if s.ring_len == self.ring_cap {
            s.ring.copy_within(1.., 0);
            s.ring_len -= 1;
            s.lagged = true;
        }
        s.ring[s.ring_len as usize] = (b, s.ver[b as usize]);
        s.ring_len += 1;
    }

    /// The batch `b` at its log's tip, the log durable without a gap below it.
    fn tip(s: &LpState, b: u8) -> bool {
        let l = lp_log(b);
        let seqs = (0..LP_N as u8).filter(|&x| lp_log(x) == l && Self::durable(s, x));
        let mask = seqs.fold(0u8, |m, x| m | 1 << lp_seq(x));
        let contig = (0..8).take_while(|&i| mask & (1 << i) != 0).count() as u8;
        let high = 8 - mask.leading_zeros() as u8;
        lp_seq(b) + 1 == contig && contig == high
    }

    fn take(&self, s: &mut LpState, (b, v): (u8, u8)) {
        if self.holds_each && !s.held {
            s.pc = LpPc::Off;
            return;
        }
        if self.cap_each && Self::capped(s, b) {
            s.pc = LpPc::Arm;
            return;
        }
        let bad = [
            (!s.held, "HeldOnly"),
            (Self::capped(s, b), "HiddenNotServed"),
            (!Self::durable(s, b), "DurableOnly"),
            (lp_seq(b) != s.cursor[lp_log(b)], "InOrder"),
            (v != s.ver[b as usize], "CurrentBytes"),
        ];
        s.bad = s.bad.or(bad.iter().find(|x| x.0).map(|x| x.1));
        s.inflight = (b, v);
        s.pc = LpPc::Send;
    }
}

impl Model for LivePush {
    type State = LpState;

    fn init(&self) -> Vec<LpState> {
        vec![LpState {
            len: 0,
            slot: [0; LP_N],
            done: 0,
            ver: [0; LP_N],
            replaced: 0,
            hidden: 0,
            hides: 0,
            held: true,
            pc: LpPc::Arm,
            armed: false,
            woken: false,
            cursor: [0; 2],
            ring_len: 0,
            ring: [(0, 0); LP_RING],
            lagged: false,
            inflight: (0, 0),
            bad: None,
        }]
    }

    fn next(&self, s: &LpState, out: &mut Vec<LpState>) {
        // Write(b): `Wal::submit` (a speculative multicast pushes here)
        for b in 0..LP_N as u8 {
            if !s.slot[..s.len as usize].contains(&b) {
                let mut ns = *s;
                ns.slot[s.len as usize] = b;
                ns.len += 1;
                if !self.durable_only {
                    self.push(&mut ns, b);
                }
                out.push(ns);
            }
        }
        // Sync(i): `Store::mark_durable` -> `Inner::advance_contiguous`: each slot the contiguous
        // point passes fires the feeds, but the one just synced, pushed if at its log's tip
        for i in 0..s.len as usize {
            if s.done & (1 << i) == 0 {
                let mut ns = *s;
                ns.done |= 1 << i;
                for j in Self::contig(s)..Self::contig(&ns) {
                    let b = s.slot[j];
                    let pushed = j == i && (!self.tip_only || Self::tip(&ns, b));
                    match pushed && self.durable_only {
                        true => self.push(&mut ns, b),
                        false => Self::fire(&mut ns),
                    }
                }
                out.push(ns);
            }
        }
        // Replace(b): a majority's bytes in place of a readable batch's (`Store::replace`)
        if s.replaced < self.replaces {
            for b in 0..LP_N as u8 {
                if Self::readable(s, b) {
                    let mut ns = *s;
                    ns.ver[b as usize] = 1;
                    ns.replaced += 1;
                    Self::fire(&mut ns);
                    out.push(ns);
                }
            }
        }
        // Contest(b): a peer holds other bytes for a durable batch (`LocalNode::contest`, no
        // wake); Settle: a majority settled it (`LocalNode::settle`, `fire_feeds`)
        for b in 0..LP_N as u8 {
            if s.hides < 1 && Self::durable(s, b) {
                let mut ns = *s;
                ns.hidden |= 1 << b;
                ns.hides += 1;
                out.push(ns);
            }
        }
        if s.hidden != 0 {
            let mut ns = *s;
            ns.hidden = 0;
            Self::fire(&mut ns);
            out.push(ns);
        }
        // Stop: the stream moved or released (`adopt_list`, `wake_watchers`) or the key refused
        // when asked again (`key_asked_again`), which wake the feed; or the key's lease lapsed,
        // which wakes nothing (`feed_goes_on` asks)
        if s.held {
            for wakes in [true, false] {
                let mut ns = *s;
                ns.held = false;
                if wakes {
                    Self::fire(&mut ns);
                }
                out.push(ns);
            }
        }
        // the feed (`LocalNode::cursor_feed`): one step at a time, as its code orders them
        let mut ns = *s;
        match s.pc {
            // a pass: `notified` enabled, then the read
            LpPc::Arm => {
                ns.armed = true;
                ns.woken = false;
                ns.pc = LpPc::Read;
            }
            // `read_logs` to the contiguous point, each log from its cursor, nothing skipped;
            // nothing more: caught up, on the ring
            LpPc::Read if !s.held => ns.pc = LpPc::Off,
            LpPc::Read => {
                let mut more = false;
                for l in 0..2 {
                    while (0..LP_N as u8).any(|b| {
                        lp_log(b) == l
                            && lp_seq(b) == ns.cursor[l]
                            && Self::readable(s, b)
                            && !Self::capped(s, b)
                    }) {
                        ns.cursor[l] += 1;
                        more = true;
                    }
                }
                ns.pc = if more { LpPc::Arm } else { LpPc::Live };
            }
            LpPc::Live if self.wake_first && s.woken => ns.pc = LpPc::Arm,
            LpPc::Live if s.lagged => {
                ns.lagged = false;
                if self.lag_reads {
                    ns.pc = LpPc::Arm;
                }
            }
            LpPc::Live if s.ring_len > 0 => {
                let item = s.ring[0];
                ns.ring.copy_within(1.., 0);
                ns.ring_len -= 1;
                let (l, q) = (lp_log(item.0), lp_seq(item.0));
                if q < s.cursor[l] {
                    // (sent already: `end_seq <= expected`)
                } else if q > s.cursor[l] && self.gap_reads {
                    ns.pc = LpPc::Arm;
                } else {
                    self.take(&mut ns, item);
                }
            }
            LpPc::Live if s.woken => ns.pc = LpPc::Arm,
            LpPc::Live | LpPc::Off => return,
            // sent: the cursor past it
            LpPc::Send => {
                let b = s.inflight.0;
                ns.cursor[lp_log(b)] = lp_seq(b) + 1;
                ns.pc = LpPc::Live;
            }
        }
        out.push(ns);
    }

    fn check_inv(&self, s: &LpState, _has_next: bool) -> Result<(), &'static str> {
        if let Some(e) = s.bad {
            return Err(e);
        }
        // NothingMissed: a feed waiting on its ring with nothing in it and no wake has every
        // readable batch
        let idle = s.pc == LpPc::Live && !s.woken && !s.lagged && s.ring_len == 0;
        let due = (0..LP_N as u8).any(|b| {
            lp_seq(b) == s.cursor[lp_log(b)] && Self::readable(s, b) && !Self::capped(s, b)
        });
        if idle && due {
            return Err("NothingMissed");
        }
        Ok(())
    }
}

impl LivePush {
    fn base() -> Self {
        Self {
            ring_cap: 1,
            replaces: 1,
            durable_only: true,
            tip_only: true,
            wake_first: true,
            lag_reads: true,
            gap_reads: true,
            holds_each: true,
            cap_each: true,
        }
    }
}

pub fn push_cases() -> Vec<Case> {
    let case = |name, expect, run: fn() -> CheckResult| Case {
        name,
        spec: "LivePush",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("livefeed/MC_livepush", None, || {
            check_safety(&LivePush::base())
        }),
        case("livefeed/MC_livepush_ring2", None, || {
            check_safety(&LivePush {
                ring_cap: 2,
                ..LivePush::base()
            })
        }),
        case(
            "livefeed/MC_livepush_speculative",
            Some("DurableOnly"),
            || {
                check_safety(&LivePush {
                    durable_only: false,
                    ..LivePush::base()
                })
            },
        ),
        case(
            "livefeed/MC_livepush_behind_gap",
            Some("NothingMissed"),
            || {
                check_safety(&LivePush {
                    tip_only: false,
                    ..LivePush::base()
                })
            },
        ),
        case(
            "livefeed/MC_livepush_ring_first",
            Some("CurrentBytes"),
            || {
                check_safety(&LivePush {
                    ring_cap: 2,
                    wake_first: false,
                    ..LivePush::base()
                })
            },
        ),
        case(
            "livefeed/MC_livepush_lag_stays",
            Some("NothingMissed"),
            || {
                check_safety(&LivePush {
                    lag_reads: false,
                    ..LivePush::base()
                })
            },
        ),
        case("livefeed/MC_livepush_gap_sends", Some("InOrder"), || {
            check_safety(&LivePush {
                gap_reads: false,
                ..LivePush::base()
            })
        }),
        case("livefeed/MC_livepush_holds_once", Some("HeldOnly"), || {
            check_safety(&LivePush {
                holds_each: false,
                ..LivePush::base()
            })
        }),
        case(
            "livefeed/MC_livepush_cap_once",
            Some("HiddenNotServed"),
            || {
                check_safety(&LivePush {
                    cap_each: false,
                    ..LivePush::base()
                })
            },
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_push_design_holds_and_each_rule_is_needed() {
        for c in push_cases().into_iter().filter(|c| !c.nightly) {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            // (and a case that holds reaches what it did: a step taken away or added that
            // breaks no invariant changes what the design is checked against)
            if c.expect.is_none() {
                let n = if c.name.ends_with("ring2") {
                    78_081
                } else {
                    54_717
                };
                assert_eq!(r.distinct, n, "{}: the states it reaches", c.name);
            }
        }
    }
}
