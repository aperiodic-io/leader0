//! `Door` and `Extents`: the HTTP door's idempotency and the extents producer's recovery (the
//! agents' clients). The other clients' models are client.rs.

use crate::checker::{Case, Model, check_safety};

mod door {
    use super::*;

    const N: u8 = 3;
    const TRIES: u8 = 3;
    const LOGS: u8 = 3;
    const STORED_SLOTS: usize = (LOGS as usize) * (N as usize);

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub(super) struct State {
        next: u8,
        log: u8,
        seq: u8,
        tries: u8,
        net: u32,
        answers: u64,
        stored: [u8; STORED_SLOTS],
        acked: u8,
    }

    pub(super) struct Door {
        pub(super) same_bytes: bool,
        pub(super) same_key: bool,
    }

    #[inline]
    fn req_idx(ev: u8, log: u8, seq: u8) -> usize {
        ((ev - 1) as usize) * 9 + ((log - 1) as usize) * 3 + (seq as usize)
    }

    #[inline]
    fn stored_idx(log: u8, seq: u8) -> usize {
        ((log - 1) as usize) * 3 + (seq as usize)
    }

    impl Model for Door {
        type State = State;

        fn init(&self) -> Vec<State> {
            vec![State {
                next: 1,
                log: 1,
                seq: 0,
                tries: 0,
                net: 0,
                answers: 0,
                stored: [0; STORED_SLOTS],
                acked: 0,
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            // Send
            if s.next <= N && s.tries < TRIES {
                let mut ns = *s;
                ns.tries += 1;
                ns.net |= 1u32 << req_idx(s.next, s.log, s.seq);
                out.push(ns);
            }

            // GiveUp
            if !self.same_key && s.next <= N && s.tries > 0 && s.log < LOGS {
                let mut ns = *s;
                ns.log += 1;
                ns.seq = 0;
                ns.tries = 0;
                out.push(ns);
            }

            // Arrive(r, stamp)
            let mut rem_net = s.net;
            while rem_net != 0 {
                let r_bit = rem_net.trailing_zeros() as usize;
                rem_net &= rem_net - 1;
                let ev = (r_bit / 9) as u8 + 1;
                let log = ((r_bit / 3) % 3) as u8 + 1;
                let seq = (r_bit % 3) as u8;
                let s_idx = stored_idx(log, seq);
                let max_stamp = if self.same_bytes { 1 } else { 2 };
                for stamp in 1..=max_stamp {
                    let b = (ev << 2) | stamp;
                    let is_new = s.stored[s_idx] == 0;
                    let ok = is_new || s.stored[s_idx] == b;
                    let mut ns = *s;
                    if is_new {
                        ns.stored[s_idx] = b;
                    }
                    ns.answers |= 1u64 << (r_bit * 2 + usize::from(ok));
                    ns.net &= !(1u32 << r_bit);
                    out.push(ns);
                }
            }

            // LoseAnswer(a), Acked(a), Conflict(a), Stale(a)
            let mut rem_ans = s.answers;
            while rem_ans != 0 {
                let a_bit = rem_ans.trailing_zeros() as usize;
                rem_ans &= rem_ans - 1;
                let ok = (a_bit & 1) != 0;
                let r_bit = a_bit >> 1;
                let ev = (r_bit / 9) as u8 + 1;
                let log = ((r_bit / 3) % 3) as u8 + 1;
                let seq = (r_bit % 3) as u8;
                let current = ev == s.next && log == s.log && seq == s.seq;

                // LoseAnswer(a) (also covers Stale(a) when !current)
                {
                    let mut ns = *s;
                    ns.answers &= !(1u64 << a_bit);
                    out.push(ns);
                }

                // Acked(a)
                if ok && current {
                    let mut ns = *s;
                    ns.acked |= 1u8 << (ev - 1);
                    ns.next += 1;
                    ns.seq += 1;
                    ns.tries = 0;
                    ns.answers &= !(1u64 << a_bit);
                    out.push(ns);
                }

                // Conflict(a)
                if !ok && current && s.log < LOGS {
                    let mut ns = *s;
                    ns.log += 1;
                    ns.seq = 0;
                    ns.tries = 0;
                    ns.answers &= !(1u64 << a_bit);
                    out.push(ns);
                }
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            let mut copies = [0u8; N as usize];
            for &v in &s.stored {
                if v != 0 {
                    copies[((v >> 2) - 1) as usize] += 1;
                }
            }
            for &c in &copies {
                if c > 1 {
                    return Err("StoredOnce");
                }
            }
            for (i, &c) in copies.iter().enumerate() {
                if (s.acked & (1u8 << i)) != 0 && c == 0 {
                    return Err("AckedIsStored");
                }
            }
            Ok(())
        }
    }
}

mod extents {
    use super::*;

    const N: u8 = 5;
    const RESET_EVERY: u8 = 2;
    const IN_FLIGHT: u32 = 2;

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub(super) enum Rule {
        Stop,
        Reset,
        Continue,
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub(super) struct State {
        sent: u8,
        base: [u8; N as usize],
        arena: u8,
        stored: u8,
        acked: u8,
        failed: u8,
        reported: u8,
        unknown: u8,
        synced: u8,
    }

    pub(super) struct Extents {
        pub(super) rule: Rule,
        pub(super) hole_blocks: bool,
    }

    impl Extents {
        #[inline]
        fn served(&self, stored: u8, i: u8) -> bool {
            if self.hole_blocks {
                let prefix = (1u8 << (i + 1)) - 1;
                (stored & prefix) == prefix
            } else {
                (stored & (1u8 << i)) != 0
            }
        }
    }

    impl Model for Extents {
        type State = State;

        fn init(&self) -> Vec<State> {
            vec![State {
                sent: 0,
                base: [0, 1, 2, 3, 4],
                arena: N,
                stored: 0,
                acked: 0,
                failed: 0,
                reported: 0,
                unknown: 0,
                synced: 0,
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            let sent_mask = (1u8 << s.sent) - 1;

            // Send
            if s.sent < N
                && (sent_mask & !(s.acked | s.failed)).count_ones() < IN_FLIGHT
                && (self.rule != Rule::Stop || s.reported == 0)
            {
                let b = if s.arena == N || s.sent - s.arena >= RESET_EVERY {
                    s.sent
                } else {
                    s.arena
                };
                let mut ns = *s;
                ns.base[s.sent as usize] = b;
                ns.arena = b;
                ns.sent += 1;
                out.push(ns);
            }

            // SyncOk
            let known = sent_mask & !s.unknown;
            if (self.rule != Rule::Stop || s.reported == 0)
                && s.failed == s.reported
                && (known & !s.acked) == 0
            {
                let mut ns = *s;
                ns.synced = known;
                out.push(ns);
            }

            for i in 0..N {
                let bit = 1u8 << i;

                // Store(i)
                if (sent_mask & !s.stored & bit) != 0 {
                    let mut ns = *s;
                    ns.stored |= bit;
                    out.push(ns);
                }

                // Ack(i)
                if (s.stored & !(s.acked | s.failed) & bit) != 0 {
                    let mut ns = *s;
                    ns.acked |= bit;
                    out.push(ns);
                }

                // Fail(i)
                if (sent_mask & !(s.acked | s.failed) & bit) != 0 {
                    let mut ns = *s;
                    ns.failed |= bit;
                    out.push(ns);
                }

                // Report(i)
                if (s.failed & !s.reported & bit) != 0 {
                    let mut ns = *s;
                    ns.reported |= bit;
                    ns.unknown = sent_mask & !s.synced;
                    if self.rule == Rule::Reset {
                        ns.arena = N;
                    }
                    out.push(ns);
                }
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            for i in 0..N {
                if (s.synced & (1u8 << i)) != 0 {
                    for j in s.base[i as usize]..=i {
                        if !self.served(s.stored, j) {
                            return Err("AckedIsReadable");
                        }
                    }
                }
            }
            for i in 0..s.sent {
                let b = s.base[i as usize];
                if b > i || i - b >= RESET_EVERY {
                    return Err("ArenaIsBounded");
                }
            }
            Ok(())
        }
    }
}

pub fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "client/MC_door",
            spec: "Door",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&door::Door {
                    same_bytes: true,
                    same_key: true,
                })
            },
        },
        Case {
            name: "client/MC_door_new_log",
            spec: "Door",
            source_file: file!(),
            expect: Some("StoredOnce"),
            nightly: false,
            run: || {
                check_safety(&door::Door {
                    same_bytes: true,
                    same_key: false,
                })
            },
        },
        Case {
            name: "client/MC_door_stamped",
            spec: "Door",
            source_file: file!(),
            expect: Some("StoredOnce"),
            nightly: false,
            run: || {
                check_safety(&door::Door {
                    same_bytes: false,
                    same_key: true,
                })
            },
        },
        Case {
            name: "client/MC_extents",
            spec: "Extents",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&extents::Extents {
                    rule: extents::Rule::Stop,
                    hole_blocks: true,
                })
            },
        },
        Case {
            name: "client/MC_extents_continue",
            spec: "Extents",
            source_file: file!(),
            expect: Some("AckedIsReadable"),
            nightly: false,
            run: || {
                check_safety(&extents::Extents {
                    rule: extents::Rule::Continue,
                    hole_blocks: true,
                })
            },
        },
        Case {
            name: "client/MC_extents_reset",
            spec: "Extents",
            source_file: file!(),
            expect: Some("AckedIsReadable"),
            nightly: false,
            run: || {
                check_safety(&extents::Extents {
                    rule: extents::Rule::Reset,
                    hole_blocks: true,
                })
            },
        },
        Case {
            name: "client/MC_extents_reset_served_past_holes",
            spec: "Extents",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&extents::Extents {
                    rule: extents::Rule::Reset,
                    hole_blocks: false,
                })
            },
        },
    ]
}
