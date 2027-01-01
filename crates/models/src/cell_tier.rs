//! Step T (docs/SIMPLIFICATION.md). CellBucket supplies a durable run once confirmed.
//! Here the run holds two distinct one-byte batches of a busy stream and a neighbour's
//! pack. A third append races the pass. It stays hot, outside that snapshot.
//! A decided log entry survives an election. An unfinished pass can still reply to
//! the old leader, but cannot publish its snapshot over a newer floor or tomb.

use crate::checker::{Case, Model, check_safety};

const DATA: [u8; 2] = [17, 29];

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
enum Op {
    Append,
    Stored,
    Expire,
    Delete,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
struct Get {
    version: u8,
    first: usize,
    end: usize,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash)]
struct State {
    decided: Option<Op>,
    appended: u8,
    acked: bool,
    late: bool,
    changed: bool,
    down: bool,
    // One token per pass. A retry also needs a fresh token.
    credit: bool,
    putting: bool,
    stored: bool,
    disk: usize,
    floor: usize,
    tomb: bool,
    // Version zero means no published run. Rewrites pack the surviving suffix
    // starting at offset zero. The quiet stream starts in a stable pack.
    version: u8,
    base: usize, // sequence at byte zero of the current pack
    pack: [u8; 2],
    neighbour: u8,
    lookup: Option<Get>,
    failed: Option<&'static str>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Omit {
    None,
    Confirm,
    StoredFirst,
    Range,
    RemoteFloor,
    KeepCold,
    Retry,
    Ask,
    Split,
    OffPath,
    Fence,
    Recheck,
    Dedup,
    Tomb,
    Refresh,
}

impl Model for Omit {
    type State = State;

    fn init(&self) -> Vec<State> {
        [false, true]
            .map(|credit| State {
                credit,
                ..State::default()
            })
            .into()
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        use Op::*;
        let mut push = |t: State| out.push(t);
        push(State {
            down: !s.down,
            ..*s
        });
        if !s.changed {
            push(State {
                changed: true,
                late: s.putting,
                putting: false,
                ..*s
            });
        }
        if s.appended > 0 && !s.acked && (*self != Self::OffPath || s.credit) {
            push(State { acked: true, ..*s });
        }
        if !s.credit {
            push(State { credit: true, ..*s });
        }
        if s.credit && !s.putting && !s.stored && !s.tomb {
            push(State {
                putting: true,
                credit: false,
                ..*s
            });
        }

        // One slot for the committed but unapplied suffix. The next leader
        // applies that too, before deciding a retry of the same request.
        if let Some(op) = s.decided {
            let mut t = State {
                decided: None,
                ..*s
            };
            match op {
                Append => t.appended += 1,
                Stored => t.stored = true,
                Expire => t.floor += 1,
                Delete => t.tomb = true,
            }
            push(t);
        } else {
            let decide = |op| State {
                decided: Some(op),
                ..*s
            };
            if !s.tomb {
                if s.appended == 0 || *self == Self::Dedup {
                    push(decide(Append));
                }
                if !s.down || *self == Self::Ask {
                    push(decide(Delete));
                }
                if s.floor < s.disk {
                    push(decide(Expire));
                }
            }
            if s.late && !s.down {
                if *self == Self::Fence {
                    push(State {
                        late: false,
                        pack: DATA,
                        version: 1,
                        ..decide(Stored)
                    });
                } else {
                    push(State { late: false, ..*s });
                }
            }
            if s.putting {
                // Timeout or failed read-back. Another pass can try again.
                push(State {
                    putting: false,
                    ..*s
                });
                // A retry may have started while Stored was decided but unapplied.
                if !s.down
                    && (!s.tomb || *self == Self::Tomb)
                    && (!s.stored || *self == Self::Recheck)
                {
                    let mut t = decide(Stored);
                    t.putting = false;
                    t.version = 1;
                    t.pack = DATA;
                    // Pack 0 belongs to the quiet stream alone. Without splitting,
                    // its range shares pack 1 with the two busy batches.
                    t.neighbour = if *self == Self::Split { t.version } else { 0 };
                    push(t);
                    if *self == Self::Confirm {
                        // A torn PUT with a plausible index.
                        t.pack[1] = 0;
                        push(t);
                    }
                }
            }
        }

        if !s.tomb && s.disk < DATA.len() && (s.stored || *self == Self::StoredFirst) {
            push(State {
                disk: s.disk + 1,
                ..*s
            });
        }
        if s.stored && !s.down && s.version < 3 {
            let mut t = *s;
            t.version += 1;
            // Compaction takes a suffix of the actual pack, including when
            // this is the second rewrite. A shared pack moves both indexes.
            t.base = if *self == Self::KeepCold {
                s.disk
            } else {
                s.floor
            };
            let drop = t.base - s.base;
            t.pack.copy_within(drop.., 0);
            t.pack[DATA.len() - drop..].fill(0);
            if s.neighbour == s.version {
                t.neighbour = t.version;
            }
            push(t);
        }

        // A GET is for a fixed range. Revalidate it before serving a start
        // read. Cancel on deletion, hand off to the hot path if caught up,
        // or resolve the new cold prefix on the next lookup.
        let current = Get {
            version: s.version,
            first: s.floor,
            end: s.disk,
        };
        if let Some(get) = s.lookup {
            let mut t = State { lookup: None, ..*s };
            if s.tomb || get.first != s.floor || get.end != s.disk {
                if *self == Self::Refresh {
                    return;
                }
            } else if s.down {
                return;
            } else if get.version != s.version {
                if *self == Self::Retry {
                    t.failed = Some("Readable");
                } else {
                    t.lookup = Some(current);
                }
            } else {
                let offset = if *self == Self::Range {
                    get.first
                } else {
                    get.first - s.base
                };
                let n = get.end - get.first;
                if s.pack.get(offset..offset + n) != Some(&DATA[get.first..get.end]) {
                    t.failed = Some("Bytes");
                }
            }
            push(t);
        } else if !s.tomb && s.floor < s.disk && !s.down {
            let first = if *self == Self::RemoteFloor {
                s.disk
            } else {
                s.floor
            };
            push(State {
                lookup: Some(Get { first, ..current }),
                ..*s
            });
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if let Some(e) = s.failed {
            return Err(e);
        }
        // An invalidated GET must be releasable even during an outage.
        if let Some(get) = s.lookup
            && (s.tomb || get.first != s.floor || get.end != s.disk)
        {
            let mut steps = Vec::new();
            self.next(s, &mut steps);
            if !steps.contains(&State { lookup: None, ..*s }) {
                return Err("Stale");
            }
        }
        if s.appended > 1 {
            return Err("Once");
        }
        // Packs are immutable. Moving the quiet range to a rewrite (2 or 3)
        // means we rewrote its bytes for another stream.
        if s.neighbour > 1 {
            return Err("Separate");
        }
        if s.disk > 0 && !s.stored {
            return Err("Stored");
        }
        if s.base > s.floor {
            return Err("Cold");
        }
        if s.stored && s.pack[..DATA.len() - s.base] != DATA[s.base..] {
            return Err("Whole");
        }
        Ok(())
    }

    fn check_step(&self, before: &State, after: &State) -> Result<(), &'static str> {
        if before.tomb && after.decided == Some(Op::Stored) {
            return Err("Deleted");
        }
        if before.lookup.is_none() && after.lookup.is_some_and(|get| get.first != before.floor) {
            return Err("Start");
        }
        if before.decided.is_none() && after.decided == Some(Op::Delete) && before.down {
            return Err("Refuse");
        }
        if after.version < before.version || after.base < before.base {
            return Err("Leader");
        }
        // Even when no more tokens arrive, an applied append can answer now.
        if after.appended != 0 && !after.acked {
            let mut steps = Vec::new();
            self.next(after, &mut steps);
            if !steps.iter().any(|t| t.acked) {
                return Err("Ack");
            }
        }
        Ok(())
    }
}

pub fn cases() -> Vec<Case> {
    macro_rules! case {
        ($rule:ident, $expect:expr) => {
            Case {
                name: concat!("cell_tier/MC_", stringify!($rule)),
                spec: "CellTier",
                source_file: file!(),
                expect: $expect,
                nightly: false,
                run: || check_safety(&Omit::$rule),
            }
        };
    }
    vec![
        case!(None, None),
        case!(Confirm, Some("Whole")),
        case!(StoredFirst, Some("Stored")),
        case!(Range, Some("Bytes")),
        case!(KeepCold, Some("Cold")),
        case!(RemoteFloor, Some("Start")),
        case!(Retry, Some("Readable")),
        case!(Ask, Some("Refuse")),
        case!(Split, Some("Separate")),
        case!(OffPath, Some("Ack")),
        case!(Fence, Some("Deleted")),
        case!(Tomb, Some("Deleted")),
        case!(Refresh, Some("Stale")),
        case!(Recheck, Some("Leader")),
        case!(Dedup, Some("Once")),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    // A counterexample alone cannot tell us that a transition has gone missing.
    // Pin the breadth-first search up to each witness, as in cell_bucket.
    #[test]
    fn each_rule_has_its_counterexample_and_search_bound() {
        a_pass_can_time_out_and_an_old_reply_is_discarded();
        a_cold_read_finishes_or_releases_its_lookup();
        let cases = cases();
        let bounds = [
            31_632, 128, 24, 4_701, 321, 190, 984, 13, 191, 15, 161, 110, 549, 458, 141,
        ];
        assert_eq!(cases.len(), bounds.len());
        for (case, bound) in cases.iter().zip(bounds) {
            let result = (case.run)();
            assert_eq!(result.violated, case.expect, "{}", case.name);
            assert_eq!(result.distinct, bound, "{}", case.name);
        }
    }

    fn steps(s: State) -> Vec<State> {
        let mut out = Vec::new();
        Omit::None.next(&s, &mut out);
        out
    }

    // Other paths reach the same states, so counts alone cannot check these edges.
    fn a_pass_can_time_out_and_an_old_reply_is_discarded() {
        let idle = State::default();
        let tomb = State { tomb: true, ..idle };
        let late = State {
            late: true,
            changed: true,
            ..tomb
        };
        let stale = State {
            decided: Some(Op::Stored),
            pack: DATA,
            version: 1,
            late: false,
            ..late
        };
        let mut unfenced = Vec::new();
        Omit::Fence.next(&late, &mut unfenced);
        assert!(unfenced.contains(&stale));
        assert_eq!(Omit::None.check_step(&late, &stale), Err("Deleted"));
        let sending = State {
            putting: true,
            ..idle
        };
        assert!(steps(sending).contains(&idle));
        let elected = State {
            changed: true,
            late: true,
            ..idle
        };
        assert!(steps(sending).contains(&elected));
        assert!(steps(elected).contains(&State {
            late: false,
            ..elected
        }));
    }

    fn a_cold_read_finishes_or_releases_its_lookup() {
        let reading = State {
            stored: true,
            version: 1,
            pack: DATA,
            disk: DATA.len(),
            lookup: Some(Get {
                version: 1,
                first: 0,
                end: DATA.len(),
            }),
            ..State::default()
        };
        let done = State {
            lookup: None,
            ..reading
        };
        assert!(steps(reading).contains(&done));
        let expired = State {
            floor: DATA.len(),
            ..reading
        };
        assert!(steps(expired).contains(&State {
            lookup: None,
            ..expired
        }));
        let shifted = State {
            floor: 1,
            ..reading
        };
        assert!(steps(shifted).contains(&State {
            lookup: None,
            ..shifted
        }));
        let deleted = State {
            tomb: true,
            ..reading
        };
        assert_eq!(Omit::Refresh.check_inv(&deleted, true), Err("Stale"));
        assert_eq!(Omit::Refresh.check_inv(&shifted, true), Err("Stale"));
        assert!(steps(deleted).contains(&State { tomb: true, ..done }));
    }
}
