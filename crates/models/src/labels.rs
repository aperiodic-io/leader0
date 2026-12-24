//! Failure domains of three parts, `region/zone/rack`, in a list with placement groups: which
//! nodes of its group a stream is on (`LabelPlace`). At the code: `nodes_by_zone`
//! and `zones_hold` (crates/wire/src/placement.rs).

use crate::checker::{Case, Model, check_safety};

const NODES: usize = 6;
/// Racks are told apart by zone and name: each zone has a rack 0 and a rack 1.
const RACKS: u8 = 2;
const ZONES: u8 = 4;

fn has(set: u8, i: usize) -> bool {
    set & (1 << i) != 0
}

fn members(set: u8) -> impl Iterator<Item = usize> {
    (0..NODES).filter(move |&i| has(set, i))
}

/// One group of six nodes, in every layout over four zones, the last in a region of its own, of
/// two racks each; a stream of two or three copies; and a node that leaves the list. The stream's
/// score of a node is the lower the higher its number: every layout being there, so is every order
/// of scores. A node that joins is one that leaves, read backwards.
///
/// Invariants: `Placed` (a stream is on as many nodes as its class says), `RackLossKeeps` (a rack
/// takes one copy at most), `ZonesUsed` (the copies are in as many zones as they can be),
/// `OneRegion` (and in one region: no write waits for another), `StaysPut` (of a stream's nodes
/// only the one that left is no longer one).
///
/// Rules, a switch each:
/// - `one_region`: a list with a group in two regions is refused. Off: a stream is in both
///   (`OneRegion`).
/// - `zones_first`: each next copy goes to a zone with the fewest of the stream's so far, and
///   there to the node of the highest score. Off: to that of the highest score in any
///   (`ZonesUsed`: a zone takes every copy).
/// - `per_rack`: never to a rack that has one (`RackLossKeeps`).
/// - `whole_path`: a rack is its whole path. Off: its name alone, and rack 1 of two zones is one
///   (`Placed`).
/// - `no_sizes`: of two zones with as few, the one of the higher score. Off: the one with more
///   nodes, which would even the load of zones that are not (`StaysPut`: a node that leaves
///   turns the zones round for streams that were not on it).
struct LabelPlace {
    one_region: bool,
    zones_first: bool,
    per_rack: bool,
    whole_path: bool,
    no_sizes: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// Each node's rack, of all zones': its zone's number times `RACKS`, and its name.
    rack: [u8; NODES],
    copies: u8,
    /// The nodes of the list, and the stream's by it and by the list before.
    listed: u8,
    on: u8,
    was: u8,
}

fn count(of: impl Iterator<Item = u8>) -> u8 {
    of.fold(0u8, |m, x| m | 1 << x).count_ones() as u8
}

impl State {
    fn zone(&self, n: usize) -> u8 {
        self.rack[n] / RACKS
    }

    fn zones(&self, nodes: u8) -> u8 {
        count(members(nodes).map(|n| self.zone(n)))
    }

    fn racks(&self, nodes: u8) -> u8 {
        count(members(nodes).map(|n| self.rack[n]))
    }

    /// How many of `nodes` are in the zone of `n`.
    fn beside(&self, nodes: u8, n: usize) -> usize {
        members(nodes)
            .filter(|&m| self.zone(m) == self.zone(n))
            .count()
    }

    fn regions(&self, nodes: u8) -> u8 {
        count(members(nodes).map(|n| self.zone(n) / (ZONES - 1)))
    }
}

impl LabelPlace {
    /// `placement::nodes_by_zone`.
    fn place(&self, s: &State) -> u8 {
        let mut on = 0u8;
        while on.count_ones() < s.copies as u32 {
            let same = |a: usize, b: usize| match self.whole_path {
                true => s.rack[a] == s.rack[b],
                false => s.rack[a] % RACKS == s.rack[b] % RACKS,
            };
            let free = |&n: &usize| !self.per_rack || members(on).all(|m| !same(m, n));
            let next = members(s.listed & !on).filter(free).min_by_key(|&n| {
                let few = if self.zones_first { s.beside(on, n) } else { 0 };
                let small = if self.no_sizes {
                    0
                } else {
                    NODES - s.beside(s.listed, n)
                };
                (few, small, n)
            });
            let Some(n) = next else { break };
            on |= 1 << n;
        }
        on
    }

    /// Whether a list is taken (`placement::check`, `zones_hold`).
    fn takes(&self, s: &State) -> bool {
        s.racks(s.listed) >= s.copies && (!self.one_region || s.regions(s.listed) == 1)
    }
}

impl Model for LabelPlace {
    type State = State;

    fn init(&self) -> Vec<State> {
        let racks = (RACKS * ZONES) as usize;
        (0..racks.pow(NODES as u32))
            .flat_map(|code| [2, 3].map(|copies| (code, copies)))
            .map(|(code, copies)| State {
                rack: std::array::from_fn(|n| (code / racks.pow(n as u32) % racks) as u8),
                copies,
                listed: (1 << NODES) - 1,
                on: 0,
                was: 0,
            })
            .filter(|s| self.takes(s))
            .collect()
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.on == 0 {
            out.push(State {
                on: self.place(s),
                ..*s
            });
        } else if s.was == 0 {
            // Leave
            out.extend(members(s.listed).filter_map(|n| {
                let listed = s.listed & !(1 << n);
                let ns = State { listed, ..*s };
                self.takes(&ns).then(|| State {
                    on: self.place(&ns),
                    was: s.on,
                    ..ns
                })
            }));
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.on == 0 {
            return Ok(());
        }
        let ok = |holds: bool, name| if holds { Ok(()) } else { Err(name) };
        ok(s.on.count_ones() == s.copies as u32, "Placed")?;
        ok(s.racks(s.on) == s.copies, "RackLossKeeps")?;
        ok(
            s.zones(s.on) == s.zones(s.listed).min(s.copies),
            "ZonesUsed",
        )?;
        ok(s.regions(s.on) == 1, "OneRegion")?;
        ok(s.was & s.listed & !s.on == 0, "StaysPut")
    }
}

const LABELS: LabelPlace = LabelPlace {
    one_region: true,
    zones_first: true,
    per_rack: true,
    whole_path: true,
    no_sizes: true,
};

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "LabelPlace",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("labels/MC_label_place", None, || check_safety(&LABELS)),
        case("labels/MC_label_place_regions", Some("OneRegion"), || {
            check_safety(&LabelPlace {
                one_region: false,
                ..LABELS
            })
        }),
        case("labels/MC_label_place_by_rack", Some("ZonesUsed"), || {
            check_safety(&LabelPlace {
                zones_first: false,
                ..LABELS
            })
        }),
        case(
            "labels/MC_label_place_one_rack",
            Some("RackLossKeeps"),
            || {
                check_safety(&LabelPlace {
                    per_rack: false,
                    ..LABELS
                })
            },
        ),
        case("labels/MC_label_place_rack_name", Some("Placed"), || {
            check_safety(&LabelPlace {
                whole_path: false,
                ..LABELS
            })
        }),
        case("labels/MC_label_place_sizes", Some("StaysPut"), || {
            check_safety(&LabelPlace {
                no_sizes: false,
                ..LABELS
            })
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn placed(m: &LabelPlace, rack: [u8; NODES]) -> Vec<usize> {
        let s = State {
            rack,
            copies: 2,
            listed: (1 << NODES) - 1,
            on: 0,
            was: 0,
        };
        members(m.place(&s)).collect()
    }

    /// Why: a config that must fail shows what its rule is for only if the rule turned off does
    /// what its description says, and not some other wrong thing that fails too.
    #[test]
    fn a_rule_turned_off_places_as_it_says() {
        // (racks 2 and 0 are rack 0 of zones 1 and 0)
        let names = LabelPlace {
            whole_path: false,
            ..LABELS
        };
        let rack = [2, 0, 1, 4, 5, 6];
        assert_eq!(placed(&LABELS, rack), [0, 1]);
        assert_eq!(placed(&names, rack), [0, 2]);
        // (zones 0, 1 and 2 have one node, three and two)
        let sizes = LabelPlace {
            no_sizes: false,
            ..LABELS
        };
        let rack = [0, 2, 3, 2, 4, 5];
        assert_eq!(placed(&LABELS, rack), [0, 1]);
        assert_eq!(placed(&sizes, rack), [1, 4]);
    }
}
