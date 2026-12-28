//! `CellMost`: a cell takes no more tenants than the signed file of the node that is asked allows
//! (docs/runbooks/entitlement.md). Each node has a file of its own,
//! which an operator replaces when they like; one that expired allows none more. What a node makes of its file is the `Entitlement`
//! model's. The code is `Own::logs` and `Tenants::{apply, capped}` in crates/cell/src/tenants.rs.
//!   - `Same`: nodes that applied the same hold the same tenants.
//!   - `Within`: a tenant is made only where there are fewer than the file said.
//!   - `Room`: none is refused for that but where there are as many; and an id that is only kept from being
//!     used again (a restore of a deleted tenant's) takes no room.
//!   - `Again`: who asks again for a tenant that is there is told that, and not that there are too many.
//!   - `Serves`: nothing else is refused for it: not a key, nor a delete.
//!
//!   The rules:
//!   - `in_entry`: what the file said is in the entry: the others' may say something else by then.
//!   - `at_apply`: it is ruled on as the entry is applied: two under way at once would both be let in.
//!   - `restores`: a restore that makes a tenant is ruled on as a create is.
//!   - `asked_first`: what the tenancy itself says no to is told so.
//!   - `net`: by what the command came to, which is whether there is a tenant more.
//!   - `creates_only`: only what makes a tenant has it.

use crate::checker::{Case, CheckResult, Model, check_safety};

const IDS: u8 = 2;
const NODES: usize = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum What {
    Create,
    /// `Command::Restore` of a tenant with its keys.
    Restore,
    /// And of a deleted one's id: it is made and deleted.
    Gone,
    Delete,
    /// Any other command about a tenant.
    Key,
}
use What::*;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Entry {
    what: What,
    id: u8,
    /// What the file of the node that was asked said.
    most: u8,
}

/// The ids that a node has, and those that were deleted, a bit each.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Ids {
    here: u8,
    gone: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Node {
    applied: u8,
    ids: Ids,
    file: u8,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct State {
    log: Vec<Entry>,
    nodes: [Node; NODES],
    broke: Option<&'static str>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Said {
    Done,
    /// The tenancy's own no: it exists, or it does not.
    No,
    Over,
}

struct Most {
    entries: usize,
    in_entry: bool,
    at_apply: bool,
    restores: bool,
    asked_first: bool,
    net: bool,
    creates_only: bool,
}

const RULES: Most = Most {
    entries: 4,
    in_entry: true,
    at_apply: true,
    restores: true,
    asked_first: true,
    net: true,
    creates_only: true,
};

impl Ids {
    /// the edition's `State::apply`, which knows of no limit.
    fn apply(&mut self, what: What, id: u8) -> Said {
        let id = 1 << id;
        let new = (self.here | self.gone) & id == 0;
        match what {
            Create | Restore if new => self.here |= id,
            Gone if new => self.gone |= id,
            Delete if self.here & id > 0 => {
                self.here &= !id;
                self.gone |= id;
            }
            Key if self.here & id > 0 => {}
            _ => return Said::No,
        }
        Said::Done
    }

    fn count(&self) -> u8 {
        self.here.count_ones() as u8
    }
}

impl Most {
    /// What a node makes of a command that it holds to `most` (`Tenants::capped`).
    fn capped(&self, ids: &mut Ids, e: Entry, most: u8) -> Said {
        let ruled = match e.what {
            Create => true,
            Restore | Gone => self.restores,
            Delete | Key => !self.creates_only,
        };
        if !ruled || ids.count() < most {
            return ids.apply(e.what, e.id);
        }
        let mut then = *ids;
        let said = then.apply(e.what, e.id);
        let more = match e.what {
            Create | Restore => then.count() > ids.count() || !self.asked_first,
            Gone => said == Said::Done && !self.net,
            Delete | Key => said == Said::Done,
        };
        if more {
            return Said::Over;
        }
        *ids = then;
        said
    }

    fn apply(&self, n: &mut Node, e: Entry) -> Option<&'static str> {
        n.applied += 1;
        let was = n.ids;
        // (the file that ruled on it, whosever it was: that they differ is `Same`'s to find)
        let most = if self.in_entry { e.most } else { n.file };
        let said = match self.at_apply {
            true => self.capped(&mut n.ids, e, most),
            false => n.ids.apply(e.what, e.id),
        };
        // what it is to come to, said of each kind by itself
        let there = (was.here | was.gone) >> e.id & 1 > 0;
        match (said, e.what) {
            (Said::Done, Create | Restore) if was.count() >= most => Some("Within"),
            (Said::Over, Delete | Key) => Some("Serves"),
            (Said::Over, _) if there => Some("Again"),
            (Said::Over, Gone) => Some("Room"),
            (Said::Over, _) if was.count() < most => Some("Room"),
            _ => None,
        }
    }
}

impl Model for Most {
    type State = State;

    fn init(&self) -> Vec<State> {
        let node = Node {
            applied: 0,
            ids: Ids::default(),
            file: 1,
        };
        vec![State {
            log: vec![],
            nodes: [node; NODES],
            broke: None,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for (at, n) in s.nodes.iter().enumerate() {
            // the operator replaces its file, or it expires
            for file in (0..IDS).filter(|&f| f != n.file) {
                let mut ns = s.clone();
                ns.nodes[at].file = file;
                out.push(ns);
            }
            if s.log.len() < self.entries {
                for (what, id) in [Create, Restore, Gone, Delete, Key]
                    .into_iter()
                    .flat_map(|w| (0..IDS).map(move |id| (w, id)))
                {
                    let most = n.file;
                    let e = Entry { what, id, most };
                    // (without `at_apply` the node rules on it here, by what it has applied)
                    if !self.at_apply && self.capped(&mut n.ids.clone(), e, most) == Said::Over {
                        continue;
                    }
                    let mut ns = s.clone();
                    ns.log.push(e);
                    out.push(ns);
                }
            }
            if let Some(&e) = s.log.get(n.applied as usize) {
                let mut ns = s.clone();
                ns.broke = self.apply(&mut ns.nodes[at], e);
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        let [a, b] = s.nodes;
        if a.applied == b.applied && a.ids != b.ids {
            return Err("Same");
        }
        s.broke.map_or(Ok(()), Err)
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_most/", $name),
            spec: "CellMost",
            source_file: file!(),
            expect: $expect,
            nightly: $nightly,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    cases! {
        "MC_most", None, false, RULES;
        "MC_most_by_own_file", Some("Same"), false, Most { in_entry: false, ..RULES };
        "MC_most_let_in", Some("Within"), false, Most { at_apply: false, ..RULES };
        "MC_most_restored", Some("Within"), false, Most { restores: false, ..RULES };
        "MC_most_told_wrong", Some("Again"), false, Most { asked_first: false, ..RULES };
        "MC_most_of_deleted", Some("Room"), false, Most { net: false, ..RULES };
        "MC_most_of_all", Some("Serves"), false, Most { creates_only: false, ..RULES };
    }
}

/// Why: with ids that are all alike a wrong step here goes through as many states as the right one, and the
/// rules would be shown for a tenancy that is not the code's.
#[test]
fn ids_are_as_the_tenancy_has_them() {
    let of = |here, gone| Ids { here, gone };
    // (id 0 is there, id 1 is not, or was deleted)
    let steps = [
        (of(1, 0), Create, 1, Said::Done, of(3, 0)),
        (of(1, 0), Restore, 1, Said::Done, of(3, 0)),
        (of(1, 0), Gone, 1, Said::Done, of(1, 2)),
        (of(1, 0), Delete, 1, Said::No, of(1, 0)),
        (of(1, 0), Key, 1, Said::No, of(1, 0)),
        (of(1, 0), Create, 0, Said::No, of(1, 0)),
        (of(1, 0), Restore, 0, Said::No, of(1, 0)),
        (of(1, 0), Gone, 0, Said::No, of(1, 0)),
        (of(1, 0), Key, 0, Said::Done, of(1, 0)),
        (of(3, 0), Delete, 0, Said::Done, of(2, 1)),
        (of(1, 2), Delete, 0, Said::Done, of(0, 3)),
        (of(1, 2), Create, 1, Said::No, of(1, 2)),
        (of(1, 2), Gone, 1, Said::No, of(1, 2)),
        (of(1, 2), Delete, 1, Said::No, of(1, 2)),
    ];
    for (was, what, id, said, then) in steps {
        let mut ids = was;
        assert_eq!(
            (ids.apply(what, id), ids),
            (said, then),
            "{was:?} {what:?} {id}"
        );
    }
}

/// The model's own check: a full cell says "over the limit" of a tenant it has, whichever it is.
#[test]
fn over_of_a_tenant_there_is_again() {
    let rules = Most {
        asked_first: false,
        ..RULES
    };
    for id in [0, 1] {
        let mut node = Node {
            applied: 0,
            ids: Ids {
                here: 1 << id,
                gone: 0,
            },
            file: 1,
        };
        let entry = Entry {
            what: Create,
            id,
            most: 1,
        };
        assert_eq!(rules.apply(&mut node, entry), Some("Again"), "{id}");
    }
}
