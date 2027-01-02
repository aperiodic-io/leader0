//! `CellGroups`: a tenant's class says how many reader groups may hold positions in its streams
//! (`position_groups_max`). The code is `Table::{full, make_clean, commit, sweep}` in crates/cell/src/table.rs, which
//! counts them as positions are applied. A position that is past its stream's age is held no more (`expired`), and
//! a node takes it from its memory when it comes to it (`sweep`), or as it starts again from a snapshot, which has none of
//! those: so each node holds others that are past their age. (One is enough here: nodes meet in the log
//! alone. What it says is held against one that never sweeps nor starts again.)
//!   - `Same`: a node holds the positions that every other does which applied the same.
//!   - `Within`: a group is let in only where there are fewer than the class says.
//!   - `GoesOn`: and one that holds a position always goes on, if the class came to say fewer too.
//!   - `Room`: none is refused but for as many that hold one.
//!
//!   The rules:
//!   - `at_apply`: a commit is ruled on as its entry is applied, and not as a node takes it from a
//!     client: two that are under way at once would both be let in. (Nor there too: a node that is behind
//!     would refuse a group that holds one.)
//!   - `live`: what is past its age is not counted, though the node has it still: it lets go of the
//!     tenant's first (`make_clean`).
//!   - `again`: once more after each entry that may have made some so. (Not at each commit: a client would
//!     have the node go through them all as often as it likes.)
//!   - `holders`: a group that holds one is not asked whether there is room.
//!   - `anew`: a node that starts from a snapshot counts what it has.
//!
//! The bytes that the positions of one name's streams take have a bound too (`Table::room`), which is here a number of
//! positions (`bytes`). One is not asked about if it is there already; and the node lets go of what is past its age only
//! as the bound would refuse one, for that is costly, and what it counts till then is no less than what is held.
//!   - `there`: a position that is past its age is not there already, though the node has it still.
//!
//! The positions of all names have such a bound too (`MOST_HELD_ALL`, `Table::room`), by the same rules: the one name
//! here stands for all of them, and the node lets go of what is past its age, of every name, only as it would refuse one.

use crate::checker::{Case, CheckResult, Model, check_safety};

const GROUPS: usize = 3;
const STREAMS: usize = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Entry {
    Commit(u8, u8),
    /// All that was committed before is past its age now.
    Age,
    /// What the class says from here on.
    Max(u8),
}

/// What a node made of the entries it applied.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct Node {
    applied: u8,
    /// The entry that each position was committed by (from 1 on), 0 if there is none.
    rows: [[u8; STREAMS]; GROUPS],
    /// How many of them each group has: what the code keeps, not to go through them all.
    count: [u8; GROUPS],
    /// It has none that is past its age, as far as it knows (`Groups::clean` there).
    clean: bool,
    floor: u8,
    max: u8,
    broke: Option<&'static str>,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct State {
    log: Vec<Entry>,
    node: Node,
}

struct Groups {
    entries: usize,
    at_apply: bool,
    live: bool,
    again: bool,
    holders: bool,
    anew: bool,
    bytes: bool,
    there: bool,
}

const RULES: Groups = Groups {
    entries: 6,
    at_apply: true,
    live: true,
    again: true,
    holders: true,
    anew: true,
    bytes: false,
    there: true,
};

const BYTES: Groups = Groups {
    bytes: true,
    ..RULES
};

impl Node {
    fn new() -> Node {
        Node {
            applied: 0,
            rows: Default::default(),
            count: Default::default(),
            clean: false,
            floor: 0,
            max: 1,
            broke: None,
        }
    }

    /// Whether group `g` holds a position, in truth.
    fn has(&self, g: usize) -> bool {
        self.rows[g].iter().any(|&at| at > self.floor)
    }

    /// Those that are held, in truth.
    fn held(&self) -> [[u8; STREAMS]; GROUPS] {
        self.rows
            .map(|r| r.map(|at| if at > self.floor { at } else { 0 }))
    }

    fn sweep(&mut self) {
        for (g, row) in self.rows.iter_mut().enumerate() {
            for at in row.iter_mut().filter(|at| (1..=self.floor).contains(*at)) {
                *at = 0;
                self.count[g] = self.count[g].saturating_sub(1);
            }
        }
    }
}

impl Groups {
    /// Whether a commit of group `g` is taken, as the node counts.
    fn takes(&self, n: &mut Node, g: usize, s: usize) -> bool {
        if self.bytes {
            let from = if self.there { n.floor } else { 0 };
            let full = |n: &Node| n.count.iter().sum::<u8>() >= n.max;
            if self.holders && n.rows[g][s] > from || !full(n) {
                return true;
            }
            if self.live && !n.clean {
                n.sweep();
                n.clean = true;
            }
            return !full(n);
        }
        if self.live && !n.clean {
            n.sweep();
            n.clean = true;
        }
        let holds = |g: usize| n.count[g] > 0;
        self.holders && holds(g) || (0..GROUPS).filter(|&g| holds(g)).count() < n.max as usize
    }

    fn apply(&self, n: &mut Node, e: Entry) {
        n.applied += 1;
        match e {
            Entry::Age => {
                n.floor = n.applied - 1;
                n.clean &= !self.again;
            }
            Entry::Max(max) => n.max = max,
            Entry::Commit(g, s) => {
                let (g, s) = (g as usize, s as usize);
                let held = match self.bytes {
                    true => n.held().iter().flatten().filter(|&&at| at > 0).count(),
                    false => (0..GROUPS).filter(|&o| n.has(o)).count(),
                };
                let room = held < n.max as usize;
                let has = if self.bytes {
                    n.rows[g][s] > n.floor
                } else {
                    n.has(g)
                };
                if self.at_apply && !self.takes(n, g, s) {
                    n.broke = match (has, room) {
                        (true, _) => Some("GoesOn"),
                        (_, true) => Some("Room"),
                        _ => n.broke,
                    };
                    return;
                }
                if !has && !room {
                    n.broke = Some("Within");
                }
                n.count[g] += (n.rows[g][s] == 0) as u8;
                n.rows[g][s] = n.applied;
            }
        }
    }

    /// One that neither swept nor started again, after the first `n` entries.
    fn other(&self, log: &[Entry]) -> Node {
        let mut n = Node::new();
        log.iter().for_each(|&e| self.apply(&mut n, e));
        n
    }
}

impl Model for Groups {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            log: vec![],
            node: Node::new(),
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.log.len() < self.entries {
            let mut put = |e| {
                let mut ns = s.clone();
                ns.log.push(e);
                out.push(ns);
            };
            // (without `at_apply` the node rules on it here, by what it has applied)
            let takes = |g, at| self.at_apply || self.takes(&mut s.node.clone(), g, at);
            for (g, at) in (0..GROUPS).flat_map(|g| (0..STREAMS).map(move |at| (g, at))) {
                if takes(g, at) {
                    put(Entry::Commit(g as u8, at as u8));
                }
            }
            put(Entry::Age);
            (1..3).for_each(|max| put(Entry::Max(max)));
        }
        let mut node = |f: &dyn Fn(&mut Node)| {
            let mut ns = s.clone();
            f(&mut ns.node);
            out.push(ns);
        };
        if let Some(&e) = s.log.get(s.node.applied as usize) {
            node(&|n| self.apply(n, e));
        }
        node(&|n| n.sweep());
        node(&|n| {
            n.rows = n.held();
            let has = |r: [u8; STREAMS]| r.iter().filter(|&&at| at > 0).count() as u8;
            n.count = n.rows.map(|r| if self.anew { has(r) } else { 0 });
            n.clean = false;
        });
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        let other = self.other(&s.log[..s.node.applied as usize]);
        if other.held() != s.node.held() {
            return Err("Same");
        }
        s.node.broke.map_or(Ok(()), Err)
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_groups/", $name),
            spec: "CellGroups",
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
        "MC_groups", None, false, RULES;
        "MC_bytes", None, false, BYTES;
        "Nightly_bytes", None, true, Groups { entries: 7, ..BYTES };
        "MC_bytes_let_in", Some("Within"), false, Groups { at_apply: false, ..BYTES };
        "MC_bytes_past_age", Some("Room"), false, Groups { live: false, ..BYTES };
        "MC_bytes_counted_once", Some("Room"), false, Groups { again: false, ..BYTES };
        "MC_bytes_held_up", Some("GoesOn"), false, Groups { holders: false, ..BYTES };
        "MC_bytes_not_counted", Some("Same"), false, Groups { anew: false, ..BYTES };
        "MC_bytes_there", Some("Within"), false, Groups { there: false, ..BYTES };
        "Nightly_groups", None, true, Groups { entries: 7, ..RULES };
        "MC_groups_let_in", Some("Within"), false, Groups { at_apply: false, ..RULES };
        "MC_groups_past_age", Some("Room"), false, Groups { live: false, ..RULES };
        "MC_groups_counted_once", Some("Room"), false, Groups { again: false, ..RULES };
        "MC_groups_held_up", Some("GoesOn"), false, Groups { holders: false, ..RULES };
        "MC_groups_not_counted", Some("Same"), false, Groups { anew: false, ..RULES };
    }
}
