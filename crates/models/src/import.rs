//! Importing a log into another cluster (modelled before it is built): an operator suspended the
//! log's prefix in both clusters (the Suspend model), copies what the source holds of it to each
//! of the target's nodes, and lifts the target's suspension. Its writers and readers go on there.
//!
//! The source's log is one of five: some of it gone with retention, a gap in it that its writer
//! has yet to fill (what is past it was acknowledged all the same), both, all of it gone, or some
//! of what its nodes dropped still held by its object store. A log of an older epoch was deleted
//! in the source, and its writer sends a batch of it again. A reader's position is copied too, by
//! a run that may die with that request on its way.
//!
//! Actions: `Batches`, `Begins`, `Floors` (a request of the importer to one node, answered:
//! `LocalNode::import`), `Open` (the target's suspension is lifted), `Repair` (a node takes a
//! batch it lacks from the other), `Crash` (what the node had not on disk is gone), `Fill`,
//! `Next` and `Again` (its writers: the gap's batch, the log's next, the deleted one's), `Move`
//! (its reader commits a position past the copied one) and `Late` (the dead run's position arrives).
//!
//! Invariants, of an open target whose nodes have repaired what they can:
//! - `Whole`: every batch the source holds is on every node.
//! - `Reads`: a reader from the start reads up to the log's end, or to a gap the source has too.
//! - `Taken`: the gap's batch is taken from its writer.
//! - `Deleted`: nothing of the deleted log is stored.
//! - `Position`: the reader's position is where it committed it.
//!
//! Its rules, a switch each:
//! - `past_gap`: the log is copied as repair does, and not as a reader reads it. Off: what is past
//!   a gap stays behind.
//! - `begins`: each node is told where the log begins. Off: a reader waits for what is gone.
//! - `batches_first`: and is told so once it has the batches. Off: what the object store holds is
//!   refused as gone.
//! - `gap_stays`: it begins where the source's log is whole from, and not at the first batch the
//!   source holds. Off: a gap is taken for gone, and its writer refused.
//! - `every`: every node is told, as no repair says it. Off: the other's readers wait.
//! - `on_disk`: a node answers once that is on disk. Off: a node that starts again forgot it.
//! - `floors`: the source's deletes are copied. Off: a deleted log's batch comes back.
//! - `token`: a request goes only into its own run's suspension. Off: a dead run's position arrives
//!   once the target is open, and takes the reader back.
//!
//! Abstracted: accept times (a unit test's), an owner's copy (the OwnedSettle model's hand-off).

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 2;
/// The source's logs: gone from its nodes below, and the batches held (a bit each) of 0, 1 and 2
/// (one below that is its object store's).
const SOURCES: [(u8, u8); 5] = [(1, 0b110), (0, 0b101), (1, 0b100), (3, 0), (2, 0b110)];
/// The log's next batch once the target is open.
const NEXT: u8 = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Node {
    /// The log's batches, on disk as they are answered.
    held: u8,
    /// Gone below, as the node goes by it and as its disk has it.
    gone: u8,
    gone_disk: u8,
    /// The deleted log: its floor, and its batch.
    floor: bool,
    old: bool,
    /// What the importer has the node's answer for.
    batches: bool,
    begins: bool,
    floors: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    source: u8,
    node: [Node; NODES],
    open: bool,
    crashes: u8,
    /// Its writers' batches acknowledged in the target, and one refused.
    acked: u8,
    refused: bool,
    /// A dead run's request on its way; the reader committed a position; and was taken back.
    late: bool,
    moved: bool,
    back: bool,
}

#[derive(Clone, Copy)]
struct Import {
    past_gap: bool,
    begins: bool,
    batches_first: bool,
    gap_stays: bool,
    every: bool,
    on_disk: bool,
    floors: bool,
    token: bool,
}

const ON: Import = Import {
    past_gap: true,
    begins: true,
    batches_first: true,
    gap_stays: true,
    every: true,
    on_disk: true,
    floors: true,
    token: true,
};

/// How far a log is whole: up to the first batch that is neither held nor gone.
fn whole(gone: u8, held: u8) -> u8 {
    (0..=NEXT)
        .find(|&q| q >= gone && held & (1 << q) == 0)
        .unwrap_or(NEXT + 1)
}

impl Import {
    /// Whether what the importer has to be answered is, by node `i`.
    fn done(&self, i: usize, n: &Node) -> bool {
        let told = !self.begins || n.begins || (!self.every && i > 0);
        n.batches && told && (n.floors || !self.floors)
    }

    /// A write of batch `q` that node `i` takes, or refuses as gone (`Store::reserve`).
    fn write(&self, s: &State, i: usize, q: u8) -> State {
        let mut ns = *s;
        if q < s.node[i].gone {
            ns.refused = true;
        } else {
            ns.node[i].held |= 1 << q;
            ns.acked |= 1 << q;
        }
        ns
    }
}

impl Model for Import {
    type State = State;

    fn init(&self) -> Vec<State> {
        (0..SOURCES.len() as u8)
            .map(|source| State {
                source,
                node: [Node::default(); NODES],
                open: false,
                crashes: 1,
                acked: 0,
                refused: false,
                late: true,
                moved: false,
                back: false,
            })
            .collect()
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let (gone, held) = SOURCES[s.source as usize];
        for i in 0..NODES {
            let n = s.node[i];
            let mut to = |n: Node| {
                let mut ns = *s;
                ns.node[i] = n;
                out.push(ns);
            };
            if !s.open {
                // Batches
                if !n.batches {
                    let read = match self.past_gap {
                        true => held,
                        false => held & ((1 << whole(gone, held)) - 1),
                    };
                    let read = read & !((1 << n.gone) - 1);
                    to(Node {
                        held: n.held | read,
                        batches: true,
                        ..n
                    });
                }
                // Begins
                if self.begins
                    && !n.begins
                    && (self.every || i == 0)
                    && (n.batches || !self.batches_first)
                {
                    let begin = match self.gap_stays {
                        true => gone,
                        false => (held.trailing_zeros() as u8).min(NEXT),
                    };
                    let gone_disk = if self.on_disk { begin } else { n.gone_disk };
                    to(Node {
                        gone: begin,
                        gone_disk,
                        begins: true,
                        ..n
                    });
                }
                // Floors
                if self.floors && !n.floors {
                    to(Node {
                        floor: true,
                        floors: true,
                        ..n
                    });
                }
            }
            // Repair
            let theirs = s.node[1 - i];
            let lacks = theirs.held & !n.held & !((1 << n.gone) - 1);
            if lacks != 0 || (theirs.old && !n.old && !n.floor) {
                to(Node {
                    held: n.held | lacks,
                    old: n.old || (theirs.old && !n.floor),
                    ..n
                });
            }
            // Crash
            if s.crashes > 0 {
                let mut ns = *s;
                ns.crashes -= 1;
                ns.node[i].gone = n.gone_disk;
                out.push(ns);
            }
            if s.open {
                // Fill, Next
                for q in [1, NEXT] {
                    if q >= gone && held & (1 << q) == 0 && s.acked & (1 << q) == 0 && !s.refused {
                        out.push(self.write(s, i, q));
                    }
                }
                // Again
                if !n.floor && !n.old {
                    let mut ns = *s;
                    ns.node[i].old = true;
                    out.push(ns);
                }
            }
        }
        // Move, Late
        if s.open && !s.moved {
            out.push(State { moved: true, ..*s });
        }
        if s.late {
            let back = s.moved && !self.token;
            out.push(State {
                late: false,
                back,
                ..*s
            });
        }
        // Open
        if !s.open && s.node.iter().enumerate().all(|(i, n)| self.done(i, n)) {
            out.push(State { open: true, ..*s });
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if !s.open {
            return Ok(());
        }
        let (gone, held) = SOURCES[s.source as usize];
        if s.refused {
            return Err("Taken");
        }
        if s.node.iter().any(|n| n.old) {
            return Err("Deleted");
        }
        if s.back {
            return Err("Position");
        }
        let both = s.node[0].held | s.node[1].held;
        if held & !both != 0 {
            return Err("Whole");
        }
        // (as a node reads once it has repaired: what is on neither comes from no repair)
        let end = whole(gone, held | s.acked);
        match s.node.iter().any(|n| whole(n.gone, both) < end) {
            true => Err("Reads"),
            false => Ok(()),
        }
    }
}

fn run(m: Import) -> CheckResult {
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "Import",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("import/MC_import", None, || run(ON)),
        case("import/MC_import_as_a_reader", Some("Whole"), || {
            run(Import {
                past_gap: false,
                ..ON
            })
        }),
        case("import/MC_import_untold", Some("Reads"), || {
            run(Import {
                begins: false,
                ..ON
            })
        }),
        case("import/MC_import_begin_first", Some("Whole"), || {
            run(Import {
                batches_first: false,
                ..ON
            })
        }),
        case("import/MC_import_late", Some("Position"), || {
            run(Import { token: false, ..ON })
        }),
        case("import/MC_import_gap_gone", Some("Taken"), || {
            run(Import {
                gap_stays: false,
                ..ON
            })
        }),
        case("import/MC_import_one_node", Some("Reads"), || {
            run(Import { every: false, ..ON })
        }),
        case("import/MC_import_in_memory", Some("Reads"), || {
            run(Import {
                on_disk: false,
                ..ON
            })
        }),
        case("import/MC_import_no_floors", Some("Deleted"), || {
            run(Import {
                floors: false,
                ..ON
            })
        }),
    ]
}
