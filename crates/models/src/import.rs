//! Importing a log into another cluster (modelled before it is built): an operator suspended the
//! log's prefix in both clusters (the Suspend model), copies what the source holds of it to each
//! of the target's nodes, and lifts the target's suspension. Its writers and readers go on there.
//!
//! The source's log is one of six: some of it gone with retention, a gap in it that its writer
//! has yet to fill (what is past it was acknowledged all the same), both, in either order (retention
//! goes by when a batch arrived), all of it gone, or some of what its nodes dropped still held by
//! its object store. A log of an older epoch was deleted
//! in the source, and its writer sends a batch of it again. An earlier run of the importer died
//! with a request on its way. The source serves until its own prefix is suspended, for the last
//! copy: the gap's batch may come there meanwhile. One of its nodes takes the gap for gone, since
//! what lay around it went there; the others still take the batch.
//!
//! Actions: `Batches`, `Begins`, `Floors` (a request of the importer to one node, answered:
//! `LocalNode::import`), `Open` (the target's suspension is lifted), `Repair` (a node takes a
//! batch it lacks from the other), `Crash` (what the node had not on disk is gone), `Fill`,
//! `Next` and `Again` (its writers: the gap's batch, the log's next, the deleted one's), `Retry`
//! (the gap's batch is taken in the source, and all is copied once more), `Hold`
//! (the target's prefix, open since, is suspended by a run of something else, which takes it for
//! quiet) and `Late` (the dead run's request arrives).
//!
//! Invariants, of an open target whose nodes have repaired what they can:
//! - `Whole`: every batch the source holds is on every node.
//! - `Reads`: a reader from the start reads up to the log's end, or to a gap the source has too.
//! - `Taken`: the gap's batch is taken from its writer.
//! - `Deleted`: nothing of the deleted log is stored.
//! - `Quiet`: nothing is stored under who holds the prefix now (the Suspend model's).
//!
//! Its rules, a switch each:
//! - `past_gap`: the log is copied as repair does, and not as a reader reads it. Off: what is past
//!   a gap stays behind.
//! - `begins`: each node is told what is gone. Off: a reader waits for it.
//! - `batches_first`: and is told so once it has the batches. Off: what the object store holds is
//!   refused as gone.
//! - `gap_stays`: it is told of each range that is gone, and not that all below the last is. Off: a
//!   gap between them is taken for gone, and its writer refused.
//! - `agreed`: gone is what too few of the source's nodes would still take for an ack. Off: what
//!   one of them says is, and the batch that the others took is refused.
//! - `every`: every node is told, as no repair says it. Off: the other's readers wait.
//! - `on_disk`: a node answers once that is on disk. Off: a node that starts again forgot it.
//! - `floors`: the source's deletes are copied. Off: a deleted log's batch comes back.
//! - `token`: a request goes only into its own run's suspension. Off: a dead run's arrives
//!   under a later one that copies or compares what the prefix holds.
//!
//! Abstracted: accept times (a unit test's); an owner's copy (the OwnedSettle model's hand-off); a
//! reader's position, which is a join, so one copied late moves nothing back (the Resume model).

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 2;
/// The source's logs: which of the batches 0, 1 and 2 (a bit each) its nodes dropped, and which it
/// holds (one that is both is its object store's).
const SOURCES: [(u8, u8); 6] = [
    (0b001, 0b110),
    (0, 0b101),
    (0b001, 0b100),
    (0b100, 0b001),
    (0b111, 0),
    (0b011, 0b110),
];
/// The log's next batch once the target is open.
const NEXT: u8 = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Node {
    /// The log's batches, on disk as they are answered.
    held: u8,
    /// The batches that are gone, as the node goes by it and as its disk has it.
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
    /// The gap's batch came to the source.
    retried: bool,
    /// Its writers' batches acknowledged in the target, and one refused.
    acked: u8,
    refused: bool,
    /// A dead run's request on its way; another run holds the prefix;
    /// and the request was stored under it.
    late: bool,
    other: bool,
    broken: bool,
}

#[derive(Clone, Copy)]
struct Import {
    past_gap: bool,
    begins: bool,
    batches_first: bool,
    gap_stays: bool,
    agreed: bool,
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
    agreed: true,
    every: true,
    on_disk: true,
    floors: true,
    token: true,
};

/// How far a log is whole: up to the first batch that is neither held nor gone.
fn whole(gone: u8, held: u8) -> u8 {
    (0..=NEXT)
        .find(|&q| (gone | held) & (1 << q) == 0)
        .unwrap_or(NEXT + 1)
}

impl State {
    /// What of the log is gone in the source, and what it holds.
    fn source(&self) -> (u8, u8) {
        let (gone, held) = SOURCES[self.source as usize];
        (gone, held | (self.retried as u8) << 1)
    }

    /// The gap's batch is neither there nor gone.
    fn gap(&self) -> bool {
        let (gone, held) = self.source();
        (gone | held) & 0b10 == 0
    }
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
        if s.node[i].gone & (1 << q) != 0 {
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
                retried: false,
                acked: 0,
                refused: false,
                late: true,
                other: false,
                broken: false,
            })
            .collect()
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let (gone, held) = s.source();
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
                        false => held & !(u8::MAX << whole(gone, held)),
                    };
                    let read = read & !n.gone;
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
                    let told = match self.gap_stays {
                        true if !self.agreed && s.gap() => gone | 0b10,
                        true => gone,
                        false => u8::MAX.checked_shr(gone.leading_zeros()).unwrap_or(0),
                    };
                    let gone_disk = if self.on_disk { told } else { n.gone_disk };
                    to(Node {
                        gone: told,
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
            let lacks = theirs.held & !n.held & !n.gone;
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
                    if (gone | held) & (1 << q) == 0 && s.acked & (1 << q) == 0 && !s.refused {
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
        // Retry
        if !s.open && s.gap() {
            let mut ns = State {
                retried: true,
                ..*s
            };
            for n in &mut ns.node {
                (n.batches, n.begins) = (false, false);
            }
            out.push(ns);
        }
        // Hold, Late
        if s.open && !s.other {
            out.push(State { other: true, ..*s });
        }
        if s.late {
            let broken = s.other && !self.token;
            out.push(State {
                late: false,
                broken,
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
        let (gone, held) = s.source();
        if s.refused {
            return Err("Taken");
        }
        if s.node.iter().any(|n| n.old) {
            return Err("Deleted");
        }
        if s.broken {
            return Err("Quiet");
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
        case("import/MC_import_late", Some("Quiet"), || {
            run(Import { token: false, ..ON })
        }),
        case("import/MC_import_gap_gone", Some("Taken"), || {
            run(Import {
                gap_stays: false,
                ..ON
            })
        }),
        case("import/MC_import_one_says_gone", Some("Taken"), || {
            run(Import {
                agreed: false,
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Each case pinned to the states it reaches too: a step the model stops taking, or takes where
    /// it could not, may break no invariant.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        let reached = [3616, 2446, 964, 6323, 3170, 3087, 3360, 1605, 3465, 747];
        let mut got = vec![];
        for c in cases() {
            let r = (c.run)();
            assert_eq!(r.violated, c.expect, "{}", c.name);
            got.push(r.distinct);
        }
        assert_eq!(got, reached);
    }
}
