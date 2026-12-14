//! A compacted stream's newest values as a client reads them (`Client::latest_ordered` and its
//! `merge_latest` in `clients/rust/src/lib.rs`, the gateway's frames door that answers with it,
//! `Client.Latest` in `clients/go/client.go`), against the puts and the delete the nodes hold
//! (`Control::Latest` in `Node::control`, `apply_compacted`, `forget_deleted` in
//! `crates/node/src/node.rs`).
//!
//! A put is written on one node, copied to the others, and acknowledged once `COPIES` hold it
//! (the producer's `copies`); the last copy can come late or never (a node down, then behind
//! until its repair). A delete is a floor (the stream's: every writer log below it is deleted,
//! and a writer after it writes above it), held, copied and acknowledged the same way. Each
//! node answers its newest value of every key at or above the floor it holds, by the put's
//! order (time, writer, epoch, seq: here the put's number, which is its epoch too), and that
//! floor. A read asks nodes and merges what they answer.
//!
//! Invariants, checked in every state against every read the rules allow (every set of nodes
//! it may ask, answering in every order):
//! - `NewestAcked`: for every key, the read gives the newest acknowledged put of it above the
//!   floor, or a newer one (an acknowledged put is never missed; a delete not acknowledged yet
//!   may hide what it deletes, or not).
//! - `NotResurrected`: the read gives no put below an acknowledged floor (a deleted value never
//!   comes back from a node that has not heard of the delete yet).
//!
//! Its rules, a switch each:
//! - `quorum`: a read asks `N - COPIES + 1` nodes, which meet every `COPIES` that acknowledged
//!   a put or the delete (the consumer's `need`, `EndCoversAcked`). Off: one node, the stream's
//!   preferred (the client before CI run 47244843651's fix): `NewestAcked`.
//! - `ordered`: each key's value is the newest by the order the node answers with it. Off: the
//!   first answer's value of a key is kept (a node answered keys and values only):
//!   `NewestAcked`.
//! - `floors`: an entry below the highest floor among the answers is dropped. Off: a node that
//!   has not heard of the delete gives a deleted value, the only one of its key: `NotResurrected`.

use crate::checker::{Case, CheckResult, Model, check_safety};

const N: usize = 3;
const COPIES: u32 = 2;
const PUTS: usize = 3;
const KEYS: u8 = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Put {
    key: u8,
    /// Bit n: node n holds it.
    holders: u8,
    acked: bool,
}

/// The delete: every put below `floor` (by number) is deleted.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Delete {
    floor: usize,
    holders: u8,
    acked: bool,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct State {
    /// In order: a put's index is its order (and its epoch).
    puts: Vec<Put>,
    delete: Option<Delete>,
}

struct Latest {
    quorum: bool,
    ordered: bool,
    floors: bool,
}

type Values = [Option<usize>; KEYS as usize];

impl Latest {
    /// Node n's answer: per key, the order of its newest put at or above its floor, and that
    /// floor (`Control::Latest`; `forget_deleted` dropped what is below it).
    fn answer(s: &State, n: usize) -> (Values, usize) {
        let floor = (s.delete)
            .filter(|d| d.holders & (1 << n) != 0)
            .map_or(0, |d| d.floor);
        let mut a = [None; KEYS as usize];
        for (i, p) in s.puts.iter().enumerate() {
            if p.holders & (1 << n) != 0 && i >= floor {
                a[p.key as usize] = Some(i);
            }
        }
        (a, floor)
    }

    /// The read of nodes `asked`, answering in that order (`merge_latest`).
    fn read(&self, s: &State, asked: &[usize]) -> Values {
        let answers: Vec<(Values, usize)> = asked.iter().map(|&n| Self::answer(s, n)).collect();
        let floor = answers.iter().map(|a| a.1).max().unwrap_or(0);
        let mut got = [None; KEYS as usize];
        for (a, _) in answers {
            for (k, v) in a.into_iter().enumerate() {
                let v = v.filter(|&v| !self.floors || v >= floor);
                got[k] = match (got[k], v) {
                    (None, v) => v,
                    (Some(g), Some(v)) if self.ordered && v > g => Some(v),
                    (g, _) => g,
                };
            }
        }
        got
    }
}

impl Model for Latest {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            puts: vec![],
            delete: None,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Put(key, node): the producer's node takes it
        if s.puts.len() < PUTS {
            for key in 0..KEYS {
                for n in 0..N {
                    let mut ns = s.clone();
                    ns.puts.push(Put {
                        key,
                        holders: 1 << n,
                        acked: false,
                    });
                    out.push(ns);
                }
            }
        }
        // Delete(node): the floor above every put so far, on one node (`Control::Delete`)
        if s.delete.is_none() && !s.puts.is_empty() {
            for n in 0..N {
                let mut ns = s.clone();
                ns.delete = Some(Delete {
                    floor: s.puts.len(),
                    holders: 1 << n,
                    acked: false,
                });
                out.push(ns);
            }
        }
        for (i, p) in s.puts.iter().enumerate() {
            // Copy(i, n): replication, or a repair pass
            for n in 0..N {
                if p.holders & (1 << n) == 0 {
                    let mut ns = s.clone();
                    ns.puts[i].holders |= 1 << n;
                    out.push(ns);
                }
            }
            // Ack(i): on COPIES nodes
            if !p.acked && p.holders.count_ones() >= COPIES {
                let mut ns = s.clone();
                ns.puts[i].acked = true;
                out.push(ns);
            }
        }
        if let Some(d) = s.delete {
            for n in 0..N {
                if d.holders & (1 << n) == 0 {
                    let mut ns = s.clone();
                    ns.delete.as_mut().unwrap().holders |= 1 << n;
                    out.push(ns);
                }
            }
            if !d.acked && d.holders.count_ones() >= COPIES {
                let mut ns = s.clone();
                ns.delete.as_mut().unwrap().acked = true;
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        // (a delete not acknowledged yet may hide what it deletes, or not)
        let floor = s.delete.filter(|d| d.acked).map_or(0, |d| d.floor);
        let deleting = s.delete.map_or(0, |d| d.floor);
        let mut newest = [None; KEYS as usize];
        for (i, p) in s.puts.iter().enumerate() {
            if p.acked && i >= deleting {
                newest[p.key as usize] = Some(i);
            }
        }
        let r = if self.quorum {
            N - COPIES as usize + 1
        } else {
            1
        };
        // every r nodes, in every order
        let mut reads: Vec<Vec<usize>> = vec![vec![]];
        for _ in 0..r {
            let mut longer = vec![];
            for a in &reads {
                for n in (0..N).filter(|n| !a.contains(n)) {
                    longer.push([&a[..], &[n]].concat());
                }
            }
            reads = longer;
        }
        for asked in reads {
            let got = self.read(s, &asked);
            for k in 0..KEYS as usize {
                if newest[k].is_some() && got[k] < newest[k] {
                    return Err("NewestAcked");
                }
                if got[k].is_some_and(|g| g < floor) {
                    return Err("NotResurrected");
                }
            }
        }
        Ok(())
    }
}

fn run(quorum: bool, ordered: bool, floors: bool) -> CheckResult {
    check_safety(&Latest {
        quorum,
        ordered,
        floors,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "Latest",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("latest/MC_latest", None, || run(true, true, true)),
        // the client before the fix: one node's answer (CI run 47244843651)
        case("latest/MC_latest_one_node", Some("NewestAcked"), || {
            run(false, true, true)
        }),
        case("latest/MC_latest_unordered", Some("NewestAcked"), || {
            run(true, false, true)
        }),
        // the review of an earlier change: a node behind a delete gives back what it deleted
        case("latest/MC_latest_no_floor", Some("NotResurrected"), || {
            run(true, true, false)
        }),
    ]
}
