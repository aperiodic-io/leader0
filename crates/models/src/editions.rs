//! The control plane across the editions (the design notes, "Clustering in Core"):
//! Nodes that serve tenants and a Core node in one cluster, as an upgrade to Enterprise or a rollback
//! has them, on one committed log. The Core state (`control::State<NoTenants>`) holds the
//! cluster's own commands (`Command::Replace`) and no tenant: a Core node cannot serve a
//! tenant's command (its keys, its class, its audit), so it must never run on a state that
//! lacks one its log committed.
//!
//! Actions: `Commit` (a leader commits a command, the cluster's or a tenant's), `Apply` (a node
//! applies its next committed entry: `consensus::Machine::apply`, which runs
//! `control::State::apply`), `Install` (a node takes a running node's snapshot:
//! `Machine::install_snapshot`, which runs `control::State::load`).
//!
//! Invariants:
//! - `Prefix`: a running node's state is the effect of exactly the entries it has applied, no
//!   entry skipped. Two running nodes that applied as far then hold the same state (brands.rs's
//!   `SameState`), and a snapshot of one is the log's prefix.
//! - `NoneServedStopped`: the Core node, its plane stopped, serves nothing (it stores, trims and
//!   answers nothing of the tenant's streams by a state that lacks the tenant's class).
//!
//! Its rules, a switch each:
//! - `halt`: the Core node stops at a tenant's entry, before it applies it or counts it applied
//!   (`Machine::apply`'s `Tenancy::serves` check). Off: it skips the entry and goes on, its state
//!   lacks the tenant (`Prefix`), and so does a tenant-serving node installed from its snapshot.
//! - `refuse`: the Core node refuses a snapshot that holds a tenant (`NoTenants`'s
//!   `Deserialize`, through `State::load`), and stops. Off: it reads the snapshot without the
//!   tenant, as serde reads a field it does not know (`Prefix`).
//! - `fence`: as it stops, it fences its storage and forgets its copy (`Plane::stop`). Off: it
//!   serves by its last copy (`NoneServedStopped`).
//!
//! Abstracted: the log's order is Raft's (one committed log); a stopped plane is a crashed node
//! to its peers (the control model's elections cover those); a Core node's refusal of a
//! client's tenant command before it proposes (`edition_serves`) is a liveness nicety, not a
//! rule: a tenant-serving node's proposal still commits. A Core state's snapshot is an empty
//! Enterprise state's to the byte (`NoTenants`'s `Serialize`), so a tenant-serving node installs it
//! as any: one with nothing of a tenant's is the Core node's `held` as it is.

use crate::checker::{Case, CheckResult, Model, check_safety};

const NODES: usize = 3;
/// Node 2 is the Core node.
const CORE: usize = 2;
/// Commands committed at most.
const LOG: usize = 3;
/// A command: the cluster's own (`Replace`), or a tenant's.
const CLUSTER: u8 = 1;
const TENANT: u8 = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    /// The committed log (0: no entry).
    log: [u8; LOG],
    len: u8,
    /// Each node: entries counted applied, which of the log's entries its state holds (bit `e`
    /// for entry `e`), whether its plane stopped.
    applied: [u8; NODES],
    held: [u8; NODES],
    stopped: [bool; NODES],
    /// The Core node's data path serves.
    serving: bool,
}

struct Editions {
    halt: bool,
    refuse: bool,
    fence: bool,
}

impl Editions {
    fn stop(&self, ns: &mut State) {
        ns.stopped[CORE] = true;
        if self.fence {
            ns.serving = false;
        }
    }

    fn tenants(s: &State, held: u8) -> bool {
        (0..s.len as usize).any(|e| held & (1 << e) != 0 && s.log[e] == TENANT)
    }
}

impl Model for Editions {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            log: [0; LOG],
            len: 0,
            applied: [0; NODES],
            held: [0; NODES],
            stopped: [false; NODES],
            serving: true,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        // Commit: a leader commits a command (a tenant's through a tenant-serving node)
        if (s.len as usize) < LOG {
            for cmd in [CLUSTER, TENANT] {
                let mut ns = *s;
                ns.log[s.len as usize] = cmd;
                ns.len += 1;
                out.push(ns);
            }
        }
        for i in 0..NODES {
            // Apply: `Machine::apply`
            if !s.stopped[i] && s.applied[i] < s.len {
                let mut ns = *s;
                let e = s.applied[i];
                let core_tenant = i == CORE && s.log[e as usize] == TENANT;
                if core_tenant && self.halt {
                    self.stop(&mut ns);
                } else {
                    ns.applied[i] += 1;
                    if !core_tenant {
                        ns.held[i] |= 1 << e;
                    }
                }
                out.push(ns);
            }
            // Install: a running node's snapshot, newer than what this one applied
            for k in (0..NODES).filter(|&k| k != i && !s.stopped[k]) {
                if s.stopped[i] || s.applied[k] <= s.applied[i] {
                    continue;
                }
                let mut ns = *s;
                let tenants = Self::tenants(s, s.held[k]);
                if i == CORE && tenants && self.refuse {
                    self.stop(&mut ns);
                } else {
                    let mut held = s.held[k];
                    if i == CORE {
                        // (read as serde reads fields it does not know: without them)
                        (0..LOG)
                            .filter(|&e| s.log[e] == TENANT)
                            .for_each(|e| held &= !(1 << e));
                    }
                    (ns.applied[i], ns.held[i]) = (s.applied[k], held);
                }
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        for i in (0..NODES).filter(|&i| !s.stopped[i]) {
            if s.held[i] != (1u8 << s.applied[i]) - 1 {
                return Err("Prefix");
            }
        }
        if s.stopped[CORE] && s.serving {
            return Err("NoneServedStopped");
        }
        Ok(())
    }
}

fn run(halt: bool, refuse: bool, fence: bool) -> CheckResult {
    check_safety(&Editions {
        halt,
        refuse,
        fence,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "Editions",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("editions/MC_editions", None, || run(true, true, true)),
        case("editions/MC_editions_skipped", Some("Prefix"), || {
            run(false, true, true)
        }),
        case("editions/MC_editions_read", Some("Prefix"), || {
            run(true, false, true)
        }),
        case(
            "editions/MC_editions_served",
            Some("NoneServedStopped"),
            || run(true, true, false),
        ),
    ]
}
