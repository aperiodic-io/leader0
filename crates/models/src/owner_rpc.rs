//! Owned streams through a coordinator node (complexity audit S5): an SDK makes one call per
//! operation (`Kind::Owner`: claim, append, fork) to any node of the cluster, and that node
//! runs the stream's owner for it (`leader0_cluster::owner`, the `Owner` the SDKs ran, moved).
//! Modelled before it is built (AGENTS.md, Formal verification 5).
//!
//! The owned protocol under the coordinator (promises, copies, ranking, catch-up) is the one
//! `owned.rs` (`OwnedStreams`) checks, run by the same code: its configs hold of an owner on
//! a node as of one in an SDK. Here it is taken as given, as `fork.rs` takes it: the stream is
//! one log, the fence of its newest claim, and an acknowledged prefix. What this model adds is
//! what moving the owner into a node adds: the coordinator dies or restarts and forgets its
//! owners, a request's answer is lost, and the client sends its request again, to that node
//! or another.
//!
//! Actions (each names the code that it is):
//! - `Claim(n)` (`Coordinator::claim`; the SDK's `Owner::takeover`): the client claims the
//!   stream through node `n` at a new epoch, the newest: the takeover keeps the acknowledged
//!   prefix and any prefix of the tail past it (the best copy held what it held), and the node
//!   holds the owner under that epoch. The answer is the claim's next sequence number.
//! - `CrashClaim(n)`: a claim whose coordinator died midway: the fence is raised, part of the
//!   tail kept or not, and no one holds the owner.
//! - `Rival(n)`, `RivalWrite(n)`: another client claims the stream through `n` and appends.
//! - `Send(n)` (the SDK's `Owner::append`): the client's next event, with its claim's epoch
//!   and the sequence number it expects, on its way to node `n` (the node of its claim, or
//!   another when it sends again after a lost answer).
//! - `Serve(n)` (`Coordinator::append`): `n` takes the request: an epoch it holds no owner of
//!   is answered `reclaim`, an older one `fenced`, another sequence number `seq_mismatch`;
//!   else its owner writes the event at its length (on some nodes: the tail).
//! - `Commit(n)` (`Owner::append`'s majority): the owner's write is held by a majority, which
//!   none does once a newer claim fenced it: acknowledged, and the client told so.
//! - `Fail(n)`: the owner's write is not held by a majority (fenced, or the tail it wrote was
//!   cut by a takeover): the client is told its outcome is unknown.
//! - `Crash(n)`, `Restart(n)`: the node dies, forgetting its owners (its write stays where it
//!   landed), and comes back holding none.
//! - `Lost`: the client's request, or its answer, is lost: its outcome is unknown.
//!
//! After an outcome not known, or a refusal, the client claims again and reads the claim's
//! answer: its event is at the sequence number it expected, or it sends it again there.
//!
//! Invariants: `NoLostAck` (an acknowledged entry stays at its number), `OnceOnly` (the
//! client's event is acknowledged at one number at most), `OkIsAcked` (an event the client
//! was told is stored is acknowledged there), `RefusedNotAcked` (one it was told was refused
//! never is), `FencedStaysFenced` (nothing is acknowledged for a client after a newer claim).
//!
//! Its rules, a switch each, each off fails:
//! - `fence`: the nodes take no write of an epoch older than their fence, and no majority
//!   holds one (off: a zombie coordinator's late write takes the place of acknowledged
//!   entries; `NoLostAck`).
//! - `epoch_key`: a node serves a request only by the owner of the request's own epoch
//!   (`Owners::get`; off: by the newest owner it holds of the stream, which acknowledges an
//!   event of a client a newer claim superseded; `FencedStaysFenced`).
//! - `no_resume`: a node holding no owner of the request's epoch (it restarted, or it is
//!   another node) answers `reclaim`, never rebuilds the owner at that epoch (decision O2;
//!   off: two owners of one epoch, and the first's late write replaces the second's
//!   acknowledged entries; `NoLostAck`, as `owned/MC_owned_resume` at the nodes).
//! - `expect_seq`: the request carries the sequence number the client expects, which the node
//!   appends at or refuses, and a client sends an event again only there, after reading the
//!   claim's answer (off: a retry after a lost answer appends at the owner's length, and the
//!   event is acknowledged twice; `OnceOnly`).
//! - `ok_after_majority`: the node answers stored once a majority holds the write (off: once
//!   it wrote it; the next claim's takeover may cut it; `OkIsAcked`).
//! - `unknown_not_refused`: a write the node cannot say is held nowhere (its answer lost, the
//!   node dead, the majority not reached) is an outcome unknown, never a refusal (off: told
//!   refused, and the next claim keeps it; `RefusedNotAcked`, `refuse_unheld` in `owned.rs`).
//! - `claim_holds`: a claim answers once a majority holds its log (the takeover syncs it), so
//!   what the claim's answer shows the client is acknowledged (off: the client reads its
//!   event at its number, and the next takeover cuts it; `OkIsAcked`).
//!
//! Not here: forks. A fork's copier is a coordinator's request too (`Coordinator::fork`, the
//! SDK's `owned::fork` moved), and `fork.rs` already has its attempts die and be retried
//! anywhere (`Start(c)`: a retry after the copier died, the old one still in flight).

use crate::checker::{Case, CheckResult, Model, check_safety};

/// The nodes that coordinate (two: one dies, the client goes to the other).
const NODES: usize = 2;
/// The log's sequence numbers, the client's events, and claims at most.
const LEN: usize = 3;
const EVENTS: u8 = 2;
const CLAIMS: u8 = 3;
/// A rival's entry (the client's event `i` is `i + 1`).
const RIVAL: u8 = 8;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Node {
    up: bool,
    /// The epoch of the owner it holds (0: none), whether a rival's, and the owner's length.
    epoch: u8,
    rival: bool,
    len: u8,
    /// The client's request on its way to it (its epoch, 0: none; its event, expected number):
    /// one the client gave up on may still come.
    q_epoch: u8,
    q_ev: u8,
    q_exp: u8,
    /// Its write not yet held by a majority: one past its number (0: none), the entry, and
    /// whether it is for a client a newer claim than its own superseded.
    fly: u8,
    entry: u8,
    stale: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum Req {
    /// Nothing on its way: the client may send.
    #[default]
    Idle,
    /// The client's request on its way to node `n`, or at its owner (which wrote it): the
    /// answer is to come.
    Sent(u8),
    Wait(u8),
    /// The outcome is not known, or the request was refused: the client claims again (or
    /// sends again, to any node).
    Again,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// The stream: its log, the fence, claims made, and how much is acknowledged (and what).
    log: [u8; LEN],
    len: u8,
    fence: u8,
    claims: u8,
    acked: u8,
    ackd: [u8; LEN],
    nodes: [Node; NODES],
    /// The client: its claim's epoch (0: none), its next event, the number it expects it at,
    /// and its request.
    epoch: u8,
    ev: u8,
    exp: u8,
    req: Req,
    /// The number each event was told stored at (one past; 0: not), the events told refused.
    ok: [u8; EVENTS as usize],
    refused: u8,
    /// An entry was acknowledged for a client a newer claim superseded.
    stale: bool,
}

struct OwnerRpc {
    fence: bool,
    epoch_key: bool,
    no_resume: bool,
    expect_seq: bool,
    ok_after_majority: bool,
    unknown_not_refused: bool,
    claim_holds: bool,
}

impl OwnerRpc {
    /// A takeover at a new epoch (`Owner::takeover`): the acknowledged prefix and the tail
    /// past it to `keep`; once a majority holds that (`holds`), acknowledged. Its epoch.
    fn takeover(s: &mut State, keep: u8, holds: bool) -> u8 {
        s.claims += 1;
        s.fence = s.claims;
        s.len = keep;
        for k in keep as usize..LEN {
            s.log[k] = 0;
        }
        if holds {
            Self::ack(s, keep);
        }
        s.claims
    }

    fn ack(s: &mut State, to: u8) {
        for k in s.acked as usize..to as usize {
            s.ackd[k] = s.log[k];
        }
        s.acked = s.acked.max(to);
    }

    /// The client's claim at `epoch` answered: it reads the claim's next number, and its
    /// event at the number it expected was stored (`expect_seq`); else it sends it at the
    /// next number (without the rule: at the claim's next number, whatever was there).
    fn claimed(&self, s: &mut State, epoch: u8) {
        (s.epoch, s.req) = (epoch, Req::Idle);
        if !self.expect_seq {
            s.exp = s.len;
            return;
        }
        if s.ev < EVENTS && s.exp < s.len && s.log[s.exp as usize] == s.ev + 1 {
            s.ok[s.ev as usize] = s.exp + 1;
            s.ev += 1;
        }
        s.exp = s.exp.max(s.len);
    }

    /// The client is told its request's outcome is not known (or, without
    /// `unknown_not_refused`, that it was refused: it goes on to its next event).
    fn unknown(&self, s: &mut State) {
        s.req = Req::Again;
        if !self.unknown_not_refused && s.ev < EVENTS {
            s.refused |= 1 << s.ev;
            s.ev += 1;
        }
    }

    /// Node `n`'s owner writes `entry` at `at`: the log from there is its (the tail).
    fn write(s: &mut State, n: usize, at: u8, entry: u8) {
        s.log[at as usize] = entry;
        for k in at as usize + 1..LEN {
            s.log[k] = 0;
        }
        s.len = at + 1;
        let w = &mut s.nodes[n];
        (w.len, w.fly, w.entry) = (at + 1, at + 1, entry);
    }
}

impl Model for OwnerRpc {
    type State = State;

    fn init(&self) -> Vec<State> {
        let mut s = State::default();
        for n in s.nodes.iter_mut() {
            n.up = true;
        }
        s.req = Req::Again;
        vec![s]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        for n in 0..NODES {
            let d = s.nodes[n];
            let fresh = |e, rival, len| Node {
                up: true,
                epoch: e,
                rival,
                len,
                fly: 0,
                stale: false,
                ..d
            };
            // Claim(n), CrashClaim(n), Rival(n): each keeping any prefix of the tail
            for keep in (s.acked..=s.len).filter(|_| s.claims < CLAIMS && d.up) {
                if s.req == Req::Again {
                    let mut ns = *s;
                    let e = Self::takeover(&mut ns, keep, self.claim_holds);
                    ns.nodes[n] = fresh(e, false, keep);
                    self.claimed(&mut ns, e);
                    out.push(ns);
                }
                let mut ns = *s;
                Self::takeover(&mut ns, keep, false);
                out.push(ns);
                let mut ns = *s;
                let e = Self::takeover(&mut ns, keep, true);
                ns.nodes[n] = fresh(e, true, keep);
                out.push(ns);
            }
            // RivalWrite(n): a rival's owner appends, acknowledged at once
            if d.up && d.rival && d.epoch == s.fence && (d.len as usize) < LEN {
                let mut ns = *s;
                Self::write(&mut ns, n, d.len, RIVAL);
                ns.nodes[n].fly = 0;
                Self::ack(&mut ns, d.len + 1);
                out.push(ns);
            }
            // Send(n): to the claim's node, or after a lost answer again to any
            let sends = s.req == Req::Idle || s.req == Req::Again && s.epoch != 0;
            if sends && s.ev < EVENTS && d.q_epoch == 0 {
                let mut ns = *s;
                ns.req = Req::Sent(n as u8);
                let q = &mut ns.nodes[n];
                (q.q_epoch, q.q_ev, q.q_exp) = (s.epoch, s.ev, s.exp);
                out.push(ns);
            }
            // Serve(n): its answer goes to the client if it still waits for it
            if d.up && d.q_epoch != 0 && d.fly == 0 {
                let mut ns = *s;
                let (e, ev, exp) = (d.q_epoch, d.q_ev, d.q_exp);
                ns.nodes[n].q_epoch = 0;
                let waits = s.req == Req::Sent(n as u8);
                let mut answer = Req::Again;
                // (the owner that serves it: its epoch's, or without `epoch_key` the newest)
                let held = d.epoch != 0 && (d.epoch == e || !self.epoch_key);
                let fenced = !held && d.epoch > e;
                if fenced || !held && self.no_resume {
                    // fenced, or reclaim
                } else {
                    let w = &mut ns.nodes[n];
                    if !held {
                        // rebuilt at the request's epoch from a majority's copies: what they
                        // acknowledged
                        (w.epoch, w.rival, w.len) = (e, false, s.acked);
                    }
                    let (we, at) = (w.epoch, w.len);
                    if self.expect_seq && at != exp {
                        // seq_mismatch
                    } else if self.fence && we < s.fence || at as usize >= LEN {
                        // fenced: nothing written
                    } else {
                        Self::write(&mut ns, n, at, ev + 1);
                        ns.nodes[n].stale = we > e;
                        answer = Req::Wait(n as u8);
                        if !self.ok_after_majority && waits {
                            ns.ok[ev as usize] = at + 1;
                            (ns.ev, ns.exp, answer) = (ev + 1, at + 1, Req::Idle);
                        }
                    }
                }
                if waits {
                    ns.req = answer;
                }
                out.push(ns);
            }
            // Commit(n), Fail(n)
            if d.up && d.fly != 0 {
                let k = d.fly as usize - 1;
                let mut ns = *s;
                ns.nodes[n].fly = 0;
                let waits = s.req == Req::Wait(n as u8);
                let held = s.len as usize > k && s.log[k] == d.entry;
                if held && (!self.fence || d.epoch == s.fence) {
                    Self::ack(&mut ns, k as u8 + 1);
                    ns.stale |= d.stale;
                    if waits {
                        ns.ok[s.ev as usize] = k as u8 + 1;
                        (ns.ev, ns.exp, ns.req) = (s.ev + 1, k as u8 + 1, Req::Idle);
                    }
                } else if waits {
                    self.unknown(&mut ns);
                }
                out.push(ns);
            }
            // Crash(n), Restart(n): its owners and its write's answer are lost; what it wrote
            // stays where it landed
            let mut ns = *s;
            ns.nodes[n] = Node {
                up: !d.up,
                ..Node::default()
            };
            if matches!(s.req, Req::Sent(m) | Req::Wait(m) if m as usize == n) {
                self.unknown(&mut ns);
            }
            out.push(ns);
        }
        // Lost: the client gives up on its request or its answer (the request may still come)
        if matches!(s.req, Req::Sent(_) | Req::Wait(_)) {
            let mut ns = *s;
            self.unknown(&mut ns);
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _: bool) -> Result<(), &'static str> {
        if (0..s.acked as usize).any(|k| s.log[k] != s.ackd[k]) {
            return Err("NoLostAck");
        }
        if s.stale {
            return Err("FencedStaysFenced");
        }
        for e in 1..=EVENTS {
            let at = (0..s.acked as usize).filter(|&k| s.ackd[k] == e).count();
            if at > 1 {
                return Err("OnceOnly");
            }
            let ok = s.ok[e as usize - 1];
            if ok != 0 && (ok > s.acked || s.ackd[ok as usize - 1] != e) {
                return Err("OkIsAcked");
            }
            if s.refused & (1 << (e - 1)) != 0 && at > 0 {
                return Err("RefusedNotAcked");
            }
        }
        Ok(())
    }
}

const ALL: OwnerRpc = OwnerRpc {
    fence: true,
    epoch_key: true,
    no_resume: true,
    expect_seq: true,
    ok_after_majority: true,
    unknown_not_refused: true,
    claim_holds: true,
};

fn run(f: fn(&mut OwnerRpc)) -> CheckResult {
    let mut m = ALL;
    f(&mut m);
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "OwnerRpc",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("owner_rpc/MC_owner_rpc", None, || run(|_| {})),
        case("owner_rpc/MC_owner_rpc_no_fence", Some("NoLostAck"), || {
            run(|m| m.fence = false)
        }),
        case(
            "owner_rpc/MC_owner_rpc_stream_key",
            Some("FencedStaysFenced"),
            || run(|m| m.epoch_key = false),
        ),
        case("owner_rpc/MC_owner_rpc_resume", Some("NoLostAck"), || {
            run(|m| m.no_resume = false)
        }),
        case("owner_rpc/MC_owner_rpc_no_expect", Some("OnceOnly"), || {
            run(|m| m.expect_seq = false)
        }),
        case("owner_rpc/MC_owner_rpc_ok_early", Some("OkIsAcked"), || {
            run(|m| m.ok_after_majority = false)
        }),
        case(
            "owner_rpc/MC_owner_rpc_unknown_refused",
            Some("RefusedNotAcked"),
            || run(|m| m.unknown_not_refused = false),
        ),
        case(
            "owner_rpc/MC_owner_rpc_claim_unheld",
            Some("OkIsAcked"),
            || run(|m| m.claim_holds = false),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases() {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }
}
