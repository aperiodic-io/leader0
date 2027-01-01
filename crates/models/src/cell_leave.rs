//! A node that is told to stop (`crates/cell`: `Node::leave`, `Node::left`, `Core::hand_over`): it
//! hands the lead over, answers what it took, and ends, so that nobody waits for an election and no
//! client is left without an answer. That a lead handed over at any time loses nothing is
//! `CellOrder`'s, where any node may ask for votes at any time.
//!
//! Node 0 leads and stops. A client of its own has a request with it, and another on its way; a
//! client of node 1 has one that node 1 gives to whoever leads. Of the peers, one may take no entry
//! (its disk is full, or it copies files), and one may hang with its link up, for a while.
//!
//! `LeadsOn`: once it is gone another leads, if one can. `Answered`: it took nothing that it did
//! not answer. `Reads`: and its client has the answer. `Offers`: the lead is offered to nobody who
//! says that it cannot take it, nor twice running to one of two, for the cell writes nothing meanwhile. `Ends`: it does end, and the
//! peer's client has an answer too.
//!
//! - `lead_first`: it ends once another leads, if one can (`Node::left`).
//! - `answers`: and once all that it took is answered (`Node::left`).
//! - `half_close`: it says that it sends no more, and waits for its clients' ends: a connection closed
//!   with something unread takes back what was sent (`Wire::gone`).
//! - `to_able`: it offers the lead to a peer that takes entries (`Core::hand_over`).
//! - `another`: and not to whom it offered it last, if another as good is there: that one may hang with
//!   its link up, and would be offered it for ever (`Core::handed`).
//! - `asked_again`: what it took itself and Raft refuses, for the lead is on its way, is not lost: it
//!   waits (`Core::give`), and goes to the next leader (`given`).
//! - `kept`: and what a peer gave it waits till the lead is gone or stays (`Core::give`). Raft refuses
//!   it too, and its node sends it again only to another leader or term, and the hand-over may come to
//!   nothing.

use crate::checker::{Case, CheckResult, Model, check_safety};

/// A request, from its client's write to its client's read.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Req {
    /// On its way to the node, or in its socket.
    Sent,
    /// Its node has it, and gives it to who leads.
    Taken,
    /// It is with the leader.
    Given,
    /// The leader's Raft refused it, and no one knows.
    Dropped,
    Answered,
    Read,
    Lost,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    leader: u8,
    /// Whom the lead is offered to; 0: nobody.
    to: u8,
    /// And to whom it was offered last.
    last: u8,
    /// The peers that node 0 has a link to, by bit.
    links: u8,
    /// Node 0's client's, its next one, and node 1's client's.
    reqs: [Req; 3],
    leaving: bool,
    /// It said that it sends no more, and it is gone.
    ended: bool,
    gone: bool,
    broke: Option<&'static str>,
}

struct Leave {
    /// The peer that takes no entry, and says so; and the one that hangs. 0: none.
    full: u8,
    hangs: u8,
    lead_first: bool,
    answers: bool,
    half_close: bool,
    to_able: bool,
    another: bool,
    asked_again: bool,
    kept: bool,
}

const LEAVE: Leave = Leave {
    full: 0,
    hangs: 0,
    lead_first: true,
    answers: true,
    half_close: true,
    to_able: true,
    another: true,
    asked_again: true,
    kept: true,
};

/// The two requests of node 0's client.
const OWN: [usize; 2] = [0, 1];

impl Leave {
    fn able(&self, p: u8) -> bool {
        p != self.full && p != self.hangs
    }

    /// `p` leads: what was with node 0 and is in no log is its nodes' to give again (`Core::give`).
    fn leads(&self, s: &State, p: u8) -> State {
        let again = |r| match r {
            Req::Given | Req::Dropped => Req::Taken,
            r => r,
        };
        State {
            leader: p,
            to: 0,
            reqs: s.reqs.map(again),
            ..*s
        }
    }

    /// Node 0 may go: `Node::left`.
    fn left(&self, s: &State) -> bool {
        let others = (1..3).any(|p| s.links >> p & 1 == 1 && p != self.full);
        let owes = |i: usize| matches!(s.reqs[i], Req::Taken | Req::Given | Req::Dropped);
        s.leaving
            && !(self.lead_first && s.leader == 0 && others)
            && !(self.answers && OWN.iter().any(|&i| owes(i)))
    }
}

impl Model for Leave {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            leader: 0,
            to: 0,
            last: 0,
            links: 0b110,
            reqs: [Req::Sent; 3],
            leaving: false,
            ended: false,
            gone: false,
            broke: None,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let with = |f: &dyn Fn(&mut State)| {
            let mut ns = *s;
            f(&mut ns);
            ns
        };
        // Leave
        if !s.leaving {
            out.push(with(&|n| n.leaving = true));
        }
        for i in 0..3 {
            let own = OWN.contains(&i);
            if own && s.gone && s.reqs[i] != Req::Answered {
                continue;
            }
            let set = |r| with(&|n| n.reqs[i] = r);
            match s.reqs[i] {
                // Take: a node that is to stop reads no more
                Req::Sent if !own || !s.leaving => out.push(set(Req::Taken)),
                // Give: the leader's own, or over a link to it
                Req::Taken if s.leader != 0 || !s.gone => out.push(set(Req::Given)),
                // Log, and answer: or it is refused, for the lead is on its way
                Req::Given if s.leader != 0 || s.to == 0 => out.push(set(Req::Answered)),
                Req::Given if own && self.asked_again => out.push(set(Req::Taken)),
                Req::Given if own || !self.kept => out.push(set(Req::Dropped)),
                Req::Answered => out.push(set(Req::Read)),
                _ => {}
            }
        }
        if s.gone {
            return;
        }
        let linked = |p: &u8| s.links >> p & 1 == 1;
        for p in (1..3u8).filter(linked) {
            // Offer: its peer may be one that takes nothing, only if there is no other
            // (`Core::hand_over` has the best, whatever that is)
            let better = (1..3u8).filter(linked).any(|o| o != self.full);
            // (one that takes nothing, or that had its turn while another has not)
            let other = (1..3u8).filter(linked).any(|o| o != self.full && o != p);
            let again = p == s.last && other;
            if s.leaving
                && s.leader == 0
                && s.to == 0
                && !(self.to_able && better && p == self.full)
                && !(self.another && again)
            {
                out.push(with(&|n| {
                    (n.to, n.last) = (p, p);
                    if (better && p == self.full) || again {
                        n.broke = Some("Offers");
                    }
                }));
            }
        }
        if s.to != 0 && self.able(s.to) {
            out.push(self.leads(s, s.to));
        } else if s.to != 0 {
            // Abort: Raft waits as long as for an election; or its link is closed, for it is silent
            out.push(with(&|n| n.to = 0));
            if s.to == self.hangs {
                out.push(with(&|n| (n.to, n.links) = (0, s.links & !(1 << s.to))));
            }
        }
        // End, and Go
        if self.left(s) && !s.ended {
            out.push(with(&|n| n.ended = true));
        }
        let unread = OWN.iter().any(|&i| s.reqs[i] == Req::Answered);
        if s.ended && !(self.half_close && unread) {
            let waits = OWN.iter().any(|&i| s.reqs[i] == Req::Sent);
            out.push(with(&|n| {
                n.gone = true;
                for i in OWN {
                    if matches!(s.reqs[i], Req::Taken | Req::Given | Req::Dropped) {
                        n.broke = Some("Answered");
                    }
                    if s.reqs[i] == Req::Answered && waits && !self.half_close {
                        n.reqs[i] = Req::Lost;
                    }
                }
                if s.leader == 0 && (1..3).any(|p| self.able(p)) {
                    n.broke = n.broke.or(Some("LeadsOn"));
                }
            }));
        }
    }

    fn check_inv(&self, s: &State, has_next: bool) -> Result<(), &'static str> {
        if let Some(broke) = s.broke {
            return Err(broke);
        }
        if s.reqs.contains(&Req::Lost) {
            return Err("Reads");
        }
        let one = (1..3).any(|p| self.able(p));
        if !has_next && (!s.gone || (one && s.reqs[2] != Req::Read)) {
            return Err("Ends");
        }
        Ok(())
    }

    /// `Ends` is of where nothing can happen any more: what is dropped for good while the lead goes
    /// to and fro is a loop, and never that.
    fn check_step(&self, _: &State, n: &State) -> Result<(), &'static str> {
        let stays = n.leader == 0 && n.to == 0;
        match stays && n.reqs.contains(&Req::Dropped) {
            true => Err("Ends"),
            false => Ok(()),
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_leave/", $name),
            spec: "CellLeave",
            source_file: file!(),
            expect: $expect,
            nightly: false,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    cases! {
        "MC_leave", None, LEAVE;
        "MC_leave_full", None, Leave { full: 1, ..LEAVE };
        "MC_leave_hangs", None, Leave { hangs: 2, ..LEAVE };
        "MC_leave_full_hangs", None, Leave { full: 1, hangs: 2, ..LEAVE };
        "MC_leave_leads", Some("LeadsOn"), Leave { lead_first: false, ..LEAVE };
        "MC_leave_owes", Some("Answered"), Leave { answers: false, ..LEAVE };
        "MC_leave_resets", Some("Reads"), Leave { half_close: false, ..LEAVE };
        "MC_leave_to_any", Some("Offers"), Leave { full: 1, to_able: false, ..LEAVE };
        "MC_leave_same", Some("Offers"), Leave { hangs: 2, another: false, ..LEAVE };
        "MC_leave_refused", Some("Ends"), Leave { hangs: 2, asked_again: false, ..LEAVE };
        "MC_leave_peer_s", Some("Ends"), Leave { hangs: 2, kept: false, ..LEAVE };
    }
}
