//! A client whose node says nothing, or leads no more, and when it sends its batch elsewhere. The client's
//! code is leader0's (`MeshClient::append_within`, and each SDK's), to be built by this; the cell's part is
//! `Control::Nodes`, which any node answers at once: whom it follows, and in which term.
//!
//! Three nodes, one batch at a time. The client sent it to its home, and it is not answered yet. Any step may take
//! any time, so a leader that is slow is one whose steps come late. One node at a time is frozen (its
//! connections open, nothing said), killed (they close, and what it was given is gone), or cut off from the other
//! two while the client still reaches it.
//!
//! `Once`: no second copy is sent while the home works and follows the leader there is. `Ends`: with one node
//! gone for good, the batch is acknowledged, without a node's own time to give up, which is what this is to
//! beat (150 ms and more, and a client's own is 1.5 s). `Back`: the next batch goes to no node that the client
//! left and that is behind.
//!
//! The client's rules, which go by two answers, the home's and the last of another node, however late that
//! is used; a move forgets both:
//!
//! - `told`: the client sends it elsewhere only once another node names another leader (off: once an answer
//!   is late, which is a hedge).
//! - `asks_home`: it asks the home too, and stays if that says as much (off: a follower that is slow for its
//!   leader is, is left for the leader).
//! - `silent`: a home that does not answer that either is left for whom the other names.
//! - `nobody`: so is one that names no leader, whatever its term (one that stood for election and was then cut
//!   off has a newer term than the cell).
//! - `newer`: so is one that names a leader in an older term (off: a leader that is cut off names itself until it
//!   steps down).
//! - `by_term`: but not one that names a newer one (off: a node that is cut off sends clients to a leader of
//!   before).
//! - `closes`: if the connection closes, the batch goes to the next node, whoever leads (off: a home that was
//!   killed and is back says nothing of what it lost, and the client waits).
//! - `stays`: the next batch goes to the same home (off: to one that it left, once that says anything).
//!
//! A node that is back may be behind: it follows, and applies what a client gave it only once it has the log,
//! which is long (the cell's `Node::unready`). It never gets there here, so that nothing may wait for it; but
//! one that leads is what the cell has, and applies. The nodes' rules:
//!
//! - `level`: a node that is behind names no leader, though it follows one (off: a client stays with it).
//! - `leads`: but one that leads names itself, behind or not (off: where all are behind, as after a power cut,
//!   none names the leader).

use crate::checker::{Case, CheckResult, Model, check_safety};

const N: usize = 3;
/// Whom a node follows, and the term.
type View = (Option<u8>, u8);

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Is {
    Well,
    Frozen,
    Cut,
    /// Killed: its connections closed, and what it was given is gone.
    Down,
    /// Back, and it does not have the log yet.
    Behind,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Said {
    NotAsked,
    Nothing,
    View(View),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct State {
    is: [Is; N],
    view: [View; N],
    /// The leader that a majority elected last.
    lead: View,
    faults: u8,
    returned: u8,
    /// Followers that took a leader that is well for dead.
    wrong: u8,
    home: u8,
    said: Said,
    /// The last that another node answered, kept however late it is used.
    heard: Option<View>,
    /// The nodes that have the batch, and those that had it applied and did not answer yet.
    has: [bool; N],
    applied: [bool; N],
    acked: bool,
    /// The home it left.
    left: Option<u8>,
    /// Whether the connection that the batch went out on closed.
    closed: bool,
    broke: Option<&'static str>,
}

struct Told {
    faults: u8,
    wrong: u8,
    /// How often a node that is gone comes back (fewer times than one goes, for `Ends` to say anything of
    /// the last), and whether it is behind then.
    returns: u8,
    behind: bool,
    /// Whether all are behind from the start.
    cold: bool,
    /// Whether a node stands for election and is not elected: its term is newer than the cell's (as often as
    /// `wrong` says).
    stands: bool,
    told: bool,
    asks_home: bool,
    silent: bool,
    newer: bool,
    nobody: bool,
    by_term: bool,
    closes: bool,
    level: bool,
    leads: bool,
    stays: bool,
}

const TOLD: Told = Told {
    faults: 1,
    wrong: 1,
    returns: 0,
    behind: false,
    cold: false,
    stands: false,
    told: true,
    asks_home: true,
    silent: true,
    newer: true,
    nobody: true,
    by_term: true,
    closes: true,
    level: true,
    leads: true,
    stays: true,
};

impl State {
    fn well(&self, n: usize) -> bool {
        self.is[n] == Is::Well
    }

    /// Whether `n` answers a client.
    fn answers(&self, n: usize) -> bool {
        !matches!(self.is[n], Is::Frozen | Is::Down)
    }

    /// Whether the others reach `n`.
    fn up(&self, n: usize) -> bool {
        matches!(self.is[n], Is::Well | Is::Behind)
    }

    /// Whether `n` works and follows the leader there is, which works too: the batch is on its way.
    fn follows(&self, n: usize) -> bool {
        let leads = self.lead.0 == Some(n as u8);
        let led = self.lead.0.is_some_and(|l| self.up(l as usize));
        led && (self.well(n) || leads) && self.view[n] == self.lead
    }
}

impl Told {
    /// What node `n` answers.
    fn says(&self, s: &State, n: usize) -> View {
        match s.is[n] {
            Is::Behind if self.level && !(self.leads && s.view[n].0 == Some(n as u8)) => {
                (None, s.view[n].1)
            }
            _ => s.view[n],
        }
    }

    /// Where the client goes, told `other` by a node beside its home.
    fn goes(&self, s: &State, (lead, term): View) -> Option<u8> {
        let to = lead.filter(|&l| l != s.home)?;
        let leaves = match s.said {
            _ if !self.asks_home => true,
            Said::NotAsked => false,
            Said::Nothing => self.silent,
            Said::View((None, _)) => self.nobody,
            Said::View((_, t)) if term > t => self.newer,
            Said::View(v) => !self.by_term && v != (lead, term),
        };
        leaves.then_some(to)
    }

    fn sent(s: &State, to: u8) -> State {
        let home = s.home as usize;
        // (what it said is still so: a node that changes its mind meanwhile is no rule's to know)
        let same = match s.said {
            Said::NotAsked => true,
            Said::Nothing => false,
            Said::View(v) => v == s.view[home],
        };
        let mut n = State {
            home: to,
            said: Said::NotAsked,
            heard: None,
            left: Some(s.home),
            closed: s.is[to as usize] == Is::Down,
            broke: (s.follows(home) && same).then_some("Once"),
            ..*s
        };
        n.has[to as usize] = true;
        n
    }

    /// The client's next batch, to `to`.
    fn another(s: &State, to: u8) -> State {
        let mut n = State {
            home: to,
            said: Said::NotAsked,
            heard: None,
            has: [false; N],
            applied: [false; N],
            acked: false,
            left: s.left.filter(|&l| l != to),
            closed: s.is[to as usize] == Is::Down,
            ..*s
        };
        n.has[to as usize] = true;
        n
    }

    /// Its next batch to the home that it left, if it goes back there unasked.
    fn returns_to(&self, s: &State, l: u8) -> Option<State> {
        let behind = s.is[l as usize] == Is::Behind && s.lead.0 != Some(l);
        (!self.stays && s.answers(l as usize)).then(|| State {
            broke: behind.then_some("Back"),
            ..Self::another(s, l)
        })
    }
}

impl Model for Told {
    type State = State;

    fn init(&self) -> Vec<State> {
        // (node 0 leads; the client's home is the leader, or not)
        let of = |home: u8| {
            let mut has = [false; N];
            has[home as usize] = true;
            State {
                is: [if self.cold { Is::Behind } else { Is::Well }; N],
                view: [(Some(0), 1); N],
                lead: (Some(0), 1),
                faults: 0,
                returned: 0,
                wrong: 0,
                home,
                said: Said::NotAsked,
                heard: None,
                has,
                applied: [false; N],
                acked: false,
                left: None,
                closed: false,
                broke: None,
            }
        };
        vec![of(0), of(1)]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        if s.acked {
            // (its connection closed, though another answered the batch: as below)
            if s.closed && self.closes {
                let next = (0..N as u8).filter(|&n| n != s.home);
                out.extend(next.map(|n| State {
                    left: Some(s.home),
                    ..Self::another(s, n)
                }));
            } else {
                out.push(Self::another(s, s.home));
            }
            out.extend(s.left.and_then(|l| self.returns_to(s, l)));
            return;
        }
        let mut put = |n: State| {
            if n != *s {
                out.push(n)
            }
        };
        let gone = (0..N).find(|&n| !s.up(n));
        for n in 0..N {
            // A node freezes, or is cut off; and comes back
            if gone.is_none() && s.faults < self.faults {
                for how in [Is::Frozen, Is::Cut] {
                    let mut x = *s;
                    (x.is[n], x.faults) = (how, s.faults + 1);
                    put(x);
                }
                // or is killed: what it had is gone, and it follows and leads nobody once it is back
                let mut x = *s;
                (x.is[n], x.faults) = (Is::Down, s.faults + 1);
                (x.has[n], x.applied[n], x.view[n].0) = (false, false, None);
                x.lead.0 = s.lead.0.filter(|&l| l as usize != n);
                x.closed |= s.home as usize == n;
                put(x);
            }
            if gone == Some(n) && s.returned < self.returns {
                let mut x = *s;
                x.returned += 1;
                x.is[n] = if self.behind { Is::Behind } else { Is::Well };
                put(x);
            }
            let led = |l: u8| l as usize == n || s.up(l as usize);
            // It takes its leader for dead (`Core::forget`), rightly or not. One that is cut off and leads
            // steps down in 150 to 300 ms (`check_quorum`): not here, so that nothing may wait for it
            if let (Some(l), t) = s.view[n]
                && s.is[n] != Is::Frozen
            {
                // (or another answers it in a newer term, whose leader is gone already)
                let old = s.up(n) && s.view[n] != s.lead && !s.lead.0.is_some_and(led);
                let cut = s.is[n] == Is::Cut && l as usize != n;
                let right = cut || !led(l) || old;
                if right || (l as usize != n && s.wrong < self.wrong) {
                    let mut x = *s;
                    x.view[n] = (None, t);
                    x.wrong += !right as u8;
                    put(x);
                }
            }
            // It is elected, by another that follows nobody either, or hears of who was
            let votes = (0..N).filter(|&m| s.up(m) && s.view[m].0.is_none());
            if s.up(n) && s.view[n].0.is_none() && votes.count() >= 2 {
                let newest = s.view.iter().map(|v| v.1).max().unwrap().max(s.lead.1);
                let mut x = *s;
                x.lead = (Some(n as u8), newest + 1);
                x.view[n] = x.lead;
                put(x);
                // (or asks for the votes, and gets none)
                if self.stands && s.wrong < self.wrong {
                    let mut x = *s;
                    (x.view[n], x.wrong) = ((None, newest + 1), s.wrong + 1);
                    put(x);
                }
            }
            // A leader that hears of a newer term leads no more
            if let Some(l) = s.lead.0
                && s.up(n)
                && s.up(l as usize)
                && s.view[n].1 > s.lead.1
            {
                let mut x = *s;
                x.lead = (None, s.view[n].1);
                x.view[l as usize] = x.lead;
                put(x);
            }
            if s.up(n) && s.view[n].1 <= s.lead.1 && s.lead.0.is_some_and(led) {
                let mut x = *s;
                x.view[n] = s.lead;
                put(x);
            }
            // What it has goes to the leader it follows, and is applied (`Core::give`); and it answers
            if s.has[n] && !s.applied[n] && s.follows(n) {
                let mut x = *s;
                x.applied[n] = true;
                put(x);
            }
            if s.applied[n] && s.answers(n) {
                put(State { acked: true, ..*s });
            }
        }
        // The connection closed: the client sends it to the next node, whoever leads
        let home = s.home as usize;
        if s.closed && self.closes {
            for n in (0..N).filter(|&n| n != home) {
                put(State {
                    broke: None,
                    ..Self::sent(s, n as u8)
                });
            }
            return;
        }
        // The answer is late: the client asks its home whom it follows
        let said = match s.is[home] {
            Is::Frozen | Is::Down => Said::Nothing,
            _ => Said::View(self.says(s, home)),
        };
        put(State { said, ..*s });
        // and another node, and goes where the last such answer says, or not
        for n in (0..N).filter(|&n| n != home) {
            if !self.told {
                put(Self::sent(s, n as u8));
            } else if s.answers(n) {
                let heard = Some(self.says(s, n));
                put(State { heard, ..*s });
            }
        }
        let to = s.heard.and_then(|v| self.goes(s, v));
        to.into_iter().for_each(|to| put(Self::sent(s, to)));
    }

    fn check_inv(&self, s: &State, has_next: bool) -> Result<(), &'static str> {
        if let Some(rule) = s.broke {
            Err(rule)
        } else if !has_next && !s.acked {
            Err("Ends")
        } else {
            Ok(())
        }
    }
}

macro_rules! cases {
    ($($name:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_told/", $name),
            spec: "CellTold",
            source_file: file!(),
            expect: $expect,
            nightly: $nightly,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    const ONCE: Option<&str> = Some("Once");
    const ENDS: Option<&str> = Some("Ends");
    const BACK: Option<&str> = Some("Back");
    cases! {
        "MC_told", None, false, TOLD;
        "MC_told_returns", None, false, Told { returns: 1, faults: 2, ..TOLD };
        "MC_told_behind", None, false, Told { returns: 1, behind: true, ..TOLD };
        "MC_told_behind_again", None, true, Told { returns: 1, behind: true, faults: 2, ..TOLD };
        "MC_told_all_behind", None, false, Told { behind: true, cold: true, returns: 1, ..TOLD };
        "MC_told_behind_names_it", ENDS, false, Told { returns: 1, behind: true, level: false, ..TOLD };
        "MC_told_leader_behind_silent", ENDS, false, Told { behind: true, cold: true, leads: false, ..TOLD };
        "MC_told_back_at_once", BACK, false, Told { returns: 1, behind: true, stays: false, ..TOLD };
        "MC_told_waits_for_the_closed", ENDS, false, Told { returns: 1, closes: false, ..TOLD };
        "MC_told_stands", None, false, Told { stands: true, wrong: 3, ..TOLD };
        "MC_told_stands_again", None, true, Told { stands: true, wrong: 2, returns: 1, behind: true, ..TOLD };
        "MC_told_stays_with_a_candidate", ENDS, false, Told { stands: true, wrong: 3, nobody: false, ..TOLD };
        "MC_told_hedged", ONCE, false, Told { told: false, ..TOLD };
        "MC_told_home_not_asked", ONCE, false, Told { asks_home: false, ..TOLD };
        "MC_told_stays_with_the_silent", ENDS, false, Told { silent: false, ..TOLD };
        "MC_told_stays_with_the_old", ENDS, false, Told { newer: false, ..TOLD };
        "MC_told_by_an_old_term", ONCE, false, Told { by_term: false, returns: 1, faults: 2, ..TOLD };
    }
}
