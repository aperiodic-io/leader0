//! An agent's AG-UI events through the HTTP door's thread (`/v1/agui/threads/<t>/events`,
//! `crates/gateway/src/agui.rs`), and a device that follows the thread and
//! drops and resumes as it goes. Modelled before it was built.
//!
//! The agent posts each event with the offset it is to take (`Leader0-Expect-Seq`), and posts it
//! again when its answer is lost (the door stored it or not: the agent cannot tell). The door
//! appends it to the thread's owned stream as its owner (`Http::owned_as`), which numbers its
//! events densely. A device reads the thread as server-sent events, each with an `id:`, and
//! reconnects after a drop with the last id it got (`Last-Event-ID`, or `?offset=`).
//!
//! Invariants: `StoredOnce` (the thread holds the agent's events once each, in its order),
//! `AckedIsStored` (an event the agent was told is stored, is) and `NoGapNoDup` (what a device
//! got, across its reconnects, is the thread's events from its start, each once, in order),
//! and `AllStored` (an agent done has its events stored, all of them).
//! Rules, a switch each:
//! - `expect`: an append whose expected offset is not the thread's next is refused (409
//!   `seq_mismatch`, beside `next_seq`), and the agent goes on from `next_seq`
//!   (`Http::owned_append`). Off: a retry after a lost answer stores the event again.
//! - `id_after`: an event's id is the offset after it (`seq + 1`, `agui::frame`), so the id a
//!   device last got is where it reads on from. Off (its own offset): the device gets that
//!   event again.
//! - `resume`: the door reads on from the id a reconnect names (`Last-Event-ID` over
//!   `?offset=`, `agui::from`). Off: a reconnect reads from the start, and gets it all again.
//! - `resend_expect`: another door may take the thread over while a post is on its way, and
//!   adopt the post or not (it was on some nodes, or none). The door, fenced, claims the
//!   thread back and sends the post again only with the agent's offset, so an adopted copy
//!   is refused; a post with none is answered 409 with the thread's next offset, and the agent
//!   goes on from there (`Http::thread_append`). Off (sent again whatever it carried): a post
//!   with no offset is stored twice.
//!
//! The agent sends its offsets (and posts again when an answer is lost), or (`bare`) sends
//! none, and then never posts again on its own: it goes on from the next offset it is told.

use crate::checker::{Case, CheckResult, Model, check_safety};

/// The agent's events.
const N: u8 = 3;

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
enum Post {
    /// The agent's next post is of event `i` (an offset it believes, the event at it).
    Ready(u8),
    /// Event `i` at the door, expected at offset `i`.
    Sent(u8),
    /// The door's answer: stored (the offset after), or 409 with the thread's next offset.
    Stored(u8),
    Mismatch(u8),
    Done,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct State {
    post: Post,
    /// The event the agent last sent.
    sending: u8,
    /// The thread's events, in offset order (the agent's event numbers).
    thread: Vec<u8>,
    /// The agent's events it was told are stored.
    acked: u8,
    /// The device: connected, the offset it reads next, the last id it got, what it got.
    connected: bool,
    at: u8,
    last_id: Option<u8>,
    got: Vec<u8>,
    faults: u8,
}

struct Agui {
    expect: bool,
    id_after: bool,
    resume: bool,
    resend_expect: bool,
    bare: bool,
    max_faults: u8,
}

impl Agui {
    /// The door appends event `i` sent with offset `sent` to `thread`, or refuses the offset.
    fn append(&self, thread: &mut Vec<u8>, i: u8, sent: Option<u8>) -> Post {
        let next = thread.len() as u8;
        if self.expect && sent.is_some_and(|x| x != next) {
            return Post::Mismatch(next);
        }
        thread.push(i);
        Post::Stored(i + 1)
    }
}

impl Model for Agui {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            post: Post::Ready(0),
            sending: 0,
            thread: vec![],
            acked: 0,
            connected: true,
            at: 0,
            last_id: None,
            got: vec![],
            faults: 0,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let fault = s.faults < self.max_faults;
        match s.post {
            // Post (`POST .../events`, `Leader0-Expect-Seq: i`)
            Post::Ready(i) if i < N => {
                let mut ns = s.clone();
                (ns.post, ns.sending) = (Post::Sent(i), i);
                out.push(ns);
            }
            // The door: append as the thread's owner, or refuse an offset not the next
            Post::Sent(i) => {
                let sent = (!self.bare).then_some(i);
                let mut ns = s.clone();
                ns.post = self.append(&mut ns.thread, i, sent);
                out.push(ns);
                // another door takes the thread over on the way, the post adopted or not; the
                // door claims it back and sends it again with its offset, or answers 409
                for adopted in [false, true].into_iter().filter(|_| fault) {
                    let mut ns = s.clone();
                    ns.faults += 1;
                    // (only a post the door sent, past its offset's check, can be adopted)
                    if adopted && !matches!(self.append(&mut ns.thread, i, sent), Post::Stored(_)) {
                        continue;
                    }
                    ns.post = match sent.is_some() || !self.resend_expect {
                        true => self.append(&mut ns.thread, i, sent),
                        false => Post::Mismatch(ns.thread.len() as u8),
                    };
                    out.push(ns);
                }
            }
            // The agent hears its answer and goes on: after the event, or from the thread's next
            Post::Stored(after) => {
                let mut ns = s.clone();
                ns.acked = ns.acked.max(after);
                ns.post = Post::Ready(after);
                out.push(ns);
            }
            Post::Mismatch(next) => {
                let mut ns = s.clone();
                ns.acked = ns.acked.max(next);
                ns.post = Post::Ready(next);
                out.push(ns);
            }
            Post::Ready(_) => {
                let mut ns = s.clone();
                ns.post = Post::Done;
                out.push(ns);
            }
            Post::Done => {}
        }
        // Lose the answer: the agent posts the event again (it does not know it was stored)
        if fault && !self.bare && matches!(s.post, Post::Stored(_) | Post::Mismatch(_)) {
            let mut ns = s.clone();
            ns.faults += 1;
            ns.post = Post::Ready(s.sending);
            out.push(ns);
        }
        // The device reads the next event, with its id
        if s.connected && (s.at as usize) < s.thread.len() {
            let mut ns = s.clone();
            ns.got.push(s.thread[s.at as usize]);
            ns.last_id = Some(if self.id_after { s.at + 1 } else { s.at });
            ns.at += 1;
            out.push(ns);
        }
        // The device drops, and reconnects naming its last id
        if fault && s.connected {
            let mut ns = s.clone();
            ns.faults += 1;
            ns.connected = false;
            out.push(ns);
        }
        if !s.connected {
            let mut ns = s.clone();
            ns.connected = true;
            ns.at = match (self.resume, s.last_id) {
                (true, Some(id)) => id,
                _ => 0,
            };
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.thread.iter().enumerate().any(|(k, &e)| e as usize != k) {
            return Err("StoredOnce");
        }
        if s.post == Post::Done && s.thread.len() != N as usize {
            return Err("AllStored");
        }
        if (s.acked as usize) > s.thread.len() {
            return Err("AckedIsStored");
        }
        if s.got
            .iter()
            .enumerate()
            .any(|(k, &e)| s.thread.get(k) != Some(&e))
        {
            return Err("NoGapNoDup");
        }
        Ok(())
    }
}

fn run(expect: bool, id_after: bool, resume: bool, resend_expect: bool, bare: bool) -> CheckResult {
    check_safety(&Agui {
        expect,
        id_after,
        resume,
        resend_expect,
        bare,
        max_faults: 2,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "AguiThread",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("agui/MC_agui", None, || run(true, true, true, true, false)),
        case("agui/MC_agui_bare", None, || {
            run(true, true, true, true, true)
        }),
        case("agui/MC_agui_no_expect", Some("StoredOnce"), || {
            run(false, true, true, true, false)
        }),
        case("agui/MC_agui_id_at", Some("NoGapNoDup"), || {
            run(true, false, true, true, false)
        }),
        case("agui/MC_agui_from_start", Some("NoGapNoDup"), || {
            run(true, true, false, true, false)
        }),
        // the door as it was: a post fenced by a takeover sent again bare
        case("agui/MC_agui_bare_resend", Some("StoredOnce"), || {
            run(true, true, true, false, true)
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        assert_eq!(cases().len(), 6);
        for c in cases() {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }
}
