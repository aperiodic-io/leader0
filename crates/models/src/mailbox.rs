//! Agent mailboxes over HTTP: request and reply by correlation id, the Rust
//! SDK's conventions (`clients/rust-agents/src/agent.rs`) in the TypeScript and Python SDKs.
//! Modelled before it is built (AGENTS.md, Formal verification 5): the code is the SDKs'
//! `Requester` and `Mailbox` (`clients/typescript/index.js`, `clients/python/leader0.py`), each
//! action below naming what it is there, and their `model` tests take these steps against the
//! SDK's fake door.
//!
//! One requester sends its requests in turn, each with its correlation id, to one agent's inbox,
//! and waits for each reply on its own reply stream. The agent reads its inbox from its
//! group's committed position, replies, and commits.
//! - `Send` (`Requester.request`): the requester takes its reply stream's position (when its
//!   rule says: before the send), saves it (`Requester.cursor`), and appends the request to
//!   the inbox; it may append it again (a retry after a lost answer: no dedup by default).
//! - `Read` (`Requester.reply`): it reads its reply stream on from its position, one reply,
//!   and takes it if it is its request's (its rule: by correlation id).
//! - `Timeout` (`Requester.reply`'s deadline): it gives up the request and sends its next.
//! - `Restart`: the requester's process dies mid-wait: it waits again from the position it
//!   saved (its rule), or from the stream's end.
//! - `Take` and `Reply` (`Mailbox.next`, the agent's `send` of `reply(m)`): the agent reads the
//!   inbox's next request, and appends its reply to the request's reply stream.
//! - `Commit` (`Mailbox.commit`): it commits its read position as its group's.
//! - `Crash`: the agent dies; it reads on from its group's committed position.
//!
//! Invariants: `OnlyItsReply` (a reply taken for a request is that request's, never a late
//! one of a request given up, nor a duplicate of another) and `Answered` (where nothing more
//! can happen, every request was answered or given up: none waits for good).
//!
//! Its rules, a switch each:
//! - `match_by_id`: a reply is taken only if its correlation id is the request's.
//! - `cursor_before_send`: the reply stream's position is taken before the request is sent
//!   (off: when the wait starts, after the send, past a reply already there).
//! - `persist_cursor`: a requester restarted mid-wait waits from the position it saved (off:
//!   from the stream's end, past a reply that came while it was down).
//! - `commit_after_reply`: the agent commits a request's position after its reply is appended
//!   (off: before, and a crash between loses the request).
//!
//! What the model says: each rule is needed. `match_by_id` off fails `OnlyItsReply` (the reply
//! to a request given up, or an agent's duplicate after a crash, is taken for the next one);
//! the other three each fail `Answered`.

use crate::checker::{Case, CheckResult, Model, check_safety};

/// The requester's requests, sent in turn (ids 1..=REQUESTS).
const REQUESTS: u8 = 2;
/// Entries a stream holds at most: room for a retry and a duplicate reply.
const LEN: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct State {
    /// The inbox's requests (their ids) and the reply stream's replies (the ids they answer).
    inbox: [u8; LEN],
    inbox_len: u8,
    replies: [u8; LEN],
    replies_len: u8,
    /// The requester: the request it is on (REQUESTS + 1: done), whether it is sent and its
    /// wait started, its read position and the one it saved, and what it took for each
    /// request (0: nothing yet, its id: the reply, 255: given up).
    cur: u8,
    sent: bool,
    waiting: bool,
    pos: u8,
    saved: u8,
    got: [u8; REQUESTS as usize],
    /// The agent: its read position, the request it took and has not replied to (0: none),
    /// and its group's committed position.
    apos: u8,
    taken: u8,
    replied: bool,
    committed: u8,
    /// Faults left: a retry, a timeout, a requester's restart, an agent's crash.
    retries: u8,
    timeouts: u8,
    restarts: u8,
    crashes: u8,
    wrong: bool,
}

struct Mailbox {
    match_by_id: bool,
    cursor_before_send: bool,
    persist_cursor: bool,
    commit_after_reply: bool,
}

const GAVE_UP: u8 = 255;

impl Model for Mailbox {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            cur: 1,
            retries: 1,
            timeouts: 1,
            restarts: 1,
            crashes: 1,
            ..Default::default()
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let requesting = s.cur <= REQUESTS;
        // Send (and a retry of it)
        if requesting && (!s.sent || s.retries > 0) && (s.inbox_len as usize) < LEN {
            let mut ns = *s;
            if s.sent {
                ns.retries -= 1;
            } else {
                ns.sent = true;
                if self.cursor_before_send {
                    (ns.pos, ns.saved, ns.waiting) = (s.replies_len, s.replies_len, true);
                }
            }
            ns.inbox[s.inbox_len as usize] = s.cur;
            ns.inbox_len += 1;
            out.push(ns);
        }
        // the wait starts after the send, at the stream's end (the rule off)
        if requesting && s.sent && !s.waiting {
            let mut ns = *s;
            (ns.pos, ns.saved, ns.waiting) = (s.replies_len, s.replies_len, true);
            out.push(ns);
        }
        if requesting && s.waiting {
            // Read
            if s.pos < s.replies_len {
                let mut ns = *s;
                let reply = s.replies[s.pos as usize];
                ns.pos += 1;
                if !self.match_by_id || reply == s.cur {
                    ns.wrong |= reply != s.cur;
                    ns.got[s.cur as usize - 1] = reply;
                    (ns.cur, ns.sent, ns.waiting) = (s.cur + 1, false, false);
                }
                out.push(ns);
            }
            // Timeout
            if s.timeouts > 0 {
                let mut ns = *s;
                ns.timeouts -= 1;
                ns.got[s.cur as usize - 1] = GAVE_UP;
                (ns.cur, ns.sent, ns.waiting) = (s.cur + 1, false, false);
                out.push(ns);
            }
            // Restart
            if s.restarts > 0 {
                let mut ns = *s;
                ns.restarts -= 1;
                ns.pos = if self.persist_cursor {
                    s.saved
                } else {
                    s.replies_len
                };
                out.push(ns);
            }
        }
        // Take (with the rule off, its position committed as it is taken)
        if s.taken == 0 && s.apos < s.inbox_len {
            let mut ns = *s;
            ns.taken = s.inbox[s.apos as usize];
            ns.apos += 1;
            ns.replied = false;
            if !self.commit_after_reply {
                ns.committed = ns.apos;
            }
            out.push(ns);
        }
        // Reply
        if s.taken != 0 && !s.replied && (s.replies_len as usize) < LEN {
            let mut ns = *s;
            ns.replies[s.replies_len as usize] = s.taken;
            ns.replies_len += 1;
            ns.replied = true;
            out.push(ns);
        }
        // Commit
        if s.taken != 0 && s.replied {
            let mut ns = *s;
            ns.committed = s.apos;
            ns.taken = 0;
            out.push(ns);
        }
        // Crash
        if s.crashes > 0 && (s.taken != 0 || s.apos != s.committed) {
            let mut ns = *s;
            ns.crashes -= 1;
            (ns.apos, ns.taken, ns.replied) = (s.committed, 0, false);
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, has_next: bool) -> Result<(), &'static str> {
        if s.wrong {
            return Err("OnlyItsReply");
        }
        if !has_next && s.cur <= REQUESTS {
            return Err("Answered");
        }
        Ok(())
    }
}

fn run(
    match_by_id: bool,
    cursor_before_send: bool,
    persist_cursor: bool,
    commit_after_reply: bool,
) -> CheckResult {
    check_safety(&Mailbox {
        match_by_id,
        cursor_before_send,
        persist_cursor,
        commit_after_reply,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "Mailbox",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("mailbox/MC_mailbox", None, || run(true, true, true, true)),
        // the reply to a request given up (or an agent's second reply, after a crash before
        // its commit) is the next one the requester reads, and is taken for its next request
        case("mailbox/MC_mailbox_no_match", Some("OnlyItsReply"), || {
            run(false, true, true, true)
        }),
        // the reply comes before the wait starts at the stream's end: it is never read
        case(
            "mailbox/MC_mailbox_cursor_after_send",
            Some("Answered"),
            || run(true, false, true, true),
        ),
        // the reply comes while the requester is down, which waits again from the end
        case(
            "mailbox/MC_mailbox_no_saved_cursor",
            Some("Answered"),
            || run(true, true, false, true),
        ),
        // the agent commits the request as it takes it, and dies before its reply
        case("mailbox/MC_mailbox_commit_first", Some("Answered"), || {
            run(true, true, true, false)
        }),
    ]
}
