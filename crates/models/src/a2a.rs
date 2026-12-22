//! A2A tasks over streams (`crates/agents/src/a2a.rs`): a client's
//! message makes a task, whose state and history are the task's stream; the agent's worker
//! takes it from the agent's inbox stream and appends its status updates; a client cancels it.
//!
//! The client sends a message (`SendMessage`) and sends it again when its answer is lost or
//! the gateway died under it. The gateway stores the task's first event in its stream, queues
//! the task in the inbox, then answers (`Http::a2a_message`). A worker takes a task from the
//! inbox, moves it to working, then completes it; a client cancels it meanwhile
//! (`Http::a2a_write`, both). Each write reads the task's stream, decides, and appends.
//!
//! Invariants: `OneTask` (one message makes one task), `SubmittedFirst` (a task's stream
//! starts submitted, and is never submitted again), `TerminalIsFinal` (nothing follows a
//! completed or canceled status), `AnsweredIsQueued` (a client told of its task has it in the
//! inbox) and `QueuedIsStored` (a worker finds every task the inbox names). Rules, a switch
//! each, every one of which off fails:
//! - `derived`: the task's id is the message's (`a2a::task_id`): a try sent again finds the
//!   task the first one stored. Off: a retry after a lost answer makes a second task.
//! - `stored_first`: the task's stream is written before the inbox is (`Http::a2a_message`).
//!   Off: a worker takes a task that is not there yet.
//! - `requeue`: a try that finds its task stored queues it again (`Http::a2a_message`). Off: a
//!   gateway that died between the two steps leaves a task no worker hears of, and the retry
//!   answers it.
//! - `checked`: a write is decided on the task as read (`a2a::Task::apply`): nothing after a
//!   terminal state, submitted only first. Off: a cancel lands on a completed task.
//! - `cas`: a write appends at the sequence number its read ended at (`Http::a2a_write`,
//!   `Leader0-Expect-Seq` of the task's owned stream), and reads again if another write came
//!   between. Off: a worker's completion and a cancel decided on the same read both land.

use crate::checker::{Case, CheckResult, Model, check_safety};

const TRIES: usize = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Ev {
    Submitted,
    Working,
    Completed,
    Canceled,
}

fn terminal(e: Ev) -> bool {
    matches!(e, Ev::Completed | Ev::Canceled)
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Try {
    Unsent,
    Sent,
    /// The first step done; whether this try made the task (`created`).
    Half(bool),
    /// Both done, the answer on its way.
    Ready,
    Done,
}

/// A writer (the worker, or a cancel): to read the task, or holding a read of it.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Pen {
    Idle,
    Reread {
        task: u8,
        target: Ev,
    },
    Read {
        task: u8,
        len: u8,
        last: Ev,
        target: Ev,
    },
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct State {
    tries: [Try; TRIES],
    streams: [Vec<Ev>; TRIES],
    inbox: Vec<u8>,
    taken: u8,
    worker: Pen,
    cancel: Pen,
    canceled: bool,
    acked: bool,
    missing: bool,
    faults: u8,
}

struct A2a {
    derived: bool,
    stored_first: bool,
    requeue: bool,
    checked: bool,
    cas: bool,
    max_faults: u8,
}

impl A2a {
    fn id(&self, try_: usize) -> u8 {
        if self.derived { 0 } else { try_ as u8 }
    }

    /// Store (`Http::a2a_message` → `Http::a2a_write` of the task's first event): whether
    /// this try made the task. (An append at sequence number 0 is atomic: a create never
    /// races a create, since a client's tries go one after another.)
    fn store(&self, s: &mut State, id: u8) -> bool {
        let stream = &mut s.streams[id as usize];
        let created = stream.is_empty();
        if created {
            stream.push(Ev::Submitted);
        }
        created
    }

    /// A writer's read-and-write step (`Http::a2a_write`), as `pen` stands: the states it
    /// leads to, with the pen after it.
    fn write(&self, s: &State, pen: Pen, out: &mut Vec<(State, Pen)>) {
        match pen {
            Pen::Idle => {}
            Pen::Reread { task, target } => {
                let st = &s.streams[task as usize];
                let Some(&last) = st.last() else {
                    // (a write to a task that is not there: refused, TaskNotFound)
                    return out.push((s.clone(), Pen::Idle));
                };
                let len = st.len() as u8;
                out.push((
                    s.clone(),
                    Pen::Read {
                        task,
                        len,
                        last,
                        target,
                    },
                ));
            }
            Pen::Read {
                task,
                len,
                last,
                target,
            } => {
                let st = &s.streams[task as usize];
                if self.cas && st.len() as u8 != len {
                    // (`seq_mismatch`: read again)
                    return out.push((s.clone(), Pen::Reread { task, target }));
                }
                if self.checked && (terminal(last) || target == Ev::Submitted) {
                    // (refused: TaskNotCancelable, or UnsupportedOperation)
                    return out.push((s.clone(), Pen::Idle));
                }
                let mut ns = s.clone();
                ns.streams[task as usize].push(target);
                let after = match target {
                    Ev::Working => Pen::Reread {
                        task,
                        target: Ev::Completed,
                    },
                    _ => Pen::Idle,
                };
                out.push((ns, after));
            }
        }
    }
}

impl Model for A2a {
    type State = State;

    fn init(&self) -> Vec<State> {
        vec![State {
            tries: [Try::Unsent; TRIES],
            streams: Default::default(),
            inbox: vec![],
            taken: 0,
            worker: Pen::Idle,
            cancel: Pen::Idle,
            canceled: false,
            acked: false,
            missing: false,
            faults: 0,
        }]
    }

    fn next(&self, s: &State, out: &mut Vec<State>) {
        let fault = s.faults < self.max_faults;
        // Send: the client's next try, once every earlier one is done and none was answered
        if let Some(i) = s.tries.iter().position(|t| *t == Try::Unsent)
            && s.tries[..i].iter().all(|t| *t == Try::Done)
            && !s.acked
        {
            let mut ns = s.clone();
            ns.tries[i] = Try::Sent;
            out.push(ns);
        }
        for i in 0..TRIES {
            let id = self.id(i);
            let mut ns = s.clone();
            match s.tries[i] {
                // the first step: store, or (`stored_first` off) queue
                Try::Sent => {
                    let created = match self.stored_first {
                        true => self.store(&mut ns, id),
                        false => {
                            ns.inbox.push(id);
                            false
                        }
                    };
                    ns.tries[i] = Try::Half(created);
                }
                // the second: queue (a try that found its task stored only if `requeue`), or
                // store
                Try::Half(created) => {
                    match self.stored_first {
                        true if created || self.requeue => ns.inbox.push(id),
                        true => {}
                        false => _ = self.store(&mut ns, id),
                    }
                    ns.tries[i] = Try::Ready;
                }
                // the answer heard
                Try::Ready => {
                    ns.acked = true;
                    ns.tries[i] = Try::Done;
                }
                Try::Unsent | Try::Done => continue,
            }
            out.push(ns);
            // the gateway dies under the try, or its answer is lost
            if fault {
                let mut ns = s.clone();
                ns.faults += 1;
                ns.tries[i] = Try::Done;
                out.push(ns);
            }
        }
        // Take: the worker's next inbox entry (`a2a_worker` in the tests; any worker)
        if s.worker == Pen::Idle && (s.taken as usize) < s.inbox.len() {
            let task = s.inbox[s.taken as usize];
            let mut ns = s.clone();
            ns.taken += 1;
            match s.streams[task as usize].last() {
                None => ns.missing = true,
                // (a task it moved past already: a duplicate entry, skipped)
                Some(&last) if last != Ev::Submitted => {}
                Some(&last) => {
                    let len = s.streams[task as usize].len() as u8;
                    ns.worker = Pen::Read {
                        task,
                        len,
                        last,
                        target: Ev::Working,
                    };
                }
            }
            out.push(ns);
        }
        let mut steps = vec![];
        self.write(s, s.worker, &mut steps);
        for (mut ns, pen) in steps.drain(..) {
            ns.worker = pen;
            out.push(ns);
        }
        // Cancel: the client cancels a task it may know of, once
        if !s.canceled {
            for task in 0..TRIES as u8 {
                if !s.streams[task as usize].is_empty() {
                    let mut ns = s.clone();
                    ns.canceled = true;
                    ns.cancel = Pen::Reread {
                        task,
                        target: Ev::Canceled,
                    };
                    out.push(ns);
                }
            }
        }
        self.write(s, s.cancel, &mut steps);
        for (mut ns, pen) in steps {
            ns.cancel = pen;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
        if s.streams.iter().filter(|st| !st.is_empty()).count() > 1 {
            return Err("OneTask");
        }
        for st in &s.streams {
            if st
                .iter()
                .enumerate()
                .any(|(i, e)| (i == 0) != (*e == Ev::Submitted))
            {
                return Err("SubmittedFirst");
            }
            if st.iter().rev().skip(1).any(|e| terminal(*e)) {
                return Err("TerminalIsFinal");
            }
        }
        let queued = |id: &u8| !s.streams[*id as usize].is_empty();
        if s.acked && !s.inbox.iter().any(queued) {
            return Err("AnsweredIsQueued");
        }
        if s.missing {
            return Err("QueuedIsStored");
        }
        Ok(())
    }
}

fn run(derived: bool, stored_first: bool, requeue: bool, checked: bool, cas: bool) -> CheckResult {
    check_safety(&A2a {
        derived,
        stored_first,
        requeue,
        checked,
        cas,
        max_faults: 2,
    })
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "A2aTasks",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("a2a/MC_a2a", None, || run(true, true, true, true, true)),
        case("a2a/MC_a2a_fresh_id", Some("OneTask"), || {
            run(false, true, true, true, true)
        }),
        case("a2a/MC_a2a_queued_first", Some("QueuedIsStored"), || {
            run(true, false, true, true, true)
        }),
        case("a2a/MC_a2a_no_requeue", Some("AnsweredIsQueued"), || {
            run(true, true, false, true, true)
        }),
        case("a2a/MC_a2a_unchecked", Some("TerminalIsFinal"), || {
            run(true, true, true, false, true)
        }),
        case("a2a/MC_a2a_stale", Some("TerminalIsFinal"), || {
            run(true, true, true, true, false)
        }),
    ]
}
