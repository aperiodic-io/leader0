//! Crash tests on the real `streams.redb` database (`Copies`): one at every boundary from
//! receiving a request to releasing its reply, plus a delayed completion from an earlier
//! incarnation and a failed durable write. The engine is the production `Replica`, driven
//! by `Copies::drive` over the real database and reopened with `Copies::open_dir`.

use super::*;
use crate::owned::{Copies, Copy, Drive};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

fn open(dir: &std::path::Path) -> Copies {
    Copies::open_dir(dir).unwrap()
}

fn wait(c: &Copies, stream: &str, event: Event) -> anyhow::Result<(Replica, Vec<Action>)> {
    let inc = c.incarnation();
    let mut start = Some(move |old: Copy| (Replica::new(inc, old), event));
    let Some(Drive::Ready { engine, actions }) =
        c.drive(stream, true, 0, None, &mut start, |_, _| false, |_| ())?
    else {
        unreachable!("a waiting drive is ready")
    };
    Ok((engine, actions))
}

fn probe(c: &Copies, stream: &str, event: Event) -> Drive {
    let inc = c.incarnation();
    let mut start = Some(move |old: Copy| (Replica::new(inc, old), event));
    c.drive(stream, false, 0, None, &mut start, |_, _| false, |_| ())
        .unwrap()
        .expect("the copies write lock is free")
}

fn answer(mut engine: Replica, actions: Vec<Action>) -> Answer {
    let mut queue: std::collections::VecDeque<Action> = actions.into();
    loop {
        match queue.pop_front().expect("an action") {
            Action::Observe(Observe::Held { id }) => {
                let next = engine.step(Event::Held {
                    id,
                    held: 0,
                    acked: 0,
                });
                for a in next.into_iter().rev() {
                    queue.push_front(a);
                }
            }
            Action::Reply { answer, .. } => return answer,
            Action::Acked { .. } | Action::GoneBelow { .. } => {}
            other => panic!("unexpected action after the drive: {other:?}"),
        }
    }
}

/// Why: a request dropped after it is received, before its decision or write, leaves the
/// durable record as it was; nothing of the request survives a restart.
#[test]
fn a_crash_after_receive_persists_nothing() {
    let d = tempfile::tempdir().unwrap();
    {
        let c = open(d.path());
        let id = c.next_id();
        let mut engine = Replica::new(c.incarnation(), c.get("s").unwrap());
        let actions = engine.step(Event::Promise {
            id,
            epoch: 2,
            written: false,
        });
        assert!(matches!(
            actions.as_slice(),
            [Action::Observe(Observe::Floor { .. })]
        ));
        // (the request's future is dropped here: its engine and pending state go)
    }
    let c = open(d.path());
    assert_eq!(c.get("s").unwrap(), Copy::default());
}

/// Why: a crash after the decision and before the write (the probe returned a staged record
/// that was never committed) leaves the previous durable record and fence intact.
#[test]
fn a_crash_after_decision_and_before_write_keeps_the_old_record() {
    let d = tempfile::tempdir().unwrap();
    {
        let c = open(d.path());
        let id = c.next_id();
        let (engine, actions) = wait(
            &c,
            "s",
            Event::Promise {
                id,
                epoch: 1,
                written: false,
            },
        )
        .unwrap();
        assert_eq!(
            answer(engine, actions),
            Answer::Copy {
                fence: 1,
                log: vec![],
                held: 0,
                acked: 0,
                refused: None,
                ckpt: None,
                gone: 0,
            }
        );
        let id = c.next_id();
        match probe(
            &c,
            "s",
            Event::Promise {
                id,
                epoch: 2,
                written: false,
            },
        ) {
            Drive::Wait { engine } => assert_eq!(
                engine
                    .pending
                    .as_ref()
                    .expect("a pending request")
                    .staged
                    .fence,
                2
            ),
            _ => panic!("the probe should have staged a persist"),
        }
        // (dropped without writing: the decision's staged record never reaches disk)
    }
    let c = open(d.path());
    assert_eq!(c.get("s").unwrap().fence, 1);
    assert!(c.fences().unwrap().iter().all(|(s, f)| s != "s" || *f == 1));
}

/// Why: a crash after `Db::durable` and before the reply keeps the raised fence on disk: the
/// restart reads it back and an older promise or append is refused.
#[test]
fn a_crash_after_durable_and_before_reply_keeps_the_fence() {
    let d = tempfile::tempdir().unwrap();
    {
        let c = open(d.path());
        let id = c.next_id();
        let (engine, actions) = wait(
            &c,
            "s",
            Event::Promise {
                id,
                epoch: 3,
                written: false,
            },
        )
        .unwrap();
        // (the durable write completed; the host task dies before releasing the reply)
        drop(engine);
        drop(actions);
    }
    let c = open(d.path());
    assert_eq!(c.get("s").unwrap().fence, 3);
    let id = c.next_id();
    let (engine, actions) = wait(
        &c,
        "s",
        Event::Promise {
            id,
            epoch: 2,
            written: false,
        },
    )
    .unwrap();
    assert!(matches!(
        answer(engine, actions),
        Answer::Copy {
            fence: 3,
            refused: Some(Refused::Fenced(3)),
            ..
        }
    ));
}

/// Why: a reply released after its durable write states the fence that is on disk; a restart
/// after the reply never lowers it, and an `Own` of an older epoch is refused.
#[test]
fn a_reply_sent_survives_a_restart() {
    let d = tempfile::tempdir().unwrap();
    {
        let c = open(d.path());
        let id = c.next_id();
        let (engine, actions) = wait(
            &c,
            "s",
            Event::Promise {
                id,
                epoch: 4,
                written: false,
            },
        )
        .unwrap();
        assert_eq!(
            answer(engine, actions),
            Answer::Copy {
                fence: 4,
                log: vec![],
                held: 0,
                acked: 0,
                refused: None,
                ckpt: None,
                gone: 0,
            }
        );
    }
    let c = open(d.path());
    assert_eq!(c.get("s").unwrap().fence, 4);
    let id = c.next_id();
    let (engine, actions) = wait(
        &c,
        "s",
        Event::Own {
            id,
            epoch: 3,
            log: vec![(3, 0)],
            batch: None,
            gone: 0,
            acked: 0,
            ckpt: None,
            handed: false,
        },
    )
    .unwrap();
    assert!(matches!(
        answer(engine, actions),
        Answer::Copy {
            refused: Some(Refused::Fenced(4)),
            ..
        }
    ));
}

/// Why: after a crash, a delayed completion from the old incarnation (even with the new
/// boot's reset sequence number) releases no reply and changes nothing; the new request
/// persists only when its own write completes.
#[test]
fn a_delayed_completion_after_restart_releases_no_reply() {
    let d = tempfile::tempdir().unwrap();
    let old = {
        let c = open(d.path());
        let id = c.next_id();
        match probe(
            &c,
            "s",
            Event::Promise {
                id,
                epoch: 5,
                written: false,
            },
        ) {
            Drive::Wait { engine } => {
                let inc = c.incarnation();
                let copy = c.get("s").unwrap();
                drop(engine);
                (id, inc, copy)
            }
            _ => panic!("the probe should have staged a persist"),
        }
    };
    let (old_id, old_inc, copy) = old;
    let c = open(d.path());
    assert_ne!(c.incarnation(), old_inc);
    let id = c.next_id();
    assert_eq!(id.seq, old_id.seq, "the new boot's counters start again");
    let mut engine = Replica::new(c.incarnation(), copy);
    assert!(matches!(
        engine
            .step(Event::Promise {
                id,
                epoch: 5,
                written: false
            })
            .as_slice(),
        [Action::Observe(Observe::Floor { .. })]
    ));
    assert!(engine.step(Event::Persisted { id: old_id }).is_empty());
    assert!(engine.step(Event::PersistFailed { id: old_id }).is_empty());
    // (the old completion queued behind our floor observation is ignored too)
    let actions = engine.step(Event::Floor { id, floor: 0 });
    assert!(matches!(actions.as_slice(), [Action::Persist { .. }]));
    let mut start: Option<fn(Copy) -> (Replica, Event)> = None;
    let Some(Drive::Ready {
        mut engine,
        actions,
    }) = c
        .drive("s", true, 0, Some(engine), &mut start, |_, _| false, |_| ())
        .unwrap()
    else {
        unreachable!("a waiting drive is ready")
    };
    assert!(matches!(
        engine.step(Event::Persisted { id: old_id }).as_slice(),
        []
    ));
    assert_eq!(
        answer(engine, actions),
        Answer::Copy {
            fence: 5,
            log: vec![],
            held: 0,
            acked: 0,
            refused: None,
            ckpt: None,
            gone: 0,
        }
    );
    drop(c);
    let c = open(d.path());
    assert_eq!(c.get("s").unwrap().fence, 5);
}

/// Why: a failed write of `streams.redb` fences the node (its fatal flag), returns the error
/// and stores nothing; it is never retried and then acknowledged.
#[test]
fn a_failed_durable_fences_the_node() {
    let d = tempfile::tempdir().unwrap();
    let fail = Arc::new(AtomicBool::new(false));
    let db = crate::summary::Db::open_failing(&d.path().join("streams.redb"), fail.clone());
    let fatal = Arc::new(AtomicBool::new(false));
    db.fence_with(fatal.clone());
    let c = Copies::open(&db, d.path()).unwrap();
    let id = c.next_id();
    let inc = c.incarnation();
    let mut start = Some(move |old: Copy| {
        (
            Replica::new(inc, old),
            Event::Promise {
                id,
                epoch: 1,
                written: false,
            },
        )
    });
    fail.store(true, Ordering::Release);
    let r = c.drive("s", true, 0, None, &mut start, |_, _| false, |_| ());
    assert!(r.is_err(), "the failed durable write is an error");
    assert!(fatal.load(Ordering::Acquire), "the node is fenced");
}

#[test]
#[should_panic(expected = "a waiting drive is ready")]
fn a_wait_drive_is_not_ready() {
    let d = Drive::Wait {
        engine: Replica::new(1, Copy::default()),
    };
    let _ = d.ready();
}

#[test]
/// Why: the `Copies` adapter's helper paths (no start, lock contention, finish helpers) are
/// defensive branches the node tests do not all reach; exercise them directly over a real db.
fn adapter_helper_paths_are_covered() {
    let d = tempfile::tempdir().unwrap();
    let c = open(d.path());
    // drive with neither start nor resume is an error
    let mut none: Option<fn(Copy) -> (Replica, Event)> = None;
    assert!(
        c.drive("s", false, 0, None, &mut none, |_, _| false, |_| ())
            .is_err()
    );
    // lock contention: forget/accept with wait=false return None
    let w = c.writes.lock();
    assert_eq!(c.forget("s", false).unwrap(), None);
    let log = &[(1u64, 0u64)][..];
    assert!(
        c.accept(
            "s",
            1,
            (log, 0, None, 0),
            0,
            true,
            (|_| true, |_| true),
            |_| {},
            false,
        )
        .unwrap()
        .is_none()
    );
    drop(w);
    // finish_actions' action shapes
    let id = Id::new(c.incarnation(), 0);
    let mut engine = Replica::new(c.incarnation(), Copy::default());
    for actions in [
        vec![Action::Observe(Observe::Floor { id })],
        vec![Action::Observe(Observe::Pin {
            id,
            k: 0,
            log: vec![],
        })],
        vec![Action::FenceNode],
    ] {
        let _ = crate::owned::finish_actions(engine, actions, |_| Ok(()));
        engine = Replica::new(c.incarnation(), Copy::default());
    }
    let _ = crate::owned::finish_actions(
        engine,
        vec![Action::Persist {
            id,
            record: Copy::default(),
        }],
        |_| Ok(()),
    );
}

#[test]
/// Why: a write that resumes a probe rebuilds the decision under the write lock, so its
/// checkpoint pin is taken in the same look as the write. A probe's earlier look could be
/// followed by another request's `Keep(None)` and retention trimming the checkpoint; reusing
/// the probe's staged record would store a checkpoint the node no longer holds (`ckpt_held`).
fn a_resumed_probe_pins_again_in_the_write_look() {
    let d = tempfile::tempdir().unwrap();
    let c = open(d.path());
    // seed a log at epoch 1, length 1 (empty acked mark, no checkpoint)
    let id = c.next_id();
    let (engine, actions) = wait(
        &c,
        "s",
        Event::Own {
            id,
            epoch: 1,
            log: vec![(1, 0)],
            batch: None,
            gone: 0,
            acked: 0,
            ckpt: None,
            handed: false,
        },
    )
    .unwrap();
    let _ = answer(engine, actions);
    // Probes look: the told checkpoint 1 is pinned (true) and the staged write needs a persist.
    let pin_ok = Arc::new(AtomicBool::new(true));
    let pin_calls = std::sync::atomic::AtomicUsize::new(0);
    let id = c.next_id();
    let inc = c.incarnation();
    let mut start = Some(move |old: Copy| {
        (
            Replica::new(inc, old),
            Event::Own {
                id,
                epoch: 1,
                log: vec![(1, 0)],
                batch: None,
                gone: 0,
                acked: 2,
                ckpt: Some(1),
                handed: false,
            },
        )
    });
    let probe = {
        let (pin_ok, pin_calls) = (pin_ok.clone(), &pin_calls);
        c.drive(
            "s",
            false,
            0,
            None,
            &mut start,
            |_, _| {
                pin_calls.fetch_add(1, Ordering::Relaxed);
                pin_ok.load(Ordering::Relaxed)
            },
            |_| (),
        )
        .unwrap()
        .expect("the copies lock is free")
    };
    let engine = match probe {
        Drive::Wait { engine } => engine,
        _ => panic!("the probe should need a write"),
    };
    assert_eq!(pin_calls.load(Ordering::Relaxed), 1);
    // Between the probe and its blocking write, retention trims the checkpoint: the pin now
    // says no. The write lock's fresh decision must see that and store no checkpoint.
    pin_ok.store(false, Ordering::Release);
    let mut none: Option<fn(Copy) -> (Replica, Event)> = None;
    let ready = c
        .drive(
            "s",
            true,
            0,
            Some(engine),
            &mut none,
            |_, _| {
                pin_calls.fetch_add(1, Ordering::Relaxed);
                pin_ok.load(Ordering::Relaxed)
            },
            |_| (),
        )
        .unwrap()
        .expect("a waiting drive is ready");
    let (engine, actions) = ready.ready();
    let _ = answer(engine, actions);
    assert_eq!(
        pin_calls.load(Ordering::Relaxed),
        2,
        "the write look re-pinned"
    );
    assert_eq!(c.get("s").unwrap().ckpt, None);
}

#[test]
/// Why: `Copies::accept`'s `gone` argument is the told gone point, as `owned_control` passed
/// it: with a batch (`write_mark` false) the engine's `told_gone` ignores it, both on the
/// reply and on disk (the contract narrowed when the helper went through the engine).
fn a_batch_request_ignores_its_gone_point() {
    let d = tempfile::tempdir().unwrap();
    let c = open(d.path());
    let log = &[(1u64, 0u64)][..];
    let r = c
        .accept_now(
            "s",
            1,
            (log, 0, None, 3),
            0,
            false,
            (|_| true, |_| true),
            |_| {},
        )
        .unwrap();
    assert_eq!(r.map(|c| c.gone), Ok(0));
    assert_eq!(c.get("s").unwrap().gone, 0);
}

#[test]
/// Why: `Copies::accept`'s `still` gates the pin of the checkpoint the request names; a
/// caller saying the checkpoint is not still (`false`) must not let `keeps` take it even when
/// `keeps` itself returns true.
fn a_checkpoint_not_still_is_not_taken_even_if_keeps_says_so() {
    let d = tempfile::tempdir().unwrap();
    let c = open(d.path());
    let log = &[(1u64, 0u64)][..];
    let r = c
        .accept_now(
            "s",
            1,
            (log, 2, Some(1), 0),
            0,
            true,
            (|_| false, |_| true),
            |_| {},
        )
        .unwrap()
        .unwrap();
    assert_eq!(r.ckpt, None);
    assert_eq!(c.get("s").unwrap().ckpt, None);
}
