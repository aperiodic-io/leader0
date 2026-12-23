//! Equivalence checks for the coordinator's decisions (spec/OWNED.md §8): random answers through
//! the pure functions and independent copies of the inline logic before them, which
//! `coordinator::model_coordinator`'s reference uses too. No quorum or ranking helper is shared
//! between the implementation and its oracle. Core checks its own half the same way.

use super::*;
use crate::owner::decide;
use anyhow::ensure;
use proptest::prelude::*;
use std::collections::BTreeSet;

fn raw_log() -> impl Strategy<Value = Vec<(u64, u64)>> {
    prop::collection::vec((0u64..5, 0u64..5), 0..4)
}

fn raw_nonempty_log() -> impl Strategy<Value = Vec<(u64, u64)>> {
    prop::collection::vec((1u64..5, 0u64..5), 1..4)
}

fn refusal() -> impl Strategy<Value = Refused> {
    prop_oneof![
        Just(Refused::Malformed),
        Just(Refused::Written),
        (0u64..10).prop_map(Refused::Fenced),
        (0u64..10).prop_map(Refused::Deleted),
    ]
}

pub(crate) fn old_best(copies: &[Snapshot]) -> Option<&Snapshot> {
    let rank = |c: &Snapshot| {
        c.log
            .iter()
            .rev()
            .find(|r| r.1 <= c.held)
            .map_or(0, |r| r.0)
    };
    copies.iter().max_by_key(|c| (rank(c), c.held))
}

pub(crate) fn old_handed(live: &[Snapshot], log: &[(u64, u64)], len: u64) -> Option<Snapshot> {
    let writer = |log: &[(u64, u64)], k| log.iter().rev().find(|r| r.1 <= k).map(|r| r.0);
    live.iter()
        .filter(|c| {
            c.ckpt
                .is_some_and(|k| k < len && writer(&c.log, k) == writer(log, k))
        })
        .max_by_key(|c| c.ckpt)
        .cloned()
}

pub(crate) fn old_source(held: &[(usize, u64)], len: u64, round: usize) -> Option<usize> {
    let holders: Vec<usize> = (0..held.len()).filter(|&i| held[i].1 >= len).collect();
    holders.get(round % holders.len().max(1)).copied()
}

pub(crate) fn old_from_zero(log: &[(u64, u64)]) -> bool {
    log.first().is_none_or(|r| r.1 == 0)
}

pub(crate) fn old_runs(c: &Snapshot, epoch: u64) -> Vec<(u64, u64)> {
    let mut log: Vec<_> = c.log.iter().copied().filter(|r| r.1 < c.held).collect();
    log.push((epoch, c.held));
    log
}

pub(crate) fn old_run_of(log: &[(u64, u64)], seq: u64) -> (u64, u64) {
    let i = log
        .iter()
        .rposition(|r| r.1 <= seq)
        .expect("a log starts at 0");
    (log[i].0, log.get(i + 1).map_or(u64::MAX, |r| r.1))
}

pub(crate) fn old_fetch_bound(
    log: &[(u64, u64)],
    len: u64,
    seq: u64,
) -> anyhow::Result<(u64, u64)> {
    let start = log.first().map_or(0, |r| r.1);
    ensure!(
        seq >= start,
        "{seq} is below the log, which starts at {start}"
    );
    let (epoch, end) = old_run_of(log, seq);
    Ok((epoch, end.min(len)))
}

pub(crate) fn old_refused(why: &[Refused], got: usize, need: usize) -> anyhow::Error {
    let worst = why.iter().max_by_key(|r| match r {
        Refused::Deleted(e) => (2, *e),
        Refused::Fenced(e) => (1, *e),
        Refused::Written => (0, 1),
        Refused::Malformed => (0, 0),
    });
    match worst {
        Some(r) => anyhow::Error::new(*r).context(format!("{got} of the {need} nodes needed")),
        None => anyhow::anyhow!("{got} of the {need} nodes needed answered"),
    }
}

pub(crate) fn old_not_taken(
    why: &[Refused],
    unsent: usize,
    nodes: usize,
    got: usize,
    need: usize,
) -> anyhow::Error {
    match !why.is_empty() && why.len() + unsent == nodes {
        true => old_refused(why, got, need),
        false => anyhow::anyhow!(
            "{got} of the {need} nodes needed took the log, {} of {nodes} refused it: outcome unknown",
            why.len()
        ),
    }
}

pub(crate) fn old_enough(ids: &[u32], took: &[usize], need: usize, lists: &[Vec<u32>]) -> bool {
    let took_ids: BTreeSet<u32> = took.iter().filter_map(|&i| ids.get(i)).copied().collect();
    let in_list = |l: &Vec<u32>| l.iter().filter(|id| took_ids.contains(id)).count();
    took.len() >= need && (lists.iter()).all(|l| l.is_empty() || in_list(l) * 2 > l.len())
}

pub(crate) fn old_with_unknown(e: anyhow::Error, ids: &[u32], lists: &[Vec<u32>]) -> anyhow::Error {
    let known: BTreeSet<u32> = ids.iter().copied().collect();
    match lists.iter().any(|l| l.iter().any(|id| !known.contains(id))) {
        true => {
            e.context("a list of the stream names a node added since the takeover: take over again")
        }
        false => e,
    }
}

pub(crate) fn old_not_promised(
    why: &[Refused],
    ids: &[u32],
    lists: &[Vec<u32>],
    promised: usize,
    need: usize,
) -> anyhow::Error {
    if promised < need {
        return old_refused(why, promised, need);
    }
    let e = anyhow::anyhow!(
        "{promised} of the stream's nodes promised, not a majority of each list its nodes name: \
         its nodes changed under the takeover"
    );
    old_with_unknown(e, ids, lists)
}

pub(crate) enum OldAnswer {
    Copy(Snapshot),
    Refused(Refused),
    None,
}

pub(crate) fn old_promise_answer(node: usize, answer: Option<PromiseReply>) -> OldAnswer {
    match answer {
        Some((log, _, None, _)) if !old_from_zero(&log) => OldAnswer::Refused(Refused::Malformed),
        Some((log, held, None, ckpt)) => OldAnswer::Copy(Snapshot {
            node,
            log,
            held,
            ckpt,
        }),
        Some((_, _, Some(r), _)) => OldAnswer::Refused(r),
        None => OldAnswer::None,
    }
}

pub(crate) struct OldAdopted {
    pub(crate) source: Snapshot,
    pub(crate) log: Vec<(u64, u64)>,
    pub(crate) len: u64,
    pub(crate) ckpt: Option<u64>,
    pub(crate) ckpt_node: Option<usize>,
}

pub(crate) fn old_adopt(copies: &[Snapshot], floor: u64, epoch: u64) -> OldAdopted {
    let live: Vec<Snapshot> = copies
        .iter()
        .filter(|c| c.log.iter().all(|r| r.0 >= floor))
        .cloned()
        .collect();
    let empty = Snapshot {
        node: 0,
        log: vec![],
        held: 0,
        ckpt: None,
    };
    let b = old_best(&live).cloned().unwrap_or(empty);
    let (log, len) = (old_runs(&b, epoch), b.held);
    let c = old_handed(&live, &log, len);
    OldAdopted {
        source: b,
        log,
        len,
        ckpt: c.as_ref().and_then(|c| c.ckpt),
        ckpt_node: c.map(|c| c.node),
    }
}

pub(crate) fn old_current(epoch: u64, said: &[(usize, u64, u64)]) -> bool {
    said.iter()
        .all(|&(_, fence, deleted)| fence <= epoch && deleted <= epoch)
}

pub(crate) fn old_newer_of_answers(said: &[(u64, u64)], node_count: usize) -> Option<(u64, u64)> {
    (said.len() > node_count / 2).then(|| {
        let newest = |f: fn(&(u64, u64)) -> u64| said.iter().map(f).max().unwrap_or(0);
        (newest(|s| s.0), newest(|s| s.1))
    })
}

pub(crate) fn old_missing_owner(epoch: u64, newest: Option<(u64, u64)>) -> MissingOwner {
    match newest {
        Some((_, floor)) if floor > epoch => MissingOwner::Deleted(floor),
        Some((fence, _)) if fence > epoch => MissingOwner::Fenced(fence),
        _ => MissingOwner::Reclaim,
    }
}

fn same_snapshot(a: &Snapshot, b: &Snapshot) -> bool {
    a.node == b.node && a.log == b.log && a.held == b.held && a.ckpt == b.ckpt
}

fn same_err(a: anyhow::Error, b: anyhow::Error) -> bool {
    format!("{a:#}") == format!("{b:#}")
        && a.downcast_ref::<Refused>() == b.downcast_ref::<Refused>()
}

/// Why: a node a claim's answers name twice is one node: it covers its list once, and two of
/// its answers are not two nodes of it (`of_list`).
#[test]
fn a_node_named_twice_covers_its_list_once() {
    assert!(decide::claimed(&[1], &[0, 0], 1, &[vec![1]], false));
    assert!(!decide::claimed(&[1, 2], &[0, 0], 2, &[vec![1, 2]], false));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]
    /// Why (crates/models/src/owned_writer.rs, rules `fence_set`, `owned_log`): a claim's
    /// quorum is what keeps a plain writer's acknowledged batch and an owner apart. Against
    /// a reference written from the rule, not from `decide`: with no owner's log handed over,
    /// every node of the stream and of each list named (`n - k + 1` with `k = 1`); with one, a
    /// majority of each (the old `enough`). Its reason is told only when it needed more than a
    /// majority.
    #[test]
    fn a_claim_needs_every_node_until_an_owner_s_log_is_handed_over(
        ids in prop::collection::vec(0u32..40, 0..6),
        took in prop::collection::vec(0usize..6, 0..6),
        nodes in 0usize..7,
        lists in lists(),
        owned in any::<bool>(),
    ) {
        let majority = nodes / 2 + 1;
        let of: BTreeSet<u32> = took.iter().filter_map(|&i| ids.get(i)).copied().collect();
        let want = match owned {
            true => old_enough(&ids, &took, majority, &lists),
            false => took.len() >= nodes.max(majority) && lists.iter().flatten().all(|id| of.contains(id)),
        };
        prop_assert_eq!(decide::claimed(&ids, &took, nodes, &lists, owned), want);
        prop_assert_eq!(decide::claim_need(nodes, owned), if owned { majority } else { nodes.max(1) });
        let said = format!("{:#}", decide::unclaimed(anyhow::anyhow!("x"), owned, nodes));
        prop_assert_eq!(said.contains("no owner has held"), !owned && nodes > 2, "{}", said);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]
    /// Why: quorum counting, list-majority checks, refusal classification and the errors a
    /// takeover or append returns are the coordinator's quorum decisions (`Own`, `Append`,
    /// `Refuse`, `Serve`); they must match the old inline logic on every list and answer set.
    #[test]
    fn quorum_and_refusal_decisions_match_the_old_inline_logic(
        ids in prop::collection::vec(0u32..40, 0..6),
        took in prop::collection::vec(0usize..6, 0..6),
        need in 0usize..6,
        lists in lists(),
        why in prop::collection::vec(refusal(), 0..5),
        unsent in 0usize..5,
        nodes in 0usize..6,
        got in 0usize..6,
        promised in 0usize..6,
    ) {
        prop_assert_eq!(decide::enough(&ids, &took, need, &lists), old_enough(&ids, &took, need, &lists));
        prop_assert!(same_err(
            decide::not_promised(why.clone(), &ids, &lists, promised, need),
            old_not_promised(&why, &ids, &lists, promised, need),
        ));
        prop_assert!(same_err(
            decide::not_taken(why.clone(), unsent, nodes, got, need),
            old_not_taken(&why, unsent, nodes, got, need),
        ));
        prop_assert!(same_err(
            decide::with_unknown(anyhow::anyhow!("x"), &ids, &lists),
            old_with_unknown(anyhow::anyhow!("x"), &ids, &lists),
        ));
        prop_assert!(same_err(
            decide::refused(why.clone(), got, need),
            old_refused(&why, got, need),
        ));
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]
    /// Why: promise-answer classification, catch-up bounds, current-owner and forgotten-claim
    /// checks are ballot/fence/prefix decisions; compare them with the old inline formulas.
    #[test]
    fn ballot_and_prefix_decisions_match_the_old_inline_logic(
        answer in prop::option::of((
            prop_oneof![Just(vec![(1u64, 0)]), raw_log()],
            0u64..12,
            prop::option::of(refusal()),
            prop::option::of(0u64..12),
        )),
        node in 0usize..10,
        epoch in 0u64..10,
        len in 0u64..10,
        seq in 0u64..10,
        log in raw_nonempty_log(),
        held in prop::collection::vec((0usize..5, 0u64..8), 0..5),
        round in 0usize..10,
        said in prop::collection::vec((0usize..5, 0u64..12, 0u64..12), 0..5),
        pairs in prop::collection::vec((0u64..12, 0u64..12), 0..5),
        node_count in 0usize..6,
        newest in prop::option::of((0u64..12, 0u64..12)),
        why in prop::collection::vec(refusal(), 0..4),
    ) {
        let old_ans = old_promise_answer(node, answer.clone());
        let new_ans = decide::promise_answer(node, answer);
        match (new_ans, old_ans) {
            (PromiseAnswer::Copy(a), OldAnswer::Copy(b)) => prop_assert!(same_snapshot(&a, &b)),
            (PromiseAnswer::Refused(a), OldAnswer::Refused(b)) => prop_assert_eq!(a, b),
            (PromiseAnswer::None, OldAnswer::None) => {}
            _ => prop_assert!(false, "classification differs"),
        }
        prop_assert_eq!(decide::source(&held, len, round), old_source(&held, len, round));
        prop_assert_eq!(decide::current(epoch, &said), old_current(epoch, &said));
        prop_assert_eq!(
            decide::newer_of_answers(&pairs, node_count),
            old_newer_of_answers(&pairs, node_count)
        );
        prop_assert_eq!(
            decide::missing_owner(epoch, newest),
            old_missing_owner(epoch, newest)
        );
        prop_assert_eq!(decide::current(epoch, &said), old_current(epoch, &said));
        // logs for fetch_bound, run_of and catch-up bounds
        let fb_new = decide::fetch_bound(&log, len, seq);
        let fb_old = old_fetch_bound(&log, len, seq);
        prop_assert_eq!(fb_new.is_ok(), fb_old.is_ok());
        match (fb_new, fb_old) {
            (Ok(a), Ok(b)) => prop_assert_eq!(a, b),
            (Err(a), Err(b)) => prop_assert_eq!(format!("{a:#}"), format!("{b:#}")),
            _ => prop_assert!(false),
        }
        let start = log.first().map_or(0, |r| r.1);
        let at = start + seq % 3;
        prop_assert_eq!(decide::run_of(&log, at), old_run_of(&log, at));
        let first = decide::sync_first(&log, at, Some(seq));
        prop_assert_eq!(first, Some(seq).map_or(old_run_of(&log, at).1, |f| f));
        let none_first = decide::sync_first(&log, at, None);
        prop_assert_eq!(none_first, old_run_of(&log, at).1);
        prop_assert_eq!(decide::sync_gone(seq, len), seq.min(len));
        prop_assert_eq!(decide::sync_takes_gone(seq, held.len() as u64), seq > held.len() as u64);
        prop_assert_eq!(
            decide::fenced(&why),
            why.iter().any(|r| matches!(r, Refused::Fenced(_)))
        );
        prop_assert_eq!(decide::took(seq, len), seq >= len);
        prop_assert_eq!(decide::append_needs_catch_up(seq >= len), seq < len);
        prop_assert_eq!(
            decide::source_index(&held, len),
            held.iter().position(|h| h.1 >= len)
        );
        prop_assert_eq!(decide::expect_matches(Some(seq), len), seq == len);
        prop_assert_eq!(decide::expect_matches(None, len), true);
        prop_assert_eq!(decide::from_zero(&log), old_from_zero(&log));
    }
}

/// The ids of `mask`'s bits, from `first` up.
fn on(first: u32, mask: u32) -> Vec<u32> {
    let bits = (0..32).filter(|i| mask >> i & 1 == 1);
    bits.map(|i| first + i).collect()
}

/// The lists answers name: of ids below 40, so past 32 too.
fn lists() -> impl Strategy<Value = Vec<Vec<u32>>> {
    let ids = prop_oneof![0u32..6, 0u32..40];
    let list = prop::collection::btree_set(ids, 0..6).prop_map(|l| l.into_iter().collect());
    prop::collection::vec(list, 0..4)
}

/// Why: majority counting is the quorum rule (`Own`, `Append`, `OldAck`; `majority_tail`,
/// `joint`): every mask, need and list boundary must agree with the old formula, including
/// duplicate ids, ids past 32 (a mask wrapped or dropped them) and a list naming an id the cluster no longer has.
#[test]
fn quorum_rules_cover_canonical_lists() {
    for (first, ids) in [
        (0, vec![0u32, 1, 2, 3, 4]),
        (0, vec![0, 0, 1, 2]),
        (0, vec![0, 31, 32, 33]),
        (30, vec![30, 31, 32, 33, 34]),
    ] {
        for mask in 0u32..32 {
            let took: Vec<usize> = (0..5).filter(|i| mask & (1 << i) != 0).collect();
            for need in 0usize..=5 {
                for l in [0u32, 1, 2, 3, 7, 15, 31, u32::MAX] {
                    let l = on(first, l);
                    let (five, all) = (on(first, 31), on(first, u32::MAX));
                    for lists in [vec![], vec![l.clone()], vec![l.clone(), five], vec![l, all]] {
                        assert_eq!(
                            decide::enough(&ids, &took, need, &lists),
                            old_enough(&ids, &took, need, &lists),
                            "ids {ids:?}, took {took:?}, need {need}, lists {lists:?}"
                        );
                    }
                }
            }
        }
    }
    for (ids, lists) in [
        (vec![1u32, 2, 3], vec![vec![1]]),
        (vec![1, 1, 2], vec![vec![1]]),
        (vec![1, 2, 3], vec![vec![1, 4]]),
        (vec![1, 2, 3], vec![vec![4]]),
        (vec![33, 2], vec![vec![2, 33]]),
        (vec![33, 2], vec![vec![1]]),
        (vec![], vec![vec![0]]),
        (vec![1, 2], vec![vec![]]),
    ] {
        let new = decide::with_unknown(anyhow::anyhow!("x"), &ids, &lists);
        let old = old_with_unknown(anyhow::anyhow!("x"), &ids, &lists);
        assert_eq!(format!("{new:#}"), format!("{old:#}"));
    }
}
