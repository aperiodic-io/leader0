//! The quorum decisions of an owned stream's coordinator (spec/OWNED.md §8): the ballots, the
//! majorities and the catch-up of `Owner`'s `Promise`, `Own`, `Append`, `CatchUp` and `Read`
//! (crates/models/src/{owned,owned_skew,owned_writer,owner_rpc}.rs). What one copy or one
//! owner's log decides is the node's (`leader0_node::owned::decide`), which a node alone shares. The
//! functions read only their arguments: no I/O, no async, no locks, no clock and no tasks.

pub(crate) use leader0_node::owned::decide::{
    MissingOwner, adopt, adoptable, current, expect_matches, fetch_bound, from_zero, missing_owner,
    overfull, owner_batch_matches, run_of,
};
use leader0_node::owner::Copy as Snapshot;
use leader0_wire::proto::Refused;

/// The node a tell's round `round` catches nodes up from (model `catch_up_idle`): the next,
/// round by round, of those `held` says hold the log through `len`; None if none does.
pub(crate) fn source(held: &[(usize, u64)], len: u64, round: usize) -> Option<usize> {
    let holders: Vec<usize> = (0..held.len()).filter(|&i| held[i].1 >= len).collect();
    holders.get(round % holders.len().max(1)).copied()
}

/// An error that is a node's refusal at a majority, as `Refused`, worst first: deleted, then
/// fenced, then malformed.
pub(crate) fn refused(why: Vec<Refused>, got: usize, need: usize) -> anyhow::Error {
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

/// An append fewer than `need` nodes took: refused only when every node refused it or was
/// sent nothing (down, or no longer in the list: `NotSent`), and one refused (model rule
/// `refuse_unheld`); else unknown.
pub(crate) fn not_taken(
    why: Vec<Refused>,
    unsent: usize,
    nodes: usize,
    got: usize,
    need: usize,
) -> anyhow::Error {
    match !why.is_empty() && why.len() + unsent == nodes {
        true => refused(why, got, need),
        false => anyhow::anyhow!(
            "{got} of the {need} nodes needed took the log, {} of {nodes} refused it: outcome unknown",
            why.len()
        ),
    }
}

/// How many of list `l`'s nodes are among the nodes `took` (by index in `ids`), by id
/// (crates/models/src/holders.rs, rule `counted`).
fn of_list(ids: &[u32], took: &[usize], l: &[u32]) -> usize {
    let took = |id: &&u32| took.iter().any(|&i| ids.get(i) == Some(id));
    l.iter().filter(took).count()
}

/// Whether the nodes `took` are what an owner needs: `need` of them and a majority of each
/// list named in the answers (model `Own`, `Append`, `OldAck`; rules `majority_tail`, `joint`).
pub(crate) fn enough(ids: &[u32], took: &[usize], need: usize, lists: &[Vec<u32>]) -> bool {
    took.len() >= need
        && (lists.iter()).all(|l| l.is_empty() || of_list(ids, took, l) * 2 > l.len())
}

/// The nodes a plain writer's batch may be acknowledged on, at the fewest: a producer's
/// `copies` of 1 (`Node::append_waiting`). Nothing on a stream's nodes records the count a
/// writer used, so a claim assumes the fewest.
pub(crate) const WRITER_COPIES: usize = 1;

/// The promises a claim needs of `nodes` nodes (crates/models/src/owned_writer.rs, rule
/// `fence_set`): `n - k + 1`, `k` a plain writer's fewest copies (`WRITER_COPIES`), never fewer
/// than a majority, so every claim meets every node set a writer's batch was acknowledged on.
/// With `k = 1` that is every node. `owned`: a promise handed over an owner's log, adopted
/// after a claim that every node promised and each of which refuses plain writes since
/// (rule `owned_log`; a raised fence alone is no such sign): a majority.
pub(crate) fn claim_need(nodes: usize, owned: bool) -> usize {
    let majority = nodes / 2 + 1;
    match owned {
        true => majority,
        false => majority.max((nodes + 1).saturating_sub(WRITER_COPIES)),
    }
}

/// Whether a promise handed over an owner's log of the stream's current generation: one above
/// `floor`, the highest delete floor the answers named (crates/models/src/owned_writer.rs,
/// rule `live_log`: a node that missed a delete hands over the deleted generation's log, which
/// says nothing of the new one; a claim's promises meet the delete's majority).
pub(crate) fn owned_above(copies: &[Snapshot], floor: u64) -> bool {
    adoptable(copies, floor).iter().any(|c| !c.log.is_empty())
}

/// Whether the nodes `took` hold a claim (model `Own`): `claim_need` of the stream's `nodes`,
/// and `claim_need` of each list named in the answers (rule `joint`; a writer's batch was
/// acknowledged on the nodes of the list its node went by).
pub(crate) fn claimed(
    ids: &[u32],
    took: &[usize],
    nodes: usize,
    lists: &[Vec<u32>],
    owned: bool,
) -> bool {
    let of = |l: &[u32]| claim_need(l.len(), owned);
    took.len() >= claim_need(nodes, owned)
        && (lists.iter()).all(|l| l.is_empty() || of_list(ids, took, l) >= of(l))
}

/// A takeover's failure `e`, told why when the claim needed every node: no node handed over
/// an owner's log, so a plain writer's batch may be on any one node.
pub(crate) fn unclaimed(e: anyhow::Error, owned: bool, nodes: usize) -> anyhow::Error {
    match owned || claim_need(nodes, false) == nodes / 2 + 1 {
        true => e,
        false => e.context(format!(
            "no owner has held the stream: a claim needs all {nodes} of its nodes' promises, \
             as a plain writer's batch may be on one node alone"
        )),
    }
}

/// A takeover `promised` nodes promised, not what it needs: refused as `refused` says when
/// fewer than `need` promised; enough but not a majority of each list is changed-list unknown.
pub(crate) fn not_promised(
    why: Vec<Refused>,
    ids: &[u32],
    lists: &[Vec<u32>],
    promised: usize,
    need: usize,
) -> anyhow::Error {
    if promised < need {
        return refused(why, promised, need);
    }
    let e = anyhow::anyhow!(
        "{promised} of the stream's nodes promised, not a majority of each list its nodes name: \
         its nodes changed under the takeover"
    );
    with_unknown(e, ids, lists)
}

/// `e`, told to take over again if a list of `lists` names a node not among `ids`.
pub(crate) fn with_unknown(e: anyhow::Error, ids: &[u32], lists: &[Vec<u32>]) -> anyhow::Error {
    match lists.iter().flatten().any(|id| !ids.contains(id)) {
        true => {
            e.context("a list of the stream names a node added since the takeover: take over again")
        }
        false => e,
    }
}

/// Whether a node's promise of `epoch` stands, by its answer to the same promise asked again
/// (OwnedWriter rule `asks_twice`): it gives it anew, wiped since, or refuses it for the fence
/// this claim raised there. A writer's batch it holds by now, a newer claim's fence or no answer:
/// it does not.
pub(crate) fn stands(answer: &Option<PromiseReply>, epoch: u64) -> bool {
    answer
        .as_ref()
        .is_some_and(|a| a.2.as_ref().is_none_or(|r| *r == Refused::Fenced(epoch)))
}

/// The fields of one node's answer to a takeover's promise: its runs, held prefix, refusal
/// and checkpoint.
pub(crate) type PromiseReply = (Vec<(u64, u64)>, u64, Option<Refused>, Option<u64>);

/// What one answer to a takeover's promise is: a copy (after the malformed-runs check), a
/// refusal, or silence from a node not of the stream (model `Promise`).
pub(crate) enum PromiseAnswer {
    Copy(Snapshot),
    Refused(Refused),
    None,
}

/// Classify a node's promise answer (model `Promise`; malformed runs, `delete_refuses`, `fence`).
pub(crate) fn promise_answer(node: usize, answer: Option<PromiseReply>) -> PromiseAnswer {
    match answer {
        Some((log, _, None, _)) if !from_zero(&log) => PromiseAnswer::Refused(Refused::Malformed),
        Some((log, held, None, ckpt)) => PromiseAnswer::Copy(Snapshot {
            node,
            log,
            held,
            ckpt,
        }),
        Some((_, _, Some(r), _)) => PromiseAnswer::Refused(r),
        None => PromiseAnswer::None,
    }
}

/// The newest fence and delete floor of the nodes that answered, if they are more than half
/// of the cluster (model `Read`; rules `fence`, `delete_refuses`, `no_resume`).
pub(crate) fn newer_of_answers(said: &[(u64, u64)], node_count: usize) -> Option<(u64, u64)> {
    (said.len() > node_count / 2).then(|| {
        let newest = |f: fn(&(u64, u64)) -> u64| said.iter().map(f).max().unwrap_or(0);
        (newest(|s| s.0), newest(|s| s.1))
    })
}

/// Whether an append answer holds the batch through `end` (model `Append`, `Adopt`).
pub(crate) fn took(held: u64, end: u64) -> bool {
    held >= end
}

/// Whether an append must catch lagging nodes up before it can decide: not enough took it
/// (model `Append`; rule `catch_up_idle`).
pub(crate) fn append_needs_catch_up(enough: bool) -> bool {
    !enough
}

/// Whether a node's refusal fences the owner, stopping it whatever the others took (model
/// `Append`; rule `fence`).
pub(crate) fn fenced(why: &[Refused]) -> bool {
    why.iter().any(|r| matches!(r, Refused::Fenced(_)))
}

/// The first node in `held` that holds the log through `end`, for an append's catch-up.
pub(crate) fn source_index(held: &[(usize, u64)], end: u64) -> Option<usize> {
    held.iter().position(|h| h.1 >= end)
}

/// The first batch a catch-up source holds at the node's `held` position, or its run's end
/// when the source holds none from there (model `CatchUp`; rule `skip_trimmed`).
pub(crate) fn sync_first(log: &[(u64, u64)], held: u64, first_batch: Option<u64>) -> u64 {
    first_batch.map_or(run_of(log, held).1, |first| first)
}

/// The gone point a catch-up tells a node: the first missing sequence number, no further
/// than the owner's acknowledged length (model `CatchUp`; rules `skip_trimmed`, `gone_durable`).
pub(crate) fn sync_gone(first: u64, len: u64) -> u64 {
    first.min(len)
}

/// Whether a catch-up tells the node gone rather than batches (model `CatchUp`; rule
/// `skip_trimmed`).
pub(crate) fn sync_takes_gone(first: u64, held: u64) -> bool {
    first > held
}

#[cfg(test)]
pub(crate) mod model_decide;
