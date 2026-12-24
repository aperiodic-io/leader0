# An owned stream's nodes by per-epoch configurations

The `OwnedConfig` model (`crates/models/src/owned_config.rs`), what it says of the
cluster's code (`crates/cluster/src/node.rs`), and the gaps it found there, closed (§4). The per-epoch configurations themselves are a design,
not built: they need each stream's configuration chain in the owned copy's record, a format
change that is not proposed here.

## 1. Sources

- **Matchmaker Paxos**: M. Whittaker, N. Giridharan, A. Szekeres, J. M. Hellerstein, H. Howard,
  F. Nawab, I. Stoica, "Matchmaker Paxos: A Reconfigurable Consensus Protocol", Journal of
  Systems Research 1(1), 2021 (arXiv:2007.09468).
  - §3.2: the proposer of round `i` registers its configuration `C_i` with the matchmakers
    (MatchA/MatchB) and learns every earlier one not retired, `H_i`. It runs phase 1 against a
    phase-1 quorum of every configuration in `H_i`, then phase 2 in `C_i` alone.
  - §3.3: the proof, by `P(i)`: no value other than the one proposed in round `i` is chosen
    below `i`.
  - §3.4–3.5 and appendix A: the configurations below `i` may be retired (GarbageA, the
    matchmakers' `w`) once a value is chosen in round `i`, or round `i`'s phase 1 found none,
    or the chosen value is stored on `f + 1` machines and a phase-2 quorum of `C_i` is told so.
  - §4.5: MultiPaxos.
  - §5: reconfiguring the matchmakers themselves.
- **Delos**: M. Balakrishnan et al., "Virtual Consensus in Delos", OSDI 2020.
  - §3.2: a reconfiguration seals the active loglet, reads its tail (`checkTail`), and installs
    the next chain in the MetaStore by a conditional write. An append on a sealed loglet fails.
  - §3.4: originally stated that `checkTail` and its seal check may run in parallel.
- **Erratum** to "Virtual Consensus in Delos", D. Geraghty, M. Balakrishnan, S. Mapara and
  D. Devecsery, 11 July 2025 (maheshba.bitbucket.io/papers/delos-erratum.pdf).
  - A tail check must be linearized before its seal check, and an append before its seal check.
  - The failure they correct: a tail read after a seal returns a position below one an earlier
    read had seen, and an acknowledged append falls outside the new chain.
  - Some zombie appends (those the reconfiguration's tail check saw) do join the log.

## 2. The design checked

The design maps those sources onto owned streams:
- **Round and configuration.** Claim `c` is a round at epoch `c + 1`. Its configuration `C_c` is
  the stream's nodes by the list its node goes by, chosen alongside the claim.
- **Matchmakers.** These are the stream's own nodes, not the control plane. A promise records
  `C_c` in the node's chain, durably (`register_at_promise`), and hands over the configurations
  it holds that are not retired.
- **The seal.** It is the promise's fence: a node fenced at a claim's epoch refuses an older
  owner's appends, and a plain writer's batch (`plain_write_refused`).
- **Phase 1.** It needs a majority of every configuration the claim hears of
  (`phase1_all`), and of every list its promisers go by or went by since they last settled
  (`lists_in_replies`, `Node::owner_lists`). While no owner's log is handed over, it needs every
  node of each (spec/OWNED.md §4.1).
- **Serving.** A node serves a configuration (answers its claims' promises and takes its owner's
  appends) while its list holds the stream, and while the configuration is not retired there,
  its list having left it out or not (`serve_until_retired`; Matchmaker Paxos: a
  configuration's acceptors serve till it is retired).
- **List changes.** A node adopts a list in one step and settles under it in another; a crash
  between them loses nothing, both being durable. It settles only once every node of each list
  it went by since goes by its list or a newer one (`settle_waits`, `Node::peers_go_by`), and
  then takes what every node of those lists holds: their fences (an owned copy comes with its
  fence), entries and writer evidence (`settle_pulls`) and chains (`pull_chain`). The owned
  copies are a rule of their own (`pull_copies`), as the code once took them only at a node new
  to the stream.
- **Plain writes across a list change.** A node not settled acknowledges a plain batch only
  once it is also on `copies` nodes of each list it went by since (`joint_ack`, `Node::joint`).
- **Retirement.** A claim retires the configurations below its own only once its log is
  adopted by a majority of `C_c` (`retire_after_adopt`; Matchmaker Paxos's first scenario). The
  command reaches each node at its own time, and carries `C_c`, as GarbageA's `(i, C_i)` does
  (§3 says what the model shows of that).
- **Release.** A node the list leaves out releases the stream only once every configuration
  naming it is retired there (`release_after_retire`): till then it serves them.
- **The erratum's orderings.** An append's store and fence check are one step at each node
  (`append_before_seal_check`), and a promise looks at what it holds after its fence is
  recorded (`tail_after_seal`).

## 3. Model and results

`OwnedConfig` (crates/models/src/owned_config.rs) has up to five nodes. Three starts: claim 0
established after an owner before it; an owner before it and claim 0's promise round to run,
lists changing meanwhile; and an unclaimed stream with a plain writer acknowledged on one copy.
Claim 1 starts once claim 0 is established (rival rounds are `OwnedStreams`'s). Adopting and
settling a list, each node's retirement, the old owner's append at each node, each plain write
(refused by a node's own fence) and each release are steps of their own. It checks `NoLostAck`,
`Agreement`, `AckKept` (an acknowledged X stays on a majority of `C_0`, or of `C_1` once claim 1
took it: a claim that must meet the configuration finds it among the nodes that serve it) and
`ExclusiveMode`, and one reachability check for progress (`ClaimEstablished`: claim 1
established on a shrink below a majority of the old list after the leaving nodes went by the
new one first).

What no action or invariant reads any more is cleared (`OwnedConfig::forget_dead`): a claim's
promise round once it owns the stream, the append's progress once acknowledged, a released
node's list, fence and retirement, and the chains and owner's logs once the last claim owns the
stream (read then only by a settle that copies them into each other; the owner's logs stay under
rule `settle_hears`, whose settle counts them). It merges states and takes no step away.

| Config | Scenario | Rule off | Verdict |
|---|---|---|---|
| `MC_owned_config_grow` | A → ABC | none | holds, 48,072 states |
| `MC_owned_config_three_raise` | AB → ABC | none | holds, 61,776 |
| `MC_owned_config_three_writer_shrink` | ABC → AB, a plain writer, claims from AB | none | holds, 30,809 |
| `MC_owned_config_raise_one` | ABC → ABCD | none | holds, 1,354,276 |
| `MC_owned_config_shrink_one` | ABCD → ABC | none | holds, 1,731,768 |
| `MC_owned_config_shrink_half` | ABCD → AB | none | holds, 1,585,942 |
| `MC_owned_config_shrink_half_unclaimed` | ABCD → AB, claim 0's round to run | none | holds, 1,586,409 |
| `MC_owned_config_skip_one` | ABC → ABCD → ABC, A and B skipping | none | holds, 10,579,976 |
| `MC_owned_config_raise_five` | ABC → ABCDE | none | holds, 5,675,276 |
| `MC_owned_config_writer` | ABC, a plain writer | none | holds, 5,262 |
| `MC_owned_config_writer_raise` | ABC → ABCD, a plain writer | none | holds, 1,245,356 |
| `MC_owned_config_writer_shrink` | ABCD → ABC, a plain writer, claims from ABC | none | holds, 518,110 |
| `MC_owned_config_shrink_five` (nightly) | ABCDE → ABC | none | holds, 31,285,002 (178 s) |
| `MC_owned_config_shrink_minority` (nightly) | ABCDE → AB | none | holds, 65,478,118 (430 s) |
| `MC_owned_config_raise_back` (nightly) | ABC → ABCDE, claim 0's round to run by a node on ABCDE, claim 1 by one on ABC | none | holds, 116,094,125 (833 s) |
| `MC_owned_config_down_three` | ABC → AB, C down at any time and back | none | holds, 1,649,170 |
| `MC_owned_config_down_writer` | ABCD → ABC, a plain writer, claims from ABC, D down at any time and back | none | holds, 3,156,840 |
| `MC_owned_config_down_shrink` (nightly) | ABCD → ABC, D down at any time and back | none | holds, 10,294,292 (67 s) |
| `MC_owned_config_down_forgotten` | `down_writer`'s | `forget_refuses` (the code as it was) | `ExclusiveMode` |
| `MC_owned_config_down_met_early` | `down_writer`'s | `meet_waits` | `ExclusiveMode` |
| `MC_owned_config_dropped_unfollowed` | the writer's shrink, no node down | `follow_dropped` (the code as it was) | `ExclusiveMode` |
| `MC_owned_config_shrink_half_live` | ABCD → AB, the leaving nodes gone by AB first | none | claim 1 established (reached) |
| `MC_owned_config_shrink_half_stuck` | the same | `serve_until_retired` | claim 1 never established, 1,320,704 states |
| `MC_owned_config_phase1_view` | A → ABC | `phase1_all` | `NoLostAck` |
| `MC_owned_config_chain_unpulled` | A → ABC | `pull_chain` | `NoLostAck` |
| `MC_owned_config_unregistered` | the raise of `raise_back` | `register_at_promise` | `NoLostAck` |
| `MC_owned_config_seal_first` | ABC → ABCD | `append_before_seal_check` (the erratum) | `NoLostAck` |
| `MC_owned_config_tail_first` | ABC → ABCD | `tail_after_seal` (the erratum) | `NoLostAck` |
| `MC_owned_config_settle_early` | the writer's shrink | `settle_waits` | `ExclusiveMode` |
| `MC_owned_config_settle_early_owned` (nightly) | ABCDE → ABC, claim 0's round to run | `settle_waits` | `NoLostAck` (647 s) |
| `MC_owned_config_single_ack` | the writer's raise | `joint_ack` | `ExclusiveMode` |
| `MC_owned_config_no_pull` | the writer's shrink | `settle_pulls` | `ExclusiveMode` |
| `MC_owned_config_lists_unnamed` | the writer's shrink | `lists_in_replies` | `ExclusiveMode` |
| `MC_owned_config_retire_early` | ABCD → AB | `retire_after_adopt` | `AckKept` |
| `MC_owned_config_release_unretired` | ABCD → AB | `release_after_retire` | `AckKept` |
| `MC_owned_config_code_shrink_five` | ABCDE → ABC, by the rules the code has (`CODE`: no configuration kept) | none of them | holds, 427,289 |
| `MC_owned_config_code_shrink_single` | ABC → A, `CODE` | none of them | holds, 4,831 |
| `MC_owned_config_code_shrink_five_writer` | ABCDE → ABC, `CODE`, a plain writer, claims from ABC | none of them | holds, 24,558 |
| `MC_owned_config_code_shrink_five_writer_old` | the same, claim 0 from ABCDE | none of them | holds, 259,254 |
| `MC_owned_config_copies_unpulled` | `code_shrink_five`'s | `pull_copies` (the code as it was) | `NoLostAck` |
| `MC_owned_config_copies_unpulled_single` | `code_shrink_single`'s | `pull_copies` (the code as it was) | `NoLostAck` |
| `MC_owned_config_copies_unpulled_writer` | `code_shrink_five_writer`'s | `pull_copies` (the code as it was) | `ExclusiveMode` holds, 24,919 |

What the model found, each with its config:

1. **A node must settle only after the old list's nodes have moved on** (`settle_waits`). A,
   B and C settled under ABC while D, still on ABCD, took a plain write on one copy: an
   every-node claim of ABC never met it (`MC_owned_config_settle_early`). On an owned stream,
   the same early settle is the counterexample the review of the first draft found (A and B
   settled under ABC before claim 0 registered on C, D and E, then claimed from ABC alone):
   `MC_owned_config_settle_early_owned`.
2. **A node not settled must acknowledge a plain write on the old list's nodes too**
   (`joint_ack`). D, new on ABCD, acknowledged a plain write on its own copy; a claim by nodes
   still on ABC never named ABCD (`MC_owned_config_single_ack`).
3. **A node whose list leaves it out must serve until its configurations are retired**
   (`serve_until_retired`). Without it, once C and D of ABCD went by AB, no claim could gather a
   majority of ABCD again: the stream could never be claimed after a shrink below a majority of
   its old list (`MC_owned_config_shrink_half_stuck` never reaches a claim;
   `MC_owned_config_shrink_half_live`, with the rule, does). The second review of the model
   found this.
4. **And release only after**: released early, a leaving node takes its copies of X away from
   the configuration its claims must still meet (`AckKept`, `MC_owned_config_release_unretired`).
   `retire_after_adopt`'s off config (`MC_owned_config_retire_early`) fails the same way: at
   these bounds claim 1 waits for claim 0, so retiring early shows only as a release too early.
   The rule's purpose in Matchmaker Paxos, a later round's phase 1 missing a configuration of a
   round not yet chosen, needs rival rounds, which `OwnedStreams` checks and this model does not.
5. **The settle must take the chains as well** (`pull_chain`): growing A to ABC, B and C
   settled without A's configurations and claimed from themselves (`MC_owned_config_chain_unpulled`),
   and a node new to the stream must take its sources' fences, or it takes a plain write beside
   an owner.
6. **What the model does not show.** A retirement carrying `C_c`: with two claims, the only
   retirement a phase 1 can meet is of configuration 0, and with the settle rules above the
   model holds without the carrying. That shows no more than that; with chains of three
   configurations and more it is not checked, so the design keeps GarbageA's `(i, C_i)`. A
   released node's silence is no rule: released, it has retired every configuration naming it,
   so it serves none.
7. **Four nodes do not show every rule.** Any majority of ABCD meets any majority of ABC, so
   registration at promise (`MC_owned_config_unregistered`, claim 0 by a node already on ABCDE
   and claim 1 by one still on ABC) and the review's counterexample need five. The writer-side
   rules (`settle_pulls`, `lists_in_replies`) are shown on ABCD → ABC with every claim from a
   node of ABC (`MC_owned_config_no_pull`, `MC_owned_config_lists_unnamed`).
8. **A node that stays must take the owner's log too** (`pull_copies`). ABCDE → ABC, the newest
   owner's log and its acknowledged entry on C, D and E. A and B settled with the entry's batch
   and the log of the owner before, which does not name it, and a claim by the two of them
   numbered over it (`MC_owned_config_copies_unpulled`). `ExclusiveMode` does not need the rule.
   Four nodes do not show it: a majority of ABCD meets every majority of ABC.

`OwnedConfig`'s settle is one step, from every node it may ask. `OwnedSettle`
(crates/models/src/owned_settle.rs) has the parts the code's has: when the copies are taken,
from whom, and by whom they are refused. Five nodes, an older owner's log on each, the newest
owner writing its log and one entry node by node, a claim that failed and left its fence on any
node, the hand-off, and the next claim. It checks `NoLostAck`, `AckHeld` (an acknowledged
entry is held, batch and log, by some node), `HeldStored` (no node takes an entry it was not
given for one retention took) and, where the entry is a checkpoint, `CkptKept` (a claim that owns is
handed one that as many nodes were told of as an acknowledgement needs).

| Config | Scenario | Rule off | Verdict |
|---|---|---|---|
| `MC_owned_settle_shrink` | ABCDE → ABC | none | holds, 19,391,734 states |
| `MC_owned_settle_shrink_two` | ABCDE → AB | none | holds, 8,650,794 |
| `MC_owned_settle_shrink_single` | ABC → A | none | holds, 43,170 |
| `MC_owned_settle_shrink_even` | ABCD → AB | none | holds, 992,681 |
| `MC_owned_settle_shrink_even_single` | AB → A | none | holds, 2,896 |
| `MC_owned_settle_raise` | ABC → ABCDE | none | holds, 7,102,376 |
| `MC_owned_settle_replace` | ABC → ABD | none | holds, 1,233,896 |
| `MC_owned_settle_replace_two` | ABC → ADE | none | holds, 3,617,404 |
| `MC_owned_settle_ckpt_shrink` | ABC → A, X a checkpoint | none | holds, 138,624 |
| `MC_owned_settle_ckpt_replace` | ABC → ABD, X a checkpoint | none | holds, 6,791,460 |
| `MC_owned_settle_raise_single` | A → AB | none | holds, 1,676 |
| `MC_owned_settle_replace_pair` | AB → BC | none | holds, 33,664 |
| `MC_owned_settle_replace_all` | A → BC | none | holds, 3,444 |
| `MC_owned_settle_ckpt_replace_all` | A → BC, X a checkpoint | none | holds, 7,500 |
| `MC_owned_settle_gained_only` | ABCDE → ABC | `pull_every` (the code as it was) | `NoLostAck` |
| `MC_owned_settle_gained_only_single` | ABC → A | `pull_every` (the code as it was) | `NoLostAck` |
| `MC_owned_settle_unheld` | ABC → A | `asks_unheld` (the code as it was) | `NoLostAck` |
| `MC_owned_settle_away_single` | ABC → A, A down for the older claims | none | holds, 73,106 |
| `MC_owned_settle_away_replace` | ABC → AD, A down for the older claims | none | holds, 1,721,172 |
| `MC_owned_settle_away_even` | ABCD → A, A down for the older claims | none | holds, 845,188 |
| `MC_owned_settle_away_forgot` | ABC → A, A down for the older claims | `forgot_most` (the code as it was) | `NoLostAck` |
| `MC_owned_settle_away_trimmed` | ABC → A, A down for the older claims, X taken by retention | none | holds, 191,840 |
| `MC_owned_settle_away_trimmed_replace` | ABC → AD, A down for the older claims, X taken by retention | none | holds, 6,009,306 |
| `MC_owned_settle_away_trimmed_unasked` | ABC → A, A down for the older claims, X taken by retention | `asks_owned` (the code as it was) | `NoLostAck` |
| `MC_owned_settle_away_joiner` | ABC → D, A down for the older claims | none | holds, 396,276 |
| `MC_owned_settle_away_joiner_forgot` | ABC → D, A down for the older claims | `fresh_forgets` | `NoLostAck` |
| `MC_owned_settle_away_late` | A → BC, A silent, a disk lost once settled | none | holds, 28,684 |
| `MC_owned_settle_away_late_untaken` | A → BC, the same | `takes_forgot` | `NoLostAck` |
| `MC_owned_settle_away_back_empty` | ABC → A, A down for the older claims, B back empty | none | holds, 128,430 |
| `MC_owned_settle_away_back_uncounted` | ABC → A, the same | `forgets_blank` | `NoLostAck` |
| `MC_owned_settle_away_emptied` | ABC → AB, A down for the older claims, a disk lost | none | holds, 603,220 |
| `MC_owned_settle_away_emptied_replace` (nightly) | ABC → ABD, the same | none | holds, 18,215,584 |
| `MC_owned_settle_away_emptied_counts` | ABC → AB, the same | `forgets_blank` | `NoLostAck` |
| `MC_owned_settle_early_pull` | ABC → A | `fresh_pull` (the code as it was) | `NoLostAck` |
| `MC_owned_settle_early_pull_raise` | ABC → ABCDE | `fresh_pull` (the code as it was) | `NoLostAck` |
| `MC_owned_settle_early_pull_one_new` | ABC → D | `fresh_pull` (the code as it was) | `NoLostAck` |
| `MC_owned_settle_fenced` | ABCDE → ABC | `under_fence` (the code as it was) | `NoLostAck` |
| `MC_owned_settle_fenced_single` | ABC → A | `under_fence` (the code as it was) | `AckHeld` |
| `MC_owned_settle_older_log` | ABC → A | `newest_wins` | `AckHeld` |
| `MC_owned_settle_unheard` | ABC → A | `pull_meets` | `NoLostAck` |
| `MC_owned_settle_old_list_source` | ABC → A | `sources_go_by` | `NoLostAck` |
| `MC_owned_settle_follow_first` | ABC → A | `look_first` | `HeldStored` |
| `MC_owned_settle_newer_list` | ABC → A | `same_list` | `HeldStored` |
| `MC_owned_settle_config_counts` | ABC → ADE | `old_counts` | `NoLostAck` |
| `MC_owned_settle_config_counts_all` | A → BC | `old_counts` | `NoLostAck` |
| `MC_owned_settle_ckpt_dropped` | ABC → A | `keeps_ckpt` | `CkptKept` |

**Not verified.** In `OwnedSettle`: more than one list change at once (`OwnedLists`, `OwnedSkew`),
retention of a part of the log, more than one entry, a node down for good with the others of its list (it waits, and is
started empty: docs/runbooks/replace-a-node.md, 6), a stream whose every node joined and hears none
that was there before (it knows of no list that placed it), a mark that lags (`pulled` has a reference of its own,
`owned::decide::model_decide`), and a node that joins and hears no node with an owner's log: it goes
by its config's list, itself not counted, and a claim is refused while a node it settled without is
not back (`Node::forgot_none_of`). The skip at five nodes, ABC → ABCDE → ABC: past 268M states it needs more than
13.5 GB (with `serve_until_retired` the leaving nodes stay in play; it was 133M states without
it), so the skip is checked at four nodes (`MC_owned_config_skip_one`). Rival claims racing each
other (`OwnedStreams`'s subject), more than two claims
(and with them whether a retirement must carry its configuration), more than five nodes. More
than one node down at a settle (`downs` is one node in every config), and a node that is wiped.
The per-epoch configurations in the code: not built.

The existing `OwnedSkew` and `OwnedChain` configs are unchanged and keep their verdicts.

## 4. What the code has, and what it lacks

| Rule | In the code today |
|---|---|
| `append_before_seal_check` | Yes: an `Own`'s fence check and its write are one look under the copies lock (`Copies::drive`) |
| `tail_after_seal` | Yes: a promise answers what it holds after its fence is durable (`Observe(Held)` after `Persisted`) |
| `lists_in_replies` | Yes: `Node::owner_lists` |
| `joint_ack` | Yes: `Node::joint`, `joint_met` |
| `settle_waits` | Yes, but for a node its own list leaves out that does not answer (`Node::peers_go_by`, Placement's `forget_dropped`): `forget_refuses` covers that one |
| `follow_dropped` | Yes: `Node::hand_off` follows each node an earlier list alone names that answers, before it settles |
| `forget_refuses` | Yes: `Node::forgot_none_of` |
| `meet_waits` | Yes: `Node::meet_forgotten` |
| `settle_pulls` | Yes: `Node::hand_off` follows every node's batches, then takes the owned copies (`Node::pull_copies`) |
| `pull_copies` | Yes: at every node of a stream whose nodes changed (`Node::moved`), from enough of its nodes by each list since to meet every majority of them. The log is taken, not a promise's fence with no log: a claim that fenced a majority of the old list and owns nothing is met by the next one's own promises |
| `pull_chain` | No chain to pull |
| `phase1_all` | For lists, not for per-epoch configurations: `decide::enough` needs a majority of each list named |
| `register_at_promise` | No: a promise records only the fence; nothing names the configuration a claim used |
| `serve_until_retired` | No: a node its list leaves out refuses an owner's request (`Node::owned_control`) |
| `retire_after_adopt` | No: `since` is cleared when the node settles (`record_handed_off`), not when a claim is established under the new list |
| `release_after_retire` | No: `hand_off` releases a stream once its new nodes hold it whole |

### A gap it found, closed: a plain batch on a node the list left out

A plain writer's batch may be acknowledged on one node. Two ways a claim missed it, once the
operator's list left that node out:

- **The node was down.** The others settle without it (`forget_dropped`: a machine lost for good
  would hold every settle up), and nothing said so: a claim by the list's nodes completed beside
  the batch, which came by hand-off later (`MC_owned_config_down_forgotten`).
- **The node answered**, and went by the list, but had not handed its batches off: a settle
  followed only its own list's nodes (`MC_owned_config_dropped_unfollowed`).

Now a settle follows each such node that answers, and records each that does not
(`PlacementFile::forgot`: the node, and the earlier lists that name it). While one is recorded, a
node promises no claim of a stream that node may hold a batch of: one those lists placed there,
with no owner's log of it on any node of the stream that answers (an owner's log, wherever it
is, says every node promised a claim before, the silent one too, and refuses plain writes
since), and not of an owned class of that list. The config's list (version 0) exempts no class:
a node on it may have taken plain batches before its config named one. A
recorded node is struck off once it is back: it goes by the list or a newer one, has settled
(so has handed off what it held of others' streams) and its log is followed.

**What it costs.** A stream no owner has held, of no owned class, that an earlier list placed on
the node, cannot be claimed while that node is gone. Until this change it could be claimed once
the list left the node out. It is the price spec/OWNED.md §4.1 already has with a node of the
list down (a claim needs every node), kept past the list. A class the earlier list owned pays
none. For a machine
lost for good, an empty node started in its place (its id and address) is heard and struck off:
the operator's word that what it held is given up (docs/runbooks/replace-a-node.md).

**Record.** The placement's record (`PlacementFile`, format 10) names the nodes, and of each settle's list
those silent then. A node reads and writes that format alone: another release's record is refused by
name, so neither an upgrade nor a rollback forgets silently.

**Tests**, each failed first (the claim completed: `Ok(())`):
`model_owner_dropped::a_claim_waits_for_a_node_the_list_dropped_while_it_was_down` and
`a_claim_meets_a_batch_on_a_node_the_list_dropped_before_it_hands_it_off`
(crates/cluster/tests/owned.rs), and "A plain writer's batch on a node taken out of the cluster
while it was down keeps every claim out" (crates/cluster/tests/acceptance/features/owned.feature).
Found by the review, and failed first:
`a_takeover_needs_no_forgotten_node_where_one_node_left_holds_the_owner_s_log` (a node without the owner's log refused, whoever else held it),
`a_settle_waits_for_a_dropped_node_that_answers_at_its_later_address` (only its first address was
asked) and `a_node_back_with_a_damaged_log_keeps_no_other_from_being_met` (one error ended the
round for all).
The record and which streams it covers, against a reference:
`props_since::a_node_keeps_which_nodes_it_settled_without_till_it_hears_them`.

A node that joins, or is wiped, after the others settled takes the record from them as it settles
(OwnedSettle rule `takes_forgot`, below).

**Not covered.** A node wiped and back under its id is taken as having held no plain batch: nor does it count the list
before the one it is given (below), whose nodes may be gone for good
(`a_node_emptied_after_a_move_waits_for_no_node_of_the_list_before`). Nor does one that began empty
and has not heard a peer's list yet, whatever peers sent it since. So one that peers reach, and that
reaches none of them, while one list takes it out and the next puts it back, can settle without the
nodes of the first. And one that a node of the release before gave its list, without the one before,
counts that one once it holds data and a peer says it: if its nodes are gone for good, it settles
without them, and refuses the claims they may have held a plain batch of, as for any node lost.

Two more, by reading the code; neither has a test, and both were there before:

- **A plain batch in flight as its node adopts.** The node reads which nodes a batch needs
  (`Node::joint`) before the batch is durable. One that adopts the list during that fsync, and is
  followed before the batch is durable, acknowledges it after the others settled. A claim before
  its hand-off misses it, if its own sends to the stream's nodes failed too. The model's `Write`
  is one step, so it does not show this. An owned append names its lists after the durable step
  (`Node::owned_control`); a plain one would need the same.
- **An address given to another id.** An answer does not say which node gives it. If the new
  list gives the dropped node's address to a new id, that node answers for the dropped one, which
  is then not recorded. The runbook's replacement keeps the id.

### A gap it found, closed: the owner's log on the nodes that leave

A stream's copies shrink past what makes any two majorities meet (5 to 3 or 2, 3 to 1). The nodes
that hold the newest owner's log are a majority of the old list, and may be fewer than a majority
of the new one's. A claim by the others then numbered over events that owner had acknowledged.
Five ways, the first four with a config above:

- **A node that stays took no copy** (`gained_only`): `pull_copies` ran for streams new to the
  node alone. The batches it follows count only by the log that names them
  (`LocalNode::held_copy`), and its copy named the owner's before.
- **The copies were taken too early** (`early_pull`): in the repair pass, before every node went
  by the list. An owner could take the stream over by the old list in between. This one was there
  on a raise too, at the nodes it adds.
- **A fence refused the log** (`fenced`): a claim that failed leaves its fence on the nodes that
  promised it, and a node so fenced refused the older owner's log, though it held an older one.
- **And its giver then let go** (`fenced_single`): a leaving node takes that refusal for "it holds
  a newer copy", and gives up the stream.
- **A fence refused how far the log is held**, by reading the code: a node so fenced that had the
  newest log, but missed events retention then took everywhere, refused the word of how far that
  log goes (`Own`'s `gone`), and said it held it only to where it missed. No config shows it: the
  test below does.

Taking copies at every node brought four more, found by the reviews of it:

- **The checkpoint went** (`ckpt_dropped`): a copy handed off or pulled says how far it is held, and a
  node read that as what retention took, and dropped its checkpoint below it. With no owner there to
  tell it again, the next one resumed from nothing. Now such a copy drops none, and brings its own
  (`owned::decide::gone_of`, `LocalNode::handed_copy`).
- **A newer list between the look and the taking** (`newer_list`) may take the stream off the node,
  which then follows none of it: the copies are taken only under the very list they were asked under
  (`Node::take_copies`).
- **A node that never held the stream vouched for itself** (`config_counts`), by the list of its own
  config. That list need never have placed the stream: it could settle on a stale log, or wait for a
  lost node no list of the cluster's names. A node new to the stream now goes by the lists too that
  those with an owner's log name (`to_meet`), whether or not a hand-off gave it an old one; with none
  of its own, by its config's only if none is named.
- **A copy of a node that was down as the others were told** has an older mark, or no checkpoint. The
  copy taken has the latest of both that any copy agrees with (`owned::decide::pulled`).

Now `Node::hand_off` takes the copies once every node goes by the list and was followed again, for
each stream whose nodes changed, of the nodes that answered so: half of the earlier ones or more,
which meets every majority. One it asks that does not answer holds the settle up to the next pass.
It follows them once more between asking for the copies and taking them (`look_first`): a copy says
how far its node holds the log, and what the taker lacks of that it holds for retention's. A copy
handed off or pulled says so (`Control::Own`'s `handed`): a node takes it over an older log, or for
how far its own is held, though a newer claim fenced it, and keeps the fence
(`owned::decide::accept`). No owner sends it and none counts its answer, so an owner fenced out
stays so.

A gap found since is closed too: **a node that was down for a claim a majority made**, of an owned
class or after an earlier owner, has no promise and no event of the stream, so does not know to ask
for it as it settles (`OwnedSettle`'s `forgot_most`, `MC_owned_settle_away_forgot`). If the nodes that
have them are down as a list leaves them out, it settles, but records them (`PlacementFile::forgot`), and
promises no claim of a stream while more than half of its nodes by an earlier list, silent as the node
settled from that list, are not back (`Node::forgot_none_of`, `Forgot::most_of`). Each settle counts
alone: nodes replaced one after the other were each heard enough of
(`nodes_replaced_one_after_the_other_keep_no_claim_out`). It costs such a stream its claims till half
of its nodes, empty ones in the lost ones' place included, are back; the settle waits for none. Of a
stream with one copy its lost node is all of them.

No node that answers need name the stream, so the settle records two things more. Beside the silent nodes
of a list, those that answered and came with nothing after it, by their own word (`Fences`' `came`,
`Came::until`): they count with the silent ones till every one of these is back (`forgets_blank`,
`MC_owned_settle_away_emptied_counts`). So does a silent one that comes back so: it says nothing of what
another, silent still, has (`_away_back_uncounted`). And a node that came with nothing itself records the silent nodes
of the list before it came (`fresh_forgets`, `MC_owned_settle_away_joiner_forgot`;
`Node::settles_from`), unless every other node of its list has settled. Last or not, it takes whom the
others settled without for its own, by their word (`Fences`' `forgot`, `Forgot::take`): the record
outlives the disk of each node that has it, if the others settle between two losses (`takes_forgot`,
`MC_owned_settle_away_late_untaken`). It takes none of a config's list, and a spare, on no list nor on
one it settles from, keeps no record: it takes the others' as a list puts it on
(`a_spare_keeps_no_node_the_others_have_met_and_takes_the_rest_as_it_joins`).

`OwnedSettle` has one change of the list. `SettledWithout` (crates/models/src/settled_without.rs) has
this record alone, over every sequence of lists up to the nodes' names, of a stream with one copy; nodes
crash and return with their data, and `place` gives no list while two nodes have not settled. Every
node takes the others' record at each settle, whether it is new or settled under each list itself: of
two nodes of one list, one may have heard a node that was lost before the other settled, and the next
list gives it the stream. It takes the record of a node it meets too: that one may alone have known of
another. With `--force`, or a lost node taken out of the operator's file before the others settled, a
node may settle before the one that was to find another silent, and a claim there numbers over what that
one has (`_ungated`; docs/runbooks/replace-a-node.md, 3). A list whose next left the node out is none it
settles from: that one's nodes did, and its own machines may be retired
(`a_node_back_waits_for_none_retired_as_it_was_away`). It is one again where a node of the next that
answers has lost its disk since, and with it what it would say, or none answers
(`a_node_back_goes_by_its_own_list_where_the_next_one_s_nodes_lost_their_disks`).

A limit of liveness: no node keeps whom it met, so one that was down as the others met a node may bring
that one's name back to them. They refuse the claims it holds up till it, or an empty node in its place, is
started again (docs/runbooks/replace-a-node.md, 5).

| Config | Lists | Rule off | Result |
|---|---|---|---|
| `MC_settled_without_three` | every three of three nodes | none | holds, 1,731,342 |
| `MC_settled_without_four` (nightly) | every three, of four nodes | none | holds, 70,634,937 |
| `MC_settled_without_lists` (nightly) | every four of three nodes | none | holds, 79,017,933 |
| `MC_settled_without_untaken` | AB → BC → B | `takes` | `NoLostAck` |
| `MC_settled_without_new` | AB → BC → B | `takes`, but at a node on none of its lists | `NoLostAck` |
| `MC_settled_without_missed` | AB → BC → B | `takes`, but at a node one of its lists left out | `NoLostAck` |
| `MC_settled_without_met_untaken` | AB → C → B | `meets_takes` | `NoLostAck` |
| `MC_settled_without_ungated` | AB → C → B | `gate` | `NoLostAck` |

Not in it: more copies than one, a lost disk, lists with more than three nodes. At the code, in
crates/cluster/tests/owned.rs, each failed first:
`a_node_that_settled_before_another_was_lost_takes_that_one_from_the_others`,
`a_node_met_says_whom_it_had_settled_without`,
`a_node_put_on_by_a_list_it_did_not_settle_under_takes_whom_the_others_settled_without`,
`a_node_away_from_a_settle_takes_whom_the_others_settled_without` and
`nodes_none_of_which_was_on_the_list_before_take_whom_its_nodes_settled_without`.

Two limits. A config's list counts as any
other (`Forgot::most_of`), though it may be older than the cluster's: before the first `place` it is
the cluster's, and a node cannot tell. And a node of a new cluster that is lost before any settled under
the first list looks to the others as one that has what they lost with their disks: they claim none of
its streams till an empty node is started in its place
(`a_new_cluster_that_lost_a_node_as_it_began_claims_once_an_empty_one_takes_its_place`). An empty node started on a config that names nodes replaced
since refuses their streams till it hears them, or empty ones in their place.

What a node that settles goes by, and what it says to others that do, has five more rules of
`OwnedSettle`, each with a config that fails without it:

- **A node that came with nothing is no witness** (`emptied_waits`, `MC_owned_settle_emptied_counts`). A
  node that joins, or starts again on an empty disk, adopts its first list holding nothing. It records the
  list before it (`PlacementFile::came`), and says with its copy of whose nodes it is no witness
  (`ControlResp::Copy`'s `blank`, `Came::blank`): of every list till it settles, then of those up to the
  one it settled under, but of a stream that one placed on it, whose copies it took
  (`props_a_node_that_came_with_nothing_is_no_witness_of_what_it_never_had`). One that settles needs half of an earlier list from
  the others (`unmet`), or an answer of every node of that list: then no other has more to say.
  The lists the others name carry their versions, by which it counts who is a witness of them.
- **It takes no owner's request before it has heard which list its peers go by** (`emptied_looks`,
  `MC_owned_settle_emptied_serves`; `Node::owned_control`), as it takes no plain batch. So does every node
  that starts, back with its data too: till one peer answers it refuses owners' requests.
- **It names no list of its config's to the others** (`config_unnamed`, `MC_owned_settle_lost_config_named`):
  in its place, the list before the first it was given (`Node::earlier`). Only one given the cluster's
  first list, as far as it knows, names its config's: it was the cluster's too.
- **It goes by the list before no more once enough settled** (`before_ends`,
  `MC_owned_settle_late_before_named`; `Node::before_ended`): as many of the stream's other nodes as are
  in every majority with it say they settled under the list. Each took what that list's nodes held, which
  may be gone for good: an owner whose request it takes needs none of them, nor does its settle. A stream
  of one copy has no other node to say so, and waits (`MC_owned_settle_late_single`): start empty nodes in
  their place (docs/runbooks/replace-a-node.md, 6).
- **It asks which streams there are** (`asks_owned`, `MC_owned_settle_away_trimmed_unasked`,
  `_classed_unasked`, `_trims_older_handed`; `Node::pull_copies`): every other node that goes by the list
  names the owned streams it has an owner's log of (`Control::Fences`), and the node takes copies of those
  as of its own. A node learns of a stream by following its events, and of one whose every event retention
  took it follows none, though the nodes that hold its log are up: one that was down for the owner, or is
  new to the stream, knew nothing of it. With that log a claim of a majority of new nodes, all a stream of
  an owned class needs, numbers on from it, and an older owner's log a node hands on later is not the
  newest it has. A promise with no log is no such word: a claim that failed leaves one, and a copy of it
  says nothing (`a_promise_no_owner_followed_up_keeps_no_joining_node_from_settling`). Tests, on real
  nodes: `model_owner_dropped`'s `a_node_that_settles_hears_of_a_stream_whose_events_retention_took` (with
  a checkpoint too), and "A node that settles knows of a stream whose every event retention took, and the
  next owner numbers on" (owned.feature).

Before the first `place` every list is a config's, and a node cannot tell the cluster's from its own. So
give a cluster its list with `leader0-node place`, and let it settle, before a disk of it is replaced
(docs/runbooks/replace-a-node.md, 4).

Two gaps this section named are closed:

- **A list a node skipped** (`OwnedConfig`'s `skip_learns`). A node that was down while a list came
  and went goes from the one before to the one after. It asked the nodes of the lists it knew, and
  not those of the one between. If the first list's nodes had handed the stream on and let it go,
  they answered with no log, and counted: where that node is then a majority by itself (the
  stream's nodes `AB`, `C`, `A`), it settled on its old log and the next owner numbered over
  acknowledged events (`MC_owned_config_skip_unlearned`, `_three`). Now a list carries the one
  before it: `leader0-node place` sends the newest it read (`Control::Place`'s `before`), a node keeps it
  with its list and says it to its peers (`ControlResp::Placement`'s `before`), and a node that
  skipped it counts it among the lists it went by since it settled (`Node::adopt_after`), or once a
  peer says it, before it settles (`Node::learn_before`; a peer on the same list sends it with
  "the same": ListPull rule `before`). One list is enough for a
  node that skipped several: `place` gives none while two nodes have not settled, and the others
  settle under a list only once each of its nodes goes by it, so every list the node skipped left it
  out, and what the older ones moved is on the last one's nodes (`SkippedLists`,
  crates/models/src/skips.rs). With `--force` (`MC_skips_back_ungated`), or from nodes of the release
  before alone, a skipped list may still go unheard: a node still on that list, asked by one given
  the next without it, sends it, but as its own, and is waited for, not taken to say what was before.
  If it stops for good then, the list is lost with it.
  Where copies are not lowered the skipper meets a node that knows better, and two rules the code
  had keep it: a node settles only by the very list its peers go by (`settle_hears`,
  `MC_owned_config_skip_settled_unheard`), and strikes off a node it forgot only once that one
  settled by its list (`meet_settled`, `MC_owned_config_skip_met_unsettled`).
- **An owner that died in its takeover** (`OwnedSettle`'s `older_marks`) left its log, with none of
  its events yet, on the nodes it reached first. Such a node ranks newest, and refused the older
  owner's copy whole: with it went the word of how far retention took that log, and its checkpoint
  (`MC_owned_settle_dies_older_refused`, `_ckpt`). Now it takes those marks, where its own log goes
  on from the older one, and keeps its own log and fence (`owned::decide::older_marks`).

Tests, each failed first: `model_owner_shrunk::a_node_waits_for_the_nodes_of_a_list_it_skipped`,
`a_node_learns_from_a_peer_of_a_list_it_skipped` ("settled without the nodes of the list it
skipped") and `a_node_an_owner_died_at_takes_the_checkpoint_of_the_owner_before`
(crates/cluster/tests/owned.rs), `a_node_an_owner_died_at_takes_the_marks_of_the_log_before`
(crates/node/src/node/props_edition.rs), and "A node that was down while a list came and went takes
the log of the node that list named" (crates/cluster/tests/acceptance/features/owned.feature).

**Known gaps**; none has a test of the code, and all were there before:

- **Every holder silent** (`MC_owned_config_holders_silent`, the one here with a model). If every
  node that held the stream under an earlier list is down, and left out, as a node settles without
  it, nothing the node hears says that they had promised a claim: it may acknowledge a plain batch
  while that claim completes (docs/runbooks/replace-a-node.md, 5).
- **A joiner that a hand-off gave a log** counts its config's list again, and waits for a lost node
  only that names (docs/runbooks/replace-a-node.md, 6).
- **A joiner that hears no old node but one with no owner's log** ignores the lists that one names.

**On the wire.** `handed` is left out when false: an owner's request is the bytes it was. A node of
the release before does not read it, and refuses the log as fenced, as it did, and one that leaves
does not say it, and lets go of a log a fenced node refused: while the releases are mixed, the gap is
there. Upgrade every node before lowering a stream's copies.

**What it costs.** A settle asks each node it hears for the owned streams it knows, 4,096 to a page,
then each earlier node of each owned stream whose nodes changed, one stream at a time, and follows
them twice. An owned stream's record is never dropped, so that is every stream ever owned that the list
moved: ~7 ms each, looked at and taken (2,000 in 14 s, a build without optimisation), and one request
that fails starts it over at the next pass. And a node that stays, like one new to the stream, does not
settle while a majority of a stream's earlier nodes does not answer (one of two is enough;
docs/runbooks/replace-a-node.md).

**Tests**, each failed first ("the new owner lost the acknowledged event": 1 held of 2):
`model_owner_shrunk` (crates/cluster/tests/owned.rs), one for each of the five, and "A stream's
copies go from 5 to 3, and no event acknowledged on the nodes that leave is lost"
(crates/cluster/tests/acceptance/features/owned.feature). Found by the review, and failed first:
`node::tests::model_settle_order` (an event written as the node settles was taken for retention's;
one node of two left did not settle; a stream of a class no owner may write held up every settle;
those above) and "A checkpoint outlives a change of its stream's copies while no owner holds it"
(owned.feature: the next owner was handed none).
`decide::accept` agrees with a reference,
handed or not, on random traces: `replica_traces_match_the_old_inline_decisions` and
`replica::model_replica` (crates/node/src/owned).
