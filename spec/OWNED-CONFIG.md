# An owned stream's nodes by per-epoch configurations

The `OwnedConfig` model (`crates/models/src/owned_config.rs`), what it says of the
cluster's code (`crates/cluster/src/node.rs`), and the gap it found there, closed (§4). The per-epoch configurations themselves are a design,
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
  fence), entries and writer evidence (`settle_pulls`) and chains (`pull_chain`).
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
stream (read then only by a settle that copies them into each other). It merges states and takes
no step away.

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

**Not verified.** The skip at five nodes, ABC → ABCDE → ABC: past 268M states it needs more than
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
| `settle_pulls` | Partly: every node's batches are followed. Owned copies, fence included, are pulled only by a node new to the stream (`Node::pull_copies`, `gained`) |
| `pull_chain` | No chain to pull |
| `phase1_all` | For lists, not for per-epoch configurations: `decide::enough` needs a majority of each list named |
| `register_at_promise` | No: a promise records only the fence; nothing names the configuration a claim used |
| `serve_until_retired` | No: a node its list leaves out refuses an owner's request (`Node::owned_control`) |
| `retire_after_adopt` | No: `since` is cleared when the node settles (`record_handed_off`), not when a claim is established under the new list |
| `release_after_retire` | No: `hand_off` releases a stream once its new nodes hold it whole |

### The gap it found, closed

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

**Record.** The placement's record is of format 5 only while a node is recorded (6 where a list of it names an id past 31), else of format
4 as before: the release before reads the one and refuses the other by name, so a rollback never
forgets silently.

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

**Not covered.** A node that joins, or is wiped, after the others settled knows of no node they
settled without: a claim whose every node is such a one misses the batch. Closing it needs the
record in a peer's answer (`ControlResp::Placement`, a wire change). And a node wiped and back
under its id is taken as having held nothing, as it is anywhere here.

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
