# One architecture for every client

Every Leader0 client of the native protocol (Rust `clients/rust`, Go `clients/go`, C and C++
`clients/c` and `clients/cpp`, TypeScript `clients/typescript`, Python
`clients/python`) has the same layers, the same error classes and the same rules, each
held by a test. This file records what the Rust, Go and C clients do today, and names it. Where
a client differs, it is listed under [Gaps](#gaps), each gap with its own issue. The language
changes the spelling (`OutcomeUnknownError`, `ErrOutcomeUnknown`, `L0_OUTCOME_UNKNOWN`), never the
name or the class.

## Layers

| Layer | What it owns | Its rules |
|---|---|---|
| **codec** | frames ↔ bytes; batches (PCB4, PCZ6, PCZ7), control JSON, owner frames, xxh3, dedup keys | versioned by magic and peer protocol; every length a claim checked before anything is sized from it; damage refused with `Protocol`, nothing else (R14) |
| **connection** | one socket to one node: TCP or TLS, the hello (token, peer protocol), request ↔ answer by `req_id`, each request's deadline, live feeds on their request's id | a hello refused or unanswered, and an older protocol, fail the dial (R10); any failure closes the socket, and every request on it fails |
| **mesh** | the client's nodes: routing a stream to `xxh3_64(stream) % n` (R17), discovering a stream's nodes (`nodes`), failover, backoff, quorums | a request that reached no node is `NotSent` (R5); one sent and not answered may have been applied (R6, R7); an append goes on to the next node with its very bytes (R1, R2) |
| **producer** | one writer log (stream, writer, epoch): numbering, batching, the window of batches out, `flush` / `sync` | a batch's identity is (stream, writer, epoch, first_seq) (R1); outcomes oldest first (R9); a refusal ends the epoch, and the producer goes on in a new one from sequence 0 (R9), past the newest epoch of its writer a node names after a fence (R18) |
| **reader** | consumer (`poll`, `commit`, from a `Start`), cursor, tail (one stream from a cursor), follow (a set of streams, live) | caught up only when a quorum says so (R11); a cursor moves past whole batches, and a damaged answer moves nothing (R12); a tail reopened from its cursor loses and repeats nothing (R13) |
| **owner** | an owned stream's owner: claim, `append` with the number expected, checkpoint, handoff, read, told | a request whose node cannot be dialled goes to the next (R8); an append taken and not answered is `OutcomeUnknown`, and the owner refuses further appends until claimed again (R7) |

A client may add to a layer (a reader's dedup window, a producer's coalescing of flushes, a
cursor's fold); it does not move a rule between layers.

## Errors

One taxonomy. Each class says what the caller may do next.

| Class | Meaning | The caller | Rust | Go | C | TypeScript | Python |
|---|---|---|---|---|---|---|---|
| `NotSent` (a `Transport`) | the request reached no node: its node could not be dialled, or its hello was refused or unanswered | may send it again: nothing was applied | `mesh::NotSent` | `notSent` (unexported) | `L0_IO` | `NotSentError` | `NotSent` |
| `OutcomeUnknown` | it may be stored or applied, or not, and it is not sent again | reads to find out (`deletedBelow`, a read, a takeover) | `Error::outcome_unknown()` | `ErrOutcomeUnknown` | `L0_OUTCOME_UNKNOWN` | `OutcomeUnknownError` | `OutcomeUnknown` |
| `StillInFlight` | a producer's oldest batch not settled by its deadline: kept, the oldest still, and sent again by the next `flush` or `sync` | calls `sync` again | `Error::still_in_flight()` | `ErrStillInFlight` | `L0_OUTCOME_UNKNOWN` | `StillInFlightError` | `StillInFlight` |
| `Refused` | none of it is stored. `reason`: `conflict` (another batch holds its identity, ack 2), `rejected` (ack 4), `fenced` or `deleted` (an owner, with the `epoch`), `malformed`. A language may add a subclass a reason (`Conflict`, `OwnerRefused`) under `Refused` | opens another producer or owner | `Error::append_refused()`, `Error::refused()` | `ErrRefused`, `*Refused` | `L0_REFUSED` (+ `l0_owner_refusal`) | `RefusedError` (`reason`, `epoch`) | `Refused` (`reason`, `epoch`; `OwnerRefused` for an owner's) |
| `Reclaim` (an `OwnerAnswer`) | the node that ran an owner's claim holds it no more (it restarted). Nothing is stored | claims again (`own`) | `Error::reclaim()` | `*OwnerAnswer{Code:"reclaim"}` | `L0_REMOTE` + `"reclaim"` | `ReclaimError` | `Reclaim` |
| `OwnerAnswer` | any other owner answer: `seq_mismatch` (the next number is `at`) | claims again and reads | `OwnerAnswer` | `*OwnerAnswer` | `L0_REMOTE` + code | `OwnerAnswerError` | `OwnerAnswer` |
| `OldProtocol` | a node of a peer protocol older than the client takes | upgrades the deployment | the hello's error | `ErrOldProtocol` | `L0_OLD_PROTOCOL` | `OldProtocolError` | `OldProtocol` |
| `Closed` | a request after close, or a feed after its end | | | `ErrClosed` | `L0_CLOSED` | `ClosedError` | `Closed` |
| `Transport` | sent, and the connection failed before its answer: it may have been applied | may retry if idempotent | | net errors | `L0_IO` | `TransportError` | `TransportError` |
| `Timeout` (a `Transport`) | sent, and no answer by the deadline (an append's ends `OutcomeUnknown` instead) | as `Transport` | | `context.DeadlineExceeded` | `L0_TIMEOUT` | `TimeoutError` | `Timeout` |
| `Protocol` | bytes from a node that do not read: a frame, a batch, an answer | reports it | | | `L0_PROTOCOL` | `ProtocolError` | `ProtocolError` |
| `Remote` | the node answered with an error frame | reads its text | | `remote error` | `L0_REMOTE` | `RemoteError` | `RemoteError` |
| `InvalidArgument` | refused before anything was sent: a name of 0 or more than 255 bytes, a batch over 8 MiB, a key over 1024 bytes | fixes the call | | | `L0_INVALID` | `InvalidArgumentError` | `InvalidArgument` |
| `Unsupported` | what this build or runtime cannot do (zstd, TLS) | | | | `L0_UNSUPPORTED` | `UnsupportedError` | `Unsupported` |

`NotSent`, `Timeout` and `Transport` are all failures of the network: a language with error
hierarchies makes `NotSent` and `Timeout` kinds of `Transport`, so a caller who asks only "did the
network fail" sees each, and one who asks "may it have been applied" asks for `NotSent`. A test
or a scenario names the rule it holds by its id (`R6`, `C14`).

A plain writer's append to a stream a node has promised to an owner is refused on that node,
including after a claim that later failed, until the stream is deleted; the node's answer is a
bare `Rejected` ack (`reason: rejected`), with no separate reason on the wire (the node logs why).

## Rules

Each rule and the test in each client that holds it (`—`: none, a gap).

| | Rule | Rust | Go | C (`tests/`) | TypeScript (`tests/`) | Python (`clients/python/tests`) |
|---|---|---|---|---|---|---|
| R1 | A batch's bytes are its identity; a retry carries its very bytes, and a node takes it as a duplicate | `a_producer_at_a_log_it_names_continues_it_and_its_retry_is_a_duplicate` | `TestAppendsWaitingForANodeShareAFrameAndAnUnknownOneIsRetried` | `test_client` `append_retries`, `test_acceptance` `replicas_dedup` | `client.test.ts` "Unknown (fewer copies) is retried…", acceptance "dedup on retry" | `test_r1_r4_an_unknown_ack_is_retried_on_the_next_node_the_same_bytes`, `test_model` `ModelMesh`, acceptance `test_c09` |
| R2 | An append fails over to the next node round-robin, backing off after each round, until its deadline | `an_append_every_node_answers_unknown_backs_off_between_rounds` | `TestAnAppendEveryNodeAnswersUnknownBacksOffBetweenRounds` | `append_retries` | "nodes that never answer…", `model.test.ts` mesh model | `test_r2_silence_and_closes_then_the_deadline`, `ModelMesh` |
| R3 | A refusal after an attempt whose outcome was unknown is `OutcomeUnknown` | `an_older_node_s_refusal_answers_an_append_only_when_nothing_else_may_have_stored_it` | `TestARefusalAfterAnAttemptOfUnknownOutcomeIsTheOutcomeUnknown` | `append_retries` | `model.test.ts` settle model | `test_r3_refused_after_an_unknown_attempt_is_outcome_unknown`, `ModelMesh` |
| R4 | Ack `Unknown` (fewer copies than asked) is retried | `an_append_a_node_answered_unknown_is_sent_again` | `TestAppendsWaitingForANodeShareAFrameAndAnUnknownOneIsRetried` | `append_retries` | "Unknown (fewer copies) is retried…" | `test_r1_r4_…`, `ModelMesh` |
| R5 | A request whose node cannot be dialled is `NotSent`, and never makes an append's outcome unknown | `a_request_a_node_could_not_be_dialled_for_is_not_sent` | — (G7) | `test_client` `connect_and_hello` | "nodes that cannot be dialled: not sent, never unknown" | `test_r5_a_node_that_cannot_be_dialled_was_sent_nothing`, `ModelMesh` |
| R6 | A delete goes to one node. Not dialled: the next. Sent and unanswered: `OutcomeUnknown`, unless the floor asked of another node rose | `a_delete_whose_node_does_not_answer_is_told_by_the_floor_of_another` | `TestADeleteGoesToOneNodeAndItsFloorSaysWhetherItTookEffect`, `TestADeleteWhoseNodeCannotBeDialledGoesToTheNext` | `streams` | `client.test.ts` "delete", acceptance "a delete sent and not answered", "a delete whose node cannot be dialled" | `test_r6_delete_rule`, acceptance `test_c14`, `test_c15` |
| R7 | An owner's append its node took and did not answer is `OutcomeUnknown`, and the owner takes no other until claimed again | `an_append_its_node_closed_on_unanswered_is_an_outcome_unknown` | `TestAnAppendItsNodeDidNotAnswerIsAnOutcomeUnknown` | `owners` | "an append its node took and did not answer…", acceptance "an owner's append its node took…" | `test_r7_r8_owner_refusals_and_outcomes`, acceptance `test_c16` |
| R8 | An owner's request whose node cannot be dialled goes to the next; that node answers `Reclaim` or a refusal, and nothing is stored. An owner's append no node could be dialled for is `NotSent`, and does not stop the owner | `a_claim_no_node_answered_is_claimed_again_newer` | `TestAClaimNoNodeAnsweredIsClaimedAgainNewer` | `owners` | "its node cannot be dialled: the next takes the request", acceptance "an owner whose node was killed" | `test_r8_owner_goes_to_the_next_node_when_its_own_cannot_be_dialled`, acceptance `test_c17` |
| R9 | A producer tells outcomes oldest first; the oldest unsettled at its deadline is `StillInFlight`, kept and resent; a refusal refuses every later batch of its epoch | `an_unknown_outcome_is_sent_again_in_its_place_and_no_ack_after_it_is_told`, `past_a_refused_batch_the_younger_of_its_epoch_are_told_refused` | `TestAnUnknownOutcomeIsSentAgainInItsPlaceAndNoAckAfterItIsTold`, `TestPastARefusedBatchTheYoungerOfItsEpochAreToldRefused` | `producers` | `client.test.ts` producer tests, `model.test.ts` producer model | `test_r9_producer_*`, `test_model` `ModelProducer` |
| R10 | A node whose hello says an older peer protocol is refused, naming it | `a_node_whose_hello_says_an_older_protocol_is_refused_naming_it` | `TestANodeWhoseHelloSaysAnOlderProtocolIsRefusedNamingIt` | `connect_and_hello` | "a node of an older peer protocol is refused…" | `test_r10_an_old_node_is_refused_and_a_refused_hello_was_sent_nothing` |
| R11 | A poll is empty (caught up) only when `n - min(n, 2) + 1` of the stream's nodes, those the client was not given counted, say so, of the nodes a node named within that poll | `a_reader_is_caught_up_only_when_no_node_holds_more_even_when_its_node_is_behind` | `TestAPollIsCaughtUpOnlyWhenEnoughOfTheStreamsNodesAnswered` | `consumers` | "a consumer reads from the beginning…", `model.test.ts` reader model | `test_r11_consumer_reads_from_enough_nodes`, `ModelReader` |
| R12 | A cursor moves past each whole batch read; a damaged answer moves nothing | `crates/wire` `cursor::props` (the join) | — (G9) | `test_props` | `props.test.ts` cursor model, `model.test.ts` reader model | `test_props` `test_r12_reads_agree_with_a_reference_cursor`, `ModelReader` |
| R13 | A tail reopened from its cursor, on any node, loses and repeats nothing | — (G8) | `TestATailResumesFromItsPositionThroughAnotherNode` | `test_acceptance` `follow_across_restart` | acceptance "follow: a tail…" | acceptance `test_c18`, `test_c19` |
| R14 | Every decoder refuses damage with `Protocol`, and nothing else | `proto::props`, fuzz targets | `TestCorruptBatchesAreRefused`, `fuzz_test.go` | `test_wire`, `fuzz/` | `fixtures.test.ts`, `fuzz.test.ts`, conformance `damaged.json` | `test_wire`, `test_fuzz`, `test_conformance` `test_r14_damaged_is_refused_with_protocol` |
| R15 | `latest` merges a quorum's answers: each key's newest by its order, none below the highest floor | `the_newest_values_hold_a_put_the_preferred_node_missed` | `TestTheNewestValuesDropWhatADeleteTookAndBreakTiesBySize` | `test_props` `latest_model` | `props.test.ts` merge model | `test_props` `test_r15_latest_merge_agrees_with_a_reference` |
| R16 | A dedup id travels as itself up to 1024 bytes, a longer one as its 16-byte xxh3-128 | `dedup_ids_travel_as_themselves_and_long_ones_as_16_bytes` | `TestXXH3MatchesRust` (`dedup_long`) | `test_wire` | `fixtures.test.ts`, `props.test.ts` | `test_wire` `test_r16_dedup_keys`, `test_props` `test_r16_dedup_keys_are_the_id_or_its_hash` |
| R17 | A stream's requests go first to `xxh3_64(stream) % n` | `xxhash-rust` (the reference) | `TestXXH3MatchesRust` | `test_wire` | `fixtures.test.ts`, "routes a stream…" | `test_wire` `test_r17_xxh3_routes_as_every_sdk` |
| R18 | A producer refused by a node's fence (ack `Rejected`) goes on past the newest epoch of its writer that the stream's nodes that answer `Control::Ends` name: `max(clock, old + 1, newest + 1)`; another refusal, or no answer, leaves it to `max(clock, old + 1)` | `a_producer_refused_goes_past_the_newest_epoch_its_writer_has` | `TestAProducerRefusedGoesPastTheNewestEpochItsWriterHas`, `TestPropsAnEpochAfterARefusalIsPastItsOwnAndTheNewest`, C21 `TestAProducerBehindAClockAheadIsRefusedOnceThenGoesOnPastIt` | `test_props` `epoch_after_refusal`, `test_client` `producer_fenced`, `test_acceptance` `clock_ahead` (C21) | `client.test.ts` "R18: refused by a node's fence…", `props.test.ts` "an epoch after a refusal is past its own and the newest…", `model.test.ts` producer window model, acceptance `C21` | `test_client` `test_r18_a_producer_refused_goes_past_the_newest_epoch_its_writer_has`, `test_r18_the_newest_is_the_largest_of_the_nodes_that_answer`; `test_props` `test_r18_an_epoch_after_a_refusal_is_past_its_own_and_the_newest`; acceptance `test_c21` |
| R19 | An owner refused `Fenced(f)` (a node refuses a claim at or below its fence: an owner whose clock ran ahead fenced it, or one claimed at the same moment) claims again, once, at `max(clock, f + 1)`: the later claim takes the stream over, as any takeover does. A second refusal is the answer. Two owners that claim again on every fence take turns, so an application re-claims only on `Reclaim`, not on being superseded | `an_owner_fenced_above_its_clock_claims_again_past_the_fence`, `a_claim_after_a_refusal_is_past_its_fence_and_the_clock`; acceptance "an owner whose clock is behind a superseded owner's…" | `TestAnOwnerFencedAboveItsClockClaimsAgainPastTheFence`, `TestAClaimAfterARefusalIsPastItsFenceAndTheClock`, `TestOwnTakesOverFromAnOwnerWhoseClockRanAhead` | `test_client` `own_past_a_fence`, `test_props` `claim_after_a_fence`, `test_acceptance` `owner_clock_ahead` | `client.test.ts` "fenced above the clock: claimed again once…", `props.test.ts` "a claim after a refusal…", acceptance "an owner whose clock ran ahead…" | `test_client` `test_an_owner_fenced_above_its_clock_claims_again_past_the_fence`, `test_props` `test_a_claim_after_a_refusal_is_past_its_fence_and_the_clock`, `test_acceptance` |
| R20 | A reader that starts at a time, or at the end, starts where `n - min(n, 2) + 1` of the stream's nodes say, per writer log the furthest a node vouches for (up to the first sequence it lacks; nothing where its retention took the batch before) and no less than the least position answered; fewer answers are an error, and a client given fewer of the nodes than that gets an error that lists them as the nodes name themselves, and one that no node tells where the stream is gets an error too | `a_reader_starts_at_a_time_past_what_a_node_behind_missed`, `start::model_start` | `TestAReaderStartsPastWhatANodeBehindMissed`, `TestAStartSkipsNothingLoggedSinceAndReadsNothingOlder` | `consumers`, `test_props` `start_model` | "a reader starts at a time past what a node behind missed", `props.test.ts` start model | `test_a_reader_starts_past_what_a_node_behind_missed`, `test_props` `test_a_start_skips_nothing_logged_since_and_reads_nothing_older` |
| R21 | A node may say which leader it follows (or none), and its own term (`Control::Nodes`, `follows`). Where nodes do, a producer's appends have a home: first the node that `Nodes` lists first, learnt by asking the nodes in turn, the next after 25 ms without an answer. Once an append has waited 50 ms, and the home stored none in that time (its own store is an ack of an attempt sent to the node that was the home when it was sent, the appends not moved since, also one that comes after another node's ack of the same append; one that another node took counts as waiting from when it was sent: the home did not store it, until the home moves, or an append begins with none waiting and none taken in the 50 ms before), the home and another node, the others in turn, are asked whom they follow, again every 50 ms until one is stored; the producers of a client at one home share the asks. The appends move to the leader another named last if the home did not answer the last ask in 25 ms, names none (a refusal does too), or names one in an older term than the other's. A home whose connection closes, that refuses a dial, or at which an append times out with nothing heard since it was sent, is left for the next node in turn, after the last left to so; every node refused, the client waits between rounds as in R2. A move sends all that is unanswered to the new home, in its order, the same bytes, later appends behind it, and forgets what the asks gave; attempts already out still count. Any other end without an outcome takes that batch alone to the next node. Nothing else changes a home. Nodes are told apart by their ids. Only plain producers' appends do so. Where a node leaves the field out and none names a leader, clients do as before and ask no more for 10 s. The steps are the runs of `conformance/follow.json`, and since when appends wait its `late` runs. Model: `crates/models/src/follow.rs` | `client::follow::model_follow` (crates/wire: `asking_takes_the_steps_every_sdk_takes`), acceptance `leader.feature` | `clients/go/follow_test.go` (`TestModelAskingTakesTheStepsEverySDKTakes`, `TestPropsNoAppendWaitsLongForAFailedNodeAndNoneLeavesOneThatWorks`) | `test_follow` (each fault, `props_no_append_waits_long_for_a_failed_node`), `test_props` `asking_runs` | `follow.test.ts` (`model: asking takes the steps every SDK takes`, `props: no append waits long for a failed node, and none leaves one that works`) | `test_follow` (`test_model_asking_takes_the_steps_every_sdk_takes`, `test_props_no_append_waits_long_for_a_failed_node_and_none_leaves_one_that_works`) |

## Conformance

[`conformance/`](conformance/README.md) holds what every client runs: `scenarios.json`, the
acceptance behaviours each client's acceptance suite enumerates by id (a test of each id, or a
named skip), and `damaged.json`, damaged frames, batches and answers that every decoder refuses.
The golden corpus is [`fixtures/`](fixtures/README.md). A fixture or scenario added for one client
is added there, for all.

## Testing, for every client

As AGENTS.md's formal verification asks of the crates, adapted:

- **Corpus.** `fixtures/` byte for byte, and `conformance/damaged.json` refused.
- **Property tests** of every codec: round trips, and any flipped bit, cut or added byte refused.
- **Model tests** (`props` or `model` modules or files): the producer's window, the mesh's retry
  and failover, and the reader's cursor, each a state machine checked against a reference after
  every step, under random steps and injected faults (fast-check `fc.commands`, Hypothesis
  `RuleBasedStateMachine`, proptest state machines).
- **Fuzz** of every decoder: it reads or refuses with `Protocol`, never anything else.
- **Mutation testing** of the diff, its tally and each survivor's triage in the pull request
  (cargo-mutants, StrykerJS, mutmut).
- **Acceptance** against real `leader0-node` processes, with faults: a node killed or stalled
  mid-request, a peer down, a refused token. Each enumerates `conformance/scenarios.json`.
- **CI gates:** lint and strict types, tests, coverage of at least 90% of lines and 85% of
  branches, and the conformance suite.

## Gaps

Where a client differs from this file today. Each has an issue; none is changed by the pull
request that wrote this file.

| | Client | Gap | Issue |
|---|---|---|---|
| G1 | Go | `notSent` is unexported: a caller cannot tell `NotSent` from a request sent and unanswered (R5) | #8 |
| G2 | C | no `NotSent` status: a dial failure is `L0_IO`, as a sent request whose connection failed (R5) | #9 |
| G3 | Rust, Go, C | `Refused` says no `reason`: a conflict (ack 2) and a rejection (ack 4) read alike | #10 |
| G4 | C | `StillInFlight` and `OutcomeUnknown` share `L0_OUTCOME_UNKNOWN` | #11 |
| G5 | C | no `Reclaim` status: `L0_REMOTE` with the code in `l0_owner_refusal` | #12 |
| G6 | Rust | `Error::reclaim()` is true for `NotSent` as well, so the two classes overlap | #13 |
| G7 | Go | an append's attempt whose node could not be dialled counts as maybe stored (`tries.settle` marks any error unknown), so a refusal after it is `ErrOutcomeUnknown`, and an append no node could be dialled for ends "outcome unknown", not `NotSent` (R5); no test holds R5 | #14 |
| G8 | Rust | no test that a tail reopened from its cursor on another node loses and repeats nothing (R13) | #15 |
| G9 | Rust, Go, C | no model test (a state machine against a reference under injected faults) of the producer's window, the mesh's retry and failover, or the reader's cursor (Go: no test of R12 at all) | #16 |
| G10 | C, TypeScript, Python | a group's position merges by the higher generation, then the furthest per log, not as Go's `newestPosition` does; the root cause is the missing cursor fold (`normalPosition`, its marks), which only Go and Rust have | #17 |
| G12 | Go | an owner's append no node could be dialled for is `ErrOutcomeUnknown`, and stops the owner (R8: it was sent nothing) | #19 |
| G13 | C | an owner's append no node could be dialled for is `L0_IO`, and stops the owner (R8) | #20 |
| G14 | C, Python | no LZ4 writer (PCZ6 is read): conformance scenario C07 runs the codecs the client writes and names `lz4` skipped | #21 |
| G11 | Rust, Go, C | no acceptance suite enumerating `conformance/scenarios.json` | #18 |
