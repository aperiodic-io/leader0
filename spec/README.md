# Formal verification

**The mesh is deleted** (`crates/cluster` and its protocol models). A row or section below that
names a file of `crates/cluster`, or a model that `crates/models/src` no longer has, records what
was checked for releases up to 0.10: nothing in this tree runs it. The same holds of a test or a
function of the mesh that `crates/node` or `crates/wire` no longer has (placement, repair,
settlement of contested batches, the inventory and replicate codecs).

What is checked, with which tool, to what bound, and what is left out. Every check runs in CI
on each pull request (`leader0-models`, the Rust model checker of `crates/models`, Core's models,
and a build's own models on its runner, which a public tree does not hold, in the `tla` job; Kani in `kani`, a crate's proofs again when the files they reach change; the property and model tests in `test`). This tree has no `nightly.yml`:
what this file says of a nightly job (bigger bounds, more seeds, every mutant) is run by hand here,
and `scale.yml`, dispatched by hand, runs only the scenarios tagged `@memory`,
`@stress` or `@nightly` and the many-streams bench. `formal-coverage` fails a pull request whose changed code no property or model
test runs (below). The TLA+ specs and TLC went in an earlier change: each protocol model is a Rust model in
`crates/models`, named here by the model and its file (`Retire` in
`crates/models/src/store.rs`), and `private:scripts/spec-paths.py check` fails on any path this file cites
that the tree lacks.

**What this tree holds.** A path marked `private:` is another tree's, whole or in part: its row
records what is checked there, and this tree cannot run it. What it runs: the protocol models of
`crates/models`, the property and model tests (`props`, `model` modules) of `crates/storage`,
`crates/node`, `crates/wire`, `crates/cell`, the agents' crates and the clients, the Kani proofs in
`crates/storage`, `crates/wire`, `crates/node`, `crates/kafka`,
`crates/otlp` and `clients/codec`, and the fuzz targets in `fuzz/`. The agents' (context extents, forks, the traces
export, the SDK's agent features, the gateway and its products) are in
[a section of their own](#the-agents-context-extents-forks-and-their-protocols).

| Part | Tool | Why this tool | Where |
|---|---|---|---|
| Crash recovery of one segment, group commit, write caching | `leader0-models` | Exhaustive interleavings of writes, writeback in any order, power loss and media damage; small state spaces, no infrastructure | `SegmentLog` (`crates/models/src/storage.rs`) |
| Segment roll, directory fsyncs, the two-slot manifest | `leader0-models` | A power loss between any two steps of a multi-file protocol | `SegmentRoll` (`crates/models/src/storage.rs`) |
| The write gate: new writes refused before the disk, or the log's manifest, is full, repair, retention and deletes not | `leader0-models` (`WriteGate`), proptest | Appends, replicates, repair and retention interleave with a disk another writer fills; the gate's admission against a reference | `crates/models/src/gate.rs`, `gate::props`, `node::props_gate`, `node::tests::model_acked::under_the_write_gate_*`, `::a_node_whose_log_fills_*` |
| Decoders of records, manifest slots and index files | Kani | Bounded proofs over every byte pattern, at the code itself | `#[cfg(kani)] mod proofs` in `crates/storage/src/{record,log}.rs` |
| A manifest is whole (TigerStyle R1, paired): segment ids strictly increasing, generations never decreasing (the open adopts a missed segment of the generation before the next one), both below the next ones, every segment but the last sealed, each sealed one ending where the next begins | proptest, unit | Refused on open as `Corrupt` (`open_manifest`: bytes from disk, damage its checksum missed, never an assertion), asserted before every write (`write_manifest`: what the log made itself); each of seven damages of a real log's manifest refused, a damaged one never written, and every write of every storage test checked | `log::props_manifest::{a_manifest_that_is_not_whole_is_refused_on_open, the_log_never_writes_a_manifest_that_is_not_whole, a_log_that_adopts_a_segment_of_the_generation_before_opens_again}` |
| The Enterprise entitlement: what a node allows with a valid, expired, missing or unreadable file; its file's decoder | `leader0-models-private` (`Entitlement`), proptest, Kani | A file changes under a running node at any time; the decoder reads bytes an operator mounts | `private:crates/models-private/src/entitlement.rs`, `entitlement::props`, `node_tests::props_entitlement` (`private:tenant-suite`), `#[cfg(kani)] mod proofs` in `private:tenant-suite/src/entitlement.rs` |
| What a node with write caching says of a plain writer's stream once it is back from a power loss, which takes batches it confirmed (`caching_restart/*`): a reader is told it has all of a stream once all but `copies - 1` of its nodes say so, and too few that lack an acknowledged batch do | `leader0-models` (`Caching`), proptest model-based, unit, cluster test, acceptance | 3 nodes at 2 copies (238,117 states) and 4 at 3 (12,468,207), one batch, 2 power losses, 3 of them on 3 nodes (`MC_caching_restart_three_cuts`, 1,304,626; `Nightly_caching_restart`: 2 batches and one power loss, 16,352,801; `Nightly_caching_restart_all_three`: 3 copies and 4, 2,766,223), appends, deferred fsyncs, restarts, repair and the follows in any order. Off, each fails with `EndCoversAcked`: `follows` (`MC_caching_restart_unfollowed`: it says so once it is up), `every` (`MC_caching_restart_short`: it followed all but one of the others), `by_start` (`MC_caching_restart_any_start`: an append counts what a peer confirmed before it started again), `tells_first` (`MC_caching_restart_untold`, 3 copies: a follow counts before every other node heard of the start). At the code, `CatchUp` against a reference that keeps every follow (`node::catch_up::model_catch_up`), an append whose peer starts again before the origin's write (`node::replicate::props`), a node whose data directory is as before the append, and processes on a filesystem that loses unsynced writes (`lostwrites.feature`). Not covered: a batch that every node its ack names lost; the list of nodes changing meanwhile; nodes with different `flush_delay_ms`, or of a release before this one; a node started with caching turned off, then again before it followed its peers, which the manifest no longer tells of | `crates/models/src/caching_restart.rs`, `crates/cluster/src/node/catch_up.rs` |
| Reader-group positions and compacted streams across nodes; cursor reads with failover | `leader0-models` | Commits and batches reach nodes in any order | `Positions`, `Resume` (`crates/models/src/consumers.rs`) |
| A reader's cursor bounded across writer starts: a writer's epochs folded into one entry, older epochs fenced | `leader0-models`; proptest against the store (`store::tests::model_fence`: the fence of a writer beside two others, one of them next to it in order, so its lookup is of its own logs only: an earlier change); a model test of the SDK past `MAX_CURSOR_LOGS` starts | 3 nodes, 2 epochs of a writer sending at any time, 1 batch each (2 nightly); with `ClockAhead`, a producer whose clock is ahead and a restarted one that must be acknowledged (`WriterResumes`, liveness), its re-epoch past the newest a node names (`NewestPlusOne`; SDK tests of rule R18 in every client) | `CursorBound` (`crates/models/src/cursor.rs`) |
| A reader's cursor bounded across writers that never come back: a log retention took all of on every node, by a round of answers per node and one more, dropped unfenced (`Forget`) | Rust model checker (`crates/models`, `cursor.rs`); proptest of the SDK's `forget` (Rust, and its Go port) | 3 nodes, 2 copies, 2 epochs, 1 batch each, retention on each node; a node starting with nothing on 2 nodes | `crates/models/src/cursor.rs` |
| Live subscriptions: the start point, per-log order, held batches, per-stream watch and damage stop | `leader0-models` (`LiveFeed`, `TailWatch`) | Batches become durable out of order around the moment a feed starts; per-stream `Store::watch` with interleaved streams and disk damage | `crates/models/src/livefeed.rs` (`LiveFeed` (`crates/models/src/livefeed.rs`)) |
| A cell's feed: from a cursor or from now on, live while its client reads, from the log while it is behind, the cursor kept where the table may yet be before it | `leader0-models` (`CellFeed`), model test | Groups applied, a client full at any batch, batches not in memory, reads from the log out while more is applied | `crates/models/src/cell_feed.rs`; `crates/cell/src/node/model_node/model_feed.rs` |
| A compacted stream's map capped at `compacted_stream_bytes_max`, and `Latest` past one frame | model test, acceptance | `node::model_compacted_cap`: client puts, peers' copies and repair (fenced or not), and byte-identical retries in any order, against a reference map of each key's value. A put that would grow the map past the cap is refused; one that does not grow it, a retry and a copy are taken; the map serves what the reference holds, past the cap too (failed first: growth taken; then a retry of a put whose key shrank since was refused, now taken by `restorable`). `latest_past_one_frame_says_to_read_the_stream_from_a_consumer`. Not verified: puts in flight together may pass the check together (it is before the batch is applied), a few over the cap; a value's pinned batch is not counted. | `crates/node/src/node.rs` (`Compact`), `crates/node/src/node/append.rs` (`compacted_full`), `crates/node/src/node/rpc.rs` (`Latest`), `crates/cluster/src/node/replicate.rs` (`append_timed`) |
| A compacted stream has no dedup window: each put of a key is an event | deterministic tests, cluster test, Go test, acceptance | Each failed first. `node::props_alone::a_node_alone_names_itself_for_every_stream_and_takes_no_key`: `Nodes` says the window of a stream, none of a compacted one. `model_archive::the_archive_holds_every_put_of_a_compacted_stream_s_key`, `model_export::every_put_of_a_compacted_stream_s_key_is_a_row`: the archive and the table hold every put, and `model_ids::a_wiped_node_waits_for_no_log_of_a_compacted_stream`: the export waits for no ids of it. `sdk_model.rs` and `clients/go/integration_test.go`: a Rust and a Go consumer deliver every put. `features/dedup.feature`: consumers of a node with a window, and a restore from the archive that gives back a key's newest value. No protocol model: which streams have a window is each node's config; `DedupRead` is of those that have one. Not verified: nodes whose configs differ on whether a stream is compacted. | `crates/node/src/node/listen.rs` (`dedup_window`), `crates/cluster/src/archive.rs` (`prepare`), `crates/export/src/export.rs` |
| A feed's batches held behind gaps capped at `max_held_batches_per_feed` | property test, acceptance | `node::props_many_feed::a_feed_ends_past_its_held_batches_and_sends_none_out_of_order`: a writer leaves a gap and writes on while another's batches wake the feed; it holds up to the cap, sends nothing of the gapped log, and past the cap ends with an error naming it (failed first: it held on); opened again while the gap stays, it holds afresh from none and goes on until the cap's worth more, so no loop of opens. `features/feed-gaps.feature`: a cap of 4, the feed ends saying why, and the node logs it. A feed of one stream reads each log in sequence from the store and holds none. No protocol model: one feed's own bound, an end the client already handles. | `crates/node/src/node/feed.rs` (`max_held_batches_per_feed`) |
| A stream's writer logs capped at `max_writer_logs_per_stream` for a client's append | model test, acceptance | `node::model_writer_logs`: client appends, peers' copies and repair (`store_local`, fenced or not), and byte-identical retries in any order, against a reference set of the stream's live logs. A client opens logs up to the cap and is refused past it; a log held takes more; a retry of what is stored is a duplicate; a copy is never refused (failed first: a third log was taken at a cap of 2). No protocol model: one node's admission of one batch, checked before any side effect. Not verified: appends that open logs at once may pass the check together (it is not under `begin_local`'s lock), a few over the cap. | `crates/node/src/node/append.rs` (`logs_full`), `crates/node/src/store/write.rs` (`opens_past`), `crates/cluster/src/node/replicate.rs` (`append_timed`) |
| The same cap on a cell, decided the same on every node | property and model tests, acceptance | `table::model_table`: appends of clients and of the cell itself, retries and caps that come and go, against a reference of the stream's logs: a client opens logs up to the cap of then, a log held takes more, a retry is never refused. `core::model_cell`: three nodes whose configs differ and change, through crashes, restarts and lost disks, hold the same logs (failed first, with the cap taken from each node's config: one node held writers that another had refused), and a new cell has its cap before its first write (failed first). `seg::model`: a snapshot keeps the cap under a magic of its own (`L0CSNP26`; failed first), one of `L0CSNP25` is read as with none, and any other is refused by name. No protocol model of its own: the cap is a field of the leader's drop (`Limits::logs`), an entry of the log as every other, whose order and lead `CellLog` covers (`drop_by_log`, `decide`), and it is looked at as an entry is applied, with no step between. | `crates/cell/src/table.rs` (`Table::most_logs`, `plain`), `crates/cell/src/core.rs` (`Core::logs`, `retain`, `give`), `crates/cell/src/seg.rs` (`SNAP`) |
| A status cut at `STATUS_LOGS` logs, saying how many there are (`logs_total`, peer protocol 10) | proptest, unit, acceptance | `proto::props_status`: `logs_total` round-trips, an answer without it (a node of 9) reads as 0, and a status of `STATUS_LOGS` frontiers at the longest names, every character escaped, fits `MAX_FRAME_BYTES`. `node::status::props`: a node names the first logs in order up to its cap and counts them all (failed first: no `logs_total`). (Its scenario of 5000 writer logs went with the old engine's idle-streams option, deferred.) No protocol model: one answer, no interleaving. | `crates/wire/src/proto.rs` (`Status`, `STATUS_LOGS`), `crates/node/src/node/status.rs` |
| A feed's request without a position (log mode: of every stream, or one stream from its start or from now by the node's log; deleted with `PEER_PROTOCOL` 6) | proptest, unit, acceptance | `proto::props::a_feed_s_request_names_a_stream_and_a_cursor_or_is_refused`: any stream and cursor round-trip through `Subscribe::decode` (an older client's `from_start` beside them too), and the same request without its stream, without its cursor or with a null stream is refused, saying what a feed needs. `node::props_damage::a_feed_without_a_stream_and_a_cursor_is_refused`: the node answers each such body with one error frame and nothing else (failed first: the node served the log feed and never answered). `features/tail.feature`: every node of a cluster refuses them, and a tail from a cursor still reads. No protocol model: the request is refused at its decode, before any step of a feed, so there is no interleaving to check; the cursor feed it leaves is `CursorFeed`'s. | `crates/wire/src/proto.rs` (`Subscribe`) |
| A live feed of a set of streams, added to and removed from while it runs (modelled before it is built) | Rust model checker (`crates/models`, `multifeed.rs`) | 2 streams, 3 batches each, 3 adds and removes, a wire of 4 (4 batches, 5 ops nightly). Each rule turned off fails: arming before reading (`NothingMissed`), an add arming and waking the feed (`NothingMissed`), the start fixed at the add (`InOrder`), and a send that checks the member's generation, not only its membership (`InOrder`) | `crates/models/src/multifeed.rs`. The code is `LocalNode::many_feed`, checked against it by `props_many_feed` (node). The linger after a wake (`feed_wake_batch_ms`) needs no change to the model: it only puts the feed's next step later, among the writes, adds and removes the checker already interleaves at any point; `props_many_feed` runs with it on (1-19 ms) and off, and `a_feed_woken_from_idle_waits_its_linger_and_reads_what_woke_meanwhile` checks the wait itself |
| A feed of a set of streams on a node that holds only some of them, the rest carried for it by their nodes (modelled before it is built) | Rust model checker (`crates/models`, `multirelay.rs`) | 2 streams on 2 peers, 2 batches each, 3 adds and removes, one peer gone, pipes and the reader's wire of 3 (3 batches, 5 ops nightly). Each peer is a `MultiFeed` that answers each change at once. Each rule turned off fails: a stream's changes kept on its first pipe while that pipe lives (`InOrder`), a remove told when the peer's answer is passed on (`NoneAfterRemove`), and the reader's feed ended when a pipe ends (`Delivered`) | `crates/models/src/multirelay.rs`. The gateway's frames door (`Gateway::feed_many`) is this relay with one pipe, which a stream's changes always take: its members outside the tenant's prefixes never reach a node. Not modelled: a key revoked (each frame is checked before it is passed on, as `relay_feed` does: `props_control`) |
| Replicates coalesced per peer (`Kind::ReplicateTimed`, once `ReplicateMany`; the batched-appends plan, item 4; modelled before it is built) | `leader0-models` (`ReplicateMany`) | One origin and one peer, 2 batches, 2 retries or hedges (two copies of a batch can meet in one frame), 2 faults among a peer refusing one batch of a frame, a peer crash (its unsynced writes, the link and its frames and answers gone) and a frame timed out at the origin; window 1 (nightly: window 2, 3 retries, 3 faults). Also a frame's sender (the replicate that found nothing out to the peer) dropped mid-frame. Invariants `NoLostAck` (a credited peer ack is a durable copy), `DuplicateNotConflict` and `NoSpuriousFail` (a replicate fails only by its own frame's fault or its own caller's cancel). Each rule turned off fails: a batch credited from its own ack alone (`NoLostAck`), the answer sent once every batch of the frame has its outcome (`NoLostAck`), a copy of an unsynced batch answered once that write is durable (`NoLostAck`), a frame's batches reserved one after another (`DuplicateNotConflict`), a frame whose sender is dropped going on in a task (`NoSpuriousFail`). Not modelled: version negotiation (a peer of a release before is refused at its hello, peer protocol 19 alone: `proto::props::a_peer_of_the_release_before_is_refused_naming_it`); a slot given back by a sender dropped mid-frame (liveness, tested by `node::peer::model_replicate_many`) | `crates/models/src/replicate_many.rs` |
| Replicates coalesced per peer at the code: the frame and its acks, the peer protocol a hello answer says, the peer's serve arm, the origin's coalescer | proptest, proptest model-based, Kani | The codec round-trips; cut short it is refused or a frame of the batches before the cut; a damaged byte is refused or read as exactly the bytes it now is; an answer of another count of acks is refused whole (`proto::props`). Kani: the decoder's parse never panics and takes only its form, every batch non-empty, in order, covering the frame (`proto::proofs`, 14 bytes, 19 s). The peer against the model's reference (`node::tests::model_replicate_many`): frames of random batches, byte-identical copies in one frame and across frames, other bytes under a held identity; each ack is the reference's, confirms its batch's identity, each batch counts as a replicate in `leader0_requests_total`, and the node holds exactly the reference's batches; a frame naming another origin than the connection's peer is refused whole. The origin against a scripted peer over TCP (`node::peer::model_replicate_many`): each replicate gets ack i of its frame, those waiting while a frame is out go together in the next, a short answer or a closed link fails every batch of the frame, and a peer whose hello says a peer protocol below this one's (none, 1 or 2) is refused at the hello, naming it, and sent nothing (`a_peer_whose_hello_says_an_older_protocol_is_refused_naming_it`). `features/mesh.feature` (a peer killed mid-frame loses no acknowledged batch). Not verified: a peer's crash in the code tests (the scenario's kills and the model's crash cover it); the window of one frame per peer as a bound on latency (a measurement, `private:results/replicate-many.md`) | `proto::props`, `proto::proofs` (`crates/wire`), `node::tests::model_replicate_many`, `node::peer::model_replicate_many` (`crates/cluster`) |
| A compacted stream's newest values as a client reads them (`Client::latest`, Rust and Go), from nodes each holding the puts that reached it | `leader0-models` (`Latest`), proptest, unit, model-based (testkit), acceptance, Go tests | 3 nodes, 3 puts of 2 keys and a delete (a floor), each acknowledged on 2 copies and its last copy late or never; every read the rules allow (every set of nodes, answering in every order). Invariants `NewestAcked` (every key reads its newest acknowledged put above the floor, or a newer one; a delete not acknowledged yet may hide what it deletes) and `NotResurrected` (nothing below an acknowledged floor). Each rule off fails: a read asks `N - COPIES + 1` nodes (`quorum`; off is the client before CI run 47244843651, one node, the stream's preferred: `MC_latest_one_node`), keeps each key's newest by the order its node answers with it (`ordered`; off, the first answer's value: `MC_latest_unordered`), and drops what is below the highest floor among the answers (`floors`; off, a node behind the delete gives back what it took: `MC_latest_no_floor`, the review of an earlier change). The code: a node's `Latest` answers each entry's order, (time, writer, epoch, seq), the order it keeps its newest by (`node::props_snapshot::a_latest_answer_gives_each_value_s_order`, failed first); `ControlResp::Latest`'s `order` is always sent, and the node's floor (`Store::floor`, `a_latest_answer_gives_each_value_s_order` after a delete), peer protocol 5 (`proto::props::a_latest_answer_always_says_its_order_from_protocol_5`, failed first: an empty answer left it out; the Go golden fixture). The SDK's merge against a reference, each key's newest over every answer above the highest floor, in any order, the smaller value of two of one order (`props_latest`, `clients/rust`, failed first without the floor and the tie-break), the nodes it needs asked at once and the next for each that fails (`the_nodes_a_read_of_the_newest_values_needs_are_asked_at_once`, failed first: 305 ms of two 150 ms answers), and `Client::latest` over three fake nodes with the node behind anywhere (failed first with one node asked); Go alike (`TestTheNewestValuesHoldAPutOneNodeMissed`, `TestTheNewestValuesDropWhatADeleteTookAndBreakTiesBySize`, `TestTheNodesAReadOfTheNewestValuesNeedsAreAskedAtOnce`, each failed first). On real nodes: `model::the_newest_values_hold_a_put_one_node_missed` (`clients/rust/tests/model.rs`, testkit: each node stopped across a put and started with no repair; failed first, the CI signature) and `features/mesh.feature`: the same, each node in turn, its repair turned off by the operator (failed first for the stream's preferred node); through the gateway (failed first with the door's forward); a value deleted while a node was down does not come back (failed first without the floor, for the nodes a read asks). The gateway's frames door, one node to a tenant's SDK, answers `Latest` with the same merge of the stream's nodes (`frames::model_latest::the_newest_values_through_the_door_hold_a_put_one_node_missed`, failed first: it forwarded to its preferred node); the HTTP door serves no newest values. An answer without its order (a node of 4, during an upgrade) is taken alone, as before. Limits: a read asks `N - min(N, 2) + 1` nodes, which meet every 2 that acknowledged a put: a put acknowledged on fewer copies (a cluster of one keeps one; a producer's `copies` is two at most) is not covered beyond what one node holds. During an upgrade, an answer of a node of 4 (no order) is taken alone, the read of one node. Not verified: values written by different writers whose clocks disagree (the order is the node's own; the model gives each put its own) | `crates/models/src/latest.rs`, `props_latest` (`clients/rust`), `node::props_snapshot`, `frames::model_latest` (`private:crates/gateway`), `clients/rust/tests/model.rs`, `features/mesh.feature` |
| Where a reader that starts at a time, or at the end, starts (`Client::cursor_at` and `start_at`, and as much in every SDK), from nodes each holding the batches that reached it, logged when they did | `leader0-models` (`StartTime`), proptest, unit, acceptance, each SDK's tests | One writer log, 3 batches in order, 3 nodes (4 in `nightly`), each copy logged before the time or after it, late or never; each node's retention taking the first batch when it does, and a node that held no more replaced by a new one once all took it; every set of nodes the rules may ask. Invariants `SkipsNone` (every acknowledged batch before the start was sent before the time, or retention took it on a node asked and no other asked holds it), `StartsAtTime` (every batch acknowledged before the time is before the start, if the nodes asked logged what they had before it in order and hold the last of that: one that lacks a batch before them, took it late, or whose retention took the last, vouches for less, and a few older ones are read) and `Readable` (the start is no batch that retention took and every node asked lacks). Each rule off fails: a read asks `N - COPIES + 1` nodes (`quorum`; off, one node: `MC_start_one_node`), takes the furthest a node vouches for (`furthest`: `MC_start_least`), which is no further than the first sequence it lacks (`gaps`, `ControlResp::Cursor`'s: `MC_start_no_gaps`) and nothing where retention took the batch before it (`taken`, the same answer's: `MC_start_taken`), and no less than the least position answered (`held`: `MC_start_gone`). At the code: `start::model_start` (the SDK over fake nodes, the node behind anywhere, failed first with one node asked, and one that names a gap or what was taken; the merge against what the nodes hold), the same two in Go, Python and TypeScript (each failed first); what a node names as taken (`a_position_past_what_retention_took_is_named`, `model_dedup_gap::a_node_names_the_logs_whose_batches_before_a_time_s_position_retention_took`); the gateway's frames door, one node to a tenant's SDK (`a_reader_starts_through_the_door_past_what_a_node_behind_missed`, failed first); on real nodes `features/cursor.feature`, whichever node the client asks first (failed first: 2 events for 1). Limits: the nodes' clocks agree on the time; a batch sent before it that every node logged after it may be skipped, if a node logged a later one of its log before the time (a node names only a gap that ends at its position); an SDK other than Rust's, given fewer of the stream's nodes than the read needs, asks those it has; a start of several nodes may name a writer log that one of them lacks, and that node refuses a scoped token's commit of it until it is repaired | `crates/models/src/start_time.rs`, `clients/rust/src/start.rs`, `features/cursor.feature` |
| A node's link to a peer, shared by its concurrent requests: a failed request clears the link only if it is still that link and dead | `leader0-models` (`PeerLink`), a deterministic interleaving test at the code | 2 requests, 3 links dialled, links that stall or close at any point. Invariants `LiveLinkKept` (a link not dead is never cleared) and `FailedLinkNotReused`. Each rule turned off fails: a failed request clears the link (`FailedLinkNotReused`), only if it is still that link (`LiveLinkKept`), only if it is dead (`LiveLinkKept`); both off is `Node::forward`'s clear before an earlier change. Abstracted: a link that answers others and then stalls is live until dead (the code's `heard` check). The code: `node::peer::props::a_closed_link_is_cleared_after_its_failed_request_unless_another_replaced_it`, through `peer_raw` and `forward`, with a link replaced while the request waits | `crates/models/src/peer_link.rs` |
| An append's holders by node id, in a cluster with ids of 32 and over: the copies counted by the stream's nodes under each list, and the ack that names them (peer protocol 12) | `leader0-models` (`Holders`), proptest model-based, Kani, libFuzzer, fixtures in every SDK, acceptance | Four nodes, two of them past id 32, whose confirms arrive, are lost and are sent again in any order, by one list and across a change of it. Invariants `JointHeld`, `CopiesHeld`, `NamedHolds`, `EveryHolderNamed`, `Acknowledged`. What the 32-bit mask did fails: ids wrapped to a bit count one list's node for another's (`JointHeld`) or name a node that holds nothing (`NamedHolds`), and ids left out never count (`Acknowledged`) or go unnamed (`EveryHolderNamed`). The code: the fan-out against a reference of sets, up to 100 peers (`node::replicate::model_fanout`); the ack's two layouts round-trip, and any bytes are one of them or refused; an owner's majority of each list against a reference of sets, ids to 40 (`owner::decide::model_decide`), and a door's, of whether a stream has an owner (`http::model`), and the lists' JSON, a mask as before or the ids (`proto::props`, Kani `an_ack_is_one_of_its_two_layouts` for up to four ids; fuzz target `acks`; the limits of a list, by name (`node::tests::props_limits`), its record in a format the release before refuses while it names an id past 31 (`node::tests::props_since`), and its room in the control plane's state, one of up to 32 nodes what a release before gives it (`control::props_core`)) | `crates/models/src/holders.rs` |
| Appends coalesced per node (`Kind::AppendMany`, the batched-appends plan, item 5; modelled before it is built) | `leader0-models` (`AppendMany`) | One client and two nodes, 2 appends, 2 retries or hedges (the same append in frames to both nodes, or twice in one frame), 2 faults among an append of a frame that errs, a node crash (its writes not yet durable at their copies gone, with its frames and answers), a dropped connection mid-frame (a partial frame: never served, the node's writes going on, their answer lost) and a frame timed out at the client; window 1 (nightly: window 2, 3 retries, 3 faults). Invariants `NoLostAck` (an acknowledged append is durable), `DuplicateNotConflict` and `AnswerPerAppend` (one ack per append of a frame, ack i for append i). Each rule turned off fails: an append settled by its own ack alone (`NoLostAck`), an append that errs answered `Unknown` in its place (`AnswerPerAppend`), the answer sent once every append of the frame has its outcome (`NoLostAck`), a copy of an append not yet durable answered once that write is (`NoLostAck`), each append of a frame reserved as its own `Append` (`DuplicateNotConflict`). Not modelled: version negotiation (a node whose hello answer says an older protocol is refused at the hello: `client::model_append_many`), and the per-append checks (token, quota, rate), which are the `Append` arm's for both kinds (the code tests below) | `crates/models/src/append_many.rs` |
| Appends coalesced per node at the code: the frame, the protocol a hello answer says to a client, the node's and the gateway's serve arms, the Rust and Go clients' coalescers | proptest, proptest model-based, Kani, Go tests | The codec round-trips; cut short it is refused or the appends before the cut; a damaged byte is refused or read as exactly the bytes it now is (`proto::props`); a batch's crc of bytes too short to hold one is 0 (a tenant's 1-byte append panicked the node's and the gateway's request task). Kani: the decoder's parse never panics and takes only its form (`proto::proofs::append_many_parts_take_only_their_form`, 12 bytes, 12 s). The node against a reference node sent each append alone (`node::model_append_many`): frames of random appends to a tenant's streams, another tenant's, the node's own, junk, byte-identical copies in a frame and across frames, other bytes under a held identity, as the unscoped and a scoped token; each ack's status is the reference's in its place, the counts and the held batches are the reference's, a cut frame is refused whole; a client's hello is answered with the protocol over a connection. The gateway's frames door against a reference door (`frames::model_append_many`): each ack the status the same append gets alone through the tenant's checks. The Rust client against a scripted node over TCP (`client::model_append_many`): each append is acknowledged by the ack naming its own batch, the first `window` go at once and alone, those waiting go together in the next frame, an `Unknown`, a short answer or a closed connection has each append of the frame retried, and a node whose hello says a peer protocol below this one's is refused at the hello, naming it, and the append fails with that error, not failed over (`a_node_whose_hello_says_an_older_protocol_is_refused_naming_it`; the Go SDK's `TestANodeWhoseHelloSaysAnOlderProtocolIsRefusedNamingIt`). The Go SDK against a fake node (`many_test.go`) and the golden frame (`go_fixtures.rs`); its connection's writer against a reference that writes each frame alone in the order begun, from several goroutines at once, read back in random chunks: each frame once, byte-identical, a goroutine's in its order, and every request answered at the connection's close (`TestPropsWriterSendsEachFrameOnceInOrderAndCloseAnswersAll`); its completions, from the connection's reader and its one deadline timer, against a reference that counts each append's answers: appends of several writers on one connection, with a window of 1 to 8 frames, to a node that answers late, with an error, an ack too few or never, closed midway or not, are each answered exactly once, a writer's reach the node in its order, and each frame's slot is freed whether answered, timed out or closed (`TestPropsEveryAppendIsAnsweredOnceInWriterOrder`). `features/mesh.feature` (a node killed mid-frame loses no acknowledged append, and each is read once from every node). Not verified: the window as a bound on latency (a measurement, `private:results/append-many.md`); the gateway's appends to its nodes, which go one at a time | `proto::props`, `proto::proofs`, `client::model_append_many` (`crates/wire`), `node::model_append_many` (`crates/node`), `frames::model_append_many` (`private:crates/gateway`), `clients/go/many_test.go`, `clients/go/writer_test.go`, `clients/go/completion_test.go` |
| A batch sent again is answered `Duplicate`, and metered once by the gateway's frames door and its keyed HTTP append | proptest model-based, model tests, acceptance | `replicate::model_fanout`: the ack of an append's fan-out says `Duplicate` if and only if a node that confirmed by then held the batch before, against a reference that counts domains by name, in every arrival order; `props_alone::a_batch_the_node_held_is_answered_as_a_duplicate` (a node alone, after a restart too). `frames::model_admit::a_batch_sent_again_is_metered_once` (alone, and in a frame of several); a node's late `Ok` after another's `Duplicate` of the same append is metered (`frames::model_admit::an_append_whose_second_node_answers_duplicate_first_is_metered_once`, `client::props::a_round_says_whether_any_node_stored_its_batch`); `http::model::an_event_whose_ack_the_node_s_link_lost_is_answered_and_metered_once` (the HTTP doors' writer). Each SDK takes `Duplicate` as stored: a test in Rust, Go, Python and TypeScript. The scenario in `gateway.feature`, on one node and on three with the first asked down. No protocol model, and why: nothing acknowledged depends on the status, which is of the two that mean stored; the retries are `AppendMany`'s and `Pipeline`'s. Not counted, by design: a batch that an attempt of unknown outcome stored, that two nodes were sent at once (by its tenant, or by the gateway's hedge), or that repair brought to a peer before its replicate, when every answer the gateway gets is `Duplicate`; one whose `Ok` comes after the gateway stopped. Counted twice: a batch acknowledged on less than a majority and sent again to a node with no copy. An event sent again at the HTTP door with its `Idempotency-Key` is metered by the batches its producer stored (a client that hung up and sent it again: `http::model::a_keyed_event_whose_client_hung_up_and_sent_it_again_is_metered_once`; a late `Ok`: `http::model::a_keyed_event_whose_second_node_answers_duplicate_first_is_metered_once`; one of several batches, stored in part by a request that failed: `http::model::a_keyed_event_of_several_batches_is_metered_by_the_request_that_completes_it`): `http::model::an_encoded_event_goes_in_an_lz4_batch_the_same_on_every_retry`, `leader0-client`'s `model_send_order::a_producer_says_how_many_of_its_batches_it_stored` | `crates/cluster/src/node/replicate.rs`, `crates/node/src/node/append.rs`, `crates/gateway/src/frames.rs`, `crates/gateway/src/http/append.rs`, `clients/rust/src/lib.rs` |
| A write whose caller stops waiting for it: an append, a copy, a restore's batch, a replacement or a retention pass's copy dropped with its record queued to the log (a timeout, a `select!`, an append beside it in its `AppendMany` frame that panics) | proptest model-based, acceptance | Every path that logs a batch runs to its end once polled (`LocalNode::to_end`): from the reserve until the store counts it, holding its stream's gate. Else its record stayed one the store never heard of, and every reader of the node stopped there, short of all it acknowledged after, until a restart. `node::model_dropped`: rounds of writes side by side by each path a batch takes (`append`, `store_local` of a plain writer's and of an owner's, `take`), each dropped before its first poll, with its write queued, at a random moment of its commit, or never, against a reference of what was begun: every batch acknowledged is read, once and in its log's order, one begun is written, one never polled is not, and a restart reads the same; a replacement, a restore's and a copy forward dropped at the same point; an owner's promise waits for a dropped append's batch (OwnedWriter, `look_after`), and a dropped frame's appends count against `inflight_bytes` and the write gate until they are written (WriteGate, `count_pending`). `to_end::props`: the work left is done once, holds what it holds until its end, and is not polled past a panic. `features/panic.feature`: an append of a frame panics, and what is acknowledged after it is read from the node. Not verified: a panic of the write itself between its record and the store's count of it (`LocalNode::durable`'s own code), which a restart recovers | `crates/node/src/to_end.rs`, `crates/node/src/node/{append,repair,retention,rpc}.rs` |
| A panic on a cell node's log thread ends the node, and so does a lock found poisoned; a panic in a job of its other threads does not (`crates/cell/src/panics.rs`) | unit, acceptance | `panics::props`: `is_fatal` names the log thread and a poisoned lock and no other thread; each case run again as a child with the hook installed (SIGABRT for the log thread, a poisoned lock and the `test-util` fault; a job thread's panic leaves the process up). `node::model_node::a_node_whose_log_thread_is_gone_stops_at_its_first_write`: a failed send to the log thread fences the node (failed first: the node went on). `features/panic.feature`: a one-node and a three-node cell abort on a log-thread panic and come back whole; a read that panics fails alone; an append that panics in the loop ends the node and what it acknowledged is held after (failed first: with the hook and no abort, the node still ran). | Not verified: the hook's abort writes no coverage (`scripts/formal-gate.py` lists the file), and a thread that stalls without panicking is not found by it. No model: no interleaving is in the rule |
| C1 inventory filter during movement (modelled before it was built) | Rust model checker (`crates/models/src/repairskip.rs`, `MC_c1_*`), model tests at the code, acceptance | 218 states, two peers, one durable page missing at the asker, three ranked list identities (two share a version), independent adoption, settlement, delayed replies and failed fetches. Server-only filtering, missing rewind and version-only cursor checks violate `Hidden`. Ignoring former holders violates `OmittedDuringMove`. The code: an unresolved, empty or unknown-format list falls back to the unfiltered page and a former holder keeps its frontier (`model_acked::inventory_requires_the_whole_history_and_keeps_a_former_holder`); a page answered under a list replaced at the same version saves no cursor (`model_acked::same_version_adoption_rejects_an_in_flight_cursor`, `NodeOf::save_cursor`); each key resolves to its own list of the history, and a key of the history alone filters too (`model_acked::inventory_resolves_each_key_to_its_own_list`); one pass follows a peer over several pages to its end (`model_acked::a_pass_follows_a_peer_over_several_pages_to_its_end`); a node outside a stream's placement is sent none of its three frontiers (`model_metrics::repair_omits_all_three_copies_outside_placement`); a legacy request reads and writes the same bytes (`proto::props::a_legacy_inventory_request_round_trips_without_the_placement_extension`). `features/placement.feature` (a reader position reaches a node outside the stream's placement after it restarts: the `__` streams go to every node) and `features/metrics.feature` (`@mesh-cost`: no frontier discarded on five real nodes). Not verified: digest collisions (`list_key` is 64 bits; the model treats keys as distinct), liveness, the real lock ordering beyond the test above, composition with crashes, acknowledgements or multiple pages in the model. The optional JSON field uses the existing Serde decoder: no new binary decoder | `repairskip::tests::c1_cannot_skip_a_missing_copy_or_publish_a_stale_page`, `model_acked` (`crates/cluster/src/node/tests.rs`), `model_metrics` (`crates/cluster/tests/cluster.rs`), `proto::props` (`crates/wire`) |
| A peer's inventory for a node's repair skipping a log the node acknowledged, by replicate, up to its frontier (the 50k list's (c); modelled before it is built) | Rust model checker (`crates/models`, `repairskip.rs`) | One log of 4 batches written at A and replicated to B, under write caching (and synced), replicates lost, B crashed twice losing its unsynced tail, repair's fetch failing after A answers, repair following A's log a page (1 or 2 records) at a time from a position B's checkpoint keeps (5 batches, 3 crashes nightly). A page judged by its own records (`skip_by_page`) holds, as does an earlier change's rule of the log's high. Each rule turned off fails `Hidden`: skip only on acknowledgements of every sequence up to the high, a request carrying B's incarnation that resets A's record of an older one, an acknowledgement counted only for the incarnation that sent it, a checkpoint that keeps B's position only with what it holds synced, and a page judged by its own records, not by an LSN outside it. `from_b`: the log written at B and replicated to A, whose log holds what it took in the order it took it; A records B's replicates as it records acknowledgements, under the incarnation B's hello said on the link (`Hello::incarnation`), and skips the log for B on them alike: holds (4 batches, 2 crashes; 5 and 3 nightly), and fails `Hidden` with a replicate recorded under the incarnation A heard of last (one on the way as B restarts), with A's record outliving B's restart, and with B's checkpoint keeping a position past what it synced; fails `Hidden` with a read that failed at A answered as if A held no more (`whole_answers`; at the code `props_tail::a_log_whose_index_does_not_read_is_an_error_not_a_short_answer`, `a_stream_whose_summary_does_not_read_is_an_error_to_repair`, and on two nodes `model_acked::repair_does_not_pass_what_its_peer_could_not_read`); `contiguous_acks` is not needed this way (B holds all it sent in an incarnation) and its config passes; fails `Hidden` with B sending a batch on before it holds it (`send_held`). Releases, both ways: B gives the log's stream up and gets it back in the same process, repairing from A's start; holds with B's identity in A's records renewed at a release (`release_renews`: its incarnation and the streams it has given up), and fails `Hidden` without (1 release and 1 crash, for the PR job's memory). Lost replies: an acknowledgement lost on the way to A (`lose_acks`), A's count below target for B (`under`), B's record of what it took by replicate and A's confirm from B's frontier (which B's inventory leaves out when all it holds of the log it took from A): holds with A sending B again a batch it still counts (`resend`: 3 batches, 1 crash; 4 nightly), and fails `Overcounted` without (nothing on the way, B holds a batch A counts, and no step clears it) | `crates/models/src/repairskip.rs`. The code (`Acked`, `Node::acked_by`, `Node::acked_whole`, `Store::inventory`'s `skip`) is checked against the model's reference by `model_acked` in `crates/cluster/src/node/tests.rs`: its record covers a run exactly when the peer acknowledged every sequence of it in that incarnation, the acks in any order (a set, as the model's `acked` bits: one range lost its lower run to an ack past a gap, and named the log for good: `acks_out_of_order_close_their_hole`), an inventory leaves out a log only for the peer and incarnation that acknowledged all of it, and a page judges a log by its own records and the next page names what the asker lacks. `an_inventory_leaves_out_what_the_asker_sent_itself_in_its_incarnation`: a replica taken from the asker, at the incarnation its link's hello said, is left out of its inventory, and named to another incarnation, another peer, and for a hand-off's copy. `props_move::a_node_that_gives_its_streams_up_and_gets_them_back_is_repaired_whole` (`crates/cluster/tests/cluster.rs`): a node that gives its streams up and gets them back, with no hand-off naming them anew, holds them whole after repair (`release_renews`); `props_delete::a_batch_its_origin_refuses_is_sent_to_no_peer`: a batch its origin refuses under a closed epoch reaches no peer, one that missed the newer epoch included (`send_held`). `model_acked::a_batch_whose_reply_was_lost_is_sent_again_and_stops_counting_under_target`: a peer that took and recorded a replicate whose reply was lost is sent it again at its sender's next repair pass, and the duplicate's ack clears the count and the log's name in the sender's inventory (`resend`, `Node::resend_unconfirmed`); `mesh.feature`'s lost-reply scenario checks, on real nodes, that the count returns to 0 after a reply lost to a frozen peer (that path the peer's frontier clears too: the harness injects no link fault, so no scenario reaches a reply lost after the peer recorded the batch). Dormancy: A's stream leaves RAM and comes back with its next write; rule `prune` (`Node::prune_acked`, each repair pass) drops A's record of a dormant log: `Hidden` holds with it (a dropped record only names the log; the log written again after it included), with `from_b` (1 crash in the PR job, 2 nightly) and with lost replies, and without it a dormant log keeps its record for good (`MC_repairskip_unpruned`, `Kept`: a dormant log's record, nothing on the way, and no step that drops it; the base configs, prune and dormancy off, check no state goes dormant without it). Not checked: that prune drops only a dormant log's record (dropping a live one only names the log, which `Hidden` allows). `model_acked::a_stream_that_leaves_ram_drops_its_records_and_is_named_again_once_written` checks the code on two real nodes, a look within `PRUNE_EVERY_MS` dropping nothing and the next one dropping it. Also not checked: that the acknowledgement's tag (the asker this node last heard from the peer when it sent) is never newer than the one that took the batch, which rests on learning it from the peer; that a sender holds what it sent, which rests on `Node::append` writing (or storing, for a reserve that was not new) before it fans out and a failed write fencing the node: an fsync's fails it, and a write that fails after the fan-out started fences it too (`Node::local_failed`: it restarts in a new incarnation, which voids the records; `model_acked::a_local_write_that_fails_after_the_fan_out_fences_the_node` calls it directly, as no test reaches a write that fails there without a storage fault that fences anyway). A node answering a hand-off's `Control::Lacks` under write caching syncs before it vouches (`model_acked::a_node_syncs_before_it_vouches_for_what_it_holds`, failed first: no fsync before the answer). A read that fails at the peer is an error to the asker (`whole_answers`), which goes on to the peer's later pages and leaves its position before the page that failed (`keeps_place`): each off fails `Hidden` (`MC_repairskip_short_answer`, `MC_repairskip_place_lost`), and `model_acked::repair_does_not_pass_what_its_peer_could_not_read` checks the code on two real nodes, that a pass soon after asks for the failed page alone included. Not checked: the peer restarting, or the list of nodes changing, in a pass that has met such a page |
| Wire codecs: batches (every format), acks, append and replicate bodies, log keys, compacted-stream snapshots, repair's inventory answer (binary; JSON refused) | proptest | The bytes come from the network or the disk; Kani does not finish them (below) | `mod props` in `crates/wire/src/proto.rs` and `crates/node/src/node/props.rs` |
| A client's batch carries an identity a node can keep (findings 10 and 11): a client's batch under the last epoch (`u64::MAX`, which no delete's floor reaches) or whose header names a CRC other than its own as its identity (which every node would take for a retry of that batch, or a conflict with it) is refused before it is acknowledged (`client_refuses`); a peer's is not checked again | proptest, unit, acceptance | any epoch (the last, the one before it, small ones) and a forged identity or none, keyed and compressed batches: refused exactly under the last epoch or a forged identity, with its identity, and never for a peer; `features/storage.feature` (a 1-node cluster, both editions). Not verified: logs written under the last epoch before this refusal stay undeletable (a versioned `__floors` change, deferred). The identity is 64 bits from an earlier change (below, `Identity`); a batch of a format before 3 keeps its CRC-32 identity | `node::props::a_client_s_batch_is_refused_under_the_last_epoch_or_another_s_identity` |
| Batch identity 64 bits wide: a retry is matched by its id and its identity, and other bytes under the id are a conflict, however their CRC was forged; a dedup rewrite keeps the identity | `leader0-models` (`Identity`), proptest, Kani, acceptance | One id, contents of one forged CRC and one whose own identity is 0, a dedup rewrite (one batch format: a release before, whose batches named a batch by its CRC, is refused at the start and the hello). Invariants `DifferentIsConflict` (other bytes are never a duplicate) and `RetryIsDuplicate`. Each rule off fails: `wide` (the 64-bit hash, `MC_identity_narrow`), `keep` (a rewrite carries the identity, `MC_identity_renamed`), `whole` (a batch whose own identity is 0 is kept whole, `MC_identity_zero`); 36 states. The code: `proto::props::two_batches_of_one_crc_are_two_identities` (failed first: two batches of one forged CRC had one identity), the record's 64-bit tag, and format 2's refused (`record::tests`, Kani `record::proofs`). An ack names the identity folded to 32 bits (`ack_crc`): the node decides at 64 (`Store::reserve`), and the ack's word only tells acks apart, so acks stay 10 bytes and no peer protocol changes. `features/formats.feature`: other bytes under a batch's id with its CRC are a conflict, before and after a restart, and the batch again a retry. The nodes' own records (a position, a delete's floor, an audit record) are batches of format 4 like any other; a batch of an earlier format is refused, so `legacy` is about the tags of old segments alone | `crates/models/src/identity.rs`, `proto::props`, `record::tests`, `record::proofs`, `features/formats.feature` |
| The nodes' dedup seed: each node hashes dedup ids by a secret of its own, drawn at its start and held in memory alone; a replica and a repair record a batch's ids by their own digests of its keys, and a start rebuilds the window from the log by the new secret; no producer crafts two ids of one digest | `leader0-models` (`Seed`), proptest, acceptance | Two nodes of two secrets, the honest id `K` sent twice and two ids `X`, `Y` crafted to collide under the public seed, a crash and a restart (a new secret). Invariants `NoWrongDrop` (no event dropped as a duplicate of an id never stored) and `OnceStored` (a retry within the window is stored once through a crash, a restart and a failover). Each rule off fails: `secret` (the stream's name as the seed, `MC_seed_public`), `local` (a replica records its own digests of the keys, not the origin's, `MC_seed_origin_digests`), `rebuild` (a start rebuilds the window by its new secret, `MC_seed_no_rebuild`); 60 states. One seed on every node is no rule: no digest leaves its node. The code: leader0-export's `seed::props_seed::two_nodes_hash_the_same_id_differently` and `a_secret_is_fixed_only_before_it_is_drawn` (the test hook, `fix_secret`; both failed first: no secret), the SDKs send ids as they are (`props_dedup_id`, failed first; Go's `DedupKey`), and what a process indexes ids by in its memory alone (a consumer's window, the batches in flight, the archive's and an export's ids, a door's record names) is seeded by a secret of the process (`proto::id_digest`). `features/dedup.feature`: a retry met through a failover to a node of another secret and a restart of every node. Not verified: below | `crates/models/src/seed.rs`, `seed::props_seed` (leader0-export), `props_dedup_id` (`clients/rust`), `features/dedup.feature` |
| What a node acknowledges reads, and a read claims only what it read (finding 12): a client's compressed batch whose block does not decompress to its length is refused before it is acknowledged (`Batch::readable`; parsing does not decompress); a read by event time (`Store::read`) whose stream's index, or a batch's events, do not read is an error, not a partial list with the whole coverage | proptest, unit, acceptance | `readable` against `visit_events` and `try_events` over damaged blocks (any byte flipped, a block of a shorter buffer) and the good one; at the node, a client's damaged batch refused and nothing stored, a good one taken; at the store, an absorbed segment's index cut to nothing fails the read; `features/storage.feature`. Not verified: the compacted stream's replay (`Store::lsns`) and a cursor read's walk still log an index that does not read and go on with what they have (deferred: neither claims a coverage) | `proto::props::visit_events_refuses_damaged_compressed_blocks`, `props_tokens::a_client_s_compressed_batch_that_does_not_decompress_is_refused`, `store::props_tail::a_read_whose_index_does_not_read_is_an_error` |
| Pooled zstd contexts (audit §1.1): a PCZ7 batch's block and an archive chunk compressed and read with the thread's contexts (`proto::zstd_compress`, `zstd_decompress`) instead of a fresh one each call | proptest | A context reused across calls must leave nothing of one call in the next: each frame is byte for byte a fresh one-shot context's at `ZSTD_LEVEL`, and each side reads the other's, so batches and chunks written before pooling read after it and the other way; a capacity short of a frame's content is refused. Not verified: memory a context holds between calls (a few MiB a thread, no bound tested) | `proto::props::pooled_zstd_is_one_shot_zstd_both_ways` |
| The node's own object stores (`crates/object`: a directory, memory, and S3, whose row is below): every store answers a PUT (create-only too), a GET, a range, a delete and a list as a map of names does, a crashed PUT's staging file never an object; names are the `object_store` library's, byte for byte (a frozen table of them, `names.tsv`); a PUT is answered once every directory on its path is on disk, one another PUT made too; a GET, a list and "already there" sync the directory of what they found first (a ranged GET reads what one of those answered for, and syncs nothing); a directory whose fsync failed is refused, reads included, until a restart, by every store of the process and by every path to it, its fsync and the note of its failure one step; a PUT holds its directory from before its name is there, so no read answers for a name it may take back; a create-only name whose directory's fsync failed is taken back (a directory that could not be opened takes nothing back and is tried again). The model `FileStore` (`crates/models/src/file_store.rs`, 279 states, a second store's read among them) holds `AnsweredIsStored`, and each of its rules off fails it (`settle`, `refuse`, `locked`, `take_back`, `hold`, `keep`, `process`, `again`; the last also `NothingPlacedInRefused`) | proptest model-based, property tests, unit | The tier, archive and export are tested on a directory and in memory for what they do on S3, and a node drops its batches on a PUT's answer | `object::model::every_store_answers_as_the_reference` and `a_name_is_what_the_library_made_of_the_same_words` (64 cases each), `file::model_create` (of eight create-only PUTs of one name at once, one is stored and the rest told the name is taken; passes as written, fails if a create renames rather than links), `file::model_durable`, each failed first but the last: a directory that became a file fails every call under it; a directory found there is synced once before an answer; one whose sync failed is refused until a restart; one above the store that cannot be synced is passed over; a list answers before it has walked everything; one level is read alone; a PUT syncs its file, then its directory, and fails if either does. Not verified: a power loss on a real disk; what a filesystem keeps of a name after its directory's fsync failed and the process restarted, where the name was not taken back; an entry above an object's directory removed and made again by another process; no acceptance scenario fails a directory's fsync (nothing outside the store can make one fail); concurrent PUTs of one name from two processes beyond what `link` and `rename` promise; a delete is not synced, so a deleted object can be back after a power loss; a failed sync of a directory above the store refuses every store under it; a name ending in `/` differs between stores; what is held of syncs is never dropped; a create-only PUT onto a directory answers "already there"; S3, in its row below. |
| The object stores' HTTP client (`crates/object/src/http.rs`, every request of the S3 store and of its sources of keys): a response read whole or refused, a request that cannot be turned into two, an answer there before its request was sent never a success, a failure that says whether anything was sent | proptest (`http::props`: split and cut at any byte, any bytes, any header value) and tests over TCP, TLS and a proxy; Kani (`http::proofs`: the status line, a header line, a chunk's size line, to 14, 6 and 18 bytes); fuzz (`s3_response`) | bytes from the network are anyone's. Not verified: a whole head beyond those bytes (the proptests and the fuzz target); a proxy or TLS stack that misbehaves beyond the cases tested | `crates/object/src/http.rs`, `crates/object/src/http/props.rs` |
| The S3 store (`crates/object/src/s3.rs`, the nodes' archive and export): an answer is never wrong whatever the store loses or refuses, a conditional PUT is sent again only when nothing was done, a list that cannot be trusted is an error; keys are static, or a web identity's, a container's or the instance's (IMDSv2, v1 only if asked), renewed within five minutes of their end by one request at a time while the others sign with the keys held, kept through a failed renewal while a minute is left, never sent past that, the source paused a second after a failure (by the monotonic clock) (doubled up to a minute), a container's token sent in plain HTTP only to the machine itself or its agent's address, an option's endpoint of the container taken over the environment's, and named in no error | model `S3Put` (`s3_put`: a create-only PUT against another writer's, a busy answer after the object was stored and a read back that fails among the faults, six rules, each with a config that breaks without it); proptest against the `object_store` library's store on the same scripted server while the library was a dependency (before the switch), and under faults against the memory store (`s3::model`), which checks every request's signature; AWS's SigV4 vectors; the keys' renewal step by step against a reference, and each source's answer read whole or refused when cut or short of a field (`creds::props`); each source end to end on a server of the test's (`s3::model::keys_*`, each failed first); dates against `chrono`; Kani (`s3::proofs`: the retry rule, a `Content-Range`); fuzz (`s3_document`) | a real S3 in CI (MinIO, HTTP and TLS, and moto were run by hand, before the switch); a first attempt of an overwrite or a delete that lands after a later writer's; a store that answers 503 `SlowDown` or 429 after a partial write (some older MinIO releases; one after a whole write is read back, `read_back`); a store that ignores `If-None-Match` on a PUT, where create-only overwrites, as under the library; a PUT over an `ETag` is tested and follows the create-only retry rule, but is not modelled; the Kani proof pins the retry rule, not what a store does; the sources of keys against AWS's own services (STS, ECS, EKS, IMDS: not run), and no protocol model of the keys' cache: one request at a time renews, under its own lock, and the keys held are read and changed under another never held across a request (`s3::model::a_renewal_under_way_holds_up_no_request_with_good_keys`); its steps are checked against a reference with the pauses (`creds::props`) |
| Cold reads coalesced, and the object store's two lanes (audit §7.1): concurrent reads of one chunk in one lane make one ranged GET (`obj::Inflight`, `Uploader::get_cold`: keyed by the lane too, so a cursor's read never waits in the export's); a cursor's cold reads take `obj::FOREGROUND`'s room, every other call (a pass, compaction, the archive, the export) `obj::BACKGROUND`'s, the wait for room within the call's deadline (`obj::bounded`) | proptest (model-based), unit | `obj::model_inflight`: callers ask for keys, fetches answer with a value or an error, callers are woken or give up, in any order, against a reference: a key has one fetch while a caller waits for it and none otherwise, the fetches made are the reference's, a caller woken has its own fetch's answer (an error alike) or none yet, a fetch every caller gave up on is dropped. Each of its rules turned off fails it (the drop when all give up, the end of a fetch once its answer is taken). At the uploader, two cursors' cold reads of one chunk make one GET and both get it, and they go while every background permit is held, a pass and an export's read of the same chunk waiting meanwhile; a call that finds no room fails at its deadline (`obj::props::a_call_that_finds_no_room_fails_at_its_deadline`). Not verified: the lanes' sizes (64 and 32, fixed: no bench of an S3 store); sequential readahead is not built: no cold-replay bench exists to show it gains | `obj::model_inflight`, `obj::props`, `tier::props_tier::cold_reads_of_one_chunk_make_one_get_and_go_while_background_calls_wait` |
| RPC frame reader | proptest, libFuzzer | Any byte stream, cut into any reads | `rpc::props`, `fuzz` (`frame`) |
| A frame's room in the budget before its body (finding 3): a node's and a gateway's connections read a frame's length, take room for it in the shared budget (`Meter`, `inflight_bytes`), then read its body within `deadline(BODY_WAIT, len)`; a body past a read's 64 KiB holds half the budget's room too while it is on its way | model tests at the code, acceptance | A frame waits for room before a byte of its body is reserved (its connection's buffer stays at a read's size); a body that trickles past its deadline fails the read and frees its room; stalled bodies hold half the budget at most and a small frame finds room in the rest; `features/memory.feature` (`@stress`): 200 connections that said hello each 15 MiB into a 16 MiB frame, the node in 256 MiB, peaks at 55 MiB and answers (main's node does not take the connections). Not verified: fairness between tenants inside the budget (one tenant's stalled bodies hold half of it for a deadline; per-tenant shares are not built: accepted risk) | `rpc::props::model_admitted_*` |
| A relayed feed within its client's room (docs/MEMORY.md, the relayed feed's row): a node that carries a feed of a stream it does not hold reads each frame of it off its link to the stream's node only once the frame has room in the client connection's `CONN_OUT_BYTES` (`RpcClient::feed_admitted`), and the feeds of one client connection share one link to a node (`relay_link`), which gives them one connection's room there, not one each | model tests at the code, acceptance | An admitted feed holds no more than its meter however far its reader lags, and every frame comes whole and in order, giving its room back; a client connection's feeds through a node take one link, held by its feeds, gone with them. Before: 256 feeds of one connection that read nothing killed the stream's node at 384 MiB, and with a link of their own, without the meter, the relaying node (`features/memory.feature`, failed first). Not verified: a feed of several streams (`relay_many`) still dials a pipe a feed, a connection's room each at the members' nodes (docs/MEMORY.md); a relayed feed this node ends for a refused key goes on at its node until its client's connection closes (`Limitation:` at `relay_link`) | `rpc::props::model_an_admitted_feed_holds_no_more_than_its_meter`, `node::props_relay::model_a_client_connection_s_relayed_feeds_share_one_link_to_a_node`, `features/memory.feature` (`@memory @cluster`) |
| Three real nodes and a client under network faults, crashes and restarts from a two-layer disk: appends with retries, tenants created on the control plane, repair, what every node serves after it; a seed replays | Deterministic simulation (turmoil, its `unstable-fs`), `leader0_acceptance::history::check` | The bugs between nodes are interleavings of messages, timeouts and crashes; one seed fixes them all, so a failure replays | `private:tenant-suite/tests/sim.rs`, `crates/storage/tests/sim_disk.rs` (below) |
| The real threads of the WAL's hand-off (callers, the gate, the WAL thread's groups, rolls and retention) and of the storage tail cache (the appender's publish, readers, a clear) | shuttle (random and PCT schedules) | The code `WalGate` and the log's publish order abstract: N appenders pipelining, retention and a reader on the real log; a thousand schedules a scheduler on a PR, twenty thousand nightly | `wal::model_shuttle`, `log::model_shuttle` |
| The segment log's read APIs through appends, rolls, retention, lost index files and reopens | proptest, model-based | The code against a list of records, after every step | `model` in `crates/storage/tests/log.rs` |
| A sealed segment with no record never made, and an older build's dropped: an empty active segment smaller than `segment_size` (a restart with a larger one) grows in place for a group it cannot hold rather than roll (`Log::grow_empty`); the open drops an empty sealed segment, the manifest first and its file then, and sweeps a segment file the manifest does not list below its next id. Not in `leader0-models`: the growth has no step a crash can split that matters (the scan reads a longer file's zeros as its end), and the open's drop is retention's order (manifest, then the file, `begin_drop`/`DropFiles::finish`) | proptest, unit, acceptance | 1 to 40 records of 1 to 2 KiB after a restart with larger segments, the active segment sealed or not: no empty segment in the manifest, the readers' segments, `stats` or on disk, each record found at its segment's base, none retired by age; an older build's empty sealed segment after 0 to 2 records and before 1 to 3, its file left by a crash or not; the store's reads of a writer's 40 batches after it, absorbed; `features/oversize.feature` across two restarts | `log::props_empty_segment::{an_empty_active_segment_grows_for_a_group_it_cannot_hold, an_open_drops_an_older_build_s_empty_sealed_segment}`, `store::tests::an_empty_sealed_segment_hides_none_of_the_batches_after_it` |
| The store's identity and frontier rules | proptest, model-based | | `store::model` |
| Dormant streams: eviction, wakes, checkpoints racing changes, crashes and the restart from a checkpoint | `leader0-models` | Interleavings of a checkpoint taken under the lock and written without it, evictions, changes and power losses | `Dormant` (`crates/models/src/store.rs`) |
| Dormant streams at the code: every query of a store that puts its streams out of RAM, fails checkpoints and reads, and crashes, against one that keeps them | proptest, model-based | A twin store is the reference: what RAM held is what must come back | `store::model_dormant` |
| Retired writer logs: a log that holds nothing leaves RAM for a record of its own, through checkpoints racing appends, failed writes, crashes and a stream given up | `leader0-models`, proptest | Interleavings of a checkpoint collected under the lock and written without it; at the code, the twin store above | `Retire` (`crates/models/src/store.rs`), `store::model_dormant` |
| Summaries and the checkpoint on disk | proptest | Round trips, every damage refused, any bytes, a number in one LEB128 form only, a commit read back after a reopen | `summary::props` |
| Repair following a peer's log (`Control::Inventory`) through peer crashes that lose an unsynced tail and reuse its LSNs, follower crashes and lost disks, and the list of nodes changing under it | `leader0-models`, proptest | A cursor into another node's log is only as good as that log's history, and as the lists it was reached under | `Inventory` (`crates/models/src/mesh_a.rs`), `store::props_rejoin`, `props_move`, `store::props_inventory` (a page: a run of records from the cursor, at most so many records and logs) |
| The WAL: group commit, ack order, a failed fsync | proptest, model-based | Grouping and the fsync rule at the code | `wal::model` |
| A failed write of the node's database (`streams.redb`: the checkpoint, the owned streams' copies, the placement, `REMOTE`, the compacted streams' snapshots) is fatal, as the log's fsync is | unit | A commit whose fsync fails (a redb backend that fails `sync_data`, the real commit path) sets the log's fatal flag: the node acknowledges nothing after and its `until_fault` exits 70 (`node::props_restart::a_failed_commit_of_the_streams_database_fences_the_node`, failed first: the checkpoint failed and the node went on). (The scenario of the shim failing only `streams.redb`'s fsyncs went with the old engine's database: a cell has none, and `features/single-node.feature` holds its log's fsync.) Nothing trusts a checkpoint whose commit failed: every caller of `checkpoint` returns before it drops a segment, trims or evicts, and `end_checkpoint` marks its streams changed again. Not modelled in `leader0-models` (no step of a protocol changes: a fault ends the node as the log's does). The control plane's `state.redb` is not fenced: its failed commit is the raft library's storage error, which stops this node's part of the control plane for good (the core is opened once, at `Node::listen`, and kept in a `OnceLock`: nothing opens it again in the process, so nothing retries after the failed fsync) while the node serves its streams on; `leader0_control_stopped` is 1 and `/health` answers 503 (`node::tests::props_control_stopped`, failed first: no such gauge; `features/control.feature`: the shim fails node 2's `state.redb` fsyncs, its part stops, it says so and serves on, and a restart takes its part again) | `node::props_restart` |
| A tenant's appends at a node's log (`Fair`, byte-fair turns of `QUANTUM`): a tenant with more queued than a group holds waits for its own backlog, and the tenant beside it does not | proptest model-based, unit | `wal::model_fair`: every item out once, a tenant's in its order, groups that fit and are full, two tenants with a backlog within a quantum and a batch of each other; `wal::model::a_tenant_s_batch_is_not_logged_behind_another_tenant_s_backlog` (and `_and_a_step`) at the writer. The scenario that measured it on a node (`single-node.feature`, `@fair`, `@disk`) went with the old engine's suite: a cell has no fair group filling yet (docs/ARCHITECTURE.md, Not built yet). Not verified: the path between nodes. A node passes an append on to the stream's nodes over its one connection to each, first come first served, and a client hedges an append to another node after 25 ms; on three nodes, with hedging off and the turns on, the small writer waited 0.58 to 0.81 of the many's (1.0 to 2.2 with them off), and with hedging on the turns made no difference that could be measured. Tenant-fair turns between nodes are product work, to be modelled first | `wal::model_fair`, `wal::model` (`crates/node`) |
| The WAL's write-caching gate: callers write under the log's lock, a roll or retention diverts them to the WAL thread | `leader0-models` | Its bugs are interleavings of worker threads and the WAL thread over two locks and a queue | `WalGate` (`crates/models/src/wal.rs`) |
| The segment cleaner: each stream's own retention under the node cap, through slow batches and restarts | proptest | After every pass: the log within the cap, every log the newest suffix of what was written to it (no hole, once, byte for byte), a stream within its own retention (and within one batch of it unless the cap cut it) | `node::props_cleaner` |
| Stream classes: which config a stream has; the cleaner's properties with the streams' retention from classes | proptest | The lookup against the rule spelled out (own entry, else the longest class prefix); the cleaner's invariants do not depend on how a stream got its retention | leader0-export's `config::props_classes`, `node::props_classes`, `node::props_cleaner` (`classes`) |
| A tenant's class as an append reads it, without a copy or a key: after every CreateTenant, SetClass and DeleteTenant | proptest | Against the keyed lookup it replaced (the control plane's state, the audit stream plain), on the append's path and the keyed one; and that the append's allocates nothing | `node::tests::props_class` |
| A stream's own retention: what a trim forgets by age and by bytes, of batches in RAM, absorbed, out of RAM and copied forward, and that a trim with nothing to forget reads no index | proptest, model-based | A read asks for a trim before it is served: it must be exact, and free when nothing is due | `store::model_trim` |
| The cleaner's copy against a batch forgotten meanwhile by another task (a read's trim, a delete) | `leader0-models` | An interleaving across the await of the copy's write | `Cleaner` (`crates/models/src/store.rs`) |
| A writer log's floor across a node-cap drop, its stream in RAM or not, its copies (an earlier pass's, a retention gone since), batches that landed late, a retry or repair after, and what a cursor reads | `leader0-models`, proptest model-based | An interleaving of the pass's steps with an eviction; at the code, every writer goes through `reserve`, against a reference of what is held and forgotten | `LogFloor` (`crates/models/src/store.rs`), `store::model_floor` |
| How much a node told to bound its copies writes again: no more than it takes in, and a cap's worth; and, with copies in segments of their own and the freest dropped (not built), no more than it takes in with nothing cut | `leader0-models` | A cap of 8 events in segments of 2 with a stream retaining 7 (9 segments taken in; 14 for the freest), and a cap of 24 with a stream retaining 6 (16 segments), any mix of new events, one restart | `CopyBound` (`crates/models/src/store.rs`) |
| A tenant's append rate across the cluster: one counter between faults, whichever gateway or node an append comes through; a rate that changes keeps what was counted | `leader0-models-private` (`TenantRate`), proptest, cluster tests | 3 nodes, appends at any node with either of two rates, 3 crashes or restarts. A switch per rule (`forward`, `shared_order`, `keep_on_rate`), each off fails `OneCounter`; `MC_rate_partition` fails it too, and is the stated tolerance (a node up but slow to answer is passed over and a second counts). The rate itself is one `Limiter`'s (`leader0_wire::serve::model_limiter`); at the code, two gateways and two nodes held to one rate with a node down | `private:crates/models-private/src/rate.rs`, `leader0_wire::serve::model_limiter`, `props_gateway` in `private:tenant-suite/tests/gateway_frames.rs` |
| Owned streams (B1/B2), modelled before they are built: dense sequence numbers from one owner, a takeover from a majority that fences the one it supersedes, a delete during a takeover | `leader0-models` (`OwnedStreams`) | 3 nodes, 3 owners giving out 2 sequence numbers (a delete: 1), and 4 owners giving out 1 (nightly: Figure 8's bound). A switch per rule (`fence`, `majority_tail`, `stamp_epoch`, `truncate_losers`, `delete_refuses`), each off fails `NoLostAck` or `DeletedStaysDeleted`. Same-epoch resume (the design notes decision 3, O2): a second owner of epoch 1 rebuilt from a majority's copies with no promise, its rules `identity_conflict` (batch identity) and `expect_seq` (`Leader0-Expect-Seq`). With no takeover after it (1 owner and the resumer, 2 sequence numbers) it holds, and fails `NoLostAck` with `identity_conflict` off; `expect_seq` off still holds (it orders a client's retries, which `NoLostAck` does not see). With a takeover after it (`MC_owned_resume`, 2 owners and the resumer, 1 sequence number) it fails `NoLostAck` with every rule: an unacknowledged entry of the first owner on one node and the resumer's acknowledged entry on two rank alike (the log of epoch 1, length 1), and the next owner can keep the first. Kept as the counterexample. Decided (O2): a miss never resumes; it answers 409 `reclaim` and the client claims at a new epoch (`reclaim`: the second gateway promises as an owner of a new epoch), and `MC_owned_reclaim` holds at the counterexample's bound. The gateway (F1-5, `gateway`): each claim's client is served by the gateway's owners, and `FencedStaysFenced` (nothing acknowledged to a client after a newer claim owns the stream) holds with the rule `epoch_key` (owners keyed by (stream, epoch): 3 claims, 2 sequence numbers, `MC_owned_gateway`) and fails with it off (keyed by the stream, the newest claim's owner acknowledges a client it superseded: `MC_owned_gateway_stream_key`, 2 claims, 1 number). Retention (F1-2, `retention`): `Trim(n)` takes a node's oldest entry, held as retention's; an owner hands a node behind only what some node still holds, or its own entries. `CatchUp` (an owner no newer owner fenced can bring every node to its length, a safety stand-in for the takeover finishing) holds with the rule `skip_trimmed` (the node told where the source's retention left the log takes what lies below as held: 3 owners, 2 sequence numbers, `MC_owned_retention`, with `NoLostAck`) and fails with it off (`MC_owned_retention_no_skip`, 2 owners, 1 number: the entry at A and B, C down, both trim, the next owner can bring C up from nowhere). Restarts (`restarts`): `Restart(n)` forgets a gap the node's catch-up took as gone unless it went to disk with the log before anything saw it (`gone_durable`); with the rule it holds (3 owners, 1 number, `MC_owned_retention_restart`), and without it `NoLostAck` fails along CI's trace, whether the gap never goes to disk (`MC_owned_retention_gone_forgotten`: the restarted node's copy of owner 2's log, length 0, outranks owner 1's of length 1) or goes in a step after it was seen (`MC_owned_retention_gone_unpersisted`, `Persist(n)`: what a takeover's promise read meanwhile). A catch-up's source is a node not deleted, and a skip past its trim goes to the run's end at most, as `Owner::sync` does (`owned::model_owned` walks the code against it); `CatchUp` is asked only while no node is deleted (a delete under way can leave an owner an entry only the deleted node held; the delete then refuses it everywhere). Found by it: with a delete and retention, `NoLostAck` failed (`MC_owned_retention_delete_unheld_rank`, 3 owners, 2 numbers, nightly): a node takes a newer owner's runs before it holds their inherited prefix (`Owner::sync`'s first request), its catch-up's source goes (deleted there; a crash or a partition does the same), and its copy, ranked by the newer epoch and holding less, outranked an older copy holding an acknowledged entry at the next takeover (reproduced on real nodes: `a_copy_that_took_a_newer_log_without_its_prefix_never_outranks_an_acknowledged_entry`, `crates/cluster/tests/owned.rs`, which failed first). Rule `rank_held`: a copy ranks by the epoch of the last run that starts at or below what it holds, then by what it holds (the SDKs' `best`, Rust and Go; the node's promise hands its runs cut there, so an owner of an older release ranks it the same). `split_adopt` makes a node take an owner's runs apart from the entries it fills one at a time (`AdoptRuns`, `Fill`), so a lost source is a fill never taken: with the rule `MC_owned_split` (3 owners, 1 number) and `MC_owned_split_large` (2 numbers, 39.1M states, nightly) hold, and without it `MC_owned_split_unheld_rank` fails `NoLostAck`; `MC_owned_retention_delete` holds at 1 number (2 with the rule on are beyond a runner's memory). Split adopt with what else changes a fill, 3 owners and 1 number unless said: a delete (`MC_owned_split_delete`, 17.3M states; a deleted copy takes no fill and is no source), retention (`MC_owned_split_retention`, 2.9M; a fill past a source's trim; 2 numbers nightly, `MC_owned_split_retention_large`, 180.6M), each with `rank_held` off failing `NoLostAck`; restarts (`MC_owned_split_restart`, 3.0M; a fill's gap, failing `NoLostAck` with `gone_durable` off) and checkpoints (2 owners, 2 numbers, `MC_owned_split_checkpoint`, 18.8M; failing `CheckpointKept` with `ckpt_held` off). Not checked: split adopt with a delete at 2 numbers (beyond memory). A node's look at its fence, its store of the batch and its answer as steps of their own (`split_store`: `Take`, `Store`, `Answer` in place of `Fill`): with `answer_fenced` (a node promised to a newer owner since `Take` says nothing of the batch, and the owner's outcome is unknown) `MC_owned_split_store` holds (2 owners, 1 number; nightly 3 owners, `MC_owned_split_store_large`, and 2 numbers, `MC_owned_split_store_two`), and without it `NoLostAck` fails (`MC_owned_split_store_unfenced`); at the node, `model_dropped::a_batch_stored_after_a_newer_promise_is_not_said_held` and `model_owned_crash::an_owner_superseded_before_its_answer_is_told_nothing_held` (each failed first). `split_store` splits a fill alone: a request with no batch still looks, takes the log and answers in one step of the model, and the second of those tests is what holds its answer to the rule. `rank_held` does not replace `gone_durable`: `gone_forgotten`'s config still fails with it on. The code is built (the node's side in `leader0-node`, `owned`; the owner in `crates/cluster/src/owner.rs`) and held to the model by the rows below. What an owner's client is told (`told`, found by the Jepsen suite, jepsen/README.md `owned`): `Refuse(o)` tells the client of an owner's last entry, not known acknowledged, that it was refused, and `RefusedNotAcked` (no entry told refused is ever acknowledged) holds with the rule `refuse_unheld` (refused only when none holds it, each node having refused it or been sent nothing, down: the wire client's `NotSent`, a dial that failed before any byte of the request was written, or a node that left the list; the model's `Refuse(o)` takes no copy holding the entry and one refusing: 3 owners, 1 number, `MC_owned_told`, 866k states; 2 numbers nightly, `MC_owned_told_large`) and fails with it off, as the SDKs were (one node refusing while fewer than a majority took it was a refusal: `MC_owned_told_one_refusal`, 2 owners, 1 number: owner 1's entry on node A, owner 2 promised by A and B, owner 1 told refused, owner 2 acknowledges A's copy). Since an earlier change the owner runs on a node and its `not_taken` (`crates/cluster/src/owner/decide.rs`) is the rule, held to it with a node down by `owner::props_serve::an_append_refused_by_the_nodes_up_is_refused` (owned.feature's fenced and deleted owners: the down node counts with the refusals). Not verified at the code since an earlier change: one node took it and the others refused is unknown, not refused (the SDKs' tests of it went with their owner); the model holds the rule. Not modelled: a node's error as more than one that takes no adopt, and `Malformed`; `run_told` has no delete, so a `Deleted` refusal is unchecked here (a delete held at a majority puts its floor in every later takeover's quorum). Not verified here: `match_seq_num`, and repair beyond an owner's own log Reads (F1-1): a reader of any node, `ReadsOnlyLog` (only acknowledged entries, each at its number); with `reads_committed` (a node serves its runs log only as far as an owner told it was acknowledged) it holds at 3 owners and 2 sequence numbers (`MC_owned_reads`), and with reads following the runs log alone it fails (`MC_owned_reads_log_only`, O8). Not verified by the model: the order a node logged its batches in (its read is a function of the node's copy alone). The code's is `store::model_ends`: batches of three logs logged in any order, their ends raised and lowered, inside a batch too, ranges gone, absorbs and the stream out of RAM; a cursor's reads and a live feed's wakes, each until told there is no more, give every batch below its log's end that follows on from the ones before it, in order, and none past the end (failed first). The code is built (the node's side in `leader0-node`, `owned`; the owner in `crates/cluster/src/owner.rs`) and held to the model by the rows below. An idle owner (`idle`): `Quiet` stops every step but the newest owner's catch-up, and a node's `Adopt` not taken before it is the fault (an append request that failed at the node, the node down, a tell lost); `IdleReadsEverywhere` (with no step left, every node the owner may write to reads what it knows acknowledged) holds with `catch_up_idle` (`Owner::tell` brings a node behind up, and tells it the mark, in the background until it holds them: `MC_owned_idle`, 3 owners, 2 numbers, 39.2M states) and fails without it (the owner as it was, `MC_owned_idle_no_catch_up`: CI's `model_fork`, run 47320982289). The code: `model_owner::a_node_down_for_an_idle_owner_s_append_comes_to_read_it` (failed first), `features/owned.feature` (a node down for an owner's append reads it once it is back, failed first). Limit: the model's catch-up is unbounded, while the code's stops after `TELL_TRIES` rounds (about half a minute): a node back after a longer idle reads short until the owner's next request (not verified: a bound the model does not take). A superseded tell stops at its next batch, and the owner's drop stops them all (`model_owner::one_catch_up_at_most_runs_under_a_stream_of_appends`, failed first: 30 catch-ups of one node at once, review of an earlier change). Not verified here: `match_seq_num`, and repair beyond an owner's own log. Not modelled: a takeover above a delete's floor (a new stream of the name), where a node that missed the delete hands the deleted log first and the owner takes the others' after it (`Owner::takeover`'s floor): the model's delete is terminal. The code's case: a node that took that log, carrying its checkpoint but not its mark, stored a copy `decode` refused, and the takeover lost its majority (`model_owner::a_takeover_after_a_delete_a_node_missed_finds_its_quorum`, failed first); `Copy::accept` carries the mark through a checkpoint it carries (`props_owned::a_copy_that_takes_a_newer_log_reads_back`, failed first) | `crates/models/src/owned.rs` |
| An owner claims past a fence above its clock: a claim is refused below a node's fence (`Refused::Fenced(f)`), and an owner whose clock ran ahead fenced the nodes past what the next owner's clock reads, so every claim of the next owner was refused until its clock caught up | `leader0-models` (`OwnedClockAhead`, liveness), SDK tests of rule R19 in every client, acceptance | Three nodes, an owner of epoch 2 that fenced any of them, a claimant of epoch 1 that claims at each node and owns on a majority; the claim again (`past_fence`) at `max(clock, f + 1)`. `OwnerResumes` (`<>[]owns`, weak fairness of the claims and the re-claim); `PromiseAboveFence` (a node promises only a claim at or above its fence: the node's refusal stays the fence, so the safety of a takeover is `OwnedStreams`', which holds for any owner epochs). `MC_owned_clock_ahead` holds (235 states), `MC_owned_clock_ahead_own_clock` (the rule off) fails `OwnerResumes`. The code claims again once; the model lets it while it is refused. The re-claim is for any fence (a node refuses a claim at or below its fence, so a refusal always names one at or above the epoch claimed): an owner that claimed at the same moment is superseded by the later claim, as by any takeover. Not verified: two claimants that both claim again on every fence (they take turns, once each per refusal; an application re-claims on `Reclaim`, not on being superseded); a delete's floor (`Refused::Deleted`) above the clock, which no re-claim reaches | `crates/models/src/owned.rs` (`OwnedClockAhead`), `clients/rust/src/owned.rs` (`own`) |
| An owned stream's owner on a node (complexity audit S5): an SDK asks any node (`Kind::Owner`), that node runs the owner (`leader0_cluster::owner`), the node dies or restarts and forgets its owners, a request or its answer is lost, and the client sends again to that node or another | `leader0-models` (`OwnerRpc`), proptest, Kani, acceptance | 2 coordinating nodes, a client's 2 events, a rival claimant, a log of 3, 3 claims (94k states). The owned protocol under the coordinator is `OwnedStreams` above, run by the same code (moved from the SDKs): its configs hold of an owner on a node. Here the stream is one log, a fence and an acknowledged prefix, as `Forks` takes it. Invariants `NoLostAck`, `OnceOnly` (an event acknowledged at one number at most), `OkIsAcked`, `RefusedNotAcked`, `FencedStaysFenced`. A switch per rule, each off fails: `fence` (`NoLostAck`), `epoch_key` (`FencedStaysFenced`), `no_resume` (a node holding no owner of the request's epoch answers `reclaim` or `fenced`, never rebuilds it: `NoLostAck`), `expect_seq` (`OnceOnly`), `ok_after_majority` (`OkIsAcked`), `unknown_not_refused` (`RefusedNotAcked`), `claim_holds` (`OkIsAcked`). A fork's copier on a node is `Forks`' `Start(c)` (a retry after the copier died, the old one in flight). The frame: `props_owner` (a head reads back, the tail byte for byte, a head cut short is refused) and the Kani proof `an_owner_head_lies_inside_its_frame`. At the code: the cluster's `model_owner` and `model_fork` walks (`crates/cluster/tests/owned.rs`) drive the moved owner through the SDK's calls; acceptance: the node running an owner killed mid-append, mid-takeover and mid-fork, and a 5 MiB event | `OwnerRpc` (`crates/models/src/owner_rpc.rs`); `proto::props_owner`; `owned.feature` |
| An owned stream while the list of nodes changes (found by the Jepsen suite, `owned` under `membership`, run 48233758237: `own/0`'s seq 189 to 191, acknowledged and read, were on no node once the list had shrunk and grown, the owners' log going on past them) | `leader0-models` (`OwnedLists`) | Five nodes, the stream on three by the list, states one under which node is which (`canonicalize`); one owner log of 2 entries: `Append(S)`, `CatchUp(n, m)` (`Owner::sync` from the node that answers the fetch, any of the stream's nodes by a stale view: `n` takes `m`'s batch, or holds as gone everything from where it holds the log up to `m`'s next batch, or the log's end with none), `Tell(n)` (a new log: the node counts what it holds afresh), `Repair(n)`, `Trim(n)` (retention: the oldest batch and all below it go, aged, which `AckKept` does not count), `List(on)`, `Release(n)` (`Node::hand_off_stream`: `Control::Lacks` by `Store::has`, which a range held as gone answers, the hand-off, the copy after it, `Store::release`), `Takeover(S)` (a majority of the stream's nodes, the third down, the owner starting at the largest held they say; at any time, the move under way or not), `Settle(n)` (`repair_pass` with every peer followed, then `record_handed_off`: of a stream it holds some of and is new to, a majority's copies of the stream's nodes by each list it went by since it last settled, any two of three answering), lists given only under `gate` (every node but so many settled under the list before, and given up what it left). `AckKept` (an acknowledged entry retention did not age is stored on some node), `HeldStored` (what a node says it holds of the log it stores or holds as gone) and `OwnerKeeps` (a takeover starts past every acknowledged entry retention did not age, and once the move is over past every acknowledged entry: an owner never numbers over one) hold with every rule (`MC_owned_lists`, every node settled before a list, 1.9M states; one node down and unsettled nightly, `MC_owned_lists_one_down`, the log's length 1, 51M states, 29 min: length 2 runs past 2 h). `cargo test` runs it at length 1 with each failing config but the ungated one (`owned::tests`, for the mutants). Each off fails: `release_forgets` off, as built (a node that gave the stream up kept its copy and held cache: back on a list it said it held the log, was taken as the best copy and as a source), `HeldStored` (`MC_owned_lists_claims_kept`); `source_says` off, as built (a node answered an owner's fetch at a number it neither held nor held as gone with the batches past it, which `Owner::sync` takes for the source's retention: the node caught up held the hole as gone and had it for a hand-off, and the last holder gave the entry up), `AckKept` (`MC_owned_lists_silent_gap`); `whole_range` off (an earlier change's first version: the fetch's number alone checked; a node holding 0 as gone by its retention and nothing at 1 answers a fetch at 0 with none, and the node caught up holds 1 as gone), `AckKept` (`MC_owned_lists_point_gone`); `handoff_copy` off, as built (a node that got the stream by hand-off alone had no copy and said it held none; with the node the list kept down, a takeover of two such nodes started at 0), `OwnerKeeps` (`MC_owned_lists_handoff_untold`); `handoff_gone` off (the copy without how far the giver holds the log: a batch the giver's retention took leaves the node handed to holding the log only to there, below entries acknowledged), `OwnerKeeps` (`MC_owned_lists_handoff_no_gone`); `gained_refuses` off, as built (the list moved the stream to nodes that held none of it yet, and a takeover of two of them, the node the list kept down, started at 0), `OwnerKeeps` (`MC_owned_lists_gained_promises`); `settle_pulls` off (a node new to the stream that settled says 0 of what repair brought it), `OwnerKeeps` (`MC_owned_lists_settle_without_copies`); ungated, `gate` `None` (a node that settled off the stream's list retires a list it never read, and pulls the next from nodes that never caught up), `OwnerKeeps` (`MC_owned_lists_ungated`); `walk` (`pull_copies`'s guard: the walk of every frontier for the streams the node is new to only while it went by a list other than the one it goes by since it last settled, its `since` not empty; a node on its config's list from the start, or settled since, has none, and no stream is new to it) holds in every config above, and with its condition off (no walk at all) fails `OwnerKeeps` as a settle without copies (`MC_owned_lists_never_walks`); a node keeps every list since it last settled, as the code does, though with `gate` the one before alone is enough (kept that way, `MC_owned_lists_one_down` held: 116,639 states at length 1), so the model has no switch for it; OwnerKeeps counts an aged entry only once the move is over (`tests::an_aged_entry_counts_once_the_move_is_over_and_not_before`: no config's counterexample reaches that arm alone). The code: `LocalNode::released` (the copy keeps its fence alone; the held cache, the mark and the checkpoint's pin go), called by `hand_off_stream` under the lock no list is adopted under, before `Store::release` (a copy that failed to store, or a crash between, leaves the batches it vouches for) (`props_move::a_node_that_gave_an_owned_stream_up_says_it_holds_none_of_it`, failed first; `props_owned::a_copy_given_up_keeps_its_fence_alone_through_a_reopen`); `serve_control`'s `FetchLog` refuses a client's fetch of an owner log unless every number from it up to the first batch answered, or `FetchLog::end` (the end the owner takes as gone to; an owner before it names none, and the node vouches for its log's end alone), is held or held as gone (`Store::past_gone`) (`model_owner::a_fetch_at_a_number_the_node_does_not_hold_is_refused_to_an_owner`, `model_owner::a_fetch_inside_a_gone_range_that_ends_at_a_hole_is_refused_to_an_owner`, each failed first); a peer's fetch (repair's, an older node's without `times`) is answered with what is here, and a client's fetch of an owner log is not passed on (`passes_on`) to another node, whose answer the owner would take for this one's (failed first in the `props_move` test); `hand_off_stream` hands each of the stream's nodes, after the batches and before the release, `LocalNode::handed_copy`: `Control::Own` of the log the node took, at its epoch, with no batch, `gone` how far it holds the log (bounded as `Copy::go` bounds an owner's word) and its mark; a node fenced at a newer owner, or with the stream deleted, keeps its own, and any other refusal fails the hand-off, which the next pass tries again (`props_move::a_takeover_from_the_nodes_a_hand_off_reached_keeps_every_entry`, failed first: the nodes handed to said `[]` to 0, and the takeover started at 0; on real nodes `owned.feature`'s "A takeover after the stream's nodes moved keeps every event, with the node the move kept down", failed first: the new owner read nothing of the 10 events). an earlier change's second half: `PlacementFile::since` (placement format 3; one of format 2, a release before the N-1 one, is refused naming its format, as is an unknown one) keeps the lists since the node last settled, `adopt_list` adds the one it went by and `record_handed_off` clears them (`props_since::a_placement_keeps_the_lists_since_the_node_last_settled`); `Node::owned_control` refuses a promise of a node new to the stream by one of them (`gained`), and answers a peer's look (`Control::Owned`) though the list leaves it out; `repair_pass`, every peer followed, runs `Node::pull_copies` before it counts the list followed: of each owned stream the node holds some of and is new to, the copies of a majority of the stream's nodes by each list (`placed_by`, `props_since::a_list_places_a_stream_on_as_many_of_its_nodes_whatever_their_order`), the best by its last run and held taken as `Own` with `gone` its held bounded by `Copy::go`, and the mark (`ControlResp::Copy`'s new `acked`, left out when 0: `a_copy_says_what_was_acknowledged_only_when_it_is_not_0`) (`props_move::a_takeover_while_the_stream_moves_waits_for_the_new_nodes_and_keeps_every_entry`, failed first: the takeover from the two new nodes started at 0; it also restarts them before they settle, and a placement that kept no lists failed it; on real nodes `owned.feature`'s "A takeover while the stream moves waits for its new nodes, and then keeps every event", failed first: the new owner took the stream over at 0); `leader0-node place` refuses a list while more than one node has not settled or did not answer (`unsettled`, a props test in the CLI), `--force` gives it and says what it can lose (`moves.feature`'s "The operator is refused a new list while two nodes have not settled, and is told what forcing it can lose", failed first: the list was given). Not verified: lists given before the cluster settled (`--force`, or a list from elsewhere): a takeover would have to read a majority of every list not yet retired, and lists retire only once every node has settled (RAMBO's reconfiguration), a change of the client and the wire; not done, `MC_owned_lists_ungated` keeps the counterexample. An entry retention took on every node of a stream while it moves: a node new to the stream holds none of it, knows nothing of it to pull, and a takeover before the move is over may number from 0 again (nothing acknowledged is lost: all of it went; once the move is over the hand-off's copy carries the numbering). Liveness: a node new to a stream refuses a takeover until its first repair pass with every peer followed after the list (a peer of the list that is down holds it up until it is back or a list leaves it out: the model's `Settle` is atomic and asks less), and for good while a majority of the stream's earlier nodes under one of those lists stay unreachable (runbooks/replace-a-node.md). Tests that took a stream over right after a list now let the new nodes settle first (an earlier change's and an earlier change's `props_move` tests). Not modelled: owner epochs and takeovers (`OwnedStreams`), a hand-off to a node that is not one of the stream's (the model's list is adopted at every node at once). Not closed: an owner before an earlier change names no `end`, and a node with no batch past a gone range vouches to its own log's end, past which the owner may take entries it never had as gone; a takeover that counts a node's held between its release and the forget (`owned_control` checks `holds` once) is answered the old count, and its fetches there are refused (liveness, not safety) | `crates/models/src/owned.rs` |
| An owned stream's majority while its copies change (`target_copies` raised: the majority an owner read at its takeover, from one node, was two of three; the two nodes the raise added took its append with the first three cut off, and it was acknowledged on two of five, while a newer owner promised by the three could take over without it) | `leader0-models` (`OwnedCopies`), model tests | Five nodes, the stream on three, then on five (`ChangeCopies`, gated as the controller gives lists); two owners; the owner log of 1 entry in CI (`MC_owned_copies`, 7,127,588 states under the symmetry of the three and the two added, ~70 s), 2 nightly (`MC_owned_copies_large`). Actions: `Begin` (the count one node reads), `Promise` (not by a node new to the stream, `gained_refuses`), `Own(o, S)` (the takeover's sync to any nodes), `Append(o, S)` (to any nodes: the others down or cut off), `Settle(n)` (`pull_copies`: the best copy of a majority of each list since, fenced at its log's epoch, never at a promise's). Invariant `NoLostAck`. Rules: `joint` (a request is taken by a majority of each list its answers name, `ControlResp::Copy`'s `lists`, beside the count: `Owner::enough`, `Node::owner_lists`; off, as built: `MC_owned_copies_fixed_need`) and `promises_joint` (the takeover's promises are a majority of each list its sync's answers name too; off, the first version of the fix, found by the model: `MC_owned_copies_sync_alone`). The step-down on a fenced answer (`Owner::append`) is the code's beside them and not enough alone (`MC_owned_copies_step_down_only`: cut off from the nodes that fence it, the old owner hears none). Model tests at the door (`crates/cluster/tests/owned.rs`, `model_owner_copies`): `an_append_two_of_five_nodes_took_is_not_acknowledged_as_the_copies_grow` (failed first: acknowledged at seq 2 on the two added nodes, the first three down) and `an_owner_a_node_answers_fenced_acknowledges_nothing_more` (failed first: acknowledged beside a node's fenced answer). Not here: the copies lowered and lists that reach nodes at different moments (the model gives a list to every node at once); `OwnedSkew` and `OwnedChain` below model per-node list delivery, shrink, intermediate-list omission, handoff overlap and crash before settlement, while this config remains the C1 raise case (`MC_owned_copies` and its rule-off configs are preserved) |
| A claim of a stream a writer wrote first, and exclusive writer/owner mode under the protocol's acknowledgement settings, copy changes, retention, deletion and recreation | `leader0-models` (`OwnedWriter`, `WriterCopies`; each `pr` case's states pinned in `owned_writer::tests::the_design_holds_and_each_rule_is_needed`, as `OwnedSkew`'s and `OwnedChain`'s in `owned_skew`'s: cargo-mutants runs tests, not `pr`); node tests | Three nodes, one writer batch and two claims (`OwnedWriter`): `MC_owned_writer` holds at 53,257 states; `MC_owned_writer_claimed`, `MC_owned_writer_look_first` and `MC_owned_writer_by_fence` preserve the draft counterexamples with `refuse_written`, `look_after` and `by_log` off; `MC_owned_writer_minority` (`writer_majority` off: a copies-one acknowledgement and a disjoint claim majority) fails `WriterStreamUnclaimed`; `MC_owned_writer_owner_write` (`owner_refuses_write` off) and `MC_owned_writer_admitted_before_promise` (`commit_check` off) fail `ExclusiveMode`; retention (`MC_owned_writer_retention`, 6,050 states; `MC_owned_writer_trim_no_end` with `trim_keeps_end` off) and deletion/recreation (`MC_owned_writer_recreate`, 8,099 states; `MC_owned_writer_recreate_carries_ack` with `new_generation` off) cover end evidence and generation resets. `WriterCopies` (five nodes, ABC then ABCDE, one claim, per-node adoption and follow, 6,627 states): new members follow every peer's log before settling, so `MC_owned_writer_copies` and `MC_owned_writer_copies_minority` hold; `MC_owned_writer_copies_stale_follow` (`fresh_follow` off) and `MC_owned_writer_copies_main` (`refuse_written` off: main lacks the draft fixed-list refusal rules) fail `ExclusiveMode`. At the node: `plain_gates` (striped per stream)/`plain_write_gate`/`plain_fence_gate`/`owned_fences` (keyed by stream hash) refuse a plain write once an owner has promised the stream and serialize an admitted write before a promise commits; an `Own` at an existing fence takes no gate (`node::props_edition::a_plain_write_is_refused_once_an_owner_has_promised_the_stream`, `a_write_admitted_before_a_promise_finishes_before_the_promise_commits`, `a_promised_owner_refuses_a_plain_write_after_a_restart`, `plain_write_paths_take_the_gate_once_while_a_promise_waits`, `a_promise_on_one_stream_does_not_hold_plain_writes_on_another`, and the cluster-path `owned::model_owner_copies::a_plain_write_is_refused_once_an_owner_has_promised_the_stream`, each failed first; `features/owned.feature`: a plain writer's batch is refused on a stream an owner took over). The fence-set rule (built: `decide::claim_need`, `decide::claimed`, `decide::written`): a writer acknowledged on `k` of `n` nodes and a claim needing `n - k + 1` promises, a majority once a promise handed over an owner's log; `MC_owned_writer_k1` (30,411 states), `_k2` (61,841) and `_k3` (59,640) hold; one too few (`claim_short`: `_k1_short`, `_k2_short`), the rule without `refuse_written`, `look_after` or `by_log` (`_k1_claimed`, `_k1_look_first`, `_k1_by_fence`) and a raised fence taken for an owner's log (`_k1_fence_as_log`, `owned_log` off) fail `ExclusiveMode`; across a delete with a node that missed it, `MC_owned_writer_k1_recreate` (505,585 states) holds and `_k1_stale_log` (`live_log` off: the deleted generation's log taken for a claim) fails `ExclusiveMode`; a node that promised wiped once, `MC_owned_writer_wiped_promised` (604,145 states) holds and `_unasked` (`empty_asks` off: it takes a plain write before it asked for its peers' fences, the code before) and `_once` (`asks_twice` off: a claim does not ask each node for its promise again) fail `ExclusiveMode` (`cluster::owned::model_wiped_fence`, `node::fences::props_fences`, `owned::props_owned::the_pages_of_the_fences_are_every_fence_once`, `model_coordinator::engine::a_claim_owns_only_by_promises_that_stand_once_every_node_gave_one`; `features/owned.feature`: a node that lost its data refuses a plain writer of a stream an owner holds); owned classes taken by each node at its own time (the list's skew), `MC_owned_writer_class` (182,119 states) holds and `_class_takes_writes`, `_class_over_a_batch`, `_class_by_promisers` fail `ExclusiveMode`; a node wiped and back on a config without the class: `_class_wiped` (333,827) holds, the code's (a node whose config names peers looks before its first acknowledgement, empty or not), and `_class_wiped_fresh` (an empty node taken as looked, as the code was) fails `ExclusiveMode` (spec/OWNED.md §4.1; `features/owned.feature`: a node wiped and started on a config that lacks an owned class refuses a plain writer of it, failed first, and a new cluster's first appends are acknowledged). With copy changes (`WriterCopies`, `k = 1`): a raise holds even on the stale follow (`MC_owned_writer_copies_k1_stale`, 23,286 states; `_copies_k1` 6,522), one too few fails (`_copies_k1_short`); a shrink holds with the fresh follow (`_copies_shrink_k1`, 24,880) and fails without it (`_copies_shrink_stale`): the rule alone does not reach a writer's node the list leaves. The code takes `k = 1` (nothing records a writer's copies). At the code: `owner::decide::model_decide::a_claim_needs_every_node_until_an_owner_s_log_is_handed_over` (against a reference written from the rule), the replica differential (`owned::replica::model_replica`, a promise with a writer's log looked at) and the coordinator differential (`owner::coordinator::model_coordinator`, nodes a plain writer wrote) against references that take the same steps, `node::props_edition::a_claim_of_a_stream_a_writer_wrote_is_refused_and_the_writer_writes_on` (failed first), and `features/owned.feature` (a writer's batch on one node or a majority keeps a claim out; with a node down a new owned stream cannot be claimed). Not verified here: a plain writer acknowledged on nodes added after a claim (the copy-change direction owner then writer; joint acknowledgement `joint_ack` and `pull_copies` are its rules, not modelled in `WriterCopies`); real storage/network adapter behavior and unbounded proof; `spec/OWNED.md` records the stage-0 analysis | `crates/models/src/owned_writer.rs`; `crates/node/src/node.rs`; `crates/node/src/node/append.rs`; `crates/node/src/node/ownership.rs`; `spec/OWNED.md` |
| Owned streams while membership changes per node: delayed list delivery, shrink, intermediate-list omission, handoff overlap and crash before settlement | `leader0-models` (`OwnedSkew`, `OwnedChain`); cluster test | Five nodes, per-node adoption and settlement, follow, pull and list obligations (`OwnedSkew`): settlement requires the node's `followed`, `peers_go_by` (all nodes adopted the new list) and new members' `pull_copies` in every config (what a node that stays takes, and when, is `OwnedSettle`'s, below). Current stale `followed` still lets disjoint quorums survive: `MC_owned_skew_raise_no_lists` and `MC_owned_skew_shrink_no_lists` (`retain_lists` and `fresh_follow` off) fail `NoLostAck`; confirmed on real nodes by `model_owner_copies::a_settle_after_a_peer_s_log_grew_keeps_the_old_owner_s_acknowledged_entry` (failed first: `the new owner lost the acknowledged event (len 0)`). `retain_lists` alone holds (`MC_owned_skew_raise_retained`, 70,649 states); `fresh_follow` with `Node::hand_off` following every peer once more after `peers_go_by` and before `record_handed_off` holds (`MC_owned_skew_raise`, 46,973 states; `MC_owned_skew_shrink`, 77,591 states; `MC_owned_skew_shrink_two`, 1,771,420 states); follow errors are reported, and `Node::owned_control` names lists after the durable step so an old-list write stored across adoption requires the new list's majority. Handoff/release overlap: `MC_owned_skew_shrink_two` holds with `handoff_first`, and `MC_owned_skew_release_early` (off) fails `AckKept`. Crash after copying bytes before settlement: `MC_owned_skew_crash` (64,978 states) holds, keeping durable copied bytes and obligations and repeating pull/follow/settlement. `OwnedChain` (five nodes, L0=L2=ABC, L1=ABCDE, 81,977 states): a node that goes L0->L2 and never saw L1 cannot name L1 unless list adoption carries the chain; `MC_owned_chain_skips` (`carry_chain` off) fails `NoLostAck`; with `fresh_follow` modelled, any old L1 majority contains an L2 node whose log the fresh follow reads before settlement, so the code does not need `carry_chain` (or `retain_lists`) on top of fresh follow (an entry here is batch and log in one; a node that skipped a list and came back to the one before takes no copy, `Node::moved`, so for the log this rests on `leader0-node place` giving no list while two nodes have not settled: `--force` gives that up). Proof obligation in `spec/OWNED.md`: replies must not omit an obligation needed for safety, and old list records may be forgotten only after evidence that every old quorum is fenced/covered by the new set. Not verified: actual retirement optimization, full old-owner log/retention behavior and unbounded proof; existing `OwnedCopies` and `OwnedLists` configs are preserved unchanged | `crates/models/src/owned_skew.rs`; `crates/cluster/src/node.rs`; `crates/cluster/tests/owned.rs`; `spec/OWNED.md` |
| Owned streams at the code, a node's side: a node's copy (its fence and the runs of owner logs it took), its answer to a promise and to an owner's log, the delete's floor; its record on disk | proptest model-based, proptest, Kani | The model's `Replica` is `owned::Copy`: its `Promise` is `Copy::promise`, its `Adopt` is `Copy::accept`, its `Delete` the stream's floor. Along random walks of the model's steps (4 owners, 2 sequence numbers, a delete) every node's copy holds what the model's does, and refuses what the model refuses; each rule taken out of the code fails it (`stamp_epoch` and `truncate_losers` also as figure 8). An owner at or above the floor carrying a deleted entry is refused, and so are runs that are not a log (unit tests: the model's owners are all below the floor, and its runs are well formed). The record round-trips and refuses any damage; Kani: `decode` never panics and takes only a log of its version (two runs). The code is in `leader0-node` (`owned`), so a Community node answers an owner as a majority of 1 (`node::props_edition`: promise, an owner's batch, a superseded owner fenced across a restart, no plain append to an owner log; `features/community.feature`). Not verified: the directory's fsync after `owned.redb` is created (no crash test reaches it). What retention took of an owned stream is held (F1-2): `Copy::trimmed_to` against a walk of the numbers one at a time (`props_owned`), up to each owner log's contiguous end, which counts what retention took and not a batch the node never held below its trim (the review's finding: a node that took 2 past its gap before 0 lost 2 to retention and kept 0, and said it held 1; `a_batch_a_node_never_held_below_what_retention_took_is_not_held` failed first). A node whose two runs' logs retention took answers how far it held them, and takes the next number; a node behind told where the source's retention left the log (`Control::Own`'s `gone`, `Store::gone_below`; the model's `skip_trimmed`) holds what it lacked below as gone, keeps what it held, and takes the next batch; a `gone` past what the owner inherited (below its own run) or knows acknowledged (`acked`), or at u64::MAX, is refused `Malformed` and changes nothing (since an earlier change not even the log the request named: `Copy::go` refuses in the same update as `accept`, which then stores nothing; before, the log was stored and the request then refused), and a record whose gone point `go` would refuse reads as nothing (`a_record_whose_gone_point_go_would_refuse_reads_as_nothing`; Kani bounds it too) (the review's finding: one panicked the node's store, and any made a node say it held numbers no node had; `a_gone_past_what_the_owner_inherited_or_knows_acknowledged_is_refused` failed first; the model's owner is honest, so this bound is checked here alone) (`props_edition`; `features/owned.feature`: a takeover after retention turned the log over, a node restarted, numbers on; a node down while retention ran brought up by the next takeover with another node down). A promise, and a read of the copy (`Owned`: a fork's look, the owner command), hand the runs the node holds to; an owner's request is answered them whole, its catch-up going by what the node holds (`Copy::runs_held`, rule `rank_held`: `node::props_edition::a_promise_hands_the_runs_the_node_holds_to`, failed first with the runs whole, and again for `Owned`), and `model_owned` ranks each copy as the model does after every step, with the counterexample's steps as an example (`a_copy_short_of_its_newer_run_never_outranks_an_acknowledged_entry`: owner 3 lost seq 1 with the last run's epoch). Its walks also send `Owner::sync`'s first request alone (`Sync(o, n)`, the models' `AdoptRuns` with no `Fill`), so they reach a copy short of its runs with no delete or retention: with the code's rank taken by the last run, both walks fail the rank's comparison within 14 steps. Not reached by the walks: the loss itself, which needs a zombie's late write besides (the example has it). `model_owned` takes retention's steps too (the model's `Trim(n)` and `skip_trimmed`): a node's oldest batch goes, its owner log gone from 0 to past it (the frontier's `forget`), and an owner brings a node behind past what a source's retention took as `Owner::sync` does (`Copy::go`, the store's `gone_below`); along walks with and without a delete each copy holds what the model's does, and a reader reads only acknowledged entries, at least what the model's node serves past its trim (`copies_take_the_models_steps_under_retention`: `trimmed_to` broken fails it). Narrower than the model's `reach` as the code is: no source is a deleted node (the model's `reach` lets one's trim count, though it holds nothing of the logs below the floor), and past a source's trim only to its run's end (`fetch_bound`), the owner then handing its own entries as batches; so a catch-up's trim in the model bounds what a reader cannot read, rather than saying it exactly. Not verified there: `Copy::gone` across a restart (the walk has none; the frontier of the gap counts it held meanwhile: `what_a_node_answers_it_holds_survives_a_crash_during_a_catch_up` covers it). Not verified: `Owner::read` from below what retention took (it finds nothing there and fails). What a node takes as gone is on disk before anything says it: in the copy's own record (`Copy::gone`, record version 4), in the same write as the log it took, and `held_copy` counts from it (model rule `gone_durable`; first built as a checkpoint after the mark was seen, which a concurrent takeover's promise could read before it was on disk: the review of an earlier change, `MC_owned_retention_gone_unpersisted`, and `what_a_node_answers_it_holds_survives_a_crash_during_a_catch_up`, which failed first with "answered 4 held, 1 after the crash"): this row said once that a crash forgetting it was safe, as the node would say less than it holds, which no owner takes for more; but a takeover ranks a copy by its log's owner before its length, so a copy of the newest owner's log that forgot its gap outranked an older copy holding more, and the next owner numbered below what was acknowledged (CI's case of `model_owner` on an earlier change, pinned as `a_takeover_after_retention_and_kills_numbers_on_from_what_was_acknowledged`; `a_node_behind_holds_what_the_source_s_retention_took_as_gone` now restarts with no checkpoint of its own, and failed first). The owner's side is the SDK's (below) | `owned::model_owned`, `owned::props_owned`, `owned::proofs` (`crates/node/src/owned.rs`), `node::props_edition` |
| Owned streams' readers (F1-1): what any node serves of an owned stream, on each read path | proptest model-based, unit, acceptance | The model's `served` is `Copy::visible_end` (the end of an owner log's run, no further than the node's mark, which its owner sets with `Control::Own`'s `acked` and which carries over to a log holding what it covered, `owned::carry`): along `model_owned`'s walks every node reads acknowledged entries only, each at its number, and as many as the model's node serves (`ReadsOnlyLog`; failed first with the runs alone, the design as first written). The SDK's owners over three nodes (`model_owner`): after every step of owners taking over in turn, zombies writing, a node killed and deletes, a reader of each node up reads acknowledged events only. `node::props_edition`: a cursor read (one past a superseded batch larger than its room), a feed by the log (a backlog the mark frees at once; past what retention took) and one from a cursor, a read by time and its coverage, a fetch of a batch (a peer's too) and of an event; a takeover not yet held hides nothing; the mark survives a restart (the copy's record; a record of version 1, with no mark, or 2 is refused naming its version: `props_owned::a_record_of_version_1_or_2_is_refused_naming_its_version`) and does not carry to a new stream after a delete; `FetchLog` of an owner log needs write (and the gateway refuses it). `features/owned.feature`: a zombie owner's batch on a node that was down during the takeover is read from no node, across a node killed. A live feed (`many_feed`) places where it stands in each owner log as it joins (`Node::owner_gate`), so what a mark moved after the join frees is sent however late its first read (found by CI: placed at the first read, an ack between the add and the read was taken as where the feed joined, and the backlog it freed was never sent; `props_many_feed::a_feed_of_several_sends_what_a_mark_moved_before_its_first_read_frees` holds the answer for room so the ack lands in that window every run, and failed first). Modelled since: `crates/models/src/multifeed.rs`, `OwnerJoin` (an owner log, `Ack` moving the mark, the join split into `ReadNext` and `ReadMark`; invariant `Freed`, every batch the mark frees after the live start reaches the feed once): `MC_ownerjoin` holds, `MC_ownerjoin_place_at_read` (the place taken at the first read) and `MC_ownerjoin_next_first` (the mark read after the live start: the review of an earlier change, an ack between the two reads) fail `Freed`. The code reads the marks before the live start (`Node::owner_logs`, then `owner_gate`), and a log it did not place then from its run's start. Not modelled: more than one owner log in a feed, and a takeover's new run (placed from its start, which errs towards sending). Not verified: `Latest` on an owned stream (compaction of owned streams is not built); the cold read of a packed owned stream (`LocalNode::readable`: packs of owned streams are not built); a node that missed a delete serves the stream until repair brings it, as any stream's |
| Owned streams at the node's door: an owner's requests (`Control::Promise`, `Own`, `Owned`) to three nodes over TCP; the batches of owner logs a node stores, how far it holds its log, a delete's floor above every owner a node promised; no plain append to an owner log | proptest model-based, proptest | Any steps of five owners (promises, appends, resends of an older owner's entries, a batch of a log its runs do not name) and deletes, against `owned::Copy` (held to the model above) and the batches each node was sent: every answer (fence, runs, how far held, refusal) is the reference's, and a delete's floor is above every fence and owner log (the review's finding: a floor from the writers held alone left an owner taking over above it). Found by it: a node still counted as held a batch its stream's delete forgot. The writer a batch's header names (`Batch::writer_of`), against `parse`. Not verified: a node of the stream down during a delete (its fence is not counted; the model's delete is acknowledged at a majority, whose fences are); an owned stream under retention (the walk trims nothing: the rows above and below do) | `model_owned_requests_answer_as_the_copies_do` (`crates/cluster/tests/owned.rs`), `proto::props` |
| Owned streams' owner, the SDK's (`leader0_client::owned::Owner`): takeover from a majority's copies, dense appends acknowledged at a majority, a node behind caught up, a node that missed a delete passed over | proptest model-based, examples, acceptance | Walks of owners taking over in turn, appends by any of them (superseded ones included), a node killed and started again (one at a time), deletes, and retention on every node up taking all it holds of the stream (F1-2), on three in-process nodes over TCP: the model's `NoLostAck` (every later owner holds each acknowledged event at its number; no number acknowledged twice) and `DeletedStaysDeleted` (no owner from before a delete is acknowledged after it), and a superseded owner refused at its next batch. Each owner rule taken out fails it (`majority_tail`, acknowledgement at a majority, `stamp_epoch`'s ranking, the log cut where its copy holds it, the catch-up of a node behind). Found by it, each pinned as an example: a node that missed a delete handed a new owner what it forgot, and the takeover never finished; a node behind held the append's own batch past its gap, and the owner gave up on it; a node down while the others' retention took what it lacked could be brought up from no node, and with another node down the takeover never finished (the review of F1-2: `a_takeover_brings_up_a_node_that_was_down_while_retention_ran` failed first; the owner now tells it where the source's retention left the log, the model's `skip_trimmed`, as the Go SDK does, `TestANodeBehindIsToldWhatTheSourcesRetentionTook`). `features/owned.feature`: a superseded owner stops at its next batch; no number lost or given twice across takeovers with nodes killed; a delete during a takeover deletes, for an owner with entries and for one with none yet (fails with the delete's fences left out). Through the gateway an owner is refused (`Control::Promise` and `Own`, before any node is asked: `frames::props::an_owner_s_requests_are_refused_before_any_node_is_asked`), (the SDK's test that it said the refusal as it is went with its owner in an earlier change): the gateway is one door to all the stream's nodes and answers `Nodes` with itself, so an owner counted one node's promise as a majority's, which is the model's `majority_tail` off (`NoLostAck` fails); reproduced before the fix at the real processes, 5 acknowledged events lost by the next owner once the gateway's first node froze. `features/gateway.feature`: a tenant claiming an owned stream through the gateway is refused, and no node took its promise. Not verified: two owners' takeovers at once (the walk takes steps one at a time; the model has them interleaved); a reader that is not the owner (none is built: `Owner::read` reads the owner's log); the Go SDK's owner (its own row); the Python and TypeScript SDKs are clients of the gateway's owner (F1-6, the row on owned streams over HTTP) | `model_owner` (`crates/cluster/tests/owned.rs`), `owned::props` (`clients/rust`), `features/owned.feature` |
| An owner's read from any sequence number (`Owner::read`; `fetch_log`'s `holding`): from the batch that holds it, its events before it let go (a node answers from the batch that holds a sequence number, and the read kept only the batches that start at it or past it) | proptest model-based (three nodes over TCP), proptest model-based (a node over loopback), acceptance | `crates/cluster/tests/owned.rs`, `model_owner_read::an_owner_reads_from_any_sequence_number`: any batches and takeovers, a read from every sequence number with any most, against a reference read of the events appended (failed first: "holds nothing at 1"). `durable::model`'s `a_read_from_an_offset_inside_a_batch_reads_from_there` (failed first: 503) and `features/durable-streams.feature`'s read from an offset inside a batch (failed first: 200 with the batch's events past it, the one holding the offset dropped). `model_owner_read::a_read_leaves_out_a_superseded_owner_s_batch_past_its_run`: a superseded owner's batch only a minority took, past its run's end in the new owner's log, is never read from the node that holds it (fails with `fetch_log`'s run-end bound made an or: the review of an earlier change). Sync and forks keep the batches from a sequence number on (`holding: false`): their sequence numbers are where a copy's batches start | `crates/cluster/tests/owned.rs`, `durable::model`, `features/durable-streams.feature` |
| Owned streams' decisions as pure functions (`owned::decide`, spec/OWNED.md §8): the ballot, prefix and quorum decisions of `owned::Copy`, `Owner` and the node's adapter (the quorum's, a claim's and a catch-up's are the cluster's, `owner::decide`), moved out of their callers with no change of behaviour | proptest model-based, unit | `owned::decide::model_decide` runs random replica traces (promise, accept, go, mark) through `owned::Copy` and through a copy of the inline logic before the extraction, and compares the copy, the answer and how often each retention callback (`still`, `keeps`) is asked after every step; takeover ranking and adoption, quorum and list majorities, refusal and unknown classification, catch-up bounds and the adapter's choices against the old formulas on random inputs (500 cases each), plus tables of the ballot boundaries (at, below and above the fence and the floor, fence 0), ranking ties and every 5-node quorum mask. Not verified here: the callers' wiring (persistence order, locks, transport), which the owned model walks (`model_owned`), the `props*` tests and the `@owned` scenarios run unchanged. |
| An owned stream's replica side as a deterministic state machine (spec/OWNED.md §9): `Replica::step(Event) -> Vec<Action>` returns its persistence, retention and reply actions; the node's `owned_control`/`released` and `Copies::drive` execute them without changing the durable effects' order | `leader0-models` (`OwnedReplica`), proptest model-based, proptest, real-storage crash tests | One replica and host, 87,613 states with every rule on (`MC_owned_replica`, under a second in `pr`); each off config fails its invariant: `persist_before_reply` (`ReplyAfterPersist`), `recover_fence` (`RecoveredFence`: a fence a reply stated and an older append after promise→crash→recover), `accept_fence` (`OlderAppendRefused`), `stale_id` (`StaleNoReply`: a completion from an earlier incarnation), `fail_fences` (`FailedFences`), `early_fence` (`CancelledFence`: a cancelled request left the RAM fence raised), `cancel_drops` (`CancelledNoReply`), `no_write_staged` (`NoWriteAnswer`: no-write answer equals the persisting path's) and `sync_before_gone` (`GoneHeld`: a record that says its log is held is of a node that has the batches, a power cut under write caching included). At the code, `owned::replica::model_replica` runs random traces through the engine and an independent reference of the old inline path, with crash/cancel points at every boundary, comparing replies, stored `Copy`, RAM fence and store effects; `owned::replica::model_crash` reopens the real `Copies` db after the receive, decision, `db.durable` and reply boundaries, a delayed completion after restart, a failed durable write fencing the node, and a resumed probe re-pinning under the write lock (`a_resumed_probe_pins_again_in_the_write_look`); `node::model_owned_crash` reopens a node's `streams.redb` with its fence kept and its engine ignores a stale completion, and a node that caches its writes, its log cut back to its last fsync, says it holds only what it does; a refused reply rereads the copy as it is now. Not verified: `OwnedReplica` abstracts the batch store's outcome (`own_batch` validation and physical log bytes) and retention trim interleavings (the host obligations `Store::pin`/`Store::keep` are covered by the existing retention tests); no unbounded proof or liveness. The existing `@owned` scenario "The node running a takeover is killed while it brings a node up" covers a node killed mid-claim over the wire; the wall-clock perf gate adds an owned healthy-append, cold-takeover, and owned-vs-plain single-stream scenario (one producer on one stream, batches of 100, one append in flight, durable at 2 copies, unthrottled: each path's msg/s and ack p99). | `crates/models/src/owned_replica.rs`; `crates/node/src/owned/replica.rs`; `crates/node/src/owned/replica/model_replica.rs`; `crates/node/src/owned/replica/model_crash.rs`; `crates/node/src/node/model_owned_crash.rs`; `spec/OWNED.md` |
| An owned stream's owner on one node with no cluster (`owner::Local`, spec/OWNED.md §11): the node's own copy is the stream's ownership, a claim is its promise (durable before the answer) and the log it takes, an append is stored at the claim's length, a delete's floor ends every claim below it; a cluster supplies its own owner (`Ext::owner`) | `leader0-models` (`OwnedLocal`), proptest model-based, acceptance | Modelled first (`crates/models/src/owned_local.rs`): 3 epochs of 2 claims each, a log of 3, 2 crashes and a delete; 513,441 states with every rule on (`MC_owned_local`), and each off config fails: `fence_durable` (`MC_owned_local_answer_first`, `OneOwnerPerEpoch`), `refuse_at_fence` (`MC_owned_local_equal_fence`, `OneOwnerPerEpoch`), `dense` (`MC_owned_local_gaps`, `Dense`), `delete_floor` (`MC_owned_local_no_floor`, `DeletedStays`); invariants also `Superseded`, `AckedKept`. At the code (`owner::local::model_local`): random walks of claims, claims cut by a restart between promise and answer, appends at the claim's length or one past it, restarts, deletes, reads and looks on a real node, each answer the reference's. Acceptance: `owned-one-node.feature` (the one-node binary: an owner across a restart, a superseded owner refused across one, `Expect-Seq` mismatches, a delete, the node killed between a claim's promise and its answer). Not verified: the model has no retention, checkpoint or handoff (the code runs the §8–9 decisions for them); nor a fork, which is an addon's over this owner (`ForkHost`, `owner::Alone`): `crates/node/tests/addon.rs` runs one through the node's door. | `crates/models/src/owned_local.rs`; `crates/node/src/owner/local.rs`; `owned-one-node.feature`; `spec/OWNED.md` |
| A node's owned-stream copies' group commit across streams (spec/OWNED.md §9.2): requests of several streams waiting on `Copies::writes` insert their records into one redb transaction made durable by one `Db::durable_in_runs` (one fsync), each answered only after it | `leader0-models` (`OwnedGroup`), proptest model-based, unit | Modelled first (`crates/models/src/owned_group.rs`): 2 streams, 3 requests (writes and no-write looks), a group's joins, its commit or failed commit; 6,020 states with every rule on (`MC_owned_group`), and each off config fails its invariant: `reply_after_commit` (`ReplyDurable`: a reply stated a copy not on disk), `one_per_stream` (`KeepDurable`: a second request of a stream read the first's undurable record through the transaction and told retention its checkpoint) and `fail_all` (`FailedFences`: a request of a failed commit answered). At the code (`owned::model_group`): several streams' requests, each stream's on a thread of its own, answer and store what the same requests give one at a time on a database of their own (`streams_written_together_answer_as_each_alone`); eight streams' promises waiting together take one commit's fsyncs (`promises_of_streams_waiting_together_share_one_commit`, failed first: 17 fsyncs against 2 for one); a failed group commit answers none of its requests and fences the node; a stream's second request waits for its first's write (`a_second_request_of_a_stream_waits_for_the_first_s_write`, failed with the wait taken out: the taken log lost). Not verified: the group's timing (`GROUP_WAIT`, `GROUP_MAX`) is a liveness and latency matter, measured by the bench's `owned` latency and the Kafka listener's rate test, not checked; the model has no crash (a crash loses only what is not on disk, which the invariants check at each reply and `Keep`). | `crates/models/src/owned_group.rs`; `crates/node/src/owned.rs` (`Copies::drive`, `Group`); `crates/node/src/owned/model_group.rs`; `spec/OWNED.md` |
| The streams database uses its freed pages again whatever was read from it: a stream's read ends with it (`Db::stream`) | unit (deterministic) | 200 writes of an owned stream's 4 KiB copy after a lookup leave the file within twice what 50 writes left before it; an owned stream's commits, whose freed pages are used again eight commits' at a time (`Db::durable_in_runs`), write a tenth fewer stretches of the file than as many alone, keep it under 1 MiB (300 commits over 40 records; 18 MB with a read that never ends), and any other commit lets go of what they keep | `summary::props::writes_after_a_wake_use_the_pages_freed_before_them` (failed first: 18 MB from 143 KB), `small_writes_in_runs_write_fewer_stretches_and_keep_the_file_bounded` (failed first: 1,334 stretches either way) |
| The node's own store in place of redb (`docs/proposals/dependency-rewrites.md`, brief 1): two logs taken in turn, sorted files, a manifest. The design alone: no code of it is in the tree yet | `leader0-models` (`DbLog`) | Modelled first. 2 keys, 4 commits (of one key or both, set or removed), 3 frames a log, 6 files; a crash between the steps of a commit, a flush, a merge and a manifest's change: the process killed (the page cache stays) or the power lost (each thing not synced there, torn or not there); a failed sync of a commit or of the manifest's rename; 2 crashes: 2,738,875 states (`MC_db_log`); one crash and one frame gone bad: 3,018,377 (`MC_db_log_damage`). Nightly: 5 commits and 3 crashes, 67,744,566 states; 4 commits, 2 crashes and damage, 6,571,191. An open store holds what was answered for and at most the one commit a crash left unanswered, all its rows or none (`Durable`), an open refuses nothing without damage (`Opens`), and damage is refused but in the last commit (`FailClosed`). Each of fifteen rules turned off fails: `sync_commit`, `fail_final`, `sync_on_open`, `drop_cache`, `checksum` and `keep_removals` (`Durable`), `sync_file`, `sync_manifest`, `sync_name_before_reuse`, `sync_name_before_remove`, `new_generation`, `sync_dir_on_open` and `name_again_on_open` (`Opens`), `look_past` and `check_seq` (`FailClosed`). Not verified: **the last commit's frame gone bad looks as one a crash tore, and that commit is dropped in silence**, as the segment log's last group is; the store's creation; a failed sync of a sorted file (no manifest names it); damage to a sorted file or the manifest (a checksum of its own refuses it: the code's tests); a reader beside a flush (shuttle, with the code). | `crates/models/src/db_log.rs` |
| An owned stream's coordinator as a deterministic state machine (spec/OWNED.md §10): `Coordinator::step(Event) -> Vec<Action>` returns the sends, waits, tells and outcome of a takeover, an append, a tell, a telling, a read and a look; the cluster's `owner` module (`drive`, `Owner`, `Owners`, `serve`) performs them, with the same requests to each node in the same order as before | `leader0-models` (`OwnedCoordinator`, five rules of the appends: not sync, reads, tells or the host's routing, which the differential checks), proptest differential against the old owner, proptest | Three nodes, 3,418,136 states with every rule on (`MC_owned_coordinator`, about 25 s in `pr`); each off config fails its invariant: `poison_first` (`OneLogPerEpoch`: a dropped append left the owner serving the next event at its number), `match_call` (`AckHeld`: a new owner counted an answer of the previous owner's dropped append), `join_round` (`RefusedHeldNowhere`: refused once a majority refused, the third node took it), `fence_again` (`AckHeld`: a node said it holds a batch a newer claim's promise did not count) and `late_unknown` (`RefusedHeldNowhere`: it said fenced of a batch it holds). At the code, `owner::coordinator::model_coordinator` replays 400 random schedules of requests and faults (calls not sent, lost before or after landing, doubled, late, never answered so the request is cancelled, refused; nodes down, fences, delete floors, lists, the coordinator's node restarting, time for the tells) against the owner before this stage (its decisions `model_decide`'s independent copies) and the new host and engine, comparing every answer and every node's state after each step and each node's requests at the end; `model_coordinator::engine` feeds a round's answers in random order, doubled, and stale ones of earlier operations: the same outcomes, and no action for a doubled or stale answer. Not verified: the model takes the takeover's internals as `OwnedStreams` checks them; the differential's nodes are a simplified replica and its schedules random and bounded; no Shuttle run (the engine has no shared state; the host's is the atomics it had); no unbounded proof or liveness. | `crates/models/src/owned_coordinator.rs`; `crates/node/src/owned/coordinator.rs`; `crates/node/src/owned/coordinator/model_coordinator.rs`; `crates/node/src/owner.rs`; `spec/OWNED.md` |
| Owned streams' control events (F1-4): a checkpoint, whose number a node keeps and its retention keeps the log from, handed to a takeover; a handoff, advisory; their payloads typed in every SDK | `leader0-models` (`OwnedStreams`), proptest, proptest model-based, Kani, unit, acceptance, Go tests | Modelled first (`ckpts`, `handoffs` in `crates/models/src/owned.rs`): an entry may be a checkpoint or a handoff; `CheckpointOnLog` (a node's and an owner's checkpoint is one the stream acknowledged, at its number) and `CheckpointKept` (retention never took a node's checkpoint) hold under retention and takeovers (2 owners and 2 numbers, `MC_owned_checkpoint`; 3 owners and 1, `MC_owned_checkpoint_three`; 3 and 2 runs out of a runner's memory), each failing with its rule off: `ckpt_acked` (a node takes a checkpoint only from an owner that knows it acknowledged: `MC_owned_checkpoint_unacked`), `keep_checkpoint` (retention stops at the node's checkpoint: `MC_owned_checkpoint_trimmed`), `ckpt_held` (a node takes or keeps a checkpoint only where its retention left it). The model found `ckpt_held`'s need: the owner tells the checkpoint a request after the one that stored it, and a node's retention may take it in between (`MC_owned_checkpoint_trimmed_first` keeps the counterexample). The stream created again after a delete (`recreate`, an earlier change: owners above the delete's floor claim it once the delete is acknowledged, a node that missed it still handing over the deleted log and its checkpoint): `CheckpointOnLog` holds with `ckpt_on_log` (a takeover takes a copy's checkpoint only where that copy's log is of the same owner as the log taken, at its number; 3 owners and 1 number, `MC_owned_checkpoint_delete`) and fails without it (`MC_owned_checkpoint_deleted_handed`: the takeover as it was, the latest checkpoint any copy below the log's length, took the deleted log's; the walk's case, where the claim then read no checkpoint at 0, `model_owner::a_takeover_after_a_delete_and_two_kills_reads_its_checkpoint`, and `owner::props::a_takeover_takes_no_checkpoint_off_its_log`, each failed first). The model's takeover keeps one checkpoint as copies promise, so it may drop one the code would keep when the best copy changes (never one off the log); with `recreate` it has no retention. `Claimable` (a majority promises a new owner whoever a handoff named) holds (`MC_owned_handoff`) and fails with `handoff_advisory` off (a design guard: decision 6). At the code: `Copy::mark` and `Copy::accept` against their rules over any copy, told checkpoint, mark and trim (`props_owned`), the record (version 4) round-trips and refuses damage, a version 3 record (the N-1 release's) reads with no gone point, one of 1 or 2 is refused naming its version; Kani: `decode` takes only versions 3 and 4 at their lengths, a checkpoint below the mark (`owned::proofs`). A node alone (`node::props_edition::a_node_keeps_an_owned_stream_s_checkpoint_through_retention`): retention keeps the log from the told checkpoint across a restart, a takeover is handed it, one retention took before the tell is not taken (failed first with the bound and with `ckpt_held` each taken out). The SDK's owners (`model_owner`'s walk, with checkpoints and handoffs among its steps, retention, kills and deletes): a takeover's checkpoint is one acknowledged since the last delete and reads; a handoff left last is the next owner's last word; `a_claim_reads_the_checkpoint_retention_kept_and_the_handoff_left_last` (failed first without the bound: "node 1 holds nothing at 2"). The wire field is additive (`Control::Own`'s and `ControlResp::Copy`'s `ckpt`, absent as none: `proto::props`). `ControlEvent` round-trips and refuses what is not one, a fork's bytes unchanged (`owned::props`, `crates/wire`); the gateway's routes and the claim's answer (`http::model::a_checkpoint_and_a_handoff_reach_the_next_claim`, `http::props`); TS and Python against a Community node (`control.test.js`, `test_control.py`); Go against fake nodes. `features/owned.feature` (a checkpoint survives retention and a restart, the next owner with a node down reads on from it; a handoff reaches a reader of every node and the next owner, not the one named), `features/owned-http.feature` (a claim is told both, a node down). The look that a node still holds a told checkpoint and the pin of retention to it are one step under the store's lock, which retention (`trim_stream`, the cap's `cut`) holds as it reads the bound and trims (`Store::pin`): `store::model_shuttle::a_checkpoint_the_node_took_is_one_it_holds`, random and PCT schedules of a retention pass (its own, and the cap's cut) against the owner's request, failed first with the bound read before the trim's lock and a look that did not pin (the review of an earlier change: the model's `MC_owned_checkpoint_trimmed_first` inside one node). A checkpoint suspends retention for its stream: the cap's cut stops at it and goes on to other streams (`node::props_classes::the_cap_cuts_no_owned_stream_past_its_checkpoint_and_goes_on_to_others`, failed first: cut to 35 past a checkpoint at 10); the bound is one number a stream, so a writer's log beside the owner's is kept from it too; and an owned stream that checkpoints rarely grows past its class's retention (O3). An owner is refused on a class that is not plain (a pack, a compacted class), whose retention cuts by its own path (`props_edition::an_owner_is_refused_a_stream_whose_class_retention_cuts_another_way`, failed first: the promise was accepted; `features/owned.feature`). A request pins retention only for a told checkpoint the copy does not hold already (`Copy::mark`'s `keeps`, its own checked by `still`: `props_owned::a_checkpoint_is_taken_below_the_mark_where_it_is_held`, failed first), and retention is told the checkpoint stored (`Store::keep`) after the copy's write, under `Copies::writes`, held from the write's start, only if it changed or a pin was taken: in the order of the writes, so a request stored before never sets the bound back over a later one's (`props_owned::retention_is_told_the_checkpoint_stored_once_and_in_the_order_of_the_writes` checks the skip; the order is by construction: a threaded test did not catch it broken, the commits stagger the threads). A copy's write and fsync are on a blocking thread, a request that stores nothing answered on the worker from a read (`node::props_edition::an_owner_s_write_holds_no_worker_while_the_disk_is_slow`, failed first with the worker ticking 0 times; `props_owned::a_request_that_stores_nothing_is_answered_without_waiting_on_the_disk`). An ordinary owner event whose payload is `{"type":"checkpoint",...}` (or `handoff`, `fork`) is typed by readers as a control event (`ControlEvent::parse` reads payloads), though the nodes take no checkpoint from it. Not verified: that a claim is handed the *latest* checkpoint (the tell goes to the nodes in the background: an owner that dies before a majority heard it leaves the one before, safe as the log from there is kept; the models check only that it is acknowledged and kept); a checkpoint an owner writes with `append` rather than `checkpoint` is typed by readers but not kept by the nodes; the Go SDK's owner against real nodes (CI's `go-client` runs its integration tests; its new methods have fake-node tests only); `ControlEvent::parse` under Kani (serde_json, as `Batch`'s JSON, is beyond it: proptest covers it) | `crates/models/src/owned.rs`, `owned::props_owned`, `owned::proofs`, `node::props_edition`, `model_owner` (`crates/cluster/tests/owned.rs`), `owned::props` (`clients/rust`), `http::model`, `features/owned.feature`, `features/owned-http.feature` |
| `leader0-node owner <stream>`: each node's copy of an owned stream as the operator reads it (`Control::Owned`, `Control::Floor`), in lines and `--json` | unit, acceptance | A copy is shown as the node has it (fence, runs, events held); one is deleted when its floor is above its fence, and one taken over at the floor since is not; a node that did not answer says why (`props::owner_shows_each_node_s_copy_and_says_which_are_deleted`). `features/owned.feature`: after a takeover every node is fenced at the second owner with both runs; after a delete with a node down, the nodes that answer say deleted and the one down says it did not answer. Not verified formally: formatting only, no protocol (the CLI is outside the formal gate, `scripts/formal-gate.py` EXEMPT) | `leader0-node`'s `props`, `features/owned.feature` |
| Deleting a stream at the code: what a delete forgets and refuses, against a reference, through the floors' stream, streams leaving RAM and restarts; the floor's choice | proptest, model-based | The model's rules are the store's `reserve`, `settle` and `open`; a twin store checks them with dormant streams | `store::model_delete`, `store::model_dormant`, `node::props_delete` |
| A/B collectors removed (an earlier change's standby, which sent its events' dedup hashes alone and in full only what the active collector missed; unusable): peer protocol 4; frame kind 15 is no kind a node reads | proptest, acceptance | Kind 15 and the old want (16) are reserved: each is refused naming the removal, never read as another kind (`proto::props`). No sender of 15 gets past its hello (the oldest peer protocol taken is this release's), so `Kind::HashOnly`, the nodes' refusal of it on its req_id and its `hash_only` request label went; an old standby's hash-only append over TCP ends its own connection and the node stores its next append (`features/dedup.feature`). The model `ab_dedup` (`AbDedup`, `AbLoss`), the SDKs' `Standby` and their tests went with the feature | `proto::props::a_removed_kind_s_number_is_refused_naming_the_removal` |
| Exact delivery by dedup id over a log that may hold an id twice (modelled before it is built). Write-path dedup stays per node and best effort, so two producers' copies of an event (two batch identities, one dedup id) may both be stored: a failover, a node restarted in the window. A consumer keeps the ids it delivered and skips a later copy (rule `window`); a restarted one first indexes the ids its committed cursor is past (`rebuild`), read from a node that holds everything its commit covers (`whole`: each writer log up to the cursor's position; on one that does not, it reads another of the stream's nodes or waits for repair), one that names no gap before the window's start first (`named`). The archive skips a copy of an id it uploaded (`index`) within the window of the copy it kept, by when their nodes took them, whichever came first (`gap`: a pass meets logs in no order of time), its index rebuilt from the archive at a takeover (`from_archive`). A consumer delivers the id from one copy at most over what its commit covers and what it delivered since (`OnceDelivered`), at least once (`AtLeastOnce`), and two copies a window or more apart both (`DeliveredBoth`); the archive holds it once (`ArchiveOnce`, `ArchiveSome`), and two events of one key a window or more apart both (`ArchiveBoth`; `MC_dedup_read_index_by_now`, the index letting ids go by a clock that runs back from one log to the next, fails it: an earlier change's review) | `leader0-models` (`dedup_read/DedupRead`) | Two nodes holding the copies in their own orders (a copy created on either, arriving on the other at any time after: a replicate, or a repair after a long absence, after an archive pass too); a consumer that reads either node by a per-log cursor, moves, commits, restarts from its commit; an archive on either node, passing what its node holds in any order of its logs, taken over at any time, any put failing; each copy carrying its accept time to every node it reaches, by a clock that ticks to 2 against a window of 2: 193,984 states over 17 configs (pinned by `dedup_read::tests`). Each node holds a copy by when it was accepted (`carried`; off, `MC_dedup_read_stamped_on_arrival`, `OnceDelivered`: each node stamping a copy when it takes it, a repair late, lets the copy through, compared with the other as another node took it or as the same node did, `dedup_read::tests` replays both: an earlier change's review), and the window skips a copy within the window of the one it holds, whichever came first (`window gap`; off, `MC_dedup_read_window_since`, `DeliveredBoth`: two copies a window apart, read out of order, deliver one). Each rule off fails: `window` (`OnceDelivered`: a consumer that moves, or reads a node holding both, delivers both), `known` (`MC_dedup_read_window_unknown`, `OnceDelivered`: a consumer reads only once a node said the stream's window, and waits while none answers where the stream is; the code read without it, found by the Jepsen suite's `dedup` under a pause of every node), `rebuild` (`OnceDelivered`), `whole` (`MC_dedup_read_rebuild_partial`, `OnceDelivered`: restarted on a node that lacks the copy it delivered, its rebuild finds nothing and it delivers the other; an earlier change's review), `named` (`MC_dedup_read_gap_unnamed`, `OnceDelivered`: a node that lacks a copy and holds a later batch of its log looks whole by its end; `MC_dedup_read_gap_named`, 3,180,312 states with such batches (`Later`), holds the rest: a node that names a gap is read only if the other names one too; `MC_dedup_read_gap_named_old`, `OnceDelivered`: a node that names a gap that ends before the window too, so that both name one and the reader takes the one that lacks the copy), `index` (`ArchiveOnce`: a copy arriving after a pass), the index lost at a takeover (`MC_dedup_read_index_lost`) or rebuilt from the new node's own log (`MC_dedup_read_index_from_log`: the new node may lack the copy the old one uploaded, and uploads the other). **Why not at the node's read path**: a stream has no total order (each node serves its writer logs in its own durable order, and repair changes it), a consumer moves between nodes, and a copy may be stored after the other was served, so no rule a node applies alone is exact for a live reader; only the reader knows what it was given. **Past a commit**: a consumer that restarts delivers again what it delivered past its commit, as for any event, and may deliver it as the other copy. **Bounds**, each expected to fail: an id the consumer's window dropped (`dedup_max_entries`) is delivered again (`MC_dedup_read_window_expired`, `OnceDelivered`), and one the archive's index no longer holds (a copy later than it is kept) is uploaded again (`MC_dedup_read_index_expired`, `ArchiveOnce`); the code counts both. A put that fails (`Fail`) is put again by its log's retry, though its ids are indexed: the index holds which copy it kept and skips only another (`identity`; by the id alone, `MC_dedup_read_index_by_id`, the retry skips its own copy and the archive holds none, `ArchiveSome`, which holds once no retry is pending). Not verified: more than one id or two nodes; a rebuild whose other nodes do not answer, which reads the node that names a gap (the gap may never fill, and the reader does not wait for it) and may deliver the other copy; a reader through a gateway, which reads one door and has no other node to choose (the gateway sends each request to the stream's first node that answers, and ties no reader to a node). Either costs a duplicate, never a loss; an archive pass and its upload are one step, so a takeover's rebuild of the index sees every put the old archive made, which the code relies on the Archive model's `Deadline` for (archive/Archive: a takeover waits out the old archive's last put); readers other than the SDK consumers (the HTTP door and the TypeScript and Python SDKs read per request, with no reader state: best effort). At the archive's code: `Dest::archive_log` puts a copy of an id its index holds under another copy with its event dropped (`Batch::without`), and `Dest::index` rebuilds the index from the archive's chunks at the first look of an archive epoch; `model_archive::the_archive_holds_a_dedup_id_once_though_the_log_holds_it_twice` and `a_node_that_takes_the_archive_over_skips_a_copy_of_an_id_the_archive_holds` (each failed first, packed and not), `a_chunk_put_again_after_a_torn_put_keeps_its_own_ids` (fails with an index by id alone), `props_ids::the_index_skips_only_a_copy_within_the_window_of_one_it_kept` (every skip within the window of a kept copy, over times in any order), `an_archive_that_meets_a_later_event_first_keeps_an_earlier_one_of_its_id` (failed first: an earlier change's review), and `features/dedup.feature`'s failover scenario (a restore gives the id back once). At the code: the node's `ControlResp::Nodes` says its window and cap (`dedup`), and the gateway's frames door passes its nodes' on; the Rust and Go `Consumer` keep a window (`window`), wait while no node said it (`known`: `props_placement::a_consumer_no_node_told_its_window_waits_rather_than_deliver_both_copies` and the Go SDK's `TestAConsumerNoNodeToldItsWindowWaitsRatherThanDeliverBothCopies`, each failed first, and `features/dedup.feature`'s consumer opened while every node is frozen), read back what a resumed cursor is past (`rebuild`) from a node whose end covers every log of the cursor, else wait (`whole`); `props_placement::a_consumer_delivers_a_dedup_id_once_though_the_log_holds_it_twice`, `props_placement::a_consumer_resumed_past_a_dedup_id_skips_its_later_copy`, `props_placement::a_consumer_resumed_where_its_copy_is_missing_waits_rather_than_deliver_the_other` (each failed first), `props_seen::the_window_lets_an_id_through_once_while_it_holds_it` and the Go SDK's `TestTheWindowLetsAnIDThroughOnceWhileItHoldsIt` (the window against a reference), `TestAConsumerDeliversADedupIDOnceThoughTheLogHoldsItTwice`, and `features/dedup.feature`'s failover with the stream's first node frozen, two consumers and one restarted mid-window. A node that answers an end past the cursor and misses a batch before it is passed over for the next, in the Rust reader (`sdk_model::model::a_reader_reads_back_its_window_past_a_node_that_misses_a_batch`) and the Go one (`TestARebuildReadsBackPastANodeThatMissesABatch`), what it left in the window dropped (`a_node_a_rebuild_passes_over_counts_nothing_untimed`). A node names the gaps before the position it answers a time with (`ControlResp::Cursor`'s `gaps`, by whether it lacks the sequence just before it: `model_dedup_gap::a_node_names_the_gap_before_the_position_it_answers_a_time_with`, and `Store::lacks` against a reference, `props_lacks`), and both readers take such a node after the others (`model_rebuild::a_rebuild_takes_a_node_that_names_a_gap_only_after_the_others`, the Go SDK's `TestARebuildTakesANodeThatNamesAGapOnlyAfterTheOthers`, and `features/dedup.feature`'s consumer resumed on a node that missed an event; each failed first), and at once on the next poll if the caller gave up on the one that asked the others (`a_rebuild_given_up_at_a_frozen_node_goes_on_from_the_node_it_put_aside`, `TestARebuildWithADeadlineDoesNotWaitForAFrozenNodeOnEveryPoll`, each failed first: a review of the change). | `crates/models/src/dedup_read.rs`, `props_placement::a_consumer_delivers_a_dedup_id_once_though_the_log_holds_it_twice`, `props_placement::a_consumer_resumed_past_a_dedup_id_skips_its_later_copy`, `props_placement::a_consumer_resumed_where_its_copy_is_missing_waits_rather_than_deliver_the_other`, `props_seen::the_window_lets_an_id_through_once_while_it_holds_it` |
| A delete request on its way to the nodes (finding 9): applied once, or said unknown. A delete forgets the writers there are when it is applied, so one sent again after a node took it forgets a writer that started in between | `leader0-models` (`deletes/Asked`), proptest model-based, cluster test, acceptance | One request, three nodes, two writers starting and appending meanwhile, the request or its answer lost, a dial that fails. Rule Once (a request a node may have applied goes to no other node; the outcome is unknown) off fails `Kept`. At the code, `MeshClient::once` (the frames gateway's delete, the Rust SDK's `Client::delete`, so the HTTP door's) against the model's rule with nodes that refuse the dial, answer, stay silent or close; a node passing a delete on (`Node::forward`, `once`) through a proxy that loses the holder's answer; `features/gateway.feature` with the gateway's first node frozen. The SDK resolves an unknown outcome by the stream's floor (`Control::Floor`), asked of another node, through the same proxy. Not verified: a delete id carried to make a resend safe (not built: the caller is told the outcome is unknown, and the HTTP SDKs do not resend a delete) | `crates/models/src/deletes.rs`, `client::props::model_once_sends_a_request_to_one_node_at_most`, `props_placement::a_delete_passed_on_goes_to_one_of_the_stream_s_nodes_at_most`, `props_placement::the_sdk_tells_a_delete_whose_answer_was_lost_took_effect_by_the_stream_s_floor` (`crates/cluster/tests/cluster.rs`) |
| Giving a stream up at the code: gone by identity, feed, read and to the cleaner, taken again whole, through checkpoints and crashes; moves on a five-node cluster against the model's invariants | proptest, model-based | The model's Release is the store's `release`; its rules (Recompare, Quiesce) are checks under the store's lock. The cluster test takes the model's steps in any order | `store::model_release`, `props_move` in `crates/cluster/tests/cluster.rs` |
| The operator's list of nodes given through the control plane's log: two givers, a leader or the node asked lost on the way, the setting off at some of the nodes | `leader0-models`, model test at the code, proptest, acceptance | Which nodes go by which list, and what a giver whose answer was lost may be told, is a matter of interleavings | `ListLog` (`crates/models/src/list_log.rs`), `model_place_logged` in `crates/cluster/tests/cluster.rs`, `features/place-log.feature` |
| A reader's empty poll (caught up: the Rust and Go SDKs' `Consumer::poll`, and every reader built on it, the gateway's reads and a fork's look at the stream it would take over) | model test at the code, Go integration test, acceptance | The claim an empty poll makes is the end's (`EndCoversAcked`: the answers of any n - copies + 1 of the stream's nodes hold a copy of every acknowledged batch, copies = min(n, 2)): caught up only when that many answered and none had more, else the poll says how many answered. Found from a Go SDK fork that took over a plain stream (owned_test's `ForkExists`, CI on an earlier change): the poll took one empty answer, from a node that missed the batch, for the end, the two that held it not answering. `sdk::model_poll::a_poll_is_caught_up_only_when_enough_of_the_stream_s_nodes_answered` (failed first: an empty poll with the batch on the two nodes down) and the Go SDK's `TestAPollIsCaughtUpOnlyWhenEnoughOfTheStreamsNodesAnswered` (failed first: 0 events, no error); `features/mesh.feature` (a reader with only the node that missed a batch is told, and reads it once another node is back; failed first with the old poll). Through the gateway, one node to a tenant's SDK, the door counts the same answers of the stream's nodes for it (`frames::model_latest::a_poll_through_the_door_is_empty_only_by_enough_of_the_stream_s_nodes`: each of 3 nodes with the batch, without it, refusing or down, in 9 mixes and every order, with node times and without; failed first: it passed on the empty answer of the node it asked first; `features/cluster/gateway.feature`, the batches missed by each node in turn; `a_poll_waits_for_a_frozen_node_once` and `a_poll_too_few_nodes_answer_says_why_before_the_tenant_gives_up`: within the time the SDK waits for the door, with nodes frozen). The writer logs a commit may name are asked of as many nodes (`a_position_past_a_batch_one_node_missed_is_committed_through_the_door`). Not verified: a producer that asks for one copy (`copies` = 1 on a stream of several nodes): its batch can be on a node that does not answer, and a poll of the others' n - 1 is caught up past it, as `Client::end` is | `sdk::model_poll` (`crates/cluster/tests`), `clients/go/integration_test.go`, `frames::model_latest` (`crates/gateway`), `features/mesh.feature`, `features/cluster/gateway.feature` |
| A stream's nodes at the code: the choice (one per failure domain, the same from any order of the list, a node added moves no stream between the others), and a five-node cluster against the model's invariants | proptest, model-based | The choice is a pure function every node and version must agree on; the cluster test takes the model's steps (appends through any node, repair) | `placement::props`, `props_placement` in `crates/cluster/tests/cluster.rs` |
| Placement groups at the code (`Rules::groups`, scheme 3): a stream's group by weight, its nodes among the group's, the lists refused, the layout, the floor of a replacement by group, and a node's placement file and list key with groups and without | proptest, acceptance | The models take the hash as any choice: these hold the code to what they take of it (`flows`: a stream changes groups only as weights let it; `spans`; a node that comes or goes moves streams of its group alone), and pin the answers every version must give | `placement::props_groups`, `node::props_lists`, `control::props_core`, `features/groups.feature` |
| Scoped tokens: what a token reaches, what each request needs, who a connection is | proptest | The scope rule against the rule spelled out (the node's own `__` streams and the usage ledgers `_usage/` reached by no token); the handshake against a table of every token as a client and as a peer, with and without a peers' token | `leader0_wire::serve::props_serve` (the scope rule, what a request needs), `node::props_tokens` |
| A tenant's reader position through the frames gateway (finding 2): it names only writer logs its stream has, as a node holds a scoped token's commit to; the gateway sends it under the nodes' own token, which a node holds to nothing | model test at the code, acceptance | `names_its_writers` is the one rule, at the node (a scoped token, a key) and at the gateway (a tenant, from the stream's ends as its nodes answer them): through a gateway, a writer and a read-only tenant each commit their writer's position and are refused a writer the stream does not have, another epoch of its writer and a stream nobody wrote; `features/gateway.feature`. Not verified: a budget of group names a tenant may hold (none is built; each commit is still a name's length and its stream's writers, kept until its stream's age limit, `LocalNode::expire_positions`; a stream with none keeps it: accepted risk) | `props_gateway::a_tenant_s_requests_reach_its_streams_through_the_gateway_and_nothing_else_does` (`private:tenant-suite/tests/gateway_frames.rs`) |
| A stream's class is decided once (simplification review §3): its own entry or longest class in the config, else its tenant's class in the control plane (`classed`, with where it comes from, `ClassKey`), for the appends, the passes, the listing and the scrape; a tenant's class's readers are one series however many streams (the design notes) | proptest, acceptance | any config of exact names and prefix classes, a name, and a tenant's class or none: the config's precedence first, else the tenant's under `<tenant>/*`, a stream's own entry no class; `features/metrics.feature` (a tenant's class's sessions under one series as they grow from 5 to 25). Not changed: `leader0_stream_*`'s `count` label keeps its own lookup (a compatibility decision); a node counts a tenant's stream under its class once it has learnt the tenants' classes (`plane.asked`) | leader0-export's `config::props_classes::a_stream_is_kept_by_the_config_first_then_its_tenant_s_class` |
| The Community edition (`leader0-node` without `enterprise`; `leader0-mesh` before the split): what it refuses before it writes, and one copy by default | proptest (deterministic) | Each Enterprise setting refused by name and taken by Enterprise; a cluster's `control`/`placement.json`, and the placement `streams.redb` holds, refused; with `--no-default-features`, `Node::open` refuses before the data directory exists, and `target_copies` defaults to 1 (CI's `acceptance-community` runs them on that build); `init --nodes` over 1 and `restore --tenant` refused | `node::props_edition` |
| The binary picks the edition, not the build's features (simplification review §1): the Community binary's `init` writes one copy, a config file that does not say how many copies takes the lesser of three and the nodes it names, in either edition (`NodeConfig::parse`, an earlier change; before, its binary's edition's default: three for Enterprise, one for Community), and a node started by the Community binary (`LocalNode::start`) answers Enterprise-only requests as Community, also in a workspace build that unifies `enterprise` into `leader0-node` | proptest, unit, acceptance | either edition, a config with 1 to 5 copies or none, and a damaged file; a node started by `LocalNode::start` in an `enterprise` build refusing a peer's replicate (as Enterprise-only; since an earlier change, "this binary runs one node; for a cluster run leader0-node (Core)"); `features/single-node.feature` with the Community binary of both builds (the pure one in `acceptance-community`, the `enterprise` one beside the node's in the shards: `private:scripts/acceptance-bins.sh`). Not changed: `NodeConfig::single` and a config read by serde alone keep this build's default (a library caller's), and the `--no-default-features` lib lane stays | leader0-export's `config::props_config::a_config_without_copies_takes_the_lesser_of_three_and_its_nodes`, `node::props_edition::a_node_on_its_own_serves_as_the_community_edition_whatever_the_build` |
| Metrics and positions that do not grow with the sessions: which series a scrape has, and when a reader's position expires | proptest, model-based | The series against the rule spelled out (per class, per named stream, per token); positions against a reference of commit times and age limits, through restarts | `node::props_metrics` |
| Operating metrics (the design notes): a stream's ingest counted after dedup and under its config key, every append timed under the answer its client got, each group commit timed with the bytes it made durable | proptest, model-based | Against a model of the node (which identities it holds, which keys each stream has seen): the counters per key, their sum against what the node holds, the outcomes; the fsync count against `leader0_fsyncs_total`, its bytes against the log's growth, with and without write caching | `node::props_metrics` |
| Repair metrics | model-based, acceptance | Two peers, three passes including two floor refusals. Four nodes, three copies outside the fourth node's placement. Five real nodes under `@mesh-cost`. Counts only, no timing bound | `node::tests::model_acked`, `model_metrics` |
| Histogram buckets | proptest | Each `le` bucket counts exactly the values at or below its bound, for any values, bounds and their neighbours included | `metrics::props` |
| Dedup memory by owner: indexed and recorded ids, and what the indexes hold on to | proptest, model-based | The split after every check, record and tick; the memory against what the maps have room for; nothing after a sweep of idle streams | `dedup::model` |
| Recorded dedup ids indexed in slices between appends (`Dedup::index`, `LocalNode::index_dedup`, the listeners' tick), so a check and a release find little of them left under the dedup lock | proptest, acceptance | An index that takes index steps of any budget between checks, records, releases, confirms and ticks answers every check as one that takes none (a recorded id that meets another batch's claim waits in `deferred` for the check, so a `confirm` between them still reaches the claim: failed first, check, record, step, confirm, check) (`dedup::model::index_steps_between_operations_change_no_answer`; failed first: no step existed); a step takes no more than its budget, drops what the window passed and sweeps as a check does (`dedup::tests`); `features/dedup.feature`: a replica no client appends to holds its recorded ids as indexed, none pending. The tick runs on a runtime worker and only `try_lock`s the dedup lock: one that finds it held returns at once, and the next tick takes what is left. Waiting for the lock blocked the worker, and on two workers a scrape cut short never was (`node::model_dedup_index::a_tick_that_finds_the_dedup_lock_held_returns_without_waiting_for_it`, failed first: the tick waited for the lock; `model_conns::a_scrape_cut_short_holds_its_place_until_its_walk_ends` pinned to one CPU hung 12 of 12 runs before, none after). A tick that indexes nothing is a step of budget 0, which the model above covers. Not modelled in `crates/models`: the step moves ids between two structures of one index, and the DedupGap and DedupRead models' windows do not tell them apart. Not verified: past `dedup_max_entries` a step's sweep and a check's fall at different times, so which ids the cap dropped may differ from the unstepped index's (the cap's own tests hold either way: no id is claimed a duplicate it was not) | `dedup::model`, `dedup::tests`, `features/dedup.feature` |
| A token's append rate: what is admitted, what waits, what is refused | proptest | For any appends at any times, what is admitted carries no more over any stretch than the rate allows plus one burst; a refusal charges nothing; a writer at its rate never waits | `leader0_wire::serve::model_limiter` |
| TLS: which addresses parse and how they are dialed; who a node serves; a certificate replaced on disk | proptest, examples | An address keeps its scheme, host and port and nothing else parses (property); 3 nodes over TLS, a plain client, another CA and another name refused, half a pair not served (examples: the handshake itself is rustls's) | `transport::props`, `props_tls` in `tests/cluster.rs` |
| Events larger than a batch: the SDK's chunk codec and the reader's reassembly | proptest, model-based | Any events round-trip in chunks of any size; a reader from any position yields exactly the events that begin at or after it and resumes at an event's start; whatever chunks are missing it yields only events that were sent, in order; on a cluster against the events sent | `leader0-client`: `props`, `model` |
| An event larger than a batch under a dedup id: acknowledged, it is read whole, once, whichever producer's chunks the nodes dropped as duplicates | `leader0-models` (`ChunkedDedup`), proptest model-based, cluster test, acceptance | Two producers of one event, one stopped or refused at any step: each rule of the producer (`last`, `wait`, `rest`, `derived`) off fails `AckedWhole`. At the code, the producer and the reader against a node of the model's rules, over events of 0 to 3.5 chunks, any delays, a stop and a refusal anywhere | `crates/models/src/chunked_dedup.rs`, `leader0-client`: `model_chunked_dedup`; `sdk_model::an_event_a_second_producer_is_acknowledged_is_read_whole`; `features/large.feature` |
| A producer's retry of an event beside its first copy in flight | `leader0-models` | The node keeps the copy of a dedup id that reaches it first, and batches in flight reach it in any order: `MC_retry` (4 batches, 2 ids, 3 in flight) keeps `FirstSentIsKept` (of the copies that did not fail) with the rule of `Producer::flush` (a batch repeating an id in flight waits), `MC_retry_pipelined` fails it without, and `MC_retry_forgets` fails it for a producer that forgot every id in flight when one batch failed (a review found it; `a_failed_batch_frees_its_own_ids_and_no_others`). In code: the client's model test `events_larger_than_a_batch_come_back_whole_once_and_in_order` (a nightly run of 2,000 cases found it). Not modelled: two producers of one stream sending the same id, where the first to arrive is kept by design; a failed batch of unknown outcome that reaches the node after its retry (no producer can order that) | `Retry` (`crates/models/src/client.rs`) |
| Whom a node says it follows, and its term (`ControlResp::Nodes::follows`, peer protocol 19): absent, nobody, or a leader | proptest, libFuzzer (`control`) | `proto::props::the_leader_a_node_follows_round_trips_and_a_damaged_one_is_refused`: each of the three reads as itself, an answer without it is byte for byte the one before the field, and one cut short, or of other types or out of range, is refused. No Kani: the decoder is serde_json's, which Kani does not finish. No node here fills the field; what the clients do with it is in the rows named for R21 and the SDKs |
| A client moves its appends off a node that stops answering, or was cut off, to the leader another node names (`client::follow`) | Rust model (`crates/models`, `client/MC_follow*`), model tests, Kani, proptest, acceptance | Three nodes and a leadership handed over, with 1 and 2 faults, and four nodes with 2 at once: a node frozen, killed, cut off, or out of this client's hearing alone, healed at any step. `Once`: no copy sent for an answer while the home works and follows the leader. `Ends`: the append is acknowledged. Fourteen rules, a config with each off that must fail ("Following the leader", below). `Asking` beside the rules said once more, over any answers in any order, and held to `clients/conformance/follow.json`; the client at nodes over TCP that freeze, die or are cut off while up to five producers send (`client::follow::model_follow`); `leader.feature` against real nodes |
| The Go SDK does the same (`clients/go/follow.go`) | model and property tests (`go test -race`) | `clients/go/follow_test.go`: `asking` held to `clients/conformance/follow.json` and, over any answers in any order, to the rules said once more; producers at nodes over TCP that freeze, die or are cut off, and elect a leader: no append waits long past the election, each node is sent each producer's batches in order and without a gap, a home that works is never left; a batch's attempts, ended by hand in any order and way, the client closed or the deadline past: told refused only if none that was sent may have stored it; and a test of each fault alone. The protocol is the row above's model. Not verified: that a Go client in front of real nodes moves (`leader.feature` runs the Rust one, and no node here fills the field); the waits are the wall clock's, bounded with what the machine stalled |
| Whether a producer's home stays when an answer that names a leader lists another node first (R21, rule 6): a home that stored one of its own appends since it became the home stays, any other gives way to the node listed first, and a home that fails is left all the same | model tests, the same runs in every SDK | The `first` runs of `clients/conformance/follow.json`, taken by each SDK's home (`Home::listed` in `crates/wire/src/client/follow.rs`, `gate.listed` in Go, `Home.listed` in TypeScript and Python): a home that stored one of its own stays, one whose appends only another node stored gives way, as does one that stored none; a home that stored, then failed, is left for the next in turn, which gives way until it stores one of its own. Each producer chooses its first home by it. Failed first: Go's run of a home whose appends only another node stored, and of the next home after a failure (it counted another node's store and the home before's); Rust's `a_producer_asks_again_and_keeps_its_appends_where_they_moved` (a guessed home that stored its own moved to the node listed first); in Python and TypeScript the home had no such rule (the runs failed on its absence). Not verified: the rule in front of real nodes (`leader.feature` names a leader from the start, so no home is guessed) | `model_follow::a_listed_node_takes_a_home_that_stored_none_of_its_own_as_every_sdk_does`, `clients/go/follow_test.go` (`TestModelAListedNodeTakesAHomeThatStoredNoneOfItsOwnAsEverySDKDoes`), `follow.test.ts`, `test_follow.py` |
| A hedged append: one batch sent to the next node while the first has not answered (`MeshClient::append`; a producer whose nodes name a leader sends it to the leader alone, `model_follow::a_hedging_client_sends_a_slow_leader_s_batch_to_it_alone`, and so does the gateway, `model_follow::a_round_against_a_cell_sends_a_slow_leader_s_batch_to_it_alone`; clusters that name none still hedge) | Rust model (`crates/models`), model test | Attempts that arrive, are answered, or are given up on and arrive later, at any nodes in any order, the batch spreading between nodes, and the append deadline passing at any step with attempts in flight (an outcome unknown; that it is said by the deadline, not an attempt's `rpc_timeout` after it, is timing the model has no clock for: `client::props::an_attempt_in_flight_does_not_outlast_the_append_deadline`): `client/MC_hedge` keeps `AckedOnce`, `HedgeNeverConflicts` and `RefusedStoresNothing`; `client/MC_hedge_encoded_again` (each attempt encoded anew) fails `AckedOnce`, and on one node (`_one_node`) `HedgeNeverConflicts`, `MC_hedge_refuses_in_flight` (a refusal said while another attempt flies) and `MC_hedge_forgets_silence` (a refusal said after an attempt given up on) fail `RefusedStoresNothing`. The mesh side, two attempts of a batch at any two of 3 nodes at once, crashes and a lost disk: `mesh/MC_append_hedged` (one batch; two batches outgrow 15 GB). The code against a reference that tries the nodes in turn: `client::props::a_hedged_append_settles_as_the_nodes_tried_in_turn_say`, for one round of it too (`MeshClient::append_round`, the gateway's for a tenant: the same attempts, at most one to each node, given up on by an `rpc_timeout`, which the model's given-up attempts cover). Which node is next is the model's free choice (any node, any order), so a producer's, hedged among the stream's nodes and failed over to the client's others once none of those flies (`MeshClient::append_to`, `tries` in `clients/rust`), keeps the same invariants; that it is that order: `client::props::a_hedge_goes_to_the_next_node_it_is_told_to_try`, `client::props::a_slow_stream_s_node_is_not_hedged_to_another_but_one_down_is_failed_over`, `props::an_append_is_hedged_among_the_stream_s_nodes_from_its_home_or_all_if_none_say` | `crates/models/src/client.rs` (`hedge`), `crates/models/src/mesh_a.rs` |
| A tenant is answered through the gateway within its own timeout while a node is frozen: an append, a read, the newest values and a position of several nodes, a feed's opening; a delete and a list are sent past it (the first after the node freezes can take longer, if it is the first the gateway asks); a commit when sent again | proptest, unit, acceptance | `client::props::a_request_in_turn_is_answered_in_time_by_a_node_that_can`: 1 to 3 nodes, each answering, refusing the dial, frozen before it or silent after it, any first node: the first that can answers, no later node is asked, a commit is never at two nodes at once. `client::props::a_round_asks_each_node_once_and_a_slow_or_old_one_does_not_hold_it`. The door: `frames::model_append_many::a_tenant_is_answered_within_its_timeout_while_the_node_asked_first_is_frozen`, `frames::model_latest::what_several_nodes_answer_comes_within_the_tenant_s_timeout_with_one_frozen` (each of 3 nodes frozen in turn). An append's safety is the row above's; a read changes nothing, so it needs no protocol model; that it ends in time is timing the models have no clock for | `crates/wire/src/client.rs` (`ask_in_turn`, `append_round`), `crates/gateway/src/frames.rs`, `features/cluster/gateway.feature` |
| A list and a delete wait one timeout for the peers that do not answer, however many, and a third of one for those that take no dial | cluster test, acceptance | `props_list::frozen_peers_cost_a_list_and_a_delete_one_timeout_and_later_ones_a_third`: 5 nodes, two frozen with their links open, then with them let go; the list is refused, not short, and the delete holds and reaches the frozen nodes once they run. A live peer slow to take a dial is passed over too: a list counts it silent, a delete goes by the row below | `crates/cluster/src/node.rs` (`ask_peers`), `features/cluster/gateway.feature` |
| A delete that is done is above every writer and every owner acknowledged on two nodes before it began, whichever peers did not answer it and while the stream moves; and each node that answered, the ones the stream is leaving too, has applied it when it returns, unless it takes longer than a timeout to store it (`a_delete_reaches_a_node_its_stream_is_leaving`, `a_delete_waits_for_each_node_that_answered`) | `leader0-models` (`deletes/Counted`), proptest, unit | 4 nodes, a stream moving from three of them to another three, a batch and an owner's promise stored in any order, the delete at any node of the new list, each peer answering both questions in turn or silent at either, the leaving node handing off and the asked one settling at any time. Off, each fails: EachList (all but one of the nodes answer, by the list before and by the one now), Named (a list an answer names counts, for a node that never went by it), Again (the node looks at its own copy once more after the answers) with `WriterDeleted`; BothAnswers (a node counts once it answered both) with `OwnerHeard`. At the code, the count against a reference of any lists and answers, and deletes at a node whose peers are down, refuse a question, name an earlier list or are slow to apply it, or that is handed a batch meanwhile. Not covered: a batch written with `copies: 1`, whose one node may be the silent one | `crates/models/src/deletes.rs`, `node::tests::props_counted` |
| A delete that is done is on two of the stream's nodes (its one node, if it has one) by each list of nodes the node that took it goes by once its record is acknowledged, a list taken while the record was on its way too: too few of a list's nodes say that they have all of the stream, and lack the delete, for a reader to be told so (`a_delete_in_flight_as_its_node_takes_a_list_counts_by_that_list_too`) | `leader0-models` (`deletes/Recorded`), unit | 4 nodes and three lists (two nodes, the other two, then three; or, `MC_recorded_overlap`, lists that share nodes), each node taking each list, following the logs of the nodes of the lists before and settling at any time, the record stored at any time on the node that took the delete and on its peer. Off, each fails with `DeletedServed`: AtAck (`MC_recorded_as_begun`: only the list it began with counts), Since (`MC_recorded_last_list`: only the last one), After (`MC_recorded_not_after`: a node settles with the log of one that does not go by the list yet). At the code, a delete whose peer stores the record after the node took no list, one, or two. Not covered: a node that fails, or that is taken as silent and left out of a settle; a list that only a peer's answer names (`Counted`'s rule Named asks its nodes, and this does not count it); a delete sent again | `crates/models/src/deletes.rs`, `node::tests::props_counted` |
| The dedup window and its cap; an idle stream's index swept; the window's clock: counted on the process's start plus a monotonic clock (`dedup::Clock`, `node::dedup_now_s`), and an index never lets its second run back | proptest, model-based | Against a map of each id's last-kept second (`dedup::model`); a stepped clock: ids checked at seconds that pass, a wall clock set back or forward between (it reads no wall time after its start), and an index handed seconds that run back, every resend within the window of its kept second a duplicate (`dedup::props_clock`, failed first: a window of 60 s, ids at 1000..1100 s, the clock set back to 900 s, a resend at 901 s and at 1000 s both new). Not modelled: the Dedup models in `crates/models` (`dedup_gap`, `dedup_read`) take the window by accept times of one clock, as abstracted; a node's clock stepping is not in them. A restart's rebuild reads the log by wall time (a range) and counts the ids it records on the monotonic clock | `dedup::model`, `dedup::props_clock` |
| Restarts: a compacted stream's newest values, a rebuild beside an older node's `floors` file refused, naming it; a restart within the dedup window holds the hot budget and indexes only streams with ids, and wakes a stream over the budget once, not once a record; its rebuild starts at the oldest sealed segment that holds a batch within the window (`window_start`), whatever order the segments' times are in: a copy keeps its append time, so a segment of copies alone is older than those before it | proptest, unit | `the_dedup_window_starts_at_the_oldest_segment_within_it` against a scan of every segment, times in any order; `a_restart_after_a_delete_s_rewrite_holds_the_window_s_ids`: a real rewrite and a restart, a recent id resent (both failed first: the ids before a segment of old copies were forgotten, and the resend stored). `features/dedup.feature`: the same on a real node | `node::props_restart` |
| One log a directory: a second open of a segment log's directory, in the same process or another, refused before it reads or changes anything; the holder goes on; a successor opens it once the holder is dropped or its process ends; a second node on a data directory refuses to start, and a node opened again in one process waits for the one before; a node shut down in place (`Node::shutdown`) lets its directory and ports go at once, whoever still holds it, and takes no write after, nor answers a request on a connection it took before | proptest (model-based), examples | Two handles opening, appending and dropping in any order against a model of who holds the directory and what was appended (the codebase audit of 2026-11-27, finding 2: two handles both acknowledged LSN 1). Not in a protocol model: the lock is the operating system's, with no protocol of the log's | `props_lock` in `crates/storage/tests/log.rs`, `node::props_restart`, `node::model_append_many::a_stopped_node_answers_nothing_on_a_connection_it_took_before`, `features/storage.feature`, the restarts in `crates/cluster/tests/cluster.rs` |
| Recovery: the index replay in chunks of any size, with late, twice-logged and replaced batches, from nothing and from a checkpoint; what a start says of its phases; its probes; a start killed at any step | proptest, model-based, examples | A replay that absorbs segments on the way against one that keeps the log in RAM and against the live store  An absorb leaves the store's lock free at least a third of its length, sampled from another thread (`model_replay::absorb_leaves_the_store_s_lock_free_between_slices`, an earlier change: one lock grant a slice stalled appends for the whole absorb). Not verified: what an append waits through a pass, a timing (measured by `crates/cluster/tests/copy_forward.rs`, `private:results/copy-forward.md`; no acceptance scenario on the debug binary tells it apart) | `store::model_replay`, `store::props_recovery`, `node::props_recovery`, `summary::props`, `props` in `crates/storage/tests/log.rs` |
| The whole path (SDK, mesh client, RPC, node, store, WAL) on a 3-node cluster, one node down then repairing | proptest, model-based | Reads, resumes, ends and latest values against what was acked | `crates/cluster/tests/sdk_model.rs` |
| Deletes followed to every copy: a node's disk and the archive rid of a deleted stream's bytes within the bound, through nodes down for the delete, crashes, restarts, stores that do not answer and an archiver taken over; at the code, a node given batches, deletes, passes at a clock of its own and restarts, against what each delete doomed and what the disk's files hold; the staircase of what is doomed against every delete kept; the checkpoint's new field round-tripped and refused damaged | `leader0-models`, proptest (model-based) | A bound in time over interleavings of passes, repair, crashes and failures; at the code, a search of every file of the node's directory | `Followed` (`crates/models/src/deletes.rs`), `FollowedDisk` (`crates/models/src/deletes.rs`), `node::model_followed`, `store::props_doomed`, `summary::props`, `node::model_archive` |
| The off-site archive and a restore: one node of a stream's list archiving it at a time, taken over when its heartbeat in the store is stale, through a store that loses a PUT or its answer or tears an object, crashes, retention, a delete, a destination per tenant, and a restore of what the store holds | `leader0-models`, proptest (model-based), libFuzzer | Its failure modes are interleavings of a pass with retention, a crash and the store's faults; the restore is against a real node's log | `Archive` (`crates/models/src/archive.rs`), `RestoreTenants` (`private:crates/models-private/src/archive_tenants.rs`), `node::model_archive`, `archive::props` (the chunk codec's in `crates/export`), `tenants::model`, `fuzz` (`archive`: a chunk) and `private:tenant-suite/fuzz` (`archive_control`: the control plane's parts) |
| The archive packed across logs: each archiver puts one object a pass holding its logs' new chunks and the marks of what it decided (a log's delete, its retention floor; on each chunk where the log began and its generation), and one compactor rewrites objects judging from the store alone (private:results/archive-packing.md; modelled before it is built) | Rust model checker (`crates/models`, `archive_pack.rs`) | Two archivers of 2 logs of 2 batches: appends, retention on the log's nodes, a batch replaced by other bytes from a sequence on (the log's next generation), a delete on the log's nodes, a move of a log between the archivers (its new archiver resumes from the store); objects of chunks and marks (4 in the store, in any order, the two logs interchangeable), a torn PUT, a crash that loses an archiver's memory and its compaction in flight, compaction in two steps (read an object, then put its rewrite and delete it), an object dropped whole, the store's sweep of torn objects. pr: each fault alone with a move: 1 tear (7.3M states, 25 s), 1 crash (1.5M, 5 s), 1 replace (8.9M, 28 s); nightly: each pair of faults without a move (4.5M, 25M, 5.9M states; 115 s). Invariants `Lost` (a log the store has held no delete of, archived as its archiver counts it past what a restore of the store alone gives back, without a hole, from where its nodes begin it), `Resurrected` (a restore gives back a log the store has held the delete of), `Ambiguous` (a restore takes an older generation of a sequence than the store holds). Each rule turned off fails: a log counted archived only once its object reads back whole (`Lost`), an archiver new to a log counting only objects that read whole (`Lost`), compaction deleting the old object only once the new one reads back whole (`Lost`), compaction judging from the store's marks alone, not the log's nodes (`Lost`), a restore leaving out a log the store holds the delete of (`Resurrected`), an object dropped whole only once every chunk in it is dead (`Lost`), a mark kept while another object holds a chunk of its log below it (`Resurrected`), a restore taking the newest generation of each sequence (`Ambiguous`), one compactor of an object (`Resurrected`: two of one object); each object compacted by the node that put it (`owners`, the code's) holds too: pr with a move (1.0M states) and a crash (2.1M), nightly with a tear (10.2M) and a replace (12.6M); and the design before marks, each object compacted by the node that put it by what it knows of its logs (`per_owner`), fails once a log moves (`Ambiguous`; it holds without the move). Not modelled: takeover of a log between archivers within a list, per log as the Archive model has it and unchanged; the compactor's own takeover (the first fresh node, as the control plane's state, under the Archive model's Deadline) | `crates/models/src/archive_pack.rs`. Not built yet: no code to check against it |
| The archive's code (packs, its only objects): the pack's format, the writer of chunks and marks, a node's resume from the packs' indexes, a restore over packs | proptest, model test, Kani, acceptance | `leader0_export::archive`: a pack's index round-trips and refuses damage, a flipped byte, a cut, another version, another length (`props`); the judge of what is live (`Stored`: dead, taken, needed) agrees with `archive_pack`'s `dead`, `chosen` and `needed` sequence by sequence (`model_pack`); `parse_index` never panics and accepts only chunks in order within the pack (Kani, `leader0-cluster` `archive::proofs`, an index of 54 bytes: one chunk of a log with empty names, or marks). Real nodes over a `file://` store (`model_archive`): one pack a pass for every log, a restore from packs alone; a delete and a trim as marks (a restore leaves the deleted log out and starts the trimmed one at its floor, also for a quiet log by the look at everything); a replaced batch restored as it is now; a torn and an unanswered pack counting for nothing; an object of a writer log's own (an archive before packs) refused by a restore. `features/archive.feature`: a packed archive restored after a node killed, a deleted stream left out, a chunk damaged or missing refused Compaction (`leader0_node::tier`, `Packer::compact` and `Packs::kept`, moved there in U3 with `put_pack`, `read_index` and `get_packed`, which the archive's `Dest` now uses as a `Packer`): `model_archive::the_first_fresh_node_compacts_the_packs_of_one_that_is_gone`, `archive::model::a_chunk_a_later_pack_of_the_node_s_holds_is_compacted_away` (`dedupe`), `archive::model::the_first_fresh_node_finds_a_tomb_for_a_gone_node_s_pack_within_a_pass` (`owners`), and the Core uploader's `tier::model_tiered` (below) | Not verified: (U5, below: the archive now compacts with `compact_grace_ms`, `Packer::reap`) |
| One object store for cold tiering and the archive (the design notes, U0; modelled before it is built): a `tier: true` log kept in `PCAP` packs past local retention and read online by a ranged GET of the pack its node's `REMOTE` table names, while compaction rewrites packs under live readers | Rust model checker (`crates/models`, `tiered.rs`) | One log of one node: appends, local retention (`Floor`) and remote retention (`RemoteFloor`), a delete with the store up or not, a replacement that empties the node's `REMOTE` table (and, the log all off its disk, what it knows of the log) then its adopt from the store; packs of a chunk and the marks of their put (3 in the store), a torn PUT, an upload's read-back, compaction in two steps (rewrite put, then `REMOTE` moved and the old pack deleted), a cold read in two steps (look-up, then the GET). pr: 3 batches, 1 tear, 1 replacement (1.6M states, 2 s); nightly: 4 batches, 2 tears, 2 replacements (38.7M, 62 s). Invariants `NoDataLoss` (every sequence acknowledged, not deleted and above the remote floor is on the node's disk or in a pack that reads whole), `Readable` (a cold read of such a sequence returns it), `NoResurrect` (no read returns a sequence deleted). Each rule turned off fails: a chunk recorded only once its pack reads back whole (`NoDataLoss`), a replaced node adopting only packs that read whole (`NoDataLoss`), local retention of `tier: true` trimming only below what the store confirms (`NoDataLoss`), compaction cutting `tier: true` chunks at `RemoteFloor` and tombs, not `Floor` (`NoDataLoss`), a cold read looking its sequence up again on a 404 (`Readable`), a `tier: true` delete reading the store first and refused while it is down (`NoResurrect`), compaction deleting the old pack only once the rewrite reads back whole (`NoDataLoss`). A node new to the log or restarted behind what its peers put adopts the store before its pass (`adopt_first`, an earlier change's rule: off, a pass puts a chunk a whole pack holds already, `NoStalePack`, `MC_tiered_no_adopt_first`). The model's own find: a read that looks up again only once fails `Readable` (`MC_tiered_retry_once`: two compactions within one read delete the rewrite the retry took), so a read looks up again while the look-up names another pack. Not modelled: `by_record`, `owners`, `marks_kept`, `dedupe` (`ArchivePack`'s, two logs and two compactors); `tier: false` (`Archive` and `ArchivePack` as they are); the grace window before an old pack's delete (only makes the race rare) | `crates/models/src/tiered.rs` |
| Cold reads and the tier policy against the real code (the design notes, U4; the Tiered model's rules on a node alone): `tier: true` local retention only below the contiguous end `REMOTE` confirms (`tier_gate`, `tier::trim_tiered`), a tier log's floor mark and chunks' `begin` its remote floor from `remote_retention_ms`, never past the node's own floor (`remote_floor`, `tier::remote_floor`), a cursor read below what the node holds served from the chunk `REMOTE` names by a ranged GET, looked up again while the look-up names another pack and the scope adopted once when it names the same (`reads`, `read_retry`, `Uploader::read_cold`, `LocalNode::read_tier_cold`), reads only once a look at the store went through on the node's disk, recorded there (`Uploader::adopted`, `Db::adopted`; in a cluster once every archive destination looked at everything), so a node restarted with the store away reads what it holds and one replaced empty looks first, a tier stream's delete asking the store for its epochs and refused while it does not answer (`ask_on_delete`, `Uploader::epochs`); `Class::tier` and `remote_retention_ms`, the control snapshot's format 7 | proptest (model-based), property tests, acceptance | `tier::model_tier_reads`: the real node and uploader over a `file://` store with a tier stream kept for good, one kept an hour and a half in the store and a mirrored one, appends, passes now and two hours on, torn PUTs, the store down and back, deletes, retention past every batch, cursor reads from the start, a read held after its look-up while a delete's compaction runs, restarts and the node replaced empty; after every step every acknowledged batch of a tier log not deleted is on the disk or in a row that reads whole, and a read serves per log what was acknowledged, byte for byte, from the first batch but what remote retention may take, nothing of a deleted log (24 cases a run). Its counterexample from an earlier change's mutants baseline (a delete after a torn PUT, the store up, refused: a delete's look at its scope compacted, and the torn rewrite failed the look) is kept as `a_delete_after_a_torn_put_with_the_store_up`; a scope's look now leaves a failed compaction to the next pass. Each rule turned off in the code fails it: the gate (data lost), the remote floor (a read short), the cold read itself, the read before the first look (a replaced node reads nothing); the Ask and the read's look again are the property tests' below. Its finds: a replaced node's read looked at `REMOTE` before the store (now `adopted` first); a look only when a log needs the store (a review's suggestion) misses a log only the store holds once the replaced node holds a newer one (now the look recorded on the disk); a feed read only the logs with news cold, never a log only the store holds (now every log `REMOTE` names). `tier::props_tier::a_cold_read_looks_again_while_compaction_moves_its_chunk` (two compactions within one read, and the grace window), `a_replaced_node_deletes_above_the_epochs_the_store_holds` (`ask_on_delete`: refused with the store down, then a floor above the store's epochs, nothing read again), `a_look_at_one_scope_is_not_a_look_at_the_store`, `a_tier_log_is_trimmed_only_to_its_first_hole_in_remote_and_not_while_it_does_not_read`, `a_cold_read_serves_nothing_of_a_log_deleted_before_or_during_it`, `a_tier_stream_on_the_disk_reads_with_the_store_away` (and restarted with the store away; a node replaced empty says try again), `a_tier_stream_off_the_disk_is_listed_until_deleted` (ListStreams), `a_batch_durable_while_a_pass_syncs_waits_for_the_next` and `a_stream_deleted_again_during_a_pass_waits_for_the_next` (what a pass settles, each held at a test gate mid-pass), `a_look_at_one_scope_leaves_the_live_ratio_of_the_store`, `a_cold_read_the_store_does_not_answer_says_try_again`, `a_row_naming_a_pack_gone_is_pointed_at_the_copy_the_store_holds`; `node::model_tier_events::a_tier_session_s_events_are_rebuilt_from_the_object_store` (an arena class's event from its log's chunks, `LocalNode::tier_pack`, and refused with the store away); `node::props_config::a_tier_class_takes_an_age_limit_and_a_store_and_nothing_that_drops_first` (the refusals, `remote_retention_ms` without `tier` too), `node::props_config::a_timed_read_of_a_tier_stream_from_the_store_says_no_time_for_its_batches`; `tenants::model` (format 7, `TENANT_BYTES` grown for the field: its find, a class at its longest past its room). `features/object_store.feature` (`@community`): a tiered stream read whole after local retention, across a compaction, a kill and the node replaced empty; the store down: the tiered stream kept on disk and the mirrored one trimmed, a tiered delete refused and a mirrored one not; remote retention's read beginning past the first batch; a node restarted with the store away reading a tiered stream from its disk; a tiered stream off the disk listed; the config refusals | Not verified: Enterprise here (the U5 row below) | `tier::model_tier_reads`, `tier::props_tier`, `features/object_store.feature` |
| The cluster's archive on the Core uploader (Core since an earlier change; per-tenant destinations are Enterprise), one `object_store` config (the design notes, U5): the archive's owner pass is the uploader (`Dest` holding the one `tier::Packer` the uploader holds too, an earlier change, `Uploader::record`, `commit`, `take`, `moved`, `compact_marked`), its resume state the `REMOTE` rows recorded after read-back, compaction with `compact_grace_ms`; every node records `REMOTE` rows for the tier logs it holds from its peers' packs (`refresh_tier`) and trims and reads them cold by the tier rules; a node behind its peers adopts before it puts and puts none of its own (`adopt_first`); `Ids` off for tier streams; `object_store.takeover_ms` and `destinations` Enterprise-only, refused by name on Community | proptest (model-based), model tests, property tests, Rust model checker, acceptance | `node::tests::model_archive::model_tiered` (real cluster nodes over a `file://` store, 3 nodes): `a_tier_stream_on_three_nodes_reads_whole_from_any_node` (proptest, appends, passes, trims, any node's cursor read whole against what was acknowledged), `a_node_behind_its_peers_takes_their_pack_and_puts_none_of_its_own`, `a_cold_read_on_a_node_that_does_not_put_follows_a_compaction_under_it`, `a_tier_stream_s_chunks_are_its_batches_whatever_the_dedup_window` (`Ids` off); `a_tenant_s_tier_stream_reads_from_its_own_destination_on_any_node` (`Uploader::get_cold`; a node replaced empty's delete finds the epoch in the tenant's destination, `Uploader::epochs`), `a_tier_class_asked_of_a_node_with_no_object_store_is_refused` (and of a node with its own `retention_ms`), `model_archive::a_stream_deleted_again_during_a_pass_waits_for_the_next`, `a_deleted_tier_log_gets_one_tomb_from_the_node_whose_packs_hold_it` (`Dest::owns`), `a_node_restarted_with_the_store_away_reads_what_it_holds` (`Db::adopted` set by the archive's passes); `tier::props_tier::compaction_leaves_another_destination_s_pack_alone`; `node::tests::an_enterprise_node_archives_by_its_object_store_and_puts_nothing_twice`; `tier::props_config::the_enterprise_fields_round_trip_and_a_community_node_refuses_each_by_name`; `config::props_config::an_archive_section_is_refused_naming_object_store` (leader0-export: an `archive` section, read as its `object_store` by the release before alone, refused by name in place of it or beside it; `null` read as absent; failed first: it was read) and `a_config_that_still_names_the_packs_store_is_refused_by_name` (`null` and `pack: false` read as absent); `tiered.rs` `adopt_first` (above). `features/archive.feature` (`@object_store`): a tier stream on 3 nodes trimmed and read from the store by every node, the owner killed and another taking over, a node restarted behind its peers putting no pack; `features/community.feature`: `object_store.takeover_ms` and `object_store.destinations` refused by name; an `archive` of the release before refused by name had a scenario on the Community binary until E5, and a cell's refusal of it is `features/config.feature`'s row (the cell's parser, not this one); `features/delete.feature`: a tiered session's delete | Not verified: tenants' destinations (`destinations`) under the Tiered model, whose one store stands for them (a delete asks every destination, tested above; a qualified pack name is read but not adopted again on a 404); the model's one log of one node stands for each node's own (peers' interleaved rows are tested, not model-checked) | `node::tests::model_archive::model_tiered`, `tiered.rs`, `features/archive.feature` |
| One object-store sync loop (the design notes §6.2; modelled before the merge, and each loop as it was checked against the model): a node alone's passes and a cluster destination's are one loop, `tier::Sync` (each log, `Sync::log`; the packs it fills, `Sync::flush`; the compaction its marks call for and the reap, `Sync::finish`), with `tier::Owner` the policy (`Alone`; leader0-cluster's `Own` for a `Dest`), and one look at the packs' indexes (`Uploader::view`); stream splitting (§7.2): a stream with `split_stream_bytes` in a pass's pack goes to a pack of its own, `PCAP` 3's `SPLIT` flag, never put again for space (`Pending::split`, `Packer::compact`), `PCAP` 2 read as shared; the upload limit (§7.2): `obj::Uploads` on `Bucket::put_object`, `upload_bytes_per_sec` past `upload_burst_bytes`, lifted while the disk write gate is closed (`Uploader::lift`), the tenants' GCRA `Limiter` with its burst and wait as fields | Rust model checker (`crates/models`, `sync.rs`), proptest (model-based), property tests, Kani, acceptance | `SyncLoop`: one log of up to two nodes over one destination (node 0 first of the list, node 1 taking over when its heartbeat lapses), appends, a delete, local retention below what a node's `REMOTE` confirms, remote retention, packs of a chunk and the marks of its put (4 slots), a pass's PUT then its read-back, a torn PUT, a PUT whose answer is lost, a crash mid-pass (the PUT lands, its record does not), a look (packs cut short removed by a writer, the whole packs taken into `REMOTE`), compaction in two steps, a cold read on either node, heartbeats, the look's end, a lapse. pr: 2 batches, one each of tear, loss, crash and lapse (10.6M states, 45 s). Invariants `NoLoss`, `NoEarlyDelete` (no pack removed while its remover's `REMOTE` names it for a live sequence off the disk), `Idempotent` (no pass puts a chunk of a sequence a whole pack holds), `OneWriter`, `Deleted` (a delete not settled while the store holds the log's bytes and no tomb), `Readable`. Each rule turned off fails: `confirm` (`NoLoss`), `look_first` and `look_after_fail` (`Idempotent`), `deadline` and `handover` (`OneWriter`), `settle_by_count` (`Deleted`), `moved_first` (`NoEarlyDelete`), `look_on_miss` (`Readable`). The loops as they were: the destination's kept every rule (`MC_sync`); the node alone's lacked `look_after_fail` and fails `Idempotent` (`MC_sync_core_before`: a PUT whose answer was lost put again), its fix's test failing first (`tier::props_tier::a_put_whose_answer_is_lost_is_looked_for_not_put_again`). The merge's other finds, each a test that failed first: the node alone's look kept `REMOTE` rows of a pack whose index no longer reads (`rows_of_a_pack_whose_index_does_not_read_go_at_the_look_and_are_put_again`); the destination's loop took a log trimmed whole before any chunk held it for one held at a hole, noted again every pass (`tier::model_tiered`, its counterexample kept in `proptest-regressions/tier.txt`). Splitting: `tier::props_split` (a scope's items split by stream at the bound, each once, in order), `archive::props::a_pack_says_whether_it_is_split_and_a_pack_of_format_2_still_reads` (and refuses a flag it does not know), `tier::props_tier::a_hot_stream_s_expiry_leaves_the_quiet_streams_pack_as_it_is`, `clients/fixtures/archive.json` (`PCAP v3`, `PCAP v3 split`, `PCAP v4 refused`), Kani `archive::proofs::any_pack_head_is_refused_or_holds` (`walk_head`, any 10 bytes). The limit: `leader0_wire::serve::model_limiter::uploads_keep_to_their_rate_past_one_burst_and_are_never_refused`, `tier::props_tier::uploads_wait_for_their_rate_and_not_while_the_disk_is_short`. The code review's finds, each a test that failed first: a pack's PUT waited for the upload limit after the look was asked, so its turn could come after the look stopped holding (`deadline`; now asked once the turn comes, heartbeats and the control state past the limit: `archive::model::a_pack_whose_turn_comes_after_the_look_is_not_put`); a log with a batch durable past the pass's sync was taken for done (`a_log_with_a_batch_past_the_pass_s_sync_is_not_done_with`); a delete's compaction waited for the pass's end, lost when a later PUT failed (now at each flush: `a_delete_s_packs_are_compacted_though_a_later_put_of_the_pass_fails`); `upload_bytes_per_sec: 0` refused at the start (`the_object_store_s_config_is_read_strictly_with_its_defaults`). a torn PUT and a lost answer put again had a scenario on the Community binary until E5, and have one on a cell's archive (`features/archive.feature`, its `bucket.rs`, not this loop); `features/object_store.feature`: a busy stream's packs its own, its age limit leaving the others' as they were; appends' p99 under an upload limit while a backlog uploads, and the wait in `/metrics`; `features/archive.feature`: the archiver frozen past the bound, another taking over, the frozen one run again putting nothing twice | Not verified: the export's own pass (`export::Exporter::pass`) stays a loop of its own (its lease is the destination's look, `Dest::first`, and its PUTs wait for the upload limit; the ExportTakeover model is its); the model's one log stands for each log of a pass, and a pass's logs run one after another under one look; the limit's lift is checked at a pass's start, not under each PUT | `crates/models/src/sync.rs`, `tier::props_tier`, `tier::props_split`, `features/object_store.feature`, `features/archive.feature` |
| The derived Parquet + Delta Log export (E1; `crates/export/src/export.rs`, the `export` feature): a node alone writes each export class's events (`StreamConfig::export`) as Parquet files under `topic=/dt=[/hr=]` and commits them, with each writer log's watermark (`txn`), in a hand-written Delta log (protocol, metaData, add, remove, txn), `PutMode::Create` a version; reads below `Wal::sync`'s LSN, a tier class's trimmed sequences from `PCAP` (`Uploader::read_cold`), a `tier: false` class's counted as skipped; the window by accept time over the ids exported, rebuilt at a start from the node's own disk and no file of the table (`export::ids`: a list in `streams.redb` written before each commit, and the node's log for what a watermark is past it, a disk lost or a stream taken over); a deleted stream's files and expired ones removed, then deleted after `compact_grace_ms`; a trace-codec stream decoded (`leader0_wire::codec`'s reader, resumed at its chain's reset); E2: promoted typed columns and a partition key (`Identity` or `Hash(N)`) from the dedup key, a JSON pointer or a stored span's attribute, the key's value sanitised into its directory (`key_value`, `key_dir`), `max_open_partitions` a commit, overflow to `_other`; `tier.rs`, trim and cold reads unchanged | Rust model checker, proptest (model-based), property tests, Kani, acceptance | The `Export` model below (M0). `export_tests::model_export::the_export_takes_the_reference_s_steps`: a real node alone over a `file://` table, keyed appends whose ids repeat (the write path's dedup off), deletes, a commit failing after its files were put (orphans), the node restarted, passes; after every pass no row twice, no id twice, only rows the reference holds, and at the end exactly its rows (24 cases a run). Breaking `rebuild` or `deletes` in the code fails it. `export_tests::model_ids`: a restart with the table's data files gone still skips a copy (Delta and Iceberg), the list lost it is the log's and listed again, a wiped node's stream waits for its logs, a loaded table takes over a stream with its ids, a log no node holds is given up once, a replica short of the watermark waits, a replaced node reads a log whose start retention took everywhere, a stream given up is not waited for again after a failed pass, has every id held here and has its logs looked at again, a waiting stream's ids are not swept, a commit in a pass that learns of a gap and a stream back from another node are filled first (these three and the newest row by stream are tests alone: the model has one stream and one log of ids a table), a deleted stream leaves the list, its rows waiting or not, and the list is a reference's by table. `features/export-cluster.feature`: the exporting node replaced by an empty one, no copy exported again. `export::props`: a partition value round-trips and only its own escape reads; a file's path reads back as its partition and a damaged one as none or as its own; a Delta log replays to what was committed; a damaged commit (cut, an add not its path's partition or untagged, a newer protocol, another partitioning, a bad line) refused whole; a Parquet file round-trips (promoted columns, nulls) and a cut one is refused; a first commit with no protocol is refused; the calendar; the window, a window apart at its edge either way; E2: a key value's directory neither traverses nor collides (with another value, the overflow's or Hive's null) and a hashed key is one of its buckets, a value is taken where its source says or is null, column names checked and fixed for a table. The model test's table has a key from the dedup key, a promoted column and `max_open_partitions` 1: every row's column is its payload's and its partition its key's or `_other`. Kani: `export::proofs`, a byte at a time, as `escape` and `unescape` take it (`escaped`, `unescaped`): a byte's escape holds no `/`, reads back, and starts with `%` exactly when it is one (prefix-free, so a value's directory is its own); the decoder never panics on any 4 bytes and reads only what `escaped` writes. Run with `--features export` (ci.yml's and nightly.yml's `kani`); the first harnesses, over whole strings, ran CBMC out of memory (UTF-8 validation and allocation), so the strings are `props`'. `features/export.feature` (`@core`, on a one-node cell): DuckDB's `delta_scan` reads the topic under its partitions; a node killed mid-export resumes with every event once; a deleted stream leaves the table and the directory; a dedup id once although the log holds it twice, across a restart; a cardinality bomb (500 symbols, 4 partitions a commit) in `_other` with its prices, no commit putting more than 4 key partitions and 5 files; a trace-codec session as its requests (the build with the codec) | Not verified: once `crates/node` is deleted, until they are ported to the cell's `Host` (#383), the export's code, whose model and property tests drive a `LocalNode` from `crates/node/src/export_tests/`; the window over a log kept for less than it once the list is lost (`MC_export_ids_lost_short_log` exports a copy: the operator is warned, `short_logs`); an id's copy at the window's very edge after a commit that never landed; tenant deletes in code (a node alone has no tenants; the model's delete stands for a tenant's, each of its streams' floor; Enterprise destinations are E3); a Parquet file damaged inside (no page checksum is written: a cut is refused, a flipped byte may read); Kani on the Delta log's JSON (serde_json: not within Kani's reach); the DuckDB scenario was run in CI only | `export_tests::model_export`, `export::props`, `features/export.feature` |
| The Delta log cleaned up while a writer of the table was away (its commits up to a checkpoint deleted) | `leader0-models` (`ExportShared`), tests in `model_export`, acceptance | The `ExportShared` model's `look`: a node commits only where the log says no version past the one it read, else it reads the table from the checkpoint and commits after it. `MC_export_shared` holds with one cleanup at any step, which may leave any one commit; the rule off (`MC_export_shared_no_look`), or a look at the last commit read alone (`MC_export_shared_look_at_the_last`), fails `NoStall`. The code (tests: the model has one table and no merges): a commit and a merge after a cleanup, of the events' table and of the agents' messages, are in the table a reader finds from its checkpoint, the last commit read left there or not, and the compactor's pass reads the table again, one made again included. `features/export.feature`: a node exports on after a compactor's merge and a cleanup. Not verified: a cleanup between the look and the commit just after it (the log's retention is days) | `Exporter::land`, `Exporter::past`, `Exporter::missed` (`crates/export/src/export.rs`) |
| E3: a cluster's export: each stream's archiver exports it (`Dest::first`, the last look), to its tenant's table, another node taking over when it dies | Rust model checker, proptest (model-based), acceptance | The `ExportTakeover` model below: two nodes, the lease moving, an old owner still committing, a crash (a pass ended before it commits) and a delete; `Once`, `NoLoss`, `NoResurrect`, each rule off failing one, and with no lease at all it holds. `export_tests::model_export::two_nodes_exporting_one_log_keep_each_event_once`: two real nodes holding one log export to one table at random, the reference each event once after every pass and every event at the end. `a_stream_another_node_exports_waits_and_is_read_once_this_node_does`, `archive::model::a_stream_s_exporter_is_its_archiver_by_the_last_look` (cluster). `features/export-cluster.feature`: the exporter of a stream killed mid-export on a 3-node cluster, another finishing, each event once | Not verified: a tenant's own bucket (its table is a scope under the export's url: a control-plane record of an export destination is not built) | `export_tests::model_export`, `archive::model`, `features/export-cluster.feature` |
| E5: compaction and Delta checkpoints. Delta replay compatibility: checkpoints are applied layout-first regardless of row order; a commit with `commitInfo` (Delta Kernel's and delta-rs's) is accepted without a trailing newline, while this node's own cut at a line's end, truncated, blank, duplicate-action and duplicate-key lines are refused (review of this change: a key given twice dropped an action, and a cut before a newline applied part of a commit); UUID (JSON or Parquet) and multi-part checkpoints the replay would need (refused by name; one whose commits are all listed is passed over: review of this change), `delta.appendOnly` (review of this change: it forbids the removes this node writes), non-parquet metadata formats, unsupported protocol/table features, deletion vectors and unknown actions/fields fail closed while standard metadata fields (`name`, `description`) are accepted and checkpointed; Hadoop URI path encoding and relative log-path naming (including `_staged_commits/`) are adapted from `delta-kernel-rs` (Apache-2.0, `NOTICE`) and covered by `export::delta::props` (`every_ascii_byte_encodes_or_passes_as_hadoop_does`, `paths_round_trip_and_invalid_utf8_is_refused`, `log_file_names_and_refusals`) and `export::props` (`a_commit_without_a_final_newline_and_reordered_checkpoint_rows_read_back`, `unsupported_delta_features_and_actions_are_refused`, `uuid_and_multipart_checkpoints_are_refused_by_name`, `a_doubled_key_and_an_own_commit_cut_at_a_line_s_end_are_refused`, `an_append_only_table_is_refused`, `a_checkpoint_of_another_kind_the_replay_does_not_need_is_passed_over`). Each pass merges a partition's files under `target_file_bytes` into one once it holds `compact_files` (10), the smallest first up to `target_file_bytes`, in one commit that removes them and adds it (`Exporter::compact`, `merge`): its rows less those of a log deleted below or past retention, dropped if a delete came while it was written, committed by `PutMode::Create` only while every file it merges is live in the version it lands on (refused: the versions missed are read, the watermarks checked as a commit's). Every `checkpoint_interval` (10) commits, a Parquet checkpoint of the table (`checkpoint`: protocol, metaData, watermarks, live files, removed ones) and `_last_checkpoint` naming it; the node's own replay starts from the newest checkpoint listed, whatever `_last_checkpoint` says (a writer of an older version may have put it last, or its checkpoint may be gone: review of an earlier change) (`Table::of_checkpoint`, its actions applied as a commit, `apply`'s checks). A purged file's tombstone leaves the table, and a checkpoint holds those within `compact_grace_ms` alone (review of an earlier change: they grew without bound). A merge that dropped rows is `dataChange: true` | Rust model checker, proptest (model-based), property tests, Kani, libFuzzer, acceptance | The `ExportCompact` model below: compaction racing commits, crashes and a takeover; `Once`, `NoLoss`, `NoResurrect`, each rule off failing one. `export_tests::model_export::the_export_takes_the_reference_s_steps` gains `compact_files: 2`, `checkpoint_interval: 2`, a pass that fails after its merged file is put (a crash mid-compaction: the file an orphan), one whose compaction a delete overtakes (`Faults::overtaken`: dropped) and the log's commits behind its checkpoint deleted (Delta's log cleanup): after every pass no row twice, only rows the reference holds, at most one file a partition; at the end exactly its rows, and `_last_checkpoint` there once the table passed version 2. `export::props::a_checkpoint_reads_back_as_the_table_it_was_made_of` (files, removed ones, watermarks, partitions, schema; a cut one refused, and a flipped bit either refused or re-encoded to the same table). `a_damaged_checkpoint_panic_is_an_error` keeps the fuzzer's one-byte Parquet-reader panic as a regression, and `every_bit_flip_of_a_data_file_is_refused_or_read` flips every bit of a data file (review of this change: a data file, read by the same reader in a compaction's merge, was not contained, and its panic ended the export's task for good): the `parquet` crate's reader is one boundary (`parquet_rows`), its panic the read's error, the pass failing and the next going on; only the reader's own steps are inside (`parquet_step`: opening it, each row, and a checkpoint row's rendering, `to_json_value`, which unwraps a timestamp out of chrono's range: code review of this change, `a_checkpoint_its_reader_cannot_render_is_refused`), so this module's decoding of a row (`checkpoint_action`, `rows_of_n`) still panics where it would (the fuzz targets find it); a data file's list elements are read as the strings this module writes, any other refused (`a_data_file_whose_list_holds_no_strings_is_refused`: they were rendered by `to_json_value` too); a stack overflow is no panic and aborts the process, so recursion is bounded before the reader runs (independent code review of this change: `a_parquet_schema_nested_past_its_bound_is_refused_before_it_is_read`, a footer nesting 100000 groups): a footer must begin with its version and its schema's list, whose elements (`footer_elements`, Kani `export::proofs::footer_elements_never_panics_and_counts_only_a_version_then_a_schema`, every file of up to 24 bytes) are at most 4096, the reader opened on a thread whose 64 MiB stack holds that many levels of the crate's schema recursion (about 5 KB a level in a debug build), and a schema nested past 64 levels refused before its readers of rows (a recursion a level too) are built; the crate copies each leaf's path into it, so a schema's elements times its footer's bytes are at most 256 MiB (a second code review: 4000 leaves under one 100 KB name took 400 MB; `a_parquet_schema_whose_paths_would_outgrow_its_bound_is_refused_before_it_is_built`); a number Delta types as long (a file's size and times, a txn's version) past `i64::MAX` is refused in a commit, which a checkpoint wrote negative and every later start refused (`a_commit_number_past_a_long_is_refused_without_changing_the_table`), as is `metaData.createdTime` (a second code review); a writer's log whose next batch ends past it is held where its watermark still is a long, warned of at each pass that reads it, and the rest of the table goes on (`model_export::a_log_past_a_delta_long_is_held_and_the_rest_of_the_table_goes_on`: refused at the commit, it had failed every pass after its files were put, the other streams stopped and orphans piled up), and so is one that local retention trimmed past it, the watermark moved no further than the long, what it moved over counted as skipped once and what was trimmed at or past the long in the warning alone (`model_export::a_log_retention_trims_past_a_delta_long_is_held_and_the_rest_goes_on`; `export.feature`'s scenario of it went with E5, as a cell's writer cannot reach a sequence past the long: a batch past a gap is held, post-merge review of #79: the skip had moved it past, and every pass failed the same way); `a_checkpoint_at_the_last_version_is_refused` and `a_commit_at_the_last_version_is_refused_without_changing_the_table` cover the version boundary. libFuzzer's `delta_log` feeds arbitrary bytes to commit JSON and classic checkpoint reading, requiring refused commits to leave the table unchanged, accepted commits to re-encode and replay identically, and accepted checkpoints to re-encode to the same table (604 s locally, 592,620 executions, no crashes in the final run; 20 s in CI, a 16384-byte input cap; seeds are commits and a checkpoint written by the export properties). `export::delta::proofs::version20_bytes_never_panics_and_reads_the_exact_version` proves the hand-written version parser on every slice up to 20 bytes (21 unwinds). `a_merge_of_files_another_node_merged_is_dropped`: a node's compaction refused because another node merged its files meanwhile reads the versions it missed and drops its merge (`live_check`). `features/export.feature`: a node killed 6 times at a random moment of passes that each compact leaves each event once and each partition one file; DuckDB's `delta_scan` and the restarted node read the table from its checkpoint after the commits up to it were deleted; a node whose newest checkpoint has the fuzzer's damaged byte says `a damaged Parquet file` at each pass, goes on taking appends, and leaves the Delta log as it was (failed first: the reader's panic ended the export's task, which said nothing more) | A checkpoint's add has no `modificationTime` (0) or stats; old commits and checkpoints are never deleted by the node (a reader starts from `_last_checkpoint`; Delta's log cleanup, or a bucket lifecycle rule, may delete them). A merged file under `target_file_bytes` is merged again with the next ones (a row rewritten about every `compact_files` commits of its partition; `Limitation:`). Not verified: Kani on the checkpoint and `_last_checkpoint` decoders (the `parquet` crate's reader and serde_json: not within Kani's reach; `delta_log` and the props cover classic checkpoints only to the bounds above, and a reader panic is contained at the reader's boundary rather than proved absent: the panic hook still reports it in the log, beside the pass's error); memory on a hostile Parquet file: an object is refused past its bound before it is read (1 GiB a checkpoint, a data file its committed size), the reader's lists are bounded by the bytes left, and its pages by `export::bounds` (the row of the export's bounds below); that a kill of the scenario lands inside a compaction (its moment is random within passes that each compact: the model test's fault puts the merged file and stops, every time) | `export_tests::model_export`, `export::props`, `features/export.feature` |
| The export's compactor as a process of its own (`leader0-export-compactor`, Delta, a `file://` table refused; modelled before it was built): it asks no node anything, a stream's delete being the floor the nodes commit to the table | Rust model checker (`crates/models/src/export_compactor.rs`), proptest (model-based), acceptance | The `ExportCompactor` model: a node that exports 4 events across a delete it may learn of late, a compactor that may stop at any step, at most 8 table versions. Invariants: each event at most once (`Once`), none lost (`NoLoss`), nothing deleted back in the table once it was out (`NoResurrect`), nothing deleted left once all is done (`DeletesPropagate`). `MC_compactor` holds; each rule off fails: the node says the floor (`publish`), a merge drops what is under it (`drop_deleted`), is dropped when the floor moved as it read (`floor_check`) or a file it took is gone (`live_check`), commits by create (`create`), says its oldest epoch (`min_tag`), and a file of both sides of the floor is written again (`repair`). The `MC_node_merges` configs are a node's own merges (it knows a delete by its record, not by the table's floor): they hold, and `drop_deleted`, `floor_check`, `min_tag` and `repair` off each fail. The code: `export_tests::model_compactor::the_table_is_a_reference_s` (also on the cell, `node::model_node::model_compactor`: a cell's delete floors its stream above every epoch it holds, so a delete learnt late is a second node, its cell told of nothing, that writes the next epoch, in the reference model too) (exports, deletes learnt late, passes of two compactors and restarts, against the set of events exported and not deleted, after every step), and a test for each rule of a merge; each rule turned off in the code fails one of them. In the nodes, Delta and Iceberg: `export_tests::model_export::deleted_rows_in_a_file_with_newer_ones_leave_the_table` (a commit's own file and a merge's, `compact_files` 0 and 2), `the_export_takes_the_reference_s_steps` with a delete learnt late (`LateDelete`), and `a_file_with_deleted_rows_that_does_not_read_is_left`; no acceptance scenario makes a node learn of a delete late (`export.feature`'s deletes cover the rest). The agents' messages: `msg_repair` and `MsgGone` of `ExportCompact`, and `export::props::the_trace_tables_take_the_reference_s_steps` in `crates/node-agents` (`LateDelete`), `two_nodes_replace_a_messages_file_once` and `a_file_of_both_sides_that_does_not_read_stops_no_pass` beside it. `features/export.feature`: the compactor killed 6 times as it merges; a deleted stream leaves the table. Not verified: Iceberg and the agents' tables (refused); events past `remote_retention_ms`, which leave with the newest of their day (`events_accepted_on_other_days_are_not_merged`) | `crates/export/src/export/compactor.rs`, `Exporter::merge_by`, `Exporter::mixed`, `Exporter::unsaid` (`crates/export/src/export.rs`), `mixed_iceberg` (`crates/export/src/export/iceberg.rs`), `gone` (`crates/export-agents/src/lib.rs`) |
| Export format choice: `ExportFormat::Iceberg` (`crates/export/src/export/iceberg.rs`): an Iceberg v2 table (metadata JSON, Avro manifests and list, Parquet under `data/`, scalar promoted columns, identity partitions), with dedup, deletes, retention and compaction as Delta's; `export.format` is `delta` or `iceberg`, `parquet` refused at config load, a table root of the other format refused | Rust model checker, proptest, model tests, libFuzzer, acceptance | The `ExportIceberg` model (`crates/models/src/export_iceberg.rs`, 134613 states; `export_iceberg::tests` pins every case's verdict and reach): two exporters (the second an old owner), a crash at any step, a commit landing with its answer lost; `Once`, `NoLoss`, `Monotone`, `HintValid`, `HintMonotone`, `HintFresh`, each rule off failing one (`create`, `atomic`, `wm_check`, `hint_raise`, `hint_cas`, `heal`, and `compact_check`: review of this change, a compaction refused adopted a table another node moved its log in), and it holds with no lease. `export_tests::model_iceberg` (also on the cell, `node::model_node::model_iceberg` and `model_iceberg_review`, with a restart the node stopped and started on its disk, and a second writer a second node of its own cell on the table) runs the real exporter: a reopened table, a refused commit catching up, a stale watermark stopping the pass, a compaction overtaken, the watermarks surviving an engine's expiry of snapshots, a compaction moving no watermark (its find: rows read and not written were lost across a restart), the hint healed at load, a purge touching `data/` alone, a bounded metadata history, a cut manifest or manifest list refused, the other format's table refused. `export::iceberg::props_iceberg`: a manifest list round-trips and one cut or flipped reads as a prefix or is refused, the metadata round-trips and a changed field id, format version or location is refused, and arbitrary metadata bytes up to 256 bytes are refused or re-encode to the same value. `export::iceberg::props_iceberg_numbers::manifest_numbers_are_refused_or_read_exactly`: an Avro row count or size outside its destination type is refused, never narrowed or signed into another value, and an entry's status past 0 to 2 or a delete file (`content` 1 or 2) is refused (review of this change: a status of 7 read as a live file, a delete file as data); `props_iceberg::a_manifest_list_naming_a_delete_manifest_is_refused` (review of this change: a manifest of deletes read as one of data). An Avro writer schema that refers to a named type is refused before a value is decoded (`avro_reader`; independent code review of this change: `apache-avro` decodes by a recursion a level of the value, unbounded where a record holds itself, and a 100 KB manifest overflowed the stack, aborting the process: `props_iceberg_numbers::a_manifest_whose_schema_refers_to_itself_is_refused_before_it_is_decoded`); without one a value nests no deeper than its schema, whose JSON `serde_json` reads to 128 levels; an array of items no bytes encode (null, a record of nulls, a fixed of none) is refused too (`avro_min_bytes`; a second code review: a 126-byte manifest list took 1.8 GB), so a value holds no more items than its block has bytes, inflated. `model_iceberg::a_commit_past_the_last_sequence_number_is_refused_without_changing_the_table`: metadata at the last sequence number refuses the commit, no metadata or manifest added (review of this change: the addition overflowed). libFuzzer's `iceberg_metadata` feeds arbitrary bytes to the metadata loader, and `iceberg_manifest` feeds them to both Avro readers and the manifest file validation; anything accepted re-encodes through the exporter's writers and validates as the same value, records and files. Each ran 603 s locally (5,276,531 and 745,627 executions respectively, no crashes) and runs 20 s in CI, with a 16384-byte input cap; seeds are the metadata, manifest and manifest list written by `config_and_codec_props`. `features/export.feature`: DuckDB's `iceberg_scan` reads the topic, a node killed mid-export resumes with every event once, a deleted stream leaves the table, `parquet` and unknown formats refused at start | Not verified: Kani on the Avro and metadata decoders (`apache-avro` and serde_json are not within Kani's reach; the two libFuzzer targets and props cover them only to the bounds above, not exhaustively; their memory is a multiple of the object's bytes, which are bounded at 1 GiB before it is read: no item without a byte of its own, `avro_min_bytes`; and a deflated Avro block, which an engine may write, counts as inflated, within `export::bounds::INFLATED_BYTES` a file); S3 `Update` of `version-hint.text` under two concurrent writers (a reader may see an older whole snapshot; the node loads by listing, never by the hint); orphan data and manifest files (never swept: a bucket lifecycle rule); map and list columns, schema evolution and time travel past 100 snapshots (refused or not offered) | `crates/models/src/export_iceberg.rs`, `export::iceberg`, `features/export.feature` |
| What a file of the export's table may make the node allocate (`export/bounds.rs`, under every reader of the table's files, the agents' messages table's too: `export::parquet_rows`). `INFLATED_BYTES`, 128 MiB (two archive `MAX_CHUNK`s): what all of one Avro file's deflated blocks may inflate to; `PAGE_BOUND`, 512 MiB (`MERGE_BYTES`): what one Parquet page may, past the largest event a build's kind decodes (`MAX_EVENT_BYTES`, 256 MiB). An Avro file's decoded values, each 32 bytes and a record's copy of its field names, are held to `FILE_BYTES`. A Parquet file may decode to `FILE_BYTES`, 1 GiB (the bound on the other objects read), or 128 times its size if more, and never past 8 GiB. Avro: `avro_plain` holds every declared length of the header (1024 entries at most) and of each block against the file and inflates deflated blocks (the only codec built in; another is refused) within the bound; `avro_block` then reads every value of every block strictly by its schema (`apache-avro` allocates a `fixed`'s size and a count's items before the bytes are there, and reads a union past the end as null), and no record field or array item may take no bytes. Parquet: `check_pages` reads every page header before the `parquet` crate reads a page (the crate allocates a header's `uncompressed_page_size` and a dictionary's `num_values`): the compressed size within the column chunk, the chunk within the file, the uncompressed size within `PAGE_BOUND`, a dictionary no more values than its bytes hold, only the PLAIN, RLE and dictionary encodings (the delta ones size buffers by counts inside a page), only header fields it knows, in the short form, so it reads what the crate reads; a list's or map's values, with what their dictionary indices expand to and their fields' long names, before its row is built; then each row is charged as it is read, a value 32 bytes and its bytes. Each refusal is an error that names the file. A commit splits a partition's rows into files of half of `FILE_BYTES` of events at most (`MERGE_BYTES`) and a compaction takes no more, counting long column names as reading does, so it reads back what it writes (the agents' messages files too); an event whose one row is charged past `MERGE_BYTES` (millions of list items) is left out of the table, warned of and counted in `leader0_export_skipped_total`. A compaction leaves as it is, says so in the log and goes on past, a file it cannot read or one of more than half `MERGE_BYTES` | proptest, Kani, libFuzzer | `export_tests::props_bounds`, each failed first: a manifest list inflating past its bound; a page and a dictionary that say they hold gigabytes (2 GiB allocated, an abort on 68 GB); a `fixed` of 2^62 bytes (an abort), a count past a block's bytes, a field of no bytes, a header of 2000 entries; a map with one long value the node wrote and refused; a long list name; a commit past the bound in one file; a compaction failing every pass on one unreadable file, or never merging because two large files came first (independent review of this change). Also: each lie of a page header, small pages and repeated dictionary values past a file's bound, the node's largest values read back, Avro files rewritten equal to what they held, the refused file named. From a second review, each failed first: a 150 MiB value the node wrote and refused; a long column name in a map, counted by reading and not by writing; a long Avro field name copied into each record; 100 null columns charged under what they take; the messages table's reader and writer outside the bounds; a row past what a file may hold written all the same; a messages file the store failed to give once left out of compaction for good. Kani: a thrift field and number of any 12 bytes, an Avro length of any 12, dictionary indices of 3 bytes and widths up to 2 bits (`export::bounds::proofs`). Not verified: the page header's and the Avro block's walks by proof (a whole page header did not finish in Kani; the props); that the walk and the crate read every header and every dictionary index alike beyond what the tests write (the strict forms are the argument); that the crate allocates nothing else from a declared count (read in 60.2.0, not proved); the memory of what is within the bounds, which is a multiple of it (a row's or an Avro value's structures over its bytes: an uncompressed 1 GiB manifest, or 128 MiB inflated of tiny values, can still take several GB); a file of an engine's with delta encodings, index pages or other header fields is refused; a file this node merged before these bounds, past 1 GiB of events and 128 times its size, is refused, by name, and left out of compaction; the dedup window does not read it (`export::ids`); a spans file so stops the agents' table while a messages file of its topic and day is due for removal (`carried` reads the spans that stay). A messages file merged by an earlier version still stops its table: the agents' export reads a partition's messages files before it writes there, so every pass of that table that writes that topic and day fails, by the file's name, for all its topics, until the file and the spans naming its messages leave retention, or a Delta commit removes it, which loses its messages (deleting the object alone does not; `docs/EXPORT-FORMATS.md`). A messages file missing from the store likewise fails each compaction that picks it, as a spans file does | `export_tests::props_bounds`; all its tests also on the cell, `node::model_node::props_bounds` (the ten that drove a `LocalNode` run a cell's node one pass at a time; the set-aside of an unreadable file is asserted through how often the others merge); `export::bounds::proofs` |
| The Core uploader and the `REMOTE` index (the design notes, U3): a node alone (`object_store`) puts its streams' durable batches in `PCAP` packs a scope a pass (`tier::Uploader::pass`), records each chunk in `REMOTE` in `streams.redb` only once its pack reads back (`confirm`, `Uploader::flush`), adopts the store's packs whose index reads and whose chunks decode at its first pass and an hour apart (`reads`, `Uploader::adopt`: a replaced node, a PUT whose answer a crash took), marks a delete and a retention floor in its next pack and drops the rows they make dead, and compacts the packs holding those logs, `REMOTE` moved to each rewrite before the old pack goes `compact_grace_ms` later (`compact_confirms`, `Uploader::moved`, `Packer::reap`) | proptest (model-based), property tests, acceptance | `tier::model_tiered`: the real node and uploader over a `file://` store, appends to 3 streams, passes, a torn PUT, a lost answer, the store down and back, deletes, retention past every batch, restarts, against a reference of what was acknowledged: after every step every row of `REMOTE` names a pack that reads whole and holds the row's sequences byte for byte as acknowledged, and after a pass that went through every batch the node holds of a log not deleted is in a row and no deleted log has one (24 cases a run; 200 by hand). Without the read-back it fails at once (a torn pack recorded). Its finds, each fixed: a log appended before a restart and never put waited in no dirty set (the look at everything now visits every log the node holds); a pass that looked at everything and then failed counted the look done (logs it alone finds waited an hour). `summary::props_remote`: a row and a pack's name round-trip and refuse damage and a cut, a look-up returns the row covering its sequence and none past the log's chunks or of another log whose stream's name begins with this one's (its find: a range unbounded at its end read into the next log's rows), a newer row's format refused by name. `tier::props_tier`: the passes `until_fault` starts put a batch within an interval (a failed one said, the next going on), and a node restarted before it put is behind until its first look; a torn PUT records nothing and the next pass puts it again; a replaced node adopts only a pack whose index reads and a chunk that decodes, removes a pack cut short and leaves an object that is no pack, and fails its look when the store lists and does not answer a GET; a row names its own chunk in a pack of several logs, adopted and rewritten; a log held at a gap is put up to it, and a full pack is put first; a pack mostly dead by a retention mark is put again, `REMOTE` moved at once and the old pack kept for `compact_grace_ms`; a row moves to the copy `dedupe` leaves (its find: the row went with the older pack); a tomb's pack goes at the look once nothing it kills is left; the config's defaults. `features/object_store.feature` (`@community`, the Community binary): a backup of the stopped node saying the store is not in it. Its scenarios of every batch in the packs once and of the node killed while it puts went with E5 (this uploader has none now; a cell's archive has its own, `features/archive.feature`), and so did those of a delete and retention as marks (`delete_within_ms`, L) | Not verified: (cold reads, remote retention and `tier: true`: the row below); adopt checks a pack's size by its name and its index, and each chunk it records by decoding it, not the pack whole; (a PUT whose answer is lost without a crash now sends the node to look at everything before its next PUT: the SyncLoop row, `look_after_fail`) | `tier::model_tiered`, `tier::props_tier`, `summary::props_remote`, `features/object_store.feature` |
| The cluster as clients see it, under faults: no acknowledged event lost, nothing refused read, no event stored or delivered twice, writer logs dense and in order, owned streams fenced and acknowledged once per position, committed positions never skipping, in both durability modes | Jepsen 0.3.16 and Elle (list-append at serializable), the suite's own checkers | Real node processes (5 or more, the Leader0 and the full build) under partitions, SIGKILL with un-fsynced writes lost (LazyFS), pauses, clock skew and jumps, a full disk, membership changes and whole-cluster restarts; what a model or a test in one process cannot reach: the real network, filesystem and clocks together. Bounded by run time (the standard suite: 300 s a test), not exhaustive | `jepsen/README.md`, `jepsen/src/jepsen/leader0/workloads.clj`; "Jepsen" below |
| A release's identity: each binary's `--version` is its name and the workspace's version | unit (in `props` modules), acceptance | A fixed string, so one case decides it; the scenario runs the real binaries | `cli::props::the_binary_says_its_release`, `community::props_version`, `features/version.feature` |

Not verified: the release machinery (`.github/workflows/release.yml`, `.github/workflows/cut-release.yml`,
`scripts/release.sh`, `Dockerfile`, docs/RELEASING.md). It is CI configuration and shell, with no
code in a crate's `src/`. `scripts/release.sh test` checks its version arithmetic and the bump on a
copy of the tree (every source moved, `versions` passing for the new version and failing for the
old), and actionlint checks both workflows; cut-release's push, tags and call run only when it is
dispatched.
Its dry run on every pull request is its check: every manifest at one version, both binaries
built for x86_64 and aarch64, both images run for both platforms (`--version`), `cargo publish
--dry-run`, `npm publish --dry-run`, and the
Python package built and checked by `twine check`. Publishing itself runs only from a tag, pushed
or cut-release's.

Not verified: a Community build refuses a cluster's data directory only by its `control/`,
`placement.json`, or the placement in `streams.redb` (11 on). A static-peers node that never ran `place` holds neither, so with its `peers`
removed it opens as a standalone node, serving the other nodes' replicas it holds as its own.
A marker the Enterprise build writes when it opens with peers would close it.

Run them:

```sh
cargo run --release --locked -p leader0-models -- pr       # all 610 PR model configs
cargo run --release --locked -p leader0-models -- nightly  # also the 43 nightly configs
cargo install --locked kani-verifier --version 0.68.0 && cargo kani setup
env -u RUSTFLAGS cargo kani -p leader0-storage -Z stubbing
# also: -p leader0-wire, "leader0-kafka -Z stubbing", "leader0-cell --lib -Z stubbing",
# "leader0-node --lib --features export", "leader0-export --lib --features export", "leader0-object --lib", and the products' (ci.yml's `kani` matrix)
```

A config with `expect: Some("<Invariant>")` must fail on that invariant: it keeps the
counterexample of a bug a fix closed, so the model is shown to catch it (`leader0-models` fails
if it stops failing).

## Formal coverage: what the checks reach, and the gate

A property or model test is a test in a module named `props` or `model` (or `props_*`,
`model_*`), covering both `proptest!` property tests and deterministic invariant/model tests
(for example in `crates/cluster/tests/cluster.rs`, `private:tenant-suite/tests/gateway_model.rs`, and
`clients/rust/tests/model.rs`). The `gates` job reads what only those ran under
`cargo llvm-cov` (each `test` shard runs them first and reports, then the rest) and fails if a line the pull request adds or changes in
a crate's or a client's `src` that `scripts/formal-gate.py` names is not run by one (test code, lines llvm-cov does not instrument, the CLIs, TCP
dialing, and the node process the tests start, `crates/testkit`, are not gated). A top-level test or proof module exempts its own lines using Rustfmt's
indentation. Production lines after it still require coverage. A changed
file with lines to gate and no record in the lcov fails it
(no data, or paths that are not the repository's, passed every line before: the codebase audit of
2026-11-27, finding 7), unless it holds only declarations; `scripts/formal-gate.py test` checks
that, and the job runs it first. Kani and `leader0-models` report no lines; the tests beside them
do.

Line coverage measures which instrumented lines the selected tests execute. Verification of
branches and invariants depends on their assertions, model bounds and the mutation gate.

```sh
cargo llvm-cov nextest --workspace --exclude leader0-bench \
  -E 'test(/(^|::)(props|model)(_[a-z_]+)?::/)' --lcov --output-path formal.lcov
scripts/formal-gate.py formal.lcov origin/main
```

Lines of each module (test code left out) the property and model tests run, before this audit
and after it:

| Module | Before | After | Checks | Not reached, and why |
|---|---|---|---|---|
| `storage/src/record.rs` | 97% | 97% | Kani, `SegmentLog`, crash props | error formatting |
| `storage/src/log.rs` | 58% | 88% | `SegmentLog`, `SegmentRoll`, `FullRoll`, Kani, crash props, `model` | roll failpoints and damaged-file paths (unit-tested), spare pacing |
| `mesh/src/proto.rs` | 90% | 98% | `proto::props` | |
| `mesh/src/wal.rs` | 0% | 95% | `wal::model` | the deferred flush's error log |
| `mesh/src/dedup.rs` | 0% | 82% | `dedup::model`, `Replication` | `Streams` (per-stream maps, unit-tested) |
| `mesh/src/rpc.rs` | 0% | 76% | `rpc::props`, cluster model | timeouts and closed connections |
| `mesh/src/store.rs` | 27% | 46% | `store::model`, cluster model, `Replication`, `Positions`, `LiveFeed` | retention, time seeks, live feeds (unit and integration tests) |
| `mesh/src/node.rs` | 5% | 53% | cluster model, `Replication`, `Positions`, `LiveFeed` | subscriptions, metrics, retention, conflicts, restart |
| `mesh/src/client.rs` | 0% | 35% | cluster model | retries on unknown acks, subscriptions |
| `client/src/lib.rs` | 0% | 85% | cluster model, `Replication` (`Client::end`) | time starts, compression off |
| `mesh/src/bin/`, `transport.rs` | 0% | | acceptance suite | process setup, DNS (not gated) |

(Paths as they were at that audit: `mesh` has since split into `crates/wire` (`proto.rs`,
`rpc.rs`, `client.rs`, `transport.rs`), `crates/node` (`wal.rs`, `dedup.rs`, `store.rs`,
`node.rs`) and `crates/cluster`; `client/src/lib.rs` is `clients/rust/src/lib.rs`.)

The gate applies to new code; the "not reached" column is what the next model extensions
should take (node restarts in the cluster model need a `Node` that can stop).

### The cell engine's lines no formal check runs (`crates/cell`)

Not verified, and why (the export's `model_export`, ported in `model_node/model_export_hold.rs`
and `model_export_node.rs`): a Delta long at the top of the range (`a_log_past_a_delta_long_is_held_...`,
`a_log_retention_trims_past_a_delta_long_...`), as a cell's log cannot begin at a sequence near
`i64::MAX`; a tier log gone from disk and store (`a_tier_log_gone_from_disk_...`), as a cell
refuses `tier`; a compacted stream's keys (`every_put_of_a_compacted_stream_s_key_is_a_row`), as
a cell refuses compacted streams; the export's PUTs under the node's upload limit
(`the_export_s_puts_go_through_the_node_s_upload_limit`): nothing in the cell sets
`Exporter::uploads`, a difference from the old node (no data lost); and one stream's unreadable
summary not failing the others (`a_stream_that_never_reads_again_...`): a cell's `Host::held` is
always `Ok` and a failed `read` fails the whole pass, so the isolation the old node had does not
exist there (a difference; the cell's `model_export` does not cover it either).

Not verified, and why. The cell's test models (`core::model_cell`, `node::model_node` and the
modules under them, `mv::model_mv`) are test code, as their parents declare them. What their
model tests reach of the product: each answer of another kind than asked (`mover.rs`,
`restore.rs`: `model_move::a_run_ends_at_an_answer_it_cannot_go_on_from`,
`restore::props::each_ask_refuses_an_answer_of_another_kind`), a move that carries the source's
suspensions or stops at a target that holds no more (`model_move::a_run_carries_the_source_s_
suspensions_or_stops_at_a_target_that_holds_no_more`), a suspension of a shorter prefix than the
tenant's (`model_node::a_node_of_core_suspends_a_prefix_and_resumes_it`), an export's read of a log
whose start retention took (`model_export`), a record read twice by time (`read::model`), a
restore's part the cell has and a hold it refuses (`restore::props`), a suspension, a command or a
scrub that ends in an error (`model_node::each_outcome_has_its_answer`), a peer's message that Raft
takes from no peer (`model_cell`), the export's database fenced under a running node, the wait for
a directory the node's last run holds and a replay's report of how far it is (`model_node`), a
scrub's races with retention (`scrub::model`), a stream summary whose unused word is not 0
(`node/src/summary.rs`), an index rebuilt from a segment that does not read
(`storage/src/log.rs`), and a thread the system will not start (`node.rs`: every thread a node
starts goes through `spawn_named`, which a test has refuse the names it sets;
`model_node::model_threads`: a peer's lookup dialled again later, a scrub's ask answered with the
error, a node without its own threads that does not start, a seal, a copy or an archive put that
stops the node, a copy asked for that closes the asker alone).

### The TypeScript client (`clients/typescript`)

The TypeScript client implements the wire again, natively (Node's `net`, `tls` and `zlib`, no
addon), a port of the Go SDK's rules, held to the layers, error classes and rules every client
shares (`clients/ARCHITECTURE.md`) and to the conformance suite (`clients/conformance`). Its tests
run under Node and again under Bun (`clients/typescript/ci.sh`, CI's `clients`);
`formal-gate.py` and cargo-mutants read Rust alone, and StrykerJS stands in for cargo-mutants.

| What | Tool | Checks |
|---|---|---|
| Every batch format, frame, control request and answer, xxh3 and dedup key | golden corpus (`clients/fixtures`) | `fixtures.test.ts`: `batch.json` entry by entry, PCB4 written byte for byte; `wire.json`'s frames, AppendMany frame and acks, control requests byte for byte, answers (a u64 read exact), timed batches cut anywhere refused, every bit of a batch flipped refused, the six odd zstd blocks refused; `go_zstd.json` read; today's zstd and LZ4 batches read |
| Batches, a read's batches against a cursor, JSON, LZ4 and zstd blocks, frames, cursors | property tests (fast-check, `FC_SEED`) | `props.test.ts`: round trips of every codec, any flipped bit, cut or added byte refused; a read's events against a reference of what the cursor takes and where it moves it, the cursor given not moved; JSON of any shape with exact u64s; LZ4 and zstd round trips, a zstd block only as one frame of its length |
| The newest values merged; an append's attempts settled | model tests against references | `props.test.ts`: random answers of 1 to 3 nodes with floors and ties; `model.test.ts`: any sequence of attempt answers settles as the Pipeline model's `unsure` says (a refusal after an attempt that may have stored the batch is unknown) |
| The mesh's retry and failover, the producer's window, the reader's cursor | state machines (`fc.commands`) against references, real sockets to fake nodes | `model.test.ts`: after every step the client's outcome is the reference's: appends over 1 to 3 nodes each acking, refusing, silent, closing or down (R1-R5: the very bytes on every attempt, nothing sent to a node not dialled); flushes each meeting a fate, syncs, a stall leaving the oldest in flight with none sent ahead of it (R9); polls with the node read first behind and nodes silent or answering garbage, never an event twice, never empty before a quorum is caught up, a damaged answer moving nothing (R11, R12). Each catches a bug put in on purpose (a refusal after an unknown attempt said refused; the one behind sent ahead; caught up on one answer); the mesh's first found a race of its own reference (a request written on a connection its node had just closed is sent), its reference now waiting for the close |
| A producer's appends moved off a node that stops answering to the leader another names (R21) | model and property tests, on a clock of the tests' own (it passes only while nothing is on its way) | `follow.test.ts`: `Asking` held to `clients/conformance/follow.json` and, over any answers in any order, to the rules said once more; producers at nodes over TCP that freeze, die or are cut off, and elect a leader: no append waits long past the election, each node is sent each producer's batches in order and without a gap, a home that works is never left; a batch that may be stored is never told refused, whatever order its attempts end in; an append visits as many elements however many wait; a test of each fault alone, and none leaves a timer or a connection. The protocol is `Follow`'s (`crates/models/src/follow.rs`). Not verified: that this client in front of real nodes moves (`leader.feature` runs the Rust one, and no node here fills the field) |
| Damage every client refuses | `clients/conformance/damaged.json` (102 entries, a checksum written again over damage it alone would catch) | `fixtures.test.ts`: each refused with a `ProtocolError` |
| xxh3-64 and -128 | vectors of the reference implementation (xxhash 0.8) | `props.test.ts`: a length of each branch (0 to 3000 bytes), both widths (`tests/xxh3_vectors.json`) |
| Every decoder of bytes from a node | a seeded mutation fuzzer | `fuzz.test.ts`: batches, Batches and TimedBatches bodies, frame headers, acks, owners' answers, JSON answers and the newest values' merge, over mutations of the corpus (`FUZZ_ITERS`, 200,000 in CI): each reads or is refused with a `ProtocolError`, nothing else |
| Retries, refusals, quorum reads, the producer's window, tails, follows, deletes, owners | fake nodes in the process | `client.test.ts`: every ack status, an error frame, silence, a closed connection, an old protocol, a refused token (not sent); a retry the same bytes on the next node; the window of 128 through 300 flushes; one unanswered at its deadline kept and sent again the same bytes; a delete to the first node that takes the dial, unknown unanswered unless the floor rose; an owner's append taken and not answered unknown, and none after it |
| What an application sees | real nodes (`acceptance.test.ts`, each scenario of `clients/conformance/scenarios.json` by id, and a test that none is missing) | append and read back, a group resumed through another client, large events, a token refused, replicas' duplicates and a retry deduplicated, an owned stream's takeover fencing its owner, a node killed mid-append, the window across its node's kill, outcome unknown at a stalled (SIGSTOP) node for a producer's batch, a delete and an owner's append, a delete whose node is down, a tail and a follow across a node's kill, TLS |

The floors in `ci.sh` (Node's coverage over every suite): 90% of the lines and functions and
85% of the branches of `clients/typescript/src`. Mutation testing (StrykerJS,
`stryker.config.json`, run by the author on the diff): the tally and each survivor's triage are in
the pull request.

Not verified, and why: the protocol models (`crates/models`) model the Rust SDK's code; the
TypeScript client's retry, window and cursor rules are checked by its own state machines against
references, not by those models; Kani (the fuzz test and property tests take its place); the
owner's rules by fake-node tests and acceptance scenarios only, no state machine. What it does not port is in `clients/typescript/README.md`.

### The Python SDK (`clients/python`)

The Python client also implements the wire again, natively in pure Python, so it is held to the
same corpus and rules as the Rust and Go SDKs. `formal-gate.py` and cargo-mutants read only
Rust, so these checks stand in for them (`clients/python/ci.sh`, CI's `clients`,
on Python 3.10 and 3.14). Its layers, errors and rules (R1 to R17) are `clients/ARCHITECTURE.md`'s.

| What | Tool | Checks |
|---|---|---|
| Every batch format, frame, control request and answer, xxh3 and dedup key | golden corpus (`clients/fixtures`) | `test_wire.py`: `batch.json` read entry by entry, PCB4 written byte for byte; `wire.json`'s frames, AppendMany frame and acks, control requests byte for byte, answers, timed batches cut anywhere refused, every bit of a batch flipped refused, the six odd zstd blocks refused, fork events read and written; `go_zstd.json` read (failed first: the module did not exist) |
| Batches, a read's batches against a cursor, LZ4 blocks, cursors, control events | property tests (hypothesis) | `test_props.py`: round trips of either codec, any flipped bit or cut refused; a read's events against a reference of what the cursor takes and where it moves it, the cursor given not moved; LZ4 blocks against a reference encoder, one byte more or less refused; zstd frames read alone, a byte after refused |
| The newest values merged from nodes' answers | model test against a reference | `test_props.py` `test_r15_latest_merge_agrees_with_a_reference`: random answers of 1 to 3 nodes with floors and ties, in either order |
| The mesh's retry and failover, the producer's window, the reader's cursor | model tests (hypothesis `RuleBasedStateMachine`, `test_model.py`) | Against fake nodes over real sockets whose faults change between steps, a reference checked after every step. `ModelMesh`: each append's outcome and every node's store the reference's (the settle over the nodes in turn), NotSent reaching no node, every frame of an append its very bytes. `ModelProducer`: a dense log, at most 128 out, one byte string per batch identity, a settled batch stored, a sync settling once every node is well, a refusal sticky. `ModelReader`: no event twice, each log in order, caught up only on two answers and only with every event two nodes hold given, a failed read moving no cursor. Each failed first against a bug planted in the client: a refusal after an unknown attempt read as Refused, a NotSent attempt counted as sent, no failover, a batch let go before it settled, a lost batch not sent again, a cursor past what it gave, caught up on one answer |
| Damage every client refuses, the scenarios every client runs | conformance (`clients/conformance`) | `test_conformance.py`: each of `damaged.json`'s 102 entries refused with `ProtocolError` and nothing else (R14); `test_acceptance.py` a test per scenario of `scenarios.json` (`test_c01_`..`test_c20_`), and a check that none is missing (failed first: no test was named by its id) |
| xxh3-64 and -128 | the reference implementation (`xxhash`) | `test_props.py`, `test_units.py`: random inputs, and each length 0 to 259 and up to 5000 bytes, both widths |
| Every decoder of bytes from a node | fuzz-style (hypothesis) | `test_fuzz.py`: random bytes and mutations of the corpus into the batch decoder (with and without its checksum made good again), read answers, frame headers, owner answers, latest answers, cursors and control events; nothing but the client's own errors, and what reads keeps its bounds |
| Retries, refusals, quorum reads, tails, feeds, deletes, owners, the producer's window | fake nodes in the process | `test_client.py`: every ack status, an error frame, silence, a closed connection; a retry with the same bytes on the next node; a refusal after an attempt that may have stored it is unknown; a delete sent to the first node that takes the dial, unknown when unanswered unless the floor rose, `NotSent` when no node is dialled; an owner's append taken and not answered is unknown and poisons the owner, one that reached no node is `NotSent` and does not; the window lost, full, refused, still in flight and sent again with its very bytes (failed first: `Client` did not exist) |
| A producer's appends moved off a node that stops answering to the leader another names (R21) | model and property tests, the clock the event loop's own (it passes only while nothing is to be done) | `test_follow.py`: `Asking` held to `clients/conformance/follow.json` and, over any answers in any order, to the rules said once more; producers at nodes over TCP that freeze, die or are cut off, and elect a leader: no append waits long past the election, each node is sent each producer's batches in order and without a gap, a home that works is never left; a batch that may be stored is never told refused or not sent, on either path, in whatever order its attempts end or are given up, a leader named and un-named between them; an answer in the socket is read before a node is taken for silent; an append runs as many lines of the client however many wait; and a test of each fault alone. The protocol is `Follow`'s (`crates/models/src/follow.rs`). Not verified: that a Python client in front of real nodes moves (`leader.feature` runs the Rust one, and no node here fills the field) |
| What an application sees | real nodes (`test_acceptance.py`) | `scenarios.json`'s C01 to C20: round trips, groups, latest, streams and delete; large events; every codec it writes; a refused token (`NotSent`); dedup on retry and across writers (a conflict `Refused`, reason `conflict`); an owner's takeover fencing the old owner; a node killed between appends and under the producer's window; a node stalled (SIGSTOP) with a producer's batch (`StillInFlight`, then settled), a delete and an owner's append out (`OutcomeUnknown`, the owner then stopped); a delete and an owner whose node is down (the next node; `Reclaim`); a tail and a follow across a kill; TLS |

Not verified, and why: Kani (Python, not Rust: the fuzz and property tests take its place). The
protocol models (`crates/models`) model the Rust SDK's code. The Python client's retry, quorum
and window rules are checked by the model tests above against references written from the Go
SDK's rules, not against `crates/models` itself; the owner's rules by the fake-node
tests and the acceptance scenarios alone. Mutation testing: cargo-mutants reads only Rust, so
mutmut stands in for it (run by the author over `src/`; the tally and each survivor's triage
are in the pull request; it found an encoder that let a batch end at 2^64, and the tests of
`test_boundaries.py`). The floors in `clients/python/ci.sh` (90% of the lines of `src/`,
85% of its branches) keep the suites from shrinking.
The Go SDK's reader dedup window, cursor fold, producer coalescing and per-node AppendMany
window are not ported (`clients/python/README.md`).

### Core's mutants, caught by Core's tests

The nightly mutation run tests `leader0-node`'s mutants against `leader0-node`'s tests alone
(`--test-package leader0-node --features enterprise,export`, the node as `leader0-cluster` builds it; without `export`, `export.rs` is not built and its mutants all went missed), as
Core's public repository can run them: a mutant only `leader0-cluster`'s tests catch is missed
there (the design notes, M). Before it ran so, the lines only `leader0-cluster`'s tests
ran (llvm-cov of each crate's tests over `crates/node/src`) carried 133 of the crate's 3,705
mutants; each now has a `leader0-node` test that catches it: the arena class's refusals,
`store`'s `a_log_out_of_ram_begins_past_the_segments_the_log_dropped` and replay test,
`node::props_config`, `node::props_damage`'s restore and scrub, the
list of a node's streams, and `node::model_packs` (the model of a node's packs, moved from
`leader0-cluster`; gone with the packs store in U6, its tier test kept as
`node::model_tier_events`).

Not verified: a mutant on a line both crates' tests run that only a `leader0-cluster` test
catches (a weaker assertion in `leader0-node`'s): coverage cannot tell them, and the whole run
is 280 hours here; the first nightly of this run names them, and they are given tests then.

## Format versions read

A node reads only the formats this release writes, on disk (its data directory, its object
store) and on the wire (its peers, and this release's clients to it): no release before is read
(docs/ARCHITECTURE.md, "Upgrading"). Any other version is refused, naming the format found and
the one read, and saying to start on an empty data directory:

| Format | Read | Refused | Test |
|---|---|---|---|
| Stream summary, checkpoint; `REMOTE` rows and `PACK_NAMES`; the owned streams' copies and the placement; the compacted streams' snapshots (`compact`) | 12 alone (`summary::VERSION`) | any other version, by name ("format 11: this release reads only format 12 ...: start on an empty data directory") | `summary::props::a_summary_of_a_version_before_this_one_is_refused_by_name`, `summary::props::a_value_that_does_not_read_is_refused_naming_its_format_or_damage`, `summary::props_remote::a_row_of_a_newer_format_is_refused_naming_it` |
| Control-plane snapshot (`control::VERSION`) | 2 to 11: until 1.0 a state is written as format 7, the release before's, which it reads (so a cluster rolls back to it), unless it holds what 8 added (`Class::position_groups_max`), 9 (`Command::Suspend`), 10 (a list with placement groups, `control::props_core`) or 11 (a list that names the one before it, `List::before`); 2 to 6 are read as the release before wrote them, the lowest that held the state (`Class::tier` keeps its JSON name `pack`). A Core state (`NoTenants`) is an Enterprise state of no tenant to the byte; a Core node refuses one that holds anything of a tenant's, or a field it does not know | 1 (never written) and 12 on, naming the format found | `tenants::model::a_list_takes_its_room_once_and_an_older_snapshot_reads_without_one` (failed first: format 2 written), `tenants::model::a_snapshot_that_is_not_one_is_refused`, `tenants::model_audit::a_snapshot_keeps_the_audit_log_and_one_of_the_release_before_reads`, `tenants::props_core` (`private:tenant-suite`), `control::props_core` (`crates/cluster`) |
| The placement a node stores (`PLACEMENT_FORMAT`, a row of `streams.redb`) | 9 alone | any other, naming the format | `node::props_since`, `node::props_lists` |
| `owned.redb` and `placement.json` (files of a release before) | none | either file, at the start (`Node::open`, `Copies::open`) and at a backup (`members_of`), naming it and saying to start on an empty data directory, and the file kept; a rebuild from the log (`streams.redb` removed) that finds owner logs and no copies (`node::props_edition::a_rebuild_that_finds_owner_batches_and_no_copies_is_refused`). Not verified: a removed `streams.redb` whose owners took a promise and wrote no batch, or whose cluster adopted a list, is rebuilt without them, undetected (the runbooks say not to remove it) | `owned::props_carry::an_owned_file_of_a_release_before_is_refused_naming_it_and_kept`, `props_export::an_export_refuses_a_placement_file_not_yet_carried`, `props_move::a_placement_file_of_a_release_before_streams_redb_11_is_refused_naming_it_and_kept` |
| Compacted-stream snapshot (a row of `streams.redb`'s `compact`) | `PCS2` | `PCS1` | `node::props_snapshot::a_format_1_snapshot_is_refused_naming_its_format` |
| `compact/` (the snapshots' files of a release before) | none | the directory, at the start, naming it and saying to start on an empty data directory, and its files kept; a rebuild from the log (`streams.redb` removed or lost) once retention cut it, a compacted stream's snapshot not in it (`node::props_snapshot::carry::a_rebuild_from_a_cut_log_with_a_compacted_stream_is_refused`). Not verified: `__positions` is not held to that refusal (a rebuild of a cut log brings reader groups' positions back to what the log holds) | `node::props_snapshot::carry::snapshots_in_files_of_a_release_before_are_refused_by_name_and_kept`, `a_snapshot_is_a_row_of_the_streams_database_and_a_write_killed_before_its_commit_leaves_the_last` |
| Retention floors file | none | `PCF1` at any start, naming it and saying to start on an empty data directory | `node::props_restart::a_rebuild_beside_a_floors_file_is_refused_naming_it` |
| Repair inventory | binary, `INVENTORY_FORMAT` 1 | JSON answers; asks for format 0 | `proto::props::an_inventory_reads_back_in_binary_and_json_or_damage_is_refused`, `node::tests::props::an_inventory_is_answered_in_binary_and_an_ask_for_another_format_is_refused` |
| Usage ledger record | 2 | 1 (no `v`) | `usage::props::a_record_of_format_1_is_refused_naming_its_format` (`private:tenant-suite`) |
| Owned stream's copy record (`owned::Copy`) | 4 | 1 (no mark), 2 (no checkpoint) and 3 (no gone point) by name, saying to start on an empty data directory; another version, damaged, a checkpoint at or past its mark | `owned::props_owned::a_record_of_a_version_before_this_one_is_refused_naming_its_version`, `owned::proofs` |
| Community backup file and the archive's packs and chunks (the design notes, U1) | pack `PCAP` 3 (a flags byte, `SPLIT`), chunks `PCAR` 3 (each batch with its `accept_ms`; its batches raw, or one zstd frame from 4 KiB) | `PCAP` 1 and 2 ("pack version 2: this node reads only 3"), `PCAR` 2 (never released), another version, an encoding this node does not know, batches said to decode past `MAX_CHUNK` or to another length than they do, damaged, cut short; the control plane's `PCAC` keeps its own version, 2 | `backup::props::a_backup_with_any_byte_changed_or_cut_short_is_refused`, `archive::props::a_chunk_round_trips_and_nothing_else_is_one`, `archive::props::a_chunk_s_encoding_and_length_are_checked`, `archive::props::a_pack_s_index_round_trips_and_nothing_else_is_one`, Kani `archive::proofs::any_chunk_head_is_refused_or_holds` (`leader0-node`) |
| A Community restore's `restoring` marker | 2 (`leader0-restore 2 blake3 <hex>`: the backup file's whole digest) | 1 (its size and its index's CRC-32C, which cannot tell two files of one length apart) and any other: refused, saying to empty the directory and restore again | `backup::props::a_restore_into_a_node_marked_by_the_older_marker_is_refused_saying_what_to_do` |
| Storage manifest (`MANIFEST`) | 3 (how a write-caching log's active segment is written, `Manifest::caching`; written only with write caching) and 2 (written without it, and read as a log written without caching). Both list contiguous segments: a gap between two is refused as damage (`Corrupt`), not as an older format | 1, by name ("MANIFEST is format 1: this release reads only formats 2 and 3 ...: start on an empty data directory"), and a newer one ("MANIFEST is format N: this node reads format 3"), writing nothing | `log::props_manifest::a_manifest_says_how_its_active_segment_is_written_and_version_2_says_without_caching`, `log::props_manifest::a_lost_tail_under_a_manifest_of_version_2_is_refused`, `log::props_manifest::a_manifest_of_version_1_is_refused_by_name_and_left_as_it_was`, `log::props_manifest::a_manifest_that_lists_a_gap_is_refused_on_open`, `log::props_newer_format`, `features/formats.feature` |
| Storage segment (its records) and its index | segment 3 (`PCR3`, its tag, the batch's identity, 64 bits, and its checksum over its magic too); index 4 | a newer segment or manifest, by name, writing nothing (`features/formats.feature`); a segment of format 1 or 2 (`PCR1`, `PCR2`, of the releases before), listed or a roll's successor, by name ("segment N is format 2: this release reads only format 3 ...: start on an empty data directory"), writing nothing (`features/formats.feature`); an index of another version is rebuilt from its segment, which is refused first | `log::props_older_format::a_log_of_a_format_before_this_one_is_refused_by_name_and_left_as_it_was`, `record::tests::a_record_carries_its_accept_time_and_one_of_format_1_is_none`, `record::tests::a_record_carries_a_64_bit_tag_and_one_of_format_2_is_none`, Kani `record::proofs::padded_record_roundtrips`, `log::props_newer_format` |
| A cell's disk (`cell.json`'s `format`, `core::DISK`) | 2 (a vote's record holds its term, vote and commit in its `Meta`, which the segment's index holds too: `wal::hard_record`, `count` 2) | 0 (no format) and 1 (a vote in its record's payload alone) by name ("format 1: this one reads only format 2"), the disk left as it is; a vote's record of `count` 1 in a log, by name ("a vote's record of another format (1)") | `core::model_cell::a_disk_of_an_earlier_build_is_refused_by_name`, `core::model_cell::a_disk_of_format_1_is_refused_by_name`, `wal::model::a_log_that_is_not_one_is_refused` |
| Batch (`proto::BATCH_MAGIC`) | `PCB4`, `PCZ6`, `PCZ7` (format 4: a 64-bit identity in the header, a batch's own `xxh3_64` of its body; a dropped event keeps its dedup key). A dedup rewrite keeps the batch's identity and each dropped event's key (`proto::props::a_rewrite_keeps_the_batch_s_identity_and_every_dropped_event_s_key`) | Formats 1 to 3 (`PCB1`; `PCB2`, `PCZ2`, `PCZ3`; `PCB3`, `PCZ4`, `PCZ5`) by name (`proto::props::a_batch_of_an_earlier_format_is_refused_by_name`, and each SDK's), `PCB5` and any other magic as a bad batch; a node whose log's oldest batch is of one refuses to start (`node::props_damage::the_oldest_batch_that_reads_says_whether_the_log_is_this_release_s`; `features/formats.feature`, failed first: it started), and a look at an object store that holds its chunks fails, never passed over as damage is (`archive::props::a_store_that_does_not_answer_is_never_passed_over`) | `proto::props::two_batches_of_one_crc_are_two_identities`, `proto::props::a_batch_s_own_identity_is_read_from_any_bytes_and_shorter_bytes_give_0` |

The golden corpus (`clients/fixtures/`, its README; audit §7.2) pins these formats' bytes
in one place every decoder's tests read: `batch.json` (every batch format, by
`crates/wire/tests/fixtures.rs` and the Go SDK's `TestBatchCorpusReads`), `record.json` (`PCR1`
to `PCR3`, `record::props_fixtures`; `PCR1` read as no record since format 1 was dropped, `retired`), `archive.json` (`PCAR` 3 raw and zstd, `PCAP` 3, split or not, and the
versions before refused by name, `crates/export/tests/archive_fixtures.rs`). An entry is never
changed: each test pins every entry of its file by a digest of its bytes and reading, so one
gone, edited or unpinned fails (`an_entry_removed_changed_or_unpinned_fails_the_check`); each
reads as it says, and today's encoders write exactly the bytes under their format's name (a zstd
block by its reading), so a format change without a new version fails. After an archive version
bump the last version's entries may read as refused, naming their version, and nowhere else
(`an_old_entry_may_read_as_refused_only_where_its_test_allows`).

A node or a client says peer protocol 19 and takes none before it (`OLDEST_PEER_PROTOCOL`, which
is `PEER_PROTOCOL`): no layout of before is answered. Each side refuses the other's by name
(`proto::props::a_peer_of_the_release_before_is_refused_naming_it`): a hello answer below 19
(`proto::props::a_hello_answer_older_than_this_release_is_refused_naming_it`,
`proto::props::a_hello_answer_says_its_peer_protocol_and_one_below_this_one_s_is_refused`,
`model_replicate_many::a_peer_whose_hello_says_an_older_protocol_is_refused_naming_it`,
`model_append_many::a_node_whose_hello_says_an_older_protocol_is_refused_naming_it` (and logged
once, not at every dial: `a_node_of_an_older_protocol_is_logged_once_until_that_changes`), the Go
SDK's `TestANodeWhoseHelloSaysAnOlderProtocolIsRefusedNamingIt`), and a hello that says one
below 19, at a node and at a gateway (`hello_protocol`:
`model_append_many::a_hello_of_a_protocol_older_than_this_node_takes_is_refused_naming_both`, failed
first: it was let in; `frames::tests::the_door_acks_in_this_protocol_s_layout_and_refuses_an_older_hello`). A frame of
replicates without times (frame kind 13) is refused too, as no kind (`REPLICATE_MANY_REMOVED`, `proto::props::a_removed_kind_s_number_is_refused_naming_the_removal`). A hello that says no protocol, as no SDK's or node's does, is of this
one: it is answered a read with its times when it asks
(`node::props_classes::a_read_with_times_is_answered_with_them_whatever_its_hello_says`)
and acks that name their nodes by id
(`model_append_many::a_client_s_hello_is_answered_with_the_protocol_and_a_frame_of_appends_with_its_acks`). No
old version is still read; a retired log with no dropped range is written as version 1, which
says it all.

Newer versions are refused too, before the node writes anything, naming the file, its format
and the one the node reads (`Error::Newer`): a segment log's `MANIFEST` (either slot), a segment
it lists, and a segment a roll made that the manifest missed (`MF_VERSION` 1, `SEG_VERSION` 3;
`log::props_newer_format::a_log_of_a_newer_format_is_refused_by_name_and_left_as_it_was`, any
version past both, the directory's bytes compared before and after; failed first: a newer slot
beside one of this format was read silently, a newer unlisted segment was dropped as a torn
roll's, and the other two said "invalid" or "does not match MANIFEST", as damage). Every
segment file is checked first, so nothing is swept, rebuilt or dropped before the refusal (failed
first: a sealed segment's index was written again before a newer active segment was reached),
and a slot counts as newer only under a checksum that holds (failed first: a stale slot whose
format bytes flipped refused the log the other slot opens). A release that bumps the segment
format and still reads the one before rolls such an active segment before it appends, else a
rollback reads its records as a torn tail and zeroes them: since an earlier change a log opened on an active
segment of the format before rolls (`a_format_bump_rolls_an_active_segment_of_the_format_before_it`,
the guard that failed on a bump, went with it), and the table above has its tests. Kani:
`log::proofs::newer_never_panics`. `features/formats.feature` (both editions): a node stopped,
its `MANIFEST` rewritten to format 2 or its first segment to 4 under a good checksum, refuses to
start saying so and changes no byte of its data directory, and starts once it is of its own
format again; a
client's batch of a newer format (`PCB5`) is refused and nothing of it stored. Not verified: a
newer index file (`IDX_VERSION`) is rebuilt from its segment and written over (a cache of the
segment: nothing acknowledged is lost); the node's redb file (`streams.redb`, with the owned streams' copies since 11)
refuses a newer summary or copy record by the table above, not checked byte for byte here.

## Compatibility rehearsal (the design notes, delivery step 2)

Each exit criterion is an acceptance scenario on real node processes (no deployment, no
manifests' targets, no live ingestion):

| Criterion | Scenario | What it asserts |
|---|---|---|
| Standalone to cluster import, authorized export back | `features/import.feature` | a Community node's data directory served by the clustered node, taken to three copies on three nodes by a new list, then a stopped node exported (`leader0-node backup`, the operator's, with the node's config) and restored into an empty Community node: the same three assertions each way. The export is refused unless the list gives the node every stream and no log it holds has a gap repair has not filled (`short_export`, `node::props_export`, failed first; `--partial` exports what it holds), and a backup or export of a directory with no log or no stream is refused (`backup::props::a_backup_of_a_directory_with_no_log_or_no_stream_is_refused`, failed first: an empty file was written) |
| Licence expiry | `features/entitlement.feature`: "An expired entitlement keeps serving and refuses a new tenant", "... refuses a node joining and the cluster keeps its data", and "A node killed and restarted after the entitlement expired loses no acknowledged batch" | expiry refuses a new tenant and a node joining, nothing else: a node restarted under an expired entitlement starts, and every batch acknowledged before and after the expiry is held by every node |
| A node rejects unsupported formats before writing | `features/formats.feature`, above | |

No rolling upgrade is kept before v1.0: a release reads only its own formats, and refuses a data
directory or a peer of a release before by name (docs/ARCHITECTURE.md, "Upgrading";
`features/formats.feature`). Not verified: the Kubernetes manifests (the scenarios run node
binaries, the design notes); a node that missed the newest batches entirely (no gap, its log
ends early) exports short: stop it only once the cluster has settled
(`leader0_under_replicated_batches` 0); tenants, keys and classes are not exported (a Community
node has none); a cluster release older than the previous one.

## Protocol model checker

How the models are written and what a pass means: [MODELS.md](MODELS.md).

`leader0-models` rejects a selection with no cases and rejects and declines to cache any case
that explores zero initial states. For weak fairness, the checker computes enabled actions from
each state's labelled, non-stuttering transitions before canonicalization. A test graph whose
sole fair-labelled action leaves the state unchanged must report a liveness violation. The PR
suite exercises the same checker on Replication's `Converge` and Replace's `Heals` at the
bounds below.

A safety check keeps the states it has seen by a 128-bit fingerprint (a SipHash and an FxHash
side by side, `checker::fingerprint`), as TLC keeps 64 bits, not whole: whole, the biggest PR
case (`owned/MC_owned_retention`, 33.5M states) took 8.3 GB, over the CI runner's 7.4; by
fingerprint, 2.3 GB, with the same verdicts and state counts on every case. Not verified, and
why: two states of one fingerprint would have the second taken as seen and what follows it not
explored; with n states the chance is about n²/2^129 if the halves were independent (1e-24 at
33.5M). The liveness check keeps its states whole (Tarjan's SCC walks them). Cases run at once
on a thread a CPU, no more than the memory available holds at the biggest case's peak
(`jobs` in `main.rs`): two on the runner, where a cold full run peaks at 4.1 GB. Not
verified: the bound is the PR suite's biggest case; the nightly bounds' cases are not measured
against it, and a nightly shard holding two bigger ones at once may run out of memory (the
`Limitation:` in `jobs`: each case's own peak). A case's pass
is cached by the toolchain, the checker, its model and the modules its model uses
(`checker::cache_key`), not the runner's registry (`main.rs`), so a pull request that adds a
case checks that case, not every one.

## A tenant's share of the cell's log: `CellShare` (`crates/models/src/cell_share.rs`)

Each tenant has a share of the one log (`log_shares`), and no drop by bytes takes what is stored of
one within its own, whoever leads, and with a drop of an earlier leader still to be applied.

| Model | Invariant | Rules (each off fails it) | Bound |
|---|---|---|---|
| `CellShare` | `Share` | `leader_counts`, `counts_tail`, `till_dropped`, `counts_kept`, `apart`, `rest`, `sum` | three nodes, six entries of two tenants, segments of two (nightly: seven, and a stream that keeps one; and seven with deletes past the share) |

Sizes are not in it: `share::props` holds the count to what the disk has, and
`what_a_stream_wrote_within_its_share_is_there_till_its_age` to three nodes' logs. A refusal is an
entry too, and counts for who is refused: a node that is asked and has let go of more than the
leader then sees that share full in its turn
(`refusals_are_of_who_is_refused_and_so_have_an_end`). That deletes have a budget of their own and
no more is `deletes_past_a_share_have_an_end`; that a tenant can always write what makes room for
it, and then has it, is `who_makes_room_in_a_full_share_has_it_in_a_quiet_cell`,
`who_is_full_may_write_what_makes_room` and
`what_is_kept_counts_for_no_more_than_it_did_in_the_log`.

## Tiered streams on a cell: `CellTier` (`crates/models/src/cell_tier.rs`)

Modelled before it was built: a tiered stream's batches stay in the
cell's archive past the disk's age limit, until `remote_retention_ms`, and a read below the disk's
floor is a ranged GET of the pack the table's index names. The old `Tiered` model's promises, on a
replicated log: a floor and a pass's `Stored` op are decided by the leader and applied later, after
other ops, or dropped by a leader change; a pass reads the table, puts its packs and state, and
proposes its op in three steps, and its put may die (the next pass puts it again) or land after an
election; a node that no longer leads finishes in the bucket what it began (its put, a sweep by the
table it had), beside the new leader's own; a follower is behind by any amount, and may be replaced
empty and given the leader's snapshot; node 1's config says the tiered stream is not.

The design it checks: a tiered stream's batches are in packs of their own, one for each run, and a
pack is never written again. The index names, of each batch, the pack that first stored it (an op
indexes only what is past what is stored); it lets go of a chunk once none of it is live (at the floor's
or the delete's op); a sweep deletes a tiered pack that the table's index names nowhere, of a run the
table says is stored. So the archive's retention of a tiered stream is a pack at a time, whole.

| Model | Invariant | Rules (each off fails it) | Bound |
|---|---|---|---|
| `CellTier` | `Kept`, `Readable`, `NoResurrect`, `FromStart`, `Restores`, `InOrder`, `OthersWhole`, `AckFree` | `stored_first` (`Kept`), `in_table` (`Restores`: a node given a snapshot sweeps the packs it does not know of), `sweep_stored` (`Restores`), `cut_by_table` (`Kept`), `floors_gate` (`NoResurrect`), `start_at_remote` (`FromStart`), `rows_kept` (`Restores`: a writer log's row, which a restore keeps batches by, went with the new epoch), `refuse_missing` (`InOrder`: a node behind finds a pack its newer table let go of, and reads on past the archive), `feeds_cold` (`InOrder`: a feed behind reads the disk alone), `split` (`OthersWhole`), `paced_pass` (`AckFree`) | two nodes, a tiered stream of 3 batches and a delete, 2 passes, a leader change, a replacement, a cold read, a cursor read or a feed's from any place, the writer going on in a new epoch, sweeps by either node (2.4M states, 11 s); with a second stream of a batch and no delete (8.5M, 43 s); nightly: 3 passes (24.9M, 155 s) |

What the model says the plan's design has more of than it needs: a delete need not ask the store,
nor be refused while it does not answer (the old engine's node replaced empty knew nothing of a log
the store held; a cell's table has every batch's place, and a delete is an op of its log: reads refuse
the deleted batches from its place on, whatever the packs still hold, and the sweep takes the packs
once the index lets go of them); nor need the index be in a run's state (a restore reads every tiered
pack the bucket lists, and every run's packs, as `CellBucket`'s does); nor a compaction. The first
version of this model had one, a rewrite of a pack with what is above the cut, and with it the rules a
rewrite needs: a read that catches up and looks again when its pack is gone, a reap of the old pack
only once the op naming the rewrite is applied, the run's state put again first, over only the state
the compaction read (a conditional put), and a cut at what a stored state says. With a pack of a
tiered stream's own for each run there is nothing to rewrite: its packs are as old as their runs and
go whole, one with a live batch left stays, and a read is served only the live ones (`floors_gate`).
No pack a table names is gone while its batch is live, so a read that finds its pack gone was of a dead
batch, and is refused. The floors are the leader's config's, by an op, as the cell's retention is
today. Whether the stream is tiered is not any config's: it is a fact of the stream (`Stream::tier`,
below), so a leader whose config leaves the tier out ends no stream's history; its
`remote_retention_ms` still sets how long the archive keeps it, which node 1 of the model, raising the
remote floor with the disk's, stands for. A late put of a run of a node that no longer leads holds as
it is (its op is never proposed, and the sweep takes its packs once what they hold is stored), and no
run's op rolls the index back (ops apply in the order decided, and index only what is past what is
stored). `Readable` (a cold read of a live batch finds it) is implied here by `Kept` and `Restores`: they look at
the same packs at the sweep, before any read of them ends, so no config fails it first; it is kept as the
read's own check (mutation testing: `read_end`'s `failed` changes no config's result). Not verified: a torn put (`CellBucket`'s); the store down; the disk's room while a restore's
copy is stored again; a read racing a delete; more than one tiered stream; the packs of another line
of the cell (made again from one disk), which the sweep leaves in the bucket.

The code, and what runs it. The model's `pass` is `bucket::upload`, which puts a tiered stream's
batches in packs of its own (`{run}.t{n}`, `put_tiered`). Its op is `Core::indexed`: `op::Kind::Indexed`
is `Stored` plus the chunks, and `Table::indexed` is the model's "indexes only what is past what is
stored" (`last > stored`, the floors' gate, no chunk covering it). `Table::unindex` at a `Drop` is
the floor's let-go. `sweep` is `bucket::sweep` (rules `sweep_stored`, `cut_by_table`). `cold_read`
is `read::Cold` (rule `floors_gate`). `restore` is `bucket::read`, which lists the tiered packs.
Model and property tests: `table::model_table::a_tiered_stream_s_index_is_what_its_ops_say_and_no_more`
(random `Indexed`, `Drop` and delete ops against a reference; it failed first with the `last > stored`
guard out); `table::model_table::a_tiered_stream_the_archive_holds_is_listed_and_its_positions_last_as_long`
(failed first: a list left out a stream that the archive alone held);
`seg::model::a_snapshot_s_head_keeps_the_index_and_one_of_before_has_none` (snapshot format 29; 28 is
read with no index); `read::model::a_cold_read_gives_what_the_packs_hold_below_the_disk_from_the_cursor_on`
(against a reference, an answer's byte cap too; with the floor gate removed it fails);
`core::model_cell::a_tiered_stream_s_batches_off_the_disks_are_where_its_index_says` (12 seeds of the
cell's simulation with a real `file://` bucket, a tiered stream, drops, deletes and leader changes:
every stored live batch is in a present pack, read by the cold read's ranged GET, and in what a
restore of the bucket reads; a sweep took packs, left an object of no run's alone, and a listing
that fails (a name that is no UTF-8) fails the sweep and not the pass). That last test found a bug
the model cannot see: a sealed snapshot is built from the rows its entries touched (`seg::Touched`),
and an `Indexed` op touched none, so the next snapshot lost the index. `node::model_node::a_tiered_stream_the_disk_let_go_of_reads_whole_from_the_archive` (a node's own read
path: a cursor from the start, once retention took the stream off the disk, reads it all; it fails with
the cold read off); `core::model_cell::a_run_whose_index_is_past_an_op_is_not_proposed`;
`node::model_node::a_tiered_class_needs_a_store_and_only_it_has_a_store_s_age`
covers the config's refusals. A review found four paths the first model had no part of: a writer log's row
let go of (by a new epoch or a crowded stream) while the index still named its chunks, so a restore left
them out, a scoped commit took the log for ended and a delete found no epoch; a cold read that kept one chunk
a log and took a 404 for a dead batch, so a node behind read on past live chunks; and a feed's catch-up that
read the disk alone. The model has them now (`rows_kept`, `refuse_missing`, `feeds_cold`, `InOrder`), and the
code's tests: `table::model_table::a_tiered_writer_s_log_stays_while_the_archive_has_it` and
`a_crowded_tiered_stream_keeps_what_the_archive_has_and_a_delete_takes_it` (each failed first), the cold
read's property test (its reference reads every chunk of a log in turn, and a gone pack is an error: it failed
on the old read), and `a_tiered_stream_the_disk_let_go_of_reads_whole_from_the_archive`'s feed from the start
(it waited for ever on the old catch-up). Scenarios: `tiered.feature`. Not verified beyond the model's list: an
index past one op's size is not logged (the run is put, its op is not proposed, and its packs are
swept); moves do not carry the index (a moved tiered stream reads from the disk only); a restore may
bring back batches past the remote floor that no sweep had taken yet; the sweep lists the whole
run's line at each pass.

## Tiered streams on a cell: whether a stream is tiered (`Stream::tier`)

The model is `CellTier`, above. Whether a
stream is tiered is a fact of the stream, set by the append that opens it (`Op::tier`, the bit below
`Op::whole`'s in the op's kind, from the class of the node that took the write), and ended only by the
stream's deletion, so that no node's config, the leader's neither, ends its history. Property and model
tests: `op::props::an_append_says_whether_it_opens_a_tiered_stream` (the bit on an append alone, read
back); `table::model_table::a_stream_is_tiered_as_the_append_that_opens_it_says_and_nothing_after_it`
(random appends saying either, deletes and a row's round trip, against a reference);
`seg::model::a_row_keeps_whether_its_stream_is_kept_whole_or_tiered` (snapshot format 28; 27 is read as
not tiered); `dedup::model::a_group_that_is_rewritten_keeps_what_each_append_says_of_its_stream`;
`mv::model_mv::a_tiered_stream_is_so_where_it_is_moved_to` (a move's and a restore's `Row`);
`node::model_node::a_tiered_class_says_so_of_the_streams_it_opens_and_no_config_after_takes_it_back` (a
node restarted with the class gone, and another set);
`table::model_table::a_stream_whose_logs_went_keeps_whether_it_is_tiered` (retention's `Stream::crowded`
lets every log go and opens nothing: its failing first was the review's find). Not verified: the fuzz targets' ops say no tier
(they say whole). Scenarios: `tiered.feature` (the table's row is snapshot format 29 now, above).


## A node whose disk lost what it synced: `CellRewind`'s `keeps_match` (`crates/models/src/cell_rewind.rs`)

A leader does not fill again a node whose log lacks what that leader counted as its and committed:
its next heartbeat names it, past the node's end, and the node ends (`Short`).

What the model checks: with the leader's fills skipped by the rule, `NoLostAck`, `OneOrder` and
`CellRewind`'s other safety invariants hold in every config (three nodes, two entries, two terms,
node 2's disk put back to a copy taken at any time, so with entries lost below the commit and past
it, restarts and stops as each config has them). `Loud` (no leader fills a node that its heartbeat
ends) and `Stalls` (no leader holds back a node, ready to follow it, that its heartbeat does not
end) only restate the switches: with both on, the model holds back exactly where the heartbeat
ends the node, so neither can fail, and their configs with a switch off
(`MC_rewind_fills_lost`, `MC_rewind_holds_back_all`) fail by definition. What they do show is the
stall a rule that held back every such node would have: a copy put back that differs below the
commit but is not shorter.

The model decides by the follower's real end (`to.disk.len`), which the leader cannot know. The
code is `Core::keeps_match`: the leader leaves out a peer's append rejection whose hint is below
the peer's match and the commit, for `KEEPS_MATCH` ticks (5, a heartbeat at each) from the first,
and then lets Raft fill the node as before. Not verified: that hint test and the 5-tick window are
not modelled; a node whose log differs below the commit but is not shorter, and one whose
heartbeats are all lost for the while, are filled again, not refused (docs/ARCHITECTURE.md, known
limit). At the code: `a_leader_does_not_fill_again_from_below_what_a_node_told_it_it_had` (failed
first) and `a_leader_leaves_out_only_a_peer_s_answer_that_it_lost_what_it_had` (`core::model_cell`);
`damage.feature`'s lost tail holds the exit on real nodes while the leader that heard the node
leads, and accepts a refill once another leads, which leaves the rule unchecked on that run.

## An append that waits past its client's time: `CellLate` (`crates/models/src/cell_late.rs`)

A client that waited `rpc_timeout_ms` is told that nobody knows what became of its append
(`Core::expire`), and sends it again. One that still waited in the leader's queue was proposed after
that, beside its new copy, and a cell whose disk is slow for its load (a 4 MiB round an fsync) filled
its log with batches it had answered so: 91 times the bytes acknowledged at 30 ms an fsync (the
median of five rounds; 9 to 271). An append's group now goes by its time as a delete's does (`sooner`
in `Core::enqueue`), an append a follower gives the leader keeps the time it came with (`timed` in
`Core::heard`, `Peer::Ops`), and the round leaves out what is late by the leader's clock before it
proposes (`without` in `Core::round`).

| Model | Invariant | Rules (each off fails it) | Bound |
|---|---|---|---|
| `CellLate` | `NotAfterUnknown`, `KeptOnceProposed` | `late_appends`, `margin`, `keeps_time`, `at_leader` (`NotAfterUnknown`); `round_decides` (`KeptOnceProposed`) | a leader and a follower, clocks a tick apart, two batches of two copies each, a queue of four, seven ticks, a wait of three |

The code's checks: `an_append_queued_past_its_client_s_time_is_not_proposed`,
`an_append_a_follower_gave_its_leader_is_not_proposed_past_its_client_s_time`,
`an_op_that_happens_once_may_be_taken_for_seven_eighths_of_its_wait`,
`a_group_goes_by_the_first_of_its_deletes_and_commands`,
`a_leader_that_held_a_delete_past_its_time_does_it_no_more`. Not in it: a group goes by its earliest
op, so a newer append in a late group goes with it, and its client is told that nobody knows; a
follower that does not know the leader's clock sends its appends with no time, as before; a leader
that changes, or a node that starts again, gives the new leader what the old one may have had, and a
second copy of a batch applied is a duplicate (`Table`); that what was acknowledged stays in the log
is `NoLostAck` of `crates/models/src/cell_log.rs`; what was proposed before its client's time and is committed after it is
in the log, as before (a slow disk's backlog of rounds, which no rule here bounds); and a commit of
a group's position goes by no time.

## A cell's feeds: `CellFeed` (`crates/models/src/cell_feed.rs`)

A feed of one stream on a cell's node (`serve.rs`, its feeds section): from a cursor
(`Kind::Subscribe`) or from now on (`Kind::SubscribeMany`), it sends each batch as the node applies
its group (`Node::show`) while its client has room, and reads on from the log when the client has
its fill queued, a batch is not in memory (`unread`) or it began from a cursor (`catch_up`, `fed`).
It goes back to sending as entries come when a look at the table finds nothing left to read, and
keeps of its cursor what the table may yet be before (`ahead`). It replaces, for the cell, the old
engine's `LiveFeed`, `CursorFeed` and `MultiFeed` (`livefeed.rs`, `multifeed.rs`), which name only
the old engine's `Store` and `Node` and go with it.

| Model | Invariant | Rules (each off fails it) | Bound |
|---|---|---|---|
| `CellFeed` | `NoDup`, `NoGap`, `Whole` | `skips_past`, `keeps_past`, `one_read` (`NoDup`); `skips_behind` (`NoGap`); `from_rest`, `unread_behind`, `ends_all`, `rechecks` (`Whole`) | one feed; three logs (a writer in two epochs, another in one), two batches each, groups of two, pages of one batch, a cursor anywhere up to past the table (`pr`); three batches each, groups of three, pages of two (`nightly`) |

The code's check: `model_node::model_feed::a_feed_sends_what_its_client_lacks_once_and_in_order`
drives a node through the model's steps (groups applied, a subscribe from a cursor or from now on,
a client whose fill is queued or not at each turn, a tail cache or none) and checks what its client
is sent against the same reference: each log's batches past the cursor, once each, in order, and
all of them. It fails with the cursor's skip left out of `show`, with `from` at each log's end, with
`ahead` forgetting the cursor, and with a second read let out. Not in it: deletes (a read that a
delete passes is read again: `got`'s `late`, rule `its_own` of `cell_lease`), pages cut short
(`ends_all`: the test's batches are small and never fill a `FEED_READ` page of 1 MiB; the model
holds that rule), many feeds (each is its own; a
connection's bounds, `FEEDS_PER_CONN` and `NAMES_PER_CONN`, have unit tests), `FEED_OUT`'s bound on
what a client has queued (here the client is full or not at any step), a feed ended by the edition
or by `max_held_batches_per_feed`, and a stream moved or restored under a feed.

## When a delete is answered: `CellDeleteAck` (`crates/models/src/cell_delete_ack.rs`)

A reader asks more than one node and takes what any of them has (R11 of clients/ARCHITECTURE.md).
The node asked answered a delete once it had applied it, and a follower that had not learnt of the
commit yet still served the stream under its lease: a read right after the answer showed the deleted
events (the TypeScript client's acceptance scenario C05, about one round in a hundred under load).
Now each node says how far it applied the log in `Peer::Raft` (peer protocol 40), the leader says
how far every member did (`Core::done_by_all`), leaving out one it heard nothing of for a lease and
more (`SILENT`), and the node asked answers once that covers the delete, or once it applied it a lease
and more ago (`Node::answer_deletes`); so too a delete sent again, and a floor above 0
(`Control::Floor`), each of which says that a delete took effect.

| Model | Invariant | Rules (each off fails it) | Bound |
|---|---|---|---|
| `CellDeleteAck` | `Unseen`: no node shows the stream to a reader once the delete was answered; `InTime`: it is answered a lease and two steps after the node asked applied it at the latest | `every`, `after_apply`, `lease_over`, `asks`, `lapsed` (`Unseen`); `skips` with `falls_back` (`InTime`) | a leader and two followers, each way between them losing all it carries from any step and carrying again (one way, or both: a follower down), a follower's clock standing still a step in each lease, the answer at the leader or at a follower, a lease of three steps (six nightly) |

Appends need no such wait: a node behind returns fewer batches, never one that is not in the
log, and tells a reader it is at the end only once it applied all of its log (`whole_tail` of
`CellOrder`, `Core::may_end`), so a reader counts it caught up only with every acknowledged batch
(`ReadsAcked`). A delete takes away, and what a node behind still has is what a reader must not see.

The code's checks: the simulator's scene `deleted_everywhere` (`model_sim.rs`: a stream written,
deleted and read of every node at once, thirty times, the leader's word late to one follower; it
failed on every seed before), `cut_off_and_read` (a node cut off shows nothing after the answer),
and `leased` in `core::model_cell` (no node that shows what it has applied less than another node
says every member did, after every step of every seed), and `no_node_shows_less_than_a_delete_that_was_answered_through_every_fault` (the answer stands: once `done_by_all` reached a delete, no node that shows what it has applied less, through leader transfers, restarts, a lost disk and a replaced voter, cut and delayed links, a node whose links carry nothing for longer than a lease, and a node that takes no entry; it failed with the member check of `done_by_all` switched off, and with `SILENT` cut to 200 ms, and `CELL_SEEDS`/`CELL_FROM` widen it; `scale.yml`'s `cell-delete-faults`, by hand, runs 20,000 seeds). Why skipping a member by when the leader last heard it is safe under one-way loss: a
member's lease is only ever Raft's answer to its own ReadIndex, counted from when it asked (`Core::named`),
so the leader heard every ask that gave one (rule `asks`; `MC_delete_ack_by_heartbeat` is a lease
that the leader's word alone would give, and fails). Not in it: a change of leader, which is
`CellDeleteTerms` (below); a
clock slower than a step a lease (the margin of `SILENT` is a tenth of a lease, `CellLease` has the
lease's own bound); and what a member applied is said at its next message to the leader, so a delete is
answered a heartbeat or two later than before (a tick, 10 ms, each).

### A member that is heard but applies nothing: `CellDeleteQuiet` (`crates/models/src/cell_delete_quiet.rs`)

A member whose disk is full, or that catches up a long log, is heard and applies nothing, so the
leader's `done_by_all` stood at what it had applied, and every delete waited the whole `SILENT`: longer
than the Rust and Go clients wait for an answer (1.5 s), so deletes ended "outcome unknown". Now each
member also says with each message what it may show a reader (`Shows` in `Peer::Raft`): the least
entry it shows while it holds a lease, or will show once it applied what an answer named, none
(`u64::MAX`) while it holds none and waits for none (`Core::shows`); and through which of its
questions (its ReadIndex asks, by number, of its run) each is over, answered or asked a lease ago
(`Core::seen`). The leader keeps each question it heard with what it had committed then
(`Core::asked_of`), for Raft names that or more in the answer, until the member says it is over or it
is a lease and more old; and counts a member as through the least of what it may show and of what
those questions name (`Core::shows_of`), if it said so in this term. A member that takes no entry asks
no lease of its own, drops the one it has, and lets go of every answer that could give it one back
(`Core::pass`): kept till it ran out, a lease begun just before its disk filled held the next delete up
for the rest of it, longer than a client waits (`features/delete.feature` failed so;
`core::model_cell::a_node_that_takes_no_entry_holds_no_lease`, failed first). In the model this is a
lease that ends early, which shows less. And a ReadIndex's answer is no longer refused for want of room: its question is an entry
of the message, on no disk, and a node with no room dropped every answer, so none of its questions
ended.

| Model | Invariant | Rules (each off fails it) | Bound |
|---|---|---|---|
| `CellDeleteQuiet` | `Unseen`: the member shows no reader the stream once the delete was answered; `Prompt`: once it said it may show nothing older than the delete, and no question that may begin an older lease is open, the leader may answer | `shows`, `pending`, `covers`, `by_seq` (`Unseen`); `quiet` (`Prompt`) | a leader that answers and one follower, a question at a time, what the follower says on its way while it asks again, each way losing all it carries from any step, a lease of three steps (eight nightly) |

The code's check: `core::model_cell::a_member_that_applies_nothing_holds_up_what_all_applied_only_while_it_may_show_it`
(a member at the end of its logs' list: it failed first, held for good, and with the leader's count
alone, held by the answers it dropped), and `leased` (above) after every step of every seed. Not in it:
a member that catches up a long log and holds answers it may yet pass holds a delete for as long as one
of them may begin a lease, a lease from its question at most (no more than `SILENT` before); a
change of leader (what a member says is counted in the term it said it in, and a ReadIndex, which is
of no term, says nothing of it). A floor above 0 waits for the newest delete the node applied
(`Core::deleted`), not for all it applied, so that writes after it do not hold it up. Not changed: an
append refused for a floor, and an owner's floor, say that a stream was deleted before every node
hides it; they show none of its events, and a reader that reads it then may still get them from a node
behind for the rest of a lease.

### Across a change of leader: `CellDeleteTerms` (`crates/models/src/cell_delete_terms.rs`)

`CellDeleteAck` and `CellDeleteQuiet` have one leader. Review found two ways a change of leader
broke `Unseen`, each reproduced in `core::model_cell` with links that keep their order and only delay:
a node that had stepped down said how far it applied in the field that a follower still on it took for
the leader's word; and a pre-vote, which carries the term the node asks for and is not in, had the new
leader count what it said it may show as of its own term, though the node could still take an answer of
the old leader's. Now a leader's word is a field of its own (`Shows::all`), set only while the sender
leads and taken only of its leader in the follower's own term; and what a member may show is taken only
of a message of the leader's term that is no pre-vote's, or its answer (`Core::heard`).

| Model | Invariant | Rules (each off fails it) | Bound |
|---|---|---|---|
| `CellDeleteTerms` | `Unseen` | `leader_word`, `terms` | an old leader that may step down, a new one that may take the lead, the node that answers (a follower of the old one) and a member whose answer from the old leader, of before the commit, is on its way; the member may ask for a pre-vote, and joins the new term |

The code's checks: `core::model_cell::a_deposed_leader_s_word_is_nobody_s` and
`what_a_pre_vote_says_counts_in_no_term` (each failed first, `Unseen`). Not in it: more than one change
of leader at a time, and leases themselves across terms (`CellLease`).

## What an edition hears of the cell's log: `edition::State`

An edition may keep a count of what the log takes, and write batches of its own under the cell's
writer. What it is told, and when, is the engine's; what it makes of it is the edition's.

| Promise | Check |
|---|---|
| `stored`: each client's batch the log takes is heard of once, on every node alike, as its entry is applied: one that waited at a gap with the one that fills it, never a retry (a duplicate, or an owner's batch stored already), never the cell's own | `table::model_table::an_edition_hears_of_each_batch_the_log_takes_once` |
| `wrote`: the cell's own batch is told as the log took it: stored, waiting at a gap, or a duplicate of one it took | the same |
| `due`: asked with the clock its leader's tick was given and the cell's writer | `core::model_cell::an_edition_is_asked_for_the_cell_s_batch_with_the_leader_s_clock_and_the_cell_s_writer` |
| `writer`: the same on each of a cell's nodes, whatever the order of its Raft ids, and another for another cell's | `edition::model::each_cell_writes_its_own_batches_under_a_writer_of_its_own` |
| `Local::tables`: the export keeps a table a scope, the one the state names a stream's, the rest at `<url>/_`, and a scope's table is emptied once `State::deleted` names it, though its streams are still in the log; without it, the one table at `<url>` as before | `node::model_node::model_export::each_scope_has_a_table_of_its_own_and_a_deleted_one_s_is_emptied` (failed first: every stream in the one table) |
| A node that comes to lead passes each scope's table (`Exporter::scopes`), so a stream deleted while no pass was due goes from its scope's table, though no log goes there now | `node::model_node::model_export::a_new_leader_takes_a_deleted_stream_out_of_its_scope_s_table` (failed first: the rows stayed) |

Core's own edition keeps no count and writes no batch, so a Core cell's log and what it applies
are the same as before; no format or protocol version changes. Not verified here: what an edition
does with the counts (an edition's own models and tests).

## Storage: `crates/models/src/storage.rs`

### `SegmentLog`: one active segment

**Models.** `Log::append` (one write per group; without write caching an fsync per group before
the ack, one group at a time; with write caching an ack once written, the deferred flush outside
the log's lock while appends go on (`Log::begin_flush`, `Flush::sync`, `Log::end_flush`), and an
inline sync once unsynced plus in-flight bytes reach twice `flush_bytes`), the kernel writing dirty pages back in any order, a
power loss that keeps each unsynced record whole, torn or not at all, media damage to a
persisted record, an fsync that fails (the pages it could not write are marked clean, so a
later fsync succeeds without them; the log then refuses everything until a restart,
`Error::Fatal`; with `stale_on_fail`, as on ext4 and XFS, the pages keep their new bytes in the
page cache, where the next process of the same boot would read them), and the recovery scan of `scan()` step for step: the forward scan with its LSN
and group checks, the search past the stop for a later group (fail closed) or the torn group's
own records (truncate), and the zeroing of every leftover record before the log goes on. A
recycled file starts with records of an older generation in any slot. A kill of the process
alone (`kills`), after which the unsynced records stay in the page cache and the next open
reads them, and a later power loss can still drop them.
The search past the stop passes, at once, every 8-byte step whose first 4 bytes are already
read and are not the segment's magic (`unwritten_run`): no header can start there, and the
8-byte walk passed them one at a time (10M steps over the 80 MiB window, 75% of a restart, #40).
It stops at every step that walk would check. `props_tail_walk` holds the run against that walk
over buffers with magics and parts of magics anywhere, `log::proofs::unwritten_run_passes_only_
steps_with_no_header` proves it for any bytes, and the recovery tests of `crates/storage/tests/
log.rs` (`damage_followed_by_a_later_group_fails_closed`, `recovery_looks_for_later_groups_
within_two_groups_and_a_record_of_a_torn_write`) still fail closed and truncate through it.
Not modelled: two fsyncs of one open file description at once (the deferred flush and an
inline sync share the active segment's, `try_clone`), of which Linux reports a writeback error to
one only (errseq), so the other succeeded and a group appended meanwhile was taken as synced.
The code keeps the first error a segment's fsync got, under a lock held through each fsync of
it (`Seg::sync`), and every later sync of the segment fails with it:
`props_fsync::no_append_succeeds_after_a_flush_s_fsync_failed` (failed first: the append was
answered), with a failpoint that reports an error once as errseq does.

**Abstracts away.** Record sizes and the 8-byte search stride (every record start is a slot;
slot i holds LSN i), the read window (it covers the segment), CRC-32C (it catches every torn
or damaged record; the Kani proofs cover the decoder itself), and other segments (the roll is
`SegmentRoll`).

**Invariants.**
- `Prefix`: the log below its end is exactly what was last written there: no record of an older
  generation, no leftover of a dropped group, no hole (a record damaged in place is refused on
  read).
- `AckedSurvive`: without write caching and without media damage, every acknowledged record
  survives any sequence of power losses.
- `SyncedOnDisk`: what the log counts as synced (a node's checkpoint, a replica's ack rest on
  it) is on disk, not only in the page cache. Checked in the `kills` configs.
- `NoFalseAlarm`: recovery refuses to open only after real media damage.
- `FailClosed`: media damage is refused, or costs at most the newest group acknowledged on an
  fsync (damage there followed only by writes the power loss discarded is indistinguishable from
  a torn tail; the replicas and repair restore it). A group acknowledged under write caching
  rests on the replicas until its fsync, and a lost tail may take it.

**Bounds.**

| Config | Segment | Group | Crashes | Other | Distinct states |
|---|---|---|---|---|---|
| `MC_sync` | 5 records | ≤ 2 | 2 | media faults, 1 failed fsync | 425,867 |
| `MC_caching` | 6 | ≤ 2 | 1 | flush at 2, bound 6 (`2 × flush + group`), 1 failed fsync | 1,199,742 |
| `Nightly_sync` | 6 | ≤ 3 | 2 | media faults, 1 failed fsync | 3,959,473 |
| `Nightly_caching` | 6 | ≤ 2 | 2 | flush at 2, bound 6, media faults, caching turned on or off at each restart (`Prefix`, `FailClosed`) | 50,494,976 |
| `MC_caching_onebound` (expect) | 6 | ≤ 2 | 1 | bound 4 (`flush + group`, before an earlier change): `NoFalseAlarm` fails | |
| `MC_sync_retry` (expect) | 4 | ≤ 2 | 1 | a failed fsync retried instead of fatal: `AckedSurvive` fails | |
| `MC_kill` | 4 | ≤ 2 | 2 | kills and power losses | 8,683 |
| `MC_kill_caching` | 4 | ≤ 2 | 2 | kills and power losses, flush at 2, bound 4 | 288,240 |
| `MC_kill_noopensync` (expect) | 4 | ≤ 2 | 2 | kills, the open syncing only a torn tail's zeros: `SyncedOnDisk` fails | |
| `MC_kill_syncfail` | 4 | ≤ 2 | 2 | kills and power losses, 1 failed fsync whose pages stay cached (`stale_on_fail`) | 21,306 |
| `MC_kill_syncfail_trustcache` (expect) | 4 | ≤ 2 | 2 | the same, the open reading the page cache (`drop_cache_on_open` off): `SyncedOnDisk` fails | |
| `MC_modechange` | 5 | ≤ 2 | 2 | media faults, write caching turned on or off at each restart (`mode_change`), flush at 1, bound 4 | 1,827,924 |
| `MC_modechange_tocaching` (expect) | 5 | ≤ 2 | 2 | the same, a lost tail decided by the new config (`persist_mode` off), damage: `FailClosed` fails | |
| `MC_modechange_tofsync` (expect) | 5 | ≤ 2 | 2 | the same, starting with caching, no media faults: `NoFalseAlarm` fails | |

`MC_sync_retry` is the rule never to retry an fsync and then ack, as a model: the
retry succeeds without the pages the failure dropped and acknowledges them.

**Found.** Under write caching several groups are unsynced at once and the kernel writes them
back in any order, so a power loss can keep a later group and lose an earlier one. The scan
read that as damage followed by a later group and refused to open: a node with write caching
on would not restart after a power loss (`MC_caching_unfixed`). Fixed: at most
`Log::unsynced_bound` (twice `flush_bytes`, what an outstanding flush covers plus what landed
meanwhile, plus one group) can be unsynced, so with write caching a hole followed only by
records within that bound is the unsynced tail and is dropped as a whole (repair refills it from
the replicas); a hole followed by more than that is still damage and fails closed. Tests:
`a_power_loss_under_write_caching_drops_the_unsynced_tail_whatever_reached_disk` (failed first)
and `under_write_caching_damage_before_more_than_the_unsynced_bound_still_fails_closed`; the
bound to the byte: `under_write_caching_the_unsynced_bound_is_exact_to_the_last_record_written`.
In slots the worst case is one slot under the bound (the inline-sync check is strict); a bound
one slot shorter still holds, two shorter fails.

**At the code.** `props_caching_crash` in `crates/storage/tests/log.rs` is the model's power
loss on the log itself: random groups under write caching (flushes asked for or not, the
log's own inline syncs, rolls), then each 512-byte sector holding unsynced bytes either reached
disk or kept what it had at the last fsync. The log must open, keep every record an fsync
covered and a prefix of the rest, each as written, keep all of it when nothing was lost, and
not bring back what it dropped after a shorter write. With `scan`'s unsynced bound taken out
(`MC_caching_unfixed`) it fails at once: "damage ... followed by a later group". Before it, no
test the formal gate counts reached the bound's branch (`written_end`), and CI's coverage
reported it as run by no test at all (below, "Formal coverage").

**Found (Jepsen, 2026-12-11).** The open synced the active segment only when it zeroed a torn
tail. After a kill, the unsynced tail was still in the page cache: the open read it, counted it
as synced, and the node's startup checkpoint covered it. A second kill whose writes LazyFS
dropped left the log one record short of the checkpoint, and the node refused to start for good
(`write caching × the composed nemesis`, `append` and `owned`). The model's crash was a power
loss only. Fixed: `Log::open` fsyncs the active segment (`sync_on_open`; off, `MC_kill_noopensync`).
Test: `sim_disk`'s `model_crash`, now with kills and starts that append nothing (failed first:
"acknowledged 320 records, the open has 317", seed 8).

**Found (write caching turned on or off).** The scan took the caching mode from the config it
started with (`flush_delay_ms > 0`), not from how the segment was written. A log that fsynced
and acknowledged every group, damaged in a record, then started with caching on, took the
damage for a lost unsynced tail and dropped every group after it within the bound (48 MiB by
default): 100 records each fsynced, 4 bytes of record 50 damaged, and a start with
`flush_delay_ms = 5` opened at LSN 50, 50 acknowledged records gone with no error. The other
way round, a power loss under caching and a start without it refused to start. The model had
one mode for every run (`mode_change`; `MC_modechange_tocaching`: `FailClosed`;
`MC_modechange_tofsync`: `NoFalseAlarm`). Fixed: the manifest says how the active segment is
written (format 3, `Manifest::caching`: the segment, the offset the run's caching began at,
everything before it synced by the open, and the run's bound), written before the first append
of a run (`Log::open`, `Log::roll`); the scan drops a lost tail only past that offset, within
that bound (`persist_mode`). A manifest of format 1 or 2 reads as written without caching (a
lost tail of a release before this one is refused, loudly), and a log without caching still
writes format 2. Tests (`crates/storage/tests/log.rs`, `props_caching_mode`, each failed first):
`damage_in_a_log_fsynced_group_by_group_fails_closed_though_caching_is_turned_on` (opened at
lsn 50), `a_lost_tail_of_a_run_with_caching_is_dropped_though_caching_is_turned_off` (refused),
`damage_before_where_this_run_s_caching_began_fails_closed` (opened at lsn 2: within one mode
too, a later run's open had synced what the run before wrote); the format:
`props_manifest::a_manifest_says_how_its_active_segment_is_written_and_version_2_says_without_caching`,
`a_lost_tail_under_a_manifest_of_version_2_is_refused`, Kani `manifest_decode_never_panics`;
`features/storage.feature`, "Damage followed by later data stops the node, though its operator
has turned write caching on".

**Found (a silent truncation).** What recovery cut from the end of the log (a torn final
write, or a lost unsynced tail) was in no metric and no log line, so a wrongly decided lost tail
(above) was silent too. The open now counts the records it dropped that still read and the bytes
it cut (`Stats::recovery_truncated_records`, `recovery_truncated_bytes`: `records_in` over what
it zeroes), and the node exports them (`leader0_recovery_truncated_records`,
`leader0_recovery_truncated_bytes`) and warns. Tests (each failed first):
`props_truncation::the_open_counts_the_records_and_bytes_it_truncates`
(`crates/storage/tests/log.rs`: 0 counted for 5 records cut),
`node::props_metrics::a_start_that_truncates_its_log_counts_what_it_cut` (no such metric);
`features/storage.feature`, "A torn final write is truncated and the node carries on" (the
metrics and the warning). No protocol model: a count of what the scan already decided.

**Found (a new log's MANIFEST).** A log's first open created its MANIFEST in place (create,
truncate, write, fsync): a crash before the bytes were durable left an empty MANIFEST, and every
later open refused it ("both manifest slots are invalid"), for good. Fixed: it is written under
`MANIFEST.tmp`, synced, renamed into place and the directory synced, so a crash leaves no
MANIFEST or a whole one; an empty one beside no segment (what that crash left with a release
before this one) opens as a new log, and beside segments it is refused. Tests
(`crates/storage/tests/log.rs`, `props_manifest_create`):
`a_log_whose_creation_a_crash_cut_short_opens_as_a_new_log` (failed first: "both manifest slots
are invalid") and `an_empty_manifest_beside_segments_is_refused`. Not modelled (`SegmentRoll`
starts from a log that exists), and no acceptance scenario: the crash falls within a node's first
start, before it answers anything a scenario could time a kill by.

**Found (review of the fixes above).** Four gaps in them, each fixed: (1) the open read the
active segment's header, and a roll's successor's, before it dropped the cached pages, so a
header whose sync failed, cached alone, was adopted and appended to, and refused at the next
start ("header does not match MANIFEST"): `read_from_disk` now runs before the header is read
(no test fails first: the order within one open, which `SegmentLog`'s Recover takes as one step);
(2) a start with caching off wrote one manifest slot as format 2 and left the other of format 3,
which the release before refuses, so the rollback in docs/ARCHITECTURE.md did not work:
`write_manifest` without caching writes the other slot too while it is of format 3
(`props_caching_mode::a_start_without_caching_leaves_no_slot_of_format_3`, failed first: slots
2 and 3); (3) the MANIFEST itself was read through the page cache: it is read from disk too;
(4) a MANIFEST of zeros (an in-place creation's length before its bytes) beside no segment opens
as a new log (`a_manifest_of_zeros_beside_no_segment_opens_as_a_new_log`, failed first: "both
manifest slots are invalid"). `features/lostwrites.feature`: a node that lost power under
caching, part of its unsynced writes kept, starts with caching turned off (whether the power cut
leaves a hole before a kept group is the shim's draw, so it is a guard, not a reproducer).
Not changed: a group synced by a deferred flush and later damaged within the unsynced bound is
dropped with the lost tail; `FailClosed` owes only what an fsync acknowledged, the trade write
caching makes. A write-caching manifest's 24 bytes take one segment of the slot's room at most
(1,336 to 1,335 at 64 KiB).

**Found (fsyncgate).** On ext4 and XFS a page whose writeback failed stays in the page cache
with its new bytes, marked clean, and the error is reported once (Rebello et al., "Can
Applications Recover from fsync Failures?", ATC'20, §4; btrfs reverts the page; PostgreSQL's
fsyncgate, 2018). The log's fsync error is fatal and the node exits, but its restart in the same
boot read the active segment through the cache: the group the failed fsync never wrote, then an
fsync that wrote nothing and succeeded, and the node's checkpoint and replicas counted the group
as durable. A power loss then took it, and the node refused to start for good (its checkpoint
past its log) or found damage followed by a later group. `sync_on_open` reasoned about a killed
process's *dirty* pages only, and the model dropped what a failed fsync had not written
(`MC_kill_syncfail_trustcache`: `SyncedOnDisk`). Fixed: `Log::open` fsyncs the active segment
and drops its clean pages (`POSIX_FADV_DONTNEED`, `read_from_disk`) before it scans it, and the
node does the same to `streams.redb` before redb opens it (`drop_cached`). Tests:
`props_page_cache::the_open_reads_the_active_segment_from_disk_not_from_the_page_cache`
(`crates/storage/tests/log.rs`) and
`summary::props::the_open_reads_the_database_from_disk_not_from_the_page_cache` (both failed
first: the page was still cached after the open). Not verified: that the kernel drops the pages
(`POSIX_FADV_DONTNEED` is advice; a page another process maps or locks stays, and nothing maps
these files), and no acceptance scenario: the `lostwrites.c` shim fails an fsync without the
kernel's page cache behaviour, which no process outside the kernel can show the node.

### `SegmentRoll`: a segment roll and the restart after it

**Models.** `Log::roll`: rename the spare into place, fsync the directory, write and sync the
new header, write and sync the next manifest slot, switch appends to the new segment (the roll
returns). Then, on the log's sealer thread with appends going on, `seal` writes the
sealed segment's index (tmp file, sync, rename, directory fsync; the tmp file written a 4 MiB
chunk at a time, each synced, at `prealloc_bytes_per_s`, and hurried by whatever waits for it:
one step of the model, as nothing reads the tmp file) and publishes it to readers in
two steps (`Seg::disk` set, then `Seg::entries` emptied under their write lock). Alongside: a
reader of the sealed segment (`Seg::index`: its look at `disk`, then its read of the index or
the entries), an append into the new segment, retention dropping the sealed segment
(`drop_until`), a failed index fsync, the index file damaged, a power loss before any step, a
torn manifest slot write, and `Log::open` on what survives: the newest valid slot, every listed
segment present with a matching header, a successor the manifest missed adopted when its header
is durable, an index used only if it checks out (else the segment is scanned).
The code had parted from this at the head: it skipped a missing or mismatched head segment as
a retention whose manifest write was lost, which retention's order rules out (`begin_drop`
syncs the manifest without the dropped segments before `DropFiles::finish` removes or
recycles a file), so it only hid damage. It now refuses to open as the model does
(`a_damaged_or_missing_head_segment_is_refused`, which failed first; `storage.feature`: a node
whose oldest segment no longer reads refuses to start).
Fail-closed by design, and a cost of it: bit rot in the newest manifest slot falls back to the
older one, which may still list a head segment a retention since removed; the open then
refuses, as for any listed segment missing, where it used to move the floor past it. No release
removed a segment file before its manifest write (every version of the drop writes and syncs
the manifest first), so no data directory holds such a leftover from an upgrade.

**Abstracts away.** Records (counts; `SegmentLog` checks the scan), spare preallocation,
recycling, and the manifest's side of a drop (a dropped segment's records are no longer owed).

**Invariants.** `OpensAfterAnyCrash` (a power loss at any step never stops the log from
opening), `AckedSurvive` (the open serves every acknowledged record, the new segment's
included), `ReadsFindAcked` (a read finds the sealed segment's records however it interleaves
with the publish), `FencedAfterIndexFailure` (no append is acknowledged after the index write
failed) and `NoStrayIndex` (no index file of a dropped segment is left). Each rule has a config
that turns it off and fails:

| Config | Rule off | Fails |
|---|---|---|
| `MC_roll_nodirsync` | the directory fsync after the rename | `OpensAfterAnyCrash` |
| `MC_roll_trustindex` | the open checks an index before using it | `AckedSurvive` |
| `MC_roll_indexonly` | a sealed segment is read from RAM until its index is published | `ReadsFindAcked` |
| `MC_roll_clearfirst` | the index is published before the entries are emptied | `ReadsFindAcked` |
| `MC_roll_unlocked` | a reader holds the entries' lock from its look at `disk` to its read | `ReadsFindAcked` |
| `MC_roll_nofence` | a write after a failed index write is refused | `FencedAfterIndexFailure` |
| `MC_roll_dropnowait` | a drop waits for the index write that is out | `NoStrayIndex` |

`MC_roll`, every rule on, is exhaustive (166 states). The code's tests (`crates/storage/tests/log.rs`):
`model::a_crash_after_a_roll_before_its_index_is_synced_loses_nothing`,
`model::appends_commit_while_the_sealed_segment_s_index_write_is_held`,
`model::a_failed_index_write_fences_the_log_at_the_next_write`,
`model::a_drop_and_a_close_wait_for_the_index_write_that_is_out` and the `SealHeld` step of the
log's model test; in the store, `model_replay::absorb_waits_for_the_index_of_a_segment_and_appends_go_on`.

Not verified: a second roll while the first's index write is out (the model has one roll).
The code waits for it (`Log::join_sealer` at the start of `roll`), covered by
`model::appends_commit_while_the_sealed_segment_s_index_write_is_held`. Nor `close` and `Drop`
waiting for it (`model::a_drop_and_a_close_wait_for_the_index_write_that_is_out`). The index's
chunks and pace (written whole, then fsynced, a 28-70 MB burst at each roll that held the
log's deferred fsyncs up to 195 ms on a 125 MB/s disk) are timing, not a step the model needs:
`props_paced_index` holds that a chunked write is the index written whole (byte for byte, and
trusted by the next open) and that a wait hurries it.

**Spares reserved by `fallocate`** (`Config::fallocate_spares`, off by default since an earlier change, a node's on under write caching;
zero-filled where the filesystem has no `fallocate`, or when it is false). The models abstract spare
preallocation, and a spare's content is not what recovery relies on: an unwritten range reads
as zeros, as a zero-filled spare does. Checked at the code: `props::crash_inside_the_last_write_
recovers_a_prefix` (`crates/storage/tests/log.rs`) runs with both fills, the active segment
being a spare; `props_spares::a_spare_s_blocks_are_reserved_by_fallocate_or_zeros` checks that
the blocks are taken (`st_blocks`) by `fallocate`, by the fallback on `EOPNOTSUPP` (a
failpoint) and by zeros (it fails on a fallocate without the fallback, and on a sparse
`set_len`). The space is reserved 4 MiB at a time at the zeros' pace
(`spares_are_filled_at_a_paced_rate_in_the_background`, both fills): reserved at once, a node
took two segments of disk at its open, and the cluster crate's three-node tests ran out of
disk. A spare that fails before its rename (no room, a write or sync error, the log closing)
removes its `spare-tmp-*` file: the preallocator retries every 100 ms, and on a full disk each
retry left a file (and the blocks it had taken) until a restart swept them
(`props_spare_cleanup::a_spare_that_fails_leaves_no_file`, the preallocator's retries and a
roll's own spare, checked after a close and before any open). Under write caching a roll that finds no spare reserves its segment by `fallocate`
whichever fill is set, and zero-fills it only where the filesystem has none: zeros there are a
segment's write on the WAL thread, every append waiting (256 MiB: 1.2 s on all three nodes at
once), and no ack waits for the fsync they make cheaper. `model_roll_without_spare`
(`crates/storage/tests/log.rs`) checks both fills and both modes, by `Stats::spares_zeroed`.
A node whose config does not name the fill reserves by `fallocate` under write caching and
zero-fills otherwise (leader0-export's `config::props_spare_fill`; `storage.feature`, by `leader0_spares_zeroed_total`).
**Decided (#40, PR #61): a fresh log's first segment stays zero-filled.** With no spare (an empty
data directory) the open zero-fills its first segment on the opening thread, `segment_size` of
zeros (1 GiB by default, 0.6-0.7 s on a fast disk, 1.3-1.6 s for three nodes on one disk) before
the node listens. Reserving it by `fallocate` instead was built, measured and dropped: the start
was 0.7 s sooner, but every fsync over that segment converts its extent, so until 1 GiB is written
a node that fsyncs every group acknowledged 37-45% fewer MB/s at 1.8x the ack p50 and 2.6x the p99
(saturating 27 KB appends), and +57% p99 under a light load that may take days to fill it; three
nodes under load were 12% behind by 10 s, and CI's perf gate failed it (storage row 0.608). A
throughput-bound node ends that first segment later than with zeros, a light one pays the p99 for
as long as the segment lasts. Whoever needs a fast start (a test's cluster) sets a small
`segment_size` (64 MiB: ~40 ms of zeros) or waits for its first ack; write-caching nodes already
reserve by `fallocate`, where no ack waits for the fsync.
A full disk still fails the roll, not a group commit: `single-node.feature`, with both fills; the shim (`lostwrites.c`) refuses `fallocate` on a full
disk (`rustix` goes through libc for it, `use-libc`). Not verified: a filesystem that accepts
`fallocate` and does not reserve the blocks (no such Linux filesystem is known; `st_blocks` is
what the test reads).

### `FullRoll`: a roll the manifest has no room for

**Found.** The manifest's slot (`MF_SLOT`, 64 KiB) has room for 1,336 segments. A roll past them
renamed its spare, synced the directory and wrote the new segment's header before it found that
the manifest did not fit: that fenced the log, and every open after it adopted the durable
successor and failed on the same write, so the node never started again (nothing acknowledged was
lost).

**Models.** `Log::roll` and `Log::open` of a log with no room for one more segment, and with room
once retention dropped one (`Log::drop_until`): the check, the rename, the directory's fsync, the
header, the manifest; small appends into the active segment, which move the log's end; a power
loss at any step, with the names not yet synced on disk or not; and an open that crashes in turn.
It starts as a full log that is up, and as one the release before left: down, its successor
durable and unlisted.

**Invariants.** `OpensAfterAnyCrash`, `FullIsNotFenced` (a full log goes on: it is refused an
append, not fenced) and `ListedIsDurable` (the manifest lists no segment that is not there). Each
rule has a config that turns it off and fails:

| Config | Rule off | Fails |
|---|---|---|
| `MC_full_nocheck` | the roll asks for the manifest's room before it renames the spare | `FullIsNotFenced` |
| `MC_full_adopt` | the open does not adopt an empty successor the manifest has no room for | `OpensAfterAnyCrash` |
| `MC_full_leave` | it removes it, rather than leave it there: an append moves the log's end off the LSN its header names, and the next open refuses it | `OpensAfterAnyCrash` |
| `MC_full_nosync` | the removal is synced before the log takes an append | `OpensAfterAnyCrash` |

`MC_full`, every rule on, is exhaustive (251 states). The code against a reference that takes the
same steps: `props_full_manifest::a_log_at_its_manifest_s_room_agrees_with_the_model`
(`crates/storage/tests/log.rs`: appends, drops, restarts with write caching and without, a roll
crashed at each of its steps, from the successor the release before left and without it);
`model_full` (`crates/storage/tests/sim_disk.rs`) loses the power after the open that removed the
successor. `props_full_manifest::a_full_log_opens_again_refuses_appends_and_goes_on_once_retention_makes_room`
failed first ("manifest exceeds 65536 bytes (1337 segments)", at the first reopen). A successor
that holds anything, whole or damaged, is refused and kept
(`a_full_log_s_successor_that_holds_anything_is_refused_and_kept`): nothing is appended to a
segment before a manifest lists it. A full log whose active segment is of an older format, which
the open rolls past, opens too
(`a_full_log_whose_active_segment_is_of_format_2_opens_and_rolls_once_there_is_room`).

**Above it.** A node does not run its log that full: the write gate refuses new writes once the
manifest has room for fewer than 36 more segments (`WriteGate`, below).

**Not modelled.** The manifest's torn slot (`SegmentRoll`), and write caching: a log filled without
it and opened with it has no room to say so and is written without. The code's side of that is
tested (the model test's restarts with caching; `wal::props_uncached` for the node's warning).

### Kani proofs in `crates/storage`

| Harness | Property | Bound |
|---|---|---|
| `record::proofs::decode_is_total_and_bounded` | `decode` never panics; an accepted record is of format 2 or 3, lies inside the buffer, its header (72 or 76 bytes), key and payload exactly fill its length, a format 2 record's tag is 32 bits, its generation is the one asked for, `next` is 8-aligned | 84-byte buffers, every offset 0..=9, any bytes and checksum |
| `record::proofs::padded_record_roundtrips`, `padded_record_of_format_2_roundtrips` | `decode(encode(x)) = x` field for field (the accept time too), `Invalid` under any other generation, in format 3 and 2 | 2-byte key, 3-byte payload, any field values |
| `log::proofs::manifest_decode_never_panics` | a manifest slot of any bytes decodes or is refused, and says write caching only in format 3 | 0..=125 bytes |
| `log::proofs::newer_never_panics` | `newer` and `slot_sums` of any bytes never panic; a format is said newer only under its magic and past `SEG_VERSION`; a slot sums only with its body inside it | 0..=29 bytes, any checksum |
| `log::proofs::index_decode_two_keys`, `index_decode_covers_records` (`index_decode_never_panics` before) | an index file of any bytes decodes or is refused; an accepted one declares what it holds, and its key runs cover its by-key section | 0..=68 bytes: no record, two keys of up to 2 bytes; 0..=162 bytes: one record in each section, one key of up to 4 bytes |
| `log::proofs::unwritten_run_passes_only_steps_with_no_header` | the tail walk's run (`unwritten_run`) never panics, moves a whole number of steps, at least one, and passes only steps whose 8 bytes are read and do not start with the magic | 40 bytes, any start in them, any magic |

CRC-32C is stubbed (unconstrained, or constant for the round trip), so the proofs also cover a
torn or foreign write whose checksum happens to match.

**Found.** `Manifest::decode` indexed its body before checking its length: a slot whose body
is shorter than its fixed fields under a matching checksum panicked the open instead of falling
back to the other slot (`manifest_decode_never_panics`; test
`a_manifest_body_too_short_for_its_fields_is_refused_not_a_panic`).

## Dormant streams: `Dormant` (`crates/models/src/store.rs`)

**Models.** A stream leaving RAM and coming back from its summary (`Inner::evict`,
`Inner::wake`); a checkpoint collected under the store's lock (`Store::begin_checkpoint`:
the changed streams' summaries, `cold_end`, `contiguous`, the LSNs in RAM, the forgotten ones)
and written later without it (`end_checkpoint`), or failing, or dropped unwritten (`Abandon`:
its caller cancelled between the two, `checkpoint::Begun`); records appended and marked
durable in any order, forgotten by a stream's own retention (one record, or its oldest up to a
floor the stream keeps, `Trim`), absorbed in LSN order and served from the index from then on
(nothing below the floor, `Inner::kept`); a power
loss (RAM and an unwritten checkpoint gone, every record in the log recovered) and the restart
(`Store::open`): each summary, the RAM records of the checkpoint put back, the records past it
replayed as new unless forgotten.

**Abstracts away.** Batches' contents and sequence ranges (a record is its LSN and belongs to a
stream), frontiers (a stream's state is the set of records it serves), segment boundaries and
dropping (whole-segment drops follow a checkpoint in `Node::apply_retention`; the twin model and
`tests/dormant.rs` check them), redb (a commit is atomic and durable). A pass that drops takes
that checkpoint and no other: what the drop and trim change is written by the next pass, so a
crash before it restarts from the checkpoint before the drop. The twin model's `Retain` is that
step (checkpoint, drop, trim, and no checkpoint after), and its `Crash` follows it in any order;
`node::props_cleaner::a_pass_checkpoints_once_whether_or_not_the_cap_drops` failed first (two
checkpoints, ~1.1 s each at 50,000 streams).

**Invariant.** `Exact`: a stream in RAM serves exactly its durable records its retention did not
forget, whether it never left RAM, left it and came back, or the node restarted (what retention
forgot after the last checkpoint is back after a crash; the next pass forgets it again).

**Bounds.**

| Config | Streams | Records | Crashes | Distinct states |
|---|---|---|---|---|
| `MC_dormant` | 2 | 3 | 2 | 1,420,576 |
| `Nightly_dormant` | 2 | 4 | 2 | 39,918,968 |
| `MC_dormant_evict_in_flight` (expect) | 1 | 2 | 0 | eviction while a checkpoint is in flight: `Exact` fails |
| `MC_dormant_clear_at_commit` (expect) | 2 | 3 | 0 | a stream clean once written, not once collected: `Exact` fails |
| `MC_dormant_replay_forgotten` (expect) | 1 | 3 | 1 | the restart replays a record forgotten past `contiguous`: `Exact` fails |
| `MC_dormant_mark_below_floor` (expect) | 1 | 2 | 0 | a record marked durable below its stream's floor is served until absorbed: `Exact` fails |
| `MC_dormant_abandon_unrestored` (expect) | 1 | 2 | 1 | a checkpoint dropped unwritten leaves its streams counted as written: `Exact` fails |
| `MC_dormant_two_at_once` (expect) | 1 | 2 | 1 | a checkpoint begun before another ended is written after it: `Exact` fails |

**Found.** An eviction between a checkpoint's collection and its write: the stream counts as
clean, leaves RAM, and wakes from its older summary (`MC_dormant_evict_in_flight`). Fixed: no
stream leaves RAM while a checkpoint is in flight, and a write that fails marks its streams
changed again. Test: `no_stream_leaves_ram_while_a_checkpoint_of_it_is_in_flight` (failed first).

**Found** by the twin model below, then modelled (`Trim`, the floor, the switch
`ForgetBelowFloor`): a record written before its stream's retention forgot a later one and
marked durable after it was served from RAM, and hidden by the stream's floor once its segment
was absorbed or the node restarted, still counted in the stream's bytes
(`MC_dormant_mark_below_floor`: Write, Write, Mark 2, Trim 2, Mark 1, Absorb). Fixed: a batch
that becomes durable below its stream's floor is forgotten then (`Inner::settle`), as one of a
deleted log is.

**Found** (a test under load that restarted a node, then modelled: a second checkpoint in flight,
the switch `one_at_a_time`): `Node::pass` kept a retention pass's checkpoint and `relieve`'s apart,
and not the one a cluster's node takes before it says that it goes by a new list. Begun first and
written last, the pass's put a stream's older summary back, no later checkpoint wrote the newer one
as nothing changed since, and a restart had forgotten what the node had said was on its disk
(`MC_dormant_two_at_once`). Fixed: `Store::begin` waits for the one before it to end. Test:
`a_checkpoint_begun_before_another_ended_undoes_nothing_of_it` (failed first).

**Found** (CI's `restart_memory`, then modelled: `Abandon`, the switch `abandon_restores`):
a checkpoint whose caller was cancelled after `begin_checkpoint` (a test's aborted task: no task
of the shipped node is cancelled mid-checkpoint) dropped what it collected, its streams counted
as written, the next checkpoint covered their records without their summaries, and a crash lost
an acknowledged batch (`MC_dormant_abandon_unrestored`: Write, Mark, Absorb, Collect, Abandon,
Collect, Commit, Crash). Fixed: `LocalNode::checkpoint` holds its collection in a `Begun`, whose
drop unwritten marks its streams changed again, as a failed write does. Test:
`node::props_restart::a_checkpoint_cancelled_after_it_began_loses_no_acknowledged_batch`
(failed first).

## Retired writer logs: `Retire` (`crates/models/src/store.rs`)

**Models.** One stream in RAM (a stream leaving RAM whole is `Dormant`'s) and its writer
logs. A log's frontier is its contiguous end. A checkpoint is collected under the
store's lock (`Store::begin_checkpoint`): the summary less the logs that hold nothing (no batch
in RAM, no range in a sealed segment, nothing packed), and a record for each of those; it is
written later without the lock (`end_checkpoint`, one `Db::commit`), or fails; then each such
log leaves RAM (`Inner::retire`). Anything that names a log looks it up first, and a retired one
comes back from its record (`Inner::restore`, through `wake_log`). Appends, retention taking a
log's batches, the stream given up (`Inner::release`), a power loss and the restart
(`Store::replay`: the summary, the log past the checkpoint replayed).

**Abstracts away.** Batches' contents and sizes, segments, other streams, eviction of the
stream (`Dormant`), the identity rule (a writer goes on at its end).

**Invariant.** `Exact`: what the store answers for every log (RAM, else its record, else
nothing) is its contiguous end by the segment log, at every step.

**Rules, each with a config that turns it off and fails `Exact`.**

| Rule | The code | Off: config | What breaks |
|---|---|---|---|
| `Unchanged`: a log leaves RAM at the commit only as it was collected | `Inner::retire` | `MC_retire_unchanged` | a batch taken between the collect and the write is in neither the summary nor the record |
| `Atomic`: the record is in the transaction of the summary that omits the log | `Db::commit` | `MC_retire_late_record` | a lookup, or a crash, before the record is written finds no frontier |
| `BySince`: a record is void once its stream was given up after it | `Inner::restore` | `MC_retire_since` | the log comes back with what was given up |
| `RestoreOnReplay`: the replay restores a retired log before it indexes its batch | `Store::replay` | `MC_retire_replay` | the log begins again at 0, with a gap below the batch |

**Bounds.**

| Config | Logs | Batches | Crashes | Releases | Distinct states |
|---|---|---|---|---|---|
| `MC_retire` | 2 | 3 | 2 | 1 | 22,274 |
| `Nightly_retire` | 2 | 5 | 2 | 2 | 2,078,896 |

**At the code.** `store::model_dormant`'s twin store never checkpoints, so it never retires a
log; the other one does, and both answer every query alike after every step (frontiers, live
starts, cursors, inventories, `has`/`get` of every sequence). Its `Retiring` step takes a batch
while a checkpoint that retires its log is in flight (`Unchanged`), with a checkpoint before it
the batch's log comes back from its record and a crash next replays it (`RestoreOnReplay`), and
`Release` gives a stream up just after its logs retired (`BySince`). Each rule turned off in the
code fails the model test. **Found** by it: a log of a stream given up was listed by
`inventory` with a frontier of nothing, where the store that had retired it listed nothing;
both mean the same, and `inventory` now lists only logs with a frontier, as `frontiers` does
(`vec![Retiring(1, 0, 0, false), Delete(1, 2), Release(1)]`).

### Dormant streams at the code: `store::model_dormant`

Two stores over two logs written alike (96 runs of up to 40 operations, and the cases below
every run): reservations, writes, durable marks in any order, failures, absorption, retention as
the node runs it (checkpoint, drop of whole sealed segments, trim), floors inside a segment,
streams' own retention; the second store also puts every stream it can out of RAM, writes
checkpoints that fail before or after they are durable, evicts with a checkpoint in flight,
fails its summary reads, and crashes back to its checkpoint. After every step both answer every
query alike: totals, frontiers, live starts, inventories, `has`/`get`/`durable_below`/
`log_batches` for every sequence, cursor reads, seeks by time, tails, event-time reads.

A peer's repair reads a dormant stream without waking it: its inventory (frontiers),
its fetches (`log_batches`) and the retention each fetch applies first (`trim_stream`, `due`)
answer from the stream as a wake would put it in RAM, in an `Inner` of its own
(`Store::asleep`: the summary, `reconcile` included), which is dropped after; a stream with
something due wakes and trims as before. Waking, a node serving a full repair (a replaced peer
following its log from the start) held every stream it named and fetched in RAM at once. The
twin model's answers include the inventory, every log's fetch from every sequence and each
stream's expiry, read while the second store's streams are out of RAM;
`store::tests::repair_reads_a_dormant_stream_as_its_wake_would_after_segments_dropped` covers
a summary retention made stale (the model reaches no such read: a scratch without the floor
passed it). Failed first: `repair_s_inventory_leaves_dormant_streams_out_of_ram` (20 of 20
woken by one page) and `repair_s_fetches_leave_dormant_streams_out_of_ram` (20 of 20).

A retention pass vacates the streams out of RAM its segments name (`Store::vacate_asleep`) a
few hundred at a time, RAM relieved between (`Node::vacate`, `relieve_in_pass`): the cleaner
copies every stream of a class it meets forward, each such stream is woken to vacate, and one
call held all of them in RAM until the pass ended (200,000 on a peer under a full
repair). `model_floor`'s `Cap` checkpoints and puts every stream out of RAM between the
streams in RAM and those out of it; `node::props_cleaner::a_pass_that_vacates_the_cleaner_s_copies_keeps_their_streams_out_of_ram`
failed first (3,000 of 3,000 in RAM at once).

**Found** (each a fixed case of `the_cases_the_model_found_and_its_rare_paths`, failed first):
- `frontiers(None)` and `live_start(None)` read a dormant stream's summary as written, before the
  segments retention dropped since: a stale contiguous end (now such a stream is woken first).
- A restart put a batch back in RAM after a dropped segment had trimmed its log up to it, but
  did not move the log's contiguous end over it.
- The restart replayed a batch forgotten past `contiguous` as new (now the checkpoint lists
  them with the dead ones), and a batch replayed as new did not see the batches put back in RAM
  later in the log (now those are put back first).
- A floor inside a segment (store-level `trim`; the node drops whole segments) left dormant
  streams' totals counted until they woke: such a trim wakes them first.
- A floor inside a segment forgot every batch of a log below it, but its gap stayed: `trim`
  raised the store's floor only once done, so the gap's read still saw the batches just
  forgotten, where a restart, reading at the new floor, closed it. Now the floor is raised
  first (`a_trim_inside_a_segment_closes_a_gap_as_a_restart_does`).
- A stream's `ooo` flag missed a batch marked durable before its predecessor at a later LSN, so a
  seek by time (`cursor_at`) could stop before the lowest sequence (a bug on main too).

- A batch older than its stream's retention floor when it became durable (written before a
  later one the stream's retention then forgot and marked durable after, or logged in the same
  millisecond as a forgotten one with a lower sequence) was served from RAM and counted, then
  hidden once absorbed: readers saw it until the segment sealed or the node restarted, and the
  stream's bytes counted it until the segment was dropped. The twin store absorbs between
  passes (`Relieve`) where its reference does not, so they disagreed. Now `settle` forgets it
  when it becomes durable (`MC_dormant_mark_below_floor`).
  Not fixed, and not in the model (its floor is a log position, the code's an age of time,
  sequence and LSN): a batch written after the trim can be below the floor too (another
  writer's log, the same millisecond as the last forgotten batch and a lower sequence, or a
  clock that stepped back). It is acknowledged and then forgotten, where before it was served
  until absorbed. A review found it; the store has no test of it.

## Deleting a stream: `Delete` (`crates/models/src/mesh_a.rs`)

`Control::Delete` (`Node::delete_stream`, `Inner::set_floor`, `Inner::settle`). One stream; a
writer log is its epoch and holds one batch; a batch reaches a node from a client or a peer, is
reserved, then durable; a delete is a floor that reaches peers as batches do; repair replaces a
batch with the majority's bytes in two steps (found durable, then indexed once written); nodes
crash (what they had reserved or were replacing may or may not have reached the log) and lose
disks.

| Config | Bounds | Checks |
|---|---|---|
| `MC_delete` | 3 nodes, epochs 1..2, 2 deletes, copies 2 | `DeletedStaysDeleted` (a node holding a floor holds nothing below it), `AckedIsDeleted` (a floor is above every batch acknowledged before it) |
| `MC_delete_lostdisk` | the same, one disk lost | `DeletedStaysDeleted` |
| `MC_delete_lostdisk_acked` | the same | expects `AckedIsDeleted` to fail: a known limit (the nodes asked may not hold an acknowledged batch after a disk loss, as for `Client::end`) |
| `MC_delete_norefuse` | no refusal and no drop at durable | expects `DeletedStaysDeleted` to fail: a peer that was down hands the stream back |
| `MC_delete_norecheck` | refusal only | expects it to fail: a batch reserved before the floor is indexed after it |
| `MC_delete_noreapply` | a restart replays without the floor | expects it to fail |
| `MC_delete_noresettle` | a replacement is indexed without the check at durable | expects it to fail: a delete between the two steps of a replacement, which a review of the code found (`Store::replace`) |
| `MC_delete_onenode` | the floor from the accepting node alone | expects `AckedIsDeleted` to fail: a batch acknowledged on the two other nodes survives |

What the model found before any code: refusing a batch at reservation is not what keeps a
deleted stream deleted (with the drop at durable, `DeletedStaysDeleted` holds without it; the
refusal is for the client); the drop at durable and the floor at restart are. What the model
tests found in the code: the live feed's own filter of absorbed records served a deleted batch of
a stream out of RAM, and floors held beside the summaries were applied twice after a restart
from a checkpoint that already had them (so the floor moved into the summary).

An invariant named `Converged` was removed: its premise assumed what it concluded, so it held
of any model. Convergence of what nodes hold is repair's (`Replication`).

Not in the model:
- the floor's value (`delete_floor`, a property test);
- the record's own replication (it is a batch: `Replication`), and its retention: here a
  floor reaches a peer at any later time, while a node away for longer than the log keeps the
  record never gets it (docs/ARCHITECTURE.md, "Deleting a stream", Limits);
- a record stored and not applied (`Store::reapply_floors`: a unit test in
  `store::model_delete`), and what the node keeps outside its log (compacted values, dedup ids:
  `node::props_delete`).

## A stream's nodes: `Placement` (`crates/models/src/mesh_b.rs`)

`placement::nodes_of`, `Node::holds`, `Node::targets`, `Node::replicate`,
`Node::fetch_missing`. One stream, placed on some of the nodes (`Placed`); a batch reaches a
node from a client or a peer, is reserved, then durable and confirmed; the node that accepted
it acknowledges at `Copies` confirmations from the stream's nodes, its own among them; nodes
crash (what was reserved may or may not have reached the log) and lose disks.

| Config | Bounds | Checks |
|---|---|---|
| `MC_placement` | 5 nodes, 3 placed, 2 batches, copies 2, one disk lost | `AckedOnItsNodes` (an acknowledged batch is on `Copies` of the stream's nodes, less the disks lost), `Confined` (no other node stores anything of it) |
| `MC_placement_anywhere` | every node stores what a client hands it | expects `AckedOnItsNodes` to fail: a batch acknowledged with its copies on nodes no reader of the stream is served from |

The static model has one rule (`Confine`), and it is three checks in the code, one per path a
batch arrives by: `serve` passes a client's append to one of the stream's nodes (and `append`
takes nothing of a stream that is not the node's, whoever calls it), `replicate` refuses a
peer's batch, `fetch_missing` skips the log in repair.

The list of nodes changes (`max_version` > 0): a placement has a version (`P0`, `P1`, `P2`), an
operator issues the next, and each node learns of a newer one in its own time (`Node::adopt`).
A node that is no longer one of the stream's nodes by its own version collects a vouch from
each of the stream's nodes (`Control::Lacks` answered with nothing) and then gives the stream
up (`Store::release`).

| Config | Bounds | Checks |
|---|---|---|
| `MC_move` | 4 nodes, {a, b, c} becomes {b, c, d}, 2 batches, crashes | `AckedDurable` (an acknowledged batch is on `Copies` nodes whatever versions the nodes are on), `Settled` (once every node is on the newest list and has given up what is not its own, the acknowledged batches are on the stream's nodes) |
| `MC_move_all` | {a, b} becomes {c, d}: every node of the stream changes | the same |
| `MC_move_back` | {a, b}, then {c, d}, then {a, b} again, nodes on all three versions at once | the same |
| `MC_move_lostdisk` | the move with one disk lost (the node returns empty, on its config's list) | `AckedDurable` |
| `Nightly_move` | 5 nodes, {a, b, c} becomes {c, d, e}, 2 batches; the nodes in the same placements ({a, b}, {d, e}) taken as alike (`SYMMETRY Alike`) | `AckedDurable`, `Settled`: 208,980,916 distinct states, 28 min on one core, 7.5 GB |
| `MC_move_novouch` | a node gives the stream up as soon as it is not its own | expects `AckedDurable` to fail: the two leaving nodes held the only copies |
| `MC_move_retire` | {a, b} becomes {c, d}, and a node that says it settled under a list that leaves it out is taken away with its disk (`Retire`); rules `whole_look`, `puts_back` and `refuses_settled`: it says so only once it looked at what it holds under the list and handed that off, and each peer's copy it stored after that look too; one stored once it settled is a copy to no one | `AckedDurable`: 2,203,163 distinct states |
| `MC_move_retire_unread` | rule `whole_look` off: a look at what the node holds that did not read passes for one that found nothing | expects `AckedDurable` to fail: a settles holding a batch, and is taken away with it |
| `MC_move_write_as_admitted` | rule `puts_back` off: a node asks whether the stream is its own as it admits a copy, not once it is stored | expects `AckedDurable` to fail |
| `MC_move_retire_own` | each batch is an append in flight at one of the stream's nodes, whose own copy is asked neither: rule `list_at_ack` answers for it | `AckedDurable`: 6,851,673 distinct states |
| `MC_move_retire_begun` | rule `list_at_ack` off | expects `AckedDurable` to fail |
| `Nightly_move_retire_cut` | a node may be cut off and dropped from the list as gone, and still get the answer of a peer that settled without it | `AckedDurable`: 147,263,512 distinct states, 16 min on one core |
| `MC_move_write_settled` | the same, rule `refuses_settled` off | expects `AckedDurable` to fail |
| `MC_move_retire_two` | {a, b} becomes {b, c}, 2 batches, copies 2, crashes: a batch stored as the stream is given up with the other; rule `forgets_at_once`: the stream leaves the node's list of those it leaves in the step that gives it up, so that batch puts it back | `AckedDurable`: 1,684,236 distinct states |
| `MC_move_write_forgotten` | rule `forgets_at_once` off | expects `AckedDurable` to fail |
| `MC_move_end` | 4 nodes, {a, b, c} becomes {b, c, d}, 1 batch, copies 2, crashes; the reader's end (`EndCoversAckedMoved`: a reader asking the stream's nodes by the list some up node goes by finds every acknowledged batch in any `n - copies + 1` of the nodes that answer for themselves) and `QuiesceSettles` (once faults stop, every up node settles under the newest list), with `AckedDurable`, `Settled` | 5,412,124 distinct states |
| `MC_move_end_heard` | rule `gained_unheard` off | expects `EndCoversAckedMoved` to fail: d, new and empty, and c, not yet repaired, say they hold nothing more |
| `MC_move_end_passed_on` | rule `own_end` off | expects it to fail: d, still on the list before, passes the read to c, and c's answer counts for both |
| `MC_move_end_single_ack` | rule `joint_ack` off | expects it to fail: d acknowledges on {b, d} by the new list; a reader by the old one asks {a, b, c}, of which {a, c} hold nothing |
| `MC_move_in_flight` | `MC_move_end`'s move with no node forgotten, an append begun and acknowledged in two steps, its node taking the list between them or not; rule `list_at_ack` | `EndCoversAckedMoved`: 3,083,000 distinct states |
| `Nightly_move_in_flight` | the same, and a node down that the list drops forgotten | the same: 12,749,698 distinct states |
| `MC_move_in_flight_as_begun` | rule `list_at_ack` off | expects it to fail: a acknowledges on {a, b} by the list the append began with, once c and d settled holding nothing |
| `MC_move_fanout` | 4 nodes, {a, b} becomes {c, d}: no copy shared; 1 batch, copies 2, crashes, no node forgotten (forgetting both leaving nodes is losing what only they hold); rule `joint_fanout` | `AcksDuringMove` (with every node up and on the newest list and none settled under it, a batch not yet acknowledged can be, with no settle first), `EndCoversAckedMoved`, `AckedDurable`, `Settled`: 321,643 distinct states |
| `Nightly_move_fanout` | `MC_move_fanout` with 2 batches, the alike nodes ({a, b}, {c, d}) taken as alike (`SYMMETRY Alike`) | the same: 112,058,544 distinct states, 31 min |
| `MC_move_fanout_newest_only` | rule `joint_fanout` off (a node takes a batch by its newest list only: the code before it) | expects `AcksDuringMove` to fail: a and b take no batch, and `joint_ack`'s count by {a, b} waits for the settle |
| `MC_move_fanout_norecompare` | `joint_fanout` with `recompare` off | expects `AckedDurable` to fail: a leaving node gives up, on its earlier vouches, a batch fanned out to it after them |
| `MC_move_end_settle_early` | rule `settle_waits` off | expects it to fail: d settles while a, b, c go by the old list, then acknowledges by the new one alone |
| `MC_move_end_one_version` | {a, b, c}, then two lists the operator gave one version, {a, b, c} and {b, c, d}; rule `by_rank` off (a settle compares the lists by that version, not by their `rank`: `Said::as_new_as`) | expects `EndCoversAckedMoved` to fail |
| `MC_move_end_one_version_ranked` (nightly) | the same lists, rule `by_rank` on | `EndCoversAckedMoved`: 38,036,220 distinct states |
| `MC_move_end_forget_any` | rule `forget_dropped` off (any node down is forgotten) | expects it to fail: a node still on a list is forgotten, and a settle no longer waits for it |
| `MC_move_end_no_look` | rule `restart_looks` off | expects it to fail: a node forgotten when the list dropped it comes back on its old list and answers by it |
| `MC_move_end_cut` | partitions (a node cut off is up and answers readers on its side, heard by no other node), and forgetting | expects `EndCoversAckedMoved` to fail: the partition case below |
| `Nightly_move_end_cut_unforgotten` | partitions, no node forgotten | holds: 13,719,776 distinct states, 133 s |
| `MC_move_join` | d joins with a config list naming it, then the list moves the stream to {b, c, d} (rule `config_agree`) | holds: 5,071,316 distinct states |
| `MC_move_join_unagreed` | rule `config_agree` off | expects `EndCoversAckedMoved` to fail: d, on its config's list, answers a reader of that list holding nothing (the known limit of an earlier change) |
| `MC_move_join_three` | copies 3: a reader needs one "nothing more", and d with b and c down hears no node of its list | holds: 1,010,814 distinct states |
| `MC_move_join_three_alone` | rule `config_majority` off | expects it to fail: d hears none of its list, so none goes by another, and answers alone |
| `MC_move_join_two` | 5 nodes, {a, b, c}; d and e join with the config list {c, d, e}, then the list moves the stream there; c never crashes; no node forgotten (the list drops a and b, which may hold the only copies) | holds: 10,255,560 distinct states, 160 s |
| `MC_move_join_two_agreed` | rule `config_disagree` off | expects it to fail: d and e, a majority of their list, agree with each other and answer though c goes by another list |
| `MC_move_join_two_down` | `MC_move_join_two` with c down | expects it to fail: the known limit below |
| `MC_move_join_config_settled` | rule `config_unsettled` off | expects it to fail: d went by its config's list, which names it, and counts holding nothing |
| `MC_move_notown` | a node vouches for a stream that is not its own by its own version | expects it to fail: {a, b} leave under version 1 on the word of {c, d}, which are on version 2 and leave on the word of {a, b} |
| `MC_conflict_unmoved` | 4 nodes, {a, b, c} placed, copies 2, the two batches two variants of one identity (`no_conflicting_acks`: a node refuses one while it holds the other, and vouches by identity) | `NoConflictingAcks` (both are never acknowledged while no disk is lost) |
| `MC_move_conflict` | the same while {a, b, c} becomes {b, c, d} | expects `NoConflictingAcks` to fail: the known limit below |
| `MC_move_norecompare` | a node gives up whatever it holds once it has its vouches | expects it to fail: a batch whose write was in flight when the node left the stream, durable and confirmed after the vouches |
| `MC_move_noquiesce` | a node gives the stream up with a write of it in flight | expects it to fail: the write completes into a stream that is gone, and is confirmed |

`own_copy` off (`MC_any_move*`):
[EarlyAck](#an-acknowledgement-ahead-of-the-accepting-nodes-write-earlyack-cratesmodelssrcearly_ackrs).

What the model settled before any code: a vouch needs no version in it. The first rule tried
was "only a node on the leaving node's version vouches"; the rule the code has is weaker and
enough: only a node that holds the stream by its own version does, whatever that version is
(`MC_move_back` holds with it, `MC_move_notown` is what it prevents). And the two checks at
the release are separate: one for what was taken since the vouches, one for what is still
being written.

The end of a stream through nodes that pass a question on (`End` (`crates/models/src/mesh_b.rs`), which extends
the model with a client that was given some of the addresses): a node that is not one of the
stream's answers with the end of one that is, so two addresses' answers can be one node's.

| Config | Bounds | Checks |
|---|---|---|
| `MC_end_its_nodes` | 5 nodes, 3 placed, copies 2, a client given one of them and the other two nodes; it asks where the stream is (`MeshClient::nodes_of`) | `EndCoversAcked`: the ends of two of the stream's nodes hold every acknowledged batch |
| `MC_end_passed_on` | the client merges the ends of two of the addresses it was given | expects it to fail: both pass the question to the node of the stream that lacks a batch acknowledged on the other two. Found by reading `Client::end`, then by `props_nodes` in `crates/cluster/tests/sdk.rs`; the config keeps it |

What the list says of how it places streams (`proto::Rules`), and a node refusing a list of
a scheme it does not know, change no rule of the model: `Placed(v)` is any set per version,
and a node that refuses a list is a node that has not learned it (`Learn` is never forced).
A node that keeps its place in its peers' logs after a list that can have given it nothing
(`gains_none`) cannot be seen in the model either: it has no cursors (a batch reaches a node
from any peer that holds it, in one step). `node::props_lists` checks the judgement against
the placement, and `props_move` runs the code against `AckedDurable` and `Settled`.

Not in the model:
- which nodes are a stream's (`placement::props`), and that every node computes the same
  ones: nodes that go by their configs and differ refuse each other's batches (no copy is
  misplaced, by the rule above), and their appends are not acknowledged; nodes that go by
  one list place alike, because the list says how (`props_move`);
- passing a request on (`Node::forward`, `Node::relay_feed`): it stores nothing on the node
  that passes, and the node that answers is one of the stream's (`props_placement`);
- how a list reaches a node, and which of two lists with one version wins (`rank`: a test
  of `props_move`); the model's versions are totally ordered and issued by one operator;
A reader across a move (the Jepsen suite's `dedup`: a consumer caught up without a batch
acknowledged before the move, which the nodes the stream left still held). A consumer is caught
up when `n - copies + 1` of the stream's nodes say they hold nothing more; while a stream moves,
a node new to it, one passing the read on, one on the list before and one restarted can each
say so holding less. The rules, each a switch with a config that fails without it, and where
each is in the code:
- `gained_unheard`: a node new to the stream since it last settled (`Node::gained`, an earlier change's
  `since` record) answers an empty `ReadCursor` with an error, which the SDKs take for "not
  caught up" (`Ext::unsettled`); `config_unsettled`: a config list the node never settled under
  places nothing (`Listed::version` 0, in the placement's record).
- `own_end`: a read passed on (`Node::serve`'s pass-on) answered with no batch is an error.
- `joint_ack`: a node acknowledges at `copies` of the stream's nodes by its list and by each list
  since it last settled (`Node::joint`, both counts of `append_timed`). Where the old and new
  nodes of a stream share fewer than `copies`, an append waits (Unknown, sent again) till the
  node settles, unless `joint_fanout` gets the batch onto the old nodes too.
- `list_at_ack`: an append is acknowledged at `copies` of the stream's nodes by the lists its node
  went by as it began and by those it goes by as it acknowledges (`Node::by_lists_now`); one a list
  taken meanwhile leaves short is Unknown, and the client's retry is sent by that list. At the code,
  against a reference that counts by each list
  (`an_append_in_flight_as_its_node_takes_a_list_counts_by_that_list_too`; two lists taken in one
  append there, one in the model).
- `joint_fanout`: an append goes to the stream's nodes by the node's list and by each list since
  it last settled (`Node::fan_also`), and a node takes a peer's batch of a stream that is its own
  by any of those lists (`Node::takes`, `replicate`'s Confine). A node the stream leaves takes
  the batches of what it hands off, so `joint_ack`'s count by the old list is met at once and an
  append during a move is acknowledged with no wait for a settle. The old nodes' copies count
  toward `joint_ack` only, not toward `copies` by the node's list (`append_timed`'s `current`).
  At the code the one fan-out (`Fanout`) is held to a reference after every step
  (`model_fanout::the_fanout_agrees_with_reference_model`, `crates/cluster/src/node/replicate.rs`):
  0 to 31 peers, six domains, up to two joint lists with their `need` (`joint_met`), and Ok
  replies whose confirms must earn no copy. A receiver sends nothing on: a replicate never fans out further. What bounds the fan-out: the
  stream's nodes by the lists since a node settled, at most the cluster's nodes; `place` gives
  no new list while two nodes have not settled, so with one node down they are a stream's last
  two lists. What a leaving node takes after its vouches it does not give up for them
  (`recompare`), and a stream it takes after it handed the stream off it hands off again
  (`replicate` puts it back in `leaving`).
- `settle_waits`: a node settles (`Node::record_handed_off`) once every node of its list, and
  every node only an earlier list since names, goes by its list or a newer one
  (`Node::peers_go_by`; `leader0_settle_waits_for{node}`); `forget_dropped`: one the newest list
  drops that does not answer is forgotten, one that answers is asked as any.
- `config_agree`: a node on its config's list (placement version 0) says nothing more till the
  nodes of that list it heard at its last ask go by the same list, none by another
  (`config_disagree`), and a majority of the list, itself among them, does (`config_majority`)
  (`Node::config_agrees`, which `Ext::unsettled` checks; a read with nothing more asks its peers
  again while it does not agree, `Node::look`, and stops at the first answer that agrees). A
  joiner's config list names other nodes than the old nodes' own, so it hears them on another
  list, or hears no majority of its own. It gates reads only: what a node acknowledges is
  `joint_ack`'s. The lists are compared by their nodes' ids, domains and rules
  (`list_key`): a node's config names itself with no address. A node on a config list of more
  than one node that hears none of them says so once in its log (a `WARN` line, "hears none of
  the others").
  Once it agreed it stays agreed till it restarts (`Node::agreed`, the model's `agreed`, its
  `Agree` step; a crash forgets it): a joiner never hears a majority of its list go by it, so a
  node that did is one of the cluster's, and answers by its list with that list's nodes down,
  as it did before an earlier change. A cluster never given a list (`place`), version 0 throughout, serves a
  reader caught up with a node down (mesh.feature, "A two-node cluster that was never given a
  list ..."). A restarted node hears more than half of its list first anyway (`restart_looks`). A read while the
  node does not agree asks its peers again at most once a down mark's time (250 ms,
  `Node::look`), and the refusal names the cause: "goes by its config's list of nodes and has
  not heard a majority of that list go by it".
- `restart_looks`: a node restarted with what it held acknowledges nothing and says nothing more
  till it heard more than half of its list's nodes, itself among them, and goes by the newest of
  theirs (`Node::look`, `heard_half`, `leader0_looked`). At this model's bound, a stream's list of
  three, that is one peer; none fails. A list of four needs two (`MC_move_look`, `_look_one`,
  below), and it is the list the node goes by after that counts (`_look_before`). A node that starts empty, with no list adopted, has looked only if its
  config names no peers: one that does asks them too, before its first acknowledgement
  (OwnedWriter's `MC_owned_writer_class_wiped`; `_class_wiped_fresh`, with an empty node taken
  as looked, fails `ExclusiveMode`).

Liveness, checked as `QuiesceSettles` in every state rather than under fairness: once faults
stop, every up node settles. It assumes every node is eventually up or forgotten: a node only
temporarily down during a move holds every settle up till it returns (reads say "behind", and
writes to a stream whose old and new nodes share fewer than `copies` wait).

Not verified:
- that a node hands off again a stream a fanned-out batch gave it after its hand-off: the
  model's `Release` is whenever the node holds what is not its own, and the code's hand-off goes
  by its `leaving` set; `props_move::streams_keep_their_copies_while_the_list_of_nodes_changes`
  found the gap (a node settled still holding a stream the newest list did not place on it) and
  checks it;
- what the code knows of its peers' lists: `config_agrees` goes by the list each peer named at
  this node's last ask (a repair pass, a look, a read's re-ask), and the model by each peer's
  list now. A peer that took another list since this node last asked is seen at the next ask;
  till then the node may agree by a list the peer has left. That is the window every list
  change has (a node learns a newer list at its next ask, the Placement model's `Learn`), and
  reaches only the known limit below: an old node a joiner hears takes no new list but by an
  operator's `place`, which moves the joiner off version 0 too;
- joiners that are a majority of their config list and hear only each other
  (`MC_move_join_two_down`, a known limit): d and e join with {c, d, e} while c, the one old
  node it names, is down. A fresh node on a config list is one of a new cluster as well, so they
  cannot tell they are joiners, and answer by their list holding nothing. The operator's flow
  keeps it out of reach: a node added to a cluster names the cluster's current nodes in its
  config (the design notes), so the old nodes are a majority of its list. A read
  that carries the list its reader goes by (a rank of version and list) closes it at the cost of
  a wire change, peer protocol 11: the branch `claude/read-list-version` keeps that work and its
  model rule (`read_version`), the path if a case ever needs it. Partitions with two joiners (5
  nodes, cuts) did not finish in 15 GB and are not checked;
- partitions, one case: a node dropped by the newest list and forgotten while it was down comes
  back, looks before its peers took the newest list, and is then cut off on its old list,
  answering readers on its side by it (`MC_move_end_cut`, which keeps the counterexample). With
  no node forgotten, partitions keep the end (`Nightly_move_end_cut_unforgotten`, a node cut off
  is up and answers readers on its side, heard by no other node: 13,719,776 states): a node cut
  off holds every settle up, so `joint_ack` keeps every acknowledgement on the old list's nodes
  too;
- a look of a list of more than three nodes, in `Placement` (`GroupMove` has it, `MC_move_look`);
- what a hand-off sends (the model's vouch is "holds everything the node holds"; the code
  asks by batch identity and hands over what is lacking: `props_move`);
- Not verified, a known limit (`MC_move_conflict`, `NoConflictingAcks`; found by the Jepsen
  suite's `dedup` under a membership nemesis, run 48494078260): an identity reused with other
  bytes racing a move, before the new node is repaired. The new node is empty, like a node that
  lost its disk: the original is acknowledged on {a, b}, the other bytes on {c, d} (d new, c not
  yet repaired), and the two ack sets share no node. The hand-off vouches by identity, so d's
  copy of the other bytes lets a give the original up, and `yield_to_majority`'s head count
 can make b give it up too. A retry is the same bytes and is deduplicated across a move;
  it takes a writer that reuses an identity, as `NoConflictingAcks` above says. Closing it needs
  a stream's new node to take no append and count toward no ack until it holds what the leaving
  nodes hold, and a vouch that compares bytes;
- a delete or retention during a move (the store's `release` refuses a stream that changed:
  `store::model_release`), and what a node keeps outside its log (dedup ids are forgotten,
  a compacted stream's snapshot values are not moved: docs/ARCHITECTURE.md, Limits).

## A node replaced with no operator: `Replace` (`crates/models/src/mesh_b.rs`)

`Node::replace`, `replacement`, `Command::Replace` (`State::apply`), `Node::adopt_list`,
`Node::hand_off`. Modelled before the code. One stream on the `Copies`
lowest-numbered nodes of a list; an append acknowledged at `Ack` of them; repair and hand-off
as `Placement` has them (a node takes a batch from any node that is up if the stream is
its own by its list; it gives the stream up once the stream's nodes by its list, each by its
own, hold what it holds). A node decides in two steps, as the code does: it looks (from what
it last heard of the others) and later commits through the control plane's log. Any node may
decide, which is more than Raft allows: the log, not leadership, orders two decisions. The
faults: a node dies with its disk, goes down and comes back with it, or is cut off from the
deciders while up; one at a time, a death or a stop only while the cluster is `Calm` (every
node of the newest list up and settled under it, every acknowledged batch on each of the
stream's nodes, no cut, no decision in flight). With `die_any`, a death also while nodes are
still settling under a list (a node killed during a hand-off or a repair), as long as no node of
the newest list is down: one at a time still.

| Config | Bounds | Checks |
|---|---|---|
| `MC_replace` | 4 nodes, copies 3, acks at 2, 1 batch, a death, a stop and a cut-off | `AckedKept` (an acknowledged batch is on a disk that is not lost), `FloorKept` (no list of fewer than `Copies`), `OneAtATime` (no node of a list sees two leave at once), `NoReAdd`, `VersionUp`: 1,161,297 distinct states, 2 s |
| `MC_replace_twice` | 5 nodes, two deaths in turn, a cut-off | the same: 6,565,035 distinct states |
| `MC_replace_heals` | 4 nodes, a death, under weak fairness of the deciders, the pull, repair and hand-off | `Heals` (`<>[]Calm`: the stream back on three nodes that hold every acknowledged batch, with no operator; the exit criterion of M4): 6,684 distinct states, under 1 s |
| `Nightly_replace` | `MC_replace` with 2 batches | the same invariants: 22,622,805 distinct states, 83 s |
| `Nightly_replace_heals` | 5 nodes, a stop past the grace then a death | `Heals`: 952,272 distinct states, 3 s |
| `MC_replace_nofloor` | Floor off, 3 nodes | expects `FloorKept` to fail: the dead node of three is taken out |
| `MC_replace_nofloor_lost` | Floor off, 3 nodes, three deaths | expects `AckedKept` to fail: each death is healed down to one node, which dies with the only copy |
| `MC_replace_noone` | One off, 5 nodes | expects `OneAtATime` to fail: a dead node and one cut off leave together |
| `MC_replace_nosettle` | Settle off, 5 nodes | expects `OneAtATime` to fail: a second node is taken out before a node that missed the first list learns it, and it sees two leave |
| `MC_replace_nocommit` | Commit off (a decision is published whatever was committed) | expects `VersionUp` to fail: two deciders each give a list of one version without another node, and a node goes from one to the other |
| `MC_replace_dies_unsettled` | Waits off, 4 nodes, copies 2, a stop taken out, then a death before the others settled (`die_any`), under weak fairness | expects `Heals` to fail: the nodes left wait for the dead one to settle, the decider waits for them to settle, and nothing moves (the scenario "A node switched off is replaced" raced into it) |
| `MC_replace_heals_unsettled` | the same with Waits on | `Heals`: 357,358 distinct states, 0.4 s |
| `MC_replace_unsettled` | Waits on, 4 nodes, copies 2, acks at 2, a death at any time, a stop and a cut-off | `AckedKept`, `FloorKept`, `OneAtATime`, `NoReAdd`, `VersionUp`, `SettledHandedOff` (a node that settled holds nothing its list takes from it), `GivenSettled` (a list is given only once each node that stays has settled under the one before, or waits only for the node gone): 12,090,090 distinct states, 25 s. The node dropped while the others waited for it (its log not yet followed, a hand-off to it not done) takes no acknowledged batch with it: one of `Ack` of them still holds it |
| `MC_replace_clears_after` | ClearsFirst off (a node clears its settled flag after it takes a list, not before: `Node::adopt_list`), the bounds of `MC_replace_unsettled` | expects `GivenSettled` to fail |
| `MC_replace_waits_kept` | WaitsAnew off (a node that takes a list says it waits for whom it waited under the one before, till a pass under this one: `Node::adopt_list`, `Node::waited`), and the operator may give the newest list again; the bounds of `MC_replace_unsettled` | expects `GivenSettled` to fail |
| `MC_replace_given_again` | the same with WaitsAnew on and no cut-off | the invariants of `MC_replace_unsettled`: 1,409,342 distinct states |
| `MC_replace_unlooked` | Looks off (a node settles with streams in hand that its list takes from it), the bounds of `MC_replace_unsettled` | expects `SettledHandedOff` to fail |

What the model settled before the code:
- **Why a decision carries the version it was made from.** Look and Publish are two steps
  because the code's are: numbering a decision above the newest committed version alone would
  let a decider that looked before another's decision publish after it, and put back the node
  the other took out. So the log refuses a list made from one older than the last it took
  (`Commit`, `State::apply`); with no commit at all, `MC_replace_nocommit` fails.
- **"Calm" needs the copies, not only the flags.** A node's `handed_off` is set once per list:
  a batch acknowledged on two nodes after it is on two until repair copies it, and two deaths
  in that window lose it (`MC_replace_twice` found it with the first `Calm`). That is the
  window of acks at 2 of 3, not the controller's; the fault model waits for repair.
- **A node settles once it looked at what it holds (rule `looks`).** The model's Settled reads what a node
  holds as it settles; the code looks once a list, in the first hand-off pass after the node took it, and
  `Node::record_handed_off` records no settle before that look
  (`a_node_settles_only_once_it_looked_at_what_it_holds`).
- **What a node says it waits for is of its last passes (rule `waits_anew`).** The model reads the state as
  the leader looks; the code says whom its last repair and hand-off pass under this list waited for, and
  itself before them (a list just taken, a start). A batch written since that pass is in neither.
- **Settle is "settled, or waits only for the node gone" (rule `waits`).** A node settles once
  it followed every peer and handed off to each, so one killed before its peers settled
  holds them unsettled until it is replaced, and Settle held its replacement until they
  settled: `MC_replace_dies_unsettled`, found by the acceptance scenario after the read rules
  (`settle_waits`) made the window wider. Each node's Placement answer says which nodes it
  waits for (`waits`: the peers its last repair pass, hand-off or `peers_go_by` did not hear,
  itself for anything else, `Node::waits`); `replacement` counts a node, and `Node::replace`
  the leader itself, as settled when it waits only for the node gone (`settles`).
  `model_replace` gives its nodes the peers down as what they wait for.
- **A cut-off past the grace is a fault.** With a death after it, a cluster of four ends at
  three nodes with one dead, which Floor rightly does not cut (`MC_replace_heals` found it with
  a cut-off allowed); ARCHITECTURE's Limits say so.

At the code: `node::model_replace` runs `replacement` and `control::State` on a simulated
cluster of 4 to 6 nodes that stop, start, pass their lists in repair and settle in any order,
any node deciding as if it led and its command applied to one log; after every step each change
of a list keeps `VersionUp`, `NoReAdd`, `OneAtATime` and `FloorKept`, `replacement` agrees with
the Replace model's Look written as the spec has it, a node taken out had not answered for the grace,
and a command is refused exactly when Commit says. `tenants::model` checks `Replace` against a
reference of the commands applied, through snapshots. `props_control` in the tenant suite's
`tests/control.rs` runs `Node::replace` itself: four nodes in process, one switched off, the leader's list of
three, and the stream back on them. `features/replace.feature` runs real
nodes: a node of four killed, its stream back on three and readable from each, the node back
out of the list and holding nothing; a node of three killed and not replaced.

Not in the model:
- time: the grace is the leader's judgement of "gone", and any node not up or cut off may be
  judged so. So the model could not see what a review found in the first code: the answers
  were stamped by the repair pass one peer at a time, and a long fetch from one peer made it
  look gone while it answered. The probes are now their own loop, all peers at once, and a
  peer is gone only after three missed in a row (`Node::probe`); the unit test
  `a_peer_that_answers_is_not_gone_however_long_its_repair_turn` failed first, and
  `model_replace` now passes repair passes that take time per peer and checks that a node
  never stopped is never replaced;
- an operator's `place` racing a `Command::Replace` (the model's lists are the deciders' only): with
  `place_through_log` it goes through the same log, which is `ListLog`'s two givers (below); without, the
  two can be different lists of one version, settled by rank, and ARCHITECTURE's Limits tell an operator
  not to run `place` while `replace_after_ms` is set;
- Raft itself (`consensus` and its own tests), and several streams (each stream is placed
  alone; the rules are about the list).

## Placement groups: `GroupPlace`, `GroupMove`, `GroupReplace`, `LeaderProbe` (`crates/models/src/groups.rs`)

Modelled before the code: no node has groups yet. Nodes are laid out in groups and a stream is on
nodes of one of them, chosen from the groups' ids and weights alone. A node then shares streams
with its group and not with the whole cluster, and the models say which waits may shrink with it.

**`GroupPlace`**: every layout of 6 nodes, in 3 failure domains, into two groups, every pair of
nodes a hash could choose in a group, then a domain lost. **`GroupMove`**: one stream, one batch, 5
nodes and up to 4 lists, each given only once every node of the one before but one has settled
(`leader0-node place`'s gate; in `MC_move_look` the controller's, which takes out one node, down as it does); nodes crash, learn of a list in their own time and may skip one, and
one that starts hears others before it answers. A list that takes out every holder of an
acknowledged batch, all of them down, is not explored: they may be down for good.
**`GroupReplace`**: two groups, a stream in each, any node deciding and committing later through the
control plane's log; a node dies while its own group is calm, whatever the other is at. **`LeaderProbe`**: two nodes that lead in turn, a peer that answers or not.

| Config | Bounds | Checks |
|---|---|---|
| `MC_group_place` | every layout whose groups span as many domains as a stream has copies | `Placed` (a stream has all its copies), `DomainLossKeeps` (a domain lost takes no stream's every copy): 522,360 distinct states |
| `MC_group_place_narrow` | `spans` off: a group of one domain | expects `Placed` to fail |
| `MC_group_place_one_domain` | `per_domain` off | expects `DomainLossKeeps` to fail |
| `MC_group_move_within` | a node taken out of a group, a node of another group apart | `EndCoversAcked`, `AckedDurable`, `SettlesApart` (the group settles with that node down for good): 36,531 distinct states |
| `MC_group_move_added` | a group added, a third group beside | `EndCoversAcked`, `AckedDurable`: 257,823 distinct states |
| `MC_group_move_back` | a group's weight raised and put back, 3 lists | the same: 248,103 distinct states |
| `MC_group_move_raised` | a class's copies raised from 2 to 3 | the same: 24,219 distinct states |
| `MC_group_move_readd` | a node taken out by one list and back by the next, 3 lists | the same: 26,577 distinct states |
| `MC_group_move_regroup` | a node of another group comes to the stream's, 3 lists | the same: 406,161 distinct states |
| `MC_group_move_halved` | two of a group of four taken out by one list | the same: 53,856 distinct states |
| `MC_group_move_all_wait` | `scoped` off, as built | expects `SettlesApart` to fail: a node of another group holds the settle up |
| `MC_group_move_newest_scope` | `since_too` off: the scope by the newest list alone | expects `EndCoversAcked` to fail: the node the list took out still answers readers |
| `MC_group_move_unlinked` | `linked` off: the scope without the group the stream came from | expects `EndCoversAcked` to fail |
| `MC_group_move_raised_scoped` | `rules_all` off: a change of copies settled by group | expects `EndCoversAcked` to fail: a node of another group tells a reader the old number of copies |
| `MC_group_move_forced` | `gate` off: a list given while nodes have not settled (`place --force`) | expects `EndCoversAcked` to fail (below) |
| `MC_move_look` | as built, every node of its lists waited for and no groups: the controller takes out one node, then another | `EndCoversAcked`, `AckedDurable`, `LooksAgain`: 346,743 distinct states |
| `MC_move_look_one` | `look_half` off: a node that starts hears one peer | expects `EndCoversAcked` to fail: that peer may be as far behind as the node |
| `MC_move_look_grown` | the same, with a node added first, 4 lists | the same: 3,391,695 distinct states |
| `MC_move_look_before` | `look_taken` off: the nodes heard are more than half of the list the node had, not of the one it took from them | expects `EndCoversAcked` to fail: the list it took is longer, and the peer it heard is behind the others on it |
| `MC_group_move_look_any` | `look_group` and `look_half` off: a node that starts hears any one peer | expects `EndCoversAcked` to fail (below) |
| `MC_group_move_look_alone` | `look_alone` off: a node alone in its group hears no other | expects `LooksAgain` (while every node is up, one that started can look) to fail |
| `MC_group_replace` | groups of 3 and 3, copies 2, two deaths, at one time or in turn, a cut-off | `AckedKept`, `FloorKept` (each group keeps as many nodes as a stream has copies), `OneOfGroup` (no node sees two of its own group leave in a step): 10,063,588 distinct states |
| `MC_group_replace_twice` | groups of 4 and 2 | the same: 4,931,144 distinct states |
| `MC_group_replace_heals` | 3 and 3, a death in each group, under weak fairness | `Heals`: 256,460 distinct states |
| `MC_group_replace_one_cluster` | `one_cluster` on, as built: one node gone in the cluster | expects `Heals` to fail: two groups with a dead node each wait for each other |
| `MC_group_replace_one_cluster_once` | the same with one death | `Heals`: 15,695 distinct states |
| `MC_group_replace_waits_for_all` | `waits` off: a node that waits only for the one gone has not settled | expects `Heals` to fail |
| `MC_group_replace_deciders` | 3 and 3, two deaths, two nodes deciding at one time | the invariants of `MC_group_replace`, and `NoReAdd` (no list has a node back that the one before left out): 868,157 distinct states |
| `MC_group_replace_stale_commit` | the same, the log taking a list made from an older one | expects `NoReAdd` to fail |
| `MC_group_replace_noone`, `_nosettle` | One off (and Settle), Settle off | expect `OneOfGroup` to fail |
| `MC_group_replace_floor_cluster` | Floor counted over the cluster | expects `FloorKept` to fail: a group is cut below a stream's copies |
| `MC_leader_probe` | the leader alone probes and starts afresh when it is elected | `NotEarly` (no peer is gone sooner than the grace): 186 distinct states |
| `MC_leader_probe_every` | every node probes, as built | `NotEarly`: 12 distinct states |
| `MC_leader_probe_stale` | the leader alone probes and keeps what it heard when it led before | expects `NotEarly` to fail |
| `Nightly_group_replace` | `MC_group_replace` with two cut-offs | the same invariants (the nightly job's): 115,759,325 distinct states |

What the models settled before the code:
- **A list waits for the one before to settle, on every node but one, groups or not.** A node that
  comes from another group knows nothing of the lists its new group has not settled under, and its
  own settle does not wait for the nodes on them. That is `place`'s gate as long as every
  node answers it; `--force` goes without it. The controller's gate is another, checked for a
  replacement (`GroupReplace`) and not with a settle by group.
- **A node that starts must hear its own group.** Nothing waited for a node of another group, so it
  may still go by the old list. In the models it hears one of its group that has looked, or more
  than half of its group, and it counts every list up to the one it goes to; both are the design's,
  with no config that leaves them out. A list that takes out half of a group or more, all of it
  down, is past this.
- **Only a change of who is in the groups, or of their weights, is settled by group.** Any other
  change of the list's rules has every node wait for every node, as today. Of those, copies raised
  from two to three, with no node added or taken out, is what is checked (`_raised`).
- **A leader that alone probes starts counting when it is elected.** What it heard the last time it
  led is as old as that.

Not in the models: owned streams (their nodes' own majorities, `OwnedSettle` and `OwnedConfig`, are to be
checked against the scope when it is built), the nodes' own streams (`__positions`, `__floors`),
which are on every node whatever its group, a node cut off from some peers and not others, how a
node learns of the lists it skipped (`Learn` gives it them all), and a settle that asks its peers one after another
(`Settle` is one step, as `Placement`'s).

## Streams moved several at once, and a node rebuilt from all its peers: `Rebalance`, `Rebuild` (`crates/models/src/rebalance.rs`)

Modelled before the code: a node hands off one stream at a time (`Node::hand_off`), and follows one
peer after another, one log a request (`Node::follow_peers`, `Node::fetch_missing`).

**`Rebalance`**: a list takes three streams from a node, each to another node, at most two at a
time; a newer list gives one back; each node learns a list in its own time; a client writes
meanwhile, two hand-offs fail, and the node crashes once, what it gave up since its checkpoint back
on it. **`Rebuild`**: an empty node and two peers with the same two logs of up to two batches, each
peer holding them as far as it does; one request a peer under way, a batch an answer, in any
order; a peer dies for good, a peer restarts without its unsynced tail (write caching), the node
crashes, each once (one that loses its positions as well adds no state).

| Config | Checks |
|---|---|
| `MC_rebalance` | `StreamKept` (a batch the node took is on it or on the node that takes the stream), `WithinBudget`, `SettledHandedOff` (a node that settled holds nothing of a stream not its own), `Moves` (`<>[]` settled under the newest list): 1,472,338 distinct states |
| `MC_rebalance_any_list` | `under_list` off: a stream is given up under a newer list than its hand-off began under. Expects `StreamKept` to fail: the list gave the stream back, and each node gives it up for the other's copy |
| `MC_rebalance_not_as_found` | `as_found` off. Expects `StreamKept` to fail: a batch taken during the hand-off was vouched for by no one |
| `MC_rebalance_vouches_early` | `own_list` off: a node vouches for a stream its own list does not give it yet. Expects `StreamKept` to fail: it gives the stream up by that list, and the other node does for its vouch |
| `MC_rebalance_unbudgeted` | `budgeted` off. Expects `WithinBudget` to fail |
| `MC_rebalance_room_kept` | `returns` off: a hand-off that fails keeps its room. Expects `Moves` to fail: two failures use the budget up |
| `MC_rebalance_settles_early` | `all_gone` off: the node settles without a look at what it still holds. Expects `SettledHandedOff` to fail |
| `MC_rebalance_uncheckpointed` | `checkpointed` off: the node settles before a checkpoint covers what it gave up. Expects `SettledHandedOff` to fail: a crash brings the streams back on a node that no longer looks for them |
| `MC_rebuild` | `FollowedHeld` (every batch a peer named to a node that followed it is on that node's disk), `Rebuilt` (`<>[]` every peer that is up is followed): 799,243 distinct states |
| `MC_rebuild_by_answer` | `by_held` off: a peer is followed once a part of each log it named was answered. Expects `FollowedHeld` to fail: the part was not the whole |
| `MC_rebuild_hole` | `no_hole` off: once the last batch of each log is held. Expects `FollowedHeld` to fail: the last part came first |
| `MC_rebuild_before_disk` | `durable_first` off. Expects `FollowedHeld` to fail: the position covers a batch that is not on disk, which a crash then loses |
| `MC_rebuild_one_source` | `reassign` off: a batch is fetched from one peer alone. Expects `Rebuilt` to fail: that peer died |
| `MC_rebuild_claim_kept` | `released` off: the request to a peer that died keeps its claim. Expects `Rebuilt` to fail: the batch is asked of no other peer |
| `MC_rebuild_same_incarnation` | `reincarnated` off: what a peer named before it restarted still counts. Expects `Rebuilt` to fail: the node waits for a batch that peer lost and no other has |

With both rules on, `Follow` checks what `FollowedHeld` says, so `MC_rebuild` alone proves that the
rebuild ends under these faults; what each part of that check is for is what the configs without
it show.

Not in the models: the budget's bytes a second (a room of so many streams stands for it); the
hand-off's vouches one peer at a time, and a settle that waits for the other nodes (`Placement`);
owned streams' copies (`OwnedLists`); a list adopted while a peer's logs are fetched
(`save_cursor` refuses the position: `RepairSkip` has it for one peer, and the code keeps it for each);
and a batch that a peer named and no longer has for good (retention, a conflict settled another way):
the code must count it as followed, as `fetch_missing` does.

## The cleaner's copy and a batch forgotten meanwhile: `Cleaner` (`crates/models/src/store.rs`)

`Node::copy_forward` checks a batch is retained (`Store::retains`), awaits its copy's write, then
tells the store (`Store::moved`). One batch, its old record and its copy; another task may forget
the batch at any step.

| Config | Checks |
|---|---|
| `MC_cleaner` | `TaskLives` (the retention task does not die), `ServedOnce`, `ForgottenIsNotServed`, `NothingHeldUp` (the store knows what is at the copy's LSN, so `contiguous` passes it) |
| `MC_cleaner_strict` | expects `TaskLives` to fail: `moved` requiring the batch to be retained still, as it did while only the retention task forgot batches |

At the code: `store::tests::a_batch_forgotten_while_its_copy_was_being_written_is_never_served_and_holds_nothing_up`.

### Across a crash, the checkpoints and the drop: `CleanerCrash` (`crates/models/src/store.rs`)

The same batch, its old record in a segment the cap drops, and its copy, now with what the disk
holds: the copy written unsynced under write caching (or synced), the deferred flush, the
drop's flush and manifest (`Log::drop_until_with`), checkpoints begun, synced and ended
(`Node::checkpoint`), a forget from another task, and a crash at any step that keeps or loses
what was unsynced, followed by `Store::replay` (the checkpoint, then the log past it). A crash
takes back a forget no checkpoint holds (the next pass forgets again); not having a batch that
was forgotten is no loss.

| Config | Checks |
|---|---|
| `MC_cleaner_crash` (write caching), `MC_cleaner_crash_synced` | `NoLoss` (a batch never forgotten is served), `ServedOnce`, `ForgottenIsNotServed` (as the node goes by: a forget a checkpoint holds survives the crash), `PointsAtNothing` (the store never points at a record the disk lacks); 1 crash, 214 and 198 states |
| `MC_cleaner_crash_drop_unflushed` (expect) | `NoLoss`: the drop's manifest before its flush loses an unsynced copy with the original |
| `MC_cleaner_crash_checkpoint_unsynced` (expect) | `PointsAtNothing`: a checkpoint that names the copy before the log synced it |
| `MC_cleaner_crash_replay_keeps_gone` (expect) | `PointsAtNothing`: a replay that keeps the checkpoint's original after its segment was dropped (`drop_segment` of the segments dropped since) |
| `MC_cleaner_crash_replay_dup_live` (expect) | `ServedOnce`: a replay that serves a copy whose original it holds (the code keeps the first, `dead`) |
| `MC_cleaner_crash_checkpoint_in_copy` (expect) | `ForgottenIsNotServed`: a checkpoint in flight between the cleaner's check and `moved` persists a forget, and the replay takes the copy it does not cover as new |

The last is a rule the code keeps without saying so: `copy_forward` runs in the retention pass,
which holds `LocalNode::pass` and checkpoints only between copy groups, and `relieve`
checkpoints only if it gets `pass`. The checkpoint before the drop (`retain_segments`) is not
needed for these invariants; it keeps a forget made before the pass's last checkpoint from
coming back after a crash. Not in the model: more than one batch and one crash, a second pass
after the restart (both are steps the model already takes once).

## A writer log's floor across a node-cap drop: `LogFloor` (`crates/models/src/store.rs`)

A log keeps the ranges of sequences it forgot (`Log::gone`, in its stream's summary from
version 6): `Store::reserve` refuses a batch in one that the log does not hold (a retry, a
peer's copy, a repair; one it holds is a duplicate), a cursor passes over them and stops at a
sequence the log never had (as at any hole), and the log's contiguous end, which repair asks
from, runs over them and not over such a hole. Below the lowest batch the log holds it forgot
all below its floor (`Inner::trim_log`, `Retire`): a gap there it never held, no peer is bound
to hold any longer than this node held what lies around it, and a cursor stopped at it would
stop for good. Ranges that touch are joined, and once all from 0 went they are kept as none
(the floor alone), so a log keeps them only for gaps above a batch it still holds. Its floor (`Log::trimmed`) is the end of the highest batch it forgot: what an
arena of events goes by (`Store::trimmed`, `Node::orphan`: an arena with a batch forgotten inside
it counts as trimmed). When the cap drops a segment the log forgets its range in it, from the
lowest batch there to the end of the highest, and the floor rises to that end: at once for a stream in RAM (`Inner::drop_segment`), when it next
wakes for one out of RAM (`Inner::reconcile`; main rose only to the oldest batch the log still
held, and took a dropped batch back). Before the drop `Store::vacate` takes what the cleaner
copied out of a log's range there, so the floor rises no further than what went: for each log
in RAM that is `unsure` (it holds batches outside the segment below its range's end there: in
another segment's range, in RAM or packed; `unsure_log`), and for each stream out of RAM that
the segment's index names and whose summary is `unsure`, woken at a hold of the lock of its
own. Any other log's range there is all that goes with the segment, as for a stream out of RAM
it does not wake (at 50,000 streams written in order, reading every log's run, an index search
each, held the runtime thread for seconds at each drop: `model_floor::vacate_reads_a_log_in_ram_only_where_it_holds_batches_outside_the_segment`
failed first, with 100 reads for 100 logs that hold nothing outside). `vacate` also narrows a log's range to the batches still in the segment (a stream out of RAM it
does not wake drops its range as absorbed: a gap never held inside it has nothing held below it
once the drop took the segment's batches, so it goes by `Retire`). A summary that does not read fails it: the pass drops nothing
(`Node::retain_segments`), and after `VACATE_TRIES` such passes in a row the cap drops all the
same, as the disk would fill (`leader0_retention_vacate_errors_total`). A damaged index or run
goes with its segment, as before copying.

The model: one log of four batches, any of them in the dropped segment, some never reached the
node; a stream with a retention of its own now or not, which may have forgotten some of the
segment's batches before (oldest first) and may hold copies an earlier pass made and never
vacated; the pass's copy, vacate and drop, an eviction at any step, the wake, and a batch
handed to the node again, refused by the ranges the log dropped or by one floor.

| Config | Checks |
|---|---|
| `MC_logfloor` | `NeverTakenAgain` (a batch the node forgot is never stored again), `FloorIsWhatWent` (the floor is no higher than the end of the highest batch the node forgot), `NeverHeldNotGone` (above the lowest batch the log holds, a sequence that never reached the node is not refused, unless it lies between two batches the drop forgot together) and `CursorNotStuck` (below every batch it holds, a sequence below something it forgot is refused: a cursor passes over it) |
| `MC_logfloor_held_apart` (expect) | `CursorNotStuck` fails with a gap never held kept apart for good (an earlier change at fb1b8b1): a node that missed batches every peer forgot since, then forgot what it held around them, stopped every cursor of the log at the gap. `store::tests::a_hole_with_nothing_held_below_it_goes_with_what_the_log_forgot` failed first, and `::the_ranges_of_a_log_with_holes_stay_bounded` (200 ranges for 200 holes) |
| `MC_logfloor_one_floor` (expect) | `NeverHeldNotGone` fails with one floor per log (main's before the ranges): a sequence never held below a batch the cap forgot is refused for good, and a cursor passes over it. `store::late_below_floor` failed first |
| `MC_logfloor_held` (expect) | `NeverTakenAgain` fails with main's rule: a dormant log's floor rose only to the oldest batch it still held. A batch of the log that landed late, in a later segment, held the floor down, and a batch above it that went with the segment was taken again |
| `MC_logfloor_vacate_ram_all` | The same checks with every log in RAM read (`RamVacate::All`, the rule before `unsure_log`): `Unsure` reads less and keeps them all |
| `MC_logfloor_vacate_ram_none` (expect) | `FloorIsWhatWent` fails with no log in RAM read (`RamVacate::None`): a log with copies out of the segment keeps its range's end, and the floor passes the copies |
| `MC_logfloor_vacate_ram_only` (expect) | `FloorIsWhatWent` fails with `vacate` of logs in RAM only: a stream out of RAM with copies out of the segment keeps its range's end, and the floor passes the copies and a sequence the log never held above all it forgot. Found by `store::model_floor` on CI (`Write(0), Write(2), Write(3), Copy, Write(4), Other, Doze, Cap`) |

How `vacate` came to this, each rule found wanting by review or by the model (configs for the
earlier ones removed): it woke the streams copied this pass (an earlier pass's copies were
missed), then those the pass asked (one whose retention went from the config was missed), then
those whose summary had any entry at the segment (every class stream woken), then with a read
error taken as nothing to do (copies hidden for good). A round read a log below its floor
instead and left `vacate` to logs in RAM; that let a cursor pass over a batch the node never
held, and an arena of events with a batch gone count as whole, and was dropped.

**Found** by `store::model_floor` (a log written in any order, a second stream in its segments,
the stream's retention, the cleaner's copies from a pass that may never reach its vacate, the
cap's pass with a summary read failing or not, streams leaving RAM, every batch handed again
through `reserve`, and a cursor read from the start after every step), each a fixed case of
`the_cases_the_model_found` (failed first):
- A batch dropped with its segment while its stream was out of RAM was taken again from a retry
  (and so from a repair) and served: the dormant rule above. The acceptance scenario "A batch
  the node cap dropped while its stream was idle is not taken again" (`storage.feature`) failed
  first; it also retries a batch held below the floor (acknowledged).
- A batch that landed after a later one of its log outlives it in the stream's retention (oldest
  first by append time), below the floor that trim raised: its byte-identical retry was refused
  as expired while it is stored. Now `reserve` answers it a duplicate.
- The dormant floor past copies and a never-held sequence (`MC_logfloor_vacate_ram_only`).
- With the ranges: a cursor took a batch as next when only a dropped range lay before it, and
  passed over a batch held inside that range (a copy, a late one logged after it). It now takes
  it only when it holds none in between, and otherwise walks the log by sequence.

At the code, the ranges: `store::late_below_floor` (a cursor reads 0..8 past the 9 the cap
forgot, and stops at a 4 never held, which a repair then brings; an arena with 9 forgotten
counts as trimmed), `store::tests::copies_stay_readable_when_the_cap_drops_their_segment_unvacated`
(the drop after `VACATE_TRIES` failed passes) and `summary::props` (version 6 round-trips,
refuses damage and ranges out of order, and is written only for a log with a range apart).
Acceptance: "A cursor reads batches that landed late below the floor" (`storage.feature`, failed
first), idle on disk and across a restart.

At the code also: `store::tests::copies_of_a_stream_out_of_ram_keep_their_place_when_their_old_segment_drops`
(the summary error, one wake, a never-held sequence taken), `node::props_cleaner::copies_*`
(an earlier pass's copies, a retention gone since) and `::a_summary_that_does_not_read_holds_the_cap_a_few_passes_and_no_more`,
`store::late_below_floor` (what stays as on main, below).

Not in the model: several logs, a floor inside a segment (it wakes every stream), restarts (the
floor is in the stream's summary with its ranges; `store::model_dormant` checks a restart).

## What a node at its cap writes again: `CopyBound` (`crates/models/src/store.rs`)

A node drops whole segments from its log's old end and copies forward what a stream with a
retention of its own still holds in them; the copies land at the head and come round again.
The model is one such stream among others with none, a cap, passes that take a segment in,
apply the stream's retention, and drop and copy as `Node::retain_segments` does, and
restarts. The rule (`Node::copy_room`, `copy_ratio`, 1 when unset): a credit to copy that
each byte taken in adds to, each byte copied takes from, that is never more than the cap, and
that a node starts with all of; what the stream holds past it is cut. A delete's rewrite
(`Rewrite`: the whole log copied in its order, as `Node::retain_segments` copies what a delete
dooms) spends none of it.

| Config | What it checks |
|---|---|
| `MC_copybound` | a stream retaining 7 of a cap of 8, through a restart: `WithinCap`, and `WritesOnceMore` (copied is at most taken, and a cap's worth for each start) |
| `MC_copybound_fits` | a stream retaining a quarter of a cap of 24, written all at once or not at all, through a restart and two rewrites: the same, and `KeepsWhatFits` (the rule cuts nothing of it) |
| `MC_copybound_rewrite_spends` | expects `KeepsWhatFits` to fail: a rewrite's copies spend the credit (`rewrite_spends`), as the code's did before `Node::rewritten_bytes`. Found by a review: after a large delete, the next passes cut a stream that fits |
| `MC_copybound_hoard` | expects `NoHoard` to fail: the credit with no cap on it (`Capped` FALSE). A node that takes in for long without copying holds credit for many times its cap. `MC_copybound` and `MC_copybound_fits` check `NoHoard` too |
| `MC_copybound_restart` | expects `KeepsWhatFits` to fail: the credit counted since the start, a segment's worth at it. The stream lies together at the old end, the node restarts, and the cap reaches the stream before the node has taken in what its copies need. Found by a review of the rule's first form, which every restart (an upgrade's, on every replica) would have hit |
| `MC_copybound_unbounded` | expects `WritesOnceMore` to fail: every retained event copied, as with no rule |
| `MC_copybound_by_pass` | expects `KeepsWhatFits` to fail: a rule by the pass (copy at most half of what the pass drops) cuts the one event a stream retains, once its copy comes round as a segment of its own. Found by the model before the rule was built |
| `MC_copybound_oldest` | expects `CopiesOnce` to fail: a stream retaining 7 of a cap of 8, 14 segments taken in, with no credit, the oldest segment dropped and everything retained copied, as `main` did without `copy_ratio` before it meant 1 when unset |

At the code: `node::props_classes::a_node_at_its_cap_copies_no_more_than_it_takes_in` (ratios
of 1, a half and unset, one past any copies, and a stream that fits), `::a_restart_costs_a_stream_that_fits_nothing_under_the_bound`
(which cuts 4 batches with a segment's credit at the start),
`::a_long_quiet_stretch_banks_no_more_credit_than_a_cap_s_worth` (which fails with the cap on
the credit removed: 3.3 MB copied in a stretch that took in 2.0), `::a_copy_ratio_is_a_number_of_zero_or_more_and_moves_the_warning`,
`::a_delete_s_rewrite_spends_none_of_the_copy_credit` (which fails with the rewrite's copies
spent: 74 KB of credit left of 128 after the rewrite),
and the scenarios "A node told to
bound its copies copies forward no more than it takes in" and "A node whose streams retain more
than its copies allow cuts them, with no copy_ratio set" (`storage.feature`).

Not in the model, and not as the model has it:
- **What is cut.** The model cuts what the stream holds in the dropped segments. The code can
  only cut a stream from its oldest batch on, and those are its earlier copies near the head:
  a stream over the budget loses more than the excess (docs/ARCHITECTURE.md). No test bounds
  how much.
- `WritesOnceMore` and `WithinCap` follow closely from how the pass is defined; what the model
  establishes is the two rules it rejects and `KeepsWhatFits` for its constants.
- Bytes (events are one size), a ratio other than 1, several streams with retentions of their
  own, the node's age limit.

## A pass that holds the store's lock a slice at a time

Every append takes the store's lock, so a pass must not hold it for a segment's worth of work.
Two things changed for that, and neither is a new protocol: each step is still one hold of the
lock, so what there is to check is the state a step leaves, not an interleaving of half-steps.

- **`Store::absorb` moves a sealed segment's batches out of RAM a slice at a time**, in LSN
  order, the lock given up between slices: `cold_end` then stands inside the segment, its
  batches below it read from the segment's index (`Inner::kept` passes over the index's
  entries at or past it), the rest from RAM. `Dormant`'s `Absorb` already moves `absorbed`
  a record at a time between any two other steps (a change, a checkpoint taken or written, an
  eviction, a crash), so a checkpoint or a restart at a point inside a segment is in the model.
  At the code: `store::model_trim` takes single slices (`AbsorbSome`) between appends, trims,
  copies, checkpoints and evictions, against its reference;
  `absorbed_segments_answer_every_query_as_ram_does` asks every query, and a restart from a
  checkpoint, after each of nine slices of a few batches; `a_batch_is_in_ram_or_in_its_
  segment_s_index_while_an_absorb_is_under_way` pins the rule itself (each batch in exactly one
  of the two, at every slice boundary of a segment); `an_append_waits_for_a_slice_of_an_absorb_
  not_for_all_of_it` (failed first: the lock was never free between the absorb's start and its
  end) that the lock is given up.
- **`Store::retained` and `Store::vacate` read a log's index run before taking the lock** and
  filter it under the lock, against the store as it is then (`Store::with_run`). A sealed
  segment's index never changes and only the pass that reads it drops the segment, so the read
  commutes with every other step; the answer is the one the old code gave had it run at the
  filter's time. `node::props_cleaner` and `store::model_trim` run both;
  `the_cleaner_reads_no_index_under_the_store_s_lock` failed first.
- **A pass writes the compacted streams' snapshots on a blocking thread** (`Node::
  write_snapshots`), not on a runtime worker: it fsyncs them every pass (`__positions` on every
  node), and a disk slow under load held the worker as long, so a node of two workers answered
  nothing for seconds. The pass still awaits the write before it frees segments: no step moves.
  `props_restart::a_retention_pass_stalled_on_its_disk_holds_no_worker` failed first (the
  snapshot's file a FIFO nobody read: the runtime stood until the test's 5 s ran out).
- **A checkpoint commits the summary database on a blocking thread** (`LocalNode::checkpoint`),
  as the snapshots are written, and so does the control plane's log (`consensus::Log::commit`:
  append, vote, truncate, purge, the log's lock not held over the fsync). Both are redb
  commits, after every pass that changed a stream and every command of the control plane;
  on a worker, a loaded disk held it for seconds (gdb stacks of loaded runs). Each awaits its
  commit as before, and the library makes one change of its log at a time, so no step moves.
  `props_restart::a_checkpoint_stalled_on_its_disk_holds_no_worker` and `consensus::model::
  a_commit_stalled_on_its_disk_holds_no_worker` failed first (a lock the commit waits for,
  `Failpoints::hold_checkpoint`, `consensus::Config::hold_commit`).
- **A control-plane snapshot is committed on a blocking thread** (`Machine::keep`), out of
  the lock every reader of the state takes, one at a time under `keeping`, which orders a built
  snapshot and an installed one. Its place is held until the snapshot is on disk *and* the one
  given out: a snapshot older than one being kept is never kept over it.
  `consensus::model::a_snapshot_stalled_on_its_disk_holds_no_worker_and_no_reader` failed first
  for the move; `consensus::props::a_snapshot_older_than_one_being_kept_is_never_kept_over_it`
  for the order (the place was let go in the write closure, before `tx.commit()`: a built
  snapshot at 10 that came while an installed one at 20 was committing went over it).
- **The cap vacates and trims on a blocking thread** (`LocalNode::vacate`, `LocalNode::trim`),
  as it absorbs: at 50,000 streams `Store::vacate` read index runs and segments for 0.3 to 0.9 s
  a pass and `Store::trim` swept the streams under the store's lock for 0.2 to 0.4 s, on the
  runtime's thread (the default runtime has one), and no request was answered meanwhile. The
  pass awaits each as before, so no step moves. `props_restart::the_cap_s_vacate_and_trim_hold_no_worker`
  failed first (the store's lock held by another thread: the runtime stood until the test's
  5 s ran out).
- **A command forwarded to the control plane's leader waits `PATIENCE` for its answer**
  (`Consensus::ask`, `Consensus::call`: `Wire::send`'s `within`), not the peers'
  `rpc_timeout_ms`: the leader answers once the command is committed, and a slow control disk
  made every command through a follower fail at the peer timeout. Raft's own messages keep it
  (`Peer::call`, `None`). `consensus::model::a_command_forwarded_waits_past_the_peer_timeout`
  (the model's `Link` has the peer timeout) and, at the nodes,
  `props_control::a_command_through_a_follower_waits_for_a_slow_commit` (the leader's commits
  held 1.5 s, `hold_control_commit`) failed first.
- **An election ends while the control disk is slow** (`NodeConfig::control_election_ms`,
  1 to 2 s by default, and `control_heartbeat_ms`, 250 ms, into `consensus::Config`): a vote
  is committed by its candidate and each voter before it counts, and with the library's 250 to
  500 ms elections a commit of 400 ms let none end.
  `consensus::model::a_leader_is_elected_while_every_commit_is_slower_than_the_election_timeout`
  (the leader stopped, the others' every commit held 400 ms) failed first: no leader in 30 s.
  `props_control_timing` checks the config's defaults, that named values are taken, and that a
  range not above the heartbeat is refused; the `@control` scenario "The control plane's timing
  is the operator's" fails over with it. Not verified: an election's time on a real slow disk
  (the model's disk is a lock), and that elections end at every disk latency below the range's
  start (one latency is checked).

- **Copy-forward groups, `Wal::sync`, and dropped-segment file cleanup stay off the write path
:** under write caching (`flush_delay_ms > 0`), `copy_limit_for` caps each copy-forward
  group to `flush_bytes` (floored at 64 KiB, bounded by `COPY_CHUNK` and segment room) so a
  copy group does not cross `2 * flush_bytes` and force a synchronous `fdatasync` under
  `log.lock()`
  (`node::props_copy_limit::a_copy_group_fits_the_flush_budget_under_write_caching_and_a_segment_always`:
  a group within twice `flush_bytes` from 32 KiB, within a segment always, `COPY_CHUNK` when every
  group fsyncs; fails with the cap off); `Job::Sync` runs `flush_res` off `log.lock()` and without raising the gate so
  appends continue while a checkpoint's fsync runs
  (`wal::props_steps::a_write_caching_wal_sync_does_not_block_appends_while_fsync_runs`, failed
  first); the LSN `Wal::sync` returns is the log's next LSN as its fsync is taken out
  (`begin_flush`), not after it, so a batch written during the fsync is not reported durable to
  `Archive::pass`'s bound (same test, failed first on the LSN after it); a failed fsync of that
  sync fences the WAL, unretried
  (`wal::props_steps::a_write_caching_sync_whose_fsync_fails_fences_the_wal`); `Log::begin_drop` makes the drop durable in the manifest and returns `DropFiles` whose
  `finish` unlinks/recycles the files and syncs the directory once off the WAL thread on a
  blocking thread (`model_drop_files::begin_drop_and_finish_recycle_remove_and_recover_without_holding_the_log`,
  failed first; a crash before `finish` leaves every file, and the reopen sweeps exactly the
  dropped ones; a removal that fails partway still syncs the directory and pools what it
  recycled, `model_drop_files::a_drop_whose_finish_fails_partway_pools_what_it_recycled`, failed
  first); `wal::model_shuttle` runs `Wal::drop_until` among the appenders, rolls, the
  sync and a reader, its `finish` on the caller, the rolls after it taking the spares it
  recycled, and checks that every acked record the drop left reads back; `retain_segments`'s
  `Store::retained` and `copy_forward`'s record reads, `retains` checks, and `Store::moved` run
  on blocking threads rather than Tokio workers (`node::props_cleaner`, `node::model_followed`).

Not verified: how long an append waits. That is a measurement (`private:results/copy-forward.md`,
`crates/cluster/tests/copy_forward.rs`) and the `@copy-forward` scenario's bound.

## Copies below target: `UnderReplicated` (`crates/models/src/mesh_a.rs`)

`leader0_under_replicated_batches` (`Node::track`, `confirmed`, `confirm`, `forget_gone`): the
batches a node accepted that a peer it sent them to has not confirmed. A peer confirms by its
reply, or by holding the batch when the node's repair pass reads the peer's log, which it does
from a cursor: each record once. One peer (each peer's bit is cleared on its own, the same way);
a replicate or its reply may be lost; the peer repairs what it lacks.

| Config | Bounds | Checks |
|---|---|---|
| `MC_under` | 3 batches | `NoStuck` (a counted batch the peer holds is one repair has yet to read: the count falls), `CountsMissing` (a batch whose attempts are over and that the peer lacks is counted) |
| `Nightly_under` | 4 batches | the same |
| `MC_under_late` | 2 batches, tracked once the attempts end without a reply | expects `NoStuck` to fail: the peer stores a batch, its reply is lost, repair reads the copy before the attempts end, and the batch stays counted for good. The first version of the gauge did this; found in review, the model keeps it |

At the code: `model_metrics` in `crates/cluster/tests/cluster.rs` (a peer down, its repair, the
origin's pass; a retry that reaches every peer; batches a delete took). Not in the model: a
retry (it only clears what is tracked) and retention (`forget_gone`, tested at the code). No
test reproduces the lost reply at the code: it needs a reply lost after the peer stored the
batch and a repair pass between the two, which no in-process fault injects deterministically.

## Repair by following a peer's log: `Inventory` (`crates/models/src/mesh_a.rs`)

**Models.** `Node::repair_peer` asking a peer for what it logged from a cursor
(`Control::Inventory`), the peer answering from `rejoin` (`Store::rejoin`), the follower's
checkpoint keeping its cursor; the peer losing its unsynced tail in a power loss (write caching)
and logging other records at those LSNs; the follower crashing back to its saved cursor or
losing its disk. One page is one record. With `Moves`, the list of nodes changes under it
(`Node::adopt_list`): the records are of one stream, which the follower holds only under a list
that has it and follows the peer only under a list that has the peer; under a list that does not
give it the stream it follows on and takes nothing, and hands off what it held. A list that can
have given it nothing (`gains_none`) leaves its cursors where they are; any other puts it back at
the start of its peers' logs, and so does a restart before it has followed and handed off under
its list (`Node::open_with`).

**Invariants.** `Covered`: a follower caught up with the boot and log of a peer of its list
holds every record the peer holds of a stream its list gives it: a stream settles on every node
it is placed on. `InLog`: its cursor never points past the peer's log.

**Bounds.** `MC_inventory`: 4 records, 3 crashes, 59,861 distinct states. `MC_inventory_norejoin`
(expect `Covered`): the peer answers from the cursor whatever boot it is in.
`MC_inventory_lastboot` (expect `Covered`): the peer goes back to its own boot's open only.
`MC_inventory_lists`: the lists {f, p}, {p}, {f, x}, {f, p, x}, 3 records, 2 crashes, 38,032
distinct states; `Nightly_inventory_lists`: 4 records, 3 crashes, 476,527.
`MC_inventory_lists_listed` (expect `Covered`): a list puts the follower back at the start of
the logs of that list's peers only.

**Found.** Two crashes of the peer between a follower's requests: the boot in between logged
records below the second boot's open, which "back to where this boot opened" skips
(`MC_inventory_lastboot`). Fixed: a node keeps its boots (incarnation, where its log ended at
the open) in its checkpoint, written at the open, and answers a follower of an older boot from
the lowest open since (from the start for a boot it no longer knows). Test:
`a_peer_is_followed_again_from_the_first_open_after_the_boot_it_followed`, `store::props_rejoin`.

an earlier change (the nightly's `props_move`): a node left out of a list followed a peer on past a
batch of a stream it did not hold; the next list left the peer out, and put the node back at the
start of the logs of its own peers only; the list after it had both and gained nothing over the
one before, so the node kept the peer's old cursor and never fetched the batch: the stream
settled on two of its three nodes (`MC_inventory_lists_listed`). Fixed: such a list, and a
restart before the node has followed and handed off under its list, put it back at the start of
every peer's log (`Store::forget_peers`). Test: `props_move::nightly_2026_11_26_minimal_input`.

## Replication and dedup: `Replication` (`crates/models/src/mesh_a.rs`)

**Models.** `Node::append` on any node: `begin_local` (a new batch's keyed events checked
against the node's dedup index and the batch queued to the log under one lock; a retry or a
conflict goes to `store_local`), the WAL thread committing in queue order (fsync, or with write
caching a write), replication of the kept bytes to one peer per other failure domain, the
replica's `store_local` (Ok/Duplicate once durable, Conflict, recording the origin's kept keys),
lost requests and replies, the ack once `copies` distinct domains confirmed with the origin's
own durable copy among them, client retries of the same bytes on any node, repair copying a
durable batch a peer lacks, the deferred fsync, power losses (losing what was not durable, with
write caching what was not fsynced; the dedup index rebuilt from the log on restart), and disks
lost for good (the node comes back empty).

**Abstracts away.** Batch contents (an identity, the dedup keys of its events, a content
variant for a conflicting reuse), sequence ranges and partial overlaps (the store's overlap
rules are unit-tested), the dedup window and its cap (keys are remembered for the whole run:
expiry only weakens dedup, never durability), event payloads, retention, live subscriptions.
Storing at a replica and replying are one step; a power loss between them is a lost reply.

**Properties.**
- `AckedSurvive`: with at most `copies - 1` faults (disk losses, and power losses under write
  caching), every acknowledged batch has a durable copy.
- `AckedInCopiesDomains`: without faults, an acknowledged batch is durable in `copies` domains.
- `NoConflictingAcks`: a conflicting reuse of an identity is never acknowledged next to the
  original while no node has lost a copy (two ack sets of `copies > n/2` nodes share a node,
  and it refuses the second variant). After a lost disk the empty node can accept the second
  variant, and both can be acknowledged (`MC_conflict` without the premise). Identity reuse is
  a writer bug; a node that later finds itself in the minority gives its bytes up
  (`yield_to_majority`, an earlier change: the `Contest` configs below), but an ack already given stands.
  Not verified, a known limit (open; `MC_contested_head_count`): the yield is by head count, so where `copies` is
  not a majority of the stream's nodes, or after a lost disk, the majority can hold the
  bytes never acknowledged, and the node that holds the acknowledged ones gives them up. No
  SDK producer sends two contents under one identity (a retry is the same bytes; a refused
  or unknown batch moves it to a new epoch); it takes a writer that reuses a writer and epoch
  (`producer_at`, `writer(epoch=…)`, a reused `Idempotency-Key`) or resumes at a saved
  `(epoch, seq)` with other bytes (docs/ARCHITECTURE.md, Guarantees).
- `RefusedNotHeld`: no node holds bytes their client was told refused (a Conflict on a first
  attempt, which the SDK sends no more). Rule `conflict_stops`: a node that answers Conflict
  (other bytes under the identity in its store, or what its log forgot) sends the batch to no
  peer (`Node::append_timed`). Without it, as the code was until the Jepsen suite's
  `dedup` found it (`MC_conflict_forwarded`, the counterexample: variant 0 acknowledged on two
  nodes while the third is down, variant 1 sent to one that holds variant 0, answered Conflict
  and fanned out, the third stores it), the refused bytes stay on the peer that lacked the
  identity: repair compares frontiers, not bytes, so it never replaces them, and that node's
  readers read them in place of the acknowledged ones. The code: `props_majority::
  an_acknowledged_batch_is_never_replaced_by_a_conflict_sent_through_a_node_holding_it`
  (`crates/cluster/tests/cluster.rs`, failed first: the third node held the refused bytes after
  repair). Not modelled: what the log forgot (`Local::Expired`), refused the same way and sent
  to no peer either; a node that holds refused bytes from before this rule (repair does not
  compare bytes: a `Limitation:` at `yield_to_majority`).
- What readers are served (`Contest`, the `MC_contested*` configs; the Jepsen suite's `dedup`
  under a partition, run 48222364570): a batch stored by a node that lacked its identity while
  other bytes under it were acknowledged elsewhere (a client's hedged twin of a conflicting
  batch reached the node cut off when the original was acknowledged). Modelled: the conflict
  answer to the fan-out (`Fanout`'s `peer_conflict`, lost or not), a repair pass's resend of
  what a peer has not confirmed and the peer's inventory confirming it by frontier after
  (`Pass`: `resend_unconfirmed`, then `confirm`), `yield_to_majority` (`Yield`, which finds
  a majority among the up nodes or fails, as under a partition), and a node's reads as what it
  serves. `ReadsAckedKnown`: no node that learned a peer holds other bytes at an identity
  serves its own while other bytes are acknowledged there (the Jepsen reads once the conflict
  was answered). `ReadsAckedSettled`: once nothing is left to do (every node up, no message in
  flight, nothing queued, no step of an append, repair, a pass or a yield enabled), every node
  serves each acknowledged batch's bytes (the Jepsen reads after the partition healed).
  `ReadsAcked` (strict): no node ever serves bytes at an identity whose other bytes were
  acknowledged. Rules, each off failing: `contested_hidden` (`LocalNode::contest`: a batch
  whose node learned a peer holds other bytes is read by no one, a cursor stopping at it as at
  a gap, until settled: `MC_contested_shown`, `ReadsAckedKnown`), `contested_retry`
  (`Node::settle_contested` on every repair pass; before it a yield that found no majority was
  forgotten: `MC_contested_once`, `ReadsAckedSettled`), `resend_learns` (a peer's Conflict
  to a resend is learned as the fan-out's is: the fan-out's requests lost to the partition,
  `MC_contested_not_resent`), `own_majority` (`yield_to_majority` counts the node's own copy
  and settles by keeping it when it is the majority's; before it, a node holding the majority's
  bytes found only its own among its peers' copies, which `Store::replaceable` refuses, and
  stayed hidden for good: `MC_contested_peers_only`; the code test below found it first).
  The review of an earlier change added, the model's `ackd` (what a node knows acknowledged: its own
  append's ack, in RAM) and a lost disk in reach (the reads invariants are checked per
  identity with one variant acknowledged): `AckedReadable` (a node serves the bytes it knows
  acknowledged) and the rules `ack_settles` (a node that knows its bytes acknowledged neither
  hides nor yields them, `Node::known_acked`; without it the node holding the acknowledged
  batch hid it on a peer's Conflict to its resend, the review's M3: `MC_contested_hides_acked`,
  `AckedReadable`), `replica_learns` (a node that answers a peer's batch Conflict settles its
  own with its peers, without hiding it: a replica does not know whether its copy was
  acknowledged; `LocalNode::settle_due`; without it a replica no one tracks is never told:
  `MC_contested_replica_untold`, `ReadsAckedSettled`). `Settles`: once nothing is left to do,
  no node hides its batch for good. The review's M1, `hidden_unshared` (a hidden batch goes to
  no peer: not to a peer's repair, the resend or the hand-off), was built and dropped: it buys
  nothing the model sees (the lost disk below fails either way), and with it a log stalls with
  no fault but lost messages: two contents neither acknowledged, hidden one on each of two
  nodes, the third holding neither and repairing from neither, so no majority forms
  (`MC_contested_stalls`, kept as the record). With the rules built the third repairs one and
  it settles, a power loss and a lost disk included (`MC_contested_shared_settles`;
  `MC_contested` checks `Settles` too). A reader by log, the export and the archive still stop
  at a hidden batch (`LocalNode::log_batches_shared`); a peer's `FetchLog` does not, unless the
  peer is not one of the stream's nodes: then it is a client's read the peer passed on as it
  came, and stops there too (`LocalNode::peer_own`; `Fetch` is never passed on). A kept batch stays unconfirmed where it was (`settle` leaves `under`): with
  `replica_learns`, `MC_contested_not_resent` and `MC_contested_answers_lost` hold. `ack_shown` (a node yields to bytes a peer's Conflict answer shows
  acknowledged) is not built: `MC_contested` holds without it. The head count's danger, before
  this pull request too (an earlier change): with a lost disk a regrown copy makes a majority, and a
  node yields its acknowledged batch to it (`MC_contested_head_count`, `AckedSurvive`: variant 0
  acknowledged on nodes 0 and 2, node 2's disk lost, node 2 repairs variant 1 from node 1, node 0
  yields). **Open** (`MC_contested_lost_disk`, `AckedSurvive`, every rule built): the ack is
  known to its origin alone and goes with its disk; its replica, told by a resend and seeing no
  ack shown, yields to the majority a regrown copy made. Closing it needs the replicas to know
  that a batch was acknowledged (the origin telling them, or a durable mark: the owner's
  decision). The code before the rules fails `ReadsAckedSettled` (`MC_contested_before`). Not
  built, and why: `stop_on_conflict` (a node that learned of a conflict sends the batch to no
  peer again: `hidden_unshared`'s part for a client's retry) is needed by neither
  invariant at this bound (`MC_contested_retried`, a client's retry of each batch, holds
  without it); `serve_after_ack` (read committed: a node serves a batch only once
  it knows it acknowledged) is what strict `ReadsAcked` needs (`MC_contested_strict` fails
  with every rule built: the node serves what it stored before any peer answered, and a node
  that lacks an identity cannot know), which is a change to what a read from one node means
  (docs/ARCHITECTURE.md, Guarantees: a read covers what that node has) and to the protocol
  (every node told what was acknowledged, as owned streams' `reads_committed` is): holding
  with it in the model (`MC_contested_committed`), and the owner's to choose;
  `repair_compares` (a per-log content digest in repair) is what a power loss needs, since the
  contested set and the batches not yet confirmed are in RAM (`MC_contested_restart`: node 0
  restarted with the bytes the others did not acknowledge, and nothing tells it again); with it
  that holds (`MC_contested_restart_compared`). The options for the open lost disk (an origin
  telling its replicas, sync or async; the origin's durable mark; never destroying without
  evidence) are modelled on the branch `claude/contested-ack-model` (`MC_ack_*`), for the
  owner's decision. The code:
  `props_majority::a_node_that_stored_bytes_a_majority_does_not_hold_serves_them_to_no_reader_and_gives_them_up`
  (`crates/cluster/tests/cluster.rs`, the Jepsen history on three in-process nodes; failed
  first: node 2's reader read Y during the partition, and after it healed and repair ran),
  `props_majority::a_node_of_two_serves_no_reader_bytes_its_peer_holds_others_under` (a
  fan-out to one peer; both nodes' passes, node 0 keeping what it acknowledged; failed first
  with them: node 0 hid X), `an_acknowledged_batch_stays_readable_on_its_node_while_a_peer_holds_other_bytes`
  (M3, failed first), `two_unacknowledged_contents_settle_once_a_third_node_repairs_from_them`
  (`MC_contested_stalls`: X hidden on node 0 and Y on node 2, neither acknowledged, node 1
  empty; failed first with `hidden_unshared`: the log stalled on all three),
  `props_placement::a_read_passed_on_by_a_node_without_the_stream_stops_where_its_nodes_readers_do`
  (failed first: the read through a node without the stream took the contested batch),
  `a_replica_that_answers_conflict_gives_its_bytes_up_for_the_majority_s` (failed first: the
  replica kept Y), `node::props_contested` (a contested batch, and what follows it in its log,
  goes to no cursor, read by time, newest values, live feed of several streams, reader by log
  or archive run until settled, and to a peer's repair; failed first: the archive's run took it, the
  first of its checks that the code before did not pass), `export_tests::model_export::a_contested_batch_is_exported_once_settled_and_not_before`
  (failed first: exported), and `features/mesh.feature` ("A node that took other bytes under an
  acknowledged batch's id serves them to no reader, and the batch once the partition heals",
  repair only when asked; failed first: node 2's reader read the other bytes; its step with
  node 0's own repair pass passed on the code before: covered by the M3 test above; its appends
  go to one node, no hedge: a hedged twin acknowledged through node 1 left node 0 not knowing,
  1 run in 24 under load). An
  operator reads `leader0_contested_batches`; a repair pass tries 16 at most, starting where
  the last stopped (the review of an earlier change, M1: 16 that never settle hid every one past them for
  good; `props_majority::a_contested_batch_past_the_first_a_pass_tries_is_settled_too`, failed
  first), and counts the stream's nodes by its list, itself only if it is one (L3: a node moved
  off the list counted itself, and two of three were no majority of four;
  `props_placement::a_node_off_a_stream_s_list_settles_by_a_majority_of_its_nodes`, failed
  first). Not verified: a
  conflict no majority settles (two nodes; three nodes each holding other bytes) leaves that
  writer log read up to the contested batch on that node until a majority holds one batch
  there, or the node restarts; the one-round-trip window (the strict window above, kept by
  choice: a read covers what the node has): a node serves bytes it has just stored to any
  reader, a live subscriber included, until the first Conflict answer from a peer reaches it,
  and hides them only after that; an acknowledged copy is hidden only at a node that does not know
  it acknowledged: the origin of an append answered Unknown whose copies confirmed later (a
  client's hedged twin acknowledged through another node, its own fan-out's answer lost), until
  a majority settles it (keeping it); the newest values of a key whose newest put is contested
  read as none meanwhile (the put before it is not kept); the lost
  disk above (open: a node back empty repairs a hidden batch from its peer and can make its
  majority, the review's M1); while two nodes' lists differ, a peer's `FetchLog` is told from a
  client's a node passed on by the answering node's list alone (`LocalNode::peer_own`).
- `OneCopyPerKey`: two producer replicas whose batches all reach one node (the stream's
  preferred node) store each key once.
- `DedupLosesNothing`: every key of an acknowledged batch is kept (not a tombstone) in some
  durable copy.
- `IndexCoversHeld`: a running node's dedup index holds the keys of every batch it holds,
  however the copy arrived (accepted, replicated, repaired, recovered).
- `Converge` (liveness, under weak fairness of commit, flush, restart and repair): every node
  ends up with every batch some node holds durably.
- `EndCoversAcked`: the ends of any `EndNeed` nodes, merged per log, cover every acknowledged
  batch, while no node has lost a copy.

**Bounds.** Three nodes in three domains (four for `MC_end4*`), `copies = 2`, two producer
replicas sending the same key, one attempt per batch plus repair; `MC_one_copy`: one node, two attempts per batch.

| Config | Faults | Checks | Distinct states |
|---|---|---|---|
| `MC_append` | 1 power loss, 1 lost disk | `AckedSurvive`, `AckedInCopiesDomains`, `NoConflictingAcks`, `EndCoversAcked`, `IndexCoversHeld` | 791,586 |
| `MC_dedup` | 2 power losses | `AckedSurvive`, `DedupLosesNothing`, `IndexCoversHeld` | 455,955 |
| `MC_one_index` (expect) | none, one entry node, `drop_acked_only` | `OneCopyPerKey` fails: the rule's cost, a second batch that reaches the node before the first is acknowledged keeps its copy | |
| `MC_one_index_claimed` | none, one entry node, a key claimed at once | `OneCopyPerKey`, `DedupLosesNothing` | 487,933 |
| `MC_conflict` | 1 power loss, 1 lost disk; two variants of one identity | `AckedSurvive`, `NoConflictingAcks` | 97,184 |
| `MC_conflict_told` | 1 power loss; two variants, two attempts each, what the client is told | `AckedSurvive`, `NoConflictingAcks`, `RefusedNotHeld` (by construction with the rule on: a refused variant has no other way into a store, the model has no hedged twins or failover, which `client/MC_hedge` covers; the `expect` config below is the check) | 2,217,837 |
| `MC_conflict_forwarded` (expect) | `MC_conflict_told` without `conflict_stops` | `RefusedNotHeld` fails: the code before the rule | |
| `MC_contested` | no power loss; two variants of one identity sent once each, lost messages, yields that fail (`Contest::BUILT`) | `AckedSurvive`, `NoConflictingAcks`, `ReadsAckedKnown`, `ReadsAckedSettled`, `AckedReadable` | 63,883 |
| `MC_contested_before` (expect) | the code before the rules | `ReadsAckedSettled` fails | |
| `MC_contested_lost_disk` (expect, open) | the rules built, 1 disk lost | `AckedSurvive` fails: the ack goes with its origin's disk | |
| `MC_contested_head_count` (expect) | without `ack_settles`, 1 disk lost | `AckedSurvive` fails: a regrown copy's majority takes an acknowledged batch | |
| `MC_contested_hides_acked` (expect) | without `ack_settles` | `AckedReadable` fails (M3) | |
| `MC_contested_replica_untold` (expect) | without `replica_learns`, 1 disk lost | `ReadsAckedSettled` fails | |
| `MC_contested_stalls` (expect) | the rules built, no fault but lost messages | `Settles` fails: the cost of `hidden_unshared` | |
| `MC_contested_shared_settles` | without `hidden_unshared`, 1 power loss, 1 disk lost | `Settles` | 1,739,012 |
| `MC_contested_expired` | `Expire(n, i)`: a node's retention takes its batch at any moment (it answers a replicate or resend of it `Local::Expired`, refuses a client's, and repair brings it nothing); `expired_unknown` | `HiddenOnlyContested` (once nothing is left to do, a node hides its batch only if some node holds other bytes under its identity, or held them until its retention or a yield took them), `NoConflictingAcks`, `ReadsAckedKnown`, `AckedReadable`; not `AckedSurvive` or `ReadsAckedSettled`, which count no retention, nor `Settles` (a real conflict whose third copy expired has no majority until retention ages the rest) | 199,325 |
| `MC_contested_expired_conflict` (expect) | as `MC_contested_expired`, `Expired` answered `Conflict` (the code before the rule) | `HiddenOnlyContested` fails: node 0's batch reaches node 1 by repair, the retention of nodes 1 and 2 takes it before the fan-out reaches them, and node 0 hides its own copy on their Conflict with no other bytes anywhere and no majority to yield to | |
| `MC_contested_shown` (expect) | without `contested_hidden` | `ReadsAckedKnown` fails | |
| `MC_contested_once` (expect) | without `contested_retry` | `ReadsAckedSettled` fails | |
| `MC_contested_not_resent` | without `resend_learns` | holds: `replica_learns` tells the peer | 70,111 |
| `MC_contested_peers_only` (expect) | without `own_majority` | `ReadsAckedSettled` fails | |
| `MC_contested_retried` (nightly) | two attempts of each variant, without `stop_on_conflict` | as `MC_contested` | 31,143,643 |
| `MC_contested_strict` (expect) | `MC_contested`'s rules, strict reads | `ReadsAcked` fails | |
| `MC_contested_committed` | with `serve_after_ack` (not built) | `ReadsAcked` too | 63,883 |
| `MC_contested_restart` (expect) | 1 power loss | `ReadsAckedSettled` fails | |
| `MC_contested_answers_lost` | Conflict answers lost after they were sent | holds: the peer that answered learns of it (`replica_learns`) | 99,841 |
| `MC_contested_restart_compared` | both, with `repair_compares` (not built) | as `MC_contested` | 561,137 |
| `MC_converge` | write caching, 1 power loss | `Converge` | 5,295 |
| `MC_one_copy` | one node, `copies = 1` (the Community default), 2 power losses, no lost disk | `AckedSurvive`, `AckedInCopiesDomains`, `NoConflictingAcks`, `EndCoversAcked`, `IndexCoversHeld` | 2,713 |
| `MC_one_copy_write_caching` (expect) | one node, `copies = 1`, write caching, 1 power loss, no lost disk (`max_losses: 0`) | `AckedSurvive` fails: why a Community node refuses `flush_delay_ms > 0` | |
| `MC_one_copy_write_caching_off` | the same bound without write caching | `AckedSurvive` | 18 |
| `MC_end4_fixed` | none, four nodes, 3 ends | `EndCoversAcked`, `AckedInCopiesDomains` | 880 |
| `MC_end4` (expect) | none, four nodes, 2 ends | `EndCoversAcked` fails | |
| `MC_dedup_caching` | write caching, 1 power loss or 1 lost disk; `drop_acked_only` | `DedupLosesNothing`, `AckedSurvive`, `AckedInCopiesDomains` | 4,926,514 |
| `MC_dedup_caching_claimed` (expect) | as `MC_dedup_caching`, a key claimed at once (the code before the rule) | `DedupLosesNothing` fails: the finding below | |
| `MC_dedup_caching_durable` | write caching, 1 power loss, no lost disk; a claim counts once its batch is synced on the node | `DedupLosesNothing` | 3,783,827 |
| `MC_dedup_lost_disk` | no write caching, 1 lost disk; `drop_acked_only` | `DedupLosesNothing`, `AckedSurvive`, `AckedInCopiesDomains` | 791,586 |
| `MC_dedup_lost_disk_claimed` (expect) | as `MC_dedup_lost_disk`, claimed at once | `DedupLosesNothing` fails | |
| `MC_dedup_lost_disk_durable` (expect) | as `MC_dedup_lost_disk`, a claim counts once synced on the node | `DedupLosesNothing` fails: the claimer's only copy was on the disk lost | |
| `MC_repair_unfixed` (expect) | 1 power loss; repair not recording keys | `IndexCoversHeld` fails |
| `MC_dedup_refused` (expect) | 2 power losses; a replica records the keys of a batch it refuses | `DedupLosesNothing` fails | |

**Found and fixed.** `Client::end` merged the ends of `min(n, 2)` nodes. An acked batch is on
`copies` nodes, so only `n - copies + 1` ends are sure to include one: on four nodes with 2
copies two ends can both miss an acked batch, and a reader starting at the end reads acked
events as new (`MC_end4`). Now `n - copies + 1`. Test:
`the_end_of_a_stream_on_four_nodes_merges_enough_ends_to_meet_every_acked_copy` (failed first:
`end` was empty).

**Two dedup rewrites of one batch identity.** A client's batch is rewritten by the node that
accepts it (its duplicate events dropped, `Batch::without`), keeping its identity (`Identity`,
rule `keep`). Two origins that accept the same batch (a retry that fails over, a hedged
append) may drop different events of it, by what each one's window holds: the stream's nodes
then hold two contents under one identity. That is allowed, and loses nothing by itself:
each content holds every event of the batch that is not a copy of one its origin confirmed
acknowledged (`drop_acked_only`), and a reader is served one of them (a node settles a
conflict by the majority's bytes, `yield_to_majority`, or keeps its own). An event one
content dropped is in the batch its origin confirmed, which was acknowledged on `copies`
nodes. Two contents written by a client are the writer's responsibility
(docs/ARCHITECTURE.md, Guarantees); two rewrites are the cluster's, and are these.

**The hashes, and who could choose their inputs.**
- A batch's identity is 64 bits of xxh3 over its bytes (`Batch::ident`), unseeded,
  so a client can compute it, and could look for two contents of one identity (about 2^32
  tries for a pair). Such a pair is a conflict under the client's own identity
  `(stream, writer, epoch, first_seq)`: it can only split the attacker's own batch, which its
  token already writes. A peer's batch is not checked again.
- A client's batch whose header names an identity other than its own is refused
  (`client_refuses`): only a node's dedup rewrite names one.
- A dedup id up to 1 KiB travels as itself and is hashed by the node under its secret
  (`seed::secret`, leader0-export's, drawn at start, held in memory): no producer can pick two ids of one digest.
  An id over 1 KiB travels as its 16-byte xxh3-128, unseeded (R16): two such ids a producer
  chose to collide are one id, and the second event is dropped as its duplicate. A producer
  can only drop its own events this way (the window is the stream's, and a key it shares with
  another writer's events is a key it can write already).
- `log_hash` (a writer log's place in `Inner::fast`) is seeded per process: names chosen to
  collide there would make every lookup a walk of them (`store::props_log_hash`).

**Found and fixed: dedup could lose an acknowledged event.** Batch `a` keeps event key `k`;
batch `b` (the other producer replica) arrives at the same node, its `k` is dropped as a
duplicate, and `b` is acknowledged once it is durable on 2 domains. Nothing waited for `a` to
be: if `a` was still only on the accepting node and that node lost it (a power loss before
the deferred fsync under write caching; a lost disk), `k` was gone although `b` was
acknowledged (`MC_dedup_caching_claimed`: 8 steps; `MC_dedup_lost_disk_claimed`). Three
rules were checked against it (`Claim` in `crates/models/src/mesh_a.rs`):

| Rule | Power loss under write caching | Lost disk | Cost |
|---|---|---|---|
| `Immediate` (the code before) | fails | fails | none |
| `Durable`: a claim counts once its batch is synced on the node | holds | fails: the claimer's only copy was on the disk lost | none on the write path; under write caching a claim waits for the deferred fsync |
| `Acked` (`drop_acked_only`, built): a claim counts once the node that accepted its batch saw it acknowledged | holds | holds | a second copy is kept when the two batches arrive within one ack round trip of each other, or at different nodes |

Built: `Acked`. `Dedup::check` drops an event only against an entry confirmed acknowledged
(its `CONFIRMED` bit) or an earlier event of its own batch, and claims the rest unconfirmed;
`Node::append_timed` confirms a batch's claims (`LocalNode::confirm`) once its ack is a
success, and `append_here` once its one copy is durable. A replica's copy, repair and a
restart's rebuild record ids unconfirmed: a node that did not accept a batch cannot know it was
acknowledged, and a durable copy of its own is not enough (the `Durable` row), so they drop
nothing. A duplicate is the cost, never a loss; a consumer skips a later copy within its window
(`dedup_read`). Limits of the built rule, each a duplicate kept, never a loss: a batch acknowledged only
on a retry (its first attempt's outcome unknown) confirms nothing, as the retry reserves no
claim (`begin_local` takes a byte-identical retry as a duplicate before its check); the caps
(`dedup_max_entries`, `dedup_max_total_entries`) count recorded and unconfirmed entries too,
which drop nothing, so on a node that mostly replicates the window that drops duplicates is
shorter than `effective_window_s` says. An ack confirms only entries a check claimed, not a
record that took a released, expired or capped claim's place (`RECORDED`; a late ack confirmed
a replica's record, and a copy was dropped against a batch the node never saw acknowledged:
the review, `a_late_ack_confirms_no_record_that_took_its_claim_s_place`); a claim another batch
took in its place is confirmed by the first one's ack, which is sound unless the first was
released as stranded in between. The one-node binary (`NodeConfig::alone`, set by it, never by
a config file) rebuilds its window as acknowledged: it acknowledged every batch at its one copy
(`only_a_node_alone_for_good_rebuilds_its_window_acknowledged`; the first version took a node
with no peers in its config for one alone, and a cluster's node learns its peers after it
opens). Durable ack marks a replica could learn were not built. Tests:
`model_acked::an_event_is_dropped_only_against_a_batch_acknowledged_here` (failed first: the
second batch's event was dropped against the first, which its peer refused),
`dedup::tests::an_id_is_dropped_only_against_a_claim_confirmed_acknowledged`.

`replace_with` (a node logs the majority's bytes, or a restore's, in place of its own under an
identity) takes the loser's ids out of the window and records the winner's (unconfirmed). A
confirmed claim of the loser's dropped a later copy of an event the node no longer held. Test:
`props_alone::a_replaced_batch_s_ids_leave_the_window_and_the_winner_s_are_recorded` (failed
first: the later event was dropped). Not verified by the model at a bound CI runs: a config with
dedup and the yield (two batches, two bytes under one identity, three nodes) is over 8 GB of
states. Under `Acked` the release is not needed for `DedupLosesNothing`: a claim drops only once
its batch was acknowledged, and a node does not yield a batch it knows acknowledged
(`ack_settles`); after a restart nothing is confirmed. The model's `Yield` takes the winner's
kept bit and releases the loser's claim, as the code does. A recorded copy's ids still count
from when the copy arrived, not from when its batch was accepted: under the rule a recorded id
drops nothing, so its second decides only when its memory is freed, and a record's second is
kept at or past the index's newest (its recorded ids stay in order; an origin's clock near 1970
would otherwise put a window's start out of reach of its 30-bit seconds).

**Found and fixed.** A replica recorded the origin's kept keys before it stored the batch, and
kept them when it then refused it (a conflict, a batch below its floor, a batch no segment of
it held), so a later batch's events with those keys were dropped there as duplicates of events
it never stored, and that batch was acknowledged (SESSION-LOG §8: the client's retry of the
refused batch). `Refuse(m)` is that step; `MC_dedup_refused` (`RecordRefused = TRUE`) keeps
the counterexample (`DedupLosesNothing`), and every other config runs with the fix. Test:
`node::props::a_refused_replica_drops_no_later_event_as_its_duplicate` (failed first: the
later event was dropped). Limitation: the replica now records the keys just after its copy is
durable, so a producer replica's batch arriving there in between keeps a key twice (a
duplicate, never a loss); the model's replica step is atomic and does not see that window.
A peer's connection that drops does not widen it: each request is served in a task of its
own (`Node::serve_frames`), which outlives its connection, and `replicate` awaits nothing
between its copy and the record (read in the code, stage 14's review; no test).

**Found and fixed.** Repair stored a batch without recording its dedup keys (replication and
a restart's rebuild both record them), so a node that got a batch only by repair (it was down,
or lost its disk) accepted a later duplicate of its events: a producer replica's copy, or a
resend, landing on it once it was back as the stream's preferred node. Found by the cluster
model (`crates/cluster/tests/sdk_model.rs`: node 1 down, `e13` sent, node 1 joins and repairs, `e13`
sent again, read twice); `MC_repair_unfixed` keeps it. Test:
`a_node_that_got_a_batch_by_repair_drops_a_later_duplicate_of_its_events` (failed first: both
copies stored).

Also visible, not a bug: after a lost disk `Client::end` can be short until repair (a reader at
the end re-reads a little).

### An acknowledgement ahead of the accepting node's write: `EarlyAck` (`crates/models/src/early_ack.rs`)

**Modelled, not built.** `Fanout::try_quorum` acknowledges only with the accepting node's own
copy durable (`mine`), so a stalled disk there stalls every append it accepts, though two peers
hold them. The rule modelled: any `copies` of the stream's nodes, in as many failure domains, by
each list of nodes in force. An acknowledgement still means `copies` nodes hold the batch on
stable storage. Three models have it:

- `Replication` with `Own::Any` (`mesh/MC_any_*`): the copies, dedup, conflicts, and the crash of
  the accepting node between its peers' copies and its own write.
- `Placement` with `own_copy` off (`mesh/MC_any_move*`): the list of nodes changing while the
  batch is written. Any node that goes by the lists may acknowledge there, one that took the batch
  or not, which is more than an append does.
- `EarlyAck`: what the accepting node (the origin) owes for what it acknowledged and has not
  written: its reads, its restart, its fence, its memory.

**Rules of `EarlyAck`**, each a switch with a config that fails without it:

- `two_domains`: the copies are in `copies` failure domains.
- `fences`: a write that failed at the origin fences it, its batch acknowledged or not.
- `catch_up`: a restarted origin says "nothing more" to no reader till it followed the logs of
  `nodes - copies` of its peers by its newest list.
- `judge_waits`: nor does it take an append meanwhile.
- `wiped_silent`, `gained_silent`: a peer back empty, or a node the list gained, is none of those
  till it followed every other node.
- `voids_confirms`, `by_incarnation`, `tells_first`: a confirmation counts only if it is of the
  incarnation the peer has now, whenever it arrives; and a peer back empty tells every node its new
  incarnation before it follows any. The model found all three: each broke `ReadsAcked` with the
  others on (the last two once an answer, and each log a peer follows, were steps of their own, as
  an independent review asked).
- `Read`: a read at the origin waits for the write of what it acknowledged, or is served it from
  memory.
- `bounded`: acknowledged ahead of the write only with room for the batch among those that wait in
  memory.

| Config | Bound, or the rule off | Result |
|---|---|---|
| `MC_early` | 3 nodes, 2 copies, 2 batches, 1 crash of the origin, 1 peer's disk lost, 1 failed write, room for 1 | all hold, 627,380 states |
| `MC_early_memory` | the same, reads served from memory | all hold, 627,920 states |
| `MC_early_retry` | 1 batch sent up to 3 times, 2 crashes | all hold, 125,346 states |
| `MC_early_shared_domain` | both peers in one domain: no ack goes ahead of the origin's write | all hold, 592,567 states |
| `MC_early_mixed_domains` | 4 nodes, two peers of them in one domain, 1 batch, 2 peers heard | all hold, 121,041 states |
| `MC_early_moves`, `MC_early_moves_lost_disk` | the list {0, 1, 2} becomes {0, 2, 3}, 1 batch; the second with 1 peer's disk lost | all hold, 19,036 and 525,952 states |
| `MC_early_five` | 5 nodes, 1 batch, 3 peers heard | all hold, 31,294 states |
| `MC_early_own_copy` | the accepting node's own copy one of the copies | all hold, 879,471 states |
| `Nightly_early_three` | 3 batches, room for 2, no disk lost | all hold, 1,909,432 states |
| `Nightly_early` | `MC_early`, each batch sent twice | all hold, 22,681,813 states |
| `MC_early_one_domain` (expect) | `two_domains` | `AckedInCopiesDomains` fails |
| `MC_early_unfenced` (expect) | `fences` | `Hidden` fails: its peers recorded it as holding the batch, and name it to its repair never again |
| `MC_early_unfenced_acked` (expect) | `fences`, for a batch already acknowledged only | `Hidden` fails, on a batch two peers acknowledged first |
| `MC_early_unfenced_logs_on` (expect) | `fences` | `ServedStays` fails: what it logged past the failed write is cut by its recovery |
| `MC_early_no_catch_up` (expect) | `catch_up` | `ReadsAcked` fails |
| `MC_early_five_short` (expect) | one peer fewer heard | `ReadsAcked` fails |
| `MC_early_judges_first` (expect) | `judge_waits` | `RetryKnown` fails |
| `MC_early_hears_wiped` (expect) | `wiped_silent` | `ReadsAcked` fails |
| `MC_early_hears_gained` (expect) | `gained_silent` | `ReadsAcked` fails: the node gained is heard, empty |
| `MC_early_counts_stale` (expect) | `voids_confirms` | `ReadsAcked` fails |
| `MC_early_voids_once` (expect) | `by_incarnation` | `ReadsAcked` fails: the old answer arrives after the peer said it is back |
| `MC_early_tells_last` (expect) | `tells_first` | `ReadsAcked` fails: the peer followed another node before that one stored the batch |
| `MC_early_reads_now` (expect) | reads neither wait nor are served from memory | `ReadsAcked` fails |
| `MC_early_reads_queued` (expect) | reads served what is queued and not acknowledged | `ServedStays` fails |
| `MC_early_unbounded` (expect) | `bounded` | `MemoryBounded` fails |
| `mesh/MC_any_append` | `MC_append`'s bound | its invariants hold, 828,480 states |
| `mesh/MC_any_append_queued` (expect) | the origin's copy counted once queued | `AckedInCopiesDomains` fails |
| `mesh/MC_any_conflict_told`, `mesh/MC_any_contested` | those configs' bounds | hold, 2,227,689 and 63,895 states |
| `mesh/MC_any_dedup_caching`, `mesh/MC_any_dedup_lost_disk` | those configs' bounds | hold, 5,115,370 and 828,480 states |
| `mesh/MC_any_move`, `mesh/MC_any_move_lostdisk` | {a, b, c} becomes {b, c, d}; 2 batches; 1 batch and a disk lost | `AckedDurable` holds (and `Settled` with no disk lost), 18,744,128 and 756,436 states |
| `mesh/MC_any_move_end`, `mesh/MC_any_move_fanout` | `MC_move_end`'s bound, `MC_move_fanout`'s | hold, 5,433,148 and 321,643 states |
| `mesh/MC_any_move_single_ack` (expect) | `joint_ack` | `EndCoversAckedMoved` fails |

**Write caching** (`flush_delay_ms > 0`): the rule is not for a node with it, which keeps its own
copy one of the copies.

**Owned streams**: the rule changes nothing there. An owner's append is acknowledged once a
majority of the stream's nodes hold it, by each list, the node that runs the owner one of them or
not (`owner::decide::enough`; `OwnedStreams`, `crates/models/src/owned.rs`). A claim of a stream a
plain writer wrote needs a promise of every node (`claim_need`), so it meets any set of nodes an
append was acknowledged on.

**What it asks of the code when built.** The plain-write gate stays held till the origin's write
ends, not till the ack (`claim_need` counts on it). A retry of a batch whose write is queued waits
for that write, as now: a client that lost its ack still meets the stalled disk.

**Not verified.** Failure domains while the list changes: `Placement` has none. Two disks lost, of two
copies. The origin's own disk lost in `EarlyAck` (`Replication` loses any node's);
partitions (a message lost is one that never came); that a peer stays down (the origin waits for
those it needs, as after any restart, `restart_looks`); how many batches wait in what order, and
their bytes; the nodes' own streams (`__`), which the rule is not for: a position committed is read
on the node that took it.

### Wire codecs: property tests in `crates/wire` and `crates/node`

`proto::props` (2,000 cases each, in the `test` job): batches of every codec (PCB4, PCZ6,
PCZ7) parse back to what was encoded, events, sequence numbers and times included; a valid
batch with up to three bytes changed or cut short, its CRC recomputed so it reaches the
structural checks, never panics `parse`, and a batch `parse` accepts is walked by every accessor
(`keys`, `try_events`, `keyed`, `without`, each `expect`ing what `parse` validated) without a
panic; arbitrary bytes under a matching CRC behind each magic never panic; acks, append and
replicate bodies and log keys round-trip and any bytes decode or are refused.
PCZ7 (the Rust and Go producers' default, `set_batch_codec`: PCZ6's layout, its block one zstd frame): a block
of either codec with a byte changed, or that decompresses to one byte fewer or one more than
its header's raw length, is refused by `visit_events`, `try_events` and `readable` alike, the
longer one without holding more than that length (a zstd frame can claim gigabytes), and its
raw length reads from the header as PCZ6's does
(`visit_events_refuses_damaged_compressed_blocks`, `the_raw_length_from_the_header_is_the_parsed_one`;
both failed first for want of the format). The Go SDK reads Rust's PCZ7 bytes, with dropped
events, and refuses damage (`TestZstdBatchesRead`, `go_fixtures.rs`); `features/storage.feature`
has a zstd producer read across a node's restart, and a block that does not decompress refused
by every node. A PCZ7 block is one standard frame that says its raw length and nothing
else (no skippable, concatenated or legacy frame, none without its length), which libzstd
alone would take: the Rust readers and the Go SDK refuse the same six blocks
(`a_zstd_block_is_one_frame_that_says_its_length`, failed first on a skippable frame;
`TestOddZstdBlocksAreRefusedAsRustRefusesThem`, failed first on three), and the Rust readers
take the Go producer's frames (`the_go_producer_s_zstd_batches_read_here`). The gateway's door
for encoded events, which encodes a batch again on each retry, writes lz4, whose bytes do not
change with a libzstd upgrade (`an_encoded_event_goes_in_an_lz4_batch_the_same_on_every_retry`,
failed first).
Not verified: a Kani proof of the zstd decode (libzstd is C, outside Kani; its
header is PCZ6's, and batches are beyond Kani, above).
Repair's inventory answer (`Inventory::encode`/`decode`, format PCI1, asked for by
`Control::Inventory`'s `format`): it reads back in binary, one in JSON (of a node before it) is
refused, it is refused cut short, with bytes after it or of another version (by its version
byte), a damaged byte is refused or read as exactly the bytes it now is, and any bytes after
its magic, or none, never panic (`an_inventory_reads_back_in_binary_and_json_or_damage_is_refused`).
That a node answers in binary and refuses an ask for another format is
`node::tests::props::an_inventory_is_answered_in_binary_and_an_ask_for_another_format_is_refused`,
and a peer of a release before is refused at its hello (peer protocol 19 alone). Not verified: a
Kani proof of `Inventory::decode` (not attempted: it builds `String`s and a `Vec`, returns
anyhow errors and falls back to serde_json, what keeps Kani from finishing the other codecs
here). The encoding is no step of `Inventory`: it adds no message, retry or state.
`node::props`: compacted-stream snapshots round-trip and damaged ones (CRC recomputed) are
refused. No bug found.

### The store against a reference model: `store::model`

A state-machine property test of `Store` (64 runs of up to 30 operations, in the `test` job):
reserves of random ranges (exact retries, partial overlaps, conflicting contents), durable marks
in any order and failed writes, checked after every step against a reference of the per-node
rules `Replication` assumes (an exact retry is a duplicate, any other overlap a conflict, a
failed write frees its range, only durable batches are served) and of frontier arithmetic (the
durable prefix from 0, and one past the highest durable sequence). No discrepancy found.
Each retry that found its batch pending or durable (`Reserve::Duplicate`) keeps its receiver,
and after every step it must say how that write ended and nothing else: pending while it is,
durable once marked so, failed once failed, closed (no outcome) after a crash; a later
reservation of the same range has waiters of its own. A duplicate of a pending batch told
durable (an ack before the bytes are synced) fails it. At the node,
`props_alone::a_retry_waiting_on_a_write_that_fails_is_not_a_duplicate`: a retry waiting on a
write that then fails writes the batch itself (`LocalNode::store_unexpired`, `State::Failed`),
and on a log that cannot sync is refused; answering it as a duplicate fails the test.

### The segment log against a list of records: `model` in `crates/storage/tests/log.rs`

Appends of 1 to 3 records with keys from a set of three (16 KiB segments, so rolls and sealed
index files come quickly), flushes, retention by size and by age, dropping the tail cache,
deleting a sealed segment's index file and reopening, and clean reopens, with and without write
caching; after every step `read`, `entries`, `sealed` and `by_key` agree with the model:
records below the floor are gone, the sealed segments tile the log from it, each one's by-key
lookup holds exactly its records of the key by `first_seq` (the order of `IDX_VERSION` 2, kept in 3),
retention by age drops exactly the leading run of segments whose records are all older, and a
lost index file is rebuilt. It catches a by-key section sorted by record index instead of
`first_seq`. No discrepancy found.

### The WAL: `wal::model`

Bursts of plain and replacing appends submitted before any is awaited (so the writer groups
them), retention, and the data fsync failing after a random number of syncs, with and without
write caching: acks arrive in submit order with consecutive LSNs, each acked batch reads back
with its bytes and its key (replacing or not), a failure fences the WAL (`fatal`), and from then
on nothing is acknowledged or retained. No discrepancy found.

**The commit delay** (`commit_delay_us`, `commit_siblings`; PostgreSQL's `commit_delay`). The
same properties run with the delay on (every group after the first waits for more,
`with_a_commit_delay_the_wal_acks_in_order_and_never_after_a_failed_fsync`): the wait is on the
WAL thread before a group is taken, so no ack can come before its group's fsync. The rule
(`Delay::after`) is a function of the group before (its size, its fsync's time), checked
against a table (`the_wait_is_the_delay_capped_by_the_fsync_before_once_a_group_held_commit_
siblings`: no wait under `commit_siblings`, the fsync before's time capped by `commit_delay_us`,
none for a zero wait). The writer's use of it is checked by the waits it begins and those that
run out (`leader0_commit_delay_waits_total`, `_waits_out_total`), not by elapsed time, so a loaded machine changes nothing (an earlier change's tests
measured time and failed on a loaded runner): a writer alone and a group under
`commit_siblings` begin none (the second found by cargo-mutants); under a queue the wait lets a
later append join the group, two groups without it; it ends once as many batches as the group
before held have come (failed first on a fixed wait, which at 4 writers cut the many-streams
benchmark's appends/s from 4.4k to 2.5k); and it runs out at the fsync before's time, not
`commit_delay_us` (an uncapped wait cut appends/s on tmpfs from 15.5-18.2k to 14.4-14.9k). `WalGate`
needs no change: the wait only delays the thread's intake,
which the model already takes in any order and at any time. Not run under shuttle (`model_shuttle`, the
delay off): shuttle's `recv_timeout` never times out, so the wait would be a deadlock there
that it is not on the real channel; with no wait to make the thread does not call it.

### The write gate: `WriteGate` (`crates/models/src/gate.rs`)

**Models.** Two nodes, each batch on both. A node's disk is a count of free units; a batch takes
one on each node that writes it (a duplicate takes none). A client's append is admitted at its
origin (`Gate::admit`, in `LocalNode::serve_write`) or refused while the gate is closed; the
origin writes, then sends the fresh replicate, admitted at the peer by the same rule
(`Node::replicate` with `fenced`); a refused one answers `Unknown` and the client retries.
Repair copies what the peer holds and the node lacks, waiting under the floor (half the
reserve: `Gate::repair`, which counts the copy as an admission, in `fetch_missing` and a hand-off's `replicate`). Batches expire;
retention needs headroom and frees what expired. Another writer on the volume takes units
(`Fill`); a node may crash once, losing what was pending.

**Abstracts away.** Segments and spares (a unit is what a write takes, a roll's segment
included), the memory half (it admits by the same rule on another measure and writes nothing),
more than two nodes, deletes (a rewrite in retention's pass), and a half it cannot measure: a
volume that says no size (0 blocks, a filesystem with no statfs, as LazyFS 0.3.0) is not known
(`volume_of`), that half stays open and `leader0_write_gate_unknown` says so (found by the Jepsen
suite, where a volume of 0 bytes closed the gate for good; not modelled: a measure the model
never lacks). Its checks: leader0-export's `disk::props_volume::a_volume_of_no_size_is_not_known` (the old `volume()` gave
`Some((0, 0))`), `gate::props::a_half_guarded_and_not_measured_is_unknown_and_open`,
`features/writegate.feature` (a node whose volume says no size takes appends and says so).

**Checks.** `NoSpaceFault` (no write finds the disk full), `AckDurable` (an acknowledged batch
is on both nodes until it expires), `OnlyNewWrites` (a step: the gate refuses only a client's
append or a fresh replicate).

| Config | Bound | Result |
|---|---|---|
| `MC_gate` | 4 batches, 5 units a disk, reserve 4, headroom 1, one fill, one crash | all hold, 19.8M states |
| `MC_gate_no_fills` | as `MC_gate`, no fill | all hold, 6.5M states |
| `MC_gate_open` (expect) | clients' appends not gated | `NoSpaceFault` fails |
| `MC_gate_uncounted` (expect) | what is admitted and not written not counted | `NoSpaceFault` fails |
| `MC_gate_replicas_open` (expect) | fresh replicates not gated | `NoSpaceFault` fails |
| `MC_gate_short_acked` (expect) | a refused replica counted as a copy | `AckDurable` fails |
| `MC_gate_repair_unbounded` (expect) | repair with no floor | `NoSpaceFault` fails |
| `MC_gate_refuses_all` (expect) | the gate refuses repair and retention too | `OnlyNewWrites` fails |
| `MC_gate_filled_past_margin` (expect) | the stated tolerance: another writer takes two units, past the margin between reserve and floor | `NoSpaceFault` fails |

**At the code.** `gate::props` drives `Gate` against a reference of the model's admission (with
pending bytes, the floor, the memory half); `node::props_gate` a client's append through
`serve_write` under and over each reserve, with `/metrics`;
`model_acked::under_the_write_gate_a_fresh_replicate_is_refused_and_repair_waits_under_its_floor`
the replicate, hand-off and repair paths. `writegate.feature` fills a node's disk (the
`lostwrites.c` shim with a size) until the gate refuses, and sees retention reopen it and
nothing acknowledged lost across a power cut.

**The log's room.** The same rule guards the segments the log's manifest has room for (36 held back,
18 from repair): the model with a unit a segment, which no other writer takes (`MC_gate_no_fills`).
What the writes pending may begin is counted from their bytes (`Gate::log_short`), which
`gate::props` checks against the same formula, not against a log. A retention pass copies before it
drops, so it makes only copies the log takes (`Gate::log_takes`), and a delete's rewrite what a share
of the room holds (`Gate::log_share`):
`model_followed::a_delete_in_a_log_near_its_room_reopens_the_gate_a_pass_at_a_time` (failed first: the
first pass filled the log to its last segment). An owner's append is admitted at the door
(`LocalNode::serve_write`, `Kind::Owner`), its copy at a peer under the floor's rule.
`model_acked::a_node_whose_log_fills_refuses_new_writes_and_is_not_fenced` fills two nodes' logs
through the client's path and failed first, the origin fenced by `local_failed`; in it a pass that
copies a stream's batches forward reopens the gate. `storage.feature` does it with processes, on one
node and on two.

**Not verified.** That the 36 segments cover what a retention pass copies forward before it drops
any: one that needs more makes none and drops nothing (docs/MEMORY.md, "A full manifest"). That the default reserve (two segments) covers what a pass writes on a given
disk: a retention pass's copies forward are bounded by `copy_ratio`, not by the reserve, and a
node configured to copy more than the reserve between passes can still fill its disk. Another
writer on the volume past the margin is the stated tolerance.

### The write-caching gate: `WalGate` (`crates/models/src/wal.rs`)

**Models.** Workers submitting their own batches one after another under write caching, and hold
scopes opened and ended among them (`Wal::hold`): the gate's mutex, then the log's; a batch that fits is written by the worker, one that rolls raises
the gate and is queued; with the gate up a batch is queued under the gate. The WAL thread: at the
top of its loop, with the gate up, the next queued batch, or lifting the gate when nothing is
queued; a blocking receive; retention jobs, which raise the gate before taking the log; queued
batches appended by the thread (which may roll). Slow steps (a roll, a retention job) hold the
log's lock. What the thread takes from the channel it holds in a queue per tenant (`Fair`,
byte-fair turns) and logs a tenant's head at a time, any tenant's: whose turn it is, and how
many bytes a turn takes, is `wal::model_fair`'s, not the model's. Each worker is a writer log,
and a log's batches are one tenant's.

**Abstracts away.** Payloads, the deferred fsync (short, under the lock only to begin and end
it), the sync past twice `flush_bytes` on the worker (bounded by `flush_bytes`), errors.

**Checks.** `InOrder` (each worker's batches reach the log in its submit order),
`NeverWaitsOnSlow` (no worker waits for the log's lock while a roll or a retention job holds it),
`Complete` (once nothing can happen, every batch is logged and every job ran).

| Config | Bound | Result |
|---|---|---|
| `MC_gate` | 2 workers x 2 batches, 1 job, any batch may roll, a job taken with batches held (`JobHeld`) | all hold, 2,384 states |
| `MC_gate_job_idle` | as `MC_gate`, a job taken only with nothing held (the code before `JobHeld`) | all hold, 2,064 states |
| `MC_gate_ungated` (expect) | the code before the gate: a worker rolls on itself | `NeverWaitsOnSlow` fails |
| `MC_gate_hold` | as `MC_gate`, with 2 hold scopes (`Wal::hold`) opened and ended among the workers, the thread, the rolls and the job | all hold, 24,306 states |
| `MC_gate_hold_queued_past` (expect) | a submit with the gate up queued while a scope's stash holds earlier batches (`join_stash` off) | `InOrder` fails |
| `MC_gate_hold_waits` (expect) | a scope's end with the gate up writes the stash itself (`queue_if_gated` off) | `NeverWaitsOnSlow` fails |
| `MC_gate_clear_early` (expect) | the gate lifted with batches still queued | `InOrder` fails |
| `MC_gate_clear_held` (expect) | the gate lifted with the channel empty and a batch held for its tenant's turn | `InOrder` fails |
| `MC_gate_any_held` (expect) | a turn takes any held batch, not the head of its tenant's queue | `InOrder` fails |

**Found.** Before the gate (an earlier change to an earlier change) a worker rolled the segment on itself under the log's
lock, and every worker that submitted meanwhile waited for the roll's syncs (and a zero-fill
with no spare), as it did for retention on the WAL thread (`MC_gate_ungated`). Test:
`wal::tests::under_write_caching_a_submit_never_waits_for_a_roll` (failed first: the submit
waited 129 ms of a 129 ms roll).

**A frame's batches as one group (`Wal::hold`, modelled before it was built).** Under write
caching each batch was a write of its own on its caller, a `pwrite` and the log's lock: at one
record a batch, `Wal::submit_as` was 17-19% of a replica's CPU (`Log::append_bytes` 13-14%,
`pwrite` 7-8%). A node's frame handlers (`AppendMany`, `ReplicateMany`, `ReplicateTimed`) now
poll their batches' first steps under a hold scope (`Wal::held`): every batch submitted while
one is open joins its stash, whatever the gate (`join_stash`: queued or written at once it would
go before the stash's earlier batches); when a scope ends what is held so far is written as one
group, each batch its own LSN, or, with the gate up or a stash that rolls, queued to the thread
behind what waits there (`queue_if_gated`: written by the scope's end it would wait for a slow
step). A stash takes at most what one group may (`room`): a batch that would take it past writes
it first (`a_stash_never_grows_past_what_one_group_may_take`, failed first: the log refused a
group of 51 MB, every batch of it failed); and each scope's end writes it, open scopes or not, so
overlapping frames do not hold acks (`each_hold_s_end_writes_what_is_held_so_far`, failed first).
Not modelled: overlapping scopes (the model opens one at a time; the shuttle run's two
appenders overlap theirs on the code) and the group's bound (the log's own). Without write caching a scope does nothing: the thread groups batches already. Tests:
`wal::model_hold` (a frame of 8 batches was 8 writes, failed first; across rolls in submit
order) and `wal::model_shuttle`, whose appenders submit in scopes too
(with `join_stash` taken out it finds a writer out of submit order). Single-record appends in the
perf gate's mesh (write caching): node CPU per message 7% lower from one producer, 13% from 16.

**A step does not stop the intake (`JobHeld`).** The thread stopped reading the channel once it
had a retention job, until the batches queued before it were logged: a tenant's batch that came
just after waited for another tenant's whole backlog, a group commit each, whatever the turns
(the fairness scenario on a loaded disk). It reads on: what came after the job takes its turns,
and the job runs once those before it are logged; a second job waits in the channel for the
first. The model takes a job with batches held too; its invariants hold.
`wal::model::a_tenant_s_batch_is_not_logged_behind_another_tenant_s_backlog_and_a_step` failed
first (logged after 586 batches of the neighbour's, against a quantum of 195).

**Early seals (service plan, stage 10).** `Wal::seal` is one more retention job in the model's sense (`Job`, `JobLog`, `Slow`: the gate is raised, the log is taken, a slow step runs): the model needed no change, and `MC_gate` covers it as it covers a copy or a drop.

**Byte-fair turns (service plan, X5).** The model was extended before the writer was: with the
queues per tenant, the gate's rule "nothing queued behind it" has to count what the thread
holds as well as the channel (`MC_gate_clear_held`), which the writer keeps by lifting the gate
only when its queues are empty. `wal::model_fair` checks `Fair` itself (every item out once, a
tenant's in its order, groups that fit and are full, two tenants with a backlog within a
quantum and a batch of each other), and
`wal::model::a_tenant_s_batch_is_not_logged_behind_another_tenant_s_backlog` the writer (failed
first on the writer that filled its groups in arrival order: the batch was logged after the
neighbour's whole backlog).

### The real threads under shuttle: `wal::model_shuttle`, `log::model_shuttle`, `node::model_shuttle`

**Checks the code, not a model of it.** Under `--cfg shuttle` (ci.yml's `shuttle` job; the
nightly's) the WAL's mutexes, channel and thread, and the storage log's `RwLock`s and LSN bounds,
are shuttle's (one `use` each, `crates/node/src/wal.rs` and `crates/storage/src/log.rs`; the
store's and the dedup window's in `crates/node/src/timed.rs`); the
tests run the real `Wal` and `Log` in a temporary directory under shuttle's random and PCT
(depth 3) schedulers. `wal::model_shuttle`: three writers, each its own tenant, pipelining four
batches of 100 to 1,700 bytes into 4 KiB of segment room (rolls every few batches), a caller
sealing and syncing (retention jobs, which raise the gate), and a reader; with write caching
and without. Its invariants are `WalGate`'s on the code: `InOrder` (a writer's LSNs in its submit
order), `Complete` (every batch acknowledged once, at its own LSN, and read back with its
bytes), and a reader finds every record below the end it saw. `log::model_shuttle`: an
appender's two groups against a reader (`read`, `read_payload_many`) and a `clear_cache`, the
cache holding every record, one, or cleared under the read: a record below the end a reader
saw is read back, the same. `node::model_shuttle`: two threads each `begin_local` two batches on a
real node (its dedup window's, store's and WAL's locks shuttle's). With dedup off, when no lock is
held from the look at a batch to its write, a batch sent on both is logged once; with a window, a
copy begun after the first was acknowledged is dropped, no event is dropped of both, and two
streams drop nothing of each other. A fifth of the schedules of the others: each opens a node.

| Bound | Result |
|---|---|
| 1,000 schedules a scheduler and test (PR), 20,000 (nightly); a fifth of them for `node::model_shuttle` | all hold |
| `**g = true` taken out of `Wal::submit_as` (a rolling batch that does not raise the gate) | `InOrder` fails: writer 0 at `[0, 7, 4, 8]` |
| `*g &= first.is_some()` as `*g = false` in `writer` (`MC_gate_clear_held`) | `InOrder` fails: writer 0 at `[0, 11, 3, 6]` |
| `next_lsn` published before the group's index entries and cache inserts (`Log::append_with`) | a reader finds lsn 0 gone below the end 1 |

**Not verified, and why.** `NeverWaitsOnSlow`: shuttle has no clock, and a caller that waits for
the log's lock waits correctly; taking `*gate.lock() = true` out of a retention job passes here
(`WalGate`'s `MC_gate_ungated` and `wal::tests::under_write_caching_a_submit_never_waits_for_a_roll`
cover it). Weaker orderings: shuttle runs every atomic as `SeqCst`, so a `Release` or `Acquire`
too weak is not found. The deferred fsync's deadline: shuttle's `recv_timeout` never times out,
so the flush runs from a `Wake`, a `Sync` job or the close. In the storage test no segment rolls:
the index write a roll hands off runs on an OS thread of its own, which shuttle does not run
(the segment log's model test and `SegmentRoll` cover the roll). Storage's locks under the
WAL harness are std's (the `cfg` is the crate's own tests'): the WAL test explores the hand-off,
the storage test the reads. In the WAL test the threads the log starts are real OS threads
outside shuttle, the preallocator (`Log::open`) and the index write each roll hands off
(`Log::roll`, `leader0-seal`): their interleavings with the WAL's are not explored, and a failing
schedule may not replay exactly.

**Why not loom.** loom 0.7.3 was tried first, on the same storage test: it ran a handful of
executions and missed the early-`next_lsn` publish above. Its DPOR checks a store against an
atomic's one last access (`rt/atomic.rs`, `last_dependent_access`), so a thread's own load before
its store (the append's `next_lsn()`, then `next_lsn.store`) hides another thread's load: a thread
doing `x.load(); x.store(1)` and another `x.load()` is explored once, and never sees 1. Shuttle,
whose schedules are sampled rather than reduced, found it.

### RPC frames: `rpc::props`

Frames of every kind with random ids and bodies, the stream cut into random reads: they read
back in order and end cleanly; cut inside a frame, the frames before the cut read back and the
read fails; any bytes read as frames or fail, never a panic. No bug found.

### A batch no segment holds: `node::props`

`a_batch_no_segment_can_hold_is_refused_and_the_node_goes_on` (segments of 16 and 64 KiB,
batches from 64 bytes under a segment's room to 64 over, keyed or not): a batch whose record,
with a replacement's key, fits the room is acknowledged, one that does not is `Rejected` by
the node a client sent it to and by a peer it is replicated to, the node never fences, and it
takes the next batch. Against the rule spelled out (`encoded_len` of the replacing key and
the batch), not against `Wal::fits`. `features/single-node.feature` holds the promise on a
one-node cell now, whose own bound is about half a segment (`Core::batch_most`). On three nodes, the release before acknowledged an event that no node held (SESSION-LOG
§8); no scenario here runs a peer's replicate of such a batch now, only this property does.

`a_retry_of_a_batch_stored_under_larger_segments_is_a_duplicate` (one case, not a property:
64 KiB segments, a 40 KiB batch from a client and one from a peer, the node reopened with
16 KiB segments): the size is checked only of a batch the node does not hold
(`Node::too_large`), so a byte-identical retry is a duplicate whatever `segment_size` is
now. It was `Rejected` before (the test failed first), which tells a client whose first answer
was lost that nothing is stored. `features/single-node.feature` has the scenario on a node
restarted with smaller segments (it failed first too, then on three nodes); it runs on a one-node cell now.

### The dedup window: `dedup::model`

Checks, records (what a replica or repair keeps) and clock ticks against a map of each id's
last-kept second. Without the cap dedup is exact (a duplicate iff kept within the window,
inclusive); at any cap it never claims a duplicate for an id not kept within the window, and
catches every id kept within `effective_window_s`.

**Found and fixed.** Past `max_entries`, `record` dropped the oldest quarter of the recorded ids
without shortening the window, so `effective_window_s` (`leader0_dedup_window_seconds`) kept
reporting ids as remembered that were gone, and could drop ids of the current second (the
check path keeps a second's ids: the cap is soft within a second). It now raises the window's
floor past what it drops, and never drops the current second. Test:
`at_the_cap_dedup_is_sound_and_keeps_its_effective_window` (failed first: an id recorded at 100
missed at 100 within a reported 0 s window).

**Found and fixed (a market's open).** At its own cap a stream's window lost a quarter of the
time from the window's start, not from its oldest id: a burst of seconds in a window of minutes,
on a real clock, stepped through seconds that held no id, a walk of every id under the node's
dedup lock each batch, about 20 batches before any id went, and the stream grew past its cap
meanwhile. It now cuts from the oldest second it holds, as the cross-stream cap does. And the
ids a stream's own cap drops within the window are counted, as the cross-stream cap's are
(`leader0_dedup_capped_ids_total{dropped="window"}`), and the stream named in the log. Tests:
`dedup::tests::past_its_cap_a_stream_drops_its_oldest_ids_at_the_next_batch_whatever_its_window`
(failed first: all 30 ids of 3 seconds kept at a cap of 10) and
`dedup::model::past_a_stream_s_own_cap_every_id_it_drops_is_counted` (failed first: none
counted); `features/dedup.feature`, "A burst past a stream's dedup cap shortens its window at
once" (failed first: none counted, and 4,000 ids kept at a cap of 1,000).

### The whole path: `crates/cluster/tests/sdk_model.rs`

A 3-node cluster on loopback, optionally one node down from the start until it joins and runs
a repair pass. Two producer replicas send events with dedup ids from a set of 24, a compacted
stream takes puts; then a reader from the beginning reads each acked id exactly once and each
writer in order, a reader that commits partway and resumes from the commit reads the rest
exactly, a reader at the end reads nothing, and `latest` is the newest value of every key. 256
runs of up to 24 steps.

**Found and fixed.** `Consumer::poll` (Rust and Go) returned no events whenever the batches it
fetched held none for the reader (a producer replica's copy whose events dedup all dropped, or
one the cursor was past), though it is documented as empty only when caught up: a reader that
reads until an empty poll stopped short (here: everything after b's copy of an event a sent).
It now reads on until events come back or no batch does. Tests:
`a_poll_is_empty_only_when_caught_up_even_past_a_batch_dedup_emptied` (Rust,
`crates/cluster/tests/sdk.rs`) and `TestAPollIsEmptyOnlyWhenCaughtUpEvenPastABatchDedupEmptied`
(Go); both failed first, reading only `t0`. And repair's dedup keys, above.

## Listing streams: `store::model_list`, `node::props_list`

| Property | Check | Bound |
|---|---|---|
| A node's list under a prefix is exactly the streams that hold a batch there, in order, once, at every page size: in RAM, in absorbed segments and out of RAM, after deletes and restarts; the nodes' own streams only under their own prefix | `store::model_list` (writes over three epochs of six streams, deletes, checkpoints with every stream evicted, crashes; every prefix and page size after every step, against the reference set) | 96 cases a PR |
| A summary that does not read makes the list an error, not a shorter list | `store::model_list::a_list_that_cannot_read_the_summaries_is_an_error` (failpoint) | one case |
| Paging through pages merged from any nodes' pages names every stream of every node once, in order; a page that says there is more gives a name to page from | `node::props_list` (1 to 4 nodes of up to 12 names each, pages of 1 to 4) | 256 cases |
| What a prefix stores on a node (`Store::stored`, the usage meter's sample) is the count and the bytes of its streams that hold something, each as `stream_bytes` gives it once loaded, with no stream loaded for the sample: in RAM, absorbed, out of RAM, after the stream's own retention, after the node dropped segments under a stream out of RAM, across restarts. The list agrees with it (a stream the node's retention emptied while it was out of RAM is not named) | `store::model_stored` (writes to five streams, stream trims, checkpoints with every stream evicted, crashes, drops of every sealed segment; five prefixes after every step). Failed first on a stub | 96 cases a PR |
| What the node's retention dropped under a stream out of RAM is neither counted nor listed | `store::model_stored::what_retention_dropped_under_a_stream_out_of_ram_is_not_counted_or_listed`. Fails on a sample that believes the summary, and on the list before this change, which named such a stream until something loaded it (the property test above reaches the case too rarely to be the check of it) | one case |
| A sample that cannot read a summary is an error, not a smaller total | `store::model_stored::a_sample_that_cannot_read_the_summaries_is_an_error` (failpoint) | one case |
| Each node answers for itself, the same on every node that stores the streams, only to a token that reads the prefix; a node that is down is a gap, not a zero; a gateway does not pass the request on | `props_list::every_node_says_what_a_prefix_stores_on_it_and_only_to_who_reads_it`, `props_gateway` | one case each |
| Two periods that meet count every record of a ledger once between them, in any order of reading; the newest sample of what is stored is the period's, and of two at one instant the one more nodes answered (the whole usage compared under a reordering; failed first on the audit of 2026-11-27's two samples of one millisecond); a record of format 1 counts its bytes as its wire bytes | `usage::props` in `private:crates/gateway` (up to 40 records, any cut, samples of 1 to 3 nodes of 3, records of both formats) | 256 cases |
| The same session appended whole, or as the client's encoded events, is the same logical bytes in its tenant's usage, and its own wire bytes (failed first: the encoded one was counted as its requests' bodies) | `model` in `private:tenant-suite/tests/gateway_model.rs` (ten turns of a growing context) | one run |
| A tenant's usage is what the door acknowledged and sent: once for a tenant of two tokens, not another tenant's, kept through a gateway's restart, split by period; no request reaches a ledger. An interval whose record was refused is lost and the next is recorded | `model_ledger` in `private:tenant-suite` (one node; the meter stepped by hand) | one run each |
| A token lists a prefix exactly when it reads every name under it | `node::props_tokens` (the request is in the table of every request's need) | as that test |
| The same, in the code, and an error only when as many nodes of one of the newest two lists were silent as a stream is sure to be on; nodes taken out and switched off end no list, nor does one that comes back with an old one | `node::list_streams::model_list_streams` (`Listing` over a cluster that takes the model's steps: six nodes, four streams, up to three lists, one to three copies); `props_list` in `tests/cluster.rs`; `features/list.feature` | 2,048 cases |
| A page says which node it is from, and one from another node than was asked is not its answer; a client is never told that or the lists of nodes | `proto` test, `props_list::a_client_is_not_told_the_lists_of_nodes` | one case each |
| On five nodes: every node gives the whole list, with one down; two down is an error (`frozen_peers_cost_a_list_*`), since a batch may be on those two alone; a deleted stream and one past its age limit are not named | `props_list` in `tests/cluster.rs` | one run each |

The ledger has no protocol model either: its one protocol step is an append under the batch identity rule, which `crates/models/src/mesh_a.rs` covers (`MC_dedup`); the rule added here is the absence of a step (a failed record is never re-sent as another), which the door's model test checks.

No protocol model, and why: a list is a read of each node's own state, merged by a pure function
of the answers. It promises no snapshot (a stream created or deleted while a caller pages
may or may not be named), so there is no invariant over interleavings of lists with writes
beyond "a stream that holds something throughout is named", which each node's answer gives
by itself: the streams in RAM are looked at before the summaries, a stream leaves RAM only
after its summary is written, and one that wakes keeps its summary (`model_list`'s evictions
between every step).


## Consumers and positions: `Positions` (`crates/models/src/consumers.rs`)

**Models.** A reader committing positions 1, 2, ... through any node (`commit_position`: a
keyed batch in that node's `__positions` writer log), replication and repair bringing each
commit to every node in any order, each node serving per key the newest value it holds
(`apply_compacted`); and a consumer reading one writer log by cursor, failing over between nodes
that hold different parts of it (`Store::read_cursor` stops at the first batch the node lacks;
`Consumer::take` advances past each batch).

**Abstracts away.** Payloads, several groups and streams (keys are independent), several
writer logs in one stream (`read_cursor` handles each log on its own), retention, max_bytes
(a poll returns any number of batches).

**Properties.** `ServesNewestHeld` (a node serves the newest commit it holds), `NoRegression`
(a node's served position never goes back; temporal), `NoLossNoRepeat` (a consumer failing over
reads each sequence once, in order, none skipped).

| Config | Bounds | Distinct states |
|---|---|---|
| `MC_positions` | 3 nodes, 3 commits | 33,900 |
| `MC_cursor` | 3 nodes, sequences 0..4 | 144,495 |
| `Nightly_positions` | 3 nodes, 4 commits and sequences 0..1 together | 15,173,327 |
| `MC_positions_lsn` (expect) | newest by LSN: `ServesNewestHeld` fails | |

**Found and fixed.** A compacted stream kept, per key, the value logged last on the node. Each
node logs commits in its own order, so a node that got commit 2 by replication and commit 1 by
repair served commit 1: a reader failing over there re-read what it had committed past
(`MC_positions_lsn`, 3 steps), and producers' compacted state could differ by node. The newest
value is now the last in read order, (event time, writer, epoch, seq), the order every node
with the same content agrees on; a position commit carries the commit time, increasing on each
node. Snapshots are format 2 (`PCS2`, with each key's read order); format 1 (`PCS1`, written only
before this change) is refused naming its format (`node::props_snapshot`). Test: `a_node_that_gets_two_commits_newest_first_serves_the_newest`
(failed first: it served `(a, 5)` while holding `(a, 9)`).
Known ceiling: two commits through two nodes closer together than the nodes' clock skew may
keep the earlier one (an order from the reader would remove it).

### Where a group resumes: `Resume` (same file; modelled before it is built)

**Models.** One group's commits of one log's position (`Client::commit`, `commit_position`)
and one explicit rewind to the start, each a request any node may process on time, late, or
a second time at another node (a retry), each node stamping it by its own clock (which may run
ahead: skew); replication and repair bringing each record to any node; an ack once a record is
on 2 of 3 nodes; the reader restarting (what it had in flight lands later, unacknowledged) and
resuming from what the nodes it reads hold (`Start::Committed`). Which commit is newest is the
switch `Rule`: today's node time; A, `max_merge`, the max by (generation, position), a rewind
raising the generation, no clock; B, `reader_time`, a per-group counter the reader sends.

**Properties.** `NoRewind` (a reopen never resumes below a position acknowledged since the
group's last rewind) and `RewindKept` (once a rewind is acknowledged, a reopen never resumes
above what the group committed since: a stale commit does not undo it).

| Config | Bounds | Distinct states |
|---|---|---|
| `MC_resume_max_merge` | 3 nodes, 3 requests (positions 1..2, a rewind), 2 reopens, a retry each | 3,275,345 |
| `MC_resume_reader_time` | the same, the reader's counter durable across its restarts | 3,242,321 |
| `MC_resume_node_time` (expect) | today's rule, the quorum read the SDKs make: `NoRewind` | |
| `MC_resume_max_merge_no_generation` (expect) | A, a rewind no generation: `RewindKept` | |
| `MC_resume_max_merge_one_node` (expect) | A, a reopen reading one node: `NoRewind` | |
| `MC_resume_reader_time_unrecovered` (expect) | B, the counter from 0 at a restart: `NoRewind` | |
| `MC_resume_reader_time_from_read` (expect) | B, the counter from the commit resumed from: `RewindKept` | |

**Counterexamples.** Node time (Jepsen's cursor workload, kill only: a group resumed at 15
after 18 was acked): commit 1 is delayed (or retried), commit 2 lands on node A and is acked;
the late commit 1 lands on A after it, stamped later, and wins; a reopen resumes at 1. One
node: commit 1 acked on A and B, a reopen reading C (behind) resumes at 0; every rule needs
the reopen to read 2 of 3 nodes and keep the newest by the rule, as `Client::end` does. B from
the read: commits 1 and 2 (counters 1, 2) land unacked on A and B, the reader restarts and
reads A and C (counter 1), and its rewind takes counter 2 again: the stale commit 2 ties with
it and wins by writer.

**The code.** The reopen reads 2 of 3 (`quorum_read`): the Rust SDK's `Client::position`
asks as many of the nodes the client was given as meet every two copies (`n - min(n, 2) + 1`,
as `Client::end`: `n - 1` of `n`, what meeting two copies takes, not a majority) and keeps the
newest by `newest_position`; the Go SDK's `Client.position` alike. A node answers
`Control::Position` with its record's order (`ControlResp::Cursor`'s `order`,
`apply_compacted`'s (time, writer, epoch, seq); peer protocol 8). An order says only that its
node is of 8, not that its record is newer than one a node of 7 answers without it (a node
just restarted into 8 is the one behind): with any answer of 7 among those that hold a
position, a reopen takes the first asked's (the stream's preferred node's, as before); by
order only when every one says it. The guarantee holds when a commit is acknowledged on two
nodes (the node's own records go to `1 + targets(POSITIONS)` nodes: `target_copies` 2 or more
in two failure domains; else on the committing node alone, and the read can miss it, as one
node's could), and when `n - 1` nodes answer: with fewer up the reopen reads on from those
that answer, the newest of them, no worse than one node's read (the Rust SDK warns; the Go
SDK logs nothing), rather than fail every reopen. The gateway's frames
door answers a tenant's `Position` by the same read (it is one node to its tenants, as for
`Latest`); its HTTP door reopens through the SDK. Tests: `props_latest::a_reopen_keeps_*`
(against a reference), `props_latest::a_group_reopens_at_a_commit_its_preferred_node_missed`,
the Go SDK's `TestAGroupReopensAtACommitItsPreferredNodeMissed`, `node::props_metrics::
a_position_is_answered_with_the_order_its_node_keeps_it_by`, the wire's
`a_position_says_its_order_*`, `props_latest::a_reopen_joins_the_answers_of_nodes_before_rule_a_*`
(was `a_reopen_takes_the_preferred_node_s_answer_*` before an earlier change), `props_latest::a_reopen_reads_on_*` (5 nodes, 2 down),
and `features/cursor.feature`'s reopen through a node that missed the commit.

What `MC_resume_node_time` shows: with the node-time rule the quorum read removes the one-node
failure (a node behind answering alone) but not `NoRewind`: a late or retried commit stamped
after an acknowledged one is the newest everywhere, on every node read. The code keeps rule A
(`max_merge`) since peer protocol 9.

**Rule A in the code.** A `__positions` record of format 2 (`POSITION_FORMAT`,
`encode_position`) says its generation and the events its readers missed (`ChunkedRead`, below);
another format is refused, naming it (`decode_position`), and so is the start of a group that has
one (`a_group_of_an_older_position_is_refused_*`). A node keeps the join of a
key's records (`apply_compacted`, `join_positions` in `crates/wire/src/cursor.rs`, Go's
`joinPositions`): the higher generation's whole; of one generation, per writer log the further
of where each record reads it from (the SDK's `position`: its entry; one it does not name is
read for good below a later epoch's fold mark, else at its start), in its normal form (`normal`:
no log below its writer's floor, no `FOLDED` below the mark, none at its start above it). That is
`ResumeEpochs`' `ImplicitBelow` (`MC_resume_epochs_implicit` and, with both lower epochs folded,
`MC_resume_epochs_implicit_both_folded`: the SDK's own record, read through `position`), the same join as `FoldedEntries` with a folded epoch below the mark read as
`FOLDED` without its entry, as long as the mark stands above it, which the SDK's fold keeps; so
the fold is unchanged. What the model takes as given, the code's tests carry: a fold names every
epoch below its mark it has not read to its end, at its start too (the SDK's
`a_fold_reads_on_from_where_the_cursor_stood_*`: a fold changes where a log is read only to
`FOLDED`, and only for one at its end on every node; `a_fold_names_an_older_epoch_*`), and a
stored normal form joins as the raw records would (the lattice laws, a join's result joined
again). The join is a pointwise max, so every node keeps the same in
whatever order replication and repair bring the records, and the SDKs' reopen joins its nodes'
answers of the highest generation (`newest_position`, Go's `newestPosition`). `Control::Commit`
carries the reader's generation and `ControlResp::Cursor` answers a `Position` with its record's.
A rewind (`Client::rewind`, Go's `Client.Rewind`, the HTTP door's `?rewind=true`) commits the
group's generation plus one, as the model's `Rewind`; a client learns the generation from its
reopen, or from a read before its first commit, so a plain commit after another client's rewind
is ignored until it reopens (`RewindKept`). Tests: `cursor::props::the_join_is_commutative_*`
(arbitrary records, `FOLDED` among them) and `one_reader_s_commits_join_to_its_newest_in_any_order`
(a reader's commits under the SDK's fold, NameUnread among them, joined in any order and any
subset with the newest: NoRewind, NoSkip, NoResurrect); `node::model_positions::a_node_keeps_the_join_*`
(any arrival order, against the join; fails with the node-time rule) and
`a_position_of_format_2_reads_and_another_is_refused_naming_it`; the Rust SDK's `props_latest::a_reopen_keeps_the_join_*`,
`a_reopen_joins_the_answers_of_nodes_before_rule_a_*` and `props::a_rewind_is_the_next_generation_*`;
the Go SDK's `TestARewindIsTheNextGenerationAndALateCommitDoesNotUndoIt` and
`TestAJoinKeepsAFoldedLogReadAndAnUnreadOneNamed`; the door's
`http::model::a_late_commit_through_the_door_*`; `features/cursor.feature`'s late commit and
rewind with a reader from before it, each across a node restarted, on one node (a late commit
through another node has no scenario here: Rule A across nodes is the model's alone).

**Not verified / ceilings.** A rewind whose call failed may take effect later, as any failed
write (no reopen while one is in flight). More than one group or rewind; more than one log
is `ResumeLogs`, below. A log `forget` dropped (retention took all of it) can come back from an older record of
the generation: its bytes are gone, so it costs a slot of the cursor, not a read. A client
given fewer of the cluster's nodes than it has reads a majority of those it was given (a
commit's two copies may both be on nodes it was not given).

### A position over several logs: `ResumeLogs` (same file)

**Models.** Rule A once a group's position is a map of logs, within one generation: a cursor
over two epochs of one writer (the older read to its end at 2, the newer to 1), each commit
the whole cursor, the older epoch folded once read to its end (the cursor's fold); records
processed and replicated in any order, late and again; an ack on 2 of 3 nodes; two reopens
from 2 of 3 nodes, what was in flight landing later. The switch `Join` is how a reopen (and
the compaction of `__positions`, the same join) combines records: `LogFloor`, per log
`(writer, epoch)` the max seq and per writer a floor epoch, the logs below it dropped;
`WriterMax`, per writer the max `(epoch, seq)`; `LogRemove`, per log the max seq, a fold
removing the log; `Sum`, the one record of the highest sum of seqs (a scalar progress).

**Properties.** `NoRewind` (per log, a reopen never resumes below what an acknowledged commit
said), `NoResurrect` (a log an acknowledged commit folded is never read again) and `NoSkip`
(a log is taken as read to its end only once the reader folded it).

| Config | Bounds | Distinct states |
|---|---|---|
| `MC_resume_logs` | `LogFloor`: 3 nodes, 4 commits, 2 reopens | 3,650,642 |
| `MC_resume_logs_writer_max` (expect) | `WriterMax`: `NoSkip` | |
| `MC_resume_logs_removed` (expect) | `LogRemove`: `NoResurrect` | |
| `MC_resume_logs_sum` (expect) | `Sum`: `NoResurrect` | |
| `MC_resume_logs_sum_no_fold` (expect) | `Sum`, no fold: `NoRewind` | |

**Counterexamples.** Writer max: a commit naming the newer epoch (`{old: 1, new: 1}`) stands
for the whole writer, so a reopen takes the older epoch as read and skips its rest. Removed: a
fold's record and an older one still naming the older epoch at 1 meet in a reopen, and the
union reads it again. Sum: two reader incarnations read the logs in different orders; a late
commit of the first, ahead on the older log and of an equal or higher sum, lands after the
second's acknowledged commit, ahead on the newer log, and wins; a reopen resumes the newer log
below its acknowledged seq. It
fails whichever way ties break (to the record sent first, as today's tie-break by the node's
time picks a late one, or to the last): a scalar orders one reader's path, not two.

**Three epochs: `ResumeEpochs`** (same file). The SDK's fold (`fold`, CursorBound's NameUnread)
folds an epoch read to its end while a lower one is still read, so a cursor can be
`{(w, e0, 1), (w, e1, FOLDED)}`. Three epochs of one writer (e0 and e1 end at 2 and may fold,
e2 read to 1), read in any order, each folded at its end whether or not a lower one is; records
late and again; reopens from 2 of 3 nodes. The switch `Mark` is how a commit writes the writer
into its record: `FoldedEntries`, a floor at the lowest epoch not folded, and every folded epoch
at or above it kept as an entry at FOLDED, which wins the per-log max (the join: per log the max,
per writer the max floor, the logs below it dropped); `Removed`, the same floor with a folded
epoch above it removed; `AboveFolds`, the floor above the highest folded epoch, an unfinished
lower one dropped with it; `ImplicitBelow`, the SDK's record as `fold` writes it (every epoch not
folded named, the highest folded one named at FOLDED as the mark, the folded ones below it
removed) joined by reading each record through `position()` (an epoch not named below the
record's mark reads FOLDED) and taking per log the max (`join_positions`): `FoldedEntries` with
its entries implicit, the same states at `E_END` (e0 and e1 end at 2: folding both takes six
commits, past the four, so no record there drops a folded epoch below its mark, and the implicit
read is never asked: the diff's mutants of `ResumeEpochs::resumed` found it, its read turned off
missed). At `E_END_SHORT` (every epoch ends at 1) both fold within the four commits, the mark at
e1 with e0 dropped below it, and e0 still named at its start below e1's fold (NameUnread);
`BelowUnread`, that record read without `position()`'s rule (an epoch not named reads at its
start), fails there: the read is needed.

| Config | Bounds | Distinct states |
|---|---|---|
| `MC_resume_epochs` | `FoldedEntries`: 3 nodes, 4 commits, 1 reopen | 8,104,119 |
| `Nightly_resume_epochs` | the same, 2 reopens | 32,172,140 |
| `MC_resume_epochs_implicit` | `ImplicitBelow`, 1 reopen | 8,104,119 |
| `Nightly_resume_epochs_implicit` | the same, 2 reopens | 32,172,140 |
| `MC_resume_epochs_implicit_both_folded` | `ImplicitBelow`, `E_END_SHORT`, 1 reopen | 6,163,191 |
| `MC_resume_epochs_below_unread` (expect) | `BelowUnread`, `E_END_SHORT`: `NoResurrect` (e0 folded, dropped below e1's mark, read again) | |
| `MC_resume_epochs_removed` (expect) | `Removed`: `NoResurrect` (a record from before e1's fold, naming it at 1, meets the fold's in a reopen) | |
| `MC_resume_epochs_at_mark` (expect) | `AboveFolds`: `NoSkip` (e1 folded while e0 is at 1: e0 taken as read) | |

**Not verified / ceilings.** Two writers and a `forget` of a log retention removed (the floor
covers a forget as it covers a fold; an entry brought back for bytes already gone costs a slot,
not a read); the floor's growth with dead writer names (dropped once retention removed every
log of the writer: not modelled).

## Live subscriptions: `LiveFeed` (`crates/models/src/livefeed.rs`)

**Models.** A live feed's member on one node (`many_feed`, a feed of several streams; the feed
of one stream by the node's log, `push_loop`'s, is gone with `PEER_PROTOCOL` 6), for one writer
log whose batches become durable there in any order: `Store::live_start` (the start position,
and the end of the log's run below it), the answer that confirms the start before anything of
the member is sent, `feed_read` reading the durable order from the start, `in_log_order` holding
a batch until its predecessor came, and the reader joining the log at the first batch it sees
(the model's client side, which holds batches out of order: the client that did so, `client::
Subscription`, went with the log feed; `Many` takes each log as the node sends it, in order).

**Abstracts away.** Several logs and streams (each log is handled on its own), retention during
a feed, `max_bytes` paging of `tail`, the wake-up (`Notify`) between appends and the feed (the
feed re-reads from its position on every wake-up, so a late wake-up only delays it).

**Properties.** `InOrder` (the client delivers consecutive sequences) and `NothingStuck` (once
every batch arrived and the feed caught up, nothing is held on either side and every batch made
durable after the member's add was answered was delivered: the start point is confirmed).

| Config | Bounds | Distinct states |
|---|---|---|
| `MC_livefeed` | 5 batches, any durable order, subscribe at any point | 10,461 |
| `Nightly_livefeed` | 7 batches | 906,177 |
| `MC_livefeed_skip` (expect) | the feed before the fix: `NothingStuck` fails | |

**Found and fixed.** The feed skipped batches made durable before it started, including ones
behind a gap in their log. When the gap filled, it pushed the gap's batch, skipped the next
(durable before the start), and pushed the one after; the client, which takes a log in
sequence from the first batch it sees, held that one and every later batch of the log for good.
A node makes a log durable out of order whenever a producer has several batches in flight
(the SDK keeps up to 128) or repair fills a hole. Now a batch durable before the start that follows the
gap is pushed in sequence. Test: `a_live_feed_that_joins_behind_a_gap_delivers_everything_after_it`
(failed first: the feed stalled after batch 2).

## The gateway: `frames::props`, `props_gateway`

| Property | Check | Bound |
|---|---|---|
| A hello is a tenant exactly when it carries that tenant's token: not the nodes' token, not a hello that claims to be a node, not bytes that are no hello | `frames::props` (1 to 3 tokens over a two-letter alphabet, any string tried) | 256 cases |
| A config that would not confine a tenant does not open a gateway | `frames::props` (each way, by example) | one case each |
| With `forward_tokens` the nodes see each tenant's own token through either door, and without it the gateway's alone; a forwarded token reaches only what the nodes' scope of it lets it (hostile: a tenant the nodes scope tighter than the gateway); each job of `node_tokens` presents its own, and the share links' token reads no stream outside its scope through any link and writes nothing (hostile); a token of `node_tokens` that is empty or a tenant's is refused, and `forward_tokens` beside the Kafka door; one client a forwarded token, `FORWARDED` at most; a Durable Streams stream is created, appended, read and deleted with the tenant's token, and only where the nodes' scope of it lets it (hostile), and a writer's appends to a stream a reader's request took over reach the nodes with the writer's token; an MCP task is the tenant's (its cancel and its end past the TTL too), and one driven again the re-driver's, which writes nothing else, and takes no task over where the nodes keep it from the tasks' streams (hostile) | `model_tokens`; `leader0-durable`'s `model`, `leader0-agents`' `tasks::model` (a real node behind a relay that keeps each connection's hello token and counts what each token sends, `testkit::seen_by`, `sent_by`; each fails on the code before) | one run each |
| A stream's first node is one of the nodes and the same for every gateway | `frames::props` | 256 cases |
| Through a gateway: an append is acknowledged on two nodes and read from each; a retry through another gateway is stored once; every request outside the tenant's prefix, about no stream, or of a node is refused before a node sees it, and so is an owner's (`Promise`, `Own`: `frames::props`, a gateway with no node up); a tenant over its rate waits, then is told to retry, and stores nothing meanwhile; with a node down the next is asked, with none up the tenant is told | `props_gateway` in `private:tenant-suite/tests/gateway_frames.rs` (3 nodes over TCP, real gateway) | one run each |

| A key's answer is served for `KEY_TTL` from when it was asked for and no longer; of two answers the one asked for later is served, whichever arrived first; the cache holds its bound, letting go of the key asked about longest ago | `frames::props` (6 keys, 0 to 40 answers, a bound of 1 to 4) | 256 cases |
| A node tells what a key opens to the cluster's token and to a peer, to no scoped token and no key, the key presented as its token (`Control::Scope`) or by its tenant, id and digest (`Control::ScopeOf`, a share link's), by one rule; nothing for a revoked key or a wrong secret; on a copy not confirmed within the lease, that it cannot say, which is an error and not "no such key" (`Plane::said`; `tenants::model_lease` has the three answers by example); "no such key" only from a copy confirmed after the question came, which the node confirms first: a copy confirmed before the key was issued tells the key as good once confirmed, and a node with no log to confirm it with cannot say (`KeyLease`, CheckNo) | `node::props_tokens` (one node with its own log for the no; the test fails on the code before CheckNo) | by example |
| A node's no ends the gateway's question (it is said only from a copy confirmed after the question came): with two nodes that never answer, a bad key is answered in one node's time, not three; a node that knows no leader says at once that it cannot say, and one that does waits `SAY_NO_MS` (500 ms) at most to confirm | `frames::props`, `node::props_tokens` (each fails on the code before: 2.0 s, 5.0 s) | by example |
| One question is in flight for a key however many requests come with it, and 256 (`ASKS`) over all keys; an answer is held from the time its question was put | `frames::props` (50 requests of one key; 2,048 keys, 8 a gate) | by example |
| A tenant's limiter is kept while the rate the nodes report stays, and made again when it changes; another tenant's is its own | `frames::props` | by example |
| Through the frames door a key opens its tenant's prefix as issued, at its class's rate as that changes; revoked, it is refused at a new connection, at an open one's next request, and its running feed ends; with no node to ask it is told so (an append `Unknown`); a config's token goes on | `props_gateway` in `private:tenant-suite/tests/gateway_frames.rs` (3 nodes with the control plane, a relay that ends) | one run |
| At the HTTP door the same, with 403 outside the prefix, 401 once revoked (a kept connection and a running tail too), 429 over the rate, 503 with no node to ask, and the key's tenant metered to its ledger | `http::model` in `private:crates/gateway` (one node with the control plane) | one run |
| A live read asks whether its tenant reads on (`Http::still`: its key taken, its share link not expired) before every read and wait: a tail, an export, a Durable Streams SSE response and long poll, and every read through `read_as` (an A2A stream). Revoked, it ends at its next read, the event after it sent to none | `http::model`, `durable::model`, `a2a::model` (a key no node takes, an expired link; the last two fail on the code before), and `features/clients.feature` (a tail, an SSE read and an A2A stream end within 30 s of the operator's revocation) | by example |

The gateway's own state is the answers it remembers of keys, and its rule (`KEY_TTL`) is in
`KeyLease` (`GwAsk`, `GwTake`, `GwBounded`, and `NoFalseNo`: a node tells the gateway a
key is bad only when it is). That its client is told the two apart (503, 401) is checked by
`node::props_tokens` and by `features/control.feature` (two of three nodes frozen: 503, and
401 at no time, with the key used before the freeze and with the key issued just before it). Nor does
it model how many questions are in flight: they change no answer (`props` in `private:tenant-suite`, above). Beyond that, no protocol model, and why: the gateway adds no rule to the protocol and keeps no state. An
append's bytes pass unchanged, so the batch identity rule and its retries are
`Replication`'s as they are (a gateway is one more client that retries the same bytes on
another node); what a tenant may ask is a pure function of its token and the request,
checked in one place, as on a node (`node::props_tokens`). What is new is which requests
are refused, and that is checked by sending each kind.

Not verified: the gateway under Kani (it decodes a hello and a control request with
serde_json, which Kani does not finish, as the mesh's codecs); the feed relay's memory
beyond the connection's meter (`rpc::props`).






## Reads from a time over HTTP: `http::props`, `model` in `private:tenant-suite/tests/gateway_model.rs`

`?from_time=` (microseconds since 1970) on `GET /events` and `/tail` is the SDKs' seek
(`Start::Time`, the Go SDK's `AtTime`): the door asks enough of the stream's nodes
for a cursor at the first batch logged at or after the time (`Client::cursor_at`), floored to
the millisecond the nodes log at, and reads from that cursor as from one a client gave.

| Property | Check | Bound |
|---|---|---|
| Any count of microseconds as digits is that time's millisecond; anything else (a sign, a fraction, an exponent, past u64, nothing) is no time | `http::props::a_time_is_microseconds_as_digits_and_anything_else_is_none` | 256 cases |
| A read from a time, then on from its position, gives what the SDK's own seek over the same stream reads, at every time: 0, before each burst of events, after the last, `u64::MAX`; a tail from it sends the same first; the CLI's read the same; a tail that reconnects with `Last-Event-ID` goes on from it, not from its time; a share link reads from a time; what is not a time, a time with a cursor, a time on an owner's read are 400; another tenant's stream is 403 before any seek | `model::reads_and_tails_from_a_time_start_where_the_sdk_s_seek_starts` (three in-process nodes) | 6 times, by example |
| The CLI's tail asks from the time once, then from each page's position | `model::the_cli_s_tail_connects_again_from_the_last_page_it_printed` | by example |
| Each seek counts against its tenant's rate and reads (`SEEK_BYTES`), a read from a cursor neither; a tail takes its place before it seeks; a tail's from_time is checked though Last-Event-ID wins over it | `http::model::a_seek_counts_against_its_tenant_s_rate_and_reads` (one node) | by example |
| The SDKs' reads and tails start from a time, and a tail that drops resumes from its page | `test/client.test.js`, `tests/test_client.py` (each SDK's fake door) | by example |
| With real processes: from a noted time with a node killed; a refusal; a stream whose head retention dropped (from 0 and from before the head: the first event kept; from a time after it: only what came since) | `features/from-time.feature` | 15 and 18 requests |
| The node's seek (`Store::cursor_at`) over random writer logs, some stopped, at every time: per log the first batch logged at or after it, else the log's end, as a scan of everything says, as written and after a restart (each log's newest time rebuilt from its segments' in the summary, `summary::rebuilt_newest`); as written, no absorbed segment read past the one holding the last log's first such batch (a log whose newest batch is older, `Log::newest`, is not waited for) | `store::tests::props_seek` | 64 cases of up to 48 batches in 3 logs |

No protocol model of its own, and why: nothing new passes between processes. The seek is the
SDKs' (`StartTime`, `crates/models/src/start_time.rs`), and what follows is a read from a cursor (`Positions`, `crates/models/src/consumers.rs`).
No Kani proof: the new decoder is `from_time_ms`, digits to a number, which the props check
over any string.

Not verified: the time is when a node logged the batch, not the event's own time
(`time_us`): an SDK writer's event times are its own, and each node logs a copy at its
own moment, so two sets of nodes may start a few milliseconds apart (as the SDKs do). An owner's read
takes no time: it reads from a sequence number (`from`). What a seek costs the node is bounded
by what follows the time, but not for a log out of order (copied forward, landed late):
`Store::cursor_at` takes its lowest sequence at or after the time, so a stream holding one is
scanned to its end, the sealed segments that may hold such a batch on disk and the batches in
RAM under the store's lock, as before. Nor, once its stream has been out of RAM or the node
restarted, for a log that stopped in a segment holding a later batch of another, to a time
before that batch: the summary keeps no log's own newest time (version 9 reads it, and none is
written, so a node can still be rolled back), and what is rebuilt from its segments' is that
batch's. A log packed with no segment left rebuilds 0, and the seek takes it at its end; the
scan does not read packed batches either. A dormant stream is woken. The door charges each
seek a fixed price (`SEEK_BYTES`) of its tenant's rate and reads, a share link's too.

## The tenant's clients: the SDKs' model tests, `cli::props`

The TypeScript SDK (`private:clients/typescript`), the Python SDK (`private:clients/python`) and `leader0`
(`private:crates/cli/src/lib.rs`) are clients of the HTTP door: they add no rule to it. What
they add is a loop each: a tail that connects again from the last page it gave, and a
retry of what is safe to send again.

| Property | Check | Bound |
|---|---|---|
| Whatever the order of appends, reads, dropped tail connections and tail messages cut in half: a reader and a tail each get every stored event once, in order; an append the door refuses with 429 is stored once; an append whose answer is lost (a 503 after storing, a reset after storing) is stored once and its caller is told | `test/model.test.js`, `tests/test_model.py`: a seeded random run against an in-process door (`test/fake.js`, `tests/fake.py`), the reference the list of what the door stored | 40 seeds of 60 steps each, a language |
| An event stream cut anywhere, inside a character too, gives the same messages in order, and half a message is none | `cli::props` (up to 8 messages with ids, comments and error events, up to 6 cuts); `sse` in `test/client.test.js` (every cut of one stream) | 256 cases; every cut |
| `leader0` against three in-process nodes: a session appended from files reads back whole, from a position, lists past a page, deletes, usage, each refusal's status; a tail's reconnects ask from the last page printed; TLS with a CA of its own and not without it | `model` in `private:tenant-suite/tests/gateway_model.rs` (by example) | one run each |

No protocol model, and why: no protocol between processes is added. A tail's resume is the
door's own rule (a page's cursor is the position after it, `http::props` and the door's
`model`), kept by one variable in one loop; the append retry is a rule about one status.
The interleavings there are (a connection dropped at any byte, an answer lost after the
event is stored) are what the model tests draw.

Not verified: the fake doors are not the real one (the acceptance scenarios in
`features/clients.feature` run each client against real nodes and the gateway, by example);
the SDKs on the oldest runtimes they name (CI runs the runner's `node` and `python3`); a
tail's 45-second silence rule at its real length (tested at 30 to 50 ms); the declarations
in `index.d.ts` against `index.js` beyond a typed caller compiling (`test/types.ts`); the
formal-coverage gate does not reach the TypeScript or Python SDKs (it reads
`private:crates/{storage,wire,node,cluster,gateway}/src` and `private:clients/{rust,codec}/src`).

## A stream's digest: `chain::props`, `model` in `private:tenant-suite/tests/gateway_model.rs`

The rule is the design notes: a SHA-256 chain a writer log, a root over the logs sorted by
writer and epoch (`private:crates/gateway/src/chain.rs`).

| Property | Check | Bound |
|---|---|---|
| The rule gives the published vector (computed apart from the code, with Python's `hashlib`) | `chain::props::the_rule_gives_the_published_vector` | by example |
| A digest of any prefix of each log verifies against the whole stream, new logs and another interleaving too; the verifier is done exactly once every covered event was read (where `leader0 verify` stops) | `chain::props` (up to 3 logs of up to 5 events, a second stream of new logs) | 256 cases |
| The order the logs were read in does not change the digest | `chain::props` | 256 cases |
| Any edit of a covered event's bytes or sequence, a drop, or two events of a log swapped fails | `chain::props` | 256 cases |
| A head comes back from its lower-case hex, and any other string (upper case, a sign) is no head; a digest not its logs' root, or naming a log twice, is refused; a log read short says how short | `chain::props` | 256 cases; by example |
| The door's digest of a stream past a page of reads verifies with `leader0 verify` after the stream grew, its position reads on from it; an edited head with its root recomputed, a wrong root, and a writer log with one event changed (a client's log under its keys, posted to a second stream) do not, each for its reason | `model::a_digest_from_the_door_verifies_as_the_stream_grows_and_not_once_changed` (three in-process nodes) | by example |
| A digest reads a bounded prefix (what it read verifies, its position reads on) and holds a tail's place: none free is 503 | `http::model::a_digest_reads_a_bounded_prefix_and_holds_a_tail_s_place` (one node) | by example |
| `leader0 verify` stops once every covered log was read, on a stream with no end; a page event with no log, sequence or body fails it | `model::the_cli_s_verify_*` (a fake door) | by example |
| The same with real processes: a node killed after the digest was saved; a log with one event changed, and a forged head | `features/digest.feature` | 140 requests; 40 twice |

No protocol model, and why: the digest adds no message between processes. The route is one
read of the stream through the door's `read_as`, and `leader0 verify` another; neither keeps
state across requests. No Kani proof, and why: nothing new decodes bytes; the digest file and
the door's pages are JSON read by serde, and a head's 64 hex digits by `unhex`, covered by
`chain::props`.

Not verified: SHA-256 itself (ring's); a digest across retention (a log whose first events
were trimmed no longer starts with them, and `leader0 verify` says so: it is not a promise).

## Recovery: `store::model_replay`, `store::props_recovery`, `node::props_recovery`

| Property | Check | Bound |
|---|---|---|
| A replay that reads the index in chunks of 1 to 8 records (the sealed segments a chunk ends past leave RAM before the next) answers as one that keeps the whole log in RAM, and its totals and frontiers are the live store's; from nothing and from a checkpoint taken on the way; with batches of 3 writers in any order of arrival, logged twice, and replaced | `model_replay::a_replay_answers_the_same_however_its_chunks_fall` | 64 cases of up to 80 records |
| A replay of batches that arrived late reads no more indexes than the log has segments (not one a late batch a segment), from nothing and from a checkpoint taken while they arrived; none for a late batch no segment's range holds; and the runs of sequences it keeps are exactly those added, merged (against a set) | `model_replay` (by example: 30 late batches over 66 segments) | 4 starts |
| A replay of a retention pass's copies logged before its drop (a kill between the copies and the checkpoint) reads each original's segment index once, not once a copy; the replay's overlap check, its runs kept, finds what `overlap` (the reference) finds at every step of every replay a test runs, and for every range of every log after it; with a pass's copies logged past a checkpoint that found a segment absorbed in part (whose run a later chunk's absorb must evict) | `model_replay` (by example: 60 copies over 20 segments; copies of a segment absorbed in part, chunks 1 to 8; and in `a_replay_answers_the_same_however_its_chunks_fall`) | 64 cases, 78 ranges a log |
| A frontier stops where a segment's index does not read | `model_replay` (by example) | |
| A recovery says its phase, its position, its rate since the line before and what each phase took; a replay says how many records it read | `store::props_recovery` (by example) | |
| A start logs each phase and its steps; a line every interval from its own thread, none once it is over; the metrics port answers alive and not serving while it recovers, serving after, and a failed start frees it | `node::props_recovery` (by example) | |
| A start killed after the database is opened, before the checkpoint's commit and after it leaves the checkpoint (the older format's until the new one is whole) and a database that opens without a walk | `summary::props` (by example: the file as a kill leaves it) | 6 images |
| An open counts the segments it opens of those listed, at each open | `props` in `crates/storage/tests/log.rs` | 48 cases |

No protocol model, and why: the recovery is one thread reading a log nothing writes, and its
order of steps is the code's. The two threads beside it share no state with it but two
counters they only read (the line every interval, the metrics port's answers), and the port
is handed to the node by joining its thread first. The format on disk did not change: the
checkpoint and the summaries are read and written as before.

Not verified: a kill by the kernel in the middle of redb's commit (redb's own tests; the
images here are taken between commits); the handover of the metrics port under connections
arriving at that moment (the listener is the same socket, so they queue; one accepted just
before is answered as recovering); the times in `docs/ARCHITECTURE.md` are measurements, not
bounds.

## A live feed from a cursor: `CursorFeed` (`crates/models/src/livefeed.rs`)

`Node::cursor_feed`, `Store::watch` and `Inner::advance_contiguous`'s wake-up, written before
the code. One writer log of a stream on two nodes whose logs also hold another stream's
records; records take their place and become durable in any order; a cursor read serves what
is below the node's contiguous point, in sequence; the reader opens a feed on either node
from its own position, loses it at any moment (what was on the wire is gone) and opens
another.

| Invariant | Says |
|---|---|
| `InOrder` | The reader gets the log in sequence, each batch once, across feeds and nodes |
| `NothingMissed` | A feed never sits waiting, with nothing on the way, while the batch at its position can be read on its node |

| Config | Rule turned off | Result |
|---|---|---|
| `MC_cursorfeed` (2 nodes, 2 batches, 1 other record), `Nightly_cursorfeed` (3 batches) | none | holds |
| `MC_cursorfeed_read_first` | `ArmFirst`: the feed reads, then registers for its wake-up | `NothingMissed` fails: a batch readable in between wakes no one |
| `MC_cursorfeed_wake_on_durable` | `WakeOnReadable`: woken when its stream's batch becomes durable | `NothingMissed` fails: the batch is durable behind another stream's record, and nothing wakes the feed when that record is |
| `MC_cursorfeed_stay_on_move` | `EndOnMove`: a feed stays when its node stops being one of the stream's (`Move`) | `NoStall` fails: the feed waits on a node where nothing of the stream lands again |
| `MC_cursorfeed_damage` (1 batch whose payload does not read on a node: `Damage`) | none | holds: the read stops at it, and the reader goes on from its position on another node |
| `MC_cursorfeed_skip_damage` | `StopAtDamage`: a read leaves a batch whose payload does not read out, and moves past it | `InOrder` fails: the reader's log has a hole it never fills (the codebase audit of 2026-11-27, finding 1) |

`StopAtDamage` is the audit's first finding: `Store::read_batch` turned a disk read error into
an absent batch, and `read_cursor` filtered it out of a page whose cursor already passed it,
so a reader committed past an acknowledged batch. Each read (`read_cursor`, `tail`,
`log_batches`, `try_get`, and the event reads on them) now stops at a batch whose record does
not read: what comes before it, positioned at it, or an error with nothing read. A batch the
log dropped since the index was read (a confirmed trim) is still passed over: `read_batch`
returns none for it, not an error. The node answers the error, a feed ends with it, and the
SDK's reader asks the stream's next node (`Consumer::poll`). Tests:
`store::props_damage::a_read_stops_at_a_batch_that_does_not_read`, and the scenario "A batch
whose payload does not read on one node" in `features/storage.feature` (3 nodes, no tail cache:
the node gives both batches or an error, the SDK reader both events from a healthy node).

`NoStall` (a feed never sits waiting, with no wake-up due, on a node the stream has left)
and the third rule are a review's finding in the merged code: `cursor_feed` checked `holds`
once, at the open. A newer list of nodes now wakes every feed (`Node::adopt_list`,
`Store::wake_watchers`; `Store::release` wakes the stream's), and a feed whose stream is no
longer its node's ends with an error frame, which `Tail::next` gives its reader as "feed
ended". Tests: `props_tail::a_tail_on_a_node_its_stream_leaves_ends_and_goes_on_from_its_cursor_elsewhere`
on five nodes, and the scenario `@tail-moves`. Not verified: `Nightly_cursorfeed` was not
run with the new action; a model test of the end against a reference (the tests are the
model's counterexample and its repair).

The second rule was found reading the store for this change, not by the first draft of the
model, which had no contiguous point and passed: the model was then given the node's log and
the config that fails.

At the code: `store::model_watch` takes the model's steps on a real store (writes, durable
batches in any order, trims, of two streams) and checks after each that a feed registered
before it was woken if a cursor read gives more than before. With the wake-up moved to where
a batch becomes durable, the property fails on a three-step case (checked by hand while
writing it). `props_tail` in `tests/cluster.rs` runs the feed on three and five nodes.

Not modelled: the relay through a node that does not hold the stream (it carries frames as
they come and ends with either side: `relay_feed`, as for the feed from the log), and a
feed's memory (bounded by its connection's room, `rpc::props`).

## A live feed reads the logs with news: `CursorNews` (`crates/models/src/livefeed.rs`)

A feed read every writer log of its stream on every wake (`Store::read_cursor`: an index walk
per log for where to start, a copy of each for the read without the lock, `Store::packs`), and
every producer start is a new writer log: a feed woken per batch took 3 ms a batch at the
start and 68 ms after 4,000 starts (debug, `tests/sdk_model.rs`), and the nodes' reads starved
their appends (now 0.17 ms a wake at 4,000 logs, against 30 ms reading them all: debug, one
store). Now a log has a stamp, taken from a counter of the store's whenever its end or what
it forgot moves (`Inner::index`, `trim_log`: retention, the cap, `start_at`, and `Store::adopt` until an earlier change)
or it comes back to RAM (`Inner::wake`, `restore`), and each stream keeps its logs by stamp
once a feed has asked of it since it came to RAM (a restart wakes every stream, and one no
feed reads keeps none: `tests/restart_memory.rs`); a feed that asked before that, or the first
to ask since, reads every log once. A feed keeps its mark, the counter when it last asked, and the logs
it was behind in then (`store::News`); a wake reads only the logs stamped past the mark and
those (`Store::news`, then `read_logs`; and `packs_of` until an earlier change), and moves the cursor by the entries
the read changed. Every other log the feed read past its end and past what it forgot (a pack
is read only below that, `read_cursor_cold`), and only news moves either, so the read is the
read of every log. Written before
the code's rules were settled: one node, two writer logs and another stream's records in its
log, records durable in any order, a cursor read up to the contiguous point.

| Invariant | Says |
|---|---|
| `NothingMissed` | A feed never waits, with no wake-up due, while a log's batch at its cursor is readable |

| Config | Rule turned off | Result |
|---|---|---|
| `MC_cursornews` (2 logs of 2 batches, 2 other records) | none | holds |
| `MC_cursornews_forget_behind` | `Behind`: a pick keeps only the logs with news | `NothingMissed` fails: a batch durable behind another stream's record is news when it is not yet readable, and nothing is news when it is |
| `MC_cursornews_mark_after_read` | `MarkAtPick`: the mark is taken once the read is done | `NothingMissed` fails: news between the pick and the mark is no one's |

At the code: `store::model_news::a_wake_reads_what_a_read_of_every_log_does` takes a feed's
wakes and a read of every log from the same place after random steps (batches late and out of
order, another stream's, retention, absorbs, the stream out of RAM and back, a restore's
start) and checks they agree (its packs, `Pack` and `Adopt` steps went with the packs in an earlier change).
It found that a retired log brought
back to take a pack (`set_packed`) came back with no stamp (`restore` stamps it now); a review
found that `adopt` raised a log's end and pack with no stamp, and `start_at` its trim past its
end (`trim_log` stamps now; the step `StartAt` fails without it, as `Adopt` did). `a_wake_looks_at_the_logs_with_news_however_many_the_stream_has` counts the logs a wake
looks at (`Store::viewed`): none when idle, one after one batch, of 8 logs or 256.

Not modelled: the stamps (the model has only batches made durable and the contiguous point; the
model test's `Doze` and `StartAt` are their check, each failing without its
stamp; `Pack` and `Adopt` went in an earlier change), partial reads (`max_bytes`) and a read that does not read. A one-off cursor read
(`read_cursor`, not a feed) still looks at every log. A wake still walks the stream's batches
from the oldest one unread (a log stopped at a gap that never fills holds that back), which
is what is unread, not the logs.

## A caught-up feed takes what its node pushes: `LivePush` (`crates/models/src/livefeed.rs`)

an earlier change: a feed caught up with its stream (`LocalNode::cursor_feed`, nothing more to read) takes
each batch its node makes readable from the stream's ring (`Watch::live`, a bounded
`broadcast` of `LIVE_BROADCAST_CAP` = 256, while the stream has a feed of its own:
`Store::watch`), pushed by `Store::mark_durable` where `Inner::advance_contiguous` passes it,
instead of reading the store for it (`Store::news`, `read_logs`). Every other change to what a
read gives fires the feed's wake-up as before, and the feed goes back to the store's read on
it. The model was written after the code (the PR's own tests covered its first draft), and
found its fourth rule broken. One node's log of three batches, two of one writer log and one
of another, written in any order and durable in any order; a feed that reads to the
contiguous point and then takes from its receiver of the ring (`ring_cap` 1 or 2, the oldest
lost to a full ring: `Lagged`), each step as the code orders them; any time, a majority's
bytes replace a readable batch (`Store::replace`, which fires), a batch is contested and
hidden from readers without a wake and settled with one (an earlier change's `LocalNode::contest` and
`settle`, read through `owner_end`), or the stream stops being the feed's (a move, a release,
a key refused when asked again, which wake; a key's lease that lapses, which does not).

| Invariant | Says |
|---|---|
| `DurableOnly` | A feed takes only batches its node holds durably ("Ack means durable", for readers) |
| `InOrder` | A feed takes each log in sequence, nothing skipped |
| `CurrentBytes` | A feed takes the bytes its node holds of the batch when it takes it, not ones it gave up |
| `HiddenNotServed` | A feed takes no batch a read would stop before (an earlier change's contested) |
| `HeldOnly` | A feed takes nothing once its stream is not its node's or its key is refused |
| `NothingMissed` | A feed waiting on its ring, with nothing in it and no wake, has every readable batch |

| Config | Rule turned off | Result |
|---|---|---|
| `MC_livepush` (ring of 1), `MC_livepush_ring2` (ring of 2) | none | holds |
| `MC_livepush_speculative` | `DurableOnly`: pushed at the write, before the sync (a speculative multicast) | `DurableOnly` fails |
| `MC_livepush_behind_gap` | `TipOnly`: the batch just made durable is pushed even when it closes a gap in its log and so makes the batches after it readable | `NothingMissed` fails: nothing wakes the feed for the batches it released (the PR's own test found this) |
| `MC_livepush_ring_first` | `WakeFirst`: the ring beats the wake-up (the PR's first draft) | `CurrentBytes` fails: a feed slow to send has a batch in its ring that was replaced since, and sends the bytes its node gave up |
| `MC_livepush_lag_stays` | `LagReads`: a lagged receiver goes on taking from the ring | `NothingMissed` fails: the batch lost from the ring was the last of its log |
| `MC_livepush_gap_sends` | `GapReads`: a batch past the cursor's next is taken | `InOrder` fails |
| `MC_livepush_holds_once` | `HoldsEach`: `holds` and `feed_goes_on` only at the store's read | `HeldOnly` fails: a lapsed key wakes nothing |
| `MC_livepush_cap_once` | `CapEach`: no `owner_end` before a batch from the ring | `HiddenNotServed` fails: a contest wakes nothing |

`WakeFirst` was the finding. A slow feed (its connection full) had up to 256 batches waiting in
its ring; a replace (`replace_with`, an earlier change's majority) or a delete after their push woke it, and
the biased `select!` took the ring first, so it sent bytes its node no longer held, where the
store's read sends at most the batch it read before the change. Now the wake-up beats the ring:
the feed reads the store again, its cursor goes past what the ring holds, and the ring's copies
are skipped as sent. Test that failed first:
`node::model_live_feed::a_slow_feed_sends_a_batch_replaced_since_its_multicast_as_replaced`.
The other rules at the code: `direct_multicast_handles_gaps_folded_epochs_and_owner_logs`
(gaps, folded epochs, owner logs), `direct_multicast_delivers_identically_with_dedup_off_and_on_and_recovers_lag`
(the bytes after dedup's rewrite; a receiver 276 batches behind gets each once from the store),
the property
`direct_multicast_matches_store_read_cursor_across_writers` (what a feed takes is what a read of
the store gives, two writers, any order), and `store::model_watch` (the push and the wake-up
between them cover every batch a read gives more of; a ring only while the stream has a feed of
its own). Scenario: "With write caching, a subscriber that stops reading while 900 batches are
written gets each of them once and in order when it reads again" (`features/mesh.feature`).

`CapEach` against an earlier change's hidden set at the code:
`node::model_live_feed::a_caught_up_feed_holds_a_batch_past_a_contested_one_until_it_is_settled`
(a caught-up feed that took batch 1 from the ring before it was contested is not pushed batch
2 from the ring until batch 1 is settled, then is pushed it once; it fails with the live loop's
`owner_end` check removed: batch 2 pushed past the contested batch).

Not verified: retention on a batch from the ring (none:
it is the stream's newest, which a feed that read it before `expire` sends too); the ring's memory beyond its
bound (256 batches of the stream, refcounted, per stream with a feed of its own).

## A reader's cursor across writer starts: `CursorBound` (`crates/models/src/cursor.rs`)

an earlier change: every producer start is a new writer log, and a reader's cursor named each it had
read, for good. Past `MAX_CURSOR_LOGS` starts of a stream every node refused it, and the group
had taken its commit, so a reader resumed from there was refused too. Written before the
code. The reader folds (`Consumer::fold`, the function `fold`): per writer, every epoch at or
below a mark that the cursor does not name is read to its end (a cursor entry at
`store::FOLDED`; `store::position` reads it). A cursor then names, per writer, the mark, its
newest epoch and any older one not at its end: bounded by writer names, not starts.

One writer on three nodes, two epochs, every epoch sending at any time (a zombie that did not
die, a clock behind that starts an older epoch later, a retry of a dropped producer); batches
land, are replicated and repaired in any order; a node's reply counts as a copy, and a batch
is acknowledged once `Copies` replies counted it; nodes may start with nothing (`Wipe`: a node
added or replaced, a lost disk, a write-caching node's unsynced tail lost), retention may take
an epoch on a node (`Trim`), and a delete may reach each node in its own time. The reader
reads any node, and a fold asks each node in turn while all that goes on, then decides.

| Invariant | Says |
|---|---|
| `NoAckedSkipped` | Every acknowledged batch is delivered, or the cursor still reads it (but one a delete or retention took) |
| `Once` | No batch is delivered twice |
| `NoDead` | A fold names no epoch at or below its mark that retention took all of on every node: such an entry never moves, and the cursor grows past the cap again |

| Config | Rule turned off | Result |
|---|---|---|
| `MC_cursorbound` (4,352,749 states, 117 s; a node starts with nothing once), `Nightly_cursorbound` (2 batches an epoch) | none | holds |
| `MC_cursorbound_delete` (1,665,488 states, 44 s) | none; the stream deleted below epoch 2 | holds: epoch 2 is the name's next incarnation, which the deleted epochs do not fence (`Inner::set_floor` clears the cache, `Inner::newest` counts no epoch below the floor) |
| `MC_cursorbound_trim` (234,035 states, 5 s; 2 nodes, 1 copy) | none; retention on each node in its own time | holds |
| `MC_cursorbound_no_fence` | `Fence`: a node takes a batch of an epoch below the newest of its writer it holds durable (`Store::reserve_fenced`, for a client's append and a peer's replication) | `NoAckedSkipped` fails: a zombie's batch acknowledged after the fold is never read |
| `MC_cursorbound_counts_fenced` | `NoFencedCopy`: a fenced node's reply to a retry of a batch it holds counts as a copy | `NoAckedSkipped` fails: a node that starts with nothing takes a zombie's batch, its replication is refused, repair copies it to the fenced nodes, and the retry is a duplicate there: acknowledged after the fold |
| `MC_cursorbound_two_wipes` | none; two nodes start with nothing after a fold (`Copies` of them) | `NoAckedSkipped` fails: the rule's bound. That many nodes losing what they made durable loses acknowledged batches anyway |
| `MC_cursorbound_newer_here` | `AllNewer`: the newer epoch on the node read from only | `NoAckedSkipped` fails: the other nodes take the older epoch's batch |
| `MC_cursorbound_ends_here` | `AllEnds`: the end on the node read from only | `NoAckedSkipped` fails: a batch acknowledged on the two others is passed over |
| `MC_cursorbound_durable_ends` | `Pending`: a node's end without the batches it has reserved (`Store::ends`) | `NoAckedSkipped` fails: a batch reserved before the fence and durable after it is counted (the fence is checked at the reservation) and acknowledged after the fold |
| `MC_cursorbound_unnamed` | `NameUnread`: an epoch under the mark not at its end is not named | `NoAckedSkipped` fails: it falls under the mark unread |
| `MC_cursorbound_trim_named` | `TrimDone`: past the end by the reader's position alone, not the node's trim | `NoDead` fails: an epoch retention took is named at 0 for good |
| `MC_cursorbound_forget` (12,683,325 states, 27 s; retention on each node; 3 rounds) | none; `Forget` on | holds: an epoch dropped from the cursor is read from each node's trim on, and nothing below it is read again |
| `MC_cursorbound_forget_wipe` (1,208,556 states; 2 nodes, 2 copies, a node starts with nothing once; 3 rounds) | none | holds |
| `MC_cursorbound_forget_rounds` | `Rounds`: 2 rounds on 3 nodes | `Once` fails: a copy hops from a node not yet asked to one already asked in each round (A to B, then B to C), and each holder trims before it is asked |
| `MC_cursorbound_forget_rounds_wipe` | `Rounds`: 2 rounds on 2 nodes with a wipe | `Once` fails: a node retention emptied answers, starts with nothing, is repaired from one not yet asked, and gives the batch again |
| `MC_cursorbound_forget_read_between` | `AskThenRead`: the reader reads while a round is asked | `Once` fails: every node answers before the batch it then reads is there |
| `MC_cursorbound_forget_here` | `ForgetAll`: the node read from alone | `Once` fails: another node still holds the batch the reader read |
| `MC_cursorbound_forget_read` | `ForgetTaken`: the reader at the end, not retention | `Once` fails: an unnamed log is read from its trim, so all of it again |
| `MC_cursorbound_cap_hold` (9,369,976 states, 18 s; `Forget` on; a cap of no entry, so that one named is over it, as 4,097 are over a node's 4,096) | none; `Hold` on | holds, and `NoRefusedRead` with it |
| `MC_cursorbound_cap_no_hold` | `Hold`: the client reads with a cursor over the cap | `NoRefusedRead` fails: a node refuses the read (the cursor-writers scenario's "a cursor names at most 4096 writer logs: 4160") |
| `MC_cursorbound_clock_ahead` (452,970 states, 1 s; the writer's side alone, a node starts with nothing once) | none; `ClockAhead` on | holds: `WriterResumes` |
| `MC_cursorbound_clock_ahead_own_clock` | `NewestPlusOne`: a producer refused re-epochs to `max(clock, old + 1)` alone | `WriterResumes` fails: every node holds the epoch ahead, and refuses each retry and each epoch the clock gives |
| `MC_cursorbound_clock_ahead_read` (10,608,028 states, 44 s; 2 nodes, a wipe), `Nightly_cursorbound_clock_ahead_read` (3 nodes) | none; `ClockAhead` with the reader | holds: `NoAckedSkipped`, `Once`, `NoDead` with the epoch past the one ahead |

`ClockAhead`, `WriterResumes`: a producer's epoch is its clock (`epoch_nanos`: `max(now, old + 1)`),
and the fence refuses a batch below the writer's newest epoch a node holds. A producer whose
clock ran ahead by Δ takes an epoch past every other producer's clock: one of the same writer
name started after it (a restart, a failover) is refused, re-epochs to its clock, and is
refused again, for Δ (and a delete's floor goes above the epoch ahead too). In the model epoch 2
is the producer ahead, past the bound: no clock reading of the others reaches it, so epoch 1 is
every epoch the restarted producer reads off its own clock. The restarted producer sends one
batch, again while it is not acknowledged (a node whose newest is above it refuses it, held
there or not: `reserve_as`), and `WriterResumes` (a liveness property, under weak fairness of
the producer's sends and re-epochs and of replication, sync, count and ack) is that it is
acknowledged. `NewestPlusOne`: refused, it asks the stream's nodes `Control::Ends` and takes
`max(clock, old + 1, newest + 1)`, newest the largest the nodes that answer name of its writer
(`next_epoch` and `Client::newest` in `clients/rust`, the same in every SDK: rule R18 of
`clients/ARCHITECTURE.md`); in the model a node answers (any one, and only those whose answer
moves it count), and the producer goes to epoch 3. The node's refusal stays the fence: the
rule adds nothing a node takes, so `NoAckedSkipped` with it is the reader's
(`MC_cursorbound_clock_ahead_read`). The liveness configs leave the reader out (the checker
keeps the graph whole for a liveness property; the writer's side alone is 452,970 states).
The first run of the model failed `WriterResumes` with the rule on: a restarted producer's
batch repaired onto every node, counted on one, and the model's retry skipped a node that held
it, so it was never refused and never re-epoched; a node refuses a retry of a batch it holds
below the newest (`reserve_as`, "a retry of one held is no copy either"), and the model's retry
does too. Not verified: a delete's floor. A delete deletes below every epoch the nodes hold
(`delete_floor`), so after one the epoch ahead's floor refuses a producer below it as
`Expired` (ack `Conflict`, not `Rejected`), and `Control::Ends` says no floor: the producer is
shut out until its clock passes the floor. Only the writer's own epochs are modelled. Nor a producer whose token may write the stream and not read it: `Control::Ends` is a read
(`Need::Read`), so its nodes refuse the ask, and it goes on at its clock as before the rule.

`Forget`: a writer that never comes back (a producer named after its pod,
say, so every rollout is a new one) is never fenced, so the fold never takes its log, and
the cursor named it for good. A cursor entry is where the reader stands; an unnamed log is
read from each node's trim on (`Store::read_cursor`, `past_gone`). So a reader may drop a log
when reading it from the trim on reads nothing it read: the client's `forget`, from `gone`,
drops a log above its writer's mark that every node (`ForgetAll`) trimmed to its end
(`ForgetTaken`; a node that does not know it holds nothing of it), by a round of answers per
node and one more, one after the other (`Rounds`), asked before the reader reads again
(`AskThenRead`: `poll_batches` folds, then reads). Why that many: a node takes a batch once
(its trim never goes back, and repair copies only from one that holds it), so a copy can hide
from a round, hopping from a node not yet asked to one already asked before the holder trims,
at most once per node, and once more for a node that starts with nothing (the one wipe
`MC_cursorbound` keeps). The client asks a round more only while the last still finds
something gone, and rounds of one set of nodes only. No wire or format changes:
`Control::Ends` already says each log's trim. A first version also required every node's trim
past the reader (a node that never held the log says (0, 0)); CI's acceptance run showed what
that costs: the logs of every writer that sent while a node was down stayed named for good,
997 of 1,000 in `cursor-writers.feature` (then on three nodes, one down while they sent). `Hold`: a cursor stays over the cap a node reads from
while retention has not taken enough of its logs on every node (more writers live than the
cap, a node behind, a node down that holds the fold up); the clients sent it anyway, and every
node refused the read. They send none over the cap (`poll_batches` in `clients/rust`, `poll` in
`clients/go`): the poll gets nothing, and the next folds again. Not verified: that a held
reader reads again. With more than `MAX_CURSOR_LOGS` writer logs live, none of which retention
took on every node, it reads nothing until retention takes enough of them (the model checks
safety only; the cap itself is its own decision). `NoAckedSkipped` with a node that starts with nothing
and 2 batches an epoch fails without `Forget` too (the invariant excuses a batch by a trim the
wipe resets), so that bound is not checked; 2 batches with retention, and 3 nodes with a wipe
(4 rounds), are over 9 GB of states, and not checked either.

The design follows: a reader can only fold what no node will take again, and nothing tells a
node an epoch is over but a newer one of its writer, so the fence is the rule the fold rests
on. A writer name is one producer at a time (as Kafka fences a zombie producer). The fence is
the newest epoch a node holds a durable batch of (`Inner::newest`: from the logs' frontiers
and the retired logs' records, so retirement, `Inner::restore`, a dormant stream and a restart
keep it). A node that starts with nothing has no fence until repair brings the newer epoch
back, so the fence alone is not enough (the review of an earlier change found it): with `NoFencedCopy`,
only nodes without the fence can count a copy of an older epoch after a fold, and `Copies` of
them must start with nothing for an acknowledgement. The alternatives looked at, a node
learning its fences from its peers before it takes appends and a mark that carries each
epoch's acknowledged end, need a request on the write path or a cursor per epoch again. The
nodes' own streams (`__`) are not fenced: no reader folds them, and a clock stepped back
across a restart gives the node's own writer an older epoch.

Hand-off (`hand_off_stream`) copies what the node that leaves holds, as repair does (the
`Repair` action, with a replicate whose origin has `proto::HANDOFF`): fenced, a node that holds
a newer epoch refused it on every pass and the leaving node never gave the stream up. That is
liveness, which this safety model does not check; `node::props_fence` does.

A fold is tried again before every read, at most once a second, while the cursor is near or
over the cap (`next_fold`, `client::props::a_fold_is_tried_again_near_and_over_the_cap`): a
fold a node down held up, or one that dropped little, was tried again only once the cursor
grew, and over the cap no read grows it. Not a model rule (a client's schedule, not an
interleaving).

At the code: `store::tests::model_fence` (no batch below the newest durable epoch of its
writer, new or held, across retirement, a dormant stream, a restart and a delete; repair is
not fenced; `ends` counts a reserved batch, says the fence and what retention took;
`the_node_s_own_streams_are_not_fenced`); `node::props_fence` (an append and a replicate of an
older epoch are refused, not a conflict; a hand-off's copy is taken); `client::props` (`fold`
against the rules with nodes that disagree, and `next_fold`); in
`crates/cluster/tests/sdk_model.rs`, `a_reader_reads_on_past_more_writer_starts_than_a_cursor_names`
(4,196 starts of one writer on three nodes with a reader throughout, its commit, a cursor kept
from before at 4,197 logs; it failed first on `main` with `a cursor names at most 4096 writer
logs: 4147`) and `a_reader_from_the_start_folds_away_what_retention_took` (it failed first
with the fold by position alone: 3,760 logs). The fence broke
`node::props_delete::a_deleted_stream_is_gone_for_good_and_a_new_one_of_its_name_works`, which
wrote epochs 1 and 2 of one writer interleaved: it now writes epoch 2 once epoch 1 is done.
Scenario `@cursor` (a node killed and started mid-churn; a cursor kept past the cap, refused
while a node is down, reads on once it is back). `clients/rust` has the same fold and the same
4,196-start model test.

Not modelled or not bounded: writers of a new name at every start (the bound is by names); a
stream moved after a fold (its new nodes start with nothing, as `Wipe`, and fewer than `Copies`
at once is assumed); a live feed's cursor (`MeshClient::tail` and the node's feed fold
nothing). The bound on the cursor's size is a property of `fold` (`NoDead` here, and the
model tests' bounds), not a model count.

## Memory bounds: the rules, and what cannot be a rule

`docs/MEMORY.md` lists everything a node's memory grows with. Where a bound is a rule of the
code it is checked after every step against a reference; resident memory itself is not such a
rule (below), and is measured by the memory suite (`features/memory.feature`: real nodes under
a cgroup limit).

| Rule | Check | Bound |
|---|---|---|
| After `Store::relieve`, the streams in RAM cost at most the budget, or every one still there cannot leave (a batch in RAM) or is the one it keeps (the dedup rebuild's current stream), which stays; what they cost is `Inner::held`, kept without walking them | `store::model_dormant`, operation `Relieve` (a budget of 0, 1 or 2 streams, keeping one of the two streams or none, between any of the model's other operations: reservations, writes in any order, deletes, trims, failed and in-flight checkpoints, crashes), and the store still answers every query as its twin that evicts nothing | 96 cases a PR, 2,000 nightly |
| An eviction at any moment loses nothing, a checkpoint in flight included | `Dormant` (`crates/models/src/store.rs`): `Evict` is enabled at any step (`MC_dormant`, `MC_dormant_evict_in_flight`), so the evictions `relieve` adds between passes are behaviours it already checks. No new action: `relieve` calls `Store::evict`, and `Node::pass` serialises its checkpoint with a retention pass's | as `Dormant` |
| A meter never admits more than its limit, admits whatever fits, lets a request larger than the whole limit pass alone, and gets back all it gave | `rpc::props::a_meter_never_admits_more_than_its_limit_and_gives_all_of_it_back` (a reference sum after every admit and release) | 256 / 2,000 cases |
| What a connection has queued is counted from before it is read or built until the socket takes it, never more than the meter, and nothing stays counted after | `rpc::props::a_connections_queue_holds_no_more_than_its_meter_until_the_socket_takes_it` (a socket that takes nothing, then everything) | 256 / 2,000 |
| A frame over the limit (`MAX_FRAME_BYTES`; `MAX_HELLO_BYTES` before the hello) is refused on its length, with no more reserved than a read's 64 KiB | `rpc::props::a_frame_over_the_limit_is_refused_on_its_length_alone` (lengths around both limits and any `u32`) | 256 / 2,000 |
| A request or a feed begun as its connection's reader ends is told the connection closed: registered, then checked (`RpcClient::raw`, `feed`), never left waiting a timeout or for ever | `rpc::props::model_a_request_begun_as_its_connection_closes_is_not_left_waiting` (the reader ends on another thread at every offset of a spin; after it has, the request is answered, the feed ended and nothing stays registered; failed first, both ways). It carries this race alone: `client::model_append_many` runs on a paused current-thread clock (a wall-clock deadline failed it on a stalled runner), where a close and a request cannot interleave. Not verified: the interleaving is drawn by a spin, not enumerated (no shuttle in `leader0-wire`) | 20,000 races |
| A request whose caller gives up while its frame waits for room on the connection's way out leaves nothing registered (`RpcClient::enqueue`: a guard takes it out of `pending` unless its frame was taken); the error says nothing was sent (`client::NotSent`) | `rpc::props::model_a_request_cancelled_before_its_frame_is_queued_is_not_left_registered` (a peer that reads nothing, 5,000 requests each under a 1 ms timeout on a paused clock; `pending` holds exactly the requests whose frames were taken; failed first: all 5,000 registered, 4,128 taken) | 5,000 requests |
| An event-time read keeps the first events in read order, within `limit` and its byte budget, with no hole, and never holds more than the budget and one event | `store::props_read` (events offered in any order, against all of them sorted and cut) | 256 / 2,000 |
| The requests a node holds are within `inflight_bytes` on the clients' side and the peers', one over it passes alone, and all of it is given back | `props_memory::requests_in_flight_hold_no_more_than_the_budget_and_all_complete` (`tests/cluster.rs`: 3 nodes over TCP, 6 connections of 24 appends at once, sampled throughout) | one run |
| A client's compressed append is charged its batches' raw lengths (what `client_refuses` decompresses) before it is served, within `inflight_bytes`, and given back; the raw length read from a header is the one `Batch::parse` holds the block to, and any bytes read without a panic | `props_memory::compressed_appends_in_flight_are_charged_their_raw_length` (`tests/cluster.rs`: 8 blocks of 1 MiB of zeros, ~4 KiB each, held at their fsync: charged 2 MiB and more, never over a 3 MiB budget), `proto::props::the_raw_length_from_the_header_is_the_parsed_one`; `features/memory.feature` (16 connections of 32 MiB blocks of zeros, bound 124 MiB: 137 MiB peak before on 4 cores; after, the clustered node 79 in CI and 102 to 108 under a cgroup, the Community node 65 once glibc gives the buffer back, `large_blocks_back_at_once`) | one run; proptest's default cases |
| A reader that stops reading stalls only itself and loses nothing when it reads again | `props_memory::a_reader_that_stops_reading_stalls_only_itself_and_loses_nothing` | one run |
| The streams in RAM come back under the budget with no retention pass | `props_memory::streams_leave_ram_between_passes_once_they_cost_more_than_the_budget` | one run |
| A connection carries at most `MAX_FEEDS_PER_CONN` feeds, by one rule for the node's listener and the gateway's frames door (`leader0_wire::serve::Feeds`) | `props_tokens::a_connection_carries_a_bounded_number_of_live_feeds` (as before); `leader0_wire::serve::feeds::props_feeds` (a feed past the limit refused on its own id, an ended one leaving its place, a change of an open many-stream feed sent to it at the limit) | one run each |
| The index's entries (`Store::index_stats`, `leader0_index_entries`) are those of what is retained and of the segments the log still has, never of what retention dropped: batches in RAM and pending ones exactly; a log's and a stream's ranges only for segments the log holds a record of theirs in, and for every one a batch is retained in; the LSNs never served again only until their segment is dropped. Writer logs count every log ever seen (not bounded: `docs/MEMORY.md`, finding 16), and one that holds nothing in a sealed segment keeps no room for ranges | `store::model_index` (writers replaced by new epochs, a stream kept through the cap by the cleaner's copies, segments dropped, trims, a batch durable late: against a reference of the retained batches and the log's records after every step), `node::props_metrics::the_index_s_entries_are_counted_by_kind` for the series | 96 cases a PR, 2,000 nightly |
| Decoders allocate nothing on a claimed count or length | as before: `proto::props`, `summary::props`, `node::props` (any bytes), and Kani's `decode_is_total_and_bounded` for a record | see those sections |

The index's counts are read under the store's lock and change nothing: no protocol, so no protocol
model. What a writer log costs in bytes is not a rule either: `tests/capped_memory.rs` measures
it with a counting allocator against a budget.

No protocol model was added for the meters. They cannot deadlock by construction, and that is an argument,
not a model: a client's request waits for the clients' meter and then, at most, for replicates
to peers; a replicate waits for the peers' meter and then for nothing on another node; a
control request gives its bytes back before it waits for its connection's room; and nothing
waits for a meter while holding room of the same meter except a feed, which holds only its own
read-ahead. The interleaving that is new, an eviction between passes while streams wake, is the
one `Dormant` already has.

## How long a revoked key is taken: `KeyLease` (`private:crates/models-private/src/control_tenants.rs`)

**Models.** The control plane's log as one sequence of committed commands (the library's
business), nodes that may be cut off from the leader, a clock, and what each node does: it asks
the leader how far the log is committed, is answered at any later time with what is committed
then, applies its copy up to the answer at any later time, and takes a key that its copy holds
while its lease runs. One key, issued before the start (`Create = FALSE`) or at any time
(`Create`), revoked at any time after. A live feed
opened with the key is a request in progress: it stays open on its node and pushes at any later
time, and the node asks again before each push (`Recheck`) and ends the feed when the answer
is no.

**Abstracts away.** Raft itself (`openraft`'s; not modelled here), expiry times, several keys.
The clock: the model has one `now`, and every use of it is an elapsed time on one node (from
its question to its take), which the code counts on that node's monotonic clock. So a wall
clock stepped back or forward, and the difference between two nodes' clocks, do not enter the
bound (`tenants::model_lease::a_step_of_the_wall_clock_does_not_move_the_lease`). What is
assumed is the rate of each node's monotonic clock: drift over one lease stretches the bound by
as much, and a machine that is suspended (its monotonic clock stands still on Linux) takes keys
for what was left of its lease when it is thawed.

A gateway (`Gateway = TRUE`) asks a node whether the key is good whenever it has no answer it
may still go by, goes by a yes for `Ttl` ticks, and takes the key meanwhile. The node answers
yes, no or cannot say; with `CheckNo` a copy that would say no is confirmed with the leader
first (one step: the leader's answer holds every command committed before the gateway asked),
and a node cut off from the leader cannot say.

**Checks.** `Bounded`: no node takes the key a lease or more after its revocation was committed.
`GwBounded`: no gateway takes it `Lease + Ttl` or more after. `NoFalseNo`: no node tells the
gateway that the key is bad while it is issued and not revoked. The bug it keeps: a node's copy
is confirmed every quarter of a lease, so a key handed out just after its issue was committed is
missing from a copy whose lease runs, and that node, with the nodes that hold the key frozen,
told the gateway "no such key", which the gateway answered 401 for (`control.feature`, the
scenario of a key used before two nodes are frozen, failed 1 in 25 runs that way).

| Config | Bound | Result |
|---|---|---|
| `MC_lease` | 2 nodes, lease 2, 5 ticks (`SYMMETRY Perms`) | holds, 1,844,832 states |
| `Nightly_lease` | 6 ticks (`SYMMETRY Perms`) | holds |
| `MC_lease_none` (expect) | no lease: a node answers from its copy however old | `Bounded` fails |
| `MC_lease_from_apply` (expect) | the lease counted from when the answer was applied | `Bounded` fails |
| `MC_lease_feed_once` (expect) | a live feed allowed when it is opened and never asked again | `Bounded` fails |
| `MC_gateway` | 2 nodes and a gateway, lease 2, ttl 1, 4 ticks (`SYMMETRY Perms`) | both hold (with CheckNo) |
| `Nightly_gateway` | 2 nodes and a gateway, the key issued during the run, lease 2, ttl 1, 4 ticks, the two nodes taken as alike (`SYMMETRY Perms`) | `Bounded`, `GwBounded`, `NoFalseNo` hold, 30,801,178 distinct states, 33 s |
| `MC_gateway_for_good` (expect) | the gateway goes by a yes for good | `GwBounded` fails |
| `MC_gateway_issued` | 1 node and a gateway, the key issued during the run, lease 2, ttl 1, 5 ticks | all three hold, 324,338 states |
| `MC_gateway_stale_no` (expect) | no `CheckNo`: a node says no from its copy while its lease runs | `NoFalseNo` fails (asked before the issue, answered, the key issued, the answer applied, the gateway asks) |

**Code.** `control::Plane::confirmed`, `scope` and `said` (CheckNo: its `since`, with the
`Control::Scope` answer in `Node::answer`, which confirms the copy before a no),
`node_tests::props_tokens::a_node_says_no_of_a_key_only_from_a_copy_confirmed_after_it_was_asked`
(fails on the code before CheckNo), `consensus::Consensus::confirm`,
`Node::authenticate` and `Node::allow`, `Node::feed_goes_on` (Push, in the three feed loops).
`node_tests::props_tokens::a_feed_open_with_a_key_ends_when_the_key_stops` and
`props_control::a_revoked_key_s_live_feeds_end_on_every_node` (the tenant suite's `tests/control.rs`: the stream's
nodes and the nodes that carry their feed) check the feeds. `tenants::model_lease` takes the model's steps against
`Plane`; `node_tests::props_tokens::a_tenant_s_key_opens_its_streams_while_the_node_s_copy_says_so`
and `props_control` in the tenant suite's `tests/control.rs` check the node; `features/control.feature` checks
three processes: one of them down when the key is revoked, and one alive and cut off from the
others (they are stopped with SIGSTOP), which must stop taking the key by itself and take it
again when they run. `tenants::model_lease` asserts the model's own rule at every take
(`Good`: taken exactly while the node's lease runs and its copy holds no revocation), so it
fails for a plane that takes nothing as for one that takes too much.

CheckNo is one step in the model (the node's question to the leader, its answer, the copy
applied and the node's answer to the gateway) and several in the code (`Node::control`: the
copy read, `Consensus::confirm`, the copy read again). The abstraction is safe because what
the step's outcome rests on holds of the code at every interleaving: the copy's lease runs
from the instant the question was asked, before the read index (`Plane::confirmed`), so a
copy that answers stands under no longer a lease than the model's; a no is said only from a
copy whose question was asked after the gateway's came (`said` with `since`), so it holds every
command committed before that, which is all the step assumes; and whatever happens between
the two reads (another confirmation, a revocation applied, the first read's no turned to a
yes, or the yes to a no from a copy older than the question), the answer is the second read
alone, which is a yes within the lease, a no under the rule, or cannot say. A confirmation
that fails or takes `SAY_NO_MS` leaves the copy as it was, and the answer cannot say.

Not verified: `NoFalseNo` over two nodes at a PR's bound (the PR config has one: the gateway
asks one node at a time, so the second adds no answer it could be given, only a cut-off node to
pass over); `Nightly_gateway` checks it over two, 30,801,178 states. A client of a node itself,
not of a gateway, is not covered by CheckNo: `Node::authenticate` answers a key its copy does
not hold "bad token" (it does not confirm on a hello), so a key presented to a node directly in
the quarter of a lease after its issue can be refused there until that node's next
confirmation. Nor is a cluster in a rolling upgrade: a node of an older version says no from
its copy unconfirmed, and the gateway, which now ends its question at a no, believes it. A
node that keeps no control plane says no of every key (`control = false`): the nodes of a
cluster keep it all or none. The new acceptance scenario (a key issued, then every node but
one frozen) failed 6 of 8 runs on the code before CheckNo with the 401 (the node's copy was
confirmed after the issue in the other two) and passed 6 of 6 after. A key the nodes take at
once after its issue can meet a node that has not confirmed its copy since it started, which
answers a request about a tenant's stream "waits ... ask again" (`Node::class_unknown`, as
before); the gateway's own wait for a key used to hide it.

## The control plane's log: `consensus::props`, `consensus::model`

`crates/cluster/src/consensus.rs` replicates the control plane's commands (`control::State`) with
openraft 0.10.1 (`private:results/control.md`). The protocol is the library's; what is ours is the log
and vote on disk, the state machine and its snapshots, the messages, and the two things a node
asks: commit this, and is my copy current (`KeyLease`'s Ask, Answer and Apply).

| Property | Check | Bound |
|---|---|---|
| Retired in an earlier change: the log's own file of records (and its property test, `a_file_reads_back_or_is_refused`). The log and the snapshots are in redb (`control/state.redb`); a format-1 directory (`log` or `snapshot` file), a missing format or another fails the open | `consensus::props` (`another_format_or_v1_dir_is_refused`, by example) | one run |
| A vote, entries, a truncation and a purge the log answered for are there after it is dropped and opened; a damaged `state.redb`, and a vote, purge or entry that does not decode, fail the open | `consensus::props` (`what_the_log_answered_for_is_there_after_a_stop`, by example) | one run |
| A snapshot installed is the one a node starts from; a file that is not a snapshot fails the open | `consensus::props` (by example) | one run |
| Every node's state is the state the answered commands give in the order they were answered; a refused command changed nothing; a command with no answer is applied once or not at all; a node back from its directory holds what it held | `consensus::model` (3 and 5 nodes in one process, pairs cut, messages slowed, nodes stopped and opened, 1 to 60 steps) | 24 cases each on a pull request (400 each passed once) |
| A node that missed more than the log holds is sent the snapshot; the log's file does not grow with the entries; a cluster stopped whole recovers from snapshots and logs | `consensus::model` (by example) | one run |
| A node's lease runs from its question, not from the answer or its application: with the leader's answer 3 s late on the test's clock, the key is refused a lease after the question (`MC_lease_from_apply`'s rule; the test fails with the instant read after the wait, checked by hand). A node cut off cannot confirm, and takes keys no longer than a lease after it last asked; a revocation is seen after the next confirmation; a deposed leader can confirm nothing and commit nothing | `consensus::model` (by example, against `KeyLease`'s Ask, Answer, Apply; the lease is on tokio's clock, which the test holds) | one run |
| Bytes that are no message of this version are an error | `consensus::model` | 64 cases |
| The largest state there can be (`tenants::model`: tenants, keys and revoked ids at their longest are refused growth at `MAX_STATE_BYTES`, and what shrinks a full state applies) reaches a node as a snapshot in one message of at most a frame, over a wire that refuses more as the nodes' does; bytes that are no state are refused as a message | `tenants::model`, `consensus::model` (by example) | one run each |
| The library's storage conformance suite (`openraft::testing::log::Suite`) passes on this log and state machine | `consensus::model` | the suite |
| A node whose directory was replaced by an empty one helps elect no leader that lacks what it answered for, comes back as a voter through a leader stopped while it is a learner, and then votes and counts (`WipedVoter`'s steps, below) | `consensus::model` (`a_wiped_node_helps_elect_no_leader_that_lacks_what_it_answered_for`: fails on the code before the learner rule, node 1 answering without the committed key) | one run |
| The histories above with a node's directory wiped (`Op::Wipe`, one at a time), each node a voter again at the end | `consensus::model` | as above (100 each passed once) |
| A store of format 2 is read and marked 3; a store of another format is refused | `consensus::props` (by example) | one run |
| Of five nodes three vote and two are learners: commits with a voter and both learners down, none with two voters down; an operator's promotion, demotion and replacement, one voter at a time, and the refusals that keep three voters; a store whose log made a learner is format 4 (`Voters`, below) | `consensus::model`, `consensus::props` | one run each; `voter_set` 256 cases |
| A proposal whose entry the library discarded (`LogEntryDiscarded`: another leader's log took its place here) is asked again, and a refusal then is an outcome unknown, not the command's answer: with the entry on one other node of five, elected and committing it after the asker's was discarded, the asker is told no "the tenant exists" for its own create (`an_entry_discarded_and_committed_elsewhere_is_no_refusal`; failed first, 24 of 24 runs, before `write_local`'s rule); one asked again and applied is done (`props_control::a_command_through_a_follower_waits_for_a_slow_commit`, which a first version, answering every discard as unknown, failed 3 of 3, and, without the timing that test needs, `an_entry_discarded_and_never_committed_is_asked_again_and_done`: the entry on a deposed leader alone); only a discard is asked again: a proposal no majority takes is unknown after `PATIENCE`, not twice that (`a_proposal_no_majority_takes_is_unknown_after_patience_and_no_more`, the mutant asking again on any error caught) | `consensus::model` (by example, against `Propose`'s Discard and Apply), `props_control`, and `Propose` below | one run |

The model test runs under tokio's paused clock: elections and timeouts take no real time and
do not depend on the machine's load; the files and their `fdatasync` are real. No bug found by
these tests in the code as first written; with the checks, the writes, the application of a
command, the question to the leader and the snapshots each taken out, seven of the nine fail
(the two others, the suite and the snapshot file's test, do not reach those lines).

No protocol model of the replication, and why: the protocol (elections, log matching, commit,
membership, snapshots) is openraft's. The rules that are ours are modelled: how long a node may
answer from its copy is `KeyLease` (`Consensus::confirm` is its Ask, Answer and Apply, and
the lease test above checks the code against it by example), how a node that lost its
directory comes back is `WipedVoter` (below), and what a proposal is answered is `Propose`.

### A proposal and its answer: `Propose` (`crates/models/src/control.rs`)

**Models.** One command proposed once through one node (`Consensus::propose`, `ask`,
`write_local`): each ask is refused before an append (`ForwardToLeader`: nothing done, asked
again), applied (the asker gets its answer), discarded (`LogEntryDiscarded`: asked again once by
the node that asked, which knows it was; asked again on the leader that discarded it, the ask
outlived the asker's and appended after later commands, which
`three_nodes_agree_with_what_was_answered` found), or not answered in time (`PATIENCE`); an entry discarded or not
answered may be committed by a later leader, or dropped everywhere, at any step after.

**Abstracts away.** Raft (the library's: what an ask can come to is all that is kept), other
commands, other askers, and the client's own retries after an outcome unknown (the command
line and the tests' `commit` take a refusal of a command done before as done).

**Checks.** `NoFalseRefusal`: the asker is never told its command was refused (it is proposed
once and nothing else does it: a refusal is of its own first time). `DoneIsDone`: an asker told
done was applied. `AnsweredWhenKnown`: an asker is told the outcome is unknown only after no
answer in time, a refusal that may be of its own doing, or a second discard (the ceiling of
asking again once); an ask applied after a discard is done.

| Config | What | Result |
|---|---|---|
| `MC_propose` | the rule as built: a discarded entry is asked again once, on the node that asked; done is done, a refusal (or a second discard) is an outcome unknown | holds, 70 states |
| `MC_propose_reask` (expect) | the code before: a discarded entry read as "not the leader", asked again, and its answer taken | `NoFalseRefusal` fails: the entry is committed elsewhere, the second ask is refused as done |
| `MC_propose_unknown` (expect) | this rule's first version: a discarded entry an outcome unknown at once | `AnsweredWhenKnown` fails: an entry discarded and never committed, whose next ask would be applied, is not answered |

Not verified:

- **A real crash.** A stop in these tests is a shutdown or a dropped value in a process that
  lives, so the page cache survives: that every answer follows an `fdatasync` is by reading
  `LogInner::write` and `replace`, and by the test that drops the log without a flush.
  `features/control.feature` kills a `leader0-node` that keeps the control plane (SIGKILL: the
  process dies, the page cache does not) and starts it on its directory, its log ending in a
  write that never reached the disk; a power loss is not tested.
- **The file's decoder under Kani** (`records`): its one Kani harness is the entitlement's
  (below), whose decoder has no serde; this one's property test above is its check.
- **Dropping a `Consensus` without `shutdown`**: believed to stop the library's tasks (its
  handle closes the channels they read), not tested.
- **The rate of a node's monotonic clock** is `KeyLease`'s assumption, not this module's
  (wall clocks and skew between nodes do not enter the lease).
- **A torn write whose later records reached the disk whole and whose first did not**: read
  as damage (a frame does not name its write), so the node refuses to start; `records` says
  what would tell them apart.
- **A tail of records that were synced and then lost** (a drive that lied about its flush,
  damage at the end of the file): read as a torn write and cut, so the node starts having
  forgotten entries or a vote it answered for. Nothing in a frame tells the two apart; it is
  `WipedVoter`'s hazard on a smaller scale, and the learner rule does not see it (the
  log is not empty).
- **A snapshot's delivery in time**: the follower has `SNAPSHOT_MS` (30 s) for a state of at
  most 12 MiB. Not measured at that size; the model test sends one on a paused clock.
- **A state past `control::MAX_STATE_BYTES`** (12 MiB): there is none, a command that would
  grow it so far is refused, since a snapshot travels as one message. Sending it in parts is
  not built.

## A prefix suspended: `Suspend` (`crates/models/src/suspend.rs`)

**Model.** The control plane's log as one committed list, two nodes with a copy and a disk each, a
write on each, and an operator's run with a token, which may die with a command on its way.
**Invariants** `Quiet`: once every node has said to a run that it is, no write is stored until that
run lifts the suspension; `Lifted`: a prefix that a run takes over (`--take`) is not suspended by that.
`MC_suspend`: 16,156 states.

**Rules, each a switch with a config that turns it off and fails `Quiet` (the last, `Lifted`):**

| Rule | Code |
|---|---|
| `token`: a command of a lower token than the prefix has seen is refused | `StateOf::suspend` |
| `by_token`: a node says that it goes by this run's suspension, not some run's | `Control::Suspension` in `Node::control_cluster` |
| `every`: the operator waits for every node | `cli::quiet` |
| `drained`: a node says so once what it admitted is answered | `LocalNode::drained` |
| `count_first`: a request is counted, then checked | `LocalNode::admit` |
| `durable`: what a node goes by is in its log on disk first | `consensus::Log::append` |
| `disk`: started again, it refuses what its log suspended until its copy is confirmed | `ConsensusOf::suspended_unconfirmed` |
| `wiped`: with an empty directory it refuses everything until then | the same |
| `until_copy`: it is taken for empty until then, rejoined or not, started again or not (`MC_suspend_rejoined`: the code went by the rejoin, which may be done with a log that ends before the suspension) | `consensus::wiped`, `ConsensusOf::has_a_copy` |
| `as_it_is`: taken over, a prefix keeps what is suspended of it as the log takes the command | `StateOf::suspend`, `take` |

**The code against it.** `control::props_core` (the token, the whole command or none of it, the
snapshot, against a map); `suspend::model` (a drain against a list of the requests under way);
`node::model_suspend` (each kind of request through a node: refused, lifted, after a restart, with
one under way, an open feed); `consensus::model`
(`a_wiped_node_that_rejoined_admits_nothing_until_it_has_a_copy`, failed first); `features/suspend.feature` on three nodes.

**A cell (`crates/cell`).** Its suspensions are ops of its one log, ruled by `StateOf::suspend`, so a write
is before one or refused: `by_token`, `every` and `as_it_is` hold as above, `drained`, `disk`, `wiped` and
`until_copy` have nothing to keep. Core's state there: `edition::model::core_suspends_what_it_was_told_to`
(against a map, a move's `carry` and the snapshot too; failed first), and
`node::model_node::a_node_of_core_suspends_a_prefix_and_resumes_it`.

Not verified: that every way into a node goes through `admit` (read, and one test per kind of
request), and a batch answered `Unknown` that repair completes after, which the model leaves out
(its writer was not told that it is stored). A first start is told from a cluster that lost most
nodes' directories at once by nothing: the node admits there (docs/ARCHITECTURE.md).

**A cell's table export (`crates/cell/src/export.rs`).** The leader runs leader0-node's exporter on its
copy of the log, while its lease lasts. It has no rule of its own for safety: two exporters at once and a
takeover are `ExportShared`'s, the dedup ids past a node's list `Export`'s `gap_first`, of a node that has
the whole log. At the code, `node::model_node::model_export`: a cell of three against a reference table,
with its leader killed (its disk kept or lost) and streams deleted (6 random runs of up to 13 steps, one that
fails if a new leader takes no id from its log, and one where retention overtakes the export). Not verified: a kill in the middle of a commit
there (the scenarios of `features/export*.feature` do that), and Iceberg (the same reading side).

**A cell's config (`crates/cell/src/config.rs`).** What an operator writes is read into `CellConfig`, which
holds only what a cell serves (`deny_unknown_fields`, of its classes too). `config::props`: each setting that was
dropped, each not built yet, and each of the mesh is refused by its name, saying which, whatever its value;
an unknown field is refused by its name, at the top or in a class (256 random names each), and one that a
section does not know (`tls`, a token, `object_store`) with the section's; and a config of
what a cell serves becomes the engine's `NodeConfig` as the releases before's parse made it (256 random
configs of the served fields, a class among them), so the change refuses settings and changes no served
one. Not verified: that `CellConfig` names every `NodeConfig` field the engine reads (read, at the code: each
field it reads is one of `CellConfig`'s, `node::check` the rest).

**A stream's writer logs in a cell (`crates/cell/src/logs.rs`).** A writer's log is found at once, as by looking through
them all (`logs::props`); a stream has 10,000 at most, a writer past that is refused, and those let go of to stay under it
are the same on a node that starts from a snapshot (`seg::model`: `a_stream_has_so_many_logs_and_the_same_after_a_restart`).
A writer whose logs all went is no longer held to its older epochs.

**A cell's readers (`crates/cell/src/jobs.rs`, `Node::ask`).** The readers' threads take each token's or tenant's
reads in its order, none past its part, and the next is another's if one waits (`jobs::props`); a read that panics is
that read's error, and its lane goes on (`a_job_that_panics_leaves_its_lane_as_it_was`). One question to the leader
stands for all requests that came before it was asked: what `CellAsks` says of one holds for those earlier, for what
was acknowledged by then was too when it was asked (`node::model_node`: `a_node_asks_for_each_that_waits_and_no_more`).

**A cell's read of a page (`View::paged`).** It keeps only the records its page takes, and the page and whether there
is more are those of a read that keeps all (`read::model`: `a_read_is_every_batch_past_its_cursor`, `check_paged`); a view tallied as it is begun counts the
same (`View::tally`, what `stored` keeps of each stream as it walks them). Not
verified: a read of a whole stream (by time, `ends`, `cursor_at`, `latest`) holds all of its records, one at a time a
thread.

**A cell's archive on real processes.** `features/archive.feature`: everything acknowledged gets to the
bucket through kills and a store that is away; the leader killed, also as it puts, or frozen, and a cell
restored from the bucket holds each batch once; a damaged or missing object refuses the restore and is
named (`bucket::props::a_damaged_pack_is_named`); nothing leaves the disks while the store is away. It no
longer says what the mesh's archive does; that is left to the tests above. A cell has no tiered reads and
no compacted streams, and refuses both by name, so their scenarios are gone.

## A prefix copied into another cluster: `Import` (`crates/models/src/import.rs`)

**Model.** One log of six kinds in the source (trimmed, with a gap, both in either order, gone, some of it only in
the object store), a deleted log whose writer retries, two nodes of the target, a dead run's
request that arrives late, a crash, and writers that go on, in the source until the last copy and in
the target after. **Invariants** `Whole`
(every batch the source holds), `Reads` (a reader gets to the end, or to a gap the source has),
`Taken` (the gap's batch is taken from its writer), `Deleted` (nothing deleted returns), `Quiet`
(nothing is stored under another run's suspension). `MC_import`: 3,616 states.

**Rules, each a switch with a config that turns it off and fails:**

| Rule | Fails | Code |
|---|---|---|
| `past_gap`: the log is copied past its gaps | `Whole` | `LocalNode::fetch_for_copy` |
| `begins`: each node is told what is gone | `Reads` | `Import::Settle` |
| `batches_first`: once it has the batches | `Whole` | `cluster::import::copy_stream` |
| `gap_stays`: a gap between two ranges that are gone is not taken for gone | `Taken` | `HeldLog::gone`, `Store::gone_between` |
| `agreed`: gone is what a majority of the stream's nodes had, not what one says is | `Taken` | `cluster::import::agreed` |
| `every`: every node is told | `Reads` | `copy_stream` |
| `on_disk`: a node answers once it is on disk | `Reads` | `LocalNode::settle_copied` |
| `floors`: the deletes are copied | `Deleted` | the same |
| `token`: only into its own run's suspension | `Quiet` | `LocalNode::admit_import` |

**The code against it.** `import::model_copy` (random logs with gaps, trims and deletes copied over
and over into a node whose disk is taken as a kill leaves it, compared with the source; an owner's
copy; accept times from the object store; the token; a stream deleted in the target alone; `agreed`
against each sequence by itself); `a_gap_that_a_batch_may_still_fill_is_not_copied_as_gone` (three
nodes, a gap one of them forgot); `node::import::model` (pages, a gap between two ranges that are
gone, what only the object store holds, the write gate, a checkpoint kept, a batch held back); `suspend::model`.

Not verified: a batch acknowledged by one node alone (a writer that asks for one copy) in a gap that
the stream's other nodes took for gone, which the target refuses (the copy counts it); and an owned stream copied while its owner writes: the last copy is
under a suspension.

## A suspended tenant stands still: `Frozen` (`crates/models/src/frozen.rs`)

**Model.** The control plane's log taking commands one at a time: a run suspends a tenant's prefix,
reads the tenant, gives it commands of its own and lifts the suspension, while somebody else's
command about the tenant is on its way; the run may die with one of its own on its way, and another
begins. **Invariants** `Still` (from the read to the lift nobody else changes the tenant) and `Own`
(a run's command changes it under that run's suspension only). `MC_frozen`: 135 states.

**Rules, each a switch with a config that turns it off and fails:**

| Rule | Fails | Code |
|---|---|---|
| `frozen`: a command about a suspended tenant is refused | `Still` | `StateOf::thawed` |
| `applied`: as the log takes it, not as it is sent | `Still` | `StateOf::apply` calls it |
| `under`: a run's command is taken under a suspension only | `Own` | `Command::Under` in `StateOf::thawed` |
| `by_token`: under its own run's | `Own` | the same |

**The code against it.** `control::props_core`
(`a_suspended_tenant_changes_by_its_run_s_commands_alone`: random suspensions, prefixes that hold
several tenants, commands and runs, against an edition's part that is asked only what the rules let
through). Core has no tenant, so no scenario of its suite can see it.

Not verified: that a reader of the tenant asks after its suspension is committed (whoever copies does).

## The control plane's voters: `Voters` (`crates/models/src/voters.rs`)

**Models.** Raft's log with a voter set in its entries, as openraft 0.10.1 runs it for
`consensus.rs`: five nodes, the first three the voters of the first entry (`voter_set`'s
default) and two learners; a node goes by the newest set in its log, committed or not. Steps
are atomic where the library's are messages, so a message lost is a step not taken: `Elect(c,
Q)` (a candidate in its own set takes the votes of any `Q` whose logs are no newer than its own,
each of a lower term, and, won by a majority of its set, appends a blank entry of its term, as
the library's leader does), `Replicate(l, f, k)` (the first `k` entries of the leader's log to
any node, a learner too, truncating a conflict), `Commit(l, i)` (an entry of the leader's term
held by a majority of its set), `Change(l, x)` (a leader adds or removes voter `x`:
`Consensus::change_local` and `rejoin_at`, the library's `change_membership_if` of one voter),
and `Crash(n)` (a leader's role is lost; its term and log are on disk). A leader change in the
middle of a change is any `Elect` while a change is uncommitted. States one under which node of
each group is which (`canonicalize`).

**Invariants.** `OneLeaderPerTerm`; `NoCommittedLost` (an elected leader's log holds every
committed entry); `CommittedAgree` (a commit agrees with every one before it);
`LearnerCounted` (no vote or commit carried only by a learner's answer).

**Rules, each a switch with a config that turns it off and fails** (`cargo run --release
--locked -p leader0-models -- pr voters`; `voters::tests::each_rule_off_fails` runs the failing
ones under `cargo test`):

| Rule | Code | Off |
|---|---|---|
| `learners_uncounted`: a learner's answer is no part of a quorum | only the membership's voters are asked and counted by the library; `Consensus::open` names learners in no first entry, `reconcile` adds them with `add_learner` | `MC_voters_learner_counted`: `LearnerCounted` |
| `one_at_a_time`: a change only once the newest is committed | `change_local` waits for each step's commit before the next (`--replace` is a promotion, then a demotion); the library refuses a change while one is under way | `MC_voters_two_at_once`: `OneLeaderPerTerm` (two learners added at once: majorities of three and of five that do not meet) |
| `own_term`: a change only once an entry of the leader's own term is committed | `change_local` asks `ensure_linearizable` first; the library refuses a change before (`UncommittedLeaderLog`) | `MC_voters_no_own_term`, from four voters (from three the majorities of any two sets one step apart meet, and the bug is out of reach: `MC_voters_no_own_term_three` passes): `OneLeaderPerTerm`, the single-server bug (Ongaro, raft-dev, 2015) |

With every rule: `MC_voters` (from three voters), 6,954,379 states, 74 s; `MC_voters_four`
(from four), 5,218,213 states, 78 s, both in `pr`; `MC_voters_no_own_term_three` 13,844,585, 137
s. Bounds: terms up to 3, four entries a log (a change, a leader change and a second change by
the new leader: a `--replace` split across a leader change), two changes in all. `cargo test`
(`voters::tests`) runs smaller bounds and pins their state counts, for the mutants (two terms
and one change: 40,071 and 30,583; two changes from four voters: 278,257), and the counts to each
quick counterexample (37 to `LearnerCounted`, 144,605 to `OneLeaderPerTerm`).

**The code against it** (`consensus::model`, real `state.redb` stores under tokio's paused
clock, `consensus::props`): five nodes of which three vote commit with a voter and both learners
down, and do not with two voters down and the learners up, which never lead
(`of_five_nodes_three_vote_and_the_learners_count_toward_no_commit`, failed first: no learner,
every node a voter); a dead voter replaced and then removed with the list
(`a_dead_voter_is_replaced_by_a_learner_and_then_leaves_with_the_list`); refusals of changes
that would weaken the voters (`a_change_that_would_weaken_the_voters_is_refused`, failed first:
a learner down that had held the log was promoted, which `heard` now refuses); a cluster where
every node votes keeps them with configs naming three
(`a_cluster_where_every_node_votes_keeps_them_until_an_operator_demotes`); a wiped learner
rejoins a learner and a wiped voter a voter
(`a_wiped_learner_rejoins_a_learner_and_a_wiped_voter_a_voter`); a rejoin's majority of the voters
the answers name, and a first start that waits while two configs name other voters
(`a_learner_s_answer_counts_toward_no_half`); the leader's changes of the membership one at a
time (`Consensus::changing`, a rejoin, an operator's change and `reconcile`:
`a_demotion_during_a_rejoin_is_not_undone_by_it`, failed without it; and
`two_demotions_asked_at_once_leave_no_fewer_than_three_voters`, which the library's
`InProgress` refusal with the re-read already passed: the window the lock closes, a check before
another's commit and a submit after it, is one a test of the paused clock does not schedule);
`voter_set` is the nodes' alone, whatever order,
of the count asked and as many domains as it can
(`the_voters_are_the_nodes_alone_spread_across_their_domains`, proptest); format 4 once a log
made a learner, format 2 where every node votes, and the N-1 formats 2 and 3 read, 1 and 5
refused (`a_store_whose_log_made_a_learner_is_format_4_and_one_where_every_node_votes_is_not`).
A rejoin's demotion marks the node in the membership (`Rejoins`), so that a leader after one
whose answer was lost promotes it too:
`a_wiped_node_helps_elect_no_leader_that_lacks_what_it_answered_for` failed on the first
version without the mark (the node, demoted by an attempt whose answer was lost, came back a
learner). The review of this change found, each test first: a change asked again after leadership went
between its steps was refused though the log held it
(`a_change_asked_again_or_of_the_leader_is_answered_done`); `reconcile` removed a voter its
rejoin had demoted, and could wait for good on a leader cut off
(`reconcile_keeps_a_rejoining_voter_and_waits_no_longer_than_its_patience`); a node a newer list
added was refused its rejoin (`a_learner_no_older_config_names_rejoins`); a rejoin's mark with no
learner was format 2 (`a_membership_with_a_mark_and_no_learner_is_format_4`); `voter_set` looped
for good on an id named twice (`a_node_named_twice_is_one_voter_and_the_set_ends`, which hung).
On real nodes: `features/control-voters.feature`.

**Not verified, and why.**
- The library's own membership code (joint configs, which a change of one voter never needs,
  and its refusals) is openraft's, tested there; the model takes the refusals as its rules.
- A wiped voter's floor across a change of the voters: `WipedVoter` models a fixed set; `Voters`
  checks the floor across changes (the next section).
- Liveness: a promotion needs the learner up and caught up (`heard` within the election range's
  end, a lease); a learner killed within a lease of the promotion is promoted and is a dead voter
  until replaced (`VoterSwap`, below, or an operator). A first start waits for every node of the list, learners too, as before.
- A release before is not read: no rollback to it is kept (docs/ARCHITECTURE.md, "Upgrading").

## A voter replaced with no operator: `VoterSwap` (`crates/models/src/voter_swap.rs`)

`Consensus::replace_voter` and `voter_to_replace` (`crates/cluster/src/consensus.rs`): which change
the leader makes of its voters, and when. That a change of one voter is safe whoever asks for it
and whenever its leader is lost is `Voters` (above), so a change here is one step on the committed
set, made only while a majority of the set as it is now is up.

**Invariants.** `Available` (no change takes a set a majority of which is up to one it is not of);
`Floor` (nor leaves fewer than three voters that hold the log); `Least` (never fewer voters than at the
start, those that rejoin counted); `Fixed` (never more than one over). **Liveness.**
`Heals`, under weak fairness of the leader's two changes, of an election where none leads and of the rejoin of a node that is up: once
faults stop, no voter is gone while a learner that is up could take its place.

**The setting** (`replace_voters_after_ms`, off by default). Off on every node: `Untouched`, the voters are
those the operator left, whatever fails, and so nothing heals (`MC_voter_swap_off` fails `Heals`, 3,966
states). On at some nodes only, as during the rolling restart that turns it on or off:
`MC_voter_swap_mixed`, 44,918 states, keeps every invariant; whether it heals depends on who leads.
On real nodes, "An operator turns the replacement of voters on, and off again" and "A dead node is taken
out of the list and stays a voter unless its vote is to be replaced too" (failed first: `replace_after_ms`
took the vote as well).

| Rule | Code | Off: fails |
|---|---|---|
| `up_only`: only a learner that answers is promoted | `replace_voter`'s `spare` (heard within a lease, and holds what the leader applied) | `MC_voter_swap_down`: `Available` |
| `promote_first`: promoted before the voter gone is demoted | `change_local` | `MC_voter_swap_demote_first`: `Floor` |
| `finish`: of an even set the voter gone is demoted alone | `voter_to_replace` | `MC_voter_swap_unfinished`: `Fixed` |
| `listed`: a voter the list leaves out is replaced, up or not | `voter_to_replace` | `MC_voter_swap_unlisted`: `Heals` |
| `rejoin_first`: one that died while it rejoined goes before a voter | `voter_to_replace` | `MC_voter_swap_rejoin_last`: `Heals` (the code before review) |

`MC_voter_swap` (five nodes, three voters), 65,832 states; `MC_voter_swap_five` (seven, five),
607,106: two crashes, one return, one node dropped from the list, two leaders deposed, one
directory lost. At the code:
`consensus::props::a_voter_gone_is_replaced_by_the_rules` (the choice, over any sets, and the
domain it takes a learner of), `a_voter_silent_for_the_grace_is_replaced_and_the_log_goes_on_without_another`,
`a_swap_half_made_is_finished_and_a_voter_the_list_leaves_out_is_replaced` (each failed first:
nothing was replaced), `a_node_dead_while_it_rejoined_holds_up_no_replacement` (failed first: no
change was ever made), `a_learner_that_is_down_is_passed_over_for_one_that_answers`,
`an_operator_s_demotion_counts_no_voter_that_rejoins_and_the_leader_s_does` (two that rejoin at once, which the model's one
wipe does not reach; failed first: an operator's demotion was let leave two voters),
`a_leader_that_the_list_leaves_out_gives_its_vote_though_it_is_up` (`listed` at the node: only the leader itself can be left
out and not silent, as the list is also whom it can reach), `a_voter_is_replaced_once_the_grace_is_passed_and_not_as_it_is_reached`,
`the_leader_gives_up_on_no_rejoining_voter_that_leaves_two` (each fails under mutants the earlier tests let live), and on real
nodes the last five scenarios of `features/control-voters.feature`.

**Not verified, and why.**
- A voter cut off from the leader alone is a crash and a return here: its vote counts for less than
  it does.
- One list for all: that a leader's own may be older than the one its peers go by is not modelled. It
  acts on a list only once it has led for the grace, three probes of its peers at least
  (`a_new_leader_waits_the_grace_before_its_list_takes_a_vote`), so one that reaches no peer with the
  newer list for that long may still replace a voter that list has: a vote moved, nothing lost.
- That a change is given up after `PATIENCE` when no majority answers: no test reaches it.
- A crash that leaves no majority up is not taken: no change of the voters can be committed then.
  From the promotion to the demotion (milliseconds, in one call) four voters with one dead go on
  only with the other three up, as three with one dead do only with both.

## The control plane's voters: a wiped voter's floor, and the list a leader reconciles

`Voters` (`crates/models/src/voters.rs`) and `Reconcile` (`control.rs`), of
`crates/cluster/src/consensus.rs`; the rest of `Voters` is above.

| Rule | Code | Off: fails |
|---|---|---|
| `tell`: a node whose directory was lost takes entries only from a leader at the newest vote of a majority of each voter set its peers name, or of every other node (the config's, the operator's list's and those the answers name) | `told`, `Consensus::settle` | `CommittedAgree`: `MC_voters_wiped_half_of_all` (half of all the voters named, as one set: the code before), `MC_voters_wiped_half_of_each`, `MC_voters_wiped_grown_rest_of_each` (every other node of a set: one that lags names the one voter there was). `NoCommittedLost`: `MC_voters_wiped_grown_from_two_half_of_all` |
| `listed`: a learner is removed only by a leader on an operator's list | `Consensus::reconcile` | `MC_reconcile_by_config`: `AddedStays` |

With the rules, four nodes and one directory lost in each: `MC_voters_wiped` (two terms, two
changes of a voter, one client's entry), 763,375 states; `MC_voters_wiped_grown` and
`MC_voters_wiped_grown_from_two`, which start from a cluster grown from one and from two voters with
a node that lags (three terms, one client's entry, no other change), 956,866 and 1,264,370;
`MC_reconcile`, 216. At the code: `a_floor_takes_a_majority_of_each_voter_set_named`,
`a_wiped_voter_of_a_cluster_grown_by_a_list_waits_for_the_node_added`,
`a_dead_voter_is_replaced_by_a_learner_and_then_leaves_with_the_list`.

A rejoin is said (`Consensus::settle`: the log line, and `leader0_control_rejoining` back to
0) once the node's own log says what it is: the leader answers once the promotion is
committed, which the other voters may do alone, so the node could log "rejoined the control
plane as a learner" before the entry that made it a voter again reached it
(`control.feature`, "rejoins as a learner", 4 of 89 runs):
`a_wiped_voter_has_rejoined_once_its_own_log_makes_it_a_voter`. It votes from the answer on,
as the cluster counts it (`Ungate`): `a_rejoined_voter_votes_before_the_promotion_reaches_it`
(the leader lost in between). Both send the node its entries late. The first failed first;
the second fails a node that stays gated until the promotion reaches it. The
model's promotion is one step and says nothing of what the node knows of it.

**Not verified, and why.**
- Two directories lost at once, and a cluster that grows while its node probes, are out of the
  bounds; the wiped node's demotion and promotion are `WipedVoter`'s, over a fixed set.
- A node that lost its whole data directory, the operator's list with it, on a config that names
  neither the nodes added since nor a node that does: every other node is then those it knows of,
  and the rule fails (seen in a variant of the model that knows the config's nodes alone). The
  runbook brings the config up to date first (docs/runbooks/replace-a-node.md); the list is read
  again each time the node asks, so one that repair brings meanwhile counts.
- Liveness: a rejoin waits for a majority of the voters besides the node itself. Of four voters, one
  gone for good and another wiped leave no majority, and the control plane waits for the one gone, which must be in the list again to be dialled;
  one of two voters waits for every node it knows of, learners too, until the operator's list and its
  config leave out one that is gone (`settle` logs whom it waits for).
- A two-voter cluster whose leader was the one wiped: the other cannot be elected without its vote,
  and it gives none until a leader clears it.
- Of two operator's lists, a leader on the older removes what the newer added until it learns it,
  and a cluster never given a list keeps a learner taken out of every config (`reconcile`'s
  limitations): the log holds no list's version to tell by.

## The operator's list through the log: `ListLog` (`crates/models/src/list_log.rs`)

`Node::place_logged`, `Node::give`, `Node::go_by_log` (`crates/cluster/src/node.rs`), `State::apply` of
`Command::Replace` and `give_logged` (`crates/cluster/src/cli.rs`): which list each node goes by, and
what the operator is told. What a list does to the streams is `Placement` and `Replace`; that the log
keeps what it committed is `Voters`.

**The setting** (`place_through_log`, off by default). `MC_list_log_off` is a cluster with it off, as before:
two givers make two lists of one version (`OneList` fails), which the setting is for. With it on at every node, `OneList` is what gives `Placement` the
one list a version that it numbers its lists by. The configs with it
off at some node do not ask for `OneList`, only that no list differs from one the log gave (`LogKept`).

**Invariants.** `OneList` (no two lists of one version are ever committed or gone by); `LogKept` (none of a
version that the log gave); `ToldRight` (a giver told that its list was refused does not have the log's
last); `GivenKept` (one told that it was given has it in the log); `Overlap` (where the giver waits for the
nodes, a list is committed only once all but one went by the one it is made from). **Liveness.** `Converge`: every node up
ends on the log's last list.

| Rule | Code | Off: fails |
|---|---|---|
| `from`: a list made from one older than the log's last is refused | `State::apply` | `MC_list_log_any_version`: `LogKept` |
| `one_mode`: no list is given while the nodes that answer differ in the setting | `through_log` (cli.rs), `Placement`'s `logged` | `MC_list_log_two_modes`: `LogKept` |
| `again`: the log's last list asked for again is answered given | `give` | `MC_list_log_asked_again`: `ToldRight` |
| `applied`: every node goes by the list its log gives | `go_by_log`, after each confirmation | `MC_list_log_by_peers`: `Converge` |
| `gate`: no list is given while more than one node does not go by the newest, the log's last among them | `unsettled` (cli.rs) | `MC_list_log_settled_by_lists`: `Overlap` |

`MC_list_log`, 554,580 states: three nodes that vote, one down at a time, two stops, two givers, an answer
lost. `MC_list_log_mixed`: on at two nodes of three (165,507). On at one, no list is ever committed: a
commit takes two nodes up, and `one_mode` refuses then.
`MC_list_log_turned_on` and `MC_list_log_turned_off`: turned at one node after another, each once all are up
and on one list and none is being given (1,074,906 and 1,076,989).
`MC_list_log_settled`: the giver waits as `place` does (416,736); in every other config it does not, as with
`--force`. A node that goes by a list counts as settled under it: what settling takes is `Placement`'s. At the code, over TCP:
`model_place_logged` in `crates/cluster/tests/cluster.rs` and `cli::model_place` (the first: each failed first: a second list of a version
was taken, a list was taken without a majority, and a node not handed the list never had it), the
gate (`cli::props::a_list_the_log_gave_and_no_node_goes_by_yet_stands_in_the_way_of_the_next`, failed
first; the command's use of it, `cli::model_place::a_list_is_refused_while_no_node_goes_by_the_one_the_log_has`),
that a node settled under the list it says it goes by (`a_node_that_takes_a_list_says_with_it_that_it_has_not_settled`),
and that of two lists of one version `place` counts the one the cluster ends on
(`cli::model_place::a_node_settled_under_another_list_of_the_version_stands_in_the_way`, failed first), the answer's codec
(`proto::props::a_placement_says_whether_and_what_the_log_gave`), and on real nodes
`features/place-log.feature`.

**Not verified, and why.**
- The setting turned at a node while a list is being given, or while the nodes go by different ones: the
  runbook says when to turn it, and nothing checks it. A list handed out with it off that a node has not
  heard of is then not in the log; the node declines to give the one after it
  (`a_node_gives_no_list_made_from_one_it_does_not_know_of`, failed first) and gives no other of the
  version it goes by (`a_node_gives_no_other_list_of_the_version_it_goes_by`, failed first).
- The giver of the model reads every node in one step, and `place` asks one after another. A node says that
  it settled under a list until it goes by a newer one, and a list of the log's that the reads missed makes
  the next one older than the log's last, which `from` refuses.
- `place` reads the settings once. With the setting being turned on, a node that has it on and did not
  answer is handed the list too, and commits it if it is back by then. With one giver that is the same
  list; with two at once the log may hold one of a version and a node that has it off go by the other,
  settled by rank as with it off everywhere. ARCHITECTURE says to give no list meanwhile.
- What a class owned rules out (`adopt_clean`) is not in the model: that a node gives no list its log's
  last one rules out is `a_node_just_back_gives_no_list_that_the_log_s_last_one_rules_out`, and that a list
  nodes cannot go by holds up no later one `a_list_that_nodes_cannot_go_by_holds_up_no_later_one`.
- A node that cannot go by a committed list (it holds a plain writer's batch of a class the list makes
  owned: `adopt_clean`) stays on its own, and says so in its log. Only the node asked looks before the
  commit, as only it knows what it holds.

## A node that lost its control-plane directory: `WipedVoter` (`crates/models/src/control.rs`)

**Models.** One entry of the control plane's log and who holds it; a leader that appends,
replicates and answers for it once a majority of the membership's voters hold it; an election
by any majority of the voters, who refuse a candidate that lacks what they hold (out of reach
is any node left out); who has heard from a leader; one node whose directory is replaced by an
empty one, which then tells a first start of the cluster from its own directory lost, is
gated, made a learner, seen to hold the leader's log, promoted, told so, and ungated. Any
election can fall between those steps, and a leader can promote on a check a former leader
made.

**Abstracts away.** Terms and the wiped node's lost vote; the probe's answers are read at the
wipe (each node's answer what its directory holds, `loaded`, or less of the nodes opened again
as it asks) (what the others know only grows after it, and knowing more only gates); the membership
change's joint step (each change is one step); more than one entry; more than one wiped node.

**Checks.** `Durable`: an entry that was answered for is in the leader's log, whoever leads.

| Config | What | Result |
|---|---|---|
| `MC_wiped_voter` (expect) | the code before the rule: an empty node is a first start, a voter at once | `Durable` fails: the leader out of reach, the wiped node and the node that never got the entry elect that node |
| `MC_wiped_first_by_majority` (expect) | a first start if a majority of the cluster (the empty node among them) never heard from a leader | `Durable` fails: the node that never heard from the leader and the wiped node start afresh |
| `MC_wiped_known_by_vote` (expect) | a node says it heard from a leader by its committed vote, which it loses when it stands for election (Stand) | `Durable` fails: the two others stand, the wiped node takes it for a first start (the history test found it in the code first; `a_wiped_node_takes_no_first_start_from_nodes_that_stood_for_election` takes its steps, and fails on the code that read the vote) |
| `MC_wiped_votes_before_demoted` (expect) | the gated node votes (openraft's learners do too) | `Durable` fails: it votes, before it is made a learner, for the node that lacks the entry |
| `MC_wiped_probe_unloaded` (expect) | a node opened again while the wiped one probes answers as an empty one: the library's metrics, read before its core read the store (the code before `Consensus::open` waited for them) | `Durable` fails: both others are opened again as it asks, it takes a first start and elects the node that lacks the entry (the history test found it in the code first, a revocation answered and then lost; `a_node_answers_a_probe_with_what_its_directory_holds_from_the_moment_it_is_open` failed 3 of 3 on that code) |
| `MC_wiped_promoted_early` (expect) | the learner is promoted before a leader saw it hold the log | `Durable` fails |
| `MC_wiped_late` (expect) | the rule, the empty node a late node of the first start (it never held or heard anything), checking `Electable`: with the leader out of reach, the others can elect one | `Electable` fails: until a leader clears it, the late node is gated (then a learner), and the leader's loss is one failure too many |
| `MC_wiped_late_durable` | the same, `Durable` alone | holds, 396 states |
| `MC_wiped_learner` | the rule: a first start only if every other node never heard from a leader; gated, a learner, promoted once it holds a leader's log, ungated on the answer | holds, 570 states |
| `MC_wiped_careful` | the code before the rule, the empty node started only when every other node has the leader's log (the procedure `docs/ARCHITECTURE.md` had) | holds, 66 states |

**Code.** Wipe is `Consensus::open` (an empty store marked `meta["rejoin"]` before anything is
taken in, so a node stopped while it rejoins starts gated again; a store that holds only a vote
is not empty, `a_directory_that_holds_only_a_vote_is_not_taken_for_a_lost_one`) and `Consensus::settle` (the
probe: `Msg::Probe` of every other node, a first start only if every one answered and none
has an entry past its log's first or a committed vote; the log is the durable word, the vote is
lost when its node stands for election). The gate is `Gate` in `Consensus::receive` (no vote, no entries before
the probe settles; then entries only from the leader that cleared it, `Msg::Clear`) and
`enable_elect`. A leader whose replication to the node went further than the node's log
asks to hand its leadership to another voter rather than clear it: the library stops on a
follower's log gone back, and its reset of the replication (`allow_log_reversion`) raced a
purge in the history test. The hand-off reaches the voter it names (`Msg::Transfer`, the library's
`handle_transfer_leader`; a node that is rejoining refuses it, as it stands for no election,
and a hand-off is taken only from the leader it names, as the connection authenticated it:
`a_hand_off_is_refused_by_a_rejoining_node_and_taken_only_from_its_leader`, which fails with
either check taken out; so are a vote asked for, a leader's entries and its snapshot:
`a_vote_and_a_leader_s_messages_are_taken_only_from_the_node_they_name`; not checked: that a
holder of the peers' token is the node it says it is as it connects, nor that the leader a vote's
`leadership_transfer_from` names did hand its leadership on, which only that leader knows),
which leads within a heartbeat, not after an election timer
(`a_leader_that_cannot_clear_a_node_hands_its_leadership_to_the_voter_it_names`, which failed
while the network had no `transfer_leader`; `a_caught_up_follower_wiped_rejoins` pins the
rule). In a cluster of two there is no other voter, and the wiped node votes
for no one: the leader lets its replication to the node start from nothing, once
(`allow_next_revert`, `a_wiped_node_of_two_rejoins`), the reset the history test saw race a
purge in clusters of more; no history test runs two nodes. A `Rejoin` or a `Clear` is taken
only from the node it names, as the connection authenticated it
(`a_rejoin_or_a_clear_is_taken_only_from_the_node_it_names`). Demote, Check and Promote are `Consensus::rejoin_local`
on the leader (`change_membership` to remove it, `add_learner`, the replication wait as far as
the entry that made it a learner, `change_membership` to add it), asked by the node with
`Msg::Rejoin` until a leader answers that it is promoted; Ungate is the end of `settle`.
`consensus::model::a_wiped_node_helps_elect_no_leader_that_lacks_what_it_answered_for` takes
`MC_wiped_voter`'s steps on the code, then the rule's with the leader stopped while the node
is a learner; the history test wipes nodes among its faults.

The lost vote, which this model abstracts, is `Voters`' (`tell`, above): a gated node takes
entries only from a leader no older than the newest vote among the answers of a majority of each
voter set its peers name, or of every other node, itself not counted, and nodes gated themselves
not counted either (their votes are
ones they do not remember; `consensus::props::a_gated_peer_s_answer_makes_no_floor`) (`Gate::Floor`: the leader that clears it is of at least that
vote). Every leader it helped elect was elected by a
majority, which meets every such majority in a node other than it, whose vote is at least that
leader's; so no leader deposed before the wipe counts its answers, and it gives no vote until
it holds a leader's log. A first start keeps the same floor (`Gate::Fresh`: it votes and
takes entries at the floor and above) until its own vote reaches it, so a vote it forgot is
not given again lower. **Not model-checked**: the first start's floor (`Gate::Fresh`), and two
directories lost at once (`Voters` loses one). No test in the code sets up a leader deposed by the wiped node's lost vote.

A rejoin's membership changes are made only under the leader that read the membership
(`Consensus::rejoin_at`, openraft's `Precondition::CommittedLeaderId`): a handler that
outlived its leadership would otherwise make a node promoted since a learner again, for good
(`consensus::model::a_rejoin_read_under_an_earlier_leader_changes_no_membership`, which fails
without the precondition).

**Costs and limits: a late node of a first start.** A node of the cluster's first start whose
probe round ends after the others have formed and committed sees a log, and rejoins as a wiped
node would: nothing tells the two apart (both have an empty store and are in the first
membership), and telling them apart is the hole the rule closes. Until a leader clears and
promotes it, the cluster tolerates one failure fewer: `MC_wiped_late` (the leader out of reach
with the late node gated is an `Electable` violation), while `MC_wiped_late_durable` shows that
no answered entry is lost. With a majority gated or learners (two of five late, say) and the
leader lost, no leader is elected until the gated nodes are cleared, which needs a leader: the
nodes wait for the old one, or for an operator. The window, measured in process (real clock,
real `fdatasync`, 40 first starts each, the late node's requests held back 700 ms): from its
decision to rejoin to its promotion, a median of 15 ms, at most 21 ms of three nodes and 221 ms
of five. It was 0.9 s (at most 1.3 s), the leader's replication waiting out the backoff it had
taken from the node while the node refused appends, gated; `Consensus::clear_local` resets that
backoff as it clears the node (`a_late_node_of_a_first_start_is_promoted_at_once_once_cleared`,
which failed at 1.7 s on the test's clock, and at 0.7 s without the reset). Clearing late nodes
unasked, at the leader's first commit, was rejected: it is a new step of the protocol, to be
modelled with its own rules, for a second once at a first start.

Not verified: two directories lost before the first is back beyond the unit test of `told`
(of three, the two wait for each other for good); a first start needs every node to answer once, by design, and is
checked by every test that starts a cluster, not by the model (it checks safety only).

**A tenant's quota (service plan, stage 10).** `Class::stored_bytes` is one more field of the
replicated state (the control model test's commands carry it, and the state's file
round-trips it); `gateway::Keys::over` is a sum of the nodes' answers remembered for a time.
It is checked by `http::model::a_tenant_over_its_stored_quota_is_refused_appends_until_it_deletes`
(HTTP door: refused at the quota, reads and deletes go on, taken again after a delete),
by `props_gateway::a_tenant_s_key_opens_its_prefix_through_the_gateway_until_it_is_revoked`
(frames door) and by the scenario in `control.feature`. No protocol model, and why: the quota is
no safety rule of the protocol. A gateway that is late refuses late, by a bounded number of
bytes (the tenant's rate times `quota_ttl`), and nothing acknowledged depends on it. The sum's
cache (one request asks when it is old, no answer is no sum) is checked by
`props::of_the_requests_that_find_a_sum_old_one_asks_and_silence_is_no_sum` in `private:tenant-suite`. A
class changed after a key is issued reaches a gateway within `LEASE_MS + KEY_TTL` (11 s), the
bound of a revocation: the class comes with the node's answer about the key, which the gateway
holds for `KEY_TTL`. (The gateway tests commit a tenant's class before its key, so the key's
first answer carries the quota.)

**An early seal (service plan, stage 10).** `Log::seal_active` is `SegmentRoll`'s roll,
taken before the segment is full: the model's roll does not depend on how full the segment
is, so its steps and crash points are the ones checked (`MC_roll`). What the model does not
have is the cut of the sealed file to what it holds, done after the roll: a crash before it,
or a cut that fails, leaves a sealed segment of full size, which reads as any other. That
argument is checked by the storage log's model test (the step `Seal`, with reopens), not by
a protocol model. The node's side (who seals, the bound, new streams waiting) is checked by
`node::props_memory` and `wal::model::an_early_seal_waits_for_a_spare_segment`; no scenario
reaches the bound (it takes 1,000 segments), and `leader0_streams_crowded` is read only there.

## Hardening tests on real processes (service plan, stage 14)

What this stage adds is mostly tests of the product as it is, so most of it is acceptance
scenarios and a checker, not models. Each part says what it checks and what it does not.

### Upgrade: none kept

A release reads only its own formats and speaks only its own peer protocol (docs/ARCHITECTURE.md,
"Upgrading"; the owner's decision: no backward compatibility or rolling upgrade before v1.0).
What is checked is that each format and the protocol refuse a release before by name, writing
nothing: the format table above, `features/formats.feature` (a log of a release before, and of
a newer one), `proto::props::a_peer_of_the_release_before_is_refused_naming_it`. There is no
scenario of two releases in one cluster, and no model: nothing crosses releases.

### Power cuts: `features/lostwrites.feature`

The first invariant, ack means durable, was tested only by killing processes, which
loses nothing a process wrote. These scenarios run real nodes on a filesystem that, at a
power cut, takes back every write no `fsync`/`fdatasync` covered and every directory entry
whose directory was not synced.

What was considered:

| Option | Privileges | Runs in the PR job | What it can lose | Cost |
|---|---|---|---|---|
| `LD_PRELOAD` shim (`crates/acceptance/src/lostwrites.c`, chosen) | none | yes (`cc`, on every runner) | each write since its file's last sync; directory entries since the directory's | 300 lines of C and Rust, no dependency |
| dm-flakey (`drop_writes`) | root, device mapper | no | every write from the moment it is switched on, synced or not: it models a dead disk, not a power cut | a loop device and a filesystem per node |
| dm-log-writes, replayed to a mark | root, device mapper | no | exactly the unflushed writes, at the block layer, filesystem journal included | the most faithful; a replay tool and a nightly job as root |
| FUSE filesystem | `/dev/fuse` (root in a container) | no | as the shim, without the interposition's gaps | a FUSE crate or libfuse: a new dependency |
| The storage crate's failpoints (`Failpoints`) | none | yes | nothing: they fail a sync or a step of a roll, they do not lose a write | already used by the storage tests |

The shim journals the bytes under each write before it is made, and a mark at each sync;
`lostwrites.rs::cut` puts them back after the kill. Its gaps, named in the C file: calls the
node does not make (writev, mmap, O_DIRECT, io_uring, fallocate, the *at() calls, relative
paths; a write the shim does not see counts as durable, which can hide a bug, never invent
one), unsynced writes kept as a prefix in order (a disk may keep any subset), and a new
file kept by its own fsync as by its directory's (ext4 and XFS in practice, not POSIX).

The scenarios could fail, as run here: with the group commit's `fdatasync` removed, a node
that lost power held 596 of the 600 batches it acknowledged; with the directory fsyncs
removed, it did not start again (a segment its manifest named was gone). Unchanged, every
acknowledged batch is there after every cut: one node, one node whose disk kept a torn part
of its unsynced writes (recovery truncated only the torn final group), three nodes all losing
power together, and a write-caching cluster where the node that lost power is refilled by
its peers. A write-caching node with one copy loses batches it acknowledged, as the
invariant's exception says; that scenario pins it.
Two write-caching nodes of three losing power at the same moment (a rack, a shared feed: the
correlated cut Jepsen's NATS 2.12.1 analysis lost acknowledged writes to) lose nothing the
third still holds: a batch is acknowledged once on all its copies' nodes, so repair brings
every one back. That scenario passed when it was written: it pins a promise the code already
kept, with no change to the code.

A full disk and a failing fsync (`features/single-node.feature`) use the same shim: while a
switch file exists, a write that would grow a file and a new file fail with ENOSPC, or every
fsync fails with EIO. The node exits with status 70, does not start while the fault lasts
(its recovery seals the segment it was rolling, which needs room; an open fsyncs), and once it
is gone starts and recovers everything it acknowledged. These acceptance scenarios cover fsync failure on real
processes (the permanently skipped `fsync-failure` harness stub was removed).

Not checked: real hardware (plan item R2's power cuts on the rented machines), the
filesystem's own journal, a disk that reorders or drops synced writes, and redb's files
beyond their writes and syncs.

### Damage on one node of three, and on two: `features/damage.feature`

The faults Jepsen's NATS JetStream analysis used, on real `leader0-node` processes and their
files: one node of a 3-node cluster (three copies of each batch) stopped, a file of its data
directory damaged or cut short, the node started again while the other two are healthy; then
two nodes damaged. Each scenario checks what the damaged node does at its start, that the
healthy ones serve every acknowledged batch, and, once the copy is replaced (the data
directory emptied, as an operator does) or scrubbed, that the node holds every acknowledged
batch again, byte for byte (`every acknowledged batch is readable from node 1` reads that node
alone).

| Damage (node 1) | What the node does | Then |
|---|---|---|
| The active segment's last record cut at byte 24, 37, 2000 or 4067 (zeros past the cut) | Starts; recovery cuts the torn group, logs "recovery truncated the end of the log" and counts the bytes, and no record that still read | Repair fills the batch from the peers: 600 of 600 |
| The active segment's last 20 records lost (acknowledged ones), after a start's checkpoint | Refuses to start: "the streams database covers the log up to lsn ..." | Replaced empty, filled by repair |
| An early record of the active segment damaged, later records after it | Refuses to start: "corrupt" (damage followed by a later group) | Replaced empty, filled by repair |
| The oldest sealed segment cut short in a record's middle | Starts (the open reads the segment's index, not the segment, a vote's record too); a read of each batch it lost fails, every other is served whole | A scrub restores each from a peer; a second finds nothing |
| The oldest sealed segment's index damaged | Starts: the index is rebuilt from its segment | A scrub finds nothing damaged |
| One MANIFEST slot damaged; then both | Starts on the other slot; with both, refuses: "both manifest slots are invalid" | Replaced empty, filled by repair |
| Nodes 1 and 2: an early record of each active segment damaged | Both refuse to start; node 0 serves every batch; a 3-copy append is not acknowledged | Both replaced, filled by repair |
| An owned stream's copy record in `streams.redb` changed by one byte | Refuses to start, naming the stream (below) | Replaced empty; the next owner's takeover fences it again, a plain writer is refused by it, and the owner reads all 15 events |

A cut that keeps fewer than a record's first 24 bytes (its magic to its segment's generation)
reads as never written: there is nothing to cut, and the next append writes over it. A disk
that loses acknowledged records past the last checkpoint leaves a log that reads as one that
ends early, and the node starts without them; in a cluster repair brings them back (the first
row's repair does the same). The scenario pins the loss below a checkpoint, which is refused.

**Found.** A node's start read its owned streams' fences (`Copies::fences`, the gate against a
plain writer's batch on an owned stream) and marks (`Copies::all`) from every copy record and
left out one that did not decode. A record damaged on disk forgot the stream's fence: the
node took a new plain writer's batch on a stream an owner held (`features/damage.feature`,
failed first: `Ok` where `Rejected`), and its readers would read past the copy's mark. Both now
fail on such a record, naming the stream, as `Copies::get` always did; the start refuses, and
the operator replaces the node empty or restores it. Test:
`owned::props_owned::a_damaged_record_fails_the_start_s_reads` (any copy, any bit flipped,
beside 0 to 2 good records; failed first: the damaged record read). No protocol changed: a node
that refuses to start is a node down, which the `OwnedStreams` model has.

**Found.** A cell's start read each vote's record (`wal::Wal::open`) from its segment, not its
index: a sealed segment cut past one failed the start ("io: failed to fill whole buffer", the
cut scenario above, now and then: only when an election or a change of members wrote a vote
past the cut). A vote is now all in its record's `Meta` (term, vote, commit), which the index
holds as well as the record's header, and the start takes the newest by its place in the log
from the index alone (cell disk format 2). It is as durable as before: the record and its header
are in the group the vote's answer waits on (`Wal::write`, rule `told`); an index not yet
written or that does not read is made again from the headers, and a sealed segment that is cut
and has no index that reads fails the start ("disagrees with MANIFEST"), never an older vote.
Tests: `wal::props_vote::a_start_keeps_the_newest_vote_wherever_its_oldest_sealed_segment_is_cut`
(every record's start and end, and inside its header and body; failed first: "failed to fill
whole buffer"), `wal::props_vote::the_newest_vote_is_found_in_the_segment_when_its_index_is_gone_or_damaged`,
`wal::props_vote::a_start_says_the_newest_vote_or_fails` (any votes, entries and seals, any
sealed segment cut anywhere, its index removed or not: the newest vote and every entry, or a
failed start; 64 cases), `wal::props_vote::a_torn_last_group_s_vote_was_never_answered_and_the_one_before_it_is_kept`
(the newest vote's group torn at the active segment's end: the vote before it; with a later
group after it: "corrupt"). Kani: `wal::proofs::a_vote_is_read_of_its_format_alone_and_never_panics`
(`vote_of`, the turn of any `Meta` into a vote: only `count` 2, as `hard_record` wrote it); the
index's own decoder is the storage proofs' (above).

Not checked here: damage while a node runs (the scrub scenarios, `features/scrub.feature`, and
the storage tests); redb's own pages damaged (redb's checksums); every node of three damaged on the same batch (`features/scrub.feature`'s
one-node scrub says what no peer holds).

### A crash cut at any byte: `props_torn_bytes` in `crates/storage/tests/log.rs`

The crash tests tore the last write at a record's edge, at a fraction of it with every fsync
done (`props::crash_inside_the_last_write_recovers_a_prefix`), or at 512-byte sectors
(`props_caching_crash`, `sim_disk`). Here a crash comes after any number of fsyncs that
completed and cuts each unsynced write at any byte: with an fsync a group, the group whose
fsync fails (written, not synced, the log fenced); with write caching, every group past the
last flush, each cut independently (the kernel writes them back in any order).

| Property | Check | Bound |
|---|---|---|
| Every record an fsync covered is there, byte for byte; past them only whole records of the unsynced writes, a prefix of them in order; with an fsync a group exactly the whole ones; with caching at least those of the whole groups before the first cut one; what the open served is there at the next, with an append past it, and that open cuts nothing | `a_crash_that_cuts_the_unsynced_writes_at_any_byte_loses_nothing_synced` | 128 cases: 1 to 6 groups of 1 to 3 records of 0 to 699 bytes, any fsync count |
| A byte of a synced record damaged as well: refused (`Corrupt`) whenever a whole record of a later group follows it, never cut away; with nothing whole after it, read as a torn final write (the log keeps what is before its group) | `damage_to_a_synced_record_that_a_later_group_follows_is_refused` | 128 cases |
| Every byte offset of a two-record group's write after two synced groups, one at a time | `every_cut_offset_of_one_group` | every offset from the group's first byte to its last |

They could fail: with the record's CRC check taken out of `record::decode`, all three fail;
with `scan`'s refusal of damage followed by a later group taken out, the second fails. They
found nothing in the code. `sim_disk` now tears its unsynced writes at single bytes, 512-byte
sectors or 4 KiB pages, by the seed (900 seeds pass).

Not checked: a write whose later bytes reach disk before its earlier ones (a cut keeps a
prefix of each write; `torn_final_group_is_dropped_even_if_later_pages_reached_disk` has the
one case by example), and a synced record damaged at its very end with nothing after it, which
no recovery can tell from a torn write (below).

### A clean-shutdown marker: evaluated, not built

A marker written at a clean stop (a versioned file, created, fsynced, and its directory
fsynced; removed, durably, at the next open before any write) would let recovery tell a
clean stop from a crash. What recovery does now:

- It does not tell them apart. Every open is a recovery: the active segment is scanned and a
  torn final group cut (`scan`), and a drain's last step is a log sync, not a marker.
- What it checks across a stop of either kind is the streams database's checkpoint, written at
  the end of each start and each retention pass: a log that ends before the lsn it covers is
  refused (the second row above).

What a marker would add: after a clean stop no group is torn, so a final group that does not
read, or a log that ends before where the stop left it, is damage to synced records, and could
be refused instead of cut. That is the one case the checks above leave: records acknowledged
since the last checkpoint, damaged or lost at rest across a clean stop with nothing written
after them. It closes nothing after a crash, where the same damage is a torn write to any
reader, and nothing for damage while the node runs.

Why not built:

- The case needs the disk to damage exactly the last records, at rest, between a stop and a
  start. Damage one group earlier is already refused (a later group follows it). In a cluster
  the cut records are refilled by repair (the first row); a one-node log says what it cut
  (`leader0_recovery_truncated_records`, "recovery truncated the end of the log").
- Its cost is a format (a new versioned file, its own refusal of a newer version, a rollback
  rule for an older release that neither writes nor removes it) and a hazard the code does not
  have now: a marker not removed, durably, before the first write after a start turns the next
  ordinary crash into a refusal to start (a real torn write read as damage after a "clean"
  stop). That needs its own model in `crates/models` (marker written, removed, crashes between)
  for a case the cluster already repairs.
- Should the case matter, a checkpoint at the end of a drain closes it with no new format: the
  existing `contiguous` check then covers every record acknowledged before the stop, and the
  next start replays less.

### Jepsen: `jepsen/`

The Jepsen suite (`jepsen/README.md`) runs the real nodes, five or more in Docker and built from
the checkout (the Leader0 build, and the full build), under faults, and checks what a client
observes. Its client is a sidecar on the Rust SDK, so each operation is `ok`, `fail` or `info`
exactly as the SDK classifies it (an earlier change's outcome unknown and still in flight are `info`, a
refusal is `fail`). It covers six workloads. `append` is Elle's list-append, one key per writer
log, checked at serializable, with lost appends and per-log density and order. `set` and `order`
check that nothing is lost, nothing refused is read, nothing is stored twice, and logs are dense
and in order. `dedup` covers resends under one dedup id, byte-identical replays at a batch's
identity, and conflicts. `owned` covers fencing, one acknowledgement per position, and reads
that are prefixes of the log. `cursor` checks that committed positions never skip and never end
behind an acknowledged commit. Each runs under partitions (including a bridge, a ring and
isolated home nodes), SIGKILL with LazyFS losing un-fsynced writes (every killed node under
fsync, one at a time under write caching), SIGSTOP longer than every timeout, clock skew and
jumps (libfaketime), a disk filled past the write gate's reserve, membership changes
(`leader0-node place`) and whole-cluster restarts, alone and composed.

Bound: run time, not states. The standard suite runs 300 s a test, each fault alone and
composed under fsync, kills and the composed set under write caching, and is run by hand or by
the `jepsen` label on a pull request (`.github/workflows/jepsen.yml`), never on a schedule nor as a
pull request's gate. Elle at strict-serializable
is reported, not checked: a read covers what its node holds, so a read on a node not yet repaired
is stale by design. Expected findings (an earlier change's ceiling, stale reads, a second feed's copy stored
under a failover, write caching losing every copy's tail at once) are listed in its README.

Not covered: fsync failures (EIO), torn writes and bit rot, packet-level faults, the control
plane's replacement of a node, tenants and keys, the HTTP door and the Go
client (its README, "Not covered"). A run that finds nothing proves nothing beyond its schedule.

### Client-observed histories: `history::props`

`leader0_mesh::history::check` takes what clients did and saw (appends with their outcome,
reads of a node, deletes, lists, each with when it was invoked and completed) and returns the
first violation of the contract: a batch of another stream (`Stray`), a batch nobody sent or
with other bytes (`Phantom`), a batch every append of which was refused (`Refused`), read
twice (`Duplicate`), a writer log out of order (`Order`), an acknowledged batch missing from a
read made after repair, or there with other bytes (`Lost`), an append of unknown outcome on
one node and not another after repair (`Inconsistent`), two nodes with different bytes under
one identity (`Divergent`), a batch of a deleted stream served after the delete completed
(`Resurrected`), a list that names a deleted stream or misses a live one (`Listed`,
`Unlisted`).

A batch is its identity and its bytes, and byte-identical retries are one batch: it may be
stored if any append of it was acknowledged or has an unknown outcome, whatever the others
were told. `Refused` is only what a node guarantees left nothing behind: `Rejected` from the
first node asked. A `Conflict` is an unknown outcome to the checker: until rule
`conflict_stops` (`RefusedNotHeld`, above) the node that answered it had sent the batch to its
peers all the same, and a peer that lacked the identity stored it (reproduced by the Jepsen
suite and by `props_majority::an_acknowledged_batch_is_never_replaced_by_a_conflict_sent_
through_a_node_holding_it`); the checker stays conservative for histories of nodes from before
it. So is a refusal after another node was asked.

`history::props` (10 properties and 5 cases): the history of a reference run (writers,
refusals, unknown outcomes stored or not, deletes with a new epoch after, settled and
unsettled reads, lists) is accepted, and each mutation of one is refused with its reason: an
acknowledged batch dropped from a settled read, a batch repeated, two of a log swapped, a
batch nobody sent or with other bytes, other bytes on a second node, an unknown append on
one node only, a batch back after its delete, a list wrong either way; and every append's
outcome made unknown is still accepted (an outcome the client never learned binds nothing),
while a read batch whose every append is made refused is `Refused` (it passed first: it pins
the checker; a checker that took unknown for not stored, or refused for maybe stored, fails
it). The cases: times that
touch bind nothing; and three histories the checker passed until stage 14's review (each
test failed first, with `None`): an acknowledged batch whose identity every settled read
holds with other bytes (`Lost` matched identities), a refused batch that is read (`Refused`
was never checked), and a read holding another stream's batch (an item's stream was never
compared with its read's). `checking_a_load_s_history_is_not_quadratic`: ten times the
events take under 40 times as long (about 12 measured; the first checker, which the
harness's first run found quadratic, 105).

Used by the acceptance suite: the step "the clients' history checks out against what every
node serves" reads every stream the history wrote from every node (each batch recorded
under the stream the batch itself names) and every node's list of streams, and refuses a
history without an append. It runs after the kill, power-cut, full-disk and failed-fsync
scenarios, where every append is acknowledged and nothing is deleted (`Lost`, `Duplicate`,
`Order`, `Phantom`, `Stray`, `Unlisted` on real nodes), and after one scenario of
`features/mesh.feature` whose history holds what the others lack: five appends that were
never acknowledged (3 copies asked for while a node is down) and a stream deleted while that
node is down, then the node back and repaired (`Inconsistent`, `Resurrected`, `Listed`).
With the scenario's repair step taken out, the check fails on real nodes (`Resurrected`:
the node that was down served the deleted stream), so the recorded history can fail.

Used by the broker harness (`private:crates/harness`), on Leader0: every append its clients make
(`leader0::append`) and every read of a node (`leader0::read_node`, settled when `converge` saw
every node report the same frontiers twice) goes into a history, one per cluster a scenario
brings up, checked at the scenario's end ("the clients' history checks out against the
contract"). A batch's bytes are its `Batch::ident`, the CRC of what the client sent, which a
node's dedup keeps when it drops resent events (`leader0::tests`); an outcome is `Refused` only
for `Rejected` from the first node asked. (An earlier harness check with uid-only events was
removed as redundant with `verify`; this one names batches, their bytes and what each client
was told, which `verify` does not.) `full-outage-write-caching`, `retention-under-load`,
`compaction-under-load` and `writer-churn-cursor` are reported as not checked: their
acknowledged batches go by design.

Not checked: `Refused` on real nodes (no scenario records a `Rejected` append: `limits`'s
past-limit batches are refused by the encoder before they are sent, and its oversized raw
frame does not parse, so neither is recorded); which node served a read (`Read::node` is not compared with anything); event-level dedup,
retention and partial overlaps are outside the checker; it is not a linearizability
checker (a stream has no single order across writers until owned streams, S2-PLAN C1).

## A scrub of what a node holds: `crates/models/src/scrub.rs` (`Scrub`), `props_scrub`, `store::model_replay`

A disk can flip or lose bytes a node wrote long ago, in a segment nothing reads. Records are
self-validating, so a read of such a batch fails and nothing wrong is ever served or sent to a
peer (`Store::try_get` errs, and so does `Control::Fetch`); but nothing notices either, and
repair fetches only what a node lacks. An operator's scrub (`leader0-node scrub`,
`Control::Scrub`, `Node::scrub`) rereads from the disk every record the store still serves,
bypassing the tail cache (`Reader::read_disk`), and restores each that does not read from a
peer holding the bytes this node acknowledged: it logs them under the replacing key in the
damaged copy's place (`Store::restorable`, `Wal::append_replacing`, `Store::replace`), as
`yield_to_majority` does for a conflict. On demand only: no background pass.

**Models.** One batch identity on three nodes, two versions of its bytes under that identity
(a conflict), damage to any copy in a sealed or the active segment, repair of a node that lacks
it, a scrub, a restore from any peer, a restart. **Checks.** `NoSpread` (a damaged copy is only
on a node whose own disk took it), `KeepsAcked` (a node holds the bytes it acknowledged),
`NeverLacks` (a node that acknowledged a batch holds a copy of it), `StaysRestored` (a restore
survives a restart), `Restarts` (a node starts whose copies all read, or whose copy that does
not read is in a sealed segment), `CountsOnlyUnread` (a start counts as unread only a record the
store still serves).

| Config | Rule off | Result |
|---|---|---|
| `MC_scrub` | none | holds, 1,109 states |
| `MC_scrub_serves_damage` (expect) | `serve_validated`: a copy that does not read is served | `NoSpread` |
| `MC_scrub_any_bytes` (expect) | `same_ident`: a restore takes any peer's bytes | `KeepsAcked` |
| `MC_scrub_forgets` (expect) | `keep_until_replaced`: the scrub forgets the copy for repair to fetch | `NeverLacks` |
| `MC_scrub_replay_keeps_first` (expect) | `replay_keeps_replacement`: the code before this change | `StaysRestored` |
| `MC_scrub_no_seal` (expect) | `seal_before_restore`: the restore logged after a damaged record of the active segment | `Restarts` |
| `MC_scrub_rebuild_reads_all` (expect) | `rebuild_reads_live`: the dedup window's rebuild reads the record a restore replaced, and counts it unread | `CountsOnlyUnread` |
| `MC_scrub_rebuild_reads_all_refuses` (expect) | `rebuild_reads_live` and `rebuild_skips_unread`: as above, and the read's error refuses the start | `Restarts` |
| `MC_scrub_rebuild_refuses_unread` (expect) | `rebuild_skips_unread`: the code before this rule, the rebuild's read error returned | `Restarts` |

Three of the rules were found by tests first. `store::model_replay` (a restore step: the same
bytes under the replacing key) failed on the replay as it was, which kept the first of two
records of the same bytes, so a restart brought the damaged copy back. The scrub scenario's
restart failed on the dedup window's rebuild, which read the replaced record. `props_scrub`,
with a restart, failed on the active segment's recovery ("damage followed by a later group"):
a restore now seals a damaged record's active segment first, and says so if no spare segment
lets it (`Wal::seal`). **At the code.** `props_scrub` (in `crates/cluster/tests/cluster.rs`):
three nodes over TCP, any damage on any of them, a scrub of each in turn and a second round,
with or without a restart between, against a reference of what reads where; the scenarios in
`features/scrub.feature`.

**Not checked.** A damaged index file (the scrub's walk of the log errs, and says so); damage
to the batch a peer sends (refused by its checksum: `Batch::parse`); a scrub racing retention
beyond the cleaner's lock it takes. A node that starts with a damaged record in the active
segment followed by a later group still refuses to start (the recovery fails closed): the model
does not restart it. A damaged record of a compacted stream (`__positions`, the consumers'
positions, is one on every node) still refuses the start too: the compacted replay before the
dedup window's rebuild returns its read's error. Its skip is a separate change.

**A damaged record in the dedup window.** The window's rebuild at a start skips a record of a
sealed segment that fails validation (`Error::Corrupt`; any other error of the read, a disk's
I/O error, still refuses the start): it warns, naming the batch, counts it
(`leader0_dedup_rebuild_unread_total`) and the node starts (`rebuild_skips_unread`; before, one
flipped byte kept the node down until an operator wiped it). The copy still does not read, so
it is never served (`serve_validated`), and a scrub restores it. **The cost:** that batch's
dedup ids are missing from the window until it expires, so a retried event of it could be
stored twice within the window. Checked by `props_damage::a_restart_skips_a_batch_of_its_dedup_window_that_does_not_read`,
`props_damage::a_restart_refuses_a_dedup_window_it_cannot_read_for_an_io_error` (which failed
first on a skip of every error) and the scenario "A node restarted with a damaged batch in its dedup window starts, and a scrub
restores the batch" (`features/scrub.feature`), which failed first on the node's start.

## Session packs and range packs: retired in U6 (the design notes, O3)

The `PCPK` packs store (leader0-node's `packs.rs`), its models (`Packs`, leader0-models' `packs.rs`;
`PackRanges`, its `pack_ranges.rs`) and their tests (`packs::props`, `packs::model`,
`node::model_packs`, leader0-cluster's `model_packs` and `props_repair`'s packed head) are gone,
with no read fallback: nothing was released that wrote them. Their rules live on in the Tiered
model (`crates/models/src/tiered.rs`): Confirm as `confirm`, Reads as `reads`, Floor and
Recheck as the delete's floor and `remote_floor`, Ask as `ask_on_delete`, and an earlier change's
`a_node_behind_its_peers_takes_their_object_and_puts_none_of_its_own` as `adopt_first`
(`node::tests::model_archive::model_tiered::a_node_behind_its_peers_takes_their_pack_and_puts_none_of_its_own`).

What is left of them is refused, by name, never dropped: a config that names `packs`, or a class
that says `pack`, is refused at the start (`NodeConfig::parse`, `packs_gone`:
leader0-export's `config::props_config::a_config_that_still_names_the_packs_store_is_refused_by_name`, and
until E5 a scenario on the Community binary; a cell's own refusal is `features/config.feature`'s `packs` row); a summary of a
release before, where a log could be packed, is refused by its version, and a summary of 12
whose word of it (written 0) is not 0 is damage (`summary::props::a_summary_of_a_version_
before_this_one_is_refused_by_name`).

The port's find (a scenario since removed, "A deleted session ... one that was down for the
delete too"): a node that learned of a delete after its peers had compacted the log's packs away
asked the store for the deleted log first, and answered "try again" for good, a cursor read and
an event alike. A deleted log is now skipped before the store is asked (`LocalNode::read_tier_cold`,
`LocalNode::tier_pack`): `tier::props_tier::a_cold_read_serves_nothing_of_a_log_deleted_before_or_during_it`
and `node::model_tier_events::a_tier_session_s_events_are_rebuilt_from_the_object_store` (each
with GETs failing after the delete) failed first.

## The off-site archive and a restore: `Archive` (`crates/models/src/archive.rs`), `node::model_archive`, `archive::props`

Modelled before it was built, twice. The first model was of each node mirroring its own
log by LSN; the owner then decided that the archive holds a batch once, and a tenant's
data in its own destination, and the model was written again for that before the code
(docs/ARCHITECTURE.md, "The off-site archive"; the first model and its rules, Keep,
Highest, Runs, Link, Drained, are in the history of an earlier change).

`Archive` is one writer log of sequences 1..B on the nodes of its list, and an object
store. A node holds a prefix of the log above its floor (what its retention trimmed), as
replication gives it. A node looks (Beat: it puts its heartbeat and lists the others',
`Dest::beat`) and goes by that look for its pass, as the code does: it archives the log
while no node before it in the list had a fresh heartbeat at its look; a heartbeat goes
stale at any moment (there is no clock in the model: Expire is the node down or slow for
longer than the bound, or the bound short). A pass asks the store where the archive ends, puts a chunk (a PUT that
arrives and is answered, arrives unanswered, is lost, or is answered and holds less than
the chunk), removes trimmed chunks and a deleted log's; a node crashes and starts; the
store damages or loses one chunk; and a restore, at any moment, reads what the store
lists.

| Rule | Config that turns it off | Fails | What happens without it |
|---|---|---|---|
| Confirm | `MC_archive_no_confirm` | Mirror | the cursor moves on a PUT that was only sent |
| Reads | `MC_archive_no_reads` | Mirror | an object that holds less than its name says is taken for a chunk |
| First | `MC_archive_no_first` | Single | every holder archives: a batch is in the store once per node |
| Resume | `MC_archive_no_resume` | Single | a node that restarts archives the log from its start again |
| Lapse | `MC_archive_no_lapse` | Ahead | a node whose heartbeat went stale goes on from its old cursor, below what the node that took over has put |
| Yield | `MC_archive_no_yield` | Ahead | a node goes on from its old cursor though the fresh nodes are not those of its last look, or one that was not fresh has beaten since (another may have archived meanwhile) |
| Begin | `MC_archive_no_begin` | Joined | a restore takes all that reads: what lies below a hole comes back, and a reader stops there |
| Lowest | `MC_archive_no_lowest` | Sound | trimmed chunks go in any order, and what a trim leaves is taken for a missing object |
| Verify | `MC_archive_no_verify` | Loud | a restore takes a chunk that does not read |
| Gone | `MC_archive_no_gone` | NoResurrect | a deleted log's chunks stay in the store |
| Handover | `MC_archive_no_handover` | Sound | a node new to the heartbeats acts at once while another is in a pass by a look that did not have it: that one puts under what the new archiver pruned, and a healthy archive is refused |
| Deadline | `MC_archive_no_deadline` | Sound | a node goes by its look after its heartbeat went stale, while another took over and pruned |
| TornNamed | `archive/MC_archive_torn_unnamed` | Listed | a restore leaves an object cut short (its size not its name's) out of the log's names: the newest chunk cut short lowers where the log ends, the only one hides the log, and a strict restore says it restored all (finding 7) |
| Bound | `MC_archive_no_bound` (under Caching) | Synced | under write caching a pass puts a batch written after its sync: the archive holds what a crash before the deferred fsync takes back from the node |
| Settle | `MC_archive_leave_unsettled` | NoResurrect | a node that drains (SIGTERM, Leave) removes its heartbeat with a put still in flight: the next node takes over at once and prunes or removes, and the late put lands under it |

Leave (added before the code: the config with Settle off ran with no violation, 173,539,880
states, until Leave was a step): a node that drains stops and removes its heartbeat, so the
next node of the list takes over at its next Beat rather than at Expire. It is Crash with the
heartbeat gone; with Settle (the node leaves only once no put of its is in flight) every
invariant holds, `MC_archive` with Leave at 18,391,176 states (65 s), `MC_archive_caching` at
30,256,656; the PR configs all pass (`leader0-models -- pr`, 514 cases). At the code,
`Archive::leave` takes the lock each pass holds for its whole length (`Archive::pass`), so
the pass in flight ends first and none begins after, then removes the heartbeat and clears the
look the export goes by (`archive::model::a_node_that_drains_hands_its_streams_on_at_the_next_look`,
failed first: the drain did not wait for the pass); `features/drain.feature` has the archiver
sent SIGTERM under a 60 s takeover bound and another node taking over within 20 s. The export
needs no rule of its own: in `ExportTakeover` the lease is not a safety rule (any node may
export at any time), and a drain only moves it sooner. A call that timed out may still land
after the node left, as after any lapse: the Deadline rule's assumption, unchanged.

`MC_archive_per_pass` (`\* expect: Fresh`) keeps the trace of a node that puts by a
look that no longer holds (another came, and waits for it): the overlap of a takeover,
one pass long, that Single and Ahead allow and the restore takes once.

The invariants: Mirror (what a node holds below its cursor, above every node's floor, is
in a chunk that reads), Single (no sequence is in two chunks unless a heartbeat went
stale or a node put by a look that no longer held: the owner's "one copy in steady
state"), Ahead (the cursor of an archiver whose look still holds, and that no node has
beaten past since, is never below what the store lists), Loud, Joined (the restored sequences have no hole), Whole, NoResurrect, Sound
(a restore refuses only what the store lost or damaged, or for an object cut short it lists:
whether a torn object's range was confirmed the object does not say, and a PUT cut short by
a crash makes a strict restore refuse until a pass removes it; `--lossy` names its
sequences), Synced (the archive holds only sequences a node holds fsynced), and Listed (a
strict restore that says it restored all covers every torn object's range, from another
chunk, or begins above it). The store's damage includes cutting a confirmed chunk short
. At the code, `node::model_archive`: a newest chunk cut short and a log's only
chunk cut short each fail a strict restore and are listed by a lossy one, a torn PUT's
range too, and the property's check (`check`) takes a refusal only where the store holds a
torn object; `features/archive.feature` (both).

Write caching (`Caching`, added for the codebase audit of 2026-11-27, finding 4): a node's
log has a written frontier (`len`, what it serves) and a stable one (`stable`, what is
fsynced); a pass's sync, at its Beat, makes what is written stable, a crash takes the
node back to what is stable, and retention trims only what is stable. A deferred fsync is
not a step of its own: it only makes more stable. The other configs run without it, so
their state counts are as before. `MC_archive_caching` (every rule on, under write
caching: what `MC_archive` checks but Single, and Synced) passes: 30,256,656 distinct
states, 22 s; without Bound, Synced fails at once.

With every rule on they hold: `MC_archive` (two nodes, a log of 2 sequences:
18,391,176 distinct states, 13 s); the twenty PR configs, under 3 min. Nightly:
`Nightly_archive` (two nodes, 3 sequences) needs more than 9.5 GB with this checker, and was
not run to its end. Before
the look was modelled (one check of First at every Put) the same bounds were 5,423,600
states and three nodes of 2 sequences 50,089,740; with the look, three nodes of even one
sequence had 25 million states on the queue after ten minutes and growing, and are not
checked (Not verified, below).

**The model corrected the direction it was given twice, before any code.**

- Yield is the model's. The direction was: the first node of the list whose heartbeat is fresh
  archives, another takes over when that heartbeat is old, and each resumes from what the
  store holds. The checker's trace (`MC_archive_no_yield` keeps it): the second node archives
  while the first has no heartbeat; the first puts one, archives a sequence, and its
  heartbeat goes stale again; the second, which knew where the archive ended before,
  goes on from there and puts that sequence again. A node that is not the archiver, and
  becomes it again, must not go by what it knew. In the code a node forgets what it knew
  of the store when a node that was not fresh has put a heartbeat since it looked.
- A restore first took the log from where its newest chunk says the log begins, and
  refused if any sequence from there was in no chunk. the checker showed a healthy archive
  refused (Sound): the node trims further after its last chunk, the trimmed chunks go,
  and the newest chunk still names the older beginning. So a restore takes the run of
  chunks that reaches the newest sequence, from the newest chunk's beginning if that is
  above the run's bottom; it refuses for a hole only when the run's lowest chunk says the
  log went on below it and the store lists chunks under the hole; and trimmed chunks are
  removed the lowest first, so that a trim never leaves that shape (Lowest).

**And once more, after the code, on review** (of 4c1465c): the model checked First at
every Put, the code once a pass. With Beat made the look the code takes, the checker found on
Nightly_archive's bounds a healthy archive refused (Sound, 16 steps): the second node
looks while the first has no heartbeat; the first starts, archives 2 and 3, trims and
prunes 2; the second, still in its pass, puts 1; the store lists 1 and 3, and the lowest
chunk of the run says the log began at 2. Handover and Deadline close it, and the code
has both (`a_node_new_to_the_heartbeats_waits_for_the_others_to_look_again`,
`a_pass_that_outlives_its_look_puts_nothing_more`). Yield took the code's form too: by
the fresh set alone, the checker showed the ABA of a node that came and went between two looks.

What the code is held to:

- `node::model_archive::a_restore_gives_back_what_the_nodes_hold` takes the model's steps
  on two real nodes of one list (segment log, summaries, retention, a `file://` store
  behind a fault switch): batches given to one node or both as replication gives them,
  each node's pass, a store that is away, a PUT unanswered or torn, each node's
  retention, a delete, a restart, a node that puts no heartbeat for longer than the bound
  and comes back. At any moment a restore of an empty node from the store alone is not
  refused (Sound), holds only batches that were appended (Loud) and of each log a run
  without a hole (Joined); once both nodes hold all and have passed, a reader of the
  restored log gets what the nodes' readers get, to the end (Whole), nothing of a deleted
  stream (NoResurrect), and no sequence is in two chunks unless a node was away or
  restarted (Single). 3,000 cases pass. It found one defect in the code: a log that
  failed while a node looked at everything was not looked at again until the next hour
  (`[Pass(1), Append(0, 1, 2), Restart(0), Tear(0), Pass(0)]`, in proptest-regressions).
- An example a rule in the same module: `a_batch_is_in_the_archive_once_though_every_
  node_holds_it` (First, Single, and the bytes: one copy), `another_node_takes_over_from_
  what_the_store_holds_and_gives_back` (Resume, Lapse, Yield, Ahead: the chunks are
  0..4, 4..8, 8..12 whoever put them), `a_chunk_counts_only_once_the_store_gives_it_back`
  (Confirm, Reads, the lag), `a_delete_and_a_trim_reach_a_packed_archive_as_marks` (Gone, Lowest,
  Begin, as marks in the next pack since an earlier change), `what_retention_drops_while_the_store_is_away_is_counted` (Begin under a hole,
  and the count), `what_retention_drops_before_the_first_chunk_is_counted_or_said_unknown`
  (the count before any chunk, and a beginning the node cannot vouch for),
  `a_pass_puts_only_what_its_sync_made_durable` (Bound: a pass held after its sync while a
  batch is written under write caching puts nothing past the sync's LSN), `a_restore_refuses_an_object_that_does_not_read_or_is_missing` (Verify,
  Begin, and a name that is not the archive's), `a_batch_a_node_replaced_is_archived_as_
  it_is_now`.
- The destinations (not in the model: one log has one): `a_tenant_s_batches_go_to_its_
  destination_alone` (each store holds its tenants' prefixes and no byte of another's
  stream's name; a destination that is away holds up no other; one tenant restored alone;
  a tenant that names another destination is followed) and `a_destination_the_node_lacks_
  is_refused_and_never_replaced_by_another`. That no object holds two tenants' data is by
  construction: an object is a chunk of one writer log, under its stream's scope
  (`archive::props::a_stream_s_scope_is_its_tenant_s_alone`).
- `archive::props`: a chunk round-trips and refuses every byte flipped, every cut,
  another log, another range, another version, a batch missing or twice, and a beginning
  past its first sequence; a chunk's name comes back and sorts as its sequences; the
  parts of the control plane's state round-trip, each holds its tenant alone, and
  together they are the state.
- `features/archive.feature`, on real processes: the bytes in the store against the
  batches' (1.001 of one copy on three nodes); the archiver killed and another taking
  over within the bound; two tenants with a destination each, one away, one tenant
  restored alone; all disks lost, the nodes started again empty, and everything restored;
  an object damaged or missing; a log turned over while the store is away.

Not verified:

- **Liveness.** The model checks safety only: that every durable batch is archived in the
  end, while some node of its list stays fresh, is not checked (the checker could take a
  fairness property at these bounds only with the state space it already fills). In the
  code it rests on passes running every `interval_ms`, a look at everything that fails
  being taken again at the next pass while the logs the node knows of go on
  (`a_look_at_everything_that_fails_is_taken_again_and_its_logs_wait`), a listing's deadline being a
  page's, not the whole listing's, and the listing of the whole destination being a task
  of its own that passes do not wait for beyond their look (they go on beating and
  archiving), begun after a beat at which the node does not wait and used only if no
  takeover, lapse or end of a Handover came since (an epoch). The model's List is of one
  log: the sweep's listing and its order are not in it; the tests that hold the code to
  them are `a_destination_whose_listing_outlives_a_look_is_still_archived`,
  `a_listing_longer_than_the_takeover_bound_stops_no_node` and
  `a_look_at_everything_follows_the_beat_that_ends_a_handover` (the review of d9ca169:
  a listing taken before the beat that ended a Handover missed the other archiver's
  last PUT, and a deleted log's chunk came back).
- **Deadline's clocks.** The model's Deadline is the code's rule (no PUT in flight when a
  heartbeat goes stale: a call is made only if its deadline ends within the look). That
  the look, three quarters of `takeover_ms` by the node's clock from before its
  heartbeat's PUT, ends before the store's clock calls the heartbeat stale is assumed
  (the two clocks' rates within a quarter of each other), not checked;
  `a_pass_that_outlives_its_look_puts_nothing_more` holds the code to the rule with every
  call slowed.
- **Three nodes**, under the look: out of reach (above). Each rule's trace needs two;
  that a third changes nothing the two do is not checked.
- **Time.** The model has no clock. That a batch is archived within the lag, and after
  an archiver is lost within `takeover_ms` and a pass more, is that a pass runs every
  `interval_ms`, that a heartbeat is put first in each, and that the store's clock orders
  the heartbeats: the acceptance scenario measures a takeover (4.7 s with a bound of 5),
  and nothing proves it. A store whose clock runs backwards between two listings is
  outside what was thought of.
- **That the overlap of a takeover is one pass.** Ahead says an archiver that knows
  where the archive ends is not behind the store; a node that is taken for gone while it
  is in a pass goes on to the end of that pass (the model's Put has no duration).
- **That an acknowledged batch is in the archive.** It is in the archive once its
  stream's archiver holds it and has passed. An acknowledged batch is on two nodes
  (`Replication` (`crates/models/src/mesh_a.rs`)), and the archiver may be the third until repair brings
  it: the two models are not composed, and the lag of a node does not show what it does
  not hold yet.
- **A disk lost.** The model's Crash keeps the node's log. A node that starts on an
  empty disk removes nothing (it trims nothing it does not hold), and goes on from what
  the store lists: the acceptance scenario starts a whole cluster again on empty disks
  before the restore.
- **The destinations and the control plane's parts**: at the code only (above). A
  node taken for gone that puts an older state late is put over within the minute
  (`a_state_put_late_by_a_node_taken_for_gone_is_put_over_within_the_minute`). That a
  node's copy of the tenants has a destination's name before it takes a key of that
  tenant rests on the control plane's order of commands (`crates/models/src/control.rs`), not on this
  model.
- **A batch a node holds that no majority held** is archived by that node if it is the
  archiver, until `yield_to_majority` replaces it and the log is put again.
- **Other bytes under one identity** are not in the model (its batches have no bytes).
- **A restore beside a running cluster.** Restore is one step of the model: the store
  stands still while it is read.
- **Kani**: only the heads. `archive::proofs` prove a chunk's and a pack's head
  (`any_chunk_head_is_refused_or_holds`, `any_pack_head_is_refused_or_holds`, `leader0-node`,
  an earlier change) and a pack's index (`any_index_is_refused_or_holds`, `leader0-cluster`) refused or
  whole; the batches inside go by `archive::props` and the libFuzzer target `archive`.

## Deletes followed to every copy: `crates/models/src/deletes.rs` (`Followed`, `FollowedDisk`), `node::model_followed`

The deletion bound (docs/ARCHITECTURE.md, "Deletes followed to every copy"). One stream on two
nodes, deleted once; each node's pass (the cleaner, the packs' removals, the archive's pass)
comes at least every `Every` ticks while it is up; a node down for the delete learns of it by
repair within `Repair` ticks of being back; nodes crash and restart, and the stores fail to
answer a removal. `Followed`: past `Bound` after the delete, nothing of the stream is in the
packs' store or the archive, nor on the disk of a node that is up; a node's time down since
the delete is added to its bound, the longest such time to the stores' (the first node up
archives), and a pass for each crash, restart and failure since the delete. With `Bound` 4,
`Due` 3, `Every` 2, `Repair` 3, 2 crashes and a failure (4.2 million states, under a minute).

| Config | Rule off | Fails because |
|---|---|---|
| `MC_followed` | none | passes |
| `MC_followed_no_rewrite` | Rewrite: segments go by retention only, as before stage 12b | `Followed`: a delete is never followed to the disk |
| `MC_followed_no_delete_time` | ByDeleteTime: the bound counts from when the node applied the delete | `Followed`: a node down for the delete learns of it by repair, and holds the bytes past its bound |
| `MC_followed_no_persist` | Persist: what is doomed in RAM only | `Followed`: a restart finds the floor in the summary and dooms nothing again |
| `MC_followed_no_seal` | Seal: the active segment is not sealed | `Followed`: an idle node's active segment never rolls |
| `MC_followed_no_retry` | Retry: a removal the store failed is dropped | `Followed` (with two failures): the objects stay |
| `MC_followed_no_sweep` | Sweep: a node that takes over archiving looks only at what it noted | `Followed`: the delete the archiver noted and did not act on is lost with it |

`FollowedDisk` has one node's disk in detail (the review of an earlier change): sealed
segments, the active segment and spare files that were segments (they hold what they held
until a roll writes over them), the node's own bounds dropping a doomed segment before the
rewrite is due, reads that fail during it, seals with no spare ready, a delete record from a
clock ahead, batches of a deleted log durable after the delete, and a roll that crashes between
its manifest and its cut (a sealed segment's slack, the re-review of an earlier change), and the stream
deleted again, its bytes on the disk or not. `Followed`: past the bound
(the node's time down, and a pass for each crash, start, failure and late batch added) no file
of the node holds the stream; `NothingElseLost`: no other stream's retained batch is dropped;
`Said`: while one may, the gauge says so; `Cleared`: nothing is doomed that no segment holds
(a step no segment clears says for good that a delete is not followed). Segments 2, skew 1, a late window of 3, a crash and
a failure, a clock of 12 (about 220,000 states, seconds).

| Config | Rule off | Fails because |
|---|---|---|
| `MC_disk` | none | passes |
| `MC_disk_no_clamp` | Clamp: the record's time as it is | `Followed`: a fast clock where the delete was made postpones the rewrite here |
| `MC_disk_no_late_time` | LateDeleteTime: a late batch doomed at its arrival | `Followed`: its rewrite comes half the bound after it |
| `MC_disk_no_remove` | RemoveDoomed: the node's bounds recycle a doomed segment | `Said`: a spare holds the bytes after the scrub, and the node says nothing is left |
| `MC_disk_no_residue` | Residue: only a rewrite scrubs the spares | `Followed`: the bounds dropped the doomed segments first, nothing is doomed, and a spare keeps what an earlier drop held |
| `MC_disk_no_residue_said` | the same | `Said` |
| `MC_disk_no_abort` | Abort: what does not read goes with its segment | `NothingElseLost` |
| `MC_disk_no_slack_cut` | SlackCut: the scrub cuts only the spares and the active tail | `Followed`: a sealed segment keeps what its recycled file held past its records |
| `MC_disk_no_slack_cut_said` | the same | `Said`: the residue is cleared while that slack holds the bytes |
| `MC_disk_no_held` | Held: a delete dooms the log as far as the stream's top ever was | `Cleared`: the stream deleted again after a pass removed its bytes dooms its old top, below the log's first LSN, and no pass clears it (CI's counterexample to `node::model_followed`, an earlier change's run) |

At the code, `node::model_followed` takes any mix of batches of three streams, deletes, waits,
passes and restarts on one node, and after each pass searches every file of the node's
directory for the bytes of each batch a delete made half the bound ago doomed: none may be
there (the active segment sealed, the files removed and not kept as spares), every other
stream is served whole, and the gauge says 0 exactly when nothing is doomed. With the rewrite
off, the seal off, the files recycled or the checkpoint's field not read back it fails. A
test with a node cap checks that a cap's drop still keeps its files as spares, and that a
delete's leaves none of the deleted log's bytes in any spare or recycled segment's tail. Two tests take
the review's blockers: the cap dropping a deleted stream's segments before the rewrite is due
leaves no file with its bytes, and the node says the spares are still to scrub until they are;
a record of another stream that does not read during the rewrite stops it, and once it reads
again the rewrite drops the deleted bytes and every batch of the other stream is served.
`store::props_doomed` checks the staircase (`Inner::doom`) against every delete kept, deletes
after a trim of the log's head among them (none dooms below the floor), and a
unit test what a delete dooms (the deleted log's last record, or the log so far for a log that
holds nothing). `node::model_archive` checks the archive's gauges, a restart included, and that a delete stays noted until the node has looked
at everything.

Not in the model:
- which records a delete dooms (the model's node holds its bytes or not): `store` unit test
  and `node::model_followed`;
- a node away for longer than its peers keep the delete's record (it never learns of it:
  `Delete`, Not in the model);
- what a store keeps itself (versions, replication), and a device's blocks under a removed
  file; spare files and a recycled segment's tail are the code's (`node::model_followed`'s
  cap test);
- Kani: nothing here decodes bytes from disk but the checkpoint's field, which
  `summary::props` round-trips and damages.

## A restore of the tenants: `RestoreTenants` (`private:crates/models-private/src/archive_tenants.rs`), `node::model_archive`, `tenants::model`

Modelled after an earlier change's acceptance run found it, before the fix. A restore of the tenants
(`leader0-node restore-tenants`) committed the commands that make each tenant's part of the
state one at a time, while the new cluster's passes archived that state again. One tenant,
archived whole to its destination by the cluster that is lost; the new cluster is lost at
any moment and restored again from what the archive holds then (`L` = 2). Kept: what a
restore takes of the tenant holds all the archive had of it.

| Rule | Config that turns it off | Fails | What goes wrong |
|---|---|---|---|
| Atomic | `MC_restore_tenants_one_by_one` | Kept | a pass between two commands puts a part without the key in the default destination (no destination named yet), home there by what it says and newer than the whole part: the cluster lost then is restored without the key |

`MC_restore_tenants_archive_first` (`\* expect: Kept`) keeps why the smaller change does
not do: the destination committed first sends the part without the key over the whole one.
With Atomic (each part one `Command::Restore`, all or none), `MC_restore_tenants`
holds: 9 distinct states, under a second. The code's model test loses the new cluster after
every command (`a_restore_lost_before_it_is_archived_again_keeps_the_tenant_s_keys`), and
its property any tenants anywhere (`a_restore_lost_anywhere_gives_back_the_tenants_the_archive_held`):
the property found the same loss of the deleted ids, the cluster's part, when each was
restored by itself, and a restore takes them as one command too. `tenants::model` checks
that the restore's commands make the state, that each is one part's, and that one refused
changes nothing.

What a restore takes from each part (findings 5 and 6): a tenant's part gives
that tenant alone, and the deleted ids are the default destination's, where a pass puts them
(`State::is_part_of`, checked in `Archive::tenants`); a part under one tenant's name that
names another tenant, or deletions, is refused (passed over with `--lossy`). A restore
`--from` a store given by url takes the config's archive's deleted ids for the tenants as
for the data. Checked by `archive::model::a_restore_takes_from_each_part_only_what_its_place_holds`
(a misplaced `_/control`, a part naming another tenant, a part naming deletions, and the
config's deleted ids, of all tenants and of one) and `features/archive.feature` (a forged
part refused; a restore of the tenants from an old copy brings back no tenant deleted
since). Not modelled: a check of one object's content, not an interleaving; RestoreTenants
is unchanged.

Not verified: a restore into a cluster that was given tenants of its own meanwhile, or
two operators restoring at once; the chunks' restore is `Archive`'s.

## A Community node's backup and restore: `crates/models/src/restore.rs` (`Restore`), `backup::props`

Modelled before it was built (the design notes, B2). `leader0-node-single backup`
writes a stopped node's every writer log to one file, a pack of the archive's format (`PCAP`
1 of chunks `PCAR` 2: no new format, and the decoders are the archive's, `walk_index` under
Kani); `restore` puts it back into an empty node. The model: two backup files of other
contents, 3 chunks each, one chunk of the first damaged or none, the restore killed at any
step (2 crashes) and run again with either file, and the node started at any point by either
edition. Invariants `OneBackup` (the node never holds chunks of two files), `NoPartialServe`
(it never serves some of a backup's chunks and not the others), `EmptyOnDamage` (a damaged
backup writes nothing) and `Finishes` (no end where the node neither serves nor restores).
The two files are of one length, so a name that is the length alone cannot tell them apart.
Under a second.

| Rule | Config that turns it off | Fails | What goes wrong |
|---|---|---|---|
| verify | `restore/MC_restore_no_verify` | EmptyOnDamage | a damaged chunk met after the first was taken: the node holds part of the backup |
| mark | `restore/MC_restore_no_mark` | NoPartialServe | killed after a chunk and before the marker: the node serves that chunk alone |
| unmark_last | `restore/MC_restore_unmark_early` | NoPartialServe | the marker gone before the last chunk, then killed: the rest never comes |
| refuse | `restore/MC_restore_no_refuse` | NoPartialServe | killed in the middle, then started: a marked node serves what it holds |
| refuse_enterprise | `restore/MC_restore_no_refuse_enterprise` | NoPartialServe | killed in the middle, then the same directory started by the clustered node (found in review of an earlier change) |
| resume | `restore/MC_restore_no_resume` | Finishes | killed in the middle: the node is not empty, refuses to serve, and is refused a restore |
| named | `restore/MC_restore_unnamed` | OneBackup | killed in the middle of one file, run again with another: the node holds both (found in review of an earlier change) |
| digest | `restore/MC_restore_named_by_length` | OneBackup | the marker before the audit of 2026-12-10, the file's length and a CRC-32C of its sealed index (the same for every index: a CRC over a message and its own CRC): killed in the middle of one file, run again with the other of the same length, the node holds both. Kept as that bug's counterexample |

The code (`leader0_node::backup`) names each rule where it keeps it: `verify` (the binary
checks every chunk before it opens the node), `restore` (the `restoring` marker written
durably first, naming the file by its BLAKE3 digest, which `verify` computes over the whole
file and hands the restore with the open file and its index (`Verified`), and removed after
the checkpoint; a marked node is refused a restore of another file, and one marked by the
older marker (version 1, without the `leader0-restore 2` prefix) is refused saying to empty the
directory), `unfinished` (in
`LocalNode::open_with`, which the Community `LocalNode::start` and leader0-cluster's
`Node::open_with` both take; the restore alone opens a marked directory, through
`LocalNode::open_restoring`). `backup::props` takes the model's steps at the real node: a
restore killed after any chunk is refused a start by either edition and a restore of another
file, and finishes when run again with its own
(`a_restore_killed_after_any_chunk_is_refused_a_start_and_finishes_when_run_again`); any byte
changed or the file cut anywhere is refused (`a_backup_with_any_byte_changed_or_cut_short_is_refused`);
a restore killed and run again with another file of the same length, of other streams or of
the same layout with other bytes, is refused and then finishes with its own file's streams alone
(`a_restore_run_again_with_another_backup_of_the_same_length_is_refused`, failed first: audit
2026-12-10), and a node marked by the older marker is refused any restore
(`a_restore_into_a_node_marked_by_the_older_marker_is_refused_saying_what_to_do`). No Kani proof
is added: no decoder of bytes from disk changed (the marker is compared whole, not decoded, and
the file's decoders are the archive's, as before); the digest is BLAKE3's (`blake3`, already
leader0-node's for `export`, now always);
an empty node restored holds every batch byte for byte and the reader group's position,
through a restart (`a_restored_node_holds_every_batch_and_position_of_its_backup`); a delete
holds across a backup and restore (the floors' log is in the backup:
`a_restored_node_refuses_what_a_delete_refused_before_the_backup`). The node's log keeps one
process on a data directory at a time (`leader0_storage::LOCK`: the node, a backup, a restore,
either edition: `a_backup_or_restore_of_a_running_node_s_directory_is_refused`). `features/community.feature` runs each
at the binaries: back up, wipe, restore, and read every acknowledged batch and the saved
position; a restore killed after its first chunk, both editions' nodes refusing to start, a
restore of another file refused, and the restore run again; a file with a byte changed or
cut short refused with the node left empty.

`EmptyOnDamage` holds per file read: the binary checks the file whole, then the restore reads
it again. A file changed between the two (swapped, or damaged on its disk) fails the restore
at the chunk that does not read, after the chunks before it were taken; the marker stays, so
the node does not serve them (`NoPartialServe`), and the operator runs the restore again with
a good file or empties the directory.

Not verified: a backup of a running node (refused: the node's log holds the directory), a node with a `packs` store (refused: its packed logs are in the store), and the
backup file's own write past `rename` and the directory's fsync (a backup killed before leaves
no file under its name, and its `.body` and `.part` files of its process beside it).

The archive's tenant seam (the design notes, "Clustering in Core"; a refactor of
`crates/cluster/src/archive.rs`, no change to the store's layout, the control part's format
(`PCAC` 2) or any rule of the Archive and RestoreTenants models above): what a pass and a restore
ask of the tenants is the `archive::Scopes` trait (each tenant's named destination, which are
deleted, which the node's copy knows, the parts of the state to put, encoded and never empty) and
`archive::Homes` (what a restore goes by), and `archive/tenants.rs` is everything that reads
`control::State`: `encode_control`/`decode_control` (still `archive::`), `Archive::tenants`,
`deleted`, `homes`, and `Scopes` for a `Node`. A cluster without tenants (Core's) answers none: every
stream goes to the default destination and nothing is put beside its packs; `object_store.destinations`
is accepted there and used by no stream (a tenant selects one). The same tests cover it as before
(`archive::model`, `node::tests::model_archive`, `features/archive.feature`, the `archive_control`
fuzz target and Kani's `archive::proofs`), moved lines unchanged.

## The audit log: `Audit` (`private:crates/models-private/src/control_tenants.rs`)

**Models.** The control plane's committed entries and a leader's entries not committed yet
(which an election drops); actions proposed, committed and applied; any node (a deposed
leader too) that appends an action's record to the tenant's audit stream and proposes its
drain; crashes that lose a node's memory, not the log. The audit stream is a set of batches
by identity: the same identity and bytes are stored once; it refuses the records of
`Refused` every time (a delete floor above them, other bytes under their identity).

**Abstracts away.** Raft itself (the library's, `consensus.rs`), several tenants (each has its
own count and stream: the rules are per tenant), refused commands (they make no record), the
bound on pending records, and the stream's own replication (`Replication`).

**Checks.** `NoneUncommitted`: every record is of a committed action. `AtMostOnce`: no action
has two records. `Kept`: every committed action is recorded or still pending in the state
or dropped (nothing is lost unsaid). `DropsRefused`: only a refused record is dropped.
`NoWedge`: no record the stream would take waits behind one it refuses. `NoWaitOnStored`: no
record waits behind one the stream already holds (the model's `Order`: a node appends a
tenant's records in order, each once the ones before it are in the stream or dropped, not
once their drains commit). Not checked: that a pending record is appended while a leader lives long
enough (`Live`; the model test's end and the scenarios check it).

| Config | What | Result |
|---|---|---|
| `MC_audit` | the rules as built, 2 nodes, 2 actions (one refused), 2 crashes or elections, records appended in order | holds, 897 states |
| `Nightly_audit` | the same, 3 of each | holds, 258,733 states |
| `MC_audit_waits_on_drain` (expect) | the drain before: only the first pending record is appended, until its drain commits | `NoWaitOnStored` fails: the second waits behind the first, stored, for as long as its drain does not commit (CI: `props_audit`'s delete never reached the stream on a control plane slow on its disk; `node_tests::props_audit::a_record_stored_holds_up_none_after_it_whose_drain_is_slow` failed first) |
| `MC_audit_wedged` (expect) | the first version: the drain goes in order and stops at a record it cannot store | `NoWedge` fails: the second action waits behind the refused first, for good (found in review; `props_control::a_floor_on_an_audit_stream_from_before_the_audit_log_wedges_nothing` failed first) |
| `MC_audit_no_outbox` (expect) | the proposer keeps the record in memory, not the state | `Kept` fails: it crashes between the commit and the append |
| `MC_audit_numbered` (expect) | the sender numbers the record | `AtMostOnce` fails: a new leader sends it again under another number |
| `MC_audit_drain_first` (expect) | the drain is proposed before the append is acknowledged | `Kept` fails: the drain commits and the appender crashes |
| `MC_audit_on_propose` (expect) | the record is sent with the proposal | `NoneUncommitted` fails: an election drops the entry |

**Code.** Propose is `Node::control`'s `Control::Tenant` and `Control::Delete` (`Node::logged`);
apply is `control::State::apply` (`Command::Logged`, `Drained`); Record and ProposeDrain are
`Node::drain_audit` and `audit_one`, with `control::audit_batch`; Skip is its tenants that
wait and its records dropped. Drain is `propose_drains`, beside the passes (one at a time):
a drain waits for the control plane's commit, up to `consensus::PATIENCE` on a slow disk,
and a record appended after it waited that long behind one already in the stream, per
pass (the model's `Order::Append` holds only with no drain between appends;
`node_tests::props_audit::a_record_stored_holds_up_none_after_it_whose_drain_is_slow`, which now
checks the second lands within that deadline of the first, failed first at 5.0 s). `props_control::a_record_the_store_refuses_is_dropped_and_counted_and_the_others_go_on`
and `a_tenant_whose_audit_nodes_are_down_holds_up_no_other_tenant` (5 nodes, two down)
check it on the node; `node::props_audit` that a delete whose record is refused is not done,
and that a record stored whose drain does not commit (the control plane's commits held)
holds up none of its tenant's after it. `tenants::model_audit` takes the model's
steps against a reference (the applied commands in commit order: each tenant's records
numbered from 0), with a node that may append any pending record, crash, or drain only what
it was acknowledged for, and checks the three invariants, that a record says what was done,
that no identity is ever sent with other bytes, and that a leader that lives empties the
pending ones. `tenants::model_audit::only_a_tenant_s_command_is_recorded_and_the_pending_are_bounded`
has the refusals and the bound by example. `props_control::every_action_on_a_tenant_is_in_its_audit_stream_once_and_nobody_writes_it`
(the tenant suite's `tests/control.rs`: 5 nodes, tenants whose streams the leader, whichever it is, holds and
does not) checks the node: every action once, in order, on every node, a delete recorded,
nothing for a stream of no tenant, a client's forged `Logged` or `Drained` refused, the stream
unwritable and undeletable, nothing pending at the end, with the first leader deposed alive (its
peer links cut) after the first records: no node that never led appends one
(`leader0_control_terms_led_total`, counted before a drain in a term; the model lets any node
append, and the code keeps it to a node that leads). The check before read the leader gauge
at the end, which a deposed leader reads 0 on, and failed once in CI on an early election
(it failed every time once the test deposed the leader). `features/audit.feature` checks it on
real processes with a node killed while the actions are taken and started again.

## The Enterprise entitlement: `private:crates/models-private/src/entitlement.rs`, `entitlement::props`, `node::props_entitlement`

**Models.** One node, a clock, and the entitlement file the operator mounts. The vendor writes
a signed file that expires earlier or later, a file nobody signed, none, or one the node
cannot read (the licence infrastructure is away). The node loads it at start and on its timer,
crashes (and forgets what it held), serves writes and reads, creates tenants, takes a list one
node longer, and drops a node (auto-replace).

**Abstracts away.** The signature itself (a file is signed or not: ring's ed25519), the
cluster (each node reads its own file; a list one refuses leaves it on its own, as
`Placement`'s node that has not learned), tenant isolation and durability (no step of
theirs reads the entitlement: `DataPathNeverRefused` is that), and the limits' race below.

**Checks.** `DataPathNeverRefused`: no write, read or start is refused because of the
entitlement. `ExpansionNeedsPolicy`: a tenant is created only while the last validly signed
policy the node read has not expired. `WithinLimits`: tenants within the policy's.
`KeepsLastPolicy`: a missing, unreadable or unsigned file takes away nothing the last valid one
allows. `NodesNeverRefused`: a list of nodes is never refused because of the entitlement (the
file's `max_nodes` is read and not enforced: a cluster of any size is Core), so a lapsed
licence never leaves the data with fewer copies.

The safest default for a missing or unsigned file is the model's to say: no policy, so
expansion is refused and the data paths are served. Refusing to start fails
`DataPathNeverRefused`; granting expansion fails `ExpansionNeedsPolicy`.

| Config | What | Result |
|---|---|---|
| `MC_entitlement` | the rules as built: 3 clock steps, files of 2 expiries, unsigned, missing and unreadable, 2 tenants allowed | holds, 180 states |
| `MC_data_asks` (expect) | writes and reads ask the entitlement | `DataPathNeverRefused` fails |
| `MC_start_needs_policy` (expect) | a node with no valid policy does not start | `DataPathNeverRefused` fails |
| `MC_ungated` (expect) | tenant creation does not ask | `ExpansionNeedsPolicy` fails |
| `MC_unverified` (expect) | an unsigned file is a policy | `ExpansionNeedsPolicy` fails |
| `MC_expiry_at_load` (expect) | the expiry is checked when the file is read, not at each expansion | `ExpansionNeedsPolicy` fails: the clock passes it between two reads |
| `MC_missing_grants` (expect) | no file at start grants expansion | `ExpansionNeedsPolicy` fails |
| `MC_drops_last` (expect) | a file that fails to load drops the policy | `KeepsLastPolicy` fails |
| `MC_no_limits` (expect) | tenants are not counted | `WithinLimits` fails |
| `MC_nodes_gated` (expect) | a list of nodes asks the policy | `NodesNeverRefused` fails: a lapsed cluster cannot take a node back |

**Code.** Load is `entitlement::Entitlement::open` and `reload` (the timer in `Node::open_with`);
the expansion check is `Entitlement::allows`, `create_tenant` (called from `Node::control`'s
`Control::Tenant` before a `CreateTenant` is proposed); `Node::adopt_list`, which the operator's
`Control::Place` and the lists learned from peers both go through, asks it nothing.
`entitlement::props` checks the file round-trips, that a customer's name is signed
whole or refused (one of no bytes or past 64, which its one length byte cannot say: an earlier change), that
any byte changed, cut or added is refused, that another key's file is refused, that expansion follows the rule spelled
out for any policy, time and counts (with and without a policy), and that a reload keeps the
last valid policy. `node::props_entitlement` checks a node: a tenant past the limit refused, and
a list past `max_nodes` taken; the file expired and read again on the timer; then a tenant
refused, an append, a read, a key for an existing tenant and any list served; and the gauge. Kani's `parse_accepts_only_its_format` (`#[cfg(kani)] mod
proofs` in `private:tenant-suite/src/entitlement.rs`) proves the decoder never panics on any 88 bytes
and accepts only its magic, its version and its own length. `features/entitlement.feature`
checks it on real processes: a file the vendor signs with `leader0-node entitlement sign` and the
tests' key as openssl writes it, an expiry, a file that can no longer be read (and a node
restarted then), and a node joining a lapsed cluster.

The vendor's side, `leader0-node entitlement sign` (the design notes), is
`Policy::issue`, `vendor_key` and `expiry_ms`: `entitlement::props` checks that an issued file
decodes under the vendor's key alone and that one expired when issued is refused, that an
openssl PKCS#8 key (its PEM checked against what `openssl pkey` writes) is read and a P-256 one
refused, and that an expiry is ms or a calendar date,
each date from 1970 to 9999 the day after the one before. Not verified: the CLI's argument
parsing and file writes (`src/bin`, which the formal gate leaves out); the scenario runs them.

The key a published image trusts is checked where the image is built: `image.yml` runs
`private:scripts/entitlement-check.sh` in each image it builds, a one-node config naming an entitlement
file (any file: a node with a key starts whatever it says), and fails on a node that refuses it
as built without a key. A release tag fails the job; main warns and publishes (a repository
variable sets the key). Checked to fail on a release build without the key and pass with one.


## A client's link to a node that failed: `client::props`

`MeshClient` (`crates/wire/src/client.rs`) keeps one link per node, dialled by one request at a
time, as a node keeps its peers' (`node/peer.rs`). A node whose dial failed, or whose link
closed or brought nothing back for a whole timeout, is marked down for 250 ms (`DOWN`): a
request skips it to the next node. Once that passes, one request dials it again; the others
skip it while that dial is under way rather than queue behind it. The ack is untouched: which
node a client asks first is free in every model (any node accepts any append, and a retry of
the same bytes elsewhere is a duplicate or a store).

**Found** (an earlier change). The harness's 3-node cluster under 20k events/s held 1%+ of appends
for the whole fault when the node they tried first was frozen, killed or cut off: p99 4.9 s,
3.9 s, 5.9 s. Every request queued on the node's link to dial it in turn, and a frozen node
takes the TCP handshake and never answers the hello, so the n-th request waited n timeouts.
Test that failed first:
`client::props::a_frozen_node_costs_an_append_at_most_a_dial_and_the_next_ones_nothing`
(16 appends at once took 4.8 s, 16 dials of 300 ms); scenario
`features/mesh.feature`, "Appends from many producers keep being acknowledged within the
failover timeout while the node they try first is frozen".

**Found** (a client whose node was killed: one stream waited 1.5 s, with the hedge or without).
The first append a producer starts at a node (`MeshClient::start_append`) dialled it, and waited
for its hello as long as a request may take, nothing else of that producer sent meanwhile; its
own comment promised a hedge delay. A node that is started again and not ready takes the
connection, as a frozen one does. The others found the dial under way and passed the node over,
so it was one stream. Now the append goes to the next node after `DIALLED` (50 ms), the dial goes
on, and appends pass the node over until it is answered. An append that dials its node itself, and
the question where a stream is, go on as soon, though the client's `hedge_after` is longer or the
node was slow; once the dial is answered, an append is hedged as any other
(`an_append_whose_dial_was_answered_is_hedged_as_any_other`). Tests that failed first:
`client::model_nodes::an_append_whose_node_says_no_hello_goes_to_the_next_node_and_is_not_held`
(1.5 s), `client::model_nodes::an_append_that_dials_its_node_goes_on_though_its_client_does_not_hedge`;
scenario `features/mesh.feature`, "Producers that start while their stream's node is frozen are
acknowledged by another before the client's timeout" (1.77 s). No model changes: an attempt
at a node that was sent nothing is not one of `client/MC_hedge`'s.

**Following the leader.** A hedge costs a second copy whenever a node is slow, so not every client
hedges, and a client that does not waits out its timeout at a frozen node. In a cluster whose nodes
elect a leader, a node may say which one it follows (`ControlResp::Nodes::follows`); the rules by
which a client then moves its appends are clients/ARCHITECTURE.md's R21. A node of this repository
leaves the field out: its clients do as before. The model is `Follow` (`crates/models/src/follow.rs`):

| Config | Rule off | Fails |
|---|---|---|
| `client/MC_follow`, `MC_follow_two_faults`, `MC_follow_four`, `MC_follow_unheard_and_frozen` | none | (holds) |
| `MC_follow_untold` | `told`: a node says whom it follows | `Ends` |
| `MC_follow_home_unasked` | `asks_home`: the home is asked too, and left only by a rule below | `Once` |
| `MC_follow_waits_for_home` | `silent`: a home that does not answer is left | `Ends` |
| `MC_follow_nobody` | `nobody`: a home that follows nobody is left | `Ends` |
| `MC_follow_old_leader` | `newer`: a home that names an older term is left | `Ends` |
| `MC_follow_any_name` | `by_term`: and not for any other name | `Once` |
| `MC_follow_one_other` | `in_turn`: the others are asked in turn | `Ends` |
| `MC_follow_first_name` | `last`: the leader named last counts | `Ends` |
| `MC_follow_remembers` | `forgets`: a move forgets what was said before it | `Once` |
| `MC_follow_not_resent` | `resends`: what is unanswered goes to the new home | `Ends` |
| `MC_follow_closed` | `closes`: a home whose connection closes is left | `Ends` |
| `MC_follow_refused` | `refused`: and so is one that refuses the dial | `Ends` |
| `MC_follow_no_timeout` | `times_out`: a home silent for the whole timeout is left | `Ends` |
| `MC_follow_next_of_list` | `on`: such a next node is the next in turn after the last, not the one after the home | `Ends` |

The model found the last: with the leader out of this client's hearing and the node after it frozen,
"the next node of the list" was the frozen one each time, the others named the leader each time, and
no third node was ever tried. The attempts a move leaves behind, and a refusal beside them, are
`client/MC_hedge`'s. The tests that failed first, against the client before: all of
`client::follow::model_follow` but the pure ones, and `leader.feature` (a wait of the timeout, 1.5 s).

Not verified: the times (no model has a clock: the tests have a paused one, and the scenario bounds a
wait at half the timeout on a CI runner); a node that fills the field itself (none here does: a relay in
front of each adds it); the order of what a move sends, by the tests alone. Known and accepted: a
client that alone does not hear a leader the others hear waits out its timeout, longer where a node
cut off also names itself; a node over 25 ms away counts as silent, so its appends move to the leader another
names, a second copy at most; an owner's appends, a delete, a commit and a read do not move.

**Hedged appends.** A link that goes silent with appends in flight still cost each of them a
whole timeout (p99 1 s under freeze and isolate in the harness, the appends sent before the
client could tell). Now an append not answered within `hedge_after` (25 ms), or four of the
node's round trips if longer (`Link::hedge`, an average of its answered appends, late ones
included), is sent to the next node too, the very bytes, and the first answer that settles it
is taken. The attempt left behind runs to its end in a task of its own, so a node that never
answers is still marked down by its timeout as above. This is a protocol change between client
and nodes, modelled in `client/MC_hedge` and `mesh/MC_append_hedged` (table above), with a
config per rule that fails without it. A request that waited for another's dial of a node
that failed is told so, and does not dial it again: the attempts left behind at a frozen node
would otherwise dial it one after another, holding its dial for a timeout each
(`client::props::the_attempts_left_at_a_frozen_node_do_not_dial_it_one_after_another`). Not verified: the hedge
delay's adaptation (timing; no model has time), which
`client::props::a_node_known_to_be_slow_is_given_four_round_trips_before_a_hedge` reaches.
Test that failed first: `client::props::a_hedged_append_settles_as_the_nodes_tried_in_turn_say`
(an ack behind a silent node came after the 4 s timeout); scenario `features/mesh.feature`,
"Appends in flight to the node they tried first are acknowledged by another within a hedge
delay when it freezes".

## A pipelined producer: `Pipeline` (`crates/models/src/client.rs`), `model_window`

One writer log's throughput is its window over the round trip. The SDKs' producers keep up to
128 batches in flight, within 8 MiB of them (`MAX_IN_FLIGHT`, `MAX_IN_FLIGHT_BYTES`; Go's
`MaxInFlight`, `MaxInFlightBytes`); it was 8 batches, which held a log of single-event batches
to 8 a round trip (the market-data benchmark's unbatched profile: 41.6 s p99 at scale 1, the
queue in the client growing without bound). The window's size is no rule of the protocol: the
rules are what a producer does with the batches in flight, and the model checks them for any
window up to its bound.

**Models.** `Producer::flush` and `take_oldest` (Rust), `Flush` and `finish` (Go): one writer log,
three single-event batches, a window of up to 3; the nodes as one store of `(epoch, seq)`
slots, first content kept (which node an attempt reaches, a failover and a hedge are
`MC_hedge` and `mesh/MC_append_hedged`); an attempt's request or answer lost, `append` trying the
same bytes again or its deadline passing with the outcome unknown; outcomes taken in any order
(Rust's `JoinSet`, before) or oldest first; a refusal that lasts (a token revoked) or is the
batch's alone; the application sending a refused event again. Not modelled: the window's bytes
(they only make it smaller; `model_window` checks them at the code); the nodes' dedup window
(`DedupGap`, below: an event sent again under the dedup id of a copy stored past a gap was
dropped, unread); outcomes that never settle by a resend (a node of
an older protocol, a closed client, a panicked task: each ends the batch, `model_final` in
clients/rust, Go's `TestOutcomesThatNeverSettleEndTheBatch`); a wait dropped mid-resend
(`model_cancel`). A reader takes each epoch
from sequence 0 as far as it goes without a gap, the epochs in order.

**Properties.** `NoDuplicate`, `AckedAreRead` (once nothing is in flight or waits to be sent
again, every acked event is read), `InOrder` (what a reader reads, of the events never told
refused: the application sends those again, after newer ones).

**Rules.** `same_bytes` (an unknown outcome's batch sent again as it was), `resends` (sent again
at all), `new_epoch` (a refusal starts a new epoch from 0), and the fixes of the two findings
below: `oldest_first` (outcomes taken oldest first; one unknown at the deadline sent again in its
place, `ErrStillInFlight`/`Error::still_in_flight`, not behind the younger), `fails_younger` (past
a refused batch the younger of its epoch are told refused) and `unsure` (a refusal after an
attempt of the batch whose outcome was unknown is its outcome unknown, `ErrOutcomeUnknown`/
`Error::outcome_unknown`, and so for the younger).

| Config | Bound | Result |
|---|---|---|
| `MC_pipeline` | window 3, 2 losses, no refusal, the rules before the fixes | holds, 4,269 states |
| `MC_pipeline_new_bytes` (expect) | an unknown outcome's events sent again as a new batch | `NoDuplicate` fails |
| `MC_pipeline_gives_up` (expect) | an unknown outcome not sent again | `AckedAreRead` fails |
| `MC_pipeline_refused_alone` | window 1, a refusal of the batch alone | holds |
| `MC_pipeline_same_epoch` (expect) | the same, going on in the same epoch | `AckedAreRead` fails |
| `MC_pipeline_refused` (expect) | window 2, a lasting refusal, the code before the fixes | `AckedAreRead` fails: finding 1 |
| `MC_pipeline_refused_after_unknown` (expect) | window 1, a loss and a lasting refusal, before the fixes | `NoDuplicate` fails: finding 2 |
| `MC_pipeline_refusals` | window 3, 2 losses, a lasting refusal, the fixes | holds, 9,642 states |
| `MC_pipeline_refusals_once` | the same, a refusal of the batch alone | holds, 5,856 states |
| `MC_pipeline_refusals_any_order` (expect) | the fixes but `oldest_first` | `AckedAreRead` fails |
| `MC_pipeline_refusals_younger_acked` (expect) | the fixes but `fails_younger` | `AckedAreRead` fails |
| `MC_pipeline_refusals_sure` (expect) | the fixes but `unsure` | `NoDuplicate` fails |

**Found and fixed** (both before the window grew, and only where a stream starts refusing a
writer mid-flight, a token revoked; the window of 128 widened them). 1: a refusal while batches
of the epoch were in flight stranded the younger ones a node stored before it began: acked, past
a gap no batch fills (the Rust SDK's `Limitation:` in `acked` assumed the refusal refused those
too; it did only for those that arrived after it). Telling the younger ones refused was not
enough: a batch whose outcome was unknown at its deadline went to `unsent`, behind the younger,
whose acks were then told before its resend's refusal left them past its gap (the model's
counterexample with `fails_younger` and `unsure` alone). 2: a batch sent again after its outcome
was unknown, then refused, was told as storing nothing though its first attempt may have stored
it, so the application's resend was a second copy (Go's `append` said so within its own attempts
too; Rust's mesh client did not, by the hedge's `unknown_after_silence`). Tests that failed
first: Go `TestAnUnknownOutcomeIsSentAgainInItsPlaceAndNoAckAfterItIsTold`,
`TestARefusalAfterAnAttemptOfUnknownOutcomeIsTheOutcomeUnknown`,
`TestPastARefusedBatchTheYoungerOfItsEpochAreToldRefused`,
`TestARefusedBatchSentAgainAndTheYoungerAreToldTheOutcomeUnknown`; Rust `model_refusals` (the
same three rules; its tests could not be written against the `JoinSet` it replaces, and each
fails with its rule taken out). The Rust producer now takes outcomes oldest first, as Go's did.

**At the code.** `model_window` (Rust, proptest, 16 runs of up to 160 batches of 1 to 63 bytes
or 0.5 to 1 MiB, or of 100 to 200 small ones, to the count's bound) and
`TestABatchGoesAtOnceWhileTheWindowHasRoomForIt` (Go, 32 seeded runs, the same two kinds):
a batch goes at once while fewer than 128 are in flight and it fits 8 MiB with them (or none
is), and waits otherwise. Both failed first at the ninth small batch. An append task that
panics leaves no bytes counted in the window once none is in flight
(`a_task_that_panicked_leaves_no_bytes_in_the_window`, failed first: the window stayed one batch).

## Coalescing while the window is busy: `Coalesce` (`crates/models/src/client.rs`), `model_coalesce`

With no linger a batch grew only while the window was full, so at 128 batches a burst of
send-then-flush went as thousands of tiny batches and saturated each node's runtime thread (the
market-data benchmark: live replay p99 18 → 76 ms, saturation 684k → 54k msg/s). A window of 8
fixed that and gave back what 128 was for (one record a send: 16k → 47k batches/s). So the window
stays, and while any of a producer's appends is unanswered (`COALESCE_AT`, Go's `CoalesceAt`, 1 since an earlier change:
it was 8) what a flush is given joins one batch held, sent by the answer that leaves none
unanswered; with none unanswered a flush sends at once.

**Model.** `Producer::hold`, `Producer::attempt` and `Gate::launch` (Rust); `Producer.hold`,
`gate.send` and `gate.launch` (Go). Five single-event flushes and `k` 2; an attempt's answer on
its own task, interleaved with flushes; a lost answer, the batch sent again; a flush that finds
the window full (its bytes or batches, or a dedup id in flight) sends directly, past the batch
held. A batch is its first sequence and length, the bytes every attempt of it sends. Not
modelled here: each flush's outcome. A flush that joins the batch held keeps its own place in
flight (a rider, behind the batch's first flush, its outcome given at once), and outcomes are
taken oldest first, so a rider is told only once its batch's first has settled: acked if that was
(its events are in that batch), else past its refusal or its unknown outcome in a moved epoch,
which `Pipeline`'s `fails_younger` and `unsure` tell as they tell a younger batch stored past
the gap (`each_flush_of_a_merged_batch_is_told_its_outcome`, Go's
`TestEachFlushOfAMergedBatchIsToldItsOutcome`). The window counts batches, not riders; the bytes
bound counts both. Not modelled either: the batch limits (`model_coalesce` and `TestMergedBatchesKeepIdentityAndOrderAcrossRetries`
check them at the code), refusals and epochs (a batch held of an older epoch is sent as it is,
and told by `Pipeline`'s rules: it is the youngest in flight, taken oldest first as any other).

**Properties.** `SentNeverChanges` (every attempt of a batch is its first attempt's bytes),
`NoOverlap` (one event a sequence), `InOrder`, `NoStrand` (no batch held with fewer than `k`
unanswered: none would send it).

**Rules.** `seal` (a batch sent is no longer held), `contiguous` (events join the batch held only
while their sequence follows its own), `atomic_hold` (sending the batch held before and holding
a new one is one step under the gate's lock, as is an answer's check of `k` and its send: a first
draft of Go's `hold` let the lock go between them).

| Config | Bound | Result |
|---|---|---|
| `MC_coalesce` | 5 flushes, `k` 2, a lost answer, the rules | holds, 576 states |
| `MC_coalesce_unsealed` (expect) | but `seal` | `SentNeverChanges` fails |
| `MC_coalesce_any_join` (expect) | but `contiguous` | `NoOverlap` fails |
| `MC_coalesce_split_hold` (expect) | but `atomic_hold` | `NoStrand` fails |

**At the code.** `model_coalesce` (Rust; Go's `coalesce_test.go` the same four):
`merged_batches_keep_identity_and_order_across_retries` (proptest, 12 runs of 100 to 600 flushes
of 1 to 3 events, some of 300 KiB, compressed or not, each attempt answered after up to 3 ms
and about one in eight answers lost) against a reference that keeps every event sent: the
batches sent cover the events once each in order, in contiguous ranges of the producer's writer
and epoch, every attempt of a range byte-identical, each within the batch limits; it fails with
a retry that sends other bytes. `a_burst_without_linger_while_the_window_is_busy_goes_as_few_batches`
(2,000 flushes, at most 100 batches; failed first: 2,000), `a_flush_below_coalesce_at_goes_at_once`
and the riders' outcomes above. `model_window` and
`TestABatchGoesAtOnceWhileTheWindowHasRoomForIt` take `COALESCE_AT` into their reference.

## Large events under a dedup id: `ChunkedDedup` (`crates/models/src/chunked_dedup.rs`), `model_chunked_dedup`

An event larger than a chunk is several events of its writer log, in one batch or several, and the
nodes' dedup knows only the ids of a log's events. The producer makes the whole event one unit of
it.

**Model.** One event of two batches. Producer `A` sends it, may be refused once (it goes on in a
new epoch and its application sends the event again) and may stop at any step, its batches in
flight stored or lost; producer `B` sends the same event under the same id. One node holds every
copy. **Properties.** `AckedWhole` (acknowledged to either, the event is read whole from the ack
on) and `Once` (from one log at most). **Rules.** `last` (the id on the last chunk: `Producer::
send`), `wait` (the batch that ends an event goes once those before it are acknowledged:
`ends_event`), `rest` (a refusal drops the rest of the event: `Producer::drop_rest`), `derived`
(the key is not the bare id: `chunked_key`).

| Config | Bound | Result |
|---|---|---|
| `chunked/MC_chunked_dedup` | every rule | holds, 156 states |
| `chunked/MC_chunked_dedup_old` | every rule in `B`, `A` an SDK of 0.9.0: `AckedWhole` of what `B` is acknowledged, `Once` not checked | holds, 702 states |
| `chunked/MC_chunked_dedup_first` (expect) | `last` off | `AckedWhole` fails |
| `chunked/MC_chunked_dedup_no_wait` (expect) | `wait` off | `AckedWhole` fails |
| `chunked/MC_chunked_dedup_rest_sent` (expect) | `rest` off | `AckedWhole` fails |
| `chunked/MC_chunked_dedup_bare_id` (expect) | `derived` off beside an SDK of 0.9.0 | `AckedWhole` fails |

**Not verified.** An event whose chunks all fit one batch has the ceiling of any event
(`DedupGap`, below). Which node a batch reaches, and claims that wait for an ack, are
`Replication`'s: two copies accepted by two nodes are both stored, and the consumer delivers one
(`ChunkedRead`, below).

## An event of several chunks read once: `ChunkedRead` (`crates/models/src/chunked_read.rs`), `model_chunked_read`

A consumer that puts chunks back together, over two copies of an event of two chunks, each in a
log of its own, the first of which retention may cut, inside the event or whole. It reads the logs in any
order, commits, and starts again from what it committed. Invariants: `Once` (the event delivered
from one copy at most) and `Read` (a consumer past a whole copy delivered the event). The consumer
may begin inside the first copy, and the node a start reads back from may still have all of it.

| Config | Bound | Result |
|---|---|---|
| `chunked/MC_chunked_read` | every rule | holds, 286 states |
| `chunked/MC_chunked_read_no_window` (expect) | `window` off: a delivered id is not looked up | `Once` fails |
| `chunked/MC_chunked_read_tail_claims` (expect) | `complete` off: a tail with no head claims its id | `Read` fails |
| `chunked/MC_chunked_read_no_rebuild` (expect) | `rebuild` off: a start indexes nothing | `Once` fails |
| `chunked/MC_chunked_read_missed_unsaid` (expect) | `missed` off: the position does not say which events were passed over | `Read` fails |
| `chunked/MC_chunked_read_jump_unsaid` (expect) | `jumped` off: nor what the consumer went on past, unread, behind retention's cut | `Read` fails |
| `chunked/MC_chunked_read_one` | every rule, an event one chunk, as the Go SDK's consumer reads it | holds, 40 states |
| `chunked/MC_chunked_read_one_jump_unsaid` (expect) | the same, `jumped` off | `Read` fails |
| `chunked/MC_chunked_read_dropped` | every rule, an event one chunk, a node that dropped its first copy as a duplicate | holds, 74 states |
| `chunked/MC_chunked_read_drop_unsaid` (expect) | the same, `dropped` off: the position does not say an event its node had dropped | `Read` fails |
| `chunked/MC_chunked_read_drop_unindexed` (expect) | the same, `indexed` off: a start from a node that dropped an event the consumer had does not index it | `Once` fails |

The code: `leader0-client`'s `model_chunked_read` (any copies of any events, logs cut anywhere and
read in any order, by a reader started again anywhere, against what is whole in some copy) and
`model_rebuild` (what a start reads back from a node), cluster tests of two stored copies
(`crates/cluster/tests/sdk_model.rs`: read from the start, and by a group that began inside one),
and two acceptance scenarios (`dedup.feature`). What a position says is missed (`Missed`,
`crates/wire/src/cursor.rs`) goes through the nodes' and the clients' joins:
`cursor::props_missed` (against the set of all of them, joined in any order) and
`cursor::props::the_join_is_commutative_*`. The Go SDK's (`clients/go/missed.go`):
`TestAnEventRetentionTookUnreadIsDeliveredFromItsOtherCopyAfterARestart`,
`TestAJoinOfMissedKeepsWhatWasMissedInAnyOrder` (the same reference),
`TestADroppedEventIsDeliveredFromTheCopyKept` (real nodes, as the cluster test
`props_placement::an_event_dropped_where_a_group_read_it_is_delivered_from_the_copy_kept`), and a commit read back
from real nodes (`TestACommittedPositionResumesOnAnotherNode`).

**Not verified.** The window's time and cap, and which node is read, are `DedupRead`'s. Past
`MISSED_MAX` (8) missed events of a log, one below them may be delivered twice: the property
test's, no config has it.

## Dedup past a gap: `DedupGap` (`crates/models/src/dedup_gap.rs`), `model_dedup_gap`

A batch told refused may be stored already, past the refused batch's gap, where no reader reads
it (`Pipeline`'s finding 1). The application sends its events again in the writer's newer epoch
under the same dedup ids; a node held those ids for the stranded copy and dropped the resend as
its duplicate: acked, never read.

**Model.** Writer `P` pipelines `x` (seq 0) and `y` (seq 1) under an earlier change's rules (oldest first,
`fails_younger`); `x` refused, once or for every epoch (a token revoked for good); `P` sends what
it was told refused again in epoch 2. A second feed `Q` (a producer replica) sends `y`, acked
whether stored or dropped as a duplicate. One node holds every copy: its store of slots per
epoch (a slot whose event was dropped is stored empty), its dedup window of who claimed each id.
**Properties.** `OneCopy` (no event read twice), `AckedAreRead` (once nothing moves, every event
acked to `P` or `Q` is read). **Rules.** `release` (option B: a batch of a writer's newer epoch,
on arrival, takes out of the window the ids its older epochs' batches past their gaps claimed)
and `readable_only` (option A: a batch's ids recorded only once it is readable).

| Config | Bound | Result |
|---|---|---|
| `dedup/MC_gap` (expect) | neither rule, the code before an earlier change | `AckedAreRead` fails: `y` dropped against the stranded copy |
| `dedup/MC_gap_release` | `release`, a refusal of `x` alone | holds, 159 states |
| `dedup/MC_gap_readable_only` (expect) | `readable_only` | `OneCopy` fails: `P`'s `y` stored past the gap, `Q`'s `y` stored, `x` fills the gap |
| `dedup/MC_gap_release_for_good` (expect) | `release`, `P` refused for good, `acked_only` (`drop_acked_only`: on one node a batch is acknowledged as it is stored, so the rule changes no step here) | `AckedAreRead` fails: the ceiling below |
| `dedup/MC_gap_release_for_good_claimed` (expect) | the same, a key claimed at once (the code before `drop_acked_only`) | `AckedAreRead` fails: the ceiling is the producer's gap, not the ack |
| `dedup/MC_gap_release_claimed` | `release`, claimed at once | holds |
| `dedup/MC_gap_release_at_fence` (expect) | the same, the stranded ids also released when `P`'s key is revoked (`dead` 1) | `AckedAreRead` fails |
| `dedup/MC_gap_release_on_expiry` (expect) | the same, released once the gap outlives the window (`dead` 2: at any step after the refusal, of an epoch `P` left) | `AckedAreRead` fails |
| `dedup/MC_gap_release_dead` | `release` and `dead` 2, a refusal of `x` alone | holds, 175 states |
| `dedup/MC_gap_split` (expect) | `release`, writes of two steps (`split`), no `Q` | `AckedAreRead` fails |
| `dedup/MC_gap_split_defer` (expect) | `split`, `defer`, the refusal `x`'s own (`own`) | `AckedAreRead` fails |
| `dedup/MC_gap_split_claim_left` | `split` and `claim_left` | holds, 94 states |
| `dedup/MC_gap_split_claim_left_own` | the same, `own` | holds, 63 states |

Option A breaks dedup between two feeds whenever a pipelined batch is stored before the one ahead
of it, so the code takes B. A node writes a batch in two steps, and a refused batch's
follower keeps its dedup ids until it is settled (`claim_left`, `LocalNode::confirm`;
`model_dedup_gap`'s two follower tests). There is no `Q` under `split`: two feeds' copies both
still being written are both kept. **At the code:** `Store::stranded_by` (the writer's older logs in RAM
with a gap, when a batch's epoch is newer than any its writer has a durable batch of here) and
`LocalNode::release_stranded` (their batches past the gap leave the window, `Streams::release`),
from `begin_local` and `Node::replicate`, before the batch is stored, once per writer epoch (the
writer's newest epoch here counts only durable batches: each batch of the new epoch in flight
before then released again, and took the id its own readable resend had claimed; a later epoch
releases only the newest held, so a restart cannot release a resend's id either), and not a
log whose gap batch is still on its way; a restart's rebuild of the
window and repair's record skip a batch `Store::stranded` says lies past such a gap. Tests:
`node::model_dedup_gap` (the resend read and a later copy dropped; once an epoch and never a
gap still filling; the release kept across a restart and a later epoch), the cluster's `node::tests::model_dedup_gap` (a replica releasing on the newer epoch's
copy), `features/control.feature` (a key revoked mid-window, the refused events sent again under
their ids with a new key, each read once; it fails on the code before).

**Not verified.** B's ceiling: a writer refused for good never sends a newer epoch, so a second
feed's copy dropped against its stranded copy is acked and never read (the same event is lost
whichever rule: under A it would be read twice instead). Releasing the stranded ids once the
gap can no longer be filled was tried in the model (`dead`): at the fence, when the writer's key
is revoked, and once the gap outlives the window. Both fail `AckedAreRead` the same way: `Q`'s
copy can arrive, and be dropped, before either moment, and what a node dropped as a duplicate it
no longer holds; a release can only spare copies that come after it. (Released at any step, the
gaps of the writer's current epoch, still in flight and bound to fill, broke `OneCopy`: the rule
takes only the epochs it left.) Not built, then: what it spares is a second feed's copy arriving
after the fence or the window, and B already keeps such a copy from being dropped once the
writer's newer epoch arrives. The model has one node: a replica records a peer's ids without
checking them, so its window can hold one id for two copies from two origins (a failover between
them), and a release for the stranded one forgets the readable one's too, letting a later copy in
after a second failover (dedup across nodes is best effort already: an earlier change's `dedup_read`, which the
SDK's consumers apply, drops it on read). The scenario's stranded copy depends on timing (the
revocation reaching a node between a batch and the one after it): it asserts some events were
refused, and failed on the code before in the runs made. A writer's retired log (out of RAM) keeps
its stranded batches' ids till the window ends (`Limitation:` in `stranded_by`). A batch confirmed past a gap once its writer's newer epoch
has arrived claims nothing, though the gap may yet fill (the batch before it still being written,
late, or repaired): a later copy of its events is stored again. An event told
outcome unknown is unchanged: its copy may be read already, so sending it again may store it twice.

## Deterministic simulation: `private:tenant-suite/tests/sim.rs`

Three real nodes (`Node::run`, as `leader0-node serve` runs one) and a client run in one process
on turmoil's simulated network (turmoil 0.7.2), stepped one millisecond of virtual time at a
time, every choice drawn from one seed. The `sim` feature, dev-only and never on in a build
that ships, is the seam: `leader0-wire`'s `transport` exports turmoil's `TcpListener` and
`TcpStream` in place of tokio's (the node's listener and every dial, a peer's and a client's,
go through it), and `leader0-node` waits for the WAL thread's answer (`Wal::durable`) and runs
its blocking jobs (`blocking`: checkpoints, snapshots, absorbs, scrubs, and the control
plane's commits) on the host's thread, in no virtual time (below). The segment log's files
are on the simulated host's disk (`leader0-storage`'s `sim`, below), the node's and the
cluster's `clock::now` is tokio's (the host's virtual time), and a node's election timeout
(`control_election_ms`) is a range of one millisecond, its own, so that openraft's draw from
it, not seeded, replays. Run it with `RUSTFLAGS="--cfg tokio_unstable"` (the test refuses to
build without it): turmoil then seeds each host's runtime, whose RNG picks `select!`'s branch
order.

- **The seed** gives turmoil's RNG (each message's latency, 1 to 5 ms; which host steps first),
  the faults and the client's workload (its payloads and pauses).
- **The faults**, for the first 20 s of virtual time, every 50 ms on one link (node to node,
  or node to client): held (a partition TCP rides out: segments wait and cross once it
  heals), released, cut (a black hole: segments are dropped, and turmoil's TCP does not send
  them again, so a connection over it stalls for good, as one does whose flow a middlebox
  lost), mended, or slowed (1 to 400 ms). Then every link heals.
- **Crashes and restarts**, one node at a time: at a step the seed draws (0.5 to 6 s after
  the last restart) a node is killed (turmoil's `crash`: its tasks and sockets dropped where
  they stand, at any millisecond), and started again 10 ms to 3 s later (`bounce`, the same
  `Node::run` on the same data directory), every node up once the network heals. In one start
  of two the seed arms the log's `fail_data_sync_after` (the 1st to 99th sync): that group is
  written but not synced, the log refuses all further writes, the node exits
  (`until_fault`, as `leader0-node serve` does for its service manager), and the harness
  crashes and restarts it: what was not synced is lost, torn.
- **The disk** has two layers (turmoil 0.7.2's `unstable-fs`, the shim of `std::fs` the
  segment log's files go through under `sim`): what was written is pending, what was synced
  (`sync_data`, `sync_all`) is durable, and a directory entry is durable once its directory
  is synced. A crash drops what is pending, but for the first of a pending write's 512-byte
  blocks the seed keeps (a torn write), and the files whose entry was never synced. So a
  crash after a failed sync leaves a torn final group, and the open's recovery truncates it
  (or keeps its whole records: each is its own batch).
  `crates/storage/tests/sim_disk.rs` (`model_crash`) runs the log alone on that disk (its
  blocks of 1 byte, 512 bytes or 4 KiB, by the seed: a write torn at any byte), opened,
  appended to and crashed 20 times a seed: what an append acknowledged is there after every
  crash, in its order; past it only a prefix of the group whose sync failed; what an open
  served survives the next crash; and over the sweep some groups tore and some were lost
  whole (the faults reach what they are for). It fails on a log whose `sync_active` does not
  sync (checked by hand: "damage ... followed by a later group").
  The model's limits: a torn write keeps a prefix of whole blocks counted from the write's own
  start, not the device's sectors, and never a later block without an earlier one (no write
  reordered within a write); `sync_dir(d)` makes `d`'s own creation durable too, which POSIX
  leaves to `d`'s parent; a directory's ancestors are not modelled (the log's directory is
  never lost); no fsync fails but the armed one, no read fails or returns damage, and the disk
  never fills.
- **The workload**: three writers on two streams, each batch asked for at two copies, the same
  bytes again until one is acknowledged; a client creating tenants on the control plane (on, `control: true`:
  `Control::Tenant`, `CreateTenant`, through a node the seed picks, each id once) while the
  faults run, then until one is committed after the network healed; once the network has healed, every node repairs
  (`Control::Repair`; the nodes' own loop is off in this run, below) until a round of passes on every node
  fetches nothing and reaches every peer, and every stream is read from its start on every
  node (`Control::ReadCursor`), as settled reads.
- **The checks** are `history::check`'s (above), which map onto the invariants of
  `crates/models` where those say what a client sees: `Lost`, an acknowledged batch a node
  does not serve after repair, is `AckedSurvive` (`Replication`) with `Covered` (`Inventory`:
  a pass that reached a peer's log end holds all of it); `Inconsistent`, an append of unknown
  outcome on one node and not another, is `Covered` for what was never acknowledged;
  `Divergent` is `NoConflictingAcks`; `Duplicate`, `Order`, `Phantom` and `Stray` are the
  store's contract, which no protocol model states. With the crashes, two checks of "no
  acknowledged batch lost": before any repair, every node still holds (`Control::Fetch`, by
  id) every batch whose acknowledgement named it among the nodes with a durable copy
  (`Ack::nodes`), whichever crashes it went through (`held`); and once repair has run, every
  node that should hold a batch serves it. The first is why the nodes' own repair loop is off
  while the faults run (`repair_interval_ms`): a node that lost what it acknowledged would be
  healed from its peer before anything looked. It fails within the pull request's seeds (8 of
  8) on a log that syncs before it writes a group, an acknowledgement before the fsync
  (injected by hand, not kept). The control plane's committed state: every tenant a create
  was acknowledged for (`refused: None`) is listed (`Control::Tenants`) by every node within
  10 s of the reads. And of liveness: a writer whose batch, or a create, is still not
  acknowledged 10 s after the network healed fails the run.
- **A seed replays**: `a_seed_replays_to_the_same_trace` runs one seed twice in one process
  and compares the traces (the client's history with its virtual times, and the verdict).
  It failed first, and found the leaks the harness then closed, one at a time: each host's
  runtime seeded from random (`select!`; `tokio_unstable`); the WAL thread's answer and
  `spawn_blocking`'s landing among the steps when the machine's timing said (now waited for in
  no virtual time); and two reads of `std::time::Instant`, the client's append deadline and a
  node's mark of a peer it could not dial (now tokio's clock, which is the kernel's outside
  a paused or simulated runtime). With crashes it failed again, and found: a crashed node's
  WAL thread writing what was queued to it among the restarted node's steps (now the last
  `Wal` handle closes the log under `sim`, at the crash); tokio's shutdown of a crashed host's
  tasks, which goes shard by shard, a task's shard its process-wide number modulo 4, so a
  seed's second run in a process dropped the node's sockets, and drew their FINs' latencies,
  in another order (each run now starts at a task number that is a multiple of 64,
  `align_task_ids`, and runs one at a time); and, with the control plane on, its commits on
  `spawn_blocking` and the controller's `std::time::Instant` (now `blocking` and tokio's
  clock); and a closed connection's waiters woken in the order of a `HashMap` of pending
  requests (`rpc`), which differs from one map to the next, so two tasks woken in one step
  were polled in another order (now a `BTreeMap`, by request; seed 208, kept in `REPLAYS`,
  which the replay test runs beside the first seed); and, after an earlier change's one fan-out, a repair
  pass re-sending a peer's unconfirmed batches in a `HashMap`'s order of their logs (`Node::under`,
  now a `BTreeMap` by log: `model_acked::a_pass_re_sends_in_its_logs_order`; seed 208 again). A failing seed prints itself; `LEADER0_SIM_SEED=<seed>` replays it, in a process of
  its own or after other seeds; `LEADER0_SIM_SEEDS=<n>` runs seeds 0 to n - 1.

CI: the `sim` job (`private:scripts/ci-changes.sh`: a change to the code its nodes run) runs 8 seeds and the replays, and `sim_disk` at 1,000
seeds in a release build; `nightly.yml` runs 2,000 seeds, the replay of 20 and `sim_disk` at
20,000, in a release build. Checked locally on 2026-11-30: 1,000 seeds of both tests (each seed in a process of its
own), and `sim_disk` at 500.

**Found.** On every seed of the first run, a black hole stalled a node's links to its peers for
good: a request that timed out left its connection in place (by design, `peer::props`: the
answer may still come, and a dial is a handshake), so every later request went down the
stalled connection, and once the network healed no batch reached a second copy and repair
fetched nothing. On a real network the kernel gives up on such a connection only after
minutes of retransmits (`tcp_retries2`), and a flow a conntrack table or a NAT lost stalls the
same way while new connections pass. Now a node drops a peer link that brought nothing back
(`RpcClient::heard`) for a whole request's timeout, and the next request dials again
(`peer_raw`); one that brought another answer meanwhile is kept. (Only a peer link: a gateway
holds a connection's hello until it has a place, so silence there is no stall; the
client's `MeshClient` drops its link on the same rule, below.) Tests that failed first:
`peer::props::a_peer_s_link_is_dialled_again_once_closed_or_silent_for_a_timeout_and_a_failed_dial_waits`
(which asserted the old rule) and seed 0, kept in the test's `REGRESSIONS`; and
`rpc::props::every_frame_read_is_heard_and_a_timed_out_request_is_not` for the count it reads.


**Found with crashes.** A fenced log's WAL thread spun: a failed data sync left its group
counted as unsynced, so `Log::flush_due` stayed in the past, and the thread woke at once, had
the flush refused, logged "storage flush failed" and woke again until the node exited (a core
and the log flooded for the 100 ms and more `until_fault` takes). Now a fenced log has no flush
due. Test that failed first: `log::props_fenced::a_log_whose_sync_failed_has_no_flush_due`.
And the seam's own: `Log::open` asked the kernel, not the log's disk, whether `MANIFEST` and the
next segment exist (`Path::exists`; now `fs::metadata`), which `sim_disk` found as "segments
exist but MANIFEST is missing". No acknowledged batch was lost, read twice or out of order, and
no committed tenant was lost, on 1,000 seeds with crashes.

**Not simulated yet.**

- **The rest of the disk.** Only the segment log's files are on the simulated disk; its `LOCK`
  and every other file of a node (the streams' summaries and the copies' databases, redb; the
  control plane's log and state; the placement and floors files) are on the kernel's, where a
  crash loses nothing that was written: those files are more durable in the run than on a
  machine, so a bug in their syncs is not found here (power cuts are
  `features/lostwrites.feature`'s, on real processes). A crash is at a step, between the host's
  polls: under `sim` a group's write and its sync are one step (`Wal::durable`), so a crash
  between them is only the armed sync's failure; no fsync latency, no I/O error but that one,
  no group commit of more than one caller. The storage threads that seal segments
  (`leader0-seal`, joined at once under `sim`) and prepare spares (none under `sim`: a roll makes
  its own) do not run on their own timing; the sim's segments (1 MiB) do not fill. Write
  caching (`flush_delay_ms > 0`) is not run: its deferred fsync is the WAL thread's timer, on
  the machine's clock. (The log's clock, `leader0_storage::clock`, is the one every node crate
  reads, tokio's under `sim`; the WAL thread has no runtime, so it reads the machine's: a
  simulation of write caching would first give that thread the host's time, an earlier change P0-4.)
- **The wall clock**: `SystemTime` (`clock::system_now`, `since_epoch`) is the machine's: a
  record's append time (retention, `max_age_ms`), writer logs' epochs, and the start of the
  write path's dedup window (`node::dedup_now_s`: the wall clock read once, then the log's
  clock's seconds, tokio's under `sim`). The sim's nodes keep clear of what reads it (no
  retention bound, a dedup window longer than a run).
- **openraft's randomness**: each node's election timeout is a range of one millisecond in the
  sim's config (`control_election_ms`), so the library's unseeded draw has one value; leader elections
  with equal timeouts are not run.
- **The node's other randomness**: a boot's incarnation (`rand::random`) is not drawn from the
  seed (it is compared for equality, and its digits change a message's length, so the bytes on
  the wire differ between processes but the steps do not), nor are std's `HashMap` seeds: one
  did change the steps (`rpc`'s, above), and the replay is what finds another.
- **The nodes' own repair loop while the faults run**: it is off (`held` looks before any
  repair), so repair under faults, and a hand-off racing a crash, are not run; repair runs
  once the network has healed.
- **More than one node down at a time**, a crash inside a step (mid-write), a disk that fills,
  TLS, the metrics port (tokio's sockets), more nodes than three, moves, deletes, consumers and
  live feeds: the next steps.
## The codec's `unsafe`, the SDK's API and the dependencies

- **The codec's C ABI and wasm FFI (`private:clients/codec`) under Miri and AddressSanitizer**
  (`codec-unsafe.yml`, run on dispatch): its three tests, which call every `extern "C"` function, the
  property test at 16 cases under Miri (with `-Zmiri-disable-isolation`: the fixture test
  reads and writes files). Checked locally on 2026-11-29 (4 cases): clean under both, and both
  report a `leader0_out` read after `leader0_encoder_free` that was put in to test them. Not
  verified: the SDKs' side of the ABI (Python's `ctypes`, the TypeScript wasm host), which Miri
  cannot run; the wasm32 build itself, which is not sanitised (ASan runs the x86_64 build of the
  same code). Since the trace codec (format version 2) every encode and decode calls libzstd,
  C, which Miri cannot run: those tests are `#[cfg_attr(miri, ignore)]`, Miri runs the ABI's
  NULL handles and allocations and, in `leader0-wire`, the codec's varint (checked on 2026-12-05,
  when both were one crate: clean),
  and the encoding paths through the ABI are AddressSanitizer's alone.
- **The Rust SDK's public API (`clients/rust`)**: `cargo semver-checks` of it and of the
  crates it re-exports (published with it), against the PR's base, in
  `rust-client`, when a PR changes one's `src/` or `Cargo.toml` (`private:scripts/ci-changes.sh`,
  `semver`). Checked locally to fail on a `pub fn` made `pub(crate)` in `clients/rust` and on
  `leader0_wire::placement::nodes_of` renamed. Not verified: behaviour
  under an unchanged signature, which is the SDK's own tests'.
- **Dependencies**: `cargo deny check advisories bans licenses sources` (`deny.toml`) on every
  PR: no RustSec advisory, crates.io only; duplicate versions warn. Not verified: the fuzz
  workspaces (`fuzz`, `private:tenant-suite/fuzz`), outside the workspace.



## The public SDKs against the Community node (OPEN-CORE-PLAN H2)

The Go, Rust, TypeScript and Python SDKs run against `leader0-node-single` built from the
a brand's public export (`brand-export.sh <brand> public`, run there), not
only against the clustered node: CI's `sdk-community` (Go and Rust) and `sdk-clients`
(TypeScript and Python, with the export's gateway). A test of what holds on any cluster runs on
the Community node's one node (Go: `startAny`; Rust: `any_cluster`); a test of what several
nodes do is skipped there, naming the node's own refusal (since an earlier change, `--nodes 3: this binary
runs one node; for a cluster run leader0-node (Core)`, and `peers (2 given): ...`; before, `...
needs the Enterprise edition`: Go's `t.Skip`, and the Rust tests' skipped lines, which the job
counts). The Rust suite now runs on a cell built from the tree, which takes one to three nodes
(CI's `clients-rust`), and skips nothing. A test skips only on the run that asks for the Community node
(`LEADER0_EDITION=community`, which only `sdk-community` sets), and only for the refusal of a
cluster: elsewhere that refusal is an Enterprise binary that lost its edition, a failure, and
the node's other refusals (write caching, an archive, `--tenant`) fail a test on any run (Go:
`TestOnlyTheClusterRefusalSkipsAndOnlyOnTheCommunityRun`; the review of an earlier change). On 2026-12-03, against the export's Community node: Go 45 passed, 12
skipped (5 cluster tests run on one node); TypeScript 94 and Python 52 passed. The Rust suite
needs Docker and was not run locally: its first CI run is its record. No SDK test failed on the
Community node for want of something the edition boundary promises.

`ci-changes.sh`'s `community` output skips the `@community` scenarios for a change to the
Enterprise crates alone (`crates/cluster` but its scenarios and its `Cargo.toml`; and
`crates/acceptance/src/history.rs`, which the steps use); the Community
build's unit tests still run, as a change there can break them (`community` in its self-check).

## A node's drain on SIGTERM: `node::model_drain`, the cluster's `node::model_drain`, `Archive`'s Leave

SIGTERM drains a node: it takes no connection and no request more, answers each request
it took before that request's connection closes, hands its streams' archive and export on, and
exits 0, `drain_timeout_ms` (10 s) after the signal at the latest; a second SIGTERM, and the
first while the node recovers, end it at once (leader0-node's `sigterm`). What is checked:

- `node::model_drain::every_request_taken_before_a_drain_is_answered_before_its_connection_closes`
  (proptest, 1 to 4 appends held in the log's fsync when the drain begins): a connection after
  the drain began is refused, the drain does not end while they are held, each is answered
  acknowledged, a frame sent after the drain began is not taken, and the connection ends at the
  end of a frame (the node reads and lets go what the client sent since, so the socket is not
  reset with answers unsent). It failed first on the stub drain (a connection was taken).
- `node::model_drain::a_drain_whose_log_does_not_sync_says_so` (failed first: the drain logged
  the failed sync and said it had drained): the drain's last step syncs the log, and a sync that
  fails is a storage fault, `run` says false and the process exits 70, as at any other fault;
  the metrics port closes with the rest (`a_client_that_reads_its_answer_after_the_drain_gets_it_whole`).
- The cluster's `node::model_drain::a_node_told_to_stop_drains_and_its_run_says_so`: `Node::run`
  drains on `stop` and says so (true), where a storage fault says false
  (`a_node_run_returns_once_its_storage_faults`, now checking false). A heartbeat the store
  will not remove is left to lapse, and the drain goes on
  (`archive::model::a_node_whose_heartbeat_is_not_removed_still_drains`).
- The archive's handover: the Archive model's Leave and Settle, above, and
  `archive::model::a_node_that_drains_hands_its_streams_on_at_the_next_look`.
- `features/drain.feature` on real processes: a client's 3000 appends back to back with SIGTERM
  sent after 200 acknowledgements (every answer an acknowledgement, the connection closed at a
  frame's end, the other two nodes holding exactly what was acknowledged: none lost, none stored
  and left unanswered); the archiver sent SIGTERM under a 60 s takeover bound, taken over within
  20 s; a client that reads no answer holding the drain until a 3 s deadline and no longer; and
  a second SIGTERM; the control plane's leader held in its drain past the lease, a tenant's key
  still taken through each other node (failed first: refused, the followers' copies lapsed); and
  a deferred fsync that fails during a drain held to its deadline, the node exiting 70 (failed
  first: 0). `features/stop.feature` and the SIGTERM-in-recovery scenario still hold.
- The control plane (an earlier change's review): a draining node's peers no longer reach it (its inbound
  connections close) while its own heartbeats go on, so a leader that drained kept its
  followers from both reaching it and electing another, and a lease later every node refused
  every tenant's key. `Consensus::leave` hands the leadership to another voter (`handoff`),
  waits a quarter of a lease at most for another to lead, and stops the node's part
  (`props_control::a_leader_that_drains_hands_the_control_plane_on`, failed first: a command
  through a follower unanswered, "peer marked down"; it is answered within half a lease, and
  each follower's copy stays confirmed).

Not verified: the signal thread itself (`sigterm.rs`, process setup outside the gate: the
acceptance scenarios alone); a connection that has not sent its hello (or finished its TLS
handshake) holds the drain up to its 5 s bound, inside the deadline; a node holds no owned
stream's owner (its clients and the gateway do), so it has none to hand on: an owner's requests
in flight are answered as any other's. The control plane's hand-off is not modelled in
`crates/models`: it is the library's own leader transfer (openraft's `transfer_leader`), with
the election timer as the fallback, as `clear_local`'s hand-off; the signal thread's exit
status at the deadline (70 on a storage fault) is checked by the acceptance scenario alone.

## The Kafka listener (experimental): `KafkaProducer`, `KafkaGroup` (`crates/models/src/kafka.rs`), leader0-kafka's props and model tests

What the listener is and is not: docs/KAFKA-COMPATIBILITY.md.

**Protocol models.** `KafkaProducer`: one nontransactional producer id on one partition, two
sequence numbers and two payloads, any retries, the listener's cache forgotten at any step (a
crash, an eviction, a takeover); each append under the partition's lock is one owned append or
none (`OwnerRpc` checks that protocol, its fencing included), of one batch or, as a group commit,
of two batches queued behind an append in flight, decided in queue order (`Round`: the listener's
`commit::plan`; no second append of a stream is ever in flight, so the owned protocol is the
same). Rules `replay`, `contiguous`, `compare`, `in_round`; invariants `OnceInOrder`, `SameBytes`. `KafkaGroup`: classic dynamic membership of
two members over three generations; a join, an expiry or a restart starts a generation with no
assignment, a sync installs one, a heartbeat or commit names a member and a generation, a stale
one delayed. Rules `fence`, `expire`, `immutable`; invariants `CurrentGeneration`,
`LiveMember`, `StableAssignment`. Nine PR configs: each model with every rule on, and one
config per rule turned off that must fail on the invariant it keeps
(`kafka/MC_producer_no_replay`, `_gap`, `_no_in_round`, `_no_compare`; `kafka/MC_group_no_fence`,
`_no_expire`, `_mutable`).

**The code against the models.** `commit::model_commit` drives `commit::plan`, the group
commit's decisions, with any batches of two producers (retries, conflicts, gaps, the next, and
batches with no identity) cut into rounds of 1 to 4 and the index dropped and rebuilt from the
log between some, against the same batches taken one at a time: the outcomes and the log are
the same, and the offsets stored are dense. `model_door::pipelined_produces_are_answered_in_order_and_stored_in_order`
runs it through the listener: eight Produce requests of two partitions sent before the first is
answered, an idempotent producer's sequence numbers among them with a gap, answered in the
order sent and stored once each. `producer::model_producer` drives `ProducerIndex` with any
sequence of sends (retries, conflicts, gaps, the next) and forgets (the index rebuilt from the
log by `scan`), against the model's reference with every rule on, and checks both invariants
after each step, the five-batch window included. `group::model_group` drives `Group` with any
joins, syncs (the leader's one of two assignments), heartbeats, commits (current or stale
generation), leaves and time passing past sessions, against a reference of what the model holds
(the live members, the generation, the installed assignment), and checks the three invariants
after each step. `model_door` runs the listener against a node process (`crates/testkit`), over TCP
at every version served: the records produced read back at their offsets for every codec, the
refusals of the table above, an idempotent retry across a new listener, a group fencing a stale
and an expired member, positions read back by a new listener, claims bounded, fenced and
claimed again across a node's restart, a damaged catalog refused, every request with the node
gone refused and never acknowledged, TLS alone with TLS set; its admission is a test's, so that
an edition's refusals (read-only, write-only, a quota, a rate, a revoked token) are reached, on
every write (a Produce, a topic made, offsets committed, a producer id) and on a timestamp
seek, waited for before its scan and charged what it read after
(`catalog_offsets_and_timestamp_scans_are_held_to_the_tenancy`), and a commit that waits for
its admission holds up none of its group's members
(`a_commit_waiting_for_its_admission_holds_up_no_member_of_its_group`).

**Codecs.** `codec::props` (primitives round-trip in both encodings, unknown tagged fields
skipped, headers round-trip, arbitrary bytes never panic) and `batch::props` (records
round-trip through every codec, consecutive batches, any byte changed from the magic on and any
cut refused, a compressed payload cut under a good CRC refused, the 4 MiB bound decompressed,
envelopes round-trip and refuse damage). Kani (`#[cfg(kani)] mod proofs`, `cargo kani -p
leader0-kafka -Z stubbing`, ten harnesses, about 12 minutes on one core): the unsigned varint
(any 6 bytes), a request's header (13: a null client id), a compact string and its tagged
fields (6), an array's count against the bytes left (6), SASL/PLAIN (7), a batch's header (61:
no record; two harnesses, below), a batch's record (7: its fields and a 1-byte header), a stored envelope (22) and
its producer identity (54) never panic, and each accepts only what it should (a header's
fields are its first bytes, a count fits the bytes left, a batch is taken whole and of magic 2,
a record at its own offset delta in an idempotent batch, a password is never empty, an
identity is of epoch 0). What their code calls out of Kani's reach, or past what it finishes
in memory, is stubbed with functions that may answer anything, so the proofs hold whatever
those answer: the CRC, the SHA-256 and the decompressors (C and assembly), UTF-8 validation
and the copy into `Bytes` (the library's, word at a time and pointer-tagged: with them the
record's and the envelope's proofs ran out of 14 GB), and, in the batch header's, the record
(its own proof). The batch header's proof is two harnesses, split on the batch length, that
between them take every 61 bytes: of the one length 61 bytes hold, 49, a constant there (never a
panic, taken only whole and of magic 2; 7.2M clauses, 29 s, 2.0 GB), and of any other (refused,
and before its CRC is taken: a stub that panics, which also ends Kani's path there; 0.17M
clauses, 7 s, 0.6 GB). One harness with the length symbolic was 24M clauses, 120 s and 5.2 GB,
and a hosted runner shut down solving it. No bound shrank and no property of it is dropped. The bounds are small: a record set of several batches, records of several
headers and longer strings are the props' and the fuzz target's. The fuzz target `kafka` reads any
bytes as all of these, and checks that a record set or an envelope that reads encodes again to
the same records.

**Real processes.** `features/cluster/kafka-listener.feature` (`@cluster @kafka`, the agents' suite): 21 scenarios against
`leader0-node-core-agents` and `leader0-kafka`, with rskafka and raw frames: records byte for byte across the
listener's restart and a node down, each codec and a damaged batch of each, committed offsets
across a node's stop and the listener's restart, sign-in refusals, two listeners' prefixes
apart, the request limit and the budget, transactions and unknown producer ids refused, the
listener's `/metrics`, topic settings and deletion refused, a reader across its partition's
coordinator restart, a truncated multi-partition produce storing nothing, an idempotent retry
across the listener's restart, a group's expired member fenced, and a standalone consumer's
metadata and leader epoch across a restart.

**Not verified.** Several listeners on one prefix (each fences the other's owners at every
append, but their catalogs and groups are not shared: modelled as excluded, one externally
fenced listener); retention under the listener (assumed none: offsets start at 0); producer
epoch rollover, transactions and compaction (refused); liveness of a rebalance under churn;
the time a cold claim's replay takes on a large log; a SHA-256 collision between two batches of
one producer and sequence (assumed impossible); compatibility with clients other than rskafka
and librdkafka (`bench/kafka`).

## Asking a peer for its list of nodes: `ListPull` (`crates/models/src/list_pull.rs`)

| Part | Tool | What it holds | Where |
|---|---|---|---|
| A node asks its peers for their lists naming its own, and a peer that goes by the same says so; lists given meanwhile, one of the same nodes, one with a node's address changed; peers of the release before, which always send theirs; a list given with the one before it, or without | `leader0-models` (`ListPull`, `pr`) | `Missed`: once a peer has answered, the asker goes by no list older than the one the peer had then. `Overheard`: a node counts a peer as going by a list only if it went by it. `Unlearned`: an asker given its list without the one before it learns that one from a peer on the same list. `Mislaid`: a node says no older list was before its own than the one it left for it. Rules off that fail: `version` (the hash alone), `addrs` (a key without addresses), `asked` ("the same" read as the list the node goes by when the answer comes), `before` ("the same" without the list before), `newest` (the list before as it came, though the node left a newer) | `crates/models/src/list_pull.rs` |
| The same, in the code | cluster tests against scripted and real peers | A settled cluster's pass brings no list; a peer of the release before is answered as before; "the same" is the list asked with; it brings the list before to a node that has not settled and went by another, and the settle under way does not go on; a node says the newest list before its own; the ask reads alike with and without the field | `node::lists::model_list_pull`, `proto` tests, `features/metrics.feature` |

Not modelled: a collision of the 64-bit hash (two lists of one version); a config's list (version 0),
which is named without its addresses, and which no node takes from another.

## Repair of several peers at once: `ParallelRepair` (`crates/models/src/parallel_repair.rs`)

| Part | Tool | What it holds | Where |
|---|---|---|---|
| The same, in the code | cluster tests against scripted and real peers, proptest | A peer that hangs holds up its own follow alone, and no more than 8 are followed at once; a log another follow fetches is waited for, after the page's others; whatever each of three peers holds and whether one is down, a pass brings every batch one that is up holds and asks for a log once for each length of it at most; a log held by a follow that hangs is fetched all the same, and of several waited for the first let go of goes first | `node::follow::model_follow`, `features/mesh.feature` |

Not modelled: two logs whose hashes share a lock (a follow holds one at a time, so none waits in a
circle); more than two peers, and the bound of 8 on those followed at once; how long a wait is, and
in which order a follow takes the logs it waited for (the code's tests have these).


## An owned stream's nodes as the list changes: `OwnedConfig` (`crates/models/src/owned_config.rs`)

`spec/OWNED-CONFIG.md` has the sources (Matchmaker Paxos, Delos and its 2025 erratum), each
config's verdict and states, and what the code has of the design.

| Part | Tool | What it holds | Where |
|---|---|---|---|
| An owned stream's configurations, one a claim, on up to five nodes that go by a list and settle under it at their own times: raises, shrinks and a skipped list, from an established claim, a claim's round to run, or a plain writer acknowledged on one copy | `leader0-models` (`OwnedConfig`; each `pr` config's states pinned in its tests, the bigger ones run by CI's models job alone) | `NoLostAck`, `Agreement`, `AckKept`, `ExclusiveMode`, and that a claim can still be established on a shrink below a majority of the old list. In `pr`, three and four nodes and the raise ABC to ABCDE; in `nightly`, the shrinks ABCDE to ABC and to AB, and the raise with claim 0's round to run (116M states). Every rule off fails its invariant: `settle_waits` (also on an owned stream, `nightly`), `joint_ack`, `serve_until_retired`, `pull_chain`, `release_after_retire` and the rest | `crates/models/src/owned_config.rs` |
| A node down as a list leaves it out, and one that leaves before it hands off: a plain batch acknowledged on it alone, and a claim by the list's nodes | `OwnedConfig` (`forget_refuses`, `meet_waits`, `follow_dropped`; the code as it was fails `ExclusiveMode`: `MC_owned_config_down_forgotten`, `MC_owned_config_dropped_unfollowed`), proptest, cluster tests, acceptance | The settle follows a leaving node that answers and records one that does not; while it is recorded no claim of a stream it may hold is promised without an owner's log; it is struck off once it goes by the list, settled, and is followed. The record round-trips, and names a stream's node exactly when the reference does | `model_owner_dropped` (crates/cluster/tests/owned.rs), `node::tests::props_since` (crates/cluster), `crates/acceptance/features/owned.feature` |
| A list a node was down for: it goes from the one before to the one after, whose only node it may be | `OwnedConfig` (`skip_learns`; without it `NoLostAck` fails: `MC_owned_config_skip_unlearned`, `_three`; `settle_hears` and `meet_settled`, which the code had, `_skip_settled_unheard`, `_skip_met_unsettled`), proptest, cluster tests, acceptance | It settles only with the nodes of the list it skipped, which the list it is given or a peer names. The field reads by the version before, and it reads that one's | `Node::adopt_after`, `Node::learn_before` (crates/cluster/src/node.rs); `model_owner_shrunk` (crates/cluster/tests/owned.rs), `owned.feature` |
| What a reader is told by a node that was down for one list or more, of a plain stream | `leader0-models` (`SkippedLists`; states pinned), cluster tests | `EndCoversAcked`: no node says "nothing more" without an acknowledged batch, over all 224 sequences (up to the nodes' names) of four lists of two or three of three nodes, the stream on two. A list that carries the one before it does as well as one that carries every one (`MC_skips_every`, `_every_all`), as `place` gives none while two nodes have not settled. With none carried, or with `--force`, it fails: `MC_skips_one_unlearned`, `_two_unlearned`, `_back_ungated`. So it does by a list from the control plane's log that does not say the one before it (`log_says`: `_log_says_nothing`) | `crates/models/src/skips.rs`; `Node::adopt_after`, `Node::go_by_log` (`model_settle_order::the_log_s_list_says_the_one_a_node_skipped`), `Node::unsettled`; `props_move::a_node_taken_out_while_down_and_put_back_says_no_end`, `a_node_taken_out_by_two_lists_while_down_and_put_back_says_no_end` (crates/cluster/tests/cluster.rs) |
| An owner's log on the nodes a list leaves out, as a stream's copies go from 5 to 3 (or 3 to 1): which copies a node takes as it settles, of which nodes, when, and under which fence | `leader0-models` (`OwnedConfig`'s `pull_copies`, by the rules the code has; `OwnedSettle`, each config's states pinned in its tests), proptest, cluster tests, acceptance | `NoLostAck`, `ExclusiveMode` and `AckHeld`, all in `pr`. The code as it was fails `NoLostAck` (`MC_owned_config_copies_unpulled`, `MC_owned_settle_gained_only`, `_early_pull`, `_fenced`); `ExclusiveMode` held (`MC_owned_config_copies_unpulled_writer`). Every node of a stream whose nodes changed takes the best copy of enough of its earlier nodes to meet every majority of them, once each goes by the list, under a newer fence too, what it lacks of it is retention's alone (`HeldStored`), and a checkpoint is neither dropped nor left behind (`CkptKept`), nor kept from a node an owner died at in its takeover (`older_marks`, `MC_owned_settle_dies_older_refused`). A node that was down for the claim of nodes it then settled without promises none till half of the stream's are back (`forgot_most`, `MC_owned_settle_away_forgot`), each settle counted alone (`Forgot::most_of` agrees with a reference: `props_since`). One that settles hears from each node which owned streams it knows, so of one whose events retention took too (`asks_owned`, `MC_owned_settle_away_trimmed_unasked`). `decide::accept` and the replica engine agree with a reference on handed copies | `crates/models/src/owned_config.rs`, `crates/models/src/owned_settle.rs`; `owned::decide::model_decide`, `owned::replica::model_replica` (crates/node); `model_owner_shrunk` (crates/cluster/tests/owned.rs), `node::tests::model_settle_order` (crates/cluster); `owned.feature` |

Not verified: in `OwnedSettle`, several list changes at once, retention of a part of the log, more than one
entry, and that a node settles at all (`check_safety` alone);
the five-node skip ABC to ABCDE to ABC (past 13.5 GB); an owned stream's node that skips two
lists at once (a plain one's: `SkippedLists`), a skipped list no node says, and a node on an empty
disk, which counts none as skipped (`Node::missed`: tests alone); more than one node down at a
settle, more than two claims, rival claims at once (`OwnedStreams`); the per-epoch
configurations in the code (not built); a claim whose every node joined, or was wiped, after the
others settled without a node (they know of none: a known gap, `spec/OWNED-CONFIG.md` §4;
`MC_owned_settle_away_joiner` fails).
A known limit, kept as a config that fails (`MC_owned_config_holders_silent`, `ExclusiveMode`): every node
that held a stream under an earlier list is silent as a node settles without it, and a claim they
promised completes beside a plain batch it acknowledged.
A claim that hears no owner's log needs every node of the stream. Nodes that settled hold its log if
a node they heard has it, though it be all that node has (`asks_owned`), so a claim of theirs goes
through, and numbers on, while the one node that has its event is down
(`model_owner_shrunk::nodes_new_to_a_stream_number_on_without_the_node_that_has_its_event`,
crates/cluster/tests/owned.rs; before the rule it was refused till that node was back).

## What a reader is told while a list changes a stream's copies: `ListChange` (`crates/models/src/lists.rs`)

A producer's batch is acknowledged on two of a stream's nodes, so a reader is caught up once all
but one of the nodes it was told of say they hold nothing more. A list that changes how many nodes
that is, or takes out two nodes of the stream, could end a reader that lacked an acknowledged
batch. One stream, one batch, up to five nodes and three lists, each node learning of a list,
crashing, looking, handing off and settling in its own time. `EndCoversAcked`: whichever node that
is up a reader asks for the stream's nodes, as many "nothing more" as make it caught up have every
acknowledged batch among them. `SettlesAgain`: once every node is up, their own steps settle them
all, so a rule that refuses holds nothing up for good.

| Config | The stream's nodes, list by list | Checks |
|---|---|---|
| `MC_lists_lowered` | {a, b, c}, then {a, b} | holds: 29,646 distinct states |
| `MC_lists_lowered_out` | {a, b, c}, then {a, d}, b taken out | holds: 65,016 |
| `MC_lists_lowered_raised` | {a, b, c}, {a, b}, {a, b, d} | holds: 164,754 |
| `MC_lists_raised` | {a, b}, then {a, b, c}, d (none of the stream's) taken out | holds: 32,481 |
| `MC_lists_out_then_raised` | {a, b}, d taken out, then {a, b, c} | holds: 146,367 |
| `MC_lists_both` | {a, b}, then {c, d}, a and b taken out | holds: 45,171 |
| `MC_lists_holders` | {a, e}, then {a, b}, e taken out, then {c, d}, a and b taken out | holds: 3,152,277 |
| `MC_lists_one_out` | {a, b}, then {b, c}, a taken out | holds: 4,698 |
| `MC_lists_lowered_unnamed` | as `lowered`, rule `fewer_names` off | expects `EndCoversAcked` to fail: a reader told {a, b} needs one answer, and b, on the list before, lacks the batch a and c acknowledged |
| `MC_lists_lowered_unsettled` | as `lowered`, rule `fewer_silent` off | expects it to fail: the same, b on the new list and not settled |
| `MC_lists_raised_unlooked` | as `raised`, rule `look_names` off | expects it to fail: d, taken out while it was down, starts and names {a, b}, and b lacks the batch a and c acknowledged |
| `MC_lists_out_named` | as `out_then_raised`, rule `out_names` off | expects it to fail: d, up and settled on the list that took it out, is told of no later one and names {a, b}. (In the code d asks a node of its list, whose own answer the model has too) |
| `MC_lists_raised_kept` | as `raised`, rule `asks_again` off | expects it to fail: a reader told {a, b} before the list goes by them after it, needs one answer, and b lacks the batch a and c acknowledged |
| `MC_lists_lowered_settled_since` | as `lowered`, rule `checks_first` off | expects it to fail: b finds nothing, is repaired and settles, and answers what it found to a reader that needs one answer |
| `MC_lists_one_out_answers` | as `one_out`, rule `still_on` off | expects it to fail: a takes the list that drops it as it serves a read, hands the batch off and lets it go, and says "nothing more" to a reader that b, still on the list before, told of {a, b}, and that needs one answer |
| `MC_lists_both_out`, `MC_lists_holders_out` | as `both`, `holders`, rule `one_out` off | expects it to fail: b is down as the list takes a and b out, then a stops before it handed the batch off; c and d settle without both |
| `MC_lists_ungated` | as `lowered_raised`, rule `gate` off | expects it to fail: a third list while two nodes have not settled under the second |

In the code: `fewer_names`, `look_names` and `out_names` are `Node::named` (`Control::Nodes`),
`fewer_silent` is `Ext::unsettled`, both by `Node::fewer`; `asks_again` is every SDK's `poll`, which
keeps the nodes it was told of only from one read with events to the next, and counts those it was
not given (a quorum of the nodes it knows is not one of the stream's); `checks_first` is
`LocalNode::serve_control`'s `ReadCursor`, which reads again if the node had not settled when it began, or goes by another list since
(an end and the newest values are read after the check); `still_on` is `LocalNode::has_all`, which
looks at the node's list after a read that found nothing, and before it reads an end or the newest
values (on real
nodes, then, `props_move::a_node_that_learns_during_a_read_*`); `gate` is `cli::unsettled` and `one_out`
is `cli::silent_out`, both at `leader0-node place`, which `--force` turns off. The lowered and raised
cases were reproduced on real nodes before the rules
(`props_move` in `crates/cluster/tests/cluster.rs`, one test a rule: a consumer caught up with none
of one acknowledged event). `node::tests::model_fewer` holds `Node::named` and `Ext::unsettled` to
the placement itself over every pair of lists of four nodes at one to three copies; `cli::props`
has `place`'s two decisions, and `features/moves.feature` the operator's view of them.

An owner's count leaves out the nodes only an earlier list names (`ControlResp::nodes_now`,
`owner::coordinator::model_coordinator`, whose nodes name two such).

`Client::end` and `latest` count answers as a reader does, and a node that would say nothing more of
none gives them none (`LocalNode::has_all`; `end` asks so, `Control::CursorAt`'s `settled`; a node of
the release before does not know the question, and answers), and one that does not hold the stream
passes on neither, as one node's answer would count twice.
Reproduced on real nodes as the others.

Not verified: asks and reads are one step in the model, so not a list that changes the stream's nodes
and settles between a read's ask and its answers; two nodes that both stop after a list took both out ("Not verified", below); sequences
of lists other than the configs'; copies acknowledged on one node, or by a producer that asked for
other than two; partitions (`MC_move_end_cut`, above).

## Not verified, and why

- **Both holders of a batch lost to a list that takes both out**: a list takes out two nodes that
  are up, and both stop before either handed off a batch they alone acknowledged. The nodes left
  settle without them, and a reader is told it is caught up without the batch until one of the two
  is back. Two copies lost at once is past what two copies bear, and nothing left knows of the
  batch: `ListChange`'s fault bound leaves it out. The nodes could refuse to settle, but an append
  during a move needs the old nodes' copies too, so that would stop the stream's writes until one is
  back. `place` refuses such a list only if one of the two does not answer as it is given. Taking
  one node out at a time, and waiting for the cluster to settle, avoids it.

- **The experimental Kafka listener's limits**: several listeners on one prefix, retention
  under it, epoch rollover, transactions, compaction, a rebalance's liveness and a cold replay's
  time ("The Kafka listener", above).
- **A dedup id stored twice** (two producers' copies after a failover retry, a node
  restarted in the window). Write-path dedup stays per node and best effort, and
  no decider fenced by the control plane will be built: the log may hold an id twice, by
  design. Exact within the window: the Rust and Go `Consumer` (`dedup_read`'s `window`,
  `rebuild`, `whole`; `props_seen`, `model_rebuild`), up to the bounds it counts
  (`dedup_overflowed`: ids let go at its cap; `dedup_rebuild_stopped`: a read-back stopped at
  its bound), and its window goes by the nodes' times (below). Not exact, and may show the
  copy: stored bytes, quota and usage, event counts (`Status.events`, group lag), readers
  through the HTTP door and the TypeScript and Python SDKs (no reader state). The off-site
  archive holds an id once within the window (`index`, `identity`, `gap`, `from_archive`;
  `props_ids`, `model_archive`), and two events of one key a window or more apart both
  (`ArchiveBoth`; it skips a copy only within the window of one it kept, by when the nodes took
  them, whichever came first: a pass meets a stream's logs one after another, in no order of
  time). Its bounds are each a copy kept, never an event lost: an id its index let go at its
  cap (`leader0_archive_ids_dropped_total`); a copy more than two windows from the newest the
  pass met, for a backlog that spans more than that across logs (the index lets those go); a
  copy a takeover's rebuild cannot time, its batch not yet on the new node (repair to come:
  it holds an id from when this node took its batch, never when it was put, which may be long
  after); one of no known time (a record that does not read); and a chunk the store holds
  whose put went unanswered and whose ids the index let go before the retry, put again with
  other events dropped: the store holds other bytes under its name, and the log's pass fails,
  loudly, until an operator looks (a chunk is never put over); packed, both packs hold the
  chunk. A restore takes, of two chunks of the same sequences, the longer first (a batch whole
  before one with a copy's event dropped; `a_restore_takes_a_batch_archived_whole_and_with_an_event_dropped_once`).
- **The nodes' dedup secrets** (decided 2026-12-06: a secret per node, not per tenant).
  Each node's digests are its own: a chance collision of two ids (about n / 2^64 against n
  kept) drops an event on one node and not on another, so replicas may disagree on it; not
  checked. No digest leaves its node: the window, a replica's and a repair's records, the
  archive's and an export's indexes, the consumer's window are each built from keys in one
  process's memory. A future feature that sends or stores a digest (a shadow of hashes, an
  index on disk) needs a seed shared by the nodes instead. An id past `MAX_KEY` (1 KiB) travels
  as its 16-byte xxh3, a hash anyone computes, before a node seeds it. The secret seeds `xxh3`,
  not a keyed PRF: the Seed model abstracts the hash as one no producer can collide without the
  seed.
- **An id is its key's 64-bit digest** (`xxh3_64`, seeded by a secret of the process: the
  consumer's window, the archive's index and the node's dedup index alike): two keys of one digest are one id, and a later event of
  the other within the window is skipped, for that reader and in the archive. At random keys,
  about one pair in 2^64; not checked.
- **A consumer's dedup window before a node says its batches' times** (an earlier change's review,
  finding 1). The window goes by when the node took each batch (`ReadCursor::times`, answered
  `Kind::TimedBatches`; a consumer restarted far behind reads back the window before its cursor
  in the nodes' time, and an id sent again after the window is delivered again:
  `model_rebuild::a_lagging_restart_reads_back_the_window_before_its_cursor_by_node_time`,
  `an_id_sent_again_after_the_window_by_node_time_is_delivered`, Go's
  `TestAnIDSentAgainAfterTheWindowByNodeTimeIsDelivered`, and `features/dedup.feature`). A node
  of a version before it ignores the field and says no time, and a batch read from a pack has
  no record stamp: there the consumer's wall clock stands in, counted in `dedup_untimed` (Go
  `DedupUntimed`), and the two outcomes are as before: a lagging restart may deliver a later
  copy (`an_untimed_node_s_copy_older_than_the_consumer_s_window_is_not_read_back`), and a
  re-send read within the consumer's window is skipped; a pack's batch read after a node's time
  goes by the newest one seen, and those read before any by the first that comes
  (`a_batch_with_no_time_goes_by_the_nodes_time_not_the_consumers`). Each batch's time is when it was
  accepted (its first node took it from a producer), carried with it to every node: a replica
  logs it with its origin's time (`Kind::ReplicateTimed`), and a repair with its source's
  (`FetchLog::times`), never when it takes it (`dedup_read`'s `carried`, an earlier change's review;
  `model_accept::every_node_holds_a_batch_by_when_it_was_accepted`, and `features/dedup.feature`'s
  scenarios of copies repaired late). A segment of format 2 holds it in each record
  (`record::MAGIC`; format 1, before it, is refused by name at open, `log::older_format`). The window skips a
  copy within the window of the one it holds, whichever came first (`window gap`;
  `an_id_a_window_before_the_one_held_is_another_event`). What remains: two copies accepted by
  two nodes are a window apart by those nodes' clocks, so clock skew between nodes shifts the
  gap by as much; and a batch from a peer of a version before 7 (a rollout) is logged when this
  node takes it. A rollback across segment format 2 is refused, loudly, by the release's format check.
  A node restored from a backup, or from the off-site archive, keeps each batch's accept time
  since the unified object-store change (built in an earlier change: `PCAR` 3 chunks carry `accept_ms`);
  a batch whose chunk says 0 (its node did not know) takes the restoring node's time.
- **String and integer constants on disk or the wire, across the brands' rename.**
  `brand-export.sh`'s `bytes` holds only byte literals (§7.1.1). The export's rename also touches
  `&str` literals (`rename_strings`), and no gate checks that one a format reads came out
  unchanged. Classified by hand on 2026-12-03: every `&str` literal with a `leader0` word in
  `crates/{node,cluster,storage,wire}/src` (200: 102 in test modules, 98 not). Of the 98, none is a
  format (read back from disk, the wire, another node or the other brand): 88 are `/metrics` names
  or messages that name one (renamed on purpose, BRAND-SPLIT §7.2: dashboards and alerts move at
  the cutover); 4 are the build-time env vars `LEADER0_ENTITLEMENT_KEY` and `LEADER0_COMMIT`
  (`option_env!`, so an image built from the Leader0 export is given `LEADER0_*`; without the key the
  build says it trusts none); 3 are thread names (`leader0-wal`, `leader0-seal`, `leader0-prealloc`);
  3 are the CLIs' own name and help. No data-directory file name, lock file, table name, snapshot
  key, archive object key or wire name holds a brand word, so the rename has none to change.
  Integer constants are not words, so no rename reaches them. The renamed binary itself is run
  against Leader0 data directories nightly (the `leader0` job: the cross-brand scenarios with the
  full export's `leader0-node`). The engine crates' rename (BRAND-SPLIT
  §13) is held by equal export tree hashes before and after it, which covers every byte. A string
  check of its own is the upgrade if a format file gains a brand word.
- **The secret files the tools write** (finding 13 and the bare-metal renderer):
  `leader0-node init` makes its directory 0700 and each config 0600 whatever the umask, also
  over files that were there (`features/community.feature`), and `private:deploy/bare-metal/render.py`
  writes each config as a new owner-only file put in place, never through a link, in a
  directory no one else may write to (`smoke.sh`). Both binaries' `init` write through
  `leader0_wire::serve::private_dir` and `private_file` (`props_private`: modes over files that
  were there, a link replaced and not written through); the scenario runs on the Community and
  the Enterprise binary, and the smoke test checks `render.py`.
- **Listeners and the HTTP door's writers under load** (findings 22 and 23, the
  parts built): the node's metrics and RPC accept loops wait `ACCEPT_PAUSE` after a failed
  accept and go on (`retried`, the gateway's, now shared; the metrics loop used to end at
  one), a metrics request has `METRICS_WAIT` to arrive and be answered and the port serves 64
  at once (`props_recovery`, `features/metrics.feature`), and the HTTP door's writers stay at
  `open_streams` when every one is busy (`http::model`). Not built: a bound on unknown keys'
  lookups apart from known ones, the negative cache's scan, a byte reservation for HTTP read
  answers, bounded usage scans and incremental archive and pack listings (accepted risks).

- **The entitlement's limits under concurrent creates.** A tenant is counted on the node's
  copy of the control plane before the create is proposed: creates through several nodes at
  once, or one just after another before the copy is confirmed, can pass `max_tenants` by a
  few. Checking inside `State::apply` would put the clock and the file into the replicated
  state machine, where every node must decide alike. The creates a restore wraps are counted
  like a create (a deleted tenant's id it keeps, created and deleted again, is not:
  `node::props_entitlement`), under the same tolerance.
- **Enrolment by static config.** A node whose config already lists the larger cluster takes
  the grown list itself (`features/entitlement.feature`, the joining node): the nodes that were
  there refuse it, so the cluster's streams stay where they were. A cluster written larger in
  every node's config from the start is not gated. Until the editions split (the design notes,
  steps F to I), a node with no `entitlement` in its config enforces nothing. A build for tests
  without `LEADER0_ENTITLEMENT_KEY` trusts the tests' key; a release build without it trusts
  none, and a node told to go by an entitlement does not start (  `entitlement::props::a_release_built_without_the_vendor_s_key_trusts_none`; the image takes
  the key as a build argument, from the repository variable).

- **Operators' reads and appends in the audit log.** A node sees an operator and a gateway
  as the same unscoped token, and the gateway carries every tenant's requests: the node records
  what that token does to the control plane and to deletes, not what it reads or appends
  (docs/ARCHITECTURE.md, "The audit log"). Named operators' tokens are not built, so there is
  nothing of theirs to model.

- **Retired writer logs across nodes, and their records' growth on disk.** A retired log
  answers every lookup with the frontier it had in RAM (`Retire`, `store::model_dormant`),
  so what a peer, a client or repair sees of it is unchanged and `Replication`'s view of a
  frontier holds as before; no model of several nodes was extended. The records themselves stay
  for good (about 40 B each on disk, read only when a log that is not in RAM is named or a
  stream's logs are listed): bounding them needs a rule for when no peer or writer can name the
  log again, which nothing here gives.

- **Encryption at rest in a protocol model, and on a real dm-crypt device.** It is the volume's, with no
  protocol of the node's; the node only checks at its start that its data directory is on a
  dm-crypt device (leader0-export's `disk::encrypted_volume`). Its `disk::props_volume` checks
  that against a reference on made-up sysfs trees (stacks of devices, dm-crypt on every path
  down, on some or on none: an aggregate of an encrypted disk and a plain one is not encrypted),
  and `node::props_volume` that a node with `require_encrypted_volume` starts on this machine's volume exactly when it is one;
  `features/encryption.feature` checks the refusal on real processes. A real LUKS device is not
  in CI (it needs root and the dm-crypt module), so the yes is checked only on the made-up
  trees. Kani: the check decodes no bytes (a sysfs file's prefix).

- **A sequence never held between two batches of its log in one segment the cap drops.** A
  log keeps one range per segment (`Cold`), so what it drops with a segment is from the lowest
  batch it still has there to the end of the highest (`vacate` narrows it to those): a sequence
  that never reached the node between them goes with the range, refused and passed over as
  gone. The neighbours went too, so this node serves none of that stretch either way; a peer
  that holds it serves it. Exact pieces need several ranges per segment, which every lookup by
  range would have to tell apart (`NeverHeldNotGone` says so). A drop without `vacate` (after
  `VACATE_TRIES` failed passes) drops the range as absorbed: a sequence never held in it goes
  likewise, and what the log holds inside it is still read and a duplicate.
- **Loom for the storage write path.** Writers take the `Log` under one mutex (the WAL thread,
  and under write caching the callers, whose ordering against it is `WalGate`); other
  threads only read through `Reader` (atomics with acquire/release, `RwLock`s, a `Mutex` around the tail cache).
  There is no lock-free protocol for Loom to explore, and the publication order (`next_lsn`
  stored after the entries) is a single release store, covered by
  `readers_see_appends_concurrently_and_hit_the_tail_cache`.
- **Loom for the live feed.** The feed waits on a `tokio::sync::Notify` (registered before it
  checks the store, the documented no-lost-wakeup pattern) and re-reads the store from its
  position on every wake-up; Loom does not model tokio's primitives, and the model above covers
  what the feed computes from the store, at every interleaving of appends with it.
- **The segment cleaner with replacements, in a model.** Copy forward, the drop and a crash
  anywhere are `CleanerCrash` (above). A replacement is serialised with the copy by
  `Node::clean`, each copy group re-checking what is still retained under it, and is checked at
  the code instead: `node::props_cleaner`, the failpoint test at every step between copy and
  drop (`a_crash_anywhere_between_copy_and_delete_keeps_every_retained_batch_once`) and
  `props_majority` in `crates/cluster/tests/cluster.rs`.
- **Stream classes' lookup in a protocol model.** Which config a stream has is a pure function of its name.
  What classes did add is an interleaving: a read now trims its stream from the reader's task,
  between the cleaner's check and its copy's write (`Cleaner` (`crates/models/src/store.rs`), below; found in
  review, not by the first version of this record, which said no interleaving was new). The
  reads of idle streams past their age limit are example tests in `node::props_classes`, on the
  wall clock: the trim they call is what `store::model_trim` checks.
- **Scoped tokens in a protocol model.** Authorization is a pure function of a connection's identity and a
  request, checked once where requests enter; no interleaving of messages or crashes changes
  it. `Replication` already assumes what it enforces (only a node replicates).
- **Metrics and position expiry in a protocol model.** Which series a scrape has is a function of one node's
  config and positions; a position expires on each node by the commit's own time and the
  config, with no message between nodes. The one interleaving, a restart that replays an
  expired position from the log, is an operation of the property test.
- **The operating metrics in a protocol model, beside copies below target.** Latencies, counters and the
  volume, memory, request and identity gauges are a node's own counters, added where the event
  happens or read at scrape time; no message between nodes and no crash changes what they mean
  (they start at 0 on restart). The OS reads (`du`, `statvfs`, `/proc/self`) are checked by
  example against `du`, `df` and `getrusage`, not modelled. `Batch::kept` is counted by
  `Batch::parse`, which `proto::props` cover: every format round-trips with its count of kept
  events, and mutated or arbitrary bytes never panic. It has no Kani proof, as the mesh's codecs
  over `Bytes` have none (below).
- **The append rate in a protocol model.** The limiter is one number per token under a lock, advanced by a
  pure function of the append's size and the clock; nodes do not coordinate it (which is its
  stated limit, not an interleaving to check).
- **TLS beyond its configuration.** The handshake, certificate parsing and verification are
  rustls's and are not verified here; what is ours is which side uses TLS, with which roots and
  name, and when a certificate is loaded again, and those are tested by example, not modelled:
  the reload is one lock around a pair and two file times.
- **Chunk reassembly in a protocol model or Kani.** A chunk's tag is one byte and the reassembly is a state
  machine over one writer log's events in sequence order, which the broker already delivers;
  its properties are checked for every input shape by the property tests. (Chunks under a dedup id
  are modelled: `ChunkedDedup`.)
- **`Node::read_event` under concurrent trims at the code.** The model has the interleavings;
  the code's tests trim before the read, not between its store reads (there is no seam to
  stop a read between two of them).
- **The mesh codecs under Kani.** They are built on `bytes::Bytes` and anyhow errors; even a
  10-byte `Ack::decode` did not finish in 300 s (atomics, vtables and allocation behind them).
  Property tests above cover them instead, at much larger sizes. What Kani does reach in
  `leader0-wire` are the frames' parts over plain slices (`proto::proofs`: an ack's length in
  either layout, replicate-many an earlier change,
  append-many an earlier change, timed batches and replicates an earlier change, the owner's head an earlier change).
- **P or Stateright for the protocol.** `leader0-models` finds the counterexamples above in seconds
  on models a page long; a second model closer to the Rust code would mean keeping two models in
  step with no new class of bug in reach. Apalache: the state spaces are small enough for
  explicit checking, so symbolic checking buys nothing yet.
- **The summaries' decoders under Kani** (`summary::decode_stream`, `decode_checkpoint`): mesh
  code, like the codecs above; `summary::props` covers them (round trips, every one-byte flip,
  cut and extension refused, any bytes behind a valid checksum, a number longer than it needs or
  past 64 bits refused). redb itself (its pages, its
  commit) is trusted, as the filesystem is: `a_commit_is_read_back_after_a_reopen` and the crash
  tests (`summary:before_commit`, `summary:after_commit`) exercise it.
- **Dormant streams across nodes in a protocol model.** Dormancy is local to a node: a peer's repair wakes
  what it compares (`Inventory` covers what it follows), and `Replication` abstracts a
  node's store as the set of what it holds, which eviction does not change.
- **Index and segment header round trips under Kani.** They need a `File`; their decoders are
  proved panic-free above and the round trips are unit-tested.
- **The node on a current-thread runtime** (`leader0-node serve`'s default; `--runtime
  multi-thread` keeps the worker pool). It changes no protocol, format or invariant: the same tasks
  run, on one thread instead of a worker pool, and the WAL thread hands commits back the same
  way. What it needs, that nothing in the node blocks its runtime thread, is a property of the
  code rather than of an interleaving, and is checked by
  `three_nodes_replicate_on_one_current_thread_runtime` in `crates/cluster/tests/cluster.rs` (three
  nodes and their client on one current-thread runtime); the property and model tests above run
  the same node code on multi-thread runtimes.
- **Resident memory.** What the allocator keeps of freed memory, the page cache, the kernel's
  socket buffers and redb's own allocations are not rules of this code: no property test or
  model can state them. The memory suite covers them by measurement: each scenario runs real
  nodes under a cgroup limit that kills on an overrun and checks the process's peak resident
  memory (`VmHWM`) against a stated bound (`docs/MEMORY.md`, "The suite", has the limits it
  was run at). A scenario that passes says the node survived that workload at that size, not
  that no workload exists that it would not.
- **The streams that cannot leave RAM** (those of the active segment). The budget's rule above
  is stated with them excepted, because the code does except them: `docs/MEMORY.md`, finding
  5, is a design choice not made here. Likewise every row that table calls unbounded (a
  stream's writer logs, a compacted stream's keys, reader groups, a feed's held batches,
  `Status`): there is no rule to check until there is a bound.
- **Kani for the mesh's decoders.** CI's `kani` job runs on `leader0-storage`,
  `leader0-wire` (the trace codec's among its proofs), `leader0-cluster`, the tenant suite, `leader0-node` and the products', at the
  functions over plain slices; the codecs over `Bytes` and anyhow errors (above) stay out, which
  Kani does not finish. The frame's length check is a pure function
  (`rpc::frame_len_ok`) whose property test covers both limits' edges and any 32-bit length;
  `Batch::parse` is covered by `proto::props` (any bytes under a valid CRC) and both by the
  libFuzzer targets `frame`, `batch` and `wire_round_trip` (Fuzzing, above).
- **The public Rust SDK (`clients/rust`) under the formal-coverage gate.** Closed by an earlier change: the
  SDK is a member of the workspace and depends on `leader0-wire` for its wire formats, RPC,
  transport and placement (no copies), and `clients/rust/src` is one of the gate's paths
  (`scripts/formal-gate.py`), but for its Docker testkit (`testkit.rs`, exempt by name). Its
  model test against a cluster of nodes built from the same commit (`model` in
  `clients/rust/tests/model.rs`, as `crates/cluster/tests/sdk_model.rs`) checks it beside its
  `props` modules.
- **The Go SDK's owner and fork (`clients/go/owned.go`) under the formal-coverage gate.** Go has
  no proptest gate. Since S5 the Go owner is a thin caller of the node's owner (`Kind::Owner`):
  the protocol's rules run on the node (`crates/cluster/src/owner.rs`, checked by the cluster's
  `model_owner`, `model_fork` and `model_owner_rpc` walks), and the Go SDK's own code is the
  frame and the answers' words, checked by a unit test against a fake node
  (`TestAnOwnersAnswersReadAsTheNodeSaysThem`) and by `go-client`'s integration tests against
  three real nodes.
- **A damaged index entry read after the open** (`docs/MEMORY.md`, finding 12): fixed in an earlier change.
  Every entry read from an index file is checked (`Seg::check_span`: its header and key up to
  `MAX_RECORD`, `offset + len` without overflow) and refused as `Error::Corrupt` before
  allocating (`log::props_bounds::corrupted_index_length_is_refused_before_alloc`). Not proved
  under Kani (the read needs a `File`). Bytes of the file that change after the open, zeros
  included, are refused by the checksum of their page (`IdxFile`): the property
  `an_index_damaged_under_an_open_log_answers_the_truth_or_an_error` damages the file of an open
  log and compares every read with the one before, and with the reads after the node has rebuilt
  the file.

## The agents: context extents, forks and their protocols

The agents' crates (`crates/export-agents`, `crates/node-agents`, `clients/codec`,
`clients/rust-agents`) implement hooks the node and the SDK define (`leader0_node::addon::Addon`,
`export::Ext`, the SDK's `Transform` and `Rebuild`). `leader0-node` holds none of them, and
refuses what needs them by name (`crates/acceptance-agents/features/no-agents.feature`).

| Part | Tool | What it checks | Where |
|---|---|---|---|
| The trace codec (zstd with the previous event as its prefix), its decoder of a writer's bytes | proptest, Kani, libFuzzer | below | `props`, `proofs` in `crates/wire/src/codec.rs`; `decode`, `round_trip` in `fuzz` |
| The codec's C ABI, for SDKs in other languages | proptest, a fixture | its bytes are the encoder's for any session; what C allows (a NULL handle, NULL bytes with a length, a length over the bound) is refused or a no-op; `clients/fixtures/codec.json` decodes back | `props` in `clients/codec/src/abi.rs` |
| The reader that starts anywhere | proptest model-based, libFuzzer | below | `extents::model` in `crates/wire`; `reader` in `fuzz` |
| One event of an extents stream rebuilt by a node, against retention at any time and a node that holds part of the log | `leader0-models` (`ExtentsRead`), proptest | a read is several reads of the store, and a trim runs between any two; what one rebuild decodes is bounded before it is decoded | `crates/models/src/extents.rs`; `props_event`, `props_damage` in `crates/node-agents/src/extents.rs` |
| One event asked of a stream's nodes (`MeshClient::read_event`), by the SDK and by the gateway's door: the event if a node gives it in time, else the answer that says most (a refusal, gone, lacking); a slow node that holds it is waited for as long as the caller can wait, and a frozen one keeps no tenant of the door's from an answer within its timeout | proptest against a reference, cluster test, acceptance | up to 4 fake nodes, each holding it, trimmed, lacking it, refusing or down, in any order; a holder that takes 4/5 of the timeout, and two frozen nodes asked first; every pair of answers through the door; three real nodes trimmed one after another, one down or not | `model_event` in `clients/rust-agents/src/lib.rs`; `a_door_answers_an_event_from_any_node_that_holds_it`; `what_several_nodes_answer_comes_within_the_tenant_s_timeout_with_one_frozen`; `an_event_one_node_trimmed_is_read_from_another`; `features/cluster/extents.feature` |
| Retention on an extents class: a log is trimmed at a chain's root alone, an idle log is closed, and an event whose root is trimmed is not taken | `leader0-models` (`ExtentsTrim`), proptest model-based | the model's steps on a real store (appends, trims at any age, absorbed segments, evictions, restarts) against a reference after each | `crates/models/src/extents.rs`; `model_arenas`, `props_class_refuses`, `props_bound`, `model_tier_events` in `crates/node-agents/src/extents.rs`; `crates/node-agents/tests/agents/extents.rs` |
| An extents producer after a failed append, with batches in flight | `leader0-models` (`Extents`) | acks, failures and stores in any order against what a reader can rebuild | `crates/models/src/client_agents.rs` |
| `fork(A, at, B)` by copy: cut short and asked again, A's owner writing meanwhile, another client claiming B | `leader0-models` (`Forks`), proptest model-based | `CommittedOnly`, `NoSuperseded`, `PrefixIntact`, `Provenance`, `Fenced` | `crates/models/src/fork.rs`; `props_fork` in `crates/node-agents/src/fork.rs`; `model_fork` in `crates/node-agents/tests/agents/fork.rs`; `props` in `crates/wire/src/fork.rs` |
| The same fork on the cell, modelled before it was built (`serve::fork`, crates/cell/src/serve/fork.rs: `Node::fork`, `fork_look`, `fork_claim`, `fork_done`, `fork_copy`, `fork_moved`, `fork_write`, on the node asked, its ops to the leader; reading A and B off the cell's loop and writing the copy as `Op::Claim` and `Op::Own`, applied by `Table::claim` and `Table::own`): its look and its claim as two steps with ops committed between, each ask's epoch picked freely (a repeated or stale ask's, a claim refused), its leader dying mid-copy with a tail lost or committed by the next, an ask again on the next leader or while one still copies, another client claiming B and appending, B deleted (`Table::delete`: a floor, its events taken back), A's owner writing, superseding and deleting A meanwhile | `leader0-models` (`CellFork`) | `ForkExact`, `AckKept`, `CommittedOnly`, `NoSuperseded`, `PrefixIntact`, `Provenance`, `Fenced`; rules `fence`, `claim_above`, `committed_only`, `stop_at`, `resume_len`, `check_prefix`, `read_committed`, `claim_new`, `same_len`, `unchanged`, `same_from`, `ack_committed`, each off failing; `AckKept` fails with the table's `at_len` and `claim_above` off (`at_len` off alone passes: `fence`, `claim_above` and `same_len` keep it too); `MC_cell_fork_resumed` shows a resumed ask answered done; two asks of epochs 1..3, the other client, a leader dying, a tail of three ops, A of two seqs and two owners (and B deleted once with no death, A deleted once with one; nightly: B deleted with a leader dying). Not verified: A's and B's deletes in one run, and three asks (past a runner's memory); a plain append to B (refused on an owned stream), retention or a trim of A or B mid-copy (it moves neither length nor floor), a tenant moved mid-fork; the code's own run of these interleavings is a walk, not every one: its model test `model_fork::forks_on_a_cell_keep_the_models_invariants` (three nodes over TCP, asks through any node and again while one copies, the leader killed mid-copy, another client's claims and appends; after every step a read of B against the reference: `ForkExact`, `AckKept`, `CommittedOnly`, `PrefixIntact`, `Provenance`, `Fenced`), the old engine's fork tests as a cell's, one each for `unchanged`, `same_from` and `claim_above` (`model_fork::a_fork_whose_stream_is_written_again_as_it_claims_is_told_to_ask_again`, `..._whose_source_is_deleted_as_it_copies_...`, `..._at_or_below_its_stream_s_owner_s_epoch_is_fenced`), and core-cluster.feature's fork scenario (its leader killed mid-fork) | `crates/models/src/cell_fork.rs`, `crates/cell/src/serve/fork.rs`, `crates/cell/src/node/model_node/model_fork.rs` |
| The export of sessions as their requests, and of OpenTelemetry spans as a table | proptest | each event once and whole, whatever a class's config says of extents; damaged events held to their bounds | `props` in `crates/node-agents/src/export` |
| The SDK's agent features over a node: mailboxes, request and reply, checkpoints, extents, messages | proptest, model-based | each request of any session comes back whole, from the start, from a position committed anywhere and from the end; a message's codec round-trips and refuses damage | `crates/node-agents/tests/agents/sdk_model.rs`; `props*` in `clients/rust-agents/src` |

### The gateway and its products

The gateway (`crates/gateway`) speaks the nodes' protocol on one side and HTTP, the nodes' frames
or Kafka's protocol on the other; its products are routes made of the same appends, reads and
owned streams. Their protocols are modelled, and each model names the function its actions are:

| Model | Protocol | Model's file | Code, and its test against the model's rules |
|---|---|---|---|
| `Door` | a client that encodes its own events and retries them over HTTP with an idempotency key | `crates/models/src/client_agents.rs` | `http::append` in `crates/gateway`; `http::model::an_encoded_event_goes_in_an_lz4_batch_the_same_on_every_retry` |
| `DoorRoom` | the door's room for requests in flight, against clients that send a head and no body; more room for what a body decodes to is taken without waiting (`extra_try`; waited for: `MC_door_room_extra_after`; not counted: `MC_door_room_extra_uncounted`) | `crates/models/src/door_room.rs` | `http::body`; `http::model::a_head_with_no_body_holds_no_room_a_ready_append_needs`, `two_bodies_that_fit_one_at_a_time_are_both_served`; `crates/otlp`: `props::a_request_takes_room_for_what_it_decodes_to`, `model::a_protobuf_request_holds_what_it_decodes_to_until_it_is_stored`; `crates/agents`: `a2a::model::a_message_holds_its_room_until_its_task_is_stored`, `tasks::model::a_task_holds_its_request_s_room_until_it_is_stored_and_no_longer`, `tests/follow_memory.rs` (`let_go`: what requests that wait hold, measured) |
| `mailbox` | request and reply by correlation id | `crates/models/src/mailbox.rs` | the SDKs' |
| `Journal` | a journal of tool calls over an owned stream | `crates/models/src/journal.rs` | the SDKs' |
| `session` | an agent framework's session over an owned stream | `crates/models/src/session.rs` | the SDKs' |
| `SessionStore` | a Claude Agent SDK session store over a transcript's stream and its project's index: batches given again, dropped after their tries, a process killed anywhere, a batch refused for good, a delete cut and asked again, or come between a batch's tries, the session then written by another process. `StoredOnce`, `InOrder`, `Listed`, `AckedStored`, `NoConflict`, `Deleted`; each of its nine rules off fails | `crates/models/src/session_store.rs` | `clients/python/src/leader0_client/claude_agent_sdk.py`, `clients/typescript/gateway/claude-agent-sdk.js` (its `model:` and `props:` tests, `clients/typescript/tests/gateway/claude-agent-sdk.test.js`, are these too); `test_model_a_store_agrees_with_what_the_sdk_was_told`, `test_props_the_last_record_is_the_latest_session_whatever_the_clocks_said` in `clients/python/tests/gateway/test_claude_agent_sdk.py`, and the SDK's own conformance suite and a node and a machine killed (`features/clients.feature`, `features/cluster/claude-agent-sdk.feature`) |
| `CheckpointSaver` | a LangGraph checkpointer over a thread's stream: two processes, checkpoints whole and in parts, writes stored before their checkpoint, state records, answers lost, crashes, and the thread deleted and begun again while the other process holds it (a new stream, whose offsets start again). `OneChild` (an exclusive saver's checkpoint has one child), `StoredNotRefused`, `StoredOnce`, `SameAnswer` (a process that opens the thread at a state record answers as the whole log does, or knows that it cannot); each of its nine rules off fails; with a delete, the offset alone fails `SameAnswer` (`MC_saver_deleted_offset_alone`: the CI counterexample, a process that held the deleted stream storing its state record on the new one), and so does reading the thread before each put (`MC_saver_deleted_read_first`: deleted and written again between that read and the append), and the producer rule holds (`MC_saver_deleted`, `MC_saver_deleted_shared`). Bound: three appends, one answer lost, one delete | `crates/models/src/checkpoint_saver.rs` | `clients/python/src/leader0_client/langgraph.py`, `clients/typescript/gateway/langgraph.js`; `clients/python/tests/gateway/test_langgraph.py`, `clients/typescript/tests/gateway/langgraph.test.js`: the same answers as LangGraph's in-memory saver after any steps of two processes, and a test for each rule; LangGraph's conformance suites, two runners of a thread, and a process and a node lost (`features/clients.feature`, `features/cluster/langgraph.feature`). Not in the model: `drop` records, a thread whose records are of a release without producers (its offset alone stands for it, as before), more than one delete, a thread copied (`copy_thread`: the model holds one thread, and a copy is two. The copy is a fork, which holds its source's records, the thread's own before a delete among them when it is copied back to its id, and knows none of their producers: a record of another thread resets the producer read, and only the thread's own since give it; `test_a_thread_copied_back_to_its_id_after_a_delete_is_written_again`, `a thread copied back to its id after a delete is written again`), several namespaces, and with them when a replay's subgraph may begin again (the tests have them), and the versions of a channel's values, which two branches give apart (`test_two_branches_of_a_thread_keep_their_own_values`) |
| `durable` | Durable Streams' idempotent producers and expiry, and what a read marks up to date (`FreshTail`: 2 gateways, any steps of the other between a read's beginning and its answer; `prove_tail` or `look_after` off fails it; not modelled: one look for several reads, nodes that do not answer, how often a stream is taken over again, and the waking of live reads, which `durable::model` has by example) | `crates/models/src/durable.rs` | `crates/durable`: `props`, `model` (`a_read_that_says_up_to_date_is`: appends, deletes and reads through two gateways on one node; forks, by example: `a_source_written_through_another_gateway_is_forked_whole`, `a_stream_is_forked_as_soon_as_its_append_is_answered`, `a_fork_no_node_can_take_yet_is_asked_again`), and "A stream written through a second gateway is not read stale through the first" in both `durable-streams.feature`s |
| `StreamState` | an append that says where the stream ends, a read that says it is up to date, and a takeover from a checkpoint in the log: two writers, two gateways, answers lost, requests that arrive again, crashes (`ExpectedEnd`, `OneWinner`, `NoDuplicate`, `StoredNotRefused`, `RefusedAtEnd`, `FreshRead`; eight rules, each off in a config that must fail). Not in the model: retention, which takes the log's start (`a_stream_that_retention_trimmed_is_served_from_what_is_kept`, and a scenario) | `crates/models/src/stream_state.rs` | `crates/durable`: `props` (`a_checkpoint_s_state_says_what_the_whole_log_says_or_that_it_does_not_know`), `model` (`a_stream_s_state_is_the_reference_s_whatever_was_checkpointed`, `a_read_of_the_whole_log_cut_short_leaves_no_half_of_the_state`: cut at each step) |
| `A2aTasks` | A2A tasks over streams | `crates/models/src/a2a.rs` | `a2a` in `crates/agents`: `a2a::props`, `a2a::model` |
| `AguiThread` | an AG-UI thread, posted to and followed | `crates/models/src/agui.rs` | `agui` in `crates/gateway`: `agui::props`, `agui::model` |
| `Tasks` | MCP tasks in owned streams | `crates/models/src/tasks.rs` | `tasks` in `crates/agents`: `tasks::props`, `tasks::model` |
| `OtlpRetry` | an exporter's retries of a span | `crates/models/src/otlp.rs` | `crates/otlp`: `props_route`, `model` |
| `TraceRouter` | a span teed to a route stream and delivered to each destination by a leased worker: at least once, dead-lettered before it is passed; workers that find a lease free together do not both take it (`claim_once`, off: `MC_router_unconditional_claim`); a delivered batch whose commit's answer is lost is counted (`ask_again`, off: `MC_router_commit_asked_once`), unless its gateway crashed, its lease lapsed or its worker gave up a commit refused 150 times | `crates/models/src/router.rs` | `crates/router`: `props`, `model` |
| `RouterLease` | the router's lease on a stream that was deleted once: a look at who holds it passes the delete's epoch and no owner's, so it fences no holder (`probe_deleted_only`, off: `MC_router_lease_probe_past_fence`) and waits one lease time, not two (`look_past_delete`, off: `MC_router_lease_delete_for_fence`) | `crates/models/src/router_lease.rs` | `crates/router`: `model::a_lease_whose_stream_was_deleted_is_taken_after_one_ttl` |

What the code is checked for beyond them:

| Part | Tool | What it checks | Where |
|---|---|---|---|
| The HTTP door's paths, positions, keys, bodies and queries | proptest | each comes back as what it was made from, and any other bytes are refused or name something a tenant may name; no path reaches the nodes' own streams | `http::props` in `crates/gateway` |
| Owned streams through the door | proptest model-based | a request is served by its own claim's owner or refused, whichever claims, evictions and failures come between | `http::model_owners` in `crates/gateway`; `http::model` (`forks_through_the_door_keep_the_models_invariants`) |
| Who a request is: the operator's tokens, share links, and the tenancy hook (`admit::Admit`) | proptest, model tests over a node | a token opens its own prefixes alone; a link reads its one stream until it expires, and no altered link reads; each request is admitted and metered by the tenancy; a config asking for what `Operator` does not do is refused at the start | `share::props`, `frames::props`, `frames::model_admit`, `admit::props` in `crates/gateway` |
| The Kafka door's admission | proptest | a token signs in to its first prefix with its rights; a revoked key's recheck finds nothing; an open prefix signs nothing in; each produce and scan is admitted and metered | `kafka::props` in `crates/gateway` |
| A stream's digest (docs/DIGEST.md) | proptest, a published vector | a digest of any prefix verifies against the stream however its logs were read; any edit, drop or reordering of what it covers fails; the separators (`leader0-chain-v1`, `leader0-digest-v1`) are its format's version, and a digest made with others is refused | `chain::props` in `crates/gateway` |
| OTLP's decoders of an exporter's bytes | Kani, proptest | `varint` over every 11 bytes agrees with a reference and never panics, `fields` never takes more than the message holds, an id is its length or refused; any bytes are spans or refused; protobuf and JSON decode to the same spans; the bounds on spans, values, events and depth | `proofs`, `props` in `crates/otlp/src/lib.rs` (CI job `kani`) |
| OTLP's records as stored and where they go (docs/OTLP.md) | proptest | every convention's attributes fill the GenAI fields, unknown ones are kept, the precedence by key holds and a useless value is passed over; a session id of any convention names the record's stream; a log record of no id is in a stream named after its service, whatever the name; a column is its field where an attribute under its GenAI key could not be used | `props` in `crates/otlp/src/lib.rs` and `crates/node-agents/src/export/props.rs` |
| The proxy's paths, headers and recording | proptest, model tests against a provider | a call stays under its upstream's host and path; a hop's headers and Leader0's do not go on; an answer is recorded whole however it is cut, and replays as it was; a key in a call's query, under the names the proxy knows one by, is never in the path recorded, and a page's token is; over slow appends, the session holds a call's `end` when the client's answer ends, whole or broken off | `props`, `model` in `crates/proxy/src/lib.rs` |
| MCP's and A2A's JSON-RPC | proptest | any bytes are a call or refused with the specification's code; parameters are kept as the values they were, without decoding a body to many times its size | `mcp::props`, `a2a::props`, `tests/decode_memory.rs` in `crates/agents` |
| The router's config, addresses and redaction | proptest | a destination is a public address unless the operator allows any, checked where its name is resolved; redaction leaves no match in a string value and is idempotent; a trace is kept or dropped whole | `props`, `transform::props` in `crates/router` |

Not verified, and why: a session store whose streams a class's retention trims, and a delete of a session that is being written
(docs/CLAUDE-AGENT-SDK.md says to do neither, and gives a class with no retention; the model's `quiet_delete` off is the second); the doors under Kani (hyper and serde_json); the doors' memory under many
tails (bounded by count, not by bytes); the doors over more than one node (their tests run one); the
batch's lz4 block across gateways of two versions (one that compressed differently would make a
retry across an upgrade a conflict, which the client sees as 409); an append that expects an offset
of a stream deleted and created again, which the new one may end at too (docs/DURABLE-STREAMS.md).

Not built: a proof of a Durable Streams stream's end with no claim. A gateway that lost a stream
takes it over again to answer a read at its end, a read-only token's too, once a second at most
(`Held::retake_in`): each reads the log from its last checkpoint, and a writer can get 503 while its gateway reloads.
A read answered from the nodes, with what proves that no acknowledged write is past it, would be
needed where several gateways must serve one stream's readers while it is written. It is a new
step of the owners' protocol: modelled first, beside `FreshTail`.

### The codec and the decoder: `props` and `proofs` in `crates/wire/src/codec.rs` (`leader0_wire::codec`, re-exported as `leader0_wire::extents`)

Format version 2: one zstd frame (level 3) with the writer log's previous event as its prefix,
behind a version byte and the distance back to the chain's root. A version-1
event (its arena recipes) is refused by its number.

- Any session (it grows, changes near the top, drops old messages, interleaves two
  conversations, repeats, sends something unrelated, parks) with any limits round-trips byte for
  byte, each event's distance back is under `reset_events`, a chain goes on only while it
  holds under `arena_bytes`, and `check` takes each event at its sequence with its length.
- Any bytes handed to a decoder in the middle of a real chain, or to a new one, are decoded or
  refused, and where they are decoded `frame` takes them with the decoded length.
- An event with any one byte changed is refused, or is the same event; cut anywhere, it is
  refused.
- `check` takes what an encoder makes and, of damaged (changed, cut, grown) or any bytes,
  everything a decoder of the log takes; a root before the log is refused.
- A varint round-trips; one cut short or over 64 bits is refused.
- Examples: what libzstd decodes and the format does not take is refused (a frame without its
  checksum or its length, a skippable frame before or after, two frames), and so is a
  version-1 event, by its version; the conversation that grows is stored about once; a chain
  is cut at `arena_bytes`; a sequence that goes back starts a new chain.
- Kani (`proofs::check_is_total_and_takes_only_a_whole_event`): `check` over every byte
  pattern of up to 16 bytes and any sequence never panics, ends, and takes only an event of
  this version of at least its smallest form (15 bytes), at most `MAX_EVENT_BYTES` long;
  `proofs::frame_is_total_and_takes_only_a_whole_frame`: `frame` alone over every 16 bytes takes
  only a zstd frame (its magic) of at least 13 bytes. The frame's decompression is libzstd's (C): no proof reaches it; the props and the fuzz targets
  do.

### The reader from anywhere: `extents::model`

Two writer logs of sessions, stored as chunks of 3 to 40 bytes or whole, read through
`Readers` (the code `Consumer::take` calls) by a loop that does what `take` does: batches of 1
to 8 events, a log read again from where the reader says. Each log is trimmed at any point, the
reader starts at any position of each, holds everything or nothing between logs (a budget of 0:
every switch between the logs drops an arena), and stops after any number of rounds, after
which another reader starts from the position the first would commit. The reference is the
rule: a reader yields exactly the events that start at or after its position and whose arena
starts at or after the trim, each once, whole, in order; the two readers together yield the
same. 192 cases on a PR. A second property removes any events from what is served (the broker
does not, in this mode): the reader still yields only events that were sent, in order, and
comes to an end.

**Two rules the model holds in place** (each was reasoned out before the code, and removing
either makes the model fail; see the pull request for the runs). A log on its way back to
where it stood keeps its arena until it is there, whatever the budget: with a small budget two
logs read in turn would each drop the other's arena, and neither would get back. And a reader
goes back only for an arena it does not hold: where events are missing between two it was
served, going back cannot bring them, so it passes over to the next reset.

Not verified, and why: libzstd itself (C: the props and the fuzz targets reach it, no proof
does); an extents class's behaviour over more than one node, and the agents' own fork (the
agents' node, `leader0-node-single-agents`, runs one; a toy addon's fork runs over three,
`props_fork_host` in `crates/cluster/tests/owned.rs`); a model test of the rule that refuses an event whose root is trimmed over random steps
(`tests/agents/extents.rs` holds the model's counterexamples as examples); the decoder whole under
Kani (libzstd is C: its checks over plain slices, `check` and `frame`, are proved instead); that a
trim never falls inside an arena, which `ExtentsRead` leaves to a writer that resets
(`MC_read_no_resets` is what one that does not costs; the events after such a trim are passed over by
a consumer and answered gone by a node, both checked); and the producer's failure rule against
appends failed at random (the SDK has no seam for it: a stream deleted under the producer is the
example).
