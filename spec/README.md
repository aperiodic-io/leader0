# Formal verification

What is checked, with which tool, to what bound, and what is left out. Every check runs in CI
on each pull request (`precog-models` in `tla` — which replaced the TLA+ / TLC specs in #166 —
Kani in `kani`, the property and model tests in `test`), with bigger bounds in `nightly.yml`;
`formal-coverage` fails a pull request whose changed code no property or model test runs (below).
Historical `spec/**/*.tla` paths in the table below now live as Rust models under `crates/models`.

| Part | Tool | Why this tool | Where |
|---|---|---|---|
| Crash recovery of one segment, group commit, write caching | TLA+ / TLC | Exhaustive interleavings of writes, writeback in any order, power loss and media damage; small state spaces, no infrastructure | `spec/storage/SegmentLog.tla` |
| Segment roll, directory fsyncs, the two-slot manifest | TLA+ / TLC | A power loss between any two steps of a multi-file protocol | `spec/storage/SegmentRoll.tla` |
| Decoders of records, manifest slots and index files | Kani | Bounded proofs over every byte pattern, at the code itself | `#[cfg(kani)] mod proofs` in `crates/storage/src/{record,log}.rs` |
| The Enterprise entitlement: what a node allows with a valid, expired, missing or unreadable file; its file's decoder | `precog-models` (`Entitlement`), proptest, Kani | A file changes under a running node at any time; the decoder reads bytes an operator mounts | `crates/models/src/entitlement.rs`, `entitlement::props`, `node::props_entitlement`, `#[cfg(kani)] mod proofs` in `crates/mesh/src/entitlement.rs` |
| The HTTP door's check of a stranger's encoded event (`extents::check`) | Kani | Every byte pattern of up to 16 bytes and any sequence: it never panics, ends, and takes only an event of this version of at least its smallest form | `#[cfg(kani)] mod proofs` in `crates/extents/src/lib.rs` |
| The codec behind the SDKs' C ABI (`clients/codec`) | proptest, a fixture | The ABI's bytes against the encoder's for any session, parks and a sequence that goes back; the fixture the TypeScript and Python SDKs check their bytes against, decoded back by the Rust decoder | `props` in `clients/codec/src/lib.rs`; `clients/{typescript,python}` codec tests |
| Leaderless appends at k of n, failure domains, retries, conflicts, repair, dedup, write caching, `Client::end` | TLA+ / TLC | The protocol's failure modes are interleavings of messages, power losses and disk losses across nodes | `spec/mesh/Replication.tla` |
| Reader-group positions and compacted streams across nodes; cursor reads with failover | TLA+ / TLC | Commits and batches reach nodes in any order | `spec/consumers/Positions.tla` |
| A reader's cursor bounded across writer starts: a writer's epochs folded into one entry, older epochs fenced | TLA+ / TLC; proptest against the store (`store::tests::model_fence`: the fence of a writer beside two others, one of them next to it in order, so its lookup is of its own logs only: precog#298); a model test of the SDK past `MAX_CURSOR_LOGS` starts | 3 nodes, 2 epochs of a writer sending at any time, 1 batch each (2 nightly) | `spec/cursor/CursorBound.tla` |
| A reader's cursor bounded across writers that never come back: a log retention took all of on every node, by a round of answers per node and one more, dropped unfenced (`Forget`, precog#234) | Rust model checker (`crates/models`, `cursor.rs`); proptest of the SDK's `forget` (Rust, and its Go port) | 3 nodes, 2 copies, 2 epochs, 1 batch each, retention on each node; a node starting with nothing on 2 nodes | `crates/models/src/cursor.rs` |
| Live subscriptions: the start point, per-log order, held batches, per-stream watch and damage stop | `precog-models` (`LiveFeed`, `TailWatch`) | Batches become durable out of order around the moment a feed starts; per-stream `Store::watch` with interleaved streams and disk damage | `crates/models/src/livefeed.rs` (`spec/livefeed/LiveFeed.tla`) |
| A live feed of a set of streams, added to and removed from while it runs (#273; modelled before it is built) | Rust model checker (`crates/models`, `multifeed.rs`) | 2 streams, 3 batches each, 3 adds and removes, a wire of 4 (4 batches, 5 ops nightly). Each rule turned off fails: arming before reading (`NothingMissed`), an add arming and waking the feed (`NothingMissed`), the start fixed at the add (`InOrder`), and a send that checks the member's generation, not only its membership (`InOrder`) | `crates/models/src/multifeed.rs`. The code is `LocalNode::many_feed`, checked against it by `props_many_feed` (node). The linger after a wake (`feed_wake_batch_ms`) needs no change to the model: it only puts the feed's next step later, among the writes, adds and removes the checker already interleaves at any point; `props_many_feed` runs with it on (1-19 ms) and off, and `a_feed_woken_from_idle_waits_its_linger_and_reads_what_woke_meanwhile` checks the wait itself |
| A feed of a set of streams on a node that holds only some of them, the rest carried for it by their nodes (#273; modelled before it is built) | Rust model checker (`crates/models`, `multirelay.rs`) | 2 streams on 2 peers, 2 batches each, 3 adds and removes, one peer gone, pipes and the reader's wire of 3 (3 batches, 5 ops nightly). Each peer is a `MultiFeed` that answers each change at once. Each rule turned off fails: a stream's changes kept on its first pipe while that pipe lives (`InOrder`), a remove told when the peer's answer is passed on (`NoneAfterRemove`), and the reader's feed ended when a pipe ends (`Delivered`) | `crates/models/src/multirelay.rs`. The gateway's frames door (`Gateway::feed_many`) is this relay with one pipe, which a stream's changes always take: its members outside the tenant's prefixes never reach a node. Not modelled: a key revoked (each frame is checked before it is passed on, as `relay_feed` does: `props_control`) |
| Replicates coalesced per peer (`Kind::ReplicateMany`, docs/AGENT-APPENDS-PLAN.md item 4; modelled before it is built) | `precog-models` (`ReplicateMany`) | One origin and one peer, 2 batches, 2 retries or hedges (two copies of a batch can meet in one frame), 2 faults among a peer refusing one batch of a frame, a peer crash (its unsynced writes, the link and its frames and answers gone) and a frame timed out at the origin; window 1 (nightly: window 2, 3 retries, 3 faults). Invariants `NoLostAck` (a credited peer ack is a durable copy) and `DuplicateNotConflict`. Each rule turned off fails: a batch credited from its own ack alone (`NoLostAck`), the answer sent once every batch of the frame has its outcome (`NoLostAck`), a copy of an unsynced batch answered once that write is durable (`NoLostAck`), a frame's batches reserved one after another (`DuplicateNotConflict`). Not modelled: version negotiation (a peer of a version before it closes the link on kind 13, which fails each batch on it as `Unknown`: a liveness question, tested by `features/upgrade.feature`) | `crates/models/src/replicate_many.rs` |
| Replicates coalesced per peer at the code: the frame and its acks, the peer protocol a hello answer says, the peer's serve arm, the origin's coalescer | proptest, proptest model-based, Kani | The codec round-trips; cut short it is refused or a frame of the batches before the cut; a damaged byte is refused or read as exactly the bytes it now is; an answer of another count of acks is refused whole (`proto::props`). Kani: the decoder's parse never panics and takes only its form, every batch non-empty, in order, covering the frame (`proto::proofs`, 14 bytes, 19 s). The peer against the model's reference (`node::tests::model_replicate_many`): frames of random batches, byte-identical copies in one frame and across frames, other bytes under a held identity; each ack is the reference's, confirms its batch's identity, each batch counts as a replicate in `precog_requests_total`, and the node holds exactly the reference's batches; a frame naming another origin than the connection's peer is refused whole. The origin against a scripted peer over TCP (`node::peer::model_replicate_many`): each replicate gets ack i of its frame, those waiting while a frame is out go together in the next, a short answer or a closed link fails every batch of the frame, and a peer whose hello says a peer protocol below this one's (none, 1 or 2) is refused at the hello, naming it, and sent nothing (`a_peer_whose_hello_says_an_older_protocol_is_refused_naming_it`). `features/mesh.feature` (a peer killed mid-frame loses no acknowledged batch), `features/upgrade.feature` (a node of this release beside nodes of the previous one, which speak frames too). Not verified: a peer's crash in the code tests (the scenario's kills and the model's crash cover it); the window of one frame per peer as a bound on latency (a measurement, `results/replicate-many.md`) | `proto::props`, `proto::proofs` (`crates/wire`), `node::tests::model_replicate_many`, `node::peer::model_replicate_many` (`crates/cluster`) |
| Appends coalesced per node (`Kind::AppendMany`, docs/AGENT-APPENDS-PLAN.md item 5; modelled before it is built) | `precog-models` (`AppendMany`) | One client and two nodes, 2 appends, 2 retries or hedges (the same append in frames to both nodes, or twice in one frame), 2 faults among an append of a frame that errs, a node crash (its writes not yet durable at their copies gone, with its frames and answers), a dropped connection mid-frame (a partial frame: never served, the node's writes going on, their answer lost) and a frame timed out at the client; window 1 (nightly: window 2, 3 retries, 3 faults). Invariants `NoLostAck` (an acknowledged append is durable), `DuplicateNotConflict` and `AnswerPerAppend` (one ack per append of a frame, ack i for append i). Each rule turned off fails: an append settled by its own ack alone (`NoLostAck`), an append that errs answered `Unknown` in its place (`AnswerPerAppend`), the answer sent once every append of the frame has its outcome (`NoLostAck`), a copy of an append not yet durable answered once that write is (`NoLostAck`), each append of a frame reserved as its own `Append` (`DuplicateNotConflict`). Not modelled: version negotiation (a node whose hello answer says an older protocol is refused at the hello: `client::model_append_many`), and the per-append checks (token, quota, rate), which are the `Append` arm's for both kinds (the code tests below) | `crates/models/src/append_many.rs` |
| Appends coalesced per node at the code: the frame, the protocol a hello answer says to a client, the node's and the gateway's serve arms, the Rust and Go clients' coalescers | proptest, proptest model-based, Kani, Go tests | The codec round-trips; cut short it is refused or the appends before the cut; a damaged byte is refused or read as exactly the bytes it now is (`proto::props`); a batch's crc of bytes too short to hold one is 0 (a tenant's 1-byte append panicked the node's and the gateway's request task). Kani: the decoder's parse never panics and takes only its form (`proto::proofs::append_many_parts_take_only_their_form`, 12 bytes, 12 s). The node against a reference node sent each append alone (`node::model_append_many`): frames of random appends to a tenant's streams, another tenant's, the node's own, junk, byte-identical copies in a frame and across frames, other bytes under a held identity, as the unscoped and a scoped token; each ack's status is the reference's in its place, the counts and the held batches are the reference's, a cut frame is refused whole; a client's hello is answered with the protocol over a connection. The gateway's frames door against a reference door (`frames::model_append_many`): each ack the status the same append gets alone through the tenant's checks. The Rust client against a scripted node over TCP (`client::model_append_many`): each append is acknowledged by the ack naming its own batch, the first `window` go at once and alone, those waiting go together in the next frame, an `Unknown`, a short answer or a closed connection has each append of the frame retried, and a node whose hello says a peer protocol below this one's is refused at the hello, naming it, and the append fails with that error, not failed over (`a_node_whose_hello_says_an_older_protocol_is_refused_naming_it`; the Go SDK's `TestANodeWhoseHelloSaysAnOlderProtocolIsRefusedNamingIt`). The Go SDK against a fake node (`many_test.go`) and the golden frame (`go_fixtures.rs`). `features/mesh.feature` (a node killed mid-frame loses no acknowledged append, and each is read once from every node), `features/upgrade.feature` (nodes of this release and the previous one, both speaking frames). Not verified: the window as a bound on latency (a measurement, `results/append-many.md`); the gateway's appends to its nodes, which go one at a time | `proto::props`, `proto::proofs`, `client::model_append_many` (`crates/wire`), `node::model_append_many` (`crates/node`), `frames::model_append_many` (`crates/gateway`), `clients/go/many_test.go` |
| A peer's inventory for a node's repair skipping a log the node acknowledged, by replicate, up to its frontier (the 50k list's (c); modelled before it is built) | Rust model checker (`crates/models`, `repairskip.rs`) | One log of 4 batches written at A and replicated to B, under write caching (and synced), replicates lost, B crashed twice losing its unsynced tail, repair's fetch failing after A answers, repair following A's log a page (1 or 2 records) at a time from a position B's checkpoint keeps (5 batches, 3 crashes nightly). A page judged by its own records (`skip_by_page`) holds, as does #368's rule of the log's high. Each rule turned off fails `Hidden`: skip only on acknowledgements of every sequence up to the high, a request carrying B's incarnation that resets A's record of an older one, an acknowledgement counted only for the incarnation that sent it, a checkpoint that keeps B's position only with what it holds synced, and a page judged by its own records, not by an LSN outside it | `crates/models/src/repairskip.rs`. The code (`Acked`, `Node::acked_by`, `Node::acked_whole`, `Store::inventory`'s `skip`) is checked against the model's reference by `model_acked` in `crates/cluster/src/node/tests.rs`: its record never covers a sequence the peer did not acknowledge in that incarnation, an inventory leaves out a log only for the peer and incarnation that acknowledged all of it, and a page judges a log by its own records and the next page names what the asker lacks. Not checked: that the acknowledgement's tag (the incarnation this node knew the peer at when it sent) is never newer than the one that took the batch, which rests on learning it from the peer |
| Wire codecs: batches (every format), acks, append and replicate bodies, log keys, compacted-stream snapshots, repair's inventory answer (binary; JSON refused) | proptest | The bytes come from the network or the disk; Kani does not finish them (below) | `mod props` in `crates/mesh/src/{proto,node}.rs` |
| A client's batch carries an identity a node can keep (precog#206, findings 10 and 11): a client's batch under the last epoch (`u64::MAX`, which no delete's floor reaches) or whose header names a CRC other than its own as its identity (which every node would take for a retry of that batch, or a conflict with it) is refused before it is acknowledged (`client_refuses`); a peer's is not checked again | proptest, unit, acceptance | any epoch (the last, the one before it, small ones) and a forged identity or none, keyed and compressed batches: refused exactly under the last epoch or a forged identity, with its identity, and never for a peer; `features/storage.feature` (a 1-node cluster, both editions). Not verified: logs written under the last epoch before this refusal stay undeletable (a versioned `__floors` change, deferred); a CRC-32 identity can still collide (a wider identity is a format bump) | `node::props::a_client_s_batch_is_refused_under_the_last_epoch_or_another_s_identity` |
| What a node acknowledges reads, and a read claims only what it read (precog#206, finding 12): a client's compressed batch whose block does not decompress to its length is refused before it is acknowledged (`Batch::readable`; parsing does not decompress); a read by event time (`Store::read`) whose stream's index, or a batch's events, do not read is an error, not a partial list with the whole coverage | proptest, unit, acceptance | `readable` against `visit_events` and `try_events` over damaged blocks (any byte flipped, a block of a shorter buffer) and the good one; at the node, a client's damaged batch refused and nothing stored, a good one taken; at the store, an absorbed segment's index cut to nothing fails the read; `features/storage.feature`. Not verified: the compacted stream's replay (`Store::lsns`) and a cursor read's walk still log an index that does not read and go on with what they have (deferred: neither claims a coverage) | `proto::props::visit_events_refuses_damaged_compressed_blocks`, `props_tokens::a_client_s_compressed_batch_that_does_not_decompress_is_refused`, `store::props_tail::a_read_whose_index_does_not_read_is_an_error` |
| RPC frame reader | proptest, libFuzzer | Any byte stream, cut into any reads | `rpc::props`, `fuzz` (`frame`) |
| A frame's room in the budget before its body (precog#206, finding 3): a node's and a gateway's connections read a frame's length, take room for it in the shared budget (`Meter`, `inflight_bytes`), then read its body within `deadline(BODY_WAIT, len)`; a body past a read's 64 KiB holds half the budget's room too while it is on its way | model tests at the code, acceptance | A frame waits for room before a byte of its body is reserved (its connection's buffer stays at a read's size); a body that trickles past its deadline fails the read and frees its room; stalled bodies hold half the budget at most and a small frame finds room in the rest; `features/memory.feature` (`@stress`): 200 connections that said hello each 15 MiB into a 16 MiB frame, the node in 256 MiB, peaks at 55 MiB and answers (main's node does not take the connections). Not verified: fairness between tenants inside the budget (one tenant's stalled bodies hold half of it for a deadline; per-tenant shares are not built: accepted risk) | `rpc::props::model_admitted_*` |
| Three real nodes and a client under network faults, crashes and restarts from a two-layer disk: appends with retries, tenants created on the control plane, repair, what every node serves after it; a seed replays | Deterministic simulation (turmoil, its `unstable-fs`), `precog_cluster::history::check` | The bugs between nodes are interleavings of messages, timeouts and crashes; one seed fixes them all, so a failure replays | `crates/cluster/tests/sim.rs`, `crates/storage/tests/sim_disk.rs` (below) |
| The real threads of the WAL's hand-off (callers, the gate, the WAL thread's groups, rolls and retention) and of the storage tail cache (the appender's publish, readers, a clear) | shuttle (random and PCT schedules) | The code `WalGate` and the log's publish order abstract: N appenders pipelining, retention and a reader on the real log; a thousand schedules a scheduler on a PR, twenty thousand nightly | `wal::model_shuttle`, `log::model_shuttle` |
| The segment log's read APIs through appends, rolls, retention, lost index files and reopens | proptest, model-based | The code against a list of records, after every step | `model` in `crates/storage/tests/log.rs` |
| The store's identity and frontier rules | proptest, model-based | | `store::model` |
| Dormant streams: eviction, wakes, checkpoints racing changes, crashes and the restart from a checkpoint | TLA+ / TLC | Interleavings of a checkpoint taken under the lock and written without it, evictions, changes and power losses | `spec/store/Dormant.tla` |
| Dormant streams at the code: every query of a store that puts its streams out of RAM, fails checkpoints and reads, and crashes, against one that keeps them | proptest, model-based | A twin store is the reference: what RAM held is what must come back | `store::model_dormant` |
| Retired writer logs: a log that holds nothing leaves RAM for a record of its own, through checkpoints racing appends, failed writes, crashes and a stream given up | TLA+ / TLC, proptest | Interleavings of a checkpoint collected under the lock and written without it; at the code, the twin store above | `spec/store/Retire.tla`, `store::model_dormant` |
| Summaries and the checkpoint on disk | proptest | Round trips, every damage refused, any bytes, a number in one LEB128 form only, a commit read back after a reopen | `summary::props` |
| Repair following a peer's log (`Control::Inventory`) through peer crashes that lose an unsynced tail and reuse its LSNs, follower crashes and lost disks, and the list of nodes changing under it | TLA+ / TLC, proptest | A cursor into another node's log is only as good as that log's history, and as the lists it was reached under | `spec/mesh/Inventory.tla`, `store::props_rejoin`, `props_move`, `store::props_inventory` (a page: a run of records from the cursor, at most so many records and logs) |
| The WAL: group commit, ack order, a failed fsync | proptest, model-based | Grouping and the fsync rule at the code | `wal::model` |
| The WAL's write-caching gate: callers write under the log's lock, a roll or retention diverts them to the WAL thread | TLA+ / TLC | Its bugs are interleavings of worker threads and the WAL thread over two locks and a queue | `spec/wal/WalGate.tla` |
| The segment cleaner: each stream's own retention under the node cap, through slow batches and restarts | proptest | After every pass: the log within the cap, every log the newest suffix of what was written to it (no hole, once, byte for byte), a stream within its own retention (and within one batch of it unless the cap cut it) | `node::props_cleaner` |
| Stream classes: which config a stream has; the cleaner's properties with the streams' retention from classes | proptest | The lookup against the rule spelled out (own entry, else the longest class prefix); the cleaner's invariants do not depend on how a stream got its retention | `node::props_classes`, `node::props_cleaner` (`classes`) |
| A tenant's class as an append reads it, without a copy or a key: after every CreateTenant, SetClass and DeleteTenant | proptest | Against the keyed lookup it replaced (the control plane's state, the audit stream plain), on the append's path and the keyed one; and that the append's allocates nothing | `node::tests::props_class` |
| A stream's own retention: what a trim forgets by age and by bytes, of batches in RAM, absorbed, out of RAM and copied forward, and that a trim with nothing to forget reads no index | proptest, model-based | A read asks for a trim before it is served: it must be exact, and free when nothing is due | `store::model_trim` |
| The cleaner's copy against a batch forgotten meanwhile by another task (a read's trim, a delete) | TLA+ / TLC | An interleaving across the await of the copy's write | `spec/store/Cleaner.tla` |
| A writer log's floor across a node-cap drop, its stream in RAM or not, its copies (an earlier pass's, a retention gone since), batches that landed late, a retry or repair after, and what a cursor reads | TLA+ / TLC, proptest model-based | An interleaving of the pass's steps with an eviction; at the code, every writer goes through `reserve`, against a reference of what is held and forgotten | `spec/store/LogFloor.tla`, `store::model_floor` |
| How much a node told to bound its copies writes again: no more than it takes in, and a cap's worth; and, with copies in segments of their own and the freest dropped (not built), no more than it takes in with nothing cut | TLA+ / TLC | A cap of 8 events in segments of 2 with a stream retaining 7 (9 segments taken in; 14 for the freest), and a cap of 24 with a stream retaining 6 (16 segments), any mix of new events, one restart | `spec/store/CopyBound.tla` |
| A tenant's append rate across the cluster (#46): one counter between faults, whichever gateway or node an append comes through; a rate that changes keeps what was counted | `precog-models` (`TenantRate`), proptest, cluster tests | 3 nodes, appends at any node with either of two rates, 3 crashes or restarts. A switch per rule (`forward`, `shared_order`, `keep_on_rate`), each off fails `OneCounter`; `MC_rate_partition` fails it too, and is the stated tolerance (a node up but slow to answer is passed over and a second counts). The rate itself is one `Limiter`'s (`node::model_limiter`); at the code, two gateways and two nodes held to one rate with a node down | `crates/models/src/rate.rs`, `node::model_limiter`, `props_gateway` in `crates/gateway/tests/frames.rs` |
| Owned streams (B1/B2), modelled before they are built: dense sequence numbers from one owner, a takeover from a majority that fences the one it supersedes, a delete during a takeover | `precog-models` (`OwnedStreams`) | 3 nodes, 3 owners giving out 2 sequence numbers (a delete: 1), and 4 owners giving out 1 (nightly: Figure 8's bound). A switch per rule (`fence`, `majority_tail`, `stamp_epoch`, `truncate_losers`, `delete_refuses`), each off fails `NoLostAck` or `DeletedStaysDeleted`. Same-epoch resume (docs/OWNED-AND-FORKS.md decision 3, O2): a second owner of epoch 1 rebuilt from a majority's copies with no promise, its rules `identity_conflict` (batch identity) and `expect_seq` (`Precog-Expect-Seq`). With no takeover after it (1 owner and the resumer, 2 sequence numbers) it holds, and fails `NoLostAck` with `identity_conflict` off; `expect_seq` off still holds (it orders a client's retries, which `NoLostAck` does not see). With a takeover after it (`MC_owned_resume`, 2 owners and the resumer, 1 sequence number) it fails `NoLostAck` with every rule: an unacknowledged entry of the first owner on one node and the resumer's acknowledged entry on two rank alike (the log of epoch 1, length 1), and the next owner can keep the first. Kept as the counterexample. Decided (O2): a miss never resumes; it answers 409 `reclaim` and the client claims at a new epoch (`reclaim`: the second gateway promises as an owner of a new epoch), and `MC_owned_reclaim` holds at the counterexample's bound. The gateway (F1-5, `gateway`): each claim's client is served by the gateway's owners, and `FencedStaysFenced` (nothing acknowledged to a client after a newer claim owns the stream) holds with the rule `epoch_key` (owners keyed by (stream, epoch): 3 claims, 2 sequence numbers, `MC_owned_gateway`) and fails with it off (keyed by the stream, the newest claim's owner acknowledges a client it superseded: `MC_owned_gateway_stream_key`, 2 claims, 1 number). The code is built (the node's side in `precog-node`, `owned`; the owner in the Rust SDK) and held to the model by the rows below. Not verified here: `match_seq_num`, `trim` and repair beyond an owner's own log | `crates/models/src/owned.rs` |
| Owned streams at the code, a node's side: a node's copy (its fence and the runs of owner logs it took), its answer to a promise and to an owner's log, the delete's floor; its record on disk | proptest model-based, proptest, Kani | The model's `Replica` is `owned::Copy`: its `Promise` is `Copy::promise`, its `Adopt` is `Copy::accept`, its `Delete` the stream's floor. Along random walks of the model's steps (4 owners, 2 sequence numbers, a delete) every node's copy holds what the model's does, and refuses what the model refuses; each rule taken out of the code fails it (`stamp_epoch` and `truncate_losers` also as figure 8). An owner at or above the floor carrying a deleted entry is refused, and so are runs that are not a log (unit tests: the model's owners are all below the floor, and its runs are well formed). The record round-trips and refuses any damage; Kani: `decode` never panics and takes only a log of its version (two runs). The code is in `precog-node` (`owned`), so a Community node answers an owner as a majority of 1 (`node::props_edition`: promise, an owner's batch, a superseded owner fenced across a restart, no plain append to an owner log; `features/community.feature`). Not verified: the directory's fsync after `owned.redb` is created (no crash test reaches it). The owner's side is the SDK's (below) | `owned::model_owned`, `owned::props_owned`, `owned::proofs` (`crates/node/src/owned.rs`), `node::props_edition` |
| Owned streams at the node's door: an owner's requests (`Control::Promise`, `Own`, `Owned`) to three nodes over TCP; the batches of owner logs a node stores, how far it holds its log, a delete's floor above every owner a node promised; no plain append to an owner log | proptest model-based, proptest | Any steps of five owners (promises, appends, resends of an older owner's entries, a batch of a log its runs do not name) and deletes, against `owned::Copy` (held to the model above) and the batches each node was sent: every answer (fence, runs, how far held, refusal) is the reference's, and a delete's floor is above every fence and owner log (the review's finding: a floor from the writers held alone left an owner taking over above it). Found by it: a node still counted as held a batch its stream's delete forgot. The writer a batch's header names (`Batch::writer_of`), against `parse`. Not verified: a node of the stream down during a delete (its fence is not counted; the model's delete is acknowledged at a majority, whose fences are); an owned stream under retention (`trim` is not built for owned streams: a trimmed log holds nothing) | `model_owned_requests_answer_as_the_copies_do` (`crates/cluster/tests/owned.rs`), `proto::props` |
| Owned streams' owner, the SDK's (`precog_client::owned::Owner`): takeover from a majority's copies, dense appends acknowledged at a majority, a node behind caught up, a node that missed a delete passed over | proptest model-based, examples, acceptance | Walks of owners taking over in turn, appends by any of them (superseded ones included), a node killed and started again (one at a time), and deletes, on three in-process nodes over TCP: the model's `NoLostAck` (every later owner holds each acknowledged event at its number; no number acknowledged twice) and `DeletedStaysDeleted` (no owner from before a delete is acknowledged after it), and a superseded owner refused at its next batch. Each owner rule taken out fails it (`majority_tail`, acknowledgement at a majority, `stamp_epoch`'s ranking, the log cut where its copy holds it, the catch-up of a node behind). Found by it, each pinned as an example: a node that missed a delete handed a new owner what it forgot, and the takeover never finished; a node behind held the append's own batch past its gap, and the owner gave up on it. `features/owned.feature`: a superseded owner stops at its next batch; no number lost or given twice across takeovers with nodes killed; a delete during a takeover deletes, for an owner with entries and for one with none yet (fails with the delete's fences left out). Through the gateway an owner is refused (`Control::Promise` and `Own`, before any node is asked: `frames::props::an_owner_s_requests_are_refused_before_any_node_is_asked`), and the SDK says the refusal as it is (`owned::props::a_refused_takeover_is_said_as_the_refusal`): the gateway is one door to all the stream's nodes and answers `Nodes` with itself, so an owner counted one node's promise as a majority's, which is the model's `majority_tail` off (`NoLostAck` fails); reproduced before the fix at the real processes, 5 acknowledged events lost by the next owner once the gateway's first node froze. `features/gateway.feature`: a tenant claiming an owned stream through the gateway is refused, and no node took its promise. Not verified: two owners' takeovers at once (the walk takes steps one at a time; the model has them interleaved); a reader that is not the owner (none is built: `Owner::read` reads the owner's log); the Go SDK's owner (its own row); the Python and TypeScript SDKs are clients of the gateway's owner (F1-6, the row on owned streams over HTTP) | `model_owner` (`crates/cluster/tests/owned.rs`), `owned::props` (`clients/rust`), `features/owned.feature` |
| Owned streams over HTTP (F1-5): the gateway's claim and owned append (`Http::claim`, `Http::owned_append`), its owners keyed by (stream, epoch) (`Owners`), each owner refusal's status and code | proptest model-based, proptest, examples, acceptance | `model_owners`: any claims (epochs in any order, as claims at once finish), requests and failures, with room for fewer streams than claimed, against a reference: a request is served only by the owner claimed at its very epoch while it has not failed or been put out (the model's `epoch_key`; never one rebuilt, O2), `fenced` below the newest epoch the door knows (a newer claim, a fence the nodes named, or an owner put out, whose epoch is kept), else `reclaim`; a tenant's owners are held to `open_streams` and a claim puts out only its own tenant's; an owner a request holds is never put out. An append dropped mid-flight (its client gone) poisons the SDK's `Owner` before it sends (found by review: it left the owner free to append other bytes at the same number, a second log of the epoch as `MC_owned_resume`; `model::an_append_cancelled_mid_flight_leaves_the_owner_to_take_over_again` failed first), and a request behind a poisoned owner is `reclaim` (`model::a_request_behind_an_unknown_outcome_is_told_to_reclaim`). A claim counts against the tenant's rate and quotas (`model::a_tenant_s_claims_count_against_its_rate`). `props::an_owner_s_refusal_says_its_code_and_epoch`: a fence is 409 `fenced` with the newer epoch, a delete 404 `deleted` with its floor, through the owner's context, anything else 503; routes round-trip `/claim`. `model::a_tenant_owns_a_stream_through_the_door` (a node over loopback): claim, appends at dense numbers, `Precog-Expect-Seq` (409 `seq_mismatch`), an encoded event checked, a newer claim through this door and through another fences (409 `fenced`), a door restarted or another answers 409 `reclaim`, a claim again holds every acknowledged event, a delete 404 `deleted`. `features/owned-http.feature`: claim and append with a node down, a second claim fences the first, a restarted gateway answers `reclaim` and a claim again holds every event, `Precog-Expect-Seq` refused and nothing stored, a deleted stream. An owner's event is at most what a node's `Control::Own` takes (one 16 MiB frame, the batch in JSON numbers: about 3.75 MiB, `most_owned`), held at its bound and one byte past it (413). Not verified: two claims at once through one door (the older is answered `fenced` if it finishes second; no test interleaves them); an event under that bound that a node's WAL segment does not fit (`too_large`, small segments) is refused by the nodes as `Malformed`, answered 503, and the client claims again (the SDK's `Owner` is poisoned by it: a limit of the owner, not of the door); the checkpoint, handoff and owner routes (not built: F1-4) | `http::model_owners`, `http::props`, `http::model` (`crates/gateway/src/http.rs`), `features/owned-http.feature` |
| Forks by copy (docs/OWNED-AND-FORKS.md F2-0), modelled before they are built: `fork(A, at, B)` copies owned A's first `at` events into owned B and writes a fork event at `at`; a request and its retries after a crash, A's owner writing and taken over meanwhile, another client claiming B mid-copy | `precog-models` (`Forks`) | A of 2 seqs and 2 owners (an uncommitted tail superseded by a takeover), 3 fork attempts each with any `at`, one other claimant of B; B's owned protocol taken as given (one log, a fence, an append replacing the log from its seq: `OwnedStreams` above). Invariants `CommittedOnly`, `NoSuperseded`, `PrefixIntact`, `Provenance`, `Fenced`. A switch per rule (`committed_only`, `hide_superseded`, `stop_at`, `fence`, `resume_len`, `check_prefix`), each off fails. Not verified: a plain A and a cross-tenant fork (refused by name before anything is read; acceptance in F2-0a), batches of more than one event (one at a time is the finer interleaving). Not built yet: F2-0a holds the code to it | `crates/models/src/fork.rs` |
| Owned streams in the TypeScript and Python SDKs (F1-6): `claim`, `owner`, an owner's `append` (epoch, `Expect-Seq`, time, encoded), its refusals as typed errors | unit (against each SDK's fake door), acceptance | Each SDK against its fake (`clients/typescript/test/fake.js`, `clients/python/tests/fake.py`, which answer as `http.rs` does): a claim's appends take the next numbers under its epoch to the digit (past 2^53: TypeScript gives it as a `bigint`, error bodies included), `Precog-Expect-Seq` and `Precog-Time-Us` sent as asked, an owner of a claim made elsewhere by its epoch; `Fenced` (with the newer epoch), `Reclaim`, `SeqMismatch` (next seq), `Deleted` (floor), and no claim made by the SDK after any of them; sent again only after 429 (a 503 is not, the event stored once); an encoding owner's events are the encoder's from the claim's next sequence, and after a refusal the next is a reset. `features/clients.feature`: the TypeScript SDK claims and appends, the Python SDK claims (encoded) and holds every event, the first is told `Fenced` by the second's epoch, a restarted gateway answers the second `Reclaim`, and a claim again goes on; the quickstart's owner snippets run as printed. Not verified formally: the formal gate covers `clients/{rust,codec}/src` only, so these SDKs have no property tests; they are thin over the door, whose mapping is the row above's | `clients/typescript/test/client.test.js`, `clients/python/tests/test_client.py`, `features/clients.feature` |
| `precog-node owner <stream>`: each node's copy of an owned stream as the operator reads it (`Control::Owned`, `Control::Floor`), in lines and `--json` | unit, acceptance | A copy is shown as the node has it (fence, runs, events held); one is deleted when its floor is above its fence, and one taken over at the floor since is not; a node that did not answer says why (`props::owner_shows_each_node_s_copy_and_says_which_are_deleted`). `features/owned.feature`: after a takeover every node is fenced at the second owner with both runs; after a delete with a node down, the nodes that answer say deleted and the one down says it did not answer. Not verified formally: formatting only, no protocol (the CLI is outside the formal gate, `scripts/formal-gate.py` EXEMPT) | `precog-node`'s `props`, `features/owned.feature` |
| A tenant's quotas of stored bytes and of streams at the gateway | Model tests at the code, against a node | A quota reached is refused at both doors and freed by a delete; not modelled: counts are the nodes' answers, sampled every `quota_ttl`, and a tenant passes a quota by what it appends or starts through other gateways in that long (the stated tolerance) | `http::model`, `props_gateway` in `crates/gateway/tests/frames.rs` (`a_tenant_s_key_opens_its_prefix_through_the_gateway_until_it_is_revoked`) |
| Deleting a stream: an epoch floor that replicates as a record, through batches in flight, crashes, a node down during it and a lost disk | TLA+ / TLC | Its failure modes are interleavings: a batch reserved before the floor and durable after, a restart replaying what was deleted, a stale peer handing the stream back | `spec/mesh/Delete.tla` |
| Deleting a stream at the code: what a delete forgets and refuses, against a reference, through the floors' stream, streams leaving RAM and restarts; the floor's choice | proptest, model-based | The model's rules are the store's `reserve`, `settle` and `open`; a twin store checks them with dormant streams | `store::model_delete`, `store::model_dormant`, `node::props_delete` |
| A/B feeds deduplicated by hash (the protocol research's §5.3 design (c), shadow hashes; modelled before it is built): collector A sends events in full, collector B only each event's 8-byte dedup hash (a shadow) and keeps the payload; the node matches a shadow against a stored copy or asks B for the payload (a want), which B sends as an ordinary append (a fill). No event either feed saw is lost (`Union`), none is stored twice inside the dedup window (`Once`), a hash-only message creates nothing (`NoPhantom`), and every event either feed saw is durable once nothing more can happen (`Complete`) | `precog-models` (`ab_dedup/AbDedup`) | Two events, each seen by A, B, both or neither; A and B racing (a shadow before or after A's copy, A's copy between a want and its fill), A never sending, retries by both, one node crash (unsynced copies, pending shadows, wants, owed acks and messages in flight lost), B's connection dropped or B dialling another node at any time (any message to or from B lost: a want comes back on its shadow's connection, so a want to a B that moved is lost, and Retry covers it), a dedup entry's expiry: 953,416 states. Each rule off fails: FillChecked (`Once`), Keep (`Union`), ShadowNoIndex (`NoPhantom`), MatchDurable (`Union`: B's own unsynced fill), Retry (`Complete`), Rebuild (`Once`). **Why one node.** Dedup decides at one index: a stream's producers send to its first node (the Rust SDK's `home`, the Go SDK's hash), and the standby's shadows and fills go there too, so A's copy, B's shadow and B's fill meet the same index; that node is the model's. Another node of the stream only records the ids of the batches it replicates, already decided by the first, so a copy that is still replicating is never matched there in the normal case, and a shadow sent to a node that does not hold the stream is passed on to one that does. When the first node is down, A and B fail over in turn; the node they reach knows the down node's copies only once they have replicated or been repaired, so an event either feed sends again in that window can be stored twice. That is today's dedup (a node's window is its own), not this protocol's: `Once` holds per index, and `Union` holds across nodes (nothing is let go of that no node holds). **MatchDurable across nodes.** A shadow is matched against a copy durable on the node that answers, not on `target_copies`. For an event A sent, that is enough: A keeps it until its append is acknowledged on `target_copies`. The one copy B depends on is its own fill whose append's outcome was unknown: a later shadow may match it while it is durable on fewer than `target_copies` nodes, and a lost disk could then lose it. Rule FillSettles closes it (`AbLoss`: two nodes, `target_copies` 2, the first node's disk lost for good, B's messages lost): B settles an event it filled only by that fill's acknowledgement, on `target_copies`, sending the same batch again, and never shadows it again; off, B's retried shadow is matched against the fill's copy durable on the first node alone, B lets go, the node is lost, and so is the event (`Union`). At the code, the SDKs' `Standby` keeps each fill batch until acknowledged and sends it again first (`props_placement::a_standby_settles_an_event_it_filled_only_by_the_fill_s_acknowledgement`, the Go SDK's `TestAStandbySettlesAFilledEventOnlyByItsFill`: no second shadow, each event once on both nodes). At the code: the shadow and want codecs round-trip and refuse damage (proptest; Kani: `shadow_parts`, `want_parts` take only their forms); the node's want names exactly what no copy holds and a filled stream holds each event once (`props_shadow`, against random A and B sets and late active copies); the index lookup claims nothing (`dedup::model`, `Op::Match`); a shadow passed on by a node that does not hold the stream (`props_placement`); the client sends a shadow only to protocol 3 (`client::props`); the SDK's `Standby` with an active `Producer` on three nodes; `features/dedup.feature` (both feeds, the active down, the standby down, the node restarted during a shadow's wait); the Go SDK against the node. Not verified: more than two events or one crash in the model; the SDK's `Standby` under its own model (its Keep and Retry are checked by the scenarios and the cluster test) | `crates/models/src/ab_dedup.rs`, `proto::props::shadows_and_wants_read_back_and_damage_is_refused_or_read_as_it_is`, `props_shadow`, `dedup::model`, `props_placement::a_shadow_passed_on_is_answered_by_one_of_the_stream_s_nodes`, `props_placement::an_active_and_a_standby_collector_store_each_event_either_saw_once` |
| A delete request on its way to the nodes (precog#206, finding 9): applied once, or said unknown. A delete forgets the writers there are when it is applied, so one sent again after a node took it forgets a writer that started in between | `precog-models` (`deletes/Asked`), proptest model-based, cluster test, acceptance | One request, three nodes, two writers starting and appending meanwhile, the request or its answer lost, a dial that fails. Rule Once (a request a node may have applied goes to no other node; the outcome is unknown) off fails `Kept`. At the code, `MeshClient::once` (the frames gateway's delete, the Rust SDK's `Client::delete`, so the HTTP door's) against the model's rule with nodes that refuse the dial, answer, stay silent or close; a node passing a delete on (`Node::forward`, `once`) through a proxy that loses the holder's answer; `features/gateway.feature` with the gateway's first node frozen. The SDK resolves an unknown outcome by the stream's floor (`Control::Floor`), asked of another node, through the same proxy. Not verified: a delete id carried to make a resend safe (not built: the caller is told the outcome is unknown, and the HTTP SDKs do not resend a delete) | `crates/models/src/deletes.rs`, `client::props::model_once_sends_a_request_to_one_node_at_most`, `props_placement::a_delete_passed_on_goes_to_one_of_the_stream_s_nodes_at_most`, `props_placement::the_sdk_tells_a_delete_whose_answer_was_lost_took_effect_by_the_stream_s_floor` (`crates/cluster/tests/cluster.rs`) |
| A stream's nodes in a cluster of more nodes than copies: only they store it, and an ack's copies are among them; and the list of nodes changing under it, each node learning of it in its own time | TLA+ / TLC | Batches reach nodes from clients, peers and repair, through crashes and a lost disk: which paths must refuse a stream that is not the node's is a question about all of them at once. A move's failure modes are interleavings of nodes on different lists: who may vouch, and what may be given up | `spec/mesh/Placement.tla` |
| Giving a stream up at the code: gone by identity, feed, read and to the cleaner, taken again whole, through checkpoints and crashes; moves on a five-node cluster against the model's invariants | proptest, model-based | The model's Release is the store's `release`; its rules (Recompare, Quiesce) are checks under the store's lock. The cluster test takes the model's steps in any order | `store::model_release`, `props_move` in `crates/mesh/tests/cluster.rs` |
| A node that stays unreachable taken out of the list with no operator: who decides, when, and what the other nodes see | TLA+ / TLC, proptest model-based | Decisions made from stale answers by nodes that each think they lead, interleaved with deaths, restarts, cut-offs and the lists' pull: which rules keep a list from shrinking past a stream's copies, losing two nodes in a step or coming back to a node it left. At the code, `replacement` and `Command::Replace` on a simulated cluster against the model's invariants | `spec/mesh/Replace.tla`, `node::model_replace`, `control::model` |
| The end of a stream for a client that reaches it through nodes that do not hold it | TLA+ / TLC | Whether two answers are two nodes' is a question about who answers for whom | `spec/mesh/End.tla` |
| A stream's nodes at the code: the choice (one per failure domain, the same from any order of the list, a node added moves no stream between the others), and a five-node cluster against the model's invariants | proptest, model-based | The choice is a pure function every node and version must agree on; the cluster test takes the model's steps (appends through any node, repair) | `placement::props`, `props_placement` in `crates/mesh/tests/cluster.rs` |
| Scoped tokens: what a token reaches, what each request needs, who a connection is | proptest | The scope rule against the rule spelled out (the node's own `__` streams and the usage ledgers `_usage/` reached by no token, precog#206); the handshake against a table of every token as a client and as a peer, with and without a peers' token | `node::props_tokens` |
| A tenant's reader position through the frames gateway (precog#206, finding 2): it names only writer logs its stream has, as a node holds a scoped token's commit to; the gateway sends it under the nodes' own token, which a node holds to nothing | model test at the code, acceptance | `names_its_writers` is the one rule, at the node (a scoped token, a key) and at the gateway (a tenant, from the stream's ends as its nodes answer them): through a gateway, a writer and a read-only tenant each commit their writer's position and are refused a writer the stream does not have, another epoch of its writer and a stream nobody wrote; `features/gateway.feature`. Not verified: a budget of group names a tenant may hold (none is built; each commit is still a name's length and its stream's writers, kept until its stream's age limit, `LocalNode::expire_positions`; a stream with none keeps it: accepted risk) | `props_gateway::a_tenant_s_requests_reach_its_streams_through_the_gateway_and_nothing_else_does` (`crates/cluster/tests/gateway_frames.rs`) |
| A stream's class is decided once (simplification review §3): its own entry or longest class in the config, else its tenant's class in the control plane (`classed`, with where it comes from, `ClassKey`), for the appends, the passes, the listing and the scrape; a tenant's class's readers are one series however many streams (docs/METRICS.md) | proptest, acceptance | any config of exact names and prefix classes, a name, and a tenant's class or none: the config's precedence first, else the tenant's under `<tenant>/*`, a stream's own entry no class; `features/metrics.feature` (a tenant's class's sessions under one series as they grow from 5 to 25). Not changed: `precog_stream_*`'s `count` label keeps its own lookup (a compatibility decision); a node counts a tenant's stream under its class once it has learnt the tenants' classes (`plane.asked`) | `node::props_classes::a_stream_is_kept_by_the_config_first_then_its_tenant_s_class` |
| The Community edition (`precog-mesh` without `enterprise`): what it refuses before it writes, and one copy by default | proptest (deterministic) | Each Enterprise setting refused by name and taken by Enterprise; a cluster's `control`/`placement.json` refused; with `--no-default-features`, `Node::open` refuses before the data directory exists, and `target_copies` defaults to 1 (CI's `acceptance-community` runs them on that build); `init --nodes` over 1 and `restore --tenant` refused | `node::props_edition` |
| The binary picks the edition, not the build's features (simplification review §1): the Community binary's `init` writes one copy, a config file that does not say how many copies takes its binary's edition's default (`NodeConfig::parse`: three for Enterprise, one for Community), and a node started by the Community binary (`LocalNode::start`) answers Enterprise-only requests as Community, also in a workspace build that unifies `enterprise` into `precog-node` | proptest, unit, acceptance | either edition, a config with 1 to 5 copies or none, and a damaged file; a node started by `LocalNode::start` in an `enterprise` build refusing a peer's replicate as Enterprise-only; `features/single-node.feature` with the Community binary of both builds (the pure one in `acceptance-community`, the `enterprise` one beside the node's in the shards: `scripts/acceptance-bins.sh`). Not changed: `NodeConfig::single` and a config read by serde alone keep this build's default (a library caller's), and the `--no-default-features` lib lane stays | `node::props_edition::a_config_without_copies_takes_its_binary_s_default`, `a_node_on_its_own_serves_as_the_community_edition_whatever_the_build` |
| Metrics and positions that do not grow with the sessions: which series a scrape has, and when a reader's position expires | proptest, model-based | The series against the rule spelled out (per class, per named stream, per token); positions against a reference of commit times and age limits, through restarts | `node::props_metrics` |
| Operating metrics (docs/METRICS.md): a stream's ingest counted after dedup and under its config key, every append timed under the answer its client got, each group commit timed with the bytes it made durable | proptest, model-based | Against a model of the node (which identities it holds, which keys each stream has seen): the counters per key, their sum against what the node holds, the outcomes; the fsync count against `precog_fsyncs_total`, its bytes against the log's growth, with and without write caching | `node::props_metrics` |
| Histogram buckets | proptest | Each `le` bucket counts exactly the values at or below its bound, for any values, bounds and their neighbours included | `metrics::props` |
| Dedup memory by owner: indexed and recorded ids, and what the indexes hold on to | proptest, model-based | The split after every check, record and tick; the memory against what the maps have room for; nothing after a sweep of idle streams | `dedup::model` |
| Copies below target: a batch counted from before it is sent until each peer confirms it by its reply or by holding it when repair reads its log | TLA+ / TLC, examples | Lost replicates and lost replies interleaved with the origin's repair reading the peer's log from a cursor | `spec/mesh/UnderReplicated.tla`, `model_metrics` in `tests/cluster.rs` |
| A token's append rate: what is admitted, what waits, what is refused | proptest | For any appends at any times, what is admitted carries no more over any stretch than the rate allows plus one burst; a refusal charges nothing; a writer at its rate never waits | `node::model_limiter` |
| TLS: which addresses parse and how they are dialed; who a node serves; a certificate replaced on disk | proptest, examples | An address keeps its scheme, host and port and nothing else parses (property); 3 nodes over TLS, a plain client, another CA and another name refused, half a pair not served (examples: the handshake itself is rustls's) | `transport::props`, `props_tls` in `tests/cluster.rs` |
| Events larger than a batch: the SDK's chunk codec and the reader's reassembly | proptest, model-based | Any events round-trip in chunks of any size; a reader from any position yields exactly the events that begin at or after it and resumes at an event's start; whatever chunks are missing it yields only events that were sent, in order; on a cluster against the events sent | `precog-client`: `props`, `model` |
| Appendable messages (#192): begin, append, commit and abort one event on the chunk tags, read whole or as deltas | proptest, examples | A model writer log of whole events and messages committed, aborted or left open, chunked at 1 to 16 bytes: from any start a whole reader yields each committed message once and no other, a delta reader shows each message's parts in order with how it ended, and either one stopped anywhere resumes at a message's start and loses nothing; whatever events are missing, a whole reader yields only what was sent and a delta reader a prefix of a message, never an end it did not see; the SDK's producer refuses a part out of place. Not verified: a Kani proof of `Assembly::push` (it holds `Event`s of heap `Bytes` and `String`s, past what Kani finishes; the tag decode is the one-byte match the properties run); no protocol model, as it adds no message, retry or step to the broker's | `chunks::props` in `crates/wire`, `props` in `clients/rust` (examples) |
| Context extents: the SDK's recipe codec, its decoder of a writer's bytes, the reader that starts anywhere | proptest, model-based, libFuzzer | The bytes come from the network; the reader is a state machine over a log that retention cuts and a memory budget empties | `props` in `crates/extents` (the codec), `extents::model` in `crates/mesh` (the reader), `crates/client/fuzz` |
| An extents producer after a failed append, with batches in flight | TLA+ / TLC | Acks, failures and stores in any order against what a reader can rebuild | `spec/client/Extents.tla` |
| A producer's retry of an event beside its first copy in flight | TLA+ / TLC | The node keeps the copy of a dedup id that reaches it first, and batches in flight reach it in any order: `MC_retry` (4 batches, 2 ids, 3 in flight) keeps `FirstSentIsKept` (of the copies that did not fail) with the rule of `Producer::flush` (a batch repeating an id in flight waits), `MC_retry_pipelined` fails it without, and `MC_retry_forgets` fails it for a producer that forgot every id in flight when one batch failed (a review found it; `a_failed_batch_frees_its_own_ids_and_no_others`). In code: the client's model test `events_larger_than_a_batch_come_back_whole_once_and_in_order` (a nightly run of 2,000 cases found it). Not modelled: two producers of one stream sending the same id, where the first to arrive is kept by design; a failed batch of unknown outcome that reaches the node after its retry (no producer can order that) | `spec/client/Retry.tla` |
| A hedged append: one batch sent to the next node while the first has not answered (`MeshClient::append`) | Rust model (`crates/models`), model test | Attempts that arrive, are answered, or are given up on and arrive later, at any nodes in any order, the batch spreading between nodes: `client/MC_hedge` keeps `AckedOnce`, `HedgeNeverConflicts` and `RefusedStoresNothing`; `client/MC_hedge_encoded_again` (each attempt encoded anew) fails `AckedOnce`, and on one node (`_one_node`) `HedgeNeverConflicts`, `MC_hedge_refuses_in_flight` (a refusal said while another attempt flies) and `MC_hedge_forgets_silence` (a refusal said after an attempt given up on) fail `RefusedStoresNothing`. The mesh side, two attempts of a batch at any two of 3 nodes at once, crashes and a lost disk: `mesh/MC_append_hedged` (one batch; two batches outgrow 15 GB). The code against a reference that tries the nodes in turn: `client::props::a_hedged_append_settles_as_the_nodes_tried_in_turn_say`. Which node is next is the model's free choice (any node, any order), so a producer's, hedged among the stream's nodes and failed over to the client's others once none of those flies (`MeshClient::append_to`, `tries` in `clients/rust`), keeps the same invariants; that it is that order: `client::props::a_hedge_goes_to_the_next_node_it_is_told_to_try`, `client::props::a_slow_stream_s_node_is_not_hedged_to_another_but_one_down_is_failed_over`, `props::an_append_is_hedged_among_the_stream_s_nodes_or_all_if_none_say` | `crates/models/src/client.rs` (`hedge`), `crates/models/src/mesh_a.rs` |
| A client that encodes its own events and retries them through the HTTP door with an idempotency key | TLA+ / TLC | Lost answers, retries still on their way, and any gateway (a restarted one) taking the retry, against the node's identity rule: `MC_door` keeps `StoredOnce` and `AckedIsStored`; `MC_door_stamped` (a gateway that stamps its own time) and `MC_door_new_log` (a client that sends again in a new log) fail `StoredOnce` | `spec/client/Door.tla` |
| One event of an extents stream rebuilt by a node, against retention at any time and a node that holds part of the log | TLA+ / TLC, proptest | A read is several reads of the store, and a trim runs between any two | `spec/extents/ExtentsRead.tla`, `extents::model` |
| The dedup window and its cap; an idle stream's index swept | proptest, model-based | Against a map of each id's last-kept second | `dedup::model` |
| Restarts: a compacted stream's newest values, a rebuild beside an older node's `floors` file refused, naming it; a restart within the dedup window holds the hot budget and indexes only streams with ids (#293), and wakes a stream over the budget once, not once a record (#357) | proptest | | `node::props_restart` |
| One log a directory: a second open of a segment log's directory, in the same process or another, refused before it reads or changes anything; the holder goes on; a successor opens it once the holder is dropped or its process ends; a second node on a data directory refuses to start, and a node opened again in one process waits for the one before; a node shut down in place (`Node::shutdown`) lets its directory and ports go at once, whoever still holds it, and takes no write after | proptest (model-based), examples | Two handles opening, appending and dropping in any order against a model of who holds the directory and what was appended (the codebase audit of 2026-11-27, finding 2: two handles both acknowledged LSN 1). Not modelled in TLA+: the lock is the operating system's, with no protocol of the log's | `props_lock` in `crates/storage/tests/log.rs`, `node::props_restart`, `features/storage.feature`, the restarts in `crates/mesh/tests/cluster.rs` |
| Recovery: the index replay in chunks of any size, with late, twice-logged and replaced batches, from nothing and from a checkpoint; what a start says of its phases; its probes; a start killed at any step | proptest, model-based, examples | A replay that absorbs segments on the way against one that keeps the log in RAM and against the live store  An absorb leaves the store's lock free at least a third of its length, sampled from another thread (`model_replay::absorb_leaves_the_store_s_lock_free_between_slices`, #60: one lock grant a slice stalled appends for the whole absorb). Not verified: what an append waits through a pass, a timing (measured by `crates/cluster/tests/copy_forward.rs`, `results/copy-forward.md`; no acceptance scenario on the debug binary tells it apart) | `store::model_replay`, `store::props_recovery`, `node::props_recovery`, `summary::props`, `props` in `crates/storage/tests/log.rs` |
| The whole path (SDK, mesh client, RPC, node, store, WAL) on a 3-node cluster, one node down then repairing | proptest, model-based | Reads, resumes, ends and latest values against what was acked | `crates/client/tests/model.rs` |
| Deletes followed to every copy: a node's disk, the packs' store and the archive rid of a deleted stream's bytes within the bound, through nodes down for the delete, crashes, restarts, stores that do not answer and an archiver taken over; at the code, a node given batches, deletes, passes at a clock of its own and restarts, against what each delete doomed and what the disk's files hold; the staircase of what is doomed against every delete kept; the checkpoint's new field round-tripped and refused damaged | TLA+ / TLC, proptest (model-based) | A bound in time over interleavings of passes, repair, crashes and failures; at the code, a search of every file of the node's directory | `spec/deletes/Followed.tla`, `spec/deletes/FollowedDisk.tla`, `node::model_followed`, `store::props_doomed`, `summary::props`, `node::model_packs`, `node::model_archive` |
| The off-site archive and a restore: one node of a stream's list archiving it at a time, taken over when its heartbeat in the store is stale, through a store that loses a PUT or its answer or tears an object, crashes, retention, a delete, a destination per tenant, and a restore of what the store holds | TLA+ / TLC, proptest (model-based), libFuzzer | Its failure modes are interleavings of a pass with retention, a crash and the store's faults; the restore is against a real node's log | `spec/archive/Archive.tla`, `spec/archive/RestoreTenants.tla`, `node::model_archive`, `archive::props` (the chunk codec's in `crates/node`), `control::model`, `fuzz` (`archive`: a chunk) and `crates/cluster/fuzz` (`archive_control`: the control plane's parts) |
| The archive packed across logs: each archiver puts one object a pass holding its logs' new chunks and the marks of what it decided (a log's delete, its retention floor; on each chunk where the log began and its generation), and one compactor rewrites objects judging from the store alone (results/archive-packing.md; modelled before it is built) | Rust model checker (`crates/models`, `archive_pack.rs`) | Two archivers of 2 logs of 2 batches: appends, retention on the log's nodes, a batch replaced by other bytes from a sequence on (the log's next generation), a delete on the log's nodes, a move of a log between the archivers (its new archiver resumes from the store); objects of chunks and marks (4 in the store, in any order, the two logs interchangeable), a torn PUT, a crash that loses an archiver's memory and its compaction in flight, compaction in two steps (read an object, then put its rewrite and delete it), an object dropped whole, the store's sweep of torn objects. pr: each fault alone with a move: 1 tear (7.3M states, 25 s), 1 crash (1.5M, 5 s), 1 replace (8.9M, 28 s); nightly: each pair of faults without a move (4.5M, 25M, 5.9M states; 115 s). Invariants `Lost` (a log the store has held no delete of, archived as its archiver counts it past what a restore of the store alone gives back, without a hole, from where its nodes begin it), `Resurrected` (a restore gives back a log the store has held the delete of), `Ambiguous` (a restore takes an older generation of a sequence than the store holds). Each rule turned off fails: a log counted archived only once its object reads back whole (`Lost`), an archiver new to a log counting only objects that read whole (`Lost`), compaction deleting the old object only once the new one reads back whole (`Lost`), compaction judging from the store's marks alone, not the log's nodes (`Lost`), a restore leaving out a log the store holds the delete of (`Resurrected`), an object dropped whole only once every chunk in it is dead (`Lost`), a mark kept while another object holds a chunk of its log below it (`Resurrected`), a restore taking the newest generation of each sequence (`Ambiguous`), one compactor of an object (`Resurrected`: two of one object); each object compacted by the node that put it (`owners`, the code's) holds too: pr with a move (1.0M states) and a crash (2.1M), nightly with a tear (10.2M) and a replace (12.6M); and the design before marks, each object compacted by the node that put it by what it knows of its logs (`per_owner`), fails once a log moves (`Ambiguous`; it holds without the move). Not modelled: takeover of a log between archivers within a list, per log as Archive.tla has it and unchanged; the compactor's own takeover (the first fresh node, as the control plane's state, under Archive.tla's Deadline) | `crates/models/src/archive_pack.rs`. Not built yet: no code to check against it |
| The packed archive's code (`ArchiveConfig::pack`): the pack's format, the writer of chunks and marks, a node's resume from the packs' indexes, a restore over packs and objects | proptest, model test, Kani, acceptance | `precog_node::archive`: a pack's index round-trips and refuses damage, a flipped byte, a cut, another version, another length (`props`); the judge of what is live (`Stored`: dead, taken, needed) agrees with `archive_pack`'s `dead`, `chosen` and `needed` sequence by sequence (`model_pack`); `parse_index` never panics and accepts only chunks in order within the pack (Kani, `precog-cluster` `archive::proofs`, an index of 54 bytes: one chunk of a log with empty names, or marks). Real nodes over a `file://` store (`model_archive`): one pack a pass for every log, a restore from packs alone; a delete and a trim as marks (a restore leaves the deleted log out and starts the trimmed one at its floor, also for a quiet log by the look at everything); a replaced batch restored as it is now; a torn and an unanswered pack counting for nothing; an archive from before packs gone on with them. `features/archive.feature`: a packed archive restored after a node killed, one from before packs gone on with them, a deleted stream left out | Not verified: compaction (not built: a deleted log's bytes stay in their pack, so the deletion bound, `Followed.tla`, is not kept with packs on); a node turned from packs back to objects that meets a replaced batch before its first look at everything puts the new bytes as generation 0 beside a pack's older ones |

Not verified: a Community build refuses a cluster's data directory only by its `control/` or
`placement.json`. A static-peers node that never ran `place` holds neither, so with its `peers`
removed it opens as a standalone node, serving the other nodes' replicas it holds as its own.
A marker the Enterprise build writes when it opens with peers would close it.

Run them:

```sh
cargo run --release --locked -p precog-models -- pr       # all 184 PR model configs
cargo run --release --locked -p precog-models -- nightly  # also the 17 nightly configs
cargo install --locked kani-verifier --version 0.68.0 && cargo kani setup
cargo kani -p precog-storage -Z stubbing
```

A config with `expect: Some("<Invariant>")` must fail on that invariant: it keeps the
counterexample of a bug a fix closed, so the model is shown to catch it (`precog-models` fails
if it stops failing).

## Formal coverage: what the checks reach, and the gate

A property or model test is a test in a module named `props` or `model` (or `props_*`,
`model_*`), covering both `proptest!` property tests and deterministic invariant/model tests
(for example in `crates/cluster/tests/cluster.rs`, `crates/gateway/tests/model.rs`, and
`clients/rust/tests/model.rs`). The `formal-coverage` job reads what only those ran under
`cargo llvm-cov` (each `test` shard runs them first and reports, then the rest) and fails if a line the pull request adds or changes in
`crates/{storage,wire,node,cluster,gateway,extents}/src` or `clients/{rust,codec}/src` is not run by one
(`scripts/formal-gate.py`; test code, lines llvm-cov does not instrument, the CLIs, and TCP
dialing are not gated). A top-level test or proof module exempts its own lines using Rustfmt's
indentation. Production lines after it still require coverage. A changed
file with lines to gate and no record in the lcov fails it
(no data, or paths that are not the repository's, passed every line before: the codebase audit of
2026-11-27, finding 7), unless it holds only declarations; `scripts/formal-gate.py test` checks
that, and the job runs it first. Kani and `precog-models` report no lines; the tests beside them
do.

Line coverage measures which instrumented lines the selected tests execute. Verification of
branches and invariants depends on their assertions, model bounds and the mutation gate.

```sh
cargo llvm-cov nextest --workspace --exclude precog-bench \
  -E 'test(/(^|::)(props|model)(_[a-z_]+)?::/)' --lcov --output-path formal.lcov
scripts/formal-gate.py formal.lcov origin/main
```

Lines of each module (test code left out) the property and model tests run, before this audit
and after it:

| Module | Before | After | Checks | Not reached, and why |
|---|---|---|---|---|
| `storage/src/record.rs` | 97% | 97% | Kani, `SegmentLog.tla`, crash props | error formatting |
| `storage/src/log.rs` | 58% | 88% | `SegmentLog.tla`, `SegmentRoll.tla`, Kani, crash props, `model` | roll failpoints and damaged-file paths (unit-tested), spare pacing |
| `mesh/src/proto.rs` | 90% | 98% | `proto::props` | |
| `mesh/src/wal.rs` | 0% | 95% | `wal::model` | the deferred flush's error log |
| `mesh/src/dedup.rs` | 0% | 82% | `dedup::model`, `Replication.tla` | `Streams` (per-stream maps, unit-tested) |
| `mesh/src/rpc.rs` | 0% | 76% | `rpc::props`, cluster model | timeouts and closed connections |
| `mesh/src/store.rs` | 27% | 46% | `store::model`, cluster model, `Replication.tla`, `Positions.tla`, `LiveFeed.tla` | retention, time seeks, live feeds (unit and integration tests) |
| `mesh/src/node.rs` | 5% | 53% | cluster model, `Replication.tla`, `Positions.tla`, `LiveFeed.tla` | subscriptions, metrics, retention, conflicts, restart |
| `mesh/src/client.rs` | 0% | 35% | cluster model | retries on unknown acks, subscriptions |
| `client/src/lib.rs` | 0% | 85% | cluster model, `Replication.tla` (`Client::end`) | time starts, compression off |
| `mesh/src/bin/`, `transport.rs` | 0% | | acceptance suite | process setup, DNS (not gated) |

The gate applies to new code; the "not reached" column is what the next model extensions
should take (node restarts in the cluster model need a `Node` that can stop).

## Format versions read

A node reads the formats of the oldest release `features/upgrade.feature` starts a cluster
from, `origin/main` (the previous release while nothing is tagged), and every one
since: on disk (its data directory) and on the wire (its peers, and this release's clients to
it). Older versions are refused, naming the format found and the ones read:

| Format | Read | Refused | Test |
|---|---|---|---|
| Stream summary, checkpoint | 4 to 8 | 2, 3 | `summary::props::summaries_of_version_4_still_read_and_older_or_another_is_refused`, `summary::props::a_value_that_does_not_read_is_refused_naming_its_format_or_damage` |
| Compacted-stream snapshot | `PCS2` | `PCS1` | `node::props_snapshot::a_format_1_snapshot_is_refused_naming_its_format` |
| Retention floors file | none | a rebuild of `streams.redb` beside `PCF1` | `node::props_restart::a_rebuild_beside_a_floors_file_is_refused_naming_it` |
| Repair inventory | binary, `INVENTORY_FORMAT` 1 | JSON answers; asks for format 0 | `proto::props::an_inventory_reads_back_in_binary_and_json_or_damage_is_refused`, `node::tests::props::an_inventory_is_answered_in_binary_and_an_ask_for_another_format_is_refused` |
| Usage ledger record | 2 | 1 (no `v`) | `usage::props::a_record_of_format_1_is_refused_naming_its_format` |

A node or a client refuses a node whose hello answer says a peer protocol below this one's
(3; none, before frames), naming it (`proto::props::a_hello_answer_says_its_peer_protocol_and_one_below_this_one_s_is_refused`,
`model_replicate_many::a_peer_whose_hello_says_an_older_protocol_is_refused_naming_it`,
`model_append_many::a_node_whose_hello_says_an_older_protocol_is_refused_naming_it`, the Go
SDK's `TestANodeWhoseHelloSaysAnOlderProtocolIsRefusedNamingIt`). Every other old version
still read is one `origin/main` writes (summaries 4 to 7 and the checkpoint's 4, in the
lowest format that holds them, so a rollback to the release before reads them), or one this
release still writes (a keyless batch `PCB1`, a summary or
control snapshot in the lowest format that holds it, a retired log of version 1).

## Protocol model checker

`precog-models` rejects a selection with no cases and rejects and declines to cache any case
that explores zero initial states. For weak fairness, the checker computes enabled actions from
each state's labelled, non-stuttering transitions before canonicalization. A test graph whose
sole fair-labelled action leaves the state unchanged must report a liveness violation. The PR
suite exercises the same checker on Replication's `Converge` and Replace's `Heals` at the
bounds below.

## Storage: `spec/storage`

### `SegmentLog.tla`: one active segment

**Models.** `Log::append` (one write per group; without write caching an fsync per group before
the ack, one group at a time; with write caching an ack once written, the deferred flush outside
the log's lock while appends go on (`Log::begin_flush`, `Flush::sync`, `Log::end_flush`), and an
inline sync once unsynced plus in-flight bytes reach twice `flush_bytes`), the kernel writing dirty pages back in any order, a
power loss that keeps each unsynced record whole, torn or not at all, media damage to a
persisted record, an fsync that fails (Linux may drop the pages it could not write and mark
them clean, so a later fsync succeeds without them; the log then refuses everything until a
restart, `Error::Fatal`), and the recovery scan of `scan()` step for step: the forward scan with its LSN
and group checks, the search past the stop for a later group (fail closed) or the torn group's
own records (truncate), and the zeroing of every leftover record before the log goes on. A
recycled file starts with records of an older generation in any slot.

**Abstracts away.** Record sizes and the 8-byte search stride (every record start is a slot;
slot i holds LSN i), the read window (it covers the segment), CRC-32C (it catches every torn
or damaged record; the Kani proofs cover the decoder itself), and other segments (the roll is
`SegmentRoll.tla`).

**Invariants.**
- `Prefix`: the log below its end is exactly what was last written there: no record of an older
  generation, no leftover of a dropped group, no hole (a record damaged in place is refused on
  read).
- `AckedSurvive`: without write caching and without media damage, every acknowledged record
  survives any sequence of power losses.
- `NoFalseAlarm`: recovery refuses to open only after real media damage.
- `FailClosed`: media damage is refused, or costs at most the newest acknowledged group (damage
  there followed only by writes the power loss discarded is indistinguishable from a torn tail;
  the replicas and repair restore it).

**Bounds.**

| Config | Segment | Group | Crashes | Other | Distinct states |
|---|---|---|---|---|---|
| `MC_sync` | 5 records | ≤ 2 | 2 | media faults, 1 failed fsync | 425,867 |
| `MC_caching` | 6 | ≤ 2 | 1 | flush at 2, bound 6 (`2 × flush + group`), 1 failed fsync | 1,199,742 |
| `Nightly_sync` | 6 | ≤ 3 | 2 | media faults, 1 failed fsync | 3,959,473 |
| `Nightly_caching` | 6 | ≤ 2 | 2 | flush at 2, bound 6, media faults (`Prefix`) | 33,850,249 |
| `MC_caching_onebound` (expect) | 6 | ≤ 2 | 1 | bound 4 (`flush + group`, before #16): `NoFalseAlarm` fails | |
| `MC_sync_retry` (expect) | 4 | ≤ 2 | 1 | a failed fsync retried instead of fatal: `AckedSurvive` fails | |

`MC_sync_retry` is the rule in AGENTS.md (never retry an fsync and then ack) as a model: the
retry succeeds without the pages the failure dropped and acknowledges them.

**Found.** Under write caching several groups are unsynced at once and the kernel writes them
back in any order, so a power loss can keep a later group and lose an earlier one. The scan
read that as damage followed by a later group and refused to open: a node of live-ingestion's
configuration would not restart after a power loss (`MC_caching_unfixed`). Fixed: at most
`Log::unsynced_bound` (twice `flush_bytes`, what an outstanding flush covers plus what landed
meanwhile, plus one group) can be unsynced, so with write caching a hole followed only by
records within that bound is the unsynced tail and is dropped as a whole (repair refills it from
the replicas); a hole followed by more than that is still damage and fails closed. Tests:
`a_power_loss_under_write_caching_drops_the_unsynced_tail_whatever_reached_disk` (failed first)
and `under_write_caching_damage_before_more_than_the_unsynced_bound_still_fails_closed`; the
bound to the byte: `under_write_caching_the_unsynced_bound_is_exact_to_the_last_record_written`.
In slots the worst case is one slot under the bound (the inline-sync check is strict); a bound
one slot shorter still holds, two shorter fails.

### `SegmentRoll.tla`: a segment roll and the restart after it

**Models.** `Log::roll`: rename the spare into place, fsync the directory, write and sync the
new header, write and sync the next manifest slot, switch appends to the new segment (the roll
returns). Then, on the log's sealer thread with appends going on (#60), `seal` writes the
sealed segment's index (tmp file, sync, rename, directory fsync) and publishes it to readers in
two steps (`Seg::disk` set, then `Seg::entries` emptied under their write lock). Alongside: a
reader of the sealed segment (`Seg::index`: its look at `disk`, then its read of the index or
the entries), an append into the new segment, retention dropping the sealed segment
(`drop_until`), a failed index fsync, the index file damaged, a power loss before any step, a
torn manifest slot write, and `Log::open` on what survives: the newest valid slot, every listed
segment present with a matching header, a successor the manifest missed adopted when its header
is durable, an index used only if it checks out (else the segment is scanned).

**Abstracts away.** Records (counts; `SegmentLog.tla` checks the scan), spare preallocation,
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
log's model test; in the store, `model_replay::absorb_leaves_a_segment_whose_index_is_being_written_in_ram`.

Not verified: a second roll while the first's index write is out (the model has one roll).
The code waits for it (`Log::join_sealer` at the start of `roll`), covered by
`model::appends_commit_while_the_sealed_segment_s_index_write_is_held`. Nor `close` and `Drop`
waiting for it (`model::a_drop_and_a_close_wait_for_the_index_write_that_is_out`).

**Spares reserved by `fallocate`** (`Config::fallocate_spares`, off by default since #414;
zero-filled where the filesystem has no `fallocate`, or when it is false). The models abstract spare
preallocation, and a spare's content is not what recovery relies on: an unwritten extent reads
as zeros, as a zero-filled spare does. Checked at the code: `props::crash_inside_the_last_write_
recovers_a_prefix` (`crates/storage/tests/log.rs`) runs with both fills, the active segment
being a spare; `props_spares::a_spare_s_blocks_are_reserved_by_fallocate_or_zeros` checks that
the blocks are taken (`st_blocks`) by `fallocate`, by the fallback on `EOPNOTSUPP` (a
failpoint) and by zeros (it fails on a fallocate without the fallback, and on a sparse
`set_len`). The space is reserved 4 MiB at a time at the zeros' pace
(`spares_are_filled_at_a_paced_rate_in_the_background`, both fills): reserved at once, a node
took two segments of disk at its open, and the cluster crate's three-node tests ran out of
disk. A full disk still fails the roll, not a group commit: `diskfull.feature` and
`single-node.feature`, with both fills; the shim (`lostwrites.c`) refuses `fallocate` on a full
disk (`rustix` goes through libc for it, `use-libc`). Not verified: a filesystem that accepts
`fallocate` and does not reserve the blocks (no such Linux filesystem is known; `st_blocks` is
what the test reads).

### Kani proofs in `crates/storage`

| Harness | Property | Bound |
|---|---|---|
| `record::proofs::decode_is_total_and_bounded` | `decode` never panics; an accepted record lies inside the buffer, key and payload exactly fill its length, its generation is the one asked for, `next` is 8-aligned | 72-byte buffers, every offset 0..=9, any bytes and checksum |
| `record::proofs::padded_record_roundtrips` | `decode(encode(x)) = x` field for field, `Invalid` under any other generation | 2-byte key, 3-byte payload, any field values |
| `log::proofs::manifest_decode_never_panics` | a manifest slot of any bytes decodes or is refused | 0..=101 bytes |
| `log::proofs::index_decode_never_panics` | an index file of any bytes decodes or is refused; an accepted one has the entries it declares | 0..=116 bytes: one entry with an 8-byte key, or two with empty keys |

CRC-32C is stubbed (unconstrained, or constant for the round trip), so the proofs also cover a
torn or foreign write whose checksum happens to match.

**Found.** `Manifest::decode` indexed its body before checking its length: a slot whose body
is shorter than its fixed fields under a matching checksum panicked the open instead of falling
back to the other slot (`manifest_decode_never_panics`; test
`a_manifest_body_too_short_for_its_fields_is_refused_not_a_panic`).

## Dormant streams: `spec/store/Dormant.tla`

**Models.** A stream leaving RAM and coming back from its summary (`Inner::evict`,
`Inner::wake`); a checkpoint collected under the store's lock (`Store::begin_checkpoint`:
the changed streams' summaries, `cold_end`, `contiguous`, the LSNs in RAM, the forgotten ones)
and written later without it (`end_checkpoint`), or failing; records appended and marked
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

## Retired writer logs: `spec/store/Retire.tla`

**Models.** One stream in RAM (a stream leaving RAM whole is `Dormant.tla`'s) and its writer
logs (precog#55). A log's frontier is its contiguous end. A checkpoint is collected under the
store's lock (`Store::begin_checkpoint`): the summary less the logs that hold nothing (no batch
in RAM, no range in a sealed segment, nothing packed), and a record for each of those; it is
written later without the lock (`end_checkpoint`, one `Db::commit`), or fails; then each such
log leaves RAM (`Inner::retire`). Anything that names a log looks it up first, and a retired one
comes back from its record (`Inner::restore`, through `wake_log`). Appends, retention taking a
log's batches, the stream given up (`Inner::release`), a power loss and the restart
(`Store::replay`: the summary, the log past the checkpoint replayed).

**Abstracts away.** Batches' contents and sizes, segments, other streams, eviction of the
stream (`Dormant.tla`), the identity rule (a writer goes on at its end).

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

A peer's repair reads a dormant stream without waking it (#301): its inventory (frontiers),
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
call held all of them in RAM until the pass ended (#301: 200,000 on a peer under a full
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

## Deleting a stream: `spec/mesh/Delete.tla`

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
of any model. Convergence of what nodes hold is repair's (`Replication.tla`).

Not in the model:
- the floor's value (`delete_floor`, a property test);
- the record's own replication (it is a batch: `Replication.tla`), and its retention: here a
  floor reaches a peer at any later time, while a node away for longer than the log keeps the
  record never gets it (docs/ARCHITECTURE.md, "Deleting a stream", Limits);
- a record stored and not applied (`Store::reapply_floors`: a unit test in
  `store::model_delete`), and what the node keeps outside its log (compacted values, dedup ids:
  `node::props_delete`).

## A stream's nodes: `spec/mesh/Placement.tla`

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

The list of nodes changes (`MaxVersion` > 0): a placement has a version (`P0`, `P1`, `P2`), an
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
| `Nightly_move` | 5 nodes, {a, b, c} becomes {c, d, e}, 2 batches; the nodes in the same placements ({a, b}, {d, e}) taken as alike (`SYMMETRY Alike`) | `AckedDurable`, `Settled`: 108,925,216 distinct states, 92 min on celesto-memory (the nightly job's tla shard 2: 2 h) |
| `MC_move_novouch` | a node gives the stream up as soon as it is not its own | expects `AckedDurable` to fail: the two leaving nodes held the only copies |
| `MC_move_notown` | a node vouches for a stream that is not its own by its own version | expects it to fail: {a, b} leave under version 1 on the word of {c, d}, which are on version 2 and leave on the word of {a, b} |
| `MC_move_norecompare` | a node gives up whatever it holds once it has its vouches | expects it to fail: a batch whose write was in flight when the node left the stream, durable and confirmed after the vouches |
| `MC_move_noquiesce` | a node gives the stream up with a write of it in flight | expects it to fail: the write completes into a stream that is gone, and is confirmed |

What the model settled before any code: a vouch needs no version in it. The first rule tried
was "only a node on the leaving node's version vouches"; the rule the code has is weaker and
enough: only a node that holds the stream by its own version does, whatever that version is
(`MC_move_back` holds with it, `MC_move_notown` is what it prevents). And the two checks at
the release are separate: one for what was taken since the vouches, one for what is still
being written.

The end of a stream through nodes that pass a question on (`spec/mesh/End.tla`, which extends
the model with a client that was given some of the addresses): a node that is not one of the
stream's answers with the end of one that is, so two addresses' answers can be one node's.

| Config | Bounds | Checks |
|---|---|---|
| `MC_end_its_nodes` | 5 nodes, 3 placed, copies 2, a client given one of them and the other two nodes; it asks where the stream is (`MeshClient::nodes_of`) | `EndCoversAcked`: the ends of two of the stream's nodes hold every acknowledged batch |
| `MC_end_passed_on` | the client merges the ends of two of the addresses it was given | expects it to fail: both pass the question to the node of the stream that lacks a batch acknowledged on the other two. Found by reading `Client::end`, then by `props_nodes` in `crates/client/tests/sdk.rs`; the config keeps it |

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
- what a hand-off sends (the model's vouch is "holds everything the node holds"; the code
  asks by batch identity and hands over what is lacking: `props_move`);
- a delete or retention during a move (the store's `release` refuses a stream that changed:
  `store::model_release`), and what a node keeps outside its log (dedup ids are forgotten,
  a compacted stream's snapshot values are not moved: docs/ARCHITECTURE.md, Limits).

## A node replaced with no operator: `spec/mesh/Replace.tla`

`Node::replace`, `replacement`, `Command::Replace` (`State::apply`), `Node::adopt_list`,
`Node::hand_off`. Modelled before the code (AGENTS.md, rule 5). One stream on the `Copies`
lowest-numbered nodes of a list; an append acknowledged at `Ack` of them; repair and hand-off
as `Placement.tla` has them (a node takes a batch from any node that is up if the stream is
its own by its list; it gives the stream up once the stream's nodes by its list, each by its
own, hold what it holds). A node decides in two steps, as the code does: it looks (from what
it last heard of the others) and later commits through the control plane's log. Any node may
decide, which is more than Raft allows: the log, not leadership, orders two decisions. The
faults: a node dies with its disk, goes down and comes back with it, or is cut off from the
deciders while up; one at a time, a death or a stop only while the cluster is `Calm` (every
node of the newest list up and settled under it, every acknowledged batch on each of the
stream's nodes, no cut, no decision in flight).

| Config | Bounds | Checks |
|---|---|---|
| `MC_replace` | 4 nodes, copies 3, acks at 2, 1 batch, a death, a stop and a cut-off | `AckedKept` (an acknowledged batch is on a disk that is not lost), `FloorKept` (no list of fewer than `Copies`), `OneAtATime` (no node of a list sees two leave at once), `NoReAdd`, `VersionUp`: 1,161,297 distinct states, 55 s |
| `MC_replace_twice` | 5 nodes, two deaths in turn, a cut-off | the same: 4,081,407 distinct states, 242 s |
| `MC_replace_heals` | 4 nodes, a death, under weak fairness of the deciders, the pull, repair and hand-off | `Heals` (`<>[]Calm`: the stream back on three nodes that hold every acknowledged batch, with no operator; the exit criterion of M4): 6,684 distinct states, 5 s |
| `Nightly_replace` | `MC_replace` with 2 batches | the same invariants (the nightly job's; not run to the end here: past 12 minutes on the shared 4-core machine) |
| `Nightly_replace_heals` | 5 nodes, a stop past the grace then a death | `Heals` (the nightly job's; not run here) |
| `MC_replace_nofloor` | Floor off, 3 nodes | expects `FloorKept` to fail: the dead node of three is taken out |
| `MC_replace_nofloor_lost` | Floor off, 3 nodes, three deaths | expects `AckedKept` to fail: each death is healed down to one node, which dies with the only copy |
| `MC_replace_noone` | One off, 5 nodes | expects `OneAtATime` to fail: a dead node and one cut off leave together |
| `MC_replace_nosettle` | Settle off, 5 nodes | expects `OneAtATime` to fail: a second node is taken out before a node that missed the first list learns it, and it sees two leave |
| `MC_replace_nocommit` | Commit off (a decision is published whatever was committed) | expects `VersionUp` to fail: two deciders each give a list of one version without another node, and a node goes from one to the other |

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
- **A cut-off past the grace is a fault.** With a death after it, a cluster of four ends at
  three nodes with one dead, which Floor rightly does not cut (`MC_replace_heals` found it with
  a cut-off allowed); ARCHITECTURE's Limits say so.

At the code: `node::model_replace` runs `replacement` and `control::State` on a simulated
cluster of 4 to 6 nodes that stop, start, pass their lists in repair and settle in any order,
any node deciding as if it led and its command applied to one log; after every step each change
of a list keeps `VersionUp`, `NoReAdd`, `OneAtATime` and `FloorKept`, `replacement` agrees with
Replace.tla's Look written as the spec has it, a node taken out had not answered for the grace,
and a command is refused exactly when Commit says. `control::model` checks `Replace` against a
reference of the commands applied, through snapshots. `props_control` in `tests/cluster.rs`
runs `Node::replace` itself: four nodes in process, one switched off, the leader's list of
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
- an operator's `place` racing a `Command::Replace`: the operator's list is not in the log,
  so the two can be different lists of one version, settled by rank (the model's lists are
  the deciders' only). ARCHITECTURE's Limits tell an operator not to run `place` while
  `replace_after_ms` is set;
- Raft itself (`consensus` and its own tests), and several streams (each stream is placed
  alone; the rules are about the list).

## The cleaner's copy and a batch forgotten meanwhile: `spec/store/Cleaner.tla`

`Node::copy_forward` checks a batch is retained (`Store::retains`), awaits its copy's write, then
tells the store (`Store::moved`). One batch, its old record and its copy; another task may forget
the batch at any step.

| Config | Checks |
|---|---|
| `MC_cleaner` | `TaskLives` (the retention task does not die), `ServedOnce`, `ForgottenIsNotServed`, `NothingHeldUp` (the store knows what is at the copy's LSN, so `contiguous` passes it) |
| `MC_cleaner_strict` | expects `TaskLives` to fail: `moved` requiring the batch to be retained still, as it did while only the retention task forgot batches |

At the code: `store::tests::a_batch_forgotten_while_its_copy_was_being_written_is_never_served_and_holds_nothing_up`.
Not in the model: a crash between the copy and `moved` (the failpoint tests of `node::props_cleaner`).

## A writer log's floor across a node-cap drop: `spec/store/LogFloor.tla`

A log keeps the ranges of sequences it forgot (`Log::gone`, in its stream's summary from
version 6): `Store::reserve` refuses a batch in one that the log does not hold (a retry, a
peer's copy, a repair; one it holds is a duplicate), a cursor passes over them and stops at a
sequence the log never had (as at any hole), and the log's contiguous end, which repair asks
from, runs over them and not over such a hole. Below the lowest batch the log holds it forgot
all below its floor (`Inner::trim_log`, `Retire`): a gap there it never held, no peer is bound
to hold any longer than this node held what lies around it, and a cursor stopped at it would
stop for good. Ranges that touch are joined, and once all from 0 went they are kept as none
(the floor alone), so a log keeps them only for gaps above a batch it still holds. Its floor (`Log::trimmed`) is the end of the highest batch it forgot: what an
extents arena goes by (`Store::trimmed`, `Node::orphan`: an arena with a batch forgotten inside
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
same, as the disk would fill (`precog_retention_vacate_errors_total`). A damaged index or run
goes with its segment, as before copying.

The model: one log of four batches, any of them in the dropped segment, some never reached the
node; a stream with a retention of its own now or not, which may have forgotten some of the
segment's batches before (oldest first) and may hold copies an earlier pass made and never
vacated; the pass's copy, vacate and drop, an eviction at any step, the wake, and a batch
handed to the node again, refused by the ranges the log dropped or by one floor.

| Config | Checks |
|---|---|
| `MC_logfloor` | `NeverTakenAgain` (a batch the node forgot is never stored again), `FloorIsWhatWent` (the floor is no higher than the end of the highest batch the node forgot), `NeverHeldNotGone` (above the lowest batch the log holds, a sequence that never reached the node is not refused, unless it lies between two batches the drop forgot together) and `CursorNotStuck` (below every batch it holds, a sequence below something it forgot is refused: a cursor passes over it) |
| `MC_logfloor_held_apart` (expect) | `CursorNotStuck` fails with a gap never held kept apart for good (#117 at fb1b8b1): a node that missed batches every peer forgot since, then forgot what it held around them, stopped every cursor of the log at the gap. `store::tests::a_hole_with_nothing_held_below_it_goes_with_what_the_log_forgot` failed first, and `::the_ranges_of_a_log_with_holes_stay_bounded` (200 ranges for 200 holes) |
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
held, and an extents arena with a batch gone count as whole, and was dropped.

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

## What a node at its cap writes again: `spec/store/CopyBound.tla`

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
| `MC_copybound_emptiest` | the root fix of issue #83, modelled before it is built (`Rule = "emptiest"`): copies go to segments of their own and a pass drops the freest segment (the most room the stream does not hold; the oldest of those), not the oldest. A stream retaining 7 of a cap of 8, 14 segments taken in: `WithinCap`, `CopiesOnce` (copied is at most taken, with no cap's worth on top) and `KeepsAll` (nothing is cut), with no credit |
| `MC_copybound_oldest` | expects `CopiesOnce` to fail: the same bounds with the oldest segment dropped and everything retained copied, as `main` did without `copy_ratio` before it meant 1 when unset |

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
- **The root fix's other half.** `"emptiest"` drops a segment from the middle of the log. The
  model counts room and copies only; it says nothing of what that does to the storage log
  (its manifest and first LSN), to a writer log's floor (`LogFloor.tla` raises it as the old
  end goes), to repair (which takes a peer's LSNs from its first on) or to a restart. Each of
  those needs its own model before the code is built.
- Bytes (events are one size), a ratio other than 1, several streams with retentions of their
  own, the node's age limit, extents arenas (the cut of an extents stream goes by age to
  where an arena starts, as `trim_arenas` does, and keeps that arena whole:
  `node::props_classes::the_bound_cuts_an_extents_class_only_where_an_arena_starts`, which
  fails with the byte cut of other streams, its log then starting inside an arena).

## Retention's holds of the store's lock (#60)

Every append takes the store's lock, so a pass must not hold it for a segment's worth of work.
Two things changed for that, and neither is a new protocol: each step is still one hold of the
lock, so what there is to check is the state a step leaves, not an interleaving of half-steps.

- **`Store::absorb` moves a sealed segment's batches out of RAM a slice at a time**, in LSN
  order, the lock given up between slices: `cold_end` then stands inside the segment, its
  batches below it read from the segment's index (`Inner::kept` passes over the index's
  entries at or past it), the rest from RAM. `Dormant.tla`'s `Absorb` already moves `absorbed`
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
- **A control-plane snapshot is committed on a blocking thread** (`Machine::keep`, #299), out of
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

Not verified: how long an append waits. That is a measurement (`results/copy-forward.md`,
`crates/mesh/tests/copy_forward.rs`) and the `@copy-forward` scenario's bound.

## Copies below target: `spec/mesh/UnderReplicated.tla`

`precog_under_replicated_batches` (`Node::track`, `confirmed`, `confirm`, `forget_gone`): the
batches a node accepted that a peer it sent them to has not confirmed. A peer confirms by its
reply, or by holding the batch when the node's repair pass reads the peer's log, which it does
from a cursor: each record once. One peer (each peer's bit is cleared on its own, the same way);
a replicate or its reply may be lost; the peer repairs what it lacks.

| Config | Bounds | Checks |
|---|---|---|
| `MC_under` | 3 batches | `NoStuck` (a counted batch the peer holds is one repair has yet to read: the count falls), `CountsMissing` (a batch whose attempts are over and that the peer lacks is counted) |
| `Nightly_under` | 4 batches | the same |
| `MC_under_late` | 2 batches, tracked once the attempts end without a reply | expects `NoStuck` to fail: the peer stores a batch, its reply is lost, repair reads the copy before the attempts end, and the batch stays counted for good. The first version of the gauge did this; found in review, the model keeps it |

At the code: `model_metrics` in `crates/mesh/tests/cluster.rs` (a peer down, its repair, the
origin's pass; a retry that reaches every peer; batches a delete took). Not in the model: a
retry (it only clears what is tracked) and retention (`forget_gone`, tested at the code). No
test reproduces the lost reply at the code: it needs a reply lost after the peer stored the
batch and a repair pass between the two, which no in-process fault injects deterministically.

## Repair by following a peer's log: `spec/mesh/Inventory.tla`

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

Issue #134 (the nightly's `props_move`): a node left out of a list followed a peer on past a
batch of a stream it did not hold; the next list left the peer out, and put the node back at the
start of the logs of its own peers only; the list after it had both and gained nothing over the
one before, so the node kept the peer's old cursor and never fetched the batch: the stream
settled on two of its three nodes (`MC_inventory_lists_listed`). Fixed: such a list, and a
restart before the node has followed and handed off under its list, put it back at the start of
every peer's log (`Store::forget_peers`). Test: `props_move::nightly_2026_11_26_minimal_input`.

## Replication and dedup: `spec/mesh/Replication.tla`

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
  (`yield_to_majority`, #19, not modelled), but an ack already given stands.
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
| `MC_append` | 1 power loss, 1 lost disk | `AckedSurvive`, `AckedInCopiesDomains`, `NoConflictingAcks`, `EndCoversAcked`, `IndexCoversHeld` | 1,171,030 |
| `MC_dedup` | 2 power losses | `AckedSurvive`, `DedupLosesNothing`, `IndexCoversHeld` | 455,955 |
| `MC_one_index` | none, one entry node | `OneCopyPerKey`, `DedupLosesNothing` | 487,933 |
| `MC_conflict` | 1 power loss, 1 lost disk; two variants of one identity | `AckedSurvive`, `NoConflictingAcks` | 91,985 |
| `MC_converge` | write caching, 1 power loss | `Converge` | 5,295 |
| `MC_one_copy` | one node, `copies = 1` (the Community default), 2 power losses, no lost disk | `AckedSurvive`, `AckedInCopiesDomains`, `NoConflictingAcks`, `EndCoversAcked`, `IndexCoversHeld` | 2,713 |
| `MC_one_copy_write_caching` (expect) | one node, `copies = 1`, write caching, 1 power loss, no lost disk (`max_losses: 0`) | `AckedSurvive` fails: why a Community node refuses `flush_delay_ms > 0` | |
| `MC_one_copy_write_caching_off` | the same bound without write caching | `AckedSurvive` | 18 |
| `MC_end4_fixed` | none, four nodes, 3 ends | `EndCoversAcked`, `AckedInCopiesDomains` | 880 |
| `MC_end4` (expect) | none, four nodes, 2 ends | `EndCoversAcked` fails | |
| `MC_dedup_caching` (expect) | write caching, 1 power loss | `DedupLosesNothing` fails: open finding below | |
| `MC_repair_unfixed` (expect) | 1 power loss; repair not recording keys | `IndexCoversHeld` fails |
| `MC_dedup_refused` (expect) | 2 power losses; a replica records the keys of a batch it refuses | `DedupLosesNothing` fails | |

**Found and fixed.** `Client::end` merged the ends of `min(n, 2)` nodes. An acked batch is on
`copies` nodes, so only `n - copies + 1` ends are sure to include one: on four nodes with 2
copies two ends can both miss an acked batch, and a reader starting at the end reads acked
events as new (`MC_end4`). Now `n - copies + 1`. Test:
`the_end_of_a_stream_on_four_nodes_merges_enough_ends_to_meet_every_acked_copy` (failed first:
`end` was empty).

**Found, open: dedup can lose an acknowledged event.** Batch `a` keeps event key `k`; batch `b`
(the other producer replica) arrives at the same node, its `k` is dropped as a duplicate, and
`b` is acknowledged once it is durable on 2 domains. Nothing waits for `a` to be: if `a` is
still only on the accepting node and that node loses `a` (a power loss before the deferred
fsync under write caching, live-ingestion's setting; or a lost disk), `k` is gone although `b`
was acknowledged (`MC_dedup_caching`: 8 steps; with a lost disk, `MC_append` with
`DedupLosesNothing` added). Without write caching and without a lost disk it holds
(`MC_dedup`). If `a`'s producer keeps retrying `a`, the retry restores `k`; if it crashed too,
`k` is lost. Fixing it is a design choice, left to the owner:
1. hold `b`'s ack until every batch that claimed one of its dropped keys is acknowledged (or
   durable on `copies` domains): no extra copies, a little ack latency for the second replica,
   and the accepting node has to drive a claimer it could not replicate (today only repair
   does);
2. drop a duplicate only once its claimer is acknowledged: no latency, but replicas sending
   within an ack round trip of each other (the common case) keep both copies;
3. accept it and document it next to the failover limit (§7.4 of `docs/PLAN.md`).

**Found and fixed.** A replica recorded the origin's kept keys before it stored the batch, and
kept them when it then refused it (a conflict, a batch below its floor, a batch no segment of
it held), so a later batch's events with those keys were dropped there as duplicates of events
it never stored, and that batch was acknowledged (SESSION-LOG §8: the client's retry of the
refused batch). `Refuse(m)` is that step; `MC_dedup_refused` (`RecordRefused = TRUE`) keeps
the counterexample (`DedupLosesNothing`), and every other config runs with the fix. Test:
`node::props::a_refused_replica_drops_no_later_event_as_its_duplicate` (failed first: the
later event was dropped). ponytail: the replica now records the keys just after its copy is
durable, so a producer replica's batch arriving there in between keeps a key twice (a
duplicate, never a loss); the model's replica step is atomic and does not see that window.
A peer's connection that drops does not widen it: each request is served in a task of its
own (`Node::serve_frames`), which outlives its connection, and `replicate` awaits nothing
between its copy and the record (read in the code, stage 14's review; no test).

**Found and fixed.** Repair stored a batch without recording its dedup keys (replication and
a restart's rebuild both record them), so a node that got a batch only by repair (it was down,
or lost its disk) accepted a later duplicate of its events: a producer replica's copy, or a
resend, landing on it once it was back as the stream's preferred node. Found by the cluster
model (`crates/client/tests/model.rs`: node 1 down, `e13` sent, node 1 joins and repairs, `e13`
sent again, read twice); `MC_repair_unfixed` keeps it. Test:
`a_node_that_got_a_batch_by_repair_drops_a_later_duplicate_of_its_events` (failed first: both
copies stored).

Also visible, not a bug: after a lost disk `Client::end` can be short until repair (a reader at
the end re-reads a little).

### Wire codecs: property tests in `crates/mesh`

`proto::props` (2,000 cases each, in the `test` job): batches of every format (PCB1, PCB2,
PCZ2) parse back to what was encoded, events, sequence numbers and times included; a valid
batch with up to three bytes changed or cut short, its CRC recomputed so it reaches the
structural checks, never panics `parse`, and a batch `parse` accepts is walked by every accessor
(`keys`, `try_events`, `keyed`, `without`, each `expect`ing what `parse` validated) without a
panic; arbitrary bytes under a matching CRC behind each magic never panic; acks, append and
replicate bodies and log keys round-trip and any bytes decode or are refused.
Repair's inventory answer (`Inventory::encode`/`decode`, format PCI1, asked for by
`Control::Inventory`'s `format`): it reads back in binary, one in JSON (of a node before it) is
refused, it is refused cut short, with bytes after it or of another version (by its version
byte), a damaged byte is refused or read as exactly the bytes it now is, and any bytes after
its magic, or none, never panic (`an_inventory_reads_back_in_binary_and_json_or_damage_is_refused`).
That a node answers in binary and refuses an ask for another format is
`node::tests::props::an_inventory_is_answered_in_binary_and_an_ask_for_another_format_is_refused`,
and nodes of both releases repairing each other is `features/upgrade.feature`. Not verified: a
Kani proof of `Inventory::decode` (not attempted: it builds `String`s and a `Vec`, returns
anyhow errors and falls back to serde_json, what keeps Kani from finishing the other codecs
here). The encoding is no step of `Inventory.tla`: it adds no message, retry or state.
`node::props`: compacted-stream snapshots round-trip and damaged ones (CRC recomputed) are
refused. No bug found.

### The store against a reference model: `store::model`

A state-machine property test of `Store` (64 runs of up to 30 operations, in the `test` job):
reserves of random ranges (exact retries, partial overlaps, conflicting contents), durable marks
in any order and failed writes, checked after every step against a reference of the per-node
rules `Replication.tla` assumes (an exact retry is a duplicate, any other overlap a conflict, a
failed write frees its range, only durable batches are served) and of frontier arithmetic (the
durable prefix from 0, and one past the highest durable sequence). No discrepancy found.

### The segment log against a list of records: `model` in `crates/storage/tests/log.rs`

Appends of 1 to 3 records with keys from a set of three (16 KiB segments, so rolls and sealed
index files come quickly), flushes, retention by size and by age, dropping the tail cache,
deleting a sealed segment's index file and reopening, and clean reopens, with and without write
caching; after every step `read`, `entries`, `sealed` and `by_key` agree with the model:
records below the floor are gone, the sealed segments tile the log from it, each one's by-key
lookup holds exactly its records of the key by `first_seq` (the order of `IDX_VERSION` 2),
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
run out (`precog_commit_delay_waits_total`, `_waits_out_total`), not by elapsed time, so a loaded machine changes nothing (#375's tests
measured time and failed on a loaded runner): a writer alone and a group under
`commit_siblings` begin none (the second found by cargo-mutants); under a queue the wait lets a
later append join the group, two groups without it; it ends once as many batches as the group
before held have come (failed first on a fixed wait, which at 4 writers cut the agent
benchmark's appends/s from 4.4k to 2.5k); and it runs out at the fsync before's time, not
`commit_delay_us` (an uncapped wait cut appends/s on tmpfs from 15.5-18.2k to 14.4-14.9k). `WalGate.tla`
needs no change: the wait only delays the thread's intake,
which the model already takes in any order and at any time. Not run under shuttle (`model_shuttle`, the
delay off): shuttle's `recv_timeout` never times out, so the wait would be a deadlock there
that it is not on the real channel; with no wait to make the thread does not call it.

### The write-caching gate: `spec/wal/WalGate.tla`

**Models.** Workers submitting their own batches one after another under write caching: the
gate's mutex, then the log's; a batch that fits is written by the worker, one that rolls raises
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
| `MC_gate_clear_early` (expect) | the gate lifted with batches still queued | `InOrder` fails |
| `MC_gate_clear_held` (expect) | the gate lifted with the channel empty and a batch held for its tenant's turn | `InOrder` fails |
| `MC_gate_any_held` (expect) | a turn takes any held batch, not the head of its tenant's queue | `InOrder` fails |

**Found.** Before the gate (#16 to #24) a worker rolled the segment on itself under the log's
lock, and every worker that submitted meanwhile waited for the roll's syncs (and a zero-fill
with no spare), as it did for retention on the WAL thread (`MC_gate_ungated`). Test:
`wal::tests::under_write_caching_a_submit_never_waits_for_a_roll` (failed first: the submit
waited 129 ms of a 129 ms roll).

**A step does not stop the intake (`JobHeld`).** The thread stopped reading the channel once it
had a retention job, until the batches queued before it were logged: a tenant's batch that came
just after waited for another tenant's whole backlog, a group commit each, whatever the turns
(the fairness scenario on a loaded disk). It reads on: what came after the job takes its turns,
and the job runs once those before it are logged; a second job waits in the channel for the
first. The model takes a job with batches held too; its invariants hold.
`wal::model::a_tenant_s_batch_is_not_logged_behind_another_tenant_s_backlog_and_a_step` failed
first (logged after 586 batches of the neighbour's, against a quantum of 195).

**Early seals (service plan, stage 10).** `Wal::seal` is one more retention job in the model's sense (`Job`, `JobLog`, `JobDone`: the gate is raised, the log is taken, a slow step runs): the model needed no change, and `MC_gate` covers it as it covers a copy or a drop.

**Byte-fair turns (service plan, X5).** The model was extended before the writer was: with the
queues per tenant, the gate's rule "nothing queued behind it" has to count what the thread
holds as well as the channel (`MC_gate_clear_held`), which the writer keeps by lifting the gate
only when its queues are empty. `wal::model_fair` checks `Fair` itself (every item out once, a
tenant's in its order, groups that fit and are full, two tenants with a backlog within a
quantum and a batch of each other), and
`wal::model::a_tenant_s_batch_is_not_logged_behind_another_tenant_s_backlog` the writer (failed
first on the writer that filled its groups in arrival order: the batch was logged after the
neighbour's whole backlog).

### The real threads under shuttle: `wal::model_shuttle`, `log::model_shuttle`

**Checks the code, not a model of it.** Under `--cfg shuttle` (ci.yml's `shuttle` job; the
nightly's) the WAL's mutexes, channel and thread, and the storage log's `RwLock`s and LSN bounds,
are shuttle's (one `use` each, `crates/node/src/wal.rs` and `crates/storage/src/log.rs`); the
tests run the real `Wal` and `Log` in a temporary directory under shuttle's random and PCT
(depth 3) schedulers. `wal::model_shuttle`: three writers, each its own tenant, pipelining four
batches of 100 to 1,700 bytes into 4 KiB of segment room (rolls every few batches), a caller
sealing and syncing (retention jobs, which raise the gate), and a reader; with write caching
and without. Its invariants are `WalGate`'s on the code: `InOrder` (a writer's LSNs in its submit
order), `Complete` (every batch acknowledged once, at its own LSN, and read back with its
bytes), and a reader finds every record below the end it saw. `log::model_shuttle`: an
appender's two groups against a reader (`read`, `read_payload_many`) and a `clear_cache`, the
cache holding every record, one, or cleared under the read: a record below the end a reader
saw is read back, the same.

| Bound | Result |
|---|---|
| 1,000 schedules a scheduler and test (PR), 20,000 (nightly) | all hold |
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
(the segment log's model test and `SegmentRoll.tla` cover the roll). Storage's locks under the
WAL harness are std's (the `cfg` is the crate's own tests'): the WAL test explores the hand-off,
the storage test the reads. In the WAL test the threads the log starts are real OS threads
outside shuttle, the preallocator (`Log::open`) and the index write each roll hands off
(`Log::roll`, `precog-seal`): their interleavings with the WAL's are not explored, and a failing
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
the batch), not against `Wal::fits`. `features/oversize.feature` is the same on three real
nodes; on the release before it showed an acknowledged event that no node held (SESSION-LOG §8).

`a_retry_of_a_batch_stored_under_larger_segments_is_a_duplicate` (one case, not a property:
64 KiB segments, a 40 KiB batch from a client and one from a peer, the node reopened with
16 KiB segments): the size is checked only of a batch the node does not hold
(`Node::too_large`), so a byte-identical retry is a duplicate whatever `segment_size` is
now. It was `Rejected` before (the test failed first), which tells a client whose first answer
was lost that nothing is stored. `features/oversize.feature` has the scenario on three nodes
restarted with smaller segments (it failed first too).

### The dedup window: `dedup::model`

Checks, records (what a replica or repair keeps) and clock ticks against a map of each id's
last-kept second. Without the cap dedup is exact (a duplicate iff kept within the window,
inclusive); at any cap it never claims a duplicate for an id not kept within the window, and
catches every id kept within `effective_window_s`.

**Found and fixed.** Past `max_entries`, `record` dropped the oldest quarter of the recorded ids
without shortening the window, so `effective_window_s` (`precog_dedup_window_seconds`) kept
reporting ids as remembered that were gone, and could drop ids of the current second (the
check path keeps a second's ids: the cap is soft within a second). It now raises the window's
floor past what it drops, and never drops the current second. Test:
`at_the_cap_dedup_is_sound_and_keeps_its_effective_window` (failed first: an id recorded at 100
missed at 100 within a reported 0 s window).

### The whole path: `crates/client/tests/model.rs`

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
`crates/client/tests/sdk.rs`) and `TestAPollIsEmptyOnlyWhenCaughtUpEvenPastABatchDedupEmptied`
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
| Two periods that meet count every record of a ledger once between them, in any order of reading; the newest sample of what is stored is the period's, and of two at one instant the one more nodes answered (the whole usage compared under a reordering; failed first on the audit of 2026-11-27's two samples of one millisecond); a record of format 1 counts its bytes as its wire bytes | `usage::props` in `crates/gateway` (up to 40 records, any cut, samples of 1 to 3 nodes of 3, records of both formats) | 256 cases |
| The same session appended whole, or as the client's encoded events, is the same logical bytes in its tenant's usage, and its own wire bytes (failed first: the encoded one was counted as its requests' bodies) | `model` in `crates/gateway/tests/model.rs` (ten turns of a growing context) | one run |
| A tenant's usage is what the door acknowledged and sent: once for a tenant of two tokens, not another tenant's, kept through a gateway's restart, split by period; no request reaches a ledger. An interval whose record was refused is lost and the next is recorded | `http::model` in `crates/gateway` (one node; the meter stepped by hand) | one run each |
| A token lists a prefix exactly when it reads every name under it | `node::props_tokens` (the request is in the table of every request's need) | as that test |
| On five nodes: every node gives the whole list, with two down; three down is an error; a deleted stream and one past its age limit are not named | `props_list` in `tests/cluster.rs` | one run each |

The ledger has no TLA+ model either: its one protocol step is an append under the batch identity rule, which `spec/mesh` covers (`MC_dedup`); the rule added here is the absence of a step (a failed record is never re-sent as another), which the door's model test checks.

No TLA+ model, and why: a list is a read of each node's own state, merged by a pure function
of the answers. It promises no snapshot (a stream created or deleted while a caller pages
may or may not be named), so there is no invariant over interleavings of lists with writes
beyond "a stream that holds something throughout is named", which each node's answer gives
by itself: the streams in RAM are looked at before the summaries, a stream leaves RAM only
after its summary is written, and one that wakes keeps its summary (`model_list`'s evictions
between every step).

## Context extents: `spec/client/Extents.tla` and the codec's tests

Opt-in in the SDK (`Producer::set_extents`, `Consumer::set_extents`; docs/ARCHITECTURE.md,
"Context extents"): an event is stored as a recipe over its writer log's arena and the bytes it
adds. The broker is unchanged.

### The producer after a failed append: `Extents.tla`

**Models.** One writer log. The producer encodes each event against its arena (`Send`: the
event's arena starts at `base[i]`, a new one every `ResetEvery` events), keeps `InFlight`
batches waiting for their acks, and each batch is stored, acknowledged, or fails as the
producer is told (`Fail`: the batch may still be stored later, by repair, or never). `Report`
is `flush` or `sync` returning the error: everything sent since the last `sync` that returned
Ok is then unknown to the caller. `SyncOk` is a `sync` that returns Ok. A reader rebuilds
event `i` from the events `base[i] .. i`, and the broker serves nothing of a writer log past a
missing batch (`Store::read_cursor`).

**Properties.** `AckedIsReadable`: every event a `sync` that returned Ok covers can be
rebuilt. `ArenaIsBounded`: an event's arena starts fewer than `ResetEvery` events back (how
far a reader that starts in the middle goes back, and what a trim can orphan).

**Configs** (5 events, a reset every 2, 2 in flight):

| Config | The producer after a failure | Result |
|---|---|---|
| `MC_extents` | stops: sends nothing more, the caller opens a new producer (the design, `Producer::failed`) | holds, 16,407 states |
| `MC_extents_continue` | goes on as if nothing happened | fails `AckedIsReadable`: the next event names the failed batch's bytes |
| `MC_extents_reset` | goes on in the same log from a new arena (ARCH-NEXT's "a keyframe with a full literal") | fails: the new arena is past a missing batch, which the broker does not serve |
| `MC_extents_reset_served_past_holes` | the same, on a broker that served what it holds | holds, 66,173 states: the reset would do on such a broker; on this one the producer must stop |

The rule was chosen from the broker's read rule and then modelled, before the SDK's failure
handling was written; the model confirms it and shows what each alternative loses.
Not modelled here: repair and the mesh (`Replication.tla` has them; this model takes "stored"
as a step), and the reader's handling of a trim, which is data and is checked at the code
(below).

### The codec and the decoder: `props` in `crates/extents` (`precog-extents`, re-exported as `precog_mesh::extents`)

- Any session (it grows, changes near the top, drops old messages, interleaves two
  conversations, repeats, sends something unrelated, parks) with any limits round-trips byte for
  byte, each event's distance back is under `reset_events`, and the decoder's arena is the
  encoder's and within `arena_bytes` and one event.
- Any bytes handed to a decoder that holds a real arena are decoded or refused.
- A well-formed recipe with any ops, offsets and lengths (some no arena reaches) is accepted
  exactly when a decoder spelled out the slow way accepts it, with the same event and the
  same state after.
- An event with any one byte changed, or cut anywhere, is refused, or is the same event.
- A varint round-trips; one cut short or over 64 bits is refused.
- Examples for what a property does not pin: a recipe's claims (2^60 ops, a copy of 2^62
  bytes, an event of 2^40, an arena past 1 GiB) cost nothing before they are refused; the
  thresholds (48 bytes inline, 48 bytes worth naming in the previous event, 32 bytes back
  from an anchor, an anchor about every 64 bytes); other bytes with an anchor's hash are not
  copied.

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

### One event rebuilt by a node: `spec/extents/ExtentsRead.tla`

**Models.** One writer log of an extents stream on one node: the writer appends (a new arena
every `ResetEvery` events), batches reach the node in any order (`Arrive`), retention trims
any prefix at any time (`Trim`: the store does not know recipes). A read of event `i`
(`Node::read_event`) is `Start` (the event itself, which says where its arena starts), one
`Read` per event of the arena, and `Answer`: the event, *gone* or *missing here*.

**Properties.** `NothingButTheEvent`: what is served was put together from every event of its
arena. `NothingExpired`: as it answers, the arena's start has not been trimmed. `GoneOnlyIfTrimmed`:
gone is said only of what retention took, so it is for good. `OrphansAreBounded`: the events
a trim leaves on disk that nobody can rebuild are fewer than one arena's.

**Configs** (5 events, a reset every 2):

| Config | Rule turned off | Result |
|---|---|---|
| `MC_read` | none | holds, 6,609 states |
| `MC_read_not_whole` | `Whole`: the read answers with what it put together | fails `NothingButTheEvent` (a node that lacks an event of the arena) |
| `MC_read_no_recheck` | `Recheck`: the trim is not asked again at the answer | fails `NothingExpired` (a trim between the reads and the answer) |
| `MC_read_no_resets` | `Resets`: the writer never starts a new arena | fails `OrphansAreBounded`: the bound is the writer's doing, which is why a recipe-aware class (not built) would check it |

Written before `Node::read_event`. The first version had no partial holdings and one answer
for gone and missing; there `Whole` was implied by `Recheck` (its config did not fail). A node
that holds part of a log (`Arrive`) is what `Whole` is for, and with it one answer cannot keep
`GoneOnlyIfTrimmed` (reasoned, not a TLC run), which is where the third answer comes from: the
SDK asks the next node on *missing* and stops on *gone*. In the code, the hash of the rebuilt event stands behind `Whole` as well: a rebuild
from the wrong events is refused, not served.

**At the code.** `extents::model`'s `a_node_rebuilds_an_event_exactly_when_it_holds_its_whole_arena`
(any session, chunk size, trim and missing events: the event exactly when every stored event
from its arena's start to its last chunk is held, nothing otherwise, never an error for what
is only absent); the cluster tests in `crates/client/tests/model.rs` (every fourth event of
the cluster property alone; a stream whose class keeps 150 KB, with each node down in turn;
the refusals).

### Fuzzing: `fuzz`, `crates/cluster/fuzz`

Three libFuzzer targets of the extents codec (cargo-fuzz, a nightly toolchain; `fuzz` in
`ci.yml` and `nightly.yml`, below): `decode` (any bytes into a decoder that holds a real arena:
no panic, no memory the bytes only claim), `reader` (any events with any sequence numbers
into `Readers`: no panic, it goes back and never forward), `round_trip` (any events with any
limits come back). 900,000 runs in total found nothing when they were added. A fourth,
`pack`, is the session pack's decoder (`packs::decode`, bytes from an object store): the
bytes as they are, behind a valid header and checksum, and as what a well-formed zstd frame
holds; no panic, no memory past the reader's cap. It was added after a review, compiled
(`cargo check`) and not run where it was written (no cargo-fuzz there, and too little disk
for a sanitizer build of `precog-mesh`): CI's `fuzz` job is its first run.

The archive's decoders are two targets by edition: `archive` (a chunk of a writer log,
`precog_node::archive::decode_chunk`) is the Community's, in `fuzz`; `archive_control` (a
part of the control plane's state, `precog_cluster::archive::decode_control`) is the
Enterprise edition's, in `crates/cluster/fuzz`, which the Community snapshot does not hold.

What the network sends a node has four targets in `fuzz`, with structure-aware inputs
(`arbitrary`): what a target makes is well formed first, so the damage it is given reaches
past the length and the checksum. `frame` (`rpc::read_frame_max`): frames as the writer sends
them, any of them stating a length that is not its own (up to 2^32), then any bytes, a read at
a time of any size, to a reader whose largest frame is up to 2^16 bytes or past
`MAX_FRAME_BYTES`; the well-formed frames come back in order and the first that is not is
refused, then anything reads as frames or fails, and after every read the reader holds no more
than a frame it may take and a read's room (no memory a refused length only claims). `batch` (`decode_append`, `decode_replicate`,
`Batch::parse`): a batch of each format (`PCB1`, `PCB2`, `PCZ2`) or the fuzzer's bytes, bytes
flipped and cut short and, at its choice, sealed again with a CRC that matches; what parses is
read by every reader of a batch (`try_events`, `visit_events`, `keyed`, `keys`, `without`)
without a panic, and with any events dropped parses to the same identity. `wire_round_trip`:
any events of any log in each format, in an append or a replicate frame through the frame
reader, parse to the same log and events, and dropped ones to the events kept. `control`: any
bytes as `Control`, `ControlResp`, `Hello`, `Subscribe` and a many-stream feed's `SubscribeMany` and
`FeedChanged` JSON decode or are refused, and what
decodes encodes to JSON that decodes to the same value. JSON is not structure the fuzzer finds
by itself (a review counted 8 of 4,729 inputs that decoded after two minutes), so it starts from
`fuzz/seeds/control`, a body of each variant, every one of which decodes: after a minute 305 of
the 2,792 inputs it kept decode, of every type. Not checked: what a node does with a decoded
request (the node's own tests). 10.7 million runs (two and a half minutes
a target) found nothing when they were added. Each was shown to bite on a bug planted for it: a
frame reader taking an 8-byte frame (`frame`, once its frames could state a false length: with
only the tail free to, a minute did not find it), a `PCZ2` batch whose columns sum past its
block (`batch`), `without` dropping the events it should keep (`wire_round_trip`), and a frame
reader that takes lengths past `MAX_FRAME_BYTES` (`frame`: it held 167 MB). On a pull request a
runner's budget (three minutes for the two runners of `fuzz`, one for `archive_control`) is
split between its targets; nightly gives each ten. A target's `seeds/<target>` directory, where
there is one, is read beside its corpus in both.

### On a cluster: `model` in `crates/client/tests/model.rs`

Three nodes, one down or not: a session with any steps and limits, sent with several batches
in flight; a reader at the end before the session goes on, one from the beginning, one that
commits after any number of batches and another that resumes there, each against the
requests sent; and by example what the stream holds (a fifteenth of the bytes sent), a
dedup id, a `put` and an event over the bound refused, the producer after a failed append,
and a reader of the mode on a stream that is not of it.

### Retention on an extents class: `spec/extents/ExtentsTrim.tla`

`node::trim_arenas`, `Node::class_refuses` and `Node::orphan`, written before the code. One
writer log on two nodes; each event names the first event of its arena; each node's expired
events are a prefix of the log, and the two prefixes differ by at most `Skew` (their clocks,
and when each last ran a pass), but for a node whose copies repair stamped again (`Repair`:
a copy's age is when it landed, so a node that was away holds the log younger by any
amount); a producer resets or extends its arena through either node; either node trims.

| Invariant | Says |
|---|---|
| `NoOrphan` | Every event a node holds has its arena's first event there too |
| `OnlyExpired` | What a node trimmed had expired there |

| Config | Rule turned off | Result |
|---|---|---|
| `MC_trim` (6 events, `Skew` 1, `Slack` 2, repair that stamps again) | none | holds (18,856 states) |
| `MC_trim_inside` | `WholeArenas`: the trim cuts where the age limit falls | `NoOrphan` fails |
| `MC_trim_idle` | `CloseIdle`: no log is closed | `NoOrphan` fails: a producer comes back to an arena that expired and was trimmed |
| `MC_trim_no_slack` | `Slack` 0: a log is closed only once its newest event has expired on the node asked | `NoOrphan` fails on the other node, which is a pass ahead |
| `MC_trim_restamp` | `HoldArena`: a node takes an event whose arena start it has trimmed (repair stamps again, the other rules on) | `NoOrphan` fails: the node that was away takes an append to an arena its peer trimmed |

The first three failing configs run without the repair action, as they were found. The
fifth is a review's finding in the merged code: the idle rule is a clock, and repair resets
it on one node. `HoldArena` is a fact instead: a node does not take an event whose arena
start it has trimmed, whoever hands it over, and is then no copy of it, so the append is not
acknowledged at two copies. Tests on three nodes, with a retention pass at a time of the
test's choosing on two of them: `props_extents_class::an_event_whose_arena_a_node_has_trimmed_is_not_taken_there_nor_acknowledged`
(replication and repair) and `..::an_append_to_an_arena_the_node_has_trimmed_is_refused_where_it_lands`.
Not verified: a model test of `orphan` against a reference over random steps; the two
tests are examples of the model's counterexample and of the rule at each of its three
places. Not covered by the rule: an append acknowledged at one copy (`copies` 1) by the
node that was away.

The third config is the one the design did not have at first: I had the trim rule, and the
model with a producer that may come back at any time showed it was not enough. The fourth
set the margin's size.

At the code: `node::model_arenas` takes the model's steps on a real store (appends that
reset or extend, trims at any age, absorbed segments, evictions, restarts) and compares what
the node holds with the reference after every step. With the cut moved to where the limit
falls, it fails. The idle rule runs on three nodes in `props_extents_class`.

**Found while merging the stage before.** The HTTP door sent an event again by a new writer
after any failed append, an unknown outcome included: an event stored on one node and never
acknowledged would have been stored a second time, as a second event of the session. It sends
again only after a refusal now. Test:
`model::an_append_whose_outcome_is_unknown_is_not_stored_again_by_a_new_writer` in
`crates/gateway/tests/model.rs` (failed first: the door took two deadlines over it).

**Found by the formal-coverage gate.** The idle rule's branch for a log with none of its
batches in RAM (a session idle for longer than its segment stayed active, which is the case the
rule is for) was run by no test, and was wrong: it asked whether the log was in the cursor
`Store::cursor_at` gives for the limit, and that cursor holds every log of the stream, an
expired one at its end. No such log was ever closed. It now compares the log's position in
that cursor with its end. Test:
`props_extents_class::a_writer_log_whose_batches_left_ram_is_closed_when_idle_and_taken_when_not`
(failed first: the append after the margin was taken).

Not modelled: the margin against real clocks (the model's `Skew` is a count of events; the
code's is two passes and ten seconds, an assumption about the nodes' clocks stated in
`docs/ARCHITECTURE.md`); the node cap, which still cuts anywhere; a stream of several
writers (the trim stops at the first batch that stays, across logs).

## Consumers and positions: `spec/consumers/Positions.tla`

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

## Live subscriptions: `spec/livefeed/LiveFeed.tla`

**Models.** A live (not from-the-start) subscription to one node, for one writer log whose
batches become durable there in any order: `Store::live_start` (the start position, and the end
of the log's run below it), the empty push that confirms the start before `subscribe` returns,
`push_loop` reading the durable order from the start, `in_log_order` holding a batch until its
predecessor came, and the client's `Subscription::accept` joining the log at the first batch it
sees and holding batches out of order.

**Abstracts away.** Several logs and streams (each log is handled on its own), retention during
a feed, `max_bytes` paging of `tail`, the wake-up (`Notify`) between appends and the feed (the
feed re-reads from its position on every wake-up, so a late wake-up only delays it).

**Properties.** `InOrder` (the client delivers consecutive sequences) and `NothingStuck` (once
every batch arrived and the feed caught up, nothing is held on either side and every batch made
durable after `subscribe` returned was delivered: the start point is confirmed).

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
(the SDK keeps 8) or repair fills a hole. Now a batch durable before the start that follows the
gap is pushed in sequence. Test: `a_live_feed_that_joins_behind_a_gap_delivers_everything_after_it`
(failed first: the feed stalled after batch 2).

## The gateway: `frames::props`, `props_gateway`

| Property | Check | Bound |
|---|---|---|
| A hello is a tenant exactly when it carries that tenant's token: not the nodes' token, not a hello that claims to be a node, not bytes that are no hello | `frames::props` (1 to 3 tokens over a two-letter alphabet, any string tried) | 256 cases |
| A config that would not confine a tenant does not open a gateway | `frames::props` (each way, by example) | one case each |
| A stream's first node is one of the nodes and the same for every gateway | `frames::props` | 256 cases |
| Through a gateway: an append is acknowledged on two nodes and read from each; a retry through another gateway is stored once; every request outside the tenant's prefix, about no stream, or of a node is refused before a node sees it, and so is an owner's (`Promise`, `Own`: `frames::props`, a gateway with no node up); a tenant over its rate waits, then is told to retry, and stores nothing meanwhile; with a node down the next is asked, with none up the tenant is told | `props_gateway` in `crates/gateway/tests/frames.rs` (3 nodes over TCP, real gateway) | one run each |

| A key's answer is served for `KEY_TTL` from when it was asked for and no longer; of two answers the one asked for later is served, whichever arrived first; the cache holds its bound, letting go of the key asked about longest ago | `frames::props` (6 keys, 0 to 40 answers, a bound of 1 to 4) | 256 cases |
| A node tells what a key opens to the cluster's token and to a peer, to no scoped token and no key; nothing for a revoked key or a wrong secret; on a copy not confirmed within the lease, that it cannot say, which is an error and not "no such key" (`Plane::said`; `control::model_lease` has the three answers by example); "no such key" only from a copy confirmed after the question came, which the node confirms first: a copy confirmed before the key was issued tells the key as good once confirmed, and a node with no log to confirm it with cannot say (`KeyLease.tla`, CheckNo) | `node::props_tokens` (one node with its own log for the no; the test fails on the code before CheckNo) | by example |
| A node's no ends the gateway's question (it is said only from a copy confirmed after the question came): with two nodes that never answer, a bad key is answered in one node's time, not three; a node that knows no leader says at once that it cannot say, and one that does waits `SAY_NO_MS` (500 ms) at most to confirm | `frames::props`, `node::props_tokens` (each fails on the code before: 2.0 s, 5.0 s) | by example |
| One question is in flight for a key however many requests come with it, and 256 (`ASKS`) over all keys; an answer is held from the time its question was put | `frames::props` (50 requests of one key; 2,048 keys, 8 a gate) | by example |
| A tenant's limiter is kept while the rate the nodes report stays, and made again when it changes; another tenant's is its own | `frames::props` | by example |
| Through the frames door a key opens its tenant's prefix as issued, at its class's rate as that changes; revoked, it is refused at a new connection, at an open one's next request, and its running feed ends; with no node to ask it is told so (an append `Unknown`); a config's token goes on | `props_gateway` in `crates/gateway/tests/frames.rs` (3 nodes with the control plane, a relay that ends) | one run |
| At the HTTP door the same, with 403 outside the prefix, 401 once revoked (a kept connection and a running tail too), 429 over the rate, 503 with no node to ask, and the key's tenant metered to its ledger | `http::model` in `crates/gateway` (one node with the control plane) | one run |

The gateway's own state is the answers it remembers of keys, and its rule (`KEY_TTL`) is in
`KeyLease.tla` (`GwAsk`, `GwTake`, `GwBounded`, and `NoFalseNo`: a node tells the gateway a
key is bad only when it is). That its client is told the two apart (503, 401) is checked by
`node::props_tokens` and by `features/control.feature` (two of three nodes frozen: 503, and
401 at no time, with the key used before the freeze and with the key issued just before it). Nor does
it model how many questions are in flight: they change no answer (`frames::props`, above). Beyond that, no TLA+ model, and why: the gateway adds no rule to the protocol and keeps no state. An
append's bytes pass unchanged, so the batch identity rule and its retries are
`Replication.tla`'s as they are (a gateway is one more client that retries the same bytes on
another node); what a tenant may ask is a pure function of its token and the request,
checked in one place, as on a node (`node::props_tokens`). What is new is which requests
are refused, and that is checked by sending each kind.

Not verified: the gateway under Kani (it decodes a hello and a control request with
serde_json, which Kani does not finish, as the mesh's codecs); the feed relay's memory
beyond the connection's meter (`rpc::props`).

## The HTTP door: `http::props`, `model` in `crates/gateway/tests/model.rs`

| Property | Check | Bound |
|---|---|---|
| A stream's path comes back as that stream and that request; any path is a request of a nameable stream (non-empty, bounded, no NUL, not the nodes' own) or none | `http::props` | 256 cases each |
| A position's token is URL-safe and comes back as the position; any other string is a position of this stream or none | `http::props` (up to 5 writer logs; any string) | 256 cases |
| An event's body comes back from its JSON whatever its bytes, and text travels as text | `http::props` | 256 cases |
| A query's parameters decode, or the request is refused | `http::props` | 256 cases |
| A session sent whole over HTTP reads back whole: in pages of any size, by a tail from the start, by a tail that reconnects with a message's id, and by the SDK; with a node down or not | `model::a_session_sent_whole_over_http_reads_back_whole_however_it_is_read` (1 to 13 requests of 1 to 3,000 new bytes each on three in-process nodes; the reference is the list of what was sent) | 6 cases a run |
| Re-sent context is stored once whichever side encodes; a refusal has its status and stores nothing; lists, deletes, more sessions than open writers | `model` (by example) | one run each |

The codec itself is `extents::props`, `extents::model` and the fuzz targets: the door calls
the SDK's `Producer` and `Consumer`, and adds no encoding of its own.

| An encoded event's door | Check | Bound |
|---|---|---|
| A key comes back as its batch whatever the writer's name (colons too), and any other string is a key of a nameable writer or none | `http::props` | 256 cases |
| `extents::check` takes every event an encoder makes at its sequence, and whatever a decoder of the log takes (an event damaged, cut, grown, or any bytes); each fault it refuses, by itself | `extents::props` (`check_takes_what_...`, `check_refuses_each_claim_...`) | 256 cases; one recipe a fault |
| An encoded session sent with its keys and each request sent again here and through a second gateway reads back whole once, stored as what it adds; the key with other bytes is 409 and stores nothing; bytes that are not an event and a key that is not one are 400; a recipe of a few bytes that rebuilds past `MAX_EVENT` is 413 and stores nothing; an outcome not known is 503, never 409 | `model::an_encoded_event_retried_with_its_key_through_any_gateway_is_stored_once` | 12 requests |
| The same through a gateway killed and restarted, real processes and `curl` | `features/http.feature` | 40 requests |

The protocol is `spec/client/Door.tla`: the client names the batch, any gateway builds the
same batch from the request (`SameBytes`: the event time is the request's, the chunks the
SDK's), and a client whose answer was lost sends the same request (`SameKey`). Each rule
off fails `StoredOnce`. Not modelled: two clients of one writer log (an SDK names its own at
random); the batch's lz4 block across gateways of two versions (one `lz4_flex` in the
lockfile: a version that compressed differently would make a retry across an upgrade a
conflict, which the client sees as 409 and sends again in a new log, a second copy).

`extents::check` is a decoder over plain slices with no allocation, in the codec's own crate
(`crates/extents`: no I/O, no tokio, which is what lets it build for WebAssembly and lets
Kani finish): `check_is_total_and_takes_only_a_whole_event` covers every byte pattern of up
to 16 bytes at any sequence (CI job `kani`).

The SDKs' writers (`Precog.writer` in TypeScript and Python) are the `SameKey` side of
`Door.tla`: the same request after no answer, 429, 502 or 503; one that failed goes again
before the next; after a 409, the next epoch from a reset. Their tests run against each
SDK's fake door (faults that store and lose the answer, a key already used) and their bytes
against `clients/codec/fixture.json`; `features/clients.feature` sends a session through
each SDK's writer twice (two writers of one log, the same events at the same times) and
reads it back once through the real gateway. Not verified: the wheels and an npm package
(not built); `codec.wasm` is built from source in CI (and by `npm pack`), never committed, and run against
the fixture; it is not proved to run as the native code does, and its build is not checked to
be reproducible (a build here was the same bytes from another directory, CI's was not).

No TLA+ model, and why: the door adds no protocol between nodes. Its writer is an SDK
producer (one append in flight a stream, under a lock), whose failure rule is `Extents.tla`
(a failed append ends the producer: the door drops the writer and the next request makes a
new one). What is new is concurrency inside one process, a map of writers under a mutex with
an eviction that skips a writer in use; its worst case, two producers of one stream, is two
writer logs, which the broker treats as any two writers.

Not verified: that an event appended whole is stored exactly once (it is not promised: see
the limits in `docs/ARCHITECTURE.md`; an encoded one with its key is, above); the door under Kani (hyper and serde_json); the door's
memory under many tails (bounded by count, 1,024, not by bytes).

## The tenant's clients: the SDKs' model tests, `cli::props`

The TypeScript SDK (`clients/typescript`), the Python SDK (`clients/python`) and `precog`
(`crates/gateway/src/cli.rs`) are clients of the HTTP door: they add no rule to it. What
they add is a loop each: a tail that connects again from the last page it gave, and a
retry of what is safe to send again.

| Property | Check | Bound |
|---|---|---|
| Whatever the order of appends, reads, dropped tail connections and tail messages cut in half: a reader and a tail each get every stored event once, in order; an append the door refuses with 429 is stored once; an append whose answer is lost (a 503 after storing, a reset after storing) is stored once and its caller is told | `test/model.test.js`, `tests/test_model.py`: a seeded random run against an in-process door (`test/fake.js`, `tests/fake.py`), the reference the list of what the door stored | 40 seeds of 60 steps each, a language |
| An event stream cut anywhere, inside a character too, gives the same messages in order, and half a message is none | `cli::props` (up to 8 messages with ids, comments and error events, up to 6 cuts); `sse` in `test/client.test.js` (every cut of one stream) | 256 cases; every cut |
| `precog` against three in-process nodes: a session appended from files reads back whole, from a position, lists past a page, deletes, usage, each refusal's status; a tail's reconnects ask from the last page printed; TLS with a CA of its own and not without it | `model` in `crates/gateway/tests/model.rs` (by example) | one run each |

No TLA+ model, and why: no protocol between processes is added. A tail's resume is the
door's own rule (a page's cursor is the position after it, `http::props` and the door's
`model`), kept by one variable in one loop; the append retry is a rule about one status.
The interleavings there are (a connection dropped at any byte, an answer lost after the
event is stored) are what the model tests draw.

Not verified: the fake doors are not the real one (the acceptance scenarios in
`features/clients.feature` run each client against real nodes and the gateway, by example);
the SDKs on the oldest runtimes they name (CI runs the runner's `node` and `python3`); a
tail's 45-second silence rule at its real length (tested at 30 to 50 ms); the declarations
in `index.d.ts` against `index.js` beyond a typed caller compiling (`test/types.ts`); the
formal-coverage gate does not reach `crates/gateway` or the SDKs (it reads
`crates/{storage,mesh,client}/src`, where this stage changes nothing).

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

No TLA+ model, and why: the recovery is one thread reading a log nothing writes, and its
order of steps is the code's. The two threads beside it share no state with it but two
counters they only read (the line every interval, the metrics port's answers), and the port
is handed to the node by joining its thread first. The format on disk did not change: the
checkpoint and the summaries are read and written as before.

Not verified: a kill by the kernel in the middle of redb's commit (redb's own tests; the
images here are taken between commits); the handover of the metrics port under connections
arriving at that moment (the listener is the same socket, so they queue; one accepted just
before is answered as recovering); the times in `docs/ARCHITECTURE.md` are measurements, not
bounds.

## A live feed from a cursor: `spec/livefeed/CursorFeed.tla`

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
it forgot moves (`Inner::index`, `trim_log`: retention, the cap, `Store::adopt`, `start_at`)
or it comes back to RAM (`Inner::wake`, `restore`), and each stream keeps its logs by stamp
once a feed has asked of it since it came to RAM (a restart wakes every stream, and one no
feed reads keeps none: `tests/restart_memory.rs`); a feed that asked before that, or the first
to ask since, reads every log once. A feed keeps its mark, the counter when it last asked, and the logs
it was behind in then (`store::News`); a wake reads only the logs stamped past the mark and
those (`Store::news`, then `read_logs` and `packs_of`), and moves the cursor by the entries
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
order, another stream's, retention, packs, absorbs, the stream out of RAM and back, a log's
head adopted from the object store, a restore's start) and checks they agree, and that the
feed's logs name every pack the read needs and only packs. It found that a retired log brought
back to take a pack (`set_packed`) came back with no stamp (`restore` stamps it now); a review
found that `adopt` raised a log's end and pack with no stamp, and `start_at` its trim past its
end (`trim_log` stamps now; the steps `Adopt` and `StartAt` fail without it). `a_wake_looks_at_the_logs_with_news_however_many_the_stream_has` counts the logs a wake
looks at (`Store::viewed`): none when idle, one after one batch, of 8 logs or 256.

Not modelled: the stamps (the model has only batches made durable and the contiguous point; the
model test's `Doze`, `Pack`, `Adopt` and `StartAt` are their check, each failing without its
stamp), partial reads (`max_bytes`) and a read that does not read. A one-off cursor read
(`read_cursor`, not a feed) still looks at every log. A wake still walks the stream's batches
from the oldest one unread (a log stopped at a gap that never fills holds that back), which
is what is unread, not the logs.

## A reader's cursor across writer starts: `spec/cursor/CursorBound.tla`

precog#131: every producer start is a new writer log, and a reader's cursor named each it had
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

`Forget` (precog#234): a writer that never comes back (live-producers names its writer after
the pod, so every rollout is a new one) is never fenced, so the fold never takes its log, and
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
997 of 1,000 in `cursor-writers.feature`. `Hold`: a cursor stays over the cap a node reads from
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
back, so the fence alone is not enough (the review of #133 found it): with `NoFencedCopy`,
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
grew, and over the cap no read grows it. Not a TLA+ rule (a client's schedule, not an
interleaving).

At the code: `store::tests::model_fence` (no batch below the newest durable epoch of its
writer, new or held, across retirement, a dormant stream, a restart and a delete; repair is
not fenced; `ends` counts a reserved batch, says the fence and what retention took;
`the_node_s_own_streams_are_not_fenced`); `node::props_fence` (an append and a replicate of an
older epoch are refused, not a conflict; a hand-off's copy is taken); `client::props` (`fold`
against the rules with nodes that disagree, and `next_fold`); in
`crates/client/tests/model.rs`, `a_reader_reads_on_past_more_writer_starts_than_a_cursor_names`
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
model tests' bounds), not a TLA+ count.

## Memory bounds: the rules, and what cannot be a rule

`docs/MEMORY.md` lists everything a node's memory grows with. Where a bound is a rule of the
code it is checked after every step against a reference; resident memory itself is not such a
rule (below), and is measured by the memory suite (`features/memory.feature`: real nodes under
a cgroup limit).

| Rule | Check | Bound |
|---|---|---|
| After `Store::relieve`, the streams in RAM cost at most the budget, or every one still there cannot leave (a batch in RAM) or is the one it keeps (the dedup rebuild's current stream, #357), which stays; what they cost is `Inner::held`, kept without walking them | `store::model_dormant`, operation `Relieve` (a budget of 0, 1 or 2 streams, keeping one of the two streams or none, between any of the model's other operations: reservations, writes in any order, deletes, trims, failed and in-flight checkpoints, crashes), and the store still answers every query as its twin that evicts nothing | 96 cases a PR, 2,000 nightly |
| An eviction at any moment loses nothing, a checkpoint in flight included | `spec/store/Dormant.tla`: `Evict` is enabled at any step (`MC_dormant`, `MC_dormant_evict_in_flight`), so the evictions `relieve` adds between passes are behaviours it already checks. No new action: `relieve` calls `Store::evict`, and `Node::pass` serialises its checkpoint with a retention pass's | as `Dormant.tla` |
| A meter never admits more than its limit, admits whatever fits, lets a request larger than the whole limit pass alone, and gets back all it gave | `rpc::props::a_meter_never_admits_more_than_its_limit_and_gives_all_of_it_back` (a reference sum after every admit and release) | 256 / 2,000 cases |
| What a connection has queued is counted from before it is read or built until the socket takes it, never more than the meter, and nothing stays counted after | `rpc::props::a_connections_queue_holds_no_more_than_its_meter_until_the_socket_takes_it` (a socket that takes nothing, then everything) | 256 / 2,000 |
| A frame over the limit (`MAX_FRAME_BYTES`; `MAX_HELLO_BYTES` before the hello) is refused on its length, with no more reserved than a read's 64 KiB | `rpc::props::a_frame_over_the_limit_is_refused_on_its_length_alone` (lengths around both limits and any `u32`) | 256 / 2,000 |
| An event-time read keeps the first events in read order, within `limit` and its byte budget, with no hole, and never holds more than the budget and one event | `store::props_read` (events offered in any order, against all of them sorted and cut) | 256 / 2,000 |
| The requests a node holds are within `inflight_bytes` on the clients' side and the peers', one over it passes alone, and all of it is given back | `props_memory::requests_in_flight_hold_no_more_than_the_budget_and_all_complete` (`tests/cluster.rs`: 3 nodes over TCP, 6 connections of 24 appends at once, sampled throughout) | one run |
| A reader that stops reading stalls only itself and loses nothing when it reads again | `props_memory::a_reader_that_stops_reading_stalls_only_itself_and_loses_nothing` | one run |
| The streams in RAM come back under the budget with no retention pass | `props_memory::streams_leave_ram_between_passes_once_they_cost_more_than_the_budget` | one run |
| A connection carries at most `MAX_FEEDS_PER_CONN` feeds | `props_tokens::a_connection_carries_a_bounded_number_of_live_feeds` (as before) | one run |
| The index's entries (`Store::index_stats`, `precog_index_entries`) are those of what is retained and of the segments the log still has, never of what retention dropped: batches in RAM and pending ones exactly; a log's and a stream's ranges only for segments the log holds a record of theirs in, and for every one a batch is retained in; the LSNs never served again only until their segment is dropped. Writer logs count every log ever seen (not bounded: `docs/MEMORY.md`, finding 16), and one that holds nothing in a sealed segment keeps no room for ranges | `store::model_index` (writers replaced by new epochs, a stream kept through the cap by the cleaner's copies, segments dropped, trims, a batch durable late: against a reference of the retained batches and the log's records after every step), `node::props_metrics::the_index_s_entries_are_counted_by_kind` for the series | 96 cases a PR, 2,000 nightly |
| Decoders allocate nothing on a claimed count or length | as before: `proto::props`, `summary::props`, `node::props` (any bytes), and Kani's `decode_is_total_and_bounded` for a record | see those sections |

The index's counts are read under the store's lock and change nothing: no protocol, so no TLA+
model. What a writer log costs in bytes is not a rule either: `tests/capped_memory.rs` measures
it with a counting allocator against a budget.

No TLA+ model was added for the meters. They cannot deadlock by construction, and that is an argument,
not a model: a client's request waits for the clients' meter and then, at most, for replicates
to peers; a replicate waits for the peers' meter and then for nothing on another node; a
control request gives its bytes back before it waits for its connection's room; and nothing
waits for a meter while holding room of the same meter except a feed, which holds only its own
read-ahead. The interleaving that is new, an eviction between passes while streams wake, is the
one `Dormant.tla` already has.

## How long a revoked key is taken: `spec/control/KeyLease.tla`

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
bound (`control::model_lease::a_step_of_the_wall_clock_does_not_move_the_lease`). What is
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
| `Nightly_gateway` | 2 nodes and a gateway, the key issued during the run, lease 2, ttl 1, 4 ticks, the two nodes taken as alike (`SYMMETRY Perms`) | `Bounded`, `GwBounded`, `NoFalseNo` hold, 30,801,178 distinct states, 8 min 21 s on 4 cores (the nightly job: all configs within 120 minutes) |
| `MC_gateway_for_good` (expect) | the gateway goes by a yes for good | `GwBounded` fails |
| `MC_gateway_issued` | 1 node and a gateway, the key issued during the run, lease 2, ttl 1, 5 ticks | all three hold, 324,338 states |
| `MC_gateway_stale_no` (expect) | no `CheckNo`: a node says no from its copy while its lease runs | `NoFalseNo` fails (asked before the issue, answered, the key issued, the answer applied, the gateway asks) |

**Code.** `control::Plane::confirmed`, `scope` and `said` (CheckNo: its `since`, with the
`Control::Scope` answer in `Node::answer`, which confirms the copy before a no),
`node::props_tokens::a_node_says_no_of_a_key_only_from_a_copy_confirmed_after_it_was_asked`
(fails on the code before CheckNo), `consensus::Consensus::confirm`,
`Node::authenticate` and `Node::allow`, `Node::feed_goes_on` (Push, in the three feed loops).
`node::props_tokens::a_feed_open_with_a_key_ends_when_the_key_stops` and
`props_control::a_revoked_key_s_live_feeds_end_on_every_node` (`tests/cluster.rs`: the stream's
nodes and the nodes that carry their feed) check the feeds. `control::model_lease` takes the model's steps against
`Plane`; `node::props_tokens::a_tenant_s_key_opens_its_streams_while_the_node_s_copy_says_so`
and `props_control` in `tests/cluster.rs` check the node; `features/control.feature` checks
three processes: one of them down when the key is revoked, and one alive and cut off from the
others (they are stopped with SIGSTOP), which must stop taking the key by itself and take it
again when they run. `control::model_lease` asserts the model's own rule at every take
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
pass over); `Nightly_gateway` checks it over two, 30,801,178 states in 8 minutes. A client of a node itself,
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

`crates/mesh/src/consensus.rs` replicates the control plane's commands (`control::State`) with
openraft 0.10.1 (`results/control.md`). The protocol is the library's; what is ours is the log
and vote on disk, the state machine and its snapshots, the messages, and the two things a node
asks: commit this, and is my copy current (`KeyLease.tla`'s Ask, Answer and Apply).

| Property | Check | Bound |
|---|---|---|
| A file of records reads back what was written; cut anywhere, the records that were whole and nothing else; a write of several records torn in its first (zeros where it should be, or damage and then zeros) is cut off there; a flipped bit before the last record is refused (whole records follow it), in the last record the record is cut off; no bytes panic | `consensus::props` (`a_file_reads_back_or_is_refused`) | 256 cases, 0 to 8 records (20,000 once, by hand) |
| A vote, entries, a truncation and a purge the log answered for are there after it is dropped and opened; a torn end is cut off and appended over; damage before the end, and a record of another format, fail the open | `consensus::props` (by example) | one run |
| A snapshot installed is the one a node starts from; a file that is not a snapshot fails the open | `consensus::props` (by example) | one run |
| Every node's state is the state the answered commands give in the order they were answered; a refused command changed nothing; a command with no answer is applied once or not at all; a node back from its directory holds what it held | `consensus::model` (3 and 5 nodes in one process, pairs cut, messages slowed, nodes stopped and opened, 1 to 60 steps) | 24 cases each on a pull request (400 each passed once) |
| A node that missed more than the log holds is sent the snapshot; the log's file does not grow with the entries; a cluster stopped whole recovers from snapshots and logs | `consensus::model` (by example) | one run |
| A node's lease runs from its question, not from the answer or its application: with the leader's answer 3 s late on the test's clock, the key is refused a lease after the question (`MC_lease_from_apply`'s rule; the test fails with the instant read after the wait, checked by hand). A node cut off cannot confirm, and takes keys no longer than a lease after it last asked; a revocation is seen after the next confirmation; a deposed leader can confirm nothing and commit nothing | `consensus::model` (by example, against `KeyLease.tla`'s Ask, Answer, Apply; the lease is on tokio's clock, which the test holds) | one run |
| Bytes that are no message of this version are an error | `consensus::model` | 64 cases |
| The largest state there can be (`control::model`: tenants, keys and revoked ids at their longest are refused growth at `MAX_STATE_BYTES`, and what shrinks a full state applies) reaches a node as a snapshot in one message of at most a frame, over a wire that refuses more as the nodes' does; bytes that are no state are refused as a message | `control::model`, `consensus::model` (by example) | one run each |
| The library's storage conformance suite (`openraft::testing::log::Suite`) passes on this log and state machine | `consensus::model` | the suite |
| A node whose directory was replaced by an empty one helps elect no leader that lacks what it answered for, comes back as a voter through a leader stopped while it is a learner, and then votes and counts (`WipedVoter`'s steps, below) | `consensus::model` (`a_wiped_node_helps_elect_no_leader_that_lacks_what_it_answered_for`: fails on the code before the learner rule, node 1 answering without the committed key) | one run |
| The histories above with a node's directory wiped (`Op::Wipe`, one at a time), each node a voter again at the end | `consensus::model` | as above (100 each passed once) |
| A store of format 2 is read and marked 3; a store of another format is refused | `consensus::props` (by example) | one run |
| A proposal whose entry the library discarded (`LogEntryDiscarded`: another leader's log took its place here) is asked again, and a refusal then is an outcome unknown, not the command's answer: with the entry on one other node of five, elected and committing it after the asker's was discarded, the asker is told no "the tenant exists" for its own create (`an_entry_discarded_and_committed_elsewhere_is_no_refusal`; failed first, 24 of 24 runs, before `write_local`'s rule); one asked again and applied is done (`props_control::a_command_through_a_follower_waits_for_a_slow_commit`, which a first version, answering every discard as unknown, failed 3 of 3, and, without the timing that test needs, `an_entry_discarded_and_never_committed_is_asked_again_and_done`: the entry on a deposed leader alone); only a discard is asked again: a proposal no majority takes is unknown after `PATIENCE`, not twice that (`a_proposal_no_majority_takes_is_unknown_after_patience_and_no_more`, the mutant asking again on any error caught) | `consensus::model` (by example, against `Propose`'s Discard and Apply), `props_control`, and `Propose` below | one run |

The model test runs under tokio's paused clock: elections and timeouts take no real time and
do not depend on the machine's load; the files and their `fdatasync` are real. No bug found by
these tests in the code as first written; with the checks, the writes, the application of a
command, the question to the leader and the snapshots each taken out, seven of the nine fail
(the two others, the suite and the snapshot file's test, do not reach those lines).

No TLA+ model of the replication, and why: the protocol (elections, log matching, commit,
membership, snapshots) is openraft's. The rules that are ours are modelled: how long a node may
answer from its copy is `KeyLease.tla` (`Consensus::confirm` is its Ask, Answer and Apply, and
the lease test above checks the code against it by example), how a node that lost its
directory comes back is `WipedVoter.tla` (below), and what a proposal is answered is `Propose`.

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
  `features/control.feature` kills a `precog-node` that keeps the control plane (SIGKILL: the
  process dies, the page cache does not) and starts it on its directory, its log ending in a
  write that never reached the disk; a power loss is not tested.
- **The file's decoder under Kani** (`records`): its one Kani harness is the entitlement's
  (below), whose decoder has no serde; this one's property test above is its check.
- **Dropping a `Consensus` without `shutdown`**: believed to stop the library's tasks (its
  handle closes the channels they read), not tested.
- **The rate of a node's monotonic clock** is `KeyLease.tla`'s assumption, not this module's
  (wall clocks and skew between nodes do not enter the lease).
- **A torn write whose later records reached the disk whole and whose first did not**: read
  as damage (a frame does not name its write), so the node refuses to start; `records` says
  what would tell them apart.
- **A tail of records that were synced and then lost** (a drive that lied about its flush,
  damage at the end of the file): read as a torn write and cut, so the node starts having
  forgotten entries or a vote it answered for. Nothing in a frame tells the two apart; it is
  `WipedVoter.tla`'s hazard on a smaller scale, and the learner rule does not see it (the
  log is not empty).
- **A snapshot's delivery in time**: the follower has `SNAPSHOT_MS` (30 s) for a state of at
  most 12 MiB. Not measured at that size; the model test sends one on a paused clock.
- **A state past `control::MAX_STATE_BYTES`** (12 MiB): there is none, a command that would
  grow it so far is refused, since a snapshot travels as one message. Sending it in parts is
  not built.

## A node that lost its control-plane directory: `spec/control/WipedVoter.tla`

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
either check taken out),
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

The lost vote, which the model abstracts, is closed in the code by argument: a gated node takes
entries only from a leader no older than the newest vote among the answers of half the
cluster, itself not counted, and nodes gated themselves not counted either (their votes are
ones they do not remember; `consensus::props::a_gated_peer_s_answer_makes_no_floor`) (`Gate::Floor`: the leader that clears it is of at least that
vote). Every leader it helped elect was elected by a
majority, which meets every such half in a node other than it, whose vote is at least that
leader's; so no leader deposed before the wipe counts its answers, and it gives no vote until
it holds a leader's log. A first start keeps the same floor (`Gate::Fresh`: it votes and
takes entries at the floor and above) until its own vote reaches it, so a vote it forgot is
not given again lower. **The floor is not model-checked yet** (AGENTS.md, formal rule 5): the
model has no terms, deposed leaders, partial answers or the half threshold, and the floor
(`Gate::Floor`, `Gate::Fresh`, `told`'s `kept.len() * 2 >= voters`) has no switch and no
failing config. Extending WipedVoter with them, two wipes among them, is a follow-up pull
request. No test in the code sets up a leader deposed by the wiped node's lost vote.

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
(frames door) and by the scenario in `control.feature`. No TLA+ model, and why: the quota is
no safety rule of the protocol. A gateway that is late refuses late, by a bounded number of
bytes (the tenant's rate times `quota_ttl`), and nothing acknowledged depends on it. The sum's
cache (one request asks when it is old, no answer is no sum) is checked by
`frames::props::of_the_requests_that_find_a_sum_old_one_asks_and_silence_is_no_sum`. A
class changed after a key is issued reaches a gateway within `LEASE_MS + KEY_TTL` (11 s), the
bound of a revocation: the class comes with the node's answer about the key, which the gateway
holds for `KEY_TTL`. (The gateway tests commit a tenant's class before its key, so the key's
first answer carries the quota.)

**An early seal (service plan, stage 10).** `Log::seal_active` is `SegmentRoll.tla`'s roll,
taken before the segment is full: the model's roll does not depend on how full the segment
is, so its steps and crash points are the ones checked (`MC_roll`). What the model does not
have is the cut of the sealed file to what it holds, done after the roll: a crash before it,
or a cut that fails, leaves a sealed segment of full size, which reads as any other. That
argument is checked by the storage log's model test (the step `Seal`, with reopens), not by
TLA+. The node's side (who seals, the bound, new streams waiting) is checked by
`node::props_memory` and `wal::model::an_early_seal_waits_for_a_spare_segment`; no scenario
reaches the bound (it takes 1,000 segments), and `precog_streams_crowded` is read only there.

## Hardening tests on real processes (service plan, stage 14)

What this stage adds is mostly tests of the product as it is, so most of it is acceptance
scenarios and a checker, not models. Each part says what it checks and what it does not.

### Upgrade and rollback: `features/upgrade.feature`

Real `precog-node` processes of two releases in one cluster (`docs/ARCHITECTURE.md`,
"Upgrading and rolling back"). No model: nothing in the product changed, and what is tested
is two builds' agreement on formats, which only the two builds can show. The scenarios
could fail: against the release before the summaries' format 4 the rollback step failed
(`node 1 exited during startup: streams database: the checkpoint does not decode`); that
pin (`0203dd9`) and its scenario are gone with the formats before the parent of #385, the
oldest release pinned now. Not checked: any pair of releases but the previous one and this
one; the pin to the release before frames (`3d6b411`) and its two scenarios are gone with
protocol 0. No
release is tagged yet, so "the previous one" is `origin/main` on a pull request and, where
`origin/main` is the commit under test (the nightly run, a push to main), its first parent:
the first two scenarios then cross the last merged change only. Before this
`scripts/previous-node.sh` chose `origin/main` there too, and the nightly full rollout ran a
commit against itself (seen by running the script's choice on a checkout of main: it
printed HEAD; now HEAD^). What a rollout across a release's worth of changes does is not
shown until a release is tagged.

### Power cuts: `features/lostwrites.feature`

AGENTS.md's first invariant, ack means durable, was tested only by killing processes, which
loses nothing a process wrote. These scenarios run real nodes on a filesystem that, at a
power cut, takes back every write no `fsync`/`fdatasync` covered and every directory entry
whose directory was not synced.

What was considered:

| Option | Privileges | Runs in the PR job | What it can lose | Cost |
|---|---|---|---|---|
| `LD_PRELOAD` shim (`tests/acceptance/lostwrites.c`, chosen) | none | yes (`cc`, on every runner) | each write since its file's last sync; directory entries since the directory's | 300 lines of C and Rust, no dependency |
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

A full disk and a failing fsync (`features/diskfull.feature`) use the same shim: while a
switch file exists, a write that would grow a file and a new file fail with ENOSPC, or every
fsync fails with EIO. The node exits with status 70, does not start while the fault lasts
(its recovery seals the segment it was rolling, which needs room; an open fsyncs), and once it
is gone starts and is repaired whole. These acceptance scenarios cover fsync failure on real
processes (the permanently skipped `fsync-failure` harness stub was removed).

Not checked: real hardware (plan item R2's power cuts on the rented machines), the
filesystem's own journal, a disk that reorders or drops synced writes, and redb's files
beyond their writes and syncs.

### Client-observed histories: `history::props`

`precog_mesh::history::check` takes what clients did and saw (appends with their outcome,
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
first node asked. A `Conflict` is an unknown outcome to the checker, because the node that
answers it has sent the batch to its peers (`Node::append_timed` starts the peers' copies
whatever its own store says), and a peer that lacks the identity stores it; so is a refusal
after another node was asked. (`client::Refused`'s comment says of both statuses that
nothing is stored. That was read in the code, not reproduced, and is not changed here.)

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

Used by the broker harness (`crates/harness`), on Precog: every append its clients make
(`precog::append`) and every read of a node (`precog::read_node`, settled when `converge` saw
every node report the same frontiers twice) goes into a history, one per cluster a scenario
brings up, checked at the scenario's end ("the clients' history checks out against the
contract"). A batch's bytes are its `Batch::ident`, the CRC of what the client sent, which a
node's dedup keeps when it drops resent events (`precog::tests`); an outcome is `Refused` only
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
repair fetches only what a node lacks. An operator's scrub (`precog-node scrub`,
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
lets it (`Wal::seal`). **At the code.** `props_scrub` (in `crates/mesh/tests/cluster.rs`):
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
(`precog_dedup_rebuild_unread_total`) and the node starts (`rebuild_skips_unread`; before, one
flipped byte kept the node down until an operator wiped it). The copy still does not read, so
it is never served (`serve_validated`), and a scrub restores it. **The cost:** that batch's
dedup ids are missing from the window until it expires, so a retried event of it could be
stored twice within the window. Checked by `props_damage::a_restart_skips_a_batch_of_its_dedup_window_that_does_not_read`,
`props_damage::a_restart_refuses_a_dedup_window_it_cannot_read_for_an_io_error` (which failed
first on a skip of every error) and the scenario "A node restarted with a damaged batch in its dedup window starts, and a scrub
restores the batch" (`features/scrub.feature`), which failed first on the node's start.

## Session packs: `spec/packs/Packs.tla`, `packs::model`, `node::model_packs`

`Packs.tla` is one writer log on three nodes and an object store, with any node packing,
PUTs that arrive, are lost or are answered late, deletes applied node by node, adoption of a
listed object, and reads. Its rules, each with a config that turns it off and must fail:
Confirm (`MC_packs_no_confirm.cfg`, NoLoss), Whole (`MC_packs_not_whole.cfg`, NoLoss), Floor
(`MC_packs_no_floor.cfg`, NoResurrect), Recheck (`MC_packs_no_recheck.cfg`, Reclaimed), Listed
(`MC_packs_not_listed.cfg`, Copies), and three a review of the code asked for, each modelled
before its fix: Reads (`MC_packs_no_reads.cfg`, NoLoss: a store that answers a PUT and holds
nothing that reads under the name, action Tear), Sure (`MC_packs_not_sure.cfg`, Copies: a
pointer that does not take, action Fail, is no delete) and Ask (`MC_packs_no_ask.cfg`,
NoResurrect: a delete with the store away, of a log only the store holds since its nodes were
replaced, action Replace). `MC_packs.cfg` (3 nodes, 2 batches: 563,794 distinct states,
seconds) keeps NoLoss, NoResurrect, Reclaimed and Copies with every rule on.

At the code: `packs::model` takes the model's steps on three real stores (segment log, redb
summaries) and `object_store::memory::InMemory` behind a fault switch: PUTs held, arrived,
answered or lost, a pass, a trim, an adoption, reads, a delete applied per node with its
removal in a later pass, the store away, checkpoints and crashes; it asserts NoLoss,
NoResurrect and Reclaimed after every step. With each rule's check removed by hand it fails:
Confirm (a lost PUT recorded), Whole (a hole packed), Floor in `Packs::read` and in
`Packs::remove`, Recheck after an answer, after a lost answer and in `Store::set_packed`,
Listed (adopting past the object), and the trim below the pointer. It found that a PUT whose
answer was lost after its node had applied the delete left the object for good (the Recheck
now runs on an error too). `node::model_packs` drives a node with a `file://` store through
appends, passes, cursor and event reads, deletes, restarts, the store away and the node
replaced empty, against what was appended; it found that a delete on a node that knows no
writer of a packed stream deleted nothing (it now lists the store's packs first), and that a
read on such a node with the store away answered "nothing" (it now fails, retryable).
Reads at the code: `Packs::seen` is a GET decoded whole (before a log is built, after its
PUT, and in `Packs::adopt` before `Store::adopt` drops what the node holds); the model
test's Put may be torn (the store holds an empty object under the name and answers), and
`a_torn_put_is_not_recorded` is `MC_packs_no_reads.cfg`'s trace on the code (512 random
cases did not always find it with the check removed by hand; 4000 did, and its seed is in
`proptest-regressions/packs.txt`). The `file://` store syncs before it answers
(`a_file_store_syncs_what_it_answers_for` asks the store's own flag; no test cuts power).
Sure at the code: `Store::set_packed` answers "deleted" only for a floor above the log, and
errs where the summary does not read or the node holds no such log; the model test's Done
may run with the summary unreadable, and `a_pointer_that_does_not_take_removes_no_object`
is the case alone. From `Node` the error was not shown reachable: a pass wakes the stream
in `put_log` and nothing evicts it before `finish_log` (both under `Node::pass`).
Ask at the code: `Node::delete_stream` takes the epochs `Packs::epochs` lists, or fails;
`model_packs::a_delete_with_the_store_away_is_refused_and_leaves_no_writer_above_its_floor`
is `MC_packs_no_ask.cfg`'s trace (a writer packed, the node replaced, a younger writer with
a lower epoch, the store away). Before, that delete answered a floor under the packed
writer, which repair's `adopt_packs` then took and served.
The review's other findings have a test each in the same modules and no rule in the model
(none is an interleaving): a log that does not pack is passed over and only the store's
failure ends a pass; a name is a pack's only as `Packs::path` writes it; an event the node
holds is read with the store away; a node that holds one log of a stream asks the store for
the others beside the read (not in the model: Adopt there is of one log, and a stream that
moves with its packs is `hand_off_stream`'s, which hands over batches only); a pass packs
for one deadline, counted from its first pack, so that every pass packs at least one stream
that is due (`a_pass_whose_removals_take_its_deadline_still_packs_a_session`: counted from
before the removals of deleted streams, a pass whose removals took the deadline packed nothing
and said nothing); a pack is coded under `block_in_place`.
`packs::props`: the format round-trips and refuses every byte flipped, every cut, a byte more,
another name, another version, a hole and a length past the cap; a name is one path part.
`summary::props`: version 5 round-trips the pointer, versions 2 to 4 still read, others are
refused; a summary with no log packed and every checkpoint are written as version 4, which
the release before reads (`what_version_4_can_say_is_written_as_version_4`; without it the
rollback of `features/upgrade.feature` failed: "the checkpoint does not decode").

Not verified: zstd is C (libzstd through `zstd-sys`) and outside Kani (the item above), so the pack decoder has its property tests and the libFuzzer
target `pack` (`crates/client/fuzz`), no proof. `object_store`'s
HTTP client, S3 signing and retries are its own; what is ours (a deadline on every call,
`AlreadyExists` as success, `NotFound` as absence) is in the model by the fault switch, and
the S3 wire path is exercised by the `@nightly` scenario against `crates/mesh/tests/acceptance/s3-server`. A PUT
that times out and lands after its Recheck's DELETE is outside the model (the model's Lose
never arrives); the node removes a deleted stream's objects again at its next start. So
does a pointer that errs (Fail) on a node that has applied the delete and removed already:
the model's Fail is of a node the delete has not reached, and the object such a node
leaves goes at its next start.

## Range packs of a plain class (#28): `crates/models/src/pack_ranges.rs`, `packs::model`, `node::model_packs`, `props_repair`

A plain stream's writer lives long, so its log is never all past the age limit at once (the
session model's Whole): a plain class's log is packed in ranges, one object a range, named
by its end. `PackRanges` (`packs/MC_ranges`: 3 nodes, 2 batches, 224,369 distinct states,
under a second; `packs/Nightly_ranges`: 3 batches, 19,153,608 states, about 50 s) is one
writer log on three nodes and an object store: any node packs a range of what it holds from
its pointer, PUTs arrive, tear, are lost or answered late, a node crashes at every step of
a PUT (before its request reached the store, after, before its answer was recorded) and
restarts, deletes are applied node by node, nodes are replaced empty and adopt what the
store lists, and nodes read below their pointers. It keeps NoLoss, Readable (a read below a
node's pointer finds its sequence in an object that reads), NoResurrect and Reclaimed with
every rule on. Its rules, each with a config that turns it off and must fail: From
(`MC_ranges_not_from_pointer`, Readable: a range that begins past the node's pointer drops
what no object holds), Lookup (`MC_ranges_pointer_only`, Readable: a read of an older range
from the pointer's object), Floor (`MC_ranges_no_floor`, NoResurrect), Recheck
(`MC_ranges_no_recheck`, Reclaimed) and Restart (`MC_ranges_no_restart`, Reclaimed: a PUT
that landed as its node crashed after it applied the delete). The model also says what is
not needed: a node moves its pointer to any object of the name it has seen, whatever range
another node's object of that name holds (an object that begins at `f` was put by a node
whose pointer stood at `f - 1` on objects of its own), and a rule that the object begin at
or below the pointer was checked and held without. Confirm, Reads, Whole, Listed, Sure and
Ask are on as in `Packs.tla`, whose configs turn them off.

At the code: `packs::model`'s run with ranges takes the same steps as the session run on
three real stores and an in-memory object store (a Put packs half of what the node holds
past its pointer, `Packs::put_range`; a pass packs what is older than two steps; a read
takes each next sequence from `Packs::covering`), and asserts NoLoss, NoResurrect and
Reclaimed after every step. With From broken by hand (a range one past the pointer) it
fails. `packs::model::a_read_of_a_range_takes_the_object_that_holds_it` is Lookup alone (the
pointer's object is not read for an older range, nor a later range served in place of one
no object holds: unreachable from the model test, since the smallest name past a sequence
holds it, and so pinned by hand). `node::model_packs` runs a plain class through appends
that go on after passes, cursor reads, deletes, restarts, the store away and the node
replaced empty; with the cursor read taking the pointer's object it fails. The acceptance
scenario of a cluster with a node replaced found that repair adopted the store's objects
only from a peer that sent nothing, and a plain class's peer sends its tail: the replaced
node held the tail behind a hole no peer fills and served nothing of the log.
`props_repair::repair_takes_from_the_store_the_packed_head_of_a_log_a_peer_holds_the_tail_of`
(crates/mesh/tests/cluster.rs) is that case; repair now adopts from a peer whose first batch
begins past what it asked for. Not verified: a PUT that lands after its node restarted and
removed a delete's objects (it outlives every removal; the bucket's lifecycle rule is the
bound, as for a session), and the LIST a cold read of a range costs (no bound but the
store's deadline a page).

## The off-site archive and a restore: `spec/archive/Archive.tla`, `node::model_archive`, `archive::props`

Modelled before it was built, twice. The first model was of each node mirroring its own
log by LSN; the owner then decided that the archive holds a batch once, and a tenant's
data in its own destination, and the model was written again for that before the code
(docs/ARCHITECTURE.md, "The off-site archive"; the first model and its rules, Keep,
Highest, Runs, Link, Drained, are in the history of pull request #101).

`Archive.tla` is one writer log of sequences 1..B on the nodes of its list, and an object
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
| Confirm | `MC_archive_no_confirm.cfg` | Mirror | the cursor moves on a PUT that was only sent |
| Reads | `MC_archive_no_reads.cfg` | Mirror | an object that holds less than its name says is taken for a chunk |
| First | `MC_archive_no_first.cfg` | Single | every holder archives: a batch is in the store once per node |
| Resume | `MC_archive_no_resume.cfg` | Single | a node that restarts archives the log from its start again |
| Lapse | `MC_archive_no_lapse.cfg` | Ahead | a node whose heartbeat went stale goes on from its old cursor, below what the node that took over has put |
| Yield | `MC_archive_no_yield.cfg` | Ahead | a node goes on from its old cursor though the fresh nodes are not those of its last look, or one that was not fresh has beaten since (another may have archived meanwhile) |
| Begin | `MC_archive_no_begin.cfg` | Joined | a restore takes all that reads: what lies below a hole comes back, and a reader stops there |
| Lowest | `MC_archive_no_lowest.cfg` | Sound | trimmed chunks go in any order, and what a trim leaves is taken for a missing object |
| Verify | `MC_archive_no_verify.cfg` | Loud | a restore takes a chunk that does not read |
| Gone | `MC_archive_no_gone.cfg` | NoResurrect | a deleted log's chunks stay in the store |
| Handover | `MC_archive_no_handover.cfg` | Sound | a node new to the heartbeats acts at once while another is in a pass by a look that did not have it: that one puts under what the new archiver pruned, and a healthy archive is refused |
| Deadline | `MC_archive_no_deadline.cfg` | Sound | a node goes by its look after its heartbeat went stale, while another took over and pruned |
| TornNamed | `archive/MC_archive_torn_unnamed` | Listed | a restore leaves an object cut short (its size not its name's) out of the log's names: the newest chunk cut short lowers where the log ends, the only one hides the log, and a strict restore says it restored all (precog#206, finding 7) |
| Bound | `MC_archive_no_bound.cfg` (under Caching) | Synced | under write caching a pass puts a batch written after its sync: the archive holds what a crash before the deferred fsync takes back from the node |

`MC_archive_per_pass.cfg` (`\* expect: Fresh`) keeps the trace of a node that puts by a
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
(precog#206). At the code, `node::model_archive`: a newest chunk cut short and a log's only
chunk cut short each fail a strict restore and are listed by a lossy one, a torn PUT's
range too, and the property's check (`check`) takes a refusal only where the store holds a
torn object; `features/archive.feature` (both).

Write caching (`Caching`, added for the codebase audit of 2026-11-27, finding 4): a node's
log has a written frontier (`len`, what it serves) and a stable one (`stable`, what is
fsynced); a pass's sync, at its Beat, makes what is written stable, a crash takes the
node back to what is stable, and retention trims only what is stable. A deferred fsync is
not a step of its own: it only makes more stable. The other configs run without it, so
their state counts are as before. `MC_archive_caching.cfg` (every rule on, under write
caching: what `MC_archive.cfg` checks but Single, and Synced) passes: 18,883,256 distinct
states, 253 s on 4 cores; without Bound, Synced fails at once.

With every rule on they hold: `MC_archive.cfg` (two nodes, a log of 2 sequences:
11,595,352 distinct states, 150 s on 4 cores); the fourteen PR configs, 6 min 37 s. Nightly:
`Nightly_archive.cfg` (two nodes, 3 sequences: 99,150,808 states, 24 min 29 s). Before
the look was modelled (one check of First at every Put) the same bounds were 5,423,600
states and three nodes of 2 sequences 50,089,740; with the look, three nodes of even one
sequence had 25 million states on the queue after ten minutes and growing, and are not
checked (Not verified, below).

**The model corrected the direction it was given twice, before any code.**

- Yield is TLC's. The direction was: the first node of the list whose heartbeat is fresh
  archives, another takes over when that heartbeat is old, and each resumes from what the
  store holds. TLC's trace (`MC_archive_no_yield.cfg` keeps it): the second node archives
  while the first has no heartbeat; the first puts one, archives a sequence, and its
  heartbeat goes stale again; the second, which knew where the archive ended before,
  goes on from there and puts that sequence again. A node that is not the archiver, and
  becomes it again, must not go by what it knew. In the code a node forgets what it knew
  of the store when a node that was not fresh has put a heartbeat since it looked.
- A restore first took the log from where its newest chunk says the log begins, and
  refused if any sequence from there was in no chunk. TLC showed a healthy archive
  refused (Sound): the node trims further after its last chunk, the trimmed chunks go,
  and the newest chunk still names the older beginning. So a restore takes the run of
  chunks that reaches the newest sequence, from the newest chunk's beginning if that is
  above the run's bottom; it refuses for a hole only when the run's lowest chunk says the
  log went on below it and the store lists chunks under the hole; and trimmed chunks are
  removed the lowest first, so that a trim never leaves that shape (Lowest).

**And once more, after the code, on review** (of 4c1465c): the model checked First at
every Put, the code once a pass. With Beat made the look the code takes, TLC found on
Nightly_archive's bounds a healthy archive refused (Sound, 16 steps): the second node
looks while the first has no heartbeat; the first starts, archives 2 and 3, trims and
prunes 2; the second, still in its pass, puts 1; the store lists 1 and 3, and the lowest
chunk of the run says the log began at 2. Handover and Deadline close it, and the code
has both (`a_node_new_to_the_heartbeats_waits_for_the_others_to_look_again`,
`a_pass_that_outlives_its_look_puts_nothing_more`). Yield took the code's form too: by
the fresh set alone, TLC showed the ABA of a node that came and went between two looks.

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
  (Confirm, Reads, the lag), `a_delete_and_a_trim_reach_the_archive` (Gone, Lowest,
  Begin), `what_retention_drops_while_the_store_is_away_is_counted` (Begin under a hole,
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
  end, while some node of its list stays fresh, is not checked (TLC could take a
  fairness property at these bounds only with the state space it already fills). In the
  code it rests on passes running every `interval_ms`, a look at everything that fails
  being taken again at the next pass while the logs the node knows of go on
  (`a_look_at_everything_that_fails_holds_up_no_log`), a listing's deadline being a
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
  (`spec/mesh/Replication.tla`), and the archiver may be the third until repair brings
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
  tenant rests on the control plane's order of commands (`spec/control`), not on this
  model.
- **A batch a node holds that no majority held** is archived by that node if it is the
  archiver, until `yield_to_majority` replaces it and the log is put again.
- **Other bytes under one identity** are not in the model (its batches have no bytes).
- **A restore beside a running cluster.** Restore is one step of the model: the store
  stands still while it is read.
- **Kani**: the mesh crate has no harness. `archive::props` and the libFuzzer target
  `archive` go the decoders' ways.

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

`FollowedDisk` has one node's disk in detail (the review of #140): sealed
segments, the active segment and spare files that were segments (they hold what they held
until a roll writes over them), the node's own bounds dropping a doomed segment before the
rewrite is due, reads that fail during it, seals with no spare ready, a delete record from a
clock ahead, batches of a deleted log durable after the delete, and a roll that crashes between
its manifest and its cut (a sealed segment's slack, the re-review of #140). `Followed`: past the bound
(the node's time down, and a pass for each crash, start, failure and late batch added) no file
of the node holds the stream; `NothingElseLost`: no other stream's retained batch is dropped;
`Said`: while one may, the gauge says so. Segments 2, skew 1, a late window of 3, a crash and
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
`store::props_doomed` checks the staircase (`Inner::doom`) against every delete kept, and a
unit test what a delete dooms (the deleted log's last record, or the log so far for a log that
holds nothing). `node::model_packs` and `node::model_archive` check the packs' and the
archive's gauges, a restart included, and that a delete stays noted until the node has looked
at everything.

Not in the model:
- which records a delete dooms (the model's node holds its bytes or not): `store` unit test
  and `node::model_followed`;
- a node away for longer than its peers keep the delete's record (it never learns of it:
  `Delete.tla`, Not in the model);
- what a store keeps itself (versions, replication), and a device's blocks under a removed
  file; spare files and a recycled segment's tail are the code's (`node::model_followed`'s
  cap test);
- Kani: nothing here decodes bytes from disk but the checkpoint's field, which
  `summary::props` round-trips and damages.

## A restore of the tenants: `spec/archive/RestoreTenants.tla`, `node::model_archive`, `control::model`

Modelled after #117's acceptance run found it, before the fix. A restore of the tenants
(`precog-node restore-tenants`) committed the commands that make each tenant's part of the
state one at a time, while the new cluster's passes archived that state again. One tenant,
archived whole to its destination by the cluster that is lost; the new cluster is lost at
any moment and restored again from what the archive holds then (`L` = 2). Kept: what a
restore takes of the tenant holds all the archive had of it.

| Rule | Config that turns it off | Fails | What goes wrong |
|---|---|---|---|
| Atomic | `MC_restore_tenants_one_by_one.cfg` | Kept | a pass between two commands puts a part without the key in the default destination (no destination named yet), home there by what it says and newer than the whole part: the cluster lost then is restored without the key |

`MC_restore_tenants_archive_first.cfg` (`\* expect: Kept`) keeps why the smaller change does
not do: the destination committed first sends the part without the key over the whole one.
With Atomic (each part one `Command::Restore`, all or none), `MC_restore_tenants.cfg`
holds: 9 distinct states, under a second. The code's model test loses the new cluster after
every command (`a_restore_lost_before_it_is_archived_again_keeps_the_tenant_s_keys`), and
its property any tenants anywhere (`a_restore_lost_anywhere_gives_back_the_tenants_the_archive_held`):
the property found the same loss of the deleted ids, the cluster's part, when each was
restored by itself, and a restore takes them as one command too. `control::model` checks
that the restore's commands make the state, that each is one part's, and that one refused
changes nothing.

What a restore takes from each part (precog#206, findings 5 and 6): a tenant's part gives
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
two operators restoring at once; the chunks' restore is `Archive.tla`'s.

## The audit log: `spec/control/Audit.tla`

**Models.** The control plane's committed entries and a leader's entries not committed yet
(which an election drops); actions proposed, committed and applied; any node (a deposed
leader too) that appends an action's record to the tenant's audit stream and proposes its
drain; crashes that lose a node's memory, not the log. The audit stream is a set of batches
by identity: the same identity and bytes are stored once; it refuses the records of
`Refused` every time (a delete floor above them, other bytes under their identity).

**Abstracts away.** Raft itself (the library's, `consensus.rs`), several tenants (each has its
own count and stream: the rules are per tenant), refused commands (they make no record), the
bound on pending records, and the stream's own replication (`Replication.tla`).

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
| `MC_audit_waits_on_drain` (expect) | the drain before: only the first pending record is appended, until its drain commits | `NoWaitOnStored` fails: the second waits behind the first, stored, for as long as its drain does not commit (CI: `props_audit`'s delete never reached the stream on a control plane slow on its disk; `node::props_audit::a_record_stored_holds_up_none_after_it_whose_drain_is_slow` failed first) |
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
`node::props_audit::a_record_stored_holds_up_none_after_it_whose_drain_is_slow`, which now
checks the second lands within that deadline of the first, failed first at 5.0 s). `props_control::a_record_the_store_refuses_is_dropped_and_counted_and_the_others_go_on`
and `a_tenant_whose_audit_nodes_are_down_holds_up_no_other_tenant` (5 nodes, two down)
check it on the node; `node::props_audit` that a delete whose record is refused is not done,
and that a record stored whose drain does not commit (the control plane's commits held)
holds up none of its tenant's after it. `control::model_audit` takes the model's
steps against a reference (the applied commands in commit order: each tenant's records
numbered from 0), with a node that may append any pending record, crash, or drain only what
it was acknowledged for, and checks the three invariants, that a record says what was done,
that no identity is ever sent with other bytes, and that a leader that lives empties the
pending ones. `control::model_audit::only_a_tenant_s_command_is_recorded_and_the_pending_are_bounded`
has the refusals and the bound by example. `props_control::every_action_on_a_tenant_is_in_its_audit_stream_once_and_nobody_writes_it`
(`tests/cluster.rs`: 5 nodes, tenants whose streams the leader, whichever it is, holds and
does not) checks the node: every action once, in order, on every node, a delete recorded,
nothing for a stream of no tenant, a client's forged `Logged` or `Drained` refused, the stream
unwritable and undeletable, nothing pending at the end, with the first leader deposed alive (its
peer links cut) after the first records: no node that never led appends one
(`precog_control_terms_led_total`, counted before a drain in a term; the model lets any node
append, and the code keeps it to a node that leads). The check before read the leader gauge
at the end, which a deposed leader reads 0 on, and failed once in CI on an early election
(it failed every time once the test deposed the leader). `features/audit.feature` checks it on
real processes with a node killed while the actions are taken and started again.

## The Enterprise entitlement: `crates/models/src/entitlement.rs`, `entitlement::props`, `node::props_entitlement`

**Models.** One node, a clock, and the entitlement file the operator mounts. The vendor writes
a signed file that expires earlier or later, a file nobody signed, none, or one the node
cannot read (the licence infrastructure is away). The node loads it at start and on its timer,
crashes (and forgets what it held), serves writes and reads, creates tenants, takes a list one
node longer, and drops a node (auto-replace).

**Abstracts away.** The signature itself (a file is signed or not: ring's ed25519), the
cluster (each node reads its own file; a list one refuses leaves it on its own, as
`Placement.tla`'s node that has not learned), tenant isolation and durability (no step of
theirs reads the entitlement: `DataPathNeverRefused` is that), and the limits' race below.

**Checks.** `DataPathNeverRefused`: no write, read or start is refused because of the
entitlement. `ExpansionNeedsPolicy`: a tenant is created, or the list grows past the cluster's
nodes, only while the last validly signed policy the node read has not expired.
`WithinLimits`: tenants and nodes within the policy's. `KeepsLastPolicy`: a missing,
unreadable or unsigned file takes away nothing the last valid one allows. `CopiesRestorable`:
a join back to the cluster's configured size is never refused, so a lapsed licence never
leaves the data with fewer copies.

The safest default for a missing or unsigned file is the model's to say: no policy, so
expansion is refused and the data paths are served. Refusing to start fails
`DataPathNeverRefused`; granting expansion fails `ExpansionNeedsPolicy`.

| Config | What | Result |
|---|---|---|
| `MC_entitlement` | the rules as built: 3 clock steps, files of 2 expiries, unsigned, missing and unreadable, 2 tenants and 4 nodes allowed in a cluster of 3 | holds, 720 states |
| `MC_data_asks` (expect) | writes and reads ask the entitlement | `DataPathNeverRefused` fails |
| `MC_start_needs_policy` (expect) | a node with no valid policy does not start | `DataPathNeverRefused` fails |
| `MC_ungated` (expect) | tenant creation and joins do not ask | `ExpansionNeedsPolicy` fails |
| `MC_unverified` (expect) | an unsigned file is a policy | `ExpansionNeedsPolicy` fails |
| `MC_expiry_at_load` (expect) | the expiry is checked when the file is read, not at each expansion | `ExpansionNeedsPolicy` fails: the clock passes it between two reads |
| `MC_missing_grants` (expect) | no file at start grants expansion | `ExpansionNeedsPolicy` fails |
| `MC_drops_last` (expect) | a file that fails to load drops the policy | `KeepsLastPolicy` fails |
| `MC_no_limits` (expect) | tenants and nodes are not counted | `WithinLimits` fails |
| `MC_no_restore` (expect) | growth is counted from the list alone | `CopiesRestorable` fails: auto-replace drops a node, and the lapsed cluster cannot take one back |

**Code.** Load is `entitlement::Entitlement::open` and `reload` (the timer in `Node::open_with`);
the expansion check is `Entitlement::allows`, `create_tenant` (called from `Node::control`'s
`Control::Tenant` before a `CreateTenant` is proposed) and `join` (called from
`Node::adopt_list`, which the operator's `Control::Place` and the lists learned from peers both
go through). `entitlement::props` checks the file round-trips, that any byte changed, cut or
added is refused, that another key's file is refused, that expansion follows the rule spelled
out for any policy, time and counts (with and without a policy), and that a reload keeps the
last valid policy. `node::props_entitlement` checks a node: a tenant past the limit and a list
past `max_nodes` refused; the file expired and read again on the timer; then a tenant and a
grown list refused, an append, a read, a key for an existing tenant and a list back to the
cluster's size served; and the gauge. Kani's `parse_accepts_only_its_format` (`#[cfg(kani)] mod
proofs` in `crates/mesh/src/entitlement.rs`) proves the decoder never panics on any 88 bytes
and accepts only its magic, its version and its own length. `features/entitlement.feature`
checks it on real processes: an expiry, a file that can no longer be read (and a node
restarted then), and a node joining a lapsed cluster.

## Agent conventions of the Rust SDK: `agent::props` in `clients/rust`

Mailboxes, request/reply, sessions and checkpoints (`clients/rust/src/agent.rs`) are
conventions over streams, reader groups, dedup ids and compacted streams, whose protocols are
the ones above: no protocol of their own, so no model of their own. `agent::props` checks
their two payload codecs: a message's correlation id, reply stream and body, and a checkpoint's
stream, cursor and state, come back as stored for any strings and bytes, a newline included;
any bytes decode or are refused without a panic; a message whose head is cut short is refused.
The `@agents` scenarios (`features/agents.feature`) check them against nodes: a mailbox across
the agent offline and a node killed, a reply matched among others, and a restart from the newest
checkpoint across a node killed. Not verified: `Consumer::reply` and `Client::restore` are
loops over `poll` and `latest`, reached by the scenarios only.

## A client's link to a node that failed: `client::props`

`MeshClient` (`crates/wire/src/client.rs`) keeps one link per node, dialled by one request at a
time, as a node keeps its peers' (`node/peer.rs`). A node whose dial failed, or whose link
closed or brought nothing back for a whole timeout, is marked down for 250 ms (`DOWN`): a
request skips it to the next node. Once that passes, one request dials it again; the others
skip it while that dial is under way rather than queue behind it. The ack is untouched: which
node a client asks first is free in every model (any node accepts any append, and a retry of
the same bytes elsewhere is a duplicate or a store).

**Found** (issue #236). The harness's 3-node cluster under 20k events/s held 1%+ of appends
for the whole fault when the node they tried first was frozen, killed or cut off: p99 4.9 s,
3.9 s, 5.9 s. Every request queued on the node's link to dial it in turn, and a frozen node
takes the TCP handshake and never answers the hello, so the n-th request waited n timeouts.
Test that failed first:
`client::props::a_frozen_node_costs_an_append_at_most_a_dial_and_the_next_ones_nothing`
(16 appends at once took 4.8 s, 16 dials of 300 ms); scenario
`features/mesh.feature`, "Appends from many producers keep being acknowledged within the
failover timeout while the node they try first is frozen".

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

## Deterministic simulation: `crates/cluster/tests/sim.rs`

Three real nodes (`Node::run`, as `precog-node serve` runs one) and a client run in one process
on turmoil's simulated network (turmoil 0.7.2), stepped one millisecond of virtual time at a
time, every choice drawn from one seed. The `sim` feature, dev-only and never on in a build
that ships, is the seam: `precog-wire`'s `transport` exports turmoil's `TcpListener` and
`TcpStream` in place of tokio's (the node's listener and every dial, a peer's and a client's,
go through it), and `precog-node` waits for the WAL thread's answer (`Wal::durable`) and runs
its blocking jobs (`blocking`: checkpoints, snapshots, absorbs, scrubs, and the control
plane's commits) on the host's thread, in no virtual time (below). The segment log's files
are on the simulated host's disk (`precog-storage`'s `sim`, below), the node's and the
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
  (`until_fault`, as `precog-node serve` does for its service manager), and the harness
  crashes and restarts it: what was not synced is lost, torn.
- **The disk** has two layers (turmoil 0.7.2's `unstable-fs`, the shim of `std::fs` the
  segment log's files go through under `sim`): what was written is pending, what was synced
  (`sync_data`, `sync_all`) is durable, and a directory entry is durable once its directory
  is synced. A crash drops what is pending, but for the first of a pending write's 512-byte
  blocks the seed keeps (a torn write), and the files whose entry was never synced. So a
  crash after a failed sync leaves a torn final group, and the open's recovery truncates it
  (or keeps its whole records: each is its own batch).
  `crates/storage/tests/sim_disk.rs` (`model_crash`) runs the log alone on that disk, opened,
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
  which the replay test runs beside the first seed). A failing seed prints itself; `PRECOG_SIM_SEED=<seed>` replays it, in a process of
  its own or after other seeds; `PRECOG_SIM_SEEDS=<n>` runs seeds 0 to n - 1.

CI: the `sim` job (`scripts/ci-changes.sh`: a change to the code its nodes run, the cluster,
node, wire, storage or extents crates) runs 8 seeds and the replays, and `sim_disk` at 1,000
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
  (`precog-seal`, joined at once under `sim`) and prepare spares (none under `sim`: a roll makes
  its own) do not run on their own timing; the sim's segments (1 MiB) do not fill. Write
  caching (`flush_delay_ms > 0`) is not run: its deferred fsync is the WAL thread's timer, on
  the machine's clock.
- **The wall clock**: `SystemTime` (`clock::system_now`, `since_epoch`) is the machine's: a
  record's append time (retention, dedup windows, `max_age_ms`), writer logs' epochs. The sim's
  nodes keep clear of what reads it (no retention bound, a dedup window longer than a run).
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

- **The codec's C ABI and wasm FFI (`clients/codec`) under Miri and AddressSanitizer**
  (`nightly.yml`, `codec-unsafe`, run on dispatch as that workflow is): its three tests, which call every `extern "C"` function, the
  property test at 16 cases under Miri (with `-Zmiri-disable-isolation`: the fixture test
  reads and writes files). Checked locally on 2026-11-29 (4 cases): clean under both, and both
  report a `precog_out` read after `precog_encoder_free` that was put in to test them. Not
  verified: the SDKs' side of the ABI (Python's `ctypes`, the TypeScript wasm host), which Miri
  cannot run; the wasm32 build itself, which is not sanitised (ASan runs the x86_64 build of the
  same code).
- **The Rust SDK's public API (`clients/rust`)**: `cargo semver-checks` of it and of the
  `precog-wire` and `precog-extents` it re-exports (published with it), against the PR's base, in
  `rust-client`, when a PR changes one's `src/` or `Cargo.toml` (`scripts/ci-changes.sh`,
  `semver`). Checked locally to fail on a `pub fn` made `pub(crate)` in `clients/rust` and on
  `precog_wire::placement::nodes_of` renamed. Not verified: behaviour
  under an unchanged signature, which is the SDK's own tests'.
- **Dependencies**: `cargo deny check advisories bans licenses sources` (`deny.toml`) on every
  PR: no RustSec advisory, crates.io only; duplicate versions warn. Not verified: the fuzz
  workspaces (`fuzz`, `crates/cluster/fuzz`), outside the workspace.

## Not verified, and why

- **The secret files the tools write** (precog#206, finding 13 and the bare-metal renderer):
  `precog-node init` makes its directory 0700 and each config 0600 whatever the umask, also
  over files that were there (`features/community.feature`), and `deploy/bare-metal/render.py`
  writes each config as a new owner-only file put in place, never through a link, in a
  directory no one else may write to (`smoke.sh`). Both binaries' `init` write through
  `precog_node::node::private_dir` and `private_file` (`props_private`: modes over files that
  were there, a link replaced and not written through); the scenario runs on the Community and
  the Enterprise binary, and the smoke test checks `render.py`.
- **Listeners and the HTTP door's writers under load** (precog#206, findings 22 and 23, the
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
  like a create (precog#206; a deleted tenant's id it keeps, created and deleted again, is not:
  `node::props_entitlement`), under the same tolerance.
- **Enrolment by static config.** A node whose config already lists the larger cluster takes
  the grown list itself (`features/entitlement.feature`, the joining node): the nodes that were
  there refuse it, so the cluster's streams stay where they were. A cluster written larger in
  every node's config from the start is not gated. Until the editions split (docs/OPEN-CORE-PLAN.md,
  steps F to I), a node with no `entitlement` in its config enforces nothing. A build for tests
  without `PRECOG_ENTITLEMENT_KEY` trusts the tests' key; a release build without it trusts
  none, and a node told to go by an entitlement does not start (precog#206:
  `entitlement::props::a_release_built_without_the_vendor_s_key_trusts_none`; the image takes
  the key as a build argument, from the repository variable).

- **Operators' reads and appends in the audit log.** A node sees an operator and a gateway
  as the same unscoped token, and the gateway carries every tenant's requests: the node records
  what that token does to the control plane and to deletes, not what it reads or appends
  (docs/ARCHITECTURE.md, "The audit log"). Named operators' tokens are not built, so there is
  nothing of theirs to model.

- **Retired writer logs across nodes, and their records' growth on disk.** A retired log
  answers every lookup with the frontier it had in RAM (`Retire.tla`, `store::model_dormant`),
  so what a peer, a client or repair sees of it is unchanged and `Replication.tla`'s view of a
  frontier holds as before; no model of several nodes was extended. The records themselves stay
  for good (about 40 B each on disk, read only when a log that is not in RAM is named or a
  stream's logs are listed): bounding them needs a rule for when no peer or writer can name the
  log again, which nothing here gives.

- **Encryption at rest in TLA+, and on a real dm-crypt device.** It is the volume's, with no
  protocol of the node's; the node only checks at its start that its data directory is on a
  dm-crypt device (`node::encrypted_volume`). `node::props_volume` checks that against a
  reference on made-up sysfs trees (stacks of devices, dm-crypt on every path down, on some or
  on none: an aggregate of an encrypted disk and a plain one is not encrypted, precog#206) and that a
  node with `require_encrypted_volume` starts on this machine's volume exactly when it is one;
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
  and under write caching the callers, whose ordering against it is `WalGate.tla`); other
  threads only read through `Reader` (atomics with acquire/release, `RwLock`s, a `Mutex` around the tail cache).
  There is no lock-free protocol for Loom to explore, and the publication order (`next_lsn`
  stored after the entries) is a single release store, covered by
  `readers_see_appends_concurrently_and_hit_the_tail_cache`.
- **Loom for the live feed.** The feed waits on a `tokio::sync::Notify` (registered before it
  checks the store, the documented no-lost-wakeup pattern) and re-reads the store from its
  position on every wake-up; Loom does not model tokio's primitives, and the model above covers
  what the feed computes from the store, at every interleaving of appends with it.
- **The segment cleaner in TLA+** (#28: copy forward, drop, a replacement in between, a crash
  anywhere). Its steps run on one task and the WAL thread; the only concurrent writer of the
  batches it moves is a replacement, and the two are serialised by `Node::clean`, with each
  copy group re-checking what is still retained under it. What it must keep is checked at the
  code instead: `node::props_cleaner` (writes, slow batches, replacements, passes, restarts,
  damaged segments), the failpoint test at every step between copy and drop
  (`a_crash_anywhere_between_copy_and_delete_keeps_every_retained_batch_once`) and
  `props_majority` in `crates/mesh/tests/cluster.rs`. A model of copy, replacement and crash
  interleavings is the next extension of `SegmentLog.tla`.
- **Stream classes' lookup in TLA+.** Which config a stream has is a pure function of its name.
  What classes did add is an interleaving: a read now trims its stream from the reader's task,
  between the cleaner's check and its copy's write (`spec/store/Cleaner.tla`, below; found in
  review, not by the first version of this record, which said no interleaving was new). The
  reads of idle streams past their age limit are example tests in `node::props_classes`, on the
  wall clock: the trim they call is what `store::model_trim` checks.
- **Scoped tokens in TLA+.** Authorization is a pure function of a connection's identity and a
  request, checked once where requests enter; no interleaving of messages or crashes changes
  it. `Replication.tla` already assumes what it enforces (only a node replicates).
- **Metrics and position expiry in TLA+.** Which series a scrape has is a function of one node's
  config and positions; a position expires on each node by the commit's own time and the
  config, with no message between nodes. The one interleaving, a restart that replays an
  expired position from the log, is an operation of the property test.
- **The operating metrics in TLA+, beside copies below target.** Latencies, counters and the
  volume, memory, request and identity gauges are a node's own counters, added where the event
  happens or read at scrape time; no message between nodes and no crash changes what they mean
  (they start at 0 on restart). The OS reads (`du`, `statvfs`, `/proc/self`) are checked by
  example against `du`, `df` and `getrusage`, not modelled. `Batch::kept` is counted by
  `Batch::parse`, which `proto::props` cover: every format round-trips with its count of kept
  events, and mutated or arbitrary bytes never panic. It has no Kani proof, as the mesh's codecs
  have none (above).
- **The append rate in TLA+.** The limiter is one number per token under a lock, advanced by a
  pure function of the append's size and the clock; nodes do not coordinate it (which is its
  stated limit, not an interleaving to check).
- **TLS beyond its configuration.** The handshake, certificate parsing and verification are
  rustls's and are not verified here; what is ours is which side uses TLS, with which roots and
  name, and when a certificate is loaded again, and those are tested by example, not modelled:
  the reload is one lock around a pair and two file times.
- **Chunked events in TLA+ or Kani.** A chunk's tag is one byte and the reassembly is a state
  machine over one writer log's events in sequence order, which the broker already delivers;
  its properties are checked for every input shape by the property tests. No new message, no
  new interleaving.
- **The extents decoder under Kani.** Not attempted. `Decoder::decode` returns anyhow errors
  and builds `Vec`s, and `precog-client` depends on `precog-mesh`: the mesh codecs' experience
  (the next item) is that Kani does not finish such code, and the `kani` job covers
  `precog-storage` only. The property tests, the slow-way reference and the fuzz targets cover
  it instead. A decoder over plain slices with no allocation (what a node would use to check a
  recipe's bounds, ARCH-NEXT step 2) is where a Kani proof would fit.
- **An extents stream's retention.** A trim inside an arena makes the rest of the arena's
  events unreadable (a consumer passes them over, a node answers gone; both are checked).
  That the broker never trims inside an arena, and never stores a recipe it cannot rebuild,
  is the recipe-aware class and is not built: `ExtentsRead.tla` assumes a writer that resets,
  and `MC_read_no_resets` is what a writer that does not costs.
- **`Node::read_event` under concurrent trims at the code.** The model has the interleavings;
  the code's tests trim before the read, not between its store reads (there is no seam to
  stop a read between two of them).
- **The extents producer's failure rule at the code.** `Extents.tla` is the rule; the code's
  side is tested by example on a cluster (a stream deleted under the producer, so its append
  is refused), not by a model test that injects failures into appends at random: the SDK has
  no seam for that, and an append that times out takes 30 seconds.
- **The mesh codecs under Kani.** They are built on `bytes::Bytes` and anyhow errors; even a
  10-byte `Ack::decode` did not finish in 300 s (atomics, vtables and allocation behind them).
  Property tests above cover them instead, at much larger sizes.
- **P or Stateright for the protocol.** TLC finds the counterexamples above in seconds on
  models a page long; a second model closer to the Rust code would mean keeping two models in
  step with no new class of bug in reach. Apalache: the state spaces are small enough for
  explicit checking, so symbolic checking buys nothing yet.
- **The summaries' decoders under Kani** (`summary::decode_stream`, `decode_checkpoint`): mesh
  code, like the codecs above; `summary::props` covers them (round trips, every one-byte flip,
  cut and extension refused, any bytes behind a valid checksum, a number longer than it needs or
  past 64 bits refused). redb itself (its pages, its
  commit) is trusted, as the filesystem is: `a_commit_is_read_back_after_a_reopen` and the crash
  tests (`summary:before_commit`, `summary:after_commit`) exercise it.
- **Dormant streams across nodes in TLA+.** Dormancy is local to a node: a peer's repair wakes
  what it compares (`Inventory.tla` covers what it follows), and `Replication.tla` abstracts a
  node's store as the set of what it holds, which eviction does not change.
- **Index and segment header round trips under Kani.** They need a `File`; their decoders are
  proved panic-free above and the round trips are unit-tested.
- **The node on a current-thread runtime** (`precog-node serve`'s default; `--runtime
  multi-thread` keeps the worker pool). It changes no protocol, format or invariant: the same tasks
  run, on one thread instead of a worker pool, and the WAL thread hands commits back the same
  way. What it needs, that nothing in the node blocks its runtime thread, is a property of the
  code rather than of an interleaving, and is checked by
  `three_nodes_replicate_on_one_current_thread_runtime` in `crates/mesh/tests/cluster.rs` (three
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
- **Kani for the mesh's decoders.** CI runs Kani on `precog-storage` only; `precog-mesh` pulls
  in tokio and rustls, which Kani does not finish. The frame's length check is a pure function
  (`rpc::frame_len_ok`) whose property test covers both limits' edges and any 32-bit length;
  `Batch::parse` is covered by `proto::props` (any bytes under a valid CRC) and both by the
  libFuzzer targets `frame`, `batch` and `wire_round_trip` (Fuzzing, above).
- **The public Rust SDK (`clients/rust`) under the formal-coverage gate.** It is a workspace
  of its own (aperiodic-io/precog-client's crate), outside the one the gate measures. Its wire
  formats, RPC, transport and placement are the node crate's files, byte for byte (CI's
  `rust-client` job compares them), so `proto::props`, `rpc::props` and the rest check them
  there; its own code (the SDK, the testkit) is checked by its model test against a cluster of
  nodes built from the same commit (`model` in `clients/rust/tests/model.rs`, as
  `crates/client/tests/model.rs`) and its example tests, which no gate measures line by line.
  Its copies of the chunking, cursor, control and extents code are copies with the paths
  changed, not checked against the originals.
- **The Go SDK's owner (`clients/go/owned.go`) under the formal-coverage gate** (O4 in
  `docs/OWNED-AND-FORKS.md`). Go has no proptest gate: the formal gate measures
  `clients/{rust,codec}/src` only. The Go owner is a port of the Rust owner
  (`clients/rust/src/owned.rs`, whose `model_owner` is the checked reference), line for line
  in its rules (`best`, `runs`, `runOf`, the floor after a delete, the poisoned owner, `acked`
  told after each acknowledged append). It is checked by unit tests mirroring the Rust props
  (the copy ranking, the log cut, a door's refusal, a node passed over, the refusal decoded and
  the deciding one told, `acked` told, an append without a majority, a fetch that ends at the acknowledged length and a poisoned
  owner's unacknowledged batch not read) against fake nodes over
  TCP, and by `go-client`'s integration test against three real nodes: a takeover with a node
  down holds every acknowledged event at its number, the superseded owner, still running, is
  refused as fenced, and a third owner, with the node that was down back behind, holds them
  all. No model walk drives it: a divergence from the Rust owner in a rule no test reaches
  would not be found.
- **A damaged index entry read after the open** (`Reader::read` allocates the length the entry
  states; `docs/MEMORY.md`, finding 12). Not fixed and not proved here.
