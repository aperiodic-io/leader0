# Golden format corpus

One set of bytes for every format a node or an SDK reads, each with what it reads as. The tests
of each decoder read it, so a format change has to update these files on purpose.

| File | Format | Pinned by | Also read by |
|---|---|---|---|
| `batch.json` | batches: PCB4, PCZ6, PCZ7 | `crates/wire/tests/fixtures.rs` | Go (`TestBatchCorpusReads`), C (`clients/c/tests/test_wire.c`), TypeScript (`clients/typescript/tests/fixtures.test.ts`), Python (`clients/python/tests/test_wire.py`) |
| `record.json` | storage records: PCR1 to PCR3 | `crates/storage/src/record.rs` (`props_fixtures`) | |
| `archive.json` | the archive's chunk (`PCAR`) and pack (`PCAP`), and other versions refused | `crates/node/tests/fixtures.rs` | |
| `wire.json` | frames, control JSON, xxh3, batches as the Go SDK writes them | `crates/cluster/tests/go_fixtures.rs` | Go, C, TypeScript, Python |
| `journal.json` | what a session journal replays as a recorded step | the Python and TypeScript SDKs' tests | |
| `codec.json` | the trace codec's encoded events, through its C ABI | `clients/codec/src/abi.rs` | TypeScript (`clients/typescript/tests/gateway/codec.test.js`), Python (`clients/python/tests/gateway/test_extents.py`), both skipped where the codec is not built (`clients/codec/build.sh`) |
| `fork.json` | a fork's event | `crates/node-agents/tests/agents/go_fixtures.rs` | Go (`TestAForkEventIsTheRustSDKsBytes`) |
| `go_zstd.json` | the Go producer's PCZ7 batches | Go (`TestGoZstdBatchesForRust`) | `go_fixtures.rs`, C, TypeScript, Python |

`batch.json`, `record.json` and `archive.json` are named by format and version (`corpus.rs`
checks them). An entry is never changed, and is removed only when its format is: old bytes must
still read, or be refused loudly (a batch of a format before 4: `clients/conformance/damaged.json`). Each test pins every entry of its file by a digest of its bytes and reading (`PINS`), so
an entry gone, edited, or added without its pin fails the check. Today's encoders must write
exactly the bytes of their entry (for zstd blocks, the same reading). A new format version gets
a new name. `LEADER0_WRITE_FIXTURES=1` adds the new entry and fills in the reading of any entry
that has none yet, such as old bytes pasted in from history; it never rewrites an existing
entry, and the check then names the pin to add. A node reads one archive version, so after an
archive version bump the last version's entries may read as refused, naming their version
(`retired` in `crates/node/tests/fixtures.rs`), unchanged; no other file allows that.
`wire.json` is regenerated whole, as its header says.


The optional `placement` field on a peer's inventory request is internal to repair.
SDKs need no change. The wire crate checks the legacy request bytes in
`a_legacy_inventory_request_round_trips_without_the_placement_extension`.
