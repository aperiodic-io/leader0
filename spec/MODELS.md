# How we check our protocol models

Most of Leader0's hard bugs would be interleavings: a crash between two steps, a message sent
twice, a list of nodes that changes while a write is in flight. Tests run a few such orders. A
model checker runs every one of them, on a small model of the protocol. Our models are in
[`crates/models`](../crates/models), written in Rust beside the code they describe. What each one
covers, to what bound, is in [spec/README.md](README.md). This page says how they work and what a
pass means.

## Run them

```sh
cargo run --release --locked -p leader0-models -- pr                 # every config CI runs
cargo run --release --locked -p leader0-models -- pr storage/MC_roll # those whose name holds this
cargo run --release --locked -p leader0-models -- nightly mesh/      # the bigger bounds, by hand
```

It needs a Rust toolchain and nothing else. With `MODELS_CACHE_DIR` set, a config that passed is
not run again until its model, the checker, a dependency or the toolchain changes. `SHARD=0/3` runs
every third config. CI runs `pr` on each pull request that touches a model
([`models.yml`](../.github/workflows/models.yml)).

## What a model is

A model has a state, the steps the protocol and its surroundings can take, and invariants: what
must be true in every state.

- **The state** is what matters of the nodes, disks and messages, cut down to a few nodes and a
  few batches. A batch is a bit, not bytes.
- **The steps** include everything that goes wrong: a node loses power, a message is lost or comes
  twice, an fsync fails, retention takes a segment. Any step may come at any time it is possible.
- **The invariants** say what we promise. An acknowledged batch is on enough disks that still
  exist. No reader is told a stream ends before it does.

The checker starts from the first state and takes every step from every state it reaches, until
there are no new ones. It checks each invariant in each state. A few models also have a promise
about what happens in the end, such as "the stream is back on three nodes": there the checker
looks for a run that goes on for ever without keeping it.

## Most configs must fail

A model that passes proves little by itself: it may be too weak to show the bug. So each rule of a
design has a switch, and for each switch there is a config that turns the rule off and names the
invariant that must then break. If the checker does not find that violation, the config fails and
so does CI. Of about 1,100 configs in `pr`, about 750 are of this kind. A config that does not end
as it should prints the run that led there, a state a line.

For example, a log's segment must be in its directory on disk before the log relies on it.
`MC_roll` has every rule on. `MC_roll_nodirsync` leaves out the fsync of the directory:

```
ok    storage/MC_roll (SegmentRoll): 166 distinct states, 0.00s
ok    storage/MC_roll_nodirsync (SegmentRoll): violates OpensAfterAnyCrash as expected (0.00s)
```

The second line says the fsync is needed, and what for. It also keeps the design honest: a rule
whose switch breaks nothing is either not needed, or the model does not cover it yet.

A bug a model finds stays as such a config, with the old behaviour, next to the fix.

## From the model to the code

We write the model before the protocol. The model's comments name the function each step stands
for, and the code's comments name the rule each check keeps. That link is read by people, not
proved, so the code also gets tests of its own: random runs of the real code, compared after every
step with a simple reference that takes the same steps. Kani proves decoders of bytes from disk
and network where it finishes, and acceptance scenarios kill and restart real nodes.

## What a pass does not say

- **It holds at the bound only.** Three nodes and two batches, say. Many protocol bugs show at such
  sizes, but nothing proves that a bigger one has none. spec/README.md gives each config's bound.
- **It is about the model.** What the model leaves out, it cannot find. spec/README.md
  says what that is, model by model.
- **States are told apart by a 128-bit fingerprint.** Two different states with one fingerprint
  would hide what follows the second. At 33 million states the chance is about 1 in 10^24.
- **Alike nodes are counted once.** Where two nodes play the same part, states that differ only by
  swapping them are checked as one. That relies on the model saying correctly which are alike.
