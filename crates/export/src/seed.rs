//! A dedup id's digest: a key hashed by its stream's seed, the stream's name hashed by the node's
//! secret (the Seed model in crates/models/src/seed.rs).

use crate::proto::Batch;

/// A key's digest within its stream.
pub fn digest(stream_seed: u64, key: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64_with_seed(key, stream_seed)
}

/// A stream's seed on this node: its name hashed by the node's secret.
pub fn stream_seed(stream: &str) -> u64 {
    stream_seed_by(secret(), stream)
}

/// A stream's seed under `secret`.
pub fn stream_seed_by(secret: u64, stream: &str) -> u64 {
    xxhash_rust::xxh3::xxh3_64_with_seed(stream.as_bytes(), secret)
}

static SECRET: std::sync::OnceLock<u64> = std::sync::OnceLock::new();

/// This node's dedup secret: drawn at random at its start, held in memory and nowhere else (the
/// Seed model's `secret`). Every digest of a dedup id stays in this node's memory (a replica
/// and a repair record a batch's ids by their own digests of its keys, the window is rebuilt from
/// the log at each start), so no other node needs it, and no producer can compute it. A feature
/// that sends or stores a digest needs a seed shared instead (spec/README.md, Not verified).
pub fn secret() -> u64 {
    use std::hash::BuildHasher;
    *SECRET.get_or_init(|| std::hash::RandomState::new().hash_one(0u8))
}

/// Tests: `secret` is `s` from here, if none was drawn yet (one process holds one, whatever
/// nodes it opens). Whether it was set.
#[cfg(any(test, feature = "test-util"))]
pub fn fix_secret(s: u64) -> bool {
    SECRET.set(s).is_ok()
}

/// The digests of a batch's keyed events, with their positions, by this node's secret
/// (`stream_seed`).
pub fn digests(batch: &Batch) -> Vec<(usize, u64)> {
    let seed = stream_seed(&batch.id.log.stream);
    batch
        .keys()
        .enumerate()
        .filter_map(|(i, k)| Some((i, digest(seed, k?))))
        .collect()
}

/// The node's dedup secret (the Seed model in crates/models/src/seed.rs).
#[cfg(test)]
mod props_seed {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: an id's digest under a public seed (the stream's name) is anyone's to compute,
        /// so a producer can craft two ids of one digest and drop another's event. A node
        /// seeds every stream by a secret of its own, drawn at its start and never sent or
        /// stored: two nodes (or two starts of one) hash the same id in the same stream
        /// differently, one node hashes it the same every time (a retry is met), and none
        /// hashes it as the stream's name alone would.
        #[test]
        fn two_nodes_hash_the_same_id_differently(
            a in any::<u64>(),
            b in any::<u64>(),
            key in prop::collection::vec(any::<u8>(), 1..64),
        ) {
            prop_assume!(a != b);
            let of = |secret| digest(stream_seed_by(secret, "acme/s"), &key);
            prop_assert_eq!(of(a), of(a));
            prop_assert_ne!(of(a), of(b));
            prop_assert_eq!(stream_seed("acme/s"), stream_seed_by(secret(), "acme/s"));
            prop_assert_ne!(stream_seed("acme/s"), xxhash_rust::xxh3::xxh3_64(b"acme/s"));
            prop_assert_ne!(stream_seed("acme/s"), stream_seed("bolt/s"));
        }
    }

    /// The test hook: a secret fixed before the node first draws one, and only then.
    #[test]
    fn a_secret_is_fixed_only_before_it_is_drawn() {
        let fixed = fix_secret(7);
        assert_eq!(secret() == 7, fixed);
        assert!(!fix_secret(8));
        assert_ne!(secret(), 8);
    }
}
