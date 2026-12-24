//! A node's own key (`NodeConfig::node_key`) and the hello it signs with it: Ed25519, both keys as
//! 64 hex digits. The NodeKeys model: `crates/models/src/node_keys.rs`.

use anyhow::{Context, Result};
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};

/// What `from` signs to dial `to` (rules `of_id`, `names_target`: a node shown it cannot pass it
/// on to another).
fn says(from: u32, to: u32) -> Vec<u8> {
    let mut m = b"leader0 peer hello 1".to_vec();
    m.extend(from.to_le_bytes());
    m.extend(to.to_le_bytes());
    m
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

/// `N` bytes of lower-case hex, and nothing else: one key has one spelling.
fn unhex<const N: usize>(s: &str) -> Option<[u8; N]> {
    let digit = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    let (pairs, rest) = s.as_bytes().as_chunks::<2>();
    if pairs.len() != N || !rest.is_empty() {
        return None;
    }
    let mut out = [0; N];
    for (o, [hi, lo]) in out.iter_mut().zip(pairs) {
        *o = digit(*hi)? << 4 | digit(*lo)?;
    }
    Some(out)
}

/// A public key as a list of nodes writes it (`Rules::keys`).
pub fn public(s: &str) -> Result<[u8; 32]> {
    unhex(s).context("a node's public key is 64 lower-case hex digits")
}

/// A node's key pair.
pub struct NodeKey(Ed25519KeyPair);

impl NodeKey {
    pub fn parse(s: &str) -> Result<NodeKey> {
        let seed: [u8; 32] = unhex(s).context("node_key is not 64 lower-case hex digits")?;
        let pair = Ed25519KeyPair::from_seed_unchecked(&seed);
        Ok(NodeKey(pair.ok().context("node_key is no key")?))
    }

    /// A new one, as `node_key` writes it.
    pub fn generate() -> Result<String> {
        let seed = ring::rand::generate::<[u8; 32]>(&ring::rand::SystemRandom::new());
        Ok(hex(&seed.ok().context("no randomness")?.expose()))
    }

    pub fn public(&self) -> String {
        hex(self.0.public_key().as_ref())
    }

    /// Node `from`'s hello to node `to`, signed.
    pub fn sign(&self, from: u32, to: u32) -> String {
        hex(self.0.sign(&says(from, to)).as_ref())
    }
}

/// Whether `signed` is `sign(from, to)` by the key whose public half is `key`.
pub fn signed_by(key: &[u8; 32], from: u32, to: u32, signed: &str) -> bool {
    let Some(sig) = unhex::<64>(signed) else {
        return false;
    };
    let key = UnparsedPublicKey::new(&ED25519, key);
    key.verify(&says(from, to), &sig).is_ok()
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why (NodeKeys, `of_id`, `names_target`): a hello is the node's alone, for one node
        /// alone: another's key, id or target, or a damaged signature, is refused.
        #[test]
        fn a_signed_hello_is_taken_for_its_key_its_node_and_its_target_only(
            seed: [u8; 32], other: [u8; 32], from in 0u32..64, to in 0u32..64, off in 1u32..64,
            at in 0usize..128, junk in ".{0,140}",
        ) {
            let k = NodeKey::parse(&hex(&seed)).unwrap();
            let key = public(&k.public()).unwrap();
            let s = k.sign(from, to);
            prop_assert!(signed_by(&key, from, to, &s));
            prop_assert!(!signed_by(&key, from + off, to, &s));
            prop_assert!(!signed_by(&key, from, to + off, &s));
            if other != seed {
                let o = NodeKey::parse(&hex(&other)).unwrap();
                prop_assert!(!signed_by(&public(&o.public()).unwrap(), from, to, &s));
            }
            let mut bad = s.clone().into_bytes();
            bad[at] = if bad[at] == b'0' { b'1' } else { b'0' };
            prop_assert!(!signed_by(&key, from, to, std::str::from_utf8(&bad).unwrap()));
            prop_assert!(!signed_by(&key, from, to, &junk));
        }

        /// Why: a key has one spelling, or one node's key could be listed as two nodes'.
        #[test]
        fn a_key_reads_back_and_no_other_spelling_of_it_is_taken(b: [u8; 32], cut in 0usize..64) {
            let s = hex(&b);
            prop_assert_eq!(public(&s).unwrap(), b);
            prop_assert!(public(&s[..cut]).is_err());
            for more in ["0", "00"] {
                prop_assert!(public(&(s.clone() + more)).is_err());
            }
            let upper = s.to_uppercase();
            prop_assert!(upper == s || public(&upper).is_err());
        }
    }

    /// Why: `node-key` gives each node its own.
    #[test]
    fn a_generated_key_parses_and_is_new_each_time() {
        let (a, b) = (NodeKey::generate().unwrap(), NodeKey::generate().unwrap());
        assert_ne!(a, b);
        assert_ne!(
            NodeKey::parse(&a).unwrap().public(),
            NodeKey::parse(&b).unwrap().public()
        );
        assert!(NodeKey::parse("short").is_err());
    }
}
