//! Any bytes in the files of the node's own store (crates/db), sealed as each file seals them: a
//! commit's frame, a sorted file's block and index, the manifest.
#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|b: &[u8]| leader0_db::fuzz(b));
