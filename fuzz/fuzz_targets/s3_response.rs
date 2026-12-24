#![no_main]
//! What an object store (or anything between it and a node) answers, read as a response.

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    leader0_object::http::fuzz(data);
});
