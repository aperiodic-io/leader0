// What an S3 store sends back and an operator writes of its endpoint: a list, a
// Content-Range, the dates.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    leader0_object::s3::fuzz(data);
});
