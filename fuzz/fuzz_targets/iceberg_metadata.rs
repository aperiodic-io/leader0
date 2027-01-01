#![no_main]
use leader0_export::export::fuzz::iceberg_metadata;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(encoded) = iceberg_metadata(data) {
        iceberg_metadata(&encoded).expect("accepted Iceberg metadata re-encodes consistently");
    }
});
