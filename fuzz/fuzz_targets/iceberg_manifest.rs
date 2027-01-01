#![no_main]
use leader0_export::export::fuzz::{iceberg_manifest, iceberg_manifest_list};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(encoded) = iceberg_manifest_list(data) {
        iceberg_manifest_list(&encoded)
            .expect("an accepted Iceberg manifest list re-encodes consistently");
    }
    if let Ok(encoded) = iceberg_manifest(data) {
        iceberg_manifest(&encoded).expect("an accepted Iceberg manifest re-encodes consistently");
    }
});
