//! Throwaway probe for PR #337, dropped after its demonstration run: loops forever on the empty
//! input, to show the fuzz job fails within about a minute and names the input (-timeout=10).
#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.is_empty() {
        loop {
            std::hint::spin_loop();
        }
    }
});
