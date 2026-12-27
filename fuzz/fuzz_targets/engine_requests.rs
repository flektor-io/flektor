#![no_main]

use flektor_fuzz::fuzzing::FuzzEntryPoints;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    assert!(!FuzzEntryPoints::engine_requests(data).is_defect());
});
