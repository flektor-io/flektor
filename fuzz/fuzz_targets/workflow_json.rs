#![no_main]

use flektor_fuzz::fuzzing::FuzzEntryPoints;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    assert!(!FuzzEntryPoints::workflow_json(data).is_defect());
});
