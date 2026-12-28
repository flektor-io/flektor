use std::env;
use std::error::Error;
use std::fs;
use std::io::{Error as IoError, ErrorKind};
use std::path::Path;

use dhat::Profiler;

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

/// Keeps the allocation profiler active for one benchmark process.
#[must_use]
pub(crate) struct AllocationProfiler {
    _profiler: Profiler,
}

impl AllocationProfiler {
    pub(crate) fn start() -> Result<Self, Box<dyn Error>> {
        let output = env::var_os("FLEKTOR_DHAT_OUTPUT").ok_or_else(|| {
            IoError::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_DHAT_OUTPUT is required when allocation profiling is enabled",
            )
        })?;
        let path = Path::new(&output);
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        Ok(Self {
            _profiler: Profiler::builder().file_name(path).build(),
        })
    }
}
