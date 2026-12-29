//! Isolated Loom harness that compiles the runtime's synchronization shim and sharded map.

mod core_runtime;

use core_runtime::sync;
#[cfg(all(test, loom))]
mod delivery_slot;
#[cfg(all(test, loom))]
mod membership;
#[cfg(all(test, loom))]
mod volatile_entry;
#[cfg(all(test, loom))]
mod volatile_job_queue;
