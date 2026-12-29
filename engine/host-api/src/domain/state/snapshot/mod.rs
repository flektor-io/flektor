//! Durable execution snapshot components.
//!
//! The facade preserves the existing `state` reexports while allowing
//! retention policy and execution snapshot concerns to evolve independently.

mod copy_on_write;
mod retention;
mod stream;

mod durable;

pub use copy_on_write::CopyOnWrite;
pub use durable::*;
pub use retention::*;
pub use stream::*;
