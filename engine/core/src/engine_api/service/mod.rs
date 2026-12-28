//! Transport-neutral VM command protocol shared by Core and workflow extensions.

pub mod codec;
pub mod protocol;

pub use codec::{FrameCodec, FrameDecoder};
pub use protocol::*;
