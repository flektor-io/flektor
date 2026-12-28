//! CDC control messages shared by service adapters.
//!
//! The VM service protocol is owned by `flektor-extension-api` and reexported by the SDK.

pub mod cdc;

pub use cdc::{
    CdcControlAction, CdcControlRequest, CdcControlResponse, CdcPosition, CdcProtocolError,
};
