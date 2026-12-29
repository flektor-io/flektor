#![allow(clippy::duplicate_mod, clippy::module_inception)]

extern crate self as provider_http;

pub(crate) use ::flektor_http as connector;

pub mod provider;

pub use provider::*;
