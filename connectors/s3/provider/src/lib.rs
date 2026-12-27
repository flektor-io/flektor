#![allow(clippy::duplicate_mod, clippy::module_inception)]

extern crate self as provider_aws_s3;

pub use ::flektor_s3 as connector;

pub mod provider;

pub use provider::*;
