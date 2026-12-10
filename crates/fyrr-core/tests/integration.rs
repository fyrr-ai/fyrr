//! Every integration test of the `fyrr-core` crate, in one test executable.
#![allow(
    clippy::format_push_string,
    clippy::items_after_statements,
    clippy::semicolon_if_nothing_returned
)]

mod common;
mod config;
mod contracts;
mod generated;
mod mcp;
mod refused;
