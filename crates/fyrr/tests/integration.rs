//! Every integration test of the `fyrr` crate, in one test executable.
#![allow(
    clippy::assigning_clones,
    clippy::format_push_string,
    clippy::items_after_statements,
    clippy::map_unwrap_or,
    clippy::semicolon_if_nothing_returned
)]

mod cli;
mod common;
mod dense_path;
mod privacy;
mod writer_provider;
