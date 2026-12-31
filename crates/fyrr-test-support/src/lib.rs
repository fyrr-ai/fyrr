//! Test-only helpers shared by core, reader and writer.

#![cfg_attr(
    not(test),
    warn(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::cast_possible_truncation,
        unreachable_pub,
    )
)]
#![cfg_attr(test, allow(clippy::items_after_statements))]

pub mod sim;
pub mod temp;
pub mod testgen;
