//! Incremental contracts through real executable processes and the owned RustFS.
use super::boundary::writes_storage;
use super::hosts::{
    command, committer_host, host_command, publication, worker_command, worker_sync,
};
use super::incremental_source::{
    doc, envelopes, fixture, fixture_host, fixture_host_at, fixture_on, initial, input,
    many_readers, publish, publish_initial, roots, row_readers, rows, small_groups, source_roots,
    source_rows, source_rows_at,
};
use super::*;
use arrow_array::{Array, StringArray};
use fyrr_core::connector::SyncKind;
use fyrr_core::envelope::{EnvelopePayload, PreparedEnvelope};
use object_store::ObjectStoreExt;
use std::collections::BTreeSet;

#[path = "incremental/admission.rs"]
mod admission;
#[path = "incremental/blocked_sources.rs"]
mod blocked_sources;
#[path = "incremental/chain.rs"]
mod chain;
#[path = "incremental/first_content.rs"]
mod first_content;
#[path = "incremental/held_back.rs"]
mod held_back;
#[path = "incremental/inputs.rs"]
mod inputs;
#[path = "incremental/listings.rs"]
mod listings;
#[path = "incremental/log_reads.rs"]
mod log_reads;
#[path = "incremental/members.rs"]
mod members;
#[path = "incremental/one_commit.rs"]
mod one_commit;
#[path = "incremental/provider_host.rs"]
mod provider_host;
#[path = "incremental/read_parts.rs"]
mod read_parts;
#[path = "incremental/redelivery.rs"]
mod redelivery;
#[path = "incremental/refused_links.rs"]
mod refused_links;
#[path = "incremental/rejection.rs"]
mod rejection;
#[path = "incremental/replay.rs"]
mod replay;
#[path = "incremental/rights.rs"]
mod rights;
#[path = "incremental/schedules.rs"]
mod schedules;
#[path = "incremental/schema.rs"]
mod schema;
#[path = "incremental/steps.rs"]
mod steps;
#[path = "incremental/support.rs"]
mod support;
#[path = "incremental/watermark.rs"]
mod watermark;

use support::{
    Dice, add_source, age, applied_by, assert_prefixes, blocked, change_a, change_cursor,
    content_before_a_refused_one, cursor_of, drop_other_sources, envelope_ids, envelope_objects_of,
    equal_limits, expire, healthy, killed_commit, list_a_in_parts, list_late, listing_envelopes,
    lose_content_cursor, newest_content, observed, observed_writes, one_row_groups, part_shape,
    pending_envelopes, permission_envelopes, put_cursor, put_envelope_of, put_marker,
    put_permission_envelope, resolved, revisions, sync_envelopes, taken_sequences,
};
