# Guarantees

> **In short**
>
> - What fyrr promises about a write, a read and a storage outage, one
>   statement per row. Each row names the test that holds it as
>   `path::test_name`, or says `No test yet`.
> - A write is acknowledged once the head that readers serve holds it. The
>   head is replaced in one conditional write, so a reader sees a whole
>   publication or the one before it.
> - A `cached` read may lag a write. A `strong` read includes every
>   publication acknowledged before it began, or fails.
> - `scripts/check-docs` checks that every named test exists. It does not
>   run it: the tests run in [`scripts/ci`](../CONTRIBUTING.md#verifying).

A statement here is a promise of the current build. Where a row says `No test
yet`, the behavior is in the code and in the page it links, and nothing holds
it against a change. A later change that adds a guarantee adds its row.

## Durable

A write is **durable** when the head that readers serve holds it.

| Statement | Held by |
| --- | --- |
| A `POST /v1/namespaces/{namespace}/documents` is answered `200` when the head that readers serve holds the request. That does not mean every change applied (a change whose condition is not met is counted in `skipped` and writes nothing), and it does not mean the next read shows it: a `cached` read can still serve the older publication, and only a `strong` read is promised to include it (see [What a read sees](#what-a-read-sees)). A request refused for a document it holds does not create the namespace. | `crates/fyrr/tests/dense_path/write_api.rs::identity_write_api_upserts_searches_fetches_deletes_and_refuses_on_storage` |
| On local storage, what a prepare or a publication references is flushed before it is written. | `crates/fyrr/tests/dense_path/durability_syncs.rs::references_are_synced_before_real_prepare_and_publication` |
| A request answered `200` is never refused later. | No test yet |
| A writer killed at one of the six storage boundaries of [Atomic](#atomic) while it publishes a request sends no answer, and the namespace serves the old head or the whole request. The repeat is `200` and leaves the documents of the request, once each. | `crates/fyrr/tests/dense_path/write_api.rs::identity_write_api_killed_while_it_publishes_converges_when_repeated_on_storage` |
| A `503 outcome_unknown` or `503 unavailable` says nothing about the outcome: the request was published whole, or it was not and will not be, except that one whose publication was under way can still appear. Repeating it applies it again after every request published meanwhile, so a repeat can overwrite a later change to the same IDs. | No test yet |
| While another process holds the namespace lease, a request waits with nothing published. It is answered `200` when the lease is free, and withdrawn with `503 busy` at its deadline, 10 minutes, or with `503 unavailable` when the writer stops: nothing of it is published then, and the data files of its rows are removed beside the answer. | `crates/fyrr/tests/dense_path/write_api.rs::identity_write_api_waits_for_a_lease_that_another_process_holds_on_storage`, `crates/fyrr-writer/src/write_api/execute.rs::a_write_is_withdrawn_at_its_deadline_unless_it_was_begun` |
| A process whose clients write a namespace without a pause leaves its lease to another process that waits for it, after about 10 seconds, whatever the two write to other namespaces meanwhile. | `crates/fyrr/tests/dense_path/write_api.rs::identity_write_api_two_processes_take_turns_on_storage`, `crates/fyrr/tests/dense_path/write_api.rs::identity_write_api_processes_take_turns_beside_their_other_namespaces_on_storage`, `crates/fyrr-writer/src/commit/direct.rs::a_turn_ends_with_a_gap_in_which_a_process_that_waits_tries_again` |
| A write that `writer serve` can publish waits behind at most one maintenance step of its namespace: the one in progress, or one that starts after a round of writes. No further step starts before the write is published. The exceptions: a run that is late (due for an hour) works `writer.maintenance.step_max_duration` first, and a namespace maintained by another process or an admin command keeps its lease until that ends. | `crates/fyrr/tests/dense_path/maintenance/turns.rs::maintenance_lets_a_write_to_its_namespace_pass_after_one_step_on_storage`, `crates/fyrr/tests/dense_path/maintenance/turns.rs::maintenance_lets_a_write_to_another_namespace_pass_after_one_step_on_storage`, `crates/fyrr/tests/dense_path/maintenance/turns.rs::maintenance_lets_a_write_that_adds_an_attribute_pass_after_one_step_on_storage`, `crates/fyrr/tests/dense_path/maintenance/turns.rs::maintenance_lets_every_write_that_waited_pass_before_the_next_step_on_storage`, `crates/fyrr/tests/dense_path/maintenance/turns.rs::maintenance_at_the_timer_lets_a_write_pass_on_storage`, `crates/fyrr/tests/dense_path/maintenance/turns.rs::maintenance_lets_a_write_pass_after_each_part_of_the_cleanup_on_storage`, `crates/fyrr/tests/dense_path/maintenance/turns.rs::maintenance_lets_a_write_pass_at_the_end_of_the_history_on_storage` |
| Steps of the vector and full-text indexes and of compaction are sized to `step_max_duration` by an estimate, but a fragment is rewritten or encoded whole. A merge of any other index is one step over all its segments, and the purge of a document root is one step; both are ended after `step_max_duration`, without a result unless the head was already accepted and only its answer is late. Not bounded by it: building attribute indexes, for the first time or for another analyzer, which is one step over the whole table for all of them together; training a vector model once it runs; permission changes that are published at a boundary and the recovery at the start of a turn; and, each as a whole, the last publication, history, cleanup passes, staging and retention. | `crates/fyrr/tests/dense_path/maintenance.rs::maintenance_merges_no_more_text_than_the_budget_of_a_step_on_storage` (the rows of a full-text step); no test yet for the rest |
| Segments and fragments are bounded while two neighboring fragments fit one step and the merges of the indexes end in theirs; a full-text index keeps about one segment for each 300 MB of its files with the default `step_max_duration`. A late run goes first; a process that stops, or whose steps fail, defers it. | `crates/fyrr/tests/dense_path/maintenance/turns.rs::maintenance_is_not_starved_by_writes_without_a_pause_on_storage`, `crates/fyrr/tests/dense_path/maintenance/turns.rs::maintenance_bounds_two_busy_namespaces_on_storage`, `crates/fyrr/tests/dense_path/maintenance/turns.rs::maintenance_never_done_is_late_by_the_first_publication_on_storage`, `crates/fyrr/tests/dense_path/maintenance/turns.rs::maintenance_of_a_replaced_namespace_has_its_own_age_on_storage` |
| Content deleted from a namespace written through the API leaves every version of it with no further request, while a `writer serve` with the write API and maintenance runs on the deployment: the served version first, and each older version at the first maintenance after it is `writer.purge_window` old and has not been served for an hour. A namespace with a reranker is maintained so only by a `writer serve` with `[namespace.rerank]`; another logs it as `sweep_incomplete`. [When](operations.md#what-a-delete-leaves-and-until-when) is not a hard bound. | `crates/fyrr/tests/dense_path/maintenance/idle.rs::maintenance_of_an_idle_namespace_removes_what_was_deleted_on_storage` |
| `writer serve` maintains a namespace that nobody writes to as its writers published it: its identity and policy stay as they are, and one of connector sources, one whose lease another process holds and one created again since it was found due are left alone: a run ends when its namespace is created again. | `crates/fyrr/tests/dense_path/maintenance/idle.rs::maintenance_of_an_idle_namespace_is_done_by_one_of_two_processes_on_storage`, `crates/fyrr/tests/dense_path/maintenance/idle.rs::maintenance_leaves_an_idle_namespace_of_connector_sources_on_storage`, `crates/fyrr/tests/dense_path/maintenance/idle.rs::maintenance_of_an_idle_namespace_waits_for_no_lease_on_storage`, `crates/fyrr/tests/dense_path/maintenance/idle.rs::maintenance_of_an_idle_namespace_leaves_one_replaced_meanwhile_on_storage` |
| A request for a namespace that is deleted and created again before the request is published is `409 namespace_changed`, and nothing of it is in the new namespace. | `crates/fyrr/tests/dense_path/write_api.rs::identity_write_api_writes_nothing_into_a_namespace_created_again_meanwhile_on_storage` |

## Atomic

One request is published whole or refused whole, and the head is replaced in
one conditional write.

| Statement | Held by |
| --- | --- |
| The same `id` twice in a request is `400 duplicate_id`. | `crates/fyrr/tests/dense_path/write_api.rs::identity_write_api_upserts_searches_fetches_deletes_and_refuses_on_storage` |
| A `delete_where` or `patch_where` that matches more than 10,000 documents refuses the request (`409 rejected`) and changes nothing of it. | `crates/fyrr/tests/dense_path/write_api.rs::identity_write_api_refuses_a_filter_that_matches_too_many_documents_on_storage` |
| The committer tests the condition of a change against the stored document when it applies the change, in the order of publication. A change whose condition holds applies; otherwise it is skipped and counted in `skipped`, the other changes of the request apply, and the answer is still `200`. A missing document meets the condition of an upsert, which creates it; a patch or a delete of it is skipped. The counts are those of the publication that holds the request, whatever a later one writes, with one exception: a change that a later request of the same publication replaces or deletes counts as skipped. | `crates/fyrr/tests/dense_path/write_api.rs::identity_write_api_applies_a_change_only_when_its_condition_holds_on_storage`, `crates/fyrr/tests/dense_path/write_api.rs::identity_write_api_counts_what_its_own_publication_applied_on_storage` |
| A condition does not exclude other requests: every request whose condition holds when it is applied succeeds. Where the first change makes the others' condition false (here `owner` equal to `null`), exactly one of the requests prepared against the same document applies and the others are `200` with `skipped`. | `crates/fyrr/tests/dense_path/write_api.rs::identity_write_api_lets_one_of_many_unpublished_requests_win_its_condition_on_storage` |
| A committer killed at one of six storage boundaries (before a Lance version, a manifest, the serving head or the policy head is written, or after a Lance version or the serving head was written but before the answer came back) leaves the old head, or the whole new publication once the head was written. A rerun publishes exactly one publication. | `crates/fyrr/tests/dense_path/coordination.rs::coordination_crash_boundaries_on_storage` |
| A committer whose lease expired cannot replace the serving head of the committer that holds it. | `crates/fyrr/tests/dense_path/coordination.rs::coordination_stale_publish_preserves_authoritative_head_on_local_storage`, `crates/fyrr/tests/dense_path/coordination.rs::coordination_live_holder_is_busy_then_fenced_after_expiry_on_local_storage` |
| A namespace frozen after a request was accepted and before it was published refuses it: `409 namespace_read_only`, as later writes, and nothing of it is published or stays as a data file. | `crates/fyrr/tests/dense_path/write_api.rs::identity_write_api_freezes_a_namespace_and_refuses_what_it_had_not_published_on_storage` |
| Requests that wait at once for one namespace are published together, in the order they came to the committer. | `crates/fyrr/tests/dense_path/write_api.rs::identity_write_api_publishes_concurrent_writers_together_on_storage` |

## Isolation

There is no transaction across requests: requests are applied in the order
they are published, and the last one wins for an ID. A condition guards one
document against that order.

| Statement | Held by |
| --- | --- |
| A request pins one publication from start to finish; a reader that switches to a newer one keeps the pin of a request in flight. | `crates/fyrr/tests/dense_path/maintenance.rs::maintenance_reader_switch_keeps_inflight_pin_and_evicts_old_mirror_on_local_storage` |

## What a read sees

| Statement | Held by |
| --- | --- |
| A `cached` read (the default) is answered from the version the reader holds, and a publication made a moment ago may not show. When the reader's version check has not found a newer head, the read makes no storage request of its own. | `crates/fyrr/tests/dense_path/storage_budget.rs::a_strong_read_checks_the_head_and_never_answers_from_a_held_view` |
| A `cached` read can cost storage requests: a namespace opened by request path that has served nothing for `reader.version_check_interval` first reads the head and waits for that check ([HTTP JSON API](http-api.md#routes)). | No test yet |
| A `strong` read includes every publication acknowledged before the request began, and reads the head once when it has not moved. | `crates/fyrr/tests/dense_path/storage_budget.rs::a_strong_read_checks_the_head_and_never_answers_from_a_held_view` |
| Until a running reader has switched to a new publication, it answers whole from the one it holds or refuses. It then follows the head: to a new publication, and to a refusal once the namespace is deleted. No fixed time is promised; the test sets the interval to 1 s and waits up to 60 s. | `crates/fyrr/tests/dense_path/mirror_identity.rs::running_reader_with_a_shared_head_check_follows_the_head_within_its_interval` |
| A reader keeps no copy of a stored file whose bytes are not the ones the writer recorded in the content manifest, also when they have the recorded size: warming fails with `storage_unavailable` and reports no warm-ready state. Pages read before warming are not covered. | `crates/fyrr/tests/dense_path/mirror_identity.rs::a_reader_refuses_a_stored_file_the_writer_did_not_write_on_local_storage` |
| A row the caller may not read is never returned. | `crates/fyrr/tests/dense_path/local_storage.rs::local_storage_publishes_and_serves_with_permission_filtering` |
| A deleted document of a `permissions = "sync"` source that comes back, also from an older log that is read again, is readable by nobody until a permissions read published after its delete names its readers ([Deletes and returns](connectors/authoring.md#deletes-and-returns) names what stays the connector's duty). | `crates/fyrr/tests/dense_path/incremental/replay.rs::incremental_a_returned_document_is_not_served_to_its_old_readers_on_storage`, `crates/fyrr/tests/dense_path/incremental/replay.rs::incremental_a_replay_after_a_delete_in_the_log_is_readable_by_nobody_on_storage`, `crates/fyrr/tests/dense_path/incremental/replay.rs::incremental_a_replay_after_a_delete_by_listing_is_readable_by_nobody_on_storage`, `crates/fyrr/tests/dense_path/incremental/replay.rs::incremental_a_purged_document_that_is_gone_returns_hidden_on_storage` |
| When the reader reads a serving head with another identity while a `fetch` (also one with an invalid cursor), a `list_filters`, an `aggregate` or an ordered `search` runs, the request answers `authorization_unavailable` instead of the answer under the old grant. The check compares the head the request reads on entry with the one it reads before it answers: a change of rights that the entry check already reads is not refused, and the request, a count included, answers under the new rights. A request that ends past its deadline or cancelled answers `deadline_exceeded` or `cancelled` when the rights it started under did not change, also when its admission never finished; otherwise `authorization_unavailable`. | `crates/fyrr/tests/dense_path/tools.rs::tools_every_admitted_result_and_error_rechecks_identity_on_storage` |
| Not every error is checked again: some errors after admission, for example an unknown column, are answered without the final permission check. | No test yet |
| A published revocation takes effect when the reader reads the head that holds it ([Reader and writer](reader-writer.md#reader)): at the latest for every request that starts two version check intervals after it was published, also while the version check itself waits for storage. The test sets the interval to 1 s. | `crates/fyrr/tests/dense_path/storage_budget.rs::revoke_binds_a_request_two_intervals_later_while_the_version_check_waits` |
| A publication that takes a reader off a row refuses a running session that is pinned to an older one, until it has switched, although the identity is the same. | `crates/fyrr/tests/dense_path/incremental.rs::incremental_row_revoke_refuses_the_session_pinned_before_it_on_storage` |

## Object storage is unreachable

| Statement | Held by |
| --- | --- |
| A `strong` read whose head cannot be read answers `503 storage_unavailable` with `Retry-After: 1`. It is never answered from the held version; repeating it is safe. | `crates/fyrr/tests/dense_path/storage_budget.rs::a_strong_read_checks_the_head_and_never_answers_from_a_held_view` |
| A stdio reader whose head check finds the serving head gone answers `storage_unavailable` and returns no document text. | `crates/fyrr/tests/dense_path.rs::dense_path_and_namespace_contracts_on_local_storage` |
| A `fetch` whose locator index cannot be read answers `storage_unavailable` and returns no document. | `crates/fyrr/tests/dense_path/tools.rs::tools_fetch_refuses_unreadable_locator_index_on_storage` |
| There is no fixed bound on how long a `cached` read keeps being answered from the held version while storage is unreachable: a removed head can stay cached, and a failed head check can drop it earlier. | No test yet |
| A write while storage is unreachable can be refused, end in `503 unavailable` or `503 outcome_unknown`, or still be answered `200` when its publication completed before the failure. | No test yet |
