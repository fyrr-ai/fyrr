# Guarantees

> **In short**
>
> - **A write answered `200` is stored and published.** fyrr never refuses it later.
> - **A write is all or nothing.** Readers see the whole request or none of it.
> - **A normal read can be a moment behind.** Ask for a `strong` read when it must include
>   the latest writes.
> - **Nobody gets a document that they may not read.** When a commit has published that a
>   right is gone, it ends within two version checks of the reader, 60 s by default. A right
>   that ends at a source must first be read there.
> - **When object storage is down, fyrr refuses or uses a recent copy.** It never presents
>   an old answer as a `strong` one.

Each table has one promise in a row, and the test that proves it. `No test yet` means that
the code behaves so, but no test would notice if that changed. The limits and exceptions of
a promise are below its table.

A *version* on this page is one [publication](architecture.md#terms) of the namespace.
The *head* is the small object in storage that names the current version.

## When a write is durable

A write is **durable** when the head names a version that holds it. The writer answers
only then.

| Statement | Held by |
| --- | --- |
| `200` from `POST /v1/namespaces/{namespace}/documents` means that the current version holds the request. A request refused because of one of its documents does not create the namespace. | [test](../crates/fyrr/tests/dense_path/write_api/documents.rs "identity_write_api_upserts_searches_fetches_deletes_and_refuses_on_storage") |
| A request answered `200` is never refused later. | No test yet |
| On local storage, the writer flushes files to disk before anything refers to them. | [test](../crates/fyrr/tests/dense_path/durability_syncs.rs "references_are_synced_before_real_prepare_and_publication") |

`200` does not mean two things:

- **Not every change was applied.** A change whose condition is not met writes nothing.
  The answer counts it in `skipped`.
- **Not every reader shows it yet.** A `cached` read can still use the version before.
  Only a [`strong` read](#what-a-read-sees) is sure to include the write.

## When the answer to a write is lost

| Statement | Held by |
| --- | --- |
| A writer that is killed while it publishes sends no answer. The namespace has the old version or the whole request, and repeating the request leaves each document once. | [test](../crates/fyrr/tests/dense_path/write_api/lost_answers.rs "identity_write_api_killed_while_it_publishes_converges_when_repeated_on_storage") |
| `503 outcome_unknown` and `503 unavailable` do not say what happened. The request may be published, may still appear, or may never apply. | No test yet |
| When the reply of storage is lost for writes that were published together and all skipped, a stored idempotency key confirms only its own request. After a restart, a retry gets the stored counts, or is refused if its key has expired. | [test](../crates/fyrr/tests/dense_path/write_api/lost_answers.rs "identity_write_api_a_lost_answer_out_of_the_history_is_unknown_on_storage") |
| When the reply of storage is lost and the namespace is deleted before the writer can check, the answer is `503 outcome_unknown`. A namespace created again under the name is empty. | [test](../crates/fyrr/tests/dense_path/write_api/lost_answers.rs "identity_write_api_answers_from_a_publication_whose_answer_was_lost_on_storage") |

**Make writes safe to repeat.** Send an [idempotency key](http-write.md#retrying-a-write).
Without one, a repeated request is a new write, and can overwrite changes that others made
to the same documents since. When all writes of a publication were skipped, one without a
key, or one whose key is no longer stored, can get `503 outcome_unknown`.

## All or nothing

fyrr publishes a request whole or refuses it whole.

| Statement | Held by |
| --- | --- |
| A writer that is killed while it publishes leaves the old version or the whole new one. The next run publishes the work exactly once. | [test](../crates/fyrr/tests/dense_path/coordination.rs "coordination_crash_boundaries_on_storage") |
| A writer whose [lease](architecture.md#terms) has expired cannot replace the version of the writer that holds it. | [test 1](../crates/fyrr/tests/dense_path/coordination.rs "coordination_stale_publish_preserves_authoritative_head_on_local_storage"), [2](../crates/fyrr/tests/dense_path/coordination.rs "coordination_live_holder_is_busy_then_fenced_after_expiry_on_local_storage") |
| On an S3 storage that ignores `If-None-Match: *` or `If-Match` on PUT, no namespace can be created, and none can be copied there. The command fails with `conditional_put_unsupported`, and no serving head is written. | [test 1](../crates/fyrr/tests/dense_path/namespace_copy.rs "a_store_without_conditional_put_gets_no_namespace_on_real_s3"), [2](../crates/fyrr-storage/src/conditional.rs "put_probe_tells_an_unsuitable_store_from_a_busy_one") |
| Requests that wait for a namespace in one writer at the same time are published together, up to the [size of a group](reader-writer.md#the-size-of-a-group). Those that touch the same document keep the order in which they came. | [test](../crates/fyrr/tests/dense_path/write_api/concurrent_writes.rs "identity_write_api_publishes_concurrent_writers_together_on_storage") |
| The same `id` twice in a request is refused with `400 duplicate_id`. | [test](../crates/fyrr/tests/dense_path/write_api/documents.rs "identity_write_api_upserts_searches_fetches_deletes_and_refuses_on_storage") |
| A `delete_where` or `patch_where` that matches more than 10,000 documents is refused with `409 rejected`. The request changes nothing. | [test](../crates/fyrr/tests/dense_path/write_api/filters_and_conditions.rs "identity_write_api_refuses_a_filter_that_matches_too_many_documents_on_storage") |
| Each filter reports how many documents it matched, also zero. The counts stay right after a lost reply, even if somebody changed the documents since. | [test 1](../crates/fyrr/tests/dense_path/write_api/filters_and_conditions.rs "identity_write_api_deletes_and_patches_the_documents_that_match_a_filter_on_storage"), [2](../crates/fyrr/tests/dense_path/write_api/lost_answers.rs "identity_write_api_counts_what_its_own_publication_applied_on_storage") |
| A change with a condition applies only if the stored document meets the condition at that moment. Otherwise it is skipped, the rest of the request applies, and the answer is `200`. | [test 1](../crates/fyrr/tests/dense_path/write_api/filters_and_conditions.rs "identity_write_api_applies_a_change_only_when_its_condition_holds_on_storage"), [2](../crates/fyrr/tests/dense_path/write_api/lost_answers.rs "identity_write_api_counts_what_its_own_publication_applied_on_storage") |
| A [versioned delete](http-write.md#versioned-deletes-needs-v030) and its version are published together. Until expiry, the same version or an older one cannot recreate the document through that condition. | [test 1](../crates/fyrr/tests/dense_path/write_api/filters_and_conditions.rs "identity_write_api_applies_a_change_only_when_its_condition_holds_on_storage"), [2](../crates/fyrr/tests/dense_path/write_api/lost_answers.rs "identity_write_api_killed_while_it_publishes_converges_when_repeated_on_storage") |
| When many requests compete with the same condition, and the first change makes it false, exactly one applies. The others get `200` with `skipped`. | [test](../crates/fyrr/tests/dense_path/write_api/filters_and_conditions.rs "identity_write_api_lets_one_of_many_unpublished_requests_win_its_condition_on_storage") |
| A request that was accepted but not published when the namespace is frozen is refused with `409 namespace_read_only`. Nothing of it stays, not even a data file. | [test](../crates/fyrr/tests/dense_path/write_api/namespace_lifecycle.rs "identity_write_api_freezes_a_namespace_and_refuses_what_it_had_not_published_on_storage") |
| A request is refused with `409 namespace_changed` when the namespace was deleted and created again before the publication. Nothing of it reaches the new namespace. | [test](../crates/fyrr/tests/dense_path/write_api/namespace_lifecycle.rs "identity_write_api_writes_nothing_into_a_namespace_created_again_meanwhile_on_storage") |

There is no transaction across requests. fyrr applies them in the order in which it
publishes them, and the last one wins for an ID. Use a
[condition](http-write.md#conditions) to protect a document from that order.

**Conditions:**

- **A missing document** meets the condition of an upsert unless a versioned delete
  still guards it. A patch is skipped. Only a versioned delete can record a new
  version for a missing document.
- **A condition is no lock.** Every request whose condition holds when it is applied
  succeeds. Only one succeeds if the change makes the condition false for the others. For
  example, the condition is that `owner` is `null`, and the change sets it.

**Counts:**

- Filters are counted before the changes by ID. The count of `patch_where` leaves out what
  `delete_where` matched.
- Later publications do not change the counts of a request. One case differs: a patch
  or a change with a condition counts as skipped when a later request in the same
  publication replaces or deletes it.

**The tests kill the writer at six steps:** right before it writes a
[Lance](architecture.md#terms) version, a manifest, the head, or the head of a change of
rights alone, and after a Lance version or the head was written, before the reply arrives.

## How long a write waits

A write can wait for another process or for maintenance of its namespace.

| Statement | Held by |
| --- | --- |
| While another process holds the namespace, a request waits up to 10 minutes. It then gets `503 busy`, or `503 unavailable` if the writer stops, and nothing of it is published or kept. | [test 1](../crates/fyrr/tests/dense_path/write_api/leases.rs "identity_write_api_waits_for_a_lease_that_another_process_holds_on_storage"), [2](../crates/fyrr-writer/src/write_api/execute.rs "a_write_is_withdrawn_at_its_deadline_unless_it_was_begun") |
| A process with writes that never pause lets another waiting process in after about 10 seconds, whatever both write to other namespaces. | [test 1](../crates/fyrr/tests/dense_path/write_api/leases.rs "identity_write_api_two_processes_take_turns_on_storage"), [2](../crates/fyrr/tests/dense_path/write_api/leases.rs "identity_write_api_processes_take_turns_beside_their_other_namespaces_on_storage"), [3](../crates/fyrr-writer/src/commit/direct.rs "a_turn_ends_with_a_gap_in_which_a_process_that_waits_tries_again") |
| A write that `writer serve` can publish waits for at most one maintenance step of its namespace. | [test 1](../crates/fyrr/tests/dense_path/maintenance/turns.rs "maintenance_lets_a_write_to_its_namespace_pass_after_one_step_on_storage"), [2](../crates/fyrr/tests/dense_path/maintenance/turns.rs "maintenance_does_not_hold_a_write_to_another_namespace_on_storage"), [3](../crates/fyrr/tests/dense_path/maintenance/turns.rs "maintenance_lets_a_write_that_adds_an_attribute_pass_after_one_step_on_storage"), [4](../crates/fyrr/tests/dense_path/maintenance/turns.rs "maintenance_lets_every_write_that_waited_pass_before_the_next_step_on_storage"), [5](../crates/fyrr/tests/dense_path/maintenance/turns.rs "maintenance_at_the_timer_lets_a_write_pass_on_storage"), [6](../crates/fyrr/tests/dense_path/maintenance/turns.rs "maintenance_lets_a_write_pass_after_each_part_of_the_cleanup_on_storage"), [7](../crates/fyrr/tests/dense_path/maintenance/turns.rs "maintenance_lets_a_write_pass_at_the_end_of_the_history_on_storage") |
| Maintenance steps are sized to end within `writer.maintenance.step_max_duration`, with the exceptions below. | [test 1](../crates/fyrr/tests/dense_path/maintenance.rs "maintenance_merges_no_more_text_than_the_budget_of_a_step_on_storage") (the rows of a full-text step), [2](../crates/fyrr/tests/dense_path/maintenance/turns.rs "maintenance_lets_every_write_that_waited_pass_before_the_next_step_on_storage") (the other indexes of a small namespace in one step); no test yet for the rest |
| Maintenance keeps up under constant writes, so the number of index segments and data fragments stays bounded. | [test 1](../crates/fyrr/tests/dense_path/maintenance/turns.rs "maintenance_is_not_starved_by_writes_without_a_pause_on_storage"), [2](../crates/fyrr/tests/dense_path/maintenance/turns.rs "maintenance_bounds_two_busy_namespaces_on_storage"), [3](../crates/fyrr/tests/dense_path/maintenance/turns.rs "maintenance_never_done_is_late_by_the_first_publication_on_storage"), [4](../crates/fyrr/tests/dense_path/maintenance/turns.rs "maintenance_of_a_replaced_namespace_has_its_own_age_on_storage") |

The one step is the step that is running, or one that starts after a round of writes. No other
step starts before the write is published.

**Exceptions to one step:**

- **Late maintenance goes first.** When a run has been due for an hour, it ignores waiting
  writes for half a `writer.maintenance.step_max_duration` or 30 seconds, whichever is
  shorter. It then lets a write pass after the step that is running.
- **Another process or an admin command** that maintains the namespace keeps it until it
  is done.

**How long a step takes:** [Operations](operations.md#how-long-a-step-takes) lists the steps
that are stopped after `step_max_duration` and those that it does not limit.
[The order of a run](operations.md#the-order-of-a-run) says what keeps the number of segments
and fragments bounded.

[Maintenance and waiting writes](operations.md#maintenance-and-waiting-writes) explains how
to shorten the wait.

## Deleted content and namespaces

| Statement | Held by |
| --- | --- |
| Deleted content leaves every stored version without another request, in a namespace written through the API while `writer serve` maintains it. | [test](../crates/fyrr/tests/dense_path/maintenance/idle.rs "maintenance_of_an_idle_namespace_removes_what_was_deleted_on_storage") |
| `writer serve` also maintains namespaces that nobody writes to. It leaves their identity and policy as they are. | [test 1](../crates/fyrr/tests/dense_path/maintenance/idle.rs "maintenance_of_an_idle_namespace_is_done_by_one_of_two_processes_on_storage"), [2](../crates/fyrr/tests/dense_path/maintenance/idle.rs "maintenance_leaves_an_idle_namespace_of_connector_sources_on_storage"), [3](../crates/fyrr/tests/dense_path/maintenance/idle.rs "maintenance_of_an_idle_namespace_waits_for_no_lease_on_storage"), [4](../crates/fyrr/tests/dense_path/maintenance/idle.rs "maintenance_of_an_idle_namespace_leaves_one_replaced_meanwhile_on_storage") |
| Deleting a namespace a second time continues an interrupted deletion. The interrupted one, if it still runs, does not touch a namespace created again under the same name. | [test 1](../crates/fyrr-writer/src/commit/namespace.rs "a_stalled_batch_is_not_sent_once_the_name_is_used_again"), [2](../crates/fyrr-writer/src/commit/namespace.rs "a_second_deletion_takes_the_fence_from_the_first"), [3](../crates/fyrr/tests/dense_path/namespace_delete.rs "interrupted_delete_finishes_when_run_again_on_local_storage") |
| When a second `namespace copy` takes over an expired one, the first stops with `lease_lost` and publishes nothing. | [test](../crates/fyrr/tests/dense_path/namespace_copy.rs "an_expired_copy_cannot_publish_after_takeover_on_local_storage") |

**When deleted content is gone:**

- Maintenance removes it from the current version first. It removes each older version when
  that version is `writer.purge_window` old and has not been served for an hour.
- A [temporary file](operations.md#temporary-files) of a sync or a write can hold it longer,
  until the first maintenance after the file is 7 days old.
- This has [no hard bound](operations.md#what-a-delete-leaves-and-until-when). `writer
  serve` must run with the write API and maintenance on.
- A namespace with a reranker needs a `writer serve` that has `[namespace.rerank]`. Another
  one skips it and logs `sweep_incomplete`.

**Idle namespaces that `writer serve` leaves alone:** those of connector sources, those
that another process holds, and those that were created again since the check. A run ends
when its namespace is created again.

**A new delete request deletes whatever has the name at that moment**, also a namespace that
was created again. If the answer to a delete was lost, check that nobody has created the
namespace again before you repeat the request.

**Deleting twice:** only the latest deletion goes on. An older one stops at its next check,
and sends no delete later than half a lease lifetime after a check. One case is not
covered: storage that carries out a delete request later than half a lease lifetime after
it was sent.

## What a read sees

| Statement | Held by |
| --- | --- |
| A `cached` read, the default, uses the version that the reader holds. It can miss a write from a moment ago, and usually makes no storage request to look for one. | [test](../crates/fyrr/tests/dense_path/storage_budget/version_checks.rs "a_strong_read_checks_the_head_and_never_answers_from_a_held_view") |
| The first `cached` read after a quiet time waits for a check of the head. This holds for a namespace opened by its request path that served nothing for `reader.version_check_interval`. | [test](../crates/fyrr/tests/dense_path/storage_budget/prewarm.rs "an_http_reader_with_api_keys_reads_them_once_per_version_check") |
| A `strong` read includes every write that was acknowledged before it began. It reads the head once if nothing has changed. | [test](../crates/fyrr/tests/dense_path/storage_budget/version_checks.rs "a_strong_read_checks_the_head_and_never_answers_from_a_held_view") |
| A reader answers from one whole version, or refuses. It never mixes two, and it follows the head to a new version or to the deletion of the namespace. | [test](../crates/fyrr/tests/dense_path/mirror_identity.rs "running_reader_with_a_shared_head_check_follows_the_head_within_its_interval") |
| A running request keeps its version until it ends. Once a newer version is known, the reader refuses to deliver a tool result or a `report` from one that is `writer.purge_window` old. | [test](../crates/fyrr/tests/dense_path/maintenance.rs "maintenance_reader_switch_keeps_inflight_pin_and_evicts_old_mirror_on_local_storage") |

- **No fixed time is promised** for a running reader to show a new version.
- **The current version has no age limit.** The limit of the last row starts when the
  reader has seen a newer head, also before it switches
  ([Reader refresh](operations.md#reader-refresh)).
- [Consistency](http-search.md#consistency) shows how to ask for a `strong` read.

## Who may read what

| Statement | Held by |
| --- | --- |
| fyrr never returns a row that the caller may not read. | [test](../crates/fyrr/tests/dense_path/local_storage.rs "local_storage_publishes_and_serves_with_permission_filtering") |
| Scores and the near words of `query_fuzziness` take all records into account, also those the caller may not read. They can show that a word occurs in the namespace. | [test](../crates/fyrr/tests/dense_path/write_api_query.rs "identity_write_api_gives_near_word_places_of_ungranted_documents_to_granted_ones_on_storage") |
| A right that you take away ends for every request that starts two version check intervals after its publication, or later. | [test](../crates/fyrr/tests/dense_path/storage_budget/version_checks.rs "revoke_binds_a_request_two_intervals_later_while_the_version_check_waits") |
| A session on an older version is refused when a newer one took a reader off a row. It works again when the reader has switched. | [test](../crates/fyrr/tests/dense_path/incremental/rights.rs "incremental_row_revoke_refuses_the_session_pinned_before_it_on_storage") |
| A document of a `permissions = "sync"` source that was deleted and comes back is readable by nobody at first. A permissions read published after the delete must name its readers. | [test 1](../crates/fyrr/tests/dense_path/incremental/replay.rs "incremental_a_returned_document_is_not_served_to_its_old_readers_on_storage"), [2](../crates/fyrr/tests/dense_path/incremental/replay.rs "incremental_a_replay_after_a_delete_in_the_log_is_readable_by_nobody_on_storage"), [3](../crates/fyrr/tests/dense_path/incremental/replay.rs "incremental_a_replay_after_a_delete_by_listing_is_readable_by_nobody_on_storage"), [4](../crates/fyrr/tests/dense_path/incremental/replay.rs "incremental_a_purged_document_that_is_gone_returns_hidden_on_storage") |
| When rights change while a request runs, it answers `authorization_unavailable` and not the result under the old rights. | [test 1](../crates/fyrr/tests/dense_path/tools.rs "tools_every_admitted_result_and_error_rechecks_identity_on_storage"), [2](../crates/fyrr-reader/src/serve/tests/embedding.rs "a_slow_cleanup_after_a_deadline_answers_deadline_exceeded_on_storage"), [3](../crates/fyrr-reader/src/http/scheduler_tests.rs "a_first_admission_past_the_deadline_answers_deadline_exceeded_on_storage"), [4](../crates/fyrr-reader/src/serve/tests/embedding.rs "a_policy_change_before_a_cancellation_refuses_the_request_on_storage") |
| The reader checks the caller's rights once more right before it hands over a result. This includes errors that could reveal how many rows match, such as `scan_limit_exceeded`. | [test 1](../crates/fyrr-reader/src/serve/tests/embedding.rs "a_policy_change_before_a_cancellation_refuses_the_request_on_storage"), [2](../crates/fyrr-reader/src/serve/request.rs "completion_hook_rechecks_api_key_grant_right_before_reply_send") |

**What scores reveal:** the hits, their order and their scores can hint at a word in a
document that the caller may not read. They never hold its text or its ID. See
[Score statistics](security.md#score-statistics).

**When a revocation takes effect:** the reader must read the head that holds it
([Reader and writer](reader-writer.md#reader)). The bound of two intervals holds even
while the version check waits for storage.

**Documents that return** can also come from an old log that a connector reads again.
[Deletes and returns](connectors/authoring.md#deletes-and-returns) says what the connector
must do.

**A change of rights during a request:**

- This holds for every tool, for `report` and for `recall`. The first test covers `fetch`,
  also with an invalid cursor, `list_filters`, `aggregate` and an ordered `search`.
- The reader compares the head at the start of the request with the head before the answer.
  A change that was already there at the start is no reason to refuse. The answer, also a
  count, then follows the new rights. A `strong` search that began before its
  version check had ended can also run again under the new rights, and is then not refused.
- **A request that runs out of time** answers `deadline_exceeded`, even if the rights
  changed meanwhile.
- **A cancelled request** answers `cancelled` if the rights did not change, even if it never
  got past admission. Otherwise it answers `authorization_unavailable`.

**The last check before a result:**

- If the access token of an HTTP caller has expired, or the API key no longer allows the
  call, the answer is `authorization_unavailable`. This comes before any other check at
  that point.
- An error that depends on no row is answered as it is, for example an unknown field in
  `group_by`. So is a request that ends while it still waits in the queue (`cancelled`,
  `deadline_exceeded`).
- The test covers an API key that loses rights before a successful `report`. No test yet
  covers an expired token or an error result.

## When object storage is unreachable

| Statement | Held by |
| --- | --- |
| A `strong` read answers `503 storage_unavailable` with `Retry-After: 1` when the head cannot be read. It never uses the version the reader holds, and you can repeat it. | [test](../crates/fyrr/tests/dense_path/storage_budget/version_checks.rs "a_strong_read_checks_the_head_and_never_answers_from_a_held_view") |
| A `cached` read can go on from the reader's copy for a limited time. A failed version check ends that: the reader refuses until it can read the head again. | [test](../crates/fyrr/tests/dense_path/storage_budget/version_checks.rs "a_strong_read_checks_the_head_and_never_answers_from_a_held_view") |
| A stdio reader that finds the head gone answers `storage_unavailable`, without any document text. | [test](../crates/fyrr/tests/dense_path.rs "dense_path_and_namespace_contracts_on_local_storage") |
| A `fetch` that cannot read the index of documents answers `storage_unavailable`, without a document. | [test](../crates/fyrr/tests/dense_path/tools.rs "tools_fetch_refuses_unreadable_locator_index_on_storage") |
| A write can be refused, or end in `503 unavailable` or `503 outcome_unknown`. It can still get `200` if it was published before the failure. | No test yet |

The [security model](security.md#revocation) says how old the reader's copy may be. After
an unclear answer to a write, see
[When the answer to a write is lost](#when-the-answer-to-a-write-is-lost).
