# Granola (needs v0.3.0)

Search meeting titles, summaries and transcripts and open the original note
in Granola. The [API](https://docs.granola.ai/introduction) lists only notes
with a generated summary. fyrr skips the owner's private notes, attached
links and images. If transcript access is off, the summary is still searchable.

## Setup

1. Install the full writer image or `fyrr-connectors[granola]`.
2. On Business or Enterprise, open **Connect** in Granola and choose
   [an API key](https://docs.granola.ai/help-center/sharing/integrations/granola-api).
   Select **Create new key**, choose the smallest scope below, then
   **Generate API key**. Put the key in the writer's `FYRR_GRANOLA_TOKEN`.
   - **Workspace API keys** require an admin. Select only the spaces to
     index and enable API access in those spaces. Avoid **Notes by ID**
     keys, which return empty lists.
   - **Personal API keys** can read personal or public notes, or both.
     Enterprise admins control available scopes and transcript access.
     Leave **Delete notes and transcripts** off.
3. [Add the source](README.md#add-a-source). fyrr only uses GET. Granola
   documents no general read-only switch for a key. Personal keys may
   also import transcripts unless an Enterprise admin disables imports.

```toml
[[sources]]
id = "meetings"
type = "granola"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
api_token = { env = "FYRR_GRANOLA_TOKEN" }

[sources.scope]
space_id = "spa_8kTq2mWxLp4Rz7"
folder_id = "fol_4y6LduVdwSKC27"
```

Replace the example IDs using `GET /v1/spaces` and `GET /v1/folders`.
Both filters are optional. A folder includes its descendants. Omitting both
indexes every summarized note the key can list. Leave `api_endpoint` at
`https://public-api.granola.ai` unless using a trusted proxy.

**Every fixed reader can read every indexed meeting.** Granola does not
list everyone allowed to open a note. Attendees grant no access in fyrr,
so the connector refuses `permissions = "sync"`.

## Requests and deletions

Counts exclude retries. Each list costs one GET per page of up to 30 notes,
at least one GET even when empty.

- The first content sync and `--full` cost one list plus one GET with
  `include=transcript` per live note. A `413 TRANSCRIPT_TOO_LARGE` adds
  one GET for the note alone and one GET per transcript page of up to
  100 segments.
- Later runs use `updated_after` with a one-second overlap. They fetch
  details for new and changed notes and every live note at or after the
  saved timestamp. This catches edits even when quarantine holds the
  cursor back and the title and timestamp stay the same. With one list
  page and inline transcripts, an unchanged content sync costs one GET
  plus one per live note at or after that timestamp.
  For one note, that is two GETs on repeat and three on the first sync
  including reconciliation.
- Only keys with access to all workspace notes see `deleted_at`. Other
  removals wait for reconciliation (daily by default). It costs one full
  list, plus a second full list if any indexed ID is missing. Both must
  miss the ID. An incomplete list cannot remove a document.
- Each response and the combined text are limited to 16 MiB. The writer's
  document limit also applies. A transcript can span up to 1,000 pages
  and 100,000 segments. A bad note goes into quarantine.
  fyrr keeps its last good version and retries from the same position.

Run `fyrr writer sync meetings --full` and `fyrr writer commit` after
widening key access or moving an older note into the selected folder
without changing `updated_at`. **If an admin disables transcript access,
run the same full sync and commit to remove previously indexed
transcripts.** Check for quarantined notes that kept their last good version.

## Check with a test account

1. Give the test reader `grp:ops`. Record a meeting that mentions “quartz”
   and wait for its summary. Enable transcript access and check the scope.
2. Run `fyrr config check` and `fyrr writer sync meetings --dry-run`.
   Expect an upsert and a complete listing. Run
   `fyrr writer sync meetings && fyrr writer commit`. Open the link from
   `fyrr reader search quartz` and compare the transcript.
3. Repeat the sync for zero upserts. Add “tulip” to the summary, sync and
   commit again. Check `fyrr reader search tulip`.
4. Delete the test note. Run `fyrr writer sync meetings --kind reconcile`
   and `fyrr writer commit`. The hit should disappear.
