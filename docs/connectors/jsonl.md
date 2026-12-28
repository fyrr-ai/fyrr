# JSON Lines (needs v0.3.0)

Search tickets, chat messages or pages exported from a system without a fyrr
connector. Each line becomes one document. Give the writer read access to
the file and use **one file and one source per group of readers**. Everyone in
`readers` can read every line. The connector refuses `permissions = "sync"`.

```toml
[[sources]]
id = "old-tickets"
type = "jsonl"
permissions = "fixed"
readers = ["grp:support"]

[sources.scope]
path = "/data/old-tickets.jsonl"
```

## Write the export

Write one JSON object per line in UTF-8. End **every** line with a newline,
including the last. Escape line breaks inside a string as `\n`.

```jsonl
{"id":"4711","text":"Replace the toner.","title":"Printer on floor 3","url":"https://tickets.example.com/4711","updated_at":"2024-03-01T09:00:00Z","project":"IT","status":"open"}
{"id":"4712","text":"Order paper."}
```

All values are strings. Only `id` and `text` are required.

- Use a unique, stable `id` of up to 512 bytes. Avoid surrounding whitespace
  and control characters. The title defaults to the ID.
- A hit links to `url` when supplied. Use an HTTP or HTTPS address of up
  to 4,096 bytes without credentials.
- Give `updated_at` as an ISO 8601 timestamp with a time zone. You can filter
  hits by `project` and `status`.

The file is the **complete list**. After [sync and commit](README.md#add-a-source),
a changed line replaces the old document and a missing line removes it.
Write a new file in the same directory, finish and close it, then rename it
over the old one. Never truncate the live file. A partial export ending at a
line break can look complete.

## Convert a CSV export

Run this Python script in the export directory with `old-tickets.csv`. The
header must name the fields above. Leave out columns you do not have.

```python
import csv
import json
from pathlib import Path

csv.field_size_limit(16 << 20)
target = Path("old-tickets.jsonl")
draft = target.with_suffix(".tmp")
with open("old-tickets.csv", encoding="utf-8-sig", newline="") as src:
    with draft.open("w", encoding="utf-8") as out:
        for row in csv.DictReader(src, strict=True):
            record = {k: v for k, v in row.items() if v or k in ("id", "text")}
            print(json.dumps(record, ensure_ascii=False), file=out)
draft.replace(target)
```

## Limits and failures

The writer reads one line at a time. Allow up to 1 GiB per file, 100,000
lines and 16 MiB per line including its newline. The writer needs temporary
space for a copy of the file. It validates the whole export before sending
any changes.

- Above 100,000 lines, `document_limit` means you need to split the export
  into smaller files, each with its own source.
- For invalid JSON, an unknown or repeated field, a duplicate ID, a missing
  newline or a byte limit violation, the sync reports the line number and keeps
  the published documents. Fix the export and sync again.
- `file_source_empty` means the file is missing or empty. Check the mount
  and `scope.path`. No documents are removed.
- Within the line limit, a title and text together over
  `writer.document_max_bytes` (8 MiB by default, including two newlines
  between them) put only that document in [quarantine](../architecture.md#terms).
