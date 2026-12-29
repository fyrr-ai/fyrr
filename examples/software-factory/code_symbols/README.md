# Look up a declaration at a pinned revision

This offline experiment needs v0.3.0. From the repository root, set
`FYRR_BIN` to the absolute path of a full build. Run the replay with the
connector development environment.

```sh
cd connectors
uv run --locked --all-extras pytest -qs ../examples/software-factory/code_symbols
```

The tests start disposable closed namespaces on loopback. Each layout gets
the same files, passages and readers. The first write measures initial load,
followed by a one-file edit, a move with an extractor upgrade and a clean
import. Each write is one HTTP request. The exact lookup report counts
HTTP calls, object-store operations and mean compact JSON bytes for both
the reader response and the final answer over 50 ambiguous names. Timing
includes the HTTP write and acknowledgement. Automatic maintenance is off
so the publication changes only on explicit writes.

In [the replay](test_lookup.py), `ask` binds [lookup](lookup.py) to a reader
key and a frozen tree. Try these calls inside the live deployment.

| Call | Result |
| --- | --- |
| `ask(path="nested.py")` | Partial outline including the import and inner function |
| `ask(qualified="B.run")` | Both overloads with signatures |
| `ask(name="π", body=80)` | Declaration and up to 80 more UTF-8 bytes |
| `ask(literal="ghost", path="a.py")` | Literal ranges including strings and comments |
| `ask(pattern={"kind":"method","signature":"*int*"})` | Globs on fields of the same syntax node |
| `ask(words="needle")` | Keyword excerpt. Add `hybrid=True` with an approved embedding configuration |

The reader filters grants first. The replay assumes uniform file grants
and one trusted tree per publication. It checks the Git blob ID before
reading local bytes. Byte ranges are half-open and lines are one-based
and inclusive. Embedded SQL keeps separate ranges around interpolation.
A publication or digest mismatch returns `changed`. Pass `next` as `cursor`
with the same request to recheck access and get another page. Each page
fits 4096 bytes. Candidate limits are 250 listed documents, 75 ranked
hits and 75 literal occurrences. Narrow by path for partial results.

[Hand annotations](labelled_sources.py) exercise retrieval independently of a
parser. Add a row like Zig without changing the reader. The hybrid test
supplies synthetic vectors and a labelled resolved import. It measures
routing only. Parser accuracy, compiler resolution, production revision
publication and the installed context command require separate replay.
