# Preview a Rust function rename

Run from the repository root with Git and uv installed.

```sh
cd connectors
uv run --locked --all-extras pytest -q ../examples/software-factory/code_impact/test_rename.py
```

[The test](test_rename.py) asks for `b::retry` to become `b::retry_payment`.
It checks the patch with `git apply --check`, applies it in a temporary
directory and compares every file. The definition and one call change.
The call starts at UTF-8 byte 101, character 95. The other `retry` in
module `a`, its alias and its indirect use stay untouched.

[plan](rename.py) is a Python helper for the trusted runner. It returns
a unified diff in bytes per project and a versioned `evidence_ref` per
edited site. It runs no agent or command and writes no files. The example
provides no native agent interface or comparison score.

## Supply one complete build

- Load the [SCIP indexes](../code_scip/README.md) from approved source and
  artifact hashes. Keep the indexes immutable. Pin each file's build
  `Stamp` and exact published `Record` in `approved` at that point.
  The runner owns these inputs and the complete list of projects and files.
- On each request supply fresh heads, the caller's file grants and the
  versioned records the caller can fetch. Pass the approved definition
  site (project, path and half-open byte range) and replacement name.
- Review the result against those same revisions. Recheck access and
  revisions before reuse. A patch includes surrounding source lines.

`None` means no plan. Stop and check the build, grants and definition
before trying again. Every file must be visible, current, indexed by
rust-analyzer and end in a newline. Only simple Rust file paths and ASCII
function names are supported. The new name must start with a lowercase
letter and use at most 64 lowercase letters, digits or underscores.
Reserved names and any existing occurrence of the new spelling block
the plan, even in comments. Any unexplained spelling of the old name
also blocks it. Only a unique function definition and its confirmed
direct calls can become edits. Aliases, value references or unresolved
uses of that function block the whole plan. The limits are 100 edits
and 1 MiB of patch data.

The [eight-file replay](replay.py) includes synthetic evidence for
`shop.rs`. Both the exact `service::retry` request and the bare name
`retry` return no plan, including when the bridge grant is absent.
The tests use local grant callbacks and synthetic record revisions.
They do not measure live authorization or establish that a patch builds.
