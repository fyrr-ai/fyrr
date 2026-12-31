# Preview a Rust function rename

Run from the repository root with Git and uv installed.

```sh
cd connectors
uv run --locked --all-extras pytest -q ../examples/software-factory/code_impact/test_rename.py
```

[The test](test_rename.py) asks for `b::retry` to become `b::retry_payment`.
It checks the patch with `git apply --check`, applies it in a temporary
directory and compares every file. The definition and one call change.
The call starts at UTF-8 byte 61, character 55. The other `retry` in
module `a` and both calls to it stay untouched.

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

`None` means no plan. Check the build, grants and definition before
trying again. The heads and indexes must cover the same projects. Each
project needs at least one file. Every file must be approved, visible,
current, indexed by rust-analyzer and end in a newline.

## What the preview can establish

Only a unique free function and its confirmed direct calls can become
edits. Every occurrence of the old spelling, including a namesake, must
be a function definition or direct call confirmed by both syntax and
SCIP. One import can bind a module and a function. One macro argument
can expand into two different calls. A single SCIP identity at either
site cannot rule out a missing edit. The helper also declines aliases,
value references and mismatched function ranges, including when a doc
comment or outer attribute changes the compiler's enclosing range.

Use simple Rust file paths and ASCII names. The new name must start
with a lowercase letter and use at most 64 lowercase letters, digits or
underscores. Reserved names including `main` are excluded on both sides.
Any existing occurrence of the new spelling blocks the plan, even in
comments. To exclude glob imports, a file containing both the word
`use` and an asterisk blocks the plan even if they are unrelated.
The limits are 100 edits and 1 MiB of patch data. Review external
callers, generated code and macro expansions separately.

The test uses the [sample project](../code_scip/fixtures/rust-project.json)
and rust-analyzer 1.100.1. The original root with an alias is a refusal
case. The alternate roots in the test retain the relevant decoded SCIP
rows and syntax spans. To inspect one, copy the project and its `src`
directory to a temporary directory, replace the root with the bytes
from the test including both module declarations, and run
`rust-analyzer scip .` there. For the entry point case set `root_module`
to `src/main.rs`.

The [eight-file replay](replay.py) includes synthetic evidence for
`shop.rs`. Both the exact `service::retry` request and the bare name
`retry` return no plan, including when the bridge grant is absent.
The tests use local grant callbacks and synthetic record revisions.
They do not measure live authorization or establish that a patch builds.
