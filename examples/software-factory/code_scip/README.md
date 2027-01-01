# Follow references in a small build

This offline example checks which definition a call names. Run from the repository root.

```sh
cd connectors
uv run --locked --all-extras pytest -q ../examples/software-factory/code_scip
```

For the HTTP replay, put a full build of `fyrr` on PATH (needs v0.3.0).
Run from `connectors`.

```sh
cd ../clients/python
uv run --locked pytest -q tests/test_factory_code_scip.py
```

The replay checks the bytes each identity can fetch at one publication.
It removes access to the schema, the generated client and the Python
service in turn. Each new view must lose the binding immediately.
Set `FYRR_READER_BIN` to the reader-only executable to test both readers.
The retrieval evaluation runs these two suites and checks for HTTP 429s
and reader writes.

The tests use real SCIP protobufs. The Rust fixtures come from rust-analyzer
1.100.1 with the adjacent project manifests. For `b.scip` only the import in
`src/lib.rs` changes to `use b::retry as rerun;`. The chain splits one build
by crate to model three separately authorized repositories. All fixtures
omit machine paths.

In [dispatch](fixtures/dispatch/lib.rs), `pub use` exposes the free function
`worker::retry` as `rerun`. Only `rerun()` confirms a call. Taking
`Worker::retry` refers to the [implementation](fixtures/dispatch/worker.rs)
without calling it. For `service.retry()` on `&dyn Retry`, SCIP identifies
the trait method. The runtime target stays unknown even with both
implementations in the index. Hiding `worker.rs` or changing the dependency
stamp leaves two possible calls and no exact targets.

To regenerate this index with rust-analyzer 1.100.1, run from the repository root.

```sh
mkdir -p target
rust-analyzer scip examples/software-factory/code_scip/fixtures/dispatch --output target/dispatch.scip
```

Set the SCIP metadata field `project_root` to `file:///workspace` before
comparing with [dispatch.scip](fixtures/dispatch/dispatch.scip). The
[SHA-256 pins](fixtures/dispatch/sha256.json) cover the normalized index,
both Rust files and `rust-project.json`.

The [TypeScript excerpt](fixtures/client.scip) comes from scip-typescript
0.6.2 on `clients/typescript` at `f950d4e81`. In an approved build with
the locked dependencies installed, run from the repository root:

```sh
(cd clients/typescript && scip-typescript index --output ../../target/client.scip)
```

Decode the index with `@scip-code/scip` and `@bufbuild/protobuf`. Keep only
`src/client.ts` and its file, `Client` constructor, `nodeTransport` and
`checkedNodeTimeout` symbols and occurrences. Clear external symbols, set
the project root to `file:///workspace` and serialize the excerpt. Update
the source SHA-256 and expected lines in [the test](test_graph.py) together.

The HTTP replay changes only `public.ts` from `./generated` to `./rebound`.
The [second index](fixtures/matrix/ts-rebound.scip) and its
[SHA-256 pins](fixtures/matrix/ts-rebound.json) cover the same eight web files.
Both builds used scip-typescript 0.6.2 with the following LF-terminated files
and a project URI normalized to `file:///workspace` in the output.

- `package.json` contains `{"name":"client","version":"1.0.0"}`.
- `tsconfig.json` contains `{"compilerOptions":{"strict":true,"jsx":"preserve","allowJs":true,"checkJs":true},"include":["*"]}`.

All five unchanged calls now refer to the declaration in `rebound.js`.
Because it reassigns `retry = other`, the graph leaves their targets unknown.
Renewing the client build stamp restores the OpenAPI link to the Python
handler. The generated client still has no incoming calls. Revoking one
reader's access to `rebound.js` hides its references and metadata from that
reader while the other reader keeps the same view.

Use `View.typescript_reads` for the subset of visible `reference` edges
that read a value from another file. In [paint.ts](fixtures/ts_values/paint.ts),
`shade` reads the imported constant and `palette.dusk` reads the same
constant through a namespace. `ink.hue` contributes separate references
for the object and its property. The shadowing parameter in `preview`
has the same property type, but its receiver is local.

scip-typescript 0.6.2 leaves the role unspecified even on writes.
The query accepts a bare identifier or a simple dotted access as the
entire variable initializer or a direct element of a returned array.
The opening `[` must share a line with `return`. A line break inside
a comment ends the return in `detached`. The elements in `sample` can
start on the next line.
Each token needs a unique compiler binding. For a property, the receiver
must resolve to the same external file or name its module in SCIP.
Files with parse errors or ambient declarations and other expression
forms stay outside this check. TypeScript treats a `.ts` file with
`.d.` in its name as a declaration file, including `paint.d.css.ts`.
Directory names do not count. Calls and traversal are unchanged.

To reproduce [values.scip](fixtures/ts_values/values.scip), run
`scip-typescript index --output values.scip` in [ts_values](fixtures/ts_values)
with Node.js 24.21.0, `@sourcegraph/scip-typescript` 0.6.2 and TypeScript
6.0.3. Set the metadata's project root to `file:///workspace` before
comparing the [hashes](fixtures/ts_values/sha256.json).

The separate [TypeScript override fixture](fixtures/ts_override) checks
one explicit instance method against its direct base in two builds.
The filtered declaration pair in `View.typescript_overrides` requires
the checked class and method identities and every alias reference.
It adds no invocation or traversal edge.

The [publication replay](../code_publication/README.md) uses one grant for
the whole tree. After the edit, the HTTP test publishes the
[extracted sections](../code_symbols/README.md) of all eight files in a
separate namespace. For each caller and both declarations, it finds the
symbol in the same path and Git blob whose range contains the SCIP name
token. The producer keeps this symbol map. The test checks a
grant change and a lost acknowledgement between two deletions. After retry,
the previous generation is unavailable and its compiler index is stale.

The [matrix](fixtures/matrix) pairs scip-typescript 0.6.2 and scip-python
0.6.8 output with [source and artifact hashes](fixtures/matrix/sha256.json).
Python output lacks a position encoding, so this example accepts only ASCII
for that compiler. Syntax alone accepts UTF-8. JavaScript and JSX use the
TypeScript and TSX grammars on their shared syntax. The TypeScript index
resolves the re-export `retry as send` and the import `send as rerun`.
It gives the overloads on each type the same identity. Neither the interface
call nor the inherited method call proves which implementation will run.

In [Python](fixtures/matrix/service.py), `methods()` takes two method values.
SCIP resolves `Inherited.run` to `Service.run` and `Override.run` to the
subclass definition. Both are references. The annotation on `svc` gives
`svc.run(order)` the static symbol for `Service.run`, but either implementation
can run. The graph keeps the invocation uncertain.

For each Python `from` import, the graph checks that the module owns the
definition reported by SCIP. In [compat.py](fixtures/matrix/compat.py),
SCIP reports `service.retry` for both imports. Only `from service import retry`
gets a reference. The fallback import from `alternate` and imports through
this conditional re-export have no confirmed target.

For a cross-file Python value or call, a bare name needs one source in
scope. An unconditional import must precede the use in the file and have
the same SCIP symbol. This can miss a valid call in a function defined
before the import. A conditional import alone cannot prove a later use,
even if the branch always runs. In [scopes.py](fixtures/values/scopes.py), `step` can take
the builtin `anext`. The graph keeps `anext(items)` as a possible invocation
and confirms `restart()` from the import inside `advance`.

In a class body, only the first iterable of a comprehension or
generator expression sees the class bindings. In
[bindings.py](fixtures/values/bindings.py), the lambda default in
`Direct.pick` sees the class import, while its body sees the module
import. The final `case` captures `retry` and leaves `work` unchanged.
The parser can mistake a `match` statement for an annotated assignment
and read later statements in the case as unconditional. The graph treats
names in the resulting constrained type as possible writes. From that
point on, imports cannot prove later values and definitions cannot
serve as reference targets. This can hide valid references.

In [client.py](fixtures/values/client.py),
both imports of `work` resolve, but `handler = work` has no exact target.
The parameter `work` in `pick` still resolves. For `alternate.retry`, the
receiver must come from a single plain module import and its SCIP symbol
must own the definition. In `step`, the graph still resolves `direct`
from before the `match`. It withholds both `anext` and `service.retry`.
The graph can also omit valid module aliases, re-exports,
quoted annotations and other cross-file attributes.

Competing writes in one scope can invalidate even a same-file reference.
In [writes.py](fixtures/values/writes.py), `:=` in a parameter default
rebinds `changed` in the enclosing scope. The lambda body writes its own
`stable`. Inside a class, the graph withholds imported values and calls
when Python can mangle the name. In `K`, binding `__w` also makes an
explicit use of `_K__w` uncertain. The two module-level imports remain
distinct. In `_K.items`, the first iterable reads the module imports,
while the element reads the comprehension's private loop variable.
Type parameters of generic functions, classes and type aliases can
also shadow an import within the declaration.

For same-file values, the graph checks the reported target against the
nearest binding when a type parameter, private name or class binding
can hide another name. In the `local.py` example in [test_graph.py](test_graph.py),
`K.selected` reads the private method and `K.inner` reads a parameter.
The graph drops the conflicting links to the module function. It keeps
the links from `K.initial` and `K.outer`. Conversely, `_K.other` reads
`_K__w`, so the link to the module's `__w` is uncertain.

Python normally uses the innermost class to mangle private names.
In `J.make`, `same` reads the parameter, but `inner` reads its own
`_J__w`. A class that binds a name later looks in the module before
the binding takes effect, skipping enclosing functions. In `order`,
the loop iterable reads the module function and the body sees the loop
target. The graph withholds the link in `else` because the loop might
run zero times. Type aliases and type parameter bounds can run after
the class is complete, so source order alone cannot prove their targets.

For this fallback the graph requires a completed, unconditional write
in the module before the class read. A class inside a function can run
on either side of a later write. In `build`, the first call sees the
builtin `open` and the second sees the module function. The graph
withholds the link at their shared read site.

In `Codec.first`, the first iterable sees the class method `compile`.
The dictionary comprehension in `Codec.formats` skips the class
namespace but runs immediately, so it reads the builtin. The graph
withholds links to later module writes in comprehensions and lambdas
in the class body. In `collect`, the comprehension runs when the function
builds `Batch`, before the module defines `sorted`. Even a stored generator
like `Codec.saved` can run before the write. A method like `Codec.later`
can link to a later unconditional definition, though a method called
during class construction can still see an earlier object. The module
annotation `max: object` leaves `Codec.missing` reading the builtin `max`.

These checks cover names with competing scopes. They do not model
general execution order. With no class binding for a name, a comprehension
can still link to a later module definition.

A nested generic class can capture a type parameter in its body or a
closure. In CPython 3.13 and 3.14 this can make a base expression look
in the enclosing class first. In `Shelf.Edge`, the annotation leaves
the earlier value in place. The graph withholds the link from
`tuple[Edge]` to the parameter but keeps the link from `saved`.

In `Shelf.Item`, the annotation alone creates no value. In `Shelf.Tag`,
a direct `del` removes the earlier member. Both bases keep their
parameter links, as does `Shelf.Key` without a capture. Conditional
deletes and classes inside control flow can still cost valid links.

The graph checks even a single class binding. In `Single`, the annotation
`len: object` leaves the builtin in place. In `Wrapped`, `((a)): int`
leaves the enclosing function's `a` visible. The assignment in `Assigned`
makes `a` a class local instead. In `Record`, Python stores
`Status` before evaluating its annotation. The graph withholds uncertain
links inside assignment targets and annotations, and to names written
by `:=` in a class statement that might skip the write.

Separate probes cover CPython 3.13 and 3.14 with scip-python 0.6.8.
The combined `local.py` fixture includes `x: (__w := 1)` in `annotated`.
Only 3.13 accepts that annotation, so 3.14 cannot compile the whole file.
In `Reader.get`, both versions evaluate the default immediately. Python
3.13 evaluates the annotations at definition time by default. Python 3.14
can evaluate them after `Reader.Status` exists. The graph keeps the
default's link and withholds the version-dependent annotation links.

A generic class header mangles only its own private type parameters.
In `Outer`, the base of `Plain` sees the private method. The base of
`Generic[T]` reads the module's `__w` instead. The graph keeps a link
only when the compiler reports the matching target.

A function default sees the enclosing scope. In `pick[T](x: T = T)`, the
default reads the module's `T`. The annotation and body use the type
parameter, which SCIP reports as the function itself. The default in
`K.capture` reads the private method. In `enclosing`, the nested default
reads the outer type parameter. Both conflicting links stay unconfirmed.
The lambda in `annotation` is part of the annotation, so its default
still sees the type parameter `U`.

If the Python parser reports an error, the graph keeps syntax coverage
and can still check explicit import clauses. It withholds later imported
values and references to definitions in that file. For example, the
parser misses writes in the valid loop in [recovered.py](fixtures/values/recovered.py).

The graph treats names declared `global` or `nonlocal` conservatively
throughout the file. It does not simulate control flow or dynamic writes.
Conditional definitions in the same file and package attributes replaced
by submodules can still give incorrect targets.

In [stars.py](fixtures/values/stars.py), `before` and `after` both take
`alternate.retry`. Before a later `import *`, only direct assignments at
module level can establish such a use. A generator or loop can see a
different binding later. After the wildcard, an unconditional named
import can restore the binding for subsequent uses.

To reproduce [py.scip](fixtures/matrix/py.scip), copy the matrix's nine
`.py` files to an empty directory, preserving `api/`. In that directory,
use `@sourcegraph/scip-python` 0.6.8 with an empty environment file
(`env.json` containing `[]`). Run `scip-python index --project-name service
--project-version 1 --environment env.json --output py.scip`. Normalize
the SCIP metadata's project root to `file:///workspace` before hashing.
For [values.scip](fixtures/values/values.scip), repeat in a separate empty
directory with the eleven [value fixtures](fixtures/values) and change the
output name to `values.scip`. For [local.scip](fixtures/local.scip), repeat
with just the bytes of `local.py` from `test_python_import_values` in
[test_graph.py](test_graph.py) and use `--output local.scip`.

The [parity replay](../parity/MATRIX.md) also checks Clang and Go compiler
excerpts. To reproduce them from the repository root on x86-64 Linux, use
Ubuntu LLVM 21.1.8 and Go 1.27.3 installed with mise. These commands compare
the output byte for byte. Run them only in an approved build environment.

```sh
cd examples/software-factory/code_scip/fixtures/matrix
/usr/lib/llvm-21/bin/c-index-test -index-file -std=c17 meter.c | grep -E '^\[ppIncludedFile\]|^[^|]+[|] name: (retry|run) ' | diff - meter.clang
/usr/lib/llvm-21/bin/c-index-test -index-file -std=c++17 orders.cpp | awk -F ' [|] ' '
  $2 ~ /^name: (retry|run|Child)$/ || ($2 == "name: Service" && $7 != "<parent>:: kind: function")
' | diff - orders.clang
module=$(mise exec go@1.27.3 -- go list -m)
mise exec go@1.27.3 -- go run ../emit.go "$module" | diff - client.types
```

In `meter.c`, `meter.h` and `orders.cpp`, the loader rejects lines ending in
a backslash, even with trailing whitespace. Clang can extend a `//` comment
over the next call. In C17, `??/` also represents a backslash, so the same
check applies.

- In [C](fixtures/matrix/meter.c), follow `#include "meter.h"` with
  `view.includes[project, "meter.c", (10, 17)]`. The result is
  `(project, "meter.h", (0, 18))`, the entire [header](fixtures/matrix/meter.h).
  These half-open UTF-8 byte ranges exclude the quotes around the path.
  The map is separate from calls and definitions. It requires a current
  build and read access to both files. Pass the grants from the same
  publication to `View`. The [companion loader](excerpts.py) already reads
  both files together.

  Clang's `ppIncludedFile` record must match the resolved file, quoted name
  and position of `#`. This checks one literal include in a fixed C17 program.
  The loader checks the tokens in both files because the excerpt lacks a
  full preprocessing history. UTF-8 comments and LF or CRLF line endings
  are fine if Clang's positions still match. The declaration and definition
  of `retry` share a Clang unified symbol reference (USR). The direct call
  resolves to the definition. Taking its address is a reference. The call
  through `fn_ptr` stays uncertain.
- In [C++](fixtures/matrix/orders.cpp), distinct USRs identify the static
  `int` and `double` overloads through a type alias. A current, readable
  view shows two distinct facts in `View.definitions`.
  - `Child` (`c:@S@Child`) is a `CppInheritance`. Its `base` points to the
    declaration of `Service` (`c:@S@Service`). Its `mention` marks `Service`
    in `struct Child : Service`. Clang's `<base>` and `TypeRef` must agree
    at 5:16 and the reference must name `Child` as its parent.
  - `Child::retry(int)` is a `CppOverride`. Its `base` points to
    `Service::retry(int)` from Clang's `[Overrides @2:16]`.

  These spans count UTF-8 bytes from zero and exclude the end byte.
  Look up each `base` in the same project and path to verify its USR.
  Neither fact adds a call or reference. For this fixture only, the loader
  checks the signature of `run` and matches the four supported literals
  (`1`, `1.0`, `2` and `2.0`) to the Clang overloads. The function pointer
  cast is fixed to `void (*)(double)`.
  If the argument changes from `1.0` to `1`, regenerate the excerpt before
  updating the hashes.
  Both virtual calls and the function pointer call keep unknown targets.
  Taking the address of `Client::retry(double)` remains a reference.
- In [Go](fixtures/matrix/client.go), the [exporter](fixtures/emit.go)
  uses the standard library parser, AST and `go/types` to emit byte offsets,
  names, function and type identities and roles in source order. The two
  package calls resolve. Assigning `retry` to `fn` is a reference.
  `Client` embeds `Alias`, a local alias of `Worker`. The selection path
  from `go/types` marks `Client{}.Retry` as promoted. The loader checks
  both type references and the concrete receiver of `Worker.Retry`.
  The exporter also records the source digest, the method selected by
  `types.NewMethodSet` and the result of `types.Implements` for two values.
  `Client` implements `Runner` through the promoted method. `Decoy` embeds
  the same alias, but its own `Retry(int) bool` shadows `Retry(int) int`.
  The loader checks these declarations and signatures against the pinned
  source. Neither result determines the target of `runner.Retry`. This
  single-package example has no imports.

The [loader](excerpts.py) accepts only these fixtures. It checks the build
stamp and pinned hashes, including `meter.h` and `go.mod`, before matching
tokens and roles to syntax. Clang positions are one-based byte columns.
Go offsets count bytes from zero. No compiler runs during loading or queries.

### Reproduce the instruction excerpts

The [exporter](fixtures/emit-ops) keeps the opcode and operand of each
call in the straight-line `run` bodies. Run it in an approved build on
Linux x86-64. From the repository root, cache these Debian Bookworm
packages and their dependencies, then disconnect the compiler from the
network. Use a Debian snapshot with the listed packages if a mirror
has rotated them out.

```sh
cd examples/software-factory/code_scip/fixtures
debian=debian@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
cache=$(mktemp -d)
out=$(mktemp -d)
docker run --rm -v "$cache:/var/cache/apt/archives" "$debian" sh -ec '
  apt-get update
  apt-get -dy --no-install-recommends install \
    openjdk-17-jdk-headless=17.0.21.1+2-1~deb12u1 kotlin=1.3.31+ds1-1 scala=2.11.12-5 \
    mono-mcs=6.8.0.105+dfsg-3.3+deb12u1 mono-utils=6.8.0.105+dfsg-3.3+deb12u1 \
    php8.2-cli=8.2.37-1~deb12u1 php8.2-opcache=8.2.37-1~deb12u1 \
    ruby ruby3.1=3.1.7+really3.1.2-0+deb12u1 lua5.4=5.4.4-3+deb12u1'
docker run --rm --network none -v "$PWD:/src:ro" -w /src -v "$cache:/packages:ro" \
  -v "$out:/out" "$debian" sh -ec '
  export DEBIAN_FRONTEND=noninteractive
  apt-get -y --no-install-recommends install /packages/*.deb
  sh emit-ops /out'
swift=swift@sha256:9096456b6dd5f3dcb1f64152601de3d96f40e48ac98354fefa9ffa9abf2dd6bf
docker run --rm --network none -v "$PWD/matrix:/src:ro" -w /src "$swift" \
  swiftc -emit-silgen orders.swift | awk '
    $3 == "function_ref" && $4 ~ /retry/ {print $3, $4}
    $3 == "witness_method" && /#Service.retry/ {print $3, $8}' >"$out/swift.ops"
for file in matrix/*.ops; do diff -u "$file" "$out/${file##*/}" || exit 1; done
```

Java and Kotlin compile to identical static calls. Scala invokes private
methods. JVM descriptors, Mono IL signatures and Swift 6.1.2 function
references distinguish integer and double overloads. Interface and
protocol dispatch stay uncertain. PHP OPcache identifies a direct
function call. The method lookup stays uncertain. Both Ruby VM sends
are dynamic, including the implicit receiver.

Lua's `GETUPVAL` reads a captured variable. The excerpt omits writes to
that variable, so the loader also checks the source. It accepts an empty
local `retry` followed by a local `run` whose only statements are the two
calls. The parameter cannot shadow `retry`. Rebinding invalidates the
excerpt. The method lookup through `SELF` remains uncertain.

These excerpts lack complete token spans. Only use them with the pinned
sources and manifest. The loader pairs instructions with Tree-sitter
callee tokens in source order, checking the enclosing function, literal
arguments and unique definitions. It does not handle arbitrary control
flow, rebinding or inlining. The shell sample has syntax evidence only.
Component templates, schema and query languages, build files and
infrastructure formats retain their [declaration and text coverage](../code_index/README.md).

### Coverage and cost

- **Syntax** costs one local Tree-sitter parse per file. A possible invocation has
  a byte span and an unknown target (`None`). `syntax_coverage` reports
  (calls also found by default tags, calls found by walking the tree).
  Rust tags find two of the four calls in [calls.rs](fixtures/matrix/calls.rs).
  The pinned TypeScript wheel lacks the inherited JavaScript call query.
  For TS, TSX, JS, JSX, C and C++ the pair is `(None, walked calls)`.
  The [hand-labelled probes](test_graph.py) also cover Go, Java, C# and PHP.
  Java tags arguments and C# tags member sends. Go can parse `f[T](x)` as
  a conversion, so it counts only as a possible invocation. All six
  probes use CRLF and UTF-8. Equal names across languages give no edges.
  Kotlin, Scala, Swift and shell have no default tag query in this replay.
  Ruby and Lua have both default tags and a direct walk.
- **Compiler evidence** costs an isolated build plus hashing and decoding.
  Supply `load` with immutable sources and a trusted manifest binding the build
  stamp, source SHA-256 digests and artifact SHA-256 to the approved bytes.
  Include the full dependency closure in the stamp and pin cross-project builds.
  A direct call needs a unique function definition and matching syntax.
  Taking a function value is a reference. Dynamic dispatch and indirect calls stay uncertain.
  Python, JS and JSX also check for repeated bindings in the caller and target
  files. This conservative check can miss a valid call when nested scopes reuse
  a name. Python calls through re-exports, calls to decorated functions and
  calls into or out of files with wildcard imports stay uncertain.
  Relative imports must point to the defining file in the same project.
  Absolute imports in a `src/` layout can stay uncertain, for example
  `from pkg.x import f` in `src/pkg/m.py`.
  This example does not detect dynamic attribute patches such as `a.retry = other`.
  Use LF or CRLF for SCIP sources. JS and TS line separators U+2028 and
  U+2029 are unsupported.
  `semantic_coverage` reports (confirmed calls, walked calls). Missing or
  stale evidence gives `None`. No compiler or service runs during import.
  Invalid input raises `ValueError`. Omit the artifact for syntax alone.
- **Service contracts** use an approved [OpenAPI operation](fixtures/matrix/openapi.json).
  Pass `View` the two project and stamp pairs, schema path in the client project,
  route, method, approved digest and schema bytes as in [the test](test_graph.py).
  The reader must have access to the schema. Duplicate JSON keys invalidate
  the contract. The operation names exact SCIP identities in `x-scip-client` and `x-scip-handler`. Both definitions must
  be unique, readable and current. Use `references=True` to follow this link.
  It proves a binding and says nothing about runtime dispatch.
- **Traversal** rebuilds a filtered view per request with current branch heads
  and file grants. Discard it after the request. Missing or stale pins suppress
  compiler evidence. `matched` only compares supplied snapshots.

Each project fits in 256 files, 1 MiB of source and 1 MiB of compiler data.
A view accepts 32 projects. A walk scans visible edges per visited definition,
up to eight hops and 100 results.
