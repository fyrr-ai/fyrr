# A direct TypeScript override

Only the export in `base.ts` changes. In build A, `Derived.run` overrides
`Alpha.run`. In B it overrides `Bravo.run`. Both builds use the same
`caller.ts`. The static method carries the same SCIP implementation bit,
so that bit alone cannot prove an override.

The [producer](../emit-override.cjs) uses TypeScript 6.0.3 bundled with
scip-typescript 0.6.2 on Node.js 24.21.0. It requires a clean program
and one explicit instance override of a concrete method on the direct
base. It checks each instance property against the root symbol of its
own declaration. Overloads have multiple declarations. Zero or multiple
eligible pairs stop the build before any output.

Each check file records the revision, compiler version and diagnostic
count, then the direct base and the two methods' declaration lists.
Name spans are half-open UTF-8 byte offsets. The graph checks both files'
grants and the references at the import alias, the two export tokens
and the extends clause. It never uses the pair to resolve a call.

To reproduce the files, run from this directory in an approved offline
environment. Set `NODE_PATH` to the existing node_modules containing the
indexer and put its binaries on `PATH`. Use an empty writable `/proof`
inside the sandbox so both project URIs match the SCIP metadata.

```sh
set -eu
fixture=$PWD
work=/proof
for rev in a b; do
  mkdir "$work/$rev"
  cp caller.ts base.ts package.json tsconfig.json "$work/$rev/"
  if [ "$rev" = b ]; then
    sed 's/Alpha as Selected/Bravo as Selected/' base.ts > "$work/b/base.ts"
  fi
  (cd "$work/$rev" && node "$fixture/../emit-override.cjs" "$rev") > "$work/$rev.check"
  (cd "$work/$rev" && scip-typescript index --no-progress-bar)
  cmp "$rev.check" "$work/$rev.check"
  cmp "$rev.scip" "$work/$rev/index.scip"
done
```
