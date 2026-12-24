# Permissions on written documents

> **In short**
>
> - At the end of this guide two callers ask the same question and get different answers,
>   and you have granted and revoked access.
> - Each row names who may read it in `readers`. A caller reads a row when one of their
>   own names is in that list.
> - This works only in a namespace created with `write_api.open: false`. There, a row
>   without `readers` is hidden from everybody.
> - Search, fetch and aggregate never return a row that the caller may not read.

This guide is about documents that you write through the API. For documents of a
connector, see [who can read synced documents](../connectors/access.md).

A **reader token** is the name of a person or a group: `usr:<id>` or `grp:<id>`. The
tokens of a caller are the `readers` of its API key in
[`[[identity.api_keys]]`](../identity.md#identityapi_keys). This guide has two callers:

| Key | Reads as |
| --- | --- |
| `READ_KEY` | `usr:ann` and `grp:engineering` |
| `BOB_KEY` | `usr:bob` |

Start fyrr as in [Test against local storage](testing.md), which also lists what you need:

```sh
source examples/guides/start
```

## 1. Write rows with readers

The first write decides whether a namespace is open. In an open namespace, every caller
that may read reads every row. This one is not open, and each row names its readers:

```sh
curl -fsS "$WRITER/v1/namespaces/company/documents" \
  -H "Authorization: Bearer $WRITE_KEY" -H "Content-Type: application/json" \
  -d '{"settings":{"write_api":{"open":false}},
       "upserts":[
         {"id":"backup","text":"To restore a backup, run the restore job.",
          "readers":["grp:engineering"]},
         {"id":"salaries","text":"The salary bands of the company.",
          "readers":["usr:bob"]},
         {"id":"holidays","text":"Offices are closed on public holidays.",
          "readers":["usr:ann","usr:bob"]},
         {"id":"onboarding","text":"Welcome to the team.",
          "readers":["usr:ann"]},
         {"id":"draft","text":"A draft nobody has been granted yet."}]}'
```

```text
{"upserted":5,"deleted":0}
```

The row `draft` has no `readers`, so nobody can read it yet.

## 2. Each caller sees its own rows

Send the same question once as Ann and once as Bob:

```sh
for key in "$READ_KEY" "$BOB_KEY"; do
  curl -fsS "$READER/v1/namespaces/company/query" \
    -H "Authorization: Bearer $key" -H "Content-Type: application/json" \
    -d '{"query":"company backup salary holidays welcome","consistency":"strong"}' |
    jq -c '[.hits[].root_id] | sort'
done
```

```text
["backup","holidays","onboarding"]
["holidays","salaries"]
```

- Ann reads `backup` through `grp:engineering`, and `holidays` and `onboarding` by name.
- Bob reads `holidays` and `salaries`.
- Nobody reads `draft`.

A row that the caller may not read is left out without an error. `fetch` does the same.
Here Ann asks for `salaries` by its ID and gets no document. `_api` is the source of every
row written through the API:

```sh
curl -fsS "$READER/v1/namespaces/company/fetch" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"source_id":"_api","root_id":"salaries","consistency":"strong"}' |
  jq -c '.documents | length'
```

```text
0
```

Counts follow the same rule. `aggregate` counts only what the caller may read, so Ann and
Bob get different numbers:

```sh
for key in "$READ_KEY" "$BOB_KEY"; do
  curl -fsS "$READER/v1/namespaces/company/aggregate" \
    -H "Authorization: Bearer $key" -H "Content-Type: application/json" \
    -d '{"aggregations":[{"op":"count"}],"consistency":"strong"}' |
    jq -c '.groups[0].values'
done
```

```text
[3]
[2]
```

## 3. Grant and revoke

A `patch` changes only the fields that it names. These two name only `readers`, so text,
vector and attributes stay, and nothing is embedded. Give engineering access to
`salaries`, and take `holidays` away from Ann:

```sh
curl -fsS "$WRITER/v1/namespaces/company/documents" \
  -H "Authorization: Bearer $WRITE_KEY" -H "Content-Type: application/json" \
  -d '{"patches":[
         {"id":"salaries","readers":["usr:bob","grp:engineering"]},
         {"id":"holidays","readers":["usr:bob"]}]}'
```

```text
{"upserted":0,"deleted":0,"patched":2,"skipped":0}
```

Search as Ann again. The answer now has `salaries` and no longer has `holidays`:

```sh
curl -fsS "$READER/v1/namespaces/company/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"company backup salary holidays welcome","consistency":"strong"}' |
  jq -c '[.hits[].root_id] | sort'
```

```text
["backup","onboarding","salaries"]
```

- **When a change takes effect.** The writer answers when the change is published. A
  `strong` read sees it at once. A `cached` read can still answer from the old version
  until the reader checks for a new one ([guarantees](../guarantees.md#what-a-read-sees)).
- **An upsert replaces the whole row, with its `readers`.** Send the readers again when
  you rewrite a row, or nobody can read it.
- **A `delete`** removes the row for everybody.

## 4. Open namespaces and keys

Use an open namespace for data that everybody in the deployment may read. fyrr creates
closed namespaces by default. The configuration of these guides sets `open = true`.

- **`readers` are refused there.** A write that names them, even as an empty list, fails
  as a whole with `400 readers_not_enforced`.
- **The choice is final.** An open namespace never becomes closed, or the reverse. Write
  rows that need the other mode into another namespace.

A key reads in a namespace when it holds the role `read` and the name of the namespace
matches its `namespace_prefix`, if it has one ([identity and
access](../identity.md#identityapi_keys)).

## 5. When your program serves many people

A search never says for whom it runs: only the bearer token decides that. So a program that
searches for many people needs a token that stands for the right person. You have two ways:

- **People sign in,** and your program sends the token of the person who asks ([HTTP login and
  users](../http-users.md)). They can read only the namespace that the reader's
  `namespace.name` names, and no other.
- **One API key for each set of rights,** for example one for each customer.

**Do not search with a broad key and filter the hits yourself.** Your program would then hold
texts that the person may not see, and one mistake in the filter shows them.

By default, each reader accepts 120 requests a minute from one key. Raise the [request
limits](../reader-writer.md#request-limits) for a program that searches for many people.

## 6. Stop

This stops fyrr and deletes its directory:

```sh
fyrr_stop
```

## Next steps

- [API keys](../identity.md#identityapi_keys): roles and namespace prefixes.
- [HTTP login and users](../http-users.md): let people sign in instead of using keys.
- [Security model](../security.md): how fyrr stores and checks permissions.
