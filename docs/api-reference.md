# API reference

> **In short**
>
> - This page has one section for each HTTP route: who serves it, which role it needs, and
>   the names of the schemas of its body and its answer.
> - The schemas themselves are in [`schemas/openapi.json`](../schemas/openapi.json), in the
>   format OpenAPI 3.1.
> - Explanations and examples are in [HTTP JSON API](http-api.md#routes),
>   [Search over HTTP](http-search.md) and [Write documents over HTTP](http-write.md).

These rules hold for every route:

- **Address.** The reader listens on the address in `[reader.http]`. The writer listens on
  the one in `[writer.serve.admin]` while `fyrr writer serve` runs. The routes `/documents`
  and `/write-key` also need `[namespace.write_api]`.
- **Credential.** Send one header `Authorization: Bearer <token>` with an
  [API key](identity.md#identityapi_keys). Where a section says so, the access token of an
  OIDC user works too. `GET /metrics` and the writer's
  [`GET /healthz`](operations.md#check-source-reads-with-an-uptime-checker) (needs v0.3.0)
  need no credential. Keep the metrics listener on a private network. With
  [`public_read`](reader-writer.md#public-queries), neither does a search of the configured
  namespace, and the reader refuses every other namespace.
- **Form of the header.** Upper and lower case do not matter in `Bearer`, and one space
  follows it. The token has at most 16 KiB. Any other form is `401 unauthorized`.
- **Roles.** A key holds one or more of the roles `read`, `write`, `list` and `admin`. A key
  whose role or `namespace_prefix` does not fit gets `403 forbidden`. A write with
  `conditions`, `delete_where` or `patch_where` needs `admin` besides `write`.
- **`{namespace}`** is a namespace name: lowercase letters, digits and `-`, at most 63
  characters, not starting with `-`.
- **Errors** are `{"error":"<code>"}`. The reader can add the
  [`member`](http-api.md#which-member-failed) that failed, and its `404`, `405` and `431` can
  come without a body. Look codes up for the [reader](http-api.md#errors) or the
  [writer](http-write.md#writer-errors).
- **Client timeout.** Allow well over two minutes for a
  [`DELETE`](http-api.md#deleting-a-namespace), and well over 10 minutes for a
  [write](http-write.md#order-and-waiting).

<!-- routes:begin (scripts/check-docs --render) -->

## `GET /metrics`

Prometheus metrics of the reader or the writer.

Served by: reader and writer.

Served only on the extra listener of `reader.http.metrics_listen` or `writer.serve.metrics_listen`, with no credential. No label or value carries a namespace name, an identity, a query or document text.

## `GET /v1/namespaces`

List the namespaces the key may act in.

Served by: reader.

Needs an API key with the `admin` or `list` role.

Answer: `NamespaceList`.

## `GET /v1/namespaces/{namespace}`

Report a namespace's schema, settings, size and index state.

Served by: reader.

Needs an API key with the `admin` or `list` role.

Answer: `NamespaceReport`.

## `PATCH /v1/namespaces/{namespace}`

Freeze a namespace or thaw it.

Served by: writer.

Needs an API key with the `admin` role.

Body: `PatchNamespaceRequest`. Answer: `PatchNamespaceResponse`.

## `DELETE /v1/namespaces/{namespace}`

Delete a namespace and its data.

Served by: writer.

Needs an API key with the `admin` role.

Body: `DeleteNamespaceRequest`. Answer: `DeleteNamespaceResponse`.

## `POST /v1/namespaces/{namespace}/query`

Search the namespace: the `search` tool as JSON.

Served by: reader.

Needs an API key with the `read` role, or an OIDC user. Diagnostics require an API key with both `admin` and `read`.

Body: `QueryRequest`. Answer: `SearchOutput`.

## `POST /v1/namespaces/{namespace}/fetch`

Fetch documents of the namespace: the `fetch` tool as JSON.

Served by: reader.

Needs an API key with the `read` role, or an OIDC user.

Body: `FetchRequest`. Answer: `FetchOutput`.

## `POST /v1/namespaces/{namespace}/aggregate`

Aggregate the documents the key may read: count, sum, average, minimum and maximum, optionally per group.

Served by: reader.

Needs an API key with the `read` role, or an OIDC user.

Body: `AggregateRequest`. Answer: `AggregateOutput`.

## `POST /v1/namespaces/{namespace}/recall`

Measure how closely the vector index agrees with an exact search, over stored vectors the key may read.

Served by: reader.

Needs an API key with the `admin` and the `read` role.

Body: `RecallRequest`. Answer: `RecallOutput`.

## `POST /v1/namespaces/{namespace}/prewarm`

Open and warm the namespace in the background, ahead of its first query.

Served by: reader.

Needs an API key with the `read` role, or an OIDC user.

## `POST /v1/namespaces/{namespace}/write-key`

Issue a single-use key for a retryable document write.

Served by: writer.

Needs an API key with the `write` role.

Answer: `WriteKey`.

## `POST /v1/namespaces/{namespace}/documents`

Upsert, patch and delete documents, all or none; or change the schema.

Served by: writer.

Needs an API key with the `write` role. `conditions`, `delete_where` and `patch_where` require an API key with both `admin` and `write`.

Body: `WriteRequest`. Answer: `WriteResponse`.

<!-- routes:end -->
