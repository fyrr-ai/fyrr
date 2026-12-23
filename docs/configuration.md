# Configuration

> **In short**
>
> - One TOML file holds the whole deployment; this page covers the file,
>   secrets, `[storage]`, `[embedding]` and `[[sources]]`.
> - Most deployments set only these tables and `[identity]`, which has
>   [its own page](identity.md).
> - `[namespace]` is in [tuning](tuning.md); `[reader]` and `[writer]` are in
>   [reader and writer settings](reader-writer.md).

`fyrr` reads `fyrr.toml` in the
working directory, `--config PATH` or `FYRR_CONFIG`. Unknown keys are
rejected, and error messages name the key path, or the line and column if the
file does not parse, without quoting a value.
`schemas/config.schema.json` is the generated JSON Schema for editors;
`fyrr config check`, `config show` and `config schema` are described in the
[CLI reference](cli.md#fyrr-config). Most deployments set only `[storage]`,
`[embedding]`, `[identity]` and `[[sources]]`; the keys under
[Advanced tuning](tuning.md#advanced-tuning) are best left at their defaults.

The default `[namespace.retrieval]` policy gives the dense lane weight `0.5`
and spreads the head of an answer over the sources. These settings are
recorded with each published version. They are defaults for a namespace created from this
file: the namespace keeps the settings it was created with, whatever a
process's file says ([upgrades](operations.md#upgrades)).

## Secrets

A secret is always a reference to an environment variable:

```toml
secret_access_key = { env = "FYRR_S3_SECRET_ACCESS_KEY" }
```

A literal in a secret field is refused. So is a string under a secret-like
key (`token`, `password`, `secret`, `api_key`, `credential`, …) anywhere in
a source's `settings` or `scope`, including inside arrays. Provider schemas
mark their own secret fields (`x-fyrr-secret`); those accept only an
environment reference too. Variable names match `^[A-Z_][A-Z0-9_]*$`.

Durations and byte sizes are TOML strings. A duration is an integer with a
unit: `"500ms"`, `"30s"`, `"15m"`, `"1h"`, `"1d"`. A byte size is an integer
with `B`, `KiB`, `MiB`, `GiB` or `TiB`, or without a unit for bytes
(`"4096"`); a bare TOML integer is refused. Keys documented as an integer,
such as `reader.mirror_max_bytes`, take a TOML integer instead.

## `[storage]`

| Key | Default | Meaning |
| --- | --- | --- |
| `uri` | required | `s3://bucket[/prefix]` for S3 or an S3-compatible service, or `file:///absolute/path` for a directory on this host ([local storage](#local-storage)). |
| `region` | `us-east-1` | |
| `endpoint` | absent | Endpoint of an S3-compatible service; absent uses `AWS_ENDPOINT_URL` when set, otherwise AWS S3. |
| `allow_http` | `false` | Allow a plain-HTTP endpoint (development only). |
| `virtual_hosted_style` | `false` | Virtual-hosted-style requests instead of path-style. |
| `kms_key_id` | absent | KMS key (ID, ARN or alias) that encrypts every object fyrr writes; absent, the bucket's default encryption applies. See [encryption at rest](security.md#encryption-at-rest). |
| `access_key_id`, `secret_access_key`, `session_token` | absent | Set `access_key_id` and `secret_access_key` together; `session_token` requires both. Otherwise uses the environment and role sources below. |

An S3 prefix has no `.`, `..` or empty segments (slashes at its end are
ignored) and holds only ASCII letters, digits, spaces and `!$&'()+,-.:;=@_`;
it is never percent-decoded. `config check` and every other command refuse any
other prefix, which fyrr and [Lance](architecture.md#terms) would read as two
different ones.

All keys but `uri` configure S3 access; with a `file://` URI, `config check`
refuses each of them, also one that repeats its default.

An S3-compatible service must honor `If-None-Match: *` and `If-Match` on PUT:
the namespace lease and the serving head are replaced only under these
conditions. Creating or copying a namespace checks both and fails with
`conditional_put_unsupported` where one is not honored. A namespace that
already exists is not checked. Deleting a namespace also needs `If-Match`
[on DELETE](operations.md#upgrades).

S3 uses explicit credential references or `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and optional `AWS_SESSION_TOKEN`. Without static
credentials, it tries web identity (`AWS_WEB_IDENTITY_TOKEN_FILE` and
`AWS_ROLE_ARN`), container role credentials, then an EC2 instance profile.

Set `AWS_EC2_METADATA_DISABLED=true` on a non-EC2 host when no role credentials
are available. It disables only the EC2 metadata fallback and reports
`storage_unavailable` immediately instead of waiting for metadata discovery.
Explicit credentials, web identity and ECS/EKS container credentials remain
enabled. Leave it unset on EC2 when using the instance's role.

### Local storage

```toml
[storage]
uri = "file:///var/lib/fyrr"
```

Use local storage for one host and user:

- Writers and readers run as the same user. The root must be private,
  owned by that user and have no symlink ancestors; new roots use mode 0700.
- Use a local filesystem with user extended attributes and `fsync`. NFS,
  SMB/CIFS, AFS, Ceph and 9p are detected and refused. FUSE, virtiofs,
  Lustre and other remote or synchronized filesystems remain unsupported.
- The URI must be absolute, without a host, query, `.`, `..` or empty
  segments; percent-encode reserved characters (`file:///srv/my%20data`).
- Back up the whole root with its extended attributes and coordination file;
  never edit its objects. To move between local storage and S3, sync into a
  fresh namespace on the other storage.
- The filesystem keeps a directory after its last object is deleted, where S3
  has no empty prefix, so the [namespace list](http-api.md#listing-namespaces)
  can still show the name of a namespace that was deleted completely.

See [local storage mechanics](architecture.md#local-storage) for coordination,
cleanup and mirror behavior. The configuration schema is revision `6.2`.

## `[embedding]`

The [provider](architecture.md#terms) must implement the OpenAI-compatible embeddings protocol.
The table is optional: without it no document is embedded, and every document
carries its own vector (the [write API](http-api.md#write-documents)'s `vector`,
a connector section's `vector`).

| Key | Default | Meaning |
| --- | --- | --- |
| `endpoint` | `""` | Base URL of the embeddings API (`…/v1`). Empty, a document without a vector is refused; `config check` warns about it when there are `[[sources]]`. |
| `model` | `BAAI/bge-m3` | 1–512 UTF-8 bytes. |
| `dimensions` | `1024` | 1–8192; must match the model. A new namespace needs a multiple of 8, which the dense index requires. |
| `send_dimensions` | `false` | Send `dimensions` in the request. |
| `roles.document.prefix`, `roles.query.prefix` | absent | Prefix of at most 4096 UTF-8 bytes before the text of that role; set both for a model that wants one prefix everywhere. |
| `roles.document.input_type`, `roles.query.input_type` | absent | 1–128 UTF-8 bytes, sent as `input_type` only when configured. |
| `api_key` | absent | `{ env = "VAR" }`. |
| `batch_size` | `32` | 1–2048 documents per request. |
| `timeout` | `30s` | Of an embedding call with its retries, at most three; must be greater than zero. |
| `reader_live` | `false` | Permit readers to embed queries after authorization. When disabled, a default text query without a vector degrades to lexical search. [Vector retrieval](http-api.md#retrieval) that requires embedding fails. Lexical retrieval and supplied vectors need no embedding. |
| `spend` | absent | Required for live calls: `limit_microusd` and `max_call_microusd` (1 to `limit_microusd`), in millionths of a US dollar. The scope is one reader process, one `writer sync` invocation (split evenly across its sources), one source run under `writer serve`, or the write API of one `writer serve` process (all its requests together: once used up, a write whose texts need embedding is refused with `embedding_spend_limit_exceeded` until the limit is raised or the process starts again), including retries; it is not an account-wide cap. |
| `local_cache` | absent (`$XDG_CACHE_HOME/fyrr/writer-embeddings`) | Writer document-vector cache directory. It and its per-source directories must be private to the writer's user (mode 0700 when created); otherwise embedding fails with `embedding_local_cache_configuration_invalid`. On a mount whose mode the writer cannot change (an `emptyDir` or a volume with `fsGroup`), point it at a subdirectory of the mount, which the writer creates with mode 0700. |

A reader keeps the vectors of recent queries, at most 16 MiB of them for each open
namespace, within its memory budget.

The writer checks `model` against the provider's model catalog
(`GET embeddings/models`, then `GET models`; where neither exists, one probe
embedding of a fixed text) when it starts and before its first document
embedding. A reader does not: a query sends only its embedding request, and the
reader refuses a response that names another model, holds another number of
vectors or of dimensions, or holds a vector that is zero or not finite. A
provider that embeds with another model of the same dimensions and names no
model in its response, or names the configured one, is not caught by the
reader.

The writer declares its spend before every call and reserves
`max_call_microusd` even for an ambiguous timeout. It sends the batches of one
text at most 4 at a time, and each call retries on its own (at most three
retries, each reserving again), so up to 16 attempts of one text are reserved at
once. A client that has not checked the model yet (the write API's, at its first
text) checks it before the first batch, once: up to 12 more attempts (the
catalog, `GET models` and a probe embedding, each with its retries). After an
attempt answered `429` or `5xx`, or failed in transport, the text's next
batches go out one at a time; after a batch fails none goes out, the
calls already sent finish and their vectors are cached, and the text fails. A
provider that is down thus costs a text up to 16 reserved attempts before it
fails, 4 times what one call at a time would reserve. Each text being embedded
at once may send one provider up to 4 embedding calls at a time: up to
4 × `--jobs` for `writer sync` and `writer serve`, and 4 more for the write API
of `writer serve`. All namespaces in the write API share those 4 slots and
the process spend limit. Requests for the same embedding cache take turns.
A cache hit in another namespace can proceed while a provider call is pending.

The model, dimensions, prefixes,
roles and `send_dimensions` are recorded when the namespace is created and bind
it for its life: a process whose file differs serves the namespace with its own
profile, and a change needs a fresh namespace ([upgrades](operations.md#upgrades)).

## `[[sources]]`

| Key | Default | Meaning |
| --- | --- | --- |
| `id` | required | Stable for the life of the source: lowercase letters, digits, `_` and `-`, at most 63 bytes. `container`, `grp` and `usr` are reserved and refused. |
| `type` | required | Provider name, for example `local-files`, `google-drive`, `notion`, `github`, `slack`, `jira`. |
| `permissions` | `sync` | `sync` maps the source's own permissions; `fixed` grants the listed `readers` to every document. |
| `readers` | `[]` | Reader tokens of a fixed connection; at least one. Refused under `sync`. |
| `intervals.content` | `15m` | |
| `intervals.permissions` | absent | Required for `sync`, refused for `fixed`. |
| `intervals.members` | absent | Membership snapshot interval; refused for `fixed`. |
| `intervals.reconcile` | `1d` | Full-ID listing interval. |
| `row_error` | absent | A sync that would give the source more rows than this fails. |
| `retention_days` | absent | At least 1: retention of incoming documents. |
| `settings` | `{}` | Provider connection settings, validated by the provider's schema. |
| `scope` | `{}` | What to sync, validated by the provider's schema. |

A fixed connection makes no permission or member reads; `config check` warns
that every listed reader may read every document. Providers that support
only one mode refuse the other.
The [connector pages](connectors/README.md) list each provider's `settings`
and `scope`.

A source's `permissions` mode is fixed for its life. The rows of a `sync`
source carry readers scoped by its `id`, and its stored member and permission
reads grant those readers. If you switch the source to `fixed` or remove it
without [retiring it](operations.md#retiring-and-purging-sources), the writer
keeps the stored reads. They stop granting access when the next commit applies
the configuration or the writer publishes a changed directory. A directory
sync that returns unchanged leaves the published rights in effect.

`writer status` warns `unsynced_source_inputs` and lists the affected sources in
`unsynced_sources`. Once the writer rebuilds the identity, rows that still
carry only the source's scoped readers are unreadable until republished or
the source is retired. To change the mode, purge the source
(`writer source purge SOURCE --confirm`) and sync it under a new `id`; to
remove a source, retire or purge it before deleting its block. Making the
source `sync` again grants its stored reads again until its next members and
permission reads replace them.

## Example

`config/fyrr.example.toml` is a configuration-validation example: it shows
the shape of a deployment with a fixed and a synced source, and the test
suite checks that it passes `config check --no-env`. It omits keys a running
deployment may need, such as `[embedding.spend]`;
[minimal production setup](deployment.md#minimal-production-setup) shows a
configuration that runs.

`config check` refuses a file that would fail only at run time: without
`identity.hashing_key`, or without `identity.encryption_key` while a
`permissions = "sync"` source exists ([identity](identity.md#identity)).

```sh
fyrr --config config/fyrr.example.toml config check --no-env
```
