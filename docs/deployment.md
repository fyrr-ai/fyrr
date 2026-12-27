# Deployment

> **In short**
>
> - A deployment is an S3 bucket, a writer that fills it and any number of readers that
>   search it. They share nothing but the bucket. Most deployments need one
>   [namespace](architecture.md#terms), but it can hold [many](#many-namespaces-behind-a-load-balancer).
> - This page takes you from the [quickstart](quickstart.md) to a real bucket, a real
>   embedding model and a writer that runs on its own.
> - Monitoring and maintenance are in [operations](operations.md), backups in
>   [backup and restore](backup.md), new releases in [upgrades](upgrades.md).

| You want to | Go to |
| --- | --- |
| Size your sources and plan for revoked access | [Will a company of 150 people fit?](sizing.md) |
| Choose a setup | [Topology](#topology) |
| Set up a bucket, a writer and a reader | [Minimal production setup](#minimal-production-setup) |
| Run the writer as a service or from cron | [Scheduling](#scheduling) |
| Install fyrr without a container | [Downloadable binaries](#downloadable-binaries) |
| Run or build the container images | [Images](#images) |
| Add your own connector to the image | [Providers in the image](#providers-in-the-image) |
| Install the Helm chart | [Kubernetes](#kubernetes) |
| Spread many namespaces over several readers | [Many namespaces behind a load balancer](#many-namespaces-behind-a-load-balancer) |

## Topology

Pick the setup that fits who will search:

| Who searches | Storage | How they reach fyrr | Start with |
| --- | --- | --- | --- |
| One person, on one machine | A local directory | A reader over stdio | [Local cache with Docker Compose](local-cache.md) |
| A team with one server | A local directory | HTTPS with a key per person | [Team server with Docker Compose](team-server.md) |
| A team without a server | S3 | Each person or agent starts a reader over stdio | [Minimal production setup](#minimal-production-setup), then [a local reader](connect.md#a-local-reader) |
| A company behind a login | S3 | One HTTP reader, or several, for everybody | [Minimal production setup](#minimal-production-setup), then [HTTP login and users](http-users.md) |
| Applications with many namespaces | S3 | A pool of HTTP readers with API keys | [Many namespaces behind a load balancer](#many-namespaces-behind-a-load-balancer) |

**Readers over stdio need credentials for the bucket.** Whoever can read the bucket can
read every document in it, whatever fyrr's permissions say
([trust boundaries](security.md#trust-boundaries)). When people may see different
documents, use an HTTP reader.

There is also an experimental [reader on AWS Lambda](lambda.md).

### What each host needs

| Host | Software | Needs |
| --- | --- | --- |
| Writer | The full build or the `fyrr` image | Read and write access to the bucket, the connectors and their credentials |
| Reader | The reader-only build or the `fyrr-reader` image | Read access to the bucket, a private directory for its [mirror](architecture.md#terms), and the embeddings endpoint if it embeds queries |

- The reader embeds queries only with `embedding.reader_live = true`. Without it, a search
  uses the words of the query, or a vector that the caller sends.
- `reader.mirror_max_bytes` limits the size of the mirror.
- **Several writers** may run on different hosts. They take turns through expiring leases:
  one for each source and kind of sync, and one for the namespace while a writer
  publishes.
- In the full image the writer runs as the container's first process (PID 1) and also
  cleans up orphaned processes. Run unrelated processes in separate containers.

### One host without S3

A single host can keep the namespace in a local directory: `uri = "file:///var/lib/fyrr"`.
The writer and all readers must then run on that host as the same user. The directory
cannot be shared with other hosts, not even over a network file system. Use S3 as soon as
a second host needs the namespace. The rules are in
[local storage](configuration.md#local-storage).

## Minimal production setup

You need an S3 bucket, an embeddings endpoint and one host for the writer.

1. **Create the bucket**, or choose a prefix in an existing one. It can be on an
   S3-compatible service that honors [conditional requests](configuration.md#storage). When
   you create the namespace, fyrr checks this for PUT, but not for DELETE.

   - Give writers read, write and delete access to the prefix.
   - Give readers read-only credentials. Readers never write to S3.
   - Add one lifecycle rule: `AbortIncompleteMultipartUpload` after 1 day for the prefix
     `namespaces/`, with the bucket's prefix in front if you use one. A writer that stops
     during a large upload leaves parts that S3 bills until they are aborted. The rule
     removes no object.
   - **Do not add a rule that expires current objects.** It would delete published data. If
     the bucket is versioned, add a rule that expires noncurrent versions. Without it, deleted
     text stays in the bucket.

2. **Write the configuration.** Writers and readers use the same `fyrr.toml`:

   ```toml
   [namespace]
   name = "acme"

   [storage]
   uri = "s3://acme-fyrr/prod"
   region = "eu-central-1"

   [embedding]
   endpoint = "https://embeddings.example.com/v1"   # any OpenAI-compatible /embeddings API
   model = "BAAI/bge-m3"
   dimensions = 1024
   api_key = { env = "FYRR_EMBEDDING_API_KEY" }
   reader_live = true                               # embed queries; off = text search only

   # Millionths of a US dollar. The cap applies per reader process, per
   # `writer sync` run (split evenly across its sources) and per source run
   # under `writer serve`.
   [embedding.spend]
   limit_microusd = 50000000
   max_call_microusd = 2000                         # your bound on one embeddings request

   [identity]
   hashing_key = { env = "FYRR_IDENTITY_KEY" }      # the same value on every host
   encryption_key = { env = "FYRR_ENCRYPTION_KEY" } # 64 hexadecimal characters

   [[sources]]
   id = "handbook"
   type = "local-files"
   permissions = "fixed"
   readers = ["grp:engineering"]
   [sources.scope]
   paths = ["/srv/handbook"]
   ```

   Then adapt it:

   - **Bucket credentials.** Without `access_key_id`, fyrr takes them from AWS environment
     variables, web identity, container credentials or instance metadata. It does not load
     AWS shared profile files.
   - **Who may read the source.** `grp:engineering` is only an example. Use a
     [reader token](identity.md#reader-tokens) that your callers have. A group from Keycloak
     or SCIM has a token made from its ID, such as `grp:keycloak:<group ID>`.
   - **One user over stdio:** add `stdio_user` and `stdio_readers` to `[identity]`.
   - **Many users over HTTP:** add a directory, `[identity.oidc]` and `[reader.http]` as
     in [HTTP login and users](http-users.md). [API keys](http-users.md#api-keys) can
     replace OIDC and need no directory.
   - **In a container,** leave out `reader.mirror_path`. The images run as a user without
     root rights, who cannot create a directory such as `/var/lib/fyrr`.
   - **Choose the embedding model and the language with care.** The namespace keeps its
     model, its dimensions and the [language of its text
     search](tuning.md#the-analyzer-of-the-text) for life. To change one of them you need a
     new namespace ([upgrades](upgrades.md#switch-to-a-fresh-namespace)).

   `fyrr config check` validates the file.

3. **Start the writer.** On a host with the full build or the `fyrr` image, create the
   namespace once. Then run `fyrr writer serve` as a service ([scheduling](#scheduling)):

   ```sh
   fyrr writer namespace create
   fyrr writer serve
   ```

   With API keys, also run `fyrr writer keys`, once and after every change of the keys.
   Readers refuse a key until it is published. If you change the `readers` of a key, restart
   the writer too, so that it [publishes them](identity.md#publish-the-keys). Until then the
   key keeps its old access.

4. **Start the reader** with the same file, from the `fyrr-reader` image or the
   reader-only build. For stdio, [connect an agent](connect.md#a-local-reader), which
   starts the reader itself. For HTTP, run:

   ```sh
   fyrr reader serve
   ```

   This listener speaks plain HTTP. Put a proxy that terminates TLS in front of it
   ([example](http-users.md#3-start-the-writer-and-the-reader)).

5. **Check that it is ready.** Run `fyrr reader check`, which exits nonzero when the
   reader cannot serve. Over HTTP, ask `GET /readyz`. Health probes may use any `Host` and
   need only the status code. Until the first content is published, it answers
   `503 {"error":"publication_unavailable"}`. `writer serve` publishes for the first time
   after the first sync, a minute after its start at the earliest.

### Connections per reader

Each reader serves at most 256 HTTP/1.1 connections at a time. Keep the connection pool of
your proxy or load balancer within that limit for each reader.

A connection above the limit gets `503 busy` or is closed
([connections](http-api.md#connections)).

## Scheduling

Run the writer in one of two ways:

| | `fyrr writer serve` | Separate commands from cron |
| --- | --- | --- |
| What runs | One process that never ends | A short process for each job |
| Choose it when | You can run a service. It is the simplest way | You already have a scheduler and want no permanent process |
| Needed for | A SCIM directory, which pushes its changes to the writer | |

### As a service

```sh
fyrr writer serve --jobs 4 --timeout 10m
```

It does everything on its own:

- **Syncs** each source when an interval of it is due.
- **Pulls the directory** on its interval.
- **Commits** every `writer.commit.coalescing_timer` (60 s).
- **Maintains** the namespace when the served version needs it
  ([when that is](operations.md#maintenance-and-retention)). Set
  `writer.serve.maintenance = false` to schedule `fyrr writer maintain` yourself.

`SIGINT` or `SIGTERM` stops it cleanly. It stops the workers, finishes the commit or the
maintenance step in progress, and releases its lease.

Let the service manager start it again when it exits. It stops itself when the file names
[other rights](cli.md#serve) than it loaded.

### From cron

```
*/5 * * * *  fyrr writer sync --due
*/15 * * * *  fyrr writer sync --directory       # with a snapshot or keycloak directory
*/2 * * * *  fyrr writer commit
0 */6 * * *  fyrr writer maintain
```

Jobs may overlap. When two of them need the same thing, the second one gives up and its
next run tries again:

| Running at the same time | What the second one does |
| --- | --- |
| Two `sync` runs, different sources or kinds | Both work |
| Two `sync` runs, the same source and kind | Reports `sync_busy` for it and exits 1 |
| Any two of `commit`, `maintain` and `sync --directory` | Exits 75 at once |

[CLI reference](cli.md) lists the exit statuses.

### A large first sync

Each source has 10 minutes for one run. That limit is `--timeout 10m`. A first sync that
embeds many documents needs more:

```sh
fyrr writer sync --timeout 1h
fyrr writer commit
```

A run that takes too long exits 1 with
`worker_failure: timeout after <N>ms; increase --timeout`. Wait one minute for its lease
to expire, then run both commands again. The sync
[continues where it stopped](#when-a-run-is-interrupted). Do not add `--full`, which starts
over. Do not delete waiting batches or the
vector cache.

### When a run is interrupted

A sync that is killed or times out loses little:

- **It continues where it stopped.** The next run can start when the source's lease has
  expired, one minute after its last renewal. It may read the last batch again.
- **Finished batches of content stay.** They wait for a commit and can be published on their
  own. A read of permissions or members counts only when it is complete.
- **Embeddings are reused** when they are already in `embedding.local_cache`. Requests
  that were under way may still be billed.
- **Local files are scanned again** from the start. Files that did not change are skipped.
- **`--full` starts over.** It resets the position in the source, but keeps the finished
  batches and the reusable vectors.
- **Lost access does not wait for the content.** With `permissions = "sync"`, a separate
  worker then reads the permissions and members, if they were part of the run. It starts at
  once, or when `writer serve` retries the source. The change takes effect with the next
  commit.

The error message shows the timeout only. What the connector itself reported stays
private.

## Downloadable binaries

Each release has the two programs `fyrr` and `fyrr-reader` for x86-64 (`linux-x86_64`) and
64-bit ARM (`linux-aarch64`). On Apple silicon, use the [CLI wheel](#run-a-folder-with-uvx).

Both programs target **glibc 2.34 or newer** starting with v0.3.0. On Ubuntu 22.04,
Debian 12 or Rocky Linux 9, use v0.3.0 or later. The v0.2.0 downloads need glibc
2.38 on x86-64 and 2.39 on aarch64.

### Run a folder with uvx

**Needs v0.3.0.** To search a private folder from an
[MCP client](cli.md#fyrr-mcp), run `uvx fyrr mcp FOLDER` with a readable folder
on either of these systems.

- Apple silicon (`arm64`) with macOS 12.0 or newer. Use native arm64 Python and
  the physical folder path, such as `/private/tmp/notes` for `/tmp/notes`.
- Linux x86-64 or aarch64 with glibc 2.34 or newer. In WSL2 run the command
  inside Linux.

The first run needs network access unless the packages are cached. uvx installs
the full binary, the matching `fyrr-connectors` and PyArrow in its own Python
3.11+ environment. The server then indexes and searches locally. If uvx cannot
find a compatible wheel, check your architecture, OS and Python versions.

On macOS the linker signs the executable ad hoc. It has no Developer ID
signature or Apple notarization. Direct installs with uv or pip normally leave
`com.apple.quarantine` unset. Browsers usually set this attribute on downloads,
so Gatekeeper may block a manually downloaded executable. On a managed Mac,
check your organization's software policy.

### Install fyrr

1. Download the file for your platform and `SHA256SUMS` from the release.
2. Check the file and install it as `fyrr`:

   ```sh
   sha256sum --check --ignore-missing SHA256SUMS
   sudo install -m 0755 'fyrr-<version>-linux-x86_64' /usr/local/bin/fyrr
   ```

3. Run `fyrr --version`.

The binaries need only standard system libraries: glibc, `libm` and `libgcc_s`. They
contain no connector and no Python. Without Python you can run every command that starts
no connector, such as `fyrr reader serve`, or `fyrr config check` for a configuration
without sources.

**If a binary does not start,** compare your system with `manifest-<platform>.txt` of the
release. Its `binary_runtime` sections name the newest GLIBC symbol version, the ELF
interpreter and the shared libraries that the binary needs. All of them must be there; a
matching GLIBC version is not enough. A binary that you build yourself needs the
libraries of your build host.

### Install the connectors

To sync from a source, install the `fyrr-connectors` SDK wheel
in a virtual environment with [Python 3.11 or newer](connectors/README.md#python-versions).
Name the connectors you use as extras:

```sh
python3 -m venv /opt/fyrr-connectors
/opt/fyrr-connectors/bin/pip install './fyrr_connectors-<version>-py3-none-any.whl[jira]'
export VIRTUAL_ENV=/opt/fyrr-connectors
fyrr writer providers
```

An error that `fyrr_connectors` or `pyarrow` cannot be imported means that this package is
missing from the Python that fyrr uses.

**Use the wheel from the same release as your binary.** For 0.2, download it from the GitHub release.
fyrr refuses a package that speaks another version of its protocol. The wheel's file name
carries the version of the connector package.

`fyrr` takes the first Python it finds:

1. `$VIRTUAL_ENV/bin/python`, if `VIRTUAL_ENV` is set. It must be an absolute path. When
   the file is missing or not executable, the search stops with an error.
2. A `python3` next to the `fyrr` executable.
3. `python3` in an absolute directory on `PATH`.

`writer providers` and `config schema` always need this Python. With `[[sources]]` in the
file, `writer sync`, `writer serve`, `config check` and `config show` need it too. When they
find none, or no matching `fyrr_connectors`, they tell you to install the wheel of this
release and set `VIRTUAL_ENV`.

## Images

Each release publishes two images for `linux/amd64` and `linux/arm64`:

| Image | Content | Base | User |
| --- | --- | --- | --- |
| `ghcr.io/fyrr-ai/fyrr-reader:<version>` | The reader-only binary. No Python and no shell | distroless `cc-debian13:nonroot` | 65532 |
| `ghcr.io/fyrr-ai/fyrr:<version>` | The full binary, Python, all bundled connectors, and `fyrr-entrypoint`, which installs [your own](#providers-in-the-image) | `python:3.13.18-slim-trixie` | 10001 |

The tags `<version>-amd64` and `<version>-arm64` name one architecture. The release also
has each image as an archive for each platform. Both images carry `LICENSE` and `NOTICE`
under `/usr/share/doc/fyrr/`.

### Build the images yourself

Run this at the root of a checkout. The last command checks your configuration with the
new image:

```sh
docker build --file docker/Dockerfile --target fyrr-reader --tag fyrr-reader:local .
docker build --file docker/Dockerfile --target fyrr --tag fyrr:local .
docker run --rm -v "$PWD/fyrr.toml:/etc/fyrr/fyrr.toml:ro" fyrr-reader:local --config /etc/fyrr/fyrr.toml config check --no-env
```

- The first build compiles fyrr and its storage engine in release mode, which takes a
  while. Every base image is pinned by digest.
- `--no-env` skips the check that every environment variable in the file is set. To check
  them too, pass them with `-e` and leave `--no-env` out.
- `scripts/images` builds both images and tests them, with a real publication on a local
  S3 server and with `docker/compose.yaml`.

To package binaries that you already have, name their directory. It must hold `fyrr` and
`fyrr-reader`, built for the glibc of the images or an older one:

```sh
docker build --file docker/Dockerfile --target fyrr --tag fyrr:local \
  --build-arg BINARIES=prebuilt --build-context release=path/to/binaries .
```

### Providers in the image

The `fyrr` image has every bundled connector. You can add
[your own](connectors/authoring.md) without rebuilding fyrr. Build its wheel first:

```sh
uv build --wheel --out-dir target/example-wheels examples/markdown-provider
```

Then choose one of two ways:

- **Derive an image** that has the wheel installed. Kubernetes needs this way:

  ```sh
  docker build -f examples/derived-image/Dockerfile --build-arg FYRR_IMAGE=fyrr:local -t my-fyrr target/example-wheels
  ```

- **Mount a directory of wheels.** The container installs them when it starts:

  ```sh
  docker run --rm -e FYRR_PROVIDER_WHEELS=/wheels -v "$PWD/target/example-wheels:/wheels:ro" fyrr:local writer providers
  ```

To try the wheel in a checkout, without an image:

```sh
uv pip install --no-deps --python connectors/.venv/bin/python --target /tmp/site target/example-wheels/*.whl
PYTHONPATH=/tmp/site VIRTUAL_ENV=$PWD/connectors/.venv target/debug/fyrr writer providers
```

`writer providers` lists the connectors that fyrr finds. It exits 1 when it refuses one,
for example because it needs another SDK series. `config check` then exits 78 for a source
that uses the refused connector.

## Kubernetes

The Helm chart `deploy/helm/fyrr` runs one namespace: several readers behind a `ClusterIP`
`Service`, and exactly one writer. You need helm 3, Kubernetes 1.30 or newer, and a
checkout.

### Install the chart

1. **Create the secrets.** Make one `Secret` for the readers and another for the writer.
   Every key in them becomes an environment variable:

   | Secret | Holds |
   | --- | --- |
   | `reader.existingSecret` | The `hashing_key`, the key of the embeddings endpoint, read-only bucket credentials, and the `operator_credential` if you set one |
   | `writer.existingSecret` | Every variable that `config` names, connector credentials too, and bucket credentials that may write |

2. **Write `my-values.yaml`.** It names the two secrets and holds your `fyrr.toml`:

   ```yaml
   reader:
     existingSecret: fyrr-reader
   writer:
     existingSecret: fyrr-writer
   config: |
     [namespace]
     name = "acme"
     # ... the rest of your fyrr.toml
   ```

   Three keys in `config` must fit the chart:

   | Key in `config` | Value |
   | --- | --- |
   | `reader.http.listen` | `0.0.0.0:8080`, or the port that you set in `reader.port` |
   | `reader.mirror_path` | Leave it out |
   | `reader.http.metrics_listen`, `writer.serve.metrics_listen` | `0.0.0.0:<port>` with the port of `metrics.port`, if you want metrics |

   **Never put a secret into `config` or into the values.** Refer to it as
   `{ env = "NAME" }`.

3. **Install it:**

   ```sh
   helm install fyrr deploy/helm/fyrr --values my-values.yaml
   ```

4. **Publish for the first time,** in this order. The example assumes the release name
   `fyrr`:

   ```sh
   writer() { kubectl exec deploy/fyrr-writer -- fyrr --config /etc/fyrr/fyrr.toml writer "$@"; }
   writer namespace create
   writer sync
   writer commit
   writer keys        # required with [[identity.api_keys]]
   ```

   The running writer also syncs and commits. When `sync` or `commit` reports that another
   process holds the lease, repeat the command. A large first load needs
   [a longer `--timeout`](#a-large-first-sync).

5. **Put a gateway in front** that terminates TLS and keeps the public `Host`
   ([HTTP boundary](http-users.md#http-boundary)). The chart has no ingress and no
   `LoadBalancer`. Do not expose the reader to browsers: it speaks plain HTTP and refuses
   every request with an `Origin` header.

### What the readers do

`reader.replicas` sets their number.

| Moment | What you see |
| --- | --- |
| Before `namespace create` | The reader exits with `namespace_unavailable` (before v0.3.0 `storage_unavailable`). Kubernetes restarts it with growing pauses |
| Before the first content is published | Every request gets `503 publication_unavailable`, also `/readyz`. The reader looks again every `reader.version_check_interval` |
| With API keys, before `writer keys` | The reader refuses every request with an API key. Without OIDC, `/readyz` answers `503` too, so the pods do not become ready |
| Running | A probe asks `/readyz` every 10 s. It costs no storage request |
| The request scheduler fails | The process exits and Kubernetes restarts it. There is no liveness probe |

**A reader stops slowly on purpose.** It accepts connections for 5 s more, because nodes
still send it some. Then it finishes its requests for up to 302 s. All of this fits into
`reader.terminationGracePeriodSeconds`, 310 s by default.

### What the writer does

One pod runs `fyrr writer serve`. An upgrade stops the old pod before it starts the new
one, so two writers never run together. The writer's administration listener
(`writer.serve.admin`, for the write API and SCIM) has no `Service` in the chart.

### Settings of the chart

- **Configuration.** The chart mounts `config` at `/etc/fyrr/fyrr.toml` from a
  `ConfigMap`. A change restarts the pods.
- **More variables.** `reader.env` and `writer.env` take Kubernetes `EnvVar` entries, for
  example with `valueFrom.secretKeyRef`. A `serviceAccountName` can grant access to the
  bucket instead of credentials.
- **Security.** Pods run as the image's non-root user, with a read-only root file system,
  no capabilities and no service-account token.
- **Mirror.** Each reader keeps its mirror in an `emptyDir` at `/cache` and fills it from
  S3 again after a restart. `reader.mirrorSizeLimit` must be larger than
  `reader.mirror_max_bytes`.
- **Memory.** A memory limit in `reader.resources` must be higher than
  `reader.memory_max_bytes`.
- **Writer's disk.** The writer has `emptyDir`s at `/cache`, for vectors and scratch
  files, and at `/tmp`, for the connectors. A new pod embeds again what the lost cache
  held.
- **Your own connectors.** `FYRR_PROVIDER_WHEELS` does not work on the read-only file
  system. [Derive an image](#providers-in-the-image) instead.
- **Metrics.** `metrics.port` opens a port named `metrics` on every pod. Scrape the pods,
  not the `Service`: the endpoint has no authentication, so the `Service` leaves it out
  ([metrics](operations.md#metrics)).
- **Version.** The default image tag is the chart's `appVersion`, the release that ships
  the chart. To run a checkout, build with `scripts/images` and set `reader.image.tag` and
  `writer.image.tag`.

## Many namespaces behind a load balancer

An HTTP reader opens a namespace at the first request that names it in the path, and
mirrors it from then on. Behind a plain load balancer every reader therefore mirrors every
namespace, and each pays for its own cold start and its own downloads. To keep a namespace
on few readers, let the load balancer choose the reader by the namespace. fyrr has no
router of its own, and readers do not know of each other.

### Routes

| Requests | Send to |
| --- | --- |
| `GET` and `HEAD` on `/v1/namespaces/{namespace}/...` | Readers, by namespace |
| `POST` on `/v1/namespaces/{namespace}/query`, `/fetch`, `/aggregate`, `/recall` and `/prewarm` | Readers, by namespace |
| Everything else on `/v1/namespaces/...`: `POST .../documents`, and `PATCH` and `DELETE` on `/v1/namespaces/{namespace}` | The writer's [administration listener](reader-writer.md#the-administration-listener) |
| `GET` and `HEAD` on `/v1/namespaces`, the list of namespaces | Any reader. The writer answers `404` |
| `/mcp` | The readers configured for that namespace |
| With OIDC, `/.well-known/oauth-protected-resource` and `/.well-known/oauth-protected-resource/mcp` | The same readers as `/mcp` |
| For [ChatGPT](connect.md#chatgpt), `/mcp/chatgpt` and, with OIDC, `/.well-known/oauth-protected-resource/mcp/chatgpt` (needs v0.3.0) | The same readers as `/mcp` |

- **Hash the path segment after `/v1/namespaces/`.** With consistent hashing, few
  namespaces move when you add or remove a reader. Hash the namespace and a small replica
  number to use the same N readers for each namespace.
- **Do not split by method alone.** The search routes are `POST` too, and belong to the
  readers.
- **Never hash `/mcp`.** Its path names no namespace: a reader serves `/mcp` for the
  namespace in its own configuration. Route it by host, or give each configured namespace
  its own readers.
- **Keep the discovery paths with `/mcp`.** Another reader answers them `404`, and the
  client cannot sign in.

### API keys or OIDC

| | API keys | OIDC |
| --- | --- | --- |
| Namespaces a reader serves | Any, with the same configuration on every reader | Only its own `namespace.name`. For others it answers `503` |
| How to route | By hash. A request that reaches another reader still works | To the readers configured for the namespace |
| A reader fails | Another reader opens its namespaces from storage. The first query is slow | Only a reader configured for the same namespace can take over |
| List of namespaces, namespace report, `recall` | With a key that has the role | `403`, because an OIDC caller has no `list` or `admin` role |

No data is lost when a reader fails. It holds only a copy of what is in storage.
