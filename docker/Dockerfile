# The two images of the one fyrr binary:
#   --target fyrr-reader  reader-only build: no writer, no Python
#   --target fyrr         full build, the Python interpreter, the connector
#                         SDK and the bundled providers (the binary itself
#                         contains no Python and finds the interpreter next
#                         to itself, in /usr/local/bin)
# Build from the repository root; scripts/images builds, tests and measures
# both. Base images are pinned by digest; both runtimes are Debian 13, like
# the builder, so the binary's glibc matches.
#
# BINARIES selects where the two binaries come from:
#   builder   (default) compile them here with scripts/lib.sh release_binaries
#   prebuilt  copy fyrr and fyrr-reader from the `release` build context
#             (--build-context release=<dir>); nothing is compiled. The
#             release pipeline packages scripts/release's binaries this way.
ARG BINARIES=builder
ARG RUST_IMAGE=rust:1.100.1-trixie@sha256:197e079cca950a0a98a9f397bc58ba4a2f5880904437a92cd43c02bf42245401
ARG PYTHON_IMAGE=python:3.13.18-slim-trixie@sha256:608ead88b4be5e5f73e861b3fc7cc07076c9565a907051140a252e4d7be36534
ARG READER_IMAGE=gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.12.21@sha256:a7aed3216253ee804de3e2d8afa5073baa1a177335345d43845cd4165e43b711

FROM ${UV_IMAGE} AS uv

# Builds both binaries in one cargo target (cache mounts keep the registry,
# git checkouts and target between builds).
FROM ${RUST_IMAGE} AS builder
ARG CARGO_BUILD_JOBS=4
ENV RUSTUP_TOOLCHAIN=1.100.1 \
    CARGO_TARGET_DIR=/cache/target
WORKDIR /src
COPY scripts/lib.sh scripts/pins.env scripts/
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates crates
COPY connectors/src/fyrr_connectors/failure_codes.txt connectors/src/fyrr_connectors/
# Worktrees can supply source mtimes older than the shared Cargo cache.
# Refresh workspace inputs under the cache lock; versioned dependencies stay cached.
# BuildKit owns these cache mounts; use the builder's Cargo without the host mbx wrapper.
RUN --mount=type=cache,id=fyrr-cargo-registry,sharing=locked,target=/usr/local/cargo/registry \
    --mount=type=cache,id=fyrr-cargo-git,sharing=locked,target=/usr/local/cargo/git \
    --mount=type=cache,id=fyrr-cargo-target,sharing=locked,target=/cache/target \
    bash -c 'source scripts/lib.sh; unset -f cargo; \
    find crates connectors -type f -exec touch {} +; \
    release_binaries /out'

FROM scratch AS prebuilt
COPY --from=release fyrr fyrr-reader /out/

FROM ${BINARIES} AS binaries

# The connector SDK wheel and its pinned runtime requirements (uv.lock, with
# hashes): the SDK's own and those of the bundled providers that are built
# (documents, google-drive, notion, github, slack, jira, jira-dc, asana, azure-blob, azure-devops, airtable, bookstack, box, onedrive, outlook, outlook-calendar, sharepoint, shortcut, teams, onenote, clickup, trello, coda, dropbox, nextcloud, gcs, gitbook, google-calendar, google-chat, bitbucket, granola, guru, miro, zoom, servicenow, snowflake, zendesk, postgresql, s3, smb, salesforce, dynamics-365, discord, discourse, discourse-api, mattermost, paperless-ngx, mediawiki, mediawiki-bot, rss, web, zulip, intercom, hubspot, gmail, imap, linear, monday, youtrack, confluence, confluence-dc, outline, gitlab, gitea and forgejo extras).
# The testkit extra and dev tools stay out.
# The SDK is pure Python: the runtime's slim base builds it, and a builder pulls
# no second Python image.
FROM ${PYTHON_IMAGE} AS sdk
COPY --from=uv /uv /usr/local/bin/uv
# The image pins Python independently of the development interpreter.
ENV UV_PYTHON_PREFERENCE=only-system UV_PYTHON_DOWNLOADS=never \
    UV_PYTHON=/usr/local/bin/python3.13
COPY schemas/connector-batch.schema.json schemas/connector-document-changes.arrow.json schemas/connector-provider.schema.json /src/schemas/
COPY connectors /src/connectors
RUN uv build --wheel --out-dir /dist /src/connectors \
    && uv export --project /src/connectors --frozen --no-dev --no-emit-project \
        --extra documents --extra google-drive --extra notion --extra github --extra slack --extra jira --extra jira-dc --extra asana --extra azure-blob --extra azure-devops --extra airtable --extra bookstack --extra box --extra onedrive --extra onenote --extra teams --extra sharepoint --extra shortcut --extra outlook-calendar --extra outlook --extra clickup --extra trello --extra coda --extra dropbox --extra nextcloud --extra gcs --extra gitbook --extra google-calendar --extra google-chat --extra bitbucket --extra granola --extra guru --extra miro --extra zoom --extra servicenow --extra snowflake --extra zendesk --extra postgresql --extra s3 --extra smb --extra salesforce --extra dynamics-365 --extra discord --extra discourse --extra discourse-api --extra mattermost --extra paperless-ngx --extra mediawiki --extra mediawiki-bot --extra rss --extra web --extra zulip --extra intercom --extra hubspot --extra gmail --extra imap --extra linear --extra monday --extra youtrack --extra confluence --extra confluence-dc --extra outline --extra gitlab --extra gitea --extra forgejo \
        --format requirements-txt --output-file /dist/requirements.txt

FROM ${READER_IMAGE} AS fyrr-reader
COPY --from=binaries /out/fyrr-reader /usr/local/bin/fyrr
COPY LICENSE NOTICE /usr/share/doc/fyrr/
# distroless :nonroot runs as uid 65532.
USER 65532:65532
LABEL org.opencontainers.image.source="https://github.com/fyrr-ai/fyrr" \
      org.opencontainers.image.licenses="Apache-2.0" \
      io.modelcontextprotocol.server.name="io.github.fyrr-ai/fyrr"
ENTRYPOINT ["/usr/local/bin/fyrr"]
CMD ["--help"]

FROM ${PYTHON_IMAGE} AS fyrr
RUN useradd --uid 10001 --create-home --home-dir /home/fyrr --shell /usr/sbin/nologin fyrr \
    && install -d -m 0700 -o fyrr -g fyrr /state
# The third-party wheels in a layer of their own, which only a change of
# requirements.txt rebuilds; a change of the SDK alone rebuilds the small one below.
RUN --mount=type=bind,from=sdk,source=/dist/requirements.txt,target=/tmp/requirements.txt \
    pip install --no-cache-dir --disable-pip-version-check --require-hashes --no-deps \
        -r /tmp/requirements.txt
RUN --mount=type=bind,from=sdk,source=/dist,target=/dist \
    pip install --no-cache-dir --disable-pip-version-check --no-deps /dist/fyrr_connectors-*.whl
COPY --from=binaries /out/fyrr /usr/local/bin/fyrr
COPY LICENSE NOTICE /usr/share/doc/fyrr/
COPY docker/fyrr-entrypoint /usr/local/bin/fyrr-entrypoint
USER 10001:10001
WORKDIR /home/fyrr
LABEL org.opencontainers.image.source="https://github.com/fyrr-ai/fyrr" \
      org.opencontainers.image.licenses="Apache-2.0" \
      io.modelcontextprotocol.server.name="io.github.fyrr-ai/fyrr"
ENTRYPOINT ["/usr/local/bin/fyrr-entrypoint"]
CMD ["--help"]
