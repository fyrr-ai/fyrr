# A team server with Docker Compose

Give each person a key and one HTTPS address. Ask about backups with either
sample key. Ada can search the handbook. Grace can also find the payroll page.

For company sign-in, start with [Google or Microsoft through Keycloak](team-login.md) in a fresh project.

## Start on one Linux host

Use Docker Compose 2.23.1 or later, Bash, OpenSSL, curl and jq. From a checkout
of fyrr, copy the [example](../examples/team-server/compose.yaml) and
[sample folders](../examples/quickstart) outside the checkout. Generate fresh
secrets once. Keep the identity key for the life of this index.

```bash
mkdir -m 700 "$HOME/fyrr-team" &&
  cp -R examples/team-server examples/quickstart "$HOME/fyrr-team/"
cd "$HOME/fyrr-team/team-server"
(
  umask 077
  set -C
  {
    echo FYRR_HOST=localhost
    echo FYRR_PORT=19443
    echo "FYRR_IDENTITY_KEY=$(openssl rand -hex 32)"
    echo "ADA_KEY=fyrr_key_$(openssl rand -hex 32)"
    echo "GRACE_KEY=fyrr_key_$(openssl rand -hex 32)"
  } > .env
)
docker compose up --wait
docker compose cp caddy:/data/caddy/pki/authorities/local/root.crt ./root.crt
```

Caddy publishes the HTTPS port on all interfaces. Restrict it to your team.
The first start downloads and verifies the embedding model. The model server
has no route out. Only the writer mounts the two folders, both read-only.

Both writer and reader use the full `fyrr` image. Local storage checks the
owner's UID. Both run as 10001, while `fyrr-reader` runs as 65532. The reader
mounts the index read-only and keeps its own cache.

If startup fails, check `docker compose logs writer reader model`. For private
folders or a private `fyrr.toml`, grant the mapped UID access. This works
with rootless Docker too. Install the `acl` package for `setfacl`.

```bash
host_uid=$(docker compose run --rm --no-deps --entrypoint cat writer /proc/self/uid_map |
  awk '$1 <= 10001 && 10001 < $1 + $3 {print $2 + 10001 - $1}')
test -n "$host_uid" && setfacl -m "u:${host_uid}:r" fyrr.toml &&
  setfacl -R -m "u:${host_uid}:rX" -m "d:u:${host_uid}:rX" ../quickstart/{handbook,payroll}
docker compose up --wait --force-recreate
```

## Check access

```bash
for key in ADA_KEY GRACE_KEY; do
  sed -n "s/^$key=/Authorization: Bearer /p" .env |
    curl -fsS --cacert root.crt -H @- -H 'Content-Type: application/json' \
      -d '{"query":"backup","limit":10}' https://localhost:19443/v1/namespaces/team/query |
    jq -r '.hits[] | .source_id + "/" + .root_id'
done
```

Expect four handbook pages each and `payroll/salaries.md` only for Grace.
If one folder is still missing, retry after the next commit. Replace the
sample files with your own. Every key with `grp:team` can read every file in
`handbook`. Only `grp:finance` can read `payroll`. To add a public wiki,
edit and uncomment the [MediaWiki](connectors/mediawiki.md) block in
[fyrr.toml](../examples/team-server/fyrr.toml). The connector is
[checked daily](connectors/README.md).

## Add a source

Follow the page of the [connector](connectors/README.md#all-connectors) for its credential
and its `[[sources]]` block, with these differences:

- Put the credential into `.env`. With [company sign-in](team-login.md), use `.env.keys`,
  because the writer does not get `.env` there.
- Choose who can read the source. With `permissions = "fixed"`, **everybody in `readers` can
  read every document of the source**. Use a group from `fyrr.toml`: `grp:team`, or with
  company sign-in the long `grp:keycloak:…` ID of the `handbook` source. Leave out
  `intervals.permissions` and `intervals.members`.
- With `permissions = "sync"`, which is also the default, leave `readers` out.
  [Set up synchronized access](connectors/access.md#set-it-up) first.
- To index another folder, also mount it under `writer` → `volumes` in `compose.yaml`, like
  `handbook`. The source needs the path inside the container. Its results have
  [no link that other people can open](connectors/local-files.md#documents).

**To search source code on GitHub, keep `code = true`** from the connector's block. Without
that line, fyrr leaves the source files out.

A GitHub App key has several lines. Single quotes keep them together. With company sign-in,
write to `.env.keys` here too.

```bash
(umask 077; printf "FYRR_GITHUB_APP_KEY='%s'\n" "$(cat fyrr.private-key.pem)" >> .env)
```

Recreate the writer, then try the source by its `id`. The dry run writes nothing, but it can
read the entire source.

```bash
docker compose up --wait --force-recreate --no-deps writer
docker compose exec writer fyrr writer sync github --dry-run
docker compose logs writer
```

For Slack, GitHub, Notion, Linear and SharePoint with `sites`,
[`fyrr writer check github`](cli.md#check-a-source) is a quicker test of the credential
(needs v0.3.0).

## Test your own questions

Before opening search to the team, check that one person can find a page
and another cannot read it. Run [check-questions](../examples/team-server/check-questions)
with Python 3.11 or later from the copied `team-server` folder. This command
uses the two sample keys and trusts the local CA for this run.

```bash
FYRR_CHECK_ADA="$(sed -n 's/^ADA_KEY=//p' .env)" \
FYRR_CHECK_GRACE="$(sed -n 's/^GRACE_KEY=//p' .env)" \
SSL_CERT_FILE="$PWD/root.crt" \
  ./check-questions https://localhost:19443/v1/namespaces/team questions.jsonl
```

The first two lines should find the backup and payroll pages. The third
should say `hidden`. The last line counts each outcome.

Copy [questions.jsonl](../examples/team-server/questions.jsonl) for your
own checks. Keep it private. Write one JSON object per line, in UTF-8.

```jsonl
{"person":"GRACE","question":"What are the salary bands for 2026?","expect":"payroll/salaries.md"}
{"person":"ADA","question":"What are the salary bands for 2026?","expect":"nothing","document":"payroll/salaries.md"}
```

- Use an uppercase alias like `ADA`. Set `FYRR_CHECK_ADA` to that person's
  access token or API key in the environment. Keep credentials out of the
  file and command arguments. For your own server, use its HTTPS address
  and namespace. Omit `SSL_CERT_FILE` for a publicly trusted certificate.
- Use the exact `source_uri` link or `source_id/root_id` from a
  [search hit](http-search.md). A link must start with a URI scheme
  such as `https://`, `file://` or `urn:`. For a write API document
  without a scheme, use `_api/<id>`.
- A match ranks `first` or `top five`
  (places two through five). Otherwise the script reports `missing`.
- With `"expect":"nothing"`, name the forbidden page in `document`.
  Other hits are fine. The page must be absent from all returned hits
  (up to 75) and [fetch](mcp-tools.md#fetch) must return no document.
  Check the same page with someone who has access to catch a mistyped ID.
- The script exits nonzero for `missing`, `exposed` or `error`. A refused,
  failed, stale, truncated or degraded search is an error. Check the
  credential, reader and embedding service before repeating the test.

**For a source with `permissions = "sync"`, only real user accounts prove
access.** Use each person's own access token. API keys test fixed grants.

### Repeat after withdrawing a right

First confirm that the person can find the page. Remove their access at
the source, keeping the account active. Change their case to
`"expect":"nothing"`, move the old ID or link to `document` and rerun the
check with the same account. Expect `hidden`. A revoked token that gets
`401` cannot prove that the page is hidden.

Allow for any read in progress, the next permissions, membership or directory
interval, the read itself and the writer's commit. In this example the
writer can wait five seconds to start the commit. Allow up to two more
five-second reader checks after publication. If the read or publication
fails, old rights can remain indefinitely. See [revocation](security.md#revocation).

## Give the team an address

Set `FYRR_HOST` in `.env` to a name that resolves to the server, without a
scheme, port or path. After a host or configuration change run
`docker compose up --wait --force-recreate`.

- **Private** — Use a name like `fyrr.internal`. Caddy uses its own CA for
  `.internal` and `localhost`. Give clients only `root.crt` over a trusted
  channel. Import it as a trusted root in the client's certificate store and
  restart the client. For curl, use `--cacert root.crt` as above.
- **Public** — Point public DNS at the server and set `FYRR_PORT=443`.
  Allow inbound TCP 443 to Caddy for [automatic HTTPS](https://caddyserver.com/docs/automatic-https).
  Caddy obtains and renews a public certificate. Omit `--cacert` for it.
  If the CA cannot reach the server, Caddy's [DNS challenge](https://caddyserver.com/docs/automatic-https#dns-challenge)
  needs a build with your DNS provider's module and credentials for that provider.
  Rootless Docker may need a higher `FYRR_PORT` or [permission to bind port 443](https://docs.docker.com/engine/security/rootless/tips/#exposing-privileged-ports).

Give each person just their own key through a secret manager. Set `FYRR_API_KEY`
in the client's environment. With a v0.3.0 reader, send them the
[setup page](connect.md#the-team-setup-page) at your server address, for
example `https://fyrr.internal:19443/`. The pinned 0.2 image serves no page.

Use the **HTTP with an API key** block for
[Claude Code](connect.md#claude-code), [Codex](connect.md#codex),
[Cursor](connect.md#cursor), [VS Code](connect.md#vs-code) or
[OpenCode](connect.md#opencode), using your server URL, such as
`https://fyrr.internal:19443/mcp`. [Claude Desktop](connect.md#claude-desktop)
uses a connector form and needs an address reachable and trusted from Anthropic.

## Add or revoke a person

These steps use the standalone server, whose writer reads `.env`. With
company sign-in, manage people in the directory and follow
[Add a key for a script](team-login.md#add-a-key-for-a-script) for API keys.
That setup uses `.env.keys` and different group IDs.

For a new handbook reader, pick a unique name and run this once per person.
The writer publishes the complete key list at startup and the grants at
its next commit. Allow the reader another version check.

```bash
echo "SAM_KEY=fyrr_key_$(openssl rand -hex 32)" >> .env
cat >> fyrr.toml <<'TOML'

# BEGIN sam
[[identity.api_keys]]
name = "sam"
key = { env = "SAM_KEY" }
readers = ["grp:team"]
# END sam
TOML
docker compose up --wait --force-recreate --no-deps writer
```

To revoke Sam, remove both the declaration and the secret. Leave the other
keys in place. Recreate the writer so it publishes the new set. Check the
writer logs for a successful `writer keys` result.

```bash
sed -i '/^# BEGIN sam$/,/^# END sam$/d' fyrr.toml
sed -i '/^SAM_KEY=/d' .env
docker compose up -d --force-recreate --no-deps writer
docker compose logs writer
```

In [one Linux run](assets/team-server-run.json) with five notes, a search with
Sam's key first returned `401` after 4.75 seconds from the first edit. We polled
about five times a second. The reader checks every five seconds. Allow up to two checks
**after publication**. If the writer fails, the old key can still work.
See [revocation](security.md#api-keys).

## Back up and update

Anyone with Docker access or direct access to the index volume, a backup or
an equivalent bucket can read all the documents, bypassing [access checks](security.md#trust-boundaries).
Keep the backup encrypted and off the server. It includes the CA private key.
Save the source folders, `.env`, `compose.yaml` and `fyrr.toml` with it.
Keep the index's extended attributes. `docker compose cp` drops
`user.fyrr.version`, leaving the restored index unreadable.

```bash
backup=$(mktemp -d ../backup.XXXXXXXX)
docker compose stop writer reader caddy
docker compose run --rm --no-deps -T --entrypoint tar writer \
  --xattrs -C /home/fyrr -cf - index > "$backup/index.tar"
docker compose cp caddy:/data - > "$backup/tls.tar"
docker compose start writer reader caddy
```

To restore, use a fresh Compose project with empty volumes and all services
stopped. Restore the folders and configuration files first. Keep the same
identity key and set `backup` to the backup directory. The writer unpacks the
index as UID 10001.

```bash
docker compose run --rm --no-deps -T --entrypoint tar writer \
  --xattrs --xattrs-include='user.*' -C /home/fyrr -xpf - < "$backup/index.tar"
docker compose run --rm --no-deps -T --entrypoint tar caddy -C / -xpf - < "$backup/tls.tar"
docker compose run --rm --no-deps -T --entrypoint fyrr writer writer verify
```

Apply the current keys and permissions before reopening access through Caddy.

```bash
docker compose up --wait
```

To update, [check compatibility](upgrades.md#compatibility), change the shared
image tag in `compose.yaml`, then run these commands and repeat the access check.

```bash
docker compose pull
docker compose up --wait --force-recreate
```
