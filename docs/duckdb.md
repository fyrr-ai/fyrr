# Query the data with DuckDB

> **In short**
>
> - **DuckDB goes around every permission check of fyrr. Whoever runs these queries can
>   read every document.** Give this access only to administrators and operators who may
>   already read the bucket ([trust boundaries](security.md#trust-boundaries)).
> - Use it for SQL reports, audits of what is indexed, exports and offline evaluations.
> - Check that you read the served version: DuckDB always opens the newest one.
>   [The recipe](#query-the-documents) does that for you.

## Querying the served version with DuckDB

[DuckDB](https://duckdb.org) reads the files of a namespace directly, through its `lance`
extension. [Lance](architecture.md#terms) is the table format that fyrr stores documents
in. Compared with a search through fyrr:

- **No reader is checked.** You get the rows of everybody, those of retired sources
  included. Revoking a right changes nothing here.
- **The newest version is read**, not the served one. It can hold rows that are not
  published yet, or never will be.
- **Internal columns are visible.** [Columns](#columns) lists them.
- **No budget, no limit and no audit** of the reader applies.

## What you need

- DuckDB 1.5.5 and its `lance` extension from the core repository. The recipe was tested
  with this version, on local storage and on an S3-compatible service.
- `jq`, and a `fyrr` binary that can run `writer status`.
- Read access to the storage. For S3, do the [extra setup](#read-from-s3) first.

## Query the documents

1. Get the address of the dataset (`lance_dataset`) and the served version
   (`lance_version`):

   ```sh
   IFS=$'\t' read -r dataset version < <(fyrr writer status | jq -r '[.lance_dataset, .lance_version] | @tsv')
   ```

   Run it in bash, with the [configuration file](configuration.md) of the writer in
   `FYRR_CONFIG` or `--config`. It reads the namespace in `namespace.name`. For another
   namespace of the write API, use a copy of the file that names that one.

   If `$version` is `null`, nothing is published yet and step 2 cannot work.

2. Run your queries between the two version checks. `-bail` stops at the first error:

   ```sh
   duckdb -bail <<SQL
   INSTALL lance;
   LOAD lance;
   -- Manifests are named N.manifest, or 18446744073709551615 - N.manifest.
   CREATE TEMP MACRO newest_lance_version() AS (
     SELECT max(if(n > 9223372036854775807, 18446744073709551615 - n, n))
     FROM (SELECT regexp_extract(file, '(\d+)\.manifest$', 1)::UBIGINT AS n
           FROM glob('$dataset/_versions/*.manifest')));
   SELECT if(newest_lance_version() = $version, 'served', error('not the served version')) AS version_check;
   -- One row per published record: no state markers, no reader hashes.
   CREATE TEMP TABLE documents AS
     SELECT * EXCLUDE (readers, metadata_json, connector_map)
     FROM '$dataset'
     WHERE NOT starts_with(source_id, '__fyrr_state_');
   SELECT if(newest_lance_version() = $version, 'served', error('not the served version')) AS version_check;
   -- Your queries:
   SELECT source_id, count(DISTINCT root_id) AS documents, count(*) AS records
   FROM documents GROUP BY ALL ORDER BY source_id;
   SQL
   ```

3. If it fails with `not the served version`, a commit or a maintenance step is writing,
   or a commit was interrupted. Start again from step 1. After an interrupted commit, the
   newest version holds rows that are not served until the next commit discards them.

Read `'$dataset'` once into a table and query that table, as the recipe does. Every read of
`'$dataset'` opens the newest version again.

## Example queries

The first two use a namespace with the typed attributes `category`, `stock`, `price` and
`active`, and with vectors of 8 dimensions. Put them in place of the query under
`-- Your queries:`.

**A report over attributes:**

```sql
SELECT category, count(*) AS documents, sum(stock) AS stock, round(avg(price), 2) AS avg_price
FROM documents WHERE active GROUP BY ALL ORDER BY category;
```

**The documents nearest to a vector:**

```sql
SELECT root_id, round(array_cosine_distance(vector, [1, 0, 0, 0, 0, 0, 0, 0]::FLOAT[8]), 4) AS distance
FROM documents ORDER BY distance LIMIT 3;
```

**An export to Parquet:**

```sql
COPY documents TO 'documents.parquet' (FORMAT parquet);
```

## Columns

One row is one *record*. A connector document or an API document with
[sections](http-write.md#sections-needs-v030) (needs v0.3.0) can span several
rows with the same `source_id` and `root_id`.

| Column | What it holds |
| --- | --- |
| `source_id`, `root_id`, `record_id` | The source, the document and the record |
| `source_revision` | The revision of the document |
| `record_order` | The place of the record in its document |
| `searchable_text` | The text |
| `vector` | The embedding of the text, or the vector that you wrote |
| `source_uri`, `source_type`, `project`, `author`, `updated_at` | Metadata of the document |
| `attributes` | The labels of a connector document |
| One column for each typed attribute and named vector | Its value, with its type |

The recipe leaves out three internal columns and one kind of row:

- **`readers`**, and the `_fyrr` member of **`metadata_json`**: keyed hashes of
  [reader tokens](architecture.md#terms).
- **`connector_map`**: metadata of the connector.
- **State marker rows**, whose `source_id` starts with `__fyrr_state_`. A deleted document
  leaves one.

## Read from S3

The two parts of the recipe read S3 in different ways. The `lance` extension takes the
standard `AWS_*` environment variables and ignores a DuckDB `CREATE SECRET`. The version
check uses `glob`, which reads through DuckDB's `httpfs` and takes only a secret.

1. Set the environment:

   ```sh
   export AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=… AWS_REGION=…
   ```

   For an S3-compatible service, add its endpoint. Allow plain HTTP for a development
   endpoint only:

   ```sh
   export AWS_ENDPOINT_URL=http://127.0.0.1:9000 AWS_ALLOW_HTTP=true
   ```

2. Build the secret from the same environment. Put it before `CREATE TEMP MACRO` in the
   recipe. On AWS:

   ```sql
   CREATE SECRET (TYPE s3, PROVIDER credential_chain, CHAIN env);
   ```

   For an S3-compatible service:

   ```sql
   CREATE SECRET (TYPE s3, PROVIDER credential_chain, CHAIN env,
     ENDPOINT '127.0.0.1:9000', URL_STYLE 'path', USE_SSL false);
   ```

## Limits

- **You cannot choose a version.** `AT (VERSION => …)` fails with `Catalog type does not
  support time travel`. For a long export or evaluation,
  [copy the namespace](backup.md#backup-and-copy) into a storage that no writer uses and
  query the copy. Its newest version stays the one that was copied.
- **It does not rank as fyrr does.** `lance_vector_search` and `lance_fts` search the
  indexes of fyrr, but they score by the index alone and return state marker rows too. Use
  them, or `array_cosine_distance`, for offline comparisons only.
