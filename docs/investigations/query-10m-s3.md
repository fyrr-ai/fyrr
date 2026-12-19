# Query latency, throughput and memory at 10,000,000 rows on S3

This page is the runbook and the result format for
[#1658](https://github.com/fyrr-ai/fyrr/issues/1658). **Nothing at
10,000,000 rows or on AWS S3 has been measured yet.** The paid run waits
for the owner to agree on an AWS account and a cost ceiling. Until then,
every 10M figure is "not yet measured". The only results committed here
are a dry run on the RustFS fixture. That run shows the format. It is not
a performance figure.

## What `scripts/bench-query` measures

[`scripts/bench-query`](../../scripts/bench-query) drives the native
`fyrr writer serve`, `fyrr writer maintain` and `fyrr reader serve`.
Every timing comes from those processes over HTTP. Memory comes from
`/proc`, and storage reads come from the reader's `/metrics` and
`FYRR_OBJECT_STORE_DIAGNOSTICS`. The script's docstring defines each
measure. In short:

- **Load.** The script writes the first N accepted rows through
  `POST /v1/namespaces/{ns}/documents`. The native import stays held by
  [#133](https://github.com/fyrr-ai/fyrr/issues/133). It then runs
  `writer maintain` until a run merges nothing. A source row is excluded
  and recorded with its position, ID and reason when any of these holds:
  its text is over 16 KiB, it contains a NUL, its ID repeats, or its
  vector is not finite or is zero. The write API refuses the first two.
- **Reference.** In the same pass, the script finds the 11 nearest
  accepted rows of every query by cosine. Rows use their stored
  `float16` values normalized in `float32`, and queries are normalized
  `float32`. The 11th row shows a tie at the cutoff
  (`reference_ties_at_cutoff`).
- **Reconcile.** Before any timing, a strong `count` aggregate on a
  separate reader must equal the loaded rows. Otherwise the run stops.
- **States, per consistency (`cached`, `strong`).** Each state uses its
  own `reader serve` process:
  - `first` starts on an empty mirror.
  - `restart` starts on the mirror that `first` filled once it reported
    `warm_ready`.
  - `warm` is the restarted process after it reports `warm_ready`.

  `first` and `restart` time `/readyz` and then send `--first-queries`
  per lane, one at a time. Each sample records the storage reads made
  while it ran, including the warming that runs at the same time. `warm`
  runs `--queries` per lane at a fixed `--rate`, then a ramp. The ramp
  stops at the first step with an error, a timeout, or less than 95% of
  its rate answered.
- **Lanes.** All lanes return the top 10 with `output: metadata`.
  - `bm25`: `retrieval: lexical`.
  - `ann`: the supplied vector alone.
  - `hybrid`: the query text and the supplied vector. No embedding call
    is made.
- **Latency** of the fixed-rate and ramp phases is open loop: it counts
  from when a request was due. `send_lag_p99_ms` and `driver_busy` show
  when the Python driver itself was behind. The driver uses one core
  because of the GIL. A failing step whose driver used more than 0.8 of
  it is marked `driver_bound` and measures the driver, not the reader.
- **Recall@10.** For the `ann` lane, the script compares returned IDs
  with the exact reference for the same query IDs, and reports matched
  of total, queries below 5 and queries at 0. This is nearest-neighbor
  agreement, not relevance.
- **Peak RSS.** `VmHWM` of each reader process, read when the process
  stops and at the end of each phase.

## Result files (the form #1657 reads)

`measure --out DIR` writes the following files:

| File | Holds |
| --- | --- |
| `run.json` | The facts of the run: `date`, `commit`, `tree_clean`, `version`, `binary_sha256`, `hardware` (CPU, memory, kernel, EC2 instance type, region and AZ from IMDSv2), `storage` (kind, region and prefix, with the bucket name left out), `corpus` (dataset, revision, rows, dimensions and excluded rows by reason), the load, `reconcile`, every non-default reader setting, the query IDs, the phases with their storage counters and driver CPU, and the `load`, `measure` and `report` commands |
| `samples.jsonl.gz` | One line per request: state, consistency, lane, phase, ramp step, query ID, status and error code, `latency_ms`, `service_ms`, `send_lag_ms`, hit IDs (outside the ramp) and, for serial queries, their storage reads |
| `reference.json.gz` | The exact 11 nearest IDs and scores of each measured query |
| `report.json` | Computed from the three files above only: per state, consistency, lane and phase, `n`, errors, timeouts, p50/p90/p99/max, achieved QPS, peak RSS, storage requests, bytes and mirror hits per query, recall@10, and per lane the highest step that held (`sustained_zero_error_qps`) |

`scripts/bench-query report DIR...` recomputes `report.json` from the
raw samples. It exits 1 and names every value that differs, such as
`DIR: .results[3].p90_ms: report 8.3, samples 7.3`. The samples hold IDs
and timings only, with no passage text and no raw responses, as #1365
requires.

## Dry run on the RustFS fixture

[`query-10m-s3/dry-run-fixture/`](query-10m-s3/dry-run-fixture/) is a
complete run of the harness at commit `2057d1c34`. The binary was the
**development** build (`fyrr 0.1.1 (full build)`). Storage was the
RustFS container of `scripts/s3-fixture` on the same host
(12th Gen Intel Core i9-12900H, 20 logical CPUs, 31 GiB, Linux
7.0.0-44). Other checkouts were building on that host at the time.

The corpus was the first 3,990 passages of shard `00` of
`CohereLabs/msmarco-v2.1-embed-english-v3` at
`e78737fe92ac1b783211b705c12207ca75fcc9b7`, with their frozen 1,024-dimension
`float16` vectors. They were fetched with HTTP range requests and
truncated to 4,000 rows. The queries were the first 200 of the 1,677. The
count reconciled to 3,990, no row was excluded, and the reference had no
tie at the cutoff. There were 10,560 samples. `report` reproduces the
report. `cleanup.json` records the deletion of the namespace.

```sh
scripts/s3-fixture start; eval "$(scripts/s3-fixture env)"
uv run --no-project --with numpy==2.3.5 python scripts/bench-query load \
  --work target/bq-dry --binary target/debug/fyrr --storage fixture \
  --dataset msmarco --source target/msmarco-prefix \
  --revision e78737fe92ac1b783211b705c12207ca75fcc9b7 --rows 3990 --write-rows 1000
uv run --no-project --with numpy==2.3.5 python scripts/bench-query measure \
  --work target/bq-dry --out docs/investigations/query-10m-s3/dry-run-fixture \
  --trial dry-run-fixture --queries 200 --first-queries 5 --rate 10 \
  --ramp 10,20,40,80,160 --step-seconds 5 --warm-limit 600
scripts/bench-query report docs/investigations/query-10m-s3/dry-run-fixture
scripts/bench-query cleanup --work target/bq-dry
```

The run reached every path of the harness: both consistencies, three
states, three lanes, the ramp, recall (2,000 of 2,000 in `warm`) and two
storage requests per `strong` query (`GET`). These are not performance
figures.

Two earlier fixture runs on the same corpus showed something the
10M run should watch for. A few seconds into a `strong` ramp step, every
`strong` query waited for one common moment, about 3.75 s after the step
began. Meanwhile the reader answered `503 busy`, which counted 22 and
106 errors at 10 and 80 queries per second. Queries resumed at about 6 ms
once the wait ended. The final run did not repeat it. `cached` queries
never showed it.

## Runbook for the 10M AWS run

The owner approves the account, the region (`eu-west-1`, as in #1652)
and the cost ceiling below before step 1. Every resource carries the tag
`fyrr-bench=1658`.

1. **Budget.** Create an AWS Budgets cost budget for the tag, with
   alerts at 50% and 100% of the ceiling.
2. **Bucket.** Create an S3 Standard bucket in the region with SSE-S3,
   Block Public Access on and versioning off. Versioning off matters
   because `writer namespace delete` removes only current versions.
   Optionally, to cross-check request counts, add a CloudWatch request
   metrics filter on the prefix:
   `aws s3api put-bucket-metrics-configuration --bucket BUCKET --id fyrr-bench
   --metrics-configuration '{"Id":"fyrr-bench","Filter":{"Prefix":"fyrr-bench/"}}'`.
3. **Instance.** Launch one `r6id.4xlarge` (16 vCPU, 128 GiB, one
   950 GB NVMe) in the same region, on Ubuntu 24.04 with a 100 GiB gp3
   root volume. Use a public subnet that has an **S3 gateway endpoint**
   and no NAT gateway, so S3 traffic is free. Give it an instance profile
   limited to `s3:GetObject`, `PutObject`, `DeleteObject`, `ListBucket`
   and `AbortMultipartUpload` on `BUCKET` and `BUCKET/fyrr-bench/*`.
   Format and mount the NVMe at `/data`.
4. **Build.** Run the following on the instance at the commit to
   measure:
   `git clone … && cd fyrr && git checkout COMMIT && scripts/doctor --local
   && scripts/cargo build --release --locked -p fyrr`.
   Then run `scripts/bench-query --self-test`.
5. **Dataset.** Six shards hold 11,376,563 rows, at least 10,000,000
   accepted. The download is 26.0 GB:

   ```sh
   uvx --from 'huggingface_hub[cli]' hf download CohereLabs/msmarco-v2.1-embed-english-v3 \
     --repo-type dataset --revision e78737fe92ac1b783211b705c12207ca75fcc9b7 \
     --local-dir /data/msmarco \
     --include 'passages_jsonl/msmarco_v2.1_doc_segmented_0[0-5].json.gz' \
     --include 'passages_npy/msmarco_v2.1_doc_segmented_0[0-5].npy' \
     --include 'queries_jsonl/queries.jsonl.gz'
   ```

6. **Load.** Run this once. It also builds the exact reference over all
   1,677 queries. Use numpy from PyPI: the reference scan takes about
   5 minutes with OpenBLAS, against about 2.5 hours with Ubuntu's
   reference BLAS.

   ```sh
   export FYRR_BENCH_S3_URI=s3://BUCKET/fyrr-bench FYRR_BENCH_S3_REGION=eu-west-1
   PY="uv run --no-project --with numpy==2.3.5 python"
   $PY scripts/bench-query load --work /data/bq --binary target/release/fyrr \
     --storage s3 --dataset msmarco --source /data/msmarco \
     --revision e78737fe92ac1b783211b705c12207ca75fcc9b7 --rows 10000000 \
     --write-rows 10000 --write-clients 8 --writer-threads 16 --maintain-step 2h
   ```

7. **Two trials.** Each trial reconciles the count first and then runs
   both consistencies through the three states. A trial takes about
   1.5 hours: about 10 minutes of fixed rate and 21 minutes of ramp per
   consistency, plus the warm-ups. If the reader exits with
   `preparation_budget_impossible` before `/readyz` answers, raise
   `--memory-max-mib`; `run.json` records the value.

   ```sh
   for t in 1 2; do
     $PY scripts/bench-query measure --work /data/bq \
       --out docs/investigations/query-10m-s3/trial-$t --trial $t \
       --memory-max-mib 98304 --mirror-max-bytes 400000000000 \
       --first-queries 10 --rate 8 --ramp 8,16,32,64,128,256,512 --step-seconds 60
   done
   scripts/bench-query report docs/investigations/query-10m-s3/trial-1 \
     docs/investigations/query-10m-s3/trial-2
   ```

8. **Cleanup.** Record each step in the trial directory.

   ```sh
   scripts/bench-query cleanup --work /data/bq > docs/investigations/query-10m-s3/cleanup.json
   aws s3 ls s3://BUCKET/fyrr-bench/ --recursive --summarize   # Total Objects: 0
   aws s3api delete-bucket-metrics-configuration --bucket BUCKET --id fyrr-bench
   aws s3 rb s3://BUCKET                                        # if it was made for this run
   aws ec2 terminate-instances --instance-ids ID
   aws ec2 describe-instances --instance-ids ID --query 'Reservations[].Instances[].State.Name'
   ```

   Delete the security group, key pair and budget afterwards. Commit the
   two trial directories and `cleanup.json`, and fill in this page from
   each `report.json`. Add the per-query request cost to
   [storage costs](../storage-costs.md).

## Estimated AWS cost

The estimate uses on-demand prices in `eu-west-1`. The rate for
`r6id.4xlarge` is $1.344/h from third-party price lists. Check it
against the AWS price page on the day. S3 request prices are those of
[storage costs](../storage-costs.md). The duration is an estimate. At
3,000,000 × 128 the load took 64 minutes of writes and 36 minutes of
merge with two writer threads ([million-row query](million-row-query.md)).
That gives 6–12 hours for 10,000,000 × 1,024 on 16 threads.

| Item | Basis | Estimate |
| --- | --- | ---: |
| EC2 `r6id.4xlarge` | 2 h setup, build and download; 6–12 h load and maintain; 3 h for two trials; 0.5 h cleanup: 12–18 h | $16–24 |
| EBS gp3 root, 100 GiB | $0.088 per GB-month for 1 day | $0.30 |
| S3 storage | Up to ~100 GB before cleanup (20.5 GB of `float16` vectors, text, indexes and old versions) for 2 days at $0.023 per GB-month | $0.15 |
| S3 writes | ~1,000 write requests at ~27 `PUT` and ~5 `LIST` each (#1652), with multipart parts and maintenance rewrites: ~100,000 at $0.005 per 1,000 | $0.50 |
| S3 reads | Load polling, 10 mirror fills, and two `GET`s per `strong` query (~400,000 per trial): ~1,000,000 at $0.0004 per 1,000 | $0.40 |
| Data transfer | S3 to EC2 in one region through the gateway endpoint, and inbound from Hugging Face | $0 |
| CloudWatch request metrics (optional) | 16 metrics for 2 days | $0.50 |
| **Total** | | **~$18–26** |

We recommend a ceiling of **$100**. It covers a second load, a slower
merge, or a 3× overrun of instance time. A NAT gateway in the path would
add $0.048 per GB processed, about $5–10 for this data, so the runbook
uses a gateway endpoint. Two independent loads instead of two trials on
one load would add 6–12 instance hours, or $8–16.

## Not measured, and limits

- **10M on AWS.** Every figure waits for the approval above.
- **Billed requests.** The request counts are Fyrr's own counters and
  diagnostics. Retries inside Lance's native transport, and pagination,
  can raise what AWS bills. The CloudWatch filter in step 2 cross-checks
  the counts.
- **One host.** The driver runs on the reader's instance and takes up to
  one core. Read a step marked `driver_bound` as a limit of the driver.
- **Reader defaults.** Probes and candidate depth stay at their defaults
  unless `--reader-setting` changes them, and `run.json` records any
  change. The #1365 recall figures used 256 probes with a pool of 1,200.
