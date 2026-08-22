# Lab 4.1 User Guide — Glue ETL with PySpark

My notes from building a real transformation job: Terraform for the infrastructure, PySpark
for the logic, and tests that check the output rather than trusting the logs.

---

## Why this lab matters

The previous labs moved data and described it. This one is the first that *changes* it —
and that makes it the first lab where being wrong is expensive. A broken ingestion pipeline
is visible: nothing arrives. A broken transformation is invisible: something arrives, it
looks plausible, dashboards render, and the numbers are quietly wrong for months.

That shaped how I built this. The interesting work wasn't writing Spark code; it was
noticing that the brief's code *runs successfully while producing wrong data*, and building
the checks that catch that.

---

## The mental model

**Glue is managed Spark.** You supply a script and a worker count; AWS provisions a cluster,
runs it, and tears it down. You pay per DPU-second while it runs and nothing between runs.
The trade is control: you don't tune the cluster, you pick a worker type and a number.

**DPU / worker.** One `G.1X` worker = 4 vCPU, 16 GB, 1 DPU. Minimum 2 for a Spark job (one
coordinates, one executes). `G.2X` doubles both. Scale up when a single partition doesn't
fit in memory; scale *out* when there are simply many partitions.

**Lazy evaluation.** `withColumn`, `filter`, `join` build a plan; nothing runs until an
*action* — `count()`, `show()`, `write()`. This is why `.cache()` matters: without it, each
`count()` re-executes the entire upstream chain from S3.

**Partitions.** Spark splits data into partitions and processes them in parallel, one task
per partition per core. This is why the output is 4 Parquet files, not 1 — each writer task
produces its own file. Perfectly normal, and the reason `_SUCCESS` exists: it's the marker
that says all tasks finished.

**Schema on read.** Nothing enforces a schema when the CSV lands in `raw/`. The schema is
imposed when the job reads it. Flexible, and the reason a transformation job has to be
defensive about literally every field.

---

## What I built

### Transform logic separated from Glue

The `awsglue` imports live inside `main()`, not at module top level:

```python
def transform_customers(df: DataFrame) -> DataFrame:   # pure PySpark, no Glue
    ...

def main():
    from awsglue.context import GlueContext   # only imported when running in Glue
    ...
```

That one structural choice is what makes `jobs/test_transform.py` possible — the transform
can be imported and exercised with a plain local `SparkSession`, no AWS account, no DPU
charges, no 2-minute cluster start per iteration. A job you can only test by deploying it is
a job you will test rarely.

### Paths as job parameters

```hcl
"--raw_path"       = "s3://${var.bucket_id}/${var.raw_prefix}/customers/"
"--processed_path" = "s3://${var.bucket_id}/${var.processed_prefix}/customers/"
"--rejected_path"  = "s3://${var.bucket_id}/${var.rejected_prefix}/customers/"
```

The brief hard-codes the bucket name in the Python with `ACCOUNT_ID = "123456789012"  #
CHANGE THIS!`. That makes the script unrunnable in any other account and unreviewable in
git — you cannot tell a real edit from someone's account ID. Parameters mean the same script
runs in dev and prod with different arguments, which is also how you'd promote it.

The script is uploaded by Terraform from `jobs/`, so git is the source of truth. Editing in
the Glue console would make the console authoritative and the repo a lie.

### Read everything as strings

```python
raw = spark.read.csv(args["raw_path"], header=True, inferSchema=False)
```

The brief uses `inferSchema=True`. That samples the column, guesses a type, and NULLs
anything that disagrees — on the exact columns this job exists to repair. `signup_date`
holds both `2024-01-15` and `01/15/2024`; a type guess picks one shape and silently discards
the other. Read as string, parse deliberately, decide what a failure means.

### Standardise before deduplicating

Order is the whole game:

```python
standardised = df.withColumn("email", F.lower(...)).withColumn("country", ...)
ranked = standardised.withColumn("_rank", F.row_number().over(window))
```

The brief deduplicates first. At that point `JOHN@EXAMPLE.COM` and `john@example.com` are
different strings and `usa` and `US` are different countries, so the dedupe is comparing
noise. Standardise first and the duplicates are actually identical, which is what makes the
comparison meaningful.

And I used `row_number()` over a window rather than `dropDuplicates(["customer_id"])`:

```python
Window.partitionBy("customer_id").orderBy(
    F.col("data_quality_score").desc(),
    F.col("signup_date").asc_nulls_last(),
)
```

`dropDuplicates` keeps whichever row Spark happened to encounter first, which depends on
partitioning and can differ between runs on identical input. Explicit ordering says *which*
duplicate survives — the most complete one — and makes the job reproducible.

### A quality score that measures something

```python
populated = sum(F.when(F.col(c).isNotNull(), 1).otherwise(0) for c in QUALITY_COLUMNS)
scored = standardised.withColumn("data_quality_score", F.round(populated / F.lit(4), 2))
```

The brief writes `lit(0.95)` — a constant. Every row scores 0.95 whether it's complete or
almost entirely empty, so the column is worse than useless: it looks like a signal and
carries none. Mine is the fraction of business columns populated, computed per row.

The ordering detail that matters: scoring happens *before* the `unknown`/`XX` defaults are
applied. Fill first and every row scores 1.0, because the sentinel is not null.

### Empty string is not null

```python
def _blank_to_null(column):
    return F.when(F.trim(column) == "", None).otherwise(F.trim(column))
```

CSV has no NULL. A missing value arrives as `""`, which `coalesce()` happily treats as
present. Without this helper, the "fill missing status with unknown" step never fires for
the row that actually has a missing status. This is the single most common CSV-handling bug
I've seen, and it's silent.

### Country mapping, not `upper()`

The brief's `upper(col("country"))` produces `USA` and `CANADA` — then claims in its own
output table that the result is `US` and `CA`. It isn't. Uppercasing normalises *case*, not
*vocabulary*. Real standardisation needs a mapping:

```python
COUNTRY_ALIASES = {"USA": "US", "CANADA": "CA", "UNITED KINGDOM": "GB", "GHANA": "GH", ...}
```

At production scale this becomes a reference table joined in, not a dict — but a dict is
honest about what the operation is, and `upper()` is not.

### Quarantine, don't drop

```python
valid, rejected = split_valid(cleaned)
valid.write.mode("overwrite").parquet(processed_path)
rejected.write.mode("overwrite").csv(rejected_path, header=True)
```

Records with an unusable email go to `rejected/` as CSV, not into `processed/` and not into
the void. Two reasons: someone has to be able to look at them and fix the source, and
`processed_count + rejected_count == input_count - duplicates` is a reconciliation you can
actually assert. Silently dropping rows makes that arithmetic impossible.

### Guardrails on the job itself

```hcl
timeout     = 20   # Glue's default is 2880 minutes - two days of billed workers
max_retries = 0    # re-running bad data twice is not a fix
"--job-bookmark-option" = "job-bookmark-disable"
```

Bookmarks track what has already been processed so a re-run skips it. Deliberately off here:
this job **overwrites** its output, so a re-run must re-read everything to reproduce the
full result. Bookmarks plus overwrite is a genuine footgun — the second run would process
only new files and overwrite the complete dataset with a partial one.

And the assertion before declaring success:

```python
assert valid_count > 0, "refusing to publish an empty processed dataset"
```

An empty output is the failure mode downstream systems handle worst: they read it as "no
customers today" rather than "the pipeline broke".

---

## Issues I ran into

### 1. `processed_$folder$` — the run that only fails the second time

First run: SUCCEEDED. Second run, identical everything:

```
PERMISSION_ERROR; An error occurred while calling o319.parquet.
User: .../AWSGlueServiceRole-CustomerDataETL is not authorized to perform: s3:PutObject
on resource: "arn:aws:s3:::glue-etl-lake-dev-.../processed_$folder$"
```

My policy scoped writes to `${bucket_arn}/processed/*`. But when Spark overwrites an
*existing* directory, Hadoop's S3 committer writes a legacy directory marker named
`processed_$folder$` — a **sibling** of the prefix, not a child. `processed/*` doesn't match
it. The first run passed only because the directory didn't exist yet, so no marker was
written.

Fix: drop the slash so the pattern covers the marker too.

```hcl
resources = [
  "${var.bucket_arn}/${var.processed_prefix}*",   # not processed/*
  ...
]
```

The lesson is bigger than the fix: **a passing first run proves nothing about idempotency.**
This failure was only reachable by running the job twice, which is exactly what "test it
once and move on" never does. I now run every ETL job three times before believing it.

### 2. Local Spark could not start on my machine

`python test_transform.py` dies before the session opens:

```
java.io.IOException: Unable to establish loopback connection
Caused by: java.net.SocketException: Invalid argument: connect
    at sun.nio.ch.UnixDomainSockets.connect0
```

JDK 17 on Windows uses the `WEPoll` selector, which builds its internal pipe over an
AF_UNIX loopback socket. That's blocked in my environment, so Netty can't initialise and
Spark never gets a driver. Not a code problem — the tests are correct and run fine where
loopback works.

Rather than declare the logic untested, I wrote `scripts/verify_output.py`: it downloads the
Parquet the real job actually wrote and asserts the same eleven properties with pandas. That
turned out to be the *stronger* check — it validates the deployed pipeline end to end,
including the S3 write and the Glue runtime, not just the transform function in isolation.
Both files stay: the local tests for fast iteration, the output checks for proof.

### 3. Concurrent runs

Trying to launch a second run while one was still finishing:

```
ConcurrentRunsExceededException: Concurrent runs exceeded
```

Glue jobs default to `max_concurrent_runs = 1`. Sensible for a job that overwrites its
output — two simultaneous runs writing the same prefix would interleave and corrupt it.
Worth knowing before scheduling one job every 5 minutes when it takes 6 to run.

### 4. IAM propagation, again

Same 20-second `time_sleep` as the DataSync and Glue Catalog labs. Fourth time. `CreateJob`
validates the role by assuming it.

---

## Verification (what I actually observed)

```
terraform apply          → 13 resources
run 1                    → SUCCEEDED in 108s, 216 DPU-seconds
verify_output.py         → 11/11 checks pass, 9 processed rows across 4 parquet files,
                           1 rejected row
run 2 (same input)       → FAILED: AccessDenied on processed_$folder$     ← the real bug
+ IAM scope fix
run 3, run 4             → SUCCEEDED, SUCCEEDED
verify_output.py         → 9 rows, 1 rejected, 11/11 pass - unchanged across runs
terraform destroy        → all resources removed
```

The output itself, straight from the Parquet:

```
customer_id  email                signup_date  country  status    data_quality_score
C001         john@example.com     2024-01-15   US       active    1.00
C002         jane@example.com     2024-01-20   CA       active    1.00
C003         bob@example.com      2024-01-25   US       inactive  1.00
C004         alice@example.com    2024-02-01   XX       unknown   0.75
C005         charlie@example.com  2024-01-15   US       unknown   0.75
C006         diana@example.com    2024-02-10   US       active    1.00
C007         eve@example.com      2024-02-15   GB       active    1.00
C008         frank@example.com    2024-02-20   AU       active    1.00
C010         grace@example.com    None         GH       active    0.75
```

Reconciliation: 12 raw rows − 2 duplicates = 10; 10 − 1 rejected (`C009`, `not-an-email`) =
9 published. Every row accounted for.

Note `C005`: `01/15/2024` → `2024-01-15`. The brief's version has NULL there and reports
success.

---

## Questions I'd expect at code review

**Why Parquet over CSV?** Columnar, so a query reading 2 of 8 columns scans 2 columns' worth
of bytes; typed, so no re-parsing; compressed. Directly reduces Athena's $5/TB bill.

**Why are there 4 output files for 9 rows?** One file per writer task. Normal, and at real
volume it's what makes writes parallel. At this size it's pure overhead — `coalesce(1)`
before writing would produce one file, at the cost of funnelling everything through a single
task. Worth doing when small files pile up, not by default.

**What makes this job idempotent?** `mode("overwrite")` — the output is a function of the
input, not of how many times it ran. Proven by running it three times and diffing.

**Why disable bookmarks?** They'd conflict with overwrite: a re-run would process only new
files and replace the complete dataset with a partial one.

**How would this scale to a billion rows?** More workers, `G.2X` if a partition doesn't fit
in memory, partition the output by a low-cardinality column, and drop the `.count()` calls —
each one is a full pass over the data purely for logging.

**Where does the count logging cost you?** `raw.count()`, `clean_count`, `valid_count`,
`rejected_count` are four actions. `cache()` after the transform means they don't re-read S3
each time, but they're still passes over the cached data. Fine at lab scale, worth reviewing
at TB scale.

**What if the source adds a column?** `spark.read.csv` picks it up; the transform ignores it;
it flows through to Parquet. Removing a column the transform references would fail the run —
loudly, which is correct.

---

## Cost

| Item | Rate | This lab |
|---|---|---|
| Glue Spark | $0.44 per DPU-hour, 1-minute minimum | 2 DPU × ~2 min ≈ **$0.03/run** |
| S3 | negligible at KB scale | ~$0 |

```bash
cd terraform && terraform destroy
```

---

## What I learned

- A Glue job that succeeds is not a Glue job that's correct — the brief's version does both
  wrong things and logs `JOB COMPLETED SUCCESSFULLY`
- Standardise before deduplicating, and score before defaulting; both orderings change the answer
- `dropDuplicates` is non-deterministic; `row_number()` over an explicit window is not
- Empty string is not NULL, and CSV only ever gives you the former
- `upper()` normalises case, not vocabulary — that's a mapping, not a function
- Keeping `awsglue` imports inside `main()` is what makes the logic testable at all
- A first successful run proves nothing about the second — S3 committer markers only appear
  on overwrite
- When local tooling can't run, verify the deployed artifact instead of skipping verification
