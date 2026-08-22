# Lab 4.1 — Glue ETL with PySpark

Terraform-managed Glue Spark job that turns a messy customer CSV into clean, deduplicated,
quality-scored Parquet — with invalid records quarantined rather than published.

Self-contained: creates its own bucket, seed data, IAM role, and job. No other lab required.

```
seed-data/customers/customers.csv ──terraform──> s3://glue-etl-lake-dev-<acct>/raw/customers/
jobs/customer_etl.py              ──terraform──> s3://.../scripts/customer_etl.py
                                                        │
                                        Glue 5.0 (Spark 3.5), 2 x G.1X
                                        standardise → score → dedupe → split
                                        ┌───────────────────┴──────────────────┐
                                        v                                      v
                        processed/customers/*.parquet            rejected/customers/*.csv
                              9 valid rows                          1 bad email
```

## Layout

```
terraform/
  main.tf / variables.tf / outputs.tf
  modules/
    lake_bucket/       bucket, zone prefixes, seed upload, temp lifecycle
    glue_etl_job/      script upload, scoped IAM role, log group, Glue job
jobs/
  customer_etl.py      the PySpark job; transform logic is Glue-free and testable
  test_transform.py    local Spark unit tests (needs pyspark 3.5 + working loopback)
scripts/
  verify_output.py     asserts the real S3 output is correct - no Spark needed
seed-data/customers/   deliberately messy source CSV
user-guide.md          what I built, why, and what broke
```

## Transformations applied

| Problem in source | Fix |
|---|---|
| `C001` and `C002` each appear twice | deterministic dedupe: most complete row wins, ties by earliest signup |
| `JOHN@EXAMPLE.COM` vs `john@example.com` | lowercase, applied *before* dedupe |
| `usa`, `us`, `Canada`, `Ghana`, `United Kingdom` | mapped to ISO-3166 alpha-2 (`US`, `CA`, `GH`, `GB`) |
| `01/15/2024` alongside `2024-01-15` | multi-format parse, first match wins |
| empty country / status | `XX` and `unknown` sentinels, applied after scoring |
| no quality signal | `data_quality_score` = fraction of business columns populated |
| `not-an-email` | routed to `rejected/`, never reaches `processed/` |

## Run it

```bash
cd terraform && terraform init && terraform apply
```

```bash
aws glue start-job-run --job-name CustomerDataETL --region eu-west-1
```

Verify the output data (downloads the Parquet and asserts 11 properties):

```bash
python scripts/verify_output.py
```

Unit-test the transform locally without AWS:

```bash
cd jobs && python test_transform.py
```

## Notes on the brief

The brief's script runs, but its output is wrong in ways the logs never show. All covered in
`user-guide.md`:

- `to_date(col, "yyyy-MM-dd")` silently NULLs the `01/15/2024` row
- `upper(country)` yields `USA` and `CANADA`, not the `US`/`CA` the brief claims
- `dropDuplicates()` before standardising treats case variants as distinct rows
- `data_quality_score = lit(0.95)` is a hard-coded constant, not a measurement
- the account ID is pasted into the code under a `# CHANGE THIS!` comment
- `inferSchema=True` type-guesses the very columns the job exists to repair

## Tear down

```bash
cd terraform && terraform destroy
```

Glue bills per DPU-second while running: 2 × G.1X for ~2 minutes ≈ $0.03 per run. Nothing
bills between runs.
