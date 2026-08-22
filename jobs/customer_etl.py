"""Customer data ETL: raw CSV -> cleaned, deduplicated Parquet.

Runs as an AWS Glue Spark job. The transformation itself is a plain PySpark
function with no Glue dependency, so it can be unit-tested locally against the
same Spark version Glue 5.0 ships (3.5).

Job parameters (all required, passed as --KEY value):
    --JOB_NAME        set by Glue
    --raw_path        s3://bucket/raw/customers/
    --processed_path  s3://bucket/processed/customers/
    --rejected_path   s3://bucket/rejected/customers/
"""

import sys

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Country spellings seen in the source feeds, mapped to ISO 3166-1 alpha-2.
# upper() alone is not standardisation: it turns "usa" into "USA" and "Canada"
# into "CANADA", neither of which joins against a country dimension keyed on
# "US" and "CA".
COUNTRY_ALIASES = {
    "USA": "US",
    "U.S.": "US",
    "U.S.A.": "US",
    "UNITED STATES": "US",
    "CANADA": "CA",
    "UNITED KINGDOM": "GB",
    "UK": "GB",
    "GREAT BRITAIN": "GB",
    "AUSTRALIA": "AU",
    "GHANA": "GH",
    "GERMANY": "DE",
}

# Date formats the upstream systems actually emit.
DATE_FORMATS = ["yyyy-MM-dd", "MM/dd/yyyy", "dd/MM/yyyy", "yyyy/MM/dd"]

# Columns that must be populated for a record to count as complete. The quality
# score is the fraction of these present, not a hard-coded constant.
QUALITY_COLUMNS = ["email", "signup_date", "country", "status"]


def _blank_to_null(column):
    """Treat empty and whitespace-only strings as missing.

    CSV has no concept of NULL: an absent value arrives as "". Without this,
    coalesce() never fires and "missing" values survive as empty strings that
    look populated to every downstream check.
    """
    return F.when(F.trim(column) == "", None).otherwise(F.trim(column))


def _parse_any_date(column):
    """First format that parses wins; unparseable dates become NULL, not garbage."""
    return F.coalesce(*[F.to_date(column, fmt) for fmt in DATE_FORMATS])


def _standardise_country(column):
    mapped = F.upper(_blank_to_null(column))
    for alias, iso in COUNTRY_ALIASES.items():
        mapped = F.when(mapped == alias, iso).otherwise(mapped)
    return mapped


def transform_customers(df: DataFrame) -> DataFrame:
    """Clean, deduplicate and enrich the raw customer feed.

    Order matters: standardise BEFORE deduplicating. Deduplicating first would
    compare "JOHN@EXAMPLE.COM" against "john@example.com" as different values,
    and dropDuplicates would keep an arbitrary one of the two rows.
    """
    standardised = (
        df.withColumn("customer_id", F.upper(_blank_to_null(F.col("customer_id"))))
        .withColumn("email", F.lower(_blank_to_null(F.col("email"))))
        .withColumn("country", _standardise_country(F.col("country")))
        .withColumn("signup_date", _parse_any_date(_blank_to_null(F.col("signup_date"))))
        .withColumn("status", F.lower(_blank_to_null(F.col("status"))))
    )

    # Completeness score over the business columns, computed per row.
    populated = sum(
        F.when(F.col(name).isNotNull(), 1).otherwise(0) for name in QUALITY_COLUMNS
    )
    scored = standardised.withColumn(
        "data_quality_score",
        F.round(populated / F.lit(len(QUALITY_COLUMNS)), 2),
    )

    # Deterministic dedupe: keep the most complete row per customer, breaking
    # ties on the earliest signup date. dropDuplicates() would keep whichever
    # row Spark happened to see first, so two runs could disagree.
    ranked = scored.withColumn(
        "_rank",
        F.row_number().over(
            Window.partitionBy("customer_id").orderBy(
                F.col("data_quality_score").desc(),
                F.col("signup_date").asc_nulls_last(),
            )
        ),
    )

    return (
        ranked.filter(F.col("_rank") == 1)
        .drop("_rank")
        # Defaulting happens after scoring so a filled-in default cannot inflate
        # the quality score of a row that was genuinely missing the value.
        .withColumn("status", F.coalesce(F.col("status"), F.lit("unknown")))
        .withColumn("country", F.coalesce(F.col("country"), F.lit("XX")))
        .withColumn("processed_at", F.current_timestamp())
    )


def split_valid(df: DataFrame):
    """Records without a usable email are quarantined, not silently published."""
    has_email = F.col("email").isNotNull() & F.col("email").contains("@")
    return df.filter(has_email), df.filter(~has_email | F.col("email").isNull())


def main():
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(
        sys.argv, ["JOB_NAME", "raw_path", "processed_path", "rejected_path"]
    )

    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    print("=" * 60)
    print("CUSTOMER DATA ETL JOB")
    print("=" * 60)

    # EXTRACT ────────────────────────────────────────────────────────────────
    # Read every column as a string. inferSchema would type-guess per column and
    # silently NULL anything that disagrees with the guess - exactly the messy
    # values this job exists to repair.
    print(f"\n[1/3] EXTRACT: reading {args['raw_path']}")
    raw = spark.read.csv(args["raw_path"], header=True, inferSchema=False)
    raw_count = raw.count()
    print(f"  rows read: {raw_count}")

    # TRANSFORM ──────────────────────────────────────────────────────────────
    print("\n[2/3] TRANSFORM: standardising, scoring, deduplicating")
    cleaned = transform_customers(raw).cache()
    clean_count = cleaned.count()
    print(f"  duplicates removed: {raw_count - clean_count}")
    print(f"  rows after dedupe:  {clean_count}")

    unparsed_dates = cleaned.filter(F.col("signup_date").isNull()).count()
    if unparsed_dates:
        print(f"  WARNING: {unparsed_dates} rows have no parseable signup_date")

    valid, rejected = split_valid(cleaned)
    valid_count, rejected_count = valid.count(), rejected.count()
    print(f"  valid:    {valid_count}")
    print(f"  rejected: {rejected_count}")

    cleaned.select(
        "customer_id", "email", "signup_date", "country", "status", "data_quality_score"
    ).show(20, truncate=False)

    # LOAD ───────────────────────────────────────────────────────────────────
    # overwrite makes the job idempotent: re-running after a failure produces the
    # same output rather than appending a second copy.
    print(f"\n[3/3] LOAD: writing {args['processed_path']}")
    valid.write.mode("overwrite").parquet(args["processed_path"])

    if rejected_count:
        print(f"  writing {rejected_count} rejected rows to {args['rejected_path']}")
        rejected.write.mode("overwrite").csv(args["rejected_path"], header=True)

    # Fail loudly rather than publishing an empty dataset that downstream jobs
    # would happily read as "no customers today".
    assert valid_count > 0, "refusing to publish an empty processed dataset"

    print("\n" + "=" * 60)
    print(f"JOB COMPLETED - {valid_count} rows written, {rejected_count} rejected")
    print("=" * 60)

    job.commit()


if __name__ == "__main__":
    main()
