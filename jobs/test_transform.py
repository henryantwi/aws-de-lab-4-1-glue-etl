"""Local Spark tests for the ETL transform. No AWS, no Glue, no pytest.

Glue 5.0 runs Spark 3.5, so a local pyspark 3.5 session exercises the same
engine the job will run on.

    python test_transform.py
"""

from pyspark.sql import SparkSession

from customer_etl import split_valid, transform_customers

RAW_ROWS = [
    # customer_id, email, signup_date, country, status
    ("C001", "john@example.com", "2024-01-15", "US", "active"),
    ("C002", "jane@example.com", "2024-01-20", "CA", "active"),
    ("C001", "JOHN@EXAMPLE.COM", "2024-01-15", "usa", "active"),   # dup, different case
    ("C004", "alice@example.com", "2024-02-01", "", "unknown"),    # missing country
    ("C005", "charlie@example.com", "01/15/2024", "US", ""),       # US date, missing status
    ("C002", "jane@example.com", "2024-01-20", "Canada", "active"),  # dup, spelled-out country
    ("C009", "not-an-email", "2024-02-22", "United Kingdom", "active"),
    ("C010", "grace@example.com", "", "Ghana", "ACTIVE"),          # missing date, upper status
]
COLUMNS = ["customer_id", "email", "signup_date", "country", "status"]


def rows_by_id(df):
    return {r["customer_id"]: r for r in df.collect()}


def test_deduplicates_on_customer_id(out):
    ids = [r["customer_id"] for r in out.collect()]
    assert len(ids) == len(set(ids)), ids
    assert len(ids) == 6, f"expected 6 unique customers, got {len(ids)}"


def test_email_lowercased(out):
    assert rows_by_id(out)["C001"]["email"] == "john@example.com"


def test_country_mapped_to_iso_not_just_uppercased(out):
    by_id = rows_by_id(out)
    assert by_id["C001"]["country"] == "US", by_id["C001"]["country"]   # "usa" -> US
    assert by_id["C002"]["country"] == "CA", by_id["C002"]["country"]   # "Canada" -> CA
    assert by_id["C009"]["country"] == "GB", by_id["C009"]["country"]   # "United Kingdom" -> GB
    assert by_id["C010"]["country"] == "GH", by_id["C010"]["country"]   # "Ghana" -> GH


def test_missing_country_gets_sentinel_not_empty_string(out):
    assert rows_by_id(out)["C004"]["country"] == "XX"


def test_us_format_date_is_parsed_not_nulled(out):
    # The brief's single-format to_date() silently NULLs this row.
    parsed = rows_by_id(out)["C005"]["signup_date"]
    assert parsed is not None, "01/15/2024 should parse, not become NULL"
    assert str(parsed) == "2024-01-15", parsed


def test_unparseable_date_is_null_not_garbage(out):
    assert rows_by_id(out)["C010"]["signup_date"] is None


def test_missing_status_defaults_to_unknown(out):
    assert rows_by_id(out)["C005"]["status"] == "unknown"


def test_status_case_normalised(out):
    assert rows_by_id(out)["C010"]["status"] == "active"


def test_quality_score_reflects_actual_completeness(out):
    by_id = rows_by_id(out)
    assert by_id["C001"]["data_quality_score"] == 1.0        # all four present
    assert by_id["C004"]["data_quality_score"] == 0.75       # country missing
    assert by_id["C005"]["data_quality_score"] == 0.75       # status missing
    assert by_id["C010"]["data_quality_score"] == 0.75       # date missing


def test_dedupe_keeps_the_more_complete_row(out):
    # C002 appears twice; both complete, so either survives - but the surviving
    # row must be fully standardised either way.
    assert rows_by_id(out)["C002"]["country"] == "CA"


def test_dedupe_is_deterministic(spark, raw):
    first = [r["customer_id"] for r in transform_customers(raw).collect()]
    second = [r["customer_id"] for r in transform_customers(raw.repartition(4)).collect()]
    assert sorted(first) == sorted(second)


def test_bad_email_is_rejected_not_published(out):
    valid, rejected = split_valid(out)
    valid_ids = {r["customer_id"] for r in valid.collect()}
    rejected_ids = {r["customer_id"] for r in rejected.collect()}
    assert rejected_ids == {"C009"}, rejected_ids
    assert "C009" not in valid_ids


def main():
    spark = (
        SparkSession.builder.appName("test_transform")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    raw = spark.createDataFrame(RAW_ROWS, COLUMNS)
    out = transform_customers(raw).cache()

    failures = 0
    for name, fn in sorted(globals().items()):
        if not name.startswith("test_"):
            continue
        try:
            fn(spark, raw) if name == "test_dedupe_is_deterministic" else fn(out)
            print(f"ok    {name}")
        except AssertionError as exc:
            failures += 1
            print(f"FAIL  {name}: {exc}")

    spark.stop()
    print("\nall checks passed" if not failures else f"\n{failures} check(s) failed")
    raise SystemExit(1 if failures else 0)


if __name__ == "__main__":
    main()
