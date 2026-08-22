"""Assert the Glue job's real S3 output is correct. No Spark needed.

Downloads the processed Parquet and rejected CSV the job wrote and checks the
same properties `jobs/test_transform.py` checks locally - so the pipeline is
verified end to end even on a machine where local Spark cannot start.

    python scripts/verify_output.py                      # reads terraform outputs
    python scripts/verify_output.py --bucket X --region Y
"""

import argparse
import io
import subprocess
import sys

import boto3
import pandas as pd


def terraform_output(name):
    return subprocess.run(
        ["terraform", "-chdir=terraform", "output", "-raw", name],
        capture_output=True, text=True, check=True,
    ).stdout.strip()


def read_prefix(s3, bucket, prefix, reader):
    """Concatenate every data object under a prefix. Spark writes one file per
    partition plus _SUCCESS and .crc markers, which are not data."""
    keys = [
        obj["Key"]
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
        for obj in page.get("Contents", [])
        if not obj["Key"].endswith(("_SUCCESS", ".crc"))
    ]
    if not keys:
        return pd.DataFrame(), keys
    frames = [reader(io.BytesIO(s3.get_object(Bucket=bucket, Key=k)["Body"].read())) for k in keys]
    return pd.concat(frames, ignore_index=True), keys


CHECKS = []


def check(fn):
    CHECKS.append(fn)
    return fn


@check
def unique_customer_ids(df, rejected):
    assert df["customer_id"].is_unique, df.loc[df["customer_id"].duplicated(), "customer_id"].tolist()


@check
def duplicates_were_removed(df, rejected):
    # 12 raw rows: C001 and C002 appear twice each -> 10 unique, 1 rejected -> 9 published
    assert len(df) == 9, f"expected 9 published rows, got {len(df)}"


@check
def emails_lowercased(df, rejected):
    assert (df["email"] == df["email"].str.lower()).all()
    assert df.loc[df.customer_id == "C001", "email"].iloc[0] == "john@example.com"


@check
def countries_are_iso_codes(df, rejected):
    by_id = df.set_index("customer_id")["country"]
    assert by_id["C001"] == "US", by_id["C001"]      # "usa"
    assert by_id["C002"] == "CA", by_id["C002"]      # "Canada"
    assert by_id["C010"] == "GH", by_id["C010"]      # "Ghana"
    assert by_id["C006"] == "US", by_id["C006"]      # "us"
    assert (df["country"].str.len() == 2).all(), df["country"].unique().tolist()


@check
def missing_country_is_sentinel(df, rejected):
    assert df.set_index("customer_id")["country"]["C004"] == "XX"


@check
def us_format_date_parsed_not_nulled(df, rejected):
    # The brief's single-format to_date() drops this row's date silently.
    value = df.set_index("customer_id")["signup_date"]["C005"]
    assert pd.notna(value), "01/15/2024 should have parsed"
    assert str(value)[:10] == "2024-01-15", value


@check
def unparseable_date_is_null(df, rejected):
    assert pd.isna(df.set_index("customer_id")["signup_date"]["C010"])


@check
def no_null_statuses(df, rejected):
    assert df["status"].notna().all()
    assert df.set_index("customer_id")["status"]["C005"] == "unknown"


@check
def quality_score_is_computed_not_constant(df, rejected):
    scores = df.set_index("customer_id")["data_quality_score"]
    assert scores["C001"] == 1.0, scores["C001"]
    assert scores["C004"] == 0.75, scores["C004"]
    assert scores.nunique() > 1, "a constant score is not a quality measure"


@check
def processed_at_present(df, rejected):
    assert df["processed_at"].notna().all()


@check
def bad_email_quarantined_not_published(df, rejected):
    assert "C009" not in set(df["customer_id"]), "invalid email reached the processed zone"
    assert "C009" in set(rejected["customer_id"]), rejected["customer_id"].tolist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket")
    parser.add_argument("--region")
    args = parser.parse_args()

    bucket = args.bucket or terraform_output("bucket_id")
    region = args.region or terraform_output("aws_region")
    s3 = boto3.client("s3", region_name=region)

    processed, processed_keys = read_prefix(s3, bucket, "processed/customers/", pd.read_parquet)
    rejected, _ = read_prefix(s3, bucket, "rejected/customers/", pd.read_csv)

    print(f"processed: {len(processed)} rows across {len(processed_keys)} parquet file(s)")
    print(f"rejected:  {len(rejected)} rows")
    print(processed.to_string(index=False))
    print()

    failures = 0
    for fn in CHECKS:
        try:
            fn(processed, rejected)
            print(f"ok    {fn.__name__}")
        except AssertionError as exc:
            failures += 1
            print(f"FAIL  {fn.__name__}: {exc}")

    print("\nall checks passed" if not failures else f"\n{failures} check(s) failed")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
