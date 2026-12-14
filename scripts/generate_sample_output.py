#!/usr/bin/env python3
"""
Regenerate the files in output/ by running the real pipeline code locally.

- Lambda: lambda/validate_and_trigger.py runs against an in-memory S3 (moto) on the
  files in sample_data/ plus an empty file, exactly as S3 events would invoke it.
- Glue:   glue/transform_orders.py's transform() runs on local Spark over what the
  Lambda put in validated/<day>/, read the same way main() reads it.

No AWS account is needed. Requires: pip install -r requirements-dev.txt (and Java for Spark).

    python scripts/generate_sample_output.py
"""
import contextlib
import csv
import io
import json
import logging
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
OUT = os.path.join(ROOT, "output")
sys.path.insert(0, os.path.join(ROOT, "lambda"))
sys.path.insert(0, os.path.join(ROOT, "glue"))

os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")

BUCKET = "ecom-raw"
DAY = "2026-11-18"
EVENT_TIME = DAY + "T09:30:00.000Z"
INPUTS = [  # (key in incoming/, bytes)
    ("orders_sample.csv", open(os.path.join(ROOT, "sample_data/orders_sample.csv"), "rb").read()),
    ("bad_orders_missing_column.csv", open(os.path.join(ROOT, "sample_data/bad_orders_missing_column.csv"), "rb").read()),
    ("empty.csv", b""),
]


def s3_event(key):
    return {"Records": [{"eventTime": EVENT_TIME,
                         "s3": {"bucket": {"name": BUCKET}, "object": {"key": "incoming/" + key}}}]}


def run_lambda(tmp_dir):
    """Invoke the real handler once per uploaded file; return the log text and local copies of validated files."""
    import boto3
    from moto import mock_aws

    lines = [f"# Lambda validate_and_trigger on sample files (moto S3, event time {EVENT_TIME})", ""]
    log_buf = io.StringIO()
    handler = logging.StreamHandler(log_buf)
    handler.setFormatter(logging.Formatter("[%(levelname)s] %(message)s"))
    logging.getLogger().addHandler(handler)

    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket=BUCKET)
        import validate_and_trigger as lam  # creates its boto3 client inside the mock

        lines.append("## Handler results (one invocation per S3 event)")
        for key, body in INPUTS:
            s3.put_object(Bucket=BUCKET, Key="incoming/" + key, Body=body)
            resp = lam.lambda_handler(s3_event(key), None)
            for r in json.loads(resp["body"]):
                lines.append(json.dumps(r))

        lines += ["", "## Function log", *log_buf.getvalue().strip().splitlines(), "",
                  "## Bucket after the Lambda (key, size, reject_reason metadata)"]
        validated = []
        for obj in s3.list_objects_v2(Bucket=BUCKET).get("Contents", []):
            meta = s3.head_object(Bucket=BUCKET, Key=obj["Key"]).get("Metadata", {})
            reason = meta.get("reject_reason", "")
            lines.append(f"  s3://{BUCKET}/{obj['Key']}  {obj['Size']} bytes" + (f"  reject_reason={reason}" if reason else ""))
            if obj["Key"].startswith(f"validated/{DAY}/"):
                local = os.path.join(tmp_dir, os.path.basename(obj["Key"]))
                with open(local, "wb") as f:
                    f.write(s3.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read())
                validated.append(local)
        left = [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix="incoming/").get("Contents", [])]
        lines.append(f"  incoming/ now holds {len(left)} object(s)")

    logging.getLogger().removeHandler(handler)
    return "\n".join(lines) + "\n", validated


def run_glue(paths):
    """Run the real transform() the way main() reads its input; explain every dropped row with the same function."""
    from pyspark.sql import SparkSession, functions as F
    import transform_orders as glue

    spark = (SparkSession.builder.master("local[1]").appName("transform_orders-local")
             .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    raw = (spark.read.option("header", "true").option("mode", "PERMISSIVE").csv(paths)
           .withColumn("source_file", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1)))
    raw_rows = raw.collect()
    out = glue.transform(raw).cache()
    rows = out.orderBy("order_id", "product_id").collect()

    schema = out._jdf.schema().treeString()

    # Why was each input row dropped? Run the same transform() on that row alone:
    # empty result -> it failed the cleaning rules; survives alone -> it lost the dedupe.
    cols = raw.columns
    kept_keys = {(r.order_id, r.product_id, str(r.order_ts)) for r in rows}
    report = []
    for i, r in enumerate(raw_rows, 1):
        one = glue.transform(spark.createDataFrame([tuple(r)], raw.schema)).collect()
        src = ",".join("" if r[c] is None else str(r[c]) for c in cols if c != "source_file")
        if not one:
            report.append((i, src, "dropped: fails a cleaning rule (missing key, bad timestamp, quantity <= 0 or negative price)"))
        elif (one[0].order_id, one[0].product_id, str(one[0].order_ts)) not in kept_keys:
            report.append((i, src, f"dropped: older duplicate of ({one[0].order_id}, {one[0].product_id})"))
        else:
            report.append((i, src, "kept"))

    csv_buf = io.StringIO()
    w = csv.writer(csv_buf, lineterminator="\n")
    show = [c for c in glue.STAGING_COLUMNS if c != "load_ts"]
    w.writerow(show)
    for r in rows:
        w.writerow([r[c] for c in show])

    n_in, n_out = len(raw_rows), len(rows)
    summary = [f"Input files : {', '.join(os.path.basename(p) for p in paths)}",
               f"Input rows  : {n_in}", f"Output rows : {n_out}", f"Dropped     : {n_in - n_out}", "",
               "Row-by-row (verdict from running transform() on each row alone and in the batch):"]
    summary += [f"  {i:>2}. {verdict:<9.9} | {src}" if verdict == "kept" else f"  {i:>2}. {verdict}\n      | {src}" for i, src, verdict in report]
    spark.stop()
    return csv_buf.getvalue(), "\n".join(summary) + "\n", schema


def main():
    import tempfile
    os.makedirs(OUT, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        log, validated = run_lambda(tmp)
        with open(os.path.join(OUT, "lambda_routing_log.txt"), "w") as f:
            f.write(log)
        with contextlib.redirect_stderr(io.StringIO()):
            out_csv, summary, schema = run_glue(validated)
    with open(os.path.join(OUT, "transformed_orders_sample.csv"), "w") as f:
        f.write(out_csv)
    with open(os.path.join(OUT, "transform_summary.txt"), "w") as f:
        f.write(summary)
    with open(os.path.join(OUT, "transformed_schema.txt"), "w") as f:
        f.write("# Spark schema of transform() output (column order = staging.orders_stg)\n" + schema)
    print("wrote output/lambda_routing_log.txt, transformed_orders_sample.csv, transform_summary.txt, transformed_schema.txt")


if __name__ == "__main__":
    main()
