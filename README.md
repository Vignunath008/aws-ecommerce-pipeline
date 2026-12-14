# AWS E-commerce Data Pipeline

Batch pipeline that validates raw order files, transforms them with Glue (PySpark),
loads a Redshift star schema, and runs data quality checks, orchestrated by Airflow.
Infrastructure is defined in Terraform.

**New to the project? Start here:** [Order Pipeline Academy](https://pipeline-academy-sigma.vercel.app),
an interactive beginner course with animated walkthroughs, labs, a glossary and a playground
that runs an order CSV through the pipeline's rules in your browser. Source in [`academy/`](academy/).

**What happens to the sample file**, from real runs of the code in this repo (see [Real results](#real-results)):

| Stage | Input | Result |
|---|---|---|
| Lambda gatekeeper | 3 uploads | 1 validated, 2 quarantined (`missing columns: ['unit_price']`, `empty file`) |
| Glue `transform()` | 9 order lines | 4 clean lines out, 5 dropped (4 invalid, 1 older duplicate) |
| Airflow DAG | 4 tasks | `wait → glue → load → quality`, all templates render for `ds=2026-11-18` |
| Tests | 13 tests | 11 pass on Python 3.13; the 2 DAG tests pass on Airflow 2.10.5 |
| Terraform | `terraform/` | `fmt -check` clean, `validate`: *Success! The configuration is valid.* |

## Contents

[Architecture](#architecture) · [How one day flows](#how-one-day-flows) · [Real results](#real-results) ·
[Project layout](#project-layout) · [Input format](#input-format-csv) · [Run it locally](#run-it-locally) ·
[Deploy](#deploy) · [Data quality checks](#data-quality-checks) · [Regenerate this project](#regenerate-this-project)

## Architecture

![End-to-end architecture](docs/images/architecture.svg)

### Design decisions
- **One trigger path.** The Lambda only validates and routes files; Airflow is the only thing
  that starts Glue. So each file is processed once.
- **Batches by arrival date.** Files are grouped by the day they arrived, not by the order date
  inside them, so late or back-dated orders are never skipped.
- **Idempotent re-runs.** Glue overwrites `load_date=<ds>/`, and Redshift upserts with
  delete + insert in a single transaction, so re-running a day gives the same result.
- **Dedup twice.** Glue keeps the latest version of each `(order_id, product_id)`. The load SQL
  dedupes staging again before it touches the fact table.

### Airflow DAG

![Airflow DAG tasks](docs/images/airflow_dag.svg)

### Redshift data model

![Redshift star schema](docs/images/star_schema.svg)

## How one day flows

1. **Upload.** A CSV lands in `s3://<raw_bucket>/incoming/`. An S3 notification (prefix `incoming/`,
   suffix `.csv`) invokes the Lambda.
2. **Gatekeeper.** [`validate_and_trigger.py`](lambda/validate_and_trigger.py) checks the extension,
   the size (1 byte to 500 MB) and that the header (first 4 KB) has all 8 columns. It moves the file
   (copy + delete) to `validated/<arrival-date>/`, or to `quarantine/<arrival-date>/` with a
   `reject_reason` metadata tag.
3. **Wait.** The `@daily` DAG's `S3KeySensor` polls `validated/{{ ds }}/*.csv` every 5 minutes for up
   to 6 hours. If no file arrives, the run is skipped, not failed (`soft_fail=True`).
4. **Clean.** The Glue job ([`transform_orders.py`](glue/transform_orders.py)) trims and type-casts
   with `try_cast`, drops invalid rows, keeps the latest row per `(order_id, product_id)`, adds
   `line_total`, and overwrites `curated/orders/load_date=<ds>/` as Parquet.
5. **Load.** [`load_redshift.sql`](sql/load_redshift.sql) runs as one transaction: clear staging,
   `COPY` the Parquet, dedupe again, add new customers and products, and upsert `fact_order_lines`.
6. **Check.** Eight queries in [`checks.sql`](quality/checks.sql) must each return 0. Any non-zero
   value fails the run (the load is already committed, so this is an alarm, not a rollback).

## Real results

Everything below was produced by running this repository's code. The files are in [`output/`](output/),
and you can regenerate them yourself with the commands in [Run it locally](#run-it-locally).

![Real results: the sample files through the pipeline code](docs/images/real_results.svg)

This diagram is drawn by `docs/generate_diagrams.py` straight from the files in `output/`, so it always
matches the latest real run.

### 1. Lambda: routing the uploads

The real handler, invoked once per S3 event against an in-memory S3 (moto).
Full log: [`output/lambda_routing_log.txt`](output/lambda_routing_log.txt)

```text
[INFO] Validated incoming/orders_sample.csv -> validated/2026-11-18/orders_sample.csv
[WARNING] Quarantined incoming/bad_orders_missing_column.csv -> quarantine/2026-11-18/bad_orders_missing_column.csv (missing columns: ['unit_price'])
[WARNING] Quarantined incoming/empty.csv -> quarantine/2026-11-18/empty.csv (empty file)

## Bucket after the Lambda (key, size, reject_reason metadata)
  s3://ecom-raw/quarantine/2026-11-18/bad_orders_missing_column.csv  121 bytes  reject_reason=missing columns: ['unit_price']
  s3://ecom-raw/quarantine/2026-11-18/empty.csv  0 bytes  reject_reason=empty file
  s3://ecom-raw/validated/2026-11-18/orders_sample.csv  570 bytes
  incoming/ now holds 0 object(s)
```

### 2. Glue: cleaning the order lines

The real `transform()` on local Spark, reading `validated/2026-11-18/` the same way the Glue job does.
Each verdict comes from running `transform()` on that row alone and in the batch.
Full report: [`output/transform_summary.txt`](output/transform_summary.txt)

| # | Input row | Verdict | Why |
|---|---|---|---|
| 1 | `O1001, 09:15:00, C001, P100, 2, 19.99, usd, PLACED` | kept | |
| 2 | `O1001, 09:15:00, C001, P200, 1, 5.50, usd, PLACED` | kept | different product, so not a duplicate |
| 3 | `O1002, 10:02:30, C002, P100, 1, 19.99, USD, placed` | dropped | older duplicate of `(O1002, P100)` |
| 4 | `O1002, 11:45:00, C002, P100, 3, 19.99, USD, shipped` | kept | latest version wins |
| 5 | `O1003, 12:30:00, C003, P300, 0, 49.00, USD, placed` | dropped | quantity must be > 0 |
| 6 | `(blank), 13:00:00, C004, P100, 1, 19.99, USD, placed` | dropped | missing `order_id` |
| 7 | `O1004, not-a-date, C004, P100, 1, 19.99, USD, placed` | dropped | `try_cast` gives NULL timestamp |
| 8 | `O1005, 14:10:00, C005, P400, 1, -3.00, USD, placed` | dropped | negative `unit_price` |
| 9 | `O1006, 15:20:00, " C006 ", P500, 4, 12.25, eur, " Delivered"` | kept | trimmed, `EUR`, `delivered` |

Output ([`output/transformed_orders_sample.csv`](output/transformed_orders_sample.csv)), in staging column order:

```text
order_id,order_ts,customer_id,product_id,quantity,unit_price,currency,order_status,line_total,source_file
O1001,2026-11-18 09:15:00,C001,P100,2,19.99,USD,placed,39.98,orders_sample.csv
O1001,2026-11-18 09:15:00,C001,P200,1,5.50,USD,placed,5.50,orders_sample.csv
O1002,2026-11-18 11:45:00,C002,P100,3,19.99,USD,shipped,59.97,orders_sample.csv
O1006,2026-11-18 15:20:00,C006,P500,4,12.25,EUR,delivered,49.00,orders_sample.csv
```

Spark schema ([`output/transformed_schema.txt`](output/transformed_schema.txt)): `quantity` is `integer`,
`unit_price` is `decimal(12,2)`, `line_total` is `decimal(14,2)`, and the 11 columns match `staging.orders_stg`.
(`load_ts` is left out of the CSV above because it is the time of the run.)

### 3. Airflow: the DAG and what it sends for one day

Loaded and rendered by Airflow 2.10.5 with `apache-airflow-providers-amazon` 9.2.0.
Full render, including the complete SQL: [`output/dag_rendered_2026-11-18.txt`](output/dag_rendered_2026-11-18.txt)

```text
$ airflow tasks list ecommerce_pipeline --tree
<Task(S3KeySensor): wait_for_orders_file>
    <Task(GlueJobOperator): glue_transform_orders>
        <Task(SQLExecuteQueryOperator): load_redshift>
            <Task(PythonOperator): data_quality_checks>

wait_for_orders_file   bucket_key  = validated/2026-11-18/*.csv
glue_transform_orders  script_args = {'--source_path': 's3://ecom-raw/validated/2026-11-18/',
                                      '--target_path': 's3://ecom-curated/orders/load_date=2026-11-18/'}
load_redshift          COPY staging.orders_stg
                       FROM 's3://ecom-curated/orders/load_date=2026-11-18/'
                       IAM_ROLE 'arn:aws:iam::123456789012:role/redshift-s3-read'
                       FORMAT AS PARQUET;
```

The DAG's own `parse_checks()` finds the 8 quality checks in order
([`output/quality_checks_parsed.txt`](output/quality_checks_parsed.txt)).

### 4. Tests

[`output/test_results.txt`](output/test_results.txt) (Python 3.13, PySpark 4.3, moto 5.2):

```text
tests/test_quality_checks.py::test_every_check_has_one_select PASSED
tests/test_quality_checks.py::test_load_sql_has_no_truncate_or_manual_transaction PASSED
tests/test_transform_orders.py::test_columns_match_staging_order PASSED
tests/test_transform_orders.py::test_bad_rows_removed PASSED
tests/test_transform_orders.py::test_dedup_keeps_latest PASSED
tests/test_transform_orders.py::test_cleaning_and_line_total PASSED
tests/test_validate_lambda.py::test_validate_header_ok PASSED
tests/test_validate_lambda.py::test_validate_header_missing PASSED
tests/test_validate_lambda.py::test_good_file_goes_to_validated PASSED
tests/test_validate_lambda.py::test_bad_header_goes_to_quarantine PASSED
tests/test_validate_lambda.py::test_empty_and_wrong_extension PASSED
======================== 11 passed, 1 skipped ========================
```

The skipped module is `tests/test_dag.py`, which needs Airflow. Under Airflow 2.10.5 (Python 3.12) both of its
tests pass: [`output/test_results_dag.txt`](output/test_results_dag.txt).

### 5. Terraform

[`output/terraform_checks.txt`](output/terraform_checks.txt), with Terraform 1.17.3, `hashicorp/aws` 5.100.0
and `hashicorp/archive` 2.8.1:

```text
$ terraform fmt -check -recursive
(exit 0: all files formatted)

$ terraform validate
Success! The configuration is valid.
```

### Not run locally

The Redshift steps (`sql/redshift_schema.sql`, `sql/load_redshift.sql`, the quality-check queries) use
Redshift-specific SQL (`COPY … FORMAT AS PARQUET`, `DISTKEY`, `GETDATE()`) and need a Redshift cluster.
`terraform plan`/`apply` need AWS credentials. Their *inputs* are verified above (rendered SQL, parsed checks,
validated Terraform), but not their execution against AWS.

## Project layout

| Path | Purpose |
|------|---------|
| `lambda/validate_and_trigger.py` | Validates CSVs (extension, size, header) and routes them to `validated/` or `quarantine/` |
| `glue/transform_orders.py` | Cleans, types, dedupes; writes Parquet in staging column order |
| `sql/redshift_schema.sql` | Staging, dimension and fact table DDL |
| `sql/load_redshift.sql` | COPY + dedupe + upsert (one transaction) |
| `quality/checks.sql` | DQ queries; each returns a failing-row count |
| `dags/ecommerce_pipeline_dag.py` | Airflow orchestration |
| `iam/*.json` | Least-privilege IAM policies (Terraform fills `${...}` placeholders) |
| `terraform/` | S3, Lambda + trigger, Glue job, IAM, Redshift Serverless |
| `sample_data/` | Sample good/bad files for testing |
| `scripts/generate_sample_output.py` | Runs the real Lambda (moto S3) and Glue `transform()` (local Spark) and writes `output/` |
| `output/` | Real results from running the pipeline code on the sample data |
| `tests/` | pytest: Lambda (moto), Glue transform (local Spark), SQL checks, DAG |
| `docs/` | README diagrams and the script that generates them (the real-results diagram is drawn from `output/`) |
| `academy/` | Interactive beginner course, live at https://pipeline-academy-sigma.vercel.app |

## Input format (CSV)

`order_id, order_ts, customer_id, product_id, quantity, unit_price, currency, order_status`

| Column | Rule applied by Glue |
|---|---|
| `order_id`, `customer_id`, `product_id` | trimmed; row dropped if empty |
| `order_ts` | `try_cast` to timestamp; row dropped if it can't be read |
| `quantity` | `try_cast` to int; row dropped unless > 0 |
| `unit_price` | `try_cast` to `decimal(12,2)`; row dropped if missing or negative |
| `currency` | trimmed, upper-cased |
| `order_status` | trimmed, lower-cased |

Header names are matched case-insensitively and in any order; extra columns are allowed.

## Run it locally

No AWS account needed.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt     # PySpark needs Java: 17 or 21 for PySpark 4.x (8/11/17 for 3.x)
pytest -v                               # 11 pass; tests/test_dag.py is skipped without Airflow
python scripts/generate_sample_output.py   # rewrites output/ from a real Lambda + Glue run
python docs/generate_diagrams.py           # redraws docs/images/, including real_results.svg from output/
```

DAG tests (Airflow 2.10 supports Python 3.8–3.12):

```bash
pip install "apache-airflow==2.10.5" apache-airflow-providers-amazon apache-airflow-providers-common-sql \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt
pytest -v tests/test_dag.py
```

Terraform checks:

```bash
cd terraform && terraform fmt -check -recursive && terraform init -backend=false && terraform validate
```

## Deploy

```bash
# 1. Infrastructure
cd terraform
cp terraform.tfvars.example terraform.tfvars    # set redshift_admin_password
terraform init && terraform apply
terraform output                                # values for .env / Airflow

# 2. Redshift tables: run sql/redshift_schema.sql in the Redshift query editor

# 3. Airflow (MWAA or self-hosted)
#    - pip install -r requirements.txt
#    - copy dags/, sql/ and quality/ side by side into the DAGs folder
#    - connections: aws_default, redshift_default
#    - env vars from .env.example (values from terraform output)
#    - attach the airflow_policy_arn output to the MWAA execution role

# 4. Test it
aws s3 cp sample_data/orders_sample.csv s3://<raw_bucket>/incoming/
#    -> moved to validated/<today>/ ; the next day's DAG run processes it
#    (or trigger the DAG manually with logical date = today)
```

## Data quality checks

Each query returns a count of failing rows; the `data_quality_checks` task fails if any is above 0.

| Check | Fails when |
|---|---|
| `staging_not_empty` | the load put no rows in `staging.orders_stg` |
| `null_keys` | a fact row is missing `order_id`, `product_id` or `customer_id` |
| `duplicate_order_lines` | `(order_id, product_id)` appears more than once in the fact table |
| `non_positive_quantity` | a fact row has `quantity <= 0` |
| `line_total_mismatch` | `line_total` differs from `quantity × unit_price` by more than 0.01 |
| `future_orders` | `order_ts` is more than a day in the future |
| `orphan_customers` | a fact row's customer is missing from `dim_customer` |
| `orphan_products` | a fact row's product is missing from `dim_product` |

## Regenerate this project

```bash
python setup_project.py
```
