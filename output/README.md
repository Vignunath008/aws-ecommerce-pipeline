# Sample output

Real results from running this repository's code on `sample_data/` (no AWS account needed).
See the [Real results](../README.md#real-results) section of the main README for a walkthrough.

| File | What it shows | Produced by |
|------|---------------|-------------|
| `lambda_routing_log.txt` | The Lambda moving the good file to `validated/` and the bad and empty files to `quarantine/`, with its log lines and the `reject_reason` metadata | `scripts/generate_sample_output.py` (moto S3) |
| `transformed_orders_sample.csv` | Glue `transform()` output for `orders_sample.csv`: 9 rows in, 4 clean rows out | `scripts/generate_sample_output.py` (local Spark) |
| `transform_summary.txt` | Row counts and a verdict for every input row | `scripts/generate_sample_output.py` |
| `transformed_schema.txt` | Spark schema of the transform output (matches `staging.orders_stg`) | `scripts/generate_sample_output.py` |
| `test_results.txt` | pytest: Lambda (moto S3), Glue transform (local Spark), SQL checks | `pytest -v` |
| `test_results_dag.txt` | pytest of the Airflow DAG under Airflow 2.10.5 | `pytest -v tests/test_dag.py` |
| `dag_rendered_2026-11-18.txt` | The DAG's task tree and every templated value for `ds=2026-11-18`, including the SQL Redshift receives | `airflow tasks list` / `airflow tasks render` |
| `quality_checks_parsed.txt` | The 8 checks as the DAG's `parse_checks()` reads them from `quality/checks.sql` | `parse_checks()` |
| `terraform_checks.txt` | `terraform fmt -check`, `init -backend=false`, `validate` and `providers` | Terraform 1.17.3 |

To regenerate the Lambda and Glue files:

```bash
pip install -r requirements-dev.txt
python scripts/generate_sample_output.py
```
