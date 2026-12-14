"""Build academy/index.html: embeds the repository files the lessons quote.
Run from anywhere: python academy/build.py"""
import json, pathlib
HERE = pathlib.Path(__file__).resolve().parent
R = HERE.parent  # repository root
F = {
 'csv':   ('sample_data/orders_sample.csv','Nine sample order lines, including deliberately broken ones.'),
 'badcsv':('sample_data/bad_orders_missing_column.csv','A file whose header is missing unit_price. The Lambda quarantines it.'),
 'lambda':('lambda/validate_and_trigger.py','The gatekeeper. Runs on every new CSV in incoming/ and moves it to validated/ or quarantine/.'),
 'dag':   ('dags/ecommerce_pipeline_dag.py','The daily Airflow DAG: sensor → Glue → Redshift load → quality checks.'),
 'glue':  ('glue/transform_orders.py','The PySpark cleaning job. transform() is pure so it can be tested without AWS.'),
 'schema':('sql/redshift_schema.sql','Creates the staging table and the star schema (two dimensions, one fact).'),
 'load':  ('sql/load_redshift.sql','COPY + dedupe + upsert. Airflow runs the whole file as one transaction.'),
 'checks':('quality/checks.sql','Eight data quality queries. Each returns a count of failing rows.'),
 'tf':    ('terraform/main.tf','All the AWS infrastructure: buckets, Lambda + trigger, Glue job, IAM roles, Redshift Serverless.'),
 'lpol':  ('iam/lambda_policy.json','Least-privilege permissions for the Lambda.'),
 'log':   ('output/lambda_routing_log.txt','Real Lambda results from running it on the sample files.'),
 'out':   ('output/transformed_orders_sample.csv','Real Glue output for the 9-row sample: 4 clean rows survive.'),
 'tests': ('output/test_results.txt','The project’s pytest run: 11 tests passing.'),
 'env':   ('.env.example','Settings Airflow reads. Values come from terraform output.'),
}
files = {k:{'n':p,'about':a,'body':(R/p).read_text().rstrip('\n')} for k,(p,a) in F.items()}
js = json.dumps(files, ensure_ascii=False).replace('</', '<\\/')
src = (HERE/'src'/'app.html').read_text()
app = (HERE/'src'/'content.js').read_text()+'\n'+(HERE/'src'/'engine.js').read_text()
out = src.replace('/*__FILES__*/{}', js).replace('__APP__', app)
(HERE/'index.html').write_text(out)
print('built', len(out), 'bytes')
