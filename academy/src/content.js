/* ---------- the scene: where each player stands on the stage (viewBox 1040 x 560) ---------- */
const NODES={
 user:{n:'Order export',s:'the shop',x:85,y:205,k:'person'},
 inc:{n:'raw · incoming/',s:'S3 landing zone',x:245,y:205,k:'bucket'},
 lam:{n:'Lambda',s:'gatekeeper',x:415,y:205,k:'lambda'},
 val:{n:'raw · validated/',s:'good files by day',x:590,y:120,k:'bucket'},
 qua:{n:'raw · quarantine/',s:'rejected files',x:590,y:345,k:'quar'},
 air:{n:'Airflow DAG',s:'runs @daily',x:935,y:95,k:'airflow'},
 glue:{n:'Glue job',s:'PySpark cleaning',x:760,y:235,k:'glue'},
 cur:{n:'S3 curated',s:'Parquet by day',x:940,y:285,k:'bucket2'},
 rs:{n:'Redshift',s:'star schema',x:760,y:430,k:'redshift'},
 dq:{n:'Quality checks',s:'8 SQL counts',x:945,y:462,k:'dq'}
};
const EDGES=['user>inc','inc>lam','lam>val','lam>qua','val>glue','glue>cur','cur>rs','air>val','air>glue','air>rs','air>dq','dq>rs'];
const ALL=Object.keys(NODES).join(' ');
const FULL=['user>inc:file:upload','inc>lam:ctl:S3 event','lam>val:file:valid','val>glue:file:read CSV','glue>cur:data:Parquet','cur>rs:data:COPY','dq>rs:sql:check'];

/* what each player takes in, does and gives out (rail card) */
const INFO={
 user:{in:'Orders from the online shop',does:'Exports them as CSV files, one row per product in an order',out:'A CSV uploaded to incoming/',src:'README.md'},
 inc:{in:'Uploaded CSV files',does:'Holds them for a moment and fires an S3 event for each new .csv',out:'An event that wakes the Lambda',src:'terraform/main.tf'},
 lam:{in:'One S3 event per file',does:'Checks extension, size and header; moves the file',out:'validated/<day>/ or quarantine/<day>/',src:'lambda/validate_and_trigger.py'},
 val:{in:'Files that passed the gate',does:'Groups them by the day they arrived',out:'One folder per day for Airflow and Glue',src:'lambda/validate_and_trigger.py'},
 qua:{in:'Files that failed the gate',does:'Keeps them with a reject_reason tag for a human',out:'Nothing automatic: someone fixes and re-uploads',src:'lambda/validate_and_trigger.py'},
 air:{in:'The calendar: one run per day',does:'Waits for files, then starts Glue, the load and the checks in order',out:'A green or red run per day',src:'dags/ecommerce_pipeline_dag.py'},
 glue:{in:'One day of validated CSVs',does:'Trims, types, drops bad rows, dedupes, adds line_total',out:'Parquet in curated/orders/load_date=<day>/',src:'glue/transform_orders.py'},
 cur:{in:'Clean Parquet from Glue',does:'Stores one overwriteable folder per day',out:'Files Redshift COPYs from',src:'glue/transform_orders.py'},
 rs:{in:'One day of Parquet',does:'Stages, dedupes and upserts in one transaction',out:'dim_customer, dim_product, fact_order_lines',src:'sql/load_redshift.sql'},
 dq:{in:'The tables after the load',does:'Runs 8 queries that count bad rows',out:'Pass, or a failed Airflow task',src:'quality/checks.sql'}
};

const MODS=[
 {id:'m1',t:'The big picture'},
 {id:'m2',t:'Data arrives'},
 {id:'m3',t:'Daily processing'},
 {id:'m4',t:'The warehouse'},
 {id:'m5',t:'Running it for real'}
];

const CAST=`<div class="cast">${[
 ['S3 buckets','Cloud folders: raw, curated, scripts'],['Lambda','Checks each new file in seconds'],['Airflow','The daily conductor'],['Glue','Spark job that cleans the data'],
 ['Redshift','SQL warehouse for analysts'],['Quality checks','8 queries that must return 0'],['Terraform','Builds all the AWS parts from code'],['IAM','Permission slips for each part']
].map(([a,b])=>`<div><b>${a}</b><small>${b}</small></div>`).join('')}</div>`;

const L=[
/* ===================== module 1 ===================== */
{id:'welcome',m:'m1',t:'Meet the pipeline',lvl:'Beginner',min:8,
 hook:'An online shop sells all day. Every order becomes a row in a CSV file. This project turns those files into clean tables that analysts can trust.',
 learn:[['What problem the project solves',0],['Who the players are',2],['How a file travels end to end',3],['Why there are two halves',4]],
 q:['Why not load the CSV straight into Redshift?','Raw files are messy: blank IDs, impossible dates, zero quantities, duplicates and mixed casing. Loading them directly would put wrong numbers in front of analysts. The pipeline checks, cleans and dedupes first, then verifies the result.'],
 steps:[
 {ph:'setup',t:'A shop full of orders',p:'The shop exports its orders as CSV files. Each row is one <b>order line</b>: one product inside one order. Order <code>O1001</code> bought two products, so it has two rows.',e:'A CSV is a spreadsheet saved as plain text, with commas between the columns.',hi:'user',f:'csv',hl:[1,3]},
 {ph:'setup',t:'Raw data is messy',p:'Look closely at the sample: a quantity of <code>0</code>, a missing order ID, the date <code>not-a-date</code>, a price of <code>-3.00</code>, and <code>usd</code> next to <code>USD</code>. Order <code>O1002</code> even appears twice with different statuses.',e:'If we added these rows up as they are, “total sales” would be wrong.',hi:'user',f:'csv',hl:[4,10]},
 {ph:'cast',t:'Meet the cast',p:'Eight AWS and open-source tools share the work. Each does one job well, and they hand the data along like a relay race.',e:'You don’t need to know any of them yet. Each gets its own lesson.',hi:ALL,card:CAST},
 {ph:'flow',t:'One file’s journey',p:'A file is uploaded to <b>S3</b>, checked by <b>Lambda</b>, moved to <code>validated/</code>, cleaned by <b>Glue</b> into Parquet, copied into <b>Redshift</b>, and finally verified by <b>quality checks</b>.',e:'Upload → check → clean → load → verify.',hi:ALL,fl:FULL},
 {ph:'flow',t:'Two halves',p:'The left half is <b>event-driven</b>: the Lambda reacts within seconds of each upload. The right half is <b>scheduled</b>: Airflow runs once a day and processes everything that arrived that day.',e:'Files are sorted as they arrive; the heavy work happens once a day in a batch.',hi:'inc lam val qua air',fl:['inc>lam:ctl:instantly','air>val:ctl:once a day']},
 {ph:'recap',t:'This is called batch ETL',p:'<b>E</b>xtract the files, <b>T</b>ransform them (Glue), <b>L</b>oad them into the warehouse (Redshift). Doing it once a day for a day’s worth of data is a <b>batch</b> pipeline.',e:'ETL = take data out, fix it up, put it somewhere useful.',hi:'glue rs',fl:['glue>cur:data:transform','cur>rs:data:load']}
 ],
 lab:{t:'Who does which job?',hint:'Think of the relay: who reacts to uploads, who cleans, who stores tables, who keeps the schedule?',items:[
  {q:'Which tool cleans and dedupes the rows?',o:['Lambda','Glue','Redshift','Airflow'],a:1,why:'Glue runs the PySpark script glue/transform_orders.py.'},
  {q:'Which tool decides <b>when</b> each step runs?',o:['Lambda','Glue','Redshift','Airflow'],a:3,why:'Airflow’s DAG runs @daily and chains the tasks.'},
  {q:'Which tool reacts to each upload within seconds?',o:['Lambda','Glue','Redshift','Airflow'],a:0,why:'An S3 ObjectCreated event invokes the Lambda.'},
  {q:'Where do analysts run their SQL?',o:['S3','Glue','Redshift','Lambda'],a:2,why:'Redshift holds the star schema in the analytics schema.'}]}
},
{id:'vocab',m:'m1',t:'Cloud words in plain English',lvl:'Beginner',min:7,
 hook:'Before going deeper, here is every tool in one plain sentence.',
 learn:[['S3, buckets and prefixes',0],['Lambda and events',1],['Airflow and DAGs',2],['Glue, Spark and Parquet',3],['Redshift, Terraform and IAM',4]],
 q:['Is validated/ a real folder?','No. S3 has no real folders. A file’s full name (its key) is e.g. validated/2026-11-18/orders.csv, and tools show the part before each / as a folder. That leading part is called a prefix.'],
 steps:[
 {ph:'storage',t:'S3: files in the cloud',p:'<b>Amazon S3</b> stores files (called <b>objects</b>) in <b>buckets</b>. This project has three buckets: <b>raw</b> (incoming, validated, quarantine), <b>curated</b> (clean Parquet) and <b>scripts</b> (the Glue code).',e:'A bucket is like a huge shared drive; a prefix like incoming/ acts as a folder.',hi:'inc val qua cur',f:'tf',hl:[24,35]},
 {ph:'compute',t:'Lambda: code that wakes up',p:'<b>AWS Lambda</b> runs a small function only when something happens, here “a new .csv landed in incoming/”. No server to manage; you pay per run.',e:'A doorbell that runs a bit of Python each time it rings.',hi:'lam',fl:['inc>lam:ctl:event']},
 {ph:'orchestrate',t:'Airflow: the scheduler',p:'<b>Apache Airflow</b> runs <b>DAGs</b>: lists of tasks with arrows saying what must finish first. This DAG has 4 tasks and runs once a day.',e:'A smart to-do list that ticks itself off every day, in order, and retries when something fails.',hi:'air',fl:['air>glue:ctl:start']},
 {ph:'compute',t:'Glue, Spark and Parquet',p:'<b>AWS Glue</b> rents you a <b>Spark</b> cluster to process data in parallel. The output is <b>Parquet</b>: a compressed, column-based file format that warehouses read quickly.',e:'Glue is a data-cleaning factory; Parquet is a tidy, compact box to ship the result in.',hi:'glue cur',fl:['glue>cur:data:Parquet']},
 {ph:'warehouse',t:'Redshift, Terraform, IAM',p:'<b>Redshift</b> is a SQL data warehouse built for big analytical queries. <b>Terraform</b> describes all the AWS pieces as code so they can be created with one command. <b>IAM</b> policies say exactly what each piece may touch.',e:'Redshift answers questions; Terraform builds the kitchen; IAM hands out the keys.',hi:'rs',f:'tf',hl:[193,216]}
 ],
 lab:{t:'Match the word',hint:'Each answer is used once.',items:[
  {q:'“A list of tasks with arrows saying what runs first.”',o:['Bucket','DAG','Parquet','IAM policy'],a:1,why:'DAG = directed acyclic graph.'},
  {q:'“A compressed column-based file format.”',o:['CSV','DAG','Parquet','Prefix'],a:2,why:'Glue writes Parquet to the curated bucket.'},
  {q:'“The validated/2026-11-18/ part of a file’s name.”',o:['Bucket','Prefix','Lambda','Partition key'],a:1,why:'S3 has no folders; the leading part of the key is a prefix.'},
  {q:'“A document listing what a service may read or write.”',o:['Terraform','IAM policy','DAG','Event'],a:1,why:'See iam/*.json; Terraform fills in the bucket names.'}]}
},
/* ===================== module 2 ===================== */
{id:'upload',m:'m2',t:'Dropping a file in incoming/',lvl:'Beginner',min:7,
 hook:'Everything starts with one upload. Terraform wires S3 so that the right uploads, and only those, wake the Lambda.',
 learn:[['The raw bucket’s three areas',0],['How an upload becomes an event',2],['Which uploads trigger the Lambda',3]],
 q:['What happens if someone uploads orders.txt?','Nothing. The S3 notification only fires for keys starting with incoming/ and ending in .csv, so the Lambda never runs and the file simply sits in incoming/.'],
 steps:[
 {ph:'setup',t:'One bucket, three areas',p:'The raw bucket has three prefixes: <code>incoming/</code> where files land, <code>validated/</code> for files that passed, and <code>quarantine/</code> for files that failed.',e:'Like an inbox, an approved tray and a rejected tray on one desk.',hi:'inc val qua'},
 {ph:'upload',t:'Uploading a file',p:'Anyone with access copies a file in, for example with the AWS CLI: <code>aws s3 cp sample_data/orders_sample.csv s3://&lt;raw_bucket&gt;/incoming/</code>',e:'This is the only thing a person does. Everything after is automatic.',hi:'user inc',fl:['user>inc:file:aws s3 cp']},
 {ph:'trigger',t:'S3 fires an event',p:'Terraform adds a <b>bucket notification</b>: on <code>s3:ObjectCreated:*</code> with prefix <code>incoming/</code> and suffix <code>.csv</code>, invoke the Lambda. A separate <b>permission</b> lets S3 call it.',e:'S3 rings the Lambda’s doorbell for every new CSV in incoming/.',hi:'inc lam',fl:['inc>lam:ctl:ObjectCreated'],f:'tf',hl:[102,119]},
 {ph:'trigger',t:'What the event carries',p:'The event is JSON with the bucket name, the object key (URL-encoded, so spaces arrive as <code>+</code>) and <code>eventTime</code> in UTC. The Lambda decodes the key with <code>unquote_plus</code>.',e:'The doorbell message says which bucket, which file and when.',hi:'lam',f:'lambda',hl:[74,81]}
 ],
 lab:{t:'Does this upload wake the Lambda?',hint:'Check two things: does the key start with incoming/ and end with exactly .csv? S3 filters are case-sensitive.',items:[
  {q:'<code>incoming/orders_2026-11-18.csv</code>',o:['Triggers','No trigger'],a:0,why:'Matches both the prefix and the suffix.'},
  {q:'<code>incoming/orders.txt</code>',o:['Triggers','No trigger'],a:1,why:'Suffix filter is .csv.'},
  {q:'<code>validated/2026-11-18/orders.csv</code>',o:['Triggers','No trigger'],a:1,why:'Prefix must be incoming/. Good thing too: the Lambda’s own moves would otherwise trigger it again.'},
  {q:'<code>incoming/eu/shop-b.csv</code>',o:['Triggers','No trigger'],a:0,why:'Prefix matching only looks at the start of the key, so sub-folders count.'},
  {q:'<code>incoming/ORDERS.CSV</code>',o:['Triggers','No trigger'],a:1,why:'S3 suffix filters are case-sensitive, so .CSV does not match .csv.'}]}
},
{id:'gatekeeper',m:'m2',t:'The Lambda gatekeeper',lvl:'Beginner',min:10,
 hook:'The Lambda decides in seconds whether a file is worth processing. It only checks the outside of the file, never every row.',
 learn:[['The three checks',1],['Why it reads only 4 KB',3],['How a “move” works in S3',4],['What quarantine keeps',5]],
 q:['A file has a perfect header but every quantity is “abc”. Where does it go?','validated/. The Lambda only checks the extension, the size and the header. Bad values inside rows are Glue’s job, and Glue will drop those rows later.'],
 steps:[
 {ph:'check',t:'Wake up per file',p:'One event can hold several records. The handler loops over them, decodes each key, works out the arrival day, and runs <code>check_object</code>.',e:'One run can handle several files; each gets its own verdict.',hi:'lam',fl:['inc>lam:ctl:event'],f:'lambda',hl:[74,86]},
 {ph:'check',t:'Check 1 and 2: name and size',p:'The key must end in <code>.csv</code>. Then a cheap <code>head_object</code> call reads the size: <b>0 bytes</b> means “empty file”, over <b>500 MB</b> means “file too large”.',e:'Look at the label and weigh the parcel before opening it.',hi:'lam',f:'lambda',hl:[53,60]},
 {ph:'check',t:'Check 3: the header',p:'The header must contain all 8 columns: <code>order_id, order_ts, customer_id, product_id, quantity, unit_price, currency, order_status</code>. Case, spaces, a byte-order mark, column order and extra columns don’t matter.',e:'Every required column has to be there; extras are fine.',hi:'lam',f:'lambda',hl:[30,42]},
 {ph:'check',t:'Reading only 4 KB',p:'To read the header the Lambda asks S3 for <code>Range="bytes=0-4095"</code>, just the first 4 KB. A 400 MB file costs the same to check as a tiny one.',e:'Peek at the first page instead of reading the whole book.',hi:'lam',f:'lambda',hl:[61,63]},
 {ph:'route',t:'Pass: move to validated/',p:'S3 has no “move”. The Lambda <b>copies</b> the object to <code>validated/&lt;arrival-date&gt;/&lt;file&gt;</code> and then <b>deletes</b> the original from incoming/.',e:'A move is copy + delete.',hi:'lam val',fl:['lam>val:file:copy + delete'],f:'lambda',hl:[66,71]},
 {ph:'route',t:'Fail: quarantine with a reason',p:'A failing file goes to <code>quarantine/&lt;arrival-date&gt;/</code> and the reason is stored as object metadata <code>reject_reason</code>. Any crash while checking (for example an unreadable file) also counts as a failure.',e:'Rejected parcels get a sticky note saying why.',hi:'lam qua',fl:['lam>qua:bad:reject_reason'],f:'lambda',hl:[83,92]},
 {ph:'route',t:'Real results',p:'This is the real log from running the Lambda on the sample files: one validated, one quarantined for <code>missing columns: [\'unit_price\']</code>, one quarantined as an empty file.',e:'Two of three files were stopped at the door.',hi:'lam val qua',fl:['lam>val:file:validated','lam>qua:bad:quarantined'],f:'log',hl:[1,3]}
 ],
 lab:{t:'Validated or quarantined?',hint:'The Lambda only checks: ends in .csv, size between 1 byte and 500 MB, and all 8 columns in the header. It never looks at the rows.',items:[
  {q:'<code>orders_sample.csv</code>, 600 bytes, header has all 8 columns',o:['validated/','quarantine/'],a:0,why:'Passes all three checks.'},
  {q:'<code>bad_orders_missing_column.csv</code>, header lacks unit_price',o:['validated/','quarantine/'],a:1,why:'reject_reason: missing columns: [\'unit_price\'].'},
  {q:'<code>empty.csv</code>, 0 bytes',o:['validated/','quarantine/'],a:1,why:'reject_reason: empty file.'},
  {q:'Header in CAPITALS, columns shuffled, plus an extra <code>coupon</code> column',o:['validated/','quarantine/'],a:0,why:'Header names are lower-cased and only presence is checked.'},
  {q:'Perfect header, but every quantity is <code>abc</code>',o:['validated/','quarantine/'],a:0,why:'Row values aren’t checked here. Glue will drop these rows.'},
  {q:'<code>orders.csv</code>, 750 MB',o:['validated/','quarantine/'],a:1,why:'MAX_BYTES is 500 MB: file too large.'}]}
},
{id:'arrival',m:'m2',t:'Folders by arrival day',lvl:'Intermediate',min:6,
 hook:'Files are grouped by the day they arrived, not by the order dates inside them. This small choice keeps late orders from getting lost.',
 learn:[['Where the date comes from',0],['Why not the order date',1],['How it connects to Airflow',2]],
 q:['A file with orders from last week arrives today. Which run processes it?','Today’s. It lands in validated/<today>/, and the DAG run whose logical date is today picks it up. Nothing is skipped just because the orders are old.'],
 steps:[
 {ph:'date',t:'The date comes from S3',p:'<code>arrival_date</code> takes the first 10 characters of the event’s <code>eventTime</code> (UTC), e.g. <code>2026-11-18</code>. If it’s missing, it uses the current UTC date.',e:'The folder date is the postmark, not the date written inside the letter.',hi:'lam val',fl:['lam>val:file:validated/2026-11-18/'],f:'lambda',hl:[45,50]},
 {ph:'why',t:'Why not the order date?',p:'If files were filed by order date, a back-dated file arriving late would land in a day Airflow already processed, and it would never be loaded. Filing by arrival means every file lands in a day that is still to come.',e:'Late mail still gets opened, because it goes in today’s tray.',hi:'val'},
 {ph:'link',t:'The handshake with Airflow',p:'Airflow’s run for day <code>ds</code> looks exactly in <code>validated/{{ ds }}/</code>. That shared date is the only link between the two halves: the Lambda never calls Airflow or Glue directly.',e:'They never talk; they agree on a folder name.',hi:'val air',fl:['air>val:ctl:validated/{{ ds }}/'],f:'dag',hl:[77,87]}
 ],
 lab:{t:'Which folder?',hint:'Only the UTC time of the upload matters.',items:[
  {q:'Uploaded <code>2026-11-18T09:00Z</code>, orders dated 2026-11-18',o:['validated/2026-11-18/','validated/2026-11-17/','validated/2026-11-19/'],a:0,why:'Same day, simple case.'},
  {q:'Uploaded <code>2026-11-19T00:30Z</code>, orders dated 2026-11-17',o:['validated/2026-11-17/','validated/2026-11-18/','validated/2026-11-19/'],a:2,why:'Arrival day wins; the order date is ignored.'},
  {q:'Uploaded 23:30 on 18 Nov in New York (UTC−5)',o:['validated/2026-11-18/','validated/2026-11-19/'],a:1,why:'23:30 in New York is 04:30 UTC on 19 Nov.'}]}
},
/* ===================== module 3 ===================== */
{id:'dag',m:'m3',t:'Airflow runs the day',lvl:'Beginner',min:9,
 hook:'Airflow is the only thing that starts Glue. Once a day it waits for files, then runs four tasks in a fixed order.',
 learn:[['The DAG settings',0],['The four tasks',1],['How the sensor waits',2],['What ds means',3]],
 q:['Nothing arrives on a Sunday. Is the run red?','No. The sensor waits up to 6 hours, then soft_fail marks it skipped instead of failed. The downstream tasks are skipped too, so the run shows no error.'],
 steps:[
 {ph:'config',t:'The DAG’s settings',p:'<code>schedule="@daily"</code>, <code>catchup=False</code> (missed days are not back-filled automatically), <code>max_active_runs=1</code> (one day at a time), and every task retries <b>2 times</b>, 5 minutes apart.',e:'Run once a day, never two days at once, and try again twice before giving up.',hi:'air',f:'dag',hl:[31,75]},
 {ph:'tasks',t:'Four tasks in a chain',p:'<code>wait_for_file &gt;&gt; transform &gt;&gt; load &gt;&gt; quality</code>. Each starts only when the previous one succeeded.',e:'Wait → clean → load → check.',hi:'air val glue rs dq',fl:['air>val:ctl:1 wait','air>glue:ctl:2 transform','air>rs:ctl:3 load','air>dq:ctl:4 check'],f:'dag',hl:[116,116]},
 {ph:'sensor',t:'The S3 sensor',p:'<code>S3KeySensor</code> looks for <code>validated/{{ ds }}/*.csv</code> every 5 minutes for up to 6 hours. <code>mode="reschedule"</code> frees its worker slot between checks. <code>soft_fail=True</code> turns a timeout into “skipped”.',e:'Peek every 5 minutes; if nothing turns up by lunch, skip the day quietly.',hi:'air val',fl:['air>val:ctl:poke every 5 min'],f:'dag',hl:[78,87]},
 {ph:'dates',t:'What {{ ds }} means',p:'<code>ds</code> is the run’s <b>logical date</b>: the day being processed. The run for 18 Nov starts just after 18 Nov ends, so all of that day’s files are already in <code>validated/2026-11-18/</code>.',e:'Tonight’s run processes today; it starts at midnight.',hi:'air val'},
 {ph:'start',t:'Starting Glue',p:'<code>GlueJobOperator</code> starts the job with two arguments, <code>--source_path</code> = the day’s validated folder and <code>--target_path</code> = <code>…/load_date={{ ds }}/</code>, and waits for it to finish.',e:'Airflow tells Glue exactly which folder to read and where to write.',hi:'air glue',fl:['air>glue:ctl:start + wait'],f:'dag',hl:[89,97]}
 ],
 lab:{t:'Put the DAG in order',hint:'Look at the last line of the DAG file.',items:[
  {q:'Task 1',o:['load_redshift','wait_for_orders_file','data_quality_checks','glue_transform_orders'],a:1,why:'The sensor gates everything.'},
  {q:'Task 2',o:['load_redshift','wait_for_orders_file','data_quality_checks','glue_transform_orders'],a:3,why:'Clean before loading.'},
  {q:'Task 3',o:['load_redshift','wait_for_orders_file','data_quality_checks','glue_transform_orders'],a:0,why:'COPY the Parquet Glue wrote.'},
  {q:'Task 4',o:['load_redshift','wait_for_orders_file','data_quality_checks','glue_transform_orders'],a:2,why:'Check what was loaded.'},
  {q:'Airflow was switched off for 3 days. What runs when it comes back?',o:['All 3 missed days','Only the most recent day'],a:1,why:'catchup=False: older days need a manual trigger or backfill.'}]}
},
{id:'glue',m:'m3',t:'Glue cleans the rows',lvl:'Beginner',min:12,
 hook:'Glue reads one day of CSVs and keeps only rows that make sense. In the sample, 9 rows go in and 4 come out.',
 learn:[['How the job is set up',0],['Trim and try_cast',2],['The six filters',3],['Standardising values',4]],
 q:['Why try_cast instead of cast?','try_cast turns an unreadable value like “not-a-date” into NULL instead of crashing the whole job. The NULL is then removed by a filter, so one bad row can’t stop a day’s load.'],
 steps:[
 {ph:'setup',t:'The Glue job',p:'Terraform defines a Glue 4.0 job: PySpark, 2 workers of type <code>G.1X</code>, 60-minute timeout. The script is uploaded to the <b>scripts</b> bucket and Glue runs it from there.',e:'A small rented Spark cluster that runs our Python file.',hi:'glue',f:'tf',hl:[121,172]},
 {ph:'read',t:'Read the day’s CSVs',p:'<code>main()</code> reads every CSV under <code>--source_path</code> with a header, in <code>PERMISSIVE</code> mode, and adds <code>source_file</code> (which file each row came from).',e:'Open every file in today’s folder and remember where each row came from.',hi:'val glue',fl:['val>glue:file:read CSVs'],f:'glue',hl:[70,74]},
 {ph:'clean',t:'Trim and try_cast',p:'Column names are lower-cased. IDs are trimmed, so <code> C006 </code> becomes <code>C006</code>. Then <code>order_ts</code>, <code>quantity</code> and <code>unit_price</code> are converted with <code>try_cast</code>, which gives NULL instead of an error.',e:'Tidy the spaces, then turn text into real dates and numbers where possible.',hi:'glue',f:'glue',hl:[22,33]},
 {ph:'filter',t:'Six filters',p:'A row survives only if it has an <code>order_id</code>, a <code>customer_id</code>, a <code>product_id</code>, a valid <code>order_ts</code>, a <b>quantity above 0</b> and a <b>price of 0 or more</b>.',e:'No IDs, no date, no items or a negative price means the row is dropped.',hi:'glue',f:'glue',hl:[36,41]},
 {ph:'clean',t:'Standard values',p:'<code>currency</code> is upper-cased (<code>usd</code> → <code>USD</code>) and <code>order_status</code> is lower-cased (<code> Delivered</code> → <code>delivered</code>).',e:'Spell the same thing the same way, so GROUP BY works.',hi:'glue',f:'glue',hl:[34,35]},
 {ph:'result',t:'9 rows in, 4 out',p:'The real output on the sample keeps <code>O1001</code> (two lines), the newer <code>O1002</code> and <code>O1006</code>. Dropped: zero quantity, bad date, negative price, missing order_id, and the older duplicate of <code>O1002</code>.',e:'Less than half the rows were good enough. That is why this step exists.',hi:'glue cur',fl:['glue>cur:data:4 clean rows'],f:'out'}
 ],
 lab:{t:'Keep or drop each sample row?',hint:'Apply the six filters, then remember: for the same (order_id, product_id), only the latest order_ts survives.',items:[
  {q:'<code>O1001,…09:15:00,C001,P100,2,19.99,usd,PLACED</code>',o:['Keep','Drop'],a:0,why:'All valid; currency becomes USD, status placed.'},
  {q:'<code>O1001,…09:15:00,C001,P200,1,5.50,usd,PLACED</code>',o:['Keep','Drop'],a:0,why:'Different product, so not a duplicate.'},
  {q:'<code>O1002,…10:02:30,C002,P100,1,19.99,USD,placed</code>',o:['Keep','Drop'],a:1,why:'Older version of O1002/P100; the 11:45 row wins.'},
  {q:'<code>O1002,…11:45:00,C002,P100,3,19.99,USD,shipped</code>',o:['Keep','Drop'],a:0,why:'Latest version of this order line.'},
  {q:'<code>O1003,…12:30:00,C003,P300,0,49.00,USD,placed</code>',o:['Keep','Drop'],a:1,why:'Quantity must be above 0.'},
  {q:'<code>,…13:00:00,C004,P100,1,19.99,USD,placed</code>',o:['Keep','Drop'],a:1,why:'Missing order_id.'},
  {q:'<code>O1004,not-a-date,C004,P100,1,19.99,USD,placed</code>',o:['Keep','Drop'],a:1,why:'try_cast gives NULL, then the filter drops it.'},
  {q:'<code>O1005,…14:10:00,C005,P400,1,-3.00,USD,placed</code>',o:['Keep','Drop'],a:1,why:'unit_price must be 0 or more.'},
  {q:'<code>O1006,…15:20:00, C006 ,P500,4,12.25,eur, Delivered</code>',o:['Keep','Drop'],a:0,why:'Spaces are trimmed; becomes C006, EUR, delivered.'}]}
},
{id:'parquet',m:'m3',t:'Dedupe and write Parquet',lvl:'Intermediate',min:8,
 hook:'The last part of the Glue job removes duplicates, adds a line total and writes one overwriteable Parquet folder per day.',
 learn:[['Window dedupe',0],['line_total and load_ts',1],['Why column order matters',2],['Overwrite = safe re-runs',3]],
 q:['If you run Glue twice for the same day, how many copies end up in curated?','One. The write uses mode("overwrite") on load_date=<ds>/, so the second run replaces the first instead of adding to it.'],
 steps:[
 {ph:'dedupe',t:'Keep the latest line',p:'A <b>window</b> groups rows by <code>(order_id, product_id)</code>, sorts by <code>order_ts</code> newest first (ties: <code>source_file</code>), numbers them, and keeps number 1.',e:'If the same product in the same order shows up twice, keep the newest version.',hi:'glue',f:'glue',hl:[43,46]},
 {ph:'derive',t:'line_total and load_ts',p:'<code>line_total = quantity × unit_price</code> as <code>decimal(14,2)</code>, so <code>3 × 19.99 = 59.97</code> exactly. <code>load_ts</code> records when the row was processed.',e:'Work out each line’s price once, so every report uses the same number.',hi:'glue',f:'glue',hl:[48,52]},
 {ph:'contract',t:'Column order is a contract',p:'<code>STAGING_COLUMNS</code> must list columns in the same order as <code>staging.orders_stg</code>, because Redshift’s Parquet COPY maps columns <b>by position</b>, not by name. A test checks this.',e:'Glue and Redshift agree on the order of the columns; swap two and the data lands in the wrong place.',hi:'glue rs',f:'glue',hl:[11,15]},
 {ph:'write',t:'Overwrite one day',p:'If no rows survive, the job raises an error. Otherwise it writes Parquet with <code>mode("overwrite")</code> to <code>curated/orders/load_date=&lt;ds&gt;/</code>. Re-running a day replaces that folder exactly.',e:'Each day has its own drawer; re-doing a day empties the drawer first.',hi:'glue cur',fl:['glue>cur:data:overwrite load_date=ds'],f:'glue',hl:[76,83]}
 ],
 lab:{t:'Check your understanding',hint:'Think about overwrite, by-position COPY, and the zero-row check.',items:[
  {q:'Day 18 Nov is re-run after a fix. What happens in curated?',o:['A second copy is added','The day’s folder is replaced'],a:1,why:'mode("overwrite") on the load_date partition.'},
  {q:'Someone swaps quantity and unit_price in STAGING_COLUMNS. What breaks?',o:['Nothing, COPY matches names','Values land in the wrong columns'],a:1,why:'Parquet COPY maps by position.'},
  {q:'Every row in a day’s files is invalid. What does Glue do?',o:['Writes an empty folder','Fails with “No valid rows found”'],a:1,why:'row_count == 0 raises ValueError; Airflow will retry, then mark the task failed.'}]}
},
/* ===================== module 4 ===================== */
{id:'star',m:'m4',t:'The star schema',lvl:'Intermediate',min:9,
 hook:'Redshift holds a staging table plus a small star schema: one fact table of order lines surrounded by customer and product dimensions.',
 learn:[['Staging vs analytics',0],['Dimensions',1],['The fact table and its grain',2],['Distribution and sort keys',3]],
 q:['Redshift doesn’t enforce primary keys. So what stops duplicates?','The pipeline itself: Glue dedupes, the load SQL dedupes staging again and uses delete + insert, and the duplicate_order_lines quality check catches anything that slips through.'],
 steps:[
 {ph:'staging',t:'Staging: a landing table',p:'<code>staging.orders_stg</code> has the same 11 columns, in the same order, as Glue’s output. It is emptied and refilled on every load.',e:'A loading dock where today’s boxes are unpacked before shelving.',hi:'rs',f:'schema',hl:[5,19]},
 {ph:'dims',t:'Two dimensions',p:'<code>dim_customer</code> and <code>dim_product</code> store each ID once, with a generated key (<code>IDENTITY</code>) and <code>first_seen_ts</code>. <code>DISTSTYLE ALL</code> copies these small tables to every node so joins are fast.',e:'A list of every customer and every product we’ve ever seen, and when we first saw them.',hi:'rs',f:'schema',hl:[21,34]},
 {ph:'fact',t:'The fact table',p:'<code>fact_order_lines</code> has one row per product per order (its <b>grain</b>), with primary key <code>(order_id, product_id)</code>, quantity, price, <code>line_total</code>, status and <code>order_date</code>.',e:'One row for every line on every receipt. This is where sales are summed.',hi:'rs',f:'schema',hl:[36,52]},
 {ph:'tuning',t:'DISTKEY and SORTKEY',p:'<code>DISTKEY (customer_id)</code> keeps each customer’s rows on the same node. <code>SORTKEY (order_date)</code> lets queries like “last 7 days” skip old blocks.',e:'Store the rows in a smart order so common questions are fast.',hi:'rs'}
 ],
 lab:{t:'Which table answers it?',hint:'Facts hold events with numbers; dimensions describe things.',items:[
  {q:'Total revenue on 18 Nov',o:['fact_order_lines','dim_customer','dim_product','orders_stg'],a:0,why:'SUM(line_total) WHERE order_date = …'},
  {q:'When did we first see customer C002?',o:['fact_order_lines','dim_customer','dim_product','orders_stg'],a:1,why:'first_seen_ts.'},
  {q:'Exactly what did the last load copy in, before dedupe?',o:['fact_order_lines','dim_customer','dim_product','orders_stg'],a:3,why:'Staging holds only the latest batch.'}]}
},
{id:'load',m:'m4',t:'Loading in one transaction',lvl:'Intermediate',min:10,
 hook:'Airflow runs load_redshift.sql as one transaction: either every statement takes effect, or none does.',
 learn:[['Why DELETE, not TRUNCATE',0],['COPY with an IAM role',1],['Second dedupe',2],['New dimension rows',3],['Upsert by delete + insert',4]],
 q:['O1002 was “placed” yesterday and “shipped” today. What does the fact table show after today’s load?','One row, status shipped. The fact rows matching today’s (order_id, product_id) pairs are deleted, then today’s versions are inserted.'],
 steps:[
 {ph:'txn',t:'Empty staging (carefully)',p:'Airflow runs the file with <code>autocommit=False</code>, so it is one transaction. It starts with <code>DELETE FROM staging.orders_stg</code>, not <code>TRUNCATE</code>, because TRUNCATE commits immediately in Redshift and would break the all-or-nothing promise.',e:'Clear the loading dock without signing anything yet.',hi:'air rs',fl:['air>rs:ctl:one transaction'],f:'load',hl:[1,6]},
 {ph:'copy',t:'COPY from curated',p:'<code>COPY … FROM \'s3://…/load_date={{ ds }}/\' IAM_ROLE … FORMAT AS PARQUET</code>. Redshift pulls the files itself, using an IAM role that can only read the curated bucket.',e:'Redshift fetches today’s Parquet directly from S3.',hi:'cur rs',fl:['cur>rs:data:COPY'],f:'load',hl:[8,11]},
 {ph:'dedupe',t:'Dedupe again',p:'A temp table <code>orders_dedup</code> keeps one row per <code>(order_id, product_id)</code>: newest <code>order_ts</code>, then newest <code>load_ts</code>. A second safety net in case a batch has repeats.',e:'Belt and braces: check for duplicates once more.',hi:'rs',f:'load',hl:[13,25]},
 {ph:'dims',t:'Add new customers and products',p:'IDs not yet in <code>dim_customer</code> or <code>dim_product</code> are inserted with <code>first_seen_ts = MIN(order_ts)</code>. Existing ones are left alone.',e:'Only brand-new customers and products get added to the lists.',hi:'rs',f:'load',hl:[27,41]},
 {ph:'upsert',t:'Upsert the facts',p:'Delete fact rows whose <code>(order_id, product_id)</code> appear in this batch, then insert the batch with <code>order_date = TRUNC(order_ts)</code>. That is an <b>upsert</b>: update if present, insert if new.',e:'Swap old versions for new ones; add anything new.',hi:'rs',f:'load',hl:[43,55]},
 {ph:'commit',t:'Commit',p:'Only if every statement succeeded does the transaction commit. If COPY fails halfway, nothing has changed, and Airflow’s retry starts from a clean slate.',e:'All of it, or none of it.',hi:'air rs',fl:['air>rs:ok:commit']}
 ],
 lab:{t:'Predict the warehouse',hint:'Upsert key = (order_id, product_id). Dimensions only ever gain new IDs.',items:[
  {q:'The same day is loaded twice. Number of fact rows afterwards?',o:['Doubled','Unchanged'],a:1,why:'The second load deletes then re-inserts the same keys.'},
  {q:'A new customer C099 appears today. What happens to dim_customer?',o:['C099 is added','Nothing'],a:0,why:'Inserted because no matching customer_id exists.'},
  {q:'C001 orders again today. What happens to C001’s first_seen_ts?',o:['Updated to today','Unchanged'],a:1,why:'Existing dimension rows are never updated.'},
  {q:'The COPY fails because the IAM role is wrong. State of the fact table?',o:['Half loaded','Unchanged'],a:1,why:'One transaction: nothing commits.'}]}
},
{id:'quality',m:'m4',t:'Data quality checks',lvl:'Beginner',min:8,
 hook:'The last task asks eight questions of the warehouse. Each answer is a count of bad rows, and every count must be 0.',
 learn:[['How checks are written',0],['The eight checks',1],['What a failure does',2],['What it doesn’t do',3]],
 q:['If a check fails, is the bad data rolled back?','No. The load already committed in the previous task. The failed check turns the run red and alerts people; fixing the data is a separate step.'],
 steps:[
 {ph:'format',t:'Checks as SQL',p:'<code>quality/checks.sql</code> has blocks starting <code>-- name: &lt;check&gt;</code>. Each is a single query returning <b>one number</b>, the count of failing rows. The DAG splits the file on those markers.',e:'Eight questions whose correct answer is always zero.',hi:'dq',f:'checks',hl:[1,5]},
 {ph:'checks',t:'The eight checks',p:'<code>staging_not_empty</code>, <code>null_keys</code>, <code>duplicate_order_lines</code>, <code>non_positive_quantity</code>, <code>line_total_mismatch</code> (off by over 0.01), <code>future_orders</code> (more than a day ahead), <code>orphan_customers</code>, <code>orphan_products</code>.',e:'Empty load? Missing IDs? Duplicates? Silly numbers? Dates in the future? Facts pointing at unknown customers or products?',hi:'dq rs',fl:['dq>rs:sql:8 queries'],f:'checks',hl:[4,35]},
 {ph:'fail',t:'Any non-zero fails the task',p:'<code>run_quality_checks</code> runs each query through <code>RedshiftSQLHook</code>, prints <code>[DQ] name: value</code>, and if any value is above 0 (or NULL) raises <code>AirflowException</code> listing them.',e:'One bad answer turns the whole day red.',hi:'air dq',fl:['air>dq:ctl:run','dq>rs:sql:count'],f:'dag',hl:[51,63]},
 {ph:'limits',t:'An alarm, not an undo',p:'The load committed in the previous task, so failing checks do not roll anything back. They make the problem visible early, before analysts use the numbers. Note that the task’s 2 retries re-run the same checks.',e:'A smoke alarm: it tells you there’s a fire; it doesn’t put it out.',hi:'dq'}
 ],
 lab:{t:'Which check fires?',hint:'Match the symptom to the check name.',items:[
  {q:'A fact row has quantity 2, unit_price 19.99, line_total 40.00',o:['line_total_mismatch','non_positive_quantity','future_orders'],a:0,why:'|40.00 − 39.98| = 0.02 > 0.01.'},
  {q:'A fact row is dated next year',o:['null_keys','future_orders','orphan_products'],a:1,why:'order_ts > now + 1 day.'},
  {q:'COPY loaded zero rows into staging',o:['staging_not_empty','duplicate_order_lines','null_keys'],a:0,why:'Returns 1 when the count is 0.'},
  {q:'A fact row’s product_id isn’t in dim_product',o:['orphan_customers','orphan_products','null_keys'],a:1,why:'LEFT JOIN finds no matching product.'}]}
},
/* ===================== module 5 ===================== */
{id:'infra',m:'m5',t:'Terraform and permissions',lvl:'Intermediate',min:9,
 hook:'One terraform apply builds almost everything. Each part gets only the permissions it needs.',
 learn:[['What Terraform creates',0],['What it doesn’t',1],['Least privilege',2],['Redshift’s own role',3]],
 q:['Can the Lambda write to the curated bucket?','No. Its policy only allows reading and deleting incoming/*, writing validated/* and quarantine/*, and writing logs. Anything else is denied.'],
 steps:[
 {ph:'build',t:'What Terraform builds',p:'Three private, encrypted buckets (raw, curated, scripts); the Lambda and its S3 trigger; the Glue job and its script upload; IAM roles; and, unless <code>create_redshift = false</code>, a private Redshift Serverless namespace and workgroup.',e:'The whole factory, described in one file and built with one command.',hi:'inc val qua cur lam glue rs',f:'tf',hl:[13,62]},
 {ph:'build',t:'What it leaves to you',p:'Airflow itself is <b>not</b> created. Terraform only makes an <code>airflow</code> IAM policy, which you attach to your MWAA (or self-hosted) role. You also run <code>sql/redshift_schema.sql</code> once by hand.',e:'Bring your own Airflow; Terraform gives it the right keys.',hi:'air',f:'tf',hl:[218,226]},
 {ph:'iam',t:'Least privilege',p:'The Lambda’s policy allows <code>GetObject</code> and <code>DeleteObject</code> on <code>incoming/*</code>, <code>PutObject</code> on <code>validated/*</code> and <code>quarantine/*</code>, and CloudWatch logs. Nothing else.',e:'Each worker gets keys to the rooms it works in, and no others.',hi:'lam',f:'lpol'},
 {ph:'iam',t:'Redshift reads S3 by role',p:'Redshift assumes the <code>redshift-s3-read</code> role, which can only read the curated bucket. Airflow passes its ARN to COPY as <code>IAM_ROLE</code>, so no passwords or keys sit in SQL.',e:'Redshift borrows a badge that only opens the curated bucket.',hi:'cur rs',fl:['cur>rs:data:IAM_ROLE'],f:'tf',hl:[174,191]}
 ],
 lab:{t:'Allowed or denied?',hint:'Read iam/lambda_policy.json: only the listed actions on the listed prefixes are allowed.',items:[
  {q:'Lambda deletes <code>incoming/orders.csv</code>',o:['Allowed','Denied'],a:0,why:'DeleteObject on incoming/*.'},
  {q:'Lambda writes <code>quarantine/2026-11-18/x.csv</code>',o:['Allowed','Denied'],a:0,why:'PutObject on quarantine/*.'},
  {q:'Lambda writes to the curated bucket',o:['Allowed','Denied'],a:1,why:'Not in the policy.'},
  {q:'Lambda deletes a file in <code>validated/</code>',o:['Allowed','Denied'],a:1,why:'DeleteObject is only granted on incoming/*.'}]}
},
{id:'reruns',m:'m5',t:'Failures and safe re-runs',lvl:'Intermediate',min:8,
 hook:'Things fail. The design makes most failures boring: retry or re-run the day and you get the same answer.',
 learn:[['Automatic retries',0],['Idempotent re-runs',1],['Bad files',2],['One trigger path',3]],
 q:['Why doesn’t the Lambda start Glue itself?','If the Lambda started Glue for every file and Airflow also ran daily, some files could be processed twice. With one trigger path (Airflow only), each day is processed once.'],
 steps:[
 {ph:'retry',t:'Retries',p:'Every task retries twice, 5 minutes apart. A Glue hiccup or a busy Redshift often fixes itself on the second try.',e:'Try again before calling for help.',hi:'air glue rs',fl:['air>glue:ctl:retry ×2']},
 {ph:'idempotent',t:'Re-run any day',p:'Glue overwrites <code>load_date=&lt;ds&gt;/</code>, and Redshift deletes then inserts the same keys in one transaction. Clearing and re-running a day gives the same tables, never doubles.',e:'Pressing the button twice does the same as pressing it once. That property is called idempotent.',hi:'glue cur rs',fl:['glue>cur:data:overwrite','cur>rs:data:upsert']},
 {ph:'quarantine',t:'Bad files need a human',p:'A quarantined file stays there with its <code>reject_reason</code>. Nothing retries it. Someone fixes the file and uploads it to <code>incoming/</code> again; it lands in <b>that</b> day’s validated folder.',e:'Rejected parcels wait on a shelf until someone repacks and resends them.',hi:'qua inc',fl:['qua>inc:bad:fix & re-upload']},
 {ph:'design',t:'One trigger path',p:'The Lambda only sorts files; Airflow is the only thing that starts Glue. That is why each file is processed exactly once.',e:'One boss starts the heavy work, so nobody does it twice.',hi:'lam air glue',fl:['air>glue:ctl:only starter'],f:'dag',hl:[1,9]}
 ],
 lab:{t:'What should happen?',hint:'Think retries, overwrite + upsert, and quarantine.',items:[
  {q:'Glue fails once on a network blip',o:['Run is red immediately','Airflow retries it'],a:1,why:'retries=2, retry_delay=5 min.'},
  {q:'An engineer re-runs 18 Nov after fixing a bug',o:['Facts doubled for 18 Nov','Same keys replaced'],a:1,why:'Overwrite in S3, delete + insert in Redshift.'},
  {q:'A file was quarantined for a missing column',o:['Retried automatically','Waits for a person to fix and re-upload'],a:1,why:'Nothing reads quarantine/.'}]}
},
{id:'testing',m:'m5',t:'Tests and deploying',lvl:'Intermediate',min:7,
 hook:'The project ships with 11 tests and a 4-step deploy. You can test most of it on a laptop with no AWS account.',
 learn:[['What the tests cover',0],['How they avoid real AWS',1],['The deploy steps',2]],
 q:['How can you test the Lambda without AWS?','The tests use moto, a library that fakes S3 in memory. The Lambda talks to the fake bucket exactly as it would to the real one.'],
 steps:[
 {ph:'tests',t:'11 passing tests',p:'Lambda routing (5), Glue transform (4), SQL checks (2). A DAG import test is skipped unless Airflow is installed.',e:'Each important behaviour has a test that proves it.',hi:'lam glue dq',f:'tests',hl:[8,18]},
 {ph:'tests',t:'No cloud needed',p:'<b>moto</b> fakes S3 for the Lambda tests. The Glue <code>transform()</code> function is pure PySpark, so it runs on a local Spark (needs Java). The SQL tests read the files as text, e.g. checking that load_redshift.sql contains no TRUNCATE.',e:'Practise on a fake cloud before touching the real one.',hi:'lam glue'},
 {ph:'deploy',t:'Deploy in four steps',p:'1. <code>terraform apply</code> and note the outputs. 2. Run <code>sql/redshift_schema.sql</code> in Redshift. 3. Put <code>dags/</code>, <code>sql/</code> and <code>quality/</code> side by side in Airflow’s DAGs folder, set the connections and env vars. 4. Upload <code>orders_sample.csv</code> to incoming/.',e:'Build the cloud, create the tables, set up Airflow, drop in a file.',hi:ALL,f:'env'}
 ],
 lab:{t:'Order the deploy',hint:'You need the infrastructure before the tables, and the tables before data.',items:[
  {q:'First',o:['Upload a sample file','terraform apply','Run redshift_schema.sql','Set up Airflow'],a:1,why:'Creates buckets, Lambda, Glue and Redshift.'},
  {q:'Second',o:['Upload a sample file','terraform apply','Run redshift_schema.sql','Set up Airflow'],a:2,why:'Tables must exist before the load.'},
  {q:'Third',o:['Upload a sample file','terraform apply','Run redshift_schema.sql','Set up Airflow'],a:3,why:'Needs terraform output values in its env vars.'},
  {q:'Last',o:['Upload a sample file','terraform apply','Run redshift_schema.sql','Set up Airflow'],a:0,why:'Then watch it flow.'}]}
},
{id:'capstone',m:'m5',t:'Capstone: follow order O1002',lvl:'Intermediate',min:10,
 hook:'Put it all together by following one order, O1002, which appears twice in the sample file, through every hop.',
 learn:[['Lambda sees a file, not rows',0],['Glue keeps the newest line',2],['Redshift upserts it',3],['Checks confirm it',4]],
 q:['How many rows for O1002 end up in fact_order_lines?','One: (O1002, P100), quantity 3, status shipped, line_total 59.97.'],
 steps:[
 {ph:'hop 1',t:'Uploaded in a file',p:'<code>orders_sample.csv</code> contains two lines for <code>O1002 / P100</code>: placed at 10:02:30 with quantity 1, and shipped at 11:45:00 with quantity 3.',e:'Same order, same product, two versions.',hi:'user inc',fl:['user>inc:file:orders_sample.csv'],f:'csv',hl:[4,5]},
 {ph:'hop 2',t:'The Lambda passes the file',p:'The header has all 8 columns, so the whole file moves to <code>validated/2026-11-18/</code>. The Lambda never looked at O1002’s rows.',e:'The gatekeeper checks the envelope, not the letter.',hi:'lam val',fl:['inc>lam:ctl:event','lam>val:file:validated'],f:'log',hl:[1,1]},
 {ph:'hop 3',t:'Glue keeps the newer version',p:'Both rows pass the filters, but the window dedupe keeps only the 11:45 row. <code>line_total = 3 × 19.99 = 59.97</code>; status becomes <code>shipped</code>.',e:'The newest version wins.',hi:'val glue cur',fl:['val>glue:file:read','glue>cur:data:1 row for O1002'],f:'out',hl:[4,4]},
 {ph:'hop 4',t:'Redshift upserts it',p:'COPY loads it into staging. <code>C002</code> is new, so it’s added to dim_customer. Any older fact row for <code>(O1002, P100)</code> is deleted, and this one is inserted with <code>order_date = 2026-11-18</code>.',e:'One clean row in the fact table.',hi:'cur rs',fl:['cur>rs:data:COPY + upsert'],f:'load',hl:[43,55]},
 {ph:'hop 5',t:'Checks pass',p:'No null keys, no duplicates, quantity 3 > 0, <code>59.97</code> matches <code>3 × 19.99</code>, not in the future, and C002 and P100 both exist in the dimensions. All eight counts are 0.',e:'The day turns green.',hi:'dq rs',fl:['dq>rs:ok:all 0']}
 ],
 lab:{t:'Trace O1002',hint:'Glue keeps one row per (order_id, product_id): the one with the latest order_ts.',items:[
  {q:'Where is the file right after the Lambda runs?',o:['incoming/','validated/2026-11-18/','quarantine/'],a:1,why:'Header OK.'},
  {q:'Which O1002 quantity reaches curated?',o:['1','3','Both'],a:1,why:'The 11:45 row is newer.'},
  {q:'Its line_total?',o:['19.99','59.97','79.96'],a:1,why:'3 × 19.99.'},
  {q:'Its order_status in Redshift?',o:['placed','shipped','SHIPPED'],a:1,why:'Lower-cased by Glue.'}]}
}
];

const GLOSS=[
 ['S3','Amazon’s file storage. Files are objects; containers are buckets.','Three buckets: raw, curated and scripts.'],
 ['Bucket','A top-level container in S3 with a globally unique name.','Named <project>-<env>-raw-<account id>, etc.'],
 ['Prefix','The leading part of an S3 key, shown as a folder, e.g. incoming/.','incoming/, validated/, quarantine/.'],
 ['Event','A message S3 sends when something happens, e.g. ObjectCreated.','Triggers the Lambda for incoming/*.csv.'],
 ['Lambda','Code that runs on demand when an event arrives, without managing servers.','validate_and_trigger.py routes files.'],
 ['Quarantine','A holding area for rejected files.','Files land in quarantine/<day>/ with a reject_reason.'],
 ['Airflow','An open-source scheduler that runs task graphs.','Runs ecommerce_pipeline @daily (MWAA or self-hosted).'],
 ['DAG','Directed acyclic graph: tasks plus “runs after” arrows, with no loops.','wait → transform → load → quality.'],
 ['Sensor','An Airflow task that waits for a condition.','S3KeySensor waits for validated/{{ ds }}/*.csv.'],
 ['ds','Airflow’s logical date for a run, as YYYY-MM-DD.','Selects which day’s folder to process.'],
 ['catchup','Whether Airflow automatically runs missed past intervals.','False here: only the latest day runs.'],
 ['Glue','AWS’s managed Spark service for ETL jobs.','transform_orders, Glue 4.0, 2 × G.1X workers.'],
 ['Spark','An engine that processes data in parallel across machines.','PySpark is its Python API.'],
 ['try_cast','Converts a value, giving NULL instead of an error when it can’t.','Used for order_ts, quantity and unit_price.'],
 ['Window function','Computes over groups of rows without collapsing them, e.g. ROW_NUMBER.','Keeps the latest row per (order_id, product_id).'],
 ['Parquet','A compressed, column-oriented file format.','Glue writes it; Redshift COPYs it.'],
 ['Partition','A sub-folder per value of a column, e.g. load_date=2026-11-18/.','One per processed day in curated.'],
 ['Redshift','AWS’s SQL data warehouse for analytics.','Redshift Serverless, private, base capacity 8.'],
 ['Staging table','A temporary landing table before data is merged.','staging.orders_stg, emptied every load.'],
 ['Star schema','A fact table in the middle, dimension tables around it.','fact_order_lines + dim_customer + dim_product.'],
 ['Fact table','Rows for measurable events.','One row per product per order.'],
 ['Dimension','A table describing things you group or filter by.','Customers and products with first_seen_ts.'],
 ['Grain','What one row in a fact table represents.','(order_id, product_id).'],
 ['COPY','Redshift’s bulk-load command from S3.','FORMAT AS PARQUET with an IAM_ROLE.'],
 ['Upsert','Update if the key exists, insert if not.','Delete + insert on (order_id, product_id).'],
 ['Transaction','A group of statements that all succeed or all fail.','The whole load SQL; DELETE used instead of TRUNCATE.'],
 ['Idempotent','Doing it twice has the same effect as once.','Re-running a day gives the same tables.'],
 ['DISTKEY','How Redshift spreads rows across nodes.','customer_id on the fact table.'],
 ['SORTKEY','The order Redshift stores rows in, to skip blocks.','order_date on the fact table.'],
 ['Data quality check','A query that should return 0 if data is good.','Eight checks in quality/checks.sql.'],
 ['Terraform','A tool that builds cloud infrastructure from code.','terraform/main.tf creates almost everything.'],
 ['IAM','AWS Identity and Access Management: who may do what.','Least-privilege policies in iam/*.json.'],
 ['MWAA','Amazon Managed Workflows for Apache Airflow.','One way to run the DAG; not created by Terraform.'],
 ['moto','A Python library that fakes AWS services for tests.','Used for the Lambda tests.']
];
