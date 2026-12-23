# RetailX — Member 2 ETL implementation and handoff

## Scope and rubric audit
Reviewed the original CHALLENGE.md, DATA_DICTIONARY.md, all 38 raw source files, README and starter template inside STUDENT_PACKAGE.zip. The proposed architecture is AWS-only. **Original Oracle SQL/PLSQL requirement is mandatory for relational ingestion, validation, warehouse loading and database automation; instructor approval is required before an AWS-only replacement is counted as compliant.** No Oracle code is included. The original specifies six hours, 3–4 members, 100 marks, one shared GitHub repository, five-minute demo and panel viva; hidden tests may be run.

| WP | Marks | Original criteria |
|---|---:|---|
|1|15|File inventory, size, count, columns, inferred types, null rates; eight different data quality issues with evidence and impact; grain, keys, lineage, report.|
|2|15|Oracle immutable raw tables plus batch/source/time, typed staging, date/numeric/domain/FK checks, reject reason and original payload, mutually exclusive reconciliation, database-side SQL/PLSQL.|
|3|15|Grain, star schema sales/date/customer/product/store/channel/payment as appropriate, unknown members, SCD2 from Oct 16 preserving category/price, fact vs staging revenue decimal reconciliation.|
|4|10|Ten analytics: city/month revenue; top three products per store by net revenue; month/day trend and running totals; customers above city average spend; repeat customers >5 bills; quarter/city subtotals and grand total; category by city pivot; stores with missing supplied dates; inventory on-hand/negative stock; second-highest revenue product without FETCH FIRST/ROWNUM. Tune a slow query and supply before/after execution plans.|
|5|15|Parameterized ingestion/validation with structured logging; Pandas profiling or small-data validation; meaningful PySpark JSON or large-file transformation; deterministic identity and tests for at least five rules.|
|6|15|S3 partitioned prefixes, catalog, Athena query, Lambda-triggered workflow or executable Step Functions, CloudWatch, success and controlled failure/recovery, IAM rationale, cost controls and cleanup.|
|7|10|Schema variation/duplicate batch incident: detect/log, preserve committed data, safe retry/quarantine and reconciliation.|
|8|5|README (architecture/grain/setup/assumptions/run steps), ordered scripts, execution evidence, contribution and trade-off viva.|

Raw immutability, no secrets in Git, no silent data loss, rerunnability, and documenting AWS account ownership, IAM, least privilege, billing alerts and cleanup are original rules. Redshift and Bedrock optional. The current proposed workflow replaces Oracle only with approval. Do not represent Athena as satisfying an Oracle mandate by itself.

## Execution plan
1. Inspect ZIP and dictionary, profile each input and agree on proposed rules.
2. Agree with Member 4 on immutable Bronze input prefixes and input manifest ownership.
3. Load suppliers/stores/customers, then products and product updates, then sales/inventory/activity. Validate referenced keys against *accepted* master records.
4. Parse, type, validate, classify, deduplicate. Each source row retains source filename/path, physical row number and batch metadata. Flatten device/context fields into a single event row.
5. Write isolated Parquet outputs and verify counts by reading them back. Only publish manifest after every dataset is complete and input fingerprints still match.
6. Member 3 reads only Silver paths from the manifest; Member 4 catalogs those paths (not their parent prefixes), deploys Glue and orchestrates the next full snapshot; Member 1 verifies profiling, business policies, reconciliation and integration.
7. Run tests, rerun the same input and exercise controlled incidents. AWS execution and official approval are external checkpoints.

## Inputs and Silver schema contract (proposed; confirm with teammates)
Columns preserve source names except flattened JSON. Default type is string; date, timestamp, int, and decimal as indicated. Every Silver dataset has batch_id:string, source_file:string, ingestion_timestamp:timestamp, source_row:long.

| Dataset | Grain/key | Other columns |
|---|---|---|
|suppliers|supplier_id|supplier_name, supplier_city, risk_tier|
|stores|store_id|store_name, city, region, open_date:date|
|customers|customer_id|customer_name, city, segment, signup_date:date, email|
|products|product_id|product_name, category, unit_cost:decimal(18,2), list_price:decimal(18,2), supplier_id|
|product_updates|product_id (one update file)|same as products + effective_from:date|
|sales|transaction_id|transaction_ts:timestamp, store_id, customer_id nullable, product_id, quantity:int, unit_price:decimal(18,2), discount_pct:decimal(12,6), payment_method, channel, gross_amount:decimal(24,2), net_amount:decimal(24,2)|
|inventory|movement_id|movement_ts:date (source contains date only), store_id, product_id, movement_type, quantity_delta:int, reference_id|
|customer_activity|event_id|event_ts:timestamp, customer_id, event_type, device_type, device_os, context_campaign, context_source|

Customer ID blank is retained as null on sales; Member 3 must map it to an explicit unknown dimension member. Nonblank invalid FK is rejected under proposed policy. No invented customer ID. Keep separate baseline products and updates; do not overwrite values or construct SCD2 in Silver. Update effective_from is a real source column, all supplied values are 2026-10-16. Member 3 should join facts by natural product ID and transaction date to effective-dated dimension versions. Inventory quantity_delta is signed; negative stock is a Gold analytical exception, not a reason to drop a movement. Do not infer payment/channel beyond dictionary, or hard-code observed customer segment/risk/event/movement categories as mandatory domains. Sales timestamps are local wall-clock strings; UTC session makes parsing deterministic without performing timezone conversion. Member 3 should agree calendar interpretation.

## Validation policy
Original sales domains define non-empty transaction ID, valid timestamp, existing store/product, optional customer, positive integer quantity, nonnegative unit price, discount 0–1, listed payment/channel, derived gross/net. Check gross and net using decimal arithmetic with proposed 0.01 currency tolerance; retain source amounts when within tolerance (do not rewrite). Other datasets have no exhaustive nullability/domain rules in the dictionary. Require natural keys; require essential relationship keys and dates for movement/event/update records, supplier key for product. Validate nonblank documented numeric and date fields, reject unknown nonblank foreign keys, preserve other blanks as null. Ask Member 1 to approve these proposed policies (especially 0.01 tolerance, master nullability, unknown nonblank customer and conflicts). No inferred email-format, price-range, event-type or inventory-type allowlists. Preserve text 'None' from JSON campaign as actual string; do not silently interpret it as null.

Strict schema checks compare expected CSV header exactly, including order; drift quarantines all data rows in an affected file with original header and payload. If a bad header has no rows, fail the batch rather than silently treating it as valid. JSON validates object, keys, nested objects/types and duplicate JSON keys. Source parsing assumes one physical line per source record as verified in supplied files; multiline CSV is not supported. File-level parser distributes files, not records within an individual file, so use partitioned files for larger scale. Dates use actual ISO formats; no guessing date formats.

## Reconciliation and safe reruns
Classification order: invalid row → rejected (possibly many reasons); among remaining valid rows, if one business key has multiple distinct normalized payloads, reject all those valid candidates as conflicting; for identical normalized payloads accept one deterministic winner by source file and physical row number, classify others duplicate. Invalid rows sharing a key with a valid row stay rejected, not counted twice.
**Source = Accepted + Rejected + Duplicate**; quarantine contains both rejected and duplicate classifications. Check against raw count and actual Parquet output counts. Quarantine also retains original_payload, source_header, classification, rejection_reason, rejected_timestamp. Multiple reason codes are pipe-delimited.
Each run reads the complete immutable Bronze snapshot, hashes input paths/content plus supplied batch ID, writes attempt-specific paths and emits a JSON commit manifest last. Same batch ID + content returns existing manifest without producing new outputs. Changed content or new batch ID creates a new snapshot, not an append. Failed attempt does not overwrite earlier committed paths; no manifest means no data should be cataloged. This is not an incremental merge engine; for each new daily run Member 4 must supply full intended history and a stable batch ID. Serialize runs (e.g. Step Functions concurrency control), prevent Bronze changes mid-run, and catalog only one committed snapshot at a time. Do not crawl parent prefixes across historical snapshots. S3 multi-object writes are not atomic; the commit protocol plus single-writer/catalog controls are necessary. Archive old attempts with a separate approved lifecycle policy. No Glue bookmarks required. In production, IAM must prevent mutating committed paths. Commit manifest emission relies on Hadoop filesystem create semantics and must be tested in Glue/S3. Fingerprinting reads each file in full; appropriate for supplied small files, not a scalable object-manifest substitute.

## Installation and local execution
Python 3.12, Java (17 recommended for Spark 3.5; local run used Java 21), PySpark 3.5.4, Pandas 2.2.3. On Linux/macOS:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
unzip /path/to/STUDENT_PACKAGE.zip -d ./input
export SPARK_LOCAL_IP=127.0.0.1
export PYTHONPATH="$PWD/pyspark"
python pyspark/profile_source.py input/STUDENT_PACKAGE/data/raw reports/source_profile.csv
python -m unittest discover -s tests -v
spark-submit --master 'local[4]' --conf spark.sql.shuffle.partitions=8 \
  --py-files pyspark/common_validation.py,pyspark/reconciliation.py \
  pyspark/run_etl.py --bronze "$(pwd)/input/STUDENT_PACKAGE/data/raw" \
  --output "$(pwd)/output" --batch-id supplied-202610 --flat
```

Repeat exact last command to test skip behavior. On PowerShell set `$env:PYTHONPATH="$PWD/pyspark"`, `$env:SPARK_LOCAL_IP="127.0.0.1"`; use Windows absolute paths and PowerShell line continuations or one line.
Output: output/commits/<identity>.json; each manifest includes exact curated/report locations and counts. Open Parquet with Spark, not a text editor. Example illustrative row only: source_records=5, accepted_records=2, rejected_records=2, duplicate_records=1; actual counts are in reconciliation_report.csv once generated.
 
## Member 4 coordination — provisional paths (not deployed)
Use immutable, byte-equivalent raw file copy under configurable `s3://<bucket>/bronze/<dataset>/` (folder names in contract above). These are expected to contain files matching FILES in common_validation.py. For a flat packaged layout supply --flat. No hardcoded AWS credentials. Glue runner arguments: --bronze s3://<bucket>/bronze, --output s3://<bucket>/curated, --batch-id <stable-logical-id>. Use --extra-py-files pointing to a ZIP containing common_validation.py and reconciliation.py at its root; include driver script separately. Glue may add job-specific arguments; use the documented Glue job wrapper or pass only recognized CLI arguments. The included local runner uses standard Spark; cloud connector permissions, Spark version and Glue API integration must be tested by Member 4. Metadata ingestion_timestamp is run start time in this prototype (Bronze file copy time is not supplied); Member 4 should agree how actual Bronze ingestion time/batch metadata is carried in a manifest. Never mutate Raw or expose customer emails or reject payloads to public users. 
Trigger only controlled workflow after required files arrive. On failure, retain logs and old commit, investigate quarantine, issue corrected immutable source version, rerun. Check at least one successful Glue run, exact rerun, schema drift and controlled failure recovery, verify Athena accesses only committed Silver/Gold locations. Use IAM scoped read/write, CloudWatch, billing plan and cleanup.

## Member 1 and Member 3 coordination
Send source_profile.csv and data_quality_report.md to Member 1; ask approval for proposed non-dictionary policies. Send this column contract and the committed manifest to Member 3. Member 3 owns warehouse and SCD2, explicit unknown dimension members, Gold fact revenue reconciliation, inventory analytics and ten analytics SQL queries. Member 4 owns cloud infra and catalog. This work is packaged locally because no shared repository URL/access or agreed S3 configuration was provided. Do not claim that code was pushed or Glue/Athena tested.

## Verified local results
All 384,160 source rows processed. Reconciliation: 382,715 accepted; 952 rejected; 493 duplicates. Read-back checked all 8 Silver and Quarantine dataset pairs. Six unittest cases passed, including eight negative sales validations and one valid nullable customer case. Same-input same-batch rerun logged already_committed with unchanged Parquet file counts and one commit manifest. Initial local attempt failed due to missing worker module; resolved with addPyFile and PYTHONPATH. Full local run and rerun passed. Actual local evidence in reports/*.log and reports/reconciliation_report.csv. The archive intentionally excludes private raw and derived row-level files, but the commands reproduce them locally. S3/Glue deployment and controlled cloud failure/recovery remain unverified.
