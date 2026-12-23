# Data quality report — original supply, 23 December 2026
Read original challenge and dictionary from supplied ZIP; no raw edits. Source inventory includes 38 data files (31 sales CSVs, 6 other CSVs, 1 JSONL), 384,160 data records. Full per-file size, headers, inferred types, nulls and duplicate counts: source_profile.csv. Inferred CSV dates are strings until typed in ETL; IDs remain strings.

| Dataset | Source rows | Key |
|---|---:|---|
|Sales (all 31 files)|300500|transaction_id|
|Customers|12000|customer_id|
|Products|1200|product_id|
|Product updates|180|product_id (separate update dataset)|
|Stores|30|store_id|
|Suppliers|250|supplier_id|
|Inventory|50000|movement_id|
|Customer activity|20000|event_id|
|Total|384160||

## Observed issues (overlapping raw profile counts, not reconciliation)
|Finding|Count|Example / impact|
|---|---:|---|
|Additional rows sharing an existing sales transaction ID|500|300,000 distinct IDs; double-counting revenue if repeated|
|Exact repeated sales row beyond first|493|Subset of repeated IDs; deterministic duplicate quarantine|
|Keys with differing raw payloads|7|Do not select arbitrary valid conflicting version; validate first|
|Blank customer ID|250|T00001436; preserve and map to unknown member|
|Malformed sales timestamp|150|T00000657, 31/31/2026; corrupt calendar joins|
|Nonpositive quantity|200|T00036009; positive sales units required|
|Negative unit price|200|T00064840; invalid monetary measure|
|Discount outside 0–1|200|T00061672; invalid revenue|
|Unknown product FK|200|T00103265; warehouse orphan|
|Gross arithmetic difference over 0.01|400|T00036009; mismatching gross|
|Net arithmetic difference over 0.01|600|T00036009; mismatching net|

These findings overlap; do not add counts to estimate rejected rows. All six cities confirmed: Delhi, Jaipur, Kanpur, Lucknow, Noida, Varanasi. All observed sales payment and channel values match documented domains. All other source datasets have unique first-column keys and no blank CSV cells in current input. Cross-file product references to supplier are valid; inventory store/product references valid; customer activity customer references valid. JSONL 20,000 valid JSON objects, each with event_id, event_ts, customer_id, event_type, device(type, os), context(campaign, source); no duplicate event IDs. The update file has an extra actual column effective_from with date 2026-10-16 in all 180 records. Inventory has both positive and negative movements for every observed movement category; do not enforce sign by category without confirmed business rule. No inventory movement sign corrections or customer email transformations inferred. Original dictionary does not mandate every non-sales attribute; additional assumptions are in member2_documentation.md.

## Implementation tests
Local unittest covers sales required fields, invalid dates, quantity, price, discount, domain, FK, revenue math, nullable customer, JSON and schema drift, inventory signed quantity, valid conflicts and duplicate handling, count balance and unbalance. See test_run.log. Source profile is not the final reconciliation; actual ETL output is required for counts.

## Actual local execution
PySpark 3.5.4 full run completed all 8 datasets and committed the snapshot after read-back count checks. See reconciliation_report.csv and full_run.log. 384,160 source rows = 382,715 accepted + 952 rejected + 493 duplicates. All 1,445 nonaccepted records are retained in Quarantine. Identical rerun logged already_committed, retained one manifest, 72 Silver Parquet files and 17 Quarantine Parquet files, with no new outputs (rerun.log). The six unittest cases passed, including nine sales cases in one test. The first local attempt exposed a module distribution failure; after distributing the shared module to Spark workers, full run succeeded. AWS Glue/S3 and event-driven recovery are not tested here; controlled schema-drift and malformed-JSON checks were unit tests, not cloud incident simulations.
