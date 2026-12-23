"""Shared parsing, validation and classification. No raw files are mutated."""
import csv
import json
from functools import reduce
from pyspark.sql import functions as F, types as T, Window

SCHEMAS = {
    "sales": "transaction_id transaction_ts store_id customer_id product_id quantity unit_price discount_pct payment_method channel gross_amount net_amount",
    "customers": "customer_id customer_name city segment signup_date email",
    "products": "product_id product_name category unit_cost list_price supplier_id",
    "product_updates": "product_id product_name category unit_cost list_price supplier_id effective_from",
    "stores": "store_id store_name city region open_date",
    "suppliers": "supplier_id supplier_name supplier_city risk_tier",
    "inventory": "movement_id movement_ts store_id product_id movement_type quantity_delta reference_id",
    "customer_activity": "event_id event_ts customer_id event_type device_type device_os context_campaign context_source",
}
SCHEMAS = {k: v.split() for k, v in SCHEMAS.items()}
FILES = dict(sales="sales*.csv", customers="customers.csv", products="products.csv",
             product_updates="products_update_20261016.csv", stores="stores.csv",
             suppliers="suppliers.csv", inventory="inventory_movements.csv",
             customer_activity="customer_activity.jsonl")
# These are logical contracts, not inferred Spark types.
TYPES = dict(transaction_ts="timestamp", event_ts="timestamp", movement_ts="date",
             signup_date="date", open_date="date", effective_from="date",
             quantity="int", quantity_delta="int", unit_cost="decimal(18,2)",
             list_price="decimal(18,2)", unit_price="decimal(18,2)",
             discount_pct="decimal(12,6)", gross_amount="decimal(24,2)",
             net_amount="decimal(24,2)")
META = ["batch_id", "source_file", "ingestion_timestamp", "source_row"]
def parse_file(item, dataset):
    """One physical line per record as in supplied files; reject malformed rows.
    Spark parallelizes by source file; multiline quoted CSV is not supported."""
    path, content = item
    cols = SCHEMAS[dataset]
    lines = content.splitlines()
    if dataset != "customer_activity":
        if not lines:
            raise ValueError("CSV missing header: " + path)
        try:
            header = next(csv.reader([lines[0]], strict=True))
        except csv.Error:
            header = []
        if header != cols and len(lines) == 1:
            raise ValueError("Invalid header with no records: " + path)
        data = enumerate(lines[1:], 2)
    else:
        header = cols
        data = enumerate(lines, 1)
    for num, raw in data:
        reasons, values = [], {}
        if dataset == "customer_activity":
            try:
                def no_duplicate_keys(pairs):
                    out = {}
                    for k,v in pairs:
                        if k in out:
                            raise ValueError("duplicate JSON key")
                        out[k] = v
                    return out
                x = json.loads(raw, object_pairs_hook=no_duplicate_keys)
                if not isinstance(x, dict):
                    raise ValueError("not an object")
                expected = {"event_id","event_ts","customer_id","event_type","device","context"}
                if set(x) != expected:
                    reasons.append("JSON_SCHEMA_DRIFT")
                values.update({k:x.get(k) for k in ("event_id","event_ts","customer_id","event_type")})
                for k, subkeys in (("device", ("type","os")), ("context", ("campaign","source"))):
                    obj = x.get(k)
                    if not isinstance(obj, dict):
                        reasons.append("INVALID_JSON_STRUCTURE")
                        obj = {}
                    if set(obj) != set(subkeys):
                        reasons.append("JSON_SCHEMA_DRIFT")
                    values.update({k+"_"+sub:obj.get(sub) for sub in subkeys})
                if any(v is not None and not isinstance(v,str) for v in values.values()):
                    reasons.append("INVALID_JSON_TYPE")
            except (ValueError, TypeError):
                reasons.append("INVALID_JSON")
        else:
            if header != cols:
                reasons.append("CSV_SCHEMA_DRIFT")
            try:
                row = next(csv.reader([raw], strict=True))
                if len(row) != len(header):
                    reasons.append("CSV_COLUMN_COUNT")
                else:
                    values = dict(zip(header,row))
            except (csv.Error, StopIteration):
                reasons.append("INVALID_CSV")
        yield tuple(values.get(c) if isinstance(values.get(c),str) else None for c in cols) + (
            path, num, raw, json.dumps(header), sorted(set(reasons)))

def read_bronze(spark, path, dataset, batch_id, ingestion_timestamp):
    fields = [T.StructField(c,T.StringType()) for c in SCHEMAS[dataset]]
    fields += [T.StructField("source_file",T.StringType()), T.StructField("source_row",T.LongType()),
               T.StructField("original_payload",T.StringType()),T.StructField("source_header",T.StringType()),
               T.StructField("reasons",T.ArrayType(T.StringType()))]
    # wholeTextFiles preserves exact per-file row ordinals, including duplicate rows.
    rows = spark.sparkContext.wholeTextFiles(path).flatMap(lambda item:parse_file(item,dataset))
    frame = spark.createDataFrame(rows,T.StructType(fields))
    return frame.withColumn("batch_id",F.lit(batch_id)).withColumn(
        "ingestion_timestamp",F.lit(ingestion_timestamp).cast("timestamp"))

def reason(df, condition, code):
    return df.withColumn("reasons", F.when(F.coalesce(condition,F.lit(False)),
        F.array_union("reasons", F.array(F.lit(code)))).otherwise(F.col("reasons")))

def validate(frame, dataset, references=None):
    refs = references or {}
    cols = SCHEMAS[dataset]
    df = frame
    for c in cols:
        df = df.withColumn(c,F.when(F.length(F.trim(F.col(c))) > 0,F.trim(F.col(c))))
    mandatory = {cols[0]}
    if dataset == "sales":
        mandatory = set(cols)-{"customer_id"}
    elif dataset == "inventory":
        mandatory |= {"movement_ts","store_id","product_id","movement_type","quantity_delta"}
    elif dataset in ("products","product_updates"):
        mandatory |= {"supplier_id"}
    if dataset == "product_updates":
        mandatory.add("effective_from")
    if dataset == "customer_activity":
        mandatory |= {"event_ts","customer_id","event_type"}
    for c in sorted(mandatory):
        df = reason(df,F.col(c).isNull(),"MISSING_"+c.upper())
    for c in cols:
        if c not in TYPES: continue
        typ = TYPES[c]
        old = F.col(c)
        cast = F.expr(f"try_cast(`{c}` as {typ})")
        valid_format = (old.rlike(r"^\d{4}-\d{2}-\d{2}$") if typ=="date" else
                        old.rlike(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$") if typ=="timestamp" else
                        old.rlike(r"^[+-]?\d+$") if typ=="int" else
                        old.rlike(r"^[+-]?\d+(\.\d{1,"+("6" if c=="discount_pct" else "2")+r"})?$"))
        df = reason(df,old.isNotNull() & (~valid_format | cast.isNull()),"INVALID_"+c.upper())
        df = df.withColumn(c,F.when(valid_format,cast))
    if dataset=="sales":
        rules = [
          (F.col("quantity")<=0,"NONPOSITIVE_QUANTITY"),
          (F.col("unit_price")<0,"NEGATIVE_UNIT_PRICE"),
          (~F.col("discount_pct").between(0,1),"DISCOUNT_OUT_OF_RANGE"),
          (~F.col("payment_method").isin("UPI","Card","Cash","NetBanking"),"INVALID_PAYMENT_METHOD"),
          (~F.col("channel").isin("Store","Web","Mobile"),"INVALID_CHANNEL"),
          (F.abs(F.col("gross_amount")-F.col("quantity")*F.col("unit_price"))>F.lit("0.01").cast("decimal(3,2)"),"GROSS_MISMATCH"),
          (F.abs(F.col("net_amount")-F.col("quantity")*F.col("unit_price")*(1-F.col("discount_pct")))>F.lit("0.01").cast("decimal(3,2)"),"NET_MISMATCH"),
        ]
        for condition,code in rules:
            df = reason(df,condition,code)
    if dataset=="product_updates":
        df = reason(df,F.col("effective_from")!=F.lit("2026-10-16").cast("date"),"INVALID_EFFECTIVE_FROM")
    # Inventory quantity_delta is signed; do NOT impose sales' positive rule.
    for key, ref in refs.items():
        lookup = ref.select(F.col(key).alias("_ref_key")).distinct()
        df = df.join(lookup, df[key]==lookup["_ref_key"],"left")
        df = reason(df,F.col(key).isNotNull() & F.col("_ref_key").isNull(),"UNKNOWN_"+key.upper()).drop("_ref_key")
    return df

def classify(df, dataset):
    """Validation wins; then duplicate detection among valid rows only.
    Ambiguous valid versions are all rejected; identical valid records keep one."""
    key = SCHEMAS[dataset][0]
    good = df.filter(F.size("reasons")==0)
    bad = df.filter(F.size("reasons")>0).withColumn("classification",F.lit("rejected"))
    # Compare normalized typed values, not metadata (or CSV formatting).
    good = good.withColumn("_fingerprint",F.sha2(F.to_json(F.struct(*SCHEMAS[dataset]),options={"ignoreNullFields":"false"}),256))
    w = Window.partitionBy(key)
    order = w.orderBy("source_file","source_row")
    good = good.withColumn("_min",F.min("_fingerprint").over(w)).withColumn("_max",F.max("_fingerprint").over(w)).withColumn("_rn",F.row_number().over(order))
    conflict = F.col("_min")!=F.col("_max")
    good = reason(good,conflict,"CONFLICTING_BUSINESS_KEY")
    good = reason(good,~conflict & (F.col("_rn")>1),"DUPLICATE_BUSINESS_KEY")
    good = good.withColumn("classification",F.when(conflict,"rejected").when(F.col("_rn")>1,"duplicate").otherwise("accepted")).drop("_fingerprint","_min","_max","_rn")
    return bad.unionByName(good)

def silver(df,dataset):
    return df.filter(F.col("classification")=="accepted").select(*SCHEMAS[dataset],*META)

def quarantine(df):
    return df.filter(F.col("classification")!="accepted").withColumn(
        "rejection_reason",F.concat_ws("|","reasons")).withColumn("rejected_timestamp",F.current_timestamp()).select(
        *META,"classification","rejection_reason","rejected_timestamp","original_payload","source_header")
