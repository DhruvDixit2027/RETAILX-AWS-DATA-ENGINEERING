"""Full-snapshot batch runner. Publish only a completed manifest; never overwrite earlier data."""
import argparse, datetime, hashlib, json, logging, uuid
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from common_validation import FILES, read_bronze, validate, classify, silver, quarantine
from reconciliation import reconcile, check

ORDER = ["suppliers","stores","customers","products","product_updates","sales","inventory","customer_activity"]
def run(spark, bronze, output, batch_id, flat=False):
    # Get immutable input content fingerprints before writing; avoid mixing snapshots.
    inputs = {d: bronze.rstrip("/") + ("/" if flat else "/"+d+"/") + FILES[d] for d in ORDER}
    hashes = []
    for d,p in inputs.items():
        hashes.extend((d, path, digest) for path,digest in spark.sparkContext.wholeTextFiles(p).map(
            lambda x:(x[0],hashlib.sha256(x[1].encode("utf-8")).hexdigest())).collect())
    identity = hashlib.sha256(json.dumps([batch_id, sorted(hashes)]).encode()).hexdigest()
    base = output.rstrip("/")
    manifest_path = f"{base}/commits/{identity}.json"
    jvm = spark._jvm
    def fs_path(uri):
        p=jvm.org.apache.hadoop.fs.Path(uri)
        return p.getFileSystem(spark._jsc.hadoopConfiguration()),p
    fs, mp = fs_path(manifest_path)
    if fs.exists(mp):
        logging.info(json.dumps({"event":"already_committed","manifest":manifest_path}))
        return manifest_path
    attempt = f"{identity}/{uuid.uuid4().hex}"
    timestamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    reports, paths, accepted = [], {}, {}
    for d in ORDER:
        refs = {}
        if d in ("products","product_updates"): refs["supplier_id"]=accepted["suppliers"]
        if d=="product_updates": refs["product_id"]=accepted["products"]
        if d in ("sales","inventory"):
            refs.update(store_id=accepted["stores"],product_id=accepted["products"])
        if d in ("sales","customer_activity"): refs["customer_id"]=accepted["customers"]
        raw = read_bronze(spark,inputs[d],d,batch_id,timestamp).persist()
        source_count=raw.count()
        result=classify(validate(raw,d,refs),d).persist()
        report=reconcile(result,d)
        sp=f"{base}/silver/{d}/snapshot/{attempt}"
        qp=f"{base}/quarantine/{d}/snapshot/{attempt}"
        silver(result,d).write.mode("errorifexists").parquet(sp)
        quarantine(result).write.mode("errorifexists").parquet(qp)
        accepted[d]=spark.read.parquet(sp)
        check(report,source_count,accepted[d].count(),spark.read.parquet(qp).count())
        reports.append(report); paths[d]={"silver":sp,"quarantine":qp}
        logging.info(json.dumps({"event":"dataset_complete","batch_id":batch_id,**report}))
        result.unpersist(); raw.unpersist()
    # Refuse publication if immutable Bronze was changed during processing.
    after=[]
    for d,p in inputs.items():
        after.extend((d,path,digest) for path,digest in spark.sparkContext.wholeTextFiles(p).map(
            lambda x:(x[0],hashlib.sha256(x[1].encode("utf-8")).hexdigest())).collect())
    if sorted(after)!=sorted(hashes):
        raise RuntimeError("Bronze changed during run; attempt remains unpublished")
    report_path=f"{base}/reports/{attempt}/reconciliation"
    spark.createDataFrame(reports).select("dataset","source_records","accepted_records","rejected_records","duplicate_records").coalesce(1).write.mode("errorifexists").option("header",True).csv(report_path)
    payload=json.dumps(dict(batch_id=batch_id,identity=identity,attempt=attempt,inputs=hashes,
                           datasets=paths,reconciliation=reports,report_path=report_path),indent=2)
    # Member 4 must serialize runs and catalog the specific committed paths only.
    fs.mkdirs(mp.getParent())
    stream=fs.create(mp,False)
    try: stream.write(bytearray(payload.encode("utf-8")))
    finally: stream.close()
    logging.info(json.dumps({"event":"committed","manifest":manifest_path}))
    return manifest_path

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--bronze",required=True)
    parser.add_argument("--output",required=True)
    parser.add_argument("--batch-id",required=True)
    parser.add_argument("--flat",action="store_true")
    a, unknown_args = parser.parse_known_args()
    logging.basicConfig(level=logging.INFO,format="%(message)s")
    spark=SparkSession.builder.appName("RetailX Member2").config("spark.sql.session.timeZone","UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    local_module=Path(__file__).with_name("common_validation.py")
    if local_module.exists(): spark.sparkContext.addPyFile(str(local_module))
    try: print(run(spark,a.bronze,a.output,a.batch_id,a.flat))
    except Exception:
        logging.exception("Batch failed; do not publish uncommitted attempt")
        raise
    finally: spark.stop()

if __name__=="__main__": main()
