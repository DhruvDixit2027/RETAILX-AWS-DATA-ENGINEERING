from pyspark.sql import functions as F

def reconcile(df, dataset):
    counts = df.groupBy("classification").count().collect()
    c = {row.classification:row["count"] for row in counts}
    return dict(dataset=dataset, source_records=sum(c.values()), accepted_records=c.get("accepted",0),
                rejected_records=c.get("rejected",0), duplicate_records=c.get("duplicate",0))

def check(report, source_count, silver_count, quarantine_count):
    assert report["source_records"] == source_count
    assert source_count == report["accepted_records"] + report["rejected_records"] + report["duplicate_records"]
    assert report["accepted_records"] == silver_count
    assert report["rejected_records"] + report["duplicate_records"] == quarantine_count
