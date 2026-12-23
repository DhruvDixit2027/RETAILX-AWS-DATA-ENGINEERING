import unittest,tempfile
from pathlib import Path
from pyspark.sql import SparkSession
from common_validation import read_bronze,validate,classify
class DedupTest(unittest.TestCase):
    def test_duplicates_and_conflict(self):
        s=SparkSession.builder.master("local[2]").appName("dedup").config("spark.sql.shuffle.partitions","2").getOrCreate()
        s.sparkContext.setLogLevel("ERROR")
        try:
            with tempfile.TemporaryDirectory() as tmp:
                p=Path(tmp)/"suppliers.csv"
                p.write_text("supplier_id,supplier_name,supplier_city,risk_tier\nA,One,City,Low\nA,One,City,Low\nB,Two,City,Low\nB,Three,City,Low\n")
                r=classify(validate(read_bronze(s,str(p),"suppliers","b","2026-10-01 00:00:00"),"suppliers"),"suppliers")
                counts={x.classification:x["count"] for x in r.groupBy("classification").count().collect()}
                self.assertEqual(counts,{"accepted":1,"duplicate":1,"rejected":2})
        finally:s.stop()
