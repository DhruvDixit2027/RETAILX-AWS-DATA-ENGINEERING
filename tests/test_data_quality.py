import unittest
import tempfile
from pathlib import Path
from pyspark.sql import SparkSession
from common_validation import read_bronze,validate,classify,parse_file
class QualityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master("local[2]").appName("RetailX tests").config("spark.sql.shuffle.partitions","2").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")
    @classmethod
    def tearDownClass(cls): cls.spark.stop()
    def test_sales_rules(self):
        header="transaction_id,transaction_ts,store_id,customer_id,product_id,quantity,unit_price,discount_pct,payment_method,channel,gross_amount,net_amount"
        base=["T1","2026-10-01 10:00:00","S1","","P1","2","10.00","0.1","UPI","Store","20.00","18.00"]
        cases=[(None,None,"accepted"),(1,"31/31/2026","INVALID_TRANSACTION_TS"),(5,"-2","NONPOSITIVE_QUANTITY"),
               (6,"-10.00","NEGATIVE_UNIT_PRICE"),(7,"1.5","DISCOUNT_OUT_OF_RANGE"),(8,"Other","INVALID_PAYMENT_METHOD"),
               (2,"","MISSING_STORE_ID"),(4,"BAD","UNKNOWN_PRODUCT_ID"),(11,"60.00","NET_MISMATCH")]
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"sales.csv"
            lines=[]
            for i,(idx,val,_) in enumerate(cases):
                row=base.copy();row[0]=str(i)
                if idx is not None:row[idx]=val
                lines.append(",".join(row))
            p.write_text(header+"\n"+"\n".join(lines)+"\n")
            raw=read_bronze(self.spark,str(p),"sales","b","2026-10-01 00:00:00")
            ref=self.spark.createDataFrame([("P1",)],["product_id"])
            result={r.transaction_id:r for r in classify(validate(raw,"sales",{"product_id":ref}),"sales").collect()}
            for i,(_,_,expected) in enumerate(cases):
                if i==0:self.assertEqual(result[str(i)].classification,expected)
                else:self.assertIn(expected,result[str(i)].reasons)
    def test_json_and_schema_drift(self):
        self.assertIn("INVALID_JSON",list(parse_file(("event","{broken"),"customer_activity"))[0][-1])
        self.assertIn("CSV_SCHEMA_DRIFT",list(parse_file(("file","store_id,extra\nS1,X"),"stores"))[0][-1])
    def test_inventory_signed(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"moves.csv"
            p.write_text("movement_id,movement_ts,store_id,product_id,movement_type,quantity_delta,reference_id\nM1,2026-10-02,S1,P1,SALE,-3,R1\n")
            r=classify(validate(read_bronze(self.spark,str(p),"inventory","b","2026-10-01 00:00:00"),"inventory"),"inventory").first()
            self.assertEqual(r.classification,"accepted")
