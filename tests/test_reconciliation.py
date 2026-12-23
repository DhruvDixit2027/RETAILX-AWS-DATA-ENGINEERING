import unittest
from reconciliation import check
class ReconciliationTest(unittest.TestCase):
    def test_balanced(self):
        check(dict(source_records=5,accepted_records=2,rejected_records=2,duplicate_records=1),5,2,3)
    def test_unbalanced(self):
        with self.assertRaises(AssertionError):
            check(dict(source_records=5,accepted_records=2,rejected_records=2,duplicate_records=1),5,3,3)
