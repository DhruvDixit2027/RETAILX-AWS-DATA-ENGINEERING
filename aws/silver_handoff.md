
# Silver Layer Integration

## Verified Athena counts

| Dataset | Records |
|---|---:|
| Sales | 299055 |
| Customers | 12000 |
| Products | 1200 |
| Product updates | 180 |
| Stores | 30 |
| Suppliers | 250 |
| Inventory | 50000 |
| Customer activity | 20000 |
| Total | 382715 |

## ETL report reconciliation
- Source: 384160
- Accepted: 382715
- Rejected: 952
- Duplicates: 493
- Total quarantine: 1445
- Reconciliation difference: 0

Quarantine counts are from the ETL report,
not independently counted in Athena yet.

Local snapshot: local-supplied-202610-5aa44f05

Local and original AWS snapshots are registered
separately. Matching counts do not establish
record-by-record equality.

Do not combine historical snapshots.
