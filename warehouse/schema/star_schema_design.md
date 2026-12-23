
# RetailX Data Warehouse - Star Schema Design

## 1. Project Overview

RetailX is an AWS-based data engineering project.
The warehouse will transform curated Silver layer data
into analytical Gold layer datasets.

## 2. Technology Stack

- AWS S3
- Python
- PySpark
- Apache Parquet
- AWS Glue Data Catalog
- Amazon Athena

## 3. Fact Tables

### FACT_SALES

Grain: One row per sales transaction line.

Columns:
- sales_key
- transaction_id
- date_key
- customer_key
- product_key
- store_key
- channel_key
- payment_key
- quantity
- unit_price
- gross_amount
- discount_pct
- net_amount

### FACT_INVENTORY

Grain: One row per inventory movement.

Columns:
- inventory_key
- movement_id
- date_key
- product_key
- store_key
- movement_type
- quantity_delta
- reference_id

## 4. Dimension Tables

### DIM_DATE
- date_key
- full_date
- day
- month
- month_name
- quarter
- year

### DIM_CUSTOMER
- customer_key
- customer_id
- customer_name
- city
- segment
- signup_date
- email

### DIM_PRODUCT
- product_key
- product_id
- product_name
- category
- unit_cost
- list_price
- supplier_id
- effective_start_date
- effective_end_date
- is_current

### DIM_STORE
- store_key
- store_id
- store_name
- city
- region
- open_date

### DIM_CHANNEL
- channel_key
- channel_name

### DIM_PAYMENT
- payment_key
- payment_method

## 5. SCD Type 2

Product dimension will maintain historical changes.

The product update file is effective from
2026-10-16.

Old product versions will be preserved.
New versions will receive new surrogate keys.

## 6. Gold Layer

All fact and dimension datasets will be stored
in Amazon S3 using Apache Parquet format.

AWS Glue Data Catalog will register the tables.
Amazon Athena will execute analytical SQL queries.

## 7. Data Quality

- Unknown dimension members will be handled explicitly.
- Referential integrity will be validated.
- Revenue will be reconciled with accepted Silver data.
- Duplicate business facts will not be introduced.
