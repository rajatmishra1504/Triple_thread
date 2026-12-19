# Triple Thread
# ABC Motors – Data Lakehouse on AWS

## The problem
ABC Motors builds and sells cars. Its data arrives as CSV files from different systems:
vehicles, production orders, dealer sales, models, plants, dealers and a calendar.
- **Day 1** sends a full snapshot. **Day 2 and Day 3** send only changes (INSERT / UPDATE / DELETE).
- Column names change between days, and files can contain bad, duplicate or late rows.
- The business wants KPIs it can trust: first-pass yield, defects per 100 vehicles, average selling price, lead time and more.

## What we solve
- Load every batch **automatically, in order, and safely** (a rerun never creates duplicates).
- **Clean and validate** the data. Bad rows go to quarantine with a reason, and nothing is silently dropped.
- Apply changes correctly: the newest change wins, and a DELETE becomes a soft delete.
- Build a **star schema** (5 dimensions + 2 facts) and **10 KPI views**.
- **Prove the numbers**: counts and money reconcile from source to silver to gold with zero difference.

## Architecture
![Architecture](docs/architecture.webp)

**Sources → Landing → Bronze → Silver → Gold → Consume**

| Layer | What it does | Why |
|---|---|---|
| Landing (S3) | Each day's CSVs land in `landing/batch=dayN/`. `_SUCCESS` is uploaded last | The pipeline never starts on a half-uploaded batch |
| Trigger | `_SUCCESS` → S3 event → SQS → one Lambda | Automatic, serverless, one batch at a time |
| Bronze | Raw copy as Parquet, plus `batch_id`, `source_file`, `source_row`, `ingested_at` | Replay and audit: values stay as the raw text we received |
| Silver | Column map, cleaning, validation → quarantine, dedup, merge by key | Clean, correct and rerun-safe |
| Gold | Star schema: Date, Vehicle, Plant, Dealer, Defect + Fact_Production, Fact_Sales | Simple, fast KPI queries |
| Reconciliation | Source = silver = gold for counts and money | Trust in every number |
| Consume | Athena SQL views (KPIs + reconciliation) | Ad-hoc SQL and reporting |

**Safety built in**
- Fails twice → dead-letter queue + CloudWatch alarm.
- Watermark: an older batch is refused, and a batch that skips a day fails instead of loading.
- Hash surrogate keys stay the same on reruns. Unknown dealer or vehicle → `-1`. No defect → `0`.
- Terraform for all infrastructure, least-privilege IAM, JSON logs in CloudWatch, Athena 1 GB scan limit.

## Gold layer: tables and schemas
Glue database `abc_motors`, stored as Parquet. Types are the Athena types. **PK** = primary key, **FK** = foreign key
(logical keys: Athena does not enforce them). All samples are real rows after Day 3.

```mermaid
erDiagram
    dim_date ||--o{ fact_production : date_key
    dim_vehicle ||--o{ fact_production : vehicle_key
    dim_plant ||--o{ fact_production : plant_key
    dim_defect ||--o{ fact_production : defect_key
    dim_date ||--o{ fact_sales : date_key
    dim_vehicle ||--o{ fact_sales : vehicle_key
    dim_dealer ||--o{ fact_sales : dealer_key
    dim_date {
        bigint date_key PK
        timestamp full_date
        bigint day
        bigint month
        bigint quarter
        bigint year
        bigint week
        string day_name
    }
    dim_vehicle {
        bigint vehicle_key PK
        string vin
        string model_code
        string variant
        string engine_type
        string fuel_type
        bigint model_year
        string model_name
        string body_type
    }
    dim_plant {
        bigint plant_key PK
        string plant_code
        string plant_name
        string city
        string state
        string country
        bigint daily_capacity_units
    }
    dim_dealer {
        bigint dealer_key PK
        string dealer_code
        string dealer_name
        string region
        string city
        string state
    }
    dim_defect {
        bigint defect_key PK
        string defect_code
        string defect_category
        string defect_description
        string severity
    }
    fact_production {
        bigint date_key FK
        bigint vehicle_key FK
        bigint plant_key FK
        bigint defect_key FK
        string production_order_id
        bigint units_produced
        double standard_hours
        double actual_hours
        double rework_hours
        bigint defect_count
        bigint first_pass_flag
        double cycle_time_hours
        timestamp completion_date
        timestamp change_timestamp
        string batch_id
        string year_month
    }
    fact_sales {
        bigint date_key FK
        bigint vehicle_key FK
        bigint dealer_key FK
        string invoice_id
        bigint invoice_line_no
        bigint units_sold
        double gross_amount
        double discount_amount
        double net_sales_amount
        string currency
        timestamp invoice_date
        timestamp change_timestamp
        string batch_id
        string year_month
    }
```

| Table | Type | One row is | Rows after Day 3 |
|---|---|---|---|
| `dim_date` | Dimension | a calendar day | 75 |
| `dim_vehicle` | Dimension | a car, + Unknown | 21 |
| `dim_plant` | Dimension | a plant, + Unknown | 3 |
| `dim_dealer` | Dimension | a dealer, + Unknown | 4 |
| `dim_defect` | Dimension | a defect code, + No Defect and Unknown | 3 |
| `fact_production` | Fact | a completed order per VIN | 19 |
| `fact_sales` | Fact | an invoice line per VIN | 15 |
| `recon_report` | Audit | a batch and fact | 6 |

### `dim_date`
One row per calendar day (1 Oct to 14 Dec 2026). Used for both the completion date and the invoice date.

| Column | Type | Meaning |
|---|---|---|
| `date_key` | bigint | **PK**, `yyyymmdd` |
| `full_date` | timestamp | Calendar date |
| `day` | bigint | Day of the month |
| `month` | bigint | Month number |
| `quarter` | bigint | Quarter number |
| `year` | bigint | Year |
| `week` | bigint | Week number |
| `day_name` | string | Name of the weekday |

**Sample rows**

| date_key | full_date | day | month | quarter | year | week | day_name |
|---|---|---|---|---|---|---|---|
| 20261001 | 2026-10-01 | 1 | 10 | 4 | 2026 | 40 | Thursday |
| 20261002 | 2026-10-02 | 2 | 10 | 4 | 2026 | 40 | Friday |
| 20261003 | 2026-10-03 | 3 | 10 | 4 | 2026 | 40 | Saturday |
| 20261004 | 2026-10-04 | 4 | 10 | 4 | 2026 | 40 | Sunday |

### `dim_vehicle`
One row per car, with its model details. `-1` is the Unknown car.

| Column | Type | Meaning |
|---|---|---|
| `vehicle_key` | bigint | **PK**, hash of `vin` |
| `vin` | string | Business key, 17 characters |
| `model_code` | string | Model code |
| `variant` | string | Base, Plus or Premium |
| `engine_type` | string | Engine |
| `fuel_type` | string | Petrol, Diesel, Electric or Hybrid |
| `model_year` | bigint | Model year |
| `model_name` | string | From the model catalog |
| `body_type` | string | From the model catalog |

**Sample rows**

| vehicle_key | vin | model_code | variant | engine_type | fuel_type | model_year | model_name | body_type |
|---|---|---|---|---|---|---|---|---|
| 317929328833861203 | SYNTHCAR000000001 | SED01 | Plus | 1.5L I4 | Petrol | 2026 | Aster | Sedan |
| 113382867721315698 | SYNTHCAR000000006 | SUV02 | Base | 2.0L I4 | Diesel | 2026 | Terra | SUV |
| 988322493292437553 | SYNTHCAR000000019 | EV003 | Plus | Electric Motor | Electric | 2026 | Volt | Hatchback |
| -1 | UNKNOWN | Unknown | Unknown | Unknown | Unknown | *null* | Unknown | Unknown |

### `dim_plant`
One row per plant.

| Column | Type | Meaning |
|---|---|---|
| `plant_key` | bigint | **PK**, hash of `plant_code` |
| `plant_code` | string | Business key |
| `plant_name` | string | Plant name |
| `city` | string | City |
| `state` | string | State |
| `country` | string | Country |
| `daily_capacity_units` | bigint | Cars the plant can build in a day |

**Sample rows**

| plant_key | plant_code | plant_name | city | state | country | daily_capacity_units |
|---|---|---|---|---|---|---|
| 121952401528896581 | PL01 | Chennai Assembly | Chennai | Tamil Nadu | India | 250 |
| 1137718725356980577 | PL02 | Pune Assembly | Pune | Maharashtra | India | 220 |
| -1 | UNKNOWN | Unknown | Unknown | Unknown | Unknown | *null* |

### `dim_dealer`
One row per dealer.

| Column | Type | Meaning |
|---|---|---|
| `dealer_key` | bigint | **PK**, hash of `dealer_code` |
| `dealer_code` | string | Business key |
| `dealer_name` | string | Dealer name |
| `region` | string | Sales region |
| `city` | string | City |
| `state` | string | State |

**Sample rows**

| dealer_key | dealer_code | dealer_name | region | city | state |
|---|---|---|---|---|---|
| 776977473850784092 | DL01 | Metro Auto Chennai | South | Chennai | Tamil Nadu |
| 340492313851029016 | DL02 | Western Motors Pune | West | Pune | Maharashtra |
| 78138225307751468 | DL03 | Capital Cars Delhi | North | New Delhi | Delhi |
| -1 | UNKNOWN | Unknown | Unknown | Unknown | Unknown |

### `dim_defect`
One row per defect code. Built from the codes in the production files, because there is no defect master.

| Column | Type | Meaning |
|---|---|---|
| `defect_key` | bigint | **PK**: `-1` Unknown, `0` No Defect, otherwise a hash of `defect_code` |
| `defect_code` | string | Business key |
| `defect_category` | string | Category |
| `defect_description` | string | Description |
| `severity` | string | Not sent by the company |

**Sample rows**

| defect_key | defect_code | defect_category | defect_description | severity |
|---|---|---|---|---|
| -1 | UNKNOWN | Unknown | Not inspected, or no defect data received | Not provided |
| 0 | NONE | No Defect | Inspected, no defect found | Not provided |
| 759323819321119781 | PAINT | Paint | Paint defect | Not provided |

### `fact_production`
One row per completed production order per VIN.

| Column | Type | Meaning |
|---|---|---|
| `date_key` | bigint | FK → `dim_date` (completion date) |
| `vehicle_key` | bigint | FK → `dim_vehicle` |
| `plant_key` | bigint | FK → `dim_plant` |
| `defect_key` | bigint | FK → `dim_defect` (primary defect) |
| `production_order_id` | string | Order number from the source |
| `units_produced` | bigint | Cars built |
| `standard_hours` | double | Planned hours |
| `actual_hours` | double | Hours really used |
| `rework_hours` | double | Repair hours. Null = no defect data |
| `defect_count` | bigint | Defects found. Null = no defect data |
| `first_pass_flag` | bigint | 1 = passed first time, 0 = not. Null = no defect data |
| `cycle_time_hours` | double | Hours from start to completion. An estimate for PO00019 and PO00020 (no completion time sent) |
| `completion_date` | timestamp | Completion date |
| `change_timestamp` | timestamp | When the source changed the row. Null for Day 1, which has no change time |
| `batch_id` | string | Batch that last changed the row |
| `year_month` | string | **Partition column**, `yyyy-mm` |

**Sample rows**

| date_key | vehicle_key | plant_key | defect_key | production_order_id | units_produced | standard_hours | actual_hours | rework_hours | defect_count | first_pass_flag | cycle_time_hours | completion_date | change_timestamp | batch_id | year_month |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 20261003 | 317929328833861203 | 1137718725356980577 | -1 | PO00001 | 1 | 16.0 | 15.3 | *null* | *null* | *null* | 55.0 | 2026-10-03 | *null* | day1 | 2026-10 |
| 20261009 | 113382867721315698 | 121952401528896581 | 759323819321119781 | PO00006 | 1 | 16.0 | 19.4 | 1.5 | 1 | 0 | 79.0 | 2026-10-09 | 2026-12-16 09:00 | day2 | 2026-10 |
| 20261022 | 988322493292437553 | 1137718725356980577 | 0 | PO00019 | 1 | 16.0 | 18.2 | 0.0 | 0 | 1 | 63.0 | 2026-10-22 | 2026-12-16 09:00 | day2 | 2026-10 |
| 20261023 | 73402796730747545 | 121952401528896581 | 759323819321119781 | PO00020 | 1 | 16.0 | 18.6 | 3.0 | 2 | 0 | 63.0 | 2026-10-23 | 2026-12-17 09:00 | day3 | 2026-10 |

PO00001 is from Day 1, so it has no defect data (`defect_key` -1). PO00006 was updated on Day 2. PO00019 was inspected
and has no defect (`defect_key` 0). PO00020 was added on Day 2 and updated on Day 3.

### `fact_sales`
One row per invoice line per VIN.

| Column | Type | Meaning |
|---|---|---|
| `date_key` | bigint | FK → `dim_date` (invoice date) |
| `vehicle_key` | bigint | FK → `dim_vehicle` |
| `dealer_key` | bigint | FK → `dim_dealer` |
| `invoice_id` | string | Invoice number from the source |
| `invoice_line_no` | bigint | Line on the invoice |
| `units_sold` | bigint | Cars sold |
| `gross_amount` | double | Price before discount |
| `discount_amount` | double | Discount |
| `net_sales_amount` | double | `gross_amount - discount_amount` |
| `currency` | string | Always INR |
| `invoice_date` | timestamp | Invoice date |
| `change_timestamp` | timestamp | When the source changed the row. Null for Day 1, which has no change time |
| `batch_id` | string | Batch that last changed the row |
| `year_month` | string | **Partition column**, `yyyy-mm` |

**Sample rows**

| date_key | vehicle_key | dealer_key | invoice_id | invoice_line_no | units_sold | gross_amount | discount_amount | net_sales_amount | currency | invoice_date | change_timestamp | batch_id | year_month |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 20261009 | 317929328833861203 | 340492313851029016 | INV00001 | 1 | 1 | 1350000 | 40500 | 1309500 | INR | 2026-10-09 | *null* | day1 | 2026-10 |
| 20261017 | 689689809485552383 | 78138225307751468 | INV00005 | 1 | 1 | 1350000 | 59000 | 1291000 | INR | 2026-10-17 | 2026-12-16 09:10 | day2 | 2026-10 |
| 20261101 | 878403441213405335 | 776977473850784092 | INV00014 | 1 | 1 | 1400000 | 52000 | 1348000 | INR | 2026-11-01 | 2026-12-17 09:10 | day3 | 2026-11 |
| 20261105 | 64631397097075718 | 776977473850784092 | INV00017 | 1 | 1 | 1450000 | 29000 | 1421000 | INR | 2026-11-05 | 2026-12-17 09:05 | day3 | 2026-11 |

INV00005 had its discount corrected on Day 2. INV00014 was added on Day 2 and corrected on Day 3.

### `recon_report`
Audit table, not part of the star. One row per batch and fact: do source, silver and gold agree?

| Column | Type | Meaning |
|---|---|---|
| `batch_id` | string | Batch |
| `fact` | string | `production` or `sales` |
| `source_rows` | bigint | Rows counted again from the raw files |
| `silver_rows` | bigint | Active rows in silver |
| `gold_rows` | bigint | Rows in gold |
| `total_column` | string | The column that is summed |
| `source_total` | double | Total from the raw files |
| `silver_total` | double | Total in silver |
| `gold_total` | double | Total in gold |
| `row_difference` | bigint | 0 = rows agree |
| `total_difference` | double | 0 = totals agree |

**Sample rows**

| batch_id | fact | source_rows | silver_rows | gold_rows | total_column | source_total | silver_total | gold_total | row_difference | total_difference |
|---|---|---|---|---|---|---|---|---|---|---|
| day1 | production | 18 | 18 | 18 | actual_hours | 298.8 | 298.8 | 298.8 | 0 | 0.0 |
| day1 | sales | 13 | 13 | 13 | net_sales_amount | 18478500 | 18478500 | 18478500 | 0 | 0.0 |
| day2 | production | 20 | 20 | 20 | actual_hours | 338.2 | 338.2 | 338.2 | 0 | 0.0 |
| day2 | sales | 14 | 14 | 14 | net_sales_amount | 20376000 | 20376000 | 20376000 | 0 | 0.0 |
| day3 | production | 19 | 19 | 19 | actual_hours | 325.4 | 325.4 | 325.4 | 0 | 0.0 |
| day3 | sales | 15 | 15 | 15 | net_sales_amount | 22059000 | 22059000 | 22059000 | 0 | 0.0 |

## Data quality rules (quarantine reason codes)
`MISSING_KEY`, `UNKNOWN_OPERATION`, `INVALID_VIN`, `UNKNOWN_KEY`, `STALE_CHANGE`, `BAD_VALUE`,
`NEG_AMOUNT`, `UNSUPPORTED_CURRENCY`, `NET_MISMATCH`, `SALE_BEFORE_BUILD`, `DUPLICATE_ROW`

## Project layout
| Path | Job |
|---|---|
| `src/handler.py` | Lambda entry point. Runs bronze → silver → gold → reconciliation |
| `src/bronze.py`, `silver.py`, `gold.py`, `recon.py` | One file per layer |
| `src/rules.py` | Validation rules and reason codes |
| `src/column_map.py` | Renamed columns, types, file → table |
| `src/lake.py` | Read/write to a local folder or S3 + Glue |
| `sql/` | KPI and reconciliation views |
| `infra/` | Terraform |
| `scripts/` | Upload, local run, Athena checks, reset |

## Run locally
```powershell
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install -r requirements-dev.txt
.venv\Scripts\python -m pytest
.venv\Scripts\python scripts\run_local.py              # Day 1 → 2 → 3
.venv\Scripts\python scripts\run_local.py --bad-rows   # quarantine demo
```

## Run on AWS
**1. Deploy**
```powershell
aws login --profile chronos --region ap-south-1
$c = aws configure export-credentials --profile chronos --format process | ConvertFrom-Json
$env:AWS_ACCESS_KEY_ID=$c.AccessKeyId; $env:AWS_SECRET_ACCESS_KEY=$c.SecretAccessKey; $env:AWS_SESSION_TOKEN=$c.SessionToken
terraform -chdir=infra init
terraform -chdir=infra apply
Remove-Item Env:AWS_ACCESS_KEY_ID, Env:AWS_SECRET_ACCESS_KEY, Env:AWS_SESSION_TOKEN
$env:AWS_PROFILE = "chronos"
```

**2. Load batches in order**
```powershell
.venv\Scripts\python scripts\upload_batch.py data\landing\batch=day1
.venv\Scripts\python scripts\upload_batch.py data\landing\batch=day2
.venv\Scripts\python scripts\upload_batch.py data\landing\batch=day2   # replay: nothing changes
.venv\Scripts\python scripts\upload_batch.py data\landing\batch=day3
.venv\Scripts\python scripts\run_athena.py
```

**3. Failure demos (after Day 3)**
```powershell
.venv\Scripts\python scripts\upload_batch.py bad_rows_test\batch=day4_bad_rows_test   # quarantine
.venv\Scripts\python scripts\upload_batch.py poison_test\batch=day4_poison_test       # DLQ ~6 min, alarm ~9 min
.venv\Scripts\python scripts\reset_lake.py --yes                                      # clean lake
```

## Demo flow
1. Problem and architecture diagram
2. Day 1 load → star schema and KPIs in Athena
3. Day 2 changes → updates, a soft delete, the KPIs move
4. Replay Day 2 → no change (idempotent)
5. Day 3 → reconciliation shows 0 difference
6. Bad rows → quarantine with reasons. Poison file → DLQ + alarm

## Key assumptions
- Day 1 has no defect data, so those orders use Unknown (-1). Defect KPIs cover only orders that have defect data.
- DELETE is a soft delete in silver, and the row leaves gold.
- In-progress orders enter gold once they are completed.
- INR only. Any other currency goes to quarantine.
