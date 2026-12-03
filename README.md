# Glue exam practice: orders pipeline

Name: `nitin`. Region: `ap-southeast-2`. Prefix: `s3://glue-practice-1194128442/nitin`.

## What this does

Daily orders arrive as CSV files in `raw/orders/dt=<date>/`. A Glue job cleans one date at a time,
writes valid orders and a daily summary as Parquet, and writes rejected rows as CSV.

## Resources

| Resource | Name |
|---|---|
| Database | `exam_nitin` |
| Raw crawler | `orders_raw_crawler_nitin` (table `raw_orders`, partition `dt`) |
| Glue job | `orders_clean_nitin` (Glue 6.0, G.1X, 2 workers, 15 min timeout, bookmarks disabled) |
| Curated crawler | `orders_curated_crawler_nitin` (tables `curated_orders`, `curated_daily_order_summary`) |
| Data Quality ruleset | `orders_curated_dq_nitin` |

## How the job works (`orders_clean.py`)

1. Reads `raw_orders` from the Data Catalog with a pushdown predicate `dt='<run_date>'`, so only one partition is read.
2. `resolveChoice` casts `order_id` and `amount` to string, then `try_cast` converts them safely
   (a plain cast would crash on `abc` in Spark 4 ANSI mode).
3. Trims and upper-cases `status`. Assigns a `reject_reason` (first matching rule wins).
4. Keeps one row per `order_id` among valid rows. Duplicates are not counted as rejected.
5. Writes three outputs with dynamic partition overwrite, so a rerun of one date replaces only that date.

Run it with `--run_date YYYY-MM-DD` and `--prefix s3://glue-practice-1194128442/nitin`.

## Data rules

A row is rejected if:
- `order_id` is missing or not a whole number (`bad_order_id`)
- `customer_id` is empty (`missing_customer_id`)
- `amount` is not a number (`amount_not_a_number`) or is not greater than 0 (`amount_not_positive`)

`delivered_amount` is the sum of that day's valid orders with status `DELIVERED`.

## Outputs

| Output | Path | Format |
|---|---|---|
| Rejected rows | `rejected/dt=<run_date>/` | CSV with header |
| Valid orders | `curated/orders/` partitioned by `order_date` | Parquet |
| Daily summary | `curated/daily_order_summary/` partitioned by `summary_date` | Parquet |

## Runs

| Start time (local) | `run_date` |
|---|---|
| 00:12 | 2026-11-01 |
| 00:18 | 2026-11-02 |
| 00:32 | 2026-11-03 |
| 00:38 | 2026-11-02 (rerun) |
| 07:36 | 2026-11-02 (second rerun, after adding the explicit partition purge) |

Every rerun of 2026-11-02 left a single Parquet file per date folder, so no duplicates were created.
If every row of a date is rejected, the job removes that date's old `curated/orders/` partition,
because dynamic partition overwrite alone would keep it.

## Results

| Date | Valid | Rejected | Delivered amount |
|---|---|---|---|
| 2026-11-01 | 3 | 3 | 770.50 |
| 2026-11-02 | 2 | 1 | 90.00 |
| 2026-11-03 | 3 | 1 | 295.00 |

- `SELECT COUNT(*) FROM raw_orders` returns 14.
- Data Quality (`dq_ruleset.txt`): 4 of 4 rules passed, score 100%.
- Athena (`athena_queries.sql`): top 3 customers are C01 650.00, C05 220.00, C02 210.50.
  Total delivered amount for 1 to 3 Nov 2026 is 1155.50.

## Files

- `orders_clean.py`: the Glue job script
- `dq_ruleset.txt`: Data Quality rules (DQDL)
- `athena_queries.sql`: the two Athena queries with answers
- `setup_glue_exam.py`: uploads the sample files to S3
- `screenshots/`: proof images, shown below

## Screenshots

### Glue job runs

The 5 runs of `orders_clean_nitin`: 1, 2, 3 Nov and the 2 Nov reruns.

![Glue job runs](screenshots/job_runs.png)

### Curated table in the Data Catalog

![curated_orders overview](screenshots/catalog_curated_orders_overview.png)

![curated_orders schema and partitions](screenshots/catalog_curated_orders_schema.png)

### Data Quality

4 of 4 rules passed, score 100%.

![Data Quality results](screenshots/dq_results.png)

### Athena

Query 1: top 3 customers by delivered amount.

![Athena query 1](screenshots/athena_q1_top_customers.png)

Query 2: total delivered amount for 1 to 3 Nov 2026.

![Athena query 2](screenshots/athena_q2_total_delivered.png)

Daily summary table.

![Athena daily summary](screenshots/athena_daily_summary.png)
