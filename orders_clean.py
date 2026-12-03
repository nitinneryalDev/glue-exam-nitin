import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "run_date", "prefix"])
run_date = args["run_date"]
prefix = args["prefix"]

glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)

# Read only this date's partition from the Catalog.
raw_dyf = glue.create_dynamic_frame.from_catalog(
    database="exam_nitin",
    table_name="raw_orders",
    push_down_predicate=f"dt='{run_date}'",
)
# Columns with mixed types (for example "abc" in a numeric column) become plain strings.
raw_dyf = raw_dyf.resolveChoice(specs=[("order_id", "cast:string"), ("amount", "cast:string")])
raw = raw_dyf.toDF()

# Clean and parse. try_cast returns NULL on bad input (a plain cast crashes in Spark 4 ANSI mode).
parsed = raw.select(
    F.col("order_id").alias("order_id_raw"),
    F.expr("try_cast(trim(order_id) as bigint)").alias("order_id_int"),
    F.trim("customer_id").alias("customer_id"),
    "order_date",
    F.col("amount").alias("amount_raw"),
    F.expr("try_cast(trim(amount) as decimal(10,2))").alias("amount"),
    F.upper(F.trim("status")).alias("status"),
)

# First matching rule wins; NULL reason means the row is valid.
reason = (
    F.when(F.col("order_id_int").isNull(), "bad_order_id")
    .when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), "missing_customer_id")
    .when(F.col("amount").isNull(), "amount_not_a_number")
    .when(F.col("amount") <= 0, "amount_not_positive")
)
checked = parsed.withColumn("reject_reason", reason)

rejected = checked.filter(F.col("reject_reason").isNotNull())
# Duplicates are dropped only among valid rows, so they are never counted as rejected.
valid = checked.filter(F.col("reject_reason").isNull()).dropDuplicates(["order_id_int"])

# Write outputs. Dynamic mode overwrites only the partitions present in the data,
# so a rerun for one date replaces that date and leaves other dates alone.
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

# Rejected rows: CSV with header; the dt= folder is the run date, so overwrite replaces only that day.
(
    rejected.select("order_id_raw", "customer_id", "order_date", "amount_raw", "status", "reject_reason")
    .coalesce(1)
    .write.mode("overwrite")
    .option("header", True)
    .csv(f"{prefix}/rejected/dt={run_date}/")
)

# Valid orders: Parquet partitioned by order_date (order_date equals the run date in this data).
orders = valid.select(
    F.col("order_id_int").alias("order_id"), "customer_id", "order_date", "amount", "status"
)
# Dynamic overwrite only replaces partitions that get new rows. If every row of the run date
# was rejected, no new rows are written, so remove this date's old partition explicitly.
glue.purge_s3_path(f"{prefix}/curated/orders/order_date={run_date}/", options={"retentionPeriod": 0})
orders.write.mode("overwrite").partitionBy("order_date").parquet(f"{prefix}/curated/orders/")

# One summary row for this run date.
delivered = F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount")))
summary = (
    orders.agg(
        F.count("*").alias("order_count"),
        F.coalesce(delivered, F.lit(0)).alias("delivered_amount"),
    )
    .withColumn("rejected_rows", F.lit(rejected.count()))
    .withColumn("summary_date", F.lit(run_date))
    .select("summary_date", "order_count", "delivered_amount", "rejected_rows")
)
summary.write.mode("overwrite").partitionBy("summary_date").parquet(f"{prefix}/curated/daily_order_summary/")

job.commit()
