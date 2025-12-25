import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.sql.functions import (
    col, lag, avg, log,
    sum as spark_sum,
    stddev, to_date,
    year, month          
)
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType

# --------------------------------------------------
# INIT (GLUE SAFE)
# --------------------------------------------------
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# --------------------------------------------------
# 1. READ CSV FROM RAW S3
# --------------------------------------------------
raw_path = "s3://airbnb-data-engineering-raheem/raw/stock/stock_data.csv"

df = spark.read \
    .option("header", True) \
    .csv(raw_path)

# --------------------------------------------------
# 2. RENAME COLUMNS (EXPLICIT MAPPING)
# --------------------------------------------------
df = (
    df
    .withColumnRenamed("price", "Date")
    .withColumnRenamed("close1", "AAPL_Close")
    .withColumnRenamed("close2", "GOOGL_Close")
    .withColumnRenamed("close3", "AMZN_Close")
    .withColumnRenamed("high4", "AAPL_High")
    .withColumnRenamed("high5", "GOOGL_High")
    .withColumnRenamed("high6", "AMZN_High")
    .withColumnRenamed("low7", "AAPL_Low")
    .withColumnRenamed("low8", "GOOGL_Low")
    .withColumnRenamed("low9", "AMZN_Low")
    .withColumnRenamed("open10", "AAPL_Open")
    .withColumnRenamed("open11", "GOOGL_Open")
    .withColumnRenamed("open12", "AMZN_Open")
    .withColumnRenamed("volume13", "AAPL_Volume")
    .withColumnRenamed("volume14", "GOOGL_Volume")
    .withColumnRenamed("volume15", "AMZN_Volume")
)

# --------------------------------------------------
# 3. CAST DATE & NUMERIC COLUMNS
# --------------------------------------------------
df = df.withColumn("Date", to_date(col("Date")))

numeric_cols = [c for c in df.columns if c != "Date"]
for c in numeric_cols:
    df = df.withColumn(c, col(c).cast(DoubleType()))

# --------------------------------------------------
# 4. FILTER DATE RANGE (2023 ONLY)
# --------------------------------------------------
df = df.filter(
    (col("Date") >= "2023-01-02") &
    (col("Date") <= "2023-12-31")
)

# --------------------------------------------------
# 5. ADD PARTITION COLUMNS (BEST PRACTICE)
# --------------------------------------------------
df = (
    df
    .withColumn("year", year(col("Date")))
    .withColumn("month", month(col("Date")))
)

# --------------------------------------------------
# 6. FINANCIAL ANALYTICS
# --------------------------------------------------
stocks = ["AAPL", "GOOGL", "AMZN"]

w = Window.orderBy("Date")
w_50 = Window.orderBy("Date").rowsBetween(-49, 0)
w_200 = Window.orderBy("Date").rowsBetween(-199, 0)
w_all = Window.orderBy("Date").rowsBetween(Window.unboundedPreceding, 0)

# Daily returns
for s in stocks:
    df = df.withColumn(
        f"{s}_daily_return",
        (col(f"{s}_Close") - lag(col(f"{s}_Close")).over(w)) /
        lag(col(f"{s}_Close")).over(w)
    )

# Moving averages
for s in stocks:
    df = df.withColumn(f"{s}_ma_50", avg(col(f"{s}_Close")).over(w_50))
    df = df.withColumn(f"{s}_ma_200", avg(col(f"{s}_Close")).over(w_200))

# Cumulative returns
for s in stocks:
    df = df.withColumn(f"{s}_log_return", log(1 + col(f"{s}_daily_return")))
    df = df.withColumn(
        f"{s}_cumulative_return",
        spark_sum(col(f"{s}_log_return")).over(w_all)
    )

# --------------------------------------------------
# 7. VOLATILITY SUMMARY
# --------------------------------------------------
volatility_df = df.select(
    stddev("AAPL_daily_return").alias("AAPL_volatility"),
    stddev("GOOGL_daily_return").alias("GOOGL_volatility"),
    stddev("AMZN_daily_return").alias("AMZN_volatility")
)

# --------------------------------------------------
# 8. WRITE OUTPUT (PARTITIONED)
# --------------------------------------------------
df.write \
    .mode("overwrite") \
    .partitionBy("year", "month") \
    .parquet("s3://airbnb-data-engineering-raheem/processed/stock/stock_analytics/")

volatility_df.write \
    .mode("overwrite") \
    .parquet("s3://airbnb-data-engineering-raheem/processed/stock/stock_volatility/")

job.commit()

