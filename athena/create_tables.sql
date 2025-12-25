CREATE EXTERNAL TABLE stock_analytics_cleaned (
  date DATE,
  aapl_close DOUBLE,
  googl_close DOUBLE,
  amzn_close DOUBLE,
  aapl_daily_return DOUBLE,
  googl_daily_return DOUBLE,
  amzn_daily_return DOUBLE,
  aapl_ma_50 DOUBLE,
  aapl_ma_200 DOUBLE,
  aapl_cumulative_return DOUBLE
)
PARTITIONED BY (
  year INT,
  month INT
)
STORED AS PARQUET
LOCATION 's3://airbnb-data-engineering-raheem/processed/stock/stock_analytics/';



describe stock_analytics;
describe stock_cleaned;

MSCK REPAIR TABLE stock_analytics_cleaned;

SHOW PARTITIONS stock_analytics_cleaned;

SELECT *
FROM stock_analytics_cleaned
LIMIT 10;

