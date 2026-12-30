CREATE OR REFRESH STREAMING TABLE dev_ppetkov1.silver.order_lines (
    CONSTRAINT valid_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW,
    CONSTRAINT valid_QTY EXPECT (qty > 0) ON VIOLATION DROP ROW,
    CONSTRAINT valid_price EXPECT (unit_price > 0) ON VIOLATION DROP ROW,
    CONSTRAINT has_ts EXPECT (order_ts IS NOT NULL) -- warning ONLY
) COMMENT 'One row per ordered product'
AS SELECT
    CAST(order_number AS STRING) AS order_id
    , CAST(customer_id AS STRING) AS customer_id
    , timestamp_seconds(TRY_CAST(NULLIF(order_datetime, '') AS BIGINT)) AS order_ts
    , CAST(l.id AS STRING)            AS product_id
    , CAST(l.name AS STRING)          AS product_name
    , CAST(l.qty AS DOUBLE)                   AS qty
    , CAST(l.price AS DOUBLE)                 AS unit_price
    , round(CAST(l.qty AS DOUBLE) * CAST(l.price AS DOUBLE), 2) AS line_revenue
FROM STREAM(orders_bronze)
LATERAL VIEW explode(ordered_products) as l;

CREATE OR REFRESH STREAMING TABLE dev_ppetkov1.silver.order_lines_quarantine
COMMENT 'Lines failing a hard rule, kept for investigation'
AS SELECT * FROM (
  SELECT
    CAST(order_number AS STRING) AS order_id, CAST(customer_id AS STRING) AS customer_id,
    CAST(l.qty AS DOUBLE) AS qty, CAST(l.price AS DOUBLE) AS unit_price,
    source_file, _rescued_data
  FROM STREAM(orders_bronze) LATERAL VIEW explode(ordered_products) AS l
)
WHERE customer_id IS NULL OR qty IS NULL OR qty <= 0 OR unit_price IS NULL OR unit_price <= 0;
