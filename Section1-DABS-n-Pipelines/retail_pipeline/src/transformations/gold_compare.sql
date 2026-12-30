-- same projection two ways
CREATE OR REFRESH STREAMING TABLE dev_ppetkov1.silver.lines_st
AS SELECT order_id, product_id, customer_id, line_revenue
FROM STREAM(dev_ppetkov1.silver.order_lines) WITH (SKIPCHANGECOMMITS);

CREATE OR REFRESH MATERIALIZED VIEW dev_ppetkov1.silver.lines_mv
AS SELECT order_id, product_id, customer_id, line_revenue FROM dev_ppetkov1.silver.order_lines;

-- gold: revenue per customer (MV)
CREATE OR REFRESH MATERIALIZED VIEW dev_ppetkov1.gold.revenue_by_customer
AS SELECT customer_id, count(DISTINCT order_id) AS orders, round(sum(line_revenue), 2) AS revenue
FROM dev_ppetkov1.silver.lines_mv GROUP BY customer_id;

-- enrichment by segment, two ways (customers_dim is a plain table from S1-L00)
CREATE OR REFRESH STREAMING TABLE dev_ppetkov1.gold.lines_by_segment_st
AS SELECT l.order_id, l.line_revenue, d.segment
FROM STREAM(dev_ppetkov1.silver.order_lines) l
JOIN dev_ppetkov1.silver.customers_dim d USING (customer_id);

CREATE OR REFRESH MATERIALIZED VIEW dev_ppetkov1.gold.lines_by_segment_mv
AS SELECT l.order_id, l.line_revenue, d.segment
FROM dev_ppetkov1.silver.order_lines l
JOIN dev_ppetkov1.silver.customers_dim d USING (customer_id);