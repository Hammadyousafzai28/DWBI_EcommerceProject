-- ============================================================================
-- ShopPulse Analytics — BigQuery BI Views & 10 Business Intelligence Queries
-- ============================================================================

-- Looker Studio View 1: Fully Enriched Sales Star Join
CREATE OR REPLACE VIEW `shoppulse_dw.v_sales_enriched` AS
SELECT
  f.sales_key,
  f.order_id,
  f.line_no,
  f.event_ts,
  d.date AS order_date,
  d.hour AS order_hour,
  d.day_name,
  d.is_weekend,
  ch.channel_code,
  ch.channel_name,
  ch.platform,
  p.product_id,
  p.product_name,
  p.category,
  p.stock_qty,
  c.customer_id,
  c.customer_name,
  c.segment AS customer_segment,
  l.city,
  l.province,
  l.country,
  f.quantity,
  f.unit_price,
  f.total_amount
FROM `shoppulse_dw.Fact_Sales` f
JOIN `shoppulse_dw.Dim_Product` p  ON f.product_key  = p.product_key
JOIN `shoppulse_dw.Dim_Customer` c ON f.customer_key = c.customer_key
JOIN `shoppulse_dw.Dim_Location` l ON f.location_key = l.location_key
JOIN `shoppulse_dw.Dim_DateTime` d ON f.datetime_key = d.datetime_key
JOIN `shoppulse_dw.Dim_Channel` ch ON f.channel_key  = ch.channel_key;

-- Looker Studio View 2: Customer Conversion Funnel
CREATE OR REPLACE VIEW `shoppulse_dw.v_funnel` AS
SELECT
  channel_code,
  COUNTIF(event_type = 'product_view') AS product_views,
  COUNTIF(event_type = 'add_to_cart') AS add_to_carts,
  COUNTIF(event_type = 'checkout_start') AS checkout_starts,
  COUNTIF(event_type = 'purchase') AS purchases,
  SAFE_DIVIDE(COUNTIF(event_type = 'purchase'), COUNTIF(event_type = 'add_to_cart')) * 100 AS cart_to_purchase_pct
FROM `shoppulse_dw.Stg_Events`
GROUP BY channel_code;

-- Q1: Sales Per Hour (last 24 hours)
SELECT
  TIMESTAMP_TRUNC(event_ts, HOUR) AS hour_bucket,
  COUNT(DISTINCT order_id) AS orders,
  SUM(quantity) AS units_sold,
  SUM(total_amount) AS revenue_pkr
FROM `shoppulse_dw.Fact_Sales`
WHERE event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
GROUP BY hour_bucket
ORDER BY hour_bucket ASC;

-- Q2: Top-Selling Products by Revenue
SELECT
  p.product_id,
  p.product_name,
  p.category,
  SUM(f.quantity) AS units_sold,
  SUM(f.total_amount) AS revenue_pkr,
  p.stock_qty
FROM `shoppulse_dw.Fact_Sales` f
JOIN `shoppulse_dw.Dim_Product` p ON f.product_key = p.product_key
GROUP BY p.product_id, p.product_name, p.category, p.stock_qty
ORDER BY revenue_pkr DESC
LIMIT 10;

-- Q3: Revenue by City
SELECT
  l.city,
  l.province,
  COUNT(DISTINCT f.order_id) AS orders,
  SUM(f.total_amount) AS revenue_pkr
FROM `shoppulse_dw.Fact_Sales` f
JOIN `shoppulse_dw.Dim_Location` l ON f.location_key = l.location_key
WHERE l.city != 'Unknown'
GROUP BY l.city, l.province
ORDER BY revenue_pkr DESC;

-- Q4: Multi-Channel Comparison (Daraz vs BazaarPK Website vs WooCommerce vs Shopify)
SELECT
  ch.channel_code,
  ch.channel_name,
  COUNT(DISTINCT f.order_id) AS orders,
  SUM(f.quantity) AS units,
  SUM(f.total_amount) AS revenue_pkr,
  ROUND(AVG(f.total_amount), 2) AS avg_line_value
FROM `shoppulse_dw.Fact_Sales` f
JOIN `shoppulse_dw.Dim_Channel` ch ON f.channel_key = ch.channel_key
GROUP BY ch.channel_code, ch.channel_name
ORDER BY revenue_pkr DESC;

-- Q5: Overall Cart-to-Purchase Conversion Rate & Drop-Off
SELECT
  event_type,
  COUNT(*) AS event_count
FROM `shoppulse_dw.Stg_Events`
GROUP BY event_type
ORDER BY event_count DESC;

-- Q6: Low-Stock Alert Query (threshold <= 10 units)
SELECT
  product_id,
  product_name,
  category,
  stock_qty
FROM `shoppulse_dw.Dim_Product`
WHERE stock_qty <= 10
ORDER BY stock_qty ASC;

-- Q7: Orders & Revenue in the Last Hour
SELECT
  COUNT(DISTINCT order_id) AS orders_last_hour,
  SUM(total_amount) AS revenue_last_hour
FROM `shoppulse_dw.Fact_Sales`
WHERE event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR);

-- Q8: Top Customers by Lifetime Value
SELECT
  c.customer_id,
  c.customer_name,
  c.segment,
  COUNT(DISTINCT f.order_id) AS orders,
  SUM(f.total_amount) AS lifetime_value_pkr
FROM `shoppulse_dw.Fact_Sales` f
JOIN `shoppulse_dw.Dim_Customer` c ON f.customer_key = c.customer_key
GROUP BY c.customer_id, c.customer_name, c.segment
ORDER BY lifetime_value_pkr DESC
LIMIT 10;

-- Q9: Daily Sales Trend (Last 14 Days)
SELECT
  DATE(event_ts) AS sales_date,
  COUNT(DISTINCT order_id) AS orders,
  SUM(total_amount) AS revenue_pkr
FROM `shoppulse_dw.Fact_Sales`
WHERE event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 14 DAY)
GROUP BY sales_date
ORDER BY sales_date ASC;

-- Q10: Sudden Sales-Drop Anomaly Check (Last 10 mins vs prior 60-min 10-min average)
WITH windows AS (
  SELECT
    COUNTIF(event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)) AS last_10m_lines,
    COUNTIF(event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 70 MINUTE)
            AND event_ts < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)) / 6.0 AS baseline_10m_avg
  FROM `shoppulse_dw.Fact_Sales`
)
SELECT
  last_10m_lines,
  ROUND(baseline_10m_avg, 2) AS baseline_10m_avg,
  CASE
    WHEN baseline_10m_avg >= 2 AND last_10m_lines < 0.5 * baseline_10m_avg THEN 'ALERT: SUDDEN SALES DROP'
    ELSE 'NORMAL'
  END AS status
FROM windows;
