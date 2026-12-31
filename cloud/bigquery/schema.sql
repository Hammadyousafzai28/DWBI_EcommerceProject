-- ============================================================================
-- ShopPulse Analytics — Google BigQuery Serverless Star Schema DDL
-- Project: Real-Time E-Commerce Analytics Using Serverless Data Warehousing
-- UET Lahore | DWBI | Waleed Hassan (2024-CS-51), Hammad Khan (2024-CS-45)
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS `shoppulse_dw`
OPTIONS(
  location = 'asia-south1',
  description = 'Serverless real-time e-commerce analytics star schema'
);

-- 1. Dimension: Customer (SCD Type 1)
CREATE TABLE IF NOT EXISTS `shoppulse_dw.Dim_Customer` (
  customer_key   INT64 NOT NULL,
  customer_id    STRING NOT NULL,
  customer_name  STRING,
  segment        STRING, -- New | Returning | VIP
  email          STRING,
  updated_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

-- 2. Dimension: Product (SCD Type 1)
CREATE TABLE IF NOT EXISTS `shoppulse_dw.Dim_Product` (
  product_key    INT64 NOT NULL,
  product_id     STRING NOT NULL,
  product_name   STRING,
  category       STRING,
  unit_price     NUMERIC,
  stock_qty      INT64,
  updated_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

-- 3. Dimension: Location
CREATE TABLE IF NOT EXISTS `shoppulse_dw.Dim_Location` (
  location_key   INT64 NOT NULL,
  city           STRING NOT NULL,
  province       STRING,
  country        STRING
);

-- 4. Dimension: DateTime (minute grain key YYYYMMDDHHMM)
CREATE TABLE IF NOT EXISTS `shoppulse_dw.Dim_DateTime` (
  datetime_key   INT64 NOT NULL,
  full_ts        TIMESTAMP NOT NULL,
  date           DATE NOT NULL,
  hour           INT64 NOT NULL,
  day_name       STRING,
  month_name     STRING,
  is_weekend     BOOL
);

-- 5. Dimension: Channel (Multi-channel plugin & Daraz attribution)
CREATE TABLE IF NOT EXISTS `shoppulse_dw.Dim_Channel` (
  channel_key    INT64 NOT NULL,
  channel_code   STRING NOT NULL, -- WEB, DARAZ, WOO, SHOPIFY, SIM
  channel_name   STRING,
  platform       STRING,
  api_key        STRING
);

-- 6. Central Fact Table: Fact_Sales (Grain: one product line per order)
-- Partitioned by day and clustered by channel & product for low-cost BigQuery scans
CREATE TABLE IF NOT EXISTS `shoppulse_dw.Fact_Sales` (
  sales_key      STRING NOT NULL,
  order_id       STRING NOT NULL,
  line_no        INT64 NOT NULL,
  customer_key   INT64 NOT NULL,
  product_key    INT64 NOT NULL,
  datetime_key   INT64 NOT NULL,
  location_key   INT64 NOT NULL,
  channel_key    INT64 NOT NULL,
  quantity       INT64 NOT NULL,
  unit_price     NUMERIC NOT NULL,
  total_amount   NUMERIC NOT NULL,
  event_ts       TIMESTAMP NOT NULL
)
PARTITION BY DATE(event_ts)
CLUSTER BY channel_key, product_key;

-- 7. Staging Table: Clean Events (used for de-duplication & conversion funnel)
CREATE TABLE IF NOT EXISTS `shoppulse_dw.Stg_Events` (
  event_id       STRING NOT NULL,
  event_type     STRING NOT NULL, -- product_view | add_to_cart | checkout_start | purchase
  product_id     STRING NOT NULL,
  customer_id    STRING,
  city           STRING,
  quantity       INT64,
  event_ts       TIMESTAMP NOT NULL,
  source         STRING,
  channel_code   STRING,
  order_id       STRING
)
PARTITION BY DATE(event_ts)
CLUSTER BY channel_code, event_type;

-- 8. ETL Rejects Audit Table (bad/malformed payloads)
CREATE TABLE IF NOT EXISTS `shoppulse_dw.ETL_Rejects` (
  reject_id      STRING NOT NULL,
  event_id       STRING,
  channel_code   STRING,
  reason         STRING NOT NULL,
  payload        STRING,
  rejected_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE(rejected_at);

-- ============================================================================
-- Seed Reference Dimensions (Idempotent MERGE)
-- ============================================================================

MERGE `shoppulse_dw.Dim_Channel` T
USING (
  SELECT 1 AS channel_key, 'WEB' AS channel_code, 'BazaarPK Online Store' AS channel_name, 'Custom website - JS plugin' AS platform, 'bzpk_demo_7f3a9c' AS api_key UNION ALL
  SELECT 2, 'DARAZ', 'Daraz Marketplace', 'Daraz Open Platform API', 'daraz_connector_internal' UNION ALL
  SELECT 3, 'WOO', 'WooCommerce Store', 'WordPress / WooCommerce plugin', 'woo_demo_4b21e8' UNION ALL
  SELECT 4, 'SHOPIFY', 'Shopify Store', 'Shopify custom web pixel', 'shpfy_demo_9d07c2' UNION ALL
  SELECT 5, 'SIM', 'Python Faker Generator', 'Shopper simulator', 'sim_generator_key'
) S
ON T.channel_code = S.channel_code
WHEN NOT MATCHED THEN
  INSERT (channel_key, channel_code, channel_name, platform, api_key)
  VALUES (S.channel_key, S.channel_code, S.channel_name, S.platform, S.api_key);

MERGE `shoppulse_dw.Dim_Location` T
USING (
  SELECT 1 AS location_key, 'Lahore' AS city, 'Punjab' AS province, 'Pakistan' AS country UNION ALL
  SELECT 2, 'Karachi', 'Sindh', 'Pakistan' UNION ALL
  SELECT 3, 'Islamabad', 'ICT', 'Pakistan' UNION ALL
  SELECT 4, 'Rawalpindi', 'Punjab', 'Pakistan' UNION ALL
  SELECT 5, 'Faisalabad', 'Punjab', 'Pakistan' UNION ALL
  SELECT 6, 'Multan', 'Punjab', 'Pakistan' UNION ALL
  SELECT 7, 'Peshawar', 'Khyber Pakhtunkhwa', 'Pakistan' UNION ALL
  SELECT 8, 'Quetta', 'Balochistan', 'Pakistan' UNION ALL
  SELECT 9, 'Sialkot', 'Punjab', 'Pakistan' UNION ALL
  SELECT 10, 'Gujranwala', 'Punjab', 'Pakistan' UNION ALL
  SELECT 11, 'Hyderabad', 'Sindh', 'Pakistan' UNION ALL
  SELECT 12, 'Unknown', 'Unknown', 'Unknown'
) S
ON T.city = S.city
WHEN NOT MATCHED THEN
  INSERT (location_key, city, province, country)
  VALUES (S.location_key, S.city, S.province, S.country);
