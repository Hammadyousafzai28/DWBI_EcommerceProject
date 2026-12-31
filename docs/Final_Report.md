# Final Project Report
## Real-Time E-Commerce Analytics Using Serverless Data Warehousing

**University of Engineering and Technology (UET), Lahore**  
**Department of Computer Science**  
**Course:** Data Warehousing and Business Intelligence (DWBI)  

| Role | Name | Registration No. |
| :--- | :--- | :--- |
| Group Member 1 | Waleed Hassan | 2024-CS-51 |
| Group Member 2 | Hammad Khan | 2024-CS-45 |
| **Submitted To** | **Dr. Amna Zafar** | Faculty, Dept. of CS |

---

## Abstract

Small and medium e-commerce businesses generate continuous streams of customer interactions—product views, cart additions, checkout starts, and purchases—yet often rely on overnight batch reports or manual spreadsheet exports. This project presents **ShopPulse Analytics**, an end-to-end real-time e-commerce analytics system built around a **serverless data warehousing** architecture. The system unifies data across multiple sales channels through: (1) an embeddable JavaScript tracking plugin (`shoppulse.js`) deployed on a live demo storefront (**BazaarPK**), (2) a signed **Daraz Open Platform (Seller Center) API** connector using HMAC-SHA256 authentication, (3) installable **WooCommerce** and **Shopify** plugins, and (4) a Python `Faker` shopper generator. Incoming events pass through a real-time **ETL layer** that validates schemas, filters duplicates via staging keys, handles Slowly Changing Dimensions (SCD Type 1), and logs invalid payloads to an audit table before loading a **Star Schema Data Warehouse** (`Fact_Sales` linked to five dimensions including `Dim_Channel`). A live Business Intelligence dashboard provides sub-2-second visibility into hourly sales, multi-channel revenue, top products, city-level performance, conversion funnels, automated alerts, and ad-hoc SQL querying. Alongside the zero-cost local runtime, a complete Google Cloud deployment kit (Pub/Sub, Cloud Functions 2nd Gen, BigQuery, and Looker Studio views) is delivered for one-command cloud migration.

---

## 1. Introduction

Modern online retail operates at second-by-second speed. During flash sales or marketing campaigns, waiting 24 hours for an overnight batch ETL job means merchants discover stock-outs, broken checkouts, or regional demand spikes too late. Traditional on-premise data warehouses require upfront server provisioning, database administration, and rigid nightly loading schedules that are financially and operationally out of reach for small and medium businesses (SMBs) in markets like Pakistan.

Serverless data warehousing solves both problems: cloud messaging (Google Cloud Pub/Sub), serverless compute (Cloud Functions / Dataflow), and columnar cloud warehouses (BigQuery) scale automatically from zero and charge strictly per query and byte processed. This project designs, implements, and validates such a system—complete with real multi-channel store plugins—so any online retailer or Daraz seller can achieve real-time BI with minimal engineering effort.

---

## 2. Problem Statement

E-commerce managers need immediate answers to operational questions:
- *How many orders and how much revenue arrived in the last hour?*
- *Which products are trending right now, and which are about to go out of stock?*
- *Where in the shopping funnel (view → cart → checkout → purchase) are customers dropping off?*
- *How does our own website perform compared to marketplace sales on Daraz?*

Conventional batch-oriented warehouses fail to deliver fresh answers quickly, while maintaining dedicated ETL servers introduces high fixed cost and operational complexity.

---

## 3. Objectives & Achievement Summary

| # | Objective from Proposal | Status | Implementation Evidence |
| :--- | :--- | :--- | :--- |
| 1 | Collect e-commerce events (views, cart, checkout, purchase) in real time | **Achieved** | `plugin/shoppulse.js` on BazaarPK (`localhost:5500`), `POST /api/event`, `generator/faker_generator.py` |
| 2 | Link to real online store platforms including Daraz as a plugin/connector | **Achieved** | `connectors/daraz.py` (HMAC-SHA256 Daraz Open Platform API + signed local mock), `plugins/woocommerce/`, `plugins/shopify/` |
| 3 | Design a clean Star Schema data warehouse with ETL data cleaning | **Achieved** | `Fact_Sales` + 5 Dimensions (`Dim_Customer`, `Dim_Product`, `Dim_DateTime`, `Dim_Location`, `Dim_Channel`) + `Stg_Events` + `ETL_Rejects` |
| 4 | Use serverless cloud architecture requiring no server management | **Achieved** | Local zero-dependency prototype + complete `cloud/` deployment kit (Pub/Sub, Cloud Functions, BigQuery, Looker Studio views) |
| 5 | Build live BI dashboards, alerts, and reusable SQL queries | **Achieved** | `index.html` live dashboard (1.5s refresh, channel filtering, low-stock & sales-drop alerts, interactive SQL console + CSV export) |

---

## 4. System Architecture

The architecture follows a decoupled five-stage streaming pipeline where multiple heterogeneous storefronts feed a single conformed Star Schema warehouse:

```mermaid
flowchart LR
    subgraph Sources["Stage 1: Multi-Channel Sources"]
        S1["BazaarPK Store<br/>(shoppulse.js Plugin)"]
        S2["Daraz Marketplace<br/>(Signed Open Platform API)"]
        S3["WooCommerce / Shopify<br/>(PHP Plugin &amp; Web Pixel)"]
        S4["Python Faker<br/>(en_PK Shopper Generator)"]
    end

    subgraph Streaming["Stage 2: Ingestion"]
        PUB["POST /api/event<br/>(Cloud: Pub/Sub Topic)"]
    end

    subgraph ETL["Stage 3: Real-Time ETL"]
        CLEAN["Validate Schema<br/>De-duplicate event_id<br/>SCD Type 1 Conform"]
        REJ["ETL_Rejects<br/>(Audit Table)"]
    end

    subgraph DW["Stage 4: Star Schema DW"]
        STG["Stg_Events"]
        WH["Fact_Sales + 5 Dims<br/>(Local: SQLite / Cloud: BigQuery)"]
    end

    subgraph BI["Stage 5: Live Analytics"]
        DASH["ShopPulse Live BI Dashboard<br/>(Cloud: Looker Studio)"]
        SQL["SQL Console &amp; Alerts"]
    end

    S1 & S2 & S3 & S4 --> PUB --> CLEAN
    CLEAN -->|Invalid| REJ
    CLEAN -->|Clean| STG
    CLEAN -->|Purchase| WH
    STG & WH --> DASH & SQL
```

### Local Prototype vs. Serverless Cloud Mapping

To ensure reliable, zero-cost classroom demonstration without requiring active credit-card billing on GCP or a commercial Daraz seller license, every cloud component has a direct 1-to-1 local counterpart using the exact same JSON event contract and SQL Star Schema:

| Architectural Layer | Local Demo (`python server.py`) | Google Cloud Kit (`cloud/`) | AWS Equivalent |
| :--- | :--- | :--- | :--- |
| Storefront Tracker | `plugin/shoppulse.js` on `localhost:5500` | Same script pointed to Cloud Function URL | Same |
| Marketplace Connector | `connectors/daraz.py` → signed mock API | `connectors/daraz.py` → `api.daraz.pk/rest` | Same |
| Streaming Queue | HTTP `POST /api/event` | `ingest_http` → Cloud Pub/Sub | Kinesis Data Firehose |
| Serverless ETL | `etl()` in `server.py` | `etl_pubsub` Cloud Function (2nd Gen) | AWS Lambda |
| Data Warehouse | SQLite (`warehouse.db`) | BigQuery (`shoppulse_dw`) | Redshift Serverless |
| BI Dashboard | `index.html` (1.5s polling) | Looker Studio (`v_sales_enriched`) | Amazon QuickSight |

---

## 5. Data Warehouse Design (Star Schema)

### 5.1 Grain & Dimensional Modeling

The central fact table **`Fact_Sales`** is modeled at the **order line-item grain**: each row represents one product line within a customer order. This atomic grain supports both order-level metrics (`COUNT(DISTINCT order_id)`) and product-level revenue/quantity rollups without loss of detail.

To support multi-channel analytics (comparing Daraz marketplace sales against owned-storefront sales), we extended the original 4-dimension proposal by adding a 5th conformed dimension: **`Dim_Channel`**.

```mermaid
erDiagram
    Fact_Sales ||--o{ Dim_Customer : "customer_key"
    Fact_Sales ||--o{ Dim_Product : "product_key"
    Fact_Sales ||--o{ Dim_DateTime : "datetime_key"
    Fact_Sales ||--o{ Dim_Location : "location_key"
    Fact_Sales ||--o{ Dim_Channel : "channel_key"

    Fact_Sales {
        int sales_key PK
        string order_id
        int line_no
        int customer_key FK
        int product_key FK
        int datetime_key FK
        int location_key FK
        int channel_key FK
        int quantity
        numeric unit_price
        numeric total_amount
    }
    Dim_Customer {
        int customer_key PK
        string customer_id
        string customer_name
        string segment
        string email
    }
    Dim_Product {
        int product_key PK
        string product_id
        string product_name
        string category
        numeric unit_price
        int stock_qty
    }
    Dim_DateTime {
        int datetime_key PK
        timestamp full_ts
        date date
        int hour
        string day_name
        string month_name
        bool is_weekend
    }
    Dim_Location {
        int location_key PK
        string city
        string province
        string country
    }
    Dim_Channel {
        int channel_key PK
        string channel_code
        string channel_name
        string platform
        string api_key
    }
```

### 5.2 Surrogate Keys, SCD Type 1, and Partitioning

- **Surrogate Keys:** Integer keys (`customer_key`, `product_key`, `location_key`, `channel_key`, and smart integer `datetime_key` formatted `YYYYMMDDHHMM`) insulate the warehouse from source-system ID format differences (e.g., `BZPK-123` vs `DZ-210045` vs `WOO-99`).
- **Slowly Changing Dimensions (SCD Type 1):** When a storefront sends a new product SKU or updated product name/price, the ETL automatically registers or updates `Dim_Product` in place. Customer segments automatically promote (`New` → `Returning` at 2+ orders → `VIP` at 5+ orders).
- **BigQuery Optimization (`cloud/bigquery/schema.sql`):** `Fact_Sales` and `Stg_Events` are **partitioned by `DATE(event_ts)`** and **clustered by `channel_key, product_key`** to minimize bytes scanned and keep serverless query costs near zero.
- **Auxiliary Tables:** `Stg_Events` stores every validated behavioral event (views, cart adds, checkouts, purchases) for funnel analysis and duplicate detection; `ETL_Rejects` provides a full audit trail of invalid payloads.

---

## 6. Real-Time ETL Process

Every incoming JSON event executes a deterministic five-step ETL pipeline:
1. **Authentication & Channel Resolution:** Looks up `store_key` in `Dim_Channel` to assign `channel_key`. Missing or unknown keys are immediately rejected.
2. **Schema & Business-Rule Validation:** Enforces valid `event_type`, non-empty `event_id` and `product_id`, valid Pakistani city from `Dim_Location`, `1 <= quantity <= 20`, positive price, non-future timestamp, and sufficient stock on purchases. Any violation writes the raw JSON and reason to `ETL_Rejects`.
3. **Idempotent De-duplication:** Checks `Stg_Events.event_id`. Duplicate events (caused by network retries, Thank-You page reloads, or overlapping Daraz poll windows) are silently dropped and counted without inflating revenue.
4. **Dimension Conforming:** Auto-registers unknown products (if name & price are supplied) and unknown customers, and inserts the minute-level `Dim_DateTime` row if absent.
5. **Fact Loading & Inventory Update:** For `purchase` events, calculates `total_amount = unit_price * quantity`, inserts into `Fact_Sales`, decrements `Dim_Product.stock_qty`, and updates customer loyalty segment.

---

## 7. Multi-Channel Plugin & Daraz Integration Design

### 7.1 Embeddable JavaScript Plugin (`plugin/shoppulse.js`)
Any custom HTML/JS online store connects in one line:
```html
<script src="http://localhost:8080/plugin/shoppulse.js" data-store-key="bzpk_demo_7f3a9c"></script>
```
On load, the plugin sends a `/api/plugin/hello` heartbeat so the dashboard displays live connection status, persists an anonymous `visitor_id` in `localStorage`, and exposes `ShopPulse.viewProduct()`, `addToCart()`, `startCheckout()`, and `purchase()` using `fetch(..., { keepalive: true })`. Our separate demo store **BazaarPK** (`store/index.html`, served on port `5500`) demonstrates real cross-origin streaming including brand-new SKUs (`P-109` to `P-112`) that auto-register in `Dim_Product`.

### 7.2 Daraz Marketplace Connector (`connectors/daraz.py`)
Because Daraz (`daraz.pk`) is a closed multi-vendor marketplace, sellers cannot inject custom JavaScript into Daraz product or checkout pages. Instead, we built an official **Daraz Open Platform API** connector:
- Signs every request to `/orders/get` and `/order/items/get` using **HMAC-SHA256** (`api_path` + sorted `key+value` pairs, hashed with `app_secret`, uppercase hex).
- Groups unit-level Daraz order items by `sku` into `Fact_Sales` lines with deterministic `event_id = "DZ-" + order_item_id`.
- Ships with `connectors/daraz_mock.py` that implements the exact Daraz response payload **and enforces real HMAC-SHA256 signature verification**. Switching to a live Daraz Seller Center account requires only setting `DARAZ_MODE=live` and the seller's `DARAZ_APP_KEY`, `DARAZ_APP_SECRET`, and `DARAZ_ACCESS_TOKEN`.

### 7.3 WooCommerce & Shopify Plugins
- **WooCommerce (`plugins/woocommerce/shoppulse-analytics/shoppulse-analytics.php`):** Installable WordPress plugin with an admin settings screen and non-blocking `wp_remote_post` hooks for `template_redirect` (product view), `woocommerce_add_to_cart`, `woocommerce_before_checkout_form`, and `woocommerce_thankyou` (with deterministic `woo-{order_id}-{item_id}` keys).
- **Shopify (`plugins/shopify/shoppulse-custom-pixel.js`):** Sandboxed Customer Events web pixel subscribing to `product_viewed`, `product_added_to_cart`, `checkout_started`, and `checkout_completed`.

---

## 8. Business Intelligence Dashboard & Sample SQL

The live BI dashboard (`index.html`) polls `/api/dashboard` every 1.5 seconds and supports global **Channel Filtering** (`All`, `WEB`, `DARAZ`, `WOO`, `SHOPIFY`, `SIM`). Key analytics views include:
- **Real-Time KPI Cards:** Total Revenue, Orders (overall & last hour), Average Order Value, Cart-to-Purchase Conversion Rate, and ETL Average Latency.
- **Automated Alerts:** Low-stock warnings (`stock_qty <= 10`), sudden sales-drop detection (last 10-minute order rate < 50% of prior hour's 10-minute average), and trending product spotlight.
- **Visualizations:** 12-hour Revenue & Orders chart, Multi-Channel Revenue comparison (Daraz vs. Website), Top Products with stock badges, Revenue by Pakistani City, Conversion Funnel, Category Donut, and Live Latest Orders table.
- **Interactive SQL Console:** Runs read-only `SELECT` / `WITH` queries directly against the live Star Schema with 1-click CSV export.

Sample Multi-Channel SQL Query:
```sql
SELECT ch.channel_code, ch.channel_name,
       COUNT(DISTINCT f.order_id) AS orders,
       SUM(f.quantity) AS units,
       ROUND(SUM(f.total_amount), 2) AS revenue_pkr
FROM Fact_Sales f
JOIN Dim_Channel ch ON f.channel_key = ch.channel_key
GROUP BY ch.channel_code, ch.channel_name
ORDER BY revenue_pkr DESC;
```

---

## 9. Testing & Validation Results

| Test Case | Action Performed | Expected Result | Observed Result |
| :--- | :--- | :--- | :--- |
| End-to-End Store Plugin | Placed order on BazaarPK (`localhost:5500`) | Cross-origin POST → ETL → `Fact_Sales` → Dashboard | Loaded in ~1–3 ms ETL; visible on dashboard within 1.5 s |
| New SKU Auto-Registration | Bought SKU `P-109` (not in seed data) | ETL auto-inserts into `Dim_Product`, then loads `Fact_Sales` | Passed (`new product registered`) |
| Daraz Signed Polling | Triggered `POST /api/daraz/sync` | HMAC-SHA256 verified; orders mapped to channel `DARAZ` | Passed; invalid signature rejected with `IncompleteSignature` |
| Duplicate Filtering | Resent identical `event_id` twice | Second event dropped; revenue unchanged | Passed (`status: duplicate`) |
| Invalid Payload Rejection | Sent negative qty, unknown city, bad `store_key` | Rejected and logged in `ETL_Rejects` | Passed (`status: rejected`) |
| SQL Read-Only Guard | Submitted `DELETE FROM Fact_Sales` to `/api/sql` | Blocked with HTTP 400 | Passed (`Only a single read-only SELECT / WITH query is allowed`) |

---

## 10. Limitations & Future Work

- **Local vs. Cloud Execution:** Because student GCP billing accounts and live commercial Daraz Seller Center licenses are not provisioned for classroom demos, the default runtime uses local SQLite and a signature-verifying Daraz mock. All Google Cloud scripts (`cloud/`) and live Daraz API code (`connectors/daraz.py`) are production-structured and ready to deploy once credentials are supplied.
- **Future Work:** Adding SCD Type 2 price history tracking, automated Slack/WhatsApp alerts for stock-outs, and machine-learning demand forecasting on top of BigQuery ML.

---

## 11. Conclusion

ShopPulse Analytics demonstrates that real-time Business Intelligence is achievable without heavy server infrastructure. By combining a clean Star Schema, rigorous streaming ETL, an embeddable store plugin, and an HMAC-signed Daraz Open Platform connector, the project fulfills every objective of Data Warehousing and Business Intelligence while addressing real-world Pakistani e-commerce workflows.
