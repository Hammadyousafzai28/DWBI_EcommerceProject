# Google Cloud Serverless Deployment Guide

This folder contains the production-ready serverless Google Cloud deployment kit matching our DWBI project proposal.

## Architecture Mapping

| Stage | Local Prototype (`server.py`) | Google Cloud (this folder) | AWS Alternative |
| :--- | :--- | :--- | :--- |
| **Event Ingestion** | `POST /api/event` | `functions/ingest_http` + Cloud Pub/Sub (`shoppulse-events`) | API Gateway + Kinesis Data Firehose |
| **Streaming ETL** | `etl()` in `server.py` | `functions/etl_pubsub` (Cloud Functions 2nd Gen) | AWS Lambda |
| **Serverless Warehouse** | SQLite `warehouse.db` | BigQuery (`bigquery/schema.sql`) | Redshift Serverless / Athena |
| **BI Dashboard** | `index.html` | Looker Studio (`v_sales_enriched`, `v_funnel`) | Amazon QuickSight |

## Prerequisites

1. A Google Cloud project with billing or Google Cloud for Education student credits enabled.
2. [Google Cloud CLI](https://cloud.google.com/sdk/docs/install) (`gcloud` and `bq`) installed and authenticated (`gcloud auth login`).

## One-Command Deployment (PowerShell)

```powershell
.\cloud\deploy.ps1 -ProjectId "your-gcp-project-id"
```

After deployment finishes, copy the printed `HTTP Ingest Endpoint` URL into:
- Your website's `data-endpoint` attribute on `<script src=".../shoppulse.js">`
- WooCommerce plugin settings (`ShopPulse Analytics`)
- Shopify Custom Pixel (`ENDPOINT` constant)
- `connectors/daraz.py --ingest <URL>`

## Connecting Looker Studio

1. Open [Looker Studio](https://lookerstudio.google.com/) and click **Create → Data source → BigQuery**.
2. Select your GCP project → dataset `shoppulse_dw` → view `v_sales_enriched` (run `cloud/bigquery/analytics_queries.sql` first to create the views).
3. Add a second data source for `shoppulse_dw.v_funnel`.
4. Recommended dashboard layout:
   - **Scorecards:** `SUM(total_amount)`, `COUNT_DISTINCT(order_id)`, `AVG(total_amount)`, `cart_to_purchase_pct`.
   - **Time Series Chart:** `order_hour` vs `SUM(total_amount)` (Sales Per Hour).
   - **Bar Charts:** Top `product_name` by revenue, and `channel_name` comparison (Daraz vs Website).
   - **Geo Chart:** `city` (Pakistan) colored by `SUM(total_amount)`.
   - **Table:** Funnel stages from `v_funnel`.
5. Under **Data freshness**, set the refresh interval to **1 minute** (or 15 minutes on free tier) for near-real-time reporting.
