# ShopPulse Analytics — Real-Time E-Commerce Analytics Using Serverless Data Warehousing

**University of Engineering and Technology (UET), Lahore — Department of Computer Science**  
**Course:** Data Warehousing and Business Intelligence (DWBI)  
**Group Members:** Waleed Hassan (`2024-CS-51`) & Hammad Khan (`2024-CS-45`)  
**Submitted To:** Dr. Amna Zafar  

---

## Overview

**ShopPulse Analytics** is a complete end-to-end real-time e-commerce Data Warehousing and Business Intelligence system. It ingests live customer activity and orders from multiple channels—an embeddable storefront plugin (**BazaarPK**), a signed **Daraz Open Platform API** connector, **WooCommerce**, **Shopify**, and a **Python Faker** shopper generator—cleans and conforms every event through a real-time ETL pipeline, loads a **Star Schema Data Warehouse**, and visualizes KPIs, funnels, alerts, and ad-hoc SQL queries live.

## Key Features

- **Embeddable Storefront Plugin (`plugin/shoppulse.js`):** Connect any custom website with one `<script>` tag. Demonstrated live on **BazaarPK** (`http://localhost:5500`), a separate Daraz-style demo store.
- **Daraz Open Platform Connector (`connectors/daraz.py`):** Pulls seller orders via `/orders/get` and `/order/items/get` using **HMAC-SHA256** request signing. Runs against a local signature-verifying mock (`connectors/daraz_mock.py`) by default; switch to live Daraz Seller Center via `DARAZ_MODE=live`.
- **WooCommerce & Shopify Plugins:** Installable WordPress/WooCommerce PHP plugin (`plugins/woocommerce/`) and Shopify Customer Events custom pixel (`plugins/shopify/`).
- **Real-Time ETL Engine:** Validates store keys, cities, quantities, prices, and stock; de-duplicates events on `event_id`; auto-registers new SKUs/customers (SCD Type 1); quarantines bad records in `ETL_Rejects`.
- **Multi-Channel Star Schema:** `Fact_Sales` (order-line grain) joined to 5 dimensions (`Dim_Customer`, `Dim_Product`, `Dim_DateTime`, `Dim_Location`, `Dim_Channel`), plus `Stg_Events` and `ETL_Rejects`.
- **Live BI Dashboard & SQL Console (`http://localhost:8080`):** 1.5-second live refresh, channel filter pills, sales per hour, multi-channel comparison, city breakdown, funnel, automated low-stock & sales-drop alerts, and read-only SQL console with CSV export.
- **Google Cloud Deployment Kit (`cloud/`):** Ready-to-deploy BigQuery partitioned Star Schema, Looker Studio views, HTTP & Pub/Sub 2nd-Gen Cloud Functions, and `deploy.ps1`.

---

## Project Structure

```text
project/
├── server.py                        # Local DWBI engine: API + ETL + SQLite DW + BazaarPK server
├── index.html                       # Live BI Dashboard, Plugins UI, ETL Log, Star Schema & SQL
├── plugin/
│   └── shoppulse.js                 # Embeddable 1-line JS tracking plugin for any e-commerce site
├── store/
│   └── index.html                   # BazaarPK demo online store (runs on localhost:5500)
├── connectors/
│   ├── daraz.py                     # Daraz Open Platform API connector (HMAC-SHA256 signed)
│   └── daraz_mock.py                # Signature-verifying local mock of api.daraz.pk/rest
├── plugins/
│   ├── woocommerce/shoppulse-analytics/  # Installable WordPress/WooCommerce PHP plugin
│   ├── shopify/                     # Shopify Customer Events custom web pixel + guide
│   └── daraz/README.md              # Daraz Seller Center API setup & signing guide
├── generator/
│   └── faker_generator.py           # Standalone Python Faker (en_PK) shopper session generator
├── cloud/
│   ├── bigquery/schema.sql          # BigQuery partitioned & clustered Star Schema DDL
│   ├── bigquery/analytics_queries.sql    # 10 BI queries + Looker Studio views
│   ├── functions/ingest_http/       # Cloud Function (HTTP -> Pub/Sub)
│   ├── functions/etl_pubsub/        # Cloud Function (Pub/Sub -> BigQuery ETL)
│   ├── deploy.ps1                   # One-command GCP deployment script
│   └── README.md                    # Cloud & Looker Studio setup guide
└── docs/
    ├── Final_Report.md              # Complete academic final project report
    └── Viva_Talking_Points.md       # 3-min demo script & 18 viva Q&As
```

---

## How to Run Locally

Only Python 3 is required (no Node.js or external database setup needed; `faker` is optional and already installed):

```powershell
python server.py
```

Then open both URLs side by side:
1. **Live BI Dashboard:** http://localhost:8080
2. **BazaarPK Demo Online Store:** http://localhost:5500

Optional — run the standalone Faker shopper generator in a second terminal:
```powershell
python generator/faker_generator.py --count 40 --rate 8
```

---

## Quick Evaluation Demo Flow (5 Steps)

1. Open **http://localhost:8080** — show live multi-channel KPIs, **Revenue by Channel** (Daraz vs. BazaarPK vs. Faker), and toggle the top **Channel Filter** pills.
2. Open **http://localhost:5500** (**BazaarPK Store**) — click a **NEW SKU** product (e.g., *Smart Fitness Watch Pro*), add to cart, checkout, and place an order. Watch the floating `shoppulse.js` badge confirm millisecond ETL loading.
3. Return to **Dashboard → Plugins & Daraz API** — verify BazaarPK shows `CONNECTED · LIVE`, click **Sync Daraz Orders Now** to demonstrate signed HMAC-SHA256 Daraz polling, and click **Simulate WooCommerce / Shopify Order**.
4. Open **Streaming ETL Log** — click **Test Duplicate Filter**, **Test Invalid Record Reject**, and **Test New SKU Auto-Register**.
5. Open **Star Schema & SQL** — inspect `Fact_Sales`, `Dim_Channel`, and `ETL_Rejects`, then execute the **Daraz vs Store** SQL query and export CSV.

---

## AI Analyst (LLM) — Natural-Language Analytics

The dashboard has an **AI Analyst (LLM)** tab (press `2`). Ask a question in plain English; the system:

1. sends the question + star-schema description to an LLM, which writes a **SQLite SELECT**;
2. runs it through the **read-only SQL guard** (single `SELECT`/`WITH`, `PRAGMA query_only`, `api_key` blocked);
3. self-corrects once if the SQL errors;
4. has the LLM explain the result in plain English and shows the SQL so every answer is verifiable.

It also generates an **AI Business Briefing** that can be emailed to Gmail.

| Provider | How to enable |
| :--- | :--- |
| Google Gemini | AI tab → Provider *Gemini* → paste key (or `GEMINI_API_KEY`) |
| OpenAI / Groq / OpenRouter | Provider *OpenAI-compatible*, paste key, optionally set Base URL |
| Ollama (local, free, no key) | `ollama run llama3.1`, then Provider *Ollama* |
| Offline (default) | Built-in rule engine — works with no key and is the automatic fallback if an LLM call fails |

The key is stored only in `llm_config.json` (git-ignored and blocked from HTTP).
Code: [connectors/llm.py](connectors/llm.py); endpoints: `/api/ai/ask`, `/api/ai/briefing`, `/api/ai/email`, `/api/ai/config`, `/api/ai/status`.
