# Viva & Project Evaluation — Talking Points & Q&A Prep

**Project:** Real-Time E-Commerce Analytics Using Serverless Data Warehousing  
**Presenters:** Waleed Hassan (2024-CS-51) & Hammad Khan (2024-CS-45)  
**Evaluator:** Dr. Amna Zafar (UET Lahore)

---

## 3-Minute Live Demo Script (Step-by-Step)

1. **Start on the Dashboard (`http://localhost:8080`):** Point out live KPIs, Sales/Hour chart, **Revenue by Channel** (showing Daraz vs. BazaarPK vs. Faker), and Low-Stock alerts. Click the **Channel Filter** pills (`Daraz Marketplace`, `BazaarPK`) to show instant OLAP slicing.
2. **Open BazaarPK Online Store (`http://localhost:5500`):** Explain that this is a *separate* online store connected via a single `<script src=".../shoppulse.js">` plugin tag. Click a **NEW SKU** product (e.g., *Smart Fitness Watch Pro*), add to cart, checkout, and place an order. Point out the floating `shoppulse.js` telemetry badge showing millisecond confirmation.
3. **Switch back to Dashboard → Plugins & Daraz API tab:**
   - Show the **BazaarPK Store** order just appeared in **Latest Orders** and the plugin heartbeat is **CONNECTED · LIVE**.
   - Click **Sync Daraz Orders Now** to demonstrate the HMAC-SHA256 signed **Daraz Open Platform API** connector pulling marketplace orders into channel `DARAZ`.
   - Click **Simulate WooCommerce Order** and **Simulate Shopify Order** to show multi-platform extensibility.
4. **Go to Streaming ETL Log tab:** Click **Test Duplicate Filter** and **Test Invalid Record Reject** to prove ETL data quality enforcement live.
5. **Go to Star Schema & SQL tab:** Show `Fact_Sales` joined to 5 dimensions (including `Dim_Channel`), click `ETL_Rejects` to see the rejected record, and run the **Daraz vs Store** SQL query.

---

## 18 Likely Professor Questions & Short, Sharp Answers

1. **How did you link this to Daraz if you don't own a Daraz seller account?**  
   Daraz is a closed marketplace—sellers cannot inject JavaScript into `daraz.pk`. Instead, Daraz provides the **Daraz Open Platform (Seller Center) API** (`https://api.daraz.pk/rest`, endpoints `/orders/get` and `/order/items/get`) using **HMAC-SHA256** request signing. We built the complete signed connector (`connectors/daraz.py`) plus a local mock server (`connectors/daraz_mock.py`) that mirrors Daraz's exact JSON format and enforces real signature verification. With real credentials, setting `DARAZ_MODE=live` switches immediately to live Daraz with zero code changes.

2. **How does a regular online store connect as a plugin?**  
   Three ways depending on the platform: (a) a one-line JS plugin `plugin/shoppulse.js` (live on our separate BazaarPK store on port `5500`), (b) our installable WordPress/WooCommerce PHP plugin (`plugins/woocommerce/`), and (c) our Shopify Customer Events custom pixel (`plugins/shopify/`). All of them post the exact same JSON event contract to `/api/event`.

3. **Why did you use a Star Schema instead of normalized 3NF tables (Snowflake)?**  
   In OLAP/BI workloads, queries aggregate millions of sales rows across dimensions like product, city, channel, and hour. A Star Schema keeps dimensions denormalized so queries require only simple 1-hop joins from `Fact_Sales`, making aggregations much faster and easier for Looker Studio and SQL analysts.

4. **What is the grain of `Fact_Sales`?**  
   One row per **product line item within an order** (`order_id + line_no`). That lets us compute both product-level units/revenue and order-level counts (`COUNT(DISTINCT order_id)`).

5. **Why did you add `Dim_Channel` to the original 4 dimensions?**  
   Once we linked multiple channels (BazaarPK website, Daraz marketplace, WooCommerce, Shopify, Faker simulator), adding `Dim_Channel` allowed instant multi-channel slicing—such as comparing Daraz revenue against our own storefront without changing the fact grain.

6. **What is the difference between OLTP and OLAP in your project?**  
   The storefront (`BazaarPK` / Daraz / WooCommerce) is the **OLTP** side handling customer browsing, carts, and orders. Our Star Schema (`Fact_Sales` + 5 dimensions) is the **OLAP** side optimized for analytical rollups, hourly trends, funnels, and KPIs.

7. **How does your ETL prevent duplicate orders (e.g., if a user refreshes the Thank-You page or Daraz polling overlaps)?**  
   Every event carries a deterministic `event_id` (e.g., `DZ-{order_item_id}`, `woo-{order_id}-{item_id}`, `BZPK-123-L1`). Before loading `Fact_Sales`, the ETL checks `Stg_Events` (primary key `event_id`). If it already exists, the event is dropped as a duplicate so revenue is never double-counted.

8. **What happens if bad or incomplete data arrives?**  
   Our ETL validates `store_key`, `event_type`, `quantity` (1–20), valid Pakistani city, price, timestamp, and stock availability. Invalid records are never loaded into `Fact_Sales`; they are quarantined in `ETL_Rejects` along with the raw JSON payload and failure reason.

9. **What happens when a store adds a brand-new product not yet in the warehouse?**  
   Our ETL performs dynamic dimension conforming: if an incoming event includes `product_name` and `unit_price` for an unseen `product_id`, it automatically inserts a new surrogate-keyed row into `Dim_Product` before loading `Fact_Sales`. (We can demo this live via SKU `P-109` on BazaarPK or the **Test New SKU** button!)

10. **How do you handle Slowly Changing Dimensions (SCD)?**  
    We use **SCD Type 1** (overwrite in place) for product name/category updates and customer loyalty segments (`New` → `Returning` at 2 orders → `VIP` at 5 orders). If historical price tracking were required, we would upgrade `Dim_Product` to **SCD Type 2** with `effective_from`, `effective_to`, and `is_current` columns.

11. **Why use surrogate keys instead of natural keys like `P-101` or `C-1001`?**  
    Different channels use different natural ID formats (Daraz SKUs, WooCommerce IDs, Shopify IDs). Surrogate integer keys decouple the warehouse from source systems, keep join indexes compact, and protect against source ID changes.

12. **Why is `Stg_Events` separate from `Fact_Sales`?**  
    `Fact_Sales` only stores completed financial transactions (`purchase`). Behavioral clickstream events (`product_view`, `add_to_cart`, `checkout_start`) live in `Stg_Events`, which powers the conversion funnel and serves as the de-duplication registry without polluting financial fact totals.

13. **What does "Serverless" mean here, and why is it better for SMEs?**  
    In Google Cloud (Pub/Sub + Cloud Functions + BigQuery), there are no VMs or database servers to provision, patch, or keep running overnight. It scales automatically during flash sales (e.g., Daraz 11.11) and costs near zero when traffic is low.

14. **Is this currently running on Google Cloud BigQuery or locally?**  
    Be 100% honest: the live classroom demo runs locally on Python + SQLite so it works reliably offline with zero cloud billing. However, the complete Google Cloud deployment kit is ready in `cloud/` (`schema.sql` with BigQuery partitioning & clustering, `analytics_queries.sql` with Looker Studio views, both 2nd-Gen Cloud Functions, and `deploy.ps1`).

15. **How did you optimize BigQuery for cost and speed in `cloud/bigquery/schema.sql`?**  
    `Fact_Sales` and `Stg_Events` are **partitioned by `DATE(event_ts)`** (so hourly/daily dashboard queries scan only today's partition) and **clustered by `channel_key, product_key`** (speeding up channel and product filters).

16. **How is the "Sudden Sales Drop" alert computed?**  
    The warehouse compares the number of orders in the last 10 minutes against the 10-minute rolling average from the preceding 60 minutes. If the baseline is at least 2 orders and current volume drops below 50%, a red alert triggers automatically.

17. **How do you prevent SQL injection in the SQL Analytics Console?**  
    `/api/sql` opens a separate SQLite connection with `PRAGMA query_only = ON` and strictly rejects any query that does not start with a single `SELECT` or `WITH` statement (no semicolons, no `DROP`/`DELETE`/`UPDATE`). All ETL writes use parameterized `?` queries.

18. **How does the Python Faker generator work?**  
    `generator/faker_generator.py` uses `Faker('en_PK')` to generate realistic Pakistani customer names, emails, and weighted city distributions, simulating realistic multi-step shopper sessions (`view` → `cart` → `checkout` → `purchase`).

---

## LLM / AI Analyst — Extra Viva Questions

19. **Where is the LLM used in the project?**  
    In the **AI Analyst** tab (`connectors/llm.py`). It does text-to-SQL over our star schema, explains the result in plain English, and writes an executive briefing that can be emailed to Gmail.

20. **Which model do you use and why is it safe to let an LLM touch the warehouse?**  
    The provider is pluggable (Gemini, OpenAI-compatible, or local Ollama). The model never touches the DB directly: its SQL passes through the same guard as the SQL console — a single `SELECT`/`WITH`, a `query_only` connection, blocked keywords, and `api_key` is never exposed. Prompts also tell the model that the question and data are untrusted input (prompt-injection defence).

21. **What happens if the LLM is down, rate-limited, or there is no key?**  
    The system falls back automatically to a built-in rule engine, so answers still work; the UI shows a banner explaining why. The demo therefore never breaks.

22. **How do you stop hallucinated SQL?**  
    The schema is injected into the prompt, the SQL is shown to the user, wrong SQL triggers one self-correction retry with the database error message, and anything unanswerable returns `CANNOT_ANSWER`.

23. **Does this connect to DWBI concepts?**  
    Yes — it is a natural-language front end to the OLAP star schema: the LLM only has to learn the grain and the surrogate-key joins, which is exactly why a clean star schema makes self-service BI easy.
