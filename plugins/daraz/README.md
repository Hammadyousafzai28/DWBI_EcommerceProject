# Daraz Marketplace Integration (Daraz Open Platform API)

## Why an API Connector Instead of a JavaScript Plugin?

Unlike a self-hosted website (custom HTML/JS, WooCommerce, or Shopify), **Daraz (`daraz.pk`) is a closed multi-vendor marketplace**. Sellers do not own the Daraz frontend and cannot embed `<script>` tags on product or checkout pages.

Therefore, the official way to connect a Daraz store to a Data Warehouse is via the **Daraz Open Platform (Seller Center API)** (`https://open.daraz.com`).

## How Our Connector Works (`connectors/daraz.py`)

1. **HMAC-SHA256 Request Signing:** Every API request collects all system parameters (`app_key`, `timestamp`, `sign_method=sha256`, `access_token`) plus API parameters, sorts them alphabetically by key, concatenates `api_path + key1 + value1 + ...`, and signs the string with `app_secret` using uppercase hex HMAC-SHA256.
2. **Incremental Polling:** Calls `GET /orders/get` with a rolling `created_after` cursor, then fetches line items via `GET /order/items/get`.
3. **Star Schema Mapping:**
   - Groups unit-level Daraz items by `sku` → `product_id` and `quantity`
   - Generates deterministic `event_id = "DZ-" + order_item_id` so overlapping polls are safely de-duplicated by our ETL
   - Maps `address_billing.city` → `Dim_Location`
   - Tags every row with channel `DARAZ` in `Dim_Channel`
4. **Local Mock Mode (Default):** Because students do not have a live commercial Daraz Seller account, `connectors/daraz_mock.py` exposes `/mock/daraz/rest/orders/get` and `/order/items/get` with **identical response schemas and full HMAC-SHA256 signature verification**.

## Switching to a Live Daraz Seller Account

1. Register a developer account at [open.daraz.com](https://open.daraz.com) and create a Seller In-House App.
2. Authorize your Daraz Seller Center account via OAuth to obtain an `access_token`.
3. Set the environment variables and start the server:

```powershell
$env:DARAZ_MODE="live"
$env:DARAZ_API_URL="https://api.daraz.pk/rest"
$env:DARAZ_APP_KEY="your_app_key"
$env:DARAZ_APP_SECRET="your_app_secret"
$env:DARAZ_ACCESS_TOKEN="your_seller_access_token"
python server.py
```
