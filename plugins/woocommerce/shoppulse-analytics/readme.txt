=== ShopPulse Analytics for WooCommerce ===
Contributors: waleedhassan, hammadkhan
Requires at least: 6.0
Tested up to: 6.6
Requires PHP: 7.4
License: MIT

Real-time e-commerce event streaming plugin connecting WooCommerce stores to the ShopPulse Serverless Data Warehouse (BigQuery / local prototype).

== Installation ==
1. Zip the `shoppulse-analytics` folder and upload via WordPress Admin -> Plugins -> Add New -> Upload Plugin.
2. Activate the plugin (requires WooCommerce).
3. Go to WooCommerce -> ShopPulse Analytics and enter your Ingestion Endpoint URL (e.g., `http://localhost:8080/api/event` or your Cloud Function URL) and Store Key (`woo_demo_4b21e8`).
4. Orders, product views, cart additions, and checkouts now stream automatically with deterministic order-item IDs so page reloads are safely de-duplicated.
