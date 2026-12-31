# Shopify Integration Guide (Custom Web Pixel)

Shopify runs third-party tracking scripts inside a sandboxed **Customer Events** pixel so storefront performance and checkout security are preserved.

## Setup Steps

1. In your Shopify Admin, go to **Settings → Customer events**.
2. Click **Add custom pixel** and name it `ShopPulse Analytics`.
3. Paste the contents of [`shoppulse-custom-pixel.js`](./shoppulse-custom-pixel.js) into the code editor.
4. Update `SHOPPULSE_ENDPOINT` to your deployed Google Cloud Function URL (or `http://localhost:8080/api/event` when testing via a tunnel).
5. Click **Save** and then **Connect**.

Every `product_viewed`, `product_added_to_cart`, `checkout_started`, and `checkout_completed` event will now stream into `ShopPulse` under channel `SHOPIFY` (`Dim_Channel`).
