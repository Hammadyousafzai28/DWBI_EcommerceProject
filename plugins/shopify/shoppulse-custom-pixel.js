/**
 * ShopPulse Analytics — Shopify Customer Events Custom Web Pixel
 * Paste into: Shopify Admin -> Settings -> Customer events -> Add custom pixel
 */

const SHOPPULSE_ENDPOINT = "http://localhost:8080/api/event"; // Replace with Cloud Function URL in production
const SHOPPULSE_STORE_KEY = "shpfy_demo_9d07c2";

function sendToShopPulse(payload) {
  fetch(SHOPPULSE_ENDPOINT, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    keepalive: true,
  }).catch(() => {});
}

analytics.subscribe("product_viewed", (event) => {
  const pv = event.data.productVariant;
  sendToShopPulse({
    event_id: "shpfy-" + event.id,
    event_type: "product_view",
    store_key: SHOPPULSE_STORE_KEY,
    timestamp: event.timestamp,
    product_id: pv.sku || String(pv.product.id),
    product_name: pv.product.title,
    category: pv.product.type || "General",
    unit_price: Number(pv.price.amount),
    quantity: 1,
    customer_id: event.clientId || "GUEST",
    source: "shopify-pixel",
  });
});

analytics.subscribe("product_added_to_cart", (event) => {
  const line = event.data.cartLine;
  const merch = line.merchandise;
  sendToShopPulse({
    event_id: "shpfy-" + event.id,
    event_type: "add_to_cart",
    store_key: SHOPPULSE_STORE_KEY,
    timestamp: event.timestamp,
    product_id: merch.sku || String(merch.product.id),
    product_name: merch.product.title,
    category: merch.product.type || "General",
    unit_price: Number(merch.price.amount),
    quantity: Number(line.quantity || 1),
    customer_id: event.clientId || "GUEST",
    source: "shopify-pixel",
  });
});

analytics.subscribe("checkout_started", (event) => {
  const checkout = event.data.checkout;
  const first = checkout.lineItems && checkout.lineItems[0];
  if (!first) return;
  sendToShopPulse({
    event_id: "shpfy-" + event.id,
    event_type: "checkout_start",
    store_key: SHOPPULSE_STORE_KEY,
    timestamp: event.timestamp,
    product_id: first.variant.sku || String(first.variant.product.id),
    product_name: first.title,
    unit_price: Number(first.variant.price.amount),
    quantity: Number(first.quantity || 1),
    customer_id: event.clientId || "GUEST",
    city: (checkout.shippingAddress && checkout.shippingAddress.city) || "",
    source: "shopify-pixel",
  });
});

analytics.subscribe("checkout_completed", (event) => {
  const checkout = event.data.checkout;
  const orderId = "SHPFY-" + (checkout.order ? checkout.order.id : event.id);
  const city = (checkout.shippingAddress && checkout.shippingAddress.city) || "Lahore";
  const batch = (checkout.lineItems || []).map((item, idx) => ({
    event_id: orderId + "-L" + (idx + 1),
    event_type: "purchase",
    store_key: SHOPPULSE_STORE_KEY,
    timestamp: event.timestamp,
    order_id: orderId,
    product_id: item.variant.sku || String(item.variant.product.id),
    product_name: item.title,
    category: item.variant.product.type || "General",
    unit_price: Number(item.variant.price.amount),
    quantity: Number(item.quantity || 1),
    customer_id: checkout.email ? "SHPFY-" + checkout.email.slice(0, 12) : (event.clientId || "GUEST"),
    customer_email: checkout.email || "",
    city: city,
    source: "shopify-pixel",
  }));
  if (batch.length) sendToShopPulse(batch);
});
