/**
 * ShopPulse Analytics — Embeddable E-Commerce Tracking Plugin (v1.0.0)
 *
 * Usage on any e-commerce website (Shopify, WooCommerce, or custom HTML/JS):
 *   <script
 *     src="http://localhost:8080/plugin/shoppulse.js"
 *     data-store-key="bzpk_demo_7f3a9c"
 *     data-endpoint="http://localhost:8080/api/event">
 *   </script>
 *
 * Public API:
 *   window.ShopPulse.track(eventType, payload)
 *   window.ShopPulse.viewProduct(product)
 *   window.ShopPulse.addToCart(product, quantity)
 *   window.ShopPulse.startCheckout(items, customer)
 *   window.ShopPulse.purchase(orderId, items, customer)
 *   window.ShopPulse.onEvent(callback)   // optional local listener for UI badges
 */
(function (window, document) {
  "use strict";

  var VERSION = "1.0.0";
  var scriptEl = document.currentScript || document.querySelector("script[data-store-key]");
  var defaultOrigin = "http://localhost:8080";
  try {
    if (scriptEl && scriptEl.src) defaultOrigin = new URL(scriptEl.src).origin;
  } catch (_) {}

  var config = {
    storeKey: (scriptEl && scriptEl.getAttribute("data-store-key")) || "",
    endpoint: (scriptEl && scriptEl.getAttribute("data-endpoint")) || (defaultOrigin + "/api/event"),
    helloUrl: defaultOrigin + "/api/plugin/hello",
    debug: (scriptEl && scriptEl.getAttribute("data-debug")) === "true"
  };

  var listeners = [];
  var stats = { sent: 0, loaded: 0, staged: 0, errors: 0 };

  function uuid() {
    if (window.crypto && crypto.randomUUID) return "SP-" + crypto.randomUUID();
    return "SP-" + Date.now().toString(36) + "-" + Math.random().toString(36).slice(2, 10);
  }

  function getVisitorId() {
    try {
      var key = "shoppulse_vid";
      var vid = localStorage.getItem(key);
      if (!vid) {
        vid = "VIS-" + Math.random().toString(36).slice(2, 10).toUpperCase();
        localStorage.setItem(key, vid);
      }
      return vid;
    } catch (_) {
      return "VIS-ANON";
    }
  }

  function notify(detail) {
    for (var i = 0; i < listeners.length; i++) {
      try { listeners[i](detail); } catch (_) {}
    }
    try {
      window.dispatchEvent(new CustomEvent("shoppulse:event", { detail: detail }));
    } catch (_) {}
  }

  function sendHandshake() {
    if (!config.storeKey) return;
    fetch(config.helloUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        store_key: config.storeKey,
        version: VERSION,
        page_url: window.location.href,
        user_agent: navigator.userAgent
      }),
      keepalive: true
    }).catch(function () {});
  }

  function sendPayload(body, meta) {
    stats.sent += Array.isArray(body) ? body.length : 1;
    return fetch(config.endpoint, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
      keepalive: true
    })
      .then(function (res) { return res.json(); })
      .then(function (data) {
        var list = Array.isArray(data) ? data : [data];
        list.forEach(function (r) {
          if (r && r.status === "loaded") stats.loaded++;
          else if (r && r.status === "staged") stats.staged++;
          else if (!r || r.status === "rejected") stats.errors++;
        });
        notify({ ok: true, request: body, response: data, meta: meta, stats: Object.assign({}, stats) });
        if (config.debug) console.log("[ShopPulse]", meta, data);
        return data;
      })
      .catch(function (err) {
        stats.errors++;
        notify({ ok: false, request: body, error: String(err), meta: meta, stats: Object.assign({}, stats) });
        return { status: "error", message: String(err) };
      });
  }

  function buildEvent(eventType, payload) {
    payload = payload || {};
    return {
      event_id: payload.event_id || uuid(),
      event_type: eventType,
      store_key: payload.store_key || config.storeKey,
      timestamp: payload.timestamp || new Date().toISOString(),
      product_id: payload.product_id || "",
      product_name: payload.product_name || "",
      category: payload.category || "",
      unit_price: payload.unit_price,
      quantity: payload.quantity || 1,
      customer_id: payload.customer_id || getVisitorId(),
      customer_name: payload.customer_name || "",
      customer_email: payload.customer_email || "",
      city: payload.city || "",
      order_id: payload.order_id || "",
      visitor_id: getVisitorId(),
      source: "js-plugin"
    };
  }

  var ShopPulse = {
    version: VERSION,
    config: config,
    getStats: function () { return Object.assign({}, stats); },
    onEvent: function (fn) { if (typeof fn === "function") listeners.push(fn); },
    track: function (eventType, payload) {
      var evt = buildEvent(eventType, payload);
      return sendPayload(evt, { eventType: eventType });
    },
    viewProduct: function (product, city) {
      return this.track("product_view", {
        product_id: product.id,
        product_name: product.name,
        category: product.category,
        unit_price: product.price,
        quantity: 1,
        city: city || ""
      });
    },
    addToCart: function (product, qty, city) {
      return this.track("add_to_cart", {
        product_id: product.id,
        product_name: product.name,
        category: product.category,
        unit_price: product.price,
        quantity: qty || 1,
        city: city || ""
      });
    },
    startCheckout: function (items, customer) {
      customer = customer || {};
      var first = (items && items[0]) || {};
      return this.track("checkout_start", {
        product_id: first.id || "P-101",
        product_name: first.name || "",
        category: first.category || "",
        unit_price: first.price,
        quantity: first.qty || 1,
        customer_id: customer.id || getVisitorId(),
        customer_name: customer.name || "",
        customer_email: customer.email || "",
        city: customer.city || ""
      });
    },
    purchase: function (orderId, items, customer) {
      customer = customer || {};
      var batch = (items || []).map(function (it, idx) {
        return buildEvent("purchase", {
          event_id: orderId + "-L" + (idx + 1),
          order_id: orderId,
          product_id: it.id,
          product_name: it.name,
          category: it.category,
          unit_price: it.price,
          quantity: it.qty || 1,
          customer_id: customer.id || getVisitorId(),
          customer_name: customer.name || "",
          customer_email: customer.email || "",
          city: customer.city || "Lahore"
        });
      });
      return sendPayload(batch, { eventType: "purchase", orderId: orderId });
    }
  };

  window.ShopPulse = ShopPulse;
  sendHandshake();
})(window, document);
