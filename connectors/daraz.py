"""
Daraz Open Platform (Seller Center API) connector  ->  ShopPulse ETL
====================================================================

Daraz is a marketplace, so a seller cannot inject a JavaScript tracker into
daraz.pk pages.  The official integration path is the Daraz Open Platform API
(https://open.daraz.com).  A seller registers an app, authorises it, and gets:

    app_key, app_secret, access_token

Every request is signed:
    1. collect all system + API params (except `sign`)
    2. sort them by key (ASCII)
    3. string = api_path + key1 + value1 + key2 + value2 ...
    4. sign = HMAC_SHA256(app_secret, string).hexdigest().upper()

This connector polls  /orders/get  (new orders since a cursor) and
/order/items/get  (line items), converts every order line into a ShopPulse
`purchase` event and hands it to the ETL (de-duplication makes re-syncs safe).

Usage (standalone):
    python -m connectors.daraz --once            # uses env vars below
Env vars:
    DARAZ_API_URL      default https://api.daraz.pk/rest
    DARAZ_APP_KEY / DARAZ_APP_SECRET / DARAZ_ACCESS_TOKEN
"""
import hashlib
import hmac
import json
import os
import threading
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta

DEFAULT_LIVE_URL = "https://api.daraz.pk/rest"
PK_TZ = "+05:00"


class DarazAPIError(Exception):
    def __init__(self, code, message):
        super().__init__(f"{code}: {message}")
        self.code, self.message = code, message


def sign(api_path, params, app_secret):
    """Daraz / Lazada Open Platform HMAC-SHA256 request signature."""
    base = api_path + "".join(f"{k}{params[k]}" for k in sorted(params))
    return hmac.new(app_secret.encode("utf-8"), base.encode("utf-8"), hashlib.sha256).hexdigest().upper()


class DarazClient:
    def __init__(self, base_url, app_key, app_secret, access_token, timeout=10):
        self.base_url = base_url.rstrip("/")
        self.app_key, self.app_secret, self.access_token = app_key, app_secret, access_token
        self.timeout = timeout
        self.calls = 0

    def call(self, api_path, **api_params):
        params = {"app_key": self.app_key, "timestamp": str(int(time.time() * 1000)),
                  "sign_method": "sha256", "access_token": self.access_token}
        params.update({k: str(v) for k, v in api_params.items() if v is not None})
        params["sign"] = sign(api_path, params, self.app_secret)
        url = f"{self.base_url}{api_path}?{urllib.parse.urlencode(params)}"
        self.calls += 1
        with urllib.request.urlopen(url, timeout=self.timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        if str(data.get("code")) != "0":
            raise DarazAPIError(data.get("code"), data.get("message"))
        return data

    def get_orders(self, created_after, offset=0, limit=50):
        return self.call("/orders/get", created_after=created_after, offset=offset, limit=limit,
                         sort_by="created_at", sort_direction="ASC")["data"]

    def get_order_items(self, order_id):
        return self.call("/order/items/get", order_id=order_id)["data"]


def _price(v):
    try:
        return float(str(v).replace(",", ""))
    except (TypeError, ValueError):
        return 0.0


def _parse_daraz_ts(s):
    """'2026-12-26 11:00:00 +0500' -> aware datetime."""
    s = str(s).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S %z", "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    return datetime.now()


def order_to_events(order, items, store_key=None):
    """Transform one Daraz order (+ its unit-level items) into ShopPulse purchase events."""
    addr = order.get("address_billing") or order.get("address_shipping") or {}
    first, last = order.get("customer_first_name", ""), order.get("customer_last_name", "")
    name = f"{first} {last}".strip() or "Daraz Buyer"
    cust_id = "DZ-" + hashlib.md5(f"{name}|{addr.get('phone', '')}".encode()).hexdigest()[:8].upper()
    ts = _parse_daraz_ts(order.get("created_at")).isoformat()

    # Daraz returns one row per unit -> group by SKU to get quantity per line
    lines = defaultdict(list)
    for it in items:
        if str(it.get("status", "")).lower() in ("canceled", "cancelled", "returned"):
            continue
        lines[it.get("sku")].append(it)

    events = []
    for sku, units in lines.items():
        first_item = min(units, key=lambda u: int(u.get("order_item_id", 0)))
        evt = {
            "event_id": f"DZ-{first_item.get('order_item_id')}",
            "event_type": "purchase",
            "timestamp": ts,
            "order_id": f"DZ-{order.get('order_number')}",
            "product_id": sku,
            "product_name": first_item.get("name"),
            "unit_price": _price(first_item.get("item_price")),
            "quantity": len(units),
            "customer_id": cust_id,
            "customer_name": name,
            "city": addr.get("city", ""),
        }
        if store_key:
            evt["store_key"] = store_key
        events.append(evt)
    return events


class DarazSync:
    """Incremental order sync with a created_at cursor (runs in a background thread)."""

    def __init__(self, client, sink, mode="mock", interval=15, lookback_hours=24, store_key=None):
        self.client, self.sink, self.store_key = client, sink, store_key
        self.interval, self.lookback = interval, timedelta(hours=lookback_hours)
        self.cursor = None
        self.auto = True
        self._lock = threading.Lock()
        self.status = {"mode": mode, "api_url": client.base_url, "auto_sync": True, "interval_s": interval,
                       "last_sync": None, "last_error": None, "syncs": 0, "orders_seen": 0,
                       "lines_loaded": 0, "duplicates": 0, "rejected": 0, "last_batch": 0,
                       "api_calls": 0, "signature": "HMAC-SHA256"}

    def sync_once(self):
        with self._lock:
            start = (self.cursor - timedelta(minutes=2)) if self.cursor else (datetime.now() - self.lookback)
            created_after = start.strftime("%Y-%m-%dT%H:%M:%S") + PK_TZ
            offset, limit, batch, newest = 0, 50, 0, self.cursor
            try:
                while True:
                    data = self.client.get_orders(created_after, offset=offset, limit=limit)
                    orders = data.get("orders", [])
                    for o in orders:
                        items = self.client.get_order_items(o["order_id"])
                        for evt in order_to_events(o, items, self.store_key):
                            res = self.sink(evt)
                            st = res.get("status")
                            if st == "loaded":
                                self.status["lines_loaded"] += 1
                                batch += 1
                            elif st == "duplicate":
                                self.status["duplicates"] += 1
                            elif st == "rejected":
                                self.status["rejected"] += 1
                        ts = _parse_daraz_ts(o.get("created_at")).replace(tzinfo=None)
                        newest = ts if newest is None or ts > newest else newest
                    self.status["orders_seen"] += len(orders)
                    if len(orders) < limit:
                        break
                    offset += limit
                self.cursor = newest or self.cursor or datetime.now()
                self.status["last_error"] = None
            except Exception as exc:  # network / API errors are reported on the dashboard
                self.status["last_error"] = str(exc)
            self.status.update(last_sync=datetime.now().strftime("%H:%M:%S"), last_batch=batch,
                               api_calls=self.client.calls, auto_sync=self.auto)
            self.status["syncs"] += 1
            return dict(self.status)

    def run_forever(self):
        while True:
            if self.auto:
                self.sync_once()
            time.sleep(self.interval)


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser(description="Pull Daraz orders and push them to ShopPulse")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--ingest", default="http://localhost:8080/api/event")
    ap.add_argument("--store-key", default=os.environ.get("SHOPPULSE_DARAZ_KEY", "daraz_connector_internal"))
    a = ap.parse_args()
    cli = DarazClient(os.environ.get("DARAZ_API_URL", DEFAULT_LIVE_URL), os.environ["DARAZ_APP_KEY"],
                      os.environ["DARAZ_APP_SECRET"], os.environ["DARAZ_ACCESS_TOKEN"])

    def post(evt):
        req = urllib.request.Request(a.ingest, json.dumps(evt).encode(), {"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=10) as r:
            return json.loads(r.read())

    s = DarazSync(cli, post, mode="live", store_key=a.store_key)
    print(json.dumps(s.sync_once(), indent=2)) if a.once else s.run_forever()
